use std::any::TypeId;
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bullmq::Worker;
use bullmq::options::{JobOptions as Defaults, RedisConnectionOptions};
use bullmq::types::{KeepJobs, RemoveOnFinish};
use bullmq::worker::CancellationToken;
use futures::future::{join_all, try_join_all};
use laravel::container::Inject;
use laravel::context::Context;
use laravel_core::context::Internals;
use tokio::sync::{Mutex, OnceCell, watch};
use tokio::time::{Instant, timeout, timeout_at};

#[cfg(feature = "metrics")]
use crate::metrics::Metrics;
use crate::{Config, Error, Job, Operation, QueueOptions, Queues, millis, worker};

#[derive(Default)]
struct Running {
    workers: Vec<(&'static str, Arc<Worker>)>,
    dispatched: usize,
}

/// The queues of the application and their workers, as a service of the application that the [`ServiceProvider`](crate::ServiceProvider) adds. Its `Debug` output hides the password of Redis.
pub struct Bullmq {
    pub(crate) config: Config,
    pub(crate) queues: Queues,
    open: HashMap<&'static str, OnceCell<bullmq::Queue>>,
    running: Mutex<Running>,
    ready: AtomicBool,
    stops: OnceCell<()>,
    pub(crate) stopping: CancellationToken,
    pub(crate) deadline: watch::Sender<Option<Instant>>,
    #[cfg(feature = "metrics")]
    pub(crate) metrics: Metrics,
}

impl Bullmq {
    pub(crate) fn new(config: Config, mut queues: Queues) -> Result<Self, Error> {
        config.check()?;
        queues.check()?;
        let open = queues
            .limits
            .keys()
            .map(|name| (*name, OnceCell::new()))
            .collect();

        Ok(Self {
            #[cfg(feature = "metrics")]
            metrics: Metrics::new(&queues),
            config,
            queues,
            open,
            running: Mutex::default(),
            ready: AtomicBool::new(false),
            stops: OnceCell::new(),
            stopping: CancellationToken::new(),
            deadline: watch::Sender::new(None),
        })
    }

    /// The `BullMQ` queue of a registered queue, for everything the jobs don't cover. The name is a string or the application's own enum, such as one that derives `strum::IntoStaticStr`.
    ///
    /// It isn't limited by [`Config::redis_timeout`], and neither is what the queue does.
    ///
    /// # Errors
    ///
    /// Fails with [`Error::UnknownQueue`] for a queue that isn't registered, and with [`Error::Bullmq`] when Redis can't be reached.
    pub async fn queue(&self, name: impl Into<&'static str>) -> Result<bullmq::Queue, Error> {
        let name = name.into();
        let queue = self.open.get(name).ok_or(Error::UnknownQueue(name))?;
        let defaults = Defaults {
            remove_on_complete: Some(keep(*self.config.retention_completed)),
            remove_on_fail: Some(keep(*self.config.retention_failed)),
            ..Default::default()
        };
        let options = bullmq::QueueOptions {
            connection: self.connection(),
            prefix: self.config.prefix.clone(),
            default_job_options: defaults,
            ..Default::default()
        };

        Ok(queue
            .get_or_try_init(|| bullmq::Queue::with_options(name, options))
            .await?
            .clone())
    }

    /// Adds the metrics of all queues to the application's registry. Call it once, where the application registers its own metrics. It needs no Redis. The server fills in the backlog of the queues on its own.
    #[cfg(feature = "metrics")]
    pub fn register_metrics(&self, registry: &mut prometheus_client::registry::Registry) {
        self.metrics.register(registry);
    }

    /// Reads the backlog of every queue. A queue that can't be read reports nothing, so an old value never looks current.
    #[cfg(feature = "metrics")]
    pub(crate) async fn measure(&self) -> Result<(), Error> {
        let measured = tokio::select! {
            biased;
            () = self.stopping.cancelled() => Vec::new(),
            measured = join_all(self.queues.limits.keys().map(async |&queue| {
                let measured = self
                    .within(Operation::MeasureQueue { queue }, async {
                        self.metrics.measure(queue, &self.queue(queue).await?).await
                    })
                    .await;
                if measured.is_err() {
                    self.metrics.forget(queue);
                }

                measured
            })) => measured,
        };
        // The shutdown can clear the values just before a last measurement writes them.
        if self.stopping.is_cancelled() {
            self.metrics.forget_all();
        }

        measured.into_iter().collect()
    }

    /// Whether this type is registered on the queue under its name.
    pub(crate) fn runs<J: Job>(&self, queue: &'static str) -> bool {
        let handler = self.queues.jobs.get(&(queue, J::NAME));

        handler.is_some_and(|handler| handler.job == TypeId::of::<J>())
    }

    /// Fails when the work takes longer than the configured limit, because `BullMQ` waits for good when Redis accepts a connection and never answers.
    pub(crate) async fn within<T>(
        &self,
        operation: Operation,
        work: impl Future<Output = Result<T, Error>>,
    ) -> Result<T, Error> {
        let limit = *self.config.redis_timeout;

        timeout(limit, work)
            .await
            .unwrap_or(Err(Error::Timeout { operation, limit }))
    }

    /// Whether the workers started and no shutdown began, for the readiness probe. It doesn't notice when Redis goes away later.
    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire) && !self.stopping.is_cancelled()
    }

    /// Sets the limits and schedules, then starts the workers. Later calls only plan the runs that a crash lost. The server calls it until it succeeds, and then keeps calling it.
    ///
    /// # Errors
    ///
    /// Fails when Redis refuses a change or is too slow for one, and when it plans no run for a schedule.
    #[doc(hidden)]
    pub async fn start(&self) -> Result<(), Error> {
        tokio::select! {
            biased;
            () = self.stopping.cancelled() => Ok(()),
            started = self.set_up() => started,
        }
    }

    async fn set_up(&self) -> Result<(), Error> {
        let mut running = self.running.lock().await;
        if self.is_ready() {
            return self.repair().await;
        }
        if running.workers.is_empty() {
            running.workers = self.prepare().await?;
            for (name, worker) in &running.workers {
                worker.run().await?;
                tokio::spawn(worker::report(name, Arc::clone(worker)));
            }
        }
        for first in self.queues.at_start.iter().skip(running.dispatched) {
            (first.dispatch)(first.data.clone()).await?;
            running.dispatched += 1;
        }
        self.ready.store(true, Ordering::Release);
        tracing::info!(workers = running.workers.len(), "Started the workers.");

        Ok(())
    }

    async fn repair(&self) -> Result<(), Error> {
        let schedules = self.queues.schedules.iter();
        try_join_all(schedules.map(|schedule| schedule.repair(self))).await?;

        Ok(())
    }

    async fn prepare(&self) -> Result<Vec<(&'static str, Arc<Worker>)>, Error> {
        for (&queue, options) in &self.queues.limits {
            self.within(Operation::LimitQueue { queue }, async {
                Self::limit(&self.queue(queue).await?, options).await
            })
            .await?;
        }
        let schedules = self.queues.schedules.iter();
        try_join_all(schedules.map(|schedule| schedule.ensure(self))).await?;
        let mut workers = Vec::new();
        for (&queue, options) in &self.queues.limits {
            let worker = self
                .within(
                    Operation::PrepareWorker { queue },
                    self.worker(queue, options),
                )
                .await?;
            workers.push((queue, Arc::new(worker)));
        }

        Ok(workers)
    }

    async fn limit(queue: &bullmq::Queue, options: &QueueOptions) -> Result<(), Error> {
        match options.global_concurrency {
            Some(jobs) => queue.set_global_concurrency(jobs.into()).await?,
            None => queue.remove_global_concurrency().await?,
        }
        match options.rate {
            Some((jobs, per)) => {
                queue
                    .set_global_rate_limit(jobs.into(), millis(per))
                    .await?;
            }
            None => queue.remove_global_rate_limit().await?,
        }

        Ok(())
    }

    /// Stops the workers once the application shuts down. Later calls change nothing.
    pub(crate) async fn stop_at_shutdown(bullmq: &Inject<Self>) -> laravel::Result<()> {
        bullmq
            .stops
            .get_or_try_init(async || {
                let (context, workers) = (context()?, bullmq.clone());
                laravel::task::background(async move {
                    context.shutdown().await;
                    workers.stop().await;

                    Ok(())
                })
            })
            .await?;

        Ok(())
    }

    /// Stops taking jobs and releases unfinished jobs at the drain deadline. The server calls it at shutdown.
    pub async fn stop(&self) {
        self.stopping.cancel();
        #[cfg(feature = "metrics")]
        self.metrics.forget_all();
        let mut running = self.running.lock().await;
        let deadline = self
            .deadline
            .borrow()
            .unwrap_or_else(|| Instant::now() + *self.config.drain_timeout);
        self.deadline.send_replace(Some(deadline));
        join_all(running.workers.iter().map(|(name, worker)| async move {
            if let Err(error) = worker
                .close(millis(deadline.saturating_duration_since(Instant::now())))
                .await
            {
                tracing::error!(queue = name, %error, "Failed to close the worker.");
            }
        }))
        .await;
        // BullMQ detaches processors. Each holds a receiver until it drops the job and hands it back.
        if timeout_at(
            deadline + Duration::from_millis(500),
            self.deadline.closed(),
        )
        .await
        .is_err()
        {
            tracing::error!("A processor did not stop in time.");
        }
        tracing::info!(workers = running.workers.len(), "Stopped the workers.");
        running.workers.clear();
    }

    pub(crate) fn connection(&self) -> RedisConnectionOptions {
        RedisConnectionOptions {
            url: self.config.url.clone(),
            ..Default::default()
        }
    }
}

impl fmt::Debug for Bullmq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Bullmq")
            .field("config", &self.config)
            .field("queues", &self.queues)
            .field("ready", &self.is_ready())
            .finish_non_exhaustive()
    }
}

pub(crate) fn context() -> Result<Context, Error> {
    Context::current().ok_or(Error::OutsideApplication)
}

pub(crate) fn keep(age: Duration) -> RemoveOnFinish {
    RemoveOnFinish::Options(KeepJobs {
        age: Some(age.as_secs()),
        count: None,
        limit: None,
    })
}
