use std::any::TypeId;
use std::fmt;
use std::mem;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bullmq::options::JobOptions as Defaults;
use bullmq::types::{KeepJobs, RemoveOnFinish, RetryOptions};
use bullmq::worker::CancellationToken;
use bullmq::{QueueEvents, QueueEventsOptions, Worker};
use futures::future::{join_all, try_join_all};
use laravel::container::Inject;
use laravel::context::Context;
use laravel_core::context::Internals;
use tokio::sync::{Mutex, OnceCell, watch};
use tokio::time::{Instant, timeout, timeout_at};

use crate::connection::{Connection, Server};
#[cfg(feature = "metrics")]
use crate::metrics::Metrics;
use crate::{Config, Error, Job, JobState, Operation, QueueOptions, Queues, millis, worker};

#[derive(Default)]
struct Running {
    server: Option<Arc<Server>>,
    workers: Vec<(&'static str, Arc<Worker>)>,
    /// Stops the jobs of these workers once others take their place.
    replaced: CancellationToken,
    dispatched: usize,
}

/// How many jobs a queue holds in each state, from [`Bullmq::sizes`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct QueueSizes {
    /// The jobs that are ready for a worker, also with a priority or on a paused queue.
    pub pending: u64,
    /// The jobs that wait out a delay from their dispatch, a schedule, a release or a retry.
    pub delayed: u64,
    /// The jobs that a worker runs.
    pub reserved: u64,
    /// The parents whose children aren't done.
    pub waiting_children: u64,
    /// The jobs that completed and are still kept.
    pub completed: u64,
    /// The jobs that failed for good and are still kept.
    pub failed: u64,
}

/// How long `BullMQ` keeps the finished jobs of a queue.
pub(crate) struct Retention {
    pub(crate) completed: RemoveOnFinish,
    pub(crate) failed: RemoveOnFinish,
}

/// The queues of the application and their workers, as a service of the application that the [`ServiceProvider`](crate::ServiceProvider) adds. Its `Debug` output hides the password of Redis.
pub struct Bullmq {
    pub(crate) config: Config,
    pub(crate) queues: Queues,
    pub(crate) connection: Connection,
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
        let connection = Connection::new(&config, queues.limits.keys().copied().collect())?;

        Ok(Self {
            #[cfg(feature = "metrics")]
            metrics: Metrics::new(&queues),
            config,
            queues,
            connection,
            running: Mutex::default(),
            ready: AtomicBool::new(false),
            stops: OnceCell::new(),
            stopping: CancellationToken::new(),
            deadline: watch::Sender::new(None),
        })
    }

    /// The `BullMQ` queue of a registered queue, for everything the jobs don't cover. The name is a string or the application's own enum, such as one that derives `strum::IntoStaticStr`.
    ///
    /// It isn't limited by [`Config::redis_timeout`], and neither is what the queue does. With Sentinels, get it again for each use, because one from before a failover stays with the old primary.
    ///
    /// # Errors
    ///
    /// Fails with [`Error::UnknownQueue`] for a queue that isn't registered, and with [`Error::Bullmq`] when Redis can't be reached.
    pub async fn queue(&self, name: impl Into<&'static str>) -> Result<bullmq::Queue, Error> {
        let name = name.into();
        self.check_queue(name)?;
        let server = self.connection.server().await?;
        let queue = server.queues.get(name).ok_or(Error::UnknownQueue(name))?;
        let retention = self.retention(name);
        let defaults = Defaults {
            remove_on_complete: Some(retention.completed),
            remove_on_fail: Some(retention.failed),
            ..Default::default()
        };
        let options = bullmq::QueueOptions {
            connection: server.options.clone(),
            prefix: self.config.prefix.clone(),
            default_job_options: defaults,
            ..Default::default()
        };

        Ok(queue
            .get_or_try_init(|| bullmq::Queue::with_options(name, options))
            .await?
            .clone())
    }

    /// The events of a registered queue from now on, in every process, such as a job's progress or its end. Read them with `next_event`, and `close` them at the end.
    ///
    /// It opens a connection of its own, which [`Config::redis_timeout`] doesn't limit, and which doesn't follow a failover of the Sentinels. An event right after the return can be missed, because the first read starts in the background.
    ///
    /// # Errors
    ///
    /// Fails with [`Error::UnknownQueue`] for a queue that isn't registered, and with [`Error::Bullmq`] when Redis can't be reached.
    pub async fn events(&self, queue: impl Into<&'static str>) -> Result<QueueEvents, Error> {
        let queue = queue.into();
        self.check_queue(queue)?;
        let options = QueueEventsOptions {
            connection: self.connection.server().await?.options.clone(),
            prefix: self.config.prefix.clone(),
            ..Default::default()
        };

        Ok(QueueEvents::with_options(queue, options).await?)
    }

    /// Lets no job of the queue start, in any process, until it's [resumed](Self::resume). Running jobs finish, and dispatches are still stored. A restart doesn't resume the queue.
    ///
    /// # Errors
    ///
    /// Fails with [`Error::UnknownQueue`] for a queue that isn't registered, with [`Error::Timeout`] when Redis is too slow, and with [`Error::Bullmq`] when it refuses the change.
    pub async fn pause(&self, queue: impl Into<&'static str>) -> Result<(), Error> {
        let queue = queue.into();

        self.within(Operation::PauseQueue { queue }, async {
            Ok(self.queue(queue).await?.pause().await?)
        })
        .await
    }

    /// Lets the jobs of a [paused](Self::pause) queue start again.
    ///
    /// # Errors
    ///
    /// Fails like [`pause`](Self::pause).
    pub async fn resume(&self, queue: impl Into<&'static str>) -> Result<(), Error> {
        let queue = queue.into();

        self.within(Operation::ResumeQueue { queue }, async {
            Ok(self.queue(queue).await?.resume().await?)
        })
        .await
    }

    /// Whether the queue is [paused](Self::pause).
    ///
    /// # Errors
    ///
    /// Fails like [`pause`](Self::pause).
    pub async fn is_paused(&self, queue: impl Into<&'static str>) -> Result<bool, Error> {
        let queue = queue.into();

        self.within(Operation::MeasureQueue { queue }, async {
            Ok(self.queue(queue).await?.is_paused().await?)
        })
        .await
    }

    /// Counts the jobs of the queue.
    ///
    /// # Errors
    ///
    /// Fails like [`pause`](Self::pause).
    pub async fn sizes(&self, queue: impl Into<&'static str>) -> Result<QueueSizes, Error> {
        let queue = queue.into();
        let counts = self
            .within(Operation::MeasureQueue { queue }, async {
                Ok(self.queue(queue).await?.get_job_counts().await?)
            })
            .await?;

        Ok(QueueSizes {
            pending: counts.waiting + counts.prioritized + counts.paused,
            delayed: counts.delayed,
            reserved: counts.active,
            waiting_children: counts.waiting_children,
            completed: counts.completed,
            failed: counts.failed,
        })
    }

    /// Deletes the jobs of the queue that were pending or delayed at the call. The next run of each schedule stays, and so do running jobs, finished ones and parents that wait for their children.
    ///
    /// A parent whose last open child is deleted goes with it on the same queue, and runs on another one. `BullMQ` doesn't find a parent that a schedule started, so that one waits for good until it's [removed](Self::remove). When it's the last run of its schedule, [`unschedule`](Self::unschedule) that first.
    ///
    /// `BullMQ` looks at 10,000 jobs at once, so on a queue with that many schedules some jobs behind their runs can stay.
    ///
    /// # Errors
    ///
    /// Fails like [`pause`](Self::pause). Some of the jobs may then be deleted.
    pub async fn clear(&self, queue: impl Into<&'static str>) -> Result<(), Error> {
        let queue = queue.into();
        let started = Instant::now();

        self.within(Operation::ClearQueue { queue }, async {
            let queue = self.queue(queue).await?;
            // BullMQ's own `drain` loses track of other jobs while the next run of a schedule is due.
            for state in [JobState::Pending, JobState::Delayed] {
                for list in state.lists() {
                    // A batch that skipped the run of a schedule looks like the last one.
                    while !queue
                        .clean(millis(started.elapsed()), 0, list)
                        .await?
                        .is_empty()
                    {}
                }
            }

            Ok(())
        })
        .await
    }

    /// Deletes a job by its [id](crate::PendingDispatch::id), with its children, and returns whether it's gone. It returns `false` and leaves everything as it is while the job or one of its children runs.
    ///
    /// # Errors
    ///
    /// Fails like [`pause`](Self::pause), and for the next run of a schedule, which [`unschedule`](Self::unschedule) removes.
    pub async fn remove(
        &self,
        queue: impl Into<&'static str>,
        id: impl AsRef<str>,
    ) -> Result<bool, Error> {
        let (queue, id) = (queue.into(), id.as_ref());
        let operation = Operation::UpdateJob {
            queue,
            id: id.to_owned(),
        };

        self.within(operation, async {
            if self.stored(queue, id).await?.is_none() {
                return Ok(true);
            }

            Ok(self.queue(queue).await?.remove(id).await?)
        })
        .await
    }

    /// Runs the failed jobs that the queue still keeps again, with all of their tries, and returns how many it put back. To retry a job with failed children, first retry the children and let them finish.
    ///
    /// # Errors
    ///
    /// Fails like [`pause`](Self::pause). The jobs before the failure are already put back, so call it again for the rest.
    pub async fn retry_failed(&self, queue: impl Into<&'static str>) -> Result<usize, Error> {
        let queue = queue.into();

        self.within(Operation::RetryJobs { queue }, async {
            let mut retried = 0;
            for job in &mut self.queue(queue).await?.get_failed(0, -1).await? {
                retried += usize::from(Self::put_back(job).await?);
            }

            Ok(retried)
        })
        .await
    }

    /// Runs a failed job again by its [id](crate::PendingDispatch::id), with all of its tries, and returns whether it was a failed one.
    ///
    /// # Errors
    ///
    /// Fails like [`pause`](Self::pause).
    pub async fn retry(
        &self,
        queue: impl Into<&'static str>,
        id: impl AsRef<str>,
    ) -> Result<bool, Error> {
        let queue = queue.into();

        self.within(Operation::RetryJobs { queue }, async {
            match self.stored(queue, id.as_ref()).await? {
                Some(mut job) => Self::put_back(&mut job).await,
                None => Ok(false),
            }
        })
        .await
    }

    async fn put_back(job: &mut bullmq::Job) -> Result<bool, Error> {
        let options = RetryOptions {
            reset_attempts_made: true,
            reset_attempts_started: true,
        };

        match job.retry("failed", Some(options)).await {
            Ok(()) => Ok(true),
            Err(error @ bullmq::Error::Redis(_)) => Err(error.into()),
            // It isn't a failed job, or someone else retried or removed it in the meantime.
            Err(_) if !job.is_failed().await? => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    pub(crate) fn retention(&self, queue: &str) -> Retention {
        let limits = self.queues.limits.get(queue);
        let completed = limits.and_then(|limits| limits.retention_completed);
        let failed = limits.and_then(|limits| limits.retention_failed);

        Retention {
            completed: keep(
                completed.unwrap_or(*self.config.retention_completed),
                limits.and_then(|limits| limits.most_completed),
            ),
            failed: keep(
                failed.unwrap_or(*self.config.retention_failed),
                limits.and_then(|limits| limits.most_failed),
            ),
        }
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

    fn check_queue(&self, name: &'static str) -> Result<(), Error> {
        if self.queues.limits.contains_key(name) {
            Ok(())
        } else {
            Err(Error::UnknownQueue(name))
        }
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

        let result = timeout(limit, work)
            .await
            .unwrap_or(Err(Error::Timeout { operation, limit }));
        if let Err(Error::Timeout { .. } | Error::Bullmq(bullmq::Error::Redis(_))) = result {
            self.connection.recheck();
        }

        result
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
        self.connection.recheck();
        let server = self
            .within(Operation::FindPrimary, self.connection.server())
            .await?;
        let old = running.server.take_if(|old| !Arc::ptr_eq(old, &server));
        if old.is_some() {
            tracing::warn!("The primary of Redis moved, so the workers start again.");
            self.ready.store(false, Ordering::Release);
            mem::take(&mut running.replaced).cancel();
            join_all(running.workers.iter().map(|(_, worker)| worker.close(0))).await;
            running.workers.clear();
        }
        if self.is_ready() && running.server.is_some() {
            return self.repair().await;
        }
        if running.server.is_none() {
            running.workers = self.prepare(&running.replaced).await?;
            for (name, worker) in &running.workers {
                worker.run().await?;
                tokio::spawn(worker::report(name, Arc::clone(worker)));
            }
            running.server = Some(server);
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

    async fn prepare(
        &self,
        replaced: &CancellationToken,
    ) -> Result<Vec<(&'static str, Arc<Worker>)>, Error> {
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
                    self.worker(queue, options, replaced.clone()),
                )
                .await?;
            workers.push((queue, Arc::new(worker)));
        }

        Ok(workers)
    }

    pub(crate) async fn limit(queue: &bullmq::Queue, options: &QueueOptions) -> Result<(), Error> {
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

fn keep(age: Duration, count: Option<usize>) -> RemoveOnFinish {
    RemoveOnFinish::Options(KeepJobs {
        age: Some(age.as_secs()),
        count,
        limit: None,
    })
}
