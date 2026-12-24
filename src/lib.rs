//! Laravel-style jobs on BullMQ for Laravel Rust applications.

mod job;
#[cfg(feature = "metrics")]
mod metrics;
mod queues;
#[cfg(feature = "opentelemetry")]
mod trace;

use std::any::TypeId;
use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub use bullmq;
use bullmq::options::{JobOptions as Defaults, RedisConnectionOptions};
use bullmq::types::{KeepJobs, RemoveOnFinish};
use bullmq::worker::{CancellationToken, WorkerEvent};
use bullmq::{QueueOptions, Worker, WorkerOptions};
use futures::FutureExt;
use futures::future::{join_all, try_join_all};
use laravel::config::{Config, Env, Section};
use laravel::container::{Inject, Registrar};
use laravel::context::Context;
use laravel::foundation::ServiceProvider;
use laravel::task;
use laravel_core::context::Internals;
use tokio::sync::{Mutex, OnceCell};
use tokio::time::{Instant, sleep, timeout, timeout_at};

pub use crate::job::{Attempt, Job, JobOptions, PendingDispatch};
pub use crate::queues::{Queue, Queues, Schedule};

#[derive(Clone, Section)]
pub struct BullmqConfig {
    #[env("REDIS_URL", required)]
    pub url: String,
    #[env("QUEUE_PREFIX", required)]
    pub prefix: String,
    /// How long completed jobs are kept.
    #[env("QUEUE_RETENTION_COMPLETED", default = Duration::from_hours(1).into())]
    pub completed: humantime::Duration,
    /// How long failed jobs are kept.
    #[env("QUEUE_RETENTION_FAILED", default = Duration::from_hours(7 * 24).into())]
    pub failed: humantime::Duration,
    /// How long the running jobs get to finish at shutdown.
    #[env("QUEUE_DRAIN_TIMEOUT", default = Duration::from_secs(15).into())]
    pub drain: humantime::Duration,
}

/// Runs the application's jobs inside its server process.
pub struct BullmqServiceProvider<F>(pub F);

impl<F: Fn(&mut Queues, &Config) + Clone + Send + Sync + 'static> ServiceProvider
    for BullmqServiceProvider<F>
{
    fn config(&self, config: &mut Config, env: &Env) {
        config.discover(env!("CARGO_CRATE_NAME"), env);
    }

    fn register(&self, app: &mut Registrar) {
        let configure = self.0.clone();
        app.singleton(move |app| {
            let configure = configure.clone();
            async move {
                let mut queues = Queues::default();
                configure(&mut queues, app.config());

                Ok(Bullmq::new(
                    app.config().section::<BullmqConfig>().clone(),
                    queues,
                ))
            }
        });
        app.ticks()
            .every(Duration::from_secs(15), async |bullmq: Inject<Bullmq>| {
                stop_at_shutdown(&bullmq).await?;
                bullmq.start().await
            })
            .name("bullmq")
            .immediately()
            .when(|host| host.is_server());
        #[cfg(feature = "metrics")]
        app.ticks()
            .every(Duration::from_secs(15), async |bullmq: Inject<Bullmq>| {
                stop_at_shutdown(&bullmq).await?;
                bullmq.measure().await
            })
            .name("bullmq-metrics")
            .immediately()
            .when(|host| host.is_server());
    }
}

async fn stop_at_shutdown(bullmq: &Inject<Bullmq>) -> laravel::Result<()> {
    bullmq
        .stops
        .get_or_try_init(async || {
            let (context, workers) = (current()?, bullmq.clone());
            task::background(async move {
                context.shutdown().await;
                workers.stop().await;

                Ok(())
            })
        })
        .await?;

    Ok(())
}

fn current() -> laravel::Result<Context> {
    Context::current().ok_or_else(|| laravel::Error::msg("workers run inside the application"))
}

#[derive(Default)]
struct Running {
    workers: Vec<(&'static str, Arc<Worker>)>,
    dispatched: usize,
}

pub struct Bullmq {
    config: BullmqConfig,
    queues: Queues,
    open: HashMap<&'static str, OnceCell<bullmq::Queue>>,
    running: Mutex<Running>,
    ready: AtomicBool,
    stops: OnceCell<()>,
    stopping: CancellationToken,
    #[cfg(feature = "metrics")]
    metrics: metrics::Metrics,
}

impl Bullmq {
    fn new(config: BullmqConfig, queues: Queues) -> Self {
        let open = queues
            .queues
            .keys()
            .map(|name| (*name, OnceCell::new()))
            .collect();

        Self {
            #[cfg(feature = "metrics")]
            metrics: metrics::Metrics::new(&queues),
            config,
            queues,
            open,
            running: Mutex::default(),
            ready: AtomicBool::new(false),
            stops: OnceCell::new(),
            stopping: CancellationToken::new(),
        }
    }

    /// The BullMQ queue of a registered queue, for everything the jobs don't cover.
    pub async fn queue(&self, name: &str) -> laravel::Result<bullmq::Queue> {
        let queue = self
            .open
            .get(name)
            .ok_or_else(|| laravel::Error::msg(format!("the queue `{name}` isn't registered")))?;
        let defaults = Defaults {
            remove_on_complete: Some(keep(*self.config.completed)),
            remove_on_fail: Some(keep(*self.config.failed)),
            ..Default::default()
        };
        let options = QueueOptions {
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
    async fn measure(&self) -> laravel::Result<()> {
        let measured = tokio::select! {
            biased;
            () = self.stopping.cancelled() => Vec::new(),
            measured = join_all(self.queues.queues.keys().map(async |name| {
                let measured = within(&format!("measure the queue `{name}`"), async {
                    self.metrics.measure(name, &self.queue(name).await?).await
                })
                .await;
                if measured.is_err() {
                    self.metrics.forget(name);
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

    pub(crate) fn queue_of<J: Job>(
        &self,
        queue: &'static str,
    ) -> laravel::Result<impl Future<Output = laravel::Result<bullmq::Queue>>> {
        self.queues
            .jobs
            .get(&(queue, J::NAME))
            .filter(|handler| handler.job == TypeId::of::<J>())
            .ok_or_else(|| {
                laravel::Error::msg(format!(
                    "the job `{}` isn't registered on the queue `{queue}`: add it to the `BullmqServiceProvider`",
                    J::NAME
                ))
            })?;

        Ok(self.queue(queue))
    }

    /// Whether the workers started and no shutdown began, for the readiness probe. It doesn't notice when Redis goes away later.
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire) && !self.stopping.is_cancelled()
    }

    /// Sets the limits and schedules, then starts the workers. Later calls only plan the runs that a crash lost. The server calls it until it succeeds, and then keeps calling it.
    pub async fn start(&self) -> laravel::Result<()> {
        tokio::select! {
            biased;
            () = self.stopping.cancelled() => Ok(()),
            started = self.set_up() => started,
        }
    }

    async fn set_up(&self) -> laravel::Result<()> {
        let mut running = self.running.lock().await;
        if self.is_ready() {
            return within("repair the schedules", self.repair()).await;
        }
        if running.workers.is_empty() {
            running.workers = within("prepare the workers", self.prepare()).await?;
            for (name, worker) in &running.workers {
                worker.run().await?;
                tokio::spawn(report(name, Arc::clone(worker)));
            }
        }
        for (data, dispatch) in self.queues.at_start.iter().skip(running.dispatched) {
            within("dispatch the first jobs", dispatch(data.clone())).await?;
            running.dispatched += 1;
        }
        self.ready.store(true, Ordering::Release);
        tracing::info!(workers = running.workers.len(), "Started the workers.");

        Ok(())
    }

    async fn repair(&self) -> laravel::Result<()> {
        try_join_all(
            self.queues
                .schedules
                .iter()
                .map(async |schedule| schedule.repair(&self.queue(schedule.queue).await?).await),
        )
        .await?;

        Ok(())
    }

    async fn prepare(&self) -> laravel::Result<Vec<(&'static str, Arc<Worker>)>> {
        self.queues.check()?;
        for (name, settings) in &self.queues.queues {
            self.limit(&self.queue(name).await?, settings).await?;
        }
        try_join_all(
            self.queues
                .schedules
                .iter()
                .map(async |schedule| schedule.ensure(&self.queue(schedule.queue).await?).await),
        )
        .await?;
        let mut workers = Vec::new();
        for (name, settings) in &self.queues.queues {
            workers.push((*name, Arc::new(self.worker(name, settings).await?)));
        }

        Ok(workers)
    }

    async fn limit(&self, queue: &bullmq::Queue, settings: &Queue) -> laravel::Result<()> {
        match settings.global_concurrency {
            Some(jobs) => queue.set_global_concurrency(jobs).await?,
            None => queue.remove_global_concurrency().await?,
        }
        match settings.rate {
            Some((jobs, per)) => queue.set_global_rate_limit(jobs, millis(per)).await?,
            None => queue.remove_global_rate_limit().await?,
        }

        Ok(())
    }

    async fn worker(&self, name: &'static str, settings: &Queue) -> laravel::Result<Worker> {
        let context = current()?;
        let (stopping, lock) = (self.stopping.clone(), settings.lock);
        #[cfg(feature = "metrics")]
        let metrics = self.metrics.clone();
        let handlers: Arc<HashMap<_, _>> = Arc::new(
            self.queues
                .jobs
                .iter()
                .filter(|((queue, _), _)| *queue == name)
                .map(|((_, job), handler)| (*job, handler.run))
                .collect(),
        );
        let processor = move |job: bullmq::Job, _| {
            let run = handlers.get(job.name()).copied();
            // TODO: @cenk1cenk2 drop laravel-rust-core once laravel-rust can open a new context publicly
            let context = context.of_application();
            let attempt = Arc::new(Attempt::new(job.clone(), stopping.clone()));
            #[cfg(feature = "metrics")]
            let metrics = metrics.clone();

            async move {
                let Some(run) = run else {
                    return Err(bullmq::Error::ProcessingError(format!(
                        "no job of the queue is named `{}`",
                        job.name()
                    )));
                };
                let Ok(Ok(deadline)) = timeout(lock / 3, renew(&job, lock)).await else {
                    tracing::error!(
                        queue = name,
                        job = job.name(),
                        id = job.id(),
                        "Left the job to the next worker, because its lock isn't confirmed."
                    );
                    return Err(bullmq::Error::Delayed);
                };
                if attempt.is_stopping() {
                    return Err(release(&job, Duration::ZERO).await);
                }
                let work = async {
                    #[cfg(feature = "metrics")]
                    let started = Instant::now();
                    let result = tokio::select! {
                        result = AssertUnwindSafe(context.run_work(run(job.data().clone(), Arc::clone(&attempt)))).catch_unwind() => Some(result.unwrap_or_else(|_| Err(laravel::Error::msg("the job panicked")))),
                        () = lost(&job, lock, deadline) => None,
                    };
                    #[cfg(any(feature = "metrics", feature = "opentelemetry"))]
                    let outcome = Outcome::of(result.as_ref(), &attempt);
                    #[cfg(feature = "metrics")]
                    {
                        let (queue, job_name) = (name, job.name().to_owned());
                        metrics
                            .duration
                            .get_or_create(&metrics::JobLabels {
                                queue,
                                job_name: job_name.clone(),
                            })
                            .observe(started.elapsed().as_secs_f64());
                        metrics
                            .attempts
                            .get_or_create(&metrics::AttemptLabels {
                                queue,
                                job_name,
                                outcome,
                            })
                            .inc();
                    }
                    #[cfg(feature = "opentelemetry")]
                    trace::end(outcome, result.as_ref());
                    match (result, attempt.released()) {
                        (None, _) => {
                            tracing::error!(
                                queue = name,
                                job = job.name(),
                                id = job.id(),
                                "Stopped the job, because its lock is lost."
                            );
                            Err(bullmq::Error::Delayed)
                        }
                        (Some(Ok(())), None) => Ok(serde_json::Value::Null),
                        (Some(Ok(())), Some(wait)) => Err(release(&job, wait).await),
                        (Some(Err(error)), _) => {
                            let error = format!("{error:#}");
                            tracing::error!(queue = name, job = job.name(), id = job.id(), attempt = attempt.number(), last = attempt.is_last(), %error, "The job failed.");
                            Err(bullmq::Error::ProcessingError(error))
                        }
                    }
                };
                #[cfg(feature = "opentelemetry")]
                let work = trace::traced(trace::span(name, &job, &attempt), work);

                work.await
            }
        };
        let options = WorkerOptions {
            connection: self.connection(),
            prefix: self.config.prefix.clone(),
            concurrency: settings.concurrency,
            lock_duration: millis(lock),
            stalled_interval: millis(lock),
            skip_lock_renewal: true,
            autorun: false,
            remove_on_complete: Some(keep(*self.config.completed)),
            remove_on_fail: Some(keep(*self.config.failed)),
            ..Default::default()
        };

        Ok(Worker::with_options(name, processor, options).await?)
    }

    /// Stops taking jobs and waits for the running ones, up to the configured time.
    pub async fn stop(&self) {
        self.stopping.cancel();
        #[cfg(feature = "metrics")]
        self.metrics.forget_all();
        let workers = std::mem::take(&mut self.running.lock().await.workers);
        join_all(workers.iter().map(|(name, worker)| async move {
            if let Err(error) = worker.close(millis(*self.config.drain)).await {
                tracing::error!(queue = name, %error, "Failed to close the worker.");
            }
            let running = worker.active_count().await;
            if running > 0 {
                tracing::error!(queue = name, running, "Stopped with jobs still running.");
            }
        }))
        .await;
        tracing::info!(workers = workers.len(), "Stopped the workers.");
    }

    fn connection(&self) -> RedisConnectionOptions {
        RedisConnectionOptions {
            url: self.config.url.clone(),
            ..Default::default()
        }
    }
}

/// What the worker decided at the end of an attempt. Redis may still refuse it.
#[cfg(any(feature = "metrics", feature = "opentelemetry"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Outcome {
    Completed,
    /// Put back without using up a try.
    Released,
    /// Failed with tries left.
    Retried,
    /// Failed for good.
    Failed,
    /// Stopped, because another worker may own the job.
    Lost,
}

#[cfg(any(feature = "metrics", feature = "opentelemetry"))]
impl Outcome {
    #[cfg(feature = "metrics")]
    const ALL: [Self; 5] = [
        Self::Completed,
        Self::Released,
        Self::Retried,
        Self::Failed,
        Self::Lost,
    ];

    fn of(result: Option<&laravel::Result<()>>, attempt: &Attempt) -> Self {
        match result {
            None => Self::Lost,
            Some(Ok(())) if attempt.released().is_some() => Self::Released,
            Some(Ok(())) => Self::Completed,
            Some(Err(_)) if attempt.is_last() => Self::Failed,
            Some(Err(_)) => Self::Retried,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Released => "released",
            Self::Retried => "retried",
            Self::Failed => "failed",
            Self::Lost => "lost",
        }
    }
}

/// Puts the job back without using up a try. The stalled check recovers a job whose move failed.
async fn release(job: &bullmq::Job, wait: Duration) -> bullmq::Error {
    if let Err(error) = job.move_to_delayed(millis(now() + wait)).await {
        tracing::error!(queue = job.queue_name(), job = job.name(), id = job.id(), %error, "Failed to release the job.");
    }

    bullmq::Error::Delayed
}

/// Renews the lock, and returns when the job has to stop unless it's renewed again.
async fn renew(job: &bullmq::Job, lock: Duration) -> bullmq::Result<Instant> {
    let started = Instant::now();
    job.extend_lock(job.token().unwrap_or_default(), millis(lock))
        .await?;

    Ok(started + lock - lock / 10)
}

/// Keeps the lock, and resolves before another worker may own the job.
async fn lost(job: &bullmq::Job, lock: Duration, mut deadline: Instant) {
    while timeout_at(deadline, sleep(lock / 3)).await.is_ok() {
        match timeout_at(deadline, renew(job, lock)).await {
            Ok(Ok(renewed)) => deadline = renewed,
            Err(_) | Ok(Err(bullmq::Error::JobLocked(_))) => return,
            Ok(Err(error)) => {
                tracing::warn!(queue = job.queue_name(), job = job.name(), id = job.id(), %error, "Failed to renew the lock of the job.")
            }
        }
    }
}

async fn report(queue: &'static str, worker: Arc<Worker>) {
    while let Some(event) = worker.next_event().await {
        match event {
            WorkerEvent::Error(error) => {
                tracing::error!(queue, %error, "The worker reported an error.")
            }
            WorkerEvent::Closed => break,
            _ => {}
        }
    }
}

/// BullMQ waits without a limit when Redis accepts a connection and never answers.
async fn within<T>(
    what: &str,
    work: impl Future<Output = laravel::Result<T>>,
) -> laravel::Result<T> {
    timeout(Duration::from_secs(10), work)
        .await
        .unwrap_or_else(|_| {
            Err(laravel::Error::msg(format!(
                "Redis took too long to {what}"
            )))
        })
}

fn keep(age: Duration) -> RemoveOnFinish {
    RemoveOnFinish::Options(KeepJobs {
        age: Some(age.as_secs()),
        count: None,
        limit: None,
    })
}

fn now() -> Duration {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}
