use std::fmt;
use std::future::{Future, IntoFuture};
use std::panic::{RefUnwindSafe, UnwindSafe};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use bullmq::options::DeduplicationOptions;
use bullmq::types::BackoffStrategy;
use bullmq::worker::CancellationToken;
use bullmq::{FlowJob, FlowProducer};
use futures::future::BoxFuture;
use laravel::time::ExactDuration;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::manager::keep;
use crate::queues::unserializable;
use crate::{Bullmq, Error, Operation, millis};

/// A struct with a handler, which `BullMQ` keeps and runs later. The fields are the job's data. Register it with [`Queues::job`](crate::Queues::job).
pub trait Job: Serialize + DeserializeOwned + Send + Sync + 'static {
    /// The name that the queue stores the job under and finds it by.
    const NAME: &'static str;

    /// The job's queue, retries and duplicates. Runs on each dispatch, so it can read the config. The queue must stay the same while the application runs.
    #[must_use]
    fn options() -> JobOptions {
        JobOptions::new()
    }

    /// Tells apart the dispatches that [`JobOptions::debounce_for`], [`JobOptions::throttle_for`] and [`JobOptions::unique`] compare. By default all dispatches of the job are duplicates of each other.
    fn deduplication_id(&self) -> String {
        String::new()
    }

    /// Runs the job. An error or a panic fails the try, and `BullMQ` keeps its text with the job. The future is dropped when another worker may own the job, so every step has to be safe to repeat.
    fn handle(self, attempt: &Attempt) -> impl Future<Output = laravel::Result<()>> + Send;

    /// Await the result to push the job, which needs Redis but no running worker. `Ok` means that `BullMQ` took the dispatch, also when it dropped it as a duplicate.
    ///
    /// Awaiting fails with [`Error::UnknownJob`] for a job that isn't registered, with [`Error::NoTries`] or [`Error::UnserializableJob`] for one that can't run or be stored, with [`Error::Container`] in an application without the [`ServiceProvider`](crate::ServiceProvider), and with [`Error::Bullmq`] when Redis refuses the job.
    ///
    /// It fails with [`Error::Timeout`] when Redis is away or takes longer than [`Config::redis_timeout`](crate::Config::redis_timeout). The job may still have been stored then, so a second dispatch can run it twice, unless a rule for duplicates drops one.
    ///
    /// With [children](PendingDispatch::after), each of them is checked like the job itself, and none of the jobs is stored when one is refused. After a timeout, either all of them were stored or none.
    ///
    /// # Panics
    ///
    /// Awaiting panics outside of an application, as `laravel::resolve` does.
    fn dispatch(self) -> PendingDispatch<Self> {
        PendingDispatch {
            job: self,
            options: Self::options(),
            delay: None,
            children: Vec::new(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Duplicates {
    Run,
    Debounce(Duration),
    Throttle(Duration),
    Unique,
}

/// The queue of a job, its retries and what happens to its duplicates.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JobOptions {
    pub(crate) queue: &'static str,
    pub(crate) tries: u32,
    backoff: Option<Duration>,
    duplicates: Duplicates,
}

impl Default for JobOptions {
    fn default() -> Self {
        Self {
            queue: "default",
            tries: 1,
            backoff: None,
            duplicates: Duplicates::Run,
        }
    }
}

impl JobOptions {
    /// One try on the queue `default`, where every duplicate runs.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Runs the job on this queue. The name is a string or the application's own enum, such as one that derives `strum::IntoStaticStr`.
    #[must_use]
    pub fn queue(mut self, queue: impl Into<&'static str>) -> Self {
        self.queue = queue.into();
        self
    }

    /// Runs the job at most this many times, which has to be at least once. Unlike in Laravel, a release doesn't count.
    #[must_use]
    pub fn tries(mut self, tries: u32) -> Self {
        self.tries = tries;
        self
    }

    /// Waits this long before the first retry, and twice as long before each next one.
    #[must_use]
    pub fn exponential_backoff(mut self, base: impl Into<ExactDuration>) -> Self {
        self.backoff = Some(*base.into());
        self
    }

    /// Holds each dispatch this long, and a later duplicate replaces the held one. The latest duplicate that arrives during a run runs after it.
    ///
    /// Only a held job is replaced. A job that is due but still waits for a free worker or the rate limit stays, and drops its duplicates.
    #[must_use]
    pub fn debounce_for(mut self, delay: impl Into<ExactDuration>) -> Self {
        self.duplicates = Duplicates::Debounce(*delay.into());
        self
    }

    /// Holds the first dispatch this long, and drops the duplicates that arrive while it waits. The latest duplicate that arrives during a run runs after it. This compares duplicates only, so it's no rate limit.
    #[must_use]
    pub fn throttle_for(mut self, delay: impl Into<ExactDuration>) -> Self {
        self.duplicates = Duplicates::Throttle(*delay.into());
        self
    }

    /// Drops duplicates until the job finishes or fails for good.
    #[must_use]
    pub fn unique(mut self) -> Self {
        self.duplicates = Duplicates::Unique;
        self
    }

    /// The retries only. The queue and the rule for duplicates belong to a dispatch.
    pub(crate) fn to_bullmq(&self) -> bullmq::JobOptions {
        bullmq::JobOptions {
            attempts: Some(self.tries),
            backoff: self
                .backoff
                .map(|base| BackoffStrategy::Exponential(millis(base))),
            ..Default::default()
        }
    }
}

/// A job on its way to the queue, from [`Job::dispatch`]. Awaiting it pushes the job, and says there what it fails with.
#[derive(Debug)]
#[must_use = "a job is dispatched only when the dispatch is awaited"]
pub struct PendingDispatch<J> {
    job: J,
    options: JobOptions,
    delay: Option<Duration>,
    children: Vec<Node>,
}

impl<J: Job> PendingDispatch<J> {
    /// Replaces the wait of `debounce_for` and `throttle_for`.
    pub fn delay(mut self, delay: impl Into<ExactDuration>) -> Self {
        self.delay = Some(*delay.into());
        self
    }

    /// Replaces the job's rule for duplicates with [`JobOptions::debounce_for`].
    pub fn debounce_for(mut self, delay: impl Into<ExactDuration>) -> Self {
        self.options = self.options.debounce_for(delay);
        self
    }

    /// Replaces the job's rule for duplicates with [`JobOptions::throttle_for`].
    pub fn throttle_for(mut self, delay: impl Into<ExactDuration>) -> Self {
        self.options = self.options.throttle_for(delay);
        self
    }

    /// Replaces the job's rule for duplicates with [`JobOptions::unique`].
    pub fn unique(mut self) -> Self {
        self.options = self.options.unique();
        self
    }

    /// Runs the child before this job. When the child fails for good, this job fails without running. Call it once per child, and give a child its own children to run them first.
    ///
    /// A job and its children are a flow, which is stored in one step. Each job keeps its queue, tries and backoff. A flow compares no duplicates, so `debounce_for`, `throttle_for` and `unique` don't apply to any of its jobs, also when they're set on the dispatch. Only [`delay`](Self::delay) holds a job back, and for a job with children it counts from the end of the last one.
    pub fn after<C: Job>(mut self, child: PendingDispatch<C>) -> Self {
        let mut child = child.into_node();
        child.options.fail_parent_on_failure = Some(true);
        self.children.push(child);
        self
    }

    /// Runs the child before this job, which also runs when the child fails for good. The `get_ignored_children_failures` of [`Attempt::job`] then has the error. Everything else is as with [`after`](Self::after).
    pub fn after_any<C: Job>(mut self, child: PendingDispatch<C>) -> Self {
        let mut child = child.into_node();
        child.options.ignore_dependency_on_failure = Some(true);
        self.children.push(child);
        self
    }

    fn into_node(self) -> Node {
        Node {
            queue: self.options.queue,
            job: J::NAME,
            registered: Bullmq::runs::<J>,
            data: serde_json::to_value(&self.job).map_err(unserializable::<J>),
            options: bullmq::JobOptions {
                delay: self.delay.map(millis),
                ..self.options.to_bullmq()
            },
            children: self.children,
        }
    }

    async fn send(self) -> Result<(), Error> {
        if !self.children.is_empty() {
            return self.into_node().send().await;
        }
        let bullmq = laravel::resolve::<Bullmq>()
            .await
            .map_err(|error| Error::Container(error.into()))?;
        let (queue, job) = (self.options.queue, J::NAME);
        if !bullmq.runs::<J>(queue) {
            return Err(Error::UnknownJob { queue, job });
        }
        if self.options.tries == 0 {
            return Err(Error::NoTries { queue, job });
        }
        let data = serde_json::to_value(&self.job).map_err(unserializable::<J>)?;
        let (replace, last, wait) = match self.options.duplicates {
            Duplicates::Run => (None, None, Duration::ZERO),
            Duplicates::Debounce(delay) => (Some(true), Some(true), delay),
            Duplicates::Throttle(delay) => (Some(false), Some(true), delay),
            Duplicates::Unique => (Some(false), Some(false), Duration::ZERO),
        };
        let options = bullmq::JobOptions {
            delay: Some(millis(self.delay.unwrap_or(wait))),
            deduplication: replace.map(|replace| DeduplicationOptions {
                id: format!("{}:{}", J::NAME, self.job.deduplication_id()),
                ttl: None,
                extend: None,
                replace: Some(replace),
                reschedule: None,
                keep_last_if_active: last,
            }),
            ..self.options.to_bullmq()
        };

        bullmq
            .within(Operation::DispatchJob { queue, job }, async {
                bullmq
                    .queue(queue)
                    .await?
                    .add(job, data)
                    .options(options)
                    .await?;

                Ok(())
            })
            .await
    }
}

impl<J: Job> IntoFuture for PendingDispatch<J> {
    type Output = Result<(), Error>;
    type IntoFuture = BoxFuture<'static, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.send())
    }
}

/// A job of a flow, without its type.
struct Node {
    queue: &'static str,
    job: &'static str,
    registered: fn(&Bullmq, &'static str) -> bool,
    data: Result<Value, Error>,
    options: bullmq::JobOptions,
    children: Vec<Self>,
}

// The error in `data` boxes a trait object, which would take these traits away from `PendingDispatch`.
impl UnwindSafe for Node {}
impl RefUnwindSafe for Node {}

impl Node {
    async fn send(self) -> Result<(), Error> {
        let bullmq = laravel::resolve::<Bullmq>()
            .await
            .map_err(|error| Error::Container(error.into()))?;
        let (queue, job) = (self.queue, self.job);
        let flow = self.into_flow(&bullmq)?;

        bullmq
            .within(Operation::DispatchJob { queue, job }, async {
                let connection = bullmq.queue(queue).await?.connection().clone();
                FlowProducer::with_connection(connection, Some(bullmq.config.prefix.clone()))?
                    .add(flow)
                    .await?;

                Ok(())
            })
            .await
    }

    fn into_flow(self, bullmq: &Bullmq) -> Result<FlowJob, Error> {
        let (queue, job) = (self.queue, self.job);
        if !(self.registered)(bullmq, queue) {
            return Err(Error::UnknownJob { queue, job });
        }
        if self.options.attempts == Some(0) {
            return Err(Error::NoTries { queue, job });
        }
        let options = bullmq::JobOptions {
            remove_on_complete: Some(keep(*bullmq.config.retention_completed)),
            remove_on_fail: Some(keep(*bullmq.config.retention_failed)),
            ..self.options
        };

        Ok(FlowJob::new(job, queue, self.data?)?
            .options(options)
            .children(
                self.children
                    .into_iter()
                    .map(|child| child.into_flow(bullmq))
                    .collect::<Result<_, _>>()?,
            ))
    }
}

// The data stays out, because it can hold what the job's own `Debug` hides.
impl fmt::Debug for Node {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Node")
            .field("queue", &self.queue)
            .field("job", &self.job)
            .field("children", &self.children)
            .finish_non_exhaustive()
    }
}

/// One run of a job.
#[derive(Debug)]
pub struct Attempt {
    job: bullmq::Job,
    queue: &'static str,
    stopping: CancellationToken,
    released: Mutex<Option<Duration>>,
}

impl Attempt {
    pub(crate) fn new(job: bullmq::Job, queue: &'static str, stopping: CancellationToken) -> Self {
        Self {
            job,
            queue,
            stopping,
            released: Mutex::default(),
        }
    }

    /// The `BullMQ` job as the worker received it, for everything the attempt doesn't cover, such as when it was dispatched or how often it started. It's the counterpart of [`Bullmq::queue`].
    ///
    /// The worker holds the lock of the job and ends it, so use [`release`](Self::release) and the result of [`Job::handle`] to do that.
    #[must_use]
    pub fn job(&self) -> &bullmq::Job {
        &self.job
    }

    /// The id that `BullMQ` gave the job when it was dispatched.
    #[must_use]
    pub fn id(&self) -> &str {
        self.job.id()
    }

    /// The name of the job, which is its [`Job::NAME`].
    #[must_use]
    pub fn name(&self) -> &str {
        self.job.name()
    }

    /// The queue that the job came from.
    #[must_use]
    pub fn queue(&self) -> &str {
        self.queue
    }

    /// The number of this try, starting at 1. A run after a release keeps its number.
    #[must_use]
    pub fn number(&self) -> u32 {
        self.job.attempts_made() + 1
    }

    /// Whether an error now fails the job for good.
    #[must_use]
    pub fn is_last(&self) -> bool {
        self.number() >= self.job.opts().attempts.unwrap_or(1)
    }

    /// Runs the job again after the delay, once `handle` returns without an error. Unlike Laravel's, this release doesn't use up a try.
    pub fn release(&self, delay: impl Into<ExactDuration>) {
        *self.released.lock().unwrap_or_else(PoisonError::into_inner) = Some(*delay.into());
    }

    /// Resolves when the process shuts down. A long job waits for it at the points where it can resume, and [releases](Self::release) itself to the next process.
    pub async fn stopping(&self) {
        self.stopping.cancelled().await;
    }

    /// Whether the process shuts down. A long job asks between its steps, and [releases](Self::release) itself to the next process when it is so.
    #[must_use]
    pub fn is_stopping(&self) -> bool {
        self.stopping.is_cancelled()
    }

    pub(crate) fn released(&self) -> Option<Duration> {
        *self.released.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
