use std::future::{Future, IntoFuture};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use bullmq::options::DeduplicationOptions;
use bullmq::types::BackoffStrategy;
use bullmq::worker::CancellationToken;
use futures::future::BoxFuture;
use laravel::Result;
use laravel::time::ExactDuration;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::{Bullmq, millis};

/// A struct with a handler, which BullMQ keeps and runs later. The fields are the job's data.
pub trait Job: Serialize + DeserializeOwned + Send + Sync + 'static {
    /// The name that the queue stores the job under and finds it by.
    const NAME: &'static str;

    /// The job's queue, retries and duplicates. Runs on each dispatch, so it can read the config. The queue must stay the same while the application runs.
    fn options() -> JobOptions {
        JobOptions::new()
    }

    /// Tells apart the dispatches that [`JobOptions::debounce_for`], [`JobOptions::throttle_for`] and [`JobOptions::unique`] compare. By default all dispatches of the job are duplicates of each other.
    fn deduplication_id(&self) -> String {
        String::new()
    }

    /// Runs the job. An error or a panic fails the try. The future is dropped when another worker may own the job, so every step has to be safe to repeat.
    fn handle(self, attempt: &Attempt) -> impl Future<Output = Result<()>> + Send;

    /// Await the result to push the job, which needs Redis but no running worker. `Ok` means that BullMQ took the dispatch, also when it dropped it as a duplicate.
    fn dispatch(self) -> PendingDispatch<Self> {
        PendingDispatch {
            job: self,
            options: Self::options(),
            delay: None,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Duplicates {
    Run,
    Debounce(Duration),
    Throttle(Duration),
    Unique,
}

#[derive(Clone, Debug)]
pub struct JobOptions {
    pub(crate) queue: &'static str,
    tries: u32,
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
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn queue(mut self, queue: &'static str) -> Self {
        self.queue = queue;
        self
    }

    /// Runs the job at most this many times. A release doesn't count.
    #[must_use]
    pub fn tries(mut self, tries: u32) -> Self {
        self.tries = tries.max(1);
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

/// A job on its way to the queue, which awaiting pushes.
#[must_use = "a job is dispatched only when the dispatch is awaited"]
pub struct PendingDispatch<J> {
    job: J,
    options: JobOptions,
    delay: Option<Duration>,
}

impl<J: Job> PendingDispatch<J> {
    /// Replaces the wait of `debounce_for` and `throttle_for`.
    pub fn delay(mut self, delay: impl Into<ExactDuration>) -> Self {
        self.delay = Some(*delay.into());
        self
    }

    pub fn debounce_for(mut self, delay: impl Into<ExactDuration>) -> Self {
        self.options = self.options.debounce_for(delay);
        self
    }

    pub fn throttle_for(mut self, delay: impl Into<ExactDuration>) -> Self {
        self.options = self.options.throttle_for(delay);
        self
    }

    pub fn unique(mut self) -> Self {
        self.options = self.options.unique();
        self
    }

    async fn send(self) -> Result<()> {
        let bullmq = laravel::resolve::<Bullmq>().await?;
        let queue = bullmq.queue_of::<J>(self.options.queue)?;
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
        queue
            .await?
            .add(J::NAME, &self.job)
            .options(options)
            .await?;

        Ok(())
    }
}

impl<J: Job> IntoFuture for PendingDispatch<J> {
    type Output = Result<()>;
    type IntoFuture = BoxFuture<'static, Result<()>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.send())
    }
}

/// One run of a job.
pub struct Attempt {
    job: bullmq::Job,
    stopping: CancellationToken,
    released: Mutex<Option<Duration>>,
}

impl Attempt {
    pub(crate) fn new(job: bullmq::Job, stopping: CancellationToken) -> Self {
        Self {
            job,
            stopping,
            released: Mutex::default(),
        }
    }

    pub fn id(&self) -> &str {
        self.job.id()
    }

    /// The number of this try, starting at 1. A run after a release keeps its number.
    pub fn number(&self) -> u32 {
        self.job.attempts_made() + 1
    }

    /// Whether an error now fails the job for good.
    pub fn is_last(&self) -> bool {
        self.number() >= self.job.opts().attempts.unwrap_or(1)
    }

    /// Runs the job again after the delay, once `handle` returns without an error. Unlike Laravel's, this release doesn't use up a try.
    pub fn release(&self, delay: impl Into<ExactDuration>) {
        *self.released.lock().unwrap_or_else(PoisonError::into_inner) = Some(*delay.into());
    }

    /// Resolves when the process shuts down. A long job waits for it at the points where it can resume, and releases itself to the next process.
    pub async fn stopping(&self) {
        self.stopping.cancelled().await;
    }

    pub(crate) fn is_stopping(&self) -> bool {
        self.stopping.is_cancelled()
    }

    pub(crate) fn released(&self) -> Option<Duration> {
        *self.released.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
