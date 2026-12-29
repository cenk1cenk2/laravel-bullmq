use std::collections::HashSet;
use std::fmt;
use std::future::{Future, IntoFuture};
use std::mem;
use std::panic::{RefUnwindSafe, UnwindSafe};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use bullmq::options::{DeduplicationOptions, ParentOptions};
use bullmq::types::{BackoffStrategy, JobProgress};
use bullmq::worker::CancellationToken;
use bullmq::{BulkJob, FlowJob, FlowProducer, QueueKeys};
use futures::future::BoxFuture;
use laravel::container::Inject;
use laravel::time::ExactDuration;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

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
            id: None,
            children: Vec::new(),
        }
    }
}

/// Pushes several jobs of one type in one go, as Laravel's `queue::bulk` does. Each job follows its options, also for duplicates.
///
/// # Errors
///
/// Fails like [`Job::dispatch`]. A job that can't be stored as JSON refuses all of them. When Redis fails or is too slow, some of the jobs may have been stored.
///
/// # Panics
///
/// Panics outside of an application, as `laravel::resolve` does.
pub async fn bulk<J: Job>(jobs: impl IntoIterator<Item = J>) -> Result<(), Error> {
    let jobs: Vec<_> = jobs.into_iter().map(J::dispatch).collect();
    let Some(first) = jobs.first() else {
        return Ok(());
    };
    let (queue, job) = (first.options.queue, J::NAME);
    let bullmq = resolve().await?;
    let jobs = jobs
        .into_iter()
        .map(|job| {
            let (data, options) = job.prepare(&bullmq)?;

            Ok(BulkJob::with_options(J::NAME, data, options))
        })
        .collect::<Result<_, Error>>()?;

    bullmq
        .within(Operation::DispatchJob { queue, job }, async {
            bullmq.queue(queue).await?.add_bulk(jobs).await?;

            Ok(())
        })
        .await
}

async fn resolve() -> Result<Inject<Bullmq>, Error> {
    laravel::resolve::<Bullmq>()
        .await
        .map_err(|error| Error::Container(error.into()))
}

/// What the dispatches of this job that are duplicates of each other have in common.
pub(crate) fn duplicates_of<J: Job>(job: &J) -> String {
    format!("{}:{}", J::NAME, job.deduplication_id())
}

/// Whether `BullMQ` keeps something else of the queue under the key of this id.
pub(crate) fn is_reserved(id: &str) -> bool {
    matches!(
        id,
        "active"
            | "completed"
            | "delay"
            | "delayed"
            | "events"
            | "failed"
            | "id"
            | "limiter"
            | "marker"
            | "meta"
            | "paused"
            | "pc"
            | "prioritized"
            | "priority"
            | "repeat"
            | "stalled"
            | "stalled-check"
            | "wait"
            | "waiting-children"
    )
}

fn check_id(queue: &'static str, id: Option<&String>) -> Result<(), Error> {
    match id {
        // With a colon it could be the key of a schedule, of a lock or of a rule for duplicates.
        Some(id) if is_reserved(id) || id.contains(':') => Err(Error::ReservedId {
            queue,
            id: id.clone(),
        }),
        Some(_) | None => Ok(()),
    }
}

/// What a child that fails for good does to its parent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Failure {
    FailsParent,
    Ignored,
    RunsParent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Duplicates {
    Run,
    Debounce(Duration),
    Throttle(Duration),
    Unique,
    OncePer(Duration),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Order {
    Fifo,
    Lifo,
    Priority(u16),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Backoff {
    Exponential(Duration),
    List(Vec<Duration>),
}

impl Backoff {
    /// `BullMQ` stores no list, only the name of a strategy, so the name holds the delays.
    const LIST: &'static str = "list:";

    fn to_bullmq(&self) -> BackoffStrategy {
        match self {
            Self::Exponential(base) => BackoffStrategy::Exponential(millis(*base)),
            Self::List(delays) => {
                let delays: Vec<_> = delays
                    .iter()
                    .map(|delay| millis(*delay).to_string())
                    .collect();

                BackoffStrategy::Custom(format!("{}{}", Self::LIST, delays.join(",")))
            }
        }
    }

    /// The milliseconds after a failed try, from the name of a list.
    pub(crate) fn listed(strategy: &str, attempt: u32) -> Option<i64> {
        let delays = strategy.strip_prefix(Self::LIST)?.split(',');

        delays
            .take(usize::try_from(attempt).unwrap_or(usize::MAX))
            .last()?
            .parse()
            .ok()
    }
}

/// The queue of a job, its retries, its place in the queue and what happens to its duplicates.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JobOptions {
    pub(crate) queue: &'static str,
    pub(crate) tries: u32,
    backoff: Option<Backoff>,
    order: Order,
    duplicates: Duplicates,
}

impl Default for JobOptions {
    fn default() -> Self {
        Self {
            queue: "default",
            tries: 1,
            backoff: None,
            order: Order::Fifo,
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

    /// Waits this long before each retry, in order. The last delay repeats once the list runs out. It replaces [`exponential_backoff`](Self::exponential_backoff).
    #[must_use]
    pub fn backoff(mut self, delays: impl IntoIterator<Item = impl Into<ExactDuration>>) -> Self {
        let delays = delays.into_iter().map(|delay| *delay.into()).collect();
        self.backoff = Some(Backoff::List(delays));
        self
    }

    /// Waits this long before the first retry, and twice as long before each next one. It replaces [`backoff`](Self::backoff).
    #[must_use]
    pub fn exponential_backoff(mut self, base: impl Into<ExactDuration>) -> Self {
        self.backoff = Some(Backoff::Exponential(*base.into()));
        self
    }

    /// Runs the job after the waiting ones with a lower number, so 1 is the most urgent priority. A job without a priority, or with 0, runs before all that have one. It replaces [`lifo`](Self::lifo).
    #[must_use]
    pub fn priority(mut self, priority: u16) -> Self {
        self.order = Order::Priority(priority);
        self
    }

    /// Runs the job before the ones that already wait, so the last dispatch runs first. It replaces [`priority`](Self::priority), and doesn't apply to a schedule.
    #[must_use]
    pub fn lifo(mut self) -> Self {
        self.order = Order::Lifo;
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

    /// Runs the first dispatch at once, and drops the duplicates that follow within the window. The window starts with that dispatch and doesn't end early when the job finishes, unlike Laravel's `unique_for`.
    #[must_use]
    pub fn once_per(mut self, window: impl Into<ExactDuration>) -> Self {
        self.duplicates = Duplicates::OncePer(*window.into());
        self
    }

    /// The retries and the place in the queue only. The queue and the rule for duplicates belong to a dispatch.
    pub(crate) fn to_bullmq(&self) -> bullmq::JobOptions {
        bullmq::JobOptions {
            attempts: Some(self.tries),
            backoff: self.backoff.as_ref().map(Backoff::to_bullmq),
            priority: match self.order {
                Order::Fifo | Order::Lifo | Order::Priority(0) => None,
                Order::Priority(priority) => Some(priority.into()),
            },
            lifo: (self.order == Order::Lifo).then_some(true),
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
    id: Option<String>,
    children: Vec<Node>,
}

impl<J: Job> PendingDispatch<J> {
    /// Stores the job under this id in place of a generated one, such as to [remove](Bullmq::remove) it later.
    ///
    /// An id belongs to one job for as long as `BullMQ` keeps it, also after it finished, and another dispatch with the id is dropped until then, with its children. A child needs an id that no other job has, or the dispatch fails with [`Error::TakenId`]. Two dispatches at the same time can miss that, so don't let them share the id of a child.
    ///
    /// A dispatch fails with [`Error::ReservedId`] for an id with a colon or one such as `meta`, and with [`Error::Bullmq`] for a number.
    pub fn id(mut self, id: impl Into<String>) -> Self {
        self.id = Some(id.into());
        self
    }

    /// Replaces the job's place in the queue with [`JobOptions::priority`].
    pub fn priority(mut self, priority: u16) -> Self {
        self.options = self.options.priority(priority);
        self
    }

    /// Replaces the job's place in the queue with [`JobOptions::lifo`].
    pub fn lifo(mut self) -> Self {
        self.options = self.options.lifo();
        self
    }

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

    /// Replaces the job's rule for duplicates with [`JobOptions::once_per`].
    pub fn once_per(mut self, window: impl Into<ExactDuration>) -> Self {
        self.options = self.options.once_per(window);
        self
    }

    /// Runs the child before this job. When the child fails for good, this job fails without running. Call it once per child, and give a child its own children to run them first.
    ///
    /// A job and its children are a flow, which is stored in one step. Each job keeps its queue, tries, backoff and place in the queue. A flow compares no duplicates, so `debounce_for`, `throttle_for`, `unique` and `once_per` don't apply to any of its jobs, also when they're set on the dispatch. Only [`delay`](Self::delay) holds a job back, and for a job with children it counts from the end of the last one.
    pub fn after<C: Job>(mut self, child: PendingDispatch<C>) -> Self {
        self.children.push(child.into_child(Failure::FailsParent));
        self
    }

    /// Runs the child before this job, which also runs when the child fails for good. [`Attempt::child_failures`] then has the error. Everything else is as with [`after`](Self::after).
    pub fn after_any<C: Job>(mut self, child: PendingDispatch<C>) -> Self {
        self.children.push(child.into_child(Failure::Ignored));
        self
    }

    /// Runs the child before this job, and runs this job at once when the child fails for good, without waiting for the other children. Everything else is as with [`after`](Self::after).
    ///
    /// Ask [`Attempt::child_failures`] in the job whether that happened. `BullMQ` completes no job with open children, so the job then waits for the others once `handle` returns, and runs again after them. [`Attempt::cancel_children`] removes them instead.
    ///
    /// A job that asks neither fails for good when it returns before its children are done.
    pub fn after_unless_failed<C: Job>(mut self, child: PendingDispatch<C>) -> Self {
        self.children.push(child.into_child(Failure::RunsParent));
        self
    }

    fn into_child(self, failure: Failure) -> Node {
        let mut child = self.into_node();
        match failure {
            Failure::FailsParent => child.options.fail_parent_on_failure = Some(true),
            Failure::Ignored => child.options.ignore_dependency_on_failure = Some(true),
            Failure::RunsParent => child.options.continue_parent_on_failure = Some(true),
        }

        child
    }

    fn into_node(self) -> Node {
        Node {
            queue: self.options.queue,
            job: J::NAME,
            registered: Bullmq::runs::<J>,
            data: serde_json::to_value(&self.job).map_err(unserializable::<J>),
            options: bullmq::JobOptions {
                delay: self.delay.map(millis),
                job_id: self.id,
                ..self.options.to_bullmq()
            },
            children: self.children,
        }
    }

    async fn send(self) -> Result<(), Error> {
        if !self.children.is_empty() {
            return self.into_node().send().await;
        }
        let bullmq = resolve().await?;
        let (queue, job) = (self.options.queue, J::NAME);
        let (data, options) = self.prepare(&bullmq)?;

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

    /// Checks the job, and turns it into what `BullMQ` stores.
    fn prepare(self, bullmq: &Bullmq) -> Result<(Value, bullmq::JobOptions), Error> {
        let (queue, job) = (self.options.queue, J::NAME);
        if !bullmq.runs::<J>(queue) {
            return Err(Error::UnknownJob { queue, job });
        }
        if self.options.tries == 0 {
            return Err(Error::NoTries { queue, job });
        }
        check_id(queue, self.id.as_ref())?;
        let data = serde_json::to_value(&self.job).map_err(unserializable::<J>)?;
        let rule = DeduplicationOptions {
            id: duplicates_of(&self.job),
            ttl: None,
            extend: None,
            replace: Some(false),
            reschedule: None,
            keep_last_if_active: Some(false),
        };
        let (deduplication, wait) = match self.options.duplicates {
            Duplicates::Run => (None, Duration::ZERO),
            // BullMQ takes a window of zero as one without an end.
            Duplicates::OncePer(window) if millis(window) == 0 => (None, Duration::ZERO),
            Duplicates::Debounce(delay) => (
                Some(DeduplicationOptions {
                    replace: Some(true),
                    keep_last_if_active: Some(true),
                    ..rule
                }),
                delay,
            ),
            Duplicates::Throttle(delay) => (
                Some(DeduplicationOptions {
                    keep_last_if_active: Some(true),
                    ..rule
                }),
                delay,
            ),
            Duplicates::Unique => (Some(rule), Duration::ZERO),
            Duplicates::OncePer(window) => (
                Some(DeduplicationOptions {
                    ttl: Some(millis(window)),
                    ..rule
                }),
                Duration::ZERO,
            ),
        };
        let options = bullmq::JobOptions {
            delay: Some(millis(self.delay.unwrap_or(wait))),
            deduplication,
            job_id: self.id,
            ..self.options.to_bullmq()
        };

        Ok((data, options))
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
        let bullmq = resolve().await?;
        let (queue, job) = (self.queue, self.job);
        let parent = self.options.parent.clone();
        let flow = self.into_flow(&bullmq)?;

        bullmq
            .within(Operation::DispatchJob { queue, job }, async {
                let flows = bullmq.flows(queue).await?;
                let Some(stored) = stored(&flows, &flow).await? else {
                    check_children(&flows, &flow).await?;
                    flows.add(flow).await?;

                    return Ok(());
                };
                let parent = parent.map(|parent| {
                    QueueKeys::new(&parent.queue, Some(flows.prefix())).job_key(&parent.id)
                });
                if parent.is_some() && parent.as_ref() != stored.parent_key() {
                    return Err(taken(&flow, stored.id()));
                }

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
        check_id(queue, self.options.job_id.as_ref())?;
        let retention = bullmq.retention(queue);
        let options = bullmq::JobOptions {
            remove_on_complete: Some(retention.completed),
            remove_on_fail: Some(retention.failed),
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

fn id_of(flow: &FlowJob) -> Option<&String> {
    flow.opts.as_ref()?.job_id.as_ref()
}

fn taken(flow: &FlowJob, id: &str) -> Error {
    Error::TakenId {
        queue: flow.queue_name.clone(),
        id: id.to_owned(),
    }
}

/// The job that already has the id of this one.
async fn stored(flows: &FlowProducer, flow: &FlowJob) -> Result<Option<bullmq::Job>, Error> {
    let Some(id) = id_of(flow) else {
        return Ok(None);
    };
    let keys = QueueKeys::new(&flow.queue_name, Some(flows.prefix()));

    Ok(bullmq::Job::from_id(flows.connection(), &keys, id).await?)
}

/// `BullMQ` takes a stored job as a child without checking whether it ever ends again, and then the parent waits for good.
async fn check_children(flows: &FlowProducer, flow: &FlowJob) -> Result<(), Error> {
    let mut seen: HashSet<_> = id_of(flow)
        .map(|id| (&flow.queue_name, id))
        .into_iter()
        .collect();
    let mut unchecked: Vec<_> = flow.children.iter().flatten().collect();
    while let Some(child) = unchecked.pop() {
        if let Some(id) = id_of(child)
            && (!seen.insert((&child.queue_name, id)) || stored(flows, child).await?.is_some())
        {
            return Err(taken(child, id));
        }
        unchecked.extend(child.children.iter().flatten());
    }

    Ok(())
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

/// How a run ends. A handler asks for one of the first four, and the last call counts.
#[derive(Debug)]
pub(crate) enum End {
    Complete(Value),
    /// Runs again after its children.
    Wait,
    Release(Duration),
    Fail(laravel::Error),
    Retry(laravel::Error),
    /// Another worker may own the job.
    Lost,
}

/// One run of a job.
#[derive(Debug)]
pub struct Attempt {
    job: bullmq::Job,
    queue: &'static str,
    stopping: CancellationToken,
    open_children: AtomicBool,
    end: Mutex<End>,
}

impl Attempt {
    pub(crate) fn new(job: bullmq::Job, queue: &'static str, stopping: CancellationToken) -> Self {
        Self {
            job,
            queue,
            stopping,
            open_children: AtomicBool::new(false),
            end: Mutex::new(End::Complete(Value::Null)),
        }
    }

    /// The `BullMQ` job as the worker received it, for everything the attempt doesn't cover, such as when it was dispatched or how often it started. It's the counterpart of [`Bullmq::queue`].
    ///
    /// The worker holds the lock of the job and ends it, so use [`release`](Self::release), [`fail`](Self::fail) and the result of [`Job::handle`] to do that.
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
        self.request(End::Release(*delay.into()));
    }

    /// Fails the job for good with this error once `handle` returns, without the tries that are left.
    pub fn fail(&self, error: impl Into<laravel::Error>) {
        self.request(End::Fail(error.into()));
    }

    /// Stores a result with the job once `handle` returns without an error. Its parent reads it with [`child_results`](Self::child_results).
    ///
    /// # Errors
    ///
    /// Fails with [`Error::UnserializableValue`] when the result can't be turned into JSON.
    pub fn complete_with(&self, result: impl Serialize) -> Result<(), Error> {
        self.request(End::Complete(self.to_json(result)?));

        Ok(())
    }

    /// The results that the children [completed with](Self::complete_with), in no order. A child without a result is left out.
    ///
    /// # Errors
    ///
    /// Fails with [`Error::UnreadableResult`] when a result has another type, with [`Error::Timeout`] when Redis is too slow, and with [`Error::Bullmq`] when it refuses the read.
    pub async fn child_results<T: DeserializeOwned>(&self) -> Result<Vec<T>, Error> {
        let results = self
            .within(self.reads_children(), self.job.get_children_values())
            .await?;

        results
            .into_values()
            .filter(|result| !result.is_null())
            .map(|result| {
                serde_json::from_value(result).map_err(|source| Error::UnreadableResult {
                    queue: self.queue,
                    job: self.name().to_owned(),
                    source,
                })
            })
            .collect()
    }

    /// The errors of the children from [`after_any`](PendingDispatch::after_any) and [`after_unless_failed`](PendingDispatch::after_unless_failed) that failed for good, in no order.
    ///
    /// # Errors
    ///
    /// Fails with [`Error::Timeout`] when Redis is too slow, and with [`Error::Bullmq`] when it refuses the read.
    pub async fn child_failures(&self) -> Result<Vec<String>, Error> {
        let failures = self
            .within(
                self.reads_children(),
                self.job.get_ignored_children_failures(),
            )
            .await?;
        if !failures.is_empty() {
            self.open_children.store(true, Ordering::Release);
        }

        Ok(failures.into_values().collect())
    }

    /// Dispatches a child from within the job. Once `handle` returns without an error, the job waits for it and then runs again, without using up a try. When the child fails for good, this job fails without running again.
    ///
    /// The next run starts `handle` from the top, so [`update`](Self::update) the job with what is done, and give the child an [id](PendingDispatch::id) when a repeated step must not add it twice. [`child_results`](Self::child_results) has the results then. After an error the job is tried again without waiting.
    ///
    /// # Errors
    ///
    /// Fails like [`Job::dispatch`], and with [`Error::TakenId`] when the child has the id of a stored job that isn't a child of this one.
    pub async fn after<C: Job>(&self, child: PendingDispatch<C>) -> Result<(), Error> {
        self.add(child.into_child(Failure::FailsParent)).await
    }

    /// Dispatches a child from within the job as [`after`](Self::after) does, but this job also runs again when the child fails for good. [`child_failures`](Self::child_failures) then has the error.
    ///
    /// # Errors
    ///
    /// Fails like [`after`](Self::after).
    pub async fn after_any<C: Job>(&self, child: PendingDispatch<C>) -> Result<(), Error> {
        self.add(child.into_child(Failure::Ignored)).await
    }

    async fn add(&self, mut child: Node) -> Result<(), Error> {
        child.options.parent = Some(ParentOptions {
            queue: self.queue.to_owned(),
            id: self.id().to_owned(),
            wait_children: None,
        });
        child.send().await?;
        self.open_children.store(true, Ordering::Release);
        self.request(End::Wait);

        Ok(())
    }

    /// Removes the children that don't run yet, with their own children. The job then waits for the ones that already run once `handle` returns, and runs again after them. When none runs, it ends as usual.
    ///
    /// # Errors
    ///
    /// Fails with [`Error::Timeout`] when Redis is too slow, and with [`Error::Bullmq`] when it refuses the change.
    pub async fn cancel_children(&self) -> Result<(), Error> {
        let bullmq = resolve().await?;
        bullmq
            .within(self.updates(), async {
                let queue = bullmq.queue(self.queue).await?;

                Ok(queue.remove_unprocessed_children(self.id()).await?)
            })
            .await?;
        self.open_children.store(true, Ordering::Release);

        Ok(())
    }

    /// Whether `BullMQ` could refuse to complete the job, because a child isn't done. An earlier run may have added one too.
    pub(crate) fn has_open_children(&self) -> bool {
        self.open_children.load(Ordering::Acquire) || self.job.attempts_started() > 1
    }

    /// Stores how far the job is, such as a percentage or a struct, and sends it to the [events](Bullmq::events) of the queue.
    ///
    /// # Errors
    ///
    /// Fails with [`Error::UnserializableValue`] when the progress can't be turned into JSON, with [`Error::Timeout`] when Redis is too slow, and with [`Error::Bullmq`] when it refuses the change.
    pub async fn progress(&self, progress: impl Serialize) -> Result<(), Error> {
        let progress = JobProgress::Object(self.to_json(progress)?);
        let mut job = self.job.clone();

        self.within(self.updates(), job.update_progress(progress))
            .await
    }

    /// Adds a line to the log that `BullMQ` keeps with the job, for a dashboard such as Bull Board. The application's own log doesn't get it.
    ///
    /// # Errors
    ///
    /// Fails with [`Error::Timeout`] when Redis is too slow, and with [`Error::Bullmq`] when it refuses the line.
    pub async fn log(&self, line: impl AsRef<str>) -> Result<(), Error> {
        self.within(self.updates(), self.job.log(line.as_ref()))
            .await?;

        Ok(())
    }

    /// Replaces the stored data of the job, so its next run after an error, a release or a crash starts from there. Pass the job itself, usually as `attempt.update(&self)`.
    ///
    /// # Errors
    ///
    /// Fails with [`Error::OtherJob`] when the job has another type than the one that runs, with [`Error::UnserializableJob`] when it can't be turned into JSON, with [`Error::Timeout`] when Redis is too slow, and with [`Error::Bullmq`] when it refuses the change.
    pub async fn update<J: Job>(&self, job: &J) -> Result<(), Error> {
        if self.name() != J::NAME || !resolve().await?.runs::<J>(self.queue) {
            return Err(Error::OtherJob {
                queue: self.queue,
                job: self.name().to_owned(),
                other: J::NAME,
            });
        }
        let data = serde_json::to_value(job).map_err(unserializable::<J>)?;
        let mut job = self.job.clone();

        self.within(self.updates(), job.update_data(data)).await
    }

    /// Lets no job of the queue start for this long, in any process, and [releases](Self::release) this one until then. It's for a service that answers with a time to wait.
    ///
    /// `BullMQ` only looks for this on a queue that has a [`rate_limit`](crate::QueueOptions::rate_limit).
    ///
    /// # Errors
    ///
    /// Fails with [`Error::NoRateLimit`] for a queue without a rate limit, with [`Error::Timeout`] when Redis is too slow, and with [`Error::Bullmq`] when it refuses the change.
    pub async fn rate_limit(&self, delay: impl Into<ExactDuration>) -> Result<(), Error> {
        let (queue, delay) = (self.queue, *delay.into());
        let bullmq = resolve().await?;
        let limits = bullmq.queues.limits.get(queue);
        if limits.is_none_or(|limits| limits.rate.is_none()) {
            return Err(Error::NoRateLimit { queue });
        }
        bullmq
            .within(Operation::LimitQueue { queue }, async {
                // Redis refuses to keep a key for no time at all.
                let delay = millis(delay).max(1);

                Ok(bullmq.queue(queue).await?.rate_limit(delay).await?)
            })
            .await?;
        self.release(delay);

        Ok(())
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

    fn request(&self, end: End) {
        *self.end.lock().unwrap_or_else(PoisonError::into_inner) = end;
    }

    /// How the run ends after the handler returned this, or `None` when the lock was lost first.
    pub(crate) fn end(&self, result: Option<laravel::Result<()>>) -> End {
        let requested = mem::replace(
            &mut *self.end.lock().unwrap_or_else(PoisonError::into_inner),
            End::Complete(Value::Null),
        );
        match (result, requested) {
            (None, _) => End::Lost,
            (Some(_), End::Fail(error)) => End::Fail(error),
            (Some(Err(error)), _) if self.is_last() => End::Fail(error),
            (Some(Err(error)), _) => End::Retry(error),
            (Some(Ok(())), requested) => requested,
        }
    }

    fn to_json(&self, value: impl Serialize) -> Result<Value, Error> {
        serde_json::to_value(value).map_err(|source| Error::UnserializableValue {
            queue: self.queue,
            job: self.name().to_owned(),
            source,
        })
    }

    fn updates(&self) -> Operation {
        Operation::UpdateJob {
            queue: self.queue,
            id: self.id().to_owned(),
        }
    }

    fn reads_children(&self) -> Operation {
        Operation::ReadChildren {
            queue: self.queue,
            id: self.id().to_owned(),
        }
    }

    async fn within<T>(
        &self,
        operation: Operation,
        work: impl Future<Output = bullmq::Result<T>>,
    ) -> Result<T, Error> {
        resolve()
            .await?
            .within(operation, async { Ok(work.await?) })
            .await
    }
}
