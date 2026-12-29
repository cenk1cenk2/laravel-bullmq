use std::path::PathBuf;
use std::time::Duration;

/// Everything that can go wrong in this crate. `?` turns it into a [`laravel::Error`], where `downcast_ref` finds it again.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The workers were started outside of an application.
    #[error("the workers need an application around them")]
    OutsideApplication,
    /// The application has no [`Bullmq`](crate::Bullmq), because the [`ServiceProvider`](crate::ServiceProvider) is missing.
    #[error("the application can't provide its queues")]
    Container(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// [`Config::redis_timeout`](crate::Config::redis_timeout) is zero, so nothing could succeed.
    #[error("`QUEUE_REDIS_TIMEOUT` has to be longer than zero")]
    ZeroTimeout,
    /// The [`Config::prefix`](crate::Config::prefix) lets Redis Cluster spread the keys of a queue over its nodes, where `BullMQ` can't change them in one step.
    #[error("on a Redis Cluster, `QUEUE_PREFIX` needs a part in braces, such as `{{{0}}}`")]
    UntaggedPrefix(String),
    /// Both [`Config::cluster_nodes`](crate::Config::cluster_nodes) and [`Config::sentinel_nodes`](crate::Config::sentinel_nodes) are set.
    #[error("`REDIS_CLUSTER_NODES` and `REDIS_SENTINEL_NODES` exclude each other")]
    ClusterWithSentinels,
    /// With [`Config::cluster_nodes`](crate::Config::cluster_nodes), one of them or the [`Config::url`](crate::Config::url) is no URL with a host.
    #[error("`REDIS_CLUSTER_NODES` and its `REDIS_URL` have to be `redis://` or `rediss://` URLs")]
    UnusableClusterUrl,
    /// With [`Config::sentinel_nodes`](crate::Config::sentinel_nodes), the [`Config::url`](crate::Config::url) has no host that the primary can replace, such as for a Unix socket.
    #[error("with `REDIS_SENTINEL_NODES`, `REDIS_URL` has to be a `redis://` or `rediss://` URL")]
    UnusableSentinelUrl,
    /// A file of [`Config::tls_ca`](crate::Config::tls_ca), [`Config::tls_cert`](crate::Config::tls_cert) or [`Config::tls_key`](crate::Config::tls_key) can't be read.
    #[error("the certificate file `{}` can't be read", .path.display())]
    UnreadableCertificate {
        /// The path of the file.
        path: PathBuf,
        /// Why it can't be read.
        source: std::io::Error,
    },
    /// Only one of [`Config::tls_cert`](crate::Config::tls_cert) and [`Config::tls_key`](crate::Config::tls_key) is set.
    #[error("`REDIS_TLS_CERT` and `REDIS_TLS_KEY` need each other")]
    IncompleteCertificate,

    /// The application registered no queue with this name.
    #[error("the queue `{0}` isn't registered")]
    UnknownQueue(&'static str),
    /// A limit of the queue can't work.
    #[error("the queue `{queue}` needs {limit}")]
    InvalidQueue {
        /// The name of the queue.
        queue: &'static str,
        /// The limit to correct.
        limit: QueueLimit,
    },

    /// A dispatched job isn't registered on its queue, or another type is registered under its name.
    #[error(
        "the job `{job}` isn't registered on the queue `{queue}`: add it to the `ServiceProvider`"
    )]
    UnknownJob {
        /// The name of the queue.
        queue: &'static str,
        /// The name of the job.
        job: &'static str,
    },
    /// Two job types have the same name on the same queue.
    #[error("two jobs are named `{job}` on the queue `{queue}`")]
    DuplicateJob {
        /// The name of the queue.
        queue: &'static str,
        /// The name that both jobs have.
        job: &'static str,
    },
    /// The data of a job can't be turned into JSON.
    #[error("the job `{job}` on the queue `{queue}` can't be stored as JSON")]
    UnserializableJob {
        /// The name of the queue.
        queue: &'static str,
        /// The name of the job.
        job: &'static str,
        /// What the data runs into.
        source: serde_json::Error,
    },
    /// The stored data of a job doesn't fit its type, such as after a change of its fields. It fails the try, because the next one can run in a process that knows the data. `BullMQ` stores the text and its source as the reason of the failed job.
    #[error("the data of the job `{job}` on the queue `{queue}` can't be read")]
    UnreadableJob {
        /// The name of the queue.
        queue: &'static str,
        /// The name of the job.
        job: &'static str,
        /// What doesn't fit.
        source: serde_json::Error,
    },
    /// The progress or the result of a job can't be turned into JSON.
    #[error("a value of the job `{job}` on the queue `{queue}` can't be stored as JSON")]
    UnserializableValue {
        /// The name of the queue.
        queue: &'static str,
        /// The name of the job.
        job: String,
        /// What the value runs into.
        source: serde_json::Error,
    },
    /// The result of a child doesn't fit the type that its parent asked for.
    #[error("a child's result can't be read by the job `{job}` on the queue `{queue}`")]
    UnreadableResult {
        /// The name of the parent's queue.
        queue: &'static str,
        /// The name of the parent.
        job: String,
        /// What doesn't fit.
        source: serde_json::Error,
    },
    /// A child has the [id](crate::PendingDispatch::id) of a stored job that isn't its parent's, so the parent could wait forever. [`Bullmq::remove`](crate::Bullmq::remove) frees the id.
    #[error("the id `{id}` on the queue `{queue}` belongs to another job")]
    TakenId {
        /// The name of the child's queue.
        queue: String,
        /// The id of the child.
        id: String,
    },
    /// The [id](crate::PendingDispatch::id) of a job contains a colon or names a key that `BullMQ` needs for the queue, such as `meta`.
    #[error("the id `{id}` on the queue `{queue}` is reserved for BullMQ")]
    ReservedId {
        /// The name of the queue.
        queue: &'static str,
        /// The refused id.
        id: String,
    },
    /// A job was [updated](crate::Attempt::update) with another type than its own, whose data it couldn't read again.
    #[error("the job `{job}` on the queue `{queue}` can't take the data of the job `{other}`")]
    OtherJob {
        /// The name of the queue.
        queue: &'static str,
        /// The name of the job that runs.
        job: String,
        /// The name of the type that it was given.
        other: &'static str,
    },
    /// A job held back its queue with [`Attempt::rate_limit`](crate::Attempt::rate_limit), which only works on a queue with a rate limit.
    #[error("the queue `{queue}` needs a rate limit before a job can hold it back")]
    NoRateLimit {
        /// The name of the queue.
        queue: &'static str,
    },
    /// The options of a job allow it no try at all.
    #[error("the job `{job}` on the queue `{queue}` needs at least one try")]
    NoTries {
        /// The name of the queue.
        queue: &'static str,
        /// The name of the job.
        job: &'static str,
    },

    /// Two schedules have the same id on the same queue.
    #[error("the queue `{queue}` has two schedules `{schedule}`")]
    DuplicateSchedule {
        /// The name of the queue.
        queue: &'static str,
        /// The id that both schedules have.
        schedule: String,
    },
    /// The interval of a schedule is shorter than a millisecond.
    #[error(
        "the schedule `{schedule}` on the queue `{queue}` needs an interval of at least a millisecond"
    )]
    ZeroInterval {
        /// The name of the queue.
        queue: &'static str,
        /// The id of the schedule.
        schedule: String,
    },
    /// The [`limit`](crate::Schedule::limit) of a schedule allows it no run.
    #[error("the schedule `{schedule}` on the queue `{queue}` needs a limit of at least one run")]
    NoRuns {
        /// The name of the queue.
        queue: &'static str,
        /// The id of the schedule.
        schedule: String,
    },
    /// The cron pattern of a schedule matches no time, such as one for the 30th of February.
    #[error("the cron pattern of the schedule `{schedule}` on the queue `{queue}` never matches")]
    UnreachableCron {
        /// The name of the queue.
        queue: &'static str,
        /// The id of the schedule.
        schedule: String,
        /// What the search for the next time ended with.
        source: bullmq::Error,
    },
    /// `BullMQ` took a schedule without planning its next run.
    #[error("no run is planned for the schedule `{schedule}` on the queue `{queue}`")]
    UnplannedSchedule {
        /// The name of the queue.
        queue: &'static str,
        /// The id of the schedule.
        schedule: String,
    },

    /// Redis didn't answer within [`Config::redis_timeout`](crate::Config::redis_timeout).
    #[error("Redis took longer than {} to {operation}", humantime::format_duration(*.limit))]
    Timeout {
        /// What Redis was too slow for.
        operation: Operation,
        /// The time that ran out.
        limit: Duration,
    },
    /// `BullMQ` or Redis refused something.
    #[error(transparent)]
    Bullmq(#[from] bullmq::Error),

    /// A worker got a job that its application doesn't know. `BullMQ` stores the text as the reason of the failed job.
    #[error("no job of the queue is named `{job}`")]
    UnhandledJob {
        /// The name of the job.
        job: String,
    },
    /// The handler of a job panicked, which fails the try. `BullMQ` stores the text as the reason of the failed job.
    #[error("the job panicked")]
    Panicked,
    /// A job was stopped, because another process may own it. The span of the attempt records it.
    #[error("the lock of the job is lost")]
    LockLost,
}

/// A limit in the [`QueueOptions`](crate::QueueOptions) that can't work, with what it needs as its text.
#[derive(Clone, Copy, Debug, PartialEq, Eq, strum::Display)]
#[non_exhaustive]
pub enum QueueLimit {
    /// [`QueueOptions::concurrency`](crate::QueueOptions::concurrency) is zero.
    #[strum(to_string = "a concurrency above zero")]
    Concurrency,
    /// [`QueueOptions::global_concurrency`](crate::QueueOptions::global_concurrency) is zero.
    #[strum(to_string = "a global concurrency above zero")]
    GlobalConcurrency,
    /// [`QueueOptions::rate_limit`](crate::QueueOptions::rate_limit) allows no jobs.
    #[strum(to_string = "a rate limit above zero jobs")]
    RateLimitJobs,
    /// The window of [`QueueOptions::rate_limit`](crate::QueueOptions::rate_limit) is shorter than a millisecond.
    #[strum(to_string = "a rate limit window of at least a millisecond")]
    RateLimitWindow,
    /// [`QueueOptions::lock_for`](crate::QueueOptions::lock_for) is shorter than a second.
    #[strum(to_string = "a lock of at least a second")]
    Lock,
    /// [`QueueOptions::max_starts`](crate::QueueOptions::max_starts) is zero.
    #[strum(to_string = "a maximum of starts above zero")]
    Starts,
}

/// What Redis was too slow for, in an [`Error::Timeout`].
#[derive(Clone, Debug, PartialEq, Eq, strum::Display)]
#[non_exhaustive]
pub enum Operation {
    /// Asking the Sentinels for the primary.
    #[strum(to_string = "find the primary")]
    FindPrimary,
    /// Writing the global limits of a queue, or holding it back from a job.
    #[strum(to_string = "limit the queue `{queue}`")]
    LimitQueue {
        /// The name of the queue.
        queue: &'static str,
    },
    /// Connecting the worker of a queue.
    #[strum(to_string = "prepare the worker of the queue `{queue}`")]
    PrepareWorker {
        /// The name of the queue.
        queue: &'static str,
    },
    /// Checking whether a schedule is up to date and has its next run.
    #[strum(to_string = "check the schedule `{schedule}` on the queue `{queue}`")]
    CheckSchedule {
        /// The name of the queue.
        queue: &'static str,
        /// The id of the schedule.
        schedule: String,
    },
    /// Writing a schedule.
    #[strum(to_string = "register the schedule `{schedule}` on the queue `{queue}`")]
    RegisterSchedule {
        /// The name of the queue.
        queue: &'static str,
        /// The id of the schedule.
        schedule: String,
    },
    /// Removing a schedule that is turned off.
    #[strum(to_string = "remove the schedule `{schedule}` from the queue `{queue}`")]
    RemoveSchedule {
        /// The name of the queue.
        queue: &'static str,
        /// The id of the schedule.
        schedule: String,
    },
    /// Reading the schedules of a queue.
    #[strum(to_string = "read the schedules of the queue `{queue}`")]
    ReadSchedules {
        /// The name of the queue.
        queue: &'static str,
    },
    /// Dispatching a job, with its children if it has any, which may still have been stored.
    #[strum(to_string = "dispatch the job `{job}` on the queue `{queue}`")]
    DispatchJob {
        /// The name of the queue.
        queue: &'static str,
        /// The name of the job.
        job: &'static str,
    },
    /// Changing or removing a job.
    #[strum(to_string = "update the job `{id}` on the queue `{queue}`")]
    UpdateJob {
        /// The name of the queue.
        queue: &'static str,
        /// The id of the job.
        id: String,
    },
    /// Reading a job, its log or its flow.
    #[strum(to_string = "read the job `{id}` on the queue `{queue}`")]
    ReadJob {
        /// The name of the queue.
        queue: &'static str,
        /// The id of the job.
        id: String,
    },
    /// Reading the jobs of a queue.
    #[strum(to_string = "read the jobs of the queue `{queue}`")]
    ReadJobs {
        /// The name of the queue.
        queue: &'static str,
    },
    /// Letting a duplicate of a job run.
    #[strum(to_string = "forget the duplicates of the job `{job}` on the queue `{queue}`")]
    ForgetDuplicates {
        /// The name of the queue.
        queue: &'static str,
        /// The name of the job.
        job: &'static str,
    },
    /// Reading the results or errors of a job's children.
    #[strum(to_string = "read the children of the job `{id}` on the queue `{queue}`")]
    ReadChildren {
        /// The name of the queue.
        queue: &'static str,
        /// The id of the parent.
        id: String,
    },
    /// Pausing a queue.
    #[strum(to_string = "pause the queue `{queue}`")]
    PauseQueue {
        /// The name of the queue.
        queue: &'static str,
    },
    /// Resuming a queue.
    #[strum(to_string = "resume the queue `{queue}`")]
    ResumeQueue {
        /// The name of the queue.
        queue: &'static str,
    },
    /// Deleting the jobs of a queue.
    #[strum(to_string = "clear the queue `{queue}`")]
    ClearQueue {
        /// The name of the queue.
        queue: &'static str,
    },
    /// Deleting the old finished jobs of a queue.
    #[strum(to_string = "prune the queue `{queue}`")]
    PruneQueue {
        /// The name of the queue.
        queue: &'static str,
    },
    /// Deleting everything in a queue.
    #[strum(to_string = "obliterate the queue `{queue}`")]
    ObliterateQueue {
        /// The name of the queue.
        queue: &'static str,
    },
    /// Reading the failed jobs of a queue, or putting one back.
    #[strum(to_string = "retry the failed jobs of the queue `{queue}`")]
    RetryJobs {
        /// The name of the queue.
        queue: &'static str,
    },
    /// Reading the state or the backlog of a queue.
    #[strum(to_string = "measure the queue `{queue}`")]
    MeasureQueue {
        /// The name of the queue.
        queue: &'static str,
    },
}
