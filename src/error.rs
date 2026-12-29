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
}

/// What Redis was too slow for, in an [`Error::Timeout`].
#[derive(Clone, Debug, PartialEq, Eq, strum::Display)]
#[non_exhaustive]
pub enum Operation {
    /// Writing the global limits of a queue.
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
    /// Dispatching a job, with its children if it has any, which may still have been stored.
    #[strum(to_string = "dispatch the job `{job}` on the queue `{queue}`")]
    DispatchJob {
        /// The name of the queue.
        queue: &'static str,
        /// The name of the job.
        job: &'static str,
    },
    /// Reading the backlog of a queue for the metrics.
    #[strum(to_string = "measure the queue `{queue}`")]
    MeasureQueue {
        /// The name of the queue.
        queue: &'static str,
    },
}
