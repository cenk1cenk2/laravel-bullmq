use std::any::TypeId;
use std::collections::{HashMap, HashSet};
use std::fmt::Display;
use std::sync::Arc;
use std::time::Duration;

use bullmq::job_scheduler::{JobSchedulerJson, RepeatOptions, next_cron_millis};
use bullmq::types::JobState;
use chrono_tz::Tz;
use croner::Cron;
use futures::future::BoxFuture;
use laravel::time::{ExactDuration, Timestamp};
use redis::AsyncCommands;
use serde_json::{Value, json};

use crate::{Attempt, Bullmq, Error, Job, Operation, QueueLimit, millis, now, since_epoch};

type Run = fn(Value, Arc<Attempt>) -> BoxFuture<'static, laravel::Result<()>>;
type Dispatch = fn(Value) -> BoxFuture<'static, Result<(), Error>>;

#[derive(Clone, Copy, Debug)]
pub(crate) struct Handler {
    pub(crate) job: TypeId,
    pub(crate) run: Run,
}

#[derive(Debug)]
pub(crate) struct FirstJob {
    pub(crate) data: Value,
    pub(crate) dispatch: Dispatch,
}

/// The jobs, queue limits and schedules of the application, for the function in its [`ServiceProvider`](crate::ServiceProvider).
///
/// A mistake shows when the application starts, which then fails with the first one.
#[derive(Debug, Default)]
pub struct Queues {
    pub(crate) jobs: HashMap<(&'static str, &'static str), Handler>,
    pub(crate) limits: HashMap<&'static str, QueueOptions>,
    pub(crate) schedules: Vec<Schedule>,
    pub(crate) at_start: Vec<FirstJob>,
    mistake: Option<Error>,
}

impl Queues {
    /// Runs the job in this application, on the queue of its options.
    ///
    /// The application doesn't start with two job types of the same name on one queue ([`Error::DuplicateJob`]), or with a job that has no try ([`Error::NoTries`]).
    pub fn job<J: Job>(&mut self) -> &mut Self {
        let options = J::options();
        let (queue, job) = (options.queue, J::NAME);
        self.queue(queue);
        let handler = Handler {
            job: TypeId::of::<J>(),
            run: |data, attempt| Box::pin(async move { read::<J>(data)?.handle(&attempt).await }),
        };
        if self.jobs.entry((queue, job)).or_insert(handler).job != handler.job {
            self.mistake
                .get_or_insert(Error::DuplicateJob { queue, job });
        }
        if options.tries == 0 {
            self.mistake.get_or_insert(Error::NoTries { queue, job });
        }

        self
    }

    /// The limits of a queue, to change them. The name is a string or the application's own enum, such as one that derives `strum::IntoStaticStr`.
    ///
    /// A queue belongs to one application, whose worker fails the jobs that it doesn't know. A limit that isn't set is removed from the queue at start.
    pub fn queue(&mut self, name: impl Into<&'static str>) -> &mut QueueOptions {
        self.limits.entry(name.into()).or_default()
    }

    /// Registers the job, and dispatches it again and again, once across all processes. The id is a string or the application's own enum, such as one that derives `strum::Display`, and names the schedule within the job's queue.
    ///
    /// Each start writes the settings, so stop the old processes before you start one with other settings. To retire a schedule, keep it with [`when(false)`](Schedule::when) for one release. The crate doesn't touch schedules that it doesn't know.
    ///
    /// The application doesn't start with two schedules of the same id on one queue ([`Error::DuplicateSchedule`]), with a rhythm that never comes ([`Error::ZeroInterval`] and [`Error::UnreachableCron`]), or with a job that can't be stored ([`Error::UnserializableJob`]).
    pub fn schedule<J: Job>(&mut self, id: impl Display, job: J, repeat: Repeat) -> &mut Schedule {
        let data = self.data(job);

        self.job::<J>()
            .schedules
            .push_mut(Schedule::new::<J>(id, data, repeat))
    }

    /// Registers the job, and dispatches it as [`JobOptions::unique`](crate::JobOptions::unique) each time a process starts. It's dropped while an earlier one still waits or runs, and a start that got no answer from Redis repeats it.
    ///
    /// The application doesn't start with a job that can't be stored ([`Error::UnserializableJob`]).
    pub fn at_start<J: Job>(&mut self, job: J) -> &mut Self {
        let first = FirstJob {
            data: self.data(job),
            dispatch: |data| Box::pin(async move { read::<J>(data)?.dispatch().unique().await }),
        };
        self.at_start.push(first);

        self.job::<J>()
    }

    fn data<J: Job>(&mut self, job: J) -> Value {
        serde_json::to_value(job).unwrap_or_else(|source| {
            self.mistake.get_or_insert(unserializable::<J>(source));

            Value::Null
        })
    }

    /// Refuses what can't work, before anything reaches Redis.
    pub(crate) fn check(&mut self) -> Result<(), Error> {
        if let Some(mistake) = self.mistake.take() {
            return Err(mistake);
        }
        for (&queue, options) in &self.limits {
            if let Some(limit) = options.invalid() {
                return Err(Error::InvalidQueue { queue, limit });
            }
        }
        let mut ids = HashSet::new();
        for schedule in &self.schedules {
            if !ids.insert((schedule.queue, &schedule.id)) {
                return Err(Error::DuplicateSchedule {
                    queue: schedule.queue,
                    schedule: schedule.id.clone(),
                });
            }
            schedule.check()?;
        }

        Ok(())
    }
}

pub(crate) fn unserializable<J: Job>(source: serde_json::Error) -> Error {
    Error::UnserializableJob {
        queue: J::options().queue,
        job: J::NAME,
        source,
    }
}

/// The id that `BullMQ` gives the run of a schedule at this time.
fn run_id(schedule: &str, next: u64) -> String {
    format!("repeat:{schedule}:{next}")
}

fn read<J: Job>(data: Value) -> Result<J, Error> {
    serde_json::from_value(data).map_err(|source| Error::UnreadableJob {
        queue: J::options().queue,
        job: J::NAME,
        source,
    })
}

/// The limits of a queue. The application doesn't start with a limit of zero, which is an [`Error::InvalidQueue`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueueOptions {
    pub(crate) concurrency: u32,
    pub(crate) global_concurrency: Option<u32>,
    pub(crate) rate: Option<(u32, Duration)>,
    pub(crate) lock: Duration,
    pub(crate) max_stalls: u32,
    pub(crate) max_starts: Option<u32>,
    pub(crate) retention_completed: Option<Duration>,
    pub(crate) retention_failed: Option<Duration>,
    pub(crate) most_completed: Option<usize>,
    pub(crate) most_failed: Option<usize>,
}

impl Default for QueueOptions {
    fn default() -> Self {
        Self {
            concurrency: 1,
            global_concurrency: None,
            rate: None,
            lock: Duration::from_secs(30),
            max_stalls: 1,
            max_starts: None,
            retention_completed: None,
            retention_failed: None,
            most_completed: None,
            most_failed: None,
        }
    }
}

impl QueueOptions {
    /// How many jobs run at once in this process. Defaults to 1.
    pub fn concurrency(&mut self, jobs: u32) -> &mut Self {
        self.concurrency = jobs;
        self
    }

    /// How many jobs run at once across all processes. Defaults to no limit.
    pub fn global_concurrency(&mut self, jobs: u32) -> &mut Self {
        self.global_concurrency = Some(jobs);
        self
    }

    /// How many jobs start per window across all processes. Defaults to no limit.
    pub fn rate_limit(&mut self, jobs: u32, per: impl Into<ExactDuration>) -> &mut Self {
        self.rate = Some((jobs, *per.into()));
        self
    }

    /// How long a job stays locked without a sign of life from its process, at least a second. Defaults to 30 seconds. Another process takes the job at a check after that, which runs at the same interval.
    pub fn lock_for(&mut self, duration: impl Into<ExactDuration>) -> &mut Self {
        self.lock = *duration.into();
        self
    }

    /// How often a job may lose its process, such as in a crash, and still run again. Defaults to 1. `BullMQ` fails the job after that, without running it. A job of a schedule has no such limit.
    pub fn max_stalls(&mut self, stalls: u32) -> &mut Self {
        self.max_stalls = stalls;
        self
    }

    /// How often a job may start in all, which also counts the runs after a release, a crash or its children. Defaults to no limit. `BullMQ` fails the job at the start after that, without running it.
    pub fn max_starts(&mut self, starts: u32) -> &mut Self {
        self.max_starts = Some(starts);
        self
    }

    /// How long the completed jobs of this queue are kept, in whole seconds. Defaults to [`Config::retention_completed`](crate::Config::retention_completed).
    pub fn keep_completed_for(&mut self, duration: impl Into<ExactDuration>) -> &mut Self {
        self.retention_completed = Some(*duration.into());
        self
    }

    /// How long the failed jobs of this queue are kept, in whole seconds. Defaults to [`Config::retention_failed`](crate::Config::retention_failed).
    pub fn keep_failed_for(&mut self, duration: impl Into<ExactDuration>) -> &mut Self {
        self.retention_failed = Some(*duration.into());
        self
    }

    /// How many completed jobs of this queue are kept at most, the latest ones. Defaults to no limit. They still go once they're too old, and 0 keeps none.
    pub fn keep_completed(&mut self, jobs: usize) -> &mut Self {
        self.most_completed = Some(jobs);
        self
    }

    /// How many failed jobs of this queue are kept at most, the latest ones. Defaults to no limit. They still go once they're too old, and 0 keeps none.
    pub fn keep_failed(&mut self, jobs: usize) -> &mut Self {
        self.most_failed = Some(jobs);
        self
    }

    fn invalid(&self) -> Option<QueueLimit> {
        if self.concurrency == 0 {
            return Some(QueueLimit::Concurrency);
        }
        if self.global_concurrency == Some(0) {
            return Some(QueueLimit::GlobalConcurrency);
        }
        if self.lock < Duration::from_secs(1) {
            return Some(QueueLimit::Lock);
        }
        if self.max_starts == Some(0) {
            return Some(QueueLimit::Starts);
        }

        match self.rate {
            Some((0, _)) => Some(QueueLimit::RateLimitJobs),
            Some((_, per)) if millis(per) == 0 => Some(QueueLimit::RateLimitWindow),
            _ => None,
        }
    }
}

/// When a [`Schedule`] runs its job.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
#[expect(
    clippy::large_enum_variant,
    reason = "an application has few schedules, and a box would be part of the API"
)]
pub enum Repeat {
    /// After each interval of at least a millisecond, for the first time one interval from now.
    Every(Duration),
    /// At the times that a cron pattern matches.
    Cron {
        /// The pattern, with an optional field for the seconds in front.
        pattern: Cron,
        /// The time zone of the pattern.
        timezone: Tz,
    },
}

impl Repeat {
    /// Runs the job after each interval, such as `1.hours()`.
    #[must_use]
    pub fn every(interval: impl Into<ExactDuration>) -> Self {
        Self::Every(*interval.into())
    }

    /// Runs the job at the times that the pattern matches in the time zone, such as `"0 0 * * *".parse()?` in [`Tz::UTC`].
    #[must_use]
    pub fn cron(pattern: Cron, timezone: Tz) -> Self {
        Self::Cron { pattern, timezone }
    }

    fn to_bullmq(&self) -> RepeatOptions {
        match self {
            Self::Every(interval) => RepeatOptions {
                every: Some(millis(*interval)),
                start_date: Some(millis(now() + *interval)),
                ..Default::default()
            },
            Self::Cron { pattern, timezone } => RepeatOptions {
                pattern: Some(pattern.as_str().to_owned()),
                // BullMQ takes a pattern without a time zone as UTC.
                tz: (*timezone != Tz::UTC).then(|| timezone.name().to_owned()),
                ..Default::default()
            },
        }
    }

    /// Whether `BullMQ` holds the same rhythm. It may hold another spelling of the pattern, because a parsed one turns `MON` into `1`.
    fn matches(&self, current: &JobSchedulerJson) -> bool {
        match self {
            Self::Every(interval) => {
                current.pattern.is_none() && current.every == Some(millis(*interval))
            }
            Self::Cron { pattern, timezone } => {
                let held = current.pattern.as_deref().map(str::parse::<Cron>);
                let zone = current.tz.as_deref().map_or(Ok(Tz::UTC), str::parse);

                current.every.is_none()
                    && matches!(held, Some(Ok(held)) if held == *pattern)
                    && zone == Ok(*timezone)
            }
        }
    }
}

/// A job that is dispatched again and again, from [`Queues::schedule`].
#[derive(Debug)]
pub struct Schedule {
    id: String,
    pub(crate) queue: &'static str,
    job: &'static str,
    data: Value,
    options: bullmq::JobOptions,
    repeat: Repeat,
    limit: Option<u32>,
    from: Option<Timestamp>,
    until: Option<Timestamp>,
    enabled: bool,
}

enum State {
    /// Redis holds no schedule or another one. `BullMQ` keeps the count and the next run of the old one, unless it's removed first.
    Changed {
        restarts: bool,
    },
    Planned,
    /// The run with this number is missing.
    Lost {
        run: u64,
    },
    /// The last run of the limit is over.
    Ended,
}

/// A schedule on its way to the queue, from [`Bullmq::schedule`]. Awaiting it stores the schedule, and says there what it fails with.
#[derive(Debug)]
#[must_use = "a schedule is stored only when it is awaited"]
pub struct PendingSchedule<'a> {
    bullmq: &'a Bullmq,
    schedule: Result<Schedule, Error>,
}

impl PendingSchedule<'_> {
    /// Ends the schedule after this many runs, as [`Schedule::limit`] does.
    pub fn limit(self, runs: u32) -> Self {
        self.with(|schedule| schedule.limit(runs))
    }

    /// Plans no run before this time, as [`Schedule::from`] does.
    pub fn from(self, time: impl Into<Timestamp>) -> Self {
        self.with(|schedule| schedule.from(time))
    }

    /// Plans no run after this time, as [`Schedule::until`] does.
    pub fn until(self, time: impl Into<Timestamp>) -> Self {
        self.with(|schedule| schedule.until(time))
    }

    fn with(mut self, change: impl FnOnce(&mut Schedule) -> &mut Schedule) -> Self {
        if let Ok(schedule) = &mut self.schedule {
            change(schedule);
        }
        self
    }
}

impl<'a> IntoFuture for PendingSchedule<'a> {
    type Output = Result<(), Error>;
    type IntoFuture = BoxFuture<'a, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let schedule = self.schedule?;
            schedule.check()?;

            schedule.ensure(self.bullmq).await
        })
    }
}

impl Bullmq {
    /// Await the result to dispatch a registered job again and again from now on, such as once per customer. It's the counterpart of [`Queues::schedule`] for a running application, and calling it again with the same settings changes nothing.
    ///
    /// The schedule stays until it's [removed](Self::unschedule), also across restarts. The server only repairs the schedules of [`Queues::schedule`], so call this again when a crash may have lost the next run.
    ///
    /// Awaiting fails with [`Error::UnknownJob`] for a job that isn't registered, with [`Error::UnserializableJob`] for one that can't be stored, with [`Error::ZeroInterval`], [`Error::UnreachableCron`] or [`Error::NoRuns`] for a schedule that never runs, with [`Error::Timeout`] when Redis is too slow, and with [`Error::Bullmq`] when it refuses the schedule. After the last two, the schedule may be missing, so call this again.
    pub fn schedule<J: Job>(
        &self,
        id: impl Display,
        job: J,
        repeat: Repeat,
    ) -> PendingSchedule<'_> {
        let schedule = serde_json::to_value(job)
            .map_err(unserializable::<J>)
            .map(|data| Schedule::new::<J>(id, data, repeat))
            .and_then(|schedule| {
                if self.runs::<J>(schedule.queue) {
                    Ok(schedule)
                } else {
                    Err(Error::UnknownJob {
                        queue: schedule.queue,
                        job: J::NAME,
                    })
                }
            });

        PendingSchedule {
            bullmq: self,
            schedule,
        }
    }

    /// The schedules that Redis holds for the queue, also those of [`Queues::schedule`], by the time of their next run. The `key` of each is its id for [`unschedule`](Self::unschedule).
    ///
    /// # Errors
    ///
    /// Fails like [`pause`](Self::pause).
    pub async fn schedules(
        &self,
        queue: impl Into<&'static str>,
    ) -> Result<Vec<JobSchedulerJson>, Error> {
        let queue = queue.into();

        self.within(Operation::ReadSchedules { queue }, async {
            let queue = self.queue(queue).await?;

            Ok(queue.get_job_schedulers(0, -1, true).await?)
        })
        .await
    }

    /// Removes a schedule and its next run, unless that runs already. A job can end its own schedule with it. A schedule from [`Queues::schedule`] comes back at the next start.
    ///
    /// # Errors
    ///
    /// Fails with [`Error::UnknownQueue`] for a queue that isn't registered, with [`Error::Timeout`] when Redis is too slow, and with [`Error::Bullmq`] when it refuses the change. After the last two, call it again. A run that was due may still start then.
    pub async fn unschedule(
        &self,
        queue: impl Into<&'static str>,
        id: impl Display,
    ) -> Result<(), Error> {
        let (queue, schedule) = (queue.into(), id.to_string());
        let operation = Operation::RemoveSchedule {
            queue,
            schedule: schedule.clone(),
        };

        self.within(operation, async {
            let queue = self.queue(queue).await?;
            let current = queue.get_job_scheduler(&schedule).await?;
            queue.remove_job_scheduler(&schedule).await?;
            // BullMQ only removes a run that is still delayed.
            if let Some(next) = current.and_then(|current| current.next) {
                let run = run_id(&schedule, next);
                if let JobState::Waiting | JobState::Prioritized = queue.get_job_state(&run).await?
                {
                    queue.remove(&run).await?;
                }
            }

            Ok(())
        })
        .await
    }
}

impl Schedule {
    /// How long `BullMQ` gets to plan the next run after the last one finished.
    const RECHECK: Duration = Duration::from_secs(2);

    fn new<J: Job>(id: impl Display, data: Value, repeat: Repeat) -> Self {
        let options = J::options();

        Self {
            id: id.to_string(),
            queue: options.queue,
            job: J::NAME,
            data,
            // BullMQ doesn't store the order for a schedule, so it would never match.
            options: bullmq::JobOptions {
                lifo: None,
                ..options.to_bullmq()
            },
            repeat,
            limit: None,
            from: None,
            until: None,
            enabled: true,
        }
    }

    /// Removes the schedule at start when `enabled` is false.
    pub fn when(&mut self, enabled: bool) -> &mut Self {
        self.enabled = enabled;
        self
    }

    /// Ends the schedule after this many runs. The tries of one job are one run. Another setting of the schedule or of its job starts the count again.
    ///
    /// A crash right after a run can repeat it on a queue that doesn't keep its finished jobs, because nothing shows then that it ran.
    pub fn limit(&mut self, runs: u32) -> &mut Self {
        self.limit = Some(runs);
        self
    }

    /// Plans no run before this time, which is the first run of a [`Repeat::Every`].
    pub fn from(&mut self, time: impl Into<Timestamp>) -> &mut Self {
        self.from = Some(time.into());
        self
    }

    /// Plans no run after this time. The schedule is removed at the first start after it.
    pub fn until(&mut self, time: impl Into<Timestamp>) -> &mut Self {
        self.until = Some(time.into());
        self
    }

    fn check(&self) -> Result<(), Error> {
        let (queue, schedule) = (self.queue, || self.id.clone());
        if self.limit == Some(0) {
            return Err(Error::NoRuns {
                queue,
                schedule: schedule(),
            });
        }

        match &self.repeat {
            Repeat::Every(interval) if millis(*interval) == 0 => Err(Error::ZeroInterval {
                queue,
                schedule: schedule(),
            }),
            Repeat::Every(_) => Ok(()),
            Repeat::Cron { pattern, timezone } => {
                let zone = Some(timezone.name());
                next_cron_millis(pattern.as_str(), millis(now()), zone, None)
                    .map(drop)
                    .map_err(|source| Error::UnreachableCron {
                        queue,
                        schedule: schedule(),
                        source,
                    })
            }
        }
    }

    /// Registers the schedule when it changed or lost its next run. Doing it every time would delete a run that is due.
    pub(crate) async fn ensure(&self, bullmq: &Bullmq) -> Result<(), Error> {
        if !self.enabled || self.is_over() {
            return bullmq.unschedule(self.queue, &self.id).await;
        }

        match self.state(bullmq).await? {
            State::Planned | State::Ended => Ok(()),
            State::Changed { restarts } => {
                if restarts {
                    bullmq.unschedule(self.queue, &self.id).await?;
                }
                self.register(bullmq, 1).await
            }
            State::Lost { run } => self.register(bullmq, run).await,
        }
    }

    /// Leaves a schedule with other settings alone, because another process wrote it.
    pub(crate) async fn repair(&self, bullmq: &Bullmq) -> Result<(), Error> {
        if !self.enabled || self.is_over() {
            return Ok(());
        }

        match self.state(bullmq).await? {
            State::Lost { run } => self.register(bullmq, run).await,
            State::Changed { .. } | State::Planned | State::Ended => Ok(()),
        }
    }

    fn is_over(&self) -> bool {
        self.until.is_some_and(|until| since_epoch(until) < now())
    }

    async fn state(&self, bullmq: &Bullmq) -> Result<State, Error> {
        let mut lost = None;
        loop {
            let Some((current, state)) = self.current(bullmq).await? else {
                return Ok(State::Changed { restarts: false });
            };
            if !self.matches(&current) {
                let restarts = self.limit.is_some() || !self.starts_like(&current);
                return Ok(State::Changed { restarts });
            }
            if matches!(
                state,
                JobState::Waiting | JobState::Active | JobState::Delayed | JobState::Prioritized
            ) {
                return Ok(State::Planned);
            }
            let run = current.iteration_count;
            if self.limit.is_some_and(|limit| run >= limit.into()) {
                return Ok(State::Ended);
            }
            if lost == Some(current.next) {
                let run = match state {
                    // The run is over or waits for its children, so the one after it is missing.
                    JobState::Completed | JobState::Failed | JobState::WaitingChildren => run + 1,
                    _ => run,
                };

                return Ok(State::Lost { run });
            }
            lost = Some(current.next);
            tokio::time::sleep(Self::RECHECK).await;
        }
    }

    /// What Redis holds under the id of the schedule, and where its next run is.
    async fn current(
        &self,
        bullmq: &Bullmq,
    ) -> Result<Option<(JobSchedulerJson, JobState)>, Error> {
        let operation = Operation::CheckSchedule {
            queue: self.queue,
            schedule: self.id.clone(),
        };
        let look = async {
            let queue = bullmq.queue(self.queue).await?;
            let Some(mut current) = queue.get_job_scheduler(&self.id).await? else {
                return Ok(None);
            };
            let run = run_id(&self.id, current.next.unwrap_or_default());
            let state = queue.get_job_state(&run).await?;
            // The job knows its number for sure, but only the schedule still has it once the job is gone.
            let counted = queue.get_job(&run).await?;
            let counted = counted.and_then(|job| job.opts().repeat.as_ref()?.count);
            current.iteration_count = counted.unwrap_or(current.iteration_count);

            Ok(Some((current, state)))
        };

        bullmq.within(operation, look).await
    }

    /// Plans the run with this number.
    async fn register(&self, bullmq: &Bullmq, run: u64) -> Result<(), Error> {
        let repeat = self.repeat.to_bullmq();
        let repeat = RepeatOptions {
            limit: self.limit.map(Into::into),
            start_date: self.start().or(repeat.start_date),
            end_date: self.end(),
            count: Some(run.saturating_sub(1)),
            ..repeat
        };
        let operation = Operation::RegisterSchedule {
            queue: self.queue,
            schedule: self.id.clone(),
        };
        let next = bullmq
            .within(operation, async {
                let queue = bullmq.queue(self.queue).await?;
                if run > 1 {
                    // BullMQ keeps the old number in the schedule, so the limit would let one more run through.
                    let _: usize = queue
                        .connection()
                        .connection()
                        .hset(format!("{}:{}", queue.keys().repeat(), self.id), "ic", run)
                        .await
                        .map_err(bullmq::Error::from)?;
                }

                Ok(queue
                    .upsert_job_scheduler(
                        &self.id,
                        repeat,
                        Some(self.job),
                        Some(self.data.clone()),
                        Some(self.options.clone()),
                    )
                    .await?)
            })
            .await?;
        if next.is_none() {
            return Err(Error::UnplannedSchedule {
                queue: self.queue,
                schedule: self.id.clone(),
            });
        }
        tracing::info!(
            queue = self.queue,
            schedule = self.id,
            "Registered the schedule."
        );

        Ok(())
    }

    /// The start that `BullMQ` gets for a schedule that hasn't started yet.
    fn start(&self) -> Option<u64> {
        let from = since_epoch(self.from?);
        if from <= now() {
            return None;
        }

        match self.repeat {
            Repeat::Every(_) => Some(millis(from)),
            // BullMQ looks for the first match after the start, which would miss one at that very time.
            Repeat::Cron { .. } => Some(millis(from) - 1),
        }
    }

    fn end(&self) -> Option<u64> {
        self.until.map(|until| millis(since_epoch(until)))
    }

    fn starts_like(&self, current: &JobSchedulerJson) -> bool {
        match (self.start(), current.start_date) {
            (Some(start), held) => held == Some(start),
            (None, None) => true,
            (None, Some(held)) => match self.repeat {
                // An interval stores its first run as the start. The second one leaves room for the clock of another process.
                Repeat::Every(interval) => {
                    held <= millis(now()).saturating_add(millis(interval).saturating_mul(2))
                }
                Repeat::Cron { .. } => held <= millis(now()),
            },
        }
    }

    fn matches(&self, current: &JobSchedulerJson) -> bool {
        // BullMQ doesn't store an empty object.
        let data = current.data.clone().unwrap_or_else(|| json!({}));

        current.name == self.job
            && self.repeat.matches(current)
            && self.starts_like(current)
            && current.limit == self.limit.map(Into::into)
            && current.end_date == self.end()
            && data == self.data
            && current.opts == serde_json::to_value(&self.options).ok()
    }
}
