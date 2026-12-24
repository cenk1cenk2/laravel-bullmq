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
use laravel::time::ExactDuration;
use serde_json::{Value, json};

use crate::{Attempt, Bullmq, Error, Job, Operation, QueueLimit, millis, now};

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
        let options = J::options();
        let data = self.data(job);

        self.job::<J>().schedules.push_mut(Schedule {
            id: id.to_string(),
            queue: options.queue,
            job: J::NAME,
            data,
            options: options.to_bullmq(),
            repeat,
            enabled: true,
        })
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
}

impl Default for QueueOptions {
    fn default() -> Self {
        Self {
            concurrency: 1,
            global_concurrency: None,
            rate: None,
            lock: Duration::from_secs(30),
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
    queue: &'static str,
    job: &'static str,
    data: Value,
    options: bullmq::JobOptions,
    repeat: Repeat,
    enabled: bool,
}

enum State {
    Changed,
    Planned,
    Lost,
}

impl Schedule {
    /// How long `BullMQ` gets to plan the next run after the last one finished.
    const RECHECK: Duration = Duration::from_secs(2);

    /// Removes the schedule at start when `enabled` is false.
    pub fn when(&mut self, enabled: bool) -> &mut Self {
        self.enabled = enabled;
        self
    }

    fn check(&self) -> Result<(), Error> {
        let (queue, schedule) = (self.queue, || self.id.clone());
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
        if !self.enabled {
            return self.remove(bullmq).await;
        }

        match self.state(bullmq).await? {
            State::Planned => Ok(()),
            State::Changed | State::Lost => self.register(bullmq).await,
        }
    }

    /// Leaves a schedule with other settings alone, because another process wrote it.
    pub(crate) async fn repair(&self, bullmq: &Bullmq) -> Result<(), Error> {
        if self.enabled && matches!(self.state(bullmq).await?, State::Lost) {
            self.register(bullmq).await?;
        }

        Ok(())
    }

    async fn state(&self, bullmq: &Bullmq) -> Result<State, Error> {
        let mut lost = None;
        while let Some((next, state)) = self.next_run(bullmq).await? {
            if matches!(
                state,
                JobState::Waiting | JobState::Active | JobState::Delayed | JobState::Prioritized
            ) {
                return Ok(State::Planned);
            }
            if lost == Some(next) {
                return Ok(State::Lost);
            }
            lost = Some(next);
            tokio::time::sleep(Self::RECHECK).await;
        }

        Ok(State::Changed)
    }

    /// The time and state of the next run, unless Redis holds other settings or none.
    async fn next_run(&self, bullmq: &Bullmq) -> Result<Option<(u64, JobState)>, Error> {
        let operation = Operation::CheckSchedule {
            queue: self.queue,
            schedule: self.id.clone(),
        };
        let look = async {
            let queue = bullmq.queue(self.queue).await?;
            let current = queue.get_job_scheduler(&self.id).await?;
            let Some(current) = current.filter(|current| self.matches(current)) else {
                return Ok(None);
            };
            let next = current.next.unwrap_or_default();
            let id = format!("repeat:{}:{next}", self.id);

            Ok(Some((next, queue.get_job_state(&id).await?)))
        };

        bullmq.within(operation, look).await
    }

    async fn register(&self, bullmq: &Bullmq) -> Result<(), Error> {
        let operation = Operation::RegisterSchedule {
            queue: self.queue,
            schedule: self.id.clone(),
        };
        let next = bullmq
            .within(operation, async {
                let queue = bullmq.queue(self.queue).await?;

                Ok(queue
                    .upsert_job_scheduler(
                        &self.id,
                        self.repeat.to_bullmq(),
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

    async fn remove(&self, bullmq: &Bullmq) -> Result<(), Error> {
        let operation = Operation::RemoveSchedule {
            queue: self.queue,
            schedule: self.id.clone(),
        };

        bullmq
            .within(operation, async {
                let queue = bullmq.queue(self.queue).await?;
                queue.remove_job_scheduler(&self.id).await?;

                Ok(())
            })
            .await
    }

    fn matches(&self, current: &JobSchedulerJson) -> bool {
        // BullMQ doesn't store an empty object.
        let data = current.data.clone().unwrap_or_else(|| json!({}));

        current.name == self.job
            && self.repeat.matches(current)
            && data == self.data
            && current.opts == serde_json::to_value(&self.options).ok()
    }
}
