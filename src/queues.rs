use std::any::TypeId;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use bullmq::job_scheduler::{JobSchedulerJson, RepeatOptions, next_cron_millis};
use bullmq::types::JobState;
use futures::future::BoxFuture;
use laravel::time::ExactDuration;
use laravel::{Error, Result};
use serde_json::{Value, json};

use crate::{Attempt, Job, millis, now};

type Run = fn(Value, Arc<Attempt>) -> BoxFuture<'static, Result<()>>;
type Dispatch = fn(Value) -> BoxFuture<'static, Result<()>>;

#[derive(Clone, Copy)]
pub(crate) struct Handler {
    pub(crate) job: TypeId,
    pub(crate) run: Run,
}

/// The jobs, queue limits and schedules of the application.
#[derive(Default)]
pub struct Queues {
    pub(crate) jobs: HashMap<(&'static str, &'static str), Handler>,
    pub(crate) queues: HashMap<&'static str, Queue>,
    pub(crate) schedules: Vec<Schedule>,
    pub(crate) at_start: Vec<(Value, Dispatch)>,
}

impl Queues {
    /// Runs the job in this application, on the queue of its options.
    ///
    /// # Panics
    ///
    /// Panics when another job type has the same name on the same queue.
    pub fn job<J: Job>(&mut self) -> &mut Self {
        let queue = J::options().queue;
        self.queue(queue);
        let handler = Handler {
            job: TypeId::of::<J>(),
            run: |data, attempt| {
                Box::pin(async move { serde_json::from_value::<J>(data)?.handle(&attempt).await })
            },
        };
        let registered = self.jobs.entry((queue, J::NAME)).or_insert(handler);
        assert!(
            registered.job == handler.job,
            "two jobs are named `{}` on the queue `{queue}`",
            J::NAME
        );
        self
    }

    /// Sets the limits of a queue. A queue belongs to one application, whose worker fails the jobs that it doesn't know. A limit that isn't set is removed from the queue at start.
    pub fn queue(&mut self, name: &'static str) -> &mut Queue {
        self.queues.entry(name).or_default()
    }

    /// Registers the job, and dispatches it on a schedule, once across all processes. Each start writes the settings, so stop the old processes before you start one with other settings.
    ///
    /// To retire a schedule, keep it with `when(false)` for one release. The crate doesn't touch schedules that it doesn't know.
    pub fn schedule<J: Job>(&mut self, id: impl Into<String>, job: J) -> &mut Schedule {
        self.job::<J>();
        let options = J::options();
        self.schedules.push(Schedule {
            id: id.into(),
            queue: options.queue,
            job: J::NAME,
            data: serde_json::to_value(job).expect("a job serializes"),
            options: options.to_bullmq(),
            repeat: RepeatOptions::default(),
            enabled: true,
        });
        self.schedules.last_mut().expect("just pushed")
    }

    /// Registers the job, and dispatches it as [`JobOptions::unique`](crate::JobOptions::unique) each time a process starts. It's dropped while an earlier one still waits or runs, and a start that got no answer from Redis repeats it.
    pub fn at_start<J: Job>(&mut self, job: J) -> &mut Self {
        self.at_start.push((
            serde_json::to_value(job).expect("a job serializes"),
            |data| {
                Box::pin(
                    async move { serde_json::from_value::<J>(data)?.dispatch().unique().await },
                )
            },
        ));
        self.job::<J>()
    }

    /// Refuses settings that BullMQ would refuse only after Redis changed.
    pub(crate) fn check(&self) -> Result<()> {
        for (name, queue) in &self.queues {
            if queue.concurrency == 0
                || queue.global_concurrency == Some(0)
                || queue
                    .rate
                    .is_some_and(|(jobs, per)| jobs == 0 || millis(per) == 0)
                || queue.lock < Duration::from_secs(1)
            {
                return Err(Error::msg(format!(
                    "the queue `{name}` needs limits above zero and a lock of at least a second"
                )));
            }
        }
        let mut ids = HashSet::new();
        for Schedule {
            id, queue, repeat, ..
        } in &self.schedules
        {
            if !ids.insert((queue, id)) {
                return Err(Error::msg(format!(
                    "the queue `{queue}` has two schedules `{id}`"
                )));
            }
            if repeat.every.is_some() == repeat.pattern.is_some() || repeat.every == Some(0) {
                return Err(Error::msg(format!(
                    "the schedule `{id}` needs either an interval or a cron pattern"
                )));
            }
            if let Some(pattern) = &repeat.pattern {
                next_cron_millis(pattern, millis(now()), repeat.tz.as_deref(), None)?;
            }
        }

        Ok(())
    }
}

pub struct Queue {
    pub(crate) concurrency: usize,
    pub(crate) global_concurrency: Option<u64>,
    pub(crate) rate: Option<(u64, Duration)>,
    pub(crate) lock: Duration,
}

impl Default for Queue {
    fn default() -> Self {
        Self {
            concurrency: 1,
            global_concurrency: None,
            rate: None,
            lock: Duration::from_secs(30),
        }
    }
}

impl Queue {
    /// How many jobs run at once in this process.
    pub fn concurrency(&mut self, jobs: usize) -> &mut Self {
        self.concurrency = jobs;
        self
    }

    /// How many jobs run at once across all processes.
    pub fn global_concurrency(&mut self, jobs: u64) -> &mut Self {
        self.global_concurrency = Some(jobs);
        self
    }

    /// How many jobs start per window across all processes.
    pub fn rate_limit(&mut self, jobs: u64, per: impl Into<ExactDuration>) -> &mut Self {
        self.rate = Some((jobs, *per.into()));
        self
    }

    /// How long a job stays locked without a sign of life from its process. Another process takes it at a check after that, which runs at the same interval.
    pub fn lock_for(&mut self, duration: impl Into<ExactDuration>) -> &mut Self {
        self.lock = *duration.into();
        self
    }
}

pub struct Schedule {
    pub(crate) id: String,
    pub(crate) queue: &'static str,
    job: &'static str,
    data: Value,
    options: bullmq::JobOptions,
    repeat: RepeatOptions,
    enabled: bool,
}

enum State {
    Changed,
    Planned,
    Lost,
}

impl Schedule {
    /// Runs every `interval`, for the first time one interval from now.
    pub fn every(&mut self, interval: impl Into<ExactDuration>) -> &mut Self {
        self.repeat.every = Some(millis(*interval.into()));
        self
    }

    pub fn cron(&mut self, pattern: impl Into<String>) -> &mut Self {
        self.repeat.pattern = Some(pattern.into());
        self
    }

    /// The time zone of the cron pattern, such as `Europe/Vienna`. Defaults to UTC.
    pub fn timezone(&mut self, name: impl Into<String>) -> &mut Self {
        self.repeat.tz = Some(name.into());
        self
    }

    /// Removes the schedule at start when `enabled` is false.
    pub fn when(&mut self, enabled: bool) -> &mut Self {
        self.enabled = enabled;
        self
    }

    /// Registers the schedule when it changed or lost its next run. Doing it every time would delete a run that is due.
    pub(crate) async fn ensure(&self, queue: &bullmq::Queue) -> Result<()> {
        if !self.enabled {
            queue.remove_job_scheduler(&self.id).await?;
            return Ok(());
        }
        match self.state(queue).await? {
            State::Planned => Ok(()),
            State::Changed | State::Lost => self.register(queue).await,
        }
    }

    /// Leaves a schedule with other settings alone, because another process wrote it.
    pub(crate) async fn repair(&self, queue: &bullmq::Queue) -> Result<()> {
        if self.enabled && matches!(self.state(queue).await?, State::Lost) {
            self.register(queue).await?;
        }

        Ok(())
    }

    async fn state(&self, queue: &bullmq::Queue) -> Result<State> {
        let mut lost = None;
        while let Some(current) = queue
            .get_job_scheduler(&self.id)
            .await?
            .filter(|current| self.matches(current))
        {
            let next = current.next.unwrap_or_default();
            let state = queue
                .get_job_state(&format!("repeat:{}:{next}", self.id))
                .await?;
            if matches!(
                state,
                JobState::Waiting | JobState::Active | JobState::Delayed | JobState::Prioritized
            ) {
                return Ok(State::Planned);
            }
            if lost == Some(next) {
                return Ok(State::Lost);
            }
            // BullMQ plans the next run a moment after the last one finished.
            lost = Some(next);
            tokio::time::sleep(Duration::from_secs(2)).await;
        }

        Ok(State::Changed)
    }

    async fn register(&self, queue: &bullmq::Queue) -> Result<()> {
        let start = self.repeat.every.map(|every| millis(now()) + every);
        let repeat = RepeatOptions {
            start_date: start,
            ..self.repeat.clone()
        };
        let next = queue
            .upsert_job_scheduler(
                &self.id,
                repeat,
                Some(self.job),
                Some(self.data.clone()),
                Some(self.options.clone()),
            )
            .await?;
        if next.is_none() {
            return Err(Error::msg(format!(
                "BullMQ planned no run for the schedule `{}`",
                self.id
            )));
        }
        tracing::info!(
            queue = self.queue,
            schedule = self.id,
            "Registered the schedule."
        );

        Ok(())
    }

    fn matches(&self, current: &JobSchedulerJson) -> bool {
        // BullMQ doesn't store an empty object.
        let data = current.data.clone().unwrap_or_else(|| json!({}));

        current.name == self.job
            && current.every == self.repeat.every
            && current.pattern == self.repeat.pattern
            && current.tz == self.repeat.tz
            && data == self.data
            && current.opts == serde_json::to_value(&self.options).ok()
    }
}
