use std::ops::Range;

use bullmq::error::error_code;
use bullmq::flow_producer::GetFlowOptions;
use bullmq::types::JobState as State;
use bullmq::{FlowProducer, JobNode};
use laravel::time::ExactDuration;

use crate::job::{duplicates_of, is_reserved};
use crate::{Bullmq, Error, Job, Operation, millis};

/// Where a stored job is. The states are the fields of [`QueueSizes`](crate::QueueSizes).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum JobState {
    /// Ready for a worker, also with a priority or on a paused queue.
    Pending,
    /// Waits out a delay from its dispatch, a schedule, a release or a retry.
    Delayed,
    /// Runs in a worker.
    Reserved,
    /// Waits for its children.
    WaitingChildren,
    /// Completed, and is still kept.
    Completed,
    /// Failed for good, and is still kept.
    Failed,
}

impl JobState {
    fn from_bullmq(state: State) -> Option<Self> {
        match state {
            State::Waiting | State::Prioritized => Some(Self::Pending),
            State::Delayed => Some(Self::Delayed),
            State::Active => Some(Self::Reserved),
            State::WaitingChildren => Some(Self::WaitingChildren),
            State::Completed => Some(Self::Completed),
            State::Failed => Some(Self::Failed),
            State::Unknown => None,
        }
    }

    /// The lists that `BullMQ` keeps the jobs in, in the order that a worker takes from them.
    pub(crate) fn lists(self) -> &'static [&'static str] {
        match self {
            Self::Pending => &["waiting", "paused", "prioritized"],
            Self::Delayed => &["delayed"],
            Self::Reserved => &["active"],
            Self::WaitingChildren => &["waiting-children"],
            Self::Completed => &["completed"],
            Self::Failed => &["failed"],
        }
    }

    fn is_finished(self) -> bool {
        match self {
            Self::Completed | Self::Failed => true,
            Self::Pending | Self::Delayed | Self::Reserved | Self::WaitingChildren => false,
        }
    }
}

impl Bullmq {
    /// `BullMQ` reads no more children than this of each job in a flow.
    const FLOW_CHILDREN: usize = 1000;
    /// How many jobs `BullMQ` deletes in one step, during which Redis does nothing else.
    const OBLITERATED_AT_ONCE: usize = 1000;

    /// The `BullMQ` job with this [id](crate::PendingDispatch::id), such as for its data, progress or result, or `None` when the queue doesn't keep it.
    ///
    /// # Errors
    ///
    /// Fails like [`pause`](Self::pause).
    pub async fn find(
        &self,
        queue: impl Into<&'static str>,
        id: impl AsRef<str>,
    ) -> Result<Option<bullmq::Job>, Error> {
        let (queue, id) = (queue.into(), id.as_ref());

        self.within(reads(queue, id), self.stored(queue, id)).await
    }

    pub(crate) async fn stored(
        &self,
        queue: &'static str,
        id: &str,
    ) -> Result<Option<bullmq::Job>, Error> {
        let queue = self.queue(queue).await?;
        // BullMQ takes whatever has the id as its key for a job, such as the settings of the queue under `meta`.
        if is_reserved(id) {
            return Ok(None);
        }
        let job = queue.get_job(id).await?;

        // The key of a schedule has a name and options too, but no timestamp.
        Ok(job.filter(|job| job.timestamp() > 0))
    }

    /// Where the job with this [id](crate::PendingDispatch::id) is, or `None` when the queue doesn't keep it.
    ///
    /// # Errors
    ///
    /// Fails like [`pause`](Self::pause).
    pub async fn state(
        &self,
        queue: impl Into<&'static str>,
        id: impl AsRef<str>,
    ) -> Result<Option<JobState>, Error> {
        let (queue, id) = (queue.into(), id.as_ref());

        self.within(reads(queue, id), async {
            let state = self.queue(queue).await?.get_job_state(id).await?;

            Ok(JobState::from_bullmq(state))
        })
        .await
    }

    /// The lines that the job with this [id](crate::PendingDispatch::id) [logged](crate::Attempt::log), oldest first.
    ///
    /// # Errors
    ///
    /// Fails like [`pause`](Self::pause).
    pub async fn logs(
        &self,
        queue: impl Into<&'static str>,
        id: impl AsRef<str>,
    ) -> Result<Vec<String>, Error> {
        let (queue, id) = (queue.into(), id.as_ref());

        self.within(reads(queue, id), async {
            let queue = self.queue(queue).await?;
            let (lines, _) = queue.get_job_logs(id, 0, -1, true).await?;

            Ok(lines)
        })
        .await
    }

    /// The job with this [id](crate::PendingDispatch::id) and its children, down to 10 levels and with up to 1000 children per job, or `None` when the queue doesn't keep it.
    ///
    /// `BullMQ` leaves out the children that it deleted after their retention, and those that failed their parent.
    ///
    /// # Errors
    ///
    /// Fails like [`pause`](Self::pause).
    pub async fn flow(
        &self,
        queue: impl Into<&'static str>,
        id: impl AsRef<str>,
    ) -> Result<Option<JobNode>, Error> {
        let (queue, id) = (queue.into(), id.as_ref());

        self.within(reads(queue, id), async {
            let options = GetFlowOptions::new(queue, id).max_children(Self::FLOW_CHILDREN);

            match self.flows(queue).await?.get_flow(options).await {
                Ok(flow) => Ok(Some(flow)),
                Err(bullmq::Error::JobNotFound(_)) => Ok(None),
                Err(error) => Err(error.into()),
            }
        })
        .await
    }

    /// One page of the jobs in a state, such as `0..20`. The finished jobs come latest first, and the others in the order that they run.
    ///
    /// Jobs move while a queue works, so one can be on two pages or on none.
    ///
    /// # Errors
    ///
    /// Fails like [`pause`](Self::pause).
    pub async fn jobs(
        &self,
        queue: impl Into<&'static str>,
        state: JobState,
        page: Range<usize>,
    ) -> Result<Vec<bullmq::Job>, Error> {
        let queue = queue.into();
        if page.is_empty() {
            return Ok(Vec::new());
        }
        let lists = state.lists();
        // BullMQ takes the range from each list, so only the range of a single list can start later.
        let skipped = if lists.len() == 1 { 0 } else { page.start };
        let first = index(page.start - skipped);
        let last = index(page.end - 1);
        let jobs = self
            .within(Operation::ReadJobs { queue }, async {
                let queue = self.queue(queue).await?;

                Ok(queue
                    .get_jobs(lists, first, last, !state.is_finished())
                    .await?)
            })
            .await?;

        Ok(jobs.into_iter().skip(skipped).take(page.len()).collect())
    }

    /// Runs a delayed job this long from now, or at once with a delay of zero, and returns whether the job was a delayed one.
    ///
    /// # Errors
    ///
    /// Fails like [`pause`](Self::pause).
    pub async fn reschedule(
        &self,
        queue: impl Into<&'static str>,
        id: impl AsRef<str>,
        delay: impl Into<ExactDuration>,
    ) -> Result<bool, Error> {
        let (queue, id, delay) = (queue.into(), id.as_ref(), *delay.into());

        self.within(updates(queue, id), async {
            match self.stored(queue, id).await? {
                Some(job) => changed(job.change_delay(millis(delay)).await),
                None => Ok(false),
            }
        })
        .await
    }

    /// Gives a stored job another [priority](crate::JobOptions::priority), and returns whether the queue keeps the job. A job that isn't pending gets its new place once it is.
    ///
    /// # Errors
    ///
    /// Fails like [`pause`](Self::pause).
    pub async fn prioritize(
        &self,
        queue: impl Into<&'static str>,
        id: impl AsRef<str>,
        priority: u16,
    ) -> Result<bool, Error> {
        let (queue, id) = (queue.into(), id.as_ref());

        self.within(updates(queue, id), async {
            match self.stored(queue, id).await? {
                Some(job) => changed(job.change_priority(priority.into(), false).await),
                None => Ok(false),
            }
        })
        .await
    }

    /// Lets the next duplicate of this job run, though [`unique`](crate::JobOptions::unique) or another rule would drop it, and returns whether one would have. The job that is already stored stays.
    ///
    /// # Errors
    ///
    /// Fails like [`pause`](Self::pause).
    pub async fn forget_duplicates<J: Job>(&self, job: &J) -> Result<bool, Error> {
        let queue = J::options().queue;
        let operation = Operation::ForgetDuplicates {
            queue,
            job: J::NAME,
        };

        self.within(operation, async {
            let (queue, id) = (self.queue(queue).await?, duplicates_of(job));

            match queue.get_deduplication_job_id(&id).await? {
                Some(holder) => Ok(queue.remove_deduplication_key(&id, &holder).await?),
                None => Ok(false),
            }
        })
        .await
    }

    /// Deletes the jobs that completed longer ago than this, and returns how many. The queue also does it on its own after its [retention](crate::QueueOptions::keep_completed_for).
    ///
    /// # Errors
    ///
    /// Fails like [`pause`](Self::pause). The jobs before the failure are already deleted.
    pub async fn prune_completed(
        &self,
        queue: impl Into<&'static str>,
        age: impl Into<ExactDuration>,
    ) -> Result<usize, Error> {
        self.prune(queue.into(), JobState::Completed, age.into())
            .await
    }

    /// Deletes the jobs that failed for good longer ago than this, and returns how many, as Laravel's `queue:prune-failed` does.
    ///
    /// # Errors
    ///
    /// Fails like [`prune_completed`](Self::prune_completed).
    pub async fn prune_failed(
        &self,
        queue: impl Into<&'static str>,
        age: impl Into<ExactDuration>,
    ) -> Result<usize, Error> {
        self.prune(queue.into(), JobState::Failed, age.into()).await
    }

    async fn prune(
        &self,
        queue: &'static str,
        state: JobState,
        age: ExactDuration,
    ) -> Result<usize, Error> {
        self.within(Operation::PruneQueue { queue }, async {
            let queue = self.queue(queue).await?;
            let mut pruned = 0;
            for list in state.lists() {
                pruned += queue.clean(millis(*age), 0, list).await?.len();
            }

            Ok(pruned)
        })
        .await
    }

    /// Deletes everything in the queue: the jobs in every state, their logs, the events and the schedules. Running jobs are stopped like jobs that lost their lock. The limits and schedules of the registration are then written again, and a paused queue is resumed.
    ///
    /// Jobs on other queues stay. A child there runs without its deleted parent, and so does a parent whose last open child is deleted, unless a schedule started that parent, as with [`clear`](Self::clear).
    ///
    /// # Errors
    ///
    /// Fails like [`pause`](Self::pause). The queue may then be paused and still hold jobs, so call it again.
    pub async fn obliterate(&self, queue: impl Into<&'static str>) -> Result<(), Error> {
        let name = queue.into();
        self.within(Operation::ObliterateQueue { queue: name }, async {
            let queue = self.queue(name).await?;
            queue.pause().await?;
            // BullMQ leaves out the waiting parents and the hold of a rate limit. It refuses to remove a parent that is the last run of a schedule.
            for schedule in queue.get_job_schedulers(0, -1, true).await? {
                queue.remove_job_scheduler(&schedule.key).await?;
            }
            loop {
                let last = index(Self::OBLITERATED_AT_ONCE - 1);
                let parents = queue.get_waiting_children(0, last).await?;
                if parents.is_empty() {
                    break;
                }
                for parent in parents {
                    queue.remove_without_children(parent.id()).await?;
                }
            }
            queue.obliterate(true, Self::OBLITERATED_AT_ONCE).await?;
            queue.remove_rate_limit_key().await?;

            match self.queues.limits.get(name) {
                Some(options) => Self::limit(&queue, options).await,
                None => Ok(()),
            }
        })
        .await?;
        for schedule in &self.queues.schedules {
            if schedule.queue == name {
                schedule.ensure(self).await?;
            }
        }

        Ok(())
    }

    pub(crate) async fn flows(&self, queue: &'static str) -> Result<FlowProducer, Error> {
        let connection = self.queue(queue).await?.connection().clone();
        let prefix = self.config.prefix.clone();

        Ok(FlowProducer::with_connection(connection, Some(prefix))?)
    }
}

/// Whether the job was there and in the state that the change needs.
fn changed(result: bullmq::Result<()>) -> Result<bool, Error> {
    match result {
        Ok(()) => Ok(true),
        Err(bullmq::Error::Script {
            code: error_code::JOB_NOT_EXIST | error_code::JOB_NOT_IN_STATE,
            ..
        }) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn reads(queue: &'static str, id: &str) -> Operation {
    Operation::ReadJob {
        queue,
        id: id.to_owned(),
    }
}

fn updates(queue: &'static str, id: &str) -> Operation {
    Operation::UpdateJob {
        queue,
        id: id.to_owned(),
    }
}

fn index(position: usize) -> i64 {
    i64::try_from(position).unwrap_or(i64::MAX)
}
