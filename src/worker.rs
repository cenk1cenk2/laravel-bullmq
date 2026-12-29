use std::collections::HashMap;
use std::future::ready;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Duration;

use bullmq::worker::{CancellationToken, WorkerEvent};
use bullmq::{Worker, WorkerOptions};
use futures::FutureExt;
use laravel_core::context::Internals;
use serde_json::Value;
use tokio::sync::watch;
use tokio::time::{Instant, sleep, sleep_until, timeout, timeout_at};

use crate::job::{Backoff, End};
#[cfg(feature = "metrics")]
use crate::metrics;
#[cfg(feature = "opentelemetry")]
use crate::trace;
use crate::{Attempt, Bullmq, Error, QueueOptions, manager, millis, now};

impl Bullmq {
    pub(crate) async fn worker(
        &self,
        name: &'static str,
        limits: &QueueOptions,
        replaced: CancellationToken,
    ) -> Result<Worker, Error> {
        let context = manager::context()?;
        let (stopping, lock) = (self.stopping.clone(), limits.lock);
        let drain = self.deadline.clone();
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
            let mut drain = drain.subscribe();
            let replaced = replaced.clone();
            let run = handlers.get(job.name()).copied();
            // TODO: @cenk1cenk2 drop laravel-rust-core once laravel-rust can open a new context publicly
            let context = context.of_application();
            let attempt = Arc::new(Attempt::new(job.clone(), name, stopping.clone()));
            #[cfg(feature = "metrics")]
            let metrics = metrics.clone();

            async move {
                if is_after_the_end(&job) {
                    return Ok(Value::Null);
                }
                let Some(run) = run else {
                    let job = job.name().to_owned();
                    let error = Error::UnhandledJob { job };
                    return Err(bullmq::Error::ProcessingError(error.to_string()));
                };
                let renewed = tokio::select! {
                    biased;
                    () = expired(&mut drain, Duration::ZERO) => return Err(release(&job, Duration::ZERO, &mut drain).await),
                    () = replaced.cancelled() => return Err(bullmq::Error::Delayed),
                    result = timeout(lock / 3, renew(&job, lock)) => result,
                };
                let Ok(Ok(deadline)) = renewed else {
                    tracing::error!(
                        queue = name,
                        job = job.name(),
                        id = job.id(),
                        "Left the job to the next worker, because its lock isn't confirmed."
                    );
                    return Err(bullmq::Error::Delayed);
                };
                if attempt.is_stopping() {
                    return Err(release(&job, Duration::ZERO, &mut drain).await);
                }
                let work = async {
                    #[cfg(feature = "metrics")]
                    let started = Instant::now();
                    let result = tokio::select! {
                        biased;
                        () = expired(&mut drain, Duration::ZERO) => {
                            attempt.release(Duration::ZERO);
                            Some(Ok(()))
                        }
                        // An old primary of the Sentinels can still renew the lock while the job runs on the new one.
                        () = replaced.cancelled() => None,
                        result = AssertUnwindSafe(context.run_work(run(job.data().clone(), Arc::clone(&attempt)))).catch_unwind() => Some(result.unwrap_or_else(|_| Err(Error::Panicked.into()))),
                        () = lost(&job, lock, deadline) => None,
                    };
                    let end =
                        behind_children(attempt.end(result), &job, &attempt, &mut drain).await;
                    #[cfg(any(feature = "metrics", feature = "opentelemetry"))]
                    let outcome = Outcome::from(&end);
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
                    trace::end(outcome, &end);
                    match end {
                        End::Lost => {
                            tracing::error!(
                                queue = name,
                                job = job.name(),
                                id = job.id(),
                                "Stopped the job, because its lock is lost."
                            );
                            Err(bullmq::Error::Delayed)
                        }
                        End::Complete(result) => Ok(result),
                        End::Wait => Err(bullmq::Error::WaitingChildren),
                        End::Release(wait) => Err(release(&job, wait, &mut drain).await),
                        End::Retry(error) => {
                            let error = format!("{error:#}");
                            tracing::error!(queue = name, job = job.name(), id = job.id(), attempt = attempt.number(), last = false, %error, "The job failed.");
                            Err(bullmq::Error::ProcessingError(error))
                        }
                        End::Fail(error) => {
                            let error = format!("{error:#}");
                            tracing::error!(queue = name, job = job.name(), id = job.id(), attempt = attempt.number(), last = true, %error, "The job failed.");
                            Err(bullmq::Error::Unrecoverable(error))
                        }
                    }
                };
                #[cfg(feature = "opentelemetry")]
                let work = trace::traced(trace::span(name, &job, &attempt), work);

                work.await
            }
        };
        let retention = self.retention(name);
        let options = WorkerOptions {
            connection: self.connection.server().await?.options.clone(),
            prefix: self.config.prefix.clone(),
            concurrency: usize::try_from(limits.concurrency).unwrap_or(usize::MAX),
            lock_duration: millis(lock),
            stalled_interval: millis(lock),
            skip_lock_renewal: true,
            autorun: false,
            max_stalled_count: limits.max_stalls,
            max_started_attempts: limits.max_starts,
            backoff_strategy: Some(Arc::new(|attempt, strategy, _, _| {
                Box::pin(ready(Backoff::listed(strategy, attempt).unwrap_or(0)))
            })),
            remove_on_complete: Some(retention.completed),
            remove_on_fail: Some(retention.failed),
            ..Default::default()
        };

        Ok(Worker::with_options(name, processor, options).await?)
    }
}

/// What the worker decided at the end of an attempt. Redis may still refuse it.
#[cfg(any(feature = "metrics", feature = "opentelemetry"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, strum::IntoStaticStr, strum::VariantArray)]
#[strum(serialize_all = "kebab-case")]
pub(crate) enum Outcome {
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
impl From<&End> for Outcome {
    fn from(end: &End) -> Self {
        match end {
            End::Complete(_) => Self::Completed,
            End::Release(_) | End::Wait => Self::Released,
            End::Retry(_) => Self::Retried,
            End::Fail(_) => Self::Failed,
            End::Lost => Self::Lost,
        }
    }
}

async fn expired(drain: &mut watch::Receiver<Option<Instant>>, grace: Duration) {
    let deadline = drain
        .wait_for(Option::is_some)
        .await
        .ok()
        .and_then(|value| *value);
    if let Some(deadline) = deadline
        && deadline + grace > Instant::now()
    {
        sleep_until(deadline + grace).await;
    }
}

/// Puts the job back without using up a try. The stalled check recovers a job whose move failed.
async fn release(
    job: &bullmq::Job,
    wait: Duration,
    drain: &mut watch::Receiver<Option<Instant>>,
) -> bullmq::Error {
    let result = tokio::select! {
        biased;
        () = expired(drain, Duration::from_millis(250)) => {
            tracing::error!(queue = job.queue_name(), job = job.name(), id = job.id(), "Timed out releasing the job.");
            return bullmq::Error::Delayed;
        }
        result = job.move_to_delayed(millis(now() + wait)) => result,
    };
    if let Err(error) = result {
        tracing::error!(queue = job.queue_name(), job = job.name(), id = job.id(), %error, "Failed to release the job.");
    }

    bullmq::Error::Delayed
}

/// Whether the end date of a schedule comes before the planned time of this run. `BullMQ` still plans a run when the last one is over before the end date.
fn is_after_the_end(job: &bullmq::Job) -> bool {
    let repeat = job.opts().repeat.as_ref();
    let end = repeat.and_then(|repeat| repeat.end_date);
    let planned = job.id().rsplit(':').next().map(str::parse::<u64>);

    matches!((planned, end), (Some(Ok(planned)), Some(end)) if planned > end)
}

/// Moves a job that can't end yet behind its open children, and returns how the run ends then. The stalled check recovers a job whose move failed.
async fn behind_children(
    end: End,
    job: &bullmq::Job,
    attempt: &Attempt,
    drain: &mut watch::Receiver<Option<Instant>>,
) -> End {
    let without_children = match end {
        End::Complete(_) if attempt.has_open_children() => end,
        // The children finished before the job could wait, and it has to see their results.
        End::Wait => End::Release(Duration::ZERO),
        end => return end,
    };
    let moved = tokio::select! {
        biased;
        () = expired(drain, Duration::from_millis(250)) => {
            tracing::error!(queue = job.queue_name(), job = job.name(), id = job.id(), "Timed out moving the job behind its children.");
            return End::Wait;
        }
        moved = job.move_to_waiting_children(None) => moved,
    };

    match moved {
        Ok(false) => without_children,
        Ok(true) => End::Wait,
        // A child already failed this job.
        Err(bullmq::Error::Unrecoverable(error)) => End::Fail(laravel::Error::msg(error)),
        Err(error) => {
            tracing::error!(queue = job.queue_name(), job = job.name(), id = job.id(), %error, "Failed to move the job behind its children.");
            End::Wait
        }
    }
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
                tracing::warn!(queue = job.queue_name(), job = job.name(), id = job.id(), %error, "Failed to renew the lock of the job.");
            }
        }
    }
}

pub(crate) async fn report(queue: &'static str, worker: Arc<Worker>) {
    while let Some(event) = worker.next_event().await {
        match event {
            WorkerEvent::Error(error) => {
                tracing::error!(queue, %error, "The worker reported an error.");
            }
            WorkerEvent::Closed => break,
            WorkerEvent::Completed { .. }
            | WorkerEvent::Failed { .. }
            | WorkerEvent::Drained
            | WorkerEvent::Ready
            | WorkerEvent::Stalled { .. }
            | WorkerEvent::Active { .. }
            | WorkerEvent::Progress { .. }
            | WorkerEvent::Paused
            | WorkerEvent::Resumed => {}
        }
    }
}
