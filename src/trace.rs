use laravel_core::foundation::telemetry::{QUEUE_TARGET, end_now, fail};
use tracing::field::Empty;
use tracing::{Instrument, Span};

use crate::job::End;
use crate::worker::Outcome;
use crate::{Attempt, Error};

/// The span of an attempt, with the attributes of a job on Laravel's own queue.
pub(crate) fn span(queue: &str, job: &bullmq::Job, attempt: &Attempt) -> Span {
    // TODO: @cenk1cenk2 an attempt starts its own trace, because `bullmq-official` can't store telemetry with a job yet. Continue the trace of its dispatch once upstream supports that, https://github.com/taskforcesh/bullmq/blob/master/rust/FEATURE_PARITY.md
    tracing::info_span!(
        target: QUEUE_TARGET,
        parent: None,
        "job",
        id = job.id(),
        job = job.name(),
        connection = "bullmq",
        queue,
        attempt = attempt.number(),
        outcome = Empty,
        otel.name = job.name(),
        otel.kind = "consumer",
        otel.status_code = Empty,
        sentry.name = job.name(),
        sentry.op = "queue.process",
        messaging.system = "bullmq",
        messaging.operation.name = "process",
        messaging.operation.type = "process",
        messaging.destination.name = queue,
        messaging.message.id = job.id(),
    )
}

/// Runs the attempt in its span. Work that the job left behind may still hold the span, and doesn't make it longer.
pub(crate) async fn traced<T>(span: Span, work: impl Future<Output = T>) -> T {
    let result = work.instrument(span.clone()).await;
    end_now(&span);

    result
}

/// Records on the active span how the attempt ended.
pub(crate) fn end(outcome: Outcome, end: &End) {
    let span = Span::current();
    span.record("outcome", <&str>::from(outcome));
    match end {
        End::Complete(_) | End::Wait | End::Release(_) => {}
        End::Retry(error) | End::Fail(error) => fail(&span, error),
        End::Lost => fail(&span, &laravel::Error::from(Error::LockLost)),
    }
}
