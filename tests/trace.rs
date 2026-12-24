//! What the `opentelemetry` feature exports.

use std::sync::{LazyLock, Mutex};
use std::time::Duration;

use laravel::Application;
use laravel::axum::body::Bytes;
use laravel::axum::{self, Router};
use laravel::config::Env;
use laravel_bullmq::{Attempt, Bullmq, Job, JobOptions};
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value::Value as Attribute;
use opentelemetry_proto::tonic::trace::v1::Span;
use prost::Message;
use serde::{Deserialize, Serialize};
use tokio::time::{sleep, timeout};
use tracing::Instrument;

/// The spans that Laravel exported to the collector.
static SPANS: LazyLock<Mutex<Vec<Span>>> = LazyLock::new(|| {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    // The collector outlives the runtime of the test.
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let collect = async |body: Bytes| {
                let export = ExportTraceServiceRequest::decode(body).unwrap();
                SPANS.lock().unwrap().extend(
                    export
                        .resource_spans
                        .into_iter()
                        .flat_map(|resource| resource.scope_spans)
                        .flat_map(|scope| scope.spans),
                );
            };
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            let router = Router::new().fallback(collect);
            axum::serve(listener, router).await.unwrap();
        });
    });
    // The exporter's client can't be built inside a Tokio runtime.
    std::thread::spawn(move || {
        let app = Application::configure()
            .replace_env(Env::from_iter([(
                "OTEL_EXPORTER_OTLP_ENDPOINT",
                url.as_str(),
            )]))
            .create();
        std::mem::forget(app.init_logging().unwrap());
    })
    .join()
    .unwrap();

    Mutex::default()
});

/// Waits until the collector has this many spans that match, oldest first.
async fn exported(count: usize, matches: impl Fn(&Span) -> bool) -> Vec<Span> {
    timeout(Duration::from_secs(20), async {
        loop {
            let mut spans: Vec<_> = SPANS
                .lock()
                .unwrap()
                .iter()
                .filter(|span| matches(span))
                .cloned()
                .collect();
            if spans.len() >= count {
                spans.sort_by_key(|span| span.start_time_unix_nano);
                return spans;
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the spans are exported")
}

fn attribute(span: &Span, key: &str) -> Option<String> {
    let attribute = span.attributes.iter().find(|held| held.key == key)?;

    Some(match attribute.value.as_ref()?.value.as_ref()? {
        Attribute::StringValue(text) => text.clone(),
        Attribute::IntValue(number) => number.to_string(),
        other => format!("{other:?}"),
    })
}

#[derive(Serialize, Deserialize)]
struct Flaky {}

impl Job for Flaky {
    const NAME: &'static str = "flaky";
    fn options() -> JobOptions {
        JobOptions::new().queue("retries").tries(2)
    }
    #[expect(
        clippy::unused_async_trait_impl,
        reason = "this job has nothing to await"
    )]
    async fn handle(self, attempt: &Attempt) -> laravel::Result<()> {
        tracing::info_span!(target: "app", "work", otel.name = "inside the job").in_scope(|| {});
        if !attempt.is_last() {
            serde_json::from_str::<u32>("\"secret\"")?;
        }
        Ok(())
    }
}

#[tokio::test]
async fn every_attempt_is_a_span_in_a_trace_of_its_own() {
    LazyLock::force(&SPANS);
    let url = std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_owned());
    let app = Application::configure()
        .replace_env(Env::from_iter([
            ("REDIS_URL", url),
            ("QUEUE_PREFIX", format!("trace-{}", std::process::id())),
        ]))
        .with_providers(|providers| {
            providers.add(laravel_bullmq::ServiceProvider::new(|queues, _| {
                queues.job::<Flaky>();
            }));
        })
        .create();
    app.scope(async || {
        let bullmq = laravel::resolve::<Bullmq>().await.unwrap();
        bullmq.start().await.unwrap();
        Flaky {}.dispatch().await.unwrap();
    })
    .instrument(tracing::info_span!(target: "app", parent: None, "request"))
    .await;

    let request = exported(1, |span| span.name == "request").await.remove(0);
    let attempts = exported(2, |span| span.name == "flaky").await;
    assert_ne!(attempts[0].trace_id, attempts[1].trace_id);
    for (number, attempt) in attempts.iter().enumerate() {
        assert_ne!(attempt.trace_id, request.trace_id);
        assert_eq!(attempt.parent_span_id, [] as [u8; 0]);
        assert_eq!(attempt.kind, 5, "a consumer");
        for (key, value) in [
            ("job", "flaky"),
            ("queue", "retries"),
            ("connection", "bullmq"),
            ("messaging.system", "bullmq"),
            ("messaging.operation.name", "process"),
            ("messaging.destination.name", "retries"),
            ("id", "1"),
            ("messaging.message.id", "1"),
            ("attempt", &(number + 1).to_string()),
            ("outcome", ["retried", "completed"][number]),
        ] {
            assert_eq!(attribute(attempt, key).as_deref(), Some(value), "{key}");
        }
    }
    let status = attempts[0].status.as_ref().unwrap();
    assert_eq!((status.code, status.message.as_str()), (2, "JSON error"));
    assert_eq!(
        attempts[1].status.as_ref().map_or(0, |status| status.code),
        0
    );
    let work = exported(2, |span| span.name == "inside the job").await;
    assert_eq!(work[0].parent_span_id, attempts[0].span_id);
    assert_eq!(work[1].parent_span_id, attempts[1].span_id);
}
