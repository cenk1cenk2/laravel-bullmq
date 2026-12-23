use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{LazyLock, Mutex};
use std::time::Duration;

use laravel::Application;
use laravel::config::Env;
use laravel_bullmq::{Attempt, Bullmq, BullmqServiceProvider, Job, JobOptions, Queues};
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value::Value as Attribute;
use opentelemetry_proto::tonic::trace::v1::Span;
use prost::Message;
use serde::{Deserialize, Serialize};
use tokio::time::{sleep, timeout};
use tracing::Instrument;

/// The spans that Laravel exported to the collector.
static SPANS: LazyLock<Mutex<Vec<Span>>> = LazyLock::new(|| {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut reader = BufReader::new(stream.unwrap());
            let mut headers = String::new();
            while !headers.ends_with("\r\n\r\n") && reader.read_line(&mut headers).unwrap() > 0 {}
            let length = headers
                .lines()
                .find_map(|line| {
                    line.to_ascii_lowercase()
                        .strip_prefix("content-length: ")?
                        .parse()
                        .ok()
                })
                .unwrap_or(0);
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            reader
                .get_mut()
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                .unwrap();
            let export = ExportTraceServiceRequest::decode(body.as_slice()).unwrap();
            SPANS.lock().unwrap().extend(
                export
                    .resource_spans
                    .into_iter()
                    .flat_map(|resource| resource.scope_spans)
                    .flat_map(|scope| scope.spans),
            );
        }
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
            providers.add(BullmqServiceProvider(|queues: &mut Queues, _: &_| {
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
        assert!(attempt.parent_span_id.is_empty());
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
