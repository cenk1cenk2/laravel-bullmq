//! Serves the application's own metrics and those of its jobs from one registry.

use std::time::Instant;

use laravel::axum::http::header::CONTENT_TYPE;
use laravel::http::{Next, Request, Response, middleware};
use laravel::prelude::*;
use laravel_bullmq::{Attempt, Bullmq, Job};
use prometheus_client::encoding::{EncodeLabelSet, prometheus_text};
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::histogram::Histogram;
use prometheus_client::registry::Registry;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Hash, EncodeLabelSet)]
struct RequestLabels {
    method: String,
    route: String,
    code: u16,
}

/// The HTTP metrics of the application.
#[derive(Clone)]
struct HttpMetrics {
    /// Requests by method, route and status code.
    requests: Family<RequestLabels, Counter>,
    /// How long the requests took.
    duration: Family<RequestLabels, Histogram, fn() -> Histogram>,
}

impl HttpMetrics {
    fn new() -> Self {
        Self {
            requests: Family::default(),
            duration: Family::new_with_constructor(|| {
                Histogram::new([
                    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
                ])
            }),
        }
    }

    /// The registry adds `_total` to the name of a counter and a dot to each help text.
    fn register(&self, registry: &mut Registry) {
        registry.register(
            "example_http_requests",
            "HTTP requests",
            self.requests.clone(),
        );
        registry.register(
            "example_http_request_duration_seconds",
            "How long HTTP requests took",
            self.duration.clone(),
        );
    }
}

/// Everything that the application exports, registered once in one place.
struct Metrics {
    http: HttpMetrics,
    registry: Registry,
}

impl Metrics {
    fn new(bullmq: &Bullmq) -> Self {
        let http = HttpMetrics::new();
        let mut registry = Registry::default();
        http.register(&mut registry);
        bullmq.register_metrics(&mut registry);

        Self { http, registry }
    }
}

#[middleware]
async fn measure(metrics: Inject<Metrics>, request: Request, next: Next) -> Response {
    let method = request.method().to_string();
    let route = request
        .current_route()
        .map_or("unknown", |route| route.uri())
        .to_owned();
    let started = Instant::now();
    let response = next.run(request).await;
    let labels = RequestLabels {
        method,
        route,
        code: response.status().as_u16(),
    };
    metrics.http.requests.get_or_create(&labels).inc();
    metrics
        .http
        .duration
        .get_or_create(&labels)
        .observe(started.elapsed().as_secs_f64());

    response
}

async fn scrape(metrics: Inject<Metrics>) -> laravel::Result<Response> {
    let mut text = String::new();
    prometheus_text::encode(&mut text, &metrics.registry)?;

    Ok(Response::new((
        [(CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")],
        text,
    )))
}

#[derive(Serialize, Deserialize)]
struct GreetJob {
    name: String,
}

impl Job for GreetJob {
    const NAME: &'static str = "greet";

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "this job has nothing to await"
    )]
    async fn handle(self, _: &Attempt) -> laravel::Result<()> {
        tracing::info!(name = self.name, "Greeted.");

        Ok(())
    }
}

async fn greet(Params(name): Params<String>) -> laravel::Result<&'static str> {
    GreetJob { name }.dispatch().await?;

    Ok("queued")
}

fn main() -> std::process::ExitCode {
    laravel::Application::configure()
        .with_providers(|providers| {
            providers.add(laravel_bullmq::ServiceProvider::new(|queues, _| {
                queues.job::<GreetJob>();
            }));
        })
        .with_services(|app| {
            app.singleton(async |app| Ok(Metrics::new(&*app.resolve::<Bullmq>().await?)));
        })
        .with_routing(|routing, _| {
            routing.api(|route| {
                route.get("/metrics", scrape);
                route.post("/greet/{name}", greet).middleware(measure);
            });
        })
        .run()
}
