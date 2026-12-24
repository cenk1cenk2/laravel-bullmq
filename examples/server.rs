//! Queues jobs over HTTP and runs them in the same process.

use laravel::config::Config;
use laravel::prelude::*;
use laravel_bullmq::chrono_tz::Tz;
use laravel_bullmq::{Attempt, Bullmq, Job, JobOptions, Queues, Repeat};
use serde::{Deserialize, Serialize};

#[derive(strum::IntoStaticStr)]
#[strum(serialize_all = "kebab-case")]
enum Queue {
    Cards,
}

#[derive(Serialize, Deserialize)]
struct RenderCardJob {
    key: String,
}

impl Job for RenderCardJob {
    const NAME: &'static str = "render-card";

    fn options() -> JobOptions {
        JobOptions::new()
            .queue(Queue::Cards)
            .tries(5)
            .exponential_backoff(1.seconds())
            .debounce_for(2.seconds())
    }

    fn deduplication_id(&self) -> String {
        self.key.clone()
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "this job has nothing to await"
    )]
    async fn handle(self, attempt: &Attempt) -> laravel::Result<()> {
        tracing::info!(
            key = self.key,
            attempt = attempt.number(),
            "Rendered the card."
        );

        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct FollowRunJob {
    id: String,
}

impl Job for FollowRunJob {
    const NAME: &'static str = "follow-run";

    async fn handle(self, attempt: &Attempt) -> laravel::Result<()> {
        tracing::info!(id = self.id, attempt = attempt.number(), "Follows the run.");
        tokio::select! {
            () = attempt.stopping() => attempt.release(0.seconds()),
            () = laravel::task::sleep(1.minutes()) => {}
        }

        Ok(())
    }
}

fn queues(queues: &mut Queues, _: &Config) -> laravel::Result<()> {
    queues.job::<RenderCardJob>().job::<FollowRunJob>();
    queues
        .queue(Queue::Cards)
        .concurrency(5)
        .rate_limit(10, 1.seconds());
    queues.schedule(
        "board",
        RenderCardJob {
            key: "board".to_owned(),
        },
        Repeat::cron("0 0 * * *".parse()?, Tz::Europe__Vienna),
    );

    Ok(())
}

async fn render(Params(key): Params<String>) -> laravel::Result<&'static str> {
    RenderCardJob { key }.dispatch().await?;

    Ok("queued")
}

async fn follow(Params(id): Params<String>) -> laravel::Result<&'static str> {
    FollowRunJob { id }.dispatch().await?;

    Ok("queued")
}

async fn ready(bullmq: Inject<Bullmq>) -> laravel::Result<&'static str> {
    if !bullmq.is_ready() {
        return Err(laravel::abort(503));
    }

    Ok("ready")
}

fn main() -> std::process::ExitCode {
    laravel::Application::configure()
        .with_providers(|providers| {
            providers.add(laravel_bullmq::ServiceProvider::new(queues));
        })
        .with_routing(|routing, _| {
            routing.api(|route| {
                route.get("/readyz", ready);
                route.post("/cards/{key}", render);
                route.post("/runs/{id}", follow);
            });
        })
        .run()
}
