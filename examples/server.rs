use laravel::config::Config;
use laravel::prelude::*;
use laravel_bullmq::{Attempt, Bullmq, BullmqServiceProvider, Job, JobOptions, Queues};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct RenderCard {
    key: String,
}

impl Job for RenderCard {
    const NAME: &'static str = "render-card";

    fn options() -> JobOptions {
        JobOptions::new()
            .queue("cards")
            .tries(5)
            .exponential_backoff(1.seconds())
            .debounce_for(2.seconds())
    }

    fn deduplication_id(&self) -> String {
        self.key.clone()
    }

    async fn handle(self, attempt: &Attempt) -> laravel::Result<()> {
        println!("render {} try {}", self.key, attempt.number());

        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct FollowRun {
    id: String,
}

impl Job for FollowRun {
    const NAME: &'static str = "follow-run";

    async fn handle(self, attempt: &Attempt) -> laravel::Result<()> {
        println!("follow {} try {}", self.id, attempt.number());
        tokio::select! {
            () = attempt.stopping() => attempt.release(0.seconds()),
            () = laravel::task::sleep(1.minutes()) => {}
        }

        Ok(())
    }
}

fn queues(queues: &mut Queues, _: &Config) {
    queues.job::<RenderCard>().job::<FollowRun>();
    queues
        .queue("cards")
        .concurrency(5)
        .rate_limit(10, 1.seconds());
    queues
        .schedule(
            "board",
            RenderCard {
                key: "board".to_owned(),
            },
        )
        .cron("0 0 * * *")
        .timezone("Europe/Vienna");
}

async fn render(Params(key): Params<String>) -> laravel::Result<&'static str> {
    RenderCard { key }.dispatch().await?;

    Ok("queued")
}

async fn follow(Params(id): Params<String>) -> laravel::Result<&'static str> {
    FollowRun { id }.dispatch().await?;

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
            providers.add(BullmqServiceProvider(queues));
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
