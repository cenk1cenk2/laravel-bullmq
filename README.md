# laravel-bullmq

Jobs for [Laravel Rust](https://crates.io/crates/laravel-rust) applications that run on [BullMQ](https://crates.io/crates/bullmq-official). Defining and dispatching a job reads like Laravel. BullMQ does the queueing, so jobs get duplicate handling per dispatch, limits across processes and schedules with a time zone. The workers run inside the server process.

This is its own job API. It isn't a driver for Laravel's queue, so `queue:work`, job middleware, chains, batches and `Queue::fake` don't apply to these jobs.

## Installation

```shell
cargo add laravel-bullmq@2
```

## Define a job

```rust
use laravel::prelude::*;
use laravel_bullmq::{Attempt, Job, JobOptions};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct RenderCard {
    key: String,
}

impl Job for RenderCard {
    const NAME: &'static str = "render-card";

    fn options() -> JobOptions {
        JobOptions::new().queue("cards").tries(5).exponential_backoff(1.seconds()).debounce_for(2.seconds())
    }

    fn deduplication_id(&self) -> String {
        self.key.clone()
    }

    async fn handle(self, _: &Attempt) -> laravel::Result<()> {
        laravel::resolve::<Cards>().await?.render(&self.key).await
    }
}
```

## Register and run it

```rust
use laravel::config::Config;
use laravel_bullmq::{BullmqServiceProvider, Queues};

fn queues(queues: &mut Queues, _: &Config) {
    queues.job::<RenderCard>();
    queues.queue("cards").concurrency(5).rate_limit(10, 1.seconds());
    queues.schedule("midnight", RotateBoard {}).cron("0 0 * * *").timezone("Europe/Vienna");
}

laravel::Application::configure().with_providers(|providers| {
    providers.add(BullmqServiceProvider(queues));
})
```

The server starts the workers and stops them at shutdown. `Bullmq::is_ready` says whether they started, for a readiness probe. It doesn't notice when Redis goes away later. [`examples/server.rs`](examples/server.rs) is a complete application.

`queues.at_start(FirstRun {})` dispatches a job each time a process starts, unless an earlier one still waits or runs. It isn't once per deployment, and a start that got no answer from Redis repeats it, so the job has to be safe to repeat.

A worker looks up `Job::NAME` within its queue. For example, `cards` and `boards` can each have a `render` job. Registering two different job types as `render` on the same queue panics when the workers start. The server reports the error and keeps serving HTTP, but no workers start and the queue readiness check never succeeds.

A queue belongs to one application, because its worker fails the jobs that it doesn't know.

Stop the old processes before you start a version that adds a job or changes a limit or schedule. When both run, the old one can fail the new job or write its old settings back.

Limits and schedules are written at start. When Redis loses its data, restart the application to set them again.

## Dispatch it

```rust
RenderCard { key }.dispatch().await?;
RenderCard { key }.dispatch().delay(10.seconds()).await?;
RenderCard { key }.dispatch().throttle_for(1.minutes()).await?;
```

## Duplicates

Dispatches of one job with the same `deduplication_id` are duplicates. The job's options choose a rule, and a dispatch can choose another.

| Rule | A duplicate while the job is held back | A duplicate during a run |
| --- | --- | --- |
| `debounce_for(delay)` | replaces the held job and starts the delay again | runs after it, only the latest |
| `throttle_for(delay)` | is dropped | runs after it, only the latest |
| `unique()` | is dropped | is dropped |

`debounce_for` only replaces a job that is held back by its delay. A job that is due but waits for a free worker or the rate limit stays, and drops its duplicates.

## Where it differs from Laravel's queue

- `attempt.release(delay)` doesn't use up a try. Only errors and panics do.
- `exponential_backoff` doubles its delay, while Laravel's `backoff` takes a list.
- There is no `failed` hook. Check `attempt.is_last()` in `handle`. BullMQ can also fail a job itself, when its processes keep crashing, and then no code of the job runs.
- `handle` resolves its services with `laravel::resolve`, because there is no attribute macro.
- A job that loses its lock is stopped at its next await, because another process may own it. Every step has to be safe to repeat.
- A long job can wait for `attempt.stopping()` at the points where it can resume, and release itself to the next process.

## Tracing

The `opentelemetry` feature gives every attempt of a job a span, which Laravel exports with the rest of the application's traces. It turns on the feature of the same name in `laravel-rust`, and the `OTEL_*` variables configure the export as there.

```shell
cargo add laravel-bullmq --features opentelemetry
```

- The span has the name of the job, the attributes of a job on Laravel's own queue, and an `outcome` from the table below.
- Every attempt starts a trace of its own. It isn't linked to the trace of its dispatch, because `bullmq-official` doesn't support telemetry yet.

## Metrics

The `metrics` feature counts and times the attempts of all jobs and reports the backlog of all queues, so a job doesn't have to do it itself.

```shell
cargo add laravel-bullmq --features metrics
cargo add prometheus-client@0.26
```

| Metric | Labels | Meaning |
| --- | --- | --- |
| `laravel_bullmq_job_attempts_total` | `queue`, `job_name`, `outcome` | Attempts that ended |
| `laravel_bullmq_job_attempt_duration_seconds` | `queue`, `job_name` | How long they ran, with buckets from 5 milliseconds to 1 hour |
| `laravel_bullmq_queue_jobs` | `queue`, `state` | Unfinished jobs in the queue |
| `laravel_bullmq_oldest_waiting_job_age_seconds` | `queue` | About how long the oldest job that is ready to run has waited, or 0 when none is found |

| Outcome | Meaning |
| --- | --- |
| `completed` | The job is done |
| `released` | The job put itself back without using up a try |
| `retried` | An error or a panic, with tries left |
| `failed` | An error or a panic on the last try |
| `lost` | Stopped, because another process may own the job |

The outcome is what the worker decided. When Redis then refuses the change, the error is in the log and another worker takes the job later. An attempt counts when it ends, so a process that is killed doesn't count the jobs it was running. Every registered job starts at zero.

### Backlog

| State | Meaning |
| --- | --- |
| `waiting` | Ready for a worker, also with a priority or on a paused queue |
| `delayed` | Held back by a delay, a schedule, a release or a retry. A job that is due stays here until a worker looks for its next job |
| `active` | Running |
| `waiting-children` | A parent whose children aren't done |

The server reads all registered queues from Redis when it starts, and again 15 seconds after each read ends, never during a scrape. An empty queue reports zeros. A queue has no values before its first successful read, after a read that fails or takes longer than 10 seconds, and once the process shuts down. A missing value means unknown, not empty.

A slow queue delays the next read of all of them, so a value can be up to 35 seconds old before it is replaced or removed.

The age counts from when a job was due, not from when it was dispatched:

- A delayed or scheduled job counts once its delay is over, even while it is still `delayed`.
- BullMQ doesn't keep when a released or retried job became ready again. While it is `waiting`, it counts from the start of its last attempt, so its age includes that run and the delay after it. While it is `delayed`, it doesn't count.
- Only the first 10 waiting jobs, the first 10 with a priority and the first 10 delayed ones are looked at. In a longer queue, an older job behind them is missed, such as one with a low priority. When the first 10 delayed jobs all ran before, a due job behind them is missed too.

The queue is shared, so every process reports the same backlog. Take the maximum over the processes, because a sum counts each job once per process:

```promql
max by (queue, state) (laravel_bullmq_queue_jobs)
max by (queue) (laravel_bullmq_oldest_waiting_job_age_seconds)
```

Show the states side by side and don't add them up. The processes read at different times, so a job that moved in between can be in two states at once.

When several applications report to one Prometheus, add the label that tells them apart, such as `namespace`, to each `by`. Two applications can have a queue with the same name.

### Registration

The crate opens no port and has no global registry. The application registers the metrics once, next to its own, in a registry of [`prometheus-client`](https://crates.io/crates/prometheus-client). It has to depend on the same 0.x version of that crate as this one:

```rust
let mut registry = Registry::default();
http.register(&mut registry);
bullmq.register_metrics(&mut registry);
```

[`examples/metrics.rs`](examples/metrics.rs) is an application with metrics of its own and an endpoint for Prometheus.

## Settings

| Variable | Meaning | Default |
| --- | --- | --- |
| `REDIS_URL` | Redis or Valkey | required |
| `QUEUE_PREFIX` | Prefix of every key. Applications that share a Redis need their own | required |
| `QUEUE_RETENTION_COMPLETED` | How long completed jobs are kept | `1h` |
| `QUEUE_RETENTION_FAILED` | How long failed jobs are kept | `7d` |
| `QUEUE_DRAIN_TIMEOUT` | How long running jobs get at shutdown. Keep it below Laravel's `SERVER_SHUTDOWN_TIMEOUT`, which is in seconds | `15s` |

Durations need a unit, such as `30s`, `24h` or `7d`. The application doesn't start with a bare number.

## Development

Fetch dependencies with `task install`. Use `task format` to apply Clippy fixes and rustfmt, `task lint` to check both, and `task test` to run nextest. Use a disposable Redis or Valkey at `REDIS_URL`, by default `redis://127.0.0.1:6379`. `cargo nextest run --all-features` also tests tracing and metrics. Run `hk install` to format before commit and lint and test before push.

`task build` builds the library for debugging. `task release` builds an optimized library without publishing it. Use `task update` to update dependencies and `task clean` to remove build output. The shared `task run` needs an application binary. This crate only provides a library and an example server.
