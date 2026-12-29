# laravel-bullmq

Jobs for [Laravel Rust](https://crates.io/crates/laravel-rust) applications that run on [BullMQ](https://crates.io/crates/bullmq-official). Defining and dispatching a job reads like Laravel. BullMQ does the queueing, so jobs get duplicate handling per dispatch, limits across processes and schedules with a time zone. The workers run inside the server process.

This is its own job API. It isn't a driver for Laravel's queue, so `queue:work`, job middleware, Laravel's chains and batches and `Queue::fake` don't apply to these jobs. A job can [wait for child jobs](#parent-and-child-jobs) instead.

## Installation

```shell
cargo add laravel-bullmq@4
```

Version 4 requires `laravel-rust` 0.7.

## Define, register and dispatch a job

```rust
use laravel::config::Config;
use laravel::foundation::ApplicationBuilder;
use laravel::prelude::*;
use laravel_bullmq::chrono_tz::Tz;
use laravel_bullmq::{Attempt, Job, JobOptions, Queues, Repeat, ServiceProvider};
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

    async fn handle(self, attempt: &Attempt) -> laravel::Result<()> {
        tracing::info!(key = self.key, attempt = attempt.number(), "Rendered the card.");

        Ok(())
    }
}

fn queues(queues: &mut Queues, _: &Config) -> laravel::Result<()> {
    queues.job::<RenderCardJob>();
    queues.queue(Queue::Cards).concurrency(5).rate_limit(10, 1.seconds());

    let board = RenderCardJob { key: "board".to_owned() };
    let midnight = Repeat::cron("0 0 * * *".parse()?, Tz::Europe__Vienna);
    queues.schedule("midnight", board, midnight);

    Ok(())
}

async fn render(Params(key): Params<String>) -> laravel::Result<&'static str> {
    RenderCardJob { key }.dispatch().await?;

    Ok("queued")
}

fn application() -> ApplicationBuilder {
    laravel::Application::configure()
        .with_providers(|providers| {
            providers.add(ServiceProvider::new(queues));
        })
        .with_routing(|routing, _| {
            routing.api(|route| {
                route.post("/cards/{key}", render);
            });
        })
}
```

[`examples/server.rs`](https://gitlab.kilic.dev/libraries/laravel-bullmq/-/blob/main/examples/server.rs) is a complete application.

### Names

A queue is named by a string or by the application's own enum, as above with `strum`. The id of a schedule is anything that implements `Display`, so it can be put together at runtime. Name every queue and job explicitly, because Redis keeps the names. `Job::NAME` is a constant, which an enum with strum's `const_into_str` can fill: `const NAME: &'static str = JobName::RenderCard.into_str();`.

A worker looks up `Job::NAME` within its queue. For example, `cards` and `boards` can each have a `render` job.

A queue belongs to one application, because its worker fails the jobs that it doesn't know. All jobs here are ordinary BullMQ jobs, so a program in another language can add some to the queue, with the name and data that the application registered.

### Start and shutdown

The application doesn't start with a mistake in its registration, such as a limit of zero or two jobs of the same name on one queue. The error says what to correct.

The server starts the workers and stops them at shutdown. `Bullmq::is_ready` says whether they started, for a readiness probe. When Redis can't be reached at the start, the server keeps running and tries again. `is_ready` doesn't notice when Redis goes away later.

`Bullmq::stop` signals `attempt.stopping()` and gives running jobs `QUEUE_DRAIN_TIMEOUT` to finish. At the deadline it drops unfinished job futures and releases their jobs without using a try. Allow another 500 milliseconds for shutdown. If Redis doesn't accept the release, the next worker must recover the stalled job after its lock expires. Shutdown can't interrupt synchronous code or stop tasks a job spawned separately.

`queues.at_start(job)` dispatches a job each time a process starts, unless an earlier one still waits or runs. It isn't once per deployment, and a start that got no answer from Redis repeats it, so the job has to be safe to repeat.

Stop the old processes before you start a version that adds a job or changes a limit or schedule. When both run, the old one can fail the new job or write its old settings back.

Limits and schedules are written at start. When Redis loses its data, restart the application to set them again.

### Dispatches and errors

A dispatch can wait, and it can replace the job's rule for duplicates. Its error is a `laravel_bullmq::Error`, as everywhere in this crate. `?` turns it into a `laravel::Error` or an `anyhow::Error`:

```rust
use laravel::prelude::*;
use laravel_bullmq::{Error, Job};

async fn remind(job: impl Job) -> anyhow::Result<()> {
    match job.dispatch().delay(10.minutes()).unique().await {
        Err(error @ Error::Timeout { .. }) => tracing::warn!(%error, "Redis is slow or away, so the reminder may be lost."),
        dispatched => dispatched?,
    }

    Ok(())
}
```

A dispatch fails with `Error::Timeout` when Redis takes longer than `QUEUE_REDIS_TIMEOUT`, so a request that dispatches a job doesn't hang. **The job may still have been stored**, because only the answer is missing. Dispatching it again can run it twice, unless a rule for duplicates drops one. A job with [child jobs](#parent-and-child-jobs) is one dispatch, so then either all of them were stored or none.

### The BullMQ job and queue

`attempt.job()` is the BullMQ job of a run, and `Bullmq::queue` the BullMQ queue of a name. They are the way to what this crate doesn't cover, such as the time of the dispatch in `attempt.job().timestamp()`. `QUEUE_REDIS_TIMEOUT` doesn't limit what they do.

## Testing

Build the application in the test process with the same service provider as the server. Set `REDIS_URL` to a disposable Redis or Valkey and give each test its own `QUEUE_PREFIX`. Jobs run on the real queue.

Without a server, call `app.tick("bullmq")` to start the workers. Wait for the job's effect before calling `Bullmq::stop`, because it waits only for jobs already running.

```rust
use laravel::foundation::ApplicationBuilder;
use laravel_bullmq::Bullmq;

async fn test_workers(application: ApplicationBuilder) -> laravel::Result<()> {
    let app = application.create();
    app.tick("bullmq").await?;
    assert!(app.resolve::<Bullmq>().await.is_ready());

    app.resolve::<Bullmq>().await.stop().await;
    assert!(!app.resolve::<Bullmq>().await.is_ready());

    Ok(())
}
```

## Duplicates

Dispatches of one job with the same `deduplication_id` are duplicates. The job's options choose a rule, and a dispatch can choose another.

| Rule | A duplicate while the job is held back | A duplicate during a run |
| --- | --- | --- |
| `debounce_for(delay)` | replaces the held job and starts the delay again | runs after it, only the latest |
| `throttle_for(delay)` | is dropped | runs after it, only the latest |
| `unique()` | is dropped | is dropped |

`debounce_for` only replaces a job that is held back by its delay. A job that is due but waits for a free worker or the rate limit stays, and drops its duplicates.

With a delay of zero, both `debounce_for` and `throttle_for` run one job at a time, and then once more with the latest duplicate. They still differ for a job that waits for its next run after an error or a release: `debounce_for` replaces it, and `throttle_for` keeps it and drops the duplicate.

## Parent and child jobs

A job can wait for other jobs. `after` adds a child that has to succeed, and `after_any` one that may fail. Call them once per child, and give a child its own children to run them first. The children of one job don't wait for each other, and each goes to the queue of its options.

```rust
use laravel_bullmq::{Attempt, Job, JobOptions};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct DeliverJob {
    url: String,
}

impl Job for DeliverJob {
    const NAME: &'static str = "deliver";

    fn options() -> JobOptions {
        JobOptions::new().tries(5)
    }

    async fn handle(self, _: &Attempt) -> laravel::Result<()> {
        tracing::info!(url = self.url, "Delivered.");

        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct SummaryJob {}

impl Job for SummaryJob {
    const NAME: &'static str = "summary";

    async fn handle(self, attempt: &Attempt) -> laravel::Result<()> {
        let failed = attempt.job().get_ignored_children_failures().await?;
        tracing::info!(failed = failed.len(), "Finished the deliveries.");

        Ok(())
    }
}

async fn deliver(urls: Vec<String>) -> laravel::Result<()> {
    urls.into_iter()
        .fold(SummaryJob {}.dispatch(), |summary, url| {
            summary.after_any(DeliverJob { url }.dispatch())
        })
        .await?;

    Ok(())
}
```

The job and its children are a flow, which behaves like this:

- It's stored in one step. A job that isn't registered, has no try or can't be stored as JSON refuses the whole flow, so nothing is stored.
- Each job keeps its own queue, tries, backoff and the retention of the settings.
- It compares no duplicates, so every job in it runs. `debounce_for`, `throttle_for` and `unique` don't apply, also when they're set on the dispatch.
- Only `delay` holds a job back. For a job with children it counts from the end of the last one.
- When a child of `after` fails for good, BullMQ fails its parent without running it, and so on up to the top. The other children still run. Such a parent has no log line, attempt metric or span from this crate.
- A job reads what its `after_any` children failed with from `attempt.job().get_ignored_children_failures()`, a map from the child's key to the error. The ids are random, so put into the error what the parent needs to know about the child.

## Where it differs from Laravel's queue

- `attempt.release(delay)` doesn't use up a try. Only errors and panics do.
- `exponential_backoff` doubles its delay, while Laravel's `backoff` takes a list.
- A job whose stored data doesn't fit its type fails that try and is retried, because during an update the next try can run in a process that knows the new fields.
- There is no `failed` hook. Check `attempt.is_last()` in `handle`. BullMQ can also fail a job itself, when its processes keep crashing, and then no code of the job runs.
- `handle` resolves its services with `laravel::resolve`, because there is no attribute macro.
- A job that loses its lock is stopped at its next await, because another process may own it. Every step has to be safe to repeat.
- A long job can wait for `attempt.stopping()`, or ask `attempt.is_stopping()`, at the points where it can resume, and release itself to the next process.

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
| `released` | The job put itself back or reached the drain deadline, without using up a try |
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

The server reads all registered queues from Redis when it starts, and again `QUEUE_BACKLOG_INTERVAL` after each read ends, never during a scrape. An empty queue reports zeros. A queue has no values before its first successful read, after a read that fails or takes longer than `QUEUE_REDIS_TIMEOUT`, and once the process shuts down. A missing value means unknown, not empty.

A slow queue delays the next read of all of them, so a value can be as old as `QUEUE_BACKLOG_INTERVAL` and twice `QUEUE_REDIS_TIMEOUT` before it is replaced or removed. That is 35 seconds with the defaults.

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

The crate opens no port and has no global registry. The application registers the metrics once, next to its own, in a registry of [`prometheus-client`](https://crates.io/crates/prometheus-client). `laravel_bullmq::prometheus_client` is the version that this crate uses:

```rust
use laravel_bullmq::Bullmq;
use laravel_bullmq::prometheus_client::registry::Registry;

fn registry(bullmq: &Bullmq) -> Registry {
    let mut registry = Registry::default();
    bullmq.register_metrics(&mut registry);

    registry
}
```

[`examples/metrics.rs`](https://gitlab.kilic.dev/libraries/laravel-bullmq/-/blob/main/examples/metrics.rs) is an application with metrics of its own and an endpoint for Prometheus.

## Settings

| Variable | Meaning | Default |
| --- | --- | --- |
| `REDIS_URL` | Redis or Valkey | required |
| `QUEUE_PREFIX` | Prefix of every key. Applications that share a Redis need their own | required |
| `QUEUE_RETENTION_COMPLETED` | How long completed jobs are kept | `1h` |
| `QUEUE_RETENTION_FAILED` | How long failed jobs are kept | `7d` |
| `QUEUE_DRAIN_TIMEOUT` | How long running jobs get at shutdown. Keep it below Laravel's `SERVER_SHUTDOWN_TIMEOUT`, which is in seconds | `15s` |
| `QUEUE_REDIS_TIMEOUT` | How long Redis may take for one dispatch, and for one queue or schedule at the start, in a check of the schedules and in a read of the backlog | `10s` |
| `QUEUE_SCHEDULE_INTERVAL` | How long the server waits before it tries a failed start again, or looks for schedules that lost their next run | `15s` |
| `QUEUE_BACKLOG_INTERVAL` | How long the server waits between two reads of the backlog | `15s` |

Durations need a unit, such as `30s`, `24h` or `7d`. The application doesn't start with a bare number, or with a zero in one of the last three.

## Upgrading from version 2

Queues, stored jobs, schedules, metrics and environment variables stay the same, and jobs that already wait in Redis still run. The Rust API changed:

| Version 2 | Version 3 |
| --- | --- |
| `BullmqConfig`, `BullmqServiceProvider`, `Queue` | `laravel_bullmq::Config`, `laravel_bullmq::ServiceProvider`, `QueueOptions`. Write the first two with the crate in front, because Laravel has a `Config` and a `ServiceProvider` too |
| `BullmqServiceProvider(queues)` | `laravel_bullmq::ServiceProvider::new(queues)` |
| `config.completed`, `config.failed`, `config.drain` | `config.retention_completed`, `config.retention_failed`, `config.drain_timeout` |
| `.queue(Queue::Cards.into())` | `.queue(Queue::Cards)` |
| `.schedule(id, job).every(1.hours())` | `.schedule(id, job, Repeat::every(1.hours()))` |
| `.schedule(id, job).cron("0 0 * * *").timezone("Europe/Vienna")` | `.schedule(id, job, Repeat::cron("0 0 * * *".parse()?, Tz::Europe__Vienna))`, with `Tz::UTC` where no time zone was set |
| `.global_concurrency(u64)`, `.concurrency(usize)`, `.rate_limit(u64, per)` | all three take a `u32` |
| `attempt.stopping().now_or_never().is_some()` | `attempt.is_stopping()` |
| `Bullmq::queue` with any `&str` | with a `&'static str` or an enum |
| `job.dispatch().await` as the last line of `handle` | `Ok(job.dispatch().await?)` |

- The function that registers the jobs can return a `laravel::Result<()>`, so that `?` works in it. It can also stay without a result.
- `dispatch` and `Bullmq::queue` return a `laravel_bullmq::Error` in place of a `laravel::Error`. Match on its variants where you compared its text, because several texts changed. A job that passes such an error on stores the new text as its failure.
- A dispatch gives up after `QUEUE_REDIS_TIMEOUT`. Before, it waited for good when Redis didn't answer.
- A mistake in the registration stops the application when it starts. Before, the server ran without workers, or the registration panicked. `tries(0)` is such a mistake too, and no longer one try.

## Development

Fetch dependencies with `task install`. Use `task format` to apply Clippy fixes and rustfmt, `task lint` to check both, and `task test` to run nextest. Use a disposable Redis or Valkey at `REDIS_URL`, by default `redis://127.0.0.1:6379`. `cargo nextest run --all-features` also tests tracing and metrics, and `cargo test --doc --all-features` the examples in this file. Run `hk install` to format before commit and lint and test before push.

`task build` builds the library for debugging. `task release` builds an optimized library without publishing it. Use `task update` to update dependencies and `task clean` to remove build output. The shared `task run` needs an application binary. This crate only provides a library and an example server.
