use std::sync::atomic::AtomicU64;
use std::time::Duration;

use bullmq::types::JobCounts;
use prometheus_client::encoding::{EncodeLabelSet, EncodeLabelValue, LabelValueEncoder};
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::metrics::histogram::Histogram;
use prometheus_client::registry::Registry;
use strum::VariantArray;

use crate::worker::Outcome;
use crate::{Error, Queues, millis, now};

#[derive(Clone, Debug, PartialEq, Eq, Hash, EncodeLabelSet)]
pub(crate) struct JobLabels {
    pub(crate) queue: &'static str,
    pub(crate) job_name: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, EncodeLabelSet)]
pub(crate) struct AttemptLabels {
    pub(crate) queue: &'static str,
    pub(crate) job_name: String,
    pub(crate) outcome: Outcome,
}

impl EncodeLabelValue for Outcome {
    fn encode(&self, encoder: &mut LabelValueEncoder) -> std::fmt::Result {
        <&str>::from(self).encode(encoder)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, EncodeLabelSet)]
pub(crate) struct QueueLabels {
    queue: &'static str,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, EncodeLabelSet)]
pub(crate) struct StateLabels {
    queue: &'static str,
    state: State,
}

/// Where a job is before it finishes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, strum::IntoStaticStr, strum::VariantArray)]
#[strum(serialize_all = "kebab-case")]
enum State {
    /// Ready for a worker, also with a priority or on a paused queue.
    Waiting,
    /// Held back by a delay. A job that is due stays here until a worker looks for its next job.
    Delayed,
    Active,
    /// A parent whose children aren't done.
    WaitingChildren,
}

impl State {
    fn count(self, counts: &JobCounts) -> u64 {
        match self {
            Self::Waiting => counts.waiting + counts.prioritized + counts.paused,
            Self::Delayed => counts.delayed,
            Self::Active => counts.active,
            Self::WaitingChildren => counts.waiting_children,
        }
    }
}

impl EncodeLabelValue for State {
    fn encode(&self, encoder: &mut LabelValueEncoder) -> std::fmt::Result {
        <&str>::from(self).encode(encoder)
    }
}

/// The metrics of all queues and their jobs.
#[derive(Clone)]
pub(crate) struct Metrics {
    /// Unfinished jobs of each queue, by state.
    jobs: Family<StateLabels, Gauge<u64, AtomicU64>>,
    /// About how long the oldest job that is ready to run has waited, or zero when none is found.
    oldest: Family<QueueLabels, Gauge<f64, AtomicU64>>,
    /// Attempts that ended, by outcome.
    pub(crate) attempts: Family<AttemptLabels, Counter>,
    /// How long the attempts ran.
    pub(crate) duration: Family<JobLabels, Histogram, fn() -> Histogram>,
}

impl Metrics {
    /// The states that hold jobs which are ready to run. `waiting` also reads the list where BullMQ before version 6 put the jobs of a paused queue, and the `wait` of `JobState` doesn't.
    const READY: [&str; 2] = ["waiting", "prioritized"];
    /// The last of the jobs in each list that the age looks at.
    const LAST_CANDIDATE: i64 = 9;

    /// Every registered job starts at zero, so a rate sees the first attempt.
    pub(crate) fn new(queues: &Queues) -> Self {
        let metrics = Self {
            jobs: Family::default(),
            oldest: Family::default(),
            attempts: Family::default(),
            duration: Family::new_with_constructor(|| {
                Histogram::new([
                    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
                    300.0, 900.0, 1800.0, 3600.0,
                ])
            }),
        };
        for (queue, job) in queues.jobs.keys() {
            drop(metrics.duration.get_or_create(&JobLabels {
                queue,
                job_name: (*job).to_owned(),
            }));
            for &outcome in Outcome::VARIANTS {
                drop(metrics.attempts.get_or_create(&AttemptLabels {
                    queue,
                    job_name: (*job).to_owned(),
                    outcome,
                }));
            }
        }

        metrics
    }

    /// Reads the backlog of a queue from Redis.
    pub(crate) async fn measure(
        &self,
        name: &'static str,
        queue: &bullmq::Queue,
    ) -> Result<(), Error> {
        // The next job isn't always the oldest: a stalled job returns to the front, a higher priority goes first, and a delayed job that ran before doesn't tell when it is due.
        let (counts, ready, delayed) = tokio::try_join!(
            queue.get_job_counts(),
            queue.get_jobs(&Self::READY, 0, Self::LAST_CANDIDATE, true),
            queue.get_delayed(0, Self::LAST_CANDIDATE),
        )?;
        // BullMQ doesn't keep when it put a job back, so one that ran before counts from its last start.
        let ready = ready
            .iter()
            .map(|job| job.processed_on().unwrap_or_else(|| due(job)));
        let overdue = delayed
            .iter()
            .filter(|job| job.processed_on().is_none())
            .map(due);
        let age = ready
            .chain(overdue)
            .min()
            .map_or(0, |since| millis(now()).saturating_sub(since));

        for &state in State::VARIANTS {
            self.jobs
                .get_or_create(&StateLabels { queue: name, state })
                .set(state.count(&counts));
        }
        self.oldest
            .get_or_create(&QueueLabels { queue: name })
            .set(Duration::from_millis(age).as_secs_f64());

        Ok(())
    }

    pub(crate) fn forget(&self, queue: &'static str) {
        for &state in State::VARIANTS {
            self.jobs.remove(&StateLabels { queue, state });
        }
        self.oldest.remove(&QueueLabels { queue });
    }

    pub(crate) fn forget_all(&self) {
        self.jobs.clear();
        self.oldest.clear();
    }

    pub(crate) fn register(&self, registry: &mut Registry) {
        registry.register(
            "laravel_bullmq_queue_jobs",
            "Unfinished jobs in the queue, by state",
            self.jobs.clone(),
        );
        registry.register(
            "laravel_bullmq_oldest_waiting_job_age_seconds",
            "Approximately how long the oldest job that is ready to run has waited",
            self.oldest.clone(),
        );
        registry.register(
            "laravel_bullmq_job_attempts",
            "Job attempts that ended, by outcome",
            self.attempts.clone(),
        );
        registry.register(
            "laravel_bullmq_job_attempt_duration_seconds",
            "How long job attempts ran",
            self.duration.clone(),
        );
    }
}

/// When a job that never ran became ready, or will.
fn due(job: &bullmq::Job) -> u64 {
    job.timestamp()
        .saturating_add(job.opts().delay.unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use bullmq::worker::CancellationToken;
    use bullmq::{FlowJob, FlowProducer};
    use laravel::Application;
    use laravel::config::Env;
    use laravel::time::ToSpan;
    use prometheus_client::encoding::prometheus_text;
    use redis::AsyncCommands;
    use serde::{Deserialize, Serialize};
    use serde_json::json;
    use tokio::io::copy_bidirectional;
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::watch;
    use tokio::time::{Instant, sleep, timeout};
    use url::Url;

    use super::*;
    use crate::{Attempt, Bullmq, Job, JobOptions, QueueOptions, Repeat};

    fn redis() -> String {
        std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_owned())
    }

    fn application(
        url: &str,
        prefix: &str,
        configure: impl Fn(&mut Queues) + Clone + Send + Sync + 'static,
    ) -> Application {
        Application::configure()
            .replace_env(Env::from_iter([
                ("REDIS_URL", url),
                ("QUEUE_PREFIX", prefix),
            ]))
            .with_providers(move |providers| {
                providers.add(crate::ServiceProvider::new(move |queues, _| {
                    configure(queues);
                }));
            })
            .create()
    }

    /// The waiting, delayed, active and parent jobs, and the age. A missing series is `None`.
    fn backlog(bullmq: &Bullmq, queue: &'static str) -> ([Option<u64>; 4], Option<f64>) {
        let metrics = &bullmq.metrics;
        let states = [
            State::Waiting,
            State::Delayed,
            State::Active,
            State::WaitingChildren,
        ];
        let jobs = states.map(|state| {
            let jobs = metrics.jobs.get(&StateLabels { queue, state });
            jobs.map(|jobs| jobs.get())
        });
        let oldest = metrics.oldest.get(&QueueLabels { queue });

        (jobs, oldest.map(|oldest| oldest.get()))
    }

    #[tokio::test]
    async fn the_backlog_counts_from_when_each_job_became_ready() {
        let prefix = format!("backlog-{}", std::process::id());
        let app = application(&redis(), &prefix, |queues| {
            for queue in [
                "empty",
                "waiting",
                "prioritized",
                "delayed",
                "overdue",
                "requeued",
                "active",
                "parent",
                "child",
                "paused",
            ] {
                queues.queue(queue);
            }
            queues.schedule(
                "planned",
                Fate::Completes,
                Repeat::every(500.milliseconds()),
            );
        });
        let bullmq = app.resolve::<Bullmq>().await;
        let queue = async |name| bullmq.queue(name).await.unwrap();
        let add = async |name, delay| {
            let queue = queue(name).await;
            queue.add("job", json!({})).delay(delay).await.unwrap();
        };

        let started = Instant::now();
        add("waiting", Duration::ZERO).await;
        let prioritized = queue("prioritized").await;
        prioritized.add("job", json!({})).priority(2).await.unwrap();
        add("delayed", Duration::from_hours(1)).await;
        add("overdue", Duration::from_millis(500)).await;
        add("requeued", Duration::ZERO).await;
        add("requeued", Duration::ZERO).await;
        add("active", Duration::ZERO).await;
        add("paused", Duration::ZERO).await;
        // BullMQ before version 6 moved the jobs of a paused queue to a list of their own.
        let paused = queue("paused").await;
        paused.pause().await.unwrap();
        let client = redis::Client::open(redis()).unwrap();
        let mut redis = client.get_multiplexed_async_connection().await.unwrap();
        let (from, to) = (paused.keys().wait(), paused.keys().paused());
        let () = redis.rename(from, to).await.unwrap();
        let connection = queue("parent").await.connection().clone();
        let flows = FlowProducer::with_connection(connection, Some(prefix.clone())).unwrap();
        let child = FlowJob::new("job", "child", json!({})).unwrap();
        let parent = FlowJob::new("job", "parent", json!({})).unwrap();
        flows.add(parent.add_child(child)).await.unwrap();
        let schedule = &bullmq.queues.schedules[0];
        schedule.ensure(&bullmq).await.unwrap();
        sleep(Duration::from_millis(1500)).await;
        for _ in 0..10 {
            add("waiting", Duration::ZERO).await;
        }
        prioritized.add("job", json!({})).priority(1).await.unwrap();
        let take = async |name| {
            let (options, replaced) = (QueueOptions::default(), CancellationToken::new());
            let worker = app.scope(async || bullmq.worker(name, &options, replaced).await);
            let worker = worker.await.unwrap();
            worker.get_next_job("token").await.unwrap().unwrap()
        };
        take("active").await;
        take("requeued").await.move_to_wait(None).await.unwrap();
        app.tick("bullmq-metrics").await.unwrap();

        let limit = started.elapsed().as_secs_f64();
        for (name, jobs, ages) in [
            ("empty", [0, 0, 0, 0], 0.0..=0.0),
            ("waiting", [11, 0, 0, 0], 1.5..=limit),
            ("prioritized", [2, 0, 0, 0], 1.5..=limit),
            ("delayed", [0, 1, 0, 0], 0.0..=0.0),
            ("overdue", [0, 1, 0, 0], 0.9..=limit - 0.5),
            ("fates", [0, 1, 0, 0], 0.9..=limit - 0.5),
            ("requeued", [2, 0, 0, 0], 1.5..=limit),
            ("active", [0, 0, 1, 0], 0.0..=0.0),
            ("parent", [0, 0, 0, 1], 0.0..=0.0),
            ("child", [1, 0, 0, 0], 1.5..=limit),
            ("paused", [1, 0, 0, 0], 1.5..=limit),
        ] {
            let (counted, age) = backlog(&bullmq, name);
            assert_eq!(counted, jobs.map(Some), "{name}");
            let age = age.unwrap();
            assert!(ages.contains(&age), "{name}: {age} isn't in {ages:?}");
        }
        let mut registry = Registry::default();
        bullmq.register_metrics(&mut registry);
        let mut text = String::new();
        prometheus_text::encode(&mut text, &registry).unwrap();
        for sample in [
            "laravel_bullmq_queue_jobs{queue=\"waiting\",state=\"waiting\"} 11",
            "laravel_bullmq_queue_jobs{queue=\"empty\",state=\"waiting-children\"} 0",
            "laravel_bullmq_oldest_waiting_job_age_seconds{queue=\"empty\"} 0.0",
        ] {
            assert!(text.lines().any(|line| line == sample), "{sample}\n{text}");
        }
    }

    #[tokio::test]
    async fn a_released_job_counts_from_its_last_start_once_it_waits() {
        let prefix = format!("released-{}", std::process::id());
        let app = application(&redis(), &prefix, |queues| {
            queues.job::<Fate>();
        });
        let bullmq = app.resolve::<Bullmq>().await;
        let queue = bullmq.queue("fates").await.unwrap();
        app.scope(async || Fate::Releases.dispatch().await.unwrap())
            .await;
        sleep(Duration::from_secs(1)).await;

        let started = Instant::now();
        let worker = application(&redis(), &prefix, |queues| {
            queues.job::<Fate>();
        });
        let workers = worker.resolve::<Bullmq>().await;
        worker.scope(async || workers.start().await.unwrap()).await;
        timeout(Duration::from_secs(12), async {
            while queue.get_delayed_count().await.unwrap() == 0 {
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        workers.stop().await;
        app.tick("bullmq-metrics").await.unwrap();
        let released = ([0, 1, 0, 0].map(Some), Some(0.0));
        assert_eq!(backlog(&bullmq, "fates"), released);

        queue.promote_jobs(1).await.unwrap();
        sleep(Duration::from_millis(100)).await;
        app.tick("bullmq-metrics").await.unwrap();
        let (jobs, age) = backlog(&bullmq, "fates");
        assert_eq!(jobs, [1, 0, 0, 0].map(Some));
        let (age, limit) = (age.unwrap(), started.elapsed().as_secs_f64());
        assert!((0.1..=limit).contains(&age), "{age} isn't below {limit}");
    }

    #[tokio::test]
    async fn values_disappear_while_redis_hangs_and_after_the_shutdown() {
        /// Passes connections on to Redis. While it hangs, they stay open without an answer.
        async fn hanging_redis(hangs: watch::Receiver<bool>) -> String {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut url = Url::parse(&redis()).unwrap();
            let address = (
                url.host_str().unwrap().to_owned(),
                url.port().unwrap_or(6379),
            );
            url.set_host(Some("127.0.0.1")).unwrap();
            url.set_port(Some(listener.local_addr().unwrap().port()))
                .unwrap();
            tokio::spawn(async move {
                while let Ok((mut client, _)) = listener.accept().await {
                    let (mut hangs, address) = (hangs.clone(), address.clone());
                    tokio::spawn(async move {
                        let mut server = TcpStream::connect(address).await.unwrap();
                        tokio::select! {
                            biased;
                            _ = hangs.wait_for(|hangs| *hangs) => {}
                            _ = copy_bidirectional(&mut client, &mut server) => return,
                        }
                        let _ = hangs.wait_for(|hangs| !*hangs).await;
                    });
                }
            });

            url.into()
        }

        let prefix = format!("hang-metrics-{}", std::process::id());
        let (hang, hangs) = watch::channel(true);
        let app = application(&hanging_redis(hangs).await, &prefix, |queues| {
            queues.queue("cards");
        });
        let bullmq = app.resolve::<Bullmq>().await;
        let (empty, unknown) = (([Some(0); 4], Some(0.0)), ([None; 4], None));
        let limit = Duration::from_secs(12);
        let measured = async || {
            timeout(limit, async {
                while app.tick("bullmq-metrics").await.is_err() {}
            })
            .await
            .unwrap();
        };
        let fails = async || {
            let measured = timeout(limit, app.tick("bullmq-metrics")).await;
            assert!(measured.unwrap().is_err());
        };

        fails().await;
        assert_eq!(backlog(&bullmq, "cards"), unknown);
        hang.send_replace(false);
        measured().await;
        assert_eq!(backlog(&bullmq, "cards"), empty);

        hang.send_replace(true);
        fails().await;
        assert_eq!(backlog(&bullmq, "cards"), unknown);
        hang.send_replace(false);
        measured().await;
        assert_eq!(backlog(&bullmq, "cards"), empty);

        bullmq.stop().await;
        assert_eq!(backlog(&bullmq, "cards"), unknown);
        app.tick("bullmq-metrics").await.unwrap();
        assert_eq!(backlog(&bullmq, "cards"), unknown);
    }

    /// Ends its attempts in every way there is.
    #[derive(Serialize, Deserialize)]
    enum Fate {
        Completes,
        Fails,
        Panics,
        Releases,
        Hangs,
        WaitsForChild,
    }

    impl Job for Fate {
        const NAME: &'static str = "fate";
        fn options() -> JobOptions {
            JobOptions::new().queue("fates").tries(2)
        }
        async fn handle(self, attempt: &Attempt) -> laravel::Result<()> {
            match self {
                Self::Fails => return Err(laravel::Error::msg("it fails")),
                Self::Panics => panic!("it panics"),
                Self::Releases => attempt.release(1.hours()),
                Self::WaitsForChild if attempt.job().attempts_started() == 1 => {
                    attempt.after(Self::Completes.dispatch()).await?;
                    attempt.complete_with("too early")?;
                }
                Self::WaitsForChild => {}
                Self::Hangs => sleep(Duration::from_secs(60)).await,
                Self::Completes => sleep(Duration::from_millis(60)).await,
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn attempts_are_counted_by_outcome_and_timed() {
        let url = redis();
        let prefix = format!("metrics-{}", std::process::id());
        let app = application(&url, &prefix, |queues| {
            queues.job::<Fate>();
            queues.queue("fates").concurrency(5).lock_for(1.seconds());
        });
        let bullmq = app
            .scope(async || laravel::resolve::<Bullmq>().await.unwrap())
            .await;
        let attempts = || {
            [
                Outcome::Completed,
                Outcome::Released,
                Outcome::Retried,
                Outcome::Failed,
                Outcome::Lost,
            ]
            .map(|outcome| {
                let labels = AttemptLabels {
                    queue: "fates",
                    job_name: "fate".to_owned(),
                    outcome,
                };
                bullmq.metrics.attempts.get(&labels).unwrap().get()
            })
        };
        let duration = || {
            let labels = JobLabels {
                queue: "fates",
                job_name: "fate".to_owned(),
            };
            let histogram = bullmq.metrics.duration.get(&labels).unwrap();

            (histogram.count(), histogram.sum())
        };
        let reach = async |expected: [u64; 5]| {
            let reached = timeout(Duration::from_secs(20), async {
                while attempts() != expected {
                    sleep(Duration::from_millis(20)).await;
                }
            });
            assert!(reached.await.is_ok(), "{:?}", attempts());
        };
        assert_eq!((attempts(), duration()), ([0; 5], (0, 0.0)));

        app.scope(async || {
            bullmq.start().await.unwrap();
            for fate in [
                Fate::Completes,
                Fate::Fails,
                Fate::Panics,
                Fate::Releases,
                Fate::Hangs,
                Fate::WaitsForChild,
            ] {
                fate.dispatch().await.unwrap();
            }
        })
        .await;
        reach([3, 2, 2, 2, 0]).await;
        let redis = redis::Client::open(url).unwrap();
        let mut redis = redis.get_multiplexed_async_connection().await.unwrap();
        let queue = bullmq.queue("fates").await.unwrap();
        let hanging = queue.get_active(0, 0).await.unwrap().remove(0);
        let lock = format!("{}:lock", queue.keys().job_key(hanging.id()));
        let () = redis.set(lock, "another-worker").await.unwrap();
        reach([3, 2, 2, 2, 1]).await;

        let (count, seconds) = duration();
        assert_eq!(count, 10);
        assert!((0.06..60.0).contains(&seconds), "{seconds}");
        let mut registry = Registry::default();
        bullmq.register_metrics(&mut registry);
        let mut text = String::new();
        prometheus_text::encode(&mut text, &registry).unwrap();
        for sample in [
            "laravel_bullmq_job_attempts_total{queue=\"fates\",job_name=\"fate\",outcome=\"lost\"} 1",
            "laravel_bullmq_job_attempt_duration_seconds_count{queue=\"fates\",job_name=\"fate\"} 10",
        ] {
            assert!(text.lines().any(|line| line == sample), "{sample}\n{text}");
        }
    }
}
