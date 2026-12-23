use prometheus_client::encoding::{EncodeLabelSet, EncodeLabelValue, LabelValueEncoder};
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::histogram::Histogram;
use prometheus_client::registry::Registry;

use crate::{Outcome, Queues};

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
        self.as_str().encode(encoder)
    }
}

/// The metrics of the jobs of all queues.
#[derive(Clone)]
pub(crate) struct Metrics {
    /// Attempts that ended, by outcome.
    pub(crate) attempts: Family<AttemptLabels, Counter>,
    /// How long the attempts ran.
    pub(crate) duration: Family<JobLabels, Histogram, fn() -> Histogram>,
}

impl Metrics {
    /// Every registered job starts at zero, so a rate sees the first attempt.
    pub(crate) fn new(queues: &Queues) -> Self {
        let metrics = Self {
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
            for outcome in Outcome::ALL {
                drop(metrics.attempts.get_or_create(&AttemptLabels {
                    queue,
                    job_name: (*job).to_owned(),
                    outcome,
                }));
            }
        }

        metrics
    }

    pub(crate) fn register(&self, registry: &mut Registry) {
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

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use laravel::Application;
    use laravel::config::Env;
    use laravel::time::ToSpan;
    use prometheus_client::encoding::prometheus_text;
    use serde::{Deserialize, Serialize};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;
    use tokio::time::{sleep, timeout};

    use super::*;
    use crate::{Attempt, Bullmq, BullmqServiceProvider, Job, JobOptions};

    /// Ends its attempts in every way there is.
    #[derive(Serialize, Deserialize)]
    struct Fate {
        outcome: String,
    }

    impl Job for Fate {
        const NAME: &'static str = "fate";
        fn options() -> JobOptions {
            JobOptions::new().queue("fates").tries(2)
        }
        async fn handle(self, attempt: &Attempt) -> laravel::Result<()> {
            match self.outcome.as_str() {
                "fails" => return Err(laravel::Error::msg("it fails")),
                "panics" => panic!("it panics"),
                "releases" => attempt.release(1.hours()),
                "hangs" => sleep(Duration::from_secs(60)).await,
                _ => sleep(Duration::from_millis(60)).await,
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn attempts_are_counted_by_outcome_and_timed() {
        let url =
            std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_owned());
        let prefix = format!("metrics-{}", std::process::id());
        let app = Application::configure()
            .replace_env(Env::from_iter([
                ("REDIS_URL", url.as_str()),
                ("QUEUE_PREFIX", prefix.as_str()),
            ]))
            .with_providers(|providers| {
                providers.add(BullmqServiceProvider(|queues: &mut Queues, _: &_| {
                    queues.job::<Fate>();
                    queues.queue("fates").concurrency(5).lock_for(1.seconds());
                }));
            })
            .create();
        let bullmq = app
            .scope(async || laravel::resolve::<Bullmq>().await.unwrap())
            .await;
        let attempts = || {
            Outcome::ALL.map(|outcome| {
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
            for outcome in ["completes", "fails", "panics", "releases", "hangs"] {
                let outcome = outcome.to_owned();
                Fate { outcome }.dispatch().await.unwrap();
            }
        })
        .await;
        reach([1, 1, 2, 2, 0]).await;
        let address = url.trim_start_matches("redis://").split('/').next();
        let mut redis = TcpStream::connect(address.unwrap()).await.unwrap();
        let steal = format!("SET {prefix}:fates:5:lock another-worker\r\n");
        redis.write_all(steal.as_bytes()).await.unwrap();
        let mut answer = [0; 5];
        redis.read_exact(&mut answer).await.unwrap();
        assert_eq!(&answer, b"+OK\r\n");
        reach([1, 1, 2, 2, 1]).await;

        let (count, seconds) = duration();
        assert_eq!(count, 7);
        assert!((0.06..60.0).contains(&seconds), "{seconds}");
        let mut registry = Registry::default();
        bullmq.register_metrics(&mut registry);
        let mut text = String::new();
        prometheus_text::encode(&mut text, &registry).unwrap();
        for sample in [
            "laravel_bullmq_job_attempts_total{queue=\"fates\",job_name=\"fate\",outcome=\"lost\"} 1",
            "laravel_bullmq_job_attempt_duration_seconds_count{queue=\"fates\",job_name=\"fate\"} 7",
        ] {
            assert!(text.lines().any(|line| line == sample), "{sample}\n{text}");
        }
    }
}
