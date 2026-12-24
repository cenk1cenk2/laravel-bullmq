#![doc = include_str!("../README.md")]

mod config;
mod error;
mod job;
mod manager;
#[cfg(feature = "metrics")]
mod metrics;
mod queues;
#[cfg(feature = "opentelemetry")]
mod trace;
mod worker;

use std::fmt;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub use bullmq;
pub use chrono_tz;
pub use croner;
use laravel::config::Env;
use laravel::container::{CallbackResult, Container, Inject, Registrar};
use laravel::foundation::Host;
#[cfg(feature = "metrics")]
pub use prometheus_client;

pub use crate::config::Config;
pub use crate::error::{Error, Operation, QueueLimit};
pub use crate::job::{Attempt, Job, JobOptions, PendingDispatch};
pub use crate::manager::Bullmq;
pub use crate::queues::{QueueOptions, Queues, Repeat, Schedule};

/// Runs the application's jobs inside its server process. It takes the function that registers the jobs, queues and schedules, which returns `()` or a [`laravel::Result<()>`](laravel::Result).
///
/// The application doesn't start when that function fails, or when it registers something that can't work. The [`Error`] says what.
pub struct ServiceProvider<F> {
    configure: F,
}

impl<F, R> ServiceProvider<F>
where
    F: Fn(&mut Queues, &laravel::config::Config) -> R,
{
    /// Takes the function that fills the [`Queues`]. It runs once.
    #[must_use]
    pub fn new(configure: F) -> Self {
        Self { configure }
    }
}

impl<F> fmt::Debug for ServiceProvider<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServiceProvider").finish_non_exhaustive()
    }
}

impl<F, R> laravel::foundation::ServiceProvider for ServiceProvider<F>
where
    F: Fn(&mut Queues, &laravel::config::Config) -> R + Clone + Send + Sync + 'static,
    R: CallbackResult,
{
    fn config(&self, config: &mut laravel::config::Config, env: &Env) {
        config.discover(env!("CARGO_CRATE_NAME"), env);
    }

    fn register(&self, app: &mut Registrar) {
        let configure = self.configure.clone();
        app.singleton(move |app| {
            let configure = configure.clone();
            async move {
                let mut queues = Queues::default();
                configure(&mut queues, app.config()).into_result()?;

                Ok(Bullmq::new(
                    app.config().section::<Config>().clone(),
                    queues,
                )?)
            }
        });
        let config = app.config().section::<Config>().clone();
        app.ticks()
            .every(*config.schedule_interval, async |bullmq: Inject<Bullmq>| {
                Bullmq::stop_at_shutdown(&bullmq).await?;
                bullmq.start().await?;

                Ok(())
            })
            .name("bullmq")
            .immediately()
            .when(Host::is_server);
        #[cfg(feature = "metrics")]
        app.ticks()
            .every(*config.backlog_interval, async |bullmq: Inject<Bullmq>| {
                Bullmq::stop_at_shutdown(&bullmq).await?;
                bullmq.measure().await?;

                Ok(())
            })
            .name("bullmq-metrics")
            .immediately()
            .when(Host::is_server);
    }

    async fn boot(&self, app: &Container) -> laravel::Result<()> {
        app.resolve::<Bullmq>().await?;

        Ok(())
    }
}

fn now() -> Duration {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}
