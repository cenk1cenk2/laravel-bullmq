use std::fmt;
use std::time::Duration;

use laravel::config::Section;
use url::Url;

use crate::Error;

/// The settings that the crate reads from the environment. Its `Debug` output hides the password of Redis.
#[derive(Clone, Section)]
#[non_exhaustive]
pub struct Config {
    /// The URL of Redis or Valkey, from `REDIS_URL`.
    #[env("REDIS_URL", required)]
    pub url: String,
    /// The prefix of every key, from `QUEUE_PREFIX`. Applications that share a Redis need their own.
    #[env("QUEUE_PREFIX", required)]
    pub prefix: String,
    /// How long completed jobs are kept, from `QUEUE_RETENTION_COMPLETED`.
    #[env("QUEUE_RETENTION_COMPLETED", default = Duration::from_hours(1).into())]
    pub retention_completed: humantime::Duration,
    /// How long failed jobs are kept, from `QUEUE_RETENTION_FAILED`.
    #[env("QUEUE_RETENTION_FAILED", default = Duration::from_hours(7 * 24).into())]
    pub retention_failed: humantime::Duration,
    /// How long the running jobs get to finish at shutdown, from `QUEUE_DRAIN_TIMEOUT`.
    #[env("QUEUE_DRAIN_TIMEOUT", default = Duration::from_secs(15).into())]
    pub drain_timeout: humantime::Duration,
    /// How long Redis may take for one dispatch, and for one queue or schedule at the start, in a check of the schedules and in a read of the backlog, from `QUEUE_REDIS_TIMEOUT`.
    #[env("QUEUE_REDIS_TIMEOUT", default = Duration::from_secs(10).into())]
    pub redis_timeout: humantime::Duration,
    /// How long the server waits before it tries a failed start again or looks for schedules that lost their next run, from `QUEUE_SCHEDULE_INTERVAL`.
    #[env("QUEUE_SCHEDULE_INTERVAL", default = Duration::from_secs(15).into())]
    pub schedule_interval: humantime::Duration,
    /// How long the server waits between two reads of the backlog, from `QUEUE_BACKLOG_INTERVAL`. Only the `metrics` feature uses it.
    #[env("QUEUE_BACKLOG_INTERVAL", default = Duration::from_secs(15).into())]
    pub backlog_interval: humantime::Duration,
}

impl Config {
    /// Laravel itself refuses an interval of zero.
    pub(crate) fn check(&self) -> Result<(), Error> {
        if self.redis_timeout.is_zero() {
            return Err(Error::ZeroTimeout);
        }

        Ok(())
    }
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The query can hold a password too, for a Unix socket.
        let url = Url::parse(&self.url).ok().and_then(|mut url| {
            url.set_query(None);
            if url.password().is_some() {
                url.set_password(Some("hidden")).ok()?;
            }

            Some(url)
        });

        f.debug_struct("Config")
            .field("url", &url.as_ref().map_or("hidden", Url::as_str))
            .field("prefix", &self.prefix)
            .field("retention_completed", &self.retention_completed)
            .field("retention_failed", &self.retention_failed)
            .field("drain_timeout", &self.drain_timeout)
            .field("redis_timeout", &self.redis_timeout)
            .field("schedule_interval", &self.schedule_interval)
            .field("backlog_interval", &self.backlog_interval)
            .finish()
    }
}
