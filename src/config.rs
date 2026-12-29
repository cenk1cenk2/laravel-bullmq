use std::fmt;
use std::fs;
use std::path::PathBuf;
use std::time::Duration;

use bullmq::options::{RedisConnectionOptions, TlsCerts};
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
    /// More nodes of the Redis Cluster that `REDIS_URL` is a node of, as URLs with commas between them, from `REDIS_CLUSTER_NODES`. Without any, `REDIS_URL` is a single server.
    #[env("REDIS_CLUSTER_NODES", separator = ",")]
    pub cluster_nodes: Vec<String>,
    /// The Sentinels that know the primary, as URLs with commas between them, from `REDIS_SENTINEL_NODES`. The primary then replaces the host and port of `REDIS_URL`. All Sentinels take the username and password of the first one.
    #[env("REDIS_SENTINEL_NODES", separator = ",")]
    pub sentinel_nodes: Vec<String>,
    /// The name that the Sentinels have for the primary, from `REDIS_SENTINEL_SERVICE`.
    #[env("REDIS_SENTINEL_SERVICE", default = "mymaster")]
    pub sentinel_service: String,
    /// The PEM file with the authorities that Redis's certificate is checked against in place of the public ones, from `REDIS_TLS_CA`. Any of the three files turns TLS on.
    #[env("REDIS_TLS_CA")]
    pub tls_ca: Option<PathBuf>,
    /// The PEM file with the certificate that the application shows to Redis, from `REDIS_TLS_CERT`. It needs [`tls_key`](Self::tls_key).
    #[env("REDIS_TLS_CERT")]
    pub tls_cert: Option<PathBuf>,
    /// The PEM file with the private key of [`tls_cert`](Self::tls_cert), from `REDIS_TLS_KEY`.
    #[env("REDIS_TLS_KEY")]
    pub tls_key: Option<PathBuf>,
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
    /// How long Redis may take for one dispatch or one call on [`Attempt`](crate::Attempt) or [`Bullmq`](crate::Bullmq), and for one queue at the start and in a read of the backlog, from `QUEUE_REDIS_TIMEOUT`. A schedule gets it for each check, removal and write, so a call that stores one can take several times as long.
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
        if !self.cluster_nodes.is_empty() && !self.sentinel_nodes.is_empty() {
            return Err(Error::ClusterWithSentinels);
        }
        if !self.cluster_nodes.is_empty() && !self.has_hash_tag() {
            return Err(Error::UntaggedPrefix(self.prefix.clone()));
        }

        Ok(())
    }

    /// Whether Redis Cluster keeps all keys with this prefix on one node.
    fn has_hash_tag(&self) -> bool {
        let tag = self.prefix.split_once('{');
        let tag = tag.and_then(|(_, rest)| rest.split_once('}'));

        tag.is_some_and(|(tag, _)| !tag.is_empty())
    }

    /// Reads the certificates, so a wrong path stops the application when it starts.
    pub(crate) fn connection(&self) -> Result<RedisConnectionOptions, Error> {
        let mut cluster_nodes = Vec::new();
        if !self.cluster_nodes.is_empty() {
            cluster_nodes.push(self.url.clone());
        }
        for node in &self.cluster_nodes {
            cluster_nodes.push(self.cluster_node(node).ok_or(Error::UnusableClusterUrl)?);
        }

        Ok(RedisConnectionOptions {
            url: self.url.clone(),
            cluster_nodes,
            tls_certs: self.certificates()?,
            ..Default::default()
        })
    }

    /// The host and port of a node in the URL of Redis, because the client refuses nodes with different credentials or schemes.
    fn cluster_node(&self, node: &str) -> Option<String> {
        let node = Url::parse(node).ok()?;
        let mut url = Url::parse(&self.url).ok().filter(Url::has_host)?;
        url.set_host(Some(node.host_str()?)).ok()?;
        url.set_port(node.port()).ok()?;

        Some(url.into())
    }

    fn certificates(&self) -> Result<Option<TlsCerts>, Error> {
        let read = |path: &Option<PathBuf>| {
            path.as_ref()
                .map(|path| {
                    fs::read(path).map_err(|source| Error::UnreadableCertificate {
                        path: path.clone(),
                        source,
                    })
                })
                .transpose()
        };

        match (&self.tls_ca, &self.tls_cert, &self.tls_key) {
            (None, None, None) => Ok(None),
            (_, Some(_), None) | (_, None, Some(_)) => Err(Error::IncompleteCertificate),
            (ca, cert, key) => Ok(Some(TlsCerts {
                root_cert: read(ca)?,
                client_cert: read(cert)?,
                client_key: read(key)?,
            })),
        }
    }
}

fn without_password(url: &str) -> String {
    // The query can hold a password too, for a Unix socket.
    let url = Url::parse(url).ok().and_then(|mut url| {
        url.set_query(None);
        if url.password().is_some() {
            url.set_password(Some("hidden")).ok()?;
        }

        Some(url)
    });

    url.map_or_else(|| "hidden".to_owned(), String::from)
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let hidden = |nodes: &[String]| -> Vec<_> {
            nodes.iter().map(|node| without_password(node)).collect()
        };

        f.debug_struct("Config")
            .field("url", &without_password(&self.url))
            .field("cluster_nodes", &hidden(&self.cluster_nodes))
            .field("sentinel_nodes", &hidden(&self.sentinel_nodes))
            .field("sentinel_service", &self.sentinel_service)
            .field("tls_ca", &self.tls_ca)
            .field("tls_cert", &self.tls_cert)
            .field("tls_key", &self.tls_key)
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
