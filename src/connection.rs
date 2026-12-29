use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bullmq::options::{RedisConnectionOptions, TlsCerts};
use redis::sentinel::{SentinelClient, SentinelClientBuilder, SentinelServerType};
use redis::{Client, ClientTlsConfig, ConnectionAddr, ConnectionInfo, TlsCertificates, TlsMode};
use tokio::sync::{Mutex, OnceCell};
use url::Url;

use crate::{Config, Error};

/// The Redis that the application uses at the moment, with its open queues.
pub(crate) struct Server {
    pub(crate) options: RedisConnectionOptions,
    pub(crate) queues: HashMap<&'static str, OnceCell<bullmq::Queue>>,
}

impl Server {
    fn new(options: RedisConnectionOptions, queues: &[&'static str]) -> Arc<Self> {
        let queues = queues.iter().map(|name| (*name, OnceCell::new()));

        Arc::new(Self {
            options,
            queues: queues.collect(),
        })
    }
}

enum Source {
    /// A single server or a cluster, whose client finds the nodes on its own.
    Fixed(Arc<Server>),
    Sentinel {
        client: Box<SentinelClient>,
        primary: Option<Arc<Server>>,
    },
}

pub(crate) struct Connection {
    options: RedisConnectionOptions,
    queues: Vec<&'static str>,
    source: Mutex<Source>,
    outdated: AtomicBool,
}

impl Connection {
    pub(crate) fn new(config: &Config, queues: Vec<&'static str>) -> Result<Self, Error> {
        let options = config.connection()?;
        let source = if config.sentinel_nodes.is_empty() {
            Source::Fixed(Server::new(options.clone(), &queues))
        } else {
            let primary = Client::open(options.effective_url()).map_err(bullmq::Error::from)?;
            let primary = primary.get_connection_info();
            if matches!(primary.addr(), ConnectionAddr::Unix(_)) {
                return Err(Error::UnusableSentinelUrl);
            }
            let client = sentinel(config, primary, options.tls_certs.as_ref());

            Source::Sentinel {
                client: Box::new(client.map_err(bullmq::Error::from)?),
                primary: None,
            }
        };

        Ok(Self {
            options,
            queues,
            source: Mutex::new(source),
            outdated: AtomicBool::new(false),
        })
    }

    /// Asks the Sentinels again before the next use, because the primary may have moved.
    pub(crate) fn recheck(&self) {
        self.outdated.store(true, Ordering::Release);
    }

    pub(crate) async fn server(&self) -> Result<Arc<Server>, Error> {
        let mut source = self.source.lock().await;
        let (client, primary) = match &mut *source {
            Source::Fixed(server) => return Ok(Arc::clone(server)),
            Source::Sentinel { client, primary } => (client, primary),
        };
        let outdated = self.outdated.swap(false, Ordering::AcqRel);
        if let Some(server) = primary
            && !outdated
        {
            return Ok(Arc::clone(server));
        }

        match (self.locate(client).await, &*primary) {
            (Ok(options), Some(server)) if server.options.url == options.url => {
                Ok(Arc::clone(server))
            }
            (Ok(options), _) => {
                let server = Server::new(options, &self.queues);
                *primary = Some(Arc::clone(&server));

                Ok(server)
            }
            // The known primary can still work while no Sentinel answers.
            (Err(error), Some(server)) => {
                tracing::warn!(%error, "Failed to find the primary of Redis, so the last one stays in use.");

                Ok(Arc::clone(server))
            }
            (Err(error), None) => Err(error),
        }
    }

    async fn locate(&self, client: &mut SentinelClient) -> Result<RedisConnectionOptions, Error> {
        let primary = client
            .async_get_client()
            .await
            .map_err(bullmq::Error::from)?;
        let (ConnectionAddr::Tcp(host, port) | ConnectionAddr::TcpTls { host, port, .. }) =
            primary.get_connection_info().addr()
        else {
            return Err(Error::UnusableSentinelUrl);
        };
        let mut url =
            Url::parse(&self.options.effective_url()).map_err(|_| Error::UnusableSentinelUrl)?;
        match host.parse::<IpAddr>() {
            Ok(ip) => url.set_ip_host(ip),
            Err(_) => url.set_host(Some(host)).map_err(drop),
        }
        .and_then(|()| url.set_port(Some(*port)))
        .map_err(|()| Error::UnusableSentinelUrl)?;

        Ok(RedisConnectionOptions {
            url: url.into(),
            ..self.options.clone()
        })
    }
}

/// The client that asks the Sentinels, and checks the role of the primary that they name.
fn sentinel(
    config: &Config,
    primary: &ConnectionInfo,
    certificates: Option<&TlsCerts>,
) -> redis::RedisResult<SentinelClient> {
    let nodes = config
        .sentinel_nodes
        .iter()
        .map(|node| Client::open(node.as_str()))
        .collect::<Result<Vec<_>, _>>()?;
    let nodes: Vec<_> = nodes.iter().map(Client::get_connection_info).collect();
    let mut builder = SentinelClientBuilder::new(
        nodes.iter().map(|node| node.addr().clone()),
        &config.sentinel_service,
        SentinelServerType::Master,
    )?;
    if let Some(credentials) = nodes.first().map(|node| node.redis_settings()) {
        if let Some(username) = credentials.username() {
            builder = builder.set_client_to_sentinel_username(username);
        }
        if let Some(password) = credentials.password() {
            builder = builder.set_client_to_sentinel_password(password);
        }
    }

    let credentials = primary.redis_settings();
    if let Some(username) = credentials.username() {
        builder = builder.set_client_to_redis_username(username);
    }
    if let Some(password) = credentials.password() {
        builder = builder.set_client_to_redis_password(password);
    }
    if let ConnectionAddr::TcpTls { insecure, .. } = primary.addr() {
        builder = builder.set_client_to_redis_tls_mode(if *insecure {
            TlsMode::Insecure
        } else {
            TlsMode::Secure
        });
    }
    if let Some(certificates) = certificates {
        builder = builder.set_client_to_redis_certificates(to_redis(certificates));
        if nodes
            .iter()
            .any(|node| matches!(node.addr(), ConnectionAddr::TcpTls { .. }))
        {
            builder = builder.set_client_to_sentinel_certificates(to_redis(certificates));
        }
    }

    builder.build()
}

fn to_redis(certificates: &TlsCerts) -> TlsCertificates {
    let client = certificates
        .client_cert
        .clone()
        .zip(certificates.client_key.clone());

    TlsCertificates {
        client_tls: client.map(|(client_cert, client_key)| ClientTlsConfig {
            client_cert,
            client_key,
        }),
        root_cert: certificates.root_cert.clone(),
    }
}
