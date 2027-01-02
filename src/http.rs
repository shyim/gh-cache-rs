//! The HTTP client, and when to try again.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::Duration;

use anyhow::{Result, anyhow};
use ureq::config::Config;
use ureq::tls::{Certificate, PemItem, RootCerts, TlsConfig, parse_pem};
use ureq::unversioned::resolver::{DefaultResolver, ResolvedSocketAddrs, Resolver};
use ureq::unversioned::transport::{DefaultConnector, NextTimeout};
use ureq::{Agent, Body, http};

use crate::actions;

pub const USER_AGENT: &str = concat!("gh-cache-rs/", env!("CARGO_PKG_VERSION"));
pub const ATTEMPTS: u32 = 5;
/// Every connection that is in use at a time should survive.
const IDLE_CONNECTIONS: usize = 64;

/// Resolves each host once so parallel download and upload connections do not repeat DNS lookups.
#[derive(Debug, Default)]
struct CachingResolver {
    inner: DefaultResolver,
    cache: RwLock<HashMap<String, ResolvedSocketAddrs>>,
    resolving: Mutex<()>,
}

impl Resolver for CachingResolver {
    fn resolve(
        &self,
        uri: &http::Uri,
        config: &Config,
        timeout: NextTimeout,
    ) -> Result<ResolvedSocketAddrs, ureq::Error> {
        let key = uri
            .scheme()
            .zip(uri.authority())
            .and_then(|(scheme, authority)| DefaultResolver::host_and_port(scheme, authority));
        let Some(key) = key else {
            return self.inner.resolve(uri, config, timeout);
        };
        if let Some(addrs) = self
            .cache
            .read()
            .unwrap_or_else(|it| it.into_inner())
            .get(&key)
        {
            return Ok(addrs.clone());
        }
        let _guard = self.resolving.lock().unwrap_or_else(|it| it.into_inner());
        if let Some(addrs) = self
            .cache
            .read()
            .unwrap_or_else(|it| it.into_inner())
            .get(&key)
        {
            return Ok(addrs.clone());
        }
        let addrs = self.inner.resolve(uri, config, timeout)?;
        self.cache
            .write()
            .unwrap_or_else(|it| it.into_inner())
            .insert(key, addrs.clone());
        Ok(addrs)
    }
}

pub fn agent() -> &'static Agent {
    static AGENT: OnceLock<Agent> = OnceLock::new();
    AGENT.get_or_init(|| {
        // The alternative, aws-lc, needs more tools to build. What it adds is not for the servers we talk to.
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let tls = TlsConfig::builder()
            .unversioned_rustls_crypto_provider(provider)
            .root_certs(root_certs())
            .build();
        let config = Agent::config_builder()
            .tls_config(tls)
            .user_agent(USER_AGENT)
            .http_status_as_error(false)
            .max_idle_connections(IDLE_CONNECTIONS)
            .max_idle_connections_per_host(IDLE_CONNECTIONS)
            .timeout_connect(Some(Duration::from_secs(10)))
            .timeout_recv_response(Some(Duration::from_secs(60)))
            // A connection that stalls is given up, however long the whole transfer takes.
            .timeout_per_read(Some(Duration::from_secs(15)))
            .timeout_per_write(Some(Duration::from_secs(30)))
            .build();
        Agent::with_parts(
            config,
            DefaultConnector::default(),
            CachingResolver::default(),
        )
    })
}

/// Mozilla's, as Node has them built in, and those that Node is told to add. Slim containers have none of their own.
fn root_certs() -> RootCerts {
    let Some(path) = actions::env_var("NODE_EXTRA_CA_CERTS") else {
        return RootCerts::WebPki;
    };
    let pem = match std::fs::read(&path) {
        Ok(pem) => pem,
        Err(error) => {
            actions::warning(&format!("Ignoring NODE_EXTRA_CA_CERTS {path}: {error}"));
            return RootCerts::WebPki;
        }
    };
    let extra = parse_pem(&pem).filter_map(|it| match it {
        Ok(PemItem::Certificate(certificate)) => Some(certificate),
        _ => None,
    });
    let built_in = webpki_root_certs::TLS_SERVER_ROOT_CERTS
        .iter()
        .map(|it| Certificate::from_der(it).to_owned());
    RootCerts::new_with_certs(&built_in.chain(extra).collect::<Vec<_>>())
}

pub type Response = http::Response<Body>;

pub fn is_transient(status: u16) -> bool {
    matches!(status, 408 | 429 | 500 | 502 | 503 | 504)
}

/// 1, 2, 4 and 8 seconds.
pub fn back_off(attempt: u32) {
    let unit = actions::env_var("GH_CACHE_RETRY_MS")
        .and_then(|it| it.parse().ok())
        .unwrap_or(1000);
    std::thread::sleep(Duration::from_millis(unit << attempt));
}

/// Reads what the server has to say about a failure.
pub fn failure(what: &str, mut response: Response) -> anyhow::Error {
    let status = response.status();
    let text = response.body_mut().read_to_string().unwrap_or_default();
    let text: String = text.chars().take(500).collect();
    anyhow!("{what}: {status} {}", text.trim())
}

/// Sends until there is a response that is not about to get better.
pub fn with_retries(
    what: &str,
    mut send: impl FnMut() -> Result<Response, ureq::Error>,
) -> Result<Response> {
    let mut attempt = 0;
    loop {
        let error = match send() {
            Ok(response) if response.status().is_success() => return Ok(response),
            Ok(response) => {
                let is_transient = is_transient(response.status().as_u16());
                let error = failure(what, response);
                if !is_transient {
                    return Err(error);
                }
                error
            }
            Err(error) => anyhow!("{what}: {}", redacted(&error)),
        };
        if attempt + 1 == ATTEMPTS {
            return Err(error);
        }
        actions::info(&format!("{error}. Trying again."));
        back_off(attempt);
        attempt += 1;
    }
}

/// Signed URLs are as good as a password. They do not belong into a log.
pub fn redacted(error: &ureq::Error) -> String {
    let text = error.to_string();
    match text.find("sig=") {
        Some(at) => format!("{}sig=***", &text[..at]),
        None => text,
    }
}
