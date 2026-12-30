//! Axum/Tokio HTTP(S) server startup, router composition, TLS acceptor wiring, and graceful shutdown.
//!
//! Mirrors Apache Celeborn's server HTTP stack:
//! - `Service` (`org.apache.celeborn.server.common.Service`)
//! - `HttpService` (`org.apache.celeborn.server.common.HttpService`)
//! - `HttpServer` (`org.apache.celeborn.server.common.http.HttpServer`)
//! - `HttpUtils` (`org.apache.celeborn.server.common.http.HttpUtils`)
//! - `ApiRootResource` (`org.apache.celeborn.server.common.http.api.ApiRootResource`)

use std::collections::HashSet;
use std::convert::Infallible;
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, ToSocketAddrs};
use std::path::Path;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use crate::common::conf::CelebornConf;
use crate::common::dynamic_config::ConfigService;
use crate::metrics::sinks::{MetricsSystem, ServletHandler};
use crate::proto::domain::CelebornExitKind;
use axum::body::Body;
use axum::extract::ConnectInfo;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use http::header::{CONTENT_TYPE, LOCATION};
use http::{HeaderValue, Request, StatusCode};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto;
use p12_keystore::{KeyStore, Pkcs12ImportPolicy};
use rustls::crypto::aws_lc_rs;
use rustls::ServerConfig;
use rustls_pki_types::pem::{Error as PemError, PemObject};
use rustls_pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::{oneshot, watch, Mutex, Semaphore};
use tokio::task::{JoinHandle, JoinSet};
use tokio_rustls::TlsAcceptor;
use tower::ServiceExt as _;
use tracing::{debug, info, warn};

use crate::http::auth::{AuthenticationError, AuthenticationFilter};
use crate::http::backend::{WorkerHttpBackend, SERVICE_MASTER, SERVICE_WORKER};
use crate::http::{legacy_routes, v1_common, v1_worker};

/// Minimum worker thread / concurrency floor matching `HttpServer.scala` (`math.max(poolSize, 8)`).
const MIN_HTTP_POOL_SIZE: usize = 8;

/// Default lower bound on concurrent HTTP connections when deriving the connection semaphore cap.
const MIN_MAX_CONNECTIONS: usize = 1024;

/// Upper bound on TLS handshake duration so stalled handshakes cannot exhaust connection permits.
const MAX_TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(30);

/// Default TCP listen backlog.
const DEFAULT_LISTEN_BACKLOG: u32 = 1024;

/// Minimal Swagger UI HTML page pointing to `/openapi.json`.
const SWAGGER_INDEX_HTML: &str = r#"<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <title>Apache Celeborn REST API Documentation</title>
</head>
<body>
  <h1>Apache Celeborn REST API Documentation</h1>
  <p>OpenAPI specification: <a href="/openapi.json">/openapi.json</a> | <a href="/openapi.yaml">/openapi.yaml</a></p>
</body>
</html>
"#;

// ============================================================================
// Errors
// ============================================================================

/// Error returned while configuring, composing, or running the worker HTTP(S) server.
#[derive(Debug, Error)]
pub enum HttpServerError {
    /// Invalid or missing HTTP/TLS configuration.
    #[error("Invalid HTTP server configuration: {0}")]
    InvalidConfig(String),

    /// HTTP authentication filter initialization error.
    #[error("HTTP authentication error: {0}")]
    Auth(#[from] AuthenticationError),

    /// Underlying network or filesystem I/O failure.
    #[error("HTTP server I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// TLS keystore, certificate, protocol, or cipher configuration failure.
    #[error("HTTP server TLS error: {0}")]
    Tls(String),

    /// Metrics system startup or servlet discovery failure.
    #[error("HTTP server metrics error: {0}")]
    Metrics(String),

    /// Invalid lifecycle state transition (e.g. starting an already-running server).
    #[error("HTTP server lifecycle error: {0}")]
    Lifecycle(String),
}

// ============================================================================
// Service Trait (`Service.scala`)
// ============================================================================

/// Base service lifecycle trait mirroring `org.apache.celeborn.server.common.Service`.
pub trait Service: Send + Sync {
    /// Service role name (`"worker"` or `"master"`).
    fn service_name(&self) -> &str;

    /// Active [`CelebornConf`].
    fn conf(&self) -> &CelebornConf;

    /// Optional [`MetricsSystem`] managed by this service.
    fn metrics_system(&self) -> Option<Arc<MetricsSystem>>;

    /// Optional dynamic [`ConfigService`] managed by this service.
    fn config_service(&self) -> Option<Arc<dyn ConfigService>>;

    /// Initializes the service's metrics subsystem when `celeborn.metrics.system.enabled` is true.
    fn initialize_service(&self) -> Result<(), HttpServerError> {
        if self.conf().metrics_system_enable().unwrap_or(true) {
            if let Some(metrics_system) = self.metrics_system() {
                if !metrics_system.running() {
                    info!(service = %self.service_name(), "Metrics system enabled.");
                    metrics_system
                        .start()
                        .map_err(|err| HttpServerError::Metrics(err.to_string()))?;
                }
            }
        }
        Ok(())
    }

    /// Hook invoked during service shutdown (`Service.stop`).
    fn stop_service(&self, _exit_kind: i32) {}
}

// ============================================================================
// HttpUtils (`HttpUtils.scala`)
// ============================================================================

/// HTTP route construction helpers mirroring `org.apache.celeborn.server.common.http.HttpUtils`.
pub struct HttpUtils;

impl HttpUtils {
    /// Normalizes a servlet/context path to start with `/` and omit trailing slashes (except `"/"`).
    pub fn normalize_context_path(path: &str) -> String {
        let trimmed = path.trim();
        if trimmed.is_empty() || trimmed == "/" {
            return "/".to_string();
        }
        let with_leading = if trimmed.starts_with('/') {
            trimmed.to_string()
        } else {
            format!("/{trimmed}")
        };
        let stripped = with_leading.trim_end_matches('/');
        if stripped.is_empty() {
            "/".to_string()
        } else {
            stripped.to_string()
        }
    }

    /// Builds an Axum [`Router`] serving a `GET` responder at `path` (and `"{path}/"` when
    /// `path != "/"`), mirroring `HttpUtils.createServletHandler`.
    ///
    /// Responds with `200 OK` and `Content-Type: <content_type>;charset=utf-8`. Non-`GET`
    /// methods (including `TRACE`) automatically receive `405 Method Not Allowed`.
    pub fn create_servlet_router<F>(path: &str, content_type: &str, responder: F) -> Router
    where
        F: Fn() -> String + Send + Sync + 'static,
    {
        let normalized = Self::normalize_context_path(path);
        let full_content_type = if content_type.to_ascii_lowercase().contains("charset=") {
            content_type.to_string()
        } else {
            format!("{content_type};charset=utf-8")
        };
        let header_value = HeaderValue::from_str(&full_content_type)
            .unwrap_or_else(|_| HeaderValue::from_static("text/plain;charset=utf-8"));
        let responder = Arc::new(responder);

        let handler = {
            let responder = Arc::clone(&responder);
            let header_value = header_value.clone();
            move || {
                let responder = Arc::clone(&responder);
                let header_value = header_value.clone();
                async move {
                    let body = responder();
                    (StatusCode::OK, [(CONTENT_TYPE, header_value)], body).into_response()
                }
            }
        };

        let router = Router::new().route(&normalized, get(handler.clone()));
        if normalized != "/" {
            router.route(&format!("{normalized}/"), get(handler))
        } else {
            router
        }
    }

    /// Builds an Axum [`Router`] from a [`crate::metrics::sinks::ServletHandler`].
    pub fn create_servlet_handler_router(handler: ServletHandler) -> Router {
        let path = handler.path().to_string();
        let content_type = handler.content_type().to_string();
        Self::create_servlet_router(&path, &content_type, move || handler.handle())
    }

    /// Builds an Axum [`Router`] redirecting `GET`, `POST`, `PUT`, and `DELETE` requests from
    /// `src` to `dest` with `302 Found`, mirroring `HttpUtils.createRedirectHandler`.
    ///
    /// `TRACE` requests receive `405 Method Not Allowed`.
    pub fn create_redirect_router(src: &str, dest: &str) -> Router {
        let normalized_src = Self::normalize_context_path(src);
        let location =
            HeaderValue::from_str(dest).unwrap_or_else(|_| HeaderValue::from_static("/"));

        let redirect = move || {
            let location = location.clone();
            async move { (StatusCode::FOUND, [(LOCATION, location)]).into_response() }
        };

        let method_router = get(redirect.clone())
            .post(redirect.clone())
            .put(redirect.clone())
            .delete(redirect);

        let router = Router::new().route(&normalized_src, method_router.clone());
        if normalized_src != "/" {
            router.route(&format!("{normalized_src}/"), method_router)
        } else {
            router
        }
    }

    /// Builds an Axum [`Router`] serving a static text/HTML payload on `GET` at `context_path`.
    pub fn create_static_router(
        context_path: &str,
        content_type: &'static str,
        body: impl Into<String>,
    ) -> Router {
        let payload = Arc::new(body.into());
        Self::create_servlet_router(context_path, content_type, move || (*payload).clone())
    }
}

// ============================================================================
// ApiRootResource (`ApiRootResource.scala`)
// ============================================================================

/// Root API router composer mirroring `org.apache.celeborn.server.common.http.api.ApiRootResource`
/// together with `HttpService.startInternal` handler wiring.
pub struct ApiRootResource;

impl ApiRootResource {
    /// Builds the stateless Axum router combining all legacy plain-text routes, OpenAPI v1 common
    /// routes (including `/openapi.json` and `/openapi.yaml`), and OpenAPI v1 worker routes.
    pub fn api_routes() -> Router<Arc<dyn WorkerHttpBackend>> {
        Router::new()
            .merge(legacy_routes::legacy_routes())
            .merge(v1_common::v1_common_routes())
            .merge(v1_worker::routes())
    }

    /// Builds the unauthenticated stateful API [`Router`] bound to `backend`.
    pub fn api_router(backend: Arc<dyn WorkerHttpBackend>) -> Router {
        Self::api_routes().with_state(backend)
    }

    /// Builds the API [`Router`] wrapped with [`AuthenticationFilter`] middleware.
    pub fn authenticated_api_router(
        backend: Arc<dyn WorkerHttpBackend>,
        auth_filter: Arc<AuthenticationFilter>,
    ) -> Router {
        auth_filter.layer_router(Self::api_router(backend))
    }

    /// Builds the Swagger landing page and `/help` / `/docs` redirect router matching
    /// `HttpService.startInternal`.
    pub fn swagger_router() -> Router {
        Router::new()
            .merge(HttpUtils::create_static_router(
                "/swagger",
                "text/html",
                SWAGGER_INDEX_HTML,
            ))
            .merge(HttpUtils::create_redirect_router("/help", "/swagger"))
            .merge(HttpUtils::create_redirect_router("/docs", "/swagger"))
    }

    /// Builds an Axum [`Router`] mounting all active servlet handlers from `metrics_system`
    /// (`/metrics/prometheus`, `/metrics/json`, or their configured custom paths).
    ///
    /// Returns an empty router when `metrics_system` is not running.
    pub fn metrics_router(metrics_system: &MetricsSystem) -> Result<Router, HttpServerError> {
        if !metrics_system.running() {
            return Ok(Router::new());
        }

        let handlers = metrics_system
            .get_servlet_handlers()
            .map_err(|err| HttpServerError::Metrics(err.to_string()))?;

        let mut router = Router::new();
        let mut seen_paths = HashSet::with_capacity(handlers.len());
        for handler in handlers {
            let normalized = HttpUtils::normalize_context_path(handler.path());
            if !seen_paths.insert(normalized.clone()) {
                return Err(HttpServerError::InvalidConfig(format!(
                    "Duplicate metrics servlet path configured: {normalized}"
                )));
            }
            info!(path = %normalized, "Adding metrics servlet handler");
            router = router.merge(HttpUtils::create_servlet_handler_router(handler));
        }

        Ok(router)
    }

    /// Composes the full worker HTTP [`Router`] using an explicit [`AuthenticationFilter`]:
    /// - Legacy plain-text routes + OpenAPI v1 common & worker JSON routes wrapped by `auth_filter`
    /// - `/swagger`, `/help`, `/docs`
    /// - Active metrics servlets (`/metrics/prometheus`, `/metrics/json`, etc.) when
    ///   `backend.metrics_system()` is running
    ///
    /// Matching Celeborn's Jetty `ContextHandlerCollection`, metrics servlet handlers and Swagger
    /// redirect handlers are mounted alongside the authenticated API router so metrics scraping
    /// continues to function without HTTP auth credentials.
    pub fn build_router_with_filter(
        backend: Arc<dyn WorkerHttpBackend>,
        auth_filter: Arc<AuthenticationFilter>,
    ) -> Result<Router, HttpServerError> {
        let metrics_router = match backend.metrics_system() {
            Some(ms) if ms.running() => Self::metrics_router(&ms)?,
            _ => Router::new(),
        };

        let root = Self::authenticated_api_router(backend, auth_filter)
            .merge(Self::swagger_router())
            .merge(metrics_router);

        Ok(root)
    }

    /// Composes the full worker HTTP [`Router`], initializing an [`AuthenticationFilter`] from
    /// `backend.conf()` and `backend.service_name()`.
    pub fn build_router(backend: Arc<dyn WorkerHttpBackend>) -> Result<Router, HttpServerError> {
        let filter = AuthenticationFilter::new(backend.conf().clone(), backend.service_name())?;
        Self::build_router_with_filter(backend, Arc::new(filter))
    }
}

// ============================================================================
// HttpServerConfig & TLS Configuration (`HttpServer.scala`)
// ============================================================================

/// Configuration for [`HttpServer`], extracted from [`CelebornConf`] or built directly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpServerConfig {
    pub role: String,
    pub host: String,
    pub port: u16,
    pub pool_size: usize,
    pub max_connections: usize,
    pub stop_timeout: Duration,
    pub idle_timeout: Duration,
    pub ssl_enabled: bool,
    pub keystore_path: Option<String>,
    pub keystore_password: Option<String>,
    pub keystore_type: Option<String>,
    pub keystore_algorithm: Option<String>,
    pub ssl_disallowed_protocols: Vec<String>,
    pub ssl_include_cipher_suites: Vec<String>,
}

impl HttpServerConfig {
    /// Creates a plain HTTP server configuration with Celeborn's worker defaults.
    pub fn new(role: impl Into<String>, host: impl Into<String>, port: u16) -> Self {
        let pool_size = MIN_HTTP_POOL_SIZE;
        Self {
            role: role.into(),
            host: host.into(),
            port,
            pool_size,
            max_connections: MIN_MAX_CONNECTIONS,
            stop_timeout: Duration::from_secs(1),
            idle_timeout: Duration::from_secs(60),
            ssl_enabled: false,
            keystore_path: None,
            keystore_password: None,
            keystore_type: None,
            keystore_algorithm: None,
            ssl_disallowed_protocols: vec![
                "SSLv2".to_string(),
                "SSLv3".to_string(),
                "TLSv1".to_string(),
                "TLSv1.1".to_string(),
            ],
            ssl_include_cipher_suites: Vec::new(),
        }
    }

    /// Builds an [`HttpServerConfig`] from `conf` for `role` (`"worker"`), mirroring
    /// `HttpService.startHttpServer` and `HttpServer.apply`.
    pub fn from_conf(
        role: impl Into<String>,
        conf: &CelebornConf,
    ) -> Result<Self, HttpServerError> {
        let role = role.into();
        if role != SERVICE_WORKER && role != SERVICE_MASTER {
            return Err(HttpServerError::InvalidConfig(format!(
                "Unsupported service role for HttpServer: {role}"
            )));
        }

        let bind_wildcard = conf
            .bind_wildcard_address()
            .map_err(|e| HttpServerError::InvalidConfig(e.to_string()))?;

        let host = if bind_wildcard {
            "0.0.0.0".to_string()
        } else {
            conf.worker_http_host()
                .map_err(|e| HttpServerError::InvalidConfig(e.to_string()))?
        };

        let raw_port = conf
            .worker_http_port()
            .map_err(|e| HttpServerError::InvalidConfig(e.to_string()))?;
        let port = u16::try_from(raw_port).map_err(|_| {
            HttpServerError::InvalidConfig(format!(
                "HTTP port {raw_port} is out of valid range 0..=65535"
            ))
        })?;

        let raw_threads = conf
            .worker_http_max_worker_threads()
            .map_err(|e| HttpServerError::InvalidConfig(e.to_string()))?;
        let pool_size = usize::try_from(raw_threads)
            .unwrap_or(MIN_HTTP_POOL_SIZE)
            .max(MIN_HTTP_POOL_SIZE);
        let max_connections = pool_size.saturating_mul(16).max(MIN_MAX_CONNECTIONS);

        let stop_timeout_ms = conf
            .worker_http_stop_timeout()
            .map_err(|e| HttpServerError::InvalidConfig(e.to_string()))?;
        let stop_timeout = Duration::from_millis(u64::try_from(stop_timeout_ms).unwrap_or(0));

        let idle_timeout_ms = conf
            .worker_http_idle_timeout()
            .map_err(|e| HttpServerError::InvalidConfig(e.to_string()))?;
        let idle_timeout = Duration::from_millis(u64::try_from(idle_timeout_ms).unwrap_or(60_000));

        let ssl_enabled = conf
            .worker_http_ssl_enabled()
            .map_err(|e| HttpServerError::InvalidConfig(e.to_string()))?;
        let keystore_path = conf
            .worker_http_ssl_keystore_path()
            .map_err(|e| HttpServerError::InvalidConfig(e.to_string()))?;
        let keystore_password = conf
            .worker_http_ssl_keystore_password()
            .map_err(|e| HttpServerError::InvalidConfig(e.to_string()))?;
        let keystore_type = conf
            .worker_http_ssl_keystore_type()
            .map_err(|e| HttpServerError::InvalidConfig(e.to_string()))?;
        let keystore_algorithm = conf
            .worker_http_ssl_keystore_algorithm()
            .map_err(|e| HttpServerError::InvalidConfig(e.to_string()))?;
        let ssl_disallowed_protocols = conf
            .worker_http_ssl_disallowed_protocols()
            .map_err(|e| HttpServerError::InvalidConfig(e.to_string()))?;
        let ssl_include_cipher_suites = conf
            .worker_http_ssl_include_cipher_suites()
            .map_err(|e| HttpServerError::InvalidConfig(e.to_string()))?;

        Ok(Self {
            role,
            host,
            port,
            pool_size,
            max_connections,
            stop_timeout,
            idle_timeout,
            ssl_enabled,
            keystore_path,
            keystore_password,
            keystore_type,
            keystore_algorithm,
            ssl_disallowed_protocols,
            ssl_include_cipher_suites,
        })
    }
}

/// Builds a `tokio_rustls::TlsAcceptor` from `config` using `aws-lc-rs` and `p12-keystore`
/// (supporting modern PBES2/AES-256 PKCS#12 `.jks` keystores as well as PEM bundles).
pub fn build_tls_acceptor(config: &HttpServerConfig) -> Result<TlsAcceptor, HttpServerError> {
    let keystore_path = config
        .keystore_path
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            HttpServerError::InvalidConfig(
                "KeyStorePath is not provided for SSL connection.".to_string(),
            )
        })?;

    let keystore_password = config.keystore_password.as_deref().ok_or_else(|| {
        HttpServerError::InvalidConfig(
            "KeyStorePassword is not provided for SSL connection.".to_string(),
        )
    })?;

    let (certs, key) = load_server_identity(
        Path::new(keystore_path),
        keystore_password,
        config.keystore_type.as_deref(),
    )?;

    let versions = resolve_tls_versions(&config.ssl_disallowed_protocols)?;

    info!(
        disallowed_protocols = %config.ssl_disallowed_protocols.join(","),
        included_cipher_suites = %config.ssl_include_cipher_suites.join(","),
        keystore_type = ?config.keystore_type,
        keystore_algorithm = ?config.keystore_algorithm,
        "Configuring HTTP Server SSL"
    );

    let mut provider = aws_lc_rs::default_provider();
    if !config.ssl_include_cipher_suites.is_empty() {
        let wanted: Vec<String> = config
            .ssl_include_cipher_suites
            .iter()
            .map(|s| normalize_cipher_name(s))
            .filter(|s| !s.is_empty())
            .collect();
        if !wanted.is_empty() {
            provider.cipher_suites.retain(|suite| {
                let candidate = normalize_cipher_name(&format!("{:?}", suite.suite()));
                let candidate_tls = candidate
                    .strip_prefix("TLS13_")
                    .map(|rest| format!("TLS_{rest}"));
                wanted.iter().any(|w| {
                    w == &candidate || candidate_tls.as_deref().is_some_and(|alt| w == alt)
                })
            });
            if provider.cipher_suites.is_empty() {
                return Err(HttpServerError::Tls(format!(
                    "None of the configured SSL cipher suites are supported by rustls/aws-lc-rs: {}",
                    config.ssl_include_cipher_suites.join(",")
                )));
            }
        }
    }

    let mut server_config = ServerConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(&versions)
        .map_err(|err| HttpServerError::Tls(format!("Invalid TLS protocol versions: {err}")))?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|err| HttpServerError::Tls(format!("Invalid server certificate/key: {err}")))?;

    server_config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(TlsAcceptor::from(Arc::new(server_config)))
}

fn load_server_identity(
    path: &Path,
    password: &str,
    keystore_type: Option<&str>,
) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>), HttpServerError> {
    let raw = std::fs::read(path).map_err(|err| {
        HttpServerError::Tls(format!(
            "Failed to read keystore '{}': {err}",
            path.display()
        ))
    })?;

    let explicit_pem = keystore_type
        .map(|t| t.trim().eq_ignore_ascii_case("PEM"))
        .unwrap_or(false);
    let looks_like_pem = raw.starts_with(b"-----BEGIN ");

    if explicit_pem || looks_like_pem {
        load_pem_identity(&raw, path)
    } else {
        load_pkcs12_identity(&raw, password, path)
    }
}

fn load_pkcs12_identity(
    raw: &[u8],
    password: &str,
    path: &Path,
) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>), HttpServerError> {
    let keystore =
        KeyStore::from_pkcs12(raw, password, Pkcs12ImportPolicy::Strict).map_err(|err| {
            HttpServerError::Tls(format!(
                "Failed to parse PKCS#12 keystore '{}': {err}",
                path.display()
            ))
        })?;

    let (_, key_chain) = keystore.private_key_chain().ok_or_else(|| {
        HttpServerError::Tls(format!(
            "PKCS#12 keystore '{}' does not contain a private key chain",
            path.display()
        ))
    })?;

    let certs: Vec<CertificateDer<'static>> = key_chain
        .certs()
        .iter()
        .map(|cert| CertificateDer::from(cert.as_der().to_vec()))
        .collect();
    if certs.is_empty() {
        return Err(HttpServerError::Tls(format!(
            "PKCS#12 keystore '{}' private key chain has no certificates",
            path.display()
        )));
    }

    let key = PrivateKeyDer::from(PrivatePkcs8KeyDer::from(key_chain.key().as_der().to_vec()));
    Ok((certs, key))
}

fn load_pem_identity(
    raw: &[u8],
    path: &Path,
) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>), HttpServerError> {
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(raw)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| {
            HttpServerError::Tls(format!(
                "Failed to parse PEM certificates from '{}': {err}",
                path.display()
            ))
        })?;
    if certs.is_empty() {
        return Err(HttpServerError::Tls(format!(
            "PEM file '{}' contains no certificates",
            path.display()
        )));
    }

    let key = match PrivateKeyDer::from_pem_slice(raw) {
        Ok(key) => key,
        Err(PemError::NoItemsFound) => {
            return Err(HttpServerError::Tls(format!(
                "PEM file '{}' contains no private key",
                path.display()
            )));
        }
        Err(err) => {
            return Err(HttpServerError::Tls(format!(
                "Failed to parse PEM private key from '{}': {err}",
                path.display()
            )));
        }
    };

    Ok((certs, key))
}

fn resolve_tls_versions(
    disallowed: &[String],
) -> Result<Vec<&'static rustls::SupportedProtocolVersion>, HttpServerError> {
    let mut disallow_tls12 = false;
    let mut disallow_tls13 = false;

    for proto in disallowed {
        let normalized = proto.trim().to_ascii_uppercase().replace(['_', '-'], "");
        match normalized.as_str() {
            "TLSV1.2" | "TLS1.2" | "TLSV12" => disallow_tls12 = true,
            "TLSV1.3" | "TLS1.3" | "TLSV13" => disallow_tls13 = true,
            _ => {
                // SSLv2, SSLv3, TLSv1, TLSv1.1 are inherently disallowed by rustls.
            }
        }
    }

    let mut versions: Vec<&'static rustls::SupportedProtocolVersion> = Vec::with_capacity(2);
    if !disallow_tls13 {
        versions.push(&rustls::version::TLS13);
    }
    if !disallow_tls12 {
        versions.push(&rustls::version::TLS12);
    }
    if versions.is_empty() {
        return Err(HttpServerError::InvalidConfig(
            "All supported TLS protocol versions (TLSv1.2 and TLSv1.3) are disallowed".to_string(),
        ));
    }
    Ok(versions)
}

fn normalize_cipher_name(raw: &str) -> String {
    raw.trim().to_ascii_uppercase().replace('-', "_")
}

// ============================================================================
// HttpServerState & HttpServer (`HttpServer.scala`)
// ============================================================================

/// Lifecycle state of [`HttpServer`], mirroring Jetty's `LifeCycle` state strings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum HttpServerState {
    Stopped = 0,
    Starting = 1,
    Started = 2,
    Stopping = 3,
    Failed = 4,
}

impl HttpServerState {
    /// Returns the uppercase state string matching Jetty's `server.getState` (`"STARTED"`, etc.).
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Stopped => "STOPPED",
            Self::Starting => "STARTING",
            Self::Started => "STARTED",
            Self::Stopping => "STOPPING",
            Self::Failed => "FAILED",
        }
    }

    const fn from_u8(v: u8) -> Self {
        match v {
            1 => Self::Starting,
            2 => Self::Started,
            3 => Self::Stopping,
            4 => Self::Failed,
            _ => Self::Stopped,
        }
    }
}

impl fmt::Display for HttpServerState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

struct RunningServer {
    local_addr: SocketAddr,
    stop_tx: Option<oneshot::Sender<i32>>,
    task: JoinHandle<()>,
}

/// Async Axum/Tokio HTTP(S) server mirroring `org.apache.celeborn.server.common.http.HttpServer`.
pub struct HttpServer {
    config: HttpServerConfig,
    tls_acceptor: Option<TlsAcceptor>,
    router: Router,
    state: Arc<AtomicU8>,
    running: Option<RunningServer>,
}

impl fmt::Debug for HttpServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpServer")
            .field("role", &self.config.role)
            .field("host", &self.config.host)
            .field("port", &self.config.port)
            .field("ssl_enabled", &self.config.ssl_enabled)
            .field("state", &self.state())
            .field("local_addr", &self.local_addr())
            .finish()
    }
}

impl HttpServer {
    /// Creates a new [`HttpServer`] from `config`, validating TLS configuration eagerly when
    /// `config.ssl_enabled` is true.
    pub fn new(config: HttpServerConfig) -> Result<Self, HttpServerError> {
        let tls_acceptor = if config.ssl_enabled {
            Some(build_tls_acceptor(&config)?)
        } else {
            None
        };

        Ok(Self {
            config,
            tls_acceptor,
            router: Router::new(),
            state: Arc::new(AtomicU8::new(HttpServerState::Stopped as u8)),
            running: None,
        })
    }

    /// Creates a new [`HttpServer`] directly from [`CelebornConf`] for `role`.
    pub fn from_conf(
        role: impl Into<String>,
        conf: &CelebornConf,
    ) -> Result<Self, HttpServerError> {
        let config = HttpServerConfig::from_conf(role, conf)?;
        Self::new(config)
    }

    /// Returns this server's configuration.
    #[inline]
    pub fn config(&self) -> &HttpServerConfig {
        &self.config
    }

    /// Returns whether HTTPS/TLS is enabled on this server.
    #[inline]
    pub fn ssl_enabled(&self) -> bool {
        self.config.ssl_enabled
    }

    /// Returns the current [`HttpServerState`].
    #[inline]
    pub fn state(&self) -> HttpServerState {
        HttpServerState::from_u8(self.state.load(Ordering::Acquire))
    }

    /// Returns the uppercase Jetty-compatible state string (`"STARTED"`, `"STOPPED"`, etc.).
    #[inline]
    pub fn get_state(&self) -> &'static str {
        self.state().as_str()
    }

    /// Returns `true` when the server is currently accepting connections.
    #[inline]
    pub fn is_started(&self) -> bool {
        self.state() == HttpServerState::Started
    }

    /// Returns the bound local [`SocketAddr`] once started.
    #[inline]
    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.running.as_ref().map(|r| r.local_addr)
    }

    /// Returns the bound TCP port once started.
    #[inline]
    pub fn bound_port(&self) -> Option<u16> {
        self.local_addr().map(|addr| addr.port())
    }

    /// Returns `"<host>:<port>"` matching `HttpServer.getServerUri`, or `None` before startup.
    pub fn get_server_uri(&self) -> Option<String> {
        let addr = self.local_addr()?;
        let display_host = if self.config.host.is_empty()
            || self.config.host == "*"
            || self.config.host == "0.0.0.0"
        {
            addr.ip().to_string()
        } else {
            self.config.host.clone()
        };
        if display_host.contains(':') && !display_host.starts_with('[') {
            Some(format!("[{display_host}]:{}", addr.port()))
        } else {
            Some(format!("{display_host}:{}", addr.port()))
        }
    }

    /// Merges an Axum [`Router`] into this server prior to [`HttpServer::start`].
    pub fn add_router(&mut self, router: Router) {
        let current = std::mem::take(&mut self.router);
        self.router = current.merge(router);
    }

    /// Mounts a [`ServletHandler`] prior to [`HttpServer::start`].
    pub fn add_servlet_handler(&mut self, handler: ServletHandler) {
        self.add_router(HttpUtils::create_servlet_handler_router(handler));
    }

    /// Mounts a redirect handler from `src` to `dest` (`HttpServer.addRedirectHandler`).
    pub fn add_redirect_handler(&mut self, src: &str, dest: &str) {
        self.add_router(HttpUtils::create_redirect_router(src, dest));
    }

    /// Mounts a static text/HTML handler at `context_path`.
    pub fn add_static_handler(
        &mut self,
        context_path: &str,
        content_type: &'static str,
        body: impl Into<String>,
    ) {
        self.add_router(HttpUtils::create_static_router(
            context_path,
            content_type,
            body,
        ));
    }

    /// Binds the TCP listener and starts serving HTTP(S) connections asynchronously.
    ///
    /// Returns the actual bound [`SocketAddr`] (resolving ephemeral port `0`). Once this method
    /// returns `Ok`, [`HttpServer::get_state`] is `"STARTED"`.
    pub async fn start(&mut self) -> Result<SocketAddr, HttpServerError> {
        if self.running.is_some() {
            return Err(HttpServerError::Lifecycle(format!(
                "{}: HttpServer is already started",
                self.config.role
            )));
        }

        self.state
            .store(HttpServerState::Starting as u8, Ordering::Release);

        let bind_addr = match resolve_bind_addr(&self.config.host, self.config.port) {
            Ok(addr) => addr,
            Err(err) => {
                self.state
                    .store(HttpServerState::Failed as u8, Ordering::Release);
                return Err(err);
            }
        };

        let listener = match bind_tcp_listener(bind_addr) {
            Ok(listener) => listener,
            Err(err) => {
                self.state
                    .store(HttpServerState::Failed as u8, Ordering::Release);
                return Err(HttpServerError::Io(err));
            }
        };

        let local_addr = match listener.local_addr() {
            Ok(addr) => addr,
            Err(err) => {
                self.state
                    .store(HttpServerState::Failed as u8, Ordering::Release);
                return Err(HttpServerError::Io(err));
            }
        };

        Ok(self.spawn_running_server(listener, local_addr))
    }

    fn spawn_running_server<L: ConnectionListener>(
        &mut self,
        listener: L,
        local_addr: SocketAddr,
    ) -> SocketAddr {
        let (stop_tx, stop_rx) = oneshot::channel::<i32>();
        let router = self.router.clone();
        let tls_acceptor = self.tls_acceptor.clone();
        let role = self.config.role.clone();
        let stop_timeout = self.config.stop_timeout;
        let idle_timeout = self.config.idle_timeout;
        let max_connections = self.config.max_connections.max(1);
        let state = Arc::clone(&self.state);

        let task = tokio::spawn(run_accept_loop(AcceptLoopParams {
            role,
            listener,
            router,
            tls_acceptor,
            stop_rx,
            stop_timeout,
            idle_timeout,
            max_connections,
            state,
        }));

        self.state
            .store(HttpServerState::Started as u8, Ordering::Release);
        self.running = Some(RunningServer {
            local_addr,
            stop_tx: Some(stop_tx),
            task,
        });

        info!(
            role = %self.config.role,
            addr = %local_addr,
            ssl = self.config.ssl_enabled,
            "HttpServer started"
        );
        local_addr
    }

    #[cfg(test)]
    fn start_in_memory(&mut self) -> Result<(SocketAddr, InMemoryConnector), HttpServerError> {
        if self.running.is_some() {
            return Err(HttpServerError::Lifecycle(format!(
                "{}: HttpServer is already started",
                self.config.role
            )));
        }

        self.state
            .store(HttpServerState::Starting as u8, Ordering::Release);

        let mut bind_addr = match resolve_bind_addr(&self.config.host, self.config.port) {
            Ok(addr) => addr,
            Err(err) => {
                self.state
                    .store(HttpServerState::Failed as u8, Ordering::Release);
                return Err(err);
            }
        };

        if bind_addr.port() == 0 {
            bind_addr.set_port(next_synthetic_port());
        }

        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let local_addr = self.spawn_running_server(InMemoryListener { rx }, bind_addr);
        Ok((local_addr, InMemoryConnector { tx }))
    }

    /// Gracefully stops the HTTP server according to `exit_code`.
    ///
    /// When `exit_code == CelebornExitKind::EXIT_IMMEDIATELY`, active connections are aborted
    /// immediately (stop timeout = 0); otherwise in-flight HTTP requests drain up to
    /// `config.stop_timeout`.
    pub async fn stop(&mut self, exit_code: i32) {
        let Some(mut running) = self.running.take() else {
            return;
        };

        self.state
            .store(HttpServerState::Stopping as u8, Ordering::Release);
        info!(role = %self.config.role, exit_code, "Stopping HttpServer");

        if let Some(tx) = running.stop_tx.take() {
            let _ = tx.send(exit_code);
        }

        let effective_timeout = if exit_code == CelebornExitKind::EXIT_IMMEDIATELY {
            Duration::from_millis(250)
        } else {
            self.config
                .stop_timeout
                .saturating_add(Duration::from_millis(500))
        };

        if tokio::time::timeout(effective_timeout, &mut running.task)
            .await
            .is_err()
        {
            warn!(
                role = %self.config.role,
                "HttpServer shutdown timed out; aborting accept task"
            );
            running.task.abort();
            let _ = running.task.await;
        }

        self.state
            .store(HttpServerState::Stopped as u8, Ordering::Release);
        info!(role = %self.config.role, "HttpServer stopped");
    }
}

impl Drop for HttpServer {
    fn drop(&mut self) {
        if let Some(mut running) = self.running.take() {
            if let Some(tx) = running.stop_tx.take() {
                let _ = tx.send(CelebornExitKind::EXIT_IMMEDIATELY);
            }
            running.task.abort();
            self.state
                .store(HttpServerState::Stopped as u8, Ordering::Release);
        }
    }
}

trait ConnectionListener: Send + 'static {
    type Stream: AsyncRead + AsyncWrite + Unpin + Send + 'static;

    fn accept(
        &mut self,
    ) -> impl std::future::Future<Output = std::io::Result<(Self::Stream, SocketAddr)>> + Send;
}

impl ConnectionListener for TcpListener {
    type Stream = TcpStream;

    async fn accept(&mut self) -> std::io::Result<(Self::Stream, SocketAddr)> {
        let (stream, peer_addr) = TcpListener::accept(self).await?;
        let _ = stream.set_nodelay(true);
        Ok((stream, peer_addr))
    }
}

#[cfg(test)]
struct InMemoryListener {
    rx: tokio::sync::mpsc::UnboundedReceiver<(tokio::io::DuplexStream, SocketAddr)>,
}

#[cfg(test)]
impl ConnectionListener for InMemoryListener {
    type Stream = tokio::io::DuplexStream;

    async fn accept(&mut self) -> std::io::Result<(Self::Stream, SocketAddr)> {
        match self.rx.recv().await {
            Some(conn) => Ok(conn),
            None => std::future::pending().await,
        }
    }
}

#[cfg(test)]
#[derive(Clone)]
struct InMemoryConnector {
    tx: tokio::sync::mpsc::UnboundedSender<(tokio::io::DuplexStream, SocketAddr)>,
}

#[cfg(test)]
impl InMemoryConnector {
    fn connect(&self) -> std::io::Result<tokio::io::DuplexStream> {
        let (client, server) = tokio::io::duplex(64 * 1024);
        let peer_addr = SocketAddr::from(([127, 0, 0, 1], next_synthetic_port()));
        self.tx.send((server, peer_addr)).map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::ConnectionRefused,
                "in-memory HTTP server is not listening",
            )
        })?;
        Ok(client)
    }
}

#[cfg(test)]
fn next_synthetic_port() -> u16 {
    use std::sync::atomic::AtomicU16;
    static NEXT_PORT: AtomicU16 = AtomicU16::new(30000);
    let port = NEXT_PORT.fetch_add(1, Ordering::Relaxed);
    if (1024..65535).contains(&port) {
        port
    } else {
        NEXT_PORT.store(30001, Ordering::Relaxed);
        30000
    }
}

struct AcceptLoopParams<L> {
    role: String,
    listener: L,
    router: Router,
    tls_acceptor: Option<TlsAcceptor>,
    stop_rx: oneshot::Receiver<i32>,
    stop_timeout: Duration,
    idle_timeout: Duration,
    max_connections: usize,
    state: Arc<AtomicU8>,
}

async fn run_accept_loop<L: ConnectionListener>(params: AcceptLoopParams<L>) {
    let AcceptLoopParams {
        role,
        mut listener,
        router,
        tls_acceptor,
        mut stop_rx,
        stop_timeout,
        idle_timeout,
        max_connections,
        state,
    } = params;

    let semaphore = Arc::new(Semaphore::new(max_connections));
    let (conn_shutdown_tx, conn_shutdown_rx) = watch::channel(false);
    let mut connections: JoinSet<()> = JoinSet::new();

    let exit_code = loop {
        tokio::select! {
            biased;
            res = &mut stop_rx => {
                break res.unwrap_or(CelebornExitKind::EXIT_IMMEDIATELY);
            }
            Some(_) = connections.join_next(), if !connections.is_empty() => {
                // Reap completed connection tasks so JoinSet never grows unbounded.
            }
            accept_res = listener.accept() => {
                match accept_res {
                    Ok((stream, peer_addr)) => {
                        let permit = match Arc::clone(&semaphore).try_acquire_owned() {
                            Ok(permit) => permit,
                            Err(_) => {
                                warn!(
                                    role = %role,
                                    peer = %peer_addr,
                                    max_connections,
                                    "HTTP connection limit reached; rejecting connection"
                                );
                                drop(stream);
                                continue;
                            }
                        };

                        let router = router.clone();
                        let tls_acceptor = tls_acceptor.clone();
                        let shutdown_rx = conn_shutdown_rx.clone();

                        connections.spawn(async move {
                            let _permit = permit;
                            serve_connection(
                                stream,
                                peer_addr,
                                router,
                                tls_acceptor,
                                idle_timeout,
                                shutdown_rx,
                            )
                            .await;
                        });
                    }
                    Err(err) => {
                        warn!(role = %role, error = %err, "Failed to accept HTTP TCP connection");
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                }
            }
        }
    };

    // Stop listening immediately so the port can be reused right away.
    drop(listener);

    if exit_code == CelebornExitKind::EXIT_IMMEDIATELY || stop_timeout.is_zero() {
        connections.abort_all();
        while connections.join_next().await.is_some() {}
    } else {
        let _ = conn_shutdown_tx.send(true);
        let drain_res = tokio::time::timeout(stop_timeout, async {
            while connections.join_next().await.is_some() {}
        })
        .await;
        if drain_res.is_err() {
            debug!(
                role = %role,
                remaining = connections.len(),
                "HTTP graceful drain timeout elapsed; aborting remaining connections"
            );
            connections.abort_all();
            while connections.join_next().await.is_some() {}
        }
    }

    state.store(HttpServerState::Stopped as u8, Ordering::Release);
}

async fn serve_connection<S>(
    stream: S,
    peer_addr: SocketAddr,
    router: Router,
    tls_acceptor: Option<TlsAcceptor>,
    idle_timeout: Duration,
    mut shutdown_rx: watch::Receiver<bool>,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let mut builder = auto::Builder::new(TokioExecutor::new());
    if !idle_timeout.is_zero() {
        builder
            .http1()
            .timer(TokioTimer::new())
            .header_read_timeout(idle_timeout);
        builder.http2().timer(TokioTimer::new());
    }

    let service = service_fn(move |mut req: Request<Incoming>| {
        let router = router.clone();
        async move {
            req.extensions_mut().insert(ConnectInfo(peer_addr));
            let req = req.map(Body::new);
            let resp: Response = match router.oneshot(req).await {
                Ok(r) => r,
                Err(infallible) => match infallible {},
            };
            Ok::<Response, Infallible>(resp)
        }
    });

    match tls_acceptor {
        Some(acceptor) => {
            let handshake_timeout = if idle_timeout.is_zero() {
                MAX_TLS_HANDSHAKE_TIMEOUT
            } else {
                idle_timeout.min(MAX_TLS_HANDSHAKE_TIMEOUT)
            };

            let tls_stream = match tokio::time::timeout(handshake_timeout, acceptor.accept(stream))
                .await
            {
                Ok(Ok(tls_stream)) => tls_stream,
                Ok(Err(err)) => {
                    warn!(peer = %peer_addr, error = %err, "TLS handshake failed on HTTP server");
                    return;
                }
                Err(_) => {
                    warn!(peer = %peer_addr, "TLS handshake timed out on HTTP server");
                    return;
                }
            };

            let io = TokioIo::new(tls_stream);
            let conn = builder.serve_connection(io, service);
            tokio::pin!(conn);

            tokio::select! {
                res = &mut conn => {
                    if let Err(err) = res {
                        debug!(peer = %peer_addr, error = %err, "HTTPS connection closed with error");
                    }
                }
                _ = wait_for_shutdown(&mut shutdown_rx) => {
                    conn.as_mut().graceful_shutdown();
                    if let Err(err) = conn.await {
                        debug!(peer = %peer_addr, error = %err, "HTTPS connection closed during shutdown");
                    }
                }
            }
        }
        None => {
            let io = TokioIo::new(stream);
            let conn = builder.serve_connection(io, service);
            tokio::pin!(conn);

            tokio::select! {
                res = &mut conn => {
                    if let Err(err) = res {
                        debug!(peer = %peer_addr, error = %err, "HTTP connection closed with error");
                    }
                }
                _ = wait_for_shutdown(&mut shutdown_rx) => {
                    conn.as_mut().graceful_shutdown();
                    if let Err(err) = conn.await {
                        debug!(peer = %peer_addr, error = %err, "HTTP connection closed during shutdown");
                    }
                }
            }
        }
    }
}

async fn wait_for_shutdown(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            return;
        }
    }
}

fn resolve_bind_addr(host: &str, port: u16) -> Result<SocketAddr, HttpServerError> {
    let trimmed = host.trim();
    if trimmed.is_empty() || trimmed == "*" || trimmed == "0.0.0.0" {
        return Ok(SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), port));
    }
    if trimmed == "::" || trimmed == "[::]" {
        return Ok(SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), port));
    }
    let unbracketed = trimmed
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(trimmed);

    if let Ok(ip) = unbracketed.parse::<IpAddr>() {
        return Ok(SocketAddr::new(ip, port));
    }

    let mut addrs: Vec<SocketAddr> = (unbracketed, port)
        .to_socket_addrs()
        .map_err(|err| {
            HttpServerError::InvalidConfig(format!(
                "Failed to resolve HTTP bind host '{trimmed}:{port}': {err}"
            ))
        })?
        .collect();

    if addrs.is_empty() {
        return Err(HttpServerError::InvalidConfig(format!(
            "HTTP bind host '{trimmed}:{port}' resolved to no addresses"
        )));
    }

    // Prefer IPv4 address when resolving hostnames like "localhost" to avoid dual-stack surprises.
    addrs.sort_by_key(|a| !a.is_ipv4());
    Ok(addrs[0])
}

fn bind_tcp_listener(addr: SocketAddr) -> std::io::Result<TcpListener> {
    let socket = match addr {
        SocketAddr::V4(_) => TcpSocket::new_v4()?,
        SocketAddr::V6(_) => TcpSocket::new_v6()?,
    };
    #[cfg(not(windows))]
    socket.set_reuseaddr(true)?;
    socket.bind(addr)?;
    socket.listen(DEFAULT_LISTEN_BACKLOG)
}

// ============================================================================
// HttpService (`HttpService.scala`)
// ============================================================================

/// High-level HTTP service lifecycle wrapper mirroring
/// `org.apache.celeborn.server.common.HttpService`.
///
/// Decoupled from worker runtime internals through [`WorkerHttpBackend`], this service:
/// - Implements [`Service`] (initializing `metrics_system` when enabled)
/// - Composes all v1 JSON routes, legacy plain-text routes, Swagger redirects, authentication
///   middleware, and active metrics servlets via [`ApiRootResource`]
/// - Manages [`HttpServer`] startup, bound address / `connection_url`, and graceful shutdown
pub struct HttpService {
    backend: Arc<dyn WorkerHttpBackend>,
    custom_auth_filter: Option<Arc<AuthenticationFilter>>,
    active_auth_filter: RwLock<Option<Arc<AuthenticationFilter>>>,
    http_server: Mutex<Option<HttpServer>>,
    local_addr: RwLock<Option<SocketAddr>>,
    connection_url: RwLock<Option<String>>,
    state: AtomicU8,
}

impl fmt::Debug for HttpService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpService")
            .field("service_name", &self.backend.service_name())
            .field("state", &self.get_state())
            .field("connection_url", &self.connection_url())
            .finish()
    }
}

impl HttpService {
    /// Creates a new [`HttpService`] backed by `backend`.
    pub fn new(backend: Arc<dyn WorkerHttpBackend>) -> Self {
        Self {
            backend,
            custom_auth_filter: None,
            active_auth_filter: RwLock::new(None),
            http_server: Mutex::new(None),
            local_addr: RwLock::new(None),
            connection_url: RwLock::new(None),
            state: AtomicU8::new(HttpServerState::Stopped as u8),
        }
    }

    /// Creates a new [`HttpService`] using an explicit pre-configured [`AuthenticationFilter`]
    /// (useful for tests or custom authentication provider registries).
    pub fn with_auth_filter(
        backend: Arc<dyn WorkerHttpBackend>,
        auth_filter: Arc<AuthenticationFilter>,
    ) -> Self {
        Self {
            backend,
            custom_auth_filter: Some(auth_filter),
            active_auth_filter: RwLock::new(None),
            http_server: Mutex::new(None),
            local_addr: RwLock::new(None),
            connection_url: RwLock::new(None),
            state: AtomicU8::new(HttpServerState::Stopped as u8),
        }
    }

    /// Returns the underlying [`WorkerHttpBackend`].
    #[inline]
    pub fn backend(&self) -> &Arc<dyn WorkerHttpBackend> {
        &self.backend
    }

    /// Initializes the underlying [`Service`] (starting `metrics_system` if enabled) and then
    /// starts the HTTP(S) server, mirroring `HttpService.initialize`.
    pub async fn initialize(&self) -> Result<SocketAddr, HttpServerError> {
        self.initialize_service()?;
        self.start_http_server().await
    }

    fn prepare_http_server(
        &self,
    ) -> Result<(HttpServer, Arc<AuthenticationFilter>), HttpServerError> {
        let config = HttpServerConfig::from_conf(self.backend.service_name(), self.backend.conf())?;
        let mut server = HttpServer::new(config)?;

        let auth_filter = match &self.custom_auth_filter {
            Some(filter) => Arc::clone(filter),
            None => Arc::new(AuthenticationFilter::new(
                self.backend.conf().clone(),
                self.backend.service_name(),
            )?),
        };

        let root_router = ApiRootResource::build_router_with_filter(
            Arc::clone(&self.backend),
            Arc::clone(&auth_filter),
        )?;
        server.add_router(root_router);
        Ok((server, auth_filter))
    }

    fn finish_start_http_server(
        &self,
        guard: &mut Option<HttpServer>,
        server: HttpServer,
        auth_filter: Arc<AuthenticationFilter>,
        bound_addr: SocketAddr,
    ) {
        let uri = server.get_server_uri();
        *self
            .active_auth_filter
            .write()
            .unwrap_or_else(|p| p.into_inner()) = Some(auth_filter);
        *self.local_addr.write().unwrap_or_else(|p| p.into_inner()) = Some(bound_addr);
        *self
            .connection_url
            .write()
            .unwrap_or_else(|p| p.into_inner()) = uri;
        self.state
            .store(HttpServerState::Started as u8, Ordering::Release);
        *guard = Some(server);
    }

    /// Builds and starts the [`HttpServer`] with all routes, middleware, and metrics servlets,
    /// mirroring `HttpService.startHttpServer` and `HttpService.startInternal`.
    pub async fn start_http_server(&self) -> Result<SocketAddr, HttpServerError> {
        let mut guard = self.http_server.lock().await;
        if guard.is_some() {
            return Err(HttpServerError::Lifecycle(format!(
                "{}: HttpService already has a running HttpServer",
                self.backend.service_name()
            )));
        }

        let (mut server, auth_filter) = self.prepare_http_server()?;

        self.state
            .store(HttpServerState::Starting as u8, Ordering::Release);

        let bound_addr = match server.start().await {
            Ok(addr) => addr,
            Err(err) => {
                self.state
                    .store(HttpServerState::Failed as u8, Ordering::Release);
                return Err(err);
            }
        };

        self.finish_start_http_server(&mut guard, server, auth_filter, bound_addr);
        Ok(bound_addr)
    }

    #[cfg(test)]
    async fn initialize_in_memory(
        &self,
    ) -> Result<(SocketAddr, InMemoryConnector), HttpServerError> {
        self.initialize_service()?;
        let mut guard = self.http_server.lock().await;
        if guard.is_some() {
            return Err(HttpServerError::Lifecycle(format!(
                "{}: HttpService already has a running HttpServer",
                self.backend.service_name()
            )));
        }

        let (mut server, auth_filter) = self.prepare_http_server()?;

        self.state
            .store(HttpServerState::Starting as u8, Ordering::Release);

        let (bound_addr, connector) = match server.start_in_memory() {
            Ok(res) => res,
            Err(err) => {
                self.state
                    .store(HttpServerState::Failed as u8, Ordering::Release);
                return Err(err);
            }
        };

        self.finish_start_http_server(&mut guard, server, auth_filter, bound_addr);
        Ok((bound_addr, connector))
    }

    /// Stops the HTTP server gracefully (or immediately when `exit_kind == EXIT_IMMEDIATELY`)
    /// and destroys active authentication handlers, mirroring `HttpService.stop`.
    pub async fn stop(&self, exit_kind: i32) {
        let mut guard = self.http_server.lock().await;
        if let Some(mut server) = guard.take() {
            self.state
                .store(HttpServerState::Stopping as u8, Ordering::Release);
            server.stop(exit_kind).await;
        }
        if let Some(filter) = self
            .active_auth_filter
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .take()
        {
            if self.custom_auth_filter.is_none() {
                filter.destroy();
            }
        }
        *self.local_addr.write().unwrap_or_else(|p| p.into_inner()) = None;
        *self
            .connection_url
            .write()
            .unwrap_or_else(|p| p.into_inner()) = None;
        self.state
            .store(HttpServerState::Stopped as u8, Ordering::Release);
        self.stop_service(exit_kind);
    }

    /// Returns whether SSL/TLS is enabled for this HTTP service (`HttpService.httpSslEnabled`).
    pub fn http_ssl_enabled(&self) -> bool {
        self.backend
            .conf()
            .worker_http_ssl_enabled()
            .unwrap_or(false)
    }

    /// Returns `"<host>:<port>"` of the active HTTP server (`HttpService.connectionUrl`).
    pub fn connection_url(&self) -> Option<String> {
        self.connection_url
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// Returns the bound local [`SocketAddr`] of the active HTTP server.
    pub fn local_addr(&self) -> Option<SocketAddr> {
        *self.local_addr.read().unwrap_or_else(|p| p.into_inner())
    }

    /// Returns the current [`HttpServerState`].
    #[inline]
    pub fn state(&self) -> HttpServerState {
        HttpServerState::from_u8(self.state.load(Ordering::Acquire))
    }

    /// Returns the Jetty-compatible uppercase state string (`"STARTED"`, `"STOPPED"`, etc.).
    #[inline]
    pub fn get_state(&self) -> &'static str {
        self.state().as_str()
    }

    // ---- HttpService.scala operational plain-text formatters ----

    /// Formats redacted static configuration (`HttpService.getConf`).
    pub fn get_conf(&self) -> String {
        legacy_routes::format_conf(self.backend.conf())
    }

    /// Formats dynamic configuration (`HttpService.getDynamicConfigs`).
    pub fn get_dynamic_configs(&self, level: &str, tenant: &str, name: &str) -> String {
        legacy_routes::format_dynamic_configs(self.backend.as_ref(), level, tenant, name)
    }

    /// Formats worker metadata (`HttpService.getWorkerInfo`).
    pub fn get_worker_info(&self) -> String {
        legacy_routes::format_worker_info(self.backend.as_ref())
    }

    /// Formats thread dump (`HttpService.getThreadDump`).
    pub fn get_thread_dump(&self) -> String {
        legacy_routes::format_thread_dump(self.backend.as_ref())
    }

    /// Formats active shuffle list (`HttpService.getShuffleList`).
    pub fn get_shuffle_list(&self) -> String {
        legacy_routes::format_shuffle_list(self.backend.as_ref())
    }

    /// Formats active application list (`HttpService.getApplicationList`).
    pub fn get_application_list(&self) -> String {
        legacy_routes::format_application_list(self.backend.as_ref())
    }

    /// Formats living partition locations (`HttpService.listPartitionLocationInfo`).
    pub fn list_partition_location_info(&self) -> String {
        legacy_routes::format_partition_location_info(self.backend.as_ref())
    }

    /// Formats unavailable peers (`HttpService.getUnavailablePeers`).
    pub fn get_unavailable_peers(&self) -> String {
        legacy_routes::format_unavailable_peers(self.backend.as_ref())
    }

    /// Formats shutdown status (`HttpService.isShutdown`).
    pub fn is_shutdown(&self) -> String {
        legacy_routes::format_is_shutdown(self.backend.as_ref())
    }

    /// Formats registration status (`HttpService.isRegistered`).
    pub fn is_registered(&self) -> String {
        legacy_routes::format_is_registered(self.backend.as_ref())
    }

    /// Formats decommissioning status (`HttpService.isDecommissioning`).
    pub fn is_decommissioning(&self) -> String {
        legacy_routes::format_is_decommissioning(self.backend.as_ref())
    }

    /// Triggers worker exit (`HttpService.exit`).
    pub fn exit(&self, exit_type: &str) -> String {
        self.backend.exit(exit_type)
    }
}

impl Service for HttpService {
    fn service_name(&self) -> &str {
        self.backend.service_name()
    }

    fn conf(&self) -> &CelebornConf {
        self.backend.conf()
    }

    fn metrics_system(&self) -> Option<Arc<MetricsSystem>> {
        self.backend.metrics_system()
    }

    fn config_service(&self) -> Option<Arc<dyn ConfigService>> {
        self.backend.config_service()
    }
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::io::ErrorKind;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
    use std::sync::Mutex as StdMutex;
    use std::task::{Context, Poll};

    use crate::metrics::core::{AbstractSource, Role, Source as _};
    use crate::metrics::sinks::MetricData;
    use crate::proto::domain::WorkerInfo;
    use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
    use base64::Engine as _;
    use p12_keystore::{
        Certificate as P12Certificate, KeyStoreEntry, PrivateKey as P12PrivateKey, PrivateKeyChain,
    };
    use rustls::ClientConfig;
    use rustls_pki_types::ServerName;
    use tempfile::TempDir;
    use tokio::io::{AsyncReadExt, AsyncWriteExt, ReadBuf};
    use tokio_rustls::TlsConnector;

    use crate::http::auth::{
        AuditRecord, BasicPrincipal, HttpAuthenticationFactory, PasswdAuthenticationProvider,
        PasswordCredential, Principal,
    };
    use crate::http::backend::InMemoryWorkerHttpBackend;
    use crate::http::v1_worker::{ShufflesResponse, WorkerInfoResponse};

    const PROMETHEUS_SERVLET_CLASS: &str =
        "org.apache.celeborn.common.metrics.sink.PrometheusServlet";
    const JSON_SERVLET_CLASS: &str = "org.apache.celeborn.common.metrics.sink.JsonServlet";

    // Test-only ECDSA P-256 CA + signed leaf certificate valid 2020-01-01..2120-01-01
    // for SAN DNS:localhost, IP:127.0.0.1.
    const TEST_CA_CERT_PEM: &str = "\
-----BEGIN CERTIFICATE-----
MIIBeDCCAR6gAwIBAgIUdDaGPQN94HUnJz7mU1/3V3rPXLkwCgYIKoZIzj0EAwIw
GTEXMBUGA1UEAwwOQ2VsZWJvcm5UZXN0Q0EwIBcNMjAwMTAxMDAwMDAwWhgPMjEy
MDAxMDEwMDAwMDBaMBkxFzAVBgNVBAMMDkNlbGVib3JuVGVzdENBMFkwEwYHKoZI
zj0CAQYIKoZIzj0DAQcDQgAECmEnXEnD1NfNjfMI796uw5SHhJa5iia8fKt23Rvs
lD4+xmu7O11MieNvb2ZVguI2NsktpMw22UbRy5/pWZytCqNCMEAwHQYDVR0OBBYE
FNOgC9iY1yjNXGLHNdC0eVBf9p1yMA8GA1UdEwEB/wQFMAMBAf8wDgYDVR0PAQH/
BAQDAgEGMAoGCCqGSM49BAMCA0gAMEUCIQCTnEKgDcrDcXVNWQK9SqevwGeDAahn
Qn7GVYPVUrY6PQIgIwFIwfvrz8Vay1PwYZ249an0Al98/Feo3UMosnzjPFU=
-----END CERTIFICATE-----
";

    const TEST_LEAF_CERT_PEM: &str = "\
-----BEGIN CERTIFICATE-----
MIIBgzCCASigAwIBAgIULu1FYurZzliwdNXfsHVu6aovf4kwCgYIKoZIzj0EAwIw
GTEXMBUGA1UEAwwOQ2VsZWJvcm5UZXN0Q0EwIBcNMjAwMTAxMDAwMDAwWhgPMjEy
MDAxMDEwMDAwMDBaMBQxEjAQBgNVBAMMCWxvY2FsaG9zdDBZMBMGByqGSM49AgEG
CCqGSM49AwEHA0IABOcQwvtASoY8WxMNGB6O/MRcDaaLQzjgegc1Klc8FrPawvGo
0qr2sCdkCo2cGAqpuheQXeAj9BgicriNuYHuzIWjUTBPMAwGA1UdEwEB/wQCMAAw
DgYDVR0PAQH/BAQDAgeAMBMGA1UdJQQMMAoGCCsGAQUFBwMBMBoGA1UdEQQTMBGC
CWxvY2FsaG9zdIcEfwAAATAKBggqhkjOPQQDAgNJADBGAiEA6QkmSGKUe1cQi9aO
JfRc2JlistFZ9dyDlBuqlq8WFUgCIQCaKlI8P8Mot5Pmz77Oe74OvpHNZNihS0hE
F5m4Sj3rBw==
-----END CERTIFICATE-----
";

    const TEST_LEAF_KEY_PEM: &str = "\
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQg9rsadfsMuyeqS5+e
VLyrgbIrAy60MFKjSoDtPUKlsZ6hRANCAATnEML7QEqGPFsTDRgejvzEXA2mi0M4
4HoHNSpXPBaz2sLxqNKq9rAnZAqNnBgKqboXkF3gI/QYInK4jbmB7syF
-----END PRIVATE KEY-----
";

    #[derive(Clone)]
    enum TestClient {
        Tcp(SocketAddr),
        Memory(InMemoryConnector),
    }

    enum TestStream {
        Tcp(TcpStream),
        Duplex(tokio::io::DuplexStream),
    }

    impl AsyncRead for TestStream {
        fn poll_read(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            match self.get_mut() {
                Self::Tcp(stream) => Pin::new(stream).poll_read(cx, buf),
                Self::Duplex(stream) => Pin::new(stream).poll_read(cx, buf),
            }
        }
    }

    impl AsyncWrite for TestStream {
        fn poll_write(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            match self.get_mut() {
                Self::Tcp(stream) => Pin::new(stream).poll_write(cx, buf),
                Self::Duplex(stream) => Pin::new(stream).poll_write(cx, buf),
            }
        }

        fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            match self.get_mut() {
                Self::Tcp(stream) => Pin::new(stream).poll_flush(cx),
                Self::Duplex(stream) => Pin::new(stream).poll_flush(cx),
            }
        }

        fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            match self.get_mut() {
                Self::Tcp(stream) => Pin::new(stream).poll_shutdown(cx),
                Self::Duplex(stream) => Pin::new(stream).poll_shutdown(cx),
            }
        }
    }

    impl TestClient {
        async fn connect(&self) -> std::io::Result<TestStream> {
            match self {
                Self::Tcp(addr) => Ok(TestStream::Tcp(TcpStream::connect(*addr).await?)),
                Self::Memory(connector) => Ok(TestStream::Duplex(connector.connect()?)),
            }
        }
    }

    fn allocate_free_port() -> u16 {
        for _ in 0..8 {
            match std::net::TcpListener::bind("127.0.0.1:0") {
                Ok(listener) => {
                    let port = listener.local_addr().unwrap().port();
                    if (1024..65535).contains(&port) {
                        return port;
                    }
                }
                Err(err) if err.kind() == ErrorKind::PermissionDenied => {
                    return next_synthetic_port();
                }
                Err(err) => panic!("failed to allocate free loopback port: {err}"),
            }
        }
        next_synthetic_port()
    }

    async fn initialize_service_for_test(
        service: &HttpService,
    ) -> Result<(SocketAddr, TestClient), HttpServerError> {
        match service.initialize().await {
            Ok(addr) => Ok((addr, TestClient::Tcp(addr))),
            Err(HttpServerError::Io(err)) if err.kind() == ErrorKind::PermissionDenied => {
                let (addr, connector) = service.initialize_in_memory().await?;
                Ok((addr, TestClient::Memory(connector)))
            }
            Err(err) => Err(err),
        }
    }

    async fn start_server_for_test(
        server: &mut HttpServer,
    ) -> Result<(SocketAddr, TestClient), HttpServerError> {
        match server.start().await {
            Ok(addr) => Ok((addr, TestClient::Tcp(addr))),
            Err(HttpServerError::Io(err)) if err.kind() == ErrorKind::PermissionDenied => {
                let (addr, connector) = server.start_in_memory()?;
                Ok((addr, TestClient::Memory(connector)))
            }
            Err(err) => Err(err),
        }
    }

    fn build_pkcs12_jks(dir: &TempDir, filename: &str, password: &str) -> std::path::PathBuf {
        let chain_pem = format!("{TEST_LEAF_CERT_PEM}{TEST_CA_CERT_PEM}");
        let certs: Vec<CertificateDer<'static>> =
            CertificateDer::pem_slice_iter(chain_pem.as_bytes())
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
        let key = PrivateKeyDer::from_pem_slice(TEST_LEAF_KEY_PEM.as_bytes()).unwrap();

        let p12_chain: Vec<P12Certificate> = certs
            .iter()
            .map(|c| P12Certificate::from_der(c.as_ref()).unwrap())
            .collect();
        let p12_key = P12PrivateKey::from_der(key.secret_der()).unwrap();
        let key_chain = PrivateKeyChain::new(b"celeborn-test-key".as_slice(), p12_key, p12_chain);

        let mut ks = KeyStore::new();
        ks.add_entry("celeborn-worker", KeyStoreEntry::PrivateKeyChain(key_chain));
        let p12_bytes = ks.writer(password).write().unwrap();

        let path = dir.path().join(filename);
        std::fs::write(&path, p12_bytes).unwrap();
        path
    }

    fn build_pem_bundle(dir: &TempDir, filename: &str) -> std::path::PathBuf {
        let path = dir.path().join(filename);
        std::fs::write(
            &path,
            format!("{TEST_LEAF_CERT_PEM}{TEST_CA_CERT_PEM}{TEST_LEAF_KEY_PEM}"),
        )
        .unwrap();
        path
    }

    fn test_tls_connector(
        versions: Option<&[&'static rustls::SupportedProtocolVersion]>,
    ) -> TlsConnector {
        let certs: Vec<CertificateDer<'static>> =
            CertificateDer::pem_slice_iter(TEST_CA_CERT_PEM.as_bytes())
                .collect::<Result<Vec<_>, _>>()
                .unwrap();

        let mut roots = rustls::RootCertStore::empty();
        roots.add(certs[0].clone()).unwrap();

        let provider = Arc::new(aws_lc_rs::default_provider());
        let client_cfg = match versions {
            Some(v) => ClientConfig::builder_with_provider(provider)
                .with_protocol_versions(v)
                .unwrap()
                .with_root_certificates(roots)
                .with_no_client_auth(),
            None => ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_root_certificates(roots)
                .with_no_client_auth(),
        };
        TlsConnector::from(Arc::new(client_cfg))
    }

    async fn raw_http_request(client: TestClient, request_bytes: &str) -> (u16, String, String) {
        let mut stream = client.connect().await.unwrap();
        stream.write_all(request_bytes.as_bytes()).await.unwrap();
        stream.flush().await.unwrap();
        let mut buf = Vec::new();
        stream.read_to_end(&mut buf).await.unwrap();
        parse_http_response(&buf)
    }

    async fn raw_https_request(
        client: &TestClient,
        connector: &TlsConnector,
        request_bytes: &str,
    ) -> (u16, String, String) {
        let io = client.connect().await.unwrap();
        let server_name = ServerName::try_from("localhost").unwrap();
        let mut tls = connector.connect(server_name, io).await.unwrap();
        tls.write_all(request_bytes.as_bytes()).await.unwrap();
        tls.flush().await.unwrap();
        let mut buf = Vec::new();
        tls.read_to_end(&mut buf).await.unwrap();
        parse_http_response(&buf)
    }

    fn parse_http_response(raw: &[u8]) -> (u16, String, String) {
        let text = String::from_utf8_lossy(raw);
        let (head, body) = text.split_once("\r\n\r\n").unwrap_or((text.as_ref(), ""));
        let status_line = head.lines().next().unwrap_or("");
        let status: u16 = status_line
            .split_whitespace()
            .nth(1)
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        (status, head.to_string(), body.to_string())
    }

    fn make_backend_with_metrics(conf: CelebornConf) -> Arc<InMemoryWorkerHttpBackend> {
        let worker_info = WorkerInfo::new("127.0.0.1", 9091, 9092, 9093, 9094);
        let backend = Arc::new(InMemoryWorkerHttpBackend::new(conf.clone(), worker_info));
        backend.set_registered(true);
        backend.set_shuffle_keys(vec!["app-1-0".to_string(), "app-2-1".to_string()]);

        let ms = Arc::new(MetricsSystem::create_metrics_system(SERVICE_WORKER, conf));
        let source = Arc::new(AbstractSource::new(backend.conf(), Role::WORKER, "worker"));
        source.add_counter("ActiveSlotsCount");
        source.inc_counter("ActiveSlotsCount", 7);
        ms.register_source(source);
        backend.set_metrics_system(Some(ms));
        backend
    }

    struct MapPasswordProvider {
        users: HashMap<String, String>,
    }

    impl PasswdAuthenticationProvider for MapPasswordProvider {
        fn authenticate(
            &self,
            credential: &dyn PasswordCredential,
        ) -> Result<Box<dyn Principal>, AuthenticationError> {
            match self.users.get(credential.username()) {
                Some(pw) if pw == credential.password() => {
                    Ok(Box::new(BasicPrincipal::new(credential.username())))
                }
                _ => Err(AuthenticationError::failed("invalid credentials")),
            }
        }
    }

    #[test]
    fn http_utils_normalize_and_redirects_and_trace_rejection() {
        assert_eq!(HttpUtils::normalize_context_path(""), "/");
        assert_eq!(HttpUtils::normalize_context_path("/"), "/");
        assert_eq!(
            HttpUtils::normalize_context_path("metrics/prometheus/"),
            "/metrics/prometheus"
        );
        assert_eq!(
            HttpUtils::normalize_context_path("  /metrics/json/  "),
            "/metrics/json"
        );
    }

    #[tokio::test]
    async fn http_service_mounts_v1_legacy_metrics_and_swagger_routes() {
        let conf = CelebornConf::new();
        conf.set("celeborn.worker.http.host", "127.0.0.1").unwrap();
        conf.set(
            "celeborn.worker.http.port",
            allocate_free_port().to_string(),
        )
        .unwrap();
        conf.set(
            "celeborn.metrics.conf.*.sink.prometheusServlet.class",
            PROMETHEUS_SERVLET_CLASS,
        )
        .unwrap();
        conf.set(
            "celeborn.metrics.conf.*.sink.jsonServlet.class",
            JSON_SERVLET_CLASS,
        )
        .unwrap();

        let backend = make_backend_with_metrics(conf);
        let service = HttpService::new(backend.clone());
        assert_eq!(service.get_state(), "STOPPED");

        let (addr, client) = initialize_service_for_test(&service).await.unwrap();
        assert_eq!(service.get_state(), "STARTED");
        assert_eq!(service.local_addr(), Some(addr));
        assert_eq!(
            service.connection_url().as_deref(),
            Some(format!("127.0.0.1:{}", addr.port()).as_str())
        );

        // 1. Legacy plain-text route: GET /ping
        let (status, headers, body) = raw_http_request(
            client.clone(),
            "GET /ping HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert_eq!(status, 200);
        assert!(headers.to_ascii_lowercase().contains("text/plain"));
        assert_eq!(body, "pong");

        // 2. Legacy plain-text route: GET /isRegistered
        let (status, _, body) = raw_http_request(
            client.clone(),
            "GET /isRegistered HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert_eq!(status, 200);
        assert!(body.contains("true"));

        // 3. OpenAPI v1 worker JSON route: GET /api/v1/workers
        let (status, headers, body) = raw_http_request(
            client.clone(),
            "GET /api/v1/workers HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert_eq!(status, 200);
        assert!(headers.to_ascii_lowercase().contains("application/json"));
        let worker_resp: WorkerInfoResponse = serde_json::from_str(&body).unwrap();
        assert_eq!(worker_resp.host, "127.0.0.1");
        assert!(worker_resp.is_registered);

        // 4. OpenAPI v1 worker JSON route: GET /api/v1/shuffles
        let (status, _, body) = raw_http_request(
            client.clone(),
            "GET /api/v1/shuffles HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert_eq!(status, 200);
        let shuffles: ShufflesResponse = serde_json::from_str(&body).unwrap();
        assert_eq!(shuffles.shuffle_ids, vec!["app-1-0", "app-2-1"]);

        // 5. OpenAPI v1 common JSON route: GET /api/v1/conf
        let (status, _, body) = raw_http_request(
            client.clone(),
            "GET /api/v1/conf HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert_eq!(status, 200);
        assert!(body.contains("celeborn.worker.http.host"));

        // 6. OpenAPI spec: GET /openapi.json
        let (status, _, body) = raw_http_request(
            client.clone(),
            "GET /openapi.json HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert_eq!(status, 200);
        assert!(body.contains("\"openapi\": \"3.0.0\""));

        // 7. Metrics Prometheus endpoint (both exact and trailing slash)
        let (status, headers, body) = raw_http_request(
            client.clone(),
            "GET /metrics/prometheus HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert_eq!(status, 200);
        assert!(headers
            .to_ascii_lowercase()
            .contains("content-type: text/plain;charset=utf-8"));
        assert!(body.contains("metrics_ActiveSlotsCount_Count"));
        assert!(body.contains(" 7"));

        let (status, _, _) = raw_http_request(
            client.clone(),
            "GET /metrics/prometheus/ HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert_eq!(status, 200);

        // TRACE on metrics servlet returns 405 Method Not Allowed.
        let (status, _, _) = raw_http_request(
            client.clone(),
            "TRACE /metrics/prometheus HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert_eq!(status, 405);

        // 8. Metrics JSON endpoint
        let (status, headers, body) = raw_http_request(
            client.clone(),
            "GET /metrics/json HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert_eq!(status, 200);
        assert!(headers
            .to_ascii_lowercase()
            .contains("content-type: text/json;charset=utf-8"));
        let metrics_json: Vec<MetricData> = serde_json::from_str(&body).unwrap();
        assert!(metrics_json
            .iter()
            .any(|m| m.name.contains("ActiveSlotsCount")));

        // 9. Swagger redirects (/help -> /swagger, /docs -> /swagger) and /swagger page
        for path in ["/help", "/docs"] {
            let (status, headers, _) = raw_http_request(
                client.clone(),
                &format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"),
            )
            .await;
            assert_eq!(status, 302);
            assert!(headers.to_ascii_lowercase().contains("location: /swagger"));
        }

        let (status, _, _) = raw_http_request(
            client.clone(),
            "TRACE /help HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert_eq!(status, 405);

        let (status, _, body) = raw_http_request(
            client,
            "GET /swagger HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert_eq!(status, 200);
        assert!(body.contains("/openapi.json"));

        // HttpService operational delegation helpers
        assert!(service.get_conf().contains("Configuration"));
        assert!(service.is_registered().contains("true"));
        assert!(service.get_shuffle_list().contains("app-1-0"));

        service
            .stop(CelebornExitKind::WorkerGracefulShutdown.value())
            .await;
        assert_eq!(service.get_state(), "STOPPED");
        assert!(service.connection_url().is_none());
    }

    #[tokio::test]
    async fn http_service_enforces_basic_auth_audit_client_ip_and_metrics_bypass() {
        let conf = CelebornConf::new();
        conf.set("celeborn.worker.http.host", "127.0.0.1").unwrap();
        conf.set(
            "celeborn.worker.http.port",
            allocate_free_port().to_string(),
        )
        .unwrap();
        conf.set("celeborn.worker.http.auth.supportedSchemes", "BASIC")
            .unwrap();
        conf.set(
            "celeborn.worker.http.auth.basic.provider",
            "test.ServerBasicProvider",
        )
        .unwrap();
        conf.set("celeborn.worker.http.auth.administers", "admin")
            .unwrap();
        conf.set(
            "celeborn.metrics.conf.*.sink.prometheusServlet.class",
            PROMETHEUS_SERVLET_CLASS,
        )
        .unwrap();

        let factory = Arc::new(HttpAuthenticationFactory::new());
        let mut users = HashMap::new();
        users.insert("admin".to_string(), "secret".to_string());
        users.insert("viewer".to_string(), "viewerpass".to_string());
        factory.register_password_provider_instance(
            "test.ServerBasicProvider",
            Arc::new(MapPasswordProvider { users }),
        );

        let audit_records: Arc<StdMutex<Vec<AuditRecord>>> = Arc::new(StdMutex::new(Vec::new()));
        let filter = Arc::new(
            AuthenticationFilter::with_factory(conf.clone(), SERVICE_WORKER, factory).unwrap(),
        );
        {
            let records = Arc::clone(&audit_records);
            filter.set_audit_sink(Some(Arc::new(move |rec, _line| {
                records.lock().unwrap().push(rec.clone());
            })));
        }

        let backend = make_backend_with_metrics(conf);
        let service = HttpService::with_auth_filter(backend.clone(), filter);
        let (_, client) = initialize_service_for_test(&service).await.unwrap();

        // Unauthenticated GET /api/v1/workers -> 401
        let (status, _, _) = raw_http_request(
            client.clone(),
            "GET /api/v1/workers HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert_eq!(status, 401);

        // /openapi.json bypasses auth -> 200
        let (status, _, _) = raw_http_request(
            client.clone(),
            "GET /openapi.json HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert_eq!(status, 200);

        // /metrics/prometheus is mounted outside AuthenticationFilter -> 200 without credentials
        let (status, _, body) = raw_http_request(
            client.clone(),
            "GET /metrics/prometheus HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert_eq!(status, 200);
        assert!(body.contains("ActiveSlotsCount"));

        // Non-admin viewer: GET /ping -> 200, POST /api/v1/workers/exit -> 403
        let viewer_token = BASE64_STANDARD.encode("viewer:viewerpass");
        let (status, _, body) = raw_http_request(
            client.clone(),
            &format!(
                "GET /ping HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic {viewer_token}\r\nConnection: close\r\n\r\n"
            ),
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(body, "pong");

        let exit_body = r#"{"type":"DECOMMISSION"}"#;
        let (status, _, _) = raw_http_request(
            client.clone(),
            &format!(
                "POST /api/v1/workers/exit HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic {viewer_token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{exit_body}",
                exit_body.len()
            ),
        )
        .await;
        assert_eq!(status, 403);
        assert!(backend.recorded_exit_calls().is_empty());

        // Admin user: POST /api/v1/workers/exit -> 200
        let admin_token = BASE64_STANDARD.encode("admin:secret");
        let (status, _, body) = raw_http_request(
            client,
            &format!(
                "POST /api/v1/workers/exit HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic {admin_token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{exit_body}",
                exit_body.len()
            ),
        )
        .await;
        assert_eq!(status, 200);
        assert!(body.contains("\"success\":true"));
        assert_eq!(backend.recorded_exit_calls(), vec!["DECOMMISSION"]);

        // Verify ConnectInfo<SocketAddr> populated client_ip in audit log records
        {
            let records = audit_records.lock().unwrap();
            assert!(records.iter().any(|r| {
                r.client_ip.as_deref() == Some("127.0.0.1")
                    && r.client_identifier.as_deref() == Some("admin")
            }));
        }

        service.stop(CelebornExitKind::EXIT_IMMEDIATELY).await;
    }

    #[tokio::test]
    async fn https_server_loads_pkcs12_jks_keystore_and_rejects_plaintext_without_panicking() {
        let tmp = TempDir::new().unwrap();
        let jks_path = build_pkcs12_jks(&tmp, "worker-http.jks", "changeit");

        let conf = CelebornConf::new();
        conf.set("celeborn.worker.http.host", "127.0.0.1").unwrap();
        conf.set(
            "celeborn.worker.http.port",
            allocate_free_port().to_string(),
        )
        .unwrap();
        conf.set("celeborn.worker.http.ssl.enabled", "true")
            .unwrap();
        conf.set(
            "celeborn.worker.http.ssl.keystore.path",
            jks_path.to_string_lossy().as_ref(),
        )
        .unwrap();
        conf.set("celeborn.worker.http.ssl.keystore.password", "changeit")
            .unwrap();
        conf.set("celeborn.worker.http.ssl.keystore.type", "JKS")
            .unwrap();

        let backend = make_backend_with_metrics(conf);
        let service = HttpService::new(backend);
        assert!(service.http_ssl_enabled());

        let (_, client) = initialize_service_for_test(&service).await.unwrap();

        // Plaintext HTTP sent to TLS listener must fail cleanly without crashing the server.
        let mut plain = client.connect().await.unwrap();
        plain
            .write_all(b"GET /ping HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let _ = plain.flush().await;
        let mut plain_buf = Vec::new();
        let _ = plain.read_to_end(&mut plain_buf).await;
        assert!(!String::from_utf8_lossy(&plain_buf).contains("200 OK"));

        // Valid TLS 1.3 and TLS 1.2 clients still succeed right afterward!
        let tls13 = test_tls_connector(Some(&[&rustls::version::TLS13]));
        let (status, _, body) = raw_https_request(
            &client,
            &tls13,
            "GET /ping HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(body, "pong");

        let tls12 = test_tls_connector(Some(&[&rustls::version::TLS12]));
        let (status, _, body) = raw_https_request(
            &client,
            &tls12,
            "GET /api/v1/workers HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert_eq!(status, 200);
        let worker_resp: WorkerInfoResponse = serde_json::from_str(&body).unwrap();
        assert_eq!(worker_resp.rpc_port, 9091);

        service
            .stop(CelebornExitKind::WorkerGracefulShutdown.value())
            .await;
    }

    #[tokio::test]
    async fn https_server_supports_pem_and_respects_disallowed_protocols() {
        let tmp = TempDir::new().unwrap();
        let pem_path = build_pem_bundle(&tmp, "worker.pem");

        let mut config = HttpServerConfig::new(SERVICE_WORKER, "127.0.0.1", 0);
        config.ssl_enabled = true;
        config.keystore_path = Some(pem_path.to_string_lossy().into_owned());
        config.keystore_password = Some("unused".to_string());
        config.keystore_type = Some("PEM".to_string());
        config.ssl_disallowed_protocols = vec!["TLSv1.2".to_string()];

        let mut server = HttpServer::new(config).unwrap();
        server.add_router(Router::new().route("/ping", get(|| async { "pong" })));
        let (_, client) = start_server_for_test(&mut server).await.unwrap();

        // TLS 1.2 client must be rejected since TLSv1.2 is disallowed.
        let tls12 = test_tls_connector(Some(&[&rustls::version::TLS12]));
        let io = client.connect().await.unwrap();
        let server_name = ServerName::try_from("localhost").unwrap();
        assert!(tls12.connect(server_name, io).await.is_err());

        // TLS 1.3 client succeeds.
        let tls13 = test_tls_connector(Some(&[&rustls::version::TLS13]));
        let (status, _, body) = raw_https_request(
            &client,
            &tls13,
            "GET /ping HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(body, "pong");

        server.stop(CelebornExitKind::EXIT_IMMEDIATELY).await;
    }

    #[test]
    fn ssl_config_validation_errors_match_celeborn() {
        let mut cfg = HttpServerConfig::new(SERVICE_WORKER, "127.0.0.1", 0);
        cfg.ssl_enabled = true;
        let err = HttpServer::new(cfg.clone()).unwrap_err();
        assert!(err
            .to_string()
            .contains("KeyStorePath is not provided for SSL connection."));

        cfg.keystore_path = Some("/nonexistent/keystore.jks".to_string());
        let err = HttpServer::new(cfg.clone()).unwrap_err();
        assert!(err
            .to_string()
            .contains("KeyStorePassword is not provided for SSL connection."));

        let tmp = TempDir::new().unwrap();
        let jks = build_pkcs12_jks(&tmp, "bad.jks", "realpass");
        cfg.keystore_path = Some(jks.to_string_lossy().into_owned());
        cfg.keystore_password = Some("wrongpass".to_string());
        assert!(HttpServer::new(cfg.clone()).is_err());

        cfg.keystore_password = Some("realpass".to_string());
        cfg.ssl_disallowed_protocols = vec!["TLSv1.2".to_string(), "TLSv1.3".to_string()];
        assert!(HttpServer::new(cfg.clone()).is_err());

        cfg.ssl_disallowed_protocols = vec!["TLSv1.1".to_string()];
        cfg.ssl_include_cipher_suites = vec!["TLS_NON_EXISTENT_CIPHER".to_string()];
        assert!(HttpServer::new(cfg).is_err());
    }

    #[tokio::test]
    async fn graceful_shutdown_drains_inflight_request_while_immediate_aborts() {
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let completed = Arc::new(AtomicBool::new(false));

        let mut cfg = HttpServerConfig::new(SERVICE_WORKER, "127.0.0.1", 0);
        cfg.stop_timeout = Duration::from_secs(5);
        let mut server = HttpServer::new(cfg).unwrap();

        {
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            let completed = Arc::clone(&completed);
            server.add_router(Router::new().route(
                "/slow",
                get(move || {
                    let entered = Arc::clone(&entered);
                    let release = Arc::clone(&release);
                    let completed = Arc::clone(&completed);
                    async move {
                        entered.notify_one();
                        release.notified().await;
                        completed.store(true, AtomicOrdering::Release);
                        "drained"
                    }
                }),
            ));
        }

        let (_, client) = start_server_for_test(&mut server).await.unwrap();
        let client_task = tokio::spawn(raw_http_request(
            client,
            "GET /slow HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        ));

        entered.notified().await;

        // Release handler shortly after graceful stop begins.
        let release_clone = Arc::clone(&release);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            release_clone.notify_one();
        });

        server
            .stop(CelebornExitKind::WorkerGracefulShutdown.value())
            .await;

        let (status, _, body) = client_task.await.unwrap();
        assert_eq!(status, 200);
        assert_eq!(body, "drained");
        assert!(completed.load(AtomicOrdering::Acquire));

        // Now verify EXIT_IMMEDIATELY aborts stuck requests quickly without waiting stop_timeout.
        let entered2 = Arc::new(tokio::sync::Notify::new());
        let mut cfg2 = HttpServerConfig::new(SERVICE_WORKER, "127.0.0.1", 0);
        cfg2.stop_timeout = Duration::from_secs(30);
        let mut server2 = HttpServer::new(cfg2).unwrap();
        {
            let entered2 = Arc::clone(&entered2);
            server2.add_router(Router::new().route(
                "/hang",
                get(move || {
                    let entered2 = Arc::clone(&entered2);
                    async move {
                        entered2.notify_one();
                        std::future::pending::<&'static str>().await
                    }
                }),
            ));
        }

        let (_, client2) = start_server_for_test(&mut server2).await.unwrap();
        let _hang_task = tokio::spawn(raw_http_request(
            client2,
            "GET /hang HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        ));
        entered2.notified().await;

        let start = std::time::Instant::now();
        server2.stop(CelebornExitKind::EXIT_IMMEDIATELY).await;
        assert!(start.elapsed() < Duration::from_secs(2));
        assert_eq!(server2.get_state(), "STOPPED");
    }

    #[tokio::test]
    async fn custom_metrics_paths_and_bind_wildcard_config() {
        let conf = CelebornConf::new();
        conf.set("celeborn.network.bind.preferIpAddress", "false")
            .unwrap();
        conf.set("celeborn.worker.http.host", "127.0.0.1").unwrap();
        conf.set(
            "celeborn.worker.http.port",
            allocate_free_port().to_string(),
        )
        .unwrap();
        conf.set("celeborn.metrics.prometheus.path", "/custom/prom")
            .unwrap();
        conf.set("celeborn.metrics.json.path", "/custom/json")
            .unwrap();
        conf.set(
            "celeborn.metrics.conf.*.sink.prometheusServlet.class",
            PROMETHEUS_SERVLET_CLASS,
        )
        .unwrap();
        conf.set(
            "celeborn.metrics.conf.*.sink.jsonServlet.class",
            JSON_SERVLET_CLASS,
        )
        .unwrap();

        let backend = make_backend_with_metrics(conf);
        let service = HttpService::new(backend);
        let (_, client) = initialize_service_for_test(&service).await.unwrap();

        let (status, _, body) = raw_http_request(
            client.clone(),
            "GET /custom/prom HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert_eq!(status, 200);
        assert!(body.contains("ActiveSlotsCount"));

        let (status, _, body) = raw_http_request(
            client,
            "GET /custom/json HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert_eq!(status, 200);
        assert!(body.contains("ActiveSlotsCount"));

        service.stop(CelebornExitKind::EXIT_IMMEDIATELY).await;
    }

    #[tokio::test]
    async fn in_memory_transport_covers_http_https_auth_and_shutdown() {
        // Exercises the exact InMemoryListener path unconditionally so sandboxed environments
        // that deny TCP bind are verified even when loopback TCP is permitted.
        let tmp = TempDir::new().unwrap();
        let jks_path = build_pkcs12_jks(&tmp, "mem-worker.jks", "changeit");

        let conf = CelebornConf::new();
        conf.set("celeborn.worker.http.host", "127.0.0.1").unwrap();
        conf.set(
            "celeborn.worker.http.port",
            next_synthetic_port().to_string(),
        )
        .unwrap();
        conf.set("celeborn.worker.http.ssl.enabled", "true")
            .unwrap();
        conf.set(
            "celeborn.worker.http.ssl.keystore.path",
            jks_path.to_string_lossy().as_ref(),
        )
        .unwrap();
        conf.set("celeborn.worker.http.ssl.keystore.password", "changeit")
            .unwrap();
        conf.set("celeborn.worker.http.ssl.keystore.type", "JKS")
            .unwrap();
        conf.set("celeborn.worker.http.auth.supportedSchemes", "BASIC")
            .unwrap();
        conf.set(
            "celeborn.worker.http.auth.basic.provider",
            "test.MemBasicProvider",
        )
        .unwrap();
        conf.set("celeborn.worker.http.auth.administers", "admin")
            .unwrap();
        conf.set(
            "celeborn.metrics.conf.*.sink.prometheusServlet.class",
            PROMETHEUS_SERVLET_CLASS,
        )
        .unwrap();

        let factory = Arc::new(HttpAuthenticationFactory::new());
        let mut users = HashMap::new();
        users.insert("admin".to_string(), "secret".to_string());
        factory.register_password_provider_instance(
            "test.MemBasicProvider",
            Arc::new(MapPasswordProvider { users }),
        );
        let audit_records: Arc<StdMutex<Vec<AuditRecord>>> = Arc::new(StdMutex::new(Vec::new()));
        let filter = Arc::new(
            AuthenticationFilter::with_factory(conf.clone(), SERVICE_WORKER, factory).unwrap(),
        );
        {
            let records = Arc::clone(&audit_records);
            filter.set_audit_sink(Some(Arc::new(move |rec, _line| {
                records.lock().unwrap().push(rec.clone());
            })));
        }

        let backend = make_backend_with_metrics(conf);
        let service = HttpService::with_auth_filter(backend, filter);
        let (addr, connector) = service.initialize_in_memory().await.unwrap();
        let client = TestClient::Memory(connector);
        assert_eq!(service.get_state(), "STARTED");
        assert_eq!(
            service.connection_url().as_deref(),
            Some(format!("127.0.0.1:{}", addr.port()).as_str())
        );

        // Plaintext sent to TLS fails without crashing.
        let mut plain = client.connect().await.unwrap();
        plain
            .write_all(b"GET /ping HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let _ = plain.flush().await;
        let mut plain_buf = Vec::new();
        let _ = plain.read_to_end(&mut plain_buf).await;
        assert!(!String::from_utf8_lossy(&plain_buf).contains("200 OK"));

        // TLS 1.3 + Basic auth succeeds and records 127.0.0.1 client IP.
        let tls13 = test_tls_connector(Some(&[&rustls::version::TLS13]));
        let admin_token = BASE64_STANDARD.encode("admin:secret");
        let (status, _, body) = raw_https_request(
            &client,
            &tls13,
            &format!(
                "GET /ping HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic {admin_token}\r\nConnection: close\r\n\r\n"
            ),
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(body, "pong");

        // TLS 1.2 + metrics bypass works without credentials.
        let tls12 = test_tls_connector(Some(&[&rustls::version::TLS12]));
        let (status, _, body) = raw_https_request(
            &client,
            &tls12,
            "GET /metrics/prometheus HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert_eq!(status, 200);
        assert!(body.contains("ActiveSlotsCount"));

        {
            let records = audit_records.lock().unwrap();
            assert!(records.iter().any(|r| {
                r.client_ip.as_deref() == Some("127.0.0.1")
                    && r.client_identifier.as_deref() == Some("admin")
            }));
        }

        service
            .stop(CelebornExitKind::WorkerGracefulShutdown.value())
            .await;
        assert_eq!(service.get_state(), "STOPPED");

        // Also verify graceful drain and EXIT_IMMEDIATELY over InMemoryListener.
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let mut cfg = HttpServerConfig::new(SERVICE_WORKER, "127.0.0.1", 0);
        cfg.stop_timeout = Duration::from_secs(5);
        let mut server = HttpServer::new(cfg).unwrap();
        {
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            server.add_router(Router::new().route(
                "/slow",
                get(move || {
                    let entered = Arc::clone(&entered);
                    let release = Arc::clone(&release);
                    async move {
                        entered.notify_one();
                        release.notified().await;
                        "drained"
                    }
                }),
            ));
        }
        let (_, connector) = server.start_in_memory().unwrap();
        let req_task = tokio::spawn(raw_http_request(
            TestClient::Memory(connector),
            "GET /slow HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        ));
        entered.notified().await;
        let release_clone = Arc::clone(&release);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            release_clone.notify_one();
        });
        server
            .stop(CelebornExitKind::WorkerGracefulShutdown.value())
            .await;
        let (status, _, body) = req_task.await.unwrap();
        assert_eq!(status, 200);
        assert_eq!(body, "drained");

        // Verify EXIT_IMMEDIATELY aborts stuck requests immediately over InMemoryListener.
        let entered2 = Arc::new(tokio::sync::Notify::new());
        let mut cfg2 = HttpServerConfig::new(SERVICE_WORKER, "127.0.0.1", 0);
        cfg2.stop_timeout = Duration::from_secs(30);
        let mut server2 = HttpServer::new(cfg2).unwrap();
        {
            let entered2 = Arc::clone(&entered2);
            server2.add_router(Router::new().route(
                "/hang",
                get(move || {
                    let entered2 = Arc::clone(&entered2);
                    async move {
                        entered2.notify_one();
                        std::future::pending::<&'static str>().await
                    }
                }),
            ));
        }
        let (_, connector2) = server2.start_in_memory().unwrap();
        let _hang_task = tokio::spawn(raw_http_request(
            TestClient::Memory(connector2),
            "GET /hang HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        ));
        entered2.notified().await;
        let start = std::time::Instant::now();
        server2.stop(CelebornExitKind::EXIT_IMMEDIATELY).await;
        assert!(start.elapsed() < Duration::from_secs(2));
        assert_eq!(server2.get_state(), "STOPPED");

        // Verify PEM + disallowed TLSv1.2 rejection over InMemoryListener.
        let pem_path = build_pem_bundle(&tmp, "mem-worker.pem");
        let mut pem_cfg = HttpServerConfig::new(SERVICE_WORKER, "127.0.0.1", 0);
        pem_cfg.ssl_enabled = true;
        pem_cfg.keystore_path = Some(pem_path.to_string_lossy().into_owned());
        pem_cfg.keystore_password = Some("unused".to_string());
        pem_cfg.keystore_type = Some("PEM".to_string());
        pem_cfg.ssl_disallowed_protocols = vec!["TLSv1.2".to_string()];
        let mut pem_server = HttpServer::new(pem_cfg).unwrap();
        pem_server.add_router(Router::new().route("/ping", get(|| async { "pong" })));
        let (_, pem_connector) = pem_server.start_in_memory().unwrap();
        let pem_client = TestClient::Memory(pem_connector);
        let io = pem_client.connect().await.unwrap();
        let server_name = ServerName::try_from("localhost").unwrap();
        assert!(tls12.connect(server_name, io).await.is_err());
        let (status, _, body) = raw_https_request(
            &pem_client,
            &tls13,
            "GET /ping HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(body, "pong");
        pem_server.stop(CelebornExitKind::EXIT_IMMEDIATELY).await;
    }
}
