//! Core RPC address types, endpoint/environment traits, call contexts, and SASL security contexts.
//!
//! Mirrors Apache Celeborn 0.7.0 `org.apache.celeborn.common.rpc`:
//! - [`RpcAddress`] (`RpcAddress.scala`)
//! - [`RpcEndpointAddress`] (`RpcEndpointAddress.scala`)
//! - [`RpcCallContext`] (`RpcCallContext.scala`)
//! - [`RpcEndpoint`] and [`ThreadSafeRpcEndpoint`] (`RpcEndpoint.scala`)
//! - [`RpcEndpointRef`] (`RpcEndpointRef.scala`)
//! - [`RpcEnv`], [`RpcEnvConfig`], [`RpcEnvFactory`], and [`RpcEnvFileServer`] (`RpcEnv.scala`)
//! - [`RpcSecurityContext`], [`ClientSaslContext`], [`ServerSaslContext`], [`RegistrationInfo`],
//!   and their builders (`RpcSecurityContext.scala` and `RegistrationInfo.java`)

use std::fmt;
use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::path::Path;
use std::pin::Pin;
use std::str::FromStr;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;

use celeborn_common::conf::CelebornConf;
use celeborn_common::error::{CelebornError, Result, RpcTimeout};
use celeborn_common::utils::Utils;
use celeborn_metrics::sources::RpcSource;
use celeborn_metrics::AbstractSource;
use celeborn_proto::domain::TransportModuleConstants;
use celeborn_proto::TransportMessage;
use celeborn_transport::sasl::{SaslCredentials, SecretRegistry};

use crate::java_serde::RpcWireMessage;

/// Boxed `Send` future used by object-safe async RPC traits.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

// ============================================================================
// RpcAddress
// ============================================================================

/// Address for an RPC environment, consisting of a hostname/IP and TCP port.
///
/// Mirrors `org.apache.celeborn.common.rpc.RpcAddress`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RpcAddress {
    pub host: String,
    pub port: i32,
}

impl RpcAddress {
    /// Creates a new [`RpcAddress`] from `host` and `port`.
    pub fn new(host: impl Into<String>, port: i32) -> Self {
        Self {
            host: host.into(),
            port,
        }
    }

    /// Creates an [`RpcAddress`] from a [`SocketAddr`], bracketing IPv6 addresses.
    pub fn from_socket_addr(addr: SocketAddr) -> Self {
        let host = match addr.ip() {
            IpAddr::V4(v4) => v4.to_string(),
            IpAddr::V6(v6) => format!("[{v6}]"),
        };
        Self {
            host,
            port: i32::from(addr.port()),
        }
    }

    /// Returns the hostname or IP string.
    #[inline]
    pub fn host(&self) -> &str {
        &self.host
    }

    /// Returns the port number.
    #[inline]
    pub const fn port(&self) -> i32 {
        self.port
    }

    /// Returns the port validated as a `u16`.
    pub fn port_u16(&self) -> Result<u16> {
        u16::try_from(self.port).map_err(|_| {
            CelebornError::invalid_config(format!(
                "Invalid TCP port in RpcAddress {}: {}",
                self, self.port
            ))
        })
    }

    /// Returns `"host:port"`.
    pub fn host_port(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }

    /// Returns `"celeborn://host:port"`.
    pub fn to_celeborn_url(&self) -> String {
        format!("celeborn://{}", self.host_port())
    }

    /// Parses `"host:port"` (including bracketed IPv6 `"[::1]:9097"`).
    ///
    /// Mirrors `RpcAddress.fromHostAndPort`.
    pub fn from_host_and_port(host_and_port: &str) -> Result<Self> {
        let (host, port) = Utils::parse_host_port(host_and_port)?;
        Ok(Self { host, port })
    }

    /// Parses a generic URI string (`"<scheme>://[userinfo@]<host>[:<port>][...]"`) and extracts
    /// `(host, port)`, matching `RpcAddress.fromURIString` (`new java.net.URI(uri)`).
    ///
    /// When the URI omits a port, `port` is `-1` (matching `java.net.URI.getPort()`).
    pub fn from_uri_string(uri: &str) -> Result<Self> {
        let (scheme, rest) = uri
            .split_once("://")
            .ok_or_else(|| CelebornError::invalid_config(format!("Invalid URI string: {uri}")))?;

        if !is_valid_uri_scheme(scheme) {
            return Err(CelebornError::invalid_config(format!(
                "Invalid URI scheme in: {uri}"
            )));
        }

        // Authority runs up to the first '/', '?', or '#'.
        let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
        let authority = &rest[..authority_end];
        if authority.is_empty() {
            return Err(CelebornError::invalid_config(format!(
                "Missing authority in URI: {uri}"
            )));
        }

        // Strip optional userinfo (`user@host:port`).
        let host_port = match authority.rfind('@') {
            Some(at_idx) => &authority[at_idx + 1..],
            None => authority,
        };
        if host_port.is_empty() {
            return Err(CelebornError::invalid_config(format!(
                "Missing host in URI: {uri}"
            )));
        }

        let (host, port) = if host_port.starts_with('[') {
            let close_idx = host_port.find(']').ok_or_else(|| {
                CelebornError::invalid_config(format!("Unclosed IPv6 literal in URI: {uri}"))
            })?;
            let host = &host_port[..=close_idx];
            if host.len() <= 2 {
                return Err(CelebornError::invalid_config(format!(
                    "Empty IPv6 host in URI: {uri}"
                )));
            }
            let tail = &host_port[close_idx + 1..];
            if tail.is_empty() {
                (host.to_string(), -1)
            } else if let Some(port_str) = tail.strip_prefix(':') {
                let port = parse_uri_port(port_str, uri)?;
                (host.to_string(), port)
            } else {
                return Err(CelebornError::invalid_config(format!(
                    "Invalid authority after IPv6 host in URI: {uri}"
                )));
            }
        } else if let Some(colon_idx) = host_port.rfind(':') {
            let host = &host_port[..colon_idx];
            if host.is_empty() || host.contains(':') {
                return Err(CelebornError::invalid_config(format!(
                    "Invalid host in URI: {uri}"
                )));
            }
            let port_str = &host_port[colon_idx + 1..];
            let port = parse_uri_port(port_str, uri)?;
            (host.to_string(), port)
        } else {
            (host_port.to_string(), -1)
        };

        Ok(Self { host, port })
    }

    /// Parses `"celeborn://host:port"`, mirroring `RpcAddress.fromCelebornURL`.
    pub fn from_celeborn_url(celeborn_url: &str) -> Result<Self> {
        let (host, port) = Utils::extract_host_port_from_celeborn_url(celeborn_url)?;
        Ok(Self { host, port })
    }
}

fn is_valid_uri_scheme(scheme: &str) -> bool {
    let mut chars = scheme.chars();
    match chars.next() {
        Some(first) if first.is_ascii_alphabetic() => {
            chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
        }
        _ => false,
    }
}

fn parse_uri_port(port_str: &str, full_uri: &str) -> Result<i32> {
    if port_str.is_empty() {
        return Err(CelebornError::invalid_config(format!(
            "Empty port in URI: {full_uri}"
        )));
    }
    let port: i32 = port_str.parse().map_err(|_| {
        CelebornError::invalid_config(format!("Invalid port '{port_str}' in URI: {full_uri}"))
    })?;
    if port < 0 {
        return Err(CelebornError::invalid_config(format!(
            "Negative port '{port}' in URI: {full_uri}"
        )));
    }
    Ok(port)
}

impl fmt::Display for RpcAddress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.host, self.port)
    }
}

impl From<SocketAddr> for RpcAddress {
    fn from(addr: SocketAddr) -> Self {
        Self::from_socket_addr(addr)
    }
}

impl FromStr for RpcAddress {
    type Err = CelebornError;

    fn from_str(s: &str) -> Result<Self> {
        if s.starts_with("celeborn://") {
            Self::from_celeborn_url(s)
        } else {
            Self::from_host_and_port(s)
        }
    }
}

// ============================================================================
// RpcEndpointAddress
// ============================================================================

/// Address identifier for a named RPC endpoint.
///
/// `rpc_address` may be `None`, in which case the endpoint lives in a client-only
/// `NettyRpcEnv` and can only be reached over the originating client connection.
///
/// Mirrors `org.apache.celeborn.common.rpc.RpcEndpointAddress`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RpcEndpointAddress {
    /// Socket address of the endpoint, or `None` for a client-only endpoint.
    pub rpc_address: Option<RpcAddress>,
    /// Registered name of the endpoint (e.g. `"MasterEndpoint"`, `"WorkerEndpoint"`).
    pub name: String,
}

impl RpcEndpointAddress {
    /// Creates an [`RpcEndpointAddress`] from an optional [`RpcAddress`] and endpoint `name`.
    pub fn new(rpc_address: Option<RpcAddress>, name: impl Into<String>) -> Self {
        Self {
            rpc_address,
            name: name.into(),
        }
    }

    /// Creates an [`RpcEndpointAddress`] bound to a specific [`RpcAddress`].
    pub fn from_address(rpc_address: RpcAddress, name: impl Into<String>) -> Self {
        Self {
            rpc_address: Some(rpc_address),
            name: name.into(),
        }
    }

    /// Creates an [`RpcEndpointAddress`] from `(host, port, name)`.
    pub fn from_host_port(host: impl Into<String>, port: i32, name: impl Into<String>) -> Self {
        Self {
            rpc_address: Some(RpcAddress::new(host, port)),
            name: name.into(),
        }
    }

    /// Creates a client-only [`RpcEndpointAddress`] with `rpc_address = None`.
    pub fn client_only(name: impl Into<String>) -> Self {
        Self {
            rpc_address: None,
            name: name.into(),
        }
    }

    /// Parses `"celeborn://<name>@<host>:<port>"`, mirroring `RpcEndpointAddress(celebornUrl)`.
    pub fn from_celeborn_url(celeborn_url: &str) -> Result<Self> {
        let (host, port, name) = Utils::extract_host_port_name_from_celeborn_url(celeborn_url)?;
        Ok(Self::from_host_port(host, port, name))
    }

    /// Returns the socket address of the endpoint, if any.
    #[inline]
    pub fn rpc_address(&self) -> Option<&RpcAddress> {
        self.rpc_address.as_ref()
    }

    /// Returns the endpoint name.
    #[inline]
    pub fn name(&self) -> &str {
        &self.name
    }
}

impl fmt::Display for RpcEndpointAddress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.rpc_address {
            Some(addr) => write!(f, "celeborn://{}@{}:{}", self.name, addr.host, addr.port),
            None => write!(f, "celeborn-client://{}", self.name),
        }
    }
}

impl FromStr for RpcEndpointAddress {
    type Err = CelebornError;

    fn from_str(s: &str) -> Result<Self> {
        Self::from_celeborn_url(s)
    }
}

// ============================================================================
// RpcCallContext
// ============================================================================

/// Thread-safe callback passed to [`RpcEndpoint::receive_and_reply`] to deliver a reply or failure.
///
/// Mirrors `org.apache.celeborn.common.rpc.RpcCallContext` together with the authenticated
/// `client_id` view exposed by `RemoteNettyRpcCallContext` for cross-application authorization.
pub trait RpcCallContext: Send + Sync {
    /// Sends a response message back to the caller.
    fn reply(&self, response: RpcWireMessage);

    /// Reports a failure back to the caller.
    fn send_failure(&self, error: CelebornError);

    /// Returns the sender's RPC address, or `None` when sent from a client-only `RpcEnv`.
    fn sender_address(&self) -> Option<RpcAddress>;

    /// Returns the SASL-authenticated application/client identifier bound to the remote
    /// transport connection, or `None` for local calls or unauthenticated connections.
    fn client_id(&self) -> Option<String> {
        None
    }

    /// Convenience helper to reply with a [`TransportMessage`].
    fn reply_transport(&self, message: TransportMessage) {
        self.reply(RpcWireMessage::TransportMessage(message));
    }

    /// Verifies that a SASL-authenticated caller is authorized for `app_id`, matching
    /// `RpcEndpoint.checkAuth(context, appId)`.
    ///
    /// When `client_id()` is `None` (local call or authentication disabled), this succeeds.
    /// When `client_id()` is `Some(id)` and `id != app_id`, returns a [`CelebornError::Runtime`]
    /// with the exact Celeborn authorization error message.
    fn check_auth(&self, app_id: &str) -> Result<()> {
        if let Some(client_id) = self.client_id() {
            if client_id != app_id {
                return Err(CelebornError::runtime(format!(
                    "Client for {client_id} not authorized for application {app_id}."
                )));
            }
        }
        Ok(())
    }
}

// ============================================================================
// RpcEndpoint & ThreadSafeRpcEndpoint
// ============================================================================

/// An RPC endpoint defining lifecycle callbacks and message handlers.
///
/// The lifecycle of an endpoint is strictly:
/// `constructor -> on_start -> receive* / receive_and_reply* -> on_stop`.
///
/// By default (`is_thread_safe() == false`), `receive` and `receive_and_reply` may be invoked
/// concurrently across worker threads. Return `true` from [`Self::is_thread_safe`] (or implement
/// [`ThreadSafeRpcEndpoint`] / wrap in [`ThreadSafeEndpointWrapper`]) for strictly serialized
/// message processing.
///
/// Mirrors `org.apache.celeborn.common.rpc.RpcEndpoint`.
pub trait RpcEndpoint: Send + Sync {
    /// Returns the [`RpcEnv`] that this endpoint is registered to, if attached.
    fn rpc_env(&self) -> Option<Arc<dyn RpcEnv>> {
        None
    }

    /// Returns the registered name of this endpoint, if known.
    fn endpoint_name(&self) -> Option<&str> {
        None
    }

    /// Returns the [`RpcEndpointRef`] of this endpoint while registered with its [`RpcEnv`].
    ///
    /// Mirrors `RpcEndpoint.self`: valid after `on_start` and `None` once `on_stop` begins.
    fn self_ref(&self) -> Option<Arc<dyn RpcEndpointRef>> {
        let env = self.rpc_env()?;
        let name = self.endpoint_name()?;
        env.endpoint_ref(name)
    }

    /// Returns `true` if this endpoint requires strictly sequential message processing
    /// (mirroring `ThreadSafeRpcEndpoint`), or `false` if concurrent dispatch is permitted.
    fn is_thread_safe(&self) -> bool {
        false
    }

    /// Processes a one-way message sent via [`RpcEndpointRef::send`] or [`RpcCallContext::reply`].
    fn receive(&self, _message: RpcWireMessage) -> Result<()> {
        let label = self.endpoint_name().unwrap_or("<RpcEndpoint>");
        Err(CelebornError::celeborn(format!(
            "{label} does not implement 'receive'"
        )))
    }

    /// Processes a request-reply message sent via [`RpcEndpointRef::ask`].
    ///
    /// The endpoint may reply synchronously inside this call or retain `context` to reply
    /// asynchronously from another task. Returning `Err(e)` instructs the dispatcher/inbox to
    /// deliver `e` via `context.send_failure(e)` and invoke [`Self::on_error`].
    fn receive_and_reply(
        &self,
        _message: RpcWireMessage,
        context: Arc<dyn RpcCallContext>,
    ) -> Result<()> {
        let label = self.endpoint_name().unwrap_or("<RpcEndpoint>");
        context.send_failure(CelebornError::celeborn(format!(
            "{label} won't reply anything"
        )));
        Ok(())
    }

    /// Returns whether this endpoint is registered and ready to serve traffic.
    fn check_registered(&self) -> bool {
        true
    }

    /// Invoked when an error is raised while handling a message for this endpoint.
    fn on_error(&self, cause: &CelebornError) {
        tracing::error!(
            endpoint = self.endpoint_name().unwrap_or("<RpcEndpoint>"),
            "Uncaught error in RpcEndpoint: {cause}"
        );
    }

    /// Invoked when `remote_address` connects to the current node.
    fn on_connected(&self, _remote_address: &RpcAddress) {}

    /// Invoked when the connection to `remote_address` is lost.
    fn on_disconnected(&self, _remote_address: &RpcAddress) {}

    /// Invoked when a network error occurs on the connection with `remote_address`.
    fn on_network_error(&self, _cause: &CelebornError, _remote_address: &RpcAddress) {}

    /// Invoked before this endpoint starts handling any messages.
    fn on_start(&self) {}

    /// Invoked when this endpoint is stopping (`self_ref()` is no longer valid).
    fn on_stop(&self) {}

    /// Convenience method to stop this endpoint on its [`RpcEnv`].
    fn stop(&self) {
        if let (Some(env), Some(self_ref)) = (self.rpc_env(), self.self_ref()) {
            env.stop(self_ref.as_ref());
        }
    }

    /// Verifies that the caller represented by `context` is authorized for `app_id`,
    /// mirroring `RpcEndpoint.checkAuth(context, appId)`.
    fn check_auth(&self, context: &dyn RpcCallContext, app_id: &str) -> Result<()> {
        context.check_auth(app_id)
    }
}

/// Marker trait for [`RpcEndpoint`]s requiring strictly sequential, one-message-at-a-time
/// execution (`enableConcurrent = false`).
///
/// Mirrors `org.apache.celeborn.common.rpc.ThreadSafeRpcEndpoint`.
pub trait ThreadSafeRpcEndpoint: RpcEndpoint {}

/// Adapter wrapping any [`RpcEndpoint`] so [`RpcEndpoint::is_thread_safe`] always returns `true`.
pub struct ThreadSafeEndpointWrapper<E>(pub E);

impl<E: RpcEndpoint> RpcEndpoint for ThreadSafeEndpointWrapper<E> {
    fn rpc_env(&self) -> Option<Arc<dyn RpcEnv>> {
        self.0.rpc_env()
    }

    fn endpoint_name(&self) -> Option<&str> {
        self.0.endpoint_name()
    }

    fn is_thread_safe(&self) -> bool {
        true
    }

    fn receive(&self, message: RpcWireMessage) -> Result<()> {
        self.0.receive(message)
    }

    fn receive_and_reply(
        &self,
        message: RpcWireMessage,
        context: Arc<dyn RpcCallContext>,
    ) -> Result<()> {
        self.0.receive_and_reply(message, context)
    }

    fn check_registered(&self) -> bool {
        self.0.check_registered()
    }

    fn on_error(&self, cause: &CelebornError) {
        self.0.on_error(cause);
    }

    fn on_connected(&self, remote_address: &RpcAddress) {
        self.0.on_connected(remote_address);
    }

    fn on_disconnected(&self, remote_address: &RpcAddress) {
        self.0.on_disconnected(remote_address);
    }

    fn on_network_error(&self, cause: &CelebornError, remote_address: &RpcAddress) {
        self.0.on_network_error(cause, remote_address);
    }

    fn on_start(&self) {
        self.0.on_start();
    }

    fn on_stop(&self) {
        self.0.on_stop();
    }
}

impl<E: RpcEndpoint> ThreadSafeRpcEndpoint for ThreadSafeEndpointWrapper<E> {}

// ============================================================================
// RpcEndpointRef
// ============================================================================

/// A thread-safe reference to a local or remote [`RpcEndpoint`].
///
/// Mirrors `org.apache.celeborn.common.rpc.RpcEndpointRef`.
pub trait RpcEndpointRef: Send + Sync + fmt::Debug {
    /// Returns the socket address of the referenced endpoint, or `None` for client-only endpoints.
    fn address(&self) -> Option<RpcAddress>;

    /// Returns the registered name of the referenced endpoint.
    fn name(&self) -> &str;

    /// Returns the full [`RpcEndpointAddress`] for this reference.
    fn endpoint_address(&self) -> RpcEndpointAddress {
        RpcEndpointAddress::new(self.address(), self.name())
    }

    /// Returns the default `ask` timeout (`celeborn.rpc.askTimeout`).
    fn default_ask_timeout(&self) -> RpcTimeout;

    /// Returns the default retry wait interval in milliseconds (`celeborn.rpc.retry.wait`).
    fn default_retry_wait_ms(&self) -> u64;

    /// Sends a one-way asynchronous fire-and-forget message.
    fn send(&self, message: RpcWireMessage) -> Result<()>;

    /// Sends a request message to [`RpcEndpoint::receive_and_reply`] and returns a future
    /// resolving to the reply within `timeout`. Sends once and never retries.
    fn ask_with_timeout(
        &self,
        message: RpcWireMessage,
        timeout: RpcTimeout,
    ) -> BoxFuture<'_, Result<RpcWireMessage>>;

    /// Sends a request message using [`Self::default_ask_timeout`]. Sends once and never retries.
    fn ask(&self, message: RpcWireMessage) -> BoxFuture<'_, Result<RpcWireMessage>> {
        let timeout = self.default_ask_timeout();
        self.ask_with_timeout(message, timeout)
    }

    /// Sends a request message and awaits its reply within `timeout`, enriching timeout errors
    /// with the target RPC address and controlling configuration property.
    ///
    /// Async counterpart to `RpcEndpointRef.askSync(message, timeout)`.
    fn ask_sync_with_timeout(
        &self,
        message: RpcWireMessage,
        timeout: RpcTimeout,
    ) -> BoxFuture<'_, Result<RpcWireMessage>> {
        let addr_display = self
            .address()
            .map(|a| a.to_string())
            .unwrap_or_else(|| self.endpoint_address().to_string());
        Box::pin(async move {
            let fut = self.ask_with_timeout(message, timeout.clone());
            timeout.await_result(fut, addr_display).await
        })
    }

    /// Sends a request message and awaits its reply within [`Self::default_ask_timeout`].
    fn ask_sync(&self, message: RpcWireMessage) -> BoxFuture<'_, Result<RpcWireMessage>> {
        let timeout = self.default_ask_timeout();
        self.ask_sync_with_timeout(message, timeout)
    }

    /// Sends a request message with explicit `timeout`, retrying up to `retry_count` times on
    /// timeout or I/O errors with randomized backoff up to `retry_wait_ms`.
    fn ask_with_retry(
        &self,
        message: RpcWireMessage,
        timeout: RpcTimeout,
        retry_count: usize,
        retry_wait_ms: u64,
    ) -> BoxFuture<'_, Result<RpcWireMessage>> {
        Box::pin(async move {
            Utils::with_retry_on_timeout_or_io_exception_async(retry_count, retry_wait_ms, || {
                self.ask_sync_with_timeout(message.clone(), timeout.clone())
            })
            .await
        })
    }

    /// Sends a request message using [`Self::default_ask_timeout`] and
    /// [`Self::default_retry_wait_ms`], retrying up to `retry_count` times on timeout/IO errors.
    fn ask_with_default_retry(
        &self,
        message: RpcWireMessage,
        retry_count: usize,
    ) -> BoxFuture<'_, Result<RpcWireMessage>> {
        let timeout = self.default_ask_timeout();
        let retry_wait_ms = self.default_retry_wait_ms();
        self.ask_with_retry(message, timeout, retry_count, retry_wait_ms)
    }

    /// Convenience helper to send a one-way [`TransportMessage`].
    fn send_transport(&self, message: TransportMessage) -> Result<()> {
        self.send(RpcWireMessage::TransportMessage(message))
    }

    /// Convenience helper to send a [`TransportMessage`] request and decode a [`TransportMessage`]
    /// reply within `timeout`.
    fn ask_transport_with_timeout(
        &self,
        message: TransportMessage,
        timeout: RpcTimeout,
    ) -> BoxFuture<'_, Result<TransportMessage>> {
        Box::pin(async move {
            let reply = self
                .ask_sync_with_timeout(RpcWireMessage::TransportMessage(message), timeout)
                .await?;
            extract_transport_message(reply)
        })
    }

    /// Convenience helper to send a [`TransportMessage`] request and decode a [`TransportMessage`]
    /// reply using [`Self::default_ask_timeout`].
    fn ask_transport(&self, message: TransportMessage) -> BoxFuture<'_, Result<TransportMessage>> {
        let timeout = self.default_ask_timeout();
        self.ask_transport_with_timeout(message, timeout)
    }
}

fn extract_transport_message(wire: RpcWireMessage) -> Result<TransportMessage> {
    match wire {
        RpcWireMessage::TransportMessage(tm) => Ok(tm),
        RpcWireMessage::RpcFailure(err) | RpcWireMessage::Throwable(err) => {
            Err(err.to_celeborn_error())
        }
        other => Err(CelebornError::celeborn(format!(
            "Unexpected RPC reply type: expected TransportMessage, got {other:?}"
        ))),
    }
}

// ============================================================================
// RpcEnv, RpcEnvConfig, RpcEnvFactory, RpcEnvFileServer
// ============================================================================

/// Configuration parameters for constructing an [`RpcEnv`].
///
/// Mirrors `org.apache.celeborn.common.rpc.RpcEnvConfig`.
#[derive(Clone)]
pub struct RpcEnvConfig {
    pub conf: CelebornConf,
    pub name: String,
    pub transport_module: String,
    /// Explicit local bind address, or `None` for wildcard (`0.0.0.0`,
    /// `TransportModuleConstants::WILDCARD_BIND_ADDRESS`).
    pub bind_address: Option<String>,
    pub advertise_address: String,
    pub port: i32,
    pub num_usable_cores: usize,
    pub role: String,
    pub security_context: Option<RpcSecurityContext>,
    pub source: Option<Arc<AbstractSource>>,
}

impl RpcEnvConfig {
    /// Allowed transport module names for `RpcEnv` instances, mirroring
    /// `RpcEnvConfig.VALID_TRANSPORT_MODULES`.
    pub const VALID_TRANSPORT_MODULES: &'static [&'static str] = &[
        TransportModuleConstants::RPC_APP_MODULE,
        TransportModuleConstants::RPC_MODULE,
        TransportModuleConstants::RPC_APP_CLIENT_MODULE,
        TransportModuleConstants::RPC_LIFECYCLEMANAGER_MODULE,
        TransportModuleConstants::RPC_SERVICE_MODULE,
    ];

    /// Returns `true` if `transport_module` is a valid RPC transport module.
    pub fn is_valid_transport_module(transport_module: &str) -> bool {
        Self::VALID_TRANSPORT_MODULES.contains(&transport_module)
    }

    /// Constructs and validates an [`RpcEnvConfig`] with explicit bind and advertise addresses.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        conf: CelebornConf,
        name: impl Into<String>,
        transport_module: impl Into<String>,
        bind_address: Option<String>,
        advertise_address: impl Into<String>,
        port: i32,
        num_usable_cores: usize,
        role: impl Into<String>,
        security_context: Option<RpcSecurityContext>,
        source: Option<Arc<AbstractSource>>,
    ) -> Result<Self> {
        let transport_module = transport_module.into();
        if !Self::is_valid_transport_module(&transport_module) {
            return Err(CelebornError::invalid_config(format!(
                "Invalid RpcEnv transport module '{transport_module}'; expected one of {:?}",
                Self::VALID_TRANSPORT_MODULES
            )));
        }
        Ok(Self {
            conf,
            name: name.into(),
            transport_module,
            bind_address,
            advertise_address: advertise_address.into(),
            port,
            num_usable_cores,
            role: role.into(),
            security_context,
            source,
        })
    }

    /// Constructs an [`RpcEnvConfig`] from `host`, honoring `celeborn.network.bind.wildcardAddress`
    /// and [`Utils::local_host_name_for_advertise_address`].
    ///
    /// Mirrors `RpcEnv.create(name, transportModule, host, port, conf, numUsableCores, role, ...)`.
    #[allow(clippy::too_many_arguments)]
    pub fn for_host(
        conf: CelebornConf,
        name: impl Into<String>,
        transport_module: impl Into<String>,
        host: impl Into<String>,
        port: i32,
        num_usable_cores: usize,
        role: impl Into<String>,
        security_context: Option<RpcSecurityContext>,
        source: Option<Arc<AbstractSource>>,
    ) -> Result<Self> {
        let name = name.into();
        let bind_address = if conf.bind_wildcard_address()? {
            TransportModuleConstants::WILDCARD_BIND_ADDRESS.map(str::to_string)
        } else {
            Some(host.into())
        };
        let advertise_address = Utils::local_host_name_for_advertise_address(&conf, &name);
        Self::new(
            conf,
            name,
            transport_module,
            bind_address,
            advertise_address,
            port,
            num_usable_cores,
            role,
            security_context,
            source,
        )
    }
}

impl fmt::Debug for RpcEnvConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RpcEnvConfig")
            .field("name", &self.name)
            .field("transport_module", &self.transport_module)
            .field("bind_address", &self.bind_address)
            .field("advertise_address", &self.advertise_address)
            .field("port", &self.port)
            .field("num_usable_cores", &self.num_usable_cores)
            .field("role", &self.role)
            .field("security_context", &self.security_context)
            .field("has_source", &self.source.is_some())
            .finish()
    }
}

/// An RPC environment managing local [`RpcEndpoint`]s and remote [`RpcEndpointRef`] lookups.
///
/// Mirrors `org.apache.celeborn.common.rpc.RpcEnv`.
pub trait RpcEnv: Send + Sync {
    /// Returns the listening [`RpcAddress`] of this environment, or `None` if client-only.
    fn address(&self) -> Option<RpcAddress>;

    /// Returns the default endpoint lookup timeout (`celeborn.rpc.lookupTimeout`).
    fn default_lookup_timeout(&self) -> RpcTimeout;

    /// Returns the default retry wait interval in milliseconds (`celeborn.rpc.retry.wait`).
    fn default_retry_wait_ms(&self) -> u64;

    /// Returns the [`RpcEndpointRef`] registered under `name`, or `None` if not registered.
    fn endpoint_ref(&self, name: &str) -> Option<Arc<dyn RpcEndpointRef>>;

    /// Registers an [`RpcEndpoint`] under `name` and returns its [`RpcEndpointRef`].
    fn setup_endpoint(
        &self,
        name: &str,
        endpoint: Arc<dyn RpcEndpoint>,
    ) -> Result<Arc<dyn RpcEndpointRef>>;

    /// Asynchronously verifies and retrieves the [`RpcEndpointRef`] represented by `addr`.
    fn async_setup_endpoint_ref_by_addr(
        &self,
        addr: RpcEndpointAddress,
    ) -> BoxFuture<'_, Result<Arc<dyn RpcEndpointRef>>>;

    /// Retrieves the [`RpcEndpointRef`] represented by `addr` within [`Self::default_lookup_timeout`].
    fn setup_endpoint_ref_by_addr(
        &self,
        addr: RpcEndpointAddress,
    ) -> BoxFuture<'_, Result<Arc<dyn RpcEndpointRef>>> {
        let timeout = self.default_lookup_timeout();
        let addr_display = addr
            .rpc_address
            .as_ref()
            .map(ToString::to_string)
            .unwrap_or_else(|| addr.to_string());
        Box::pin(async move {
            let fut = self.async_setup_endpoint_ref_by_addr(addr);
            timeout.await_result(fut, addr_display).await
        })
    }

    /// Retrieves the [`RpcEndpointRef`] represented by `(address, endpoint_name)`.
    fn setup_endpoint_ref(
        &self,
        address: RpcAddress,
        endpoint_name: &str,
    ) -> BoxFuture<'_, Result<Arc<dyn RpcEndpointRef>>> {
        self.setup_endpoint_ref_by_addr(RpcEndpointAddress::from_address(address, endpoint_name))
    }

    /// Retrieves the [`RpcEndpointRef`] for `(address, endpoint_name)`, retrying on timeout or
    /// I/O errors up to `retry_count` times with randomized backoff up to `retry_wait_ms`.
    fn setup_endpoint_ref_with_retry(
        &self,
        address: RpcAddress,
        endpoint_name: &str,
        retry_count: usize,
        retry_wait_ms: u64,
    ) -> BoxFuture<'_, Result<Arc<dyn RpcEndpointRef>>> {
        let endpoint_name = endpoint_name.to_string();
        Box::pin(async move {
            Utils::with_retry_on_timeout_or_io_exception_async(retry_count, retry_wait_ms, || {
                self.setup_endpoint_ref(address.clone(), &endpoint_name)
            })
            .await
        })
    }

    /// Retrieves the [`RpcEndpointRef`] for `(address, endpoint_name)`, retrying up to
    /// `retry_count` times with [`Self::default_retry_wait_ms`].
    fn setup_endpoint_ref_with_default_retry(
        &self,
        address: RpcAddress,
        endpoint_name: &str,
        retry_count: usize,
    ) -> BoxFuture<'_, Result<Arc<dyn RpcEndpointRef>>> {
        let retry_wait_ms = self.default_retry_wait_ms();
        self.setup_endpoint_ref_with_retry(address, endpoint_name, retry_count, retry_wait_ms)
    }

    /// Stops the [`RpcEndpoint`] referenced by `endpoint`.
    fn stop(&self, endpoint: &dyn RpcEndpointRef);

    /// Initiates asynchronous shutdown of this `RpcEnv`.
    fn shutdown(&self);

    /// Waits until this `RpcEnv` has completely terminated.
    fn await_termination(&self) -> BoxFuture<'_, ()>;

    /// Returns the [`RpcSource`] tracking RPC queue length, queue wait time, and process time.
    fn rpc_source(&self) -> Arc<RpcSource>;
}

/// Factory for creating an [`RpcEnv`] from an [`RpcEnvConfig`].
///
/// Mirrors `org.apache.celeborn.common.rpc.RpcEnvFactory`.
pub trait RpcEnvFactory: Send + Sync {
    /// Creates and starts an [`RpcEnv`] instance.
    fn create(&self, config: RpcEnvConfig) -> BoxFuture<'_, Result<Arc<dyn RpcEnv>>>;
}

/// File server interface used by an `RpcEnv` to serve files to remote processes.
///
/// Mirrors `org.apache.celeborn.common.rpc.RpcEnvFileServer`.
pub trait RpcEnvFileServer: Send + Sync {
    /// Adds a local file to be served and returns its URI.
    fn add_file(&self, file: &Path) -> Result<String>;

    /// Adds a local JAR file to be served and returns its URI.
    fn add_jar(&self, file: &Path) -> Result<String>;

    /// Adds a local directory under `base_uri` (which cannot be `"/files"` or `"/jars"`).
    fn add_directory(&self, base_uri: &str, path: &Path) -> Result<String>;
}

/// Validates and normalizes a directory base URI for [`RpcEnvFileServer`], mirroring
/// `RpcEnvFileServer.validateDirectoryUri`.
pub fn validate_directory_uri(base_uri: &str) -> Result<String> {
    let stripped = base_uri
        .strip_prefix('/')
        .unwrap_or(base_uri)
        .strip_suffix('/')
        .unwrap_or_else(|| base_uri.strip_prefix('/').unwrap_or(base_uri));
    let fixed_base_uri = format!("/{stripped}");
    if fixed_base_uri == "/files" || fixed_base_uri == "/jars" {
        return Err(CelebornError::invalid_config(
            "Directory URI cannot be /files nor /jars.",
        ));
    }
    Ok(fixed_base_uri)
}

// ============================================================================
// RpcSecurityContext, ClientSaslContext, ServerSaslContext, RegistrationInfo
// ============================================================================

/// Registration lifecycle state for SASL application registration bootstrap.
///
/// Mirrors `org.apache.celeborn.common.network.sasl.registration.RegistrationInfo.RegistrationState`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum RegistrationState {
    Registered = 0,
    Unregistered = 1,
    Failed = 2,
}

impl RegistrationState {
    fn from_u8(v: u8) -> Self {
        match v {
            0 => Self::Registered,
            2 => Self::Failed,
            _ => Self::Unregistered,
        }
    }
}

/// Thread-safe holder tracking SASL registration bootstrap state.
///
/// Mirrors `org.apache.celeborn.common.network.sasl.registration.RegistrationInfo`.
#[derive(Debug)]
pub struct RegistrationInfo {
    state: AtomicU8,
}

impl Default for RegistrationInfo {
    fn default() -> Self {
        Self::new()
    }
}

impl RegistrationInfo {
    /// Creates a new [`RegistrationInfo`] initialized to [`RegistrationState::Unregistered`].
    pub fn new() -> Self {
        Self {
            state: AtomicU8::new(RegistrationState::Unregistered as u8),
        }
    }

    /// Returns the current [`RegistrationState`].
    #[inline]
    pub fn registration_state(&self) -> RegistrationState {
        RegistrationState::from_u8(self.state.load(Ordering::Acquire))
    }

    /// Updates the [`RegistrationState`].
    #[inline]
    pub fn set_registration_state(&self, new_state: RegistrationState) {
        self.state.store(new_state as u8, Ordering::Release);
    }
}

/// Marker trait implemented by client and server SASL contexts, mirroring `SaslContext`.
pub trait SaslContext: Send + Sync {}

/// Client-side SASL authentication configuration for an [`RpcEnv`].
///
/// Mirrors `org.apache.celeborn.common.rpc.ClientSaslContext`.
#[derive(Debug, Clone)]
pub struct ClientSaslContext {
    pub app_id: String,
    pub sasl_credentials: SaslCredentials,
    pub add_registration_bootstrap: bool,
    pub registration_info: Option<Arc<RegistrationInfo>>,
}

impl ClientSaslContext {
    /// Starts a [`ClientSaslContextBuilder`].
    pub fn builder() -> ClientSaslContextBuilder {
        ClientSaslContextBuilder::new()
    }

    /// Returns the application ID.
    #[inline]
    pub fn app_id(&self) -> &str {
        &self.app_id
    }

    /// Returns the SASL credentials.
    #[inline]
    pub fn sasl_credentials(&self) -> &SaslCredentials {
        &self.sasl_credentials
    }

    /// Returns whether to install the application registration bootstrap.
    #[inline]
    pub const fn add_registration_bootstrap(&self) -> bool {
        self.add_registration_bootstrap
    }

    /// Returns the optional [`RegistrationInfo`] tracker.
    #[inline]
    pub fn registration_info(&self) -> Option<&Arc<RegistrationInfo>> {
        self.registration_info.as_ref()
    }
}

impl SaslContext for ClientSaslContext {}

/// Server-side SASL authentication configuration for an [`RpcEnv`].
///
/// Mirrors `org.apache.celeborn.common.rpc.ServerSaslContext`.
#[derive(Clone)]
pub struct ServerSaslContext {
    pub secret_registry: Arc<dyn SecretRegistry>,
    pub add_registration_bootstrap: bool,
}

impl ServerSaslContext {
    /// Starts a [`ServerSaslContextBuilder`].
    pub fn builder() -> ServerSaslContextBuilder {
        ServerSaslContextBuilder::new()
    }

    /// Returns the [`SecretRegistry`] used to verify client secrets.
    #[inline]
    pub fn secret_registry(&self) -> &Arc<dyn SecretRegistry> {
        &self.secret_registry
    }

    /// Returns whether to install the server-side application registration bootstrap.
    #[inline]
    pub const fn add_registration_bootstrap(&self) -> bool {
        self.add_registration_bootstrap
    }
}

impl fmt::Debug for ServerSaslContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerSaslContext")
            .field(
                "add_registration_bootstrap",
                &self.add_registration_bootstrap,
            )
            .field(
                "registration_enabled",
                &self.secret_registry.registration_enabled(),
            )
            .finish()
    }
}

impl SaslContext for ServerSaslContext {}

/// Security context combining an optional client or server SASL context (mutually exclusive).
///
/// Mirrors `org.apache.celeborn.common.rpc.RpcSecurityContext`.
#[derive(Debug, Clone, Default)]
pub struct RpcSecurityContext {
    pub client_sasl_context: Option<ClientSaslContext>,
    pub server_sasl_context: Option<ServerSaslContext>,
}

impl RpcSecurityContext {
    /// Starts an [`RpcSecurityContextBuilder`].
    pub fn builder() -> RpcSecurityContextBuilder {
        RpcSecurityContextBuilder::new()
    }

    /// Creates an empty [`RpcSecurityContext`] with neither client nor server SASL enabled.
    pub fn empty() -> Self {
        Self::default()
    }

    /// Creates a client-side [`RpcSecurityContext`].
    pub fn from_client(context: ClientSaslContext) -> Self {
        Self {
            client_sasl_context: Some(context),
            server_sasl_context: None,
        }
    }

    /// Creates a server-side [`RpcSecurityContext`].
    pub fn from_server(context: ServerSaslContext) -> Self {
        Self {
            client_sasl_context: None,
            server_sasl_context: Some(context),
        }
    }

    /// Returns the client SASL context, if configured.
    #[inline]
    pub fn client_sasl_context(&self) -> Option<&ClientSaslContext> {
        self.client_sasl_context.as_ref()
    }

    /// Returns the server SASL context, if configured.
    #[inline]
    pub fn server_sasl_context(&self) -> Option<&ServerSaslContext> {
        self.server_sasl_context.as_ref()
    }
}

/// Builder for [`ClientSaslContext`], mirroring `ClientSaslContextBuilder`.
#[derive(Default)]
pub struct ClientSaslContextBuilder {
    sasl_user: Option<String>,
    sasl_password: Option<String>,
    app_id: Option<String>,
    add_registration_bootstrap: bool,
    registration_info: Option<Arc<RegistrationInfo>>,
}

impl ClientSaslContextBuilder {
    /// Creates an empty [`ClientSaslContextBuilder`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the SASL user identifier.
    pub fn with_sasl_user(mut self, user: impl Into<String>) -> Self {
        self.sasl_user = Some(user.into());
        self
    }

    /// Sets the SASL shared secret password.
    pub fn with_sasl_password(mut self, password: impl Into<String>) -> Self {
        self.sasl_password = Some(password.into());
        self
    }

    /// Sets the Celeborn application identifier.
    pub fn with_app_id(mut self, app_id: impl Into<String>) -> Self {
        self.app_id = Some(app_id.into());
        self
    }

    /// Configures whether to add the registration client bootstrap.
    pub fn with_add_registration_bootstrap(mut self, add_registration_bootstrap: bool) -> Self {
        self.add_registration_bootstrap = add_registration_bootstrap;
        self
    }

    /// Sets the [`RegistrationInfo`] tracker used by the registration bootstrap.
    pub fn with_registration_info(mut self, registration_info: Arc<RegistrationInfo>) -> Self {
        self.registration_info = Some(registration_info);
        self
    }

    /// Validates all required fields and constructs a [`ClientSaslContext`].
    pub fn build(self) -> Result<ClientSaslContext> {
        let (Some(sasl_user), Some(sasl_password)) = (self.sasl_user, self.sasl_password) else {
            return Err(CelebornError::invalid_config(
                "Sasl user/password is not set.",
            ));
        };
        let Some(app_id) = self.app_id else {
            return Err(CelebornError::invalid_config("App id is not set."));
        };
        if self.add_registration_bootstrap && self.registration_info.is_none() {
            return Err(CelebornError::invalid_config(
                "Registration info is not set.",
            ));
        }
        Ok(ClientSaslContext {
            app_id,
            sasl_credentials: SaslCredentials::new(sasl_user, sasl_password),
            add_registration_bootstrap: self.add_registration_bootstrap,
            registration_info: self.registration_info,
        })
    }
}

impl fmt::Debug for ClientSaslContextBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientSaslContextBuilder")
            .field("sasl_user", &self.sasl_user)
            .field(
                "sasl_password",
                &self.sasl_password.as_ref().map(|_| "*********(redacted)"),
            )
            .field("app_id", &self.app_id)
            .field(
                "add_registration_bootstrap",
                &self.add_registration_bootstrap,
            )
            .field("registration_info", &self.registration_info)
            .finish()
    }
}

/// Builder for [`ServerSaslContext`], mirroring `ServerSaslContextBuilder`.
#[derive(Default)]
pub struct ServerSaslContextBuilder {
    secret_registry: Option<Arc<dyn SecretRegistry>>,
    add_registration_bootstrap: bool,
}

impl ServerSaslContextBuilder {
    /// Creates an empty [`ServerSaslContextBuilder`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the [`SecretRegistry`] used for SASL authentication.
    pub fn with_secret_registry(mut self, secret_registry: Arc<dyn SecretRegistry>) -> Self {
        self.secret_registry = Some(secret_registry);
        self
    }

    /// Configures whether to add the registration server bootstrap.
    pub fn with_add_registration_bootstrap(mut self, add_registration_bootstrap: bool) -> Self {
        self.add_registration_bootstrap = add_registration_bootstrap;
        self
    }

    /// Validates required fields and constructs a [`ServerSaslContext`].
    pub fn build(self) -> Result<ServerSaslContext> {
        let Some(secret_registry) = self.secret_registry else {
            return Err(CelebornError::invalid_config("Secret registry is not set."));
        };
        Ok(ServerSaslContext {
            secret_registry,
            add_registration_bootstrap: self.add_registration_bootstrap,
        })
    }
}

impl fmt::Debug for ServerSaslContextBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerSaslContextBuilder")
            .field("has_secret_registry", &self.secret_registry.is_some())
            .field(
                "add_registration_bootstrap",
                &self.add_registration_bootstrap,
            )
            .finish()
    }
}

/// Builder for [`RpcSecurityContext`], mirroring `RpcSecurityContextBuilder`.
#[derive(Debug, Default)]
pub struct RpcSecurityContextBuilder {
    client_sasl_context: Option<ClientSaslContext>,
    server_sasl_context: Option<ServerSaslContext>,
}

impl RpcSecurityContextBuilder {
    /// Creates an empty [`RpcSecurityContextBuilder`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the client SASL context.
    pub fn with_client_sasl_context(mut self, context: ClientSaslContext) -> Self {
        self.client_sasl_context = Some(context);
        self
    }

    /// Sets the server SASL context.
    pub fn with_server_sasl_context(mut self, context: ServerSaslContext) -> Self {
        self.server_sasl_context = Some(context);
        self
    }

    /// Validates mutual exclusion and builds an [`RpcSecurityContext`].
    pub fn build(self) -> Result<RpcSecurityContext> {
        if self.client_sasl_context.is_some() && self.server_sasl_context.is_some() {
            return Err(CelebornError::invalid_config(
                "Both client and server sasl context cannot be set.",
            ));
        }
        Ok(RpcSecurityContext {
            client_sasl_context: self.client_sasl_context,
            server_sasl_context: self.server_sasl_context,
        })
    }
}

// ============================================================================
// Unit Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use std::io;
    use std::net::{Ipv4Addr, Ipv6Addr};
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    use std::time::Duration;

    use bytes::Bytes;
    use celeborn_metrics::Role;
    use celeborn_proto::pb::MessageType;
    use celeborn_transport::sasl::SecretRegistryImpl;
    use parking_lot::Mutex;

    use super::*;
    use crate::java_serde::JavaThrowable;

    // ---- RpcAddress tests ----

    #[test]
    fn rpc_address_formatting_and_parsing() {
        let addr = RpcAddress::new("worker-1.internal", 9097);
        assert_eq!(addr.host(), "worker-1.internal");
        assert_eq!(addr.port(), 9097);
        assert_eq!(addr.port_u16().unwrap(), 9097);
        assert_eq!(addr.host_port(), "worker-1.internal:9097");
        assert_eq!(addr.to_string(), "worker-1.internal:9097");
        assert_eq!(addr.to_celeborn_url(), "celeborn://worker-1.internal:9097");

        assert_eq!(
            RpcAddress::from_host_and_port("worker-1.internal:9097").unwrap(),
            addr
        );
        assert_eq!(
            RpcAddress::from_celeborn_url("celeborn://worker-1.internal:9097").unwrap(),
            addr
        );
        assert_eq!(
            "worker-1.internal:9097".parse::<RpcAddress>().unwrap(),
            addr
        );
        assert_eq!(
            "celeborn://worker-1.internal:9097"
                .parse::<RpcAddress>()
                .unwrap(),
            addr
        );
    }

    #[test]
    fn rpc_address_ipv6_and_socket_addr() {
        let ipv6 = RpcAddress::from_host_and_port("[::1]:9097").unwrap();
        assert_eq!(ipv6.host, "[::1]");
        assert_eq!(ipv6.port, 9097);
        assert_eq!(ipv6.to_celeborn_url(), "celeborn://[::1]:9097");
        assert_eq!(
            RpcAddress::from_celeborn_url("celeborn://[::1]:9097").unwrap(),
            ipv6
        );

        let v4_sock = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8080);
        assert_eq!(
            RpcAddress::from(v4_sock),
            RpcAddress::new("127.0.0.1", 8080)
        );

        let v6_sock = SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 9097);
        assert_eq!(RpcAddress::from(v6_sock), ipv6);

        let invalid_port = RpcAddress::new("localhost", -1);
        assert!(invalid_port.port_u16().is_err());
        let overflow_port = RpcAddress::new("localhost", 70_000);
        assert!(overflow_port.port_u16().is_err());
    }

    #[test]
    fn rpc_address_from_uri_string_cases() {
        assert_eq!(
            RpcAddress::from_uri_string("celeborn://master-1:9097").unwrap(),
            RpcAddress::new("master-1", 9097)
        );
        assert_eq!(
            RpcAddress::from_uri_string("http://example.com:8080/api/v1?x=1#top").unwrap(),
            RpcAddress::new("example.com", 8080)
        );
        assert_eq!(
            RpcAddress::from_uri_string("celeborn://MasterEndpoint@10.0.0.1:9097").unwrap(),
            RpcAddress::new("10.0.0.1", 9097)
        );
        assert_eq!(
            RpcAddress::from_uri_string("celeborn://[::1]:9097/path").unwrap(),
            RpcAddress::new("[::1]", 9097)
        );
        assert_eq!(
            RpcAddress::from_uri_string("celeborn://master-1").unwrap(),
            RpcAddress::new("master-1", -1)
        );
        assert_eq!(
            RpcAddress::from_uri_string("celeborn://[::1]").unwrap(),
            RpcAddress::new("[::1]", -1)
        );

        // Invalid URIs
        assert!(RpcAddress::from_uri_string("no-scheme:9097").is_err());
        assert!(RpcAddress::from_uri_string("1bad://host:9097").is_err());
        assert!(RpcAddress::from_uri_string("celeborn://").is_err());
        assert!(RpcAddress::from_uri_string("celeborn://user@").is_err());
        assert!(RpcAddress::from_uri_string("celeborn://host:").is_err());
        assert!(RpcAddress::from_uri_string("celeborn://host:-5").is_err());
        assert!(RpcAddress::from_uri_string("celeborn://host:abc").is_err());
        assert!(RpcAddress::from_uri_string("celeborn://[::1:9097").is_err());
        assert!(RpcAddress::from_uri_string("celeborn://[]:9097").is_err());
        assert!(RpcAddress::from_uri_string("celeborn://a:b:9097").is_err());

        // Strict celeborn URL rejects non-celeborn scheme, paths, userinfo
        assert!(RpcAddress::from_celeborn_url("http://host:9097").is_err());
        assert!(RpcAddress::from_celeborn_url("celeborn://host:9097/path").is_err());
        assert!(RpcAddress::from_celeborn_url("celeborn://ep@host:9097").is_err());
    }

    // ---- RpcEndpointAddress tests ----

    #[test]
    fn rpc_endpoint_address_formatting_and_parsing() {
        let ep = RpcEndpointAddress::from_host_port("10.0.0.1", 9097, "MasterEndpoint");
        assert_eq!(ep.rpc_address(), Some(&RpcAddress::new("10.0.0.1", 9097)));
        assert_eq!(ep.name(), "MasterEndpoint");
        assert_eq!(ep.to_string(), "celeborn://MasterEndpoint@10.0.0.1:9097");

        let parsed =
            RpcEndpointAddress::from_celeborn_url("celeborn://MasterEndpoint@10.0.0.1:9097")
                .unwrap();
        assert_eq!(parsed, ep);
        assert_eq!(
            "celeborn://MasterEndpoint@10.0.0.1:9097"
                .parse::<RpcEndpointAddress>()
                .unwrap(),
            ep
        );

        let ipv6_ep =
            RpcEndpointAddress::from_celeborn_url("celeborn://WorkerEndpoint@[::1]:9098").unwrap();
        assert_eq!(ipv6_ep.rpc_address(), Some(&RpcAddress::new("[::1]", 9098)));
        assert_eq!(ipv6_ep.name(), "WorkerEndpoint");
        assert_eq!(ipv6_ep.to_string(), "celeborn://WorkerEndpoint@[::1]:9098");

        let client_ep = RpcEndpointAddress::client_only("ClientEndpoint");
        assert_eq!(client_ep.rpc_address(), None);
        assert_eq!(client_ep.name(), "ClientEndpoint");
        assert_eq!(client_ep.to_string(), "celeborn-client://ClientEndpoint");

        assert!(RpcEndpointAddress::from_celeborn_url("celeborn://10.0.0.1:9097").is_err());
        assert!(RpcEndpointAddress::from_celeborn_url("http://ep@10.0.0.1:9097").is_err());
    }

    // ---- RpcCallContext & RpcEndpoint tests ----

    struct MockCallContext {
        sender: Option<RpcAddress>,
        client_id: Option<String>,
        replies: Mutex<Vec<RpcWireMessage>>,
        failures: Mutex<Vec<String>>,
    }

    impl MockCallContext {
        fn new(sender: Option<RpcAddress>, client_id: Option<String>) -> Self {
            Self {
                sender,
                client_id,
                replies: Mutex::new(Vec::new()),
                failures: Mutex::new(Vec::new()),
            }
        }
    }

    impl RpcCallContext for MockCallContext {
        fn reply(&self, response: RpcWireMessage) {
            self.replies.lock().push(response);
        }

        fn send_failure(&self, error: CelebornError) {
            self.failures.lock().push(error.to_string());
        }

        fn sender_address(&self) -> Option<RpcAddress> {
            self.sender.clone()
        }

        fn client_id(&self) -> Option<String> {
            self.client_id.clone()
        }
    }

    struct DefaultEndpoint;
    impl RpcEndpoint for DefaultEndpoint {}

    #[test]
    fn call_context_reply_failure_and_auth() {
        let ctx_unauth = MockCallContext::new(Some(RpcAddress::new("127.0.0.1", 5000)), None);
        assert_eq!(
            ctx_unauth.sender_address(),
            Some(RpcAddress::new("127.0.0.1", 5000))
        );
        assert_eq!(ctx_unauth.client_id(), None);
        assert!(ctx_unauth.check_auth("app-1").is_ok());

        let tm = TransportMessage::new(MessageType::ReserveSlots, Bytes::from_static(b"ok"));
        ctx_unauth.reply_transport(tm.clone());
        assert_eq!(
            *ctx_unauth.replies.lock(),
            vec![RpcWireMessage::TransportMessage(tm)]
        );

        let ctx_authed = MockCallContext::new(None, Some("app-1".to_string()));
        assert_eq!(ctx_authed.client_id().as_deref(), Some("app-1"));
        assert!(ctx_authed.check_auth("app-1").is_ok());
        let err = ctx_authed.check_auth("app-2").unwrap_err();
        assert_eq!(
            err.to_string(),
            "Client for app-1 not authorized for application app-2."
        );

        let ep = DefaultEndpoint;
        assert!(ep.check_registered());
        assert!(!ep.is_thread_safe());
        assert!(ep.check_auth(&ctx_authed, "app-1").is_ok());
        assert!(ep.check_auth(&ctx_authed, "app-2").is_err());

        let recv_err = ep.receive(RpcWireMessage::Boolean(true)).unwrap_err();
        assert!(recv_err
            .to_string()
            .contains("does not implement 'receive'"));

        let ctx_arc = Arc::new(MockCallContext::new(None, None));
        ep.receive_and_reply(RpcWireMessage::Boolean(true), ctx_arc.clone())
            .unwrap();
        assert_eq!(ctx_arc.failures.lock().len(), 1);
        assert!(ctx_arc.failures.lock()[0].contains("won't reply anything"));

        let ts = ThreadSafeEndpointWrapper(DefaultEndpoint);
        assert!(ts.is_thread_safe());
        assert!(ts.check_registered());
    }

    // ---- RpcEndpointRef & RpcEnv tests ----

    #[derive(Debug)]
    struct MockEndpointRef {
        addr: Option<RpcAddress>,
        name: String,
        default_timeout: RpcTimeout,
        default_retry_wait_ms: u64,
        attempts: Arc<AtomicUsize>,
        behavior: MockBehavior,
    }

    #[derive(Debug, Clone)]
    enum MockBehavior {
        AlwaysReply(RpcWireMessage),
        SleepThenReply(Duration, RpcWireMessage),
        FailIoThenReply {
            fail_count: usize,
            reply: RpcWireMessage,
        },
        AlwaysNonRetryable,
    }

    impl RpcEndpointRef for MockEndpointRef {
        fn address(&self) -> Option<RpcAddress> {
            self.addr.clone()
        }

        fn name(&self) -> &str {
            &self.name
        }

        fn default_ask_timeout(&self) -> RpcTimeout {
            self.default_timeout.clone()
        }

        fn default_retry_wait_ms(&self) -> u64 {
            self.default_retry_wait_ms
        }

        fn send(&self, _message: RpcWireMessage) -> Result<()> {
            self.attempts.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        fn ask_with_timeout(
            &self,
            _message: RpcWireMessage,
            _timeout: RpcTimeout,
        ) -> BoxFuture<'_, Result<RpcWireMessage>> {
            let attempt = self.attempts.fetch_add(1, Ordering::SeqCst);
            let behavior = self.behavior.clone();
            Box::pin(async move {
                match behavior {
                    MockBehavior::AlwaysReply(msg) => Ok(msg),
                    MockBehavior::SleepThenReply(d, msg) => {
                        tokio::time::sleep(d).await;
                        Ok(msg)
                    }
                    MockBehavior::FailIoThenReply { fail_count, reply } => {
                        if attempt < fail_count {
                            Err(CelebornError::Io(io::Error::new(
                                io::ErrorKind::ConnectionReset,
                                "transient reset",
                            )))
                        } else {
                            Ok(reply)
                        }
                    }
                    MockBehavior::AlwaysNonRetryable => {
                        Err(CelebornError::invalid_config("bad request"))
                    }
                }
            })
        }
    }

    #[tokio::test]
    async fn endpoint_ref_ask_timeout_retry_and_transport() {
        let tm = TransportMessage::new(MessageType::HeartbeatFromWorker, Bytes::from_static(b"hb"));
        let ok_ref = MockEndpointRef {
            addr: Some(RpcAddress::new("127.0.0.1", 9097)),
            name: "MasterEndpoint".to_string(),
            default_timeout: RpcTimeout::from_secs(5, "celeborn.rpc.askTimeout"),
            default_retry_wait_ms: 1,
            attempts: Arc::new(AtomicUsize::new(0)),
            behavior: MockBehavior::AlwaysReply(RpcWireMessage::TransportMessage(tm.clone())),
        };
        assert_eq!(
            ok_ref.endpoint_address(),
            RpcEndpointAddress::from_host_port("127.0.0.1", 9097, "MasterEndpoint")
        );
        ok_ref.send_transport(tm.clone()).unwrap();
        assert_eq!(ok_ref.attempts.load(Ordering::SeqCst), 1);

        let reply = ok_ref.ask_transport(tm.clone()).await.unwrap();
        assert_eq!(reply, tm);

        // RpcFailure reply converted into CelebornError by ask_transport
        let fail_ref = MockEndpointRef {
            addr: Some(RpcAddress::new("127.0.0.1", 9097)),
            name: "MasterEndpoint".to_string(),
            default_timeout: RpcTimeout::from_secs(5, "celeborn.rpc.askTimeout"),
            default_retry_wait_ms: 1,
            attempts: Arc::new(AtomicUsize::new(0)),
            behavior: MockBehavior::AlwaysReply(RpcWireMessage::RpcFailure(
                JavaThrowable::master_not_leader("10.0.0.1:9097", "10.0.0.2:9097", None),
            )),
        };
        let err = fail_ref.ask_transport(tm.clone()).await.unwrap_err();
        assert!(err.is_master_not_leader());
        assert_eq!(
            err.as_master_not_leader()
                .unwrap()
                .suggested_leader_address(),
            "10.0.0.2:9097"
        );

        // Timeout enrichment via ask_sync_with_timeout
        let slow_ref = MockEndpointRef {
            addr: Some(RpcAddress::new("10.0.0.5", 9097)),
            name: "MasterEndpoint".to_string(),
            default_timeout: RpcTimeout::new(Duration::from_millis(20), "celeborn.rpc.askTimeout"),
            default_retry_wait_ms: 1,
            attempts: Arc::new(AtomicUsize::new(0)),
            behavior: MockBehavior::SleepThenReply(
                Duration::from_secs(2),
                RpcWireMessage::Boolean(true),
            ),
        };
        let timeout_err = slow_ref
            .ask_sync(RpcWireMessage::Boolean(true))
            .await
            .unwrap_err();
        let timeout_msg = timeout_err.to_string();
        assert!(timeout_msg.contains("10.0.0.5:9097"), "msg={timeout_msg}");
        assert!(
            timeout_msg.contains("celeborn.rpc.askTimeout"),
            "msg={timeout_msg}"
        );

        // Retry succeeds after 2 transient IO failures
        let retry_ref = MockEndpointRef {
            addr: Some(RpcAddress::new("127.0.0.1", 9097)),
            name: "MasterEndpoint".to_string(),
            default_timeout: RpcTimeout::from_secs(5, "celeborn.rpc.askTimeout"),
            default_retry_wait_ms: 1,
            attempts: Arc::new(AtomicUsize::new(0)),
            behavior: MockBehavior::FailIoThenReply {
                fail_count: 2,
                reply: RpcWireMessage::Boolean(true),
            },
        };
        let res = retry_ref
            .ask_with_default_retry(RpcWireMessage::Boolean(false), 3)
            .await
            .unwrap();
        assert_eq!(res, RpcWireMessage::Boolean(true));
        assert_eq!(retry_ref.attempts.load(Ordering::SeqCst), 3);

        // Non-retryable error stops immediately without retrying
        let non_retry_ref = MockEndpointRef {
            addr: Some(RpcAddress::new("127.0.0.1", 9097)),
            name: "MasterEndpoint".to_string(),
            default_timeout: RpcTimeout::from_secs(5, "celeborn.rpc.askTimeout"),
            default_retry_wait_ms: 1,
            attempts: Arc::new(AtomicUsize::new(0)),
            behavior: MockBehavior::AlwaysNonRetryable,
        };
        assert!(non_retry_ref
            .ask_with_default_retry(RpcWireMessage::Boolean(false), 5)
            .await
            .is_err());
        assert_eq!(non_retry_ref.attempts.load(Ordering::SeqCst), 1);
    }

    struct MockRpcEnv {
        addr: RpcAddress,
        rpc_source: Arc<RpcSource>,
        lookup_attempts: Arc<AtomicUsize>,
        fail_first_lookups: usize,
        stopped_endpoints: Mutex<Vec<String>>,
        shutdown_called: AtomicBool,
    }

    impl RpcEnv for MockRpcEnv {
        fn address(&self) -> Option<RpcAddress> {
            Some(self.addr.clone())
        }

        fn default_lookup_timeout(&self) -> RpcTimeout {
            RpcTimeout::from_secs(5, "celeborn.rpc.lookupTimeout")
        }

        fn default_retry_wait_ms(&self) -> u64 {
            1
        }

        fn endpoint_ref(&self, name: &str) -> Option<Arc<dyn RpcEndpointRef>> {
            Some(Arc::new(MockEndpointRef {
                addr: Some(self.addr.clone()),
                name: name.to_string(),
                default_timeout: RpcTimeout::from_secs(5, "celeborn.rpc.askTimeout"),
                default_retry_wait_ms: 1,
                attempts: Arc::new(AtomicUsize::new(0)),
                behavior: MockBehavior::AlwaysReply(RpcWireMessage::Boolean(true)),
            }))
        }

        fn setup_endpoint(
            &self,
            name: &str,
            _endpoint: Arc<dyn RpcEndpoint>,
        ) -> Result<Arc<dyn RpcEndpointRef>> {
            Ok(self.endpoint_ref(name).unwrap())
        }

        fn async_setup_endpoint_ref_by_addr(
            &self,
            addr: RpcEndpointAddress,
        ) -> BoxFuture<'_, Result<Arc<dyn RpcEndpointRef>>> {
            let n = self.lookup_attempts.fetch_add(1, Ordering::SeqCst);
            let fail_first = self.fail_first_lookups;
            Box::pin(async move {
                if n < fail_first {
                    return Err(CelebornError::Io(io::Error::new(
                        io::ErrorKind::ConnectionRefused,
                        "master starting",
                    )));
                }
                Ok(Arc::new(MockEndpointRef {
                    addr: addr.rpc_address,
                    name: addr.name,
                    default_timeout: RpcTimeout::from_secs(5, "celeborn.rpc.askTimeout"),
                    default_retry_wait_ms: 1,
                    attempts: Arc::new(AtomicUsize::new(0)),
                    behavior: MockBehavior::AlwaysReply(RpcWireMessage::Boolean(true)),
                }) as Arc<dyn RpcEndpointRef>)
            })
        }

        fn stop(&self, endpoint: &dyn RpcEndpointRef) {
            self.stopped_endpoints
                .lock()
                .push(endpoint.name().to_string());
        }

        fn shutdown(&self) {
            self.shutdown_called.store(true, Ordering::SeqCst);
        }

        fn await_termination(&self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }

        fn rpc_source(&self) -> Arc<RpcSource> {
            Arc::clone(&self.rpc_source)
        }
    }

    struct AttachedEndpoint {
        env: Arc<dyn RpcEnv>,
        name: String,
    }

    impl RpcEndpoint for AttachedEndpoint {
        fn rpc_env(&self) -> Option<Arc<dyn RpcEnv>> {
            Some(Arc::clone(&self.env))
        }

        fn endpoint_name(&self) -> Option<&str> {
            Some(&self.name)
        }
    }

    #[tokio::test]
    async fn rpc_env_lookup_retry_and_endpoint_stop() {
        let conf = CelebornConf::new();
        let env = Arc::new(MockRpcEnv {
            addr: RpcAddress::new("127.0.0.1", 9098),
            rpc_source: Arc::new(RpcSource::new(&conf, Role::WORKER)),
            lookup_attempts: Arc::new(AtomicUsize::new(0)),
            fail_first_lookups: 2,
            stopped_endpoints: Mutex::new(Vec::new()),
            shutdown_called: AtomicBool::new(false),
        });

        let ep = AttachedEndpoint {
            env: env.clone(),
            name: "WorkerEndpoint".to_string(),
        };
        assert_eq!(ep.self_ref().unwrap().name(), "WorkerEndpoint");
        ep.stop();
        assert_eq!(*env.stopped_endpoints.lock(), vec!["WorkerEndpoint"]);

        let remote = env
            .setup_endpoint_ref_with_default_retry(
                RpcAddress::new("10.0.0.1", 9097),
                "MasterEndpoint",
                3,
            )
            .await
            .unwrap();
        assert_eq!(remote.name(), "MasterEndpoint");
        assert_eq!(remote.address(), Some(RpcAddress::new("10.0.0.1", 9097)));
        assert_eq!(env.lookup_attempts.load(Ordering::SeqCst), 3);
    }

    // ---- RpcEnvConfig & validate_directory_uri tests ----

    #[test]
    fn rpc_env_config_validation_and_wildcard_bind() {
        let conf = CelebornConf::new();
        for valid_mod in RpcEnvConfig::VALID_TRANSPORT_MODULES {
            let cfg = RpcEnvConfig::new(
                conf.clone(),
                "WorkerSys",
                *valid_mod,
                Some("127.0.0.1".to_string()),
                "127.0.0.1",
                9098,
                4,
                Role::WORKER,
                None,
                None,
            )
            .unwrap();
            assert_eq!(cfg.transport_module, *valid_mod);
        }

        assert!(RpcEnvConfig::new(
            conf.clone(),
            "WorkerSys",
            TransportModuleConstants::PUSH_MODULE,
            Some("127.0.0.1".to_string()),
            "127.0.0.1",
            9098,
            4,
            Role::WORKER,
            None,
            None,
        )
        .is_err());

        let wildcard_conf = CelebornConf::new();
        wildcard_conf
            .set("celeborn.network.bind.wildcardAddress", "true")
            .unwrap();
        let wildcard_cfg = RpcEnvConfig::for_host(
            wildcard_conf,
            "WorkerSys",
            TransportModuleConstants::RPC_SERVICE_MODULE,
            "127.0.0.1",
            9098,
            4,
            Role::WORKER,
            None,
            None,
        )
        .unwrap();
        assert_eq!(wildcard_cfg.bind_address, None);

        let specific_conf = CelebornConf::new();
        specific_conf
            .set("celeborn.network.bind.wildcardAddress", "false")
            .unwrap();
        let specific_cfg = RpcEnvConfig::for_host(
            specific_conf,
            "WorkerSys",
            TransportModuleConstants::RPC_SERVICE_MODULE,
            "127.0.0.1",
            9098,
            4,
            Role::WORKER,
            None,
            None,
        )
        .unwrap();
        assert_eq!(specific_cfg.bind_address.as_deref(), Some("127.0.0.1"));
    }

    #[test]
    fn validate_directory_uri_rules() {
        assert_eq!(validate_directory_uri("assets").unwrap(), "/assets");
        assert_eq!(validate_directory_uri("/assets/").unwrap(), "/assets");
        assert!(validate_directory_uri("files").is_err());
        assert!(validate_directory_uri("/files/").is_err());
        assert!(validate_directory_uri("jars").is_err());
        assert!(validate_directory_uri("/jars/").is_err());
    }

    // ---- RpcSecurityContext & Builders tests ----

    #[test]
    fn registration_info_atomic_state_transitions() {
        let info = RegistrationInfo::new();
        assert_eq!(info.registration_state(), RegistrationState::Unregistered);
        info.set_registration_state(RegistrationState::Registered);
        assert_eq!(info.registration_state(), RegistrationState::Registered);
        info.set_registration_state(RegistrationState::Failed);
        assert_eq!(info.registration_state(), RegistrationState::Failed);
    }

    #[test]
    fn security_context_builders_validation_and_redaction() {
        // Missing user/password
        assert!(ClientSaslContext::builder()
            .with_app_id("app-1")
            .build()
            .is_err());
        assert!(ClientSaslContext::builder()
            .with_sasl_user("app-1")
            .with_app_id("app-1")
            .build()
            .is_err());
        // Missing app_id
        assert!(ClientSaslContext::builder()
            .with_sasl_user("app-1")
            .with_sasl_password("top-secret-password")
            .build()
            .is_err());
        // Registration bootstrap without registration_info
        assert!(ClientSaslContext::builder()
            .with_sasl_user("app-1")
            .with_sasl_password("top-secret-password")
            .with_app_id("app-1")
            .with_add_registration_bootstrap(true)
            .build()
            .is_err());

        // Valid ClientSaslContext with registration bootstrap
        let reg_info = Arc::new(RegistrationInfo::new());
        let client_ctx = ClientSaslContext::builder()
            .with_sasl_user("app-1")
            .with_sasl_password("top-secret-password")
            .with_app_id("app-1")
            .with_add_registration_bootstrap(true)
            .with_registration_info(Arc::clone(&reg_info))
            .build()
            .unwrap();
        assert_eq!(client_ctx.app_id(), "app-1");
        assert_eq!(client_ctx.sasl_credentials().user_id(), "app-1");
        assert_eq!(
            client_ctx.sasl_credentials().password(),
            "top-secret-password"
        );
        assert!(client_ctx.add_registration_bootstrap());
        assert!(client_ctx.registration_info().is_some());
        let debug_str = format!("{client_ctx:?}");
        assert!(!debug_str.contains("top-secret-password"));

        // Missing secret registry
        assert!(ServerSaslContext::builder().build().is_err());

        // Valid ServerSaslContext
        let registry: Arc<dyn SecretRegistry> = Arc::new(SecretRegistryImpl::new());
        let server_ctx = ServerSaslContext::builder()
            .with_secret_registry(Arc::clone(&registry))
            .with_add_registration_bootstrap(false)
            .build()
            .unwrap();
        assert!(!server_ctx.add_registration_bootstrap());
        assert!(server_ctx.secret_registry().registration_enabled());

        // RpcSecurityContext: empty, client-only, server-only, and mutual-exclusion check
        let empty = RpcSecurityContext::builder().build().unwrap();
        assert!(empty.client_sasl_context().is_none());
        assert!(empty.server_sasl_context().is_none());

        let client_sec = RpcSecurityContext::builder()
            .with_client_sasl_context(client_ctx.clone())
            .build()
            .unwrap();
        assert!(client_sec.client_sasl_context().is_some());
        assert!(client_sec.server_sasl_context().is_none());

        let server_sec = RpcSecurityContext::builder()
            .with_server_sasl_context(server_ctx.clone())
            .build()
            .unwrap();
        assert!(server_sec.client_sasl_context().is_none());
        assert!(server_sec.server_sasl_context().is_some());

        let both_err = RpcSecurityContext::builder()
            .with_client_sasl_context(client_ctx)
            .with_server_sasl_context(server_ctx)
            .build()
            .unwrap_err();
        assert!(both_err
            .to_string()
            .contains("Both client and server sasl context cannot be set."));
    }
}
