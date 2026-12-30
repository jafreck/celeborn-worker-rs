//! SASL `DIGEST-MD5` (RFC 2831 wire-compatible with JVM `javax.security.sasl`) and `ANONYMOUS`
//! authentication, secret registries, auth-enforcing RPC handlers, and client/server bootstraps.
//!
//! Mirrors Apache Celeborn 0.7.0 `org.apache.celeborn.common.network.sasl.*` and
//! `org.apache.celeborn.common.network.server.AbstractAuthRpcHandler`:
//!
//! - [`SecretRegistry`] and [`SecretRegistryImpl`] for per-application shared secrets.
//! - [`SaslUtils`] and [`SaslCredentials`] matching Celeborn's Base64 identifier/password encoding.
//! - [`CelebornSaslServer`] and [`CelebornSaslClient`] supporting RFC 2831 `DIGEST-MD5`
//!   (`protocol = null`, `serverName = "default"` -> `digest-uri = "null/default"`, `qop = "auth"`,
//!   `charset = utf-8`, `algorithm = md5-sess`, mutual `rspauth` verification) and `ANONYMOUS`.
//! - [`AnonymousSaslProvider`], [`AnonymousSaslClientFactory`], [`CelebornAnonymousSaslClient`],
//!   [`AnonymousSaslServerFactory`], and [`CelebornAnonymousSaslServer`].
//! - [`AbstractAuthRpcHandler`], [`SaslRpcHandler`], [`SaslServerBootstrap`], and
//!   [`SaslClientBootstrap`] enforcing authentication before any data or control RPC and binding
//!   the authenticated `appId` to the connection for cross-application isolation.

use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crate::common::error::CelebornError;
use crate::common::transport_conf::TransportConf;
use crate::proto::pb::{MessageType as ProtoMessageType, PbAuthType, PbSaslRequest};
use crate::proto::{ParsedPayload, TransportMessage, TransportMessageError};
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine;
use bytes::Bytes;
use dashmap::mapref::entry::Entry;
use dashmap::DashMap;
use md5::{Digest, Md5};
use parking_lot::{Mutex, RwLock};
use rand::RngCore;
use thiserror::Error;
use tracing::{debug, error, trace};

use crate::transport::buffers::BufferError;
use crate::transport::protocol::RequestMessage;

// ---------------------------------------------------------------------------
// Constants & SaslUtils
// ---------------------------------------------------------------------------

/// Empty byte slice mirroring `SaslUtils.EMPTY_BYTE_ARRAY`.
pub const EMPTY_BYTE_ARRAY: &[u8] = &[];

/// SASL `DIGEST-MD5` mechanism name (`SaslUtils.DIGEST_MD5`).
pub const DIGEST_MD5: &str = "DIGEST-MD5";

/// SASL `ANONYMOUS` mechanism name (`SaslUtils.ANONYMOUS`).
pub const ANONYMOUS: &str = "ANONYMOUS";

/// Quality-of-protection value for authentication without wire encryption (`SaslUtils.QOP_AUTH`).
pub const QOP_AUTH: &str = "auth";

/// Default SASL realm and server name (`SaslUtils.DEFAULT_REALM`).
pub const DEFAULT_REALM: &str = "default";

/// `javax.security.sasl.qop` property key (`Sasl.QOP`).
pub const PROP_QOP: &str = "javax.security.sasl.qop";

/// `javax.security.sasl.server.authentication` property key (`Sasl.SERVER_AUTH`).
pub const PROP_SERVER_AUTH: &str = "javax.security.sasl.server.authentication";

/// `javax.security.sasl.maxbuffer` property key (`Sasl.MAX_BUFFER`).
pub const PROP_MAX_BUFFER: &str = "javax.security.sasl.maxbuffer";

/// Upper bound on an individual SASL challenge/response token (64 KiB) to prevent unbounded
/// allocations from malformed or malicious frames.
pub const MAX_SASL_TOKEN_SIZE: usize = 64 * 1024;

/// Maximum number of RFC 2831 directives accepted in a single challenge or response.
const MAX_DIGEST_DIRECTIVES: usize = 64;

/// Number of cryptographically random bytes used to generate `nonce` and `cnonce` values
/// (matching OpenJDK `DigestMD5Base.generateNonce()`'s 40-byte nonce).
const DIGEST_NONCE_BYTES: usize = 40;

/// RFC 2831 initial nonce count (`00000001`).
const INITIAL_NONCE_COUNT: &str = "00000001";

/// Static helpers and default property builders mirroring `SaslUtils.java`.
pub struct SaslUtils;

impl SaslUtils {
    /// Default SASL client properties: `{ "javax.security.sasl.qop": "auth" }`.
    pub fn default_sasl_client_props() -> BTreeMap<String, String> {
        let mut props = BTreeMap::new();
        props.insert(PROP_QOP.to_string(), QOP_AUTH.to_string());
        props
    }

    /// Default SASL server properties:
    /// `{ "javax.security.sasl.server.authentication": "true", "javax.security.sasl.qop": "auth" }`.
    pub fn default_sasl_server_props() -> BTreeMap<String, String> {
        let mut props = BTreeMap::new();
        props.insert(PROP_SERVER_AUTH.to_string(), "true".to_string());
        props.insert(PROP_QOP.to_string(), QOP_AUTH.to_string());
        props
    }

    /// Encodes a UTF-8 application/user identifier as standard Base64, mirroring
    /// `SaslUtils.encodeIdentifier(String)`.
    pub fn encode_identifier(identifier: &str) -> String {
        BASE64_STANDARD.encode(identifier.as_bytes())
    }

    /// Decodes a Base64-encoded UTF-8 identifier, mirroring `SaslUtils.decodeIdentifier(String)`.
    pub fn decode_identifier(encoded: &str) -> Result<String, SaslError> {
        let bytes = BASE64_STANDARD.decode(encoded.as_bytes()).map_err(|e| {
            SaslError::Protocol(format!("invalid base64-encoded SASL identifier: {e}"))
        })?;
        String::from_utf8(bytes)
            .map_err(|e| SaslError::Protocol(format!("SASL identifier is not valid UTF-8: {e}")))
    }

    /// Encodes a UTF-8 shared secret password as standard Base64, mirroring
    /// `SaslUtils.encodePassword(String)`.
    pub fn encode_password(password: &str) -> String {
        BASE64_STANDARD.encode(password.as_bytes())
    }

    /// Idempotently initializes built-in SASL providers (`ANONYMOUS`), mirroring
    /// `SaslUtils.initializeSaslProviders()`.
    pub fn initialize_sasl_providers() {
        AnonymousSaslProvider::initialize_if_needed();
    }

    /// Extracts the `appId` prefix from a Celeborn `shuffleKey` formatted as `<appId>-<shuffleId>`,
    /// matching `Utils.splitShuffleKey`.
    pub fn extract_app_id_from_shuffle_key(shuffle_key: &str) -> Option<&str> {
        let idx = shuffle_key.rfind('-')?;
        if idx == 0 || idx + 1 >= shuffle_key.len() {
            return None;
        }
        Some(&shuffle_key[..idx])
    }
}

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

/// Errors returned during SASL negotiation, secret registration, or cross-app authorization.
#[derive(Debug, Error)]
pub enum SaslError {
    /// SASL credential or digest verification failed.
    #[error("SASL authentication failed: {0}")]
    AuthenticationFailed(String),

    /// Requested SASL mechanism is not supported.
    #[error("unsupported SASL mechanism: {0}")]
    UnsupportedMechanism(String),

    /// Malformed SASL token, directive syntax error, or unexpected wire payload.
    #[error("SASL protocol error: {0}")]
    Protocol(String),

    /// Authentication succeeded structurally, but authorization ID did not match authentication ID.
    #[error("SASL authorization failed: {0}")]
    AuthorizationFailed(String),

    /// Non-SASL request arrived on an unauthenticated connection.
    #[error("unauthenticated call: {0}")]
    Unauthenticated(String),

    /// Authenticated connection attempted to access a different application's resources.
    #[error("Client for {client_id} not authorized for application {app_id}.")]
    UnauthorizedApp { client_id: String, app_id: String },

    /// No secret key was found in [`SecretRegistry`] for the given `appId`.
    #[error("Registration information not found for {0}")]
    AppNotRegistered(String),

    /// Attempted to register an `appId` that is already present in [`SecretRegistryImpl`].
    #[error("AppId {0} is already registered.")]
    AppAlreadyRegistered(String),

    /// A SASL handshake RPC round trip timed out (`SaslTimeoutException`).
    #[error("SASL handshake timed out: {0}")]
    Timeout(String),

    /// SASL client or server was invoked in an invalid lifecycle state (e.g. after completion or
    /// disposal, or calling unsupported wrap/unwrap).
    #[error("invalid SASL state: {0}")]
    InvalidState(String),

    /// Failed to decode the `TransportMessage` wrapper around `PbSaslRequest`.
    #[error("failed to decode SASL TransportMessage: {0}")]
    TransportMessage(#[from] TransportMessageError),

    /// Failed to access a `ManagedBuffer` body.
    #[error("failed to read SASL message buffer: {0}")]
    Buffer(#[from] BufferError),

    /// Underlying transport error during SASL bootstrap or message handling.
    #[error("SASL transport error: {0}")]
    Transport(String),
}

impl From<SaslError> for CelebornError {
    fn from(err: SaslError) -> Self {
        match err {
            SaslError::Timeout(msg) => CelebornError::sasl_timeout(msg),
            SaslError::TransportMessage(tm) => CelebornError::TransportMessage(tm),
            SaslError::Buffer(buf) => CelebornError::from(buf),
            SaslError::Unauthenticated(_)
            | SaslError::UnauthorizedApp { .. }
            | SaslError::AuthenticationFailed(_)
            | SaslError::AuthorizationFailed(_)
            | SaslError::AppNotRegistered(_)
            | SaslError::AppAlreadyRegistered(_)
            | SaslError::InvalidState(_) => CelebornError::runtime(err.to_string()),
            SaslError::UnsupportedMechanism(_)
            | SaslError::Protocol(_)
            | SaslError::Transport(_) => CelebornError::celeborn_io(err.to_string()),
        }
    }
}

// ---------------------------------------------------------------------------
// SaslCredentials
// ---------------------------------------------------------------------------

/// Encapsulates SASL user credentials (`userId` = `appId`, and shared `password`/`secret`).
///
/// Mirrors `org.apache.celeborn.common.network.sasl.SaslCredentials`.
/// Passwords are always redacted in [`fmt::Debug`] output.
#[derive(Clone, PartialEq, Eq)]
pub struct SaslCredentials {
    user_id: String,
    password: String,
}

impl SaslCredentials {
    /// Creates new SASL credentials for `user_id` and `password`.
    pub fn new(user_id: impl Into<String>, password: impl Into<String>) -> Self {
        Self {
            user_id: user_id.into(),
            password: password.into(),
        }
    }

    /// Returns the user identifier (typically the unique Celeborn `appId`).
    #[inline]
    pub fn user_id(&self) -> &str {
        &self.user_id
    }

    /// Returns the shared secret password.
    #[inline]
    pub fn password(&self) -> &str {
        &self.password
    }
}

impl fmt::Debug for SaslCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SaslCredentials")
            .field("user_id", &self.user_id)
            .field("password", &"*********(redacted)")
            .finish()
    }
}

// ---------------------------------------------------------------------------
// SecretRegistry & SecretRegistryImpl
// ---------------------------------------------------------------------------

/// Interface for resolving and managing per-application SASL shared secrets.
///
/// Mirrors `org.apache.celeborn.common.network.sasl.SecretRegistry`.
pub trait SecretRegistry: Send + Sync {
    /// Gets the SASL secret key for the given `app_id`, if registered.
    fn get_secret_key(&self, app_id: &str) -> Option<String>;

    /// Returns `true` if `app_id` currently has a registered secret.
    fn is_registered(&self, app_id: &str) -> bool;

    /// Registers a secret for `app_id`.
    fn register(&self, app_id: &str, secret: &str) -> Result<(), SaslError>;

    /// Removes any registered secret for `app_id`.
    fn unregister(&self, app_id: &str);

    /// Returns whether this registry accepts new application registrations (default `true`).
    fn registration_enabled(&self) -> bool {
        true
    }
}

/// Thread-safe in-memory [`SecretRegistry`] backed by a concurrent hash map.
///
/// Mirrors `org.apache.celeborn.common.network.sasl.SecretRegistryImpl`.
#[derive(Default)]
pub struct SecretRegistryImpl {
    secrets: DashMap<String, String>,
}

impl SecretRegistryImpl {
    /// Creates an empty in-memory secret registry.
    pub fn new() -> Self {
        Self {
            secrets: DashMap::new(),
        }
    }

    /// Returns the number of currently registered applications.
    pub fn len(&self) -> usize {
        self.secrets.len()
    }

    /// Returns `true` if no applications are currently registered.
    pub fn is_empty(&self) -> bool {
        self.secrets.is_empty()
    }
}

impl fmt::Debug for SecretRegistryImpl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SecretRegistryImpl")
            .field("registered_apps", &self.secrets.len())
            .finish()
    }
}

impl SecretRegistry for SecretRegistryImpl {
    fn get_secret_key(&self, app_id: &str) -> Option<String> {
        self.secrets.get(app_id).map(|entry| entry.value().clone())
    }

    fn is_registered(&self, app_id: &str) -> bool {
        self.secrets.contains_key(app_id)
    }

    fn register(&self, app_id: &str, secret: &str) -> Result<(), SaslError> {
        match self.secrets.entry(app_id.to_string()) {
            Entry::Occupied(_) => Err(SaslError::AppAlreadyRegistered(app_id.to_string())),
            Entry::Vacant(vacant) => {
                vacant.insert(secret.to_string());
                Ok(())
            }
        }
    }

    fn unregister(&self, app_id: &str) {
        self.secrets.remove(app_id);
    }
}

// ---------------------------------------------------------------------------
// Connection / Transport / Handler Abstractions for Auth & Cross-App Isolation
// ---------------------------------------------------------------------------

/// Per-connection identity view used by SASL handlers and cross-app isolation checks.
///
/// `TransportClient` implements this trait so `SaslRpcHandler`, `SaslClientBootstrap`, and
/// `check_auth` operate directly on live transport connections without circular dependencies.
pub trait SaslClientContext: Send + Sync {
    /// Returns the authenticated `appId` bound to this connection, or `None` if unauthenticated
    /// or authentication is disabled.
    fn client_id(&self) -> Option<String>;

    /// Binds the authenticated `appId` to this connection.
    fn set_client_id(&self, client_id: String);

    /// Optional remote socket address for logging/diagnostics.
    fn peer_addr(&self) -> Option<SocketAddr> {
        None
    }
}

/// Concrete thread-safe connection identity holder implementing [`SaslClientContext`].
#[derive(Debug, Default)]
pub struct ConnectionAuthState {
    client_id: RwLock<Option<String>>,
    peer_addr: Option<SocketAddr>,
}

impl ConnectionAuthState {
    /// Creates a new unauthenticated connection state without a peer address.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a new unauthenticated connection state with an associated peer socket address.
    pub fn with_peer_addr(peer_addr: SocketAddr) -> Self {
        Self {
            client_id: RwLock::new(None),
            peer_addr: Some(peer_addr),
        }
    }

    /// Clears the bound `client_id`.
    pub fn clear_client_id(&self) {
        *self.client_id.write() = None;
    }
}

impl SaslClientContext for ConnectionAuthState {
    fn client_id(&self) -> Option<String> {
        self.client_id.read().clone()
    }

    fn set_client_id(&self, client_id: String) {
        *self.client_id.write() = Some(client_id);
    }

    fn peer_addr(&self) -> Option<SocketAddr> {
        self.peer_addr
    }
}

/// Verifies cross-application isolation for a connection, mirroring
/// `BaseMessageHandler.checkAuth(TransportClient, String)`:
///
/// - If `client.client_id()` is `None` (authentication disabled), allows the request.
/// - If `client.client_id()` is `Some(bound_id)` and `bound_id != app_id`, rejects with
///   [`SaslError::UnauthorizedApp`].
pub fn check_auth(client: &dyn SaslClientContext, app_id: &str) -> Result<(), SaslError> {
    if let Some(client_id) = client.client_id() {
        if client_id != app_id {
            return Err(SaslError::UnauthorizedApp {
                client_id,
                app_id: app_id.to_string(),
            });
        }
    }
    Ok(())
}

/// Strict authorization check that requires the connection to have an authenticated `client_id`
/// matching `app_id`.
pub fn require_auth(client: &dyn SaslClientContext, app_id: &str) -> Result<(), SaslError> {
    match client.client_id() {
        Some(client_id) if client_id == app_id => Ok(()),
        Some(client_id) => Err(SaslError::UnauthorizedApp {
            client_id,
            app_id: app_id.to_string(),
        }),
        None => Err(SaslError::Unauthenticated(format!(
            "Connection is not authenticated for application {app_id}."
        ))),
    }
}

/// Convenience helper for verifying cross-app isolation directly from a `<appId>-<shuffleId>`
/// shuffle key.
pub fn check_auth_for_shuffle_key(
    client: &dyn SaslClientContext,
    shuffle_key: &str,
) -> Result<(), SaslError> {
    let app_id = SaslUtils::extract_app_id_from_shuffle_key(shuffle_key).ok_or_else(|| {
        SaslError::Protocol(format!(
            "invalid shuffleKey format (expected <appId>-<shuffleId>): {shuffle_key}"
        ))
    })?;
    check_auth(client, app_id)
}

/// Callback invoked once for the result of a single server-side `RpcRequest`.
///
/// Mirrors `org.apache.celeborn.common.network.client.RpcResponseCallback`.
pub trait RpcResponseCallback: Send + Sync {
    /// Delivers the serialized RPC response bytes back to the remote client.
    fn on_success(&self, response: Bytes);

    /// Reports a failure back to the remote client (`RpcFailure`).
    fn on_failure(&self, error: SaslError);
}

/// Base server-side message handler trait mirroring
/// `org.apache.celeborn.common.network.server.BaseMessageHandler`.
pub trait BaseMessageHandler: Send + Sync {
    /// Handles a request message that does not use an `RpcResponseCallback` (e.g. `PushData`,
    /// `PushMergedData`, `ChunkFetchRequest`, `OpenStream`, `OneWayMessage`, etc.).
    fn receive(
        &self,
        _client: &dyn SaslClientContext,
        _message: RequestMessage,
    ) -> Result<(), SaslError> {
        Err(SaslError::InvalidState(
            "receive(client, message) is not supported by this handler".to_string(),
        ))
    }

    /// Handles an `RpcRequest` carrying an [`RpcResponseCallback`].
    fn receive_with_callback(
        &self,
        _client: &dyn SaslClientContext,
        _message: RequestMessage,
        _callback: Arc<dyn RpcResponseCallback>,
    ) -> Result<(), SaslError> {
        Err(SaslError::InvalidState(
            "receive_with_callback(client, message, callback) is not supported by this handler"
                .to_string(),
        ))
    }

    /// Returns whether the server/worker has completed registration and can serve requests.
    fn check_registered(&self) -> bool {
        true
    }

    /// Invoked when a client channel becomes active.
    fn channel_active(&self, _client: &dyn SaslClientContext) {}

    /// Invoked when a client channel closes or becomes inactive.
    fn channel_inactive(&self, _client: &dyn SaslClientContext) {}

    /// Invoked when an unhandled error occurs on the client channel.
    fn exception_caught(&self, _cause: &str, _client: &dyn SaslClientContext) {}

    /// Verifies that `client` is authorized to act on behalf of `app_id`.
    fn check_auth(&self, client: &dyn SaslClientContext, app_id: &str) -> Result<(), SaslError> {
        check_auth(client, app_id)
    }
}

/// Server-side connection bootstrap trait mirroring
/// `org.apache.celeborn.common.network.server.TransportServerBootstrap`.
///
/// Executed once per accepted client connection to wrap the server's message handler (for example,
/// inserting a per-connection [`SaslRpcHandler`]).
pub trait TransportServerBootstrap: Send + Sync {
    /// Customizes and returns the per-connection [`BaseMessageHandler`].
    fn do_bootstrap(&self, delegate: Arc<dyn BaseMessageHandler>) -> Arc<dyn BaseMessageHandler>;
}

/// Async transport client interface required by [`SaslClientBootstrap`] to send SASL RPCs.
pub trait SaslRpcTransport: SaslClientContext {
    /// Sends a serialized `TransportMessage` as an `RpcRequest` and awaits the raw `RpcResponse`
    /// body bytes within `timeout`.
    fn send_rpc<'a>(
        &'a self,
        payload: Bytes,
        timeout: Duration,
    ) -> Pin<Box<dyn Future<Output = Result<Bytes, SaslError>> + Send + 'a>>;
}

/// Blocking transport client interface for synchronous SASL bootstrap callers.
pub trait BlockingSaslRpcTransport: SaslClientContext {
    /// Sends a serialized `TransportMessage` as an `RpcRequest` and blocks for the raw
    /// `RpcResponse` body bytes within `timeout`.
    fn send_rpc_sync(&self, payload: Bytes, timeout: Duration) -> Result<Bytes, SaslError>;
}

/// Async client-side connection bootstrap trait mirroring
/// `org.apache.celeborn.common.network.client.TransportClientBootstrap`.
pub trait TransportClientBootstrap: Send + Sync {
    /// Performs the once-per-connection bootstrap exchange on `client`.
    fn do_bootstrap<'a>(
        &'a self,
        client: &'a dyn SaslRpcTransport,
    ) -> Pin<Box<dyn Future<Output = Result<(), SaslError>> + Send + 'a>>;
}

// ---------------------------------------------------------------------------
// SASL Mechanism Traits & ANONYMOUS Provider / Factories / Handlers
// ---------------------------------------------------------------------------

/// Low-level stateful SASL client mechanism interface mirroring `javax.security.sasl.SaslClient`.
pub trait SaslClientMechanism: Send {
    /// IANA SASL mechanism name (e.g. `"DIGEST-MD5"`, `"ANONYMOUS"`).
    fn mechanism_name(&self) -> &str;

    /// Whether this mechanism emits a non-empty initial response before any server challenge.
    fn has_initial_response(&self) -> bool;

    /// Evaluates a server challenge token and produces the next client response token.
    fn evaluate_challenge(&mut self, challenge: &[u8]) -> Result<Vec<u8>, SaslError>;

    /// Returns `true` once the SASL exchange has completed successfully.
    fn is_complete(&self) -> bool;

    /// Returns the value of a negotiated SASL property (e.g. `javax.security.sasl.qop`).
    fn get_negotiated_property(&self, prop_name: &str) -> Option<String>;

    /// Disposes security-sensitive session state.
    fn dispose(&mut self);
}

/// Low-level stateful SASL server mechanism interface mirroring `javax.security.sasl.SaslServer`.
pub trait SaslServerMechanism: Send {
    /// IANA SASL mechanism name (e.g. `"DIGEST-MD5"`, `"ANONYMOUS"`).
    fn mechanism_name(&self) -> &str;

    /// Evaluates a client response token and produces the next server challenge token.
    fn evaluate_response(&mut self, response: &[u8]) -> Result<Vec<u8>, SaslError>;

    /// Returns `true` once the client has been authenticated successfully.
    fn is_complete(&self) -> bool;

    /// Returns the raw SASL authorization ID once authentication completes.
    fn authorization_id(&self) -> Option<&str>;

    /// Returns the decoded Celeborn `appId` once authentication completes (for `DIGEST-MD5`).
    fn authenticated_app_id(&self) -> Option<&str> {
        None
    }

    /// Returns the value of a negotiated SASL property (e.g. `javax.security.sasl.qop`).
    fn get_negotiated_property(&self, prop_name: &str) -> Option<String>;

    /// Disposes security-sensitive session state.
    fn dispose(&mut self);
}

static ANONYMOUS_PROVIDER_INIT: AtomicBool = AtomicBool::new(false);

/// Provider registration handle mirroring
/// `org.apache.celeborn.common.network.sasl.anonymous.AnonymousSaslProvider`.
pub struct AnonymousSaslProvider;

impl AnonymousSaslProvider {
    /// Provider name (`"AnonymousSasl"`).
    pub const NAME: &'static str = "AnonymousSasl";
    /// Provider version (`"1.0"`).
    pub const VERSION: &'static str = "1.0";
    /// Provider description (`"ANONYMOUS SASL MECHANISM PROVIDER"`).
    pub const INFO: &'static str = "ANONYMOUS SASL MECHANISM PROVIDER";

    /// Idempotently marks the built-in `ANONYMOUS` SASL provider as initialized.
    pub fn initialize_if_needed() {
        ANONYMOUS_PROVIDER_INIT.store(true, Ordering::Release);
    }

    /// Returns `true` if [`Self::initialize_if_needed`] has been invoked.
    pub fn is_initialized() -> bool {
        ANONYMOUS_PROVIDER_INIT.load(Ordering::Acquire)
    }

    /// Returns an [`AnonymousSaslClientFactory`].
    pub fn client_factory() -> AnonymousSaslClientFactory {
        AnonymousSaslClientFactory
    }

    /// Returns an [`AnonymousSaslServerFactory`].
    pub fn server_factory() -> AnonymousSaslServerFactory {
        AnonymousSaslServerFactory
    }
}

/// Factory for `ANONYMOUS` SASL clients, mirroring `AnonymousSaslClientFactory.java`.
#[derive(Debug, Clone, Copy, Default)]
pub struct AnonymousSaslClientFactory;

impl AnonymousSaslClientFactory {
    /// Creates a [`CelebornAnonymousSaslClient`] if `mechanisms` contains `"ANONYMOUS"`.
    pub fn create_sasl_client(&self, mechanisms: &[&str]) -> Option<CelebornAnonymousSaslClient> {
        if mechanisms.contains(&ANONYMOUS) {
            Some(CelebornAnonymousSaslClient::new())
        } else {
            None
        }
    }

    /// Returns supported mechanism names (`&["ANONYMOUS"]`).
    pub fn get_mechanism_names(&self) -> &'static [&'static str] {
        &[ANONYMOUS]
    }
}

/// Stateful `ANONYMOUS` SASL client mirroring
/// `AnonymousSaslClientFactory.CelebornAnonymousSaslClient`.
#[derive(Debug, Default)]
pub struct CelebornAnonymousSaslClient {
    is_completed: bool,
}

impl CelebornAnonymousSaslClient {
    /// Creates a new `ANONYMOUS` SASL client.
    pub fn new() -> Self {
        Self {
            is_completed: false,
        }
    }

    /// `ANONYMOUS` does not support wrap/unwrap security layers.
    pub fn unwrap(&self, _incoming: &[u8]) -> Result<Vec<u8>, SaslError> {
        Err(SaslError::InvalidState(
            "ANONYMOUS mechanism does not support wrap/unwrap".to_string(),
        ))
    }

    /// `ANONYMOUS` does not support wrap/unwrap security layers.
    pub fn wrap(&self, _outgoing: &[u8]) -> Result<Vec<u8>, SaslError> {
        Err(SaslError::InvalidState(
            "ANONYMOUS mechanism does not support wrap/unwrap".to_string(),
        ))
    }
}

impl SaslClientMechanism for CelebornAnonymousSaslClient {
    fn mechanism_name(&self) -> &str {
        ANONYMOUS
    }

    fn has_initial_response(&self) -> bool {
        false
    }

    fn evaluate_challenge(&mut self, challenge: &[u8]) -> Result<Vec<u8>, SaslError> {
        if challenge.len() > MAX_SASL_TOKEN_SIZE {
            return Err(SaslError::Protocol(format!(
                "SASL token exceeds maximum size of {MAX_SASL_TOKEN_SIZE} bytes"
            )));
        }
        if self.is_completed {
            return Err(SaslError::InvalidState(
                "Authentication has already completed.".to_string(),
            ));
        }
        self.is_completed = true;
        Ok(ANONYMOUS.as_bytes().to_vec())
    }

    fn is_complete(&self) -> bool {
        self.is_completed
    }

    fn get_negotiated_property(&self, _prop_name: &str) -> Option<String> {
        None
    }

    fn dispose(&mut self) {}
}

/// Factory for `ANONYMOUS` SASL servers, mirroring `AnonymousSaslServerFactory.java`.
#[derive(Debug, Clone, Copy, Default)]
pub struct AnonymousSaslServerFactory;

impl AnonymousSaslServerFactory {
    /// Creates a [`CelebornAnonymousSaslServer`] if `mechanism == "ANONYMOUS"`.
    pub fn create_sasl_server(&self, mechanism: &str) -> Option<CelebornAnonymousSaslServer> {
        if mechanism == ANONYMOUS {
            Some(CelebornAnonymousSaslServer::new())
        } else {
            None
        }
    }

    /// Returns supported mechanism names (`&["ANONYMOUS"]`).
    pub fn get_mechanism_names(&self) -> &'static [&'static str] {
        &[ANONYMOUS]
    }
}

/// Stateful `ANONYMOUS` SASL server mirroring
/// `AnonymousSaslServerFactory.CelebornAnonymousSaslServer`.
#[derive(Debug, Default)]
pub struct CelebornAnonymousSaslServer {
    is_completed: bool,
}

impl CelebornAnonymousSaslServer {
    /// Creates a new `ANONYMOUS` SASL server.
    pub fn new() -> Self {
        Self {
            is_completed: false,
        }
    }

    /// `ANONYMOUS` does not support wrap/unwrap security layers.
    pub fn unwrap(&self, _incoming: &[u8]) -> Result<Vec<u8>, SaslError> {
        Err(SaslError::InvalidState(
            "ANONYMOUS mechanism does not support wrap/unwrap".to_string(),
        ))
    }

    /// `ANONYMOUS` does not support wrap/unwrap security layers.
    pub fn wrap(&self, _outgoing: &[u8]) -> Result<Vec<u8>, SaslError> {
        Err(SaslError::InvalidState(
            "ANONYMOUS mechanism does not support wrap/unwrap".to_string(),
        ))
    }
}

impl SaslServerMechanism for CelebornAnonymousSaslServer {
    fn mechanism_name(&self) -> &str {
        ANONYMOUS
    }

    fn evaluate_response(&mut self, response: &[u8]) -> Result<Vec<u8>, SaslError> {
        if response.len() > MAX_SASL_TOKEN_SIZE {
            return Err(SaslError::Protocol(format!(
                "SASL token exceeds maximum size of {MAX_SASL_TOKEN_SIZE} bytes"
            )));
        }
        if self.is_completed {
            return Err(SaslError::InvalidState(
                "Authentication has already completed.".to_string(),
            ));
        }
        self.is_completed = true;
        Ok(Vec::new())
    }

    fn is_complete(&self) -> bool {
        self.is_completed
    }

    fn authorization_id(&self) -> Option<&str> {
        Some(ANONYMOUS)
    }

    fn get_negotiated_property(&self, _prop_name: &str) -> Option<String> {
        None
    }

    fn dispose(&mut self) {}
}

// ---------------------------------------------------------------------------
// RFC 2831 DIGEST-MD5 Core (Wire-Compatible with OpenJDK javax.security.sasl)
// ---------------------------------------------------------------------------

/// Callback abstraction for resolving client username/password/realm during `DIGEST-MD5`.
pub trait SaslClientCallbackHandler: Send {
    /// Returns the wire `username` value (Base64-encoded in Celeborn).
    fn username(&self) -> Result<String, SaslError>;

    /// Returns the encoded `password` value (Base64-encoded in Celeborn).
    fn password(&self) -> Result<String, SaslError>;

    /// Selects the realm to authenticate against given the server's offered realm(s).
    fn select_realm(&self, default_realm: &str, offered_realms: &[String]) -> String {
        offered_realms
            .first()
            .cloned()
            .unwrap_or_else(|| default_realm.to_string())
    }

    /// Optional explicit authorization ID (`authzid`). `None` omits `authzid` on the wire.
    fn authorization_id(&self) -> Option<String> {
        None
    }
}

/// Callback handler mirroring `CelebornSaslClient.ClientCallbackHandler`.
///
/// Base64-encodes both `id` and `password` using [`SaslUtils::encode_identifier`] and
/// [`SaslUtils::encode_password`], matching Java `CelebornSaslClient`.
#[derive(Clone)]
pub struct ClientCallbackHandler {
    id: String,
    password: String,
}

impl ClientCallbackHandler {
    /// Creates a new callback handler for raw `id` (`appId`) and `password` (shared secret).
    pub fn new(id: impl Into<String>, password: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            password: password.into(),
        }
    }

    /// Creates a callback handler from [`SaslCredentials`].
    pub fn from_credentials(creds: &SaslCredentials) -> Self {
        Self::new(creds.user_id(), creds.password())
    }
}

impl fmt::Debug for ClientCallbackHandler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientCallbackHandler")
            .field("id", &self.id)
            .field("password", &"*********(redacted)")
            .finish()
    }
}

impl SaslClientCallbackHandler for ClientCallbackHandler {
    fn username(&self) -> Result<String, SaslError> {
        trace!("SASL client callback: setting username");
        Ok(SaslUtils::encode_identifier(&self.id))
    }

    fn password(&self) -> Result<String, SaslError> {
        trace!("SASL client callback: setting password");
        Ok(SaslUtils::encode_password(&self.password))
    }
}

/// Result returned by [`SaslServerCallbackHandler::resolve_credentials`].
pub struct ResolvedServerCredentials {
    /// Decoded application identifier (e.g. `appId`) bound to the connection after authentication.
    pub app_id: String,
    /// Password string fed into RFC 2831 MD5 calculation (Base64-encoded secret in Celeborn).
    pub password: String,
}

impl fmt::Debug for ResolvedServerCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResolvedServerCredentials")
            .field("app_id", &self.app_id)
            .field("password", &"*********(redacted)")
            .finish()
    }
}

/// Callback abstraction for resolving server-side secrets and authorization during `DIGEST-MD5`.
pub trait SaslServerCallbackHandler: Send {
    /// Resolves the decoded `app_id` and expected encoded password from the wire `username`.
    fn resolve_credentials(
        &self,
        wire_username: &str,
    ) -> Result<ResolvedServerCredentials, SaslError>;

    /// Authorizes `auth_id` to act as `authz_id`, mirroring `AuthorizeCallback`.
    fn authorize(&self, auth_id: &str, authz_id: &str) -> Result<String, SaslError> {
        if auth_id == authz_id {
            debug!("SASL Authorization complete, authorized set to true");
            Ok(authz_id.to_string())
        } else {
            debug!("SASL Authorization complete, authorized set to false");
            Err(SaslError::AuthorizationFailed(format!(
                "authentication ID does not match authorization ID ({auth_id} != {authz_id})"
            )))
        }
    }
}

/// Server callback handler mirroring `CelebornSaslServer.DigestCallbackHandler`.
///
/// Decodes the Base64 wire `username` via [`SaslUtils::decode_identifier`], fetches the shared
/// secret from [`SecretRegistry`], encodes it via [`SaslUtils::encode_password`], and enforces
/// `authId == authzId` authorization.
pub struct DigestCallbackHandler {
    secret_registry: Arc<dyn SecretRegistry>,
}

impl DigestCallbackHandler {
    /// Creates a new `DigestCallbackHandler` backed by `secret_registry`.
    pub fn new(secret_registry: Arc<dyn SecretRegistry>) -> Self {
        Self { secret_registry }
    }
}

impl fmt::Debug for DigestCallbackHandler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DigestCallbackHandler").finish()
    }
}

impl SaslServerCallbackHandler for DigestCallbackHandler {
    fn resolve_credentials(
        &self,
        wire_username: &str,
    ) -> Result<ResolvedServerCredentials, SaslError> {
        trace!("SASL server callback: decoding username and fetching secret");
        let app_id = SaslUtils::decode_identifier(wire_username)?;
        let secret = self
            .secret_registry
            .get_secret_key(&app_id)
            .ok_or_else(|| SaslError::AppNotRegistered(app_id.clone()))?;
        Ok(ResolvedServerCredentials {
            app_id,
            password: SaslUtils::encode_password(&secret),
        })
    }
}

/// RFC 2831 digest calculation parameters.
struct DigestParams<'a> {
    username: &'a str,
    realm: &'a str,
    password: &'a str,
    nonce: &'a str,
    cnonce: &'a str,
    nc: &'a str,
    qop: &'a str,
    digest_uri: &'a str,
    authzid: Option<&'a str>,
    use_utf8: bool,
}

fn encode_digest_charset(value: &str, use_utf8: bool) -> Result<Vec<u8>, SaslError> {
    if use_utf8 {
        return Ok(value.as_bytes().to_vec());
    }
    let mut out = Vec::with_capacity(value.len());
    for ch in value.chars() {
        let code = u32::from(ch);
        if code > 0xFF {
            return Err(SaslError::Protocol(
                "non-ISO-8859-1 character encountered without charset=utf-8".to_string(),
            ));
        }
        out.push(code as u8);
    }
    Ok(out)
}

/// Computes the 32-char lowercase hex RFC 2831 digest (`response` when `is_client == true`,
/// `rspauth` when `is_client == false`).
fn compute_digest_value(params: &DigestParams<'_>, is_client: bool) -> Result<String, SaslError> {
    // H(username ":" realm ":" passwd) -> raw 16 bytes
    let mut h1 = Md5::new();
    h1.update(encode_digest_charset(params.username, params.use_utf8)?);
    h1.update(b":");
    h1.update(encode_digest_charset(params.realm, params.use_utf8)?);
    h1.update(b":");
    h1.update(encode_digest_charset(params.password, params.use_utf8)?);
    let urp: [u8; 16] = h1.finalize().into();

    // A1 = { H(username ":" realm ":" passwd), ":", nonce, ":", cnonce [ ":", authzid ] }
    let mut a1 = Md5::new();
    a1.update(urp);
    a1.update(b":");
    a1.update(params.nonce.as_bytes());
    a1.update(b":");
    a1.update(params.cnonce.as_bytes());
    if let Some(authzid) = params.authzid {
        a1.update(b":");
        a1.update(encode_digest_charset(authzid, params.use_utf8)?);
    }
    let ha1 = hex::encode(a1.finalize());

    // A2 = ("AUTHENTICATE:" | ":") digest-uri [ ":00000000000000000000000000000000" ]
    let mut a2 = Md5::new();
    if is_client {
        a2.update(b"AUTHENTICATE:");
    } else {
        a2.update(b":");
    }
    a2.update(params.digest_uri.as_bytes());
    if params.qop == "auth-int" || params.qop == "auth-conf" {
        a2.update(b":00000000000000000000000000000000");
    }
    let ha2 = hex::encode(a2.finalize());

    // HEX(KD(HEX(H(A1)), nonce ":" nc ":" cnonce ":" qop ":" HEX(H(A2))))
    let mut kd = Md5::new();
    kd.update(ha1.as_bytes());
    kd.update(b":");
    kd.update(params.nonce.as_bytes());
    kd.update(b":");
    kd.update(params.nc.as_bytes());
    kd.update(b":");
    kd.update(params.cnonce.as_bytes());
    kd.update(b":");
    kd.update(params.qop.as_bytes());
    kd.update(b":");
    kd.update(ha2.as_bytes());
    Ok(hex::encode(kd.finalize()))
}

/// Constant-time equality comparison for digest hex strings.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn generate_nonce() -> String {
    let mut bytes = [0u8; DIGEST_NONCE_BYTES];
    rand::rng().fill_bytes(&mut bytes);
    BASE64_STANDARD.encode(bytes)
}

fn format_quoted_string(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for ch in value.chars() {
        if ch == '\\' || ch == '"' {
            out.push('\\');
        }
        out.push(ch);
    }
    out.push('"');
    out
}

fn is_token_char(c: char) -> bool {
    let b = c as u32;
    (0x21..=0x7E).contains(&b)
        && !matches!(
            c,
            '(' | ')'
                | '<'
                | '>'
                | '@'
                | ','
                | ';'
                | ':'
                | '\\'
                | '"'
                | '/'
                | '['
                | ']'
                | '?'
                | '='
                | '{'
                | '}'
        )
}

/// Parses RFC 2831 comma-separated `key=value` directives.
///
/// Returns `(lowercase_key, unescaped_value, was_quoted)`.
fn parse_digest_directives(input: &[u8]) -> Result<Vec<(String, String, bool)>, SaslError> {
    if input.len() > MAX_SASL_TOKEN_SIZE {
        return Err(SaslError::Protocol(format!(
            "DIGEST-MD5 token exceeds maximum size of {MAX_SASL_TOKEN_SIZE} bytes"
        )));
    }

    // RFC 2831 permits UTF-8 or ISO-8859-1. Decode as UTF-8 when valid, falling back to
    // lossless ISO-8859-1 byte-to-char mapping.
    let owned_fallback;
    let text: &str = match std::str::from_utf8(input) {
        Ok(s) => s,
        Err(_) => {
            owned_fallback = input.iter().map(|&b| char::from(b)).collect::<String>();
            &owned_fallback
        }
    };

    let mut chars = text.chars().peekable();
    let mut directives = Vec::new();

    loop {
        // Skip linear whitespace and empty list separators.
        while let Some(&c) = chars.peek() {
            if matches!(c, ' ' | '\t' | '\r' | '\n' | ',') {
                chars.next();
            } else {
                break;
            }
        }
        if chars.peek().is_none() {
            break;
        }
        if directives.len() >= MAX_DIGEST_DIRECTIVES {
            return Err(SaslError::Protocol(format!(
                "DIGEST-MD5 token contains more than {MAX_DIGEST_DIRECTIVES} directives"
            )));
        }

        // Parse directive name.
        let mut key = String::new();
        while let Some(&c) = chars.peek() {
            if c == '=' || matches!(c, ' ' | '\t' | '\r' | '\n') {
                break;
            }
            if !is_token_char(c) {
                return Err(SaslError::Protocol(format!(
                    "invalid character '{c}' in DIGEST-MD5 directive name"
                )));
            }
            key.push(c.to_ascii_lowercase());
            chars.next();
        }
        if key.is_empty() {
            return Err(SaslError::Protocol(
                "empty DIGEST-MD5 directive name".to_string(),
            ));
        }

        // Skip whitespace before '='.
        while let Some(&c) = chars.peek() {
            if matches!(c, ' ' | '\t' | '\r' | '\n') {
                chars.next();
            } else {
                break;
            }
        }
        match chars.next() {
            Some('=') => {}
            _ => {
                return Err(SaslError::Protocol(format!(
                    "missing '=' after DIGEST-MD5 directive '{key}'"
                )));
            }
        }

        // Skip whitespace after '='.
        while let Some(&c) = chars.peek() {
            if matches!(c, ' ' | '\t' | '\r' | '\n') {
                chars.next();
            } else {
                break;
            }
        }

        // Parse quoted-string or unquoted token value.
        let (value, was_quoted) = match chars.peek().copied() {
            Some('"') => {
                chars.next(); // consume opening '"'
                let mut val = String::new();
                let mut closed = false;
                while let Some(c) = chars.next() {
                    if c == '\\' {
                        let escaped = chars.next().ok_or_else(|| {
                            SaslError::Protocol(format!(
                                "unterminated escape sequence in DIGEST-MD5 directive '{key}'"
                            ))
                        })?;
                        val.push(escaped);
                    } else if c == '"' {
                        closed = true;
                        break;
                    } else {
                        val.push(c);
                    }
                }
                if !closed {
                    return Err(SaslError::Protocol(format!(
                        "unterminated quoted string in DIGEST-MD5 directive '{key}'"
                    )));
                }
                (val, true)
            }
            Some(_) => {
                let mut val = String::new();
                while let Some(&c) = chars.peek() {
                    if c == ',' || matches!(c, ' ' | '\t' | '\r' | '\n') {
                        break;
                    }
                    val.push(c);
                    chars.next();
                }
                if val.is_empty() {
                    return Err(SaslError::Protocol(format!(
                        "empty value for DIGEST-MD5 directive '{key}'"
                    )));
                }
                (val, false)
            }
            None => {
                return Err(SaslError::Protocol(format!(
                    "missing value for DIGEST-MD5 directive '{key}'"
                )));
            }
        };

        directives.push((key, value, was_quoted));

        // Skip trailing whitespace; require ',' or EOF.
        while let Some(&c) = chars.peek() {
            if matches!(c, ' ' | '\t' | '\r' | '\n') {
                chars.next();
            } else {
                break;
            }
        }
        match chars.peek().copied() {
            Some(',') => {
                chars.next();
            }
            None => break,
            Some(other) => {
                return Err(SaslError::Protocol(format!(
                    "expected ',' after DIGEST-MD5 directive value, found '{other}'"
                )));
            }
        }
    }

    Ok(directives)
}

/// Computes the OpenJDK-compatible `digest-uri` (`protocol + "/" + serverName`).
///
/// Crucially, Celeborn calls `Sasl.createSaslClient(..., protocol=null, serverName="default", ...)`
/// and `Sasl.createSaslServer(..., protocol=null, serverName="default", ...)`. In OpenJDK
/// `DigestMD5Base`, `null + "/" + "default"` evaluates literally to `"null/default"`.
fn build_digest_uri(protocol: Option<&str>, server_name: &str) -> String {
    format!("{}/{}", protocol.unwrap_or("null"), server_name)
}

/// Validates the client's `digest-uri` against expected `protocol/server_name`.
fn validate_digest_uri(client_uri: &str, protocol: Option<&str>, server_name: &str) -> bool {
    let expected = build_digest_uri(protocol, server_name);
    if client_uri.eq_ignore_ascii_case(&expected) {
        return true;
    }
    // RFC 2831 Section 2.1.2 allows optional `/serv-name` suffix: `serv-type/host/serv-name`.
    let prefix = format!("{expected}/");
    client_uri.len() > prefix.len()
        && client_uri
            .get(..prefix.len())
            .is_some_and(|p| p.eq_ignore_ascii_case(&prefix))
}

fn validate_supported_qop(props: &BTreeMap<String, String>) -> Result<(), SaslError> {
    if let Some(qop_prop) = props.get(PROP_QOP) {
        let offers_auth = qop_prop
            .split(',')
            .map(str::trim)
            .any(|q| q.eq_ignore_ascii_case(QOP_AUTH));
        if !offers_auth {
            return Err(SaslError::Protocol(format!(
                "unsupported DIGEST-MD5 QOP configuration '{qop_prop}' (only 'auth' is supported)"
            )));
        }
    }
    Ok(())
}

enum DigestServerState {
    Initial,
    ChallengeSent {
        nonce: String,
    },
    Complete {
        authz_id: String,
        app_id: String,
        negotiated_qop: String,
    },
    Failed,
    Disposed,
}

/// RFC 2831 `DIGEST-MD5` SASL server engine wire-compatible with OpenJDK `DigestMD5Server`.
pub struct DigestMd5Server {
    protocol: Option<String>,
    server_name: String,
    realm: String,
    callback: Box<dyn SaslServerCallbackHandler>,
    state: DigestServerState,
    fixed_nonce: Option<String>,
}

impl DigestMd5Server {
    /// Creates a new `DIGEST-MD5` server using Celeborn's defaults (`protocol = None`,
    /// `server_name = DEFAULT_REALM`).
    pub fn new(
        props: &BTreeMap<String, String>,
        callback: Box<dyn SaslServerCallbackHandler>,
    ) -> Result<Self, SaslError> {
        Self::with_params(None, DEFAULT_REALM, props, callback)
    }

    /// Creates a new `DIGEST-MD5` server with explicit `protocol` and `server_name`.
    pub fn with_params(
        protocol: Option<&str>,
        server_name: &str,
        props: &BTreeMap<String, String>,
        callback: Box<dyn SaslServerCallbackHandler>,
    ) -> Result<Self, SaslError> {
        validate_supported_qop(props)?;
        Ok(Self {
            protocol: protocol.map(ToOwned::to_owned),
            server_name: server_name.to_string(),
            realm: server_name.to_string(),
            callback,
            state: DigestServerState::Initial,
            fixed_nonce: None,
        })
    }

    #[cfg(test)]
    fn with_fixed_nonce(mut self, nonce: impl Into<String>) -> Self {
        self.fixed_nonce = Some(nonce.into());
        self
    }

    fn format_challenge(&self, nonce: &str) -> Vec<u8> {
        format!(
            "realm={},nonce={},qop={},charset=utf-8,algorithm=md5-sess",
            format_quoted_string(&self.realm),
            format_quoted_string(nonce),
            format_quoted_string(QOP_AUTH),
        )
        .into_bytes()
    }
}

impl Drop for DigestMd5Server {
    fn drop(&mut self) {
        self.dispose();
    }
}

impl SaslServerMechanism for DigestMd5Server {
    fn mechanism_name(&self) -> &str {
        DIGEST_MD5
    }

    fn evaluate_response(&mut self, response: &[u8]) -> Result<Vec<u8>, SaslError> {
        if response.len() > MAX_SASL_TOKEN_SIZE {
            self.state = DigestServerState::Failed;
            return Err(SaslError::Protocol(format!(
                "DIGEST-MD5 response exceeds maximum size of {MAX_SASL_TOKEN_SIZE} bytes"
            )));
        }

        match std::mem::replace(&mut self.state, DigestServerState::Failed) {
            DigestServerState::Initial => {
                if !response.is_empty() {
                    return Err(SaslError::Protocol(
                        "DIGEST-MD5 does not support an initial client response".to_string(),
                    ));
                }
                let nonce = self.fixed_nonce.clone().unwrap_or_else(generate_nonce);
                let challenge = self.format_challenge(&nonce);
                self.state = DigestServerState::ChallengeSent { nonce };
                Ok(challenge)
            }
            DigestServerState::ChallengeSent {
                nonce: expected_nonce,
            } => {
                let directives = parse_digest_directives(response)?;

                // RFC 2831 Section 2.1.2 forbids duplicates of standard directives.
                let mut seen = HashSet::with_capacity(directives.len());
                let mut username: Option<String> = None;
                let mut realm: Option<String> = None;
                let mut nonce: Option<String> = None;
                let mut cnonce: Option<String> = None;
                let mut nc: Option<String> = None;
                let mut qop: Option<String> = None;
                let mut digest_uri: Option<String> = None;
                let mut client_response: Option<String> = None;
                let mut charset: Option<String> = None;
                let mut authzid: Option<String> = None;
                let mut maxbuf: Option<String> = None;
                let mut cipher: Option<String> = None;

                for (k, v, _quoted) in directives {
                    let is_single = matches!(
                        k.as_str(),
                        "username"
                            | "realm"
                            | "nonce"
                            | "cnonce"
                            | "nc"
                            | "qop"
                            | "digest-uri"
                            | "response"
                            | "charset"
                            | "authzid"
                            | "maxbuf"
                            | "cipher"
                    );
                    if is_single && !seen.insert(k.clone()) {
                        return Err(SaslError::Protocol(format!(
                            "duplicate DIGEST-MD5 directive '{k}'"
                        )));
                    }
                    match k.as_str() {
                        "username" => username = Some(v),
                        "realm" => realm = Some(v),
                        "nonce" => nonce = Some(v),
                        "cnonce" => cnonce = Some(v),
                        "nc" => nc = Some(v),
                        "qop" => qop = Some(v),
                        "digest-uri" => digest_uri = Some(v),
                        "response" => client_response = Some(v),
                        "charset" => charset = Some(v),
                        "authzid" => authzid = Some(v),
                        "maxbuf" => maxbuf = Some(v),
                        "cipher" => cipher = Some(v),
                        _ => {
                            // RFC 2831: ignore unknown auth-param directives.
                        }
                    }
                }

                let username = username.ok_or_else(|| {
                    SaslError::Protocol("DIGEST-MD5: missing 'username' directive".to_string())
                })?;
                let nonce = nonce.ok_or_else(|| {
                    SaslError::Protocol("DIGEST-MD5: missing 'nonce' directive".to_string())
                })?;
                let cnonce = cnonce.ok_or_else(|| {
                    SaslError::Protocol("DIGEST-MD5: missing 'cnonce' directive".to_string())
                })?;
                let nc = nc.ok_or_else(|| {
                    SaslError::Protocol("DIGEST-MD5: missing 'nc' directive".to_string())
                })?;
                let digest_uri = digest_uri.ok_or_else(|| {
                    SaslError::Protocol("DIGEST-MD5: missing 'digest-uri' directive".to_string())
                })?;
                let client_response = client_response.ok_or_else(|| {
                    SaslError::Protocol("DIGEST-MD5: missing 'response' directive".to_string())
                })?;

                if !constant_time_eq(nonce.as_bytes(), expected_nonce.as_bytes()) {
                    return Err(SaslError::AuthenticationFailed(
                        "DIGEST-MD5: nonce mismatch".to_string(),
                    ));
                }
                if cnonce.is_empty() {
                    return Err(SaslError::Protocol(
                        "DIGEST-MD5: empty 'cnonce' directive".to_string(),
                    ));
                }
                if nc.len() != 8 || !nc.bytes().all(|b| b.is_ascii_hexdigit()) {
                    return Err(SaslError::Protocol(format!(
                        "DIGEST-MD5: invalid 'nc' directive '{nc}'"
                    )));
                }
                if u32::from_str_radix(&nc, 16) != Ok(1) {
                    return Err(SaslError::AuthenticationFailed(format!(
                        "DIGEST-MD5: expected nc=00000001, got '{nc}'"
                    )));
                }

                let qop = qop.unwrap_or_else(|| QOP_AUTH.to_string());
                if qop != QOP_AUTH {
                    return Err(SaslError::Protocol(format!(
                        "DIGEST-MD5: unsupported qop '{qop}' (only 'auth' is supported)"
                    )));
                }
                if cipher.is_some() {
                    return Err(SaslError::Protocol(
                        "DIGEST-MD5: 'cipher' directive is not valid for qop=auth".to_string(),
                    ));
                }
                if let Some(ref mb) = maxbuf {
                    let parsed = mb.parse::<u32>().map_err(|_| {
                        SaslError::Protocol(format!("DIGEST-MD5: invalid maxbuf '{mb}'"))
                    })?;
                    if parsed == 0 {
                        return Err(SaslError::Protocol(
                            "DIGEST-MD5: maxbuf must be positive".to_string(),
                        ));
                    }
                }

                let use_utf8 = match charset.as_deref() {
                    Some(cs) if cs.eq_ignore_ascii_case("utf-8") => true,
                    Some(other) => {
                        return Err(SaslError::Protocol(format!(
                            "DIGEST-MD5: unsupported charset '{other}'"
                        )));
                    }
                    None => false,
                };

                let realm = realm.unwrap_or_default();
                if realm != self.realm {
                    return Err(SaslError::AuthenticationFailed(format!(
                        "DIGEST-MD5: realm mismatch (expected '{}', got '{}')",
                        self.realm, realm
                    )));
                }

                if !validate_digest_uri(&digest_uri, self.protocol.as_deref(), &self.server_name) {
                    return Err(SaslError::AuthenticationFailed(format!(
                        "DIGEST-MD5: digest-uri '{}' does not match expected '{}'",
                        digest_uri,
                        build_digest_uri(self.protocol.as_deref(), &self.server_name)
                    )));
                }

                if client_response.len() != 32
                    || !client_response.bytes().all(|b| b.is_ascii_hexdigit())
                {
                    return Err(SaslError::Protocol(
                        "DIGEST-MD5: invalid response digest length or encoding".to_string(),
                    ));
                }

                let creds = self.callback.resolve_credentials(&username)?;
                let authz_candidate = authzid.as_deref().unwrap_or(&username);
                let authorized_id = self.callback.authorize(&username, authz_candidate)?;

                let digest_params = DigestParams {
                    username: &username,
                    realm: &realm,
                    password: &creds.password,
                    nonce: &nonce,
                    cnonce: &cnonce,
                    nc: &nc,
                    qop: &qop,
                    digest_uri: &digest_uri,
                    authzid: authzid.as_deref(),
                    use_utf8,
                };

                let expected_response = compute_digest_value(&digest_params, true)?;
                let client_response_lower = client_response.to_ascii_lowercase();
                if !constant_time_eq(
                    client_response_lower.as_bytes(),
                    expected_response.as_bytes(),
                ) {
                    return Err(SaslError::AuthenticationFailed(
                        "DIGEST-MD5: digest response mismatch".to_string(),
                    ));
                }

                let rspauth = compute_digest_value(&digest_params, false)?;
                self.state = DigestServerState::Complete {
                    authz_id: authorized_id,
                    app_id: creds.app_id,
                    negotiated_qop: qop,
                };
                Ok(format!("rspauth={rspauth}").into_bytes())
            }
            DigestServerState::Complete { .. } => {
                self.state = DigestServerState::Disposed;
                Err(SaslError::InvalidState(
                    "DIGEST-MD5 server authentication has already completed".to_string(),
                ))
            }
            DigestServerState::Failed => Err(SaslError::InvalidState(
                "DIGEST-MD5 server authentication has already failed".to_string(),
            )),
            DigestServerState::Disposed => Err(SaslError::InvalidState(
                "DIGEST-MD5 server has been disposed".to_string(),
            )),
        }
    }

    fn is_complete(&self) -> bool {
        matches!(self.state, DigestServerState::Complete { .. })
    }

    fn authorization_id(&self) -> Option<&str> {
        match &self.state {
            DigestServerState::Complete { authz_id, .. } => Some(authz_id.as_str()),
            _ => None,
        }
    }

    fn authenticated_app_id(&self) -> Option<&str> {
        match &self.state {
            DigestServerState::Complete { app_id, .. } => Some(app_id.as_str()),
            _ => None,
        }
    }

    fn get_negotiated_property(&self, prop_name: &str) -> Option<String> {
        match &self.state {
            DigestServerState::Complete { negotiated_qop, .. } if prop_name == PROP_QOP => {
                Some(negotiated_qop.clone())
            }
            _ => None,
        }
    }

    fn dispose(&mut self) {
        self.state = DigestServerState::Disposed;
        self.fixed_nonce = None;
    }
}

enum DigestClientState {
    Initial,
    ResponseSent {
        expected_rspauth: String,
        negotiated_qop: String,
    },
    Complete {
        negotiated_qop: String,
    },
    Failed,
    Disposed,
}

/// RFC 2831 `DIGEST-MD5` SASL client engine wire-compatible with OpenJDK `DigestMD5Client`.
pub struct DigestMd5Client {
    protocol: Option<String>,
    server_name: String,
    callback: Box<dyn SaslClientCallbackHandler>,
    state: DigestClientState,
    fixed_cnonce: Option<String>,
}

impl DigestMd5Client {
    /// Creates a new `DIGEST-MD5` client using Celeborn's defaults (`protocol = None`,
    /// `server_name = DEFAULT_REALM`).
    pub fn new(
        props: &BTreeMap<String, String>,
        callback: Box<dyn SaslClientCallbackHandler>,
    ) -> Result<Self, SaslError> {
        Self::with_params(None, DEFAULT_REALM, props, callback)
    }

    /// Creates a new `DIGEST-MD5` client with explicit `protocol` and `server_name`.
    pub fn with_params(
        protocol: Option<&str>,
        server_name: &str,
        props: &BTreeMap<String, String>,
        callback: Box<dyn SaslClientCallbackHandler>,
    ) -> Result<Self, SaslError> {
        validate_supported_qop(props)?;
        Ok(Self {
            protocol: protocol.map(ToOwned::to_owned),
            server_name: server_name.to_string(),
            callback,
            state: DigestClientState::Initial,
            fixed_cnonce: None,
        })
    }

    #[cfg(test)]
    fn with_fixed_cnonce(mut self, cnonce: impl Into<String>) -> Self {
        self.fixed_cnonce = Some(cnonce.into());
        self
    }
}

impl Drop for DigestMd5Client {
    fn drop(&mut self) {
        self.dispose();
    }
}

impl SaslClientMechanism for DigestMd5Client {
    fn mechanism_name(&self) -> &str {
        DIGEST_MD5
    }

    fn has_initial_response(&self) -> bool {
        false
    }

    fn evaluate_challenge(&mut self, challenge: &[u8]) -> Result<Vec<u8>, SaslError> {
        if challenge.len() > MAX_SASL_TOKEN_SIZE {
            self.state = DigestClientState::Failed;
            return Err(SaslError::Protocol(format!(
                "DIGEST-MD5 challenge exceeds maximum size of {MAX_SASL_TOKEN_SIZE} bytes"
            )));
        }

        match std::mem::replace(&mut self.state, DigestClientState::Failed) {
            DigestClientState::Initial => {
                let directives = parse_digest_directives(challenge)?;

                let mut realms = Vec::new();
                let mut nonce: Option<String> = None;
                let mut qop_options: Option<String> = None;
                let mut charset: Option<String> = None;
                let mut algorithm: Option<String> = None;

                for (k, v, _quoted) in directives {
                    match k.as_str() {
                        "realm" => realms.push(v),
                        "nonce" => {
                            if nonce.is_some() {
                                return Err(SaslError::Protocol(
                                    "DIGEST-MD5 challenge contains duplicate 'nonce'".to_string(),
                                ));
                            }
                            nonce = Some(v);
                        }
                        "qop" => {
                            if qop_options.is_some() {
                                return Err(SaslError::Protocol(
                                    "DIGEST-MD5 challenge contains duplicate 'qop'".to_string(),
                                ));
                            }
                            qop_options = Some(v);
                        }
                        "charset" => {
                            if charset.is_some() {
                                return Err(SaslError::Protocol(
                                    "DIGEST-MD5 challenge contains duplicate 'charset'".to_string(),
                                ));
                            }
                            charset = Some(v);
                        }
                        "algorithm" => {
                            if algorithm.is_some() {
                                return Err(SaslError::Protocol(
                                    "DIGEST-MD5 challenge contains duplicate 'algorithm'"
                                        .to_string(),
                                ));
                            }
                            algorithm = Some(v);
                        }
                        "stale" | "maxbuf" | "cipher" => {}
                        _ => {}
                    }
                }

                let nonce = nonce.ok_or_else(|| {
                    SaslError::Protocol("DIGEST-MD5 challenge missing 'nonce'".to_string())
                })?;
                if nonce.is_empty() {
                    return Err(SaslError::Protocol(
                        "DIGEST-MD5 challenge contains empty 'nonce'".to_string(),
                    ));
                }

                match algorithm.as_deref() {
                    Some(alg) if alg.eq_ignore_ascii_case("md5-sess") => {}
                    Some(other) => {
                        return Err(SaslError::Protocol(format!(
                            "DIGEST-MD5 challenge has unsupported algorithm '{other}'"
                        )));
                    }
                    None => {
                        return Err(SaslError::Protocol(
                            "DIGEST-MD5 challenge missing 'algorithm'".to_string(),
                        ));
                    }
                }

                let use_utf8 = match charset.as_deref() {
                    Some(cs) if cs.eq_ignore_ascii_case("utf-8") => true,
                    Some(other) => {
                        return Err(SaslError::Protocol(format!(
                            "DIGEST-MD5 challenge has unsupported charset '{other}'"
                        )));
                    }
                    None => false,
                };

                if let Some(ref offered) = qop_options {
                    let has_auth = offered.split(',').map(str::trim).any(|q| q == QOP_AUTH);
                    if !has_auth {
                        return Err(SaslError::Protocol(format!(
                            "DIGEST-MD5 server did not offer qop='auth' (offered '{offered}')"
                        )));
                    }
                }

                let selected_realm = self.callback.select_realm(&self.server_name, &realms);
                let username = self.callback.username()?;
                let password = self.callback.password()?;
                let authzid = self.callback.authorization_id();
                let cnonce = self.fixed_cnonce.clone().unwrap_or_else(generate_nonce);
                let digest_uri = build_digest_uri(self.protocol.as_deref(), &self.server_name);

                let digest_params = DigestParams {
                    username: &username,
                    realm: &selected_realm,
                    password: &password,
                    nonce: &nonce,
                    cnonce: &cnonce,
                    nc: INITIAL_NONCE_COUNT,
                    qop: QOP_AUTH,
                    digest_uri: &digest_uri,
                    authzid: authzid.as_deref(),
                    use_utf8,
                };

                let response_hex = compute_digest_value(&digest_params, true)?;
                let expected_rspauth = compute_digest_value(&digest_params, false)?;

                let mut out = String::new();
                if use_utf8 {
                    out.push_str("charset=utf-8,");
                }
                out.push_str("username=");
                out.push_str(&format_quoted_string(&username));
                out.push_str(",realm=");
                out.push_str(&format_quoted_string(&selected_realm));
                out.push_str(",nonce=");
                out.push_str(&format_quoted_string(&nonce));
                out.push_str(",nc=");
                out.push_str(INITIAL_NONCE_COUNT);
                out.push_str(",cnonce=");
                out.push_str(&format_quoted_string(&cnonce));
                out.push_str(",digest-uri=");
                out.push_str(&format_quoted_string(&digest_uri));
                out.push_str(",response=");
                out.push_str(&response_hex);
                out.push_str(",qop=");
                out.push_str(QOP_AUTH);
                if let Some(ref az) = authzid {
                    out.push_str(",authzid=");
                    out.push_str(&format_quoted_string(az));
                }

                self.state = DigestClientState::ResponseSent {
                    expected_rspauth,
                    negotiated_qop: QOP_AUTH.to_string(),
                };
                Ok(out.into_bytes())
            }
            DigestClientState::ResponseSent {
                expected_rspauth,
                negotiated_qop,
            } => {
                let directives = parse_digest_directives(challenge)?;
                let mut rspauth: Option<String> = None;
                for (k, v, _quoted) in directives {
                    if k == "rspauth" {
                        if rspauth.is_some() {
                            return Err(SaslError::Protocol(
                                "DIGEST-MD5 server auth contains duplicate 'rspauth'".to_string(),
                            ));
                        }
                        rspauth = Some(v);
                    }
                }
                let rspauth = rspauth.ok_or_else(|| {
                    SaslError::AuthenticationFailed(
                        "DIGEST-MD5: server response missing 'rspauth'".to_string(),
                    )
                })?;
                let rspauth_lower = rspauth.to_ascii_lowercase();
                if !constant_time_eq(rspauth_lower.as_bytes(), expected_rspauth.as_bytes()) {
                    return Err(SaslError::AuthenticationFailed(
                        "DIGEST-MD5: server rspauth verification failed".to_string(),
                    ));
                }
                self.state = DigestClientState::Complete { negotiated_qop };
                Ok(Vec::new())
            }
            DigestClientState::Complete { .. } => {
                self.state = DigestClientState::Disposed;
                Err(SaslError::InvalidState(
                    "DIGEST-MD5 client authentication has already completed".to_string(),
                ))
            }
            DigestClientState::Failed => Err(SaslError::InvalidState(
                "DIGEST-MD5 client authentication has already failed".to_string(),
            )),
            DigestClientState::Disposed => Err(SaslError::InvalidState(
                "DIGEST-MD5 client has been disposed".to_string(),
            )),
        }
    }

    fn is_complete(&self) -> bool {
        matches!(self.state, DigestClientState::Complete { .. })
    }

    fn get_negotiated_property(&self, prop_name: &str) -> Option<String> {
        match &self.state {
            DigestClientState::Complete { negotiated_qop } if prop_name == PROP_QOP => {
                Some(negotiated_qop.clone())
            }
            _ => None,
        }
    }

    fn dispose(&mut self) {
        self.state = DigestClientState::Disposed;
        self.fixed_cnonce = None;
    }
}

// ---------------------------------------------------------------------------
// CelebornSaslClient & CelebornSaslServer
// ---------------------------------------------------------------------------

/// Stateful SASL client session for Celeborn, mirroring
/// `org.apache.celeborn.common.network.sasl.CelebornSaslClient`.
pub struct CelebornSaslClient {
    sasl_client: Option<Box<dyn SaslClientMechanism>>,
}

impl CelebornSaslClient {
    /// Creates a new `CelebornSaslClient` for `sasl_mechanism` (`"DIGEST-MD5"` or `"ANONYMOUS"`).
    pub fn new(
        sasl_mechanism: &str,
        sasl_props: Option<&BTreeMap<String, String>>,
        auth_callback: Option<Box<dyn SaslClientCallbackHandler>>,
    ) -> Result<Self, SaslError> {
        SaslUtils::initialize_sasl_providers();
        let default_props = BTreeMap::new();
        let props = sasl_props.unwrap_or(&default_props);

        let mechanism: Box<dyn SaslClientMechanism> = match sasl_mechanism {
            DIGEST_MD5 => {
                let cb = auth_callback.ok_or_else(|| {
                    SaslError::Protocol(
                        "DIGEST-MD5 client requires an authentication callback handler".to_string(),
                    )
                })?;
                Box::new(DigestMd5Client::new(props, cb)?)
            }
            ANONYMOUS => {
                let client = AnonymousSaslProvider::client_factory()
                    .create_sasl_client(&[ANONYMOUS])
                    .ok_or_else(|| SaslError::UnsupportedMechanism(ANONYMOUS.to_string()))?;
                Box::new(client)
            }
            other => {
                return Err(SaslError::UnsupportedMechanism(other.to_string()));
            }
        };

        Ok(Self {
            sasl_client: Some(mechanism),
        })
    }

    /// Convenience constructor for `DIGEST-MD5` connection authentication with [`SaslCredentials`].
    pub fn digest_md5(credentials: &SaslCredentials) -> Result<Self, SaslError> {
        let props = SaslUtils::default_sasl_client_props();
        Self::new(
            DIGEST_MD5,
            Some(&props),
            Some(Box::new(ClientCallbackHandler::from_credentials(
                credentials,
            ))),
        )
    }

    /// Convenience constructor for `ANONYMOUS` client authentication.
    pub fn anonymous() -> Result<Self, SaslError> {
        Self::new(ANONYMOUS, None, None)
    }

    /// Produces the initial token to start the SASL handshake (`firstToken()`).
    pub fn first_token(&mut self) -> Result<Vec<u8>, SaslError> {
        if let Some(ref mut client) = self.sasl_client {
            if client.has_initial_response() {
                return client.evaluate_challenge(EMPTY_BYTE_ARRAY);
            }
        }
        Ok(Vec::new())
    }

    /// Returns `true` once the SASL authentication exchange has completed.
    pub fn is_complete(&self) -> bool {
        self.sasl_client
            .as_ref()
            .is_some_and(|client| client.is_complete())
    }

    /// Returns the negotiated property value for `name` (e.g. `javax.security.sasl.qop`).
    pub fn get_negotiated_property(&self, name: &str) -> Option<String> {
        self.sasl_client
            .as_ref()
            .and_then(|client| client.get_negotiated_property(name))
    }

    /// Evaluates a server SASL challenge token and produces the client's response token.
    pub fn response(&mut self, token: &[u8]) -> Result<Vec<u8>, SaslError> {
        match self.sasl_client {
            Some(ref mut client) => client.evaluate_challenge(token),
            None => Ok(Vec::new()),
        }
    }

    /// Disposes of any security-sensitive state held by this SASL client.
    pub fn dispose(&mut self) {
        if let Some(mut client) = self.sasl_client.take() {
            client.dispose();
        }
    }
}

impl Drop for CelebornSaslClient {
    fn drop(&mut self) {
        self.dispose();
    }
}

impl fmt::Debug for CelebornSaslClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CelebornSaslClient")
            .field(
                "mechanism",
                &self.sasl_client.as_ref().map(|c| c.mechanism_name()),
            )
            .field("is_complete", &self.is_complete())
            .finish()
    }
}

/// Stateful SASL server session for Celeborn, mirroring
/// `org.apache.celeborn.common.network.sasl.CelebornSaslServer`.
pub struct CelebornSaslServer {
    sasl_server: Option<Box<dyn SaslServerMechanism>>,
}

impl CelebornSaslServer {
    /// Creates a new `CelebornSaslServer` for `sasl_mechanism` (`"DIGEST-MD5"` or `"ANONYMOUS"`).
    pub fn new(
        sasl_mechanism: &str,
        sasl_props: Option<&BTreeMap<String, String>>,
        callback_handler: Option<Box<dyn SaslServerCallbackHandler>>,
    ) -> Result<Self, SaslError> {
        SaslUtils::initialize_sasl_providers();
        let default_props = BTreeMap::new();
        let props = sasl_props.unwrap_or(&default_props);

        let mechanism: Box<dyn SaslServerMechanism> = match sasl_mechanism {
            DIGEST_MD5 => {
                let cb = callback_handler.ok_or_else(|| {
                    SaslError::Protocol("DIGEST-MD5 server requires a callback handler".to_string())
                })?;
                Box::new(DigestMd5Server::new(props, cb)?)
            }
            ANONYMOUS => {
                let server = AnonymousSaslProvider::server_factory()
                    .create_sasl_server(ANONYMOUS)
                    .ok_or_else(|| SaslError::UnsupportedMechanism(ANONYMOUS.to_string()))?;
                Box::new(server)
            }
            other => {
                return Err(SaslError::UnsupportedMechanism(other.to_string()));
            }
        };

        Ok(Self {
            sasl_server: Some(mechanism),
        })
    }

    /// Convenience constructor for `DIGEST-MD5` connection authentication backed by `secret_registry`.
    pub fn digest_md5(secret_registry: Arc<dyn SecretRegistry>) -> Result<Self, SaslError> {
        let props = SaslUtils::default_sasl_server_props();
        Self::new(
            DIGEST_MD5,
            Some(&props),
            Some(Box::new(DigestCallbackHandler::new(secret_registry))),
        )
    }

    /// Convenience constructor for `ANONYMOUS` server authentication.
    pub fn anonymous() -> Result<Self, SaslError> {
        Self::new(ANONYMOUS, None, None)
    }

    /// Returns `true` once the authentication exchange has completed successfully.
    pub fn is_complete(&self) -> bool {
        self.sasl_server
            .as_ref()
            .is_some_and(|server| server.is_complete())
    }

    /// Returns the negotiated property value for `name` (e.g. `javax.security.sasl.qop`).
    pub fn get_negotiated_property(&self, name: &str) -> Option<String> {
        self.sasl_server
            .as_ref()
            .and_then(|server| server.get_negotiated_property(name))
    }

    /// Returns the raw SASL authorization ID once complete.
    pub fn authorization_id(&self) -> Option<&str> {
        self.sasl_server
            .as_ref()
            .and_then(|server| server.authorization_id())
    }

    /// Returns the decoded Celeborn `appId` once `DIGEST-MD5` authentication completes.
    pub fn authenticated_app_id(&self) -> Option<&str> {
        self.sasl_server
            .as_ref()
            .and_then(|server| server.authenticated_app_id())
    }

    /// Evaluates a client SASL response token and returns the server's next challenge token.
    pub fn response(&mut self, token: &[u8]) -> Result<Vec<u8>, SaslError> {
        match self.sasl_server {
            Some(ref mut server) => server.evaluate_response(token),
            None => Ok(Vec::new()),
        }
    }

    /// Disposes of any security-sensitive state held by this SASL server.
    pub fn dispose(&mut self) {
        if let Some(mut server) = self.sasl_server.take() {
            server.dispose();
        }
    }
}

impl Drop for CelebornSaslServer {
    fn drop(&mut self) {
        self.dispose();
    }
}

impl fmt::Debug for CelebornSaslServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CelebornSaslServer")
            .field(
                "mechanism",
                &self.sasl_server.as_ref().map(|s| s.mechanism_name()),
            )
            .field("is_complete", &self.is_complete())
            .finish()
    }
}

// ---------------------------------------------------------------------------
// AbstractAuthRpcHandler & SaslRpcHandler
// ---------------------------------------------------------------------------

/// Strategy trait implementing the challenge-response step for [`AbstractAuthRpcHandler`].
pub trait AuthChallengeHandler: Send + Sync {
    /// Processes a single authentication message. Returns `true` when the connection has become
    /// fully authenticated.
    fn do_auth_challenge(
        &self,
        client: &dyn SaslClientContext,
        message: &RequestMessage,
        callback: &dyn RpcResponseCallback,
    ) -> bool;

    /// Called when the underlying client channel becomes inactive so handshake resources can be
    /// cleaned up.
    fn on_channel_inactive(&self, _client: &dyn SaslClientContext) {}
}

/// RPC handler wrapper that enforces authentication before delegating any data or control
/// messages to `delegate`.
///
/// Mirrors `org.apache.celeborn.common.network.server.AbstractAuthRpcHandler`:
/// - Unauthenticated calls to [`BaseMessageHandler::receive`] (non-RPC data/one-way frames such as
///   `PushData`, `PushMergedData`, `ChunkFetchRequest`, `OpenStream`, `OneWayMessage`) are always
///   rejected with [`SaslError::Unauthenticated`].
/// - Unauthenticated calls to [`BaseMessageHandler::receive_with_callback`] are routed to
///   [`AuthChallengeHandler::do_auth_challenge`] under a per-connection lock so a connection can
///   be authenticated at most once without races.
/// - Once authenticated, subsequent messages bypass the auth lock via a lock-free `Acquire` load
///   and delegate directly to `delegate`.
pub struct AbstractAuthRpcHandler<C: AuthChallengeHandler> {
    delegate: Arc<dyn BaseMessageHandler>,
    challenge: C,
    is_authenticated: AtomicBool,
    auth_lock: Mutex<()>,
}

impl<C: AuthChallengeHandler> AbstractAuthRpcHandler<C> {
    /// Wraps `delegate` with authentication challenge logic `challenge`.
    pub fn new(delegate: Arc<dyn BaseMessageHandler>, challenge: C) -> Self {
        Self {
            delegate,
            challenge,
            is_authenticated: AtomicBool::new(false),
            auth_lock: Mutex::new(()),
        }
    }

    /// Returns `true` if the connection has completed authentication.
    #[inline]
    pub fn is_authenticated(&self) -> bool {
        self.is_authenticated.load(Ordering::Acquire)
    }

    /// Returns a reference to the wrapped delegate handler.
    #[inline]
    pub fn delegate(&self) -> &Arc<dyn BaseMessageHandler> {
        &self.delegate
    }

    /// Returns a reference to the underlying challenge handler.
    #[inline]
    pub fn challenge(&self) -> &C {
        &self.challenge
    }
}

impl<C: AuthChallengeHandler> BaseMessageHandler for AbstractAuthRpcHandler<C> {
    fn receive(
        &self,
        client: &dyn SaslClientContext,
        message: RequestMessage,
    ) -> Result<(), SaslError> {
        if self.is_authenticated() {
            trace!(client_id = ?client.client_id(), "Already authenticated. Delegating message");
            self.delegate.receive(client, message)
        } else {
            Err(SaslError::Unauthenticated(
                "Unauthenticated call to receive().".to_string(),
            ))
        }
    }

    fn receive_with_callback(
        &self,
        client: &dyn SaslClientContext,
        message: RequestMessage,
        callback: Arc<dyn RpcResponseCallback>,
    ) -> Result<(), SaslError> {
        if self.is_authenticated() {
            trace!(client_id = ?client.client_id(), "Already authenticated. Delegating RPC");
            return self
                .delegate
                .receive_with_callback(client, message, callback);
        }

        let _guard = self.auth_lock.lock();
        if self.is_authenticated() {
            drop(_guard);
            trace!(client_id = ?client.client_id(), "Already authenticated. Delegating RPC");
            return self
                .delegate
                .receive_with_callback(client, message, callback);
        }

        let authed = self
            .challenge
            .do_auth_challenge(client, &message, callback.as_ref());
        if authed {
            self.is_authenticated.store(true, Ordering::Release);
        }
        Ok(())
    }

    fn check_registered(&self) -> bool {
        self.delegate.check_registered()
    }

    fn channel_active(&self, client: &dyn SaslClientContext) {
        self.delegate.channel_active(client);
    }

    fn channel_inactive(&self, client: &dyn SaslClientContext) {
        self.delegate.channel_inactive(client);
        self.challenge.on_channel_inactive(client);
    }

    fn exception_caught(&self, cause: &str, client: &dyn SaslClientContext) {
        self.delegate.exception_caught(cause, client);
    }
}

/// Per-connection SASL challenge processor backing [`SaslRpcHandler`].
pub struct SaslAuthChallenge {
    conf: TransportConf,
    secret_registry: Arc<dyn SecretRegistry>,
    mechanism: String,
    sasl_server: Mutex<Option<CelebornSaslServer>>,
}

impl SaslAuthChallenge {
    fn new(
        conf: TransportConf,
        secret_registry: Arc<dyn SecretRegistry>,
        mechanism: impl Into<String>,
    ) -> Self {
        Self {
            conf,
            secret_registry,
            mechanism: mechanism.into(),
            sasl_server: Mutex::new(None),
        }
    }

    /// Disposes any active `CelebornSaslServer` session.
    pub fn cleanup(&self) {
        let mut guard = self.sasl_server.lock();
        if let Some(mut server) = guard.take() {
            server.dispose();
        }
    }

    /// Returns the transport configuration.
    #[inline]
    pub fn conf(&self) -> &TransportConf {
        &self.conf
    }

    /// Returns the secret registry.
    #[inline]
    pub fn secret_registry(&self) -> &Arc<dyn SecretRegistry> {
        &self.secret_registry
    }

    /// Returns the configured SASL mechanism name.
    #[inline]
    pub fn mechanism(&self) -> &str {
        &self.mechanism
    }

    fn parse_sasl_request(message: &RequestMessage) -> Result<PbSaslRequest, SaslError> {
        let rpc_request = match message {
            RequestMessage::RpcRequest(req) => req,
            other => {
                return Err(SaslError::Unauthenticated(format!(
                    "expected RpcRequest for SASL handshake, got {}",
                    other.msg_type()
                )));
            }
        };

        let body_size = rpc_request.body().size();
        // Bound the raw protobuf wrapper before copying/decoding.
        let max_wrapper_size = (MAX_SASL_TOKEN_SIZE + 1024) as u64;
        if body_size > max_wrapper_size {
            return Err(SaslError::Protocol(format!(
                "SASL RpcRequest body size {body_size} exceeds maximum allowed {max_wrapper_size}"
            )));
        }

        let raw_bytes = rpc_request
            .body()
            .to_bytes()
            .map_err(|e| SaslError::Transport(e.to_string()))?;
        let transport_msg = TransportMessage::from_bytes(raw_bytes)?;
        if transport_msg.message_type() != Some(ProtoMessageType::SaslRequest) {
            return Err(SaslError::Unauthenticated(format!(
                "expected SASL_REQUEST during authentication, got messageType={}",
                transport_msg.message_type_value()
            )));
        }

        match transport_msg.get_parsed_payload()? {
            ParsedPayload::SaslRequest(req) => Ok(req),
            _ => Err(SaslError::Protocol(
                "failed to decode PbSaslRequest payload".to_string(),
            )),
        }
    }
}

impl AuthChallengeHandler for SaslAuthChallenge {
    fn do_auth_challenge(
        &self,
        client: &dyn SaslClientContext,
        message: &RequestMessage,
        callback: &dyn RpcResponseCallback,
    ) -> bool {
        let sasl_message = match Self::parse_sasl_request(message) {
            Ok(req) => req,
            Err(err) => {
                error!(
                    peer = ?client.peer_addr(),
                    error = %err,
                    "Error while parsing SASL message"
                );
                self.cleanup();
                callback.on_failure(err);
                return false;
            }
        };

        if !sasl_message.method.is_empty() && sasl_message.method != self.mechanism {
            let err = SaslError::UnsupportedMechanism(format!(
                "requested '{}', server configured for '{}'",
                sasl_message.method, self.mechanism
            ));
            error!(peer = ?client.peer_addr(), error = %err, "SASL mechanism mismatch");
            self.cleanup();
            callback.on_failure(err);
            return false;
        }

        let mut server_guard = self.sasl_server.lock();
        if server_guard.is_none() {
            let created = match self.mechanism.as_str() {
                DIGEST_MD5 => CelebornSaslServer::digest_md5(Arc::clone(&self.secret_registry)),
                ANONYMOUS => CelebornSaslServer::anonymous(),
                other => Err(SaslError::UnsupportedMechanism(other.to_string())),
            };
            match created {
                Ok(server) => *server_guard = Some(server),
                Err(err) => {
                    error!(peer = ?client.peer_addr(), error = %err, "Failed to create SASL server");
                    callback.on_failure(err);
                    return false;
                }
            }
        }

        let server = server_guard
            .as_mut()
            .expect("SASL server initialized above");
        let response_bytes = match server.response(&sasl_message.payload) {
            Ok(resp) => resp,
            Err(err) => {
                error!(peer = ?client.peer_addr(), error = %err, "SASL authentication challenge failed");
                if let Some(mut s) = server_guard.take() {
                    s.dispose();
                }
                callback.on_failure(err);
                return false;
            }
        };

        let is_complete = server.is_complete();
        if is_complete {
            // Bind authenticated appId to the connection strictly after cryptographic verification
            // succeeds so an unauthenticated peer can never spoof a connection's client_id.
            if let Some(app_id) = server.authenticated_app_id() {
                client.set_client_id(app_id.to_string());
            } else if let Some(authz_id) = server.authorization_id() {
                client.set_client_id(authz_id.to_string());
            }
            debug!(
                peer = ?client.peer_addr(),
                client_id = ?client.client_id(),
                "SASL authentication successful for channel"
            );
            if let Some(mut s) = server_guard.take() {
                s.dispose();
            }
        }
        drop(server_guard);

        callback.on_success(Bytes::from(response_bytes));
        is_complete
    }

    fn on_channel_inactive(&self, _client: &dyn SaslClientContext) {
        self.cleanup();
    }
}

/// RPC handler that performs SASL authentication (`DIGEST-MD5` by default) before delegating
/// subsequent messages to a child [`BaseMessageHandler`].
///
/// Mirrors `org.apache.celeborn.common.network.sasl.SaslRpcHandler`.
pub struct SaslRpcHandler {
    inner: AbstractAuthRpcHandler<SaslAuthChallenge>,
}

impl SaslRpcHandler {
    /// Creates a new `SaslRpcHandler` enforcing `DIGEST-MD5` authentication against
    /// `secret_registry` before delegating to `delegate`.
    pub fn new(
        conf: TransportConf,
        delegate: Arc<dyn BaseMessageHandler>,
        secret_registry: Arc<dyn SecretRegistry>,
    ) -> Self {
        Self::with_mechanism(conf, delegate, secret_registry, DIGEST_MD5)
    }

    /// Creates a new `SaslRpcHandler` configured for an explicit SASL mechanism (e.g.
    /// [`DIGEST_MD5`] or [`ANONYMOUS`]).
    pub fn with_mechanism(
        conf: TransportConf,
        delegate: Arc<dyn BaseMessageHandler>,
        secret_registry: Arc<dyn SecretRegistry>,
        mechanism: impl Into<String>,
    ) -> Self {
        let challenge = SaslAuthChallenge::new(conf, secret_registry, mechanism);
        Self {
            inner: AbstractAuthRpcHandler::new(delegate, challenge),
        }
    }

    /// Returns `true` if the connection has successfully completed SASL authentication.
    #[inline]
    pub fn is_authenticated(&self) -> bool {
        self.inner.is_authenticated()
    }

    /// Disposes any active `CelebornSaslServer` session.
    pub fn cleanup(&self) {
        self.inner.challenge().cleanup();
    }

    /// Returns the transport configuration.
    #[inline]
    pub fn conf(&self) -> &TransportConf {
        self.inner.challenge().conf()
    }

    /// Returns the secret registry.
    #[inline]
    pub fn secret_registry(&self) -> &Arc<dyn SecretRegistry> {
        self.inner.challenge().secret_registry()
    }

    /// Returns the underlying [`AbstractAuthRpcHandler`].
    #[inline]
    pub fn as_auth_handler(&self) -> &AbstractAuthRpcHandler<SaslAuthChallenge> {
        &self.inner
    }
}

impl BaseMessageHandler for SaslRpcHandler {
    fn receive(
        &self,
        client: &dyn SaslClientContext,
        message: RequestMessage,
    ) -> Result<(), SaslError> {
        self.inner.receive(client, message)
    }

    fn receive_with_callback(
        &self,
        client: &dyn SaslClientContext,
        message: RequestMessage,
        callback: Arc<dyn RpcResponseCallback>,
    ) -> Result<(), SaslError> {
        self.inner.receive_with_callback(client, message, callback)
    }

    fn check_registered(&self) -> bool {
        self.inner.check_registered()
    }

    fn channel_active(&self, client: &dyn SaslClientContext) {
        self.inner.channel_active(client);
    }

    fn channel_inactive(&self, client: &dyn SaslClientContext) {
        self.inner.channel_inactive(client);
    }

    fn exception_caught(&self, cause: &str, client: &dyn SaslClientContext) {
        self.inner.exception_caught(cause, client);
    }
}

// ---------------------------------------------------------------------------
// SaslServerBootstrap & SaslClientBootstrap
// ---------------------------------------------------------------------------

/// Server bootstrap that wraps each accepted client connection's handler in a fresh
/// [`SaslRpcHandler`].
///
/// Mirrors `org.apache.celeborn.common.network.sasl.SaslServerBootstrap`.
pub struct SaslServerBootstrap {
    conf: TransportConf,
    secret_registry: Arc<dyn SecretRegistry>,
    mechanism: String,
}

impl SaslServerBootstrap {
    /// Creates a new `SaslServerBootstrap` enforcing `DIGEST-MD5` authentication.
    pub fn new(conf: TransportConf, secret_registry: Arc<dyn SecretRegistry>) -> Self {
        Self {
            conf,
            secret_registry,
            mechanism: DIGEST_MD5.to_string(),
        }
    }

    /// Creates a new `SaslServerBootstrap` with an explicit SASL mechanism.
    pub fn with_mechanism(
        conf: TransportConf,
        secret_registry: Arc<dyn SecretRegistry>,
        mechanism: impl Into<String>,
    ) -> Self {
        Self {
            conf,
            secret_registry,
            mechanism: mechanism.into(),
        }
    }

    /// Returns the transport configuration.
    #[inline]
    pub fn conf(&self) -> &TransportConf {
        &self.conf
    }

    /// Returns the secret registry.
    #[inline]
    pub fn secret_registry(&self) -> &Arc<dyn SecretRegistry> {
        &self.secret_registry
    }
}

impl TransportServerBootstrap for SaslServerBootstrap {
    fn do_bootstrap(&self, delegate: Arc<dyn BaseMessageHandler>) -> Arc<dyn BaseMessageHandler> {
        Arc::new(SaslRpcHandler::with_mechanism(
            self.conf.clone(),
            delegate,
            Arc::clone(&self.secret_registry),
            self.mechanism.clone(),
        ))
    }
}

/// Client bootstrap that performs SASL authentication on a newly created connection before
/// returning it for data/control RPCs.
///
/// Mirrors `org.apache.celeborn.common.network.sasl.SaslClientBootstrap`.
#[derive(Debug, Clone)]
pub struct SaslClientBootstrap {
    conf: TransportConf,
    app_id: String,
    sasl_credentials: SaslCredentials,
    mechanism: String,
}

impl SaslClientBootstrap {
    /// Creates a new `SaslClientBootstrap` using `DIGEST-MD5` connection authentication.
    pub fn new(
        conf: TransportConf,
        app_id: impl Into<String>,
        sasl_credentials: SaslCredentials,
    ) -> Self {
        Self {
            conf,
            app_id: app_id.into(),
            sasl_credentials,
            mechanism: DIGEST_MD5.to_string(),
        }
    }

    /// Creates a new `SaslClientBootstrap` using an explicit SASL mechanism.
    pub fn with_mechanism(
        conf: TransportConf,
        app_id: impl Into<String>,
        sasl_credentials: SaslCredentials,
        mechanism: impl Into<String>,
    ) -> Self {
        Self {
            conf,
            app_id: app_id.into(),
            sasl_credentials,
            mechanism: mechanism.into(),
        }
    }

    /// Returns the configured application ID.
    #[inline]
    pub fn app_id(&self) -> &str {
        &self.app_id
    }

    /// Returns the configured SASL credentials.
    #[inline]
    pub fn sasl_credentials(&self) -> &SaslCredentials {
        &self.sasl_credentials
    }

    /// Returns the configured SASL timeout from [`TransportConf`].
    pub fn sasl_timeout(&self) -> Duration {
        self.conf
            .sasl_timeout()
            .unwrap_or_else(|_| Duration::from_secs(30))
    }

    fn build_sasl_client(&self) -> Result<CelebornSaslClient, SaslError> {
        match self.mechanism.as_str() {
            DIGEST_MD5 => CelebornSaslClient::digest_md5(&self.sasl_credentials),
            ANONYMOUS => CelebornSaslClient::anonymous(),
            other => Err(SaslError::UnsupportedMechanism(other.to_string())),
        }
    }

    fn encode_sasl_request(&self, payload: Vec<u8>, first_token: bool) -> Bytes {
        let pb_req = PbSaslRequest {
            method: if first_token {
                self.mechanism.clone()
            } else {
                String::new()
            },
            auth_type: PbAuthType::ConnectionAuth as i32,
            payload: Bytes::from(payload),
        };
        TransportMessage::from_proto(ProtoMessageType::SaslRequest, &pb_req).to_bytes()
    }

    /// Performs the async SASL challenge-response handshake over `client` and binds `app_id` on
    /// success.
    pub async fn do_bootstrap_async<T: SaslRpcTransport + ?Sized>(
        &self,
        client: &T,
    ) -> Result<(), SaslError> {
        let timeout = self.sasl_timeout();
        let mut sasl_client = self.build_sasl_client()?;
        let mut payload = sasl_client.first_token()?;
        let mut first_token = true;

        // Guard against an endless handshake with a misbehaving server.
        let mut rounds = 0usize;
        const MAX_HANDSHAKE_ROUNDS: usize = 8;

        let result: Result<(), SaslError> =
            async {
                while !sasl_client.is_complete() {
                    rounds += 1;
                    if rounds > MAX_HANDSHAKE_ROUNDS {
                        return Err(SaslError::Protocol(
                            "SASL handshake exceeded maximum round trips".to_string(),
                        ));
                    }
                    let msg_bytes = self.encode_sasl_request(payload, first_token);
                    let response =
                        match tokio::time::timeout(timeout, client.send_rpc(msg_bytes, timeout))
                            .await
                        {
                            Ok(Ok(resp)) => resp,
                            Ok(Err(err)) => return Err(err),
                            Err(_) => {
                                return Err(SaslError::Timeout(format!(
                                    "SASL RPC timed out after {} ms",
                                    timeout.as_millis()
                                )));
                            }
                        };
                    payload = sasl_client.response(response.as_ref())?;
                    first_token = false;
                }
                client.set_client_id(self.app_id.clone());
                Ok(())
            }
            .await;

        sasl_client.dispose();
        result
    }

    /// Performs the blocking SASL challenge-response handshake over `client` and binds `app_id` on
    /// success.
    pub fn do_bootstrap_sync<T: BlockingSaslRpcTransport + ?Sized>(
        &self,
        client: &T,
    ) -> Result<(), SaslError> {
        let timeout = self.sasl_timeout();
        let mut sasl_client = self.build_sasl_client()?;
        let mut payload = sasl_client.first_token()?;
        let mut first_token = true;
        let mut rounds = 0usize;
        const MAX_HANDSHAKE_ROUNDS: usize = 8;

        let result: Result<(), SaslError> = (|| {
            while !sasl_client.is_complete() {
                rounds += 1;
                if rounds > MAX_HANDSHAKE_ROUNDS {
                    return Err(SaslError::Protocol(
                        "SASL handshake exceeded maximum round trips".to_string(),
                    ));
                }
                let msg_bytes = self.encode_sasl_request(payload, first_token);
                let response = client.send_rpc_sync(msg_bytes, timeout)?;
                payload = sasl_client.response(response.as_ref())?;
                first_token = false;
            }
            client.set_client_id(self.app_id.clone());
            Ok(())
        })();

        sasl_client.dispose();
        result
    }
}

impl TransportClientBootstrap for SaslClientBootstrap {
    fn do_bootstrap<'a>(
        &'a self,
        client: &'a dyn SaslRpcTransport,
    ) -> Pin<Box<dyn Future<Output = Result<(), SaslError>> + Send + 'a>> {
        Box::pin(self.do_bootstrap_async(client))
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::atomic::AtomicUsize;

    use crate::common::conf::CelebornConf;
    use crate::proto::pb::PbOpenStream;

    use crate::transport::buffers::{ManagedBuffer, NettyManagedBuffer};
    use crate::transport::protocol::{
        ChunkFetchRequest, OneWayMessage, OpenStream, PushData, PushMergedData, RpcRequest,
        StreamChunkSlice,
    };

    fn test_transport_conf() -> TransportConf {
        TransportConf::new("push", CelebornConf::new())
    }

    // -----------------------------------------------------------------------
    // Helper mocks for bootstrap and handler tests
    // -----------------------------------------------------------------------

    #[derive(Default)]
    struct RecordingCallback {
        result: Mutex<Option<Result<Bytes, SaslError>>>,
    }

    impl RecordingCallback {
        fn new() -> Arc<Self> {
            Arc::new(Self::default())
        }

        fn take(&self) -> Result<Bytes, SaslError> {
            self.result
                .lock()
                .take()
                .expect("callback should have been invoked")
        }
    }

    impl RpcResponseCallback for RecordingCallback {
        fn on_success(&self, response: Bytes) {
            *self.result.lock() = Some(Ok(response));
        }

        fn on_failure(&self, error: SaslError) {
            *self.result.lock() = Some(Err(error));
        }
    }

    struct RecordingDelegate {
        registered: AtomicBool,
        rpc_calls: AtomicUsize,
        non_rpc_calls: AtomicUsize,
        active_calls: AtomicUsize,
        inactive_calls: AtomicUsize,
        exception_calls: AtomicUsize,
        last_client_id: Mutex<Option<String>>,
    }

    impl RecordingDelegate {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                registered: AtomicBool::new(true),
                rpc_calls: AtomicUsize::new(0),
                non_rpc_calls: AtomicUsize::new(0),
                active_calls: AtomicUsize::new(0),
                inactive_calls: AtomicUsize::new(0),
                exception_calls: AtomicUsize::new(0),
                last_client_id: Mutex::new(None),
            })
        }
    }

    impl BaseMessageHandler for RecordingDelegate {
        fn receive(
            &self,
            client: &dyn SaslClientContext,
            _message: RequestMessage,
        ) -> Result<(), SaslError> {
            self.non_rpc_calls.fetch_add(1, Ordering::SeqCst);
            *self.last_client_id.lock() = client.client_id();
            Ok(())
        }

        fn receive_with_callback(
            &self,
            client: &dyn SaslClientContext,
            _message: RequestMessage,
            callback: Arc<dyn RpcResponseCallback>,
        ) -> Result<(), SaslError> {
            self.rpc_calls.fetch_add(1, Ordering::SeqCst);
            *self.last_client_id.lock() = client.client_id();
            callback.on_success(Bytes::from_static(b"delegate-ok"));
            Ok(())
        }

        fn check_registered(&self) -> bool {
            self.registered.load(Ordering::SeqCst)
        }

        fn channel_active(&self, _client: &dyn SaslClientContext) {
            self.active_calls.fetch_add(1, Ordering::SeqCst);
        }

        fn channel_inactive(&self, _client: &dyn SaslClientContext) {
            self.inactive_calls.fetch_add(1, Ordering::SeqCst);
        }

        fn exception_caught(&self, _cause: &str, _client: &dyn SaslClientContext) {
            self.exception_calls.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// In-memory loopback transport connecting a client bootstrap directly to a server
    /// [`BaseMessageHandler`] (`SaslRpcHandler`).
    struct LoopbackSaslTransport {
        client_state: ConnectionAuthState,
        server_state: ConnectionAuthState,
        server_handler: Arc<dyn BaseMessageHandler>,
        next_req_id: std::sync::atomic::AtomicI64,
        recorded_requests: Mutex<Vec<PbSaslRequest>>,
        delay: Option<Duration>,
    }

    impl LoopbackSaslTransport {
        fn new(server_handler: Arc<dyn BaseMessageHandler>) -> Self {
            Self {
                client_state: ConnectionAuthState::new(),
                server_state: ConnectionAuthState::new(),
                server_handler,
                next_req_id: std::sync::atomic::AtomicI64::new(1),
                recorded_requests: Mutex::new(Vec::new()),
                delay: None,
            }
        }

        fn with_delay(mut self, delay: Duration) -> Self {
            self.delay = Some(delay);
            self
        }

        fn dispatch_once(&self, payload: Bytes) -> Result<Bytes, SaslError> {
            if let Ok(tm) = TransportMessage::from_bytes(payload.clone()) {
                if let Ok(ParsedPayload::SaslRequest(req)) = tm.get_parsed_payload() {
                    self.recorded_requests.lock().push(req);
                }
            }
            let req_id = self.next_req_id.fetch_add(1, Ordering::SeqCst);
            let rpc = RequestMessage::RpcRequest(RpcRequest::new(
                req_id,
                ManagedBuffer::Netty(NettyManagedBuffer::new(payload)),
            ));
            let cb = RecordingCallback::new();
            self.server_handler
                .receive_with_callback(&self.server_state, rpc, cb.clone())?;
            cb.take()
        }
    }

    impl SaslClientContext for LoopbackSaslTransport {
        fn client_id(&self) -> Option<String> {
            self.client_state.client_id()
        }

        fn set_client_id(&self, client_id: String) {
            self.client_state.set_client_id(client_id);
        }
    }

    impl BlockingSaslRpcTransport for LoopbackSaslTransport {
        fn send_rpc_sync(&self, payload: Bytes, timeout: Duration) -> Result<Bytes, SaslError> {
            if let Some(delay) = self.delay {
                if delay > timeout {
                    return Err(SaslError::Timeout(format!(
                        "simulated sync timeout after {} ms",
                        timeout.as_millis()
                    )));
                }
            }
            self.dispatch_once(payload)
        }
    }

    impl SaslRpcTransport for LoopbackSaslTransport {
        fn send_rpc<'a>(
            &'a self,
            payload: Bytes,
            _timeout: Duration,
        ) -> Pin<Box<dyn Future<Output = Result<Bytes, SaslError>> + Send + 'a>> {
            Box::pin(async move {
                if let Some(delay) = self.delay {
                    tokio::time::sleep(delay).await;
                }
                self.dispatch_once(payload)
            })
        }
    }

    // -----------------------------------------------------------------------
    // Unit Tests
    // -----------------------------------------------------------------------

    #[test]
    fn sasl_utils_encoding_and_defaults() {
        for raw in [
            "",
            "a",
            "ab",
            "abc",
            "app-1",
            "application_1700000000000_0001",
            "用户-αβ",
        ] {
            let encoded = SaslUtils::encode_identifier(raw);
            let decoded = SaslUtils::decode_identifier(&encoded).unwrap();
            assert_eq!(decoded, raw);
            assert_eq!(SaslUtils::encode_password(raw), encoded);
        }

        assert!(SaslUtils::decode_identifier("!!!not-base64!!!").is_err());

        let client_props = SaslUtils::default_sasl_client_props();
        assert_eq!(client_props.get(PROP_QOP).map(String::as_str), Some("auth"));
        assert!(!client_props.contains_key(PROP_SERVER_AUTH));

        let server_props = SaslUtils::default_sasl_server_props();
        assert_eq!(server_props.get(PROP_QOP).map(String::as_str), Some("auth"));
        assert_eq!(
            server_props.get(PROP_SERVER_AUTH).map(String::as_str),
            Some("true")
        );

        assert_eq!(
            SaslUtils::extract_app_id_from_shuffle_key("application_1700_0001-42"),
            Some("application_1700_0001")
        );
        assert_eq!(
            SaslUtils::extract_app_id_from_shuffle_key("app-with-dashes-0"),
            Some("app-with-dashes")
        );
        assert_eq!(SaslUtils::extract_app_id_from_shuffle_key("no_dash"), None);
        assert_eq!(SaslUtils::extract_app_id_from_shuffle_key("-0"), None);
        assert_eq!(SaslUtils::extract_app_id_from_shuffle_key("app-"), None);
    }

    #[test]
    fn sasl_credentials_redacts_password_in_debug() {
        let creds = SaslCredentials::new("app-123", "super-secret-password");
        assert_eq!(creds.user_id(), "app-123");
        assert_eq!(creds.password(), "super-secret-password");
        let debug_str = format!("{creds:?}");
        assert!(debug_str.contains("app-123"));
        assert!(!debug_str.contains("super-secret-password"));
        assert!(debug_str.contains("redacted"));
    }

    #[test]
    fn secret_registry_impl_lifecycle_and_duplicate_rejection() {
        let registry = SecretRegistryImpl::new();
        assert!(registry.is_empty());
        assert!(registry.registration_enabled());
        assert!(!registry.is_registered("app-1"));
        assert_eq!(registry.get_secret_key("app-1"), None);

        registry.register("app-1", "secret-1").unwrap();
        assert!(registry.is_registered("app-1"));
        assert_eq!(
            registry.get_secret_key("app-1").as_deref(),
            Some("secret-1")
        );
        assert_eq!(registry.len(), 1);

        // Re-registration must fail matching Java SecretRegistryImpl.
        let dup = registry.register("app-1", "secret-2");
        assert!(matches!(dup, Err(SaslError::AppAlreadyRegistered(ref id)) if id == "app-1"));
        assert_eq!(
            registry.get_secret_key("app-1").as_deref(),
            Some("secret-1")
        );

        // Debug output must not leak secrets.
        let dbg = format!("{registry:?}");
        assert!(!dbg.contains("secret-1"));

        registry.unregister("app-1");
        assert!(!registry.is_registered("app-1"));
        assert_eq!(registry.get_secret_key("app-1"), None);

        // Re-registering after unregister succeeds.
        registry.register("app-1", "secret-2").unwrap();
        assert_eq!(
            registry.get_secret_key("app-1").as_deref(),
            Some("secret-2")
        );
    }

    /// Verifies exact byte-level conformance to the official RFC 2831 Section 4 worked example.
    #[test]
    fn rfc2831_section4_official_test_vector() {
        struct RawClientCb;
        impl SaslClientCallbackHandler for RawClientCb {
            fn username(&self) -> Result<String, SaslError> {
                Ok("chris".to_string())
            }
            fn password(&self) -> Result<String, SaslError> {
                Ok("secret".to_string())
            }
        }

        struct RawServerCb;
        impl SaslServerCallbackHandler for RawServerCb {
            fn resolve_credentials(
                &self,
                wire_username: &str,
            ) -> Result<ResolvedServerCredentials, SaslError> {
                assert_eq!(wire_username, "chris");
                Ok(ResolvedServerCredentials {
                    app_id: "chris".to_string(),
                    password: "secret".to_string(),
                })
            }
        }

        let props = SaslUtils::default_sasl_client_props();
        let mut server = DigestMd5Server::with_params(
            Some("imap"),
            "elwood.innosoft.com",
            &props,
            Box::new(RawServerCb),
        )
        .unwrap()
        .with_fixed_nonce("OA6MG9tEQGm2hh");

        let mut client = DigestMd5Client::with_params(
            Some("imap"),
            "elwood.innosoft.com",
            &props,
            Box::new(RawClientCb),
        )
        .unwrap()
        .with_fixed_cnonce("OA6MHXh6VqTrRk");

        // Step 1: Server sends challenge.
        let challenge = server.evaluate_response(&[]).unwrap();
        let challenge_str = std::str::from_utf8(&challenge).unwrap();
        assert!(challenge_str.contains(r#"realm="elwood.innosoft.com""#));
        assert!(challenge_str.contains(r#"nonce="OA6MG9tEQGm2hh""#));
        assert!(challenge_str.contains(r#"qop="auth""#));
        assert!(challenge_str.contains("algorithm=md5-sess"));
        assert!(!server.is_complete());

        // Step 2: Client responds; verify exact RFC 2831 response hex.
        let client_resp = client.evaluate_challenge(&challenge).unwrap();
        let client_resp_str = std::str::from_utf8(&client_resp).unwrap();
        assert!(
            client_resp_str.contains("response=d388dad90d4bbd760a152321f2143af7"),
            "unexpected RFC 2831 client response: {client_resp_str}"
        );
        assert!(client_resp_str.contains(r#"digest-uri="imap/elwood.innosoft.com""#));
        assert!(client_resp_str.contains("qop=auth"));
        assert!(!client.is_complete());

        // Step 3: Server verifies and returns exact RFC 2831 rspauth hex.
        let server_rspauth = server.evaluate_response(&client_resp).unwrap();
        assert_eq!(
            std::str::from_utf8(&server_rspauth).unwrap(),
            "rspauth=ea40f60335c427b5527b84dbabcdfffd"
        );
        assert!(server.is_complete());
        assert_eq!(server.authenticated_app_id(), Some("chris"));
        assert_eq!(
            server.get_negotiated_property(PROP_QOP).as_deref(),
            Some("auth")
        );

        // Step 4: Client verifies rspauth and completes.
        let final_token = client.evaluate_challenge(&server_rspauth).unwrap();
        assert!(final_token.is_empty());
        assert!(client.is_complete());
        assert_eq!(
            client.get_negotiated_property(PROP_QOP).as_deref(),
            Some("auth")
        );
    }

    /// Verifies exact wire format compatibility with OpenJDK's `DigestMD5Client` and
    /// `DigestMD5Server` when Celeborn passes `protocol = null`, `serverName = "default"`,
    /// and Base64-encoded username/password (including `=` padding in Base64).
    #[test]
    fn openjdk_celeborn_digest_md5_wire_compatibility() {
        let app_id = "app-1"; // Base64 is "YXBwLTE=" (contains '=' padding!)
        let secret = "s3cr3t!@#=="; // Base64 is "czNjcjN0IUAjPT0="

        let registry = Arc::new(SecretRegistryImpl::new());
        registry.register(app_id, secret).unwrap();

        let creds = SaslCredentials::new(app_id, secret);
        let mut server = CelebornSaslServer::digest_md5(registry).unwrap();
        let mut client = CelebornSaslClient::digest_md5(&creds).unwrap();

        // Client firstToken() is empty because DIGEST-MD5 hasInitialResponse() == false.
        let first = client.first_token().unwrap();
        assert!(first.is_empty());

        // Server produces challenge with realm="default", qop="auth", charset=utf-8, algorithm=md5-sess.
        let challenge = server.response(&first).unwrap();
        let challenge_str = std::str::from_utf8(&challenge).unwrap();
        assert!(challenge_str.contains(r#"realm="default""#));
        assert!(challenge_str.contains(r#"qop="auth""#));
        assert!(challenge_str.contains("charset=utf-8"));
        assert!(challenge_str.contains("algorithm=md5-sess"));
        assert!(!server.is_complete());

        // Client produces OpenJDK-compatible digest-response with digest-uri="null/default" and
        // Base64-encoded username.
        let client_resp = client.response(&challenge).unwrap();
        let client_resp_str = std::str::from_utf8(&client_resp).unwrap();
        assert!(
            client_resp_str.contains(r#"digest-uri="null/default""#),
            "expected OpenJDK null/default digest-uri: {client_resp_str}"
        );
        assert!(
            client_resp_str.contains(r#"username="YXBwLTE=""#),
            "expected base64-encoded username with padding: {client_resp_str}"
        );
        assert!(client_resp_str.contains("charset=utf-8"));
        assert!(client_resp_str.contains("nc=00000001"));
        assert!(client_resp_str.contains("qop=auth"));
        assert!(!client.is_complete());

        // Server verifies digest and emits rspauth=<32-hex>.
        let rspauth = server.response(&client_resp).unwrap();
        let rspauth_str = std::str::from_utf8(&rspauth).unwrap();
        assert!(rspauth_str.starts_with("rspauth="));
        assert_eq!(rspauth_str.len(), "rspauth=".len() + 32);
        assert!(server.is_complete());
        assert_eq!(server.authenticated_app_id(), Some(app_id));
        assert_eq!(server.authorization_id(), Some("YXBwLTE="));

        // Client verifies rspauth and finishes.
        let done = client.response(&rspauth).unwrap();
        assert!(done.is_empty());
        assert!(client.is_complete());

        // Further calls after completion must fail cleanly.
        assert!(server.response(&[]).is_err());
        assert!(client.response(&[]).is_err());

        server.dispose();
        client.dispose();
        assert!(!server.is_complete());
        assert!(!client.is_complete());
    }

    #[test]
    fn digest_md5_accepts_simulated_jvm_client_and_optional_directives() {
        let app_id = "application_1700000000000_0007";
        let secret = "my-shared-secret";
        let registry = Arc::new(SecretRegistryImpl::new());
        registry.register(app_id, secret).unwrap();

        let mut server = CelebornSaslServer::digest_md5(registry).unwrap();
        let challenge = server.response(&[]).unwrap();
        let parsed = parse_digest_directives(&challenge).unwrap();
        let nonce = parsed
            .iter()
            .find(|(k, _, _)| k == "nonce")
            .map(|(_, v, _)| v.clone())
            .unwrap();

        // Simulate an OpenJDK client sending extra whitespace, maxbuf, quoted authzid == username,
        // and different directive ordering.
        let enc_user = SaslUtils::encode_identifier(app_id);
        let enc_pass = SaslUtils::encode_password(secret);
        let cnonce = "JvmClientNonce123456==";
        let params = DigestParams {
            username: &enc_user,
            realm: DEFAULT_REALM,
            password: &enc_pass,
            nonce: &nonce,
            cnonce,
            nc: "00000001",
            qop: "auth",
            digest_uri: "null/default",
            authzid: Some(&enc_user),
            use_utf8: true,
        };
        let resp_hex = compute_digest_value(&params, true).unwrap();
        let expected_rspauth = compute_digest_value(&params, false).unwrap();

        let wire = format!(
            r#"qop=auth, maxbuf=65536, nonce="{nonce}", cnonce="{cnonce}", nc=00000001, digest-uri="null/default", username="{enc_user}", authzid="{enc_user}", realm="default", charset=utf-8, response={resp_hex}"#
        );
        let out = server.response(wire.as_bytes()).unwrap();
        assert_eq!(
            std::str::from_utf8(&out).unwrap(),
            format!("rspauth={expected_rspauth}")
        );
        assert!(server.is_complete());
        assert_eq!(server.authenticated_app_id(), Some(app_id));
    }

    #[test]
    fn digest_md5_rejects_invalid_credentials_tampering_and_impersonation() {
        let registry = Arc::new(SecretRegistryImpl::new());
        registry.register("app-1", "correct-secret").unwrap();
        registry.register("app-2", "other-secret").unwrap();

        // 1. Wrong password
        {
            let mut server = CelebornSaslServer::digest_md5(registry.clone()).unwrap();
            let mut client =
                CelebornSaslClient::digest_md5(&SaslCredentials::new("app-1", "wrong-secret"))
                    .unwrap();
            let ch = server.response(&[]).unwrap();
            let resp = client.response(&ch).unwrap();
            let err = server.response(&resp).unwrap_err();
            assert!(matches!(err, SaslError::AuthenticationFailed(_)));
            assert!(!server.is_complete());
        }

        // 2. Unregistered appId
        {
            let mut server = CelebornSaslServer::digest_md5(registry.clone()).unwrap();
            let mut client =
                CelebornSaslClient::digest_md5(&SaslCredentials::new("unknown-app", "any"))
                    .unwrap();
            let ch = server.response(&[]).unwrap();
            let resp = client.response(&ch).unwrap();
            let err = server.response(&resp).unwrap_err();
            assert!(matches!(err, SaslError::AppNotRegistered(ref id) if id == "unknown-app"));
            assert!(!server.is_complete());
        }

        // 3. Cross-app authzid impersonation attempt (authenticated as app-1, authzid = app-2)
        {
            struct ImpersonatingClientCb;
            impl SaslClientCallbackHandler for ImpersonatingClientCb {
                fn username(&self) -> Result<String, SaslError> {
                    Ok(SaslUtils::encode_identifier("app-1"))
                }
                fn password(&self) -> Result<String, SaslError> {
                    Ok(SaslUtils::encode_password("correct-secret"))
                }
                fn authorization_id(&self) -> Option<String> {
                    Some(SaslUtils::encode_identifier("app-2"))
                }
            }
            let mut server = CelebornSaslServer::digest_md5(registry.clone()).unwrap();
            let props = SaslUtils::default_sasl_client_props();
            let mut client = CelebornSaslClient::new(
                DIGEST_MD5,
                Some(&props),
                Some(Box::new(ImpersonatingClientCb)),
            )
            .unwrap();
            let ch = server.response(&[]).unwrap();
            let resp = client.response(&ch).unwrap();
            let err = server.response(&resp).unwrap_err();
            assert!(matches!(err, SaslError::AuthorizationFailed(_)));
            assert!(!server.is_complete());
        }

        // 4. Client rejects tampered rspauth from server
        {
            let mut server = CelebornSaslServer::digest_md5(registry.clone()).unwrap();
            let mut client =
                CelebornSaslClient::digest_md5(&SaslCredentials::new("app-1", "correct-secret"))
                    .unwrap();
            let ch = server.response(&[]).unwrap();
            let _resp = client.response(&ch).unwrap();
            let err = client
                .response(b"rspauth=00000000000000000000000000000000")
                .unwrap_err();
            assert!(matches!(err, SaslError::AuthenticationFailed(_)));
            assert!(!client.is_complete());
        }

        // 5. Non-empty initial client token rejected
        {
            let mut server = CelebornSaslServer::digest_md5(registry.clone()).unwrap();
            let err = server.response(b"unexpected-initial-token").unwrap_err();
            assert!(matches!(err, SaslError::Protocol(_)));
        }

        // 6. Nonce mismatch, bad nc, bad qop, wrong digest-uri, duplicate directive
        {
            let mut server = CelebornSaslServer::digest_md5(registry.clone()).unwrap();
            let _ch = server.response(&[]).unwrap();
            let bad = br#"username="YXBwLTE=",realm="default",nonce="wrong",cnonce="abc",nc=00000001,qop=auth,digest-uri="null/default",response=0123456789abcdef0123456789abcdef,charset=utf-8"#;
            assert!(matches!(
                server.response(bad),
                Err(SaslError::AuthenticationFailed(_))
            ));
        }
        {
            let mut server = CelebornSaslServer::digest_md5(registry.clone()).unwrap();
            let ch = server.response(&[]).unwrap();
            let nonce = parse_digest_directives(&ch)
                .unwrap()
                .into_iter()
                .find(|(k, _, _)| k == "nonce")
                .unwrap()
                .1;
            let bad_nc = format!(
                r#"username="YXBwLTE=",realm="default",nonce="{nonce}",cnonce="abc",nc=00000002,qop=auth,digest-uri="null/default",response=0123456789abcdef0123456789abcdef,charset=utf-8"#
            );
            assert!(matches!(
                server.response(bad_nc.as_bytes()),
                Err(SaslError::AuthenticationFailed(_))
            ));
        }
        {
            let mut server = CelebornSaslServer::digest_md5(registry.clone()).unwrap();
            let ch = server.response(&[]).unwrap();
            let nonce = parse_digest_directives(&ch)
                .unwrap()
                .into_iter()
                .find(|(k, _, _)| k == "nonce")
                .unwrap()
                .1;
            let bad_uri = format!(
                r#"username="YXBwLTE=",realm="default",nonce="{nonce}",cnonce="abc",nc=00000001,qop=auth,digest-uri="http/evil",response=0123456789abcdef0123456789abcdef,charset=utf-8"#
            );
            assert!(matches!(
                server.response(bad_uri.as_bytes()),
                Err(SaslError::AuthenticationFailed(_))
            ));
        }
        {
            let mut server = CelebornSaslServer::digest_md5(registry).unwrap();
            let ch = server.response(&[]).unwrap();
            let nonce = parse_digest_directives(&ch)
                .unwrap()
                .into_iter()
                .find(|(k, _, _)| k == "nonce")
                .unwrap()
                .1;
            let dup = format!(
                r#"username="YXBwLTE=",username="YXBwLTI=",realm="default",nonce="{nonce}",cnonce="abc",nc=00000001,qop=auth,digest-uri="null/default",response=0123456789abcdef0123456789abcdef,charset=utf-8"#
            );
            assert!(matches!(
                server.response(dup.as_bytes()),
                Err(SaslError::Protocol(_))
            ));
        }
    }

    #[test]
    fn directive_parser_handles_escapes_and_rejects_malformed_inputs() {
        let parsed = parse_digest_directives(
            br#"realm="def\"a\\ult", nonce="abc=123==", qop = "auth,auth-conf" , algorithm=md5-sess"#,
        )
        .unwrap();
        assert_eq!(parsed.len(), 4);
        assert_eq!(parsed[0], ("realm".into(), r#"def"a\ult"#.into(), true));
        assert_eq!(parsed[1], ("nonce".into(), "abc=123==".into(), true));
        assert_eq!(parsed[2], ("qop".into(), "auth,auth-conf".into(), true));
        assert_eq!(parsed[3], ("algorithm".into(), "md5-sess".into(), false));

        // Unterminated quote
        assert!(parse_digest_directives(br#"realm="unterminated"#).is_err());
        // Unterminated escape
        assert!(parse_digest_directives(br#"realm="abc\"#).is_err());
        // Missing '='
        assert!(parse_digest_directives(br#"realm"#).is_err());
        // Missing value
        assert!(parse_digest_directives(br#"realm="#).is_err());
        // Oversized token rejected without panic
        let huge = vec![b'a'; MAX_SASL_TOKEN_SIZE + 1];
        assert!(parse_digest_directives(&huge).is_err());
    }

    #[test]
    fn anonymous_sasl_provider_factories_and_handlers() {
        AnonymousSaslProvider::initialize_if_needed();
        assert!(AnonymousSaslProvider::is_initialized());
        assert_eq!(AnonymousSaslProvider::NAME, "AnonymousSasl");

        let client_factory = AnonymousSaslProvider::client_factory();
        assert_eq!(client_factory.get_mechanism_names(), &[ANONYMOUS]);
        assert!(client_factory.create_sasl_client(&["PLAIN"]).is_none());
        let anon_client = client_factory.create_sasl_client(&[ANONYMOUS]).unwrap();
        assert_eq!(anon_client.mechanism_name(), ANONYMOUS);
        assert!(!anon_client.has_initial_response());
        assert!(anon_client.wrap(b"x").is_err());
        assert!(anon_client.unwrap(b"x").is_err());

        let server_factory = AnonymousSaslProvider::server_factory();
        assert_eq!(server_factory.get_mechanism_names(), &[ANONYMOUS]);
        assert!(server_factory.create_sasl_server("PLAIN").is_none());
        let anon_server = server_factory.create_sasl_server(ANONYMOUS).unwrap();
        assert_eq!(anon_server.mechanism_name(), ANONYMOUS);
        assert_eq!(anon_server.authorization_id(), Some(ANONYMOUS));
        assert!(anon_server.wrap(b"x").is_err());
        assert!(anon_server.unwrap(b"x").is_err());

        // Via CelebornSaslClient / CelebornSaslServer wrappers
        let mut client = CelebornSaslClient::anonymous().unwrap();
        let mut server = CelebornSaslServer::anonymous().unwrap();
        let first = client.first_token().unwrap();
        assert!(first.is_empty());

        let server_resp = server.response(&first).unwrap();
        assert!(server_resp.is_empty());
        assert!(server.is_complete());
        assert_eq!(server.authorization_id(), Some(ANONYMOUS));

        let client_resp = client.response(&server_resp).unwrap();
        assert_eq!(client_resp, b"ANONYMOUS");
        assert!(client.is_complete());

        // Second call fails cleanly.
        assert!(server.response(&[]).is_err());
        assert!(client.response(&[]).is_err());
    }

    #[tokio::test]
    async fn sasl_bootstrap_end_to_end_and_cross_app_isolation() {
        let registry = Arc::new(SecretRegistryImpl::new());
        registry.register("app-1", "secret-1").unwrap();
        registry.register("app-2", "secret-2").unwrap();

        let conf = test_transport_conf();
        let delegate = RecordingDelegate::new();
        let server_bootstrap = SaslServerBootstrap::new(conf.clone(), registry.clone());
        let handler = server_bootstrap.do_bootstrap(delegate.clone());

        let transport = LoopbackSaslTransport::new(handler.clone());
        let client_bootstrap =
            SaslClientBootstrap::new(conf, "app-1", SaslCredentials::new("app-1", "secret-1"));

        // Before authentication: all non-RPC data-plane messages MUST be rejected.
        let unauth_push =
            RequestMessage::PushData(PushData::new(0, "app-1-0", "0-0", ManagedBuffer::empty()));
        assert!(matches!(
            handler.receive(&transport.server_state, unauth_push),
            Err(SaslError::Unauthenticated(_))
        ));
        let unauth_fetch =
            RequestMessage::ChunkFetchRequest(ChunkFetchRequest::new(StreamChunkSlice::new(1, 0)));
        assert!(matches!(
            handler.receive(&transport.server_state, unauth_fetch),
            Err(SaslError::Unauthenticated(_))
        ));
        assert_eq!(delegate.non_rpc_calls.load(Ordering::SeqCst), 0);

        // Run async SASL client bootstrap against server bootstrap.
        client_bootstrap.do_bootstrap(&transport).await.unwrap();

        // Verify exact wire sequence: 2 RPC round trips, first has method="DIGEST-MD5", second has method="".
        let recorded = transport.recorded_requests.lock();
        assert_eq!(recorded.len(), 2);
        assert_eq!(recorded[0].method, DIGEST_MD5);
        assert_eq!(recorded[0].auth_type, PbAuthType::ConnectionAuth as i32);
        assert!(recorded[0].payload.is_empty());
        assert_eq!(recorded[1].method, "");
        assert_eq!(recorded[1].auth_type, PbAuthType::ConnectionAuth as i32);
        assert!(!recorded[1].payload.is_empty());
        drop(recorded);

        // Both client and server connections have authenticated appId bound.
        assert_eq!(transport.client_id().as_deref(), Some("app-1"));
        assert_eq!(transport.server_state.client_id().as_deref(), Some("app-1"));

        // Post-auth: data-plane & RPC calls now delegate cleanly.
        let auth_push =
            RequestMessage::PushData(PushData::new(0, "app-1-0", "0-0", ManagedBuffer::empty()));
        handler.receive(&transport.server_state, auth_push).unwrap();
        assert_eq!(delegate.non_rpc_calls.load(Ordering::SeqCst), 1);

        let rpc_cb = RecordingCallback::new();
        let app_rpc = RequestMessage::RpcRequest(RpcRequest::new(99, ManagedBuffer::empty()));
        handler
            .receive_with_callback(&transport.server_state, app_rpc, rpc_cb.clone())
            .unwrap();
        assert_eq!(rpc_cb.take().unwrap(), Bytes::from_static(b"delegate-ok"));
        assert_eq!(delegate.rpc_calls.load(Ordering::SeqCst), 1);
        assert_eq!(delegate.last_client_id.lock().as_deref(), Some("app-1"));

        // Cross-app isolation checks on the authenticated connection.
        assert!(handler.check_auth(&transport.server_state, "app-1").is_ok());
        assert!(check_auth_for_shuffle_key(&transport.server_state, "app-1-0").is_ok());
        assert!(require_auth(&transport.server_state, "app-1").is_ok());

        let cross_app_err = handler
            .check_auth(&transport.server_state, "app-2")
            .unwrap_err();
        assert_eq!(
            cross_app_err.to_string(),
            "Client for app-1 not authorized for application app-2."
        );
        assert!(matches!(
            check_auth_for_shuffle_key(&transport.server_state, "app-2-0"),
            Err(SaslError::UnauthorizedApp { ref client_id, ref app_id })
                if client_id == "app-1" && app_id == "app-2"
        ));
    }

    #[test]
    fn sasl_bootstrap_sync_and_per_connection_isolation() {
        let registry = Arc::new(SecretRegistryImpl::new());
        registry.register("app-a", "secret-a").unwrap();
        registry.register("app-b", "secret-b").unwrap();

        let conf = test_transport_conf();
        let delegate = RecordingDelegate::new();
        let server_bootstrap = SaslServerBootstrap::new(conf.clone(), registry);

        // Two independent connections from the same SaslServerBootstrap.
        let handler_a = server_bootstrap.do_bootstrap(delegate.clone());
        let handler_b = server_bootstrap.do_bootstrap(delegate.clone());

        let conn_a = LoopbackSaslTransport::new(handler_a.clone());
        let conn_b = LoopbackSaslTransport::new(handler_b.clone());

        let boot_a = SaslClientBootstrap::new(
            conf.clone(),
            "app-a",
            SaslCredentials::new("app-a", "secret-a"),
        );
        boot_a.do_bootstrap_sync(&conn_a).unwrap();

        // Connection A is authenticated as app-a, while Connection B is STILL unauthenticated!
        assert_eq!(conn_a.server_state.client_id().as_deref(), Some("app-a"));
        assert_eq!(conn_b.server_state.client_id(), None);
        assert!(matches!(
            handler_b.receive(
                &conn_b.server_state,
                RequestMessage::OneWayMessage(OneWayMessage::new(ManagedBuffer::empty())),
            ),
            Err(SaslError::Unauthenticated(_))
        ));

        // Authenticate Connection B as app-b.
        let boot_b =
            SaslClientBootstrap::new(conf, "app-b", SaslCredentials::new("app-b", "secret-b"));
        boot_b.do_bootstrap_sync(&conn_b).unwrap();
        assert_eq!(conn_b.server_state.client_id().as_deref(), Some("app-b"));
        assert!(check_auth(&conn_a.server_state, "app-b").is_err());
        assert!(check_auth(&conn_b.server_state, "app-a").is_err());
    }

    #[test]
    fn unauthenticated_non_sasl_rpcs_and_malformed_frames_rejected_without_panic() {
        let registry = Arc::new(SecretRegistryImpl::new());
        registry.register("app-1", "secret-1").unwrap();

        let delegate = RecordingDelegate::new();
        let handler = SaslRpcHandler::new(test_transport_conf(), delegate.clone(), registry);
        let client_state = ConnectionAuthState::new();

        // 1. RpcRequest carrying a non-SASL TransportMessage (OpenStream)
        let open_stream = PbOpenStream {
            shuffle_key: "app-1-0".to_string(),
            file_name: "0-0-0".to_string(),
            start_index: 0,
            end_index: 1,
            initial_credit: 0,
            read_local_shuffle: false,
        };
        let open_bytes =
            TransportMessage::from_proto(ProtoMessageType::OpenStream, &open_stream).to_bytes();
        let cb1 = RecordingCallback::new();
        handler
            .receive_with_callback(
                &client_state,
                RequestMessage::RpcRequest(RpcRequest::new(
                    1,
                    ManagedBuffer::Netty(NettyManagedBuffer::new(open_bytes)),
                )),
                cb1.clone(),
            )
            .unwrap();
        assert!(matches!(cb1.take(), Err(SaslError::Unauthenticated(_))));
        assert!(!handler.is_authenticated());
        assert_eq!(client_state.client_id(), None);

        // 2. RpcRequest carrying truncated garbage bytes
        let cb2 = RecordingCallback::new();
        handler
            .receive_with_callback(
                &client_state,
                RequestMessage::RpcRequest(RpcRequest::new(
                    2,
                    ManagedBuffer::Netty(NettyManagedBuffer::from_slice(b"\x01\x02\x03")),
                )),
                cb2.clone(),
            )
            .unwrap();
        assert!(cb2.take().is_err());
        assert!(!handler.is_authenticated());

        // 3. RpcRequest with wrong SASL mechanism
        let wrong_mech = PbSaslRequest {
            method: "PLAIN".to_string(),
            auth_type: PbAuthType::ConnectionAuth as i32,
            payload: Bytes::new(),
        };
        let wrong_mech_bytes =
            TransportMessage::from_proto(ProtoMessageType::SaslRequest, &wrong_mech).to_bytes();
        let cb3 = RecordingCallback::new();
        handler
            .receive_with_callback(
                &client_state,
                RequestMessage::RpcRequest(RpcRequest::new(
                    3,
                    ManagedBuffer::Netty(NettyManagedBuffer::new(wrong_mech_bytes)),
                )),
                cb3.clone(),
            )
            .unwrap();
        assert!(matches!(
            cb3.take(),
            Err(SaslError::UnsupportedMechanism(_))
        ));
        assert!(!handler.is_authenticated());

        // 4. Non-RpcRequest sent to receive_with_callback
        let cb4 = RecordingCallback::new();
        handler
            .receive_with_callback(
                &client_state,
                RequestMessage::OpenStream(OpenStream::new("app-1-0", "file", 0, 1)),
                cb4.clone(),
            )
            .unwrap();
        assert!(matches!(cb4.take(), Err(SaslError::Unauthenticated(_))));

        // 5. PushMergedData rejected before auth
        let merged = RequestMessage::PushMergedData(PushMergedData::new(
            0,
            "app-1-0",
            vec!["0-0".to_string()],
            vec![0],
            ManagedBuffer::empty(),
        ));
        assert!(matches!(
            handler.receive(&client_state, merged),
            Err(SaslError::Unauthenticated(_))
        ));

        // 6. Lifecycle hooks forward to delegate and clean up SASL server
        assert!(handler.check_registered());
        handler.channel_active(&client_state);
        handler.exception_caught("boom", &client_state);
        handler.channel_inactive(&client_state);
        assert_eq!(delegate.active_calls.load(Ordering::SeqCst), 1);
        assert_eq!(delegate.exception_calls.load(Ordering::SeqCst), 1);
        assert_eq!(delegate.inactive_calls.load(Ordering::SeqCst), 1);
        assert_eq!(delegate.rpc_calls.load(Ordering::SeqCst), 0);
        assert_eq!(delegate.non_rpc_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn sasl_bootstrap_failed_auth_does_not_bind_client_id() {
        let registry = Arc::new(SecretRegistryImpl::new());
        registry.register("app-1", "real-secret").unwrap();

        let conf = test_transport_conf();
        let delegate = RecordingDelegate::new();
        let handler = Arc::new(SaslRpcHandler::new(conf.clone(), delegate, registry));
        let transport = LoopbackSaslTransport::new(handler.clone());

        let bad_boot =
            SaslClientBootstrap::new(conf, "app-1", SaslCredentials::new("app-1", "wrong-secret"));
        let err = bad_boot.do_bootstrap(&transport).await.unwrap_err();
        assert!(matches!(err, SaslError::AuthenticationFailed(_)));
        assert!(!handler.is_authenticated());
        assert_eq!(transport.client_id(), None);
        assert_eq!(transport.server_state.client_id(), None);
    }

    #[tokio::test]
    async fn sasl_bootstrap_timeout_maps_to_sasl_timeout_error() {
        let registry = Arc::new(SecretRegistryImpl::new());
        registry.register("app-1", "secret-1").unwrap();

        let celeborn_conf = CelebornConf::new();
        celeborn_conf
            .set("celeborn.push.io.saslTimeout", "25ms")
            .unwrap();
        let conf = TransportConf::new("push", celeborn_conf);

        let delegate = RecordingDelegate::new();
        let handler = Arc::new(SaslRpcHandler::new(conf.clone(), delegate, registry));
        let slow_transport =
            LoopbackSaslTransport::new(handler).with_delay(Duration::from_millis(200));

        let boot =
            SaslClientBootstrap::new(conf, "app-1", SaslCredentials::new("app-1", "secret-1"));
        let err = boot.do_bootstrap(&slow_transport).await.unwrap_err();
        assert!(matches!(err, SaslError::Timeout(_)));

        let celeborn_err: CelebornError = err.into();
        assert!(matches!(celeborn_err, CelebornError::SaslTimeout { .. }));
    }

    #[tokio::test]
    async fn anonymous_sasl_bootstrap_end_to_end() {
        let registry = Arc::new(SecretRegistryImpl::new());
        let conf = test_transport_conf();
        let delegate = RecordingDelegate::new();

        let server_bootstrap =
            SaslServerBootstrap::with_mechanism(conf.clone(), registry, ANONYMOUS);
        let handler = server_bootstrap.do_bootstrap(delegate.clone());
        let transport = LoopbackSaslTransport::new(handler.clone());

        let client_bootstrap = SaslClientBootstrap::with_mechanism(
            conf,
            ANONYMOUS,
            SaslCredentials::new(ANONYMOUS, ""),
            ANONYMOUS,
        );
        client_bootstrap.do_bootstrap(&transport).await.unwrap();

        assert_eq!(transport.client_id().as_deref(), Some(ANONYMOUS));
        assert_eq!(
            transport.server_state.client_id().as_deref(),
            Some(ANONYMOUS)
        );
        let cb = RecordingCallback::new();
        handler
            .receive_with_callback(
                &transport.server_state,
                RequestMessage::RpcRequest(RpcRequest::new(5, ManagedBuffer::empty())),
                cb.clone(),
            )
            .unwrap();
        assert_eq!(cb.take().unwrap(), Bytes::from_static(b"delegate-ok"));
    }

    #[test]
    fn check_auth_allows_when_auth_disabled_and_require_auth_rejects() {
        let unauth = ConnectionAuthState::new();
        // When auth is disabled (client_id == None), check_auth passes matching Java BaseMessageHandler.
        assert!(check_auth(&unauth, "app-1").is_ok());
        // Strict require_auth rejects None.
        assert!(matches!(
            require_auth(&unauth, "app-1"),
            Err(SaslError::Unauthenticated(_))
        ));
    }
}
