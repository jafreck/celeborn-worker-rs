//! HTTP Basic/Bearer authentication, SPI credentials/providers, and audit logging middleware.
//!
//! Mirrors Celeborn's HTTP authentication stack:
//! - SPI types (`Principal`, `BasicPrincipal`, `Credential`, `PasswordCredential`,
//!   `TokenCredential`, `PasswdAuthenticationProvider`, `TokenAuthenticationProvider`)
//! - Common authentication types (`DefaultPasswordCredential`, `DefaultTokenCredential`,
//!   `AnonymousAuthenticationProviderImpl`, `HttpAuthSchemes`)
//! - Server HTTP authentication (`HttpAuthUtils`, `AuthenticationHandler`,
//!   `BasicAuthenticationHandler`, `BearerAuthenticationHandler`, `HttpAuthenticationFactory`,
//!   `AuthenticationFilter`, `RestAuditLogger`)

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::{Arc, OnceLock, RwLock};

use axum::body::Body;
use axum::extract::{ConnectInfo, Request, State};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::Router;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine as _;
use celeborn_common::conf::CelebornConf;
use http::header::{AUTHORIZATION, WWW_AUTHENTICATE};
use http::{HeaderName, HeaderValue, Method, StatusCode, Version};
use thiserror::Error;
use tracing::{debug, info, warn};

/// Extra-info key for the client IP address (`org.apache.celeborn.spi.authentication.Credential.CLIENT_IP_KEY`).
pub const CLIENT_IP_KEY: &str = "clientIp";

/// HTTP response challenge header (`HttpAuthUtils.WWW_AUTHENTICATE_HEADER`).
pub const WWW_AUTHENTICATE_HEADER: &str = "WWW-Authenticate";

/// HTTP request authorization header (`HttpAuthUtils.AUTHORIZATION_HEADER`).
pub const AUTHORIZATION_HEADER: &str = "Authorization";

/// Default anonymous authentication provider class name.
pub const ANONYMOUS_AUTH_PROVIDER_CLASS: &str =
    "org.apache.celeborn.common.authentication.AnonymousAuthenticationProviderImpl";

/// Short name alias for [`AnonymousAuthenticationProviderImpl`].
pub const ANONYMOUS_AUTH_PROVIDER_SHORT_NAME: &str = "AnonymousAuthenticationProviderImpl";

/// Default API paths that bypass HTTP authentication (`AuthenticationFilter.BYPASS_DEFAULT_API_PATHS`).
pub const BYPASS_DEFAULT_API_PATHS: &[&str] = &["/openapi.json", "/openapi.yaml"];

// ============================================================================
// Errors
// ============================================================================

/// Error returned during HTTP authentication or provider instantiation.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum AuthenticationError {
    /// Mirrors `javax.security.sasl.AuthenticationException`.
    #[error("{0}")]
    AuthenticationFailed(String),

    /// Mirrors invalid or unsupported `HttpAuthSchemes` name.
    #[error("Unsupported HTTP authentication scheme: {0}")]
    UnsupportedScheme(String),

    /// Mirrors provider instantiation or configuration errors (`CelebornException`).
    #[error("Authentication provider error: {0}")]
    ProviderError(String),
}

impl AuthenticationError {
    /// Creates an [`AuthenticationError::AuthenticationFailed`] error.
    pub fn failed(message: impl Into<String>) -> Self {
        Self::AuthenticationFailed(message.into())
    }

    /// Creates an [`AuthenticationError::ProviderError`] error.
    pub fn provider(message: impl Into<String>) -> Self {
        Self::ProviderError(message.into())
    }
}

// ============================================================================
// SPI Types (org.apache.celeborn.spi.authentication.*)
// ============================================================================

/// Authenticated identity principal mirroring `java.security.Principal`.
pub trait Principal: fmt::Debug + fmt::Display + Send + Sync {
    /// Returns the name of this principal (`Principal.getName()`).
    fn name(&self) -> &str;
}

/// Basic principal holding a non-null principal name (`org.apache.celeborn.spi.authentication.BasicPrincipal`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct BasicPrincipal {
    name: String,
}

impl BasicPrincipal {
    /// Creates a new [`BasicPrincipal`].
    pub fn new(name: impl Into<String>) -> Self {
        Self { name: name.into() }
    }

    /// Returns the principal name (`BasicPrincipal.getName()`).
    #[inline]
    pub fn get_name(&self) -> &str {
        &self.name
    }
}

impl Principal for BasicPrincipal {
    #[inline]
    fn name(&self) -> &str {
        &self.name
    }
}

impl fmt::Display for BasicPrincipal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.name)
    }
}

/// Namespace for credential constants (`org.apache.celeborn.spi.authentication.Credential`).
pub struct Credential;

impl Credential {
    /// Extra-info key for the client IP address (`"clientIp"`).
    pub const CLIENT_IP_KEY: &'static str = CLIENT_IP_KEY;
}

/// Password-based credential (`org.apache.celeborn.spi.authentication.PasswordCredential`).
pub trait PasswordCredential: Send + Sync {
    fn username(&self) -> &str;
    fn password(&self) -> &str;
    fn extra_info(&self) -> &HashMap<String, String>;
}

/// Bearer token credential (`org.apache.celeborn.spi.authentication.TokenCredential`).
pub trait TokenCredential: Send + Sync {
    fn token(&self) -> &str;
    fn extra_info(&self) -> &HashMap<String, String>;
}

/// SPI provider for HTTP Basic password authentication
/// (`org.apache.celeborn.spi.authentication.PasswdAuthenticationProvider`).
pub trait PasswdAuthenticationProvider: Send + Sync {
    /// Authenticates a [`PasswordCredential`] and returns the authenticated [`Principal`].
    fn authenticate(
        &self,
        credential: &dyn PasswordCredential,
    ) -> Result<Box<dyn Principal>, AuthenticationError>;
}

/// SPI provider for HTTP Bearer token authentication
/// (`org.apache.celeborn.spi.authentication.TokenAuthenticationProvider`).
pub trait TokenAuthenticationProvider: Send + Sync {
    /// Authenticates a [`TokenCredential`] and returns the authenticated [`Principal`].
    fn authenticate(
        &self,
        credential: &dyn TokenCredential,
    ) -> Result<Box<dyn Principal>, AuthenticationError>;
}

// ============================================================================
// Common Authentication Implementations (org.apache.celeborn.common.authentication.*)
// ============================================================================

/// Default [`PasswordCredential`] implementation (`DefaultPasswordCredential`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DefaultPasswordCredential {
    pub username: String,
    pub password: String,
    pub extra_info: HashMap<String, String>,
}

impl DefaultPasswordCredential {
    /// Creates a credential with an empty `extra_info` map.
    pub fn new(username: impl Into<String>, password: impl Into<String>) -> Self {
        Self {
            username: username.into(),
            password: password.into(),
            extra_info: HashMap::new(),
        }
    }

    /// Creates a credential with explicit `extra_info`.
    pub fn with_extra_info(
        username: impl Into<String>,
        password: impl Into<String>,
        extra_info: HashMap<String, String>,
    ) -> Self {
        Self {
            username: username.into(),
            password: password.into(),
            extra_info,
        }
    }
}

impl PasswordCredential for DefaultPasswordCredential {
    #[inline]
    fn username(&self) -> &str {
        &self.username
    }

    #[inline]
    fn password(&self) -> &str {
        &self.password
    }

    #[inline]
    fn extra_info(&self) -> &HashMap<String, String> {
        &self.extra_info
    }
}

/// Default [`TokenCredential`] implementation (`DefaultTokenCredential`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DefaultTokenCredential {
    pub token: String,
    pub extra_info: HashMap<String, String>,
}

impl DefaultTokenCredential {
    /// Creates a token credential with an empty `extra_info` map.
    pub fn new(token: impl Into<String>) -> Self {
        Self {
            token: token.into(),
            extra_info: HashMap::new(),
        }
    }

    /// Creates a token credential with explicit `extra_info`.
    pub fn with_extra_info(token: impl Into<String>, extra_info: HashMap<String, String>) -> Self {
        Self {
            token: token.into(),
            extra_info,
        }
    }
}

impl TokenCredential for DefaultTokenCredential {
    #[inline]
    fn token(&self) -> &str {
        &self.token
    }

    #[inline]
    fn extra_info(&self) -> &HashMap<String, String> {
        &self.extra_info
    }
}

/// No-op anonymous provider implementing both [`PasswdAuthenticationProvider`] and
/// [`TokenAuthenticationProvider`] (`AnonymousAuthenticationProviderImpl`).
#[derive(Debug, Clone, Copy, Default)]
pub struct AnonymousAuthenticationProviderImpl;

impl AnonymousAuthenticationProviderImpl {
    pub const fn new() -> Self {
        Self
    }
}

impl PasswdAuthenticationProvider for AnonymousAuthenticationProviderImpl {
    fn authenticate(
        &self,
        credential: &dyn PasswordCredential,
    ) -> Result<Box<dyn Principal>, AuthenticationError> {
        Ok(Box::new(BasicPrincipal::new(credential.username())))
    }
}

impl TokenAuthenticationProvider for AnonymousAuthenticationProviderImpl {
    fn authenticate(
        &self,
        _credential: &dyn TokenCredential,
    ) -> Result<Box<dyn Principal>, AuthenticationError> {
        Ok(Box::new(BasicPrincipal::new("anonymous")))
    }
}

/// Supported HTTP authentication schemes (`org.apache.celeborn.common.authentication.HttpAuthSchemes`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum HttpAuthScheme {
    Negotiate,
    Basic,
    Bearer,
}

impl HttpAuthScheme {
    /// Returns the canonical uppercase scheme name (`"NEGOTIATE"`, `"BASIC"`, `"BEARER"`).
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Negotiate => "NEGOTIATE",
            Self::Basic => "BASIC",
            Self::Bearer => "BEARER",
        }
    }
}

impl fmt::Display for HttpAuthScheme {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for HttpAuthScheme {
    type Err = AuthenticationError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_uppercase().as_str() {
            "NEGOTIATE" => Ok(Self::Negotiate),
            "BASIC" => Ok(Self::Basic),
            "BEARER" => Ok(Self::Bearer),
            other => Err(AuthenticationError::UnsupportedScheme(other.to_string())),
        }
    }
}

/// Namespace mirroring Scala's `HttpAuthSchemes` enumeration object.
pub struct HttpAuthSchemes;

impl HttpAuthSchemes {
    pub const NEGOTIATE: HttpAuthScheme = HttpAuthScheme::Negotiate;
    pub const BASIC: HttpAuthScheme = HttpAuthScheme::Basic;
    pub const BEARER: HttpAuthScheme = HttpAuthScheme::Bearer;

    /// Parses a scheme name into an [`HttpAuthScheme`], matching `HttpAuthSchemes.withName`.
    pub fn with_name(name: &str) -> Result<HttpAuthScheme, AuthenticationError> {
        HttpAuthScheme::from_str(name)
    }
}

// ============================================================================
// Per-Request Auth Context & HttpAuthUtils
// ============================================================================

/// Per-request authentication context stored in Axum request extensions.
///
/// Async-safe replacement for the Jetty `ThreadLocal`s on `AuthenticationFilter`:
/// `HTTP_CLIENT_IP_ADDRESS`, `HTTP_PROXY_HEADER_CLIENT_IP_ADDRESS`,
/// `HTTP_CLIENT_IDENTIFIER`, and `HTTP_AUTH_TYPE`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HttpAuthContext {
    pub client_ip: Option<String>,
    pub proxy_client_ip: Option<String>,
    pub client_identifier: Option<String>,
    pub auth_type: Option<String>,
}

/// Helper constants and credential-context utilities (`HttpAuthUtils`).
pub struct HttpAuthUtils;

impl HttpAuthUtils {
    pub const WWW_AUTHENTICATE_HEADER: &'static str = WWW_AUTHENTICATE_HEADER;
    pub const AUTHORIZATION_HEADER: &'static str = AUTHORIZATION_HEADER;

    /// Builds credential `extraInfo` containing `clientIp` resolved from proxy header first,
    /// falling back to the direct client remote IP address.
    pub fn get_credential_extra_info(ctx: &HttpAuthContext) -> HashMap<String, String> {
        let mut extra = HashMap::with_capacity(1);
        if let Some(ip) = ctx.proxy_client_ip.as_deref().or(ctx.client_ip.as_deref()) {
            extra.insert(Credential::CLIENT_IP_KEY.to_string(), ip.to_string());
        }
        extra
    }
}

// ============================================================================
// RestAuditLogger
// ============================================================================

/// Structured audit record for an HTTP request/response pair.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditRecord {
    pub client_identifier: Option<String>,
    pub auth_type: Option<String>,
    pub client_ip: Option<String>,
    pub proxy_client_ip: Option<String>,
    pub method: String,
    pub uri: String,
    pub params: Option<String>,
    pub protocol: String,
    pub status: u16,
}

/// Optional sink callback invoked with each formatted audit log line.
pub type AuditSink = Arc<dyn Fn(&AuditRecord, &str) + Send + Sync>;

/// REST audit logger mirroring `org.apache.celeborn.server.common.http.RestAuditLogger`.
pub struct RestAuditLogger;

impl RestAuditLogger {
    /// Formats an [`AuditRecord`] using Celeborn's exact tab-separated audit log format:
    /// `user=<id>(auth:<type>)\tip=<ip>\tproxyIp=<proxyIp>\tmethod=<m>\turi=<u>\tparams=<p>\tprotocol=<proto>\tstatus=<s>`.
    pub fn format_audit_line(record: &AuditRecord) -> String {
        let user = record.client_identifier.as_deref().unwrap_or("null");
        let auth = record.auth_type.as_deref().unwrap_or("null");
        let ip = record.client_ip.as_deref().unwrap_or("null");
        let proxy_ip = record.proxy_client_ip.as_deref().unwrap_or("null");
        let params = record.params.as_deref().unwrap_or("null");
        format!(
            "user={user}(auth:{auth})\tip={ip}\tproxyIp={proxy_ip}\tmethod={}\turi={}\tparams={params}\tprotocol={}\tstatus={}",
            record.method, record.uri, record.protocol, record.status
        )
    }

    /// Emits the formatted audit record via `tracing::info!` and returns the logged line.
    pub fn audit(record: &AuditRecord) -> String {
        let line = Self::format_audit_line(record);
        info!(
            target: "org.apache.celeborn.server.common.http.RestAuditLogger",
            "{line}"
        );
        line
    }
}

// ============================================================================
// AuthenticationHandler & Outcomes
// ============================================================================

/// Result of a single [`AuthenticationHandler::authenticate`] step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthOutcome {
    /// Request has been fully authenticated as `principal`.
    Authenticated {
        principal: String,
        www_authenticate: Option<String>,
    },
    /// Credentials are missing, incomplete, or require a challenge (`401 Unauthorized`).
    Unauthorized {
        www_authenticate: Option<String>,
        message: String,
    },
}

/// Pluggable HTTP authentication scheme handler (`AuthenticationHandler`).
pub trait AuthenticationHandler: Send + Sync {
    /// The HTTP authentication scheme handled by this handler.
    fn auth_scheme(&self) -> HttpAuthScheme;

    /// Initializes the handler with the active [`CelebornConf`].
    fn init(&self, conf: &CelebornConf) -> Result<(), AuthenticationError>;

    /// Returns whether this handler is properly configured and supported.
    fn authentication_supported(&self) -> bool;

    /// Releases any resources held by this handler.
    fn destroy(&self) {}

    /// Authenticates an HTTP request using its `Authorization` header and request context.
    fn authenticate(
        &self,
        auth_header: Option<&str>,
        ctx: &HttpAuthContext,
    ) -> Result<AuthOutcome, AuthenticationError>;

    /// Checks whether the given `Authorization` header belongs to this handler's scheme.
    fn match_auth_scheme(&self, authorization: Option<&str>) -> bool {
        match authorization {
            None | Some("") => false,
            Some(header) => {
                let trimmed = header.trim();
                let scheme = self.auth_scheme().as_str();
                trimmed
                    .get(..scheme.len())
                    .is_some_and(|prefix| prefix.eq_ignore_ascii_case(scheme))
            }
        }
    }

    /// Extracts the authorization payload following the scheme prefix in the `Authorization` header.
    ///
    /// Handles both standard `"<SCHEME> <payload>"` and Hive/Thrift-style `"<SCHEME> : <payload>"`.
    fn get_authorization(&self, auth_header: Option<&str>) -> Result<String, AuthenticationError> {
        let header = match auth_header {
            Some(h) if !h.is_empty() => h,
            _ => {
                return Err(AuthenticationError::failed(
                    "Authorization header received from the client is empty.",
                ));
            }
        };

        let trimmed = header.trim();
        let scheme = self.auth_scheme().as_str();
        let rest = trimmed
            .get(scheme.len()..)
            .ok_or_else(|| {
                AuthenticationError::failed(
                    "Authorization header received from the client does not contain any data.",
                )
            })?
            .trim();

        // For thrift http spnego authorization, its format is 'NEGOTIATE : $token' (HIVE-26353).
        let payload = rest.strip_prefix(':').map(str::trim).unwrap_or(rest);
        if payload.is_empty() {
            return Err(AuthenticationError::failed(
                "Authorization header received from the client does not contain any data.",
            ));
        }
        Ok(payload.to_string())
    }
}

// ============================================================================
// HttpAuthenticationFactory
// ============================================================================

/// Factory closure producing a [`PasswdAuthenticationProvider`] from [`CelebornConf`].
pub type PasswordProviderFactory = Arc<
    dyn Fn(&CelebornConf) -> Result<Arc<dyn PasswdAuthenticationProvider>, AuthenticationError>
        + Send
        + Sync,
>;

/// Factory closure producing a [`TokenAuthenticationProvider`] from [`CelebornConf`].
pub type TokenProviderFactory = Arc<
    dyn Fn(&CelebornConf) -> Result<Arc<dyn TokenAuthenticationProvider>, AuthenticationError>
        + Send
        + Sync,
>;

/// Registry and factory for password and bearer-token authentication providers
/// (`HttpAuthenticationFactory`).
///
/// Pre-registers [`AnonymousAuthenticationProviderImpl`] under both its full Java class name
/// ([`ANONYMOUS_AUTH_PROVIDER_CLASS`]) and short name ([`ANONYMOUS_AUTH_PROVIDER_SHORT_NAME`]).
pub struct HttpAuthenticationFactory {
    password_providers: RwLock<HashMap<String, PasswordProviderFactory>>,
    token_providers: RwLock<HashMap<String, TokenProviderFactory>>,
}

impl fmt::Debug for HttpAuthenticationFactory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let passwd_count = self
            .password_providers
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .len();
        let token_count = self
            .token_providers
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .len();
        f.debug_struct("HttpAuthenticationFactory")
            .field("password_provider_count", &passwd_count)
            .field("token_provider_count", &token_count)
            .finish()
    }
}

impl Default for HttpAuthenticationFactory {
    fn default() -> Self {
        Self::new()
    }
}

impl HttpAuthenticationFactory {
    /// Creates a new factory pre-populated with built-in providers.
    pub fn new() -> Self {
        let factory = Self {
            password_providers: RwLock::new(HashMap::new()),
            token_providers: RwLock::new(HashMap::new()),
        };

        let anon_passwd: Arc<dyn PasswdAuthenticationProvider> =
            Arc::new(AnonymousAuthenticationProviderImpl::new());
        factory.register_password_provider_instance(
            ANONYMOUS_AUTH_PROVIDER_CLASS,
            Arc::clone(&anon_passwd),
        );
        factory
            .register_password_provider_instance(ANONYMOUS_AUTH_PROVIDER_SHORT_NAME, anon_passwd);

        let anon_token: Arc<dyn TokenAuthenticationProvider> =
            Arc::new(AnonymousAuthenticationProviderImpl::new());
        factory.register_token_provider_instance(
            ANONYMOUS_AUTH_PROVIDER_CLASS,
            Arc::clone(&anon_token),
        );
        factory.register_token_provider_instance(ANONYMOUS_AUTH_PROVIDER_SHORT_NAME, anon_token);

        factory
    }

    /// Returns the shared global [`HttpAuthenticationFactory`].
    pub fn global() -> &'static Arc<Self> {
        static GLOBAL: OnceLock<Arc<HttpAuthenticationFactory>> = OnceLock::new();
        GLOBAL.get_or_init(|| Arc::new(Self::new()))
    }

    /// Registers a factory closure for a [`PasswdAuthenticationProvider`] class name.
    pub fn register_password_provider(
        &self,
        class_name: impl Into<String>,
        factory: PasswordProviderFactory,
    ) {
        self.password_providers
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .insert(class_name.into(), factory);
    }

    /// Registers a shared [`PasswdAuthenticationProvider`] instance under `class_name`.
    pub fn register_password_provider_instance(
        &self,
        class_name: impl Into<String>,
        provider: Arc<dyn PasswdAuthenticationProvider>,
    ) {
        self.register_password_provider(class_name, Arc::new(move |_| Ok(Arc::clone(&provider))));
    }

    /// Registers a factory closure for a [`TokenAuthenticationProvider`] class name.
    pub fn register_token_provider(
        &self,
        class_name: impl Into<String>,
        factory: TokenProviderFactory,
    ) {
        self.token_providers
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .insert(class_name.into(), factory);
    }

    /// Registers a shared [`TokenAuthenticationProvider`] instance under `class_name`.
    pub fn register_token_provider_instance(
        &self,
        class_name: impl Into<String>,
        provider: Arc<dyn TokenAuthenticationProvider>,
    ) {
        self.register_token_provider(class_name, Arc::new(move |_| Ok(Arc::clone(&provider))));
    }

    /// Returns `true` if `provider_class` is registered as a password authentication provider.
    pub fn supports_password_provider(&self, provider_class: &str) -> bool {
        !provider_class.is_empty()
            && self
                .password_providers
                .read()
                .unwrap_or_else(|p| p.into_inner())
                .contains_key(provider_class)
    }

    /// Returns `true` if `provider_class` is registered as a token authentication provider.
    pub fn supports_token_provider(&self, provider_class: &str) -> bool {
        !provider_class.is_empty()
            && self
                .token_providers
                .read()
                .unwrap_or_else(|p| p.into_inner())
                .contains_key(provider_class)
    }

    /// Instantiates a [`PasswdAuthenticationProvider`] for `provider_class`.
    pub fn get_password_authentication_provider(
        &self,
        provider_class: &str,
        conf: &CelebornConf,
    ) -> Result<Arc<dyn PasswdAuthenticationProvider>, AuthenticationError> {
        let factory = self
            .password_providers
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(provider_class)
            .cloned()
            .ok_or_else(|| {
                AuthenticationError::provider(format!(
                    "{provider_class} must implement PasswdAuthenticationProvider"
                ))
            })?;
        factory(conf)
    }

    /// Instantiates a [`TokenAuthenticationProvider`] for `provider_class`.
    pub fn get_token_authentication_provider(
        &self,
        provider_class: &str,
        conf: &CelebornConf,
    ) -> Result<Arc<dyn TokenAuthenticationProvider>, AuthenticationError> {
        let factory = self
            .token_providers
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(provider_class)
            .cloned()
            .ok_or_else(|| {
                AuthenticationError::provider(format!(
                    "{provider_class} must implement TokenAuthenticationProvider"
                ))
            })?;
        factory(conf)
    }
}

// ============================================================================
// BasicAuthenticationHandler
// ============================================================================

/// HTTP Basic authentication handler (`BasicAuthenticationHandler`).
pub struct BasicAuthenticationHandler {
    provider_class: String,
    allow_anonymous: bool,
    factory: Arc<HttpAuthenticationFactory>,
    conf: RwLock<Option<CelebornConf>>,
}

impl fmt::Debug for BasicAuthenticationHandler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BasicAuthenticationHandler")
            .field("provider_class", &self.provider_class)
            .field("allow_anonymous", &self.allow_anonymous)
            .finish()
    }
}

impl BasicAuthenticationHandler {
    /// Creates a [`BasicAuthenticationHandler`] backed by the global [`HttpAuthenticationFactory`].
    pub fn new(provider_class: impl Into<String>) -> Self {
        Self::with_factory(
            provider_class,
            Arc::clone(HttpAuthenticationFactory::global()),
        )
    }

    /// Creates a [`BasicAuthenticationHandler`] backed by a specific [`HttpAuthenticationFactory`].
    pub fn with_factory(
        provider_class: impl Into<String>,
        factory: Arc<HttpAuthenticationFactory>,
    ) -> Self {
        let provider_class = provider_class.into();
        let allow_anonymous = provider_class == ANONYMOUS_AUTH_PROVIDER_CLASS
            || provider_class == ANONYMOUS_AUTH_PROVIDER_SHORT_NAME;
        Self {
            provider_class,
            allow_anonymous,
            factory,
            conf: RwLock::new(None),
        }
    }

    /// Returns whether this handler permits anonymous requests without credentials.
    #[inline]
    pub fn allow_anonymous(&self) -> bool {
        self.allow_anonymous
    }

    /// Returns the configured provider class name.
    #[inline]
    pub fn provider_class(&self) -> &str {
        &self.provider_class
    }
}

impl AuthenticationHandler for BasicAuthenticationHandler {
    fn auth_scheme(&self) -> HttpAuthScheme {
        HttpAuthScheme::Basic
    }

    fn init(&self, conf: &CelebornConf) -> Result<(), AuthenticationError> {
        *self.conf.write().unwrap_or_else(|p| p.into_inner()) = Some(conf.clone());
        Ok(())
    }

    fn authentication_supported(&self) -> bool {
        self.factory
            .supports_password_provider(&self.provider_class)
    }

    fn match_auth_scheme(&self, authorization: Option<&str>) -> bool {
        match authorization {
            None | Some("") => self.allow_anonymous,
            Some(header) => {
                let trimmed = header.trim();
                let scheme = self.auth_scheme().as_str();
                trimmed
                    .get(..scheme.len())
                    .is_some_and(|prefix| prefix.eq_ignore_ascii_case(scheme))
            }
        }
    }

    fn get_authorization(&self, auth_header: Option<&str>) -> Result<String, AuthenticationError> {
        if self.allow_anonymous && auth_header.is_none_or(str::is_empty) {
            return Ok(String::new());
        }
        let header = match auth_header {
            Some(h) if !h.is_empty() => h,
            _ => {
                return Err(AuthenticationError::failed(
                    "Authorization header received from the client is empty.",
                ));
            }
        };

        let trimmed = header.trim();
        let scheme = self.auth_scheme().as_str();
        let rest = trimmed
            .get(scheme.len()..)
            .ok_or_else(|| {
                AuthenticationError::failed(
                    "Authorization header received from the client does not contain any data.",
                )
            })?
            .trim();
        let payload = rest.strip_prefix(':').map(str::trim).unwrap_or(rest);
        if payload.is_empty() {
            return Err(AuthenticationError::failed(
                "Authorization header received from the client does not contain any data.",
            ));
        }
        Ok(payload.to_string())
    }

    fn authenticate(
        &self,
        auth_header: Option<&str>,
        ctx: &HttpAuthContext,
    ) -> Result<AuthOutcome, AuthenticationError> {
        let authorization = self.get_authorization(auth_header)?;
        let decoded_bytes = if authorization.is_empty() {
            Vec::new()
        } else {
            match BASE64_STANDARD.decode(authorization.as_bytes()) {
                Ok(bytes) => bytes,
                Err(_) => {
                    return Ok(AuthOutcome::Unauthorized {
                        www_authenticate: Some(self.auth_scheme().as_str().to_string()),
                        message: "Invalid Base64 Basic authorization payload".to_string(),
                    });
                }
            }
        };

        let decoded = match String::from_utf8(decoded_bytes) {
            Ok(s) => s,
            Err(_) => {
                return Ok(AuthOutcome::Unauthorized {
                    www_authenticate: Some(self.auth_scheme().as_str().to_string()),
                    message: "Invalid UTF-8 in Basic authorization payload".to_string(),
                });
            }
        };

        if self.allow_anonymous {
            let username = decoded
                .split(':')
                .next()
                .filter(|u| !u.is_empty())
                .unwrap_or("anonymous")
                .to_string();
            return Ok(AuthOutcome::Authenticated {
                principal: username,
                www_authenticate: None,
            });
        }

        match decoded.split_once(':') {
            Some((user, password)) if !user.trim().is_empty() && !password.trim().is_empty() => {
                let conf = self
                    .conf
                    .read()
                    .unwrap_or_else(|p| p.into_inner())
                    .clone()
                    .unwrap_or_default();
                let provider = self
                    .factory
                    .get_password_authentication_provider(&self.provider_class, &conf)?;
                let credential = DefaultPasswordCredential::with_extra_info(
                    user,
                    password,
                    HttpAuthUtils::get_credential_extra_info(ctx),
                );
                let principal = provider.authenticate(&credential)?;
                Ok(AuthOutcome::Authenticated {
                    principal: principal.name().to_string(),
                    www_authenticate: None,
                })
            }
            _ => Ok(AuthOutcome::Unauthorized {
                www_authenticate: Some(self.auth_scheme().as_str().to_string()),
                message: "Missing or empty Basic credentials".to_string(),
            }),
        }
    }
}

// ============================================================================
// BearerAuthenticationHandler
// ============================================================================

/// HTTP Bearer token authentication handler (`BearerAuthenticationHandler`).
pub struct BearerAuthenticationHandler {
    provider_class: String,
    allow_anonymous: bool,
    factory: Arc<HttpAuthenticationFactory>,
    conf: RwLock<Option<CelebornConf>>,
}

impl fmt::Debug for BearerAuthenticationHandler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BearerAuthenticationHandler")
            .field("provider_class", &self.provider_class)
            .field("allow_anonymous", &self.allow_anonymous)
            .finish()
    }
}

impl BearerAuthenticationHandler {
    /// Creates a [`BearerAuthenticationHandler`] backed by the global [`HttpAuthenticationFactory`].
    pub fn new(provider_class: impl Into<String>) -> Self {
        Self::with_factory(
            provider_class,
            Arc::clone(HttpAuthenticationFactory::global()),
        )
    }

    /// Creates a [`BearerAuthenticationHandler`] backed by a specific [`HttpAuthenticationFactory`].
    pub fn with_factory(
        provider_class: impl Into<String>,
        factory: Arc<HttpAuthenticationFactory>,
    ) -> Self {
        let provider_class = provider_class.into();
        let allow_anonymous = provider_class == ANONYMOUS_AUTH_PROVIDER_CLASS
            || provider_class == ANONYMOUS_AUTH_PROVIDER_SHORT_NAME;
        Self {
            provider_class,
            allow_anonymous,
            factory,
            conf: RwLock::new(None),
        }
    }

    /// Returns whether this handler permits anonymous requests without a bearer token.
    #[inline]
    pub fn allow_anonymous(&self) -> bool {
        self.allow_anonymous
    }

    /// Returns the configured provider class name.
    #[inline]
    pub fn provider_class(&self) -> &str {
        &self.provider_class
    }
}

impl AuthenticationHandler for BearerAuthenticationHandler {
    fn auth_scheme(&self) -> HttpAuthScheme {
        HttpAuthScheme::Bearer
    }

    fn init(&self, conf: &CelebornConf) -> Result<(), AuthenticationError> {
        *self.conf.write().unwrap_or_else(|p| p.into_inner()) = Some(conf.clone());
        Ok(())
    }

    fn authentication_supported(&self) -> bool {
        self.factory.supports_token_provider(&self.provider_class)
    }

    fn match_auth_scheme(&self, authorization: Option<&str>) -> bool {
        match authorization {
            None | Some("") => self.allow_anonymous,
            Some(header) => {
                let trimmed = header.trim();
                let scheme = self.auth_scheme().as_str();
                trimmed
                    .get(..scheme.len())
                    .is_some_and(|prefix| prefix.eq_ignore_ascii_case(scheme))
            }
        }
    }

    fn get_authorization(&self, auth_header: Option<&str>) -> Result<String, AuthenticationError> {
        if self.allow_anonymous && auth_header.is_none_or(str::is_empty) {
            return Ok(String::new());
        }
        let header = match auth_header {
            Some(h) if !h.is_empty() => h,
            _ => {
                return Err(AuthenticationError::failed(
                    "Authorization header received from the client is empty.",
                ));
            }
        };

        let trimmed = header.trim();
        let scheme = self.auth_scheme().as_str();
        let rest = trimmed
            .get(scheme.len()..)
            .ok_or_else(|| {
                AuthenticationError::failed(
                    "Authorization header received from the client does not contain any data.",
                )
            })?
            .trim();
        let payload = rest.strip_prefix(':').map(str::trim).unwrap_or(rest);
        if payload.is_empty() {
            return Err(AuthenticationError::failed(
                "Authorization header received from the client does not contain any data.",
            ));
        }
        Ok(payload.to_string())
    }

    fn authenticate(
        &self,
        auth_header: Option<&str>,
        ctx: &HttpAuthContext,
    ) -> Result<AuthOutcome, AuthenticationError> {
        let input_token = self.get_authorization(auth_header)?;
        if !self.allow_anonymous && input_token.trim().is_empty() {
            return Ok(AuthOutcome::Unauthorized {
                www_authenticate: Some(self.auth_scheme().as_str().to_string()),
                message: "Bearer token is blank".to_string(),
            });
        }

        let conf = self
            .conf
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            .unwrap_or_default();
        let credential = DefaultTokenCredential::with_extra_info(
            input_token,
            HttpAuthUtils::get_credential_extra_info(ctx),
        );
        let provider = self
            .factory
            .get_token_authentication_provider(&self.provider_class, &conf)?;
        let principal = provider.authenticate(&credential)?;
        Ok(AuthOutcome::Authenticated {
            principal: principal.name().to_string(),
            www_authenticate: None,
        })
    }
}

// ============================================================================
// AuthenticationFilter Middleware
// ============================================================================

/// HTTP authentication, admin authorization, and audit logging filter
/// (`org.apache.celeborn.server.common.http.authentication.AuthenticationFilter`).
pub struct AuthenticationFilter {
    conf: CelebornConf,
    service_name: String,
    factory: Arc<HttpAuthenticationFactory>,
    proxy_client_ip_header: HeaderName,
    administrators: HashSet<String>,
    bypass_api_paths: HashSet<String>,
    auth_scheme_handlers: RwLock<Vec<(HttpAuthScheme, Arc<dyn AuthenticationHandler>)>>,
    audit_sink: RwLock<Option<AuditSink>>,
}

impl fmt::Debug for AuthenticationFilter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AuthenticationFilter")
            .field("service_name", &self.service_name)
            .field("proxy_client_ip_header", &self.proxy_client_ip_header)
            .field("administrators", &self.administrators)
            .field("bypass_api_paths", &self.bypass_api_paths)
            .field("supported_schemes", &self.supported_schemes())
            .finish()
    }
}

impl AuthenticationFilter {
    /// Creates and initializes an [`AuthenticationFilter`] from `conf` using the global
    /// [`HttpAuthenticationFactory`].
    pub fn new(
        conf: CelebornConf,
        service_name: impl Into<String>,
    ) -> Result<Self, AuthenticationError> {
        Self::with_factory(
            conf,
            service_name,
            Arc::clone(HttpAuthenticationFactory::global()),
        )
    }

    /// Creates and initializes an [`AuthenticationFilter`] with a custom [`HttpAuthenticationFactory`].
    pub fn with_factory(
        conf: CelebornConf,
        service_name: impl Into<String>,
        factory: Arc<HttpAuthenticationFactory>,
    ) -> Result<Self, AuthenticationError> {
        let filter = Self::new_uninitialized(conf, service_name, factory)?;
        filter.init()?;
        Ok(filter)
    }

    /// Creates an [`AuthenticationFilter`] without initializing scheme handlers yet.
    ///
    /// Call [`AuthenticationFilter::init`] or [`AuthenticationFilter::add_auth_handler`] before
    /// serving traffic.
    pub fn new_uninitialized(
        conf: CelebornConf,
        service_name: impl Into<String>,
        factory: Arc<HttpAuthenticationFactory>,
    ) -> Result<Self, AuthenticationError> {
        let proxy_header_raw = conf
            .worker_http_proxy_client_ip_header()
            .unwrap_or_else(|_| "X-Real-IP".to_string());
        let proxy_client_ip_header = HeaderName::from_bytes(proxy_header_raw.as_bytes())
            .unwrap_or_else(|_| HeaderName::from_static("x-real-ip"));

        let administrators: HashSet<String> = conf
            .worker_http_auth_administers()
            .unwrap_or_default()
            .into_iter()
            .filter(|u| !u.is_empty())
            .collect();

        let mut bypass_api_paths: HashSet<String> = BYPASS_DEFAULT_API_PATHS
            .iter()
            .map(|p| (*p).to_string())
            .collect();
        for path in conf.http_auth_bypass_api_paths().unwrap_or_default() {
            if !path.is_empty() {
                bypass_api_paths.insert(path);
            }
        }

        Ok(Self {
            conf,
            service_name: service_name.into(),
            factory,
            proxy_client_ip_header,
            administrators,
            bypass_api_paths,
            auth_scheme_handlers: RwLock::new(Vec::new()),
            audit_sink: RwLock::new(None),
        })
    }

    /// Installs an optional audit sink callback invoked alongside [`RestAuditLogger::audit`].
    pub fn set_audit_sink(&self, sink: Option<AuditSink>) {
        *self.audit_sink.write().unwrap_or_else(|p| p.into_inner()) = sink;
    }

    /// Initializes authentication handlers configured in `celeborn.worker.http.auth.supportedSchemes`.
    pub fn init(&self) -> Result<(), AuthenticationError> {
        let raw_schemes = self
            .conf
            .worker_http_auth_supported_schemes()
            .unwrap_or_default();
        let mut schemes = Vec::with_capacity(raw_schemes.len());
        for raw in raw_schemes {
            if raw.trim().is_empty() {
                continue;
            }
            schemes.push(HttpAuthSchemes::with_name(&raw)?);
        }

        if schemes.contains(&HttpAuthScheme::Negotiate) {
            warn!(
                service = %self.service_name,
                "The authentication handler for scheme NEGOTIATE (SPNEGO) is not supported"
            );
        }
        if schemes.contains(&HttpAuthScheme::Basic) {
            let provider_class = self
                .conf
                .worker_http_auth_basic_provider()
                .unwrap_or_else(|_| ANONYMOUS_AUTH_PROVIDER_CLASS.to_string());
            let handler = Arc::new(BasicAuthenticationHandler::with_factory(
                provider_class,
                Arc::clone(&self.factory),
            ));
            self.add_auth_handler(handler)?;
        }
        if schemes.contains(&HttpAuthScheme::Bearer) {
            let provider_class = self
                .conf
                .worker_http_auth_bearer_provider()
                .unwrap_or_else(|_| ANONYMOUS_AUTH_PROVIDER_CLASS.to_string());
            let handler = Arc::new(BearerAuthenticationHandler::with_factory(
                provider_class,
                Arc::clone(&self.factory),
            ));
            self.add_auth_handler(handler)?;
        }
        Ok(())
    }

    /// Initializes and registers an [`AuthenticationHandler`] if supported and not already registered.
    pub fn add_auth_handler(
        &self,
        handler: Arc<dyn AuthenticationHandler>,
    ) -> Result<(), AuthenticationError> {
        handler.init(&self.conf)?;
        let scheme = handler.auth_scheme();
        if handler.authentication_supported() {
            let mut handlers = self
                .auth_scheme_handlers
                .write()
                .unwrap_or_else(|p| p.into_inner());
            if handlers.iter().any(|(s, _)| *s == scheme) {
                warn!("Authentication handler has been defined for scheme {scheme}");
            } else {
                info!("Add authentication handler for scheme {scheme}");
                handlers.push((scheme, handler));
            }
        } else {
            warn!("The authentication handler for scheme {scheme} is not supported");
        }
        Ok(())
    }

    /// Finds the first registered handler matching `authorization`.
    pub fn get_matched_handler(
        &self,
        authorization: Option<&str>,
    ) -> Option<Arc<dyn AuthenticationHandler>> {
        let handlers = self
            .auth_scheme_handlers
            .read()
            .unwrap_or_else(|p| p.into_inner());
        handlers
            .iter()
            .find(|(_, handler)| handler.match_auth_scheme(authorization))
            .map(|(_, handler)| Arc::clone(handler))
    }

    /// Returns the list of currently active authentication schemes.
    pub fn supported_schemes(&self) -> Vec<HttpAuthScheme> {
        self.auth_scheme_handlers
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .map(|(scheme, _)| *scheme)
            .collect()
    }

    /// Returns `true` if at least one authentication handler is active.
    pub fn has_handlers(&self) -> bool {
        !self
            .auth_scheme_handlers
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .is_empty()
    }

    /// Returns `true` if `path` is configured to bypass authentication.
    pub fn is_bypass_path(&self, path: &str) -> bool {
        self.bypass_api_paths.contains(path)
    }

    /// Returns `true` if `principal` is listed in `celeborn.worker.http.auth.administers`.
    pub fn is_administrator(&self, principal: &str) -> bool {
        self.administrators.contains(principal)
    }

    /// Returns `true` for HTTP mutative methods (`POST`, `PUT`, `DELETE`, `PATCH`).
    #[inline]
    pub fn is_mutative_method(method: &Method) -> bool {
        matches!(
            *method,
            Method::POST | Method::PUT | Method::DELETE | Method::PATCH
        )
    }

    /// Destroys and clears all registered authentication handlers.
    pub fn destroy(&self) {
        let mut handlers = self
            .auth_scheme_handlers
            .write()
            .unwrap_or_else(|p| p.into_inner());
        for (_, handler) in handlers.drain(..) {
            handler.destroy();
        }
    }

    /// Applies this filter as an Axum middleware layer to `router`.
    pub fn layer_router<S>(self: Arc<Self>, router: Router<S>) -> Router<S>
    where
        S: Clone + Send + Sync + 'static,
    {
        router.layer(axum::middleware::from_fn_with_state(
            self,
            authentication_middleware,
        ))
    }

    /// Executes authentication, admin authorization for mutative requests, and audit logging.
    pub async fn handle(&self, mut request: Request<Body>, next: Next) -> Response {
        let client_ip = request
            .extensions()
            .get::<ConnectInfo<SocketAddr>>()
            .map(|ci| ci.0.ip().to_string());
        let proxy_client_ip = request
            .headers()
            .get(&self.proxy_client_ip_header)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);

        let method = request.method().clone();
        let method_str = method.as_str().to_string();
        let uri_path = request.uri().path().to_string();
        let params = request.uri().query().map(str::to_string);
        let protocol = format_http_version(request.version());

        let mut ctx = HttpAuthContext {
            client_ip,
            proxy_client_ip,
            client_identifier: None,
            auth_type: None,
        };

        if !self.has_handlers() || self.is_bypass_path(&uri_path) {
            request.extensions_mut().insert(ctx.clone());
            let response = next.run(request).await;
            self.emit_audit(
                &ctx,
                &method_str,
                &uri_path,
                params,
                protocol,
                response.status(),
            );
            return response;
        }

        let auth_header_owned = match request.headers().get(AUTHORIZATION) {
            Some(val) => match val.to_str() {
                Ok(s) => Some(s.to_string()),
                Err(_) => {
                    let response = (
                        StatusCode::UNAUTHORIZED,
                        "Malformed non-UTF-8 Authorization header",
                    )
                        .into_response();
                    self.emit_audit(
                        &ctx,
                        &method_str,
                        &uri_path,
                        params,
                        protocol,
                        response.status(),
                    );
                    return response;
                }
            },
            None => None,
        };
        let authorization = auth_header_owned.as_deref();

        let matched_handler = self.get_matched_handler(authorization);
        let response = match matched_handler {
            None => {
                debug!("No auth scheme matched for url: {uri_path}");
                (
                    StatusCode::UNAUTHORIZED,
                    format!(
                        "No auth scheme matched for {}",
                        authorization.unwrap_or("null")
                    ),
                )
                    .into_response()
            }
            Some(handler) => {
                ctx.auth_type = Some(handler.auth_scheme().to_string());
                match handler.authenticate(authorization, &ctx) {
                    Ok(AuthOutcome::Authenticated {
                        principal,
                        www_authenticate,
                    }) => {
                        ctx.client_identifier = Some(principal.clone());
                        if Self::is_mutative_method(&method) && !self.is_administrator(&principal) {
                            (
                                StatusCode::FORBIDDEN,
                                format!(
                                    "{principal} does not have admin privilege to perform {method_str} action"
                                ),
                            )
                                .into_response()
                        } else {
                            request.extensions_mut().insert(ctx.clone());
                            let mut resp = next.run(request).await;
                            if let Some(challenge) = www_authenticate {
                                if let Ok(val) = HeaderValue::from_str(&challenge) {
                                    resp.headers_mut().insert(WWW_AUTHENTICATE, val);
                                }
                            }
                            resp
                        }
                    }
                    Ok(AuthOutcome::Unauthorized {
                        www_authenticate,
                        message,
                    }) => {
                        let mut resp = (StatusCode::UNAUTHORIZED, message).into_response();
                        if let Some(challenge) = www_authenticate {
                            if let Ok(val) = HeaderValue::from_str(&challenge) {
                                resp.headers_mut().insert(WWW_AUTHENTICATE, val);
                            }
                        }
                        resp
                    }
                    Err(err) => {
                        // Mirrors AuthenticationFilter.scala catch AuthenticationException:
                        // clear auth context fields before audit logging and respond 403.
                        ctx.client_identifier = None;
                        ctx.client_ip = None;
                        ctx.proxy_client_ip = None;
                        ctx.auth_type = None;
                        (StatusCode::FORBIDDEN, err.to_string()).into_response()
                    }
                }
            }
        };

        self.emit_audit(
            &ctx,
            &method_str,
            &uri_path,
            params,
            protocol,
            response.status(),
        );
        response
    }

    fn emit_audit(
        &self,
        ctx: &HttpAuthContext,
        method: &str,
        uri: &str,
        params: Option<String>,
        protocol: String,
        status: StatusCode,
    ) {
        let record = AuditRecord {
            client_identifier: ctx.client_identifier.clone(),
            auth_type: ctx.auth_type.clone(),
            client_ip: ctx.client_ip.clone(),
            proxy_client_ip: ctx.proxy_client_ip.clone(),
            method: method.to_string(),
            uri: uri.to_string(),
            params,
            protocol,
            status: status.as_u16(),
        };
        let line = RestAuditLogger::audit(&record);
        if let Some(sink) = self
            .audit_sink
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
        {
            sink(&record, &line);
        }
    }
}

/// Axum middleware entry point delegating to [`AuthenticationFilter::handle`].
pub async fn authentication_middleware(
    State(filter): State<Arc<AuthenticationFilter>>,
    request: Request<Body>,
    next: Next,
) -> Response {
    filter.handle(request, next).await
}

fn format_http_version(version: Version) -> String {
    match version {
        Version::HTTP_09 => "HTTP/0.9".to_string(),
        Version::HTTP_10 => "HTTP/1.0".to_string(),
        Version::HTTP_11 => "HTTP/1.1".to_string(),
        Version::HTTP_2 => "HTTP/2.0".to_string(),
        Version::HTTP_3 => "HTTP/3.0".to_string(),
        other => format!("{other:?}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::routing::{get, post};
    use std::sync::Mutex;
    use tower::ServiceExt;

    struct StaticPasswordProvider {
        users: HashMap<String, String>,
        captured_extra: Mutex<Vec<HashMap<String, String>>>,
    }

    impl StaticPasswordProvider {
        fn new(pairs: &[(&str, &str)]) -> Self {
            Self {
                users: pairs
                    .iter()
                    .map(|(u, p)| ((*u).to_string(), (*p).to_string()))
                    .collect(),
                captured_extra: Mutex::new(Vec::new()),
            }
        }

        fn last_extra(&self) -> Option<HashMap<String, String>> {
            self.captured_extra.lock().unwrap().last().cloned()
        }
    }

    impl PasswdAuthenticationProvider for StaticPasswordProvider {
        fn authenticate(
            &self,
            credential: &dyn PasswordCredential,
        ) -> Result<Box<dyn Principal>, AuthenticationError> {
            self.captured_extra
                .lock()
                .unwrap()
                .push(credential.extra_info().clone());
            match self.users.get(credential.username()) {
                Some(expected) if expected == credential.password() => {
                    Ok(Box::new(BasicPrincipal::new(credential.username())))
                }
                _ => Err(AuthenticationError::failed(format!(
                    "Invalid credentials for user {}",
                    credential.username()
                ))),
            }
        }
    }

    struct StaticTokenProvider {
        tokens: HashMap<String, String>,
        captured_extra: Mutex<Vec<HashMap<String, String>>>,
    }

    impl StaticTokenProvider {
        fn new(pairs: &[(&str, &str)]) -> Self {
            Self {
                tokens: pairs
                    .iter()
                    .map(|(t, u)| ((*t).to_string(), (*u).to_string()))
                    .collect(),
                captured_extra: Mutex::new(Vec::new()),
            }
        }

        fn last_extra(&self) -> Option<HashMap<String, String>> {
            self.captured_extra.lock().unwrap().last().cloned()
        }
    }

    impl TokenAuthenticationProvider for StaticTokenProvider {
        fn authenticate(
            &self,
            credential: &dyn TokenCredential,
        ) -> Result<Box<dyn Principal>, AuthenticationError> {
            self.captured_extra
                .lock()
                .unwrap()
                .push(credential.extra_info().clone());
            match self.tokens.get(credential.token()) {
                Some(user) => Ok(Box::new(BasicPrincipal::new(user.clone()))),
                None => Err(AuthenticationError::failed("Invalid bearer token")),
            }
        }
    }

    fn basic_header(user_pass: &str) -> String {
        format!("Basic {}", BASE64_STANDARD.encode(user_pass.as_bytes()))
    }

    fn test_router(filter: Arc<AuthenticationFilter>) -> Router {
        let router = Router::new()
            .route("/api/v1/workers", get(|| async { "worker-ok" }))
            .route("/api/v1/workers/exit", post(|| async { "exit-ok" }))
            .route("/openapi.json", get(|| async { "{}" }))
            .route("/ping", get(|| async { "pong" }));
        filter.layer_router(router)
    }

    #[test]
    fn spi_principals_credentials_and_anonymous_provider() {
        let p1 = BasicPrincipal::new("alice");
        let p2 = BasicPrincipal::new("alice");
        assert_eq!(p1, p2);
        assert_eq!(p1.name(), "alice");
        assert_eq!(p1.get_name(), "alice");
        assert_eq!(p1.to_string(), "alice");

        let anon = AnonymousAuthenticationProviderImpl::new();
        let pwd_cred = DefaultPasswordCredential::new("bob", "ignored");
        let pwd_principal = PasswdAuthenticationProvider::authenticate(&anon, &pwd_cred).unwrap();
        assert_eq!(pwd_principal.name(), "bob");

        let tok_cred = DefaultTokenCredential::new("any-token");
        let tok_principal = TokenAuthenticationProvider::authenticate(&anon, &tok_cred).unwrap();
        assert_eq!(tok_principal.name(), "anonymous");

        assert_eq!(
            HttpAuthSchemes::with_name("BASIC").unwrap(),
            HttpAuthSchemes::BASIC
        );
        assert_eq!(
            HttpAuthSchemes::with_name("bearer").unwrap(),
            HttpAuthSchemes::BEARER
        );
        assert_eq!(
            HttpAuthSchemes::with_name("Negotiate").unwrap(),
            HttpAuthSchemes::NEGOTIATE
        );
        assert!(HttpAuthSchemes::with_name("DIGEST").is_err());
    }

    #[test]
    fn http_auth_utils_prefers_proxy_client_ip_over_remote_ip() {
        let ctx_both = HttpAuthContext {
            client_ip: Some("10.0.0.1".to_string()),
            proxy_client_ip: Some("192.168.1.50".to_string()),
            ..Default::default()
        };
        let extra = HttpAuthUtils::get_credential_extra_info(&ctx_both);
        assert_eq!(
            extra.get(Credential::CLIENT_IP_KEY).map(String::as_str),
            Some("192.168.1.50")
        );

        let ctx_direct = HttpAuthContext {
            client_ip: Some("10.0.0.2".to_string()),
            proxy_client_ip: None,
            ..Default::default()
        };
        let extra_direct = HttpAuthUtils::get_credential_extra_info(&ctx_direct);
        assert_eq!(
            extra_direct
                .get(Credential::CLIENT_IP_KEY)
                .map(String::as_str),
            Some("10.0.0.2")
        );
    }

    #[test]
    fn rest_audit_logger_matches_celeborn_tab_format() {
        let record = AuditRecord {
            client_identifier: Some("admin".to_string()),
            auth_type: Some("BASIC".to_string()),
            client_ip: Some("127.0.0.1".to_string()),
            proxy_client_ip: None,
            method: "GET".to_string(),
            uri: "/api/v1/workers".to_string(),
            params: Some("level=SYSTEM".to_string()),
            protocol: "HTTP/1.1".to_string(),
            status: 200,
        };
        let line = RestAuditLogger::format_audit_line(&record);
        assert_eq!(
            line,
            "user=admin(auth:BASIC)\tip=127.0.0.1\tproxyIp=null\tmethod=GET\turi=/api/v1/workers\tparams=level=SYSTEM\tprotocol=HTTP/1.1\tstatus=200"
        );
    }

    #[test]
    fn handler_authorization_extraction_supports_colon_prefix_and_rejects_empty() {
        let handler = BearerAuthenticationHandler::with_factory(
            "custom.TokenProvider",
            Arc::new(HttpAuthenticationFactory::new()),
        );
        assert!(handler.match_auth_scheme(Some("Bearer tok-123")));
        assert!(handler.match_auth_scheme(Some("  bearer tok-123")));
        assert!(!handler.match_auth_scheme(Some("Basic abc")));
        assert!(!handler.match_auth_scheme(None));

        assert_eq!(
            handler.get_authorization(Some("Bearer tok-123")).unwrap(),
            "tok-123"
        );
        assert_eq!(
            handler
                .get_authorization(Some("BEARER : tok-colon"))
                .unwrap(),
            "tok-colon"
        );
        assert!(handler.get_authorization(Some("Bearer   ")).is_err());
        assert!(handler.get_authorization(None).is_err());
    }

    #[tokio::test]
    async fn filter_passthrough_when_no_auth_schemes_configured_and_audits() {
        let conf = CelebornConf::new();
        let filter = Arc::new(AuthenticationFilter::new(conf, "worker").unwrap());
        let audits: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let audits_clone = Arc::clone(&audits);
        filter.set_audit_sink(Some(Arc::new(move |_rec, line| {
            audits_clone.lock().unwrap().push(line.to_string());
        })));

        let app = test_router(filter);
        let mut req = Request::builder()
            .uri("/api/v1/workers?foo=bar")
            .header("X-Real-IP", "203.0.113.5")
            .body(Body::empty())
            .unwrap();
        req.extensions_mut()
            .insert(ConnectInfo(SocketAddr::from(([127, 0, 0, 1], 45678))));

        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let lines = audits.lock().unwrap();
        assert_eq!(lines.len(), 1);
        assert!(lines[0].contains("user=null(auth:null)"));
        assert!(lines[0].contains("ip=127.0.0.1"));
        assert!(lines[0].contains("proxyIp=203.0.113.5"));
        assert!(lines[0].contains("uri=/api/v1/workers"));
        assert!(lines[0].contains("params=foo=bar"));
        assert!(lines[0].contains("status=200"));
    }

    #[tokio::test]
    async fn basic_auth_enforces_credentials_admin_roles_and_bypass_paths() {
        let factory = Arc::new(HttpAuthenticationFactory::new());
        let provider = Arc::new(StaticPasswordProvider::new(&[
            ("admin", "secret"),
            ("viewer", "pass123"),
        ]));
        factory.register_password_provider_instance(
            "com.example.StaticPasswordProvider",
            Arc::clone(&provider) as Arc<dyn PasswdAuthenticationProvider>,
        );

        let conf = CelebornConf::new();
        conf.set("celeborn.worker.http.auth.supportedSchemes", "BASIC")
            .unwrap();
        conf.set(
            "celeborn.worker.http.auth.basic.provider",
            "com.example.StaticPasswordProvider",
        )
        .unwrap();
        conf.set("celeborn.worker.http.auth.administers", "admin")
            .unwrap();
        conf.set("celeborn.http.auth.bypass.api.paths", "/ping")
            .unwrap();

        let filter = Arc::new(AuthenticationFilter::with_factory(conf, "worker", factory).unwrap());
        assert_eq!(filter.supported_schemes(), vec![HttpAuthScheme::Basic]);
        let app = test_router(Arc::clone(&filter));

        // 1. Default bypass path (/openapi.json) and configured bypass path (/ping) succeed unauthenticated.
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/openapi.json")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let resp = app
            .clone()
            .oneshot(Request::builder().uri("/ping").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        // 2. Missing Authorization header returns 401 Unauthorized.
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/workers")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

        // 3. Malformed Basic credentials (missing colon) returns 401 with WWW-Authenticate: BASIC.
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/workers")
                    .header(AUTHORIZATION, basic_header("nocolon"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            resp.headers()
                .get(WWW_AUTHENTICATE)
                .and_then(|v| v.to_str().ok()),
            Some("BASIC")
        );

        // 4. Invalid Base64 returns 401 without panicking.
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/workers")
                    .header(AUTHORIZATION, "Basic !!!not-base64!!!")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

        // 5. Wrong password throws AuthenticationError -> 403 Forbidden.
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/workers")
                    .header(AUTHORIZATION, basic_header("admin:wrong"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);

        // 6. Valid non-admin can GET but is forbidden (403) from POST.
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/workers")
                    .header(AUTHORIZATION, basic_header("viewer:pass123"))
                    .header("X-Real-IP", "198.51.100.7")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            provider
                .last_extra()
                .and_then(|m| m.get(Credential::CLIENT_IP_KEY).cloned())
                .as_deref(),
            Some("198.51.100.7")
        );

        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/workers/exit")
                    .header(AUTHORIZATION, basic_header("viewer:pass123"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);

        // 7. Valid admin succeeds on mutative POST.
        let resp = app
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/workers/exit")
                    .header(AUTHORIZATION, basic_header("admin:secret"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn bearer_auth_and_anonymous_mode_behave_faithfully() {
        // Part A: Strict Bearer token provider.
        let factory = Arc::new(HttpAuthenticationFactory::new());
        let token_provider = Arc::new(StaticTokenProvider::new(&[("tok-admin", "admin")]));
        factory.register_token_provider_instance(
            "com.example.StaticTokenProvider",
            Arc::clone(&token_provider) as Arc<dyn TokenAuthenticationProvider>,
        );

        let conf = CelebornConf::new();
        conf.set("celeborn.worker.http.auth.supportedSchemes", "BEARER")
            .unwrap();
        conf.set(
            "celeborn.worker.http.auth.bearer.provider",
            "com.example.StaticTokenProvider",
        )
        .unwrap();
        conf.set("celeborn.worker.http.auth.administers", "admin")
            .unwrap();

        let filter = Arc::new(AuthenticationFilter::with_factory(conf, "worker", factory).unwrap());
        let app = test_router(Arc::clone(&filter));

        // Valid bearer token works for GET and POST (admin).
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/workers/exit")
                    .header(AUTHORIZATION, "Bearer tok-admin")
                    .header("X-Real-IP", "10.20.30.40")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            token_provider
                .last_extra()
                .and_then(|m| m.get(Credential::CLIENT_IP_KEY).cloned())
                .as_deref(),
            Some("10.20.30.40")
        );

        // Invalid bearer token -> 403 Forbidden.
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/workers")
                    .header(AUTHORIZATION, "Bearer bad-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);

        // Part B: Default AnonymousAuthenticationProviderImpl under BASIC allows missing header as "anonymous".
        let anon_conf = CelebornConf::new();
        anon_conf
            .set("celeborn.worker.http.auth.supportedSchemes", "BASIC")
            .unwrap();
        let anon_filter = Arc::new(AuthenticationFilter::new(anon_conf, "worker").unwrap());
        let audits: Arc<Mutex<Vec<AuditRecord>>> = Arc::new(Mutex::new(Vec::new()));
        let audits_clone = Arc::clone(&audits);
        anon_filter.set_audit_sink(Some(Arc::new(move |rec, _| {
            audits_clone.lock().unwrap().push(rec.clone());
        })));

        let anon_app = test_router(Arc::clone(&anon_filter));
        let resp = anon_app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/workers")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            audits.lock().unwrap()[0].client_identifier.as_deref(),
            Some("anonymous")
        );

        // Anonymous with Basic header extracts username without validating password.
        let resp = anon_app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/workers")
                    .header(AUTHORIZATION, basic_header("jdoe:"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            audits.lock().unwrap()[1].client_identifier.as_deref(),
            Some("jdoe")
        );

        // Anonymous with non-empty header containing no payload after scheme returns 403 Forbidden.
        let resp = anon_app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/workers")
                    .header(AUTHORIZATION, "Basic")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);

        // Destroy clears registered handlers.
        anon_filter.destroy();
        assert!(!anon_filter.has_handlers());
    }

    #[tokio::test]
    async fn multi_scheme_routing_audit_clearing_and_extension_injection() {
        let factory = Arc::new(HttpAuthenticationFactory::new());
        factory.register_password_provider_instance(
            "com.example.MultiPasswd",
            Arc::new(StaticPasswordProvider::new(&[("alice", "p:a:s:s")])),
        );
        factory.register_token_provider_instance(
            "com.example.MultiToken",
            Arc::new(StaticTokenProvider::new(&[("jwt-bob", "bob")])),
        );

        let conf = CelebornConf::new();
        conf.set(
            "celeborn.worker.http.auth.supportedSchemes",
            "NEGOTIATE,BASIC,BEARER",
        )
        .unwrap();
        conf.set(
            "celeborn.worker.http.auth.basic.provider",
            "com.example.MultiPasswd",
        )
        .unwrap();
        conf.set(
            "celeborn.worker.http.auth.bearer.provider",
            "com.example.MultiToken",
        )
        .unwrap();
        conf.set("celeborn.worker.http.auth.administers", "alice")
            .unwrap();

        let filter = Arc::new(AuthenticationFilter::with_factory(conf, "worker", factory).unwrap());
        assert_eq!(
            filter.supported_schemes(),
            vec![HttpAuthScheme::Basic, HttpAuthScheme::Bearer]
        );

        let audits: Arc<Mutex<Vec<AuditRecord>>> = Arc::new(Mutex::new(Vec::new()));
        let audits_clone = Arc::clone(&audits);
        filter.set_audit_sink(Some(Arc::new(move |rec, _| {
            audits_clone.lock().unwrap().push(rec.clone());
        })));

        let router = Router::new()
            .route(
                "/whoami",
                get(|req: Request<Body>| async move {
                    let ctx = req.extensions().get::<HttpAuthContext>().cloned().unwrap();
                    format!(
                        "{}:{}",
                        ctx.client_identifier.unwrap_or_default(),
                        ctx.auth_type.unwrap_or_default()
                    )
                }),
            )
            .route("/mutate", post(|| async { "ok" }));
        let app = filter.layer_router(router);

        // Basic auth with colon in password succeeds and injects HttpAuthContext.
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/whoami")
                    .header(AUTHORIZATION, basic_header("alice:p:a:s:s"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), 1024).await.unwrap();
        assert_eq!(&body[..], b"alice:BASIC");

        // Bearer auth routes to Bearer handler and injects HttpAuthContext.
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/whoami")
                    .header(AUTHORIZATION, "Bearer jwt-bob")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), 1024).await.unwrap();
        assert_eq!(&body[..], b"bob:BEARER");

        // Non-admin mutative request returns 403 and preserves user + auth_type in audit record.
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/mutate")
                    .header(AUTHORIZATION, "Bearer jwt-bob")
                    .header("X-Real-IP", "10.0.0.9")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
        {
            let recorded = audits.lock().unwrap();
            let last = recorded.last().unwrap();
            assert_eq!(last.status, 403);
            assert_eq!(last.client_identifier.as_deref(), Some("bob"));
            assert_eq!(last.auth_type.as_deref(), Some("BEARER"));
            assert_eq!(last.proxy_client_ip.as_deref(), Some("10.0.0.9"));
        }

        // AuthenticationError returns 403 and clears context fields before auditing.
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/whoami")
                    .header(AUTHORIZATION, "Bearer unknown-token")
                    .header("X-Real-IP", "10.0.0.9")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
        {
            let recorded = audits.lock().unwrap();
            let last = recorded.last().unwrap();
            assert_eq!(last.status, 403);
            assert_eq!(last.client_identifier, None);
            assert_eq!(last.auth_type, None);
            assert_eq!(last.client_ip, None);
            assert_eq!(last.proxy_client_ip, None);
        }

        // Malformed non-UTF-8 Authorization header returns 401 without panicking.
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/whoami")
                    .header(
                        AUTHORIZATION,
                        HeaderValue::from_bytes(&[0xff, 0xfe]).unwrap(),
                    )
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    }

    #[test]
    fn filter_rejects_unknown_scheme_and_skips_unregistered_provider() {
        let bad_scheme_conf = CelebornConf::new();
        bad_scheme_conf
            .set("celeborn.worker.http.auth.supportedSchemes", "INVALID")
            .unwrap();
        assert!(matches!(
            AuthenticationFilter::new(bad_scheme_conf, "worker"),
            Err(AuthenticationError::UnsupportedScheme(_))
        ));

        let unknown_provider_conf = CelebornConf::new();
        unknown_provider_conf
            .set("celeborn.worker.http.auth.supportedSchemes", "BASIC")
            .unwrap();
        unknown_provider_conf
            .set(
                "celeborn.worker.http.auth.basic.provider",
                "com.example.DoesNotExist",
            )
            .unwrap();
        let filter = AuthenticationFilter::new(unknown_provider_conf, "worker").unwrap();
        assert!(!filter.has_handlers());

        let factory = HttpAuthenticationFactory::new();
        assert!(factory
            .get_password_authentication_provider("com.example.DoesNotExist", &CelebornConf::new())
            .is_err());
        assert!(factory
            .get_token_authentication_provider("com.example.DoesNotExist", &CelebornConf::new())
            .is_err());
    }
}
