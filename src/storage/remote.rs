//! Remote HDFS (`hdfs-native`) and rustls-backed S3 multipart upload/read/expiry backends.
//!
//! Mirrors Apache Celeborn 0.7.0 worker remote storage integration:
//! - [`MultipartUploadHandler`]: object-safe async trait matching
//!   `org.apache.celeborn.server.common.service.mpu.MultipartUploadHandler`
//! - [`S3Client`] & [`S3MultipartUploadHandlerSharedState`] & [`S3MultipartUploadHandler`]:
//!   pure-Rust, `rustls`-backed AWS SigV4 S3 client supporting path-style and virtual-hosted-style
//!   endpoints (AWS S3, Garage, MinIO), multipart upload with `ListParts` assembly and
//!   exponential-backoff retries, abort on empty upload or destroy, ranged `GET` reads, and
//!   prefix/object deletion + orphaned multipart upload cleanup for expired shuffles
//! - [`HdfsClient`], [`HdfsFileWriter`], [`HdfsFileReader`]: `hdfs-native` adapter for HDFS
//!   shuffle storage (`create`, `append`, safe non-panicking `read_at`, `mkdirs`,
//!   `delete_recursive`, `list_status`, `rename`, `set_replication`, and shuffle expiry cleanup)

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::{self, StreamExt};
use hmac::{Hmac, KeyInit, Mac};
use jiff::Timestamp;
use parking_lot::RwLock;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, AUTHORIZATION, CONTENT_TYPE, RANGE};
use reqwest::{Client as HttpClient, Method, StatusCode as HttpStatusCode};
use sha2::{Digest, Sha256};
use thiserror::Error;
use tracing::{debug, info, warn};
use url::Url;

use crate::common::conf::CelebornConf;
use crate::common::utils::{CelebornHadoopUtils, HdfsClientConfig, S3ClientConfig};
use crate::common::CelebornError;

type HmacSha256 = Hmac<Sha256>;

/// Default Unix directory permission used by Celeborn on HDFS (`rwxr-xr-x`).
pub const DEFAULT_HDFS_DIR_PERMISSION: u32 = 0o755;

/// Default Unix file permission used by Celeborn on HDFS (`rw-r--r--`).
pub const DEFAULT_HDFS_FILE_PERMISSION: u32 = 0o644;

/// Maximum S3 multipart part number allowed by the S3 specification.
pub const S3_MAX_PART_NUMBER: i32 = 10_000;

/// Default maximum concurrent S3 DELETE requests during prefix cleanup.
const DEFAULT_S3_DELETE_CONCURRENCY: usize = 16;

/// Default HTTP connect timeout for S3 requests.
const DEFAULT_S3_CONNECT_TIMEOUT_MS: u64 = 15_000;

/// Default HTTP request timeout for S3 requests.
const DEFAULT_S3_REQUEST_TIMEOUT_MS: u64 = 120_000;

/// Default HTTP connection pool max idle connections per host for S3.
const DEFAULT_S3_MAX_IDLE_PER_HOST: usize = 32;

/// SHA-256 hex digest of an empty byte slice.
const EMPTY_SHA256_HEX: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

/// Errors produced by remote S3 and HDFS storage backends.
#[derive(Debug, Error)]
pub enum RemoteStorageError {
    /// Invalid or incomplete S3/HDFS client configuration.
    #[error("invalid remote storage config: {0}")]
    InvalidConfig(String),

    /// Malformed S3/HDFS URI, bucket mismatch, or invalid object key/path.
    #[error("invalid remote storage path: {0}")]
    InvalidPath(String),

    /// Invalid operation state (e.g., uploading before `start_upload`, invalid part number).
    #[error("invalid remote storage state: {0}")]
    InvalidState(String),

    /// Requested object, file, or upload does not exist.
    #[error("remote storage object not found: {0}")]
    NotFound(String),

    /// File or directory already exists when overwrite is disabled.
    #[error("remote storage object already exists: {0}")]
    AlreadyExists(String),

    /// Non-success HTTP/S3 API error response.
    #[error("S3 HTTP error (status={status}, code={code:?}): {message}")]
    Http {
        status: u16,
        code: Option<String>,
        message: String,
    },

    /// Network, TLS, or timeout error while communicating with S3.
    #[error("remote storage transport error: {0}")]
    Transport(String),

    /// Failed to parse XML response returned by an S3 endpoint.
    #[error("S3 XML parse error: {0}")]
    XmlParse(String),

    /// Underlying `hdfs-native` client error.
    #[error("HDFS error: {0}")]
    Hdfs(String),

    /// Local or stream I/O error.
    #[error("remote storage I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// Configuration extraction error from `celeborn-common`.
    #[error("remote storage config error: {0}")]
    Config(#[from] CelebornError),

    /// Operation attempted after the client or handler was closed.
    #[error("remote storage handle is closed: {0}")]
    Closed(String),
}

impl RemoteStorageError {
    /// Returns `true` if the error represents a missing object, file, or multipart upload.
    pub fn is_not_found(&self) -> bool {
        match self {
            Self::NotFound(_) => true,
            Self::Http { status, code, .. } => {
                *status == 404
                    || matches!(
                        code.as_deref(),
                        Some("NoSuchKey" | "NoSuchUpload" | "NoSuchBucket" | "NotFound")
                    )
            }
            _ => false,
        }
    }

    /// Returns `true` if the error is transient and eligible for exponential-backoff retry.
    ///
    /// Mirrors AWS SDK `PredefinedRetryPolicies.DEFAULT_RETRY_CONDITION`.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Transport(_) => true,
            Self::Io(err) => matches!(
                err.kind(),
                std::io::ErrorKind::TimedOut
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::ConnectionAborted
                    | std::io::ErrorKind::Interrupted
                    | std::io::ErrorKind::WouldBlock
                    | std::io::ErrorKind::UnexpectedEof
            ),
            Self::Http { status, code, .. } => {
                if matches!(*status, 408 | 429 | 500 | 502 | 503 | 504) {
                    return true;
                }
                matches!(
                    code.as_deref(),
                    Some(
                        "SlowDown"
                            | "RequestTimeout"
                            | "InternalError"
                            | "ServiceUnavailable"
                            | "Throttling"
                            | "ThrottlingException"
                            | "RequestThrottled"
                            | "PriorRequestNotComplete"
                            | "EC2ThrottledException"
                    )
                )
            }
            _ => false,
        }
    }
}

impl From<hdfs_native::HdfsError> for RemoteStorageError {
    fn from(err: hdfs_native::HdfsError) -> Self {
        match err {
            hdfs_native::HdfsError::FileNotFound(path) => Self::NotFound(path),
            hdfs_native::HdfsError::AlreadyExists(path) => Self::AlreadyExists(path),
            hdfs_native::HdfsError::InvalidPath(msg) => Self::InvalidPath(msg),
            hdfs_native::HdfsError::InvalidArgument(msg) => Self::InvalidConfig(msg),
            hdfs_native::HdfsError::UrlParseError(e) => Self::InvalidConfig(e.to_string()),
            hdfs_native::HdfsError::IOError(io_err) => Self::Io(io_err),
            other => Self::Hdfs(other.to_string()),
        }
    }
}

impl From<RemoteStorageError> for CelebornError {
    fn from(err: RemoteStorageError) -> Self {
        match err {
            RemoteStorageError::InvalidConfig(msg) | RemoteStorageError::InvalidPath(msg) => {
                CelebornError::InvalidConfig(msg)
            }
            RemoteStorageError::Closed(msg) => CelebornError::already_closed(msg),
            RemoteStorageError::Io(io_err) => CelebornError::Io(io_err),
            RemoteStorageError::Config(conf_err) => conf_err,
            other => CelebornError::celeborn_io(other.to_string()),
        }
    }
}

/// Result alias for remote storage operations.
pub type RemoteStorageResult<T> = std::result::Result<T, RemoteStorageError>;

// ---------------------------------------------------------------------------
// MultipartUploadHandler Trait
// ---------------------------------------------------------------------------

/// Async multipart upload abstraction mirroring
/// `org.apache.celeborn.server.common.service.mpu.MultipartUploadHandler`.
///
/// Methods take `&self` so a single handler wrapped in `Arc<dyn MultipartUploadHandler>`
/// can be shared safely across concurrent flusher tasks.
pub trait MultipartUploadHandler: Send + Sync {
    /// Initiates a new remote multipart upload session.
    fn start_upload(&self) -> BoxFuture<'_, RemoteStorageResult<()>>;

    /// Uploads a single 1-based part. Empty payloads are a no-op.
    fn put_part(
        &self,
        data: Bytes,
        part_number: i32,
        final_flush: bool,
    ) -> BoxFuture<'_, RemoteStorageResult<()>>;

    /// Completes the multipart upload, or aborts it if no parts were uploaded.
    fn complete(&self) -> BoxFuture<'_, RemoteStorageResult<()>>;

    /// Aborts the multipart upload (idempotent if not started or already absent).
    fn abort(&self) -> BoxFuture<'_, RemoteStorageResult<()>>;

    /// Releases handler-local resources without shutting down shared client state.
    fn close(&self);
}

// ---------------------------------------------------------------------------
// S3 Models & Helpers
// ---------------------------------------------------------------------------

/// Credentials used for AWS Signature Version 4 signing.
#[derive(Clone, PartialEq, Eq)]
pub struct S3Credentials {
    pub access_key: String,
    pub secret_key: String,
    pub session_token: Option<String>,
}

impl fmt::Debug for S3Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3Credentials")
            .field("access_key", &"<redacted>")
            .field("secret_key", &"<redacted>")
            .field("has_session_token", &self.session_token.is_some())
            .finish()
    }
}

/// Completed or uploaded multipart part descriptor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompletedPart {
    pub part_number: i32,
    pub etag: String,
}

/// Result of completing an S3 multipart upload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompleteMultipartUploadResult {
    pub location: Option<String>,
    pub bucket: Option<String>,
    pub key: Option<String>,
    pub etag: Option<String>,
}

/// Metadata for an S3 object returned by `HEAD` or `ListObjectsV2`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3ObjectMeta {
    pub key: String,
    pub size: u64,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
}

/// Descriptor for an active in-progress multipart upload returned by `ListMultipartUploads`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MultipartUploadInfo {
    pub key: String,
    pub upload_id: String,
}

/// Summary of objects deleted and multipart uploads aborted by [`S3Client::cleanup_prefix`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct S3CleanupStats {
    pub deleted_objects: usize,
    pub aborted_uploads: usize,
}

/// Exponential backoff policy mirroring `S3MultipartUploadHandlerSharedState`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct S3RetryPolicy {
    pub max_retries: u32,
    pub base_delay_ms: u64,
    pub max_backoff_ms: u64,
}

impl S3RetryPolicy {
    /// Creates a retry policy from Celeborn `S3ClientConfig` parameters.
    pub fn new(max_retries: i32, base_delay_ms: i32, max_backoff_ms: i32) -> Self {
        Self {
            max_retries: max_retries.max(1) as u32,
            base_delay_ms: base_delay_ms.max(0) as u64,
            max_backoff_ms: max_backoff_ms.max(0) as u64,
        }
    }

    /// Computes exponential backoff delay (ms) for 1-based `attempt`:
    /// `min(max_backoff_ms, base_delay_ms * 2^(attempt - 1))`.
    pub fn backoff_ms(&self, attempt: u32) -> u64 {
        let shift = attempt.saturating_sub(1).min(62);
        let factor = 1u64.checked_shl(shift).unwrap_or(u64::MAX);
        self.base_delay_ms
            .saturating_mul(factor)
            .min(self.max_backoff_ms)
    }
}

/// Parses an `s3://` or `s3a://` URI into `(bucket, key)` with leading `/` stripped from `key`.
pub fn parse_s3_uri(uri: &str) -> RemoteStorageResult<(String, String)> {
    let rest = uri
        .strip_prefix("s3a://")
        .or_else(|| uri.strip_prefix("s3://"))
        .ok_or_else(|| {
            RemoteStorageError::InvalidPath(format!("expected s3:// or s3a:// URI, got '{uri}'"))
        })?;

    let (bucket, raw_key) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx + 1..]),
        None => (rest, ""),
    };

    if bucket.is_empty() {
        return Err(RemoteStorageError::InvalidPath(format!(
            "S3 URI '{uri}' is missing bucket name"
        )));
    }

    let key = raw_key.trim_start_matches('/').to_string();
    Ok((bucket.to_string(), key))
}

/// Percent-encodes a string according to AWS SigV4 `UriEncode` rules.
///
/// Unreserved bytes (`A-Z`, `a-z`, `0-9`, `-`, `_`, `.`, `~`) are preserved;
/// `/` is preserved only when `encode_slash` is `false`. All other bytes use
/// uppercase `%XX` hex encoding.
pub fn aws_uri_encode(input: &str, encode_slash: bool) -> String {
    let mut out = String::with_capacity(input.len());
    for &b in input.as_bytes() {
        let is_unreserved = b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~');
        if is_unreserved || (b == b'/' && !encode_slash) {
            out.push(b as char);
        } else {
            const HEX: &[u8; 16] = b"0123456789ABCDEF";
            out.push('%');
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0f) as usize] as char);
        }
    }
    out
}

fn sha256_hex(data: &[u8]) -> String {
    if data.is_empty() {
        return EMPTY_SHA256_HEX.to_string();
    }
    let mut hasher = Sha256::new();
    hasher.update(data);
    hex::encode(hasher.finalize())
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC-SHA256 accepts any key size");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn canonical_query_string(query: &[(&str, &str)]) -> String {
    if query.is_empty() {
        return String::new();
    }
    let mut encoded: Vec<(String, String)> = query
        .iter()
        .map(|(k, v)| (aws_uri_encode(k, true), aws_uri_encode(v, true)))
        .collect();
    encoded.sort();
    encoded
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
}

/// Computes the HTTP `Host` header value from a parsed URL (omitting default ports 80/443).
fn host_header_for_url(url: &Url) -> RemoteStorageResult<String> {
    let host = url.host_str().ok_or_else(|| {
        RemoteStorageError::InvalidConfig(format!("S3 endpoint URL '{url}' has no host"))
    })?;
    Ok(match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_string(),
    })
}

/// Builds a SigV4 `Authorization` header value plus `x-amz-date` and `x-amz-content-sha256`
/// for a canonical S3 request at a given UTC timestamp.
#[allow(clippy::too_many_arguments)]
fn sign_sigv4_request(
    method: &str,
    canonical_uri: &str,
    canonical_query: &str,
    host_header: &str,
    payload_sha256: &str,
    region: &str,
    credentials: &S3Credentials,
    amz_date: &str,
    date_stamp: &str,
    extra_signed_headers: &[(&str, &str)],
) -> String {
    let mut headers: BTreeMap<String, String> = BTreeMap::new();
    headers.insert("host".to_string(), host_header.trim().to_string());
    headers.insert(
        "x-amz-content-sha256".to_string(),
        payload_sha256.to_string(),
    );
    headers.insert("x-amz-date".to_string(), amz_date.to_string());
    if let Some(token) = &credentials.session_token {
        headers.insert("x-amz-security-token".to_string(), token.trim().to_string());
    }
    for (name, value) in extra_signed_headers {
        headers.insert(name.to_ascii_lowercase(), value.trim().to_string());
    }

    let mut canonical_headers = String::new();
    let mut signed_headers_parts = Vec::with_capacity(headers.len());
    for (k, v) in &headers {
        canonical_headers.push_str(k);
        canonical_headers.push(':');
        canonical_headers.push_str(v);
        canonical_headers.push('\n');
        signed_headers_parts.push(k.as_str());
    }
    let signed_headers = signed_headers_parts.join(";");

    let canonical_request = format!(
        "{method}\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_sha256}"
    );

    let credential_scope = format!("{date_stamp}/{region}/s3/aws4_request");
    let hashed_canonical_request = sha256_hex(canonical_request.as_bytes());
    let string_to_sign =
        format!("AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{hashed_canonical_request}");

    let k_secret = format!("AWS4{}", credentials.secret_key);
    let k_date = hmac_sha256(k_secret.as_bytes(), date_stamp.as_bytes());
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, b"s3");
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let signature = hex::encode(hmac_sha256(&k_signing, string_to_sign.as_bytes()));

    format!(
        "AWS4-HMAC-SHA256 Credential={}/{credential_scope}, SignedHeaders={signed_headers}, Signature={signature}",
        credentials.access_key
    )
}

fn escape_xml_text(s: &str) -> String {
    let mut escaped = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            _ => escaped.push(ch),
        }
    }
    escaped
}

fn xml_child_text<'a>(node: roxmltree::Node<'a, 'a>, tag: &str) -> Option<String> {
    node.children()
        .find(|n| n.is_element() && n.tag_name().name() == tag)
        .and_then(|n| n.text())
        .map(ToString::to_string)
}

fn parse_s3_xml_error(body: &str) -> Option<(Option<String>, String)> {
    let doc = roxmltree::Document::parse(body).ok()?;
    let root = doc.root_element();
    if root.tag_name().name() != "Error" {
        return None;
    }
    let code = xml_child_text(root, "Code");
    let message = xml_child_text(root, "Message")
        .or_else(|| code.clone())
        .unwrap_or_else(|| body.trim().to_string());
    Some((code, message))
}

fn is_loopback_host(url: &Url) -> bool {
    match url.host() {
        Some(url::Host::Domain(d)) => d.eq_ignore_ascii_case("localhost"),
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        None => false,
    }
}

fn parse_s3_endpoint(config: &S3ClientConfig) -> RemoteStorageResult<Url> {
    let ssl_enabled = config
        .properties
        .get("fs.s3a.connection.ssl.enabled")
        .map(|v| !v.trim().eq_ignore_ascii_case("false"))
        .unwrap_or(true);

    let raw = match config.endpoint.as_deref().map(str::trim) {
        Some(ep) if !ep.is_empty() => {
            if ep.contains("://") {
                ep.to_string()
            } else if ssl_enabled {
                format!("https://{ep}")
            } else {
                format!("http://{ep}")
            }
        }
        _ => {
            let region = config.region.trim();
            if region.is_empty() {
                "https://s3.amazonaws.com".to_string()
            } else {
                format!("https://s3.{region}.amazonaws.com")
            }
        }
    };

    let url = Url::parse(&raw).map_err(|e| {
        RemoteStorageError::InvalidConfig(format!("invalid S3 endpoint '{raw}': {e}"))
    })?;
    if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
        return Err(RemoteStorageError::InvalidConfig(format!(
            "S3 endpoint '{raw}' must be an http:// or https:// URL with a host"
        )));
    }
    Ok(url)
}

fn resolve_s3_credentials(config: &S3ClientConfig) -> RemoteStorageResult<Option<S3Credentials>> {
    let access_key = config
        .access_key
        .clone()
        .filter(|s| !s.is_empty())
        .or_else(|| {
            std::env::var("AWS_ACCESS_KEY_ID")
                .ok()
                .filter(|s| !s.is_empty())
        });
    let secret_key = config
        .secret_key
        .clone()
        .filter(|s| !s.is_empty())
        .or_else(|| {
            std::env::var("AWS_SECRET_ACCESS_KEY")
                .ok()
                .filter(|s| !s.is_empty())
        });
    let session_token = config
        .session_token
        .clone()
        .filter(|s| !s.is_empty())
        .or_else(|| {
            std::env::var("AWS_SESSION_TOKEN")
                .ok()
                .filter(|s| !s.is_empty())
        });

    match (access_key, secret_key) {
        (Some(access_key), Some(secret_key)) => Ok(Some(S3Credentials {
            access_key,
            secret_key,
            session_token,
        })),
        (None, None) => {
            let anonymous_allowed = config
                .properties
                .get("fs.s3a.aws.credentials.provider")
                .map(|p| p.contains("AnonymousAWSCredentialsProvider"))
                .unwrap_or(false);
            if anonymous_allowed {
                Ok(None)
            } else {
                Err(RemoteStorageError::InvalidConfig(
                    "S3 credentials not configured (set fs.s3a.access.key / fs.s3a.secret.key or AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY)".to_string(),
                ))
            }
        }
        _ => Err(RemoteStorageError::InvalidConfig(
            "S3 credentials incomplete: both access key and secret key must be set".to_string(),
        )),
    }
}

// ---------------------------------------------------------------------------
// S3 HTTP Transport Abstraction & S3Client (rustls-backed)
// ---------------------------------------------------------------------------

/// Low-level signed HTTP request passed from [`S3Client`] to [`S3HttpTransport`].
#[derive(Debug, Clone)]
pub struct S3HttpRequest {
    /// Uppercase HTTP method (e.g. `GET`, `PUT`, `POST`, `HEAD`, `DELETE`).
    pub method: String,
    /// Full resolved request URL.
    pub url: String,
    /// Request target (`path` plus optional `?query`, e.g. `/bucket/key?uploads=`).
    pub target: String,
    /// Lowercase header name/value pairs, including SigV4 auth headers and `host`.
    pub headers: BTreeMap<String, String>,
    /// Request payload bytes.
    pub body: Bytes,
}

/// Low-level HTTP response returned by [`S3HttpTransport`] to [`S3Client`].
#[derive(Debug, Clone)]
pub struct S3HttpResponse {
    /// HTTP status code (e.g. 200, 204, 206, 404).
    pub status: u16,
    /// Response header name/value pairs.
    pub headers: Vec<(String, String)>,
    /// Response payload bytes.
    pub body: Bytes,
}

/// Low-level HTTP transport executed by [`S3Client`] after URL resolution and AWS SigV4 signing.
///
/// The default production transport uses `reqwest::Client` configured with `rustls` TLS.
/// Custom implementations may be injected via [`S3Client::with_http_transport`] for deterministic
/// in-process testing without binding OS network sockets.
pub trait S3HttpTransport: Send + Sync {
    /// Executes a signed HTTP request and returns the raw HTTP response.
    fn send(&self, request: S3HttpRequest) -> BoxFuture<'_, RemoteStorageResult<S3HttpResponse>>;
}

enum S3Transport {
    Reqwest(HttpClient),
    Custom(Arc<dyn S3HttpTransport>),
}

struct S3ClientInner {
    transport: S3Transport,
    config: S3ClientConfig,
    endpoint: Url,
    region: String,
    credentials: Option<S3Credentials>,
    retry_policy: S3RetryPolicy,
    closed: AtomicBool,
}

/// Pure-Rust, `rustls`-backed S3 client supporting AWS SigV4, path-style and
/// virtual-hosted-style addressing (AWS S3, Garage, MinIO), multipart uploads,
/// ranged GET reads, and prefix/object expiry cleanup.
#[derive(Clone)]
pub struct S3Client {
    inner: Arc<S3ClientInner>,
}

impl fmt::Debug for S3Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3Client")
            .field("bucket", &self.inner.config.bucket)
            .field("prefix", &self.inner.config.prefix)
            .field("endpoint", &self.inner.endpoint.as_str())
            .field("region", &self.inner.region)
            .field("path_style_access", &self.inner.config.path_style_access)
            .field("retry_policy", &self.inner.retry_policy)
            .finish()
    }
}

/// Shared state alias mirroring `S3MultipartUploadHandler.S3MultipartUploadHandlerSharedState`.
pub type S3MultipartUploadHandlerSharedState = S3Client;

impl S3Client {
    /// Builds an [`S3Client`] from an extracted [`S3ClientConfig`].
    ///
    /// Strictly uses `rustls` TLS (`reqwest::ClientBuilder::tls_backend_rustls`).
    pub fn from_config(config: S3ClientConfig) -> RemoteStorageResult<Self> {
        if config.bucket.trim().is_empty() {
            return Err(RemoteStorageError::InvalidConfig(
                "S3 bucket name must not be empty".to_string(),
            ));
        }

        let endpoint = parse_s3_endpoint(&config)?;
        let credentials = resolve_s3_credentials(&config)?;
        let region = if config.region.trim().is_empty() {
            "us-east-1".to_string()
        } else {
            config.region.trim().to_string()
        };
        let retry_policy = S3RetryPolicy::new(
            config.max_retries,
            config.base_delay_ms,
            config.max_backoff_ms,
        );

        let connect_timeout_ms = config
            .properties
            .get("fs.s3a.connection.establish.timeout")
            .and_then(|v| v.trim().parse::<u64>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(DEFAULT_S3_CONNECT_TIMEOUT_MS);
        let request_timeout_ms = config
            .properties
            .get("fs.s3a.connection.timeout")
            .and_then(|v| v.trim().parse::<u64>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(DEFAULT_S3_REQUEST_TIMEOUT_MS);
        let max_idle = config
            .properties
            .get("fs.s3a.connection.maximum")
            .and_then(|v| v.trim().parse::<usize>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(DEFAULT_S3_MAX_IDLE_PER_HOST);

        let mut builder = HttpClient::builder()
            .tls_backend_rustls()
            .connect_timeout(Duration::from_millis(connect_timeout_ms))
            .timeout(Duration::from_millis(request_timeout_ms))
            .pool_max_idle_per_host(max_idle)
            .pool_idle_timeout(Duration::from_secs(60));

        // Bypass ambient HTTP(S)_PROXY env vars when targeting local Garage/MinIO endpoints.
        if is_loopback_host(&endpoint) {
            builder = builder.no_proxy();
        }

        let http = builder.build().map_err(|e| {
            RemoteStorageError::InvalidConfig(format!("failed to build rustls S3 HTTP client: {e}"))
        })?;

        info!(
            bucket = %config.bucket,
            endpoint = %endpoint,
            region = %region,
            path_style = config.path_style_access,
            max_retries = retry_policy.max_retries,
            "Initialized rustls-backed S3 client"
        );

        Ok(Self {
            inner: Arc::new(S3ClientInner {
                transport: S3Transport::Reqwest(http),
                config,
                endpoint,
                region,
                credentials,
                retry_policy,
                closed: AtomicBool::new(false),
            }),
        })
    }

    /// Returns a copy of this client using a custom [`S3HttpTransport`] instead of the default
    /// `reqwest` rustls HTTP transport, preserving all configuration, endpoint, credentials, and
    /// retry settings.
    pub fn with_http_transport(&self, transport: Arc<dyn S3HttpTransport>) -> Self {
        Self {
            inner: Arc::new(S3ClientInner {
                transport: S3Transport::Custom(transport),
                config: self.inner.config.clone(),
                endpoint: self.inner.endpoint.clone(),
                region: self.inner.region.clone(),
                credentials: self.inner.credentials.clone(),
                retry_policy: self.inner.retry_policy,
                closed: AtomicBool::new(self.is_closed()),
            }),
        }
    }

    /// Extracts S3 config from [`CelebornConf`] and builds an [`S3Client`], returning
    /// `Ok(None)` if S3 storage is not configured.
    pub fn from_celeborn_conf(conf: &CelebornConf) -> RemoteStorageResult<Option<Self>> {
        match CelebornHadoopUtils::extract_s3_config(conf)? {
            Some(cfg) => Ok(Some(Self::from_config(cfg)?)),
            None => Ok(None),
        }
    }

    /// Returns the underlying [`S3ClientConfig`].
    pub fn config(&self) -> &S3ClientConfig {
        &self.inner.config
    }

    /// Returns the configured S3 bucket name.
    pub fn bucket(&self) -> &str {
        &self.inner.config.bucket
    }

    /// Returns the configured S3 base prefix (without leading or trailing slashes).
    pub fn prefix(&self) -> &str {
        self.inner.config.prefix.trim_matches('/')
    }

    /// Returns the resolved S3 endpoint URL.
    pub fn endpoint(&self) -> &Url {
        &self.inner.endpoint
    }

    /// Returns the retry policy configured for this S3 client.
    pub fn retry_policy(&self) -> S3RetryPolicy {
        self.inner.retry_policy
    }

    /// Marks the shared S3 client closed. Subsequent requests return [`RemoteStorageError::Closed`].
    pub fn close(&self) {
        self.inner.closed.store(true, Ordering::SeqCst);
    }

    /// Returns `true` if [`Self::close`] has been called.
    pub fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::SeqCst)
    }

    /// Resolves either a full `s3://` / `s3a://` URI or a relative object key into a normalized
    /// object key within this client's bucket.
    pub fn resolve_key(&self, path_or_key: &str) -> RemoteStorageResult<String> {
        if path_or_key.starts_with("s3://") || path_or_key.starts_with("s3a://") {
            let (bucket, key) = parse_s3_uri(path_or_key)?;
            if bucket != self.inner.config.bucket {
                return Err(RemoteStorageError::InvalidPath(format!(
                    "S3 URI bucket '{bucket}' does not match configured bucket '{}'",
                    self.inner.config.bucket
                )));
            }
            Ok(key)
        } else {
            Ok(path_or_key.trim_start_matches('/').to_string())
        }
    }

    /// Builds the S3 key prefix for a shuffle directory:
    /// `[<base_prefix>/]<working_dir>/<app_id>/<shuffle_id>/`.
    pub fn shuffle_prefix(&self, working_dir: &str, app_id: &str, shuffle_id: i32) -> String {
        let mut parts: Vec<&str> = Vec::new();
        let base = self.prefix();
        if !base.is_empty() {
            parts.push(base);
        }
        let wd = working_dir.trim_matches('/');
        if !wd.is_empty() {
            parts.push(wd);
        }
        let app = app_id.trim_matches('/');
        if !app.is_empty() {
            parts.push(app);
        }
        let mut prefix = parts.join("/");
        if !prefix.is_empty() {
            prefix.push('/');
        }
        prefix.push_str(&shuffle_id.to_string());
        prefix.push('/');
        prefix
    }

    /// Builds a full `s3a://<bucket>/<key>` URI for a key within this client's bucket.
    pub fn to_s3a_uri(&self, key: &str) -> String {
        let trimmed = key.trim_start_matches('/');
        if trimmed.is_empty() {
            format!("s3a://{}", self.inner.config.bucket)
        } else {
            format!("s3a://{}/{trimmed}", self.inner.config.bucket)
        }
    }

    /// Creates a new [`S3MultipartUploadHandler`] sharing this client's connection pool and config.
    pub fn new_multipart_upload_handler(
        &self,
        path_or_key: &str,
    ) -> RemoteStorageResult<S3MultipartUploadHandler> {
        let key = self.resolve_key(path_or_key)?;
        if key.is_empty() {
            return Err(RemoteStorageError::InvalidPath(
                "S3 multipart upload key must not be empty".to_string(),
            ));
        }
        Ok(S3MultipartUploadHandler::new(self.clone(), key))
    }

    /// Builds the target request URL, canonical URI, canonical query string, and `Host` header
    /// honoring `path_style_access`.
    pub fn build_request_target(
        &self,
        key: Option<&str>,
        query: &[(&str, &str)],
    ) -> RemoteStorageResult<(Url, String, String, String)> {
        let mut url = self.inner.endpoint.clone();
        let base_path = url.path().trim_end_matches('/').to_string();
        let clean_key = key
            .map(|k| k.trim_start_matches('/'))
            .filter(|k| !k.is_empty());

        let canonical_uri = if self.inner.config.path_style_access {
            let bucket_enc = aws_uri_encode(&self.inner.config.bucket, true);
            match clean_key {
                Some(k) => {
                    let key_enc = aws_uri_encode(k, false);
                    format!("{base_path}/{bucket_enc}/{key_enc}")
                }
                None => format!("{base_path}/{bucket_enc}"),
            }
        } else {
            let endpoint_host = url.host_str().ok_or_else(|| {
                RemoteStorageError::InvalidConfig("S3 endpoint URL has no host".to_string())
            })?;
            let vhost = format!("{}.{endpoint_host}", self.inner.config.bucket);
            url.set_host(Some(&vhost)).map_err(|e| {
                RemoteStorageError::InvalidConfig(format!(
                    "failed to build virtual-hosted S3 host '{vhost}': {e}"
                ))
            })?;
            match clean_key {
                Some(k) => {
                    let key_enc = aws_uri_encode(k, false);
                    format!("{base_path}/{key_enc}")
                }
                None => {
                    if base_path.is_empty() {
                        "/".to_string()
                    } else {
                        base_path
                    }
                }
            }
        };

        url.set_path(&canonical_uri);
        let canonical_query = canonical_query_string(query);
        if canonical_query.is_empty() {
            url.set_query(None);
        } else {
            url.set_query(Some(&canonical_query));
        }
        let host_header = host_header_for_url(&url)?;
        Ok((url, canonical_uri, canonical_query, host_header))
    }

    fn ensure_open(&self) -> RemoteStorageResult<()> {
        if self.is_closed() {
            return Err(RemoteStorageError::Closed(format!(
                "S3 client for bucket '{}' is closed",
                self.inner.config.bucket
            )));
        }
        Ok(())
    }

    async fn send_once(
        &self,
        method: Method,
        key: Option<&str>,
        query: &[(&str, &str)],
        body: Bytes,
        extra_headers: &[(&str, &str)],
    ) -> RemoteStorageResult<(HttpStatusCode, HeaderMap, Bytes)> {
        self.ensure_open()?;

        let (url, canonical_uri, canonical_query, host_header) =
            self.build_request_target(key, query)?;
        let payload_sha256 = sha256_hex(&body);
        let now = Timestamp::now();
        let amz_date = now.strftime("%Y%m%dT%H%M%SZ").to_string();
        let date_stamp = now.strftime("%Y%m%d").to_string();

        let mut req_headers = HeaderMap::new();
        req_headers.insert(
            HeaderName::from_static("x-amz-content-sha256"),
            HeaderValue::from_str(&payload_sha256).map_err(|e| {
                RemoteStorageError::InvalidState(format!("invalid sha256 header: {e}"))
            })?,
        );
        req_headers.insert(
            HeaderName::from_static("x-amz-date"),
            HeaderValue::from_str(&amz_date).map_err(|e| {
                RemoteStorageError::InvalidState(format!("invalid date header: {e}"))
            })?,
        );
        for (name, value) in extra_headers {
            let header_name = HeaderName::from_bytes(name.as_bytes()).map_err(|e| {
                RemoteStorageError::InvalidState(format!("invalid header name '{name}': {e}"))
            })?;
            let header_val = HeaderValue::from_str(value).map_err(|e| {
                RemoteStorageError::InvalidState(format!("invalid header value '{value}': {e}"))
            })?;
            req_headers.insert(header_name, header_val);
        }

        if let Some(creds) = &self.inner.credentials {
            if let Some(token) = &creds.session_token {
                req_headers.insert(
                    HeaderName::from_static("x-amz-security-token"),
                    HeaderValue::from_str(token).map_err(|e| {
                        RemoteStorageError::InvalidConfig(format!(
                            "invalid S3 session token header: {e}"
                        ))
                    })?,
                );
            }
            let auth = sign_sigv4_request(
                method.as_str(),
                &canonical_uri,
                &canonical_query,
                &host_header,
                &payload_sha256,
                &self.inner.region,
                creds,
                &amz_date,
                &date_stamp,
                &[],
            );
            req_headers.insert(
                AUTHORIZATION,
                HeaderValue::from_str(&auth).map_err(|e| {
                    RemoteStorageError::InvalidState(format!("invalid authorization header: {e}"))
                })?,
            );
        }

        match &self.inner.transport {
            S3Transport::Reqwest(http) => {
                let mut req = http.request(method, url).headers(req_headers);
                if !body.is_empty() {
                    req = req.body(body);
                }

                let resp = req
                    .send()
                    .await
                    .map_err(|e| RemoteStorageError::Transport(e.to_string()))?;
                let status = resp.status();
                let headers = resp.headers().clone();
                let resp_bytes = resp
                    .bytes()
                    .await
                    .map_err(|e| RemoteStorageError::Transport(e.to_string()))?;

                Ok((status, headers, resp_bytes))
            }
            S3Transport::Custom(transport) => {
                let target = match url.query() {
                    Some(q) => format!("{}?{q}", url.path()),
                    None => url.path().to_string(),
                };
                let mut headers_map = BTreeMap::new();
                headers_map.insert("host".to_string(), host_header);
                for (name, value) in &req_headers {
                    if let Ok(v) = value.to_str() {
                        headers_map.insert(name.as_str().to_ascii_lowercase(), v.to_string());
                    }
                }
                let is_head = method == Method::HEAD;
                let resp = transport
                    .send(S3HttpRequest {
                        method: method.as_str().to_string(),
                        url: url.to_string(),
                        target,
                        headers: headers_map,
                        body,
                    })
                    .await?;
                let status = HttpStatusCode::from_u16(resp.status).map_err(|e| {
                    RemoteStorageError::Transport(format!(
                        "invalid HTTP status code {} from S3 transport: {e}",
                        resp.status
                    ))
                })?;
                let mut resp_headers = HeaderMap::new();
                for (name, value) in resp.headers {
                    let hname = HeaderName::from_bytes(name.to_ascii_lowercase().as_bytes())
                        .map_err(|e| {
                            RemoteStorageError::Transport(format!(
                                "invalid response header name '{name}': {e}"
                            ))
                        })?;
                    let hval = HeaderValue::from_str(&value).map_err(|e| {
                        RemoteStorageError::Transport(format!(
                            "invalid response header value '{value}': {e}"
                        ))
                    })?;
                    resp_headers.insert(hname, hval);
                }
                let resp_bytes = if is_head { Bytes::new() } else { resp.body };
                Ok((status, resp_headers, resp_bytes))
            }
        }
    }

    async fn send_with_retry<F, T>(&self, op_name: &str, mut f: F) -> RemoteStorageResult<T>
    where
        F: FnMut() -> BoxFuture<'static, RemoteStorageResult<T>>,
    {
        let policy = self.inner.retry_policy;
        let max_attempts = policy.max_retries.max(1);
        for attempt in 1..=max_attempts {
            match f().await {
                Ok(val) => return Ok(val),
                Err(err) => {
                    if attempt >= max_attempts || !err.is_retryable() {
                        return Err(err);
                    }
                    let backoff_ms = policy.backoff_ms(attempt);
                    warn!(
                        bucket = %self.inner.config.bucket,
                        op = op_name,
                        attempt,
                        max_attempts,
                        backoff_ms,
                        error = %err,
                        "S3 operation failed with retryable error; backing off before retry"
                    );
                    if backoff_ms > 0 {
                        tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                    }
                }
            }
        }
        unreachable!("retry loop always returns on attempt == max_attempts")
    }

    fn map_http_error(
        status: HttpStatusCode,
        body: &Bytes,
        resource_hint: &str,
    ) -> RemoteStorageError {
        let text = String::from_utf8_lossy(body);
        let (code, message) = parse_s3_xml_error(&text).unwrap_or_else(|| {
            let trimmed = text.trim();
            if trimmed.is_empty() {
                (
                    None,
                    format!(
                        "{} (resource: {resource_hint})",
                        status.canonical_reason().unwrap_or("HTTP error")
                    ),
                )
            } else {
                (None, trimmed.to_string())
            }
        });

        if status == HttpStatusCode::NOT_FOUND
            || matches!(code.as_deref(), Some("NoSuchKey" | "NoSuchUpload"))
        {
            return RemoteStorageError::NotFound(format!("{resource_hint}: {message}"));
        }

        RemoteStorageError::Http {
            status: status.as_u16(),
            code,
            message,
        }
    }

    // -- Multipart Upload Primitives ---------------------------------------

    /// Initiates a multipart upload (`POST /{key}?uploads=`) and returns the `UploadId`.
    pub async fn initiate_multipart_upload(
        &self,
        path_or_key: &str,
    ) -> RemoteStorageResult<String> {
        let key = self.resolve_key(path_or_key)?;
        if key.is_empty() {
            return Err(RemoteStorageError::InvalidPath(
                "multipart upload key must not be empty".to_string(),
            ));
        }

        let this = self.clone();
        let key_owned = key.clone();
        self.send_with_retry("initiate_multipart_upload", move || {
            let this = this.clone();
            let key = key_owned.clone();
            Box::pin(async move {
                let (status, _headers, body) = this
                    .send_once(
                        Method::POST,
                        Some(&key),
                        &[("uploads", "")],
                        Bytes::new(),
                        &[],
                    )
                    .await?;
                if !status.is_success() {
                    return Err(Self::map_http_error(status, &body, &key));
                }
                let xml = std::str::from_utf8(&body).map_err(|e| {
                    RemoteStorageError::XmlParse(format!(
                        "non-UTF8 InitiateMultipartUpload response: {e}"
                    ))
                })?;
                let doc = roxmltree::Document::parse(xml)
                    .map_err(|e| RemoteStorageError::XmlParse(e.to_string()))?;
                let root = doc.root_element();
                if root.tag_name().name() == "Error" {
                    let (code, message) = parse_s3_xml_error(xml)
                        .unwrap_or((None, "S3 InitiateMultipartUpload error".to_string()));
                    return Err(RemoteStorageError::Http {
                        status: status.as_u16(),
                        code,
                        message,
                    });
                }
                xml_child_text(root, "UploadId")
                    .filter(|id| !id.is_empty())
                    .ok_or_else(|| {
                        RemoteStorageError::XmlParse(
                            "InitiateMultipartUploadResult missing <UploadId>".to_string(),
                        )
                    })
            })
        })
        .await
    }

    /// Uploads a single part (`PUT /{key}?partNumber={n}&uploadId={id}`) and returns its `ETag`.
    pub async fn upload_part(
        &self,
        path_or_key: &str,
        upload_id: &str,
        part_number: i32,
        data: Bytes,
    ) -> RemoteStorageResult<String> {
        let key = self.resolve_key(path_or_key)?;
        if !(1..=S3_MAX_PART_NUMBER).contains(&part_number) {
            return Err(RemoteStorageError::InvalidState(format!(
                "invalid S3 part number {part_number}: must be in 1..={S3_MAX_PART_NUMBER}"
            )));
        }
        if upload_id.is_empty() {
            return Err(RemoteStorageError::InvalidState(
                "S3 upload_id must not be empty".to_string(),
            ));
        }

        let this = self.clone();
        let upload_id_owned = upload_id.to_string();
        let part_num_str = part_number.to_string();
        self.send_with_retry("upload_part", move || {
            let this = this.clone();
            let key = key.clone();
            let upload_id = upload_id_owned.clone();
            let part_num_str = part_num_str.clone();
            let data = data.clone();
            Box::pin(async move {
                let (status, headers, body) = this
                    .send_once(
                        Method::PUT,
                        Some(&key),
                        &[("partNumber", &part_num_str), ("uploadId", &upload_id)],
                        data,
                        &[],
                    )
                    .await?;
                if !status.is_success() {
                    return Err(Self::map_http_error(status, &body, &key));
                }
                let etag = headers
                    .get("etag")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default()
                    .to_string();
                Ok(etag)
            })
        })
        .await
    }

    /// Lists all uploaded parts for an in-progress multipart upload (handling pagination).
    pub async fn list_parts(
        &self,
        path_or_key: &str,
        upload_id: &str,
    ) -> RemoteStorageResult<Vec<CompletedPart>> {
        let key = self.resolve_key(path_or_key)?;
        if upload_id.is_empty() {
            return Err(RemoteStorageError::InvalidState(
                "S3 upload_id must not be empty".to_string(),
            ));
        }

        let mut parts = Vec::new();
        let mut marker: Option<String> = None;

        loop {
            let this = self.clone();
            let key_owned = key.clone();
            let upload_id_owned = upload_id.to_string();
            let marker_owned = marker.clone();

            let (page_parts, next_marker, truncated) = self
                .send_with_retry("list_parts", move || {
                    let this = this.clone();
                    let key = key_owned.clone();
                    let upload_id = upload_id_owned.clone();
                    let marker = marker_owned.clone();
                    Box::pin(async move {
                        let mut query: Vec<(&str, &str)> = vec![("uploadId", upload_id.as_str())];
                        if let Some(m) = marker.as_deref() {
                            query.push(("part-number-marker", m));
                        }
                        let (status, _headers, body) = this
                            .send_once(Method::GET, Some(&key), &query, Bytes::new(), &[])
                            .await?;
                        if !status.is_success() {
                            return Err(Self::map_http_error(status, &body, &key));
                        }
                        let xml = std::str::from_utf8(&body).map_err(|e| {
                            RemoteStorageError::XmlParse(format!(
                                "non-UTF8 ListParts response: {e}"
                            ))
                        })?;
                        let doc = roxmltree::Document::parse(xml)
                            .map_err(|e| RemoteStorageError::XmlParse(e.to_string()))?;
                        let root = doc.root_element();

                        let mut page = Vec::new();
                        for child in root
                            .children()
                            .filter(|n| n.is_element() && n.tag_name().name() == "Part")
                        {
                            let part_number = xml_child_text(child, "PartNumber")
                                .ok_or_else(|| {
                                    RemoteStorageError::XmlParse(
                                        "ListParts <Part> missing <PartNumber>".to_string(),
                                    )
                                })?
                                .parse::<i32>()
                                .map_err(|e| {
                                    RemoteStorageError::XmlParse(format!(
                                        "invalid <PartNumber> in ListParts: {e}"
                                    ))
                                })?;
                            let etag = xml_child_text(child, "ETag").unwrap_or_default();
                            page.push(CompletedPart { part_number, etag });
                        }

                        let is_truncated = xml_child_text(root, "IsTruncated")
                            .map(|v| v.eq_ignore_ascii_case("true"))
                            .unwrap_or(false);
                        let next_marker = xml_child_text(root, "NextPartNumberMarker")
                            .filter(|m| !m.is_empty() && m != "0");
                        Ok((page, next_marker, is_truncated))
                    })
                })
                .await?;

            parts.extend(page_parts);
            if !truncated {
                break;
            }
            match next_marker {
                Some(m) => marker = Some(m),
                None => break,
            }
        }

        parts.sort_by_key(|p| p.part_number);
        Ok(parts)
    }

    /// Completes a multipart upload with exponential-backoff retries on retryable errors
    /// (including HTTP 200 responses containing an embedded S3 `<Error>` XML body).
    pub async fn complete_multipart_upload(
        &self,
        path_or_key: &str,
        upload_id: &str,
        parts: &[CompletedPart],
    ) -> RemoteStorageResult<CompleteMultipartUploadResult> {
        let key = self.resolve_key(path_or_key)?;
        if upload_id.is_empty() {
            return Err(RemoteStorageError::InvalidState(
                "S3 upload_id must not be empty".to_string(),
            ));
        }
        if parts.is_empty() {
            return Err(RemoteStorageError::InvalidState(
                "cannot complete multipart upload with zero parts".to_string(),
            ));
        }

        let mut sorted = parts.to_vec();
        sorted.sort_by_key(|p| p.part_number);

        let mut xml_body = String::from(
            "<CompleteMultipartUpload xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">",
        );
        for part in &sorted {
            xml_body.push_str("<Part><PartNumber>");
            xml_body.push_str(&part.part_number.to_string());
            xml_body.push_str("</PartNumber><ETag>");
            xml_body.push_str(&escape_xml_text(&part.etag));
            xml_body.push_str("</ETag></Part>");
        }
        xml_body.push_str("</CompleteMultipartUpload>");
        let body_bytes = Bytes::from(xml_body);

        let this = self.clone();
        let key_owned = key.clone();
        let upload_id_owned = upload_id.to_string();
        self.send_with_retry("complete_multipart_upload", move || {
            let this = this.clone();
            let key = key_owned.clone();
            let upload_id = upload_id_owned.clone();
            let body_bytes = body_bytes.clone();
            Box::pin(async move {
                let (status, _headers, body) = this
                    .send_once(
                        Method::POST,
                        Some(&key),
                        &[("uploadId", &upload_id)],
                        body_bytes,
                        &[(CONTENT_TYPE.as_str(), "application/xml")],
                    )
                    .await?;
                if !status.is_success() {
                    return Err(Self::map_http_error(status, &body, &key));
                }
                let xml = std::str::from_utf8(&body).map_err(|e| {
                    RemoteStorageError::XmlParse(format!(
                        "non-UTF8 CompleteMultipartUpload response: {e}"
                    ))
                })?;
                // S3 can return HTTP 200 with an embedded <Error> body when assembly fails.
                if let Some((code, message)) = parse_s3_xml_error(xml) {
                    return Err(RemoteStorageError::Http {
                        status: HttpStatusCode::INTERNAL_SERVER_ERROR.as_u16(),
                        code,
                        message,
                    });
                }
                let doc = roxmltree::Document::parse(xml)
                    .map_err(|e| RemoteStorageError::XmlParse(e.to_string()))?;
                let root = doc.root_element();
                Ok(CompleteMultipartUploadResult {
                    location: xml_child_text(root, "Location"),
                    bucket: xml_child_text(root, "Bucket"),
                    key: xml_child_text(root, "Key"),
                    etag: xml_child_text(root, "ETag"),
                })
            })
        })
        .await
    }

    /// Aborts a multipart upload (`DELETE /{key}?uploadId={id}`). Treats 404/`NoSuchUpload` as success.
    pub async fn abort_multipart_upload(
        &self,
        path_or_key: &str,
        upload_id: &str,
    ) -> RemoteStorageResult<()> {
        let key = self.resolve_key(path_or_key)?;
        if upload_id.is_empty() {
            return Ok(());
        }

        let this = self.clone();
        let upload_id_owned = upload_id.to_string();
        self.send_with_retry("abort_multipart_upload", move || {
            let this = this.clone();
            let key = key.clone();
            let upload_id = upload_id_owned.clone();
            Box::pin(async move {
                let (status, _headers, body) = this
                    .send_once(
                        Method::DELETE,
                        Some(&key),
                        &[("uploadId", &upload_id)],
                        Bytes::new(),
                        &[],
                    )
                    .await?;
                if status.is_success() || status == HttpStatusCode::NOT_FOUND {
                    return Ok(());
                }
                let err = Self::map_http_error(status, &body, &key);
                if err.is_not_found() {
                    Ok(())
                } else {
                    Err(err)
                }
            })
        })
        .await
    }

    /// Lists in-progress multipart uploads matching an optional key prefix.
    pub async fn list_multipart_uploads(
        &self,
        prefix: Option<&str>,
    ) -> RemoteStorageResult<Vec<MultipartUploadInfo>> {
        let resolved_prefix = match prefix {
            Some(p) if !p.is_empty() => Some(self.resolve_key(p)?),
            _ => None,
        };

        let mut uploads = Vec::new();
        let mut key_marker: Option<String> = None;
        let mut upload_id_marker: Option<String> = None;

        loop {
            let this = self.clone();
            let prefix_owned = resolved_prefix.clone();
            let km_owned = key_marker.clone();
            let um_owned = upload_id_marker.clone();

            let (page, next_km, next_um, truncated) = self
                .send_with_retry("list_multipart_uploads", move || {
                    let this = this.clone();
                    let prefix = prefix_owned.clone();
                    let km = km_owned.clone();
                    let um = um_owned.clone();
                    Box::pin(async move {
                        let mut query: Vec<(&str, &str)> = vec![("uploads", "")];
                        if let Some(p) = prefix.as_deref() {
                            query.push(("prefix", p));
                        }
                        if let Some(k) = km.as_deref() {
                            query.push(("key-marker", k));
                        }
                        if let Some(u) = um.as_deref() {
                            query.push(("upload-id-marker", u));
                        }
                        let (status, _headers, body) = this
                            .send_once(Method::GET, None, &query, Bytes::new(), &[])
                            .await?;
                        if !status.is_success() {
                            return Err(Self::map_http_error(status, &body, this.bucket()));
                        }
                        let xml = std::str::from_utf8(&body).map_err(|e| {
                            RemoteStorageError::XmlParse(format!(
                                "non-UTF8 ListMultipartUploads response: {e}"
                            ))
                        })?;
                        let doc = roxmltree::Document::parse(xml)
                            .map_err(|e| RemoteStorageError::XmlParse(e.to_string()))?;
                        let root = doc.root_element();

                        let mut page = Vec::new();
                        for child in root
                            .children()
                            .filter(|n| n.is_element() && n.tag_name().name() == "Upload")
                        {
                            if let (Some(k), Some(id)) = (
                                xml_child_text(child, "Key"),
                                xml_child_text(child, "UploadId"),
                            ) {
                                page.push(MultipartUploadInfo {
                                    key: k,
                                    upload_id: id,
                                });
                            }
                        }
                        let is_truncated = xml_child_text(root, "IsTruncated")
                            .map(|v| v.eq_ignore_ascii_case("true"))
                            .unwrap_or(false);
                        let next_km =
                            xml_child_text(root, "NextKeyMarker").filter(|s| !s.is_empty());
                        let next_um =
                            xml_child_text(root, "NextUploadIdMarker").filter(|s| !s.is_empty());
                        Ok((page, next_km, next_um, is_truncated))
                    })
                })
                .await?;

            uploads.extend(page);
            if !truncated || (next_km.is_none() && next_um.is_none()) {
                break;
            }
            key_marker = next_km;
            upload_id_marker = next_um;
        }

        Ok(uploads)
    }

    // -- Single-Object Read / Write / Metadata / Expiry Cleanup ------------

    /// Uploads a single object (`PUT /{key}`), returning its `ETag`.
    /// Used for auxiliary `.success` marker files, `.index` files, and small objects.
    pub async fn put_object(&self, path_or_key: &str, data: Bytes) -> RemoteStorageResult<String> {
        let key = self.resolve_key(path_or_key)?;
        if key.is_empty() {
            return Err(RemoteStorageError::InvalidPath(
                "S3 object key must not be empty".to_string(),
            ));
        }

        let this = self.clone();
        self.send_with_retry("put_object", move || {
            let this = this.clone();
            let key = key.clone();
            let data = data.clone();
            Box::pin(async move {
                let (status, headers, body) = this
                    .send_once(Method::PUT, Some(&key), &[], data, &[])
                    .await?;
                if !status.is_success() {
                    return Err(Self::map_http_error(status, &body, &key));
                }
                Ok(headers
                    .get("etag")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default()
                    .to_string())
            })
        })
        .await
    }

    /// Reads the entire object at `path_or_key` (`GET /{key}`).
    pub async fn get_object(&self, path_or_key: &str) -> RemoteStorageResult<Bytes> {
        let key = self.resolve_key(path_or_key)?;
        let this = self.clone();
        self.send_with_retry("get_object", move || {
            let this = this.clone();
            let key = key.clone();
            Box::pin(async move {
                let (status, _headers, body) = this
                    .send_once(Method::GET, Some(&key), &[], Bytes::new(), &[])
                    .await?;
                if !status.is_success() {
                    return Err(Self::map_http_error(status, &body, &key));
                }
                Ok(body)
            })
        })
        .await
    }

    /// Performs a ranged `GET` (`Range: bytes={offset}-{offset+len-1}`) for `path_or_key`.
    ///
    /// Returns an empty [`Bytes`] if `len == 0` or if `offset` is at/past EOF (HTTP 416).
    /// Returns [`RemoteStorageError::NotFound`] if the object does not exist.
    pub async fn get_object_range(
        &self,
        path_or_key: &str,
        offset: u64,
        len: u64,
    ) -> RemoteStorageResult<Bytes> {
        if len == 0 {
            return Ok(Bytes::new());
        }
        let key = self.resolve_key(path_or_key)?;
        let end = offset.saturating_add(len - 1);
        let range_value = format!("bytes={offset}-{end}");

        let this = self.clone();
        self.send_with_retry("get_object_range", move || {
            let this = this.clone();
            let key = key.clone();
            let range_value = range_value.clone();
            Box::pin(async move {
                let (status, _headers, body) = this
                    .send_once(
                        Method::GET,
                        Some(&key),
                        &[],
                        Bytes::new(),
                        &[(RANGE.as_str(), range_value.as_str())],
                    )
                    .await?;
                if status == HttpStatusCode::PARTIAL_CONTENT {
                    let max_len = usize::try_from(len).unwrap_or(usize::MAX);
                    return Ok(if body.len() > max_len {
                        body.slice(..max_len)
                    } else {
                        body
                    });
                }
                if status == HttpStatusCode::OK {
                    let start = usize::try_from(offset).unwrap_or(usize::MAX);
                    if start >= body.len() {
                        return Ok(Bytes::new());
                    }
                    let take = usize::try_from(len)
                        .unwrap_or(usize::MAX)
                        .min(body.len() - start);
                    return Ok(body.slice(start..start + take));
                }
                if status == HttpStatusCode::RANGE_NOT_SATISFIABLE {
                    return Ok(Bytes::new());
                }
                Err(Self::map_http_error(status, &body, &key))
            })
        })
        .await
    }

    /// Fetches object metadata (`HEAD /{key}`).
    pub async fn head_object(&self, path_or_key: &str) -> RemoteStorageResult<S3ObjectMeta> {
        let key = self.resolve_key(path_or_key)?;
        let this = self.clone();
        self.send_with_retry("head_object", move || {
            let this = this.clone();
            let key = key.clone();
            Box::pin(async move {
                let (status, headers, body) = this
                    .send_once(Method::HEAD, Some(&key), &[], Bytes::new(), &[])
                    .await?;
                if !status.is_success() {
                    return Err(Self::map_http_error(status, &body, &key));
                }
                let size = headers
                    .get("content-length")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.trim().parse::<u64>().ok())
                    .unwrap_or(0);
                let etag = headers
                    .get("etag")
                    .and_then(|v| v.to_str().ok())
                    .map(ToString::to_string);
                let last_modified = headers
                    .get("last-modified")
                    .and_then(|v| v.to_str().ok())
                    .map(ToString::to_string);
                Ok(S3ObjectMeta {
                    key,
                    size,
                    etag,
                    last_modified,
                })
            })
        })
        .await
    }

    /// Returns `true` if the object at `path_or_key` exists.
    pub async fn exists(&self, path_or_key: &str) -> RemoteStorageResult<bool> {
        match self.head_object(path_or_key).await {
            Ok(_) => Ok(true),
            Err(err) if err.is_not_found() => Ok(false),
            Err(err) => Err(err),
        }
    }

    /// Lists direct child objects under `prefix` using `ListObjectsV2` with `delimiter=/`,
    /// ignoring nested subdirectory keys and directory-marker objects, matching Hadoop
    /// `S3AFileSystem.listFiles(dir, false)`.
    pub async fn list_objects_non_recursive(
        &self,
        prefix: &str,
    ) -> RemoteStorageResult<Vec<S3ObjectMeta>> {
        let resolved_prefix = self.resolve_key(prefix)?;
        let prefix_with_slash = if resolved_prefix.is_empty() || resolved_prefix.ends_with('/') {
            resolved_prefix
        } else {
            format!("{resolved_prefix}/")
        };
        let mut objects = Vec::new();
        let mut continuation_token: Option<String> = None;

        loop {
            let this = self.clone();
            let prefix_owned = prefix_with_slash.clone();
            let token_owned = continuation_token.clone();

            let (page, next_token, truncated) = self
                .send_with_retry("list_objects_non_recursive", move || {
                    let this = this.clone();
                    let prefix = prefix_owned.clone();
                    let token = token_owned.clone();
                    Box::pin(async move {
                        let mut query: Vec<(&str, &str)> =
                            vec![("delimiter", "/"), ("list-type", "2")];
                        if !prefix.is_empty() {
                            query.push(("prefix", prefix.as_str()));
                        }
                        if let Some(t) = token.as_deref() {
                            query.push(("continuation-token", t));
                        }
                        let (status, _headers, body) = this
                            .send_once(Method::GET, None, &query, Bytes::new(), &[])
                            .await?;
                        if !status.is_success() {
                            return Err(Self::map_http_error(status, &body, this.bucket()));
                        }
                        let xml = std::str::from_utf8(&body).map_err(|e| {
                            RemoteStorageError::XmlParse(format!(
                                "non-UTF8 ListObjectsV2 response: {e}"
                            ))
                        })?;
                        let doc = roxmltree::Document::parse(xml)
                            .map_err(|e| RemoteStorageError::XmlParse(e.to_string()))?;
                        let root = doc.root_element();

                        let mut page = Vec::new();
                        for child in root
                            .children()
                            .filter(|n| n.is_element() && n.tag_name().name() == "Contents")
                        {
                            let Some(key) = xml_child_text(child, "Key") else {
                                continue;
                            };
                            if !is_direct_s3_child_key(&prefix, &key) {
                                continue;
                            }
                            let size = xml_child_text(child, "Size")
                                .and_then(|s| s.parse::<u64>().ok())
                                .unwrap_or(0);
                            let etag = xml_child_text(child, "ETag");
                            let last_modified = xml_child_text(child, "LastModified");
                            page.push(S3ObjectMeta {
                                key,
                                size,
                                etag,
                                last_modified,
                            });
                        }
                        let is_truncated = xml_child_text(root, "IsTruncated")
                            .map(|v| v.eq_ignore_ascii_case("true"))
                            .unwrap_or(false);
                        let next =
                            xml_child_text(root, "NextContinuationToken").filter(|s| !s.is_empty());
                        Ok((page, next, is_truncated))
                    })
                })
                .await?;

            objects.extend(page);
            if !truncated || next_token.is_none() {
                break;
            }
            continuation_token = next_token;
        }

        Ok(objects)
    }

    /// Returns `true` if the worker S3/OSS working directory contains no direct regular objects
    /// (ignoring nested app subdirectories and directory-marker objects), matching Hadoop's
    /// `!fs.exists(dfsWorkPath) || !fs.listFiles(dfsWorkPath, false).hasNext` in
    /// `StorageManager.checkIfWorkingDirCleaned`.
    pub async fn is_working_dir_cleaned(&self, working_dir: &str) -> RemoteStorageResult<bool> {
        match self.list_objects_non_recursive(working_dir).await {
            Ok(direct_files) => Ok(direct_files.is_empty()),
            Err(err) if err.is_not_found() => Ok(true),
            Err(err) => Err(err),
        }
    }

    /// Lists all objects matching `prefix` using `ListObjectsV2` (handling pagination).
    pub async fn list_objects(&self, prefix: &str) -> RemoteStorageResult<Vec<S3ObjectMeta>> {
        let resolved_prefix = self.resolve_key(prefix)?;
        let mut objects = Vec::new();
        let mut continuation_token: Option<String> = None;

        loop {
            let this = self.clone();
            let prefix_owned = resolved_prefix.clone();
            let token_owned = continuation_token.clone();

            let (page, next_token, truncated) = self
                .send_with_retry("list_objects", move || {
                    let this = this.clone();
                    let prefix = prefix_owned.clone();
                    let token = token_owned.clone();
                    Box::pin(async move {
                        let mut query: Vec<(&str, &str)> = vec![("list-type", "2")];
                        if !prefix.is_empty() {
                            query.push(("prefix", prefix.as_str()));
                        }
                        if let Some(t) = token.as_deref() {
                            query.push(("continuation-token", t));
                        }
                        let (status, _headers, body) = this
                            .send_once(Method::GET, None, &query, Bytes::new(), &[])
                            .await?;
                        if !status.is_success() {
                            return Err(Self::map_http_error(status, &body, this.bucket()));
                        }
                        let xml = std::str::from_utf8(&body).map_err(|e| {
                            RemoteStorageError::XmlParse(format!(
                                "non-UTF8 ListObjectsV2 response: {e}"
                            ))
                        })?;
                        let doc = roxmltree::Document::parse(xml)
                            .map_err(|e| RemoteStorageError::XmlParse(e.to_string()))?;
                        let root = doc.root_element();

                        let mut page = Vec::new();
                        for child in root
                            .children()
                            .filter(|n| n.is_element() && n.tag_name().name() == "Contents")
                        {
                            let Some(key) = xml_child_text(child, "Key") else {
                                continue;
                            };
                            let size = xml_child_text(child, "Size")
                                .and_then(|s| s.parse::<u64>().ok())
                                .unwrap_or(0);
                            let etag = xml_child_text(child, "ETag");
                            let last_modified = xml_child_text(child, "LastModified");
                            page.push(S3ObjectMeta {
                                key,
                                size,
                                etag,
                                last_modified,
                            });
                        }

                        let is_truncated = xml_child_text(root, "IsTruncated")
                            .map(|v| v.eq_ignore_ascii_case("true"))
                            .unwrap_or(false);
                        let next_token =
                            xml_child_text(root, "NextContinuationToken").filter(|s| !s.is_empty());
                        Ok((page, next_token, is_truncated))
                    })
                })
                .await?;

            objects.extend(page);
            if !truncated {
                break;
            }
            match next_token {
                Some(t) => continuation_token = Some(t),
                None => break,
            }
        }

        Ok(objects)
    }

    /// Deletes a single object (`DELETE /{key}`). Treats 404/`NoSuchKey` as success.
    pub async fn delete_object(&self, path_or_key: &str) -> RemoteStorageResult<()> {
        let key = self.resolve_key(path_or_key)?;
        if key.is_empty() {
            return Err(RemoteStorageError::InvalidPath(
                "cannot delete empty S3 object key".to_string(),
            ));
        }

        let this = self.clone();
        self.send_with_retry("delete_object", move || {
            let this = this.clone();
            let key = key.clone();
            Box::pin(async move {
                let (status, _headers, body) = this
                    .send_once(Method::DELETE, Some(&key), &[], Bytes::new(), &[])
                    .await?;
                if status.is_success() || status == HttpStatusCode::NOT_FOUND {
                    return Ok(());
                }
                let err = Self::map_http_error(status, &body, &key);
                if err.is_not_found() {
                    Ok(())
                } else {
                    Err(err)
                }
            })
        })
        .await
    }

    /// Deletes all objects matching `prefix` using bounded-concurrency `DELETE` requests,
    /// returning the number of deleted objects.
    pub async fn delete_prefix(&self, prefix: &str) -> RemoteStorageResult<usize> {
        let objects = self.list_objects(prefix).await?;
        let count = objects.len();
        if count == 0 {
            return Ok(0);
        }

        let results: Vec<RemoteStorageResult<()>> = stream::iter(objects.into_iter().map(|obj| {
            let client = self.clone();
            async move { client.delete_object(&obj.key).await }
        }))
        .buffer_unordered(DEFAULT_S3_DELETE_CONCURRENCY)
        .collect()
        .await;

        for res in results {
            res?;
        }
        Ok(count)
    }

    /// Cleans up an expired shuffle or directory prefix by deleting all objects under `prefix`
    /// and aborting any orphaned in-progress multipart uploads under `prefix`.
    pub async fn cleanup_prefix(&self, prefix: &str) -> RemoteStorageResult<S3CleanupStats> {
        let deleted_objects = self.delete_prefix(prefix).await?;
        let mut aborted_uploads = 0usize;

        match self.list_multipart_uploads(Some(prefix)).await {
            Ok(uploads) if !uploads.is_empty() => {
                let results: Vec<RemoteStorageResult<()>> =
                    stream::iter(uploads.into_iter().map(|u| {
                        let client = self.clone();
                        async move { client.abort_multipart_upload(&u.key, &u.upload_id).await }
                    }))
                    .buffer_unordered(DEFAULT_S3_DELETE_CONCURRENCY)
                    .collect()
                    .await;
                for res in results {
                    res?;
                    aborted_uploads += 1;
                }
            }
            Ok(_) => {}
            Err(err) => {
                warn!(
                    bucket = %self.bucket(),
                    prefix,
                    error = %err,
                    "ListMultipartUploads failed during prefix cleanup; objects were still deleted"
                );
            }
        }

        Ok(S3CleanupStats {
            deleted_objects,
            aborted_uploads,
        })
    }

    /// Cleans up all S3 objects and orphaned multipart uploads belonging to an expired shuffle.
    pub async fn cleanup_shuffle(
        &self,
        working_dir: &str,
        app_id: &str,
        shuffle_id: i32,
    ) -> RemoteStorageResult<S3CleanupStats> {
        let prefix = self.shuffle_prefix(working_dir, app_id, shuffle_id);
        self.cleanup_prefix(&prefix).await
    }
}

// ---------------------------------------------------------------------------
// S3MultipartUploadHandler
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
enum UploadLifecycle {
    Init,
    Active(String),
    Completed,
    Aborted,
}

/// S3 multipart upload handler mirroring `org.apache.celeborn.S3MultipartUploadHandler`.
///
/// Behavior matches Celeborn 0.7.0:
/// - `start_upload()` calls `InitiateMultipartUpload` and stores `upload_id`.
/// - `put_part()` skips empty buffers (`len == 0`) and uploads non-empty parts with retries.
/// - `complete()` enumerates uploaded parts via `ListParts` (paginated), aborts if zero parts
///   were uploaded, otherwise calls `CompleteMultipartUpload` with exponential-backoff retries.
/// - `abort()` aborts the active multipart upload idempotently (safe on destroy or exception).
/// - `close()` releases local handler state without shutting down the shared [`S3Client`].
pub struct S3MultipartUploadHandler {
    shared_state: S3Client,
    key: String,
    state: RwLock<UploadLifecycle>,
    uploaded_parts: RwLock<BTreeMap<i32, String>>,
    closed: AtomicBool,
}

impl fmt::Debug for S3MultipartUploadHandler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3MultipartUploadHandler")
            .field("bucket", &self.shared_state.bucket())
            .field("key", &self.key)
            .field("state", &*self.state.read())
            .field("closed", &self.closed.load(Ordering::Relaxed))
            .finish()
    }
}

impl S3MultipartUploadHandler {
    /// Creates a new multipart upload handler for `key` using shared [`S3Client`] state.
    pub fn new(shared_state: S3Client, key: impl Into<String>) -> Self {
        Self {
            shared_state,
            key: key.into().trim_start_matches('/').to_string(),
            state: RwLock::new(UploadLifecycle::Init),
            uploaded_parts: RwLock::new(BTreeMap::new()),
            closed: AtomicBool::new(false),
        }
    }

    /// Returns the S3 bucket name.
    pub fn bucket(&self) -> &str {
        self.shared_state.bucket()
    }

    /// Returns the S3 object key.
    pub fn key(&self) -> &str {
        &self.key
    }

    /// Returns the active multipart `upload_id`, if started and not yet completed/aborted.
    pub fn upload_id(&self) -> Option<String> {
        match &*self.state.read() {
            UploadLifecycle::Active(id) => Some(id.clone()),
            _ => None,
        }
    }

    /// Returns a snapshot of parts uploaded through this handler instance.
    pub fn tracked_parts(&self) -> Vec<CompletedPart> {
        self.uploaded_parts
            .read()
            .iter()
            .map(|(&part_number, etag)| CompletedPart {
                part_number,
                etag: etag.clone(),
            })
            .collect()
    }

    fn current_upload_id(&self) -> RemoteStorageResult<String> {
        if self.closed.load(Ordering::Acquire) {
            return Err(RemoteStorageError::Closed(format!(
                "S3MultipartUploadHandler for key '{}' is closed",
                self.key
            )));
        }
        match &*self.state.read() {
            UploadLifecycle::Active(id) => Ok(id.clone()),
            UploadLifecycle::Init => Err(RemoteStorageError::InvalidState(format!(
                "multipart upload for key '{}' has not been started",
                self.key
            ))),
            UploadLifecycle::Completed => Err(RemoteStorageError::InvalidState(format!(
                "multipart upload for key '{}' is already completed",
                self.key
            ))),
            UploadLifecycle::Aborted => Err(RemoteStorageError::InvalidState(format!(
                "multipart upload for key '{}' was already aborted",
                self.key
            ))),
        }
    }
}

impl MultipartUploadHandler for S3MultipartUploadHandler {
    fn start_upload(&self) -> BoxFuture<'_, RemoteStorageResult<()>> {
        Box::pin(async move {
            if self.closed.load(Ordering::Acquire) {
                return Err(RemoteStorageError::Closed(format!(
                    "S3MultipartUploadHandler for key '{}' is closed",
                    self.key
                )));
            }
            {
                let guard = self.state.read();
                if !matches!(*guard, UploadLifecycle::Init) {
                    return Err(RemoteStorageError::InvalidState(format!(
                        "multipart upload for key '{}' already started (state={:?})",
                        self.key, *guard
                    )));
                }
            }

            let upload_id = self
                .shared_state
                .initiate_multipart_upload(&self.key)
                .await?;
            debug!(
                bucket = %self.shared_state.bucket(),
                key = %self.key,
                upload_id = %upload_id,
                "Initiated S3 multipart upload"
            );
            *self.state.write() = UploadLifecycle::Active(upload_id);
            Ok(())
        })
    }

    fn put_part(
        &self,
        data: Bytes,
        part_number: i32,
        final_flush: bool,
    ) -> BoxFuture<'_, RemoteStorageResult<()>> {
        Box::pin(async move {
            let upload_id = self.current_upload_id()?;
            let part_size = data.len();
            if part_size == 0 {
                debug!(
                    key = %self.key,
                    upload_id = %upload_id,
                    part_number,
                    final_flush,
                    "S3 multipart part size is 0; skipping upload"
                );
                return Ok(());
            }

            let etag = self
                .shared_state
                .upload_part(&self.key, &upload_id, part_number, data)
                .await?;
            self.uploaded_parts.write().insert(part_number, etag);
            debug!(
                key = %self.key,
                upload_id = %upload_id,
                part_number,
                part_size,
                final_flush,
                "Uploaded S3 multipart part"
            );
            Ok(())
        })
    }

    fn complete(&self) -> BoxFuture<'_, RemoteStorageResult<()>> {
        Box::pin(async move {
            let upload_id = self.current_upload_id()?;
            let part_etags = self.shared_state.list_parts(&self.key, &upload_id).await?;

            if part_etags.is_empty() {
                debug!(
                    bucket = %self.shared_state.bucket(),
                    key = %self.key,
                    upload_id = %upload_id,
                    "S3 multipart upload has no parts uploaded; aborting upload"
                );
                self.abort().await?;
                debug!(
                    bucket = %self.shared_state.bucket(),
                    key = %self.key,
                    "S3 multipart upload completed with size 0"
                );
                return Ok(());
            }

            let comp_result = self
                .shared_state
                .complete_multipart_upload(&self.key, &upload_id, &part_etags)
                .await?;
            *self.state.write() = UploadLifecycle::Completed;
            debug!(
                bucket = %self.shared_state.bucket(),
                key = %self.key,
                upload_id = %upload_id,
                location = ?comp_result.location,
                parts = part_etags.len(),
                "Completed S3 multipart upload"
            );
            Ok(())
        })
    }

    fn abort(&self) -> BoxFuture<'_, RemoteStorageResult<()>> {
        Box::pin(async move {
            let upload_id = match &*self.state.read() {
                UploadLifecycle::Active(id) => id.clone(),
                UploadLifecycle::Init | UploadLifecycle::Aborted | UploadLifecycle::Completed => {
                    return Ok(());
                }
            };

            self.shared_state
                .abort_multipart_upload(&self.key, &upload_id)
                .await?;
            *self.state.write() = UploadLifecycle::Aborted;
            debug!(
                bucket = %self.shared_state.bucket(),
                key = %self.key,
                upload_id = %upload_id,
                "Aborted S3 multipart upload"
            );
            Ok(())
        })
    }

    fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }
}

// ---------------------------------------------------------------------------
// HDFS Adapter (hdfs-native)
// ---------------------------------------------------------------------------

/// Write options for creating new HDFS files via [`HdfsClient`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HdfsWriteOptions {
    pub block_size: Option<u64>,
    pub replication: Option<u32>,
    pub permission: u32,
    pub overwrite: bool,
    pub create_parent: bool,
}

impl Default for HdfsWriteOptions {
    fn default() -> Self {
        Self {
            block_size: None,
            replication: None,
            permission: DEFAULT_HDFS_FILE_PERMISSION,
            overwrite: true,
            create_parent: true,
        }
    }
}

impl HdfsWriteOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn block_size(mut self, block_size: u64) -> Self {
        self.block_size = Some(block_size);
        self
    }

    pub fn replication(mut self, replication: u32) -> Self {
        self.replication = Some(replication);
        self
    }

    pub fn permission(mut self, permission: u32) -> Self {
        self.permission = permission;
        self
    }

    pub fn overwrite(mut self, overwrite: bool) -> Self {
        self.overwrite = overwrite;
        self
    }

    pub fn create_parent(mut self, create_parent: bool) -> Self {
        self.create_parent = create_parent;
        self
    }

    fn to_native(&self) -> hdfs_native::WriteOptions {
        let mut opts = hdfs_native::WriteOptions::default()
            .permission(self.permission)
            .overwrite(self.overwrite)
            .create_parent(self.create_parent);
        if let Some(bs) = self.block_size {
            opts = opts.block_size(bs);
        }
        if let Some(rep) = self.replication {
            opts = opts.replication(rep);
        }
        opts
    }
}

/// File or directory status metadata returned by [`HdfsClient`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HdfsFileStatus {
    pub path: String,
    pub length: u64,
    pub is_dir: bool,
    pub permission: u16,
    pub owner: String,
    pub group: String,
    pub modification_time: u64,
    pub access_time: u64,
    pub replication: Option<u32>,
    pub block_size: Option<u64>,
}

impl From<hdfs_native::client::FileStatus> for HdfsFileStatus {
    fn from(status: hdfs_native::client::FileStatus) -> Self {
        Self {
            path: status.path,
            length: status.length as u64,
            is_dir: status.isdir,
            permission: status.permission,
            owner: status.owner,
            group: status.group,
            modification_time: status.modification_time,
            access_time: status.access_time,
            replication: status.replication,
            block_size: status.blocksize,
        }
    }
}

/// Normalizes an HDFS URI or path into a clean scheme-less absolute HDFS path (e.g., `/celeborn/...`).
pub fn normalize_hdfs_path(path: &str) -> RemoteStorageResult<String> {
    let trimmed = path.trim();
    if trimmed.is_empty() {
        return Err(RemoteStorageError::InvalidPath(
            "HDFS path must not be empty".to_string(),
        ));
    }

    let raw_path = if trimmed.contains("://") {
        let parsed = Url::parse(trimmed).map_err(|e| {
            RemoteStorageError::InvalidPath(format!("invalid HDFS URI '{trimmed}': {e}"))
        })?;
        if matches!(parsed.scheme(), "s3" | "s3a" | "oss") {
            return Err(RemoteStorageError::InvalidPath(format!(
                "non-HDFS URI scheme '{}' in '{trimmed}'",
                parsed.scheme()
            )));
        }
        parsed.path().to_string()
    } else if trimmed.starts_with('/') {
        trimmed.to_string()
    } else {
        return Err(RemoteStorageError::InvalidPath(format!(
            "HDFS path '{trimmed}' must be absolute or include an hdfs:// URI scheme"
        )));
    };

    Ok(clean_abs_posix_path(&raw_path))
}

fn clean_abs_posix_path(path: &str) -> String {
    let mut normalized = String::with_capacity(path.len().max(1));
    let mut prev_slash = false;
    for ch in path.chars() {
        if ch == '/' {
            if !prev_slash {
                normalized.push('/');
                prev_slash = true;
            }
        } else {
            if normalized.is_empty() {
                normalized.push('/');
            }
            normalized.push(ch);
            prev_slash = false;
        }
    }
    if normalized.is_empty() {
        return "/".to_string();
    }
    if normalized.len() > 1 && normalized.ends_with('/') {
        normalized.pop();
    }
    normalized
}

/// Computes a safe `(start, len)` read window within `file_len` so `hdfs-native`'s
/// `FileReader::read_range` (which panics on out-of-bounds ranges) can never panic.
pub fn clamp_read_range(
    file_len: usize,
    offset: u64,
    requested_len: usize,
) -> Option<(usize, usize)> {
    if requested_len == 0 {
        return None;
    }
    let start = usize::try_from(offset).ok()?;
    if start >= file_len {
        return None;
    }
    let available = file_len - start;
    let actual_len = requested_len.min(available);
    if actual_len == 0 {
        None
    } else {
        Some((start, actual_len))
    }
}

/// Wrapper around [`hdfs_native::file::FileWriter`] for creating or appending HDFS shuffle files.
pub struct HdfsFileWriter {
    inner: hdfs_native::file::FileWriter,
    path: String,
    closed: bool,
}

impl fmt::Debug for HdfsFileWriter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HdfsFileWriter")
            .field("path", &self.path)
            .field("closed", &self.closed)
            .finish()
    }
}

impl HdfsFileWriter {
    /// Returns the normalized HDFS path of this writer.
    pub fn path(&self) -> &str {
        &self.path
    }

    /// Writes `data` to the open HDFS output stream.
    pub async fn write(&mut self, data: Bytes) -> RemoteStorageResult<usize> {
        if self.closed {
            return Err(RemoteStorageError::Closed(format!(
                "HDFS writer for '{}' is already closed",
                self.path
            )));
        }
        if data.is_empty() {
            return Ok(0);
        }
        let written = self.inner.write_bytes(data).await?;
        Ok(written)
    }

    /// Finalizes and closes the HDFS file stream (`complete` RPC to NameNode).
    pub async fn close(&mut self) -> RemoteStorageResult<()> {
        if self.closed {
            return Ok(());
        }
        self.inner.close().await?;
        self.closed = true;
        Ok(())
    }
}

/// Safe, non-panicking wrapper around [`hdfs_native::file::FileReader`] for HDFS shuffle reads.
pub struct HdfsFileReader {
    inner: hdfs_native::file::FileReader,
    path: String,
}

impl fmt::Debug for HdfsFileReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HdfsFileReader")
            .field("path", &self.path)
            .field("file_length", &self.inner.file_length())
            .field("position", &self.inner.tell())
            .finish()
    }
}

impl HdfsFileReader {
    /// Returns the normalized HDFS path of this reader.
    pub fn path(&self) -> &str {
        &self.path
    }

    /// Returns the total length of the HDFS file in bytes.
    pub fn file_length(&self) -> u64 {
        self.inner.file_length() as u64
    }

    /// Returns the remaining bytes from the current cursor position to EOF.
    pub fn remaining(&self) -> u64 {
        self.inner.remaining() as u64
    }

    /// Returns the current cursor position in bytes.
    pub fn position(&self) -> u64 {
        self.inner.tell() as u64
    }

    /// Moves the cursor to `pos`, returning an error instead of panicking if `pos > file_length`.
    pub fn seek(&mut self, pos: u64) -> RemoteStorageResult<()> {
        let len = self.inner.file_length();
        let target = usize::try_from(pos).map_err(|_| {
            RemoteStorageError::InvalidState(format!(
                "seek offset {pos} exceeds addressable range for '{}'",
                self.path
            ))
        })?;
        if target > len {
            return Err(RemoteStorageError::InvalidState(format!(
                "seek offset {pos} exceeds HDFS file length {len} for '{}'",
                self.path
            )));
        }
        self.inner.set_position(target);
        Ok(())
    }

    /// Reads up to `len` bytes from the current cursor position, advancing the cursor.
    pub async fn read(&mut self, len: usize) -> RemoteStorageResult<Bytes> {
        if len == 0 {
            return Ok(Bytes::new());
        }
        Ok(self.inner.read_bytes(len).await?)
    }

    /// Reads up to `len` bytes starting at `offset` without modifying the cursor.
    ///
    /// Safely clamps to EOF (returning empty [`Bytes`] if `offset >= file_length` or `len == 0`)
    /// so the underlying `hdfs-native` reader never panics.
    pub async fn read_at(&self, offset: u64, len: usize) -> RemoteStorageResult<Bytes> {
        let Some((start, actual_len)) = clamp_read_range(self.inner.file_length(), offset, len)
        else {
            return Ok(Bytes::new());
        };
        Ok(self.inner.read_range(start, actual_len).await?)
    }
}

/// Pure-Rust `hdfs-native` HDFS client adapter for Celeborn Worker shuffle storage and expiry cleanup.
#[derive(Clone)]
pub struct HdfsClient {
    client: Arc<hdfs_native::Client>,
    config: Arc<HdfsClientConfig>,
    base_path: String,
    default_fs: String,
    io_runtime_handle: tokio::runtime::Handle,
}

impl fmt::Debug for HdfsClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HdfsClient")
            .field("default_fs", &self.default_fs)
            .field("base_path", &self.base_path)
            .field("replication", &self.config.replication)
            .finish()
    }
}

impl HdfsClient {
    /// Builds an [`HdfsClient`] from an extracted [`HdfsClientConfig`].
    pub fn from_config(config: HdfsClientConfig) -> RemoteStorageResult<Self> {
        Self::from_config_with_runtime(config, None)
    }

    /// Builds an [`HdfsClient`] from an extracted [`HdfsClientConfig`] using `runtime_handle`
    /// (when it is a multi-thread Tokio runtime) or falling back to the persistent multi-thread
    /// remote I/O runtime for `hdfs-native`'s background RPC tasks.
    pub fn from_config_with_runtime(
        config: HdfsClientConfig,
        runtime_handle: Option<tokio::runtime::Handle>,
    ) -> RemoteStorageResult<Self> {
        let base_path = normalize_hdfs_path(&config.dir)?;
        let default_fs = if !config.default_fs.trim().is_empty() {
            config.default_fs.trim().trim_end_matches('/').to_string()
        } else {
            let parsed = Url::parse(&config.dir).map_err(|e| {
                RemoteStorageError::InvalidConfig(format!(
                    "invalid HDFS dir URI '{}': {e}",
                    config.dir
                ))
            })?;
            let host = parsed.host_str().ok_or_else(|| {
                RemoteStorageError::InvalidConfig(format!(
                    "HDFS dir URI '{}' is missing host",
                    config.dir
                ))
            })?;
            match parsed.port() {
                Some(port) => format!("{}://{host}:{port}", parsed.scheme()),
                None => format!("{}://{host}", parsed.scheme()),
            }
        };

        let mut props: HashMap<String, String> = config
            .properties
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        props
            .entry("fs.defaultFS".to_string())
            .or_insert_with(|| default_fs.clone());

        let io_runtime_handle =
            crate::storage::device_flusher::resolve_remote_runtime_handle(runtime_handle.as_ref())
                .map_err(|e| {
                    RemoteStorageError::InvalidConfig(format!(
                        "failed to resolve Tokio I/O runtime for hdfs-native client: {e}"
                    ))
                })?;

        let builder = hdfs_native::ClientBuilder::new()
            .with_url(default_fs.clone())
            .with_config(props)
            .with_io_runtime(io_runtime_handle.clone());

        let _enter = io_runtime_handle.enter();
        let client = builder.build().map_err(|e| {
            RemoteStorageError::InvalidConfig(format!(
                "failed to initialize hdfs-native client for '{default_fs}': {e}"
            ))
        })?;

        info!(
            default_fs = %default_fs,
            base_path = %base_path,
            replication = config.replication,
            "Initialized hdfs-native HDFS client adapter"
        );

        Ok(Self {
            client: Arc::new(client),
            config: Arc::new(config),
            base_path,
            default_fs,
            io_runtime_handle,
        })
    }

    /// Extracts HDFS config from [`CelebornConf`] and builds an [`HdfsClient`], returning
    /// `Ok(None)` if HDFS storage is not configured.
    pub fn from_celeborn_conf(conf: &CelebornConf) -> RemoteStorageResult<Option<Self>> {
        Self::from_celeborn_conf_with_runtime(conf, None)
    }

    /// Extracts HDFS config from [`CelebornConf`] and builds an [`HdfsClient`] bound to
    /// `runtime_handle` (or the persistent multi-thread remote I/O runtime fallback).
    pub fn from_celeborn_conf_with_runtime(
        conf: &CelebornConf,
        runtime_handle: Option<tokio::runtime::Handle>,
    ) -> RemoteStorageResult<Option<Self>> {
        match CelebornHadoopUtils::extract_hdfs_config(conf)? {
            Some(cfg) => Ok(Some(Self::from_config_with_runtime(cfg, runtime_handle)?)),
            None => Ok(None),
        }
    }

    /// Returns the persistent multi-thread Tokio runtime handle bound to this `hdfs-native`
    /// client's background I/O tasks.
    #[allow(dead_code)]
    pub(crate) fn io_runtime_handle(&self) -> &tokio::runtime::Handle {
        &self.io_runtime_handle
    }

    /// Convenience constructor from an HDFS URL (e.g. `hdfs://127.0.0.1:9000/celeborn`)
    /// and optional Hadoop properties.
    pub fn from_url(
        hdfs_dir: impl Into<String>,
        properties: BTreeMap<String, String>,
    ) -> RemoteStorageResult<Self> {
        let dir = hdfs_dir.into();
        let parsed = Url::parse(&dir).map_err(|e| {
            RemoteStorageError::InvalidConfig(format!("invalid HDFS URL '{dir}': {e}"))
        })?;
        let scheme = parsed.scheme().to_string();
        let host = parsed.host_str().ok_or_else(|| {
            RemoteStorageError::InvalidConfig(format!("HDFS URL '{dir}' has no host"))
        })?;
        let default_fs =
            properties
                .get("fs.defaultFS")
                .cloned()
                .unwrap_or_else(|| match parsed.port() {
                    Some(port) => format!("{scheme}://{host}:{port}"),
                    None => format!("{scheme}://{host}"),
                });
        let replication = properties
            .get("dfs.replication")
            .and_then(|v| v.trim().parse::<i32>().ok())
            .unwrap_or(2);
        let kerberos_enabled = properties
            .get("hadoop.security.authentication")
            .map(|v| v.trim().eq_ignore_ascii_case("kerberos"))
            .unwrap_or(false);

        Self::from_config(HdfsClientConfig {
            dir,
            scheme,
            default_fs,
            replication,
            kerberos_enabled,
            kerberos_principal: None,
            kerberos_keytab: None,
            properties,
        })
    }

    /// Returns the underlying [`HdfsClientConfig`].
    pub fn config(&self) -> &HdfsClientConfig {
        &self.config
    }

    /// Returns the configured NameNode / NameService URI (`hdfs://host:port` or `hdfs://ns`).
    pub fn default_fs(&self) -> &str {
        &self.default_fs
    }

    /// Returns the normalized base HDFS directory path (e.g., `/celeborn`).
    pub fn base_path(&self) -> &str {
        &self.base_path
    }

    /// Resolves a full `hdfs://...` URI, absolute `/...` path, or relative path (joined under
    /// [`Self::base_path`]) into a normalized scheme-less HDFS path.
    pub fn resolve_path(&self, path: &str) -> RemoteStorageResult<String> {
        let trimmed = path.trim();
        if trimmed.is_empty() {
            return Ok(self.base_path.clone());
        }
        if trimmed.contains("://") || trimmed.starts_with('/') {
            normalize_hdfs_path(trimmed)
        } else {
            let joined = if self.base_path == "/" {
                format!("/{trimmed}")
            } else {
                format!("{}/{trimmed}", self.base_path)
            };
            Ok(clean_abs_posix_path(&joined))
        }
    }

    /// Formats a normalized HDFS path as a full URI (`{default_fs}{path}`).
    pub fn to_full_uri(&self, path: &str) -> RemoteStorageResult<String> {
        let resolved = self.resolve_path(path)?;
        Ok(format!("{}{resolved}", self.default_fs))
    }

    /// Computes the HDFS shuffle directory path:
    /// `{base_path}/{working_dir}/{app_id}/{shuffle_id}`.
    pub fn shuffle_dir(&self, working_dir: &str, app_id: &str, shuffle_id: i32) -> String {
        let mut path = self.base_path.trim_end_matches('/').to_string();
        let wd = working_dir.trim_matches('/');
        if !wd.is_empty() {
            path.push('/');
            path.push_str(wd);
        }
        let app = app_id.trim_matches('/');
        if !app.is_empty() {
            path.push('/');
            path.push_str(app);
        }
        path.push('/');
        path.push_str(&shuffle_id.to_string());
        clean_abs_posix_path(&path)
    }

    /// Creates a new HDFS file for writing using explicit [`HdfsWriteOptions`].
    pub async fn create(
        &self,
        path: &str,
        options: HdfsWriteOptions,
    ) -> RemoteStorageResult<HdfsFileWriter> {
        let resolved = self.resolve_path(path)?;
        let writer = self.client.create(&resolved, options.to_native()).await?;
        Ok(HdfsFileWriter {
            inner: writer,
            path: resolved,
            closed: false,
        })
    }

    /// Creates a new HDFS file using this client's default replication factor and `0o644` mode.
    pub async fn create_file(
        &self,
        path: &str,
        overwrite: bool,
    ) -> RemoteStorageResult<HdfsFileWriter> {
        let mut opts = HdfsWriteOptions::default().overwrite(overwrite);
        if self.config.replication > 0 {
            opts = opts.replication(self.config.replication as u32);
        }
        self.create(path, opts).await
    }

    /// Creates an HDFS file, writes all bytes from `data`, and closes it cleanly.
    pub async fn write_file(
        &self,
        path: &str,
        data: Bytes,
        overwrite: bool,
    ) -> RemoteStorageResult<()> {
        let mut writer = self.create_file(path, overwrite).await?;
        if !data.is_empty() {
            writer.write(data).await?;
        }
        writer.close().await
    }

    /// Opens an existing HDFS file for appending.
    pub async fn append(&self, path: &str) -> RemoteStorageResult<HdfsFileWriter> {
        let resolved = self.resolve_path(path)?;
        let writer = self.client.append(&resolved).await?;
        Ok(HdfsFileWriter {
            inner: writer,
            path: resolved,
            closed: false,
        })
    }

    /// Appends `data` to an existing HDFS file and closes the append stream.
    pub async fn append_bytes(&self, path: &str, data: Bytes) -> RemoteStorageResult<usize> {
        let mut writer = self.append(path).await?;
        let written = writer.write(data).await?;
        writer.close().await?;
        Ok(written)
    }

    /// Opens a safe [`HdfsFileReader`] for `path`.
    pub async fn open_reader(&self, path: &str) -> RemoteStorageResult<HdfsFileReader> {
        let resolved = self.resolve_path(path)?;
        let reader = self.client.read(&resolved).await?;
        Ok(HdfsFileReader {
            inner: reader,
            path: resolved,
        })
    }

    /// Reads up to `len` bytes starting at `offset` from the HDFS file at `path`.
    pub async fn read_at(&self, path: &str, offset: u64, len: usize) -> RemoteStorageResult<Bytes> {
        if len == 0 {
            return Ok(Bytes::new());
        }
        let reader = self.open_reader(path).await?;
        reader.read_at(offset, len).await
    }

    /// Reads the entire contents of the HDFS file at `path`.
    pub async fn read_all(&self, path: &str) -> RemoteStorageResult<Bytes> {
        let reader = self.open_reader(path).await?;
        let len = usize::try_from(reader.file_length()).map_err(|_| {
            RemoteStorageError::InvalidState(format!("HDFS file '{path}' exceeds memory size"))
        })?;
        reader.read_at(0, len).await
    }

    /// Creates a directory (and optionally parent directories) with Unix `permission` (e.g., `0o755`).
    pub async fn mkdirs(
        &self,
        path: &str,
        permission: u32,
        create_parent: bool,
    ) -> RemoteStorageResult<()> {
        let resolved = self.resolve_path(path)?;
        self.client
            .mkdirs(&resolved, permission, create_parent)
            .await?;
        Ok(())
    }

    /// Deletes a file or directory at `path`. Returns `Ok(false)` if the path does not exist.
    pub async fn delete(&self, path: &str, recursive: bool) -> RemoteStorageResult<bool> {
        let resolved = self.resolve_path(path)?;
        match self.client.delete(&resolved, recursive).await {
            Ok(deleted) => Ok(deleted),
            Err(hdfs_native::HdfsError::FileNotFound(_)) => Ok(false),
            Err(err) => Err(err.into()),
        }
    }

    /// Recursively deletes a file or directory tree at `path`.
    pub async fn delete_recursive(&self, path: &str) -> RemoteStorageResult<bool> {
        self.delete(path, true).await
    }

    /// Lists files and subdirectories under `path`.
    pub async fn list_status(
        &self,
        path: &str,
        recursive: bool,
    ) -> RemoteStorageResult<Vec<HdfsFileStatus>> {
        let resolved = self.resolve_path(path)?;
        let statuses = self.client.list_status(&resolved, recursive).await?;
        Ok(statuses.into_iter().map(HdfsFileStatus::from).collect())
    }

    /// Retrieves file/directory status metadata for `path`.
    pub async fn get_file_status(&self, path: &str) -> RemoteStorageResult<HdfsFileStatus> {
        let resolved = self.resolve_path(path)?;
        let status = self.client.get_file_info(&resolved).await?;
        Ok(HdfsFileStatus::from(status))
    }

    /// Returns `true` if `path` exists in HDFS.
    pub async fn exists(&self, path: &str) -> RemoteStorageResult<bool> {
        match self.get_file_status(path).await {
            Ok(_) => Ok(true),
            Err(err) if err.is_not_found() => Ok(false),
            Err(err) => Err(err),
        }
    }

    /// Renames `src` to `dst` within the same HDFS name service.
    pub async fn rename(&self, src: &str, dst: &str, overwrite: bool) -> RemoteStorageResult<()> {
        let src_resolved = self.resolve_path(src)?;
        let dst_resolved = self.resolve_path(dst)?;
        self.client
            .rename(&src_resolved, &dst_resolved, overwrite)
            .await?;
        Ok(())
    }

    /// Updates the HDFS replication factor of `path`.
    pub async fn set_replication(&self, path: &str, replication: u32) -> RemoteStorageResult<bool> {
        let resolved = self.resolve_path(path)?;
        Ok(self.client.set_replication(&resolved, replication).await?)
    }

    /// Updates the Unix permission bits of `path`.
    pub async fn set_permission(&self, path: &str, permission: u32) -> RemoteStorageResult<()> {
        let resolved = self.resolve_path(path)?;
        self.client.set_permission(&resolved, permission).await?;
        Ok(())
    }

    /// Recursively deletes the HDFS directory for an expired shuffle.
    pub async fn cleanup_shuffle(
        &self,
        working_dir: &str,
        app_id: &str,
        shuffle_id: i32,
    ) -> RemoteStorageResult<bool> {
        let dir = self.shuffle_dir(working_dir, app_id, shuffle_id);
        self.delete_recursive(&dir).await
    }

    /// Returns `true` if the worker HDFS working directory does not exist or contains no direct
    /// regular files (ignoring subdirectories such as app directories), matching Hadoop's
    /// `!fs.exists(dfsWorkPath) || !fs.listFiles(dfsWorkPath, false).hasNext` in
    /// `StorageManager.checkIfWorkingDirCleaned`.
    pub async fn is_working_dir_cleaned(&self, working_dir: &str) -> RemoteStorageResult<bool> {
        let work_path = self.resolve_path(working_dir.trim_matches('/'))?;
        match self.list_status(&work_path, false).await {
            Ok(entries) => Ok(hdfs_entries_working_dir_cleaned(&entries)),
            Err(err) if err.is_not_found() => Ok(true),
            Err(err) => Err(err),
        }
    }
}

/// Evaluates whether a non-recursive HDFS `list_status` result represents a clean working
/// directory (no direct regular files, ignoring subdirectories), matching Hadoop's
/// `!fs.listFiles(dfsWorkPath, false).hasNext`.
pub(crate) fn hdfs_entries_working_dir_cleaned(entries: &[HdfsFileStatus]) -> bool {
    !entries.iter().any(|e| !e.is_dir)
}

/// Evaluates whether an S3 object `key` is a direct regular child file under `prefix_with_slash`
/// (excluding empty directory-marker objects and keys inside nested subdirectories).
fn is_direct_s3_child_key(prefix_with_slash: &str, key: &str) -> bool {
    let rel = if prefix_with_slash.is_empty() {
        key
    } else {
        match key.strip_prefix(prefix_with_slash) {
            Some(rest) => rest,
            None => return false,
        }
    };
    !rel.is_empty() && !rel.contains('/')
}

// ---------------------------------------------------------------------------
// Unit Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::sync::atomic::AtomicUsize;

    // -----------------------------------------------------------------------
    // Pure-Rust In-Process Mock S3 Transport for End-to-End Tests
    // -----------------------------------------------------------------------

    type MockUploadParts = BTreeMap<i32, (String, Vec<u8>)>;
    type MockUploadEntry = (String, MockUploadParts);

    #[derive(Debug, Default)]
    struct MockS3State {
        objects: BTreeMap<String, Vec<u8>>,
        uploads: BTreeMap<String, MockUploadEntry>,
        next_upload_seq: usize,
        requests: Vec<(String, String, BTreeMap<String, String>)>,
        /// Optional queued scripted error responses for `complete_multipart_upload`:
        /// `(http_status, xml_body)`.
        complete_failures: std::collections::VecDeque<(u16, String)>,
        /// Optional queued scripted error responses for `upload_part`.
        put_part_failures: std::collections::VecDeque<(u16, String)>,
        /// Page size for `ListParts` pagination testing (`None` = unlimited).
        list_parts_page_size: Option<usize>,
        /// Page size for `ListObjectsV2` pagination testing (`None` = unlimited).
        list_objects_page_size: Option<usize>,
    }

    struct MockS3Transport {
        state: Arc<parking_lot::Mutex<MockS3State>>,
    }

    impl S3HttpTransport for MockS3Transport {
        fn send(
            &self,
            request: S3HttpRequest,
        ) -> BoxFuture<'_, RemoteStorageResult<S3HttpResponse>> {
            let state = Arc::clone(&self.state);
            Box::pin(async move {
                let (status, headers, body) = dispatch_mock_s3(
                    &state,
                    &request.method,
                    &request.target,
                    &request.headers,
                    &request.body,
                );
                Ok(S3HttpResponse {
                    status,
                    headers,
                    body: Bytes::from(body),
                })
            })
        }
    }

    struct MockS3Server {
        endpoint: String,
        state: Arc<parking_lot::Mutex<MockS3State>>,
    }

    impl MockS3Server {
        async fn start() -> Self {
            Self {
                endpoint: "http://127.0.0.1:3900".to_string(),
                state: Arc::new(parking_lot::Mutex::new(MockS3State::default())),
            }
        }

        fn transport(&self) -> Arc<dyn S3HttpTransport> {
            Arc::new(MockS3Transport {
                state: Arc::clone(&self.state),
            })
        }

        fn client(&self, bucket: &str, max_retries: i32) -> S3Client {
            let cfg = S3ClientConfig {
                dir: format!("s3a://{bucket}/celeborn"),
                bucket: bucket.to_string(),
                prefix: "celeborn".to_string(),
                endpoint: Some(self.endpoint.clone()),
                region: "garage".to_string(),
                access_key: Some("GKtestaccess".to_string()),
                secret_key: Some("testsecretkey123456".to_string()),
                session_token: None,
                path_style_access: true,
                max_retries,
                base_delay_ms: 5,
                max_backoff_ms: 20,
                properties: BTreeMap::new(),
            };
            S3Client::from_config(cfg)
                .expect("build S3Client")
                .with_http_transport(self.transport())
        }
    }

    fn percent_decode(s: &str) -> String {
        percent_encoding::percent_decode_str(s)
            .decode_utf8_lossy()
            .into_owned()
    }

    fn parse_query_map(query: &str) -> BTreeMap<String, String> {
        let mut map = BTreeMap::new();
        if query.is_empty() {
            return map;
        }
        for pair in query.split('&') {
            if let Some((k, v)) = pair.split_once('=') {
                map.insert(percent_decode(k), percent_decode(v));
            } else {
                map.insert(percent_decode(pair), String::new());
            }
        }
        map
    }

    fn dispatch_mock_s3(
        state: &Arc<parking_lot::Mutex<MockS3State>>,
        method: &str,
        target: &str,
        headers: &BTreeMap<String, String>,
        body: &[u8],
    ) -> (u16, Vec<(String, String)>, Vec<u8>) {
        let mut st = state.lock();
        st.requests
            .push((method.to_string(), target.to_string(), headers.clone()));

        let (raw_path, raw_query) = target.split_once('?').unwrap_or((target, ""));
        let query = parse_query_map(raw_query);
        let trimmed = raw_path.trim_start_matches('/');
        let (bucket, key) = match trimmed.split_once('/') {
            Some((b, k)) => (percent_decode(b), percent_decode(k)),
            None => (percent_decode(trimmed), String::new()),
        };

        // ListObjectsV2: GET /{bucket}?list-type=2
        if method == "GET"
            && key.is_empty()
            && query.get("list-type").map(String::as_str) == Some("2")
        {
            let prefix = query.get("prefix").cloned().unwrap_or_default();
            let matching: Vec<(String, usize)> = st
                .objects
                .iter()
                .filter(|(k, _)| k.starts_with(&prefix))
                .map(|(k, v)| (k.clone(), v.len()))
                .collect();
            let start = query
                .get("continuation-token")
                .and_then(|t| t.parse::<usize>().ok())
                .unwrap_or(0);
            let page_size = st.list_objects_page_size.unwrap_or(usize::MAX);
            let end = start.saturating_add(page_size).min(matching.len());
            let truncated = end < matching.len();

            let mut xml = format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>{bucket}</Name><IsTruncated>{truncated}</IsTruncated>"
            );
            if truncated {
                xml.push_str(&format!(
                    "<NextContinuationToken>{end}</NextContinuationToken>"
                ));
            }
            for (k, size) in &matching[start..end] {
                xml.push_str(&format!(
                    "<Contents><Key>{}</Key><Size>{size}</Size><ETag>\"etag-{size}\"</ETag></Contents>",
                    escape_xml_text(k)
                ));
            }
            xml.push_str("</ListBucketResult>");
            return (
                200,
                vec![("Content-Type".to_string(), "application/xml".to_string())],
                xml.into_bytes(),
            );
        }

        // ListMultipartUploads: GET /{bucket}?uploads=
        if method == "GET" && key.is_empty() && query.contains_key("uploads") {
            let prefix = query.get("prefix").cloned().unwrap_or_default();
            let mut xml = format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListMultipartUploadsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Bucket>{bucket}</Bucket><IsTruncated>false</IsTruncated>"
            );
            for (upload_id, (ukey, _)) in &st.uploads {
                if ukey.starts_with(&prefix) {
                    xml.push_str(&format!(
                        "<Upload><Key>{}</Key><UploadId>{}</UploadId></Upload>",
                        escape_xml_text(ukey),
                        escape_xml_text(upload_id)
                    ));
                }
            }
            xml.push_str("</ListMultipartUploadsResult>");
            return (
                200,
                vec![("Content-Type".to_string(), "application/xml".to_string())],
                xml.into_bytes(),
            );
        }

        // InitiateMultipartUpload: POST /{bucket}/{key}?uploads=
        if method == "POST" && query.contains_key("uploads") {
            st.next_upload_seq += 1;
            let upload_id = format!("upload-{}", st.next_upload_seq);
            st.uploads
                .insert(upload_id.clone(), (key.clone(), BTreeMap::new()));
            let xml = format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><InitiateMultipartUploadResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Bucket>{bucket}</Bucket><Key>{}</Key><UploadId>{upload_id}</UploadId></InitiateMultipartUploadResult>",
                escape_xml_text(&key)
            );
            return (
                200,
                vec![("Content-Type".to_string(), "application/xml".to_string())],
                xml.into_bytes(),
            );
        }

        // UploadPart: PUT /{bucket}/{key}?partNumber=N&uploadId=ID
        if method == "PUT" && query.contains_key("uploadId") && query.contains_key("partNumber") {
            if let Some((status, xml)) = st.put_part_failures.pop_front() {
                return (
                    status,
                    vec![("Content-Type".to_string(), "application/xml".to_string())],
                    xml.into_bytes(),
                );
            }
            let upload_id = query.get("uploadId").cloned().unwrap_or_default();
            let part_num = query
                .get("partNumber")
                .and_then(|v| v.parse::<i32>().ok())
                .unwrap_or(0);
            let Some((ukey, parts)) = st.uploads.get_mut(&upload_id) else {
                return (
                    404,
                    vec![],
                    b"<Error><Code>NoSuchUpload</Code><Message>upload missing</Message></Error>"
                        .to_vec(),
                );
            };
            if *ukey != key {
                return (
                    400,
                    vec![],
                    b"<Error><Code>InvalidRequest</Code></Error>".to_vec(),
                );
            }
            let etag = format!("\"{}\"", sha256_hex(body));
            parts.insert(part_num, (etag.clone(), body.to_vec()));
            return (200, vec![("ETag".to_string(), etag)], Vec::new());
        }

        // ListParts: GET /{bucket}/{key}?uploadId=ID
        if method == "GET" && query.contains_key("uploadId") {
            let upload_id = query.get("uploadId").cloned().unwrap_or_default();
            let Some((_, parts)) = st.uploads.get(&upload_id) else {
                return (
                    404,
                    vec![],
                    b"<Error><Code>NoSuchUpload</Code><Message>upload missing</Message></Error>"
                        .to_vec(),
                );
            };
            let marker = query
                .get("part-number-marker")
                .and_then(|v| v.parse::<i32>().ok())
                .unwrap_or(0);
            let remaining: Vec<(i32, String)> = parts
                .iter()
                .filter(|(&n, _)| n > marker)
                .map(|(&n, (etag, _))| (n, etag.clone()))
                .collect();
            let page_size = st.list_parts_page_size.unwrap_or(usize::MAX);
            let take = remaining.len().min(page_size);
            let truncated = take < remaining.len();
            let next_marker = if truncated { remaining[take - 1].0 } else { 0 };

            let mut xml = format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListPartsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Bucket>{bucket}</Bucket><Key>{}</Key><UploadId>{upload_id}</UploadId><IsTruncated>{truncated}</IsTruncated><NextPartNumberMarker>{next_marker}</NextPartNumberMarker>",
                escape_xml_text(&key)
            );
            for (n, etag) in &remaining[..take] {
                xml.push_str(&format!(
                    "<Part><PartNumber>{n}</PartNumber><ETag>{}</ETag></Part>",
                    escape_xml_text(etag)
                ));
            }
            xml.push_str("</ListPartsResult>");
            return (
                200,
                vec![("Content-Type".to_string(), "application/xml".to_string())],
                xml.into_bytes(),
            );
        }

        // CompleteMultipartUpload: POST /{bucket}/{key}?uploadId=ID
        if method == "POST" && query.contains_key("uploadId") {
            if let Some((status, xml)) = st.complete_failures.pop_front() {
                return (
                    status,
                    vec![("Content-Type".to_string(), "application/xml".to_string())],
                    xml.into_bytes(),
                );
            }
            let upload_id = query.get("uploadId").cloned().unwrap_or_default();
            let Some((ukey, parts)) = st.uploads.remove(&upload_id) else {
                return (
                    404,
                    vec![],
                    b"<Error><Code>NoSuchUpload</Code><Message>upload missing</Message></Error>"
                        .to_vec(),
                );
            };
            let xml_str = String::from_utf8_lossy(body);
            let doc =
                roxmltree::Document::parse(&xml_str).expect("valid CompleteMultipartUpload XML");
            let mut assembled = Vec::new();
            let mut prev_part = 0i32;
            for node in doc
                .root_element()
                .children()
                .filter(|n| n.is_element() && n.tag_name().name() == "Part")
            {
                let num = xml_child_text(node, "PartNumber")
                    .unwrap()
                    .parse::<i32>()
                    .unwrap();
                assert!(
                    num > prev_part,
                    "S3 parts must be in strictly ascending order"
                );
                prev_part = num;
                let req_etag = xml_child_text(node, "ETag").unwrap();
                let (stored_etag, bytes) = parts.get(&num).expect("uploaded part exists");
                assert_eq!(stored_etag, &req_etag);
                assembled.extend_from_slice(bytes);
            }
            let final_etag = format!("\"{}-mpu\"", sha256_hex(&assembled));
            st.objects.insert(ukey.clone(), assembled);
            let resp_xml = format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><CompleteMultipartUploadResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Location>http://mock/{bucket}/{}</Location><Bucket>{bucket}</Bucket><Key>{}</Key><ETag>{final_etag}</ETag></CompleteMultipartUploadResult>",
                escape_xml_text(&ukey),
                escape_xml_text(&ukey)
            );
            return (
                200,
                vec![("Content-Type".to_string(), "application/xml".to_string())],
                resp_xml.into_bytes(),
            );
        }

        // AbortMultipartUpload: DELETE /{bucket}/{key}?uploadId=ID
        if method == "DELETE" && query.contains_key("uploadId") {
            let upload_id = query.get("uploadId").cloned().unwrap_or_default();
            if st.uploads.remove(&upload_id).is_some() {
                return (204, vec![], Vec::new());
            }
            return (
                404,
                vec![],
                b"<Error><Code>NoSuchUpload</Code><Message>upload missing</Message></Error>"
                    .to_vec(),
            );
        }

        // PutObject: PUT /{bucket}/{key}
        if method == "PUT" {
            let etag = format!("\"{}\"", sha256_hex(body));
            st.objects.insert(key, body.to_vec());
            return (200, vec![("ETag".to_string(), etag)], Vec::new());
        }

        // HeadObject: HEAD /{bucket}/{key}
        if method == "HEAD" {
            let Some(data) = st.objects.get(&key) else {
                return (404, vec![], Vec::new());
            };
            let etag = format!("\"{}\"", sha256_hex(data));
            return (
                200,
                vec![
                    ("Content-Length".to_string(), data.len().to_string()),
                    ("ETag".to_string(), etag),
                ],
                Vec::new(),
            );
        }

        // GetObject (full or ranged): GET /{bucket}/{key}
        if method == "GET" {
            let Some(data) = st.objects.get(&key) else {
                return (
                    404,
                    vec![],
                    b"<Error><Code>NoSuchKey</Code><Message>not found</Message></Error>".to_vec(),
                );
            };
            if let Some(range) = headers.get("range") {
                if let Some(spec) = range.strip_prefix("bytes=") {
                    if let Some((s, e)) = spec.split_once('-') {
                        let start = s.parse::<usize>().unwrap_or(0);
                        let end = e.parse::<usize>().unwrap_or(data.len().saturating_sub(1));
                        if start >= data.len() {
                            return (
                                416,
                                vec![(
                                    "Content-Range".to_string(),
                                    format!("bytes */{}", data.len()),
                                )],
                                b"<Error><Code>InvalidRange</Code></Error>".to_vec(),
                            );
                        }
                        let actual_end = end.min(data.len() - 1);
                        let slice = data[start..=actual_end].to_vec();
                        return (
                            206,
                            vec![(
                                "Content-Range".to_string(),
                                format!("bytes {start}-{actual_end}/{}", data.len()),
                            )],
                            slice,
                        );
                    }
                }
            }
            return (200, vec![], data.clone());
        }

        // DeleteObject: DELETE /{bucket}/{key}
        if method == "DELETE" {
            st.objects.remove(&key);
            return (204, vec![], Vec::new());
        }

        (
            400,
            vec![],
            b"<Error><Code>BadRequest</Code></Error>".to_vec(),
        )
    }

    // -----------------------------------------------------------------------
    // SigV4 & URL Tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_aws_sigv4_official_vector() {
        // Official AWS S3 SigV4 Example: GET Object
        // https://docs.aws.amazon.com/AmazonS3/latest/API/sig-v4-header-based-auth.html
        let creds = S3Credentials {
            access_key: "AKIAIOSFODNN7EXAMPLE".to_string(),
            secret_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_string(),
            session_token: None,
        };
        let auth = sign_sigv4_request(
            "GET",
            "/test.txt",
            "",
            "examplebucket.s3.amazonaws.com",
            EMPTY_SHA256_HEX,
            "us-east-1",
            &creds,
            "20130524T000000Z",
            "20130524",
            &[("range", "bytes=0-9")],
        );
        assert_eq!(
            auth,
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, \
             SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, \
             Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
        );
    }

    #[test]
    fn test_aws_uri_encode_and_canonical_query() {
        assert_eq!(aws_uri_encode("a/b c~d_e-f.g", false), "a/b%20c~d_e-f.g");
        assert_eq!(aws_uri_encode("a/b+c", true), "a%2Fb%2Bc");
        assert_eq!(
            canonical_query_string(&[("uploadId", "u/1"), ("partNumber", "2")]),
            "partNumber=2&uploadId=u%2F1"
        );
        assert_eq!(canonical_query_string(&[("uploads", "")]), "uploads=");
    }

    #[test]
    fn test_s3_endpoint_and_addressing_styles() {
        // Path-style Garage/MinIO endpoint with custom port and scheme-less fs.s3a.endpoint.
        let mut props = BTreeMap::new();
        props.insert(
            "fs.s3a.connection.ssl.enabled".to_string(),
            "false".to_string(),
        );
        let path_cfg = S3ClientConfig {
            dir: "s3a://celeborn-bucket/prefix".to_string(),
            bucket: "celeborn-bucket".to_string(),
            prefix: "prefix".to_string(),
            endpoint: Some("127.0.0.1:3900".to_string()),
            region: "garage".to_string(),
            access_key: Some("ak".to_string()),
            secret_key: Some("sk".to_string()),
            session_token: None,
            path_style_access: true,
            max_retries: 5,
            base_delay_ms: 100,
            max_backoff_ms: 20_000,
            properties: props,
        };
        let client = S3Client::from_config(path_cfg).unwrap();
        let (url, uri, query, host) = client
            .build_request_target(Some("prefix/app-1/0/0-0-0"), &[("uploads", "")])
            .unwrap();
        assert_eq!(
            url.as_str(),
            "http://127.0.0.1:3900/celeborn-bucket/prefix/app-1/0/0-0-0?uploads="
        );
        assert_eq!(uri, "/celeborn-bucket/prefix/app-1/0/0-0-0");
        assert_eq!(query, "uploads=");
        assert_eq!(host, "127.0.0.1:3900");

        // Virtual-hosted-style AWS endpoint.
        let vhost_cfg = S3ClientConfig {
            dir: "s3a://my-bucket".to_string(),
            bucket: "my-bucket".to_string(),
            prefix: String::new(),
            endpoint: None,
            region: "us-west-2".to_string(),
            access_key: Some("ak".to_string()),
            secret_key: Some("sk".to_string()),
            session_token: Some("tok".to_string()),
            path_style_access: false,
            max_retries: 5,
            base_delay_ms: 100,
            max_backoff_ms: 20_000,
            properties: BTreeMap::new(),
        };
        let vhost_client = S3Client::from_config(vhost_cfg).unwrap();
        let (vurl, vuri, _, vhost) = vhost_client
            .build_request_target(Some("dir/part-0"), &[])
            .unwrap();
        assert_eq!(
            vurl.as_str(),
            "https://my-bucket.s3.us-west-2.amazonaws.com/dir/part-0"
        );
        assert_eq!(vuri, "/dir/part-0");
        assert_eq!(vhost, "my-bucket.s3.us-west-2.amazonaws.com");
    }

    #[test]
    fn test_s3_uri_and_key_resolution() {
        assert_eq!(
            parse_s3_uri("s3a://my-bucket/a/b/c").unwrap(),
            ("my-bucket".to_string(), "a/b/c".to_string())
        );
        assert_eq!(
            parse_s3_uri("s3://my-bucket").unwrap(),
            ("my-bucket".to_string(), String::new())
        );
        assert!(parse_s3_uri("hdfs://nn:9000/a").is_err());

        let cfg = S3ClientConfig {
            dir: "s3a://test-bucket/celeborn".to_string(),
            bucket: "test-bucket".to_string(),
            prefix: "celeborn".to_string(),
            endpoint: Some("http://127.0.0.1:3900".to_string()),
            region: "garage".to_string(),
            access_key: Some("ak".to_string()),
            secret_key: Some("sk".to_string()),
            session_token: None,
            path_style_access: true,
            max_retries: 3,
            base_delay_ms: 10,
            max_backoff_ms: 100,
            properties: BTreeMap::new(),
        };
        let client = S3Client::from_config(cfg).unwrap();
        assert_eq!(
            client
                .resolve_key("s3a://test-bucket/celeborn/app-1/0/0-0-0")
                .unwrap(),
            "celeborn/app-1/0/0-0-0"
        );
        assert!(client
            .resolve_key("s3a://other-bucket/celeborn/app-1/0/0-0-0")
            .is_err());
        assert_eq!(
            client.shuffle_prefix("celeborn-worker/shuffle_data", "app-1", 7),
            "celeborn/celeborn-worker/shuffle_data/app-1/7/"
        );
    }

    #[test]
    fn test_retry_backoff_math() {
        let policy = S3RetryPolicy::new(5, 100, 1_000);
        assert_eq!(policy.backoff_ms(1), 100);
        assert_eq!(policy.backoff_ms(2), 200);
        assert_eq!(policy.backoff_ms(3), 400);
        assert_eq!(policy.backoff_ms(4), 800);
        assert_eq!(policy.backoff_ms(5), 1_000);
        assert_eq!(policy.backoff_ms(100), 1_000);
    }

    // -----------------------------------------------------------------------
    // S3 End-to-End Tests Against Local Mock S3 Server
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn test_s3_multipart_upload_full_lifecycle_and_paginated_list_parts() {
        let server = MockS3Server::start().await;
        server.state.lock().list_parts_page_size = Some(2);
        let client = server.client("celeborn", 5);

        let handler = client
            .new_multipart_upload_handler("s3a://celeborn/celeborn/app-1/0/0-0-0")
            .unwrap();
        handler.start_upload().await.unwrap();
        assert!(handler.upload_id().is_some());

        // Empty part is skipped cleanly.
        handler.put_part(Bytes::new(), 1, false).await.unwrap();
        // Upload 3 parts out of order via trait object to verify ListParts sorting + pagination.
        let dyn_handler: Arc<dyn MultipartUploadHandler> = Arc::new(handler);
        dyn_handler
            .put_part(Bytes::from_static(b"part-three-data"), 3, true)
            .await
            .unwrap();
        dyn_handler
            .put_part(Bytes::from_static(b"part-one-"), 1, false)
            .await
            .unwrap();
        dyn_handler
            .put_part(Bytes::from_static(b"part-two-"), 2, false)
            .await
            .unwrap();

        dyn_handler.complete().await.unwrap();
        dyn_handler.close();

        // Verify assembled object bytes and SigV4 Authorization header on wire.
        let fetched = client.get_object("celeborn/app-1/0/0-0-0").await.unwrap();
        assert_eq!(&fetched[..], b"part-one-part-two-part-three-data");

        let st = server.state.lock();
        assert!(st.uploads.is_empty());
        assert!(st.requests.iter().all(|(_, _, hdrs)| {
            hdrs.get("authorization")
                .is_some_and(|v| v.starts_with("AWS4-HMAC-SHA256 "))
                && hdrs.contains_key("x-amz-date")
                && hdrs.contains_key("x-amz-content-sha256")
        }));
    }

    #[tokio::test]
    async fn test_s3_multipart_upload_aborts_when_empty() {
        let server = MockS3Server::start().await;
        let client = server.client("celeborn", 3);

        let handler = client
            .new_multipart_upload_handler("celeborn/app-1/0/empty-part")
            .unwrap();
        handler.start_upload().await.unwrap();
        handler.put_part(Bytes::new(), 1, true).await.unwrap();
        handler.complete().await.unwrap();

        assert!(!client.exists("celeborn/app-1/0/empty-part").await.unwrap());
        assert!(server.state.lock().uploads.is_empty());
    }

    #[tokio::test]
    async fn test_s3_multipart_upload_abort_on_destroy_is_idempotent() {
        let server = MockS3Server::start().await;
        let client = server.client("celeborn", 3);

        let handler = client
            .new_multipart_upload_handler("celeborn/app-1/0/aborted")
            .unwrap();
        // Aborting before start is a no-op.
        handler.abort().await.unwrap();

        handler.start_upload().await.unwrap();
        handler
            .put_part(Bytes::from_static(b"uncommitted"), 1, false)
            .await
            .unwrap();
        assert_eq!(server.state.lock().uploads.len(), 1);

        handler.abort().await.unwrap();
        assert!(server.state.lock().uploads.is_empty());
        assert!(!client.exists("celeborn/app-1/0/aborted").await.unwrap());

        // Second abort is also a no-op.
        handler.abort().await.unwrap();
        // Put after abort fails with InvalidState.
        assert!(matches!(
            handler.put_part(Bytes::from_static(b"late"), 2, true).await,
            Err(RemoteStorageError::InvalidState(_))
        ));
    }

    #[tokio::test]
    async fn test_s3_multipart_upload_state_and_part_number_validation() {
        let server = MockS3Server::start().await;
        let client = server.client("celeborn", 2);

        let handler = client
            .new_multipart_upload_handler("celeborn/app-1/0/validation")
            .unwrap();
        // Put/complete before start fails with InvalidState.
        assert!(matches!(
            handler.put_part(Bytes::from_static(b"x"), 1, false).await,
            Err(RemoteStorageError::InvalidState(_))
        ));
        assert!(matches!(
            handler.complete().await,
            Err(RemoteStorageError::InvalidState(_))
        ));

        handler.start_upload().await.unwrap();
        // Invalid part numbers rejected before sending HTTP request.
        assert!(matches!(
            handler.put_part(Bytes::from_static(b"x"), 0, false).await,
            Err(RemoteStorageError::InvalidState(_))
        ));
        assert!(matches!(
            handler
                .put_part(Bytes::from_static(b"x"), S3_MAX_PART_NUMBER + 1, false)
                .await,
            Err(RemoteStorageError::InvalidState(_))
        ));
        handler.abort().await.unwrap();
    }

    #[tokio::test]
    async fn test_s3_retry_exhaustion_honors_max_retries() {
        let server = MockS3Server::start().await;
        for _ in 0..5 {
            server.state.lock().complete_failures.push_back((
                503,
                "<Error><Code>SlowDown</Code><Message>busy</Message></Error>".to_string(),
            ));
        }
        let client = server.client("celeborn", 3);
        let handler = client
            .new_multipart_upload_handler("celeborn/app-1/0/exhausted")
            .unwrap();
        handler.start_upload().await.unwrap();
        handler
            .put_part(Bytes::from_static(b"data"), 1, true)
            .await
            .unwrap();
        let err = handler.complete().await.unwrap_err();
        assert!(err.is_retryable());

        let complete_posts = server
            .state
            .lock()
            .requests
            .iter()
            .filter(|(m, t, _)| m == "POST" && t.contains("uploadId="))
            .count();
        assert_eq!(complete_posts, 3);
    }

    #[tokio::test]
    async fn test_s3_complete_retries_with_backoff_including_http_200_error() {
        let server = MockS3Server::start().await;
        {
            let mut st = server.state.lock();
            st.complete_failures.push_back((
                503,
                "<Error><Code>ServiceUnavailable</Code><Message>try again</Message></Error>"
                    .to_string(),
            ));
            // Classic S3 edge case: HTTP 200 with embedded <Error> XML body.
            st.complete_failures.push_back((
                200,
                "<Error><Code>InternalError</Code><Message>transient assembly error</Message></Error>"
                    .to_string(),
            ));
        }
        let client = server.client("celeborn", 4);

        let handler = client
            .new_multipart_upload_handler("celeborn/app-1/0/retried")
            .unwrap();
        handler.start_upload().await.unwrap();
        handler
            .put_part(Bytes::from_static(b"payload-bytes"), 1, true)
            .await
            .unwrap();
        handler.complete().await.unwrap();

        assert_eq!(
            client.get_object("celeborn/app-1/0/retried").await.unwrap(),
            Bytes::from_static(b"payload-bytes")
        );
        // Verify 3 POST ?uploadId= requests were issued (2 failed + 1 succeeded).
        let complete_posts = server
            .state
            .lock()
            .requests
            .iter()
            .filter(|(m, t, _)| m == "POST" && t.contains("uploadId="))
            .count();
        assert_eq!(complete_posts, 3);
    }

    #[tokio::test]
    async fn test_s3_non_retryable_4xx_fails_immediately() {
        let server = MockS3Server::start().await;
        server.state.lock().put_part_failures.push_back((
            403,
            "<Error><Code>AccessDenied</Code><Message>forbidden</Message></Error>".to_string(),
        ));
        let client = server.client("celeborn", 5);

        let handler = client
            .new_multipart_upload_handler("celeborn/app-1/0/denied")
            .unwrap();
        handler.start_upload().await.unwrap();
        let err = handler
            .put_part(Bytes::from_static(b"secret"), 1, true)
            .await
            .unwrap_err();
        assert!(!err.is_retryable());

        let put_part_attempts = server
            .state
            .lock()
            .requests
            .iter()
            .filter(|(m, t, _)| m == "PUT" && t.contains("partNumber="))
            .count();
        assert_eq!(put_part_attempts, 1);
    }

    #[tokio::test]
    async fn test_s3_concurrent_put_parts() {
        let server = MockS3Server::start().await;
        let client = server.client("celeborn", 3);
        let handler: Arc<dyn MultipartUploadHandler> = Arc::new(
            client
                .new_multipart_upload_handler("celeborn/app-1/0/concurrent")
                .unwrap(),
        );
        handler.start_upload().await.unwrap();

        let done = Arc::new(AtomicUsize::new(0));
        let mut tasks = Vec::new();
        for idx in 1..=6i32 {
            let h = Arc::clone(&handler);
            let done = Arc::clone(&done);
            tasks.push(tokio::spawn(async move {
                let chunk = Bytes::from(format!("[{idx}]"));
                h.put_part(chunk, idx, idx == 6).await.unwrap();
                done.fetch_add(1, Ordering::SeqCst);
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        assert_eq!(done.load(Ordering::SeqCst), 6);
        handler.complete().await.unwrap();

        let data = client
            .get_object("celeborn/app-1/0/concurrent")
            .await
            .unwrap();
        assert_eq!(&data[..], b"[1][2][3][4][5][6]");
    }

    #[tokio::test]
    async fn test_s3_ranged_get_and_prefix_expiry_cleanup() {
        let server = MockS3Server::start().await;
        server.state.lock().list_objects_page_size = Some(2);
        let client = server.client("celeborn", 3);

        client
            .put_object(
                "celeborn/wd/app-1/0/0-0-0",
                Bytes::from_static(b"0123456789abcdef"),
            )
            .await
            .unwrap();
        client
            .put_object(
                "celeborn/wd/app-1/0/0-0-0.index",
                Bytes::from_static(b"idx"),
            )
            .await
            .unwrap();
        client
            .put_object("celeborn/wd/app-1/0/0-0-0.success", Bytes::new())
            .await
            .unwrap();
        client
            .put_object("celeborn/wd/app-1/1/keep-me", Bytes::from_static(b"alive"))
            .await
            .unwrap();

        // Orphaned multipart upload under expired shuffle 0.
        let orphan = client
            .new_multipart_upload_handler("celeborn/wd/app-1/0/orphan-part")
            .unwrap();
        orphan.start_upload().await.unwrap();

        // Head & ranged GET checks.
        let meta = client
            .head_object("celeborn/wd/app-1/0/0-0-0")
            .await
            .unwrap();
        assert_eq!(meta.size, 16);
        assert_eq!(
            client
                .get_object_range("celeborn/wd/app-1/0/0-0-0", 4, 6)
                .await
                .unwrap(),
            Bytes::from_static(b"456789")
        );
        assert_eq!(
            client
                .get_object_range("celeborn/wd/app-1/0/0-0-0", 12, 100)
                .await
                .unwrap(),
            Bytes::from_static(b"cdef")
        );
        assert_eq!(
            client
                .get_object_range("celeborn/wd/app-1/0/0-0-0", 16, 10)
                .await
                .unwrap(),
            Bytes::new()
        );
        assert_eq!(
            client
                .get_object_range("celeborn/wd/app-1/0/0-0-0", 0, 0)
                .await
                .unwrap(),
            Bytes::new()
        );
        assert!(client
            .get_object_range("celeborn/wd/app-1/0/missing", 0, 10)
            .await
            .unwrap_err()
            .is_not_found());

        // Paginated list & expiry cleanup of shuffle 0.
        let listed = client.list_objects("celeborn/wd/app-1/0/").await.unwrap();
        assert_eq!(listed.len(), 3);

        let stats = client.cleanup_shuffle("wd", "app-1", 0).await.unwrap();
        assert_eq!(stats.deleted_objects, 3);
        assert_eq!(stats.aborted_uploads, 1);

        assert!(client
            .list_objects("celeborn/wd/app-1/0/")
            .await
            .unwrap()
            .is_empty());
        assert!(server.state.lock().uploads.is_empty());
        // Shuffle 1 must remain intact.
        assert_eq!(
            client
                .get_object("celeborn/wd/app-1/1/keep-me")
                .await
                .unwrap(),
            Bytes::from_static(b"alive")
        );
    }

    #[tokio::test]
    async fn test_s3_client_from_celeborn_conf() {
        let server = MockS3Server::start().await;

        let empty_conf = CelebornConf::new();
        assert!(S3Client::from_celeborn_conf(&empty_conf).unwrap().is_none());

        let conf = CelebornConf::new();
        conf.set("celeborn.storage.availableTypes", "S3")
            .unwrap()
            .set("celeborn.storage.s3.dir", "s3a://garage-bucket/celeborn")
            .unwrap()
            .set("celeborn.storage.s3.endpoint.region", "garage")
            .unwrap()
            .set("celeborn.hadoop.fs.s3a.endpoint", &server.endpoint)
            .unwrap()
            .set("celeborn.hadoop.fs.s3a.path.style.access", "true")
            .unwrap()
            .set("celeborn.hadoop.fs.s3a.access.key", "GK123")
            .unwrap()
            .set("celeborn.hadoop.fs.s3a.secret.key", "secret123")
            .unwrap();

        let client = S3Client::from_celeborn_conf(&conf)
            .unwrap()
            .expect("S3 client enabled")
            .with_http_transport(server.transport());
        assert_eq!(client.bucket(), "garage-bucket");
        assert_eq!(client.prefix(), "celeborn");
        client
            .put_object(
                "s3a://garage-bucket/celeborn/test.bin",
                Bytes::from_static(b"hello-garage"),
            )
            .await
            .unwrap();
        assert_eq!(
            client
                .get_object("s3a://garage-bucket/celeborn/test.bin")
                .await
                .unwrap(),
            Bytes::from_static(b"hello-garage")
        );
    }

    // -----------------------------------------------------------------------
    // HDFS Adapter Tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_hdfs_path_normalization_and_range_clamping() {
        assert_eq!(
            normalize_hdfs_path("hdfs://namenode:9000/celeborn/app-1/0/0-0-0").unwrap(),
            "/celeborn/app-1/0/0-0-0"
        );
        assert_eq!(
            normalize_hdfs_path("hdfs://mycluster/celeborn///dir/").unwrap(),
            "/celeborn/dir"
        );
        assert_eq!(normalize_hdfs_path("/").unwrap(), "/");
        assert_eq!(normalize_hdfs_path("/a//b/").unwrap(), "/a/b");
        assert!(normalize_hdfs_path("s3a://bucket/key").is_err());
        assert!(normalize_hdfs_path("relative/path").is_err());
        assert!(normalize_hdfs_path("").is_err());

        // Safe range clamping guarantees FileReader::read_range can never panic.
        assert_eq!(clamp_read_range(100, 0, 0), None);
        assert_eq!(clamp_read_range(100, 100, 10), None);
        assert_eq!(clamp_read_range(100, 150, 10), None);
        assert_eq!(clamp_read_range(100, 10, 20), Some((10, 20)));
        assert_eq!(clamp_read_range(100, 90, 50), Some((90, 10)));
        assert_eq!(clamp_read_range(100, u64::MAX, 10), None);
    }

    #[test]
    fn test_hdfs_client_construction_from_celeborn_conf_single_and_ha() {
        let empty_conf = CelebornConf::new();
        assert!(HdfsClient::from_celeborn_conf(&empty_conf)
            .unwrap()
            .is_none());

        // Single NameNode.
        let single_conf = CelebornConf::new();
        single_conf
            .set("celeborn.storage.availableTypes", "HDFS")
            .unwrap()
            .set(
                "celeborn.storage.hdfs.dir",
                "hdfs://127.0.0.1:9000/celeborn",
            )
            .unwrap()
            .set("celeborn.hadoop.dfs.replication", "1")
            .unwrap();
        let client = HdfsClient::from_celeborn_conf(&single_conf)
            .unwrap()
            .expect("HDFS client enabled");
        assert_eq!(client.default_fs(), "hdfs://127.0.0.1:9000");
        assert_eq!(client.base_path(), "/celeborn");
        assert_eq!(client.config().replication, 1);
        assert_eq!(
            client.shuffle_dir("celeborn-worker/shuffle_data", "app-1", 42),
            "/celeborn/celeborn-worker/shuffle_data/app-1/42"
        );
        assert_eq!(
            client.resolve_path("app-1/0/0-0-0").unwrap(),
            "/celeborn/app-1/0/0-0-0"
        );
        assert_eq!(
            client
                .resolve_path("hdfs://127.0.0.1:9000/celeborn/app-1/0/0-0-0")
                .unwrap(),
            "/celeborn/app-1/0/0-0-0"
        );
        assert_eq!(
            client.to_full_uri("/celeborn/app-1/0/0-0-0").unwrap(),
            "hdfs://127.0.0.1:9000/celeborn/app-1/0/0-0-0"
        );

        // HA NameService.
        let ha_conf = CelebornConf::new();
        ha_conf
            .set("celeborn.storage.availableTypes", "HDFS")
            .unwrap()
            .set("celeborn.storage.hdfs.dir", "hdfs://mycluster/celeborn")
            .unwrap()
            .set("celeborn.hadoop.dfs.ha.namenodes.mycluster", "nn1,nn2")
            .unwrap()
            .set(
                "celeborn.hadoop.dfs.namenode.rpc-address.mycluster.nn1",
                "127.0.0.1:8020",
            )
            .unwrap()
            .set(
                "celeborn.hadoop.dfs.namenode.rpc-address.mycluster.nn2",
                "127.0.0.1:8021",
            )
            .unwrap();
        let ha_client = HdfsClient::from_celeborn_conf(&ha_conf)
            .unwrap()
            .expect("HA HDFS client enabled");
        assert_eq!(ha_client.default_fs(), "hdfs://mycluster");
        assert_eq!(ha_client.base_path(), "/celeborn");
    }

    #[test]
    fn test_hdfs_write_options_and_error_mapping() {
        let opts = HdfsWriteOptions::new()
            .block_size(128 * 1024 * 1024)
            .replication(2)
            .permission(0o640)
            .overwrite(true)
            .create_parent(true);
        let native = opts.to_native();
        assert_eq!(native.block_size, Some(128 * 1024 * 1024));
        assert_eq!(native.replication, Some(2));
        assert_eq!(native.permission, 0o640);
        assert!(native.overwrite);
        assert!(native.create_parent);

        let not_found: RemoteStorageError =
            hdfs_native::HdfsError::FileNotFound("/missing".to_string()).into();
        assert!(not_found.is_not_found());
        let exists: RemoteStorageError =
            hdfs_native::HdfsError::AlreadyExists("/dup".to_string()).into();
        assert!(matches!(exists, RemoteStorageError::AlreadyExists(_)));
        let timeout: RemoteStorageError =
            std::io::Error::new(std::io::ErrorKind::TimedOut, "timed out").into();
        assert!(timeout.is_retryable());
    }

    #[tokio::test]
    async fn test_working_dir_clean_check_ignores_subdirectories_for_hdfs_and_s3() {
        // 1. HDFS entries: empty or subdirectories-only are clean; direct regular files are dirty.
        assert!(hdfs_entries_working_dir_cleaned(&[]));
        let dir_only = vec![HdfsFileStatus {
            path: "/celeborn/celeborn-worker/shuffle_data/app-1".to_string(),
            length: 0,
            is_dir: true,
            permission: 0o755,
            owner: "celeborn".to_string(),
            group: "celeborn".to_string(),
            modification_time: 0,
            access_time: 0,
            replication: None,
            block_size: None,
        }];
        assert!(hdfs_entries_working_dir_cleaned(&dir_only));

        let with_direct_file = vec![
            dir_only[0].clone(),
            HdfsFileStatus {
                path: "/celeborn/celeborn-worker/shuffle_data/stray.tmp".to_string(),
                length: 12,
                is_dir: false,
                permission: 0o644,
                owner: "celeborn".to_string(),
                group: "celeborn".to_string(),
                modification_time: 0,
                access_time: 0,
                replication: Some(2),
                block_size: Some(128 * 1024 * 1024),
            },
        ];
        assert!(!hdfs_entries_working_dir_cleaned(&with_direct_file));

        // 2. S3 non-recursive check: nested app partition objects and dir markers are clean,
        // while direct objects under the working directory prefix are dirty.
        let server = MockS3Server::start().await;
        let client = S3Client::from_config(S3ClientConfig {
            dir: "s3a://test-bucket/celeborn".to_string(),
            bucket: "test-bucket".to_string(),
            prefix: "celeborn".to_string(),
            endpoint: Some(server.endpoint.clone()),
            region: "us-east-1".to_string(),
            access_key: Some("ak".to_string()),
            secret_key: Some("sk".to_string()),
            session_token: None,
            path_style_access: true,
            max_retries: 1,
            base_delay_ms: 5,
            max_backoff_ms: 20,
            properties: BTreeMap::new(),
        })
        .unwrap()
        .with_http_transport(server.transport());

        assert!(client
            .is_working_dir_cleaned("celeborn/celeborn-worker/shuffle_data")
            .await
            .unwrap());

        {
            let mut st = server.state.lock();
            st.objects.insert(
                "celeborn/celeborn-worker/shuffle_data/".to_string(),
                Vec::new(),
            );
            st.objects.insert(
                "celeborn/celeborn-worker/shuffle_data/app-1/0/0-0-0".to_string(),
                b"partition-bytes".to_vec(),
            );
            st.objects.insert(
                "celeborn/celeborn-worker/shuffle_data/app-1/0/0-0-0.success".to_string(),
                Vec::new(),
            );
        }
        assert!(client
            .is_working_dir_cleaned("celeborn/celeborn-worker/shuffle_data")
            .await
            .unwrap());

        server.state.lock().objects.insert(
            "celeborn/celeborn-worker/shuffle_data/stray.tmp".to_string(),
            b"stray".to_vec(),
        );
        assert!(!client
            .is_working_dir_cleaned("celeborn/celeborn-worker/shuffle_data")
            .await
            .unwrap());

        server
            .state
            .lock()
            .objects
            .remove("celeborn/celeborn-worker/shuffle_data/stray.tmp");
        assert!(client
            .is_working_dir_cleaned("celeborn/celeborn-worker/shuffle_data")
            .await
            .unwrap());
    }

    #[test]
    fn hdfs_client_binds_explicit_or_persistent_multi_thread_runtime() {
        let conf = CelebornConf::new();
        conf.set(
            "celeborn.storage.hdfs.dir",
            "hdfs://127.0.0.1:9000/celeborn",
        )
        .unwrap();

        // 1. Plain OS thread with no explicit handle -> persistent MultiThread fallback.
        let default_client = HdfsClient::from_celeborn_conf(&conf)
            .unwrap()
            .expect("HdfsClient");
        assert_eq!(
            default_client.io_runtime_handle().runtime_flavor(),
            tokio::runtime::RuntimeFlavor::MultiThread
        );

        // 2. Plain OS thread with explicit MultiThread handle -> binds that exact runtime.
        let mt_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let mt_handle = mt_rt.handle().clone();
        let explicit_client =
            HdfsClient::from_celeborn_conf_with_runtime(&conf, Some(mt_handle.clone()))
                .unwrap()
                .expect("HdfsClient with explicit runtime");
        assert_eq!(explicit_client.io_runtime_handle().id(), mt_handle.id());

        // 3. CurrentThread runtime with explicit MultiThread handle -> still prefers explicit MT.
        let ct_rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let conf_clone = conf.clone();
        let mt_handle_clone = mt_handle.clone();
        let (ct_explicit_id, ct_fallback_flavor, ct_fallback_id) = ct_rt.block_on(async move {
            let explicit =
                HdfsClient::from_celeborn_conf_with_runtime(&conf_clone, Some(mt_handle_clone))
                    .unwrap()
                    .unwrap();
            let fallback = HdfsClient::from_celeborn_conf(&conf_clone)
                .unwrap()
                .unwrap();
            (
                explicit.io_runtime_handle().id(),
                fallback.io_runtime_handle().runtime_flavor(),
                fallback.io_runtime_handle().id(),
            )
        });
        assert_eq!(ct_explicit_id, mt_handle.id());
        assert_eq!(
            ct_fallback_flavor,
            tokio::runtime::RuntimeFlavor::MultiThread
        );
        assert_eq!(ct_fallback_id, default_client.io_runtime_handle().id());
    }
}
