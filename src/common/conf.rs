//! `CelebornConf` loading, defaults, secret redaction, and worker configuration accessors.
//!
//! Mirrors Apache Celeborn 0.7.0 `org.apache.celeborn.common.CelebornConf` for the Worker
//! and all shared subsystems:
//! - Storage (MEMORY/SSD/HDD/HDFS/S3/OSS, working dirs, policies, flusher, writers, sorter,
//!   disk monitor, and crash recovery)
//! - Network, RPC, per-module transport fallbacks, TLS/SSL, SASL/Auth, and internal port
//! - Memory manager, read buffer dispatcher, and congestion control
//! - Graceful shutdown and worker decommission
//! - Worker HTTP/HTTPS server, authentication, and metrics (`celeborn.metrics.conf.*` wildcards)
//! - Properties-file loading (`celeborn-defaults.conf` and `--properties-file`), secret redaction,
//!   deprecated/alternative keys, and tolerating unknown or non-worker namespaces
//!   (`celeborn.master.*`, `celeborn.client.*`, `celeborn.hadoop.*`).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use crate::proto::domain::{StorageInfo, StorageType};
use dashmap::DashMap;
use regex::Regex;
use std::sync::LazyLock;
use tracing::{error, warn};

use crate::common::config_entry::{
    global_config_registry, parse_bool, parse_byte_string_as_bytes, parse_byte_string_as_gb,
    parse_byte_string_as_kb, parse_byte_string_as_mb, parse_number, parse_time_string_as_ms,
    parse_time_string_as_sec, ByteUnit, ConfigBuilder, ConfigEntry, ConfigEntryMeta,
    ConfigProvider, ConfigReader, EnvLookup, EnvProvider, NetworkConfigProvider,
    OptionalConfigEntry, SystemProvider, TimeUnit,
};
use crate::common::error::{CelebornError, Result, RpcTimeout};

// ---------------------------------------------------------------------------
// Constants & Enums
// ---------------------------------------------------------------------------

/// Replacement string used when redacting sensitive configuration values,
/// matching `Utils.REDACTION_REPLACEMENT_TEXT`.
pub const REDACTION_REPLACEMENT_TEXT: &str = "*********(redacted)";

/// Default regular expression identifying sensitive configuration keys or values,
/// matching `CelebornConf.SECRET_REDACTION_PATTERN`.
pub const DEFAULT_REDACTION_REGEX: &str = "(?i)secret|password|token|access[.]key";

/// Default maximum disk capacity assumed when `capacity=` is omitted in `celeborn.worker.storage.dirs` (1 PiB).
pub const DEFAULT_DISK_MAX_CAPACITY_BYTES: i64 = 1_i64 << 50;

/// Transport module names matching `org.apache.celeborn.common.protocol.TransportModuleConstants`.
pub mod transport_module {
    pub const PUSH_MODULE: &str = "push";
    pub const REPLICATE_MODULE: &str = "replicate";
    pub const FETCH_MODULE: &str = "fetch";
    pub const RPC_APP_MODULE: &str = "rpc_app";
    pub const RPC_SERVICE_MODULE: &str = "rpc_service";
    pub const RPC_LIFECYCLEMANAGER_MODULE: &str = "rpc_app_lifecyclemanager";
    pub const RPC_APP_CLIENT_MODULE: &str = "rpc_app_client";
    pub const RPC_MODULE: &str = "rpc";
    pub const DATA_MODULE: &str = "data";
}

/// Returns the parent transport module in the fallback hierarchy,
/// matching `CelebornConf.TRANSPORT_MODULE_FALLBACKS`.
pub fn transport_module_fallback(module: &str) -> Option<&'static str> {
    match module {
        transport_module::RPC_SERVICE_MODULE => Some(transport_module::RPC_MODULE),
        transport_module::RPC_APP_MODULE => Some(transport_module::RPC_MODULE),
        transport_module::RPC_LIFECYCLEMANAGER_MODULE => Some(transport_module::RPC_APP_MODULE),
        transport_module::RPC_APP_CLIENT_MODULE => Some(transport_module::RPC_APP_MODULE),
        "test_child_module" => Some("test_parent_module"),
        _ => None,
    }
}

/// Maps an internal transport module name to its user-exposed module name,
/// matching `CelebornConf.INTERNAL_TRANSPORT_MODULES`.
pub fn internal_transport_module_target(module: &str) -> Option<&'static str> {
    match module {
        transport_module::RPC_LIFECYCLEMANAGER_MODULE => Some(transport_module::RPC_APP_MODULE),
        transport_module::RPC_APP_CLIENT_MODULE => Some(transport_module::RPC_APP_MODULE),
        _ => None,
    }
}

/// Low-level I/O event loop mode matching `org.apache.celeborn.common.network.util.IOMode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum IoMode {
    Nio,
    Epoll,
    Kqueue,
}

impl IoMode {
    #[inline]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Nio => "NIO",
            Self::Epoll => "EPOLL",
            Self::Kqueue => "KQUEUE",
        }
    }

    /// Returns the platform-appropriate default I/O mode (`EPOLL` on Linux, `KQUEUE` on macOS/BSD,
    /// `NIO` elsewhere), matching `CelebornConf.networkIoMode()`.
    #[inline]
    pub const fn platform_default() -> Self {
        #[cfg(target_os = "linux")]
        {
            Self::Epoll
        }
        #[cfg(any(
            target_os = "macos",
            target_os = "freebsd",
            target_os = "openbsd",
            target_os = "netbsd",
            target_os = "dragonfly"
        ))]
        {
            Self::Kqueue
        }
        #[cfg(not(any(
            target_os = "linux",
            target_os = "macos",
            target_os = "freebsd",
            target_os = "openbsd",
            target_os = "netbsd",
            target_os = "dragonfly"
        )))]
        {
            Self::Nio
        }
    }
}

impl fmt::Display for IoMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl FromStr for IoMode {
    type Err = CelebornError;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_uppercase().as_str() {
            "NIO" => Ok(Self::Nio),
            "EPOLL" => Ok(Self::Epoll),
            "KQUEUE" => Ok(Self::Kqueue),
            _ => Err(CelebornError::invalid_config(format!(
                "Invalid IoMode: {s}"
            ))),
        }
    }
}

/// Netty memory allocator mode matching `org.apache.celeborn.common.network.util.NettyMemoryAllocatorType`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum NettyMemoryAllocatorType {
    #[default]
    Pooled,
    Unpooled,
    Adaptive,
}

impl NettyMemoryAllocatorType {
    #[inline]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Pooled => "POOLED",
            Self::Unpooled => "UNPOOLED",
            Self::Adaptive => "ADAPTIVE",
        }
    }
}

impl fmt::Display for NettyMemoryAllocatorType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl FromStr for NettyMemoryAllocatorType {
    type Err = CelebornError;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_uppercase().as_str() {
            "POOLED" => Ok(Self::Pooled),
            "UNPOOLED" => Ok(Self::Unpooled),
            "ADAPTIVE" => Ok(Self::Adaptive),
            _ => Err(CelebornError::invalid_config(format!(
                "Invalid NettyMemoryAllocatorType: {s}"
            ))),
        }
    }
}

/// Recovery DB delete failure handling policy matching
/// `celeborn.worker.graceful.shutdown.dbDeleteFailurePolicy`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum DbDeleteFailurePolicy {
    Throw,
    Exit,
    #[default]
    Ignore,
}

impl DbDeleteFailurePolicy {
    #[inline]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Throw => "THROW",
            Self::Exit => "EXIT",
            Self::Ignore => "IGNORE",
        }
    }
}

impl fmt::Display for DbDeleteFailurePolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl FromStr for DbDeleteFailurePolicy {
    type Err = CelebornError;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_uppercase().as_str() {
            "THROW" => Ok(Self::Throw),
            "EXIT" => Ok(Self::Exit),
            "IGNORE" => Ok(Self::Ignore),
            _ => Err(CelebornError::invalid_config(format!(
                "Invalid DbDeleteFailurePolicy: {s}"
            ))),
        }
    }
}

/// Compression type names accepted by `celeborn.worker.graceful.shutdown.recoverDb.rocksdb.*`,
/// matching `org.apache.celeborn.common.protocol.RocksDBCompressionType`.
pub const ROCKSDB_COMPRESSION_TYPES: [&str; 9] = [
    "NO_COMPRESSION",
    "SNAPPY_COMPRESSION",
    "ZLIB_COMPRESSION",
    "BZLIB2_COMPRESSION",
    "LZ4_COMPRESSION",
    "LZ4HC_COMPRESSION",
    "XPRESS_COMPRESSION",
    "ZSTD_COMPRESSION",
    "DISABLE_COMPRESSION_OPTION",
];

/// Parsed storage directory specification from `celeborn.worker.storage.dirs`,
/// matching the `(dir, maxCapacity, flushThread, diskType)` tuple of `CelebornConf.workerBaseDirs`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerBaseDir {
    pub dir: String,
    pub max_capacity_bytes: i64,
    pub flush_threads: i32,
    pub disk_type: StorageType,
}

impl WorkerBaseDir {
    /// Converts this entry into the `(dir, max_capacity_bytes, flush_threads, disk_type)` tuple.
    #[inline]
    pub fn into_tuple(self) -> (String, i64, i32, StorageType) {
        (
            self.dir,
            self.max_capacity_bytes,
            self.flush_threads,
            self.disk_type,
        )
    }
}

// ---------------------------------------------------------------------------
// Path, HostPort, and Key=Value Helpers (matching Utils.scala)
// ---------------------------------------------------------------------------

static HDFS_SCHEME_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[a-zA-Z0-9]+://").expect("valid hdfs scheme regex"));
static S3_PATH_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^s3a?://([a-z0-9][a-z0-9-]{1,61}[a-z0-9])(/.*)?$").expect("valid s3 regex")
});
static OSS_PATH_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^oss?://([a-z0-9][a-z0-9-]{1,61}[a-z0-9])(/.*)?$").expect("valid oss regex")
});
static METRICS_INSTANCE_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^(\*|[a-zA-Z]+)\.(.+)$").expect("valid metrics instance regex"));

/// Returns `true` if `path` matches Celeborn's compatible HDFS URI pattern
/// (`^(?!s3://)(?!s3a://)(?!oss://)[a-zA-Z0-9]+://.*`).
pub fn is_hdfs_path(path: &str) -> bool {
    !path.starts_with("s3://")
        && !path.starts_with("s3a://")
        && !path.starts_with("oss://")
        && HDFS_SCHEME_RE.is_match(path)
}

/// Returns `true` if `path` matches Celeborn's S3 URI pattern (`s3://` or `s3a://`).
pub fn is_s3_path(path: &str) -> bool {
    S3_PATH_RE.is_match(path)
}

/// Returns `true` if `path` matches Celeborn's OSS URI pattern (`os://` or `oss://`).
pub fn is_oss_path(path: &str) -> bool {
    OSS_PATH_RE.is_match(path)
}

/// Parses a `"key=value"` string, matching `Utils.parseKeyValuePair`.
pub fn parse_key_value_pair(pair: &str) -> Result<(String, String)> {
    let parts: Vec<&str> = pair.split('=').collect();
    if parts.len() != 2 {
        return Err(CelebornError::invalid_config(format!(
            "Illegal key=value pair: {pair}"
        )));
    }
    Ok((parts[0].trim().to_string(), parts[1].trim().to_string()))
}

/// Parses a `host:port` (including bracketed IPv6 `[::1]:9097`) string,
/// returning `(host, port)` with `port == 0` when omitted. Matches `Utils.parseHostPort`.
pub fn parse_host_port(host_port: &str) -> Result<(String, i32)> {
    let colon_count = host_port.bytes().filter(|&b| b == b':').count();
    if colon_count > 1 {
        if let Some(idx) = host_port.rfind("]:") {
            let host = host_port[..=idx].trim().to_string();
            let port_str = host_port[idx + 2..].trim();
            let port = if port_str.is_empty() {
                0
            } else {
                port_str.parse::<i32>().map_err(|_| {
                    CelebornError::invalid_config(format!("Invalid port in hostPort: {host_port}"))
                })?
            };
            return Ok((host, port));
        }
        return Ok((host_port.to_string(), 0));
    }

    if let Some(idx) = host_port.rfind(':') {
        let host = host_port[..idx].trim().to_string();
        let port_str = host_port[idx + 1..].trim();
        let port = if port_str.is_empty() {
            0
        } else {
            port_str.parse::<i32>().map_err(|_| {
                CelebornError::invalid_config(format!("Invalid port in hostPort: {host_port}"))
            })?
        };
        Ok((host, port))
    } else {
        Ok((host_port.to_string(), 0))
    }
}

fn temp_dir_string() -> String {
    let raw = std::env::temp_dir().to_string_lossy().into_owned();
    if raw.len() > 1 && raw.ends_with(std::path::MAIN_SEPARATOR) {
        raw[..raw.len() - 1].to_string()
    } else {
        raw
    }
}

fn available_parallelism_i32() -> i32 {
    std::thread::available_parallelism()
        .map(|n| n.get().min(i32::MAX as usize) as i32)
        .unwrap_or(1)
}

// ---------------------------------------------------------------------------
// Java `.properties` File Parser (celeborn-defaults.conf / --properties-file)
// ---------------------------------------------------------------------------

/// Trims leading and trailing control/space characters (`<= ' '`) except `\r` and `\n`,
/// matching `Utils.trimExceptCRLF`.
fn trim_except_crlf(s: &str) -> String {
    let bytes = s.as_bytes();
    let is_kept = |b: u8| b > b' ' || b == b'\r' || b == b'\n';
    let Some(start) = bytes.iter().position(|&b| is_kept(b)) else {
        return String::new();
    };
    let end = bytes.iter().rposition(|&b| is_kept(b)).unwrap_or(start);
    s[start..=end].to_string()
}

fn unescape_properties_segment(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('t') => out.push('\t'),
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some('f') => out.push('\u{000C}'),
            Some('u') => {
                let mut hex = String::with_capacity(4);
                for _ in 0..4 {
                    if let Some(&hc) = chars.peek() {
                        if hc.is_ascii_hexdigit() {
                            hex.push(chars.next().expect("peeked"));
                        } else {
                            break;
                        }
                    }
                }
                if hex.len() == 4 {
                    if let Ok(code) = u32::from_str_radix(&hex, 16) {
                        if let Some(decoded) = char::from_u32(code) {
                            out.push(decoded);
                            continue;
                        }
                    }
                }
                out.push_str("\\u");
                out.push_str(&hex);
            }
            Some(other) => out.push(other),
            None => {}
        }
    }
    out
}

fn count_trailing_backslashes(s: &str) -> usize {
    s.bytes().rev().take_while(|&b| b == b'\\').count()
}

/// Parses Java `.properties` formatted content (supporting `#`/`!` comments, `=`, `:`, and
/// whitespace key/value delimiters, `\` line continuations, and standard escape sequences).
///
/// Duplicate keys are deduplicated with last-write-wins semantics, matching
/// `Utils.getPropertiesFromFile` (`java.util.Properties.load` + `trimExceptCRLF`).
pub fn parse_properties_str(content: &str) -> Vec<(String, String)> {
    let mut logical_lines: Vec<String> = Vec::new();
    let mut current = String::new();
    let mut continuing = false;

    for raw_line in content.lines() {
        let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
        if continuing {
            let trimmed_start = line.trim_start_matches([' ', '\t', '\u{000C}']);
            if count_trailing_backslashes(trimmed_start) % 2 == 1 {
                current.push_str(&trimmed_start[..trimmed_start.len() - 1]);
            } else {
                current.push_str(trimmed_start);
                logical_lines.push(std::mem::take(&mut current));
                continuing = false;
            }
        } else {
            let trimmed_start = line.trim_start_matches([' ', '\t', '\u{000C}']);
            if trimmed_start.is_empty()
                || trimmed_start.starts_with('#')
                || trimmed_start.starts_with('!')
            {
                continue;
            }
            if count_trailing_backslashes(trimmed_start) % 2 == 1 {
                current.push_str(&trimmed_start[..trimmed_start.len() - 1]);
                continuing = true;
            } else {
                logical_lines.push(trimmed_start.to_string());
            }
        }
    }
    if continuing {
        logical_lines.push(current);
    }

    let mut result: Vec<(String, String)> = Vec::with_capacity(logical_lines.len());
    let mut key_indices: HashMap<String, usize> = HashMap::with_capacity(logical_lines.len());
    for line in logical_lines {
        let bytes = line.as_bytes();
        let mut i = 0;
        let mut escaped = false;
        while i < bytes.len() {
            let b = bytes[i];
            if escaped {
                escaped = false;
                i += 1;
                continue;
            }
            if b == b'\\' {
                escaped = true;
                i += 1;
                continue;
            }
            if matches!(b, b'=' | b':' | b' ' | b'\t' | 0x0C) {
                break;
            }
            i += 1;
        }

        let key = unescape_properties_segment(&line[..i]);
        let mut val_start = i;
        while val_start < bytes.len() && matches!(bytes[val_start], b' ' | b'\t' | 0x0C) {
            val_start += 1;
        }
        if val_start < bytes.len() && matches!(bytes[val_start], b'=' | b':') {
            val_start += 1;
            while val_start < bytes.len() && matches!(bytes[val_start], b' ' | b'\t' | 0x0C) {
                val_start += 1;
            }
        }
        let value = trim_except_crlf(&unescape_properties_segment(&line[val_start..]));
        if !key.is_empty() {
            if let Some(&idx) = key_indices.get(&key) {
                result[idx].1 = value;
            } else {
                key_indices.insert(key.clone(), result.len());
                result.push((key, value));
            }
        }
    }

    result
}

/// Loads all key-value pairs from a Java `.properties` file, matching `Utils.getPropertiesFromFile`.
pub fn load_properties_from_file(path: &Path) -> Result<Vec<(String, String)>> {
    if !path.exists() {
        return Err(CelebornError::invalid_config(format!(
            "Properties file {} does not exist",
            path.display()
        )));
    }
    if !path.is_file() {
        return Err(CelebornError::invalid_config(format!(
            "Properties file {} is not a normal file",
            path.display()
        )));
    }
    let content = fs::read_to_string(path).map_err(|e| {
        CelebornError::celeborn_with_source(
            format!(
                "Failed when loading Celeborn properties from {}",
                path.display()
            ),
            e,
        )
    })?;
    Ok(parse_properties_str(&content))
}

/// Locates the default `celeborn-defaults.conf` file via `CELEBORN_CONF_DIR` or `CELEBORN_HOME/conf`,
/// matching `Utils.getDefaultPropertiesFile`.
pub fn default_properties_file_with_env<F>(getenv: F) -> Option<PathBuf>
where
    F: Fn(&str) -> Option<String>,
{
    let conf_dir = getenv("CELEBORN_CONF_DIR").or_else(|| {
        getenv("CELEBORN_HOME")
            .map(|home| Path::new(&home).join("conf").to_string_lossy().into_owned())
    })?;
    let candidate = Path::new(&conf_dir).join("celeborn-defaults.conf");
    if candidate.is_file() {
        Some(candidate)
    } else {
        None
    }
}

/// Locates the default `celeborn-defaults.conf` using process environment variables.
pub fn default_properties_file() -> Option<PathBuf> {
    default_properties_file_with_env(|k| std::env::var(k).ok())
}

// ---------------------------------------------------------------------------
// Deprecation & Removal Metadata
// ---------------------------------------------------------------------------

/// Metadata for a deprecated key without an automatic replacement,
/// matching `CelebornConf.DeprecatedConfig`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeprecatedConfig {
    pub key: &'static str,
    pub version: &'static str,
    pub deprecation_message: &'static str,
}

/// Metadata for a removed configuration key, matching `CelebornConf.RemovedConfig`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemovedConfig {
    pub key: &'static str,
    pub version: &'static str,
    pub default_value: Option<&'static str>,
    pub comment: &'static str,
}

#[derive(Clone)]
struct AlternateConfig {
    key: String,
    version: String,
    translator: Option<crate::common::config_entry::AlternativeTranslator>,
}

static DEPRECATED_CONFIGS: LazyLock<HashMap<&'static str, DeprecatedConfig>> =
    LazyLock::new(|| {
        let items = [
            DeprecatedConfig {
                key: "celeborn.worker.storage.baseDir.prefix",
                version: "0.4.0",
                deprecation_message: "Please use celeborn.worker.storage.dirs",
            },
            DeprecatedConfig {
                key: "celeborn.worker.storage.baseDir.number",
                version: "0.4.0",
                deprecation_message: "Please use celeborn.worker.storage.dirs",
            },
            DeprecatedConfig {
                key: "celeborn.client.spark.shuffle.forceFallback.enabled",
                version: "0.5.0",
                deprecation_message: "Please use celeborn.client.spark.shuffle.fallback.policy",
            },
            DeprecatedConfig {
                key: "celeborn.shuffle.forceFallback.enabled",
                version: "0.5.0",
                deprecation_message: "Please use celeborn.client.spark.shuffle.fallback.policy",
            },
            DeprecatedConfig {
                key: "celeborn.worker.congestionControl.low.watermark",
                version: "0.6.0",
                deprecation_message:
                    "Please use celeborn.worker.congestionControl.diskBuffer.low.watermark",
            },
            DeprecatedConfig {
                key: "celeborn.worker.congestionControl.high.watermark",
                version: "0.6.0",
                deprecation_message:
                    "Please use celeborn.worker.congestionControl.diskBuffer.high.watermark",
            },
            DeprecatedConfig {
                key: "celeborn.quota.identity.provider",
                version: "0.6.0",
                deprecation_message: "Please use celeborn.identity.provider",
            },
            DeprecatedConfig {
                key: "celeborn.quota.identity.user-specific.tenant",
                version: "0.6.0",
                deprecation_message: "Please use celeborn.identity.user-specific.tenant",
            },
            DeprecatedConfig {
                key: "celeborn.quota.identity.user-specific.userName",
                version: "0.6.0",
                deprecation_message: "Please use celeborn.identity.user-specific.userName",
            },
        ];
        items.into_iter().map(|c| (c.key, c)).collect()
    });

static REMOVED_CONFIGS: LazyLock<HashMap<&'static str, RemovedConfig>> = LazyLock::new(|| {
    const MASTER_ENDPOINTS_TIPS: &str = "The behavior is controlled by `celeborn.master.endpoints` now, please check the documentation for details.";
    let items = [
        RemovedConfig {
            key: "rss.ha.master.hosts",
            version: "0.2.0",
            default_value: None,
            comment: MASTER_ENDPOINTS_TIPS,
        },
        RemovedConfig {
            key: "rss.ha.service.id",
            version: "0.2.0",
            default_value: Some("rss"),
            comment: "configuration key removed.",
        },
        RemovedConfig {
            key: "rss.ha.nodes.rss",
            version: "0.2.0",
            default_value: Some("1,2,3,"),
            comment: "configuration key removed.",
        },
    ];
    items.into_iter().map(|c| (c.key, c)).collect()
});

/// Returns the map of removed legacy configuration keys.
pub fn removed_configs() -> &'static HashMap<&'static str, RemovedConfig> {
    &REMOVED_CONFIGS
}

/// Returns the map of explicitly deprecated configuration keys.
pub fn deprecated_configs() -> &'static HashMap<&'static str, DeprecatedConfig> {
    &DEPRECATED_CONFIGS
}

// ---------------------------------------------------------------------------
// Configuration Entry Definitions
// ---------------------------------------------------------------------------

/// All typed [`ConfigEntry`] descriptors matching Apache Celeborn 0.7.0 `CelebornConf`.
pub mod entries {
    use super::*;

    fn build_conf(key: &str) -> ConfigBuilder {
        ConfigBuilder::new(key).register_global()
    }

    // ---- Network & RPC ----

    pub static NETWORK_BIND_PREFER_IP: LazyLock<Arc<ConfigEntry<bool>>> = LazyLock::new(|| {
        Arc::new(
            build_conf("celeborn.network.bind.preferIpAddress")
                .categories(["network"])
                .version("0.3.0")
                .doc("When true, prefer to use IP address, otherwise FQDN.")
                .boolean_conf()
                .create_with_default(true),
        )
    });

    pub static NETWORK_ADVERTISE_PREFER_IP: LazyLock<ConfigEntry<bool>> = LazyLock::new(|| {
        build_conf("celeborn.network.advertise.preferIpAddress")
            .categories(["network"])
            .version("0.6.0")
            .doc("When true, prefer to use IP address, otherwise FQDN for advertise address.")
            .fallback_conf(Arc::clone(&NETWORK_BIND_PREFER_IP))
    });

    pub static NETWORK_WILDCARD_ADDRESS_BIND: LazyLock<ConfigEntry<bool>> = LazyLock::new(|| {
        build_conf("celeborn.network.bind.wildcardAddress")
            .categories(["network"])
            .version("0.6.0")
            .doc("When true, bind to wildcard address (0.0.0.0 / ::).")
            .boolean_conf()
            .create_with_default(false)
    });

    pub static NETWORK_TIMEOUT: LazyLock<Arc<ConfigEntry<i64>>> = LazyLock::new(|| {
        Arc::new(
            build_conf("celeborn.network.timeout")
                .categories(["network"])
                .version("0.2.0")
                .doc("Default timeout for network operations.")
                .time_conf(TimeUnit::Milliseconds)
                .create_with_default_string("240s"),
        )
    });

    pub static NETWORK_CONNECT_TIMEOUT: LazyLock<Arc<ConfigEntry<i64>>> = LazyLock::new(|| {
        Arc::new(
            build_conf("celeborn.network.connect.timeout")
                .categories(["network"])
                .version("0.2.0")
                .doc("Default socket connect timeout.")
                .time_conf(TimeUnit::Milliseconds)
                .create_with_default_string("10s"),
        )
    });

    pub static NETWORK_MEMORY_ALLOCATOR_ALLOW_CACHE: LazyLock<ConfigEntry<bool>> =
        LazyLock::new(|| {
            build_conf("celeborn.network.memory.allocator.allowCache")
                .categories(["network"])
                .internal()
                .version("0.3.1")
                .doc("When false, globally disable thread-local cache in shared allocator.")
                .boolean_conf()
                .create_with_default(false)
        });

    pub static NETWORK_MEMORY_ALLOCATOR_TYPE: LazyLock<ConfigEntry<String>> = LazyLock::new(|| {
        build_conf("celeborn.network.memory.allocator.type")
            .categories(["network"])
            .internal()
            .version("0.7.0")
            .doc("Specifies memory allocator type: POOLED, UNPOOLED, or ADAPTIVE.")
            .string_conf()
            .transform(|s| s.to_ascii_uppercase())
            .check_values([
                NettyMemoryAllocatorType::Pooled.name().to_string(),
                NettyMemoryAllocatorType::Unpooled.name().to_string(),
                NettyMemoryAllocatorType::Adaptive.name().to_string(),
            ])
            .create_with_default(NettyMemoryAllocatorType::Pooled.name().to_string())
    });

    pub static NETWORK_MEMORY_ALLOCATOR_SHARE: LazyLock<ConfigEntry<bool>> = LazyLock::new(|| {
        build_conf("celeborn.network.memory.allocator.share")
            .categories(["network"])
            .internal()
            .version("0.3.0")
            .doc("Whether to share memory allocator.")
            .boolean_conf()
            .create_with_default(true)
    });

    pub static NETWORK_MEMORY_ALLOCATOR_ARENAS: LazyLock<OptionalConfigEntry<i32>> =
        LazyLock::new(|| {
            build_conf("celeborn.network.memory.allocator.numArenas")
                .categories(["network"])
                .version("0.3.0")
                .doc("Number of arenas for pooled memory allocator.")
                .int_conf()
                .create_optional()
        });

    pub static NETWORK_MEMORY_ALLOCATOR_VERBOSE_METRIC: LazyLock<ConfigEntry<bool>> =
        LazyLock::new(|| {
            build_conf("celeborn.network.memory.allocator.verbose.metric")
                .categories(["network"])
                .version("0.3.0")
                .doc("Whether to enable verbose metric for pooled allocator.")
                .boolean_conf()
                .create_with_default(false)
        });

    pub static PORT_MAX_RETRY: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.port.maxRetries")
            .categories(["network"])
            .version("0.2.0")
            .doc("When port is occupied, max retry times.")
            .int_conf()
            .create_with_default(16)
    });

    pub static RPC_IO_THREADS: LazyLock<OptionalConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.rpc.io.threads")
            .categories(["network"])
            .version("0.2.0")
            .doc("IO thread number of NettyRpcEnv to handle RPC requests.")
            .int_conf()
            .create_optional()
    });

    pub static RPC_CONNECT_THREADS: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.rpc.connect.threads")
            .categories(["network"])
            .version("0.2.0")
            .int_conf()
            .create_with_default(64)
    });

    pub static RPC_LOOKUP_TIMEOUT: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.rpc.lookupTimeout")
            .categories(["network"])
            .version("0.2.0")
            .doc("Timeout for RPC lookup operations.")
            .time_conf(TimeUnit::Milliseconds)
            .create_with_default_string("30s")
    });

    pub static RPC_ASK_TIMEOUT: LazyLock<Arc<ConfigEntry<i64>>> = LazyLock::new(|| {
        Arc::new(
            build_conf("celeborn.rpc.askTimeout")
                .categories(["network"])
                .version("0.2.0")
                .doc("Timeout for RPC ask operations.")
                .time_conf(TimeUnit::Milliseconds)
                .create_with_default_string("60s"),
        )
    });

    pub static RPC_RETRY_WAIT: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.rpc.retryWait")
            .categories(["network"])
            .version("0.5.4")
            .doc("Time to wait before next retry on RpcTimeoutException.")
            .time_conf(TimeUnit::Milliseconds)
            .create_with_default_string("1s")
    });

    pub static RPC_DISPATCHER_THREADS: LazyLock<Arc<ConfigEntry<i32>>> = LazyLock::new(|| {
        Arc::new(
            build_conf("celeborn.rpc.dispatcher.threads")
                .with_alternative("celeborn.rpc.dispatcher.numThreads")
                .categories(["network"])
                .version("0.3.0")
                .doc("Threads number of message dispatcher event loop. Default 0 means available cores.")
                .int_conf()
                .create_with_default(0),
        )
    });

    pub static RPC_INBOX_CAPACITY: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.rpc.inbox.capacity")
            .categories(["network"])
            .version("0.5.0")
            .doc("Size of the in-memory bounded inbox capacity (0 means unbounded).")
            .int_conf()
            .check_value(
                |&v| v >= 0,
                "the capacity of inbox must be no less than 0, 0 means no limitation",
            )
            .create_with_default(0)
    });

    pub static RPC_ROLE_DISPATCHER_THREADS: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.<role>.rpc.dispatcher.threads")
            .categories(["network"])
            .doc("Threads number of message dispatcher event loop for roles.")
            .fallback_conf(Arc::clone(&RPC_DISPATCHER_THREADS))
    });

    pub static RPC_SLOW_THRESHOLD: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.rpc.slow.threshold")
            .categories(["network"])
            .version("0.6.0")
            .doc("Threshold for RPC framework to log slow RPC.")
            .time_conf(TimeUnit::Nanoseconds)
            .create_with_default_string("1s")
    });

    pub static RPC_SLOW_INTERVAL: LazyLock<OptionalConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.rpc.slow.interval")
            .categories(["network"])
            .version("0.6.0")
            .doc("Min interval (ms) for RPC framework to log slow RPC.")
            .time_conf(TimeUnit::Milliseconds)
            .create_optional()
    });

    pub static RPC_SUMMARY_DUMP_INTERVAL: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.rpc.dump.interval")
            .categories(["network"])
            .version("0.6.0")
            .doc("Min interval (ms) for RPC framework to dump performance summary.")
            .time_conf(TimeUnit::Milliseconds)
            .create_with_default_string("60s")
    });

    pub static ENDPOINT_VERIFIER_SEPARATE_ENABLED: LazyLock<ConfigEntry<bool>> =
        LazyLock::new(|| {
            build_conf("celeborn.rpc.RpcEndpointVerifier.separate.enabled")
            .categories(["network"])
            .version("0.7.0")
            .doc("Whether to enable dispatcher to process RpcEndpointVerifier requests separately.")
            .boolean_conf()
            .create_with_default(true)
        });

    pub static MAX_DEFAULT_NETTY_THREADS: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.io.maxDefaultNettyThreads")
            .categories(["network"])
            .version("0.3.2")
            .doc("Max default netty threads.")
            .int_conf()
            .create_with_default(64)
    });

    pub static MAX_CHUNKS_BEING_TRANSFERRED: LazyLock<OptionalConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.shuffle.io.maxChunksBeingTransferred")
                .categories(["network"])
                .version("0.2.0")
                .doc("Max number of chunks allowed to be transferred simultaneously.")
                .long_conf()
                .create_optional()
        });

    // ---- Per-module Transport Configs ----

    pub static NETWORK_IO_MODE: LazyLock<OptionalConfigEntry<String>> = LazyLock::new(|| {
        build_conf("celeborn.<module>.io.mode")
            .categories(["network"])
            .doc("EventLoop backend: NIO, EPOLL, KQUEUE.")
            .string_conf()
            .transform(|s| s.to_ascii_uppercase())
            .check_values([
                IoMode::Nio.name().to_string(),
                IoMode::Epoll.name().to_string(),
                IoMode::Kqueue.name().to_string(),
            ])
            .create_optional()
    });

    pub static NETWORK_IO_PREFER_DIRECT_BUFS: LazyLock<ConfigEntry<bool>> = LazyLock::new(|| {
        build_conf("celeborn.<module>.io.preferDirectBufs")
            .categories(["network"])
            .doc("Whether to prefer off-heap byte buffers.")
            .boolean_conf()
            .create_with_default(true)
    });

    pub static NETWORK_IO_CONNECT_TIMEOUT: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.<module>.io.connectTimeout")
            .categories(["network"])
            .doc("Socket connect timeout.")
            .fallback_conf(Arc::clone(&NETWORK_CONNECT_TIMEOUT))
    });

    pub static NETWORK_IO_CONNECTION_TIMEOUT: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.<module>.io.connectionTimeout")
            .categories(["network"])
            .doc("Connection active timeout.")
            .fallback_conf(Arc::clone(&NETWORK_TIMEOUT))
    });

    pub static NETWORK_IO_NUM_CONNECTIONS_PER_PEER: LazyLock<ConfigEntry<i32>> =
        LazyLock::new(|| {
            build_conf("celeborn.<module>.io.numConnectionsPerPeer")
                .categories(["network"])
                .doc("Number of concurrent connections between two nodes.")
                .int_conf()
                .create_with_default(1)
        });

    pub static NETWORK_IO_BACKLOG: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.<module>.io.backLog")
            .categories(["network"])
            .doc("Requested maximum length of incoming connection queue.")
            .int_conf()
            .create_with_default(0)
    });

    pub static NETWORK_IO_THREADS: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.<module>.io.threads")
            .categories(["network"])
            .doc("Default number of threads used in server and client thread pool.")
            .int_conf()
            .create_with_default(8)
    });

    pub static NETWORK_IO_SERVER_THREADS: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.<module>.io.serverThreads")
            .categories(["network"])
            .doc("Number of threads used in server thread pool (0 = 2x cores).")
            .int_conf()
            .create_with_default(0)
    });

    pub static NETWORK_IO_CLIENT_THREADS: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.<module>.io.clientThreads")
            .categories(["network"])
            .doc("Number of threads used in client thread pool (0 = 2x cores).")
            .int_conf()
            .create_with_default(0)
    });

    pub static NETWORK_IO_CLIENT_CONFLICT_AVOID_CHOOSER_ENABLE: LazyLock<ConfigEntry<bool>> =
        LazyLock::new(|| {
            build_conf("celeborn.<module>.io.conflictAvoidChooser.enable")
                .categories(["network"])
                .version("0.5.4")
                .doc("Whether to use conflict-avoid event executor chooser.")
                .boolean_conf()
                .create_with_default(false)
        });

    pub static NETWORK_IO_RECEIVE_BUFFER: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.<module>.io.receiveBuffer")
            .categories(["network"])
            .version("0.2.0")
            .doc("Receive buffer size (SO_RCVBUF).")
            .bytes_conf(ByteUnit::Byte)
            .create_with_default(0)
    });

    pub static NETWORK_IO_SEND_BUFFER: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.<module>.io.sendBuffer")
            .categories(["network"])
            .version("0.2.0")
            .doc("Send buffer size (SO_SNDBUF).")
            .bytes_conf(ByteUnit::Byte)
            .create_with_default(0)
    });

    pub static NETWORK_IO_MAX_RETRIES: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.<module>.io.maxRetries")
            .categories(["network"])
            .doc("Max number of IO retries per request.")
            .int_conf()
            .create_with_default(3)
    });

    pub static NETWORK_IO_RETRY_WAIT: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.<module>.io.retryWait")
            .categories(["network"])
            .version("0.2.0")
            .doc("Time to wait before retrying after an IO error.")
            .time_conf(TimeUnit::Milliseconds)
            .create_with_default_string("5s")
    });

    pub static NETWORK_IO_LAZY_FD: LazyLock<ConfigEntry<bool>> = LazyLock::new(|| {
        build_conf("celeborn.<module>.io.lazyFD")
            .categories(["network"])
            .doc("Whether to initialize file descriptors lazily.")
            .boolean_conf()
            .create_with_default(true)
    });

    pub static NETWORK_IO_STORAGE_MEMORY_MAP_THRESHOLD: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.<module>.storage.memoryMapThreshold")
                .with_alternative("celeborn.storage.memoryMapThreshold")
                .categories(["network"])
                .internal()
                .version("0.3.0")
                .doc("Minimum block size threshold for memory mapping.")
                .bytes_conf(ByteUnit::Byte)
                .create_with_default_string("2m")
        });

    pub static NETWORK_IO_SASL_TIMEOUT: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.<module>.io.saslTimeout")
            .categories(["network"])
            .version("0.5.0")
            .doc("Timeout for a single round trip of SASL auth message exchange.")
            .time_conf(TimeUnit::Milliseconds)
            .create_with_default_string("30s")
    });

    pub static PUSH_TIMEOUT_CHECK_INTERVAL: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.<module>.push.timeoutCheck.interval")
            .categories(["network"])
            .version("0.3.0")
            .doc("Interval for checking push data timeout.")
            .time_conf(TimeUnit::Milliseconds)
            .create_with_default_string("5s")
    });

    pub static PUSH_TIMEOUT_CHECK_THREADS: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.<module>.push.timeoutCheck.threads")
            .categories(["network"])
            .version("0.3.0")
            .doc("Threads num for checking push data timeout.")
            .int_conf()
            .create_with_default(4)
    });

    pub static FETCH_TIMEOUT_CHECK_INTERVAL: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.<module>.fetch.timeoutCheck.interval")
            .categories(["network"])
            .version("0.3.0")
            .doc("Interval for checking fetch data timeout.")
            .time_conf(TimeUnit::Milliseconds)
            .create_with_default_string("5s")
    });

    pub static FETCH_TIMEOUT_CHECK_THREADS: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.<module>.fetch.timeoutCheck.threads")
            .categories(["network"])
            .version("0.3.0")
            .doc("Threads num for checking fetch data timeout.")
            .int_conf()
            .create_with_default(4)
    });

    pub static CHANNEL_HEARTBEAT_INTERVAL: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.<module>.heartbeat.interval")
            .with_alternative("celeborn.client.heartbeat.interval")
            .categories(["network"])
            .version("0.3.0")
            .doc("Heartbeat interval between worker and client.")
            .time_conf(TimeUnit::Milliseconds)
            .create_with_default_string("60s")
    });

    // ---- TLS / SSL ----

    pub static SSL_ENABLED: LazyLock<ConfigEntry<bool>> = LazyLock::new(|| {
        build_conf("celeborn.ssl.<module>.enabled")
            .categories(["network", "ssl"])
            .version("0.5.0")
            .doc("Enables SSL/TLS for securing wire traffic.")
            .boolean_conf()
            .create_with_default(false)
    });

    pub static SSL_PROTOCOL: LazyLock<ConfigEntry<String>> = LazyLock::new(|| {
        build_conf("celeborn.ssl.<module>.protocol")
            .categories(["network", "ssl"])
            .version("0.5.0")
            .doc("TLS protocol to use (default TLSv1.2).")
            .string_conf()
            .create_with_default("TLSv1.2".to_string())
    });

    pub static SSL_ENABLED_CIPHERS: LazyLock<OptionalConfigEntry<String>> = LazyLock::new(|| {
        build_conf("celeborn.ssl.<module>.enabledAlgorithms")
            .categories(["network", "ssl"])
            .version("0.5.0")
            .doc("Comma-separated list of enabled TLS cipher suites.")
            .string_conf()
            .create_optional()
    });

    pub static SSL_KEY_STORE: LazyLock<OptionalConfigEntry<String>> = LazyLock::new(|| {
        build_conf("celeborn.ssl.<module>.keyStore")
            .categories(["network", "ssl"])
            .version("0.5.0")
            .doc("Path to the TLS key store file.")
            .string_conf()
            .create_optional()
    });

    pub static SSL_KEY_STORE_PASSWORD: LazyLock<OptionalConfigEntry<String>> =
        LazyLock::new(|| {
            build_conf("celeborn.ssl.<module>.keyStorePassword")
                .categories(["network", "ssl"])
                .version("0.5.0")
                .doc("Password for the TLS key store.")
                .string_conf()
                .create_optional()
        });

    pub static SSL_TRUST_STORE: LazyLock<OptionalConfigEntry<String>> = LazyLock::new(|| {
        build_conf("celeborn.ssl.<module>.trustStore")
            .categories(["network", "ssl"])
            .version("0.5.0")
            .doc("Path to the TLS trust store file.")
            .string_conf()
            .create_optional()
    });

    pub static SSL_TRUST_STORE_PASSWORD: LazyLock<OptionalConfigEntry<String>> =
        LazyLock::new(|| {
            build_conf("celeborn.ssl.<module>.trustStorePassword")
                .categories(["network", "ssl"])
                .version("0.5.0")
                .doc("Password for the TLS trust store.")
                .string_conf()
                .create_optional()
        });

    pub static SSL_TRUST_STORE_RELOADING_ENABLED: LazyLock<ConfigEntry<bool>> =
        LazyLock::new(|| {
            build_conf("celeborn.ssl.<module>.trustStoreReloadingEnabled")
                .categories(["network", "ssl"])
                .version("0.5.0")
                .doc("Whether the trust store should be reloaded periodically.")
                .boolean_conf()
                .create_with_default(false)
        });

    pub static SSL_TRUST_STORE_RELOAD_INTERVAL_MS: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.ssl.<module>.trustStoreReloadIntervalMs")
                .categories(["network", "ssl"])
                .version("0.5.0")
                .doc("Interval at which the trust store should be reloaded (ms).")
                .time_conf(TimeUnit::Milliseconds)
                .check_value(
                    |&p| p > 0 && p <= i64::from(i32::MAX),
                    format!(
                        "Invalid trustStoreReloadIntervalMs, must be a positive number up to {}",
                        i32::MAX
                    ),
                )
                .create_with_default_string("10s")
        });

    pub static MAX_SSL_ENCRYPTED_BLOCK_SIZE: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.ssl.<module>.maxEncryptedBlockSize")
            .categories(["network", "ssl"])
            .version("0.5.0")
            .internal()
            .doc("Max size when chunking the stream with SSL.")
            .bytes_conf(ByteUnit::Byte)
            .check_value(
                |&p| p > 0 && p <= i64::from(i32::MAX),
                format!(
                    "Invalid maxEncryptedBlockSize, must be a positive number up to {}",
                    i32::MAX
                ),
            )
            .create_with_default_string("64k")
    });

    pub static AUTO_SSL_ENABLED: LazyLock<ConfigEntry<bool>> = LazyLock::new(|| {
        build_conf("celeborn.ssl.<module>.autoSslEnabled")
            .categories(["network", "ssl"])
            .version("0.5.0")
            .internal()
            .doc("Enable auto SSL for encrypted communication.")
            .boolean_conf()
            .create_with_default(false)
    });

    pub static SSL_HANDSHAKE_TIMEOUT_MS: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.ssl.<module>.sslHandshakeTimeoutMs")
            .categories(["network", "ssl"])
            .version("0.5.4")
            .doc("Timeout for the SSL handshake (ms).")
            .time_conf(TimeUnit::Milliseconds)
            .check_value(
                |&p| p > 0 && p <= i64::from(i32::MAX),
                format!(
                    "Invalid sslHandshakeTimeoutMs, must be a positive number up to {}",
                    i32::MAX
                ),
            )
            .create_with_default_string("10s")
    });

    // ---- Auth, Internal Port, Serializer Security ----

    pub static INTERNAL_PORT_ENABLED: LazyLock<ConfigEntry<bool>> = LazyLock::new(|| {
        build_conf("celeborn.internal.port.enabled")
            .categories(["master", "worker"])
            .version("0.5.0")
            .doc("Whether to create an internal port on Masters/Workers for inter-service RPC.")
            .boolean_conf()
            .create_with_default(false)
    });

    pub static AUTH_ENABLED: LazyLock<ConfigEntry<bool>> = LazyLock::new(|| {
        build_conf("celeborn.auth.enabled")
            .categories(["auth"])
            .version("0.5.0")
            .doc("Whether to enable SASL authentication (requires celeborn.internal.port.enabled).")
            .boolean_conf()
            .create_with_default(false)
    });

    pub static WORKER_APPLICATION_REGISTRY_CACHE_SIZE: LazyLock<ConfigEntry<i32>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.applicationRegistry.cache.size")
                .categories(["worker", "auth"])
                .version("0.5.0")
                .doc("Cache size of the application registry on Workers.")
                .int_conf()
                .create_with_default(10000)
        });

    pub static MASTER_INTERNAL_ENDPOINTS: LazyLock<ConfigEntry<Vec<String>>> =
        LazyLock::new(|| {
            build_conf("celeborn.master.internal.endpoints")
                .categories(["worker"])
                .version("0.5.0")
                .doc("Internal endpoints of master nodes for celeborn workers to connect.")
                .string_conf()
                .into_sequence()
                .check_value(
                    |endpoints| endpoints.iter().all(|ep| parse_host_port(ep).is_ok()),
                    "Allowed pattern is: `<host1>:<port1>[,<host2>:<port2>]*`",
                )
                .create_with_default_string("<localhost>:8097")
        });

    pub static WORKER_INTERNAL_PORT: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.worker.internal.port")
            .categories(["worker"])
            .version("0.5.0")
            .doc("Internal server port on the Worker where the master nodes connect.")
            .int_conf()
            .create_with_default(0)
    });

    pub static SERIALIZER_DESERIALIZATION_FILTER_ENABLED: LazyLock<ConfigEntry<bool>> =
        LazyLock::new(|| {
            build_conf("celeborn.serializer.deserialization.filter.enabled")
                .categories(["security"])
                .version("0.7.0")
                .doc("Whether to enable deserialization filter.")
                .boolean_conf()
                .create_with_default(true)
        });

    pub static SERIALIZER_DESERIALIZATION_FILTER_ALLOWED_PACKAGES: LazyLock<ConfigEntry<String>> =
        LazyLock::new(|| {
            build_conf("celeborn.serializer.deserialization.filter.allowedPackages")
                .categories(["security"])
                .version("0.7.0")
                .doc("Comma-separated list of package prefixes allowed for deserialization.")
                .string_conf()
                .create_with_default(
                    "java.,scala.,org.apache.celeborn.,com.google.protobuf.,[".to_string(),
                )
        });

    pub static SERIALIZER_DESERIALIZATION_FILTER_MAX_DEPTH: LazyLock<ConfigEntry<i32>> =
        LazyLock::new(|| {
            build_conf("celeborn.serializer.deserialization.filter.maxDepth")
                .categories(["security"])
                .version("0.7.0")
                .doc("Maximum depth of object graph allowed during deserialization.")
                .int_conf()
                .check_value(|&v| v > 0, "maxDepth must be positive")
                .create_with_default(100)
        });

    pub static SERIALIZER_DESERIALIZATION_FILTER_MAX_ARRAY_LENGTH: LazyLock<ConfigEntry<i32>> =
        LazyLock::new(|| {
            build_conf("celeborn.serializer.deserialization.filter.maxArrayLength")
                .categories(["security"])
                .version("0.7.0")
                .doc("Maximum array length allowed during deserialization.")
                .int_conf()
                .check_value(|&v| v > 0, "maxArrayLength must be positive")
                .create_with_default(10000)
        });

    pub static SERIALIZER_DESERIALIZATION_FILTER_MAX_REFERENCES: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.serializer.deserialization.filter.maxReferences")
                .categories(["security"])
                .version("0.7.0")
                .doc("Maximum number of object references allowed during deserialization.")
                .long_conf()
                .check_value(|&v| v > 0, "maxReferences must be positive")
                .create_with_default(100000)
        });

    pub static SERIALIZER_DESERIALIZATION_FILTER_MAX_STREAM_BYTES: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.serializer.deserialization.filter.maxStreamBytes")
                .categories(["security"])
                .version("0.7.0")
                .doc("Maximum number of bytes allowed in deserialization stream.")
                .long_conf()
                .check_value(|&v| v > 0, "maxStreamBytes must be positive")
                .create_with_default(100_000_000)
        });

    // ---- Master Endpoints & Cluster ----

    pub static CLUSTER_NAME: LazyLock<ConfigEntry<String>> = LazyLock::new(|| {
        build_conf("celeborn.cluster.name")
            .categories(["master", "worker"])
            .version("0.5.0")
            .doc("Celeborn cluster name.")
            .string_conf()
            .create_with_default_string("default")
    });

    pub static MASTER_ENDPOINTS_RESOLVER: LazyLock<ConfigEntry<String>> = LazyLock::new(|| {
        build_conf("celeborn.master.endpoints.resolver")
            .categories(["client", "worker"])
            .version("0.5.2")
            .doc("Resolver class for discovering and updating master endpoints.")
            .string_conf()
            .create_with_default(
                "org.apache.celeborn.common.client.StaticMasterEndpointResolver".to_string(),
            )
    });

    pub static MASTER_HOST: LazyLock<ConfigEntry<String>> = LazyLock::new(|| {
        build_conf("celeborn.master.host")
            .categories(["master"])
            .version("0.2.0")
            .doc("Hostname for master to bind.")
            .string_conf()
            .create_with_default("<localhost>".to_string())
    });

    pub static MASTER_ENDPOINTS: LazyLock<ConfigEntry<Vec<String>>> = LazyLock::new(|| {
        build_conf("celeborn.master.endpoints")
            .categories(["client", "worker"])
            .version("0.2.0")
            .doc("Endpoints of master nodes.")
            .string_conf()
            .into_sequence()
            .create_with_default_string("<localhost>:9097")
    });

    pub static MASTER_CLIENT_RPC_ASK_TIMEOUT: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.masterClient.rpc.askTimeout")
            .with_alternative("celeborn.rpc.haClient.askTimeout")
            .internal()
            .categories(["client", "worker"])
            .version("0.3.0")
            .doc("Timeout for HA client RPC ask operations.")
            .fallback_conf(Arc::clone(&RPC_ASK_TIMEOUT))
    });

    pub static MASTER_CLIENT_MAX_RETRIES: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.masterClient.maxRetries")
            .with_alternative("celeborn.client.maxRetries")
            .internal()
            .categories(["client", "worker"])
            .version("0.3.0")
            .doc("Max retry times for connecting master endpoint.")
            .int_conf()
            .create_with_default(15)
    });

    pub static HA_ENABLED: LazyLock<ConfigEntry<bool>> = LazyLock::new(|| {
        build_conf("celeborn.master.ha.enabled")
            .with_alternative("celeborn.ha.enabled")
            .categories(["ha"])
            .version("0.3.0")
            .doc("When true, master nodes run in Raft HA cluster mode.")
            .boolean_conf()
            .create_with_default(false)
    });

    pub static WORKER_HEARTBEAT_TIMEOUT: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.master.heartbeat.worker.timeout")
            .with_alternative("celeborn.worker.heartbeat.timeout")
            .categories(["master"])
            .version("0.3.0")
            .doc("Worker heartbeat timeout.")
            .time_conf(TimeUnit::Milliseconds)
            .create_with_default_string("120s")
    });

    pub static APPLICATION_HEARTBEAT_TIMEOUT: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.master.heartbeat.application.timeout")
            .with_alternative("celeborn.application.heartbeat.timeout")
            .categories(["master"])
            .version("0.3.0")
            .doc("Application heartbeat timeout.")
            .time_conf(TimeUnit::Milliseconds)
            .create_with_default_string("300s")
    });

    pub static DFS_EXPIRE_DIRS_TIMEOUT: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.master.dfs.expireDirs.timeout")
            .categories(["master"])
            .version("0.6.0")
            .doc("Timeout for expired dirs to be deleted on DFS.")
            .time_conf(TimeUnit::Milliseconds)
            .create_with_default_string("1h")
    });

    pub static WORKER_UNAVAILABLE_INFO_EXPIRE_TIMEOUT: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.master.workerUnavailableInfo.expireTimeout")
                .categories(["master"])
                .version("0.3.1")
                .doc("Worker unavailable info retention period (-1 disables expiration).")
                .time_conf(TimeUnit::Milliseconds)
                .create_with_default_string("1800s")
        });

    pub static ESTIMATED_PARTITION_SIZE_INITIAL_SIZE: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.master.estimatedPartitionSize.initialSize")
                .with_alternative("celeborn.shuffle.initialEstimatedPartitionSize")
                .categories(["master"])
                .version("0.3.0")
                .doc("Initial partition size for estimation.")
                .bytes_conf(ByteUnit::Byte)
                .create_with_default_string("64mb")
        });

    pub static ESTIMATED_PARTITION_SIZE_MAX_SIZE: LazyLock<OptionalConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.master.estimatedPartitionSize.maxSize")
                .categories(["master"])
                .version("0.4.1")
                .doc("Max partition size for estimation.")
                .bytes_conf(ByteUnit::Byte)
                .create_optional()
        });

    pub static ESTIMATED_PARTITION_SIZE_MIN_SIZE: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.master.estimatedPartitionSize.minSize")
                .with_alternative("celeborn.shuffle.minPartitionSizeToEstimate")
                .categories(["master", "worker"])
                .version("0.3.0")
                .doc("Ignore partition size smaller than this configuration for estimation.")
                .bytes_conf(ByteUnit::Byte)
                .create_with_default_string("8mb")
        });

    pub static RACKRESOLVER_REFRESH_INTERVAL: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.master.rackResolver.refresh.interval")
            .categories(["master"])
            .version("0.5.0")
            .doc("Interval for refreshing node rack information periodically.")
            .time_conf(TimeUnit::Milliseconds)
            .create_with_default_string("30s")
    });

    // ---- Dynamic Config ----

    pub static DYNAMIC_CONFIG_STORE_BACKEND: LazyLock<OptionalConfigEntry<String>> =
        LazyLock::new(|| {
            build_conf("celeborn.dynamicConfig.store.backend")
                .categories(["master", "worker"])
                .version("0.4.0")
                .doc("Store backend for dynamic config service (FS, DB, or class name).")
                .string_conf()
                .create_optional()
        });

    pub static DYNAMIC_CONFIG_REFRESH_INTERVAL: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.dynamicConfig.refresh.interval")
            .categories(["master", "worker"])
            .version("0.4.0")
            .doc("Interval for refreshing dynamic config periodically.")
            .time_conf(TimeUnit::Milliseconds)
            .create_with_default_string("120s")
    });

    pub static DYNAMIC_CONFIG_STORE_FS_PATH: LazyLock<OptionalConfigEntry<String>> =
        LazyLock::new(|| {
            build_conf("celeborn.dynamicConfig.store.fs.path")
                .categories(["master", "worker"])
                .version("0.5.0")
                .doc("Path of dynamic config YAML file for FS store backend.")
                .string_conf()
                .create_optional()
        });

    pub static DYNAMIC_CONFIG_STORE_DB_FETCH_PAGE_SIZE: LazyLock<ConfigEntry<i32>> =
        LazyLock::new(|| {
            build_conf("celeborn.dynamicConfig.store.db.fetch.pageSize")
                .categories(["master", "worker"])
                .version("0.5.0")
                .doc("Page size for DB store to query configurations.")
                .int_conf()
                .create_with_default_string("1000")
        });

    pub static DYNAMIC_CONFIG_STORE_DB_HIKARI_DRIVER_CLASS_NAME: LazyLock<ConfigEntry<String>> =
        LazyLock::new(|| {
            build_conf("celeborn.dynamicConfig.store.db.hikari.driverClassName")
                .categories(["master", "worker"])
                .version("0.5.0")
                .doc("JDBC driver class name of DB store backend.")
                .string_conf()
                .create_with_default_string("")
        });

    pub static DYNAMIC_CONFIG_STORE_DB_HIKARI_JDBC_URL: LazyLock<ConfigEntry<String>> =
        LazyLock::new(|| {
            build_conf("celeborn.dynamicConfig.store.db.hikari.jdbcUrl")
                .categories(["master", "worker"])
                .version("0.5.0")
                .doc("JDBC URL of DB store backend.")
                .string_conf()
                .create_with_default_string("")
        });

    pub static DYNAMIC_CONFIG_STORE_DB_HIKARI_USERNAME: LazyLock<ConfigEntry<String>> =
        LazyLock::new(|| {
            build_conf("celeborn.dynamicConfig.store.db.hikari.username")
                .categories(["master", "worker"])
                .version("0.5.0")
                .doc("Username of DB store backend.")
                .string_conf()
                .create_with_default_string("")
        });

    pub static DYNAMIC_CONFIG_STORE_DB_HIKARI_PASSWORD: LazyLock<ConfigEntry<String>> =
        LazyLock::new(|| {
            build_conf("celeborn.dynamicConfig.store.db.hikari.password")
                .categories(["master", "worker"])
                .version("0.5.0")
                .doc("Password of DB store backend.")
                .string_conf()
                .create_with_default_string("")
        });

    pub static DYNAMIC_CONFIG_STORE_DB_HIKARI_CONNECTION_TIMEOUT: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.dynamicConfig.store.db.hikari.connectionTimeout")
                .categories(["master", "worker"])
                .version("0.5.0")
                .doc("Connection timeout for DB store backend.")
                .time_conf(TimeUnit::Milliseconds)
                .create_with_default_string("30s")
        });

    pub static DYNAMIC_CONFIG_STORE_DB_HIKARI_IDLE_TIMEOUT: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.dynamicConfig.store.db.hikari.idleTimeout")
                .categories(["master", "worker"])
                .version("0.5.0")
                .doc("Idle timeout for DB store backend.")
                .time_conf(TimeUnit::Milliseconds)
                .create_with_default_string("600s")
        });

    pub static DYNAMIC_CONFIG_STORE_DB_HIKARI_MAX_LIFETIME: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.dynamicConfig.store.db.hikari.maxLifetime")
                .categories(["master", "worker"])
                .version("0.5.0")
                .doc("Max lifetime for DB store backend connections.")
                .time_conf(TimeUnit::Milliseconds)
                .create_with_default_string("1800s")
        });

    pub static DYNAMIC_CONFIG_STORE_DB_HIKARI_MAXIMUM_POOL_SIZE: LazyLock<ConfigEntry<i32>> =
        LazyLock::new(|| {
            build_conf("celeborn.dynamicConfig.store.db.hikari.maximumPoolSize")
                .categories(["master", "worker"])
                .version("0.5.0")
                .doc("Maximum pool size of DB store backend.")
                .int_conf()
                .create_with_default_string("2")
        });

    // ---- Storage & Working Dirs & Remote Tiers ----

    pub static ACTIVE_STORAGE_TYPES: LazyLock<ConfigEntry<String>> = LazyLock::new(|| {
        build_conf("celeborn.storage.availableTypes")
            .with_alternative("celeborn.storage.activeTypes")
            .categories(["master", "worker", "client"])
            .version("0.3.0")
            .doc("Enabled storages: MEMORY,HDD,SSD,HDFS,S3,OSS.")
            .string_conf()
            .transform(|s| s.to_ascii_uppercase())
            .check_value(
                |p| {
                    let parts: Vec<&str> = p.split(',').map(str::trim).collect();
                    !parts.is_empty() && parts.iter().all(|t| StorageInfo::validate(t))
                },
                "Invalid storage type in celeborn.storage.availableTypes",
            )
            .create_with_default("HDD".to_string())
    });

    pub static SHUFFLE_CHUNK_SIZE: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.shuffle.chunk.size")
            .categories(["worker"])
            .version("0.2.0")
            .doc("Max chunk size of reducer's merged shuffle data.")
            .bytes_conf(ByteUnit::Byte)
            .check_value(
                |&v| v < i64::from(i32::MAX),
                "Chunk size can not be larger than 2GB",
            )
            .create_with_default_string("8m")
    });

    pub static WORKER_PARTITION_SPLIT_ENABLED: LazyLock<ConfigEntry<bool>> = LazyLock::new(|| {
        build_conf("celeborn.worker.shuffle.partitionSplit.enabled")
            .with_alternative("celeborn.worker.partition.split.enabled")
            .categories(["worker"])
            .version("0.3.0")
            .doc("Enable partition split on worker side.")
            .boolean_conf()
            .create_with_default(true)
    });

    pub static WORKER_PARTITION_SPLIT_MIN_SIZE: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.worker.shuffle.partitionSplit.min")
            .with_alternative("celeborn.shuffle.partitionSplit.min")
            .categories(["worker"])
            .version("0.3.0")
            .doc("Min size for a partition to split.")
            .bytes_conf(ByteUnit::Byte)
            .create_with_default_string("1m")
    });

    pub static WORKER_PARTITION_SPLIT_MAX_SIZE: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.worker.shuffle.partitionSplit.max")
            .categories(["worker"])
            .version("0.3.0")
            .doc("Maximum partition size for splitting.")
            .bytes_conf(ByteUnit::Byte)
            .create_with_default_string("2g")
    });

    pub static WORKER_STORAGE_DIRS: LazyLock<OptionalConfigEntry<Vec<String>>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.storage.dirs")
            .categories(["worker"])
            .version("0.2.0")
            .doc(
                "Directory list to store shuffle data: dir[:capacity=][:disktype=][:flushthread=].",
            )
            .string_conf()
            .into_sequence()
            .create_optional()
        });

    pub static WORKER_WORKING_DIR: LazyLock<ConfigEntry<String>> = LazyLock::new(|| {
        build_conf("celeborn.worker.storage.workingDir")
            .with_alternative("celeborn.worker.workingDir")
            .categories(["worker"])
            .version("0.3.0")
            .doc("Worker's working dir path name.")
            .string_conf()
            .create_with_default("celeborn-worker/shuffle_data".to_string())
    });

    pub static WORKER_STORAGE_BASE_DIR_PREFIX: LazyLock<ConfigEntry<String>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.storage.baseDir.prefix")
                .internal()
                .categories(["worker"])
                .version("0.2.0")
                .doc("Base directory prefix when celeborn.worker.storage.dirs is not set.")
                .string_conf()
                .create_with_default("/mnt/disk".to_string())
        });

    pub static WORKER_STORAGE_BASE_DIR_COUNT: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.worker.storage.baseDir.number")
            .internal()
            .categories(["worker"])
            .version("0.2.0")
            .doc("Number of base directories when celeborn.worker.storage.dirs is not set.")
            .int_conf()
            .create_with_default(16)
    });

    pub static WORKER_STORAGE_BASE_DIR_DISK_TYPE: LazyLock<ConfigEntry<String>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.storage.baseDir.diskType")
                .internal()
                .categories(["worker"])
                .version("0.6.0")
                .doc("Disk type of base directories when celeborn.worker.storage.dirs is not set.")
                .string_conf()
                .transform(|s| s.to_ascii_uppercase())
                .check_values([
                    StorageType::Hdd.name().to_string(),
                    StorageType::Ssd.name().to_string(),
                ])
                .create_with_default(StorageType::Hdd.name().to_string())
        });

    pub static WORKER_STORAGE_EXPIRE_DIR_TIMEOUT: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.storage.expireDirs.timeout")
                .categories(["worker"])
                .version("0.3.2")
                .doc("Timeout for expired dirs to be deleted on disk.")
                .time_conf(TimeUnit::Milliseconds)
                .create_with_default_string("1h")
        });

    pub static HDFS_DIR: LazyLock<OptionalConfigEntry<String>> = LazyLock::new(|| {
        build_conf("celeborn.storage.hdfs.dir")
            .categories(["worker", "master", "client"])
            .version("0.2.0")
            .doc("HDFS base directory for Celeborn to store shuffle data.")
            .string_conf()
            .create_optional()
    });

    pub static HDFS_STORAGE_KERBEROS_PRINCIPAL: LazyLock<OptionalConfigEntry<String>> =
        LazyLock::new(|| {
            build_conf("celeborn.storage.hdfs.kerberos.principal")
                .categories(["master", "worker"])
                .version("0.3.2")
                .doc("Kerberos principal for HDFS storage connection.")
                .string_conf()
                .create_optional()
        });

    pub static HDFS_STORAGE_KERBEROS_KEYTAB: LazyLock<OptionalConfigEntry<String>> =
        LazyLock::new(|| {
            build_conf("celeborn.storage.hdfs.kerberos.keytab")
                .categories(["master", "worker"])
                .version("0.3.2")
                .doc("Kerberos keytab file path for HDFS storage connection.")
                .string_conf()
                .create_optional()
        });

    pub static S3_DIR: LazyLock<OptionalConfigEntry<String>> = LazyLock::new(|| {
        build_conf("celeborn.storage.s3.dir")
            .categories(["worker", "master", "client"])
            .version("0.6.0")
            .doc("S3 base directory for Celeborn to store shuffle data.")
            .string_conf()
            .create_optional()
    });

    pub static S3_ENDPOINT_REGION: LazyLock<OptionalConfigEntry<String>> = LazyLock::new(|| {
        build_conf("celeborn.storage.s3.endpoint.region")
            .categories(["worker", "master", "client"])
            .version("0.6.0")
            .doc("S3 endpoint region for Celeborn to store shuffle data.")
            .string_conf()
            .create_optional()
    });

    pub static S3_MPU_MAX_RETRIES: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.storage.s3.mpu.maxRetries")
            .categories(["worker"])
            .version("0.6.0")
            .doc("S3 MPU upload max retries.")
            .int_conf()
            .create_with_default(5)
    });

    pub static S3_MPU_BASE_DELAY: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.storage.s3.mpu.baseDelay")
            .categories(["worker"])
            .version("0.6.0")
            .doc("S3 MPU base sleep time (ms) for retryable exceptions.")
            .time_conf(TimeUnit::Milliseconds)
            .create_with_default_string("100ms")
    });

    pub static S3_MPU_MAX_BACKOFF: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.storage.s3.mpu.maxBackoff")
            .categories(["worker"])
            .version("0.6.0")
            .doc("S3 MPU max sleep time (ms) for retryable exceptions.")
            .time_conf(TimeUnit::Milliseconds)
            .create_with_default_string("20s")
    });

    pub static OSS_DIR: LazyLock<OptionalConfigEntry<String>> = LazyLock::new(|| {
        build_conf("celeborn.storage.oss.dir")
            .categories(["worker", "master", "client"])
            .version("0.6.0")
            .doc("OSS base directory for Celeborn to store shuffle data.")
            .string_conf()
            .create_optional()
    });

    pub static OSS_ENDPOINT: LazyLock<OptionalConfigEntry<String>> = LazyLock::new(|| {
        build_conf("celeborn.storage.oss.endpoint")
            .categories(["worker", "master", "client"])
            .version("0.6.0")
            .doc("OSS endpoint for Celeborn to store shuffle data.")
            .string_conf()
            .create_optional()
    });

    pub static OSS_ACCESS_KEY: LazyLock<OptionalConfigEntry<String>> = LazyLock::new(|| {
        build_conf("celeborn.storage.oss.access.key")
            .categories(["worker", "master", "client"])
            .version("0.6.0")
            .doc("OSS access key for Celeborn to store shuffle data.")
            .string_conf()
            .create_optional()
    });

    pub static OSS_SECRET_KEY: LazyLock<OptionalConfigEntry<String>> = LazyLock::new(|| {
        build_conf("celeborn.storage.oss.secret.key")
            .categories(["worker", "master", "client"])
            .version("0.6.0")
            .doc("OSS secret key for Celeborn to store shuffle data.")
            .string_conf()
            .create_optional()
    });

    pub static OSS_IGNORE_CREDENTIALS: LazyLock<ConfigEntry<bool>> = LazyLock::new(|| {
        build_conf("celeborn.storage.oss.ignore.credentials")
            .categories(["worker", "master", "client"])
            .version("0.6.0")
            .doc("Whether to skip OSS credentials.")
            .boolean_conf()
            .create_with_default(true)
    });

    pub static WORKER_STORAGE_CREATE_FILE_POLICY: LazyLock<OptionalConfigEntry<String>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.storage.storagePolicy.createFilePolicy")
                .categories(["worker"])
                .version("0.5.1")
                .doc("Order for creating files across available storages: MEMORY,SSD,HDD,HDFS,S3,OSS.")
                .string_conf()
                .check_value(
                    |v| {
                        v.split(',')
                            .all(|s| StorageInfo::validate(&s.trim().to_ascii_uppercase()))
                    },
                    "Will use default create file order. Default order: MEMORY,SSD,HDD,HDFS,S3,OSS",
                )
                .create_optional()
        });

    pub static WORKER_STORAGE_EVICT_POLICY: LazyLock<OptionalConfigEntry<String>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.storage.storagePolicy.evictPolicy")
                .categories(["worker"])
                .version("0.5.1")
                .doc(
                    "Order for evicting files across available storages: e.g. MEMORY,SSD|SSD,HDFS.",
                )
                .string_conf()
                .check_value(
                    |v| {
                        v.replace('|', ",")
                            .split(',')
                            .all(|s| StorageInfo::validate(&s.trim().to_ascii_uppercase()))
                    },
                    "Will use default evict order. Default order: MEMORY,SSD,HDD,HDFS,S3,OSS",
                )
                .create_optional()
        });

    pub static WORKER_DISK_RESERVE_SIZE: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.worker.storage.disk.reserve.size")
            .with_alternative("celeborn.worker.disk.reserve.size")
            .categories(["worker"])
            .version("0.3.0")
            .doc("Celeborn worker reserved space for each disk.")
            .bytes_conf(ByteUnit::Byte)
            .create_with_default_string("5G")
    });

    pub static WORKER_DISK_RESERVE_RATIO: LazyLock<OptionalConfigEntry<f64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.storage.disk.reserve.ratio")
                .categories(["worker"])
                .version("0.3.2")
                .doc("Celeborn worker reserved ratio for each disk.")
                .double_conf()
                .check_value(|&v| v > 0.0 && v < 1.0, "Should be in (0.0, 1.0).")
                .create_optional()
        });

    pub static WORKER_DISK_CLEAN_THREADS: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.worker.disk.clean.threads")
            .categories(["worker"])
            .version("0.3.2")
            .doc("Thread number of worker to clean up directories of expired shuffle keys on disk.")
            .int_conf()
            .create_with_default(4)
    });

    pub static WORKER_CHECK_FILE_CLEAN_MAX_RETRIES: LazyLock<ConfigEntry<i32>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.storage.checkDirsEmpty.maxRetries")
                .with_alternative("celeborn.worker.disk.checkFileClean.maxRetries")
                .categories(["worker"])
                .version("0.3.0")
                .doc("Retries for checking if working directory is cleaned up before registering.")
                .int_conf()
                .create_with_default(3)
        });

    pub static WORKER_CHECK_FILE_CLEAN_TIMEOUT: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.worker.storage.checkDirsEmpty.timeout")
            .with_alternative("celeborn.worker.disk.checkFileClean.timeout")
            .categories(["worker"])
            .version("0.3.0")
            .doc("Wait time per retry for checking if working directory is cleaned up.")
            .time_conf(TimeUnit::Milliseconds)
            .create_with_default_string("1000ms")
    });

    // ---- Worker HTTP Server, Auth, & SSL ----

    pub static WORKER_HTTP_HOST: LazyLock<ConfigEntry<String>> = LazyLock::new(|| {
        build_conf("celeborn.worker.http.host")
            .with_alternative("celeborn.metrics.worker.prometheus.host")
            .with_alternative("celeborn.worker.metrics.prometheus.host")
            .categories(["worker"])
            .version("0.4.0")
            .doc("Worker's http host.")
            .string_conf()
            .create_with_default("<localhost>".to_string())
    });

    pub static WORKER_HTTP_PORT: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.worker.http.port")
            .with_alternative("celeborn.metrics.worker.prometheus.port")
            .with_alternative("celeborn.worker.metrics.prometheus.port")
            .categories(["worker"])
            .version("0.4.0")
            .doc("Worker's http port.")
            .int_conf()
            .check_value(|&p| (1024..65535).contains(&p), "Invalid port")
            .create_with_default(9096)
    });

    pub static WORKER_HTTP_MAX_WORKER_THREADS: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.worker.http.maxWorkerThreads")
            .categories(["worker"])
            .version("0.5.0")
            .doc("Maximum number of threads in worker http worker thread pool.")
            .int_conf()
            .check_value(|&v| v > 0, "Must be positive.")
            .create_with_default(200)
    });

    pub static WORKER_HTTP_STOP_TIMEOUT: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.worker.http.stopTimeout")
            .categories(["worker"])
            .version("0.5.0")
            .doc("Worker http server stop timeout.")
            .time_conf(TimeUnit::Milliseconds)
            .create_with_default_string("5s")
    });

    pub static WORKER_HTTP_IDLE_TIMEOUT: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.worker.http.idleTimeout")
            .categories(["worker"])
            .version("0.5.0")
            .doc("Worker http server idle timeout.")
            .time_conf(TimeUnit::Milliseconds)
            .create_with_default_string("30s")
    });

    pub static WORKER_HTTP_AUTH_SUPPORTED_SCHEMES: LazyLock<ConfigEntry<Vec<String>>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.http.auth.supportedSchemes")
                .categories(["worker"])
                .version("0.6.0")
                .doc("Comma-separated list of worker http auth supported schemes (SPNEGO, BASIC, BEARER).")
                .string_conf()
                .into_sequence()
                .create_with_default(Vec::new())
        });

    pub static WORKER_HTTP_SPNEGO_KEYTAB: LazyLock<OptionalConfigEntry<String>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.http.spnego.keytab")
                .categories(["worker"])
                .version("0.6.0")
                .doc("Keytab file for SPNego authentication.")
                .string_conf()
                .create_optional()
        });

    pub static WORKER_HTTP_SPNEGO_PRINCIPAL: LazyLock<OptionalConfigEntry<String>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.http.spnego.principal")
                .categories(["worker"])
                .version("0.6.0")
                .doc("SPNego service principal.")
                .string_conf()
                .create_optional()
        });

    pub static WORKER_HTTP_PROXY_CLIENT_IP_HEADER: LazyLock<ConfigEntry<String>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.http.proxy.client.ip.header")
                .categories(["worker"])
                .version("0.6.0")
                .doc("HTTP header recording the real client IP address behind a proxy.")
                .string_conf()
                .create_with_default("X-Real-IP".to_string())
        });

    pub static WORKER_HTTP_AUTH_BASIC_PROVIDER: LazyLock<ConfigEntry<String>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.http.auth.basic.provider")
                .categories(["worker"])
                .version("0.6.0")
                .doc("Password authentication provider implementation class name.")
                .string_conf()
                .create_with_default(
                    "org.apache.celeborn.common.authentication.AnonymousAuthenticationProviderImpl"
                        .to_string(),
                )
        });

    pub static WORKER_HTTP_AUTH_BEARER_PROVIDER: LazyLock<ConfigEntry<String>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.http.auth.bearer.provider")
                .categories(["worker"])
                .version("0.6.0")
                .doc("Bearer token authentication provider implementation class name.")
                .string_conf()
                .create_with_default(
                    "org.apache.celeborn.common.authentication.AnonymousAuthenticationProviderImpl"
                        .to_string(),
                )
        });

    pub static WORKER_HTTP_AUTH_ADMINISTERS: LazyLock<ConfigEntry<Vec<String>>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.http.auth.administers")
                .categories(["worker"])
                .version("0.6.0")
                .doc("Comma-separated list of users with admin privileges.")
                .string_conf()
                .into_sequence()
                .create_with_default(Vec::new())
        });

    pub static HTTP_AUTH_BYPASS_API_PATHS: LazyLock<ConfigEntry<Vec<String>>> =
        LazyLock::new(|| {
            build_conf("celeborn.http.auth.bypass.api.paths")
                .categories(["master", "worker"])
                .version("0.7.0")
                .doc("Comma-separated list of exact API paths that bypass authentication.")
                .string_conf()
                .into_sequence()
                .create_with_default(Vec::new())
        });

    pub static WORKER_HTTP_SSL_ENABLED: LazyLock<ConfigEntry<bool>> = LazyLock::new(|| {
        build_conf("celeborn.worker.http.ssl.enabled")
            .categories(["worker"])
            .version("0.6.0")
            .doc("Set true to use SSL encryption in worker HTTP server.")
            .boolean_conf()
            .create_with_default(false)
    });

    pub static WORKER_HTTP_SSL_KEYSTORE_PATH: LazyLock<OptionalConfigEntry<String>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.http.ssl.keystore.path")
                .categories(["worker"])
                .version("0.6.0")
                .doc("SSL certificate keystore location for worker HTTP server.")
                .string_conf()
                .create_optional()
        });

    pub static WORKER_HTTP_SSL_KEYSTORE_PASSWORD: LazyLock<OptionalConfigEntry<String>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.http.ssl.keystore.password")
                .categories(["worker"])
                .version("0.6.0")
                .doc("SSL certificate keystore password for worker HTTP server.")
                .string_conf()
                .create_optional()
        });

    pub static WORKER_HTTP_SSL_KEYSTORE_TYPE: LazyLock<OptionalConfigEntry<String>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.http.ssl.keystore.type")
                .categories(["worker"])
                .version("0.6.0")
                .doc("SSL certificate keystore type for worker HTTP server.")
                .string_conf()
                .create_optional()
        });

    pub static WORKER_HTTP_SSL_KEYSTORE_ALGORITHM: LazyLock<OptionalConfigEntry<String>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.http.ssl.keystore.algorithm")
                .categories(["worker"])
                .version("0.6.0")
                .doc("SSL certificate keystore algorithm for worker HTTP server.")
                .string_conf()
                .create_optional()
        });

    pub static WORKER_HTTP_SSL_DISALLOWED_PROTOCOLS: LazyLock<ConfigEntry<Vec<String>>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.http.ssl.disallowed.protocols")
                .categories(["worker"])
                .version("0.6.0")
                .doc("SSL versions to disallow for worker HTTP server.")
                .string_conf()
                .into_sequence()
                .create_with_default(vec!["SSLv2".to_string(), "SSLv3".to_string()])
        });

    pub static WORKER_HTTP_SSL_INCLUDE_CIPHER_SUITES: LazyLock<ConfigEntry<Vec<String>>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.http.ssl.include.ciphersuites")
                .categories(["worker"])
                .version("0.6.0")
                .doc("Comma-separated list of included SSL cipher suite names.")
                .string_conf()
                .into_sequence()
                .create_with_default(Vec::new())
        });

    // ---- Worker Ports, IO, Replication, Commit, Clean, Sorter ----

    pub static WORKER_RPC_PORT: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.worker.rpc.port")
            .categories(["worker"])
            .version("0.2.0")
            .doc("Server port for Worker to receive RPC requests.")
            .int_conf()
            .create_with_default(0)
    });

    pub static WORKER_PUSH_PORT: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.worker.push.port")
            .categories(["worker"])
            .version("0.2.0")
            .doc("Server port for Worker to receive push data requests.")
            .int_conf()
            .create_with_default(0)
    });

    pub static WORKER_FETCH_PORT: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.worker.fetch.port")
            .categories(["worker"])
            .version("0.2.0")
            .doc("Server port for Worker to receive fetch data requests.")
            .int_conf()
            .create_with_default(0)
    });

    pub static WORKER_REPLICATE_PORT: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.worker.replicate.port")
            .categories(["worker"])
            .version("0.2.0")
            .doc("Server port for Worker to receive replicate data requests.")
            .int_conf()
            .create_with_default(0)
    });

    pub static WORKER_PUSH_IO_THREADS: LazyLock<OptionalConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.worker.push.io.threads")
            .categories(["worker"])
            .version("0.2.0")
            .doc("IO thread number of worker to handle client push data.")
            .int_conf()
            .create_optional()
    });

    pub static WORKER_FETCH_IO_THREADS: LazyLock<OptionalConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.worker.fetch.io.threads")
            .categories(["worker"])
            .version("0.2.0")
            .doc("IO thread number of worker to handle client fetch data.")
            .int_conf()
            .create_optional()
    });

    pub static WORKER_REPLICATE_IO_THREADS: LazyLock<OptionalConfigEntry<i32>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.replicate.io.threads")
                .categories(["worker"])
                .version("0.2.0")
                .doc("IO thread number of worker to replicate shuffle data.")
                .int_conf()
                .create_optional()
        });

    pub static WORKER_REGISTER_TIMEOUT: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.worker.register.timeout")
            .categories(["worker"])
            .version("0.2.0")
            .doc("Worker register timeout.")
            .time_conf(TimeUnit::Milliseconds)
            .create_with_default_string("180s")
    });

    pub static WORKER_CLOSE_IDLE_CONNECTIONS: LazyLock<ConfigEntry<bool>> = LazyLock::new(|| {
        build_conf("celeborn.worker.closeIdleConnections")
            .categories(["worker"])
            .version("0.2.0")
            .doc("Whether worker will close idle connections.")
            .boolean_conf()
            .create_with_default(false)
    });

    pub static WORKER_REPLICATE_FAST_FAIL_DURATION: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.replicate.fastFail.duration")
                .categories(["worker"])
                .version("0.2.0")
                .doc("Duration before an unacknowledged replicate request fails fast.")
                .time_conf(TimeUnit::Milliseconds)
                .create_with_default_string("60s")
        });

    pub static WORKER_REPLICATE_RANDOM_CONNECTION_ENABLED: LazyLock<ConfigEntry<bool>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.replicate.randomConnection.enabled")
                .categories(["worker"])
                .version("0.2.1")
                .doc("Whether worker creates random connection to peer when replicating data.")
                .boolean_conf()
                .create_with_default(true)
        });

    pub static WORKER_REPLICATE_THREADS: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.worker.replicate.threads")
            .categories(["worker"])
            .version("0.2.0")
            .doc("Thread number of worker to replicate shuffle data.")
            .int_conf()
            .create_with_default(64)
    });

    pub static WORKER_COMMIT_THREADS: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.worker.commitFiles.threads")
            .with_alternative("celeborn.worker.commit.threads")
            .categories(["worker"])
            .version("0.3.0")
            .doc("Thread number of worker to commit shuffle data files asynchronously.")
            .int_conf()
            .create_with_default(32)
    });

    pub static WORKER_COMMIT_FILES_CHECK_INTERVAL: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.commitFiles.check.interval")
                .categories(["worker"])
                .version("0.6.0")
                .doc("Window interval to check whether commit shuffle data files finished.")
                .time_conf(TimeUnit::Milliseconds)
                .create_with_default_string("100")
        });

    pub static WORKER_COMMIT_FILES_FSYNC: LazyLock<ConfigEntry<bool>> = LazyLock::new(|| {
        build_conf("celeborn.worker.commitFiles.fsync")
            .categories(["worker"])
            .version("0.7.0")
            .doc("Whether to fsync (fdatasync) shuffle data when committing.")
            .boolean_conf()
            .create_with_default(false)
    });

    pub static WORKER_CLEAN_THREADS: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.worker.clean.threads")
            .categories(["worker"])
            .version("0.3.2")
            .doc("Thread number of worker to clean up expired shuffle keys.")
            .int_conf()
            .create_with_default(64)
    });

    pub static WORKER_SHUFFLE_COMMIT_TIMEOUT: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.worker.commitFiles.timeout")
            .with_alternative("celeborn.worker.shuffle.commit.timeout")
            .categories(["worker"])
            .version("0.3.0")
            .doc("Timeout for a Celeborn worker to commit files of a shuffle.")
            .time_conf(TimeUnit::Milliseconds)
            .create_with_default_string("120s")
    });

    pub static WORKER_REUSE_HDFS_OUTPUT_STREAM_ENABLED: LazyLock<ConfigEntry<bool>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.reuse.hdfs.outputStream.enabled")
                .categories(["worker"])
                .version("0.7.0")
                .doc("Whether to enable reusing output stream on HDFS.")
                .boolean_conf()
                .create_with_default(false)
        });

    pub static WORKER_FLUSH_REUSE_COPY_BUFFER_ENABLED: LazyLock<ConfigEntry<bool>> =
        LazyLock::new(|| {
            build_conf("worker.flush.reuseCopyBuffer.enabled")
                .categories(["worker"])
                .version("0.6.1")
                .doc("Whether to reuse copy buffer for flush.")
                .boolean_conf()
                .create_with_default_string("true")
        });

    pub static WORKER_DFS_REPLICATION_FACTOR: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.worker.hdfs.replication.factor")
            .categories(["worker"])
            .version("0.7.0")
            .doc("HDFS replication factor for shuffle files.")
            .int_conf()
            .create_with_default(2)
    });

    // ---- Partition Sorter ----

    pub static WORKER_PARTITION_SORTER_SORT_TIMEOUT: LazyLock<Arc<ConfigEntry<i64>>> =
        LazyLock::new(|| {
            Arc::new(
                build_conf("celeborn.worker.sortPartition.timeout")
                    .with_alternative("celeborn.worker.partitionSorter.sort.timeout")
                    .categories(["worker"])
                    .version("0.3.0")
                    .doc("Timeout for a shuffle file to sort.")
                    .time_conf(TimeUnit::Milliseconds)
                    .create_with_default_string("220s"),
            )
        });

    pub static WORKER_PARTITION_SORTER_SORT_TIME_LOG_THRESHOLD: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.sortPartition.sortTimeLogThreshold")
                .categories(["worker"])
                .version("0.6.2")
                .doc("Log file id and sort duration when sort time exceeds this threshold (0 disables).")
                .fallback_conf(Arc::clone(&WORKER_PARTITION_SORTER_SORT_TIMEOUT))
        });

    pub static WORKER_PARTITION_SORTER_THREADS: LazyLock<OptionalConfigEntry<i32>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.sortPartition.threads")
                .with_alternative("celeborn.worker.partitionSorter.threads")
                .categories(["worker"])
                .version("0.3.0")
                .doc("PartitionSorter thread count.")
                .int_conf()
                .create_optional()
        });

    pub static WORKER_PARTITION_SORTER_INDEX_CACHE_MAX_WEIGHT: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.sortPartition.indexCache.maxWeight")
                .categories(["worker"])
                .version("0.4.0")
                .doc("PartitionSorter cache max weight for index buffer.")
                .long_conf()
                .create_with_default(100000)
        });

    pub static WORKER_PARTITION_SORTER_INDEX_CACHE_EXPIRE: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.sortPartition.indexCache.expire")
                .categories(["worker"])
                .version("0.4.0")
                .doc("PartitionSorter cache item expire time.")
                .time_conf(TimeUnit::Milliseconds)
                .create_with_default_string("180s")
        });

    pub static WORKER_PARTITION_SORTER_RESERVED_MEMORY_PER_PARTITION: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.sortPartition.reservedMemoryPerPartition")
                .with_alternative("celeborn.worker.partitionSorter.reservedMemoryPerPartition")
                .categories(["worker"])
                .version("0.3.0")
                .doc("Reserved memory when sorting a shuffle file off-heap.")
                .bytes_conf(ByteUnit::Byte)
                .check_value(
                    |&v| v < i64::from(i32::MAX),
                    "Reserved memory per partition must be less than 2GB.",
                )
                .create_with_default_string("1mb")
        });

    pub static WORKER_PARTITION_SORTER_PREFETCH_ENABLED: LazyLock<ConfigEntry<bool>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.sortPartition.prefetch.enabled")
                .categories(["worker"])
                .version("0.5.0")
                .doc("Whether partition sorter prefetches original partition files.")
                .boolean_conf()
                .create_with_default(true)
        });

    pub static WORKER_SHUFFLE_BLOCK_COMPACTION_FACTOR: LazyLock<ConfigEntry<f64>> =
        LazyLock::new(|| {
            build_conf("celeborn.shuffle.sortPartition.block.compactionFactor")
                .categories(["worker"])
                .version("0.4.2")
                .doc("Compaction factor for combining sorted shuffle blocks.")
                .double_conf()
                .check_value(|&v| (0.0..=1.0).contains(&v), "Should be in [0.0, 1.0].")
                .create_with_default(0.25)
        });

    pub static WORKER_PARTITION_SORTER_DIRECT_MEMORY_RATIO_THRESHOLD: LazyLock<ConfigEntry<f64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.partitionSorter.directMemoryRatioThreshold")
                .categories(["worker"])
                .version("0.2.0")
                .doc("Max ratio of direct memory for partition sorter (0 disables checks).")
                .double_conf()
                .check_value(|&v| (0.0..=1.0).contains(&v), "Should be in [0.0, 1.0].")
                .create_with_default(0.1)
        });

    // ---- Flusher & Writer ----

    pub static WORKER_FLUSHER_BUFFER_SIZE: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.worker.flusher.buffer.size")
            .categories(["worker"])
            .version("0.2.0")
            .doc("Size of buffer used by a single local flusher.")
            .bytes_conf(ByteUnit::Byte)
            .create_with_default_string("256k")
    });

    pub static WORKER_HDFS_FLUSHER_BUFFER_SIZE: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.worker.flusher.hdfs.buffer.size")
            .categories(["worker"])
            .version("0.3.0")
            .doc("Size of buffer used by a HDFS flusher.")
            .bytes_conf(ByteUnit::Byte)
            .create_with_default_string("4m")
    });

    pub static WORKER_S3_FLUSHER_BUFFER_SIZE: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.worker.flusher.s3.buffer.size")
            .categories(["worker"])
            .version("0.6.0")
            .doc("Size of buffer used by an S3 flusher.")
            .bytes_conf(ByteUnit::Byte)
            .create_with_default_string("6m")
    });

    pub static WORKER_OSS_FLUSHER_BUFFER_SIZE: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.worker.flusher.oss.buffer.size")
            .categories(["worker"])
            .version("0.6.0")
            .doc("Size of buffer used by an OSS flusher.")
            .bytes_conf(ByteUnit::Byte)
            .create_with_default_string("6m")
    });

    pub static WORKER_WRITER_CLOSE_TIMEOUT: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.worker.writer.close.timeout")
            .categories(["worker"])
            .version("0.2.0")
            .doc("Timeout for a file writer to close.")
            .time_conf(TimeUnit::Milliseconds)
            .create_with_default_string("120s")
    });

    pub static WORKER_FLUSHER_THREADS: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.worker.flusher.threads")
            .categories(["worker"])
            .version("0.2.0")
            .doc("Flusher's thread count per disk for unknown-type disks.")
            .int_conf()
            .create_with_default(16)
    });

    pub static WORKER_FLUSHER_HDD_THREADS: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.worker.flusher.hdd.threads")
            .categories(["worker"])
            .version("0.2.0")
            .doc("Flusher's thread count per disk for HDD disks.")
            .int_conf()
            .create_with_default(1)
    });

    pub static WORKER_FLUSHER_SSD_THREADS: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.worker.flusher.ssd.threads")
            .categories(["worker"])
            .version("0.2.0")
            .doc("Flusher's thread count per disk for SSD disks.")
            .int_conf()
            .create_with_default(16)
    });

    pub static WORKER_FLUSHER_HDFS_THREADS: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.worker.flusher.hdfs.threads")
            .categories(["worker"])
            .version("0.2.0")
            .doc("Flusher's thread count for HDFS.")
            .int_conf()
            .create_with_default(8)
    });

    pub static WORKER_FLUSHER_S3_THREADS: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.worker.flusher.s3.threads")
            .categories(["worker"])
            .version("0.6.0")
            .doc("Flusher's thread count for S3.")
            .int_conf()
            .create_with_default(8)
    });

    pub static WORKER_FLUSHER_OSS_THREADS: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.worker.flusher.oss.threads")
            .categories(["worker"])
            .version("0.6.0")
            .doc("Flusher's thread count for OSS.")
            .int_conf()
            .create_with_default(8)
    });

    pub static WORKER_FLUSHER_SHUTDOWN_TIMEOUT: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.worker.flusher.shutdownTimeout")
            .categories(["worker"])
            .version("0.2.0")
            .doc("Timeout for a flusher to shutdown.")
            .time_conf(TimeUnit::Milliseconds)
            .create_with_default_string("3s")
    });

    pub static WORKER_FLUSHER_LOCAL_GATHER_API_ENABLED: LazyLock<ConfigEntry<bool>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.flusher.local.gatherAPI.enabled")
                .internal()
                .categories(["worker"])
                .version("0.5.5")
                .doc("Worker uses vectored gather write API when true.")
                .boolean_conf()
                .create_with_default(true)
        });

    pub static WORKER_WRITER_CREATE_MAX_ATTEMPTS: LazyLock<ConfigEntry<i32>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.writer.create.maxAttempts")
                .categories(["worker"])
                .version("0.2.0")
                .doc("Retry count for a file writer to create on failure.")
                .int_conf()
                .create_with_default(3)
        });

    pub static WORKER_WRITER_CREATE_PARALLEL_ENABLED: LazyLock<ConfigEntry<bool>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.writer.create.parallel.enabled")
                .categories(["worker"])
                .version("0.6.3")
                .doc("Whether to parallelize file writer creation.")
                .boolean_conf()
                .create_with_default(false)
        });

    pub static WORKER_WRITER_CREATE_PARALLEL_THREADS: LazyLock<OptionalConfigEntry<i32>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.writer.create.parallel.threads")
                .categories(["worker"])
                .version("0.6.3")
                .doc("Thread count for parallel file writer creation.")
                .int_conf()
                .create_optional()
        });

    pub static WORKER_WRITER_CREATE_PARALLEL_TIMEOUT: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.writer.create.parallel.timeout")
                .categories(["worker"])
                .version("0.6.3")
                .doc("Timeout for parallel file writer creation.")
                .time_conf(TimeUnit::Milliseconds)
                .create_with_default_string("120s")
        });

    pub static WORKER_WRITER_HDFS_CREATE_AUXILIARY_FILE_MAX_RETRIES: LazyLock<ConfigEntry<i32>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.writer.hdfs.createAuxiliaryFile.maxRetries")
                .categories(["worker"])
                .version("0.7.0")
                .doc("Retry count for creating HDFS auxiliary index/success files.")
                .int_conf()
                .create_with_default(5)
        });

    pub static WORKER_WRITER_HDFS_CREATE_AUXILIARY_FILE_RETRY_WAIT: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.writer.hdfs.createAuxiliaryFile.retryWait")
                .categories(["worker"])
                .version("0.7.0")
                .doc("Wait interval between retries for creating HDFS auxiliary files.")
                .time_conf(TimeUnit::Milliseconds)
                .create_with_default_string("200ms")
        });

    // ---- Disk Monitor ----

    pub static WORKER_DISKTIME_SLIDINGWINDOW_SIZE: LazyLock<ConfigEntry<i32>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.flusher.diskTime.slidingWindow.size")
                .with_alternative("celeborn.worker.flusher.avgFlushTime.slidingWindow.size")
                .categories(["worker"])
                .version("0.3.0")
                .doc("Sliding window size for flushed time and count statistics.")
                .int_conf()
                .create_with_default(20)
        });

    pub static WORKER_DISKTIME_SLIDINGWINDOW_MINFLUSHCOUNT: LazyLock<ConfigEntry<i32>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.diskTime.slidingWindow.minFlushCount")
                .with_alternative("celeborn.worker.flusher.avgFlushTime.slidingWindow.minCount")
                .categories(["worker"])
                .version("0.3.0")
                .internal()
                .doc("Minimum flush count to enter sliding window.")
                .int_conf()
                .create_with_default(500)
        });

    pub static WORKER_DISKTIME_SLIDINGWINDOW_MINFETCHCOUNT: LazyLock<ConfigEntry<i32>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.diskTime.slidingWindow.minFetchCount")
                .categories(["worker"])
                .version("0.2.1")
                .internal()
                .doc("Minimum fetch count to enter sliding window.")
                .int_conf()
                .create_with_default(100)
        });

    pub static WORKER_DISK_MONITOR_ENABLED: LazyLock<ConfigEntry<bool>> = LazyLock::new(|| {
        build_conf("celeborn.worker.monitor.disk.enabled")
            .categories(["worker"])
            .version("0.3.0")
            .doc("When true, worker monitors devices and reports to master.")
            .boolean_conf()
            .create_with_default(true)
    });

    pub static WORKER_DEVICE_STATUS_CHECK_TIMEOUT: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.monitor.disk.check.timeout")
                .with_alternative("celeborn.worker.disk.check.timeout")
                .categories(["worker"])
                .version("0.3.0")
                .doc("Timeout time for worker device status check.")
                .time_conf(TimeUnit::Milliseconds)
                .create_with_default_string("30s")
        });

    pub static WORKER_DISK_MONITOR_CHECKLIST: LazyLock<ConfigEntry<Vec<String>>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.monitor.disk.checklist")
                .categories(["worker"])
                .version("0.2.0")
                .doc("Monitor types for disk: iohang, readwrite, diskusage.")
                .string_conf()
                .transform(|s| s.to_ascii_lowercase())
                .into_sequence()
                .create_with_default_string("readwrite,diskusage")
        });

    pub static WORKER_DISK_MONITOR_CHECK_INTERVAL: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.monitor.disk.check.interval")
                .with_alternative("celeborn.worker.monitor.disk.checkInterval")
                .categories(["worker"])
                .version("0.3.0")
                .doc("Interval between device monitor disk checks.")
                .time_conf(TimeUnit::Milliseconds)
                .create_with_default_string("30s")
        });

    pub static WORKER_DISK_MONITOR_SYS_BLOCK_DIR: LazyLock<ConfigEntry<String>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.monitor.disk.sys.block.dir")
                .categories(["worker"])
                .version("0.2.0")
                .doc("Directory where Linux block device information is stored.")
                .string_conf()
                .create_with_default("/sys/block".to_string())
        });

    pub static WORKER_DISK_MONITOR_NOTIFY_ERROR_THRESHOLD: LazyLock<ConfigEntry<i32>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.monitor.disk.notifyError.threshold")
                .categories(["worker"])
                .version("0.3.0")
                .doc("Non-critical error threshold before notifying critical device error.")
                .int_conf()
                .create_with_default(64)
        });

    pub static WORKER_DISK_MONITOR_NOTIFY_ERROR_EXPIRE_TIMEOUT: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.monitor.disk.notifyError.expireTimeout")
                .categories(["worker"])
                .version("0.3.0")
                .doc("Expiration timeout for non-critical device errors.")
                .time_conf(TimeUnit::Milliseconds)
                .create_with_default_string("10m")
        });

    // ---- Memory Manager, Read Buffer, & Memory File Storage ----

    pub static WORKER_DIRECT_MEMORY_CHECK_INTERVAL: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.monitor.memory.check.interval")
                .with_alternative("celeborn.worker.memory.checkInterval")
                .categories(["worker"])
                .version("0.3.0")
                .doc("Interval of worker direct memory checking.")
                .time_conf(TimeUnit::Milliseconds)
                .create_with_default_string("10ms")
        });

    pub static WORKER_PINNED_MEMORY_CHECK_ENABLED: LazyLock<ConfigEntry<bool>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.monitor.pinnedMemory.check.enabled")
                .categories(["worker"])
                .version("0.6.0")
                .doc("Whether MemoryManager checks if worker should resume by pinned memory used.")
                .boolean_conf()
                .create_with_default_string("true")
        });

    pub static WORKER_PINNED_MEMORY_CHECK_INTERVAL: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.monitor.pinnedMemory.check.interval")
                .categories(["worker"])
                .version("0.6.0")
                .doc("Interval of worker direct pinned memory checking.")
                .time_conf(TimeUnit::Milliseconds)
                .create_with_default_string("10s")
        });

    pub static WORKER_PINNED_MEMORY_RESUME_KEEP_TIME: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.monitor.pinnedMemory.resumeKeepTime")
                .categories(["worker"])
                .version("0.6.0")
                .doc("Time to stay in resume state after resumeByPinnedMemory.")
                .time_conf(TimeUnit::Milliseconds)
                .create_with_default_string("1s")
        });

    pub static WORKER_DIRECT_MEMORY_REPORT_INTERVAL: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.monitor.memory.report.interval")
                .with_alternative("celeborn.worker.memory.reportInterval")
                .categories(["worker"])
                .version("0.3.0")
                .doc("Interval of worker direct memory tracker reporting to log (seconds).")
                .time_conf(TimeUnit::Seconds)
                .create_with_default_string("10s")
        });

    pub static WORKER_DIRECT_MEMORY_TRIM_CHANNEL_WAIT_INTERVAL: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.monitor.memory.trimChannelWaitInterval")
                .categories(["worker"])
                .version("0.3.0")
                .doc("Wait time after triggering channel cache trim.")
                .time_conf(TimeUnit::Milliseconds)
                .create_with_default_string("1s")
        });

    pub static WORKER_DIRECT_MEMORY_TRIM_FLUSH_WAIT_INTERVAL: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.monitor.memory.trimFlushWaitInterval")
                .categories(["worker"])
                .version("0.3.0")
                .doc("Wait time after triggering StorageManager flush.")
                .time_conf(TimeUnit::Milliseconds)
                .create_with_default_string("1s")
        });

    pub static WORKER_DIRECT_MEMORY_RATIO_FOR_READ_BUFFER: LazyLock<ConfigEntry<f64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.directMemoryRatioForReadBuffer")
                .categories(["worker"])
                .version("0.2.0")
                .doc("Max ratio of direct memory for read buffer.")
                .double_conf()
                .create_with_default(0.35)
        });

    pub static WORKER_DIRECT_MEMORY_RATIO_FOR_MEMORY_FILE_STORAGE: LazyLock<ConfigEntry<f64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.directMemoryRatioForMemoryFileStorage")
                .categories(["worker"])
                .version("0.5.0")
                .doc("Max ratio of direct memory to store shuffle data.")
                .double_conf()
                .create_with_default(0.0)
        });

    pub static WORKER_DIRECT_MEMORY_RATIO_PAUSE_RECEIVE: LazyLock<ConfigEntry<f64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.directMemoryRatioToPauseReceive")
                .categories(["worker"])
                .version("0.2.0")
                .doc("Direct memory ratio limit to pause receiving push data from clients.")
                .double_conf()
                .create_with_default(0.85)
        });

    pub static WORKER_DIRECT_MEMORY_RATIO_PAUSE_REPLICATE: LazyLock<ConfigEntry<f64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.directMemoryRatioToPauseReplicate")
                .categories(["worker"])
                .version("0.2.0")
                .doc("Direct memory ratio limit to pause receiving replication data from peers.")
                .double_conf()
                .create_with_default(0.95)
        });

    pub static WORKER_DIRECT_MEMORY_RATIO_RESUME: LazyLock<ConfigEntry<f64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.directMemoryRatioToResume")
                .categories(["worker"])
                .version("0.2.0")
                .doc("Direct memory ratio below which worker resumes.")
                .double_conf()
                .create_with_default(0.7)
        });

    pub static WORKER_PINNED_MEMORY_RATIO_RESUME: LazyLock<ConfigEntry<f64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.pinnedMemoryRatioToResume")
                .categories(["worker"])
                .version("0.6.0")
                .doc("Pinned memory ratio below which worker resumes.")
                .double_conf()
                .create_with_default(0.3)
        });

    pub static WORKER_MEMORY_FILE_STORAGE_MAX_FILE_SIZE: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.memoryFileStorage.maxFileSize")
                .categories(["worker"])
                .version("0.5.0")
                .doc("Max size for a memory storage file (must be < 2GB).")
                .bytes_conf(ByteUnit::Byte)
                .check_value(
                    |&v| v < i64::from(i32::MAX),
                    "A single memory storage file can not be larger than 2GB",
                )
                .create_with_default_string("8MB")
        });

    pub static WORKER_MEMORY_FILE_STORAGE_EVICT_AGGRESSIVE_MODE_ENABLED: LazyLock<
        ConfigEntry<bool>,
    > = LazyLock::new(|| {
        build_conf("celeborn.worker.memoryFileStorage.evict.aggressiveMode.enabled")
            .categories(["worker"])
            .version("0.5.1")
            .doc("Evict memory shuffle files aggressively when worker is PAUSED.")
            .boolean_conf()
            .create_with_default(false)
    });

    pub static WORKER_MEMORY_FILE_STORAGE_EVICT_RATIO: LazyLock<ConfigEntry<f64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.memoryFileStorage.evict.ratio")
                .categories(["worker"])
                .version("0.5.1")
                .doc("Memory storage usage ratio above which memory files are evicted.")
                .double_conf()
                .create_with_default(0.5)
        });

    pub static WORKER_PUSH_DATA_MERGE_BUFFER_ENABLED: LazyLock<ConfigEntry<bool>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.pushdata.mergeBuffer.enabled")
                .categories(["worker"])
                .version("0.6.2")
                .doc("Enable merging low-utilization push data body buffers before write.")
                .boolean_conf()
                .create_with_default(false)
        });

    pub static WORKER_DIRECT_MEMORY_RATIO_TO_MERGE_BUFFER: LazyLock<ConfigEntry<f64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.directMemoryRatioToMergeBuffer")
                .categories(["worker"])
                .version("0.6.2")
                .doc("Direct memory ratio above which worker merges push data body buffers.")
                .double_conf()
                .create_with_default(0.4)
        });

    pub static WORKER_PARTITION_READ_BUFFERS_MIN: LazyLock<ConfigEntry<i32>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.partition.initial.readBuffersMin")
                .categories(["worker"])
                .version("0.3.0")
                .doc("Min number of initial read buffers.")
                .int_conf()
                .create_with_default(1)
        });

    pub static WORKER_PARTITION_READ_BUFFERS_MAX: LazyLock<ConfigEntry<i32>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.partition.initial.readBuffersMax")
                .categories(["worker"])
                .version("0.3.0")
                .doc("Max number of initial read buffers.")
                .int_conf()
                .create_with_default(1024)
        });

    pub static WORKER_BUFFERSTREAM_THREADS_PER_MOUNTPOINT: LazyLock<ConfigEntry<i32>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.bufferStream.threadsPerMountpoint")
                .categories(["worker"])
                .version("0.3.0")
                .doc("Threads count for read buffer per mount point.")
                .int_conf()
                .create_with_default(8)
        });

    pub static WORKER_READBUFFER_ALLOCATIONWAIT: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.worker.readBuffer.allocationWait")
            .categories(["worker"])
            .version("0.3.0")
            .doc("Wait time when buffer dispatcher cannot allocate a buffer.")
            .time_conf(TimeUnit::Milliseconds)
            .create_with_default_string("50ms")
    });

    pub static WORKER_READBUFFER_PROCESS_TIMEOUT: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.readBuffer.processTimeout")
                .categories(["worker"])
                .version("0.6.2")
                .doc("Timeout for buffer dispatcher to process a read buffer request (ns).")
                .time_conf(TimeUnit::Nanoseconds)
                .create_with_default_string("600s")
        });

    pub static WORKER_READBUFFER_TARGET_RATIO: LazyLock<ConfigEntry<f64>> = LazyLock::new(|| {
        build_conf("celeborn.worker.readBuffer.target.ratio")
            .categories(["worker"])
            .version("0.3.0")
            .doc("Target ratio for read-ahead buffer memory usage.")
            .double_conf()
            .create_with_default(0.9)
    });

    pub static WORKER_READBUFFER_TARGET_UPDATE_INTERVAL: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.readBuffer.target.updateInterval")
                .categories(["worker"])
                .version("0.3.0")
                .doc("Interval for MemoryManager to recalculate read buffer target memory.")
                .time_conf(TimeUnit::Milliseconds)
                .create_with_default_string("100ms")
        });

    pub static WORKER_READBUFFER_TARGET_NOTIFY_THRESHOLD: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.readBuffer.target.changeThreshold")
                .categories(["worker"])
                .version("0.3.0")
                .doc("Change threshold for read buffer target notification.")
                .bytes_conf(ByteUnit::Byte)
                .create_with_default_string("1mb")
        });

    pub static WORKER_READBUFFERS_TOTRIGGERREAD_MIN: LazyLock<ConfigEntry<i32>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.readBuffer.toTriggerReadMin")
                .categories(["worker"])
                .version("0.3.0")
                .doc("Min buffers count for map data partition to trigger read.")
                .int_conf()
                .create_with_default(32)
        });

    pub static WORKER_READBUFFER_CHECK_THREAD_INTERVAL: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.readBufferDispatcherThreadWatchdog.checkInterval")
                .categories(["worker"])
                .version("0.5.2")
                .internal()
                .doc("Interval for checking read buffer dispatcher thread (0 disables).")
                .time_conf(TimeUnit::Milliseconds)
                .create_with_default(0)
        });

    // ---- Congestion Control ----

    pub static WORKER_CONGESTION_CONTROL_ENABLED: LazyLock<ConfigEntry<bool>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.congestionControl.enabled")
                .categories(["worker"])
                .version("0.3.0")
                .doc("Whether to enable congestion control.")
                .boolean_conf()
                .create_with_default(false)
        });

    pub static WORKER_CONGESTION_CONTROL_SAMPLE_TIME_WINDOW: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.congestionControl.sample.time.window")
                .categories(["worker"])
                .version("0.3.0")
                .doc("Time sliding window (seconds) to calculate produce/consume rate.")
                .time_conf(TimeUnit::Seconds)
                .create_with_default_string("10s")
        });

    pub static WORKER_CONGESTION_CONTROL_DISK_BUFFER_LOW_WATERMARK: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.congestionControl.diskBuffer.low.watermark")
                .with_alternative("celeborn.worker.congestionControl.low.watermark")
                .categories(["worker"])
                .version("0.3.0")
                .doc(
                    "Stop congesting users if disk buffer pending bytes drop below this threshold.",
                )
                .bytes_conf(ByteUnit::Byte)
                .create_with_default(i64::MAX)
        });

    pub static WORKER_CONGESTION_CONTROL_DISK_BUFFER_HIGH_WATERMARK: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.congestionControl.diskBuffer.high.watermark")
                .with_alternative("celeborn.worker.congestionControl.high.watermark")
                .categories(["worker"])
                .version("0.3.0")
                .doc("Start congesting users if disk buffer pending bytes exceed this threshold.")
                .bytes_conf(ByteUnit::Byte)
                .create_with_default(i64::MAX)
        });

    pub static WORKER_CONGESTION_CONTROL_USER_PRODUCE_SPEED_LOW_WATERMARK: LazyLock<
        ConfigEntry<i64>,
    > = LazyLock::new(|| {
        build_conf("celeborn.worker.congestionControl.userProduceSpeed.low.watermark")
            .categories(["worker"])
            .version("0.6.0")
            .doc("Stop congestion for users whose produce byte speed is below this threshold.")
            .bytes_conf(ByteUnit::Byte)
            .create_with_default(i64::MAX)
    });

    pub static WORKER_CONGESTION_CONTROL_USER_PRODUCE_SPEED_HIGH_WATERMARK: LazyLock<
        ConfigEntry<i64>,
    > = LazyLock::new(|| {
        build_conf("celeborn.worker.congestionControl.userProduceSpeed.high.watermark")
            .categories(["worker"])
            .version("0.6.0")
            .doc("Start congestion for users whose produce byte speed exceeds this threshold.")
            .bytes_conf(ByteUnit::Byte)
            .create_with_default(i64::MAX)
    });

    pub static WORKER_CONGESTION_CONTROL_WORKER_PRODUCE_SPEED_LOW_WATERMARK: LazyLock<
        ConfigEntry<i64>,
    > = LazyLock::new(|| {
        build_conf("celeborn.worker.congestionControl.workerProduceSpeed.low.watermark")
            .categories(["worker"])
            .version("0.6.0")
            .doc("Stop congestion if total worker produce speed drops below this threshold.")
            .bytes_conf(ByteUnit::Byte)
            .create_with_default(i64::MAX)
    });

    pub static WORKER_CONGESTION_CONTROL_WORKER_PRODUCE_SPEED_HIGH_WATERMARK: LazyLock<
        ConfigEntry<i64>,
    > = LazyLock::new(|| {
        build_conf("celeborn.worker.congestionControl.workerProduceSpeed.high.watermark")
            .categories(["worker"])
            .version("0.6.0")
            .doc("Start congestion if total worker produce speed exceeds this threshold.")
            .bytes_conf(ByteUnit::Byte)
            .create_with_default(i64::MAX)
    });

    pub static WORKER_CONGESTION_CONTROL_USER_INACTIVE_INTERVAL: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.congestionControl.user.inactive.interval")
                .categories(["worker"])
                .version("0.3.0")
                .doc("Duration after which a user with no data is considered inactive.")
                .time_conf(TimeUnit::Milliseconds)
                .create_with_default_string("10min")
        });

    pub static WORKER_CONGESTION_CONTROL_CHECK_INTERVAL: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.congestionControl.check.interval")
                .categories(["worker"])
                .version("0.3.2")
                .doc("Interval at which worker checks congestion when enabled.")
                .time_conf(TimeUnit::Milliseconds)
                .create_with_default_string("10ms")
        });

    // ---- Decommission & Graceful Shutdown / Recovery ----

    pub static WORKER_DECOMMISSION_CHECK_INTERVAL: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.decommission.checkInterval")
            .categories(["worker"])
            .version("0.4.0")
            .doc("Interval for checking whether all shuffles expired during worker decommission.")
            .time_conf(TimeUnit::Milliseconds)
            .create_with_default_string("30s")
        });

    pub static WORKER_DECOMMISSION_FORCE_EXIT_TIMEOUT: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.decommission.forceExitTimeout")
                .categories(["worker"])
                .version("0.4.0")
                .doc("Wait time for all shuffles to expire during worker decommission.")
                .time_conf(TimeUnit::Milliseconds)
                .create_with_default_string("6h")
        });

    pub static WORKER_GRACEFUL_SHUTDOWN_ENABLED: LazyLock<ConfigEntry<bool>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.graceful.shutdown.enabled")
                .categories(["worker"])
                .version("0.2.0")
                .doc("When true, worker waits for released slots and persists recovery metadata.")
                .boolean_conf()
                .create_with_default(false)
        });

    pub static WORKER_GRACEFUL_SHUTDOWN_TIMEOUT: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.worker.graceful.shutdown.timeout")
            .categories(["worker"])
            .version("0.2.0")
            .doc("Worker graceful shutdown timeout.")
            .time_conf(TimeUnit::Milliseconds)
            .create_with_default_string("600s")
    });

    pub static WORKER_CHECK_SLOTS_FINISHED_INTERVAL: LazyLock<ConfigEntry<i64>> = LazyLock::new(
        || {
            build_conf("celeborn.worker.graceful.shutdown.checkSlotsFinished.interval")
            .categories(["worker"])
            .version("0.2.0")
            .doc("Interval for checking whether released slots are finished during graceful shutdown.")
            .time_conf(TimeUnit::Milliseconds)
            .create_with_default_string("1s")
        },
    );

    pub static WORKER_CHECK_SLOTS_FINISHED_TIMEOUT: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.graceful.shutdown.checkSlotsFinished.timeout")
                .categories(["worker"])
                .version("0.2.0")
                .doc("Timeout waiting for released slots to finish during graceful shutdown.")
                .time_conf(TimeUnit::Milliseconds)
                .create_with_default_string("480s")
        });

    pub static WORKER_GRACEFUL_SHUTDOWN_RECOVER_PATH: LazyLock<ConfigEntry<String>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.graceful.shutdown.recoverPath")
                .categories(["worker"])
                .version("0.2.0")
                .doc("Path to store crash-recovery metadata DB.")
                .string_conf()
                .transform(|s| s.replace("<tmp>", &temp_dir_string()))
                .create_with_default("<tmp>/recover".to_string())
        });

    pub static WORKER_GRACEFUL_SHUTDOWN_RECOVER_DB_BACKEND: LazyLock<ConfigEntry<String>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.graceful.shutdown.recoverDbBackend")
                .categories(["worker"])
                .version("0.4.0")
                .doc("Local recovery DB backend setting: ROCKSDB or LEVELDB.")
                .string_conf()
                .transform(|s| s.to_ascii_uppercase())
                .check_values(["LEVELDB".to_string(), "ROCKSDB".to_string()])
                .create_with_default("ROCKSDB".to_string())
        });

    pub static WORKER_RECOVERDB_ROCKSDB_AUTORECOVERY_ENABLED: LazyLock<ConfigEntry<bool>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.graceful.shutdown.recoverDb.rocksdb.autoRecovery.enabled")
                .categories(["worker"])
                .version("0.7.0")
                .doc("Whether metadata DB attempts automatic reopen recovery on errors.")
                .boolean_conf()
                .create_with_default(false)
        });

    pub static WORKER_RECOVERDB_ROCKSDB_COMPRESSION: LazyLock<ConfigEntry<String>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.graceful.shutdown.recoverDb.rocksdb.compression")
                .categories(["worker"])
                .version("0.7.0")
                .doc("Compression type for recover DB upper levels.")
                .string_conf()
                .transform(|s| s.to_ascii_uppercase())
                .check_values(ROCKSDB_COMPRESSION_TYPES.iter().map(|s| (*s).to_string()))
                .create_with_default("LZ4_COMPRESSION".to_string())
        });

    pub static WORKER_RECOVERDB_ROCKSDB_BOTTOMMOST_COMPRESSION: LazyLock<ConfigEntry<String>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.graceful.shutdown.recoverDb.rocksdb.bottommostCompression")
                .categories(["worker"])
                .version("0.7.0")
                .doc("Compression type for recover DB bottommost level.")
                .string_conf()
                .transform(|s| s.to_ascii_uppercase())
                .check_values(ROCKSDB_COMPRESSION_TYPES.iter().map(|s| (*s).to_string()))
                .create_with_default("ZSTD_COMPRESSION".to_string())
        });

    pub static WORKER_RECOVERDB_ROCKSDB_BLOOMFILTER_BITSPERKEY: LazyLock<ConfigEntry<f64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.graceful.shutdown.recoverDb.rocksdb.bloomFilter.bitsPerKey")
                .categories(["worker"])
                .version("0.7.0")
                .doc("Bits per key for recover DB bloom filter.")
                .double_conf()
                .create_with_default(10.0)
        });

    pub static WORKER_PARTITION_SORTER_SHUTDOWN_TIMEOUT: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.graceful.shutdown.partitionSorter.shutdownTimeout")
                .categories(["worker"])
                .version("0.2.0")
                .doc("Wait time for sorting partition files during worker graceful shutdown.")
                .time_conf(TimeUnit::Milliseconds)
                .create_with_default_string("120s")
        });

    pub static WORKER_GRACEFUL_SHUTDOWN_SAVE_COMMITTED_FILEINFO_INTERVAL: LazyLock<
        ConfigEntry<i64>,
    > = LazyLock::new(|| {
        build_conf("celeborn.worker.graceful.shutdown.saveCommittedFileInfo.interval")
            .categories(["worker"])
            .version("0.3.1")
            .doc("Interval for worker to flush committed file infos into recovery DB.")
            .time_conf(TimeUnit::Milliseconds)
            .create_with_default_string("5s")
    });

    pub static WORKER_GRACEFUL_SHUTDOWN_SAVE_COMMITTED_FILEINFO_SYNC: LazyLock<ConfigEntry<bool>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.graceful.shutdown.saveCommittedFileInfo.sync")
                .categories(["worker"])
                .version("0.3.1")
                .doc("Whether to sync committed file infos to disk for OS crash durability.")
                .boolean_conf()
                .create_with_default(false)
        });

    pub static WORKER_GRACEFUL_SHUTDOWN_DB_DELETE_FAILURE_POLICY: LazyLock<ConfigEntry<String>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.graceful.shutdown.dbDeleteFailurePolicy")
                .categories(["worker"])
                .version("0.7.0")
                .doc("Policy for handling DB delete failures during graceful shutdown: THROW, EXIT, IGNORE.")
                .string_conf()
                .transform(|s| s.to_ascii_uppercase())
                .check_values(["THROW".to_string(), "EXIT".to_string(), "IGNORE".to_string()])
                .create_with_default("IGNORE".to_string())
        });

    // ---- Push / Fetch Heartbeats, Connections, Profiler, Quake ----

    pub static WORKER_PUSH_HEARTBEAT_ENABLED: LazyLock<ConfigEntry<bool>> = LazyLock::new(|| {
        build_conf("celeborn.worker.push.heartbeat.enabled")
            .categories(["worker"])
            .version("0.3.0")
            .doc("Enable heartbeat from worker to client when pushing data.")
            .boolean_conf()
            .create_with_default(false)
    });

    pub static WORKER_PUSH_COMPOSITEBUFFER_MAXCOMPONENTS: LazyLock<ConfigEntry<i32>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.push.compositeBuffer.maxComponents")
                .internal()
                .categories(["worker"])
                .version("0.3.0")
                .doc("Max components of composite flush buffer.")
                .int_conf()
                .create_with_default(128)
        });

    pub static WORKER_FETCH_HEARTBEAT_ENABLED: LazyLock<ConfigEntry<bool>> = LazyLock::new(|| {
        build_conf("celeborn.worker.fetch.heartbeat.enabled")
            .categories(["worker"])
            .version("0.3.0")
            .doc("Enable heartbeat from worker to client when fetching data.")
            .boolean_conf()
            .create_with_default(false)
    });

    pub static WORKER_ACTIVE_CONNECTION_MAX: LazyLock<OptionalConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.worker.activeConnection.max")
                .categories(["worker"])
                .version("0.3.1")
                .doc("Max active connections before worker reports highWorkload in heartbeat.")
                .long_conf()
                .create_optional()
        });

    pub static WORKER_JVM_PROFILER_ENABLED: LazyLock<ConfigEntry<bool>> = LazyLock::new(|| {
        build_conf("celeborn.worker.jvmProfiler.enabled")
            .categories(["worker"])
            .version("0.5.0")
            .doc("Turn on code profiling in workers.")
            .boolean_conf()
            .create_with_default(false)
    });

    pub static WORKER_JVM_PROFILER_OPTIONS: LazyLock<ConfigEntry<String>> = LazyLock::new(|| {
        build_conf("celeborn.worker.jvmProfiler.options")
            .categories(["worker"])
            .version("0.5.0")
            .doc("Options for async profiler.")
            .string_conf()
            .create_with_default(
                "event=wall,interval=10ms,alloc=2m,lock=10ms,chunktime=300s".to_string(),
            )
    });

    pub static WORKER_JVM_PROFILER_LOCAL_DIR: LazyLock<ConfigEntry<String>> = LazyLock::new(|| {
        build_conf("celeborn.worker.jvmProfiler.localDir")
            .categories(["worker"])
            .version("0.5.0")
            .doc("Local file system path where profiler output is saved.")
            .string_conf()
            .create_with_default(".".to_string())
    });

    pub static WORKER_JVM_QUAKE_ENABLED: LazyLock<ConfigEntry<bool>> = LazyLock::new(|| {
        build_conf("celeborn.worker.jvmQuake.enabled")
            .categories(["worker"])
            .version("0.4.0")
            .doc("Whether to enable worker jvm quake monitoring.")
            .boolean_conf()
            .create_with_default(false)
    });

    pub static WORKER_JVM_QUAKE_CHECK_INTERVAL: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.worker.jvmQuake.check.interval")
            .categories(["worker"])
            .version("0.4.0")
            .doc("Check interval for worker jvm quake.")
            .time_conf(TimeUnit::Milliseconds)
            .create_with_default_string("1s")
    });

    pub static WORKER_JVM_QUAKE_RUNTIME_WEIGHT: LazyLock<ConfigEntry<f64>> = LazyLock::new(|| {
        build_conf("celeborn.worker.jvmQuake.runtimeWeight")
            .categories(["worker"])
            .version("0.4.0")
            .doc("Runtime weight for jvm quake deficit calculation.")
            .double_conf()
            .create_with_default(5.0)
    });

    pub static WORKER_JVM_QUAKE_DUMP_THRESHOLD: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.worker.jvmQuake.dump.threshold")
            .categories(["worker"])
            .version("0.4.0")
            .doc("Heap dump threshold for worker jvm quake.")
            .time_conf(TimeUnit::Milliseconds)
            .create_with_default_string("30s")
    });

    pub static WORKER_JVM_QUAKE_KILL_THRESHOLD: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.worker.jvmQuake.kill.threshold")
            .categories(["worker"])
            .version("0.4.0")
            .doc("Kill threshold for worker jvm quake.")
            .time_conf(TimeUnit::Milliseconds)
            .create_with_default_string("60s")
    });

    pub static WORKER_JVM_QUAKE_DUMP_ENABLED: LazyLock<ConfigEntry<bool>> = LazyLock::new(|| {
        build_conf("celeborn.worker.jvmQuake.dump.enabled")
            .categories(["worker"])
            .version("0.4.0")
            .doc("Whether to heap dump during worker jvm quake.")
            .boolean_conf()
            .create_with_default(true)
    });

    pub static WORKER_JVM_QUAKE_DUMP_PATH: LazyLock<ConfigEntry<String>> = LazyLock::new(|| {
        build_conf("celeborn.worker.jvmQuake.dump.path")
            .categories(["worker"])
            .version("0.4.0")
            .doc("Path for worker jvm quake heap dump.")
            .string_conf()
            .transform(|s| {
                s.replace("<tmp>", &temp_dir_string())
                    .replace("<pid>", &std::process::id().to_string())
            })
            .create_with_default("<tmp>/jvm-quake/dump/<pid>".to_string())
    });

    pub static WORKER_JVM_QUAKE_EXIT_CODE: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.worker.jvmQuake.exitCode")
            .categories(["worker"])
            .version("0.4.0")
            .doc("Exit code for worker jvm quake.")
            .int_conf()
            .create_with_default(502)
    });

    // ---- Metrics System ----

    pub static METRICS_CONF: LazyLock<OptionalConfigEntry<String>> = LazyLock::new(|| {
        build_conf("celeborn.metrics.conf")
            .categories(["metrics"])
            .version("0.3.0")
            .doc("Custom metrics configuration file path.")
            .string_conf()
            .create_optional()
    });

    pub static METRICS_ENABLED: LazyLock<ConfigEntry<bool>> = LazyLock::new(|| {
        build_conf("celeborn.metrics.enabled")
            .categories(["metrics"])
            .version("0.2.0")
            .doc("When true, enable metrics system.")
            .boolean_conf()
            .create_with_default(true)
    });

    pub static METRICS_SAMPLE_RATE: LazyLock<ConfigEntry<f64>> = LazyLock::new(|| {
        build_conf("celeborn.metrics.sample.rate")
            .categories(["metrics"])
            .version("0.2.0")
            .doc("Controls timer metrics sampling rate in [0.0, 1.0].")
            .double_conf()
            .check_value(|&v| (0.0..=1.0).contains(&v), "Should be in [0.0, 1.0].")
            .create_with_default(1.0)
    });

    pub static METRICS_SLIDING_WINDOW_SIZE: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.metrics.timer.slidingWindow.size")
            .categories(["metrics"])
            .version("0.2.0")
            .doc("Sliding window size of timer metric.")
            .int_conf()
            .create_with_default(4096)
    });

    pub static METRICS_COLLECT_CRITICAL_ENABLED: LazyLock<ConfigEntry<bool>> =
        LazyLock::new(|| {
            build_conf("celeborn.metrics.collectPerfCritical.enabled")
                .categories(["metrics"])
                .version("0.2.0")
                .doc("Whether to collect performance-critical metrics.")
                .boolean_conf()
                .create_with_default(false)
        });

    pub static METRICS_CAPACITY: LazyLock<ConfigEntry<i32>> = LazyLock::new(|| {
        build_conf("celeborn.metrics.capacity")
            .categories(["metrics"])
            .version("0.2.0")
            .doc("Maximum number of metrics a source can output.")
            .int_conf()
            .create_with_default(4096)
    });

    pub static METRICS_EXTRA_LABELS: LazyLock<ConfigEntry<Vec<String>>> = LazyLock::new(|| {
        build_conf("celeborn.metrics.extraLabels")
            .categories(["metrics"])
            .version("0.3.0")
            .doc("Extra metric labels as `<k1>=<v1>[,<k2>=<v2>]*`.")
            .string_conf()
            .into_sequence()
            .check_value(
                |labels| labels.iter().all(|l| parse_key_value_pair(l).is_ok()),
                "Allowed pattern is: `<label1_key>=<label1_value>[,<label2_key>=<label2_value>]*`",
            )
            .create_with_default(Vec::new())
    });

    pub static METRICS_WORKER_APP_TOP_RESOURCE_CONSUMPTION_COUNT: LazyLock<ConfigEntry<i32>> =
        LazyLock::new(|| {
            build_conf("celeborn.metrics.worker.app.topResourceConsumption.count")
                .categories(["metrics"])
                .version("0.6.0")
                .doc("Size of top resource consumption applications list on worker.")
                .int_conf()
                .create_with_default(0)
        });

    pub static METRICS_WORKER_APP_TOP_RESOURCE_CONSUMPTION_BYTES_WRITTEN_THRESHOLD: LazyLock<
        ConfigEntry<i64>,
    > = LazyLock::new(|| {
        build_conf("celeborn.metrics.worker.app.topResourceConsumption.bytesWrittenThreshold")
            .categories(["metrics"])
            .version("0.6.0")
            .doc("Bytes written threshold for top resource consumption applications list.")
            .bytes_conf(ByteUnit::Byte)
            .create_with_default(0)
    });

    pub static METRICS_WORKER_PAUSE_SPENT_TIME_FORCE_APPEND_THRESHOLD: LazyLock<ConfigEntry<i32>> =
        LazyLock::new(|| {
            build_conf("celeborn.metrics.worker.pauseSpentTime.forceAppend.threshold")
                .categories(["metrics"])
                .doc("Force append worker pause spent time threshold.")
                .int_conf()
                .create_with_default(10)
        });

    pub static METRICS_PROMETHEUS_PATH: LazyLock<ConfigEntry<String>> = LazyLock::new(|| {
        build_conf("celeborn.metrics.prometheus.path")
            .categories(["metrics"])
            .version("0.4.0")
            .doc("URI context path of prometheus metrics HTTP server.")
            .string_conf()
            .check_value(|p| p.starts_with('/'), "Context path must start with '/'")
            .create_with_default("/metrics/prometheus".to_string())
    });

    pub static METRICS_JSON_PATH: LazyLock<ConfigEntry<String>> = LazyLock::new(|| {
        build_conf("celeborn.metrics.json.path")
            .categories(["metrics"])
            .version("0.4.0")
            .doc("URI context path of JSON metrics HTTP server.")
            .string_conf()
            .check_value(|p| p.starts_with('/'), "Context path must start with '/'")
            .create_with_default("/metrics/json".to_string())
    });

    pub static METRICS_JSON_PRETTY_ENABLED: LazyLock<ConfigEntry<bool>> = LazyLock::new(|| {
        build_conf("celeborn.metrics.json.pretty.enabled")
            .categories(["metrics"])
            .version("0.4.0")
            .doc("When true, view metrics in pretty JSON format.")
            .boolean_conf()
            .create_with_default(true)
    });

    pub static METRICS_WORKER_APP_LEVEL_ENABLED: LazyLock<ConfigEntry<bool>> =
        LazyLock::new(|| {
            build_conf("celeborn.metrics.worker.appLevel.enabled")
                .categories(["metrics"])
                .version("0.6.0")
                .doc("When true, enable worker application-level metrics.")
                .boolean_conf()
                .create_with_default(true)
        });

    pub static METRICS_LOGGERSINK_SCRAPE_INTERVAL: LazyLock<ConfigEntry<i64>> =
        LazyLock::new(|| {
            build_conf("celeborn.metrics.loggerSink.scrape.interval")
                .categories(["metrics"])
                .version("0.6.0")
                .doc("Interval of logger sink to scrape its own metrics.")
                .time_conf(TimeUnit::Milliseconds)
                .create_with_default_string("30min")
        });

    pub static METRICS_LOGGERSINK_SCRAPE_OUTPUT_ENABLED: LazyLock<ConfigEntry<bool>> =
        LazyLock::new(|| {
            build_conf("celeborn.metrics.loggerSink.output.enabled")
                .categories(["metrics"])
                .version("0.6.0")
                .doc("Whether to output scraped metrics to the logger.")
                .boolean_conf()
                .create_with_default(false)
        });

    // ---- Redaction, Logging, Container Info, Worker Test Hooks ----

    pub static SECRET_REDACTION_PATTERN: LazyLock<ConfigEntry<Regex>> = LazyLock::new(|| {
        build_conf("celeborn.redaction.regex")
            .categories(["master", "worker"])
            .version("0.5.0")
            .doc("Regex identifying sensitive config keys or values to redact.")
            .regex_conf()
            .create_with_default(Regex::new(DEFAULT_REDACTION_REGEX).expect("valid default regex"))
    });

    pub static LOG_CELEBORN_CONF_ENABLED: LazyLock<ConfigEntry<bool>> = LazyLock::new(|| {
        build_conf("celeborn.logConf.enabled")
            .categories(["master", "worker"])
            .version("0.5.0")
            .doc("When true, log the CelebornConf for debugging purposes.")
            .boolean_conf()
            .create_with_default(false)
    });

    pub static CONTAINER_INFO_PROVIDER: LazyLock<ConfigEntry<String>> = LazyLock::new(|| {
        build_conf("celeborn.container.info.provider")
            .categories(["master", "worker"])
            .version("0.6.0")
            .doc("ContainerInfoProvider class name.")
            .string_conf()
            .create_with_default(
                "org.apache.celeborn.server.common.container.DefaultContainerInfoProvider"
                    .to_string(),
            )
    });

    pub static TEST_MOCK_COMMIT_FILES_FAILURE: LazyLock<ConfigEntry<bool>> = LazyLock::new(|| {
        build_conf("celeborn.test.mockCommitFilesFailure")
            .internal()
            .categories(["test", "client", "worker"])
            .version("0.3.2")
            .doc("Fail commit files request for test.")
            .boolean_conf()
            .create_with_default(false)
    });

    pub static CLIENT_PUSH_DATA_TIMEOUT: LazyLock<ConfigEntry<i64>> = LazyLock::new(|| {
        build_conf("celeborn.client.push.timeout")
            .with_alternative("celeborn.push.data.timeout")
            .categories(["client"])
            .version("0.3.0")
            .doc(
                "Timeout for a task to push data rpc message. This value should better be more \
                 than twice of `celeborn.<module>.push.timeoutCheck.interval`.",
            )
            .time_conf(TimeUnit::Milliseconds)
            .check_value(|&v| v > 0, "Value must be positive!")
            .create_with_default_string("120s")
    });

    pub static TEST_CLIENT_PUSH_PRIMARY_DATA_TIMEOUT: LazyLock<ConfigEntry<bool>> =
        LazyLock::new(|| {
            build_conf("celeborn.test.worker.pushPrimaryDataTimeout")
                .with_alternative("celeborn.test.pushMasterDataTimeout")
                .internal()
                .categories(["test", "worker"])
                .version("0.3.0")
                .doc("Whether to test push primary data timeout.")
                .boolean_conf()
                .create_with_default(false)
        });

    pub static TEST_WORKER_PUSH_REPLICA_DATA_TIMEOUT: LazyLock<ConfigEntry<bool>> =
        LazyLock::new(|| {
            build_conf("celeborn.test.worker.pushReplicaDataTimeout")
                .internal()
                .categories(["test", "worker"])
                .version("0.3.0")
                .doc("Whether to test push replica data timeout.")
                .boolean_conf()
                .create_with_default(false)
        });

    pub static TEST_ALTERNATIVE: LazyLock<OptionalConfigEntry<String>> = LazyLock::new(|| {
        build_conf("celeborn.test.alternative.key")
            .with_alternative("celeborn.test.alternative.deprecatedKey")
            .internal()
            .categories(["test"])
            .version("0.3.0")
            .string_conf()
            .create_optional()
    });

    pub static TEST_RPC_ENDPOINT_VERIFIER_SEPARATE: LazyLock<ConfigEntry<bool>> =
        LazyLock::new(|| {
            build_conf("celeborn.test.RpcEndpointVerifier.separate.enabled")
                .internal()
                .categories(["test", "rpc"])
                .version("0.7.0")
                .doc("Test processing RpcEndpointVerifier requests separately.")
                .boolean_conf()
                .create_with_default(false)
        });
}

// ---------------------------------------------------------------------------
// Eager Entry Catalog (ensures alternatives & global registry are always warm)
// ---------------------------------------------------------------------------

struct ConfCatalog {
    entries_by_key: HashMap<String, ConfigEntryMeta>,
    configs_with_alternatives: HashMap<String, Vec<AlternateConfig>>,
    all_alternatives: HashMap<String, (String, AlternateConfig)>,
}

impl ConfCatalog {
    fn register_entry<T: Clone + Send + Sync + 'static>(&mut self, entry: &ConfigEntry<T>) {
        let meta = entry.meta();
        let key = entry.key().to_string();
        let version = entry.version().to_string();

        for alt in entry.alternatives() {
            let alt_cfg = AlternateConfig {
                key: alt.key.clone(),
                version: version.clone(),
                translator: alt.translator.clone(),
            };
            self.configs_with_alternatives
                .entry(key.clone())
                .or_default()
                .push(alt_cfg.clone());
            self.all_alternatives
                .insert(alt.key.clone(), (key.clone(), alt_cfg));
        }
        self.entries_by_key.insert(key, meta);
    }
}

static CONF_CATALOG: LazyLock<ConfCatalog> = LazyLock::new(|| {
    use entries::*;
    let mut catalog = ConfCatalog {
        entries_by_key: HashMap::new(),
        configs_with_alternatives: HashMap::new(),
        all_alternatives: HashMap::new(),
    };

    // Network & RPC
    catalog.register_entry(NETWORK_BIND_PREFER_IP.as_ref());
    catalog.register_entry(&NETWORK_ADVERTISE_PREFER_IP);
    catalog.register_entry(&NETWORK_WILDCARD_ADDRESS_BIND);
    catalog.register_entry(NETWORK_TIMEOUT.as_ref());
    catalog.register_entry(NETWORK_CONNECT_TIMEOUT.as_ref());
    catalog.register_entry(&NETWORK_MEMORY_ALLOCATOR_ALLOW_CACHE);
    catalog.register_entry(&NETWORK_MEMORY_ALLOCATOR_TYPE);
    catalog.register_entry(&NETWORK_MEMORY_ALLOCATOR_SHARE);
    catalog.register_entry(&NETWORK_MEMORY_ALLOCATOR_ARENAS);
    catalog.register_entry(&NETWORK_MEMORY_ALLOCATOR_VERBOSE_METRIC);
    catalog.register_entry(&PORT_MAX_RETRY);
    catalog.register_entry(&RPC_IO_THREADS);
    catalog.register_entry(&RPC_CONNECT_THREADS);
    catalog.register_entry(&RPC_LOOKUP_TIMEOUT);
    catalog.register_entry(RPC_ASK_TIMEOUT.as_ref());
    catalog.register_entry(&RPC_RETRY_WAIT);
    catalog.register_entry(RPC_DISPATCHER_THREADS.as_ref());
    catalog.register_entry(&RPC_INBOX_CAPACITY);
    catalog.register_entry(&RPC_ROLE_DISPATCHER_THREADS);
    catalog.register_entry(&RPC_SLOW_THRESHOLD);
    catalog.register_entry(&RPC_SLOW_INTERVAL);
    catalog.register_entry(&RPC_SUMMARY_DUMP_INTERVAL);
    catalog.register_entry(&ENDPOINT_VERIFIER_SEPARATE_ENABLED);
    catalog.register_entry(&MAX_DEFAULT_NETTY_THREADS);
    catalog.register_entry(&MAX_CHUNKS_BEING_TRANSFERRED);

    // Per-module transport
    catalog.register_entry(&NETWORK_IO_MODE);
    catalog.register_entry(&NETWORK_IO_PREFER_DIRECT_BUFS);
    catalog.register_entry(&NETWORK_IO_CONNECT_TIMEOUT);
    catalog.register_entry(&NETWORK_IO_CONNECTION_TIMEOUT);
    catalog.register_entry(&NETWORK_IO_NUM_CONNECTIONS_PER_PEER);
    catalog.register_entry(&NETWORK_IO_BACKLOG);
    catalog.register_entry(&NETWORK_IO_THREADS);
    catalog.register_entry(&NETWORK_IO_SERVER_THREADS);
    catalog.register_entry(&NETWORK_IO_CLIENT_THREADS);
    catalog.register_entry(&NETWORK_IO_CLIENT_CONFLICT_AVOID_CHOOSER_ENABLE);
    catalog.register_entry(&NETWORK_IO_RECEIVE_BUFFER);
    catalog.register_entry(&NETWORK_IO_SEND_BUFFER);
    catalog.register_entry(&NETWORK_IO_MAX_RETRIES);
    catalog.register_entry(&NETWORK_IO_RETRY_WAIT);
    catalog.register_entry(&NETWORK_IO_LAZY_FD);
    catalog.register_entry(&NETWORK_IO_STORAGE_MEMORY_MAP_THRESHOLD);
    catalog.register_entry(&NETWORK_IO_SASL_TIMEOUT);
    catalog.register_entry(&PUSH_TIMEOUT_CHECK_INTERVAL);
    catalog.register_entry(&PUSH_TIMEOUT_CHECK_THREADS);
    catalog.register_entry(&FETCH_TIMEOUT_CHECK_INTERVAL);
    catalog.register_entry(&FETCH_TIMEOUT_CHECK_THREADS);
    catalog.register_entry(&CHANNEL_HEARTBEAT_INTERVAL);

    // TLS / SSL
    catalog.register_entry(&SSL_ENABLED);
    catalog.register_entry(&SSL_PROTOCOL);
    catalog.register_entry(&SSL_ENABLED_CIPHERS);
    catalog.register_entry(&SSL_KEY_STORE);
    catalog.register_entry(&SSL_KEY_STORE_PASSWORD);
    catalog.register_entry(&SSL_TRUST_STORE);
    catalog.register_entry(&SSL_TRUST_STORE_PASSWORD);
    catalog.register_entry(&SSL_TRUST_STORE_RELOADING_ENABLED);
    catalog.register_entry(&SSL_TRUST_STORE_RELOAD_INTERVAL_MS);
    catalog.register_entry(&MAX_SSL_ENCRYPTED_BLOCK_SIZE);
    catalog.register_entry(&AUTO_SSL_ENABLED);
    catalog.register_entry(&SSL_HANDSHAKE_TIMEOUT_MS);

    // Auth / Internal Port / Serializer Security
    catalog.register_entry(&INTERNAL_PORT_ENABLED);
    catalog.register_entry(&AUTH_ENABLED);
    catalog.register_entry(&WORKER_APPLICATION_REGISTRY_CACHE_SIZE);
    catalog.register_entry(&MASTER_INTERNAL_ENDPOINTS);
    catalog.register_entry(&WORKER_INTERNAL_PORT);
    catalog.register_entry(&SERIALIZER_DESERIALIZATION_FILTER_ENABLED);
    catalog.register_entry(&SERIALIZER_DESERIALIZATION_FILTER_ALLOWED_PACKAGES);
    catalog.register_entry(&SERIALIZER_DESERIALIZATION_FILTER_MAX_DEPTH);
    catalog.register_entry(&SERIALIZER_DESERIALIZATION_FILTER_MAX_ARRAY_LENGTH);
    catalog.register_entry(&SERIALIZER_DESERIALIZATION_FILTER_MAX_REFERENCES);
    catalog.register_entry(&SERIALIZER_DESERIALIZATION_FILTER_MAX_STREAM_BYTES);

    // Master endpoints & cluster
    catalog.register_entry(&CLUSTER_NAME);
    catalog.register_entry(&MASTER_HOST);
    catalog.register_entry(&MASTER_ENDPOINTS_RESOLVER);
    catalog.register_entry(&MASTER_ENDPOINTS);
    catalog.register_entry(&MASTER_CLIENT_RPC_ASK_TIMEOUT);
    catalog.register_entry(&MASTER_CLIENT_MAX_RETRIES);
    catalog.register_entry(&HA_ENABLED);
    catalog.register_entry(&WORKER_HEARTBEAT_TIMEOUT);
    catalog.register_entry(&APPLICATION_HEARTBEAT_TIMEOUT);
    catalog.register_entry(&DFS_EXPIRE_DIRS_TIMEOUT);
    catalog.register_entry(&WORKER_UNAVAILABLE_INFO_EXPIRE_TIMEOUT);
    catalog.register_entry(&ESTIMATED_PARTITION_SIZE_INITIAL_SIZE);
    catalog.register_entry(&ESTIMATED_PARTITION_SIZE_MAX_SIZE);
    catalog.register_entry(&ESTIMATED_PARTITION_SIZE_MIN_SIZE);
    catalog.register_entry(&RACKRESOLVER_REFRESH_INTERVAL);

    // Dynamic config
    catalog.register_entry(&DYNAMIC_CONFIG_STORE_BACKEND);
    catalog.register_entry(&DYNAMIC_CONFIG_REFRESH_INTERVAL);
    catalog.register_entry(&DYNAMIC_CONFIG_STORE_FS_PATH);
    catalog.register_entry(&DYNAMIC_CONFIG_STORE_DB_FETCH_PAGE_SIZE);
    catalog.register_entry(&DYNAMIC_CONFIG_STORE_DB_HIKARI_DRIVER_CLASS_NAME);
    catalog.register_entry(&DYNAMIC_CONFIG_STORE_DB_HIKARI_JDBC_URL);
    catalog.register_entry(&DYNAMIC_CONFIG_STORE_DB_HIKARI_USERNAME);
    catalog.register_entry(&DYNAMIC_CONFIG_STORE_DB_HIKARI_PASSWORD);
    catalog.register_entry(&DYNAMIC_CONFIG_STORE_DB_HIKARI_CONNECTION_TIMEOUT);
    catalog.register_entry(&DYNAMIC_CONFIG_STORE_DB_HIKARI_IDLE_TIMEOUT);
    catalog.register_entry(&DYNAMIC_CONFIG_STORE_DB_HIKARI_MAX_LIFETIME);
    catalog.register_entry(&DYNAMIC_CONFIG_STORE_DB_HIKARI_MAXIMUM_POOL_SIZE);

    // Storage & working dirs & remote tiers
    catalog.register_entry(&ACTIVE_STORAGE_TYPES);
    catalog.register_entry(&SHUFFLE_CHUNK_SIZE);
    catalog.register_entry(&WORKER_PARTITION_SPLIT_ENABLED);
    catalog.register_entry(&WORKER_PARTITION_SPLIT_MIN_SIZE);
    catalog.register_entry(&WORKER_PARTITION_SPLIT_MAX_SIZE);
    catalog.register_entry(&WORKER_STORAGE_DIRS);
    catalog.register_entry(&WORKER_WORKING_DIR);
    catalog.register_entry(&WORKER_STORAGE_BASE_DIR_PREFIX);
    catalog.register_entry(&WORKER_STORAGE_BASE_DIR_COUNT);
    catalog.register_entry(&WORKER_STORAGE_BASE_DIR_DISK_TYPE);
    catalog.register_entry(&WORKER_STORAGE_EXPIRE_DIR_TIMEOUT);
    catalog.register_entry(&HDFS_DIR);
    catalog.register_entry(&HDFS_STORAGE_KERBEROS_PRINCIPAL);
    catalog.register_entry(&HDFS_STORAGE_KERBEROS_KEYTAB);
    catalog.register_entry(&S3_DIR);
    catalog.register_entry(&S3_ENDPOINT_REGION);
    catalog.register_entry(&S3_MPU_MAX_RETRIES);
    catalog.register_entry(&S3_MPU_BASE_DELAY);
    catalog.register_entry(&S3_MPU_MAX_BACKOFF);
    catalog.register_entry(&OSS_DIR);
    catalog.register_entry(&OSS_ENDPOINT);
    catalog.register_entry(&OSS_ACCESS_KEY);
    catalog.register_entry(&OSS_SECRET_KEY);
    catalog.register_entry(&OSS_IGNORE_CREDENTIALS);
    catalog.register_entry(&WORKER_STORAGE_CREATE_FILE_POLICY);
    catalog.register_entry(&WORKER_STORAGE_EVICT_POLICY);
    catalog.register_entry(&WORKER_DISK_RESERVE_SIZE);
    catalog.register_entry(&WORKER_DISK_RESERVE_RATIO);
    catalog.register_entry(&WORKER_DISK_CLEAN_THREADS);
    catalog.register_entry(&WORKER_CHECK_FILE_CLEAN_MAX_RETRIES);
    catalog.register_entry(&WORKER_CHECK_FILE_CLEAN_TIMEOUT);

    // HTTP server, auth, SSL
    catalog.register_entry(&WORKER_HTTP_HOST);
    catalog.register_entry(&WORKER_HTTP_PORT);
    catalog.register_entry(&WORKER_HTTP_MAX_WORKER_THREADS);
    catalog.register_entry(&WORKER_HTTP_STOP_TIMEOUT);
    catalog.register_entry(&WORKER_HTTP_IDLE_TIMEOUT);
    catalog.register_entry(&WORKER_HTTP_AUTH_SUPPORTED_SCHEMES);
    catalog.register_entry(&WORKER_HTTP_SPNEGO_KEYTAB);
    catalog.register_entry(&WORKER_HTTP_SPNEGO_PRINCIPAL);
    catalog.register_entry(&WORKER_HTTP_PROXY_CLIENT_IP_HEADER);
    catalog.register_entry(&WORKER_HTTP_AUTH_BASIC_PROVIDER);
    catalog.register_entry(&WORKER_HTTP_AUTH_BEARER_PROVIDER);
    catalog.register_entry(&WORKER_HTTP_AUTH_ADMINISTERS);
    catalog.register_entry(&HTTP_AUTH_BYPASS_API_PATHS);
    catalog.register_entry(&WORKER_HTTP_SSL_ENABLED);
    catalog.register_entry(&WORKER_HTTP_SSL_KEYSTORE_PATH);
    catalog.register_entry(&WORKER_HTTP_SSL_KEYSTORE_PASSWORD);
    catalog.register_entry(&WORKER_HTTP_SSL_KEYSTORE_TYPE);
    catalog.register_entry(&WORKER_HTTP_SSL_KEYSTORE_ALGORITHM);
    catalog.register_entry(&WORKER_HTTP_SSL_DISALLOWED_PROTOCOLS);
    catalog.register_entry(&WORKER_HTTP_SSL_INCLUDE_CIPHER_SUITES);

    // Worker core, ports, replication, commit, clean
    catalog.register_entry(&WORKER_RPC_PORT);
    catalog.register_entry(&WORKER_PUSH_PORT);
    catalog.register_entry(&WORKER_FETCH_PORT);
    catalog.register_entry(&WORKER_REPLICATE_PORT);
    catalog.register_entry(&WORKER_PUSH_IO_THREADS);
    catalog.register_entry(&WORKER_FETCH_IO_THREADS);
    catalog.register_entry(&WORKER_REPLICATE_IO_THREADS);
    catalog.register_entry(&WORKER_REGISTER_TIMEOUT);
    catalog.register_entry(&WORKER_CLOSE_IDLE_CONNECTIONS);
    catalog.register_entry(&WORKER_REPLICATE_FAST_FAIL_DURATION);
    catalog.register_entry(&WORKER_REPLICATE_RANDOM_CONNECTION_ENABLED);
    catalog.register_entry(&WORKER_REPLICATE_THREADS);
    catalog.register_entry(&WORKER_COMMIT_THREADS);
    catalog.register_entry(&WORKER_COMMIT_FILES_CHECK_INTERVAL);
    catalog.register_entry(&WORKER_COMMIT_FILES_FSYNC);
    catalog.register_entry(&WORKER_CLEAN_THREADS);
    catalog.register_entry(&WORKER_SHUFFLE_COMMIT_TIMEOUT);
    catalog.register_entry(&WORKER_REUSE_HDFS_OUTPUT_STREAM_ENABLED);
    catalog.register_entry(&WORKER_FLUSH_REUSE_COPY_BUFFER_ENABLED);
    catalog.register_entry(&WORKER_DFS_REPLICATION_FACTOR);

    // Sorter
    catalog.register_entry(WORKER_PARTITION_SORTER_SORT_TIMEOUT.as_ref());
    catalog.register_entry(&WORKER_PARTITION_SORTER_SORT_TIME_LOG_THRESHOLD);
    catalog.register_entry(&WORKER_PARTITION_SORTER_THREADS);
    catalog.register_entry(&WORKER_PARTITION_SORTER_INDEX_CACHE_MAX_WEIGHT);
    catalog.register_entry(&WORKER_PARTITION_SORTER_INDEX_CACHE_EXPIRE);
    catalog.register_entry(&WORKER_PARTITION_SORTER_RESERVED_MEMORY_PER_PARTITION);
    catalog.register_entry(&WORKER_PARTITION_SORTER_PREFETCH_ENABLED);
    catalog.register_entry(&WORKER_SHUFFLE_BLOCK_COMPACTION_FACTOR);
    catalog.register_entry(&WORKER_PARTITION_SORTER_DIRECT_MEMORY_RATIO_THRESHOLD);

    // Flusher & writer
    catalog.register_entry(&WORKER_FLUSHER_BUFFER_SIZE);
    catalog.register_entry(&WORKER_HDFS_FLUSHER_BUFFER_SIZE);
    catalog.register_entry(&WORKER_S3_FLUSHER_BUFFER_SIZE);
    catalog.register_entry(&WORKER_OSS_FLUSHER_BUFFER_SIZE);
    catalog.register_entry(&WORKER_WRITER_CLOSE_TIMEOUT);
    catalog.register_entry(&WORKER_FLUSHER_THREADS);
    catalog.register_entry(&WORKER_FLUSHER_HDD_THREADS);
    catalog.register_entry(&WORKER_FLUSHER_SSD_THREADS);
    catalog.register_entry(&WORKER_FLUSHER_HDFS_THREADS);
    catalog.register_entry(&WORKER_FLUSHER_S3_THREADS);
    catalog.register_entry(&WORKER_FLUSHER_OSS_THREADS);
    catalog.register_entry(&WORKER_FLUSHER_SHUTDOWN_TIMEOUT);
    catalog.register_entry(&WORKER_FLUSHER_LOCAL_GATHER_API_ENABLED);
    catalog.register_entry(&WORKER_WRITER_CREATE_MAX_ATTEMPTS);
    catalog.register_entry(&WORKER_WRITER_CREATE_PARALLEL_ENABLED);
    catalog.register_entry(&WORKER_WRITER_CREATE_PARALLEL_THREADS);
    catalog.register_entry(&WORKER_WRITER_CREATE_PARALLEL_TIMEOUT);
    catalog.register_entry(&WORKER_WRITER_HDFS_CREATE_AUXILIARY_FILE_MAX_RETRIES);
    catalog.register_entry(&WORKER_WRITER_HDFS_CREATE_AUXILIARY_FILE_RETRY_WAIT);

    // Disk monitor
    catalog.register_entry(&WORKER_DISKTIME_SLIDINGWINDOW_SIZE);
    catalog.register_entry(&WORKER_DISKTIME_SLIDINGWINDOW_MINFLUSHCOUNT);
    catalog.register_entry(&WORKER_DISKTIME_SLIDINGWINDOW_MINFETCHCOUNT);
    catalog.register_entry(&WORKER_DISK_MONITOR_ENABLED);
    catalog.register_entry(&WORKER_DEVICE_STATUS_CHECK_TIMEOUT);
    catalog.register_entry(&WORKER_DISK_MONITOR_CHECKLIST);
    catalog.register_entry(&WORKER_DISK_MONITOR_CHECK_INTERVAL);
    catalog.register_entry(&WORKER_DISK_MONITOR_SYS_BLOCK_DIR);
    catalog.register_entry(&WORKER_DISK_MONITOR_NOTIFY_ERROR_THRESHOLD);
    catalog.register_entry(&WORKER_DISK_MONITOR_NOTIFY_ERROR_EXPIRE_TIMEOUT);

    // Memory manager & read buffer
    catalog.register_entry(&WORKER_DIRECT_MEMORY_CHECK_INTERVAL);
    catalog.register_entry(&WORKER_PINNED_MEMORY_CHECK_ENABLED);
    catalog.register_entry(&WORKER_PINNED_MEMORY_CHECK_INTERVAL);
    catalog.register_entry(&WORKER_PINNED_MEMORY_RESUME_KEEP_TIME);
    catalog.register_entry(&WORKER_DIRECT_MEMORY_REPORT_INTERVAL);
    catalog.register_entry(&WORKER_DIRECT_MEMORY_TRIM_CHANNEL_WAIT_INTERVAL);
    catalog.register_entry(&WORKER_DIRECT_MEMORY_TRIM_FLUSH_WAIT_INTERVAL);
    catalog.register_entry(&WORKER_DIRECT_MEMORY_RATIO_FOR_READ_BUFFER);
    catalog.register_entry(&WORKER_DIRECT_MEMORY_RATIO_FOR_MEMORY_FILE_STORAGE);
    catalog.register_entry(&WORKER_DIRECT_MEMORY_RATIO_PAUSE_RECEIVE);
    catalog.register_entry(&WORKER_DIRECT_MEMORY_RATIO_PAUSE_REPLICATE);
    catalog.register_entry(&WORKER_DIRECT_MEMORY_RATIO_RESUME);
    catalog.register_entry(&WORKER_PINNED_MEMORY_RATIO_RESUME);
    catalog.register_entry(&WORKER_MEMORY_FILE_STORAGE_MAX_FILE_SIZE);
    catalog.register_entry(&WORKER_MEMORY_FILE_STORAGE_EVICT_AGGRESSIVE_MODE_ENABLED);
    catalog.register_entry(&WORKER_MEMORY_FILE_STORAGE_EVICT_RATIO);
    catalog.register_entry(&WORKER_PUSH_DATA_MERGE_BUFFER_ENABLED);
    catalog.register_entry(&WORKER_DIRECT_MEMORY_RATIO_TO_MERGE_BUFFER);
    catalog.register_entry(&WORKER_PARTITION_READ_BUFFERS_MIN);
    catalog.register_entry(&WORKER_PARTITION_READ_BUFFERS_MAX);
    catalog.register_entry(&WORKER_BUFFERSTREAM_THREADS_PER_MOUNTPOINT);
    catalog.register_entry(&WORKER_READBUFFER_ALLOCATIONWAIT);
    catalog.register_entry(&WORKER_READBUFFER_PROCESS_TIMEOUT);
    catalog.register_entry(&WORKER_READBUFFER_TARGET_RATIO);
    catalog.register_entry(&WORKER_READBUFFER_TARGET_UPDATE_INTERVAL);
    catalog.register_entry(&WORKER_READBUFFER_TARGET_NOTIFY_THRESHOLD);
    catalog.register_entry(&WORKER_READBUFFERS_TOTRIGGERREAD_MIN);
    catalog.register_entry(&WORKER_READBUFFER_CHECK_THREAD_INTERVAL);

    // Congestion control
    catalog.register_entry(&WORKER_CONGESTION_CONTROL_ENABLED);
    catalog.register_entry(&WORKER_CONGESTION_CONTROL_SAMPLE_TIME_WINDOW);
    catalog.register_entry(&WORKER_CONGESTION_CONTROL_DISK_BUFFER_LOW_WATERMARK);
    catalog.register_entry(&WORKER_CONGESTION_CONTROL_DISK_BUFFER_HIGH_WATERMARK);
    catalog.register_entry(&WORKER_CONGESTION_CONTROL_USER_PRODUCE_SPEED_LOW_WATERMARK);
    catalog.register_entry(&WORKER_CONGESTION_CONTROL_USER_PRODUCE_SPEED_HIGH_WATERMARK);
    catalog.register_entry(&WORKER_CONGESTION_CONTROL_WORKER_PRODUCE_SPEED_LOW_WATERMARK);
    catalog.register_entry(&WORKER_CONGESTION_CONTROL_WORKER_PRODUCE_SPEED_HIGH_WATERMARK);
    catalog.register_entry(&WORKER_CONGESTION_CONTROL_USER_INACTIVE_INTERVAL);
    catalog.register_entry(&WORKER_CONGESTION_CONTROL_CHECK_INTERVAL);

    // Decommission & graceful shutdown / recovery
    catalog.register_entry(&WORKER_DECOMMISSION_CHECK_INTERVAL);
    catalog.register_entry(&WORKER_DECOMMISSION_FORCE_EXIT_TIMEOUT);
    catalog.register_entry(&WORKER_GRACEFUL_SHUTDOWN_ENABLED);
    catalog.register_entry(&WORKER_GRACEFUL_SHUTDOWN_TIMEOUT);
    catalog.register_entry(&WORKER_CHECK_SLOTS_FINISHED_INTERVAL);
    catalog.register_entry(&WORKER_CHECK_SLOTS_FINISHED_TIMEOUT);
    catalog.register_entry(&WORKER_GRACEFUL_SHUTDOWN_RECOVER_PATH);
    catalog.register_entry(&WORKER_GRACEFUL_SHUTDOWN_RECOVER_DB_BACKEND);
    catalog.register_entry(&WORKER_RECOVERDB_ROCKSDB_AUTORECOVERY_ENABLED);
    catalog.register_entry(&WORKER_RECOVERDB_ROCKSDB_COMPRESSION);
    catalog.register_entry(&WORKER_RECOVERDB_ROCKSDB_BOTTOMMOST_COMPRESSION);
    catalog.register_entry(&WORKER_RECOVERDB_ROCKSDB_BLOOMFILTER_BITSPERKEY);
    catalog.register_entry(&WORKER_PARTITION_SORTER_SHUTDOWN_TIMEOUT);
    catalog.register_entry(&WORKER_GRACEFUL_SHUTDOWN_SAVE_COMMITTED_FILEINFO_INTERVAL);
    catalog.register_entry(&WORKER_GRACEFUL_SHUTDOWN_SAVE_COMMITTED_FILEINFO_SYNC);
    catalog.register_entry(&WORKER_GRACEFUL_SHUTDOWN_DB_DELETE_FAILURE_POLICY);

    // Heartbeats, connections, profiler, quake
    catalog.register_entry(&WORKER_PUSH_HEARTBEAT_ENABLED);
    catalog.register_entry(&WORKER_PUSH_COMPOSITEBUFFER_MAXCOMPONENTS);
    catalog.register_entry(&WORKER_FETCH_HEARTBEAT_ENABLED);
    catalog.register_entry(&WORKER_ACTIVE_CONNECTION_MAX);
    catalog.register_entry(&WORKER_JVM_PROFILER_ENABLED);
    catalog.register_entry(&WORKER_JVM_PROFILER_OPTIONS);
    catalog.register_entry(&WORKER_JVM_PROFILER_LOCAL_DIR);
    catalog.register_entry(&WORKER_JVM_QUAKE_ENABLED);
    catalog.register_entry(&WORKER_JVM_QUAKE_CHECK_INTERVAL);
    catalog.register_entry(&WORKER_JVM_QUAKE_RUNTIME_WEIGHT);
    catalog.register_entry(&WORKER_JVM_QUAKE_DUMP_THRESHOLD);
    catalog.register_entry(&WORKER_JVM_QUAKE_KILL_THRESHOLD);
    catalog.register_entry(&WORKER_JVM_QUAKE_DUMP_ENABLED);
    catalog.register_entry(&WORKER_JVM_QUAKE_DUMP_PATH);
    catalog.register_entry(&WORKER_JVM_QUAKE_EXIT_CODE);

    // Metrics
    catalog.register_entry(&METRICS_CONF);
    catalog.register_entry(&METRICS_ENABLED);
    catalog.register_entry(&METRICS_SAMPLE_RATE);
    catalog.register_entry(&METRICS_SLIDING_WINDOW_SIZE);
    catalog.register_entry(&METRICS_COLLECT_CRITICAL_ENABLED);
    catalog.register_entry(&METRICS_CAPACITY);
    catalog.register_entry(&METRICS_EXTRA_LABELS);
    catalog.register_entry(&METRICS_WORKER_APP_TOP_RESOURCE_CONSUMPTION_COUNT);
    catalog.register_entry(&METRICS_WORKER_APP_TOP_RESOURCE_CONSUMPTION_BYTES_WRITTEN_THRESHOLD);
    catalog.register_entry(&METRICS_WORKER_PAUSE_SPENT_TIME_FORCE_APPEND_THRESHOLD);
    catalog.register_entry(&METRICS_PROMETHEUS_PATH);
    catalog.register_entry(&METRICS_JSON_PATH);
    catalog.register_entry(&METRICS_JSON_PRETTY_ENABLED);
    catalog.register_entry(&METRICS_WORKER_APP_LEVEL_ENABLED);
    catalog.register_entry(&METRICS_LOGGERSINK_SCRAPE_INTERVAL);
    catalog.register_entry(&METRICS_LOGGERSINK_SCRAPE_OUTPUT_ENABLED);

    // Redaction, logging, container info, test
    catalog.register_entry(&SECRET_REDACTION_PATTERN);
    catalog.register_entry(&LOG_CELEBORN_CONF_ENABLED);
    catalog.register_entry(&CONTAINER_INFO_PROVIDER);
    catalog.register_entry(&CLIENT_PUSH_DATA_TIMEOUT);
    catalog.register_entry(&TEST_MOCK_COMMIT_FILES_FAILURE);
    catalog.register_entry(&TEST_CLIENT_PUSH_PRIMARY_DATA_TIMEOUT);
    catalog.register_entry(&TEST_WORKER_PUSH_REPLICA_DATA_TIMEOUT);
    catalog.register_entry(&TEST_ALTERNATIVE);
    catalog.register_entry(&TEST_RPC_ENDPOINT_VERIFIER_SEPARATE);

    catalog
});

fn ensure_catalog() -> &'static ConfCatalog {
    &CONF_CATALOG
}

/// Returns true if `key` is accepted when loading a properties file or map into `CelebornConf`.
fn is_loadable_celeborn_key(key: &str) -> bool {
    key.starts_with("celeborn.")
        || key == "worker.flush.reuseCopyBuffer.enabled"
        || key.starts_with("remote-shuffle.")
        || REMOVED_CONFIGS.contains_key(key)
}

/// Returns true if `key` belongs to a `celeborn.metrics.conf.*` wildcard entry.
pub fn is_metrics_conf_wildcard_key(key: &str) -> bool {
    key.starts_with("celeborn.metrics.conf.")
}

/// Returns true if `key` belongs to a non-worker namespace that workers safely ignore
/// (`celeborn.master.*`, `celeborn.client.*`, `celeborn.hadoop.*`, `celeborn.ratis.*`).
pub fn is_ignored_non_worker_namespace(key: &str) -> bool {
    key.starts_with("celeborn.master.")
        || key.starts_with("celeborn.client.")
        || key.starts_with("celeborn.hadoop.")
        || key.starts_with("celeborn.ratis.")
}

/// Looks up registered metadata for a known configuration key.
pub fn find_config_entry(key: &str) -> Option<ConfigEntryMeta> {
    let catalog = ensure_catalog();
    catalog
        .entries_by_key
        .get(key)
        .cloned()
        .or_else(|| global_config_registry().find(key))
}

/// Returns metadata for all registered configuration entries.
pub fn all_config_entries() -> Vec<ConfigEntryMeta> {
    let _ = ensure_catalog();
    global_config_registry().all_entries()
}

fn require_default_value_of_removed_conf(key: &str, value: &str) -> Result<()> {
    if let Some(removed) = REMOVED_CONFIGS.get(key) {
        if removed.default_value != Some(value) {
            return Err(CelebornError::invalid_config(format!(
                "The config '{}' was removed in v{}. {}",
                removed.key, removed.version, removed.comment
            )));
        }
    }
    Ok(())
}

fn log_deprecation_warning(key: &str) {
    if let Some(cfg) = DEPRECATED_CONFIGS.get(key) {
        warn!(
            "The configuration key '{}' has been deprecated in v{} and may be removed in the future. {}",
            key, cfg.version, cfg.deprecation_message
        );
        return;
    }

    let catalog = ensure_catalog();
    if let Some((new_key, alt)) = catalog.all_alternatives.get(key) {
        warn!(
            "The configuration key '{}' has been deprecated in v{} and may be removed in the future. Please use the new key '{}' instead.",
            key, alt.version, new_key
        );
    }
}

fn get_deprecated_config(key: &str, settings: &DashMap<String, String>) -> Option<String> {
    let catalog = ensure_catalog();
    let alts = catalog.configs_with_alternatives.get(key)?;
    for alt in alts {
        if let Some(val) = settings.get(&alt.key) {
            let raw = val.value();
            return Some(match &alt.translator {
                Some(t) => t(raw),
                None => raw.clone(),
            });
        }
    }
    None
}

// ---------------------------------------------------------------------------
// Internal ConfigProvider for CelebornConf
// ---------------------------------------------------------------------------

struct CelebornSettingsProvider {
    settings: Arc<DashMap<String, String>>,
}

impl ConfigProvider for CelebornSettingsProvider {
    fn get(&self, key: &str) -> Option<String> {
        if !key.starts_with("celeborn.") && key != "worker.flush.reuseCopyBuffer.enabled" {
            return None;
        }
        if let Some(v) = self.settings.get(key) {
            return Some(v.value().clone());
        }
        get_deprecated_config(key, &self.settings)
    }
}

// ---------------------------------------------------------------------------
// CelebornConf
// ---------------------------------------------------------------------------

/// Thread-safe Celeborn configuration container matching
/// `org.apache.celeborn.common.CelebornConf`.
///
/// Cloning a `CelebornConf` performs a deep copy of its underlying key-value map so per-module
/// clones (such as `TransportConf` initialization) never mutate the parent configuration.
pub struct CelebornConf {
    settings: Arc<DashMap<String, String>>,
    env_override: Option<EnvLookup>,
    system_props: Option<HashMap<String, String>>,
}

impl Default for CelebornConf {
    fn default() -> Self {
        Self::new()
    }
}

impl Clone for CelebornConf {
    fn clone(&self) -> Self {
        let cloned_map = Arc::new(DashMap::with_capacity(self.settings.len()));
        for entry in self.settings.iter() {
            cloned_map.insert(entry.key().clone(), entry.value().clone());
        }
        Self {
            settings: cloned_map,
            env_override: self.env_override.clone(),
            system_props: self.system_props.clone(),
        }
    }
}

impl fmt::Debug for CelebornConf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let redacted = self.get_all_redacted_map();
        f.debug_struct("CelebornConf")
            .field("settings", &redacted)
            .finish()
    }
}

impl CelebornConf {
    /// Creates an empty `CelebornConf` without reading properties files from disk.
    pub fn new() -> Self {
        let _ = ensure_catalog();
        Self {
            settings: Arc::new(DashMap::new()),
            env_override: None,
            system_props: None,
        }
    }

    /// Creates a `CelebornConf` and loads `celeborn-defaults.conf` if discoverable via
    /// `CELEBORN_CONF_DIR` or `CELEBORN_HOME/conf`.
    pub fn with_defaults() -> Result<Self> {
        let conf = Self::new();
        conf.load_default_properties(None)?;
        Ok(conf)
    }

    /// Creates a `CelebornConf` with an injected environment lookup closure (useful in tests).
    pub fn with_env<F>(lookup: F) -> Self
    where
        F: Fn(&str) -> Option<String> + Send + Sync + 'static,
    {
        let _ = ensure_catalog();
        Self {
            settings: Arc::new(DashMap::new()),
            env_override: Some(Arc::new(lookup)),
            system_props: None,
        }
    }

    /// Attaches custom `system:` properties for `${system:name}` substitution.
    pub fn with_system_props(mut self, props: HashMap<String, String>) -> Self {
        self.system_props = Some(props);
        self
    }

    /// Loads a new `CelebornConf` from the specified Java `.properties` file.
    pub fn from_file(path: impl AsRef<Path>) -> Result<Self> {
        let conf = Self::new();
        conf.load_from_file(path.as_ref())?;
        Ok(conf)
    }

    /// Parses Java `.properties` text into a new `CelebornConf`.
    pub fn from_properties_str(content: &str) -> Result<Self> {
        let conf = Self::new();
        conf.load_from_properties_str(content, true)?;
        Ok(conf)
    }

    fn reader(&self) -> ConfigReader {
        let provider = Arc::new(CelebornSettingsProvider {
            settings: Arc::clone(&self.settings),
        });
        let mut reader = ConfigReader::new(provider);
        if let Some(ref lookup) = self.env_override {
            let l = Arc::clone(lookup);
            reader.bind_env(Arc::new(EnvProvider::with_lookup(move |k| l(k))));
        }
        if let Some(ref props) = self.system_props {
            reader.bind_system(Arc::new(SystemProvider::from_map(props.clone())));
        }
        reader
    }

    /// Reads an environment variable, honoring any test override bound to this `CelebornConf`.
    pub fn getenv(&self, name: &str) -> Option<String> {
        match &self.env_override {
            Some(f) => f(name),
            None => std::env::var(name).ok(),
        }
    }

    #[inline]
    pub(crate) fn has_env_override(&self) -> bool {
        self.env_override.is_some()
    }

    // ---- Loading ----

    /// Loads `celeborn.*` (and `worker.flush.reuseCopyBuffer.enabled`) properties from an iterator
    /// of `(key, value)` pairs, ignoring unrelated non-Celeborn keys.
    pub fn load_from_map<I, K, V>(&self, props: I, silent: bool) -> Result<&Self>
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: AsRef<str>,
    {
        for (k, v) in props {
            let key = k.as_ref();
            if is_loadable_celeborn_key(key) {
                self.set_internal(key, v.as_ref(), silent)?;
            }
        }
        Ok(self)
    }

    /// Loads properties from `file_path` (e.g. `--properties-file`) or the default
    /// `celeborn-defaults.conf` (from `CELEBORN_CONF_DIR` / `CELEBORN_HOME/conf`), inserting only
    /// keys not already present (`set_if_missing`), matching `Utils.loadDefaultCelebornProperties`.
    ///
    /// Unknown keys and non-worker namespaces (`celeborn.master.*`, `celeborn.client.*`,
    /// `celeborn.hadoop.*`) as well as `celeborn.metrics.conf.*` wildcards are accepted cleanly
    /// without error; non-Celeborn keys are ignored.
    pub fn load_default_properties(&self, file_path: Option<&Path>) -> Result<Option<PathBuf>> {
        let resolved = match file_path {
            Some(p) => Some(p.to_path_buf()),
            None => default_properties_file_with_env(|k| self.getenv(k)),
        };

        if let Some(ref path) = resolved {
            let props = load_properties_from_file(path)?;
            for (k, v) in props {
                if is_loadable_celeborn_key(&k) {
                    self.set_if_missing(&k, &v)?;
                }
            }
        }
        Ok(resolved)
    }

    /// Loads properties from `path`, overwriting existing values for keys present in the file.
    pub fn load_from_file(&self, path: &Path) -> Result<&Self> {
        let props = load_properties_from_file(path)?;
        self.load_from_map(props, false)
    }

    /// Parses Java `.properties` content and loads Celeborn keys into this configuration.
    pub fn load_from_properties_str(&self, content: &str, overwrite: bool) -> Result<&Self> {
        let props = parse_properties_str(content);
        for (k, v) in props {
            if is_loadable_celeborn_key(&k) {
                if overwrite {
                    self.set(&k, &v)?;
                } else {
                    self.set_if_missing(&k, &v)?;
                }
            }
        }
        Ok(self)
    }

    // ---- Mutation ----

    /// Sets a configuration key-value pair, validating removed keys and logging deprecation warnings.
    pub fn set(&self, key: impl AsRef<str>, value: impl AsRef<str>) -> Result<&Self> {
        self.set_internal(key.as_ref(), value.as_ref(), false)
    }

    /// Sets a configuration key-value pair without emitting deprecation warnings.
    pub fn set_silent(&self, key: impl AsRef<str>, value: impl AsRef<str>) -> Result<&Self> {
        self.set_internal(key.as_ref(), value.as_ref(), true)
    }

    fn set_internal(&self, key: &str, value: &str, silent: bool) -> Result<&Self> {
        if !silent {
            log_deprecation_warning(key);
        }
        require_default_value_of_removed_conf(key, value)?;
        self.settings.insert(key.to_string(), value.to_string());
        Ok(self)
    }

    /// Sets a typed [`ConfigEntry`] value.
    pub fn set_entry<T: Clone + Send + Sync + 'static>(
        &self,
        entry: &ConfigEntry<T>,
        value: &T,
    ) -> Result<&Self> {
        self.set(entry.key(), entry.value_to_string(value))
    }

    /// Sets a typed [`OptionalConfigEntry`] value.
    pub fn set_optional_entry<T: Clone + Send + Sync + 'static>(
        &self,
        entry: &OptionalConfigEntry<T>,
        value: &T,
    ) -> Result<&Self> {
        self.set(entry.key(), entry.value_to_string(&Some(value.clone())))
    }

    /// Sets multiple key-value pairs.
    pub fn set_all<I, K, V>(&self, pairs: I) -> Result<&Self>
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: AsRef<str>,
    {
        for (k, v) in pairs {
            self.set(k.as_ref(), v.as_ref())?;
        }
        Ok(self)
    }

    /// Sets `key` only if it is not already present in `settings`.
    pub fn set_if_missing(&self, key: impl AsRef<str>, value: impl AsRef<str>) -> Result<&Self> {
        let key = key.as_ref();
        let value = value.as_ref();
        require_default_value_of_removed_conf(key, value)?;
        let mut inserted = false;
        self.settings.entry(key.to_string()).or_insert_with(|| {
            inserted = true;
            value.to_string()
        });
        if inserted {
            log_deprecation_warning(key);
        }
        Ok(self)
    }

    /// Sets a typed [`ConfigEntry`] only if absent.
    pub fn set_entry_if_missing<T: Clone + Send + Sync + 'static>(
        &self,
        entry: &ConfigEntry<T>,
        value: &T,
    ) -> Result<&Self> {
        self.set_if_missing(entry.key(), entry.value_to_string(value))
    }

    /// Removes `key` from the configuration.
    pub fn unset(&self, key: &str) -> &Self {
        self.settings.remove(key);
        self
    }

    /// Removes a [`ConfigEntry`]'s primary key from the configuration.
    pub fn unset_entry<T: Clone + Send + Sync + 'static>(&self, entry: &ConfigEntry<T>) -> &Self {
        self.unset(entry.key())
    }

    /// Clears all configuration properties.
    pub fn clear(&self) {
        self.settings.clear();
    }

    // ---- Generic Lookups ----

    /// Gets `key` (or any registered deprecated alternative), returning an error if unset.
    pub fn get(&self, key: &str) -> Result<String> {
        self.get_option(key)
            .ok_or_else(|| CelebornError::invalid_config(format!("No such config key: {key}")))
    }

    /// Gets `key` or falls back to `default_value` if unset.
    pub fn get_or(&self, key: &str, default_value: &str) -> String {
        self.get_option(key)
            .unwrap_or_else(|| default_value.to_string())
    }

    /// Gets `key` (checking deprecated alternatives if primary key is unset).
    pub fn get_option(&self, key: &str) -> Option<String> {
        if let Some(val) = self.settings.get(key) {
            return Some(val.value().clone());
        }
        get_deprecated_config(key, &self.settings)
    }

    /// Gets `key` with `${...}` variable substitution applied.
    pub fn get_with_substitution(&self, key: &str) -> Result<Option<String>> {
        match self.get_option(key) {
            Some(raw) => self.reader().substitute(&raw).map(Some),
            None => Ok(None),
        }
    }

    /// Reads and parses a typed [`ConfigEntry`] with full substitution, alternatives, and defaults.
    pub fn get_entry<T: Clone + Send + Sync + 'static>(&self, entry: &ConfigEntry<T>) -> Result<T> {
        entry.read_from(&self.reader())
    }

    /// Returns all raw configured `(key, value)` pairs.
    pub fn get_all(&self) -> Vec<(String, String)> {
        self.settings
            .iter()
            .map(|e| (e.key().clone(), e.value().clone()))
            .collect()
    }

    /// Returns all configured `(suffix, value)` pairs whose keys start with `prefix`,
    /// with `prefix` stripped from each key (matching `CelebornConf.getAllWithPrefix`).
    pub fn get_all_with_prefix(&self, prefix: &str) -> Vec<(String, String)> {
        self.settings
            .iter()
            .filter_map(|e| {
                e.key()
                    .strip_prefix(prefix)
                    .map(|suffix| (suffix.to_string(), e.value().clone()))
            })
            .collect()
    }

    /// Returns `true` if `key` or any of its deprecated alternatives is configured.
    pub fn contains(&self, key: &str) -> bool {
        let mut visited = HashSet::new();
        self.contains_inner(key, &mut visited)
    }

    fn contains_inner(&self, key: &str, visited: &mut HashSet<String>) -> bool {
        if !visited.insert(key.to_string()) {
            return false;
        }
        if self.settings.contains_key(key) {
            return true;
        }
        let catalog = ensure_catalog();
        if let Some(alts) = catalog.configs_with_alternatives.get(key) {
            return alts
                .iter()
                .any(|alt| self.contains_inner(&alt.key, visited));
        }
        false
    }

    /// Returns `true` if `entry` or any of its alternatives is configured.
    pub fn contains_entry<T: Clone + Send + Sync + 'static>(&self, entry: &ConfigEntry<T>) -> bool {
        self.contains(entry.key())
    }

    // ---- Primitive & Unit Getters ----

    pub fn get_int(&self, key: &str, default_value: i32) -> Result<i32> {
        match self.get_option(key) {
            Some(v) => parse_number(&v, key, "int"),
            None => Ok(default_value),
        }
    }

    pub fn get_long(&self, key: &str, default_value: i64) -> Result<i64> {
        match self.get_option(key) {
            Some(v) => parse_number(&v, key, "long"),
            None => Ok(default_value),
        }
    }

    pub fn get_double(&self, key: &str, default_value: f64) -> Result<f64> {
        match self.get_option(key) {
            Some(v) => parse_number(&v, key, "double"),
            None => Ok(default_value),
        }
    }

    pub fn get_bool(&self, key: &str, default_value: bool) -> Result<bool> {
        match self.get_option(key) {
            Some(v) => parse_bool(&v, key),
            None => Ok(default_value),
        }
    }

    pub fn get_time_as_seconds(&self, key: &str) -> Result<i64> {
        let raw = self.get(key)?;
        parse_time_string_as_sec(&raw).map_err(|e| {
            CelebornError::invalid_config(format!("Illegal value for config key {key}: {e}"))
        })
    }

    pub fn get_time_as_seconds_or(&self, key: &str, default_value: &str) -> Result<i64> {
        let raw = self.get_or(key, default_value);
        parse_time_string_as_sec(&raw).map_err(|e| {
            CelebornError::invalid_config(format!("Illegal value for config key {key}: {e}"))
        })
    }

    pub fn get_time_as_ms(&self, key: &str) -> Result<i64> {
        let raw = self.get(key)?;
        parse_time_string_as_ms(&raw).map_err(|e| {
            CelebornError::invalid_config(format!("Illegal value for config key {key}: {e}"))
        })
    }

    pub fn get_time_as_ms_or(&self, key: &str, default_value: &str) -> Result<i64> {
        let raw = self.get_or(key, default_value);
        parse_time_string_as_ms(&raw).map_err(|e| {
            CelebornError::invalid_config(format!("Illegal value for config key {key}: {e}"))
        })
    }

    pub fn get_size_as_bytes(&self, key: &str) -> Result<i64> {
        let raw = self.get(key)?;
        parse_byte_string_as_bytes(&raw).map_err(|e| {
            CelebornError::invalid_config(format!("Illegal value for config key {key}: {e}"))
        })
    }

    pub fn get_size_as_bytes_or(&self, key: &str, default_value: &str) -> Result<i64> {
        let raw = self.get_or(key, default_value);
        parse_byte_string_as_bytes(&raw).map_err(|e| {
            CelebornError::invalid_config(format!("Illegal value for config key {key}: {e}"))
        })
    }

    pub fn get_size_as_bytes_or_i64(&self, key: &str, default_value: i64) -> Result<i64> {
        let default_str = format!("{default_value}B");
        self.get_size_as_bytes_or(key, &default_str)
    }

    pub fn get_size_as_kb(&self, key: &str) -> Result<i64> {
        let raw = self.get(key)?;
        parse_byte_string_as_kb(&raw).map_err(|e| {
            CelebornError::invalid_config(format!("Illegal value for config key {key}: {e}"))
        })
    }

    pub fn get_size_as_kb_or(&self, key: &str, default_value: &str) -> Result<i64> {
        let raw = self.get_or(key, default_value);
        parse_byte_string_as_kb(&raw).map_err(|e| {
            CelebornError::invalid_config(format!("Illegal value for config key {key}: {e}"))
        })
    }

    pub fn get_size_as_mb(&self, key: &str) -> Result<i64> {
        let raw = self.get(key)?;
        parse_byte_string_as_mb(&raw).map_err(|e| {
            CelebornError::invalid_config(format!("Illegal value for config key {key}: {e}"))
        })
    }

    pub fn get_size_as_mb_or(&self, key: &str, default_value: &str) -> Result<i64> {
        let raw = self.get_or(key, default_value);
        parse_byte_string_as_mb(&raw).map_err(|e| {
            CelebornError::invalid_config(format!("Illegal value for config key {key}: {e}"))
        })
    }

    pub fn get_size_as_gb(&self, key: &str) -> Result<i64> {
        let raw = self.get(key)?;
        parse_byte_string_as_gb(&raw).map_err(|e| {
            CelebornError::invalid_config(format!("Illegal value for config key {key}: {e}"))
        })
    }

    pub fn get_size_as_gb_or(&self, key: &str, default_value: &str) -> Result<i64> {
        let raw = self.get_or(key, default_value);
        parse_byte_string_as_gb(&raw).map_err(|e| {
            CelebornError::invalid_config(format!("Illegal value for config key {key}: {e}"))
        })
    }

    // ---- Transport Module Resolution ----

    fn warn_if_internal_transport_module(module: &str, key: &str) {
        if let Some(exposed) = internal_transport_module_target(module) {
            warn!(
                "{key} configured for internal transport module {module}, should be using {exposed} instead"
            );
        }
    }

    /// Returns `true` if `entry` is explicitly configured for `module` (or any fallback module,
    /// alternative key, or fallback entry).
    pub fn get_transport_conf_contains<T: Clone + Send + Sync + 'static>(
        &self,
        module: &str,
        entry: &ConfigEntry<T>,
    ) -> bool {
        let mut current = Some(module);
        while let Some(m) = current {
            let key = entry.key().replace("<module>", m);
            if self.get_option(&key).is_some() {
                Self::warn_if_internal_transport_module(m, &key);
                return true;
            }
            current = transport_module_fallback(m);
        }

        for alt in entry.alternatives() {
            if self.get_option(&alt.key).is_some() {
                return true;
            }
        }

        if let Some(fallback) = entry.fallback() {
            return self.contains_entry(fallback);
        }

        false
    }

    fn get_transport_conf_impl<T, F>(
        &self,
        module: &str,
        entry: &ConfigEntry<T>,
        converter: F,
        allow_default: bool,
    ) -> Result<Option<T>>
    where
        T: Clone + Send + Sync + 'static,
        F: Fn(&str) -> Result<T>,
    {
        let mut current = Some(module);
        while let Some(m) = current {
            let key = entry.key().replace("<module>", m);
            if let Some(raw) = self.get_option(&key) {
                Self::warn_if_internal_transport_module(m, &key);
                return converter(&raw).map(Some);
            }
            current = transport_module_fallback(m);
        }

        for alt in entry.alternatives() {
            if let Some(raw) = self.get_option(&alt.key) {
                let translated = alt.translate(&raw);
                return converter(&translated).map(Some);
            }
        }

        if let Some(fallback) = entry.fallback() {
            if fallback.default_value().is_some() || self.contains_entry(fallback) {
                debug_assert!(!fallback.key().contains("<module>"));
                return self.get_entry(fallback).map(Some);
            }
            return Ok(None);
        }

        if allow_default {
            if let Some(def) = entry.default_value() {
                return Ok(Some(def));
            }
            let def_str = entry.default_value_string();
            return converter(&def_str).map(Some);
        }

        Ok(None)
    }

    /// Sets a transport config for `module` only if not already set anywhere in its fallback chain.
    pub fn set_transport_conf_if_missing<T: Clone + Send + Sync + 'static>(
        &self,
        module: &str,
        entry: &ConfigEntry<T>,
        value: &str,
    ) -> Result<&Self> {
        if self.get_transport_conf_contains(module, entry) {
            return Ok(self);
        }
        let target_module = internal_transport_module_target(module).unwrap_or(module);
        let key = entry.key().replace("<module>", target_module);
        self.set(key, value)
    }

    pub fn get_transport_conf(&self, module: &str, entry: &ConfigEntry<String>) -> Result<String> {
        self.get_transport_conf_impl(module, entry, |s| Ok(s.to_string()), true)?
            .ok_or_else(|| {
                CelebornError::invalid_config(format!(
                    "Missing transport config {} for module {module}",
                    entry.key()
                ))
            })
    }

    pub fn get_transport_conf_int(&self, module: &str, entry: &ConfigEntry<i32>) -> Result<i32> {
        let key = entry.key().to_string();
        self.get_transport_conf_impl(module, entry, |s| parse_number(s, &key, "int"), true)?
            .ok_or_else(|| {
                CelebornError::invalid_config(format!(
                    "Missing transport config {} for module {module}",
                    entry.key()
                ))
            })
    }

    pub fn get_transport_conf_bool(&self, module: &str, entry: &ConfigEntry<bool>) -> Result<bool> {
        self.get_transport_conf_impl(
            module,
            entry,
            |s| Ok(s.trim().eq_ignore_ascii_case("true")),
            true,
        )?
        .ok_or_else(|| {
            CelebornError::invalid_config(format!(
                "Missing transport config {} for module {module}",
                entry.key()
            ))
        })
    }

    pub fn get_transport_conf_time_as_ms(
        &self,
        module: &str,
        entry: &ConfigEntry<i64>,
    ) -> Result<i64> {
        self.get_transport_conf_impl(module, entry, parse_time_string_as_ms, true)?
            .ok_or_else(|| {
                CelebornError::invalid_config(format!(
                    "Missing transport config {} for module {module}",
                    entry.key()
                ))
            })
    }

    pub fn get_transport_conf_size_as_bytes(
        &self,
        module: &str,
        entry: &ConfigEntry<i64>,
    ) -> Result<i64> {
        self.get_transport_conf_impl(module, entry, parse_byte_string_as_bytes, true)?
            .ok_or_else(|| {
                CelebornError::invalid_config(format!(
                    "Missing transport config {} for module {module}",
                    entry.key()
                ))
            })
    }

    // ---- Secret Redaction & Wildcards & Namespace Helpers ----

    /// Returns the compiled secret redaction regex (`celeborn.redaction.regex`).
    pub fn secret_redaction_pattern(&self) -> Result<Regex> {
        self.get_entry(&entries::SECRET_REDACTION_PATTERN)
    }

    /// Redacts `value` if either `key` or `value` matches `celeborn.redaction.regex`,
    /// matching `Utils.redact`.
    pub fn redact_value(&self, key: &str, value: &str) -> String {
        let pattern = self
            .secret_redaction_pattern()
            .unwrap_or_else(|_| Regex::new(DEFAULT_REDACTION_REGEX).expect("valid default regex"));
        if pattern.is_match(key) || pattern.is_match(value) {
            REDACTION_REPLACEMENT_TEXT.to_string()
        } else {
            value.to_string()
        }
    }

    /// Redacts a sequence of `(key, value)` pairs using `celeborn.redaction.regex`,
    /// matching `Utils.redact(conf, kvs)`.
    pub fn redact<I, K, V>(&self, kvs: I) -> Vec<(String, String)>
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: AsRef<str>,
    {
        let pattern = self
            .secret_redaction_pattern()
            .unwrap_or_else(|_| Regex::new(DEFAULT_REDACTION_REGEX).expect("valid default regex"));
        kvs.into_iter()
            .map(|(k, v)| {
                let ks = k.as_ref();
                let vs = v.as_ref();
                if pattern.is_match(ks) || pattern.is_match(vs) {
                    (ks.to_string(), REDACTION_REPLACEMENT_TEXT.to_string())
                } else {
                    (ks.to_string(), vs.to_string())
                }
            })
            .collect()
    }

    /// Returns all configured properties sorted by key with sensitive values redacted.
    pub fn get_all_redacted(&self) -> Vec<(String, String)> {
        let mut all = self.get_all();
        all.sort_by(|a, b| a.0.cmp(&b.0));
        self.redact(all)
    }

    /// Returns all configured properties in a deterministic sorted map with sensitive values redacted.
    pub fn get_all_redacted_map(&self) -> BTreeMap<String, String> {
        self.get_all_redacted().into_iter().collect()
    }

    /// Returns all `celeborn.metrics.conf.*` entries with `"celeborn.metrics.conf."` stripped.
    pub fn metrics_conf_properties(&self) -> HashMap<String, String> {
        let prefix = format!("{}.", entries::METRICS_CONF.key());
        self.get_all_with_prefix(&prefix).into_iter().collect()
    }

    /// Resolves `celeborn.metrics.conf.*` wildcard properties for a given metrics instance
    /// (e.g. `"worker"`), merging `*.<prop>` defaults with `<instance>.<prop>` overrides,
    /// matching `MetricsConfig.initialize` + `MetricsConfig.getInstance`.
    pub fn metrics_conf_for_instance(&self, instance: &str) -> HashMap<String, String> {
        let mut per_instance: HashMap<String, HashMap<String, String>> = HashMap::new();
        for (k, v) in self.metrics_conf_properties() {
            if let Some(caps) = METRICS_INSTANCE_RE.captures(&k) {
                let prefix = caps[1].to_string();
                let suffix = caps[2].to_string();
                per_instance.entry(prefix).or_default().insert(suffix, v);
            }
        }

        let mut merged = per_instance.remove("*").unwrap_or_default();
        if instance != "*" {
            if let Some(specific) = per_instance.remove(instance) {
                for (k, v) in specific {
                    merged.insert(k, v);
                }
            }
        }
        merged
    }

    /// Extracts all `celeborn.hadoop.*` properties with the `"celeborn.hadoop."` prefix stripped.
    pub fn hadoop_conf_properties(&self) -> HashMap<String, String> {
        self.get_all_with_prefix("celeborn.hadoop.")
            .into_iter()
            .collect()
    }

    /// Validates all configured worker-relevant settings that are present, while ignoring
    /// `celeborn.metrics.conf.*` wildcards, unknown keys, and non-worker namespaces
    /// (`celeborn.master.*`, `celeborn.client.*`, `celeborn.hadoop.*`, `celeborn.ratis.*`).
    pub fn validate_configured_entries(&self) -> Result<()> {
        let _ = self.auth_enabled()?;
        let _ = self.available_storage_types()?;
        let _ = self.worker_base_dirs()?;
        let _ = self.worker_http_port()?;
        let _ = self.shuffle_chunk_size()?;
        let _ = self.worker_storage_policy_create_file_policy()?;
        let _ = self.worker_storage_policy_evict_file_policy()?;
        let _ = self.worker_graceful_shutdown_recover_db_backend()?;
        let _ = self.worker_graceful_shutdown_db_delete_failure_policy()?;
        let _ = self.metrics_sample_rate()?;
        let _ = self.metrics_extra_labels()?;
        let _ = self.secret_redaction_pattern()?;
        Ok(())
    }

    // ---- Local Hostname Resolution ----

    /// Resolves the local hostname/IP used to replace `<localhost>` placeholders,
    /// honoring `CELEBORN_LOCAL_HOSTNAME`, `Utils::set_custom_hostname`, `CELEBORN_LOCAL_IP`,
    /// and `celeborn.network.bind.preferIpAddress`.
    pub fn local_host_name(&self) -> String {
        let prefer_ip = self.bind_prefer_ip().unwrap_or(true);
        crate::common::utils::resolve_host_name_with_env(prefer_ip, self.has_env_override(), |k| {
            self.getenv(k)
        })
    }

    /// Resolves the advertise hostname/IP honoring `celeborn.network.advertise.preferIpAddress`.
    pub fn advertise_host_name(&self) -> String {
        let prefer_ip = self.advertise_prefer_ip().unwrap_or(true);
        crate::common::utils::resolve_host_name_with_env(prefer_ip, self.has_env_override(), |k| {
            self.getenv(k)
        })
    }

    /// Returns `celeborn.master.host` with `<localhost>` replaced by [`Self::local_host_name`].
    pub fn master_host(&self) -> Result<String> {
        let host = self.get_entry(&entries::MASTER_HOST)?;
        Ok(host.replace("<localhost>", &self.local_host_name()))
    }

    /// Returns `celeborn.master.host` with `<localhost>` replaced by [`Self::advertise_host_name`],
    /// matching `CelebornConf.advertiseAddressMasterHost`.
    pub fn advertise_address_master_host(&self) -> Result<String> {
        let host = self.get_entry(&entries::MASTER_HOST)?;
        Ok(host.replace("<localhost>", &self.advertise_host_name()))
    }

    // =========================================================================
    // Dynamic Config Accessors
    // =========================================================================

    pub fn dynamic_config_store_backend(&self) -> Result<Option<String>> {
        self.get_entry(&entries::DYNAMIC_CONFIG_STORE_BACKEND)
    }

    pub fn dynamic_config_refresh_interval(&self) -> Result<i64> {
        self.get_entry(&entries::DYNAMIC_CONFIG_REFRESH_INTERVAL)
    }

    pub fn dynamic_config_store_fs_path(&self) -> Result<Option<String>> {
        self.get_entry(&entries::DYNAMIC_CONFIG_STORE_FS_PATH)
    }

    pub fn dynamic_config_store_db_fetch_page_size(&self) -> Result<i32> {
        self.get_entry(&entries::DYNAMIC_CONFIG_STORE_DB_FETCH_PAGE_SIZE)
    }

    pub fn dynamic_config_store_db_hikari_driver_class_name(&self) -> Result<String> {
        self.get_entry(&entries::DYNAMIC_CONFIG_STORE_DB_HIKARI_DRIVER_CLASS_NAME)
    }

    pub fn dynamic_config_store_db_hikari_jdbc_url(&self) -> Result<String> {
        self.get_entry(&entries::DYNAMIC_CONFIG_STORE_DB_HIKARI_JDBC_URL)
    }

    pub fn dynamic_config_store_db_hikari_username(&self) -> Result<String> {
        self.get_entry(&entries::DYNAMIC_CONFIG_STORE_DB_HIKARI_USERNAME)
    }

    pub fn dynamic_config_store_db_hikari_password(&self) -> Result<String> {
        self.get_entry(&entries::DYNAMIC_CONFIG_STORE_DB_HIKARI_PASSWORD)
    }

    pub fn dynamic_config_store_db_hikari_connection_timeout(&self) -> Result<i64> {
        self.get_entry(&entries::DYNAMIC_CONFIG_STORE_DB_HIKARI_CONNECTION_TIMEOUT)
    }

    pub fn dynamic_config_store_db_hikari_idle_timeout(&self) -> Result<i64> {
        self.get_entry(&entries::DYNAMIC_CONFIG_STORE_DB_HIKARI_IDLE_TIMEOUT)
    }

    pub fn dynamic_config_store_db_hikari_max_lifetime(&self) -> Result<i64> {
        self.get_entry(&entries::DYNAMIC_CONFIG_STORE_DB_HIKARI_MAX_LIFETIME)
    }

    pub fn dynamic_config_store_db_hikari_maximum_pool_size(&self) -> Result<i32> {
        self.get_entry(&entries::DYNAMIC_CONFIG_STORE_DB_HIKARI_MAXIMUM_POOL_SIZE)
    }

    pub fn dynamic_config_store_db_hikari_custom_configs(&self) -> HashMap<String, String> {
        self.settings
            .iter()
            .filter(|e| {
                e.key()
                    .starts_with("celeborn.dynamicConfig.store.db.hikari")
            })
            .map(|e| (e.key().clone(), e.value().clone()))
            .collect()
    }

    // =========================================================================
    // Network & RPC Accessors
    // =========================================================================

    pub fn bind_prefer_ip(&self) -> Result<bool> {
        self.get_entry(entries::NETWORK_BIND_PREFER_IP.as_ref())
    }

    pub fn advertise_prefer_ip(&self) -> Result<bool> {
        self.get_entry(&entries::NETWORK_ADVERTISE_PREFER_IP)
    }

    pub fn bind_wildcard_address(&self) -> Result<bool> {
        self.get_entry(&entries::NETWORK_WILDCARD_ADDRESS_BIND)
    }

    pub fn port_max_retries(&self) -> Result<i32> {
        self.get_entry(&entries::PORT_MAX_RETRY)
    }

    pub fn network_timeout(&self) -> Result<RpcTimeout> {
        let ms = self.get_entry(entries::NETWORK_TIMEOUT.as_ref())?;
        Ok(RpcTimeout::new(
            Duration::from_millis(ms.max(0) as u64),
            entries::NETWORK_TIMEOUT.key(),
        ))
    }

    pub fn network_connect_timeout(&self) -> Result<RpcTimeout> {
        let ms = self.get_entry(entries::NETWORK_CONNECT_TIMEOUT.as_ref())?;
        Ok(RpcTimeout::new(
            Duration::from_millis(ms.max(0) as u64),
            entries::NETWORK_CONNECT_TIMEOUT.key(),
        ))
    }

    pub fn rpc_io_threads(&self) -> Result<Option<i32>> {
        self.get_entry(&entries::RPC_IO_THREADS)
    }

    pub fn rpc_connect_threads(&self) -> Result<i32> {
        self.get_entry(&entries::RPC_CONNECT_THREADS)
    }

    pub fn rpc_lookup_timeout(&self) -> Result<RpcTimeout> {
        let ms = self.get_entry(&entries::RPC_LOOKUP_TIMEOUT)?;
        Ok(RpcTimeout::new(
            Duration::from_millis(ms.max(0) as u64),
            entries::RPC_LOOKUP_TIMEOUT.key(),
        ))
    }

    pub fn rpc_ask_timeout(&self) -> Result<RpcTimeout> {
        let ms = self.get_entry(entries::RPC_ASK_TIMEOUT.as_ref())?;
        Ok(RpcTimeout::new(
            Duration::from_millis(ms.max(0) as u64),
            entries::RPC_ASK_TIMEOUT.key(),
        ))
    }

    pub fn rpc_retry_wait(&self) -> Result<i64> {
        self.get_entry(&entries::RPC_RETRY_WAIT)
    }

    pub fn rpc_in_memory_bounded_inbox_capacity(&self) -> Result<i32> {
        self.get_entry(&entries::RPC_INBOX_CAPACITY)
    }

    pub fn rpc_dispatcher_num_threads(&self, available_cores: i32) -> Result<i32> {
        let num = self.get_entry(entries::RPC_DISPATCHER_THREADS.as_ref())?;
        Ok(if num != 0 { num } else { available_cores })
    }

    pub fn rpc_dispatcher_num_threads_for_role(
        &self,
        available_cores: i32,
        role: &str,
    ) -> Result<i32> {
        let key = entries::RPC_ROLE_DISPATCHER_THREADS
            .key()
            .replace("<role>", role);
        let default = self.rpc_dispatcher_num_threads(available_cores)?;
        let num = self.get_int(&key, default)?;
        Ok(if num != 0 { num } else { available_cores })
    }

    pub fn rpc_slow_threshold_ns(&self) -> Result<i64> {
        self.get_entry(&entries::RPC_SLOW_THRESHOLD)
    }

    pub fn rpc_slow_interval_ms(&self) -> Result<i64> {
        Ok(self.get_entry(&entries::RPC_SLOW_INTERVAL)?.unwrap_or(-1))
    }

    pub fn rpc_dump_interval_ms(&self) -> Result<i64> {
        self.get_entry(&entries::RPC_SUMMARY_DUMP_INTERVAL)
    }

    pub fn endpoint_verifier_separate_enabled(&self) -> Result<bool> {
        self.get_entry(&entries::ENDPOINT_VERIFIER_SEPARATE_ENABLED)
    }

    pub fn network_io_mode(&self, module: &str) -> String {
        let key = entries::NETWORK_IO_MODE.key().replace("<module>", module);
        self.get_or(&key, IoMode::platform_default().name())
    }

    pub fn network_io_prefer_direct_bufs(&self, module: &str) -> Result<bool> {
        self.get_transport_conf_bool(module, &entries::NETWORK_IO_PREFER_DIRECT_BUFS)
    }

    pub fn network_io_connect_timeout_ms(&self, module: &str) -> Result<i32> {
        Ok(
            self.get_transport_conf_time_as_ms(module, &entries::NETWORK_IO_CONNECT_TIMEOUT)?
                as i32,
        )
    }

    pub fn network_io_connection_timeout_ms(&self, module: &str) -> Result<i32> {
        Ok(
            self.get_transport_conf_time_as_ms(module, &entries::NETWORK_IO_CONNECTION_TIMEOUT)?
                as i32,
        )
    }

    pub fn network_io_num_connections_per_peer(&self, module: &str) -> Result<i32> {
        self.get_transport_conf_int(module, &entries::NETWORK_IO_NUM_CONNECTIONS_PER_PEER)
    }

    pub fn network_io_backlog(&self, module: &str) -> Result<i32> {
        self.get_transport_conf_int(module, &entries::NETWORK_IO_BACKLOG)
    }

    pub fn network_io_threads(&self, module: &str) -> Result<i32> {
        self.get_transport_conf_int(module, &entries::NETWORK_IO_THREADS)
    }

    pub fn network_io_server_threads(&self, module: &str) -> Result<i32> {
        self.get_transport_conf_int(module, &entries::NETWORK_IO_SERVER_THREADS)
    }

    pub fn network_io_client_threads(&self, module: &str) -> Result<i32> {
        self.get_transport_conf_int(module, &entries::NETWORK_IO_CLIENT_THREADS)
    }

    pub fn network_io_conflict_avoid_chooser_enable(&self, module: &str) -> Result<bool> {
        let key = entries::NETWORK_IO_CLIENT_CONFLICT_AVOID_CHOOSER_ENABLE
            .key()
            .replace("<module>", module);
        self.get_bool(
            &key,
            entries::NETWORK_IO_CLIENT_CONFLICT_AVOID_CHOOSER_ENABLE
                .default_value()
                .unwrap_or(false),
        )
    }

    pub fn network_io_receive_buf(&self, module: &str) -> Result<i32> {
        Ok(
            self.get_transport_conf_size_as_bytes(module, &entries::NETWORK_IO_RECEIVE_BUFFER)?
                as i32,
        )
    }

    pub fn network_io_send_buf(&self, module: &str) -> Result<i32> {
        Ok(self.get_transport_conf_size_as_bytes(module, &entries::NETWORK_IO_SEND_BUFFER)? as i32)
    }

    pub fn network_io_max_retries(&self, module: &str) -> Result<i32> {
        self.get_transport_conf_int(module, &entries::NETWORK_IO_MAX_RETRIES)
    }

    pub fn network_io_retry_wait_ms(&self, module: &str) -> Result<i32> {
        Ok(self.get_transport_conf_time_as_ms(module, &entries::NETWORK_IO_RETRY_WAIT)? as i32)
    }

    pub fn network_io_memory_map_bytes(&self, module: &str) -> Result<i32> {
        Ok(self.get_transport_conf_size_as_bytes(
            module,
            &entries::NETWORK_IO_STORAGE_MEMORY_MAP_THRESHOLD,
        )? as i32)
    }

    pub fn network_io_lazy_file_descriptor(&self, module: &str) -> Result<bool> {
        self.get_transport_conf_bool(module, &entries::NETWORK_IO_LAZY_FD)
    }

    pub fn network_share_memory_allocator(&self) -> Result<bool> {
        self.get_entry(&entries::NETWORK_MEMORY_ALLOCATOR_SHARE)
    }

    pub fn network_memory_allocator_allow_cache(&self) -> Result<bool> {
        self.get_entry(&entries::NETWORK_MEMORY_ALLOCATOR_ALLOW_CACHE)
    }

    pub fn network_memory_allocator_type(&self) -> Result<NettyMemoryAllocatorType> {
        let name = self.get_entry(&entries::NETWORK_MEMORY_ALLOCATOR_TYPE)?;
        name.parse()
    }

    pub fn network_allocator_arenas(&self) -> Result<i32> {
        Ok(self
            .get_entry(&entries::NETWORK_MEMORY_ALLOCATOR_ARENAS)?
            .unwrap_or_else(|| available_parallelism_i32().max(2)))
    }

    pub fn network_allocator_verbose_metric(&self) -> Result<bool> {
        self.get_entry(&entries::NETWORK_MEMORY_ALLOCATOR_VERBOSE_METRIC)
    }

    pub fn shuffle_io_max_chunks_being_transferred(&self) -> Result<Option<i64>> {
        self.get_entry(&entries::MAX_CHUNKS_BEING_TRANSFERRED)
    }

    pub fn channel_heartbeat_interval(&self, module: &str) -> Result<i64> {
        self.get_transport_conf_time_as_ms(module, &entries::CHANNEL_HEARTBEAT_INTERVAL)
    }

    pub fn push_data_timeout_ms(&self) -> Result<i64> {
        self.get_entry(&entries::CLIENT_PUSH_DATA_TIMEOUT)
    }

    pub fn push_data_timeout_checker_threads(&self, module: &str) -> Result<i32> {
        self.get_transport_conf_int(module, &entries::PUSH_TIMEOUT_CHECK_THREADS)
    }

    pub fn push_data_timeout_check_interval(&self, module: &str) -> Result<i64> {
        self.get_transport_conf_time_as_ms(module, &entries::PUSH_TIMEOUT_CHECK_INTERVAL)
    }

    pub fn fetch_data_timeout_checker_threads(&self, module: &str) -> Result<i32> {
        self.get_transport_conf_int(module, &entries::FETCH_TIMEOUT_CHECK_THREADS)
    }

    pub fn fetch_data_timeout_check_interval(&self, module: &str) -> Result<i64> {
        self.get_transport_conf_time_as_ms(module, &entries::FETCH_TIMEOUT_CHECK_INTERVAL)
    }

    pub fn max_default_netty_threads(&self) -> Result<i32> {
        self.get_entry(&entries::MAX_DEFAULT_NETTY_THREADS)
    }

    pub fn network_io_sasl_timeout_ms(&self, module: &str) -> Result<i32> {
        Ok(self.get_transport_conf_time_as_ms(module, &entries::NETWORK_IO_SASL_TIMEOUT)? as i32)
    }

    // =========================================================================
    // TLS / SSL Accessors
    // =========================================================================

    fn get_ssl_config<T: Clone + Send + Sync + 'static>(
        &self,
        entry: &ConfigEntry<T>,
        module: &str,
    ) -> Result<T> {
        if let Some(v) =
            self.get_transport_conf_impl(module, entry, |s| entry.parse_value(s), false)?
        {
            return Ok(v);
        }

        // Fall back to global key without `<module>` (e.g. `celeborn.ssl.enabled`).
        let global_key = entry.key().replace(".<module>.", ".");
        if let Some(raw) = self.get_option(&global_key) {
            return entry.parse_value(&raw);
        }

        if let Some(def) = entry.default_value() {
            return Ok(def);
        }

        // Optional entries with no default value resolve cleanly via empty reader.
        entry.read_from(&ConfigReader::from_map(HashMap::new()))
    }

    pub fn ssl_enabled(&self, module: &str) -> Result<bool> {
        self.get_ssl_config(&entries::SSL_ENABLED, module)
    }

    pub fn ssl_protocol(&self, module: &str) -> Result<String> {
        self.get_ssl_config(&entries::SSL_PROTOCOL, module)
    }

    pub fn ssl_requested_ciphers(&self, module: &str) -> Result<Option<Vec<String>>> {
        let raw = self.get_ssl_config(&entries::SSL_ENABLED_CIPHERS, module)?;
        Ok(raw.map(|s| {
            s.split(',')
                .map(str::trim)
                .filter(|c| !c.is_empty())
                .map(ToString::to_string)
                .collect()
        }))
    }

    pub fn ssl_key_store(&self, module: &str) -> Result<Option<PathBuf>> {
        Ok(self
            .get_ssl_config(&entries::SSL_KEY_STORE, module)?
            .map(PathBuf::from))
    }

    pub fn ssl_key_store_password(&self, module: &str) -> Result<Option<String>> {
        self.get_ssl_config(&entries::SSL_KEY_STORE_PASSWORD, module)
    }

    pub fn ssl_trust_store(&self, module: &str) -> Result<Option<PathBuf>> {
        Ok(self
            .get_ssl_config(&entries::SSL_TRUST_STORE, module)?
            .map(PathBuf::from))
    }

    pub fn ssl_trust_store_password(&self, module: &str) -> Result<Option<String>> {
        self.get_ssl_config(&entries::SSL_TRUST_STORE_PASSWORD, module)
    }

    pub fn ssl_trust_store_reloading_enabled(&self, module: &str) -> Result<bool> {
        self.get_ssl_config(&entries::SSL_TRUST_STORE_RELOADING_ENABLED, module)
    }

    pub fn ssl_trust_store_reload_interval_ms(&self, module: &str) -> Result<i32> {
        Ok(self.get_ssl_config(&entries::SSL_TRUST_STORE_RELOAD_INTERVAL_MS, module)? as i32)
    }

    pub fn ssl_handshake_timeout_ms(&self, module: &str) -> Result<i32> {
        Ok(self.get_ssl_config(&entries::SSL_HANDSHAKE_TIMEOUT_MS, module)? as i32)
    }

    pub fn max_ssl_encrypted_block_size(&self, module: &str) -> Result<i32> {
        Ok(self.get_ssl_config(&entries::MAX_SSL_ENCRYPTED_BLOCK_SIZE, module)? as i32)
    }

    pub fn is_auto_ssl_enabled(&self, module: &str) -> Result<bool> {
        self.get_ssl_config(&entries::AUTO_SSL_ENABLED, module)
    }

    // =========================================================================
    // Authentication, Internal Port, & Serializer Security Accessors
    // =========================================================================

    /// Returns whether SASL authentication is enabled on the Worker.
    ///
    /// Mirrors `CelebornConf.authEnabled`: returns an error if `celeborn.auth.enabled` is true
    /// while `celeborn.internal.port.enabled` is false.
    pub fn auth_enabled(&self) -> Result<bool> {
        let auth = self.get_entry(&entries::AUTH_ENABLED)?;
        let internal = self.get_entry(&entries::INTERNAL_PORT_ENABLED)?;
        if auth && !internal {
            return Err(CelebornError::invalid_config(format!(
                "{} is true, but {} is false",
                entries::AUTH_ENABLED.key(),
                entries::INTERNAL_PORT_ENABLED.key()
            )));
        }
        Ok(auth && internal)
    }

    pub fn auth_enabled_on_client(&self) -> Result<bool> {
        self.get_entry(&entries::AUTH_ENABLED)
    }

    pub fn internal_port_enabled(&self) -> Result<bool> {
        self.get_entry(&entries::INTERNAL_PORT_ENABLED)
    }

    pub fn master_internal_endpoints(&self) -> Result<Vec<String>> {
        self.get_entry(&entries::MASTER_INTERNAL_ENDPOINTS)
    }

    pub fn worker_internal_port(&self) -> Result<i32> {
        self.get_entry(&entries::WORKER_INTERNAL_PORT)
    }

    pub fn worker_application_registry_cache_size(&self) -> Result<i32> {
        self.get_entry(&entries::WORKER_APPLICATION_REGISTRY_CACHE_SIZE)
    }

    pub fn serializer_deserialization_filter_enabled(&self) -> Result<bool> {
        self.get_entry(&entries::SERIALIZER_DESERIALIZATION_FILTER_ENABLED)
    }

    pub fn serializer_deserialization_filter_allowed_packages(&self) -> Result<String> {
        self.get_entry(&entries::SERIALIZER_DESERIALIZATION_FILTER_ALLOWED_PACKAGES)
    }

    pub fn serializer_deserialization_filter_max_depth(&self) -> Result<i32> {
        self.get_entry(&entries::SERIALIZER_DESERIALIZATION_FILTER_MAX_DEPTH)
    }

    pub fn serializer_deserialization_filter_max_array_length(&self) -> Result<i32> {
        self.get_entry(&entries::SERIALIZER_DESERIALIZATION_FILTER_MAX_ARRAY_LENGTH)
    }

    pub fn serializer_deserialization_filter_max_references(&self) -> Result<i64> {
        self.get_entry(&entries::SERIALIZER_DESERIALIZATION_FILTER_MAX_REFERENCES)
    }

    pub fn serializer_deserialization_filter_max_stream_bytes(&self) -> Result<i64> {
        self.get_entry(&entries::SERIALIZER_DESERIALIZATION_FILTER_MAX_STREAM_BYTES)
    }

    // =========================================================================
    // Cluster & Master Client Accessors
    // =========================================================================

    pub fn cluster_name(&self) -> Result<String> {
        self.get_entry(&entries::CLUSTER_NAME)
    }

    pub fn master_endpoints(&self) -> Result<Vec<String>> {
        self.get_entry(&entries::MASTER_ENDPOINTS)
    }

    pub fn master_endpoint_resolver(&self) -> Result<String> {
        self.get_entry(&entries::MASTER_ENDPOINTS_RESOLVER)
    }

    pub fn master_client_rpc_ask_timeout(&self) -> Result<RpcTimeout> {
        let ms = self.get_entry(&entries::MASTER_CLIENT_RPC_ASK_TIMEOUT)?;
        Ok(RpcTimeout::new(
            Duration::from_millis(ms.max(0) as u64),
            entries::MASTER_CLIENT_RPC_ASK_TIMEOUT.key(),
        ))
    }

    pub fn master_client_max_retries(&self) -> Result<i32> {
        self.get_entry(&entries::MASTER_CLIENT_MAX_RETRIES)
    }

    pub fn ha_enabled(&self) -> Result<bool> {
        self.get_entry(&entries::HA_ENABLED)
    }

    pub fn worker_heartbeat_timeout(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_HEARTBEAT_TIMEOUT)
    }

    pub fn app_heartbeat_timeout_ms(&self) -> Result<i64> {
        self.get_entry(&entries::APPLICATION_HEARTBEAT_TIMEOUT)
    }

    pub fn dfs_expire_dirs_timeout_ms(&self) -> Result<i64> {
        self.get_entry(&entries::DFS_EXPIRE_DIRS_TIMEOUT)
    }

    pub fn worker_unavailable_info_expire_timeout(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_UNAVAILABLE_INFO_EXPIRE_TIMEOUT)
    }

    pub fn initial_estimated_partition_size(&self) -> Result<i64> {
        self.get_entry(&entries::ESTIMATED_PARTITION_SIZE_INITIAL_SIZE)
    }

    pub fn max_partition_size_to_estimate(&self) -> Result<i64> {
        match self.get_entry(&entries::ESTIMATED_PARTITION_SIZE_MAX_SIZE)? {
            Some(v) => Ok(v),
            None => Ok(self.partition_split_maximum_size()? * 2),
        }
    }

    pub fn min_partition_size_to_estimate(&self) -> Result<i64> {
        self.get_entry(&entries::ESTIMATED_PARTITION_SIZE_MIN_SIZE)
    }

    pub fn rack_resolver_refresh_interval(&self) -> Result<i64> {
        self.get_entry(&entries::RACKRESOLVER_REFRESH_INTERVAL)
    }

    pub fn log_celeborn_conf_enabled(&self) -> Result<bool> {
        self.get_entry(&entries::LOG_CELEBORN_CONF_ENABLED)
    }

    pub fn container_info_provider_class(&self) -> Result<String> {
        self.get_entry(&entries::CONTAINER_INFO_PROVIDER)
    }

    // =========================================================================
    // Storage Types, Base Dirs, Remote Tiers, & Storage Policies
    // =========================================================================

    /// Returns the enabled [`StorageType`] list parsed from `celeborn.storage.availableTypes`.
    pub fn active_storage_type_list(&self) -> Result<Vec<StorageType>> {
        let raw = self.get_entry(&entries::ACTIVE_STORAGE_TYPES)?;
        raw.split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|name| {
                StorageType::from_name(name).ok_or_else(|| {
                    CelebornError::invalid_config(format!("Unknown storage type: {name}"))
                })
            })
            .collect()
    }

    /// Returns the `StorageInfo.availableStorageTypes` bitmask matching `CelebornConf.availableStorageTypes`.
    pub fn available_storage_types(&self) -> Result<i32> {
        let types = self.active_storage_type_list()?;
        Ok(StorageInfo::get_available_types(&types))
    }

    pub fn has_hdfs_storage(&self) -> Result<bool> {
        let active = self.get_entry(&entries::ACTIVE_STORAGE_TYPES)?;
        Ok(active.contains(StorageType::Hdfs.name())
            && self.get_entry(&entries::HDFS_DIR)?.is_some())
    }

    pub fn has_s3_storage(&self) -> Result<bool> {
        let active = self.get_entry(&entries::ACTIVE_STORAGE_TYPES)?;
        Ok(active.contains(StorageType::S3.name()) && self.get_entry(&entries::S3_DIR)?.is_some())
    }

    pub fn has_oss_storage(&self) -> Result<bool> {
        let active = self.get_entry(&entries::ACTIVE_STORAGE_TYPES)?;
        Ok(
            active.contains(StorageType::Oss.name())
                && self.get_entry(&entries::OSS_DIR)?.is_some(),
        )
    }

    pub fn has_memory_storage(&self) -> Result<bool> {
        let active = self.get_entry(&entries::ACTIVE_STORAGE_TYPES)?;
        Ok(active.contains(StorageType::Memory.name()))
    }

    /// Parses `celeborn.worker.storage.dirs` (or falls back to `baseDir.prefix` + `number` when
    /// no remote storage directories are configured), matching `CelebornConf.workerBaseDirs`.
    pub fn worker_base_dirs(&self) -> Result<Vec<WorkerBaseDir>> {
        if let Some(storage_dirs) = self.get_entry(&entries::WORKER_STORAGE_DIRS)? {
            let default_flush_threads = self.get_entry(&entries::WORKER_FLUSHER_THREADS)?;
            let hdd_threads = self.worker_hdd_flusher_threads()?;
            let ssd_threads = self.worker_ssd_flusher_threads()?;

            let mut parsed = Vec::with_capacity(storage_dirs.len());
            for spec in storage_dirs {
                let mut parts = spec.split(':');
                let dir = parts.next().unwrap_or_default().to_string();
                if dir.is_empty() {
                    return Err(CelebornError::invalid_config(format!(
                        "Illegal storage dir: {spec}"
                    )));
                }
                let mut max_capacity = DEFAULT_DISK_MAX_CAPACITY_BYTES;
                let mut disk_type = StorageType::Hdd;
                let mut flush_threads = default_flush_threads;
                let mut flush_threads_defined = false;

                for attr in parts {
                    let lower = attr.to_ascii_lowercase();
                    if lower.starts_with("capacity=") {
                        let val = attr.split_once('=').map(|(_, v)| v).unwrap_or_default();
                        max_capacity = parse_byte_string_as_bytes(val)?;
                    } else if lower.starts_with("disktype=") {
                        let val = attr.split_once('=').map(|(_, v)| v).unwrap_or_default();
                        disk_type = StorageType::from_name(val).ok_or_else(|| {
                            CelebornError::invalid_config(format!("Invalid diskType: {val}"))
                        })?;
                        if disk_type == StorageType::Memory {
                            return Err(CelebornError::celeborn_io(format!(
                                "Invalid diskType: {disk_type}"
                            )));
                        }
                        if !flush_threads_defined {
                            flush_threads = match disk_type {
                                StorageType::Hdd => hdd_threads,
                                StorageType::Ssd => ssd_threads,
                                _ => flush_threads,
                            };
                        }
                    } else if lower.starts_with("flushthread=") {
                        let val = attr.split_once('=').map(|(_, v)| v).unwrap_or_default();
                        flush_threads = parse_number(val, "flushthread", "int")?;
                        flush_threads_defined = true;
                    } else {
                        return Err(CelebornError::invalid_config(format!(
                            "Illegal attribute: {attr}"
                        )));
                    }
                }

                parsed.push(WorkerBaseDir {
                    dir,
                    max_capacity_bytes: max_capacity,
                    flush_threads,
                    disk_type,
                });
            }
            return Ok(parsed);
        }

        if self.remote_storage_dirs()?.is_none() {
            let prefix = self.worker_storage_base_dir_prefix()?;
            let number = self.worker_storage_base_dir_number()?;
            let disk_type_str = self.worker_storage_base_dir_disk_type()?;
            let disk_type = StorageType::from_name(&disk_type_str).ok_or_else(|| {
                CelebornError::invalid_config(format!("Invalid diskType: {disk_type_str}"))
            })?;
            let flush_threads = match disk_type {
                StorageType::Ssd => self.worker_ssd_flusher_threads()?,
                _ => self.worker_hdd_flusher_threads()?,
            };
            let mut dirs = Vec::new();
            for i in 1..=number {
                dirs.push(WorkerBaseDir {
                    dir: format!("{prefix}{i}"),
                    max_capacity_bytes: DEFAULT_DISK_MAX_CAPACITY_BYTES,
                    flush_threads,
                    disk_type,
                });
            }
            Ok(dirs)
        } else {
            Ok(Vec::new())
        }
    }

    pub fn worker_working_dir(&self) -> Result<String> {
        self.get_entry(&entries::WORKER_WORKING_DIR)
    }

    pub fn worker_storage_base_dir_prefix(&self) -> Result<String> {
        self.get_entry(&entries::WORKER_STORAGE_BASE_DIR_PREFIX)
    }

    pub fn worker_storage_base_dir_number(&self) -> Result<i32> {
        self.get_entry(&entries::WORKER_STORAGE_BASE_DIR_COUNT)
    }

    pub fn worker_storage_base_dir_disk_type(&self) -> Result<String> {
        self.get_entry(&entries::WORKER_STORAGE_BASE_DIR_DISK_TYPE)
    }

    pub fn worker_storage_expire_dir_timeout(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_STORAGE_EXPIRE_DIR_TIMEOUT)
    }

    pub fn hdfs_dir(&self) -> Result<String> {
        match self.get_entry(&entries::HDFS_DIR)? {
            Some(dir) => {
                if !is_hdfs_path(&dir) {
                    error!(
                        "{} configuration is wrong {dir}. Disable HDFS support.",
                        entries::HDFS_DIR.key()
                    );
                    Ok(String::new())
                } else {
                    Ok(dir)
                }
            }
            None => Ok(String::new()),
        }
    }

    pub fn hdfs_storage_kerberos_principal(&self) -> Result<Option<String>> {
        self.get_entry(&entries::HDFS_STORAGE_KERBEROS_PRINCIPAL)
    }

    pub fn hdfs_storage_kerberos_keytab(&self) -> Result<Option<String>> {
        self.get_entry(&entries::HDFS_STORAGE_KERBEROS_KEYTAB)
    }

    pub fn s3_dir(&self) -> Result<String> {
        match self.get_entry(&entries::S3_DIR)? {
            Some(dir) => {
                if !is_s3_path(&dir) {
                    error!(
                        "{} configuration is wrong {dir}. Disable S3 support.",
                        entries::S3_DIR.key()
                    );
                    Ok(String::new())
                } else {
                    Ok(dir)
                }
            }
            None => Ok(String::new()),
        }
    }

    pub fn s3_endpoint_region(&self) -> Result<String> {
        Ok(self
            .get_entry(&entries::S3_ENDPOINT_REGION)?
            .unwrap_or_default())
    }

    pub fn s3_multiple_part_upload_max_retries(&self) -> Result<i32> {
        self.get_entry(&entries::S3_MPU_MAX_RETRIES)
    }

    pub fn s3_multiple_part_upload_base_delay(&self) -> Result<i32> {
        Ok(self.get_entry(&entries::S3_MPU_BASE_DELAY)? as i32)
    }

    pub fn s3_multiple_part_upload_max_backoff(&self) -> Result<i32> {
        Ok(self.get_entry(&entries::S3_MPU_MAX_BACKOFF)? as i32)
    }

    pub fn oss_dir(&self) -> Result<String> {
        match self.get_entry(&entries::OSS_DIR)? {
            Some(dir) => {
                if !is_oss_path(&dir) {
                    error!(
                        "{} configuration is wrong {dir}. Disable OSS support.",
                        entries::OSS_DIR.key()
                    );
                    Ok(String::new())
                } else {
                    Ok(dir)
                }
            }
            None => Ok(String::new()),
        }
    }

    pub fn oss_endpoint(&self) -> Result<String> {
        Ok(self.get_entry(&entries::OSS_ENDPOINT)?.unwrap_or_default())
    }

    pub fn oss_access_key(&self) -> Result<String> {
        Ok(self
            .get_entry(&entries::OSS_ACCESS_KEY)?
            .unwrap_or_default())
    }

    pub fn oss_secret_key(&self) -> Result<String> {
        Ok(self
            .get_entry(&entries::OSS_SECRET_KEY)?
            .unwrap_or_default())
    }

    pub fn oss_ignore_credentials(&self) -> Result<bool> {
        self.get_entry(&entries::OSS_IGNORE_CREDENTIALS)
    }

    /// Returns the set of enabled and valid remote storage `(StorageType, dir)` pairs,
    /// or `None` if no valid remote storage tier is configured.
    ///
    /// Mirrors `CelebornConf.remoteStorageDirs`.
    pub fn remote_storage_dirs(&self) -> Result<Option<HashSet<(StorageType, String)>>> {
        let active_types = self.active_storage_type_list()?;
        let mut valid_dirs: HashSet<(StorageType, String)> = HashSet::new();

        type RemoteDirCheck<'a> = (
            StorageType,
            &'a OptionalConfigEntry<String>,
            fn(&str) -> bool,
        );
        let checks: [RemoteDirCheck<'_>; 3] = [
            (StorageType::Hdfs, &entries::HDFS_DIR, is_hdfs_path),
            (StorageType::S3, &entries::S3_DIR, is_s3_path),
            (StorageType::Oss, &entries::OSS_DIR, is_oss_path),
        ];

        for (ty, entry, checker) in checks {
            if !active_types.contains(&ty) {
                continue;
            }
            if let Some(dir) = self.get_entry(entry)? {
                if checker(&dir) {
                    valid_dirs.insert((ty, dir));
                } else {
                    error!(
                        "{} configuration is invalid: {dir}. Disabling {ty} support.",
                        entry.key()
                    );
                }
            }
        }

        if valid_dirs.is_empty() {
            Ok(None)
        } else {
            Ok(Some(valid_dirs))
        }
    }

    /// Returns the ordered storage tier list for file creation,
    /// defaulting to `["MEMORY", "SSD", "HDD", "HDFS", "S3", "OSS"]`.
    pub fn worker_storage_policy_create_file_policy(&self) -> Result<Vec<String>> {
        match self.get_entry(&entries::WORKER_STORAGE_CREATE_FILE_POLICY)? {
            Some(policy) => Ok(policy
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect()),
            None => Ok(vec![
                "MEMORY".to_string(),
                "SSD".to_string(),
                "HDD".to_string(),
                "HDFS".to_string(),
                "S3".to_string(),
                "OSS".to_string(),
            ]),
        }
    }

    /// Returns the eviction policy mapping source tier -> ordered target tiers,
    /// defaulting to `{"MEMORY": ["SSD", "HDD", "HDFS", "S3", "OSS"]}`.
    pub fn worker_storage_policy_evict_file_policy(&self) -> Result<HashMap<String, Vec<String>>> {
        match self.get_entry(&entries::WORKER_STORAGE_EVICT_POLICY)? {
            Some(policy) => {
                let mut result = HashMap::new();
                for group in policy.split('|') {
                    let parts: Vec<String> = group
                        .split(',')
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                        .collect();
                    if let Some((first, rest)) = parts.split_first() {
                        result.insert(first.clone(), rest.to_vec());
                    }
                }
                Ok(result)
            }
            None => {
                let mut map = HashMap::new();
                map.insert(
                    "MEMORY".to_string(),
                    vec![
                        "SSD".to_string(),
                        "HDD".to_string(),
                        "HDFS".to_string(),
                        "S3".to_string(),
                        "OSS".to_string(),
                    ],
                );
                Ok(map)
            }
        }
    }

    // =========================================================================
    // Worker Core, HTTP, Replication, Commit, Clean, & Sorter Accessors
    // =========================================================================

    pub fn shuffle_chunk_size(&self) -> Result<i64> {
        self.get_entry(&entries::SHUFFLE_CHUNK_SIZE)
    }

    pub fn worker_http_host(&self) -> Result<String> {
        let host = self.get_entry(&entries::WORKER_HTTP_HOST)?;
        Ok(host.replace("<localhost>", &self.local_host_name()))
    }

    pub fn worker_http_port(&self) -> Result<i32> {
        self.get_entry(&entries::WORKER_HTTP_PORT)
    }

    pub fn worker_http_max_worker_threads(&self) -> Result<i32> {
        self.get_entry(&entries::WORKER_HTTP_MAX_WORKER_THREADS)
    }

    pub fn worker_http_stop_timeout(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_HTTP_STOP_TIMEOUT)
    }

    pub fn worker_http_idle_timeout(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_HTTP_IDLE_TIMEOUT)
    }

    pub fn worker_http_auth_supported_schemes(&self) -> Result<Vec<String>> {
        self.get_entry(&entries::WORKER_HTTP_AUTH_SUPPORTED_SCHEMES)
    }

    pub fn worker_http_spnego_keytab(&self) -> Result<Option<String>> {
        self.get_entry(&entries::WORKER_HTTP_SPNEGO_KEYTAB)
    }

    pub fn worker_http_spnego_principal(&self) -> Result<Option<String>> {
        self.get_entry(&entries::WORKER_HTTP_SPNEGO_PRINCIPAL)
    }

    pub fn worker_http_proxy_client_ip_header(&self) -> Result<String> {
        self.get_entry(&entries::WORKER_HTTP_PROXY_CLIENT_IP_HEADER)
    }

    pub fn worker_http_auth_basic_provider(&self) -> Result<String> {
        self.get_entry(&entries::WORKER_HTTP_AUTH_BASIC_PROVIDER)
    }

    pub fn worker_http_auth_bearer_provider(&self) -> Result<String> {
        self.get_entry(&entries::WORKER_HTTP_AUTH_BEARER_PROVIDER)
    }

    pub fn worker_http_auth_administers(&self) -> Result<Vec<String>> {
        self.get_entry(&entries::WORKER_HTTP_AUTH_ADMINISTERS)
    }

    pub fn http_auth_bypass_api_paths(&self) -> Result<Vec<String>> {
        self.get_entry(&entries::HTTP_AUTH_BYPASS_API_PATHS)
    }

    pub fn worker_http_ssl_enabled(&self) -> Result<bool> {
        self.get_entry(&entries::WORKER_HTTP_SSL_ENABLED)
    }

    pub fn worker_http_ssl_keystore_path(&self) -> Result<Option<String>> {
        self.get_entry(&entries::WORKER_HTTP_SSL_KEYSTORE_PATH)
    }

    pub fn worker_http_ssl_keystore_password(&self) -> Result<Option<String>> {
        self.get_entry(&entries::WORKER_HTTP_SSL_KEYSTORE_PASSWORD)
    }

    pub fn worker_http_ssl_keystore_type(&self) -> Result<Option<String>> {
        self.get_entry(&entries::WORKER_HTTP_SSL_KEYSTORE_TYPE)
    }

    pub fn worker_http_ssl_keystore_algorithm(&self) -> Result<Option<String>> {
        self.get_entry(&entries::WORKER_HTTP_SSL_KEYSTORE_ALGORITHM)
    }

    pub fn worker_http_ssl_disallowed_protocols(&self) -> Result<Vec<String>> {
        self.get_entry(&entries::WORKER_HTTP_SSL_DISALLOWED_PROTOCOLS)
    }

    pub fn worker_http_ssl_include_cipher_suites(&self) -> Result<Vec<String>> {
        self.get_entry(&entries::WORKER_HTTP_SSL_INCLUDE_CIPHER_SUITES)
    }

    pub fn worker_rpc_port(&self) -> Result<i32> {
        self.get_entry(&entries::WORKER_RPC_PORT)
    }

    pub fn worker_push_port(&self) -> Result<i32> {
        self.get_entry(&entries::WORKER_PUSH_PORT)
    }

    pub fn worker_fetch_port(&self) -> Result<i32> {
        self.get_entry(&entries::WORKER_FETCH_PORT)
    }

    pub fn worker_replicate_port(&self) -> Result<i32> {
        self.get_entry(&entries::WORKER_REPLICATE_PORT)
    }

    pub fn worker_push_io_threads(&self) -> Result<Option<i32>> {
        self.get_entry(&entries::WORKER_PUSH_IO_THREADS)
    }

    pub fn worker_fetch_io_threads(&self) -> Result<Option<i32>> {
        self.get_entry(&entries::WORKER_FETCH_IO_THREADS)
    }

    pub fn worker_replicate_io_threads(&self) -> Result<Option<i32>> {
        self.get_entry(&entries::WORKER_REPLICATE_IO_THREADS)
    }

    pub fn register_worker_timeout(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_REGISTER_TIMEOUT)
    }

    pub fn worker_close_idle_connections(&self) -> Result<bool> {
        self.get_entry(&entries::WORKER_CLOSE_IDLE_CONNECTIONS)
    }

    pub fn worker_replicate_fast_fail_duration(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_REPLICATE_FAST_FAIL_DURATION)
    }

    pub fn worker_replicate_random_connection_enabled(&self) -> Result<bool> {
        self.get_entry(&entries::WORKER_REPLICATE_RANDOM_CONNECTION_ENABLED)
    }

    pub fn worker_replicate_threads(&self) -> Result<i32> {
        self.get_entry(&entries::WORKER_REPLICATE_THREADS)
    }

    /// Returns worker commit thread count (at least 128 when HDFS storage is enabled,
    /// matching `CelebornConf.workerCommitThreads`).
    pub fn worker_commit_threads(&self) -> Result<i32> {
        let threads = self.get_entry(&entries::WORKER_COMMIT_THREADS)?;
        if self.has_hdfs_storage()? {
            Ok(threads.max(128))
        } else {
            Ok(threads)
        }
    }

    pub fn worker_commit_files_check_interval(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_COMMIT_FILES_CHECK_INTERVAL)
    }

    pub fn worker_commit_files_fsync(&self) -> Result<bool> {
        self.get_entry(&entries::WORKER_COMMIT_FILES_FSYNC)
    }

    pub fn worker_clean_threads(&self) -> Result<i32> {
        self.get_entry(&entries::WORKER_CLEAN_THREADS)
    }

    pub fn worker_shuffle_commit_timeout(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_SHUFFLE_COMMIT_TIMEOUT)
    }

    pub fn worker_reuse_hdfs_output_stream_enabled(&self) -> Result<bool> {
        self.get_entry(&entries::WORKER_REUSE_HDFS_OUTPUT_STREAM_ENABLED)
    }

    pub fn worker_flush_reuse_copy_buffer_enabled(&self) -> Result<bool> {
        self.get_entry(&entries::WORKER_FLUSH_REUSE_COPY_BUFFER_ENABLED)
    }

    pub fn worker_dfs_replication_factor(&self) -> Result<i32> {
        self.get_entry(&entries::WORKER_DFS_REPLICATION_FACTOR)
    }

    pub fn worker_partition_split_enabled(&self) -> Result<bool> {
        self.get_entry(&entries::WORKER_PARTITION_SPLIT_ENABLED)
    }

    pub fn partition_split_minimum_size(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_PARTITION_SPLIT_MIN_SIZE)
    }

    pub fn partition_split_maximum_size(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_PARTITION_SPLIT_MAX_SIZE)
    }

    pub fn worker_partition_sorter_sort_partition_timeout(&self) -> Result<i64> {
        self.get_entry(entries::WORKER_PARTITION_SORTER_SORT_TIMEOUT.as_ref())
    }

    pub fn worker_partition_sorter_sort_time_log_threshold(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_PARTITION_SORTER_SORT_TIME_LOG_THRESHOLD)
    }

    pub fn worker_partition_sorter_prefetch_enabled(&self) -> Result<bool> {
        self.get_entry(&entries::WORKER_PARTITION_SORTER_PREFETCH_ENABLED)
    }

    pub fn worker_partition_sorter_shuffle_block_compaction_factor(&self) -> Result<f64> {
        self.get_entry(&entries::WORKER_SHUFFLE_BLOCK_COMPACTION_FACTOR)
    }

    pub fn worker_partition_sorter_reserved_memory_per_partition(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_PARTITION_SORTER_RESERVED_MEMORY_PER_PARTITION)
    }

    pub fn worker_partition_sorter_threads(&self) -> Result<i32> {
        Ok(self
            .get_entry(&entries::WORKER_PARTITION_SORTER_THREADS)?
            .unwrap_or_else(available_parallelism_i32))
    }

    pub fn worker_partition_sorter_index_cache_max_weight(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_PARTITION_SORTER_INDEX_CACHE_MAX_WEIGHT)
    }

    pub fn worker_partition_sorter_index_expire(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_PARTITION_SORTER_INDEX_CACHE_EXPIRE)
    }

    pub fn worker_push_heartbeat_enabled(&self) -> Result<bool> {
        self.get_entry(&entries::WORKER_PUSH_HEARTBEAT_ENABLED)
    }

    pub fn worker_push_max_components(&self) -> Result<i32> {
        self.get_entry(&entries::WORKER_PUSH_COMPOSITEBUFFER_MAXCOMPONENTS)
    }

    pub fn worker_fetch_heartbeat_enabled(&self) -> Result<bool> {
        self.get_entry(&entries::WORKER_FETCH_HEARTBEAT_ENABLED)
    }

    pub fn worker_active_connection_max(&self) -> Result<Option<i64>> {
        self.get_entry(&entries::WORKER_ACTIVE_CONNECTION_MAX)
    }

    pub fn worker_check_file_clean_max_retries(&self) -> Result<i32> {
        self.get_entry(&entries::WORKER_CHECK_FILE_CLEAN_MAX_RETRIES)
    }

    pub fn worker_check_file_clean_timeout(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_CHECK_FILE_CLEAN_TIMEOUT)
    }

    // =========================================================================
    // Flusher & Writer Accessors
    // =========================================================================

    pub fn worker_flusher_buffer_size(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_FLUSHER_BUFFER_SIZE)
    }

    pub fn worker_hdfs_flusher_buffer_size(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_HDFS_FLUSHER_BUFFER_SIZE)
    }

    pub fn worker_s3_flusher_buffer_size(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_S3_FLUSHER_BUFFER_SIZE)
    }

    pub fn worker_oss_flusher_buffer_size(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_OSS_FLUSHER_BUFFER_SIZE)
    }

    pub fn worker_writer_close_timeout_ms(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_WRITER_CLOSE_TIMEOUT)
    }

    pub fn worker_hdd_flusher_threads(&self) -> Result<i32> {
        self.get_entry(&entries::WORKER_FLUSHER_HDD_THREADS)
    }

    pub fn worker_ssd_flusher_threads(&self) -> Result<i32> {
        self.get_entry(&entries::WORKER_FLUSHER_SSD_THREADS)
    }

    pub fn worker_hdfs_flusher_threads(&self) -> Result<i32> {
        self.get_entry(&entries::WORKER_FLUSHER_HDFS_THREADS)
    }

    pub fn worker_s3_flusher_threads(&self) -> Result<i32> {
        self.get_entry(&entries::WORKER_FLUSHER_S3_THREADS)
    }

    pub fn worker_oss_flusher_threads(&self) -> Result<i32> {
        self.get_entry(&entries::WORKER_FLUSHER_OSS_THREADS)
    }

    pub fn worker_create_writer_max_attempts(&self) -> Result<i32> {
        self.get_entry(&entries::WORKER_WRITER_CREATE_MAX_ATTEMPTS)
    }

    pub fn worker_create_writer_parallel_enabled(&self) -> Result<bool> {
        self.get_entry(&entries::WORKER_WRITER_CREATE_PARALLEL_ENABLED)
    }

    pub fn worker_create_writer_parallel_threads(&self) -> Result<i32> {
        Ok(self
            .get_entry(&entries::WORKER_WRITER_CREATE_PARALLEL_THREADS)?
            .unwrap_or_else(available_parallelism_i32))
    }

    pub fn worker_create_writer_parallel_timeout(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_WRITER_CREATE_PARALLEL_TIMEOUT)
    }

    pub fn worker_writer_hdfs_create_auxiliary_file_max_retries(&self) -> Result<i32> {
        self.get_entry(&entries::WORKER_WRITER_HDFS_CREATE_AUXILIARY_FILE_MAX_RETRIES)
    }

    pub fn worker_writer_hdfs_create_auxiliary_file_retry_wait(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_WRITER_HDFS_CREATE_AUXILIARY_FILE_RETRY_WAIT)
    }

    pub fn worker_flusher_local_gather_api_enabled(&self) -> Result<bool> {
        self.get_entry(&entries::WORKER_FLUSHER_LOCAL_GATHER_API_ENABLED)
    }

    // =========================================================================
    // Disk Monitor Accessors
    // =========================================================================

    pub fn worker_disk_time_sliding_window_size(&self) -> Result<i32> {
        self.get_entry(&entries::WORKER_DISKTIME_SLIDINGWINDOW_SIZE)
    }

    pub fn worker_disk_time_sliding_window_min_flush_count(&self) -> Result<i32> {
        self.get_entry(&entries::WORKER_DISKTIME_SLIDINGWINDOW_MINFLUSHCOUNT)
    }

    pub fn worker_disk_time_sliding_window_min_fetch_count(&self) -> Result<i32> {
        self.get_entry(&entries::WORKER_DISKTIME_SLIDINGWINDOW_MINFETCHCOUNT)
    }

    pub fn worker_disk_reserve_size(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_DISK_RESERVE_SIZE)
    }

    pub fn worker_disk_reserve_ratio(&self) -> Result<Option<f64>> {
        self.get_entry(&entries::WORKER_DISK_RESERVE_RATIO)
    }

    pub fn worker_disk_clean_threads(&self) -> Result<i32> {
        self.get_entry(&entries::WORKER_DISK_CLEAN_THREADS)
    }

    pub fn worker_disk_monitor_enabled(&self) -> Result<bool> {
        self.get_entry(&entries::WORKER_DISK_MONITOR_ENABLED)
    }

    pub fn worker_disk_monitor_check_list(&self) -> Result<Vec<String>> {
        self.get_entry(&entries::WORKER_DISK_MONITOR_CHECKLIST)
    }

    pub fn worker_disk_monitor_check_interval(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_DISK_MONITOR_CHECK_INTERVAL)
    }

    pub fn worker_disk_monitor_sys_block_dir(&self) -> Result<String> {
        self.get_entry(&entries::WORKER_DISK_MONITOR_SYS_BLOCK_DIR)
    }

    pub fn worker_disk_monitor_notify_error_threshold(&self) -> Result<i32> {
        self.get_entry(&entries::WORKER_DISK_MONITOR_NOTIFY_ERROR_THRESHOLD)
    }

    pub fn worker_disk_monitor_notify_error_expire_timeout(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_DISK_MONITOR_NOTIFY_ERROR_EXPIRE_TIMEOUT)
    }

    pub fn worker_disk_monitor_status_check_timeout(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_DEVICE_STATUS_CHECK_TIMEOUT)
    }

    // =========================================================================
    // Memory Manager & Read Buffer Accessors
    // =========================================================================

    pub fn credit_stream_threads_per_mountpoint(&self) -> Result<i32> {
        self.get_entry(&entries::WORKER_BUFFERSTREAM_THREADS_PER_MOUNTPOINT)
    }

    pub fn worker_direct_memory_ratio_for_read_buffer(&self) -> Result<f64> {
        self.get_entry(&entries::WORKER_DIRECT_MEMORY_RATIO_FOR_READ_BUFFER)
    }

    pub fn partition_read_buffers_min(&self) -> Result<i32> {
        self.get_entry(&entries::WORKER_PARTITION_READ_BUFFERS_MIN)
    }

    pub fn partition_read_buffers_max(&self) -> Result<i32> {
        self.get_entry(&entries::WORKER_PARTITION_READ_BUFFERS_MAX)
    }

    pub fn read_buffer_allocation_wait(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_READBUFFER_ALLOCATIONWAIT)
    }

    pub fn read_buffer_process_timeout(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_READBUFFER_PROCESS_TIMEOUT)
    }

    pub fn read_buffer_target_ratio(&self) -> Result<f64> {
        self.get_entry(&entries::WORKER_READBUFFER_TARGET_RATIO)
    }

    pub fn read_buffer_target_update_interval(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_READBUFFER_TARGET_UPDATE_INTERVAL)
    }

    pub fn read_buffer_target_notify_threshold(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_READBUFFER_TARGET_NOTIFY_THRESHOLD)
    }

    pub fn read_buffers_to_trigger_read_min(&self) -> Result<i32> {
        self.get_entry(&entries::WORKER_READBUFFERS_TOTRIGGERREAD_MIN)
    }

    pub fn read_buffer_dispatcher_check_thread_interval(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_READBUFFER_CHECK_THREAD_INTERVAL)
    }

    pub fn worker_direct_memory_ratio_to_pause_receive(&self) -> Result<f64> {
        self.get_entry(&entries::WORKER_DIRECT_MEMORY_RATIO_PAUSE_RECEIVE)
    }

    pub fn worker_direct_memory_ratio_to_pause_replicate(&self) -> Result<f64> {
        self.get_entry(&entries::WORKER_DIRECT_MEMORY_RATIO_PAUSE_REPLICATE)
    }

    pub fn worker_direct_memory_ratio_to_resume(&self) -> Result<f64> {
        self.get_entry(&entries::WORKER_DIRECT_MEMORY_RATIO_RESUME)
    }

    pub fn worker_pinned_memory_ratio_to_resume(&self) -> Result<f64> {
        self.get_entry(&entries::WORKER_PINNED_MEMORY_RATIO_RESUME)
    }

    pub fn worker_partition_sorter_direct_memory_ratio_threshold(&self) -> Result<f64> {
        self.get_entry(&entries::WORKER_PARTITION_SORTER_DIRECT_MEMORY_RATIO_THRESHOLD)
    }

    pub fn worker_direct_memory_pressure_check_interval_ms(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_DIRECT_MEMORY_CHECK_INTERVAL)
    }

    pub fn worker_pinned_memory_check_enabled(&self) -> Result<bool> {
        self.get_entry(&entries::WORKER_PINNED_MEMORY_CHECK_ENABLED)
    }

    pub fn worker_pinned_memory_check_interval_ms(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_PINNED_MEMORY_CHECK_INTERVAL)
    }

    pub fn worker_pinned_memory_resume_keep_time(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_PINNED_MEMORY_RESUME_KEEP_TIME)
    }

    pub fn worker_direct_memory_report_interval_second(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_DIRECT_MEMORY_REPORT_INTERVAL)
    }

    pub fn worker_direct_memory_trim_channel_wait_interval(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_DIRECT_MEMORY_TRIM_CHANNEL_WAIT_INTERVAL)
    }

    pub fn worker_direct_memory_trim_flush_wait_interval(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_DIRECT_MEMORY_TRIM_FLUSH_WAIT_INTERVAL)
    }

    pub fn worker_direct_memory_ratio_for_memory_files_storage(&self) -> Result<f64> {
        self.get_entry(&entries::WORKER_DIRECT_MEMORY_RATIO_FOR_MEMORY_FILE_STORAGE)
    }

    pub fn worker_memory_file_storage_max_file_size(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_MEMORY_FILE_STORAGE_MAX_FILE_SIZE)
    }

    pub fn worker_memory_file_storage_evict_aggressive_mode_enabled(&self) -> Result<bool> {
        self.get_entry(&entries::WORKER_MEMORY_FILE_STORAGE_EVICT_AGGRESSIVE_MODE_ENABLED)
    }

    pub fn worker_memory_file_storage_evict_ratio(&self) -> Result<f64> {
        self.get_entry(&entries::WORKER_MEMORY_FILE_STORAGE_EVICT_RATIO)
    }

    pub fn worker_push_data_merge_buffer_enabled(&self) -> Result<bool> {
        self.get_entry(&entries::WORKER_PUSH_DATA_MERGE_BUFFER_ENABLED)
    }

    pub fn worker_direct_memory_ratio_to_merge_buffer(&self) -> Result<f64> {
        self.get_entry(&entries::WORKER_DIRECT_MEMORY_RATIO_TO_MERGE_BUFFER)
    }

    // =========================================================================
    // Congestion Control Accessors
    // =========================================================================

    pub fn worker_congestion_control_enabled(&self) -> Result<bool> {
        self.get_entry(&entries::WORKER_CONGESTION_CONTROL_ENABLED)
    }

    pub fn worker_congestion_control_sample_time_window_seconds(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_CONGESTION_CONTROL_SAMPLE_TIME_WINDOW)
    }

    pub fn worker_congestion_control_disk_buffer_low_watermark(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_CONGESTION_CONTROL_DISK_BUFFER_LOW_WATERMARK)
    }

    pub fn worker_congestion_control_disk_buffer_high_watermark(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_CONGESTION_CONTROL_DISK_BUFFER_HIGH_WATERMARK)
    }

    pub fn worker_congestion_control_user_produce_speed_low_watermark(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_CONGESTION_CONTROL_USER_PRODUCE_SPEED_LOW_WATERMARK)
    }

    pub fn worker_congestion_control_user_produce_speed_high_watermark(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_CONGESTION_CONTROL_USER_PRODUCE_SPEED_HIGH_WATERMARK)
    }

    pub fn worker_congestion_control_worker_produce_speed_low_watermark(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_CONGESTION_CONTROL_WORKER_PRODUCE_SPEED_LOW_WATERMARK)
    }

    pub fn worker_congestion_control_worker_produce_speed_high_watermark(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_CONGESTION_CONTROL_WORKER_PRODUCE_SPEED_HIGH_WATERMARK)
    }

    pub fn worker_congestion_control_user_inactive_interval_ms(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_CONGESTION_CONTROL_USER_INACTIVE_INTERVAL)
    }

    pub fn worker_congestion_control_check_interval_ms(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_CONGESTION_CONTROL_CHECK_INTERVAL)
    }

    // =========================================================================
    // Decommission & Graceful Shutdown / Recovery Accessors
    // =========================================================================

    pub fn worker_decommission_check_interval(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_DECOMMISSION_CHECK_INTERVAL)
    }

    pub fn worker_decommission_force_exit_timeout(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_DECOMMISSION_FORCE_EXIT_TIMEOUT)
    }

    pub fn worker_graceful_shutdown(&self) -> Result<bool> {
        self.get_entry(&entries::WORKER_GRACEFUL_SHUTDOWN_ENABLED)
    }

    pub fn worker_graceful_shutdown_timeout_ms(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_GRACEFUL_SHUTDOWN_TIMEOUT)
    }

    pub fn worker_graceful_shutdown_check_slots_finished_interval(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_CHECK_SLOTS_FINISHED_INTERVAL)
    }

    pub fn worker_graceful_shutdown_check_slots_finished_timeout_ms(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_CHECK_SLOTS_FINISHED_TIMEOUT)
    }

    pub fn worker_graceful_shutdown_recover_path(&self) -> Result<String> {
        self.get_entry(&entries::WORKER_GRACEFUL_SHUTDOWN_RECOVER_PATH)
    }

    pub fn worker_graceful_shutdown_recover_db_backend(&self) -> Result<String> {
        self.get_entry(&entries::WORKER_GRACEFUL_SHUTDOWN_RECOVER_DB_BACKEND)
    }

    pub fn worker_recover_db_rocksdb_auto_recovery_enabled(&self) -> Result<bool> {
        self.get_entry(&entries::WORKER_RECOVERDB_ROCKSDB_AUTORECOVERY_ENABLED)
    }

    pub fn worker_recover_db_rocksdb_compression(&self) -> Result<String> {
        self.get_entry(&entries::WORKER_RECOVERDB_ROCKSDB_COMPRESSION)
    }

    pub fn worker_recover_db_rocksdb_bottommost_compression(&self) -> Result<String> {
        self.get_entry(&entries::WORKER_RECOVERDB_ROCKSDB_BOTTOMMOST_COMPRESSION)
    }

    pub fn worker_recover_db_rocksdb_bloom_filter_bits_per_key(&self) -> Result<f64> {
        self.get_entry(&entries::WORKER_RECOVERDB_ROCKSDB_BLOOMFILTER_BITSPERKEY)
    }

    pub fn worker_graceful_shutdown_partition_sorter_close_await_time_ms(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_PARTITION_SORTER_SHUTDOWN_TIMEOUT)
    }

    pub fn worker_graceful_shutdown_flusher_shutdown_timeout_ms(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_FLUSHER_SHUTDOWN_TIMEOUT)
    }

    pub fn worker_graceful_shutdown_save_committed_file_info_interval(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_GRACEFUL_SHUTDOWN_SAVE_COMMITTED_FILEINFO_INTERVAL)
    }

    pub fn worker_graceful_shutdown_save_committed_file_info_sync(&self) -> Result<bool> {
        self.get_entry(&entries::WORKER_GRACEFUL_SHUTDOWN_SAVE_COMMITTED_FILEINFO_SYNC)
    }

    pub fn worker_graceful_shutdown_db_delete_failure_policy(
        &self,
    ) -> Result<DbDeleteFailurePolicy> {
        let raw = self.get_entry(&entries::WORKER_GRACEFUL_SHUTDOWN_DB_DELETE_FAILURE_POLICY)?;
        raw.parse()
    }

    // =========================================================================
    // Profiler, Quake, & Test Accessors
    // =========================================================================

    pub fn worker_jvm_profiler_enabled(&self) -> Result<bool> {
        self.get_entry(&entries::WORKER_JVM_PROFILER_ENABLED)
    }

    pub fn worker_jvm_profiler_options(&self) -> Result<String> {
        self.get_entry(&entries::WORKER_JVM_PROFILER_OPTIONS)
    }

    pub fn worker_jvm_profiler_local_dir(&self) -> Result<String> {
        self.get_entry(&entries::WORKER_JVM_PROFILER_LOCAL_DIR)
    }

    pub fn worker_jvm_quake_enabled(&self) -> Result<bool> {
        self.get_entry(&entries::WORKER_JVM_QUAKE_ENABLED)
    }

    pub fn worker_jvm_quake_check_interval(&self) -> Result<i64> {
        self.get_entry(&entries::WORKER_JVM_QUAKE_CHECK_INTERVAL)
    }

    pub fn worker_jvm_quake_runtime_weight(&self) -> Result<f64> {
        self.get_entry(&entries::WORKER_JVM_QUAKE_RUNTIME_WEIGHT)
    }

    pub fn worker_jvm_quake_dump_enabled(&self) -> Result<bool> {
        self.get_entry(&entries::WORKER_JVM_QUAKE_DUMP_ENABLED)
    }

    pub fn worker_jvm_quake_dump_path(&self) -> Result<String> {
        self.get_entry(&entries::WORKER_JVM_QUAKE_DUMP_PATH)
    }

    pub fn worker_jvm_quake_dump_threshold(&self) -> Result<Duration> {
        let ms = self.get_entry(&entries::WORKER_JVM_QUAKE_DUMP_THRESHOLD)?;
        Ok(Duration::from_millis(ms.max(0) as u64))
    }

    pub fn worker_jvm_quake_kill_threshold(&self) -> Result<Duration> {
        let ms = self.get_entry(&entries::WORKER_JVM_QUAKE_KILL_THRESHOLD)?;
        Ok(Duration::from_millis(ms.max(0) as u64))
    }

    pub fn worker_jvm_quake_exit_code(&self) -> Result<i32> {
        self.get_entry(&entries::WORKER_JVM_QUAKE_EXIT_CODE)
    }

    pub fn test_mock_commit_files_failure(&self) -> Result<bool> {
        self.get_entry(&entries::TEST_MOCK_COMMIT_FILES_FAILURE)
    }

    pub fn test_push_primary_data_timeout(&self) -> Result<bool> {
        self.get_entry(&entries::TEST_CLIENT_PUSH_PRIMARY_DATA_TIMEOUT)
    }

    pub fn test_push_replica_data_timeout(&self) -> Result<bool> {
        self.get_entry(&entries::TEST_WORKER_PUSH_REPLICA_DATA_TIMEOUT)
    }

    pub fn test_alternative(&self) -> String {
        self.get_or(entries::TEST_ALTERNATIVE.key(), "celeborn")
    }

    pub fn test_process_endpoint_verifier_separate(&self) -> Result<bool> {
        self.get_entry(&entries::TEST_RPC_ENDPOINT_VERIFIER_SEPARATE)
    }

    // =========================================================================
    // Metrics System Accessors
    // =========================================================================

    pub fn metrics_conf(&self) -> Result<Option<String>> {
        self.get_entry(&entries::METRICS_CONF)
    }

    pub fn metrics_system_enable(&self) -> Result<bool> {
        self.get_entry(&entries::METRICS_ENABLED)
    }

    pub fn metrics_sample_rate(&self) -> Result<f64> {
        self.get_entry(&entries::METRICS_SAMPLE_RATE)
    }

    pub fn metrics_sliding_window_size(&self) -> Result<i32> {
        self.get_entry(&entries::METRICS_SLIDING_WINDOW_SIZE)
    }

    pub fn metrics_collect_critical_enabled(&self) -> Result<bool> {
        self.get_entry(&entries::METRICS_COLLECT_CRITICAL_ENABLED)
    }

    pub fn metrics_capacity(&self) -> Result<i32> {
        self.get_entry(&entries::METRICS_CAPACITY)
    }

    pub fn metrics_extra_labels(&self) -> Result<HashMap<String, String>> {
        let pairs = self.get_entry(&entries::METRICS_EXTRA_LABELS)?;
        let mut map = HashMap::with_capacity(pairs.len());
        for pair in pairs {
            let (k, v) = parse_key_value_pair(&pair)?;
            map.insert(k, v);
        }
        Ok(map)
    }

    pub fn metrics_worker_app_top_resource_consumption_count(&self) -> Result<i32> {
        self.get_entry(&entries::METRICS_WORKER_APP_TOP_RESOURCE_CONSUMPTION_COUNT)
    }

    pub fn metrics_worker_app_top_resource_consumption_bytes_written_threshold(
        &self,
    ) -> Result<i64> {
        self.get_entry(
            &entries::METRICS_WORKER_APP_TOP_RESOURCE_CONSUMPTION_BYTES_WRITTEN_THRESHOLD,
        )
    }

    pub fn metrics_worker_force_append_pause_spent_time_threshold(&self) -> Result<i32> {
        self.get_entry(&entries::METRICS_WORKER_PAUSE_SPENT_TIME_FORCE_APPEND_THRESHOLD)
    }

    pub fn metrics_prometheus_path(&self) -> Result<String> {
        self.get_entry(&entries::METRICS_PROMETHEUS_PATH)
    }

    pub fn metrics_json_path(&self) -> Result<String> {
        self.get_entry(&entries::METRICS_JSON_PATH)
    }

    pub fn metrics_json_pretty_enabled(&self) -> Result<bool> {
        self.get_entry(&entries::METRICS_JSON_PRETTY_ENABLED)
    }

    pub fn metrics_worker_app_level_enabled(&self) -> Result<bool> {
        self.get_entry(&entries::METRICS_WORKER_APP_LEVEL_ENABLED)
    }

    pub fn metrics_logger_sink_scrape_interval(&self) -> Result<i64> {
        self.get_entry(&entries::METRICS_LOGGERSINK_SCRAPE_INTERVAL)
    }

    pub fn metrics_logger_sink_scrape_output_enabled(&self) -> Result<bool> {
        self.get_entry(&entries::METRICS_LOGGERSINK_SCRAPE_OUTPUT_ENABLED)
    }
}

impl NetworkConfigProvider for CelebornConf {
    fn get(&self, name: &str) -> Result<String> {
        CelebornConf::get(self, name)
    }

    fn get_all(&self) -> Vec<(String, String)> {
        CelebornConf::get_all(self)
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use tempfile::TempDir;

    #[test]
    fn worker_defaults_match_celeborn_0_7_0() {
        let conf = CelebornConf::new();

        // Cluster & master client
        assert_eq!(conf.cluster_name().unwrap(), "default");
        assert_eq!(conf.master_endpoints().unwrap(), vec!["<localhost>:9097"]);
        assert_eq!(
            conf.master_internal_endpoints().unwrap(),
            vec!["<localhost>:8097"]
        );
        assert_eq!(conf.master_client_max_retries().unwrap(), 15);
        assert_eq!(
            conf.master_client_rpc_ask_timeout().unwrap().duration(),
            Duration::from_secs(60)
        );
        assert!(!conf.ha_enabled().unwrap());

        // Worker ports & HTTP
        assert_eq!(conf.worker_rpc_port().unwrap(), 0);
        assert_eq!(conf.worker_push_port().unwrap(), 0);
        assert_eq!(conf.worker_fetch_port().unwrap(), 0);
        assert_eq!(conf.worker_replicate_port().unwrap(), 0);
        assert_eq!(conf.worker_internal_port().unwrap(), 0);
        assert_eq!(conf.worker_http_port().unwrap(), 9096);
        assert_eq!(conf.worker_http_max_worker_threads().unwrap(), 200);
        assert_eq!(conf.worker_http_stop_timeout().unwrap(), 5_000);
        assert_eq!(conf.worker_http_idle_timeout().unwrap(), 30_000);
        assert!(!conf.worker_http_ssl_enabled().unwrap());
        assert_eq!(
            conf.worker_http_ssl_disallowed_protocols().unwrap(),
            vec!["SSLv2", "SSLv3"]
        );
        assert_eq!(
            conf.worker_http_proxy_client_ip_header().unwrap(),
            "X-Real-IP"
        );

        // Storage, flusher, split, sorter
        assert_eq!(
            conf.available_storage_types().unwrap(),
            StorageInfo::LOCAL_DISK_MASK
        );
        assert!(!conf.has_hdfs_storage().unwrap());
        assert!(!conf.has_s3_storage().unwrap());
        assert!(!conf.has_oss_storage().unwrap());
        assert_eq!(conf.shuffle_chunk_size().unwrap(), 8 * 1024 * 1024);
        assert!(conf.worker_partition_split_enabled().unwrap());
        assert_eq!(conf.partition_split_minimum_size().unwrap(), 1024 * 1024);
        assert_eq!(
            conf.partition_split_maximum_size().unwrap(),
            2 * 1024 * 1024 * 1024
        );
        assert_eq!(
            conf.max_partition_size_to_estimate().unwrap(),
            4 * 1024 * 1024 * 1024
        );
        assert_eq!(
            conf.min_partition_size_to_estimate().unwrap(),
            8 * 1024 * 1024
        );
        assert_eq!(
            conf.worker_working_dir().unwrap(),
            "celeborn-worker/shuffle_data"
        );
        assert_eq!(conf.worker_flusher_buffer_size().unwrap(), 256 * 1024);
        assert_eq!(
            conf.worker_hdfs_flusher_buffer_size().unwrap(),
            4 * 1024 * 1024
        );
        assert_eq!(
            conf.worker_s3_flusher_buffer_size().unwrap(),
            6 * 1024 * 1024
        );
        assert_eq!(conf.worker_hdd_flusher_threads().unwrap(), 1);
        assert_eq!(conf.worker_ssd_flusher_threads().unwrap(), 16);
        assert_eq!(conf.worker_hdfs_flusher_threads().unwrap(), 8);
        assert_eq!(conf.worker_s3_flusher_threads().unwrap(), 8);
        assert_eq!(conf.worker_commit_threads().unwrap(), 32);
        assert!(!conf.worker_commit_files_fsync().unwrap());
        assert_eq!(conf.worker_commit_files_check_interval().unwrap(), 100);
        assert_eq!(conf.worker_clean_threads().unwrap(), 64);
        assert_eq!(conf.worker_replicate_threads().unwrap(), 64);
        assert_eq!(conf.push_data_timeout_ms().unwrap(), 120_000);
        assert!(find_config_entry("celeborn.client.push.timeout").is_some());
        assert!(conf.worker_flush_reuse_copy_buffer_enabled().unwrap());
        assert_eq!(conf.worker_dfs_replication_factor().unwrap(), 2);
        assert_eq!(
            conf.worker_partition_sorter_sort_partition_timeout()
                .unwrap(),
            220_000
        );
        assert_eq!(
            conf.worker_partition_sorter_sort_time_log_threshold()
                .unwrap(),
            220_000
        );
        assert!(conf.worker_partition_sorter_prefetch_enabled().unwrap());
        assert!(
            (conf
                .worker_partition_sorter_shuffle_block_compaction_factor()
                .unwrap()
                - 0.25)
                .abs()
                < 1e-9
        );
        assert_eq!(
            conf.worker_partition_sorter_reserved_memory_per_partition()
                .unwrap(),
            1024 * 1024
        );
        assert_eq!(
            conf.worker_partition_sorter_index_cache_max_weight()
                .unwrap(),
            100_000
        );
        assert_eq!(
            conf.worker_partition_sorter_index_expire().unwrap(),
            180_000
        );

        // Memory manager & read buffer
        assert!((conf.worker_direct_memory_ratio_for_read_buffer().unwrap() - 0.35).abs() < 1e-9);
        assert!(
            (conf
                .worker_direct_memory_ratio_for_memory_files_storage()
                .unwrap()
                - 0.0)
                .abs()
                < 1e-9
        );
        assert!((conf.worker_direct_memory_ratio_to_pause_receive().unwrap() - 0.85).abs() < 1e-9);
        assert!(
            (conf
                .worker_direct_memory_ratio_to_pause_replicate()
                .unwrap()
                - 0.95)
                .abs()
                < 1e-9
        );
        assert!((conf.worker_direct_memory_ratio_to_resume().unwrap() - 0.7).abs() < 1e-9);
        assert!((conf.worker_pinned_memory_ratio_to_resume().unwrap() - 0.3).abs() < 1e-9);
        assert_eq!(
            conf.worker_direct_memory_report_interval_second().unwrap(),
            10
        );
        assert_eq!(conf.read_buffer_process_timeout().unwrap(), 600_000_000_000);
        assert_eq!(conf.read_buffer_allocation_wait().unwrap(), 50);
        assert_eq!(conf.partition_read_buffers_min().unwrap(), 1);
        assert_eq!(conf.partition_read_buffers_max().unwrap(), 1024);
        assert_eq!(conf.credit_stream_threads_per_mountpoint().unwrap(), 8);

        // Congestion control
        assert!(!conf.worker_congestion_control_enabled().unwrap());
        assert_eq!(
            conf.worker_congestion_control_sample_time_window_seconds()
                .unwrap(),
            10
        );
        assert_eq!(
            conf.worker_congestion_control_disk_buffer_high_watermark()
                .unwrap(),
            i64::MAX
        );
        assert_eq!(
            conf.worker_congestion_control_disk_buffer_low_watermark()
                .unwrap(),
            i64::MAX
        );
        assert_eq!(
            conf.worker_congestion_control_check_interval_ms().unwrap(),
            10
        );
        assert_eq!(
            conf.worker_congestion_control_user_inactive_interval_ms()
                .unwrap(),
            600_000
        );

        // Graceful shutdown & decommission
        assert!(!conf.worker_graceful_shutdown().unwrap());
        assert_eq!(conf.worker_graceful_shutdown_timeout_ms().unwrap(), 600_000);
        assert_eq!(
            conf.worker_graceful_shutdown_check_slots_finished_interval()
                .unwrap(),
            1_000
        );
        assert_eq!(
            conf.worker_graceful_shutdown_check_slots_finished_timeout_ms()
                .unwrap(),
            480_000
        );
        assert_eq!(
            conf.worker_graceful_shutdown_save_committed_file_info_interval()
                .unwrap(),
            5_000
        );
        assert!(!conf
            .worker_graceful_shutdown_save_committed_file_info_sync()
            .unwrap());
        assert_eq!(
            conf.worker_graceful_shutdown_db_delete_failure_policy()
                .unwrap(),
            DbDeleteFailurePolicy::Ignore
        );
        assert_eq!(
            conf.worker_graceful_shutdown_recover_db_backend().unwrap(),
            "ROCKSDB"
        );
        assert!(conf
            .worker_graceful_shutdown_recover_path()
            .unwrap()
            .ends_with("/recover"));
        assert_eq!(conf.worker_decommission_check_interval().unwrap(), 30_000);
        assert_eq!(
            conf.worker_decommission_force_exit_timeout().unwrap(),
            6 * 3_600 * 1_000
        );

        // Auth & SSL & Metrics
        assert!(!conf.auth_enabled().unwrap());
        assert!(!conf.internal_port_enabled().unwrap());
        assert!(!conf.ssl_enabled(transport_module::PUSH_MODULE).unwrap());
        assert_eq!(
            conf.ssl_protocol(transport_module::PUSH_MODULE).unwrap(),
            "TLSv1.2"
        );
        assert_eq!(
            conf.ssl_handshake_timeout_ms(transport_module::RPC_SERVICE_MODULE)
                .unwrap(),
            10_000
        );
        assert_eq!(
            conf.max_ssl_encrypted_block_size(transport_module::PUSH_MODULE)
                .unwrap(),
            64 * 1024
        );
        assert!(conf.metrics_system_enable().unwrap());
        assert_eq!(
            conf.metrics_prometheus_path().unwrap(),
            "/metrics/prometheus"
        );
        assert_eq!(conf.metrics_json_path().unwrap(), "/metrics/json");
        assert!(conf.metrics_json_pretty_enabled().unwrap());
        assert!(conf.metrics_worker_app_level_enabled().unwrap());
        assert_eq!(conf.metrics_sliding_window_size().unwrap(), 4096);
        assert!(conf.endpoint_verifier_separate_enabled().unwrap());
    }

    #[test]
    fn alternative_and_deprecated_keys_resolve_and_removed_keys_rejected() {
        let conf = CelebornConf::new();
        conf.set("celeborn.worker.commit.threads", "48").unwrap();
        conf.set("celeborn.worker.workingDir", "custom/shuffle")
            .unwrap();
        conf.set("celeborn.storage.activeTypes", "MEMORY,SSD,HDD")
            .unwrap();
        conf.set("celeborn.worker.congestionControl.high.watermark", "512m")
            .unwrap();
        conf.set("celeborn.worker.congestionControl.low.watermark", "256m")
            .unwrap();
        conf.set("celeborn.metrics.worker.prometheus.port", "19096")
            .unwrap();
        conf.set("celeborn.worker.memory.checkInterval", "25ms")
            .unwrap();
        conf.set("celeborn.rpc.dispatcher.numThreads", "12")
            .unwrap();
        conf.set("celeborn.client.heartbeat.interval", "15s")
            .unwrap();
        conf.set("celeborn.push.data.timeout", "45s").unwrap();
        conf.set("celeborn.test.alternative.deprecatedKey", "legacy_val")
            .unwrap();

        assert!(conf.contains("celeborn.worker.commitFiles.threads"));
        assert!(conf.contains("celeborn.client.push.timeout"));
        assert_eq!(conf.push_data_timeout_ms().unwrap(), 45_000);
        assert_eq!(conf.worker_commit_threads().unwrap(), 48);
        assert_eq!(conf.worker_working_dir().unwrap(), "custom/shuffle");
        assert_eq!(
            conf.available_storage_types().unwrap(),
            StorageInfo::MEMORY_MASK | StorageInfo::LOCAL_DISK_MASK
        );
        assert_eq!(
            conf.worker_congestion_control_disk_buffer_high_watermark()
                .unwrap(),
            512 * 1024 * 1024
        );
        assert_eq!(
            conf.worker_congestion_control_disk_buffer_low_watermark()
                .unwrap(),
            256 * 1024 * 1024
        );
        assert_eq!(conf.worker_http_port().unwrap(), 19096);
        assert_eq!(
            conf.worker_direct_memory_pressure_check_interval_ms()
                .unwrap(),
            25
        );
        assert_eq!(conf.rpc_dispatcher_num_threads(4).unwrap(), 12);
        assert_eq!(
            conf.channel_heartbeat_interval(transport_module::PUSH_MODULE)
                .unwrap(),
            15_000
        );
        assert_eq!(conf.test_alternative(), "legacy_val");

        // Primary key overrides deprecated alternative.
        conf.set("celeborn.worker.commitFiles.threads", "96")
            .unwrap();
        assert_eq!(conf.worker_commit_threads().unwrap(), 96);
        conf.set("celeborn.client.push.timeout", "90s").unwrap();
        assert_eq!(conf.push_data_timeout_ms().unwrap(), 90_000);

        // Removed config rejects non-default value, allows exact default.
        assert!(conf.set("rss.ha.master.hosts", "host1:9097").is_err());
        assert!(conf.set("rss.ha.service.id", "custom").is_err());
        assert!(conf.set("rss.ha.service.id", "rss").is_ok());
    }

    #[test]
    fn worker_base_dirs_and_remote_storage_tiers_and_policies() {
        let conf = CelebornConf::new();
        conf.set(
            "celeborn.worker.storage.dirs",
            "/mnt/d1:capacity=500g:disktype=HDD,/mnt/d2:disktype=SSD:flushthread=24,/mnt/d3:capacity=100G",
        )
        .unwrap();

        let dirs = conf.worker_base_dirs().unwrap();
        assert_eq!(dirs.len(), 3);
        assert_eq!(dirs[0].dir, "/mnt/d1");
        assert_eq!(dirs[0].max_capacity_bytes, 500 * (1_i64 << 30));
        assert_eq!(dirs[0].disk_type, StorageType::Hdd);
        assert_eq!(dirs[0].flush_threads, 1);

        assert_eq!(dirs[1].dir, "/mnt/d2");
        assert_eq!(dirs[1].max_capacity_bytes, DEFAULT_DISK_MAX_CAPACITY_BYTES);
        assert_eq!(dirs[1].disk_type, StorageType::Ssd);
        assert_eq!(dirs[1].flush_threads, 24);

        assert_eq!(dirs[2].dir, "/mnt/d3");
        assert_eq!(dirs[2].max_capacity_bytes, 100 * (1_i64 << 30));
        assert_eq!(dirs[2].disk_type, StorageType::Hdd);
        assert_eq!(dirs[2].flush_threads, 16);

        // Reject disktype=MEMORY in storage dirs.
        let bad = CelebornConf::new();
        bad.set("celeborn.worker.storage.dirs", "/tmp/x:disktype=MEMORY")
            .unwrap();
        assert!(bad.worker_base_dirs().is_err());

        // Fallback to baseDir.prefix + baseDir.number when no storage.dirs and no remote storage.
        let fallback_conf = CelebornConf::new();
        fallback_conf
            .set("celeborn.worker.storage.baseDir.prefix", "/data/vol")
            .unwrap();
        fallback_conf
            .set("celeborn.worker.storage.baseDir.number", "2")
            .unwrap();
        fallback_conf
            .set("celeborn.worker.storage.baseDir.diskType", "ssd")
            .unwrap();
        let synthesized = fallback_conf.worker_base_dirs().unwrap();
        assert_eq!(synthesized.len(), 2);
        assert_eq!(synthesized[0].dir, "/data/vol1");
        assert_eq!(synthesized[0].disk_type, StorageType::Ssd);
        assert_eq!(synthesized[0].flush_threads, 16);
        assert_eq!(synthesized[1].dir, "/data/vol2");

        // Remote HDFS + S3 storage dirs suppress synthesized base dirs & raise commit threads >= 128.
        let remote_conf = CelebornConf::new();
        remote_conf
            .set("celeborn.storage.availableTypes", "HDFS,S3")
            .unwrap();
        remote_conf
            .set("celeborn.storage.hdfs.dir", "hdfs://namenode:9000/celeborn")
            .unwrap();
        remote_conf
            .set("celeborn.storage.s3.dir", "s3a://my-bucket/celeborn")
            .unwrap();
        assert!(remote_conf.has_hdfs_storage().unwrap());
        assert!(remote_conf.has_s3_storage().unwrap());
        assert_eq!(remote_conf.worker_commit_threads().unwrap(), 128);
        assert!(remote_conf.worker_base_dirs().unwrap().is_empty());
        let remote = remote_conf.remote_storage_dirs().unwrap().unwrap();
        assert!(remote.contains(&(
            StorageType::Hdfs,
            "hdfs://namenode:9000/celeborn".to_string()
        )));
        assert!(remote.contains(&(StorageType::S3, "s3a://my-bucket/celeborn".to_string())));

        // Invalid S3/HDFS URIs are rejected gracefully (return empty).
        let bad_remote = CelebornConf::new();
        bad_remote
            .set("celeborn.storage.availableTypes", "HDFS,S3")
            .unwrap();
        bad_remote
            .set("celeborn.storage.hdfs.dir", "s3a://wrong")
            .unwrap();
        bad_remote
            .set("celeborn.storage.s3.dir", "hdfs://wrong")
            .unwrap();
        assert_eq!(bad_remote.hdfs_dir().unwrap(), "");
        assert_eq!(bad_remote.s3_dir().unwrap(), "");
        assert!(bad_remote.remote_storage_dirs().unwrap().is_none());

        // Storage create & evict policies.
        let policy_conf = CelebornConf::new();
        assert_eq!(
            policy_conf
                .worker_storage_policy_create_file_policy()
                .unwrap(),
            vec!["MEMORY", "SSD", "HDD", "HDFS", "S3", "OSS"]
        );
        let default_evict = policy_conf
            .worker_storage_policy_evict_file_policy()
            .unwrap();
        assert_eq!(
            default_evict.get("MEMORY").unwrap(),
            &vec!["SSD", "HDD", "HDFS", "S3", "OSS"]
        );

        policy_conf
            .set(
                "celeborn.worker.storage.storagePolicy.createFilePolicy",
                "MEMORY,SSD,S3",
            )
            .unwrap();
        policy_conf
            .set(
                "celeborn.worker.storage.storagePolicy.evictPolicy",
                "MEMORY,SSD|SSD,S3",
            )
            .unwrap();
        assert_eq!(
            policy_conf
                .worker_storage_policy_create_file_policy()
                .unwrap(),
            vec!["MEMORY", "SSD", "S3"]
        );
        let evict = policy_conf
            .worker_storage_policy_evict_file_policy()
            .unwrap();
        assert_eq!(evict.get("MEMORY").unwrap(), &vec!["SSD"]);
        assert_eq!(evict.get("SSD").unwrap(), &vec!["S3"]);
    }

    #[test]
    fn transport_module_fallbacks_ssl_global_fallback_and_auth_invariant() {
        let conf = CelebornConf::new();
        // Transport fallback: rpc_app_client -> rpc_app -> rpc -> fallback entry.
        conf.set("celeborn.rpc.io.numConnectionsPerPeer", "4")
            .unwrap();
        assert_eq!(
            conf.network_io_num_connections_per_peer(transport_module::RPC_SERVICE_MODULE)
                .unwrap(),
            4
        );
        assert_eq!(
            conf.network_io_num_connections_per_peer(transport_module::RPC_APP_CLIENT_MODULE)
                .unwrap(),
            4
        );
        conf.set("celeborn.rpc_service.io.numConnectionsPerPeer", "8")
            .unwrap();
        assert_eq!(
            conf.network_io_num_connections_per_peer(transport_module::RPC_SERVICE_MODULE)
                .unwrap(),
            8
        );

        // Internal module set_transport_conf_if_missing writes to exposed parent module.
        conf.set_transport_conf_if_missing(
            transport_module::RPC_APP_CLIENT_MODULE,
            &entries::NETWORK_IO_SERVER_THREADS,
            "16",
        )
        .unwrap();
        assert_eq!(
            conf.get_option("celeborn.rpc_app.io.serverThreads")
                .as_deref(),
            Some("16")
        );

        // SSL global -> module fallback -> module override.
        conf.set("celeborn.ssl.enabled", "true").unwrap();
        conf.set("celeborn.ssl.protocol", "TLSv1.3").unwrap();
        conf.set("celeborn.ssl.keyStore", "/etc/celeborn/global.jks")
            .unwrap();
        conf.set("celeborn.ssl.rpc.keyStore", "/etc/celeborn/rpc.jks")
            .unwrap();
        conf.set("celeborn.ssl.push.enabled", "false").unwrap();

        assert!(conf
            .ssl_enabled(transport_module::REPLICATE_MODULE)
            .unwrap());
        assert!(!conf.ssl_enabled(transport_module::PUSH_MODULE).unwrap());
        assert_eq!(
            conf.ssl_protocol(transport_module::REPLICATE_MODULE)
                .unwrap(),
            "TLSv1.3"
        );
        assert_eq!(
            conf.ssl_key_store(transport_module::REPLICATE_MODULE)
                .unwrap(),
            Some(PathBuf::from("/etc/celeborn/global.jks"))
        );
        assert_eq!(
            conf.ssl_key_store(transport_module::RPC_SERVICE_MODULE)
                .unwrap(),
            Some(PathBuf::from("/etc/celeborn/rpc.jks"))
        );

        // Auth invariant: auth.enabled=true requires internal.port.enabled=true.
        let auth_conf = CelebornConf::new();
        auth_conf.set("celeborn.auth.enabled", "true").unwrap();
        assert!(auth_conf.auth_enabled().is_err());
        assert!(auth_conf.auth_enabled_on_client().unwrap());
        auth_conf
            .set("celeborn.internal.port.enabled", "true")
            .unwrap();
        assert!(auth_conf.auth_enabled().unwrap());
    }

    #[test]
    fn properties_file_loading_wildcards_redaction_and_ignored_namespaces() {
        let dir = TempDir::new().unwrap();
        let defaults_path = dir.path().join("celeborn-defaults.conf");
        let mut f = fs::File::create(&defaults_path).unwrap();
        writeln!(
            f,
            r#"
# Space-delimited Celeborn defaults file
celeborn.worker.http.port                        19196
celeborn.worker.storage.dirs                     /tmp/d1:disktype=SSD,\
                                                 /tmp/d2:disktype=HDD
celeborn.ssl.push.keyStorePassword               super-secret-pass
celeborn.custom.apiToken                         tok-12345
celeborn.storage.s3.access.key                   AKIA_TEST_KEY
celeborn.worker.normal.key                       contains_secret_in_value

# Metrics wildcard entries
celeborn.metrics.conf.*.sink.prometheusServlet.class = org.apache.celeborn.common.metrics.sink.PrometheusServlet
celeborn.metrics.conf.*.sink.csv.period          = 10
celeborn.metrics.conf.worker.sink.csv.period     = 30

# Non-worker and unknown namespaces (must be accepted cleanly without errors)
celeborn.master.ha.enabled                       true
celeborn.master.ha.node.1.host                   clb-1
celeborn.client.push.replicate.enabled           true
celeborn.hadoop.fs.s3a.endpoint                  http://127.0.0.1:3900
celeborn.hadoop.fs.s3a.path.style.access         true
celeborn.unknown.future.option                   some-value
unrelated.property.key                           ignored-value
worker.flush.reuseCopyBuffer.enabled             false
"#
        )
        .unwrap();

        // Discover via CELEBORN_CONF_DIR and preserve pre-existing CLI overrides.
        let conf_dir_str = dir.path().to_string_lossy().into_owned();
        let conf = CelebornConf::with_env(move |k| {
            if k == "CELEBORN_CONF_DIR" {
                Some(conf_dir_str.clone())
            } else {
                None
            }
        });
        conf.set("celeborn.worker.http.port", "20000").unwrap();
        let loaded = conf.load_default_properties(None).unwrap();
        assert_eq!(loaded.as_deref(), Some(defaults_path.as_path()));

        // Pre-existing key preserved; defaults loaded for unset keys.
        assert_eq!(conf.worker_http_port().unwrap(), 20000);
        assert!(!conf.worker_flush_reuse_copy_buffer_enabled().unwrap());
        assert_eq!(conf.get_option("unrelated.property.key"), None);
        assert!(conf.contains("celeborn.unknown.future.option"));
        assert!(conf.contains("celeborn.master.ha.node.1.host"));
        assert!(conf.contains("celeborn.client.push.replicate.enabled"));
        assert!(is_ignored_non_worker_namespace(
            "celeborn.master.ha.node.1.host"
        ));
        assert!(is_ignored_non_worker_namespace(
            "celeborn.client.push.replicate.enabled"
        ));
        assert!(is_ignored_non_worker_namespace(
            "celeborn.hadoop.fs.s3a.endpoint"
        ));
        assert!(is_metrics_conf_wildcard_key(
            "celeborn.metrics.conf.*.sink.csv.period"
        ));

        // Validation passes cleanly despite unknown & non-worker keys.
        conf.validate_configured_entries().unwrap();

        // Line continuation worked for storage dirs.
        let base_dirs = conf.worker_base_dirs().unwrap();
        assert_eq!(base_dirs.len(), 2);
        assert_eq!(base_dirs[0].dir, "/tmp/d1");
        assert_eq!(base_dirs[1].dir, "/tmp/d2");

        // Hadoop prefix extraction.
        let hadoop = conf.hadoop_conf_properties();
        assert_eq!(
            hadoop.get("fs.s3a.endpoint").map(String::as_str),
            Some("http://127.0.0.1:3900")
        );
        assert_eq!(
            hadoop.get("fs.s3a.path.style.access").map(String::as_str),
            Some("true")
        );

        // Metrics wildcard resolution (`*` merged with `worker` override).
        let worker_metrics = conf.metrics_conf_for_instance("worker");
        assert_eq!(
            worker_metrics
                .get("sink.prometheusServlet.class")
                .map(String::as_str),
            Some("org.apache.celeborn.common.metrics.sink.PrometheusServlet")
        );
        assert_eq!(
            worker_metrics.get("sink.csv.period").map(String::as_str),
            Some("30")
        );
        let other_metrics = conf.metrics_conf_for_instance("other");
        assert_eq!(
            other_metrics.get("sink.csv.period").map(String::as_str),
            Some("10")
        );

        // Secret redaction covers both key matches and value matches.
        let redacted = conf.get_all_redacted_map();
        assert_eq!(
            redacted
                .get("celeborn.ssl.push.keyStorePassword")
                .map(String::as_str),
            Some(REDACTION_REPLACEMENT_TEXT)
        );
        assert_eq!(
            redacted.get("celeborn.custom.apiToken").map(String::as_str),
            Some(REDACTION_REPLACEMENT_TEXT)
        );
        assert_eq!(
            redacted
                .get("celeborn.storage.s3.access.key")
                .map(String::as_str),
            Some(REDACTION_REPLACEMENT_TEXT)
        );
        assert_eq!(
            redacted
                .get("celeborn.worker.normal.key")
                .map(String::as_str),
            Some(REDACTION_REPLACEMENT_TEXT)
        );
        assert_eq!(
            redacted
                .get("celeborn.worker.http.port")
                .map(String::as_str),
            Some("20000")
        );
    }

    #[test]
    fn clone_is_deep_copy_and_substitution_and_validation_work() {
        let conf = CelebornConf::with_env(|k| match k {
            "CELEBORN_LOCAL_HOSTNAME" => Some("worker-node-1.internal".to_string()),
            "MY_RECOVERY_ROOT" => Some("/var/lib/celeborn".to_string()),
            _ => None,
        });
        conf.set(
            "celeborn.worker.graceful.shutdown.recoverPath",
            "${env:MY_RECOVERY_ROOT}/recover",
        )
        .unwrap();
        assert_eq!(
            conf.worker_graceful_shutdown_recover_path().unwrap(),
            "/var/lib/celeborn/recover"
        );
        assert_eq!(conf.worker_http_host().unwrap(), "worker-node-1.internal");

        // Deep clone isolation.
        let cloned = conf.clone();
        cloned.set("celeborn.worker.rpc.port", "12345").unwrap();
        assert_eq!(conf.worker_rpc_port().unwrap(), 0);
        assert_eq!(cloned.worker_rpc_port().unwrap(), 12345);

        // Validators reject invalid config values cleanly without panicking.
        let bad = CelebornConf::new();
        bad.set("celeborn.worker.http.port", "80").unwrap();
        assert!(bad.worker_http_port().is_err());

        bad.set("celeborn.shuffle.chunk.size", "3g").unwrap();
        assert!(bad.shuffle_chunk_size().is_err());

        bad.set(
            "celeborn.worker.graceful.shutdown.dbDeleteFailurePolicy",
            "BOGUS",
        )
        .unwrap();
        assert!(bad
            .worker_graceful_shutdown_db_delete_failure_policy()
            .is_err());

        bad.set("celeborn.metrics.sample.rate", "1.5").unwrap();
        assert!(bad.metrics_sample_rate().is_err());

        bad.set("celeborn.client.push.timeout", "0ms").unwrap();
        assert!(bad.push_data_timeout_ms().is_err());
        bad.set("celeborn.client.push.timeout", "-5s").unwrap();
        assert!(bad.push_data_timeout_ms().is_err());
    }

    #[test]
    fn primitive_unit_getters_network_provider_and_missing_file_errors() {
        let conf = CelebornConf::new();
        conf.set("celeborn.custom.timeout", "2m").unwrap();
        conf.set("celeborn.custom.size", "2g").unwrap();
        conf.set("celeborn.custom.flag", "true").unwrap();
        conf.set("celeborn.custom.ratio", "0.75").unwrap();

        assert_eq!(
            conf.get_time_as_seconds("celeborn.custom.timeout").unwrap(),
            120
        );
        assert_eq!(
            conf.get_time_as_ms("celeborn.custom.timeout").unwrap(),
            120_000
        );
        assert_eq!(
            conf.get_time_as_ms_or("celeborn.missing", "5s").unwrap(),
            5_000
        );
        assert_eq!(conf.get_size_as_gb("celeborn.custom.size").unwrap(), 2);
        assert_eq!(conf.get_size_as_mb("celeborn.custom.size").unwrap(), 2048);
        assert_eq!(
            conf.get_size_as_kb("celeborn.custom.size").unwrap(),
            2 * 1024 * 1024
        );
        assert_eq!(
            conf.get_size_as_bytes_or_i64("celeborn.missing.size", 4096)
                .unwrap(),
            4096
        );
        assert!(conf.get_bool("celeborn.custom.flag", false).unwrap());
        assert!((conf.get_double("celeborn.custom.ratio", 0.0).unwrap() - 0.75).abs() < 1e-9);

        // NetworkConfigProvider implementation on CelebornConf.
        let provider: &dyn NetworkConfigProvider = &conf;
        assert_eq!(provider.get("celeborn.custom.timeout").unwrap(), "2m");
        assert!(provider.get_bool("celeborn.custom.flag", false));
        assert_eq!(provider.get_or("celeborn.absent", "def"), "def");
        assert_eq!(provider.get_all().len(), 4);

        // Explicit --properties-file that does not exist must fail cleanly.
        let missing = Path::new("/nonexistent/celeborn-worker-test-12345.conf");
        assert!(conf.load_default_properties(Some(missing)).is_err());
        assert!(CelebornConf::from_file(missing).is_err());
    }

    #[test]
    fn properties_duplicate_keys_use_last_write_wins() {
        let raw = r#"
celeborn.worker.http.port        19196
celeborn.worker.rpc.port         9091
celeborn.worker.http.port        19296
rss.ha.service.id                custom-invalid
rss.ha.service.id                rss
celeborn.worker.rpc.port         9092
"#;

        // Direct parser deduplicates keys with last-write-wins semantics.
        let parsed = parse_properties_str(raw);
        assert_eq!(
            parsed,
            vec![
                ("celeborn.worker.http.port".to_string(), "19296".to_string()),
                ("celeborn.worker.rpc.port".to_string(), "9092".to_string()),
                ("rss.ha.service.id".to_string(), "rss".to_string()),
            ]
        );

        // load_from_properties_str with overwrite=false preserves pre-existing keys
        // while applying the last occurrence for duplicate keys in the input.
        let conf_no_overwrite = CelebornConf::new();
        conf_no_overwrite
            .set("celeborn.worker.rpc.port", "10000")
            .unwrap();
        conf_no_overwrite
            .load_from_properties_str(raw, false)
            .unwrap();
        assert_eq!(conf_no_overwrite.worker_http_port().unwrap(), 19296);
        assert_eq!(conf_no_overwrite.worker_rpc_port().unwrap(), 10000);
        assert_eq!(
            conf_no_overwrite.get_option("rss.ha.service.id").as_deref(),
            Some("rss")
        );

        // load_from_properties_str with overwrite=true also succeeds when an earlier
        // invalid removed-key value is overridden later in the same properties content.
        let conf_overwrite = CelebornConf::new();
        conf_overwrite
            .set("celeborn.worker.rpc.port", "10000")
            .unwrap();
        conf_overwrite.load_from_properties_str(raw, true).unwrap();
        assert_eq!(conf_overwrite.worker_http_port().unwrap(), 19296);
        assert_eq!(conf_overwrite.worker_rpc_port().unwrap(), 9092);

        // load_default_properties (file-backed) uses last-line-wins for unset keys
        // and preserves pre-existing overrides.
        let dir = TempDir::new().unwrap();
        let props_path = dir.path().join("celeborn-defaults.conf");
        fs::write(&props_path, raw).unwrap();

        assert_eq!(load_properties_from_file(&props_path).unwrap(), parsed);

        let conf_from_file = CelebornConf::new();
        conf_from_file
            .set("celeborn.worker.rpc.port", "11111")
            .unwrap();
        conf_from_file
            .load_default_properties(Some(&props_path))
            .unwrap();
        assert_eq!(conf_from_file.worker_http_port().unwrap(), 19296);
        assert_eq!(conf_from_file.worker_rpc_port().unwrap(), 11111);
        assert_eq!(
            conf_from_file.get_option("rss.ha.service.id").as_deref(),
            Some("rss")
        );

        // An un-overridden invalid removed-key value still fails validation.
        let bad_raw = "rss.ha.service.id custom-invalid\n";
        let conf_bad = CelebornConf::new();
        assert!(conf_bad.load_from_properties_str(bad_raw, false).is_err());
    }
}
