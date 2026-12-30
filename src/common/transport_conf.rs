//! Module-scoped [`TransportConf`] settings derived from [`CelebornConf`].
//!
//! Mirrors `org.apache.celeborn.common.network.util.TransportConf` and
//! `org.apache.celeborn.common.util.Utils.fromCelebornConf`, resolving per-module
//! (`rpc`, `rpc_service`, `rpc_app`, `push`, `fetch`, `replicate`, `data`) timeouts,
//! connection pool sizes, thread counts, frame/buffer limits, SASL authentication settings,
//! SSL/TLS settings, and idle connection timeouts.

use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

use tracing::warn;

use crate::common::conf::{
    entries, transport_module, transport_module_fallback, CelebornConf, IoMode,
};
use crate::common::config_entry::parse_byte_string_as_bytes;
use crate::common::error::{CelebornError, Result};

/// Default maximum transport frame payload size (256 MiB).
///
/// Bounds per-frame allocations while comfortably accommodating standard Celeborn RPC and
/// shuffle chunk frames.
pub const DEFAULT_MAX_FRAME_SIZE: usize = 256 * 1024 * 1024;

/// Hard protocol ceiling matching `TransportFrameDecoder.MAX_FRAME_SIZE` (`Integer.MAX_VALUE`).
pub const MAX_PROTOCOL_FRAME_SIZE: usize = i32::MAX as usize;

/// Snapshot of module-scoped TLS/SSL settings resolved from [`TransportConf`].
///
/// Passwords are redacted in [`fmt::Debug`] output.
#[derive(Clone, PartialEq, Eq)]
pub struct SslSettings {
    pub enabled: bool,
    pub protocol: String,
    pub requested_ciphers: Option<Vec<String>>,
    pub key_store: Option<PathBuf>,
    pub key_store_password: Option<String>,
    pub trust_store: Option<PathBuf>,
    pub trust_store_password: Option<String>,
    pub trust_store_reloading_enabled: bool,
    pub trust_store_reload_interval: Duration,
    pub max_encrypted_block_size: i32,
    pub handshake_timeout: Duration,
    pub auto_ssl_enabled: bool,
}

impl fmt::Debug for SslSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SslSettings")
            .field("enabled", &self.enabled)
            .field("protocol", &self.protocol)
            .field("requested_ciphers", &self.requested_ciphers)
            .field("key_store", &self.key_store)
            .field(
                "key_store_password",
                &self
                    .key_store_password
                    .as_ref()
                    .map(|_| "*********(redacted)"),
            )
            .field("trust_store", &self.trust_store)
            .field(
                "trust_store_password",
                &self
                    .trust_store_password
                    .as_ref()
                    .map(|_| "*********(redacted)"),
            )
            .field(
                "trust_store_reloading_enabled",
                &self.trust_store_reloading_enabled,
            )
            .field(
                "trust_store_reload_interval",
                &self.trust_store_reload_interval,
            )
            .field("max_encrypted_block_size", &self.max_encrypted_block_size)
            .field("handshake_timeout", &self.handshake_timeout)
            .field("auto_ssl_enabled", &self.auto_ssl_enabled)
            .finish()
    }
}

/// Central configuration view tracking module-scoped network, SASL, and TLS settings.
///
/// Mirrors `org.apache.celeborn.common.network.util.TransportConf`.
#[derive(Debug, Clone)]
pub struct TransportConf {
    module: String,
    celeborn_conf: CelebornConf,
}

impl TransportConf {
    /// Creates a new `TransportConf` bound to `module` and backed by `celeborn_conf`.
    pub fn new(module: impl Into<String>, celeborn_conf: CelebornConf) -> Self {
        Self {
            module: module.into(),
            celeborn_conf,
        }
    }

    /// Creates a module-scoped `TransportConf` from a parent [`CelebornConf`], mirroring
    /// `org.apache.celeborn.common.util.Utils.fromCelebornConf`.
    ///
    /// Clones `conf` before populating missing `serverThreads`, `clientThreads`, and (for the
    /// `push` module) `numConnectionsPerPeer` defaults derived from `num_usable_cores` capped by
    /// `celeborn.io.maxDefaultNettyThreads`, so the parent `CelebornConf` is never mutated.
    pub fn from_celeborn_conf(
        conf: &CelebornConf,
        module: impl Into<String>,
        num_usable_cores: usize,
    ) -> Result<Self> {
        let module = module.into();
        let cloned = conf.clone();
        let max_default_netty_threads = cloned.max_default_netty_threads()?;
        let num_threads = default_num_threads(num_usable_cores, max_default_netty_threads);
        let num_threads_str = num_threads.to_string();

        cloned.set_transport_conf_if_missing(
            &module,
            &entries::NETWORK_IO_SERVER_THREADS,
            &num_threads_str,
        )?;
        cloned.set_transport_conf_if_missing(
            &module,
            &entries::NETWORK_IO_CLIENT_THREADS,
            &num_threads_str,
        )?;
        if module == transport_module::PUSH_MODULE {
            cloned.set_transport_conf_if_missing(
                &module,
                &entries::NETWORK_IO_NUM_CONNECTIONS_PER_PEER,
                &num_threads_str,
            )?;
        }

        Ok(Self::new(module, cloned))
    }

    /// Returns the transport module name (e.g., `"rpc"`, `"rpc_service"`, `"push"`, `"fetch"`,
    /// `"replicate"`).
    #[inline]
    pub fn module_name(&self) -> &str {
        &self.module
    }

    /// Returns a reference to the underlying [`CelebornConf`].
    #[inline]
    pub fn celeborn_conf(&self) -> &CelebornConf {
        &self.celeborn_conf
    }

    // -------------------------------------------------------------------------
    // IO Mode & Buffers
    // -------------------------------------------------------------------------

    /// IO mode: `NIO`, `EPOLL`, or `KQUEUE`.
    ///
    /// Mirrors `TransportConf.ioMode()`: returns the configured per-module mode when native
    /// `EPOLL` or `KQUEUE` is available on the platform, otherwise `"NIO"`.
    pub fn io_mode(&self) -> String {
        if IoMode::platform_default() != IoMode::Nio {
            self.celeborn_conf.network_io_mode(&self.module)
        } else {
            IoMode::Nio.name().to_string()
        }
    }

    /// Parses [`Self::io_mode`] into a typed [`IoMode`].
    pub fn parsed_io_mode(&self) -> Result<IoMode> {
        self.io_mode().parse()
    }

    /// If true, prefer allocating off-heap / direct byte buffers.
    pub fn prefer_direct_bufs(&self) -> Result<bool> {
        self.celeborn_conf
            .network_io_prefer_direct_bufs(&self.module)
    }

    /// Receive buffer size (`SO_RCVBUF`) in bytes (`0` uses OS default).
    pub fn receive_buf(&self) -> Result<i32> {
        self.celeborn_conf.network_io_receive_buf(&self.module)
    }

    /// Send buffer size (`SO_SNDBUF`) in bytes (`0` uses OS default).
    pub fn send_buf(&self) -> Result<i32> {
        self.celeborn_conf.network_io_send_buf(&self.module)
    }

    /// Minimum block size threshold for memory-mapped reads in bytes (default `2m`).
    pub fn memory_map_bytes(&self) -> Result<i32> {
        self.celeborn_conf.network_io_memory_map_bytes(&self.module)
    }

    /// Whether to initialize file descriptors lazily until transfer begins.
    pub fn lazy_file_descriptor(&self) -> Result<bool> {
        self.celeborn_conf
            .network_io_lazy_file_descriptor(&self.module)
    }

    // -------------------------------------------------------------------------
    // Timeouts, Idle Timeouts, & Heartbeats
    // -------------------------------------------------------------------------

    /// Socket connect timeout in milliseconds (clamped to `>= 0`; default 10s).
    pub fn connect_timeout_ms(&self) -> Result<i32> {
        Ok(self
            .celeborn_conf
            .network_io_connect_timeout_ms(&self.module)?
            .max(0))
    }

    /// Socket connect timeout as a [`Duration`].
    pub fn connect_timeout(&self) -> Result<Duration> {
        Ok(Duration::from_millis(self.connect_timeout_ms()? as u64))
    }

    /// Connection active / idle timeout in milliseconds (clamped to `>= 0`; default 240s).
    pub fn connection_timeout_ms(&self) -> Result<i32> {
        Ok(self
            .celeborn_conf
            .network_io_connection_timeout_ms(&self.module)?
            .max(0))
    }

    /// Connection active / idle timeout as a [`Duration`].
    pub fn connection_timeout(&self) -> Result<Duration> {
        Ok(Duration::from_millis(self.connection_timeout_ms()? as u64))
    }

    /// Idle connection timeout in milliseconds (alias for [`Self::connection_timeout_ms`], used by
    /// channel idle-state handling).
    pub fn idle_timeout_ms(&self) -> Result<i32> {
        self.connection_timeout_ms()
    }

    /// Idle connection timeout as a [`Duration`] (alias for [`Self::connection_timeout`]).
    pub fn idle_timeout(&self) -> Result<Duration> {
        self.connection_timeout()
    }

    /// Whether the worker closes idle transport connections upon timeout.
    pub fn close_idle_connections(&self) -> Result<bool> {
        self.celeborn_conf.worker_close_idle_connections()
    }

    /// Heartbeat interval between worker and client in milliseconds (default 60s).
    pub fn channel_heartbeat_interval_ms(&self) -> Result<i64> {
        self.celeborn_conf.channel_heartbeat_interval(&self.module)
    }

    /// Heartbeat interval between worker and client as a [`Duration`].
    pub fn channel_heartbeat_interval(&self) -> Result<Duration> {
        Ok(Duration::from_millis(
            self.channel_heartbeat_interval_ms()?.max(0) as u64,
        ))
    }

    /// Number of threads for checking push data timeouts (default 4).
    pub fn push_data_timeout_checker_threads(&self) -> Result<i32> {
        self.celeborn_conf
            .push_data_timeout_checker_threads(&self.module)
    }

    /// Interval for checking push data timeouts in milliseconds (default 5s).
    pub fn push_data_timeout_check_interval_ms(&self) -> Result<i64> {
        self.celeborn_conf
            .push_data_timeout_check_interval(&self.module)
    }

    /// Interval for checking push data timeouts as a [`Duration`].
    pub fn push_data_timeout_check_interval(&self) -> Result<Duration> {
        Ok(Duration::from_millis(
            self.push_data_timeout_check_interval_ms()?.max(0) as u64,
        ))
    }

    /// Number of threads for checking fetch data timeouts (default 4).
    pub fn fetch_data_timeout_checker_threads(&self) -> Result<i32> {
        self.celeborn_conf
            .fetch_data_timeout_checker_threads(&self.module)
    }

    /// Interval for checking fetch data timeouts in milliseconds (default 5s).
    pub fn fetch_data_timeout_check_interval_ms(&self) -> Result<i64> {
        self.celeborn_conf
            .fetch_data_timeout_check_interval(&self.module)
    }

    /// Interval for checking fetch data timeouts as a [`Duration`].
    pub fn fetch_data_timeout_check_interval(&self) -> Result<Duration> {
        Ok(Duration::from_millis(
            self.fetch_data_timeout_check_interval_ms()?.max(0) as u64,
        ))
    }

    // -------------------------------------------------------------------------
    // Connection Pool, Threads, & Retries
    // -------------------------------------------------------------------------

    /// Number of concurrent connections between two peers (default 1, or core count for `push`
    /// when constructed via [`Self::from_celeborn_conf`]).
    pub fn num_connections_per_peer(&self) -> Result<i32> {
        self.celeborn_conf
            .network_io_num_connections_per_peer(&self.module)
    }

    /// Requested maximum length of the incoming connection queue (default 0).
    pub fn backlog(&self) -> Result<i32> {
        self.celeborn_conf.network_io_backlog(&self.module)
    }

    /// Number of threads used in the server thread pool (default 0, meaning 2x cores).
    pub fn server_threads(&self) -> Result<i32> {
        self.celeborn_conf.network_io_server_threads(&self.module)
    }

    /// Number of threads used in the client thread pool (default 0, meaning 2x cores).
    pub fn client_threads(&self) -> Result<i32> {
        self.celeborn_conf.network_io_client_threads(&self.module)
    }

    /// Whether to use conflict-avoiding event executor selection when creating transport clients.
    pub fn conflict_avoid_chooser_enable(&self) -> Result<bool> {
        self.celeborn_conf
            .network_io_conflict_avoid_chooser_enable(&self.module)
    }

    /// Maximum number of IO retries per request (default 3; 0 disables retries).
    pub fn max_io_retries(&self) -> Result<i32> {
        self.celeborn_conf.network_io_max_retries(&self.module)
    }

    /// Time to wait before retrying after an IO error in milliseconds (default 5s).
    pub fn io_retry_wait_time_ms(&self) -> Result<i32> {
        self.celeborn_conf.network_io_retry_wait_ms(&self.module)
    }

    /// Time to wait before retrying after an IO error as a [`Duration`].
    pub fn io_retry_wait_time(&self) -> Result<Duration> {
        Ok(Duration::from_millis(
            self.io_retry_wait_time_ms()?.max(0) as u64
        ))
    }

    // -------------------------------------------------------------------------
    // Frame & Transfer Limits
    // -------------------------------------------------------------------------

    /// Maximum allowed transport frame payload size in bytes (`messageSize + bodySize`).
    ///
    /// Resolves `celeborn.<module>.io.maxFrameSize` along the transport module fallback chain,
    /// falling back to `celeborn.network.io.maxFrameSize`, and finally to
    /// `max(DEFAULT_MAX_FRAME_SIZE, 2 * celeborn.shuffle.chunk.size + 1 MiB)` capped at
    /// [`MAX_PROTOCOL_FRAME_SIZE`].
    pub fn max_frame_size(&self) -> Result<usize> {
        let mut current = Some(self.module.as_str());
        while let Some(m) = current {
            let key = format!("celeborn.{m}.io.maxFrameSize");
            if let Some(raw) = self.celeborn_conf.get_option(&key) {
                return parse_max_frame_size(&key, &raw);
            }
            current = transport_module_fallback(m);
        }

        let global_key = "celeborn.network.io.maxFrameSize";
        if let Some(raw) = self.celeborn_conf.get_option(global_key) {
            return parse_max_frame_size(global_key, &raw);
        }

        let chunk_size = self.celeborn_conf.shuffle_chunk_size()?.max(0) as u64;
        let chunk_bound = chunk_size.saturating_mul(2).saturating_add(1024 * 1024);
        let bound = (DEFAULT_MAX_FRAME_SIZE as u64)
            .max(chunk_bound)
            .min(MAX_PROTOCOL_FRAME_SIZE as u64);
        Ok(bound as usize)
    }

    /// Maximum number of chunks allowed to be transferred simultaneously, if configured.
    pub fn max_chunks_being_transferred(&self) -> Result<Option<i64>> {
        self.celeborn_conf.shuffle_io_max_chunks_being_transferred()
    }

    /// Maximum encrypted block size when chunking streams over TLS/SSL (default `64k`).
    pub fn max_ssl_encrypted_block_size(&self) -> Result<i32> {
        self.celeborn_conf
            .max_ssl_encrypted_block_size(&self.module)
    }

    // -------------------------------------------------------------------------
    // SASL & Authentication
    // -------------------------------------------------------------------------

    /// Timeout for a single round trip of SASL message exchange in milliseconds (default 30s).
    pub fn sasl_timeout_ms(&self) -> Result<i32> {
        self.celeborn_conf.network_io_sasl_timeout_ms(&self.module)
    }

    /// Timeout for a single round trip of SASL message exchange as a [`Duration`].
    pub fn sasl_timeout(&self) -> Result<Duration> {
        Ok(Duration::from_millis(self.sasl_timeout_ms()?.max(0) as u64))
    }

    /// Whether SASL authentication is enabled on the server (requires internal port enabled).
    pub fn auth_enabled(&self) -> Result<bool> {
        self.celeborn_conf.auth_enabled()
    }

    /// Whether `celeborn.auth.enabled` is set without checking internal port configuration.
    pub fn auth_enabled_on_client(&self) -> Result<bool> {
        self.celeborn_conf.auth_enabled_on_client()
    }

    // -------------------------------------------------------------------------
    // TLS / SSL Settings
    // -------------------------------------------------------------------------

    /// Whether TLS/SSL wire encryption is enabled for this module.
    pub fn ssl_enabled(&self) -> Result<bool> {
        self.celeborn_conf.ssl_enabled(&self.module)
    }

    /// Requested TLS protocol name (default `"TLSv1.2"`).
    pub fn ssl_protocol(&self) -> Result<String> {
        self.celeborn_conf.ssl_protocol(&self.module)
    }

    /// Requested TLS cipher suites, parsed from a comma-separated list if configured.
    pub fn ssl_requested_ciphers(&self) -> Result<Option<Vec<String>>> {
        self.celeborn_conf.ssl_requested_ciphers(&self.module)
    }

    /// Path to the TLS keystore file (may be relative to the current directory).
    pub fn ssl_key_store(&self) -> Result<Option<PathBuf>> {
        self.celeborn_conf.ssl_key_store(&self.module)
    }

    /// Password for the TLS keystore file.
    pub fn ssl_key_store_password(&self) -> Result<Option<String>> {
        self.celeborn_conf.ssl_key_store_password(&self.module)
    }

    /// Path to the TLS truststore file (may be relative to the current directory).
    pub fn ssl_trust_store(&self) -> Result<Option<PathBuf>> {
        self.celeborn_conf.ssl_trust_store(&self.module)
    }

    /// Password for the TLS truststore file.
    pub fn ssl_trust_store_password(&self) -> Result<Option<String>> {
        self.celeborn_conf.ssl_trust_store_password(&self.module)
    }

    /// Whether periodic truststore file reloading is enabled.
    pub fn ssl_trust_store_reloading_enabled(&self) -> Result<bool> {
        self.celeborn_conf
            .ssl_trust_store_reloading_enabled(&self.module)
    }

    /// Interval in milliseconds for reloading the truststore file (default 10s).
    pub fn ssl_trust_store_reload_interval_ms(&self) -> Result<i32> {
        self.celeborn_conf
            .ssl_trust_store_reload_interval_ms(&self.module)
    }

    /// Interval for reloading the truststore file as a [`Duration`].
    pub fn ssl_trust_store_reload_interval(&self) -> Result<Duration> {
        Ok(Duration::from_millis(
            self.ssl_trust_store_reload_interval_ms()?.max(0) as u64,
        ))
    }

    /// Timeout in milliseconds for the TLS handshake (default 10s).
    pub fn ssl_handshake_timeout_ms(&self) -> Result<i32> {
        self.celeborn_conf.ssl_handshake_timeout_ms(&self.module)
    }

    /// Timeout for the TLS handshake as a [`Duration`].
    pub fn ssl_handshake_timeout(&self) -> Result<Duration> {
        Ok(Duration::from_millis(
            self.ssl_handshake_timeout_ms()?.max(0) as u64,
        ))
    }

    /// Returns true if SSL is enabled and either no keystore is configured (client-only mode) or
    /// the configured keystore path exists on disk.
    ///
    /// Mirrors `TransportConf.sslEnabledAndKeysAreValid()`.
    pub fn ssl_enabled_and_keys_are_valid(&self) -> Result<bool> {
        if !self.ssl_enabled()? {
            return Ok(false);
        }
        if let Some(key_store) = self.ssl_key_store()? {
            if !key_store.exists() {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Returns whether auto-SSL is active for this module.
    ///
    /// Mirrors `TransportConf.autoSslEnabled()`: only supported for
    /// [`transport_module::RPC_LIFECYCLEMANAGER_MODULE`], and requires `autoSslEnabled = true`
    /// with neither keystore nor truststore configured.
    pub fn auto_ssl_enabled(&self) -> Result<bool> {
        if self.module != transport_module::RPC_LIFECYCLEMANAGER_MODULE {
            return Ok(false);
        }
        if !self.celeborn_conf.is_auto_ssl_enabled(&self.module)? {
            return Ok(false);
        }

        let keystore = self.celeborn_conf.ssl_key_store(&self.module)?;
        let truststore = self.celeborn_conf.ssl_trust_store(&self.module)?;
        let should_enable = keystore.is_none() && truststore.is_none();

        if !should_enable {
            warn!(
                module = %self.module,
                keystore = ?keystore,
                truststore = ?truststore,
                "Auto ssl for {} disabled as keystore or truststore was configured",
                self.module
            );
        }

        Ok(should_enable)
    }

    /// Resolves all TLS/SSL settings for this module into a single [`SslSettings`] snapshot.
    pub fn ssl_settings(&self) -> Result<SslSettings> {
        Ok(SslSettings {
            enabled: self.ssl_enabled()?,
            protocol: self.ssl_protocol()?,
            requested_ciphers: self.ssl_requested_ciphers()?,
            key_store: self.ssl_key_store()?,
            key_store_password: self.ssl_key_store_password()?,
            trust_store: self.ssl_trust_store()?,
            trust_store_password: self.ssl_trust_store_password()?,
            trust_store_reloading_enabled: self.ssl_trust_store_reloading_enabled()?,
            trust_store_reload_interval: self.ssl_trust_store_reload_interval()?,
            max_encrypted_block_size: self.max_ssl_encrypted_block_size()?,
            handshake_timeout: self.ssl_handshake_timeout()?,
            auto_ssl_enabled: self.auto_ssl_enabled()?,
        })
    }
}

fn default_num_threads(num_usable_cores: usize, max_default_netty_threads: i32) -> i32 {
    let available = if num_usable_cores > 0 {
        num_usable_cores
    } else {
        std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1)
    };
    let available_i32 = i32::try_from(available).unwrap_or(i32::MAX);
    available_i32.min(max_default_netty_threads)
}

fn parse_max_frame_size(key: &str, raw: &str) -> Result<usize> {
    let bytes = parse_byte_string_as_bytes(raw)?;
    if bytes <= 0 || bytes > i64::from(i32::MAX) {
        return Err(CelebornError::invalid_config(format!(
            "Invalid {key}: {raw} (must be between 1 byte and {} bytes)",
            i32::MAX
        )));
    }
    Ok(bytes as usize)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::File;
    use tempfile::tempdir;

    #[test]
    fn defaults_match_celeborn_transport_conf() {
        let conf = CelebornConf::new();
        let tc = TransportConf::new(transport_module::PUSH_MODULE, conf);

        assert_eq!(tc.module_name(), "push");
        assert_eq!(tc.io_mode(), IoMode::platform_default().name());
        assert_eq!(tc.parsed_io_mode().unwrap(), IoMode::platform_default());
        assert!(tc.prefer_direct_bufs().unwrap());
        assert_eq!(tc.connect_timeout_ms().unwrap(), 10_000);
        assert_eq!(tc.connect_timeout().unwrap(), Duration::from_secs(10));
        assert_eq!(tc.connection_timeout_ms().unwrap(), 240_000);
        assert_eq!(tc.connection_timeout().unwrap(), Duration::from_secs(240));
        assert_eq!(tc.idle_timeout_ms().unwrap(), 240_000);
        assert_eq!(tc.idle_timeout().unwrap(), Duration::from_secs(240));
        assert!(!tc.close_idle_connections().unwrap());
        assert_eq!(tc.num_connections_per_peer().unwrap(), 1);
        assert_eq!(tc.backlog().unwrap(), 0);
        assert_eq!(tc.server_threads().unwrap(), 0);
        assert_eq!(tc.client_threads().unwrap(), 0);
        assert!(!tc.conflict_avoid_chooser_enable().unwrap());
        assert_eq!(tc.receive_buf().unwrap(), 0);
        assert_eq!(tc.send_buf().unwrap(), 0);
        assert_eq!(tc.max_io_retries().unwrap(), 3);
        assert_eq!(tc.io_retry_wait_time_ms().unwrap(), 5_000);
        assert_eq!(tc.io_retry_wait_time().unwrap(), Duration::from_secs(5));
        assert_eq!(tc.memory_map_bytes().unwrap(), 2 * 1024 * 1024);
        assert!(tc.lazy_file_descriptor().unwrap());
        assert_eq!(tc.push_data_timeout_checker_threads().unwrap(), 4);
        assert_eq!(tc.push_data_timeout_check_interval_ms().unwrap(), 5_000);
        assert_eq!(
            tc.push_data_timeout_check_interval().unwrap(),
            Duration::from_secs(5)
        );
        assert_eq!(tc.fetch_data_timeout_checker_threads().unwrap(), 4);
        assert_eq!(tc.fetch_data_timeout_check_interval_ms().unwrap(), 5_000);
        assert_eq!(
            tc.fetch_data_timeout_check_interval().unwrap(),
            Duration::from_secs(5)
        );
        assert_eq!(tc.channel_heartbeat_interval_ms().unwrap(), 60_000);
        assert_eq!(
            tc.channel_heartbeat_interval().unwrap(),
            Duration::from_secs(60)
        );
        assert_eq!(tc.sasl_timeout_ms().unwrap(), 30_000);
        assert_eq!(tc.sasl_timeout().unwrap(), Duration::from_secs(30));
        assert!(!tc.auth_enabled().unwrap());
        assert!(!tc.auth_enabled_on_client().unwrap());
        assert!(!tc.ssl_enabled().unwrap());
        assert_eq!(tc.ssl_protocol().unwrap(), "TLSv1.2");
        assert!(tc.ssl_requested_ciphers().unwrap().is_none());
        assert!(tc.ssl_key_store().unwrap().is_none());
        assert!(tc.ssl_key_store_password().unwrap().is_none());
        assert!(tc.ssl_trust_store().unwrap().is_none());
        assert!(tc.ssl_trust_store_password().unwrap().is_none());
        assert!(!tc.ssl_trust_store_reloading_enabled().unwrap());
        assert_eq!(tc.ssl_trust_store_reload_interval_ms().unwrap(), 10_000);
        assert_eq!(
            tc.ssl_trust_store_reload_interval().unwrap(),
            Duration::from_secs(10)
        );
        assert_eq!(tc.max_ssl_encrypted_block_size().unwrap(), 64 * 1024);
        assert_eq!(tc.ssl_handshake_timeout_ms().unwrap(), 10_000);
        assert_eq!(tc.ssl_handshake_timeout().unwrap(), Duration::from_secs(10));
        assert!(!tc.ssl_enabled_and_keys_are_valid().unwrap());
        assert!(!tc.auto_ssl_enabled().unwrap());
        assert_eq!(tc.max_frame_size().unwrap(), DEFAULT_MAX_FRAME_SIZE);
        assert!(tc.max_chunks_being_transferred().unwrap().is_none());
    }

    #[test]
    fn per_module_resolution_for_rpc_push_fetch_replicate() {
        let conf = CelebornConf::new();
        conf.set("celeborn.rpc.io.connectTimeout", "3s").unwrap();
        conf.set("celeborn.rpc.io.connectionTimeout", "45s")
            .unwrap();
        conf.set("celeborn.rpc.io.numConnectionsPerPeer", "2")
            .unwrap();
        conf.set("celeborn.rpc.io.saslTimeout", "12s").unwrap();
        conf.set("celeborn.rpc_service.io.backLog", "256").unwrap();

        conf.set("celeborn.push.io.connectTimeout", "7s").unwrap();
        conf.set("celeborn.push.io.numConnectionsPerPeer", "8")
            .unwrap();
        conf.set("celeborn.push.io.receiveBuffer", "1m").unwrap();
        conf.set("celeborn.push.io.sendBuffer", "2m").unwrap();
        conf.set("celeborn.push.io.maxRetries", "5").unwrap();
        conf.set("celeborn.push.io.retryWait", "2s").unwrap();
        conf.set("celeborn.push.push.timeoutCheck.threads", "6")
            .unwrap();
        conf.set("celeborn.push.push.timeoutCheck.interval", "1500ms")
            .unwrap();
        conf.set("celeborn.push.heartbeat.interval", "15s").unwrap();
        conf.set("celeborn.push.io.conflictAvoidChooser.enable", "true")
            .unwrap();

        conf.set("celeborn.fetch.io.connectionTimeout", "90s")
            .unwrap();
        conf.set("celeborn.fetch.fetch.timeoutCheck.threads", "3")
            .unwrap();
        conf.set("celeborn.fetch.fetch.timeoutCheck.interval", "2500ms")
            .unwrap();
        conf.set("celeborn.fetch.io.lazyFD", "false").unwrap();
        conf.set("celeborn.fetch.storage.memoryMapThreshold", "4m")
            .unwrap();

        conf.set("celeborn.replicate.io.connectTimeout", "15s")
            .unwrap();
        conf.set("celeborn.replicate.io.serverThreads", "12")
            .unwrap();
        conf.set("celeborn.replicate.io.clientThreads", "16")
            .unwrap();
        conf.set("celeborn.replicate.io.preferDirectBufs", "false")
            .unwrap();
        conf.set("celeborn.worker.closeIdleConnections", "true")
            .unwrap();

        // rpc_service falls back to rpc for unset keys while keeping its own overrides.
        let rpc_service = TransportConf::new(transport_module::RPC_SERVICE_MODULE, conf.clone());
        assert_eq!(rpc_service.connect_timeout_ms().unwrap(), 3_000);
        assert_eq!(rpc_service.connection_timeout_ms().unwrap(), 45_000);
        assert_eq!(rpc_service.num_connections_per_peer().unwrap(), 2);
        assert_eq!(rpc_service.sasl_timeout_ms().unwrap(), 12_000);
        assert_eq!(rpc_service.backlog().unwrap(), 256);

        let push = TransportConf::new(transport_module::PUSH_MODULE, conf.clone());
        assert_eq!(push.connect_timeout_ms().unwrap(), 7_000);
        assert_eq!(push.num_connections_per_peer().unwrap(), 8);
        assert_eq!(push.receive_buf().unwrap(), 1024 * 1024);
        assert_eq!(push.send_buf().unwrap(), 2 * 1024 * 1024);
        assert_eq!(push.max_io_retries().unwrap(), 5);
        assert_eq!(push.io_retry_wait_time_ms().unwrap(), 2_000);
        assert_eq!(push.push_data_timeout_checker_threads().unwrap(), 6);
        assert_eq!(push.push_data_timeout_check_interval_ms().unwrap(), 1_500);
        assert_eq!(push.channel_heartbeat_interval_ms().unwrap(), 15_000);
        assert!(push.conflict_avoid_chooser_enable().unwrap());
        assert!(push.close_idle_connections().unwrap());

        let fetch = TransportConf::new(transport_module::FETCH_MODULE, conf.clone());
        assert_eq!(fetch.connection_timeout_ms().unwrap(), 90_000);
        assert_eq!(fetch.idle_timeout().unwrap(), Duration::from_secs(90));
        assert_eq!(fetch.fetch_data_timeout_checker_threads().unwrap(), 3);
        assert_eq!(fetch.fetch_data_timeout_check_interval_ms().unwrap(), 2_500);
        assert!(!fetch.lazy_file_descriptor().unwrap());
        assert_eq!(fetch.memory_map_bytes().unwrap(), 4 * 1024 * 1024);

        let replicate = TransportConf::new(transport_module::REPLICATE_MODULE, conf);
        assert_eq!(replicate.connect_timeout_ms().unwrap(), 15_000);
        assert_eq!(replicate.server_threads().unwrap(), 12);
        assert_eq!(replicate.client_threads().unwrap(), 16);
        assert!(!replicate.prefer_direct_bufs().unwrap());
    }

    #[test]
    fn from_celeborn_conf_populates_threads_and_push_pool_without_mutating_parent() {
        let parent = CelebornConf::new();
        parent
            .set("celeborn.io.maxDefaultNettyThreads", "16")
            .unwrap();

        let push =
            TransportConf::from_celeborn_conf(&parent, transport_module::PUSH_MODULE, 32).unwrap();
        assert_eq!(push.server_threads().unwrap(), 16);
        assert_eq!(push.client_threads().unwrap(), 16);
        assert_eq!(push.num_connections_per_peer().unwrap(), 16);

        // Non-push modules should not overwrite numConnectionsPerPeer.
        let fetch =
            TransportConf::from_celeborn_conf(&parent, transport_module::FETCH_MODULE, 6).unwrap();
        assert_eq!(fetch.server_threads().unwrap(), 6);
        assert_eq!(fetch.client_threads().unwrap(), 6);
        assert_eq!(fetch.num_connections_per_peer().unwrap(), 1);

        // Parent conf must remain unmutated.
        assert_eq!(
            parent
                .network_io_server_threads(transport_module::PUSH_MODULE)
                .unwrap(),
            0
        );
        assert_eq!(
            parent
                .network_io_num_connections_per_peer(transport_module::PUSH_MODULE)
                .unwrap(),
            1
        );

        // Explicit parent settings must be preserved, including via module fallback.
        parent.set("celeborn.rpc.io.serverThreads", "4").unwrap();
        let rpc_svc =
            TransportConf::from_celeborn_conf(&parent, transport_module::RPC_SERVICE_MODULE, 10)
                .unwrap();
        assert_eq!(rpc_svc.server_threads().unwrap(), 4);
        assert_eq!(rpc_svc.client_threads().unwrap(), 10);
    }

    #[test]
    fn negative_timeouts_clamp_to_zero() {
        let conf = CelebornConf::new();
        conf.set("celeborn.push.io.connectTimeout", "-500ms")
            .unwrap();
        conf.set("celeborn.push.io.connectionTimeout", "-10s")
            .unwrap();

        let tc = TransportConf::new(transport_module::PUSH_MODULE, conf);
        assert_eq!(tc.connect_timeout_ms().unwrap(), 0);
        assert_eq!(tc.connect_timeout().unwrap(), Duration::ZERO);
        assert_eq!(tc.connection_timeout_ms().unwrap(), 0);
        assert_eq!(tc.connection_timeout().unwrap(), Duration::ZERO);
    }

    #[test]
    fn frame_limits_resolve_with_module_fallback_and_chunk_size_headroom() {
        let conf = CelebornConf::new();
        conf.set("celeborn.rpc.io.maxFrameSize", "32m").unwrap();
        conf.set("celeborn.network.io.maxFrameSize", "64m").unwrap();

        let rpc_svc = TransportConf::new(transport_module::RPC_SERVICE_MODULE, conf.clone());
        assert_eq!(rpc_svc.max_frame_size().unwrap(), 32 * 1024 * 1024);

        let fetch = TransportConf::new(transport_module::FETCH_MODULE, conf.clone());
        assert_eq!(fetch.max_frame_size().unwrap(), 64 * 1024 * 1024);

        // Invalid frame sizes are rejected.
        let bad = CelebornConf::new();
        bad.set("celeborn.push.io.maxFrameSize", "0").unwrap();
        let bad_tc = TransportConf::new(transport_module::PUSH_MODULE, bad);
        assert!(bad_tc.max_frame_size().is_err());

        // Large shuffle chunk size expands default frame limit safely.
        let big_chunk = CelebornConf::new();
        big_chunk
            .set("celeborn.shuffle.chunk.size", "200m")
            .unwrap();
        let big_tc = TransportConf::new(transport_module::FETCH_MODULE, big_chunk);
        assert_eq!(big_tc.max_frame_size().unwrap(), 401 * 1024 * 1024);
    }

    #[test]
    fn sasl_auth_settings_honor_internal_port_requirement() {
        let conf = CelebornConf::new();
        conf.set("celeborn.auth.enabled", "true").unwrap();
        conf.set("celeborn.rpc_service.io.saslTimeout", "45s")
            .unwrap();

        let tc = TransportConf::new(transport_module::RPC_SERVICE_MODULE, conf.clone());
        assert_eq!(tc.sasl_timeout_ms().unwrap(), 45_000);
        assert!(tc.auth_enabled_on_client().unwrap());
        // Without internal port enabled, server auth_enabled returns an error.
        assert!(tc.auth_enabled().is_err());

        conf.set("celeborn.internal.port.enabled", "true").unwrap();
        let tc_enabled = TransportConf::new(transport_module::RPC_SERVICE_MODULE, conf);
        assert!(tc_enabled.auth_enabled().unwrap());
    }

    #[test]
    fn ssl_settings_validation_and_redaction() {
        let dir = tempdir().unwrap();
        let ks_path = dir.path().join("worker-keystore.jks");
        let ts_path = dir.path().join("worker-truststore.jks");
        File::create(&ks_path).unwrap();
        File::create(&ts_path).unwrap();

        let conf = CelebornConf::new();
        conf.set("celeborn.ssl.enabled", "true").unwrap();
        conf.set("celeborn.ssl.protocol", "TLSv1.3").unwrap();
        conf.set(
            "celeborn.ssl.replicate.enabledAlgorithms",
            "TLS_AES_256_GCM_SHA384, TLS_AES_128_GCM_SHA256",
        )
        .unwrap();
        conf.set("celeborn.ssl.replicate.keyStore", ks_path.to_str().unwrap())
            .unwrap();
        conf.set("celeborn.ssl.replicate.keyStorePassword", "super-secret-ks")
            .unwrap();
        conf.set(
            "celeborn.ssl.replicate.trustStore",
            ts_path.to_str().unwrap(),
        )
        .unwrap();
        conf.set(
            "celeborn.ssl.replicate.trustStorePassword",
            "super-secret-ts",
        )
        .unwrap();
        conf.set("celeborn.ssl.replicate.trustStoreReloadingEnabled", "true")
            .unwrap();
        conf.set("celeborn.ssl.replicate.trustStoreReloadIntervalMs", "15s")
            .unwrap();
        conf.set("celeborn.ssl.replicate.maxEncryptedBlockSize", "128k")
            .unwrap();
        conf.set("celeborn.ssl.replicate.sslHandshakeTimeoutMs", "20s")
            .unwrap();

        let tc = TransportConf::new(transport_module::REPLICATE_MODULE, conf.clone());
        assert!(tc.ssl_enabled().unwrap());
        assert!(tc.ssl_enabled_and_keys_are_valid().unwrap());
        assert_eq!(tc.ssl_protocol().unwrap(), "TLSv1.3");
        assert_eq!(
            tc.ssl_requested_ciphers().unwrap(),
            Some(vec![
                "TLS_AES_256_GCM_SHA384".to_string(),
                "TLS_AES_128_GCM_SHA256".to_string()
            ])
        );
        assert_eq!(tc.ssl_key_store().unwrap(), Some(ks_path));
        assert_eq!(
            tc.ssl_key_store_password().unwrap().as_deref(),
            Some("super-secret-ks")
        );
        assert_eq!(tc.ssl_trust_store().unwrap(), Some(ts_path));
        assert_eq!(
            tc.ssl_trust_store_password().unwrap().as_deref(),
            Some("super-secret-ts")
        );
        assert!(tc.ssl_trust_store_reloading_enabled().unwrap());
        assert_eq!(tc.ssl_trust_store_reload_interval_ms().unwrap(), 15_000);
        assert_eq!(tc.max_ssl_encrypted_block_size().unwrap(), 128 * 1024);
        assert_eq!(tc.ssl_handshake_timeout_ms().unwrap(), 20_000);

        // SslSettings Debug must redact secrets.
        let snapshot = tc.ssl_settings().unwrap();
        let debug_str = format!("{snapshot:?}");
        assert!(!debug_str.contains("super-secret-ks"));
        assert!(!debug_str.contains("super-secret-ts"));
        assert!(debug_str.contains("redacted"));

        // Client-only mode: SSL enabled with no keystore configured is valid.
        let client_tc = TransportConf::new(transport_module::FETCH_MODULE, conf.clone());
        assert!(client_tc.ssl_enabled().unwrap());
        assert!(client_tc.ssl_key_store().unwrap().is_none());
        assert!(client_tc.ssl_enabled_and_keys_are_valid().unwrap());

        // Missing keystore path on disk invalidates SSL.
        client_tc
            .celeborn_conf()
            .set(
                "celeborn.ssl.fetch.keyStore",
                dir.path().join("nonexistent.jks").to_str().unwrap(),
            )
            .unwrap();
        assert!(!client_tc.ssl_enabled_and_keys_are_valid().unwrap());
    }

    #[test]
    fn auto_ssl_rules_match_java() {
        let conf = CelebornConf::new();
        conf.set("celeborn.ssl.rpc_app.autoSslEnabled", "true")
            .unwrap();

        // Only RPC_LIFECYCLEMANAGER_MODULE supports auto-SSL.
        let push_tc = TransportConf::new(transport_module::PUSH_MODULE, conf.clone());
        assert!(!push_tc.auto_ssl_enabled().unwrap());

        let app_client_tc =
            TransportConf::new(transport_module::RPC_APP_CLIENT_MODULE, conf.clone());
        assert!(!app_client_tc.auto_ssl_enabled().unwrap());

        let lm_tc = TransportConf::new(transport_module::RPC_LIFECYCLEMANAGER_MODULE, conf.clone());
        assert!(lm_tc.auto_ssl_enabled().unwrap());

        // Configuring keystore disables auto-SSL.
        let with_ks = conf.clone();
        with_ks
            .set("celeborn.ssl.rpc_app.keyStore", "/tmp/some.jks")
            .unwrap();
        let lm_with_ks = TransportConf::new(transport_module::RPC_LIFECYCLEMANAGER_MODULE, with_ks);
        assert!(!lm_with_ks.auto_ssl_enabled().unwrap());

        // Configuring truststore also disables auto-SSL.
        let with_ts = conf;
        with_ts
            .set("celeborn.ssl.rpc_app.trustStore", "/tmp/trust.jks")
            .unwrap();
        let lm_with_ts = TransportConf::new(transport_module::RPC_LIFECYCLEMANAGER_MODULE, with_ts);
        assert!(!lm_with_ts.auto_ssl_enabled().unwrap());
    }

    #[test]
    fn io_mode_override_on_native_platforms() {
        let conf = CelebornConf::new();
        conf.set("celeborn.push.io.mode", "NIO").unwrap();
        let tc = TransportConf::new(transport_module::PUSH_MODULE, conf);
        assert_eq!(tc.io_mode(), "NIO");
        assert_eq!(tc.parsed_io_mode().unwrap(), IoMode::Nio);
    }
}
