//! `Worker` bootstrap, `WorkerArguments` CLI parsing, `IntParam`, Master registration,
//! periodic heartbeat loop, HA failover, expired shuffle cleanup, graceful drain/decommission,
//! and `WorkerHttpBackend` wiring.
//!
//! Mirrors Apache Celeborn 0.7.0:
//! - `org.apache.celeborn.common.util.IntParam`
//! - `org.apache.celeborn.service.deploy.worker.WorkerArguments`
//! - `org.apache.celeborn.service.deploy.worker.Worker`

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::common::conf::{entries, CelebornConf};
use crate::common::dynamic_config::{ConfigService, DynamicConfigServiceFactory};
use crate::common::error::{CelebornError, Result};
use crate::common::transport_conf::TransportConf;
use crate::common::utils::{CelebornRackResolver, LoggerRegistry, ShutdownHookManager, Utils};
use crate::fetch::fetch_handler::FetchHandler;
use crate::http::backend::{UnavailablePeer, WorkerHttpBackend, SERVICE_WORKER};
use crate::http::server::HttpService;
use crate::metrics::sinks::MetricsSystem;
use crate::metrics::sources::{
    ResourceConsumptionSource, SystemMiscSource, ThreadPoolSource, WorkerSource,
};
use crate::metrics::{Labels, Role, Source};
use crate::proto::control_messages::{
    ControlMessage, HeartbeatFromWorker, HeartbeatFromWorkerResponse, RegisterWorker,
    ReportWorkerDecommission, ReportWorkerUnavailable, WorkerLost,
};
use crate::proto::domain::{
    CelebornExitKind, ResourceConsumption, RpcNameConstants, StorageType, TransportModuleConstants,
    UserIdentifier, WorkerInfo, WorkerPartitionLocationInfo, WorkerStatus,
};
use crate::proto::pb::pb_worker_status::State;
use crate::proto::pb::{
    MessageType, PbHeartbeatFromWorker, PbHeartbeatFromWorkerResponse, PbRegisterWorker,
    PbRegisterWorkerResponse, PbWorkerLost, PbWorkerLostResponse, WorkerEventType,
};
use crate::rpc::master_client::MasterClient;
use crate::rpc::netty_rpc_env::NettyRpcEnv;
use crate::rpc::rpc_core::{
    RpcAddress, RpcEndpoint, RpcEndpointRef, RpcEnv, RpcEnvConfig, RpcSecurityContext,
    ServerSaslContext,
};
use crate::rpc::secret_registry::WorkerSecretRegistryImpl;
use crate::storage::congestion::{CongestionController, MemoryUsageProvider};
use crate::storage::memory::{
    MemoryManager, MemoryManagerOptions, MemoryPressureListener as StorageMemoryPressureListener,
    ServingState,
};
use crate::storage::sorter::PartitionFilesSorter;
use crate::storage::storage_manager::{StorageManager, StorageManagerOptions};
use crate::storage::tier_writer::TierStorageManager;
use crate::transport::channels_limiter::{
    ChannelsLimiter, MemoryPressureListener as TransportMemoryPressureListener,
};
use crate::transport::client::TransportClientFactory;
use crate::transport::sasl::SecretRegistry;
use crate::transport::server::{
    BaseMessageHandler, SaslServerBootstrap, TransportContext, TransportServer,
    TransportServerBootstrap,
};
use parking_lot::Mutex;
use tokio::runtime::Handle;
use tokio::sync::{mpsc, watch, Semaphore};
use tokio::task::JoinHandle;
use tracing::{debug, error, info, warn};

use crate::worker::controller::{Controller, InternalRpcEndpoint};
use crate::worker::push_handler::PushDataHandler;
use crate::worker::state::{WorkerState, WorkingPartitionRegistry};
use crate::worker::status_manager::{CallbackWorkerStatusHooks, WorkerStatusManager};

/// Priority used when registering the worker shutdown hook, matching
/// `Worker.WORKER_SHUTDOWN_PRIORITY = 100`.
pub const WORKER_SHUTDOWN_PRIORITY: i32 = 100;

/// Default retry interval between `RegisterWorker` attempts (`2000ms` in `Worker.scala`).
pub const DEFAULT_REGISTER_RETRY_INTERVAL: Duration = Duration::from_millis(2_000);

/// Bounded capacity for the asynchronous expired-shuffle cleanup queue.
pub const DEFAULT_CLEAN_TASK_QUEUE_CAPACITY: usize = 4_096;

/// Upstream Apache Celeborn protocol version tracked by this release.
pub const UPSTREAM_CELEBORN_VERSION: &str = "0.7.0";

/// Formatted version string printed for `--version` / `-V`.
pub const WORKER_VERSION: &str = concat!(
    "celeborn-worker ",
    env!("CARGO_PKG_VERSION"),
    " (Apache Celeborn 0.7.0 compatible)"
);

/// Usage text matching `WorkerArguments.printUsageAndExit`.
pub const WORKER_USAGE: &str = r#"Usage: Worker [options] <master>

<master> must be a URL of the form celeborn://hostname:port
Options:
  -h HOST, --host HOST     Hostname to listen on
  -p PORT, --port PORT     Port to listen on (default: random)
  --internal-port PORT     Port for internal communication (default: random)
  --properties-file FILE   Path to a custom Celeborn properties file.
                           Default is conf/celeborn-defaults.conf.
  -V, --version            Print version and compatible Apache Celeborn version."#;

#[inline]
fn current_time_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

// ============================================================================
// IntParam (`IntParam.scala`)
// ============================================================================

/// Extractor utility for parsing strings into 32-bit signed integers.
///
/// Mirrors `org.apache.celeborn.common.util.IntParam`.
#[derive(Debug, Default, Clone, Copy)]
pub struct IntParam;

impl IntParam {
    /// Parses `s` into an `i32`, returning `None` if `s` is not a valid base-10 32-bit integer.
    ///
    /// Mirrors `IntParam.unapply(str: String): Option[Int]`.
    #[inline]
    pub fn unapply(s: &str) -> Option<i32> {
        s.parse::<i32>().ok()
    }

    /// Parses `s` into a TCP port (`u16`, `0..=65535`) via [`Self::unapply`].
    #[inline]
    pub fn parse_port(s: &str) -> Option<u16> {
        let v = Self::unapply(s)?;
        u16::try_from(v).ok()
    }
}

// ============================================================================
// WorkerArguments (`WorkerArguments.scala`)
// ============================================================================

/// Error returned while parsing CLI arguments or loading `--properties-file`.
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum WorkerArgumentsError {
    #[error("{0}")]
    InvalidArgument(String),

    #[error("Invalid host '{host}': {source}")]
    InvalidHost {
        host: String,
        #[source]
        source: Box<CelebornError>,
    },

    #[error("Failed to load Celeborn properties: {0}")]
    PropertiesLoad(#[from] Box<CelebornError>),
}

/// Outcome of [`WorkerArguments::parse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkerArgumentsOutcome {
    /// Parsed arguments ready to construct a [`Worker`].
    Parsed(WorkerArguments),
    /// `--help` was requested; caller should print usage text and exit `0`.
    Help(&'static str),
    /// `--version` / `-V` was requested; caller should print version text and exit `0`.
    Version(&'static str),
}

/// Parsed command-line arguments for the Celeborn Worker binary.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.WorkerArguments`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerArguments {
    host: String,
    host_explicit: bool,
    port: i32,
    port_explicit: bool,
    internal_port: i32,
    internal_port_explicit: bool,
    master: Option<String>,
    properties_file: Option<PathBuf>,
}

impl WorkerArguments {
    /// Parses `args` (excluding argv[0]), loads properties into `conf` from `--properties-file`
    /// or the default `celeborn-defaults.conf`, and fills defaults from `conf`.
    ///
    /// Mirrors `new WorkerArguments(args, conf)`.
    pub fn parse<I, S>(
        args: I,
        conf: &CelebornConf,
    ) -> std::result::Result<WorkerArgumentsOutcome, WorkerArgumentsError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let raw_args: Vec<String> = args.into_iter().map(|s| s.as_ref().to_string()).collect();

        let mut cli_host: Option<String> = None;
        let mut cli_port: Option<i32> = None;
        let mut cli_internal_port: Option<i32> = None;
        let mut cli_master: Option<String> = None;
        let mut cli_properties_file: Option<PathBuf> = None;

        let mut idx = 0usize;
        while idx < raw_args.len() {
            let arg = raw_args[idx].as_str();
            if arg == "--help" {
                return Ok(WorkerArgumentsOutcome::Help(WORKER_USAGE));
            } else if arg == "--version" || arg == "-V" {
                return Ok(WorkerArgumentsOutcome::Version(WORKER_VERSION));
            } else if arg == "--host" || arg == "-h" {
                let value = raw_args.get(idx + 1).ok_or_else(|| {
                    WorkerArgumentsError::InvalidArgument(format!("Missing value for {arg}"))
                })?;
                Utils::check_host(value).map_err(|source| WorkerArgumentsError::InvalidHost {
                    host: value.clone(),
                    source: Box::new(source),
                })?;
                cli_host = Some(value.clone());
                idx += 2;
            } else if let Some(value) = arg.strip_prefix("--host=") {
                Utils::check_host(value).map_err(|source| WorkerArgumentsError::InvalidHost {
                    host: value.to_string(),
                    source: Box::new(source),
                })?;
                cli_host = Some(value.to_string());
                idx += 1;
            } else if arg == "--port" || arg == "-p" {
                let value = raw_args.get(idx + 1).ok_or_else(|| {
                    WorkerArgumentsError::InvalidArgument(format!("Missing value for {arg}"))
                })?;
                let parsed = IntParam::parse_port(value).ok_or_else(|| {
                    WorkerArgumentsError::InvalidArgument(format!(
                        "Invalid port value '{value}' for {arg}"
                    ))
                })?;
                cli_port = Some(i32::from(parsed));
                idx += 2;
            } else if let Some(value) = arg.strip_prefix("--port=") {
                let parsed = IntParam::parse_port(value).ok_or_else(|| {
                    WorkerArgumentsError::InvalidArgument(format!(
                        "Invalid port value '{value}' for --port"
                    ))
                })?;
                cli_port = Some(i32::from(parsed));
                idx += 1;
            } else if arg == "--internal-port" {
                let value = raw_args.get(idx + 1).ok_or_else(|| {
                    WorkerArgumentsError::InvalidArgument(
                        "Missing value for --internal-port".to_string(),
                    )
                })?;
                let parsed = IntParam::parse_port(value).ok_or_else(|| {
                    WorkerArgumentsError::InvalidArgument(format!(
                        "Invalid internal port value '{value}' for --internal-port"
                    ))
                })?;
                cli_internal_port = Some(i32::from(parsed));
                idx += 2;
            } else if let Some(value) = arg.strip_prefix("--internal-port=") {
                let parsed = IntParam::parse_port(value).ok_or_else(|| {
                    WorkerArgumentsError::InvalidArgument(format!(
                        "Invalid internal port value '{value}' for --internal-port"
                    ))
                })?;
                cli_internal_port = Some(i32::from(parsed));
                idx += 1;
            } else if arg == "--properties-file" {
                let value = raw_args.get(idx + 1).ok_or_else(|| {
                    WorkerArgumentsError::InvalidArgument(
                        "Missing value for --properties-file".to_string(),
                    )
                })?;
                if value.is_empty() {
                    return Err(WorkerArgumentsError::InvalidArgument(
                        "Empty path for --properties-file".to_string(),
                    ));
                }
                cli_properties_file = Some(PathBuf::from(value));
                idx += 2;
            } else if let Some(value) = arg.strip_prefix("--properties-file=") {
                if value.is_empty() {
                    return Err(WorkerArgumentsError::InvalidArgument(
                        "Empty path for --properties-file".to_string(),
                    ));
                }
                cli_properties_file = Some(PathBuf::from(value));
                idx += 1;
            } else if arg.starts_with('-') {
                return Err(WorkerArgumentsError::InvalidArgument(format!(
                    "Unknown option: {arg}"
                )));
            } else {
                cli_master = Some(arg.to_string());
                idx += 1;
            }
        }

        // Load configuration file (properties file takes precedence over default conf).
        let loaded_properties =
            Utils::load_default_celeborn_properties(conf, cli_properties_file.as_deref())
                .map_err(Box::new)?;

        let host_explicit = cli_host.is_some();
        let port_explicit = cli_port.is_some();
        let internal_port_explicit = cli_internal_port.is_some();

        let host = cli_host.unwrap_or_else(|| Utils::local_host_name(conf));
        let port = match cli_port {
            Some(p) => p,
            None => conf.worker_rpc_port().map_err(Box::new)?,
        };
        let internal_port = match cli_internal_port {
            Some(p) => p,
            None => conf.worker_internal_port().map_err(Box::new)?,
        };

        Ok(WorkerArgumentsOutcome::Parsed(Self {
            host,
            host_explicit,
            port,
            port_explicit,
            internal_port,
            internal_port_explicit,
            master: cli_master,
            properties_file: loaded_properties.or(cli_properties_file),
        }))
    }

    /// Constructs [`WorkerArguments`] directly from `conf` with no CLI overrides.
    pub fn from_conf(conf: &CelebornConf) -> Result<Self> {
        Ok(Self {
            host: Utils::local_host_name(conf),
            host_explicit: false,
            port: conf.worker_rpc_port()?,
            port_explicit: false,
            internal_port: conf.worker_internal_port()?,
            internal_port_explicit: false,
            master: None,
            properties_file: None,
        })
    }

    /// Constructs [`WorkerArguments`] with an explicit host and ports (handy for tests/embedding).
    pub fn with_host_and_ports(
        host: impl Into<String>,
        port: i32,
        internal_port: i32,
    ) -> Result<Self> {
        let host = host.into();
        Utils::check_host(&host)?;
        Ok(Self {
            host,
            host_explicit: true,
            port,
            port_explicit: true,
            internal_port,
            internal_port_explicit: true,
            master: None,
            properties_file: None,
        })
    }

    /// Applies the optional `<master>` URL CLI argument to `conf` (`celeborn.master.endpoints`),
    /// matching `Worker.main`.
    pub fn apply_master_override(&self, conf: &CelebornConf) -> Result<()> {
        if let Some(ref master_url) = self.master {
            let addr = RpcAddress::from_celeborn_url(master_url)?;
            conf.set(entries::MASTER_ENDPOINTS.key(), addr.host_port())?;
        }
        Ok(())
    }

    /// Hostname or IP address to bind.
    #[inline]
    pub fn host(&self) -> &str {
        &self.host
    }

    /// Returns `true` if `-h`/`--host` was explicitly specified on the command line.
    #[inline]
    pub const fn is_host_explicit(&self) -> bool {
        self.host_explicit
    }

    /// RPC port (`0` for ephemeral).
    #[inline]
    pub const fn port(&self) -> i32 {
        self.port
    }

    /// Returns `true` if `-p`/`--port` was explicitly specified on the command line.
    #[inline]
    pub const fn is_port_explicit(&self) -> bool {
        self.port_explicit
    }

    /// Internal RPC port (`0` for ephemeral).
    #[inline]
    pub const fn internal_port(&self) -> i32 {
        self.internal_port
    }

    /// Returns `true` if `--internal-port` was explicitly specified on the command line.
    #[inline]
    pub const fn is_internal_port_explicit(&self) -> bool {
        self.internal_port_explicit
    }

    /// Optional positional `<master>` URL (`celeborn://host:port`).
    #[inline]
    pub fn master(&self) -> Option<&str> {
        self.master.as_deref()
    }

    /// Resolved path of the loaded properties file, if any.
    #[inline]
    pub fn properties_file(&self) -> Option<&Path> {
        self.properties_file.as_deref()
    }
}

// ============================================================================
// Bridges: MemoryManager <-> CongestionController / ChannelsLimiter
// ============================================================================

/// Bridges [`MemoryManager`] to [`CongestionController`]'s [`MemoryUsageProvider`] trait.
struct MemoryManagerUsageProvider {
    memory_manager: Weak<MemoryManager>,
}

impl MemoryUsageProvider for MemoryManagerUsageProvider {
    fn get_memory_usage(&self) -> i64 {
        self.memory_manager
            .upgrade()
            .map_or(0, |mm| mm.get_memory_usage())
    }

    fn trim_all_listeners(&self) {
        if let Some(mm) = self.memory_manager.upgrade() {
            mm.trim_all_listeners();
        }
    }
}

/// Bridges `crate::storage::memory::MemoryPressureListener` notifications into a
/// `crate::transport::channels_limiter::ChannelsLimiter`.
struct ChannelsLimiterPressureBridge {
    limiter: ChannelsLimiter,
}

impl StorageMemoryPressureListener for ChannelsLimiterPressureBridge {
    fn on_pause(&self, module_name: &str) {
        TransportMemoryPressureListener::on_pause(&self.limiter, module_name);
    }

    fn on_resume(&self, module_name: &str) {
        TransportMemoryPressureListener::on_resume(&self.limiter, module_name);
    }

    fn on_trim(&self) {
        TransportMemoryPressureListener::on_trim(&self.limiter);
    }
}

// ============================================================================
// WorkerHttpBackendImpl
// ============================================================================

/// Live [`WorkerHttpBackend`] wired to a running [`Worker`]'s shared [`WorkerState`].
///
/// Holds no strong reference back to [`Worker`], preventing `Arc` cycles between
/// `Worker -> HttpService -> WorkerHttpBackendImpl`.
pub struct WorkerHttpBackendImpl {
    conf: CelebornConf,
    state: Arc<WorkerState>,
}

impl fmt::Debug for WorkerHttpBackendImpl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkerHttpBackendImpl")
            .field("service_name", &SERVICE_WORKER)
            .field(
                "worker_info",
                &self.state.worker_info_snapshot().to_unique_id(),
            )
            .field("registered", &self.state.is_registered())
            .field("shutdown", &self.state.is_shutdown())
            .finish()
    }
}

impl WorkerHttpBackendImpl {
    /// Creates a new [`WorkerHttpBackendImpl`] backed by `state`.
    pub fn new(state: Arc<WorkerState>) -> Self {
        let conf = state.conf().clone();
        Self { conf, state }
    }

    /// Formats the operational `Worker.exit(exitType)` response string and triggers the
    /// corresponding [`WorkerStatusManager`] transition with HTTP response delivery protection.
    pub fn trigger_exit(&self, exit_type: &str) -> String {
        let status_manager = self.state.status_manager();
        match exit_type.trim().to_ascii_uppercase().as_str() {
            "DECOMMISSION" => {
                if let Ok(timeout_ms) = self.conf.worker_decommission_force_exit_timeout() {
                    if timeout_ms > 0 {
                        ShutdownHookManager::global()
                            .update_timeout(Duration::from_millis(timeout_ms as u64));
                    }
                }
                status_manager.do_transition_from_http(WorkerEventType::Decommission);
            }
            "GRACEFUL" => {
                status_manager.do_transition_from_http(WorkerEventType::Graceful);
            }
            "IMMEDIATELY" => {
                status_manager.do_transition_from_http(WorkerEventType::Immediately);
            }
            _ => {
                status_manager.do_transition_from_http(status_manager.exit_event_type());
            }
        }
        let info = self.state.worker_info_snapshot();
        format!(
            "============================ Exit Worker =============================\n\
             Exit worker by {exit_type} triggered: \n\
             {info}\n"
        )
    }
}

impl WorkerHttpBackend for WorkerHttpBackendImpl {
    fn service_name(&self) -> &str {
        SERVICE_WORKER
    }

    fn conf(&self) -> &CelebornConf {
        &self.conf
    }

    fn config_service(&self) -> Option<Arc<dyn ConfigService>> {
        self.state.config_service()
    }

    fn metrics_system(&self) -> Option<Arc<MetricsSystem>> {
        self.state.metrics_system()
    }

    fn worker_info(&self) -> WorkerInfo {
        self.state.worker_info_snapshot()
    }

    fn worker_status(&self) -> WorkerStatus {
        self.state.status_manager().current_worker_status()
    }

    fn worker_ref(&self) -> Option<String> {
        self.state.worker_ref()
    }

    fn is_registered(&self) -> bool {
        self.state.is_registered()
    }

    fn is_shutdown(&self) -> bool {
        self.state.is_shutdown()
    }

    fn is_decommissioning(&self) -> bool {
        self.state.is_decommissioning()
    }

    fn shuffle_keys(&self) -> Vec<String> {
        let mut keys: Vec<String> = self.state.storage_shuffle_key_set().into_iter().collect();
        keys.sort();
        keys
    }

    fn application_ids(&self) -> Vec<String> {
        let mut apps: Vec<String> = self
            .state
            .with_worker_info(|wi| wi.application_id_set().into_iter().collect());
        apps.sort();
        apps
    }

    fn partition_location_info(&self) -> Arc<WorkerPartitionLocationInfo> {
        Arc::clone(self.state.partition_location_info())
    }

    fn unavailable_peers(&self) -> Vec<UnavailablePeer> {
        self.state.unavailable_peers_snapshot()
    }

    fn exit(&self, exit_type: &str) -> String {
        self.trigger_exit(exit_type)
    }
}

// ============================================================================
// WorkerOptions
// ============================================================================

/// Callback invoked when re-registration after Master reports `registered=false` fails.
pub type FatalCallback = Arc<dyn Fn(&CelebornError) + Send + Sync>;

/// Optional construction & lifecycle tuning parameters for [`Worker`].
pub struct WorkerOptions {
    /// Whether to start the HTTP(S) server during [`Worker::start`] (default `true`).
    pub start_http_server: bool,
    /// Whether to start background tasks (memory monitor, storage tasks, heartbeat, fast-fail
    /// eviction, async cleaner) (default `true`).
    pub start_background_tasks: bool,
    /// Retry delay between `RegisterWorker` attempts (default `2s`).
    pub register_retry_interval: Duration,
    /// Optional override for `celeborn.worker.register.timeout`.
    pub register_timeout_override: Option<Duration>,
    /// Optional override for heartbeat interval (`celeborn.worker.heartbeat.timeout / 4`).
    pub heartbeat_interval_override: Option<Duration>,
    /// Optional override for unavailable-peer fast-fail check interval.
    pub fast_fail_check_interval_override: Option<Duration>,
    /// Optional [`StorageManagerOptions`] override (merged with worker's `MemoryManager` and
    /// `CongestionController` unless explicitly supplied).
    pub storage_manager_options: Option<StorageManagerOptions>,
    /// Optional pre-constructed [`ConfigService`] override.
    pub config_service_override: Option<Arc<dyn ConfigService>>,
    /// Optional callback invoked on fatal re-registration failure (defaults to triggering an
    /// immediate exit on `WorkerStatusManager`).
    pub on_reregister_fatal: Option<FatalCallback>,
}

impl Default for WorkerOptions {
    fn default() -> Self {
        Self {
            start_http_server: true,
            start_background_tasks: true,
            register_retry_interval: DEFAULT_REGISTER_RETRY_INTERVAL,
            register_timeout_override: None,
            heartbeat_interval_override: None,
            fast_fail_check_interval_override: None,
            storage_manager_options: None,
            config_service_override: None,
            on_reregister_fatal: None,
        }
    }
}

impl fmt::Debug for WorkerOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkerOptions")
            .field("start_http_server", &self.start_http_server)
            .field("start_background_tasks", &self.start_background_tasks)
            .field("register_retry_interval", &self.register_retry_interval)
            .field("register_timeout_override", &self.register_timeout_override)
            .field(
                "heartbeat_interval_override",
                &self.heartbeat_interval_override,
            )
            .field(
                "fast_fail_check_interval_override",
                &self.fast_fail_check_interval_override,
            )
            .field(
                "has_storage_options",
                &self.storage_manager_options.is_some(),
            )
            .field(
                "has_config_service",
                &self.config_service_override.is_some(),
            )
            .field("has_fatal_callback", &self.on_reregister_fatal.is_some())
            .finish()
    }
}

// ============================================================================
// Worker Runtime Tasks Container
// ============================================================================

struct BackgroundTasks {
    shutdown_tx: watch::Sender<bool>,
    heartbeat_task: Option<JoinHandle<()>>,
    fast_fail_task: Option<JoinHandle<()>>,
    cleaner_task: Option<JoinHandle<()>>,
    clean_tx: Option<mpsc::Sender<HashSet<String>>>,
}

// ============================================================================
// Worker (`Worker.scala`)
// ============================================================================

/// Complete Apache Celeborn 0.7.0 compatible Rust Worker assembling control-plane RPC,
/// internal RPC, data-plane push/fetch/replicate transport servers, multi-tier storage,
/// partition sorting, congestion control, metrics, HTTP(S) REST/legacy APIs, HA Master
/// registration/heartbeat, expired shuffle cleanup, and graceful drain/decommission.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.Worker`.
pub struct Worker {
    weak_self: Weak<Self>,
    conf: CelebornConf,
    worker_args: WorkerArguments,
    options: WorkerOptions,
    runtime_handle: Handle,

    // Shared state & registries
    state: Arc<WorkerState>,
    working_partitions: Arc<WorkingPartitionRegistry>,

    // Metrics
    metrics_system: Arc<MetricsSystem>,
    worker_source: Arc<WorkerSource>,
    resource_consumption_source: Arc<ResourceConsumptionSource>,
    #[allow(dead_code)]
    thread_pool_source: Arc<ThreadPoolSource>,
    #[allow(dead_code)]
    system_misc_source: Arc<SystemMiscSource>,

    // Dynamic configuration & rack resolution
    config_service: Option<Arc<dyn ConfigService>>,
    owns_config_service: bool,
    rack_resolver: CelebornRackResolver,

    // Security & RPC environments
    auth_enabled: bool,
    internal_port_enabled: bool,
    secret_registry: Arc<WorkerSecretRegistryImpl>,
    rpc_env: Arc<NettyRpcEnv>,
    internal_rpc_env_in_use: Arc<NettyRpcEnv>,
    master_client: Arc<MasterClient>,
    controller: Arc<Controller>,
    internal_rpc_endpoint_ref: Mutex<Option<Arc<dyn RpcEndpointRef>>>,

    // Storage, memory, sorting, congestion
    storage_manager: Arc<StorageManager>,
    memory_manager: Arc<MemoryManager>,
    partitions_sorter: Arc<PartitionFilesSorter>,
    congestion_controller: Option<Arc<CongestionController>>,

    // Data-plane handlers, contexts, servers & replication client factory
    push_data_handler: Arc<PushDataHandler>,
    push_transport_context: TransportContext,
    push_server: TransportServer,
    replicate_handler: Arc<PushDataHandler>,
    replicate_transport_context: TransportContext,
    replicate_server: TransportServer,
    replicate_client_factory: Arc<TransportClientFactory>,
    fetch_handler: Arc<FetchHandler>,
    fetch_transport_context: TransportContext,
    fetch_server: TransportServer,

    // HTTP(S) service
    http_service: Arc<HttpService>,

    // Resolved endpoints
    host: String,
    rpc_port: i32,
    internal_port: i32,
    push_port: i32,
    fetch_port: i32,
    replicate_port: i32,

    // Cached config values
    has_hdfs_storage: bool,
    top_app_resource_consumption_count: usize,
    top_app_resource_consumption_bytes_written_threshold: i64,
    heartbeat_interval: Duration,
    replica_fast_fail_duration_ms: i64,
    fast_fail_check_interval: Duration,
    clean_semaphore: Arc<Semaphore>,

    // Cleanup & lifecycle coordination
    cleanup_lock: Mutex<()>,
    clean_task_queue_size: Arc<AtomicUsize>,
    started: AtomicBool,
    exit_sequence_started: AtomicBool,
    fatal_error: Mutex<Option<String>>,
    background: Mutex<Option<BackgroundTasks>>,
}

impl fmt::Debug for Worker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Worker")
            .field("host", &self.host)
            .field("rpc_port", &self.rpc_port)
            .field("internal_port", &self.internal_port)
            .field("push_port", &self.push_port)
            .field("fetch_port", &self.fetch_port)
            .field("replicate_port", &self.replicate_port)
            .field("registered", &self.is_registered())
            .field("shutdown", &self.is_shutdown())
            .field("stopped", &self.is_stopped())
            .finish()
    }
}

impl Worker {
    /// Creates and binds a new [`Worker`] with default [`WorkerOptions`].
    ///
    /// Must be called inside an active Tokio runtime. Call [`Self::start`] to register with
    /// Master, launch the HTTP(S) server, start background loops, and expose `WorkerEndpoint`.
    pub async fn new(conf: CelebornConf, worker_args: WorkerArguments) -> Result<Arc<Self>> {
        Self::with_options(conf, worker_args, WorkerOptions::default()).await
    }

    /// Creates and binds a new [`Worker`] with explicit [`WorkerOptions`].
    pub(crate) async fn with_options(
        conf: CelebornConf,
        worker_args: WorkerArguments,
        mut options: WorkerOptions,
    ) -> Result<Arc<Self>> {
        let runtime_handle = Handle::current();

        // 1. Metrics system and standard worker metric sources.
        let metrics_system = Arc::new(MetricsSystem::create_metrics_system(
            SERVICE_WORKER,
            conf.clone(),
        ));
        let worker_source = Arc::new(WorkerSource::new(&conf));
        let resource_consumption_source =
            Arc::new(ResourceConsumptionSource::new(&conf, Role::WORKER));
        let thread_pool_source = ThreadPoolSource::global(&conf, Role::WORKER);
        let system_misc_source = Arc::new(SystemMiscSource::new(&conf, Role::WORKER));

        metrics_system.register_source(Arc::clone(&worker_source) as Arc<dyn Source>);
        metrics_system.register_source(Arc::clone(&thread_pool_source) as Arc<dyn Source>);
        metrics_system.register_source(Arc::clone(&resource_consumption_source) as Arc<dyn Source>);
        metrics_system.register_source(Arc::clone(&system_misc_source) as Arc<dyn Source>);

        if conf.log_celeborn_conf_enabled().unwrap_or(false) {
            LoggerRegistry::log_celeborn_conf(&conf);
        }

        // 2. Dynamic ConfigService (filesystem backend when configured).
        let owns_config_service = options.config_service_override.is_none();
        let config_service = match options.config_service_override.clone() {
            Some(cs) => Some(cs),
            None => DynamicConfigServiceFactory::create_config_service(&conf)?,
        };

        // 3. Security configuration & WorkerSecretRegistryImpl.
        let auth_enabled = conf.auth_enabled()?;
        let internal_port_enabled = conf.internal_port_enabled()?;
        let secret_registry = Arc::new(WorkerSecretRegistryImpl::from_conf(&conf)?);

        // 4. Graceful shutdown pre-flight validation (non-zero ports & recoverPath creation).
        let graceful_shutdown = conf.worker_graceful_shutdown()?;
        if graceful_shutdown {
            Self::validate_graceful_shutdown_config(&conf, &worker_args, internal_port_enabled)?;
        }

        // 5. Control-plane NettyRpcEnv (external + optional internal).
        let bind_wildcard = conf.bind_wildcard_address()?;
        let bind_address = if bind_wildcard {
            None
        } else {
            Some(worker_args.host().to_string())
        };
        let available_cpus = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4);

        let resolve_advertise_host = |env_name: &str| -> String {
            if worker_args.is_host_explicit() && !bind_wildcard {
                worker_args.host().to_string()
            } else {
                Utils::local_host_name_for_advertise_address(&conf, env_name)
            }
        };

        let (rpc_cores, rpc_security) = if auth_enabled {
            let server_sasl = ServerSaslContext::builder()
                .with_add_registration_bootstrap(false)
                .with_secret_registry(Arc::clone(&secret_registry) as Arc<dyn SecretRegistry>)
                .build();
            info!(
                port = worker_args.port(),
                "Secure port enabled {} for secured RPC.",
                worker_args.port()
            );
            (
                available_cpus.max(64),
                Some(RpcSecurityContext::from_server(server_sasl?)),
            )
        } else {
            (available_cpus.clamp(4, 64), None)
        };

        let rpc_config = RpcEnvConfig::new(
            conf.clone(),
            RpcNameConstants::WORKER_SYS,
            TransportModuleConstants::RPC_SERVICE_MODULE,
            bind_address.clone(),
            resolve_advertise_host(RpcNameConstants::WORKER_SYS),
            worker_args.port(),
            rpc_cores,
            Role::WORKER,
            rpc_security,
            None,
        )?;
        let rpc_env = NettyRpcEnv::create(rpc_config).await?;
        metrics_system.register_source(rpc_env.rpc_source() as Arc<dyn Source>);

        let internal_rpc_env_in_use = if !internal_port_enabled {
            Arc::clone(&rpc_env)
        } else {
            let internal_config = RpcEnvConfig::new(
                conf.clone(),
                RpcNameConstants::WORKER_INTERNAL_SYS,
                TransportModuleConstants::RPC_SERVICE_MODULE,
                bind_address.clone(),
                resolve_advertise_host(RpcNameConstants::WORKER_INTERNAL_SYS),
                worker_args.internal_port(),
                available_cpus.clamp(4, 64),
                Role::WORKER,
                None,
                None,
            )?;
            match NettyRpcEnv::create(internal_config).await {
                Ok(env) => env,
                Err(err) => {
                    rpc_env.shutdown();
                    return Err(err);
                }
            }
        };

        let rpc_addr = rpc_env
            .address()
            .ok_or_else(|| CelebornError::runtime("Worker RpcEnv bound without an RpcAddress"))?;
        let internal_addr = internal_rpc_env_in_use.address().ok_or_else(|| {
            CelebornError::runtime("Worker internal RpcEnv bound without an RpcAddress")
        })?;
        let host = rpc_addr.host.clone();
        let rpc_port = rpc_addr.port;
        let internal_port = internal_addr.port;
        Utils::check_host(&host)?;

        // 6. MemoryManager, CongestionController, StorageManager, PartitionFilesSorter.
        let memory_manager = MemoryManager::with_options(
            &conf,
            MemoryManagerOptions {
                start_background_tasks: options.start_background_tasks,
                ..Default::default()
            },
        )
        .map_err(|e| CelebornError::celeborn(format!("Failed to initialize MemoryManager: {e}")))?;
        memory_manager.register_metrics(worker_source.inner());

        let congestion_controller = if conf.worker_congestion_control_enabled()? {
            let memory_provider: Arc<dyn MemoryUsageProvider> =
                Arc::new(MemoryManagerUsageProvider {
                    memory_manager: Arc::downgrade(&memory_manager),
                });
            Some(CongestionController::from_conf(
                Arc::clone(&worker_source),
                &conf,
                config_service.clone(),
                memory_provider,
            )?)
        } else {
            None
        };

        let mut sm_options = options.storage_manager_options.take().unwrap_or_default();
        if sm_options.memory_manager.is_none() {
            sm_options.memory_manager = Some(Arc::clone(&memory_manager));
        }
        sm_options.register_with_memory_manager = true;
        if sm_options.congestion_controller.is_none() {
            sm_options.congestion_controller = congestion_controller.clone();
        }
        if sm_options.runtime_handle.is_none() {
            sm_options.runtime_handle = Some(runtime_handle.clone());
        }
        if !options.start_background_tasks {
            sm_options.start_background_tasks = false;
        }

        let storage_manager =
            StorageManager::with_options(conf.clone(), Arc::clone(&worker_source), sm_options)
                .map_err(|err| {
                    memory_manager.close();
                    if let Some(ref cc) = congestion_controller {
                        cc.close();
                    }
                    rpc_env.shutdown();
                    if internal_port_enabled {
                        internal_rpc_env_in_use.shutdown();
                    }
                    CelebornError::Io(err)
                })?;

        let partitions_sorter = PartitionFilesSorter::new(
            Arc::clone(&memory_manager),
            &conf,
            Some(Arc::clone(&worker_source).into()),
        )
        .map_err(|err| {
            storage_manager.close(CelebornExitKind::ExitImmediately);
            memory_manager.close();
            if let Some(ref cc) = congestion_controller {
                cc.close();
            }
            rpc_env.shutdown();
            if internal_port_enabled {
                internal_rpc_env_in_use.shutdown();
            }
            CelebornError::celeborn(format!("Failed to initialize PartitionFilesSorter: {err}"))
        })?;
        partitions_sorter.register_metrics(worker_source.inner());

        // Wire remote HDFS / S3 clients from StorageManager into PartitionFilesSorter when present.
        if let Some(hdfs_fs) = storage_manager.dfs_file_system(StorageType::Hdfs) {
            if let Some(hdfs_client) = hdfs_fs.hdfs_client() {
                partitions_sorter.set_hdfs_client((*hdfs_client).clone());
            }
        }
        if let Some(s3_fs) = storage_manager.dfs_file_system(StorageType::S3) {
            if let Some(s3_client) = s3_fs.s3_client() {
                partitions_sorter.set_s3_client((*s3_client).clone());
            }
        }

        // 7. Rack resolver & initial WorkerState.
        let rack_resolver = CelebornRackResolver::new(&conf);
        let network_location = rack_resolver.resolve(&host).network_location().to_string();

        storage_manager.update_disk_infos();
        storage_manager.start_device_monitor();
        let initial_disks: HashMap<String, _> = storage_manager
            .all_disks_snapshot()
            .into_iter()
            .map(|d| (d.mount_point.clone(), d))
            .collect();

        let mut initial_worker_info = WorkerInfo::with_details(
            host.clone(),
            rpc_port,
            0,
            0,
            0,
            internal_port,
            initial_disks,
            HashMap::new(),
        );
        initial_worker_info.network_location = network_location;

        let state = WorkerState::new(conf.clone(), initial_worker_info);
        state.set_storage_manager(Arc::clone(&storage_manager));
        state.set_memory_manager(Arc::clone(&memory_manager));
        state.set_partitions_sorter(Arc::clone(&partitions_sorter));
        if let Some(ref cc) = congestion_controller {
            state.set_congestion_controller(Arc::clone(cc));
        }
        state.set_secret_registry(Arc::clone(&secret_registry));
        state.set_worker_source(Arc::clone(&worker_source));
        state.set_resource_consumption_source(Arc::clone(&resource_consumption_source));
        state.set_metrics_system(Arc::clone(&metrics_system));
        if let Some(ref cs) = config_service {
            state.set_config_service(Arc::clone(cs));
        }

        // Shared WorkingPartitionRegistry bridging Controller and PushDataHandler.
        let working_partitions = Arc::new(WorkingPartitionRegistry::new());

        // 8. Data-plane handlers & TransportServers (Push, Replicate, Fetch).
        let close_idle_connections = conf.worker_close_idle_connections()?;
        let default_io_threads = storage_manager.total_flusher_thread().max(1);

        let build_server_bootstraps =
            |tconf: &TransportConf| -> Vec<Arc<dyn TransportServerBootstrap>> {
                if auth_enabled {
                    vec![Arc::new(SaslServerBootstrap::new(
                        tconf.clone(),
                        Arc::clone(&secret_registry) as Arc<dyn SecretRegistry>,
                    ))]
                } else {
                    Vec::new()
                }
            };

        // Push server
        let push_data_handler = Arc::new(
            PushDataHandler::new(Arc::clone(&state), Arc::clone(&working_partitions))
                .with_runtime_handle(runtime_handle.clone()),
        );
        let push_threads = conf
            .worker_push_io_threads()?
            .and_then(|v| usize::try_from(v).ok())
            .filter(|&v| v > 0)
            .unwrap_or(default_io_threads);
        let push_transport_conf = TransportConf::from_celeborn_conf(
            &conf,
            TransportModuleConstants::PUSH_MODULE,
            push_threads,
        )?;
        let push_limiter = ChannelsLimiter::push(&conf)?;
        memory_manager.register_memory_listener(Arc::new(ChannelsLimiterPressureBridge {
            limiter: push_limiter.clone(),
        }));
        let push_transport_context = TransportContext::builder(
            push_transport_conf.clone(),
            Arc::clone(&push_data_handler) as Arc<dyn BaseMessageHandler>,
        )
        .close_idle_connections(close_idle_connections)
        .channels_limiter(push_limiter)
        .enable_heartbeat(conf.worker_push_heartbeat_enabled()?)
        .build()?;
        let push_port_cfg = u16::try_from(conf.worker_push_port()?).map_err(|_| {
            CelebornError::invalid_config(format!(
                "Invalid celeborn.worker.push.port: {:?}",
                conf.worker_push_port()
            ))
        })?;
        let push_server = push_transport_context
            .create_server(
                bind_address.as_deref(),
                push_port_cfg,
                build_server_bootstraps(&push_transport_conf),
            )
            .await?;

        // Replicate server & client factory
        let replicate_handler = Arc::new(
            PushDataHandler::new(Arc::clone(&state), Arc::clone(&working_partitions))
                .with_runtime_handle(runtime_handle.clone()),
        );
        let replicate_threads = conf
            .worker_replicate_io_threads()?
            .and_then(|v| usize::try_from(v).ok())
            .filter(|&v| v > 0)
            .unwrap_or(default_io_threads);
        let replicate_transport_conf = TransportConf::from_celeborn_conf(
            &conf,
            TransportModuleConstants::REPLICATE_MODULE,
            replicate_threads,
        )?;
        let replicate_limiter = ChannelsLimiter::replicate(&conf)?;
        memory_manager.register_memory_listener(Arc::new(ChannelsLimiterPressureBridge {
            limiter: replicate_limiter.clone(),
        }));
        let replicate_transport_context = TransportContext::builder(
            replicate_transport_conf,
            Arc::clone(&replicate_handler) as Arc<dyn BaseMessageHandler>,
        )
        .close_idle_connections(close_idle_connections)
        .channels_limiter(replicate_limiter)
        .enable_heartbeat(false)
        .build()?;
        let replicate_port_cfg = u16::try_from(conf.worker_replicate_port()?).map_err(|_| {
            CelebornError::invalid_config(format!(
                "Invalid celeborn.worker.replicate.port: {:?}",
                conf.worker_replicate_port()
            ))
        })?;
        let replicate_server = replicate_transport_context
            .create_server(bind_address.as_deref(), replicate_port_cfg, Vec::new())
            .await?;
        let replicate_client_factory =
            Arc::new(replicate_transport_context.create_client_factory_default()?);
        state.set_replicate_client_factory(Arc::clone(&replicate_client_factory));

        // Fetch server & FetchHandler
        let fetch_threads = conf
            .worker_fetch_io_threads()?
            .and_then(|v| usize::try_from(v).ok())
            .filter(|&v| v > 0)
            .unwrap_or(default_io_threads);
        let fetch_transport_conf = TransportConf::from_celeborn_conf(
            &conf,
            TransportModuleConstants::FETCH_MODULE,
            fetch_threads,
        )?;
        let fetch_handler = Arc::new(FetchHandler::new(
            conf.clone(),
            fetch_transport_conf.clone(),
            Arc::clone(&worker_source),
            Arc::clone(&memory_manager),
        )?);
        fetch_handler.init(
            Arc::clone(&storage_manager),
            Some(Arc::clone(&partitions_sorter)),
            Arc::clone(state.registered_flag()),
        );
        let credit_mgr_weak = Arc::downgrade(fetch_handler.credit_stream_manager());
        memory_manager.set_active_map_partition_counter(Arc::new(move || {
            credit_mgr_weak
                .upgrade()
                .map_or(0, |mgr| mgr.get_active_map_partition_count())
        }));
        state.set_fetch_handler(Arc::clone(&fetch_handler));

        let fetch_transport_context = TransportContext::builder(
            fetch_transport_conf.clone(),
            Arc::clone(&fetch_handler) as Arc<dyn BaseMessageHandler>,
        )
        .close_idle_connections(close_idle_connections)
        .enable_heartbeat(conf.worker_fetch_heartbeat_enabled()?)
        .collect_fetch_chunk_detail_metrics(conf.metrics_collect_critical_enabled()?)
        .build()?;
        let fetch_port_cfg = u16::try_from(conf.worker_fetch_port()?).map_err(|_| {
            CelebornError::invalid_config(format!(
                "Invalid celeborn.worker.fetch.port: {:?}",
                conf.worker_fetch_port()
            ))
        })?;
        let fetch_server = fetch_transport_context
            .create_server(
                bind_address.as_deref(),
                fetch_port_cfg,
                build_server_bootstraps(&fetch_transport_conf),
            )
            .await?;

        let push_port = i32::from(push_server.port());
        let fetch_port = i32::from(fetch_server.port());
        let replicate_port = i32::from(replicate_server.port());
        if push_port <= 0 || fetch_port <= 0 || replicate_port <= 0 {
            return Err(CelebornError::runtime(format!(
                "Worker transport bind ports must be positive: push={push_port}, fetch={fetch_port}, replicate={replicate_port}"
            )));
        }

        // Populate bound data-plane ports into WorkerInfo.
        state.with_worker_info_mut(|wi| {
            wi.push_port = push_port;
            wi.fetch_port = fetch_port;
            wi.replicate_port = replicate_port;
        });

        // 9. MasterClient, SecretRegistry initialization, InternalRpcEndpoint, Controller.
        let master_client = Arc::new(MasterClient::new(
            Arc::clone(&internal_rpc_env_in_use) as Arc<dyn RpcEnv>,
            conf.clone(),
            true,
        )?);
        state.set_master_client(Arc::clone(&master_client));
        secret_registry.initialize_with_handle(Arc::clone(&master_client), runtime_handle.clone());

        let internal_rpc_endpoint_ref = if internal_port_enabled {
            let internal_ep = Arc::new(InternalRpcEndpoint::with_rpc_env(
                &(Arc::clone(&internal_rpc_env_in_use) as Arc<dyn RpcEnv>),
                conf.clone(),
                Arc::clone(&secret_registry) as Arc<dyn SecretRegistry>,
            ));
            let ep_ref = internal_rpc_env_in_use
                .setup_endpoint(RpcNameConstants::WORKER_INTERNAL_EP, internal_ep)?;
            Some(ep_ref)
        } else {
            None
        };

        let controller = Controller::with_working_partitions(
            Arc::clone(&state),
            Arc::clone(&working_partitions),
        );
        controller.attach_rpc_env(&(Arc::clone(&rpc_env) as Arc<dyn RpcEnv>));
        controller.set_runtime_handle(runtime_handle.clone());

        // 10. HTTP(S) service backed by cycle-free WorkerHttpBackendImpl.
        let http_backend: Arc<dyn WorkerHttpBackend> =
            Arc::new(WorkerHttpBackendImpl::new(Arc::clone(&state)));
        let http_service = Arc::new(HttpService::new(http_backend));

        // 11. Cached config settings.
        let has_hdfs_storage = conf.has_hdfs_storage()?;
        let top_app_resource_consumption_count = conf
            .metrics_worker_app_top_resource_consumption_count()?
            .max(0) as usize;
        let top_app_resource_consumption_bytes_written_threshold = conf
            .metrics_worker_app_top_resource_consumption_bytes_written_threshold()?
            .max(0);
        let heartbeat_interval_ms = (conf.worker_heartbeat_timeout()? / 4).max(1) as u64;
        let heartbeat_interval = options
            .heartbeat_interval_override
            .unwrap_or_else(|| Duration::from_millis(heartbeat_interval_ms));
        let replica_fast_fail_duration_ms = conf.worker_replicate_fast_fail_duration()?.max(1);
        let fast_fail_check_interval = options
            .fast_fail_check_interval_override
            .unwrap_or_else(|| Duration::from_millis(replica_fast_fail_duration_ms as u64));
        let clean_threads = conf.worker_clean_threads()?.max(1) as usize;
        let clean_task_queue_size = Arc::new(AtomicUsize::new(0));

        let worker = Arc::new_cyclic(|weak_self| Self {
            weak_self: Weak::clone(weak_self),
            conf,
            worker_args,
            options,
            runtime_handle,
            state,
            working_partitions,
            metrics_system,
            worker_source,
            resource_consumption_source,
            thread_pool_source,
            system_misc_source,
            config_service,
            owns_config_service,
            rack_resolver,
            auth_enabled,
            internal_port_enabled,
            secret_registry,
            rpc_env,
            internal_rpc_env_in_use,
            master_client,
            controller,
            internal_rpc_endpoint_ref: Mutex::new(internal_rpc_endpoint_ref),
            storage_manager,
            memory_manager,
            partitions_sorter,
            congestion_controller,
            push_data_handler,
            push_transport_context,
            push_server,
            replicate_handler,
            replicate_transport_context,
            replicate_server,
            replicate_client_factory,
            fetch_handler,
            fetch_transport_context,
            fetch_server,
            http_service,
            host,
            rpc_port,
            internal_port,
            push_port,
            fetch_port,
            replicate_port,
            has_hdfs_storage,
            top_app_resource_consumption_count,
            top_app_resource_consumption_bytes_written_threshold,
            heartbeat_interval,
            replica_fast_fail_duration_ms,
            fast_fail_check_interval,
            clean_semaphore: Arc::new(Semaphore::new(clean_threads)),
            cleanup_lock: Mutex::new(()),
            clean_task_queue_size,
            started: AtomicBool::new(false),
            exit_sequence_started: AtomicBool::new(false),
            fatal_error: Mutex::new(None),
            background: Mutex::new(None),
        });

        worker.register_worker_gauges();
        worker.install_status_hooks();

        Ok(worker)
    }

    fn validate_graceful_shutdown_config(
        conf: &CelebornConf,
        worker_args: &WorkerArguments,
        internal_port_enabled: bool,
    ) -> Result<()> {
        let mut check_ports: Vec<(&str, i32)> = vec![
            (entries::WORKER_RPC_PORT.key(), worker_args.port()),
            (entries::WORKER_FETCH_PORT.key(), conf.worker_fetch_port()?),
            (entries::WORKER_PUSH_PORT.key(), conf.worker_push_port()?),
            (
                entries::WORKER_REPLICATE_PORT.key(),
                conf.worker_replicate_port()?,
            ),
        ];
        if internal_port_enabled {
            check_ports.push((
                entries::WORKER_INTERNAL_PORT.key(),
                worker_args.internal_port(),
            ));
        }

        if check_ports.iter().any(|(_, port)| *port == 0) {
            let summary: Vec<String> = check_ports
                .iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect();
            return Err(CelebornError::invalid_config(format!(
                "If enable graceful shutdown, the worker should use non-zero port. {}",
                summary.join(", ")
            )));
        }

        let recover_path = conf.worker_graceful_shutdown_recover_path()?;
        let recover_dir = Path::new(&recover_path);
        if !recover_dir.exists() {
            info!(
                recover_path = %recover_path,
                "Recover root path {recover_path} does not exists, create it first."
            );
            std::fs::create_dir_all(recover_dir).map_err(|err| {
                error!(
                    recover_path = %recover_path,
                    error = %err,
                    "Check or create recover root path failed"
                );
                CelebornError::Io(err)
            })?;
        }
        Ok(())
    }

    fn register_worker_gauges(self: &Arc<Self>) {
        let ws = &self.worker_source;

        let st = Arc::downgrade(&self.state);
        ws.add_gauge(WorkerSource::REGISTERED_SHUFFLE_COUNT, move || {
            st.upgrade().map_or(0_i64, |s| {
                s.with_worker_info(|wi| wi.shuffle_key_set().len() as i64)
            })
        });

        let st = Arc::downgrade(&self.state);
        ws.add_gauge(WorkerSource::RUNNING_APPLICATION_COUNT, move || {
            st.upgrade().map_or(0_i64, |s| {
                s.with_worker_info(|wi| wi.application_id_set().len() as i64)
            })
        });

        let sm = Arc::downgrade(&self.storage_manager);
        ws.add_gauge(WorkerSource::EVICTED_FILE_COUNT, move || {
            sm.upgrade().map_or(0_i64, |s| s.evicted_file_count())
        });

        let sm = Arc::downgrade(&self.storage_manager);
        ws.add_gauge(WorkerSource::EVICTED_LOCAL_FILE_COUNT, move || {
            sm.upgrade().map_or(0_i64, |s| s.evicted_local_file_count())
        });

        let sm = Arc::downgrade(&self.storage_manager);
        ws.add_gauge(WorkerSource::EVICTED_DFS_FILE_COUNT, move || {
            sm.upgrade().map_or(0_i64, |s| s.evicted_dfs_file_count())
        });

        let sm = Arc::downgrade(&self.storage_manager);
        ws.add_gauge(WorkerSource::MEMORY_STORAGE_FILE_COUNT, move || {
            sm.upgrade()
                .map_or(0_i64, |s| s.memory_writers_count() as i64)
        });

        let sm = Arc::downgrade(&self.storage_manager);
        ws.add_gauge(WorkerSource::ACTIVE_SHUFFLE_SIZE, move || {
            sm.upgrade().map_or(0_i64, |s| s.get_active_shuffle_size())
        });

        let sm = Arc::downgrade(&self.storage_manager);
        ws.add_gauge(WorkerSource::ACTIVE_SHUFFLE_FILE_COUNT, move || {
            sm.upgrade()
                .map_or(0_i64, |s| s.get_active_shuffle_file_count())
        });

        let weak_worker = Weak::clone(&self.weak_self);
        ws.add_gauge(WorkerSource::IS_HIGH_WORKLOAD, move || {
            weak_worker
                .upgrade()
                .map_or(0_i64, |w| i64::from(w.high_workload()))
        });

        let st = Arc::downgrade(&self.state);
        ws.add_gauge(WorkerSource::ACTIVE_SLOTS_COUNT, move || {
            st.upgrade()
                .map_or(0_i64, |s| s.with_worker_info(|wi| wi.used_slots()))
        });

        let st = Arc::downgrade(&self.state);
        ws.add_gauge(WorkerSource::IS_DECOMMISSIONING_WORKER, move || {
            st.upgrade()
                .map_or(0_i64, |s| i64::from(s.is_decommissioning()))
        });

        let st = Arc::downgrade(&self.state);
        let sm = Arc::downgrade(&self.storage_manager);
        ws.add_gauge(WorkerSource::UNRELEASED_SHUFFLE_COUNT, move || {
            let is_decomm = st.upgrade().is_some_and(|s| s.is_decommissioning());
            if is_decomm {
                sm.upgrade()
                    .map_or(0_i64, |s| s.shuffle_key_set().len() as i64)
            } else {
                0_i64
            }
        });

        let st = Arc::downgrade(&self.state);
        ws.add_gauge(
            WorkerSource::UNRELEASED_PARTITION_LOCATION_COUNT,
            move || {
                st.upgrade()
                    .map_or(0_i64, |s| s.unreleased_partition_location_count() as i64)
            },
        );

        let queue_len = Arc::clone(&self.clean_task_queue_size);
        ws.add_gauge(WorkerSource::CLEAN_TASK_QUEUE_SIZE, move || {
            queue_len.load(Ordering::Relaxed) as i64
        });
    }

    fn install_status_hooks(self: &Arc<Self>) {
        let sm_weak = Arc::downgrade(&self.storage_manager);
        let worker_weak = Weak::clone(&self.weak_self);
        let handle = self.runtime_handle.clone();

        let hooks = CallbackWorkerStatusHooks::new()
            .with_shuffle_empty_check(move || {
                sm_weak
                    .upgrade()
                    .is_none_or(|sm| sm.shuffle_key_set().is_empty())
            })
            .with_send_decommission(move || {
                if let Some(worker) = worker_weak.upgrade() {
                    handle.spawn(async move {
                        worker.send_worker_decommission_to_master().await;
                    });
                }
            });

        self.state.status_manager().set_hooks(Arc::new(hooks));
    }

    // ========================================================================
    // Accessors
    // ========================================================================

    #[inline]
    pub fn conf(&self) -> &CelebornConf {
        &self.conf
    }

    #[inline]
    pub fn worker_args(&self) -> &WorkerArguments {
        &self.worker_args
    }

    #[inline]
    pub(crate) fn state(&self) -> &Arc<WorkerState> {
        &self.state
    }

    #[inline]
    pub(crate) fn working_partitions(&self) -> &Arc<WorkingPartitionRegistry> {
        &self.working_partitions
    }

    #[inline]
    pub(crate) fn status_manager(&self) -> &Arc<WorkerStatusManager> {
        self.state.status_manager()
    }

    #[inline]
    pub(crate) fn metrics_system(&self) -> &Arc<MetricsSystem> {
        &self.metrics_system
    }

    #[inline]
    pub(crate) fn worker_source(&self) -> &Arc<WorkerSource> {
        &self.worker_source
    }

    #[inline]
    pub(crate) fn resource_consumption_source(&self) -> &Arc<ResourceConsumptionSource> {
        &self.resource_consumption_source
    }

    #[inline]
    pub(crate) fn storage_manager(&self) -> &Arc<StorageManager> {
        &self.storage_manager
    }

    #[inline]
    pub(crate) fn memory_manager(&self) -> &Arc<MemoryManager> {
        &self.memory_manager
    }

    #[inline]
    pub(crate) fn partitions_sorter(&self) -> &Arc<PartitionFilesSorter> {
        &self.partitions_sorter
    }

    #[inline]
    pub(crate) fn congestion_controller(&self) -> Option<&Arc<CongestionController>> {
        self.congestion_controller.as_ref()
    }

    #[inline]
    pub(crate) fn controller(&self) -> &Arc<Controller> {
        &self.controller
    }

    #[inline]
    pub(crate) fn push_data_handler(&self) -> &Arc<PushDataHandler> {
        &self.push_data_handler
    }

    #[inline]
    pub(crate) fn replicate_handler(&self) -> &Arc<PushDataHandler> {
        &self.replicate_handler
    }

    #[inline]
    pub(crate) fn fetch_handler(&self) -> &Arc<FetchHandler> {
        &self.fetch_handler
    }

    #[inline]
    pub(crate) fn secret_registry(&self) -> &Arc<WorkerSecretRegistryImpl> {
        &self.secret_registry
    }

    #[inline]
    pub(crate) fn master_client(&self) -> &Arc<MasterClient> {
        &self.master_client
    }

    #[inline]
    pub(crate) fn rpc_env(&self) -> &Arc<NettyRpcEnv> {
        &self.rpc_env
    }

    #[inline]
    pub(crate) fn internal_rpc_env(&self) -> &Arc<NettyRpcEnv> {
        &self.internal_rpc_env_in_use
    }

    #[inline]
    pub(crate) fn http_service(&self) -> &Arc<HttpService> {
        &self.http_service
    }

    #[inline]
    pub(crate) fn config_service(&self) -> Option<&Arc<dyn ConfigService>> {
        self.config_service.as_ref()
    }

    #[inline]
    pub fn host(&self) -> &str {
        &self.host
    }

    #[inline]
    pub const fn rpc_port(&self) -> i32 {
        self.rpc_port
    }

    #[inline]
    pub const fn internal_port(&self) -> i32 {
        self.internal_port
    }

    #[inline]
    pub const fn push_port(&self) -> i32 {
        self.push_port
    }

    #[inline]
    pub const fn fetch_port(&self) -> i32 {
        self.fetch_port
    }

    #[inline]
    pub const fn replicate_port(&self) -> i32 {
        self.replicate_port
    }

    /// Returns `(push_port, fetch_port)`, matching `Worker.getPushFetchServerPort`.
    #[inline]
    pub const fn get_push_fetch_server_port(&self) -> (i32, i32) {
        (self.push_port, self.fetch_port)
    }

    #[inline]
    pub fn worker_info(&self) -> WorkerInfo {
        self.state.worker_info_snapshot()
    }

    #[inline]
    pub fn is_registered(&self) -> bool {
        self.state.is_registered()
    }

    #[inline]
    pub fn is_shutdown(&self) -> bool {
        self.state.is_shutdown()
    }

    #[inline]
    pub fn is_decommissioning(&self) -> bool {
        self.state.is_decommissioning()
    }

    #[inline]
    pub fn is_stopped(&self) -> bool {
        self.state.is_stopped()
    }

    #[inline]
    pub const fn auth_enabled(&self) -> bool {
        self.auth_enabled
    }

    #[inline]
    pub const fn internal_port_enabled(&self) -> bool {
        self.internal_port_enabled
    }

    /// Returns any fatal error recorded during background Master re-registration.
    pub fn fatal_error(&self) -> Option<String> {
        self.fatal_error.lock().clone()
    }

    // ========================================================================
    // Workload & Resource Consumption
    // ========================================================================

    /// Evaluates whether this worker is currently experiencing high workload.
    ///
    /// Mirrors `Worker.highWorkload`:
    /// - `CongestionController.isOverHighWatermark`
    /// - `MemoryManager.currentServingState` is `PushPaused` or `PushAndReplicatePaused`
    /// - `WorkerSource.ACTIVE_CONNECTION_COUNT >= celeborn.worker.activeConnection.max`
    pub fn high_workload(&self) -> bool {
        if let Some(ref cc) = self.congestion_controller {
            if cc.is_over_high_watermark() {
                return true;
            }
        }
        if matches!(
            self.memory_manager.current_serving_state(),
            ServingState::PushPaused | ServingState::PushAndReplicatePaused
        ) {
            return true;
        }
        if let Ok(Some(max_conn)) = self.conf.worker_active_connection_max() {
            if self
                .worker_source
                .get_counter_count(WorkerSource::ACTIVE_CONNECTION_COUNT)
                >= max_conn
            {
                return true;
            }
        }
        false
    }

    /// Snapshots per-user resource consumption from `StorageManager`, updates `WorkerInfo`,
    /// registers user-level metrics, and refreshes top-N application resource gauges.
    ///
    /// Mirrors `Worker.handleResourceConsumption`.
    pub(crate) fn handle_resource_consumption(
        &self,
    ) -> HashMap<UserIdentifier, ResourceConsumption> {
        let snapshot = self.storage_manager.user_resource_consumption_snapshot();
        self.state
            .update_user_resource_consumption(snapshot.clone());
        for user_identifier in snapshot.keys() {
            self.gauge_resource_consumption(user_identifier, None, None);
        }
        if self.top_app_resource_consumption_count > 0 {
            self.handle_top_app_resource_consumption(&snapshot);
        }
        snapshot
    }

    /// Refreshes per-application resource consumption gauges for the top-N applications by
    /// `diskBytesWritten + hdfsBytesWritten`.
    ///
    /// Mirrors `Worker.handleTopAppResourceConsumption`.
    pub(crate) fn handle_top_app_resource_consumption(
        &self,
        user_resource_consumptions: &HashMap<UserIdentifier, ResourceConsumption>,
    ) {
        let previous_apps: Vec<String> = self
            .state
            .top_application_user_identifiers()
            .iter()
            .map(|entry| entry.key().clone())
            .collect();
        self.remove_app_resource_consumption(&previous_apps);

        let mut app_entries: Vec<(String, UserIdentifier, ResourceConsumption)> = Vec::new();
        for (user_identifier, consumption) in user_resource_consumptions {
            for (app_id, app_consumption) in &consumption.sub_resource_consumptions {
                app_entries.push((
                    app_id.clone(),
                    user_identifier.clone(),
                    app_consumption.clone(),
                ));
            }
        }

        app_entries.sort_by(|a, b| {
            let b_total =
                b.2.disk_bytes_written
                    .saturating_add(b.2.hdfs_bytes_written);
            let a_total =
                a.2.disk_bytes_written
                    .saturating_add(a.2.hdfs_bytes_written);
            b_total.cmp(&a_total).then_with(|| a.0.cmp(&b.0))
        });

        for (app_id, user_identifier, app_consumption) in app_entries
            .into_iter()
            .take(self.top_app_resource_consumption_count)
        {
            let total_written = app_consumption
                .disk_bytes_written
                .saturating_add(app_consumption.hdfs_bytes_written);
            if total_written >= self.top_app_resource_consumption_bytes_written_threshold {
                self.state
                    .top_application_user_identifiers()
                    .insert(app_id.clone(), user_identifier.clone());
                self.gauge_resource_consumption(
                    &user_identifier,
                    Some(&app_id),
                    Some(app_consumption),
                );
            } else {
                break;
            }
        }
    }

    fn gauge_resource_consumption(
        &self,
        user_identifier: &UserIdentifier,
        application_id: Option<&str>,
        fixed_consumption: Option<ResourceConsumption>,
    ) {
        let mut labels: Labels = user_identifier.to_map().into_iter().collect();
        if let Some(app_id) = application_id {
            labels.insert(
                self.resource_consumption_source
                    .application_label()
                    .to_string(),
                app_id.to_string(),
            );
        }

        let compute = |state_weak: &Weak<WorkerState>,
                       user: &UserIdentifier,
                       fixed: &Option<ResourceConsumption>|
         -> ResourceConsumption {
            if let Some(ref rc) = fixed {
                rc.clone()
            } else {
                state_weak
                    .upgrade()
                    .and_then(|st| {
                        st.with_worker_info(|wi| wi.user_resource_consumption.get(user).cloned())
                    })
                    .unwrap_or_default()
            }
        };

        let st = Arc::downgrade(&self.state);
        let uid = user_identifier.clone();
        let fixed = fixed_consumption.clone();
        self.resource_consumption_source.add_gauge_with_labels(
            ResourceConsumptionSource::DISK_FILE_COUNT,
            labels.clone(),
            move || compute(&st, &uid, &fixed).disk_file_count,
        );

        let st = Arc::downgrade(&self.state);
        let uid = user_identifier.clone();
        let fixed = fixed_consumption.clone();
        self.resource_consumption_source.add_gauge_with_labels(
            ResourceConsumptionSource::DISK_BYTES_WRITTEN,
            labels.clone(),
            move || compute(&st, &uid, &fixed).disk_bytes_written,
        );

        if self.has_hdfs_storage {
            let st = Arc::downgrade(&self.state);
            let uid = user_identifier.clone();
            let fixed = fixed_consumption.clone();
            self.resource_consumption_source.add_gauge_with_labels(
                ResourceConsumptionSource::HDFS_FILE_COUNT,
                labels.clone(),
                move || compute(&st, &uid, &fixed).hdfs_file_count,
            );

            let st = Arc::downgrade(&self.state);
            let uid = user_identifier.clone();
            let fixed = fixed_consumption;
            self.resource_consumption_source.add_gauge_with_labels(
                ResourceConsumptionSource::HDFS_BYTES_WRITTEN,
                labels,
                move || compute(&st, &uid, &fixed).hdfs_bytes_written,
            );
        }
    }

    fn remove_app_resource_consumption<S: AsRef<str>>(&self, application_ids: &[S]) {
        for app_id in application_ids {
            if let Some((_, user_identifier)) = self
                .state
                .top_application_user_identifiers()
                .remove(app_id.as_ref())
            {
                let mut labels: Labels = user_identifier.to_map().into_iter().collect();
                labels.insert(
                    self.resource_consumption_source
                        .application_label()
                        .to_string(),
                    app_id.as_ref().to_string(),
                );
                self.resource_consumption_source
                    .remove_gauge_with_labels(ResourceConsumptionSource::DISK_FILE_COUNT, &labels);
                self.resource_consumption_source.remove_gauge_with_labels(
                    ResourceConsumptionSource::DISK_BYTES_WRITTEN,
                    &labels,
                );
                if self.has_hdfs_storage {
                    self.resource_consumption_source.remove_gauge_with_labels(
                        ResourceConsumptionSource::HDFS_FILE_COUNT,
                        &labels,
                    );
                    self.resource_consumption_source.remove_gauge_with_labels(
                        ResourceConsumptionSource::HDFS_BYTES_WRITTEN,
                        &labels,
                    );
                }
            }
        }
    }

    // ========================================================================
    // Master Registration, Heartbeat, and Expired Shuffle Cleanup
    // ========================================================================

    /// Registers this worker with the HA Master cluster, retrying until
    /// `celeborn.worker.register.timeout` expires.
    ///
    /// Mirrors `Worker.registerWithMaster`.
    pub(crate) async fn register_with_master(&self) -> Result<()> {
        let timeout = match self.options.register_timeout_override {
            Some(d) => d,
            None => Duration::from_millis(self.conf.register_worker_timeout()?.max(1) as u64),
        };
        let interval = self
            .options
            .register_retry_interval
            .max(Duration::from_millis(1));
        let mut remaining = timeout;
        let mut last_error: Option<CelebornError> = None;

        while !remaining.is_zero() && !self.is_stopped() {
            let disks = self.state.worker_info_snapshot().disk_infos;
            let user_resource_consumption = self.handle_resource_consumption();
            let req = RegisterWorker {
                host: self.host.clone(),
                rpc_port: self.rpc_port,
                push_port: self.push_port,
                fetch_port: self.fetch_port,
                replicate_port: self.replicate_port,
                internal_port: self.internal_port,
                network_location: self.state.network_location().to_string(),
                disks,
                user_resource_consumption,
                request_id: MasterClient::gen_request_id(),
            };

            match self
                .master_client
                .ask_proto::<PbRegisterWorker, PbRegisterWorkerResponse>(
                    MessageType::RegisterWorker,
                    &req.to_pb(),
                    MessageType::RegisterWorkerResponse,
                )
                .await
            {
                Ok(resp) if resp.success => {
                    self.state.set_registered(true);
                    info!(
                        host = %self.host,
                        rpc_port = self.rpc_port,
                        push_port = self.push_port,
                        fetch_port = self.fetch_port,
                        replicate_port = self.replicate_port,
                        internal_port = self.internal_port,
                        "Register worker successfully."
                    );
                    return Ok(());
                }
                Ok(resp) => {
                    warn!(
                        message = %resp.message,
                        retry_ms = interval.as_millis(),
                        "Register worker rejected by master, will retry"
                    );
                    last_error = Some(CelebornError::celeborn(format!(
                        "RegisterWorker rejected: {}",
                        resp.message
                    )));
                }
                Err(err) => {
                    warn!(
                        error = %err,
                        retry_ms = interval.as_millis(),
                        "Register worker to master failed, will retry after {}",
                        Utils::ms_duration_to_string(interval.as_millis() as i64)
                    );
                    self.worker_source
                        .inc_counter(WorkerSource::REGISTER_WITH_MASTER_FAIL_COUNT, 1);
                    last_error = Some(err);
                }
            }

            if self.is_stopped() || remaining <= interval {
                break;
            }
            tokio::time::sleep(interval).await;
            remaining = remaining.saturating_sub(interval);
        }

        let detail = last_error
            .map(|e| format!("Register worker failed: {e}"))
            .unwrap_or_else(|| "Register worker failed.".to_string());
        Err(CelebornError::celeborn(detail))
    }

    /// Sends one `HeartbeatFromWorker` RPC to Master and processes expired shuffle keys,
    /// worker lifecycle events, and re-registration if Master reports `registered = false`.
    ///
    /// Mirrors `Worker.heartbeatToMaster`.
    pub(crate) async fn heartbeat_to_master(&self) -> Result<HeartbeatFromWorkerResponse> {
        let active_shuffle_keys = self.state.active_shuffle_keys();

        self.storage_manager.update_disk_infos();
        let mut current_disk_map: HashMap<String, _> = self
            .storage_manager
            .all_disks_snapshot()
            .into_iter()
            .map(|d| (d.mount_point.clone(), d))
            .collect();
        let disk_infos: Vec<_> = self
            .state
            .with_worker_info_mut(|wi| {
                // StorageManager holds independent DiskInfo values whose `active_slots` are not
                // updated by Controller's slot allocations/releases on WorkerInfo. Preserve the
                // authoritative `active_slots` from WorkerInfo before merging refreshed capacity,
                // latency, and status fields.
                for (mount_point, new_disk) in &mut current_disk_map {
                    if let Some(cur_disk) = wi.disk_infos.get(mount_point) {
                        new_disk.active_slots = cur_disk.active_slots;
                    }
                }
                wi.update_then_get_disk_infos(current_disk_map, None)
            })
            .into_values()
            .collect();

        self.state
            .status_manager()
            .check_if_need_transition_status();

        let hb = HeartbeatFromWorker {
            host: self.host.clone(),
            rpc_port: self.rpc_port,
            push_port: self.push_port,
            fetch_port: self.fetch_port,
            replicate_port: self.replicate_port,
            disks: disk_infos,
            user_resource_consumption: self.handle_resource_consumption(),
            active_shuffle_keys,
            high_workload: self.high_workload(),
            worker_status: self.state.status_manager().current_worker_status(),
            request_id: MasterClient::gen_request_id(),
        };

        let pb_resp = self
            .master_client
            .ask_proto::<PbHeartbeatFromWorker, PbHeartbeatFromWorkerResponse>(
                MessageType::HeartbeatFromWorker,
                &hb.to_pb(),
                MessageType::HeartbeatFromWorkerResponse,
            )
            .await?;

        let response = HeartbeatFromWorkerResponse::from_pb(&pb_resp).map_err(|e| {
            CelebornError::celeborn_io(format!("Invalid HeartbeatFromWorkerResponse: {e}"))
        })?;

        for shuffle_key in &response.expired_shuffle_keys {
            self.state.release_all_slots_for_shuffle(shuffle_key);
        }
        if !response.expired_shuffle_keys.is_empty() {
            self.enqueue_cleanup(response.expired_shuffle_keys.clone());
        }

        self.state
            .status_manager()
            .do_transition(response.worker_event);

        if !response.registered {
            error!(
                "Worker not registered in master, clean expired shuffle data and register again."
            );
            if let Err(err) = self.register_with_master().await {
                error!(
                    error = %err,
                    "Re-register worker failed after worker lost."
                );
                *self.fatal_error.lock() = Some(err.to_string());
                if let Some(ref on_fatal) = self.options.on_reregister_fatal {
                    on_fatal(&err);
                } else {
                    self.state
                        .status_manager()
                        .do_transition(WorkerEventType::Immediately);
                }
                return Err(err);
            }
        }

        Ok(response)
    }

    /// Enqueues `expired_shuffle_keys` for asynchronous background cleanup (or executes inline
    /// via a spawned task if background loops are not running).
    pub(crate) fn enqueue_cleanup(&self, expired_shuffle_keys: HashSet<String>) {
        if expired_shuffle_keys.is_empty() {
            return;
        }
        let sender = self
            .background
            .lock()
            .as_ref()
            .and_then(|bg| bg.clean_tx.clone());
        if let Some(tx) = sender {
            self.clean_task_queue_size.fetch_add(1, Ordering::AcqRel);
            match tx.try_send(expired_shuffle_keys) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(keys)) => {
                    self.clean_task_queue_size.fetch_sub(1, Ordering::AcqRel);
                    warn!(
                        count = keys.len(),
                        "Expired shuffle cleanup queue is full; running bounded async cleanup directly"
                    );
                    if let Some(worker) = self.weak_self.upgrade() {
                        self.runtime_handle.spawn(async move {
                            worker.cleanup_and_wait(keys).await;
                        });
                    }
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    self.clean_task_queue_size.fetch_sub(1, Ordering::AcqRel);
                }
            }
        } else if let Some(worker) = self.weak_self.upgrade() {
            self.runtime_handle.spawn(async move {
                worker.cleanup_and_wait(expired_shuffle_keys).await;
            });
        }
    }

    /// Synchronously clears in-memory shuffle registries, sorter, fetch handler, and secret
    /// registry for `expired_shuffle_keys`, and dispatches bounded storage/disk/HDFS/S3/redb
    /// cleanup on a blocking worker thread.
    ///
    /// Mirrors `Worker.cleanup`.
    pub(crate) fn cleanup(&self, expired_shuffle_keys: HashSet<String>) {
        if expired_shuffle_keys.is_empty() {
            return;
        }
        let expired_application_ids = self.cleanup_in_memory_phase(&expired_shuffle_keys);
        let Some(worker) = self.weak_self.upgrade() else {
            return;
        };
        let sem = Arc::clone(&self.clean_semaphore);
        self.runtime_handle.spawn(async move {
            let Ok(_permit) = sem.acquire_owned().await else {
                return;
            };
            let _ = tokio::task::spawn_blocking(move || {
                worker.cleanup_storage_phase(&expired_shuffle_keys, &expired_application_ids);
            })
            .await;
        });
    }

    /// Executes both the in-memory and storage/redb/remote phases of expired-shuffle cleanup
    /// and awaits completion.
    pub(crate) async fn cleanup_and_wait(&self, expired_shuffle_keys: HashSet<String>) {
        if expired_shuffle_keys.is_empty() {
            return;
        }
        let expired_application_ids = self.cleanup_in_memory_phase(&expired_shuffle_keys);
        let Ok(_permit) = Arc::clone(&self.clean_semaphore).acquire_owned().await else {
            return;
        };
        let Some(worker) = self.weak_self.upgrade() else {
            return;
        };
        let _ = tokio::task::spawn_blocking(move || {
            worker.cleanup_storage_phase(&expired_shuffle_keys, &expired_application_ids);
        })
        .await;
    }

    fn cleanup_in_memory_phase(&self, expired_shuffle_keys: &HashSet<String>) -> HashSet<String> {
        let _guard = self.cleanup_lock.lock();
        let mut expired_application_ids = HashSet::new();

        for shuffle_key in expired_shuffle_keys {
            self.working_partitions.remove_shuffle(shuffle_key);
            self.state.cleanup_shuffle_state(shuffle_key);
            if let Ok((application_id, _)) = Utils::split_shuffle_key(shuffle_key) {
                let still_active = self
                    .state
                    .with_worker_info(|wi| wi.application_id_set().contains(application_id));
                if !still_active {
                    expired_application_ids.insert(application_id.to_string());
                    self.secret_registry.unregister(application_id);
                }
            }
            info!(shuffle_key = %shuffle_key, "Cleaned up expired shuffle {shuffle_key}");
        }

        self.partitions_sorter.cleanup(expired_shuffle_keys);
        self.fetch_handler
            .cleanup_expired_shuffle_key(expired_shuffle_keys);
        expired_application_ids
    }

    fn cleanup_storage_phase(
        &self,
        expired_shuffle_keys: &HashSet<String>,
        expired_application_ids: &HashSet<String>,
    ) {
        let app_ids: Vec<String> = expired_application_ids.iter().cloned().collect();
        self.remove_app_resource_consumption(&app_ids);
        self.worker_source.remove_app_active_connection(&app_ids);

        let sample_key = format!("cleanExpiredShuffleKeys-{}", MasterClient::gen_request_id());
        let clean_res = self.worker_source.sample(
            WorkerSource::CLEAN_EXPIRED_SHUFFLE_KEYS_TIME,
            &sample_key,
            || {
                self.storage_manager
                    .cleanup_expired_shuffle_key(expired_shuffle_keys, true)
            },
        );

        if let Err(err) = clean_res {
            error!(
                error = %err,
                "Failed to cleanup expired shuffle keys in StorageManager"
            );
        }
        if self.storage_manager.db_delete_exit_requested() {
            error!("StorageManager requested worker exit due to recovery DB delete failure policy");
            self.state
                .status_manager()
                .do_transition(WorkerEventType::Immediately);
        }
    }

    // ========================================================================
    // Start, Background Loops, and Exit / Shutdown Lifecycle
    // ========================================================================

    /// Initializes the HTTP(S) server and metrics system, registers with Master, launches
    /// periodic heartbeat/fast-fail/cleaner tasks, and exposes `WorkerEndpoint` (`Controller`).
    ///
    /// Mirrors the non-blocking startup portion of `Worker.initialize`.
    pub async fn start(self: &Arc<Self>) -> Result<()> {
        if self.started.swap(true, Ordering::SeqCst) {
            return Ok(());
        }

        // 1. Start HTTP(S) service (which starts MetricsSystem when enabled) or standalone MetricsSystem.
        if self.options.start_http_server {
            self.http_service.initialize().await.map_err(|err| {
                self.started.store(false, Ordering::SeqCst);
                CelebornError::celeborn(format!("Failed to initialize Worker HTTP service: {err}"))
            })?;
        } else if self.conf.metrics_system_enable().unwrap_or(true)
            && !self.metrics_system.running()
        {
            self.metrics_system.start().map_err(|err| {
                self.started.store(false, Ordering::SeqCst);
                CelebornError::celeborn(format!("Failed to start MetricsSystem: {err}"))
            })?;
        }

        info!(
            host = %self.host,
            push_port = self.push_port,
            fetch_port = self.fetch_port,
            replicate_port = self.replicate_port,
            disk_count = self.state.with_worker_info(|wi| wi.disk_infos.len()),
            "Starting Worker {}:{}:{}:{}",
            self.host,
            self.push_port,
            self.fetch_port,
            self.replicate_port
        );

        // 2. Register with Master before exposing WorkerEndpoint.
        if let Err(err) = self.register_with_master().await {
            self.started.store(false, Ordering::SeqCst);
            return Err(err);
        }

        // 3. Start background heartbeat, unavailable-peer fast-fail eviction, and async cleaner.
        if self.options.start_background_tasks {
            self.spawn_background_tasks();
        }

        // 4. Register Controller on Worker RpcEnv (`WorkerEndpoint`).
        let worker_ep_ref = self.rpc_env.setup_endpoint(
            RpcNameConstants::WORKER_EP,
            Arc::clone(&self.controller) as Arc<dyn RpcEndpoint>,
        )?;
        self.state
            .set_worker_ref(Some(worker_ep_ref.endpoint_address().to_string()));

        info!("Worker started.");
        Ok(())
    }

    fn spawn_background_tasks(self: &Arc<Self>) {
        let mut guard = self.background.lock();
        if guard.is_some() {
            return;
        }

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (clean_tx, mut clean_rx) =
            mpsc::channel::<HashSet<String>>(DEFAULT_CLEAN_TASK_QUEUE_CAPACITY);

        // Periodic heartbeat loop (fixed delay matching scheduleWithFixedDelay).
        let hb_worker = Arc::downgrade(self);
        let hb_interval = self.heartbeat_interval;
        let mut hb_rx = shutdown_rx.clone();
        let heartbeat_task = self.runtime_handle.spawn(async move {
            loop {
                tokio::select! {
                    changed = hb_rx.changed() => {
                        if changed.is_err() || *hb_rx.borrow() {
                            break;
                        }
                    }
                    () = tokio::time::sleep(hb_interval) => {}
                }
                if *hb_rx.borrow() {
                    break;
                }
                let Some(worker) = hb_worker.upgrade() else {
                    break;
                };
                if worker.is_stopped() {
                    break;
                }
                if let Err(err) = worker.heartbeat_to_master().await {
                    warn!(error = %err, "Heartbeat to master failed");
                }
            }
        });

        // Periodic unavailable-peer fast-fail expiration loop.
        let ff_worker = Arc::downgrade(self);
        let ff_interval = self.fast_fail_check_interval;
        let ff_duration_ms = self.replica_fast_fail_duration_ms;
        let mut ff_rx = shutdown_rx.clone();
        let fast_fail_task = self.runtime_handle.spawn(async move {
            loop {
                if *ff_rx.borrow() {
                    break;
                }
                let Some(worker) = ff_worker.upgrade() else {
                    break;
                };
                if worker.is_stopped() {
                    break;
                }
                let evicted = worker
                    .state
                    .evict_expired_unavailable_peers(current_time_millis(), ff_duration_ms);
                if evicted > 0 {
                    debug!(evicted, "Evicted expired unavailable peers");
                }
                tokio::select! {
                    changed = ff_rx.changed() => {
                        if changed.is_err() || *ff_rx.borrow() {
                            break;
                        }
                    }
                    () = tokio::time::sleep(ff_interval) => {}
                }
            }
        });

        // Async expired-shuffle cleaner loop.
        let clean_worker = Arc::downgrade(self);
        let queue_len = Arc::clone(&self.clean_task_queue_size);
        let mut clean_shutdown_rx = shutdown_rx;
        let cleaner_task = self.runtime_handle.spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    changed = clean_shutdown_rx.changed() => {
                        if changed.is_err() || *clean_shutdown_rx.borrow() {
                            break;
                        }
                    }
                    maybe_keys = clean_rx.recv() => {
                        let Some(keys) = maybe_keys else {
                            break;
                        };
                        queue_len.fetch_sub(1, Ordering::AcqRel);
                        let Some(worker) = clean_worker.upgrade() else {
                            break;
                        };
                        worker.cleanup_and_wait(keys).await;
                    }
                }
            }
        });

        *guard = Some(BackgroundTasks {
            shutdown_tx,
            heartbeat_task: Some(heartbeat_task),
            fast_fail_task: Some(fast_fail_task),
            cleaner_task: Some(cleaner_task),
            clean_tx: Some(clean_tx),
        });
    }

    /// Waits until an exit event is triggered via [`WorkerStatusManager`] (from Master heartbeat
    /// `WorkerEventType`, HTTP `/exit` / `/api/v1/workers/exit`, or fatal re-register failure).
    ///
    /// When the exit was triggered via HTTP, honors the brief response-delivery deferral before
    /// returning so the caller receives its `200 OK` response before shutdown starts.
    pub async fn wait_for_exit_trigger(&self) -> WorkerEventType {
        let mut rx = self.state.status_manager().subscribe_exit();
        let ev = loop {
            if let Some(ev) = *rx.borrow() {
                break ev;
            }
            if rx.changed().await.is_err() {
                break self.state.status_manager().exit_event_type();
            }
        };
        if let Some(delay) = self.state.status_manager().remaining_exit_delay() {
            tokio::time::sleep(delay).await;
        }
        ev
    }

    /// Runs [`Self::start`] and then blocks until an exit event triggers or the RPC environment
    /// terminates, executing the appropriate drain/decommission/immediate shutdown sequence.
    ///
    /// Mirrors `Worker.initialize()`.
    pub async fn initialize(self: &Arc<Self>) -> Result<()> {
        self.start().await?;
        let exit_event = tokio::select! {
            ev = self.wait_for_exit_trigger() => Some(ev),
            () = self.rpc_env.await_termination() => None,
        };
        if let Some(ev) = exit_event {
            self.execute_exit_sequence(ev).await;
        } else {
            self.stop(CelebornExitKind::EXIT_IMMEDIATELY).await;
        }
        Ok(())
    }

    /// Executes the full exit sequence (`shutdown_gracefully`, `decommission_worker`, or
    /// `exit_immediately`) followed by [`Self::stop`] with the matching [`CelebornExitKind`].
    ///
    /// Idempotent across concurrent signal, HTTP, and Master-event triggers.
    pub async fn execute_exit_sequence(&self, exit_event: WorkerEventType) {
        if self.exit_sequence_started.swap(true, Ordering::SeqCst) {
            return;
        }
        if let Some(delay) = self.state.status_manager().remaining_exit_delay() {
            tokio::time::sleep(delay).await;
        }
        match exit_event {
            WorkerEventType::Graceful => {
                self.shutdown_gracefully().await;
                self.stop(CelebornExitKind::WORKER_GRACEFUL_SHUTDOWN).await;
            }
            WorkerEventType::Decommission => {
                self.decommission_worker().await;
                self.stop(CelebornExitKind::EXIT_IMMEDIATELY).await;
            }
            _ => {
                self.exit_immediately().await;
                self.stop(CelebornExitKind::EXIT_IMMEDIATELY).await;
            }
        }
    }

    /// Reports this worker unavailable to Master, sets `shutdown = true`, drains active
    /// `PartitionLocation` slots up to `celeborn.worker.graceful.shutdown.checkSlotsFinished.timeout`,
    /// and transitions to [`State::Exit`].
    ///
    /// Mirrors `Worker.shutdownGracefully`.
    pub async fn shutdown_gracefully(&self) {
        info!("Worker start to shutdown gracefully");
        self.state
            .status_manager()
            .transition_state(State::InGraceFul);

        let report = ReportWorkerUnavailable::new(vec![self.state.worker_info_snapshot()]);
        if let Err(err) = self
            .master_client
            .ask_one_way_sync(ControlMessage::ReportWorkerUnavailable(Box::new(report)))
            .await
        {
            error!(
                error = %err,
                "Fail report to master, need wait PartitionLocation auto release"
            );
        }

        self.state.set_shutdown(true);

        let interval_ms = self
            .conf
            .worker_graceful_shutdown_check_slots_finished_interval()
            .unwrap_or(1_000)
            .max(1);
        let timeout_ms = self
            .conf
            .worker_graceful_shutdown_check_slots_finished_timeout_ms()
            .unwrap_or(480_000)
            .max(0);

        let mut wait_times: i64 = 0;
        let interval = Duration::from_millis(interval_ms as u64);

        while !self.state.partition_location_info().is_empty()
            && wait_times
                .saturating_mul(interval_ms)
                .saturating_add(interval_ms)
                < timeout_ms
        {
            tokio::time::sleep(interval).await;
            wait_times += 1;
            warn!(
                elapsed_ms = wait_times.saturating_mul(interval_ms),
                unreleased = self.state.unreleased_partition_location_count(),
                "Wait partitionLocation empty"
            );
        }

        let total_wait_ms = wait_times.saturating_mul(interval_ms);
        if self.state.partition_location_info().is_empty() {
            info!("Waiting for all PartitionLocation released cost {total_wait_ms}ms.");
        } else {
            warn!(
                unreleased = self.state.unreleased_partition_location_count(),
                "Waiting for all PartitionLocation release cost {total_wait_ms}ms with unreleased locations."
            );
        }

        self.state.status_manager().transition_state(State::Exit);
    }

    /// Sends `ReportWorkerDecommission` to Master.
    ///
    /// Mirrors `Worker.sendWorkerDecommissionToMaster`.
    pub(crate) async fn send_worker_decommission_to_master(&self) {
        let report = ReportWorkerDecommission::new(vec![self.state.worker_info_snapshot()]);
        if let Err(err) = self
            .master_client
            .ask_one_way_sync(ControlMessage::ReportWorkerDecommission(Box::new(report)))
            .await
        {
            error!(
                error = %err,
                shuffles = ?self.storage_manager.shuffle_key_set(),
                "Fail report to master, need wait registered shuffle expired"
            );
        }
    }

    /// Transitions to [`State::InDecommission`], reports decommission to Master, sets
    /// `shutdown = true`, waits for `storageManager.shuffleKeySet()` to drain up to
    /// `celeborn.worker.decommission.forceExitTimeout`, and transitions to [`State::Exit`].
    ///
    /// Mirrors `Worker.decommissionWorker`.
    pub async fn decommission_worker(&self) {
        info!("Worker start to decommission");
        self.state
            .status_manager()
            .transition_state(State::InDecommission);
        self.send_worker_decommission_to_master().await;
        self.state.set_shutdown(true);

        let interval_ms = self
            .conf
            .worker_decommission_check_interval()
            .unwrap_or(60_000)
            .max(1);
        let timeout_ms = self
            .conf
            .worker_decommission_force_exit_timeout()
            .unwrap_or(21_600_000)
            .max(0);

        let mut wait_times: i64 = 0;
        let interval = Duration::from_millis(interval_ms as u64);

        while !self.storage_manager.shuffle_key_set().is_empty()
            && wait_times
                .saturating_mul(interval_ms)
                .saturating_add(interval_ms)
                < timeout_ms
        {
            tokio::time::sleep(interval).await;
            wait_times += 1;
        }

        let total_wait_ms = wait_times.saturating_mul(interval_ms);
        let unreleased = self.storage_manager.shuffle_key_set();
        if unreleased.is_empty() {
            info!("Waiting for all shuffle expired cost {total_wait_ms}ms.");
        } else {
            warn!(
                unreleased = ?unreleased,
                "Waiting for all shuffle expired cost {total_wait_ms}ms with unreleased shuffles."
            );
        }

        self.state.status_manager().transition_state(State::Exit);
    }

    /// Transitions to [`State::InExit`], sends `WorkerLost` to Master, sets `shutdown = true`,
    /// and transitions to [`State::Exit`].
    ///
    /// Mirrors `Worker.exitImmediately`.
    pub async fn exit_immediately(&self) {
        info!("Worker start to exit immediately");
        self.state.status_manager().transition_state(State::InExit);

        let lost = WorkerLost {
            host: self.host.clone(),
            rpc_port: self.rpc_port,
            push_port: self.push_port,
            fetch_port: self.fetch_port,
            replicate_port: self.replicate_port,
            request_id: MasterClient::gen_request_id(),
        };
        if let Err(err) = self
            .master_client
            .ask_proto::<PbWorkerLost, PbWorkerLostResponse>(
                MessageType::WorkerLost,
                &lost.to_pb(),
                MessageType::WorkerLostResponse,
            )
            .await
        {
            error!(
                error = %err,
                "Fail report WorkerLost to master, need wait PartitionLocation auto release"
            );
        }

        self.state.set_shutdown(true);
        self.state.status_manager().transition_state(State::Exit);
    }

    /// Stops all Worker background loops, storage, sorter, memory manager, congestion controller,
    /// transport servers, HTTP(S) server, metrics system, and RPC environments.
    ///
    /// Idempotent across multiple calls. Mirrors `Worker.stop(exitKind)`.
    pub async fn stop(&self, exit_kind: i32) {
        if !self.state.try_mark_stopped() {
            return;
        }
        info!(exit_kind, "Stopping Worker.");

        // 1. Stop background loops (heartbeat, fast-fail expiry, expired-shuffle cleaner).
        let bg = self.background.lock().take();
        if let Some(mut bg) = bg {
            let _ = bg.shutdown_tx.send(true);
            bg.clean_tx.take();
            for handle in [
                bg.heartbeat_task.take(),
                bg.fast_fail_task.take(),
                bg.cleaner_task.take(),
            ]
            .into_iter()
            .flatten()
            {
                if exit_kind == CelebornExitKind::WORKER_GRACEFUL_SHUTDOWN {
                    let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
                } else {
                    handle.abort();
                }
            }
        }

        self.controller.stop_commit_timeout_checker();
        self.worker_source.app_active_connections().clear();

        // 2. Shut down MasterClient, data-plane transport servers/contexts, and FetchHandler
        //    (clearing ChunkStreamManager, stopping CreditStreamManager recycler/reader threads,
        //    and releasing pinned stream buffers) before tearing down storage and memory.
        self.master_client.close_and_wait().await;
        self.replicate_server.shutdown_async(exit_kind).await;
        self.fetch_server.shutdown_async(exit_kind).await;
        self.push_server.shutdown_async(exit_kind).await;
        self.replicate_client_factory.close();
        self.replicate_transport_context.close();
        self.fetch_transport_context.close();
        self.push_transport_context.close();
        self.fetch_handler.close();

        // 3. Close sorter, storage (persisting redb recovery metadata on graceful shutdown),
        //    memory manager, and congestion controller.
        let exit_kind_enum =
            CelebornExitKind::from_i32(exit_kind).unwrap_or(CelebornExitKind::ExitImmediately);
        self.partitions_sorter.close(exit_kind_enum);
        self.storage_manager.close_with_code(exit_kind);
        self.memory_manager.close();
        if let Some(ref cc) = self.congestion_controller {
            cc.close();
        }

        // 4. Stop HTTP(S) server, metrics system, rack resolver, and dynamic config service.
        //    When exit was triggered via HTTP (`/exit` or `/api/v1/workers/exit`), drain active
        //    HTTP connections cleanly even for EXIT_IMMEDIATELY so in-flight responses finish.
        let http_stop_kind = if exit_kind == CelebornExitKind::EXIT_IMMEDIATELY
            && self.state.status_manager().is_http_exit_triggered()
        {
            CelebornExitKind::WORKER_GRACEFUL_SHUTDOWN
        } else {
            exit_kind
        };
        self.http_service.stop(http_stop_kind).await;
        if self.metrics_system.running() {
            self.metrics_system.stop();
        }
        self.rack_resolver.stop();
        if self.owns_config_service {
            if let Some(ref cs) = self.config_service {
                cs.shutdown();
            }
        }

        // 5. Stop internal & main RPC environments.
        if self.internal_port_enabled {
            if let Some(ep_ref) = self.internal_rpc_endpoint_ref.lock().take() {
                self.internal_rpc_env_in_use.stop(ep_ref.as_ref());
            }
            self.internal_rpc_env_in_use.shutdown();
        }
        self.rpc_env.shutdown();

        info!("Worker is stopped.");
    }
}

// ============================================================================
// Unit & Full Worker Lifecycle Integration Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::net::SocketAddr;
    use std::sync::atomic::AtomicUsize;

    use crate::proto::control_messages::{
        register_worker_response, worker_lost_response, CommitFiles, CommitFilesResponse,
        OneWayMessageResponse, ReserveSlots, ReserveSlotsResponse,
    };
    use crate::proto::domain::{
        PartitionLocation, PartitionMode, PartitionSplitMode, PartitionType, StatusCode,
        StorageInfo,
    };
    use crate::proto::pb::{PbApplicationMeta, PbOpenStream, PbStreamHandler};
    use crate::proto::TransportMessage;
    use crate::rpc::java_serde::{JavaThrowable, RpcWireMessage};
    use crate::rpc::rpc_core::{RpcCallContext, RpcEndpoint};
    use crate::transport::buffers::ManagedBuffer;
    use crate::transport::client::{SaslClientBootstrap, TransportClientBootstrap};
    use crate::transport::protocol::PushData;
    use crate::transport::sasl::SaslCredentials;
    use crate::transport::server::NoOpMessageHandler;
    use bytes::{BufMut, Bytes, BytesMut};
    use tempfile::TempDir;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    use super::*;

    // ------------------------------------------------------------------------
    // Mock Master Endpoint for Live Worker Integration Tests
    // ------------------------------------------------------------------------

    struct MockMasterState {
        register_calls: AtomicUsize,
        fail_first_n_registers: AtomicUsize,
        heartbeat_calls: AtomicUsize,
        unavailable_reports: Mutex<Vec<ReportWorkerUnavailable>>,
        decommission_reports: Mutex<Vec<ReportWorkerDecommission>>,
        worker_lost_reports: Mutex<Vec<WorkerLost>>,
        last_register: Mutex<Option<RegisterWorker>>,
        last_heartbeat: Mutex<Option<HeartbeatFromWorker>>,
        next_expired_shuffles: Mutex<HashSet<String>>,
        next_worker_event: Mutex<WorkerEventType>,
        next_registered_flag: AtomicBool,
        redirect_to_leader: Mutex<Option<String>>,
    }

    impl MockMasterState {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                register_calls: AtomicUsize::new(0),
                fail_first_n_registers: AtomicUsize::new(0),
                heartbeat_calls: AtomicUsize::new(0),
                unavailable_reports: Mutex::new(Vec::new()),
                decommission_reports: Mutex::new(Vec::new()),
                worker_lost_reports: Mutex::new(Vec::new()),
                last_register: Mutex::new(None),
                last_heartbeat: Mutex::new(None),
                next_expired_shuffles: Mutex::new(HashSet::new()),
                next_worker_event: Mutex::new(WorkerEventType::None),
                next_registered_flag: AtomicBool::new(true),
                redirect_to_leader: Mutex::new(None),
            })
        }
    }

    struct MockMasterEndpoint {
        name: String,
        state: Arc<MockMasterState>,
    }

    impl RpcEndpoint for MockMasterEndpoint {
        fn endpoint_name(&self) -> Option<&str> {
            Some(&self.name)
        }

        fn receive_and_reply(
            &self,
            message: RpcWireMessage,
            context: Arc<dyn RpcCallContext>,
        ) -> Result<()> {
            if let Some(leader_addr) = self.state.redirect_to_leader.lock().clone() {
                context.reply(RpcWireMessage::Throwable(JavaThrowable::master_not_leader(
                    "standby",
                    leader_addr,
                    None,
                )));
                return Ok(());
            }

            let RpcWireMessage::TransportMessage(tm) = message else {
                context.send_failure(CelebornError::celeborn("Expected TransportMessage"));
                return Ok(());
            };

            match tm.message_type() {
                Some(MessageType::RegisterWorker) => {
                    let req = RegisterWorker::from_transport_message(&tm)
                        .map_err(|e| CelebornError::celeborn(e.to_string()))?;
                    let attempt = self.state.register_calls.fetch_add(1, Ordering::SeqCst);
                    let fail_n = self.state.fail_first_n_registers.load(Ordering::SeqCst);
                    if attempt < fail_n {
                        context.reply_transport(TransportMessage::from_proto(
                            MessageType::RegisterWorkerResponse,
                            &register_worker_response(false, "temporary master rejection"),
                        ));
                        return Ok(());
                    }
                    *self.state.last_register.lock() = Some(req);
                    context.reply_transport(TransportMessage::from_proto(
                        MessageType::RegisterWorkerResponse,
                        &register_worker_response(true, ""),
                    ));
                }
                Some(MessageType::HeartbeatFromWorker) => {
                    let hb = HeartbeatFromWorker::from_transport_message(&tm)
                        .map_err(|e| CelebornError::celeborn(e.to_string()))?;
                    self.state.heartbeat_calls.fetch_add(1, Ordering::SeqCst);
                    *self.state.last_heartbeat.lock() = Some(hb);
                    let expired = std::mem::take(&mut *self.state.next_expired_shuffles.lock());
                    let event = {
                        let mut guard = self.state.next_worker_event.lock();
                        let ev = *guard;
                        *guard = WorkerEventType::None;
                        ev
                    };
                    let registered = self.state.next_registered_flag.swap(true, Ordering::SeqCst);
                    let resp = HeartbeatFromWorkerResponse::new(expired, registered, event);
                    context.reply_transport(resp.to_transport_message());
                }
                Some(MessageType::ReportWorkerFailure) => {
                    let req = ReportWorkerUnavailable::from_transport_message(&tm)
                        .map_err(|e| CelebornError::celeborn(e.to_string()))?;
                    self.state.unavailable_reports.lock().push(req);
                    context.reply_transport(OneWayMessageResponse.to_transport_message());
                }
                Some(MessageType::ReportWorkerDecommission) => {
                    let req = ReportWorkerDecommission::from_transport_message(&tm)
                        .map_err(|e| CelebornError::celeborn(e.to_string()))?;
                    self.state.decommission_reports.lock().push(req);
                    context.reply_transport(OneWayMessageResponse.to_transport_message());
                }
                Some(MessageType::WorkerLost) => {
                    let req = WorkerLost::from_transport_message(&tm)
                        .map_err(|e| CelebornError::celeborn(e.to_string()))?;
                    self.state.worker_lost_reports.lock().push(req);
                    context.reply_transport(TransportMessage::from_proto(
                        MessageType::WorkerLostResponse,
                        &worker_lost_response(true),
                    ));
                }
                other => {
                    context.send_failure(CelebornError::celeborn(format!(
                        "MockMasterEndpoint unexpected message: {other:?}"
                    )));
                }
            }
            Ok(())
        }
    }

    fn is_permission_denied(err: &CelebornError) -> bool {
        match err {
            CelebornError::Io(io_err) => io_err.kind() == std::io::ErrorKind::PermissionDenied,
            other => other.to_string().contains("Operation not permitted"),
        }
    }

    fn next_synthetic_port() -> u16 {
        static NEXT_PORT: std::sync::atomic::AtomicU16 = std::sync::atomic::AtomicU16::new(49_000);
        NEXT_PORT.fetch_add(1, Ordering::Relaxed)
    }

    async fn try_start_mock_master(
        endpoint_name: &str,
    ) -> Option<(Arc<NettyRpcEnv>, String, Arc<MockMasterState>)> {
        let conf = CelebornConf::new();
        let config = RpcEnvConfig::new(
            conf,
            RpcNameConstants::MASTER_SYS,
            TransportModuleConstants::RPC_SERVICE_MODULE,
            Some("127.0.0.1".to_string()),
            "127.0.0.1",
            0,
            4,
            Role::MASTER,
            None,
            None,
        )
        .expect("master RpcEnvConfig");
        let env = match NettyRpcEnv::create(config).await {
            Ok(env) => env,
            Err(ref err) if is_permission_denied(err) => return None,
            Err(err) => panic!("create master env: {err:?}"),
        };
        let addr = env.address().expect("master address").host_port();
        let state = MockMasterState::new();
        let ep = Arc::new(MockMasterEndpoint {
            name: endpoint_name.to_string(),
            state: Arc::clone(&state),
        });
        env.setup_endpoint(endpoint_name, ep)
            .expect("register mock master endpoint");
        Some((env, addr, state))
    }

    async fn try_create_worker(
        conf: CelebornConf,
        args: WorkerArguments,
        options: WorkerOptions,
    ) -> Option<Arc<Worker>> {
        match Worker::with_options(conf, args, options).await {
            Ok(worker) => Some(worker),
            Err(ref err) if is_permission_denied(err) => None,
            Err(err) => panic!("build worker: {err:?}"),
        }
    }

    fn allocate_test_http_port() -> u16 {
        // Draw from a non-ephemeral range (outside Linux 32768..60999 and macOS 49152..65535)
        // using a process-unique atomic counter so parallel `:0` binds cannot steal the port
        // between probing and `Worker::start()`.
        static NEXT_HTTP_PORT: std::sync::atomic::AtomicU16 = std::sync::atomic::AtomicU16::new(0);
        let base = 18_000u16 + (std::process::id() % 1_000) as u16;
        for _ in 0..128 {
            let offset = NEXT_HTTP_PORT.fetch_add(1, Ordering::Relaxed) % 9_000;
            let candidate = base.wrapping_add(offset);
            match std::net::TcpListener::bind(("127.0.0.1", candidate)) {
                Ok(_listener) => return candidate,
                Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => {
                    return next_synthetic_port();
                }
                Err(_) => continue,
            }
        }
        next_synthetic_port()
    }

    fn base_worker_conf(tmp: &TempDir, master_endpoints: &str) -> CelebornConf {
        let conf = CelebornConf::new();
        conf.set(entries::MASTER_ENDPOINTS.key(), master_endpoints)
            .unwrap();
        conf.set(
            entries::WORKER_STORAGE_DIRS.key(),
            tmp.path().to_string_lossy().as_ref(),
        )
        .unwrap();
        conf.set(entries::WORKER_DISK_MONITOR_ENABLED.key(), "false")
            .unwrap();
        conf.set(entries::ACTIVE_STORAGE_TYPES.key(), "HDD")
            .unwrap();
        conf.set(entries::WORKER_RPC_PORT.key(), "0").unwrap();
        conf.set(entries::WORKER_PUSH_PORT.key(), "0").unwrap();
        conf.set(entries::WORKER_FETCH_PORT.key(), "0").unwrap();
        conf.set(entries::WORKER_REPLICATE_PORT.key(), "0").unwrap();
        conf.set(entries::WORKER_HTTP_HOST.key(), "127.0.0.1")
            .unwrap();
        conf.set(
            entries::WORKER_HTTP_PORT.key(),
            allocate_test_http_port().to_string(),
        )
        .unwrap();
        conf
    }

    fn make_reduce_batch(map_id: i32, attempt_id: i32, batch_id: i32, payload: &[u8]) -> Bytes {
        let mut buf = BytesMut::with_capacity(16 + payload.len());
        buf.put_slice(&map_id.to_ne_bytes());
        buf.put_slice(&attempt_id.to_ne_bytes());
        buf.put_slice(&batch_id.to_ne_bytes());
        buf.put_slice(&(payload.len() as i32).to_ne_bytes());
        buf.put_slice(payload);
        buf.freeze()
    }

    async fn http_request(
        addr: SocketAddr,
        method: &str,
        path: &str,
        body: Option<&str>,
    ) -> (u16, String) {
        let mut stream = TcpStream::connect(addr).await.expect("connect HTTP server");
        let req = match body {
            Some(b) => format!(
                "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/x-www-form-urlencoded\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b}",
                b.len()
            ),
            None => format!(
                "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n"
            ),
        };
        stream
            .write_all(req.as_bytes())
            .await
            .expect("write HTTP request");
        let mut resp = Vec::new();
        stream
            .read_to_end(&mut resp)
            .await
            .expect("read HTTP response");
        let text = String::from_utf8_lossy(&resp).into_owned();
        let (head, body_str) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
        let status_code = head
            .lines()
            .next()
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|code| code.parse::<u16>().ok())
            .unwrap_or(0);
        (status_code, body_str.to_string())
    }

    // ------------------------------------------------------------------------
    // Unit Tests: IntParam & WorkerArguments
    // ------------------------------------------------------------------------

    #[test]
    fn int_param_parses_valid_and_rejects_invalid() {
        assert_eq!(IntParam::unapply("0"), Some(0));
        assert_eq!(IntParam::unapply("9091"), Some(9091));
        assert_eq!(IntParam::unapply("-42"), Some(-42));
        assert_eq!(IntParam::unapply("2147483647"), Some(i32::MAX));
        assert_eq!(IntParam::unapply("2147483648"), None);
        assert_eq!(IntParam::unapply("abc"), None);
        assert_eq!(IntParam::unapply(""), None);
        assert_eq!(IntParam::parse_port("0"), Some(0));
        assert_eq!(IntParam::parse_port("65535"), Some(65535));
        assert_eq!(IntParam::parse_port("65536"), None);
        assert_eq!(IntParam::parse_port("-1"), None);
    }

    #[test]
    fn worker_arguments_parses_flags_properties_file_and_master_override() {
        let tmp = TempDir::new().unwrap();
        let props_path = tmp.path().join("worker.conf");
        {
            let mut f = std::fs::File::create(&props_path).unwrap();
            writeln!(f, "celeborn.worker.rpc.port 19091").unwrap();
            writeln!(f, "celeborn.worker.internal.port 19095").unwrap();
            writeln!(f, "celeborn.worker.push.port 19092").unwrap();
        }

        // Properties file supplies defaults when CLI flags omit ports.
        let conf1 = CelebornConf::new();
        let outcome = WorkerArguments::parse(
            [
                "-h",
                "127.0.0.1",
                "--properties-file",
                props_path.to_str().unwrap(),
                "celeborn://127.0.0.1:9097",
            ],
            &conf1,
        )
        .expect("parse args");
        let WorkerArgumentsOutcome::Parsed(args1) = outcome else {
            panic!("expected Parsed");
        };
        assert_eq!(args1.host(), "127.0.0.1");
        assert!(args1.is_host_explicit());
        assert_eq!(args1.port(), 19091);
        assert!(!args1.is_port_explicit());
        assert_eq!(args1.internal_port(), 19095);
        assert_eq!(args1.master(), Some("celeborn://127.0.0.1:9097"));
        assert_eq!(conf1.worker_push_port().unwrap(), 19092);

        args1.apply_master_override(&conf1).unwrap();
        assert_eq!(
            conf1.master_endpoints().unwrap(),
            vec!["127.0.0.1:9097".to_string()]
        );

        // Explicit CLI -p and --internal-port override properties file values.
        let conf2 = CelebornConf::new();
        let outcome2 = WorkerArguments::parse(
            [
                "--host=127.0.0.1",
                "-p",
                "29091",
                "--internal-port=29095",
                &format!("--properties-file={}", props_path.display()),
            ],
            &conf2,
        )
        .expect("parse override args");
        let WorkerArgumentsOutcome::Parsed(args2) = outcome2 else {
            panic!("expected Parsed");
        };
        assert_eq!(args2.port(), 29091);
        assert!(args2.is_port_explicit());
        assert_eq!(args2.internal_port(), 29095);
        assert!(args2.is_internal_port_explicit());

        // --help returns Help outcome without exiting process.
        let conf3 = CelebornConf::new();
        assert!(matches!(
            WorkerArguments::parse(["--help"], &conf3).unwrap(),
            WorkerArgumentsOutcome::Help(_)
        ));

        // Invalid port and unknown flags fail cleanly.
        assert!(WorkerArguments::parse(["-p", "not-an-int"], &conf3).is_err());
        assert!(WorkerArguments::parse(["--bogus-flag"], &conf3).is_err());
        assert!(WorkerArguments::parse(["-h", "127.0.0.1:9091"], &conf3).is_err());
    }

    #[tokio::test]
    async fn graceful_shutdown_preflight_rejects_zero_ports_and_creates_recover_path() {
        let tmp = TempDir::new().unwrap();
        let recover_path = tmp.path().join("recover-db-dir");
        let conf = base_worker_conf(&tmp, "127.0.0.1:9097");
        conf.set(entries::WORKER_GRACEFUL_SHUTDOWN_ENABLED.key(), "true")
            .unwrap();
        conf.set(
            entries::WORKER_GRACEFUL_SHUTDOWN_RECOVER_PATH.key(),
            recover_path.to_string_lossy().as_ref(),
        )
        .unwrap();

        let args = WorkerArguments::with_host_and_ports("127.0.0.1", 0, 0).unwrap();
        let err = Worker::new(conf.clone(), args).await.unwrap_err();
        assert!(
            err.to_string().contains("non-zero port"),
            "unexpected error: {err}"
        );
        assert!(!recover_path.exists());

        // Supplying non-zero ports passes validation and creates recover_path.
        conf.set(entries::WORKER_PUSH_PORT.key(), "31002").unwrap();
        conf.set(entries::WORKER_FETCH_PORT.key(), "31003").unwrap();
        conf.set(entries::WORKER_REPLICATE_PORT.key(), "31004")
            .unwrap();
        let args_ok = WorkerArguments::with_host_and_ports("127.0.0.1", 31001, 31005).unwrap();
        Worker::validate_graceful_shutdown_config(&conf, &args_ok, false).unwrap();
        assert!(recover_path.exists());
    }

    // ------------------------------------------------------------------------
    // Unit Tests: Top App Resource Consumption Gauges (WorkerSuite parity)
    // ------------------------------------------------------------------------

    #[tokio::test]
    async fn top_app_resource_consumption_gauges_and_hdfs_gate() {
        let tmp = TempDir::new().unwrap();
        let conf = base_worker_conf(&tmp, "127.0.0.1:9097");
        conf.set(
            entries::METRICS_WORKER_APP_TOP_RESOURCE_CONSUMPTION_COUNT.key(),
            "5",
        )
        .unwrap();
        let args = WorkerArguments::with_host_and_ports("127.0.0.1", 0, 0).unwrap();
        let Some(worker) = try_create_worker(
            conf,
            args,
            WorkerOptions {
                start_http_server: false,
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .await
        else {
            return;
        };

        let user = UserIdentifier::new("default", "celeborn").unwrap();
        let mut sub1 = HashMap::new();
        sub1.insert("app1".to_string(), ResourceConsumption::new(1024, 1, 0, 0));
        let mut map1 = HashMap::new();
        map1.insert(
            user.clone(),
            ResourceConsumption::new(1024, 1, 0, 0).with_sub_resource_consumptions(sub1),
        );
        worker.handle_top_app_resource_consumption(&map1);
        assert_eq!(worker.resource_consumption_source().gauges().len(), 2);

        let mut sub2 = HashMap::new();
        sub2.insert("app2".to_string(), ResourceConsumption::new(2048, 2, 0, 0));
        let mut map2 = HashMap::new();
        map2.insert(
            user,
            ResourceConsumption::new(2048, 2, 0, 0).with_sub_resource_consumptions(sub2),
        );
        worker.handle_top_app_resource_consumption(&map2);
        assert_eq!(worker.resource_consumption_source().gauges().len(), 2);

        worker.handle_top_app_resource_consumption(&HashMap::new());
        assert_eq!(worker.resource_consumption_source().gauges().len(), 0);

        worker.stop(CelebornExitKind::EXIT_IMMEDIATELY).await;

        // Verify HDFS gauges are included when HDFS storage is enabled (4 gauges per app).
        let tmp_hdfs = TempDir::new().unwrap();
        let hdfs_conf = base_worker_conf(&tmp_hdfs, "127.0.0.1:9097");
        hdfs_conf
            .set(
                entries::METRICS_WORKER_APP_TOP_RESOURCE_CONSUMPTION_COUNT.key(),
                "5",
            )
            .unwrap();
        hdfs_conf
            .set(entries::ACTIVE_STORAGE_TYPES.key(), "HDD,HDFS")
            .unwrap();
        hdfs_conf
            .set(
                entries::HDFS_DIR.key(),
                "hdfs://127.0.0.1:9000/celeborn-test",
            )
            .unwrap();
        hdfs_conf
            .set("celeborn.hadoop.dfs.client.failover.max.attempts", "0")
            .unwrap();
        hdfs_conf
            .set("celeborn.hadoop.dfs.client.failover.sleep.base.millis", "1")
            .unwrap();
        let hdfs_args = WorkerArguments::with_host_and_ports("127.0.0.1", 0, 0).unwrap();
        let Some(hdfs_worker) = try_create_worker(
            hdfs_conf,
            hdfs_args,
            WorkerOptions {
                start_http_server: false,
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .await
        else {
            return;
        };

        let user = UserIdentifier::new("default", "celeborn").unwrap();
        let mut sub_hdfs = HashMap::new();
        sub_hdfs.insert(
            "app-hdfs".to_string(),
            ResourceConsumption::new(1024, 1, 2048, 2),
        );
        let mut map_hdfs = HashMap::new();
        map_hdfs.insert(
            user,
            ResourceConsumption::new(1024, 1, 2048, 2).with_sub_resource_consumptions(sub_hdfs),
        );
        hdfs_worker.handle_top_app_resource_consumption(&map_hdfs);
        assert_eq!(hdfs_worker.resource_consumption_source().gauges().len(), 4);
        hdfs_worker.stop(CelebornExitKind::EXIT_IMMEDIATELY).await;
    }

    #[tokio::test]
    async fn high_workload_reflects_active_connections_and_congestion_state() {
        let tmp = TempDir::new().unwrap();
        let conf = base_worker_conf(&tmp, "127.0.0.1:9097");
        conf.set(entries::WORKER_ACTIVE_CONNECTION_MAX.key(), "2")
            .unwrap();
        let args = WorkerArguments::with_host_and_ports("127.0.0.1", 0, 0).unwrap();
        let Some(worker) = try_create_worker(
            conf,
            args,
            WorkerOptions {
                start_http_server: false,
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .await
        else {
            return;
        };

        assert!(!worker.high_workload());
        worker.worker_source().connection_active("ch-1");
        assert!(!worker.high_workload());
        worker.worker_source().connection_active("ch-2");
        assert!(worker.high_workload());
        worker.worker_source().connection_inactive("ch-2");
        assert!(!worker.high_workload());

        worker.stop(CelebornExitKind::EXIT_IMMEDIATELY).await;
    }

    // ------------------------------------------------------------------------
    // Integration Test: Full Worker Lifecycle (Register, Heartbeat, HA Failover,
    // Reserve -> Push -> Commit -> Fetch -> HTTP -> Cleanup -> Graceful Drain)
    // ------------------------------------------------------------------------

    #[tokio::test]
    async fn full_worker_lifecycle_ha_failover_data_plane_http_cleanup_and_graceful_drain() {
        let tmp = TempDir::new().unwrap();

        // Start two Masters: standby redirects to leader via MasterNotLeaderException.
        let Some((leader_env, leader_addr, leader_state)) =
            try_start_mock_master(RpcNameConstants::MASTER_EP).await
        else {
            return;
        };
        let Some((standby_env, standby_addr, standby_state)) =
            try_start_mock_master(RpcNameConstants::MASTER_EP).await
        else {
            leader_env.shutdown();
            return;
        };
        *standby_state.redirect_to_leader.lock() = Some(leader_addr.clone());

        // Leader rejects the first RegisterWorker attempt to verify retry loop.
        leader_state
            .fail_first_n_registers
            .store(1, Ordering::SeqCst);

        let endpoints = format!("{standby_addr},{leader_addr}");
        let conf = base_worker_conf(&tmp, &endpoints);
        conf.set(entries::WORKER_CHECK_SLOTS_FINISHED_INTERVAL.key(), "25ms")
            .unwrap();
        conf.set(entries::WORKER_CHECK_SLOTS_FINISHED_TIMEOUT.key(), "2s")
            .unwrap();
        conf.set(
            "celeborn.metrics.conf.*.sink.prometheusServlet.class",
            "org.apache.celeborn.common.metrics.sink.PrometheusServlet",
        )
        .unwrap();
        conf.set(
            "celeborn.metrics.conf.*.sink.jsonServlet.class",
            "org.apache.celeborn.common.metrics.sink.JsonServlet",
        )
        .unwrap();

        let args = WorkerArguments::with_host_and_ports("127.0.0.1", 0, 0).unwrap();
        let Some(worker) = try_create_worker(
            conf,
            args,
            WorkerOptions {
                start_http_server: true,
                start_background_tasks: true,
                register_retry_interval: Duration::from_millis(25),
                register_timeout_override: Some(Duration::from_secs(5)),
                heartbeat_interval_override: Some(Duration::from_secs(60)),
                fast_fail_check_interval_override: Some(Duration::from_millis(50)),
                ..Default::default()
            },
        )
        .await
        else {
            standby_env.shutdown();
            leader_env.shutdown();
            return;
        };

        worker.start().await.expect("start worker");

        // Verify HA failover + retry succeeded.
        assert!(worker.is_registered());
        assert_eq!(leader_state.register_calls.load(Ordering::SeqCst), 2);
        let registered_req = leader_state
            .last_register
            .lock()
            .clone()
            .expect("leader received RegisterWorker");
        assert_eq!(registered_req.host, "127.0.0.1");
        assert_eq!(registered_req.rpc_port, worker.rpc_port());
        assert_eq!(registered_req.push_port, worker.push_port());
        assert_eq!(registered_req.fetch_port, worker.fetch_port());
        assert_eq!(registered_req.replicate_port, worker.replicate_port());

        // Verify HTTP endpoints (both OpenAPI v1 JSON and legacy plain-text + Prometheus).
        let http_addr = worker
            .http_service()
            .local_addr()
            .expect("HTTP server bound");

        let (status, ping_body) = http_request(http_addr, "GET", "/ping", None).await;
        assert_eq!(status, 200);
        assert_eq!(ping_body.trim(), "pong");

        let (status, reg_body) = http_request(http_addr, "GET", "/isRegistered", None).await;
        assert_eq!(status, 200);
        assert!(reg_body.contains("true"), "body={reg_body}");

        let (status, v1_workers) = http_request(http_addr, "GET", "/api/v1/workers", None).await;
        assert_eq!(status, 200);
        assert!(
            v1_workers.contains("\"isRegistered\":true")
                || v1_workers.contains("\"isRegistered\": true")
        );

        let (status, prom_body) = http_request(http_addr, "GET", "/metrics/prometheus", None).await;
        assert_eq!(status, 200);
        assert!(
            prom_body.contains("RegisteredShuffleCount") || prom_body.contains("ActiveSlotsCount"),
            "prom_body={prom_body}"
        );

        let (status, json_body) = http_request(http_addr, "GET", "/metrics/json", None).await;
        assert_eq!(status, 200);
        assert!(
            json_body.contains("RegisteredShuffleCount") || json_body.contains("ActiveSlotsCount"),
            "json_body={json_body}"
        );

        // End-to-end ReserveSlots -> PushData -> CommitFiles -> OpenStream & ChunkFetchRequest
        // proving Controller and PushDataHandler share WorkingPartitionRegistry!
        let app_id = "app-e2e-1";
        let shuffle_id = 7;
        let shuffle_key = format!("{app_id}-{shuffle_id}");

        let disk_mount = worker
            .storage_manager()
            .all_disks_snapshot()
            .into_iter()
            .next()
            .expect("at least one local disk")
            .mount_point;
        let mut primary_loc = PartitionLocation::new(
            0,
            0,
            "127.0.0.1",
            worker.rpc_port(),
            worker.push_port(),
            worker.fetch_port(),
            worker.replicate_port(),
            PartitionMode::Primary,
        );
        primary_loc.storage_info = StorageInfo::with_mount_point(
            &disk_mount,
            StorageType::Hdd,
            StorageInfo::get_available_types(&[StorageType::Hdd]),
        );

        // 1. ReserveSlots via WorkerEndpoint RPC.
        let worker_ref = leader_env
            .async_setup_endpoint_ref_by_addr(
                crate::rpc::rpc_core::RpcEndpointAddress::from_host_port(
                    "127.0.0.1",
                    worker.rpc_port(),
                    RpcNameConstants::WORKER_EP,
                ),
            )
            .await
            .expect("lookup WorkerEndpoint");

        let reserve_req = ReserveSlots {
            application_id: app_id.to_string(),
            shuffle_id,
            primary_locations: vec![primary_loc.clone()],
            replica_locations: Vec::new(),
            split_threshold: 64 * 1024 * 1024,
            split_mode: PartitionSplitMode::Soft,
            partition_type: PartitionType::Reduce,
            range_read_filter: false,
            user_identifier: UserIdentifier::new("default", "celeborn").unwrap(),
            push_data_timeout: 30_000,
            partition_split_enabled: true,
            is_segment_granularity_visible: false,
        };
        let reserve_reply = worker_ref
            .ask_transport(reserve_req.to_transport_message().unwrap())
            .await
            .expect("ReserveSlots RPC");
        let reserve_resp = ReserveSlotsResponse::from_transport_message(&reserve_reply).unwrap();
        assert_eq!(reserve_resp.status, StatusCode::Success);

        // 2. PushData directly over TCP to Worker's push port.
        let client_conf =
            TransportConf::new(TransportModuleConstants::PUSH_MODULE, CelebornConf::new());
        let push_client_ctx =
            TransportContext::new(client_conf, Arc::new(NoOpMessageHandler)).unwrap();
        let push_factory = push_client_ctx.create_client_factory_default().unwrap();
        let push_client = push_factory
            .create_client("127.0.0.1", worker.push_port() as u16)
            .await
            .expect("connect push server");

        let payload = b"celeborn-worker-e2e-payload-bytes";
        let batch = make_reduce_batch(0, 0, 1, payload);
        let push_msg = PushData::new(
            PartitionMode::Primary.mode(),
            shuffle_key.clone(),
            primary_loc.unique_id(),
            ManagedBuffer::from_bytes(batch.clone()),
        );
        let push_resp = push_client
            .push_data_async(push_msg, Duration::from_secs(5))
            .await
            .expect("PushData succeeded");
        assert!(
            push_resp.is_empty() || push_resp[0] == StatusCode::Success.value(),
            "unexpected push_resp={push_resp:?}"
        );
        push_factory.close();

        // 3. CommitFiles via WorkerEndpoint RPC.
        let commit_req = CommitFiles {
            application_id: app_id.to_string(),
            shuffle_id,
            primary_ids: vec![primary_loc.unique_id()],
            replica_ids: Vec::new(),
            map_attempts: vec![0],
            epoch: 0,
            mock_failure: false,
        };
        let commit_reply = worker_ref
            .ask_transport(commit_req.to_transport_message())
            .await
            .expect("CommitFiles RPC");
        let commit_resp = CommitFilesResponse::from_transport_message(&commit_reply).unwrap();
        assert_eq!(commit_resp.status, StatusCode::Success);
        assert_eq!(
            commit_resp.committed_primary_ids,
            vec![primary_loc.unique_id()]
        );

        // 4. Fetch back via OpenStream + ChunkFetchRequest over TCP to Worker's fetch port.
        let fetch_tconf =
            TransportConf::new(TransportModuleConstants::FETCH_MODULE, CelebornConf::new());
        let fetch_client_ctx =
            TransportContext::new(fetch_tconf, Arc::new(NoOpMessageHandler)).unwrap();
        let fetch_factory = fetch_client_ctx.create_client_factory_default().unwrap();
        let fetch_client = fetch_factory
            .create_client("127.0.0.1", worker.fetch_port() as u16)
            .await
            .expect("connect fetch server");

        let open_stream = PbOpenStream {
            shuffle_key: shuffle_key.clone(),
            file_name: primary_loc.file_name(),
            start_index: 0,
            end_index: i32::MAX,
            initial_credit: 0,
            read_local_shuffle: false,
        };
        let open_bytes =
            TransportMessage::from_proto(MessageType::OpenStream, &open_stream).to_bytes();
        let open_resp_bytes = fetch_client
            .send_rpc_async(open_bytes, Duration::from_secs(5))
            .await
            .expect("OpenStream RPC");
        let open_tm = TransportMessage::from_bytes(open_resp_bytes).unwrap();
        let stream_handler: PbStreamHandler = open_tm.parse_payload().unwrap();
        assert_eq!(stream_handler.num_chunks, 1);

        let fetched = fetch_client
            .fetch_chunk_async(
                stream_handler.stream_id,
                0,
                0,
                i32::MAX,
                Duration::from_secs(5),
            )
            .await
            .expect("fetch chunk");
        assert_eq!(fetched.to_bytes().unwrap(), batch);
        fetch_factory.close();

        // 5. Heartbeat reports active shuffle and receives expiredShuffleKeys + re-registration test.
        leader_state
            .next_expired_shuffles
            .lock()
            .insert(shuffle_key.clone());
        let hb_resp = worker.heartbeat_to_master().await.expect("heartbeat");
        assert!(hb_resp.expired_shuffle_keys.contains(&shuffle_key));

        // Wait briefly for async cleaner task to purge the expired shuffle across storage/sorter/fetch.
        tokio::time::timeout(Duration::from_secs(5), async {
            while worker
                .storage_manager()
                .shuffle_key_set()
                .contains(&shuffle_key)
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("expired shuffle cleaned up");

        // 6. Test unavailable peer expiration background task.
        let dead_peer = WorkerInfo::new("10.0.0.99", 9091, 9092, 9093, 9094);
        worker.state().mark_peer_unavailable(dead_peer.clone(), 1);
        assert!(worker.state().is_peer_unavailable(&dead_peer));
        tokio::time::timeout(Duration::from_secs(2), async {
            while worker.state().is_peer_unavailable(&dead_peer) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("unavailable peer expired");

        // 7. Test re-registration when Master heartbeat returns registered = false.
        let prev_reg_calls = leader_state.register_calls.load(Ordering::SeqCst);
        leader_state
            .next_registered_flag
            .store(false, Ordering::SeqCst);
        worker
            .heartbeat_to_master()
            .await
            .expect("heartbeat re-register");
        assert_eq!(
            leader_state.register_calls.load(Ordering::SeqCst),
            prev_reg_calls + 1
        );
        assert!(worker.is_registered());

        // 8. Test DecommissionThenIdle -> Idle -> Recommission via heartbeat events.
        *leader_state.next_worker_event.lock() = WorkerEventType::DecommissionThenIdle;
        worker
            .heartbeat_to_master()
            .await
            .expect("decommission-then-idle");
        // Shuffle set is empty so it advances straight to Idle.
        assert_eq!(worker.status_manager().get_worker_state(), State::Idle);
        assert!(worker.is_shutdown());

        *leader_state.next_worker_event.lock() = WorkerEventType::Recommission;
        worker.heartbeat_to_master().await.expect("recommission");
        assert_eq!(worker.status_manager().get_worker_state(), State::Normal);
        assert!(!worker.is_shutdown());

        // 9. Test active-slot graceful drain via HTTP POST /exit (type=GRACEFUL).
        let drain_loc = PartitionLocation::new(
            1,
            0,
            "127.0.0.1",
            worker.rpc_port(),
            worker.push_port(),
            worker.fetch_port(),
            worker.replicate_port(),
            PartitionMode::Primary,
        );
        worker
            .state()
            .partition_location_info()
            .add_primary_partitions("app-drain-1", [drain_loc]);

        let (status, exit_body) =
            http_request(http_addr, "POST", "/exit", Some("type=GRACEFUL")).await;
        assert_eq!(status, 200);
        assert!(exit_body.contains("Exit worker by GRACEFUL triggered"));
        assert_eq!(
            worker.status_manager().triggered_exit_event(),
            Some(WorkerEventType::Graceful)
        );

        let worker_for_drain = Arc::clone(&worker);
        let drain_task = tokio::spawn(async move {
            worker_for_drain
                .execute_exit_sequence(WorkerEventType::Graceful)
                .await;
        });

        // Release active partition slot shortly after drain starts.
        tokio::time::sleep(Duration::from_millis(60)).await;
        worker
            .state()
            .partition_location_info()
            .remove_shuffle("app-drain-1");

        drain_task.await.expect("drain task finished");
        assert!(worker.is_stopped());
        assert_eq!(worker.status_manager().get_worker_state(), State::Exit);
        assert_eq!(leader_state.unavailable_reports.lock().len(), 1);

        standby_env.shutdown();
        leader_env.shutdown();
    }

    // ------------------------------------------------------------------------
    // Integration Test: InternalRpcEndpoint + SASL Auth Enforcement + Exit Immediately
    // ------------------------------------------------------------------------

    #[tokio::test]
    async fn internal_rpc_proactive_application_meta_sasl_and_exit_immediately() {
        let tmp = TempDir::new().unwrap();
        let Some((master_env, master_addr, master_state)) =
            try_start_mock_master(RpcNameConstants::MASTER_INTERNAL_EP).await
        else {
            return;
        };

        let conf = base_worker_conf(&tmp, &master_addr);
        conf.set(entries::AUTH_ENABLED.key(), "true").unwrap();
        conf.set(entries::INTERNAL_PORT_ENABLED.key(), "true")
            .unwrap();
        conf.set(entries::MASTER_INTERNAL_ENDPOINTS.key(), &master_addr)
            .unwrap();
        conf.set(entries::WORKER_INTERNAL_PORT.key(), "0").unwrap();

        let args = WorkerArguments::with_host_and_ports("127.0.0.1", 0, 0).unwrap();
        let Some(worker) = try_create_worker(
            conf,
            args,
            WorkerOptions {
                start_http_server: false,
                start_background_tasks: false,
                register_retry_interval: Duration::from_millis(20),
                register_timeout_override: Some(Duration::from_secs(5)),
                ..Default::default()
            },
        )
        .await
        else {
            master_env.shutdown();
            return;
        };

        assert!(worker.auth_enabled());
        assert!(worker.internal_port_enabled());
        assert_ne!(worker.rpc_port(), worker.internal_port());

        worker.start().await.expect("start auth worker");
        assert!(worker.is_registered());

        // Master proactively pushes PbApplicationMeta to WorkerInternalEndpoint.
        let internal_ep_ref = master_env
            .async_setup_endpoint_ref_by_addr(
                crate::rpc::rpc_core::RpcEndpointAddress::from_host_port(
                    "127.0.0.1",
                    worker.internal_port(),
                    RpcNameConstants::WORKER_INTERNAL_EP,
                ),
            )
            .await
            .expect("lookup WorkerInternalEndpoint");

        let app_meta = PbApplicationMeta {
            app_id: "app-sasl-1".to_string(),
            secret: "super-secret-token".to_string(),
        };
        internal_ep_ref
            .send_transport(TransportMessage::from_proto(
                MessageType::ApplicationMeta,
                &app_meta,
            ))
            .expect("send PbApplicationMeta");

        tokio::time::timeout(Duration::from_secs(3), async {
            while worker
                .secret_registry()
                .get_if_present("app-sasl-1")
                .is_none()
            {
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("secret registered proactively");
        assert_eq!(
            worker
                .secret_registry()
                .get_if_present("app-sasl-1")
                .as_deref(),
            Some("super-secret-token")
        );

        // Authenticated SASL client succeeds on push port; wrong secret fails handshake.
        let auth_tconf =
            TransportConf::new(TransportModuleConstants::PUSH_MODULE, CelebornConf::new());
        let ok_ctx =
            TransportContext::new(auth_tconf.clone(), Arc::new(NoOpMessageHandler)).unwrap();
        let ok_boot: Vec<Arc<dyn TransportClientBootstrap>> =
            vec![Arc::new(SaslClientBootstrap::new(
                auth_tconf.clone(),
                "app-sasl-1",
                SaslCredentials::new("app-sasl-1", "super-secret-token"),
            ))];
        let ok_factory = ok_ctx.create_client_factory(ok_boot).unwrap();
        let ok_client = ok_factory
            .create_client("127.0.0.1", worker.push_port() as u16)
            .await
            .expect("valid SASL client authenticated");
        assert!(ok_client.is_active());
        ok_factory.close();

        let bad_ctx =
            TransportContext::new(auth_tconf.clone(), Arc::new(NoOpMessageHandler)).unwrap();
        let bad_boot: Vec<Arc<dyn TransportClientBootstrap>> =
            vec![Arc::new(SaslClientBootstrap::new(
                auth_tconf,
                "app-sasl-1",
                SaslCredentials::new("app-sasl-1", "wrong-secret"),
            ))];
        let bad_factory = bad_ctx.create_client_factory(bad_boot).unwrap();
        assert!(
            bad_factory
                .create_client("127.0.0.1", worker.push_port() as u16)
                .await
                .is_err(),
            "wrong SASL secret must be rejected"
        );
        bad_factory.close();

        // Exit immediately reports WorkerLost to Master and stops cleanly.
        worker
            .execute_exit_sequence(WorkerEventType::Immediately)
            .await;
        assert!(worker.is_stopped());
        assert_eq!(worker.status_manager().get_worker_state(), State::Exit);
        assert_eq!(master_state.worker_lost_reports.lock().len(), 1);

        master_env.shutdown();
    }

    // ------------------------------------------------------------------------
    // Integration Test: Decommission Worker Drain
    // ------------------------------------------------------------------------

    #[tokio::test]
    async fn decommission_worker_reports_to_master_and_drains_shuffles() {
        let tmp = TempDir::new().unwrap();
        let Some((master_env, master_addr, master_state)) =
            try_start_mock_master(RpcNameConstants::MASTER_EP).await
        else {
            return;
        };

        let conf = base_worker_conf(&tmp, &master_addr);
        conf.set(entries::WORKER_DECOMMISSION_CHECK_INTERVAL.key(), "20ms")
            .unwrap();
        conf.set(entries::WORKER_DECOMMISSION_FORCE_EXIT_TIMEOUT.key(), "2s")
            .unwrap();

        let args = WorkerArguments::with_host_and_ports("127.0.0.1", 0, 0).unwrap();
        let Some(worker) = try_create_worker(
            conf,
            args,
            WorkerOptions {
                start_http_server: false,
                start_background_tasks: false,
                register_retry_interval: Duration::from_millis(20),
                register_timeout_override: Some(Duration::from_secs(5)),
                ..Default::default()
            },
        )
        .await
        else {
            master_env.shutdown();
            return;
        };

        worker.start().await.expect("start worker");

        // Create an active shuffle file so storageManager.shuffleKeySet() is non-empty.
        let disk_mount = worker
            .storage_manager()
            .all_disks_snapshot()
            .into_iter()
            .next()
            .unwrap()
            .mount_point;
        let mut loc = PartitionLocation::new(
            0,
            0,
            "127.0.0.1",
            worker.rpc_port(),
            worker.push_port(),
            worker.fetch_port(),
            worker.replicate_port(),
            PartitionMode::Primary,
        );
        loc.storage_info = StorageInfo::with_mount_point(
            &disk_mount,
            StorageType::Hdd,
            StorageInfo::get_available_types(&[StorageType::Hdd]),
        );
        let _writer = worker
            .storage_manager()
            .create_partition_data_writer(
                "app-decomm",
                1,
                loc,
                64 * 1024 * 1024,
                PartitionSplitMode::Soft,
                PartitionType::Reduce,
                false,
                UserIdentifier::new("default", "celeborn").unwrap(),
                true,
                false,
            )
            .expect("create writer");
        assert!(worker
            .storage_manager()
            .shuffle_key_set()
            .contains("app-decomm-1"));

        let worker_for_decomm = Arc::clone(&worker);
        let decomm_task = tokio::spawn(async move {
            worker_for_decomm
                .execute_exit_sequence(WorkerEventType::Decommission)
                .await;
        });

        tokio::time::sleep(Duration::from_millis(60)).await;
        assert!(worker.is_shutdown());
        assert_eq!(master_state.decommission_reports.lock().len(), 1);

        // Expire the shuffle so decommission drain completes promptly.
        let mut expired = HashSet::new();
        expired.insert("app-decomm-1".to_string());
        worker.cleanup_and_wait(expired).await;

        decomm_task.await.expect("decommission task completed");
        assert!(worker.is_stopped());
        assert_eq!(worker.status_manager().get_worker_state(), State::Exit);

        master_env.shutdown();
    }

    // ------------------------------------------------------------------------
    // Regression Tests: Heartbeat Active Slots, Re-registration, Stop Order & HTTP Exit
    // ------------------------------------------------------------------------

    #[tokio::test]
    async fn heartbeat_preserves_active_slots_and_release_does_not_go_negative() {
        let tmp = TempDir::new().unwrap();
        let Some((master_env, master_addr, master_state)) =
            try_start_mock_master(RpcNameConstants::MASTER_EP).await
        else {
            return;
        };

        let conf = base_worker_conf(&tmp, &master_addr);
        let args = WorkerArguments::with_host_and_ports("127.0.0.1", 0, 0).unwrap();
        let Some(worker) = try_create_worker(
            conf,
            args,
            WorkerOptions {
                start_http_server: false,
                start_background_tasks: false,
                register_retry_interval: Duration::from_millis(20),
                register_timeout_override: Some(Duration::from_secs(5)),
                ..Default::default()
            },
        )
        .await
        else {
            master_env.shutdown();
            return;
        };

        worker.start().await.expect("start worker");

        let disk_mount = worker
            .storage_manager()
            .all_disks_snapshot()
            .into_iter()
            .next()
            .expect("at least one disk")
            .mount_point;

        let mut alloc = HashMap::new();
        alloc.insert(disk_mount.clone(), 3);
        worker.state().allocate_slots("app-slots-1", &alloc);
        assert_eq!(worker.state().worker_info_snapshot().used_slots(), 3);

        // Heartbeat must preserve WorkerInfo's active_slots instead of overwriting with 0.
        worker.heartbeat_to_master().await.expect("first heartbeat");
        assert_eq!(worker.state().worker_info_snapshot().used_slots(), 3);
        let first_hb = master_state
            .last_heartbeat
            .lock()
            .clone()
            .expect("recorded first heartbeat");
        let reported_slots: i64 = first_hb
            .disks
            .iter()
            .filter(|d| d.mount_point == disk_mount)
            .map(|d| d.active_slots)
            .sum();
        assert_eq!(reported_slots, 3);

        // Partial slot release subtracts from 3 -> 2 (never negative).
        let mut partial_release = HashMap::new();
        partial_release.insert(disk_mount.clone(), 1);
        worker
            .state()
            .release_slots("app-slots-1", &partial_release);
        assert_eq!(worker.state().worker_info_snapshot().used_slots(), 2);

        worker
            .heartbeat_to_master()
            .await
            .expect("second heartbeat");
        assert_eq!(worker.state().worker_info_snapshot().used_slots(), 2);
        let second_hb = master_state
            .last_heartbeat
            .lock()
            .clone()
            .expect("recorded second heartbeat");
        let reported_after_release: i64 = second_hb
            .disks
            .iter()
            .filter(|d| d.mount_point == disk_mount)
            .map(|d| d.active_slots)
            .sum();
        assert_eq!(reported_after_release, 2);

        // Full release brings active_slots cleanly back to 0.
        worker.state().release_all_slots_for_shuffle("app-slots-1");
        assert_eq!(worker.state().worker_info_snapshot().used_slots(), 0);

        worker.stop(CelebornExitKind::EXIT_IMMEDIATELY).await;
        master_env.shutdown();
    }

    #[tokio::test]
    async fn heartbeat_reregister_keeps_registered_flag_true_during_retries() {
        let tmp = TempDir::new().unwrap();
        let Some((master_env, master_addr, master_state)) =
            try_start_mock_master(RpcNameConstants::MASTER_EP).await
        else {
            return;
        };

        let conf = base_worker_conf(&tmp, &master_addr);
        let args = WorkerArguments::with_host_and_ports("127.0.0.1", 0, 0).unwrap();
        let Some(worker) = try_create_worker(
            conf,
            args,
            WorkerOptions {
                start_http_server: false,
                start_background_tasks: false,
                register_retry_interval: Duration::from_millis(40),
                register_timeout_override: Some(Duration::from_secs(5)),
                ..Default::default()
            },
        )
        .await
        else {
            master_env.shutdown();
            return;
        };

        worker.start().await.expect("start worker");
        assert!(worker.is_registered());
        assert_eq!(master_state.register_calls.load(Ordering::SeqCst), 1);

        // Force heartbeat response registered=false and reject the next 2 re-register attempts
        // so register_with_master() stays in its retry loop while we observe worker.is_registered().
        master_state
            .next_registered_flag
            .store(false, Ordering::SeqCst);
        master_state
            .fail_first_n_registers
            .store(3, Ordering::SeqCst);

        let worker_for_hb = Arc::clone(&worker);
        let hb_task = tokio::spawn(async move { worker_for_hb.heartbeat_to_master().await });

        let observed_unregistered = Arc::new(AtomicBool::new(false));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while !hb_task.is_finished() && tokio::time::Instant::now() < deadline {
            if !worker.is_registered() {
                observed_unregistered.store(true, Ordering::SeqCst);
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let hb_res = hb_task.await.expect("heartbeat task joined");
        assert!(hb_res.is_ok(), "re-register heartbeat failed: {hb_res:?}");
        assert!(
            !observed_unregistered.load(Ordering::SeqCst),
            "registered flag must remain true while re-registering after !response.registered"
        );
        assert!(worker.is_registered());
        assert_eq!(master_state.register_calls.load(Ordering::SeqCst), 4);

        worker.stop(CelebornExitKind::EXIT_IMMEDIATELY).await;
        master_env.shutdown();
    }

    #[tokio::test]
    async fn stop_closes_fetch_handler_before_storage_and_memory() {
        let tmp = TempDir::new().unwrap();
        let Some((master_env, master_addr, _master_state)) =
            try_start_mock_master(RpcNameConstants::MASTER_EP).await
        else {
            return;
        };

        let conf = base_worker_conf(&tmp, &master_addr);
        let args = WorkerArguments::with_host_and_ports("127.0.0.1", 0, 0).unwrap();
        let Some(worker) = try_create_worker(
            conf,
            args,
            WorkerOptions {
                start_http_server: false,
                start_background_tasks: false,
                register_retry_interval: Duration::from_millis(20),
                register_timeout_override: Some(Duration::from_secs(5)),
                ..Default::default()
            },
        )
        .await
        else {
            master_env.shutdown();
            return;
        };

        worker.start().await.expect("start worker");

        let opts = crate::fetch::chunk_stream::RegisterStreamOptions::new("app-stop-1", "0-0-0");
        worker
            .fetch_handler()
            .chunk_stream_manager()
            .register_stream_with_options(opts);
        assert_eq!(
            worker
                .fetch_handler()
                .chunk_stream_manager()
                .get_streams_count(),
            1
        );
        assert!(!worker.fetch_handler().credit_stream_manager().is_closed());

        worker.stop(CelebornExitKind::EXIT_IMMEDIATELY).await;

        assert_eq!(
            worker
                .fetch_handler()
                .chunk_stream_manager()
                .get_streams_count(),
            0
        );
        assert!(worker.fetch_handler().credit_stream_manager().is_closed());
        assert!(worker.is_stopped());

        master_env.shutdown();
    }

    #[tokio::test]
    async fn http_exit_immediately_and_decommission_deliver_response_before_shutdown() {
        for (method, path, content_type, body, expected_text) in [
            (
                "POST",
                "/exit",
                "application/x-www-form-urlencoded",
                "type=IMMEDIATELY",
                "Exit worker by IMMEDIATELY triggered",
            ),
            (
                "POST",
                "/api/v1/workers/exit",
                "application/json",
                r#"{"type":"DECOMMISSION"}"#,
                "Exit worker by DECOMMISSION triggered",
            ),
        ] {
            let tmp = TempDir::new().unwrap();
            let Some((master_env, master_addr, _master_state)) =
                try_start_mock_master(RpcNameConstants::MASTER_EP).await
            else {
                return;
            };

            let conf = base_worker_conf(&tmp, &master_addr);
            let args = WorkerArguments::with_host_and_ports("127.0.0.1", 0, 0).unwrap();
            let Some(worker) = try_create_worker(
                conf,
                args,
                WorkerOptions {
                    start_http_server: true,
                    start_background_tasks: false,
                    register_retry_interval: Duration::from_millis(20),
                    register_timeout_override: Some(Duration::from_secs(5)),
                    ..Default::default()
                },
            )
            .await
            else {
                master_env.shutdown();
                return;
            };

            worker.start().await.expect("start worker");
            let http_addr = worker
                .http_service()
                .local_addr()
                .expect("HTTP server bound");

            // Mirror main.rs: wait for exit trigger concurrently while HTTP handles /exit.
            let worker_for_exit = Arc::clone(&worker);
            let lifecycle_task = tokio::spawn(async move {
                let ev = worker_for_exit.wait_for_exit_trigger().await;
                worker_for_exit.execute_exit_sequence(ev).await;
            });

            // Send HTTP exit request and assert full 200 OK response arrives cleanly.
            let mut stream = TcpStream::connect(http_addr)
                .await
                .expect("connect HTTP server");
            let req = format!(
                "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream
                .write_all(req.as_bytes())
                .await
                .expect("write HTTP exit request");
            let mut resp = Vec::new();
            stream
                .read_to_end(&mut resp)
                .await
                .expect("read full HTTP exit response without reset");
            let text = String::from_utf8_lossy(&resp).into_owned();
            let (head, resp_body) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
            let status_code = head
                .lines()
                .next()
                .and_then(|line| line.split_whitespace().nth(1))
                .and_then(|code| code.parse::<u16>().ok())
                .unwrap_or(0);
            assert_eq!(status_code, 200, "path={path}, raw={text}");
            assert!(
                resp_body.contains(expected_text),
                "path={path}, resp_body={resp_body}"
            );

            tokio::time::timeout(Duration::from_secs(5), lifecycle_task)
                .await
                .expect("lifecycle task completed within timeout")
                .expect("lifecycle task joined cleanly");
            assert!(worker.is_stopped());
            assert_eq!(worker.status_manager().get_worker_state(), State::Exit);

            master_env.shutdown();
        }
    }
}
