//! `WorkerHttpBackend` trait decoupling HTTP routes from worker runtime internals.

use std::fmt;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};

use celeborn_common::conf::CelebornConf;
use celeborn_common::dynamic_config::ConfigService;
use celeborn_common::utils::{
    instantiate_container_info_provider, ContainerInfo, ContainerInfoProvider,
    DefaultContainerInfoProvider, LoggerRegistry, ThreadStackTrace, Utils,
};
use celeborn_metrics::sinks::MetricsSystem;
use celeborn_proto::domain::{WorkerInfo, WorkerPartitionLocationInfo, WorkerStatus};
use celeborn_proto::pb::pb_worker_status;
use serde::{Deserialize, Serialize};

/// Role name for the Master service (`Service.MASTER`).
pub const SERVICE_MASTER: &str = "master";

/// Role name for the Worker service (`Service.WORKER`).
pub const SERVICE_WORKER: &str = "worker";

/// An unavailable peer worker together with its last connection timeout timestamp (epoch ms).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnavailablePeer {
    pub worker: WorkerInfo,
    pub last_timeout_ms: i64,
}

impl UnavailablePeer {
    pub fn new(worker: WorkerInfo, last_timeout_ms: i64) -> Self {
        Self {
            worker,
            last_timeout_ms,
        }
    }
}

/// Supported worker exit types matching OpenAPI `WorkerExitRequest.type` and `Worker.exit`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum WorkerExitType {
    Decommission,
    Graceful,
    Immediately,
    #[default]
    None,
}

impl WorkerExitType {
    /// Returns the uppercase wire representation (`DECOMMISSION`, `GRACEFUL`, `IMMEDIATELY`, `NONE`).
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Decommission => "DECOMMISSION",
            Self::Graceful => "GRACEFUL",
            Self::Immediately => "IMMEDIATELY",
            Self::None => "NONE",
        }
    }

    /// Parses an exit type leniently (case-insensitive), mapping empty or unrecognized values
    /// to [`WorkerExitType::None`], matching `Worker.exit(exitType)` fallback behavior.
    pub fn parse_lenient(raw: &str) -> Self {
        match raw.trim().to_ascii_uppercase().as_str() {
            "DECOMMISSION" => Self::Decommission,
            "GRACEFUL" => Self::Graceful,
            "IMMEDIATELY" => Self::Immediately,
            _ => Self::None,
        }
    }
}

impl fmt::Display for WorkerExitType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for WorkerExitType {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_uppercase().as_str() {
            "DECOMMISSION" => Ok(Self::Decommission),
            "GRACEFUL" => Ok(Self::Graceful),
            "IMMEDIATELY" => Ok(Self::Immediately),
            "" | "NONE" => Ok(Self::None),
            other => Err(format!("Unsupported worker exit type: {other}")),
        }
    }
}

/// Backend contract decoupling `celeborn-http` routes and server lifecycle from worker internals.
///
/// Implementations supply live worker state, configuration, dynamic config service, metrics,
/// partition location tables, and exit triggers for both the OpenAPI v1 JSON API and legacy
/// plain-text operational endpoints.
pub trait WorkerHttpBackend: Send + Sync + 'static {
    /// Service role name (defaults to [`SERVICE_WORKER`] = `"worker"`).
    fn service_name(&self) -> &str {
        SERVICE_WORKER
    }

    /// Static [`CelebornConf`] for this worker.
    fn conf(&self) -> &CelebornConf;

    /// Optional dynamic configuration service (`None` when dynamic configuration is disabled).
    fn config_service(&self) -> Option<Arc<dyn ConfigService>> {
        None
    }

    /// Optional [`MetricsSystem`] backing `/metrics/prometheus` and `/metrics/json`.
    fn metrics_system(&self) -> Option<Arc<MetricsSystem>> {
        None
    }

    /// Snapshot of this worker's [`WorkerInfo`].
    fn worker_info(&self) -> WorkerInfo;

    /// Current worker lifecycle [`WorkerStatus`] (from `WorkerStatusManager`).
    fn worker_status(&self) -> WorkerStatus {
        self.worker_info().worker_status
    }

    /// Optional string representation of this worker's RPC endpoint ref (`workerInfo.endpoint`).
    fn worker_ref(&self) -> Option<String> {
        None
    }

    /// Whether this worker has registered with the Master.
    fn is_registered(&self) -> bool;

    /// Whether this worker is currently in the shutdown process.
    fn is_shutdown(&self) -> bool;

    /// Whether this worker is currently decommissioning.
    ///
    /// Mirrors `Worker.isDecommissioning` and `ApiUtils.workerInfoResponse`:
    /// `isShutdown && (state == InDecommission || state == InDecommissionThenIdle)`.
    fn is_decommissioning(&self) -> bool {
        self.is_shutdown()
            && matches!(
                self.worker_status().state(),
                Some(
                    pb_worker_status::State::InDecommission
                        | pb_worker_status::State::InDecommissionThenIdle
                )
            )
    }

    /// All currently active shuffle keys stored on this worker (`storageManager.shuffleKeySet()`).
    fn shuffle_keys(&self) -> Vec<String>;

    /// All currently active application IDs running on this worker.
    ///
    /// Defaults to collecting [`WorkerInfo::application_id_set`].
    fn application_ids(&self) -> Vec<String> {
        let mut apps: Vec<String> = self
            .worker_info()
            .application_id_set()
            .into_iter()
            .collect();
        apps.sort();
        apps
    }

    /// Shared living partition location table (primary and replica partitions).
    fn partition_location_info(&self) -> Arc<WorkerPartitionLocationInfo>;

    /// Unavailable peer workers and their last timeout timestamps (epoch milliseconds).
    fn unavailable_peers(&self) -> Vec<UnavailablePeer>;

    /// Triggers worker exit for the specified `exit_type` (`DECOMMISSION`, `GRACEFUL`,
    /// `IMMEDIATELY`, or `NONE`/default) and returns the formatted operational response text.
    fn exit(&self, exit_type: &str) -> String;

    /// Returns container runtime metadata for `/api/v1/container_info`.
    fn container_info(&self) -> ContainerInfo {
        instantiate_container_info_provider(self.conf())
            .map(|provider| provider.get_container_info())
            .unwrap_or_else(|_| DefaultContainerInfoProvider::new().get_container_info())
    }

    /// Returns thread stack traces for `/threadDump` and `/api/v1/thread_dump`.
    fn thread_dump(&self) -> Vec<ThreadStackTrace> {
        Utils::get_thread_dump()
    }

    /// Returns the [`LoggerRegistry`] backing `/api/v1/loggers`.
    fn logger_registry(&self) -> &LoggerRegistry {
        LoggerRegistry::global()
    }
}

/// Thread-safe in-memory [`WorkerHttpBackend`] implementation for tests and standalone embedding.
pub struct InMemoryWorkerHttpBackend {
    service_name: String,
    conf: CelebornConf,
    config_service: RwLock<Option<Arc<dyn ConfigService>>>,
    metrics_system: RwLock<Option<Arc<MetricsSystem>>>,
    worker_info: RwLock<WorkerInfo>,
    worker_status: RwLock<WorkerStatus>,
    worker_ref: RwLock<Option<String>>,
    registered: AtomicBool,
    shutdown: AtomicBool,
    shuffle_keys: RwLock<Vec<String>>,
    application_ids: RwLock<Option<Vec<String>>>,
    partition_location_info: Arc<WorkerPartitionLocationInfo>,
    unavailable_peers: RwLock<Vec<UnavailablePeer>>,
    container_info: RwLock<Option<ContainerInfo>>,
    thread_dump: RwLock<Option<Vec<ThreadStackTrace>>>,
    logger_registry: LoggerRegistry,
    exit_calls: RwLock<Vec<String>>,
}

impl fmt::Debug for InMemoryWorkerHttpBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InMemoryWorkerHttpBackend")
            .field("service_name", &self.service_name)
            .field("registered", &self.registered.load(Ordering::Relaxed))
            .field("shutdown", &self.shutdown.load(Ordering::Relaxed))
            .finish()
    }
}

impl InMemoryWorkerHttpBackend {
    /// Creates a new in-memory backend with the given configuration and worker metadata.
    pub fn new(conf: CelebornConf, worker_info: WorkerInfo) -> Self {
        let status = worker_info.worker_status;
        Self {
            service_name: SERVICE_WORKER.to_string(),
            conf,
            config_service: RwLock::new(None),
            metrics_system: RwLock::new(None),
            worker_info: RwLock::new(worker_info),
            worker_status: RwLock::new(status),
            worker_ref: RwLock::new(None),
            registered: AtomicBool::new(false),
            shutdown: AtomicBool::new(false),
            shuffle_keys: RwLock::new(Vec::new()),
            application_ids: RwLock::new(None),
            partition_location_info: Arc::new(WorkerPartitionLocationInfo::new()),
            unavailable_peers: RwLock::new(Vec::new()),
            container_info: RwLock::new(None),
            thread_dump: RwLock::new(None),
            logger_registry: LoggerRegistry::new(),
            exit_calls: RwLock::new(Vec::new()),
        }
    }

    pub fn set_config_service(&self, service: Option<Arc<dyn ConfigService>>) {
        *self
            .config_service
            .write()
            .unwrap_or_else(|p| p.into_inner()) = service;
    }

    pub fn set_metrics_system(&self, metrics: Option<Arc<MetricsSystem>>) {
        *self
            .metrics_system
            .write()
            .unwrap_or_else(|p| p.into_inner()) = metrics;
    }

    pub fn set_worker_info(&self, info: WorkerInfo) {
        *self.worker_info.write().unwrap_or_else(|p| p.into_inner()) = info;
    }

    pub fn set_worker_status(&self, status: WorkerStatus) {
        *self
            .worker_status
            .write()
            .unwrap_or_else(|p| p.into_inner()) = status;
    }

    pub fn set_worker_ref(&self, worker_ref: Option<String>) {
        *self.worker_ref.write().unwrap_or_else(|p| p.into_inner()) = worker_ref;
    }

    pub fn set_registered(&self, registered: bool) {
        self.registered.store(registered, Ordering::Release);
    }

    pub fn set_shutdown(&self, shutdown: bool) {
        self.shutdown.store(shutdown, Ordering::Release);
    }

    pub fn set_shuffle_keys(&self, keys: Vec<String>) {
        *self.shuffle_keys.write().unwrap_or_else(|p| p.into_inner()) = keys;
    }

    pub fn set_application_ids(&self, apps: Option<Vec<String>>) {
        *self
            .application_ids
            .write()
            .unwrap_or_else(|p| p.into_inner()) = apps;
    }

    pub fn set_unavailable_peers(&self, peers: Vec<UnavailablePeer>) {
        *self
            .unavailable_peers
            .write()
            .unwrap_or_else(|p| p.into_inner()) = peers;
    }

    pub fn set_container_info(&self, info: Option<ContainerInfo>) {
        *self
            .container_info
            .write()
            .unwrap_or_else(|p| p.into_inner()) = info;
    }

    pub fn set_thread_dump(&self, dump: Option<Vec<ThreadStackTrace>>) {
        *self.thread_dump.write().unwrap_or_else(|p| p.into_inner()) = dump;
    }

    /// Returns all exit types received via [`WorkerHttpBackend::exit`].
    pub fn recorded_exit_calls(&self) -> Vec<String> {
        self.exit_calls
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }
}

impl WorkerHttpBackend for InMemoryWorkerHttpBackend {
    fn service_name(&self) -> &str {
        &self.service_name
    }

    fn conf(&self) -> &CelebornConf {
        &self.conf
    }

    fn config_service(&self) -> Option<Arc<dyn ConfigService>> {
        self.config_service
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    fn metrics_system(&self) -> Option<Arc<MetricsSystem>> {
        self.metrics_system
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    fn worker_info(&self) -> WorkerInfo {
        self.worker_info
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    fn worker_status(&self) -> WorkerStatus {
        *self.worker_status.read().unwrap_or_else(|p| p.into_inner())
    }

    fn worker_ref(&self) -> Option<String> {
        self.worker_ref
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    fn is_registered(&self) -> bool {
        self.registered.load(Ordering::Acquire)
    }

    fn is_shutdown(&self) -> bool {
        self.shutdown.load(Ordering::Acquire)
    }

    fn shuffle_keys(&self) -> Vec<String> {
        self.shuffle_keys
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    fn application_ids(&self) -> Vec<String> {
        if let Some(apps) = self
            .application_ids
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
        {
            return apps;
        }
        let mut apps: Vec<String> = self
            .worker_info()
            .application_id_set()
            .into_iter()
            .collect();
        apps.sort();
        apps
    }

    fn partition_location_info(&self) -> Arc<WorkerPartitionLocationInfo> {
        Arc::clone(&self.partition_location_info)
    }

    fn unavailable_peers(&self) -> Vec<UnavailablePeer> {
        self.unavailable_peers
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    fn exit(&self, exit_type: &str) -> String {
        self.exit_calls
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .push(exit_type.to_string());
        let info = self.worker_info();
        format!(
            "============================ Exit Worker =============================\nExit worker by {exit_type} triggered: \n{info}\n"
        )
    }

    fn container_info(&self) -> ContainerInfo {
        if let Some(info) = self
            .container_info
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
        {
            return info;
        }
        instantiate_container_info_provider(self.conf())
            .map(|provider| provider.get_container_info())
            .unwrap_or_else(|_| DefaultContainerInfoProvider::new().get_container_info())
    }

    fn thread_dump(&self) -> Vec<ThreadStackTrace> {
        if let Some(dump) = self
            .thread_dump
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
        {
            return dump;
        }
        Utils::get_thread_dump()
    }

    fn logger_registry(&self) -> &LoggerRegistry {
        &self.logger_registry
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worker_exit_type_parsing_and_serde() {
        assert_eq!(
            WorkerExitType::from_str("decommission").unwrap(),
            WorkerExitType::Decommission
        );
        assert_eq!(
            WorkerExitType::from_str("GRACEFUL").unwrap(),
            WorkerExitType::Graceful
        );
        assert_eq!(
            WorkerExitType::from_str("Immediately").unwrap(),
            WorkerExitType::Immediately
        );
        assert_eq!(WorkerExitType::from_str("").unwrap(), WorkerExitType::None);
        assert_eq!(
            WorkerExitType::from_str("NONE").unwrap(),
            WorkerExitType::None
        );
        assert!(WorkerExitType::from_str("UNKNOWN").is_err());

        assert_eq!(
            WorkerExitType::parse_lenient("unknown"),
            WorkerExitType::None
        );
        assert_eq!(WorkerExitType::Decommission.to_string(), "DECOMMISSION");

        let json = serde_json::to_string(&WorkerExitType::Graceful).unwrap();
        assert_eq!(json, "\"GRACEFUL\"");
        let parsed: WorkerExitType = serde_json::from_str("\"IMMEDIATELY\"").unwrap();
        assert_eq!(parsed, WorkerExitType::Immediately);
    }

    #[test]
    fn in_memory_backend_decommissioning_and_exit_tracking() {
        let conf = CelebornConf::new();
        let worker_info = WorkerInfo::new("127.0.0.1", 9091, 9092, 9093, 9094);
        let backend = InMemoryWorkerHttpBackend::new(conf, worker_info);

        assert_eq!(backend.service_name(), SERVICE_WORKER);
        assert!(!backend.is_registered());
        assert!(!backend.is_shutdown());
        assert!(!backend.is_decommissioning());

        // InDecommission without shutdown flag is not considered decommissioning yet.
        backend.set_worker_status(WorkerStatus::from_state(
            pb_worker_status::State::InDecommission,
            1_000,
        ));
        assert!(!backend.is_decommissioning());

        // With shutdown = true, InDecommission and InDecommissionThenIdle report true.
        backend.set_shutdown(true);
        assert!(backend.is_decommissioning());

        backend.set_worker_status(WorkerStatus::from_state(
            pb_worker_status::State::InDecommissionThenIdle,
            2_000,
        ));
        assert!(backend.is_decommissioning());

        backend.set_worker_status(WorkerStatus::from_state(
            pb_worker_status::State::InGraceFul,
            3_000,
        ));
        assert!(!backend.is_decommissioning());

        let msg = backend.exit("DECOMMISSION");
        assert!(msg.contains("Exit worker by DECOMMISSION triggered"));
        assert_eq!(backend.recorded_exit_calls(), vec!["DECOMMISSION"]);
    }
}
