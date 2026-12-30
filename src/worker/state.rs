//! Shared worker runtime state, partition location tracking, and peer health registries.
//!
//! Centralizes the thread-safe state shared across `Worker`, `WorkerStatusManager`,
//! `Controller`, `PushDataHandler`, `FetchHandler`, and the HTTP backend without
//! introducing cyclic strong references.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::{Arc, Weak};

use crate::common::conf::CelebornConf;
use crate::common::dynamic_config::ConfigService;
use crate::fetch::fetch_handler::FetchHandler;
use crate::http::backend::UnavailablePeer;
use crate::metrics::sinks::MetricsSystem;
use crate::metrics::sources::{ResourceConsumptionSource, WorkerSource};
use crate::proto::control_messages::CommitFilesResponse;
use crate::proto::domain::{
    PartitionType, ResourceConsumption, UserIdentifier, WorkerInfo, WorkerPartitionLocationInfo,
    WorkerStatus,
};
use crate::proto::pb::pb_worker_status::State;
use crate::rpc::master_client::MasterClient;
use crate::rpc::rpc_core::RpcCallContext;
use crate::rpc::secret_registry::WorkerSecretRegistryImpl;
use crate::storage::congestion::CongestionController;
use crate::storage::memory::MemoryManager;
use crate::storage::sorter::PartitionFilesSorter;
use crate::storage::storage_manager::StorageManager;
use crate::storage::tier_writer::{PartitionDataWriter, WorkingPartition};
use crate::transport::client::TransportClientFactory;
use dashmap::DashMap;
use parking_lot::{Mutex, RwLock};

use crate::worker::status_manager::{WorkerStatusHooks, WorkerStatusManager};

/// Commit lifecycle status for a `(shuffleKey, epoch)` commit operation.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.CommitInfo` constants.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(i32)]
pub enum CommitStatus {
    #[default]
    NotStarted = 0,
    InProcess = 1,
    Finished = 2,
}

impl CommitStatus {
    pub const COMMIT_NOTSTARTED: i32 = 0;
    pub const COMMIT_INPROCESS: i32 = 1;
    pub const COMMIT_FINISHED: i32 = 2;

    /// Returns the numeric discriminant matching `CommitInfo.COMMIT_*`.
    #[inline]
    pub const fn value(self) -> i32 {
        self as i32
    }

    /// Converts a numeric discriminant into a [`CommitStatus`].
    pub const fn from_i32(value: i32) -> Option<Self> {
        match value {
            0 => Some(Self::NotStarted),
            1 => Some(Self::InProcess),
            2 => Some(Self::Finished),
            _ => None,
        }
    }
}

/// Idempotent commit state cached per `(shuffleKey, epoch)`.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.CommitInfo`.
#[derive(Debug, Clone)]
pub struct CommitInfo {
    pub response: Option<CommitFilesResponse>,
    pub status: CommitStatus,
}

impl CommitInfo {
    /// Creates a new [`CommitInfo`] with the given response and status.
    pub fn new(response: Option<CommitFilesResponse>, status: CommitStatus) -> Self {
        Self { response, status }
    }

    /// Creates a `NotStarted` placeholder entry.
    pub fn not_started() -> Self {
        Self {
            response: None,
            status: CommitStatus::NotStarted,
        }
    }
}

/// Pending `CommitFiles` RPC wait entry tracked by `Controller.checkCommitTimeout`.
pub struct CommitWaitEntry {
    pub start_wait_time_ms: i64,
    pub context: Arc<dyn RpcCallContext>,
}

impl CommitWaitEntry {
    pub fn new(start_wait_time_ms: i64, context: Arc<dyn RpcCallContext>) -> Self {
        Self {
            start_wait_time_ms,
            context,
        }
    }
}

impl fmt::Debug for CommitWaitEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CommitWaitEntry")
            .field("start_wait_time_ms", &self.start_wait_time_ms)
            .field("sender_address", &self.context.sender_address())
            .finish()
    }
}

/// Atomic per-mapper attempt table for a shuffle, mirroring `AtomicIntegerArray`.
///
/// Entries initialized to `-1` indicate that the map task has not yet finished
/// (so late pushes on a removed partition return `HARD_SPLIT` rather than `MAP_ENDED`).
pub struct MapperAttempts {
    attempts: Vec<AtomicI32>,
}

impl fmt::Debug for MapperAttempts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MapperAttempts")
            .field("len", &self.attempts.len())
            .finish()
    }
}

impl MapperAttempts {
    /// Sentinel value indicating a map task has not yet completed.
    pub const UNFINISHED_ATTEMPT: i32 = -1;

    /// Creates a table of `num_mappers` entries initialized to `-1`.
    pub fn new(num_mappers: usize) -> Self {
        let mut attempts = Vec::with_capacity(num_mappers);
        for _ in 0..num_mappers {
            attempts.push(AtomicI32::new(Self::UNFINISHED_ATTEMPT));
        }
        Self { attempts }
    }

    /// Creates a table initialized from `values`.
    pub fn from_slice(values: &[i32]) -> Self {
        let attempts = values.iter().map(|&v| AtomicI32::new(v)).collect();
        Self { attempts }
    }

    /// Number of mappers tracked by this table.
    #[inline]
    pub fn len(&self) -> usize {
        self.attempts.len()
    }

    /// Returns `true` if the table has length 0.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.attempts.is_empty()
    }

    /// Reads the recorded attempt ID for `map_id`, returning `None` if out of bounds.
    #[inline]
    pub fn get(&self, map_id: usize) -> Option<i32> {
        self.attempts.get(map_id).map(|a| a.load(Ordering::Acquire))
    }

    /// Unconditionally sets `map_id`'s attempt ID, returning `false` if out of bounds.
    #[inline]
    pub fn set(&self, map_id: usize, attempt_id: i32) -> bool {
        if let Some(slot) = self.attempts.get(map_id) {
            slot.store(attempt_id, Ordering::Release);
            true
        } else {
            false
        }
    }

    /// Atomically transitions `map_id` from `-1` (`UNFINISHED_ATTEMPT`) to `attempt_id`.
    ///
    /// Returns `Ok(())` on success, `Err(Some(existing))` if already set, or `Err(None)` if
    /// `map_id` is out of bounds.
    pub fn compare_exchange_unset(
        &self,
        map_id: usize,
        attempt_id: i32,
    ) -> Result<(), Option<i32>> {
        let Some(slot) = self.attempts.get(map_id) else {
            return Err(None);
        };
        slot.compare_exchange(
            Self::UNFINISHED_ATTEMPT,
            attempt_id,
            Ordering::AcqRel,
            Ordering::Acquire,
        )
        .map(|_| ())
        .map_err(Some)
    }

    /// Merges incoming `map_attempts` into this table using `Controller`'s semantics:
    /// any non-`-1` attempt fills a currently `-1` entry without overwriting already-completed
    /// mappers.
    pub fn merge_from_slice(&self, incoming: &[i32]) {
        for (idx, &attempt) in incoming.iter().enumerate() {
            if attempt != Self::UNFINISHED_ATTEMPT {
                let _ = self.compare_exchange_unset(idx, attempt);
            }
        }
    }

    /// Returns a point-in-time snapshot of all mapper attempts.
    pub fn snapshot(&self) -> Vec<i32> {
        self.attempts
            .iter()
            .map(|a| a.load(Ordering::Acquire))
            .collect()
    }
}

/// Type alias for per-shuffle commit info map (`epoch -> Mutex<CommitInfo>`).
pub type EpochCommitInfoMap = DashMap<i64, Arc<Mutex<CommitInfo>>>;

/// Type alias for per-shuffle commit timeout map (`epoch -> CommitWaitEntry`).
pub type EpochCommitWaitMap = DashMap<i64, CommitWaitEntry>;

/// Thread-safe registry mapping `(shuffleKey, partitionUniqueId)` to active [`WorkingPartition`]
/// instances (pairing [`crate::proto::domain::PartitionLocation`] with its live
/// [`PartitionDataWriter`]) for both primary and replica partitions.
///
/// Shared between `Controller` (slot reservation, commit, destroy), `PushDataHandler`
/// (reduce/map push and replication), and `Worker` (expired shuffle cleanup).
///
/// When created via [`WorkingPartitionRegistry::synced`], all inserts and removals are mirrored
/// into [`WorkerPartitionLocationInfo`] so standalone `PushDataHandler` setups stay consistent.
pub struct WorkingPartitionRegistry {
    primary: DashMap<String, DashMap<String, WorkingPartition>>,
    replica: DashMap<String, DashMap<String, WorkingPartition>>,
    location_info: Option<Arc<WorkerPartitionLocationInfo>>,
}

impl Default for WorkingPartitionRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for WorkingPartitionRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkingPartitionRegistry")
            .field("primary_shuffles", &self.primary.len())
            .field("replica_shuffles", &self.replica.len())
            .field("synced_location_info", &self.location_info.is_some())
            .finish()
    }
}

impl WorkingPartitionRegistry {
    /// Creates a standalone [`WorkingPartitionRegistry`] without `WorkerPartitionLocationInfo`
    /// mirroring.
    pub fn new() -> Self {
        Self {
            primary: DashMap::new(),
            replica: DashMap::new(),
            location_info: None,
        }
    }

    /// Creates a [`WorkingPartitionRegistry`] that keeps `location_info` synchronized on every
    /// mutation and honors removals performed directly on `location_info` (e.g., via
    /// [`WorkerState::cleanup_shuffle_state`]).
    pub fn synced(location_info: Arc<WorkerPartitionLocationInfo>) -> Self {
        Self {
            primary: DashMap::new(),
            replica: DashMap::new(),
            location_info: Some(location_info),
        }
    }

    /// Inserts a primary [`WorkingPartition`] using `putIfAbsent` semantics.
    pub fn add_primary(&self, shuffle_key: &str, partition: WorkingPartition) {
        let loc = partition.partition_location().clone();
        let uid = loc.unique_id();
        self.primary
            .entry(shuffle_key.to_string())
            .or_default()
            .entry(uid)
            .or_insert(partition);
        if let Some(ref info) = self.location_info {
            info.add_primary_partitions(shuffle_key, [loc]);
        }
    }

    /// Inserts multiple primary [`WorkingPartition`]s using `putIfAbsent` semantics.
    pub fn add_primary_partitions<I>(&self, shuffle_key: &str, partitions: I)
    where
        I: IntoIterator<Item = WorkingPartition>,
    {
        let mut iter = partitions.into_iter().peekable();
        if iter.peek().is_none() {
            return;
        }
        let mut locs = Vec::new();
        {
            let map = self.primary.entry(shuffle_key.to_string()).or_default();
            for partition in iter {
                let loc = partition.partition_location().clone();
                let uid = loc.unique_id();
                map.entry(uid).or_insert(partition);
                locs.push(loc);
            }
        }
        if !locs.is_empty() {
            if let Some(ref info) = self.location_info {
                info.add_primary_partitions(shuffle_key, locs);
            }
        }
    }

    /// Inserts a replica [`WorkingPartition`] using `putIfAbsent` semantics.
    pub fn add_replica(&self, shuffle_key: &str, partition: WorkingPartition) {
        let loc = partition.partition_location().clone();
        let uid = loc.unique_id();
        self.replica
            .entry(shuffle_key.to_string())
            .or_default()
            .entry(uid)
            .or_insert(partition);
        if let Some(ref info) = self.location_info {
            info.add_replica_partitions(shuffle_key, [loc]);
        }
    }

    /// Inserts multiple replica [`WorkingPartition`]s using `putIfAbsent` semantics.
    pub fn add_replica_partitions<I>(&self, shuffle_key: &str, partitions: I)
    where
        I: IntoIterator<Item = WorkingPartition>,
    {
        let mut iter = partitions.into_iter().peekable();
        if iter.peek().is_none() {
            return;
        }
        let mut locs = Vec::new();
        {
            let map = self.replica.entry(shuffle_key.to_string()).or_default();
            for partition in iter {
                let loc = partition.partition_location().clone();
                let uid = loc.unique_id();
                map.entry(uid).or_insert(partition);
                locs.push(loc);
            }
        }
        if !locs.is_empty() {
            if let Some(ref info) = self.location_info {
                info.add_replica_partitions(shuffle_key, locs);
            }
        }
    }

    /// Looks up a single primary [`WorkingPartition`].
    pub fn get_primary(&self, shuffle_key: &str, unique_id: &str) -> Option<WorkingPartition> {
        if let Some(ref info) = self.location_info {
            if info.get_primary_location(shuffle_key, unique_id).is_none() {
                if let Some(map) = self.primary.get(shuffle_key) {
                    map.remove(unique_id);
                }
                return None;
            }
        }
        self.primary
            .get(shuffle_key)
            .and_then(|map| map.get(unique_id).map(|entry| entry.value().clone()))
    }

    /// Looks up a single replica [`WorkingPartition`].
    pub fn get_replica(&self, shuffle_key: &str, unique_id: &str) -> Option<WorkingPartition> {
        if let Some(ref info) = self.location_info {
            if info.get_replica_location(shuffle_key, unique_id).is_none() {
                if let Some(map) = self.replica.get(shuffle_key) {
                    map.remove(unique_id);
                }
                return None;
            }
        }
        self.replica
            .get(shuffle_key)
            .and_then(|map| map.get(unique_id).map(|entry| entry.value().clone()))
    }

    /// Looks up the active primary [`PartitionDataWriter`] by `(shuffle_key, unique_id)`.
    pub fn get_primary_writer(
        &self,
        shuffle_key: &str,
        unique_id: &str,
    ) -> Option<Arc<PartitionDataWriter>> {
        self.get_primary(shuffle_key, unique_id)
            .map(|wp| Arc::clone(wp.file_writer()))
    }

    /// Looks up the active replica [`PartitionDataWriter`] by `(shuffle_key, unique_id)`.
    pub fn get_replica_writer(
        &self,
        shuffle_key: &str,
        unique_id: &str,
    ) -> Option<Arc<PartitionDataWriter>> {
        self.get_replica(shuffle_key, unique_id)
            .map(|wp| Arc::clone(wp.file_writer()))
    }

    /// Looks up a batch of primary [`WorkingPartition`]s preserving input order.
    pub fn get_primaries(
        &self,
        shuffle_key: &str,
        unique_ids: &[String],
    ) -> Vec<(String, Option<WorkingPartition>)> {
        unique_ids
            .iter()
            .map(|uid| (uid.clone(), self.get_primary(shuffle_key, uid)))
            .collect()
    }

    /// Looks up a batch of replica [`WorkingPartition`]s preserving input order.
    pub fn get_replicas(
        &self,
        shuffle_key: &str,
        unique_ids: &[String],
    ) -> Vec<(String, Option<WorkingPartition>)> {
        unique_ids
            .iter()
            .map(|uid| (uid.clone(), self.get_replica(shuffle_key, uid)))
            .collect()
    }

    /// Removes and returns a single primary [`WorkingPartition`].
    pub fn remove_primary(&self, shuffle_key: &str, unique_id: &str) -> Option<WorkingPartition> {
        if let Some(ref info) = self.location_info {
            info.remove_primary_partitions(shuffle_key, &[unique_id]);
        }
        self.primary
            .get(shuffle_key)
            .and_then(|map| map.remove(unique_id).map(|(_, wp)| wp))
    }

    /// Removes and returns a single replica [`WorkingPartition`].
    pub fn remove_replica(&self, shuffle_key: &str, unique_id: &str) -> Option<WorkingPartition> {
        if let Some(ref info) = self.location_info {
            info.remove_replica_partitions(shuffle_key, &[unique_id]);
        }
        self.replica
            .get(shuffle_key)
            .and_then(|map| map.remove(unique_id).map(|(_, wp)| wp))
    }

    /// Removes and returns all matching primary [`WorkingPartition`]s for `unique_ids`.
    pub fn remove_primary_partitions<S: AsRef<str>>(
        &self,
        shuffle_key: &str,
        unique_ids: &[S],
    ) -> Vec<WorkingPartition> {
        if let Some(ref info) = self.location_info {
            info.remove_primary_partitions(shuffle_key, unique_ids);
        }
        let Some(map) = self.primary.get(shuffle_key) else {
            return Vec::new();
        };
        unique_ids
            .iter()
            .filter_map(|uid| map.remove(uid.as_ref()).map(|(_, wp)| wp))
            .collect()
    }

    /// Removes and returns all matching replica [`WorkingPartition`]s for `unique_ids`.
    pub fn remove_replica_partitions<S: AsRef<str>>(
        &self,
        shuffle_key: &str,
        unique_ids: &[S],
    ) -> Vec<WorkingPartition> {
        if let Some(ref info) = self.location_info {
            info.remove_replica_partitions(shuffle_key, unique_ids);
        }
        let Some(map) = self.replica.get(shuffle_key) else {
            return Vec::new();
        };
        unique_ids
            .iter()
            .filter_map(|uid| map.remove(uid.as_ref()).map(|(_, wp)| wp))
            .collect()
    }

    /// Removes all primary and replica [`WorkingPartition`]s for `shuffle_key`.
    pub fn remove_shuffle(
        &self,
        shuffle_key: &str,
    ) -> (Vec<WorkingPartition>, Vec<WorkingPartition>) {
        if let Some(ref info) = self.location_info {
            info.remove_shuffle(shuffle_key);
        }
        let primaries = self
            .primary
            .remove(shuffle_key)
            .map(|(_, map)| map.into_iter().map(|(_, wp)| wp).collect())
            .unwrap_or_default();
        let replicas = self
            .replica
            .remove(shuffle_key)
            .map(|(_, map)| map.into_iter().map(|(_, wp)| wp).collect())
            .unwrap_or_default();
        (primaries, replicas)
    }

    /// Returns `true` if `shuffle_key` has any registered primary or replica working partitions.
    pub fn contains_shuffle(&self, shuffle_key: &str) -> bool {
        self.primary.get(shuffle_key).is_some_and(|m| !m.is_empty())
            || self.replica.get(shuffle_key).is_some_and(|m| !m.is_empty())
    }

    /// Returns the union of shuffle keys across primary and replica tables.
    pub fn shuffle_key_set(&self) -> HashSet<String> {
        let mut keys = HashSet::new();
        for entry in &self.primary {
            if !entry.value().is_empty() {
                keys.insert(entry.key().clone());
            }
        }
        for entry in &self.replica {
            if !entry.value().is_empty() {
                keys.insert(entry.key().clone());
            }
        }
        keys
    }

    /// Returns `true` if no primary or replica entries remain.
    pub fn is_empty(&self) -> bool {
        self.primary.iter().all(|e| e.value().is_empty())
            && self.replica.iter().all(|e| e.value().is_empty())
    }

    /// Clears all entries from both primary and replica tables.
    pub fn clear(&self) {
        self.primary.clear();
        self.replica.clear();
    }
}

/// Default [`WorkerStatusHooks`] backed by a [`Weak<WorkerState>`] so `WorkerStatusManager`
/// observes attached `StorageManager::shuffle_key_set()` without creating an `Arc` cycle.
struct StateBackedStatusHooks {
    state: Weak<WorkerState>,
}

impl WorkerStatusHooks for StateBackedStatusHooks {
    fn is_shuffle_key_set_empty(&self) -> bool {
        self.state
            .upgrade()
            .and_then(|state| state.storage_manager())
            .is_none_or(|sm| sm.shuffle_key_set().is_empty())
    }
}

/// Shared worker runtime state accessed across `Worker`, `WorkerStatusManager`,
/// `Controller`, `PushDataHandler`, `FetchHandler`, and HTTP handlers.
pub struct WorkerState {
    conf: CelebornConf,
    worker_info: Arc<RwLock<WorkerInfo>>,
    network_location: String,
    worker_ref: RwLock<Option<String>>,

    registered: Arc<AtomicBool>,
    shutdown: Arc<AtomicBool>,
    stopped: Arc<AtomicBool>,

    partition_location_info: Arc<WorkerPartitionLocationInfo>,
    shuffle_partition_type: DashMap<String, PartitionType>,
    shuffle_push_data_timeout: DashMap<String, i64>,
    shuffle_mapper_attempts: DashMap<String, Arc<MapperAttempts>>,
    shuffle_commit_infos: DashMap<String, Arc<EpochCommitInfoMap>>,
    shuffle_commit_time: DashMap<String, Arc<EpochCommitWaitMap>>,
    unavailable_peers: DashMap<WorkerInfo, i64>,
    top_application_user_identifiers: DashMap<String, UserIdentifier>,

    status_manager: Arc<WorkerStatusManager>,

    // Subsystems attached as Worker initializes (optional for isolated unit testing).
    storage_manager: RwLock<Option<Arc<StorageManager>>>,
    memory_manager: RwLock<Option<Arc<MemoryManager>>>,
    partitions_sorter: RwLock<Option<Arc<PartitionFilesSorter>>>,
    congestion_controller: RwLock<Option<Arc<CongestionController>>>,
    fetch_handler: RwLock<Option<Arc<FetchHandler>>>,
    replicate_client_factory: RwLock<Option<Arc<TransportClientFactory>>>,
    secret_registry: RwLock<Option<Arc<WorkerSecretRegistryImpl>>>,
    master_client: RwLock<Option<Arc<MasterClient>>>,
    worker_source: RwLock<Option<Arc<WorkerSource>>>,
    resource_consumption_source: RwLock<Option<Arc<ResourceConsumptionSource>>>,
    metrics_system: RwLock<Option<Arc<MetricsSystem>>>,
    config_service: RwLock<Option<Arc<dyn ConfigService>>>,
}

impl fmt::Debug for WorkerState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let info = self.worker_info.read();
        f.debug_struct("WorkerState")
            .field("worker_unique_id", &info.to_unique_id())
            .field("network_location", &self.network_location)
            .field("registered", &self.is_registered())
            .field("shutdown", &self.is_shutdown())
            .field("stopped", &self.is_stopped())
            .field(
                "worker_status",
                &self.status_manager.current_worker_status(),
            )
            .field("tracked_shuffles", &self.shuffle_partition_type.len())
            .field("unavailable_peers", &self.unavailable_peers.len())
            .finish()
    }
}

impl WorkerState {
    /// Creates a new shared [`WorkerState`] with a bound [`WorkerStatusManager`].
    pub fn new(conf: CelebornConf, worker_info: WorkerInfo) -> Arc<Self> {
        let status_manager = Arc::new(WorkerStatusManager::new(&conf));
        Self::with_status_manager(conf, worker_info, status_manager)
    }

    /// Creates a new shared [`WorkerState`] using a pre-constructed [`WorkerStatusManager`].
    pub fn with_status_manager(
        conf: CelebornConf,
        mut worker_info: WorkerInfo,
        status_manager: Arc<WorkerStatusManager>,
    ) -> Arc<Self> {
        let network_location = worker_info.network_location.clone();
        worker_info.worker_status = status_manager.current_worker_status();

        let worker_info = Arc::new(RwLock::new(worker_info));
        let shutdown = Arc::new(AtomicBool::new(false));
        status_manager.bind_worker_state(Arc::clone(&shutdown), Arc::clone(&worker_info));

        let state = Arc::new(Self {
            conf,
            worker_info,
            network_location,
            worker_ref: RwLock::new(None),
            registered: Arc::new(AtomicBool::new(false)),
            shutdown,
            stopped: Arc::new(AtomicBool::new(false)),
            partition_location_info: Arc::new(WorkerPartitionLocationInfo::new()),
            shuffle_partition_type: DashMap::new(),
            shuffle_push_data_timeout: DashMap::new(),
            shuffle_mapper_attempts: DashMap::new(),
            shuffle_commit_infos: DashMap::new(),
            shuffle_commit_time: DashMap::new(),
            unavailable_peers: DashMap::new(),
            top_application_user_identifiers: DashMap::new(),
            status_manager,
            storage_manager: RwLock::new(None),
            memory_manager: RwLock::new(None),
            partitions_sorter: RwLock::new(None),
            congestion_controller: RwLock::new(None),
            fetch_handler: RwLock::new(None),
            replicate_client_factory: RwLock::new(None),
            secret_registry: RwLock::new(None),
            master_client: RwLock::new(None),
            worker_source: RwLock::new(None),
            resource_consumption_source: RwLock::new(None),
            metrics_system: RwLock::new(None),
            config_service: RwLock::new(None),
        });

        state
            .status_manager
            .set_hooks(Arc::new(StateBackedStatusHooks {
                state: Arc::downgrade(&state),
            }));

        state
    }

    // -----------------------------------------------------------------------
    // Configuration, identity, and lifecycle flags
    // -----------------------------------------------------------------------

    /// Returns a reference to the worker's [`CelebornConf`].
    #[inline]
    pub fn conf(&self) -> &CelebornConf {
        &self.conf
    }

    /// Returns the shared [`WorkerInfo`] lock.
    #[inline]
    pub fn worker_info_lock(&self) -> &Arc<RwLock<WorkerInfo>> {
        &self.worker_info
    }

    /// Returns a cloned snapshot of [`WorkerInfo`].
    pub fn worker_info_snapshot(&self) -> WorkerInfo {
        self.worker_info.read().clone()
    }

    /// Executes a read-only closure with `&WorkerInfo`.
    pub fn with_worker_info<R>(&self, f: impl FnOnce(&WorkerInfo) -> R) -> R {
        let guard = self.worker_info.read();
        f(&guard)
    }

    /// Executes a mutable closure with `&mut WorkerInfo`.
    pub fn with_worker_info_mut<R>(&self, f: impl FnOnce(&mut WorkerInfo) -> R) -> R {
        let mut guard = self.worker_info.write();
        f(&mut guard)
    }

    /// Updates `worker_info.worker_status`.
    pub fn update_worker_status(&self, status: WorkerStatus) {
        self.worker_info.write().worker_status = status;
    }

    /// Returns the resolved rack/network location string.
    #[inline]
    pub fn network_location(&self) -> &str {
        &self.network_location
    }

    /// Returns the worker's advertised RPC endpoint ref string, if initialized.
    pub fn worker_ref(&self) -> Option<String> {
        self.worker_ref.read().clone()
    }

    /// Sets the worker's advertised RPC endpoint ref string.
    pub fn set_worker_ref(&self, worker_ref: Option<String>) {
        *self.worker_ref.write() = worker_ref;
    }

    /// Returns the shared `registered` flag handle.
    #[inline]
    pub fn registered_flag(&self) -> &Arc<AtomicBool> {
        &self.registered
    }

    /// Returns `true` if this worker has registered with the Master.
    #[inline]
    pub fn is_registered(&self) -> bool {
        self.registered.load(Ordering::Acquire)
    }

    /// Updates the `registered` flag.
    #[inline]
    pub fn set_registered(&self, value: bool) {
        self.registered.store(value, Ordering::SeqCst);
    }

    /// Returns the shared `shutdown` flag handle.
    #[inline]
    pub fn shutdown_flag(&self) -> &Arc<AtomicBool> {
        &self.shutdown
    }

    /// Returns `true` if this worker has entered shutdown or decommission.
    #[inline]
    pub fn is_shutdown(&self) -> bool {
        self.shutdown.load(Ordering::Acquire)
    }

    /// Updates the `shutdown` flag.
    #[inline]
    pub fn set_shutdown(&self, value: bool) {
        self.shutdown.store(value, Ordering::SeqCst);
    }

    /// Returns `true` if [`Worker::stop`] has already completed.
    #[inline]
    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }

    /// Atomically marks the worker as stopped, returning `true` if it was NOT previously stopped.
    #[inline]
    pub fn try_mark_stopped(&self) -> bool {
        !self.stopped.swap(true, Ordering::SeqCst)
    }

    /// Returns `true` if the worker is currently decommissioning
    /// (`shutdown && (state == InDecommission || state == InDecommissionThenIdle)`).
    pub fn is_decommissioning(&self) -> bool {
        self.is_shutdown()
            && matches!(
                self.status_manager.get_worker_state(),
                State::InDecommission | State::InDecommissionThenIdle
            )
    }

    /// Returns the [`WorkerStatusManager`] managing this worker's lifecycle state machine.
    #[inline]
    pub fn status_manager(&self) -> &Arc<WorkerStatusManager> {
        &self.status_manager
    }

    // -----------------------------------------------------------------------
    // Partition locations, shuffle registries, and commit tracking
    // -----------------------------------------------------------------------

    /// Returns the active [`WorkerPartitionLocationInfo`] table.
    #[inline]
    pub fn partition_location_info(&self) -> &Arc<WorkerPartitionLocationInfo> {
        &self.partition_location_info
    }

    /// Returns the map of `shuffleKey -> PartitionType`.
    #[inline]
    pub fn shuffle_partition_type(&self) -> &DashMap<String, PartitionType> {
        &self.shuffle_partition_type
    }

    /// Looks up the [`PartitionType`] for `shuffle_key`, defaulting to [`PartitionType::Reduce`].
    pub fn partition_type_or_default(&self, shuffle_key: &str) -> PartitionType {
        self.shuffle_partition_type
            .get(shuffle_key)
            .map(|entry| *entry.value())
            .unwrap_or(PartitionType::Reduce)
    }

    /// Returns the map of `shuffleKey -> pushDataTimeoutMs`.
    #[inline]
    pub fn shuffle_push_data_timeout(&self) -> &DashMap<String, i64> {
        &self.shuffle_push_data_timeout
    }

    /// Returns the push-data timeout (ms) for `shuffle_key`, falling back to `default_ms`.
    pub fn push_data_timeout_ms(&self, shuffle_key: &str, default_ms: i64) -> i64 {
        self.shuffle_push_data_timeout
            .get(shuffle_key)
            .map(|entry| *entry.value())
            .unwrap_or(default_ms)
    }

    /// Returns the map of `shuffleKey -> MapperAttempts`.
    #[inline]
    pub fn shuffle_mapper_attempts(&self) -> &DashMap<String, Arc<MapperAttempts>> {
        &self.shuffle_mapper_attempts
    }

    /// Returns the map of `shuffleKey -> (epoch -> Mutex<CommitInfo>)`.
    #[inline]
    pub fn shuffle_commit_infos(&self) -> &DashMap<String, Arc<EpochCommitInfoMap>> {
        &self.shuffle_commit_infos
    }

    /// Returns the map of `shuffleKey -> (epoch -> CommitWaitEntry)`.
    #[inline]
    pub fn shuffle_commit_time(&self) -> &DashMap<String, Arc<EpochCommitWaitMap>> {
        &self.shuffle_commit_time
    }

    /// Returns the top-application resource consumption tracking map (`appId -> UserIdentifier`).
    #[inline]
    pub fn top_application_user_identifiers(&self) -> &DashMap<String, UserIdentifier> {
        &self.top_application_user_identifiers
    }

    /// Allocates per-disk slots in [`WorkerInfo`] for `shuffle_key`.
    pub fn allocate_slots(&self, shuffle_key: &str, slots_per_disk: &HashMap<String, i32>) {
        self.worker_info
            .write()
            .allocate_slots(shuffle_key, slots_per_disk);
    }

    /// Releases per-disk slots in [`WorkerInfo`] for `shuffle_key`.
    pub fn release_slots(&self, shuffle_key: &str, slots_per_disk: &HashMap<String, i32>) {
        self.worker_info
            .write()
            .release_slots(shuffle_key, slots_per_disk);
    }

    /// Releases all slots in [`WorkerInfo`] for `shuffle_key`.
    pub fn release_all_slots_for_shuffle(&self, shuffle_key: &str) {
        self.worker_info
            .write()
            .release_all_slots_for_shuffle(shuffle_key);
    }

    /// Updates user resource consumption in [`WorkerInfo`] and returns the merged snapshot.
    pub fn update_user_resource_consumption(
        &self,
        snapshot: HashMap<UserIdentifier, ResourceConsumption>,
    ) -> HashMap<UserIdentifier, ResourceConsumption> {
        self.worker_info
            .write()
            .update_then_get_user_resource_consumption(snapshot)
    }

    /// Removes all in-memory state associated with an expired `shuffle_key`, mirroring
    /// the per-shuffle cleanup block in `Worker.cleanup`.
    pub fn cleanup_shuffle_state(&self, shuffle_key: &str) {
        self.partition_location_info.remove_shuffle(shuffle_key);
        self.shuffle_partition_type.remove(shuffle_key);
        self.shuffle_push_data_timeout.remove(shuffle_key);
        self.shuffle_mapper_attempts.remove(shuffle_key);
        self.shuffle_commit_infos.remove(shuffle_key);
        self.shuffle_commit_time.remove(shuffle_key);
        self.worker_info
            .write()
            .release_all_slots_for_shuffle(shuffle_key);
    }

    /// Returns the union of active shuffle keys in [`WorkerPartitionLocationInfo`] and the
    /// attached [`StorageManager`], matching `Worker.heartbeatToMaster`.
    pub fn active_shuffle_keys(&self) -> HashSet<String> {
        let mut keys = self.partition_location_info.shuffle_key_set();
        if let Some(sm) = self.storage_manager() {
            keys.extend(sm.shuffle_key_set());
        }
        keys
    }

    /// Returns the shuffle key set reported by the attached [`StorageManager`], or an empty
    /// set if no `StorageManager` is attached yet.
    pub fn storage_shuffle_key_set(&self) -> HashSet<String> {
        self.storage_manager()
            .map(|sm| sm.shuffle_key_set())
            .unwrap_or_default()
    }

    /// Returns the count of unreleased partition locations across primary and replica tables
    /// (zero when not shutting down), matching `WorkerSource.UNRELEASED_PARTITION_LOCATION_COUNT`.
    pub fn unreleased_partition_location_count(&self) -> usize {
        if !self.is_shutdown() {
            return 0;
        }
        let primary_count: usize = self
            .partition_location_info
            .primary_locations_snapshot()
            .values()
            .map(HashMap::len)
            .sum();
        let replica_count: usize = self
            .partition_location_info
            .replica_locations_snapshot()
            .values()
            .map(HashMap::len)
            .sum();
        primary_count + replica_count
    }

    // -----------------------------------------------------------------------
    // Unavailable peer health registry
    // -----------------------------------------------------------------------

    /// Returns the raw map of `WorkerInfo -> last_timeout_epoch_ms`.
    #[inline]
    pub fn unavailable_peers(&self) -> &DashMap<WorkerInfo, i64> {
        &self.unavailable_peers
    }

    /// Marks `peer` as unavailable at `timestamp_ms`.
    pub fn mark_peer_unavailable(&self, peer: WorkerInfo, timestamp_ms: i64) {
        self.unavailable_peers.insert(peer, timestamp_ms);
    }

    /// Returns `true` if any peer is currently recorded in the unavailable-peers registry.
    #[inline]
    pub fn has_unavailable_peers(&self) -> bool {
        !self.unavailable_peers.is_empty()
    }

    /// Returns `true` if `peer` is currently recorded in the unavailable-peers registry.
    pub fn is_peer_unavailable(&self, peer: &WorkerInfo) -> bool {
        self.unavailable_peers.contains_key(peer)
    }

    /// Removes `peer` from the unavailable-peers registry.
    pub fn remove_unavailable_peer(&self, peer: &WorkerInfo) -> Option<(WorkerInfo, i64)> {
        self.unavailable_peers.remove(peer)
    }

    /// Evicts peers whose recorded timeout timestamp is older than `fast_fail_duration_ms`
    /// relative to `now_ms` (`now_ms - timestamp_ms > fast_fail_duration_ms`).
    ///
    /// Returns the number of evicted peers.
    pub fn evict_expired_unavailable_peers(
        &self,
        now_ms: i64,
        fast_fail_duration_ms: i64,
    ) -> usize {
        let expired: Vec<WorkerInfo> = self
            .unavailable_peers
            .iter()
            .filter(|entry| now_ms.saturating_sub(*entry.value()) > fast_fail_duration_ms)
            .map(|entry| entry.key().clone())
            .collect();
        let mut removed = 0;
        for peer in expired {
            if self.unavailable_peers.remove(&peer).is_some() {
                removed += 1;
            }
        }
        removed
    }

    /// Returns a snapshot of all currently unavailable peers for HTTP reporting.
    pub fn unavailable_peers_snapshot(&self) -> Vec<UnavailablePeer> {
        let mut peers: Vec<UnavailablePeer> = self
            .unavailable_peers
            .iter()
            .map(|entry| UnavailablePeer::new(entry.key().clone(), *entry.value()))
            .collect();
        peers.sort_by_key(|a| a.worker.to_unique_id());
        peers
    }

    // -----------------------------------------------------------------------
    // Attachable worker subsystems
    // -----------------------------------------------------------------------

    pub fn set_storage_manager(&self, storage_manager: Arc<StorageManager>) {
        *self.storage_manager.write() = Some(storage_manager);
    }

    pub fn storage_manager(&self) -> Option<Arc<StorageManager>> {
        self.storage_manager.read().clone()
    }

    pub fn set_memory_manager(&self, memory_manager: Arc<MemoryManager>) {
        *self.memory_manager.write() = Some(memory_manager);
    }

    pub fn memory_manager(&self) -> Option<Arc<MemoryManager>> {
        self.memory_manager.read().clone()
    }

    pub fn set_partitions_sorter(&self, partitions_sorter: Arc<PartitionFilesSorter>) {
        *self.partitions_sorter.write() = Some(partitions_sorter);
    }

    pub fn partitions_sorter(&self) -> Option<Arc<PartitionFilesSorter>> {
        self.partitions_sorter.read().clone()
    }

    pub fn set_congestion_controller(&self, congestion_controller: Arc<CongestionController>) {
        *self.congestion_controller.write() = Some(congestion_controller);
    }

    pub fn congestion_controller(&self) -> Option<Arc<CongestionController>> {
        self.congestion_controller.read().clone()
    }

    pub fn set_fetch_handler(&self, fetch_handler: Arc<FetchHandler>) {
        *self.fetch_handler.write() = Some(fetch_handler);
    }

    pub fn fetch_handler(&self) -> Option<Arc<FetchHandler>> {
        self.fetch_handler.read().clone()
    }

    pub fn set_replicate_client_factory(&self, factory: Arc<TransportClientFactory>) {
        *self.replicate_client_factory.write() = Some(factory);
    }

    pub fn replicate_client_factory(&self) -> Option<Arc<TransportClientFactory>> {
        self.replicate_client_factory.read().clone()
    }

    pub fn set_secret_registry(&self, secret_registry: Arc<WorkerSecretRegistryImpl>) {
        *self.secret_registry.write() = Some(secret_registry);
    }

    pub fn secret_registry(&self) -> Option<Arc<WorkerSecretRegistryImpl>> {
        self.secret_registry.read().clone()
    }

    pub fn set_master_client(&self, master_client: Arc<MasterClient>) {
        *self.master_client.write() = Some(master_client);
    }

    pub fn master_client(&self) -> Option<Arc<MasterClient>> {
        self.master_client.read().clone()
    }

    pub fn set_worker_source(&self, worker_source: Arc<WorkerSource>) {
        *self.worker_source.write() = Some(worker_source);
    }

    pub fn worker_source(&self) -> Option<Arc<WorkerSource>> {
        self.worker_source.read().clone()
    }

    pub fn set_resource_consumption_source(&self, source: Arc<ResourceConsumptionSource>) {
        *self.resource_consumption_source.write() = Some(source);
    }

    pub fn resource_consumption_source(&self) -> Option<Arc<ResourceConsumptionSource>> {
        self.resource_consumption_source.read().clone()
    }

    pub fn set_metrics_system(&self, metrics_system: Arc<MetricsSystem>) {
        *self.metrics_system.write() = Some(metrics_system);
    }

    pub fn metrics_system(&self) -> Option<Arc<MetricsSystem>> {
        self.metrics_system.read().clone()
    }

    pub fn set_config_service(&self, config_service: Arc<dyn ConfigService>) {
        *self.config_service.write() = Some(config_service);
    }

    pub fn config_service(&self) -> Option<Arc<dyn ConfigService>> {
        self.config_service.read().clone()
    }
}

#[cfg(test)]
mod tests {
    use crate::proto::domain::{DiskInfo, PartitionLocation, PartitionMode, StatusCode};
    use crate::proto::pb::WorkerEventType;

    use super::*;

    fn test_worker_info() -> WorkerInfo {
        let mut disks = HashMap::new();
        disks.insert(
            "/mnt/disk1".to_string(),
            DiskInfo::new("/mnt/disk1", 1024 * 1024, 0, 0, 0),
        );
        WorkerInfo::with_details(
            "127.0.0.1",
            9091,
            9092,
            9093,
            9094,
            9095,
            disks,
            HashMap::new(),
        )
    }

    #[test]
    fn worker_state_binds_status_manager_without_arc_cycles() {
        let state = WorkerState::new(CelebornConf::new(), test_worker_info());
        let weak = Arc::downgrade(&state);

        assert!(!state.is_registered());
        assert!(!state.is_shutdown());
        assert!(!state.is_stopped());
        assert!(!state.is_decommissioning());
        assert_eq!(state.status_manager().get_worker_state(), State::Normal);
        assert_eq!(
            state.worker_info_snapshot().worker_status.state(),
            Some(State::Normal)
        );

        state.set_registered(true);
        assert!(state.is_registered());
        assert!(state.try_mark_stopped());
        assert!(!state.try_mark_stopped());
        assert!(state.is_stopped());

        // DecommissionThenIdle with no attached storage manager sees empty shuffle set -> Idle.
        state
            .status_manager()
            .do_transition(WorkerEventType::DecommissionThenIdle);
        assert!(state.is_shutdown());
        assert_eq!(state.status_manager().get_worker_state(), State::Idle);
        assert_eq!(
            state.worker_info_snapshot().worker_status.state(),
            Some(State::Idle)
        );

        drop(state);
        assert!(
            weak.upgrade().is_none(),
            "WorkerState must not leak via reference cycles"
        );
    }

    #[test]
    fn mapper_attempts_semantics_and_bounds_safety() {
        let attempts = MapperAttempts::new(4);
        assert_eq!(attempts.len(), 4);
        assert!(!attempts.is_empty());
        assert_eq!(attempts.snapshot(), vec![-1, -1, -1, -1]);
        assert_eq!(attempts.get(10), None);
        assert!(!attempts.set(10, 1));

        assert_eq!(attempts.compare_exchange_unset(1, 0), Ok(()));
        assert_eq!(attempts.compare_exchange_unset(1, 2), Err(Some(0)));
        assert_eq!(attempts.compare_exchange_unset(10, 0), Err(None));

        attempts.merge_from_slice(&[-1, 5, 3, -1, 9]);
        // Index 1 stays 0 (already completed); index 2 becomes 3; index 0 & 3 remain -1.
        assert_eq!(attempts.snapshot(), vec![-1, 0, 3, -1]);
    }

    #[test]
    fn commit_info_and_commit_status_round_trip() {
        assert_eq!(CommitStatus::NotStarted.value(), 0);
        assert_eq!(CommitStatus::InProcess.value(), 1);
        assert_eq!(CommitStatus::Finished.value(), 2);
        assert_eq!(CommitStatus::from_i32(0), Some(CommitStatus::NotStarted));
        assert_eq!(CommitStatus::from_i32(1), Some(CommitStatus::InProcess));
        assert_eq!(CommitStatus::from_i32(2), Some(CommitStatus::Finished));
        assert_eq!(CommitStatus::from_i32(99), None);

        let info = CommitInfo::not_started();
        assert_eq!(info.status, CommitStatus::NotStarted);
        assert!(info.response.is_none());

        let resp = CommitFilesResponse {
            status: StatusCode::Success,
            committed_primary_ids: Vec::new(),
            committed_replica_ids: Vec::new(),
            failed_primary_ids: Vec::new(),
            failed_replica_ids: Vec::new(),
            committed_primary_storage_infos: HashMap::new(),
            committed_replica_storage_infos: HashMap::new(),
            committed_map_id_bitmap: HashMap::new(),
            total_written: 0,
            file_count: 0,
        };
        let finished = CommitInfo::new(Some(resp), CommitStatus::Finished);
        assert_eq!(finished.status, CommitStatus::Finished);
        assert_eq!(
            finished.response.as_ref().map(|r| r.status),
            Some(StatusCode::Success)
        );
    }

    #[test]
    fn unavailable_peers_tracking_and_expiration() {
        let state = WorkerState::new(CelebornConf::new(), test_worker_info());
        let peer_a = WorkerInfo::new("10.0.0.2", 9091, 9092, 9093, 9094);
        let peer_b = WorkerInfo::new("10.0.0.3", 9091, 9092, 9093, 9094);

        state.mark_peer_unavailable(peer_a.clone(), 1_000);
        state.mark_peer_unavailable(peer_b.clone(), 5_000);
        assert!(state.is_peer_unavailable(&peer_a));
        assert!(state.is_peer_unavailable(&peer_b));
        assert_eq!(state.unavailable_peers_snapshot().len(), 2);

        // At now=6_000 with duration=3_000: peer_a (age 5_000 > 3_000) expires; peer_b (age 1_000) stays.
        let evicted = state.evict_expired_unavailable_peers(6_000, 3_000);
        assert_eq!(evicted, 1);
        assert!(!state.is_peer_unavailable(&peer_a));
        assert!(state.is_peer_unavailable(&peer_b));

        assert!(state.remove_unavailable_peer(&peer_b).is_some());
        assert!(state.unavailable_peers_snapshot().is_empty());
    }

    #[test]
    fn cleanup_shuffle_state_clears_all_registries_and_slots() {
        let state = WorkerState::new(CelebornConf::new(), test_worker_info());
        let shuffle_key = "app-1-0";

        let primary = PartitionLocation::new(
            0,
            0,
            "127.0.0.1",
            9091,
            9092,
            9093,
            9094,
            PartitionMode::Primary,
        );
        state
            .partition_location_info()
            .add_primary_partitions(shuffle_key, vec![primary]);
        state
            .shuffle_partition_type()
            .insert(shuffle_key.to_string(), PartitionType::Map);
        state
            .shuffle_push_data_timeout()
            .insert(shuffle_key.to_string(), 15_000);
        state
            .shuffle_mapper_attempts()
            .insert(shuffle_key.to_string(), Arc::new(MapperAttempts::new(2)));
        let epoch_map = Arc::new(EpochCommitInfoMap::new());
        epoch_map.insert(0, Arc::new(Mutex::new(CommitInfo::not_started())));
        state
            .shuffle_commit_infos()
            .insert(shuffle_key.to_string(), epoch_map);

        let mut slots = HashMap::new();
        slots.insert("/mnt/disk1".to_string(), 3);
        state.allocate_slots(shuffle_key, &slots);

        assert_eq!(
            state.partition_type_or_default(shuffle_key),
            PartitionType::Map
        );
        assert_eq!(state.push_data_timeout_ms(shuffle_key, 30_000), 15_000);
        assert_eq!(state.worker_info_snapshot().used_slots(), 3);
        assert!(state.active_shuffle_keys().contains(shuffle_key));

        // Unreleased partition location count is 0 until shutdown is set.
        assert_eq!(state.unreleased_partition_location_count(), 0);
        state.set_shutdown(true);
        assert_eq!(state.unreleased_partition_location_count(), 1);

        state.cleanup_shuffle_state(shuffle_key);

        assert!(!state
            .partition_location_info()
            .contains_shuffle(shuffle_key));
        assert_eq!(
            state.partition_type_or_default(shuffle_key),
            PartitionType::Reduce
        );
        assert_eq!(state.push_data_timeout_ms(shuffle_key, 30_000), 30_000);
        assert!(state.shuffle_mapper_attempts().get(shuffle_key).is_none());
        assert!(state.shuffle_commit_infos().get(shuffle_key).is_none());
        assert_eq!(state.worker_info_snapshot().used_slots(), 0);
        assert_eq!(state.unreleased_partition_location_count(), 0);
    }
}
