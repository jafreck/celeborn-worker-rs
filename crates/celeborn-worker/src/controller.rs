//! `Controller` (`WorkerEndpoint`), `CommitInfo`, and `InternalRpcEndpoint`
//! (`WorkerInternalEndpoint`).
//!
//! Mirrors Apache Celeborn 0.7.0:
//! - `org.apache.celeborn.service.deploy.worker.CommitInfo`
//! - `org.apache.celeborn.service.deploy.worker.Controller`
//! - `org.apache.celeborn.service.deploy.worker.InternalRpcEndpoint`

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use celeborn_common::conf::CelebornConf;
use celeborn_common::error::{CelebornError, Result};
use celeborn_common::utils::Utils;
use celeborn_metrics::sources::WorkerSource;
use celeborn_metrics::Source;
use celeborn_proto::control_messages::{
    CommitFiles, CommitFilesResponse, DestroyWorkerSlots, DestroyWorkerSlotsResponse, ReserveSlots,
    ReserveSlotsResponse,
};
use celeborn_proto::domain::{
    make_shuffle_key, split_shuffle_key, PartitionLocation, PartitionMode, PartitionSplitMode,
    PartitionType, RpcNameConstants, StatusCode, StorageInfo, StorageType, UserIdentifier,
};
use celeborn_proto::pb::{MessageType, PbApplicationMeta};
use celeborn_rpc::java_serde::RpcWireMessage;
use celeborn_rpc::rpc_core::{RpcAddress, RpcCallContext, RpcEndpoint, RpcEnv};
use celeborn_storage::storage_manager::StorageManager;
use celeborn_storage::tier_writer::{PartitionDataWriter, WorkingPartition};
use celeborn_transport::sasl::{SaslError, SecretRegistry};
use dashmap::DashMap;
use parking_lot::{Mutex, RwLock};
use roaring::RoaringBitmap;
use tokio::runtime::Handle;
use tokio::sync::{watch, Semaphore};
use tracing::{debug, error, info, warn};

pub use crate::state::{
    CommitInfo, CommitStatus, CommitWaitEntry, EpochCommitInfoMap, EpochCommitWaitMap,
};
use crate::state::{MapperAttempts, WorkerState};

const DEFAULT_MIN_PARTITION_SIZE_TO_ESTIMATE: i64 = 8 * 1024 * 1024;
const DEFAULT_PUSH_DATA_TIMEOUT_MS: i64 = 120_000;
const DEFAULT_SHUFFLE_COMMIT_TIMEOUT_MS: i64 = 120_000;
const DEFAULT_CREATE_WRITER_PARALLEL_THREADS: usize = 16;
const DEFAULT_CREATE_WRITER_PARALLEL_TIMEOUT_MS: i64 = 120_000;
const DEFAULT_COMMIT_FILES_CHECK_INTERVAL_MS: i64 = 1_000;
const DEFAULT_COMMIT_THREADS: usize = 32;

#[inline]
fn current_time_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

// ============================================================================
// WorkingPartitionRegistry (shared via crate::state)
// ============================================================================

pub use crate::state::WorkingPartitionRegistry;

// ============================================================================
// Internal helper structs for ReserveSlots and CommitFiles
// ============================================================================

struct CreatedPartition {
    working: WorkingPartition,
    created_new: bool,
}

#[derive(Clone)]
struct WriterCreationParams {
    shuffle_key: String,
    application_id: String,
    shuffle_id: i32,
    split_threshold: i64,
    split_mode: PartitionSplitMode,
    partition_type: PartitionType,
    range_read_filter: bool,
    user_identifier: UserIdentifier,
    partition_split_enabled: bool,
    is_segment_granularity_visible: bool,
    is_primary: bool,
}

#[derive(Default)]
struct CommitAccumulator {
    committed_primary_ids: Mutex<HashSet<String>>,
    committed_replica_ids: Mutex<HashSet<String>>,
    empty_file_primary_ids: Mutex<HashSet<String>>,
    empty_file_replica_ids: Mutex<HashSet<String>>,
    failed_primary_ids: Mutex<HashSet<String>>,
    failed_replica_ids: Mutex<HashSet<String>>,
    committed_primary_storage_infos: DashMap<String, StorageInfo>,
    committed_replica_storage_infos: DashMap<String, StorageInfo>,
    committed_map_id_bitmap: DashMap<String, RoaringBitmap>,
    partition_size_list: Mutex<Vec<i64>>,
}

impl CommitAccumulator {
    fn new() -> Self {
        Self::default()
    }
}

fn empty_commit_files_response(
    status: StatusCode,
    failed_primary_ids: Vec<String>,
    failed_replica_ids: Vec<String>,
) -> CommitFilesResponse {
    CommitFilesResponse {
        status,
        committed_primary_ids: Vec::new(),
        committed_replica_ids: Vec::new(),
        failed_primary_ids,
        failed_replica_ids,
        committed_primary_storage_infos: HashMap::new(),
        committed_replica_storage_infos: HashMap::new(),
        committed_map_id_bitmap: HashMap::new(),
        total_written: 0,
        file_count: 0,
    }
}

fn reply_commit_files(context: &dyn RpcCallContext, response: &CommitFilesResponse) {
    match response.to_transport_message() {
        Ok(tm) => context.reply_transport(tm),
        Err(err) => {
            error!(error = %err, "Failed to serialize CommitFilesResponse");
            context.send_failure(CelebornError::celeborn(format!(
                "Failed to serialize CommitFilesResponse: {err}"
            )));
        }
    }
}

// ============================================================================
// Controller (WorkerEndpoint)
// ============================================================================

/// Worker control-plane RPC endpoint (`WorkerEndpoint`) handling slot reservation
/// (`ReserveSlots`), idempotent partition commit (`CommitFiles`), slot destruction
/// (`DestroyWorkerSlots`), and pending commit timeout sweeps.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.Controller`.
pub struct Controller {
    weak_self: Weak<Self>,
    rpc_env: RwLock<Option<Weak<dyn RpcEnv>>>,
    state: Arc<WorkerState>,
    working_partitions: Arc<WorkingPartitionRegistry>,
    runtime_handle: RwLock<Option<Handle>>,
    commit_semaphore: Arc<Semaphore>,
    clock: Arc<dyn Fn() -> i64 + Send + Sync>,
    checker_shutdown: Mutex<Option<watch::Sender<bool>>>,

    // Cached configuration values mirroring Controller.scala
    min_partition_size_to_estimate: i64,
    default_push_data_timeout_ms: i64,
    mock_commit_files_failure: bool,
    shuffle_commit_timeout_ms: i64,
    create_writer_parallel_enabled: bool,
    create_writer_parallel_threads: usize,
    create_writer_parallel_timeout_ms: i64,
    worker_commit_files_check_interval_ms: i64,
    has_s3_storage: bool,
    remote_storage_dirs: Option<HashSet<(StorageType, String)>>,
}

impl fmt::Debug for Controller {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Controller")
            .field("endpoint_name", &RpcNameConstants::WORKER_EP)
            .field("shuffle_commit_timeout_ms", &self.shuffle_commit_timeout_ms)
            .field(
                "create_writer_parallel_enabled",
                &self.create_writer_parallel_enabled,
            )
            .field(
                "worker_commit_files_check_interval_ms",
                &self.worker_commit_files_check_interval_ms,
            )
            .finish()
    }
}

impl Drop for Controller {
    fn drop(&mut self) {
        self.stop_commit_timeout_checker();
    }
}

impl Controller {
    /// Creates a new [`Controller`] backed by `state` and a fresh [`WorkingPartitionRegistry`].
    pub fn new(state: Arc<WorkerState>) -> Arc<Self> {
        Self::with_working_partitions(state, Arc::new(WorkingPartitionRegistry::new()))
    }

    /// Creates a new [`Controller`] sharing `working_partitions` (e.g. with `PushDataHandler`).
    pub fn with_working_partitions(
        state: Arc<WorkerState>,
        working_partitions: Arc<WorkingPartitionRegistry>,
    ) -> Arc<Self> {
        Self::with_clock(state, working_partitions, Arc::new(current_time_millis))
    }

    /// Creates a new [`Controller`] with an explicit wall-clock function (epoch milliseconds)
    /// for deterministic timeout testing.
    pub fn with_clock(
        state: Arc<WorkerState>,
        working_partitions: Arc<WorkingPartitionRegistry>,
        clock: Arc<dyn Fn() -> i64 + Send + Sync>,
    ) -> Arc<Self> {
        let conf = state.conf();

        let min_partition_size_to_estimate = conf
            .min_partition_size_to_estimate()
            .unwrap_or(DEFAULT_MIN_PARTITION_SIZE_TO_ESTIMATE);
        let default_push_data_timeout_ms = conf
            .push_data_timeout_ms()
            .unwrap_or(DEFAULT_PUSH_DATA_TIMEOUT_MS);
        let mock_commit_files_failure = conf.test_mock_commit_files_failure().unwrap_or(false);
        let shuffle_commit_timeout_ms = conf
            .worker_shuffle_commit_timeout()
            .unwrap_or(DEFAULT_SHUFFLE_COMMIT_TIMEOUT_MS)
            .max(1);
        let create_writer_parallel_enabled = conf
            .worker_create_writer_parallel_enabled()
            .unwrap_or(false);
        let create_writer_parallel_threads = conf
            .worker_create_writer_parallel_threads()
            .ok()
            .and_then(|v| usize::try_from(v).ok())
            .filter(|&v| v > 0)
            .unwrap_or(DEFAULT_CREATE_WRITER_PARALLEL_THREADS);
        let create_writer_parallel_timeout_ms = conf
            .worker_create_writer_parallel_timeout()
            .unwrap_or(DEFAULT_CREATE_WRITER_PARALLEL_TIMEOUT_MS)
            .max(1);
        let worker_commit_files_check_interval_ms = conf
            .worker_commit_files_check_interval()
            .unwrap_or(DEFAULT_COMMIT_FILES_CHECK_INTERVAL_MS)
            .max(1);
        let commit_threads = conf
            .worker_commit_threads()
            .ok()
            .and_then(|v| usize::try_from(v).ok())
            .filter(|&v| v > 0)
            .unwrap_or(DEFAULT_COMMIT_THREADS);
        let has_s3_storage = conf.has_s3_storage().unwrap_or(false);
        let remote_storage_dirs = conf.remote_storage_dirs().ok().flatten();

        let runtime_handle = Handle::try_current().ok();

        Arc::new_cyclic(|weak_self| Self {
            weak_self: Weak::clone(weak_self),
            rpc_env: RwLock::new(None),
            state,
            working_partitions,
            runtime_handle: RwLock::new(runtime_handle),
            commit_semaphore: Arc::new(Semaphore::new(commit_threads)),
            clock,
            checker_shutdown: Mutex::new(None),
            min_partition_size_to_estimate,
            default_push_data_timeout_ms,
            mock_commit_files_failure,
            shuffle_commit_timeout_ms,
            create_writer_parallel_enabled,
            create_writer_parallel_threads,
            create_writer_parallel_timeout_ms,
            worker_commit_files_check_interval_ms,
            has_s3_storage,
            remote_storage_dirs,
        })
    }

    /// Attaches the owning [`RpcEnv`] via a weak reference (avoiding reference cycles).
    pub fn attach_rpc_env(&self, rpc_env: &Arc<dyn RpcEnv>) {
        *self.rpc_env.write() = Some(Arc::downgrade(rpc_env));
    }

    /// Explicitly sets the Tokio runtime [`Handle`] used for async commit execution and the
    /// background commit timeout checker.
    pub fn set_runtime_handle(&self, handle: Handle) {
        *self.runtime_handle.write() = Some(handle);
    }

    /// Returns the shared [`WorkerState`].
    #[inline]
    pub fn state(&self) -> &Arc<WorkerState> {
        &self.state
    }

    /// Returns the shared [`WorkingPartitionRegistry`].
    #[inline]
    pub fn working_partitions(&self) -> &Arc<WorkingPartitionRegistry> {
        &self.working_partitions
    }

    /// Returns the configured shuffle commit timeout in milliseconds.
    #[inline]
    pub const fn shuffle_commit_timeout_ms(&self) -> i64 {
        self.shuffle_commit_timeout_ms
    }

    /// Starts the periodic background commit-timeout checker task (idempotent).
    ///
    /// Mirrors `commitFinishedChecker.scheduleWithFixedDelay(..., checkCommitTimeout, ...)`.
    pub fn start_commit_timeout_checker(&self) {
        let mut shutdown_guard = self.checker_shutdown.lock();
        if shutdown_guard.is_some() {
            return;
        }
        let Some(handle) = self.resolve_runtime_handle() else {
            debug!("No Tokio runtime available; deferring commit timeout checker start");
            return;
        };
        let (tx, mut rx) = watch::channel(false);
        *shutdown_guard = Some(tx);
        drop(shutdown_guard);

        let weak = Weak::clone(&self.weak_self);
        let interval = Duration::from_millis(self.worker_commit_files_check_interval_ms as u64);

        handle.spawn(async move {
            loop {
                if *rx.borrow() {
                    break;
                }
                if let Some(controller) = weak.upgrade() {
                    controller.check_commit_timeout();
                } else {
                    break;
                }
                tokio::select! {
                    changed = rx.changed() => {
                        if changed.is_err() || *rx.borrow() {
                            break;
                        }
                    }
                    () = tokio::time::sleep(interval) => {}
                }
            }
        });
    }

    /// Stops the background commit-timeout checker task if running.
    pub fn stop_commit_timeout_checker(&self) {
        if let Some(tx) = self.checker_shutdown.lock().take() {
            let _ = tx.send(true);
        }
    }

    #[inline]
    fn now_ms(&self) -> i64 {
        (self.clock)()
    }

    fn resolve_runtime_handle(&self) -> Option<Handle> {
        if let Ok(h) = Handle::try_current() {
            return Some(h);
        }
        self.runtime_handle.read().clone()
    }

    fn has_remote_storage(&self, storage_manager: &StorageManager) -> bool {
        self.remote_storage_dirs
            .as_ref()
            .is_some_and(|dirs| !dirs.is_empty())
            || storage_manager
                .remote_storage_dirs()
                .is_some_and(|dirs| !dirs.is_empty())
    }

    // -----------------------------------------------------------------------
    // ReserveSlots
    // -----------------------------------------------------------------------

    /// Handles a [`ReserveSlots`] RPC request.
    ///
    /// Mirrors `Controller.handleReserveSlots`.
    pub fn handle_reserve_slots(
        &self,
        context: Arc<dyn RpcCallContext>,
        req: ReserveSlots,
    ) -> Result<()> {
        self.check_auth(context.as_ref(), &req.application_id)?;
        let shuffle_key = make_shuffle_key(&req.application_id, req.shuffle_id);

        let execute = || -> Result<()> {
            debug!(
                shuffle_key = %shuffle_key,
                primary_count = req.primary_locations.len(),
                replica_count = req.replica_locations.len(),
                "Received ReserveSlots request"
            );
            self.do_handle_reserve_slots(context.as_ref(), &shuffle_key, req)?;
            debug!(shuffle_key = %shuffle_key, "ReserveSlots finished.");
            Ok(())
        };

        if let Some(ws) = self.state.worker_source() {
            ws.sample(WorkerSource::RESERVE_SLOTS_TIME, &shuffle_key, execute)
        } else {
            execute()
        }
    }

    fn do_handle_reserve_slots(
        &self,
        context: &dyn RpcCallContext,
        shuffle_key: &str,
        req: ReserveSlots,
    ) -> Result<()> {
        if self.state.is_shutdown() {
            let msg = "Current worker is shutting down!";
            error!("[handleReserveSlots] {msg}");
            context.reply_transport(
                ReserveSlotsResponse::new(StatusCode::WorkerShutdown, msg).to_transport_message(),
            );
            return Ok(());
        }

        let Some(storage_manager) = self.state.storage_manager() else {
            let msg = "Local storage has no available dirs!";
            error!("[handleReserveSlots] {msg}");
            context.reply_transport(
                ReserveSlotsResponse::new(StatusCode::NoAvailableWorkingDir, msg)
                    .to_transport_message(),
            );
            return Ok(());
        };

        if storage_manager.healthy_local_working_dirs().is_empty()
            && !self.has_remote_storage(&storage_manager)
        {
            let msg = "Local storage has no available dirs!";
            error!("[handleReserveSlots] {msg}");
            context.reply_transport(
                ReserveSlotsResponse::new(StatusCode::NoAvailableWorkingDir, msg)
                    .to_transport_message(),
            );
            return Ok(());
        }

        // Prepare S3 shuffle directory once per ReserveSlots rather than per partition.
        if self.has_s3_storage || storage_manager.has_s3_storage() {
            storage_manager
                .ensure_s3_directory_for_shuffle_key(&req.application_id, req.shuffle_id)?;
        }

        let primary_params = WriterCreationParams {
            shuffle_key: shuffle_key.to_string(),
            application_id: req.application_id.clone(),
            shuffle_id: req.shuffle_id,
            split_threshold: req.split_threshold,
            split_mode: req.split_mode,
            partition_type: req.partition_type,
            range_read_filter: req.range_read_filter,
            user_identifier: req.user_identifier.clone(),
            partition_split_enabled: req.partition_split_enabled,
            is_segment_granularity_visible: req.is_segment_granularity_visible,
            is_primary: true,
        };

        let primary_created =
            self.create_writers(&storage_manager, &req.primary_locations, &primary_params);
        if primary_created.len() < req.primary_locations.len() {
            let msg = format!("Not all primary partition satisfied for {shuffle_key}");
            warn!("[handleReserveSlots] {msg}, will destroy writers.");
            Self::destroy_created_writers(&storage_manager, &primary_created, shuffle_key);
            context.reply_transport(
                ReserveSlotsResponse::new(StatusCode::ReserveSlotsFailed, msg)
                    .to_transport_message(),
            );
            return Ok(());
        }

        let mut replica_params = primary_params;
        replica_params.is_primary = false;

        let replica_created =
            self.create_writers(&storage_manager, &req.replica_locations, &replica_params);
        if replica_created.len() < req.replica_locations.len() {
            let msg = format!("Not all replica partition satisfied for {shuffle_key}");
            warn!("[handleReserveSlots] {msg}, destroy writers.");
            Self::destroy_created_writers(&storage_manager, &primary_created, shuffle_key);
            Self::destroy_created_writers(&storage_manager, &replica_created, shuffle_key);
            context.reply_transport(
                ReserveSlotsResponse::new(StatusCode::ReserveSlotsFailed, msg)
                    .to_transport_message(),
            );
            return Ok(());
        }

        // Reserve succeeded: commit state updates atomically into registries and WorkerInfo.
        let primary_count = primary_created.len();
        let replica_count = replica_created.len();

        let primary_locations: Vec<PartitionLocation> = primary_created
            .iter()
            .map(|c| c.working.partition_location().clone())
            .collect();
        let replica_locations: Vec<PartitionLocation> = replica_created
            .iter()
            .map(|c| c.working.partition_location().clone())
            .collect();

        self.working_partitions
            .add_primary_partitions(shuffle_key, primary_created.into_iter().map(|c| c.working));
        self.working_partitions
            .add_replica_partitions(shuffle_key, replica_created.into_iter().map(|c| c.working));
        self.state
            .partition_location_info()
            .add_primary_partitions(shuffle_key, primary_locations);
        self.state
            .partition_location_info()
            .add_replica_partitions(shuffle_key, replica_locations);

        self.state
            .shuffle_partition_type()
            .insert(shuffle_key.to_string(), req.partition_type);
        self.state.shuffle_push_data_timeout().insert(
            shuffle_key.to_string(),
            if req.push_data_timeout <= 0 {
                self.default_push_data_timeout_ms
            } else {
                req.push_data_timeout
            },
        );

        let slots_per_disk = Utils::get_slots_per_disk_from_locations(
            &req.primary_locations,
            &req.replica_locations,
        );
        self.state.allocate_slots(shuffle_key, &slots_per_disk);

        if let Some(ws) = self.state.worker_source() {
            ws.inc_counter(
                WorkerSource::SLOTS_ALLOCATED,
                (primary_count + replica_count) as i64,
            );
        }

        info!(
            shuffle_key = %shuffle_key,
            primary_count,
            replica_count,
            "Reserved {primary_count} primary location(s) and {replica_count} replica location(s) for {shuffle_key}"
        );
        context.reply_transport(ReserveSlotsResponse::ok().to_transport_message());
        Ok(())
    }

    fn create_writers(
        &self,
        storage_manager: &Arc<StorageManager>,
        request_locs: &[PartitionLocation],
        params: &WriterCreationParams,
    ) -> Vec<CreatedPartition> {
        if request_locs.is_empty() {
            return Vec::new();
        }

        if !self.create_writer_parallel_enabled || request_locs.len() == 1 {
            let mut created = Vec::with_capacity(request_locs.len());
            for loc in request_locs {
                match Self::create_partition_data_writer(
                    &self.working_partitions,
                    storage_manager,
                    loc,
                    params,
                ) {
                    Ok(item) => created.push(item),
                    Err(err) => {
                        error!(
                            shuffle_key = %params.shuffle_key,
                            unique_id = %loc.unique_id(),
                            error = %err,
                            "Create FileWriter for {} failed.",
                            params.shuffle_key
                        );
                        break;
                    }
                }
            }
            return created;
        }

        self.create_writers_parallel(storage_manager, request_locs, params)
    }

    fn create_writers_parallel(
        &self,
        storage_manager: &Arc<StorageManager>,
        request_locs: &[PartitionLocation],
        params: &WriterCreationParams,
    ) -> Vec<CreatedPartition> {
        let total = request_locs.len();
        let num_workers = total.min(self.create_writer_parallel_threads.max(1));
        let queue = Arc::new(Mutex::new(
            request_locs
                .iter()
                .cloned()
                .enumerate()
                .collect::<VecDeque<(usize, PartitionLocation)>>(),
        ));
        let cancelled = Arc::new(AtomicBool::new(false));
        let (tx, rx) = mpsc::channel::<(usize, io::Result<CreatedPartition>)>();

        for worker_idx in 0..num_workers {
            let worker_queue = Arc::clone(&queue);
            let worker_cancelled = Arc::clone(&cancelled);
            let worker_tx = tx.clone();
            let working_partitions = Arc::clone(&self.working_partitions);
            let storage_manager = Arc::clone(storage_manager);
            let worker_params = params.clone();

            let spawn_res = std::thread::Builder::new()
                .name(format!("worker-create-writer-{worker_idx}"))
                .spawn(move || loop {
                    if worker_cancelled.load(Ordering::Acquire) {
                        break;
                    }
                    let next = worker_queue.lock().pop_front();
                    let Some((idx, loc)) = next else {
                        break;
                    };
                    if worker_cancelled.load(Ordering::Acquire) {
                        break;
                    }
                    let res = Self::create_partition_data_writer(
                        &working_partitions,
                        &storage_manager,
                        &loc,
                        &worker_params,
                    );
                    if worker_cancelled.load(Ordering::Acquire) {
                        if let Ok(item) = res {
                            if item.created_new {
                                Self::destroy_single_writer(
                                    &storage_manager,
                                    &item.working,
                                    &worker_params.shuffle_key,
                                );
                            }
                        }
                        break;
                    }
                    if let Err(mpsc::SendError((_, Ok(item)))) = worker_tx.send((idx, res)) {
                        if item.created_new {
                            Self::destroy_single_writer(
                                &storage_manager,
                                &item.working,
                                &worker_params.shuffle_key,
                            );
                        }
                        break;
                    }
                });

            if let Err(err) = spawn_res {
                error!(
                    shuffle_key = %params.shuffle_key,
                    error = %err,
                    "Failed to spawn parallel writer creation thread"
                );
                cancelled.store(true, Ordering::Release);
                break;
            }
        }
        drop(tx);

        let deadline =
            Instant::now() + Duration::from_millis(self.create_writer_parallel_timeout_ms as u64);
        let mut slots: Vec<Option<CreatedPartition>> = (0..total).map(|_| None).collect();
        let mut received = 0usize;

        while received < total {
            let now = Instant::now();
            if now >= deadline {
                error!(
                    shuffle_key = %params.shuffle_key,
                    timeout_ms = self.create_writer_parallel_timeout_ms,
                    "Create FileWriter for {} timeout.",
                    params.shuffle_key
                );
                cancelled.store(true, Ordering::Release);
                break;
            }
            match rx.recv_timeout(deadline - now) {
                Ok((idx, Ok(item))) => {
                    slots[idx] = Some(item);
                    received += 1;
                }
                Ok((_, Err(err))) => {
                    error!(
                        shuffle_key = %params.shuffle_key,
                        error = %err,
                        "Create FileWriter for {} failed.",
                        params.shuffle_key
                    );
                    cancelled.store(true, Ordering::Release);
                    break;
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    error!(
                        shuffle_key = %params.shuffle_key,
                        timeout_ms = self.create_writer_parallel_timeout_ms,
                        "Create FileWriter for {} timeout.",
                        params.shuffle_key
                    );
                    cancelled.store(true, Ordering::Release);
                    break;
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    break;
                }
            }
        }

        // Drain any results that arrived concurrently before dropping `rx` so their writers
        // are accounted for and cleaned up on partial failure.
        while let Ok((idx, Ok(item))) = rx.try_recv() {
            if slots[idx].is_none() {
                slots[idx] = Some(item);
            } else if item.created_new {
                Self::destroy_single_writer(storage_manager, &item.working, &params.shuffle_key);
            }
        }

        slots.into_iter().flatten().collect()
    }

    fn create_partition_data_writer(
        working_partitions: &WorkingPartitionRegistry,
        storage_manager: &Arc<StorageManager>,
        request_loc: &PartitionLocation,
        params: &WriterCreationParams,
    ) -> io::Result<CreatedPartition> {
        let unique_id = request_loc.unique_id();
        let existing = if params.is_primary {
            working_partitions.get_primary(&params.shuffle_key, &unique_id)
        } else {
            working_partitions.get_replica(&params.shuffle_key, &unique_id)
        };

        if let Some(wp) = existing {
            return Ok(CreatedPartition {
                working: wp,
                created_new: false,
            });
        }

        let writer = storage_manager.create_partition_data_writer(
            &params.application_id,
            params.shuffle_id,
            request_loc.clone(),
            params.split_threshold,
            params.split_mode,
            params.partition_type,
            params.range_read_filter,
            params.user_identifier.clone(),
            params.partition_split_enabled,
            params.is_segment_granularity_visible,
        )?;
        Ok(CreatedPartition {
            working: WorkingPartition::new(request_loc.clone(), writer),
            created_new: true,
        })
    }

    fn destroy_created_writers(
        storage_manager: &StorageManager,
        created: &[CreatedPartition],
        shuffle_key: &str,
    ) {
        for item in created {
            if item.created_new {
                Self::destroy_single_writer(storage_manager, &item.working, shuffle_key);
            }
        }
    }

    fn destroy_single_writer(
        storage_manager: &StorageManager,
        wp: &WorkingPartition,
        shuffle_key: &str,
    ) {
        let writer = wp.file_writer();
        writer.destroy(io::Error::other(format!(
            "Destroy FileWriter {writer} caused by reserving slots failed for {shuffle_key}."
        )));
        storage_manager.clean_file(shuffle_key, &wp.file_name());
    }

    // -----------------------------------------------------------------------
    // CommitFiles
    // -----------------------------------------------------------------------

    /// Handles a [`CommitFiles`] RPC request with epoch-level idempotency, concurrent
    /// flush/close across primary and replica writers, `RoaringBitmap` `mapIdBitmap`
    /// collection, slot release, and commit timeout protection.
    ///
    /// Mirrors `Controller.handleCommitFiles`.
    pub fn handle_commit_files(
        &self,
        context: Arc<dyn RpcCallContext>,
        req: CommitFiles,
    ) -> Result<()> {
        self.check_auth(context.as_ref(), &req.application_id)?;
        let shuffle_key = make_shuffle_key(&req.application_id, req.shuffle_id);
        let start = Instant::now();

        debug!(
            shuffle_key = %shuffle_key,
            epoch = req.epoch,
            primary_count = req.primary_ids.len(),
            replica_count = req.replica_ids.len(),
            "Received CommitFiles request"
        );

        self.do_handle_commit_files(context, shuffle_key.clone(), req);

        debug!(
            shuffle_key = %shuffle_key,
            elapsed_ms = start.elapsed().as_millis(),
            "Done processed CommitFiles request"
        );
        Ok(())
    }

    fn do_handle_commit_files(
        &self,
        context: Arc<dyn RpcCallContext>,
        shuffle_key: String,
        req: CommitFiles,
    ) {
        if req.mock_failure {
            error!("Mock commit files failure for Shuffle {shuffle_key}!");
            let resp = empty_commit_files_response(
                StatusCode::CommitFilesMockFailure,
                req.primary_ids,
                req.replica_ids,
            );
            reply_commit_files(context.as_ref(), &resp);
            return;
        }

        let already_committed = self
            .state
            .shuffle_commit_infos()
            .get(&shuffle_key)
            .is_some_and(|epoch_map| epoch_map.contains_key(&req.epoch));

        // Reply SHUFFLE_UNREGISTERED if shuffleKey does not exist AND the (shuffleKey, epoch)
        // commit is not already cached.
        if !self
            .state
            .partition_location_info()
            .contains_shuffle(&shuffle_key)
            && !already_committed
        {
            error!("Shuffle {shuffle_key} doesn't exist!");
            let resp = empty_commit_files_response(
                StatusCode::ShuffleUnregistered,
                req.primary_ids,
                req.replica_ids,
            );
            reply_commit_files(context.as_ref(), &resp);
            return;
        }

        let epoch_commit_map = self
            .state
            .shuffle_commit_infos()
            .entry(shuffle_key.clone())
            .or_insert_with(|| Arc::new(EpochCommitInfoMap::new()))
            .value()
            .clone();

        let placeholder_response = empty_commit_files_response(
            StatusCode::CommitFileException,
            req.primary_ids.clone(),
            req.replica_ids.clone(),
        );
        let commit_info = epoch_commit_map
            .entry(req.epoch)
            .or_insert_with(|| {
                Arc::new(Mutex::new(CommitInfo::new(
                    Some(placeholder_response),
                    CommitStatus::NotStarted,
                )))
            })
            .value()
            .clone();

        {
            let mut info = commit_info.lock();
            match info.status {
                CommitStatus::Finished => {
                    info!("{shuffle_key} CommitFinished, just return the response");
                    let cached = info.response.clone().unwrap_or_else(|| {
                        empty_commit_files_response(
                            StatusCode::CommitFileException,
                            req.primary_ids,
                            req.replica_ids,
                        )
                    });
                    drop(info);
                    reply_commit_files(context.as_ref(), &cached);
                    return;
                }
                CommitStatus::InProcess => {
                    info!("{shuffle_key} CommitFiles inprogress, wait for finish");
                    // Protected by commit_info's lock matching Controller.scala.
                    let epoch_wait_map = self
                        .state
                        .shuffle_commit_time()
                        .entry(shuffle_key.clone())
                        .or_insert_with(|| Arc::new(EpochCommitWaitMap::new()))
                        .value()
                        .clone();
                    epoch_wait_map.insert(req.epoch, CommitWaitEntry::new(self.now_ms(), context));
                    return;
                }
                CommitStatus::NotStarted => {
                    info!(
                        shuffle_key = %shuffle_key,
                        epoch = req.epoch,
                        primary_ids = ?req.primary_ids,
                        replica_ids = ?req.replica_ids,
                        "Start commitFiles for {shuffle_key}"
                    );
                    info.status = CommitStatus::InProcess;
                    if let Some(ws) = self.state.worker_source() {
                        ws.start_timer(WorkerSource::COMMIT_FILES_TIME, &shuffle_key);
                    }
                }
            }
        }

        // Update shuffleMapperAttempts before running commit tasks.
        let attempts = self
            .state
            .shuffle_mapper_attempts()
            .entry(shuffle_key.clone())
            .or_insert_with(|| Arc::new(MapperAttempts::from_slice(&req.map_attempts)))
            .value()
            .clone();
        attempts.merge_from_slice(&req.map_attempts);

        let accumulator = Arc::new(CommitAccumulator::new());
        let primary_ids = req.primary_ids;
        let replica_ids = req.replica_ids;

        if primary_ids.is_empty() && replica_ids.is_empty() {
            Self::finalize_commit_success(
                &self.state,
                &self.working_partitions,
                &shuffle_key,
                &primary_ids,
                &replica_ids,
                &accumulator,
                &commit_info,
                context.as_ref(),
            );
            return;
        }

        let state = Arc::clone(&self.state);
        let working_partitions = Arc::clone(&self.working_partitions);
        let semaphore = Arc::clone(&self.commit_semaphore);
        let min_partition_size_to_estimate = self.min_partition_size_to_estimate;
        let shuffle_commit_timeout_ms = self.shuffle_commit_timeout_ms;
        let mock_commit_files_failure = self.mock_commit_files_failure;

        if let Some(handle) = self.resolve_runtime_handle() {
            let runtime_for_tasks = handle.clone();
            handle.spawn(async move {
                let cancelled = Arc::new(AtomicBool::new(false));
                let mut join_handles = Vec::with_capacity(primary_ids.len() + replica_ids.len());

                for unique_id in &primary_ids {
                    let unique_id = unique_id.clone();
                    let permit_sem = Arc::clone(&semaphore);
                    let st = Arc::clone(&state);
                    let wp_reg = Arc::clone(&working_partitions);
                    let acc = Arc::clone(&accumulator);
                    let sk = shuffle_key.clone();
                    let cancel_flag = Arc::clone(&cancelled);
                    let rt = runtime_for_tasks.clone();
                    join_handles.push(rt.spawn(async move {
                        let Ok(_permit) = permit_sem.acquire_owned().await else {
                            return;
                        };
                        if cancel_flag.load(Ordering::Acquire) {
                            return;
                        }
                        let _ = tokio::task::spawn_blocking(move || {
                            if cancel_flag.load(Ordering::Acquire) {
                                return;
                            }
                            Self::commit_single_partition(
                                &st,
                                &wp_reg,
                                &sk,
                                &unique_id,
                                true,
                                &acc,
                                shuffle_commit_timeout_ms,
                                min_partition_size_to_estimate,
                                mock_commit_files_failure,
                            );
                        })
                        .await;
                    }));
                }

                for unique_id in &replica_ids {
                    let unique_id = unique_id.clone();
                    let permit_sem = Arc::clone(&semaphore);
                    let st = Arc::clone(&state);
                    let wp_reg = Arc::clone(&working_partitions);
                    let acc = Arc::clone(&accumulator);
                    let sk = shuffle_key.clone();
                    let cancel_flag = Arc::clone(&cancelled);
                    let rt = runtime_for_tasks.clone();
                    join_handles.push(rt.spawn(async move {
                        let Ok(_permit) = permit_sem.acquire_owned().await else {
                            return;
                        };
                        if cancel_flag.load(Ordering::Acquire) {
                            return;
                        }
                        let _ = tokio::task::spawn_blocking(move || {
                            if cancel_flag.load(Ordering::Acquire) {
                                return;
                            }
                            Self::commit_single_partition(
                                &st,
                                &wp_reg,
                                &sk,
                                &unique_id,
                                false,
                                &acc,
                                shuffle_commit_timeout_ms,
                                min_partition_size_to_estimate,
                                mock_commit_files_failure,
                            );
                        })
                        .await;
                    }));
                }

                let timeout_dur = Duration::from_millis(shuffle_commit_timeout_ms as u64);
                let abort_handles: Vec<tokio::task::AbortHandle> =
                    join_handles.iter().map(|jh| jh.abort_handle()).collect();
                let wait_all = futures::future::try_join_all(join_handles);

                match tokio::time::timeout(timeout_dur, wait_all).await {
                    Ok(Ok(_)) => {
                        Self::finalize_commit_success(
                            &state,
                            &working_partitions,
                            &shuffle_key,
                            &primary_ids,
                            &replica_ids,
                            &accumulator,
                            &commit_info,
                            context.as_ref(),
                        );
                    }
                    Ok(Err(join_err)) => {
                        cancelled.store(true, Ordering::Release);
                        for ah in abort_handles {
                            ah.abort();
                        }
                        error!(
                            shuffle_key = %shuffle_key,
                            error = %join_err,
                            "Exception while handling commitFiles for shuffleId: {shuffle_key}"
                        );
                        Self::finalize_commit_failure(
                            &state,
                            &shuffle_key,
                            primary_ids,
                            replica_ids,
                            &commit_info,
                            context.as_ref(),
                        );
                    }
                    Err(_) => {
                        cancelled.store(true, Ordering::Release);
                        for ah in abort_handles {
                            ah.abort();
                        }
                        warn!(
                            shuffle_key = %shuffle_key,
                            timeout_ms = shuffle_commit_timeout_ms,
                            "After waiting {shuffle_commit_timeout_ms} ms, cancel all commit file jobs."
                        );
                        Self::finalize_commit_failure(
                            &state,
                            &shuffle_key,
                            primary_ids,
                            replica_ids,
                            &commit_info,
                            context.as_ref(),
                        );
                    }
                }
            });
        } else {
            // Fallback when invoked outside a Tokio runtime (e.g., synchronous unit tests).
            let deadline = Instant::now() + Duration::from_millis(shuffle_commit_timeout_ms as u64);
            let mut timed_out = false;

            for unique_id in &primary_ids {
                if Instant::now() >= deadline {
                    timed_out = true;
                    break;
                }
                Self::commit_single_partition(
                    &state,
                    &working_partitions,
                    &shuffle_key,
                    unique_id,
                    true,
                    &accumulator,
                    shuffle_commit_timeout_ms,
                    min_partition_size_to_estimate,
                    mock_commit_files_failure,
                );
            }
            if !timed_out {
                for unique_id in &replica_ids {
                    if Instant::now() >= deadline {
                        timed_out = true;
                        break;
                    }
                    Self::commit_single_partition(
                        &state,
                        &working_partitions,
                        &shuffle_key,
                        unique_id,
                        false,
                        &accumulator,
                        shuffle_commit_timeout_ms,
                        min_partition_size_to_estimate,
                        mock_commit_files_failure,
                    );
                }
            }

            if timed_out {
                Self::finalize_commit_failure(
                    &state,
                    &shuffle_key,
                    primary_ids,
                    replica_ids,
                    &commit_info,
                    context.as_ref(),
                );
            } else {
                Self::finalize_commit_success(
                    &state,
                    &working_partitions,
                    &shuffle_key,
                    &primary_ids,
                    &replica_ids,
                    &accumulator,
                    &commit_info,
                    context.as_ref(),
                );
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_single_partition(
        state: &WorkerState,
        working_partitions: &WorkingPartitionRegistry,
        shuffle_key: &str,
        unique_id: &str,
        is_primary: bool,
        acc: &CommitAccumulator,
        shuffle_commit_timeout_ms: i64,
        min_partition_size_to_estimate: i64,
        mock_commit_files_failure: bool,
    ) {
        let (location_present, working) = if is_primary {
            (
                state
                    .partition_location_info()
                    .get_primary_location(shuffle_key, unique_id)
                    .is_some(),
                working_partitions.get_primary(shuffle_key, unique_id),
            )
        } else {
            (
                state
                    .partition_location_info()
                    .get_replica_location(shuffle_key, unique_id)
                    .is_some(),
                working_partitions.get_replica(shuffle_key, unique_id),
            )
        };

        let Some(wp) = working.filter(|_| location_present) else {
            error!(
                shuffle_key = %shuffle_key,
                unique_id = %unique_id,
                is_primary,
                "Get Partition Location for {shuffle_key} {unique_id} but didn't exist, treat as failed."
            );
            if is_primary {
                acc.failed_primary_ids.lock().insert(unique_id.to_string());
            } else {
                acc.failed_replica_ids.lock().insert(unique_id.to_string());
            }
            return;
        };

        let file_writer = wp.file_writer();
        Self::wait_map_partition_region_finished(
            file_writer,
            Duration::from_millis(shuffle_commit_timeout_ms.max(0) as u64),
        );

        match file_writer.close() {
            Ok(bytes) => {
                if bytes > 0 {
                    debug!(
                        shuffle_key = %shuffle_key,
                        unique_id = %unique_id,
                        file_path = %file_writer.get_file_path(),
                        file_size = bytes,
                        "Commit file {shuffle_key} {unique_id} success"
                    );
                    if let Some(storage_info) = file_writer.get_storage_info() {
                        if is_primary {
                            acc.committed_primary_storage_infos
                                .insert(unique_id.to_string(), storage_info);
                        } else {
                            acc.committed_replica_storage_infos
                                .insert(unique_id.to_string(), storage_info);
                        }
                        if let Some(bitmap) = file_writer.get_map_id_bitmap() {
                            acc.committed_map_id_bitmap
                                .insert(unique_id.to_string(), bitmap);
                        }
                        if bytes >= min_partition_size_to_estimate {
                            acc.partition_size_list.lock().push(bytes);
                        }
                        if is_primary {
                            acc.committed_primary_ids
                                .lock()
                                .insert(unique_id.to_string());
                        } else {
                            acc.committed_replica_ids
                                .lock()
                                .insert(unique_id.to_string());
                        }
                    } else {
                        // Only DFS/S3 can return None, indicating the peer already committed and
                        // deleted this copy.
                        debug!(unique_id = %unique_id, "Location {unique_id} is deleted.");
                    }
                } else if is_primary {
                    acc.empty_file_primary_ids
                        .lock()
                        .insert(unique_id.to_string());
                } else {
                    acc.empty_file_replica_ids
                        .lock()
                        .insert(unique_id.to_string());
                }
                if mock_commit_files_failure {
                    std::thread::sleep(Duration::from_millis(10));
                }
            }
            Err(err) => {
                error!(
                    shuffle_key = %shuffle_key,
                    unique_id = %unique_id,
                    error = %err,
                    "Commit file for {shuffle_key} {unique_id} failed."
                );
                if let Some(ws) = state.worker_source() {
                    ws.inc_counter(WorkerSource::COMMIT_FILES_FAIL_COUNT, 1);
                }
                if is_primary {
                    acc.failed_primary_ids.lock().insert(unique_id.to_string());
                } else {
                    acc.failed_replica_ids.lock().insert(unique_id.to_string());
                }
            }
        }
    }

    fn wait_map_partition_region_finished(file_writer: &PartitionDataWriter, timeout: Duration) {
        if file_writer.writer_context().partition_type() == PartitionType::Map {
            if file_writer.check_partition_region_finished(timeout) {
                debug!(
                    file_path = %file_writer.get_file_path(),
                    "CommitFile succeed to waitMapPartitionRegionFinished"
                );
            } else {
                warn!(
                    file_path = %file_writer.get_file_path(),
                    "CommitFile failed to waitMapPartitionRegionFinished"
                );
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn finalize_commit_success(
        state: &WorkerState,
        working_partitions: &WorkingPartitionRegistry,
        shuffle_key: &str,
        primary_ids: &[String],
        replica_ids: &[String],
        acc: &CommitAccumulator,
        commit_info: &Mutex<CommitInfo>,
        context: &dyn RpcCallContext,
    ) {
        // Release slots before replying.
        let (release_primary_slots, released_primary_count) = state
            .partition_location_info()
            .remove_primary_partitions(shuffle_key, primary_ids);
        let (release_replica_slots, released_replica_count) = state
            .partition_location_info()
            .remove_replica_partitions(shuffle_key, replica_ids);
        working_partitions.remove_primary_partitions(shuffle_key, primary_ids);
        working_partitions.remove_replica_partitions(shuffle_key, replica_ids);

        debug!(
            shuffle_key = %shuffle_key,
            released_slots = released_primary_count + released_replica_count,
            "Removed committed partition slots"
        );
        state.release_slots(shuffle_key, &release_primary_slots);
        state.release_slots(shuffle_key, &release_replica_slots);

        let committed_primary_ids: Vec<String> = acc.committed_primary_ids.lock().drain().collect();
        let committed_replica_ids: Vec<String> = acc.committed_replica_ids.lock().drain().collect();
        let empty_primary_count = acc.empty_file_primary_ids.lock().len();
        let empty_replica_count = acc.empty_file_replica_ids.lock().len();
        let failed_primary_ids: Vec<String> = acc.failed_primary_ids.lock().drain().collect();
        let failed_replica_ids: Vec<String> = acc.failed_replica_ids.lock().drain().collect();

        let committed_primary_storage_infos: HashMap<String, StorageInfo> = acc
            .committed_primary_storage_infos
            .iter()
            .map(|e| (e.key().clone(), e.value().clone()))
            .collect();
        let committed_replica_storage_infos: HashMap<String, StorageInfo> = acc
            .committed_replica_storage_infos
            .iter()
            .map(|e| (e.key().clone(), e.value().clone()))
            .collect();
        let committed_map_id_bitmap: HashMap<String, RoaringBitmap> = acc
            .committed_map_id_bitmap
            .iter()
            .map(|e| (e.key().clone(), e.value().clone()))
            .collect();

        let (total_written, file_count) = {
            let sizes = acc.partition_size_list.lock();
            let sum: i64 = sizes.iter().copied().sum();
            let count = sizes.len().min(i32::MAX as usize) as i32;
            (sum, count)
        };

        let response = if failed_primary_ids.is_empty() && failed_replica_ids.is_empty() {
            info!(
                shuffle_key = %shuffle_key,
                committed_primaries = committed_primary_ids.len(),
                empty_primaries = empty_primary_count,
                committed_replicas = committed_replica_ids.len(),
                empty_replicas = empty_replica_count,
                "CommitFiles for {shuffle_key} succeeded"
            );
            CommitFilesResponse {
                status: StatusCode::Success,
                committed_primary_ids,
                committed_replica_ids,
                failed_primary_ids: Vec::new(),
                failed_replica_ids: Vec::new(),
                committed_primary_storage_infos,
                committed_replica_storage_infos,
                committed_map_id_bitmap,
                total_written,
                file_count,
            }
        } else {
            warn!(
                shuffle_key = %shuffle_key,
                committed_primaries = committed_primary_ids.len(),
                empty_primaries = empty_primary_count,
                failed_primaries = failed_primary_ids.len(),
                committed_replicas = committed_replica_ids.len(),
                empty_replicas = empty_replica_count,
                failed_replicas = failed_replica_ids.len(),
                "CommitFiles for {shuffle_key} partially failed"
            );
            CommitFilesResponse {
                status: StatusCode::PartialSuccess,
                committed_primary_ids,
                committed_replica_ids,
                failed_primary_ids,
                failed_replica_ids,
                committed_primary_storage_infos,
                committed_replica_storage_infos,
                committed_map_id_bitmap,
                total_written,
                file_count,
            }
        };

        {
            let mut info = commit_info.lock();
            info.response = Some(response.clone());
            info.status = CommitStatus::Finished;
        }
        reply_commit_files(context, &response);

        if let Some(ws) = state.worker_source() {
            ws.stop_timer(WorkerSource::COMMIT_FILES_TIME, shuffle_key);
        }
    }

    fn finalize_commit_failure(
        state: &WorkerState,
        shuffle_key: &str,
        primary_ids: Vec<String>,
        replica_ids: Vec<String>,
        commit_info: &Mutex<CommitInfo>,
        context: &dyn RpcCallContext,
    ) {
        let response =
            empty_commit_files_response(StatusCode::CommitFileException, primary_ids, replica_ids);
        {
            let mut info = commit_info.lock();
            info.response = Some(response.clone());
            info.status = CommitStatus::Finished;
        }
        if let Some(ws) = state.worker_source() {
            ws.inc_counter(WorkerSource::COMMIT_FILES_FAIL_COUNT, 1);
            ws.stop_timer(WorkerSource::COMMIT_FILES_TIME, shuffle_key);
        }
        reply_commit_files(context, &response);
    }

    // -----------------------------------------------------------------------
    // checkCommitTimeout
    // -----------------------------------------------------------------------

    /// Sweeps pending duplicate `CommitFiles` callers waiting in `shuffle_commit_time`,
    /// replying immediately for finished epochs, timing out stuck epochs after
    /// `celeborn.worker.shuffle.commit.timeout`, and pruning expired shuffle/epoch entries.
    ///
    /// Mirrors `Controller.checkCommitTimeout`.
    pub fn check_commit_timeout(&self) {
        self.check_commit_timeout_at(self.now_ms());
    }

    /// Deterministic variant of [`Self::check_commit_timeout`] evaluating timeouts at
    /// `current_time_ms`.
    pub fn check_commit_timeout_at(&self, current_time_ms: i64) {
        let shuffle_commit_infos = self.state.shuffle_commit_infos();
        let shuffle_commit_time = self.state.shuffle_commit_time();

        let shuffle_keys: Vec<String> = shuffle_commit_time
            .iter()
            .map(|entry| entry.key().clone())
            .collect();

        for shuffle_key in shuffle_keys {
            let Some(epoch_wait_map) = shuffle_commit_time
                .get(&shuffle_key)
                .map(|entry| Arc::clone(entry.value()))
            else {
                continue;
            };

            let epochs: Vec<i64> = epoch_wait_map.iter().map(|e| *e.key()).collect();

            for epoch in epochs {
                let Some(epoch_commit_map) = shuffle_commit_infos
                    .get(&shuffle_key)
                    .map(|entry| Arc::clone(entry.value()))
                else {
                    break;
                };

                let Some(commit_info) = epoch_commit_map
                    .get(&epoch)
                    .map(|entry| Arc::clone(entry.value()))
                else {
                    epoch_wait_map.remove(&epoch);
                    warn!(
                        shuffle_key = %shuffle_key,
                        epoch,
                        "Missing CommitInfo when checkCommitTimeout for {shuffle_key}-{epoch}; removing wait entry"
                    );
                    continue;
                };

                enum Action {
                    None,
                    Reply(Arc<dyn RpcCallContext>, CommitFilesResponse),
                    TimedOut(Arc<dyn RpcCallContext>, CommitFilesResponse),
                }

                let action = {
                    let mut info = commit_info.lock();
                    if info.status == CommitStatus::Finished {
                        if let Some((_, wait_entry)) = epoch_wait_map.remove(&epoch) {
                            let response = info.response.clone().unwrap_or_else(|| {
                                empty_commit_files_response(
                                    StatusCode::CommitFileException,
                                    Vec::new(),
                                    Vec::new(),
                                )
                            });
                            Action::Reply(wait_entry.context, response)
                        } else {
                            Action::None
                        }
                    } else {
                        let is_timed_out = epoch_wait_map.get(&epoch).is_some_and(|entry| {
                            current_time_ms.saturating_sub(entry.value().start_wait_time_ms)
                                >= self.shuffle_commit_timeout_ms
                        });
                        if is_timed_out {
                            let (failed_primary_ids, failed_replica_ids) = info
                                .response
                                .as_ref()
                                .map(|r| {
                                    (r.failed_primary_ids.clone(), r.failed_replica_ids.clone())
                                })
                                .unwrap_or_default();
                            let reply_response = empty_commit_files_response(
                                StatusCode::CommitFileException,
                                failed_primary_ids,
                                failed_replica_ids,
                            );
                            info.status = CommitStatus::Finished;
                            info.response = Some(reply_response.clone());
                            if let Some((_, wait_entry)) = epoch_wait_map.remove(&epoch) {
                                Action::TimedOut(wait_entry.context, reply_response)
                            } else {
                                Action::None
                            }
                        } else {
                            Action::None
                        }
                    }
                };

                match action {
                    Action::None => {}
                    Action::Reply(ctx, resp) => {
                        reply_commit_files(ctx.as_ref(), &resp);
                    }
                    Action::TimedOut(ctx, resp) => {
                        reply_commit_files(ctx.as_ref(), &resp);
                        if let Some(ws) = self.state.worker_source() {
                            ws.inc_counter(WorkerSource::COMMIT_FILES_FAIL_COUNT, 1);
                        }
                    }
                }
            }

            if !shuffle_commit_infos.contains_key(&shuffle_key) {
                warn!(
                    shuffle_key = %shuffle_key,
                    "Shuffle {shuffle_key} commit expired when checkCommitTimeout."
                );
                shuffle_commit_time.remove(&shuffle_key);
            }
        }
    }

    // -----------------------------------------------------------------------
    // DestroyWorkerSlots
    // -----------------------------------------------------------------------

    /// Handles a [`DestroyWorkerSlots`] RPC request, destroying active/committed files
    /// (including aborting in-progress S3/OSS multipart uploads) and releasing slots.
    ///
    /// Mirrors `Controller.handleDestroy`.
    pub fn handle_destroy(
        &self,
        context: Arc<dyn RpcCallContext>,
        req: DestroyWorkerSlots,
    ) -> Result<()> {
        let (application_id, _) = split_shuffle_key(&req.shuffle_key).map_err(|err| {
            CelebornError::runtime(format!(
                "Invalid shuffle key '{}' in DestroyWorkerSlots: {err}",
                req.shuffle_key
            ))
        })?;
        self.check_auth(context.as_ref(), application_id)?;

        if req.mock_failure {
            context.reply_transport(
                DestroyWorkerSlotsResponse {
                    status: StatusCode::DestroySlotsMockFailure,
                    failed_primaries: req.primary_locations,
                    failed_replicas: req.replica_locations,
                }
                .to_transport_message(),
            );
            return Ok(());
        }

        if !self
            .state
            .partition_location_info()
            .contains_shuffle(&req.shuffle_key)
        {
            warn!(
                shuffle_key = %req.shuffle_key,
                "Shuffle {} not registered!",
                req.shuffle_key
            );
            context.reply_transport(
                DestroyWorkerSlotsResponse {
                    status: StatusCode::ShuffleUnregistered,
                    failed_primaries: req.primary_locations,
                    failed_replicas: req.replica_locations,
                }
                .to_transport_message(),
            );
            return Ok(());
        }

        debug!(
            shuffle_key = %req.shuffle_key,
            primary_ids = ?req.primary_locations,
            replica_ids = ?req.replica_locations,
            "[handleDestroy] destroying slots"
        );

        let storage_manager = self.state.storage_manager();
        let mut failed_primaries = Vec::new();
        let mut failed_replicas = Vec::new();

        if !req.primary_locations.is_empty() {
            for unique_id in &req.primary_locations {
                let file_name = PartitionLocation::file_name_for(unique_id, PartitionMode::Primary);
                match storage_manager.as_ref() {
                    Some(sm) => {
                        sm.clean_file(&req.shuffle_key, &file_name);
                    }
                    None => {
                        failed_primaries.push(unique_id.clone());
                        debug!(
                            shuffle_key = %req.shuffle_key,
                            unique_id = %unique_id,
                            "Destroy primary file {unique_id} failed: StorageManager not attached"
                        );
                    }
                }
            }
            let removed_working = self
                .working_partitions
                .remove_primary_partitions(&req.shuffle_key, &req.primary_locations);
            for wp in removed_working {
                let writer = wp.file_writer();
                if !writer.is_closed() {
                    writer.destroy(io::Error::other(format!(
                        "Destroy primary FileWriter {writer} for {}",
                        req.shuffle_key
                    )));
                }
            }
            let (release_primary_slots, _) = self
                .state
                .partition_location_info()
                .remove_primary_partitions(&req.shuffle_key, &req.primary_locations);
            self.state
                .release_slots(&req.shuffle_key, &release_primary_slots);
        }

        if !req.replica_locations.is_empty() {
            for unique_id in &req.replica_locations {
                let file_name = PartitionLocation::file_name_for(unique_id, PartitionMode::Replica);
                match storage_manager.as_ref() {
                    Some(sm) => {
                        sm.clean_file(&req.shuffle_key, &file_name);
                    }
                    None => {
                        failed_replicas.push(unique_id.clone());
                        debug!(
                            shuffle_key = %req.shuffle_key,
                            unique_id = %unique_id,
                            "Destroy replica file {unique_id} failed: StorageManager not attached"
                        );
                    }
                }
            }
            let removed_working = self
                .working_partitions
                .remove_replica_partitions(&req.shuffle_key, &req.replica_locations);
            for wp in removed_working {
                let writer = wp.file_writer();
                if !writer.is_closed() {
                    writer.destroy(io::Error::other(format!(
                        "Destroy replica FileWriter {writer} for {}",
                        req.shuffle_key
                    )));
                }
            }
            let (release_replica_slots, _) = self
                .state
                .partition_location_info()
                .remove_replica_partitions(&req.shuffle_key, &req.replica_locations);
            self.state
                .release_slots(&req.shuffle_key, &release_replica_slots);
        }

        if failed_primaries.is_empty() && failed_replicas.is_empty() {
            info!(
                shuffle_key = %req.shuffle_key,
                primaries = req.primary_locations.len(),
                replicas = req.replica_locations.len(),
                "Destroy {} primary location and {} replica locations for {} successfully.",
                req.primary_locations.len(),
                req.replica_locations.len(),
                req.shuffle_key
            );
            context.reply_transport(
                DestroyWorkerSlotsResponse {
                    status: StatusCode::Success,
                    failed_primaries: Vec::new(),
                    failed_replicas: Vec::new(),
                }
                .to_transport_message(),
            );
        } else {
            info!(
                shuffle_key = %req.shuffle_key,
                failed_primaries = failed_primaries.len(),
                total_primaries = req.primary_locations.len(),
                failed_replicas = failed_replicas.len(),
                total_replicas = req.replica_locations.len(),
                "Destroy {}/{} primary location and {}/{} replica location for {} PartialSuccess.",
                failed_primaries.len(),
                req.primary_locations.len(),
                failed_replicas.len(),
                req.replica_locations.len(),
                req.shuffle_key
            );
            context.reply_transport(
                DestroyWorkerSlotsResponse {
                    status: StatusCode::PartialSuccess,
                    failed_primaries,
                    failed_replicas,
                }
                .to_transport_message(),
            );
        }
        Ok(())
    }
}

impl RpcEndpoint for Controller {
    fn rpc_env(&self) -> Option<Arc<dyn RpcEnv>> {
        self.rpc_env.read().as_ref().and_then(Weak::upgrade)
    }

    fn endpoint_name(&self) -> Option<&str> {
        Some(RpcNameConstants::WORKER_EP)
    }

    fn on_start(&self) {
        self.start_commit_timeout_checker();
    }

    fn on_stop(&self) {
        self.stop_commit_timeout_checker();
    }

    fn receive_and_reply(
        &self,
        message: RpcWireMessage,
        context: Arc<dyn RpcCallContext>,
    ) -> Result<()> {
        let RpcWireMessage::TransportMessage(tm) = message else {
            return Err(CelebornError::celeborn(format!(
                "Controller ({}) received unsupported non-TransportMessage RPC: {message:?}",
                RpcNameConstants::WORKER_EP
            )));
        };

        let msg_type = tm.message_type().ok_or_else(|| {
            CelebornError::celeborn(format!(
                "Controller received unknown TransportMessage type: {}",
                tm.message_type_value()
            ))
        })?;

        match msg_type {
            MessageType::ReserveSlots => {
                let req = ReserveSlots::from_transport_message(&tm).map_err(|err| {
                    CelebornError::celeborn(format!("Failed to decode ReserveSlots: {err}"))
                })?;
                self.handle_reserve_slots(context, req)
            }
            MessageType::CommitFiles => {
                let req = CommitFiles::from_transport_message(&tm).map_err(|err| {
                    CelebornError::celeborn(format!("Failed to decode CommitFiles: {err}"))
                })?;
                self.handle_commit_files(context, req)
            }
            MessageType::Destroy => {
                let req = DestroyWorkerSlots::from_transport_message(&tm).map_err(|err| {
                    CelebornError::celeborn(format!("Failed to decode DestroyWorkerSlots: {err}"))
                })?;
                self.handle_destroy(context, req)
            }
            other => Err(CelebornError::celeborn(format!(
                "Controller ({}) does not handle message type {other:?}",
                RpcNameConstants::WORKER_EP
            ))),
        }
    }
}

// ============================================================================
// InternalRpcEndpoint (WorkerInternalEndpoint)
// ============================================================================

/// Internal RPC endpoint (`WorkerInternalEndpoint`) receiving Master-to-Worker internal
/// control messages such as proactive [`PbApplicationMeta`] SASL secret pushes.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.InternalRpcEndpoint`.
pub struct InternalRpcEndpoint {
    rpc_env: RwLock<Option<Weak<dyn RpcEnv>>>,
    conf: CelebornConf,
    secret_registry: Arc<dyn SecretRegistry>,
}

impl fmt::Debug for InternalRpcEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InternalRpcEndpoint")
            .field("endpoint_name", &RpcNameConstants::WORKER_INTERNAL_EP)
            .finish()
    }
}

impl InternalRpcEndpoint {
    /// Creates a new [`InternalRpcEndpoint`] backed by `secret_registry`.
    pub fn new(conf: CelebornConf, secret_registry: Arc<dyn SecretRegistry>) -> Self {
        Self {
            rpc_env: RwLock::new(None),
            conf,
            secret_registry,
        }
    }

    /// Creates a new [`InternalRpcEndpoint`] attached to `rpc_env` via a weak reference.
    pub fn with_rpc_env(
        rpc_env: &Arc<dyn RpcEnv>,
        conf: CelebornConf,
        secret_registry: Arc<dyn SecretRegistry>,
    ) -> Self {
        Self {
            rpc_env: RwLock::new(Some(Arc::downgrade(rpc_env))),
            conf,
            secret_registry,
        }
    }

    /// Attaches the owning [`RpcEnv`] via a weak reference.
    pub fn attach_rpc_env(&self, rpc_env: &Arc<dyn RpcEnv>) {
        *self.rpc_env.write() = Some(Arc::downgrade(rpc_env));
    }

    /// Returns a reference to this endpoint's [`CelebornConf`].
    #[inline]
    pub fn conf(&self) -> &CelebornConf {
        &self.conf
    }

    /// Returns the attached [`SecretRegistry`].
    #[inline]
    pub fn secret_registry(&self) -> &Arc<dyn SecretRegistry> {
        &self.secret_registry
    }

    /// Processes a proactive [`PbApplicationMeta`] push from Master, registering the
    /// application secret if it is not already registered.
    pub fn handle_application_meta(&self, meta: &PbApplicationMeta) -> Result<()> {
        let app_id = &meta.app_id;
        let secret = &meta.secret;
        if !self.secret_registry.is_registered(app_id) {
            info!(
                app_id = %app_id,
                "Received application meta for {app_id} from the Master."
            );
            match self.secret_registry.register(app_id, secret) {
                Ok(()) => {}
                Err(SaslError::AppAlreadyRegistered(_)) => {
                    debug!(
                        app_id = %app_id,
                        "Application meta for {app_id} was already registered concurrently."
                    );
                }
                Err(err) => {
                    return Err(CelebornError::runtime(format!(
                        "Failed to register application meta for {app_id}: {err}"
                    )));
                }
            }
        }
        Ok(())
    }
}

impl RpcEndpoint for InternalRpcEndpoint {
    fn rpc_env(&self) -> Option<Arc<dyn RpcEnv>> {
        self.rpc_env.read().as_ref().and_then(Weak::upgrade)
    }

    fn endpoint_name(&self) -> Option<&str> {
        Some(RpcNameConstants::WORKER_INTERNAL_EP)
    }

    fn on_disconnected(&self, address: &RpcAddress) {
        debug!(address = %address, "Client {address} got disconnected.");
    }

    fn receive(&self, message: RpcWireMessage) -> Result<()> {
        let RpcWireMessage::TransportMessage(tm) = message else {
            warn!(
                endpoint = RpcNameConstants::WORKER_INTERNAL_EP,
                "Ignoring unexpected non-TransportMessage payload: {message:?}"
            );
            return Ok(());
        };

        match tm.message_type() {
            Some(MessageType::ApplicationMeta) => {
                let pb: PbApplicationMeta = tm.parse_payload().map_err(|err| {
                    CelebornError::celeborn(format!("Failed to decode PbApplicationMeta: {err}"))
                })?;
                self.handle_application_meta(&pb)
            }
            Some(other) => {
                warn!(
                    endpoint = RpcNameConstants::WORKER_INTERNAL_EP,
                    message_type = ?other,
                    "Ignoring unsupported message type on InternalRpcEndpoint"
                );
                Ok(())
            }
            None => Err(CelebornError::celeborn(format!(
                "InternalRpcEndpoint received unknown TransportMessage type: {}",
                tm.message_type_value()
            ))),
        }
    }
}

// ============================================================================
// Unit & Integration Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::atomic::AtomicI64;

    use bytes::{BufMut, Bytes, BytesMut};
    use celeborn_common::conf::entries;
    use celeborn_common::utils::S3ClientConfig;
    use celeborn_proto::domain::{DiskInfo, TransportModuleConstants, WorkerInfo};
    use celeborn_proto::pb::{PbCommitFilesResponse, PbReserveSlots};
    use celeborn_proto::TransportMessage;
    use celeborn_rpc::netty_rpc_env::NettyRpcEnv;
    use celeborn_rpc::rpc_core::{BoxFuture, RpcEnvConfig};
    use celeborn_rpc::secret_registry::WorkerSecretRegistryImpl;
    use celeborn_storage::remote::{
        RemoteStorageResult, S3Client, S3HttpRequest, S3HttpResponse, S3HttpTransport,
    };
    use celeborn_storage::storage_manager::StorageManagerOptions;
    use celeborn_transport::sasl::SecretRegistryImpl;
    use prost::Message as ProstMessage;
    use tempfile::TempDir;
    use tokio::sync::oneshot;

    use super::*;

    // -----------------------------------------------------------------------
    // Test helpers
    // -----------------------------------------------------------------------

    struct RecordingCallContext {
        client_id: Option<String>,
        sender: Option<RpcAddress>,
        reply_tx: Mutex<Option<oneshot::Sender<std::result::Result<RpcWireMessage, String>>>>,
        replies: Mutex<Vec<std::result::Result<RpcWireMessage, String>>>,
    }

    impl RecordingCallContext {
        fn new(
            client_id: Option<&str>,
        ) -> (
            Arc<Self>,
            oneshot::Receiver<std::result::Result<RpcWireMessage, String>>,
        ) {
            let (tx, rx) = oneshot::channel();
            let ctx = Arc::new(Self {
                client_id: client_id.map(str::to_string),
                sender: Some(RpcAddress::new("127.0.0.1", 50000)),
                reply_tx: Mutex::new(Some(tx)),
                replies: Mutex::new(Vec::new()),
            });
            (ctx, rx)
        }

        fn replies(&self) -> Vec<std::result::Result<RpcWireMessage, String>> {
            self.replies.lock().clone()
        }
    }

    impl RpcCallContext for RecordingCallContext {
        fn reply(&self, response: RpcWireMessage) {
            self.replies.lock().push(Ok(response.clone()));
            if let Some(tx) = self.reply_tx.lock().take() {
                let _ = tx.send(Ok(response));
            }
        }

        fn send_failure(&self, error: CelebornError) {
            let msg = error.to_string();
            self.replies.lock().push(Err(msg.clone()));
            if let Some(tx) = self.reply_tx.lock().take() {
                let _ = tx.send(Err(msg));
            }
        }

        fn sender_address(&self) -> Option<RpcAddress> {
            self.sender.clone()
        }

        fn client_id(&self) -> Option<String> {
            self.client_id.clone()
        }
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

    fn build_local_env(
        conf_tweaks: impl FnOnce(&mut CelebornConf),
    ) -> (
        TempDir,
        Arc<WorkerState>,
        Arc<StorageManager>,
        Arc<WorkerSource>,
    ) {
        let tmp = TempDir::new().expect("create temp dir");
        let mut conf = CelebornConf::new();
        conf.set(
            entries::WORKER_STORAGE_DIRS.key(),
            tmp.path().to_string_lossy().as_ref(),
        )
        .unwrap();
        conf.set(entries::WORKER_DISK_MONITOR_ENABLED.key(), "false")
            .unwrap();
        conf.set(entries::ACTIVE_STORAGE_TYPES.key(), "HDD")
            .unwrap();
        conf_tweaks(&mut conf);

        let worker_source = Arc::new(WorkerSource::new(&conf));
        let options = StorageManagerOptions {
            register_with_memory_manager: false,
            start_background_tasks: false,
            update_disk_infos_on_init: true,
            runtime_handle: Handle::try_current().ok(),
            ..Default::default()
        };

        let storage_manager =
            StorageManager::with_options(conf.clone(), Arc::clone(&worker_source), options)
                .expect("init StorageManager");

        let mut disks = HashMap::new();
        for disk in storage_manager.all_disks_snapshot() {
            disks.insert(disk.mount_point.clone(), disk);
        }
        if disks.is_empty() {
            disks.insert(
                "/".to_string(),
                DiskInfo::new("/", 1024 * 1024 * 1024, 0, 0, 0),
            );
        }

        let worker_info = WorkerInfo::with_details(
            "127.0.0.1",
            9091,
            9092,
            9093,
            9094,
            9095,
            disks,
            HashMap::new(),
        );
        let state = WorkerState::new(conf, worker_info);
        state.set_storage_manager(Arc::clone(&storage_manager));
        state.set_worker_source(Arc::clone(&worker_source));
        (tmp, state, storage_manager, worker_source)
    }

    fn make_location(
        id: i32,
        epoch: i32,
        mode: PartitionMode,
        mount_point: &str,
        storage_type: StorageType,
    ) -> PartitionLocation {
        let mut loc = PartitionLocation::new(id, epoch, "127.0.0.1", 9091, 9092, 9093, 9094, mode);
        loc.storage_info = StorageInfo::with_mount_point(
            mount_point,
            storage_type,
            StorageInfo::get_available_types(&[storage_type]),
        );
        loc
    }

    fn default_mount_point(storage_manager: &StorageManager) -> String {
        storage_manager
            .all_disks_snapshot()
            .into_iter()
            .next()
            .map(|d| d.mount_point)
            .unwrap_or_else(|| "/".to_string())
    }

    // -----------------------------------------------------------------------
    // Mock S3 HTTP transport recording multipart upload & abort requests
    // -----------------------------------------------------------------------

    #[derive(Default)]
    struct MockS3Transport {
        requests: Mutex<Vec<(String, String)>>,
        aborted_upload_ids: Mutex<Vec<String>>,
    }

    impl MockS3Transport {
        fn new() -> Arc<Self> {
            Arc::new(Self::default())
        }

        fn aborted_uploads(&self) -> Vec<String> {
            self.aborted_upload_ids.lock().clone()
        }
    }

    impl S3HttpTransport for MockS3Transport {
        fn send(
            &self,
            request: S3HttpRequest,
        ) -> BoxFuture<'_, RemoteStorageResult<S3HttpResponse>> {
            let method = request.method.clone();
            let target = request.target.clone();
            self.requests.lock().push((method.clone(), target.clone()));

            let resp = if method == "POST" && target.contains("uploads") {
                let body = r#"<?xml version="1.0" encoding="UTF-8"?>
<InitiateMultipartUploadResult>
  <Bucket>test-bucket</Bucket>
  <Key>test-key</Key>
  <UploadId>upload-42</UploadId>
</InitiateMultipartUploadResult>"#;
                S3HttpResponse {
                    status: 200,
                    headers: Vec::new(),
                    body: Bytes::from_static(body.as_bytes()),
                }
            } else if method == "PUT" && target.contains("partNumber=") {
                S3HttpResponse {
                    status: 200,
                    headers: vec![("etag".to_string(), "\"etag-part-1\"".to_string())],
                    body: Bytes::new(),
                }
            } else if method == "DELETE" && target.contains("uploadId=") {
                if let Some(uid) = target
                    .split("uploadId=")
                    .nth(1)
                    .map(|s| s.split('&').next().unwrap_or(s).to_string())
                {
                    self.aborted_upload_ids.lock().push(uid);
                }
                S3HttpResponse {
                    status: 204,
                    headers: Vec::new(),
                    body: Bytes::new(),
                }
            } else if method == "POST" && target.contains("uploadId=") {
                let body = r#"<?xml version="1.0" encoding="UTF-8"?>
<CompleteMultipartUploadResult>
  <Bucket>test-bucket</Bucket>
  <Key>test-key</Key>
  <ETag>"etag-final"</ETag>
</CompleteMultipartUploadResult>"#;
                S3HttpResponse {
                    status: 200,
                    headers: Vec::new(),
                    body: Bytes::from_static(body.as_bytes()),
                }
            } else if method == "HEAD" {
                S3HttpResponse {
                    status: 404,
                    headers: Vec::new(),
                    body: Bytes::new(),
                }
            } else {
                S3HttpResponse {
                    status: 200,
                    headers: Vec::new(),
                    body: Bytes::new(),
                }
            };

            Box::pin(async move { Ok(resp) })
        }
    }

    // -----------------------------------------------------------------------
    // ReserveSlots tests
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn reserve_slots_unpacks_packed_locations_and_updates_state() {
        let (_tmp, state, sm, ws) = build_local_env(|_| {});
        let mount = default_mount_point(&sm);
        let controller = Controller::new(Arc::clone(&state));

        let mut p0 = make_location(0, 0, PartitionMode::Primary, &mount, StorageType::Hdd);
        let r0 = make_location(0, 0, PartitionMode::Replica, &mount, StorageType::Hdd);
        p0.set_peer(Some(r0.clone()));
        let mut r1 = make_location(1, 0, PartitionMode::Replica, &mount, StorageType::Hdd);
        let p1 = make_location(1, 0, PartitionMode::Primary, &mount, StorageType::Hdd);
        r1.set_peer(Some(p1));

        let req = ReserveSlots {
            application_id: "app-packed".to_string(),
            shuffle_id: 7,
            primary_locations: vec![p0.clone()],
            replica_locations: vec![r1.clone()],
            split_threshold: 1024 * 1024,
            split_mode: PartitionSplitMode::Soft,
            partition_type: PartitionType::Reduce,
            range_read_filter: true,
            user_identifier: UserIdentifier::new("tenant-a", "alice").unwrap(),
            push_data_timeout: 45_000,
            partition_split_enabled: true,
            is_segment_granularity_visible: false,
        };

        // Verify wire serialization actually uses PbPackedPartitionLocationsPair.
        let pb = req.to_pb().expect("encode ReserveSlots");
        assert!(pb.primary_locations.is_empty());
        assert!(pb.replica_locations.is_empty());
        assert!(pb.partition_locations_pair.is_some());

        let tm = req.to_transport_message().expect("to TransportMessage");
        let (ctx, rx) = RecordingCallContext::new(Some("app-packed"));
        controller
            .receive_and_reply(RpcWireMessage::TransportMessage(tm), ctx)
            .expect("handle packed ReserveSlots");

        let reply = rx.await.expect("receive reply").expect("ok reply");
        let RpcWireMessage::TransportMessage(reply_tm) = reply else {
            panic!("expected TransportMessage reply");
        };
        let resp =
            ReserveSlotsResponse::from_transport_message(&reply_tm).expect("decode response");
        assert_eq!(resp.status, StatusCode::Success);

        let shuffle_key = "app-packed-7";
        assert!(state
            .partition_location_info()
            .contains_shuffle(shuffle_key));
        assert!(state
            .partition_location_info()
            .get_primary_location(shuffle_key, "0-0")
            .is_some());
        assert!(state
            .partition_location_info()
            .get_replica_location(shuffle_key, "1-0")
            .is_some());
        assert!(controller
            .working_partitions()
            .get_primary_writer(shuffle_key, "0-0")
            .is_some());
        assert!(controller
            .working_partitions()
            .get_replica_writer(shuffle_key, "1-0")
            .is_some());
        assert_eq!(
            state.partition_type_or_default(shuffle_key),
            PartitionType::Reduce
        );
        assert_eq!(state.push_data_timeout_ms(shuffle_key, 120_000), 45_000);
        assert_eq!(state.worker_info_snapshot().used_slots(), 2);
        assert_eq!(ws.get_counter_count(WorkerSource::SLOTS_ALLOCATED), 2);
    }

    #[tokio::test]
    async fn reserve_slots_supports_legacy_unpacked_pb_and_idempotent_retry() {
        let (_tmp, state, sm, _) = build_local_env(|_| {});
        let mount = default_mount_point(&sm);
        let controller = Controller::new(Arc::clone(&state));

        let p0 = make_location(0, 0, PartitionMode::Primary, &mount, StorageType::Hdd);
        let pb = PbReserveSlots {
            application_id: "app-legacy".to_string(),
            shuffle_id: 1,
            primary_locations: vec![
                celeborn_proto::pb_serde::to_pb_partition_location(&p0).expect("encode location")
            ],
            replica_locations: Vec::new(),
            split_threshold: 64 * 1024,
            split_mode: PartitionSplitMode::Hard.as_i32(),
            partition_type: PartitionType::Reduce.value(),
            range_read_filter: false,
            user_identifier: Some(celeborn_proto::pb_serde::to_pb_user_identifier(
                &UserIdentifier::default(),
            )),
            push_data_timeout: 0, // falls back to defaultPushDataTimeout
            partition_split_enabled: true,
            available_storage_types: 0,
            partition_locations_pair: None,
            is_segment_granularity_visible: false,
        };
        let tm = TransportMessage::from_proto(MessageType::ReserveSlots, &pb);

        let (ctx1, rx1) = RecordingCallContext::new(None);
        controller
            .receive_and_reply(RpcWireMessage::TransportMessage(tm.clone()), ctx1)
            .expect("first reserve");
        let RpcWireMessage::TransportMessage(r1) = rx1.await.unwrap().unwrap() else {
            panic!("expected TransportMessage");
        };
        assert_eq!(
            ReserveSlotsResponse::from_transport_message(&r1)
                .unwrap()
                .status,
            StatusCode::Success
        );

        let first_writer = controller
            .working_partitions()
            .get_primary_writer("app-legacy-1", "0-0")
            .expect("writer present");

        // Second reserve with identical uniqueId reuses the existing PartitionDataWriter.
        let (ctx2, rx2) = RecordingCallContext::new(None);
        controller
            .receive_and_reply(RpcWireMessage::TransportMessage(tm), ctx2)
            .expect("retry reserve");
        let RpcWireMessage::TransportMessage(r2) = rx2.await.unwrap().unwrap() else {
            panic!("expected TransportMessage");
        };
        assert_eq!(
            ReserveSlotsResponse::from_transport_message(&r2)
                .unwrap()
                .status,
            StatusCode::Success
        );
        let second_writer = controller
            .working_partitions()
            .get_primary_writer("app-legacy-1", "0-0")
            .expect("writer still present");
        assert!(Arc::ptr_eq(&first_writer, &second_writer));
        assert_eq!(
            state.push_data_timeout_ms("app-legacy-1", -1),
            state.conf().push_data_timeout_ms().unwrap()
        );
    }

    #[tokio::test]
    async fn reserve_slots_parallel_writer_creation_succeeds() {
        let (_tmp, state, sm, _) = build_local_env(|conf| {
            conf.set(entries::WORKER_WRITER_CREATE_PARALLEL_ENABLED.key(), "true")
                .unwrap();
            conf.set(entries::WORKER_WRITER_CREATE_PARALLEL_THREADS.key(), "4")
                .unwrap();
            conf.set(entries::WORKER_WRITER_CREATE_PARALLEL_TIMEOUT.key(), "30s")
                .unwrap();
        });
        let mount = default_mount_point(&sm);
        let controller = Controller::new(Arc::clone(&state));

        let primaries: Vec<PartitionLocation> = (0..8)
            .map(|i| make_location(i, 0, PartitionMode::Primary, &mount, StorageType::Hdd))
            .collect();
        let replicas: Vec<PartitionLocation> = (8..12)
            .map(|i| make_location(i, 0, PartitionMode::Replica, &mount, StorageType::Hdd))
            .collect();

        let req = ReserveSlots {
            application_id: "app-par".to_string(),
            shuffle_id: 2,
            primary_locations: primaries,
            replica_locations: replicas,
            split_threshold: 1024 * 1024,
            split_mode: PartitionSplitMode::Soft,
            partition_type: PartitionType::Reduce,
            range_read_filter: false,
            user_identifier: UserIdentifier::default(),
            push_data_timeout: 30_000,
            partition_split_enabled: true,
            is_segment_granularity_visible: false,
        };

        let (ctx, rx) = RecordingCallContext::new(None);
        controller
            .handle_reserve_slots(ctx, req)
            .expect("parallel reserve");
        let RpcWireMessage::TransportMessage(r) = rx.await.unwrap().unwrap() else {
            panic!("expected TransportMessage");
        };
        assert_eq!(
            ReserveSlotsResponse::from_transport_message(&r)
                .unwrap()
                .status,
            StatusCode::Success
        );
        for i in 0..8 {
            assert!(controller
                .working_partitions()
                .get_primary_writer("app-par-2", &format!("{i}-0"))
                .is_some());
        }
        for i in 8..12 {
            assert!(controller
                .working_partitions()
                .get_replica_writer("app-par-2", &format!("{i}-0"))
                .is_some());
        }
        assert_eq!(state.worker_info_snapshot().used_slots(), 12);
    }

    #[tokio::test]
    async fn reserve_slots_checks_shutdown_dirs_and_sasl_auth() {
        let (_tmp, state, sm, _) = build_local_env(|_| {});
        let mount = default_mount_point(&sm);
        let controller = Controller::new(Arc::clone(&state));

        let req = ReserveSlots {
            application_id: "app-owner".to_string(),
            shuffle_id: 0,
            primary_locations: vec![make_location(
                0,
                0,
                PartitionMode::Primary,
                &mount,
                StorageType::Hdd,
            )],
            replica_locations: Vec::new(),
            split_threshold: 1024,
            split_mode: PartitionSplitMode::Soft,
            partition_type: PartitionType::Reduce,
            range_read_filter: false,
            user_identifier: UserIdentifier::default(),
            push_data_timeout: 10_000,
            partition_split_enabled: true,
            is_segment_granularity_visible: false,
        };

        // 1. Cross-app SASL mismatch must fail auth before touching state.
        let (bad_ctx, _) = RecordingCallContext::new(Some("app-intruder"));
        let err = controller
            .handle_reserve_slots(bad_ctx, req.clone())
            .expect_err("cross-app ReserveSlots must fail auth");
        assert!(err
            .to_string()
            .contains("Client for app-intruder not authorized for application app-owner."));

        // 2. Worker shutdown returns WORKER_SHUTDOWN.
        state.set_shutdown(true);
        let (shut_ctx, shut_rx) = RecordingCallContext::new(Some("app-owner"));
        controller
            .handle_reserve_slots(shut_ctx, req.clone())
            .expect("shutdown reserve replies cleanly");
        let RpcWireMessage::TransportMessage(r) = shut_rx.await.unwrap().unwrap() else {
            panic!("expected TransportMessage");
        };
        assert_eq!(
            ReserveSlotsResponse::from_transport_message(&r)
                .unwrap()
                .status,
            StatusCode::WorkerShutdown
        );

        // 3. No available working dirs returns NO_AVAILABLE_WORKING_DIR.
        let bare_worker_info = WorkerInfo::new("127.0.0.1", 9091, 9092, 9093, 9094);
        let bare_state = WorkerState::new(CelebornConf::new(), bare_worker_info);
        let bare_controller = Controller::new(bare_state);
        let (no_dir_ctx, no_dir_rx) = RecordingCallContext::new(Some("app-owner"));
        bare_controller
            .handle_reserve_slots(no_dir_ctx, req)
            .expect("no-dir reserve replies cleanly");
        let RpcWireMessage::TransportMessage(r2) = no_dir_rx.await.unwrap().unwrap() else {
            panic!("expected TransportMessage");
        };
        assert_eq!(
            ReserveSlotsResponse::from_transport_message(&r2)
                .unwrap()
                .status,
            StatusCode::NoAvailableWorkingDir
        );
    }

    // -----------------------------------------------------------------------
    // CommitFiles tests (RoaringBitmap, idempotency, epoch cache, partial failure)
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn commit_files_persists_roaring_bitmap_releases_slots_and_caches_epoch() {
        let (_tmp, state, sm, _) = build_local_env(|conf| {
            // Set minPartitionSizeToEstimate small so written partitions count in total_written.
            conf.set(entries::ESTIMATED_PARTITION_SIZE_MIN_SIZE.key(), "16")
                .unwrap();
        });
        let mount = default_mount_point(&sm);
        let controller = Controller::new(Arc::clone(&state));

        let p0 = make_location(0, 0, PartitionMode::Primary, &mount, StorageType::Hdd);
        let p_empty = make_location(1, 0, PartitionMode::Primary, &mount, StorageType::Hdd);
        let r0 = make_location(2, 0, PartitionMode::Replica, &mount, StorageType::Hdd);

        let reserve_req = ReserveSlots {
            application_id: "app-commit".to_string(),
            shuffle_id: 3,
            primary_locations: vec![p0, p_empty],
            replica_locations: vec![r0],
            split_threshold: 1024 * 1024,
            split_mode: PartitionSplitMode::Soft,
            partition_type: PartitionType::Reduce,
            range_read_filter: true,
            user_identifier: UserIdentifier::default(),
            push_data_timeout: 30_000,
            partition_split_enabled: true,
            is_segment_granularity_visible: false,
        };
        let (r_ctx, r_rx) = RecordingCallContext::new(Some("app-commit"));
        controller
            .handle_reserve_slots(r_ctx, reserve_req)
            .expect("reserve");
        let _ = r_rx.await.unwrap().unwrap();

        let shuffle_key = "app-commit-3";
        let pw0 = controller
            .working_partitions()
            .get_primary_writer(shuffle_key, "0-0")
            .unwrap();
        let rw0 = controller
            .working_partitions()
            .get_replica_writer(shuffle_key, "2-0")
            .unwrap();

        // Write reduce batches with map IDs 3 and 7 to primary 0-0, and map ID 11 to replica 2-0.
        // Leave primary 1-0 empty.
        pw0.write(make_reduce_batch(3, 0, 1, b"primary-payload-1"))
            .unwrap();
        pw0.write(make_reduce_batch(7, 1, 2, b"primary-payload-2"))
            .unwrap();
        rw0.write(make_reduce_batch(11, 0, 1, b"replica-payload-1"))
            .unwrap();

        // Cross-app SASL check on CommitFiles must fail.
        let commit_req = CommitFiles {
            application_id: "app-commit".to_string(),
            shuffle_id: 3,
            primary_ids: vec!["0-0".to_string(), "1-0".to_string()],
            replica_ids: vec!["2-0".to_string()],
            map_attempts: vec![-1, 0, -1, 2],
            epoch: 10,
            mock_failure: false,
        };
        let (bad_ctx, _) = RecordingCallContext::new(Some("wrong-app"));
        assert!(controller
            .handle_commit_files(bad_ctx, commit_req.clone())
            .is_err());

        // Authorized CommitFiles.
        let (c_ctx, c_rx) = RecordingCallContext::new(Some("app-commit"));
        controller
            .handle_commit_files(c_ctx, commit_req.clone())
            .expect("commit");
        let RpcWireMessage::TransportMessage(c_tm) = c_rx.await.unwrap().unwrap() else {
            panic!("expected TransportMessage");
        };

        // Verify protobuf wire round-trip including portable RoaringBitmap bytes.
        let pb_resp = PbCommitFilesResponse::decode(c_tm.payload()).expect("decode pb");
        assert!(pb_resp.map_id_bitmap.contains_key("0-0"));
        assert!(pb_resp.map_id_bitmap.contains_key("2-0"));

        let resp = CommitFilesResponse::from_transport_message(&c_tm).expect("decode response");
        assert_eq!(resp.status, StatusCode::Success);
        assert_eq!(resp.committed_primary_ids, vec!["0-0".to_string()]);
        assert_eq!(resp.committed_replica_ids, vec!["2-0".to_string()]);
        assert!(resp.failed_primary_ids.is_empty());
        assert!(resp.failed_replica_ids.is_empty());
        assert!(resp.committed_primary_storage_infos.contains_key("0-0"));
        assert!(!resp.committed_primary_storage_infos.contains_key("1-0"));
        assert!(resp.committed_replica_storage_infos.contains_key("2-0"));
        assert!(resp.total_written > 0);
        assert_eq!(resp.file_count, 2);

        let bm_p0 = resp.committed_map_id_bitmap.get("0-0").unwrap();
        assert!(bm_p0.contains(3));
        assert!(bm_p0.contains(7));
        assert_eq!(bm_p0.len(), 2);

        let bm_r0 = resp.committed_map_id_bitmap.get("2-0").unwrap();
        assert!(bm_r0.contains(11));
        assert_eq!(bm_r0.len(), 1);

        // Slots and working partitions must be released.
        assert_eq!(state.worker_info_snapshot().used_slots(), 0);
        assert!(controller
            .working_partitions()
            .get_primary(shuffle_key, "0-0")
            .is_none());
        assert!(controller
            .working_partitions()
            .get_replica(shuffle_key, "2-0")
            .is_none());

        // MapperAttempts recorded properly.
        let attempts = state
            .shuffle_mapper_attempts()
            .get(shuffle_key)
            .expect("mapper attempts stored")
            .snapshot();
        assert_eq!(attempts, vec![-1, 0, -1, 2]);

        // Even if partitionLocationInfo removes the shuffle key later, replaying the same epoch
        // returns the exact cached response idempotently!
        state.partition_location_info().remove_shuffle(shuffle_key);
        let (replay_ctx, replay_rx) = RecordingCallContext::new(Some("app-commit"));
        controller
            .handle_commit_files(replay_ctx, commit_req)
            .expect("idempotent replay");
        let RpcWireMessage::TransportMessage(replay_tm) = replay_rx.await.unwrap().unwrap() else {
            panic!("expected TransportMessage");
        };
        let replay_resp = CommitFilesResponse::from_transport_message(&replay_tm).unwrap();
        assert_eq!(replay_resp, resp);
    }

    #[tokio::test]
    async fn commit_files_handles_mock_failure_unregistered_and_partial_success() {
        let (_tmp, state, sm, _) = build_local_env(|_| {});
        let mount = default_mount_point(&sm);
        let controller = Controller::new(Arc::clone(&state));

        // 1. Mock failure
        let (ctx_mock, rx_mock) = RecordingCallContext::new(None);
        controller
            .handle_commit_files(
                ctx_mock,
                CommitFiles {
                    application_id: "app-m".to_string(),
                    shuffle_id: 1,
                    primary_ids: vec!["0-0".to_string()],
                    replica_ids: vec!["1-0".to_string()],
                    map_attempts: vec![0],
                    epoch: 0,
                    mock_failure: true,
                },
            )
            .unwrap();
        let RpcWireMessage::TransportMessage(tm) = rx_mock.await.unwrap().unwrap() else {
            panic!("expected TransportMessage");
        };
        let resp = CommitFilesResponse::from_transport_message(&tm).unwrap();
        assert_eq!(resp.status, StatusCode::CommitFilesMockFailure);
        assert_eq!(resp.failed_primary_ids, vec!["0-0".to_string()]);
        assert_eq!(resp.failed_replica_ids, vec!["1-0".to_string()]);

        // 2. Unregistered shuffle
        let (ctx_unreg, rx_unreg) = RecordingCallContext::new(None);
        controller
            .handle_commit_files(
                ctx_unreg,
                CommitFiles {
                    application_id: "app-missing".to_string(),
                    shuffle_id: 9,
                    primary_ids: vec!["0-0".to_string()],
                    replica_ids: Vec::new(),
                    map_attempts: vec![0],
                    epoch: 0,
                    mock_failure: false,
                },
            )
            .unwrap();
        let RpcWireMessage::TransportMessage(tm) = rx_unreg.await.unwrap().unwrap() else {
            panic!("expected TransportMessage");
        };
        let resp = CommitFilesResponse::from_transport_message(&tm).unwrap();
        assert_eq!(resp.status, StatusCode::ShuffleUnregistered);

        // 3. Partial success when one primary exists and one does not.
        let p0 = make_location(0, 0, PartitionMode::Primary, &mount, StorageType::Hdd);
        let (r_ctx, r_rx) = RecordingCallContext::new(None);
        controller
            .handle_reserve_slots(
                r_ctx,
                ReserveSlots {
                    application_id: "app-partial".to_string(),
                    shuffle_id: 4,
                    primary_locations: vec![p0],
                    replica_locations: Vec::new(),
                    split_threshold: 1024 * 1024,
                    split_mode: PartitionSplitMode::Soft,
                    partition_type: PartitionType::Reduce,
                    range_read_filter: false,
                    user_identifier: UserIdentifier::default(),
                    push_data_timeout: 10_000,
                    partition_split_enabled: true,
                    is_segment_granularity_visible: false,
                },
            )
            .unwrap();
        let _ = r_rx.await.unwrap().unwrap();

        controller
            .working_partitions()
            .get_primary_writer("app-partial-4", "0-0")
            .unwrap()
            .write(make_reduce_batch(0, 0, 0, b"hello"))
            .unwrap();

        let (c_ctx, c_rx) = RecordingCallContext::new(None);
        controller
            .handle_commit_files(
                c_ctx,
                CommitFiles {
                    application_id: "app-partial".to_string(),
                    shuffle_id: 4,
                    primary_ids: vec!["0-0".to_string(), "99-0".to_string()],
                    replica_ids: Vec::new(),
                    map_attempts: vec![0],
                    epoch: 1,
                    mock_failure: false,
                },
            )
            .unwrap();
        let RpcWireMessage::TransportMessage(tm) = c_rx.await.unwrap().unwrap() else {
            panic!("expected TransportMessage");
        };
        let resp = CommitFilesResponse::from_transport_message(&tm).unwrap();
        assert_eq!(resp.status, StatusCode::PartialSuccess);
        assert_eq!(resp.committed_primary_ids, vec!["0-0".to_string()]);
        assert_eq!(resp.failed_primary_ids, vec!["99-0".to_string()]);
    }

    #[test]
    fn check_commit_timeout_matches_worker_suite_semantics() {
        let (_tmp, state, _sm, ws) = build_local_env(|conf| {
            conf.set(entries::WORKER_SHUFFLE_COMMIT_TIMEOUT.key(), "1000ms")
                .unwrap();
        });
        let now_ms = Arc::new(AtomicI64::new(10_000));
        let now_clone = Arc::clone(&now_ms);
        let controller = Controller::with_clock(
            Arc::clone(&state),
            Arc::new(WorkingPartitionRegistry::new()),
            Arc::new(move || now_clone.load(Ordering::Acquire)),
        );

        let shuffle_key = "app-1-0";
        let primary_ids = vec!["0".to_string(), "1".to_string()];
        let replica_ids = vec!["2".to_string(), "3".to_string()];

        let epoch_infos = Arc::new(EpochCommitInfoMap::new());
        state
            .shuffle_commit_infos()
            .insert(shuffle_key.to_string(), Arc::clone(&epoch_infos));
        let epoch_waits = Arc::new(EpochCommitWaitMap::new());
        state
            .shuffle_commit_time()
            .insert(shuffle_key.to_string(), Arc::clone(&epoch_waits));

        // epoch 0: INPROCESS (will time out later)
        let (ctx0, _rx0) = RecordingCallContext::new(None);
        epoch_infos.insert(
            0,
            Arc::new(Mutex::new(CommitInfo::new(
                Some(empty_commit_files_response(
                    StatusCode::CommitFileException,
                    primary_ids.clone(),
                    replica_ids.clone(),
                )),
                CommitStatus::InProcess,
            ))),
        );
        epoch_waits.insert(
            0,
            CommitWaitEntry::new(10_000, Arc::clone(&ctx0) as Arc<dyn RpcCallContext>),
        );

        // epoch 1: FINISHED before timeout
        let (ctx1, _rx1) = RecordingCallContext::new(None);
        epoch_infos.insert(
            1,
            Arc::new(Mutex::new(CommitInfo::new(
                Some(CommitFilesResponse {
                    status: StatusCode::Success,
                    committed_primary_ids: primary_ids.clone(),
                    committed_replica_ids: replica_ids.clone(),
                    failed_primary_ids: Vec::new(),
                    failed_replica_ids: Vec::new(),
                    committed_primary_storage_infos: HashMap::new(),
                    committed_replica_storage_infos: HashMap::new(),
                    committed_map_id_bitmap: HashMap::new(),
                    total_written: 0,
                    file_count: 0,
                }),
                CommitStatus::Finished,
            ))),
        );
        epoch_waits.insert(
            1,
            CommitWaitEntry::new(10_000, Arc::clone(&ctx1) as Arc<dyn RpcCallContext>),
        );

        // epoch 2: FINISHED, checked only after timeout has elapsed (must still reply SUCCESS!)
        let (ctx2, _rx2) = RecordingCallContext::new(None);
        epoch_infos.insert(
            2,
            Arc::new(Mutex::new(CommitInfo::new(
                Some(CommitFilesResponse {
                    status: StatusCode::Success,
                    committed_primary_ids: primary_ids.clone(),
                    committed_replica_ids: replica_ids.clone(),
                    failed_primary_ids: Vec::new(),
                    failed_replica_ids: Vec::new(),
                    committed_primary_storage_infos: HashMap::new(),
                    committed_replica_storage_infos: HashMap::new(),
                    committed_map_id_bitmap: HashMap::new(),
                    total_written: 0,
                    file_count: 0,
                }),
                CommitStatus::Finished,
            ))),
        );
        epoch_waits.insert(
            2,
            CommitWaitEntry::new(10_000, Arc::clone(&ctx2) as Arc<dyn RpcCallContext>),
        );

        // epoch 3: present in shuffle_commit_time, missing from shuffle_commit_infos
        let (ctx3, _rx3) = RecordingCallContext::new(None);
        epoch_waits.insert(
            3,
            CommitWaitEntry::new(10_000, Arc::clone(&ctx3) as Arc<dyn RpcCallContext>),
        );

        // shuffleKey2: present in shuffle_commit_time, missing from shuffle_commit_infos
        let shuffle_key2 = "app-2-0";
        let waits2 = Arc::new(EpochCommitWaitMap::new());
        let (ctx_orphan, _) = RecordingCallContext::new(None);
        waits2.insert(0, CommitWaitEntry::new(10_000, ctx_orphan));
        state
            .shuffle_commit_time()
            .insert(shuffle_key2.to_string(), waits2);

        // First sweep at t = 10_200 (before 1000ms timeout)
        now_ms.store(10_200, Ordering::Release);
        controller.check_commit_timeout();

        // epoch0 remains INPROCESS
        assert_eq!(
            epoch_infos.get(&0).unwrap().lock().status,
            CommitStatus::InProcess
        );
        assert!(epoch_waits.contains_key(&0));
        // epoch1 & epoch2 replied & removed
        assert!(!epoch_waits.contains_key(&1));
        assert!(!epoch_waits.contains_key(&2));
        // epoch3 & shuffleKey2 pruned
        assert!(!epoch_waits.contains_key(&3));
        assert!(!state.shuffle_commit_time().contains_key(shuffle_key2));

        // Re-insert epoch2 wait entry with old timestamp to test finished-after-timeout reply.
        let (ctx2_late, _rx2_late) = RecordingCallContext::new(None);
        epoch_waits.insert(
            2,
            CommitWaitEntry::new(10_000, Arc::clone(&ctx2_late) as Arc<dyn RpcCallContext>),
        );

        // Second sweep at t = 12_000 (after 1000ms timeout)
        now_ms.store(12_000, Ordering::Release);
        controller.check_commit_timeout();

        assert!(!epoch_waits.contains_key(&0));
        {
            let entry0 = epoch_infos.get(&0).unwrap();
            let info0 = entry0.lock();
            assert_eq!(info0.status, CommitStatus::Finished);
            assert_eq!(
                info0.response.as_ref().map(|r| r.status),
                Some(StatusCode::CommitFileException)
            );
            assert_eq!(
                info0.response.as_ref().unwrap().failed_primary_ids,
                primary_ids
            );
            assert_eq!(
                info0.response.as_ref().unwrap().failed_replica_ids,
                replica_ids
            );
        }
        assert_eq!(
            ws.get_counter_count(WorkerSource::COMMIT_FILES_FAIL_COUNT),
            1
        );

        // ctx0 received COMMIT_FILE_EXCEPTION
        let RpcWireMessage::TransportMessage(tm0) = ctx0.replies().pop().unwrap().unwrap() else {
            panic!("expected TransportMessage");
        };
        assert_eq!(
            CommitFilesResponse::from_transport_message(&tm0)
                .unwrap()
                .status,
            StatusCode::CommitFileException
        );

        // ctx2_late received SUCCESS even past timeout
        assert!(!epoch_waits.contains_key(&2));
        let RpcWireMessage::TransportMessage(tm2) = ctx2_late.replies().pop().unwrap().unwrap()
        else {
            panic!("expected TransportMessage");
        };
        assert_eq!(
            CommitFilesResponse::from_transport_message(&tm2)
                .unwrap()
                .status,
            StatusCode::Success
        );
    }

    #[tokio::test]
    async fn duplicate_in_process_commit_request_waits_and_gets_replied_by_checker() {
        let (_tmp, state, _sm, _) = build_local_env(|conf| {
            conf.set(entries::WORKER_SHUFFLE_COMMIT_TIMEOUT.key(), "5000ms")
                .unwrap();
        });
        let controller = Controller::new(Arc::clone(&state));
        let shuffle_key = "app-dup-1";

        // Pre-populate an InProcess epoch.
        let epoch_map = Arc::new(EpochCommitInfoMap::new());
        let commit_info = Arc::new(Mutex::new(CommitInfo::new(
            Some(empty_commit_files_response(
                StatusCode::CommitFileException,
                vec!["0-0".to_string()],
                Vec::new(),
            )),
            CommitStatus::InProcess,
        )));
        epoch_map.insert(5, Arc::clone(&commit_info));
        state
            .shuffle_commit_infos()
            .insert(shuffle_key.to_string(), epoch_map);

        let (dup_ctx, dup_rx) = RecordingCallContext::new(Some("app-dup"));
        controller
            .handle_commit_files(
                dup_ctx,
                CommitFiles {
                    application_id: "app-dup".to_string(),
                    shuffle_id: 1,
                    primary_ids: vec!["0-0".to_string()],
                    replica_ids: Vec::new(),
                    map_attempts: vec![0],
                    epoch: 5,
                    mock_failure: false,
                },
            )
            .unwrap();

        // Caller is queued in shuffle_commit_time.
        assert!(state
            .shuffle_commit_time()
            .get(shuffle_key)
            .unwrap()
            .contains_key(&5));

        // Transition commit_info to Finished and run check_commit_timeout.
        {
            let mut info = commit_info.lock();
            info.response = Some(CommitFilesResponse {
                status: StatusCode::Success,
                committed_primary_ids: vec!["0-0".to_string()],
                committed_replica_ids: Vec::new(),
                failed_primary_ids: Vec::new(),
                failed_replica_ids: Vec::new(),
                committed_primary_storage_infos: HashMap::new(),
                committed_replica_storage_infos: HashMap::new(),
                committed_map_id_bitmap: HashMap::new(),
                total_written: 128,
                file_count: 1,
            });
            info.status = CommitStatus::Finished;
        }
        controller.check_commit_timeout();

        let RpcWireMessage::TransportMessage(tm) = dup_rx.await.unwrap().unwrap() else {
            panic!("expected TransportMessage");
        };
        let resp = CommitFilesResponse::from_transport_message(&tm).unwrap();
        assert_eq!(resp.status, StatusCode::Success);
        assert_eq!(resp.committed_primary_ids, vec!["0-0".to_string()]);
    }

    // -----------------------------------------------------------------------
    // DestroyWorkerSlots tests (local active/committed + S3 multipart abort)
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn destroy_worker_slots_cleans_active_and_committed_local_files_and_checks_auth() {
        let (_tmp, state, sm, _) = build_local_env(|_| {});
        let mount = default_mount_point(&sm);
        let controller = Controller::new(Arc::clone(&state));

        let p0 = make_location(0, 0, PartitionMode::Primary, &mount, StorageType::Hdd);
        let p1 = make_location(1, 0, PartitionMode::Primary, &mount, StorageType::Hdd);
        let r0 = make_location(2, 0, PartitionMode::Replica, &mount, StorageType::Hdd);

        let (r_ctx, r_rx) = RecordingCallContext::new(Some("app-destroy"));
        controller
            .handle_reserve_slots(
                r_ctx,
                ReserveSlots {
                    application_id: "app-destroy".to_string(),
                    shuffle_id: 6,
                    primary_locations: vec![p0, p1],
                    replica_locations: vec![r0],
                    split_threshold: 1024 * 1024,
                    split_mode: PartitionSplitMode::Soft,
                    partition_type: PartitionType::Reduce,
                    range_read_filter: false,
                    user_identifier: UserIdentifier::default(),
                    push_data_timeout: 30_000,
                    partition_split_enabled: true,
                    is_segment_granularity_visible: false,
                },
            )
            .unwrap();
        let _ = r_rx.await.unwrap().unwrap();

        let shuffle_key = "app-destroy-6";
        let pw0 = controller
            .working_partitions()
            .get_primary_writer(shuffle_key, "0-0")
            .unwrap();
        let pw1 = controller
            .working_partitions()
            .get_primary_writer(shuffle_key, "1-0")
            .unwrap();
        let rw0 = controller
            .working_partitions()
            .get_replica_writer(shuffle_key, "2-0")
            .unwrap();

        let path_p0 = pw0.get_file_path();
        let path_p1 = pw1.get_file_path();
        let path_r0 = rw0.get_file_path();

        pw0.write(make_reduce_batch(0, 0, 0, b"committed-data"))
            .unwrap();
        pw1.write(make_reduce_batch(1, 0, 0, b"active-primary"))
            .unwrap();
        rw0.write(make_reduce_batch(2, 0, 0, b"active-replica"))
            .unwrap();

        // Commit p0 first so we test destroying BOTH a committed file (p0) and active writers (p1, r0).
        let (c_ctx, c_rx) = RecordingCallContext::new(Some("app-destroy"));
        controller
            .handle_commit_files(
                c_ctx,
                CommitFiles {
                    application_id: "app-destroy".to_string(),
                    shuffle_id: 6,
                    primary_ids: vec!["0-0".to_string()],
                    replica_ids: Vec::new(),
                    map_attempts: vec![0],
                    epoch: 0,
                    mock_failure: false,
                },
            )
            .unwrap();
        let _ = c_rx.await.unwrap().unwrap();
        assert!(std::path::Path::new(&path_p0).exists());

        // Cross-app auth check on DestroyWorkerSlots must fail.
        let destroy_req = DestroyWorkerSlots {
            shuffle_key: shuffle_key.to_string(),
            primary_locations: vec!["0-0".to_string(), "1-0".to_string()],
            replica_locations: vec!["2-0".to_string()],
            mock_failure: false,
        };
        let (bad_ctx, _) = RecordingCallContext::new(Some("other-app"));
        assert!(controller
            .handle_destroy(bad_ctx, destroy_req.clone())
            .is_err());

        // Mock failure path.
        let (mock_ctx, mock_rx) = RecordingCallContext::new(Some("app-destroy"));
        controller
            .handle_destroy(
                mock_ctx,
                DestroyWorkerSlots {
                    mock_failure: true,
                    ..destroy_req.clone()
                },
            )
            .unwrap();
        let RpcWireMessage::TransportMessage(mock_tm) = mock_rx.await.unwrap().unwrap() else {
            panic!("expected TransportMessage");
        };
        assert_eq!(
            DestroyWorkerSlotsResponse::from_transport_message(&mock_tm)
                .unwrap()
                .status,
            StatusCode::DestroySlotsMockFailure
        );

        // Authorized destroy cleans committed p0, active p1, and active r0.
        let (d_ctx, d_rx) = RecordingCallContext::new(Some("app-destroy"));
        controller.handle_destroy(d_ctx, destroy_req).unwrap();
        let RpcWireMessage::TransportMessage(d_tm) = d_rx.await.unwrap().unwrap() else {
            panic!("expected TransportMessage");
        };
        let d_resp = DestroyWorkerSlotsResponse::from_transport_message(&d_tm).unwrap();
        assert_eq!(d_resp.status, StatusCode::Success);
        assert!(d_resp.failed_primaries.is_empty());
        assert!(d_resp.failed_replicas.is_empty());

        assert!(pw1.is_closed());
        assert!(rw0.is_closed());
        assert!(!std::path::Path::new(&path_p0).exists());
        assert!(!std::path::Path::new(&path_p1).exists());
        assert!(!std::path::Path::new(&path_r0).exists());
        assert!(sm.get_file_info(shuffle_key, "0-0-0").is_none());
        assert!(sm.get_file_info(shuffle_key, "1-0-0").is_none());
        assert!(sm.get_file_info(shuffle_key, "2-0-1").is_none());
        assert_eq!(state.worker_info_snapshot().used_slots(), 0);

        // Unregistered shuffle returns SHUFFLE_UNREGISTERED.
        let (u_ctx, u_rx) = RecordingCallContext::new(Some("app-unknown"));
        controller
            .handle_destroy(
                u_ctx,
                DestroyWorkerSlots {
                    shuffle_key: "app-unknown-99".to_string(),
                    primary_locations: vec!["0-0".to_string()],
                    replica_locations: Vec::new(),
                    mock_failure: false,
                },
            )
            .unwrap();
        let RpcWireMessage::TransportMessage(u_tm) = u_rx.await.unwrap().unwrap() else {
            panic!("expected TransportMessage");
        };
        assert_eq!(
            DestroyWorkerSlotsResponse::from_transport_message(&u_tm)
                .unwrap()
                .status,
            StatusCode::ShuffleUnregistered
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn destroy_worker_slots_aborts_in_progress_s3_multipart_upload() {
        let transport = MockS3Transport::new();
        let s3_cfg = S3ClientConfig {
            dir: "s3a://test-bucket/celeborn".to_string(),
            bucket: "test-bucket".to_string(),
            prefix: "celeborn".to_string(),
            endpoint: Some("http://127.0.0.1:3900".to_string()),
            region: "garage".to_string(),
            access_key: Some("GKtest".to_string()),
            secret_key: Some("secret".to_string()),
            session_token: None,
            path_style_access: true,
            max_retries: 1,
            base_delay_ms: 10,
            max_backoff_ms: 50,
            properties: BTreeMap::new(),
        };

        let s3_client = Arc::new(
            S3Client::from_config(s3_cfg)
                .expect("create S3Client")
                .with_http_transport(Arc::clone(&transport) as Arc<dyn S3HttpTransport>),
        );

        let conf = CelebornConf::new();
        conf.set(entries::ACTIVE_STORAGE_TYPES.key(), "S3").unwrap();
        conf.set(entries::S3_DIR.key(), "s3a://test-bucket/celeborn")
            .unwrap();
        conf.set(entries::S3_ENDPOINT_REGION.key(), "garage")
            .unwrap();
        conf.set("celeborn.hadoop.fs.s3a.endpoint", "http://127.0.0.1:3900")
            .unwrap();
        conf.set("celeborn.hadoop.fs.s3a.access.key", "GKtest")
            .unwrap();
        conf.set("celeborn.hadoop.fs.s3a.secret.key", "secret")
            .unwrap();
        conf.set(entries::WORKER_DISK_MONITOR_ENABLED.key(), "false")
            .unwrap();
        conf.set(entries::WORKER_FLUSHER_BUFFER_SIZE.key(), "4k")
            .unwrap();

        let worker_source = Arc::new(WorkerSource::new(&conf));
        let options = StorageManagerOptions {
            register_with_memory_manager: false,
            start_background_tasks: false,
            update_disk_infos_on_init: false,
            runtime_handle: Some(Handle::current()),
            s3_client: Some(Arc::clone(&s3_client)),
            ..Default::default()
        };

        let sm = StorageManager::with_options(conf.clone(), Arc::clone(&worker_source), options)
            .expect("init S3 StorageManager");

        let mut disks = HashMap::new();
        for disk in sm.all_disks_snapshot() {
            disks.insert(disk.mount_point.clone(), disk);
        }
        let worker_info = WorkerInfo::with_details(
            "127.0.0.1",
            9091,
            9092,
            9093,
            9094,
            9095,
            disks,
            HashMap::new(),
        );
        let state = WorkerState::new(conf, worker_info);
        state.set_storage_manager(Arc::clone(&sm));
        state.set_worker_source(Arc::clone(&worker_source));

        let controller = Controller::new(Arc::clone(&state));
        let s3_loc = make_location(0, 0, PartitionMode::Primary, "S3", StorageType::S3);

        let (r_ctx, r_rx) = RecordingCallContext::new(Some("app-s3"));
        controller
            .handle_reserve_slots(
                r_ctx,
                ReserveSlots {
                    application_id: "app-s3".to_string(),
                    shuffle_id: 1,
                    primary_locations: vec![s3_loc],
                    replica_locations: Vec::new(),
                    split_threshold: 64 * 1024 * 1024,
                    split_mode: PartitionSplitMode::Soft,
                    partition_type: PartitionType::Reduce,
                    range_read_filter: false,
                    user_identifier: UserIdentifier::default(),
                    push_data_timeout: 30_000,
                    partition_split_enabled: true,
                    is_segment_granularity_visible: false,
                },
            )
            .expect("reserve S3 slot");
        let RpcWireMessage::TransportMessage(r_tm) = r_rx.await.unwrap().unwrap() else {
            panic!("expected TransportMessage");
        };
        assert_eq!(
            ReserveSlotsResponse::from_transport_message(&r_tm)
                .unwrap()
                .status,
            StatusCode::Success
        );

        // Push data and flush a part so the S3 multipart upload is actively in progress.
        let writer = controller
            .working_partitions()
            .get_primary_writer("app-s3-1", "0-0")
            .expect("S3 writer");
        writer
            .write(make_reduce_batch(0, 0, 0, &vec![b'x'; 5 * 1024]))
            .expect("write to S3 writer");
        writer.flush().expect("flush part");

        // Now destroy the slot before CommitFiles -> must abort multipart upload `upload-42`.
        let (d_ctx, d_rx) = RecordingCallContext::new(Some("app-s3"));
        controller
            .handle_destroy(
                d_ctx,
                DestroyWorkerSlots {
                    shuffle_key: "app-s3-1".to_string(),
                    primary_locations: vec!["0-0".to_string()],
                    replica_locations: Vec::new(),
                    mock_failure: false,
                },
            )
            .expect("destroy S3 slot");
        let RpcWireMessage::TransportMessage(d_tm) = d_rx.await.unwrap().unwrap() else {
            panic!("expected TransportMessage");
        };
        assert_eq!(
            DestroyWorkerSlotsResponse::from_transport_message(&d_tm)
                .unwrap()
                .status,
            StatusCode::Success
        );

        assert!(writer.is_closed());
        assert!(
            transport
                .aborted_uploads()
                .contains(&"upload-42".to_string()),
            "expected S3 AbortMultipartUpload for upload-42, recorded requests: {:?}",
            *transport.requests.lock()
        );
    }

    // -----------------------------------------------------------------------
    // InternalRpcEndpoint tests
    // -----------------------------------------------------------------------

    #[test]
    fn internal_rpc_endpoint_proactively_registers_application_meta() {
        let registry = Arc::new(WorkerSecretRegistryImpl::new(16));
        let endpoint = InternalRpcEndpoint::new(
            CelebornConf::new(),
            Arc::clone(&registry) as Arc<dyn SecretRegistry>,
        );
        assert_eq!(
            endpoint.endpoint_name(),
            Some(RpcNameConstants::WORKER_INTERNAL_EP)
        );

        let meta = PbApplicationMeta {
            app_id: "app-auth-1".to_string(),
            secret: "super-secret-token".to_string(),
        };
        let tm = TransportMessage::from_proto(MessageType::ApplicationMeta, &meta);
        endpoint
            .receive(RpcWireMessage::TransportMessage(tm.clone()))
            .expect("register application meta");

        assert!(registry.is_registered("app-auth-1"));
        assert_eq!(
            registry.get_if_present("app-auth-1").as_deref(),
            Some("super-secret-token")
        );

        // Duplicate notification is idempotent and does not fail even if secret differs
        // (mirrors InternalRpcEndpoint.scala `if (!secretRegistry.isRegistered(appId))`).
        let dup_meta = PbApplicationMeta {
            app_id: "app-auth-1".to_string(),
            secret: "ignored-different-secret".to_string(),
        };
        let dup_tm = TransportMessage::from_proto(MessageType::ApplicationMeta, &dup_meta);
        endpoint
            .receive(RpcWireMessage::TransportMessage(dup_tm))
            .expect("duplicate application meta ignored");
        assert_eq!(
            registry.get_if_present("app-auth-1").as_deref(),
            Some("super-secret-token")
        );

        endpoint.on_disconnected(&RpcAddress::new("127.0.0.1", 9097));
    }

    // -----------------------------------------------------------------------
    // Live NettyRpcEnv integration test (WorkerEndpoint + WorkerInternalEndpoint)
    // -----------------------------------------------------------------------

    async fn try_create_tcp_env(config: RpcEnvConfig) -> Option<Arc<NettyRpcEnv>> {
        match NettyRpcEnv::create(config).await {
            Ok(env) => Some(env),
            Err(CelebornError::Io(ref io_err))
                if io_err.kind() == std::io::ErrorKind::PermissionDenied =>
            {
                None
            }
            Err(err) if err.to_string().contains("Operation not permitted") => None,
            Err(err) => panic!("start NettyRpcEnv: {err}"),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn netty_rpc_env_end_to_end_controller_and_internal_endpoint() {
        let (_tmp, state, sm, _) = build_local_env(|_| {});
        let mount = default_mount_point(&sm);
        let conf = state.conf().clone();

        let server_cfg = RpcEnvConfig::new(
            conf.clone(),
            RpcNameConstants::WORKER_SYS,
            TransportModuleConstants::RPC_APP_MODULE,
            Some("127.0.0.1".to_string()),
            "127.0.0.1",
            0,
            2,
            "Worker",
            None,
            None,
        )
        .expect("server RpcEnvConfig");
        let Some(server_env) = try_create_tcp_env(server_cfg).await else {
            return;
        };

        let controller = Controller::new(Arc::clone(&state));
        controller.attach_rpc_env(&(Arc::clone(&server_env) as Arc<dyn RpcEnv>));
        let secret_registry = Arc::new(SecretRegistryImpl::new());
        let internal_ep = Arc::new(InternalRpcEndpoint::with_rpc_env(
            &(Arc::clone(&server_env) as Arc<dyn RpcEnv>),
            conf.clone(),
            Arc::clone(&secret_registry) as Arc<dyn SecretRegistry>,
        ));

        server_env
            .register_endpoint(
                RpcNameConstants::WORKER_EP,
                Arc::clone(&controller) as Arc<dyn RpcEndpoint>,
            )
            .expect("register WorkerEndpoint");
        server_env
            .register_endpoint(
                RpcNameConstants::WORKER_INTERNAL_EP,
                Arc::clone(&internal_ep) as Arc<dyn RpcEndpoint>,
            )
            .expect("register WorkerInternalEndpoint");

        let client_cfg = RpcEnvConfig::new(
            conf,
            "Client",
            TransportModuleConstants::RPC_APP_CLIENT_MODULE,
            Some("127.0.0.1".to_string()),
            "127.0.0.1",
            0,
            2,
            "Client",
            None,
            None,
        )
        .expect("client RpcEnvConfig");
        let Some(client_env) = try_create_tcp_env(client_cfg).await else {
            server_env.shutdown();
            controller.stop_commit_timeout_checker();
            return;
        };

        let server_addr = server_env.address().expect("server address");

        // 1. Send proactive PbApplicationMeta to WorkerInternalEndpoint.
        let internal_ref = client_env
            .setup_endpoint_ref(server_addr.clone(), RpcNameConstants::WORKER_INTERNAL_EP)
            .await
            .expect("resolve WorkerInternalEndpoint");
        let meta = PbApplicationMeta {
            app_id: "app-live".to_string(),
            secret: "live-secret".to_string(),
        };
        internal_ref
            .send_transport(TransportMessage::from_proto(
                MessageType::ApplicationMeta,
                &meta,
            ))
            .expect("send PbApplicationMeta");

        // Wait briefly for one-way delivery.
        let mut registered = false;
        for _ in 0..50 {
            if secret_registry.is_registered("app-live") {
                registered = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(registered, "WorkerInternalEndpoint should register secret");
        assert_eq!(
            secret_registry.get_secret_key("app-live").as_deref(),
            Some("live-secret")
        );

        // 2. ReserveSlots -> write batch -> CommitFiles -> DestroyWorkerSlots over TCP RPC.
        let worker_ref = client_env
            .setup_endpoint_ref(server_addr, RpcNameConstants::WORKER_EP)
            .await
            .expect("resolve WorkerEndpoint");

        let loc = make_location(0, 0, PartitionMode::Primary, &mount, StorageType::Hdd);
        let reserve_req = ReserveSlots {
            application_id: "app-live".to_string(),
            shuffle_id: 1,
            primary_locations: vec![loc],
            replica_locations: Vec::new(),
            split_threshold: 1024 * 1024,
            split_mode: PartitionSplitMode::Soft,
            partition_type: PartitionType::Reduce,
            range_read_filter: true,
            user_identifier: UserIdentifier::default(),
            push_data_timeout: 30_000,
            partition_split_enabled: true,
            is_segment_granularity_visible: false,
        };
        let reserve_reply = worker_ref
            .ask_transport(reserve_req.to_transport_message().unwrap())
            .await
            .expect("ask ReserveSlots");
        assert_eq!(
            ReserveSlotsResponse::from_transport_message(&reserve_reply)
                .unwrap()
                .status,
            StatusCode::Success
        );

        controller
            .working_partitions()
            .get_primary_writer("app-live-1", "0-0")
            .unwrap()
            .write(make_reduce_batch(42, 0, 1, b"live-data"))
            .unwrap();

        let commit_req = CommitFiles {
            application_id: "app-live".to_string(),
            shuffle_id: 1,
            primary_ids: vec!["0-0".to_string()],
            replica_ids: Vec::new(),
            map_attempts: vec![0; 43],
            epoch: 0,
            mock_failure: false,
        };
        let commit_reply = worker_ref
            .ask_transport(commit_req.to_transport_message())
            .await
            .expect("ask CommitFiles");
        let commit_resp = CommitFilesResponse::from_transport_message(&commit_reply).unwrap();
        assert_eq!(commit_resp.status, StatusCode::Success);
        assert_eq!(commit_resp.committed_primary_ids, vec!["0-0".to_string()]);
        assert!(commit_resp
            .committed_map_id_bitmap
            .get("0-0")
            .unwrap()
            .contains(42));

        let destroy_req = DestroyWorkerSlots {
            shuffle_key: "app-live-1".to_string(),
            primary_locations: vec!["0-0".to_string()],
            replica_locations: Vec::new(),
            mock_failure: false,
        };
        let destroy_reply = worker_ref
            .ask_transport(destroy_req.to_transport_message())
            .await
            .expect("ask DestroyWorkerSlots");
        assert_eq!(
            DestroyWorkerSlotsResponse::from_transport_message(&destroy_reply)
                .unwrap()
                .status,
            StatusCode::Success
        );

        client_env.shutdown();
        server_env.shutdown();
        controller.stop_commit_timeout_checker();
    }

    #[tokio::test]
    async fn reserve_slots_rolls_back_created_writers_on_partial_failure() {
        let (_tmp, state, sm, _) = build_local_env(|_| {});
        let mount = default_mount_point(&sm);
        let controller = Controller::new(Arc::clone(&state));

        // Primary uses valid HDD, replica demands unavailable HDFS tier so replica creation fails.
        let p0 = make_location(0, 0, PartitionMode::Primary, &mount, StorageType::Hdd);
        let bad_replica = make_location(1, 0, PartitionMode::Replica, "HDFS", StorageType::Hdfs);

        let (ctx, rx) = RecordingCallContext::new(Some("app-rollback"));
        controller
            .handle_reserve_slots(
                ctx,
                ReserveSlots {
                    application_id: "app-rollback".to_string(),
                    shuffle_id: 1,
                    primary_locations: vec![p0],
                    replica_locations: vec![bad_replica],
                    split_threshold: 1024 * 1024,
                    split_mode: PartitionSplitMode::Soft,
                    partition_type: PartitionType::Reduce,
                    range_read_filter: false,
                    user_identifier: UserIdentifier::default(),
                    push_data_timeout: 30_000,
                    partition_split_enabled: true,
                    is_segment_granularity_visible: false,
                },
            )
            .expect("rollback reserve returns ReserveSlotsFailed");

        let RpcWireMessage::TransportMessage(tm) = rx.await.unwrap().unwrap() else {
            panic!("expected TransportMessage");
        };
        let resp = ReserveSlotsResponse::from_transport_message(&tm).unwrap();
        assert_eq!(resp.status, StatusCode::ReserveSlotsFailed);

        // No slots, partition locations, working partitions, or leaked file infos remain.
        assert_eq!(state.worker_info_snapshot().used_slots(), 0);
        assert!(!state
            .partition_location_info()
            .contains_shuffle("app-rollback-1"));
        assert!(controller.working_partitions().is_empty());
        assert!(sm.get_file_info("app-rollback-1", "0-0-0").is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn commit_files_waits_for_map_partition_region_finish() {
        let (_tmp, state, sm, _) = build_local_env(|conf| {
            conf.set(entries::WORKER_SHUFFLE_COMMIT_TIMEOUT.key(), "5000ms")
                .unwrap();
        });
        let mount = default_mount_point(&sm);
        let controller = Controller::new(Arc::clone(&state));

        let loc = make_location(0, 0, PartitionMode::Primary, &mount, StorageType::Hdd);
        let (r_ctx, r_rx) = RecordingCallContext::new(Some("app-map"));
        controller
            .handle_reserve_slots(
                r_ctx,
                ReserveSlots {
                    application_id: "app-map".to_string(),
                    shuffle_id: 2,
                    primary_locations: vec![loc],
                    replica_locations: Vec::new(),
                    split_threshold: 1024 * 1024,
                    split_mode: PartitionSplitMode::Soft,
                    partition_type: PartitionType::Map,
                    range_read_filter: false,
                    user_identifier: UserIdentifier::default(),
                    push_data_timeout: 30_000,
                    partition_split_enabled: true,
                    is_segment_granularity_visible: false,
                },
            )
            .unwrap();
        let _ = r_rx.await.unwrap().unwrap();

        let writer = controller
            .working_partitions()
            .get_primary_writer("app-map-2", "0-0")
            .expect("map writer");
        writer.push_data_handshake(2, 4096).unwrap();
        writer.region_start(0, false).unwrap();

        // Build a valid 16-byte big-endian map record header [partitionId, attemptId, batchId, size].
        let payload = b"map-partition-data";
        let mut record = BytesMut::with_capacity(16 + payload.len());
        record.put_i32(0); // subpartition 0
        record.put_i32(0); // attemptId
        record.put_i32(0); // batchId
        record.put_i32(payload.len() as i32);
        record.put_slice(payload);
        writer.write(record.freeze()).unwrap();

        // Start CommitFiles while region is still open, then signal region_finish shortly after.
        let writer_for_finish = Arc::clone(&writer);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            writer_for_finish.region_finish().unwrap();
        });

        let (c_ctx, c_rx) = RecordingCallContext::new(Some("app-map"));
        controller
            .handle_commit_files(
                c_ctx,
                CommitFiles {
                    application_id: "app-map".to_string(),
                    shuffle_id: 2,
                    primary_ids: vec!["0-0".to_string()],
                    replica_ids: Vec::new(),
                    map_attempts: vec![0],
                    epoch: 0,
                    mock_failure: false,
                },
            )
            .unwrap();

        let RpcWireMessage::TransportMessage(c_tm) = c_rx.await.unwrap().unwrap() else {
            panic!("expected TransportMessage");
        };
        let resp = CommitFilesResponse::from_transport_message(&c_tm).unwrap();
        assert_eq!(resp.status, StatusCode::Success);
        assert_eq!(resp.committed_primary_ids, vec!["0-0".to_string()]);
    }
}
