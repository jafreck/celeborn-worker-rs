//! `CreditStreamManager` managing map-partition and segment-granular credit streams.
//!
//! Mirrors Apache Celeborn 0.7.0 `CreditStreamManager.java` under `#![forbid(unsafe_code)]`,
//! extended with explicit shuffle-expiry cleanup and clean shutdown lifecycle:
//! - Coordinates per-mount-point [`ReadExecutor`](crate::map_partition::ReadExecutor) pools via a
//!   shared [`StorageFetcherPool`].
//! - Shares a single [`MapPartitionData`] or [`SegmentMapPartitionData`] coordinator across all
//!   concurrent streams reading the same map-partition file (`active_map_partitions`).
//! - Registers streams with strict wire ordering (`try_request_buffer_or_read` ->
//!   `notify_stream_handler` -> `add_credit(initial_credit)`).
//! - Routes `PbReadAddCredit`, `PbNotifyRequiredSegment`, and `PbBufferStreamEnd` to active
//!   streams while safely ignoring late/stale stream IDs.
//! - Performs delayed stream recycling on a lazily spawned background recycler thread
//!   (`worker-credit-stream-manager-recycler`), retrying until all in-flight buffers drain, then
//!   atomically closing empty partition coordinators without racing concurrent registrations.
//! - Supports O(k) connection teardown (`connection_terminated`) and expired-shuffle cleanup
//!   (`cleanup_expired_shuffle_key`).
//! - Installs a cycle-free [`ActiveMapPartitionCounter`] hook on [`MemoryManager`] so dynamic
//!   read-buffer target updates track active map partitions accurately.

use std::cmp::Ordering as CmpOrdering;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::fmt;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use celeborn_common::conf::CelebornConf;
use celeborn_common::error::{CelebornError, Result};
use celeborn_proto::file_meta::DiskFileInfo;
use celeborn_proto::pb::{PbBufferStreamEnd, PbNotifyRequiredSegment, PbReadAddCredit, StreamType};
use celeborn_storage::memory::{ActiveMapPartitionCounter, MemoryManager};
use celeborn_storage::tier_writer::TierStorageManager;
use dashmap::DashMap;
use parking_lot::{Condvar, Mutex, RwLock};
use tracing::{debug, error, info, warn};

use crate::map_partition::{
    CreditStreamChannel, MapPartitionData, PartitionFileSource, RecycleStreamByIdFn,
    StorageFetcherPool,
};
use crate::readers::RemotePartitionClients;
use crate::segment_map_partition::SegmentMapPartitionData;

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

/// Default delayed recycle interval (`DelayedStreamId.delayTime = 100` ms).
pub const DEFAULT_RECYCLE_DELAY: Duration = Duration::from_millis(100);

/// Default upper bound on pending stream IDs in the recycle delay queue.
pub const DEFAULT_MAX_RECYCLE_QUEUE_CAPACITY: usize = 1_048_576;

/// Default shutdown join timeout for background threads on drop.
const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

/// Configuration options for [`CreditStreamManager`].
#[derive(Clone)]
pub struct CreditStreamManagerConfig {
    /// Minimum read buffers retained per active map partition (`celeborn.worker.partition.readBuffers.min`).
    pub min_read_buffers: usize,
    /// Maximum read buffers allowed per active map partition (`celeborn.worker.partition.readBuffers.max`).
    pub max_read_buffers: usize,
    /// Reader threads per storage mount point (`celeborn.worker.bufferStream.threadsPerMountpoint`).
    pub threads_per_mount_point: usize,
    /// Minimum available buffers before triggering a read pass (`celeborn.worker.readBuffers.toTriggerReadMin`).
    pub min_buffers_to_trigger_read: usize,
    /// Delay before a scheduled stream recycle executes (`100ms` by default).
    pub recycle_delay: Duration,
    /// Upper bound on queued pending recycle stream IDs.
    pub max_recycle_queue_capacity: usize,
    /// Optional HDFS/S3/OSS remote partition file clients for DFS-backed map partitions.
    pub remote_clients: Option<Arc<RemotePartitionClients>>,
    /// Optional deterministic initial stream ID (random `[0, i32::MAX) * 1000` when `None`).
    pub initial_stream_id: Option<i64>,
    /// Whether to install a weak [`ActiveMapPartitionCounter`] onto [`MemoryManager`] (default `true`).
    pub register_with_memory_manager: bool,
}

impl fmt::Debug for CreditStreamManagerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CreditStreamManagerConfig")
            .field("min_read_buffers", &self.min_read_buffers)
            .field("max_read_buffers", &self.max_read_buffers)
            .field("threads_per_mount_point", &self.threads_per_mount_point)
            .field(
                "min_buffers_to_trigger_read",
                &self.min_buffers_to_trigger_read,
            )
            .field("recycle_delay", &self.recycle_delay)
            .field(
                "max_recycle_queue_capacity",
                &self.max_recycle_queue_capacity,
            )
            .field("has_remote_clients", &self.remote_clients.is_some())
            .field("initial_stream_id", &self.initial_stream_id)
            .field(
                "register_with_memory_manager",
                &self.register_with_memory_manager,
            )
            .finish()
    }
}

impl CreditStreamManagerConfig {
    /// Creates a config with explicit buffer and thread-pool parameters and standard defaults.
    pub fn new(
        min_read_buffers: usize,
        max_read_buffers: usize,
        threads_per_mount_point: usize,
        min_buffers_to_trigger_read: usize,
    ) -> Self {
        let max_read_buffers = max_read_buffers.max(min_read_buffers);
        Self {
            min_read_buffers,
            max_read_buffers,
            threads_per_mount_point: threads_per_mount_point.max(1),
            min_buffers_to_trigger_read: min_buffers_to_trigger_read.max(1),
            recycle_delay: DEFAULT_RECYCLE_DELAY,
            max_recycle_queue_capacity: DEFAULT_MAX_RECYCLE_QUEUE_CAPACITY,
            remote_clients: None,
            initial_stream_id: None,
            register_with_memory_manager: true,
        }
    }

    /// Builds a [`CreditStreamManagerConfig`] from [`CelebornConf`].
    pub fn from_conf(conf: &CelebornConf) -> Result<Self> {
        let min_read_buffers = conf.partition_read_buffers_min()?.max(0) as usize;
        let max_read_buffers = conf
            .partition_read_buffers_max()?
            .max(min_read_buffers as i32) as usize;
        let threads_per_mount_point = conf.credit_stream_threads_per_mountpoint()?.max(1) as usize;
        let min_buffers_to_trigger_read = conf.read_buffers_to_trigger_read_min()?.max(1) as usize;
        Ok(Self::new(
            min_read_buffers,
            max_read_buffers,
            threads_per_mount_point,
            min_buffers_to_trigger_read,
        ))
    }

    /// Sets the delayed recycle interval.
    pub fn with_recycle_delay(mut self, delay: Duration) -> Self {
        self.recycle_delay = delay;
        self
    }

    /// Sets the maximum capacity of the pending recycle queue.
    pub fn with_max_recycle_queue_capacity(mut self, capacity: usize) -> Self {
        self.max_recycle_queue_capacity = capacity.max(1);
        self
    }

    /// Attaches remote HDFS/S3/OSS clients for DFS-backed map partitions.
    pub fn with_remote_clients(mut self, clients: Arc<RemotePartitionClients>) -> Self {
        self.remote_clients = Some(clients);
        self
    }

    /// Sets a deterministic starting stream ID (useful for tests).
    pub fn with_initial_stream_id(mut self, initial_stream_id: i64) -> Self {
        self.initial_stream_id = Some(initial_stream_id);
        self
    }

    /// Controls whether the manager registers itself as the [`ActiveMapPartitionCounter`] on
    /// [`MemoryManager`].
    pub fn with_memory_manager_registration(mut self, register: bool) -> Self {
        self.register_with_memory_manager = register;
        self
    }
}

// ---------------------------------------------------------------------------
// ActiveMapPartition (Standard vs Segment-Granular Coordinator)
// ---------------------------------------------------------------------------

/// Active map-partition read coordinator tracked by [`CreditStreamManager`].
#[derive(Clone, Debug)]
pub enum ActiveMapPartition {
    /// Standard subpartition-level map-partition coordinator (`MapPartitionData`).
    Standard(Arc<MapPartitionData>),
    /// Segment-granular map-partition coordinator (`SegmentMapPartitionData`).
    Segment(Arc<SegmentMapPartitionData>),
}

impl ActiveMapPartition {
    /// Returns `true` if this partition uses segment-granular streaming.
    #[inline]
    pub fn is_segment(&self) -> bool {
        matches!(self, Self::Segment(_))
    }

    /// Returns the underlying [`MapPartitionData`] if this is a standard partition.
    #[inline]
    pub fn as_standard(&self) -> Option<&Arc<MapPartitionData>> {
        match self {
            Self::Standard(data) => Some(data),
            Self::Segment(_) => None,
        }
    }

    /// Returns the underlying [`SegmentMapPartitionData`] if this is a segment partition.
    #[inline]
    pub fn as_segment(&self) -> Option<&Arc<SegmentMapPartitionData>> {
        match self {
            Self::Segment(data) => Some(data),
            Self::Standard(_) => None,
        }
    }

    /// Returns the shared [`MapPartitionData`] core regardless of variant.
    #[inline]
    pub fn as_map_partition_data(&self) -> &Arc<MapPartitionData> {
        match self {
            Self::Standard(data) => data,
            Self::Segment(data) => data.as_map_partition_data(),
        }
    }

    /// Returns `true` if `self` and `other` refer to the exact same partition coordinator instance.
    #[inline]
    pub fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(self.as_map_partition_data(), other.as_map_partition_data())
    }

    /// Registers a new reader for `[start_sub_index, end_sub_index]` on this partition.
    pub fn setup_data_partition_reader(
        &self,
        start_sub_index: i32,
        end_sub_index: i32,
        stream_id: i64,
        channel: Arc<dyn CreditStreamChannel>,
    ) -> Result<()> {
        match self {
            Self::Standard(data) => {
                data.setup_data_partition_reader(
                    start_sub_index,
                    end_sub_index,
                    stream_id,
                    channel,
                )?;
                Ok(())
            }
            Self::Segment(data) => {
                data.setup_data_partition_reader(
                    start_sub_index,
                    end_sub_index,
                    stream_id,
                    channel,
                )?;
                Ok(())
            }
        }
    }

    /// Requests initial read buffers or triggers a read pass for newly attached readers.
    #[inline]
    pub fn try_request_buffer_or_read(&self) {
        self.as_map_partition_data().try_request_buffer_or_read();
    }

    /// Adds credits to `stream_id` and schedules asynchronous data transmission.
    #[inline]
    pub fn add_reader_credit(&self, num_credit: i32, stream_id: i64) {
        self.as_map_partition_data()
            .add_reader_credit(num_credit, stream_id);
    }

    /// Delivers a `PbNotifyRequiredSegment` update to a segment-granular partition.
    ///
    /// Returns `true` if delivered to a [`SegmentMapPartitionData`], or `false` (logging a
    /// warning matching Java) if called on a standard non-segment partition.
    pub fn notify_required_segment_id(
        &self,
        required_segment_id: i32,
        stream_id: i64,
        sub_partition_id: i32,
    ) -> bool {
        match self {
            Self::Segment(segment_data) => {
                segment_data.notify_required_segment_id(
                    required_segment_id,
                    stream_id,
                    sub_partition_id,
                );
                true
            }
            Self::Standard(_) => {
                warn!(
                    stream_id,
                    sub_partition_id,
                    required_segment_id,
                    "Only non-null SegmentMapPartitionData is expected for notifyRequiredSegment."
                );
                false
            }
        }
    }

    /// Releases the reader for `stream_id` and removes it once all in-use buffers have drained.
    #[inline]
    pub fn release_reader(&self, stream_id: i64) -> bool {
        self.as_map_partition_data().release_reader(stream_id)
    }

    /// Returns `true` if no active readers remain on this partition.
    #[inline]
    pub fn is_readers_empty(&self) -> bool {
        self.as_map_partition_data().is_readers_empty()
    }

    /// Returns the number of active readers on this partition.
    #[inline]
    pub fn reader_count(&self) -> usize {
        self.as_map_partition_data().reader_count()
    }

    /// Returns the associated [`DiskFileInfo`].
    #[inline]
    pub fn disk_file_info(&self) -> &Arc<DiskFileInfo> {
        self.as_map_partition_data().disk_file_info()
    }

    /// Closes this partition coordinator and releases its `BufferQueue` and file handles.
    #[inline]
    pub fn close(&self) {
        self.as_map_partition_data().close();
    }

    /// Returns `true` once [`Self::close`] has been invoked.
    #[inline]
    pub fn is_released(&self) -> bool {
        self.as_map_partition_data().is_released()
    }
}

// ---------------------------------------------------------------------------
// CreditStreamState (Mirrors CreditStreamManager.StreamState)
// ---------------------------------------------------------------------------

/// Per-stream state tracked by [`CreditStreamManager`].
///
/// Mirrors `CreditStreamManager.StreamState`.
pub struct CreditStreamState {
    stream_id: i64,
    associated_channel: Arc<dyn CreditStreamChannel>,
    channel_id: usize,
    shuffle_key: String,
    buffer_size: i32,
    map_partition_data: ActiveMapPartition,
    file_key: String,
}

impl fmt::Debug for CreditStreamState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CreditStreamState")
            .field("stream_id", &self.stream_id)
            .field("channel_id", &self.channel_id)
            .field("remote_address", &self.associated_channel.remote_address())
            .field("shuffle_key", &self.shuffle_key)
            .field("buffer_size", &self.buffer_size)
            .field("file_key", &self.file_key)
            .field("is_segment", &self.map_partition_data.is_segment())
            .finish()
    }
}

impl CreditStreamState {
    /// Returns the stream's unique ID.
    #[inline]
    pub fn stream_id(&self) -> i64 {
        self.stream_id
    }

    /// Returns the transport channel associated with this stream.
    #[inline]
    pub fn associated_channel(&self) -> &Arc<dyn CreditStreamChannel> {
        &self.associated_channel
    }

    /// Returns the cached channel identity key (`associated_channel.channel_id()`).
    #[inline]
    pub fn channel_id(&self) -> usize {
        self.channel_id
    }

    /// Returns the shuffle key (`<appId>-<shuffleId>`) owning this stream.
    #[inline]
    pub fn shuffle_key(&self) -> &str {
        &self.shuffle_key
    }

    /// Returns the partition's configured read buffer size in bytes.
    #[inline]
    pub fn buffer_size(&self) -> i32 {
        self.buffer_size
    }

    /// Returns the [`ActiveMapPartition`] coordinator backing this stream.
    #[inline]
    pub fn map_partition_data(&self) -> &ActiveMapPartition {
        &self.map_partition_data
    }

    /// Returns the partition file key (`DiskFileInfo::file_path()`).
    #[inline]
    pub fn file_key(&self) -> &str {
        &self.file_key
    }
}

// ---------------------------------------------------------------------------
// DelayedStreamId & Bounded Delay Queue
// ---------------------------------------------------------------------------

/// Delayed recycle entry ordered by `(deadline, sequence)` min-heap.
///
/// Mirrors `CreditStreamManager.DelayedStreamId`.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct DelayedStreamId {
    deadline: Instant,
    stream_id: i64,
    sequence: u64,
}

impl DelayedStreamId {
    /// Creates a new [`DelayedStreamId`] maturing after `delay`.
    pub fn new(stream_id: i64, delay: Duration, sequence: u64) -> Self {
        Self {
            deadline: Instant::now() + delay,
            stream_id,
            sequence,
        }
    }

    /// Returns the stream ID scheduled for cleanup.
    #[inline]
    pub fn stream_id(&self) -> i64 {
        self.stream_id
    }

    /// Returns the expiration deadline.
    #[inline]
    pub fn deadline(&self) -> Instant {
        self.deadline
    }

    /// Returns remaining wait duration relative to `now` (zero if ready).
    #[inline]
    pub fn remaining_delay(&self, now: Instant) -> Duration {
        self.deadline.saturating_duration_since(now)
    }
}

impl Ord for DelayedStreamId {
    /// Reversed comparison so `BinaryHeap::pop()` yields the earliest deadline first.
    fn cmp(&self, other: &Self) -> CmpOrdering {
        other
            .deadline
            .cmp(&self.deadline)
            .then_with(|| other.sequence.cmp(&self.sequence))
    }
}

impl PartialOrd for DelayedStreamId {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

struct RecycleQueueState {
    heap: BinaryHeap<DelayedStreamId>,
    pending: HashSet<i64>,
    next_seq: u64,
    stopped: bool,
}

impl RecycleQueueState {
    fn new() -> Self {
        Self {
            heap: BinaryHeap::new(),
            pending: HashSet::new(),
            next_seq: 0,
            stopped: false,
        }
    }
}

// ---------------------------------------------------------------------------
// Weak ActiveMapPartitionCounter Adapter (Cycle-Free)
// ---------------------------------------------------------------------------

struct WeakActiveMapPartitionCounter {
    target: Weak<CreditStreamManager>,
}

impl ActiveMapPartitionCounter for WeakActiveMapPartitionCounter {
    fn active_map_partition_count(&self) -> usize {
        self.target
            .upgrade()
            .map_or(0, |mgr| mgr.get_active_map_partition_count())
    }
}

// ---------------------------------------------------------------------------
// Randomized Initial Stream ID Helper
// ---------------------------------------------------------------------------

/// Generates a randomized initial stream ID matching Java's
/// `(long) new Random().nextInt(Integer.MAX_VALUE) * 1000`.
fn random_initial_stream_id() -> i64 {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};

    let mut hasher = RandomState::new().build_hasher();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0u128, |d| d.as_nanos());
    hasher.write_u128(nanos);
    let raw = (hasher.finish() % (i32::MAX as u64)) as i64;
    raw * 1000
}

// ---------------------------------------------------------------------------
// CreditStreamManager
// ---------------------------------------------------------------------------

/// Coordinates map-partition and segment-granular credit streams on a Celeborn Worker.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.storage.CreditStreamManager`.
pub struct CreditStreamManager {
    next_stream_id: AtomicI64,
    streams: DashMap<i64, Arc<CreditStreamState>>,
    /// `shuffleKey -> Set<streamId>` for O(k) expired-shuffle cleanup.
    shuffle_stream_ids: DashMap<String, HashSet<i64>>,
    /// `channelId -> Set<streamId>` for O(k) connection-close cleanup.
    channel_stream_ids: DashMap<usize, HashSet<i64>>,
    /// `filePath -> ActiveMapPartition`, synchronized between stream registration and empty-partition close.
    active_map_partitions: Mutex<HashMap<String, ActiveMapPartition>>,
    /// O(1) lock-free count of active map partitions for `MemoryManager` and metrics gauges.
    active_partition_count: AtomicUsize,
    storage_fetcher_pool: Arc<StorageFetcherPool>,
    memory_manager: Arc<MemoryManager>,
    remote_clients: RwLock<Option<Arc<RemotePartitionClients>>>,
    tier_storage_manager: RwLock<Option<Arc<dyn TierStorageManager>>>,
    min_read_buffers: usize,
    max_read_buffers: usize,
    threads_per_mount_point: usize,
    min_buffers_to_trigger_read: usize,
    recycle_delay: Duration,
    max_recycle_queue_capacity: usize,
    recycle_queue: Arc<(Mutex<RecycleQueueState>, Condvar)>,
    recycler_thread: Mutex<Option<JoinHandle<()>>>,
    closed: AtomicBool,
    self_weak: OnceLock<Weak<CreditStreamManager>>,
}

impl fmt::Debug for CreditStreamManager {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CreditStreamManager")
            .field("active_streams", &self.streams.len())
            .field(
                "active_map_partitions",
                &self.get_active_map_partition_count(),
            )
            .field("pending_recycle_streams", &self.num_recycle_streams())
            .field("min_read_buffers", &self.min_read_buffers)
            .field("max_read_buffers", &self.max_read_buffers)
            .field("threads_per_mount_point", &self.threads_per_mount_point)
            .field(
                "min_buffers_to_trigger_read",
                &self.min_buffers_to_trigger_read,
            )
            .field("closed", &self.is_closed())
            .finish()
    }
}

impl CreditStreamManager {
    /// Creates a new [`CreditStreamManager`] matching Java's
    /// `CreditStreamManager(minReadBuffers, maxReadBuffers, threadsPerMountPoint, minBuffersToTriggerRead)`
    /// and registers a weak [`ActiveMapPartitionCounter`] with `memory_manager`.
    pub fn new(
        min_read_buffers: usize,
        max_read_buffers: usize,
        threads_per_mount_point: usize,
        min_buffers_to_trigger_read: usize,
        memory_manager: Arc<MemoryManager>,
    ) -> Arc<Self> {
        Self::with_config(
            CreditStreamManagerConfig::new(
                min_read_buffers,
                max_read_buffers,
                threads_per_mount_point,
                min_buffers_to_trigger_read,
            ),
            memory_manager,
        )
    }

    /// Creates a new [`CreditStreamManager`] configured from [`CelebornConf`].
    pub fn from_conf(
        conf: &CelebornConf,
        memory_manager: Arc<MemoryManager>,
        remote_clients: Option<Arc<RemotePartitionClients>>,
    ) -> Result<Arc<Self>> {
        let mut config = CreditStreamManagerConfig::from_conf(conf)?;
        config.remote_clients = remote_clients;
        Ok(Self::with_config(config, memory_manager))
    }

    /// Creates a new [`CreditStreamManager`] with full [`CreditStreamManagerConfig`].
    pub fn with_config(
        config: CreditStreamManagerConfig,
        memory_manager: Arc<MemoryManager>,
    ) -> Arc<Self> {
        let initial_stream_id = config
            .initial_stream_id
            .unwrap_or_else(random_initial_stream_id);
        let max_read_buffers = config.max_read_buffers.max(config.min_read_buffers);
        let threads_per_mount_point = config.threads_per_mount_point.max(1);
        let min_buffers_to_trigger_read = config.min_buffers_to_trigger_read.max(1);

        let manager = Arc::new(Self {
            next_stream_id: AtomicI64::new(initial_stream_id),
            streams: DashMap::new(),
            shuffle_stream_ids: DashMap::new(),
            channel_stream_ids: DashMap::new(),
            active_map_partitions: Mutex::new(HashMap::new()),
            active_partition_count: AtomicUsize::new(0),
            storage_fetcher_pool: Arc::new(StorageFetcherPool::new()),
            memory_manager: Arc::clone(&memory_manager),
            remote_clients: RwLock::new(config.remote_clients),
            tier_storage_manager: RwLock::new(None),
            min_read_buffers: config.min_read_buffers,
            max_read_buffers,
            threads_per_mount_point,
            min_buffers_to_trigger_read,
            recycle_delay: config.recycle_delay,
            max_recycle_queue_capacity: config.max_recycle_queue_capacity.max(1),
            recycle_queue: Arc::new((Mutex::new(RecycleQueueState::new()), Condvar::new())),
            recycler_thread: Mutex::new(None),
            closed: AtomicBool::new(false),
            self_weak: OnceLock::new(),
        });

        let _ = manager.self_weak.set(Arc::downgrade(&manager));

        if config.register_with_memory_manager {
            memory_manager.set_active_map_partition_counter(Arc::new(
                WeakActiveMapPartitionCounter {
                    target: Arc::downgrade(&manager),
                },
            ));
        }

        debug!(
            min_read_buffers = manager.min_read_buffers,
            max_read_buffers = manager.max_read_buffers,
            threads_per_mount_point = manager.threads_per_mount_point,
            "Initialize buffer stream manager"
        );

        manager
    }

    // -----------------------------------------------------------------------
    // Remote Storage Client Configuration & Resolution
    // -----------------------------------------------------------------------

    /// Sets or replaces the static [`RemotePartitionClients`] used to open DFS map partitions.
    pub fn set_remote_clients(&self, clients: Option<Arc<RemotePartitionClients>>) {
        *self.remote_clients.write() = clients;
    }

    /// Sets or replaces the [`TierStorageManager`] used to dynamically resolve HDFS/S3/OSS
    /// clients (including lazily initialized S3 multipart upload shared state) when opening
    /// DFS map partitions.
    pub fn set_tier_storage_manager(&self, storage_manager: Option<Arc<dyn TierStorageManager>>) {
        *self.tier_storage_manager.write() = storage_manager;
    }

    /// Resolves remote HDFS/S3/OSS partition clients for opening DFS map partitions, combining
    /// any explicitly configured [`RemotePartitionClients`] with dynamically queried clients
    /// from [`TierStorageManager`] (including lazily initialized S3 clients).
    pub fn resolve_remote_clients(&self) -> Option<RemotePartitionClients> {
        let static_clients = self.remote_clients.read().clone();
        let storage_manager = self.tier_storage_manager.read().clone();
        match (static_clients, storage_manager) {
            (Some(explicit), Some(sm)) => {
                let runtime_handle = explicit
                    .runtime_handle
                    .clone()
                    .or_else(|| tokio::runtime::Handle::try_current().ok());
                let dynamic = RemotePartitionClients::from_tier_storage_manager(
                    sm.as_ref(),
                    runtime_handle.clone(),
                );
                Some(RemotePartitionClients {
                    hdfs: explicit.hdfs.clone().or(dynamic.hdfs),
                    s3: explicit.s3.clone().or(dynamic.s3),
                    oss: explicit.oss.clone().or(dynamic.oss),
                    runtime_handle,
                })
            }
            (Some(explicit), None) => Some((*explicit).clone()),
            (None, Some(sm)) => {
                let runtime_handle = tokio::runtime::Handle::try_current().ok();
                Some(RemotePartitionClients::from_tier_storage_manager(
                    sm.as_ref(),
                    runtime_handle,
                ))
            }
            (None, None) => None,
        }
    }

    // -----------------------------------------------------------------------
    // Stream Registration
    // -----------------------------------------------------------------------

    /// Registers a new credit-based map-partition stream synchronously.
    ///
    /// Executes in exact Celeborn wire order:
    /// 1. Looks up or opens the shared [`MapPartitionData`] / [`SegmentMapPartitionData`] for
    ///    `file_info` and attaches the new stream reader atomically.
    /// 2. Calls `try_request_buffer_or_read()` on the partition coordinator.
    /// 3. Invokes `notify_stream_handler(stream_id)` so the client receives `PbStreamHandler`
    ///    strictly before any credited data frames are sent.
    /// 4. Applies `initial_credit` via [`Self::add_credit`] (when `initial_credit > 0`).
    ///
    /// Mirrors `CreditStreamManager.registerStream`.
    #[allow(clippy::too_many_arguments)]
    pub fn register_stream<F>(
        &self,
        notify_stream_handler: F,
        channel: Arc<dyn CreditStreamChannel>,
        shuffle_key: impl Into<String>,
        initial_credit: i32,
        start_sub_index: i32,
        end_sub_index: i32,
        file_info: Arc<DiskFileInfo>,
    ) -> Result<i64>
    where
        F: FnOnce(i64) -> Result<()>,
    {
        if self.is_closed() {
            return Err(CelebornError::already_closed(
                "CreditStreamManager has been shut down",
            ));
        }

        let map_file_meta = file_info.map_file_meta().map_err(|err| {
            CelebornError::invalid_config(format!(
                "DiskFileInfo '{}' does not hold MapFileMeta: {err}",
                file_info.file_path()
            ))
        })?;
        let shuffle_key = shuffle_key.into();
        let file_key = file_info.file_path().to_string();
        let buffer_size = map_file_meta.buffer_size();
        let is_segment = map_file_meta.is_segment_granularity_visible();
        let stream_id = self.next_stream_id.fetch_add(1, Ordering::Relaxed);

        debug!(
            remote_address = %channel.remote_address(),
            stream_id,
            file_path = %file_key,
            "Register stream start"
        );

        // Fast path: attach to an existing active partition without performing file I/O.
        let partition = if let Some(existing) = self.try_attach_to_existing_partition(
            &file_key,
            &channel,
            &shuffle_key,
            buffer_size,
            start_sub_index,
            end_sub_index,
            stream_id,
        )? {
            existing
        } else {
            // Slow path: open local or remote file handles outside the partition map lock.
            let resolved_remote_clients = if file_info.is_dfs() {
                self.resolve_remote_clients()
            } else {
                None
            };
            let file_source =
                PartitionFileSource::open(&file_info, resolved_remote_clients.as_ref())?;
            self.insert_or_attach_partition(
                file_key.clone(),
                file_info,
                file_source,
                is_segment,
                buffer_size,
                &channel,
                &shuffle_key,
                start_sub_index,
                end_sub_index,
                stream_id,
            )?
        };

        self.finalize_stream_registration(
            partition,
            stream_id,
            initial_credit,
            &file_key,
            notify_stream_handler,
        )
    }

    /// Async variant of [`Self::register_stream`] that opens remote HDFS/S3/OSS files without
    /// blocking a Tokio worker thread.
    #[allow(clippy::too_many_arguments)]
    pub async fn register_stream_async<F>(
        &self,
        notify_stream_handler: F,
        channel: Arc<dyn CreditStreamChannel>,
        shuffle_key: impl Into<String>,
        initial_credit: i32,
        start_sub_index: i32,
        end_sub_index: i32,
        file_info: Arc<DiskFileInfo>,
    ) -> Result<i64>
    where
        F: FnOnce(i64) -> Result<()>,
    {
        if self.is_closed() {
            return Err(CelebornError::already_closed(
                "CreditStreamManager has been shut down",
            ));
        }

        let map_file_meta = file_info.map_file_meta().map_err(|err| {
            CelebornError::invalid_config(format!(
                "DiskFileInfo '{}' does not hold MapFileMeta: {err}",
                file_info.file_path()
            ))
        })?;
        let shuffle_key = shuffle_key.into();
        let file_key = file_info.file_path().to_string();
        let buffer_size = map_file_meta.buffer_size();
        let is_segment = map_file_meta.is_segment_granularity_visible();
        let stream_id = self.next_stream_id.fetch_add(1, Ordering::Relaxed);

        debug!(
            remote_address = %channel.remote_address(),
            stream_id,
            file_path = %file_key,
            "Register stream start (async)"
        );

        let partition = if let Some(existing) = self.try_attach_to_existing_partition(
            &file_key,
            &channel,
            &shuffle_key,
            buffer_size,
            start_sub_index,
            end_sub_index,
            stream_id,
        )? {
            existing
        } else {
            let resolved_remote_clients = if file_info.is_dfs() {
                self.resolve_remote_clients()
            } else {
                None
            };
            let file_source =
                PartitionFileSource::open_async(&file_info, resolved_remote_clients.as_ref())
                    .await?;
            self.insert_or_attach_partition(
                file_key.clone(),
                file_info,
                file_source,
                is_segment,
                buffer_size,
                &channel,
                &shuffle_key,
                start_sub_index,
                end_sub_index,
                stream_id,
            )?
        };

        self.finalize_stream_registration(
            partition,
            stream_id,
            initial_credit,
            &file_key,
            notify_stream_handler,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn try_attach_to_existing_partition(
        &self,
        file_key: &str,
        channel: &Arc<dyn CreditStreamChannel>,
        shuffle_key: &str,
        buffer_size: i32,
        start_sub_index: i32,
        end_sub_index: i32,
        stream_id: i64,
    ) -> Result<Option<ActiveMapPartition>> {
        let map = self.active_map_partitions.lock();
        if self.is_closed() {
            return Err(CelebornError::already_closed(
                "CreditStreamManager has been shut down",
            ));
        }
        if let Some(existing) = map.get(file_key) {
            if !existing.is_released() {
                self.initialize_stream_state_and_partition_reader(
                    Arc::clone(channel),
                    shuffle_key.to_string(),
                    buffer_size,
                    file_key.to_string(),
                    start_sub_index,
                    end_sub_index,
                    stream_id,
                    existing,
                )?;
                return Ok(Some(existing.clone()));
            }
        }
        Ok(None)
    }

    #[allow(clippy::too_many_arguments)]
    fn insert_or_attach_partition(
        &self,
        file_key: String,
        file_info: Arc<DiskFileInfo>,
        file_source: PartitionFileSource,
        is_segment: bool,
        buffer_size: i32,
        channel: &Arc<dyn CreditStreamChannel>,
        shuffle_key: &str,
        start_sub_index: i32,
        end_sub_index: i32,
        stream_id: i64,
    ) -> Result<ActiveMapPartition> {
        let mut map = self.active_map_partitions.lock();
        if self.is_closed() {
            return Err(CelebornError::already_closed(
                "CreditStreamManager has been shut down",
            ));
        }

        if let Some(existing) = map.get(&file_key) {
            if !existing.is_released() {
                self.initialize_stream_state_and_partition_reader(
                    Arc::clone(channel),
                    shuffle_key.to_string(),
                    buffer_size,
                    file_key,
                    start_sub_index,
                    end_sub_index,
                    stream_id,
                    existing,
                )?;
                return Ok(existing.clone());
            }
        }

        let partition = self.create_active_partition(file_info, file_source, is_segment)?;
        if let Err(err) = self.initialize_stream_state_and_partition_reader(
            Arc::clone(channel),
            shuffle_key.to_string(),
            buffer_size,
            file_key.clone(),
            start_sub_index,
            end_sub_index,
            stream_id,
            &partition,
        ) {
            partition.close();
            return Err(err);
        }

        let replaced = map.insert(file_key, partition.clone());
        if replaced.is_none() {
            self.active_partition_count.fetch_add(1, Ordering::AcqRel);
        }
        Ok(partition)
    }

    fn create_active_partition(
        &self,
        file_info: Arc<DiskFileInfo>,
        file_source: PartitionFileSource,
        is_segment: bool,
    ) -> Result<ActiveMapPartition> {
        let recycle_cb = self.make_recycle_callback();
        if is_segment {
            let segment_data = SegmentMapPartitionData::with_file_source(
                self.min_read_buffers,
                self.max_read_buffers,
                &self.storage_fetcher_pool,
                self.threads_per_mount_point,
                file_info,
                recycle_cb,
                self.min_buffers_to_trigger_read,
                Arc::clone(&self.memory_manager),
                file_source,
            )?;
            Ok(ActiveMapPartition::Segment(segment_data))
        } else {
            let data = MapPartitionData::with_file_source(
                self.min_read_buffers,
                self.max_read_buffers,
                &self.storage_fetcher_pool,
                self.threads_per_mount_point,
                file_info,
                recycle_cb,
                self.min_buffers_to_trigger_read,
                Arc::clone(&self.memory_manager),
                file_source,
            )?;
            Ok(ActiveMapPartition::Standard(data))
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn initialize_stream_state_and_partition_reader(
        &self,
        channel: Arc<dyn CreditStreamChannel>,
        shuffle_key: String,
        buffer_size: i32,
        file_key: String,
        start_sub_index: i32,
        end_sub_index: i32,
        stream_id: i64,
        partition: &ActiveMapPartition,
    ) -> Result<()> {
        let channel_id = channel.channel_id();
        // Set up reader first so a validation error leaves `streams` and secondary indexes clean.
        partition.setup_data_partition_reader(
            start_sub_index,
            end_sub_index,
            stream_id,
            Arc::clone(&channel),
        )?;

        let state = Arc::new(CreditStreamState {
            stream_id,
            associated_channel: channel,
            channel_id,
            shuffle_key: shuffle_key.clone(),
            buffer_size,
            map_partition_data: partition.clone(),
            file_key,
        });

        // Insert into `streams` first so concurrent index scans observe the stream state.
        self.streams.insert(stream_id, state);
        self.shuffle_stream_ids
            .entry(shuffle_key)
            .or_default()
            .insert(stream_id);
        self.channel_stream_ids
            .entry(channel_id)
            .or_default()
            .insert(stream_id);

        Ok(())
    }

    fn finalize_stream_registration<F>(
        &self,
        partition: ActiveMapPartition,
        stream_id: i64,
        initial_credit: i32,
        file_key: &str,
        notify_stream_handler: F,
    ) -> Result<i64>
    where
        F: FnOnce(i64) -> Result<()>,
    {
        partition.try_request_buffer_or_read();

        if let Err(err) = notify_stream_handler(stream_id) {
            warn!(
                stream_id,
                file_path = %file_key,
                error = %err,
                "Failed to notify stream handler during registerStream; recycling stream"
            );
            self.recycle_stream(stream_id);
            return Err(err);
        }

        self.add_credit(initial_credit, stream_id);

        debug!(stream_id, file_path = %file_key, "Register stream");
        Ok(stream_id)
    }

    fn make_recycle_callback(&self) -> RecycleStreamByIdFn {
        let weak = self.self_weak.get().cloned().unwrap_or_default();
        Arc::new(move |stream_id: i64| {
            if let Some(manager) = weak.upgrade() {
                manager.recycle_stream(stream_id);
            }
        })
    }

    // -----------------------------------------------------------------------
    // Credit & Segment Notifications
    // -----------------------------------------------------------------------

    /// Adds `num_credit` send credits to `stream_id`.
    ///
    /// Safely ignores unknown/already-cleaned streams (matching Flink hybrid-shuffle semantics)
    /// and ignores non-positive credits.
    ///
    /// Mirrors `CreditStreamManager.addCredit(int numCredit, long streamId)`.
    pub fn add_credit(&self, num_credit: i32, stream_id: i64) {
        let Some(stream_state) = self.get_stream_state(stream_id) else {
            // In Flink hybrid shuffle integration strategy, the stream may release in worker
            // before client receives BufferStreamEnd, so ignore non-existent streams.
            warn!(
                stream_id,
                num_credit, "Ignore AddCredit from stream {}, numCredit {}.", stream_id, num_credit
            );
            return;
        };

        debug!(
            stream_id,
            num_credit, "streamId: {}, add credit: {}", stream_id, num_credit
        );
        if num_credit > 0
            && catch_unwind(AssertUnwindSafe(|| {
                stream_state
                    .map_partition_data
                    .add_reader_credit(num_credit, stream_id);
            }))
            .is_err()
        {
            error!(
                stream_id,
                num_credit, "streamId: {}, failed to add credit: {}", stream_id, num_credit
            );
        }
    }

    /// Convenience adapter for handling a decoded [`PbReadAddCredit`] message.
    #[inline]
    pub fn handle_read_add_credit(&self, msg: &PbReadAddCredit) {
        self.add_credit(msg.credit, msg.stream_id);
    }

    /// Notifies a segment-granular stream that the client requires `required_segment_id` for
    /// `sub_partition_id`.
    ///
    /// Safely ignores unknown/already-cleaned streams, and logs a warning without panicking if
    /// invoked for a non-segment stream.
    ///
    /// Mirrors `CreditStreamManager.notifyRequiredSegment(int requiredSegmentId, long streamId, int subPartitionId)`.
    pub fn notify_required_segment(
        &self,
        required_segment_id: i32,
        stream_id: i64,
        sub_partition_id: i32,
    ) {
        let Some(stream_state) = self.get_stream_state(stream_id) else {
            warn!(
                stream_id,
                sub_partition_id,
                required_segment_id,
                "Ignore RequiredSegment from stream {}, subPartition {}, segmentId {}.",
                stream_id,
                sub_partition_id,
                required_segment_id
            );
            return;
        };

        debug!(
            stream_id,
            required_segment_id,
            sub_partition_id,
            "Receive RequiredSegment from client, streamId: {}, requiredSegmentId: {}, subPartitionId: {}",
            stream_id,
            required_segment_id,
            sub_partition_id
        );

        stream_state.map_partition_data.notify_required_segment_id(
            required_segment_id,
            stream_id,
            sub_partition_id,
        );
    }

    /// Convenience adapter for handling a decoded [`PbNotifyRequiredSegment`] message.
    #[inline]
    pub fn handle_notify_required_segment(&self, msg: &PbNotifyRequiredSegment) {
        self.notify_required_segment(msg.required_segment_id, msg.stream_id, msg.sub_partition_id);
    }

    // -----------------------------------------------------------------------
    // Stream End, Connection Termination & Expired Shuffle Cleanup
    // -----------------------------------------------------------------------

    /// Handles a client-initiated `BufferStreamEnd` / `PbBufferStreamEnd(CreditStream)` by
    /// scheduling the stream for delayed recycling.
    ///
    /// Mirrors `CreditStreamManager.notifyStreamEndByClient(long streamId)`.
    #[inline]
    pub fn notify_stream_end_by_client(&self, stream_id: i64) {
        self.recycle_stream(stream_id);
    }

    /// Convenience adapter for handling a decoded [`PbBufferStreamEnd`] control message.
    ///
    /// Schedules recycling only when `msg.stream_type == StreamType::CreditStream as i32`.
    /// Returns `true` if handled as a credit stream.
    pub fn handle_buffer_stream_end(&self, msg: &PbBufferStreamEnd) -> bool {
        if msg.stream_type == StreamType::CreditStream as i32 {
            self.notify_stream_end_by_client(msg.stream_id);
            true
        } else {
            warn!(
                stream_id = msg.stream_id,
                stream_type = msg.stream_type,
                "Ignoring non-CreditStream PbBufferStreamEnd in CreditStreamManager"
            );
            false
        }
    }

    /// Schedules delayed recycling for every credit stream associated with `channel`.
    ///
    /// Returns the list of stream IDs scheduled for recycling.
    ///
    /// Mirrors `CreditStreamManager.connectionTerminated(Channel)`.
    pub fn connection_terminated(&self, channel: &dyn CreditStreamChannel) -> Vec<i64> {
        self.connection_terminated_by_id(channel.channel_id())
    }

    /// Schedules delayed recycling for every credit stream associated with `channel_id`.
    ///
    /// Returns the list of stream IDs scheduled for recycling.
    pub fn connection_terminated_by_id(&self, channel_id: usize) -> Vec<i64> {
        let stream_ids: Vec<i64> = self
            .channel_stream_ids
            .get(&channel_id)
            .map(|set| set.iter().copied().collect())
            .unwrap_or_default();

        for &stream_id in &stream_ids {
            info!(
                stream_id,
                channel_id, "connection closed, clean streamId: {}", stream_id
            );
            self.recycle_stream(stream_id);
        }

        stream_ids
    }

    /// Cleans up all credit streams belonging to `expired_shuffle_keys`.
    ///
    /// Attempts immediate resource release via [`Self::clean_resource`] so expired partition file
    /// handles and read buffers are reclaimed promptly before/as storage files are removed. Any
    /// stream with in-flight buffers still draining is automatically re-scheduled on the delayed
    /// recycler until finished.
    ///
    /// Returns the stream IDs found for the expired shuffle keys.
    pub fn cleanup_expired_shuffle_key<'a, I>(&self, expired_shuffle_keys: I) -> Vec<i64>
    where
        I: IntoIterator<Item = &'a str>,
    {
        let keys: Vec<&'a str> = expired_shuffle_keys.into_iter().collect();
        if keys.is_empty() {
            return Vec::new();
        }

        info!(
            expired_shuffle_keys = %keys.join(","),
            "Clean up expired credit stream shuffle keys"
        );

        let mut target_stream_ids = Vec::new();
        for expired_key in keys {
            if let Some(set) = self.shuffle_stream_ids.get(expired_key) {
                target_stream_ids.extend(set.iter().copied());
            }
        }

        for &stream_id in &target_stream_ids {
            let _ = self.clean_resource(stream_id);
        }

        info!(
            remaining_streams = self.streams.len(),
            remaining_partitions = self.get_active_map_partition_count(),
            cleaned_candidates = target_stream_ids.len(),
            "Cleaned up expired credit stream shuffle keys"
        );

        target_stream_ids
    }

    /// Convenience wrapper accepting a `&HashSet<String>` of expired shuffle keys.
    pub fn cleanup_expired_shuffle_keys(&self, expired_shuffle_keys: &HashSet<String>) -> Vec<i64> {
        self.cleanup_expired_shuffle_key(expired_shuffle_keys.iter().map(String::as_str))
    }

    // -----------------------------------------------------------------------
    // Delayed Recycling & Resource Cleanup
    // -----------------------------------------------------------------------

    /// Enqueues `stream_id` into the bounded delayed-recycle queue and lazily starts the
    /// background recycler thread.
    ///
    /// Mirrors `CreditStreamManager.recycleStream(long streamId)`.
    pub fn recycle_stream(&self, stream_id: i64) {
        if self.is_closed() {
            return;
        }

        let overflow = {
            let (lock, cv) = &*self.recycle_queue;
            let mut state = lock.lock();
            if state.stopped {
                return;
            }
            if !state.pending.contains(&stream_id) {
                if state.heap.len() >= self.max_recycle_queue_capacity {
                    true
                } else {
                    let seq = state.next_seq;
                    state.next_seq = state.next_seq.wrapping_add(1);
                    state.pending.insert(stream_id);
                    state
                        .heap
                        .push(DelayedStreamId::new(stream_id, self.recycle_delay, seq));
                    cv.notify_one();
                    false
                }
            } else {
                false
            }
        };

        if overflow {
            warn!(
                stream_id,
                capacity = self.max_recycle_queue_capacity,
                "CreditStreamManager recycle queue full; cleaning stream synchronously"
            );
            let _ = self.clean_resource(stream_id);
            return;
        }

        self.start_recycle_thread();
    }

    fn start_recycle_thread(&self) {
        if self.is_closed() {
            return;
        }
        let mut guard = self.recycler_thread.lock();
        if guard.is_some() || self.is_closed() {
            return;
        }
        let Some(weak_self) = self.self_weak.get().cloned() else {
            return;
        };
        let queue = Arc::clone(&self.recycle_queue);
        match thread::Builder::new()
            .name("worker-credit-stream-manager-recycler".to_string())
            .spawn(move || {
                Self::recycler_loop(queue, weak_self);
            }) {
            Ok(handle) => {
                *guard = Some(handle);
                info!("start stream recycle thread");
            }
            Err(err) => {
                error!(
                    error = %err,
                    "Failed to spawn worker-credit-stream-manager-recycler thread"
                );
            }
        }
    }

    fn recycler_loop(
        queue: Arc<(Mutex<RecycleQueueState>, Condvar)>,
        weak_manager: Weak<CreditStreamManager>,
    ) {
        let (lock, cv) = &*queue;
        loop {
            let stream_id = {
                let mut state = lock.lock();
                loop {
                    if state.stopped {
                        return;
                    }
                    let Some(&top) = state.heap.peek() else {
                        cv.wait(&mut state);
                        continue;
                    };
                    let now = Instant::now();
                    if now >= top.deadline {
                        let popped = state.heap.pop().expect("peeked entry must exist");
                        state.pending.remove(&popped.stream_id);
                        break popped.stream_id;
                    }
                    cv.wait_until(&mut state, top.deadline);
                }
            };

            let Some(manager) = weak_manager.upgrade() else {
                return;
            };
            if catch_unwind(AssertUnwindSafe(|| {
                let _ = manager.clean_resource(stream_id);
            }))
            .is_err()
            {
                warn!(
                    stream_id,
                    "CreditStreamManager recycler caught panic during clean_resource"
                );
            }
            // Drop strong Arc before waiting so idle recycler never pins the manager alive.
            drop(manager);
        }
    }

    /// Attempts to release and remove `stream_id`, closing its [`ActiveMapPartition`] if no
    /// readers remain.
    ///
    /// Returns `true` if `stream_id` was completely cleaned (or was already absent), or `false`
    /// if in-use buffers are still draining (in which case `stream_id` is re-scheduled for
    /// delayed retry unless the manager is closed).
    ///
    /// Mirrors `CreditStreamManager.cleanResource(Long streamId)`.
    pub fn clean_resource(&self, stream_id: i64) -> bool {
        debug!(stream_id, "received clean stream: {}", stream_id);
        let Some(stream_state) = self.get_stream_state(stream_id) else {
            return true;
        };

        let partition = &stream_state.map_partition_data;
        if partition.release_reader(stream_id) {
            if let Some((_, removed_state)) = self.streams.remove(&stream_id) {
                self.remove_from_shuffle_index(&removed_state.shuffle_key, stream_id);
                self.remove_from_channel_index(removed_state.channel_id, stream_id);
            }

            if partition.is_readers_empty() {
                let removed_partition = {
                    let mut map = self.active_map_partitions.lock();
                    let should_remove = map
                        .get(&stream_state.file_key)
                        .is_some_and(|entry| entry.ptr_eq(partition) && entry.is_readers_empty());
                    if should_remove {
                        let removed = map.remove(&stream_state.file_key);
                        if removed.is_some() {
                            self.active_partition_count.fetch_sub(1, Ordering::AcqRel);
                        }
                        removed
                    } else {
                        None
                    }
                };
                if let Some(closed_partition) = removed_partition {
                    closed_partition.close();
                }
            }
            true
        } else {
            debug!(stream_id, "retry clean stream: {}", stream_id);
            if !self.is_closed() {
                self.recycle_stream(stream_id);
            }
            false
        }
    }

    fn remove_from_shuffle_index(&self, shuffle_key: &str, stream_id: i64) {
        if let Some(mut entry) = self.shuffle_stream_ids.get_mut(shuffle_key) {
            entry.remove(&stream_id);
            let is_empty = entry.is_empty();
            drop(entry);
            if is_empty {
                self.shuffle_stream_ids
                    .remove_if(shuffle_key, |_, ids| ids.is_empty());
            }
        }
    }

    fn remove_from_channel_index(&self, channel_id: usize, stream_id: i64) {
        if let Some(mut entry) = self.channel_stream_ids.get_mut(&channel_id) {
            entry.remove(&stream_id);
            let is_empty = entry.is_empty();
            drop(entry);
            if is_empty {
                self.channel_stream_ids
                    .remove_if(&channel_id, |_, ids| ids.is_empty());
            }
        }
    }

    // -----------------------------------------------------------------------
    // Inspection, Metrics & Lifecycle
    // -----------------------------------------------------------------------

    /// Returns the shuffle key registered for `stream_id`, if active.
    ///
    /// Mirrors `CreditStreamManager.getStreamShuffleKey(Long streamId)`.
    pub fn get_stream_shuffle_key(&self, stream_id: i64) -> Option<String> {
        self.streams
            .get(&stream_id)
            .map(|entry| entry.shuffle_key.clone())
    }

    /// Returns the [`CreditStreamState`] for `stream_id`, if active.
    pub fn get_stream_state(&self, stream_id: i64) -> Option<Arc<CreditStreamState>> {
        self.streams
            .get(&stream_id)
            .map(|entry| Arc::clone(entry.value()))
    }

    /// Returns the number of active credit streams (`CreditStreamManager.getStreamsCount()`).
    #[inline]
    pub fn get_streams_count(&self) -> usize {
        self.streams.len()
    }

    /// Returns the number of currently active map partitions in O(1) lock-free time
    /// (`CreditStreamManager.getActiveMapPartitionCount()`).
    #[inline]
    pub fn get_active_map_partition_count(&self) -> usize {
        self.active_partition_count.load(Ordering::Acquire)
    }

    /// Returns the number of stream IDs currently waiting in the delayed recycle queue
    /// (`CreditStreamManager.numRecycleStreams()`).
    pub fn num_recycle_streams(&self) -> usize {
        self.recycle_queue.0.lock().heap.len()
    }

    /// Returns a reference to the underlying active streams map (`CreditStreamManager.getStreams()`).
    #[inline]
    pub fn streams(&self) -> &DashMap<i64, Arc<CreditStreamState>> {
        &self.streams
    }

    /// Returns a snapshot of active stream IDs belonging to `shuffle_key`.
    pub fn stream_ids_for_shuffle(&self, shuffle_key: &str) -> Vec<i64> {
        self.shuffle_stream_ids
            .get(shuffle_key)
            .map(|set| set.iter().copied().collect())
            .unwrap_or_default()
    }

    /// Returns a reference to the shared per-mount-point [`StorageFetcherPool`].
    #[inline]
    pub fn storage_fetcher_pool(&self) -> &Arc<StorageFetcherPool> {
        &self.storage_fetcher_pool
    }

    /// Returns a reference to the associated [`MemoryManager`].
    #[inline]
    pub fn memory_manager(&self) -> &Arc<MemoryManager> {
        &self.memory_manager
    }

    /// Returns `true` once [`Self::close`] / [`Self::shutdown`] has been called.
    #[inline]
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Closes this manager with the default shutdown timeout.
    pub fn close(&self) {
        self.shutdown(DEFAULT_SHUTDOWN_TIMEOUT);
    }

    /// Stops the background recycler thread, releases all active streams and map partitions, and
    /// shuts down all per-mount-point [`ReadExecutor`](crate::map_partition::ReadExecutor)s.
    pub fn shutdown(&self, timeout: Duration) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }

        // Stop recycle queue and wake recycler thread.
        {
            let (lock, cv) = &*self.recycle_queue;
            let mut state = lock.lock();
            state.stopped = true;
            state.heap.clear();
            state.pending.clear();
            cv.notify_all();
        }

        // Join recycler thread outside lock (skip self-join if dropped from recycler thread).
        let handle = self.recycler_thread.lock().take();
        if let Some(handle) = handle {
            if handle.thread().id() != thread::current().id() {
                let deadline = Instant::now() + timeout;
                if timeout.is_zero() {
                    let _ = handle.join();
                } else {
                    while !handle.is_finished() && Instant::now() < deadline {
                        thread::sleep(Duration::from_millis(2));
                    }
                    if handle.is_finished() {
                        let _ = handle.join();
                    }
                }
            }
        }

        // Release all remaining streams.
        let remaining_ids: Vec<i64> = self.streams.iter().map(|e| *e.key()).collect();
        for stream_id in remaining_ids {
            if let Some((_, state)) = self.streams.remove(&stream_id) {
                let _ = state.map_partition_data.release_reader(stream_id);
            }
        }
        self.shuffle_stream_ids.clear();
        self.channel_stream_ids.clear();

        // Close all remaining active map partitions.
        let partitions: Vec<ActiveMapPartition> = {
            let mut map = self.active_map_partitions.lock();
            self.active_partition_count.store(0, Ordering::Release);
            map.drain().map(|(_, p)| p).collect()
        };
        for partition in partitions {
            partition.close();
        }

        // Shut down per-mount reader thread pools.
        self.storage_fetcher_pool.shutdown(timeout);
    }
}

impl ActiveMapPartitionCounter for CreditStreamManager {
    #[inline]
    fn active_map_partition_count(&self) -> usize {
        self.get_active_map_partition_count()
    }
}

impl Drop for CreditStreamManager {
    fn drop(&mut self) {
        self.shutdown(DEFAULT_SHUTDOWN_TIMEOUT);
    }
}

// ---------------------------------------------------------------------------
// Unit Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    use std::fs;
    use std::path::Path;
    use std::sync::atomic::AtomicUsize;

    use byteorder::{BigEndian, ByteOrder};
    use celeborn_proto::domain::{StorageType, UserIdentifier};
    use celeborn_proto::file_meta::{FileMeta, MapFileMeta, ReduceFileMeta, SegmentIndex};
    use celeborn_proto::pb::MessageType as ProtoMessageType;
    use celeborn_proto::TransportMessage;
    use celeborn_storage::memory::{MemoryManagerOptions, ReadBufferTargetChangeListener};
    use celeborn_transport::protocol::{RequestMessage, RpcRequest};
    use tempfile::tempdir;

    use crate::readers::HEADER_BUFFER_SIZE;
    use crate::segment_map_partition::END_OF_SEGMENT_BUFFER_DATA_TYPE;

    // -----------------------------------------------------------------------
    // Test Helpers
    // -----------------------------------------------------------------------

    struct RecordingChannel {
        id: usize,
        remote: String,
        messages: Mutex<Vec<RequestMessage>>,
        events: Mutex<Vec<String>>,
        active: AtomicBool,
    }

    impl RecordingChannel {
        fn new(id: usize) -> Arc<Self> {
            Arc::new(Self {
                id,
                remote: format!("127.0.0.1:{}", 20000 + id),
                messages: Mutex::new(Vec::new()),
                events: Mutex::new(Vec::new()),
                active: AtomicBool::new(true),
            })
        }

        fn record_event(&self, event: impl Into<String>) {
            self.events.lock().push(event.into());
        }

        fn events(&self) -> Vec<String> {
            self.events.lock().clone()
        }

        fn read_data_messages(&self) -> Vec<(i64, Vec<u8>)> {
            self.messages
                .lock()
                .iter()
                .filter_map(|m| match m {
                    RequestMessage::ReadData(rd) => {
                        let bytes = rd.body().to_bytes().ok()?.to_vec();
                        Some((rd.stream_id(), bytes))
                    }
                    _ => None,
                })
                .collect()
        }

        fn sub_partition_read_data_messages(&self) -> Vec<(i64, i32, Vec<u8>)> {
            self.messages
                .lock()
                .iter()
                .filter_map(|m| match m {
                    RequestMessage::SubPartitionReadData(rd) => {
                        let bytes = rd.body().to_bytes().ok()?.to_vec();
                        Some((rd.stream_id(), rd.sub_partition_id(), bytes))
                    }
                    _ => None,
                })
                .collect()
        }

        fn backlog_announcements(&self) -> Vec<(i64, i32)> {
            self.messages
                .lock()
                .iter()
                .filter_map(|m| match m {
                    RequestMessage::BacklogAnnouncement(b) => Some((b.stream_id(), b.backlog())),
                    _ => None,
                })
                .collect()
        }

        fn stream_end_ids(&self) -> Vec<i64> {
            self.messages
                .lock()
                .iter()
                .filter_map(|m| match m {
                    RequestMessage::RpcRequest(RpcRequest { body, .. }) => {
                        let raw = body.to_bytes().ok()?;
                        let tm = TransportMessage::from_bytes(raw).ok()?;
                        if tm.message_type() == Some(ProtoMessageType::BufferStreamEnd) {
                            let end: PbBufferStreamEnd = tm.parse_payload().ok()?;
                            Some(end.stream_id)
                        } else {
                            None
                        }
                    }
                    _ => None,
                })
                .collect()
        }
    }

    impl CreditStreamChannel for RecordingChannel {
        fn write_and_flush(&self, msg: RequestMessage) -> Result<()> {
            let label = match &msg {
                RequestMessage::ReadData(rd) => format!("ReadData({})", rd.stream_id()),
                RequestMessage::SubPartitionReadData(rd) => {
                    format!(
                        "SubPartitionReadData({},sub={})",
                        rd.stream_id(),
                        rd.sub_partition_id()
                    )
                }
                RequestMessage::BacklogAnnouncement(b) => {
                    format!("Backlog({},{})", b.stream_id(), b.backlog())
                }
                RequestMessage::RpcRequest(_) => "RpcRequest".to_string(),
                other => format!("{other:?}"),
            };
            self.events.lock().push(label);
            self.messages.lock().push(msg);
            Ok(())
        }

        fn is_active(&self) -> bool {
            self.active.load(Ordering::Acquire)
        }

        fn remote_address(&self) -> String {
            self.remote.clone()
        }

        fn channel_id(&self) -> usize {
            self.id
        }
    }

    fn make_memory_manager() -> Arc<MemoryManager> {
        let conf = CelebornConf::new();
        conf.set("celeborn.worker.memory.readBuffer.allocationWait", "5ms")
            .unwrap();
        conf.set("celeborn.worker.memory.readBuffer.processTimeout", "2s")
            .unwrap();
        MemoryManager::with_options(
            &conf,
            MemoryManagerOptions {
                max_direct_memory: Some(64 * 1024 * 1024),
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .expect("memory manager")
    }

    fn build_record(sub_id: i32, attempt_id: i32, batch_id: i32, payload: &[u8]) -> Vec<u8> {
        let mut buf = vec![0u8; HEADER_BUFFER_SIZE + payload.len()];
        BigEndian::write_i32(&mut buf[0..4], sub_id);
        BigEndian::write_i32(&mut buf[4..8], attempt_id);
        BigEndian::write_i32(&mut buf[8..12], batch_id);
        BigEndian::write_i32(&mut buf[12..16], payload.len() as i32);
        buf[HEADER_BUFFER_SIZE..].copy_from_slice(payload);
        buf
    }

    /// Writes a standard map partition data + index file containing `num_subpartitions`
    /// subpartitions, each with `records_per_sub` records of payload size `payload_len`.
    fn write_standard_map_partition(
        dir: &Path,
        name: &str,
        mount_point: &str,
        num_subpartitions: i32,
        records_per_sub: usize,
        payload_len: usize,
        buffer_size: i32,
    ) -> Arc<DiskFileInfo> {
        let data_path = dir.join(name);
        let index_path = dir.join(format!("{name}.index"));

        let mut data_bytes = Vec::new();
        let mut index_bytes = Vec::new();

        for sub in 0..num_subpartitions {
            let offset = data_bytes.len() as i64;
            for rec in 0..records_per_sub {
                let payload =
                    vec![((sub as u8).wrapping_mul(17)).wrapping_add(rec as u8); payload_len];
                data_bytes.extend_from_slice(&build_record(sub, 0, rec as i32, &payload));
            }
            let len = data_bytes.len() as i64 - offset;
            let mut entry = [0u8; 16];
            BigEndian::write_i64(&mut entry[0..8], offset);
            BigEndian::write_i64(&mut entry[8..16], len);
            index_bytes.extend_from_slice(&entry);
        }

        fs::write(&data_path, &data_bytes).expect("write data file");
        fs::write(&index_path, &index_bytes).expect("write index file");

        let meta = MapFileMeta::new(buffer_size, num_subpartitions);
        meta.set_mount_point(mount_point.to_string());
        meta.set_is_writer_closed(true);

        Arc::new(DiskFileInfo::with_bytes_flushed(
            UserIdentifier::default(),
            true,
            FileMeta::Map(meta),
            data_path.to_string_lossy().to_string(),
            Some(StorageType::Hdd),
            data_bytes.len() as i64,
        ))
    }

    /// Writes a segment-granular map partition where subpartition 0 has 2 segments:
    /// - segment 0: 1 data buffer + 1 EndOfSegment marker buffer (buffer indexes 0, 1)
    /// - segment 1: 1 data buffer + 1 EndOfSegment marker buffer (buffer indexes 2, 3)
    fn write_segment_map_partition(
        dir: &Path,
        name: &str,
        mount_point: &str,
        buffer_size: i32,
    ) -> Arc<DiskFileInfo> {
        let data_path = dir.join(name);
        let index_path = dir.join(format!("{name}.index"));

        let mut data_bytes = Vec::new();
        // Record 0: normal data buffer (dataType = 1, not EndOfSegment)
        let rec0 = build_record(0, 0, 0, &[1u8, 0xAA, 0xBB, 0xCC]);
        // Record 1: EndOfSegment marker (dataType = 7)
        let rec1 = build_record(0, 0, 1, &[END_OF_SEGMENT_BUFFER_DATA_TYPE, 0x00]);
        // Record 2: segment 1 normal data buffer
        let rec2 = build_record(0, 0, 2, &[1u8, 0xDD, 0xEE, 0xFF]);
        // Record 3: segment 1 EndOfSegment marker
        let rec3 = build_record(0, 0, 3, &[END_OF_SEGMENT_BUFFER_DATA_TYPE, 0x01]);

        data_bytes.extend_from_slice(&rec0);
        data_bytes.extend_from_slice(&rec1);
        data_bytes.extend_from_slice(&rec2);
        data_bytes.extend_from_slice(&rec3);

        let mut index_bytes = [0u8; 16];
        BigEndian::write_i64(&mut index_bytes[0..8], 0);
        BigEndian::write_i64(&mut index_bytes[8..16], data_bytes.len() as i64);

        fs::write(&data_path, &data_bytes).expect("write segment data file");
        fs::write(&index_path, index_bytes).expect("write segment index file");

        let mut seg_map = HashMap::new();
        seg_map.insert(0, 0); // buffer_index 0 -> segment 0
        seg_map.insert(2, 1); // buffer_index 2 -> segment 1
        let mut writing_seg = HashMap::new();
        writing_seg.insert(0, 1);

        let meta = MapFileMeta::with_segments(
            buffer_size,
            1,
            true,
            writing_seg,
            vec![SegmentIndex::from_map(seg_map)],
        );
        meta.set_mount_point(mount_point.to_string());
        meta.set_is_writer_closed(true);

        Arc::new(DiskFileInfo::with_bytes_flushed(
            UserIdentifier::default(),
            true,
            FileMeta::Map(meta),
            data_path.to_string_lossy().to_string(),
            Some(StorageType::Hdd),
            data_bytes.len() as i64,
        ))
    }

    fn wait_until<F>(timeout: Duration, mut cond: F) -> bool
    where
        F: FnMut() -> bool,
    {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if cond() {
                return true;
            }
            thread::sleep(Duration::from_millis(5));
        }
        cond()
    }

    /// Channel that blocks on the first `ReadData` write until released, allowing tests to
    /// exercise `clean_resource` retry while a read buffer is actively in-flight.
    struct BlockingReadDataChannel {
        id: usize,
        entered: Arc<(Mutex<bool>, Condvar)>,
        release: Arc<(Mutex<bool>, Condvar)>,
        read_data_count: AtomicUsize,
    }

    impl BlockingReadDataChannel {
        fn new(id: usize) -> Arc<Self> {
            Arc::new(Self {
                id,
                entered: Arc::new((Mutex::new(false), Condvar::new())),
                release: Arc::new((Mutex::new(false), Condvar::new())),
                read_data_count: AtomicUsize::new(0),
            })
        }

        fn wait_entered(&self, timeout: Duration) -> bool {
            let (lock, cv) = &*self.entered;
            let mut guard = lock.lock();
            if !*guard {
                let _ = cv.wait_for(&mut guard, timeout);
            }
            *guard
        }

        fn unblock(&self) {
            let (lock, cv) = &*self.release;
            *lock.lock() = true;
            cv.notify_all();
        }
    }

    impl CreditStreamChannel for BlockingReadDataChannel {
        fn write_and_flush(&self, msg: RequestMessage) -> Result<()> {
            if matches!(msg, RequestMessage::ReadData(_))
                && self.read_data_count.fetch_add(1, Ordering::AcqRel) == 0
            {
                {
                    let (lock, cv) = &*self.entered;
                    *lock.lock() = true;
                    cv.notify_all();
                }
                let (lock, cv) = &*self.release;
                let mut guard = lock.lock();
                while !*guard {
                    cv.wait(&mut guard);
                }
            }
            Ok(())
        }

        fn is_active(&self) -> bool {
            true
        }

        fn remote_address(&self) -> String {
            format!("127.0.0.1:{}", 30000 + self.id)
        }

        fn channel_id(&self) -> usize {
            self.id
        }
    }

    // -----------------------------------------------------------------------
    // Tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_standard_stream_credit_backpressure_and_auto_recycle() {
        let dir = tempdir().unwrap();
        let mm = make_memory_manager();
        let mgr = CreditStreamManager::with_config(
            CreditStreamManagerConfig::new(2, 8, 2, 1)
                .with_recycle_delay(Duration::from_millis(20))
                .with_initial_stream_id(1000),
            Arc::clone(&mm),
        );

        // 1 subpartition with 3 records, buffer_size = 64 so each record fits in 1 buffer (header 16 + payload 48 = 64).
        let file_info = write_standard_map_partition(dir.path(), "part-0", "/mnt/d0", 1, 3, 48, 64);
        let channel = RecordingChannel::new(1);

        let notified_id = Arc::new(AtomicI64::new(-1));
        let notified_clone = Arc::clone(&notified_id);

        let stream_id = mgr
            .register_stream(
                move |sid| {
                    notified_clone.store(sid, Ordering::SeqCst);
                    Ok(())
                },
                Arc::clone(&channel) as Arc<dyn CreditStreamChannel>,
                "app1-0",
                0, // initial_credit = 0 -> must NOT send ReadData yet
                0,
                0,
                Arc::clone(&file_info),
            )
            .expect("register stream");

        assert_eq!(stream_id, 1000);
        assert_eq!(notified_id.load(Ordering::SeqCst), stream_id);
        assert_eq!(mgr.get_streams_count(), 1);
        assert_eq!(mgr.get_active_map_partition_count(), 1);
        assert_eq!(
            mgr.get_stream_shuffle_key(stream_id).as_deref(),
            Some("app1-0")
        );

        // Wait for backlog announcement while credits remain 0.
        assert!(wait_until(Duration::from_secs(3), || {
            !channel.backlog_announcements().is_empty()
        }));
        assert!(
            channel.read_data_messages().is_empty(),
            "ReadData must not be emitted with 0 credits"
        );

        // Grant 1 credit -> exactly 1 ReadData frame sent.
        mgr.add_credit(1, stream_id);
        assert!(wait_until(Duration::from_secs(3), || {
            channel.read_data_messages().len() == 1
        }));
        thread::sleep(Duration::from_millis(30));
        assert_eq!(channel.read_data_messages().len(), 1);

        // Grant remaining 2 credits -> all 3 ReadData frames + PbBufferStreamEnd + automatic recycle.
        mgr.handle_read_add_credit(&PbReadAddCredit {
            stream_id,
            credit: 2,
        });
        assert!(wait_until(Duration::from_secs(3), || {
            channel.read_data_messages().len() == 3 && channel.stream_end_ids() == vec![stream_id]
        }));

        // Delayed recycler cleans up stream and closes empty MapPartitionData.
        assert!(wait_until(Duration::from_secs(3), || {
            mgr.get_streams_count() == 0 && mgr.get_active_map_partition_count() == 0
        }));
        assert!(mgr.get_stream_shuffle_key(stream_id).is_none());

        mgr.close();
        mm.close();
    }

    #[test]
    fn test_initial_credit_notifies_handler_before_read_data() {
        let dir = tempdir().unwrap();
        let mm = make_memory_manager();
        let mgr = CreditStreamManager::with_config(
            CreditStreamManagerConfig::new(2, 8, 2, 1)
                .with_recycle_delay(Duration::from_millis(20))
                .with_initial_stream_id(5000),
            Arc::clone(&mm),
        );

        let file_info =
            write_standard_map_partition(dir.path(), "part-init", "/mnt/d0", 1, 2, 48, 64);
        let channel = RecordingChannel::new(2);
        let ch_for_cb = Arc::clone(&channel);

        let stream_id = mgr
            .register_stream(
                move |sid| {
                    ch_for_cb.record_event(format!("StreamHandler({sid})"));
                    Ok(())
                },
                Arc::clone(&channel) as Arc<dyn CreditStreamChannel>,
                "app1-1",
                4, // initial_credit > 0
                0,
                0,
                Arc::clone(&file_info),
            )
            .expect("register stream");

        assert!(wait_until(Duration::from_secs(3), || {
            channel.read_data_messages().len() == 2 && channel.stream_end_ids() == vec![stream_id]
        }));

        let events = channel.events();
        let handler_pos = events
            .iter()
            .position(|e| e == &format!("StreamHandler({stream_id})"))
            .expect("StreamHandler event recorded");
        let first_read_pos = events
            .iter()
            .position(|e| e.starts_with("ReadData("))
            .expect("ReadData event recorded");
        assert!(
            handler_pos < first_read_pos,
            "StreamHandler must precede first ReadData: events={events:?}"
        );

        assert!(wait_until(Duration::from_secs(3), || {
            mgr.get_streams_count() == 0 && mgr.get_active_map_partition_count() == 0
        }));

        mgr.close();
        mm.close();
    }

    #[test]
    fn test_notify_handler_failure_recycles_stream() {
        let dir = tempdir().unwrap();
        let mm = make_memory_manager();
        let mgr = CreditStreamManager::with_config(
            CreditStreamManagerConfig::new(2, 8, 2, 1)
                .with_recycle_delay(Duration::from_millis(15)),
            Arc::clone(&mm),
        );

        let file_info =
            write_standard_map_partition(dir.path(), "part-err", "/mnt/d0", 1, 1, 48, 64);
        let channel = RecordingChannel::new(3);

        let err = mgr
            .register_stream(
                |_sid| Err(CelebornError::celeborn_io("simulated reply failure")),
                Arc::clone(&channel) as Arc<dyn CreditStreamChannel>,
                "app1-2",
                4,
                0,
                0,
                file_info,
            )
            .expect_err("handler failure should propagate");
        assert!(err.to_string().contains("simulated reply failure"));

        assert!(wait_until(Duration::from_secs(3), || {
            mgr.get_streams_count() == 0 && mgr.get_active_map_partition_count() == 0
        }));
        assert!(
            channel.read_data_messages().is_empty(),
            "no ReadData should be sent when handler callback fails"
        );

        mgr.close();
        mm.close();
    }

    #[test]
    fn test_shared_map_partition_across_multiple_streams_and_mountpoints() {
        let dir = tempdir().unwrap();
        let mm = make_memory_manager();
        let mgr = CreditStreamManager::with_config(
            CreditStreamManagerConfig::new(2, 8, 2, 1)
                .with_recycle_delay(Duration::from_millis(20))
                .with_initial_stream_id(2000),
            Arc::clone(&mm),
        );

        let file_a = write_standard_map_partition(dir.path(), "part-a", "/mnt/disk1", 2, 1, 48, 64);
        let file_b = write_standard_map_partition(dir.path(), "part-b", "/mnt/disk2", 1, 1, 48, 64);
        let ch1 = RecordingChannel::new(10);
        let ch2 = RecordingChannel::new(11);
        let ch3 = RecordingChannel::new(12);

        let s1 = mgr
            .register_stream(
                |_| Ok(()),
                Arc::clone(&ch1) as Arc<dyn CreditStreamChannel>,
                "app-shared-0",
                0,
                0,
                0,
                Arc::clone(&file_a),
            )
            .unwrap();
        let s2 = mgr
            .register_stream(
                |_| Ok(()),
                Arc::clone(&ch2) as Arc<dyn CreditStreamChannel>,
                "app-shared-0",
                0,
                1,
                1,
                Arc::clone(&file_a),
            )
            .unwrap();
        let s3 = mgr
            .register_stream(
                |_| Ok(()),
                Arc::clone(&ch3) as Arc<dyn CreditStreamChannel>,
                "app-shared-0",
                0,
                0,
                0,
                Arc::clone(&file_b),
            )
            .unwrap();

        assert_eq!(mgr.get_streams_count(), 3);
        assert_eq!(mgr.get_active_map_partition_count(), 2);
        assert_eq!(mgr.storage_fetcher_pool().len(), 2);

        // s1 and s2 share the exact same ActiveMapPartition instance.
        let st1 = mgr.get_stream_state(s1).unwrap();
        let st2 = mgr.get_stream_state(s2).unwrap();
        assert!(st1.map_partition_data().ptr_eq(st2.map_partition_data()));

        // Close s1 only: file_a must remain active for s2.
        mgr.notify_stream_end_by_client(s1);
        assert!(wait_until(Duration::from_secs(3), || {
            mgr.get_streams_count() == 2
        }));
        assert_eq!(mgr.get_active_map_partition_count(), 2);
        assert!(!st2.map_partition_data().is_released());

        // s2 can still stream data cleanly.
        mgr.add_credit(2, s2);
        assert!(wait_until(Duration::from_secs(3), || {
            ch2.read_data_messages().len() == 1
                && mgr.get_streams_count() == 1
                && mgr.get_active_map_partition_count() == 1
                && st1.map_partition_data().is_released()
        }));
        assert_eq!(mgr.get_active_map_partition_count(), 1);
        assert!(st1.map_partition_data().is_released());

        // Finish s3 -> all streams & partitions cleaned.
        mgr.add_credit(2, s3);
        assert!(wait_until(Duration::from_secs(3), || {
            mgr.get_streams_count() == 0 && mgr.get_active_map_partition_count() == 0
        }));

        mgr.close();
        mm.close();
    }

    #[test]
    fn test_segment_stream_notify_required_segment_and_subpartition_read_data() {
        let dir = tempdir().unwrap();
        let mm = make_memory_manager();
        let mgr = CreditStreamManager::with_config(
            CreditStreamManagerConfig::new(2, 8, 2, 1)
                .with_recycle_delay(Duration::from_millis(20))
                .with_initial_stream_id(3000),
            Arc::clone(&mm),
        );

        let file_info = write_segment_map_partition(dir.path(), "seg-part-0", "/mnt/seg0", 64);
        let channel = RecordingChannel::new(20);

        let stream_id = mgr
            .register_stream(
                |_| Ok(()),
                Arc::clone(&channel) as Arc<dyn CreditStreamChannel>,
                "flink-app-0",
                10, // plenty of credits; gated by required segment ID
                0,
                0,
                Arc::clone(&file_info),
            )
            .expect("register segment stream");

        let state = mgr.get_stream_state(stream_id).unwrap();
        assert!(state.map_partition_data().is_segment());

        // Wait for backlog announcement; no SubPartitionReadData should be sent until segment 0 is requested.
        assert!(wait_until(Duration::from_secs(3), || {
            !channel.backlog_announcements().is_empty()
        }));
        thread::sleep(Duration::from_millis(30));
        assert!(
            channel.sub_partition_read_data_messages().is_empty(),
            "segment stream must wait for PbNotifyRequiredSegment"
        );

        // Request segment 0 -> emits 2 buffers (data + EndOfSegment) for subpartition 0.
        mgr.handle_notify_required_segment(&PbNotifyRequiredSegment {
            stream_id,
            required_segment_id: 0,
            sub_partition_id: 0,
        });
        assert!(wait_until(Duration::from_secs(3), || {
            channel.sub_partition_read_data_messages().len() == 2
        }));
        thread::sleep(Duration::from_millis(30));
        assert_eq!(channel.sub_partition_read_data_messages().len(), 2);

        // Request segment 1 -> emits remaining 2 buffers + PbBufferStreamEnd + auto-recycle.
        mgr.notify_required_segment(1, stream_id, 0);
        assert!(wait_until(Duration::from_secs(3), || {
            channel.sub_partition_read_data_messages().len() == 4
                && channel.stream_end_ids() == vec![stream_id]
        }));
        assert!(wait_until(Duration::from_secs(3), || {
            mgr.get_streams_count() == 0 && mgr.get_active_map_partition_count() == 0
        }));

        // Late/unknown addCredit and notifyRequiredSegment are ignored without panicking.
        mgr.add_credit(5, stream_id);
        mgr.notify_required_segment(2, stream_id, 0);

        mgr.close();
        mm.close();
    }

    #[test]
    fn test_notify_required_segment_on_standard_stream_does_not_panic() {
        let dir = tempdir().unwrap();
        let mm = make_memory_manager();
        let mgr = CreditStreamManager::with_config(
            CreditStreamManagerConfig::new(2, 8, 1, 1)
                .with_recycle_delay(Duration::from_millis(15)),
            Arc::clone(&mm),
        );

        let file_info =
            write_standard_map_partition(dir.path(), "std-part", "/mnt/d0", 1, 1, 48, 64);
        let channel = RecordingChannel::new(25);
        let stream_id = mgr
            .register_stream(
                |_| Ok(()),
                Arc::clone(&channel) as Arc<dyn CreditStreamChannel>,
                "app-std-0",
                0,
                0,
                0,
                file_info,
            )
            .unwrap();

        // Should log warning and return cleanly.
        mgr.notify_required_segment(0, stream_id, 0);
        assert_eq!(mgr.get_streams_count(), 1);

        mgr.close();
        mm.close();
    }

    #[test]
    fn test_connection_terminated_cleans_only_matching_channel_streams() {
        let dir = tempdir().unwrap();
        let mm = make_memory_manager();
        let mgr = CreditStreamManager::with_config(
            CreditStreamManagerConfig::new(2, 8, 2, 1)
                .with_recycle_delay(Duration::from_millis(20))
                .with_initial_stream_id(4000),
            Arc::clone(&mm),
        );

        let file1 = write_standard_map_partition(dir.path(), "conn-1", "/mnt/d0", 2, 1, 48, 64);
        let file2 = write_standard_map_partition(dir.path(), "conn-2", "/mnt/d0", 1, 1, 48, 64);
        let ch1 = RecordingChannel::new(101);
        let ch2 = RecordingChannel::new(202);

        let s1 = mgr
            .register_stream(
                |_| Ok(()),
                Arc::clone(&ch1) as Arc<dyn CreditStreamChannel>,
                "app-c-0",
                0,
                0,
                0,
                Arc::clone(&file1),
            )
            .unwrap();
        let s2 = mgr
            .register_stream(
                |_| Ok(()),
                Arc::clone(&ch1) as Arc<dyn CreditStreamChannel>,
                "app-c-0",
                0,
                1,
                1,
                Arc::clone(&file1),
            )
            .unwrap();
        let s3 = mgr
            .register_stream(
                |_| Ok(()),
                Arc::clone(&ch2) as Arc<dyn CreditStreamChannel>,
                "app-c-0",
                0,
                0,
                0,
                Arc::clone(&file2),
            )
            .unwrap();

        assert_eq!(mgr.get_streams_count(), 3);
        assert_eq!(mgr.get_active_map_partition_count(), 2);

        let mut scheduled = mgr.connection_terminated(ch1.as_ref());
        scheduled.sort_unstable();
        assert_eq!(scheduled, vec![s1, s2]);

        assert!(wait_until(Duration::from_secs(3), || {
            mgr.get_streams_count() == 1 && mgr.get_active_map_partition_count() == 1
        }));
        assert!(mgr.get_stream_state(s1).is_none());
        assert!(mgr.get_stream_state(s2).is_none());
        assert!(mgr.get_stream_state(s3).is_some());

        // ch2 stream still works after ch1 disconnect.
        mgr.add_credit(2, s3);
        assert!(wait_until(Duration::from_secs(3), || {
            ch2.read_data_messages().len() == 1 && mgr.get_streams_count() == 0
        }));

        mgr.close();
        mm.close();
    }

    #[test]
    fn test_cleanup_expired_shuffle_keys_cleans_streams_and_partitions() {
        let dir = tempdir().unwrap();
        let mm = make_memory_manager();
        let mgr = CreditStreamManager::with_config(
            CreditStreamManagerConfig::new(2, 8, 2, 1)
                .with_recycle_delay(Duration::from_millis(20))
                .with_initial_stream_id(6000),
            Arc::clone(&mm),
        );

        let file1 = write_standard_map_partition(dir.path(), "exp-1", "/mnt/d0", 1, 2, 48, 64);
        let file2 = write_standard_map_partition(dir.path(), "exp-2", "/mnt/d0", 1, 2, 48, 64);
        let file3 = write_standard_map_partition(dir.path(), "exp-3", "/mnt/d0", 1, 2, 48, 64);
        let ch = RecordingChannel::new(301);

        let s1 = mgr
            .register_stream(
                |_| Ok(()),
                Arc::clone(&ch) as Arc<dyn CreditStreamChannel>,
                "app1-1",
                0,
                0,
                0,
                file1,
            )
            .unwrap();
        let s2 = mgr
            .register_stream(
                |_| Ok(()),
                Arc::clone(&ch) as Arc<dyn CreditStreamChannel>,
                "app1-2",
                0,
                0,
                0,
                file2,
            )
            .unwrap();
        let s3 = mgr
            .register_stream(
                |_| Ok(()),
                Arc::clone(&ch) as Arc<dyn CreditStreamChannel>,
                "app2-1",
                0,
                0,
                0,
                file3,
            )
            .unwrap();

        assert_eq!(mgr.get_streams_count(), 3);
        assert_eq!(mgr.get_active_map_partition_count(), 3);
        assert_eq!(mgr.stream_ids_for_shuffle("app1-1"), vec![s1]);

        let mut expired = HashSet::new();
        expired.insert("app1-1".to_string());
        expired.insert("app2-1".to_string());
        expired.insert("nonexistent-99".to_string());

        let mut cleaned = mgr.cleanup_expired_shuffle_keys(&expired);
        cleaned.sort_unstable();
        assert_eq!(cleaned, vec![s1, s3]);

        assert!(wait_until(Duration::from_secs(3), || {
            mgr.get_streams_count() == 1 && mgr.get_active_map_partition_count() == 1
        }));
        assert!(mgr.get_stream_state(s1).is_none());
        assert!(mgr.get_stream_state(s3).is_none());
        assert!(mgr.get_stream_state(s2).is_some());
        assert!(mgr.stream_ids_for_shuffle("app1-1").is_empty());

        // Remaining non-expired stream s2 still delivers data cleanly.
        mgr.add_credit(4, s2);
        assert!(wait_until(Duration::from_secs(3), || {
            ch.read_data_messages()
                .iter()
                .filter(|(sid, _)| *sid == s2)
                .count()
                == 2
                && mgr.get_streams_count() == 0
        }));

        mgr.close();
        mm.close();
    }

    #[test]
    fn test_buffer_stream_end_and_recycle_deduplication() {
        let dir = tempdir().unwrap();
        let mm = make_memory_manager();
        let mgr = CreditStreamManager::with_config(
            CreditStreamManagerConfig::new(2, 8, 1, 1)
                .with_recycle_delay(Duration::from_millis(80))
                .with_initial_stream_id(7000),
            Arc::clone(&mm),
        );

        let file = write_standard_map_partition(dir.path(), "end-1", "/mnt/d0", 1, 2, 48, 64);
        let ch = RecordingChannel::new(401);

        let sid = mgr
            .register_stream(
                |_| Ok(()),
                Arc::clone(&ch) as Arc<dyn CreditStreamChannel>,
                "app-end-0",
                0,
                0,
                0,
                file,
            )
            .unwrap();

        // Non-CreditStream PbBufferStreamEnd is ignored.
        assert!(!mgr.handle_buffer_stream_end(&PbBufferStreamEnd {
            stream_type: StreamType::ChunkStream as i32,
            stream_id: sid,
        }));
        assert_eq!(mgr.num_recycle_streams(), 0);

        // Repeated CreditStream PbBufferStreamEnd / recycle_stream calls deduplicate in queue.
        assert!(mgr.handle_buffer_stream_end(&PbBufferStreamEnd {
            stream_type: StreamType::CreditStream as i32,
            stream_id: sid,
        }));
        mgr.recycle_stream(sid);
        mgr.notify_stream_end_by_client(sid);
        assert!(mgr.num_recycle_streams() <= 1);

        assert!(wait_until(Duration::from_secs(3), || {
            mgr.get_streams_count() == 0 && mgr.get_active_map_partition_count() == 0
        }));

        mgr.close();
        mm.close();
    }

    #[test]
    fn test_memory_manager_counter_integration_and_no_arc_cycle() {
        let dir = tempdir().unwrap();
        let conf = CelebornConf::new();
        let mm = MemoryManager::with_options(
            &conf,
            MemoryManagerOptions {
                max_direct_memory: Some(10_000_000),
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .unwrap();

        let targets = Arc::new(Mutex::new(Vec::<i64>::new()));
        let targets_clone = Arc::clone(&targets);
        let listener: Arc<dyn ReadBufferTargetChangeListener> =
            Arc::new(move |t| targets_clone.lock().push(t));
        mm.add_read_buffer_target_change_listener(listener);

        let mgr = CreditStreamManager::with_config(
            CreditStreamManagerConfig::new(2, 8, 1, 1)
                .with_recycle_delay(Duration::from_millis(15)),
            Arc::clone(&mm),
        );

        // 0 active partitions -> no notification.
        mm.update_read_buffer_target();
        assert!(targets.lock().is_empty());

        let file1 = write_standard_map_partition(dir.path(), "mm-1", "/mnt/d0", 1, 1, 48, 64);
        let file2 = write_standard_map_partition(dir.path(), "mm-2", "/mnt/d0", 1, 1, 48, 64);
        let ch = RecordingChannel::new(501);

        let s1 = mgr
            .register_stream(
                |_| Ok(()),
                Arc::clone(&ch) as Arc<dyn CreditStreamChannel>,
                "app-mm-0",
                0,
                0,
                0,
                file1,
            )
            .unwrap();
        mm.update_read_buffer_target();
        assert_eq!(targets.lock().len(), 1);
        let target_for_one = targets.lock()[0];

        let s2 = mgr
            .register_stream(
                |_| Ok(()),
                Arc::clone(&ch) as Arc<dyn CreditStreamChannel>,
                "app-mm-0",
                0,
                0,
                0,
                file2,
            )
            .unwrap();
        mm.update_read_buffer_target();
        assert_eq!(targets.lock().len(), 2);
        let target_for_two = targets.lock()[1];
        assert!(target_for_two < target_for_one);

        let _ = (s1, s2);
        // Dropping `mgr` must NOT leave an Arc cycle keeping `mgr` alive through `mm`.
        let weak_mgr = Arc::downgrade(&mgr);
        drop(mgr);
        assert!(
            weak_mgr.upgrade().is_none(),
            "CreditStreamManager must not form a reference cycle with MemoryManager"
        );

        mm.close();
    }

    #[test]
    fn test_rejects_reduce_file_meta_and_closed_manager() {
        let dir = tempdir().unwrap();
        let mm = make_memory_manager();
        let mgr = CreditStreamManager::with_config(
            CreditStreamManagerConfig::from_conf(&CelebornConf::new()).unwrap(),
            Arc::clone(&mm),
        );

        let reduce_path = dir.path().join("reduce-0");
        fs::write(&reduce_path, b"dummy").unwrap();
        let reduce_info = Arc::new(DiskFileInfo::new(
            UserIdentifier::default(),
            true,
            FileMeta::Reduce(ReduceFileMeta::new(1024)),
            reduce_path.to_string_lossy().to_string(),
            StorageType::Hdd,
        ));
        let ch = RecordingChannel::new(601);

        let err = mgr
            .register_stream(
                |_| Ok(()),
                Arc::clone(&ch) as Arc<dyn CreditStreamChannel>,
                "app-bad-0",
                1,
                0,
                0,
                reduce_info,
            )
            .expect_err("ReduceFileMeta must be rejected");
        assert!(err.to_string().contains("MapFileMeta"));
        assert_eq!(mgr.get_streams_count(), 0);
        assert_eq!(mgr.get_active_map_partition_count(), 0);

        mgr.close();
        assert!(mgr.is_closed());

        let map_info =
            write_standard_map_partition(dir.path(), "closed-0", "/mnt/d0", 1, 1, 48, 64);
        let err = mgr
            .register_stream(
                |_| Ok(()),
                ch as Arc<dyn CreditStreamChannel>,
                "app-closed-0",
                1,
                0,
                0,
                map_info,
            )
            .expect_err("closed manager must reject registration");
        assert!(err.to_string().contains("shut down"));

        mm.close();
    }

    #[test]
    fn test_clean_resource_retries_until_in_flight_buffer_drains() {
        let dir = tempdir().unwrap();
        let mm = make_memory_manager();
        let mgr = CreditStreamManager::with_config(
            CreditStreamManagerConfig::new(2, 8, 2, 1)
                .with_recycle_delay(Duration::from_millis(20))
                .with_initial_stream_id(8000),
            Arc::clone(&mm),
        );

        let file = write_standard_map_partition(dir.path(), "retry-0", "/mnt/d0", 1, 2, 48, 64);
        let ch = BlockingReadDataChannel::new(801);

        let stream_id = mgr
            .register_stream(
                |_| Ok(()),
                Arc::clone(&ch) as Arc<dyn CreditStreamChannel>,
                "app-retry-0",
                2,
                0,
                0,
                file,
            )
            .unwrap();

        // Wait until first ReadData is mid-flight inside write_and_flush (num_in_use_buffers > 0).
        assert!(ch.wait_entered(Duration::from_secs(3)));

        // Calling clean_resource while a buffer is in-flight must return false and schedule retry.
        assert!(!mgr.clean_resource(stream_id));
        assert_eq!(mgr.get_streams_count(), 1);
        assert_eq!(mgr.get_active_map_partition_count(), 1);
        assert!(mgr.num_recycle_streams() >= 1);

        // Unblock the in-flight send; delayed retry must now complete cleanup automatically.
        ch.unblock();
        assert!(wait_until(Duration::from_secs(3), || {
            mgr.get_streams_count() == 0 && mgr.get_active_map_partition_count() == 0
        }));

        mgr.close();
        mm.close();
    }

    #[tokio::test]
    async fn test_register_stream_async_local_and_missing_remote_clients() {
        let dir = tempdir().unwrap();
        let mm = make_memory_manager();
        let mgr = CreditStreamManager::with_config(
            CreditStreamManagerConfig::new(2, 8, 2, 1)
                .with_recycle_delay(Duration::from_millis(20))
                .with_initial_stream_id(9000),
            Arc::clone(&mm),
        );

        let local_file =
            write_standard_map_partition(dir.path(), "async-0", "/mnt/async0", 1, 2, 48, 64);
        let ch = RecordingChannel::new(701);
        let stream_id = mgr
            .register_stream_async(
                |_| Ok(()),
                Arc::clone(&ch) as Arc<dyn CreditStreamChannel>,
                "async-app-0",
                4,
                0,
                0,
                local_file,
            )
            .await
            .expect("register async local stream");

        assert_eq!(stream_id, 9000);
        assert!(wait_until(Duration::from_secs(3), || {
            ch.read_data_messages().len() == 2 && ch.stream_end_ids() == vec![stream_id]
        }));
        assert!(wait_until(Duration::from_secs(3), || {
            mgr.get_streams_count() == 0 && mgr.get_active_map_partition_count() == 0
        }));

        // Opening an S3 partition without RemotePartitionClients returns invalid_config cleanly.
        let meta = MapFileMeta::new(64, 1);
        meta.set_mount_point("s3a://bucket".to_string());
        meta.set_is_writer_closed(true);
        let s3_info = Arc::new(DiskFileInfo::with_bytes_flushed(
            UserIdentifier::default(),
            true,
            FileMeta::Map(meta),
            "s3a://bucket/shuffle/part-0".to_string(),
            Some(StorageType::S3),
            128,
        ));
        let err = mgr
            .register_stream_async(
                |_| Ok(()),
                ch as Arc<dyn CreditStreamChannel>,
                "s3-app-0",
                4,
                0,
                0,
                s3_info,
            )
            .await
            .expect_err("missing remote clients must fail cleanly");
        assert!(err.to_string().contains("RemotePartitionClients"));
        assert_eq!(mgr.get_streams_count(), 0);
        assert_eq!(mgr.get_active_map_partition_count(), 0);

        mgr.close();
        mm.close();
    }

    #[test]
    fn test_delayed_stream_id_min_heap_ordering() {
        let now = Instant::now();
        let d_late = DelayedStreamId {
            deadline: now + Duration::from_millis(200),
            stream_id: 2,
            sequence: 1,
        };
        let d_early = DelayedStreamId {
            deadline: now + Duration::from_millis(50),
            stream_id: 1,
            sequence: 2,
        };
        let d_same_first = DelayedStreamId {
            deadline: now + Duration::from_millis(50),
            stream_id: 3,
            sequence: 0,
        };

        let mut heap = BinaryHeap::new();
        heap.push(d_late);
        heap.push(d_early);
        heap.push(d_same_first);

        assert_eq!(heap.pop().unwrap().stream_id(), 3);
        assert_eq!(heap.pop().unwrap().stream_id(), 1);
        assert_eq!(heap.pop().unwrap().stream_id(), 2);
    }

    #[tokio::test]
    async fn test_dynamic_tier_storage_manager_and_lazy_s3_client_resolution() {
        use std::collections::BTreeMap;
        use std::io;
        use std::path::Path;

        use bytes::Bytes;
        use celeborn_common::utils::{MapRecordHeader, S3ClientConfig};
        use celeborn_proto::domain::{
            PartitionLocation, PartitionType, StorageType, UserIdentifier,
        };
        use celeborn_proto::file_meta::{FileMeta, MapFileMeta, MemoryFileInfo};
        use celeborn_storage::remote::{
            RemoteStorageResult, S3Client, S3HttpRequest, S3HttpResponse, S3HttpTransport,
            S3MultipartUploadHandlerSharedState,
        };
        use celeborn_storage::tier_writer::{CreatedDiskFile, PartitionDataWriter};
        use futures::future::BoxFuture;

        struct InMemS3Transport {
            objects: BTreeMap<String, Vec<u8>>,
        }

        impl S3HttpTransport for InMemS3Transport {
            fn send(
                &self,
                request: S3HttpRequest,
            ) -> BoxFuture<'_, RemoteStorageResult<S3HttpResponse>> {
                let objects = self.objects.clone();
                Box::pin(async move {
                    let trimmed = request.target.trim_start_matches('/');
                    let key = match trimmed.split_once('/') {
                        Some((_bucket, k)) => k.split('?').next().unwrap_or(k),
                        None => "",
                    };
                    let Some(obj) = objects.get(key) else {
                        return Ok(S3HttpResponse {
                            status: 404,
                            headers: vec![],
                            body: Bytes::from_static(b"<Error><Code>NoSuchKey</Code></Error>"),
                        });
                    };
                    match request.method.as_str() {
                        "HEAD" => Ok(S3HttpResponse {
                            status: 200,
                            headers: vec![
                                ("content-length".to_string(), obj.len().to_string()),
                                ("etag".to_string(), "\"etag\"".to_string()),
                            ],
                            body: Bytes::new(),
                        }),
                        "GET" => {
                            if let Some(range) = request.headers.get("range") {
                                let spec = range.strip_prefix("bytes=").unwrap_or("");
                                let (s, e) = spec.split_once('-').unwrap_or(("0", "0"));
                                let start: usize = s.parse().unwrap_or(0);
                                let end: usize = e.parse().unwrap_or(obj.len().saturating_sub(1));
                                let actual_end = end.min(obj.len().saturating_sub(1));
                                let slice = obj[start..=actual_end].to_vec();
                                Ok(S3HttpResponse {
                                    status: 206,
                                    headers: vec![(
                                        "content-length".to_string(),
                                        slice.len().to_string(),
                                    )],
                                    body: Bytes::from(slice),
                                })
                            } else {
                                Ok(S3HttpResponse {
                                    status: 200,
                                    headers: vec![(
                                        "content-length".to_string(),
                                        obj.len().to_string(),
                                    )],
                                    body: Bytes::from(obj.clone()),
                                })
                            }
                        }
                        _ => Ok(S3HttpResponse {
                            status: 405,
                            headers: vec![],
                            body: Bytes::new(),
                        }),
                    }
                })
            }
        }

        struct LazyS3TierStorageManager {
            s3_client: RwLock<Option<Arc<S3MultipartUploadHandlerSharedState>>>,
        }

        impl TierStorageManager for LazyS3TierStorageManager {
            fn local_or_dfs_storage_available(&self) -> bool {
                true
            }
            fn create_memory_file_info(
                &self,
                _: &str,
                _: i32,
                _: &str,
                _: &UserIdentifier,
                _: PartitionType,
                _: bool,
            ) -> io::Result<Arc<MemoryFileInfo>> {
                Err(io::Error::other("unused"))
            }
            fn create_disk_file(
                &self,
                _: &PartitionLocation,
                _: &str,
                _: i32,
                _: &str,
                _: &UserIdentifier,
                _: PartitionType,
                _: bool,
                _: Option<StorageType>,
            ) -> io::Result<CreatedDiskFile> {
                Err(io::Error::other("unused"))
            }
            fn register_memory_partition_writer(
                &self,
                _: Arc<PartitionDataWriter>,
                _: Arc<MemoryFileInfo>,
            ) {
            }
            fn unregister_memory_partition_writer_and_file_info(
                &self,
                _: &Arc<MemoryFileInfo>,
                _: &str,
                _: &str,
            ) {
            }
            fn register_disk_file_partition_writer(
                &self,
                _: Arc<PartitionDataWriter>,
                _: Option<&Path>,
                _: Arc<DiskFileInfo>,
            ) {
            }
            fn notify_file_info_committed(&self, _: &str, _: &str, _: Arc<DiskFileInfo>) {}
            fn s3_multipart_upload_shared_state(
                &self,
            ) -> Option<Arc<S3MultipartUploadHandlerSharedState>> {
                self.s3_client.read().clone()
            }
        }

        let payload = b"lazy-s3-map-payload";
        let header = MapRecordHeader {
            sub_partition_id: 0,
            attempt_id: 0,
            batch_id: 1,
            data_length: payload.len() as i32,
        };
        let mut data_bytes = Vec::new();
        data_bytes.extend_from_slice(&header.encode());
        data_bytes.extend_from_slice(payload);
        let mut index_bytes = Vec::new();
        index_bytes.extend_from_slice(&0i64.to_be_bytes());
        index_bytes.extend_from_slice(&(data_bytes.len() as i64).to_be_bytes());

        let mut objects = BTreeMap::new();
        objects.insert("shuffle/part-0".to_string(), data_bytes.clone());
        objects.insert("shuffle/part-0.index".to_string(), index_bytes);

        let cfg = S3ClientConfig {
            dir: "s3a://celeborn-bucket/shuffle".to_string(),
            bucket: "celeborn-bucket".to_string(),
            prefix: "shuffle".to_string(),
            endpoint: Some("http://127.0.0.1:3900".to_string()),
            region: "garage".to_string(),
            access_key: Some("GKtest".to_string()),
            secret_key: Some("secret".to_string()),
            session_token: None,
            path_style_access: true,
            max_retries: 1,
            base_delay_ms: 1,
            max_backoff_ms: 5,
            properties: BTreeMap::new(),
        };
        let s3_client = Arc::new(
            S3Client::from_config(cfg)
                .unwrap()
                .with_http_transport(Arc::new(InMemS3Transport { objects })),
        );

        let mm = make_memory_manager();
        // Start with an explicit RemotePartitionClients that lacks S3 (simulating
        // FetchHandler::with_remote_clients before lazy S3 initialization).
        let mgr = CreditStreamManager::with_config(
            CreditStreamManagerConfig::new(2, 8, 2, 1)
                .with_recycle_delay(Duration::from_millis(20))
                .with_initial_stream_id(9500)
                .with_remote_clients(Arc::new(RemotePartitionClients::new())),
            Arc::clone(&mm),
        );

        let lazy_sm = Arc::new(LazyS3TierStorageManager {
            s3_client: RwLock::new(None),
        });
        mgr.set_tier_storage_manager(Some(Arc::clone(&lazy_sm) as Arc<dyn TierStorageManager>));
        assert!(mgr.resolve_remote_clients().unwrap().s3.is_none());

        // Populate the S3 client lazily AFTER CreditStreamManager was already wired.
        *lazy_sm.s3_client.write() = Some(Arc::clone(&s3_client));
        assert!(mgr.resolve_remote_clients().unwrap().s3.is_some());

        let meta = MapFileMeta::new(1024, 1);
        meta.set_mount_point("s3a://celeborn-bucket".to_string());
        meta.set_is_writer_closed(true);
        let s3_info = Arc::new(DiskFileInfo::with_bytes_flushed(
            UserIdentifier::default(),
            true,
            FileMeta::Map(meta),
            "s3a://celeborn-bucket/shuffle/part-0".to_string(),
            Some(StorageType::S3),
            data_bytes.len() as i64,
        ));

        let ch = RecordingChannel::new(951);
        let stream_id = mgr
            .register_stream_async(
                |_| Ok(()),
                Arc::clone(&ch) as Arc<dyn CreditStreamChannel>,
                "s3-lazy-app-0",
                2,
                0,
                0,
                Arc::clone(&s3_info),
            )
            .await
            .expect("dynamic TierStorageManager S3 lookup must succeed");

        assert!(wait_until(Duration::from_secs(3), || {
            ch.read_data_messages().len() == 1 && ch.stream_end_ids() == vec![stream_id]
        }));
        assert_eq!(ch.read_data_messages()[0].1, data_bytes);
        assert!(wait_until(Duration::from_secs(3), || {
            mgr.get_streams_count() == 0 && mgr.get_active_map_partition_count() == 0
        }));

        // Also verify `set_remote_clients` works when no TierStorageManager is set.
        mgr.set_tier_storage_manager(None);
        mgr.set_remote_clients(Some(Arc::new(
            RemotePartitionClients::new().with_s3(Arc::clone(&s3_client)),
        )));
        let ch2 = RecordingChannel::new(952);
        let stream_id2 = mgr
            .register_stream(
                |_| Ok(()),
                Arc::clone(&ch2) as Arc<dyn CreditStreamChannel>,
                "s3-static-app-0",
                2,
                0,
                0,
                s3_info,
            )
            .expect("set_remote_clients S3 lookup must succeed");
        assert!(wait_until(Duration::from_secs(3), || {
            ch2.read_data_messages().len() == 1 && ch2.stream_end_ids() == vec![stream_id2]
        }));

        mgr.close();
        mm.close();
    }
}
