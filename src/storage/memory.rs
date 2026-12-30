//! Worker memory management, pressure state machine, bounded read-buffer dispatcher, and
//! recyclable buffer pools.
//!
//! Mirrors Apache Celeborn 0.7.0 `org.apache.celeborn.service.deploy.worker.memory`:
//! - [`MemoryManager`] & [`ServingState`]: tracks direct/pinned/sort/disk-buffer/memory-file/read-buffer
//!   memory usage, manages hysteresis-based `NONE_PAUSED` / `PUSH_PAUSED` / `PUSH_AND_REPLICATE_PAUSED`
//!   pressure transitions, pinned-memory resume, periodic target updates, and eviction triggers.
//! - [`MemoryPressureListener`] & [`MemoryFileEvictor`]: traits for channel read-pause backpressure,
//!   buffer flushing/trimming, and memory-tier file eviction.
//! - [`ReadBufferDispatcher`], [`ReadBufferRequest`], [`ReadBufferListener`]: bounded asynchronous
//!   read-buffer allocator with wait/timeout fast-fail and clean partial-allocation rollback.
//! - [`BufferQueue`]: per-partition local/global read-buffer pool with target trimming and release.
//! - [`BufferRecycler`], [`RecyclableBuffer`], [`RecyclableSegmentIdBuffer`]: RAII-safe recyclable
//!   read buffers and segment-boundary sentinels for credit-based map-partition streaming.

use std::collections::VecDeque;
use std::fmt;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::thread::{self, JoinHandle, ThreadId};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::common::conf::CelebornConf;
use crate::common::utils::{JavaUtils, Utils};
use crate::common::CelebornError;
use crate::metrics::sources::{PooledAllocatorMetrics, WorkerSource};
use crate::metrics::AbstractSource;
use crate::proto::domain::TransportModuleConstants;
use bytes::BytesMut;
use parking_lot::{Condvar, Mutex, RwLock};
use thiserror::Error;
use tracing::{debug, error, info, warn};

/// Default maximum direct memory budget (64 MiB) when neither explicit options,
/// `celeborn.worker.directMemory.maxSize`, `CELEBORN_WORKER_OFFHEAP_MEMORY`, nor
/// `-XX:MaxDirectMemorySize` in JVM option environment variables is configured.
pub const DEFAULT_MAX_DIRECT_MEMORY: i64 = 64 * 1024 * 1024;

/// Optional configuration key for overriding maximum direct memory in pure-Rust deployments.
pub const WORKER_DIRECT_MEMORY_MAX_SIZE_KEY: &str = "celeborn.worker.directMemory.maxSize";

/// Alternative configuration keys recognized for worker maximum direct memory.
const WORKER_DIRECT_MEMORY_CONF_KEYS: &[&str] = &[
    WORKER_DIRECT_MEMORY_MAX_SIZE_KEY,
    "celeborn.worker.maxDirectMemory",
    "celeborn.worker.directMemory.size",
    "celeborn.worker.offheap.memory",
];

/// Environment variable matching Celeborn's worker startup script (`CELEBORN_WORKER_OFFHEAP_MEMORY`).
pub const WORKER_OFFHEAP_MEMORY_ENV: &str = "CELEBORN_WORKER_OFFHEAP_MEMORY";

/// Direct byte-size environment variables recognized for worker maximum direct memory.
const WORKER_DIRECT_MEMORY_SIZE_ENVS: &[&str] = &[
    WORKER_OFFHEAP_MEMORY_ENV,
    "CELEBORN_WORKER_MAX_DIRECT_MEMORY",
    "CELEBORN_MAX_DIRECT_MEMORY",
    "CELEBORN_WORKER_DIRECT_MEMORY",
];

/// JVM option environment variables checked for `-XX:MaxDirectMemorySize=<size>`.
const WORKER_DIRECT_MEMORY_JAVA_OPTS_ENVS: &[&str] = &[
    "CELEBORN_WORKER_JAVA_OPTS",
    "CELEBORN_JAVA_OPTS",
    "JAVA_TOOL_OPTIONS",
    "JDK_JAVA_OPTIONS",
    "_JAVA_OPTIONS",
    "JAVA_OPTS",
];

/// Default maximum number of pending [`ReadBufferRequest`]s buffered in [`ReadBufferDispatcher`].
pub const DEFAULT_MAX_READ_BUFFER_REQUESTS: usize = 65_536;

/// Hard upper bound on a single read buffer allocation (256 MiB) to guard against malformed requests.
pub const MAX_SINGLE_READ_BUFFER_SIZE: usize = 256 * 1024 * 1024;

/// Result alias for memory-management operations.
pub type MemoryResult<T> = std::result::Result<T, MemoryError>;

/// Identifier returned when registering a listener with [`MemoryManager`].
pub type ListenerId = u64;

/// Clock callback returning current time in milliseconds since UNIX epoch (or monotonic test millis).
pub type ClockFn = Arc<dyn Fn() -> i64 + Send + Sync>;

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

/// Errors produced by [`MemoryManager`], [`ReadBufferDispatcher`], and [`ReadBufferRequest`].
#[derive(Debug, Error)]
pub enum MemoryError {
    /// Invalid memory ratio, threshold, or request argument.
    #[error("invalid memory configuration or argument: {0}")]
    InvalidConfig(String),

    /// Error reading a typed entry from [`CelebornConf`].
    #[error("memory configuration lookup failed: {0}")]
    Conf(#[from] CelebornError),

    /// Read buffer allocation timed out before the requested buffer count became available.
    #[error("{0}")]
    Timeout(String),

    /// Dispatcher or memory manager has been closed.
    #[error("memory manager or read buffer dispatcher is closed")]
    Closed,

    /// Read buffer allocation was requested while `read_buffer_threshold == 0`.
    #[error("read buffer dispatcher is disabled (readBufferThreshold == 0)")]
    DispatcherUnavailable,

    /// Bounded request queue in [`ReadBufferDispatcher`] is full.
    #[error("read buffer dispatcher queue is full (capacity {capacity})")]
    QueueFull { capacity: usize },

    /// Requested buffer allocation exceeds bounded allocation safeguards.
    #[error("requested buffer allocation ({requested} bytes) exceeds maximum ({max} bytes)")]
    AllocationLimitExceeded { requested: usize, max: usize },
}

// ---------------------------------------------------------------------------
// ServingState
// ---------------------------------------------------------------------------

/// Worker memory-pressure serving state matching `MemoryManager.ServingState`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
#[allow(clippy::enum_variant_names)]
pub enum ServingState {
    /// Neither push nor replication channels are paused.
    NonePaused = 0,
    /// Client push channels are paused due to direct memory pressure.
    PushPaused = 1,
    /// Both client push and peer replication channels are paused.
    PushAndReplicatePaused = 2,
}

impl ServingState {
    #[inline]
    fn from_u8(v: u8) -> Self {
        match v {
            1 => Self::PushPaused,
            2 => Self::PushAndReplicatePaused,
            _ => Self::NonePaused,
        }
    }

    /// Returns `true` when push or push+replicate is currently paused.
    #[inline]
    pub fn is_paused(self) -> bool {
        self != Self::NonePaused
    }
}

impl fmt::Display for ServingState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NonePaused => f.write_str("NONE_PAUSED"),
            Self::PushPaused => f.write_str("PUSH_PAUSED"),
            Self::PushAndReplicatePaused => f.write_str("PUSH_AND_REPLICATE_PAUSED"),
        }
    }
}

// ---------------------------------------------------------------------------
// Listener & Integration Traits
// ---------------------------------------------------------------------------

/// Listener notified by [`MemoryManager`] when direct memory pressure requires pausing,
/// resuming, trimming/flushing, or evicting in-memory shuffle files.
///
/// Mirrors `MemoryManager.MemoryPressureListener` plus an optional [`on_evict`](Self::on_evict)
/// hook for memory-tier eviction triggers.
pub trait MemoryPressureListener: Send + Sync {
    /// Pause receiving traffic on `module_name` (e.g. `"push"` or `"replicate"`).
    fn on_pause(&self, module_name: &str);

    /// Resume receiving traffic on `module_name` (e.g. `"push"` or `"replicate"`).
    fn on_resume(&self, module_name: &str);

    /// Flush buffered writers or trim allocator/channel caches to relieve memory pressure.
    fn on_trim(&self);

    /// Optional hook triggered when memory-file storage eviction criteria are satisfied.
    fn on_evict(&self) {}
}

/// Callback invoked by [`MemoryManager`] to evict largest in-memory partition writers first
/// while memory pressure remains above the eviction threshold.
pub trait MemoryFileEvictor: Send + Sync {
    /// Returns whether local disk or remote DFS storage is available to absorb evicted files.
    fn local_or_dfs_storage_available(&self) -> bool;

    /// Evicts memory files (largest first), stopping early once `should_evict()` returns `false`.
    fn evict_memory_files(&self, should_evict: &dyn Fn() -> bool);
}

/// Listener notified when the per-partition read-buffer memory target changes significantly.
///
/// Mirrors `MemoryManager.ReadBufferTargetChangeListener`.
pub trait ReadBufferTargetChangeListener: Send + Sync {
    /// Called with the updated target memory budget (in bytes) per active map partition.
    fn on_change(&self, new_memory_target: i64);
}

impl<F> ReadBufferTargetChangeListener for F
where
    F: Fn(i64) + Send + Sync,
{
    fn on_change(&self, new_memory_target: i64) {
        self(new_memory_target);
    }
}

/// Decoupled read-only view of `CreditStreamManager.getActiveMapPartitionCount()`.
pub trait ActiveMapPartitionCounter: Send + Sync {
    /// Returns the number of currently active map partitions consuming read buffers.
    fn active_map_partition_count(&self) -> usize;
}

impl<F> ActiveMapPartitionCounter for F
where
    F: Fn() -> usize + Send + Sync,
{
    fn active_map_partition_count(&self) -> usize {
        self()
    }
}

/// Pluggable external direct/pinned memory monitor (e.g., transport buffer pool metrics).
pub trait DirectMemoryMonitor: Send + Sync {
    /// Current direct memory used (in bytes) by external/transport allocators.
    fn used_direct_memory(&self) -> i64;

    /// Current pinned (actively in-use, non-cached) direct memory (in bytes).
    fn pinned_direct_memory(&self) -> i64;
}

/// Atomic-backed [`DirectMemoryMonitor`] suitable for transport allocators or deterministic tests.
#[derive(Debug, Default)]
pub struct AtomicDirectMemoryMonitor {
    used: AtomicI64,
    pinned: AtomicI64,
}

impl AtomicDirectMemoryMonitor {
    /// Creates a zero-initialized monitor.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets both `used` and `pinned` direct memory counters.
    pub fn set(&self, used: i64, pinned: i64) {
        self.used.store(used.max(0), Ordering::Relaxed);
        self.pinned.store(pinned.max(0), Ordering::Relaxed);
    }

    /// Sets the `used` direct memory counter.
    pub fn set_used(&self, used: i64) {
        self.used.store(used.max(0), Ordering::Relaxed);
    }

    /// Sets the `pinned` direct memory counter.
    pub fn set_pinned(&self, pinned: i64) {
        self.pinned.store(pinned.max(0), Ordering::Relaxed);
    }
}

impl DirectMemoryMonitor for AtomicDirectMemoryMonitor {
    fn used_direct_memory(&self) -> i64 {
        self.used.load(Ordering::Relaxed).max(0)
    }

    fn pinned_direct_memory(&self) -> i64 {
        self.pinned.load(Ordering::Relaxed).max(0)
    }
}

/// Adapter exposing a collection of [`PooledAllocatorMetrics`] as a [`DirectMemoryMonitor`].
pub struct PooledAllocatorsMonitor {
    allocators: RwLock<Vec<Arc<dyn PooledAllocatorMetrics>>>,
}

impl PooledAllocatorsMonitor {
    /// Creates an empty monitor.
    pub fn new() -> Self {
        Self {
            allocators: RwLock::new(Vec::new()),
        }
    }

    /// Registers a pooled allocator's metrics handle.
    pub fn add_allocator(&self, allocator: Arc<dyn PooledAllocatorMetrics>) {
        self.allocators.write().push(allocator);
    }
}

impl Default for PooledAllocatorsMonitor {
    fn default() -> Self {
        Self::new()
    }
}

impl DirectMemoryMonitor for PooledAllocatorsMonitor {
    fn used_direct_memory(&self) -> i64 {
        self.allocators
            .read()
            .iter()
            .map(|a| a.used_direct_memory().max(0))
            .sum()
    }

    fn pinned_direct_memory(&self) -> i64 {
        self.allocators
            .read()
            .iter()
            .map(|a| a.pinned_direct_memory().max(0))
            .sum()
    }
}

// ---------------------------------------------------------------------------
// BufferRecycler, RecyclableBuffer, RecyclableSegmentIdBuffer
// ---------------------------------------------------------------------------

/// Callback wrapper responsible for returning a consumed read buffer back to a [`BufferQueue`]
/// or global [`MemoryManager`] pool.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.memory.BufferRecycler`.
#[derive(Clone)]
pub struct BufferRecycler {
    recycle_fn: Arc<dyn Fn(BytesMut) + Send + Sync>,
}

impl BufferRecycler {
    /// Creates a new recycler invoking `recycle_fn` when a buffer is recycled.
    pub fn new<F>(recycle_fn: F) -> Self
    where
        F: Fn(BytesMut) + Send + Sync + 'static,
    {
        Self {
            recycle_fn: Arc::new(recycle_fn),
        }
    }

    /// Creates a no-op recycler (used by non-data sentinel buffers).
    pub fn noop() -> Self {
        Self::new(|_| {})
    }

    /// Recycles `buffer` by passing ownership to the configured callback.
    pub fn recycle(&self, buffer: BytesMut) {
        (self.recycle_fn)(buffer);
    }
}

impl fmt::Debug for BufferRecycler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BufferRecycler").finish_non_exhaustive()
    }
}

/// Segment-boundary marker queued alongside data [`RecyclableBuffer`]s in segment-granular
/// map-partition readers. Contains no payload bytes, only `(sub_partition_id, segment_id)`.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.memory.RecyclableSegmentIdBuffer`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecyclableSegmentIdBuffer {
    pub sub_partition_id: i32,
    pub segment_id: i32,
}

impl RecyclableSegmentIdBuffer {
    /// Creates a new segment-id sentinel buffer.
    pub fn new(sub_partition_id: i32, segment_id: i32) -> Self {
        Self {
            sub_partition_id,
            segment_id,
        }
    }

    /// Returns the target sub-partition index.
    #[inline]
    pub fn sub_partition_id(&self) -> i32 {
        self.sub_partition_id
    }

    /// Returns the segment identifier represented by this sentinel.
    #[inline]
    pub fn segment_id(&self) -> i32 {
        self.segment_id
    }

    /// Always returns `false`; segment-id markers carry no payload buffer.
    #[inline]
    pub fn is_data_buffer(&self) -> bool {
        false
    }

    /// No-op recycle matching `RecyclableSegmentIdBuffer`.
    #[inline]
    pub fn recycle(self) {}

    /// Converts this marker into a [`RecyclableBuffer`] so it can be stored in a unified send queue.
    #[inline]
    pub fn into_recyclable_buffer(self) -> RecyclableBuffer {
        RecyclableBuffer::from(self)
    }
}

enum RecyclableBufferInner {
    Data {
        buffer: Option<BytesMut>,
        recycler: BufferRecycler,
    },
    SegmentId {
        segment_id: i32,
    },
}

/// Recyclable buffer wrapper holding either a payload [`BytesMut`] + [`BufferRecycler`] or a
/// [`RecyclableSegmentIdBuffer`] segment marker.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.memory.RecyclableBuffer` and its subclass
/// `RecyclableSegmentIdBuffer`. Dropping a data [`RecyclableBuffer`] without calling
/// [`recycle`](Self::recycle) or [`take_buffer`](Self::take_buffer) automatically recycles the
/// underlying [`BytesMut`] via its [`BufferRecycler`] so read-buffer quota can never leak.
pub struct RecyclableBuffer {
    pub sub_partition_id: i32,
    inner: RecyclableBufferInner,
}

impl RecyclableBuffer {
    /// Wraps a payload buffer with its `sub_partition_id` and [`BufferRecycler`].
    pub fn new(buffer: BytesMut, sub_partition_id: i32, buffer_recycler: BufferRecycler) -> Self {
        Self {
            sub_partition_id,
            inner: RecyclableBufferInner::Data {
                buffer: Some(buffer),
                recycler: buffer_recycler,
            },
        }
    }

    /// Creates a segment-id marker entry (equivalent to `RecyclableSegmentIdBuffer`).
    pub fn segment_id(sub_partition_id: i32, segment_id: i32) -> Self {
        Self {
            sub_partition_id,
            inner: RecyclableBufferInner::SegmentId { segment_id },
        }
    }

    /// Returns the sub-partition index (or `-1` for non-segmented map partition reads).
    #[inline]
    pub fn sub_partition_id(&self) -> i32 {
        self.sub_partition_id
    }

    /// Returns `true` if this is a payload data buffer (`false` for segment-id markers).
    #[inline]
    pub fn is_data_buffer(&self) -> bool {
        matches!(self.inner, RecyclableBufferInner::Data { .. })
    }

    /// Returns `true` if this entry is a [`RecyclableSegmentIdBuffer`] sentinel.
    #[inline]
    pub fn is_segment_id_buffer(&self) -> bool {
        matches!(self.inner, RecyclableBufferInner::SegmentId { .. })
    }

    /// Returns `Some(segment_id)` if this entry is a segment-id marker, or `None` for data buffers.
    #[inline]
    pub fn get_segment_id(&self) -> Option<i32> {
        match self.inner {
            RecyclableBufferInner::SegmentId { segment_id } => Some(segment_id),
            RecyclableBufferInner::Data { .. } => None,
        }
    }

    /// Extracts a [`RecyclableSegmentIdBuffer`] view if this entry is a segment-id marker.
    #[inline]
    pub fn as_segment_id_buffer(&self) -> Option<RecyclableSegmentIdBuffer> {
        self.get_segment_id()
            .map(|segment_id| RecyclableSegmentIdBuffer::new(self.sub_partition_id, segment_id))
    }

    /// Returns a shared reference to the underlying [`BytesMut`], if present.
    #[inline]
    pub fn buffer(&self) -> Option<&BytesMut> {
        match &self.inner {
            RecyclableBufferInner::Data { buffer, .. } => buffer.as_ref(),
            RecyclableBufferInner::SegmentId { .. } => None,
        }
    }

    /// Returns a mutable reference to the underlying [`BytesMut`], if present.
    #[inline]
    pub fn buffer_mut(&mut self) -> Option<&mut BytesMut> {
        match &mut self.inner {
            RecyclableBufferInner::Data { buffer, .. } => buffer.as_mut(),
            RecyclableBufferInner::SegmentId { .. } => None,
        }
    }

    /// Returns the readable payload slice for data buffers.
    #[inline]
    pub fn as_bytes(&self) -> Option<&[u8]> {
        self.buffer().map(|b| b.as_ref())
    }

    /// Returns the readable byte length (`0` for segment-id markers or already-recycled buffers).
    #[inline]
    pub fn len(&self) -> usize {
        self.buffer().map_or(0, BytesMut::len)
    }

    /// Returns `true` if there are no readable payload bytes.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Detaches and returns the underlying [`BytesMut`] without invoking the recycler.
    pub fn take_buffer(&mut self) -> Option<BytesMut> {
        match &mut self.inner {
            RecyclableBufferInner::Data { buffer, .. } => buffer.take(),
            RecyclableBufferInner::SegmentId { .. } => None,
        }
    }

    /// Explicitly recycles the underlying buffer via its [`BufferRecycler`].
    pub fn recycle(mut self) {
        self.recycle_in_place();
    }

    fn recycle_in_place(&mut self) {
        if let RecyclableBufferInner::Data { buffer, recycler } = &mut self.inner {
            if let Some(buf) = buffer.take() {
                recycler.recycle(buf);
            }
        }
    }
}

impl From<RecyclableSegmentIdBuffer> for RecyclableBuffer {
    fn from(seg: RecyclableSegmentIdBuffer) -> Self {
        Self::segment_id(seg.sub_partition_id, seg.segment_id)
    }
}

impl Drop for RecyclableBuffer {
    fn drop(&mut self) {
        self.recycle_in_place();
    }
}

impl fmt::Debug for RecyclableBuffer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.inner {
            RecyclableBufferInner::Data { buffer, .. } => f
                .debug_struct("RecyclableBuffer::Data")
                .field("sub_partition_id", &self.sub_partition_id)
                .field("len", &buffer.as_ref().map(BytesMut::len))
                .field("capacity", &buffer.as_ref().map(BytesMut::capacity))
                .finish(),
            RecyclableBufferInner::SegmentId { segment_id } => f
                .debug_struct("RecyclableBuffer::SegmentId")
                .field("sub_partition_id", &self.sub_partition_id)
                .field("segment_id", segment_id)
                .finish(),
        }
    }
}

// ---------------------------------------------------------------------------
// ReadBufferListener & ReadBufferRequest
// ---------------------------------------------------------------------------

/// Callback invoked by [`ReadBufferDispatcher`] when a [`ReadBufferRequest`] completes
/// (either with all allocated buffers or with an error such as timeout/closed).
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.memory.ReadBufferListener`.
/// Implementations must not execute blocking I/O inside [`notify_buffers`](Self::notify_buffers).
pub trait ReadBufferListener: Send + Sync {
    /// Delivers the allocated buffers or failure cause to the requester.
    fn notify_buffers(&self, result: MemoryResult<Vec<BytesMut>>);
}

impl<F> ReadBufferListener for F
where
    F: Fn(MemoryResult<Vec<BytesMut>>) + Send + Sync,
{
    fn notify_buffers(&self, result: MemoryResult<Vec<BytesMut>>) {
        self(result);
    }
}

/// Request to allocate `number` read buffers of `buffer_size` bytes each.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.memory.ReadBufferRequest`.
pub struct ReadBufferRequest {
    number: usize,
    buffer_size: usize,
    listener: Arc<dyn ReadBufferListener>,
}

impl ReadBufferRequest {
    /// Constructs a validated [`ReadBufferRequest`].
    ///
    /// Rejects `number == 0`, `buffer_size == 0`, `buffer_size > MAX_SINGLE_READ_BUFFER_SIZE`,
    /// or total byte sizes overflowing `i64`.
    pub fn new(
        number: usize,
        buffer_size: usize,
        listener: Arc<dyn ReadBufferListener>,
    ) -> MemoryResult<Self> {
        if number == 0 {
            return Err(MemoryError::InvalidConfig(
                "ReadBufferRequest number must be > 0".to_string(),
            ));
        }
        if buffer_size == 0 {
            return Err(MemoryError::InvalidConfig(
                "ReadBufferRequest buffer_size must be > 0".to_string(),
            ));
        }
        if buffer_size > MAX_SINGLE_READ_BUFFER_SIZE {
            return Err(MemoryError::AllocationLimitExceeded {
                requested: buffer_size,
                max: MAX_SINGLE_READ_BUFFER_SIZE,
            });
        }
        let total = number
            .checked_mul(buffer_size)
            .ok_or_else(|| MemoryError::InvalidConfig("ReadBufferRequest size overflow".into()))?;
        if i64::try_from(total).is_err() {
            return Err(MemoryError::InvalidConfig(
                "ReadBufferRequest total size exceeds i64::MAX".into(),
            ));
        }
        Ok(Self {
            number,
            buffer_size,
            listener,
        })
    }

    /// Number of buffers requested.
    #[inline]
    pub fn number(&self) -> usize {
        self.number
    }

    /// Size of each requested buffer in bytes.
    #[inline]
    pub fn buffer_size(&self) -> usize {
        self.buffer_size
    }

    /// Total bytes requested (`number * buffer_size`).
    #[inline]
    pub fn total_bytes(&self) -> usize {
        self.number.saturating_mul(self.buffer_size)
    }

    /// Listener invoked when the request completes or fails.
    #[inline]
    pub fn listener(&self) -> &Arc<dyn ReadBufferListener> {
        &self.listener
    }
}

impl fmt::Debug for ReadBufferRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadBufferRequest")
            .field("number", &self.number)
            .field("buffer_size", &self.buffer_size)
            .finish()
    }
}

// ---------------------------------------------------------------------------
// ReadBufferDispatcher
// ---------------------------------------------------------------------------

struct DispatcherQueueState {
    requests: VecDeque<ReadBufferRequest>,
    stopped: bool,
}

/// Asynchronous bounded read-buffer allocator servicing [`ReadBufferRequest`]s against
/// [`MemoryManager`]'s read-buffer memory threshold.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.memory.ReadBufferDispatcher`.
pub struct ReadBufferDispatcher {
    memory_manager: Weak<MemoryManager>,
    queue: Mutex<DispatcherQueueState>,
    wakeup: Condvar,
    max_queue_len: usize,
    allocated_read_buffers: AtomicI64,
    read_buffer_allocation_wait: Duration,
    read_buffer_process_timeout: Duration,
    stop_flag: AtomicBool,
    alive: AtomicBool,
    dispatcher_thread_id: Mutex<Option<ThreadId>>,
    dispatcher_thread: Mutex<Option<JoinHandle<()>>>,
}

impl ReadBufferDispatcher {
    /// Creates and starts a new [`ReadBufferDispatcher`] using settings from [`CelebornConf`].
    pub fn new(
        memory_manager: Weak<MemoryManager>,
        conf: &CelebornConf,
    ) -> MemoryResult<Arc<Self>> {
        Self::with_max_queue_len(memory_manager, conf, DEFAULT_MAX_READ_BUFFER_REQUESTS)
    }

    /// Creates and starts a new [`ReadBufferDispatcher`] with an explicit bounded request-queue limit.
    pub fn with_max_queue_len(
        memory_manager: Weak<MemoryManager>,
        conf: &CelebornConf,
        max_queue_len: usize,
    ) -> MemoryResult<Arc<Self>> {
        if max_queue_len == 0 {
            return Err(MemoryError::InvalidConfig(
                "max_queue_len must be > 0".to_string(),
            ));
        }
        let allocation_wait_ms = conf.read_buffer_allocation_wait()?.max(1);
        let process_timeout_ns = conf.read_buffer_process_timeout()?.max(0);
        let dispatcher = Arc::new(Self {
            memory_manager,
            queue: Mutex::new(DispatcherQueueState {
                requests: VecDeque::new(),
                stopped: false,
            }),
            wakeup: Condvar::new(),
            max_queue_len,
            allocated_read_buffers: AtomicI64::new(0),
            read_buffer_allocation_wait: Duration::from_millis(allocation_wait_ms as u64),
            read_buffer_process_timeout: Duration::from_nanos(process_timeout_ns as u64),
            stop_flag: AtomicBool::new(false),
            alive: AtomicBool::new(true),
            dispatcher_thread_id: Mutex::new(None),
            dispatcher_thread: Mutex::new(None),
        });

        let weak_self = Arc::downgrade(&dispatcher);
        let handle = thread::Builder::new()
            .name("worker-read-buffer-dispatcher".to_string())
            .spawn(move || {
                if let Some(this) = weak_self.upgrade() {
                    *this.dispatcher_thread_id.lock() = Some(thread::current().id());
                    drop(this);
                }
                Self::run_loop(weak_self);
            })
            .map_err(|e| {
                MemoryError::InvalidConfig(format!(
                    "failed to spawn worker-read-buffer-dispatcher thread: {e}"
                ))
            })?;

        *dispatcher.dispatcher_thread.lock() = Some(handle);
        Ok(dispatcher)
    }

    /// Enqueues a [`ReadBufferRequest`]. If the dispatcher is closed or its bounded queue is full,
    /// notifies the listener immediately with an error instead of blocking or panicking.
    pub fn add_buffer_request(&self, request: ReadBufferRequest) {
        let reject_err = {
            let mut state = self.queue.lock();
            if state.stopped || self.stop_flag.load(Ordering::Acquire) {
                Some(MemoryError::Closed)
            } else if state.requests.len() >= self.max_queue_len {
                Some(MemoryError::QueueFull {
                    capacity: self.max_queue_len,
                })
            } else {
                state.requests.push_back(request);
                self.wakeup.notify_one();
                return;
            }
        };

        if let Some(err) = reject_err {
            warn!("Rejecting ReadBufferRequest: {err}");
            request.listener().notify_buffers(Err(err));
        }
    }

    /// Recycles a read buffer back to the global pool, decrementing allocated count and bytes and
    /// immediately waking any waiting allocation request.
    pub fn recycle(&self, buf: BytesMut) {
        let buffer_size = buf.capacity() as i64;
        drop(buf);
        decrement_atomic_clamped(&self.allocated_read_buffers, 1);
        if let Some(mm) = self.memory_manager.upgrade() {
            mm.change_read_buffer_counter(-buffer_size);
        }
        self.wakeup.notify_one();
    }

    /// Number of queued [`ReadBufferRequest`]s waiting to be processed.
    pub fn requests_length(&self) -> usize {
        self.queue.lock().requests.len()
    }

    /// Number of currently allocated (unrecycled) read buffers.
    pub fn get_allocated_read_buffers(&self) -> i64 {
        self.allocated_read_buffers.load(Ordering::Relaxed)
    }

    /// Returns `true` if [`close`](Self::close) has been called.
    pub fn is_closed(&self) -> bool {
        self.stop_flag.load(Ordering::Acquire)
    }

    /// Returns `true` if the dispatcher worker thread is still alive.
    pub fn is_alive(&self) -> bool {
        self.alive.load(Ordering::Acquire)
    }

    /// Stops the dispatcher thread and fails any remaining queued requests with [`MemoryError::Closed`].
    pub fn close(&self) {
        self.stop_flag.store(true, Ordering::Release);
        let drained: Vec<ReadBufferRequest> = {
            let mut state = self.queue.lock();
            state.stopped = true;
            state.requests.drain(..).collect()
        };
        self.wakeup.notify_all();

        for req in drained {
            req.listener().notify_buffers(Err(MemoryError::Closed));
        }

        let is_self_thread = self
            .dispatcher_thread_id
            .lock()
            .is_some_and(|tid| tid == thread::current().id());
        if !is_self_thread {
            if let Some(handle) = self.dispatcher_thread.lock().take() {
                let _ = handle.join();
            }
        }
    }

    fn run_loop(weak_self: Weak<Self>) {
        loop {
            let Some(this) = weak_self.upgrade() else {
                break;
            };
            if this.stop_flag.load(Ordering::Acquire) {
                this.alive.store(false, Ordering::Release);
                break;
            }

            let maybe_request = {
                let mut state = this.queue.lock();
                if state.stopped || this.stop_flag.load(Ordering::Acquire) {
                    None
                } else if let Some(req) = state.requests.pop_front() {
                    Some(req)
                } else {
                    this.wakeup.wait_for(&mut state, Duration::from_secs(1));
                    if state.stopped || this.stop_flag.load(Ordering::Acquire) {
                        None
                    } else {
                        state.requests.pop_front()
                    }
                }
            };

            if let Some(request) = maybe_request {
                let res = catch_unwind(AssertUnwindSafe(|| {
                    this.process_buffer_request(&request);
                }));
                if res.is_err() {
                    error!("ReadBufferDispatcher caught panic while processing request");
                }
            }
        }
    }

    fn process_buffer_request(&self, request: &ReadBufferRequest) {
        let Some(mm) = self.memory_manager.upgrade() else {
            request.listener().notify_buffers(Err(MemoryError::Closed));
            return;
        };

        let start = Instant::now();
        let number = request.number();
        let buffer_size = request.buffer_size();
        let mut buffers = Vec::with_capacity(number);

        while buffers.len() < number && !self.stop_flag.load(Ordering::Acquire) {
            if mm.read_buffer_available(buffer_size) {
                let buf = BytesMut::with_capacity(buffer_size);
                let allocated_cap = buf.capacity() as i64;
                mm.change_read_buffer_counter(allocated_cap);
                self.allocated_read_buffers.fetch_add(1, Ordering::Relaxed);
                buffers.push(buf);
            } else {
                let elapsed = start.elapsed();
                if elapsed >= self.read_buffer_process_timeout {
                    break;
                }
                let remaining = self.read_buffer_process_timeout.saturating_sub(elapsed);
                let wait_dur = self.read_buffer_allocation_wait.min(remaining);
                let mut state = self.queue.lock();
                if state.stopped || self.stop_flag.load(Ordering::Acquire) {
                    break;
                }
                self.wakeup.wait_for(&mut state, wait_dur);
            }
        }

        if buffers.len() == number && !self.stop_flag.load(Ordering::Acquire) {
            debug!(
                "Processing {} read buffer(s) (size: {}) took {} ms",
                number,
                buffer_size,
                start.elapsed().as_millis()
            );
            request.listener().notify_buffers(Ok(buffers));
        } else {
            for buf in buffers {
                self.recycle(buf);
            }
            let err = if self.stop_flag.load(Ordering::Acquire) {
                MemoryError::Closed
            } else {
                MemoryError::Timeout(format!(
                    "Process {} read buffer (size: {}) request timeout after {} ms.",
                    number,
                    buffer_size,
                    self.read_buffer_process_timeout.as_millis()
                ))
            };
            error!("{err}");
            request.listener().notify_buffers(Err(err));
        }
    }
}

impl Drop for ReadBufferDispatcher {
    fn drop(&mut self) {
        self.stop_flag.store(true, Ordering::Release);
        {
            let mut state = self.queue.lock();
            state.stopped = true;
        }
        self.wakeup.notify_all();
    }
}

impl fmt::Debug for ReadBufferDispatcher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadBufferDispatcher")
            .field("requests_length", &self.requests_length())
            .field("allocated_read_buffers", &self.get_allocated_read_buffers())
            .field("max_queue_len", &self.max_queue_len)
            .field("closed", &self.is_closed())
            .finish()
    }
}

// ---------------------------------------------------------------------------
// BufferQueue
// ---------------------------------------------------------------------------

struct BufferQueueState {
    buffers: VecDeque<BytesMut>,
    is_released: bool,
}

/// Per-partition local read-buffer pool backed by [`MemoryManager`]'s global read-buffer pool.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.memory.BufferQueue`.
pub struct BufferQueue {
    state: Mutex<BufferQueueState>,
    apply_lock: Mutex<()>,
    memory_manager: Arc<MemoryManager>,
    /// Number of buffers occupied by this buffer queue (added and not yet recycled to global pool).
    num_buffers_occupied: AtomicUsize,
    pending_request_buffers: Arc<AtomicUsize>,
    local_buffers_target: AtomicUsize,
}

impl BufferQueue {
    /// Creates an empty [`BufferQueue`] bound to `memory_manager`.
    pub fn new(memory_manager: Arc<MemoryManager>) -> Self {
        Self {
            state: Mutex::new(BufferQueueState {
                buffers: VecDeque::new(),
                is_released: false,
            }),
            apply_lock: Mutex::new(()),
            memory_manager,
            num_buffers_occupied: AtomicUsize::new(0),
            pending_request_buffers: Arc::new(AtomicUsize::new(0)),
            local_buffers_target: AtomicUsize::new(0),
        }
    }

    /// Returns the number of currently available buffers queued locally.
    pub fn size(&self) -> usize {
        self.state.lock().buffers.len()
    }

    /// Returns `true` if at least one buffer is available to [`poll`](Self::poll).
    pub fn buffer_available(&self) -> bool {
        !self.state.lock().buffers.is_empty()
    }

    /// Polls an available buffer from this queue, or `None` if empty or released.
    pub fn poll(&self) -> Option<BytesMut> {
        let mut state = self.state.lock();
        if state.is_released {
            None
        } else {
            state.buffers.pop_front()
        }
    }

    /// Adds newly allocated buffers to this queue and updates occupancy / pending counters.
    /// If the queue has already been released, recycles all buffers back to [`MemoryManager`].
    pub fn add(&self, available_buffers: Vec<BytesMut>) {
        let count = available_buffers.len();
        if count == 0 {
            return;
        }
        let to_recycle = {
            let mut state = self.state.lock();
            if !state.is_released {
                state.buffers.extend(available_buffers);
                self.num_buffers_occupied.fetch_add(count, Ordering::SeqCst);
                decrement_usize_clamped(&self.pending_request_buffers, count);
                None
            } else {
                decrement_usize_clamped(&self.pending_request_buffers, count);
                Some(available_buffers)
            }
        };

        if let Some(buffers) = to_recycle {
            for buf in buffers {
                self.memory_manager.recycle_read_buffer(buf);
            }
        }
    }

    /// Recycles `buffer` to the global pool if occupancy exceeds `local_buffers_target`,
    /// otherwise clears and returns it to the local pool.
    pub fn recycle(&self, buffer: BytesMut) {
        if self.num_buffers_occupied.load(Ordering::SeqCst)
            > self.local_buffers_target.load(Ordering::SeqCst)
        {
            self.recycle_to_global_pool(buffer);
        } else {
            self.recycle_to_local_pool(buffer);
        }
    }

    /// Recycles `buffer` back to [`MemoryManager`]'s global pool and decrements occupancy.
    pub fn recycle_to_global_pool(&self, buffer: BytesMut) {
        decrement_usize_clamped(&self.num_buffers_occupied, 1);
        self.memory_manager.recycle_read_buffer(buffer);
    }

    /// Clears `buffer` and returns it to this queue's local pool (or to the global pool if
    /// this queue has already been released).
    pub fn recycle_to_local_pool(&self, mut buffer: BytesMut) {
        let recycled_to_global = {
            let mut state = self.state.lock();
            if state.is_released {
                Some(buffer)
            } else {
                buffer.clear();
                state.buffers.push_back(buffer);
                None
            }
        };

        if let Some(buf) = recycled_to_global {
            self.recycle_to_global_pool(buf);
        }
    }

    /// Frees unused local buffers back to the global pool whenever occupancy exceeds
    /// `local_buffers_target`.
    pub fn trim(&self) {
        let mut buffers_to_free = Vec::new();
        {
            let _apply = self.apply_lock.lock();
            let target = self.local_buffers_target.load(Ordering::SeqCst);
            while self.num_buffers_occupied.load(Ordering::SeqCst) > target {
                if let Some(buffer) = self.poll() {
                    buffers_to_free.push(buffer);
                    decrement_usize_clamped(&self.num_buffers_occupied, 1);
                } else {
                    break;
                }
            }
        }

        for buf in buffers_to_free {
            self.memory_manager.recycle_read_buffer(buf);
        }
    }

    /// Releases this buffer queue and recycles all locally held buffers back to the global pool.
    /// After release, no buffers can be added to or polled from this queue.
    pub fn release(&self) {
        let drained: Vec<BytesMut> = {
            let mut state = self.state.lock();
            state.is_released = true;
            state.buffers.drain(..).collect()
        };

        for buf in drained {
            self.memory_manager.recycle_read_buffer(buf);
        }
        self.pending_request_buffers.store(0, Ordering::SeqCst);
        self.num_buffers_occupied.store(0, Ordering::SeqCst);
    }

    /// Returns `true` if [`release`](Self::release) has been called.
    pub fn is_released(&self) -> bool {
        self.state.lock().is_released
    }

    /// Returns the target number of locally occupied buffers.
    pub fn get_local_buffers_target(&self) -> usize {
        self.local_buffers_target.load(Ordering::SeqCst)
    }

    /// Updates the target number of locally occupied buffers.
    pub fn set_local_buffers_target(&self, local_buffers_target: usize) {
        self.local_buffers_target
            .store(local_buffers_target, Ordering::SeqCst);
    }

    /// Returns the number of buffers currently occupied by this queue.
    pub fn num_buffers_occupied(&self) -> usize {
        self.num_buffers_occupied.load(Ordering::SeqCst)
    }

    /// Returns the number of buffers currently requested from [`ReadBufferDispatcher`] and in-flight.
    pub fn pending_request_buffers(&self) -> usize {
        self.pending_request_buffers.load(Ordering::SeqCst)
    }

    /// Requests additional read buffers from [`MemoryManager`] when `occupied + pending < target`.
    pub fn try_apply_new_buffers(
        &self,
        reader_size: usize,
        buffer_size: usize,
        read_buffer_listener: Arc<dyn ReadBufferListener>,
    ) {
        if reader_size == 0 || buffer_size == 0 || self.is_released() {
            return;
        }

        let new_buffers_count = {
            let _apply = self.apply_lock.lock();
            if self.is_released() {
                return;
            }
            let occupied = self.num_buffers_occupied.load(Ordering::SeqCst);
            let pending = self.pending_request_buffers.load(Ordering::SeqCst);
            let target = self.local_buffers_target.load(Ordering::SeqCst);
            let total_in_flight = occupied.saturating_add(pending);
            if total_in_flight < target {
                let count = target - total_in_flight;
                debug!(
                    "apply new buffers {} while current buffer queue occupied {} with reader count {}",
                    count, occupied, reader_size
                );
                self.pending_request_buffers
                    .fetch_add(count, Ordering::SeqCst);
                count
            } else {
                0
            }
        };

        if new_buffers_count == 0 {
            return;
        }

        let pending_counter = Arc::clone(&self.pending_request_buffers);
        let wrapped_listener: Arc<dyn ReadBufferListener> =
            Arc::new(move |res: MemoryResult<Vec<BytesMut>>| {
                if res.is_err() {
                    decrement_usize_clamped(&pending_counter, new_buffers_count);
                }
                read_buffer_listener.notify_buffers(res);
            });

        match ReadBufferRequest::new(
            new_buffers_count,
            buffer_size,
            Arc::clone(&wrapped_listener),
        ) {
            Ok(request) => self.memory_manager.request_read_buffers(request),
            Err(err) => wrapped_listener.notify_buffers(Err(err)),
        }
    }
}

impl Drop for BufferQueue {
    fn drop(&mut self) {
        if !self.state.get_mut().is_released {
            self.release();
        }
    }
}

impl fmt::Debug for BufferQueue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BufferQueue")
            .field("size", &self.size())
            .field("occupied", &self.num_buffers_occupied())
            .field("pending", &self.pending_request_buffers())
            .field("target", &self.get_local_buffers_target())
            .field("released", &self.is_released())
            .finish()
    }
}

// ---------------------------------------------------------------------------
// MemoryManager
// ---------------------------------------------------------------------------

/// Optional construction parameters for [`MemoryManager`].
pub struct MemoryManagerOptions {
    /// Explicit direct memory limit in bytes. If `None`, resolved from
    /// `celeborn.worker.directMemory.maxSize`, `CELEBORN_WORKER_OFFHEAP_MEMORY`, or 1 GiB.
    pub max_direct_memory: Option<i64>,
    /// Whether to spawn background checker/reporter/target-updater/trim threads (default `true`).
    pub start_background_tasks: bool,
    /// Bounded queue capacity for [`ReadBufferDispatcher`] (default `65_536`).
    pub max_read_buffer_requests: usize,
    /// Optional external direct/pinned memory monitor.
    pub direct_memory_monitor: Option<Arc<dyn DirectMemoryMonitor>>,
    /// Optional memory-file evictor hook.
    pub memory_file_evictor: Option<Arc<dyn MemoryFileEvictor>>,
    /// Optional active map-partition counter (from `CreditStreamManager`).
    pub active_map_partition_counter: Option<Arc<dyn ActiveMapPartitionCounter>>,
    /// Optional clock function (epoch millis) for deterministic time control in tests.
    pub clock: Option<ClockFn>,
}

impl Default for MemoryManagerOptions {
    fn default() -> Self {
        Self {
            max_direct_memory: None,
            start_background_tasks: true,
            max_read_buffer_requests: DEFAULT_MAX_READ_BUFFER_REQUESTS,
            direct_memory_monitor: None,
            memory_file_evictor: None,
            active_map_partition_counter: None,
            clock: None,
        }
    }
}

impl fmt::Debug for MemoryManagerOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryManagerOptions")
            .field("max_direct_memory", &self.max_direct_memory)
            .field("start_background_tasks", &self.start_background_tasks)
            .field("max_read_buffer_requests", &self.max_read_buffer_requests)
            .finish_non_exhaustive()
    }
}

struct StateMachineState {
    pause_push_data_start_time: i64,
    pause_push_data_and_replicate_start_time: i64,
    trim_counter: i32,
    pinned_memory_last_check_time: Option<i64>,
    resuming_by_pinned_memory: bool,
}

impl Default for StateMachineState {
    fn default() -> Self {
        Self {
            pause_push_data_start_time: -1,
            pause_push_data_and_replicate_start_time: -1,
            trim_counter: 0,
            pinned_memory_last_check_time: None,
            resuming_by_pinned_memory: false,
        }
    }
}

struct TargetUpdateState {
    listeners: Vec<(ListenerId, Arc<dyn ReadBufferTargetChangeListener>)>,
    last_notified_target: i64,
}

struct TrimSignalState {
    pending: bool,
    stopped: bool,
}

struct BackgroundState {
    stopped: bool,
    monitor_handle: Option<JoinHandle<()>>,
    action_handle: Option<JoinHandle<()>>,
    evict_handle: Option<JoinHandle<()>>,
}

static GLOBAL_INSTANCE: RwLock<Option<Arc<MemoryManager>>> = RwLock::new(None);

/// Central Worker memory pressure controller, buffer counter hub, and read-buffer coordinator.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.memory.MemoryManager`.
pub struct MemoryManager {
    max_direct_memory: i64,
    pause_push_data_threshold: i64,
    pause_replicate_threshold: i64,
    direct_memory_resume_ratio: f64,
    pinned_memory_resume_ratio: f64,
    max_sort_memory: i64,
    force_append_pause_spent_time_threshold: i32,
    read_buffer_threshold: i64,
    read_buffer_target: i64,
    read_buffer_target_notify_threshold: i64,
    memory_file_storage_threshold: i64,
    aggressive_evict_mode_enabled: bool,
    evict_ratio: f64,
    pinned_memory_check_enabled: bool,
    pinned_memory_check_interval: i64,
    worker_pinned_memory_resume_keep_time: i64,
    check_interval: Duration,
    report_interval: Duration,
    read_buffer_target_update_interval: Duration,
    background_tasks_enabled: bool,

    // Counters
    sort_memory_counter: AtomicI64,
    disk_buffer_counter: AtomicI64,
    read_buffer_counter: AtomicI64,
    memory_file_storage_counter: AtomicI64,
    external_direct_memory_counter: AtomicI64,
    pause_push_data_counter: AtomicI64,
    pause_push_data_and_replicate_counter: AtomicI64,
    pause_push_data_time: AtomicI64,
    pause_push_data_and_replicate_time: AtomicI64,

    // Serving state & hysteresis
    serving_state: AtomicU8,
    is_paused: AtomicBool,
    state_machine: Mutex<StateMachineState>,
    trim_in_process: AtomicBool,

    // Listeners & hooks
    next_listener_id: AtomicU64,
    memory_pressure_listeners: RwLock<Vec<(ListenerId, Arc<dyn MemoryPressureListener>)>>,
    target_update_state: Mutex<TargetUpdateState>,
    active_map_partition_counter: RwLock<Option<Arc<dyn ActiveMapPartitionCounter>>>,
    memory_file_evictor: RwLock<Option<Arc<dyn MemoryFileEvictor>>>,
    direct_memory_monitor: RwLock<Option<Arc<dyn DirectMemoryMonitor>>>,
    read_buffer_dispatcher: RwLock<Option<Arc<ReadBufferDispatcher>>>,
    clock: ClockFn,

    // Background coordination
    closed: AtomicBool,
    monitor_mu: Mutex<bool>,
    monitor_cv: Condvar,
    trim_mu: Mutex<TrimSignalState>,
    trim_cv: Condvar,
    bg_threads: Mutex<BackgroundState>,
}

impl MemoryManager {
    /// Creates a new [`MemoryManager`] from `conf` using default options (with background tasks enabled).
    pub fn new(conf: &CelebornConf) -> MemoryResult<Arc<Self>> {
        Self::with_options(conf, MemoryManagerOptions::default())
    }

    /// Creates a new [`MemoryManager`] with explicit [`MemoryManagerOptions`].
    pub fn with_options(
        conf: &CelebornConf,
        options: MemoryManagerOptions,
    ) -> MemoryResult<Arc<Self>> {
        let pause_push_data_ratio = conf.worker_direct_memory_ratio_to_pause_receive()?;
        let pause_replicate_ratio = conf.worker_direct_memory_ratio_to_pause_replicate()?;
        let direct_memory_resume_ratio = conf.worker_direct_memory_ratio_to_resume()?;
        let pinned_memory_resume_ratio = conf.worker_pinned_memory_ratio_to_resume()?;
        let max_sort_mem_ratio = conf.worker_partition_sorter_direct_memory_ratio_threshold()?;
        let read_buffer_ratio = conf.worker_direct_memory_ratio_for_read_buffer()?;
        let memory_file_storage_ratio =
            conf.worker_direct_memory_ratio_for_memory_files_storage()?;
        let check_interval_ms = conf
            .worker_direct_memory_pressure_check_interval_ms()?
            .max(1);
        let pinned_memory_check_enabled = conf.worker_pinned_memory_check_enabled()?;
        let pinned_memory_check_interval = conf.worker_pinned_memory_check_interval_ms()?.max(0);
        let worker_pinned_memory_resume_keep_time =
            conf.worker_pinned_memory_resume_keep_time()?.max(0);
        let report_interval_sec = conf.worker_direct_memory_report_interval_second()?.max(1);
        let read_buffer_target_ratio = conf.read_buffer_target_ratio()?;
        let read_buffer_target_update_interval_ms =
            conf.read_buffer_target_update_interval()?.max(1);
        let read_buffer_target_notify_threshold = conf.read_buffer_target_notify_threshold()?;
        let aggressive_evict_mode_enabled =
            conf.worker_memory_file_storage_evict_aggressive_mode_enabled()?;
        let evict_ratio = conf.worker_memory_file_storage_evict_ratio()?;
        let force_append_pause_spent_time_threshold =
            conf.metrics_worker_force_append_pause_spent_time_threshold()?;

        let max_direct_memory = resolve_max_direct_memory(conf, options.max_direct_memory)?;
        if max_direct_memory <= 0 {
            return Err(MemoryError::InvalidConfig(format!(
                "max_direct_memory must be > 0, got {max_direct_memory}"
            )));
        }
        validate_ratio("pausePushDataRatio", pause_push_data_ratio)?;
        validate_ratio("pauseReplicateRatio", pause_replicate_ratio)?;
        validate_ratio("directMemoryResumeRatio", direct_memory_resume_ratio)?;
        validate_ratio("pinnedMemoryResumeRatio", pinned_memory_resume_ratio)?;
        validate_ratio("maxSortMemRatio", max_sort_mem_ratio)?;
        validate_ratio("readBufferRatio", read_buffer_ratio)?;
        validate_ratio("memoryFileStorageRatio", memory_file_storage_ratio)?;
        validate_ratio("readBufferTargetRatio", read_buffer_target_ratio)?;
        validate_ratio("evictRatio", evict_ratio)?;

        if pause_replicate_ratio <= pause_push_data_ratio {
            return Err(MemoryError::InvalidConfig(format!(
                "Invalid config, celeborn.worker.directMemoryRatioToPauseReplicate({pause_replicate_ratio}) \
                 should be greater than celeborn.worker.directMemoryRatioToPauseReceive({pause_push_data_ratio})"
            )));
        }
        if pause_push_data_ratio <= direct_memory_resume_ratio {
            return Err(MemoryError::InvalidConfig(format!(
                "Invalid config, celeborn.worker.directMemoryRatioToPauseReceive({pause_push_data_ratio}) \
                 should be greater than celeborn.worker.directMemoryRatioToResume({direct_memory_resume_ratio})"
            )));
        }
        if memory_file_storage_ratio > 0.0
            && direct_memory_resume_ratio <= (read_buffer_ratio + memory_file_storage_ratio)
        {
            return Err(MemoryError::InvalidConfig(format!(
                "Invalid config, celeborn.worker.directMemoryRatioToResume({direct_memory_resume_ratio}) \
                 should be greater than readBufferRatio({read_buffer_ratio}) + \
                 memoryFileStorageRatio({memory_file_storage_ratio})"
            )));
        }

        let max_sort_memory = (max_direct_memory as f64 * max_sort_mem_ratio) as i64;
        let pause_push_data_threshold = (max_direct_memory as f64 * pause_push_data_ratio) as i64;
        let pause_replicate_threshold = (max_direct_memory as f64 * pause_replicate_ratio) as i64;
        let read_buffer_threshold = (max_direct_memory as f64 * read_buffer_ratio) as i64;
        let read_buffer_target = (read_buffer_threshold as f64 * read_buffer_target_ratio) as i64;
        let memory_file_storage_threshold =
            (max_direct_memory as f64 * memory_file_storage_ratio) as i64;

        let clock = options.clock.unwrap_or_else(|| Arc::new(system_time_ms));

        let manager = Arc::new(Self {
            max_direct_memory,
            pause_push_data_threshold,
            pause_replicate_threshold,
            direct_memory_resume_ratio,
            pinned_memory_resume_ratio,
            max_sort_memory,
            force_append_pause_spent_time_threshold,
            read_buffer_threshold,
            read_buffer_target,
            read_buffer_target_notify_threshold,
            memory_file_storage_threshold,
            aggressive_evict_mode_enabled,
            evict_ratio,
            pinned_memory_check_enabled,
            pinned_memory_check_interval,
            worker_pinned_memory_resume_keep_time,
            check_interval: Duration::from_millis(check_interval_ms as u64),
            report_interval: Duration::from_secs(report_interval_sec as u64),
            read_buffer_target_update_interval: Duration::from_millis(
                read_buffer_target_update_interval_ms as u64,
            ),
            background_tasks_enabled: options.start_background_tasks,

            sort_memory_counter: AtomicI64::new(0),
            disk_buffer_counter: AtomicI64::new(0),
            read_buffer_counter: AtomicI64::new(0),
            memory_file_storage_counter: AtomicI64::new(0),
            external_direct_memory_counter: AtomicI64::new(0),
            pause_push_data_counter: AtomicI64::new(0),
            pause_push_data_and_replicate_counter: AtomicI64::new(0),
            pause_push_data_time: AtomicI64::new(0),
            pause_push_data_and_replicate_time: AtomicI64::new(0),

            serving_state: AtomicU8::new(ServingState::NonePaused as u8),
            is_paused: AtomicBool::new(false),
            state_machine: Mutex::new(StateMachineState::default()),
            trim_in_process: AtomicBool::new(false),

            next_listener_id: AtomicU64::new(1),
            memory_pressure_listeners: RwLock::new(Vec::new()),
            target_update_state: Mutex::new(TargetUpdateState {
                listeners: Vec::new(),
                last_notified_target: 0,
            }),
            active_map_partition_counter: RwLock::new(options.active_map_partition_counter),
            memory_file_evictor: RwLock::new(options.memory_file_evictor),
            direct_memory_monitor: RwLock::new(options.direct_memory_monitor),
            read_buffer_dispatcher: RwLock::new(None),
            clock,

            closed: AtomicBool::new(false),
            monitor_mu: Mutex::new(false),
            monitor_cv: Condvar::new(),
            trim_mu: Mutex::new(TrimSignalState {
                pending: false,
                stopped: false,
            }),
            trim_cv: Condvar::new(),
            bg_threads: Mutex::new(BackgroundState {
                stopped: false,
                monitor_handle: None,
                action_handle: None,
                evict_handle: None,
            }),
        });

        if read_buffer_threshold > 0 {
            let dispatcher = ReadBufferDispatcher::with_max_queue_len(
                Arc::downgrade(&manager),
                conf,
                options.max_read_buffer_requests,
            )?;
            *manager.read_buffer_dispatcher.write() = Some(dispatcher);
        }

        if options.start_background_tasks {
            manager.start_background_threads()?;
        }

        info!(
            "Memory tracker initialized with: max direct memory: {}, pause push memory: {}, \
             pause replication memory: {}, read buffer memory limit: {} target: {}, \
             memory shuffle storage limit: {}, resume by direct memory ratio: {}, \
             resume by pinned memory ratio: {}",
            Utils::bytes_to_string(max_direct_memory),
            Utils::bytes_to_string(pause_push_data_threshold),
            Utils::bytes_to_string(pause_replicate_threshold),
            Utils::bytes_to_string(read_buffer_threshold),
            Utils::bytes_to_string(read_buffer_target),
            Utils::bytes_to_string(memory_file_storage_threshold),
            direct_memory_resume_ratio,
            pinned_memory_resume_ratio
        );

        Ok(manager)
    }

    /// Initializes (if absent) and returns the process-wide [`MemoryManager`] singleton.
    pub fn initialize_global(conf: &CelebornConf) -> MemoryResult<Arc<Self>> {
        Self::initialize_global_with_options(conf, MemoryManagerOptions::default())
    }

    /// Initializes (if absent) and returns the process-wide [`MemoryManager`] singleton with options.
    pub fn initialize_global_with_options(
        conf: &CelebornConf,
        options: MemoryManagerOptions,
    ) -> MemoryResult<Arc<Self>> {
        if let Some(existing) = GLOBAL_INSTANCE.read().as_ref() {
            return Ok(Arc::clone(existing));
        }
        let mut guard = GLOBAL_INSTANCE.write();
        if let Some(existing) = guard.as_ref() {
            return Ok(Arc::clone(existing));
        }
        let instance = Self::with_options(conf, options)?;
        *guard = Some(Arc::clone(&instance));
        Ok(instance)
    }

    /// Returns the process-wide [`MemoryManager`] singleton if initialized.
    pub fn global_instance() -> Option<Arc<Self>> {
        GLOBAL_INSTANCE.read().as_ref().map(Arc::clone)
    }

    /// Clears and closes the process-wide [`MemoryManager`] singleton (primarily for tests).
    pub fn reset_global() {
        let prev = GLOBAL_INSTANCE.write().take();
        if let Some(mm) = prev {
            mm.close();
        }
    }

    fn start_background_threads(self: &Arc<Self>) -> MemoryResult<()> {
        let weak_monitor = Arc::downgrade(self);
        let monitor_handle = thread::Builder::new()
            .name("worker-memory-manager-checker".to_string())
            .spawn(move || Self::monitor_loop(weak_monitor))
            .map_err(|e| {
                MemoryError::InvalidConfig(format!(
                    "failed to spawn worker-memory-manager-checker thread: {e}"
                ))
            })?;

        let weak_action = Arc::downgrade(self);
        let action_handle = match thread::Builder::new()
            .name("worker-memory-manager-actor".to_string())
            .spawn(move || Self::action_loop(weak_action))
        {
            Ok(h) => h,
            Err(e) => {
                self.closed.store(true, Ordering::Release);
                *self.monitor_mu.lock() = true;
                self.monitor_cv.notify_all();
                let _ = monitor_handle.join();
                return Err(MemoryError::InvalidConfig(format!(
                    "failed to spawn worker-memory-manager-actor thread: {e}"
                )));
            }
        };

        let evict_handle = if self.memory_file_storage_threshold > 0 {
            let weak_evict = Arc::downgrade(self);
            match thread::Builder::new()
                .name("memory-file-storage-checker".to_string())
                .spawn(move || Self::evict_loop(weak_evict))
            {
                Ok(h) => Some(h),
                Err(e) => {
                    self.closed.store(true, Ordering::Release);
                    *self.monitor_mu.lock() = true;
                    self.monitor_cv.notify_all();
                    {
                        let mut state = self.trim_mu.lock();
                        state.stopped = true;
                        self.trim_cv.notify_all();
                    }
                    let _ = monitor_handle.join();
                    let _ = action_handle.join();
                    return Err(MemoryError::InvalidConfig(format!(
                        "failed to spawn memory-file-storage-checker thread: {e}"
                    )));
                }
            }
        } else {
            None
        };

        let mut bg = self.bg_threads.lock();
        bg.monitor_handle = Some(monitor_handle);
        bg.action_handle = Some(action_handle);
        bg.evict_handle = evict_handle;
        Ok(())
    }

    fn monitor_loop(weak_self: Weak<Self>) {
        let now = Instant::now();
        let Some(initial) = weak_self.upgrade() else {
            return;
        };
        let mut next_check = now + initial.check_interval;
        let mut next_report = now + initial.report_interval;
        let mut next_target_update = now + initial.read_buffer_target_update_interval;
        let read_buffer_enabled = initial.read_buffer_threshold > 0;
        drop(initial);

        loop {
            let Some(this) = weak_self.upgrade() else {
                break;
            };
            if this.closed.load(Ordering::Acquire) {
                break;
            }

            let now = Instant::now();
            let mut next_wakeup = next_check.min(next_report);
            if read_buffer_enabled {
                next_wakeup = next_wakeup.min(next_target_update);
            }

            if next_wakeup > now {
                let wait = next_wakeup - now;
                let mut stopped = this.monitor_mu.lock();
                if *stopped || this.closed.load(Ordering::Acquire) {
                    break;
                }
                this.monitor_cv.wait_for(&mut stopped, wait);
                if *stopped || this.closed.load(Ordering::Acquire) {
                    break;
                }
            }

            let now = Instant::now();
            if now >= next_check {
                if catch_unwind(AssertUnwindSafe(|| {
                    this.switch_serving_state();
                }))
                .is_err()
                {
                    error!("Memory tracker check panicked");
                }
                next_check = Instant::now() + this.check_interval;
            }

            if read_buffer_enabled && now >= next_target_update {
                if catch_unwind(AssertUnwindSafe(|| {
                    this.update_read_buffer_target();
                }))
                .is_err()
                {
                    warn!("Failed to update read buffer target (panic)");
                }
                next_target_update = Instant::now() + this.read_buffer_target_update_interval;
            }

            if now >= next_report {
                info!(
                    "Direct memory usage: {}/{}, disk buffer size: {}, sort memory size: {}, \
                     read buffer size: {}, memory file storage size: {}",
                    Utils::bytes_to_string(this.get_netty_used_direct_memory()),
                    Utils::bytes_to_string(this.max_direct_memory),
                    Utils::bytes_to_string(this.get_disk_buffer_counter()),
                    Utils::bytes_to_string(this.get_sort_memory_counter()),
                    Utils::bytes_to_string(this.get_read_buffer_counter()),
                    Utils::bytes_to_string(this.get_memory_file_storage_counter()),
                );
                next_report = Instant::now() + this.report_interval;
            }
        }
    }

    fn evict_loop(weak_self: Weak<Self>) {
        let Some(initial) = weak_self.upgrade() else {
            return;
        };
        let check_interval = initial.check_interval;
        drop(initial);

        let mut next_evict = Instant::now() + check_interval;
        loop {
            let Some(this) = weak_self.upgrade() else {
                break;
            };
            if this.closed.load(Ordering::Acquire) {
                break;
            }

            let now = Instant::now();
            if next_evict > now {
                let wait = next_evict - now;
                let mut stopped = this.monitor_mu.lock();
                if *stopped || this.closed.load(Ordering::Acquire) {
                    break;
                }
                this.monitor_cv.wait_for(&mut stopped, wait);
                if *stopped || this.closed.load(Ordering::Acquire) {
                    break;
                }
            }

            if this.closed.load(Ordering::Acquire) {
                break;
            }

            if Instant::now() >= next_evict {
                if catch_unwind(AssertUnwindSafe(|| {
                    this.check_memory_file_eviction();
                }))
                .is_err()
                {
                    error!("Evict thread encountered panic");
                }
                next_evict = Instant::now() + check_interval;
            }
        }
    }

    fn action_loop(weak_self: Weak<Self>) {
        loop {
            let Some(this) = weak_self.upgrade() else {
                break;
            };
            let should_run = {
                let mut state = this.trim_mu.lock();
                while !state.pending && !state.stopped && !this.closed.load(Ordering::Acquire) {
                    this.trim_cv.wait(&mut state);
                }
                if state.stopped || this.closed.load(Ordering::Acquire) {
                    false
                } else {
                    state.pending = false;
                    true
                }
            };
            if !should_run {
                break;
            }

            let listeners = this.snapshot_memory_listeners();
            let _ = catch_unwind(AssertUnwindSafe(|| {
                for listener in &listeners {
                    listener.on_trim();
                }
            }));
            this.trim_in_process.store(false, Ordering::Release);
        }
    }

    // ---- Threshold Accessors ----

    /// Configured maximum direct memory budget in bytes.
    #[inline]
    pub fn max_direct_memory(&self) -> i64 {
        self.max_direct_memory
    }

    /// Direct memory threshold (bytes) above which client push is paused.
    #[inline]
    pub fn pause_push_data_threshold(&self) -> i64 {
        self.pause_push_data_threshold
    }

    /// Direct memory threshold (bytes) above which both push and replicate are paused.
    #[inline]
    pub fn pause_replicate_threshold(&self) -> i64 {
        self.pause_replicate_threshold
    }

    /// Maximum sort memory threshold in bytes (`0` disables sort-memory gating).
    #[inline]
    pub fn max_sort_memory(&self) -> i64 {
        self.max_sort_memory
    }

    /// Maximum read buffer pool budget in bytes.
    #[inline]
    pub fn read_buffer_threshold(&self) -> i64 {
        self.read_buffer_threshold
    }

    /// Target read buffer pool budget in bytes (`read_buffer_threshold * target_ratio`).
    #[inline]
    pub fn read_buffer_target(&self) -> i64 {
        self.read_buffer_target
    }

    /// Maximum memory-tier shuffle file storage budget in bytes.
    #[inline]
    pub fn memory_file_storage_threshold(&self) -> i64 {
        self.memory_file_storage_threshold
    }

    // ---- Listener & Hook Registration ----

    /// Registers a [`MemoryPressureListener`], returning its [`ListenerId`].
    ///
    /// Preserves registration order (matching Celeborn's convention where `StorageManager`
    /// registers before `ChannelsLimiter` so writers flush before channel caches trim).
    pub fn register_memory_listener(
        &self,
        listener: Arc<dyn MemoryPressureListener>,
    ) -> ListenerId {
        let id = self.next_listener_id.fetch_add(1, Ordering::Relaxed);
        self.memory_pressure_listeners.write().push((id, listener));
        id
    }

    /// Unregisters a previously registered [`MemoryPressureListener`] by [`ListenerId`].
    pub fn unregister_memory_listener(&self, id: ListenerId) -> bool {
        let mut listeners = self.memory_pressure_listeners.write();
        let before = listeners.len();
        listeners.retain(|(lid, _)| *lid != id);
        listeners.len() != before
    }

    /// Registers a [`ReadBufferTargetChangeListener`], returning its [`ListenerId`].
    pub fn add_read_buffer_target_change_listener(
        &self,
        listener: Arc<dyn ReadBufferTargetChangeListener>,
    ) -> ListenerId {
        let id = self.next_listener_id.fetch_add(1, Ordering::Relaxed);
        self.target_update_state
            .lock()
            .listeners
            .push((id, listener));
        id
    }

    /// Unregisters a [`ReadBufferTargetChangeListener`] by Arc allocation identity.
    pub fn remove_read_buffer_target_change_listener(
        &self,
        listener: &Arc<dyn ReadBufferTargetChangeListener>,
    ) -> bool {
        let target_ptr = Arc::as_ptr(listener).cast::<()>();
        let mut state = self.target_update_state.lock();
        let before = state.listeners.len();
        state
            .listeners
            .retain(|(_, l)| Arc::as_ptr(l).cast::<()>() != target_ptr);
        state.listeners.len() != before
    }

    /// Unregisters a [`ReadBufferTargetChangeListener`] by [`ListenerId`].
    pub fn remove_read_buffer_target_change_listener_by_id(&self, id: ListenerId) -> bool {
        let mut state = self.target_update_state.lock();
        let before = state.listeners.len();
        state.listeners.retain(|(lid, _)| *lid != id);
        state.listeners.len() != before
    }

    /// Installs the active map-partition counter (typically `CreditStreamManager`).
    pub fn set_active_map_partition_counter(&self, counter: Arc<dyn ActiveMapPartitionCounter>) {
        *self.active_map_partition_counter.write() = Some(counter);
    }

    /// Installs the memory-file eviction hook (typically `StorageManager`).
    pub fn set_memory_file_evictor(&self, evictor: Arc<dyn MemoryFileEvictor>) {
        *self.memory_file_evictor.write() = Some(evictor);
    }

    /// Installs an external direct/pinned memory monitor.
    pub fn set_direct_memory_monitor(&self, monitor: Arc<dyn DirectMemoryMonitor>) {
        *self.direct_memory_monitor.write() = Some(monitor);
    }

    fn snapshot_memory_listeners(&self) -> Vec<Arc<dyn MemoryPressureListener>> {
        self.memory_pressure_listeners
            .read()
            .iter()
            .map(|(_, l)| Arc::clone(l))
            .collect()
    }

    // ---- Serving State & Eviction ----

    /// Returns the last committed [`ServingState`] observed by [`switch_serving_state`](Self::switch_serving_state).
    #[inline]
    pub fn serving_state(&self) -> ServingState {
        ServingState::from_u8(self.serving_state.load(Ordering::Acquire))
    }

    /// Evaluates the current [`ServingState`] from live memory usage and hysteresis flag.
    pub fn current_serving_state(&self) -> ServingState {
        let memory_usage = self.get_memory_usage();
        // pauseReplicateThreshold > pausePushDataThreshold: pause both push and replicate.
        if memory_usage > self.pause_replicate_threshold {
            self.is_paused.store(true, Ordering::Release);
            return ServingState::PushAndReplicatePaused;
        }
        // Trigger pause only push.
        if memory_usage > self.pause_push_data_threshold {
            self.is_paused.store(true, Ordering::Release);
            return ServingState::PushPaused;
        }
        // Trigger resume when usage ratio drops below resume threshold.
        if (memory_usage as f64) / (self.max_direct_memory as f64) < self.direct_memory_resume_ratio
        {
            self.is_paused.store(false, Ordering::Release);
            return ServingState::NonePaused;
        }
        // Inside hysteresis band: remain PUSH_PAUSED if previously paused, else NONE_PAUSED.
        if self.is_paused.load(Ordering::Acquire) {
            ServingState::PushPaused
        } else {
            ServingState::NonePaused
        }
    }

    /// Evaluates whether memory-tier shuffle files should be evicted given explicit parameters.
    pub fn should_evict(
        &self,
        aggressive_memory_file_evict_enabled: bool,
        evict_ratio: f64,
    ) -> bool {
        self.serving_state() != ServingState::NonePaused
            && (aggressive_memory_file_evict_enabled
                || (self.get_memory_file_storage_counter() as f64
                    >= evict_ratio * self.memory_file_storage_threshold as f64))
    }

    /// Evaluates [`should_evict`](Self::should_evict) using this manager's configured parameters.
    pub fn should_evict_default(&self) -> bool {
        self.should_evict(self.aggressive_evict_mode_enabled, self.evict_ratio)
    }

    /// Runs one pass of the memory-file storage eviction check.
    ///
    /// When `memory_file_storage_threshold > 0` and [`should_evict_default`](Self::should_evict_default)
    /// holds, invokes the registered [`MemoryFileEvictor`] (if local/DFS storage is available) and
    /// notifies [`MemoryPressureListener::on_evict`].
    pub fn check_memory_file_eviction(&self) {
        if self.memory_file_storage_threshold <= 0 || !self.should_evict_default() {
            return;
        }
        let evictor = self.memory_file_evictor.read().clone();
        if let Some(evictor) = evictor {
            if evictor.local_or_dfs_storage_available() {
                evictor.evict_memory_files(&|| !self.is_closed() && self.should_evict_default());
            }
        }
        let listeners = self.snapshot_memory_listeners();
        for listener in &listeners {
            listener.on_evict();
        }
    }

    /// Executes one state-machine step: updates [`serving_state`](Self::serving_state), notifies
    /// listeners of pause/resume/trim actions, tracks pause duration metrics, and applies
    /// pinned-memory resume rules.
    pub fn switch_serving_state(&self) {
        // Compute actions under `state_machine` lock, then invoke listeners after releasing it
        // so listeners can safely query `MemoryManager` without risk of deadlock.
        let mut resume_push_action = false;
        let mut resume_replicate_action = false;
        let mut pause_push_action = false;
        let mut pause_replicate_action = false;
        let mut should_trim = false;

        {
            let mut sm = self.state_machine.lock();
            let last_state = self.serving_state();
            let current_state = self.current_serving_state();
            self.serving_state
                .store(current_state as u8, Ordering::Release);

            if current_state != last_state {
                info!(
                    "Serving state transformed from {} to {}",
                    last_state, current_state
                );
            }

            match current_state {
                ServingState::PushPaused => {
                    if last_state == ServingState::PushAndReplicatePaused {
                        resume_replicate_action = true;
                    }
                    let pinned_resume =
                        self.try_resume_by_pinned_memory_locked(&mut sm, current_state, last_state);
                    match pinned_resume {
                        PinnedResumeOutcome::Triggered => {
                            resume_push_action = true;
                        }
                        PinnedResumeOutcome::Keeping => {}
                        PinnedResumeOutcome::NotResumed => {
                            self.pause_push_data_counter.fetch_add(1, Ordering::Relaxed);
                            if last_state == ServingState::PushAndReplicatePaused {
                                self.append_pause_spent_time_locked(&mut sm, last_state);
                            } else {
                                if current_state != last_state || sm.pause_push_data_start_time < 0
                                {
                                    sm.pause_push_data_start_time = (self.clock)();
                                    info!("Trigger action: PAUSE PUSH");
                                }
                                sm.resuming_by_pinned_memory = false;
                                pause_push_action = true;
                                sm.trim_counter += 1;
                                if sm.trim_counter >= self.force_append_pause_spent_time_threshold {
                                    debug!(
                                        "Trigger action: TRIM for {} times, force to append pause spent time.",
                                        sm.trim_counter
                                    );
                                    self.append_pause_spent_time_locked(&mut sm, current_state);
                                }
                            }
                        }
                    }
                    should_trim = true;
                }
                ServingState::PushAndReplicatePaused => {
                    let pinned_resume =
                        self.try_resume_by_pinned_memory_locked(&mut sm, current_state, last_state);
                    match pinned_resume {
                        PinnedResumeOutcome::Triggered => {
                            resume_replicate_action = true;
                            resume_push_action = true;
                        }
                        PinnedResumeOutcome::Keeping => {}
                        PinnedResumeOutcome::NotResumed => {
                            self.pause_push_data_and_replicate_counter
                                .fetch_add(1, Ordering::Relaxed);
                            if current_state != last_state
                                || sm.pause_push_data_and_replicate_start_time < 0
                            {
                                let now = (self.clock)();
                                sm.pause_push_data_and_replicate_start_time = now;
                                info!("Trigger action: PAUSE PUSH and REPLICATE");
                                if last_state == ServingState::NonePaused
                                    || sm.pause_push_data_start_time < 0
                                {
                                    sm.pause_push_data_start_time = now;
                                }
                            }
                            sm.resuming_by_pinned_memory = false;
                            pause_push_action = true;
                            pause_replicate_action = true;
                            sm.trim_counter += 1;
                            if sm.trim_counter >= self.force_append_pause_spent_time_threshold {
                                debug!(
                                    "Trigger action: TRIM for {} times, force to append pause spent time.",
                                    sm.trim_counter
                                );
                                self.append_pause_spent_time_locked(&mut sm, current_state);
                            }
                        }
                    }
                    should_trim = true;
                }
                ServingState::NonePaused => {
                    sm.resuming_by_pinned_memory = false;
                    if last_state == ServingState::PushAndReplicatePaused {
                        resume_replicate_action = true;
                        resume_push_action = true;
                        self.append_pause_spent_time_locked(&mut sm, last_state);
                        sm.pause_push_data_start_time = -1;
                        sm.pause_push_data_and_replicate_start_time = -1;
                    } else if last_state == ServingState::PushPaused {
                        resume_push_action = true;
                        self.append_pause_spent_time_locked(&mut sm, last_state);
                        sm.pause_push_data_start_time = -1;
                    }
                }
            }
        }

        let listeners = self.snapshot_memory_listeners();
        if resume_replicate_action {
            info!("Trigger action: RESUME REPLICATE");
            for listener in &listeners {
                listener.on_resume(TransportModuleConstants::REPLICATE_MODULE);
            }
        }
        if resume_push_action {
            info!("Trigger action: RESUME PUSH");
            for listener in &listeners {
                listener.on_resume(TransportModuleConstants::PUSH_MODULE);
            }
        }
        if pause_push_action {
            for listener in &listeners {
                listener.on_pause(TransportModuleConstants::PUSH_MODULE);
            }
        }
        if pause_replicate_action {
            for listener in &listeners {
                listener.on_pause(TransportModuleConstants::REPLICATE_MODULE);
            }
        }
        if should_trim {
            debug!("Trigger action: TRIM");
            self.trim_all_listeners();
        }
    }

    fn append_pause_spent_time_locked(&self, sm: &mut StateMachineState, state: ServingState) {
        let next_pause_start_time = (self.clock)();
        if sm.pause_push_data_start_time >= 0 {
            let delta = next_pause_start_time.saturating_sub(sm.pause_push_data_start_time);
            if delta > 0 {
                self.pause_push_data_time
                    .fetch_add(delta, Ordering::Relaxed);
            }
            sm.pause_push_data_start_time = next_pause_start_time;
        }
        if state == ServingState::PushAndReplicatePaused
            && sm.pause_push_data_and_replicate_start_time >= 0
        {
            let delta =
                next_pause_start_time.saturating_sub(sm.pause_push_data_and_replicate_start_time);
            if delta > 0 {
                self.pause_push_data_and_replicate_time
                    .fetch_add(delta, Ordering::Relaxed);
            }
            sm.pause_push_data_and_replicate_start_time = next_pause_start_time;
        }
        sm.trim_counter = 0;
    }

    fn try_resume_by_pinned_memory_locked(
        &self,
        sm: &mut StateMachineState,
        current_state: ServingState,
        last_state: ServingState,
    ) -> PinnedResumeOutcome {
        if !self.pinned_memory_check_enabled {
            return PinnedResumeOutcome::NotResumed;
        }
        let current_time = (self.clock)();
        let pinned_ratio = self.get_pinned_memory() as f64 / self.max_direct_memory as f64;
        let interval_elapsed = match sm.pinned_memory_last_check_time {
            None => true,
            Some(last) => current_time.saturating_sub(last) >= self.pinned_memory_check_interval,
        };

        if interval_elapsed {
            if pinned_ratio < self.pinned_memory_resume_ratio {
                sm.pinned_memory_last_check_time = Some(current_time);
                sm.resuming_by_pinned_memory = true;
                info!(
                    "Serving State is {}, but resume by lower pinned memory {}",
                    current_state,
                    self.get_netty_pinned_direct_memory()
                );
                return PinnedResumeOutcome::Triggered;
            }
        } else if let Some(last) = sm.pinned_memory_last_check_time {
            if sm.resuming_by_pinned_memory
                && last_state != ServingState::NonePaused
                && current_time.saturating_sub(last) < self.worker_pinned_memory_resume_keep_time
                && pinned_ratio < self.pinned_memory_resume_ratio
            {
                info!(
                    "currentState: {}, keep resume for {}ms after last resumeByPinnedMemory",
                    current_state,
                    current_time.saturating_sub(last)
                );
                return PinnedResumeOutcome::Keeping;
            }
        }
        PinnedResumeOutcome::NotResumed
    }

    /// Triggers [`MemoryPressureListener::on_trim`] on all registered listeners, deduplicated so
    /// overlapping trims cannot run concurrently.
    ///
    /// When background tasks are enabled, dispatches asynchronously to the dedicated actor thread;
    /// when background tasks are disabled (e.g. deterministic unit tests), executes inline.
    pub fn trim_all_listeners(&self) {
        if self
            .trim_in_process
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }

        if self.background_tasks_enabled && !self.closed.load(Ordering::Acquire) {
            let mut state = self.trim_mu.lock();
            if state.stopped {
                self.trim_in_process.store(false, Ordering::Release);
                return;
            }
            state.pending = true;
            self.trim_cv.notify_one();
        } else {
            let listeners = self.snapshot_memory_listeners();
            let _ = catch_unwind(AssertUnwindSafe(|| {
                for listener in &listeners {
                    listener.on_trim();
                }
            }));
            self.trim_in_process.store(false, Ordering::Release);
        }
    }

    /// Recomputes per-partition read-buffer memory target from `active_map_partition_count` and
    /// notifies registered [`ReadBufferTargetChangeListener`]s when the delta exceeds
    /// `read_buffer_target_notify_threshold`.
    pub fn update_read_buffer_target(&self) {
        let Some(counter) = self.active_map_partition_counter.read().clone() else {
            return;
        };
        let map_partition_data_count = counter.active_map_partition_count();
        if map_partition_data_count == 0 {
            return;
        }
        let current_target =
            (self.read_buffer_target as f64 / map_partition_data_count as f64).ceil() as i64;

        let listeners_to_notify = {
            let mut state = self.target_update_state.lock();
            if (state.last_notified_target - current_target).abs()
                > self.read_buffer_target_notify_threshold
            {
                debug!(
                    "read buffer target changed {} -> {} active map partition count {}",
                    state.last_notified_target, current_target, map_partition_data_count
                );
                state.last_notified_target = current_target;
                state
                    .listeners
                    .iter()
                    .map(|(_, l)| Arc::clone(l))
                    .collect::<Vec<_>>()
            } else {
                Vec::new()
            }
        };

        for listener in listeners_to_notify {
            listener.on_change(current_target);
        }
    }

    // ---- Sort Memory ----

    /// Reserves `file_len` bytes against the partition-sorter memory counter.
    pub fn reserve_sort_memory(&self, file_len: i64) {
        if file_len > 0 {
            self.sort_memory_counter
                .fetch_add(file_len, Ordering::Relaxed);
        }
    }

    /// Returns `true` when the partition sorter is allowed to start a new sort task.
    pub fn sort_memory_ready(&self) -> bool {
        self.max_sort_memory == 0
            || (self.serving_state() != ServingState::PushAndReplicatePaused
                && self.sort_memory_counter.load(Ordering::Relaxed) < self.max_sort_memory)
    }

    /// Releases `size` bytes from the partition-sorter memory counter (clamped to `>= 0`).
    pub fn release_sort_memory(&self, size: i64) {
        if size > 0 {
            decrement_atomic_clamped(&self.sort_memory_counter, size);
        }
    }

    /// Current reserved sort memory in bytes.
    #[inline]
    pub fn get_sort_memory_counter(&self) -> i64 {
        self.sort_memory_counter.load(Ordering::Relaxed)
    }

    // ---- Disk Buffer ----

    /// Increments the disk-flusher buffer counter by `size` bytes.
    pub fn increment_disk_buffer(&self, size: i64) {
        if size > 0 {
            self.disk_buffer_counter.fetch_add(size, Ordering::Relaxed);
        }
    }

    /// Decrements the disk-flusher buffer counter by `size` bytes (clamped to `>= 0`).
    pub fn release_disk_buffer(&self, size: i64) {
        if size > 0 {
            decrement_atomic_clamped(&self.disk_buffer_counter, size);
        }
    }

    /// Current buffered disk-flush memory in bytes.
    #[inline]
    pub fn get_disk_buffer_counter(&self) -> i64 {
        self.disk_buffer_counter.load(Ordering::Relaxed)
    }

    // ---- Memory File Storage ----

    /// Increments the in-memory shuffle file storage counter by `bytes`.
    pub fn increment_memory_file_storage(&self, bytes: i64) {
        if bytes > 0 {
            self.memory_file_storage_counter
                .fetch_add(bytes, Ordering::Relaxed);
        }
    }

    /// Decrements the in-memory shuffle file storage counter by `bytes` (clamped to `>= 0`).
    pub fn release_memory_file_storage(&self, bytes: i64) {
        if bytes > 0 {
            decrement_atomic_clamped(&self.memory_file_storage_counter, bytes);
        }
    }

    /// Current bytes held in memory-tier shuffle file storage.
    #[inline]
    pub fn get_memory_file_storage_counter(&self) -> i64 {
        self.memory_file_storage_counter.load(Ordering::Relaxed)
    }

    /// Returns `true` if memory-tier shuffle file storage is below its configured threshold.
    #[inline]
    pub fn memory_file_storage_available(&self) -> bool {
        self.get_memory_file_storage_counter() < self.memory_file_storage_threshold
    }

    // ---- External / Direct / Pinned Memory Accounting ----

    /// Adds `bytes` of external (e.g. transport/network) direct buffer allocation.
    pub fn add_direct_memory(&self, bytes: i64) {
        if bytes > 0 {
            self.external_direct_memory_counter
                .fetch_add(bytes, Ordering::Relaxed);
        }
    }

    /// Releases `bytes` of external direct buffer allocation (clamped to `>= 0`).
    pub fn release_direct_memory(&self, bytes: i64) {
        if bytes > 0 {
            decrement_atomic_clamped(&self.external_direct_memory_counter, bytes);
        }
    }

    fn tracked_buffer_memory(&self) -> i64 {
        self.disk_buffer_counter
            .load(Ordering::Relaxed)
            .saturating_add(self.memory_file_storage_counter.load(Ordering::Relaxed))
            .saturating_add(self.read_buffer_counter.load(Ordering::Relaxed))
            .saturating_add(self.external_direct_memory_counter.load(Ordering::Relaxed))
            .max(0)
    }

    /// Current direct buffer memory usage (storage buffers + external direct memory monitor).
    pub fn get_netty_used_direct_memory(&self) -> i64 {
        let external = self
            .direct_memory_monitor
            .read()
            .as_ref()
            .map_or(0, |m| m.used_direct_memory().max(0));
        self.tracked_buffer_memory().saturating_add(external)
    }

    /// Current pinned (actively in-use) direct memory (storage buffers + external pinned monitor).
    pub fn get_netty_pinned_direct_memory(&self) -> i64 {
        let external = self
            .direct_memory_monitor
            .read()
            .as_ref()
            .map_or(0, |m| m.pinned_direct_memory().max(0));
        self.tracked_buffer_memory().saturating_add(external)
    }

    /// Total worker direct + sort memory usage (`get_netty_used_direct_memory() + sort_memory`).
    pub fn get_memory_usage(&self) -> i64 {
        self.get_netty_used_direct_memory()
            .saturating_add(self.sort_memory_counter.load(Ordering::Relaxed))
    }

    /// Total worker pinned + sort memory usage (`get_netty_pinned_direct_memory() + sort_memory`).
    pub fn get_pinned_memory(&self) -> i64 {
        self.get_netty_pinned_direct_memory()
            .saturating_add(self.sort_memory_counter.load(Ordering::Relaxed))
    }

    /// Ratio of total worker memory usage to `max_direct_memory`.
    pub fn worker_memory_usage_ratio(&self) -> f64 {
        self.get_memory_usage() as f64 / self.max_direct_memory as f64
    }

    // ---- Read Buffer Pool Coordination ----

    /// Submits a [`ReadBufferRequest`] to the internal [`ReadBufferDispatcher`].
    pub fn request_read_buffers(&self, request: ReadBufferRequest) {
        let dispatcher = self.read_buffer_dispatcher.read().clone();
        match dispatcher {
            Some(d) => d.add_buffer_request(request),
            None => request
                .listener()
                .notify_buffers(Err(MemoryError::DispatcherUnavailable)),
        }
    }

    /// Recycles a read buffer through the internal [`ReadBufferDispatcher`].
    pub fn recycle_read_buffer(&self, read_buf: BytesMut) {
        let dispatcher = self.read_buffer_dispatcher.read().clone();
        match dispatcher {
            Some(d) => d.recycle(read_buf),
            None => {
                let cap = read_buf.capacity() as i64;
                drop(read_buf);
                self.change_read_buffer_counter(-cap);
            }
        }
    }

    /// Adjusts `read_buffer_counter` by `delta` (clamping to `>= 0` on negative deltas).
    pub fn change_read_buffer_counter(&self, delta: i64) {
        if delta >= 0 {
            self.read_buffer_counter.fetch_add(delta, Ordering::Relaxed);
        } else {
            decrement_atomic_clamped(&self.read_buffer_counter, delta.saturating_neg());
        }
    }

    /// Current read buffer bytes allocated.
    #[inline]
    pub fn get_read_buffer_counter(&self) -> i64 {
        self.read_buffer_counter.load(Ordering::Relaxed)
    }

    /// Returns `true` if `read_buffer_counter + required_bytes < read_buffer_threshold`.
    #[inline]
    pub fn read_buffer_available(&self, required_bytes: usize) -> bool {
        let req = i64::try_from(required_bytes).unwrap_or(i64::MAX);
        self.read_buffer_counter
            .load(Ordering::Relaxed)
            .saturating_add(req)
            < self.read_buffer_threshold
    }

    /// Remaining read buffer bytes available before reaching `read_buffer_threshold`.
    #[inline]
    pub fn available_read_buffer(&self) -> i64 {
        (self.read_buffer_threshold - self.read_buffer_counter.load(Ordering::Relaxed)).max(0)
    }

    /// Ratio of allocated read buffer bytes to `read_buffer_threshold` (`0.0` when threshold is `0`).
    #[inline]
    pub fn read_buffer_usage_ratio(&self) -> f64 {
        if self.read_buffer_threshold <= 0 {
            0.0
        } else {
            self.read_buffer_counter.load(Ordering::Relaxed) as f64
                / self.read_buffer_threshold as f64
        }
    }

    /// Number of currently allocated (unrecycled) read buffers in [`ReadBufferDispatcher`].
    pub fn get_allocated_read_buffers(&self) -> i64 {
        self.read_buffer_dispatcher
            .read()
            .as_ref()
            .map_or(0, |d| d.get_allocated_read_buffers())
    }

    /// Number of pending requests queued in [`ReadBufferDispatcher`].
    pub fn dispatch_requests_length(&self) -> usize {
        self.read_buffer_dispatcher
            .read()
            .as_ref()
            .map_or(0, |d| d.requests_length())
    }

    // ---- Pause Metrics ----

    /// Number of state-check ticks spent in `PUSH_PAUSED`.
    #[inline]
    pub fn get_pause_push_data_counter(&self) -> i64 {
        self.pause_push_data_counter.load(Ordering::Relaxed)
    }

    /// Number of state-check ticks spent in `PUSH_AND_REPLICATE_PAUSED`.
    #[inline]
    pub fn get_pause_push_data_and_replicate_counter(&self) -> i64 {
        self.pause_push_data_and_replicate_counter
            .load(Ordering::Relaxed)
    }

    /// Cumulative milliseconds spent with push paused.
    #[inline]
    pub fn get_pause_push_data_time(&self) -> i64 {
        self.pause_push_data_time.load(Ordering::Relaxed)
    }

    /// Cumulative milliseconds spent with both push and replicate paused.
    #[inline]
    pub fn get_pause_push_data_and_replicate_time(&self) -> i64 {
        self.pause_push_data_and_replicate_time
            .load(Ordering::Relaxed)
    }

    /// Returns `1` if `current_serving_state() == ServingState::PushPaused`, else `0`.
    pub fn get_push_paused_status(&self) -> i32 {
        i32::from(self.current_serving_state() == ServingState::PushPaused)
    }

    /// Returns `1` if `current_serving_state() == ServingState::PushAndReplicatePaused`, else `0`.
    pub fn get_push_and_replicate_paused_status(&self) -> i32 {
        i32::from(self.current_serving_state() == ServingState::PushAndReplicatePaused)
    }

    // ---- Metrics Registration ----

    /// Registers all 16 Celeborn `WorkerSource` memory gauges backed by `Weak<MemoryManager>`.
    pub fn register_metrics(self: &Arc<Self>, source: &AbstractSource) {
        let w = Arc::downgrade(self);
        source.add_gauge(WorkerSource::SORT_MEMORY, move || {
            w.upgrade().map_or(0_i64, |m| m.get_sort_memory_counter())
        });
        let w = Arc::downgrade(self);
        source.add_gauge(WorkerSource::DISK_BUFFER, move || {
            w.upgrade().map_or(0_i64, |m| m.get_disk_buffer_counter())
        });
        let w = Arc::downgrade(self);
        source.add_gauge(WorkerSource::NETTY_MEMORY, move || {
            w.upgrade()
                .map_or(0_i64, |m| m.get_netty_used_direct_memory())
        });
        let w = Arc::downgrade(self);
        source.add_gauge(WorkerSource::BUFFER_STREAM_READ_BUFFER, move || {
            w.upgrade().map_or(0_i64, |m| m.get_read_buffer_counter())
        });
        let w = Arc::downgrade(self);
        source.add_gauge(
            WorkerSource::READ_BUFFER_DISPATCHER_REQUESTS_LENGTH,
            move || {
                w.upgrade()
                    .map_or(0_i64, |m| m.dispatch_requests_length() as i64)
            },
        );
        let w = Arc::downgrade(self);
        source.add_gauge(WorkerSource::READ_BUFFER_ALLOCATED_COUNT, move || {
            w.upgrade()
                .map_or(0_i64, |m| m.get_allocated_read_buffers())
        });
        let w = Arc::downgrade(self);
        source.add_gauge(WorkerSource::AVAILABLE_READ_BUFFER, move || {
            w.upgrade().map_or(0_i64, |m| m.available_read_buffer())
        });
        let w = Arc::downgrade(self);
        source.add_gauge(WorkerSource::READ_BUFFER_USAGE_RATIO, move || {
            w.upgrade().map_or(0.0_f64, |m| m.read_buffer_usage_ratio())
        });
        let w = Arc::downgrade(self);
        source.add_gauge(WorkerSource::MEMORY_FILE_STORAGE_SIZE, move || {
            w.upgrade()
                .map_or(0_i64, |m| m.get_memory_file_storage_counter())
        });
        let w = Arc::downgrade(self);
        source.add_gauge(WorkerSource::DIRECT_MEMORY_USAGE_RATIO, move || {
            w.upgrade()
                .map_or(0.0_f64, |m| m.worker_memory_usage_ratio())
        });
        let w = Arc::downgrade(self);
        source.add_gauge(WorkerSource::PAUSE_PUSH_DATA_TIME, move || {
            w.upgrade().map_or(0_i64, |m| m.get_pause_push_data_time())
        });
        let w = Arc::downgrade(self);
        source.add_gauge(
            WorkerSource::PAUSE_PUSH_DATA_AND_REPLICATE_TIME,
            move || {
                w.upgrade()
                    .map_or(0_i64, |m| m.get_pause_push_data_and_replicate_time())
            },
        );
        let w = Arc::downgrade(self);
        source.add_gauge(WorkerSource::PAUSE_PUSH_DATA_STATUS, move || {
            w.upgrade()
                .map_or(0_i64, |m| i64::from(m.get_push_paused_status()))
        });
        let w = Arc::downgrade(self);
        source.add_gauge(
            WorkerSource::PAUSE_PUSH_DATA_AND_REPLICATE_STATUS,
            move || {
                w.upgrade().map_or(0_i64, |m| {
                    i64::from(m.get_push_and_replicate_paused_status())
                })
            },
        );
        let w = Arc::downgrade(self);
        source.add_gauge(WorkerSource::PAUSE_PUSH_DATA_COUNT, move || {
            w.upgrade()
                .map_or(0_i64, |m| m.get_pause_push_data_counter())
        });
        let w = Arc::downgrade(self);
        source.add_gauge(
            WorkerSource::PAUSE_PUSH_DATA_AND_REPLICATE_COUNT,
            move || {
                w.upgrade()
                    .map_or(0_i64, |m| m.get_pause_push_data_and_replicate_counter())
            },
        );
    }

    // ---- Lifecycle ----

    /// Returns `true` if [`close`](Self::close) has been called.
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Shuts down background threads, closes [`ReadBufferDispatcher`], and clears all listeners.
    pub fn close(&self) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }

        {
            let mut stopped = self.monitor_mu.lock();
            *stopped = true;
            self.monitor_cv.notify_all();
        }
        {
            let mut state = self.trim_mu.lock();
            state.stopped = true;
            self.trim_cv.notify_all();
        }

        let (monitor_handle, action_handle, evict_handle) = {
            let mut bg = self.bg_threads.lock();
            bg.stopped = true;
            (
                bg.monitor_handle.take(),
                bg.action_handle.take(),
                bg.evict_handle.take(),
            )
        };
        let current_tid = thread::current().id();
        if let Some(h) = monitor_handle {
            if h.thread().id() != current_tid {
                let _ = h.join();
            }
        }
        if let Some(h) = action_handle {
            if h.thread().id() != current_tid {
                let _ = h.join();
            }
        }
        if let Some(h) = evict_handle {
            if h.thread().id() != current_tid {
                let _ = h.join();
            }
        }

        self.memory_pressure_listeners.write().clear();
        self.target_update_state.lock().listeners.clear();
        *self.memory_file_evictor.write() = None;
        *self.active_map_partition_counter.write() = None;

        let dispatcher = self.read_buffer_dispatcher.read().clone();
        if let Some(d) = dispatcher {
            d.close();
        }
    }
}

impl Drop for MemoryManager {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::Release);
        *self.monitor_mu.get_mut() = true;
        self.monitor_cv.notify_all();
        self.trim_mu.get_mut().stopped = true;
        self.trim_cv.notify_all();
        if let Some(d) = self.read_buffer_dispatcher.get_mut().as_ref() {
            d.close();
        }
    }
}

impl fmt::Debug for MemoryManager {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryManager")
            .field("max_direct_memory", &self.max_direct_memory)
            .field("serving_state", &self.serving_state())
            .field("memory_usage", &self.get_memory_usage())
            .field("sort_memory", &self.get_sort_memory_counter())
            .field("disk_buffer", &self.get_disk_buffer_counter())
            .field("read_buffer", &self.get_read_buffer_counter())
            .field(
                "memory_file_storage",
                &self.get_memory_file_storage_counter(),
            )
            .field("closed", &self.is_closed())
            .finish()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PinnedResumeOutcome {
    Triggered,
    Keeping,
    NotResumed,
}

// ---------------------------------------------------------------------------
// Internal Helpers
// ---------------------------------------------------------------------------

fn system_time_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

fn validate_ratio(name: &str, value: f64) -> MemoryResult<()> {
    if !value.is_finite() || !(0.0..=1.0).contains(&value) {
        return Err(MemoryError::InvalidConfig(format!(
            "{name} must be finite and in [0.0, 1.0], got {value}"
        )));
    }
    Ok(())
}

fn resolve_max_direct_memory(conf: &CelebornConf, explicit: Option<i64>) -> MemoryResult<i64> {
    resolve_max_direct_memory_with_env(conf, explicit, |k| std::env::var(k).ok())
}

fn resolve_max_direct_memory_with_env<F>(
    conf: &CelebornConf,
    explicit: Option<i64>,
    getenv: F,
) -> MemoryResult<i64>
where
    F: Fn(&str) -> Option<String>,
{
    if let Some(v) = explicit {
        return Ok(v);
    }
    for key in WORKER_DIRECT_MEMORY_CONF_KEYS {
        if let Some(raw) = conf.get_option(key) {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                return JavaUtils::byte_string_as_bytes(trimmed).map_err(MemoryError::Conf);
            }
        }
    }
    for env_key in WORKER_DIRECT_MEMORY_SIZE_ENVS {
        if let Some(raw) = getenv(env_key) {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                return JavaUtils::byte_string_as_bytes(trimmed).map_err(MemoryError::Conf);
            }
        }
    }
    for env_key in WORKER_DIRECT_MEMORY_JAVA_OPTS_ENVS {
        if let Some(raw) = getenv(env_key) {
            if let Some(bytes) = parse_max_direct_memory_from_java_opts(&raw)? {
                return Ok(bytes);
            }
        }
    }
    Ok(DEFAULT_MAX_DIRECT_MEMORY)
}

fn parse_max_direct_memory_from_java_opts(opts: &str) -> MemoryResult<Option<i64>> {
    const PREFIX: &str = "-xx:maxdirectmemorysize=";
    let mut resolved: Option<i64> = None;
    for raw_token in opts.split_whitespace() {
        let token = raw_token.trim_matches(|c| c == '"' || c == '\'');
        if token.len() > PREFIX.len() && token[..PREFIX.len()].eq_ignore_ascii_case(PREFIX) {
            let size_str = token[PREFIX.len()..].trim();
            if size_str.is_empty() {
                continue;
            }
            let bytes = JavaUtils::byte_string_as_bytes(size_str).map_err(MemoryError::Conf)?;
            if bytes > 0 {
                resolved = Some(bytes);
            }
        }
    }
    Ok(resolved)
}

fn decrement_atomic_clamped(counter: &AtomicI64, delta: i64) {
    let mut cur = counter.load(Ordering::Relaxed);
    loop {
        let next = cur.saturating_sub(delta).max(0);
        match counter.compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break,
            Err(observed) => cur = observed,
        }
    }
}

fn decrement_usize_clamped(counter: &AtomicUsize, delta: usize) {
    let mut cur = counter.load(Ordering::SeqCst);
    loop {
        let next = cur.saturating_sub(delta);
        match counter.compare_exchange_weak(cur, next, Ordering::SeqCst, Ordering::SeqCst) {
            Ok(_) => break,
            Err(observed) => cur = observed,
        }
    }
}

// ---------------------------------------------------------------------------
// Unit Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::sources::AtomicPooledAllocatorMetrics;
    use std::sync::mpsc;

    #[derive(Default)]
    struct RecordingPressureListener {
        events: Mutex<Vec<String>>,
        trim_count: AtomicUsize,
        evict_count: AtomicUsize,
    }

    impl RecordingPressureListener {
        fn take_events(&self) -> Vec<String> {
            std::mem::take(&mut *self.events.lock())
        }
    }

    impl MemoryPressureListener for RecordingPressureListener {
        fn on_pause(&self, module_name: &str) {
            self.events.lock().push(format!("pause:{module_name}"));
        }

        fn on_resume(&self, module_name: &str) {
            self.events.lock().push(format!("resume:{module_name}"));
        }

        fn on_trim(&self) {
            self.trim_count.fetch_add(1, Ordering::SeqCst);
            self.events.lock().push("trim".to_string());
        }

        fn on_evict(&self) {
            self.evict_count.fetch_add(1, Ordering::SeqCst);
            self.events.lock().push("evict".to_string());
        }
    }

    fn set_conf(conf: &CelebornConf, k: &str, v: &str) {
        conf.set(k, v).unwrap();
    }

    fn test_conf() -> CelebornConf {
        let conf = CelebornConf::new();
        set_conf(
            &conf,
            "celeborn.worker.directMemoryRatioToPauseReceive",
            "0.85",
        );
        set_conf(
            &conf,
            "celeborn.worker.directMemoryRatioToPauseReplicate",
            "0.95",
        );
        set_conf(&conf, "celeborn.worker.directMemoryRatioToResume", "0.70");
        set_conf(&conf, "celeborn.worker.pinnedMemoryRatioToResume", "0.30");
        set_conf(
            &conf,
            "celeborn.worker.directMemoryRatioForReadBuffer",
            "0.35",
        );
        set_conf(
            &conf,
            "celeborn.worker.directMemoryRatioForMemoryFileStorage",
            "0.20",
        );
        set_conf(&conf, "celeborn.worker.readBuffer.allocationWait", "5ms");
        set_conf(&conf, "celeborn.worker.readBuffer.processTimeout", "200ms");
        set_conf(
            &conf,
            "celeborn.worker.monitor.pinnedMemory.check.interval",
            "10s",
        );
        set_conf(
            &conf,
            "celeborn.worker.monitor.pinnedMemory.resumeKeepTime",
            "1s",
        );
        conf
    }

    #[test]
    fn test_config_validation_rejects_invalid_ratios_and_limits() {
        let conf = test_conf();
        // max_direct_memory <= 0
        let err = MemoryManager::with_options(
            &conf,
            MemoryManagerOptions {
                max_direct_memory: Some(0),
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(matches!(err, MemoryError::InvalidConfig(_)));

        // pauseReplicate <= pauseReceive
        let bad = test_conf();
        set_conf(
            &bad,
            "celeborn.worker.directMemoryRatioToPauseReplicate",
            "0.85",
        );
        assert!(matches!(
            MemoryManager::with_options(
                &bad,
                MemoryManagerOptions {
                    max_direct_memory: Some(1000),
                    start_background_tasks: false,
                    ..Default::default()
                }
            ),
            Err(MemoryError::InvalidConfig(_))
        ));

        // pauseReceive <= resume
        let bad = test_conf();
        set_conf(&bad, "celeborn.worker.directMemoryRatioToResume", "0.85");
        assert!(matches!(
            MemoryManager::with_options(
                &bad,
                MemoryManagerOptions {
                    max_direct_memory: Some(1000),
                    start_background_tasks: false,
                    ..Default::default()
                }
            ),
            Err(MemoryError::InvalidConfig(_))
        ));

        // resume <= readBuffer + memoryFileStorage when memoryFileStorage > 0
        let bad = test_conf();
        set_conf(
            &bad,
            "celeborn.worker.directMemoryRatioForReadBuffer",
            "0.40",
        );
        set_conf(
            &bad,
            "celeborn.worker.directMemoryRatioForMemoryFileStorage",
            "0.30",
        );
        assert!(matches!(
            MemoryManager::with_options(
                &bad,
                MemoryManagerOptions {
                    max_direct_memory: Some(1000),
                    start_background_tasks: false,
                    ..Default::default()
                }
            ),
            Err(MemoryError::InvalidConfig(_))
        ));
    }

    #[test]
    fn test_serving_state_transitions_hysteresis_and_pause_time() {
        let now = Arc::new(AtomicI64::new(10_000));
        let clock_now = Arc::clone(&now);
        let conf = test_conf();
        set_conf(
            &conf,
            "celeborn.metrics.worker.pauseSpentTime.forceAppend.threshold",
            "3",
        );

        let mm = MemoryManager::with_options(
            &conf,
            MemoryManagerOptions {
                max_direct_memory: Some(1000),
                start_background_tasks: false,
                clock: Some(Arc::new(move || clock_now.load(Ordering::Relaxed))),
                ..Default::default()
            },
        )
        .unwrap();
        let listener = Arc::new(RecordingPressureListener::default());
        mm.register_memory_listener(Arc::clone(&listener) as Arc<dyn MemoryPressureListener>);

        assert_eq!(mm.serving_state(), ServingState::NonePaused);
        assert_eq!(mm.get_push_paused_status(), 0);
        assert_eq!(mm.get_push_and_replicate_paused_status(), 0);

        // 800 <= 850 (not paused)
        mm.increment_disk_buffer(800);
        mm.switch_serving_state();
        assert_eq!(mm.serving_state(), ServingState::NonePaused);
        assert!(listener.take_events().is_empty());

        // 860 > 850 -> PUSH_PAUSED
        mm.increment_disk_buffer(60);
        mm.switch_serving_state();
        assert_eq!(mm.serving_state(), ServingState::PushPaused);
        assert_eq!(mm.get_push_paused_status(), 1);
        assert_eq!(mm.get_pause_push_data_counter(), 1);
        assert_eq!(listener.take_events(), vec!["pause:push", "trim"]);

        // Drop into hysteresis band [700, 850]: stays PUSH_PAUSED
        mm.release_disk_buffer(100); // 760
        now.store(10_500, Ordering::Relaxed);
        mm.switch_serving_state();
        assert_eq!(mm.serving_state(), ServingState::PushPaused);
        assert_eq!(mm.get_pause_push_data_counter(), 2);
        assert_eq!(listener.take_events(), vec!["pause:push", "trim"]);

        // Third trim triggers force-append of pause spent time (10_500 + 200 - 10_000 = 700ms)
        now.store(10_700, Ordering::Relaxed);
        mm.switch_serving_state();
        assert_eq!(mm.get_pause_push_data_time(), 700);
        assert_eq!(listener.take_events(), vec!["pause:push", "trim"]);

        // Jump above 950 -> PUSH_AND_REPLICATE_PAUSED
        mm.increment_disk_buffer(200); // 960
        now.store(11_000, Ordering::Relaxed);
        mm.switch_serving_state();
        assert_eq!(mm.serving_state(), ServingState::PushAndReplicatePaused);
        assert_eq!(mm.get_push_and_replicate_paused_status(), 1);
        assert_eq!(mm.get_pause_push_data_and_replicate_counter(), 1);
        assert_eq!(
            listener.take_events(),
            vec!["pause:push", "pause:replicate", "trim"]
        );
        // Sort memory must report not ready while PUSH_AND_REPLICATE_PAUSED
        assert!(!mm.sort_memory_ready());

        // Drop to 800 -> PUSH_PAUSED (resumes replicate and appends pause time)
        mm.release_disk_buffer(160); // 800
        now.store(11_400, Ordering::Relaxed);
        mm.switch_serving_state();
        assert_eq!(mm.serving_state(), ServingState::PushPaused);
        assert_eq!(listener.take_events(), vec!["resume:replicate", "trim"]);
        assert_eq!(mm.get_pause_push_data_and_replicate_time(), 400);
        assert_eq!(mm.get_pause_push_data_time(), 1400);

        // Drop below 700 -> NONE_PAUSED (resumes push and appends remaining pause time)
        mm.release_disk_buffer(200); // 600
        now.store(11_900, Ordering::Relaxed);
        mm.switch_serving_state();
        assert_eq!(mm.serving_state(), ServingState::NonePaused);
        assert_eq!(listener.take_events(), vec!["resume:push"]);
        assert_eq!(mm.get_pause_push_data_time(), 1900);
        assert!(mm.sort_memory_ready());

        mm.close();
    }

    #[test]
    fn test_pinned_memory_resume_and_keep_time_window() {
        let now = Arc::new(AtomicI64::new(50_000));
        let clock_now = Arc::clone(&now);
        let monitor = Arc::new(AtomicDirectMemoryMonitor::new());
        let conf = test_conf();

        let mm = MemoryManager::with_options(
            &conf,
            MemoryManagerOptions {
                max_direct_memory: Some(1000),
                start_background_tasks: false,
                direct_memory_monitor: Some(Arc::clone(&monitor) as Arc<dyn DirectMemoryMonitor>),
                clock: Some(Arc::new(move || clock_now.load(Ordering::Relaxed))),
                ..Default::default()
            },
        )
        .unwrap();
        let listener = Arc::new(RecordingPressureListener::default());
        mm.register_memory_listener(Arc::clone(&listener) as Arc<dyn MemoryPressureListener>);

        // Used = 900 (> 850 -> PUSH_PAUSED), Pinned = 100 (< 300 -> resume by pinned memory)
        monitor.set(900, 100);
        mm.switch_serving_state();
        assert_eq!(mm.serving_state(), ServingState::PushPaused);
        assert_eq!(mm.get_pause_push_data_counter(), 0);
        assert_eq!(listener.take_events(), vec!["resume:push", "trim"]);

        // 500ms later (< 1000ms keep time): keeps resumed without re-issuing pause or resume
        now.store(50_500, Ordering::Relaxed);
        mm.switch_serving_state();
        assert_eq!(mm.get_pause_push_data_counter(), 0);
        assert_eq!(listener.take_events(), vec!["trim"]);

        // 1500ms later (>= 1000ms keep time, < 10_000ms check interval): falls back to pause
        now.store(51_500, Ordering::Relaxed);
        mm.switch_serving_state();
        assert_eq!(mm.get_pause_push_data_counter(), 1);
        assert_eq!(listener.take_events(), vec!["pause:push", "trim"]);

        // 10_000ms after last pinned check (60_000ms): pinned check runs again and resumes
        now.store(60_000, Ordering::Relaxed);
        mm.switch_serving_state();
        assert_eq!(mm.get_pause_push_data_counter(), 1);
        assert_eq!(listener.take_events(), vec!["resume:push", "trim"]);

        mm.close();
    }

    #[test]
    fn test_sort_disk_memory_file_counters_and_eviction_trigger() {
        let conf = test_conf();
        set_conf(
            &conf,
            "celeborn.worker.memoryFileStorage.evict.aggressiveMode.enabled",
            "false",
        );
        set_conf(
            &conf,
            "celeborn.worker.memoryFileStorage.evict.ratio",
            "0.5",
        );

        let mm = MemoryManager::with_options(
            &conf,
            MemoryManagerOptions {
                max_direct_memory: Some(1000),
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .unwrap();

        // Sort memory threshold is 0.1 * 1000 = 100
        assert!(mm.sort_memory_ready());
        mm.reserve_sort_memory(100);
        assert!(!mm.sort_memory_ready());
        mm.release_sort_memory(150); // clamped to 0
        assert_eq!(mm.get_sort_memory_counter(), 0);
        assert!(mm.sort_memory_ready());

        // Memory file storage threshold is 0.2 * 1000 = 200
        assert!(mm.memory_file_storage_available());
        mm.increment_memory_file_storage(120); // 60% of 200 >= 50% evict ratio
        assert!(mm.memory_file_storage_available());
        assert!(!mm.should_evict_default()); // still NONE_PAUSED

        // Push into PUSH_PAUSED via disk buffer (120 + 750 = 870 > 850)
        mm.increment_disk_buffer(750);
        mm.switch_serving_state();
        assert_eq!(mm.serving_state(), ServingState::PushPaused);
        assert!(mm.should_evict_default());

        struct TestEvictor {
            mm: Arc<MemoryManager>,
            evicted_calls: AtomicUsize,
        }
        impl MemoryFileEvictor for TestEvictor {
            fn local_or_dfs_storage_available(&self) -> bool {
                true
            }
            fn evict_memory_files(&self, should_evict: &dyn Fn() -> bool) {
                while should_evict() {
                    self.evicted_calls.fetch_add(1, Ordering::SeqCst);
                    self.mm.release_memory_file_storage(50);
                }
            }
        }

        let evictor = Arc::new(TestEvictor {
            mm: Arc::clone(&mm),
            evicted_calls: AtomicUsize::new(0),
        });
        let listener = Arc::new(RecordingPressureListener::default());
        mm.set_memory_file_evictor(Arc::clone(&evictor) as Arc<dyn MemoryFileEvictor>);
        mm.register_memory_listener(Arc::clone(&listener) as Arc<dyn MemoryPressureListener>);

        mm.check_memory_file_eviction();
        // 120 -> 70 (< 100 = 0.5 * 200), so evicted once and stopped early!
        assert_eq!(evictor.evicted_calls.load(Ordering::SeqCst), 1);
        assert_eq!(mm.get_memory_file_storage_counter(), 70);
        assert_eq!(listener.evict_count.load(Ordering::SeqCst), 1);
        assert!(!mm.should_evict_default());
        // Aggressive eviction overrides evict_ratio
        assert!(mm.should_evict(true, 0.5));

        mm.close();
    }

    #[test]
    fn test_read_buffer_dispatcher_allocate_wait_recycle_and_timeout() {
        let conf = test_conf();
        set_conf(
            &conf,
            "celeborn.worker.directMemoryRatioForReadBuffer",
            "0.50",
        );
        set_conf(
            &conf,
            "celeborn.worker.directMemoryRatioForMemoryFileStorage",
            "0.0",
        );
        set_conf(&conf, "celeborn.worker.readBuffer.allocationWait", "5ms");
        set_conf(&conf, "celeborn.worker.readBuffer.processTimeout", "80ms");

        // max = 1000, read_buffer_threshold = 500
        // read_buffer_available uses strict `<`: max allocatable with 100-byte buffers is 4 (400 < 500).
        let mm = MemoryManager::with_options(
            &conf,
            MemoryManagerOptions {
                max_direct_memory: Some(1000),
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .unwrap();

        assert_eq!(mm.read_buffer_threshold(), 500);
        assert_eq!(mm.available_read_buffer(), 500);

        let (tx, rx) = mpsc::channel();
        let req = ReadBufferRequest::new(
            4,
            100,
            Arc::new(move |res| {
                let _ = tx.send(res);
            }),
        )
        .unwrap();
        mm.request_read_buffers(req);

        let bufs = rx.recv_timeout(Duration::from_secs(2)).unwrap().unwrap();
        assert_eq!(bufs.len(), 4);
        assert!(bufs.iter().all(|b| b.capacity() == 100));
        assert_eq!(mm.get_read_buffer_counter(), 400);
        assert_eq!(mm.get_allocated_read_buffers(), 4);
        assert_eq!(mm.available_read_buffer(), 100);
        assert!((mm.read_buffer_usage_ratio() - 0.8).abs() < 1e-9);

        // Request 2 more buffers (needs 200 more, only 100 available -> must wait and timeout,
        // rolling back any partial allocations so counters stay clean).
        let (tx2, rx2) = mpsc::channel();
        let req2 = ReadBufferRequest::new(
            2,
            100,
            Arc::new(move |res| {
                let _ = tx2.send(res);
            }),
        )
        .unwrap();
        mm.request_read_buffers(req2);

        let err = rx2
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .unwrap_err();
        assert!(matches!(err, MemoryError::Timeout(_)));
        // Exact pre-timeout counters preserved!
        assert_eq!(mm.get_read_buffer_counter(), 400);
        assert_eq!(mm.get_allocated_read_buffers(), 4);

        // Request 2 buffers while recycling 2 concurrently -> should wake immediately and succeed!
        let (tx3, rx3) = mpsc::channel();
        let req3 = ReadBufferRequest::new(
            2,
            100,
            Arc::new(move |res| {
                let _ = tx3.send(res);
            }),
        )
        .unwrap();
        mm.request_read_buffers(req3);

        let mut bufs = bufs;
        mm.recycle_read_buffer(bufs.pop().unwrap());
        mm.recycle_read_buffer(bufs.pop().unwrap());

        let bufs3 = rx3.recv_timeout(Duration::from_secs(2)).unwrap().unwrap();
        assert_eq!(bufs3.len(), 2);
        assert_eq!(mm.get_read_buffer_counter(), 400);
        assert_eq!(mm.get_allocated_read_buffers(), 4);

        for b in bufs.into_iter().chain(bufs3) {
            mm.recycle_read_buffer(b);
        }
        assert_eq!(mm.get_read_buffer_counter(), 0);
        assert_eq!(mm.get_allocated_read_buffers(), 0);

        mm.close();
    }

    #[test]
    fn test_read_buffer_dispatcher_bounded_queue_and_disabled_mode() {
        let conf = test_conf();
        set_conf(
            &conf,
            "celeborn.worker.directMemoryRatioForReadBuffer",
            "0.0",
        );
        set_conf(
            &conf,
            "celeborn.worker.directMemoryRatioForMemoryFileStorage",
            "0.0",
        );

        let mm = MemoryManager::with_options(
            &conf,
            MemoryManagerOptions {
                max_direct_memory: Some(1000),
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(mm.read_buffer_threshold(), 0);
        assert_eq!(mm.read_buffer_usage_ratio(), 0.0);

        let (tx, rx) = mpsc::channel();
        let req = ReadBufferRequest::new(
            1,
            64,
            Arc::new(move |res| {
                let _ = tx.send(res);
            }),
        )
        .unwrap();
        mm.request_read_buffers(req);
        assert!(matches!(
            rx.recv_timeout(Duration::from_secs(1)).unwrap(),
            Err(MemoryError::DispatcherUnavailable)
        ));

        // Validation guards on ReadBufferRequest
        let noop: Arc<dyn ReadBufferListener> = Arc::new(|_| {});
        assert!(matches!(
            ReadBufferRequest::new(0, 64, Arc::clone(&noop)),
            Err(MemoryError::InvalidConfig(_))
        ));
        assert!(matches!(
            ReadBufferRequest::new(1, 0, Arc::clone(&noop)),
            Err(MemoryError::InvalidConfig(_))
        ));
        assert!(matches!(
            ReadBufferRequest::new(1, MAX_SINGLE_READ_BUFFER_SIZE + 1, noop),
            Err(MemoryError::AllocationLimitExceeded { .. })
        ));

        mm.close();
    }

    #[test]
    fn test_buffer_queue_apply_poll_recycle_trim_and_release() {
        let conf = test_conf();
        set_conf(
            &conf,
            "celeborn.worker.directMemoryRatioForReadBuffer",
            "0.50",
        );
        set_conf(
            &conf,
            "celeborn.worker.directMemoryRatioForMemoryFileStorage",
            "0.0",
        );

        let mm = MemoryManager::with_options(
            &conf,
            MemoryManagerOptions {
                max_direct_memory: Some(2048),
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .unwrap();

        let queue = Arc::new(BufferQueue::new(Arc::clone(&mm)));
        queue.set_local_buffers_target(4);

        let (tx, rx) = mpsc::channel();
        let q_clone = Arc::clone(&queue);
        queue.try_apply_new_buffers(
            1,
            128,
            Arc::new(move |res: MemoryResult<Vec<BytesMut>>| {
                let bufs = res.unwrap();
                q_clone.add(bufs);
                let _ = tx.send(());
            }),
        );
        rx.recv_timeout(Duration::from_secs(2)).unwrap();

        assert_eq!(queue.size(), 4);
        assert_eq!(queue.num_buffers_occupied(), 4);
        assert_eq!(queue.pending_request_buffers(), 0);
        assert!(queue.buffer_available());
        assert_eq!(mm.get_read_buffer_counter(), 512);

        // Poll, write data, recycle to local pool -> buffer cleared and kept locally
        let mut buf = queue.poll().unwrap();
        buf.extend_from_slice(b"hello");
        assert_eq!(buf.len(), 5);
        queue.recycle(buf);
        assert_eq!(queue.size(), 4);
        let reused = queue.poll().unwrap();
        assert!(reused.is_empty());
        assert_eq!(reused.capacity(), 128);

        // Lower target to 2 -> recycling `reused` goes to global pool (occupied 4 > 2),
        // then trim frees 1 more unused buffer (occupied 3 -> 2).
        queue.set_local_buffers_target(2);
        queue.recycle(reused);
        assert_eq!(queue.num_buffers_occupied(), 3);
        assert_eq!(mm.get_read_buffer_counter(), 384);

        queue.trim();
        assert_eq!(queue.num_buffers_occupied(), 2);
        assert_eq!(queue.size(), 2);
        assert_eq!(mm.get_read_buffer_counter(), 256);

        // Release recycles all remaining buffers and rejects subsequent adds
        queue.release();
        assert!(queue.is_released());
        assert_eq!(queue.size(), 0);
        assert_eq!(queue.num_buffers_occupied(), 0);
        assert_eq!(mm.get_read_buffer_counter(), 0);
        assert!(queue.poll().is_none());

        // Adding buffers after release recycles them immediately to global pool
        mm.change_read_buffer_counter(128);
        queue.add(vec![BytesMut::with_capacity(128)]);
        assert_eq!(queue.size(), 0);
        assert_eq!(mm.get_read_buffer_counter(), 0);

        mm.close();
    }

    #[test]
    fn test_recyclable_buffer_raii_drop_and_segment_id_sentinel() {
        let recycled_bytes = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&recycled_bytes);
        let recycler = BufferRecycler::new(move |buf| {
            counter.fetch_add(buf.capacity(), Ordering::SeqCst);
        });

        let mut queue: VecDeque<RecyclableBuffer> = VecDeque::new();

        let seg = RecyclableSegmentIdBuffer::new(3, 7);
        assert!(!seg.is_data_buffer());
        assert_eq!(seg.sub_partition_id(), 3);
        assert_eq!(seg.segment_id(), 7);
        queue.push_back(seg.into_recyclable_buffer());

        let mut data = BytesMut::with_capacity(64);
        data.extend_from_slice(b"payload");
        queue.push_back(RecyclableBuffer::new(data, 3, recycler.clone()));

        let mut data2 = BytesMut::with_capacity(128);
        data2.extend_from_slice(b"drop-me");
        queue.push_back(RecyclableBuffer::new(data2, 4, recycler));

        // First entry is segment sentinel
        let first = queue.pop_front().unwrap();
        assert!(!first.is_data_buffer());
        assert!(first.is_segment_id_buffer());
        assert_eq!(first.get_segment_id(), Some(7));
        assert_eq!(first.as_segment_id_buffer(), Some(seg));
        assert!(first.buffer().is_none());
        first.recycle();
        assert_eq!(recycled_bytes.load(Ordering::SeqCst), 0);

        // Second entry explicitly recycled
        let second = queue.pop_front().unwrap();
        assert!(second.is_data_buffer());
        assert_eq!(second.as_bytes(), Some(&b"payload"[..]));
        second.recycle();
        assert_eq!(recycled_bytes.load(Ordering::SeqCst), 64);

        // Third entry dropped without explicit recycle -> RAII recycles automatically
        drop(queue);
        assert_eq!(recycled_bytes.load(Ordering::SeqCst), 64 + 128);
    }

    #[test]
    fn test_read_buffer_target_change_listener_and_removal() {
        let conf = test_conf();
        set_conf(
            &conf,
            "celeborn.worker.directMemoryRatioForReadBuffer",
            "0.50",
        );
        set_conf(&conf, "celeborn.worker.readBuffer.target.ratio", "0.80");
        set_conf(
            &conf,
            "celeborn.worker.readBuffer.target.changeThreshold",
            "100b",
        );
        set_conf(
            &conf,
            "celeborn.worker.directMemoryRatioForMemoryFileStorage",
            "0.0",
        );

        // max = 10_000 -> read_buffer_threshold = 5_000 -> read_buffer_target = 4_000
        let mm = MemoryManager::with_options(
            &conf,
            MemoryManagerOptions {
                max_direct_memory: Some(10_000),
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .unwrap();

        let active_partitions = Arc::new(AtomicUsize::new(2));
        let active_clone = Arc::clone(&active_partitions);
        mm.set_active_map_partition_counter(Arc::new(move || active_clone.load(Ordering::SeqCst)));

        let targets = Arc::new(Mutex::new(Vec::new()));
        let targets_clone = Arc::clone(&targets);
        let listener: Arc<dyn ReadBufferTargetChangeListener> =
            Arc::new(move |t| targets_clone.lock().push(t));
        mm.add_read_buffer_target_change_listener(Arc::clone(&listener));

        // 4000 / 2 = 2000 (|0 - 2000| > 100 -> notifies)
        mm.update_read_buffer_target();
        assert_eq!(*targets.lock(), vec![2000]);

        // Unchanged -> delta 0 <= 100 -> no notification
        mm.update_read_buffer_target();
        assert_eq!(*targets.lock(), vec![2000]);

        // 4000 / 4 = 1000 (|2000 - 1000| > 100 -> notifies)
        active_partitions.store(4, Ordering::SeqCst);
        mm.update_read_buffer_target();
        assert_eq!(*targets.lock(), vec![2000, 1000]);

        // Remove listener -> no further notifications
        assert!(mm.remove_read_buffer_target_change_listener(&listener));
        active_partitions.store(1, Ordering::SeqCst);
        mm.update_read_buffer_target();
        assert_eq!(*targets.lock(), vec![2000, 1000]);

        mm.close();
    }

    #[test]
    fn test_pooled_allocators_monitor_and_worker_source_metrics() {
        let conf = test_conf();
        let alloc = Arc::new(AtomicPooledAllocatorMetrics::default());
        alloc.used_direct_memory.store(300, Ordering::Relaxed);
        alloc.pinned_direct_memory.store(120, Ordering::Relaxed);

        let monitor = Arc::new(PooledAllocatorsMonitor::new());
        monitor.add_allocator(alloc);

        let mm = MemoryManager::with_options(
            &conf,
            MemoryManagerOptions {
                max_direct_memory: Some(1000),
                start_background_tasks: false,
                direct_memory_monitor: Some(monitor),
                ..Default::default()
            },
        )
        .unwrap();

        mm.increment_disk_buffer(50);
        mm.reserve_sort_memory(25);
        assert_eq!(mm.get_netty_used_direct_memory(), 350);
        assert_eq!(mm.get_netty_pinned_direct_memory(), 170);
        assert_eq!(mm.get_memory_usage(), 375);
        assert_eq!(mm.get_pinned_memory(), 195);

        let source = WorkerSource::new(&conf);
        mm.register_metrics(&source);
        let empty = crate::metrics::Labels::new();
        assert!(source.gauge_exists(WorkerSource::SORT_MEMORY, &empty));
        assert!(source.gauge_exists(WorkerSource::DISK_BUFFER, &empty));
        assert!(source.gauge_exists(WorkerSource::NETTY_MEMORY, &empty));
        assert!(source.gauge_exists(WorkerSource::BUFFER_STREAM_READ_BUFFER, &empty));
        assert!(source.gauge_exists(WorkerSource::READ_BUFFER_DISPATCHER_REQUESTS_LENGTH, &empty));
        assert!(source.gauge_exists(WorkerSource::READ_BUFFER_ALLOCATED_COUNT, &empty));
        assert!(source.gauge_exists(WorkerSource::AVAILABLE_READ_BUFFER, &empty));
        assert!(source.gauge_exists(WorkerSource::READ_BUFFER_USAGE_RATIO, &empty));
        assert!(source.gauge_exists(WorkerSource::MEMORY_FILE_STORAGE_SIZE, &empty));
        assert!(source.gauge_exists(WorkerSource::DIRECT_MEMORY_USAGE_RATIO, &empty));
        assert!(source.gauge_exists(WorkerSource::PAUSE_PUSH_DATA_TIME, &empty));
        assert!(source.gauge_exists(WorkerSource::PAUSE_PUSH_DATA_AND_REPLICATE_TIME, &empty));
        assert!(source.gauge_exists(WorkerSource::PAUSE_PUSH_DATA_STATUS, &empty));
        assert!(source.gauge_exists(WorkerSource::PAUSE_PUSH_DATA_AND_REPLICATE_STATUS, &empty));
        assert!(source.gauge_exists(WorkerSource::PAUSE_PUSH_DATA_COUNT, &empty));
        assert!(source.gauge_exists(WorkerSource::PAUSE_PUSH_DATA_AND_REPLICATE_COUNT, &empty));

        mm.close();
    }

    #[test]
    fn test_background_threads_trigger_pause_trim_and_clean_shutdown() {
        let conf = test_conf();
        set_conf(
            &conf,
            "celeborn.worker.monitor.memory.check.interval",
            "5ms",
        );
        set_conf(
            &conf,
            "celeborn.worker.readBuffer.target.updateInterval",
            "10ms",
        );

        let mm = MemoryManager::with_options(
            &conf,
            MemoryManagerOptions {
                max_direct_memory: Some(1000),
                start_background_tasks: true,
                ..Default::default()
            },
        )
        .unwrap();

        let listener = Arc::new(RecordingPressureListener::default());
        mm.register_memory_listener(Arc::clone(&listener) as Arc<dyn MemoryPressureListener>);

        mm.increment_disk_buffer(900);
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            if mm.serving_state() == ServingState::PushPaused
                && listener.trim_count.load(Ordering::SeqCst) > 0
            {
                break;
            }
            thread::sleep(Duration::from_millis(5));
        }

        assert_eq!(mm.serving_state(), ServingState::PushPaused);
        assert!(listener.trim_count.load(Ordering::SeqCst) > 0);

        mm.close();
        assert!(mm.is_closed());
    }

    #[test]
    fn test_buffer_queue_error_rolls_back_pending_and_close_fails_inflight() {
        let conf = test_conf();
        set_conf(
            &conf,
            "celeborn.worker.directMemoryRatioForReadBuffer",
            "0.50",
        );
        set_conf(
            &conf,
            "celeborn.worker.directMemoryRatioForMemoryFileStorage",
            "0.0",
        );
        set_conf(&conf, "celeborn.worker.readBuffer.allocationWait", "10ms");
        set_conf(&conf, "celeborn.worker.readBuffer.processTimeout", "10s");

        // max = 1000, read_buffer_threshold = 500
        let mm = MemoryManager::with_options(
            &conf,
            MemoryManagerOptions {
                max_direct_memory: Some(1000),
                start_background_tasks: false,
                max_read_buffer_requests: 1,
                ..Default::default()
            },
        )
        .unwrap();

        let queue = BufferQueue::new(Arc::clone(&mm));
        queue.set_local_buffers_target(2);

        // Request 2x300 = 600 bytes (> 500 threshold): dispatcher will block waiting for quota.
        let (tx1, rx1) = mpsc::channel();
        queue.try_apply_new_buffers(
            1,
            300,
            Arc::new(move |res: MemoryResult<Vec<BytesMut>>| {
                let _ = tx1.send(res);
            }),
        );
        assert_eq!(queue.pending_request_buffers(), 2);

        // Close MemoryManager while request is waiting -> wakes immediately with Closed
        // and rolls back pending_request_buffers on BufferQueue.
        mm.close();
        assert!(matches!(
            rx1.recv_timeout(Duration::from_secs(2)).unwrap(),
            Err(MemoryError::Closed)
        ));
        assert_eq!(queue.pending_request_buffers(), 0);
        assert_eq!(mm.get_read_buffer_counter(), 0);
        assert_eq!(mm.get_allocated_read_buffers(), 0);
    }

    #[test]
    fn test_global_singleton_lifecycle() {
        MemoryManager::reset_global();
        assert!(MemoryManager::global_instance().is_none());

        let conf = test_conf();
        let mm = MemoryManager::initialize_global_with_options(
            &conf,
            MemoryManagerOptions {
                max_direct_memory: Some(4096),
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(mm.max_direct_memory(), 4096);
        let second = MemoryManager::global_instance().unwrap();
        assert!(Arc::ptr_eq(&mm, &second));

        MemoryManager::reset_global();
        assert!(MemoryManager::global_instance().is_none());
        assert!(mm.is_closed());
    }

    #[test]
    fn test_eviction_runs_on_dedicated_thread_without_blocking_serving_state_or_early_exit() {
        let conf = test_conf();
        set_conf(
            &conf,
            "celeborn.worker.monitor.memory.check.interval",
            "5ms",
        );
        set_conf(
            &conf,
            "celeborn.worker.directMemoryRatioForReadBuffer",
            "0.20",
        );
        set_conf(
            &conf,
            "celeborn.worker.directMemoryRatioForMemoryFileStorage",
            "0.20",
        );
        set_conf(
            &conf,
            "celeborn.worker.readBuffer.target.updateInterval",
            "5ms",
        );
        set_conf(
            &conf,
            "celeborn.worker.readBuffer.target.changeThreshold",
            "1b",
        );
        set_conf(
            &conf,
            "celeborn.worker.memoryFileStorage.evict.aggressiveMode.enabled",
            "true",
        );

        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let release_rx = Mutex::new(release_rx);
        let evicted_writers = Arc::new(AtomicUsize::new(0));
        let evicted_writers_clone = Arc::clone(&evicted_writers);

        struct BlockingEvictor {
            entered_tx: Mutex<Option<mpsc::Sender<()>>>,
            release_rx: Mutex<mpsc::Receiver<()>>,
            done_tx: Mutex<Option<mpsc::Sender<()>>>,
            evicted_writers: Arc<AtomicUsize>,
        }

        impl MemoryFileEvictor for BlockingEvictor {
            fn local_or_dfs_storage_available(&self) -> bool {
                true
            }

            fn evict_memory_files(&self, should_evict: &dyn Fn() -> bool) {
                // Simulate 3 memory writers where writer 1 performs slow blocking I/O.
                for idx in 0..3 {
                    if !should_evict() {
                        break;
                    }
                    self.evicted_writers.fetch_add(1, Ordering::SeqCst);
                    if idx == 0 {
                        if let Some(tx) = self.entered_tx.lock().take() {
                            let _ = tx.send(());
                        }
                        let _ = self.release_rx.lock().recv_timeout(Duration::from_secs(5));
                    }
                }
                if let Some(tx) = self.done_tx.lock().take() {
                    let _ = tx.send(());
                }
            }
        }

        let evictor = Arc::new(BlockingEvictor {
            entered_tx: Mutex::new(Some(entered_tx)),
            release_rx,
            done_tx: Mutex::new(Some(done_tx)),
            evicted_writers: evicted_writers_clone,
        });

        let mm = MemoryManager::with_options(
            &conf,
            MemoryManagerOptions {
                max_direct_memory: Some(1000),
                start_background_tasks: true,
                memory_file_evictor: Some(evictor),
                ..Default::default()
            },
        )
        .unwrap();

        let active_partitions = Arc::new(AtomicUsize::new(2));
        let active_clone = Arc::clone(&active_partitions);
        mm.set_active_map_partition_counter(Arc::new(move || active_clone.load(Ordering::SeqCst)));

        let target_updates = Arc::new(AtomicUsize::new(0));
        let target_updates_clone = Arc::clone(&target_updates);
        mm.add_read_buffer_target_change_listener(Arc::new(move |_| {
            target_updates_clone.fetch_add(1, Ordering::SeqCst);
        }));

        // Trigger PushPaused (> 850) so memory-file-storage-checker starts eviction.
        mm.increment_disk_buffer(860);
        entered_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("evictor should start on dedicated memory-file-storage-checker thread");

        // (1) While evictor is blocked on writer 1, checker must still escalate to
        // PushAndReplicatePaused (> 950) AND update read-buffer targets.
        mm.increment_disk_buffer(100);
        active_partitions.store(4, Ordering::SeqCst);
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            if mm.serving_state() == ServingState::PushAndReplicatePaused
                && target_updates.load(Ordering::SeqCst) > 0
            {
                break;
            }
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(
            mm.serving_state(),
            ServingState::PushAndReplicatePaused,
            "serving state escalation must not be blocked by ongoing eviction"
        );
        assert!(
            target_updates.load(Ordering::SeqCst) > 0,
            "read-buffer target updates must not be blocked by ongoing eviction"
        );

        // (2) Drop memory usage below resume threshold (500) mid-eviction pass.
        // Checker must transition back to NonePaused so should_evict() exits early
        // instead of evicting the remaining writers even in aggressive mode.
        mm.release_disk_buffer(900);
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            if mm.serving_state() == ServingState::NonePaused {
                break;
            }
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(
            mm.serving_state(),
            ServingState::NonePaused,
            "serving state must recover to NonePaused while eviction is mid-pass"
        );

        // Unblock writer 1 while MemoryManager is still open; writers 2 and 3 must NOT be evicted.
        let _ = release_tx.send(());
        done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("eviction pass should finish cleanly after writer 1 unblocks");
        assert_eq!(
            evicted_writers.load(Ordering::SeqCst),
            1,
            "should_evict() early exit must stop after writer 1 once serving_state returns to NonePaused"
        );

        mm.close();
        assert!(mm.is_closed());
    }

    #[test]
    fn test_resolve_max_direct_memory_from_java_opts_and_conf() {
        let conf = CelebornConf::new();

        // Fallback default when nothing is set.
        assert_eq!(
            resolve_max_direct_memory_with_env(&conf, None, |_| None).unwrap(),
            DEFAULT_MAX_DIRECT_MEMORY
        );

        // Explicit option wins over everything.
        assert_eq!(
            resolve_max_direct_memory_with_env(&conf, Some(128), |_| Some("64m".to_string()))
                .unwrap(),
            128
        );

        // JAVA_TOOL_OPTIONS / CELEBORN_WORKER_JAVA_OPTS with -XX:MaxDirectMemorySize=...
        let bytes = resolve_max_direct_memory_with_env(&conf, None, |k| match k {
            "JAVA_TOOL_OPTIONS" => {
                Some("-Xmx128m -XX:MaxDirectMemorySize=64m -Dfoo=bar".to_string())
            }
            _ => None,
        })
        .unwrap();
        assert_eq!(bytes, 64 * 1024 * 1024);

        // Last -XX:MaxDirectMemorySize wins, matching JVM behavior.
        let bytes = resolve_max_direct_memory_with_env(&conf, None, |k| match k {
            "CELEBORN_WORKER_JAVA_OPTS" => {
                Some("-XX:MaxDirectMemorySize=128m -XX:MaxDirectMemorySize=64M".to_string())
            }
            _ => None,
        })
        .unwrap();
        assert_eq!(bytes, 64 * 1024 * 1024);

        // Direct env var takes precedence over JVM opts env var.
        let bytes = resolve_max_direct_memory_with_env(&conf, None, |k| match k {
            "CELEBORN_WORKER_OFFHEAP_MEMORY" => Some("96m".to_string()),
            "JAVA_TOOL_OPTIONS" => Some("-XX:MaxDirectMemorySize=64m".to_string()),
            _ => None,
        })
        .unwrap();
        assert_eq!(bytes, 96 * 1024 * 1024);

        // Config key takes precedence over env vars.
        set_conf(&conf, WORKER_DIRECT_MEMORY_MAX_SIZE_KEY, "48m");
        let bytes = resolve_max_direct_memory_with_env(&conf, None, |k| match k {
            "CELEBORN_WORKER_OFFHEAP_MEMORY" => Some("96m".to_string()),
            _ => None,
        })
        .unwrap();
        assert_eq!(bytes, 48 * 1024 * 1024);
    }
}
