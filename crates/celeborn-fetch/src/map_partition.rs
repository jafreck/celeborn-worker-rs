//! `MapPartitionData` and `MapPartitionDataReader` with credit-based backpressure.
//!
//! Mirrors Apache Celeborn 0.7.0 worker map-partition credit streaming under `#![forbid(unsafe_code)]`:
//! - [`MapPartitionData`] (`MapPartitionData.java`): coordinates a shared per-partition
//!   [`BufferQueue`], per-mount-point [`ReadExecutor`] threads, dynamic
//!   [`ReadBufferTargetChangeListener`] budget updates, offset-ordered reader scheduling,
//!   and buffer recycling back to [`MemoryManager`] / [`ReadBufferDispatcher`].
//! - [`MapPartitionDataReader`] (`MapPartitionDataReader.java`): parses map-partition region
//!   indexes (`[dataOffset: i64 BE, length: i64 BE]`), iterates subpartitions in
//!   `[start_partition_index, end_partition_index]` across data regions, emits
//!   [`BacklogAnnouncement`] notifications, gates [`ReadData`] frame emission on consumer
//!   credits (`ReadAddCredit`), and propagates `PbBufferStreamEnd` or [`TransportableError`]
//!   gracefully on completion or failure.

use std::any::Any;
use std::cmp::Ordering as CmpOrdering;
use std::collections::{BinaryHeap, VecDeque};
use std::fmt;
use std::fs::File;
use std::io;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use celeborn_common::error::{exception_utils, CelebornError, Result};
use celeborn_common::utils::FileChannelUtils;
use celeborn_metrics::sources::{
    AtomicExecutorThreadStatus, ExecutorThreadStatus, ThreadPoolSource,
};
use celeborn_proto::file_meta::{DiskFileInfo, MapFileMeta};
use celeborn_proto::pb::{MessageType as ProtoMessageType, PbBufferStreamEnd, StreamType};
use celeborn_proto::TransportMessage;
use celeborn_storage::memory::{
    BufferQueue, BufferRecycler, ListenerId, MemoryError, MemoryManager, MemoryResult,
    ReadBufferListener, ReadBufferTargetChangeListener, RecyclableBuffer,
};
use celeborn_transport::buffers::ManagedBuffer;
use celeborn_transport::client::TransportClient;
use celeborn_transport::protocol::{
    BacklogAnnouncement, Message, ReadData, RequestMessage, RpcRequest, TransportableError,
};
use dashmap::DashMap;
use parking_lot::{Condvar, Mutex, RwLock};
use tracing::{debug, error, warn};

use crate::readers::{
    index_buffer_size_for_range, DfsPartitionDataReader, LocalPartitionDataReader,
    PartitionDataReader, RemotePartitionClients, RemotePartitionFile, INDEX_ENTRY_SIZE,
};

// ---------------------------------------------------------------------------
// Constants & Type Aliases
// ---------------------------------------------------------------------------

/// Default bounded task-queue capacity per mount-point [`ReadExecutor`].
pub const DEFAULT_READ_EXECUTOR_QUEUE_CAPACITY: usize = 65_536;

/// Default mount-point key when `MapFileMeta::mount_point()` is unset.
const DEFAULT_MOUNT_POINT: &str = "default";

/// Callback invoked by a reader when it is ready to be recycled by `CreditStreamManager`.
pub type RecycleStreamFn = Arc<dyn Fn() + Send + Sync>;

/// Callback invoked by [`MapPartitionData`] with the `stream_id` to recycle.
pub type RecycleStreamByIdFn = Arc<dyn Fn(i64) + Send + Sync>;

// ---------------------------------------------------------------------------
// CreditStreamChannel Abstraction
// ---------------------------------------------------------------------------

/// Completion callback invoked once an outbound credit-stream frame has been written and flushed
/// to the underlying transport (or failed).
pub type CreditStreamWriteCallback = Box<dyn FnOnce(Result<()>) + Send + 'static>;

/// Converts an outbound transport write-completion failure string into a [`CelebornError`],
/// classifying closed/reset socket errors as [`CelebornError::AlreadyClosed`] so
/// `MapPartitionDataReader::notify_error` suppresses `TransportableError` on closed channels.
fn map_transport_write_error(err_msg: String) -> CelebornError {
    let lower = err_msg.to_ascii_lowercase();
    if lower.contains("channel is closed")
        || lower.contains("channel closed")
        || lower.contains("connection closed")
        || lower.contains("broken pipe")
        || lower.contains("connection reset")
        || lower.contains("connection aborted")
    {
        CelebornError::already_closed(err_msg)
    } else {
        CelebornError::Io(io::Error::other(err_msg))
    }
}

/// Outbound transport channel abstraction for credit-based map-partition streaming.
///
/// Implemented for [`TransportClient`] in production and easily mocked in unit tests.
pub trait CreditStreamChannel: Send + Sync {
    /// Writes and flushes a server-pushed [`RequestMessage`] (`ReadData`,
    /// `SubPartitionReadData`, `BacklogAnnouncement`, `TransportableError`, or
    /// `RpcRequest(PbBufferStreamEnd)`) to the consumer.
    fn write_and_flush(&self, msg: RequestMessage) -> Result<()>;

    /// Writes and flushes a server-pushed [`RequestMessage`] and invokes `on_complete` once
    /// the write and flush complete (or fail).
    ///
    /// Default implementation invokes `on_complete` synchronously with [`Self::write_and_flush`].
    /// [`TransportClient`] overrides this to apply bounded outbound queue backpressure and fire
    /// `on_complete` upon actual socket write/flush completion.
    fn write_and_flush_with_callback(
        &self,
        msg: RequestMessage,
        on_complete: CreditStreamWriteCallback,
    ) {
        on_complete(self.write_and_flush(msg));
    }

    /// Best-effort non-blocking write used for error notifications (`TransportableError`) that
    /// may be invoked from inside an async transport write-completion callback where blocking on
    /// outbound queue capacity could deadlock the connection writer task.
    fn try_write_and_flush(&self, msg: RequestMessage) -> Result<()> {
        self.write_and_flush(msg)
    }

    /// Returns `true` if the underlying transport connection is currently active.
    fn is_active(&self) -> bool;

    /// Returns a human-readable remote peer address for logs/diagnostics.
    fn remote_address(&self) -> String;

    /// Returns a stable connection identity key so `CreditStreamManager::connection_terminated`
    /// can match all streams sharing a closed transport channel.
    fn channel_id(&self) -> usize;
}

impl CreditStreamChannel for TransportClient {
    fn write_and_flush(&self, msg: RequestMessage) -> Result<()> {
        let wire_msg = Message::Request(msg);
        match tokio::runtime::Handle::try_current() {
            Ok(rt) if rt.runtime_flavor() == tokio::runtime::RuntimeFlavor::CurrentThread => {
                self.send_message(wire_msg)
            }
            _ => futures::executor::block_on(self.send_message_async(wire_msg)),
        }
    }

    fn write_and_flush_with_callback(
        &self,
        msg: RequestMessage,
        on_complete: CreditStreamWriteCallback,
    ) {
        let wire_msg = Message::Request(msg);
        let mapped_cb = move |res: std::result::Result<(), String>| {
            on_complete(res.map_err(map_transport_write_error));
        };
        match tokio::runtime::Handle::try_current() {
            Ok(rt) if rt.runtime_flavor() == tokio::runtime::RuntimeFlavor::CurrentThread => {
                let _ = self.send_message_with_callback(wire_msg, mapped_cb);
            }
            _ => {
                let _ = futures::executor::block_on(
                    self.send_message_async_with_callback(wire_msg, mapped_cb),
                );
            }
        }
    }

    fn try_write_and_flush(&self, msg: RequestMessage) -> Result<()> {
        self.send_message(Message::Request(msg))
    }

    #[inline]
    fn is_active(&self) -> bool {
        TransportClient::is_active(self)
    }

    fn remote_address(&self) -> String {
        self.socket_address()
            .map(|addr| addr.to_string())
            .unwrap_or_else(|| "unknown".to_string())
    }

    #[inline]
    fn channel_id(&self) -> usize {
        Arc::as_ptr(self.handler()) as usize
    }
}

// ---------------------------------------------------------------------------
// Bounded Per-Mount ReadExecutor & StorageFetcherPool
// ---------------------------------------------------------------------------

type ExecutorTask = Box<dyn FnOnce() + Send + 'static>;

struct ReadExecutorQueueState {
    tasks: VecDeque<ExecutorTask>,
    stopped: bool,
}

/// Bounded fixed-size thread pool servicing map-partition disk reads and credit-gated sends
/// for a single storage mount point.
///
/// Mirrors `ThreadUtils.newFixedThreadPool(threadsPerMountPoint, "worker-map-partition-<mp>-reader", false)`.
pub struct ReadExecutor {
    pool_name: String,
    max_queue_len: usize,
    queue: Arc<(Mutex<ReadExecutorQueueState>, Condvar)>,
    statuses: Vec<Arc<AtomicExecutorThreadStatus>>,
    workers: Mutex<Vec<JoinHandle<()>>>,
    stopped: AtomicBool,
}

impl fmt::Debug for ReadExecutor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let queued = self.queue.0.lock().tasks.len();
        f.debug_struct("ReadExecutor")
            .field("pool_name", &self.pool_name)
            .field("num_threads", &self.statuses.len())
            .field("queued_tasks", &queued)
            .field("max_queue_len", &self.max_queue_len)
            .field("stopped", &self.stopped.load(Ordering::Acquire))
            .finish()
    }
}

impl ReadExecutor {
    /// Creates a new bounded [`ReadExecutor`] with `num_threads` worker threads.
    pub fn new(mount_point: &str, num_threads: usize) -> Arc<Self> {
        Self::with_queue_capacity(
            mount_point,
            num_threads,
            DEFAULT_READ_EXECUTOR_QUEUE_CAPACITY,
        )
    }

    /// Creates a new bounded [`ReadExecutor`] with an explicit task-queue capacity.
    pub fn with_queue_capacity(
        mount_point: &str,
        num_threads: usize,
        max_queue_len: usize,
    ) -> Arc<Self> {
        let num_threads = num_threads.max(1);
        let max_queue_len = max_queue_len.max(1);
        let pool_name = format!("worker-map-partition-{mount_point}-reader");
        let queue = Arc::new((
            Mutex::new(ReadExecutorQueueState {
                tasks: VecDeque::new(),
                stopped: false,
            }),
            Condvar::new(),
        ));
        let mut statuses = Vec::with_capacity(num_threads);
        let mut workers = Vec::with_capacity(num_threads);

        for idx in 0..num_threads {
            let status = Arc::new(AtomicExecutorThreadStatus::new());
            statuses.push(Arc::clone(&status));
            let q = Arc::clone(&queue);
            let tname = format!("{pool_name}-{idx}");
            match thread::Builder::new().name(tname).spawn(move || {
                Self::worker_loop(q, status);
            }) {
                Ok(handle) => workers.push(handle),
                Err(err) => {
                    error!(
                        pool = %pool_name,
                        index = idx,
                        error = %err,
                        "Failed to spawn map-partition reader thread"
                    );
                    statuses[idx].mark_terminated();
                }
            }
        }

        let source_statuses: Vec<Arc<dyn ExecutorThreadStatus>> = statuses
            .iter()
            .map(|s| Arc::clone(s) as Arc<dyn ExecutorThreadStatus>)
            .collect();
        ThreadPoolSource::register_global_threads(pool_name.clone(), source_statuses);

        Arc::new(Self {
            pool_name,
            max_queue_len,
            queue,
            statuses,
            workers: Mutex::new(workers),
            stopped: AtomicBool::new(false),
        })
    }

    fn worker_loop(
        queue: Arc<(Mutex<ReadExecutorQueueState>, Condvar)>,
        status: Arc<AtomicExecutorThreadStatus>,
    ) {
        let (lock, cv) = &*queue;
        loop {
            let task = {
                let mut state = lock.lock();
                while state.tasks.is_empty() && !state.stopped {
                    cv.wait(&mut state);
                }
                if let Some(t) = state.tasks.pop_front() {
                    t
                } else {
                    break;
                }
            };
            if catch_unwind(AssertUnwindSafe(task)).is_err() {
                error!("Map-partition reader task panicked");
            }
        }
        status.mark_terminated();
    }

    /// Submits a closure to execute on this pool. Returns `false` if the pool is stopped
    /// or its bounded queue is full.
    pub fn submit<F>(&self, task: F) -> bool
    where
        F: FnOnce() + Send + 'static,
    {
        if self.stopped.load(Ordering::Acquire) {
            return false;
        }
        let (lock, cv) = &*self.queue;
        let mut state = lock.lock();
        if state.stopped || self.stopped.load(Ordering::Acquire) {
            return false;
        }
        if state.tasks.len() >= self.max_queue_len {
            warn!(
                pool = %self.pool_name,
                capacity = self.max_queue_len,
                "Rejecting map-partition reader task: executor queue full"
            );
            return false;
        }
        state.tasks.push_back(Box::new(task));
        cv.notify_one();
        true
    }

    /// Returns the registered pool name.
    #[inline]
    pub fn pool_name(&self) -> &str {
        &self.pool_name
    }

    /// Returns `true` once [`Self::shutdown`] has been invoked.
    #[inline]
    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }

    /// Stops accepting new tasks, waits up to `timeout` for in-flight tasks to finish, and
    /// joins worker threads.
    pub fn shutdown(&self, timeout: Duration) {
        if self.stopped.swap(true, Ordering::AcqRel) {
            return;
        }
        for s in &self.statuses {
            s.mark_shutdown();
        }
        let (lock, cv) = &*self.queue;
        {
            let mut state = lock.lock();
            state.stopped = true;
            state.tasks.clear();
        }
        cv.notify_all();

        let deadline = Instant::now() + timeout;
        let handles: Vec<JoinHandle<()>> = self.workers.lock().drain(..).collect();
        let current_id = thread::current().id();
        for handle in handles {
            if handle.thread().id() == current_id {
                continue;
            }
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
        ThreadPoolSource::unregister_global_source(&self.pool_name);
    }
}

impl Drop for ReadExecutor {
    fn drop(&mut self) {
        self.shutdown(Duration::from_secs(5));
    }
}

/// Shared map of per-mount-point [`ReadExecutor`]s used across all active [`MapPartitionData`]
/// instances in `CreditStreamManager`.
#[derive(Default)]
pub struct StorageFetcherPool {
    executors: DashMap<String, Arc<ReadExecutor>>,
}

impl fmt::Debug for StorageFetcherPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StorageFetcherPool")
            .field("mount_points", &self.executors.len())
            .finish()
    }
}

impl StorageFetcherPool {
    /// Creates an empty [`StorageFetcherPool`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the existing [`ReadExecutor`] for `mount_point`, or creates one with
    /// `threads_per_mount_point` threads.
    pub fn get_or_create(
        &self,
        mount_point: &str,
        threads_per_mount_point: usize,
    ) -> Arc<ReadExecutor> {
        let key = if mount_point.is_empty() {
            DEFAULT_MOUNT_POINT
        } else {
            mount_point
        };
        if let Some(existing) = self.executors.get(key) {
            return Arc::clone(&*existing);
        }
        Arc::clone(
            &*self
                .executors
                .entry(key.to_string())
                .or_insert_with(|| ReadExecutor::new(key, threads_per_mount_point)),
        )
    }

    /// Number of mount-point executors currently registered.
    #[inline]
    pub fn len(&self) -> usize {
        self.executors.len()
    }

    /// Returns `true` if no mount-point executors have been created yet.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.executors.is_empty()
    }

    /// Shuts down and removes all per-mount [`ReadExecutor`]s.
    pub fn shutdown(&self, timeout: Duration) {
        let keys: Vec<String> = self.executors.iter().map(|e| e.key().clone()).collect();
        for key in keys {
            if let Some((_, exec)) = self.executors.remove(&key) {
                exec.shutdown(timeout);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// PartitionFileSource (Shared Opened Local or Remote Handles)
// ---------------------------------------------------------------------------

/// Opened data and index file handles shared by all readers attached to a [`MapPartitionData`].
#[derive(Clone)]
pub enum PartitionFileSource {
    /// Pre-opened local filesystem files read positionally (`pread`).
    Local {
        data_file: Arc<File>,
        index_file: Arc<File>,
    },
    /// Pre-opened remote DFS (HDFS / S3 / OSS) files read via stateless range reads.
    Remote {
        data_file: Arc<dyn RemotePartitionFile>,
        index_file: Arc<dyn RemotePartitionFile>,
        runtime_handle: Option<tokio::runtime::Handle>,
    },
}

impl fmt::Debug for PartitionFileSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Local { .. } => f.debug_struct("PartitionFileSource::Local").finish(),
            Self::Remote {
                data_file,
                index_file,
                ..
            } => f
                .debug_struct("PartitionFileSource::Remote")
                .field("data_path", &data_file.path())
                .field("index_path", &index_file.path())
                .finish(),
        }
    }
}

impl PartitionFileSource {
    /// Opens local or remote data/index handles synchronously for `file_info`.
    pub fn open(
        file_info: &DiskFileInfo,
        remote_clients: Option<&RemotePartitionClients>,
    ) -> Result<Self> {
        if file_info.is_dfs() {
            let clients = remote_clients.ok_or_else(|| {
                CelebornError::invalid_config(format!(
                    "RemotePartitionClients required to open DFS map partition '{}'",
                    file_info.file_path()
                ))
            })?;
            let (data_file, index_file) = clients.open_remote_files(file_info)?;
            Ok(Self::Remote {
                data_file,
                index_file,
                runtime_handle: clients.runtime_handle.clone(),
            })
        } else {
            let data_file = Arc::new(FileChannelUtils::open_readable_file(file_info.file_path())?);
            let index_file = Arc::new(FileChannelUtils::open_readable_file(
                file_info.index_path(),
            )?);
            Ok(Self::Local {
                data_file,
                index_file,
            })
        }
    }

    /// Opens local or remote data/index handles asynchronously for `file_info`.
    pub async fn open_async(
        file_info: &DiskFileInfo,
        remote_clients: Option<&RemotePartitionClients>,
    ) -> Result<Self> {
        if file_info.is_dfs() {
            let clients = remote_clients.ok_or_else(|| {
                CelebornError::invalid_config(format!(
                    "RemotePartitionClients required to open DFS map partition '{}'",
                    file_info.file_path()
                ))
            })?;
            let (data_file, index_file) = clients.open_remote_files_async(file_info).await?;
            Ok(Self::Remote {
                data_file,
                index_file,
                runtime_handle: clients.runtime_handle.clone(),
            })
        } else {
            let data_file = Arc::new(FileChannelUtils::open_readable_file(file_info.file_path())?);
            let index_file = Arc::new(FileChannelUtils::open_readable_file(
                file_info.index_path(),
            )?);
            Ok(Self::Local {
                data_file,
                index_file,
            })
        }
    }
}

// ---------------------------------------------------------------------------
// Wire Helpers (PbBufferStreamEnd & TransportableError Formatting)
// ---------------------------------------------------------------------------

/// Builds the `RpcRequest` carrying `TransportMessage(BUFFER_STREAM_END, PbBufferStreamEnd)`
/// sent to partition-split-capable clients when a credit stream finishes cleanly.
pub fn build_buffer_stream_end_request(stream_id: i64) -> RequestMessage {
    let pb = PbBufferStreamEnd {
        stream_type: StreamType::CreditStream as i32,
        stream_id,
    };
    let payload = TransportMessage::from_proto(ProtoMessageType::BufferStreamEnd, &pb).to_bytes();
    RequestMessage::RpcRequest(RpcRequest::new(
        TransportClient::next_request_id(),
        ManagedBuffer::from_bytes(payload),
    ))
}

/// Formats an error for wire transmission in [`TransportableError`], matching
/// `ExceptionUtils.stringifyException(ExceptionUtils.wrapIOExceptionToUnRetryable(throwable))`.
pub fn format_transportable_error(err: &CelebornError) -> String {
    let body = exception_utils::stringify_error(err);
    if err.is_io_like() || matches!(err, CelebornError::PartitionUnRetryAble { .. }) {
        format!("org.apache.celeborn.common.exception.PartitionUnRetryAbleException: {body}")
    } else {
        body
    }
}

/// Returns `true` when `err` represents an already-closed connection (`ClosedChannelException`
/// equivalent), in which case [`MapPartitionDataReader`] suppresses sending `TransportableError`.
fn is_closed_channel_error(err: &CelebornError) -> bool {
    match err {
        CelebornError::AlreadyClosed { .. } => true,
        CelebornError::Io(io_err) => matches!(
            io_err.kind(),
            io::ErrorKind::BrokenPipe
                | io::ErrorKind::ConnectionReset
                | io::ErrorKind::ConnectionAborted
                | io::ErrorKind::NotConnected
        ),
        _ => false,
    }
}

// ---------------------------------------------------------------------------
// PartitionReaderHandle Trait (Polymorphic Base for Map & Segment Readers)
// ---------------------------------------------------------------------------

/// Common control interface implemented by [`MapPartitionDataReader`] and segment-granular
/// `SegmentMapPartitionDataReader` so [`MapPartitionData`] can schedule and manage both cleanly.
pub trait PartitionReaderHandle: Send + Sync {
    /// Downcast support for specialized reader types (e.g., `SegmentMapPartitionDataReader`).
    fn as_any(&self) -> &dyn Any;

    /// Owned `Arc` downcast support for specialized reader types.
    fn as_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync>;

    /// Stream identifier.
    fn stream_id(&self) -> i64;

    /// Returns `true` if this reader is still active and has unread data.
    fn should_read_data(&self) -> bool;

    /// Lazily opens underlying data/index readers and positions at the first non-empty entry.
    fn open_from_source(&self, source: &PartitionFileSource) -> Result<()>;

    /// Current byte offset in the data file used for min-heap IO scheduling.
    fn priority(&self) -> u64;

    /// Reads up to a full data region (or until `buffer_queue` empties) into the send queue.
    fn read_data(&self, buffer_queue: &BufferQueue, buffer_recycler: BufferRecycler) -> Result<()>;

    /// Grants `num_credit` additional credits to this stream.
    fn add_credit(&self, num_credit: i32);

    /// Current available credit count.
    fn credits(&self) -> i32;

    /// Emits queued buffers while credits remain, recycling the reader once drained & finished.
    fn send_data(&self);

    /// Notifies the consumer of an error (at most once) and recycles the reader.
    fn recycle_on_error(&self, err: &CelebornError);

    /// Releases queued buffers and optionally emits `PbBufferStreamEnd`.
    fn release(&self);

    /// Returns `true` once the reader is released and all in-use read buffers are returned.
    fn is_finished(&self) -> bool;

    /// Associated [`DiskFileInfo`].
    fn file_info(&self) -> &Arc<DiskFileInfo>;
}

// ---------------------------------------------------------------------------
// MapPartitionDataReader
// ---------------------------------------------------------------------------

struct ReaderIoState {
    is_open: bool,
    partition_data_reader: Option<Box<dyn PartitionDataReader>>,
    num_regions: i32,
    num_remaining_partitions: i32,
    current_data_region: i32,
    index_cursor: usize,
    data_consuming_offset: i64,
    current_partition_remaining_bytes: i64,
}

impl Default for ReaderIoState {
    fn default() -> Self {
        Self {
            is_open: false,
            partition_data_reader: None,
            num_regions: 0,
            num_remaining_partitions: 0,
            current_data_region: -1,
            index_cursor: 0,
            data_consuming_offset: 0,
            current_partition_remaining_bytes: 0,
        }
    }
}

/// Mutable send-queue and lifecycle state protected by [`MapPartitionDataReader`]'s `lock`.
pub struct ReaderSendState {
    pub buffers_to_send: VecDeque<RecyclableBuffer>,
    pub read_finished: bool,
    pub is_releasing: bool,
    pub is_released: bool,
    pub recycle_scheduled: bool,
    pub error_cause: Option<String>,
    pub error_notified: bool,
}

impl ReaderSendState {
    fn new() -> Self {
        Self {
            buffers_to_send: VecDeque::new(),
            read_finished: false,
            is_releasing: false,
            is_released: false,
            recycle_scheduled: false,
            error_cause: None,
            error_notified: false,
        }
    }

    /// Returns `true` if release has started or completed.
    #[inline]
    pub fn is_closing(&self) -> bool {
        self.is_releasing || self.is_released
    }
}

/// Shared lifecycle, channel, and buffer-accounting state owned by [`MapPartitionDataReader`]
/// via `Arc` so asynchronous transport write-completion callbacks can recycle read buffers,
/// decrement `num_in_use_buffers`, and invoke error cleanup upon actual socket write/flush
/// completion (mirroring Netty's `ChannelFutureListener` in `MapPartitionDataReader.java`).
struct ReaderCore {
    file_info: Arc<DiskFileInfo>,
    stream_id: i64,
    associated_channel: Arc<dyn CreditStreamChannel>,
    recycle_stream: RecycleStreamFn,
    state: Mutex<ReaderSendState>,
    num_in_use_buffers: AtomicI32,
}

impl ReaderCore {
    fn notify_error(&self, err: &CelebornError) {
        error!(
            file_path = %self.file_info.file_path(),
            remote = %self.associated_channel.remote_address(),
            stream_id = self.stream_id,
            error = %err,
            "Read file error"
        );
        if is_closed_channel_error(err) {
            return;
        }
        if self.associated_channel.is_active() {
            let formatted = format_transportable_error(err);
            if let Err(write_err) =
                self.associated_channel
                    .try_write_and_flush(RequestMessage::TransportableError(
                        TransportableError::new(self.stream_id, formatted),
                    ))
            {
                debug!(
                    stream_id = self.stream_id,
                    error = %write_err,
                    "Best-effort TransportableError send failed"
                );
            }
        }
    }

    fn release(&self) {
        let (should_send_stream_end, drained) = {
            let mut state = self.state.lock();
            if state.is_closing() {
                return;
            }
            state.is_releasing = true;
            let send_end = self.file_info.is_partition_split_enabled() && !state.error_notified;
            let drained: Vec<RecyclableBuffer> = state.buffers_to_send.drain(..).collect();
            (send_end, drained)
        };

        debug!(stream_id = self.stream_id, "release reader for stream");

        if should_send_stream_end {
            if let Err(err) = self
                .associated_channel
                .write_and_flush(build_buffer_stream_end_request(self.stream_id))
            {
                debug!(
                    stream_id = self.stream_id,
                    error = %err,
                    "Failed to send PbBufferStreamEnd on reader release"
                );
            }
        }

        if !drained.is_empty() {
            let mut data_buffer_in_use: i32 = 0;
            for buffer in drained {
                if buffer.is_data_buffer() {
                    data_buffer_in_use += 1;
                }
                buffer.recycle();
            }
            if data_buffer_in_use > 0 {
                self.num_in_use_buffers
                    .fetch_sub(data_buffer_in_use, Ordering::AcqRel);
            }
        }

        self.state.lock().is_released = true;
    }

    fn recycle(&self) {
        self.release();
        let should_schedule = {
            let mut state = self.state.lock();
            if !state.recycle_scheduled {
                state.recycle_scheduled = true;
                true
            } else {
                false
            }
        };
        if should_schedule {
            (self.recycle_stream)();
        }
    }

    fn recycle_on_error(&self, err: &CelebornError) {
        let should_notify = {
            let mut state = self.state.lock();
            if !state.error_notified {
                state.error_notified = true;
                state.error_cause = Some(err.to_string());
                true
            } else {
                false
            }
        };
        if should_notify {
            self.notify_error(err);
            self.recycle();
        }
    }

    /// Handles an outbound data-frame write failure upon completion: marks the reader closing
    /// and error-notified BEFORE recycling the failed in-flight buffer (preventing `recycle`
    /// from re-triggering disk reads on the failed reader), decrements `num_in_use_buffers`
    /// BEFORE invoking `recycle_stream`, and emits a best-effort `TransportableError` at most
    /// once without sending `PbBufferStreamEnd`.
    fn recycle_on_error_with_in_flight_buffer(
        &self,
        err: &CelebornError,
        in_flight_buffer: RecyclableBuffer,
        in_flight_is_data: bool,
    ) {
        let (should_notify, did_start_release, drained) = {
            let mut state = self.state.lock();
            let should_notify = if !state.error_notified {
                state.error_notified = true;
                state.error_cause = Some(err.to_string());
                true
            } else {
                false
            };
            let (did_start_release, drained) = if !state.is_closing() {
                state.is_releasing = true;
                (true, state.buffers_to_send.drain(..).collect::<Vec<_>>())
            } else {
                (false, Vec::new())
            };
            (should_notify, did_start_release, drained)
        };

        if should_notify {
            self.notify_error(err);
        }

        let mut data_buffer_in_use: i32 = i32::from(in_flight_is_data);
        in_flight_buffer.recycle();
        for buffer in drained {
            if buffer.is_data_buffer() {
                data_buffer_in_use += 1;
            }
            buffer.recycle();
        }
        if data_buffer_in_use > 0 {
            self.num_in_use_buffers
                .fetch_sub(data_buffer_in_use, Ordering::AcqRel);
        }

        let should_schedule = {
            let mut state = self.state.lock();
            if did_start_release {
                state.is_released = true;
            }
            if (should_notify || did_start_release) && !state.recycle_scheduled {
                state.recycle_scheduled = true;
                true
            } else {
                false
            }
        };
        if should_schedule {
            (self.recycle_stream)();
        }
    }
}

/// Per-stream reader over a subpartition range `[start_partition_index, end_partition_index]`
/// of a Celeborn map-partition file.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.storage.MapPartitionDataReader`.
pub struct MapPartitionDataReader {
    start_partition_index: i32,
    end_partition_index: i32,
    map_file_meta: MapFileMeta,
    core: Arc<ReaderCore>,

    io_state: Mutex<ReaderIoState>,
    send_lock: Mutex<()>,

    credits: AtomicI32,
    data_consuming_offset: AtomicU64,
    current_partition_remaining_bytes: AtomicI64,
}

impl fmt::Debug for MapPartitionDataReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MapPartitionDataReader")
            .field("start_partition_index", &self.start_partition_index)
            .field("end_partition_index", &self.end_partition_index)
            .field("stream_id", &self.core.stream_id)
            .field("credits", &self.credits.load(Ordering::Relaxed))
            .field(
                "num_in_use_buffers",
                &self.core.num_in_use_buffers.load(Ordering::Relaxed),
            )
            .field(
                "data_consuming_offset",
                &self.data_consuming_offset.load(Ordering::Relaxed),
            )
            .finish()
    }
}

impl fmt::Display for MapPartitionDataReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "DataPartitionReader{{startPartitionIndex={}, endPartitionIndex={}, streamId={}}}",
            self.start_partition_index, self.end_partition_index, self.core.stream_id
        )
    }
}

impl MapPartitionDataReader {
    /// Creates a new [`MapPartitionDataReader`] for subpartitions
    /// `[start_partition_index, end_partition_index]`.
    pub fn new(
        start_partition_index: i32,
        end_partition_index: i32,
        file_info: Arc<DiskFileInfo>,
        stream_id: i64,
        associated_channel: Arc<dyn CreditStreamChannel>,
        recycle_stream: RecycleStreamFn,
    ) -> Result<Self> {
        // Validate subpartition range early (matches Java allocating 16 * (end - start + 1)).
        let _ = index_buffer_size_for_range(start_partition_index, end_partition_index)?;
        let map_file_meta = file_info.map_file_meta().map_err(|err| {
            CelebornError::invalid_config(format!(
                "DiskFileInfo '{}' does not hold MapFileMeta: {err}",
                file_info.file_path()
            ))
        })?;
        Ok(Self {
            start_partition_index,
            end_partition_index,
            map_file_meta,
            core: Arc::new(ReaderCore {
                file_info,
                stream_id,
                associated_channel,
                recycle_stream,
                state: Mutex::new(ReaderSendState::new()),
                num_in_use_buffers: AtomicI32::new(0),
            }),
            io_state: Mutex::new(ReaderIoState::default()),
            send_lock: Mutex::new(()),
            credits: AtomicI32::new(0),
            data_consuming_offset: AtomicU64::new(0),
            current_partition_remaining_bytes: AtomicI64::new(0),
        })
    }

    /// Lazily opens this reader from a shared [`PartitionFileSource`].
    pub fn open_from_source(&self, source: &PartitionFileSource) -> Result<()> {
        if self.io_state.lock().is_open {
            return Ok(());
        }
        let reader: Box<dyn PartitionDataReader> = match source {
            PartitionFileSource::Local {
                data_file,
                index_file,
            } => Box::new(LocalPartitionDataReader::with_files_for_subpartitions(
                Arc::clone(&self.core.file_info),
                Arc::clone(data_file),
                Arc::clone(index_file),
                self.start_partition_index,
                self.end_partition_index,
            )?),
            PartitionFileSource::Remote {
                data_file,
                index_file,
                runtime_handle,
            } => Box::new(DfsPartitionDataReader::with_remote_files_for_subpartitions(
                Arc::clone(&self.core.file_info),
                Arc::clone(data_file),
                Arc::clone(index_file),
                self.start_partition_index,
                self.end_partition_index,
                runtime_handle.clone(),
            )?),
        };
        self.open_with_reader(reader)
    }

    /// Lazily opens this reader using a pre-constructed [`PartitionDataReader`] implementation.
    pub fn open_with_reader(&self, reader: Box<dyn PartitionDataReader>) -> Result<()> {
        let mut notify_empty_backlog = false;
        {
            let mut io = self.io_state.lock();
            if io.is_open {
                return Ok(());
            }

            let num_subpartitions = self.map_file_meta.num_sub_partitions();
            if num_subpartitions == 0 {
                let data_size = reader.data_file_size();
                if data_size == 0 {
                    warn!(
                        file_path = %self.core.file_info.file_path(),
                        stream_id = self.core.stream_id,
                        "Partition {} has numSubpartitions=0 and empty data file, this indicates a \
                         failed handshake before any data was written. Treating as empty partition.",
                        self.core.file_info.file_path()
                    );
                    io.partition_data_reader = Some(reader);
                    io.is_open = true;
                    self.close_reader();
                    notify_empty_backlog = true;
                } else {
                    return Err(CelebornError::file_corrupted(format!(
                        "Partition {} has numSubpartitions=0 but data file size is {}",
                        self.core.file_info.file_path(),
                        data_size
                    )));
                }
            } else if num_subpartitions < 0 {
                return Err(CelebornError::file_corrupted(format!(
                    "Partition {} has invalid negative numSubpartitions={}",
                    self.core.file_info.file_path(),
                    num_subpartitions
                )));
            } else {
                if self.end_partition_index >= num_subpartitions {
                    return Err(CelebornError::file_corrupted(format!(
                        "Subpartition range [{}, {}] out of bounds for numSubpartitions={} in {}",
                        self.start_partition_index,
                        self.end_partition_index,
                        num_subpartitions,
                        self.core.file_info.file_path()
                    )));
                }

                let index_region_size = self.get_index_region_size()?;
                let raw_regions = reader.index_file_size() / index_region_size;
                io.num_regions = i32::try_from(raw_regions).map_err(|_| {
                    CelebornError::file_corrupted(format!(
                        "Partition {} index region count {} exceeds i32::MAX",
                        self.core.file_info.file_path(),
                        raw_regions
                    ))
                })?;
                io.partition_data_reader = Some(reader);
                self.update_consuming_offset_locked(&mut io)?;
                io.is_open = true;
            }
        }

        if notify_empty_backlog {
            // Mark as finished and notify consumer with backlog=1 so they can complete normally.
            self.notify_backlog(1);
        }
        Ok(())
    }

    /// Computes `num_subpartitions * INDEX_ENTRY_SIZE` in bytes.
    pub fn get_index_region_size(&self) -> Result<u64> {
        let num_subpartitions =
            u64::try_from(self.map_file_meta.num_sub_partitions()).map_err(|_| {
                CelebornError::file_corrupted(format!(
                    "Partition {} has negative numSubpartitions",
                    self.core.file_info.file_path()
                ))
            })?;
        num_subpartitions
            .checked_mul(INDEX_ENTRY_SIZE as u64)
            .filter(|&sz| sz > 0)
            .ok_or_else(|| {
                CelebornError::file_corrupted(format!(
                    "Partition {} has invalid index region size",
                    self.core.file_info.file_path()
                ))
            })
    }

    /// Advances `(current_data_region, num_remaining_partitions, data_consuming_offset,
    /// current_partition_remaining_bytes)` to the next non-empty subpartition entry in
    /// `[start_partition_index, end_partition_index]`, or leaves remaining bytes at `0` at EOF.
    fn update_consuming_offset_locked(&self, io: &mut ReaderIoState) -> Result<()> {
        let index_region_size = self.get_index_region_size()?;
        let subpartition_count = self.end_partition_index - self.start_partition_index + 1;
        let reader = io.partition_data_reader.as_mut().ok_or_else(|| {
            CelebornError::runtime(format!(
                "MapPartitionDataReader {} is not open",
                self.core.stream_id
            ))
        })?;

        while io.current_partition_remaining_bytes == 0
            && (io.current_data_region < io.num_regions - 1 || io.num_remaining_partitions > 0)
        {
            if io.num_remaining_partitions <= 0 {
                io.current_data_region += 1;
                io.num_remaining_partitions = subpartition_count;
                io.index_cursor = 0;

                let region_offset = (io.current_data_region as u64)
                    .checked_mul(index_region_size)
                    .ok_or_else(|| {
                        CelebornError::file_corrupted(format!(
                            "File {} is corrupted",
                            self.core.file_info.file_path()
                        ))
                    })?;
                let sub_offset = (self.start_partition_index as u64)
                    .checked_mul(INDEX_ENTRY_SIZE as u64)
                    .ok_or_else(|| {
                        CelebornError::file_corrupted(format!(
                            "File {} is corrupted",
                            self.core.file_info.file_path()
                        ))
                    })?;
                let target_position = region_offset.checked_add(sub_offset).ok_or_else(|| {
                    CelebornError::file_corrupted(format!(
                        "File {} is corrupted",
                        self.core.file_info.file_path()
                    ))
                })?;
                reader.read_index_buffer(target_position)?;
            }

            let (data_offset, remaining_bytes) = reader.index_entry(io.index_cursor)?;
            io.index_cursor += 1;
            io.num_remaining_partitions -= 1;
            io.data_consuming_offset = data_offset;
            io.current_partition_remaining_bytes = remaining_bytes;

            let data_file_size = reader.data_file_size();
            debug!(
                stream_id = self.core.stream_id,
                data_file_size,
                data_consuming_offset = data_offset,
                current_partition_remaining_bytes = remaining_bytes,
                "readBuffer updateConsumingOffset"
            );

            let end_offset = data_offset
                .checked_add(remaining_bytes)
                .and_then(|v| u64::try_from(v).ok());
            if data_offset < 0
                || remaining_bytes < 0
                || end_offset.is_none_or(|end| end > data_file_size)
            {
                return Err(CelebornError::file_corrupted(format!(
                    "File {} is corrupted",
                    self.core.file_info.file_path()
                )));
            }
        }

        let published_offset = u64::try_from(io.data_consuming_offset).unwrap_or(0);
        self.data_consuming_offset
            .store(published_offset, Ordering::Release);
        self.current_partition_remaining_bytes
            .store(io.current_partition_remaining_bytes, Ordering::Release);
        Ok(())
    }

    /// Reads one map-partition record (16-byte header + payload) into `buffer` and updates
    /// consuming offsets.
    ///
    /// Returns `Ok(true)` if more data remains in the **same** data region, or `Ok(false)` if
    /// the current region has finished (either advancing to a new region or reaching EOF).
    fn read_buffer(&self, buffer: &mut BytesMut) -> Result<bool> {
        let mut io = self.io_state.lock();
        let res: Result<bool> = (|| {
            let offset_u64 = u64::try_from(io.data_consuming_offset).map_err(|_| {
                CelebornError::file_corrupted(format!(
                    "File {} is corrupted",
                    self.core.file_info.file_path()
                ))
            })?;
            let (read_size, new_pos, data_file_size) = {
                let reader = io.partition_data_reader.as_mut().ok_or_else(|| {
                    CelebornError::runtime(format!(
                        "MapPartitionDataReader {} is not open",
                        self.core.stream_id
                    ))
                })?;
                let read_size = reader.read_buffer(buffer, offset_u64)?;
                let new_pos = reader.position()?;
                (read_size, new_pos, reader.data_file_size())
            };

            let read_size_i64 = i64::try_from(read_size).map_err(|_| {
                CelebornError::file_corrupted(format!(
                    "File {} is corrupted",
                    self.core.file_info.file_path()
                ))
            })?;
            io.current_partition_remaining_bytes -= read_size_i64;
            io.data_consuming_offset = i64::try_from(new_pos).map_err(|_| {
                CelebornError::file_corrupted(format!(
                    "File {} is corrupted",
                    self.core.file_info.file_path()
                ))
            })?;
            self.data_consuming_offset.store(new_pos, Ordering::Release);
            self.current_partition_remaining_bytes
                .store(io.current_partition_remaining_bytes, Ordering::Release);

            debug!(
                stream_id = self.core.stream_id,
                remaining = io.current_partition_remaining_bytes,
                read_size,
                data_consuming_offset = io.data_consuming_offset,
                file_path = %self.core.file_info.file_path(),
                "readBuffer data"
            );

            if io.current_partition_remaining_bytes < 0 {
                return Err(CelebornError::file_corrupted(format!(
                    "File {} is corrupted",
                    self.core.file_info.file_path()
                )));
            } else if io.current_partition_remaining_bytes == 0 {
                debug!(
                    stream_id = self.core.stream_id,
                    data_file_size,
                    data_consuming_offset = io.data_consuming_offset,
                    remaining = io.current_partition_remaining_bytes,
                    "readBuffer end"
                );
                let prev_data_region = io.current_data_region;
                self.update_consuming_offset_locked(&mut io)?;
                return Ok(prev_data_region == io.current_data_region
                    && io.current_partition_remaining_bytes > 0);
            }

            debug!(
                stream_id = self.core.stream_id,
                data_file_size,
                data_consuming_offset = io.data_consuming_offset,
                remaining = io.current_partition_remaining_bytes,
                "readBuffer run"
            );
            Ok(true)
        })();

        if let Err(ref err) = res {
            error!(
                stream_id = self.core.stream_id,
                file_path = %self.core.file_info.file_path(),
                error = %err,
                "Failed to read partition file."
            );
            // Stop any further reads while leaving `release()` runnable by `recycle_on_error`
            // so queued `buffers_to_send` are always drained and recycled cleanly.
            self.core.state.lock().read_finished = true;
        }
        res
    }

    /// Adds `credit` to this reader's available send credits.
    #[inline]
    pub fn add_credit(&self, credit: i32) {
        self.credits.fetch_add(credit, Ordering::AcqRel);
    }

    /// Returns the current credit count.
    #[inline]
    pub fn credits(&self) -> i32 {
        self.credits.load(Ordering::Acquire)
    }

    /// Reads buffers from `buffer_queue` into the send queue until the current data region ends,
    /// the stream reaches EOF, or `buffer_queue` is temporarily exhausted.
    pub fn read_data(
        &self,
        buffer_queue: &BufferQueue,
        buffer_recycler: BufferRecycler,
    ) -> Result<()> {
        self.read_data_with(
            buffer_queue,
            buffer_recycler,
            |buffer, recycler| self.add_buffer(buffer, recycler),
            |num_data_buffers| self.try_notify_backlog(num_data_buffers),
        )
    }

    /// Extensible read loop used by both [`MapPartitionDataReader`] and
    /// `SegmentMapPartitionDataReader`.
    pub fn read_data_with<FAdd, FBacklog>(
        &self,
        buffer_queue: &BufferQueue,
        buffer_recycler: BufferRecycler,
        mut on_add_buffer: FAdd,
        mut on_notify_backlog: FBacklog,
    ) -> Result<()>
    where
        FAdd: FnMut(BytesMut, BufferRecycler) -> Result<()>,
        FBacklog: FnMut(i32),
    {
        let mut has_remaining = self.has_remaining();
        let mut continue_reading = has_remaining;
        let mut num_data_buffers: i32 = 0;

        while continue_reading {
            let Some(mut buffer) = buffer_queue.poll() else {
                // No buffers currently available; halt read and wait for next triggered read.
                break;
            };
            buffer.clear();
            self.core.num_in_use_buffers.fetch_add(1, Ordering::AcqRel);

            match self.read_buffer(&mut buffer) {
                Ok(should_continue) => {
                    continue_reading = should_continue;
                }
                Err(err) => {
                    buffer_recycler.recycle(buffer);
                    self.core.num_in_use_buffers.fetch_sub(1, Ordering::AcqRel);
                    return Err(err);
                }
            }

            has_remaining = self.has_remaining();
            on_add_buffer(buffer, buffer_recycler.clone())?;
            num_data_buffers = num_data_buffers.saturating_add(1);
        }

        if !has_remaining {
            self.close_reader();
        }

        on_notify_backlog(num_data_buffers);
        Ok(())
    }

    /// Sends a [`BacklogAnnouncement`] if `num_data_buffers > 0`.
    pub fn try_notify_backlog(&self, num_data_buffers: i32) {
        if num_data_buffers > 0 {
            self.notify_backlog(num_data_buffers);
        }
    }

    /// Queues a freshly read data buffer into `buffers_to_send` (with `sub_partition_id = -1`).
    ///
    /// If the reader is already released/releasing, recycles the buffer immediately, decrements
    /// `num_in_use_buffers`, and returns an error.
    pub fn add_buffer(&self, buffer: BytesMut, buffer_recycler: BufferRecycler) -> Result<()> {
        self.push_data_buffer(buffer, -1, buffer_recycler)
    }

    /// Queues a data buffer tagged with `sub_partition_id` into `buffers_to_send`.
    pub fn push_data_buffer(
        &self,
        buffer: BytesMut,
        sub_partition_id: i32,
        buffer_recycler: BufferRecycler,
    ) -> Result<()> {
        let closed_cause = {
            let mut state = self.core.state.lock();
            if !state.is_closing() {
                state.buffers_to_send.push_back(RecyclableBuffer::new(
                    buffer,
                    sub_partition_id,
                    buffer_recycler,
                ));
                return Ok(());
            }
            state.error_cause.clone()
        };

        buffer_recycler.recycle(buffer);
        self.core.num_in_use_buffers.fetch_sub(1, Ordering::AcqRel);
        let msg = match closed_cause {
            Some(cause) => format!("Partition reader has been failed or finished: {cause}"),
            None => "Partition reader has been failed or finished.".to_string(),
        };
        Err(CelebornError::runtime(msg))
    }

    /// Polls the next queued buffer if credits are available and the reader is not closing.
    pub fn fetch_buffer_to_send(&self) -> Option<RecyclableBuffer> {
        let mut state = self.core.state.lock();
        if !state.buffers_to_send.is_empty()
            && self.credits.load(Ordering::Acquire) > 0
            && !state.is_closing()
        {
            state.buffers_to_send.pop_front()
        } else {
            None
        }
    }

    /// Number of buffers currently queued in `buffers_to_send`.
    pub fn num_buffers_to_send(&self) -> usize {
        self.core.state.lock().buffers_to_send.len()
    }

    /// Drains queued buffers to the consumer while credits remain, then triggers reader
    /// recycling once reading is finished and the send queue is empty.
    pub fn send_data(&self) {
        let _send_guard = self.send_lock.lock();
        while let Some(buffer) = self.fetch_buffer_to_send() {
            self.send_data_internal(buffer);
        }
        self.try_recycle_reader();
    }

    /// Recycles this reader if reading has finished and no buffers remain queued to send.
    pub fn try_recycle_reader(&self) {
        let should_recycle = {
            let state = self.core.state.lock();
            if state.is_closing() {
                false
            } else {
                state.read_finished && state.buffers_to_send.is_empty()
            }
        };
        if should_recycle {
            self.recycle();
        }
    }

    /// Constructs the wire [`RequestMessage`] for a data buffer (`ReadData` by default).
    pub fn generate_read_data_message(
        &self,
        stream_id: i64,
        _sub_partition_id: i32,
        body: ManagedBuffer,
    ) -> RequestMessage {
        RequestMessage::ReadData(ReadData::new(stream_id, body))
    }

    /// Emits a single [`RecyclableBuffer`] using [`Self::generate_read_data_message`], tying
    /// buffer recycling, `num_in_use_buffers` decrement, and write-error propagation to outbound
    /// socket write/flush completion.
    pub fn send_data_internal(&self, buffer: RecyclableBuffer) {
        self.send_data_internal_with(buffer, |stream_id, sub_partition_id, body| {
            self.generate_read_data_message(stream_id, sub_partition_id, body)
        });
    }

    /// Emits a single [`RecyclableBuffer`] using a custom message builder (used by
    /// `SegmentMapPartitionDataReader` to emit `SubPartitionReadData`), tying buffer recycling,
    /// `num_in_use_buffers` decrement, and write-error propagation to write/flush completion.
    pub fn send_data_internal_with<F>(&self, buffer: RecyclableBuffer, build_msg: F)
    where
        F: FnOnce(i64, i32, ManagedBuffer) -> RequestMessage,
    {
        let readable_bytes = buffer.len();
        let sub_partition_id = buffer.sub_partition_id();
        let is_data = buffer.is_data_buffer();
        debug!(
            stream_id = self.core.stream_id,
            readable_bytes, "send data start"
        );

        // Copy only the readable bytes into an immutable `Bytes` frame so the original
        // `BytesMut` keeps its full allocation capacity when recycled to `BufferQueue` /
        // `ReadBufferDispatcher` (which accounts bytes using `BytesMut::capacity()`).
        let payload = buffer
            .as_bytes()
            .map(Bytes::copy_from_slice)
            .unwrap_or_default();
        let read_data = build_msg(
            self.core.stream_id,
            sub_partition_id,
            ManagedBuffer::from_bytes(payload),
        );

        let current_credit = self.credits.fetch_sub(1, Ordering::AcqRel) - 1;
        debug!(
            stream_id = self.core.stream_id,
            current_credit,
            "Current credit is {} after stream {}",
            current_credit,
            self.core.stream_id
        );

        let core = Arc::clone(&self.core);
        self.core.associated_channel.write_and_flush_with_callback(
            read_data,
            Box::new(move |write_result| match write_result {
                Ok(()) => {
                    debug!(stream_id = core.stream_id, readable_bytes, "send data end");
                    buffer.recycle();
                    if is_data {
                        core.num_in_use_buffers.fetch_sub(1, Ordering::AcqRel);
                    }
                }
                Err(err) => {
                    debug!(
                        stream_id = core.stream_id,
                        readable_bytes,
                        error = %err,
                        "send data end (failed)"
                    );
                    core.recycle_on_error_with_in_flight_buffer(&err, buffer, is_data);
                }
            }),
        );
    }

    /// Returns `true` if unread bytes remain in the current/subsequent partition regions.
    #[inline]
    pub fn has_remaining(&self) -> bool {
        self.current_partition_remaining_bytes
            .load(Ordering::Acquire)
            > 0
    }

    /// Sends a [`BacklogAnnouncement`] frame to the consumer.
    pub fn notify_backlog(&self, backlog: i32) {
        debug!(
            stream_id = self.core.stream_id,
            backlog, "stream manager backlog announcement"
        );
        if let Err(err) =
            self.core
                .associated_channel
                .write_and_flush(RequestMessage::BacklogAnnouncement(
                    BacklogAnnouncement::new(self.core.stream_id, backlog),
                ))
        {
            error!(
                stream_id = self.core.stream_id,
                backlog,
                error = %err,
                "send backlog {} to stream {} failed",
                backlog,
                self.core.stream_id
            );
        }
    }

    /// Best-effort notification of a stream error via [`TransportableError`].
    pub fn notify_error(&self, err: &CelebornError) {
        self.core.notify_error(err);
    }

    /// Returns the current data-file offset used to prioritize readers in ascending IO order.
    #[inline]
    pub fn priority(&self) -> u64 {
        self.data_consuming_offset.load(Ordering::Acquire)
    }

    /// Returns the associated [`DiskFileInfo`].
    #[inline]
    pub fn file_info(&self) -> &Arc<DiskFileInfo> {
        &self.core.file_info
    }

    /// Returns the associated [`MapFileMeta`].
    #[inline]
    pub fn map_file_meta(&self) -> &MapFileMeta {
        &self.map_file_meta
    }

    /// Returns this reader's stream ID.
    #[inline]
    pub fn stream_id(&self) -> i64 {
        self.core.stream_id
    }

    /// Returns the inclusive start subpartition index.
    #[inline]
    pub fn start_partition_index(&self) -> i32 {
        self.start_partition_index
    }

    /// Returns the inclusive end subpartition index.
    #[inline]
    pub fn end_partition_index(&self) -> i32 {
        self.end_partition_index
    }

    /// Returns the associated [`CreditStreamChannel`].
    #[inline]
    pub fn associated_channel(&self) -> &Arc<dyn CreditStreamChannel> {
        &self.core.associated_channel
    }

    /// Returns the current in-use read buffer count.
    #[inline]
    pub fn num_in_use_buffers(&self) -> i32 {
        self.core.num_in_use_buffers.load(Ordering::Acquire)
    }

    /// Returns the current data-region index (`-1` before opening or when `num_regions == 0`).
    pub fn current_data_region(&self) -> i32 {
        self.io_state.lock().current_data_region
    }

    /// Returns the total number of regions parsed from the index file.
    pub fn num_regions(&self) -> i32 {
        self.io_state.lock().num_regions
    }

    /// Returns the current byte offset in the data file.
    #[inline]
    pub fn data_consuming_offset(&self) -> u64 {
        self.data_consuming_offset.load(Ordering::Acquire)
    }

    /// Returns the remaining bytes in the current subpartition region entry.
    #[inline]
    pub fn current_partition_remaining_bytes(&self) -> i64 {
        self.current_partition_remaining_bytes
            .load(Ordering::Acquire)
    }

    /// Marks the reading half of this stream as complete.
    pub fn close_reader(&self) {
        self.core.state.lock().read_finished = true;
        debug!(stream_id = self.core.stream_id, "Closed read for stream");
    }

    /// Releases this reader and schedules stream cleanup via `recycle_stream` at most once.
    pub fn recycle(&self) {
        self.core.recycle();
    }

    /// Notifies the consumer of `err` (once), suppresses `PbBufferStreamEnd`, and recycles.
    pub fn recycle_on_error(&self, err: &CelebornError) {
        self.core.recycle_on_error(err);
    }

    /// Releases this reader: emits `PbBufferStreamEnd` (if partition split is enabled and no
    /// error occurred), recycles all unsent buffers in `buffers_to_send`, decrements
    /// `num_in_use_buffers`, and marks the reader released.
    pub fn release(&self) {
        self.core.release();
    }

    /// Returns `true` once [`Self::release`] has completed and every in-use buffer has been
    /// returned to the pool.
    pub fn is_finished(&self) -> bool {
        let state = self.core.state.lock();
        self.core.num_in_use_buffers.load(Ordering::Acquire) == 0 && state.is_released
    }

    /// Returns `true` if [`Self::release`] has started or completed.
    pub fn is_released(&self) -> bool {
        self.core.state.lock().is_closing()
    }

    /// Returns `true` if this reader has neither finished reading nor been released.
    pub fn should_read_data(&self) -> bool {
        let state = self.core.state.lock();
        !state.is_closing() && !state.read_finished
    }

    /// Acquires the send serialization lock (used by `SegmentMapPartitionDataReader`).
    pub fn lock_send(&self) -> parking_lot::MutexGuard<'_, ()> {
        self.send_lock.lock()
    }

    /// Acquires the send-queue & lifecycle state lock (used by `SegmentMapPartitionDataReader`).
    pub fn lock_state(&self) -> parking_lot::MutexGuard<'_, ReaderSendState> {
        self.core.state.lock()
    }
}

impl PartitionReaderHandle for MapPartitionDataReader {
    #[inline]
    fn as_any(&self) -> &dyn Any {
        self
    }

    #[inline]
    fn as_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
        self
    }

    #[inline]
    fn stream_id(&self) -> i64 {
        self.core.stream_id
    }

    #[inline]
    fn should_read_data(&self) -> bool {
        MapPartitionDataReader::should_read_data(self)
    }

    fn open_from_source(&self, source: &PartitionFileSource) -> Result<()> {
        MapPartitionDataReader::open_from_source(self, source)
    }

    #[inline]
    fn priority(&self) -> u64 {
        MapPartitionDataReader::priority(self)
    }

    fn read_data(&self, buffer_queue: &BufferQueue, buffer_recycler: BufferRecycler) -> Result<()> {
        MapPartitionDataReader::read_data(self, buffer_queue, buffer_recycler)
    }

    #[inline]
    fn add_credit(&self, num_credit: i32) {
        MapPartitionDataReader::add_credit(self, num_credit);
    }

    #[inline]
    fn credits(&self) -> i32 {
        MapPartitionDataReader::credits(self)
    }

    fn send_data(&self) {
        MapPartitionDataReader::send_data(self);
    }

    fn recycle_on_error(&self, err: &CelebornError) {
        MapPartitionDataReader::recycle_on_error(self, err);
    }

    fn release(&self) {
        MapPartitionDataReader::release(self);
    }

    fn is_finished(&self) -> bool {
        MapPartitionDataReader::is_finished(self)
    }

    #[inline]
    fn file_info(&self) -> &Arc<DiskFileInfo> {
        MapPartitionDataReader::file_info(self)
    }
}

// ---------------------------------------------------------------------------
// Min-Heap Priority Wrapper for Offset-Ordered IO Scheduling
// ---------------------------------------------------------------------------

struct PrioritizedReader {
    priority: u64,
    stream_id: i64,
    reader: Arc<dyn PartitionReaderHandle>,
}

impl PartialEq for PrioritizedReader {
    fn eq(&self, other: &Self) -> bool {
        self.priority == other.priority && self.stream_id == other.stream_id
    }
}

impl Eq for PrioritizedReader {}

impl PartialOrd for PrioritizedReader {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

impl Ord for PrioritizedReader {
    /// Reversed ordering so `BinaryHeap::pop()` yields the reader with the smallest
    /// `data_consuming_offset` first (matching Java's min-heap `PriorityQueue`).
    fn cmp(&self, other: &Self) -> CmpOrdering {
        other
            .priority
            .cmp(&self.priority)
            .then_with(|| other.stream_id.cmp(&self.stream_id))
    }
}

// ---------------------------------------------------------------------------
// Weak ReadBufferTargetChangeListener Adapter (Cycle-Free)
// ---------------------------------------------------------------------------

struct WeakTargetChangeListener {
    target: Weak<MapPartitionData>,
}

impl ReadBufferTargetChangeListener for WeakTargetChangeListener {
    fn on_change(&self, new_memory_target: i64) {
        if let Some(data) = self.target.upgrade() {
            data.on_change(new_memory_target);
        }
    }
}

// ---------------------------------------------------------------------------
// MapPartitionData
// ---------------------------------------------------------------------------

/// Active map-partition read coordinator managing a shared [`BufferQueue`], per-mount
/// [`ReadExecutor`], opened data/index handles, and all active [`MapPartitionDataReader`]s
/// serving consumers from the same map-partition file.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.storage.MapPartitionData`.
pub struct MapPartitionData {
    disk_file_info: Arc<DiskFileInfo>,
    map_file_meta: MapFileMeta,
    read_executor: Arc<ReadExecutor>,
    readers: DashMap<i64, Arc<dyn PartitionReaderHandle>>,
    file_source: RwLock<Option<PartitionFileSource>>,
    is_released: AtomicBool,
    buffer_queue: BufferQueue,
    buffer_queue_initialized: AtomicBool,
    memory_manager: Arc<MemoryManager>,
    recycle_stream: RecycleStreamByIdFn,
    min_read_buffers: usize,
    max_read_buffers: usize,
    min_buffers_to_trigger_read: usize,
    has_reading_task: AtomicBool,
    target_lock: Mutex<()>,
    read_lock: Mutex<()>,
    listener_id: Mutex<Option<ListenerId>>,
}

impl fmt::Debug for MapPartitionData {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MapPartitionData")
            .field("file_path", &self.disk_file_info.file_path())
            .field("readers", &self.readers.len())
            .field("is_released", &self.is_released.load(Ordering::Acquire))
            .field("buffer_queue", &self.buffer_queue)
            .finish()
    }
}

impl fmt::Display for MapPartitionData {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "MapPartitionData{{fileInfo={}}}",
            self.disk_file_info.file_path()
        )
    }
}

impl MapPartitionData {
    /// Opens `disk_file_info` (local disk or DFS via `remote_clients`), acquires the mount-point
    /// [`ReadExecutor`] from `storage_fetcher_pool`, registers with `memory_manager` for read
    /// buffer target updates, and returns an `Arc<MapPartitionData>`.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        min_read_buffers: usize,
        max_read_buffers: usize,
        storage_fetcher_pool: &StorageFetcherPool,
        threads_per_mount_point: usize,
        disk_file_info: Arc<DiskFileInfo>,
        recycle_stream: RecycleStreamByIdFn,
        min_buffers_to_trigger_read: usize,
        memory_manager: Arc<MemoryManager>,
        remote_clients: Option<&RemotePartitionClients>,
    ) -> Result<Arc<Self>> {
        let file_source = PartitionFileSource::open(&disk_file_info, remote_clients)?;
        Self::with_file_source(
            min_read_buffers,
            max_read_buffers,
            storage_fetcher_pool,
            threads_per_mount_point,
            disk_file_info,
            recycle_stream,
            min_buffers_to_trigger_read,
            memory_manager,
            file_source,
        )
    }

    /// Async variant of [`Self::new`] for opening remote HDFS/S3/OSS files without blocking an
    /// async worker thread.
    #[allow(clippy::too_many_arguments)]
    pub async fn open_async(
        min_read_buffers: usize,
        max_read_buffers: usize,
        storage_fetcher_pool: &StorageFetcherPool,
        threads_per_mount_point: usize,
        disk_file_info: Arc<DiskFileInfo>,
        recycle_stream: RecycleStreamByIdFn,
        min_buffers_to_trigger_read: usize,
        memory_manager: Arc<MemoryManager>,
        remote_clients: Option<&RemotePartitionClients>,
    ) -> Result<Arc<Self>> {
        let file_source = PartitionFileSource::open_async(&disk_file_info, remote_clients).await?;
        Self::with_file_source(
            min_read_buffers,
            max_read_buffers,
            storage_fetcher_pool,
            threads_per_mount_point,
            disk_file_info,
            recycle_stream,
            min_buffers_to_trigger_read,
            memory_manager,
            file_source,
        )
    }

    /// Constructs a [`MapPartitionData`] from an already-opened [`PartitionFileSource`].
    #[allow(clippy::too_many_arguments)]
    pub fn with_file_source(
        min_read_buffers: usize,
        max_read_buffers: usize,
        storage_fetcher_pool: &StorageFetcherPool,
        threads_per_mount_point: usize,
        disk_file_info: Arc<DiskFileInfo>,
        recycle_stream: RecycleStreamByIdFn,
        min_buffers_to_trigger_read: usize,
        memory_manager: Arc<MemoryManager>,
        file_source: PartitionFileSource,
    ) -> Result<Arc<Self>> {
        let map_file_meta = disk_file_info.map_file_meta().map_err(|err| {
            CelebornError::invalid_config(format!(
                "DiskFileInfo '{}' does not hold MapFileMeta: {err}",
                disk_file_info.file_path()
            ))
        })?;
        let mount_point = map_file_meta
            .mount_point()
            .unwrap_or_else(|| DEFAULT_MOUNT_POINT.to_string());
        let read_executor =
            storage_fetcher_pool.get_or_create(&mount_point, threads_per_mount_point);
        let buffer_queue = BufferQueue::new(Arc::clone(&memory_manager));

        let data = Arc::new(Self {
            disk_file_info,
            map_file_meta,
            read_executor,
            readers: DashMap::new(),
            file_source: RwLock::new(Some(file_source)),
            is_released: AtomicBool::new(false),
            buffer_queue,
            buffer_queue_initialized: AtomicBool::new(false),
            memory_manager: Arc::clone(&memory_manager),
            recycle_stream,
            min_read_buffers,
            max_read_buffers,
            min_buffers_to_trigger_read,
            has_reading_task: AtomicBool::new(false),
            target_lock: Mutex::new(()),
            read_lock: Mutex::new(()),
            listener_id: Mutex::new(None),
        });

        let initial_target = min_read_buffers.saturating_add(max_read_buffers) / 2 + 1;
        data.update_buffers_target(initial_target);
        debug!(
            file_path = %data.disk_file_info.file_path(),
            local_buffers_target = data.buffer_queue.get_local_buffers_target(),
            buffer_size = data.map_file_meta.buffer_size(),
            "read map partition"
        );

        let listener: Arc<dyn ReadBufferTargetChangeListener> =
            Arc::new(WeakTargetChangeListener {
                target: Arc::downgrade(&data),
            });
        let lid = memory_manager.add_read_buffer_target_change_listener(listener);
        *data.listener_id.lock() = Some(lid);

        Ok(data)
    }

    fn update_buffers_target(&self, buffers_target: usize) {
        let _guard = self.target_lock.lock();
        let mut current = buffers_target;
        if current < self.min_read_buffers {
            current = self.min_read_buffers;
        }
        if current > self.max_read_buffers {
            current = self.max_read_buffers;
        }
        self.buffer_queue.set_local_buffers_target(current);
    }

    /// Creates and registers a [`MapPartitionDataReader`] for `[start_sub_index, end_sub_index]`.
    pub fn setup_data_partition_reader(
        &self,
        start_sub_index: i32,
        end_sub_index: i32,
        stream_id: i64,
        channel: Arc<dyn CreditStreamChannel>,
    ) -> Result<Arc<MapPartitionDataReader>> {
        let recycle_cb = Arc::clone(&self.recycle_stream);
        let reader = Arc::new(MapPartitionDataReader::new(
            start_sub_index,
            end_sub_index,
            Arc::clone(&self.disk_file_info),
            stream_id,
            channel,
            Arc::new(move || recycle_cb(stream_id)),
        )?);
        self.readers.insert(
            stream_id,
            Arc::clone(&reader) as Arc<dyn PartitionReaderHandle>,
        );
        Ok(reader)
    }

    /// Registers a pre-constructed reader handle (used by `SegmentMapPartitionData`).
    pub fn insert_reader(&self, stream_id: i64, reader: Arc<dyn PartitionReaderHandle>) {
        self.readers.insert(stream_id, reader);
    }

    /// Requests the initial batch of read buffers from [`ReadBufferDispatcher`] on first stream
    /// registration, or triggers a read pass for subsequent streams sharing this partition.
    pub fn try_request_buffer_or_read(self: &Arc<Self>) {
        if self.is_released.load(Ordering::Acquire) {
            return;
        }
        if self.map_file_meta.buffer_size() <= 0 {
            // Failed-handshake / 0-bufferSize partitions have no buffers to allocate; trigger a
            // read pass directly so `open_from_source` emits empty-partition backlog or error.
            self.trigger_read();
            return;
        }
        if self
            .buffer_queue_initialized
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            self.request_buffers_from_queue();
        } else {
            self.trigger_read();
        }
    }

    fn request_buffers_from_queue(self: &Arc<Self>) {
        let buffer_size = self.map_file_meta.buffer_size();
        if buffer_size <= 0 {
            return;
        }
        let weak_self = Arc::downgrade(self);
        let mm = Arc::clone(&self.memory_manager);
        let listener: Arc<dyn ReadBufferListener> =
            Arc::new(move |result: MemoryResult<Vec<BytesMut>>| {
                if let Some(data) = weak_self.upgrade() {
                    data.on_buffer(result);
                } else if let Ok(buffers) = result {
                    for buf in buffers {
                        mm.recycle_read_buffer(buf);
                    }
                }
            });
        self.buffer_queue
            .try_apply_new_buffers(self.readers.len(), buffer_size as usize, listener);
    }

    #[inline]
    fn trigger_read_threshold(&self) -> usize {
        (self.buffer_queue.get_local_buffers_target() / 2 + 1).min(self.min_buffers_to_trigger_read)
    }

    /// Callback delivered by [`ReadBufferDispatcher`] when requested read buffers arrive or fail.
    pub fn on_buffer(self: &Arc<Self>, result: MemoryResult<Vec<BytesMut>>) {
        if self.is_released.load(Ordering::Acquire) {
            if let Ok(buffers) = result {
                for buf in buffers {
                    self.memory_manager.recycle_read_buffer(buf);
                }
            }
            return;
        }

        match result {
            Err(mem_err) => {
                let err = memory_error_to_celeborn_error(mem_err);
                let snapshot = self.snapshot_readers();
                for reader in snapshot {
                    reader.recycle_on_error(&err);
                }
            }
            Ok(buffers) => {
                self.buffer_queue.add(buffers);
                if self.buffer_queue.size() >= self.trigger_read_threshold() {
                    self.trigger_read();
                }
            }
        }
    }

    /// Returns a consumed read buffer to this partition's [`BufferQueue`] (or global pool if
    /// released or over target), re-triggering reads and buffer allocation as needed.
    pub fn recycle(self: &Arc<Self>, buffer: BytesMut) {
        if self.is_released.load(Ordering::Acquire) {
            self.memory_manager.recycle_read_buffer(buffer);
            return;
        }

        self.buffer_queue.recycle(buffer);

        if self.buffer_queue.size() >= self.trigger_read_threshold() {
            self.trigger_read();
        }

        self.request_buffers_from_queue();
    }

    /// Opens `reader` against this partition's shared [`PartitionFileSource`].
    pub fn open_reader(&self, reader: &dyn PartitionReaderHandle) -> Result<()> {
        let source = self
            .file_source
            .read()
            .clone()
            .ok_or_else(|| CelebornError::already_closed(format!("{self} has been closed")))?;
        reader.open_from_source(&source)
    }

    /// Serialized IO pass: opens eligible readers, sorts them in ascending `data_consuming_offset`
    /// order, and reads buffers from [`BufferQueue`] into each reader's send queue.
    pub fn read_buffers(self: &Arc<Self>) {
        let _read_guard = self.read_lock.lock();
        self.has_reading_task.store(false, Ordering::Release);
        if self.is_released.load(Ordering::Acquire) {
            return;
        }

        let snapshot = self.snapshot_readers();
        let mut sorted_readers: BinaryHeap<PrioritizedReader> =
            BinaryHeap::with_capacity(snapshot.len());

        for reader in &snapshot {
            if !reader.should_read_data() {
                continue;
            }
            if let Err(err) = self.open_reader(reader.as_ref()) {
                error!(
                    file_path = %self.disk_file_info.file_path(),
                    stream_id = reader.stream_id(),
                    error = %err,
                    "Fatal: failed to open partition reader"
                );
                for r in &snapshot {
                    r.recycle_on_error(&err);
                }
                return;
            }
            // Opening an empty `numSubpartitions == 0` partition may have already closed the reader.
            if reader.should_read_data() {
                sorted_readers.push(PrioritizedReader {
                    priority: reader.priority(),
                    stream_id: reader.stream_id(),
                    reader: Arc::clone(reader),
                });
            }
        }

        while self.buffer_queue.buffer_available() {
            let Some(item) = sorted_readers.pop() else {
                break;
            };
            let reader = item.reader;
            let buffer_recycler = self.make_buffer_recycler();
            match reader.read_data(&self.buffer_queue, buffer_recycler) {
                Ok(()) => {
                    // If the consumer already granted initial/early credits before buffers were
                    // read from disk, schedule `send_data()` so credited data never stalls.
                    if reader.credits() > 0 {
                        let reader_for_send = Arc::clone(&reader);
                        let _ = self.read_executor.submit(move || {
                            reader_for_send.send_data();
                        });
                    }
                }
                Err(err) => {
                    error!(
                        stream_id = reader.stream_id(),
                        error = %err,
                        "reader exception"
                    );
                    reader.recycle_on_error(&err);
                }
            }
        }
    }

    /// Creates a cycle-safe [`BufferRecycler`] returning buffers to [`Self::recycle`] (or
    /// directly to [`MemoryManager`] if this [`MapPartitionData`] has already been dropped).
    pub fn make_buffer_recycler(self: &Arc<Self>) -> BufferRecycler {
        let weak_self = Arc::downgrade(self);
        let mm = Arc::clone(&self.memory_manager);
        BufferRecycler::new(move |buf: BytesMut| {
            if let Some(data) = weak_self.upgrade() {
                data.recycle(buf);
            } else {
                mm.recycle_read_buffer(buf);
            }
        })
    }

    /// Adds `num_credit` to the reader for `stream_id` and schedules asynchronous `send_data()`.
    pub fn add_reader_credit(&self, num_credit: i32, stream_id: i64) {
        if let Some(stream_reader) = self.get_stream_reader(stream_id) {
            stream_reader.add_credit(num_credit);
            let _ = self.read_executor.submit(move || {
                stream_reader.send_data();
            });
        }
    }

    /// Coalesced trigger submitting at most one pending [`Self::read_buffers`] task onto the
    /// mount-point [`ReadExecutor`].
    pub fn trigger_read(self: &Arc<Self>) {
        if self.is_released.load(Ordering::Acquire) {
            return;
        }
        if self
            .has_reading_task
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            let weak_self = Arc::downgrade(self);
            let submitted = self.read_executor.submit(move || {
                if let Some(data) = weak_self.upgrade() {
                    data.read_buffers();
                }
            });
            if !submitted {
                self.has_reading_task.store(false, Ordering::Release);
            }
        }
    }

    /// Looks up a registered reader handle by `stream_id`.
    pub fn get_stream_reader(&self, stream_id: i64) -> Option<Arc<dyn PartitionReaderHandle>> {
        self.readers.get(&stream_id).map(|r| Arc::clone(&*r))
    }

    /// Looks up a registered reader handle by `stream_id` and downcasts it to concrete type `T`.
    pub fn get_typed_reader<T: PartitionReaderHandle + 'static>(
        &self,
        stream_id: i64,
    ) -> Option<Arc<T>> {
        self.get_stream_reader(stream_id)?
            .as_any_arc()
            .downcast::<T>()
            .ok()
    }

    /// Looks up a registered [`MapPartitionDataReader`] by `stream_id` (returning `None` if
    /// missing or if the reader is a different concrete type).
    pub fn get_map_reader(&self, stream_id: i64) -> Option<Arc<MapPartitionDataReader>> {
        self.get_typed_reader::<MapPartitionDataReader>(stream_id)
    }

    /// Releases the reader for `stream_id` and removes it once all in-use buffers are returned.
    ///
    /// Returns `true` if the reader is finished and removed (or was already absent), or `false`
    /// if in-flight buffers are still draining and `CreditStreamManager` should retry cleanup.
    pub fn release_reader(&self, stream_id: i64) -> bool {
        let Some(reader) = self.get_stream_reader(stream_id) else {
            return true;
        };
        reader.release();
        if reader.is_finished() {
            debug!(stream_id, "release all for stream");
            self.readers.remove(&stream_id);
            true
        } else {
            false
        }
    }

    /// Closes this partition: releases the [`BufferQueue`], drops opened file handles, and
    /// unregisters from [`MemoryManager`].
    pub fn close(&self) {
        if self.is_released.swap(true, Ordering::AcqRel) {
            return;
        }
        debug!(
            file_path = %self.disk_file_info.file_path(),
            "release map data partition"
        );
        self.buffer_queue.release();
        *self.file_source.write() = None;
        if let Some(lid) = self.listener_id.lock().take() {
            self.memory_manager
                .remove_read_buffer_target_change_listener_by_id(lid);
        }
    }

    /// Handles [`MemoryManager`] per-partition read-buffer memory budget changes by updating the
    /// local target and trimming excess idle buffers back to the global pool.
    pub fn on_change(&self, new_memory_target: i64) {
        let buf_size = self.map_file_meta.buffer_size();
        let target = if buf_size > 0 && new_memory_target > 0 {
            ((new_memory_target as f64) / (buf_size as f64)).ceil() as usize
        } else {
            0
        };
        self.update_buffers_target(target);
        self.buffer_queue.trim();
    }

    /// Snapshot of currently registered reader handles without holding `DashMap` locks.
    pub fn snapshot_readers(&self) -> Vec<Arc<dyn PartitionReaderHandle>> {
        self.readers
            .iter()
            .map(|entry| Arc::clone(entry.value()))
            .collect()
    }

    /// Returns a reference to the underlying `DashMap` of active readers.
    #[inline]
    pub fn readers(&self) -> &DashMap<i64, Arc<dyn PartitionReaderHandle>> {
        &self.readers
    }

    /// Number of currently active readers on this partition.
    #[inline]
    pub fn reader_count(&self) -> usize {
        self.readers.len()
    }

    /// Returns `true` if no active readers remain.
    #[inline]
    pub fn is_readers_empty(&self) -> bool {
        self.readers.is_empty()
    }

    /// Returns the associated [`DiskFileInfo`].
    #[inline]
    pub fn disk_file_info(&self) -> &Arc<DiskFileInfo> {
        &self.disk_file_info
    }

    /// Returns the associated [`MapFileMeta`].
    #[inline]
    pub fn map_file_meta(&self) -> &MapFileMeta {
        &self.map_file_meta
    }

    /// Returns the mount-point [`ReadExecutor`].
    #[inline]
    pub fn read_executor(&self) -> &Arc<ReadExecutor> {
        &self.read_executor
    }

    /// Returns a reference to this partition's [`BufferQueue`].
    #[inline]
    pub fn buffer_queue(&self) -> &BufferQueue {
        &self.buffer_queue
    }

    /// Returns the associated [`MemoryManager`].
    #[inline]
    pub fn memory_manager(&self) -> &Arc<MemoryManager> {
        &self.memory_manager
    }

    /// Returns the `recycle_stream` callback.
    #[inline]
    pub fn recycle_stream_fn(&self) -> &RecycleStreamByIdFn {
        &self.recycle_stream
    }

    /// Returns `true` once [`Self::close`] has been called.
    #[inline]
    pub fn is_released(&self) -> bool {
        self.is_released.load(Ordering::Acquire)
    }
}

impl Drop for MapPartitionData {
    fn drop(&mut self) {
        self.close();
    }
}

fn memory_error_to_celeborn_error(err: MemoryError) -> CelebornError {
    match err {
        MemoryError::Closed => CelebornError::already_closed(err.to_string()),
        other => CelebornError::celeborn_io(other.to_string()),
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
    use celeborn_common::conf::CelebornConf;
    use celeborn_common::transport_conf::TransportConf;
    use celeborn_proto::domain::{StorageType, UserIdentifier};
    use celeborn_proto::file_meta::FileMeta;
    use celeborn_storage::memory::MemoryManagerOptions;
    use celeborn_storage::remote::RemoteStorageResult;
    use celeborn_transport::client::ConnectionOptions;
    use celeborn_transport::protocol::TransportFrameDecoder;
    use futures::future::BoxFuture;
    use tempfile::tempdir;
    use tokio::io::AsyncReadExt;

    use crate::readers::HEADER_BUFFER_SIZE;

    // -----------------------------------------------------------------------
    // Test Utilities
    // -----------------------------------------------------------------------

    #[derive(Default)]
    struct RecordingChannel {
        messages: Mutex<Vec<RequestMessage>>,
        active: AtomicBool,
        fail_next_reads: AtomicUsize,
        fail_all: AtomicBool,
        fail_closed: AtomicBool,
    }

    impl RecordingChannel {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                messages: Mutex::new(Vec::new()),
                active: AtomicBool::new(true),
                fail_next_reads: AtomicUsize::new(0),
                fail_all: AtomicBool::new(false),
                fail_closed: AtomicBool::new(false),
            })
        }

        fn messages(&self) -> Vec<RequestMessage> {
            self.messages.lock().clone()
        }

        fn message_count(&self) -> usize {
            self.messages.lock().len()
        }

        fn set_active(&self, active: bool) {
            self.active.store(active, Ordering::Release);
        }

        fn fail_next_read_data(&self, count: usize) {
            self.fail_next_reads.store(count, Ordering::Release);
        }

        fn set_fail_closed(&self, fail_closed: bool) {
            self.fail_closed.store(fail_closed, Ordering::Release);
        }
    }

    impl CreditStreamChannel for RecordingChannel {
        fn write_and_flush(&self, msg: RequestMessage) -> Result<()> {
            if self.fail_closed.load(Ordering::Acquire) {
                return Err(CelebornError::already_closed("simulated closed channel"));
            }
            if self.fail_all.load(Ordering::Acquire) {
                return Err(CelebornError::celeborn_io(
                    "simulated transport write error",
                ));
            }
            if matches!(msg, RequestMessage::ReadData(_)) {
                let prev = self.fail_next_reads.load(Ordering::Acquire);
                if prev > 0
                    && self
                        .fail_next_reads
                        .compare_exchange(prev, prev - 1, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                {
                    return Err(CelebornError::celeborn_io(
                        "simulated ReadData write failure",
                    ));
                }
            }
            self.messages.lock().push(msg);
            Ok(())
        }

        fn is_active(&self) -> bool {
            self.active.load(Ordering::Acquire)
        }

        fn remote_address(&self) -> String {
            "127.0.0.1:4242".to_string()
        }

        fn channel_id(&self) -> usize {
            self as *const Self as usize
        }
    }

    struct InMemoryRemoteFile {
        path: String,
        bytes: Bytes,
    }

    impl InMemoryRemoteFile {
        fn new(path: impl Into<String>, bytes: Vec<u8>) -> Arc<Self> {
            Arc::new(Self {
                path: path.into(),
                bytes: Bytes::from(bytes),
            })
        }
    }

    impl RemotePartitionFile for InMemoryRemoteFile {
        fn path(&self) -> &str {
            &self.path
        }

        fn file_length(&self) -> u64 {
            self.bytes.len() as u64
        }

        fn read_range<'a>(
            &'a self,
            offset: u64,
            len: usize,
        ) -> BoxFuture<'a, RemoteStorageResult<Bytes>> {
            let bytes = self.bytes.clone();
            Box::pin(async move {
                let start = offset as usize;
                if start >= bytes.len() || len == 0 {
                    return Ok(Bytes::new());
                }
                let end = start.saturating_add(len).min(bytes.len());
                Ok(bytes.slice(start..end))
            })
        }
    }

    fn encode_record(
        subpartition_id: i32,
        attempt_id: i32,
        batch_id: i32,
        payload: &[u8],
    ) -> Vec<u8> {
        let mut out = vec![0u8; HEADER_BUFFER_SIZE + payload.len()];
        BigEndian::write_i32(&mut out[0..4], subpartition_id);
        BigEndian::write_i32(&mut out[4..8], attempt_id);
        BigEndian::write_i32(&mut out[8..12], batch_id);
        BigEndian::write_i32(&mut out[12..16], payload.len() as i32);
        out[HEADER_BUFFER_SIZE..].copy_from_slice(payload);
        out
    }

    type SubpartitionRecords = Vec<(i32, Vec<u8>)>;
    type RegionRecords = Vec<SubpartitionRecords>;

    /// Builds `(data_bytes, index_bytes)` from `regions[region][subpartition] = Vec<(batch_id, payload)>`.
    fn build_map_partition_bytes(
        num_subpartitions: usize,
        regions: &[RegionRecords],
    ) -> (Vec<u8>, Vec<u8>) {
        let mut data = Vec::new();
        let mut index = Vec::new();
        for region in regions {
            assert_eq!(region.len(), num_subpartitions);
            for (sub_id, records) in region.iter().enumerate() {
                let start_offset = data.len() as i64;
                for (batch_id, payload) in records {
                    let rec = encode_record(sub_id as i32, 0, *batch_id, payload);
                    data.extend_from_slice(&rec);
                }
                let length = data.len() as i64 - start_offset;
                let mut entry = [0u8; INDEX_ENTRY_SIZE];
                BigEndian::write_i64(&mut entry[0..8], start_offset);
                BigEndian::write_i64(&mut entry[8..16], length);
                index.extend_from_slice(&entry);
            }
        }
        (data, index)
    }

    fn write_partition_files(
        dir: &Path,
        name: &str,
        data: &[u8],
        index: &[u8],
        buffer_size: i32,
        num_subpartitions: i32,
        split_enabled: bool,
    ) -> Arc<DiskFileInfo> {
        let data_path = dir.join(name);
        let index_path = format!("{}.index", data_path.display());
        fs::write(&data_path, data).unwrap();
        fs::write(&index_path, index).unwrap();

        let meta = MapFileMeta::new(buffer_size, num_subpartitions);
        meta.set_mount_point("mnt-test");
        Arc::new(DiskFileInfo::new(
            UserIdentifier::default(),
            split_enabled,
            FileMeta::Map(meta),
            data_path.to_string_lossy().to_string(),
            StorageType::Hdd,
        ))
    }

    fn test_memory_manager(max_direct_memory: i64) -> Arc<MemoryManager> {
        let conf = CelebornConf::new();
        conf.set("celeborn.worker.memory.readBuffer.allocationWait", "5ms")
            .unwrap();
        conf.set("celeborn.worker.memory.readBuffer.processTimeout", "2s")
            .unwrap();
        let opts = MemoryManagerOptions {
            max_direct_memory: Some(max_direct_memory),
            start_background_tasks: false,
            ..Default::default()
        };
        MemoryManager::with_options(&conf, opts).unwrap()
    }

    fn wait_until(timeout: Duration, mut pred: impl FnMut() -> bool) -> bool {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if pred() {
                return true;
            }
            thread::sleep(Duration::from_millis(5));
        }
        pred()
    }

    fn decode_stream_end(msg: &RequestMessage) -> Option<PbBufferStreamEnd> {
        let RequestMessage::RpcRequest(rpc) = msg else {
            return None;
        };
        let bytes = rpc.body.to_bytes().ok()?;
        let tm = TransportMessage::from_bytes(bytes).ok()?;
        if tm.message_type() != Some(ProtoMessageType::BufferStreamEnd) {
            return None;
        }
        tm.parse_payload::<PbBufferStreamEnd>().ok()
    }

    // -----------------------------------------------------------------------
    // Tests
    // -----------------------------------------------------------------------

    #[test]
    fn multi_region_subpartition_slice_strict_credit_and_backlog_flow() {
        let dir = tempdir().unwrap();
        // 3 subpartitions, 2 regions; reader selects subpartitions [1..=2].
        // Subpartition 1 is empty in region 1 to verify skipping 0-length index entries.
        let regions = vec![
            vec![
                vec![(0, b"r0-s0-skip".to_vec())],
                vec![(1, b"r0-s1-b1".to_vec()), (2, b"r0-s1-b2".to_vec())],
                vec![(3, b"r0-s2-b3".to_vec())],
            ],
            vec![
                vec![(4, b"r1-s0-skip".to_vec())],
                vec![],
                vec![(5, b"r1-s2-b5".to_vec())],
            ],
        ];
        let (data_bytes, index_bytes) = build_map_partition_bytes(3, &regions);
        let file_info = write_partition_files(
            dir.path(),
            "map_part_0",
            &data_bytes,
            &index_bytes,
            256,
            3,
            true,
        );

        let mm = test_memory_manager(16 * 1024 * 1024);
        let pool = StorageFetcherPool::new();
        let recycled_streams = Arc::new(Mutex::new(Vec::<i64>::new()));
        let recycled_clone = Arc::clone(&recycled_streams);

        let part_data = MapPartitionData::new(
            2,
            4,
            &pool,
            2,
            file_info,
            Arc::new(move |sid| recycled_clone.lock().push(sid)),
            1,
            Arc::clone(&mm),
            None,
        )
        .unwrap();

        let channel = RecordingChannel::new();
        let stream_id = 1001;
        let reader = part_data
            .setup_data_partition_reader(1, 2, stream_id, Arc::clone(&channel) as _)
            .unwrap();

        // Trigger initial buffer allocation & read with 0 credits.
        part_data.try_request_buffer_or_read();

        // Region 0 has 3 records for subpartitions [1..=2] -> expect BacklogAnnouncement(3) and 0 ReadData.
        assert!(wait_until(Duration::from_secs(3), || {
            channel.message_count() >= 1
        }));
        thread::sleep(Duration::from_millis(30));
        let msgs = channel.messages();
        assert_eq!(msgs.len(), 1);
        assert_eq!(
            msgs[0],
            RequestMessage::BacklogAnnouncement(BacklogAnnouncement::new(stream_id, 3))
        );
        assert_eq!(reader.num_buffers_to_send(), 3);
        assert!(reader.has_remaining());

        // Grant credit 1 -> strictly 1 ReadData emitted!
        part_data.add_reader_credit(1, stream_id);
        assert!(wait_until(Duration::from_secs(3), || {
            channel
                .messages()
                .iter()
                .filter(|m| matches!(m, RequestMessage::ReadData(_)))
                .count()
                == 1
        }));
        thread::sleep(Duration::from_millis(20));
        let read_count = channel
            .messages()
            .iter()
            .filter(|m| matches!(m, RequestMessage::ReadData(_)))
            .count();
        assert_eq!(read_count, 1);

        // Grant remaining credits for region 0 (2) + region 1 (1) = 3 credits.
        part_data.add_reader_credit(3, stream_id);

        // Expect all 4 ReadData frames in exact region/subpartition order + PbBufferStreamEnd + recycle callback.
        assert!(wait_until(Duration::from_secs(3), || {
            !recycled_streams.lock().is_empty()
        }));

        let final_msgs = channel.messages();
        let mut received_payloads = Vec::new();
        let mut total_backlog = 0;
        let mut stream_ends = Vec::new();
        for msg in &final_msgs {
            match msg {
                RequestMessage::ReadData(rd) => {
                    assert_eq!(rd.stream_id, stream_id);
                    let raw = rd.body.to_bytes().unwrap();
                    received_payloads.push(raw[HEADER_BUFFER_SIZE..].to_vec());
                }
                RequestMessage::BacklogAnnouncement(b) => {
                    assert_eq!(b.stream_id, stream_id);
                    total_backlog += b.backlog;
                }
                other => {
                    if let Some(end) = decode_stream_end(other) {
                        stream_ends.push(end);
                    }
                }
            }
        }

        assert_eq!(
            received_payloads,
            vec![
                b"r0-s1-b1".to_vec(),
                b"r0-s1-b2".to_vec(),
                b"r0-s2-b3".to_vec(),
                b"r1-s2-b5".to_vec(),
            ]
        );
        assert_eq!(total_backlog, 4);
        assert_eq!(stream_ends.len(), 1);
        assert_eq!(stream_ends[0].stream_id, stream_id);
        assert_eq!(stream_ends[0].stream_type, StreamType::CreditStream as i32);
        assert_eq!(*recycled_streams.lock(), vec![stream_id]);

        // Release reader & close partition -> all buffers returned to MemoryManager (zero leak).
        assert!(part_data.release_reader(stream_id));
        assert!(part_data.is_readers_empty());
        part_data.close();
        pool.shutdown(Duration::from_secs(2));
        assert_eq!(mm.get_read_buffer_counter(), 0);
        assert_eq!(mm.get_allocated_read_buffers(), 0);
        mm.close();
    }

    #[test]
    fn split_disabled_omits_buffer_stream_end() {
        let dir = tempdir().unwrap();
        let regions = vec![vec![vec![(0, b"only-record".to_vec())]]];
        let (data_bytes, index_bytes) = build_map_partition_bytes(1, &regions);
        let file_info = write_partition_files(
            dir.path(),
            "map_no_split",
            &data_bytes,
            &index_bytes,
            128,
            1,
            false,
        );

        let mm = test_memory_manager(8 * 1024 * 1024);
        let pool = StorageFetcherPool::new();
        let recycled = Arc::new(AtomicBool::new(false));
        let recycled_c = Arc::clone(&recycled);
        let part_data = MapPartitionData::new(
            1,
            2,
            &pool,
            1,
            file_info,
            Arc::new(move |_| recycled_c.store(true, Ordering::Release)),
            1,
            Arc::clone(&mm),
            None,
        )
        .unwrap();

        let channel = RecordingChannel::new();
        part_data
            .setup_data_partition_reader(0, 0, 77, Arc::clone(&channel) as _)
            .unwrap();
        part_data.try_request_buffer_or_read();
        part_data.add_reader_credit(2, 77);

        assert!(wait_until(Duration::from_secs(3), || {
            recycled.load(Ordering::Acquire)
        }));
        let msgs = channel.messages();
        assert!(msgs
            .iter()
            .any(|m| matches!(m, RequestMessage::ReadData(_))));
        assert!(msgs.iter().all(|m| decode_stream_end(m).is_none()));

        assert!(part_data.release_reader(77));
        part_data.close();
        pool.shutdown(Duration::from_secs(2));
        assert_eq!(mm.get_read_buffer_counter(), 0);
        mm.close();
    }

    #[test]
    fn empty_partition_num_subpartitions_zero_notifies_backlog_one_and_completes() {
        let dir = tempdir().unwrap();
        let file_info = write_partition_files(dir.path(), "empty_zero_sub", &[], &[], 0, 0, true);

        let mm = test_memory_manager(8 * 1024 * 1024);
        let pool = StorageFetcherPool::new();
        let recycled = Arc::new(AtomicBool::new(false));
        let recycled_c = Arc::clone(&recycled);

        let part_data = MapPartitionData::new(
            1,
            2,
            &pool,
            1,
            file_info,
            Arc::new(move |_| recycled_c.store(true, Ordering::Release)),
            1,
            Arc::clone(&mm),
            None,
        )
        .unwrap();

        let channel = RecordingChannel::new();
        part_data
            .setup_data_partition_reader(0, 0, 501, Arc::clone(&channel) as _)
            .unwrap();
        part_data.try_request_buffer_or_read();

        assert!(wait_until(Duration::from_secs(3), || {
            channel
                .messages()
                .contains(&RequestMessage::BacklogAnnouncement(
                    BacklogAnnouncement::new(501, 1),
                ))
        }));

        // Client grants 1 credit -> stream ends cleanly with PbBufferStreamEnd.
        part_data.add_reader_credit(1, 501);
        assert!(wait_until(Duration::from_secs(3), || {
            recycled.load(Ordering::Acquire)
        }));

        let ends: Vec<_> = channel
            .messages()
            .iter()
            .filter_map(decode_stream_end)
            .collect();
        assert_eq!(ends.len(), 1);
        assert_eq!(ends[0].stream_id, 501);

        assert!(part_data.release_reader(501));
        part_data.close();
        pool.shutdown(Duration::from_secs(2));
        mm.close();
    }

    #[test]
    fn corrupted_num_subpartitions_zero_with_nonempty_data_emits_transportable_error() {
        let dir = tempdir().unwrap();
        let file_info = write_partition_files(
            dir.path(),
            "corrupt_zero_sub",
            b"unexpected-bytes",
            &[],
            0,
            0,
            true,
        );

        let mm = test_memory_manager(8 * 1024 * 1024);
        let pool = StorageFetcherPool::new();
        let recycled = Arc::new(AtomicBool::new(false));
        let recycled_c = Arc::clone(&recycled);

        let part_data = MapPartitionData::new(
            1,
            2,
            &pool,
            1,
            file_info,
            Arc::new(move |_| recycled_c.store(true, Ordering::Release)),
            1,
            Arc::clone(&mm),
            None,
        )
        .unwrap();

        let channel = RecordingChannel::new();
        part_data
            .setup_data_partition_reader(0, 0, 502, Arc::clone(&channel) as _)
            .unwrap();
        part_data.try_request_buffer_or_read();

        assert!(wait_until(Duration::from_secs(3), || {
            recycled.load(Ordering::Acquire)
        }));

        let msgs = channel.messages();
        let errors: Vec<_> = msgs
            .iter()
            .filter_map(|m| match m {
                RequestMessage::TransportableError(e) => Some(e),
                _ => None,
            })
            .collect();
        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].stream_id, 502);
        assert!(errors[0]
            .error_message_str()
            .contains("PartitionUnRetryAbleException"));
        assert!(errors[0].error_message_str().contains("numSubpartitions=0"));
        assert!(msgs.iter().all(|m| decode_stream_end(m).is_none()));

        assert!(part_data.release_reader(502));
        part_data.close();
        pool.shutdown(Duration::from_secs(2));
        mm.close();
    }

    #[test]
    fn corrupted_index_and_record_length_propagate_error_and_recycle_all_buffers() {
        let dir = tempdir().unwrap();
        // Record 0 is valid (length 22), but index declares only 20 bytes -> remaining becomes -2!
        let rec = encode_record(0, 0, 0, b"123456"); // 16 + 6 = 22 bytes
        let mut bad_index = vec![0u8; INDEX_ENTRY_SIZE];
        BigEndian::write_i64(&mut bad_index[0..8], 0);
        BigEndian::write_i64(&mut bad_index[8..16], 20); // 2 bytes short of record size

        let file_info =
            write_partition_files(dir.path(), "corrupt_len", &rec, &bad_index, 256, 1, true);

        let mm = test_memory_manager(8 * 1024 * 1024);
        let pool = StorageFetcherPool::new();
        let recycled = Arc::new(AtomicBool::new(false));
        let recycled_c = Arc::clone(&recycled);

        let part_data = MapPartitionData::new(
            2,
            2,
            &pool,
            1,
            file_info,
            Arc::new(move |_| recycled_c.store(true, Ordering::Release)),
            1,
            Arc::clone(&mm),
            None,
        )
        .unwrap();

        let channel = RecordingChannel::new();
        let reader = part_data
            .setup_data_partition_reader(0, 0, 601, Arc::clone(&channel) as _)
            .unwrap();
        part_data.try_request_buffer_or_read();

        assert!(wait_until(Duration::from_secs(3), || {
            recycled.load(Ordering::Acquire)
        }));
        assert_eq!(reader.num_in_use_buffers(), 0);
        assert!(reader.is_finished());

        let msgs = channel.messages();
        let err_frame = msgs
            .iter()
            .find_map(|m| match m {
                RequestMessage::TransportableError(e) => Some(e),
                _ => None,
            })
            .expect("expected TransportableError");
        assert_eq!(err_frame.stream_id, 601);
        assert!(err_frame
            .error_message_str()
            .contains("PartitionUnRetryAbleException"));
        assert!(msgs.iter().all(|m| decode_stream_end(m).is_none()));

        assert!(part_data.release_reader(601));
        part_data.close();
        pool.shutdown(Duration::from_secs(2));
        assert_eq!(mm.get_read_buffer_counter(), 0);
        mm.close();
    }

    #[test]
    fn channel_write_failure_recycles_buffers_and_suppresses_error_when_closed() {
        let dir = tempdir().unwrap();
        let regions = vec![vec![vec![(0, b"buf-a".to_vec()), (1, b"buf-b".to_vec())]]];
        let (data_bytes, index_bytes) = build_map_partition_bytes(1, &regions);
        let file_info = write_partition_files(
            dir.path(),
            "write_fail",
            &data_bytes,
            &index_bytes,
            128,
            1,
            true,
        );

        let mm = test_memory_manager(8 * 1024 * 1024);
        let pool = StorageFetcherPool::new();
        let recycled = Arc::new(AtomicBool::new(false));
        let recycled_c = Arc::clone(&recycled);

        let part_data = MapPartitionData::new(
            2,
            4,
            &pool,
            1,
            file_info,
            Arc::new(move |_| recycled_c.store(true, Ordering::Release)),
            1,
            Arc::clone(&mm),
            None,
        )
        .unwrap();

        let channel = RecordingChannel::new();
        let reader = part_data
            .setup_data_partition_reader(0, 0, 701, Arc::clone(&channel) as _)
            .unwrap();
        part_data.try_request_buffer_or_read();
        assert!(wait_until(Duration::from_secs(3), || {
            reader.num_buffers_to_send() == 2
        }));

        // Fail the first ReadData write while channel is still active -> TransportableError sent,
        // remaining queued buffer drained & recycled, no PbBufferStreamEnd.
        channel.fail_next_read_data(1);
        part_data.add_reader_credit(2, 701);

        assert!(wait_until(Duration::from_secs(3), || {
            recycled.load(Ordering::Acquire)
        }));
        assert_eq!(reader.num_in_use_buffers(), 0);
        assert!(reader.is_finished());

        let msgs = channel.messages();
        assert!(msgs
            .iter()
            .any(|m| matches!(m, RequestMessage::TransportableError(e) if e.stream_id == 701)));
        assert!(msgs.iter().all(|m| decode_stream_end(m).is_none()));

        assert!(part_data.release_reader(701));
        part_data.close();
        pool.shutdown(Duration::from_secs(2));
        assert_eq!(mm.get_read_buffer_counter(), 0);

        // Now test closed-channel error suppression directly on a reader.
        let closed_channel = RecordingChannel::new();
        closed_channel.set_fail_closed(true);
        closed_channel.set_active(false);
        let reader2 = MapPartitionDataReader::new(
            0,
            0,
            Arc::clone(part_data.disk_file_info()),
            702,
            Arc::clone(&closed_channel) as _,
            Arc::new(|| {}),
        )
        .unwrap();
        reader2.recycle_on_error(&CelebornError::already_closed("closed"));
        assert!(closed_channel.messages().is_empty());
        assert!(reader2.is_finished());
        mm.close();
    }

    #[test]
    fn on_buffer_error_notifies_all_readers_and_on_change_trims_buffer_queue() {
        let dir = tempdir().unwrap();
        let regions = vec![vec![vec![(0, b"x".to_vec())]]];
        let (data_bytes, index_bytes) = build_map_partition_bytes(1, &regions);
        let file_info = write_partition_files(
            dir.path(),
            "dynamic_target",
            &data_bytes,
            &index_bytes,
            1024,
            1,
            true,
        );

        let mm = test_memory_manager(16 * 1024 * 1024);
        let pool = StorageFetcherPool::new();
        let part_data = MapPartitionData::new(
            2,
            8,
            &pool,
            1,
            file_info,
            Arc::new(|_| {}),
            10,
            Arc::clone(&mm),
            None,
        )
        .unwrap();

        // Initial target = (2 + 8) / 2 + 1 = 6.
        assert_eq!(part_data.buffer_queue().get_local_buffers_target(), 6);

        // Deliver 6 buffers directly via `on_buffer`.
        // Note: `trigger_read_threshold() == min(6 / 2 + 1, 10) == 4`, so `on_buffer` submits a
        // background `read_buffers()` task to the single-threaded `ReadExecutor` while `readers`
        // is still empty. Drain that task via a FIFO barrier before registering readers below so
        // it cannot wake up concurrently with `on_buffer(Err)` and `release_reader`.
        let bufs: Vec<BytesMut> = (0..6).map(|_| BytesMut::with_capacity(1024)).collect();
        mm.change_read_buffer_counter(6 * 1024);
        part_data.on_buffer(Ok(bufs));
        let (tx, rx) = std::sync::mpsc::channel();
        assert!(part_data.read_executor().submit(move || {
            let _ = tx.send(());
        }));
        rx.recv_timeout(Duration::from_secs(3))
            .expect("initial read_buffers task should complete");
        assert_eq!(part_data.buffer_queue().size(), 6);

        // Shrink memory target to 2048 bytes (= 2 buffers) -> trims 4 buffers back to global pool!
        part_data.on_change(2048);
        assert_eq!(part_data.buffer_queue().get_local_buffers_target(), 2);
        assert_eq!(part_data.buffer_queue().size(), 2);
        assert_eq!(part_data.buffer_queue().num_buffers_occupied(), 2);

        // Lower bound clamping to min_read_buffers=2, upper bound clamping to max_read_buffers=8.
        part_data.on_change(512);
        assert_eq!(part_data.buffer_queue().get_local_buffers_target(), 2);
        part_data.on_change(100 * 1024);
        assert_eq!(part_data.buffer_queue().get_local_buffers_target(), 8);

        // Register two readers and inject an allocation timeout error via `on_buffer(Err)`.
        let ch1 = RecordingChannel::new();
        let ch2 = RecordingChannel::new();
        part_data
            .setup_data_partition_reader(0, 0, 801, Arc::clone(&ch1) as _)
            .unwrap();
        part_data
            .setup_data_partition_reader(0, 0, 802, Arc::clone(&ch2) as _)
            .unwrap();

        part_data.on_buffer(Err(MemoryError::Timeout("alloc timeout".to_string())));

        for (ch, sid) in [(&ch1, 801), (&ch2, 802)] {
            let msgs = ch.messages();
            assert!(msgs
                .iter()
                .any(|m| matches!(m, RequestMessage::TransportableError(e) if e.stream_id == sid)));
        }

        assert!(part_data.release_reader(801));
        assert!(part_data.release_reader(802));
        part_data.close();
        pool.shutdown(Duration::from_secs(2));
        assert_eq!(mm.get_read_buffer_counter(), 0);
        mm.close();
    }

    #[test]
    fn multiple_readers_scheduled_in_ascending_data_offset_order() {
        let dir = tempdir().unwrap();
        // Subpartition 0 starts at offset 0; subpartition 1 starts at higher offset.
        let regions = vec![vec![
            vec![(0, b"first-offset-data".to_vec())],
            vec![(1, b"second-offset-data".to_vec())],
        ]];
        let (data_bytes, index_bytes) = build_map_partition_bytes(2, &regions);
        let file_info = write_partition_files(
            dir.path(),
            "offset_order",
            &data_bytes,
            &index_bytes,
            256,
            2,
            true,
        );

        let mm = test_memory_manager(8 * 1024 * 1024);
        let pool = StorageFetcherPool::new();
        let part_data = MapPartitionData::new(
            1,
            1,
            &pool,
            1,
            file_info,
            Arc::new(|_| {}),
            10, // disable auto trigger so we drive `read_buffers` deterministically
            Arc::clone(&mm),
            None,
        )
        .unwrap();

        let ch_high = RecordingChannel::new();
        let ch_low = RecordingChannel::new();
        // Register high-offset reader (subpartition 1) BEFORE low-offset reader (subpartition 0).
        let reader_high = part_data
            .setup_data_partition_reader(1, 1, 10, Arc::clone(&ch_high) as _)
            .unwrap();
        let reader_low = part_data
            .setup_data_partition_reader(0, 0, 20, Arc::clone(&ch_low) as _)
            .unwrap();

        // Supply exactly 1 buffer so only the highest-priority (lowest offset) reader can read.
        part_data
            .buffer_queue()
            .add(vec![BytesMut::with_capacity(256)]);
        mm.change_read_buffer_counter(256);

        part_data.read_buffers();

        assert_eq!(reader_low.num_buffers_to_send(), 1);
        assert_eq!(reader_high.num_buffers_to_send(), 0);
        assert!(reader_low.priority() < reader_high.priority() || !reader_low.has_remaining());

        // Supply a second buffer -> now high-offset reader reads.
        part_data
            .buffer_queue()
            .add(vec![BytesMut::with_capacity(256)]);
        mm.change_read_buffer_counter(256);
        part_data.read_buffers();
        assert_eq!(reader_high.num_buffers_to_send(), 1);

        assert!(part_data.release_reader(10));
        assert!(part_data.release_reader(20));
        part_data.close();
        pool.shutdown(Duration::from_secs(2));
        assert_eq!(mm.get_read_buffer_counter(), 0);
        mm.close();
    }

    #[test]
    fn remote_dfs_partition_file_source_streams_end_to_end() {
        let regions = vec![
            vec![vec![(0, b"dfs-r0".to_vec())]],
            vec![vec![(1, b"dfs-r1".to_vec())]],
        ];
        let (data_bytes, index_bytes) = build_map_partition_bytes(1, &regions);

        let meta = MapFileMeta::new(256, 1);
        meta.set_mount_point("s3-mount");
        let file_info = Arc::new(DiskFileInfo::new(
            UserIdentifier::default(),
            true,
            FileMeta::Map(meta),
            "s3://bucket/app/map_part_0",
            StorageType::S3,
        ));
        let source = PartitionFileSource::Remote {
            data_file: InMemoryRemoteFile::new("s3://bucket/app/map_part_0", data_bytes),
            index_file: InMemoryRemoteFile::new("s3://bucket/app/map_part_0.index", index_bytes),
            runtime_handle: None,
        };

        let mm = test_memory_manager(8 * 1024 * 1024);
        let pool = StorageFetcherPool::new();
        let recycled = Arc::new(AtomicBool::new(false));
        let recycled_c = Arc::clone(&recycled);

        let part_data = MapPartitionData::with_file_source(
            2,
            4,
            &pool,
            1,
            file_info,
            Arc::new(move |_| recycled_c.store(true, Ordering::Release)),
            1,
            Arc::clone(&mm),
            source,
        )
        .unwrap();

        let channel = RecordingChannel::new();
        part_data
            .setup_data_partition_reader(0, 0, 901, Arc::clone(&channel) as _)
            .unwrap();
        part_data.try_request_buffer_or_read();
        part_data.add_reader_credit(4, 901);

        assert!(wait_until(Duration::from_secs(3), || {
            recycled.load(Ordering::Acquire)
        }));

        let payloads: Vec<Vec<u8>> = channel
            .messages()
            .iter()
            .filter_map(|m| match m {
                RequestMessage::ReadData(rd) => {
                    Some(rd.body.to_bytes().unwrap()[HEADER_BUFFER_SIZE..].to_vec())
                }
                _ => None,
            })
            .collect();
        assert_eq!(payloads, vec![b"dfs-r0".to_vec(), b"dfs-r1".to_vec()]);

        assert!(part_data.release_reader(901));
        part_data.close();
        pool.shutdown(Duration::from_secs(2));
        assert_eq!(mm.get_read_buffer_counter(), 0);
        mm.close();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn transport_client_wire_encoding_roundtrip_for_credit_stream_frames() {
        let dir = tempdir().unwrap();
        let regions = vec![vec![vec![(0, b"wire-payload".to_vec())]]];
        let (data_bytes, index_bytes) = build_map_partition_bytes(1, &regions);
        let file_info = write_partition_files(
            dir.path(),
            "wire_part",
            &data_bytes,
            &index_bytes,
            256,
            1,
            true,
        );

        let (server_io, mut client_io) = tokio::io::duplex(64 * 1024);
        let tconf = TransportConf::new("fetch", CelebornConf::new());
        let client = TransportClient::from_stream(
            server_io,
            tconf.clone(),
            None,
            None,
            ConnectionOptions::default(),
        );

        let mm = test_memory_manager(8 * 1024 * 1024);
        let pool = StorageFetcherPool::new();
        let recycled = Arc::new(AtomicBool::new(false));
        let recycled_c = Arc::clone(&recycled);

        let part_data = MapPartitionData::new(
            2,
            2,
            &pool,
            1,
            file_info,
            Arc::new(move |_| recycled_c.store(true, Ordering::Release)),
            1,
            Arc::clone(&mm),
            None,
        )
        .unwrap();

        let stream_id = 4242;
        let reader = part_data
            .setup_data_partition_reader(0, 0, stream_id, Arc::new(client.clone()))
            .unwrap();
        part_data.try_request_buffer_or_read();
        part_data.add_reader_credit(2, stream_id);

        // Decode frames emitted over the wire by `TransportClient`.
        let mut decoder = TransportFrameDecoder::from_transport_conf(&tconf);
        let mut wire_buf = BytesMut::new();
        let mut decoded_msgs = Vec::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);

        while decoded_msgs.len() < 3 && tokio::time::Instant::now() < deadline {
            let mut tmp = [0u8; 4096];
            let read_res =
                tokio::time::timeout(Duration::from_millis(200), client_io.read(&mut tmp)).await;
            if let Ok(Ok(n)) = read_res {
                if n == 0 {
                    break;
                }
                wire_buf.extend_from_slice(&tmp[..n]);
                decoded_msgs.extend(decoder.decode_all(&mut wire_buf).unwrap());
            }
        }

        assert_eq!(decoded_msgs.len(), 3, "decoded_msgs={decoded_msgs:?}");
        assert_eq!(
            decoded_msgs[0],
            Message::Request(RequestMessage::BacklogAnnouncement(
                BacklogAnnouncement::new(stream_id, 1)
            ))
        );
        match &decoded_msgs[1] {
            Message::Request(RequestMessage::ReadData(rd)) => {
                assert_eq!(rd.stream_id, stream_id);
                let body = rd.body.to_bytes().unwrap();
                assert_eq!(&body[HEADER_BUFFER_SIZE..], b"wire-payload");
            }
            other => panic!("expected ReadData frame, got {other:?}"),
        }
        match &decoded_msgs[2] {
            Message::Request(req) => {
                let end = decode_stream_end(req).expect("expected PbBufferStreamEnd RpcRequest");
                assert_eq!(end.stream_id, stream_id);
                assert_eq!(end.stream_type, StreamType::CreditStream as i32);
            }
            other => panic!("expected RpcRequest(PbBufferStreamEnd), got {other:?}"),
        }

        let finish_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while !(recycled.load(Ordering::Acquire) && reader.is_finished())
            && tokio::time::Instant::now() < finish_deadline
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(recycled.load(Ordering::Acquire) && reader.is_finished());
        assert_eq!(reader.num_in_use_buffers(), 0);
        assert!(part_data.release_reader(stream_id));
        part_data.close();
        client.close();
        pool.shutdown(Duration::from_secs(2));
        assert_eq!(mm.get_read_buffer_counter(), 0);
        mm.close();
    }

    #[test]
    fn buffer_recycling_streams_many_records_with_small_buffer_pool() {
        let dir = tempdir().unwrap();
        // 3 regions x 4 records = 12 records, streamed with only 2 read buffers allocated!
        let mut regions = Vec::new();
        let mut expected = Vec::new();
        for r in 0..3 {
            let mut sub_records = Vec::new();
            for b in 0..4 {
                let payload = format!("region-{r}-batch-{b}-payload").into_bytes();
                expected.push(payload.clone());
                sub_records.push((r * 10 + b, payload));
            }
            regions.push(vec![sub_records]);
        }
        let (data_bytes, index_bytes) = build_map_partition_bytes(1, &regions);
        let file_info = write_partition_files(
            dir.path(),
            "recycle_loop",
            &data_bytes,
            &index_bytes,
            256,
            1,
            true,
        );

        let mm = test_memory_manager(8 * 1024 * 1024);
        let pool = StorageFetcherPool::new();
        let recycled = Arc::new(AtomicBool::new(false));
        let recycled_c = Arc::clone(&recycled);

        let part_data = MapPartitionData::new(
            2,
            2,
            &pool,
            2,
            file_info,
            Arc::new(move |_| recycled_c.store(true, Ordering::Release)),
            1,
            Arc::clone(&mm),
            None,
        )
        .unwrap();

        let channel = RecordingChannel::new();
        let stream_id = 1234;
        let _ = part_data
            .setup_data_partition_reader(0, 0, stream_id, Arc::clone(&channel) as _)
            .unwrap();
        assert!(part_data.get_map_reader(stream_id).is_some());
        assert!(part_data.get_map_reader(9999).is_none());

        part_data.try_request_buffer_or_read();
        // Feed credits incrementally as backlogs arrive to exercise multiple recycle/read cycles.
        let mut granted_credits = 0usize;
        let deadline = Instant::now() + Duration::from_secs(5);
        while !recycled.load(Ordering::Acquire) && Instant::now() < deadline {
            let total_backlog: usize = channel
                .messages()
                .iter()
                .filter_map(|m| match m {
                    RequestMessage::BacklogAnnouncement(b) => Some(b.backlog as usize),
                    _ => None,
                })
                .sum();
            if total_backlog > granted_credits {
                let delta = (total_backlog - granted_credits) as i32;
                granted_credits = total_backlog;
                part_data.add_reader_credit(delta, stream_id);
            }
            thread::sleep(Duration::from_millis(5));
        }

        assert!(recycled.load(Ordering::Acquire));
        let received: Vec<Vec<u8>> = channel
            .messages()
            .iter()
            .filter_map(|m| match m {
                RequestMessage::ReadData(rd) => {
                    Some(rd.body.to_bytes().unwrap()[HEADER_BUFFER_SIZE..].to_vec())
                }
                _ => None,
            })
            .collect();
        assert_eq!(received, expected);
        assert!(mm.get_allocated_read_buffers() <= 2);

        assert!(part_data.release_reader(stream_id));
        part_data.close();
        pool.shutdown(Duration::from_secs(2));
        assert_eq!(mm.get_read_buffer_counter(), 0);
        assert_eq!(mm.get_allocated_read_buffers(), 0);
        mm.close();
    }

    #[test]
    fn zero_region_empty_partition_and_out_of_bounds_index_handling() {
        let dir = tempdir().unwrap();
        // Empty 0-region partition with num_subpartitions = 2.
        let empty_info = write_partition_files(dir.path(), "zero_regions", &[], &[], 256, 2, true);
        let mm = test_memory_manager(8 * 1024 * 1024);
        let pool = StorageFetcherPool::new();
        let recycled = Arc::new(AtomicBool::new(false));
        let recycled_c = Arc::clone(&recycled);

        let part_data = MapPartitionData::new(
            1,
            2,
            &pool,
            1,
            empty_info,
            Arc::new(move |_| recycled_c.store(true, Ordering::Release)),
            1,
            Arc::clone(&mm),
            None,
        )
        .unwrap();

        let ch = RecordingChannel::new();
        part_data
            .setup_data_partition_reader(0, 1, 2001, Arc::clone(&ch) as _)
            .unwrap();
        part_data.try_request_buffer_or_read();
        part_data.add_reader_credit(1, 2001);

        assert!(wait_until(Duration::from_secs(3), || {
            recycled.load(Ordering::Acquire)
        }));
        assert!(ch.messages().iter().any(|m| decode_stream_end(m).is_some()));
        assert!(part_data.release_reader(2001));
        part_data.close();

        // Out-of-bounds index entry (offset + length > data file size).
        let mut oob_index = vec![0u8; INDEX_ENTRY_SIZE];
        BigEndian::write_i64(&mut oob_index[0..8], 0);
        BigEndian::write_i64(&mut oob_index[8..16], 4096);
        let oob_info =
            write_partition_files(dir.path(), "oob_index", b"short", &oob_index, 256, 1, true);
        let recycled_oob = Arc::new(AtomicBool::new(false));
        let recycled_oob_c = Arc::clone(&recycled_oob);
        let oob_part = MapPartitionData::new(
            1,
            2,
            &pool,
            1,
            oob_info,
            Arc::new(move |_| recycled_oob_c.store(true, Ordering::Release)),
            1,
            Arc::clone(&mm),
            None,
        )
        .unwrap();

        let ch_oob = RecordingChannel::new();
        oob_part
            .setup_data_partition_reader(0, 0, 2002, Arc::clone(&ch_oob) as _)
            .unwrap();
        oob_part.try_request_buffer_or_read();

        assert!(wait_until(Duration::from_secs(3), || {
            recycled_oob.load(Ordering::Acquire)
        }));
        assert!(ch_oob
            .messages()
            .iter()
            .any(|m| matches!(m, RequestMessage::TransportableError(e) if e.stream_id == 2002)));
        assert!(oob_part.release_reader(2002));
        oob_part.close();

        pool.shutdown(Duration::from_secs(2));
        assert_eq!(mm.get_read_buffer_counter(), 0);
        mm.close();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn transport_client_backpressure_on_full_outbound_queue_and_write_completion_recycling() {
        let dir = tempdir().unwrap();
        let num_records = 20usize;
        let mut sub_records = Vec::with_capacity(num_records);
        let mut expected_payloads = Vec::with_capacity(num_records);
        for idx in 0..num_records {
            let payload = vec![b'A' + (idx % 26) as u8; 192];
            expected_payloads.push(payload.clone());
            sub_records.push((idx as i32, payload));
        }
        let regions = vec![vec![sub_records]];
        let (data_bytes, index_bytes) = build_map_partition_bytes(1, &regions);
        let file_info = write_partition_files(
            dir.path(),
            "backpressure_wire",
            &data_bytes,
            &index_bytes,
            512,
            1,
            true,
        );

        // Tight 256-byte pipe + tiny 2-frame outbound queue so ReadExecutor + high credits
        // decisively fill both the TCP/pipe buffer and outbound_tx while the consumer is paused.
        let (server_io, mut client_io) = tokio::io::duplex(256);
        let conf = CelebornConf::new();
        let tconf = TransportConf::new("fetch", conf);
        let client = TransportClient::from_stream(
            server_io,
            tconf.clone(),
            None,
            None,
            ConnectionOptions {
                outbound_queue_capacity: 2,
                ..Default::default()
            },
        );

        let mm = test_memory_manager(8 * 1024 * 1024);
        let pool = StorageFetcherPool::new();
        let recycled = Arc::new(AtomicBool::new(false));
        let recycled_c = Arc::clone(&recycled);

        let part_data = MapPartitionData::new(
            2,
            4,
            &pool,
            1,
            file_info,
            Arc::new(move |_| recycled_c.store(true, Ordering::Release)),
            1,
            Arc::clone(&mm),
            None,
        )
        .unwrap();

        let stream_id = 7777;
        let reader = part_data
            .setup_data_partition_reader(0, 0, stream_id, Arc::new(client.clone()))
            .unwrap();

        // Grant all credits up front while the consumer half is NOT reading yet.
        part_data.try_request_buffer_or_read();
        part_data.add_reader_credit(num_records as i32, stream_id);

        // Give ReadExecutor time to fill the 256-byte pipe and 2-slot outbound queue.
        tokio::time::sleep(Duration::from_millis(80)).await;

        // Buffers MUST remain in-use until socket write+flush completes, and bounded backpressure
        // MUST NOT abort the healthy stream with "Outbound transport queue is full".
        assert!(
            reader.num_in_use_buffers() > 0,
            "in-flight read buffers must not recycle before socket write+flush completes"
        );
        assert!(
            !reader.is_released(),
            "healthy backpressured stream must NOT be aborted when outbound queue fills"
        );
        assert!(!recycled.load(Ordering::Acquire));

        // Now drain all frames from the consumer side and verify every single record arrives intact.
        let mut decoder = TransportFrameDecoder::from_transport_conf(&tconf);
        let mut raw_buf = BytesMut::new();
        let mut received_payloads = Vec::new();
        let mut saw_stream_end = false;
        let mut saw_error = false;
        let mut tmp = [0u8; 4096];

        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while !saw_stream_end && tokio::time::Instant::now() < deadline {
            let n = tokio::time::timeout(Duration::from_secs(5), client_io.read(&mut tmp))
                .await
                .expect("timed out reading backpressured frames")
                .expect("duplex read");
            assert!(n > 0, "unexpected EOF before PbBufferStreamEnd");
            raw_buf.extend_from_slice(&tmp[..n]);
            for msg in decoder.decode_all(&mut raw_buf).unwrap() {
                match msg {
                    Message::Request(RequestMessage::ReadData(rd)) => {
                        assert_eq!(rd.stream_id, stream_id);
                        let bytes = rd.body.to_bytes().unwrap();
                        received_payloads.push(bytes[HEADER_BUFFER_SIZE..].to_vec());
                    }
                    Message::Request(RequestMessage::TransportableError(_)) => {
                        saw_error = true;
                    }
                    Message::Request(req) if decode_stream_end(&req).is_some() => {
                        let end = decode_stream_end(&req).unwrap();
                        assert_eq!(end.stream_id, stream_id);
                        saw_stream_end = true;
                    }
                    _ => {}
                }
            }
        }

        assert!(
            !saw_error,
            "backpressured stream must not emit TransportableError"
        );
        assert!(
            saw_stream_end,
            "must receive PbBufferStreamEnd after all ReadData frames"
        );
        assert_eq!(received_payloads, expected_payloads);

        assert!(wait_until(Duration::from_secs(3), || {
            recycled.load(Ordering::Acquire) && reader.is_finished()
        }));
        assert_eq!(reader.num_in_use_buffers(), 0);
        assert!(part_data.release_reader(stream_id));
        part_data.close();
        client.close();
        pool.shutdown(Duration::from_secs(2));
        assert_eq!(mm.get_read_buffer_counter(), 0);
        mm.close();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn transport_client_async_write_failure_propagates_to_recycle_on_error_and_recycles_buffers(
    ) {
        use std::pin::Pin;
        use std::task::{Context, Poll};
        use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

        /// Stream wrapper that allows initial bytes (e.g. BacklogAnnouncement) through and then
        /// fails asynchronously inside `run_writer_loop` once `fail_writes` is enabled.
        struct FailingWriteStream {
            inner: tokio::io::DuplexStream,
            fail_writes: Arc<AtomicBool>,
        }

        impl AsyncRead for FailingWriteStream {
            fn poll_read(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
                buf: &mut ReadBuf<'_>,
            ) -> Poll<io::Result<()>> {
                Pin::new(&mut self.inner).poll_read(cx, buf)
            }
        }

        impl AsyncWrite for FailingWriteStream {
            fn poll_write(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
                buf: &[u8],
            ) -> Poll<io::Result<usize>> {
                if self.fail_writes.load(Ordering::Acquire) {
                    return Poll::Ready(Err(io::Error::other("injected async socket write fault")));
                }
                Pin::new(&mut self.inner).poll_write(cx, buf)
            }

            fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                if self.fail_writes.load(Ordering::Acquire) {
                    return Poll::Ready(Err(io::Error::other("injected async socket flush fault")));
                }
                Pin::new(&mut self.inner).poll_flush(cx)
            }

            fn poll_shutdown(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<io::Result<()>> {
                Pin::new(&mut self.inner).poll_shutdown(cx)
            }
        }

        let dir = tempdir().unwrap();
        let regions = vec![vec![vec![
            (0, b"rec-0".to_vec()),
            (1, b"rec-1".to_vec()),
            (2, b"rec-2".to_vec()),
        ]]];
        let (data_bytes, index_bytes) = build_map_partition_bytes(1, &regions);
        let file_info = write_partition_files(
            dir.path(),
            "async_write_fail",
            &data_bytes,
            &index_bytes,
            256,
            1,
            true,
        );

        let (server_duplex, _client_duplex) = tokio::io::duplex(4096);
        let fail_writes = Arc::new(AtomicBool::new(false));
        let failing_stream = FailingWriteStream {
            inner: server_duplex,
            fail_writes: Arc::clone(&fail_writes),
        };

        let conf = CelebornConf::new();
        let tconf = TransportConf::new("fetch", conf);
        let client = TransportClient::from_stream(
            failing_stream,
            tconf,
            None,
            None,
            ConnectionOptions::default(),
        );

        let mm = test_memory_manager(8 * 1024 * 1024);
        let pool = StorageFetcherPool::new();
        let recycled = Arc::new(AtomicBool::new(false));
        let recycled_c = Arc::clone(&recycled);

        let part_data = MapPartitionData::new(
            2,
            4,
            &pool,
            1,
            file_info,
            Arc::new(move |_| recycled_c.store(true, Ordering::Release)),
            1,
            Arc::clone(&mm),
            None,
        )
        .unwrap();

        let stream_id = 8888;
        let reader = part_data
            .setup_data_partition_reader(0, 0, stream_id, Arc::new(client.clone()))
            .unwrap();
        part_data.try_request_buffer_or_read();
        assert!(wait_until(Duration::from_secs(3), || {
            reader.num_buffers_to_send() == 3
        }));

        // Arm async write failure AFTER buffers are read and BEFORE sending ReadData.
        // Enqueue into outbound_tx succeeds, then run_writer_loop fails on socket write and
        // must propagate the error back to recycle_on_error and recycle all in-flight buffers.
        fail_writes.store(true, Ordering::Release);
        part_data.add_reader_credit(3, stream_id);

        assert!(wait_until(Duration::from_secs(3), || {
            recycled.load(Ordering::Acquire) && reader.is_finished()
        }));
        assert!(reader.is_released());
        assert_eq!(reader.num_in_use_buffers(), 0);
        assert!(reader.lock_state().error_notified);
        assert!(reader
            .lock_state()
            .error_cause
            .as_deref()
            .is_some_and(|msg| msg.contains("injected async socket")));

        assert!(part_data.release_reader(stream_id));
        part_data.close();
        client.close();
        pool.shutdown(Duration::from_secs(2));
        assert_eq!(mm.get_read_buffer_counter(), 0);
        mm.close();
    }
}
