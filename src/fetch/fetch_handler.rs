//! `FetchHandler` integrating reduce chunk streams, map-partition credit streams,
//! segment-granular streaming, partition sorting, backpressure, and SASL authorization with
//! `celeborn-transport`.
//!
//! Mirrors Apache Celeborn 0.7.0 `org.apache.celeborn.service.deploy.worker.FetchHandler` under
//! `#![forbid(unsafe_code)]`:
//! - Handles `PbOpenStream`, legacy binary `OpenStream` / `OpenStreamWithCredit`, and
//!   `PbOpenStreamList` (`BatchOpenStream` -> `PbOpenStreamListResponse`).
//! - Triggers `PartitionFilesSorter` for range-filtered reduce reads (`endIndex != i32::MAX &&
//!   endIndex != -1 && endIndex >= startIndex`) and for non-range reads after an unsorted file
//!   has already been sorted (`endIndex == i32::MAX && !fileInfo.addStream(streamId)`), without
//!   blocking Tokio I/O worker threads.
//! - Supports `readLocalShuffle` path/offset metadata responses, client-direct HDFS/S3/OSS
//!   metadata streams, local disk (`FileChunkBuffers`), and memory (`MemoryChunkBuffers`) streams.
//! - Handles `ChunkFetchRequest` in both legacy binary frame (`type = 0`) and protobuf
//!   `PbChunkFetchRequest` (`MessageType = 63`) encodings, enforcing
//!   `celeborn.shuffle.io.maxChunksBeingTransferred` backpressure and per-tier metrics.
//! - Handles `ReadAddCredit` / `PbReadAddCredit`, `BufferStreamEnd` / `PbBufferStreamEnd`
//!   (`ChunkStream` and `CreditStream`), `PbNotifyRequiredSegment`, and
//!   `PbReadReducerPartitionEnd`.
//! - Enforces SASL cross-application isolation (`check_auth`) across all fetch RPCs and data
//!   frames, tracks per-application active connections on `WorkerSource`, and coordinates
//!   expired-shuffle cleanup across `ChunkStreamManager`, `CreditStreamManager`, and
//!   `PartitionFilesSorter`.

use std::collections::HashSet;
use std::fmt;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Instant;

use crate::common::conf::{entries, CelebornConf};
use crate::common::error::{CelebornError, Result as CelebornResult};
use crate::common::transport_conf::TransportConf;
use crate::common::utils::Utils;
use crate::metrics::sources::WorkerSource;
use crate::metrics::Source;
use crate::proto::domain::StatusCode;
use crate::proto::file_meta::{DiskFileInfo, FileInfo, FileMeta, MemoryFileInfo};
use crate::proto::pb::{
    MessageType as ProtoMessageType, PbOpenStreamList, PbOpenStreamListResponse,
    PbReadReducerPartitionEnd, PbReadReducerPartitionEndResponse, PbStreamHandler,
    PbStreamHandlerOpt, StreamType,
};
use crate::proto::{ParsedPayload, TransportMessage, TransportMessageError};
use crate::storage::memory::MemoryManager;
use crate::storage::sorter::{PartitionFilesSorter, SorterError};
use crate::storage::storage_manager::StorageManager;
use crate::storage::tier_writer::{TierStorageManager, WriterFileInfo};
use crate::transport::buffers::{FileChunkBuffers, ManagedBuffer, MemoryChunkBuffers};
use crate::transport::client::{RpcResponseCallback, TransportClient};
use crate::transport::protocol::{
    ChunkFetchFailure, ChunkFetchSuccess, Message, RequestMessage, ResponseMessage, RpcRequest,
    RpcResponse, StreamChunkSlice, StreamHandle,
};
use crate::transport::server::BaseMessageHandler;
use bytes::Bytes;
use dashmap::mapref::entry::Entry;
use dashmap::DashMap;
use parking_lot::RwLock;
use prost::Message as ProstMessage;
use tracing::{debug, error, warn};

use crate::fetch::chunk_stream::{
    connection_id_for_client, ChunkFetchTimeMetric, ChunkStorageKind, ChunkStreamError,
    ChunkStreamManager, RegisterStreamOptions, StreamChunkBuffers,
};
use crate::fetch::credit_stream::CreditStreamManager;
use crate::fetch::map_partition::CreditStreamChannel;
use crate::fetch::readers::RemotePartitionClients;

/// Java-compatible class prefix for unretryable partition fetch exceptions so unchanged JVM
/// Celeborn 0.7.0 clients recognize `RpcFailure` payloads as `PartitionUnRetryAbleException`.
const PARTITION_UNRETRYABLE_EXCEPTION_PREFIX: &str =
    "org.apache.celeborn.common.exception.PartitionUnRetryAbleException: ";

/// Optional custom handler for `PbReadReducerPartitionEnd` messages received on the fetch port.
pub type ReadReducerPartitionEndHandler = Arc<
    dyn Fn(&TransportClient, &PbReadReducerPartitionEnd) -> PbReadReducerPartitionEndResponse
        + Send
        + Sync,
>;

// ---------------------------------------------------------------------------
// FetchFileStore Abstraction
// ---------------------------------------------------------------------------

/// Read-only storage lookup surface required by [`FetchHandler`] to resolve partition file
/// metadata and per-disk fetch latency metrics.
///
/// Implemented directly for [`StorageManager`] in production and trivially mockable in tests.
pub trait FetchFileStore: Send + Sync {
    /// Looks up the active [`WriterFileInfo`] for `(shuffle_key, file_name)`.
    fn get_file_info(&self, shuffle_key: &str, file_name: &str) -> Option<WriterFileInfo>;

    /// Returns the disk fetch latency recorder for the mount point owning `file`, if any.
    fn get_fetch_time_metric(&self, file: &Path) -> Option<ChunkFetchTimeMetric>;
}

impl FetchFileStore for StorageManager {
    #[inline]
    fn get_file_info(&self, shuffle_key: &str, file_name: &str) -> Option<WriterFileInfo> {
        StorageManager::get_file_info(self, shuffle_key, file_name)
    }

    #[inline]
    fn get_fetch_time_metric(&self, file: &Path) -> Option<ChunkFetchTimeMetric> {
        StorageManager::get_fetch_time_metric(self, file).map(ChunkFetchTimeMetric::from)
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Stable per-connection string identifier used for `WorkerSource` active-connection tracking and
/// `Utils::make_open_stream_request_id`.
#[inline]
fn channel_id_for_client(client: &TransportClient) -> String {
    format!("{:x}", connection_id_for_client(client))
}

/// Human-readable remote address matching `NettyUtils.getRemoteAddress(client.getChannel)`.
#[inline]
fn remote_address_for_client(client: &TransportClient) -> String {
    client
        .socket_address()
        .map(|addr| addr.to_string())
        .unwrap_or_else(|| "unknown".to_string())
}

/// Converts a [`CelebornError`] into a wire-compatible `PartitionUnRetryAble` error with the JVM
/// class prefix preserved in its `Display` string.
fn wrap_io_to_unretryable_wire(err: CelebornError) -> CelebornError {
    if !err.is_io_like() {
        return err;
    }
    let raw = err.to_string();
    let message = if raw.starts_with(PARTITION_UNRETRYABLE_EXCEPTION_PREFIX) {
        raw
    } else {
        format!("{PARTITION_UNRETRYABLE_EXCEPTION_PREFIX}{raw}")
    };
    CelebornError::PartitionUnRetryAble {
        message,
        source: Some(Box::new(err)),
    }
}

/// Formats a [`SorterError`] into a [`CelebornError`] suitable for `OpenStream` failure reporting.
fn sorter_error_to_celeborn(err: SorterError) -> CelebornError {
    match err {
        SorterError::Io(io_err) => CelebornError::Io(io_err),
        other => CelebornError::celeborn_io(other.to_string()),
    }
}

/// Converts a [`ChunkStreamError`] into a [`CelebornError`].
fn chunk_stream_error_to_celeborn(err: ChunkStreamError) -> CelebornError {
    CelebornError::from(err)
}

/// Returns `(time_metric, success_counter, fail_counter)` for a chunk stream's storage tier.
#[inline]
fn storage_metrics_for_kind(
    kind: Option<ChunkStorageKind>,
) -> (&'static str, &'static str, &'static str) {
    match kind {
        Some(ChunkStorageKind::Memory) => (
            WorkerSource::FETCH_MEMORY_CHUNK_TIME,
            WorkerSource::FETCH_MEMORY_CHUNK_SUCCESS_COUNT,
            WorkerSource::FETCH_MEMORY_CHUNK_FAIL_COUNT,
        ),
        _ => (
            WorkerSource::FETCH_LOCAL_CHUNK_TIME,
            WorkerSource::FETCH_LOCAL_CHUNK_SUCCESS_COUNT,
            WorkerSource::FETCH_LOCAL_CHUNK_FAIL_COUNT,
        ),
    }
}

/// RAII guard recording elapsed duration to [`WorkerSource`] on drop or explicit [`Self::stop`]
/// without heap-allocated timer keys or active-timer map churn on the hot path.
struct TimerGuard {
    source: Arc<WorkerSource>,
    metric_name: &'static str,
    start: Option<Instant>,
}

impl TimerGuard {
    #[inline]
    fn start(source: Arc<WorkerSource>, metric_name: &'static str) -> Self {
        let start = source.should_sample_timer().then(Instant::now);
        Self {
            source,
            metric_name,
            start,
        }
    }

    #[inline]
    fn start_time_or_now(&self) -> Instant {
        self.start.unwrap_or_else(Instant::now)
    }

    #[inline]
    fn stop(mut self) {
        if let Some(start) = self.start.take() {
            self.source
                .record_timer_duration(self.metric_name, start.elapsed());
        }
    }
}

impl Drop for TimerGuard {
    #[inline]
    fn drop(&mut self) {
        if let Some(start) = self.start.take() {
            self.source
                .record_timer_duration(self.metric_name, start.elapsed());
        }
    }
}

/// Cached `Arc<FileInfo>` entry bridging `StorageManager`'s `WriterFileInfo` (`Arc<DiskFileInfo>`
/// / `Arc<MemoryFileInfo>`) to `PartitionFilesSorter`'s `Arc<FileInfo>` while preserving shared
/// `streams` tracking across unsorted reads and deferred origin-file cleanup.
#[derive(Debug, Clone)]
struct CachedFileInfoEntry {
    is_memory: bool,
    ptr_identity: usize,
    file_info: Arc<FileInfo>,
}

/// Builds a `FileInfo` view sharing the underlying `FileMeta` (`ReduceFileMeta` / `MapFileMeta`
/// `Arc`) and zero-copy `CompositeBuffer` handles of `writer_file_info`.
fn build_file_info_from_writer(writer_file_info: &WriterFileInfo) -> Arc<FileInfo> {
    match writer_file_info {
        WriterFileInfo::Disk(disk) => {
            let view = DiskFileInfo::with_bytes_flushed(
                disk.user_identifier().clone(),
                disk.is_partition_split_enabled(),
                disk.file_meta(),
                disk.file_path(),
                Some(disk.storage_type()),
                disk.bytes_flushed(),
            );
            Arc::new(FileInfo::Disk(view))
        }
        WriterFileInfo::Memory(mem) => {
            let view = if let Some(buf) = mem.buffer() {
                MemoryFileInfo::with_buffer(
                    mem.user_identifier().clone(),
                    mem.is_partition_split_enabled(),
                    mem.file_meta(),
                    buf,
                )
            } else {
                MemoryFileInfo::new(
                    mem.user_identifier().clone(),
                    mem.is_partition_split_enabled(),
                    mem.file_meta(),
                )
            };
            if let Some(sorted_buf) = mem.sorted_buffer() {
                view.set_sorted_buffer(sorted_buf);
            }
            if let Some(sorted_idx) = mem.sorted_indexes() {
                view.set_sorted_indexes(sorted_idx);
            }
            Arc::new(FileInfo::Memory(view))
        }
    }
}

#[inline]
fn writer_file_identity(writer_file_info: &WriterFileInfo) -> (bool, usize) {
    match writer_file_info {
        WriterFileInfo::Disk(disk) => (false, Arc::as_ptr(disk) as usize),
        WriterFileInfo::Memory(mem) => (true, Arc::as_ptr(mem) as usize),
    }
}

/// Builds a [`PbStreamHandler`] matching `FetchHandler.makeStreamHandler`.
fn make_stream_handler(
    stream_id: i64,
    num_chunks: i32,
    offsets: Option<Vec<i64>>,
    filepath: Option<String>,
) -> PbStreamHandler {
    PbStreamHandler {
        stream_id,
        num_chunks,
        chunk_offsets: offsets.unwrap_or_default(),
        full_path: filepath.unwrap_or_default(),
    }
}

/// Encodes a [`PbStreamHandler`] as either a legacy [`StreamHandle`] frame payload or a
/// `TransportMessage(StreamHandler, PbStreamHandler)` payload and delivers it to `callback`.
fn reply_stream_handler(
    callback: &Arc<dyn RpcResponseCallback>,
    pb_stream_handler: &PbStreamHandler,
    is_legacy: bool,
) {
    let payload = if is_legacy {
        let legacy = StreamHandle::new(pb_stream_handler.stream_id, pb_stream_handler.num_chunks);
        Message::Request(RequestMessage::StreamHandle(legacy)).to_byte_buffer()
    } else {
        TransportMessage::from_proto(ProtoMessageType::StreamHandler, pb_stream_handler).to_bytes()
    };
    callback.on_success(payload);
}

/// Determines whether a reduce-partition `OpenStream` request requires `PartitionFilesSorter`
/// based on `[start_index, end_index]` and `file_info.add_stream(stream_id)`.
///
/// Mirrors `FetchHandler.scala` and also handles non-range `endIndex == -1` streams against
/// already-sorted partitions (including post-recovery sorted partitions where the unsorted
/// origin file has been deleted):
/// ```scala
/// if ((endIndex != Int.MaxValue && endIndex != -1 && endIndex >= startIndex)
///     || ((endIndex == Int.MaxValue || endIndex == -1) && !fileInfo.addStream(streamId)))
/// ```
fn needs_sort_for_reduce_stream(
    file_info: &FileInfo,
    stream_id: i64,
    start_index: i32,
    end_index: i32,
) -> CelebornResult<bool> {
    if end_index != i32::MAX && end_index != -1 && end_index >= start_index {
        return Ok(true);
    }
    if end_index == i32::MAX || end_index == -1 {
        let added = file_info
            .add_stream(stream_id)
            .map_err(|err| CelebornError::celeborn_io(err.to_string()))?;
        return Ok(!added);
    }
    Ok(false)
}

/// Deferred reduce-stream sort resolution produced by the non-blocking
/// `needs_sort_for_reduce_stream` decision so sort execution is always routed asynchronously
/// whenever running inside a Tokio runtime.
struct PendingReduceSort {
    raw_info: WriterFileInfo,
    cached_file_info: Arc<FileInfo>,
    file_name: String,
    stream_id: i64,
    start_index: i32,
    end_index: i32,
    read_local_shuffle: bool,
}

enum PreparedReduceStream {
    Ready(PbStreamHandlerOpt),
    NeedsSort(PendingReduceSort),
}

/// Tracks the shuffle key and exact `Arc<FileInfo>` instance pinned by an unsorted reduce stream.
struct PinnedStreamFileInfo {
    shuffle_key: String,
    file_info: Arc<FileInfo>,
}

// ---------------------------------------------------------------------------
// FetchHandlerInner & FetchHandler
// ---------------------------------------------------------------------------

struct FetchHandlerInner {
    conf: CelebornConf,
    transport_conf: TransportConf,
    worker_source: Arc<WorkerSource>,
    chunk_stream_manager: Arc<ChunkStreamManager>,
    credit_stream_manager: Arc<CreditStreamManager>,
    max_chunk_being_transferred: Option<i64>,
    file_store: RwLock<Option<Arc<dyn FetchFileStore>>>,
    partitions_sorter: RwLock<Option<Arc<PartitionFilesSorter>>>,
    registered: RwLock<Option<Arc<AtomicBool>>>,
    read_reducer_partition_end_handler: RwLock<Option<ReadReducerPartitionEndHandler>>,
    /// Maps `(shuffleKey, fileName)` to the shared `Arc<FileInfo>` instance so unsorted stream
    /// pins (`add_stream` / `close_stream`) and in-memory sorted buffers stay consistent with
    /// `PartitionFilesSorter`.
    file_info_cache: DashMap<(String, String), CachedFileInfoEntry>,
    /// Tracks the shuffle key and exact `Arc<FileInfo>` on which each unsorted reduce stream
    /// pinned its `stream_id`, guaranteeing `close_stream` releases the pin on the exact instance
    /// observed by `PartitionFilesCleaner` even if `file_info_cache` is later updated or evicted.
    pinned_stream_file_infos: DashMap<i64, PinnedStreamFileInfo>,
}

/// Worker data-plane fetch handler implementing [`BaseMessageHandler`] for `celeborn-transport`.
///
/// Cheaply cloneable (`Arc`-backed) and completely thread-safe under `#![forbid(unsafe_code)]`.
#[derive(Clone)]
pub struct FetchHandler {
    inner: Arc<FetchHandlerInner>,
}

impl fmt::Debug for FetchHandler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FetchHandler")
            .field("module", &self.inner.transport_conf.module_name())
            .field(
                "max_chunk_being_transferred",
                &self.inner.max_chunk_being_transferred,
            )
            .field(
                "active_chunk_streams",
                &self.chunk_stream_manager().get_streams_count(),
            )
            .field(
                "active_credit_streams",
                &self.credit_stream_manager().get_streams_count(),
            )
            .field(
                "active_map_partitions",
                &self
                    .credit_stream_manager()
                    .get_active_map_partition_count(),
            )
            .field("registered", &self.check_registered())
            .finish()
    }
}

impl FetchHandler {
    /// Creates a new [`FetchHandler`] with freshly constructed [`ChunkStreamManager`] and
    /// [`CreditStreamManager`] derived from `conf`.
    pub fn new(
        conf: CelebornConf,
        transport_conf: TransportConf,
        worker_source: Arc<WorkerSource>,
        memory_manager: Arc<MemoryManager>,
    ) -> CelebornResult<Self> {
        Self::with_remote_clients(conf, transport_conf, worker_source, memory_manager, None)
    }

    /// Creates a new [`FetchHandler`] with optional remote HDFS/S3/OSS clients for DFS-backed
    /// map partitions.
    pub fn with_remote_clients(
        conf: CelebornConf,
        transport_conf: TransportConf,
        worker_source: Arc<WorkerSource>,
        memory_manager: Arc<MemoryManager>,
        remote_clients: Option<Arc<RemotePartitionClients>>,
    ) -> CelebornResult<Self> {
        let chunk_stream_manager = Arc::new(ChunkStreamManager::new());
        let credit_stream_manager =
            CreditStreamManager::from_conf(&conf, memory_manager, remote_clients)?;
        Self::with_managers(
            conf,
            transport_conf,
            worker_source,
            chunk_stream_manager,
            credit_stream_manager,
        )
    }

    /// Creates a new [`FetchHandler`] using pre-built [`ChunkStreamManager`] and
    /// [`CreditStreamManager`] instances.
    pub fn with_managers(
        conf: CelebornConf,
        transport_conf: TransportConf,
        worker_source: Arc<WorkerSource>,
        chunk_stream_manager: Arc<ChunkStreamManager>,
        credit_stream_manager: Arc<CreditStreamManager>,
    ) -> CelebornResult<Self> {
        let max_chunk_being_transferred = conf.shuffle_io_max_chunks_being_transferred()?;
        Ok(Self {
            inner: Arc::new(FetchHandlerInner {
                conf,
                transport_conf,
                worker_source,
                chunk_stream_manager,
                credit_stream_manager,
                max_chunk_being_transferred,
                file_store: RwLock::new(None),
                partitions_sorter: RwLock::new(None),
                registered: RwLock::new(None),
                read_reducer_partition_end_handler: RwLock::new(None),
                file_info_cache: DashMap::new(),
                pinned_stream_file_infos: DashMap::new(),
            }),
        })
    }

    /// Initializes the handler with the worker's [`StorageManager`], [`PartitionFilesSorter`],
    /// and registration flag, wires dynamic DFS/S3/OSS client lookup into [`CreditStreamManager`],
    /// and registers all fetch/credit gauges on [`WorkerSource`].
    ///
    /// Mirrors `FetchHandler.init(Worker)`.
    pub fn init(
        &self,
        storage_manager: Arc<StorageManager>,
        partitions_sorter: Option<Arc<PartitionFilesSorter>>,
        registered: Arc<AtomicBool>,
    ) {
        self.inner
            .credit_stream_manager
            .set_tier_storage_manager(Some(
                Arc::clone(&storage_manager) as Arc<dyn TierStorageManager>
            ));
        self.init_with_store(storage_manager, partitions_sorter, registered);
    }

    /// Initializes the handler with any [`FetchFileStore`], optional [`PartitionFilesSorter`],
    /// and registration flag, and registers all fetch/credit gauges on [`WorkerSource`].
    pub fn init_with_store(
        &self,
        file_store: Arc<dyn FetchFileStore>,
        partitions_sorter: Option<Arc<PartitionFilesSorter>>,
        registered: Arc<AtomicBool>,
    ) {
        self.register_gauges();
        *self.inner.file_store.write() = Some(file_store);
        *self.inner.partitions_sorter.write() = partitions_sorter;
        *self.inner.registered.write() = Some(registered);
    }

    /// Idempotently registers `ActiveChunkStreamCount`, `ActiveCreditStreamCount`, and
    /// `ActiveMapPartitionCount` gauges on `worker_source` using cycle-free `Weak` handles.
    pub fn register_gauges(&self) {
        let csm = Arc::downgrade(&self.inner.chunk_stream_manager);
        self.inner
            .worker_source
            .add_gauge(WorkerSource::ACTIVE_CHUNK_STREAM_COUNT, move || {
                csm.upgrade()
                    .map_or(0i64, |mgr| mgr.get_streams_count() as i64)
            });

        let cred_streams = Arc::downgrade(&self.inner.credit_stream_manager);
        self.inner
            .worker_source
            .add_gauge(WorkerSource::ACTIVE_CREDIT_STREAM_COUNT, move || {
                cred_streams
                    .upgrade()
                    .map_or(0i64, |mgr| mgr.get_streams_count() as i64)
            });

        let cred_parts = Arc::downgrade(&self.inner.credit_stream_manager);
        self.inner
            .worker_source
            .add_gauge(WorkerSource::ACTIVE_MAP_PARTITION_COUNT, move || {
                cred_parts
                    .upgrade()
                    .map_or(0i64, |mgr| mgr.get_active_map_partition_count() as i64)
            });
    }

    /// Sets or replaces the [`StorageManager`] backing file lookups and dynamic DFS/S3/OSS
    /// client resolution for map-partition credit streams.
    pub fn set_storage_manager(&self, storage_manager: Arc<StorageManager>) {
        self.inner
            .credit_stream_manager
            .set_tier_storage_manager(Some(
                Arc::clone(&storage_manager) as Arc<dyn TierStorageManager>
            ));
        self.set_file_store(storage_manager);
    }

    /// Sets or replaces the static [`RemotePartitionClients`] on [`CreditStreamManager`].
    pub fn set_remote_clients(&self, remote_clients: Option<Arc<RemotePartitionClients>>) {
        self.inner
            .credit_stream_manager
            .set_remote_clients(remote_clients);
    }

    /// Sets or replaces the [`TierStorageManager`] used by [`CreditStreamManager`] to resolve
    /// HDFS/S3/OSS clients dynamically.
    pub fn set_tier_storage_manager(&self, storage_manager: Option<Arc<dyn TierStorageManager>>) {
        self.inner
            .credit_stream_manager
            .set_tier_storage_manager(storage_manager);
    }

    /// Sets or replaces the [`FetchFileStore`] backing file lookups.
    pub fn set_file_store(&self, file_store: Arc<dyn FetchFileStore>) {
        *self.inner.file_store.write() = Some(file_store);
    }

    /// Sets or replaces the [`PartitionFilesSorter`] used for range-filtered reduce reads.
    ///
    /// Mirrors `FetchHandler.setPartitionsSorter`.
    pub fn set_partitions_sorter(&self, partition_files_sorter: Arc<PartitionFilesSorter>) {
        *self.inner.partitions_sorter.write() = Some(partition_files_sorter);
    }

    /// Sets or replaces the worker registration flag checked by [`BaseMessageHandler::check_registered`].
    pub fn set_registered(&self, registered: Arc<AtomicBool>) {
        *self.inner.registered.write() = Some(registered);
    }

    /// Installs an optional custom handler for `PbReadReducerPartitionEnd` requests.
    pub fn set_read_reducer_partition_end_handler(&self, handler: ReadReducerPartitionEndHandler) {
        *self.inner.read_reducer_partition_end_handler.write() = Some(handler);
    }

    /// Returns the worker [`CelebornConf`].
    #[inline]
    pub fn conf(&self) -> &CelebornConf {
        &self.inner.conf
    }

    /// Returns the fetch module [`TransportConf`].
    #[inline]
    pub fn transport_conf(&self) -> &TransportConf {
        &self.inner.transport_conf
    }

    /// Returns the [`WorkerSource`] metrics source.
    #[inline]
    pub fn worker_source(&self) -> &Arc<WorkerSource> {
        &self.inner.worker_source
    }

    /// Returns the [`ChunkStreamManager`].
    #[inline]
    pub fn chunk_stream_manager(&self) -> &Arc<ChunkStreamManager> {
        &self.inner.chunk_stream_manager
    }

    /// Returns the [`CreditStreamManager`].
    #[inline]
    pub fn credit_stream_manager(&self) -> &Arc<CreditStreamManager> {
        &self.inner.credit_stream_manager
    }

    /// Returns the configured `celeborn.shuffle.io.maxChunksBeingTransferred` threshold, if any.
    #[inline]
    pub fn max_chunk_being_transferred(&self) -> Option<i64> {
        self.inner.max_chunk_being_transferred
    }

    /// Looks up the active [`WriterFileInfo`] for `(shuffle_key, file_name)`, returning an
    /// `io::ErrorKind::NotFound` error if missing.
    ///
    /// Mirrors `FetchHandler.getRawFileInfo`.
    pub fn get_raw_file_info(
        &self,
        shuffle_key: &str,
        file_name: &str,
    ) -> CelebornResult<WriterFileInfo> {
        self.inner.get_raw_file_info(shuffle_key, file_name)
    }

    /// Handles a client-initiated `BufferStreamEnd` defaulting to `StreamType::CreditStream`.
    ///
    /// Mirrors `FetchHandler.handleEndStreamFromClient(TransportClient, long)`.
    pub fn handle_end_stream_from_client(&self, client: &TransportClient, stream_id: i64) {
        if let Err(err) = self.handle_end_stream_from_client_with_type(
            client,
            stream_id,
            StreamType::CreditStream,
        ) {
            warn!(
                stream_id,
                remote = %remote_address_for_client(client),
                error = %err,
                "Rejected BufferStreamEnd from client"
            );
        }
    }

    /// Handles a client-initiated `PbBufferStreamEnd` for the specified [`StreamType`].
    ///
    /// Mirrors `FetchHandler.handleEndStreamFromClient(TransportClient, long, StreamType)`.
    pub fn handle_end_stream_from_client_with_type(
        &self,
        client: &TransportClient,
        stream_id: i64,
        stream_type: StreamType,
    ) -> CelebornResult<()> {
        self.inner
            .handle_end_stream_from_client(client, stream_id, stream_type)
    }

    /// Handles a `ReadAddCredit` (`request_id == -1`, `callback == None`) or `PbReadAddCredit`
    /// (`request_id != -1`, `callback == Some(...)`).
    ///
    /// Mirrors `FetchHandler.handleReadAddCredit`.
    pub fn handle_read_add_credit(
        &self,
        client: &TransportClient,
        credit: i32,
        stream_id: i64,
        request_id: i64,
        callback: Option<Arc<dyn RpcResponseCallback>>,
    ) -> CelebornResult<()> {
        self.inner
            .handle_read_add_credit(client, credit, stream_id, request_id, callback)
    }

    /// Handles a `PbNotifyRequiredSegment` for a segment-granular map partition stream.
    ///
    /// Mirrors `FetchHandler.handleNotifyRequiredSegment`.
    pub fn handle_notify_required_segment(
        &self,
        client: &TransportClient,
        required_segment_id: i32,
        stream_id: i64,
        sub_partition_id: i32,
        request_id: i64,
        callback: Arc<dyn RpcResponseCallback>,
    ) -> CelebornResult<()> {
        self.inner.handle_notify_required_segment(
            client,
            required_segment_id,
            stream_id,
            sub_partition_id,
            request_id,
            callback,
        )
    }

    /// Handles a chunk fetch request (either legacy binary frame `0` or protobuf
    /// `PbChunkFetchRequest` `63`).
    ///
    /// Mirrors `FetchHandler.handleChunkFetchRequest`.
    pub fn handle_chunk_fetch_request(
        &self,
        client: &TransportClient,
        stream_chunk_slice: StreamChunkSlice,
        _req_desc: String,
    ) {
        self.inner
            .handle_chunk_fetch_request(client, stream_chunk_slice);
    }

    /// Handles a `PbReadReducerPartitionEnd` RPC request, replying with a
    /// `PbReadReducerPartitionEndResponse`.
    pub fn handle_read_reducer_partition_end(
        &self,
        client: &TransportClient,
        req: PbReadReducerPartitionEnd,
        callback: Arc<dyn RpcResponseCallback>,
    ) {
        self.inner
            .handle_read_reducer_partition_end(client, req, callback);
    }

    /// Cleans up all chunk streams, credit streams, cached `FileInfo` handles, and sorter state
    /// associated with `expired_shuffle_keys`.
    ///
    /// Mirrors `FetchHandler.cleanupExpiredShuffleKey`.
    pub fn cleanup_expired_shuffle_key(&self, expired_shuffle_keys: &HashSet<String>) {
        if expired_shuffle_keys.is_empty() {
            return;
        }
        let removed_streams = self
            .inner
            .chunk_stream_manager
            .cleanup_expired_shuffle_keys(expired_shuffle_keys);
        for state in &removed_streams {
            if let Some((_, pinned)) = self.inner.pinned_stream_file_infos.remove(&state.stream_id)
            {
                let _ = pinned.file_info.close_stream(state.stream_id);
            }
        }
        self.inner
            .pinned_stream_file_infos
            .retain(|stream_id, pinned| {
                if expired_shuffle_keys.contains(&pinned.shuffle_key) {
                    let _ = pinned.file_info.close_stream(*stream_id);
                    false
                } else {
                    true
                }
            });
        self.inner
            .credit_stream_manager
            .cleanup_expired_shuffle_keys(expired_shuffle_keys);
        self.inner
            .file_info_cache
            .retain(|(shuffle_key, _), _| !expired_shuffle_keys.contains(shuffle_key));
        if let Some(sorter) = self.inner.partitions_sorter.read().clone() {
            sorter.cleanup_expired_shuffle_key(expired_shuffle_keys);
        }
    }

    /// Shuts down active chunk/credit streams and clears internal caches.
    pub fn close(&self) {
        self.inner.chunk_stream_manager.clear();
        self.inner.credit_stream_manager.close();
        for entry in self.inner.pinned_stream_file_infos.iter() {
            let _ = entry.value().file_info.close_stream(*entry.key());
        }
        self.inner.pinned_stream_file_infos.clear();
        self.inner.file_info_cache.clear();
    }
}

// ---------------------------------------------------------------------------
// Internal Implementation on Arc<FetchHandlerInner>
// ---------------------------------------------------------------------------

impl FetchHandlerInner {
    fn check_auth(&self, client: &TransportClient, app_id: &str) -> CelebornResult<()> {
        crate::transport::sasl::check_auth(client, app_id).map_err(CelebornError::from)
    }

    fn check_auth_for_shuffle_key(
        &self,
        client: &TransportClient,
        shuffle_key: &str,
    ) -> CelebornResult<()> {
        let (app_id, _) = Utils::split_shuffle_key(shuffle_key)?;
        self.check_auth(client, app_id)
    }

    fn get_raw_file_info(
        &self,
        shuffle_key: &str,
        file_name: &str,
    ) -> CelebornResult<WriterFileInfo> {
        let store = self.file_store.read().clone().ok_or_else(|| {
            CelebornError::Io(io::Error::new(
                io::ErrorKind::NotFound,
                format!("StorageManager is not initialized; could not find file {file_name} for {shuffle_key}."),
            ))
        })?;
        match store.get_file_info(shuffle_key, file_name) {
            Some(info) => Ok(info),
            None => {
                let err_msg = format!("Could not find file {file_name} for {shuffle_key}.");
                warn!("{}", err_msg);
                Err(CelebornError::Io(io::Error::new(
                    io::ErrorKind::NotFound,
                    err_msg,
                )))
            }
        }
    }

    /// Resolves a shared `Arc<FileInfo>` for `(shuffle_key, file_name)` consistent with
    /// `raw_info`, reusing the cached handle whenever the underlying `DiskFileInfo` /
    /// `MemoryFileInfo` instance has not changed (e.g., not evicted from memory to disk).
    ///
    /// Uses atomic `DashMap::entry(key)` insertion so concurrent first-time callers for the same
    /// underlying `WriterFileInfo` always share a single `Arc<FileInfo>` and `streams` set.
    fn resolve_cached_file_info(
        &self,
        shuffle_key: &str,
        file_name: &str,
        raw_info: &WriterFileInfo,
    ) -> Arc<FileInfo> {
        let (is_memory, ptr_identity) = writer_file_identity(raw_info);
        let raw_len = raw_info.file_length();
        let key = (shuffle_key.to_string(), file_name.to_string());

        match self.file_info_cache.entry(key) {
            Entry::Occupied(mut occupied) => {
                let existing = occupied.get();
                if existing.is_memory == is_memory
                    && existing.ptr_identity == ptr_identity
                    && existing.file_info.file_length() == raw_len
                {
                    return Arc::clone(&existing.file_info);
                }
                let built = build_file_info_from_writer(raw_info);
                occupied.insert(CachedFileInfoEntry {
                    is_memory,
                    ptr_identity,
                    file_info: Arc::clone(&built),
                });
                built
            }
            Entry::Vacant(vacant) => {
                let built = build_file_info_from_writer(raw_info);
                vacant.insert(CachedFileInfoEntry {
                    is_memory,
                    ptr_identity,
                    file_info: Arc::clone(&built),
                });
                built
            }
        }
    }

    fn get_fetch_time_metric(&self, file: &Path) -> Option<ChunkFetchTimeMetric> {
        self.file_store
            .read()
            .as_ref()
            .and_then(|store| store.get_fetch_time_metric(file))
    }

    fn handle_rpc_request(
        self: &Arc<Self>,
        client: &TransportClient,
        rpc_request: RpcRequest,
        callback: Arc<dyn RpcResponseCallback>,
    ) -> CelebornResult<()> {
        let body = rpc_request.body.to_bytes().map_err(CelebornError::from)?;
        let tm = match TransportMessage::from_bytes(body.clone()) {
            Ok(tm) => tm,
            Err(err @ TransportMessageError::UnknownMessageType(_)) => {
                warn!(
                    error = %err,
                    remote = %remote_address_for_client(client),
                    "Handle request with legacy RPCs"
                );
                return self.handle_legacy_rpc_message(
                    client,
                    rpc_request.request_id,
                    body,
                    callback,
                );
            }
            Err(err) => {
                warn!(
                    request_id = rpc_request.request_id,
                    error = %err,
                    remote = %remote_address_for_client(client),
                    "Failed to decode TransportMessage in FetchHandler"
                );
                callback.on_failure(CelebornError::celeborn_io(err.to_string()));
                return Ok(());
            }
        };

        // Handle ReadReducerPartitionEnd directly (outside TransportMessage::get_parsed_payload).
        if tm.message_type() == Some(ProtoMessageType::ReadReducerPartitionEnd) {
            match PbReadReducerPartitionEnd::decode(tm.payload()) {
                Ok(req) => {
                    self.handle_read_reducer_partition_end(client, req, callback);
                }
                Err(err) => {
                    warn!(
                        error = %err,
                        remote = %remote_address_for_client(client),
                        "Failed to decode PbReadReducerPartitionEnd"
                    );
                    let resp = PbReadReducerPartitionEndResponse {
                        status: StatusCode::ReadReducerPartitionEndFailed as i32,
                        error_msg: format!("Failed to decode PbReadReducerPartitionEnd: {err}"),
                    };
                    let bytes = TransportMessage::from_proto(
                        ProtoMessageType::ReadReducerPartitionEndResponse,
                        &resp,
                    )
                    .to_bytes();
                    callback.on_success(bytes);
                }
            }
            return Ok(());
        }

        let parsed = match tm.get_parsed_payload() {
            Ok(p) => p,
            Err(err) => {
                // Unknown messageTypeValue may indicate a legacy binary frame whose first 4 bytes
                // happened to fail payload parsing; fall back if not a known protobuf type.
                if tm.message_type().is_none() {
                    warn!(
                        error = %err,
                        remote = %remote_address_for_client(client),
                        "Handle request with legacy RPCs"
                    );
                    return self.handle_legacy_rpc_message(
                        client,
                        rpc_request.request_id,
                        body,
                        callback,
                    );
                }
                error!(
                    request_id = rpc_request.request_id,
                    message_type = ?tm.message_type(),
                    error = %err,
                    "Unknown or unsupported protobuf message in FetchHandler"
                );
                callback.on_failure(CelebornError::celeborn_io(err.to_string()));
                return Ok(());
            }
        };

        match parsed {
            ParsedPayload::OpenStream(open_stream) => self.handle_open_stream_internal(
                client,
                open_stream.shuffle_key,
                open_stream.file_name,
                open_stream.start_index,
                open_stream.end_index,
                open_stream.initial_credit,
                rpc_request.request_id,
                false,
                open_stream.read_local_shuffle,
                callback,
            ),
            ParsedPayload::BatchOpenStream(open_stream_list) => self.handle_batch_open_stream(
                client,
                open_stream_list,
                rpc_request.request_id,
                callback,
            ),
            ParsedPayload::BufferStreamEnd(buffer_stream_end) => {
                match StreamType::try_from(buffer_stream_end.stream_type) {
                    Ok(stream_type) => self.handle_end_stream_from_client(
                        client,
                        buffer_stream_end.stream_id,
                        stream_type,
                    ),
                    Err(_) => {
                        error!(
                            stream_type = buffer_stream_end.stream_type,
                            stream_id = buffer_stream_end.stream_id,
                            "Received a PbBufferStreamEnd message with unknown type {}",
                            buffer_stream_end.stream_type
                        );
                        Ok(())
                    }
                }
            }
            ParsedPayload::ReadAddCredit(read_add_credit) => self.handle_read_add_credit(
                client,
                read_add_credit.credit,
                read_add_credit.stream_id,
                rpc_request.request_id,
                Some(callback),
            ),
            ParsedPayload::NotifyRequiredSegment(notify) => self.handle_notify_required_segment(
                client,
                notify.required_segment_id,
                notify.stream_id,
                notify.sub_partition_id,
                rpc_request.request_id,
                callback,
            ),
            ParsedPayload::ChunkFetchRequest(chunk_fetch_req) => {
                match chunk_fetch_req.stream_chunk_slice {
                    Some(pb_slice) => {
                        let slice = StreamChunkSlice::from_proto(&pb_slice);
                        self.handle_chunk_fetch_request(client, slice);
                        Ok(())
                    }
                    None => {
                        let err = CelebornError::celeborn_io(
                            "PbChunkFetchRequest is missing streamChunkSlice",
                        );
                        warn!(
                            request_id = rpc_request.request_id,
                            remote = %remote_address_for_client(client),
                            "{err}"
                        );
                        callback.on_failure(err);
                        Ok(())
                    }
                }
            }
            other => {
                let err = CelebornError::celeborn_io(format!(
                    "Unknown message {:?} in FetchHandler",
                    other.message_type()
                ));
                error!(
                    request_id = rpc_request.request_id,
                    message_type = ?other.message_type(),
                    "{err}"
                );
                callback.on_failure(err);
                Ok(())
            }
        }
    }

    fn handle_legacy_rpc_message(
        self: &Arc<Self>,
        client: &TransportClient,
        rpc_request_id: i64,
        body: Bytes,
        callback: Arc<dyn RpcResponseCallback>,
    ) -> CelebornResult<()> {
        let decoded = match Message::decode_from_byte_buffer(body) {
            Ok(msg) => msg,
            Err(err) => {
                error!(
                    request_id = rpc_request_id,
                    error = %err,
                    remote = %remote_address_for_client(client),
                    "Catch an error when handle legacy rpc message."
                );
                callback.on_failure(CelebornError::celeborn_io(format!(
                    "Failed to decode legacy RPC message: {err}"
                )));
                return Ok(());
            }
        };

        match decoded {
            Message::Request(RequestMessage::OpenStream(open_stream)) => {
                let shuffle_key = String::from_utf8_lossy(&open_stream.shuffle_key).into_owned();
                let file_name = String::from_utf8_lossy(&open_stream.file_name).into_owned();
                self.handle_open_stream_internal(
                    client,
                    shuffle_key,
                    file_name,
                    open_stream.start_map_index,
                    open_stream.end_map_index,
                    0,
                    rpc_request_id,
                    true,
                    false, // legacy OpenStream doesn't support readLocalShuffle
                    callback,
                )
            }
            Message::Request(RequestMessage::OpenStreamWithCredit(open_stream_with_credit)) => {
                let shuffle_key =
                    String::from_utf8_lossy(&open_stream_with_credit.shuffle_key).into_owned();
                let file_name =
                    String::from_utf8_lossy(&open_stream_with_credit.file_name).into_owned();
                self.handle_open_stream_internal(
                    client,
                    shuffle_key,
                    file_name,
                    open_stream_with_credit.start_index,
                    open_stream_with_credit.end_index,
                    open_stream_with_credit.initial_credit,
                    rpc_request_id,
                    true,
                    false,
                    callback,
                )
            }
            other => {
                let err = CelebornError::celeborn_io(format!(
                    "Received an unknown message type id: {}",
                    other.msg_type().id()
                ));
                error!(
                    request_id = rpc_request_id,
                    msg_type_id = other.msg_type().id(),
                    "{err}"
                );
                callback.on_failure(err);
                Ok(())
            }
        }
    }

    // -----------------------------------------------------------------------
    // Reduce OpenStream & BatchOpenStream
    // -----------------------------------------------------------------------

    /// Registers a prepared reduce [`FileInfo`] (unsorted or already sorted) on
    /// `chunk_stream_manager` and returns the wire [`PbStreamHandler`].
    #[allow(clippy::too_many_arguments)]
    fn finish_reduce_stream_registration(
        &self,
        client: &TransportClient,
        shuffle_key: &str,
        file_name: &str,
        start_index: i32,
        end_index: i32,
        read_local_shuffle: bool,
        stream_id: i64,
        file_info: &FileInfo,
    ) -> CelebornResult<PbStreamHandler> {
        let meta = file_info
            .reduce_file_meta()
            .map_err(|err| CelebornError::celeborn_io(err.to_string()))?;
        let num_chunks = i32::try_from(meta.num_chunks()).unwrap_or(i32::MAX);
        let auth_app_id = client.client_id();

        let stream_handler = if read_local_shuffle && !file_info.is_memory() {
            let disk_info = file_info.as_disk().ok_or_else(|| {
                CelebornError::celeborn_io("Expected DiskFileInfo for readLocalShuffle")
            })?;
            let mut opts =
                RegisterStreamOptions::new(shuffle_key, file_name).with_stream_id(stream_id);
            if let Some(app_id) = auth_app_id {
                opts = opts.with_app_id(app_id);
            }
            self.chunk_stream_manager.register_stream_with_options(opts);
            make_stream_handler(
                stream_id,
                num_chunks,
                Some(meta.chunk_offsets()),
                Some(disk_info.file_path().to_string()),
            )
        } else {
            match file_info {
                FileInfo::Disk(disk_info) if disk_info.is_dfs() => {
                    let mut opts = RegisterStreamOptions::new(shuffle_key, file_name)
                        .with_stream_id(stream_id);
                    if let Some(app_id) = auth_app_id {
                        opts = opts.with_app_id(app_id);
                    }
                    self.chunk_stream_manager.register_stream_with_options(opts);
                    make_stream_handler(stream_id, 0, None, None)
                }
                FileInfo::Disk(disk_info) => {
                    let buffers =
                        FileChunkBuffers::from_disk_file_info(disk_info, &self.transport_conf)
                            .map_err(CelebornError::from)?;
                    let fetch_time_metric =
                        self.get_fetch_time_metric(Path::new(disk_info.file_path()));
                    let mut opts = RegisterStreamOptions::new(shuffle_key, file_name)
                        .with_stream_id(stream_id)
                        .with_buffers(StreamChunkBuffers::File(buffers))
                        .with_fetch_time_metric(fetch_time_metric);
                    if let Some(app_id) = auth_app_id {
                        opts = opts.with_app_id(app_id);
                    }
                    self.chunk_stream_manager.register_stream_with_options(opts);
                    Self::log_reduce_stream_registered(
                        stream_id,
                        file_name,
                        num_chunks,
                        start_index,
                        end_index,
                        client,
                    );
                    make_stream_handler(stream_id, num_chunks, None, None)
                }
                FileInfo::Memory(mem_info) => {
                    let buffers = MemoryChunkBuffers::from_memory_file_info(mem_info)
                        .map_err(CelebornError::from)?;
                    let mut opts = RegisterStreamOptions::new(shuffle_key, file_name)
                        .with_stream_id(stream_id)
                        .with_buffers(StreamChunkBuffers::Memory(buffers));
                    if let Some(app_id) = auth_app_id {
                        opts = opts.with_app_id(app_id);
                    }
                    self.chunk_stream_manager.register_stream_with_options(opts);
                    Self::log_reduce_stream_registered(
                        stream_id,
                        file_name,
                        num_chunks,
                        start_index,
                        end_index,
                        client,
                    );
                    make_stream_handler(stream_id, num_chunks, None, None)
                }
            }
        };

        self.worker_source
            .inc_counter(WorkerSource::OPEN_STREAM_SUCCESS_COUNT, 1);
        Ok(stream_handler)
    }

    fn log_reduce_stream_registered(
        stream_id: i64,
        file_name: &str,
        num_chunks: i32,
        start_index: i32,
        end_index: i32,
        client: &TransportClient,
    ) {
        if num_chunks == 0 {
            debug!(
                stream_id,
                file_name,
                start_index,
                end_index,
                remote = %remote_address_for_client(client),
                "StreamId {stream_id}, fileName {file_name}, mapRange [{start_index}-{end_index}] is empty."
            );
        } else {
            debug!(
                stream_id,
                file_name,
                num_chunks,
                start_index,
                end_index,
                remote = %remote_address_for_client(client),
                "StreamId {stream_id}, fileName {file_name}, numChunks {num_chunks}, mapRange [{start_index}-{end_index}]."
            );
        }
    }

    /// Synchronizes any newly created sorted buffer/index on a cached `MemoryFileInfo` back onto
    /// the `StorageManager`'s `MemoryFileInfo` handle (zero-copy `CompositeBuffer` clone).
    fn sync_memory_sorted_state(raw_info: &WriterFileInfo, cached_file_info: &FileInfo) {
        if let (WriterFileInfo::Memory(raw_mem), FileInfo::Memory(cached_mem)) =
            (raw_info, cached_file_info)
        {
            if raw_mem.sorted_buffer().is_none() {
                if let Some(sb) = cached_mem.sorted_buffer() {
                    raw_mem.set_sorted_buffer(sb);
                }
            }
            if raw_mem.sorted_indexes().is_none() {
                if let Some(si) = cached_mem.sorted_indexes() {
                    raw_mem.set_sorted_indexes(si);
                }
            }
        }
    }

    /// Non-blocking first phase of reduce `OpenStream`: atomically decides via
    /// `needs_sort_for_reduce_stream` whether the stream can be registered immediately on the
    /// unsorted file or requires `PartitionFilesSorter` resolution.
    #[allow(clippy::too_many_arguments)]
    fn prepare_reduce_open_stream_with_raw(
        &self,
        client: &TransportClient,
        shuffle_key: &str,
        file_name: &str,
        start_index: i32,
        end_index: i32,
        read_local_shuffle: bool,
        raw_info: WriterFileInfo,
    ) -> PreparedReduceStream {
        debug!(
            shuffle_key,
            file_name,
            start_index,
            end_index,
            remote = %remote_address_for_client(client),
            "Received open stream request {shuffle_key} {file_name} {start_index} {end_index}"
        );
        let cached_file_info = self.resolve_cached_file_info(shuffle_key, file_name, &raw_info);
        let stream_id = self.chunk_stream_manager.next_stream_id();

        // After crash recovery (e.g., immediate SIGKILL after sorting and deleting the origin
        // file), StorageManager's committedFileInfos DB may still record `ReduceFileMeta::sorted =
        // false` while PartitionFilesSorter reloaded `file_id` into `sorted_shuffle_files`.
        // Consult PartitionFilesSorter before deciding whether the origin file can be read
        // directly, and mark the cached ReduceFileMeta sorted so subsequent checks stay in sync.
        let file_id = format!("{shuffle_key}-{file_name}");
        let already_sorted_in_sorter = self
            .partitions_sorter
            .read()
            .as_ref()
            .and_then(|sorter| sorter.get_sorted_shuffle_files(shuffle_key))
            .is_some_and(|files| files.contains(&file_id));
        if already_sorted_in_sorter {
            if let Ok(reduce_meta) = cached_file_info.reduce_file_meta() {
                reduce_meta.set_sorted();
            }
        }

        let needs_sort = if already_sorted_in_sorter {
            true
        } else {
            match needs_sort_for_reduce_stream(&cached_file_info, stream_id, start_index, end_index)
            {
                Ok(v) => v,
                Err(err) => {
                    return PreparedReduceStream::Ready(Self::build_pb_stream_handler_opt(
                        client,
                        shuffle_key,
                        file_name,
                        Err(err),
                    ));
                }
            }
        };

        if needs_sort {
            let (sort_start_index, sort_end_index) = if end_index == -1 {
                (start_index.max(0), i32::MAX)
            } else {
                (start_index, end_index)
            };
            return PreparedReduceStream::NeedsSort(PendingReduceSort {
                raw_info,
                cached_file_info,
                file_name: file_name.to_string(),
                stream_id,
                start_index: sort_start_index,
                end_index: sort_end_index,
                read_local_shuffle,
            });
        }

        // Keep raw WriterFileInfo's stream set synchronized alongside cached_file_info and pin the
        // exact FileInfo instance for BufferStreamEnd cleanup.
        let pinned_unsorted = end_index == i32::MAX || end_index == -1;
        if pinned_unsorted {
            self.pinned_stream_file_infos.insert(
                stream_id,
                PinnedStreamFileInfo {
                    shuffle_key: shuffle_key.to_string(),
                    file_info: Arc::clone(&cached_file_info),
                },
            );
            let _ = match &raw_info {
                WriterFileInfo::Disk(d) => d.add_stream(stream_id),
                WriterFileInfo::Memory(m) => m.add_stream(stream_id),
            };
        }

        let res = self.finish_reduce_stream_registration(
            client,
            shuffle_key,
            file_name,
            start_index,
            end_index,
            read_local_shuffle,
            stream_id,
            &cached_file_info,
        );
        if res.is_err() && pinned_unsorted {
            self.pinned_stream_file_infos.remove(&stream_id);
            let _ = cached_file_info.close_stream(stream_id);
            let _ = match &raw_info {
                WriterFileInfo::Disk(d) => d.close_stream(stream_id),
                WriterFileInfo::Memory(m) => m.close_stream(stream_id),
            };
        }

        PreparedReduceStream::Ready(Self::build_pb_stream_handler_opt(
            client,
            shuffle_key,
            file_name,
            res,
        ))
    }

    /// Non-blocking first phase of reduce `OpenStream` that resolves `raw_info` from the file
    /// store before delegating to [`Self::prepare_reduce_open_stream_with_raw`].
    #[allow(clippy::too_many_arguments)]
    fn prepare_reduce_open_stream(
        &self,
        client: &TransportClient,
        shuffle_key: &str,
        file_name: &str,
        start_index: i32,
        end_index: i32,
        read_local_shuffle: bool,
    ) -> PreparedReduceStream {
        match self.get_raw_file_info(shuffle_key, file_name) {
            Ok(raw_info) => self.prepare_reduce_open_stream_with_raw(
                client,
                shuffle_key,
                file_name,
                start_index,
                end_index,
                read_local_shuffle,
                raw_info,
            ),
            Err(err) => PreparedReduceStream::Ready(Self::build_pb_stream_handler_opt(
                client,
                shuffle_key,
                file_name,
                Err(err),
            )),
        }
    }

    /// Async completion phase for a [`PendingReduceSort`] via
    /// `PartitionFilesSorter::get_sorted_file_info` (never blocks Tokio worker threads).
    async fn complete_pending_reduce_sort_async(
        self: &Arc<Self>,
        client: &TransportClient,
        shuffle_key: &str,
        pending: PendingReduceSort,
    ) -> PbStreamHandlerOpt {
        let file_name = pending.file_name;
        let result: CelebornResult<PbStreamHandler> = async {
            let sorter = self.partitions_sorter.read().clone().ok_or_else(|| {
                CelebornError::celeborn_io(format!(
                    "PartitionFilesSorter is not initialized for range read of {file_name} ({shuffle_key})"
                ))
            })?;
            let sorted = sorter
                .get_sorted_file_info(
                    shuffle_key,
                    &file_name,
                    Arc::clone(&pending.cached_file_info),
                    pending.start_index,
                    pending.end_index,
                )
                .await
                .map_err(sorter_error_to_celeborn)?;
            Self::sync_memory_sorted_state(&pending.raw_info, &pending.cached_file_info);
            self.finish_reduce_stream_registration(
                client,
                shuffle_key,
                &file_name,
                pending.start_index,
                pending.end_index,
                pending.read_local_shuffle,
                pending.stream_id,
                &sorted,
            )
        }
        .await;

        Self::build_pb_stream_handler_opt(client, shuffle_key, &file_name, result)
    }

    /// Synchronous completion phase for a [`PendingReduceSort`], ONLY invoked when no Tokio
    /// runtime is active on the current thread (`tokio::runtime::Handle::try_current().is_err()`).
    fn complete_pending_reduce_sort_blocking(
        &self,
        client: &TransportClient,
        shuffle_key: &str,
        pending: PendingReduceSort,
    ) -> PbStreamHandlerOpt {
        let file_name = pending.file_name;
        let result: CelebornResult<PbStreamHandler> = (|| {
            let sorter = self.partitions_sorter.read().clone().ok_or_else(|| {
                CelebornError::celeborn_io(format!(
                    "PartitionFilesSorter is not initialized for range read of {file_name} ({shuffle_key})"
                ))
            })?;
            let sorted = sorter
                .get_sorted_file_info_blocking(
                    shuffle_key,
                    &file_name,
                    Arc::clone(&pending.cached_file_info),
                    pending.start_index,
                    pending.end_index,
                )
                .map_err(sorter_error_to_celeborn)?;
            Self::sync_memory_sorted_state(&pending.raw_info, &pending.cached_file_info);
            self.finish_reduce_stream_registration(
                client,
                shuffle_key,
                &file_name,
                pending.start_index,
                pending.end_index,
                pending.read_local_shuffle,
                pending.stream_id,
                &sorted,
            )
        })();

        Self::build_pb_stream_handler_opt(client, shuffle_key, &file_name, result)
    }

    fn build_pb_stream_handler_opt(
        client: &TransportClient,
        shuffle_key: &str,
        file_name: &str,
        result: CelebornResult<PbStreamHandler>,
    ) -> PbStreamHandlerOpt {
        match result {
            Ok(handler) => PbStreamHandlerOpt {
                status: StatusCode::Success as i32,
                stream_handler: Some(handler),
                error_msg: String::new(),
            },
            Err(err) => {
                let msg = format!(
                    "Read file: {file_name} with shuffleKey: {shuffle_key} error from {}, Exception: {err}",
                    remote_address_for_client(client)
                );
                PbStreamHandlerOpt {
                    status: StatusCode::OpenStreamFailed as i32,
                    stream_handler: None,
                    error_msg: msg,
                }
            }
        }
    }

    fn handle_batch_open_stream(
        self: &Arc<Self>,
        client: &TransportClient,
        open_stream_list: PbOpenStreamList,
        _rpc_request_id: i64,
        callback: Arc<dyn RpcResponseCallback>,
    ) -> CelebornResult<()> {
        let shuffle_key = open_stream_list.shuffle_key;
        self.check_auth_for_shuffle_key(client, &shuffle_key)?;

        let files = open_stream_list.file_name;
        let start_indices = open_stream_list.start_index;
        let end_indices = open_stream_list.end_index;
        let read_local_flags = open_stream_list.read_local_shuffle;

        if files.len() != start_indices.len() || files.len() != end_indices.len() {
            return Err(CelebornError::celeborn_io(format!(
                "PbOpenStreamList field length mismatch for {shuffle_key}: files={}, startIndex={}, endIndex={}",
                files.len(),
                start_indices.len(),
                end_indices.len()
            )));
        }

        self.record_app_active_connection(client, &shuffle_key);
        let timer = TimerGuard::start(
            Arc::clone(&self.worker_source),
            WorkerSource::OPEN_STREAM_TIME,
        );

        // Run the non-blocking needs_sort decision for every entry first so any entry requiring
        // sorting is routed asynchronously whenever running inside a Tokio runtime.
        let mut prepared = Vec::with_capacity(files.len());
        let mut any_needs_sort = false;
        for idx in 0..files.len() {
            let read_local = read_local_flags.get(idx).copied().unwrap_or(false);
            let item = self.prepare_reduce_open_stream(
                client,
                &shuffle_key,
                &files[idx],
                start_indices[idx],
                end_indices[idx],
                read_local,
            );
            if matches!(item, PreparedReduceStream::NeedsSort(_)) {
                any_needs_sort = true;
            }
            prepared.push(item);
        }

        if any_needs_sort {
            if let Ok(rt) = tokio::runtime::Handle::try_current() {
                let this = Arc::clone(self);
                let client = client.clone();
                rt.spawn(async move {
                    let _timer = timer;
                    let mut opts = Vec::with_capacity(prepared.len());
                    for item in prepared {
                        let opt = match item {
                            PreparedReduceStream::Ready(opt) => opt,
                            PreparedReduceStream::NeedsSort(pending) => {
                                this.complete_pending_reduce_sort_async(
                                    &client,
                                    &shuffle_key,
                                    pending,
                                )
                                .await
                            }
                        };
                        if opt.status != StatusCode::Success as i32 {
                            this.worker_source
                                .inc_counter(WorkerSource::OPEN_STREAM_FAIL_COUNT, 1);
                        }
                        opts.push(opt);
                    }
                    let response = PbOpenStreamListResponse {
                        stream_handler_opt: opts,
                    };
                    let bytes = TransportMessage::from_proto(
                        ProtoMessageType::BatchOpenStreamResponse,
                        &response,
                    )
                    .to_bytes();
                    callback.on_success(bytes);
                });
                return Ok(());
            }
        }

        let mut opts = Vec::with_capacity(prepared.len());
        for item in prepared {
            let opt = match item {
                PreparedReduceStream::Ready(opt) => opt,
                PreparedReduceStream::NeedsSort(pending) => {
                    self.complete_pending_reduce_sort_blocking(client, &shuffle_key, pending)
                }
            };
            if opt.status != StatusCode::Success as i32 {
                self.worker_source
                    .inc_counter(WorkerSource::OPEN_STREAM_FAIL_COUNT, 1);
            }
            opts.push(opt);
        }
        timer.stop();

        let response = PbOpenStreamListResponse {
            stream_handler_opt: opts,
        };
        let bytes =
            TransportMessage::from_proto(ProtoMessageType::BatchOpenStreamResponse, &response)
                .to_bytes();
        callback.on_success(bytes);
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Single OpenStream (Reduce & Map Partitions)
    // -----------------------------------------------------------------------

    #[allow(clippy::too_many_arguments)]
    fn handle_open_stream_internal(
        self: &Arc<Self>,
        client: &TransportClient,
        shuffle_key: String,
        file_name: String,
        start_index: i32,
        end_index: i32,
        initial_credit: i32,
        _rpc_request_id: i64,
        is_legacy: bool,
        read_local_shuffle: bool,
        callback: Arc<dyn RpcResponseCallback>,
    ) -> CelebornResult<()> {
        self.check_auth_for_shuffle_key(client, &shuffle_key)?;

        self.record_app_active_connection(client, &shuffle_key);
        let timer = TimerGuard::start(
            Arc::clone(&self.worker_source),
            WorkerSource::OPEN_STREAM_TIME,
        );

        let raw_info = match self.get_raw_file_info(&shuffle_key, &file_name) {
            Ok(info) => info,
            Err(err) => {
                self.worker_source
                    .inc_counter(WorkerSource::OPEN_STREAM_FAIL_COUNT, 1);
                self.handle_rpc_io_exception(client, &shuffle_key, &file_name, err, &callback);
                timer.stop();
                return Ok(());
            }
        };

        let file_meta = match &raw_info {
            WriterFileInfo::Disk(d) => d.file_meta(),
            WriterFileInfo::Memory(m) => m.file_meta(),
        };

        match file_meta {
            FileMeta::Reduce(_) => {
                match self.prepare_reduce_open_stream_with_raw(
                    client,
                    &shuffle_key,
                    &file_name,
                    start_index,
                    end_index,
                    read_local_shuffle,
                    raw_info,
                ) {
                    PreparedReduceStream::Ready(opt) => {
                        self.reply_single_reduce_open_stream(
                            client,
                            &shuffle_key,
                            &file_name,
                            is_legacy,
                            opt,
                            &callback,
                        );
                        timer.stop();
                        Ok(())
                    }
                    PreparedReduceStream::NeedsSort(pending) => {
                        if let Ok(rt) = tokio::runtime::Handle::try_current() {
                            let this = Arc::clone(self);
                            let client = client.clone();
                            rt.spawn(async move {
                                let _timer = timer;
                                let opt = this
                                    .complete_pending_reduce_sort_async(
                                        &client,
                                        &shuffle_key,
                                        pending,
                                    )
                                    .await;
                                this.reply_single_reduce_open_stream(
                                    &client,
                                    &shuffle_key,
                                    &file_name,
                                    is_legacy,
                                    opt,
                                    &callback,
                                );
                            });
                            return Ok(());
                        }

                        let opt = self.complete_pending_reduce_sort_blocking(
                            client,
                            &shuffle_key,
                            pending,
                        );
                        self.reply_single_reduce_open_stream(
                            client,
                            &shuffle_key,
                            &file_name,
                            is_legacy,
                            opt,
                            &callback,
                        );
                        timer.stop();
                        Ok(())
                    }
                }
            }
            FileMeta::Map(_) => {
                let disk_info = match raw_info {
                    WriterFileInfo::Disk(d) => d,
                    WriterFileInfo::Memory(_) => {
                        let err = CelebornError::celeborn_io(format!(
                            "Map partition {file_name} for {shuffle_key} is unexpectedly backed by MemoryFileInfo"
                        ));
                        self.worker_source
                            .inc_counter(WorkerSource::OPEN_STREAM_FAIL_COUNT, 1);
                        self.handle_rpc_io_exception(
                            client,
                            &shuffle_key,
                            &file_name,
                            err,
                            &callback,
                        );
                        timer.stop();
                        return Ok(());
                    }
                };

                let channel: Arc<dyn CreditStreamChannel> = Arc::new(client.clone());

                // For remote DFS map partitions inside a Tokio runtime, open asynchronously so
                // we never block a Tokio worker thread.
                if disk_info.is_dfs() {
                    if let Ok(rt) = tokio::runtime::Handle::try_current() {
                        let this = Arc::clone(self);
                        let client = client.clone();
                        rt.spawn(async move {
                            let _timer = timer;
                            let cb_for_notify = Arc::clone(&callback);
                            let res = this
                                .credit_stream_manager
                                .register_stream_async(
                                    move |stream_id| {
                                        let pb = make_stream_handler(stream_id, 0, None, None);
                                        reply_stream_handler(&cb_for_notify, &pb, is_legacy);
                                        Ok(())
                                    },
                                    channel,
                                    shuffle_key.clone(),
                                    initial_credit,
                                    start_index,
                                    end_index,
                                    disk_info,
                                )
                                .await;
                            match res {
                                Ok(_) => {
                                    this.worker_source
                                        .inc_counter(WorkerSource::OPEN_STREAM_SUCCESS_COUNT, 1);
                                }
                                Err(err) => {
                                    this.worker_source
                                        .inc_counter(WorkerSource::OPEN_STREAM_FAIL_COUNT, 1);
                                    this.handle_rpc_io_exception(
                                        &client,
                                        &shuffle_key,
                                        &file_name,
                                        err,
                                        &callback,
                                    );
                                }
                            }
                        });
                        return Ok(());
                    }
                }

                let cb_for_notify = Arc::clone(&callback);
                let res = self.credit_stream_manager.register_stream(
                    move |stream_id| {
                        let pb = make_stream_handler(stream_id, 0, None, None);
                        reply_stream_handler(&cb_for_notify, &pb, is_legacy);
                        Ok(())
                    },
                    channel,
                    shuffle_key.clone(),
                    initial_credit,
                    start_index,
                    end_index,
                    disk_info,
                );
                match res {
                    Ok(_) => {
                        self.worker_source
                            .inc_counter(WorkerSource::OPEN_STREAM_SUCCESS_COUNT, 1);
                    }
                    Err(err) => {
                        self.worker_source
                            .inc_counter(WorkerSource::OPEN_STREAM_FAIL_COUNT, 1);
                        self.handle_rpc_io_exception(
                            client,
                            &shuffle_key,
                            &file_name,
                            err,
                            &callback,
                        );
                    }
                }
                timer.stop();
                Ok(())
            }
        }
    }

    fn reply_single_reduce_open_stream(
        &self,
        client: &TransportClient,
        shuffle_key: &str,
        file_name: &str,
        is_legacy: bool,
        opt: PbStreamHandlerOpt,
        callback: &Arc<dyn RpcResponseCallback>,
    ) {
        if opt.status != StatusCode::Success as i32 {
            self.worker_source
                .inc_counter(WorkerSource::OPEN_STREAM_FAIL_COUNT, 1);
            let err = CelebornError::celeborn_io(opt.error_msg);
            self.handle_rpc_io_exception(client, shuffle_key, file_name, err, callback);
            return;
        }
        match opt.stream_handler {
            Some(handler) => reply_stream_handler(callback, &handler, is_legacy),
            None => {
                self.worker_source
                    .inc_counter(WorkerSource::OPEN_STREAM_FAIL_COUNT, 1);
                let err = CelebornError::celeborn_io(format!(
                    "Missing PbStreamHandler in SUCCESS response for {file_name} ({shuffle_key})"
                ));
                self.handle_rpc_io_exception(client, shuffle_key, file_name, err, callback);
            }
        }
    }

    fn handle_rpc_io_exception(
        &self,
        client: &TransportClient,
        shuffle_key: &str,
        file_name: &str,
        ioe: CelebornError,
        callback: &Arc<dyn RpcResponseCallback>,
    ) {
        error!(
            file_name,
            shuffle_key,
            remote = %remote_address_for_client(client),
            error = %ioe,
            "Read file: {file_name} with shuffleKey: {shuffle_key} error from {}",
            remote_address_for_client(client)
        );
        callback.on_failure(wrap_io_to_unretryable_wire(ioe));
    }

    // -----------------------------------------------------------------------
    // Stream End, ReadAddCredit, NotifyRequiredSegment, ReadReducerPartitionEnd
    // -----------------------------------------------------------------------

    #[inline]
    fn record_app_active_connection(&self, client: &TransportClient, shuffle_key: &str) {
        if self.worker_source.is_metrics_app_level_enabled() {
            let channel_id = channel_id_for_client(client);
            self.worker_source
                .record_app_active_connection(&channel_id, shuffle_key);
        }
    }

    fn handle_end_stream_from_client(
        &self,
        client: &TransportClient,
        stream_id: i64,
        stream_type: StreamType,
    ) -> CelebornResult<()> {
        match stream_type {
            StreamType::ChunkStream => {
                if let Some(existing) = self.chunk_stream_manager.get_stream_state(stream_id) {
                    self.check_auth_for_shuffle_key(client, existing.shuffle_key())?;
                }
                if let Some(stream_state) = self.chunk_stream_manager.remove_stream_state(stream_id)
                {
                    let shuffle_key = stream_state.shuffle_key();
                    let file_name = stream_state.file_name();
                    self.record_app_active_connection(client, shuffle_key);

                    // Release stream pin on the exact FileInfo instance pinned at OpenStream time
                    // (observed by PartitionFilesSorter cleaner even if file_info_cache was replaced).
                    if let Some((_, pinned)) = self.pinned_stream_file_infos.remove(&stream_id) {
                        let _ = pinned.file_info.close_stream(stream_id);
                    }
                    // Also release on cached FileInfo if present.
                    let cache_key = (shuffle_key.to_string(), file_name.to_string());
                    if let Some(cached) = self.file_info_cache.get(&cache_key) {
                        let _ = cached.file_info.close_stream(stream_id);
                    }
                    // Also release on StorageManager's raw WriterFileInfo if still registered.
                    if let Ok(raw) = self.get_raw_file_info(shuffle_key, file_name) {
                        let _ = match raw {
                            WriterFileInfo::Disk(d) => d.close_stream(stream_id),
                            WriterFileInfo::Memory(m) => m.close_stream(stream_id),
                        };
                    }
                }
                Ok(())
            }
            StreamType::CreditStream => {
                if let Some(shuffle_key) =
                    self.credit_stream_manager.get_stream_shuffle_key(stream_id)
                {
                    self.check_auth_for_shuffle_key(client, &shuffle_key)?;
                    self.record_app_active_connection(client, &shuffle_key);
                    self.credit_stream_manager
                        .notify_stream_end_by_client(stream_id);
                }
                Ok(())
            }
        }
    }

    fn handle_read_add_credit(
        &self,
        client: &TransportClient,
        credit: i32,
        stream_id: i64,
        request_id: i64,
        callback: Option<Arc<dyn RpcResponseCallback>>,
    ) -> CelebornResult<()> {
        if let Some(shuffle_key) = self.credit_stream_manager.get_stream_shuffle_key(stream_id) {
            self.check_auth_for_shuffle_key(client, &shuffle_key)?;
            self.record_app_active_connection(client, &shuffle_key);
            self.credit_stream_manager.add_credit(credit, stream_id);
            if request_id != -1 {
                if let Some(cb) = callback {
                    cb.on_success(Bytes::new());
                } else {
                    let _ = client.send_message(Message::Response(ResponseMessage::RpcResponse(
                        RpcResponse::new(request_id, ManagedBuffer::empty()),
                    )));
                }
            }
        }
        Ok(())
    }

    fn handle_notify_required_segment(
        &self,
        client: &TransportClient,
        required_segment_id: i32,
        stream_id: i64,
        sub_partition_id: i32,
        _request_id: i64,
        callback: Arc<dyn RpcResponseCallback>,
    ) -> CelebornResult<()> {
        debug!(
            stream_id,
            required_segment_id,
            sub_partition_id,
            "Handle NotifyRequiredSegment with streamId: {stream_id}, requiredSegmentId: {required_segment_id}"
        );
        if let Some(shuffle_key) = self.credit_stream_manager.get_stream_shuffle_key(stream_id) {
            self.check_auth_for_shuffle_key(client, &shuffle_key)?;
            self.record_app_active_connection(client, &shuffle_key);
            self.credit_stream_manager.notify_required_segment(
                required_segment_id,
                stream_id,
                sub_partition_id,
            );
            callback.on_success(Bytes::new());
        }
        Ok(())
    }

    fn handle_read_reducer_partition_end(
        &self,
        client: &TransportClient,
        req: PbReadReducerPartitionEnd,
        callback: Arc<dyn RpcResponseCallback>,
    ) {
        debug!(
            shuffle_id = req.shuffle_id,
            partition_id = req.partition_id,
            start_map_index = req.start_max_index,
            end_map_index = req.end_map_index,
            crc32 = req.crc32,
            bytes_written = req.bytes_written,
            remote = %remote_address_for_client(client),
            "Handle ReadReducerPartitionEnd"
        );

        let response =
            if let Some(custom_handler) = self.read_reducer_partition_end_handler.read().clone() {
                custom_handler(client, &req)
            } else {
                PbReadReducerPartitionEndResponse {
                    status: StatusCode::Success as i32,
                    error_msg: String::new(),
                }
            };

        let bytes = TransportMessage::from_proto(
            ProtoMessageType::ReadReducerPartitionEndResponse,
            &response,
        )
        .to_bytes();
        callback.on_success(bytes);
    }

    // -----------------------------------------------------------------------
    // ChunkFetchRequest (Binary Frame 0 & Protobuf PbChunkFetchRequest 63)
    // -----------------------------------------------------------------------

    fn handle_chunk_fetch_request(
        self: &Arc<Self>,
        client: &TransportClient,
        stream_chunk_slice: StreamChunkSlice,
    ) {
        let remote_sock = client.socket_address();
        debug!(
            remote = ?remote_sock,
            slice = %stream_chunk_slice,
            "Received req from {:?} to fetch block {stream_chunk_slice}",
            remote_sock
        );

        let Some(stream_state) = self
            .chunk_stream_manager
            .get_stream_state(stream_chunk_slice.stream_id)
        else {
            let message = format!(
                "Stream {} is not registered with worker. This can happen if the worker was restart recently.",
                stream_chunk_slice.stream_id
            );
            error!("{message}");
            self.worker_source
                .inc_counter(WorkerSource::FETCH_LOCAL_CHUNK_FAIL_COUNT, 1);
            let _ = client.send_message(Message::Response(ResponseMessage::ChunkFetchFailure(
                ChunkFetchFailure::new(stream_chunk_slice, message),
            )));
            return;
        };

        let storage_kind = stream_state.storage_kind();
        let (time_metric, success_counter, fail_counter) = storage_metrics_for_kind(storage_kind);

        // Enforce SASL cross-app isolation before serving chunk data.
        if let Err(auth_err) = self.check_auth_for_shuffle_key(client, stream_state.shuffle_key()) {
            let message = auth_err.to_string();
            warn!(
                remote = %remote_address_for_client(client),
                slice = %stream_chunk_slice,
                error = %message,
                "Unauthorized ChunkFetchRequest rejected"
            );
            self.worker_source.inc_counter(fail_counter, 1);
            let _ = client.send_message(Message::Response(ResponseMessage::ChunkFetchFailure(
                ChunkFetchFailure::new(stream_chunk_slice, message),
            )));
            return;
        }

        // Enforce maxChunksBeingTransferred backpressure.
        if let Some(chunks_being_transferred) = self
            .chunk_stream_manager
            .exceeds_max_chunks_being_transferred(self.max_chunk_being_transferred)
        {
            let threshold = self.max_chunk_being_transferred.unwrap_or(0);
            let message = format!(
                "Worker is too busy. The number of chunks being transferred {} exceeds {} {}.",
                chunks_being_transferred,
                entries::MAX_CHUNKS_BEING_TRANSFERRED.key(),
                Utils::bytes_to_string(threshold)
            );
            error!("{message}");
            self.worker_source.inc_counter(fail_counter, 1);
            let _ = client.send_message(Message::Response(ResponseMessage::ChunkFetchFailure(
                ChunkFetchFailure::new(stream_chunk_slice, message),
            )));
            return;
        }

        self.record_app_active_connection(client, stream_state.shuffle_key());

        let timer = TimerGuard::start(Arc::clone(&self.worker_source), time_metric);
        let fetch_time_metric = stream_state.fetch_time_metric().cloned();
        let fetch_begin = fetch_time_metric
            .as_ref()
            .map(|_| timer.start_time_or_now());
        let conn_id = connection_id_for_client(client);

        let is_remote = matches!(
            storage_kind,
            Some(ChunkStorageKind::Hdfs | ChunkStorageKind::S3 | ChunkStorageKind::Oss)
        );

        if is_remote {
            if let Ok(rt) = tokio::runtime::Handle::try_current() {
                let this = Arc::clone(self);
                let client = client.clone();
                rt.spawn(async move {
                    let guard = this
                        .chunk_stream_manager
                        .start_chunk_transfer_for_state(&stream_state, conn_id);
                    let fetch_result = stream_state
                        .get_chunk_slice_async(&stream_chunk_slice)
                        .await;
                    match fetch_result {
                        Ok(buf) => {
                            let worker_source = Arc::clone(&this.worker_source);
                            let _ = client
                                .send_message_async_with_callback(
                                    Message::Response(ResponseMessage::ChunkFetchSuccess(
                                        ChunkFetchSuccess::new(stream_chunk_slice, buf),
                                    )),
                                    move |send_res| {
                                        match send_res {
                                            Ok(()) => {
                                                debug!(
                                                    remote = ?remote_sock,
                                                    slice = %stream_chunk_slice,
                                                    "Sending ChunkFetchSuccess to {:?} succeeded, chunk {stream_chunk_slice}",
                                                    remote_sock
                                                );
                                                worker_source.inc_counter(success_counter, 1);
                                            }
                                            Err(err) => {
                                                warn!(
                                                    remote = ?remote_sock,
                                                    slice = %stream_chunk_slice,
                                                    error = %err,
                                                    "Sending ChunkFetchSuccess to {:?} failed, chunk {stream_chunk_slice}",
                                                    remote_sock
                                                );
                                                worker_source.inc_counter(fail_counter, 1);
                                            }
                                        }
                                        drop(guard);
                                        if let (Some(metric), Some(begin)) =
                                            (fetch_time_metric, fetch_begin)
                                        {
                                            metric.update(begin.elapsed().as_nanos() as i64);
                                        }
                                        timer.stop();
                                    },
                                )
                                .await;
                        }
                        Err(err) => {
                            drop(guard);
                            error!(
                                remote = ?remote_sock,
                                slice = %stream_chunk_slice,
                                error = %err,
                                "Error opening block {stream_chunk_slice} for request from {:?}",
                                remote_sock
                            );
                            this.worker_source.inc_counter(fail_counter, 1);
                            let _ = client.send_message(Message::Response(
                                ResponseMessage::ChunkFetchFailure(ChunkFetchFailure::new(
                                    stream_chunk_slice,
                                    chunk_stream_error_to_celeborn(err).to_string(),
                                )),
                            ));
                            timer.stop();
                        }
                    }
                });
                return;
            }
        }

        // Synchronous fast path for local disk and in-memory chunk buffers: enqueue outbound
        // transfer and tie in-flight guard, metrics, and timer stop to actual write/flush completion.
        match stream_state.get_chunk_slice(&stream_chunk_slice) {
            Ok(buf) => {
                let guard = self
                    .chunk_stream_manager
                    .start_chunk_transfer_for_state(&stream_state, conn_id);
                let worker_source = Arc::clone(&self.worker_source);
                let _ = client.send_message_with_callback(
                    Message::Response(ResponseMessage::ChunkFetchSuccess(
                        ChunkFetchSuccess::new(stream_chunk_slice, buf),
                    )),
                    move |send_res| {
                        match send_res {
                            Ok(()) => {
                                debug!(
                                    remote = ?remote_sock,
                                    slice = %stream_chunk_slice,
                                    "Sending ChunkFetchSuccess to {:?} succeeded, chunk {stream_chunk_slice}",
                                    remote_sock
                                );
                                worker_source.inc_counter(success_counter, 1);
                            }
                            Err(err) => {
                                warn!(
                                    remote = ?remote_sock,
                                    slice = %stream_chunk_slice,
                                    error = %err,
                                    "Sending ChunkFetchSuccess to {:?} failed, chunk {stream_chunk_slice}",
                                    remote_sock
                                );
                                worker_source.inc_counter(fail_counter, 1);
                            }
                        }
                        drop(guard);
                        if let (Some(metric), Some(begin)) = (fetch_time_metric, fetch_begin) {
                            metric.update(begin.elapsed().as_nanos() as i64);
                        }
                        timer.stop();
                    },
                );
            }
            Err(err) => {
                error!(
                    remote = ?remote_sock,
                    slice = %stream_chunk_slice,
                    error = %err,
                    "Error opening block {stream_chunk_slice} for request from {:?}",
                    remote_sock
                );
                self.worker_source.inc_counter(fail_counter, 1);
                let _ = client.send_message(Message::Response(ResponseMessage::ChunkFetchFailure(
                    ChunkFetchFailure::new(
                        stream_chunk_slice,
                        chunk_stream_error_to_celeborn(err).to_string(),
                    ),
                )));
                timer.stop();
            }
        }
    }
}

// ---------------------------------------------------------------------------
// BaseMessageHandler Implementation
// ---------------------------------------------------------------------------

impl BaseMessageHandler for FetchHandler {
    fn receive(&self, client: &TransportClient, msg: RequestMessage) -> CelebornResult<()> {
        match msg {
            RequestMessage::BufferStreamEnd(r) => {
                self.handle_end_stream_from_client(client, r.stream_id());
                Ok(())
            }
            RequestMessage::ReadAddCredit(r) => {
                self.handle_read_add_credit(client, r.credit(), r.stream_id(), -1, None)
            }
            RequestMessage::ChunkFetchRequest(r) => {
                self.inner
                    .handle_chunk_fetch_request(client, r.stream_chunk_slice);
                Ok(())
            }
            unknown => Err(CelebornError::runtime(format!(
                "Unknown message type id: {}",
                unknown.msg_type().id()
            ))),
        }
    }

    fn receive_with_callback(
        &self,
        client: &TransportClient,
        msg: RequestMessage,
        callback: Arc<dyn RpcResponseCallback>,
    ) -> CelebornResult<()> {
        match msg {
            RequestMessage::RpcRequest(rpc_request) => {
                self.inner.handle_rpc_request(client, rpc_request, callback)
            }
            other => Err(CelebornError::runtime(format!(
                "Expected RpcRequest in receive_with_callback, got message type id: {}",
                other.msg_type().id()
            ))),
        }
    }

    fn check_registered(&self) -> bool {
        self.inner
            .registered
            .read()
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Acquire))
    }

    fn channel_active(&self, client: &TransportClient) {
        debug!(remote = ?client.socket_address(), "channel active {:?}", client.socket_address());
        self.inner
            .worker_source
            .connection_active(&channel_id_for_client(client));
    }

    fn channel_inactive(&self, client: &TransportClient) {
        self.inner
            .worker_source
            .connection_inactive(&channel_id_for_client(client));
        self.inner
            .chunk_stream_manager
            .connection_terminated_for_client(client);
        self.inner
            .credit_stream_manager
            .connection_terminated(client);
        debug!(remote = ?client.socket_address(), "channel inactive {:?}", client.socket_address());
    }

    fn exception_caught(&self, cause: &str, client: &TransportClient) {
        warn!(
            remote = ?client.socket_address(),
            cause,
            "exception caught {:?}: {cause}",
            client.socket_address()
        );
    }
}

// ---------------------------------------------------------------------------
// Unit & Integration Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    use std::collections::HashMap;
    use std::fs;
    use std::net::SocketAddr;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU16, AtomicUsize};
    use std::time::Duration;

    use crate::common::conf::transport_module;
    use crate::common::utils::{ReduceBatchHeader, BATCH_HEADER_SIZE};
    use crate::metrics::core::GaugeValue;
    use crate::metrics::Labels;
    use crate::proto::domain::{StorageType, TimeWindow, UserIdentifier};
    use crate::proto::file_meta::{CompositeBuffer, MapFileMeta, ReduceFileMeta, SegmentIndex};
    use crate::proto::pb::{
        PbBufferStreamEnd, PbNotifyRequiredSegment, PbOpenStream, PbReadAddCredit,
    };
    use crate::storage::memory::MemoryManagerOptions;
    use crate::transport::client::{
        rpc_callback, ConnectionOptions, InboundMessageHandler, SaslClientBootstrap,
        TransportClientBootstrap, TransportClientFactory,
    };
    use crate::transport::protocol::{
        BufferStreamEnd, ChunkFetchRequest, OpenStream, OpenStreamWithCredit, ReadAddCredit,
    };
    use crate::transport::sasl::{
        SaslCredentials, SaslServerBootstrap, SecretRegistry, SecretRegistryImpl,
    };
    use crate::transport::server::{
        TransportChannelHandler, TransportContext, TransportServer, TransportServerBootstrap,
    };
    use byteorder::{BigEndian, ByteOrder};
    use bytes::BytesMut;
    use parking_lot::Mutex;
    use tempfile::tempdir;

    use crate::fetch::readers::HEADER_BUFFER_SIZE;
    use crate::fetch::segment_map_partition::END_OF_SEGMENT_BUFFER_DATA_TYPE;

    // -----------------------------------------------------------------------
    // Test Infrastructure
    // -----------------------------------------------------------------------

    #[derive(Default)]
    struct InMemoryFileStore {
        files: DashMap<(String, String), WriterFileInfo>,
        metrics: DashMap<PathBuf, Arc<TimeWindow>>,
    }

    impl InMemoryFileStore {
        fn insert(&self, shuffle_key: &str, file_name: &str, info: WriterFileInfo) {
            self.files
                .insert((shuffle_key.to_string(), file_name.to_string()), info);
        }

        fn register_metric(&self, path: PathBuf, tw: Arc<TimeWindow>) {
            self.metrics.insert(path, tw);
        }
    }

    impl FetchFileStore for InMemoryFileStore {
        fn get_file_info(&self, shuffle_key: &str, file_name: &str) -> Option<WriterFileInfo> {
            self.files
                .get(&(shuffle_key.to_string(), file_name.to_string()))
                .map(|e| e.value().clone())
        }

        fn get_fetch_time_metric(&self, file: &Path) -> Option<ChunkFetchTimeMetric> {
            self.metrics
                .get(file)
                .map(|e| ChunkFetchTimeMetric::TimeWindow(Arc::clone(e.value())))
        }
    }

    enum TestServerBackend {
        Tcp {
            server: TransportServer,
            addr: SocketAddr,
        },
        InMemory {
            ctx: TransportContext,
            bootstraps: Vec<Arc<dyn TransportServerBootstrap>>,
            next_client_port: AtomicU16,
            server_channels: Mutex<Vec<TransportChannelHandler>>,
        },
    }

    struct TestServerHarness {
        handler: Arc<FetchHandler>,
        store: Arc<InMemoryFileStore>,
        backend: TestServerBackend,
        transport_conf: TransportConf,
        registered: Arc<AtomicBool>,
        memory_manager: Arc<MemoryManager>,
    }

    impl TestServerHarness {
        async fn start(
            conf: CelebornConf,
            bootstraps: Vec<Arc<dyn TransportServerBootstrap>>,
            sorter: Option<Arc<PartitionFilesSorter>>,
        ) -> Self {
            let transport_conf = TransportConf::new(transport_module::FETCH_MODULE, conf.clone());
            let worker_source = Arc::new(WorkerSource::new(&conf));
            let memory_manager = MemoryManager::with_options(
                &conf,
                MemoryManagerOptions {
                    max_direct_memory: Some(16 * 1024 * 1024),
                    ..Default::default()
                },
            )
            .expect("create MemoryManager");

            let handler = Arc::new(
                FetchHandler::new(
                    conf.clone(),
                    transport_conf.clone(),
                    worker_source,
                    Arc::clone(&memory_manager),
                )
                .expect("create FetchHandler"),
            );
            let store = Arc::new(InMemoryFileStore::default());
            let registered = Arc::new(AtomicBool::new(true));
            handler.init_with_store(
                Arc::clone(&store) as Arc<dyn FetchFileStore>,
                sorter,
                Arc::clone(&registered),
            );

            let ctx = TransportContext::new(
                transport_conf.clone(),
                Arc::clone(&handler) as Arc<dyn BaseMessageHandler>,
            )
            .expect("create TransportContext");
            let backend = match ctx
                .create_server(Some("127.0.0.1"), 0, bootstraps.clone())
                .await
            {
                Ok(server) => {
                    let addr = server.local_addr();
                    TestServerBackend::Tcp { server, addr }
                }
                Err(CelebornError::Io(ref io_err))
                    if io_err.kind() == std::io::ErrorKind::PermissionDenied =>
                {
                    TestServerBackend::InMemory {
                        ctx,
                        bootstraps,
                        next_client_port: AtomicU16::new(40_000),
                        server_channels: Mutex::new(Vec::new()),
                    }
                }
                Err(err) => panic!("bind FetchHandler TransportServer: {err:?}"),
            };
            Self {
                handler,
                store,
                backend,
                transport_conf,
                registered,
                memory_manager,
            }
        }

        async fn connect_client(&self) -> (TransportClient, Option<TransportClientFactory>) {
            self.connect_client_with_bootstraps(Vec::new())
                .await
                .expect("connect fetch client")
        }

        async fn connect_client_with_bootstraps(
            &self,
            bootstraps: Vec<Arc<dyn TransportClientBootstrap>>,
        ) -> CelebornResult<(TransportClient, Option<TransportClientFactory>)> {
            match &self.backend {
                TestServerBackend::Tcp { addr, .. } => {
                    let factory =
                        TransportClientFactory::new(self.transport_conf.clone(), bootstraps)?;
                    let client = factory.create_client("127.0.0.1", addr.port()).await?;
                    Ok((client, Some(factory)))
                }
                TestServerBackend::InMemory {
                    ctx,
                    bootstraps: server_bootstraps,
                    next_client_port,
                    server_channels,
                } => {
                    let client_port = next_client_port.fetch_add(1, Ordering::Relaxed);
                    let server_addr = SocketAddr::from(([127, 0, 0, 1], 19_090));
                    let client_addr = SocketAddr::from(([127, 0, 0, 1], client_port));
                    let (server_io, client_io) = tokio::io::duplex(256 * 1024);

                    let mut resolved_handler = Arc::clone(ctx.msg_handler());
                    for bootstrap in server_bootstraps {
                        resolved_handler =
                            bootstrap.do_bootstrap(Some(client_addr), resolved_handler);
                    }
                    let channel_handler = ctx.initialize_pipeline(
                        server_io,
                        Some(server_addr),
                        Some(client_addr),
                        resolved_handler,
                        false,
                    )?;
                    server_channels.lock().push(channel_handler);

                    let client = TransportClient::from_stream(
                        client_io,
                        self.transport_conf.clone(),
                        Some(client_addr),
                        Some(server_addr),
                        ConnectionOptions::default(),
                    );
                    for bootstrap in &bootstraps {
                        if let Err(err) = bootstrap.do_bootstrap(&client).await {
                            client.close();
                            return Err(CelebornError::from(err));
                        }
                    }
                    Ok((client, None))
                }
            }
        }

        async fn connect_bidirectional_client(
            &self,
        ) -> (TransportClient, Arc<ServerPushCollector>) {
            let collector = Arc::new(ServerPushCollector::default());
            let opts = ConnectionOptions {
                inbound_handler: Some(Arc::clone(&collector) as Arc<dyn InboundMessageHandler>),
                ..Default::default()
            };
            match &self.backend {
                TestServerBackend::Tcp { addr, .. } => {
                    let stream = tokio::net::TcpStream::connect(*addr)
                        .await
                        .expect("connect bidirectional tcp stream");
                    let local = stream.local_addr().ok();
                    let remote = stream.peer_addr().ok();
                    let client = TransportClient::from_stream(
                        stream,
                        self.transport_conf.clone(),
                        local,
                        remote,
                        opts,
                    );
                    (client, collector)
                }
                TestServerBackend::InMemory {
                    ctx,
                    bootstraps: server_bootstraps,
                    next_client_port,
                    server_channels,
                } => {
                    let client_port = next_client_port.fetch_add(1, Ordering::Relaxed);
                    let server_addr = SocketAddr::from(([127, 0, 0, 1], 19_090));
                    let client_addr = SocketAddr::from(([127, 0, 0, 1], client_port));
                    let (server_io, client_io) = tokio::io::duplex(256 * 1024);

                    let mut resolved_handler = Arc::clone(ctx.msg_handler());
                    for bootstrap in server_bootstraps {
                        resolved_handler =
                            bootstrap.do_bootstrap(Some(client_addr), resolved_handler);
                    }
                    let channel_handler = ctx
                        .initialize_pipeline(
                            server_io,
                            Some(server_addr),
                            Some(client_addr),
                            resolved_handler,
                            false,
                        )
                        .expect("initialize in-memory bidirectional pipeline");
                    server_channels.lock().push(channel_handler);

                    let client = TransportClient::from_stream(
                        client_io,
                        self.transport_conf.clone(),
                        Some(client_addr),
                        Some(server_addr),
                        opts,
                    );
                    (client, collector)
                }
            }
        }

        async fn shutdown(self) {
            self.handler.close();
            match self.backend {
                TestServerBackend::Tcp { server, .. } => {
                    server.close();
                }
                TestServerBackend::InMemory {
                    ctx,
                    server_channels,
                    ..
                } => {
                    for ch in server_channels.lock().drain(..) {
                        ch.client().close();
                    }
                    ctx.close();
                }
            }
            self.memory_manager.close();
        }
    }

    /// Builds a single 16-byte native-endian Celeborn reduce batch `[mapId, attemptId, batchId, len][payload]`.
    fn make_reduce_batch(map_id: i32, attempt_id: i32, batch_id: i32, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(BATCH_HEADER_SIZE + payload.len());
        let header = ReduceBatchHeader {
            map_id,
            attempt_id,
            batch_id,
            compressed_size: payload.len() as i32,
        };
        out.extend_from_slice(&header.encode());
        out.extend_from_slice(payload);
        out
    }

    /// Parses all reduce batches from a raw chunk byte buffer and returns `(map_id, payload)` pairs.
    fn parse_reduce_batches(mut data: &[u8]) -> Vec<(i32, Vec<u8>)> {
        let mut batches = Vec::new();
        while data.len() >= BATCH_HEADER_SIZE {
            let hdr = ReduceBatchHeader::decode(&data[..BATCH_HEADER_SIZE])
                .expect("valid reduce batch header");
            let payload_len = hdr.compressed_size as usize;
            let end = BATCH_HEADER_SIZE + payload_len;
            assert!(end <= data.len(), "truncated reduce batch payload");
            batches.push((hdr.map_id, data[BATCH_HEADER_SIZE..end].to_vec()));
            data = &data[end..];
        }
        assert!(data.is_empty(), "leftover bytes after reduce batches");
        batches
    }

    /// Writes a map-partition data file + `.index` file with `num_subpartitions` subpartitions
    /// and 1 region containing `buffers_per_subpartition` framed buffers.
    fn write_map_partition_files(
        dir: &Path,
        name: &str,
        num_subpartitions: i32,
        buffers_per_subpartition: usize,
        segment_granular: bool,
    ) -> Arc<DiskFileInfo> {
        let data_path = dir.join(name);
        let index_path = dir.join(format!("{name}.index"));

        let mut data_bytes = Vec::new();
        let mut index_bytes = Vec::new();
        let mut segment_indexes = Vec::new();

        for sub_id in 0..num_subpartitions {
            let start_offset = data_bytes.len() as i64;
            let mut seg_idx = SegmentIndex::new();
            for buf_idx in 0..buffers_per_subpartition {
                if segment_granular {
                    // Each segment has 2 records: data record at `buf_idx * 2` and EOS at `buf_idx * 2 + 1`.
                    seg_idx
                        .first_buffer_index_to_segment
                        .insert((buf_idx * 2) as i32, buf_idx as i32);
                }
                let mut payload = Vec::new();
                payload.push(1u8); // Flink DATA_BUFFER dataType
                payload.extend_from_slice(format!("sub-{sub_id}-buf-{buf_idx}").as_bytes());
                let mut hdr = [0u8; HEADER_BUFFER_SIZE];
                BigEndian::write_i32(&mut hdr[0..4], sub_id);
                BigEndian::write_i32(&mut hdr[4..8], 0); // attemptId
                BigEndian::write_i32(&mut hdr[8..12], buf_idx as i32); // batchId
                BigEndian::write_i32(&mut hdr[12..16], payload.len() as i32);
                data_bytes.extend_from_slice(&hdr);
                data_bytes.extend_from_slice(&payload);

                if segment_granular {
                    // Emit end-of-segment marker record (`payload[0] == END_OF_SEGMENT_BUFFER_DATA_TYPE`).
                    let eos_payload = [END_OF_SEGMENT_BUFFER_DATA_TYPE, buf_idx as u8];
                    let mut eos = [0u8; HEADER_BUFFER_SIZE];
                    BigEndian::write_i32(&mut eos[0..4], sub_id);
                    BigEndian::write_i32(&mut eos[4..8], 0);
                    BigEndian::write_i32(&mut eos[8..12], (buf_idx * 2 + 1) as i32);
                    BigEndian::write_i32(&mut eos[12..16], eos_payload.len() as i32);
                    data_bytes.extend_from_slice(&eos);
                    data_bytes.extend_from_slice(&eos_payload);
                }
            }
            let sub_len = data_bytes.len() as i64 - start_offset;
            let mut entry = [0u8; 16];
            BigEndian::write_i64(&mut entry[0..8], start_offset);
            BigEndian::write_i64(&mut entry[8..16], sub_len);
            index_bytes.extend_from_slice(&entry);
            if segment_granular {
                segment_indexes.push(seg_idx);
            }
        }

        fs::write(&data_path, &data_bytes).expect("write map data file");
        fs::write(&index_path, &index_bytes).expect("write map index file");

        let meta = if segment_granular {
            let mut writing_seg = HashMap::new();
            for sub_id in 0..num_subpartitions {
                writing_seg.insert(sub_id, buffers_per_subpartition.saturating_sub(1) as i32);
            }
            let m = MapFileMeta::with_segments(
                4096,
                num_subpartitions,
                true,
                writing_seg,
                segment_indexes,
            );
            m.set_is_writer_closed(true);
            m
        } else {
            MapFileMeta::new(4096, num_subpartitions)
        };
        meta.set_mount_point(dir.to_string_lossy().into_owned());

        Arc::new(DiskFileInfo::with_bytes_flushed(
            UserIdentifier::default(),
            false,
            FileMeta::Map(meta),
            data_path.to_string_lossy().into_owned(),
            Some(StorageType::Hdd),
            data_bytes.len() as i64,
        ))
    }

    /// Collects server-pushed credit-stream frames (`BacklogAnnouncement`, `ReadData`,
    /// `SubPartitionReadData`, `PbBufferStreamEnd`) arriving on a bidirectional client connection.
    #[derive(Default)]
    struct ServerPushCollector {
        frames: Mutex<Vec<RequestMessage>>,
    }

    impl ServerPushCollector {
        fn snapshot(&self) -> Vec<RequestMessage> {
            self.frames.lock().clone()
        }
    }

    impl InboundMessageHandler for ServerPushCollector {
        fn handle_request(&self, _client: &TransportClient, request: RequestMessage) {
            self.frames.lock().push(request);
        }
    }

    fn gauge_i64(source: &WorkerSource, name: &str) -> i64 {
        let ng = source
            .inner()
            .get_gauge(name, &Labels::new())
            .unwrap_or_else(|| panic!("gauge {name} not registered"));
        match ng.gauge.value() {
            GaugeValue::Int(v) => v,
            GaugeValue::UInt(v) => v as i64,
            GaugeValue::Float(v) => v as i64,
        }
    }

    // -----------------------------------------------------------------------
    // 1. Registration & Metrics Gauges
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn test_check_registered_and_gauges() {
        let conf = CelebornConf::new();
        let harness = TestServerHarness::start(conf, Vec::new(), None).await;

        assert!(harness.handler.check_registered());
        harness.registered.store(false, Ordering::Release);
        assert!(!harness.handler.check_registered());

        // Requests while unregistered must receive Worker Not Registered failure.
        let (client, _factory) = harness.connect_client().await;
        let open = PbOpenStream {
            shuffle_key: "app1-0".to_string(),
            file_name: "0-0-0".to_string(),
            start_index: 0,
            end_index: i32::MAX,
            initial_credit: 0,
            read_local_shuffle: false,
        };
        let req_bytes =
            TransportMessage::from_proto(ProtoMessageType::OpenStream, &open).to_bytes();
        let err = client
            .send_rpc_async(req_bytes, Duration::from_secs(5))
            .await
            .expect_err("unregistered worker must reject OpenStream");
        assert!(
            err.to_string().contains("Worker Not Registered"),
            "unexpected error: {err}"
        );

        // Re-register and check gauges track chunk stream registration.
        harness.registered.store(true, Ordering::Release);
        assert_eq!(
            gauge_i64(
                harness.handler.worker_source(),
                WorkerSource::ACTIVE_CHUNK_STREAM_COUNT
            ),
            0
        );
        assert_eq!(
            gauge_i64(
                harness.handler.worker_source(),
                WorkerSource::ACTIVE_CREDIT_STREAM_COUNT
            ),
            0
        );
        assert_eq!(
            gauge_i64(
                harness.handler.worker_source(),
                WorkerSource::ACTIVE_MAP_PARTITION_COUNT
            ),
            0
        );

        let sid = harness
            .handler
            .chunk_stream_manager()
            .register_stream_metadata(42, "app1-0", "0-0-0");
        assert_eq!(sid, 42);
        assert_eq!(
            gauge_i64(
                harness.handler.worker_source(),
                WorkerSource::ACTIVE_CHUNK_STREAM_COUNT
            ),
            1
        );
        harness
            .handler
            .chunk_stream_manager()
            .remove_stream_state(42);
        assert_eq!(
            gauge_i64(
                harness.handler.worker_source(),
                WorkerSource::ACTIVE_CHUNK_STREAM_COUNT
            ),
            0
        );

        client.close();
        harness.shutdown().await;
    }

    // -----------------------------------------------------------------------
    // 2. Reduce Local Disk OpenStream + ChunkFetch (PbChunkFetchRequest 63 & Binary 0) + StreamEnd
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn test_open_stream_reduce_local_and_chunk_fetch_both_wire_formats() {
        let dir = tempdir().expect("tempdir");
        let file_path = dir.path().join("0-0-0");
        let chunk0 = b"hello-chunk-zero-payload";
        let chunk1 = b"world-chunk-one-payload!!";
        let mut content = Vec::new();
        content.extend_from_slice(chunk0);
        content.extend_from_slice(chunk1);
        fs::write(&file_path, &content).expect("write chunk file");

        let meta = ReduceFileMeta::with_offsets_and_chunk_size(
            vec![0, chunk0.len() as i64, content.len() as i64],
            64 * 1024,
        );
        let disk_info = Arc::new(DiskFileInfo::with_bytes_flushed(
            UserIdentifier::default(),
            false,
            FileMeta::Reduce(meta),
            file_path.to_string_lossy().into_owned(),
            Some(StorageType::Hdd),
            content.len() as i64,
        ));

        let harness = TestServerHarness::start(CelebornConf::new(), Vec::new(), None).await;
        let fetch_tw = Arc::new(TimeWindow::new(16, 1));
        harness
            .store
            .register_metric(file_path.clone(), Arc::clone(&fetch_tw));
        harness.store.insert(
            "app1-0",
            "0-0-0",
            WriterFileInfo::Disk(Arc::clone(&disk_info)),
        );

        let (client, _factory) = harness.connect_client().await;

        // Open reduce stream via PbOpenStream
        let open_req = PbOpenStream {
            shuffle_key: "app1-0".to_string(),
            file_name: "0-0-0".to_string(),
            start_index: 0,
            end_index: i32::MAX,
            initial_credit: 0,
            read_local_shuffle: false,
        };
        let resp_bytes = client
            .send_rpc_async(
                TransportMessage::from_proto(ProtoMessageType::OpenStream, &open_req).to_bytes(),
                Duration::from_secs(5),
            )
            .await
            .expect("PbOpenStream response");
        let tm = TransportMessage::from_bytes(resp_bytes).expect("decode TransportMessage");
        let ParsedPayload::StreamHandler(stream_handler) =
            tm.get_parsed_payload().expect("parse StreamHandler")
        else {
            panic!("expected PbStreamHandler");
        };
        assert_eq!(stream_handler.num_chunks, 2);
        assert!(stream_handler.chunk_offsets.is_empty());
        assert!(stream_handler.full_path.is_empty());

        // Fetch chunk 0 using PbChunkFetchRequest (MessageType = 63) via TransportClient::fetch_chunk_async
        let buf0 = client
            .fetch_chunk_async(
                stream_handler.stream_id,
                0,
                0,
                i32::MAX,
                Duration::from_secs(5),
            )
            .await
            .expect("fetch chunk 0 via PbChunkFetchRequest");
        assert_eq!(buf0.to_bytes().expect("chunk0 bytes").as_ref(), chunk0);

        // Fetch sub-range of chunk 1 using legacy binary ChunkFetchRequest (frame type = 0)
        let slice = StreamChunkSlice::with_range(stream_handler.stream_id, 1, 6, 9);
        let (tx, rx) = tokio::sync::oneshot::channel::<CelebornResult<(i32, ManagedBuffer)>>();
        let tx = Arc::new(Mutex::new(Some(tx)));
        let tx_err = Arc::clone(&tx);
        let cb = crate::transport::client::chunk_callback(
            move |idx, buf| {
                if let Some(sender) = tx.lock().take() {
                    let _ = sender.send(Ok((idx, buf)));
                }
            },
            move |_idx, err| {
                if let Some(sender) = tx_err.lock().take() {
                    let _ = sender.send(Err(err));
                }
            },
        );
        client.handler().add_fetch_request(
            slice,
            crate::transport::client::FetchRequestInfo::with_timeout(Duration::from_secs(5), cb),
        );
        client
            .send_message(Message::Request(RequestMessage::ChunkFetchRequest(
                ChunkFetchRequest::new(slice),
            )))
            .expect("send legacy binary ChunkFetchRequest");
        let (idx, buf1_slice) = tokio::time::timeout(Duration::from_secs(5), rx)
            .await
            .expect("binary ChunkFetchRequest timeout")
            .expect("oneshot recv")
            .expect("chunk fetch ok");
        assert_eq!(idx, 1);
        assert_eq!(
            buf1_slice.to_bytes().expect("chunk1 slice bytes").as_ref(),
            &chunk1[6..15]
        );

        assert_eq!(
            harness
                .handler
                .worker_source()
                .get_counter_count(WorkerSource::OPEN_STREAM_SUCCESS_COUNT),
            1
        );
        wait_for_counter(
            harness.handler.worker_source(),
            WorkerSource::FETCH_LOCAL_CHUNK_SUCCESS_COUNT,
            2,
        )
        .await;
        assert!(fetch_tw.get_average() >= 0);

        // Close stream via PbBufferStreamEnd(ChunkStream)
        let end_msg = PbBufferStreamEnd {
            stream_type: StreamType::ChunkStream as i32,
            stream_id: stream_handler.stream_id,
        };
        let end_bytes =
            TransportMessage::from_proto(ProtoMessageType::BufferStreamEnd, &end_msg).to_bytes();
        client
            .send_rpc_no_reply(end_bytes)
            .expect("send PbBufferStreamEnd");

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if harness
                    .handler
                    .chunk_stream_manager()
                    .get_stream_state(stream_handler.stream_id)
                    .is_none()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("stream removed after PbBufferStreamEnd");
        assert!(disk_info.is_streams_empty().expect("streams empty check"));

        client.close();
        harness.shutdown().await;
    }

    // -----------------------------------------------------------------------
    // 3. Memory Partition OpenStream (including readLocalShuffle fallback) & ChunkFetch
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn test_open_stream_reduce_memory_partition() {
        let mut comp = CompositeBuffer::new();
        comp.push(Bytes::from_static(b"mem-chunk-0-data"));
        comp.push(Bytes::from_static(b"mem-chunk-1-data!!"));
        let meta = ReduceFileMeta::with_offsets_and_chunk_size(vec![0, 16, 34], 16);
        let mem_info = Arc::new(MemoryFileInfo::with_buffer(
            UserIdentifier::default(),
            false,
            FileMeta::Reduce(meta),
            comp,
        ));

        let harness = TestServerHarness::start(CelebornConf::new(), Vec::new(), None).await;
        harness
            .store
            .insert("app1-1", "1-0-0", WriterFileInfo::Memory(mem_info));

        let (client, _factory) = harness.connect_client().await;
        // Even with read_local_shuffle = true, MemoryFileInfo must register MemoryChunkBuffers.
        let open_req = PbOpenStream {
            shuffle_key: "app1-1".to_string(),
            file_name: "1-0-0".to_string(),
            start_index: 0,
            end_index: i32::MAX,
            initial_credit: 0,
            read_local_shuffle: true,
        };
        let resp_bytes = client
            .send_rpc_async(
                TransportMessage::from_proto(ProtoMessageType::OpenStream, &open_req).to_bytes(),
                Duration::from_secs(5),
            )
            .await
            .expect("open memory stream");
        let ParsedPayload::StreamHandler(sh) = TransportMessage::from_bytes(resp_bytes)
            .unwrap()
            .get_parsed_payload()
            .unwrap()
        else {
            panic!("expected StreamHandler");
        };
        assert_eq!(sh.num_chunks, 2);
        assert!(sh.full_path.is_empty());

        let buf0 = client
            .fetch_chunk_async(sh.stream_id, 0, 0, i32::MAX, Duration::from_secs(5))
            .await
            .expect("fetch mem chunk 0");
        assert_eq!(buf0.to_bytes().unwrap().as_ref(), b"mem-chunk-0-data");
        let buf1 = client
            .fetch_chunk_async(sh.stream_id, 1, 0, i32::MAX, Duration::from_secs(5))
            .await
            .expect("fetch mem chunk 1");
        assert_eq!(buf1.to_bytes().unwrap().as_ref(), b"mem-chunk-1-data!!");

        wait_for_counter(
            harness.handler.worker_source(),
            WorkerSource::FETCH_MEMORY_CHUNK_SUCCESS_COUNT,
            2,
        )
        .await;

        client.close();
        harness.shutdown().await;
    }

    // -----------------------------------------------------------------------
    // 4. readLocalShuffle Metadata & HDFS/S3/OSS Client-Direct Metadata Streams
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn test_open_stream_read_local_shuffle_and_dfs_metadata_streams() {
        let dir = tempdir().expect("tempdir");
        let local_path = dir.path().join("local-0");
        fs::write(&local_path, b"0123456789").expect("write local file");

        let local_info = Arc::new(DiskFileInfo::with_bytes_flushed(
            UserIdentifier::default(),
            false,
            FileMeta::Reduce(ReduceFileMeta::with_offsets_and_chunk_size(
                vec![0, 5, 10],
                5,
            )),
            local_path.to_string_lossy().into_owned(),
            Some(StorageType::Ssd),
            10,
        ));
        let hdfs_info = Arc::new(DiskFileInfo::with_bytes_flushed(
            UserIdentifier::default(),
            false,
            FileMeta::Reduce(ReduceFileMeta::with_offsets_and_chunk_size(vec![0, 10], 64)),
            "hdfs://namenode:9000/celeborn/app1-0/hdfs-0",
            Some(StorageType::Hdfs),
            10,
        ));
        let s3_info = Arc::new(DiskFileInfo::with_bytes_flushed(
            UserIdentifier::default(),
            false,
            FileMeta::Reduce(ReduceFileMeta::with_offsets_and_chunk_size(vec![0, 10], 64)),
            "s3a://bucket/celeborn/app1-0/s3-0",
            Some(StorageType::S3),
            10,
        ));
        let oss_info = Arc::new(DiskFileInfo::with_bytes_flushed(
            UserIdentifier::default(),
            false,
            FileMeta::Reduce(ReduceFileMeta::with_offsets_and_chunk_size(vec![0, 10], 64)),
            "oss://bucket/celeborn/app1-0/oss-0",
            Some(StorageType::Oss),
            10,
        ));

        let harness = TestServerHarness::start(CelebornConf::new(), Vec::new(), None).await;
        harness
            .store
            .insert("app1-0", "local-0", WriterFileInfo::Disk(local_info));
        harness
            .store
            .insert("app1-0", "hdfs-0", WriterFileInfo::Disk(hdfs_info));
        harness
            .store
            .insert("app1-0", "s3-0", WriterFileInfo::Disk(s3_info));
        harness
            .store
            .insert("app1-0", "oss-0", WriterFileInfo::Disk(oss_info));

        let (client, _factory) = harness.connect_client().await;

        // readLocalShuffle on local disk returns full_path + chunk_offsets + metadata-only stream.
        let open_local = PbOpenStream {
            shuffle_key: "app1-0".to_string(),
            file_name: "local-0".to_string(),
            start_index: 0,
            end_index: i32::MAX,
            initial_credit: 0,
            read_local_shuffle: true,
        };
        let resp = client
            .send_rpc_async(
                TransportMessage::from_proto(ProtoMessageType::OpenStream, &open_local).to_bytes(),
                Duration::from_secs(5),
            )
            .await
            .expect("open readLocalShuffle");
        let ParsedPayload::StreamHandler(sh) = TransportMessage::from_bytes(resp)
            .unwrap()
            .get_parsed_payload()
            .unwrap()
        else {
            panic!("expected StreamHandler");
        };
        assert_eq!(sh.num_chunks, 2);
        assert_eq!(sh.chunk_offsets, vec![0, 5, 10]);
        assert_eq!(sh.full_path, local_path.to_string_lossy());
        assert!(harness
            .handler
            .chunk_stream_manager()
            .get_stream_state(sh.stream_id)
            .expect("stream registered")
            .buffers()
            .is_none());

        // HDFS, S3, OSS with read_local_shuffle = false return num_chunks = 0.
        for file_name in ["hdfs-0", "s3-0", "oss-0"] {
            let open_dfs = PbOpenStream {
                shuffle_key: "app1-0".to_string(),
                file_name: file_name.to_string(),
                start_index: 0,
                end_index: i32::MAX,
                initial_credit: 0,
                read_local_shuffle: false,
            };
            let resp = client
                .send_rpc_async(
                    TransportMessage::from_proto(ProtoMessageType::OpenStream, &open_dfs)
                        .to_bytes(),
                    Duration::from_secs(5),
                )
                .await
                .expect("open dfs stream");
            let ParsedPayload::StreamHandler(dfs_sh) = TransportMessage::from_bytes(resp)
                .unwrap()
                .get_parsed_payload()
                .unwrap()
            else {
                panic!("expected StreamHandler");
            };
            assert_eq!(
                dfs_sh.num_chunks, 0,
                "expected num_chunks=0 for {file_name}"
            );
            assert!(dfs_sh.full_path.is_empty());
        }

        client.close();
        harness.shutdown().await;
    }

    // -----------------------------------------------------------------------
    // 5. Range-Filtered OpenStream Triggering PartitionFilesSorter (Disk & Memory)
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn test_open_stream_range_filter_triggers_sorter_and_subsequent_non_range_uses_sorted() {
        let dir = tempdir().expect("tempdir");
        let origin_path = dir.path().join("0-0-0");

        let mut raw = Vec::new();
        raw.extend_from_slice(&make_reduce_batch(3, 0, 0, b"map3-data"));
        raw.extend_from_slice(&make_reduce_batch(1, 0, 0, b"map1-data"));
        raw.extend_from_slice(&make_reduce_batch(2, 0, 0, b"map2-data"));
        raw.extend_from_slice(&make_reduce_batch(0, 0, 0, b"map0-data"));
        fs::write(&origin_path, &raw).expect("write unsorted reduce file");

        let conf = CelebornConf::new();
        let mem_mgr = MemoryManager::with_options(
            &conf,
            MemoryManagerOptions {
                max_direct_memory: Some(16 * 1024 * 1024),
                ..Default::default()
            },
        )
        .expect("memory manager");
        let sorter = PartitionFilesSorter::new(Arc::clone(&mem_mgr), &conf, None)
            .expect("create PartitionFilesSorter");

        let disk_info = Arc::new(DiskFileInfo::with_bytes_flushed(
            UserIdentifier::default(),
            false,
            FileMeta::Reduce(ReduceFileMeta::with_offsets_and_chunk_size(
                vec![0, raw.len() as i64],
                1024 * 1024,
            )),
            origin_path.to_string_lossy().into_owned(),
            Some(StorageType::Hdd),
            raw.len() as i64,
        ));

        let harness = TestServerHarness::start(conf, Vec::new(), Some(Arc::clone(&sorter))).await;
        harness.store.insert(
            "app-sort-0",
            "0-0-0",
            WriterFileInfo::Disk(Arc::clone(&disk_info)),
        );

        let (client, _factory) = harness.connect_client().await;

        // 1. Open an unsorted non-range stream first (pins origin file).
        let open_unsorted = PbOpenStream {
            shuffle_key: "app-sort-0".to_string(),
            file_name: "0-0-0".to_string(),
            start_index: 0,
            end_index: i32::MAX,
            initial_credit: 0,
            read_local_shuffle: false,
        };
        let resp_unsorted = client
            .send_rpc_async(
                TransportMessage::from_proto(ProtoMessageType::OpenStream, &open_unsorted)
                    .to_bytes(),
                Duration::from_secs(5),
            )
            .await
            .expect("open unsorted stream");
        let ParsedPayload::StreamHandler(sh_unsorted) = TransportMessage::from_bytes(resp_unsorted)
            .unwrap()
            .get_parsed_payload()
            .unwrap()
        else {
            panic!("expected StreamHandler");
        };
        assert_eq!(sh_unsorted.num_chunks, 1);

        // 2. Open a range-filtered stream [1, 3) -> triggers PartitionFilesSorter!
        let open_range = PbOpenStream {
            shuffle_key: "app-sort-0".to_string(),
            file_name: "0-0-0".to_string(),
            start_index: 1,
            end_index: 3,
            initial_credit: 0,
            read_local_shuffle: false,
        };
        let resp_range = client
            .send_rpc_async(
                TransportMessage::from_proto(ProtoMessageType::OpenStream, &open_range).to_bytes(),
                Duration::from_secs(10),
            )
            .await
            .expect("open range stream");
        let ParsedPayload::StreamHandler(sh_range) = TransportMessage::from_bytes(resp_range)
            .unwrap()
            .get_parsed_payload()
            .unwrap()
        else {
            panic!("expected StreamHandler");
        };
        assert_eq!(sh_range.num_chunks, 1);

        let range_buf = client
            .fetch_chunk_async(sh_range.stream_id, 0, 0, i32::MAX, Duration::from_secs(5))
            .await
            .expect("fetch sorted range chunk");
        let range_batches = parse_reduce_batches(&range_buf.to_bytes().unwrap());
        assert_eq!(
            range_batches,
            vec![(1, b"map1-data".to_vec()), (2, b"map2-data".to_vec()),]
        );

        // Origin file must still exist because sh_unsorted has not closed its stream yet.
        assert!(origin_path.exists());

        // 3. Subsequent non-range OpenStream sees sorted == true and returns all 4 maps sorted.
        let resp_all_sorted = client
            .send_rpc_async(
                TransportMessage::from_proto(ProtoMessageType::OpenStream, &open_unsorted)
                    .to_bytes(),
                Duration::from_secs(5),
            )
            .await
            .expect("open non-range after sort");
        let ParsedPayload::StreamHandler(sh_all_sorted) =
            TransportMessage::from_bytes(resp_all_sorted)
                .unwrap()
                .get_parsed_payload()
                .unwrap()
        else {
            panic!("expected StreamHandler");
        };
        let all_buf = client
            .fetch_chunk_async(
                sh_all_sorted.stream_id,
                0,
                0,
                i32::MAX,
                Duration::from_secs(5),
            )
            .await
            .expect("fetch all sorted chunks");
        let all_batches = parse_reduce_batches(&all_buf.to_bytes().unwrap());
        assert_eq!(
            all_batches,
            vec![
                (0, b"map0-data".to_vec()),
                (1, b"map1-data".to_vec()),
                (2, b"map2-data".to_vec()),
                (3, b"map3-data".to_vec()),
            ]
        );

        // 4. Range read with readLocalShuffle = true returns the `.sorted` path + chunk offsets.
        let open_range_local = PbOpenStream {
            shuffle_key: "app-sort-0".to_string(),
            file_name: "0-0-0".to_string(),
            start_index: 2,
            end_index: 4,
            initial_credit: 0,
            read_local_shuffle: true,
        };
        let resp_local = client
            .send_rpc_async(
                TransportMessage::from_proto(ProtoMessageType::OpenStream, &open_range_local)
                    .to_bytes(),
                Duration::from_secs(5),
            )
            .await
            .expect("open sorted readLocalShuffle");
        let ParsedPayload::StreamHandler(sh_local) = TransportMessage::from_bytes(resp_local)
            .unwrap()
            .get_parsed_payload()
            .unwrap()
        else {
            panic!("expected StreamHandler");
        };
        assert!(sh_local.full_path.ends_with(".sorted"));
        assert_eq!(sh_local.chunk_offsets.len(), 2);

        // Close initial unsorted stream and verify stream pin is released.
        let end_msg = PbBufferStreamEnd {
            stream_type: StreamType::ChunkStream as i32,
            stream_id: sh_unsorted.stream_id,
        };
        client
            .send_rpc_no_reply(
                TransportMessage::from_proto(ProtoMessageType::BufferStreamEnd, &end_msg)
                    .to_bytes(),
            )
            .expect("send BufferStreamEnd");
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if disk_info.is_streams_empty().unwrap_or(false) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("unsorted stream pin released");

        client.close();
        sorter.close(crate::proto::domain::CelebornExitKind::WorkerGracefulShutdown);
        harness.shutdown().await;
        mem_mgr.close();
    }

    #[tokio::test]
    async fn test_open_stream_memory_partition_range_filter_sorts_in_memory() {
        let mut raw = Vec::new();
        raw.extend_from_slice(&make_reduce_batch(2, 0, 0, b"m2"));
        raw.extend_from_slice(&make_reduce_batch(0, 0, 0, b"m0"));
        raw.extend_from_slice(&make_reduce_batch(1, 0, 0, b"m1"));

        let mut comp = CompositeBuffer::new();
        comp.push(Bytes::from(raw.clone()));
        let mem_info = Arc::new(MemoryFileInfo::with_buffer(
            UserIdentifier::default(),
            false,
            FileMeta::Reduce(ReduceFileMeta::with_offsets_and_chunk_size(
                vec![0, raw.len() as i64],
                1024 * 1024,
            )),
            comp,
        ));

        let conf = CelebornConf::new();
        let mem_mgr = MemoryManager::with_options(
            &conf,
            MemoryManagerOptions {
                max_direct_memory: Some(16 * 1024 * 1024),
                ..Default::default()
            },
        )
        .expect("memory manager");
        let sorter = PartitionFilesSorter::new(Arc::clone(&mem_mgr), &conf, None).expect("sorter");

        let harness = TestServerHarness::start(conf, Vec::new(), Some(Arc::clone(&sorter))).await;
        harness
            .store
            .insert("app-memsort-0", "0-0-0", WriterFileInfo::Memory(mem_info));

        let (client, _factory) = harness.connect_client().await;
        let open_req = PbOpenStream {
            shuffle_key: "app-memsort-0".to_string(),
            file_name: "0-0-0".to_string(),
            start_index: 1,
            end_index: 3,
            initial_credit: 0,
            read_local_shuffle: false,
        };
        let resp = client
            .send_rpc_async(
                TransportMessage::from_proto(ProtoMessageType::OpenStream, &open_req).to_bytes(),
                Duration::from_secs(5),
            )
            .await
            .expect("open memory range stream");
        let ParsedPayload::StreamHandler(sh) = TransportMessage::from_bytes(resp)
            .unwrap()
            .get_parsed_payload()
            .unwrap()
        else {
            panic!("expected StreamHandler");
        };
        assert_eq!(sh.num_chunks, 1);

        let buf = client
            .fetch_chunk_async(sh.stream_id, 0, 0, i32::MAX, Duration::from_secs(5))
            .await
            .expect("fetch memory sorted chunk");
        assert_eq!(
            parse_reduce_batches(&buf.to_bytes().unwrap()),
            vec![(1, b"m1".to_vec()), (2, b"m2".to_vec())]
        );

        client.close();
        sorter.close(crate::proto::domain::CelebornExitKind::WorkerGracefulShutdown);
        harness.shutdown().await;
        mem_mgr.close();
    }

    // -----------------------------------------------------------------------
    // 6. BatchOpenStream (PbOpenStreamList / PbOpenStreamListResponse)
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn test_batch_open_stream_mixed_success_and_failure() {
        let dir = tempdir().expect("tempdir");
        let path_a = dir.path().join("a");
        let path_b = dir.path().join("b");
        fs::write(&path_a, b"aaaa").expect("write a");
        fs::write(&path_b, b"bbbbbb").expect("write b");

        let info_a = Arc::new(DiskFileInfo::with_bytes_flushed(
            UserIdentifier::default(),
            false,
            FileMeta::Reduce(ReduceFileMeta::with_offsets_and_chunk_size(vec![0, 4], 64)),
            path_a.to_string_lossy().into_owned(),
            Some(StorageType::Hdd),
            4,
        ));
        let info_b = Arc::new(DiskFileInfo::with_bytes_flushed(
            UserIdentifier::default(),
            false,
            FileMeta::Reduce(ReduceFileMeta::with_offsets_and_chunk_size(
                vec![0, 3, 6],
                3,
            )),
            path_b.to_string_lossy().into_owned(),
            Some(StorageType::Hdd),
            6,
        ));

        let harness = TestServerHarness::start(CelebornConf::new(), Vec::new(), None).await;
        harness
            .store
            .insert("app-batch-0", "a", WriterFileInfo::Disk(info_a));
        harness
            .store
            .insert("app-batch-0", "b", WriterFileInfo::Disk(info_b));

        let (client, _factory) = harness.connect_client().await;
        let batch_req = PbOpenStreamList {
            shuffle_key: "app-batch-0".to_string(),
            file_name: vec!["a".to_string(), "b".to_string(), "missing".to_string()],
            start_index: vec![0, 0, 0],
            end_index: vec![i32::MAX, i32::MAX, i32::MAX],
            initial_credit: vec![],
            read_local_shuffle: vec![false, true, false],
        };
        let resp = client
            .send_rpc_async(
                TransportMessage::from_proto(ProtoMessageType::BatchOpenStream, &batch_req)
                    .to_bytes(),
                Duration::from_secs(5),
            )
            .await
            .expect("BatchOpenStream response");
        let ParsedPayload::BatchOpenStreamResponse(list_resp) = TransportMessage::from_bytes(resp)
            .unwrap()
            .get_parsed_payload()
            .unwrap()
        else {
            panic!("expected PbOpenStreamListResponse");
        };
        assert_eq!(list_resp.stream_handler_opt.len(), 3);

        let opt0 = &list_resp.stream_handler_opt[0];
        assert_eq!(opt0.status, StatusCode::Success as i32);
        let sh0 = opt0.stream_handler.as_ref().expect("sh0");
        assert_eq!(sh0.num_chunks, 1);
        assert!(sh0.full_path.is_empty());

        let opt1 = &list_resp.stream_handler_opt[1];
        assert_eq!(opt1.status, StatusCode::Success as i32);
        let sh1 = opt1.stream_handler.as_ref().expect("sh1");
        assert_eq!(sh1.num_chunks, 2);
        assert_eq!(sh1.chunk_offsets, vec![0, 3, 6]);
        assert_eq!(sh1.full_path, path_b.to_string_lossy());

        let opt2 = &list_resp.stream_handler_opt[2];
        assert_eq!(opt2.status, StatusCode::OpenStreamFailed as i32);
        assert!(opt2.stream_handler.is_none());
        assert!(opt2.error_msg.contains("Could not find file missing"));

        assert_eq!(
            harness
                .handler
                .worker_source()
                .get_counter_count(WorkerSource::OPEN_STREAM_SUCCESS_COUNT),
            2
        );
        assert_eq!(
            harness
                .handler
                .worker_source()
                .get_counter_count(WorkerSource::OPEN_STREAM_FAIL_COUNT),
            1
        );

        // Fetch chunk from sh0 to confirm registration worked.
        let buf = client
            .fetch_chunk_async(sh0.stream_id, 0, 0, i32::MAX, Duration::from_secs(5))
            .await
            .expect("fetch chunk from batch stream");
        assert_eq!(buf.to_bytes().unwrap().as_ref(), b"aaaa");

        // Mismatched lengths must return RpcFailure without panicking.
        let bad_batch = PbOpenStreamList {
            shuffle_key: "app-batch-0".to_string(),
            file_name: vec!["a".to_string(), "b".to_string()],
            start_index: vec![0],
            end_index: vec![i32::MAX, i32::MAX],
            initial_credit: vec![],
            read_local_shuffle: vec![],
        };
        let err = client
            .send_rpc_async(
                TransportMessage::from_proto(ProtoMessageType::BatchOpenStream, &bad_batch)
                    .to_bytes(),
                Duration::from_secs(5),
            )
            .await
            .expect_err("mismatched BatchOpenStream must fail");
        assert!(err.to_string().contains("mismatch"));

        client.close();
        harness.shutdown().await;
    }

    // -----------------------------------------------------------------------
    // 7. Legacy OpenStream & OpenStreamWithCredit (Reduce & Map)
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn test_legacy_open_stream_and_open_stream_with_credit() {
        let dir = tempdir().expect("tempdir");
        let reduce_path = dir.path().join("r-0");
        fs::write(&reduce_path, b"legacy-reduce-bytes").expect("write reduce file");
        let reduce_info = Arc::new(DiskFileInfo::with_bytes_flushed(
            UserIdentifier::default(),
            false,
            FileMeta::Reduce(ReduceFileMeta::with_offsets_and_chunk_size(
                vec![0, 19],
                1024,
            )),
            reduce_path.to_string_lossy().into_owned(),
            Some(StorageType::Hdd),
            19,
        ));
        let map_info = write_map_partition_files(dir.path(), "m-0", 2, 1, false);

        let harness = TestServerHarness::start(CelebornConf::new(), Vec::new(), None).await;
        harness
            .store
            .insert("app-leg-0", "r-0", WriterFileInfo::Disk(reduce_info));
        harness
            .store
            .insert("app-leg-0", "m-0", WriterFileInfo::Disk(map_info));

        let (client, collector) = harness.connect_bidirectional_client().await;

        // Legacy OpenStream for reduce file -> returns legacy StreamHandle frame payload.
        let leg_open = Message::Request(RequestMessage::OpenStream(OpenStream::new(
            "app-leg-0",
            "r-0",
            0,
            i32::MAX,
        )))
        .to_byte_buffer();
        let resp = client
            .send_rpc_async(leg_open, Duration::from_secs(5))
            .await
            .expect("legacy OpenStream response");
        let decoded = Message::decode_from_byte_buffer(resp).expect("decode legacy StreamHandle");
        let Message::Request(RequestMessage::StreamHandle(sh)) = decoded else {
            panic!("expected legacy StreamHandle, got {decoded:?}");
        };
        assert_eq!(sh.num_chunks, 1);

        let buf = client
            .fetch_chunk_async(sh.stream_id, 0, 0, i32::MAX, Duration::from_secs(5))
            .await
            .expect("fetch chunk on legacy stream");
        assert_eq!(buf.to_bytes().unwrap().as_ref(), b"legacy-reduce-bytes");

        // Legacy OpenStreamWithCredit for map partition -> returns StreamHandle(id, 0),
        // then streams ReadData after legacy ReadAddCredit, and ends via legacy BufferStreamEnd.
        let leg_map_open = Message::Request(RequestMessage::OpenStreamWithCredit(
            OpenStreamWithCredit::new("app-leg-0", "m-0", 0, 1, 0),
        ))
        .to_byte_buffer();
        let map_resp = client
            .send_rpc_async(leg_map_open, Duration::from_secs(5))
            .await
            .expect("legacy OpenStreamWithCredit response");
        let Message::Request(RequestMessage::StreamHandle(map_sh)) =
            Message::decode_from_byte_buffer(map_resp).expect("decode map StreamHandle")
        else {
            panic!("expected StreamHandle");
        };
        assert_eq!(map_sh.num_chunks, 0);

        // Send legacy ReadAddCredit (request_id == -1, no RpcResponse expected).
        client
            .send_message(Message::Request(RequestMessage::ReadAddCredit(
                ReadAddCredit::new(map_sh.stream_id, 4),
            )))
            .expect("send legacy ReadAddCredit");

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let count = collector
                    .snapshot()
                    .iter()
                    .filter(|m| matches!(m, RequestMessage::ReadData(_)))
                    .count();
                if count >= 2 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("received ReadData frames on legacy credit stream");

        // Send legacy BufferStreamEnd -> schedules credit stream recycle.
        client
            .send_message(Message::Request(RequestMessage::BufferStreamEnd(
                BufferStreamEnd::new(map_sh.stream_id),
            )))
            .expect("send legacy BufferStreamEnd");

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if harness
                    .handler
                    .credit_stream_manager()
                    .get_stream_state(map_sh.stream_id)
                    .is_none()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("credit stream recycled after legacy BufferStreamEnd");

        client.close();
        harness.shutdown().await;
    }

    // -----------------------------------------------------------------------
    // 8. Map Partition Credit Stream (PbOpenStream + PbReadAddCredit + PbBufferStreamEnd)
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn test_map_partition_credit_stream_pb_protocol() {
        let dir = tempdir().expect("tempdir");
        let map_info = write_map_partition_files(dir.path(), "map-pb-0", 2, 2, false);

        let harness = TestServerHarness::start(CelebornConf::new(), Vec::new(), None).await;
        harness
            .store
            .insert("app-map-0", "map-pb-0", WriterFileInfo::Disk(map_info));

        let (client, collector) = harness.connect_bidirectional_client().await;

        let open_req = PbOpenStream {
            shuffle_key: "app-map-0".to_string(),
            file_name: "map-pb-0".to_string(),
            start_index: 0,
            end_index: 1,
            initial_credit: 0,
            read_local_shuffle: false,
        };
        let resp = client
            .send_rpc_async(
                TransportMessage::from_proto(ProtoMessageType::OpenStream, &open_req).to_bytes(),
                Duration::from_secs(5),
            )
            .await
            .expect("PbOpenStream map response");
        let ParsedPayload::StreamHandler(sh) = TransportMessage::from_bytes(resp)
            .unwrap()
            .get_parsed_payload()
            .unwrap()
        else {
            panic!("expected StreamHandler");
        };
        assert_eq!(sh.num_chunks, 0);

        // Wait for BacklogAnnouncement with initial_credit == 0 (no ReadData yet).
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if collector
                    .snapshot()
                    .iter()
                    .any(|m| matches!(m, RequestMessage::BacklogAnnouncement(_)))
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("received BacklogAnnouncement");
        assert!(
            !collector
                .snapshot()
                .iter()
                .any(|m| matches!(m, RequestMessage::ReadData(_))),
            "no ReadData should be sent while credit == 0"
        );

        // Grant credits via PbReadAddCredit (expects empty RpcResponse).
        let credit_req = PbReadAddCredit {
            stream_id: sh.stream_id,
            credit: 4,
        };
        let credit_resp = client
            .send_rpc_async(
                TransportMessage::from_proto(ProtoMessageType::ReadAddCredit, &credit_req)
                    .to_bytes(),
                Duration::from_secs(5),
            )
            .await
            .expect("PbReadAddCredit ack");
        assert!(credit_resp.is_empty());

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let count = collector
                    .snapshot()
                    .iter()
                    .filter(|m| matches!(m, RequestMessage::ReadData(_)))
                    .count();
                if count >= 4 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("received all 4 ReadData buffers");

        // End stream via PbBufferStreamEnd(CreditStream).
        let end_req = PbBufferStreamEnd {
            stream_type: StreamType::CreditStream as i32,
            stream_id: sh.stream_id,
        };
        client
            .send_rpc_no_reply(
                TransportMessage::from_proto(ProtoMessageType::BufferStreamEnd, &end_req)
                    .to_bytes(),
            )
            .expect("send PbBufferStreamEnd");

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if harness
                    .handler
                    .credit_stream_manager()
                    .get_stream_state(sh.stream_id)
                    .is_none()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("credit stream cleaned up");

        client.close();
        harness.shutdown().await;
    }

    // -----------------------------------------------------------------------
    // 9. Segment-Granular Map Partition (PbNotifyRequiredSegment -> SubPartitionReadData)
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn test_segment_map_partition_notify_required_segment() {
        let dir = tempdir().expect("tempdir");
        let seg_info = write_map_partition_files(dir.path(), "seg-0", 2, 2, true);

        let harness = TestServerHarness::start(CelebornConf::new(), Vec::new(), None).await;
        harness
            .store
            .insert("app-seg-0", "seg-0", WriterFileInfo::Disk(seg_info));

        let (client, collector) = harness.connect_bidirectional_client().await;

        let open_req = PbOpenStream {
            shuffle_key: "app-seg-0".to_string(),
            file_name: "seg-0".to_string(),
            start_index: 0,
            end_index: 1,
            initial_credit: 4,
            read_local_shuffle: false,
        };
        let resp = client
            .send_rpc_async(
                TransportMessage::from_proto(ProtoMessageType::OpenStream, &open_req).to_bytes(),
                Duration::from_secs(5),
            )
            .await
            .expect("open segment stream");
        let ParsedPayload::StreamHandler(sh) = TransportMessage::from_bytes(resp)
            .unwrap()
            .get_parsed_payload()
            .unwrap()
        else {
            panic!("expected StreamHandler");
        };

        // Wait for BacklogAnnouncement first; segment gating must hold back SubPartitionReadData.
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if collector
                    .snapshot()
                    .iter()
                    .any(|m| matches!(m, RequestMessage::BacklogAnnouncement(_)))
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("received BacklogAnnouncement for segment stream");

        // Notify required segment 0 for both subpartitions 0 and 1 (each expects empty RpcResponse).
        for sub_id in [0, 1] {
            let notify = PbNotifyRequiredSegment {
                stream_id: sh.stream_id,
                required_segment_id: 0,
                sub_partition_id: sub_id,
            };
            let ack = client
                .send_rpc_async(
                    TransportMessage::from_proto(ProtoMessageType::NotifyRequiredSegment, &notify)
                        .to_bytes(),
                    Duration::from_secs(5),
                )
                .await
                .expect("NotifyRequiredSegment ack");
            assert!(ack.is_empty());
        }

        // Receive SubPartitionReadData frames for subpartition 0.
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let has_sub0 = collector.snapshot().iter().any(|m| {
                    matches!(m, RequestMessage::SubPartitionReadData(rd) if rd.sub_partition_id() == 0)
                });
                if has_sub0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("received SubPartitionReadData for subpartition 0");

        client.close();
        harness.shutdown().await;
    }

    // -----------------------------------------------------------------------
    // 10. ReadReducerPartitionEnd
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn test_read_reducer_partition_end_default_and_custom_handler() {
        let harness = TestServerHarness::start(CelebornConf::new(), Vec::new(), None).await;
        let (client, _factory) = harness.connect_client().await;

        let req = PbReadReducerPartitionEnd {
            shuffle_id: 7,
            partition_id: 3,
            start_max_index: 0,
            end_map_index: 10,
            crc32: 0x1234_5678,
            bytes_written: 4096,
        };
        let resp = client
            .send_rpc_async(
                TransportMessage::from_proto(ProtoMessageType::ReadReducerPartitionEnd, &req)
                    .to_bytes(),
                Duration::from_secs(5),
            )
            .await
            .expect("ReadReducerPartitionEnd default response");
        let tm = TransportMessage::from_bytes(resp).expect("decode response");
        assert_eq!(
            tm.message_type(),
            Some(ProtoMessageType::ReadReducerPartitionEndResponse)
        );
        let pb_resp: PbReadReducerPartitionEndResponse = tm.parse_payload().expect("parse resp");
        assert_eq!(pb_resp.status, StatusCode::Success as i32);

        // Install a custom handler that validates checksum and counts invocations.
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_clone = Arc::clone(&calls);
        harness
            .handler
            .set_read_reducer_partition_end_handler(Arc::new(move |_client, r| {
                calls_clone.fetch_add(1, Ordering::AcqRel);
                if r.crc32 == 0 {
                    PbReadReducerPartitionEndResponse {
                        status: StatusCode::ReadReducerPartitionEndFailed as i32,
                        error_msg: "crc32 mismatch".to_string(),
                    }
                } else {
                    PbReadReducerPartitionEndResponse {
                        status: StatusCode::Success as i32,
                        error_msg: String::new(),
                    }
                }
            }));

        let bad_req = PbReadReducerPartitionEnd { crc32: 0, ..req };
        let resp2 = client
            .send_rpc_async(
                TransportMessage::from_proto(ProtoMessageType::ReadReducerPartitionEnd, &bad_req)
                    .to_bytes(),
                Duration::from_secs(5),
            )
            .await
            .expect("ReadReducerPartitionEnd custom response");
        let pb_resp2: PbReadReducerPartitionEndResponse = TransportMessage::from_bytes(resp2)
            .unwrap()
            .parse_payload()
            .unwrap();
        assert_eq!(
            pb_resp2.status,
            StatusCode::ReadReducerPartitionEndFailed as i32
        );
        assert_eq!(pb_resp2.error_msg, "crc32 mismatch");
        assert_eq!(calls.load(Ordering::Acquire), 1);

        // Malformed protobuf payload returns ReadReducerPartitionEndFailed without panicking.
        let malformed = TransportMessage::new(
            ProtoMessageType::ReadReducerPartitionEnd,
            Bytes::from_static(&[0xff, 0xff, 0xff]),
        )
        .to_bytes();
        let resp3 = client
            .send_rpc_async(malformed, Duration::from_secs(5))
            .await
            .expect("malformed ReadReducerPartitionEnd response");
        let pb_resp3: PbReadReducerPartitionEndResponse = TransportMessage::from_bytes(resp3)
            .unwrap()
            .parse_payload()
            .unwrap();
        assert_eq!(
            pb_resp3.status,
            StatusCode::ReadReducerPartitionEndFailed as i32
        );

        client.close();
        harness.shutdown().await;
    }

    // -----------------------------------------------------------------------
    // 11. maxChunksBeingTransferred Backpressure & Error Handling
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn test_max_chunks_being_transferred_backpressure_and_chunk_errors() {
        let dir = tempdir().expect("tempdir");
        let path = dir.path().join("bp-0");
        fs::write(&path, b"backpressure-data").expect("write file");
        let info = Arc::new(DiskFileInfo::with_bytes_flushed(
            UserIdentifier::default(),
            false,
            FileMeta::Reduce(ReduceFileMeta::with_offsets_and_chunk_size(
                vec![0, 17],
                1024,
            )),
            path.to_string_lossy().into_owned(),
            Some(StorageType::Hdd),
            17,
        ));

        let conf = CelebornConf::new();
        conf.set(entries::MAX_CHUNKS_BEING_TRANSFERRED.key(), "1")
            .expect("set maxChunksBeingTransferred");
        let harness = TestServerHarness::start(conf, Vec::new(), None).await;
        harness
            .store
            .insert("app-bp-0", "bp-0", WriterFileInfo::Disk(info));

        let (client, _factory) = harness.connect_client().await;
        let open_req = PbOpenStream {
            shuffle_key: "app-bp-0".to_string(),
            file_name: "bp-0".to_string(),
            start_index: 0,
            end_index: i32::MAX,
            initial_credit: 0,
            read_local_shuffle: false,
        };
        let resp = client
            .send_rpc_async(
                TransportMessage::from_proto(ProtoMessageType::OpenStream, &open_req).to_bytes(),
                Duration::from_secs(5),
            )
            .await
            .expect("open bp stream");
        let ParsedPayload::StreamHandler(sh) = TransportMessage::from_bytes(resp)
            .unwrap()
            .get_parsed_payload()
            .unwrap()
        else {
            panic!("expected StreamHandler");
        };

        // Simulate 2 chunks already in flight (> threshold 1) -> must reject with Worker is too busy.
        harness
            .handler
            .chunk_stream_manager()
            .chunk_being_sent(sh.stream_id);
        harness
            .handler
            .chunk_stream_manager()
            .chunk_being_sent(sh.stream_id);
        let err = client
            .fetch_chunk_async(sh.stream_id, 0, 0, i32::MAX, Duration::from_secs(5))
            .await
            .expect_err("overloaded worker must reject ChunkFetchRequest");
        assert!(
            err.to_string().contains("Worker is too busy"),
            "unexpected error: {err}"
        );
        assert!(
            err.to_string()
                .contains(entries::MAX_CHUNKS_BEING_TRANSFERRED.key()),
            "error should cite config key: {err}"
        );

        // Release in-flight count -> fetch now succeeds.
        harness
            .handler
            .chunk_stream_manager()
            .chunk_sent(sh.stream_id);
        harness
            .handler
            .chunk_stream_manager()
            .chunk_sent(sh.stream_id);
        let buf = client
            .fetch_chunk_async(sh.stream_id, 0, 0, i32::MAX, Duration::from_secs(5))
            .await
            .expect("fetch after backpressure clears");
        assert_eq!(buf.to_bytes().unwrap().as_ref(), b"backpressure-data");

        // Unregistered stream -> ChunkFetchFailure without panicking.
        let err_unreg = client
            .fetch_chunk_async(999_999, 0, 0, i32::MAX, Duration::from_secs(5))
            .await
            .expect_err("unregistered stream must fail");
        assert!(err_unreg.to_string().contains("is not registered"));

        // Out-of-bounds chunk index -> ChunkFetchFailure without panicking.
        let err_oob = client
            .fetch_chunk_async(sh.stream_id, 5, 0, i32::MAX, Duration::from_secs(5))
            .await
            .expect_err("oob chunk must fail");
        assert!(err_oob.to_string().contains("beyond end"));

        wait_for_counter(
            harness.handler.worker_source(),
            WorkerSource::FETCH_LOCAL_CHUNK_FAIL_COUNT,
            3,
        )
        .await;
        wait_for_counter(
            harness.handler.worker_source(),
            WorkerSource::FETCH_LOCAL_CHUNK_SUCCESS_COUNT,
            1,
        )
        .await;

        client.close();
        harness.shutdown().await;
    }

    // -----------------------------------------------------------------------
    // 12. SASL DIGEST-MD5 Cross-App Isolation
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn test_sasl_digest_md5_cross_app_isolation() {
        let dir = tempdir().expect("tempdir");
        let path1 = dir.path().join("app1-file");
        let path2 = dir.path().join("app2-file");
        fs::write(&path1, b"app1-secret-payload").expect("write app1 file");
        fs::write(&path2, b"app2-secret-payload").expect("write app2 file");

        let info1 = Arc::new(DiskFileInfo::with_bytes_flushed(
            UserIdentifier::default(),
            false,
            FileMeta::Reduce(ReduceFileMeta::with_offsets_and_chunk_size(
                vec![0, 19],
                1024,
            )),
            path1.to_string_lossy().into_owned(),
            Some(StorageType::Hdd),
            19,
        ));
        let info2 = Arc::new(DiskFileInfo::with_bytes_flushed(
            UserIdentifier::default(),
            false,
            FileMeta::Reduce(ReduceFileMeta::with_offsets_and_chunk_size(
                vec![0, 19],
                1024,
            )),
            path2.to_string_lossy().into_owned(),
            Some(StorageType::Hdd),
            19,
        ));

        let registry = Arc::new(SecretRegistryImpl::new());
        registry
            .register("app1", "secret-for-app1")
            .expect("register app1");
        registry
            .register("app2", "secret-for-app2")
            .expect("register app2");

        let conf = CelebornConf::new();
        let server_tconf = TransportConf::new(transport_module::FETCH_MODULE, conf.clone());
        let sasl_server_bootstrap: Arc<dyn TransportServerBootstrap> =
            Arc::new(SaslServerBootstrap::new(server_tconf.clone(), registry));

        let harness =
            TestServerHarness::start(conf.clone(), vec![sasl_server_bootstrap], None).await;
        harness
            .store
            .insert("app1-0", "p0", WriterFileInfo::Disk(info1));
        harness
            .store
            .insert("app2-0", "p0", WriterFileInfo::Disk(info2));

        // Client 1 authenticated as app1
        let (client1, _factory1) = harness
            .connect_client_with_bootstraps(vec![Arc::new(SaslClientBootstrap::new(
                server_tconf.clone(),
                "app1",
                SaslCredentials::new("app1", "secret-for-app1"),
            ))])
            .await
            .expect("client1 SASL auth");

        // Client 2 authenticated as app2
        let (client2, _factory2) = harness
            .connect_client_with_bootstraps(vec![Arc::new(SaslClientBootstrap::new(
                server_tconf,
                "app2",
                SaslCredentials::new("app2", "secret-for-app2"),
            ))])
            .await
            .expect("client2 SASL auth");

        // Client 1 opens app1-0 -> allowed!
        let open_app1 = PbOpenStream {
            shuffle_key: "app1-0".to_string(),
            file_name: "p0".to_string(),
            start_index: 0,
            end_index: i32::MAX,
            initial_credit: 0,
            read_local_shuffle: false,
        };
        let resp1 = client1
            .send_rpc_async(
                TransportMessage::from_proto(ProtoMessageType::OpenStream, &open_app1).to_bytes(),
                Duration::from_secs(5),
            )
            .await
            .expect("app1 can open app1-0");
        let ParsedPayload::StreamHandler(sh1) = TransportMessage::from_bytes(resp1)
            .unwrap()
            .get_parsed_payload()
            .unwrap()
        else {
            panic!("expected StreamHandler");
        };

        // Client 1 tries to open app2-0 -> rejected!
        let open_app2 = PbOpenStream {
            shuffle_key: "app2-0".to_string(),
            ..open_app1.clone()
        };
        assert!(
            client1
                .send_rpc_async(
                    TransportMessage::from_proto(ProtoMessageType::OpenStream, &open_app2)
                        .to_bytes(),
                    Duration::from_secs(5),
                )
                .await
                .is_err(),
            "app1 must not open app2-0"
        );

        // Client 2 tries BatchOpenStream for app1-0 -> rejected!
        let batch_app1 = PbOpenStreamList {
            shuffle_key: "app1-0".to_string(),
            file_name: vec!["p0".to_string()],
            start_index: vec![0],
            end_index: vec![i32::MAX],
            initial_credit: vec![],
            read_local_shuffle: vec![false],
        };
        assert!(
            client2
                .send_rpc_async(
                    TransportMessage::from_proto(ProtoMessageType::BatchOpenStream, &batch_app1)
                        .to_bytes(),
                    Duration::from_secs(5),
                )
                .await
                .is_err(),
            "app2 must not BatchOpenStream app1-0"
        );

        // Client 2 tries to fetch chunk from Client 1's stream ID -> rejected!
        assert!(
            client2
                .fetch_chunk_async(sh1.stream_id, 0, 0, i32::MAX, Duration::from_secs(5))
                .await
                .is_err(),
            "app2 must not fetch from app1's chunk stream"
        );

        // Client 2 tries to close Client 1's chunk stream -> rejected; stream stays active!
        let end_app1 = PbBufferStreamEnd {
            stream_type: StreamType::ChunkStream as i32,
            stream_id: sh1.stream_id,
        };
        let _ = client2
            .send_rpc_async(
                TransportMessage::from_proto(ProtoMessageType::BufferStreamEnd, &end_app1)
                    .to_bytes(),
                Duration::from_secs(5),
            )
            .await;
        assert!(
            harness
                .handler
                .chunk_stream_manager()
                .get_stream_state(sh1.stream_id)
                .is_some(),
            "app2 must not close app1's stream"
        );

        // Client 1 can still fetch its own chunk cleanly!
        let buf = client1
            .fetch_chunk_async(sh1.stream_id, 0, 0, i32::MAX, Duration::from_secs(5))
            .await
            .expect("app1 fetches own chunk");
        assert_eq!(buf.to_bytes().unwrap().as_ref(), b"app1-secret-payload");

        client1.close();
        client2.close();
        harness.shutdown().await;
    }

    // -----------------------------------------------------------------------
    // 13. Missing File -> PartitionUnRetryAbleException + Expired Shuffle Cleanup & Disconnect
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn test_missing_file_unretryable_and_expired_shuffle_cleanup() {
        let dir = tempdir().expect("tempdir");
        let map0 = write_map_partition_files(dir.path(), "m0", 1, 1, false);
        let map1 = write_map_partition_files(dir.path(), "m1", 1, 1, false);

        let harness = TestServerHarness::start(CelebornConf::new(), Vec::new(), None).await;
        harness
            .store
            .insert("app-exp-0", "m0", WriterFileInfo::Disk(map0));
        harness
            .store
            .insert("app-exp-1", "m1", WriterFileInfo::Disk(map1));

        let (client, _collector) = harness.connect_bidirectional_client().await;

        // Open missing file -> PartitionUnRetryAbleException wire string + OPEN_STREAM_FAIL_COUNT.
        let open_missing = PbOpenStream {
            shuffle_key: "app-exp-0".to_string(),
            file_name: "does-not-exist".to_string(),
            start_index: 0,
            end_index: i32::MAX,
            initial_credit: 0,
            read_local_shuffle: false,
        };
        let err = client
            .send_rpc_async(
                TransportMessage::from_proto(ProtoMessageType::OpenStream, &open_missing)
                    .to_bytes(),
                Duration::from_secs(5),
            )
            .await
            .expect_err("missing file must fail");
        assert!(
            err.to_string().contains("PartitionUnRetryAbleException"),
            "expected PartitionUnRetryAbleException prefix, got: {err}"
        );
        assert_eq!(
            harness
                .handler
                .worker_source()
                .get_counter_count(WorkerSource::OPEN_STREAM_FAIL_COUNT),
            1
        );

        // Register chunk streams + credit streams across app-exp-0 and app-exp-1.
        let c0 = harness
            .handler
            .chunk_stream_manager()
            .register_stream_metadata(100, "app-exp-0", "c0");
        let c1 = harness
            .handler
            .chunk_stream_manager()
            .register_stream_metadata(101, "app-exp-1", "c1");

        let open_m0 = PbOpenStream {
            shuffle_key: "app-exp-0".to_string(),
            file_name: "m0".to_string(),
            start_index: 0,
            end_index: 0,
            initial_credit: 0,
            read_local_shuffle: false,
        };
        let open_m1 = PbOpenStream {
            shuffle_key: "app-exp-1".to_string(),
            file_name: "m1".to_string(),
            start_index: 0,
            end_index: 0,
            initial_credit: 0,
            read_local_shuffle: false,
        };
        let ParsedPayload::StreamHandler(sh_m0) = TransportMessage::from_bytes(
            client
                .send_rpc_async(
                    TransportMessage::from_proto(ProtoMessageType::OpenStream, &open_m0).to_bytes(),
                    Duration::from_secs(5),
                )
                .await
                .unwrap(),
        )
        .unwrap()
        .get_parsed_payload()
        .unwrap() else {
            panic!("expected StreamHandler");
        };
        let ParsedPayload::StreamHandler(sh_m1) = TransportMessage::from_bytes(
            client
                .send_rpc_async(
                    TransportMessage::from_proto(ProtoMessageType::OpenStream, &open_m1).to_bytes(),
                    Duration::from_secs(5),
                )
                .await
                .unwrap(),
        )
        .unwrap()
        .get_parsed_payload()
        .unwrap() else {
            panic!("expected StreamHandler");
        };

        // Clean up app-exp-0 only.
        let mut expired = HashSet::new();
        expired.insert("app-exp-0".to_string());
        harness.handler.cleanup_expired_shuffle_key(&expired);

        assert!(harness
            .handler
            .chunk_stream_manager()
            .get_stream_state(c0)
            .is_none());
        assert!(harness
            .handler
            .chunk_stream_manager()
            .get_stream_state(c1)
            .is_some());
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if harness
                    .handler
                    .credit_stream_manager()
                    .get_stream_state(sh_m0.stream_id)
                    .is_none()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("expired credit stream should be cleaned up");
        assert!(harness
            .handler
            .credit_stream_manager()
            .get_stream_state(sh_m1.stream_id)
            .is_some());

        // Closing client triggers channel_inactive -> recycles remaining credit stream on channel.
        client.close();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if harness
                    .handler
                    .credit_stream_manager()
                    .get_stream_state(sh_m1.stream_id)
                    .is_none()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("channel_inactive recycled remaining credit stream");

        harness.shutdown().await;
    }

    // -----------------------------------------------------------------------
    // 14. Synchronous Unit Test (Outside Tokio Runtime) & Malformed Input Resilience
    // -----------------------------------------------------------------------

    #[test]
    fn test_synchronous_unknown_request_and_malformed_rpc_do_not_panic() {
        let conf = CelebornConf::new();
        let tconf = TransportConf::new(transport_module::FETCH_MODULE, conf.clone());
        let ws = Arc::new(WorkerSource::new(&conf));
        let mm = MemoryManager::with_options(
            &conf,
            MemoryManagerOptions {
                max_direct_memory: Some(8 * 1024 * 1024),
                ..Default::default()
            },
        )
        .unwrap();
        let handler = FetchHandler::new(conf, tconf.clone(), ws, Arc::clone(&mm)).unwrap();
        handler.set_registered(Arc::new(AtomicBool::new(true)));

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let client = rt.block_on(async {
            let (a, _b) = tokio::io::duplex(1024);
            TransportClient::from_stream(a, tconf, None, None, ConnectionOptions::default())
        });

        // Unknown non-RPC RequestMessage returns Err without panicking.
        let err = handler
            .receive(
                &client,
                RequestMessage::Heartbeat(crate::transport::protocol::Heartbeat),
            )
            .expect_err("unknown RequestMessage should error");
        assert!(err.to_string().contains("Unknown message type id"));

        // Completely malformed RpcRequest body replies with RpcFailure without panicking.
        let succeeded = Arc::new(AtomicBool::new(false));
        let failed = Arc::new(AtomicBool::new(false));
        let succeeded_c = Arc::clone(&succeeded);
        let failed_c = Arc::clone(&failed);
        let cb = rpc_callback(
            move |_| {
                succeeded_c.store(true, Ordering::Release);
            },
            move |_| {
                failed_c.store(true, Ordering::Release);
            },
        );
        let garbage = RpcRequest::new(
            1,
            ManagedBuffer::from_bytes(Bytes::from_static(&[0xde, 0xad, 0xbe, 0xef])),
        );
        handler
            .receive_with_callback(&client, RequestMessage::RpcRequest(garbage), cb)
            .expect("garbage RPC should not panic");
        assert!(!succeeded.load(Ordering::Acquire));
        assert!(failed.load(Ordering::Acquire));

        // Truncated TransportMessage payload replies with RpcFailure without panicking.
        let truncated_failed = Arc::new(AtomicBool::new(false));
        let truncated_failed_c = Arc::clone(&truncated_failed);
        let cb2 = rpc_callback(
            |_| panic!("truncated TransportMessage must not succeed"),
            move |_| {
                truncated_failed_c.store(true, Ordering::Release);
            },
        );
        let mut truncated_payload = Vec::new();
        truncated_payload.extend_from_slice(&(ProtoMessageType::OpenStream as i32).to_be_bytes());
        truncated_payload.extend_from_slice(&4i32.to_be_bytes());
        truncated_payload.extend_from_slice(&[0x01, 0x02]);
        let truncated =
            RpcRequest::new(2, ManagedBuffer::from_bytes(Bytes::from(truncated_payload)));
        handler
            .receive_with_callback(&client, RequestMessage::RpcRequest(truncated), cb2)
            .expect("truncated TransportMessage should not panic");
        assert!(truncated_failed.load(Ordering::Acquire));

        // Direct PbReadReducerPartitionEnd with BytesMut check ensures no unused imports.
        let _tmp = BytesMut::new();
        client.close();
        handler.close();
        mm.close();
    }

    async fn wait_for_counter(source: &WorkerSource, metric: &str, expected: i64) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if source.get_counter_count(metric) == expected {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "timed out waiting for counter {metric} == {expected} (actual={})",
                source.get_counter_count(metric)
            )
        });
    }

    // -----------------------------------------------------------------------
    // 15. Regression Tests: Atomic FileInfo Cache, Non-Blocking Sort in Tokio,
    //     and Write/Flush-Tied Chunk Transfer Accounting
    // -----------------------------------------------------------------------

    #[test]
    fn test_resolve_cached_file_info_atomic_under_concurrency_and_pinned_cleanup_on_replace() {
        let conf = CelebornConf::new();
        let tconf = TransportConf::new(transport_module::FETCH_MODULE, conf.clone());
        let ws = Arc::new(WorkerSource::new(&conf));
        let mm = MemoryManager::with_options(
            &conf,
            MemoryManagerOptions {
                max_direct_memory: Some(8 * 1024 * 1024),
                ..Default::default()
            },
        )
        .unwrap();
        let handler = FetchHandler::new(conf, tconf.clone(), ws, Arc::clone(&mm)).unwrap();
        let store = Arc::new(InMemoryFileStore::default());
        handler.init_with_store(
            Arc::clone(&store) as Arc<dyn FetchFileStore>,
            None,
            Arc::new(AtomicBool::new(true)),
        );

        let mut comp = CompositeBuffer::new();
        comp.push(Bytes::from_static(b"concurrent-cache-data"));
        let mem_info = Arc::new(MemoryFileInfo::with_buffer(
            UserIdentifier::default(),
            false,
            FileMeta::Reduce(ReduceFileMeta::with_offsets_and_chunk_size(vec![0, 21], 64)),
            comp,
        ));
        let raw_mem = WriterFileInfo::Memory(Arc::clone(&mem_info));
        store.insert("app-cache-0", "0-0-0", raw_mem.clone());

        // 16 threads race on first access to resolve_cached_file_info; all must receive the exact
        // same Arc<FileInfo> instance so unsorted stream pins and PartitionFilesSorter share state.
        let threads = 16usize;
        let barrier = Arc::new(std::sync::Barrier::new(threads));
        let handles: Vec<_> = (0..threads)
            .map(|_| {
                let h = handler.clone();
                let raw = raw_mem.clone();
                let b = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    b.wait();
                    h.inner
                        .resolve_cached_file_info("app-cache-0", "0-0-0", &raw)
                })
            })
            .collect();

        let results: Vec<Arc<FileInfo>> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        let first = &results[0];
        for other in &results[1..] {
            assert!(
                Arc::ptr_eq(first, other),
                "concurrent resolve_cached_file_info must return identical Arc<FileInfo>"
            );
        }

        // Now open an unsorted stream pinning `stream_id` on `first`, then simulate eviction
        // replacing the cache entry with a DiskFileInfo, and verify BufferStreamEnd still
        // releases the pin on the original `first` FileInfo!
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let client = rt.block_on(async {
            let (a, _b) = tokio::io::duplex(4096);
            TransportClient::from_stream(a, tconf, None, None, ConnectionOptions::default())
        });

        let prepared = handler.inner.prepare_reduce_open_stream(
            &client,
            "app-cache-0",
            "0-0-0",
            0,
            i32::MAX,
            false,
        );
        let PreparedReduceStream::Ready(opt) = prepared else {
            panic!("expected Ready for unsorted memory stream");
        };
        let stream_id = opt.stream_handler.expect("stream handler").stream_id;
        assert!(!first.is_streams_empty().unwrap());

        // Replace store and cache entry with a distinct DiskFileInfo.
        let dir = tempdir().unwrap();
        let evicted_path = dir.path().join("0-0-0");
        fs::write(&evicted_path, b"concurrent-cache-data").unwrap();
        let disk_info = Arc::new(DiskFileInfo::with_bytes_flushed(
            UserIdentifier::default(),
            false,
            FileMeta::Reduce(ReduceFileMeta::with_offsets_and_chunk_size(vec![0, 21], 64)),
            evicted_path.to_string_lossy().into_owned(),
            Some(StorageType::Hdd),
            21,
        ));
        let raw_disk = WriterFileInfo::Disk(disk_info);
        store.insert("app-cache-0", "0-0-0", raw_disk.clone());
        let replaced = handler
            .inner
            .resolve_cached_file_info("app-cache-0", "0-0-0", &raw_disk);
        assert!(!Arc::ptr_eq(first, &replaced));

        // BufferStreamEnd must still release the pin on `first` (observed by PartitionFilesCleaner).
        handler
            .handle_end_stream_from_client_with_type(&client, stream_id, StreamType::ChunkStream)
            .expect("close chunk stream");
        assert!(
            first.is_streams_empty().unwrap(),
            "stream pin on original FileInfo must be released even after cache entry replacement"
        );

        client.close();
        handler.close();
        mm.close();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_sorted_open_stream_and_batch_open_stream_never_block_tokio_runtime() {
        let dir = tempdir().expect("tempdir");
        let conf = CelebornConf::new();
        let mem_mgr = MemoryManager::with_options(
            &conf,
            MemoryManagerOptions {
                max_direct_memory: Some(16 * 1024 * 1024),
                ..Default::default()
            },
        )
        .expect("memory manager");
        let sorter = PartitionFilesSorter::new(Arc::clone(&mem_mgr), &conf, None).expect("sorter");
        let harness = TestServerHarness::start(conf, Vec::new(), Some(Arc::clone(&sorter))).await;

        let mut file_names = Vec::new();
        for idx in 0..4 {
            let fname = format!("{idx}-0-0");
            let origin_path = dir.path().join(&fname);
            let mut raw = Vec::new();
            raw.extend_from_slice(&make_reduce_batch(2, 0, 0, b"map2"));
            raw.extend_from_slice(&make_reduce_batch(0, 0, 0, b"map0"));
            raw.extend_from_slice(&make_reduce_batch(1, 0, 0, b"map1"));
            fs::write(&origin_path, &raw).expect("write unsorted file");
            let info = Arc::new(DiskFileInfo::with_bytes_flushed(
                UserIdentifier::default(),
                false,
                FileMeta::Reduce(ReduceFileMeta::with_offsets_and_chunk_size(
                    vec![0, raw.len() as i64],
                    1024 * 1024,
                )),
                origin_path.to_string_lossy().into_owned(),
                Some(StorageType::Hdd),
                raw.len() as i64,
            ));
            harness
                .store
                .insert("app-mt-sort-0", &fname, WriterFileInfo::Disk(info));
            file_names.push(fname);
        }

        let (client, _factory) = harness.connect_client().await;

        // Fire concurrent range-read sorts, non-range OpenStreams, and BatchOpenStreams from
        // multiple tasks inside a multi-thread Tokio runtime so meta.set_sorted() races with
        // non-range requests without ever invoking get_sorted_file_info_blocking on a Tokio thread.
        let mut tasks = Vec::new();
        for fname in &file_names {
            let c1 = client.clone();
            let f1 = fname.clone();
            tasks.push(tokio::spawn(async move {
                let req = PbOpenStream {
                    shuffle_key: "app-mt-sort-0".to_string(),
                    file_name: f1,
                    start_index: 0,
                    end_index: 2,
                    initial_credit: 0,
                    read_local_shuffle: false,
                };
                let resp = c1
                    .send_rpc_async(
                        TransportMessage::from_proto(ProtoMessageType::OpenStream, &req).to_bytes(),
                        Duration::from_secs(10),
                    )
                    .await
                    .expect("range open stream succeeds");
                let ParsedPayload::StreamHandler(sh) = TransportMessage::from_bytes(resp)
                    .unwrap()
                    .get_parsed_payload()
                    .unwrap()
                else {
                    panic!("expected StreamHandler");
                };
                assert_eq!(sh.num_chunks, 1);
            }));

            let c2 = client.clone();
            let f2 = fname.clone();
            tasks.push(tokio::spawn(async move {
                let req = PbOpenStream {
                    shuffle_key: "app-mt-sort-0".to_string(),
                    file_name: f2,
                    start_index: 0,
                    end_index: i32::MAX,
                    initial_credit: 0,
                    read_local_shuffle: false,
                };
                let resp = c2
                    .send_rpc_async(
                        TransportMessage::from_proto(ProtoMessageType::OpenStream, &req).to_bytes(),
                        Duration::from_secs(10),
                    )
                    .await
                    .expect("non-range open stream succeeds without panicking");
                let ParsedPayload::StreamHandler(sh) = TransportMessage::from_bytes(resp)
                    .unwrap()
                    .get_parsed_payload()
                    .unwrap()
                else {
                    panic!("expected StreamHandler");
                };
                assert_eq!(sh.num_chunks, 1);
            }));
        }

        // Concurrent BatchOpenStream with endIndex == i32::MAX across all 4 files.
        let c_batch = client.clone();
        let batch_files = file_names.clone();
        tasks.push(tokio::spawn(async move {
            let batch_req = PbOpenStreamList {
                shuffle_key: "app-mt-sort-0".to_string(),
                file_name: batch_files.clone(),
                start_index: vec![0; batch_files.len()],
                end_index: vec![i32::MAX; batch_files.len()],
                initial_credit: vec![],
                read_local_shuffle: vec![false; batch_files.len()],
            };
            let resp = c_batch
                .send_rpc_async(
                    TransportMessage::from_proto(ProtoMessageType::BatchOpenStream, &batch_req)
                        .to_bytes(),
                    Duration::from_secs(10),
                )
                .await
                .expect("batch open stream succeeds");
            let ParsedPayload::BatchOpenStreamResponse(list_resp) =
                TransportMessage::from_bytes(resp)
                    .unwrap()
                    .get_parsed_payload()
                    .unwrap()
            else {
                panic!("expected BatchOpenStreamResponse");
            };
            assert_eq!(list_resp.stream_handler_opt.len(), batch_files.len());
            for opt in list_resp.stream_handler_opt {
                assert_eq!(opt.status, StatusCode::Success as i32);
                assert_eq!(opt.stream_handler.unwrap().num_chunks, 1);
            }
        }));

        for t in tasks {
            t.await.expect("concurrent open stream task must not panic");
        }

        // After all files are sorted, another BatchOpenStream with endIndex == i32::MAX must also
        // resolve asynchronously on the Tokio runtime without panicking.
        let batch_after = PbOpenStreamList {
            shuffle_key: "app-mt-sort-0".to_string(),
            file_name: file_names.clone(),
            start_index: vec![0; file_names.len()],
            end_index: vec![i32::MAX; file_names.len()],
            initial_credit: vec![],
            read_local_shuffle: vec![false; file_names.len()],
        };
        let resp = client
            .send_rpc_async(
                TransportMessage::from_proto(ProtoMessageType::BatchOpenStream, &batch_after)
                    .to_bytes(),
                Duration::from_secs(10),
            )
            .await
            .expect("post-sort BatchOpenStream succeeds");
        let ParsedPayload::BatchOpenStreamResponse(list_resp) = TransportMessage::from_bytes(resp)
            .unwrap()
            .get_parsed_payload()
            .unwrap()
        else {
            panic!("expected BatchOpenStreamResponse");
        };
        assert_eq!(list_resp.stream_handler_opt.len(), file_names.len());
        for opt in list_resp.stream_handler_opt {
            assert_eq!(opt.status, StatusCode::Success as i32);
        }

        client.close();
        sorter.close(crate::proto::domain::CelebornExitKind::WorkerGracefulShutdown);
        harness.shutdown().await;
        mem_mgr.close();
    }

    #[tokio::test]
    async fn test_chunk_transfer_accounting_tied_to_write_flush_and_file_read_failure() {
        use tokio::io::AsyncReadExt;

        let dir = tempdir().expect("tempdir");

        // Part A: Large chunk (256 KiB) over a tiny 1 KiB duplex pipe whose peer does not read
        // yet -> writer loop stalls mid-transfer; chunks_being_transferred stays elevated,
        // maxChunksBeingTransferred rejects a second request, and success/metrics update ONLY
        // after the peer drains the stream and the writer flushes!
        let large_path = dir.path().join("stalled-chunk");
        let large_payload = vec![0xABu8; 256 * 1024];
        fs::write(&large_path, &large_payload).expect("write large chunk");
        let large_info = Arc::new(DiskFileInfo::with_bytes_flushed(
            UserIdentifier::default(),
            false,
            FileMeta::Reduce(ReduceFileMeta::with_offsets_and_chunk_size(
                vec![0, large_payload.len() as i64],
                large_payload.len() as i64,
            )),
            large_path.to_string_lossy().into_owned(),
            Some(StorageType::Hdd),
            large_payload.len() as i64,
        ));
        let fetch_tw = Arc::new(TimeWindow::new(16, 1));

        let conf = CelebornConf::new();
        conf.set(entries::MAX_CHUNKS_BEING_TRANSFERRED.key(), "0")
            .expect("set maxChunksBeingTransferred=0");
        let tconf = TransportConf::new(transport_module::FETCH_MODULE, conf.clone());
        let ws = Arc::new(WorkerSource::new(&conf));
        let mm = MemoryManager::with_options(
            &conf,
            MemoryManagerOptions {
                max_direct_memory: Some(8 * 1024 * 1024),
                ..Default::default()
            },
        )
        .unwrap();
        let handler = FetchHandler::new(conf.clone(), tconf.clone(), ws, Arc::clone(&mm)).unwrap();
        let store = Arc::new(InMemoryFileStore::default());
        store.register_metric(large_path.clone(), Arc::clone(&fetch_tw));
        store.insert(
            "app-acct-0",
            "stalled-chunk",
            WriterFileInfo::Disk(large_info),
        );
        handler.init_with_store(
            Arc::clone(&store) as Arc<dyn FetchFileStore>,
            None,
            Arc::new(AtomicBool::new(true)),
        );

        let (server_io, mut raw_client_io) = tokio::io::duplex(1024);
        let server_client = TransportClient::from_stream(
            server_io,
            tconf,
            None,
            None,
            ConnectionOptions::default(),
        );

        let prepared = handler.inner.prepare_reduce_open_stream(
            &server_client,
            "app-acct-0",
            "stalled-chunk",
            0,
            i32::MAX,
            false,
        );
        let PreparedReduceStream::Ready(opt) = prepared else {
            panic!("expected Ready");
        };
        let stream_id = opt.stream_handler.expect("stream handler").stream_id;

        // Enqueue first chunk fetch (chunks_being_transferred is 0 <= 0, so accepted).
        let slice0 = StreamChunkSlice::new(stream_id, 0);
        handler.handle_chunk_fetch_request(&server_client, slice0, "req-stalled-0".to_string());

        // Yield so the writer task starts writing and blocks on the full 1 KiB duplex pipe.
        tokio::time::sleep(Duration::from_millis(30)).await;

        assert_eq!(
            handler.chunk_stream_manager().chunks_being_transferred(),
            1,
            "InFlightChunkGuard must stay held until outbound write+flush completes"
        );
        assert_eq!(
            handler
                .worker_source()
                .get_counter_count(WorkerSource::FETCH_LOCAL_CHUNK_SUCCESS_COUNT),
            0,
            "success counter must not increment before outbound write+flush completes"
        );

        // Second concurrent ChunkFetchRequest must now observe chunks_being_transferred == 1 > 0
        // and be rejected by maxChunksBeingTransferred backpressure!
        handler.handle_chunk_fetch_request(&server_client, slice0, "req-stalled-1".to_string());
        assert_eq!(
            handler
                .worker_source()
                .get_counter_count(WorkerSource::FETCH_LOCAL_CHUNK_FAIL_COUNT),
            1,
            "second request must fail due to active in-flight chunk backpressure"
        );

        // Drain the client half of the duplex pipe so the writer finishes streaming and flushing.
        let expected_len = large_payload.len();
        let drain_task = tokio::spawn(async move {
            let mut total = 0usize;
            let mut buf = [0u8; 8192];
            while total < expected_len {
                let n = raw_client_io.read(&mut buf).await.unwrap();
                if n == 0 {
                    break;
                }
                total += n;
            }
            // Drain any remaining bytes from the rejected ChunkFetchFailure frame too.
            let _ = tokio::time::timeout(Duration::from_millis(100), async {
                while let Ok(n) = raw_client_io.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                    total += n;
                }
            })
            .await;
            total
        });

        let drained = drain_task.await.unwrap();
        assert!(drained >= expected_len);

        wait_for_counter(
            handler.worker_source(),
            WorkerSource::FETCH_LOCAL_CHUNK_SUCCESS_COUNT,
            1,
        )
        .await;
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if handler.chunk_stream_manager().chunks_being_transferred() == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("chunks_being_transferred must return to 0 after flush");
        assert!(
            fetch_tw.get_average() > 0,
            "fetch_time_metric must record actual transfer latency"
        );

        server_client.close();
        handler.close();
        mm.close();

        // Part B: Backing file deleted AFTER OpenStream -> writer loop fails reading
        // FileSegmentManagedBuffer, sends ChunkFetchFailure over the wire, increments
        // FETCH_LOCAL_CHUNK_FAIL_COUNT (and NOT FETCH_LOCAL_CHUNK_SUCCESS_COUNT), and drops guard.
        let deleted_path = dir.path().join("vanished-chunk");
        fs::write(&deleted_path, b"soon-to-be-deleted").expect("write file");
        let vanished_info = Arc::new(DiskFileInfo::with_bytes_flushed(
            UserIdentifier::default(),
            false,
            FileMeta::Reduce(ReduceFileMeta::with_offsets_and_chunk_size(
                vec![0, 18],
                1024,
            )),
            deleted_path.to_string_lossy().into_owned(),
            Some(StorageType::Hdd),
            18,
        ));
        let harness = TestServerHarness::start(CelebornConf::new(), Vec::new(), None).await;
        harness
            .store
            .insert("app-del-0", "vanished", WriterFileInfo::Disk(vanished_info));

        let (client, _factory) = harness.connect_client().await;
        let open_req = PbOpenStream {
            shuffle_key: "app-del-0".to_string(),
            file_name: "vanished".to_string(),
            start_index: 0,
            end_index: i32::MAX,
            initial_credit: 0,
            read_local_shuffle: false,
        };
        let resp = client
            .send_rpc_async(
                TransportMessage::from_proto(ProtoMessageType::OpenStream, &open_req).to_bytes(),
                Duration::from_secs(5),
            )
            .await
            .expect("open vanished stream");
        let ParsedPayload::StreamHandler(sh) = TransportMessage::from_bytes(resp)
            .unwrap()
            .get_parsed_payload()
            .unwrap()
        else {
            panic!("expected StreamHandler");
        };

        // Remove the file from disk before ChunkFetchRequest is handled.
        fs::remove_file(&deleted_path).expect("delete file before chunk fetch");

        let fetch_err = client
            .fetch_chunk_async(sh.stream_id, 0, 0, i32::MAX, Duration::from_secs(5))
            .await
            .expect_err("deleted chunk file must fail with ChunkFetchFailure");
        assert!(
            fetch_err.to_string().contains("Failure while fetching"),
            "unexpected error: {fetch_err}"
        );

        wait_for_counter(
            harness.handler.worker_source(),
            WorkerSource::FETCH_LOCAL_CHUNK_FAIL_COUNT,
            1,
        )
        .await;
        assert_eq!(
            harness
                .handler
                .worker_source()
                .get_counter_count(WorkerSource::FETCH_LOCAL_CHUNK_SUCCESS_COUNT),
            0,
            "success counter must NOT increment when writer fails reading file segment"
        );
        assert_eq!(
            harness
                .handler
                .chunk_stream_manager()
                .chunks_being_transferred(),
            0
        );

        client.close();
        harness.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_init_and_set_storage_manager_wire_remote_clients_for_dfs_map_partitions() {
        use std::collections::BTreeMap;

        use crate::common::utils::{MapRecordHeader, S3ClientConfig};
        use crate::storage::device_flusher::MetricsSource;
        use crate::storage::remote::{
            RemoteStorageResult, S3Client, S3HttpRequest, S3HttpResponse, S3HttpTransport,
        };
        use crate::storage::storage_manager::StorageManagerOptions;
        use futures::future::BoxFuture;

        struct MockS3Transport {
            objects: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
        }

        impl S3HttpTransport for MockS3Transport {
            fn send(
                &self,
                request: S3HttpRequest,
            ) -> BoxFuture<'_, RemoteStorageResult<S3HttpResponse>> {
                let objects = Arc::clone(&self.objects);
                Box::pin(async move {
                    let trimmed = request.target.trim_start_matches('/');
                    let key = match trimmed.split_once('/') {
                        Some((_bucket, k)) => k.split('?').next().unwrap_or(k),
                        None => "",
                    };
                    let obj = objects.lock().get(key).cloned();
                    let Some(obj) = obj else {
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

        let dir = tempdir().unwrap();
        let payload = b"s3-map-partition-via-init";
        let header = MapRecordHeader {
            sub_partition_id: 0,
            attempt_id: 0,
            batch_id: 7,
            data_length: payload.len() as i32,
        };
        let mut data_bytes = Vec::new();
        data_bytes.extend_from_slice(&header.encode());
        data_bytes.extend_from_slice(payload);
        let mut index_bytes = Vec::new();
        index_bytes.extend_from_slice(&0i64.to_be_bytes());
        index_bytes.extend_from_slice(&(data_bytes.len() as i64).to_be_bytes());

        let objects = Arc::new(Mutex::new(BTreeMap::<String, Vec<u8>>::new()));

        let s3_cfg = S3ClientConfig {
            dir: "s3a://celeborn-bucket/work".to_string(),
            bucket: "celeborn-bucket".to_string(),
            prefix: "work".to_string(),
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
        let mock_s3 = Arc::new(S3Client::from_config(s3_cfg).unwrap().with_http_transport(
            Arc::new(MockS3Transport {
                objects: Arc::clone(&objects),
            }),
        ));

        let conf = CelebornConf::new();
        conf.set(
            "celeborn.worker.storage.dirs",
            dir.path().to_string_lossy().as_ref(),
        )
        .unwrap();
        conf.set("celeborn.storage.activeTypes", "HDD,S3").unwrap();
        conf.set("celeborn.storage.s3.dir", "s3a://celeborn-bucket/work")
            .unwrap();
        conf.set("celeborn.storage.s3.endpoint.region", "garage")
            .unwrap();
        conf.set("celeborn.hadoop.fs.s3a.endpoint", "http://127.0.0.1:3900")
            .unwrap();
        conf.set("celeborn.hadoop.fs.s3a.access.key", "GKtest")
            .unwrap();
        conf.set("celeborn.hadoop.fs.s3a.secret.key", "secret")
            .unwrap();
        conf.set("celeborn.hadoop.fs.s3a.endpoint.region", "garage")
            .unwrap();
        conf.set("celeborn.hadoop.fs.s3a.path.style.access", "true")
            .unwrap();

        let mm = MemoryManager::with_options(
            &conf,
            MemoryManagerOptions {
                max_direct_memory: Some(16 * 1024 * 1024),
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .unwrap();
        let worker_source = Arc::new(WorkerSource::new(&conf));
        let sm = StorageManager::with_options(
            conf.clone(),
            MetricsSource::Worker(Arc::clone(&worker_source)),
            StorageManagerOptions {
                memory_manager: Some(Arc::clone(&mm)),
                s3_client: Some(Arc::clone(&mock_s3)),
                start_background_tasks: false,
                update_disk_infos_on_init: false,
                ..Default::default()
            },
        )
        .unwrap();

        let mut loc = crate::proto::domain::PartitionLocation::new(
            0,
            0,
            "127.0.0.1",
            1,
            2,
            3,
            4,
            crate::proto::domain::PartitionMode::Primary,
        );
        loc.storage_info = crate::proto::domain::StorageInfo::new(
            StorageType::S3,
            "s3a://celeborn-bucket/work",
            true,
            "",
            crate::proto::domain::StorageInfo::S3_MASK,
            0,
            Vec::new(),
        );
        let created = TierStorageManager::create_disk_file(
            sm.as_ref(),
            &loc,
            "app-s3-init",
            0,
            "s3-map-0",
            &UserIdentifier::default(),
            crate::proto::domain::PartitionType::Map,
            true,
            Some(StorageType::S3),
        )
        .expect("create S3 map disk file in StorageManager");
        let s3_info = created.disk_file_info;
        let map_meta = s3_info.map_file_meta().unwrap();
        map_meta.set_buffer_size(1024);
        map_meta.set_num_sub_partitions(1);
        map_meta.set_mount_point("s3a://celeborn-bucket".to_string());
        map_meta.set_is_writer_closed(true);
        s3_info.update_bytes_flushed(data_bytes.len() as i64);

        let key = s3_info
            .dfs_path()
            .strip_prefix("s3a://celeborn-bucket/")
            .expect("S3 key prefix")
            .to_string();
        objects.lock().insert(key.clone(), data_bytes.clone());
        objects
            .lock()
            .insert(format!("{key}.index"), index_bytes.clone());

        let tconf = TransportConf::new(transport_module::FETCH_MODULE, conf.clone());
        // Standard lifecycle: FetchHandler::new(...) with NO explicit remote_clients, then init(sm, ...).
        let handler = FetchHandler::new(
            conf.clone(),
            tconf.clone(),
            Arc::clone(&worker_source),
            Arc::clone(&mm),
        )
        .unwrap();
        handler.init(Arc::clone(&sm), None, Arc::new(AtomicBool::new(true)));

        assert!(
            handler
                .credit_stream_manager()
                .resolve_remote_clients()
                .and_then(|c| c.s3)
                .is_some(),
            "FetchHandler::init must wire StorageManager's S3 client into CreditStreamManager"
        );

        // Serve a real PbOpenStream for the S3 map partition over a duplex TransportClient pair.
        let (server_io, client_io) = tokio::io::duplex(64 * 1024);
        let ctx = TransportContext::new(tconf.clone(), Arc::new(handler.clone())).unwrap();
        let _server_channel = ctx
            .initialize_pipeline(server_io, None, None, Arc::new(handler.clone()), false)
            .unwrap();

        let received_frames = Arc::new(Mutex::new(Vec::<RequestMessage>::new()));
        struct FrameCollector(Arc<Mutex<Vec<RequestMessage>>>);
        impl InboundMessageHandler for FrameCollector {
            fn handle_request(&self, _client: &TransportClient, request: RequestMessage) {
                self.0.lock().push(request);
            }
        }
        let client = TransportClient::from_stream(
            client_io,
            tconf.clone(),
            None,
            None,
            ConnectionOptions {
                inbound_handler: Some(Arc::new(FrameCollector(Arc::clone(&received_frames)))),
                ..Default::default()
            },
        );

        let open_req = PbOpenStream {
            shuffle_key: "app-s3-init-0".to_string(),
            file_name: "s3-map-0".to_string(),
            start_index: 0,
            end_index: 0,
            initial_credit: 2,
            read_local_shuffle: false,
        };
        let resp = client
            .send_rpc_async(
                TransportMessage::from_proto(ProtoMessageType::OpenStream, &open_req).to_bytes(),
                Duration::from_secs(5),
            )
            .await
            .expect("S3 map partition OpenStream must succeed via FetchHandler::init");
        let ParsedPayload::StreamHandler(sh) = TransportMessage::from_bytes(resp)
            .unwrap()
            .get_parsed_payload()
            .unwrap()
        else {
            panic!("expected StreamHandler");
        };

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let done = {
                    let frames = received_frames.lock();
                    let has_data = frames.iter().any(|f| {
                        matches!(f, RequestMessage::ReadData(rd) if rd.stream_id == sh.stream_id)
                    });
                    let has_end = frames.iter().any(|f| {
                        matches!(f, RequestMessage::RpcRequest(rpc) if {
                            rpc.body.to_bytes().ok()
                                .and_then(|b| TransportMessage::from_bytes(b).ok())
                                .and_then(|tm| tm.get_parsed_payload().ok())
                                .is_some_and(|p| matches!(p, ParsedPayload::BufferStreamEnd(e) if e.stream_id == sh.stream_id))
                        })
                    });
                    has_data && has_end
                };
                if done {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("must receive S3 ReadData and PbBufferStreamEnd");

        let received_payload = received_frames
            .lock()
            .iter()
            .find_map(|f| match f {
                RequestMessage::ReadData(rd) if rd.stream_id == sh.stream_id => {
                    Some(rd.body.to_bytes().unwrap())
                }
                _ => None,
            })
            .expect("ReadData frame");
        assert_eq!(received_payload.as_ref(), data_bytes.as_slice());

        // Also verify lazy S3 initialization via set_storage_manager when StorageManager had no
        // eager s3_client injected (resolved dynamically via ensure_s3_multipart_uploader_shared_state).
        let lazy_sm = StorageManager::with_options(
            conf.clone(),
            MetricsSource::Worker(Arc::clone(&worker_source)),
            StorageManagerOptions {
                memory_manager: Some(Arc::clone(&mm)),
                start_background_tasks: false,
                update_disk_infos_on_init: false,
                ..Default::default()
            },
        )
        .unwrap();
        let handler2 = FetchHandler::new(
            conf.clone(),
            tconf,
            Arc::clone(&worker_source),
            Arc::clone(&mm),
        )
        .unwrap();
        handler2.set_storage_manager(Arc::clone(&lazy_sm));
        assert!(
            handler2
                .credit_stream_manager()
                .resolve_remote_clients()
                .and_then(|c| c.s3)
                .is_some(),
            "set_storage_manager must dynamically resolve lazily initialized S3 client"
        );

        client.close();
        handler.close();
        handler2.close();
        sm.close(crate::proto::domain::CelebornExitKind::ExitImmediately);
        lazy_sm.close(crate::proto::domain::CelebornExitKind::ExitImmediately);
        mm.close();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_recovered_sorted_reduce_partition_non_range_open_stream_and_batch_after_origin_deleted(
    ) {
        let dir = tempdir().unwrap();
        let data_dir = dir.path().join("data");
        let recover_dir = dir.path().join("recover");
        fs::create_dir_all(&data_dir).unwrap();
        fs::create_dir_all(&recover_dir).unwrap();

        let shuffle_key = "app-sigkill-0";
        let file_name = "0-0-0";
        let origin_path = data_dir.join(file_name);

        // Write unsorted multi-mapper reduce partition batches (mapIds 3, 1, 2, 0).
        let mut raw_bytes = Vec::new();
        for (map_id, payload) in [
            (3i32, b"map3-data".as_slice()),
            (1i32, b"map1-data".as_slice()),
            (2i32, b"map2-data".as_slice()),
            (0i32, b"map0-data".as_slice()),
        ] {
            let hdr = ReduceBatchHeader {
                map_id,
                attempt_id: 0,
                batch_id: 0,
                compressed_size: payload.len() as i32,
            };
            raw_bytes.extend_from_slice(&hdr.encode());
            raw_bytes.extend_from_slice(payload);
        }
        fs::write(&origin_path, &raw_bytes).unwrap();

        let conf = CelebornConf::new();
        conf.set("celeborn.worker.graceful.shutdown.enabled", "true")
            .unwrap();
        conf.set(
            "celeborn.worker.graceful.shutdown.recoverPath",
            recover_dir.to_string_lossy().as_ref(),
        )
        .unwrap();
        conf.set("celeborn.shuffle.chunk.size", "64").unwrap();

        // Phase 1: Sort the partition and persist file_id into PartitionFilesSorter's redb,
        // then delete the unsorted origin file (matching PartitionFilesCleaner after sort).
        let mm1 = MemoryManager::with_options(
            &conf,
            MemoryManagerOptions {
                max_direct_memory: Some(16 * 1024 * 1024),
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .unwrap();
        let sorter1 = PartitionFilesSorter::new(Arc::clone(&mm1), &conf, None).unwrap();
        let disk_info1 = Arc::new(FileInfo::Disk(DiskFileInfo::with_bytes_flushed(
            UserIdentifier::default(),
            true,
            FileMeta::Reduce(ReduceFileMeta::with_offsets_and_chunk_size(
                vec![0, raw_bytes.len() as i64],
                64,
            )),
            origin_path.to_string_lossy().into_owned(),
            Some(StorageType::Hdd),
            raw_bytes.len() as i64,
        )));
        let _sorted1 = sorter1
            .get_sorted_file_info(shuffle_key, file_name, disk_info1, 0, i32::MAX)
            .await
            .expect("initial sort must succeed");

        let sorted_path = format!("{}.sorted", origin_path.display());
        let index_path = format!("{}.index", origin_path.display());
        assert!(Path::new(&sorted_path).exists());
        assert!(Path::new(&index_path).exists());
        let expected_sorted_bytes = fs::read(&sorted_path).unwrap();

        // Simulate PartitionFilesCleaner deleting the unsorted origin file, followed by an
        // immediate SIGKILL (drop sorter1 cleanly with graceful close to release redb lock while
        // keeping persisted sortedFiles entries, while StorageManager's DiskFileInfo still has
        // ReduceFileMeta::sorted = false).
        let _ = fs::remove_file(&origin_path);
        assert!(!origin_path.exists());
        sorter1.close(crate::proto::domain::CelebornExitKind::WorkerGracefulShutdown);
        mm1.close();

        // Phase 2: Restart with a fresh PartitionFilesSorter reloaded from redb and a recovered
        // DiskFileInfo whose ReduceFileMeta::is_sorted() is still false (as stored in
        // committedFileInfos redb prior to sort).
        let mm2 = MemoryManager::with_options(
            &conf,
            MemoryManagerOptions {
                max_direct_memory: Some(16 * 1024 * 1024),
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .unwrap();
        let sorter2 = PartitionFilesSorter::new(Arc::clone(&mm2), &conf, None).unwrap();
        assert!(sorter2
            .get_sorted_shuffle_files(shuffle_key)
            .is_some_and(|set| set.contains(&format!("{shuffle_key}-{file_name}"))));

        let harness =
            TestServerHarness::start(conf.clone(), Vec::new(), Some(Arc::clone(&sorter2))).await;

        let make_recovered_unsorted_meta = || {
            let meta =
                ReduceFileMeta::with_offsets_and_chunk_size(vec![0, raw_bytes.len() as i64], 64);
            assert!(!meta.is_sorted());
            Arc::new(DiskFileInfo::with_bytes_flushed(
                UserIdentifier::default(),
                true,
                FileMeta::Reduce(meta),
                origin_path.to_string_lossy().into_owned(),
                Some(StorageType::Hdd),
                raw_bytes.len() as i64,
            ))
        };

        let recovered_disk = make_recovered_unsorted_meta();
        harness.store.insert(
            shuffle_key,
            file_name,
            WriterFileInfo::Disk(Arc::clone(&recovered_disk)),
        );

        let (client, _factory) = harness.connect_client().await;

        // Case 1: Non-range OpenStream with end_index == i32::MAX.
        let open_max = PbOpenStream {
            shuffle_key: shuffle_key.to_string(),
            file_name: file_name.to_string(),
            start_index: 0,
            end_index: i32::MAX,
            initial_credit: 0,
            read_local_shuffle: false,
        };
        let resp_max = client
            .send_rpc_async(
                TransportMessage::from_proto(ProtoMessageType::OpenStream, &open_max).to_bytes(),
                Duration::from_secs(5),
            )
            .await
            .expect("non-range end_index=i32::MAX OpenStream must succeed after recovery");
        let ParsedPayload::StreamHandler(sh_max) = TransportMessage::from_bytes(resp_max)
            .unwrap()
            .get_parsed_payload()
            .unwrap()
        else {
            panic!("expected StreamHandler");
        };
        assert!(sh_max.num_chunks > 0);
        assert!(
            recovered_disk.reduce_file_meta().unwrap().is_sorted(),
            "cached ReduceFileMeta must be marked sorted after consulting PartitionFilesSorter"
        );
        let mut fetched_max = Vec::new();
        for idx in 0..sh_max.num_chunks {
            let buf = client
                .fetch_chunk_async(sh_max.stream_id, idx, 0, i32::MAX, Duration::from_secs(5))
                .await
                .expect("chunk fetch against recovered .sorted file must succeed");
            fetched_max.extend_from_slice(&buf.to_bytes().unwrap());
        }
        assert_eq!(fetched_max, expected_sorted_bytes);

        // Case 2: Fresh recovered DiskFileInfo (sorted = false) + non-range OpenStream with
        // end_index == -1 (and start_index == -1).
        let recovered_disk2 = make_recovered_unsorted_meta();
        harness.store.insert(
            shuffle_key,
            file_name,
            WriterFileInfo::Disk(Arc::clone(&recovered_disk2)),
        );
        let open_neg1 = PbOpenStream {
            shuffle_key: shuffle_key.to_string(),
            file_name: file_name.to_string(),
            start_index: -1,
            end_index: -1,
            initial_credit: 0,
            read_local_shuffle: false,
        };
        let resp_neg1 = client
            .send_rpc_async(
                TransportMessage::from_proto(ProtoMessageType::OpenStream, &open_neg1).to_bytes(),
                Duration::from_secs(5),
            )
            .await
            .expect("non-range end_index=-1 OpenStream must succeed after recovery");
        let ParsedPayload::StreamHandler(sh_neg1) = TransportMessage::from_bytes(resp_neg1)
            .unwrap()
            .get_parsed_payload()
            .unwrap()
        else {
            panic!("expected StreamHandler");
        };
        assert!(sh_neg1.num_chunks > 0);
        assert!(recovered_disk2.reduce_file_meta().unwrap().is_sorted());
        let mut fetched_neg1 = Vec::new();
        for idx in 0..sh_neg1.num_chunks {
            let buf = client
                .fetch_chunk_async(sh_neg1.stream_id, idx, 0, i32::MAX, Duration::from_secs(5))
                .await
                .expect("chunk fetch for end_index=-1 recovered stream must succeed");
            fetched_neg1.extend_from_slice(&buf.to_bytes().unwrap());
        }
        assert_eq!(fetched_neg1, expected_sorted_bytes);

        // Case 3: BatchOpenStream with both end_index=i32::MAX and end_index=-1, plus readLocalShuffle=true.
        let recovered_disk3 = make_recovered_unsorted_meta();
        harness.store.insert(
            shuffle_key,
            file_name,
            WriterFileInfo::Disk(Arc::clone(&recovered_disk3)),
        );
        let batch_req = PbOpenStreamList {
            shuffle_key: shuffle_key.to_string(),
            file_name: vec![
                file_name.to_string(),
                file_name.to_string(),
                file_name.to_string(),
            ],
            start_index: vec![0, 0, 0],
            end_index: vec![i32::MAX, -1, -1],
            read_local_shuffle: vec![false, false, true],
            initial_credit: vec![],
        };
        let batch_resp = client
            .send_rpc_async(
                TransportMessage::from_proto(ProtoMessageType::BatchOpenStream, &batch_req)
                    .to_bytes(),
                Duration::from_secs(5),
            )
            .await
            .expect("BatchOpenStream on recovered sorted partition must succeed");
        let ParsedPayload::BatchOpenStreamResponse(list_resp) =
            TransportMessage::from_bytes(batch_resp)
                .unwrap()
                .get_parsed_payload()
                .unwrap()
        else {
            panic!("expected BatchOpenStreamResponse");
        };
        assert_eq!(list_resp.stream_handler_opt.len(), 3);
        for opt in &list_resp.stream_handler_opt {
            assert_eq!(opt.status, StatusCode::Success as i32);
            assert!(opt.stream_handler.as_ref().unwrap().num_chunks > 0);
        }
        // Entry 2 had read_local_shuffle = true -> must expose the `.sorted` file path!
        assert_eq!(
            list_resp.stream_handler_opt[2]
                .stream_handler
                .as_ref()
                .unwrap()
                .full_path,
            sorted_path
        );

        client.close();
        harness.shutdown().await;
        sorter2.close(crate::proto::domain::CelebornExitKind::ExitImmediately);
        mm2.close();
    }

    #[test]
    fn test_cleanup_expired_shuffle_key_preserves_in_flight_active_stream_pin() {
        let conf = CelebornConf::new();
        let transport_conf = TransportConf::new(transport_module::FETCH_MODULE, conf.clone());
        let worker_source = Arc::new(WorkerSource::new(&conf));
        let mm = MemoryManager::with_options(
            &conf,
            MemoryManagerOptions {
                max_direct_memory: Some(8 * 1024 * 1024),
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .unwrap();
        let handler =
            FetchHandler::new(conf, transport_conf, worker_source, Arc::clone(&mm)).unwrap();

        let make_unsorted_file_info = |path: &str| {
            Arc::new(FileInfo::Disk(DiskFileInfo::with_bytes_flushed(
                UserIdentifier::default(),
                true,
                FileMeta::Reduce(ReduceFileMeta::with_offsets_and_chunk_size(vec![0, 64], 64)),
                path.to_string(),
                Some(StorageType::Hdd),
                64,
            )))
        };

        // 1. Active shuffle stream pinned in `pinned_stream_file_infos` BEFORE
        //    `finish_reduce_stream_registration` registers it in `chunk_stream_manager`.
        let active_inflight_stream_id = handler.chunk_stream_manager().next_stream_id();
        let active_inflight_file = make_unsorted_file_info("/tmp/active-inflight");
        assert!(active_inflight_file
            .add_stream(active_inflight_stream_id)
            .unwrap());
        handler.inner.pinned_stream_file_infos.insert(
            active_inflight_stream_id,
            PinnedStreamFileInfo {
                shuffle_key: "app-active-1".to_string(),
                file_info: Arc::clone(&active_inflight_file),
            },
        );

        // 2. Active shuffle stream already registered in `chunk_stream_manager`.
        let active_registered_stream_id = handler.chunk_stream_manager().next_stream_id();
        let active_registered_file = make_unsorted_file_info("/tmp/active-registered");
        assert!(active_registered_file
            .add_stream(active_registered_stream_id)
            .unwrap());
        handler.inner.pinned_stream_file_infos.insert(
            active_registered_stream_id,
            PinnedStreamFileInfo {
                shuffle_key: "app-active-1".to_string(),
                file_info: Arc::clone(&active_registered_file),
            },
        );
        handler.chunk_stream_manager().register_stream_metadata(
            active_registered_stream_id,
            "app-active-1",
            "p-active",
        );

        // 3. Expired shuffle stream registered in `chunk_stream_manager`.
        let expired_registered_stream_id = handler.chunk_stream_manager().next_stream_id();
        let expired_registered_file = make_unsorted_file_info("/tmp/expired-registered");
        assert!(expired_registered_file
            .add_stream(expired_registered_stream_id)
            .unwrap());
        handler.inner.pinned_stream_file_infos.insert(
            expired_registered_stream_id,
            PinnedStreamFileInfo {
                shuffle_key: "app-expired-0".to_string(),
                file_info: Arc::clone(&expired_registered_file),
            },
        );
        handler.chunk_stream_manager().register_stream_metadata(
            expired_registered_stream_id,
            "app-expired-0",
            "p-expired",
        );

        // 4. Expired shuffle stream in-flight (pinned before chunk_stream_manager registration).
        let expired_inflight_stream_id = handler.chunk_stream_manager().next_stream_id();
        let expired_inflight_file = make_unsorted_file_info("/tmp/expired-inflight");
        assert!(expired_inflight_file
            .add_stream(expired_inflight_stream_id)
            .unwrap());
        handler.inner.pinned_stream_file_infos.insert(
            expired_inflight_stream_id,
            PinnedStreamFileInfo {
                shuffle_key: "app-expired-0".to_string(),
                file_info: Arc::clone(&expired_inflight_file),
            },
        );

        let mut expired = HashSet::new();
        expired.insert("app-expired-0".to_string());
        handler.cleanup_expired_shuffle_key(&expired);

        // Active in-flight stream must STILL be pinned and retained even though it was not yet
        // present in `chunk_stream_manager` during cleanup.
        assert!(
            !active_inflight_file.is_streams_empty().unwrap(),
            "cleanup for unrelated expired shuffle must not unpin active in-flight stream"
        );
        assert!(handler
            .inner
            .pinned_stream_file_infos
            .contains_key(&active_inflight_stream_id));

        // Active registered stream must remain registered and pinned.
        assert!(!active_registered_file.is_streams_empty().unwrap());
        assert!(handler
            .inner
            .pinned_stream_file_infos
            .contains_key(&active_registered_stream_id));
        assert!(handler
            .chunk_stream_manager()
            .get_stream_state(active_registered_stream_id)
            .is_some());

        // Both registered and in-flight streams for the expired shuffle must be unpinned and removed.
        assert!(expired_registered_file.is_streams_empty().unwrap());
        assert!(!handler
            .inner
            .pinned_stream_file_infos
            .contains_key(&expired_registered_stream_id));
        assert!(handler
            .chunk_stream_manager()
            .get_stream_state(expired_registered_stream_id)
            .is_none());

        assert!(expired_inflight_file.is_streams_empty().unwrap());
        assert!(!handler
            .inner
            .pinned_stream_file_infos
            .contains_key(&expired_inflight_stream_id));

        handler.close();
        mm.close();
    }
}
