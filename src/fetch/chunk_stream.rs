//! `ChunkStreamManager` for reduce-partition chunk, sub-range, batch-open, and `readLocalShuffle`
//! streams.
//!
//! Mirrors `org.apache.celeborn.service.deploy.worker.storage.ChunkStreamManager` under
//! `#![forbid(unsafe_code)]`, extending `StreamChunkBuffers` to support chunk and sub-range
//! lookups across memory (`MemoryChunkBuffers`), local disk (`FileChunkBuffers`), and remote
//! HDFS/S3/OSS storage (`RemoteChunkBuffers`), while providing race-free O(1) in-flight chunk
//! accounting, optional per-stream application authorization, shuffle-expiry cleanup, and
//! connection teardown.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::io;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::thread;

use crate::common::error::CelebornError;
use crate::common::transport_conf::{TransportConf, DEFAULT_MAX_FRAME_SIZE};
use crate::proto::domain::{StorageType, TimeWindow};
use crate::proto::file_meta::{DiskFileInfo, FileInfo, FileMetaError, ReduceFileMeta};
use crate::proto::pb::PbStreamHandler;
use crate::storage::remote::{HdfsClient, S3Client};
use crate::storage::storage_manager::FetchTimeMetric;
use crate::transport::buffers::{
    BufferError, ChunkBuffers, ChunkOffsets, FileChunkBuffers, ManagedBuffer, MemoryChunkBuffers,
};
use crate::transport::client::TransportClient;
use crate::transport::protocol::{StreamChunkSlice, StreamHandle};
use bytes::BytesMut;
use dashmap::DashMap;
use thiserror::Error;
use tracing::{debug, info};

use crate::fetch::readers::{
    HdfsPartitionFile, RemotePartitionClients, RemotePartitionFile, S3PartitionFile,
};

/// Sentinel high bit in `StreamState::in_flight` indicating the stream has been removed from
/// `ChunkStreamManager` and its in-flight count has already been retired from the global counter.
const IN_FLIGHT_REMOVED_BIT: u64 = 1u64 << 63;

/// Mask for the live in-flight chunk counter stored in the lower 63 bits of
/// `StreamState::in_flight`.
const IN_FLIGHT_COUNT_MASK: u64 = !IN_FLIGHT_REMOVED_BIT;

/// Default upper bound for materializing a single remote (HDFS/S3/OSS) chunk slice in memory.
pub const DEFAULT_MAX_REMOTE_CHUNK_BYTES: usize = DEFAULT_MAX_FRAME_SIZE;

/// Opaque identifier for a client transport connection used to track connection-bound streams and
/// connection-attributed in-flight chunk transfers.
pub type ConnectionId = u64;

/// Derives a stable, process-local [`ConnectionId`] for a [`TransportClient`] without unsafe code.
#[inline]
pub fn connection_id_for_client(client: &TransportClient) -> ConnectionId {
    Arc::as_ptr(client.handler()) as usize as u64
}

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

/// Errors produced by [`ChunkStreamManager`] and [`StreamChunkBuffers`].
#[derive(Debug, Error)]
pub enum ChunkStreamError {
    /// Requested stream ID is not currently registered (matching Java's `IllegalStateException`
    /// message format).
    #[error("Stream {stream_id} for chunk {chunk_index} is not registered(Maybe removed).")]
    StreamNotRegistered { stream_id: i64, chunk_index: i32 },

    /// Stream was registered without chunk buffers (e.g. `readLocalShuffle` or client-direct DFS
    /// stream) and cannot serve remote chunk fetches.
    #[error(
        "Stream {stream_id} for chunk {chunk_index} has no registered ChunkBuffers (metadata-only stream)."
    )]
    StreamHasNoBuffers { stream_id: i64, chunk_index: i32 },

    /// Requested chunk index is negative or `>= num_chunks` (matching Java's message format).
    #[error("Requested chunk index beyond end {chunk_index} (numChunks={num_chunks})")]
    ChunkIndexOutOfBounds { chunk_index: i32, num_chunks: usize },

    /// Sub-range `offset` or `len` is negative or `offset >= chunk_length`.
    #[error(
        "Invalid chunk slice for chunk {chunk_index}: offset={offset}, len={len}, chunk_length={chunk_length}"
    )]
    InvalidSlice {
        chunk_index: i32,
        offset: i32,
        len: i32,
        chunk_length: u64,
    },

    /// Materializing a chunk slice would exceed the configured byte limit.
    #[error("Chunk slice size {length} exceeds maximum allowed bytes {max_bytes}")]
    SizeLimitExceeded { length: u64, max_bytes: usize },

    /// Caller's authenticated application ID does not match the stream's bound application ID.
    #[error(
        "Unauthorized chunk fetch for stream {stream_id}: expected app '{expected_app_id}', got {actual_app_id:?}"
    )]
    AuthFailed {
        stream_id: i64,
        expected_app_id: String,
        actual_app_id: Option<String>,
    },

    /// Remote HDFS/S3/OSS chunk read failed or encountered premature EOF.
    #[error("Failed reading remote chunk from '{path}': {message}")]
    RemoteRead { path: String, message: String },

    /// Invalid or missing remote client / file metadata configuration.
    #[error("Invalid chunk stream configuration: {0}")]
    InvalidConfig(String),

    /// Partition file metadata error (e.g. expected `ReduceFileMeta`).
    #[error(transparent)]
    FileMeta(#[from] FileMetaError),

    /// Underlying managed/chunk buffer error.
    #[error(transparent)]
    Buffer(BufferError),

    /// Underlying I/O error.
    #[error(transparent)]
    Io(#[from] io::Error),
}

impl From<BufferError> for ChunkStreamError {
    fn from(err: BufferError) -> Self {
        match err {
            BufferError::ChunkIndexOutOfBounds {
                chunk_index,
                num_chunks,
            } => Self::ChunkIndexOutOfBounds {
                chunk_index,
                num_chunks,
            },
            BufferError::InvalidSlice {
                chunk_index,
                offset,
                len,
                chunk_length,
            } => Self::InvalidSlice {
                chunk_index,
                offset,
                len,
                chunk_length,
            },
            BufferError::SizeLimitExceeded { length, max_bytes } => {
                Self::SizeLimitExceeded { length, max_bytes }
            }
            BufferError::FileMeta(e) => Self::FileMeta(e),
            BufferError::Io(e) => Self::Io(e),
            other => Self::Buffer(other),
        }
    }
}

impl From<ChunkStreamError> for CelebornError {
    fn from(err: ChunkStreamError) -> Self {
        match err {
            ChunkStreamError::Io(io_err) => CelebornError::Io(io_err),
            ChunkStreamError::AuthFailed { .. } => CelebornError::runtime(err.to_string()),
            ChunkStreamError::InvalidConfig(msg) => CelebornError::invalid_config(msg),
            other => CelebornError::celeborn_io(other.to_string()),
        }
    }
}

// ---------------------------------------------------------------------------
// Async-to-Sync Runtime Bridge for Remote Chunk Reads
// ---------------------------------------------------------------------------

fn shared_remote_runtime() -> Result<&'static tokio::runtime::Runtime, ChunkStreamError> {
    static REMOTE_RUNTIME: OnceLock<std::result::Result<tokio::runtime::Runtime, String>> =
        OnceLock::new();
    match REMOTE_RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("celeborn-chunk-remote-io")
            .enable_all()
            .build()
            .map_err(|e| e.to_string())
    }) {
        Ok(rt) => Ok(rt),
        Err(msg) => Err(ChunkStreamError::InvalidConfig(format!(
            "failed to initialize remote chunk fetch Tokio runtime: {msg}"
        ))),
    }
}

fn resolve_remote_runtime_handle(
    handle: Option<&tokio::runtime::Handle>,
) -> Result<tokio::runtime::Handle, ChunkStreamError> {
    if let Some(h) =
        handle.filter(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread)
    {
        return Ok(h.clone());
    }
    if let Ok(h) = tokio::runtime::Handle::try_current() {
        if h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread {
            return Ok(h);
        }
    }
    Ok(shared_remote_runtime()?.handle().clone())
}

fn block_on_remote<F, T>(
    handle: Option<&tokio::runtime::Handle>,
    fut: F,
) -> Result<T, ChunkStreamError>
where
    F: std::future::Future<Output = Result<T, ChunkStreamError>> + Send,
    T: Send,
{
    let target_handle = resolve_remote_runtime_handle(handle)?;
    let execute = move || target_handle.block_on(fut);

    if tokio::runtime::Handle::try_current().is_ok() {
        return thread::scope(|scope| {
            scope
                .spawn(execute)
                .join()
                .map_err(|_| ChunkStreamError::RemoteRead {
                    path: "<unknown>".to_string(),
                    message: "remote chunk fetch async bridge thread panicked".to_string(),
                })?
        });
    }

    execute()
}

// ---------------------------------------------------------------------------
// ChunkStorageKind & ChunkFetchTimeMetric
// ---------------------------------------------------------------------------

/// Backing storage tier of a registered chunk stream, used by `FetchHandler` to dispatch
/// per-storage metrics (`FETCH_LOCAL_CHUNK_*`, `FETCH_MEMORY_CHUNK_*`, etc.).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ChunkStorageKind {
    /// Local disk (`FileChunkBuffers` on HDD/SSD).
    LocalFile,
    /// In-memory (`MemoryChunkBuffers`).
    Memory,
    /// Remote HDFS (`RemoteChunkBuffers` backed by `hdfs-native`).
    Hdfs,
    /// Remote S3 (`RemoteChunkBuffers` backed by rustls ranged HTTP `GET`).
    S3,
    /// Remote OSS (`RemoteChunkBuffers` backed by S3-compatible ranged HTTP `GET`).
    Oss,
}

impl ChunkStorageKind {
    /// Converts a remote [`StorageType`] into its [`ChunkStorageKind`].
    #[inline]
    pub fn from_storage_type(storage_type: StorageType) -> Self {
        match storage_type {
            StorageType::Memory => Self::Memory,
            StorageType::Hdfs => Self::Hdfs,
            StorageType::S3 => Self::S3,
            StorageType::Oss => Self::Oss,
            StorageType::Hdd | StorageType::Ssd => Self::LocalFile,
        }
    }
}

/// Thread-safe fetch latency recorder attached to a [`StreamState`].
///
/// Supports both `StorageManager::get_fetch_time_metric`'s [`FetchTimeMetric`] (which updates
/// `DiskInfo::fetch_time_metrics` in place) and standalone `Arc<TimeWindow>` handles.
#[derive(Clone)]
pub enum ChunkFetchTimeMetric {
    /// Updates the backing disk's shared [`TimeWindow`] via [`FetchTimeMetric`].
    Disk(FetchTimeMetric),
    /// Updates a standalone shared [`TimeWindow`].
    TimeWindow(Arc<TimeWindow>),
}

impl ChunkFetchTimeMetric {
    /// Records a single chunk fetch latency observation in nanoseconds.
    #[inline]
    pub fn update(&self, delta_nanos: i64) {
        match self {
            Self::Disk(metric) => metric.update(delta_nanos),
            Self::TimeWindow(tw) => tw.update(delta_nanos),
        }
    }

    /// Returns a cloned snapshot of the underlying sliding [`TimeWindow`], if present.
    pub fn snapshot(&self) -> Option<TimeWindow> {
        match self {
            Self::Disk(metric) => metric.snapshot(),
            Self::TimeWindow(tw) => Some((**tw).clone()),
        }
    }
}

impl fmt::Debug for ChunkFetchTimeMetric {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Disk(metric) => f.debug_tuple("Disk").field(metric).finish(),
            Self::TimeWindow(tw) => f.debug_tuple("TimeWindow").field(tw).finish(),
        }
    }
}

impl From<FetchTimeMetric> for ChunkFetchTimeMetric {
    #[inline]
    fn from(metric: FetchTimeMetric) -> Self {
        Self::Disk(metric)
    }
}

impl From<Arc<TimeWindow>> for ChunkFetchTimeMetric {
    #[inline]
    fn from(tw: Arc<TimeWindow>) -> Self {
        Self::TimeWindow(tw)
    }
}

// ---------------------------------------------------------------------------
// RemoteChunkBuffers (HDFS / S3 / OSS) & Unified StreamChunkBuffers
// ---------------------------------------------------------------------------

/// Remote DFS (HDFS / S3 / OSS) chunk view backed by positional range reads over a
/// [`RemotePartitionFile`].
#[derive(Clone)]
pub struct RemoteChunkBuffers {
    offsets: ChunkOffsets,
    storage_type: StorageType,
    file: Arc<dyn RemotePartitionFile>,
    max_chunk_bytes: usize,
    runtime_handle: Option<tokio::runtime::Handle>,
}

impl fmt::Debug for RemoteChunkBuffers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteChunkBuffers")
            .field("path", &self.file.path())
            .field("file_length", &self.file.file_length())
            .field("storage_type", &self.storage_type)
            .field("num_chunks", &self.offsets.num_chunks())
            .field("max_chunk_bytes", &self.max_chunk_bytes)
            .finish()
    }
}

impl RemoteChunkBuffers {
    /// Constructs a [`RemoteChunkBuffers`] using [`DEFAULT_MAX_REMOTE_CHUNK_BYTES`].
    pub fn new(
        reduce_file_meta: &ReduceFileMeta,
        storage_type: StorageType,
        file: Arc<dyn RemotePartitionFile>,
    ) -> Self {
        Self::with_config(
            reduce_file_meta,
            storage_type,
            file,
            DEFAULT_MAX_REMOTE_CHUNK_BYTES,
            None,
        )
    }

    /// Constructs a [`RemoteChunkBuffers`] with explicit chunk byte limit and optional Tokio
    /// runtime handle for synchronous bridging.
    pub fn with_config(
        reduce_file_meta: &ReduceFileMeta,
        storage_type: StorageType,
        file: Arc<dyn RemotePartitionFile>,
        max_chunk_bytes: usize,
        runtime_handle: Option<tokio::runtime::Handle>,
    ) -> Self {
        Self {
            offsets: ChunkOffsets::from_reduce_file_meta(reduce_file_meta),
            storage_type,
            file,
            max_chunk_bytes,
            runtime_handle,
        }
    }

    /// Opens an HDFS reduce partition file and constructs [`RemoteChunkBuffers`] asynchronously.
    pub async fn from_hdfs_async(
        reduce_file_meta: &ReduceFileMeta,
        hdfs_client: &HdfsClient,
        path: &str,
        max_chunk_bytes: usize,
        runtime_handle: Option<tokio::runtime::Handle>,
    ) -> Result<Self, ChunkStreamError> {
        let file = HdfsPartitionFile::open(hdfs_client, path)
            .await
            .map_err(|err| ChunkStreamError::RemoteRead {
                path: path.to_string(),
                message: err.to_string(),
            })?;
        Ok(Self::with_config(
            reduce_file_meta,
            StorageType::Hdfs,
            Arc::new(file),
            max_chunk_bytes,
            runtime_handle,
        ))
    }

    /// Opens an S3 or OSS reduce partition object (via `HEAD`) and constructs
    /// [`RemoteChunkBuffers`] asynchronously.
    pub async fn from_s3_async(
        reduce_file_meta: &ReduceFileMeta,
        s3_client: S3Client,
        path: impl Into<String>,
        storage_type: StorageType,
        max_chunk_bytes: usize,
        runtime_handle: Option<tokio::runtime::Handle>,
    ) -> Result<Self, ChunkStreamError> {
        let path = path.into();
        let file = S3PartitionFile::open(s3_client, path.clone())
            .await
            .map_err(|err| ChunkStreamError::RemoteRead {
                path,
                message: err.to_string(),
            })?;
        Ok(Self::with_config(
            reduce_file_meta,
            storage_type,
            Arc::new(file),
            max_chunk_bytes,
            runtime_handle,
        ))
    }

    /// Constructs an S3/OSS [`RemoteChunkBuffers`] using a pre-known object byte length (skipping
    /// a `HEAD` round-trip).
    pub fn from_s3_with_length(
        reduce_file_meta: &ReduceFileMeta,
        s3_client: S3Client,
        path: impl Into<String>,
        file_length: u64,
        storage_type: StorageType,
        max_chunk_bytes: usize,
        runtime_handle: Option<tokio::runtime::Handle>,
    ) -> Self {
        let file = S3PartitionFile::with_length(s3_client, path, file_length);
        Self::with_config(
            reduce_file_meta,
            storage_type,
            Arc::new(file),
            max_chunk_bytes,
            runtime_handle,
        )
    }

    /// Opens a remote reduce partition file described by `file_info` (`HDFS`, `S3`, or `OSS`)
    /// using the matching client in `clients`.
    pub async fn from_disk_file_info_async(
        file_info: &DiskFileInfo,
        clients: &RemotePartitionClients,
        max_chunk_bytes: usize,
    ) -> Result<Self, ChunkStreamError> {
        let reduce_meta = file_info.reduce_file_meta()?;
        let data_path = file_info.dfs_path();

        if file_info.is_hdfs() {
            let client = clients.hdfs.as_ref().ok_or_else(|| {
                ChunkStreamError::InvalidConfig(format!(
                    "HDFS client is not configured for reduce partition file '{data_path}'"
                ))
            })?;
            Self::from_hdfs_async(
                &reduce_meta,
                client,
                data_path,
                max_chunk_bytes,
                clients.runtime_handle.clone(),
            )
            .await
        } else if file_info.is_s3() {
            let client = clients.s3.as_ref().ok_or_else(|| {
                ChunkStreamError::InvalidConfig(format!(
                    "S3 client is not configured for reduce partition file '{data_path}'"
                ))
            })?;
            Self::from_s3_async(
                &reduce_meta,
                (**client).clone(),
                data_path,
                StorageType::S3,
                max_chunk_bytes,
                clients.runtime_handle.clone(),
            )
            .await
        } else if file_info.is_oss() {
            let client = clients.oss.as_ref().ok_or_else(|| {
                ChunkStreamError::InvalidConfig(format!(
                    "OSS client is not configured for reduce partition file '{data_path}'"
                ))
            })?;
            Self::from_s3_async(
                &reduce_meta,
                (**client).clone(),
                data_path,
                StorageType::Oss,
                max_chunk_bytes,
                clients.runtime_handle.clone(),
            )
            .await
        } else {
            Err(ChunkStreamError::InvalidConfig(format!(
                "partition file '{data_path}' has non-DFS storage type {:?}",
                file_info.storage_type()
            )))
        }
    }

    /// Synchronous counterpart to [`Self::from_disk_file_info_async`].
    pub fn from_disk_file_info(
        file_info: &DiskFileInfo,
        clients: &RemotePartitionClients,
        max_chunk_bytes: usize,
    ) -> Result<Self, ChunkStreamError> {
        block_on_remote(
            clients.runtime_handle.as_ref(),
            Self::from_disk_file_info_async(file_info, clients, max_chunk_bytes),
        )
    }

    /// Returns the number of readable chunks.
    #[inline]
    pub fn num_chunks(&self) -> usize {
        self.offsets.num_chunks()
    }

    /// Returns the raw chunk boundary offsets.
    #[inline]
    pub fn offsets(&self) -> &[i64] {
        self.offsets.offsets()
    }

    /// Returns the remote [`StorageType`] (`Hdfs`, `S3`, or `Oss`).
    #[inline]
    pub fn storage_type(&self) -> StorageType {
        self.storage_type
    }

    /// Returns the corresponding [`ChunkStorageKind`].
    #[inline]
    pub fn storage_kind(&self) -> ChunkStorageKind {
        ChunkStorageKind::from_storage_type(self.storage_type)
    }

    /// Returns the remote file path or URI.
    #[inline]
    pub fn path(&self) -> &str {
        self.file.path()
    }

    /// Returns the total remote file byte length.
    #[inline]
    pub fn file_length(&self) -> u64 {
        self.file.file_length()
    }

    /// Returns the configured maximum byte size for a single chunk slice read.
    #[inline]
    pub fn max_chunk_bytes(&self) -> usize {
        self.max_chunk_bytes
    }

    /// Resolves `(absolute_offset, clamped_length)` for `(chunk_index, offset, len)`.
    #[inline]
    pub fn get_chunk_offset_length(
        &self,
        chunk_index: i32,
        offset: i32,
        len: i32,
    ) -> Result<(u64, u64), BufferError> {
        self.offsets
            .get_chunk_offset_length(chunk_index, offset, len)
    }

    /// Asynchronously reads `(chunk_index, offset, len)` from remote storage into a bounded
    /// [`ManagedBuffer`], avoiding extra copies when a single range read covers the full slice.
    pub async fn chunk_async(
        &self,
        chunk_index: i32,
        offset: i32,
        len: i32,
    ) -> Result<ManagedBuffer, ChunkStreamError> {
        let (abs_offset, slice_len) = self.get_chunk_offset_length(chunk_index, offset, len)?;
        if slice_len > self.max_chunk_bytes as u64 {
            return Err(ChunkStreamError::SizeLimitExceeded {
                length: slice_len,
                max_bytes: self.max_chunk_bytes,
            });
        }
        let end =
            abs_offset
                .checked_add(slice_len)
                .ok_or_else(|| ChunkStreamError::RemoteRead {
                    path: self.file.path().to_string(),
                    message: format!("range offset overflow ({abs_offset} + {slice_len})"),
                })?;
        let file_len = self.file.file_length();
        if end > file_len {
            return Err(ChunkStreamError::RemoteRead {
                path: self.file.path().to_string(),
                message: format!(
                    "requested range [{abs_offset}, {end}) exceeds remote file length {file_len}"
                ),
            });
        }
        if slice_len == 0 {
            return Ok(ManagedBuffer::empty());
        }

        let target_len =
            usize::try_from(slice_len).map_err(|_| ChunkStreamError::SizeLimitExceeded {
                length: slice_len,
                max_bytes: self.max_chunk_bytes,
            })?;

        let first = self
            .file
            .read_range(abs_offset, target_len)
            .await
            .map_err(|err| ChunkStreamError::RemoteRead {
                path: self.file.path().to_string(),
                message: err.to_string(),
            })?;

        if first.is_empty() {
            return Err(ChunkStreamError::RemoteRead {
                path: self.file.path().to_string(),
                message: format!(
                    "unexpected EOF at offset {abs_offset} with {target_len} bytes remaining"
                ),
            });
        }

        // Fast path: single range response satisfies the full slice with zero copy.
        if first.len() >= target_len {
            let bytes = if first.len() == target_len {
                first
            } else {
                first.slice(..target_len)
            };
            return Ok(ManagedBuffer::from_bytes(bytes));
        }

        // Short-read loop: assemble remaining bytes into a single exact-sized allocation.
        let mut combined = BytesMut::with_capacity(target_len);
        combined.extend_from_slice(&first);
        let mut cursor = abs_offset + first.len() as u64;
        let mut remaining = target_len - first.len();

        while remaining > 0 {
            let part = self
                .file
                .read_range(cursor, remaining)
                .await
                .map_err(|err| ChunkStreamError::RemoteRead {
                    path: self.file.path().to_string(),
                    message: err.to_string(),
                })?;
            if part.is_empty() {
                return Err(ChunkStreamError::RemoteRead {
                    path: self.file.path().to_string(),
                    message: format!(
                        "unexpected EOF at offset {cursor} with {remaining} bytes remaining"
                    ),
                });
            }
            let take = part.len().min(remaining);
            combined.extend_from_slice(&part[..take]);
            cursor =
                cursor
                    .checked_add(take as u64)
                    .ok_or_else(|| ChunkStreamError::RemoteRead {
                        path: self.file.path().to_string(),
                        message: "remote read cursor overflow".to_string(),
                    })?;
            remaining -= take;
        }

        Ok(ManagedBuffer::from_bytes(combined.freeze()))
    }

    /// Synchronously reads `(chunk_index, offset, len)` from remote storage, bridging cleanly
    /// across plain OS threads, multi-thread Tokio runtimes, and current-thread Tokio runtimes.
    pub fn chunk(
        &self,
        chunk_index: i32,
        offset: i32,
        len: i32,
    ) -> Result<ManagedBuffer, ChunkStreamError> {
        block_on_remote(
            self.runtime_handle.as_ref(),
            self.chunk_async(chunk_index, offset, len),
        )
    }
}

/// Unified chunk buffer provider covering local disk ([`FileChunkBuffers`]), in-memory
/// ([`MemoryChunkBuffers`]), and remote HDFS/S3/OSS ([`RemoteChunkBuffers`]) reduce partitions.
#[derive(Debug, Clone)]
pub enum StreamChunkBuffers {
    /// Local HDD/SSD chunk view producing bounded [`FileSegmentManagedBuffer`] slices.
    File(FileChunkBuffers),
    /// In-memory chunk view producing zero-copy [`ManagedBuffer`] slices.
    Memory(MemoryChunkBuffers),
    /// Remote HDFS/S3/OSS chunk view backed by positional range reads.
    Remote(RemoteChunkBuffers),
}

impl StreamChunkBuffers {
    /// Constructs [`StreamChunkBuffers`] from a local disk or memory [`FileInfo`].
    pub fn from_file_info(
        file_info: &FileInfo,
        conf: &TransportConf,
    ) -> Result<Self, ChunkStreamError> {
        let buffers = ChunkBuffers::from_file_info(file_info, conf)?;
        Ok(Self::from(buffers))
    }

    /// Constructs [`StreamChunkBuffers`] from any [`FileInfo`], opening remote HDFS/S3/OSS
    /// handles via `remote_clients` when `file_info` is a DFS [`DiskFileInfo`].
    pub async fn from_file_info_with_remote_async(
        file_info: &FileInfo,
        conf: &TransportConf,
        remote_clients: Option<&RemotePartitionClients>,
    ) -> Result<Self, ChunkStreamError> {
        match file_info {
            FileInfo::Memory(mem) => Ok(Self::Memory(MemoryChunkBuffers::from_memory_file_info(
                mem,
            )?)),
            FileInfo::Disk(disk) if disk.is_dfs() => {
                let clients = remote_clients.ok_or_else(|| {
                    ChunkStreamError::InvalidConfig(format!(
                        "remote storage clients are required to serve chunks for DFS file '{}'",
                        disk.dfs_path()
                    ))
                })?;
                let max_bytes = conf
                    .max_frame_size()
                    .unwrap_or(DEFAULT_MAX_REMOTE_CHUNK_BYTES)
                    .min(DEFAULT_MAX_REMOTE_CHUNK_BYTES);
                Ok(Self::Remote(
                    RemoteChunkBuffers::from_disk_file_info_async(disk, clients, max_bytes).await?,
                ))
            }
            FileInfo::Disk(disk) => Ok(Self::File(FileChunkBuffers::from_disk_file_info(
                disk, conf,
            )?)),
        }
    }

    /// Returns the number of readable chunks.
    #[inline]
    pub fn num_chunks(&self) -> usize {
        match self {
            Self::File(f) => f.num_chunks(),
            Self::Memory(m) => m.num_chunks(),
            Self::Remote(r) => r.num_chunks(),
        }
    }

    /// Returns the raw chunk boundary offsets.
    #[inline]
    pub fn offsets(&self) -> &[i64] {
        match self {
            Self::File(f) => f.offsets(),
            Self::Memory(m) => m.offsets(),
            Self::Remote(r) => r.offsets(),
        }
    }

    /// Returns the backing storage tier kind.
    #[inline]
    pub fn storage_kind(&self) -> ChunkStorageKind {
        match self {
            Self::File(_) => ChunkStorageKind::LocalFile,
            Self::Memory(_) => ChunkStorageKind::Memory,
            Self::Remote(r) => r.storage_kind(),
        }
    }

    /// Returns `true` if backed by local disk.
    #[inline]
    pub fn is_local_file(&self) -> bool {
        matches!(self, Self::File(_))
    }

    /// Returns `true` if backed by RAM.
    #[inline]
    pub fn is_memory(&self) -> bool {
        matches!(self, Self::Memory(_))
    }

    /// Returns `true` if backed by HDFS, S3, or OSS.
    #[inline]
    pub fn is_remote(&self) -> bool {
        matches!(self, Self::Remote(_))
    }

    /// Resolves `(absolute_offset, clamped_length)` for `(chunk_index, offset, len)`.
    #[inline]
    pub fn get_chunk_offset_length(
        &self,
        chunk_index: i32,
        offset: i32,
        len: i32,
    ) -> Result<(u64, u64), BufferError> {
        match self {
            Self::File(f) => f.get_chunk_offset_length(chunk_index, offset, len),
            Self::Memory(m) => m.get_chunk_offset_length(chunk_index, offset, len),
            Self::Remote(r) => r.get_chunk_offset_length(chunk_index, offset, len),
        }
    }

    /// Synchronously resolves a chunk or sub-range slice into a [`ManagedBuffer`].
    pub fn chunk(
        &self,
        chunk_index: i32,
        offset: i32,
        len: i32,
    ) -> Result<ManagedBuffer, ChunkStreamError> {
        match self {
            Self::File(f) => Ok(f.chunk(chunk_index, offset, len)?),
            Self::Memory(m) => Ok(m.chunk(chunk_index, offset, len)?),
            Self::Remote(r) => r.chunk(chunk_index, offset, len),
        }
    }

    /// Asynchronously resolves a chunk or sub-range slice into a [`ManagedBuffer`].
    ///
    /// Returns immediately without blocking for local disk and memory buffers, and performs a
    /// native async range read for HDFS/S3/OSS buffers.
    pub async fn chunk_async(
        &self,
        chunk_index: i32,
        offset: i32,
        len: i32,
    ) -> Result<ManagedBuffer, ChunkStreamError> {
        match self {
            Self::File(f) => Ok(f.chunk(chunk_index, offset, len)?),
            Self::Memory(m) => Ok(m.chunk(chunk_index, offset, len)?),
            Self::Remote(r) => r.chunk_async(chunk_index, offset, len).await,
        }
    }
}

impl From<ChunkBuffers> for StreamChunkBuffers {
    #[inline]
    fn from(buffers: ChunkBuffers) -> Self {
        match buffers {
            ChunkBuffers::File(f) => Self::File(f),
            ChunkBuffers::Memory(m) => Self::Memory(m),
        }
    }
}

impl From<FileChunkBuffers> for StreamChunkBuffers {
    #[inline]
    fn from(buffers: FileChunkBuffers) -> Self {
        Self::File(buffers)
    }
}

impl From<MemoryChunkBuffers> for StreamChunkBuffers {
    #[inline]
    fn from(buffers: MemoryChunkBuffers) -> Self {
        Self::Memory(buffers)
    }
}

impl From<RemoteChunkBuffers> for StreamChunkBuffers {
    #[inline]
    fn from(buffers: RemoteChunkBuffers) -> Self {
        Self::Remote(buffers)
    }
}

// ---------------------------------------------------------------------------
// StreamState & Registration Options
// ---------------------------------------------------------------------------

/// Options for registering a chunk stream with [`ChunkStreamManager::register_stream_with_options`].
#[derive(Debug, Clone)]
pub struct RegisterStreamOptions {
    /// Explicit stream ID; when `None`, allocated monotonically via `next_stream_id()`.
    pub stream_id: Option<i64>,
    /// Shuffle identifier (`<appId>-<shuffleId>`).
    pub shuffle_key: String,
    /// Partition file name within the shuffle.
    pub file_name: String,
    /// Optional chunk buffer provider (`None` for `readLocalShuffle` or client-direct DFS reads).
    pub buffers: Option<StreamChunkBuffers>,
    /// Optional disk fetch latency sliding window metric.
    pub fetch_time_metric: Option<ChunkFetchTimeMetric>,
    /// Optional authenticated application ID required to fetch from this stream.
    pub app_id: Option<String>,
    /// Optional owning connection ID. When set, disconnecting that connection removes this stream.
    /// Leave `None` for standard Celeborn reduce streams that may be reused across reconnections.
    pub connection_id: Option<ConnectionId>,
}

impl RegisterStreamOptions {
    /// Creates base registration options for `(shuffle_key, file_name)`.
    pub fn new(shuffle_key: impl Into<String>, file_name: impl Into<String>) -> Self {
        Self {
            stream_id: None,
            shuffle_key: shuffle_key.into(),
            file_name: file_name.into(),
            buffers: None,
            fetch_time_metric: None,
            app_id: None,
            connection_id: None,
        }
    }

    /// Sets an explicit pre-allocated `stream_id`.
    #[inline]
    pub fn with_stream_id(mut self, stream_id: i64) -> Self {
        self.stream_id = Some(stream_id);
        self
    }

    /// Attaches [`StreamChunkBuffers`].
    #[inline]
    pub fn with_buffers(mut self, buffers: impl Into<StreamChunkBuffers>) -> Self {
        self.buffers = Some(buffers.into());
        self
    }

    /// Attaches an optional [`ChunkFetchTimeMetric`].
    #[inline]
    pub fn with_fetch_time_metric(mut self, metric: Option<ChunkFetchTimeMetric>) -> Self {
        self.fetch_time_metric = metric;
        self
    }

    /// Restricts chunk fetches on this stream to callers authenticated as `app_id`.
    #[inline]
    pub fn with_app_id(mut self, app_id: impl Into<String>) -> Self {
        self.app_id = Some(app_id.into());
        self
    }

    /// Binds this stream's lifetime to `connection_id` so it is torn down on disconnect.
    #[inline]
    pub fn with_connection_id(mut self, connection_id: ConnectionId) -> Self {
        self.connection_id = Some(connection_id);
        self
    }
}

/// State of a single registered reduce-partition chunk stream.
///
/// Mirrors `ChunkStreamManager.StreamState`.
#[derive(Debug)]
pub struct StreamState {
    pub stream_id: i64,
    pub buffers: Option<StreamChunkBuffers>,
    pub shuffle_key: String,
    pub file_name: String,
    pub fetch_time_metric: Option<ChunkFetchTimeMetric>,
    pub app_id: Option<String>,
    pub connection_id: Option<ConnectionId>,
    /// Bit 63 = removed sentinel (`IN_FLIGHT_REMOVED_BIT`), bits 0..63 = in-flight chunk count.
    in_flight: AtomicU64,
}

impl StreamState {
    fn new(
        stream_id: i64,
        shuffle_key: String,
        buffers: Option<StreamChunkBuffers>,
        file_name: String,
        fetch_time_metric: Option<ChunkFetchTimeMetric>,
        app_id: Option<String>,
        connection_id: Option<ConnectionId>,
    ) -> Self {
        Self {
            stream_id,
            buffers,
            shuffle_key,
            file_name,
            fetch_time_metric,
            app_id,
            connection_id,
            in_flight: AtomicU64::new(0),
        }
    }

    /// Returns the registered stream ID.
    #[inline]
    pub fn stream_id(&self) -> i64 {
        self.stream_id
    }

    /// Returns the shuffle key (`<appId>-<shuffleId>`).
    #[inline]
    pub fn shuffle_key(&self) -> &str {
        &self.shuffle_key
    }

    /// Returns the partition file name.
    #[inline]
    pub fn file_name(&self) -> &str {
        &self.file_name
    }

    /// Borrows the registered [`StreamChunkBuffers`], if present.
    #[inline]
    pub fn buffers(&self) -> Option<&StreamChunkBuffers> {
        self.buffers.as_ref()
    }

    /// Returns the number of chunks served by this stream (`0` for metadata-only streams).
    #[inline]
    pub fn num_chunks(&self) -> usize {
        self.buffers
            .as_ref()
            .map_or(0, StreamChunkBuffers::num_chunks)
    }

    /// Returns the backing storage tier kind, or `None` for metadata-only streams.
    #[inline]
    pub fn storage_kind(&self) -> Option<ChunkStorageKind> {
        self.buffers.as_ref().map(StreamChunkBuffers::storage_kind)
    }

    /// Borrows the attached [`ChunkFetchTimeMetric`], if present.
    #[inline]
    pub fn fetch_time_metric(&self) -> Option<&ChunkFetchTimeMetric> {
        self.fetch_time_metric.as_ref()
    }

    /// Returns the required authenticated application ID, if set.
    #[inline]
    pub fn app_id(&self) -> Option<&str> {
        self.app_id.as_deref()
    }

    /// Returns the bound owning connection ID, if any.
    #[inline]
    pub fn connection_id(&self) -> Option<ConnectionId> {
        self.connection_id
    }

    /// Returns the number of chunks currently in flight on this stream.
    #[inline]
    pub fn chunks_being_transferred(&self) -> i64 {
        (self.in_flight.load(Ordering::Acquire) & IN_FLIGHT_COUNT_MASK) as i64
    }

    /// Returns `true` if this stream has already been removed from [`ChunkStreamManager`].
    #[inline]
    pub fn is_removed(&self) -> bool {
        (self.in_flight.load(Ordering::Acquire) & IN_FLIGHT_REMOVED_BIT) != 0
    }

    /// Synchronously fetches the chunk slice described by `slice` directly from this stream state.
    #[inline]
    pub fn get_chunk_slice(
        &self,
        slice: &StreamChunkSlice,
    ) -> Result<ManagedBuffer, ChunkStreamError> {
        let buffers = self
            .buffers
            .as_ref()
            .ok_or(ChunkStreamError::StreamHasNoBuffers {
                stream_id: slice.stream_id,
                chunk_index: slice.chunk_index,
            })?;
        ChunkStreamManager::validate_chunk_index(buffers, slice.chunk_index)?;
        buffers.chunk(slice.chunk_index, slice.offset, slice.len)
    }

    /// Asynchronously fetches the chunk slice described by `slice` directly from this stream state.
    #[inline]
    pub async fn get_chunk_slice_async(
        &self,
        slice: &StreamChunkSlice,
    ) -> Result<ManagedBuffer, ChunkStreamError> {
        let buffers = self
            .buffers
            .as_ref()
            .ok_or(ChunkStreamError::StreamHasNoBuffers {
                stream_id: slice.stream_id,
                chunk_index: slice.chunk_index,
            })?;
        ChunkStreamManager::validate_chunk_index(buffers, slice.chunk_index)?;
        buffers
            .chunk_async(slice.chunk_index, slice.offset, slice.len)
            .await
    }

    /// Builds a legacy [`StreamHandle`] wire frame descriptor for this stream.
    #[inline]
    pub fn to_stream_handle(&self) -> StreamHandle {
        let num_chunks = i32::try_from(self.num_chunks()).unwrap_or(i32::MAX);
        StreamHandle::new(self.stream_id, num_chunks)
    }

    /// Builds a protobuf [`PbStreamHandler`] wire message for this stream.
    pub fn to_pb_stream_handler(
        &self,
        include_chunk_offsets: bool,
        full_path: Option<String>,
    ) -> PbStreamHandler {
        let num_chunks = i32::try_from(self.num_chunks()).unwrap_or(i32::MAX);
        let chunk_offsets = if include_chunk_offsets {
            self.buffers
                .as_ref()
                .map(|b| b.offsets().to_vec())
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        PbStreamHandler {
            stream_id: self.stream_id,
            num_chunks,
            chunk_offsets,
            full_path: full_path.unwrap_or_default(),
        }
    }

    /// Atomically marks this stream as removed and returns its retired in-flight chunk count.
    /// Calling this more than once returns `0` on subsequent invocations.
    fn retire_in_flight(&self) -> u64 {
        let mut cur = self.in_flight.load(Ordering::Acquire);
        loop {
            if (cur & IN_FLIGHT_REMOVED_BIT) != 0 {
                return 0;
            }
            match self.in_flight.compare_exchange_weak(
                cur,
                IN_FLIGHT_REMOVED_BIT,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return cur & IN_FLIGHT_COUNT_MASK,
                Err(actual) => cur = actual,
            }
        }
    }

    /// Atomically increments the stream's in-flight chunk count if the stream is still active.
    fn try_increment_in_flight(&self) -> bool {
        let mut cur = self.in_flight.load(Ordering::Acquire);
        loop {
            if (cur & IN_FLIGHT_REMOVED_BIT) != 0 {
                return false;
            }
            let count = cur & IN_FLIGHT_COUNT_MASK;
            let Some(next) = count.checked_add(1) else {
                return false;
            };
            if (next & IN_FLIGHT_REMOVED_BIT) != 0 {
                return false;
            }
            match self.in_flight.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(actual) => cur = actual,
            }
        }
    }

    /// Atomically decrements the stream's in-flight chunk count by up to `delta`, returning the
    /// actual amount decremented (`0` if the stream was already removed or its count was `0`).
    fn try_decrement_in_flight(&self, delta: u64) -> u64 {
        if delta == 0 {
            return 0;
        }
        let mut cur = self.in_flight.load(Ordering::Acquire);
        loop {
            if (cur & IN_FLIGHT_REMOVED_BIT) != 0 {
                return 0;
            }
            let count = cur & IN_FLIGHT_COUNT_MASK;
            if count == 0 {
                return 0;
            }
            let dec = count.min(delta);
            let next = count - dec;
            match self.in_flight.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return dec,
                Err(actual) => cur = actual,
            }
        }
    }
}

// ---------------------------------------------------------------------------
// RAII In-Flight Chunk Guard
// ---------------------------------------------------------------------------

/// RAII guard tracking a single in-flight chunk transfer on [`ChunkStreamManager`].
///
/// Dropping this guard automatically notifies [`ChunkStreamManager`] that the chunk transfer
/// completed (or was cancelled), guaranteeing no in-flight counter leaks on error or task
/// cancellation and preventing double-decrements if `connection_terminated` already reclaimed it.
#[derive(Debug)]
pub struct InFlightChunkGuard {
    manager: Arc<ChunkStreamManager>,
    stream_id: i64,
    connection_id: Option<ConnectionId>,
    finished: bool,
}

impl InFlightChunkGuard {
    /// Returns the stream ID associated with this in-flight transfer.
    #[inline]
    pub fn stream_id(&self) -> i64 {
        self.stream_id
    }

    /// Returns the connection ID associated with this in-flight transfer, if any.
    #[inline]
    pub fn connection_id(&self) -> Option<ConnectionId> {
        self.connection_id
    }

    /// Explicitly marks the chunk transfer as complete, consuming this guard.
    #[inline]
    pub fn finish(mut self) {
        self.complete_once();
    }

    fn complete_once(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        match self.connection_id {
            Some(conn_id) => self
                .manager
                .chunk_sent_on_connection(self.stream_id, conn_id),
            None => self.manager.chunk_sent(self.stream_id),
        }
    }
}

impl Drop for InFlightChunkGuard {
    fn drop(&mut self) {
        self.complete_once();
    }
}

// ---------------------------------------------------------------------------
// ChunkStreamManager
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

/// Manages registered reduce-partition chunk streams, stream handle IDs, chunk/sub-range lookups
/// across memory/local/HDFS/S3/OSS storage, in-flight chunk tracking, shuffle-expiry cleanup,
/// and connection teardown.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.storage.ChunkStreamManager`.
pub struct ChunkStreamManager {
    next_stream_id: AtomicI64,
    /// `streamId -> StreamState`
    streams: DashMap<i64, Arc<StreamState>>,
    /// `shuffleKey -> Set<streamId>`
    shuffle_stream_ids: DashMap<String, HashSet<i64>>,
    /// `connectionId -> Set<streamId>` for connection-scoped streams torn down on disconnect.
    connection_stream_ids: DashMap<ConnectionId, HashSet<i64>>,
    /// `connectionId -> (streamId -> in-flight chunk count)` for connection-attributed transfers.
    connection_in_flight: DashMap<ConnectionId, HashMap<i64, u64>>,
    /// O(1) lock-free aggregate count of chunks currently in flight across all active streams.
    total_chunks_being_transferred: AtomicI64,
}

impl fmt::Debug for ChunkStreamManager {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ChunkStreamManager")
            .field("active_streams", &self.streams.len())
            .field("active_shuffles", &self.shuffle_stream_ids.len())
            .field("active_connections", &self.connection_stream_ids.len())
            .field("chunks_being_transferred", &self.chunks_being_transferred())
            .finish()
    }
}

impl Default for ChunkStreamManager {
    fn default() -> Self {
        Self::new()
    }
}

impl ChunkStreamManager {
    /// Creates a new [`ChunkStreamManager`] starting at a randomized initial stream ID
    /// (`[0, i32::MAX) * 1000`), matching Java `new ChunkStreamManager()`.
    pub fn new() -> Self {
        Self::with_initial_stream_id(random_initial_stream_id())
    }

    /// Creates a new [`ChunkStreamManager`] starting at an explicit `initial_stream_id`
    /// (useful for deterministic unit tests).
    pub fn with_initial_stream_id(initial_stream_id: i64) -> Self {
        Self {
            next_stream_id: AtomicI64::new(initial_stream_id),
            streams: DashMap::new(),
            shuffle_stream_ids: DashMap::new(),
            connection_stream_ids: DashMap::new(),
            connection_in_flight: DashMap::new(),
            total_chunks_being_transferred: AtomicI64::new(0),
        }
    }

    // --- Stream ID & Wire Handle Helpers ---

    /// Allocates and returns the next unique stream ID (`ChunkStreamManager.nextStreamId()`).
    #[inline]
    pub fn next_stream_id(&self) -> i64 {
        self.next_stream_id.fetch_add(1, Ordering::Relaxed)
    }

    /// Builds a legacy wire [`StreamHandle`] for `(stream_id, num_chunks)`.
    #[inline]
    pub fn make_stream_handle(stream_id: i64, num_chunks: i32) -> StreamHandle {
        StreamHandle::new(stream_id, num_chunks)
    }

    /// Builds a protobuf [`PbStreamHandler`] matching `FetchHandler.makeStreamHandler`.
    pub fn make_pb_stream_handler(
        stream_id: i64,
        num_chunks: i32,
        chunk_offsets: Option<Vec<i64>>,
        full_path: Option<String>,
    ) -> PbStreamHandler {
        PbStreamHandler {
            stream_id,
            num_chunks,
            chunk_offsets: chunk_offsets.unwrap_or_default(),
            full_path: full_path.unwrap_or_default(),
        }
    }

    // --- Stream Registration ---

    /// Registers a metadata-only stream (without `ChunkBuffers`) for `readLocalShuffle` or
    /// client-direct HDFS/S3/OSS reads so it can be closed via `BufferStreamEnd` or cleaned up
    /// on shuffle expiry.
    ///
    /// Mirrors `ChunkStreamManager.registerStream(long streamId, String shuffleKey, String fileName)`.
    pub fn register_stream_metadata(
        &self,
        stream_id: i64,
        shuffle_key: impl Into<String>,
        file_name: impl Into<String>,
    ) -> i64 {
        self.register_stream_with_id(stream_id, shuffle_key, None, file_name, None)
    }

    /// Allocates a stream ID and registers a chunk-serving stream.
    ///
    /// Mirrors `ChunkStreamManager.registerStream(String, ChunkBuffers, String, TimeWindow)`.
    pub fn register_stream(
        &self,
        shuffle_key: impl Into<String>,
        buffers: impl Into<StreamChunkBuffers>,
        file_name: impl Into<String>,
        fetch_time_metric: Option<ChunkFetchTimeMetric>,
    ) -> i64 {
        let stream_id = self.next_stream_id();
        self.register_stream_with_id(
            stream_id,
            shuffle_key,
            Some(buffers.into()),
            file_name,
            fetch_time_metric,
        )
    }

    /// Registers a stream under an explicit pre-allocated `stream_id`.
    ///
    /// Mirrors `ChunkStreamManager.registerStream(long, String, ChunkBuffers, String, TimeWindow)`.
    pub fn register_stream_with_id(
        &self,
        stream_id: i64,
        shuffle_key: impl Into<String>,
        buffers: Option<StreamChunkBuffers>,
        file_name: impl Into<String>,
        fetch_time_metric: Option<ChunkFetchTimeMetric>,
    ) -> i64 {
        let mut opts = RegisterStreamOptions::new(shuffle_key, file_name)
            .with_stream_id(stream_id)
            .with_fetch_time_metric(fetch_time_metric);
        opts.buffers = buffers;
        self.register_stream_with_options(opts)
    }

    /// Registers a stream whose lifetime is bound to `connection_id` so disconnecting that
    /// connection automatically tears down the stream and releases its buffers.
    pub fn register_connection_stream(
        &self,
        connection_id: ConnectionId,
        shuffle_key: impl Into<String>,
        buffers: Option<StreamChunkBuffers>,
        file_name: impl Into<String>,
        fetch_time_metric: Option<ChunkFetchTimeMetric>,
    ) -> i64 {
        let mut opts = RegisterStreamOptions::new(shuffle_key, file_name)
            .with_connection_id(connection_id)
            .with_fetch_time_metric(fetch_time_metric);
        opts.buffers = buffers;
        self.register_stream_with_options(opts)
    }

    /// Registers a stream using full [`RegisterStreamOptions`] (explicit or auto stream ID,
    /// optional chunk buffers, fetch time metric, app ID authorization, and optional owning
    /// connection ID).
    pub fn register_stream_with_options(&self, options: RegisterStreamOptions) -> i64 {
        let stream_id = options.stream_id.unwrap_or_else(|| self.next_stream_id());
        let shuffle_key = options.shuffle_key;
        let connection_id = options.connection_id;

        // If the same stream_id was previously registered, retire its old state cleanly first.
        if self.streams.contains_key(&stream_id) {
            let _ = self.remove_stream_state(stream_id);
        }

        let state = Arc::new(StreamState::new(
            stream_id,
            shuffle_key.clone(),
            options.buffers,
            options.file_name,
            options.fetch_time_metric,
            options.app_id,
            connection_id,
        ));

        // Insert into `streams` first (matching Java) so concurrent shuffle/connection cleanup
        // that observes `stream_id` in secondary indexes will also find and remove it in `streams`.
        self.streams.insert(stream_id, state);
        self.shuffle_stream_ids
            .entry(shuffle_key)
            .or_default()
            .insert(stream_id);
        if let Some(conn_id) = connection_id {
            self.connection_stream_ids
                .entry(conn_id)
                .or_default()
                .insert(stream_id);
        }

        stream_id
    }

    // --- Authorization ---

    /// Verifies that `client_app_id` is allowed to fetch from `stream_id`.
    ///
    /// If the stream was registered with `app_id = Some(expected)`, only callers authenticated
    /// with `Some(expected)` are permitted. Streams without a bound `app_id` allow all callers.
    pub fn check_authorized(
        &self,
        stream_id: i64,
        client_app_id: Option<&str>,
    ) -> Result<(), ChunkStreamError> {
        let state = self
            .streams
            .get(&stream_id)
            .ok_or(ChunkStreamError::StreamNotRegistered {
                stream_id,
                chunk_index: 0,
            })?;
        Self::check_state_authorized(&state, client_app_id)
    }

    fn check_state_authorized(
        state: &StreamState,
        client_app_id: Option<&str>,
    ) -> Result<(), ChunkStreamError> {
        if let Some(ref expected) = state.app_id {
            if client_app_id != Some(expected.as_str()) {
                return Err(ChunkStreamError::AuthFailed {
                    stream_id: state.stream_id,
                    expected_app_id: expected.clone(),
                    actual_app_id: client_app_id.map(str::to_owned),
                });
            }
        }
        Ok(())
    }

    // --- Chunk & Sub-Range Lookup ---

    /// Synchronously fetches a chunk or sub-range `(chunk_index, offset, len)` for `stream_id`.
    ///
    /// Mirrors `ChunkStreamManager.getChunk(long streamId, int chunkIndex, int offset, int len)`.
    pub fn get_chunk(
        &self,
        stream_id: i64,
        chunk_index: i32,
        offset: i32,
        len: i32,
    ) -> Result<ManagedBuffer, ChunkStreamError> {
        let state = self.resolve_chunk_stream(stream_id, chunk_index)?;
        let buffers = state
            .buffers
            .as_ref()
            .ok_or(ChunkStreamError::StreamHasNoBuffers {
                stream_id,
                chunk_index,
            })?;
        Self::validate_chunk_index(buffers, chunk_index)?;
        buffers.chunk(chunk_index, offset, len)
    }

    /// Asynchronously fetches a chunk or sub-range `(chunk_index, offset, len)` for `stream_id`.
    ///
    /// Zero-blocking for memory and local disk streams; performs native async range reads for
    /// HDFS/S3/OSS streams.
    pub async fn get_chunk_async(
        &self,
        stream_id: i64,
        chunk_index: i32,
        offset: i32,
        len: i32,
    ) -> Result<ManagedBuffer, ChunkStreamError> {
        let state = self.resolve_chunk_stream(stream_id, chunk_index)?;
        let buffers = state
            .buffers
            .as_ref()
            .ok_or(ChunkStreamError::StreamHasNoBuffers {
                stream_id,
                chunk_index,
            })?;
        Self::validate_chunk_index(buffers, chunk_index)?;
        buffers.chunk_async(chunk_index, offset, len).await
    }

    /// Synchronously fetches the chunk slice described by a wire [`StreamChunkSlice`].
    #[inline]
    pub fn get_chunk_slice(
        &self,
        slice: &StreamChunkSlice,
    ) -> Result<ManagedBuffer, ChunkStreamError> {
        self.get_chunk(slice.stream_id, slice.chunk_index, slice.offset, slice.len)
    }

    /// Asynchronously fetches the chunk slice described by a wire [`StreamChunkSlice`].
    #[inline]
    pub async fn get_chunk_slice_async(
        &self,
        slice: &StreamChunkSlice,
    ) -> Result<ManagedBuffer, ChunkStreamError> {
        self.get_chunk_async(slice.stream_id, slice.chunk_index, slice.offset, slice.len)
            .await
    }

    /// Synchronously fetches `(chunk_index, offset, len)` after verifying `client_app_id`.
    pub fn get_chunk_authorized(
        &self,
        stream_id: i64,
        chunk_index: i32,
        offset: i32,
        len: i32,
        client_app_id: Option<&str>,
    ) -> Result<ManagedBuffer, ChunkStreamError> {
        let state = self.resolve_chunk_stream(stream_id, chunk_index)?;
        Self::check_state_authorized(&state, client_app_id)?;
        let buffers = state
            .buffers
            .as_ref()
            .ok_or(ChunkStreamError::StreamHasNoBuffers {
                stream_id,
                chunk_index,
            })?;
        Self::validate_chunk_index(buffers, chunk_index)?;
        buffers.chunk(chunk_index, offset, len)
    }

    /// Asynchronously fetches `(chunk_index, offset, len)` after verifying `client_app_id`.
    pub async fn get_chunk_authorized_async(
        &self,
        stream_id: i64,
        chunk_index: i32,
        offset: i32,
        len: i32,
        client_app_id: Option<&str>,
    ) -> Result<ManagedBuffer, ChunkStreamError> {
        let state = self.resolve_chunk_stream(stream_id, chunk_index)?;
        Self::check_state_authorized(&state, client_app_id)?;
        let buffers = state
            .buffers
            .as_ref()
            .ok_or(ChunkStreamError::StreamHasNoBuffers {
                stream_id,
                chunk_index,
            })?;
        Self::validate_chunk_index(buffers, chunk_index)?;
        buffers.chunk_async(chunk_index, offset, len).await
    }

    fn resolve_chunk_stream(
        &self,
        stream_id: i64,
        chunk_index: i32,
    ) -> Result<Arc<StreamState>, ChunkStreamError> {
        self.streams
            .get(&stream_id)
            .map(|entry| Arc::clone(entry.value()))
            .ok_or(ChunkStreamError::StreamNotRegistered {
                stream_id,
                chunk_index,
            })
    }

    #[inline]
    fn validate_chunk_index(
        buffers: &StreamChunkBuffers,
        chunk_index: i32,
    ) -> Result<(), ChunkStreamError> {
        let num_chunks = buffers.num_chunks();
        if chunk_index < 0 || (chunk_index as usize) >= num_chunks {
            return Err(ChunkStreamError::ChunkIndexOutOfBounds {
                chunk_index,
                num_chunks,
            });
        }
        Ok(())
    }

    // --- Fetch Time Metric ---

    /// Returns the [`ChunkFetchTimeMetric`] registered for `stream_id`, if any.
    ///
    /// Mirrors `ChunkStreamManager.getFetchTimeMetric(long streamId)`.
    pub fn get_fetch_time_metric(&self, stream_id: i64) -> Option<ChunkFetchTimeMetric> {
        self.streams
            .get(&stream_id)
            .and_then(|s| s.fetch_time_metric.clone())
    }

    // --- In-Flight Chunk Tracking ---

    /// Marks one chunk as currently being transferred for `stream_id`.
    ///
    /// Mirrors `ChunkStreamManager.chunkBeingSent(long streamId)`.
    pub fn chunk_being_sent(&self, stream_id: i64) {
        let _ = self.try_increment_in_flight(stream_id);
    }

    /// Marks one chunk as finished transferring for `stream_id`.
    ///
    /// Mirrors `ChunkStreamManager.chunkSent(long streamId)`.
    pub fn chunk_sent(&self, stream_id: i64) {
        let _ = self.try_decrement_in_flight(stream_id, 1);
    }

    /// Marks one chunk as being transferred for `stream_id` over `connection_id`, enabling
    /// automatic reclamation if `connection_terminated(connection_id)` fires before completion.
    pub fn chunk_being_sent_on_connection(&self, stream_id: i64, connection_id: ConnectionId) {
        if self.try_increment_in_flight(stream_id) {
            *self
                .connection_in_flight
                .entry(connection_id)
                .or_default()
                .entry(stream_id)
                .or_insert(0) += 1;
        }
    }

    /// Marks one connection-attributed chunk transfer as complete for `(stream_id, connection_id)`.
    ///
    /// If `connection_terminated(connection_id)` has already reclaimed the transfer, this is a
    /// safe no-op and never double-decrements the stream or global counter.
    pub fn chunk_sent_on_connection(&self, stream_id: i64, connection_id: ConnectionId) {
        let decremented = {
            if let Some(mut conn_map) = self.connection_in_flight.get_mut(&connection_id) {
                let mut hit = false;
                if let Some(count) = conn_map.get_mut(&stream_id) {
                    if *count > 0 {
                        *count -= 1;
                        hit = true;
                        if *count == 0 {
                            conn_map.remove(&stream_id);
                        }
                    }
                }
                let is_empty = conn_map.is_empty();
                drop(conn_map);
                if is_empty {
                    self.connection_in_flight
                        .remove_if(&connection_id, |_, m| m.is_empty());
                }
                hit
            } else {
                false
            }
        };

        if decremented {
            let _ = self.try_decrement_in_flight(stream_id, 1);
        }
    }

    /// Begins tracking an in-flight chunk transfer for `stream_id` and returns an RAII
    /// [`InFlightChunkGuard`] that decrements the counter on drop.
    ///
    /// Returns `None` if `stream_id` is not currently registered.
    pub fn start_chunk_transfer(self: &Arc<Self>, stream_id: i64) -> Option<InFlightChunkGuard> {
        if self.try_increment_in_flight(stream_id) {
            Some(InFlightChunkGuard {
                manager: Arc::clone(self),
                stream_id,
                connection_id: None,
                finished: false,
            })
        } else {
            None
        }
    }

    /// Begins tracking a connection-attributed in-flight chunk transfer for
    /// `(stream_id, connection_id)` and returns an RAII [`InFlightChunkGuard`].
    ///
    /// Returns `None` if `stream_id` is not currently registered.
    pub fn start_chunk_transfer_on_connection(
        self: &Arc<Self>,
        stream_id: i64,
        connection_id: ConnectionId,
    ) -> Option<InFlightChunkGuard> {
        if self.try_increment_in_flight(stream_id) {
            *self
                .connection_in_flight
                .entry(connection_id)
                .or_default()
                .entry(stream_id)
                .or_insert(0) += 1;
            Some(InFlightChunkGuard {
                manager: Arc::clone(self),
                stream_id,
                connection_id: Some(connection_id),
                finished: false,
            })
        } else {
            None
        }
    }

    /// Starts a connection-attributed chunk transfer using an already-resolved [`StreamState`],
    /// avoiding a redundant stream table lookup on the chunk fetch hot path.
    pub fn start_chunk_transfer_for_state(
        self: &Arc<Self>,
        state: &StreamState,
        connection_id: ConnectionId,
    ) -> Option<InFlightChunkGuard> {
        if self.try_increment_in_flight_for_state(state) {
            let stream_id = state.stream_id();
            *self
                .connection_in_flight
                .entry(connection_id)
                .or_default()
                .entry(stream_id)
                .or_insert(0) += 1;
            Some(InFlightChunkGuard {
                manager: Arc::clone(self),
                stream_id,
                connection_id: Some(connection_id),
                finished: false,
            })
        } else {
            None
        }
    }

    /// Returns the total number of chunks currently being transferred across all active streams
    /// in O(1) time.
    ///
    /// Mirrors `ChunkStreamManager.chunksBeingTransferred()`.
    #[inline]
    pub fn chunks_being_transferred(&self) -> i64 {
        self.total_chunks_being_transferred
            .load(Ordering::Acquire)
            .max(0)
    }

    /// Returns the number of chunks currently being transferred for `stream_id` (`0` if absent).
    pub fn stream_chunks_being_transferred(&self, stream_id: i64) -> i64 {
        self.streams
            .get(&stream_id)
            .map_or(0, |state| state.chunks_being_transferred())
    }

    /// Checks whether the current in-flight chunk count strictly exceeds `max_threshold`,
    /// returning `Some(current)` when overloaded (matching `FetchHandler.scala`'s
    /// `if (chunksBeingTransferred > threshold)` check).
    #[inline]
    pub fn exceeds_max_chunks_being_transferred(&self, max_threshold: Option<i64>) -> Option<i64> {
        let threshold = max_threshold?;
        let current = self.chunks_being_transferred();
        if current > threshold {
            Some(current)
        } else {
            None
        }
    }

    #[inline]
    fn try_increment_in_flight_for_state(&self, state: &StreamState) -> bool {
        // Pre-increment global counter before CAS on per-stream state so a concurrent `retire`
        // can never drive the global counter transiently negative.
        self.total_chunks_being_transferred
            .fetch_add(1, Ordering::AcqRel);
        if state.try_increment_in_flight() {
            true
        } else {
            self.total_chunks_being_transferred
                .fetch_sub(1, Ordering::AcqRel);
            false
        }
    }

    fn try_increment_in_flight(&self, stream_id: i64) -> bool {
        let Some(state) = self.streams.get(&stream_id).map(|e| Arc::clone(e.value())) else {
            return false;
        };
        self.try_increment_in_flight_for_state(&state)
    }

    fn try_decrement_in_flight(&self, stream_id: i64, delta: u64) -> u64 {
        let Some(state) = self.streams.get(&stream_id).map(|e| Arc::clone(e.value())) else {
            return 0;
        };
        let decremented = state.try_decrement_in_flight(delta);
        if decremented > 0 {
            self.total_chunks_being_transferred
                .fetch_sub(decremented as i64, Ordering::AcqRel);
        }
        decremented
    }

    fn retire_stream_in_flight(&self, state: &StreamState) {
        let retired = state.retire_in_flight();
        if retired > 0 {
            self.total_chunks_being_transferred
                .fetch_sub(retired as i64, Ordering::AcqRel);
        }
    }

    // --- State Inspection & Removal ---

    /// Returns the registered [`StreamState`] for `stream_id`, if present.
    ///
    /// Mirrors `ChunkStreamManager.getStreamState(long streamId)`.
    pub fn get_stream_state(&self, stream_id: i64) -> Option<Arc<StreamState>> {
        self.streams
            .get(&stream_id)
            .map(|entry| Arc::clone(entry.value()))
    }

    /// Removes and returns the [`StreamState`] for `stream_id`, retiring any in-flight chunk
    /// count and removing `stream_id` from shuffle and connection indexes.
    ///
    /// Mirrors `ChunkStreamManager.removeStreamState(long streamId)`.
    pub fn remove_stream_state(&self, stream_id: i64) -> Option<Arc<StreamState>> {
        let (_, state) = self.streams.remove(&stream_id)?;
        self.retire_stream_in_flight(&state);
        self.remove_from_shuffle_index(&state.shuffle_key, stream_id);
        if let Some(conn_id) = state.connection_id {
            self.remove_from_connection_index(conn_id, stream_id);
        }
        Some(state)
    }

    /// Returns the number of active registered streams (`ChunkStreamManager.getStreamsCount()`).
    #[inline]
    pub fn get_streams_count(&self) -> usize {
        self.streams.len()
    }

    /// Returns the total number of stream IDs indexed across all shuffles
    /// (`ChunkStreamManager.numShuffleSteams()`).
    pub fn num_shuffle_streams(&self) -> usize {
        self.shuffle_stream_ids
            .iter()
            .map(|entry| entry.value().len())
            .sum()
    }

    /// Returns the number of distinct shuffle keys currently tracking streams.
    #[inline]
    pub fn num_shuffle_keys(&self) -> usize {
        self.shuffle_stream_ids.len()
    }

    /// Returns the number of connections currently owning bound streams or in-flight transfers.
    pub fn active_connection_count(&self) -> usize {
        let mut ids: HashSet<ConnectionId> = self
            .connection_stream_ids
            .iter()
            .map(|e| *e.key())
            .collect();
        for entry in self.connection_in_flight.iter() {
            ids.insert(*entry.key());
        }
        ids.len()
    }

    /// Returns a snapshot of all stream IDs currently registered for `shuffle_key`.
    pub fn stream_ids_for_shuffle(&self, shuffle_key: &str) -> Vec<i64> {
        self.shuffle_stream_ids
            .get(shuffle_key)
            .map(|set| set.iter().copied().collect())
            .unwrap_or_default()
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

    fn remove_from_connection_index(&self, connection_id: ConnectionId, stream_id: i64) {
        if let Some(mut entry) = self.connection_stream_ids.get_mut(&connection_id) {
            entry.remove(&stream_id);
            let is_empty = entry.is_empty();
            drop(entry);
            if is_empty {
                self.connection_stream_ids
                    .remove_if(&connection_id, |_, ids| ids.is_empty());
            }
        }
    }

    // --- Shuffle-Expiry Cleanup ---

    /// Removes all streams associated with `expired_shuffle_keys`, retiring their in-flight
    /// counts and returning the removed [`StreamState`] handles.
    ///
    /// Mirrors `ChunkStreamManager.cleanupExpiredShuffleKey(Set<String>)`.
    pub fn cleanup_expired_shuffle_key<'a, I>(
        &self,
        expired_shuffle_keys: I,
    ) -> Vec<Arc<StreamState>>
    where
        I: IntoIterator<Item = &'a str>,
    {
        let keys: Vec<&'a str> = expired_shuffle_keys.into_iter().collect();
        info!(
            expired_shuffle_keys = %keys.join(","),
            "Clean up expired shuffle keys"
        );

        let mut removed_states = Vec::new();
        for expired_key in keys {
            if let Some((_, expired_stream_ids)) = self.shuffle_stream_ids.remove(expired_key) {
                for stream_id in expired_stream_ids {
                    if let Some((_, state)) = self.streams.remove(&stream_id) {
                        self.retire_stream_in_flight(&state);
                        if let Some(conn_id) = state.connection_id {
                            self.remove_from_connection_index(conn_id, stream_id);
                        }
                        removed_states.push(state);
                    }
                }
            }
        }

        info!(
            shuffle_keys = self.shuffle_stream_ids.len(),
            streams = self.streams.len(),
            removed = removed_states.len(),
            "Cleaned up expired shuffle keys."
        );

        removed_states
    }

    /// Convenience wrapper accepting a `&HashSet<String>` of expired shuffle keys.
    pub fn cleanup_expired_shuffle_keys(
        &self,
        expired_shuffle_keys: &HashSet<String>,
    ) -> Vec<Arc<StreamState>> {
        self.cleanup_expired_shuffle_key(expired_shuffle_keys.iter().map(String::as_str))
    }

    // --- Connection Teardown ---

    /// Handles teardown of `connection_id`:
    /// - Removes all streams bound to `connection_id` (registered with `connection_id = Some(...)`),
    ///   retiring their in-flight counts and returning the removed [`StreamState`]s.
    /// - Reclaims any in-flight chunk transfer counts attributed to `connection_id` on reusable
    ///   (non-connection-bound) streams while leaving reusable streams registered so clients can
    ///   resume fetching after reconnecting on a new channel.
    pub fn connection_terminated(&self, connection_id: ConnectionId) -> Vec<Arc<StreamState>> {
        let mut removed_states = Vec::new();

        if let Some((_, bound_stream_ids)) = self.connection_stream_ids.remove(&connection_id) {
            for stream_id in bound_stream_ids {
                if let Some((_, state)) = self.streams.remove(&stream_id) {
                    self.retire_stream_in_flight(&state);
                    self.remove_from_shuffle_index(&state.shuffle_key, stream_id);
                    removed_states.push(state);
                }
            }
        }

        if let Some((_, pending_in_flight)) = self.connection_in_flight.remove(&connection_id) {
            for (stream_id, count) in pending_in_flight {
                let _ = self.try_decrement_in_flight(stream_id, count);
            }
        }

        debug!(
            connection_id,
            removed_bound_streams = removed_states.len(),
            remaining_streams = self.streams.len(),
            "Completed chunk stream connection teardown"
        );

        removed_states
    }

    /// Convenience wrapper calling [`Self::connection_terminated`] for a [`TransportClient`].
    #[inline]
    pub fn connection_terminated_for_client(
        &self,
        client: &TransportClient,
    ) -> Vec<Arc<StreamState>> {
        self.connection_terminated(connection_id_for_client(client))
    }

    /// Removes all registered streams and resets all tracking tables (used during Worker shutdown).
    pub fn clear(&self) -> Vec<Arc<StreamState>> {
        let stream_ids: Vec<i64> = self.streams.iter().map(|entry| *entry.key()).collect();
        let mut removed = Vec::with_capacity(stream_ids.len());
        for stream_id in stream_ids {
            if let Some(state) = self.remove_stream_state(stream_id) {
                removed.push(state);
            }
        }
        self.shuffle_stream_ids.clear();
        self.connection_stream_ids.clear();
        self.connection_in_flight.clear();
        self.total_chunks_being_transferred
            .store(0, Ordering::Release);
        removed
    }
}

// ---------------------------------------------------------------------------
// Unit Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    use std::collections::BTreeMap;
    use std::io::Write;
    use std::sync::atomic::AtomicUsize;

    use crate::common::conf::{transport_module, CelebornConf};
    use crate::common::utils::S3ClientConfig;
    use crate::proto::domain::UserIdentifier;
    use crate::proto::file_meta::{CompositeBuffer, FileMeta, MemoryFileInfo};
    use crate::storage::remote::{
        RemoteStorageError, RemoteStorageResult, S3HttpRequest, S3HttpResponse, S3HttpTransport,
    };
    use bytes::Bytes;
    use futures::future::BoxFuture;
    use tempfile::NamedTempFile;

    fn test_transport_conf() -> TransportConf {
        TransportConf::new(transport_module::FETCH_MODULE, CelebornConf::new())
    }

    /// Deterministic in-memory mock [`RemotePartitionFile`] supporting configurable max bytes per
    /// `read_range` call (to exercise short reads), simulated premature EOF, and call counting.
    struct MockRemoteFile {
        path: String,
        data: Bytes,
        reported_len: u64,
        max_read_chunk: usize,
        fail_after_reads: Option<usize>,
        read_calls: AtomicUsize,
    }

    impl MockRemoteFile {
        fn new(path: impl Into<String>, data: &[u8]) -> Self {
            let bytes = Bytes::copy_from_slice(data);
            let len = bytes.len() as u64;
            Self {
                path: path.into(),
                data: bytes,
                reported_len: len,
                max_read_chunk: usize::MAX,
                fail_after_reads: None,
                read_calls: AtomicUsize::new(0),
            }
        }

        fn with_max_read_chunk(mut self, max_read_chunk: usize) -> Self {
            self.max_read_chunk = max_read_chunk;
            self
        }

        fn with_reported_length(mut self, reported_len: u64) -> Self {
            self.reported_len = reported_len;
            self
        }

        fn with_fail_after_reads(mut self, n: usize) -> Self {
            self.fail_after_reads = Some(n);
            self
        }

        fn read_calls(&self) -> usize {
            self.read_calls.load(Ordering::Acquire)
        }
    }

    impl RemotePartitionFile for MockRemoteFile {
        fn path(&self) -> &str {
            &self.path
        }

        fn file_length(&self) -> u64 {
            self.reported_len
        }

        fn read_range<'a>(
            &'a self,
            offset: u64,
            len: usize,
        ) -> BoxFuture<'a, RemoteStorageResult<Bytes>> {
            Box::pin(async move {
                let call_idx = self.read_calls.fetch_add(1, Ordering::AcqRel);
                if let Some(limit) = self.fail_after_reads {
                    if call_idx >= limit {
                        return Err(RemoteStorageError::Transport(
                            "simulated remote read failure".to_string(),
                        ));
                    }
                }
                let start = usize::try_from(offset).unwrap_or(self.data.len());
                if start >= self.data.len() {
                    return Ok(Bytes::new());
                }
                let avail = self.data.len() - start;
                let take = avail.min(len).min(self.max_read_chunk);
                Ok(self.data.slice(start..start + take))
            })
        }
    }

    #[test]
    fn stream_id_allocation_and_wire_handles() {
        let mgr = ChunkStreamManager::new();
        let first = mgr.next_stream_id();
        let second = mgr.next_stream_id();
        assert!(first >= 0);
        assert_eq!(first % 1000, 0);
        assert!(first < i64::from(i32::MAX) * 1000);
        assert_eq!(second, first + 1);

        let det = ChunkStreamManager::with_initial_stream_id(42_000);
        assert_eq!(det.next_stream_id(), 42_000);
        assert_eq!(det.next_stream_id(), 42_001);

        let handle = ChunkStreamManager::make_stream_handle(42_000, 5);
        assert_eq!(handle, StreamHandle::new(42_000, 5));

        let pb = ChunkStreamManager::make_pb_stream_handler(
            42_000,
            2,
            Some(vec![0, 100, 250]),
            Some("/data/shuffle/0-0".to_string()),
        );
        assert_eq!(pb.stream_id, 42_000);
        assert_eq!(pb.num_chunks, 2);
        assert_eq!(pb.chunk_offsets, vec![0, 100, 250]);
        assert_eq!(pb.full_path, "/data/shuffle/0-0");
    }

    #[test]
    fn memory_chunk_buffers_full_and_sub_range_lookup() {
        let mgr = ChunkStreamManager::with_initial_stream_id(100);
        let mut composite = CompositeBuffer::new();
        composite.push(Bytes::from_static(b"012345"));
        composite.push(Bytes::from_static(b"6789ABCDEF"));

        // Chunks: [0, 4) -> "0123", [4, 13) -> "456789ABC" (spans 2 components), [13, 16) -> "DEF"
        let meta = ReduceFileMeta::with_offsets(vec![0, 4, 13, 16]);
        let mem_info = MemoryFileInfo::new(UserIdentifier::default(), true, FileMeta::Reduce(meta));
        mem_info.set_buffer(composite);

        let buffers =
            StreamChunkBuffers::from_file_info(&FileInfo::Memory(mem_info), &test_transport_conf())
                .unwrap();
        assert!(buffers.is_memory());
        assert_eq!(buffers.storage_kind(), ChunkStorageKind::Memory);
        assert_eq!(buffers.num_chunks(), 3);

        let stream_id = mgr.register_stream("app1-0", buffers, "0-0-0", None);
        assert_eq!(stream_id, 100);
        assert_eq!(mgr.get_streams_count(), 1);
        assert_eq!(mgr.num_shuffle_streams(), 1);

        let state = mgr.get_stream_state(stream_id).unwrap();
        assert_eq!(state.to_stream_handle(), StreamHandle::new(100, 3));
        assert_eq!(
            state.to_pb_stream_handler(true, None),
            PbStreamHandler {
                stream_id: 100,
                num_chunks: 3,
                chunk_offsets: vec![0, 4, 13, 16],
                full_path: String::new(),
            }
        );

        // Full chunk 0
        let c0 = mgr.get_chunk(stream_id, 0, 0, i32::MAX).unwrap();
        assert_eq!(c0.to_bytes().unwrap().as_ref(), b"0123");

        // Full chunk 1 (cross-component composite)
        let c1 = mgr.get_chunk(stream_id, 1, 0, i32::MAX).unwrap();
        assert_eq!(c1.to_bytes().unwrap().as_ref(), b"456789ABC");

        // Sub-range within chunk 1: offset=2, len=5 -> "6789A"
        let sub = mgr
            .get_chunk_slice(&StreamChunkSlice::with_range(stream_id, 1, 2, 5))
            .unwrap();
        assert_eq!(sub.to_bytes().unwrap().as_ref(), b"6789A");

        // Sub-range clamped at chunk boundary: offset=6, len=100 -> "ABC"
        let clamped = mgr.get_chunk(stream_id, 1, 6, 100).unwrap();
        assert_eq!(clamped.to_bytes().unwrap().as_ref(), b"ABC");

        // Zero-length slice inside valid chunk
        let empty = mgr.get_chunk(stream_id, 2, 0, 0).unwrap();
        assert!(empty.is_empty());

        // Error boundaries
        assert!(matches!(
            mgr.get_chunk(999, 0, 0, 10),
            Err(ChunkStreamError::StreamNotRegistered {
                stream_id: 999,
                chunk_index: 0
            })
        ));
        assert!(matches!(
            mgr.get_chunk(stream_id, 3, 0, 10),
            Err(ChunkStreamError::ChunkIndexOutOfBounds {
                chunk_index: 3,
                num_chunks: 3
            })
        ));
        assert!(matches!(
            mgr.get_chunk(stream_id, -1, 0, 10),
            Err(ChunkStreamError::ChunkIndexOutOfBounds {
                chunk_index: -1,
                num_chunks: 3
            })
        ));
        assert!(matches!(
            mgr.get_chunk(stream_id, 0, 4, 1),
            Err(ChunkStreamError::InvalidSlice {
                chunk_index: 0,
                offset: 4,
                len: 1,
                chunk_length: 4
            })
        ));
        assert!(matches!(
            mgr.get_chunk(stream_id, 0, -1, 2),
            Err(ChunkStreamError::InvalidSlice { .. })
        ));
    }

    #[tokio::test]
    async fn local_file_chunk_buffers_and_fetch_time_metric() {
        let mut tmp = NamedTempFile::new().unwrap();
        tmp.write_all(b"AAAAABBBBBCCCCC").unwrap();
        tmp.flush().unwrap();

        let meta = ReduceFileMeta::with_offsets(vec![0, 5, 10, 15]);
        let disk_info = DiskFileInfo::new(
            UserIdentifier::default(),
            true,
            FileMeta::Reduce(meta),
            tmp.path().to_string_lossy().into_owned(),
            StorageType::Ssd,
        );
        let buffers =
            StreamChunkBuffers::from_file_info(&FileInfo::Disk(disk_info), &test_transport_conf())
                .unwrap();
        assert!(buffers.is_local_file());
        assert_eq!(buffers.storage_kind(), ChunkStorageKind::LocalFile);

        let tw = Arc::new(TimeWindow::new(4, 2));
        let mgr = ChunkStreamManager::with_initial_stream_id(500);
        let stream_id = mgr.register_stream(
            "app2-1",
            buffers,
            "1-0-0",
            Some(ChunkFetchTimeMetric::from(Arc::clone(&tw))),
        );

        let c0 = mgr.get_chunk(stream_id, 0, 0, i32::MAX).unwrap();
        assert!(c0.is_file_segment());
        assert_eq!(c0.to_bytes().unwrap().as_ref(), b"AAAAA");

        let c1_sub = mgr.get_chunk_async(stream_id, 1, 1, 3).await.unwrap();
        assert_eq!(c1_sub.to_bytes_async().await.unwrap().as_ref(), b"BBB");

        let c2_clamped = mgr.get_chunk(stream_id, 2, 3, 50).unwrap();
        assert_eq!(c2_clamped.to_bytes().unwrap().as_ref(), b"CC");

        // Fetch time metric updates the shared TimeWindow.
        let metric = mgr.get_fetch_time_metric(stream_id).unwrap();
        metric.update(100);
        metric.update(300);
        assert_eq!(tw.get_average(), 200);
        assert!(mgr.get_fetch_time_metric(stream_id + 99).is_none());
    }

    #[tokio::test]
    async fn hdfs_and_s3_remote_chunk_buffers_full_subrange_short_reads_and_bounds() {
        // 1. HDFS remote chunk buffers with full reads & sub-range slices.
        let hdfs_payload = b"hdfs-chunk-0|hdfs-chunk-1-longer|end";
        let hdfs_meta = ReduceFileMeta::with_offsets(vec![0, 13, 33, 36]);
        let hdfs_file = Arc::new(MockRemoteFile::new(
            "hdfs://nn:9000/celeborn/app-1/0/0-0-0",
            hdfs_payload,
        ));
        let hdfs_buffers = RemoteChunkBuffers::new(
            &hdfs_meta,
            StorageType::Hdfs,
            Arc::clone(&hdfs_file) as Arc<dyn RemotePartitionFile>,
        );
        assert_eq!(hdfs_buffers.storage_kind(), ChunkStorageKind::Hdfs);

        // 2. S3 remote chunk buffers with fragmented short reads (max 4 bytes per range call).
        let s3_payload = b"s3-payload-chunk-zero--chunk-one!";
        let s3_meta = ReduceFileMeta::with_offsets(vec![0, 23, 33]);
        let s3_file = Arc::new(
            MockRemoteFile::new("s3://celeborn-bucket/app-1/0/1-0-0", s3_payload)
                .with_max_read_chunk(4),
        );
        let s3_buffers = RemoteChunkBuffers::with_config(
            &s3_meta,
            StorageType::S3,
            Arc::clone(&s3_file) as Arc<dyn RemotePartitionFile>,
            16, // enforce 16-byte max chunk slice limit
            None,
        );
        assert_eq!(s3_buffers.storage_kind(), ChunkStorageKind::S3);

        let mgr = ChunkStreamManager::with_initial_stream_id(1000);
        let hdfs_stream = mgr.register_stream("app-remote-0", hdfs_buffers, "0-0-0", None);
        let s3_stream = mgr.register_stream("app-remote-0", s3_buffers, "1-0-0", None);

        // Async HDFS lookup (fast path single read)
        let hc0 = mgr
            .get_chunk_async(hdfs_stream, 0, 0, i32::MAX)
            .await
            .unwrap();
        assert_eq!(hc0.to_bytes().unwrap().as_ref(), b"hdfs-chunk-0|");
        assert_eq!(hdfs_file.read_calls(), 1);

        // Synchronous HDFS lookup from inside a Tokio runtime (tests runtime bridge safety)
        let hc1_sub = mgr.get_chunk(hdfs_stream, 1, 5, 11).unwrap();
        assert_eq!(hc1_sub.to_bytes().unwrap().as_ref(), b"chunk-1-lon");

        // Zero-length slice makes no remote RPC.
        let calls_before = hdfs_file.read_calls();
        let h_empty = mgr.get_chunk_async(hdfs_stream, 2, 0, 0).await.unwrap();
        assert!(h_empty.is_empty());
        assert_eq!(hdfs_file.read_calls(), calls_before);

        // S3 fragmented short-read assembly across multiple 4-byte reads.
        let sc1 = mgr
            .get_chunk_async(s3_stream, 1, 0, i32::MAX)
            .await
            .unwrap();
        assert_eq!(sc1.to_bytes().unwrap().as_ref(), b"chunk-one!");
        assert!(s3_file.read_calls() >= 3);

        // S3 chunk 0 length (23) exceeds configured max_chunk_bytes (16) -> SizeLimitExceeded.
        assert!(matches!(
            mgr.get_chunk_async(s3_stream, 0, 0, i32::MAX).await,
            Err(ChunkStreamError::SizeLimitExceeded {
                length: 23,
                max_bytes: 16
            })
        ));
        // Sub-range within limit succeeds.
        let sc0_sub = mgr.get_chunk_async(s3_stream, 0, 3, 10).await.unwrap();
        assert_eq!(sc0_sub.to_bytes().unwrap().as_ref(), b"payload-ch");

        // Premature EOF detection when remote file reports larger length than actual bytes.
        let truncated = Arc::new(
            MockRemoteFile::new("s3://celeborn-bucket/trunc", b"short").with_reported_length(20),
        );
        let trunc_buffers = RemoteChunkBuffers::new(
            &ReduceFileMeta::with_offsets(vec![0, 20]),
            StorageType::Oss,
            truncated,
        );
        let trunc_stream = mgr.register_stream("app-remote-0", trunc_buffers, "2-0-0", None);
        assert!(matches!(
            mgr.get_chunk_async(trunc_stream, 0, 0, 20).await,
            Err(ChunkStreamError::RemoteRead { .. })
        ));

        // Remote backend error propagation.
        let failing = Arc::new(
            MockRemoteFile::new("hdfs://nn/fail", b"0123456789")
                .with_max_read_chunk(4)
                .with_fail_after_reads(1),
        );
        let fail_buffers = RemoteChunkBuffers::new(
            &ReduceFileMeta::with_offsets(vec![0, 10]),
            StorageType::Hdfs,
            failing,
        );
        let fail_stream = mgr.register_stream("app-remote-0", fail_buffers, "3-0-0", None);
        assert!(matches!(
            mgr.get_chunk_async(fail_stream, 0, 0, 10).await,
            Err(ChunkStreamError::RemoteRead { .. })
        ));
    }

    #[test]
    fn metadata_only_stream_for_read_local_shuffle_and_client_direct_dfs() {
        let mgr = ChunkStreamManager::with_initial_stream_id(700);
        let stream_id = mgr.next_stream_id();
        assert_eq!(
            mgr.register_stream_metadata(stream_id, "app-local-0", "0-0-0"),
            700
        );

        let state = mgr.get_stream_state(stream_id).unwrap();
        assert!(state.buffers().is_none());
        assert_eq!(state.storage_kind(), None);
        assert_eq!(state.num_chunks(), 0);
        assert_eq!(state.shuffle_key(), "app-local-0");
        assert_eq!(state.file_name(), "0-0-0");

        assert!(matches!(
            mgr.get_chunk(stream_id, 0, 0, 10),
            Err(ChunkStreamError::StreamHasNoBuffers {
                stream_id: 700,
                chunk_index: 0
            })
        ));

        let removed = mgr.remove_stream_state(stream_id).unwrap();
        assert!(removed.is_removed());
        assert_eq!(mgr.get_streams_count(), 0);
        assert_eq!(mgr.num_shuffle_streams(), 0);
        assert_eq!(mgr.num_shuffle_keys(), 0);
    }

    #[test]
    fn app_id_authorization_enforces_cross_app_isolation() {
        let mgr = ChunkStreamManager::with_initial_stream_id(2000);
        let meta = ReduceFileMeta::with_offsets(vec![0, 5]);
        let mem = MemoryChunkBuffers::from_bytes(&meta, Bytes::from_static(b"hello"));

        let restricted_id = mgr.register_stream_with_options(
            RegisterStreamOptions::new("app-a-0", "0-0-0")
                .with_buffers(mem.clone())
                .with_app_id("app-a"),
        );
        let open_id = mgr.register_stream("app-b-0", mem, "0-0-0", None);

        // Authorized caller succeeds.
        let buf = mgr
            .get_chunk_authorized(restricted_id, 0, 0, 5, Some("app-a"))
            .unwrap();
        assert_eq!(buf.to_bytes().unwrap().as_ref(), b"hello");

        // Wrong app or missing app fails.
        assert!(matches!(
            mgr.get_chunk_authorized(restricted_id, 0, 0, 5, Some("app-other")),
            Err(ChunkStreamError::AuthFailed { .. })
        ));
        assert!(matches!(
            mgr.get_chunk_authorized(restricted_id, 0, 0, 5, None),
            Err(ChunkStreamError::AuthFailed { .. })
        ));

        // Open stream allows any caller.
        assert!(mgr.check_authorized(open_id, None).is_ok());
        assert!(mgr.check_authorized(open_id, Some("any-app")).is_ok());
    }

    #[test]
    fn in_flight_chunk_tracking_thresholds_and_removal_retirement() {
        let mgr = Arc::new(ChunkStreamManager::with_initial_stream_id(3000));
        let meta = ReduceFileMeta::with_offsets(vec![0, 4]);
        let mem = MemoryChunkBuffers::from_bytes(&meta, Bytes::from_static(b"abcd"));

        let s1 = mgr.register_stream("app-1-0", mem.clone(), "0-0-0", None);
        let s2 = mgr.register_stream("app-1-0", mem, "1-0-0", None);

        // Direct API tracking.
        mgr.chunk_being_sent(s1);
        mgr.chunk_being_sent(s1);
        mgr.chunk_being_sent(s2);
        assert_eq!(mgr.stream_chunks_being_transferred(s1), 2);
        assert_eq!(mgr.stream_chunks_being_transferred(s2), 1);
        assert_eq!(mgr.chunks_being_transferred(), 3);
        assert_eq!(mgr.exceeds_max_chunks_being_transferred(Some(2)), Some(3));
        assert_eq!(mgr.exceeds_max_chunks_being_transferred(Some(3)), None);
        assert_eq!(mgr.exceeds_max_chunks_being_transferred(None), None);

        // Decrement and guard against underflow.
        mgr.chunk_sent(s2);
        mgr.chunk_sent(s2); // extra call must not underflow
        assert_eq!(mgr.stream_chunks_being_transferred(s2), 0);
        assert_eq!(mgr.chunks_being_transferred(), 2);

        // Removing s1 while 2 chunks are in flight retires its in-flight count immediately.
        let removed = mgr.remove_stream_state(s1).unwrap();
        assert!(removed.is_removed());
        assert_eq!(mgr.chunks_being_transferred(), 0);
        assert_eq!(mgr.stream_chunks_being_transferred(s1), 0);

        // Late chunk_sent / chunk_being_sent on removed or unknown streams are no-ops.
        mgr.chunk_sent(s1);
        mgr.chunk_being_sent(s1);
        mgr.chunk_being_sent(999_999);
        mgr.chunk_sent(999_999);
        assert_eq!(mgr.chunks_being_transferred(), 0);

        // RAII guard decrements automatically on drop.
        {
            let guard = mgr.start_chunk_transfer(s2).unwrap();
            assert_eq!(guard.stream_id(), s2);
            assert_eq!(mgr.chunks_being_transferred(), 1);
        }
        assert_eq!(mgr.chunks_being_transferred(), 0);

        // Explicit finish() is idempotent with Drop.
        let guard2 = mgr.start_chunk_transfer(s2).unwrap();
        assert_eq!(mgr.chunks_being_transferred(), 1);
        guard2.finish();
        assert_eq!(mgr.chunks_being_transferred(), 0);
    }

    #[test]
    fn shuffle_expiry_cleanup_removes_only_expired_shuffles_and_retires_in_flight() {
        let mgr = ChunkStreamManager::with_initial_stream_id(4000);
        let meta = ReduceFileMeta::with_offsets(vec![0, 4]);
        let mem = MemoryChunkBuffers::from_bytes(&meta, Bytes::from_static(b"data"));

        let s1 = mgr.register_stream("app-1-0", mem.clone(), "0-0-0", None);
        let s2 = mgr.register_stream("app-1-0", mem.clone(), "1-0-0", None);
        let s3 = mgr.register_stream("app-1-1", mem.clone(), "0-0-0", None);
        let s4 = mgr.register_connection_stream(77, "app-2-0", Some(mem.into()), "0-0-0", None);

        mgr.chunk_being_sent(s1);
        mgr.chunk_being_sent(s3);
        mgr.chunk_being_sent(s4);
        assert_eq!(mgr.get_streams_count(), 4);
        assert_eq!(mgr.num_shuffle_streams(), 4);
        assert_eq!(mgr.num_shuffle_keys(), 3);
        assert_eq!(mgr.chunks_being_transferred(), 3);

        let expired: HashSet<String> = ["app-1-0", "app-2-0", "nonexistent-9"]
            .into_iter()
            .map(String::from)
            .collect();
        let removed = mgr.cleanup_expired_shuffle_keys(&expired);
        assert_eq!(removed.len(), 3);

        // Only app-1-1 (s3) remains.
        assert_eq!(mgr.get_streams_count(), 1);
        assert_eq!(mgr.num_shuffle_streams(), 1);
        assert_eq!(mgr.num_shuffle_keys(), 1);
        assert_eq!(mgr.stream_ids_for_shuffle("app-1-1"), vec![s3]);
        assert!(mgr.get_stream_state(s1).is_none());
        assert!(mgr.get_stream_state(s2).is_none());
        assert!(mgr.get_stream_state(s4).is_none());
        assert!(mgr.get_stream_state(s3).is_some());
        assert_eq!(mgr.chunks_being_transferred(), 1);
        assert_eq!(mgr.active_connection_count(), 0);
    }

    #[test]
    fn connection_teardown_cleans_bound_streams_and_preserves_reusable_streams() {
        let mgr = Arc::new(ChunkStreamManager::with_initial_stream_id(5000));
        let meta = ReduceFileMeta::with_offsets(vec![0, 4]);
        let mem = MemoryChunkBuffers::from_bytes(&meta, Bytes::from_static(b"test"));

        let conn_a: ConnectionId = 101;
        let conn_b: ConnectionId = 202;

        // Reusable stream (no owning connection_id) survives channel disconnect.
        let reusable = mgr.register_stream("app-1-0", mem.clone(), "0-0-0", None);
        // Connection-bound streams are torn down when their connection disconnects.
        let bound_a1 = mgr.register_connection_stream(
            conn_a,
            "app-1-0",
            Some(mem.clone().into()),
            "1-0-0",
            None,
        );
        let bound_a2 = mgr.register_connection_stream(
            conn_a,
            "app-1-1",
            Some(mem.clone().into()),
            "2-0-0",
            None,
        );
        let bound_b1 =
            mgr.register_connection_stream(conn_b, "app-1-0", Some(mem.into()), "3-0-0", None);

        // Start in-flight transfers on reusable stream from BOTH conn_a and conn_b, plus on bound_a1.
        let guard_reusable_a = mgr
            .start_chunk_transfer_on_connection(reusable, conn_a)
            .unwrap();
        let guard_reusable_b = mgr
            .start_chunk_transfer_on_connection(reusable, conn_b)
            .unwrap();
        mgr.chunk_being_sent(bound_a1);

        assert_eq!(mgr.get_streams_count(), 4);
        assert_eq!(mgr.chunks_being_transferred(), 3);
        assert_eq!(mgr.stream_chunks_being_transferred(reusable), 2);

        // Terminate conn_a:
        // - bound_a1 and bound_a2 are removed (and bound_a1's in-flight count retired)
        // - reusable's in-flight transfer attributed to conn_a is reclaimed
        // - reusable itself stays registered, and conn_b's in-flight transfer stays intact
        let removed = mgr.connection_terminated(conn_a);
        assert_eq!(removed.len(), 2);
        assert!(mgr.get_stream_state(bound_a1).is_none());
        assert!(mgr.get_stream_state(bound_a2).is_none());
        assert!(mgr.get_stream_state(bound_b1).is_some());
        assert!(mgr.get_stream_state(reusable).is_some());
        assert_eq!(mgr.stream_chunks_being_transferred(reusable), 1);
        assert_eq!(mgr.chunks_being_transferred(), 1);

        // Dropping guard_reusable_a after connection_terminated MUST NOT double-decrement conn_b!
        drop(guard_reusable_a);
        assert_eq!(mgr.stream_chunks_being_transferred(reusable), 1);
        assert_eq!(mgr.chunks_being_transferred(), 1);

        // Reconnected client can still fetch from `reusable`.
        assert_eq!(
            mgr.get_chunk(reusable, 0, 0, 4)
                .unwrap()
                .to_bytes()
                .unwrap()
                .as_ref(),
            b"test"
        );

        // Completing conn_b's transfer brings in-flight back to 0.
        drop(guard_reusable_b);
        assert_eq!(mgr.stream_chunks_being_transferred(reusable), 0);
        assert_eq!(mgr.chunks_being_transferred(), 0);

        // clear() tears down everything cleanly.
        let cleared = mgr.clear();
        assert_eq!(cleared.len(), 2);
        assert_eq!(mgr.get_streams_count(), 0);
        assert_eq!(mgr.num_shuffle_streams(), 0);
        assert_eq!(mgr.chunks_being_transferred(), 0);
    }

    #[test]
    fn re_registering_same_stream_id_replaces_old_state_cleanly() {
        let mgr = ChunkStreamManager::with_initial_stream_id(6000);
        let meta = ReduceFileMeta::with_offsets(vec![0, 3]);
        let mem1 = MemoryChunkBuffers::from_bytes(&meta, Bytes::from_static(b"one"));
        let mem2 = MemoryChunkBuffers::from_bytes(&meta, Bytes::from_static(b"two"));

        mgr.register_stream_with_id(6000, "old-shuffle", Some(mem1.into()), "old", None);
        mgr.chunk_being_sent(6000);
        assert_eq!(mgr.chunks_being_transferred(), 1);

        mgr.register_stream_with_id(6000, "new-shuffle", Some(mem2.into()), "new", None);
        assert_eq!(mgr.get_streams_count(), 1);
        assert_eq!(mgr.num_shuffle_streams(), 1);
        assert!(mgr.stream_ids_for_shuffle("old-shuffle").is_empty());
        assert_eq!(mgr.stream_ids_for_shuffle("new-shuffle"), vec![6000]);
        assert_eq!(mgr.chunks_being_transferred(), 0);
        assert_eq!(
            mgr.get_chunk(6000, 0, 0, 3)
                .unwrap()
                .to_bytes()
                .unwrap()
                .as_ref(),
            b"two"
        );
    }

    #[test]
    fn concurrent_registration_fetch_tracking_expiry_and_teardown() {
        let mgr = Arc::new(ChunkStreamManager::with_initial_stream_id(10_000));
        let meta = ReduceFileMeta::with_offsets(vec![0, 8]);
        let mem = MemoryChunkBuffers::from_bytes(&meta, Bytes::from_static(b"01234567"));

        let num_threads = 8;
        let streams_per_thread = 50;

        thread::scope(|scope| {
            for tid in 0..num_threads {
                let mgr = Arc::clone(&mgr);
                let mem = mem.clone();
                scope.spawn(move || {
                    let shuffle_key = format!("app-{tid}-0");
                    let conn_id = (tid as ConnectionId) + 1;
                    let mut ids = Vec::with_capacity(streams_per_thread);

                    for i in 0..streams_per_thread {
                        let id = if i % 2 == 0 {
                            mgr.register_stream(&shuffle_key, mem.clone(), format!("{i}-0-0"), None)
                        } else {
                            mgr.register_connection_stream(
                                conn_id,
                                &shuffle_key,
                                Some(mem.clone().into()),
                                format!("{i}-0-0"),
                                None,
                            )
                        };
                        ids.push(id);

                        if let Some(guard) = mgr.start_chunk_transfer_on_connection(id, conn_id) {
                            let buf = mgr.get_chunk(id, 0, 2, 4).unwrap();
                            assert_eq!(buf.to_bytes().unwrap().as_ref(), b"2345");
                            if i % 3 != 0 {
                                guard.finish();
                            }
                            // else guard drops at end of scope
                        }
                    }

                    // Tear down connection-bound streams, then expire the shuffle.
                    let _ = mgr.connection_terminated(conn_id);
                    let _ = mgr.cleanup_expired_shuffle_key([shuffle_key.as_str()]);
                });
            }
        });

        assert_eq!(mgr.get_streams_count(), 0);
        assert_eq!(mgr.num_shuffle_streams(), 0);
        assert_eq!(mgr.num_shuffle_keys(), 0);
        assert_eq!(mgr.chunks_being_transferred(), 0);
        assert_eq!(mgr.active_connection_count(), 0);
    }

    struct MockS3RangeTransport {
        objects: BTreeMap<String, Vec<u8>>,
    }

    impl S3HttpTransport for MockS3RangeTransport {
        fn send(
            &self,
            request: S3HttpRequest,
        ) -> BoxFuture<'_, RemoteStorageResult<S3HttpResponse>> {
            let key = request
                .target
                .trim_start_matches('/')
                .split_once('/')
                .map(|(_, k)| k.split('?').next().unwrap_or(k).to_string())
                .unwrap_or_default();
            let obj = self.objects.get(&key).cloned();
            let method = request.method;
            let range_hdr = request.headers.get("range").cloned();
            Box::pin(async move {
                let Some(obj) = obj else {
                    return Ok(S3HttpResponse {
                        status: 404,
                        headers: vec![],
                        body: Bytes::from_static(
                            b"<Error><Code>NoSuchKey</Code><Message>Not found</Message></Error>",
                        ),
                    });
                };
                match method.as_str() {
                    "HEAD" => Ok(S3HttpResponse {
                        status: 200,
                        headers: vec![("content-length".to_string(), obj.len().to_string())],
                        body: Bytes::new(),
                    }),
                    "GET" => {
                        if let Some(range) = range_hdr {
                            let spec = range.strip_prefix("bytes=").unwrap_or("");
                            let (s, e) = spec.split_once('-').unwrap_or(("0", "0"));
                            let start: usize = s.parse().unwrap_or(0);
                            let end: usize = e.parse().unwrap_or(0).min(obj.len() - 1);
                            let slice = obj[start..=end].to_vec();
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
                                body: Bytes::from(obj),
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

    #[tokio::test]
    async fn s3_disk_file_info_opens_single_reduce_object_without_index_file() {
        let payload = b"chunk0-payload|chunk1-payload-here!".to_vec();
        let mut objects = BTreeMap::new();
        objects.insert("work/app-s3/0/0-0-0".to_string(), payload);

        let cfg = S3ClientConfig {
            dir: "s3a://celeborn-bucket/work".to_string(),
            bucket: "celeborn-bucket".to_string(),
            prefix: "work".to_string(),
            endpoint: Some("http://127.0.0.1:3900".to_string()),
            region: "garage".to_string(),
            access_key: Some("GKtestkey".to_string()),
            secret_key: Some("testsecret".to_string()),
            session_token: None,
            path_style_access: true,
            max_retries: 1,
            base_delay_ms: 1,
            max_backoff_ms: 5,
            properties: BTreeMap::new(),
        };
        let s3_client = S3Client::from_config(cfg)
            .unwrap()
            .with_http_transport(Arc::new(MockS3RangeTransport { objects }));
        let clients = RemotePartitionClients::new().with_s3(Arc::new(s3_client));

        let meta = ReduceFileMeta::with_offsets(vec![0, 15, 35]);
        let disk_info = DiskFileInfo::new(
            UserIdentifier::default(),
            true,
            FileMeta::Reduce(meta),
            "s3a://celeborn-bucket/work/app-s3/0/0-0-0",
            StorageType::S3,
        );

        // Async open via StreamChunkBuffers::from_file_info_with_remote_async
        let buffers = StreamChunkBuffers::from_file_info_with_remote_async(
            &FileInfo::Disk(disk_info.deep_clone()),
            &test_transport_conf(),
            Some(&clients),
        )
        .await
        .unwrap();
        assert!(buffers.is_remote());
        assert_eq!(buffers.storage_kind(), ChunkStorageKind::S3);

        let mgr = ChunkStreamManager::with_initial_stream_id(9000);
        let stream_id = mgr.register_stream("app-s3-0", buffers, "0-0-0", None);

        let full0 = mgr
            .get_chunk_async(stream_id, 0, 0, i32::MAX)
            .await
            .unwrap();
        assert_eq!(full0.to_bytes().unwrap().as_ref(), b"chunk0-payload|");

        // Synchronous lookup inside current_thread #[tokio::test]
        let sub1 = mgr.get_chunk(stream_id, 1, 7, 7).unwrap();
        assert_eq!(sub1.to_bytes().unwrap().as_ref(), b"payload");

        // Synchronous RemoteChunkBuffers::from_disk_file_info also works inside current_thread runtime.
        let sync_buf = RemoteChunkBuffers::from_disk_file_info(&disk_info, &clients, 1024).unwrap();
        let full1 = sync_buf.chunk(1, 0, i32::MAX).unwrap();
        assert_eq!(full1.to_bytes().unwrap().as_ref(), b"chunk1-payload-here!");
    }
}
