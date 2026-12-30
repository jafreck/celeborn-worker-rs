//! Multi-tier `StoragePolicy`, `TierWriter`, `PartitionMetaHandler`, `PartitionDataWriter`,
//! `PartitionDataWriterContext`, `TierWriterHelper`, and `WorkingPartition`.
//!
//! Mirrors Apache Celeborn 0.7.0 worker storage tier writers under `#![forbid(unsafe_code)]`:
//! - [`StoragePolicy`]: ordered tier creation and eviction across `MEMORY`, `SSD`, `HDD`,
//!   `HDFS`, `S3`, and `OSS` (`StoragePolicy.scala`).
//! - [`TierWriter`], [`MemoryTierWriter`], [`LocalTierWriter`], [`DfsTierWriter`],
//!   [`S3TierWriter`], and [`TierWriterKind`]: per-tier buffering, async flushing, memory-to-disk,
//!   memory-to-DFS, and memory-to-S3 eviction with batch-aligned chunk-offset rebuilding,
//!   DFS peer-success deduplication, and S3/OSS multipart upload commit/abort (`TierWriter.scala`).
//! - [`TierWriterHelper`]: pure-Rust factory helpers for S3/OSS multipart upload handlers
//!   (`TierWriterHelper.java`).
//! - [`PartitionMetaHandler`], [`ReducePartitionMetaHandler`], [`MapPartitionMetaHandler`], and
//!   [`SegmentMapPartitionMetaHandler`]: chunk offset & `RoaringBitmap` map-ID tracking for reduce
//!   partitions, big-endian map record header & region index file tracking for map partitions,
//!   and segment-granularity first-buffer index tracking (`PartitionMetaHandler.scala`).
//! - [`PartitionDataWriterContext`], [`PartitionDataWriter`], and [`WorkingPartition`]:
//!   synchronized writer facade handling writes, eviction, soft/hard split checks, map-partition
//!   events, commit, device error destruction, and partition-location wrapping
//!   (`PartitionDataWriterContext.java`, `PartitionDataWriter.java`, `WorkingPartition.java`).

use std::any::Any;
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::fs::File;
use std::hash::{Hash, Hasher};
use std::io::{self, Write};
use std::ops::{Deref, DerefMut};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::thread;
use std::time::{Duration, Instant};

use crate::common::conf::CelebornConf;
use crate::common::utils::{
    FileChannelUtils, MapRecordHeader, ReduceBatchHeader, S3ClientConfig, BATCH_HEADER_SIZE,
};
use crate::metrics::sources::WorkerSource;
use crate::metrics::Source;
use crate::proto::domain::{
    make_shuffle_key, DiskStatus, PartitionLocation, PartitionSplitMode, PartitionType, StatusCode,
    StorageInfo, StorageType, UserIdentifier,
};
use crate::proto::file_meta::{
    CompositeBuffer, DiskFileInfo, MapFileMeta, MemoryFileInfo, ReduceFileMeta,
};
use crate::proto::pb::{PbPushDataHandShake, PbRegionFinish, PbRegionStart, PbSegmentStart};
use byteorder::{BigEndian, ByteOrder};
use bytes::{BufMut, Bytes, BytesMut};
use futures::future::BoxFuture;
use parking_lot::{Condvar, Mutex, RwLock};
use roaring::RoaringBitmap;
use tracing::{debug, error, info, warn};

use crate::storage::congestion::{CongestionController, UserCongestionControlContext};
use crate::storage::device_flusher::{
    block_on_remote, DeviceMonitor, DeviceObserver, DfsFlushSink, FlushBuffer, FlushNotifier,
    FlushTask, Flusher, HdfsFlushTask, LocalFlushTask, MetricsSource, ObserverId, OssFlushTask,
    S3FlushTask,
};
use crate::storage::memory::MemoryManager;
use crate::storage::remote::{
    parse_s3_uri, HdfsClient, HdfsFileWriter, HdfsWriteOptions, MultipartUploadHandler,
    RemoteStorageError, RemoteStorageResult, S3Client, S3MultipartUploadHandler,
    S3MultipartUploadHandlerSharedState,
};

/// Polling interval while waiting for pending writes or flushes during close, matching
/// `TierWriterBase.WAIT_INTERVAL_MS`.
const WAIT_INTERVAL_MS: u64 = 5;

/// Minimum direct index buffer size (4 KiB) for map partition region indices, matching
/// `MapPartitionMetaHandler.allocateIndexBuffer`.
const MIN_MAP_INDEX_BUFFER_SIZE: usize = 4096;

/// Size of a single sub-partition region index record: `[fileOffset: i64 BE][size: i64 BE]`.
const MAP_INDEX_ENTRY_BYTES: usize = 16;

/// Retry backoff when creating DFS files fails transiently, matching `TierWriter.scala`.
const DFS_CREATE_RETRY_SLEEP_MS: u64 = 10;

// ============================================================================
// Error & Retry Helpers
// ============================================================================

fn remote_err_to_io(err: RemoteStorageError) -> io::Error {
    match err {
        RemoteStorageError::Io(io_err) => io_err,
        RemoteStorageError::NotFound(msg) => io::Error::new(io::ErrorKind::NotFound, msg),
        RemoteStorageError::AlreadyExists(msg) => io::Error::new(io::ErrorKind::AlreadyExists, msg),
        RemoteStorageError::Closed(msg) => io::Error::new(io::ErrorKind::BrokenPipe, msg),
        other => io::Error::other(other.to_string()),
    }
}

fn clone_io_error(err: &io::Error) -> io::Error {
    io::Error::new(err.kind(), err.to_string())
}

fn already_closed_error(filename: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::BrokenPipe,
        format!("PartitionDataWriter has already closed! File name:{filename}"),
    )
}

/// Retries `op` up to `max_retries` times on `io::Error`, sleeping `retry_wait_ms` between attempts.
///
/// Mirrors `Utils.withRetryOnTimeoutOrIOException`.
fn retry_io<F, T>(max_retries: i32, retry_wait_ms: i64, mut op: F) -> io::Result<T>
where
    F: FnMut() -> io::Result<T>,
{
    let attempts = max_retries.max(1) as usize;
    let wait = Duration::from_millis(retry_wait_ms.max(0) as u64);
    let mut last_err: Option<io::Error> = None;

    for attempt in 1..=attempts {
        match op() {
            Ok(val) => return Ok(val),
            Err(err) => {
                last_err = Some(err);
                if attempt < attempts && !wait.is_zero() {
                    thread::sleep(wait);
                }
            }
        }
    }

    Err(last_err.unwrap_or_else(|| io::Error::other("retry_io failed with no recorded error")))
}

// ============================================================================
// WriterFileInfo
// ============================================================================

/// Shared handle to a partition's active file metadata (either on disk/DFS or in memory).
#[derive(Debug, Clone)]
pub enum WriterFileInfo {
    Disk(Arc<DiskFileInfo>),
    Memory(Arc<MemoryFileInfo>),
}

impl WriterFileInfo {
    /// Returns `true` if backed by a [`DiskFileInfo`].
    #[inline]
    pub fn is_disk(&self) -> bool {
        matches!(self, Self::Disk(_))
    }

    /// Returns `true` if backed by a [`MemoryFileInfo`].
    #[inline]
    pub fn is_memory(&self) -> bool {
        matches!(self, Self::Memory(_))
    }

    /// Returns the inner [`Arc<DiskFileInfo>`] if this is a disk/DFS file.
    #[inline]
    pub fn as_disk(&self) -> Option<&Arc<DiskFileInfo>> {
        match self {
            Self::Disk(d) => Some(d),
            Self::Memory(_) => None,
        }
    }

    /// Returns the inner [`Arc<MemoryFileInfo>`] if this is an in-memory file.
    #[inline]
    pub fn as_memory(&self) -> Option<&Arc<MemoryFileInfo>> {
        match self {
            Self::Memory(m) => Some(m),
            Self::Disk(_) => None,
        }
    }

    /// Returns the file path (`""` for memory files).
    #[inline]
    pub fn file_path(&self) -> &str {
        match self {
            Self::Disk(d) => d.file_path(),
            Self::Memory(m) => m.file_path(),
        }
    }

    /// Returns the storage tier type.
    #[inline]
    pub fn storage_type(&self) -> StorageType {
        match self {
            Self::Disk(d) => d.storage_type(),
            Self::Memory(_) => StorageType::Memory,
        }
    }

    /// Returns the total flushed file length in bytes.
    #[inline]
    pub fn file_length(&self) -> i64 {
        match self {
            Self::Disk(d) => d.file_length(),
            Self::Memory(m) => m.file_length(),
        }
    }

    /// Increments `bytes_flushed` and updates `ReduceFileMeta` chunk offsets when applicable.
    #[inline]
    pub fn update_bytes_flushed(&self, bytes: i64) -> i64 {
        match self {
            Self::Disk(d) => d.update_bytes_flushed(bytes),
            Self::Memory(m) => m.update_bytes_flushed(bytes),
        }
    }

    /// Returns `true` if this file holds a [`ReduceFileMeta`].
    #[inline]
    pub fn is_reduce_file_meta(&self) -> bool {
        match self {
            Self::Disk(d) => d.is_reduce_file_meta(),
            Self::Memory(m) => m.is_reduce_file_meta(),
        }
    }

    /// Returns `true` if this file holds a [`MapFileMeta`].
    #[inline]
    pub fn is_map_file_meta(&self) -> bool {
        match self {
            Self::Disk(d) => d.is_map_file_meta(),
            Self::Memory(m) => m.is_map_file_meta(),
        }
    }

    /// Returns the [`ReduceFileMeta`] if this is a reduce partition file.
    #[inline]
    pub fn reduce_file_meta(&self) -> Option<ReduceFileMeta> {
        match self {
            Self::Disk(d) => d.reduce_file_meta().ok(),
            Self::Memory(m) => m.reduce_file_meta().ok(),
        }
    }

    /// Returns the [`MapFileMeta`] if this is a map partition file.
    #[inline]
    pub fn map_file_meta(&self) -> Option<MapFileMeta> {
        match self {
            Self::Disk(d) => d.map_file_meta().ok(),
            Self::Memory(m) => m.map_file_meta().ok(),
        }
    }
}

impl From<Arc<DiskFileInfo>> for WriterFileInfo {
    #[inline]
    fn from(info: Arc<DiskFileInfo>) -> Self {
        Self::Disk(info)
    }
}

impl From<Arc<MemoryFileInfo>> for WriterFileInfo {
    #[inline]
    fn from(info: Arc<MemoryFileInfo>) -> Self {
        Self::Memory(info)
    }
}

// ============================================================================
// DfsFileSystem Abstraction & Adapters (HDFS / S3)
// ============================================================================

/// Active remote stream handle returned by [`DfsFileSystem::create_writer`].
pub enum DfsWriterHandle {
    /// Native `hdfs-native` file writer.
    Hdfs(Arc<tokio::sync::Mutex<HdfsFileWriter>>),
    /// Custom async flush sink (e.g. test mock or streaming adapter).
    Custom(Arc<dyn DfsFlushSink>),
    /// Backend writes data via a separate [`MultipartUploadHandler`] (e.g. S3/OSS).
    None,
}

impl fmt::Debug for DfsWriterHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Hdfs(_) => f.write_str("DfsWriterHandle::Hdfs(..)"),
            Self::Custom(_) => f.write_str("DfsWriterHandle::Custom(..)"),
            Self::None => f.write_str("DfsWriterHandle::None"),
        }
    }
}

/// Abstract asynchronous remote filesystem used by [`DfsTierWriter`], [`S3TierWriter`],
/// and [`MapPartitionMetaHandler`] for HDFS, S3, and OSS backends.
pub trait DfsFileSystem: Send + Sync {
    /// Storage tier served by this filesystem (`HDFS`, `S3`, or `OSS`).
    fn storage_type(&self) -> StorageType;

    /// Creates or overwrites an empty remote file/object (e.g., `.success` marker or initial
    /// `.index` file).
    fn create_empty<'a>(
        &'a self,
        path: &'a str,
        overwrite: bool,
        replication: Option<u32>,
    ) -> BoxFuture<'a, RemoteStorageResult<()>>;

    /// Opens a remote output stream for writing shuffle data (used when stream reuse is enabled).
    fn create_writer<'a>(
        &'a self,
        path: &'a str,
        overwrite: bool,
        replication: Option<u32>,
    ) -> BoxFuture<'a, RemoteStorageResult<DfsWriterHandle>>;

    /// Cleanly closes a handle previously opened by [`Self::create_writer`].
    fn close_writer<'a>(
        &'a self,
        handle: DfsWriterHandle,
    ) -> BoxFuture<'a, RemoteStorageResult<()>> {
        Box::pin(async move {
            if let DfsWriterHandle::Hdfs(writer) = handle {
                let mut guard = writer.lock().await;
                guard.close().await?;
            }
            Ok(())
        })
    }

    /// Writes a complete small file/object (e.g., `.index` file on commit).
    fn write_file<'a>(
        &'a self,
        path: &'a str,
        data: Bytes,
        overwrite: bool,
        replication: Option<u32>,
    ) -> BoxFuture<'a, RemoteStorageResult<()>>;

    /// Appends bytes to an existing remote file (used by HDFS non-reused append flushes and
    /// DFS map-partition index flushes).
    fn append_bytes<'a>(
        &'a self,
        path: &'a str,
        data: Bytes,
    ) -> BoxFuture<'a, RemoteStorageResult<()>>;

    /// Returns `true` if `path` exists.
    fn exists<'a>(&'a self, path: &'a str) -> BoxFuture<'a, RemoteStorageResult<bool>>;

    /// Deletes `path` (ignoring missing files and returning `Ok(false)`).
    fn delete<'a>(
        &'a self,
        path: &'a str,
        recursive: bool,
    ) -> BoxFuture<'a, RemoteStorageResult<bool>>;

    /// Updates replication factor if supported by the backend.
    fn set_replication<'a>(
        &'a self,
        _path: &'a str,
        _replication: u32,
    ) -> BoxFuture<'a, RemoteStorageResult<bool>> {
        Box::pin(async { Ok(true) })
    }

    /// Returns the underlying [`HdfsClient`] if this adapter wraps HDFS.
    fn hdfs_client(&self) -> Option<Arc<HdfsClient>> {
        None
    }

    /// Returns the underlying [`S3Client`] if this adapter wraps S3.
    fn s3_client(&self) -> Option<Arc<S3Client>> {
        None
    }

    /// Returns an optional custom append sink for `path` (used when `hdfs_client()` is `None`
    /// and stream reuse is disabled, e.g., in unit tests).
    fn custom_append_sink(&self, _path: &str) -> Option<Arc<dyn DfsFlushSink>> {
        None
    }
}

/// [`DfsFileSystem`] adapter backed by [`HdfsClient`] (`hdfs-native`).
#[derive(Debug, Clone)]
pub struct HdfsFileSystemAdapter {
    client: Arc<HdfsClient>,
}

impl HdfsFileSystemAdapter {
    /// Wraps an [`HdfsClient`] as a [`DfsFileSystem`].
    pub fn new(client: Arc<HdfsClient>) -> Self {
        Self { client }
    }

    /// Returns the underlying [`HdfsClient`].
    #[inline]
    pub fn client(&self) -> &Arc<HdfsClient> {
        &self.client
    }
}

impl DfsFileSystem for HdfsFileSystemAdapter {
    fn storage_type(&self) -> StorageType {
        StorageType::Hdfs
    }

    fn create_empty<'a>(
        &'a self,
        path: &'a str,
        overwrite: bool,
        replication: Option<u32>,
    ) -> BoxFuture<'a, RemoteStorageResult<()>> {
        Box::pin(async move {
            let mut opts = HdfsWriteOptions::default().overwrite(overwrite);
            if let Some(rep) = replication.filter(|&r| r > 0) {
                opts = opts.replication(rep);
            }
            let mut writer = self.client.create(path, opts).await?;
            writer.close().await
        })
    }

    fn create_writer<'a>(
        &'a self,
        path: &'a str,
        overwrite: bool,
        replication: Option<u32>,
    ) -> BoxFuture<'a, RemoteStorageResult<DfsWriterHandle>> {
        Box::pin(async move {
            let mut opts = HdfsWriteOptions::default().overwrite(overwrite);
            if let Some(rep) = replication.filter(|&r| r > 0) {
                opts = opts.replication(rep);
            }
            let writer = self.client.create(path, opts).await?;
            Ok(DfsWriterHandle::Hdfs(Arc::new(tokio::sync::Mutex::new(
                writer,
            ))))
        })
    }

    fn write_file<'a>(
        &'a self,
        path: &'a str,
        data: Bytes,
        overwrite: bool,
        replication: Option<u32>,
    ) -> BoxFuture<'a, RemoteStorageResult<()>> {
        Box::pin(async move {
            let mut opts = HdfsWriteOptions::default().overwrite(overwrite);
            if let Some(rep) = replication.filter(|&r| r > 0) {
                opts = opts.replication(rep);
            }
            let mut writer = self.client.create(path, opts).await?;
            if !data.is_empty() {
                writer.write(data).await?;
            }
            writer.close().await
        })
    }

    fn append_bytes<'a>(
        &'a self,
        path: &'a str,
        data: Bytes,
    ) -> BoxFuture<'a, RemoteStorageResult<()>> {
        Box::pin(async move {
            if !data.is_empty() {
                self.client.append_bytes(path, data).await?;
            }
            Ok(())
        })
    }

    fn exists<'a>(&'a self, path: &'a str) -> BoxFuture<'a, RemoteStorageResult<bool>> {
        Box::pin(async move { self.client.exists(path).await })
    }

    fn delete<'a>(
        &'a self,
        path: &'a str,
        recursive: bool,
    ) -> BoxFuture<'a, RemoteStorageResult<bool>> {
        Box::pin(async move { self.client.delete(path, recursive).await })
    }

    fn set_replication<'a>(
        &'a self,
        path: &'a str,
        replication: u32,
    ) -> BoxFuture<'a, RemoteStorageResult<bool>> {
        Box::pin(async move { self.client.set_replication(path, replication).await })
    }

    fn hdfs_client(&self) -> Option<Arc<HdfsClient>> {
        Some(Arc::clone(&self.client))
    }
}

/// [`DfsFileSystem`] adapter backed by [`S3Client`] (pure-Rust `rustls` S3 client).
#[derive(Debug, Clone)]
pub struct S3FileSystemAdapter {
    client: Arc<S3Client>,
    storage_type: StorageType,
}

impl S3FileSystemAdapter {
    /// Wraps an [`S3Client`] for [`StorageType::S3`].
    pub fn new(client: Arc<S3Client>) -> Self {
        Self {
            client,
            storage_type: StorageType::S3,
        }
    }

    /// Wraps an S3-compatible [`S3Client`] for [`StorageType::Oss`].
    pub fn for_oss(client: Arc<S3Client>) -> Self {
        Self {
            client,
            storage_type: StorageType::Oss,
        }
    }

    /// Returns the underlying [`S3Client`].
    #[inline]
    pub fn client(&self) -> &Arc<S3Client> {
        &self.client
    }
}

impl DfsFileSystem for S3FileSystemAdapter {
    fn storage_type(&self) -> StorageType {
        self.storage_type
    }

    fn create_empty<'a>(
        &'a self,
        path: &'a str,
        _overwrite: bool,
        _replication: Option<u32>,
    ) -> BoxFuture<'a, RemoteStorageResult<()>> {
        Box::pin(async move {
            self.client.put_object(path, Bytes::new()).await?;
            Ok(())
        })
    }

    fn create_writer<'a>(
        &'a self,
        _path: &'a str,
        _overwrite: bool,
        _replication: Option<u32>,
    ) -> BoxFuture<'a, RemoteStorageResult<DfsWriterHandle>> {
        Box::pin(async { Ok(DfsWriterHandle::None) })
    }

    fn write_file<'a>(
        &'a self,
        path: &'a str,
        data: Bytes,
        _overwrite: bool,
        _replication: Option<u32>,
    ) -> BoxFuture<'a, RemoteStorageResult<()>> {
        Box::pin(async move {
            self.client.put_object(path, data).await?;
            Ok(())
        })
    }

    fn append_bytes<'a>(
        &'a self,
        path: &'a str,
        data: Bytes,
    ) -> BoxFuture<'a, RemoteStorageResult<()>> {
        Box::pin(async move {
            if data.is_empty() {
                return Ok(());
            }
            let existing = match self.client.get_object(path).await {
                Ok(b) => b,
                Err(err) if err.is_not_found() => Bytes::new(),
                Err(err) => return Err(err),
            };
            let mut combined = BytesMut::with_capacity(existing.len() + data.len());
            combined.extend_from_slice(&existing);
            combined.extend_from_slice(&data);
            self.client.put_object(path, combined.freeze()).await?;
            Ok(())
        })
    }

    fn exists<'a>(&'a self, path: &'a str) -> BoxFuture<'a, RemoteStorageResult<bool>> {
        Box::pin(async move { self.client.exists(path).await })
    }

    fn delete<'a>(
        &'a self,
        path: &'a str,
        _recursive: bool,
    ) -> BoxFuture<'a, RemoteStorageResult<bool>> {
        Box::pin(async move {
            match self.client.delete_object(path).await {
                Ok(()) => Ok(true),
                Err(err) if err.is_not_found() => Ok(false),
                Err(err) => Err(err),
            }
        })
    }

    fn s3_client(&self) -> Option<Arc<S3Client>> {
        Some(Arc::clone(&self.client))
    }
}

// ============================================================================
// TierWriterHelper
// ============================================================================

/// Pure-Rust factory helpers for S3 and OSS multipart upload handlers.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.storage.TierWriterHelper`,
/// replacing JVM reflective `DynConstructors` with direct pure-Rust `rustls` clients.
pub struct TierWriterHelper;

impl TierWriterHelper {
    /// Creates shared S3 multipart upload client state from [`CelebornConf`].
    pub fn get_s3_multipart_upload_handler_shared_state(
        conf: &CelebornConf,
    ) -> RemoteStorageResult<Option<Arc<S3MultipartUploadHandlerSharedState>>> {
        S3Client::from_celeborn_conf(conf).map(|opt| opt.map(Arc::new))
    }

    /// Creates shared S3 multipart upload client state with explicit bucket and retry parameters,
    /// mirroring `TierWriterHelper.getS3MultipartUploadHandlerSharedState`.
    pub fn get_s3_multipart_upload_handler_shared_state_with_retries(
        mut config: S3ClientConfig,
        bucket_name: impl Into<String>,
        max_retries: i32,
        base_delay_ms: i32,
        max_backoff_ms: i32,
    ) -> RemoteStorageResult<Arc<S3MultipartUploadHandlerSharedState>> {
        let bucket = bucket_name.into();
        if !bucket.is_empty() {
            config.bucket = bucket;
        }
        config.max_retries = max_retries;
        config.base_delay_ms = base_delay_ms;
        config.max_backoff_ms = max_backoff_ms;
        S3Client::from_config(config).map(Arc::new)
    }

    /// Creates an [`S3MultipartUploadHandler`] sharing the connection pool and config of
    /// `shared_state` for `key_or_path` (either a relative key or an `s3://`/`s3a://` URI).
    ///
    /// Mirrors `TierWriterHelper.getS3MultipartUploadHandler`.
    pub fn get_s3_multipart_upload_handler(
        shared_state: &S3MultipartUploadHandlerSharedState,
        key_or_path: &str,
    ) -> RemoteStorageResult<Arc<S3MultipartUploadHandler>> {
        shared_state
            .new_multipart_upload_handler(key_or_path)
            .map(Arc::new)
    }

    /// Creates an OSS multipart upload handler backed by the pure-Rust S3-compatible client.
    ///
    /// Mirrors `TierWriterHelper.getOssMultipartUploadHandler`.
    pub fn get_oss_multipart_upload_handler(
        oss_endpoint: &str,
        bucket_name: &str,
        oss_access_key: &str,
        oss_secret_key: &str,
        key_or_path: &str,
    ) -> RemoteStorageResult<Arc<dyn MultipartUploadHandler>> {
        if bucket_name.trim().is_empty() {
            return Err(RemoteStorageError::InvalidConfig(
                "OSS bucket name must not be empty".to_string(),
            ));
        }
        let endpoint = if oss_endpoint.contains("://") {
            oss_endpoint.to_string()
        } else {
            format!("https://{oss_endpoint}")
        };
        let key = Self::extract_object_key(key_or_path, Some(bucket_name))
            .map_err(|e| RemoteStorageError::InvalidPath(e.to_string()))?;
        let config = S3ClientConfig {
            dir: format!("oss://{bucket_name}"),
            bucket: bucket_name.to_string(),
            prefix: String::new(),
            endpoint: Some(endpoint),
            region: "oss".to_string(),
            access_key: if oss_access_key.is_empty() {
                None
            } else {
                Some(oss_access_key.to_string())
            },
            secret_key: if oss_secret_key.is_empty() {
                None
            } else {
                Some(oss_secret_key.to_string())
            },
            session_token: None,
            path_style_access: false,
            max_retries: 3,
            base_delay_ms: 100,
            max_backoff_ms: 20_000,
            properties: BTreeMap::new(),
        };
        let client = S3Client::from_config(config)?;
        Ok(Arc::new(S3MultipartUploadHandler::new(client, key)))
    }

    /// Extracts the object key from an `s3://`, `s3a://`, `oss://`, or raw path string.
    pub fn extract_object_key(file_path: &str, bucket_name: Option<&str>) -> io::Result<String> {
        if file_path.starts_with("s3://") || file_path.starts_with("s3a://") {
            let (_bucket, key) = parse_s3_uri(file_path).map_err(remote_err_to_io)?;
            if key.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("object path '{file_path}' does not contain a key"),
                ));
            }
            return Ok(key);
        }
        if let Some(rest) = file_path.strip_prefix("oss://") {
            let key = match rest.find('/') {
                Some(idx) => rest[idx + 1..].trim_start_matches('/'),
                None => "",
            };
            if key.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("OSS path '{file_path}' does not contain a key"),
                ));
            }
            return Ok(key.to_string());
        }
        if let Some(bucket) = bucket_name.filter(|b| !b.is_empty()) {
            if let Some(idx) = file_path.find(bucket) {
                let start = idx + bucket.len();
                let key = file_path[start..].trim_start_matches('/');
                if !key.is_empty() {
                    return Ok(key.to_string());
                }
            }
        }
        let trimmed = file_path.trim_start_matches('/');
        if trimmed.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "object key must not be empty",
            ));
        }
        Ok(trimmed.to_string())
    }
}

// ============================================================================
// TierStorageManager Trait (StorageManager integration surface)
// ============================================================================

/// Result of allocating a disk or remote DFS file via [`TierStorageManager::create_disk_file`].
pub struct CreatedDiskFile {
    /// Asynchronous flusher serving the allocated file's tier/mount point.
    pub flusher: Arc<dyn Flusher>,
    /// Allocated metadata for the disk or DFS file.
    pub disk_file_info: Arc<DiskFileInfo>,
    /// Local working directory (present for `HDD`/`SSD`, `None` for `HDFS`/`S3`/`OSS`).
    pub working_dir: Option<PathBuf>,
    /// `true` when `flusher` is a local disk flusher (`LocalFlusher`).
    pub is_local_flusher: bool,
}

impl fmt::Debug for CreatedDiskFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CreatedDiskFile")
            .field("mount_point", &self.flusher.mount_point())
            .field("file_path", &self.disk_file_info.file_path())
            .field("storage_type", &self.disk_file_info.storage_type())
            .field("working_dir", &self.working_dir)
            .field("is_local_flusher", &self.is_local_flusher)
            .finish()
    }
}

/// Decoupled interface between [`StoragePolicy`] / [`TierWriter`] / [`PartitionDataWriter`]
/// and the concrete `StorageManager`.
pub trait TierStorageManager: Send + Sync {
    /// Returns `true` if any non-memory storage tier (`HDD`, `SSD`, `HDFS`, `S3`, `OSS`) is
    /// configured and available.
    fn local_or_dfs_storage_available(&self) -> bool;

    /// Allocates and registers a [`MemoryFileInfo`] for a new in-memory partition.
    fn create_memory_file_info(
        &self,
        app_id: &str,
        shuffle_id: i32,
        file_name: &str,
        user_identifier: &UserIdentifier,
        partition_type: PartitionType,
        partition_split_enabled: bool,
    ) -> io::Result<Arc<MemoryFileInfo>>;

    /// Allocates and registers a disk or DFS file along with its [`Flusher`] and local
    /// working directory.
    #[allow(clippy::too_many_arguments)]
    fn create_disk_file(
        &self,
        location: &PartitionLocation,
        app_id: &str,
        shuffle_id: i32,
        file_name: &str,
        user_identifier: &UserIdentifier,
        partition_type: PartitionType,
        partition_split_enabled: bool,
        override_storage_type: Option<StorageType>,
    ) -> io::Result<CreatedDiskFile>;

    /// Registers an active memory-tier [`PartitionDataWriter`].
    fn register_memory_partition_writer(
        &self,
        writer: Arc<PartitionDataWriter>,
        file_info: Arc<MemoryFileInfo>,
    );

    /// Unregisters a memory-tier writer and its [`MemoryFileInfo`] upon eviction.
    fn unregister_memory_partition_writer_and_file_info(
        &self,
        file_info: &Arc<MemoryFileInfo>,
        shuffle_key: &str,
        file_name: &str,
    );

    /// Registers an active disk/DFS [`PartitionDataWriter`] (and attaches it to `DeviceMonitor`
    /// for local disk files).
    fn register_disk_file_partition_writer(
        &self,
        writer: Arc<PartitionDataWriter>,
        working_dir: Option<&Path>,
        file_info: Arc<DiskFileInfo>,
    );

    /// Unregisters a disk/DFS [`PartitionDataWriter`] and its [`DiskFileInfo`] (for example,
    /// when rolling back a failed tier eviction or failed tier writer creation).
    fn unregister_disk_file_partition_writer_and_file_info(
        &self,
        shuffle_key: &str,
        file_name: &str,
        working_dir: Option<&Path>,
        file_info: &Arc<DiskFileInfo>,
    ) {
        let _ = (shuffle_key, file_name, working_dir, file_info);
    }

    /// Records a committed [`DiskFileInfo`] for crash recovery / committed-file tracking.
    fn notify_file_info_committed(
        &self,
        shuffle_key: &str,
        file_name: &str,
        file_info: Arc<DiskFileInfo>,
    );

    /// Updates eviction counters (`evictedFileCount`, `evictedLocalFileCount`,
    /// `evictedDfsFileCount`) after a memory file evicts to `target_storage_type`.
    fn record_evicted_file(&self, _target_storage_type: StorageType) {}

    /// Returns the configured remote [`DfsFileSystem`] for `storage_type`, if available.
    fn dfs_file_system(&self, _storage_type: StorageType) -> Option<Arc<dyn DfsFileSystem>> {
        None
    }

    /// Returns the shared S3 multipart upload client state, if configured.
    fn s3_multipart_upload_shared_state(&self) -> Option<Arc<S3MultipartUploadHandlerSharedState>> {
        None
    }

    /// Creates a [`MultipartUploadHandler`] for an S3 partition file path.
    ///
    /// Default implementation uses [`Self::s3_multipart_upload_shared_state`] and
    /// [`TierWriterHelper::get_s3_multipart_upload_handler`].
    fn create_s3_multipart_upload_handler(
        &self,
        file_path: &str,
    ) -> io::Result<Arc<dyn MultipartUploadHandler>> {
        let shared = self.s3_multipart_upload_shared_state().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                "S3 multipart upload shared state is not configured",
            )
        })?;
        let handler = TierWriterHelper::get_s3_multipart_upload_handler(&shared, file_path)
            .map_err(remote_err_to_io)?;
        Ok(handler)
    }

    /// Creates a [`MultipartUploadHandler`] for an OSS partition file path.
    fn create_oss_multipart_upload_handler(
        &self,
        file_path: &str,
    ) -> io::Result<Arc<dyn MultipartUploadHandler>> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            format!("OSS multipart upload handler is not configured for {file_path}"),
        ))
    }
}

// ============================================================================
// PartitionEvent & PartitionMetaHandler
// ============================================================================

/// Control events delivered to [`PartitionMetaHandler::handle_event`].
///
/// Mirrors the four protobuf messages handled by `PartitionMetaHandler.scala`:
/// `PbPushDataHandShake`, `PbRegionStart`, `PbSegmentStart`, and `PbRegionFinish`.
#[derive(Debug, Clone, PartialEq)]
pub enum PartitionEvent {
    PushDataHandShake(PbPushDataHandShake),
    RegionStart(PbRegionStart),
    SegmentStart(PbSegmentStart),
    RegionFinish(PbRegionFinish),
}

impl From<PbPushDataHandShake> for PartitionEvent {
    #[inline]
    fn from(pb: PbPushDataHandShake) -> Self {
        Self::PushDataHandShake(pb)
    }
}

impl From<PbRegionStart> for PartitionEvent {
    #[inline]
    fn from(pb: PbRegionStart) -> Self {
        Self::RegionStart(pb)
    }
}

impl From<PbSegmentStart> for PartitionEvent {
    #[inline]
    fn from(pb: PbSegmentStart) -> Self {
        Self::SegmentStart(pb)
    }
}

impl From<PbRegionFinish> for PartitionEvent {
    #[inline]
    fn from(pb: PbRegionFinish) -> Self {
        Self::RegionFinish(pb)
    }
}

/// Per-partition metadata lifecycle handler for reduce, map, and segment-map partitions.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.storage.PartitionMetaHandler`.
pub trait PartitionMetaHandler: Send + Sync {
    /// Handles map-partition protocol events (`PushDataHandShake`, `RegionStart`,
    /// `SegmentStart`, `RegionFinish`). No-op for reduce partitions.
    fn handle_event(&self, event: &PartitionEvent) -> io::Result<()>;

    /// Invoked under `flush_lock` before appending `bytes` to the flush buffer.
    fn before_write(&self, bytes: &[u8]) -> io::Result<()>;

    /// Invoked after `size` bytes have been accepted into the flush buffer.
    fn after_write(&self, size: usize) -> io::Result<()>;

    /// Updates flushed byte length and chunk boundaries when `size` bytes are submitted for flush.
    fn after_flush(&self, size: usize);

    /// Cleans up auxiliary index handles/buffers before writer destruction.
    fn before_destroy(&self);

    /// Finalizes trailing chunk offsets (reduce) or flushes and closes index files (map).
    fn after_close(&self) -> io::Result<()>;

    /// Returns a snapshot of the `RoaringBitmap` of map IDs written when `range_read_filter`
    /// is enabled on a reduce partition; `None` otherwise.
    fn get_map_id_bitmap(&self) -> Option<RoaringBitmap>;

    /// Merges an existing `map_id_bitmap` into this handler (used during memory-tier eviction
    /// so pre-eviction map IDs are preserved).
    fn merge_map_id_bitmap(&self, _other: &RoaringBitmap) {}

    /// Waits up to `timeout` for the active map-partition region to finish.
    /// Always returns `true` for reduce partitions.
    fn check_partition_region_finished(&self, _timeout: Duration) -> bool {
        true
    }

    /// Downcast helper for inspecting concrete handler implementations.
    fn as_any(&self) -> &dyn Any;
}

/// Metadata handler for reduce partitions (`PartitionType::Reduce`).
///
/// Tracks chunk boundary offsets on [`ReduceFileMeta`] and optionally records native-endian
/// `map_id`s into a [`RoaringBitmap`] when `range_read_filter` is enabled.
///
/// Mirrors `ReducePartitionMetaHandler` (`PartitionMetaHandler.scala`).
pub struct ReducePartitionMetaHandler {
    range_read_filter: bool,
    file_info: WriterFileInfo,
    map_id_bitmap: Option<Mutex<RoaringBitmap>>,
}

impl fmt::Debug for ReducePartitionMetaHandler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReducePartitionMetaHandler")
            .field("range_read_filter", &self.range_read_filter)
            .field("file_path", &self.file_info.file_path())
            .field("file_length", &self.file_info.file_length())
            .finish()
    }
}

impl ReducePartitionMetaHandler {
    /// Creates a new [`ReducePartitionMetaHandler`].
    pub fn new(range_read_filter: bool, file_info: WriterFileInfo) -> Self {
        let map_id_bitmap = if range_read_filter {
            Some(Mutex::new(RoaringBitmap::new()))
        } else {
            None
        };
        Self {
            range_read_filter,
            file_info,
            map_id_bitmap,
        }
    }

    #[inline]
    pub fn range_read_filter(&self) -> bool {
        self.range_read_filter
    }

    #[inline]
    pub fn file_info(&self) -> &WriterFileInfo {
        &self.file_info
    }

    fn is_chunk_offset_valid(&self) -> bool {
        match self.file_info.reduce_file_meta() {
            Some(meta) => meta.last_chunk_offset() == Some(self.file_info.file_length()),
            None => true,
        }
    }
}

impl PartitionMetaHandler for ReducePartitionMetaHandler {
    fn handle_event(&self, _event: &PartitionEvent) -> io::Result<()> {
        Ok(())
    }

    fn before_write(&self, bytes: &[u8]) -> io::Result<()> {
        if let Some(ref bitmap_lock) = self.map_id_bitmap {
            if bytes.len() < 4 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "Truncated reduce batch header: expected at least 4 bytes for mapId, got {}",
                        bytes.len()
                    ),
                ));
            }
            // Mirrors Platform.getInt(header, Platform.BYTE_ARRAY_OFFSET) (native-endian).
            let map_id = i32::from_ne_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
            bitmap_lock.lock().insert(map_id as u32);
        }
        Ok(())
    }

    fn after_write(&self, _size: usize) -> io::Result<()> {
        Ok(())
    }

    fn after_flush(&self, size: usize) {
        self.file_info.update_bytes_flushed(size as i64);
    }

    fn before_destroy(&self) {}

    fn after_close(&self) -> io::Result<()> {
        if !self.is_chunk_offset_valid() {
            if let Some(reduce_meta) = self.file_info.reduce_file_meta() {
                reduce_meta.update_chunk_offset(self.file_info.file_length(), true);
            }
        }
        Ok(())
    }

    fn get_map_id_bitmap(&self) -> Option<RoaringBitmap> {
        self.map_id_bitmap.as_ref().map(|bm| bm.lock().clone())
    }

    fn merge_map_id_bitmap(&self, other: &RoaringBitmap) {
        if let Some(ref bitmap_lock) = self.map_id_bitmap {
            let mut guard = bitmap_lock.lock();
            *guard |= other;
        }
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct MapPartitionMetaState {
    num_subpartitions: usize,
    current_data_region_index: i32,
    is_broadcast_region: bool,
    num_subpartition_bytes: Vec<i64>,
    index_buffer: Option<Vec<u8>>,
    index_buffer_capacity: usize,
    current_subpartition: i32,
    total_bytes: i64,
    region_starting_offset: i64,
    index_file: Option<File>,
}

/// Metadata handler for map partitions (`PartitionType::Map`, non-segment-granular).
///
/// Parses 16-byte big-endian map record headers, enforces non-decreasing sub-partition order
/// within each data region, and writes big-endian `[fileOffset: i64][size: i64]` region index
/// entries to the companion `.index` file (local disk or DFS).
///
/// Mirrors `MapPartitionMetaHandler` (`PartitionMetaHandler.scala`).
pub struct MapPartitionMetaHandler {
    disk_file_info: Arc<DiskFileInfo>,
    file_meta: MapFileMeta,
    notifier: Arc<FlushNotifier>,
    dfs_fs: Option<Arc<dyn DfsFileSystem>>,
    runtime_handle: Option<tokio::runtime::Handle>,
    is_region_finished: AtomicBool,
    region_cv_mu: Mutex<()>,
    region_cv: Condvar,
    state: Mutex<MapPartitionMetaState>,
}

impl fmt::Debug for MapPartitionMetaHandler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.state.lock();
        f.debug_struct("MapPartitionMetaHandler")
            .field("file_path", &self.disk_file_info.file_path())
            .field("num_subpartitions", &state.num_subpartitions)
            .field(
                "current_data_region_index",
                &state.current_data_region_index,
            )
            .field("is_broadcast_region", &state.is_broadcast_region)
            .field("current_subpartition", &state.current_subpartition)
            .field("total_bytes", &state.total_bytes)
            .field(
                "is_region_finished",
                &self.is_region_finished.load(Ordering::Acquire),
            )
            .finish()
    }
}

impl MapPartitionMetaHandler {
    /// Creates a new [`MapPartitionMetaHandler`] and initializes its `.index` file.
    pub fn new(
        disk_file_info: Arc<DiskFileInfo>,
        notifier: Arc<FlushNotifier>,
        dfs_fs: Option<Arc<dyn DfsFileSystem>>,
        runtime_handle: Option<tokio::runtime::Handle>,
    ) -> io::Result<Self> {
        let file_meta = disk_file_info.map_file_meta().map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("MapPartitionMetaHandler requires MapFileMeta: {e}"),
            )
        })?;
        let index_file =
            Self::create_index_file(&disk_file_info, dfs_fs.as_ref(), runtime_handle.as_ref())?;
        Ok(Self {
            disk_file_info,
            file_meta,
            notifier,
            dfs_fs,
            runtime_handle,
            is_region_finished: AtomicBool::new(true),
            region_cv_mu: Mutex::new(()),
            region_cv: Condvar::new(),
            state: Mutex::new(MapPartitionMetaState {
                num_subpartitions: 0,
                current_data_region_index: 0,
                is_broadcast_region: false,
                num_subpartition_bytes: Vec::new(),
                index_buffer: None,
                index_buffer_capacity: 0,
                current_subpartition: 0,
                total_bytes: 0,
                region_starting_offset: 0,
                index_file,
            }),
        })
    }

    fn create_index_file(
        disk_file_info: &DiskFileInfo,
        dfs_fs: Option<&Arc<dyn DfsFileSystem>>,
        runtime_handle: Option<&tokio::runtime::Handle>,
    ) -> io::Result<Option<File>> {
        if !disk_file_info.is_dfs() {
            let index_path = disk_file_info.index_path();
            let file = FileChannelUtils::create_writable_file(&index_path)?;
            Ok(Some(file))
        } else {
            let fs = dfs_fs.ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    format!(
                        "DFS filesystem not configured for map index file {}",
                        disk_file_info.dfs_index_path()
                    ),
                )
            })?;
            let dfs_index_path = disk_file_info.dfs_index_path();
            let create_once = || {
                let fs_clone = Arc::clone(fs);
                let path_clone = dfs_index_path.clone();
                block_on_remote(runtime_handle, async move {
                    fs_clone
                        .create_empty(&path_clone, true, None)
                        .await
                        .map_err(remote_err_to_io)
                })
            };
            if let Err(first_err) = create_once() {
                warn!(
                    path = %dfs_index_path,
                    error = %first_err,
                    "Create DFS map index file failed; retrying after 10ms"
                );
                thread::sleep(Duration::from_millis(DFS_CREATE_RETRY_SLEEP_MS));
                create_once()?;
            }
            Ok(None)
        }
    }

    fn allocate_index_buffer_capacity(num_subpartitions: usize) -> usize {
        if num_subpartitions == 0 {
            return 0;
        }
        let index_region_size = num_subpartitions.saturating_mul(MAP_INDEX_ENTRY_BYTES);
        if index_region_size >= MIN_MAP_INDEX_BUFFER_SIZE {
            return index_region_size;
        }
        let num_regions = MIN_MAP_INDEX_BUFFER_SIZE.div_ceil(index_region_size);
        num_regions.saturating_mul(index_region_size)
    }

    /// Initializes sub-partition tracking from `PbPushDataHandShake`.
    pub fn push_data_handshake(&self, num_subpartitions: i32, buffer_size: i32) -> io::Result<()> {
        if num_subpartitions < 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("Invalid negative numSubpartitions: {num_subpartitions}"),
            ));
        }
        debug!(
            file_path = %self.disk_file_info.file_path(),
            num_subpartitions,
            buffer_size,
            "FileWriter pushDataHandShake"
        );
        let mut state = self.state.lock();
        state.num_subpartitions = num_subpartitions as usize;
        state.num_subpartition_bytes = vec![0i64; num_subpartitions as usize];
        self.file_meta.set_buffer_size(buffer_size);
        self.file_meta.set_num_sub_partitions(num_subpartitions);
        Ok(())
    }

    /// Starts a new map data region.
    pub fn region_start(&self, current_data_region_index: i32, is_broadcast_region: bool) {
        debug!(
            file_path = %self.disk_file_info.file_path(),
            current_data_region_index,
            is_broadcast_region,
            "FileWriter regionStart"
        );
        let mut state = self.state.lock();
        state.current_subpartition = 0;
        state.current_data_region_index = current_data_region_index;
        state.is_broadcast_region = is_broadcast_region;
    }

    /// Completes the current data region, appending big-endian `(offset, size)` entries to the
    /// region index buffer and flushing when the index buffer fills.
    pub fn region_finish(&self) -> io::Result<()> {
        debug!(
            file_path = %self.disk_file_info.file_path(),
            "FileWriter regionFinish"
        );
        let mut state = self.state.lock();
        if state.region_starting_offset == state.total_bytes {
            return Ok(());
        }
        let num_subpartitions = state.num_subpartitions;
        if num_subpartitions == 0 {
            state.region_starting_offset = state.total_bytes;
            self.set_region_finished(true);
            return Ok(());
        }
        if state.index_buffer.is_none() {
            let cap = Self::allocate_index_buffer_capacity(num_subpartitions);
            state.index_buffer_capacity = cap;
            state.index_buffer = Some(Vec::with_capacity(cap));
        }

        let is_broadcast = state.is_broadcast_region;
        let broadcast_size = state.num_subpartition_bytes.first().copied().unwrap_or(0);
        let mut file_offset = state.region_starting_offset;
        let mut region_bytes = Vec::with_capacity(num_subpartitions * MAP_INDEX_ENTRY_BYTES);
        for &sz in state.num_subpartition_bytes.iter().take(num_subpartitions) {
            region_bytes.extend_from_slice(&file_offset.to_be_bytes());
            if !is_broadcast {
                region_bytes.extend_from_slice(&sz.to_be_bytes());
                file_offset = file_offset.saturating_add(sz);
            } else {
                region_bytes.extend_from_slice(&broadcast_size.to_be_bytes());
            }
        }

        if let Some(ref mut buf) = state.index_buffer {
            buf.extend_from_slice(&region_bytes);
            if buf.len() >= state.index_buffer_capacity {
                self.flush_index_locked(&mut state)?;
            }
        }

        state.region_starting_offset = state.total_bytes;
        state.num_subpartition_bytes.fill(0);
        drop(state);
        self.set_region_finished(true);
        Ok(())
    }

    fn flush_index_locked(&self, state: &mut MapPartitionMetaState) -> io::Result<()> {
        let has_data = state
            .index_buffer
            .as_ref()
            .is_some_and(|buf| !buf.is_empty());
        if !has_data {
            return Ok(());
        }
        let start = Instant::now();
        debug!(index_path = %self.disk_file_info.index_path(), "flushIndex start");
        self.notifier.check_exception()?;

        let bytes_to_write = state
            .index_buffer
            .as_mut()
            .map(|buf| {
                let out = buf.clone();
                buf.clear();
                out
            })
            .unwrap_or_default();

        if !bytes_to_write.is_empty() {
            if let Some(ref mut file) = state.index_file {
                file.write_all(&bytes_to_write)?;
            } else if self.disk_file_info.is_dfs() {
                if let Some(ref fs) = self.dfs_fs {
                    let fs_clone = Arc::clone(fs);
                    let index_path = self.disk_file_info.dfs_index_path();
                    let payload = Bytes::from(bytes_to_write);
                    block_on_remote(self.runtime_handle.as_ref(), async move {
                        fs_clone
                            .append_bytes(&index_path, payload)
                            .await
                            .map_err(remote_err_to_io)
                    })?;
                }
            }
        }
        debug!(
            index_path = %self.disk_file_info.index_path(),
            cost_ms = start.elapsed().as_millis() as u64,
            "flushIndex end"
        );
        Ok(())
    }

    /// Returns the underlying [`MapFileMeta`].
    #[inline]
    pub fn file_meta(&self) -> &MapFileMeta {
        &self.file_meta
    }

    /// Returns the current sub-partition index within the active region.
    pub fn current_subpartition(&self) -> i32 {
        self.state.lock().current_subpartition
    }

    /// Updates the current sub-partition index.
    pub fn set_current_subpartition(&self, current_subpartition: i32) {
        self.state.lock().current_subpartition = current_subpartition;
    }

    /// Returns a snapshot of per-subpartition byte counts in the active region.
    pub fn num_subpartition_bytes(&self) -> Vec<i64> {
        self.state.lock().num_subpartition_bytes.clone()
    }

    /// Returns total data bytes written across all regions so far.
    pub fn total_bytes(&self) -> i64 {
        self.state.lock().total_bytes
    }

    /// Updates total bytes written.
    pub fn set_total_bytes(&self, total_bytes: i64) {
        self.state.lock().total_bytes = total_bytes;
    }

    /// Returns whether the current region is marked finished.
    #[inline]
    pub fn is_region_finished(&self) -> bool {
        self.is_region_finished.load(Ordering::Acquire)
    }

    /// Sets the region-finished flag and wakes any waiter in `check_partition_region_finished`.
    pub fn set_region_finished(&self, region_finished: bool) {
        self.is_region_finished
            .store(region_finished, Ordering::Release);
        if region_finished {
            let _guard = self.region_cv_mu.lock();
            self.region_cv.notify_all();
        }
    }

    /// Parses the 16-byte big-endian map record header and validates ordering + bounds,
    /// updating per-subpartition and total byte counters.
    fn record_map_write_header(&self, bytes: &[u8]) -> io::Result<MapRecordHeader> {
        let header = MapRecordHeader::decode(bytes).map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Invalid map record header: {e}"),
            )
        })?;
        let partition_id = header.sub_partition_id;
        let mut state = self.state.lock();
        if partition_id < 0 || (partition_id as usize) >= state.num_subpartition_bytes.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "SubPartitionId {partition_id} out of bounds (numSubpartitions={})",
                    state.num_subpartition_bytes.len()
                ),
            ));
        }
        if partition_id < state.current_subpartition {
            return Err(io::Error::other(format!(
                "Must writing data in reduce partition index order, but now partitionId is {} and pre partitionId is {}",
                partition_id, state.current_subpartition
            )));
        }
        if partition_id > state.current_subpartition {
            state.current_subpartition = partition_id;
        }
        let length = bytes.len() as i64;
        state.total_bytes = state.total_bytes.saturating_add(length);
        state.num_subpartition_bytes[partition_id as usize] =
            state.num_subpartition_bytes[partition_id as usize].saturating_add(length);
        Ok(header)
    }

    fn flush_and_close_index(&self) -> io::Result<()> {
        let mut state = self.state.lock();
        self.flush_index_locked(&mut state)?;
        if let Some(mut file) = state.index_file.take() {
            file.flush()?;
        }
        Ok(())
    }

    fn destroy_index(&self) {
        let mut state = self.state.lock();
        state.index_buffer = None;
        if let Some(file) = state.index_file.take() {
            drop(file);
        }
    }
}

impl PartitionMetaHandler for MapPartitionMetaHandler {
    fn handle_event(&self, event: &PartitionEvent) -> io::Result<()> {
        match event {
            PartitionEvent::PushDataHandShake(pb) => {
                self.push_data_handshake(pb.num_partitions, pb.buffer_size)
            }
            PartitionEvent::RegionStart(pb) => {
                self.region_start(pb.current_region_index, pb.is_broadcast);
                Ok(())
            }
            PartitionEvent::RegionFinish(_) => self.region_finish(),
            PartitionEvent::SegmentStart(_) => Ok(()),
        }
    }

    fn before_write(&self, bytes: &[u8]) -> io::Result<()> {
        let header = self.record_map_write_header(bytes)?;
        debug!(
            file_path = %self.disk_file_info.file_path(),
            partition_id = header.sub_partition_id,
            attempt_id = header.attempt_id,
            batch_id = header.batch_id,
            size = header.data_length,
            "map partition beforeWrite"
        );
        Ok(())
    }

    fn after_write(&self, _size: usize) -> io::Result<()> {
        self.set_region_finished(false);
        Ok(())
    }

    fn after_flush(&self, size: usize) {
        self.disk_file_info.update_bytes_flushed(size as i64);
    }

    fn before_destroy(&self) {
        self.destroy_index();
    }

    fn after_close(&self) -> io::Result<()> {
        self.flush_and_close_index()
    }

    fn get_map_id_bitmap(&self) -> Option<RoaringBitmap> {
        None
    }

    fn check_partition_region_finished(&self, timeout: Duration) -> bool {
        if self.is_region_finished() {
            return true;
        }
        let deadline = Instant::now() + timeout;
        let mut guard = self.region_cv_mu.lock();
        while !self.is_region_finished() {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            self.region_cv.wait_until(&mut guard, deadline);
        }
        true
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct SegmentMetaState {
    sub_partition_has_start_segment: HashMap<i32, bool>,
    sub_partition_buffer_index: Vec<i32>,
    last_data_header: Option<MapRecordHeader>,
}

/// Metadata handler for segment-granular map partitions (`isSegmentGranularityVisible = true`).
///
/// Extends [`MapPartitionMetaHandler`] to handle [`PbSegmentStart`], ensure each sub-partition
/// has started a segment before writes arrive, record the first buffer index of every segment
/// into [`MapFileMeta`], and mark `MapFileMeta::is_writer_closed` on close.
///
/// Mirrors `SegmentMapPartitionMetaHandler` (`PartitionMetaHandler.scala`).
pub struct SegmentMapPartitionMetaHandler {
    base: MapPartitionMetaHandler,
    segment_state: Mutex<SegmentMetaState>,
}

impl fmt::Debug for SegmentMapPartitionMetaHandler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SegmentMapPartitionMetaHandler")
            .field("base", &self.base)
            .finish()
    }
}

impl SegmentMapPartitionMetaHandler {
    /// Creates a new [`SegmentMapPartitionMetaHandler`].
    pub fn new(
        disk_file_info: Arc<DiskFileInfo>,
        notifier: Arc<FlushNotifier>,
        dfs_fs: Option<Arc<dyn DfsFileSystem>>,
        runtime_handle: Option<tokio::runtime::Handle>,
    ) -> io::Result<Self> {
        let base = MapPartitionMetaHandler::new(disk_file_info, notifier, dfs_fs, runtime_handle)?;
        Ok(Self {
            base,
            segment_state: Mutex::new(SegmentMetaState {
                sub_partition_has_start_segment: HashMap::new(),
                sub_partition_buffer_index: Vec::new(),
                last_data_header: None,
            }),
        })
    }

    /// Borrows the underlying [`MapPartitionMetaHandler`].
    #[inline]
    pub fn base(&self) -> &MapPartitionMetaHandler {
        &self.base
    }

    /// Initializes segment tracking structures on handshake.
    pub fn push_data_handshake(&self, num_subpartitions: i32, buffer_size: i32) -> io::Result<()> {
        self.base
            .push_data_handshake(num_subpartitions, buffer_size)?;
        let mut seg = self.segment_state.lock();
        seg.sub_partition_buffer_index = vec![0i32; num_subpartitions as usize];
        self.base.file_meta.set_is_writer_closed(false);
        self.base.file_meta.set_segment_granularity_visible(true);
        Ok(())
    }

    /// Records the start of `segment_id` for `sub_partition_id`.
    pub fn segment_start(&self, sub_partition_id: i32, segment_id: i32) {
        self.base
            .file_meta
            .add_partition_segment_id(sub_partition_id, segment_id);
        self.segment_state
            .lock()
            .sub_partition_has_start_segment
            .insert(sub_partition_id, true);
    }

    /// Returns a snapshot of per-subpartition buffer counts (for testing/inspection).
    pub fn sub_partition_buffer_index(&self) -> Vec<i32> {
        self.segment_state.lock().sub_partition_buffer_index.clone()
    }
}

impl PartitionMetaHandler for SegmentMapPartitionMetaHandler {
    fn handle_event(&self, event: &PartitionEvent) -> io::Result<()> {
        match event {
            PartitionEvent::PushDataHandShake(pb) => {
                self.push_data_handshake(pb.num_partitions, pb.buffer_size)
            }
            PartitionEvent::RegionStart(pb) => {
                self.base
                    .region_start(pb.current_region_index, pb.is_broadcast);
                Ok(())
            }
            PartitionEvent::RegionFinish(_) => self.base.region_finish(),
            PartitionEvent::SegmentStart(pb) => {
                self.segment_start(pb.sub_partition_id, pb.segment_id);
                Ok(())
            }
        }
    }

    fn before_write(&self, bytes: &[u8]) -> io::Result<()> {
        let header = MapRecordHeader::decode(bytes).map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Invalid segment map record header: {e}"),
            )
        })?;
        let sub_partition_id = header.sub_partition_id;

        {
            let mut seg = self.segment_state.lock();
            seg.last_data_header = Some(header);
            if !seg
                .sub_partition_has_start_segment
                .contains_key(&sub_partition_id)
            {
                return Err(io::Error::other(format!(
                    "This partition may not start a segment: subPartitionId:{} attemptId:{} batchId:{} size:{}",
                    sub_partition_id, header.attempt_id, header.batch_id, header.data_length
                )));
            }
        }

        self.base.record_map_write_header(bytes)?;
        Ok(())
    }

    fn after_write(&self, size: usize) -> io::Result<()> {
        self.base.after_write(size)?;
        let mut seg = self.segment_state.lock();
        if let Some(header) = seg.last_data_header {
            let sub_partition_id = header.sub_partition_id;
            let idx = sub_partition_id as usize;
            if seg
                .sub_partition_has_start_segment
                .get(&sub_partition_id)
                .copied()
                .unwrap_or(false)
            {
                let segment_id = self
                    .base
                    .file_meta
                    .partition_writing_segment_id(sub_partition_id)
                    .ok_or_else(|| {
                        io::Error::other(format!(
                            "Missing writing segment id for subPartitionId:{sub_partition_id}"
                        ))
                    })?;
                let buf_index = seg
                    .sub_partition_buffer_index
                    .get(idx)
                    .copied()
                    .unwrap_or(0);
                self.base
                    .file_meta
                    .add_segment_id_and_first_buffer_index(sub_partition_id, buf_index, segment_id)
                    .map_err(|e| io::Error::other(e.to_string()))?;
                debug!(
                    partition_id = sub_partition_id,
                    buffer_index = buf_index,
                    segment_id,
                    file_path = %self.base.disk_file_info.file_path(),
                    attempt_id = header.attempt_id,
                    "Add a segment id"
                );
                // Only record the first buffer index for each started segment.
                seg.sub_partition_has_start_segment
                    .insert(sub_partition_id, false);
            }
            if let Some(counter) = seg.sub_partition_buffer_index.get_mut(idx) {
                *counter += 1;
            }
        }
        Ok(())
    }

    fn after_flush(&self, size: usize) {
        self.base.after_flush(size);
    }

    fn before_destroy(&self) {
        self.segment_state
            .lock()
            .sub_partition_has_start_segment
            .clear();
        self.base.before_destroy();
    }

    fn after_close(&self) -> io::Result<()> {
        self.segment_state
            .lock()
            .sub_partition_has_start_segment
            .clear();
        self.base.after_close()?;
        self.base.file_meta.set_is_writer_closed(true);
        Ok(())
    }

    fn get_map_id_bitmap(&self) -> Option<RoaringBitmap> {
        None
    }

    fn check_partition_region_finished(&self, timeout: Duration) -> bool {
        self.base.check_partition_region_finished(timeout)
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

// ============================================================================
// PartitionDataWriterContext
// ============================================================================

/// Configuration and runtime context shared across a [`PartitionDataWriter`] and its
/// underlying [`TierWriter`] instances (including across tier evictions).
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.storage.PartitionDataWriterContext`.
pub struct PartitionDataWriterContext {
    split_threshold: i64,
    partition_split_mode: PartitionSplitMode,
    range_read_filter: bool,
    partition_location: PartitionLocation,
    app_id: String,
    shuffle_id: i32,
    user_identifier: UserIdentifier,
    partition_split_enabled: bool,
    shuffle_key: String,
    partition_type: PartitionType,
    is_segment_granularity_visible: bool,
    working_dir: RwLock<Option<PathBuf>>,
    partition_data_writer: RwLock<Option<Weak<PartitionDataWriter>>>,
    device_monitor: RwLock<Option<Arc<dyn DeviceMonitor>>>,
    device_observer_id: Mutex<Option<ObserverId>>,
}

impl PartitionDataWriterContext {
    /// Creates a new [`PartitionDataWriterContext`].
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        split_threshold: i64,
        partition_split_mode: PartitionSplitMode,
        range_read_filter: bool,
        partition_location: PartitionLocation,
        app_id: impl Into<String>,
        shuffle_id: i32,
        user_identifier: UserIdentifier,
        partition_type: PartitionType,
        partition_split_enabled: bool,
        is_segment_granularity_visible: bool,
    ) -> Self {
        let app_id = app_id.into();
        let shuffle_key = make_shuffle_key(&app_id, shuffle_id);
        Self {
            split_threshold,
            partition_split_mode,
            range_read_filter,
            partition_location,
            app_id,
            shuffle_id,
            user_identifier,
            partition_split_enabled,
            shuffle_key,
            partition_type,
            is_segment_granularity_visible,
            working_dir: RwLock::new(None),
            partition_data_writer: RwLock::new(None),
            device_monitor: RwLock::new(None),
            device_observer_id: Mutex::new(None),
        }
    }

    #[inline]
    pub fn split_threshold(&self) -> i64 {
        self.split_threshold
    }

    #[inline]
    pub fn partition_split_mode(&self) -> PartitionSplitMode {
        self.partition_split_mode
    }

    #[inline]
    pub fn is_range_read_filter(&self) -> bool {
        self.range_read_filter
    }

    #[inline]
    pub fn partition_location(&self) -> &PartitionLocation {
        &self.partition_location
    }

    #[inline]
    pub fn app_id(&self) -> &str {
        &self.app_id
    }

    #[inline]
    pub fn shuffle_id(&self) -> i32 {
        self.shuffle_id
    }

    #[inline]
    pub fn user_identifier(&self) -> &UserIdentifier {
        &self.user_identifier
    }

    #[inline]
    pub fn is_partition_split_enabled(&self) -> bool {
        self.partition_split_enabled
    }

    #[inline]
    pub fn shuffle_key(&self) -> &str {
        &self.shuffle_key
    }

    #[inline]
    pub fn partition_type(&self) -> PartitionType {
        self.partition_type
    }

    #[inline]
    pub fn is_segment_granularity_visible(&self) -> bool {
        self.is_segment_granularity_visible
    }

    pub fn working_dir(&self) -> Option<PathBuf> {
        self.working_dir.read().clone()
    }

    pub fn set_working_dir(&self, working_dir: Option<PathBuf>) {
        *self.working_dir.write() = working_dir;
    }

    pub fn partition_data_writer(&self) -> Option<Arc<PartitionDataWriter>> {
        self.partition_data_writer
            .read()
            .as_ref()
            .and_then(Weak::upgrade)
    }

    pub fn set_partition_data_writer(&self, writer: &Arc<PartitionDataWriter>) {
        *self.partition_data_writer.write() = Some(Arc::downgrade(writer));
    }

    pub fn device_monitor(&self) -> Option<Arc<dyn DeviceMonitor>> {
        self.device_monitor.read().clone()
    }

    pub fn set_device_monitor(&self, device_monitor: Arc<dyn DeviceMonitor>) {
        *self.device_monitor.write() = Some(device_monitor);
    }

    pub fn device_observer_id(&self) -> Option<ObserverId> {
        *self.device_observer_id.lock()
    }

    pub fn set_device_observer_id(&self, id: Option<ObserverId>) {
        *self.device_observer_id.lock() = id;
    }
}

impl fmt::Debug for PartitionDataWriterContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PartitionDataWriterContext")
            .field("split_threshold", &self.split_threshold)
            .field("partition_split_mode", &self.partition_split_mode)
            .field("range_read_filter", &self.range_read_filter)
            .field("partition_location", &self.partition_location)
            .field("app_id", &self.app_id)
            .field("shuffle_id", &self.shuffle_id)
            .field("user_identifier", &self.user_identifier)
            .field("partition_split_enabled", &self.partition_split_enabled)
            .field("shuffle_key", &self.shuffle_key)
            .field("partition_type", &self.partition_type)
            .field(
                "is_segment_granularity_visible",
                &self.is_segment_granularity_visible,
            )
            .finish()
    }
}

impl fmt::Display for PartitionDataWriterContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "PartitionDataWriterContext{{splitThreshold={}, partitionSplitMode={}, rangeReadFilter={}, partitionLocation={}, appId='{}', shuffleId={}, userIdentifier={}, partitionSplitEnabled={}, shuffleKey='{}', partitionType={}, isSegmentGranularityVisible={}}}",
            self.split_threshold,
            self.partition_split_mode,
            self.range_read_filter,
            self.partition_location,
            self.app_id,
            self.shuffle_id,
            self.user_identifier,
            self.partition_split_enabled,
            self.shuffle_key,
            self.partition_type,
            self.is_segment_granularity_visible
        )
    }
}

// ============================================================================
// Batch-Aligned Chunk Offset Rebuilding Helper (for Memory-Tier Eviction)
// ============================================================================

/// Zero-copy cursor over [`FlushBuffer`] components for scanning 16-byte reduce batch headers
/// during memory-tier eviction without copying the full buffer.
struct FlushBufferCursor<'a> {
    components: &'a [Bytes],
    comp_idx: usize,
    comp_offset: usize,
    remaining: usize,
}

impl<'a> FlushBufferCursor<'a> {
    fn new(buf: &'a FlushBuffer) -> Self {
        Self {
            components: buf.components(),
            comp_idx: 0,
            comp_offset: 0,
            remaining: buf.readable_bytes(),
        }
    }

    #[inline]
    fn remaining(&self) -> usize {
        self.remaining
    }

    fn read_exact(&mut self, dst: &mut [u8]) -> io::Result<()> {
        if self.remaining < dst.len() {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!(
                    "Truncated batch header while rebuilding chunk offsets: need {} bytes, have {}",
                    dst.len(),
                    self.remaining
                ),
            ));
        }
        let mut written = 0usize;
        while written < dst.len() {
            let comp = &self.components[self.comp_idx];
            let avail = comp.len() - self.comp_offset;
            if avail == 0 {
                self.comp_idx += 1;
                self.comp_offset = 0;
                continue;
            }
            let take = avail.min(dst.len() - written);
            dst[written..written + take]
                .copy_from_slice(&comp[self.comp_offset..self.comp_offset + take]);
            self.comp_offset += take;
            self.remaining -= take;
            written += take;
            if self.comp_offset == comp.len() {
                self.comp_idx += 1;
                self.comp_offset = 0;
            }
        }
        Ok(())
    }

    fn skip(&mut self, mut n: usize) -> io::Result<()> {
        if self.remaining < n {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!(
                    "Truncated batch payload while rebuilding chunk offsets: need {n} bytes, have {}",
                    self.remaining
                ),
            ));
        }
        while n > 0 {
            let comp = &self.components[self.comp_idx];
            let avail = comp.len() - self.comp_offset;
            if avail == 0 {
                self.comp_idx += 1;
                self.comp_offset = 0;
                continue;
            }
            let take = avail.min(n);
            self.comp_offset += take;
            self.remaining -= take;
            n -= take;
            if self.comp_offset == comp.len() {
                self.comp_idx += 1;
                self.comp_offset = 0;
            }
        }
        Ok(())
    }
}

/// Scans `buf` batch-by-batch when `buf.readable_bytes() > chunk_size` on a reduce partition,
/// calling `meta_handler.after_flush(16 + compressed_size)` for each batch so chunk offsets
/// remain aligned to batch boundaries after memory-tier eviction.
fn rebuild_chunk_offsets_for_buffer(
    buf: &FlushBuffer,
    chunk_size: usize,
    is_reduce: bool,
    meta_handler: &dyn PartitionMetaHandler,
) -> io::Result<()> {
    let num_bytes = buf.readable_bytes();
    if num_bytes == 0 {
        return Ok(());
    }
    if !is_reduce || num_bytes <= chunk_size {
        meta_handler.after_flush(num_bytes);
        return Ok(());
    }

    let mut cursor = FlushBufferCursor::new(buf);
    let mut header_bytes = [0u8; BATCH_HEADER_SIZE];
    while cursor.remaining() > 0 {
        cursor.read_exact(&mut header_bytes)?;
        let header = ReduceBatchHeader::decode(&header_bytes).map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Corrupt reduce batch header during chunk-offset rebuild: {e}"),
            )
        })?;
        let compressed_size = header.compressed_size as usize;
        cursor.skip(compressed_size)?;
        meta_handler.after_flush(BATCH_HEADER_SIZE + compressed_size);
    }
    Ok(())
}

/// Encodes reduce chunk offsets in Java `DataOutputStream` big-endian format:
/// `[count: i32 BE][offset_0: i64 BE]...[offset_{count-1}: i64 BE]`.
fn encode_dfs_reduce_index(chunk_offsets: &[i64]) -> Bytes {
    let mut buf = BytesMut::with_capacity(4 + chunk_offsets.len() * 8);
    buf.put_i32(chunk_offsets.len() as i32);
    for &offset in chunk_offsets {
        buf.put_i64(offset);
    }
    buf.freeze()
}

/// Decodes a DFS reduce `.index` payload produced by [`encode_dfs_reduce_index`].
pub fn decode_dfs_reduce_index(bytes: &[u8]) -> io::Result<Vec<i64>> {
    if bytes.len() < 4 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "Truncated DFS reduce index: expected at least 4 bytes, got {}",
                bytes.len()
            ),
        ));
    }
    let count = BigEndian::read_i32(&bytes[0..4]);
    if count < 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Negative chunk offset count in DFS reduce index: {count}"),
        ));
    }
    let count_usize = count as usize;
    let expected_len = 4usize
        .checked_add(count_usize.saturating_mul(8))
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "DFS index length overflow"))?;
    if bytes.len() < expected_len {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "Truncated DFS reduce index: expected {expected_len} bytes, got {}",
                bytes.len()
            ),
        ));
    }
    let mut offsets = Vec::with_capacity(count_usize);
    for i in 0..count_usize {
        let start = 4 + i * 8;
        offsets.push(BigEndian::read_i64(&bytes[start..start + 8]));
    }
    Ok(offsets)
}

// ============================================================================
// TierWriter Trait & Shared Base Helpers
// ============================================================================

/// Common interface implemented by all storage tier writers (`MemoryTierWriter`,
/// `LocalTierWriter`, `DfsTierWriter`, `S3TierWriter`, and [`TierWriterKind`]).
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.storage.TierWriterBase`.
pub trait TierWriter: Send + Sync {
    /// Writes a shuffle data batch into this tier writer.
    fn write(&self, data: Bytes) -> io::Result<()>;

    /// Flushes currently buffered data to the underlying tier flusher.
    fn flush(&self, final_flush: bool, rebuild_chunk_offsets: bool) -> io::Result<()>;

    /// Returns `true` if this writer should be evicted to a lower tier before accepting more data.
    fn need_evict(&self) -> bool;

    /// Evicts buffered data from this writer into `target`.
    fn evict(&self, target: &TierWriterKind) -> io::Result<()>;

    /// Replaces the active flush buffer with `input_buffer` (used during eviction).
    fn swap_flush_buffer(&self, input_buffer: FlushBuffer);

    /// Drains pending writes/flushes, finalizes metadata/auxiliary files, and closes resources.
    /// Returns the committed file length in bytes.
    fn close(&self) -> io::Result<i64>;

    /// Destroys this writer, recording `err`, aborting in-flight remote multipart uploads,
    /// releasing buffers, and deleting local/remote files.
    fn destroy(&self, err: io::Error);

    /// Handles a previously recorded flush exception (e.g., aborting S3/OSS multipart uploads).
    fn handle_exception(&self);

    /// Returns `true` if this writer has been closed or destroyed.
    fn is_closed(&self) -> bool;

    /// Returns `true` if this DFS/S3 writer deleted its own file because its peer already committed.
    fn is_deleted(&self) -> bool {
        false
    }

    /// Returns the storage tier type of this writer.
    fn storage_type(&self) -> StorageType;

    /// Returns the active file metadata handle.
    fn file_info(&self) -> WriterFileInfo;

    /// Returns the associated [`PartitionMetaHandler`].
    fn meta_handler(&self) -> Arc<dyn PartitionMetaHandler>;

    /// Returns the underlying asynchronous [`Flusher`], or `None` for memory tier.
    fn flusher(&self) -> Option<Arc<dyn Flusher>>;

    /// Returns the shared [`FlushNotifier`].
    fn notifier(&self) -> &Arc<FlushNotifier>;

    /// Returns the partition file name.
    fn filename(&self) -> &str;

    /// Returns the shuffle key (`"<appId>-<shuffleId>"`).
    fn shuffle_key(&self) -> &str;
}

/// Shared base state embedded in every concrete tier writer.
struct TierWriterCore {
    meta_handler: Arc<dyn PartitionMetaHandler>,
    num_pending_writes: Arc<AtomicI32>,
    notifier: Arc<FlushNotifier>,
    file_info: WriterFileInfo,
    source: MetricsSource,
    storage_type: StorageType,
    filename: String,
    shuffle_key: String,
    storage_manager: Arc<dyn TierStorageManager>,
    memory_manager: Option<Arc<MemoryManager>>,
    metrics_collect_critical_enabled: bool,
    writer_close_timeout_ms: u64,
    chunk_size: usize,
    flusher_buffer_size: usize,
    closed: AtomicBool,
    destroyed: AtomicBool,
    flush_lock: Mutex<Option<FlushBuffer>>,
}

impl TierWriterCore {
    #[allow(clippy::too_many_arguments)]
    fn new(
        conf: &CelebornConf,
        meta_handler: Arc<dyn PartitionMetaHandler>,
        num_pending_writes: Arc<AtomicI32>,
        notifier: Arc<FlushNotifier>,
        file_info: WriterFileInfo,
        source: MetricsSource,
        storage_type: StorageType,
        filename: String,
        shuffle_key: String,
        storage_manager: Arc<dyn TierStorageManager>,
        memory_manager: Option<Arc<MemoryManager>>,
        flusher_buffer_size: usize,
        initial_buffer: FlushBuffer,
    ) -> Self {
        let metrics_collect_critical_enabled =
            conf.metrics_collect_critical_enabled().unwrap_or(false);
        let writer_close_timeout_ms = conf
            .worker_writer_close_timeout_ms()
            .unwrap_or(120_000)
            .max(1) as u64;
        let chunk_size = conf.shuffle_chunk_size().unwrap_or(8 * 1024 * 1024).max(1) as usize;
        Self {
            meta_handler,
            num_pending_writes,
            notifier,
            file_info,
            source,
            storage_type,
            filename,
            shuffle_key,
            storage_manager,
            memory_manager,
            metrics_collect_critical_enabled,
            writer_close_timeout_ms,
            chunk_size,
            flusher_buffer_size,
            closed: AtomicBool::new(false),
            destroyed: AtomicBool::new(false),
            flush_lock: Mutex::new(Some(initial_buffer)),
        }
    }

    #[inline]
    fn memory_manager(&self) -> Option<Arc<MemoryManager>> {
        self.memory_manager
            .clone()
            .or_else(MemoryManager::global_instance)
    }

    #[inline]
    fn with_memory_manager<R>(&self, f: impl FnOnce(&MemoryManager) -> R) -> Option<R> {
        if let Some(ref mm) = self.memory_manager {
            Some(f(mm))
        } else {
            MemoryManager::global_instance().map(|mm| f(&mm))
        }
    }

    #[inline]
    fn ensure_not_closed(&self) -> io::Result<()> {
        if self.closed.load(Ordering::Acquire) {
            let err = already_closed_error(&self.filename);
            warn!("{}", err);
            return Err(err);
        }
        Ok(())
    }

    fn take_buffer_timed<F>(&self, take_fn: F) -> FlushBuffer
    where
        F: FnOnce() -> FlushBuffer,
    {
        if self.metrics_collect_critical_enabled {
            let key = self.file_info.file_path();
            self.source
                .as_abstract()
                .start_timer(WorkerSource::TAKE_BUFFER_TIME, key);
            let buf = take_fn();
            self.source
                .as_abstract()
                .stop_timer(WorkerSource::TAKE_BUFFER_TIME, key);
            buf
        } else {
            take_fn()
        }
    }

    fn wait_on_no_pending_writes(&self) -> io::Result<()> {
        let mut remaining_ms = self.writer_close_timeout_ms;
        while self.num_pending_writes.load(Ordering::Acquire) > 0 && remaining_ms > 0 {
            self.notifier.check_exception()?;
            let sleep_ms = remaining_ms.min(WAIT_INTERVAL_MS);
            thread::sleep(Duration::from_millis(sleep_ms));
            remaining_ms = remaining_ms.saturating_sub(sleep_ms);
        }
        self.notifier.check_exception()
    }

    fn wait_on_no_pending_flushes(&self) -> io::Result<()> {
        let timeout = Duration::from_millis(self.writer_close_timeout_ms);
        let drained = self.notifier.wait_and_check(timeout)?;
        if !drained && self.notifier.num_pending_flushes() > 0 {
            let ioe = io::Error::new(
                io::ErrorKind::TimedOut,
                format!(
                    "Wait pending actions timeout after {} ms.",
                    self.writer_close_timeout_ms
                ),
            );
            self.notifier.set_exception(clone_io_error(&ioe));
            return Err(ioe);
        }
        self.notifier.check_exception()
    }

    /// Executes the common flush state machine on `slot` (caller holds `self.flush_lock`).
    ///
    /// - If `rebuild_chunk_offsets`, `check_exception`, or `gen_task` fails before enqueuing,
    ///   `buf` is restored into `*slot` so callers (including [`MemoryTierWriter::evict`] rollback
    ///   and `destroy()`/`close()`) retain ownership without leaking counters or buffers.
    /// - If `flusher.try_add_task` rejects the task (queue timeout or stopped flusher), the
    ///   rejected task's buffer is immediately returned via `flusher.return_buffer` and
    ///   `notifier.dec_pending_flushes()` is called so neither `disk_buffer_counter` nor
    ///   `num_pending_flushes` can leak.
    fn flush_locked<Gen>(
        &self,
        slot: &mut Option<FlushBuffer>,
        final_flush: bool,
        rebuild_chunk_offsets: bool,
        flusher: &Arc<dyn Flusher>,
        worker_idx: usize,
        gen_task: Gen,
    ) -> io::Result<()>
    where
        Gen:
            FnOnce(FlushBuffer, bool, bool) -> Result<Box<dyn FlushTask>, (FlushBuffer, io::Error)>,
    {
        let Some(buf) = slot.take() else {
            return Ok(());
        };
        let num_bytes = buf.readable_bytes();
        if num_bytes == 0 {
            *slot = Some(buf);
            return Ok(());
        }

        // Buffers coming from MemoryTierWriter during eviction are not returned to the flusher's pool.
        let keep_buffer = !rebuild_chunk_offsets;

        if rebuild_chunk_offsets {
            if let Err(e) = rebuild_chunk_offsets_for_buffer(
                &buf,
                self.chunk_size,
                self.file_info.is_reduce_file_meta(),
                self.meta_handler.as_ref(),
            ) {
                *slot = Some(buf);
                return Err(e);
            }
        } else if let Err(e) = self.notifier.check_exception() {
            *slot = Some(buf);
            return Err(e);
        }

        let task = match gen_task(buf, final_flush, keep_buffer) {
            Ok(task) => task,
            Err((buf, e)) => {
                *slot = Some(buf);
                return Err(e);
            }
        };

        let timeout = Duration::from_millis(self.writer_close_timeout_ms);
        self.notifier.inc_pending_flushes();
        if let Err(mut rejected) = flusher.try_add_task(task, timeout, worker_idx) {
            let rejected_buf = rejected.take_buffer();
            let rejected_keep = rejected.keep_buffer();
            flusher.return_buffer(rejected_buf, rejected_keep);
            self.notifier.dec_pending_flushes();
            let e = io::Error::new(io::ErrorKind::TimedOut, "Add flush task timeout.");
            self.notifier.set_exception(clone_io_error(&e));
            return Err(e);
        }

        if !rebuild_chunk_offsets {
            self.meta_handler.after_flush(num_bytes);
        }
        if !final_flush {
            *slot = Some(self.take_buffer_timed(|| flusher.take_buffer()));
        }
        Ok(())
    }
}

// ============================================================================
// MemoryTierWriter
// ============================================================================

/// In-memory storage tier writer accumulating batches into a composite buffer and supporting
/// live eviction to local disk (`HDD`/`SSD`), HDFS, S3, or OSS.
///
/// Mirrors `MemoryTierWriter` (`TierWriter.scala`).
pub struct MemoryTierWriter {
    core: TierWriterCore,
    memory_file_info: Arc<MemoryFileInfo>,
    memory_file_storage_max_file_size: i64,
    buffered_bytes: AtomicUsize,
}

impl fmt::Debug for MemoryTierWriter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryTierWriter")
            .field("shuffle_key", &self.core.shuffle_key)
            .field("filename", &self.core.filename)
            .field("file_length", &self.memory_file_info.file_length())
            .field("closed", &self.core.closed.load(Ordering::Acquire))
            .finish()
    }
}

impl MemoryTierWriter {
    /// Creates a new [`MemoryTierWriter`] and registers it with `storage_manager`.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        conf: &CelebornConf,
        meta_handler: Arc<dyn PartitionMetaHandler>,
        num_pending_writes: Arc<AtomicI32>,
        notifier: Arc<FlushNotifier>,
        source: MetricsSource,
        memory_file_info: Arc<MemoryFileInfo>,
        storage_type: StorageType,
        context: &PartitionDataWriterContext,
        storage_manager: Arc<dyn TierStorageManager>,
        memory_manager: Option<Arc<MemoryManager>>,
    ) -> io::Result<Self> {
        if storage_type != StorageType::Memory {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("MemoryTierWriter requires StorageType::Memory, got {storage_type}"),
            ));
        }
        let memory_file_storage_max_file_size = conf
            .worker_memory_file_storage_max_file_size()
            .unwrap_or(256 * 1024 * 1024);
        let initial_buffer = FlushBuffer::new(usize::MAX);
        let core = TierWriterCore::new(
            conf,
            meta_handler,
            num_pending_writes,
            notifier,
            WriterFileInfo::Memory(Arc::clone(&memory_file_info)),
            source,
            storage_type,
            context.partition_location().file_name(),
            context.shuffle_key().to_string(),
            Arc::clone(&storage_manager),
            memory_manager,
            0,
            initial_buffer,
        );
        if let Some(writer) = context.partition_data_writer() {
            storage_manager.register_memory_partition_writer(writer, Arc::clone(&memory_file_info));
        }
        Ok(Self {
            core,
            memory_file_info,
            memory_file_storage_max_file_size,
            buffered_bytes: AtomicUsize::new(0),
        })
    }

    /// Returns the underlying [`MemoryFileInfo`].
    #[inline]
    pub fn memory_file_info(&self) -> &Arc<MemoryFileInfo> {
        &self.memory_file_info
    }

    /// Returns the current file length in bytes.
    #[inline]
    pub fn file_length(&self) -> i64 {
        self.memory_file_info.file_length()
    }

    /// Returns the number of currently buffered bytes awaiting close or eviction.
    #[inline]
    pub fn buffered_bytes(&self) -> usize {
        self.buffered_bytes.load(Ordering::Acquire)
    }

    fn return_buffer_internal(&self, destroy: bool) {
        if destroy {
            let mut slot = self.core.flush_lock.lock();
            if let Some(mut buf) = slot.take() {
                self.buffered_bytes.store(0, Ordering::Release);
                let freed = buf.readable_bytes() as i64;
                buf.clear();
                if freed > 0 {
                    self.core
                        .with_memory_manager(|mm| mm.release_memory_file_storage(freed));
                }
            }
        }
    }

    fn close_streams(&self) {
        let mut slot = self.core.flush_lock.lock();
        if let Some(buf) = slot.take() {
            self.buffered_bytes.store(0, Ordering::Release);
            let mut composite = CompositeBuffer::from_components(buf.components().iter().cloned());
            composite.consolidate();
            self.memory_file_info.set_buffer(composite);
        }
    }
}

impl TierWriter for MemoryTierWriter {
    fn write(&self, data: Bytes) -> io::Result<()> {
        self.core.ensure_not_closed()?;
        if self.core.notifier.has_exception() {
            self.handle_exception();
            return Ok(());
        }
        let num_bytes = data.len();
        {
            let mut slot = self.core.flush_lock.lock();
            self.core.meta_handler.before_write(&data)?;
            self.core.ensure_not_closed()?;
            let buf = slot.get_or_insert_with(|| FlushBuffer::new(usize::MAX));
            buf.add_component(data);
            self.buffered_bytes
                .store(buf.readable_bytes(), Ordering::Release);
            // Memory tier writer does not produce async flush tasks; appending to the
            // composite buffer immediately counts as flushed.
            self.core.meta_handler.after_flush(num_bytes);
            self.core
                .with_memory_manager(|mm| mm.increment_memory_file_storage(num_bytes as i64));
        }
        self.core.meta_handler.after_write(num_bytes)?;
        self.core.num_pending_writes.fetch_sub(1, Ordering::AcqRel);
        Ok(())
    }

    fn flush(&self, _final_flush: bool, _rebuild_chunk_offsets: bool) -> io::Result<()> {
        // Memory tier writer does not emit async flush tasks.
        Ok(())
    }

    #[inline]
    fn need_evict(&self) -> bool {
        let buffered = self.buffered_bytes() as i64;
        buffered > self.memory_file_storage_max_file_size
            && self.core.storage_manager.local_or_dfs_storage_available()
    }

    fn evict(&self, target: &TierWriterKind) -> io::Result<()> {
        let mut slot = self.core.flush_lock.lock();
        let mut from_memory_file_info = false;
        let buf = match slot.take() {
            Some(b) if !b.is_empty() => {
                self.buffered_bytes.store(0, Ordering::Release);
                b
            }
            _ => {
                self.buffered_bytes.store(0, Ordering::Release);
                // Support graceful-shutdown eviction after `close()` moved bytes into MemoryFileInfo.
                let mut fb = FlushBuffer::new(usize::MAX);
                if let Some(existing) = self.memory_file_info.buffer() {
                    from_memory_file_info = true;
                    for chunk in existing.components() {
                        fb.add_component(chunk.clone());
                    }
                    self.memory_file_info.release_memory_buffers();
                }
                fb
            }
        };
        let num_bytes = buf.readable_bytes() as i64;
        debug!(
            bytes = num_bytes,
            filename = %target.filename(),
            target_storage_type = %target.storage_type(),
            shuffle_key = %target.shuffle_key(),
            "Evict partition data from memory to target tier"
        );

        // Preserve any map IDs recorded in ReducePartitionMetaHandler prior to eviction.
        if let Some(bitmap) = self.core.meta_handler.get_map_id_bitmap() {
            target.meta_handler().merge_map_id_bitmap(&bitmap);
        }

        // Transfer memory accounting BEFORE enqueuing the async flush task so that a fast
        // flusher thread finishing before `evict` returns never clamps `disk_buffer_counter`
        // at 0 and leaks `num_bytes`.
        let mm = self.core.memory_manager();
        if let Some(ref mm) = mm {
            if num_bytes > 0 {
                mm.increment_disk_buffer(num_bytes);
                mm.release_memory_file_storage(num_bytes);
            }
        }

        // Swap the memory buffer into the target tier writer and flush with chunk-offset rebuild.
        target.swap_flush_buffer(buf);
        if let Err(err) = target.flush(false, true) {
            // If `target.flush` failed before handing the buffer to the flusher (e.g.,
            // `rebuild_chunk_offsets` or file-open error), reclaim the buffer and roll back
            // the memory-accounting transfer. If `try_add_task` rejected and already released
            // the buffer via `flusher.return_buffer`, `take_flush_buffer()` returns `None` and
            // `disk_buffer_counter` has already been decremented.
            if let Some(reclaimed) = target.take_flush_buffer() {
                let reclaimed_bytes = reclaimed.readable_bytes() as i64;
                if let Some(ref mm) = mm {
                    if reclaimed_bytes > 0 {
                        mm.release_disk_buffer(reclaimed_bytes);
                        mm.increment_memory_file_storage(reclaimed_bytes);
                    }
                }
                if from_memory_file_info {
                    let mut composite =
                        CompositeBuffer::from_components(reclaimed.components().iter().cloned());
                    composite.consolidate();
                    self.memory_file_info.set_buffer(composite);
                } else {
                    self.buffered_bytes
                        .store(reclaimed.readable_bytes(), Ordering::Release);
                    *slot = Some(reclaimed);
                }
            }
            return Err(err);
        }

        self.core
            .storage_manager
            .unregister_memory_partition_writer_and_file_info(
                &self.memory_file_info,
                &self.core.shuffle_key,
                &self.core.filename,
            );
        self.core
            .storage_manager
            .record_evicted_file(target.storage_type());
        Ok(())
    }

    fn swap_flush_buffer(&self, input_buffer: FlushBuffer) {
        let mut slot = self.core.flush_lock.lock();
        if let Some(mut old) = slot.take() {
            old.clear();
        }
        self.buffered_bytes
            .store(input_buffer.readable_bytes(), Ordering::Release);
        *slot = Some(input_buffer);
    }

    fn close(&self) -> io::Result<i64> {
        self.core.ensure_not_closed()?;
        let body_res: io::Result<()> = (|| {
            self.core.wait_on_no_pending_writes()?;
            self.core.closed.store(true, Ordering::Release);
            self.core.meta_handler.after_close()?;
            self.core.wait_on_no_pending_flushes()?;
            Ok(())
        })();
        self.return_buffer_internal(false);
        self.close_streams();
        body_res?;
        Ok(self.memory_file_info.file_length())
    }

    fn destroy(&self, err: io::Error) {
        if !self.core.closed.swap(true, Ordering::AcqRel) {
            if !self.core.notifier.has_exception() {
                self.core.notifier.set_exception(err);
            }
            self.core.meta_handler.before_destroy();
            self.return_buffer_internal(true);
        }
        self.core.destroyed.store(true, Ordering::Release);
    }

    fn handle_exception(&self) {}

    fn is_closed(&self) -> bool {
        self.core.closed.load(Ordering::Acquire)
    }

    fn storage_type(&self) -> StorageType {
        self.core.storage_type
    }

    fn file_info(&self) -> WriterFileInfo {
        self.core.file_info.clone()
    }

    fn meta_handler(&self) -> Arc<dyn PartitionMetaHandler> {
        Arc::clone(&self.core.meta_handler)
    }

    fn flusher(&self) -> Option<Arc<dyn Flusher>> {
        None
    }

    fn notifier(&self) -> &Arc<FlushNotifier> {
        &self.core.notifier
    }

    fn filename(&self) -> &str {
        &self.core.filename
    }

    fn shuffle_key(&self) -> &str {
        &self.core.shuffle_key
    }
}

// ============================================================================
// LocalTierWriter
// ============================================================================

/// Local disk (`HDD` / `SSD`) storage tier writer flushing buffered batches via a [`Flusher`]
/// (typically `LocalFlusher`) and tracking user produce bytes for congestion control.
///
/// Mirrors `LocalTierWriter` (`TierWriter.scala`).
pub struct LocalTierWriter {
    core: TierWriterCore,
    disk_file_info: Arc<DiskFileInfo>,
    flusher: Arc<dyn Flusher>,
    flush_worker_index: usize,
    user_congestion_control_context: Option<Arc<UserCongestionControlContext>>,
    context: Arc<PartitionDataWriterContext>,
    file: Mutex<Option<Arc<File>>>,
    gather_api_enabled: bool,
    commit_files_fsync: bool,
}

impl fmt::Debug for LocalTierWriter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalTierWriter")
            .field("shuffle_key", &self.core.shuffle_key)
            .field("filename", &self.core.filename)
            .field("file_path", &self.disk_file_info.file_path())
            .field("storage_type", &self.core.storage_type)
            .field("file_length", &self.disk_file_info.file_length())
            .field("closed", &self.core.closed.load(Ordering::Acquire))
            .finish()
    }
}

impl LocalTierWriter {
    /// Creates a new [`LocalTierWriter`] and registers it with `storage_manager`.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        conf: &CelebornConf,
        meta_handler: Arc<dyn PartitionMetaHandler>,
        num_pending_writes: Arc<AtomicI32>,
        notifier: Arc<FlushNotifier>,
        flusher: Arc<dyn Flusher>,
        source: MetricsSource,
        disk_file_info: Arc<DiskFileInfo>,
        storage_type: StorageType,
        context: Arc<PartitionDataWriterContext>,
        storage_manager: Arc<dyn TierStorageManager>,
        memory_manager: Option<Arc<MemoryManager>>,
        congestion_controller: Option<Arc<CongestionController>>,
    ) -> io::Result<Self> {
        if !matches!(storage_type, StorageType::Hdd | StorageType::Ssd) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("LocalTierWriter requires HDD or SSD storage type, got {storage_type}"),
            ));
        }
        let flusher_buffer_size = conf
            .worker_flusher_buffer_size()
            .unwrap_or(256 * 1024)
            .max(1) as usize;
        let flush_worker_index = flusher.get_worker_index();
        let gather_api_enabled = conf
            .worker_flusher_local_gather_api_enabled()
            .unwrap_or(false);
        let commit_files_fsync = conf.worker_commit_files_fsync().unwrap_or(false);

        let cc = congestion_controller.or_else(CongestionController::instance);
        let user_congestion_control_context =
            cc.map(|ctrl| ctrl.get_user_congestion_context(context.user_identifier()));

        let initial_buffer = flusher.take_buffer();
        let core = TierWriterCore::new(
            conf,
            meta_handler,
            num_pending_writes,
            notifier,
            WriterFileInfo::Disk(Arc::clone(&disk_file_info)),
            source,
            storage_type,
            context.partition_location().file_name(),
            context.shuffle_key().to_string(),
            Arc::clone(&storage_manager),
            memory_manager,
            flusher_buffer_size,
            initial_buffer,
        );

        if let Some(writer) = context.partition_data_writer() {
            let working_dir = context.working_dir();
            storage_manager.register_disk_file_partition_writer(
                writer,
                working_dir.as_deref(),
                Arc::clone(&disk_file_info),
            );
        }

        Ok(Self {
            core,
            disk_file_info,
            flusher,
            flush_worker_index,
            user_congestion_control_context,
            context,
            file: Mutex::new(None),
            gather_api_enabled,
            commit_files_fsync,
        })
    }

    /// Lazily opens the writable local file handle, matching `lazy val channel` in Scala.
    fn get_or_open_file(&self) -> io::Result<Arc<File>> {
        let mut guard = self.file.lock();
        if let Some(ref f) = *guard {
            return Ok(Arc::clone(f));
        }
        let opened = Arc::new(FileChannelUtils::create_writable_file(
            self.disk_file_info.file_path(),
        )?);
        *guard = Some(Arc::clone(&opened));
        Ok(opened)
    }

    fn flush_locked_local(
        &self,
        slot: &mut Option<FlushBuffer>,
        final_flush: bool,
        rebuild_chunk_offsets: bool,
    ) -> io::Result<()> {
        let source = self.core.source.clone();
        let notifier = Arc::clone(&self.core.notifier);
        let gather = self.gather_api_enabled;
        let worker_idx = self.flush_worker_index;

        self.core.flush_locked(
            slot,
            final_flush,
            rebuild_chunk_offsets,
            &self.flusher,
            worker_idx,
            |buf, _final_flush, keep_buffer| {
                let file = match self.get_or_open_file() {
                    Ok(f) => f,
                    Err(e) => return Err((buf, e)),
                };
                let task = LocalFlushTask::new(
                    buf,
                    file,
                    Arc::clone(&notifier),
                    keep_buffer,
                    source,
                    gather,
                );
                Ok(Box::new(task))
            },
        )
    }

    fn return_buffer_internal(&self) {
        let mut slot = self.core.flush_lock.lock();
        if let Some(buf) = slot.take() {
            self.flusher.return_buffer(buf, true);
        }
    }

    fn close_streams(&self) -> io::Result<()> {
        let file_opt = self.file.lock().take();
        if let Some(file) = file_opt {
            if self.commit_files_fsync {
                file.sync_data()?;
            }
            drop(file);
        }
        Ok(())
    }

    fn close_resource(&self) {
        let _ = self.file.lock().take();
    }

    fn clean_local_files(&self) {
        self.disk_file_info.delete_local_files();
        if let Some(dm) = self.context.device_monitor() {
            if let Some(obs_id) = self.context.device_observer_id() {
                dm.unregister_file_writer_by_id(self.disk_file_info.file_path(), obs_id);
                self.context.set_device_observer_id(None);
            } else if let Some(writer) = self.context.partition_data_writer() {
                let observer: Arc<dyn DeviceObserver> = writer;
                dm.unregister_file_writer(&observer, self.disk_file_info.file_path());
            }
        }
    }
}

impl TierWriter for LocalTierWriter {
    fn write(&self, data: Bytes) -> io::Result<()> {
        self.core.ensure_not_closed()?;
        if self.core.notifier.has_exception() {
            self.handle_exception();
            return Ok(());
        }
        let num_bytes = data.len();
        {
            let mut slot = self.core.flush_lock.lock();
            self.core.meta_handler.before_write(&data)?;
            self.core.ensure_not_closed()?;

            if let Some(ref user_ctx) = self.user_congestion_control_context {
                user_ctx.update_produce_bytes(num_bytes as i64);
            }

            let readable = slot.as_ref().map_or(0, FlushBuffer::readable_bytes);
            if readable != 0 && readable.saturating_add(num_bytes) >= self.core.flusher_buffer_size
            {
                self.flush_locked_local(&mut slot, false, false)?;
            }

            let buf = slot.get_or_insert_with(|| self.flusher.take_buffer());
            buf.add_component(data);
            self.core
                .with_memory_manager(|mm| mm.increment_disk_buffer(num_bytes as i64));
        }
        self.core.meta_handler.after_write(num_bytes)?;
        self.core.num_pending_writes.fetch_sub(1, Ordering::AcqRel);
        Ok(())
    }

    fn flush(&self, final_flush: bool, rebuild_chunk_offsets: bool) -> io::Result<()> {
        let mut slot = self.core.flush_lock.lock();
        self.flush_locked_local(&mut slot, final_flush, rebuild_chunk_offsets)
    }

    fn need_evict(&self) -> bool {
        false
    }

    fn evict(&self, _target: &TierWriterKind) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "LocalTierWriter does not support eviction",
        ))
    }

    fn swap_flush_buffer(&self, input_buffer: FlushBuffer) {
        let mut slot = self.core.flush_lock.lock();
        if let Some(old) = slot.take() {
            self.flusher.return_buffer(old, true);
        }
        *slot = Some(input_buffer);
    }

    fn close(&self) -> io::Result<i64> {
        self.core.ensure_not_closed()?;
        let body_res: io::Result<()> = (|| {
            self.core.wait_on_no_pending_writes()?;
            self.core.closed.store(true, Ordering::Release);
            {
                let mut slot = self.core.flush_lock.lock();
                if slot.as_ref().is_some_and(|b| b.readable_bytes() > 0) {
                    self.flush_locked_local(&mut slot, true, false)?;
                }
            }
            self.core.meta_handler.after_close()?;
            self.core.wait_on_no_pending_flushes()?;
            Ok(())
        })();

        self.return_buffer_internal();
        let close_res = self.close_streams();
        if let Err(ref e) = close_res {
            warn!(
                file_path = %self.disk_file_info.file_path(),
                error = %e,
                "close local file writer failed"
            );
        }

        body_res?;
        close_res?;
        self.core.storage_manager.notify_file_info_committed(
            &self.core.shuffle_key,
            &self.core.filename,
            Arc::clone(&self.disk_file_info),
        );
        Ok(self.disk_file_info.file_length())
    }

    fn destroy(&self, err: io::Error) {
        if !self.core.closed.swap(true, Ordering::AcqRel) {
            if !self.core.notifier.has_exception() {
                self.core.notifier.set_exception(err);
            }
            self.core.meta_handler.before_destroy();
            self.return_buffer_internal();
            self.close_resource();
        }
        if !self.core.destroyed.swap(true, Ordering::AcqRel) {
            self.clean_local_files();
        }
    }

    fn handle_exception(&self) {}

    fn is_closed(&self) -> bool {
        self.core.closed.load(Ordering::Acquire)
    }

    fn storage_type(&self) -> StorageType {
        self.core.storage_type
    }

    fn file_info(&self) -> WriterFileInfo {
        self.core.file_info.clone()
    }

    fn meta_handler(&self) -> Arc<dyn PartitionMetaHandler> {
        Arc::clone(&self.core.meta_handler)
    }

    fn flusher(&self) -> Option<Arc<dyn Flusher>> {
        Some(Arc::clone(&self.flusher))
    }

    fn notifier(&self) -> &Arc<FlushNotifier> {
        &self.core.notifier
    }

    fn filename(&self) -> &str {
        &self.core.filename
    }

    fn shuffle_key(&self) -> &str {
        &self.core.shuffle_key
    }
}

// ============================================================================
// Shared DFS Auxiliary File & Cleanup Helpers (used by DfsTierWriter & S3TierWriter)
// ============================================================================

fn write_dfs_commit_auxiliary_files(
    dfs_fs: &Arc<dyn DfsFileSystem>,
    disk_file_info: &DiskFileInfo,
    conf: &CelebornConf,
    runtime_handle: Option<&tokio::runtime::Handle>,
) -> io::Result<()> {
    let retry_count = conf
        .worker_writer_hdfs_create_auxiliary_file_max_retries()
        .unwrap_or(5);
    let retry_wait = conf
        .worker_writer_hdfs_create_auxiliary_file_retry_wait()
        .unwrap_or(200);
    let replication = conf.worker_dfs_replication_factor().unwrap_or(2).max(1) as u32;

    let success_path = disk_file_info.dfs_writer_success_path();
    retry_io(retry_count, retry_wait, || {
        let fs = Arc::clone(dfs_fs);
        let p = success_path.clone();
        block_on_remote(runtime_handle, async move {
            fs.create_empty(&p, true, None)
                .await
                .map_err(remote_err_to_io)
        })
    })?;

    if let Ok(reduce_meta) = disk_file_info.reduce_file_meta() {
        let index_path = disk_file_info.dfs_index_path();
        let index_bytes = encode_dfs_reduce_index(&reduce_meta.chunk_offsets());
        retry_io(retry_count, retry_wait, || {
            let fs = Arc::clone(dfs_fs);
            let p = index_path.clone();
            let data = index_bytes.clone();
            block_on_remote(runtime_handle, async move {
                if fs.exists(&p).await.map_err(remote_err_to_io)? {
                    let _ = fs.delete(&p, true).await;
                }
                fs.write_file(&p, data, true, Some(replication))
                    .await
                    .map_err(remote_err_to_io)
            })
        })?;
    }
    Ok(())
}

fn delete_all_dfs_files(
    dfs_fs: Option<&Arc<dyn DfsFileSystem>>,
    disk_file_info: &DiskFileInfo,
    runtime_handle: Option<&tokio::runtime::Handle>,
) {
    let Some(fs) = dfs_fs else {
        return;
    };
    let paths = disk_file_info.all_dfs_paths();
    let fs_clone = Arc::clone(fs);
    let _ = block_on_remote(runtime_handle, async move {
        for p in paths {
            if let Err(err) = fs_clone.delete(&p, false).await {
                if !err.is_not_found() {
                    debug!(path = %p, error = %err, "Failed to delete DFS shuffle file");
                }
            }
        }
        Ok(())
    });
}

// ============================================================================
// DfsTierWriter (HDFS / OSS)
// ============================================================================

/// Distributed filesystem (`HDFS` / `OSS`) storage tier writer.
///
/// Supports both reused `HdfsFileWriter` streams (`celeborn.worker.writer.reuseHdfsOutputStream.enabled`)
/// and per-flush append streams on HDFS, OSS multipart upload flushing, peer `.success`
/// deduplication, and big-endian `.index` + `.success` auxiliary file creation on commit.
///
/// Mirrors `DfsTierWriter` (`TierWriter.scala`). For S3 partitions, see [`S3TierWriter`].
pub struct DfsTierWriter {
    core: TierWriterCore,
    conf: CelebornConf,
    disk_file_info: Arc<DiskFileInfo>,
    flusher: Arc<dyn Flusher>,
    flush_worker_index: usize,
    dfs_fs: Option<Arc<dyn DfsFileSystem>>,
    hdfs_writer: Mutex<Option<DfsWriterHandle>>,
    reuse_hdfs_output_stream: bool,
    oss_uploader: Option<Arc<dyn MultipartUploadHandler>>,
    part_number: AtomicI32,
    deleted: AtomicBool,
    multipart_completed: AtomicBool,
    multipart_aborted: AtomicBool,
    runtime_handle: Option<tokio::runtime::Handle>,
}

impl fmt::Debug for DfsTierWriter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DfsTierWriter")
            .field("shuffle_key", &self.core.shuffle_key)
            .field("filename", &self.core.filename)
            .field("file_path", &self.disk_file_info.file_path())
            .field("storage_type", &self.core.storage_type)
            .field("deleted", &self.deleted.load(Ordering::Acquire))
            .field("closed", &self.core.closed.load(Ordering::Acquire))
            .finish()
    }
}

impl DfsTierWriter {
    /// Creates a new [`DfsTierWriter`] for `HDFS` or `OSS` storage.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        conf: &CelebornConf,
        meta_handler: Arc<dyn PartitionMetaHandler>,
        num_pending_writes: Arc<AtomicI32>,
        notifier: Arc<FlushNotifier>,
        flusher: Arc<dyn Flusher>,
        source: MetricsSource,
        disk_file_info: Arc<DiskFileInfo>,
        storage_type: StorageType,
        context: &PartitionDataWriterContext,
        storage_manager: Arc<dyn TierStorageManager>,
        memory_manager: Option<Arc<MemoryManager>>,
        runtime_handle: Option<tokio::runtime::Handle>,
    ) -> io::Result<Self> {
        if !matches!(storage_type, StorageType::Hdfs | StorageType::Oss) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("DfsTierWriter requires HDFS or OSS storage type, got {storage_type}"),
            ));
        }

        let flusher_buffer_size = if disk_file_info.is_oss() {
            conf.worker_oss_flusher_buffer_size()
                .unwrap_or(8 * 1024 * 1024)
        } else {
            conf.worker_hdfs_flusher_buffer_size()
                .unwrap_or(4 * 1024 * 1024)
        }
        .max(1) as usize;

        let reuse_hdfs_output_stream = conf
            .worker_reuse_hdfs_output_stream_enabled()
            .unwrap_or(false);
        let replication = conf.worker_dfs_replication_factor().unwrap_or(2).max(1) as u32;
        let flush_worker_index = flusher.get_worker_index();
        let dfs_fs = storage_manager.dfs_file_system(storage_type);

        let mut hdfs_writer_handle: Option<DfsWriterHandle> = None;
        let mut oss_uploader: Option<Arc<dyn MultipartUploadHandler>> = None;

        if disk_file_info.is_hdfs() {
            if let Some(ref fs) = dfs_fs {
                let path = disk_file_info.dfs_path().to_string();
                let init_hdfs = || -> io::Result<Option<DfsWriterHandle>> {
                    let fs_c = Arc::clone(fs);
                    let path_c = path.clone();
                    block_on_remote(runtime_handle.as_ref(), async move {
                        let handle = fs_c
                            .create_writer(&path_c, true, Some(replication))
                            .await
                            .map_err(remote_err_to_io)?;
                        let _ = fs_c.set_replication(&path_c, replication).await;
                        if !reuse_hdfs_output_stream {
                            fs_c.close_writer(handle).await.map_err(remote_err_to_io)?;
                            Ok(None)
                        } else {
                            Ok(Some(handle))
                        }
                    })
                };
                match init_hdfs() {
                    Ok(h) => hdfs_writer_handle = h,
                    Err(first_err) => {
                        warn!(
                            path = %path,
                            error = %first_err,
                            "Create HDFS partition file failed; retrying after 10ms"
                        );
                        thread::sleep(Duration::from_millis(DFS_CREATE_RETRY_SLEEP_MS));
                        hdfs_writer_handle = init_hdfs()?;
                    }
                }
            }
        } else if disk_file_info.is_oss() {
            let uploader =
                storage_manager.create_oss_multipart_upload_handler(disk_file_info.file_path())?;
            let start_once = || {
                let u = Arc::clone(&uploader);
                block_on_remote(runtime_handle.as_ref(), async move {
                    u.start_upload().await.map_err(remote_err_to_io)
                })
            };
            if let Err(first_err) = start_once() {
                warn!(
                    path = %disk_file_info.file_path(),
                    error = %first_err,
                    "Start OSS multipart upload failed; retrying after 10ms"
                );
                thread::sleep(Duration::from_millis(DFS_CREATE_RETRY_SLEEP_MS));
                start_once()?;
            }
            oss_uploader = Some(uploader);
        }

        let initial_buffer = flusher.take_buffer();
        let core = TierWriterCore::new(
            conf,
            meta_handler,
            num_pending_writes,
            notifier,
            WriterFileInfo::Disk(Arc::clone(&disk_file_info)),
            source,
            storage_type,
            context.partition_location().file_name(),
            context.shuffle_key().to_string(),
            Arc::clone(&storage_manager),
            memory_manager,
            flusher_buffer_size,
            initial_buffer,
        );

        if let Some(writer) = context.partition_data_writer() {
            storage_manager.register_disk_file_partition_writer(
                writer,
                None,
                Arc::clone(&disk_file_info),
            );
        }

        Ok(Self {
            core,
            conf: conf.clone(),
            disk_file_info,
            flusher,
            flush_worker_index,
            dfs_fs,
            hdfs_writer: Mutex::new(hdfs_writer_handle),
            reuse_hdfs_output_stream,
            oss_uploader,
            part_number: AtomicI32::new(1),
            deleted: AtomicBool::new(false),
            multipart_completed: AtomicBool::new(false),
            multipart_aborted: AtomicBool::new(false),
            runtime_handle,
        })
    }

    fn close_hdfs_stream(&self) -> io::Result<()> {
        let handle_opt = self.hdfs_writer.lock().take();
        if let Some(handle) = handle_opt {
            if let Some(ref fs) = self.dfs_fs {
                let fs_c = Arc::clone(fs);
                block_on_remote(self.runtime_handle.as_ref(), async move {
                    fs_c.close_writer(handle).await.map_err(remote_err_to_io)
                })?;
            }
        }
        Ok(())
    }

    fn abort_oss_upload_if_needed(&self) {
        if self.multipart_completed.load(Ordering::Acquire) {
            return;
        }
        if let Some(ref uploader) = self.oss_uploader {
            if !self.multipart_aborted.swap(true, Ordering::AcqRel) {
                warn!(
                    file_path = %self.disk_file_info.file_path(),
                    "Abort OSS multipart upload"
                );
                let u = Arc::clone(uploader);
                let _ = block_on_remote(self.runtime_handle.as_ref(), async move {
                    u.abort().await.map_err(remote_err_to_io)
                });
                uploader.close();
            }
        }
    }

    fn flush_locked_dfs(
        &self,
        slot: &mut Option<FlushBuffer>,
        final_flush: bool,
        rebuild_chunk_offsets: bool,
    ) -> io::Result<()> {
        let source = self.core.source.clone();
        let notifier = Arc::clone(&self.core.notifier);
        let worker_idx = self.flush_worker_index;

        self.core.flush_locked(
            slot,
            final_flush,
            rebuild_chunk_offsets,
            &self.flusher,
            worker_idx,
            |buf, is_final, keep_buffer| {
                if self.disk_file_info.is_oss() {
                    let Some(uploader) = self.oss_uploader.as_ref() else {
                        return Err((
                            buf,
                            io::Error::other("OSS multipart upload handler is not initialized"),
                        ));
                    };
                    let part_num = self.part_number.fetch_add(1, Ordering::AcqRel);
                    let mut task = OssFlushTask::new(
                        buf,
                        Arc::clone(&notifier),
                        keep_buffer,
                        source,
                        Arc::clone(uploader),
                        part_num,
                        is_final,
                    );
                    if let Some(ref h) = self.runtime_handle {
                        task = task.with_runtime_handle(h.clone());
                    }
                    return Ok(Box::new(task));
                }

                // HDFS branch
                let path = self.disk_file_info.dfs_path().to_string();
                let mut task = {
                    let guard = self.hdfs_writer.lock();
                    match guard.as_ref() {
                        Some(DfsWriterHandle::Hdfs(writer)) if self.reuse_hdfs_output_stream => {
                            HdfsFlushTask::with_writer(
                                buf,
                                Arc::clone(writer),
                                path,
                                Arc::clone(&notifier),
                                keep_buffer,
                                source,
                            )
                        }
                        Some(DfsWriterHandle::Custom(sink)) if self.reuse_hdfs_output_stream => {
                            HdfsFlushTask::with_sink(
                                buf,
                                Arc::clone(sink),
                                path,
                                Arc::clone(&notifier),
                                keep_buffer,
                                source,
                            )
                        }
                        _ => {
                            let Some(fs) = self.dfs_fs.as_ref() else {
                                return Err((
                                    buf,
                                    io::Error::new(
                                        io::ErrorKind::NotFound,
                                        format!("HDFS filesystem not configured for {path}"),
                                    ),
                                ));
                            };
                            if let Some(client) = fs.hdfs_client() {
                                HdfsFlushTask::with_append(
                                    buf,
                                    client,
                                    path,
                                    Arc::clone(&notifier),
                                    keep_buffer,
                                    source,
                                )
                            } else if let Some(sink) = fs.custom_append_sink(&path) {
                                HdfsFlushTask::with_sink(
                                    buf,
                                    sink,
                                    path,
                                    Arc::clone(&notifier),
                                    keep_buffer,
                                    source,
                                )
                            } else {
                                return Err((
                                    buf,
                                    io::Error::new(
                                        io::ErrorKind::Unsupported,
                                        format!(
                                            "DFS filesystem for {path} provides neither HdfsClient nor append sink"
                                        ),
                                    ),
                                ));
                            }
                        }
                    }
                };
                if let Some(ref h) = self.runtime_handle {
                    task = task.with_runtime_handle(h.clone());
                }
                Ok(Box::new(task))
            },
        )
    }

    fn return_buffer_internal(&self) {
        let mut slot = self.core.flush_lock.lock();
        if let Some(buf) = slot.take() {
            self.flusher.return_buffer(buf, true);
        }
    }

    fn close_streams(&self, body_ok: bool) -> io::Result<()> {
        let hdfs_close_res = self.close_hdfs_stream();

        if !body_ok || self.core.notifier.has_exception() {
            self.abort_oss_upload_if_needed();
            return hdfs_close_res;
        }
        if let Err(err) = hdfs_close_res {
            self.abort_oss_upload_if_needed();
            return Err(err);
        }

        let peer_exists = if let Some(ref fs) = self.dfs_fs {
            let fs_c = Arc::clone(fs);
            let peer_path = self.disk_file_info.dfs_peer_writer_success_path();
            match block_on_remote(self.runtime_handle.as_ref(), async move {
                fs_c.exists(&peer_path).await.map_err(remote_err_to_io)
            }) {
                Ok(exists) => exists,
                Err(err) => {
                    self.abort_oss_upload_if_needed();
                    return Err(err);
                }
            }
        } else {
            false
        };

        if peer_exists {
            self.abort_oss_upload_if_needed();
            if let Some(ref fs) = self.dfs_fs {
                let fs_c = Arc::clone(fs);
                let own_path = self.disk_file_info.dfs_path().to_string();
                let _ = block_on_remote(self.runtime_handle.as_ref(), async move {
                    fs_c.delete(&own_path, false)
                        .await
                        .map_err(remote_err_to_io)
                });
            }
            self.deleted.store(true, Ordering::Release);
            return Ok(());
        }

        if let Some(ref uploader) = self.oss_uploader {
            let u = Arc::clone(uploader);
            let complete_res = block_on_remote(self.runtime_handle.as_ref(), async move {
                u.complete().await.map_err(remote_err_to_io)
            });
            if let Err(err) = complete_res {
                self.abort_oss_upload_if_needed();
                return Err(err);
            }
            uploader.close();
            self.multipart_completed.store(true, Ordering::Release);
        }

        if let Some(ref fs) = self.dfs_fs {
            write_dfs_commit_auxiliary_files(
                fs,
                &self.disk_file_info,
                &self.conf,
                self.runtime_handle.as_ref(),
            )?;
        }
        Ok(())
    }
}

impl TierWriter for DfsTierWriter {
    fn write(&self, data: Bytes) -> io::Result<()> {
        self.core.ensure_not_closed()?;
        if self.core.notifier.has_exception() {
            self.handle_exception();
            return Ok(());
        }
        let num_bytes = data.len();
        {
            let mut slot = self.core.flush_lock.lock();
            self.core.meta_handler.before_write(&data)?;
            self.core.ensure_not_closed()?;

            let readable = slot.as_ref().map_or(0, FlushBuffer::readable_bytes);
            if readable != 0 && readable.saturating_add(num_bytes) >= self.core.flusher_buffer_size
            {
                self.flush_locked_dfs(&mut slot, false, false)?;
            }

            let buf = slot.get_or_insert_with(|| self.flusher.take_buffer());
            buf.add_component(data);
            self.core
                .with_memory_manager(|mm| mm.increment_disk_buffer(num_bytes as i64));
        }
        self.core.meta_handler.after_write(num_bytes)?;
        self.core.num_pending_writes.fetch_sub(1, Ordering::AcqRel);
        Ok(())
    }

    fn flush(&self, final_flush: bool, rebuild_chunk_offsets: bool) -> io::Result<()> {
        let mut slot = self.core.flush_lock.lock();
        self.flush_locked_dfs(&mut slot, final_flush, rebuild_chunk_offsets)
    }

    fn need_evict(&self) -> bool {
        false
    }

    fn evict(&self, _target: &TierWriterKind) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "DfsTierWriter does not support eviction",
        ))
    }

    fn swap_flush_buffer(&self, input_buffer: FlushBuffer) {
        let mut slot = self.core.flush_lock.lock();
        if let Some(old) = slot.take() {
            self.flusher.return_buffer(old, true);
        }
        *slot = Some(input_buffer);
    }

    fn close(&self) -> io::Result<i64> {
        self.core.ensure_not_closed()?;
        let body_res: io::Result<()> = (|| {
            self.core.wait_on_no_pending_writes()?;
            self.core.closed.store(true, Ordering::Release);
            {
                let mut slot = self.core.flush_lock.lock();
                if slot.as_ref().is_some_and(|b| b.readable_bytes() > 0) {
                    self.flush_locked_dfs(&mut slot, true, false)?;
                }
            }
            self.core.meta_handler.after_close()?;
            self.core.wait_on_no_pending_flushes()?;
            Ok(())
        })();

        self.return_buffer_internal();
        let close_res = self.close_streams(body_res.is_ok());
        if let Err(ref e) = close_res {
            warn!(
                file_path = %self.disk_file_info.file_path(),
                error = %e,
                "close DFS file writer failed"
            );
        }

        body_res?;
        close_res?;
        self.core.storage_manager.notify_file_info_committed(
            &self.core.shuffle_key,
            &self.core.filename,
            Arc::clone(&self.disk_file_info),
        );
        Ok(self.disk_file_info.file_length())
    }

    fn destroy(&self, err: io::Error) {
        if !self.core.closed.swap(true, Ordering::AcqRel) {
            if !self.core.notifier.has_exception() {
                self.core.notifier.set_exception(err);
            }
            self.core.meta_handler.before_destroy();
            self.return_buffer_internal();
            let _ = self.close_hdfs_stream();
            self.abort_oss_upload_if_needed();
        }
        if !self.core.destroyed.swap(true, Ordering::AcqRel) {
            delete_all_dfs_files(
                self.dfs_fs.as_ref(),
                &self.disk_file_info,
                self.runtime_handle.as_ref(),
            );
        }
    }

    fn handle_exception(&self) {
        self.abort_oss_upload_if_needed();
    }

    fn is_closed(&self) -> bool {
        self.core.closed.load(Ordering::Acquire)
    }

    fn is_deleted(&self) -> bool {
        self.deleted.load(Ordering::Acquire)
    }

    fn storage_type(&self) -> StorageType {
        self.core.storage_type
    }

    fn file_info(&self) -> WriterFileInfo {
        self.core.file_info.clone()
    }

    fn meta_handler(&self) -> Arc<dyn PartitionMetaHandler> {
        Arc::clone(&self.core.meta_handler)
    }

    fn flusher(&self) -> Option<Arc<dyn Flusher>> {
        Some(Arc::clone(&self.flusher))
    }

    fn notifier(&self) -> &Arc<FlushNotifier> {
        &self.core.notifier
    }

    fn filename(&self) -> &str {
        &self.core.filename
    }

    fn shuffle_key(&self) -> &str {
        &self.core.shuffle_key
    }
}

// ============================================================================
// S3TierWriter
// ============================================================================

/// Dedicated S3 storage tier writer streaming multipart parts via [`S3FlushTask`] and
/// [`MultipartUploadHandler`], completing the multipart upload and writing `.success`/`.index`
/// auxiliary objects on commit, and reliably aborting in-progress multipart uploads on
/// destruction, peer-success deduplication, or flush failure.
pub struct S3TierWriter {
    core: TierWriterCore,
    conf: CelebornConf,
    disk_file_info: Arc<DiskFileInfo>,
    flusher: Arc<dyn Flusher>,
    flush_worker_index: usize,
    dfs_fs: Option<Arc<dyn DfsFileSystem>>,
    s3_uploader: Arc<dyn MultipartUploadHandler>,
    part_number: AtomicI32,
    deleted: AtomicBool,
    multipart_completed: AtomicBool,
    multipart_aborted: AtomicBool,
    runtime_handle: Option<tokio::runtime::Handle>,
}

impl fmt::Debug for S3TierWriter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3TierWriter")
            .field("shuffle_key", &self.core.shuffle_key)
            .field("filename", &self.core.filename)
            .field("file_path", &self.disk_file_info.file_path())
            .field("part_number", &self.part_number.load(Ordering::Acquire))
            .field("deleted", &self.deleted.load(Ordering::Acquire))
            .field(
                "multipart_completed",
                &self.multipart_completed.load(Ordering::Acquire),
            )
            .field(
                "multipart_aborted",
                &self.multipart_aborted.load(Ordering::Acquire),
            )
            .field("closed", &self.core.closed.load(Ordering::Acquire))
            .finish()
    }
}

impl S3TierWriter {
    /// Creates a new [`S3TierWriter`], initiates its multipart upload session, and registers it
    /// with `storage_manager`.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        conf: &CelebornConf,
        meta_handler: Arc<dyn PartitionMetaHandler>,
        num_pending_writes: Arc<AtomicI32>,
        notifier: Arc<FlushNotifier>,
        flusher: Arc<dyn Flusher>,
        source: MetricsSource,
        disk_file_info: Arc<DiskFileInfo>,
        context: &PartitionDataWriterContext,
        storage_manager: Arc<dyn TierStorageManager>,
        memory_manager: Option<Arc<MemoryManager>>,
        runtime_handle: Option<tokio::runtime::Handle>,
    ) -> io::Result<Self> {
        if !disk_file_info.is_s3() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "S3TierWriter requires StorageType::S3, got {}",
                    disk_file_info.storage_type()
                ),
            ));
        }

        let flusher_buffer_size = conf
            .worker_s3_flusher_buffer_size()
            .unwrap_or(8 * 1024 * 1024)
            .max(1) as usize;
        let flush_worker_index = flusher.get_worker_index();
        let dfs_fs = storage_manager.dfs_file_system(StorageType::S3);

        let s3_uploader =
            storage_manager.create_s3_multipart_upload_handler(disk_file_info.file_path())?;
        let start_once = || {
            let u = Arc::clone(&s3_uploader);
            block_on_remote(runtime_handle.as_ref(), async move {
                u.start_upload().await.map_err(remote_err_to_io)
            })
        };
        if let Err(first_err) = start_once() {
            warn!(
                path = %disk_file_info.file_path(),
                error = %first_err,
                "Start S3 multipart upload failed; retrying after 10ms"
            );
            thread::sleep(Duration::from_millis(DFS_CREATE_RETRY_SLEEP_MS));
            start_once()?;
        }

        let initial_buffer = flusher.take_buffer();
        let core = TierWriterCore::new(
            conf,
            meta_handler,
            num_pending_writes,
            notifier,
            WriterFileInfo::Disk(Arc::clone(&disk_file_info)),
            source,
            StorageType::S3,
            context.partition_location().file_name(),
            context.shuffle_key().to_string(),
            Arc::clone(&storage_manager),
            memory_manager,
            flusher_buffer_size,
            initial_buffer,
        );

        if let Some(writer) = context.partition_data_writer() {
            storage_manager.register_disk_file_partition_writer(
                writer,
                None,
                Arc::clone(&disk_file_info),
            );
        }

        Ok(Self {
            core,
            conf: conf.clone(),
            disk_file_info,
            flusher,
            flush_worker_index,
            dfs_fs,
            s3_uploader,
            part_number: AtomicI32::new(1),
            deleted: AtomicBool::new(false),
            multipart_completed: AtomicBool::new(false),
            multipart_aborted: AtomicBool::new(false),
            runtime_handle,
        })
    }

    /// Returns the next 1-based multipart part number to be assigned.
    #[inline]
    pub fn next_part_number(&self) -> i32 {
        self.part_number.load(Ordering::Acquire)
    }

    /// Returns `true` if the S3 multipart upload completed successfully.
    #[inline]
    pub fn is_multipart_completed(&self) -> bool {
        self.multipart_completed.load(Ordering::Acquire)
    }

    /// Returns `true` if the S3 multipart upload was aborted.
    #[inline]
    pub fn is_multipart_aborted(&self) -> bool {
        self.multipart_aborted.load(Ordering::Acquire)
    }

    fn abort_upload_if_needed(&self) {
        if self.multipart_completed.load(Ordering::Acquire) {
            return;
        }
        if !self.multipart_aborted.swap(true, Ordering::AcqRel) {
            warn!(
                file_path = %self.disk_file_info.file_path(),
                "Abort S3 multipart upload"
            );
            let u = Arc::clone(&self.s3_uploader);
            let _ = block_on_remote(self.runtime_handle.as_ref(), async move {
                u.abort().await.map_err(remote_err_to_io)
            });
            self.s3_uploader.close();
        }
    }

    fn flush_locked_s3(
        &self,
        slot: &mut Option<FlushBuffer>,
        final_flush: bool,
        rebuild_chunk_offsets: bool,
    ) -> io::Result<()> {
        let source = self.core.source.clone();
        let notifier = Arc::clone(&self.core.notifier);
        let uploader = Arc::clone(&self.s3_uploader);
        let worker_idx = self.flush_worker_index;

        self.core.flush_locked(
            slot,
            final_flush,
            rebuild_chunk_offsets,
            &self.flusher,
            worker_idx,
            |buf, is_final, keep_buffer| {
                let part_num = self.part_number.fetch_add(1, Ordering::AcqRel);
                let mut task = S3FlushTask::new(
                    buf,
                    Arc::clone(&notifier),
                    keep_buffer,
                    source,
                    uploader,
                    part_num,
                    is_final,
                );
                if let Some(ref h) = self.runtime_handle {
                    task = task.with_runtime_handle(h.clone());
                }
                Ok(Box::new(task))
            },
        )
    }

    fn return_buffer_internal(&self) {
        let mut slot = self.core.flush_lock.lock();
        if let Some(buf) = slot.take() {
            self.flusher.return_buffer(buf, true);
        }
    }

    fn close_streams(&self, body_ok: bool) -> io::Result<()> {
        if !body_ok || self.core.notifier.has_exception() {
            self.abort_upload_if_needed();
            return Ok(());
        }

        let peer_exists = if let Some(ref fs) = self.dfs_fs {
            let fs_c = Arc::clone(fs);
            let peer_path = self.disk_file_info.dfs_peer_writer_success_path();
            match block_on_remote(self.runtime_handle.as_ref(), async move {
                fs_c.exists(&peer_path).await.map_err(remote_err_to_io)
            }) {
                Ok(exists) => exists,
                Err(err) => {
                    self.abort_upload_if_needed();
                    return Err(err);
                }
            }
        } else {
            false
        };

        if peer_exists {
            self.abort_upload_if_needed();
            if let Some(ref fs) = self.dfs_fs {
                let fs_c = Arc::clone(fs);
                let own_path = self.disk_file_info.dfs_path().to_string();
                let _ = block_on_remote(self.runtime_handle.as_ref(), async move {
                    fs_c.delete(&own_path, false)
                        .await
                        .map_err(remote_err_to_io)
                });
            }
            self.deleted.store(true, Ordering::Release);
            return Ok(());
        }

        let u = Arc::clone(&self.s3_uploader);
        let complete_res = block_on_remote(self.runtime_handle.as_ref(), async move {
            u.complete().await.map_err(remote_err_to_io)
        });
        if let Err(err) = complete_res {
            self.abort_upload_if_needed();
            return Err(err);
        }
        self.s3_uploader.close();
        self.multipart_completed.store(true, Ordering::Release);

        if let Some(ref fs) = self.dfs_fs {
            write_dfs_commit_auxiliary_files(
                fs,
                &self.disk_file_info,
                &self.conf,
                self.runtime_handle.as_ref(),
            )?;
        }
        Ok(())
    }
}

impl TierWriter for S3TierWriter {
    fn write(&self, data: Bytes) -> io::Result<()> {
        self.core.ensure_not_closed()?;
        if self.core.notifier.has_exception() {
            self.handle_exception();
            return Ok(());
        }
        let num_bytes = data.len();
        {
            let mut slot = self.core.flush_lock.lock();
            self.core.meta_handler.before_write(&data)?;
            self.core.ensure_not_closed()?;

            let readable = slot.as_ref().map_or(0, FlushBuffer::readable_bytes);
            if readable != 0 && readable.saturating_add(num_bytes) >= self.core.flusher_buffer_size
            {
                self.flush_locked_s3(&mut slot, false, false)?;
            }

            let buf = slot.get_or_insert_with(|| self.flusher.take_buffer());
            buf.add_component(data);
            self.core
                .with_memory_manager(|mm| mm.increment_disk_buffer(num_bytes as i64));
        }
        self.core.meta_handler.after_write(num_bytes)?;
        self.core.num_pending_writes.fetch_sub(1, Ordering::AcqRel);
        Ok(())
    }

    fn flush(&self, final_flush: bool, rebuild_chunk_offsets: bool) -> io::Result<()> {
        let mut slot = self.core.flush_lock.lock();
        self.flush_locked_s3(&mut slot, final_flush, rebuild_chunk_offsets)
    }

    fn need_evict(&self) -> bool {
        false
    }

    fn evict(&self, _target: &TierWriterKind) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "S3TierWriter does not support eviction",
        ))
    }

    fn swap_flush_buffer(&self, input_buffer: FlushBuffer) {
        let mut slot = self.core.flush_lock.lock();
        if let Some(old) = slot.take() {
            self.flusher.return_buffer(old, true);
        }
        *slot = Some(input_buffer);
    }

    fn close(&self) -> io::Result<i64> {
        self.core.ensure_not_closed()?;
        let body_res: io::Result<()> = (|| {
            self.core.wait_on_no_pending_writes()?;
            self.core.closed.store(true, Ordering::Release);
            {
                let mut slot = self.core.flush_lock.lock();
                if slot.as_ref().is_some_and(|b| b.readable_bytes() > 0) {
                    self.flush_locked_s3(&mut slot, true, false)?;
                }
            }
            self.core.meta_handler.after_close()?;
            self.core.wait_on_no_pending_flushes()?;
            Ok(())
        })();

        self.return_buffer_internal();
        let close_res = self.close_streams(body_res.is_ok());
        if let Err(ref e) = close_res {
            warn!(
                file_path = %self.disk_file_info.file_path(),
                error = %e,
                "close S3 file writer failed"
            );
        }

        body_res?;
        close_res?;
        self.core.storage_manager.notify_file_info_committed(
            &self.core.shuffle_key,
            &self.core.filename,
            Arc::clone(&self.disk_file_info),
        );
        Ok(self.disk_file_info.file_length())
    }

    fn destroy(&self, err: io::Error) {
        if !self.core.closed.swap(true, Ordering::AcqRel) {
            if !self.core.notifier.has_exception() {
                self.core.notifier.set_exception(err);
            }
            self.core.meta_handler.before_destroy();
            self.return_buffer_internal();
            self.abort_upload_if_needed();
        }
        if !self.core.destroyed.swap(true, Ordering::AcqRel) {
            delete_all_dfs_files(
                self.dfs_fs.as_ref(),
                &self.disk_file_info,
                self.runtime_handle.as_ref(),
            );
        }
    }

    fn handle_exception(&self) {
        self.abort_upload_if_needed();
    }

    fn is_closed(&self) -> bool {
        self.core.closed.load(Ordering::Acquire)
    }

    fn is_deleted(&self) -> bool {
        self.deleted.load(Ordering::Acquire)
    }

    fn storage_type(&self) -> StorageType {
        StorageType::S3
    }

    fn file_info(&self) -> WriterFileInfo {
        self.core.file_info.clone()
    }

    fn meta_handler(&self) -> Arc<dyn PartitionMetaHandler> {
        Arc::clone(&self.core.meta_handler)
    }

    fn flusher(&self) -> Option<Arc<dyn Flusher>> {
        Some(Arc::clone(&self.flusher))
    }

    fn notifier(&self) -> &Arc<FlushNotifier> {
        &self.core.notifier
    }

    fn filename(&self) -> &str {
        &self.core.filename
    }

    fn shuffle_key(&self) -> &str {
        &self.core.shuffle_key
    }
}

// ============================================================================
// TierWriterKind (Unified Tagged Enum)
// ============================================================================

/// Tagged dispatch enum unifying all concrete tier writers without heap-allocating extra trait
/// boxes on the hot push path.
#[derive(Debug)]
pub enum TierWriterKind {
    Memory(MemoryTierWriter),
    Local(LocalTierWriter),
    Dfs(DfsTierWriter),
    S3(S3TierWriter),
}

impl TierWriterKind {
    #[inline]
    pub fn is_memory(&self) -> bool {
        matches!(self, Self::Memory(_))
    }

    #[inline]
    pub fn is_local(&self) -> bool {
        matches!(self, Self::Local(_))
    }

    #[inline]
    pub fn is_dfs(&self) -> bool {
        matches!(self, Self::Dfs(_))
    }

    #[inline]
    pub fn is_s3(&self) -> bool {
        matches!(self, Self::S3(_))
    }

    #[inline]
    pub fn as_memory(&self) -> Option<&MemoryTierWriter> {
        match self {
            Self::Memory(w) => Some(w),
            _ => None,
        }
    }

    #[inline]
    pub fn as_local(&self) -> Option<&LocalTierWriter> {
        match self {
            Self::Local(w) => Some(w),
            _ => None,
        }
    }

    #[inline]
    pub fn as_dfs(&self) -> Option<&DfsTierWriter> {
        match self {
            Self::Dfs(w) => Some(w),
            _ => None,
        }
    }

    #[inline]
    pub fn as_s3(&self) -> Option<&S3TierWriter> {
        match self {
            Self::S3(w) => Some(w),
            _ => None,
        }
    }

    /// Returns the disk/DFS/S3 file length without cloning `Arc<DiskFileInfo>`, or `None` for memory tier.
    #[inline]
    pub fn disk_file_length(&self) -> Option<i64> {
        match self {
            Self::Memory(_) => None,
            Self::Local(w) => Some(w.disk_file_info.file_length()),
            Self::Dfs(w) => Some(w.disk_file_info.file_length()),
            Self::S3(w) => Some(w.disk_file_info.file_length()),
        }
    }

    fn take_flush_buffer(&self) -> Option<FlushBuffer> {
        match self {
            Self::Memory(w) => w.core.flush_lock.lock().take(),
            Self::Local(w) => w.core.flush_lock.lock().take(),
            Self::Dfs(w) => w.core.flush_lock.lock().take(),
            Self::S3(w) => w.core.flush_lock.lock().take(),
        }
    }

    /// Cleans up a newly created eviction target tier writer when `current.evict(target)` fails,
    /// aborting any initiated remote multipart upload, closing streams/handles, deleting newly
    /// created local/DFS files, and unregistering from `DeviceMonitor` and `StorageManager`
    /// without poisoning the shared [`FlushNotifier`].
    fn abort_eviction_target(&self, working_dir: Option<&Path>) {
        match self {
            Self::Memory(mem) => {
                mem.core.closed.store(true, Ordering::Release);
                mem.core.destroyed.store(true, Ordering::Release);
                mem.core.meta_handler.before_destroy();
                mem.return_buffer_internal(true);
                mem.core
                    .storage_manager
                    .unregister_memory_partition_writer_and_file_info(
                        &mem.memory_file_info,
                        &mem.core.shuffle_key,
                        &mem.core.filename,
                    );
            }
            Self::Local(local) => {
                local.core.closed.store(true, Ordering::Release);
                local.core.destroyed.store(true, Ordering::Release);
                local.core.meta_handler.before_destroy();
                local.return_buffer_internal();
                local.close_resource();
                local.clean_local_files();
                local
                    .core
                    .storage_manager
                    .unregister_disk_file_partition_writer_and_file_info(
                        &local.core.shuffle_key,
                        &local.core.filename,
                        working_dir,
                        &local.disk_file_info,
                    );
            }
            Self::Dfs(dfs) => {
                dfs.core.closed.store(true, Ordering::Release);
                dfs.core.destroyed.store(true, Ordering::Release);
                dfs.core.meta_handler.before_destroy();
                dfs.return_buffer_internal();
                let _ = dfs.close_hdfs_stream();
                dfs.abort_oss_upload_if_needed();
                delete_all_dfs_files(
                    dfs.dfs_fs.as_ref(),
                    &dfs.disk_file_info,
                    dfs.runtime_handle.as_ref(),
                );
                dfs.core
                    .storage_manager
                    .unregister_disk_file_partition_writer_and_file_info(
                        &dfs.core.shuffle_key,
                        &dfs.core.filename,
                        None,
                        &dfs.disk_file_info,
                    );
            }
            Self::S3(s3) => {
                s3.core.closed.store(true, Ordering::Release);
                s3.core.destroyed.store(true, Ordering::Release);
                s3.core.meta_handler.before_destroy();
                s3.return_buffer_internal();
                s3.abort_upload_if_needed();
                delete_all_dfs_files(
                    s3.dfs_fs.as_ref(),
                    &s3.disk_file_info,
                    s3.runtime_handle.as_ref(),
                );
                s3.core
                    .storage_manager
                    .unregister_disk_file_partition_writer_and_file_info(
                        &s3.core.shuffle_key,
                        &s3.core.filename,
                        None,
                        &s3.disk_file_info,
                    );
            }
        }
    }
}

impl TierWriter for TierWriterKind {
    fn write(&self, data: Bytes) -> io::Result<()> {
        match self {
            Self::Memory(w) => w.write(data),
            Self::Local(w) => w.write(data),
            Self::Dfs(w) => w.write(data),
            Self::S3(w) => w.write(data),
        }
    }

    fn flush(&self, final_flush: bool, rebuild_chunk_offsets: bool) -> io::Result<()> {
        match self {
            Self::Memory(w) => w.flush(final_flush, rebuild_chunk_offsets),
            Self::Local(w) => w.flush(final_flush, rebuild_chunk_offsets),
            Self::Dfs(w) => w.flush(final_flush, rebuild_chunk_offsets),
            Self::S3(w) => w.flush(final_flush, rebuild_chunk_offsets),
        }
    }

    fn need_evict(&self) -> bool {
        match self {
            Self::Memory(w) => w.need_evict(),
            Self::Local(w) => w.need_evict(),
            Self::Dfs(w) => w.need_evict(),
            Self::S3(w) => w.need_evict(),
        }
    }

    fn evict(&self, target: &TierWriterKind) -> io::Result<()> {
        match self {
            Self::Memory(w) => w.evict(target),
            Self::Local(w) => w.evict(target),
            Self::Dfs(w) => w.evict(target),
            Self::S3(w) => w.evict(target),
        }
    }

    fn swap_flush_buffer(&self, input_buffer: FlushBuffer) {
        match self {
            Self::Memory(w) => w.swap_flush_buffer(input_buffer),
            Self::Local(w) => w.swap_flush_buffer(input_buffer),
            Self::Dfs(w) => w.swap_flush_buffer(input_buffer),
            Self::S3(w) => w.swap_flush_buffer(input_buffer),
        }
    }

    fn close(&self) -> io::Result<i64> {
        match self {
            Self::Memory(w) => w.close(),
            Self::Local(w) => w.close(),
            Self::Dfs(w) => w.close(),
            Self::S3(w) => w.close(),
        }
    }

    fn destroy(&self, err: io::Error) {
        match self {
            Self::Memory(w) => w.destroy(err),
            Self::Local(w) => w.destroy(err),
            Self::Dfs(w) => w.destroy(err),
            Self::S3(w) => w.destroy(err),
        }
    }

    fn handle_exception(&self) {
        match self {
            Self::Memory(w) => w.handle_exception(),
            Self::Local(w) => w.handle_exception(),
            Self::Dfs(w) => w.handle_exception(),
            Self::S3(w) => w.handle_exception(),
        }
    }

    fn is_closed(&self) -> bool {
        match self {
            Self::Memory(w) => w.is_closed(),
            Self::Local(w) => w.is_closed(),
            Self::Dfs(w) => w.is_closed(),
            Self::S3(w) => w.is_closed(),
        }
    }

    fn is_deleted(&self) -> bool {
        match self {
            Self::Memory(w) => w.is_deleted(),
            Self::Local(w) => w.is_deleted(),
            Self::Dfs(w) => w.is_deleted(),
            Self::S3(w) => w.is_deleted(),
        }
    }

    fn storage_type(&self) -> StorageType {
        match self {
            Self::Memory(w) => w.storage_type(),
            Self::Local(w) => w.storage_type(),
            Self::Dfs(w) => w.storage_type(),
            Self::S3(w) => w.storage_type(),
        }
    }

    fn file_info(&self) -> WriterFileInfo {
        match self {
            Self::Memory(w) => w.file_info(),
            Self::Local(w) => w.file_info(),
            Self::Dfs(w) => w.file_info(),
            Self::S3(w) => w.file_info(),
        }
    }

    fn meta_handler(&self) -> Arc<dyn PartitionMetaHandler> {
        match self {
            Self::Memory(w) => w.meta_handler(),
            Self::Local(w) => w.meta_handler(),
            Self::Dfs(w) => w.meta_handler(),
            Self::S3(w) => w.meta_handler(),
        }
    }

    fn flusher(&self) -> Option<Arc<dyn Flusher>> {
        match self {
            Self::Memory(w) => w.flusher(),
            Self::Local(w) => w.flusher(),
            Self::Dfs(w) => w.flusher(),
            Self::S3(w) => w.flusher(),
        }
    }

    fn notifier(&self) -> &Arc<FlushNotifier> {
        match self {
            Self::Memory(w) => w.notifier(),
            Self::Local(w) => w.notifier(),
            Self::Dfs(w) => w.notifier(),
            Self::S3(w) => w.notifier(),
        }
    }

    fn filename(&self) -> &str {
        match self {
            Self::Memory(w) => w.filename(),
            Self::Local(w) => w.filename(),
            Self::Dfs(w) => w.filename(),
            Self::S3(w) => w.filename(),
        }
    }

    fn shuffle_key(&self) -> &str {
        match self {
            Self::Memory(w) => w.shuffle_key(),
            Self::Local(w) => w.shuffle_key(),
            Self::Dfs(w) => w.shuffle_key(),
            Self::S3(w) => w.shuffle_key(),
        }
    }
}

// ============================================================================
// StoragePolicy
// ============================================================================

#[derive(Clone)]
enum StorageManagerRef {
    Strong(Arc<dyn TierStorageManager>),
    Weak(Weak<dyn TierStorageManager>),
}

impl StorageManagerRef {
    fn upgrade(&self) -> io::Result<Arc<dyn TierStorageManager>> {
        match self {
            Self::Strong(arc) => Ok(Arc::clone(arc)),
            Self::Weak(weak) => weak
                .upgrade()
                .ok_or_else(|| io::Error::other("StorageManager has already been dropped")),
        }
    }
}

/// Multi-tier file creation and eviction policy across `MEMORY`, `SSD`, `HDD`, `HDFS`, `S3`,
/// and `OSS`.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.storage.StoragePolicy`.
#[derive(Clone)]
pub struct StoragePolicy {
    conf: CelebornConf,
    storage_manager: StorageManagerRef,
    source: MetricsSource,
    create_file_order: Vec<String>,
    evict_file_order: HashMap<String, Vec<String>>,
    memory_manager: Option<Arc<MemoryManager>>,
    congestion_controller: Option<Arc<CongestionController>>,
    runtime_handle: Option<tokio::runtime::Handle>,
}

impl fmt::Debug for StoragePolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StoragePolicy")
            .field("create_file_order", &self.create_file_order)
            .field("evict_file_order", &self.evict_file_order)
            .field("has_memory_manager", &self.memory_manager.is_some())
            .field(
                "has_congestion_controller",
                &self.congestion_controller.is_some(),
            )
            .finish()
    }
}

impl StoragePolicy {
    /// Creates a [`StoragePolicy`] holding a strong reference to `storage_manager`.
    pub fn new(
        conf: CelebornConf,
        storage_manager: Arc<dyn TierStorageManager>,
        source: impl Into<MetricsSource>,
    ) -> Self {
        Self::with_ref(conf, StorageManagerRef::Strong(storage_manager), source)
    }

    /// Creates a [`StoragePolicy`] holding a weak reference to `storage_manager` (avoiding
    /// `Arc` cycles when embedded directly inside `StorageManager`).
    pub fn with_weak_manager(
        conf: CelebornConf,
        storage_manager: Weak<dyn TierStorageManager>,
        source: impl Into<MetricsSource>,
    ) -> Self {
        Self::with_ref(conf, StorageManagerRef::Weak(storage_manager), source)
    }

    fn with_ref(
        conf: CelebornConf,
        storage_manager: StorageManagerRef,
        source: impl Into<MetricsSource>,
    ) -> Self {
        let create_file_order = conf
            .worker_storage_policy_create_file_policy()
            .unwrap_or_default();
        let evict_file_order = conf
            .worker_storage_policy_evict_file_policy()
            .unwrap_or_default();
        Self {
            conf,
            storage_manager,
            source: source.into(),
            create_file_order,
            evict_file_order,
            memory_manager: None,
            congestion_controller: None,
            runtime_handle: None,
        }
    }

    /// Overrides the [`MemoryManager`] used for memory-tier availability and accounting.
    pub fn with_memory_manager(mut self, memory_manager: Arc<MemoryManager>) -> Self {
        self.memory_manager = Some(memory_manager);
        self
    }

    /// Overrides the [`CongestionController`] used by local disk tier writers.
    pub fn with_congestion_controller(
        mut self,
        congestion_controller: Arc<CongestionController>,
    ) -> Self {
        self.congestion_controller = Some(congestion_controller);
        self
    }

    /// Sets an explicit Tokio runtime handle for async remote DFS/S3 operations.
    pub fn with_runtime_handle(mut self, handle: tokio::runtime::Handle) -> Self {
        self.runtime_handle = Some(handle);
        self
    }

    /// Overrides the ordered file-creation tier policy (primarily for tests).
    pub fn with_create_file_order(mut self, order: Vec<String>) -> Self {
        self.create_file_order = order;
        self
    }

    /// Overrides the eviction tier policy map (primarily for tests).
    pub fn with_evict_file_order(mut self, order: HashMap<String, Vec<String>>) -> Self {
        self.evict_file_order = order;
        self
    }

    /// Returns the configured file-creation storage tier order.
    #[inline]
    pub fn create_file_order(&self) -> &[String] {
        &self.create_file_order
    }

    /// Returns the configured eviction policy map (`source_tier -> target_tiers`).
    #[inline]
    pub fn evict_file_order(&self) -> &HashMap<String, Vec<String>> {
        &self.evict_file_order
    }

    fn effective_memory_manager(&self) -> Option<Arc<MemoryManager>> {
        self.memory_manager
            .clone()
            .or_else(MemoryManager::global_instance)
    }

    fn memory_file_storage_available(&self) -> bool {
        self.effective_memory_manager()
            .is_some_and(|mm| mm.memory_file_storage_available())
    }

    /// Creates a target [`TierWriterKind`] to absorb an eviction from `current_writer`
    /// according to `celeborn.worker.storage.storagePolicy.evictPolicy`.
    ///
    /// Returns `Ok(None)` if no eviction policy is defined for `current_writer.storage_type()`.
    pub fn get_evicted_file_writer(
        &self,
        current_writer: &TierWriterKind,
        context: &Arc<PartitionDataWriterContext>,
        num_pending_writes: Arc<AtomicI32>,
        notifier: Arc<FlushNotifier>,
    ) -> io::Result<Option<TierWriterKind>> {
        let src_name = current_writer.storage_type().name();
        if let Some(order_list) = self.evict_file_order.get(src_name) {
            if !order_list.is_empty() {
                return self
                    .create_file_writer_with_order(
                        context,
                        num_pending_writes,
                        notifier,
                        Some(order_list.as_slice()),
                        true,
                    )
                    .map(Some);
            }
        }
        error!(
            location = %context.partition_location(),
            storage_type = %src_name,
            "Create evict file failed - no eviction policy for storage type"
        );
        Ok(None)
    }

    /// Creates an initial [`TierWriterKind`] using the configured `create_file_order`.
    pub fn create_file_writer(
        &self,
        context: &Arc<PartitionDataWriterContext>,
        num_pending_writes: Arc<AtomicI32>,
        notifier: Arc<FlushNotifier>,
    ) -> io::Result<TierWriterKind> {
        self.create_file_writer_with_order(
            context,
            num_pending_writes,
            notifier,
            Some(self.create_file_order.as_slice()),
            false,
        )
    }

    /// Creates a [`TierWriterKind`] following `order` (defaulting to `self.create_file_order`).
    pub fn create_file_writer_with_order(
        &self,
        context: &Arc<PartitionDataWriterContext>,
        num_pending_writes: Arc<AtomicI32>,
        notifier: Arc<FlushNotifier>,
        order: Option<&[String]>,
        evict: bool,
    ) -> io::Result<TierWriterKind> {
        let order_slice = order.unwrap_or(self.create_file_order.as_slice());
        if order_slice.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Create file order can not be empty, check your configs",
            ));
        }

        let storage_manager = self.storage_manager.upgrade()?;
        let location = context.partition_location();
        debug!(
            shuffle_key = %context.shuffle_key(),
            file_name = %location.file_name(),
            evict,
            "StoragePolicy creating tier writer"
        );

        let first_index = if evict {
            0
        } else if let Some(mem_idx) = order_slice
            .iter()
            .position(|s| s == StorageType::Memory.name())
        {
            // Preserve Celeborn behavior: always try MEMORY first if configured in policy,
            // because Master's slots allocator does not explicitly allocate MEMORY slots.
            mem_idx
        } else {
            let loc_type = location.storage_info.storage_type.name();
            order_slice
                .iter()
                .position(|s| s == loc_type)
                .ok_or_else(|| {
                    io::Error::other(format!(
                        "Storage type {loc_type} is not present in create file order {order_slice:?} for {}",
                        context
                    ))
                })?
        };

        for storage_str in &order_slice[first_index..] {
            let Some(storage_info_type) = StorageInfo::from_str_to_type(storage_str) else {
                warn!(
                    storage_type = %storage_str,
                    "Ignoring unknown storage type in StoragePolicy order"
                );
                continue;
            };
            match self.try_create_file_by_type(
                &storage_manager,
                storage_info_type,
                context,
                Arc::clone(&num_pending_writes),
                Arc::clone(&notifier),
                evict,
            ) {
                Ok(Some(writer)) => return Ok(writer),
                Ok(None) => {}
                Err(err) => {
                    error!(
                        storage_type = %storage_info_type,
                        shuffle_key = %context.shuffle_key(),
                        file_name = %location.file_name(),
                        error = %err,
                        "create celeborn file for storage tier failed; trying next tier"
                    );
                }
            }
        }

        error!(
            location_type = %location.storage_info.storage_type,
            order = ?order_slice,
            first_index,
            shuffle_key = %context.shuffle_key(),
            file_name = %location.file_name(),
            "Could not create file for any tier in policy order"
        );
        Err(io::Error::other(format!(
            "Create file failed for context {context}, tried {order_slice:?} firstIndex {first_index}"
        )))
    }

    fn build_meta_handler(
        &self,
        storage_manager: &Arc<dyn TierStorageManager>,
        context: &PartitionDataWriterContext,
        file_info: WriterFileInfo,
        notifier: Arc<FlushNotifier>,
    ) -> io::Result<Arc<dyn PartitionMetaHandler>> {
        match context.partition_type() {
            PartitionType::Reduce => Ok(Arc::new(ReducePartitionMetaHandler::new(
                context.is_range_read_filter(),
                file_info,
            ))),
            PartitionType::Map => {
                let disk_file_info = file_info.as_disk().cloned().ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::Unsupported,
                        "Map partitions require DiskFileInfo and cannot use MemoryTierWriter",
                    )
                })?;
                let dfs_fs = if disk_file_info.is_dfs() {
                    storage_manager.dfs_file_system(disk_file_info.storage_type())
                } else {
                    None
                };
                if context.is_segment_granularity_visible() {
                    Ok(Arc::new(SegmentMapPartitionMetaHandler::new(
                        disk_file_info,
                        notifier,
                        dfs_fs,
                        self.runtime_handle.clone(),
                    )?))
                } else {
                    Ok(Arc::new(MapPartitionMetaHandler::new(
                        disk_file_info,
                        notifier,
                        dfs_fs,
                        self.runtime_handle.clone(),
                    )?))
                }
            }
        }
    }

    fn try_create_file_by_type(
        &self,
        storage_manager: &Arc<dyn TierStorageManager>,
        storage_info_type: StorageType,
        context: &Arc<PartitionDataWriterContext>,
        num_pending_writes: Arc<AtomicI32>,
        notifier: Arc<FlushNotifier>,
        evict: bool,
    ) -> io::Result<Option<TierWriterKind>> {
        let location = context.partition_location();
        let override_type = if evict {
            storage_info_type
        } else {
            location.storage_info.storage_type
        };

        match storage_info_type {
            StorageType::Memory => {
                // Map partitions require DiskFileInfo (.index files) and cannot use memory tier.
                if context.partition_type() == PartitionType::Map {
                    return Ok(None);
                }
                if location.storage_info.is_memory_available()
                    && self.memory_file_storage_available()
                {
                    debug!(
                        shuffle_key = %context.shuffle_key(),
                        file_name = %location.file_name(),
                        "Create memory file"
                    );
                    let memory_file_info = storage_manager.create_memory_file_info(
                        context.app_id(),
                        context.shuffle_id(),
                        &location.file_name(),
                        context.user_identifier(),
                        context.partition_type(),
                        context.is_partition_split_enabled(),
                    )?;
                    let meta_handler = match self.build_meta_handler(
                        storage_manager,
                        context,
                        WriterFileInfo::Memory(Arc::clone(&memory_file_info)),
                        Arc::clone(&notifier),
                    ) {
                        Ok(h) => h,
                        Err(err) => {
                            storage_manager.unregister_memory_partition_writer_and_file_info(
                                &memory_file_info,
                                context.shuffle_key(),
                                &location.file_name(),
                            );
                            return Err(err);
                        }
                    };
                    let writer = match MemoryTierWriter::new(
                        &self.conf,
                        meta_handler,
                        num_pending_writes,
                        notifier,
                        self.source.clone(),
                        Arc::clone(&memory_file_info),
                        storage_info_type,
                        context,
                        Arc::clone(storage_manager),
                        self.memory_manager.clone(),
                    ) {
                        Ok(w) => w,
                        Err(err) => {
                            storage_manager.unregister_memory_partition_writer_and_file_info(
                                &memory_file_info,
                                context.shuffle_key(),
                                &location.file_name(),
                            );
                            return Err(err);
                        }
                    };
                    Ok(Some(TierWriterKind::Memory(writer)))
                } else {
                    warn!(
                        target_type = %storage_info_type,
                        location_type = %location.storage_info.storage_type,
                        shuffle_key = %context.shuffle_key(),
                        file_name = %location.file_name(),
                        "Not creating MEMORY file"
                    );
                    Ok(None)
                }
            }
            StorageType::Hdd
            | StorageType::Ssd
            | StorageType::Hdfs
            | StorageType::S3
            | StorageType::Oss => {
                if !storage_manager.local_or_dfs_storage_available() {
                    error!(
                        shuffle_key = %context.shuffle_key(),
                        file_name = %location.file_name(),
                        "Cannot create non-memory file because local_or_dfs_storage_available is false"
                    );
                    return Ok(None);
                }

                debug!(
                    target_type = %storage_info_type,
                    evict,
                    override_type = %override_type,
                    shuffle_key = %context.shuffle_key(),
                    file_name = %location.file_name(),
                    "Create non-memory file"
                );

                let prev_working_dir = context.working_dir();
                let created = storage_manager.create_disk_file(
                    location,
                    context.app_id(),
                    context.shuffle_id(),
                    &location.file_name(),
                    context.user_identifier(),
                    context.partition_type(),
                    context.is_partition_split_enabled(),
                    Some(override_type),
                )?;
                let created_working_dir = created.working_dir.clone();
                context.set_working_dir(created.working_dir);
                let disk_file_info = created.disk_file_info;

                let cleanup_created_disk_file = || {
                    if disk_file_info.is_local_disk() {
                        disk_file_info.delete_local_files();
                    } else if let Some(fs) =
                        storage_manager.dfs_file_system(disk_file_info.storage_type())
                    {
                        delete_all_dfs_files(
                            Some(&fs),
                            &disk_file_info,
                            self.runtime_handle.as_ref(),
                        );
                    }
                    storage_manager.unregister_disk_file_partition_writer_and_file_info(
                        context.shuffle_key(),
                        &location.file_name(),
                        created_working_dir.as_deref(),
                        &disk_file_info,
                    );
                    context.set_working_dir(prev_working_dir.clone());
                };

                let meta_handler = match self.build_meta_handler(
                    storage_manager,
                    context,
                    WriterFileInfo::Disk(Arc::clone(&disk_file_info)),
                    Arc::clone(&notifier),
                ) {
                    Ok(h) => h,
                    Err(err) => {
                        cleanup_created_disk_file();
                        return Err(err);
                    }
                };

                let writer_res = if created.is_local_flusher
                    && location.storage_info.is_local_disk_available()
                    && disk_file_info.is_local_disk()
                {
                    let disk_type = disk_file_info.storage_type();
                    LocalTierWriter::new(
                        &self.conf,
                        meta_handler,
                        num_pending_writes,
                        notifier,
                        created.flusher,
                        self.source.clone(),
                        Arc::clone(&disk_file_info),
                        disk_type,
                        Arc::clone(context),
                        Arc::clone(storage_manager),
                        self.memory_manager.clone(),
                        self.congestion_controller.clone(),
                    )
                    .map(TierWriterKind::Local)
                } else if disk_file_info.is_s3() {
                    S3TierWriter::new(
                        &self.conf,
                        meta_handler,
                        num_pending_writes,
                        notifier,
                        created.flusher,
                        self.source.clone(),
                        Arc::clone(&disk_file_info),
                        context,
                        Arc::clone(storage_manager),
                        self.memory_manager.clone(),
                        self.runtime_handle.clone(),
                    )
                    .map(TierWriterKind::S3)
                } else {
                    let dfs_type = disk_file_info.storage_type();
                    DfsTierWriter::new(
                        &self.conf,
                        meta_handler,
                        num_pending_writes,
                        notifier,
                        created.flusher,
                        self.source.clone(),
                        Arc::clone(&disk_file_info),
                        dfs_type,
                        context,
                        Arc::clone(storage_manager),
                        self.memory_manager.clone(),
                        self.runtime_handle.clone(),
                    )
                    .map(TierWriterKind::Dfs)
                };

                match writer_res {
                    Ok(writer) => Ok(Some(writer)),
                    Err(err) => {
                        cleanup_created_disk_file();
                        Err(err)
                    }
                }
            }
        }
    }
}

// ============================================================================
// PartitionDataWriter
// ============================================================================

/// Synchronized partition writer coordinating multi-tier storage, automatic memory eviction,
/// soft/hard split detection, map-partition protocol events, commit, and destruction.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.storage.PartitionDataWriter`.
pub struct PartitionDataWriter {
    split_threshold: i64,
    split_mode: PartitionSplitMode,
    partition_split_enabled: bool,
    partition_split_minimum_size: i64,
    partition_split_maximum_size: i64,
    memory_file_storage_max_file_size: i64,
    num_pending_writes: Arc<AtomicI32>,
    writer_context: Arc<PartitionDataWriterContext>,
    source: MetricsSource,
    writer_string: String,
    storage_manager: Arc<dyn TierStorageManager>,
    storage_policy: Arc<StoragePolicy>,
    memory_manager: Option<Arc<MemoryManager>>,
    notifier: Arc<FlushNotifier>,
    user_congestion_control_context: Option<Arc<UserCongestionControlContext>>,
    is_memory_tier: AtomicBool,
    closed_flag: AtomicBool,
    current_tier_writer: RwLock<Option<TierWriterKind>>,
}

impl fmt::Debug for PartitionDataWriter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PartitionDataWriter")
            .field("writer_string", &self.writer_string)
            .field("split_threshold", &self.split_threshold)
            .field("split_mode", &self.split_mode)
            .field(
                "is_memory_tier",
                &self.is_memory_tier.load(Ordering::Acquire),
            )
            .field("closed", &self.closed_flag.load(Ordering::Acquire))
            .finish()
    }
}

impl fmt::Display for PartitionDataWriter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.writer_string)
    }
}

impl PartialEq for PartitionDataWriter {
    fn eq(&self, other: &Self) -> bool {
        self.writer_string == other.writer_string
    }
}

impl Eq for PartitionDataWriter {}

impl Hash for PartitionDataWriter {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.writer_string.hash(state);
    }
}

impl PartitionDataWriter {
    /// Creates a new [`PartitionDataWriter`] using an explicit [`StoragePolicy`].
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        storage_manager: Arc<dyn TierStorageManager>,
        storage_policy: Arc<StoragePolicy>,
        worker_source: impl Into<MetricsSource>,
        conf: &CelebornConf,
        device_monitor: Arc<dyn DeviceMonitor>,
        writer_context: Arc<PartitionDataWriterContext>,
    ) -> io::Result<Arc<Self>> {
        let source = worker_source.into();
        let memory_file_storage_max_file_size = conf
            .worker_memory_file_storage_max_file_size()
            .unwrap_or(256 * 1024 * 1024);
        let partition_split_enabled = conf.worker_partition_split_enabled().unwrap_or(true);
        let partition_split_minimum_size =
            conf.partition_split_minimum_size().unwrap_or(1024 * 1024);
        let partition_split_maximum_size = conf.partition_split_maximum_size().unwrap_or(i64::MAX);
        let split_threshold = writer_context.split_threshold();
        let split_mode = writer_context.partition_split_mode();
        let shuffle_key = writer_context.shuffle_key();
        let filename = writer_context.partition_location().file_name();
        let writer_string = format!("{shuffle_key}-{filename}-partition-writer");

        debug!(
            writer = %writer_string,
            split_threshold,
            split_mode = %split_mode,
            "Creating PartitionDataWriter"
        );

        let cc = storage_policy
            .congestion_controller
            .clone()
            .or_else(CongestionController::instance);
        let user_congestion_control_context =
            cc.map(|ctrl| ctrl.get_user_congestion_context(writer_context.user_identifier()));

        let memory_manager = storage_policy.memory_manager.clone();
        let num_pending_writes = Arc::new(AtomicI32::new(0));
        let notifier = Arc::new(FlushNotifier::new());

        let writer = Arc::new(Self {
            split_threshold,
            split_mode,
            partition_split_enabled,
            partition_split_minimum_size,
            partition_split_maximum_size,
            memory_file_storage_max_file_size,
            num_pending_writes: Arc::clone(&num_pending_writes),
            writer_context: Arc::clone(&writer_context),
            source,
            writer_string,
            storage_manager,
            storage_policy: Arc::clone(&storage_policy),
            memory_manager,
            notifier: Arc::clone(&notifier),
            user_congestion_control_context,
            is_memory_tier: AtomicBool::new(false),
            closed_flag: AtomicBool::new(false),
            current_tier_writer: RwLock::new(None),
        });

        // Hold `current_tier_writer` across context binding and initial tier creation so that
        // any concurrent `destroy()`, `evict()`, or `flush()` triggered via `StorageManager` or
        // `DeviceMonitor` registration waits until `initial_tier` is installed instead of
        // observing `None`.
        let mut current_tier_guard = writer.current_tier_writer.write();
        writer_context.set_partition_data_writer(&writer);
        writer_context.set_device_monitor(device_monitor);

        let initial_tier =
            storage_policy.create_file_writer(&writer_context, num_pending_writes, notifier)?;
        writer
            .is_memory_tier
            .store(initial_tier.is_memory(), Ordering::Release);
        *current_tier_guard = Some(initial_tier);
        drop(current_tier_guard);

        Ok(writer)
    }

    /// Convenience constructor building a default [`StoragePolicy`] from `conf` and
    /// `storage_manager`.
    pub fn with_default_policy(
        storage_manager: Arc<dyn TierStorageManager>,
        worker_source: impl Into<MetricsSource>,
        conf: &CelebornConf,
        device_monitor: Arc<dyn DeviceMonitor>,
        writer_context: Arc<PartitionDataWriterContext>,
    ) -> io::Result<Arc<Self>> {
        let source = worker_source.into();
        let policy = Arc::new(StoragePolicy::new(
            conf.clone(),
            Arc::clone(&storage_manager),
            source.clone(),
        ));
        Self::new(
            storage_manager,
            policy,
            source,
            conf,
            device_monitor,
            writer_context,
        )
    }

    fn effective_memory_manager(&self) -> Option<Arc<MemoryManager>> {
        self.memory_manager
            .clone()
            .or_else(MemoryManager::global_instance)
    }

    fn memory_file_storage_available(&self) -> bool {
        self.effective_memory_manager()
            .is_some_and(|mm| mm.memory_file_storage_available())
    }

    /// Returns the active [`DiskFileInfo`], or `None` if currently backed by memory tier.
    pub fn get_disk_file_info(&self) -> Option<Arc<DiskFileInfo>> {
        let guard = self.current_tier_writer.read();
        guard
            .as_ref()
            .and_then(|w| w.file_info().as_disk().cloned())
    }

    /// Returns the active [`MemoryFileInfo`], or `None` if backed by disk/DFS/S3.
    pub fn get_memory_file_info(&self) -> Option<Arc<MemoryFileInfo>> {
        let guard = self.current_tier_writer.read();
        guard
            .as_ref()
            .and_then(|w| w.file_info().as_memory().cloned())
    }

    /// Returns the current [`WriterFileInfo`] (memory or disk/DFS).
    pub fn get_current_file_info(&self) -> Option<WriterFileInfo> {
        self.current_tier_writer
            .read()
            .as_ref()
            .map(TierWriter::file_info)
    }

    /// Returns the current file path (`""` for memory tier).
    pub fn get_file_path(&self) -> String {
        self.get_disk_file_info()
            .map(|d| d.file_path().to_string())
            .unwrap_or_default()
    }

    /// Returns the active storage tier type.
    pub fn current_storage_type(&self) -> Option<StorageType> {
        self.current_tier_writer
            .read()
            .as_ref()
            .map(TierWriter::storage_type)
    }

    /// Increments the pending-write counter prior to enqueuing a push write.
    #[inline]
    pub fn increment_pending_writes(&self) -> i32 {
        self.num_pending_writes.fetch_add(1, Ordering::AcqRel) + 1
    }

    /// Decrements the pending-write counter (e.g., if a write is aborted before `write()`).
    #[inline]
    pub fn decrement_pending_writes(&self) -> i32 {
        self.num_pending_writes.fetch_sub(1, Ordering::AcqRel) - 1
    }

    /// Returns the current pending-write count.
    #[inline]
    pub fn num_pending_writes(&self) -> i32 {
        self.num_pending_writes.load(Ordering::Acquire)
    }

    /// Flushes currently buffered data to the underlying tier flusher.
    pub fn flush(&self) -> io::Result<()> {
        let guard = self.current_tier_writer.read();
        if let Some(ref writer) = *guard {
            writer.flush(false, false)?;
        }
        Ok(())
    }

    /// Triggered by `StorageManager` during direct-memory trim actions.
    pub fn flush_on_memory_pressure(&self) -> io::Result<()> {
        self.flush()
    }

    /// Returns `true` if this memory-backed writer must hard-split because no disk/DFS storage
    /// is available and either the file exceeded `workerMemoryFileStorageMaxFileSize` or memory
    /// file storage is exhausted.
    ///
    /// Uses a lock-free fast path so disk-backed writers never contend with writes/evictions.
    pub fn need_hard_split_for_memory_shuffle_storage(&self) -> bool {
        if !self.is_memory_tier.load(Ordering::Acquire) {
            return false;
        }
        let guard = self.current_tier_writer.read();
        let Some(TierWriterKind::Memory(ref mem)) = *guard else {
            return false;
        };
        !self.storage_manager.local_or_dfs_storage_available()
            && (mem.file_length() > self.memory_file_storage_max_file_size
                || !self.memory_file_storage_available())
    }

    #[inline]
    fn check_disk_split(
        &self,
        writer: &TierWriterKind,
        is_primary: bool,
        disk_full: bool,
    ) -> StatusCode {
        if !self.partition_split_enabled {
            return StatusCode::NoSplit;
        }
        let Some(file_len) = writer.disk_file_length() else {
            return StatusCode::NoSplit;
        };
        if disk_full && file_len > self.partition_split_minimum_size {
            StatusCode::HardSplit
        } else if is_primary && file_len > self.split_threshold {
            if self.split_mode == PartitionSplitMode::Soft
                && file_len < self.partition_split_maximum_size
            {
                StatusCode::SoftSplit
            } else {
                StatusCode::HardSplit
            }
        } else {
            StatusCode::NoSplit
        }
    }

    /// Evaluates whether the partition should trigger `HARD_SPLIT`, `SOFT_SPLIT`, or `NO_SPLIT`,
    /// mirroring `PushDataHandler.checkDiskFullAndSplit`.
    pub fn check_split(&self, is_primary: bool, disk_full: bool) -> StatusCode {
        if self.is_memory_tier.load(Ordering::Acquire) {
            let guard = self.current_tier_writer.read();
            return match guard.as_ref() {
                Some(TierWriterKind::Memory(mem)) => {
                    if !self.storage_manager.local_or_dfs_storage_available()
                        && (mem.file_length() > self.memory_file_storage_max_file_size
                            || !self.memory_file_storage_available())
                    {
                        info!(
                            writer = %self.writer_string,
                            "Trigger HARD_SPLIT for memory shuffle file"
                        );
                        StatusCode::HardSplit
                    } else {
                        StatusCode::NoSplit
                    }
                }
                Some(other) => self.check_disk_split(other, is_primary, disk_full),
                None => StatusCode::NoSplit,
            };
        }
        if !self.partition_split_enabled || (!disk_full && !is_primary) {
            return StatusCode::NoSplit;
        }
        let guard = self.current_tier_writer.read();
        match guard.as_ref() {
            Some(writer) => self.check_disk_split(writer, is_primary, disk_full),
            None => StatusCode::NoSplit,
        }
    }

    /// Writes `data` into the active tier writer, automatically evicting from memory to disk/DFS/S3
    /// first if `need_evict()` holds.
    pub fn write(&self, data: Bytes) -> io::Result<()> {
        {
            let guard = self.current_tier_writer.read();
            let writer = guard
                .as_ref()
                .ok_or_else(|| io::Error::other("PartitionDataWriter has no active tier writer"))?;
            if !writer.need_evict() {
                return writer.write(data);
            }
        }
        let mut guard = self.current_tier_writer.write();
        let need_evict = guard.as_ref().is_some_and(TierWriter::need_evict);
        if need_evict {
            self.evict_locked(&mut guard, false)?;
        }
        let writer = guard
            .as_ref()
            .ok_or_else(|| io::Error::other("PartitionDataWriter has no active tier writer"))?;
        writer.write(data)
    }

    /// Returns the `RoaringBitmap` of map IDs written if `range_read_filter` is enabled.
    pub fn get_map_id_bitmap(&self) -> Option<RoaringBitmap> {
        let guard = self.current_tier_writer.read();
        guard
            .as_ref()
            .and_then(|w| w.meta_handler().get_map_id_bitmap())
    }

    /// Computes the committed [`StorageInfo`] for `CommitFilesResponse`, or `None` if a DFS/S3
    /// peer already committed the partition and this copy was deleted.
    ///
    /// Mirrors `PartitionDataWriter.getStorageInfo()`.
    pub fn get_storage_info(&self) -> Option<StorageInfo> {
        let guard = self.current_tier_writer.read();
        let writer = guard.as_ref()?;
        let file_info = writer.file_info();
        let mut storage_info = match &file_info {
            WriterFileInfo::Disk(disk_file_info) => {
                if disk_file_info.is_dfs() {
                    if writer.is_deleted() {
                        return None;
                    } else if disk_file_info.is_s3() {
                        StorageInfo::with_type_and_path(
                            StorageType::S3,
                            true,
                            disk_file_info.file_path(),
                        )
                    } else if disk_file_info.is_oss() {
                        StorageInfo::with_type_and_path(
                            StorageType::Oss,
                            true,
                            disk_file_info.file_path(),
                        )
                    } else {
                        StorageInfo::with_type_and_path(
                            StorageType::Hdfs,
                            true,
                            disk_file_info.file_path(),
                        )
                    }
                } else {
                    StorageInfo::with_type_and_path(disk_file_info.storage_type(), true, "")
                }
            }
            WriterFileInfo::Memory(_) => {
                StorageInfo::with_type_and_path(StorageType::Memory, true, "")
            }
        };

        if let Some(reduce_meta) = file_info.reduce_file_meta() {
            storage_info.file_size = file_info.file_length();
            storage_info.chunk_offsets = reduce_meta.chunk_offsets();
        }
        Some(storage_info)
    }

    /// Returns `true` if the writer has been closed or destroyed.
    #[inline]
    pub fn is_closed(&self) -> bool {
        self.closed_flag.load(Ordering::Acquire)
    }

    /// Evicts this writer from its current tier (typically `MEMORY`) to the next available tier
    /// according to [`StoragePolicy`].
    ///
    /// When `check_close` is `true`, already-closed writers are skipped and `Ok(false)` is returned.
    pub fn evict(&self, check_close: bool) -> io::Result<bool> {
        let mut guard = self.current_tier_writer.write();
        self.evict_locked(&mut guard, check_close)
    }

    fn evict_locked(
        &self,
        guard: &mut Option<TierWriterKind>,
        check_close: bool,
    ) -> io::Result<bool> {
        let Some(ref current) = *guard else {
            return Ok(false);
        };
        if check_close && current.is_closed() {
            return Ok(false);
        }
        let prev_working_dir = self.writer_context.working_dir();
        let Some(new_tier_writer) = self.storage_policy.get_evicted_file_writer(
            current,
            &self.writer_context,
            Arc::clone(&self.num_pending_writes),
            Arc::clone(&self.notifier),
        )?
        else {
            return Err(io::Error::other(format!(
                "No eviction policy configured for storage type {}",
                current.storage_type()
            )));
        };
        if let Err(err) = current.evict(&new_tier_writer) {
            let target_working_dir = self.writer_context.working_dir();
            new_tier_writer.abort_eviction_target(target_working_dir.as_deref());
            self.writer_context.set_working_dir(prev_working_dir);
            return Err(err);
        }
        let is_mem = new_tier_writer.is_memory();
        *guard = Some(new_tier_writer);
        self.is_memory_tier.store(is_mem, Ordering::Release);
        Ok(true)
    }

    /// Destroys this writer, recording `err`, aborting in-progress S3/OSS multipart uploads,
    /// releasing buffers, and deleting local/DFS files.
    pub fn destroy(&self, err: io::Error) {
        let guard = self.current_tier_writer.read();
        self.closed_flag.store(true, Ordering::Release);
        if let Some(ref writer) = *guard {
            writer.destroy(err);
        }
    }

    /// Commits and closes this writer, updating `WorkerSource::PARTITION_FILE_SIZE` histogram
    /// and returning the final file length in bytes.
    pub fn close(&self) -> io::Result<i64> {
        let guard = self.current_tier_writer.read();
        let writer = guard
            .as_ref()
            .ok_or_else(|| io::Error::other("PartitionDataWriter has no active tier writer"))?;
        let res = writer.close();
        if writer.is_closed() {
            self.closed_flag.store(true, Ordering::Release);
        }
        let length = res?;
        self.source
            .as_abstract()
            .update_histogram(WorkerSource::PARTITION_FILE_SIZE, length);
        Ok(length)
    }

    /// Alias for [`Self::close`] matching commit terminology.
    #[inline]
    pub fn commit(&self) -> io::Result<i64> {
        self.close()
    }

    /// Returns the first flush/device error recorded on this writer's [`FlushNotifier`], if any.
    pub fn get_exception(&self) -> Option<Arc<io::Error>> {
        if self.notifier.has_exception() {
            self.notifier.exception()
        } else {
            None
        }
    }

    #[inline]
    pub fn get_split_threshold(&self) -> i64 {
        self.split_threshold
    }

    #[inline]
    pub fn get_split_mode(&self) -> PartitionSplitMode {
        self.split_mode
    }

    #[inline]
    pub fn get_user_congestion_control_context(&self) -> Option<Arc<UserCongestionControlContext>> {
        self.user_congestion_control_context.clone()
    }

    /// Dispatches a map-partition protocol event (`PbPushDataHandShake`, `PbRegionStart`,
    /// `PbSegmentStart`, `PbRegionFinish`) to the active [`PartitionMetaHandler`].
    pub fn handle_events(&self, event: &PartitionEvent) -> io::Result<()> {
        let guard = self.current_tier_writer.read();
        let writer = guard
            .as_ref()
            .ok_or_else(|| io::Error::other("PartitionDataWriter has no active tier writer"))?;
        writer.meta_handler().handle_event(event)
    }

    /// Convenience helper dispatching [`PbPushDataHandShake`].
    pub fn push_data_handshake(&self, num_partitions: i32, buffer_size: i32) -> io::Result<()> {
        let loc = self.writer_context.partition_location();
        self.handle_events(&PartitionEvent::PushDataHandShake(PbPushDataHandShake {
            mode: loc.mode.to_pb() as i32,
            shuffle_key: self.writer_context.shuffle_key().to_string(),
            partition_unique_id: loc.unique_id(),
            attempt_id: 0,
            num_partitions,
            buffer_size,
        }))
    }

    /// Convenience helper dispatching [`PbRegionStart`].
    pub fn region_start(&self, current_region_index: i32, is_broadcast: bool) -> io::Result<()> {
        let loc = self.writer_context.partition_location();
        self.handle_events(&PartitionEvent::RegionStart(PbRegionStart {
            mode: loc.mode.to_pb() as i32,
            shuffle_key: self.writer_context.shuffle_key().to_string(),
            partition_unique_id: loc.unique_id(),
            attempt_id: 0,
            current_region_index,
            is_broadcast,
        }))
    }

    /// Convenience helper dispatching [`PbRegionFinish`].
    pub fn region_finish(&self) -> io::Result<()> {
        let loc = self.writer_context.partition_location();
        self.handle_events(&PartitionEvent::RegionFinish(PbRegionFinish {
            mode: loc.mode.to_pb() as i32,
            shuffle_key: self.writer_context.shuffle_key().to_string(),
            partition_unique_id: loc.unique_id(),
            attempt_id: 0,
        }))
    }

    /// Convenience helper dispatching [`PbSegmentStart`].
    pub fn segment_start(&self, sub_partition_id: i32, segment_id: i32) -> io::Result<()> {
        let loc = self.writer_context.partition_location();
        self.handle_events(&PartitionEvent::SegmentStart(PbSegmentStart {
            mode: loc.mode.to_pb() as i32,
            shuffle_key: self.writer_context.shuffle_key().to_string(),
            partition_unique_id: loc.unique_id(),
            attempt_id: 0,
            sub_partition_id,
            segment_id,
        }))
    }

    /// Waits up to `timeout` for the active map-partition region to finish.
    pub fn check_partition_region_finished(&self, timeout: Duration) -> bool {
        let handler = self.get_meta_handler();
        match handler {
            Some(h) => h.check_partition_region_finished(timeout),
            None => true,
        }
    }

    /// Returns the active [`PartitionMetaHandler`].
    pub fn get_meta_handler(&self) -> Option<Arc<dyn PartitionMetaHandler>> {
        self.current_tier_writer
            .read()
            .as_ref()
            .map(TierWriter::meta_handler)
    }

    /// Returns the active [`Flusher`] (`None` when writing to `MEMORY`).
    pub fn get_flusher(&self) -> Option<Arc<dyn Flusher>> {
        self.current_tier_writer
            .read()
            .as_ref()
            .and_then(TierWriter::flusher)
    }

    /// Returns the shared [`PartitionDataWriterContext`].
    #[inline]
    pub fn writer_context(&self) -> &Arc<PartitionDataWriterContext> {
        &self.writer_context
    }

    /// Returns the shared [`FlushNotifier`].
    #[inline]
    pub fn notifier(&self) -> &Arc<FlushNotifier> {
        &self.notifier
    }
}

impl DeviceObserver for PartitionDataWriter {
    fn notify_error(&self, mount_point: &str, disk_status: DiskStatus) {
        self.destroy(io::Error::other(format!(
            "Destroy FileWriter {} by device ERROR. Disk: {} Status: {}",
            self, mount_point, disk_status
        )));
    }

    fn notify_healthy(&self, _mount_point: &str) {}

    fn notify_high_disk_usage(&self, _mount_point: &str) {}

    fn notify_non_critical_error(&self, _mount_point: &str, _disk_status: DiskStatus) {}
}

// ============================================================================
// WorkingPartition
// ============================================================================

/// Pairs a [`PartitionLocation`] with its active [`PartitionDataWriter`].
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.WorkingPartition` (`extends PartitionLocation`),
/// implementing [`Deref<Target = PartitionLocation>`] and matching `PartitionLocation` equality
/// and hashing semantics.
#[derive(Debug, Clone)]
pub struct WorkingPartition {
    partition_location: PartitionLocation,
    partition_data_writer: Arc<PartitionDataWriter>,
}

impl WorkingPartition {
    /// Creates a new [`WorkingPartition`] wrapping `partition_location` and `partition_data_writer`.
    pub fn new(
        partition_location: PartitionLocation,
        partition_data_writer: Arc<PartitionDataWriter>,
    ) -> Self {
        Self {
            partition_location,
            partition_data_writer,
        }
    }

    /// Returns the associated [`PartitionDataWriter`] (`WorkingPartition.getFileWriter`).
    #[inline]
    pub fn get_file_writer(&self) -> &Arc<PartitionDataWriter> {
        &self.partition_data_writer
    }

    /// Alias for [`Self::get_file_writer`].
    #[inline]
    pub fn file_writer(&self) -> &Arc<PartitionDataWriter> {
        &self.partition_data_writer
    }

    /// Borrows the underlying [`PartitionLocation`].
    #[inline]
    pub fn partition_location(&self) -> &PartitionLocation {
        &self.partition_location
    }

    /// Mutably borrows the underlying [`PartitionLocation`].
    #[inline]
    pub fn partition_location_mut(&mut self) -> &mut PartitionLocation {
        &mut self.partition_location
    }

    /// Consumes this wrapper and returns the inner [`PartitionLocation`].
    #[inline]
    pub fn into_partition_location(self) -> PartitionLocation {
        self.partition_location
    }
}

impl Deref for WorkingPartition {
    type Target = PartitionLocation;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.partition_location
    }
}

impl DerefMut for WorkingPartition {
    #[inline]
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.partition_location
    }
}

impl PartialEq for WorkingPartition {
    fn eq(&self, other: &Self) -> bool {
        self.partition_location == other.partition_location
    }
}

impl Eq for WorkingPartition {}

impl Hash for WorkingPartition {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.partition_location.hash(state);
    }
}

// ============================================================================
// Unit Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::domain::PartitionMode;
    use crate::proto::file_meta::FileMeta;
    use crate::storage::congestion::{NoopMemoryUsageProvider, SystemClock};
    use crate::storage::device_flusher::{
        empty_device_monitor, FlusherOptions, HdfsFlusher, LocalFlusher, S3Flusher,
    };
    use crate::storage::memory::MemoryManagerOptions;
    use dashmap::DashMap;
    use std::sync::atomic::AtomicUsize;
    use tempfile::TempDir;

    fn test_user() -> UserIdentifier {
        UserIdentifier::new("default", "alice").expect("valid user")
    }

    fn test_location(
        id: i32,
        epoch: i32,
        mode: PartitionMode,
        storage_type: StorageType,
        available_types: i32,
    ) -> PartitionLocation {
        let mut loc = PartitionLocation::new(id, epoch, "127.0.0.1", 9001, 9002, 9003, 9004, mode);
        loc.storage_info = StorageInfo::with_mount_point("", storage_type, available_types);
        loc
    }

    fn make_reduce_batch(map_id: i32, attempt_id: i32, batch_id: i32, payload: &[u8]) -> Bytes {
        let header = ReduceBatchHeader {
            map_id,
            attempt_id,
            batch_id,
            compressed_size: payload.len() as i32,
        };
        let mut out = BytesMut::with_capacity(BATCH_HEADER_SIZE + payload.len());
        out.extend_from_slice(&header.encode());
        out.extend_from_slice(payload);
        out.freeze()
    }

    fn make_map_record(
        sub_partition_id: i32,
        attempt_id: i32,
        batch_id: i32,
        payload: &[u8],
    ) -> Bytes {
        let header = MapRecordHeader {
            sub_partition_id,
            attempt_id,
            batch_id,
            data_length: payload.len() as i32,
        };
        let mut out = BytesMut::with_capacity(BATCH_HEADER_SIZE + payload.len());
        out.extend_from_slice(&header.encode());
        out.extend_from_slice(payload);
        out.freeze()
    }

    fn test_worker_source(conf: &CelebornConf) -> Arc<WorkerSource> {
        Arc::new(WorkerSource::new(conf))
    }

    fn test_memory_manager(
        conf: &CelebornConf,
        _source: &Arc<WorkerSource>,
        max_direct_memory: i64,
    ) -> Arc<MemoryManager> {
        let opts = MemoryManagerOptions {
            max_direct_memory: Some(max_direct_memory),
            start_background_tasks: false,
            ..Default::default()
        };
        MemoryManager::with_options(conf, opts).expect("memory manager")
    }

    // --- Mock DFS Filesystem & Mock Multipart Uploader ---

    struct InMemoryDfsSink {
        path: String,
        files: Arc<DashMap<String, Vec<u8>>>,
        fail_writes: Arc<AtomicBool>,
    }

    impl DfsFlushSink for InMemoryDfsSink {
        fn write_bytes(&self, data: Bytes) -> BoxFuture<'_, RemoteStorageResult<usize>> {
            let path = self.path.clone();
            let files = Arc::clone(&self.files);
            let fail = self.fail_writes.load(Ordering::Acquire);
            Box::pin(async move {
                if fail {
                    return Err(RemoteStorageError::Io(io::Error::other(
                        "injected DFS flush error",
                    )));
                }
                let len = data.len();
                files.entry(path).or_default().extend_from_slice(&data);
                Ok(len)
            })
        }
    }

    struct InMemoryDfsFs {
        storage_type: StorageType,
        files: Arc<DashMap<String, Vec<u8>>>,
        fail_writes: Arc<AtomicBool>,
    }

    impl InMemoryDfsFs {
        fn new(storage_type: StorageType) -> Arc<Self> {
            Arc::new(Self {
                storage_type,
                files: Arc::new(DashMap::new()),
                fail_writes: Arc::new(AtomicBool::new(false)),
            })
        }

        fn insert_file(&self, path: &str, data: Vec<u8>) {
            self.files.insert(path.to_string(), data);
        }

        fn get_file(&self, path: &str) -> Option<Vec<u8>> {
            self.files.get(path).map(|v| v.clone())
        }

        fn contains(&self, path: &str) -> bool {
            self.files.contains_key(path)
        }
    }

    impl DfsFileSystem for InMemoryDfsFs {
        fn storage_type(&self) -> StorageType {
            self.storage_type
        }

        fn create_empty<'a>(
            &'a self,
            path: &'a str,
            _overwrite: bool,
            _replication: Option<u32>,
        ) -> BoxFuture<'a, RemoteStorageResult<()>> {
            Box::pin(async move {
                self.files.insert(path.to_string(), Vec::new());
                Ok(())
            })
        }

        fn create_writer<'a>(
            &'a self,
            path: &'a str,
            _overwrite: bool,
            _replication: Option<u32>,
        ) -> BoxFuture<'a, RemoteStorageResult<DfsWriterHandle>> {
            Box::pin(async move {
                self.files.insert(path.to_string(), Vec::new());
                let sink = Arc::new(InMemoryDfsSink {
                    path: path.to_string(),
                    files: Arc::clone(&self.files),
                    fail_writes: Arc::clone(&self.fail_writes),
                });
                Ok(DfsWriterHandle::Custom(sink))
            })
        }

        fn write_file<'a>(
            &'a self,
            path: &'a str,
            data: Bytes,
            _overwrite: bool,
            _replication: Option<u32>,
        ) -> BoxFuture<'a, RemoteStorageResult<()>> {
            Box::pin(async move {
                self.files.insert(path.to_string(), data.to_vec());
                Ok(())
            })
        }

        fn append_bytes<'a>(
            &'a self,
            path: &'a str,
            data: Bytes,
        ) -> BoxFuture<'a, RemoteStorageResult<()>> {
            Box::pin(async move {
                self.files
                    .entry(path.to_string())
                    .or_default()
                    .extend_from_slice(&data);
                Ok(())
            })
        }

        fn exists<'a>(&'a self, path: &'a str) -> BoxFuture<'a, RemoteStorageResult<bool>> {
            Box::pin(async move { Ok(self.files.contains_key(path)) })
        }

        fn delete<'a>(
            &'a self,
            path: &'a str,
            _recursive: bool,
        ) -> BoxFuture<'a, RemoteStorageResult<bool>> {
            Box::pin(async move { Ok(self.files.remove(path).is_some()) })
        }

        fn custom_append_sink(&self, path: &str) -> Option<Arc<dyn DfsFlushSink>> {
            Some(Arc::new(InMemoryDfsSink {
                path: path.to_string(),
                files: Arc::clone(&self.files),
                fail_writes: Arc::clone(&self.fail_writes),
            }))
        }
    }

    struct MockMultipartUploader {
        key: String,
        started: AtomicUsize,
        completed: AtomicUsize,
        aborted: AtomicUsize,
        closed: AtomicUsize,
        fail_put_part: AtomicBool,
        fail_complete: AtomicBool,
        parts: Mutex<Vec<(i32, Bytes, bool)>>,
        s3_fs: Option<Arc<InMemoryDfsFs>>,
    }

    impl MockMultipartUploader {
        fn new(key: impl Into<String>, s3_fs: Option<Arc<InMemoryDfsFs>>) -> Arc<Self> {
            Arc::new(Self {
                key: key.into(),
                started: AtomicUsize::new(0),
                completed: AtomicUsize::new(0),
                aborted: AtomicUsize::new(0),
                closed: AtomicUsize::new(0),
                fail_put_part: AtomicBool::new(false),
                fail_complete: AtomicBool::new(false),
                parts: Mutex::new(Vec::new()),
                s3_fs,
            })
        }

        fn assembled_bytes(&self) -> Vec<u8> {
            let mut parts = self.parts.lock().clone();
            parts.sort_by_key(|(n, _, _)| *n);
            let mut out = Vec::new();
            for (_, b, _) in parts {
                out.extend_from_slice(&b);
            }
            out
        }
    }

    impl MultipartUploadHandler for MockMultipartUploader {
        fn start_upload(&self) -> BoxFuture<'_, RemoteStorageResult<()>> {
            Box::pin(async move {
                self.started.fetch_add(1, Ordering::AcqRel);
                Ok(())
            })
        }

        fn put_part(
            &self,
            data: Bytes,
            part_number: i32,
            final_flush: bool,
        ) -> BoxFuture<'_, RemoteStorageResult<()>> {
            Box::pin(async move {
                if self.fail_put_part.load(Ordering::Acquire) {
                    return Err(RemoteStorageError::Transport(
                        "injected S3 put_part failure".to_string(),
                    ));
                }
                self.parts.lock().push((part_number, data, final_flush));
                Ok(())
            })
        }

        fn complete(&self) -> BoxFuture<'_, RemoteStorageResult<()>> {
            Box::pin(async move {
                if self.fail_complete.load(Ordering::Acquire) {
                    return Err(RemoteStorageError::Transport(
                        "injected multipart complete failure".to_string(),
                    ));
                }
                self.completed.fetch_add(1, Ordering::AcqRel);
                if let Some(ref fs) = self.s3_fs {
                    fs.insert_file(&self.key, self.assembled_bytes());
                }
                Ok(())
            })
        }

        fn abort(&self) -> BoxFuture<'_, RemoteStorageResult<()>> {
            Box::pin(async move {
                self.aborted.fetch_add(1, Ordering::AcqRel);
                self.parts.lock().clear();
                Ok(())
            })
        }

        fn close(&self) {
            self.closed.fetch_add(1, Ordering::AcqRel);
        }
    }

    // --- Mock TierStorageManager ---

    struct MockStorageManager {
        conf: CelebornConf,
        local_dir: Option<PathBuf>,
        local_flusher: Option<Arc<LocalFlusher>>,
        hdfs_flusher: Option<Arc<HdfsFlusher>>,
        s3_flusher: Option<Arc<S3Flusher>>,
        hdfs_fs: Option<Arc<InMemoryDfsFs>>,
        s3_fs: Option<Arc<InMemoryDfsFs>>,
        s3_uploaders: DashMap<String, Arc<MockMultipartUploader>>,
        fail_s3_put_part: AtomicBool,
        local_or_dfs_available: AtomicBool,
        memory_writers: AtomicUsize,
        unregistered_memory: AtomicUsize,
        disk_writers: AtomicUsize,
        committed_files: DashMap<(String, String), Arc<DiskFileInfo>>,
        evicted_total: AtomicUsize,
        evicted_local: AtomicUsize,
        evicted_dfs: AtomicUsize,
    }

    impl MockStorageManager {
        fn new(
            conf: CelebornConf,
            local_dir: Option<PathBuf>,
            local_flusher: Option<Arc<LocalFlusher>>,
            hdfs_flusher: Option<Arc<HdfsFlusher>>,
            s3_flusher: Option<Arc<S3Flusher>>,
            hdfs_fs: Option<Arc<InMemoryDfsFs>>,
            s3_fs: Option<Arc<InMemoryDfsFs>>,
        ) -> Arc<Self> {
            let has_non_mem =
                local_flusher.is_some() || hdfs_flusher.is_some() || s3_flusher.is_some();
            Arc::new(Self {
                conf,
                local_dir,
                local_flusher,
                hdfs_flusher,
                s3_flusher,
                hdfs_fs,
                s3_fs,
                s3_uploaders: DashMap::new(),
                fail_s3_put_part: AtomicBool::new(false),
                local_or_dfs_available: AtomicBool::new(has_non_mem),
                memory_writers: AtomicUsize::new(0),
                unregistered_memory: AtomicUsize::new(0),
                disk_writers: AtomicUsize::new(0),
                committed_files: DashMap::new(),
                evicted_total: AtomicUsize::new(0),
                evicted_local: AtomicUsize::new(0),
                evicted_dfs: AtomicUsize::new(0),
            })
        }
    }

    impl TierStorageManager for MockStorageManager {
        fn local_or_dfs_storage_available(&self) -> bool {
            self.local_or_dfs_available.load(Ordering::Acquire)
        }

        fn create_memory_file_info(
            &self,
            _app_id: &str,
            _shuffle_id: i32,
            _file_name: &str,
            user_identifier: &UserIdentifier,
            partition_type: PartitionType,
            partition_split_enabled: bool,
        ) -> io::Result<Arc<MemoryFileInfo>> {
            let chunk_size = self.conf.shuffle_chunk_size().unwrap_or(8 * 1024 * 1024);
            let meta = match partition_type {
                PartitionType::Reduce => FileMeta::Reduce(ReduceFileMeta::new(chunk_size)),
                PartitionType::Map => FileMeta::Map(MapFileMeta::default()),
            };
            Ok(Arc::new(MemoryFileInfo::new(
                user_identifier.clone(),
                partition_split_enabled,
                meta,
            )))
        }

        fn create_disk_file(
            &self,
            location: &PartitionLocation,
            app_id: &str,
            shuffle_id: i32,
            file_name: &str,
            user_identifier: &UserIdentifier,
            partition_type: PartitionType,
            partition_split_enabled: bool,
            override_storage_type: Option<StorageType>,
        ) -> io::Result<CreatedDiskFile> {
            let storage_type = override_storage_type.unwrap_or(location.storage_info.storage_type);
            let chunk_size = self.conf.shuffle_chunk_size().unwrap_or(8 * 1024 * 1024);
            let meta = match partition_type {
                PartitionType::Reduce => FileMeta::Reduce(ReduceFileMeta::new(chunk_size)),
                PartitionType::Map => FileMeta::Map(MapFileMeta::default()),
            };

            match storage_type {
                StorageType::Hdd | StorageType::Ssd => {
                    let flusher = self.local_flusher.as_ref().ok_or_else(|| {
                        io::Error::new(io::ErrorKind::NotFound, "no local flusher")
                    })?;
                    let base_dir = self
                        .local_dir
                        .as_ref()
                        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "no local dir"))?;
                    let shuffle_dir = base_dir.join(app_id).join(shuffle_id.to_string());
                    std::fs::create_dir_all(&shuffle_dir)?;
                    let file_path = shuffle_dir.join(file_name);
                    let disk_file_info = Arc::new(DiskFileInfo::new(
                        user_identifier.clone(),
                        partition_split_enabled,
                        meta,
                        file_path.to_string_lossy().to_string(),
                        flusher.disk_type(),
                    ));
                    Ok(CreatedDiskFile {
                        flusher: Arc::clone(flusher) as Arc<dyn Flusher>,
                        disk_file_info,
                        working_dir: Some(base_dir.clone()),
                        is_local_flusher: true,
                    })
                }
                StorageType::Hdfs => {
                    let flusher = self.hdfs_flusher.as_ref().ok_or_else(|| {
                        io::Error::new(io::ErrorKind::NotFound, "no hdfs flusher")
                    })?;
                    let path = format!("hdfs://nn:9000/celeborn/{app_id}/{shuffle_id}/{file_name}");
                    let disk_file_info = Arc::new(DiskFileInfo::new(
                        user_identifier.clone(),
                        partition_split_enabled,
                        meta,
                        path,
                        StorageType::Hdfs,
                    ));
                    Ok(CreatedDiskFile {
                        flusher: Arc::clone(flusher) as Arc<dyn Flusher>,
                        disk_file_info,
                        working_dir: None,
                        is_local_flusher: false,
                    })
                }
                StorageType::S3 => {
                    let flusher = self
                        .s3_flusher
                        .as_ref()
                        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "no s3 flusher"))?;
                    let path =
                        format!("s3a://test-bucket/celeborn/{app_id}/{shuffle_id}/{file_name}");
                    let disk_file_info = Arc::new(DiskFileInfo::new(
                        user_identifier.clone(),
                        partition_split_enabled,
                        meta,
                        path,
                        StorageType::S3,
                    ));
                    Ok(CreatedDiskFile {
                        flusher: Arc::clone(flusher) as Arc<dyn Flusher>,
                        disk_file_info,
                        working_dir: None,
                        is_local_flusher: false,
                    })
                }
                other => Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    format!("unsupported storage type {other} in mock"),
                )),
            }
        }

        fn register_memory_partition_writer(
            &self,
            _writer: Arc<PartitionDataWriter>,
            _file_info: Arc<MemoryFileInfo>,
        ) {
            self.memory_writers.fetch_add(1, Ordering::AcqRel);
        }

        fn unregister_memory_partition_writer_and_file_info(
            &self,
            _file_info: &Arc<MemoryFileInfo>,
            _shuffle_key: &str,
            _file_name: &str,
        ) {
            self.unregistered_memory.fetch_add(1, Ordering::AcqRel);
        }

        fn register_disk_file_partition_writer(
            &self,
            writer: Arc<PartitionDataWriter>,
            _working_dir: Option<&Path>,
            file_info: Arc<DiskFileInfo>,
        ) {
            self.disk_writers.fetch_add(1, Ordering::AcqRel);
            if file_info.is_local_disk() {
                if let Some(dm) = writer.writer_context().device_monitor() {
                    let obs: Arc<dyn DeviceObserver> =
                        Arc::clone(&writer) as Arc<dyn DeviceObserver>;
                    let id = dm.register_file_writer(obs, file_info.file_path());
                    writer.writer_context().set_device_observer_id(id);
                }
            }
        }

        fn notify_file_info_committed(
            &self,
            shuffle_key: &str,
            file_name: &str,
            file_info: Arc<DiskFileInfo>,
        ) {
            self.committed_files
                .insert((shuffle_key.to_string(), file_name.to_string()), file_info);
        }

        fn record_evicted_file(&self, target_storage_type: StorageType) {
            self.evicted_total.fetch_add(1, Ordering::AcqRel);
            if target_storage_type.is_local_disk() {
                self.evicted_local.fetch_add(1, Ordering::AcqRel);
            } else if target_storage_type.is_dfs() {
                self.evicted_dfs.fetch_add(1, Ordering::AcqRel);
            }
        }

        fn dfs_file_system(&self, storage_type: StorageType) -> Option<Arc<dyn DfsFileSystem>> {
            match storage_type {
                StorageType::Hdfs => self
                    .hdfs_fs
                    .as_ref()
                    .map(|f| Arc::clone(f) as Arc<dyn DfsFileSystem>),
                StorageType::S3 => self
                    .s3_fs
                    .as_ref()
                    .map(|f| Arc::clone(f) as Arc<dyn DfsFileSystem>),
                _ => None,
            }
        }

        fn create_s3_multipart_upload_handler(
            &self,
            file_path: &str,
        ) -> io::Result<Arc<dyn MultipartUploadHandler>> {
            let uploader = MockMultipartUploader::new(file_path, self.s3_fs.clone());
            if self.fail_s3_put_part.load(Ordering::Acquire) {
                uploader.fail_put_part.store(true, Ordering::Release);
            }
            self.s3_uploaders
                .insert(file_path.to_string(), Arc::clone(&uploader));
            Ok(uploader)
        }
    }

    #[test]
    fn reduce_partition_meta_handler_tracks_chunk_offsets_and_map_id_bitmap() {
        let info = Arc::new(DiskFileInfo::for_reduce_file("/tmp/0-0-0", test_user(), 64));
        let handler =
            ReducePartitionMetaHandler::new(true, WriterFileInfo::Disk(Arc::clone(&info)));

        let b1 = make_reduce_batch(7, 0, 1, &[1u8; 20]); // 36 bytes
        let b2 = make_reduce_batch(42, 1, 2, &[2u8; 30]); // 46 bytes -> total 82 >= 64
        let b3 = make_reduce_batch(7, 0, 3, &[3u8; 10]); // 26 bytes -> total 108

        handler.before_write(&b1).unwrap();
        handler.after_flush(b1.len());
        assert_eq!(info.reduce_file_meta().unwrap().chunk_offsets(), vec![0]);

        handler.before_write(&b2).unwrap();
        handler.after_flush(b2.len());
        assert_eq!(
            info.reduce_file_meta().unwrap().chunk_offsets(),
            vec![0, 82]
        );

        handler.before_write(&b3).unwrap();
        handler.after_flush(b3.len());
        assert_eq!(
            info.reduce_file_meta().unwrap().chunk_offsets(),
            vec![0, 82]
        );

        // after_close appends final trailing offset 108
        handler.after_close().unwrap();
        assert_eq!(
            info.reduce_file_meta().unwrap().chunk_offsets(),
            vec![0, 82, 108]
        );

        let bitmap = handler.get_map_id_bitmap().expect("bitmap enabled");
        assert!(bitmap.contains(7));
        assert!(bitmap.contains(42));
        assert_eq!(bitmap.len(), 2);

        // Truncated header rejected cleanly
        assert!(handler.before_write(&[1, 2]).is_err());
    }

    #[test]
    fn map_partition_meta_handler_writes_big_endian_normal_and_broadcast_indices() {
        let dir = TempDir::new().unwrap();
        let data_path = dir.path().join("0-0-0");
        let disk_info = Arc::new(DiskFileInfo::new(
            test_user(),
            true,
            FileMeta::Map(MapFileMeta::default()),
            data_path.to_string_lossy().to_string(),
            StorageType::Ssd,
        ));
        let notifier = Arc::new(FlushNotifier::new());
        let handler =
            MapPartitionMetaHandler::new(Arc::clone(&disk_info), notifier, None, None).unwrap();

        handler.push_data_handshake(3, 32768).unwrap();
        assert_eq!(handler.file_meta().num_sub_partitions(), 3);
        assert_eq!(handler.file_meta().buffer_size(), 32768);

        // Region 0: normal region writing subpartitions 0 and 2 (skipping 1)
        handler.region_start(0, false);
        let r0 = make_map_record(0, 0, 0, &[10u8; 14]); // 30 bytes
        let r2 = make_map_record(2, 0, 1, &[20u8; 24]); // 40 bytes
        handler.before_write(&r0).unwrap();
        handler.after_write(r0.len()).unwrap();
        assert!(!handler.is_region_finished());

        handler.before_write(&r2).unwrap();
        handler.after_write(r2.len()).unwrap();

        // Out-of-order subpartition within same region must fail
        let bad = make_map_record(1, 0, 2, &[99u8; 4]);
        assert!(handler.before_write(&bad).is_err());

        handler.region_finish().unwrap();
        assert!(handler.is_region_finished());
        assert!(handler.check_partition_region_finished(Duration::from_millis(50)));

        // Region 1: broadcast region writing subpartition 0 (all 3 subpartitions point to same offset/size)
        handler.region_start(1, true);
        let rb = make_map_record(0, 0, 3, &[33u8; 34]); // 50 bytes
        handler.before_write(&rb).unwrap();
        handler.after_write(rb.len()).unwrap();
        handler.region_finish().unwrap();

        handler.after_close().unwrap();

        let index_bytes = std::fs::read(disk_info.index_path()).unwrap();
        // 2 regions * 3 subpartitions * 16 bytes = 96 bytes
        assert_eq!(index_bytes.len(), 96);

        let read_entry = |i: usize| -> (i64, i64) {
            let off = i * 16;
            (
                BigEndian::read_i64(&index_bytes[off..off + 8]),
                BigEndian::read_i64(&index_bytes[off + 8..off + 16]),
            )
        };
        // Region 0 (normal): sub0=(0,30), sub1=(30,0), sub2=(30,40)
        assert_eq!(read_entry(0), (0, 30));
        assert_eq!(read_entry(1), (30, 0));
        assert_eq!(read_entry(2), (30, 40));
        // Region 1 (broadcast): all 3 subpartitions -> (70, 50)
        assert_eq!(read_entry(3), (70, 50));
        assert_eq!(read_entry(4), (70, 50));
        assert_eq!(read_entry(5), (70, 50));
    }

    #[test]
    fn segment_map_partition_meta_handler_tracks_first_buffer_indices_and_closes() {
        let dir = TempDir::new().unwrap();
        let data_path = dir.path().join("1-0-0");
        let disk_info = Arc::new(DiskFileInfo::new(
            test_user(),
            true,
            FileMeta::Map(MapFileMeta::default()),
            data_path.to_string_lossy().to_string(),
            StorageType::Hdd,
        ));
        let notifier = Arc::new(FlushNotifier::new());
        let handler =
            SegmentMapPartitionMetaHandler::new(Arc::clone(&disk_info), notifier, None, None)
                .unwrap();

        handler.push_data_handshake(2, 4096).unwrap();
        assert!(disk_info
            .map_file_meta()
            .unwrap()
            .is_segment_granularity_visible());
        assert!(!disk_info.map_file_meta().unwrap().is_writer_closed());

        handler
            .handle_event(&PartitionEvent::RegionStart(PbRegionStart {
                mode: 0,
                shuffle_key: "app-1".to_string(),
                partition_unique_id: "1-0".to_string(),
                attempt_id: 0,
                current_region_index: 0,
                is_broadcast: false,
            }))
            .unwrap();

        // Writing before SegmentStart must fail
        let rec0 = make_map_record(0, 0, 0, b"aaaa");
        assert!(handler.before_write(&rec0).is_err());

        // Start segment 10 on subpartition 0, write 2 buffers (indices 0 and 1)
        handler.segment_start(0, 10);
        handler.before_write(&rec0).unwrap();
        handler.after_write(rec0.len()).unwrap();
        let rec1 = make_map_record(0, 0, 1, b"bbbb");
        handler.before_write(&rec1).unwrap();
        handler.after_write(rec1.len()).unwrap();

        // Start segment 11 on subpartition 0, write 1 buffer (index 2)
        handler.segment_start(0, 11);
        let rec2 = make_map_record(0, 0, 2, b"cccc");
        handler.before_write(&rec2).unwrap();
        handler.after_write(rec2.len()).unwrap();

        // Start segment 20 on subpartition 1, write 1 buffer (index 0)
        handler.segment_start(1, 20);
        let rec3 = make_map_record(1, 0, 3, b"dddd");
        handler.before_write(&rec3).unwrap();
        handler.after_write(rec3.len()).unwrap();

        handler
            .handle_event(&PartitionEvent::RegionFinish(PbRegionFinish {
                mode: 0,
                shuffle_key: "app-1".to_string(),
                partition_unique_id: "1-0".to_string(),
                attempt_id: 0,
            }))
            .unwrap();
        handler.after_close().unwrap();

        let map_meta = disk_info.map_file_meta().unwrap();
        assert!(map_meta.is_writer_closed());
        // Buffer 0 -> segment 10, buffer 1 -> None (still segment 10), buffer 2 -> segment 11
        assert_eq!(map_meta.segment_id_by_first_buffer_index(0, 0), Some(10));
        assert_eq!(map_meta.segment_id_by_first_buffer_index(0, 1), None);
        assert_eq!(map_meta.segment_id_by_first_buffer_index(0, 2), Some(11));
        assert_eq!(map_meta.segment_id_by_first_buffer_index(1, 0), Some(20));
    }

    #[test]
    fn local_tier_writer_writes_flushes_commits_and_destroys() {
        let dir = TempDir::new().unwrap();
        let conf = CelebornConf::new();
        conf.set("celeborn.worker.flusher.buffer.size", "64")
            .unwrap();
        conf.set("celeborn.shuffle.chunk.size", "80").unwrap();
        conf.set("celeborn.worker.commitFiles.fsync", "true")
            .unwrap();
        conf.set(
            "celeborn.worker.storage.storagePolicy.createFilePolicy",
            "SSD,HDD",
        )
        .unwrap();

        let source = test_worker_source(&conf);
        let mm = test_memory_manager(&conf, &source, 64 * 1024 * 1024);
        let dm = empty_device_monitor();
        let flusher = LocalFlusher::with_options(
            Arc::clone(&source),
            Arc::clone(&dm),
            1,
            64,
            dir.path().to_string_lossy().to_string(),
            StorageType::Ssd,
            None,
            4096,
            FlusherOptions {
                memory_manager: Some(Arc::clone(&mm)),
                ..Default::default()
            },
        );
        let cc = CongestionController::with_clock_and_options(
            Arc::clone(&source),
            10,
            &conf,
            None,
            NoopMemoryUsageProvider::shared(),
            SystemClock::shared(),
            false,
        )
        .unwrap();

        let sm = MockStorageManager::new(
            conf.clone(),
            Some(dir.path().to_path_buf()),
            Some(Arc::clone(&flusher)),
            None,
            None,
            None,
            None,
        );
        let policy = Arc::new(
            StoragePolicy::new(
                conf.clone(),
                Arc::clone(&sm) as Arc<dyn TierStorageManager>,
                Arc::clone(&source),
            )
            .with_memory_manager(Arc::clone(&mm))
            .with_congestion_controller(Arc::clone(&cc)),
        );

        let loc = test_location(
            0,
            0,
            PartitionMode::Primary,
            StorageType::Ssd,
            StorageInfo::LOCAL_DISK_MASK,
        );
        let ctx = Arc::new(PartitionDataWriterContext::new(
            1024,
            PartitionSplitMode::Soft,
            true,
            loc.clone(),
            "app-1",
            1,
            test_user(),
            PartitionType::Reduce,
            true,
            false,
        ));

        let writer = PartitionDataWriter::new(
            Arc::clone(&sm) as Arc<dyn TierStorageManager>,
            policy,
            Arc::clone(&source),
            &conf,
            dm,
            ctx,
        )
        .unwrap();

        assert_eq!(writer.current_storage_type(), Some(StorageType::Ssd));

        let b1 = make_reduce_batch(1, 0, 0, &[b'a'; 40]); // 56 bytes
        let b2 = make_reduce_batch(2, 0, 1, &[b'b'; 40]); // 56 bytes -> triggers flush at 56+56 >= 64
        let b3 = make_reduce_batch(3, 0, 2, &[b'c'; 20]); // 36 bytes -> final flush on close

        writer.increment_pending_writes();
        writer.write(b1.clone()).unwrap();
        writer.increment_pending_writes();
        writer.write(b2.clone()).unwrap();
        writer.increment_pending_writes();
        writer.write(b3.clone()).unwrap();

        let committed_len = writer.commit().unwrap();
        let expected_len = (b1.len() + b2.len() + b3.len()) as i64;
        assert_eq!(committed_len, expected_len);
        assert!(writer.is_closed());

        // Writing after close fails
        assert!(writer.write(Bytes::from_static(b"late")).is_err());

        // Verify file contents on disk match byte-for-byte
        let on_disk = std::fs::read(writer.get_file_path()).unwrap();
        let mut expected = Vec::new();
        expected.extend_from_slice(&b1);
        expected.extend_from_slice(&b2);
        expected.extend_from_slice(&b3);
        assert_eq!(on_disk, expected);

        // Verify StorageInfo and RoaringBitmap
        let storage_info = writer.get_storage_info().unwrap();
        assert_eq!(storage_info.storage_type, StorageType::Ssd);
        assert!(storage_info.final_result);
        assert_eq!(storage_info.file_size, expected_len);
        assert_eq!(storage_info.chunk_offsets.first(), Some(&0));
        assert_eq!(storage_info.chunk_offsets.last(), Some(&expected_len));

        let bitmap = writer.get_map_id_bitmap().unwrap();
        assert!(bitmap.contains(1));
        assert!(bitmap.contains(2));
        assert!(bitmap.contains(3));

        // Verify disk buffer counter returned to 0 after async flushes drained
        assert_eq!(mm.get_disk_buffer_counter(), 0);
        assert!(sm
            .committed_files
            .contains_key(&("app-1-1".to_string(), loc.file_name())));

        // Verify destroy removes local files
        let path_before_destroy = writer.get_file_path();
        assert!(Path::new(&path_before_destroy).exists());
        writer.destroy(io::Error::other("cleanup"));
        assert!(!Path::new(&path_before_destroy).exists());

        flusher.stop();
        cc.close();
        mm.close();
    }

    #[test]
    fn memory_tier_writer_evicts_to_local_disk_rebuilding_chunk_offsets_and_preserving_bitmap() {
        let dir = TempDir::new().unwrap();
        let conf = CelebornConf::new();
        conf.set("celeborn.worker.memoryFileStorage.maxFileSize", "100")
            .unwrap();
        conf.set("celeborn.shuffle.chunk.size", "60").unwrap();
        conf.set("celeborn.worker.flusher.buffer.size", "256")
            .unwrap();
        conf.set(
            "celeborn.worker.directMemoryRatioForMemoryFileStorage",
            "0.2",
        )
        .unwrap();
        conf.set(
            "celeborn.worker.storage.storagePolicy.createFilePolicy",
            "MEMORY,SSD,HDD",
        )
        .unwrap();
        conf.set(
            "celeborn.worker.storage.storagePolicy.evictPolicy",
            "MEMORY,SSD,HDD",
        )
        .unwrap();

        let source = test_worker_source(&conf);
        let mm = test_memory_manager(&conf, &source, 64 * 1024 * 1024);
        assert!(mm.memory_file_storage_available());

        let dm = empty_device_monitor();
        let flusher = LocalFlusher::with_options(
            Arc::clone(&source),
            Arc::clone(&dm),
            1,
            64,
            dir.path().to_string_lossy().to_string(),
            StorageType::Ssd,
            None,
            4096,
            FlusherOptions {
                memory_manager: Some(Arc::clone(&mm)),
                ..Default::default()
            },
        );
        let sm = MockStorageManager::new(
            conf.clone(),
            Some(dir.path().to_path_buf()),
            Some(Arc::clone(&flusher)),
            None,
            None,
            None,
            None,
        );
        let policy = Arc::new(
            StoragePolicy::new(
                conf.clone(),
                Arc::clone(&sm) as Arc<dyn TierStorageManager>,
                Arc::clone(&source),
            )
            .with_memory_manager(Arc::clone(&mm)),
        );

        let loc = test_location(
            5,
            0,
            PartitionMode::Primary,
            StorageType::Ssd,
            StorageInfo::ALL_TYPES_AVAILABLE_MASK,
        );
        let ctx = Arc::new(PartitionDataWriterContext::new(
            4096,
            PartitionSplitMode::Soft,
            true,
            loc,
            "app-evict",
            2,
            test_user(),
            PartitionType::Reduce,
            true,
            false,
        ));

        let writer = PartitionDataWriter::new(
            Arc::clone(&sm) as Arc<dyn TierStorageManager>,
            policy,
            Arc::clone(&source),
            &conf,
            dm,
            ctx,
        )
        .unwrap();

        assert_eq!(writer.current_storage_type(), Some(StorageType::Memory));
        assert_eq!(sm.memory_writers.load(Ordering::Acquire), 1);

        // Write 3 batches totaling 138 bytes (> 100 maxFileSize and > 60 chunkSize)
        let b1 = make_reduce_batch(10, 0, 0, &[1u8; 30]); // 46 bytes
        let b2 = make_reduce_batch(20, 0, 1, &[2u8; 30]); // 46 bytes (total 92 <= 100)
        let b3 = make_reduce_batch(30, 0, 2, &[3u8; 30]); // 46 bytes (total 138 > 100 -> next write triggers evict!)
        let b4 = make_reduce_batch(40, 0, 3, &[4u8; 20]); // 36 bytes (written after eviction to SSD)

        writer.write(b1.clone()).unwrap();
        writer.write(b2.clone()).unwrap();
        writer.write(b3.clone()).unwrap();
        assert_eq!(writer.current_storage_type(), Some(StorageType::Memory));
        assert_eq!(mm.get_memory_file_storage_counter(), 138);

        // 4th write sees need_evict() == true, evicts MEMORY -> SSD, then writes b4 to SSD!
        writer.write(b4.clone()).unwrap();
        assert_eq!(writer.current_storage_type(), Some(StorageType::Ssd));
        assert_eq!(mm.get_memory_file_storage_counter(), 0);
        assert_eq!(sm.unregistered_memory.load(Ordering::Acquire), 1);
        assert_eq!(sm.evicted_total.load(Ordering::Acquire), 1);
        assert_eq!(sm.evicted_local.load(Ordering::Acquire), 1);
        assert_eq!(sm.evicted_dfs.load(Ordering::Acquire), 0);

        let committed_len = writer.commit().unwrap();
        assert_eq!(
            committed_len,
            (b1.len() + b2.len() + b3.len() + b4.len()) as i64
        );
        assert_eq!(mm.get_disk_buffer_counter(), 0);

        // Check exact bytes on SSD
        let mut expected = Vec::new();
        expected.extend_from_slice(&b1);
        expected.extend_from_slice(&b2);
        expected.extend_from_slice(&b3);
        expected.extend_from_slice(&b4);
        assert_eq!(std::fs::read(writer.get_file_path()).unwrap(), expected);

        // Verify batch-aligned chunk offsets were rebuilt during eviction!
        // b1=46 (<60), b1+b2=92 (>=60 => chunk boundary at 92, next_boundary=152),
        // b1+b2+b3=138 (<152), +b4=174 (>=152 => chunk boundary at 174).
        let storage_info = writer.get_storage_info().unwrap();
        assert_eq!(storage_info.storage_type, StorageType::Ssd);
        assert_eq!(storage_info.chunk_offsets, vec![0, 92, 174]);

        // Verify RoaringBitmap preserved pre-eviction map IDs (10,20,30) + post-eviction (40)
        let bitmap = writer.get_map_id_bitmap().unwrap();
        for id in [10u32, 20, 30, 40] {
            assert!(bitmap.contains(id), "missing map_id {id} after eviction");
        }

        flusher.stop();
        mm.close();
    }

    #[test]
    fn memory_tier_writer_commit_consolidates_buffer_and_destroy_releases_accounting() {
        let conf = CelebornConf::new();
        conf.set(
            "celeborn.worker.directMemoryRatioForMemoryFileStorage",
            "0.2",
        )
        .unwrap();
        conf.set("celeborn.worker.memoryFileStorage.maxFileSize", "4096")
            .unwrap();
        conf.set(
            "celeborn.worker.storage.storagePolicy.createFilePolicy",
            "MEMORY",
        )
        .unwrap();

        let source = test_worker_source(&conf);
        let mm = test_memory_manager(&conf, &source, 64 * 1024 * 1024);
        let sm = MockStorageManager::new(conf.clone(), None, None, None, None, None, None);
        let policy = Arc::new(
            StoragePolicy::new(
                conf.clone(),
                Arc::clone(&sm) as Arc<dyn TierStorageManager>,
                Arc::clone(&source),
            )
            .with_memory_manager(Arc::clone(&mm)),
        );

        let loc1 = test_location(
            1,
            0,
            PartitionMode::Primary,
            StorageType::Memory,
            StorageInfo::MEMORY_MASK,
        );
        let ctx1 = Arc::new(PartitionDataWriterContext::new(
            4096,
            PartitionSplitMode::Hard,
            false,
            loc1,
            "app-mem",
            0,
            test_user(),
            PartitionType::Reduce,
            true,
            false,
        ));
        let w1 = PartitionDataWriter::new(
            Arc::clone(&sm) as Arc<dyn TierStorageManager>,
            Arc::clone(&policy),
            Arc::clone(&source),
            &conf,
            empty_device_monitor(),
            ctx1,
        )
        .unwrap();

        w1.write(Bytes::from_static(b"hello ")).unwrap();
        w1.write(Bytes::from_static(b"memory")).unwrap();
        assert_eq!(mm.get_memory_file_storage_counter(), 12);
        let len = w1.commit().unwrap();
        assert_eq!(len, 12);

        let mem_info = w1.get_memory_file_info().unwrap();
        let buf = mem_info.buffer().unwrap();
        assert_eq!(buf.num_components(), 1);
        assert_eq!(buf.to_bytes().as_ref(), b"hello memory");
        let si = w1.get_storage_info().unwrap();
        assert_eq!(si.storage_type, StorageType::Memory);
        assert_eq!(si.file_size, 12);
        assert_eq!(si.chunk_offsets, vec![0, 12]);

        // Writer 2: destroy before close releases memory file storage counter
        let loc2 = test_location(
            2,
            0,
            PartitionMode::Primary,
            StorageType::Memory,
            StorageInfo::MEMORY_MASK,
        );
        let ctx2 = Arc::new(PartitionDataWriterContext::new(
            4096,
            PartitionSplitMode::Hard,
            false,
            loc2,
            "app-mem",
            0,
            test_user(),
            PartitionType::Reduce,
            true,
            false,
        ));
        let w2 = PartitionDataWriter::new(
            Arc::clone(&sm) as Arc<dyn TierStorageManager>,
            policy,
            Arc::clone(&source),
            &conf,
            empty_device_monitor(),
            ctx2,
        )
        .unwrap();
        w2.write(Bytes::from(vec![7u8; 50])).unwrap();
        assert_eq!(mm.get_memory_file_storage_counter(), 62);
        w2.destroy(io::Error::other("aborted"));
        assert_eq!(mm.get_memory_file_storage_counter(), 12);
        assert!(w2.is_closed());
        assert!(w2.get_exception().is_some());

        mm.close();
    }

    #[test]
    fn memory_to_hdfs_and_memory_to_s3_eviction_work_end_to_end() {
        let conf = CelebornConf::new();
        conf.set(
            "celeborn.worker.directMemoryRatioForMemoryFileStorage",
            "0.2",
        )
        .unwrap();
        conf.set("celeborn.worker.memoryFileStorage.maxFileSize", "32")
            .unwrap();
        conf.set("celeborn.worker.hdfs.flusher.buffer.size", "128")
            .unwrap();
        conf.set("celeborn.worker.s3.flusher.buffer.size", "128")
            .unwrap();
        conf.set("celeborn.shuffle.chunk.size", "1024").unwrap();
        conf.set(
            "celeborn.worker.storage.storagePolicy.createFilePolicy",
            "MEMORY,HDFS,S3",
        )
        .unwrap();

        let source = test_worker_source(&conf);
        let mm = test_memory_manager(&conf, &source, 64 * 1024 * 1024);

        // --- Case 1: MEMORY -> HDFS eviction ---
        let hdfs_fs = InMemoryDfsFs::new(StorageType::Hdfs);
        let hdfs_flusher = Arc::new(HdfsFlusher::with_options(
            Arc::clone(&source),
            1,
            64,
            false,
            4096,
            FlusherOptions {
                memory_manager: Some(Arc::clone(&mm)),
                ..Default::default()
            },
        ));
        let sm_hdfs = MockStorageManager::new(
            conf.clone(),
            None,
            None,
            Some(Arc::clone(&hdfs_flusher)),
            None,
            Some(Arc::clone(&hdfs_fs)),
            None,
        );
        let mut evict_hdfs = HashMap::new();
        evict_hdfs.insert("MEMORY".to_string(), vec!["HDFS".to_string()]);
        let policy_hdfs = Arc::new(
            StoragePolicy::new(
                conf.clone(),
                Arc::clone(&sm_hdfs) as Arc<dyn TierStorageManager>,
                Arc::clone(&source),
            )
            .with_memory_manager(Arc::clone(&mm))
            .with_evict_file_order(evict_hdfs),
        );

        let loc_h = test_location(
            0,
            0,
            PartitionMode::Primary,
            StorageType::Hdfs,
            StorageInfo::MEMORY_MASK | StorageInfo::HDFS_MASK,
        );
        let ctx_h = Arc::new(PartitionDataWriterContext::new(
            4096,
            PartitionSplitMode::Soft,
            false,
            loc_h,
            "app-dfs",
            1,
            test_user(),
            PartitionType::Reduce,
            true,
            false,
        ));
        let w_hdfs = PartitionDataWriter::new(
            Arc::clone(&sm_hdfs) as Arc<dyn TierStorageManager>,
            policy_hdfs,
            Arc::clone(&source),
            &conf,
            empty_device_monitor(),
            ctx_h,
        )
        .unwrap();
        assert_eq!(w_hdfs.current_storage_type(), Some(StorageType::Memory));

        let b1 = make_reduce_batch(0, 0, 0, &[5u8; 30]); // 46 > 32
        let b2 = make_reduce_batch(1, 0, 1, &[6u8; 10]); // 26
        w_hdfs.write(b1.clone()).unwrap();
        w_hdfs.write(b2.clone()).unwrap(); // triggers MEMORY -> HDFS eviction
        assert_eq!(w_hdfs.current_storage_type(), Some(StorageType::Hdfs));
        assert_eq!(sm_hdfs.evicted_dfs.load(Ordering::Acquire), 1);

        let committed_h = w_hdfs.commit().unwrap();
        assert_eq!(committed_h, (b1.len() + b2.len()) as i64);
        let hdfs_path = w_hdfs.get_file_path();
        let disk_info_h = w_hdfs.get_disk_file_info().unwrap();
        assert!(hdfs_fs.contains(&disk_info_h.dfs_writer_success_path()));
        let idx_bytes = hdfs_fs.get_file(&disk_info_h.dfs_index_path()).unwrap();
        assert_eq!(
            decode_dfs_reduce_index(&idx_bytes).unwrap(),
            vec![0, committed_h]
        );
        let mut expected_h = Vec::new();
        expected_h.extend_from_slice(&b1);
        expected_h.extend_from_slice(&b2);
        assert_eq!(hdfs_fs.get_file(&hdfs_path).unwrap(), expected_h);

        // --- Case 2: MEMORY -> S3 eviction ---
        let s3_fs = InMemoryDfsFs::new(StorageType::S3);
        let s3_flusher = Arc::new(S3Flusher::with_options(
            Arc::clone(&source),
            1,
            64,
            false,
            4096,
            FlusherOptions {
                memory_manager: Some(Arc::clone(&mm)),
                ..Default::default()
            },
        ));
        let sm_s3 = MockStorageManager::new(
            conf.clone(),
            None,
            None,
            None,
            Some(Arc::clone(&s3_flusher)),
            None,
            Some(Arc::clone(&s3_fs)),
        );
        let mut evict_s3 = HashMap::new();
        evict_s3.insert("MEMORY".to_string(), vec!["S3".to_string()]);
        let policy_s3 = Arc::new(
            StoragePolicy::new(
                conf.clone(),
                Arc::clone(&sm_s3) as Arc<dyn TierStorageManager>,
                Arc::clone(&source),
            )
            .with_memory_manager(Arc::clone(&mm))
            .with_evict_file_order(evict_s3),
        );

        let loc_s = test_location(
            1,
            0,
            PartitionMode::Primary,
            StorageType::S3,
            StorageInfo::MEMORY_MASK | StorageInfo::S3_MASK,
        );
        let ctx_s = Arc::new(PartitionDataWriterContext::new(
            4096,
            PartitionSplitMode::Soft,
            false,
            loc_s,
            "app-s3",
            2,
            test_user(),
            PartitionType::Reduce,
            true,
            false,
        ));
        let w_s3 = PartitionDataWriter::new(
            Arc::clone(&sm_s3) as Arc<dyn TierStorageManager>,
            policy_s3,
            Arc::clone(&source),
            &conf,
            empty_device_monitor(),
            ctx_s,
        )
        .unwrap();
        assert_eq!(w_s3.current_storage_type(), Some(StorageType::Memory));

        w_s3.write(b1.clone()).unwrap();
        w_s3.write(b2.clone()).unwrap(); // triggers MEMORY -> S3 eviction
        assert_eq!(w_s3.current_storage_type(), Some(StorageType::S3));
        assert_eq!(sm_s3.evicted_dfs.load(Ordering::Acquire), 1);

        let committed_s = w_s3.commit().unwrap();
        assert_eq!(committed_s, (b1.len() + b2.len()) as i64);
        let s3_path = w_s3.get_file_path();
        let uploader = sm_s3.s3_uploaders.get(&s3_path).unwrap().clone();
        assert_eq!(uploader.started.load(Ordering::Acquire), 1);
        assert_eq!(uploader.completed.load(Ordering::Acquire), 1);
        assert_eq!(uploader.aborted.load(Ordering::Acquire), 0);
        assert_eq!(s3_fs.get_file(&s3_path).unwrap(), expected_h);

        hdfs_flusher.stop();
        s3_flusher.stop();
        mm.close();
    }

    #[test]
    fn s3_tier_writer_aborts_multipart_on_destroy_and_peer_dedup() {
        let conf = CelebornConf::new();
        conf.set("celeborn.worker.s3.flusher.buffer.size", "32")
            .unwrap();
        conf.set(
            "celeborn.worker.storage.storagePolicy.createFilePolicy",
            "S3",
        )
        .unwrap();

        let source = test_worker_source(&conf);
        let mm = test_memory_manager(&conf, &source, 64 * 1024 * 1024);
        let s3_fs = InMemoryDfsFs::new(StorageType::S3);
        let s3_flusher = Arc::new(S3Flusher::with_options(
            Arc::clone(&source),
            1,
            64,
            false,
            4096,
            FlusherOptions {
                memory_manager: Some(Arc::clone(&mm)),
                ..Default::default()
            },
        ));
        let sm = MockStorageManager::new(
            conf.clone(),
            None,
            None,
            None,
            Some(Arc::clone(&s3_flusher)),
            None,
            Some(Arc::clone(&s3_fs)),
        );
        let policy = Arc::new(
            StoragePolicy::new(
                conf.clone(),
                Arc::clone(&sm) as Arc<dyn TierStorageManager>,
                Arc::clone(&source),
            )
            .with_memory_manager(Arc::clone(&mm)),
        );

        // --- Subtest A: destroy before commit aborts multipart upload ---
        let loc_a = test_location(
            0,
            0,
            PartitionMode::Primary,
            StorageType::S3,
            StorageInfo::S3_MASK,
        );
        let ctx_a = Arc::new(PartitionDataWriterContext::new(
            4096,
            PartitionSplitMode::Soft,
            false,
            loc_a,
            "app-s3-abort",
            0,
            test_user(),
            PartitionType::Reduce,
            true,
            false,
        ));
        let w_a = PartitionDataWriter::new(
            Arc::clone(&sm) as Arc<dyn TierStorageManager>,
            Arc::clone(&policy),
            Arc::clone(&source),
            &conf,
            empty_device_monitor(),
            ctx_a,
        )
        .unwrap();
        w_a.write(make_reduce_batch(0, 0, 0, &[1u8; 40])).unwrap();
        let path_a = w_a.get_file_path();
        w_a.destroy(io::Error::other("slot destroyed"));

        let up_a = sm.s3_uploaders.get(&path_a).unwrap().clone();
        assert_eq!(up_a.started.load(Ordering::Acquire), 1);
        assert_eq!(up_a.completed.load(Ordering::Acquire), 0);
        assert_eq!(up_a.aborted.load(Ordering::Acquire), 1);
        assert_eq!(up_a.closed.load(Ordering::Acquire), 1);

        // --- Subtest B: peer already committed on shared S3 -> abort & mark deleted ---
        let loc_b = test_location(
            1,
            0,
            PartitionMode::Replica,
            StorageType::S3,
            StorageInfo::S3_MASK,
        );
        let ctx_b = Arc::new(PartitionDataWriterContext::new(
            4096,
            PartitionSplitMode::Soft,
            false,
            loc_b,
            "app-s3-dedup",
            0,
            test_user(),
            PartitionType::Reduce,
            true,
            false,
        ));
        let w_b = PartitionDataWriter::new(
            Arc::clone(&sm) as Arc<dyn TierStorageManager>,
            policy,
            Arc::clone(&source),
            &conf,
            empty_device_monitor(),
            ctx_b,
        )
        .unwrap();
        let disk_b = w_b.get_disk_file_info().unwrap();
        // Simulate primary peer already writing `.success`
        s3_fs.insert_file(&disk_b.dfs_peer_writer_success_path(), Vec::new());

        w_b.write(make_reduce_batch(0, 0, 0, &[2u8; 20])).unwrap();
        w_b.commit().unwrap();

        // StorageInfo must be None when deleted by peer dedup
        assert!(w_b.get_storage_info().is_none());
        let up_b = sm.s3_uploaders.get(disk_b.file_path()).unwrap().clone();
        assert_eq!(up_b.aborted.load(Ordering::Acquire), 1);
        assert_eq!(up_b.completed.load(Ordering::Acquire), 0);

        s3_flusher.stop();
        mm.close();
    }

    #[test]
    fn split_checks_cover_memory_only_hard_split_disk_full_soft_and_hard_modes() {
        let dir = TempDir::new().unwrap();
        let conf = CelebornConf::new();
        conf.set(
            "celeborn.worker.directMemoryRatioForMemoryFileStorage",
            "0.2",
        )
        .unwrap();
        conf.set("celeborn.worker.memoryFileStorage.maxFileSize", "40")
            .unwrap();
        conf.set("celeborn.worker.shuffle.partitionSplit.min", "20")
            .unwrap();
        conf.set("celeborn.worker.shuffle.partitionSplit.max", "200")
            .unwrap();
        conf.set("celeborn.worker.flusher.buffer.size", "16")
            .unwrap();
        conf.set(
            "celeborn.worker.storage.storagePolicy.createFilePolicy",
            "MEMORY",
        )
        .unwrap();

        let source = test_worker_source(&conf);
        let mm = test_memory_manager(&conf, &source, 64 * 1024 * 1024);

        // 1. Memory-only storage -> hard split once length > 40
        let sm_mem_only = MockStorageManager::new(conf.clone(), None, None, None, None, None, None);
        let policy_mem = Arc::new(
            StoragePolicy::new(
                conf.clone(),
                Arc::clone(&sm_mem_only) as Arc<dyn TierStorageManager>,
                Arc::clone(&source),
            )
            .with_memory_manager(Arc::clone(&mm)),
        );
        let loc_m = test_location(
            0,
            0,
            PartitionMode::Primary,
            StorageType::Memory,
            StorageInfo::MEMORY_MASK,
        );
        let ctx_m = Arc::new(PartitionDataWriterContext::new(
            100,
            PartitionSplitMode::Soft,
            false,
            loc_m,
            "app-split",
            0,
            test_user(),
            PartitionType::Reduce,
            true,
            false,
        ));
        let w_m = PartitionDataWriter::new(
            Arc::clone(&sm_mem_only) as Arc<dyn TierStorageManager>,
            policy_mem,
            Arc::clone(&source),
            &conf,
            empty_device_monitor(),
            ctx_m,
        )
        .unwrap();

        w_m.write(Bytes::from(vec![0u8; 30])).unwrap();
        assert!(!w_m.need_hard_split_for_memory_shuffle_storage());
        assert_eq!(w_m.check_split(true, false), StatusCode::NoSplit);

        w_m.write(Bytes::from(vec![0u8; 20])).unwrap(); // 50 > 40
        assert!(w_m.need_hard_split_for_memory_shuffle_storage());
        assert_eq!(w_m.check_split(true, false), StatusCode::HardSplit);

        // 2. Local disk soft/hard split & disk-full checks
        let conf_disk = CelebornConf::new();
        conf_disk
            .set("celeborn.worker.shuffle.partitionSplit.min", "20")
            .unwrap();
        conf_disk
            .set("celeborn.worker.shuffle.partitionSplit.max", "150")
            .unwrap();
        conf_disk
            .set("celeborn.worker.flusher.buffer.size", "16")
            .unwrap();
        conf_disk
            .set(
                "celeborn.worker.storage.storagePolicy.createFilePolicy",
                "HDD",
            )
            .unwrap();

        let dm = empty_device_monitor();
        let flusher = LocalFlusher::with_options(
            Arc::clone(&source),
            Arc::clone(&dm),
            1,
            64,
            dir.path().to_string_lossy().to_string(),
            StorageType::Hdd,
            None,
            4096,
            FlusherOptions {
                memory_manager: Some(Arc::clone(&mm)),
                ..Default::default()
            },
        );
        let sm_disk = MockStorageManager::new(
            conf_disk.clone(),
            Some(dir.path().to_path_buf()),
            Some(Arc::clone(&flusher)),
            None,
            None,
            None,
            None,
        );
        let policy_disk = Arc::new(
            StoragePolicy::new(
                conf_disk.clone(),
                Arc::clone(&sm_disk) as Arc<dyn TierStorageManager>,
                Arc::clone(&source),
            )
            .with_memory_manager(Arc::clone(&mm)),
        );
        let loc_d = test_location(
            1,
            0,
            PartitionMode::Primary,
            StorageType::Hdd,
            StorageInfo::LOCAL_DISK_MASK,
        );
        let ctx_d = Arc::new(PartitionDataWriterContext::new(
            60, // split_threshold = 60
            PartitionSplitMode::Soft,
            false,
            loc_d,
            "app-split",
            1,
            test_user(),
            PartitionType::Reduce,
            true,
            false,
        ));
        let w_d = PartitionDataWriter::new(
            Arc::clone(&sm_disk) as Arc<dyn TierStorageManager>,
            policy_disk,
            Arc::clone(&source),
            &conf_disk,
            dm,
            ctx_d,
        )
        .unwrap();

        // Write 30 bytes and flush: > minSize(20), <= split_threshold(60)
        w_d.write(Bytes::from(vec![1u8; 30])).unwrap();
        w_d.flush().unwrap();
        assert_eq!(w_d.check_split(true, false), StatusCode::NoSplit);
        assert_eq!(w_d.check_split(true, true), StatusCode::HardSplit); // disk full + > minSize

        // Write another 50 bytes -> 80 bytes: > split_threshold(60) and < maxSize(150)
        w_d.write(Bytes::from(vec![2u8; 50])).unwrap();
        w_d.flush().unwrap();
        assert_eq!(w_d.check_split(true, false), StatusCode::SoftSplit);
        assert_eq!(w_d.check_split(false, false), StatusCode::NoSplit); // replica doesn't split on threshold

        // Write another 100 bytes -> 180 bytes: >= maxSize(150) -> HardSplit even in Soft mode
        w_d.write(Bytes::from(vec![3u8; 100])).unwrap();
        w_d.flush().unwrap();
        assert_eq!(w_d.check_split(true, false), StatusCode::HardSplit);

        w_d.commit().unwrap();
        flusher.stop();
        mm.close();
    }

    #[test]
    fn partition_data_writer_map_partition_events_and_working_partition() {
        let dir = TempDir::new().unwrap();
        let conf = CelebornConf::new();
        conf.set("celeborn.worker.flusher.buffer.size", "64")
            .unwrap();
        conf.set(
            "celeborn.worker.storage.storagePolicy.createFilePolicy",
            "MEMORY,SSD",
        )
        .unwrap();

        let source = test_worker_source(&conf);
        let mm = test_memory_manager(&conf, &source, 64 * 1024 * 1024);
        let dm = empty_device_monitor();
        let flusher = LocalFlusher::with_options(
            Arc::clone(&source),
            Arc::clone(&dm),
            1,
            64,
            dir.path().to_string_lossy().to_string(),
            StorageType::Ssd,
            None,
            4096,
            FlusherOptions {
                memory_manager: Some(Arc::clone(&mm)),
                ..Default::default()
            },
        );
        let sm = MockStorageManager::new(
            conf.clone(),
            Some(dir.path().to_path_buf()),
            Some(Arc::clone(&flusher)),
            None,
            None,
            None,
            None,
        );
        let policy = Arc::new(
            StoragePolicy::new(
                conf.clone(),
                Arc::clone(&sm) as Arc<dyn TierStorageManager>,
                Arc::clone(&source),
            )
            .with_memory_manager(Arc::clone(&mm)),
        );

        let loc = test_location(
            7,
            2,
            PartitionMode::Primary,
            StorageType::Ssd,
            StorageInfo::ALL_TYPES_AVAILABLE_MASK,
        );
        let ctx = Arc::new(PartitionDataWriterContext::new(
            4096,
            PartitionSplitMode::Soft,
            false,
            loc.clone(),
            "app-map",
            3,
            test_user(),
            PartitionType::Map,
            true,
            true, // segment-granular map partition
        ));

        let writer = PartitionDataWriter::new(
            Arc::clone(&sm) as Arc<dyn TierStorageManager>,
            policy,
            Arc::clone(&source),
            &conf,
            dm,
            ctx,
        )
        .unwrap();

        // Map partitions automatically skip MEMORY and land on SSD
        assert_eq!(writer.current_storage_type(), Some(StorageType::Ssd));

        let wp = WorkingPartition::new(loc.clone(), Arc::clone(&writer));
        assert_eq!(wp.unique_id(), "7-2");
        assert_eq!(wp.file_name(), "7-2-0");
        assert!(Arc::ptr_eq(wp.get_file_writer(), &writer));

        wp.get_file_writer().push_data_handshake(2, 32768).unwrap();
        wp.get_file_writer().region_start(0, false).unwrap();
        wp.get_file_writer().segment_start(0, 100).unwrap();
        let rec = make_map_record(0, 0, 0, b"segment-payload");
        wp.get_file_writer().write(rec.clone()).unwrap();
        wp.get_file_writer().region_finish().unwrap();
        assert!(wp
            .get_file_writer()
            .check_partition_region_finished(Duration::from_millis(50)));

        let committed = wp.get_file_writer().commit().unwrap();
        assert_eq!(committed, rec.len() as i64);

        let disk_info = wp.get_file_writer().get_disk_file_info().unwrap();
        let map_meta = disk_info.map_file_meta().unwrap();
        assert!(map_meta.is_writer_closed());
        assert_eq!(map_meta.segment_id_by_first_buffer_index(0, 0), Some(100));
        assert_eq!(std::fs::read(disk_info.file_path()).unwrap(), rec.as_ref());
        assert_eq!(std::fs::read(disk_info.index_path()).unwrap().len(), 32);

        // DeviceObserver::notify_error destroys a writer cleanly
        let loc2 = test_location(
            8,
            0,
            PartitionMode::Primary,
            StorageType::Ssd,
            StorageInfo::LOCAL_DISK_MASK,
        );
        let wp2 = WorkingPartition::new(loc2, Arc::clone(&writer));
        assert_ne!(wp, wp2);
        writer.notify_error("/mnt/disk1", DiskStatus::CriticalError);
        assert!(writer.is_closed());

        flusher.stop();
        mm.close();
    }

    #[test]
    fn tier_writer_helper_extracts_object_keys_and_builds_oss_handler() {
        assert_eq!(
            TierWriterHelper::extract_object_key(
                "s3a://my-bucket/celeborn/app-1/0/0-0-0",
                Some("my-bucket")
            )
            .unwrap(),
            "celeborn/app-1/0/0-0-0"
        );
        assert_eq!(
            TierWriterHelper::extract_object_key(
                "oss://oss-bucket/celeborn/app-2/1/1-0-0",
                Some("oss-bucket")
            )
            .unwrap(),
            "celeborn/app-2/1/1-0-0"
        );
        assert!(TierWriterHelper::extract_object_key("s3a://my-bucket/", None).is_err());

        let oss_handler = TierWriterHelper::get_oss_multipart_upload_handler(
            "oss-cn-hangzhou.aliyuncs.com",
            "test-oss-bucket",
            "ak",
            "sk",
            "oss://test-oss-bucket/celeborn/0-0-0",
        )
        .expect("oss handler constructs cleanly with rustls");
        oss_handler.close();
    }

    #[test]
    fn storage_policy_order_fallback_empty_order_and_missing_evict_policy() {
        let conf = CelebornConf::new();
        let source = test_worker_source(&conf);
        let mm = test_memory_manager(&conf, &source, 64 * 1024 * 1024);
        let s3_fs = InMemoryDfsFs::new(StorageType::S3);
        let s3_flusher = Arc::new(S3Flusher::with_options(
            Arc::clone(&source),
            1,
            64,
            false,
            4096,
            FlusherOptions {
                memory_manager: Some(Arc::clone(&mm)),
                ..Default::default()
            },
        ));
        // Only S3 is configured; MEMORY, SSD, HDD, HDFS are unavailable -> must fall back to S3!
        let sm = MockStorageManager::new(
            conf.clone(),
            None,
            None,
            None,
            Some(Arc::clone(&s3_flusher)),
            None,
            Some(Arc::clone(&s3_fs)),
        );
        let policy = StoragePolicy::new(
            conf.clone(),
            Arc::clone(&sm) as Arc<dyn TierStorageManager>,
            Arc::clone(&source),
        )
        .with_memory_manager(Arc::clone(&mm));

        let loc = test_location(
            0,
            0,
            PartitionMode::Primary,
            StorageType::S3,
            StorageInfo::S3_MASK, // memory disabled in location bitmask
        );
        let ctx = Arc::new(PartitionDataWriterContext::new(
            4096,
            PartitionSplitMode::Soft,
            false,
            loc,
            "app-policy",
            0,
            test_user(),
            PartitionType::Reduce,
            true,
            false,
        ));

        // Empty create order must return error
        let empty_policy = policy.clone().with_create_file_order(Vec::new());
        assert!(empty_policy
            .create_file_writer(
                &ctx,
                Arc::new(AtomicI32::new(0)),
                Arc::new(FlushNotifier::new())
            )
            .is_err());

        // Default order skips MEMORY (masked out) and SSD/HDD/HDFS (unavailable) and picks S3
        let created = policy
            .create_file_writer(
                &ctx,
                Arc::new(AtomicI32::new(0)),
                Arc::new(FlushNotifier::new()),
            )
            .unwrap();
        assert_eq!(created.storage_type(), StorageType::S3);

        // No eviction policy for S3 -> returns Ok(None)
        let evict_target = policy
            .get_evicted_file_writer(
                &created,
                &ctx,
                Arc::new(AtomicI32::new(0)),
                Arc::new(FlushNotifier::new()),
            )
            .unwrap();
        assert!(evict_target.is_none());

        created.destroy(io::Error::other("test cleanup"));
        s3_flusher.stop();
        mm.close();
    }

    #[test]
    fn hdfs_tier_writer_reuse_stream_peer_dedup_and_dfs_map_index() {
        let conf = CelebornConf::new();
        conf.set(
            "celeborn.worker.writer.reuseHdfsOutputStream.enabled",
            "true",
        )
        .unwrap();
        conf.set("celeborn.worker.hdfs.flusher.buffer.size", "32")
            .unwrap();
        conf.set(
            "celeborn.worker.storage.storagePolicy.createFilePolicy",
            "HDFS",
        )
        .unwrap();

        let source = test_worker_source(&conf);
        let mm = test_memory_manager(&conf, &source, 64 * 1024 * 1024);
        let hdfs_fs = InMemoryDfsFs::new(StorageType::Hdfs);
        let hdfs_flusher = Arc::new(HdfsFlusher::with_options(
            Arc::clone(&source),
            1,
            64,
            false,
            4096,
            FlusherOptions {
                memory_manager: Some(Arc::clone(&mm)),
                ..Default::default()
            },
        ));
        let sm = MockStorageManager::new(
            conf.clone(),
            None,
            None,
            Some(Arc::clone(&hdfs_flusher)),
            None,
            Some(Arc::clone(&hdfs_fs)),
            None,
        );
        let policy = Arc::new(
            StoragePolicy::new(
                conf.clone(),
                Arc::clone(&sm) as Arc<dyn TierStorageManager>,
                Arc::clone(&source),
            )
            .with_memory_manager(Arc::clone(&mm)),
        );

        // Map partition on HDFS writes .index to DFS
        let loc_map = test_location(
            3,
            0,
            PartitionMode::Primary,
            StorageType::Hdfs,
            StorageInfo::HDFS_MASK,
        );
        let ctx_map = Arc::new(PartitionDataWriterContext::new(
            4096,
            PartitionSplitMode::Soft,
            false,
            loc_map,
            "app-hdfs-map",
            1,
            test_user(),
            PartitionType::Map,
            true,
            false,
        ));
        let w_map = PartitionDataWriter::new(
            Arc::clone(&sm) as Arc<dyn TierStorageManager>,
            Arc::clone(&policy),
            Arc::clone(&source),
            &conf,
            empty_device_monitor(),
            ctx_map,
        )
        .unwrap();

        w_map.push_data_handshake(2, 16384).unwrap();
        w_map.region_start(0, false).unwrap();
        let rec = make_map_record(0, 0, 0, b"hdfs-map-data");
        w_map.write(rec.clone()).unwrap();
        w_map.region_finish().unwrap();
        let len = w_map.commit().unwrap();
        assert_eq!(len, rec.len() as i64);

        let disk_map = w_map.get_disk_file_info().unwrap();
        assert_eq!(hdfs_fs.get_file(disk_map.dfs_path()).unwrap(), rec.as_ref());
        assert_eq!(
            hdfs_fs.get_file(&disk_map.dfs_index_path()).unwrap().len(),
            32
        );
        assert!(hdfs_fs.contains(&disk_map.dfs_writer_success_path()));

        // Destroy cleans up DFS files
        w_map.destroy(io::Error::other("expire"));
        assert!(!hdfs_fs.contains(disk_map.dfs_path()));
        assert!(!hdfs_fs.contains(&disk_map.dfs_index_path()));

        // Peer dedup on HDFS deletes own data file and returns None StorageInfo
        let loc_rep = test_location(
            4,
            0,
            PartitionMode::Replica,
            StorageType::Hdfs,
            StorageInfo::HDFS_MASK,
        );
        let ctx_rep = Arc::new(PartitionDataWriterContext::new(
            4096,
            PartitionSplitMode::Soft,
            false,
            loc_rep,
            "app-hdfs-dedup",
            1,
            test_user(),
            PartitionType::Reduce,
            true,
            false,
        ));
        let w_rep = PartitionDataWriter::new(
            Arc::clone(&sm) as Arc<dyn TierStorageManager>,
            policy,
            Arc::clone(&source),
            &conf,
            empty_device_monitor(),
            ctx_rep,
        )
        .unwrap();
        let disk_rep = w_rep.get_disk_file_info().unwrap();
        hdfs_fs.insert_file(&disk_rep.dfs_peer_writer_success_path(), Vec::new());
        w_rep
            .write(make_reduce_batch(0, 0, 0, b"dup-data"))
            .unwrap();
        w_rep.commit().unwrap();
        assert!(w_rep.get_storage_info().is_none());
        assert!(!hdfs_fs.contains(disk_rep.dfs_path()));

        hdfs_flusher.stop();
        mm.close();
    }

    #[test]
    fn s3_tier_writer_aborts_multipart_on_flush_exception() {
        let conf = CelebornConf::new();
        conf.set("celeborn.worker.s3.flusher.buffer.size", "16")
            .unwrap();
        conf.set(
            "celeborn.worker.storage.storagePolicy.createFilePolicy",
            "S3",
        )
        .unwrap();

        let source = test_worker_source(&conf);
        let mm = test_memory_manager(&conf, &source, 64 * 1024 * 1024);
        let s3_fs = InMemoryDfsFs::new(StorageType::S3);
        let s3_flusher = Arc::new(S3Flusher::with_options(
            Arc::clone(&source),
            1,
            64,
            false,
            4096,
            FlusherOptions {
                memory_manager: Some(Arc::clone(&mm)),
                ..Default::default()
            },
        ));
        let sm = MockStorageManager::new(
            conf.clone(),
            None,
            None,
            None,
            Some(Arc::clone(&s3_flusher)),
            None,
            Some(Arc::clone(&s3_fs)),
        );
        sm.fail_s3_put_part.store(true, Ordering::Release);

        let policy = Arc::new(
            StoragePolicy::new(
                conf.clone(),
                Arc::clone(&sm) as Arc<dyn TierStorageManager>,
                Arc::clone(&source),
            )
            .with_memory_manager(Arc::clone(&mm)),
        );
        let loc = test_location(
            9,
            0,
            PartitionMode::Primary,
            StorageType::S3,
            StorageInfo::S3_MASK,
        );
        let ctx = Arc::new(PartitionDataWriterContext::new(
            4096,
            PartitionSplitMode::Soft,
            false,
            loc,
            "app-s3-err",
            0,
            test_user(),
            PartitionType::Reduce,
            true,
            false,
        ));
        let writer = PartitionDataWriter::new(
            Arc::clone(&sm) as Arc<dyn TierStorageManager>,
            policy,
            Arc::clone(&source),
            &conf,
            empty_device_monitor(),
            ctx,
        )
        .unwrap();
        let path = writer.get_file_path();

        writer
            .write(make_reduce_batch(0, 0, 0, &[1u8; 24]))
            .unwrap();
        // Close triggers final flush which fails in MockMultipartUploader -> must abort, not complete!
        assert!(writer.commit().is_err());
        assert!(writer.get_exception().is_some());

        let uploader = sm.s3_uploaders.get(&path).unwrap().clone();
        assert_eq!(uploader.completed.load(Ordering::Acquire), 0);
        assert_eq!(uploader.aborted.load(Ordering::Acquire), 1);

        s3_flusher.stop();
        mm.close();
    }

    #[test]
    fn memory_evict_transfers_disk_buffer_accounting_before_enqueue_and_rolls_back_on_error() {
        let dir = TempDir::new().unwrap();
        let conf = CelebornConf::new();
        conf.set(
            "celeborn.worker.directMemoryRatioForMemoryFileStorage",
            "0.2",
        )
        .unwrap();
        conf.set("celeborn.shuffle.chunk.size", "64").unwrap();
        conf.set("celeborn.worker.flusher.buffer.size", "4096")
            .unwrap();
        conf.set("celeborn.worker.memoryFileStorage.maxFileSize", "4096")
            .unwrap();
        conf.set(
            "celeborn.worker.storage.storagePolicy.createFilePolicy",
            "MEMORY,HDD",
        )
        .unwrap();
        conf.set(
            "celeborn.worker.storage.storagePolicy.evictPolicy",
            "MEMORY,HDD",
        )
        .unwrap();

        let source = test_worker_source(&conf);
        let mm = test_memory_manager(&conf, &source, 64 * 1024 * 1024);
        let local_flusher = LocalFlusher::with_options(
            Arc::clone(&source),
            empty_device_monitor(),
            4,
            64,
            "/mnt/evict-race",
            StorageType::Hdd,
            None,
            4096,
            FlusherOptions {
                memory_manager: Some(Arc::clone(&mm)),
                ..Default::default()
            },
        );
        let sm = MockStorageManager::new(
            conf.clone(),
            Some(dir.path().to_path_buf()),
            Some(Arc::clone(&local_flusher)),
            None,
            None,
            None,
            None,
        );
        let policy = Arc::new(
            StoragePolicy::new(
                conf.clone(),
                Arc::clone(&sm) as Arc<dyn TierStorageManager>,
                Arc::clone(&source),
            )
            .with_memory_manager(Arc::clone(&mm)),
        );

        // Stress memory->local eviction repeatedly: disk_buffer_counter must NEVER leak!
        for i in 0..40 {
            let loc = test_location(
                i,
                0,
                PartitionMode::Primary,
                StorageType::Hdd,
                StorageInfo::MEMORY_MASK | StorageInfo::LOCAL_DISK_MASK,
            );
            let ctx = Arc::new(PartitionDataWriterContext::new(
                1024 * 1024,
                PartitionSplitMode::Soft,
                false,
                loc,
                "app-evict-race",
                0,
                test_user(),
                PartitionType::Reduce,
                true,
                false,
            ));
            let writer = PartitionDataWriter::new(
                Arc::clone(&sm) as Arc<dyn TierStorageManager>,
                Arc::clone(&policy),
                Arc::clone(&source),
                &conf,
                empty_device_monitor(),
                ctx,
            )
            .unwrap();
            assert_eq!(writer.current_storage_type(), Some(StorageType::Memory));

            let batch = make_reduce_batch(0, 0, i, &[0xAB; 128]);
            writer.increment_pending_writes();
            writer.write(batch).unwrap();
            assert!(writer.evict(false).unwrap());
            assert_eq!(writer.current_storage_type(), Some(StorageType::Hdd));
            writer.close().unwrap();

            assert_eq!(
                mm.get_disk_buffer_counter(),
                0,
                "disk_buffer_counter leaked on iteration {i}"
            );
            assert_eq!(
                mm.get_memory_file_storage_counter(),
                0,
                "memory_file_storage_counter leaked on iteration {i}"
            );
        }

        // Now verify rollback when target.flush fails before enqueue (corrupt batch > chunk_size
        // fails rebuild_chunk_offsets_for_buffer).
        let loc_bad = test_location(
            999,
            0,
            PartitionMode::Primary,
            StorageType::Hdd,
            StorageInfo::MEMORY_MASK | StorageInfo::LOCAL_DISK_MASK,
        );
        let ctx_bad = Arc::new(PartitionDataWriterContext::new(
            1024 * 1024,
            PartitionSplitMode::Soft,
            false,
            loc_bad,
            "app-evict-rollback",
            0,
            test_user(),
            PartitionType::Reduce,
            true,
            false,
        ));
        let bad_writer = PartitionDataWriter::new(
            Arc::clone(&sm) as Arc<dyn TierStorageManager>,
            Arc::clone(&policy),
            Arc::clone(&source),
            &conf,
            empty_device_monitor(),
            ctx_bad,
        )
        .unwrap();
        // 80 bytes > chunk_size (64) with invalid batch header claiming huge compressed_size.
        let mut corrupt = vec![0u8; 80];
        corrupt[12..16].copy_from_slice(&999_999i32.to_ne_bytes());
        bad_writer.increment_pending_writes();
        bad_writer.write(Bytes::from(corrupt)).unwrap();
        assert_eq!(mm.get_memory_file_storage_counter(), 80);
        assert_eq!(mm.get_disk_buffer_counter(), 0);

        assert!(bad_writer.evict(false).is_err());
        // Accounting and MemoryTierWriter buffer must be rolled back cleanly!
        assert_eq!(mm.get_disk_buffer_counter(), 0);
        assert_eq!(mm.get_memory_file_storage_counter(), 80);
        assert_eq!(bad_writer.current_storage_type(), Some(StorageType::Memory));

        bad_writer.destroy(io::Error::other("cleanup"));
        assert_eq!(mm.get_memory_file_storage_counter(), 0);
        assert_eq!(mm.get_disk_buffer_counter(), 0);

        local_flusher.stop();
        mm.close();
    }

    #[test]
    fn rejected_flush_task_releases_counters_and_close_fails_fast_on_exception() {
        let dir = TempDir::new().unwrap();
        let conf = CelebornConf::new();
        conf.set("celeborn.worker.flusher.buffer.size", "64")
            .unwrap();
        conf.set("celeborn.worker.writer.close.timeout", "30s")
            .unwrap();
        conf.set(
            "celeborn.worker.storage.storagePolicy.createFilePolicy",
            "HDD",
        )
        .unwrap();

        let source = test_worker_source(&conf);
        let mm = test_memory_manager(&conf, &source, 64 * 1024 * 1024);
        let local_flusher = LocalFlusher::with_options(
            Arc::clone(&source),
            empty_device_monitor(),
            1,
            64,
            "/mnt/reject-test",
            StorageType::Hdd,
            None,
            4096,
            FlusherOptions {
                memory_manager: Some(Arc::clone(&mm)),
                ..Default::default()
            },
        );
        let sm = MockStorageManager::new(
            conf.clone(),
            Some(dir.path().to_path_buf()),
            Some(Arc::clone(&local_flusher)),
            None,
            None,
            None,
            None,
        );
        let policy = Arc::new(
            StoragePolicy::new(
                conf.clone(),
                Arc::clone(&sm) as Arc<dyn TierStorageManager>,
                Arc::clone(&source),
            )
            .with_memory_manager(Arc::clone(&mm)),
        );

        let loc = test_location(
            1,
            0,
            PartitionMode::Primary,
            StorageType::Hdd,
            StorageInfo::LOCAL_DISK_MASK,
        );
        let ctx = Arc::new(PartitionDataWriterContext::new(
            1024 * 1024,
            PartitionSplitMode::Soft,
            false,
            loc,
            "app-reject",
            0,
            test_user(),
            PartitionType::Reduce,
            true,
            false,
        ));
        let writer = PartitionDataWriter::new(
            Arc::clone(&sm) as Arc<dyn TierStorageManager>,
            Arc::clone(&policy),
            Arc::clone(&source),
            &conf,
            empty_device_monitor(),
            ctx,
        )
        .unwrap();

        // Buffer 32 bytes (< flusher_buffer_size = 64), then stop the flusher so enqueue rejects.
        writer.increment_pending_writes();
        writer.write(Bytes::from(vec![0x55; 32])).unwrap();
        assert_eq!(mm.get_disk_buffer_counter(), 32);

        local_flusher.stop();

        // Next flush (via close) rejects the task -> must NOT leak disk_buffer_counter or
        // num_pending_flushes, and must fail fast despite 30s writer_close_timeout_ms!
        let start = Instant::now();
        let close_err = writer
            .close()
            .expect_err("close must fail when flusher rejects task");
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "close stalled for {:?}",
            start.elapsed()
        );
        assert_eq!(close_err.kind(), io::ErrorKind::TimedOut);
        assert_eq!(mm.get_disk_buffer_counter(), 0);
        assert_eq!(writer.notifier.num_pending_flushes(), 0);

        // Also verify close() fails fast if an exception is recorded while a flush is still
        // pending (num_pending_flushes > 0) despite a 30s close timeout.
        let local_flusher2 = LocalFlusher::with_options(
            Arc::clone(&source),
            empty_device_monitor(),
            1,
            64,
            "/mnt/stall-test",
            StorageType::Hdd,
            None,
            4096,
            FlusherOptions {
                memory_manager: Some(Arc::clone(&mm)),
                ..Default::default()
            },
        );
        let sm2 = MockStorageManager::new(
            conf.clone(),
            Some(dir.path().to_path_buf()),
            Some(Arc::clone(&local_flusher2)),
            None,
            None,
            None,
            None,
        );
        let policy2 = Arc::new(
            StoragePolicy::new(
                conf.clone(),
                Arc::clone(&sm2) as Arc<dyn TierStorageManager>,
                Arc::clone(&source),
            )
            .with_memory_manager(Arc::clone(&mm)),
        );
        let loc2 = test_location(
            2,
            0,
            PartitionMode::Primary,
            StorageType::Hdd,
            StorageInfo::LOCAL_DISK_MASK,
        );
        let ctx2 = Arc::new(PartitionDataWriterContext::new(
            1024 * 1024,
            PartitionSplitMode::Soft,
            false,
            loc2,
            "app-stall",
            0,
            test_user(),
            PartitionType::Reduce,
            true,
            false,
        ));
        let writer2 = PartitionDataWriter::new(
            Arc::clone(&sm2) as Arc<dyn TierStorageManager>,
            policy2,
            Arc::clone(&source),
            &conf,
            empty_device_monitor(),
            ctx2,
        )
        .unwrap();

        // Simulate an in-flight stuck flush and an external exception arriving 25ms later.
        writer2.notifier.inc_pending_flushes();
        let n_ref = Arc::clone(&writer2.notifier);
        let err_thread = thread::spawn(move || {
            thread::sleep(Duration::from_millis(25));
            n_ref.set_exception(io::Error::other("disk io failure"));
        });

        let start2 = Instant::now();
        let err2 = writer2
            .close()
            .expect_err("close must fail fast when exception is recorded");
        assert!(
            start2.elapsed() < Duration::from_secs(2),
            "close stalled for {:?} instead of failing fast",
            start2.elapsed()
        );
        assert!(err2.to_string().contains("disk io failure"));
        err_thread.join().unwrap();

        local_flusher2.stop();
        mm.close();
    }

    #[derive(Debug)]
    struct FailingAfterCloseMetaHandler {
        inner: ReducePartitionMetaHandler,
    }

    impl PartitionMetaHandler for FailingAfterCloseMetaHandler {
        fn handle_event(&self, event: &PartitionEvent) -> io::Result<()> {
            self.inner.handle_event(event)
        }

        fn before_write(&self, bytes: &[u8]) -> io::Result<()> {
            self.inner.before_write(bytes)
        }

        fn after_write(&self, size: usize) -> io::Result<()> {
            self.inner.after_write(size)
        }

        fn after_flush(&self, size: usize) {
            self.inner.after_flush(size);
        }

        fn before_destroy(&self) {
            self.inner.before_destroy();
        }

        fn after_close(&self) -> io::Result<()> {
            // Deliberately fail without populating FlushNotifier.
            Err(io::Error::other("injected after_close index flush failure"))
        }

        fn get_map_id_bitmap(&self) -> Option<RoaringBitmap> {
            self.inner.get_map_id_bitmap()
        }

        fn merge_map_id_bitmap(&self, bitmap: &RoaringBitmap) {
            self.inner.merge_map_id_bitmap(bitmap);
        }

        fn as_any(&self) -> &dyn Any {
            self
        }
    }

    struct OssCapableMockStorageManager {
        inner: Arc<MockStorageManager>,
        oss_fs: Arc<InMemoryDfsFs>,
        oss_uploaders: DashMap<String, Arc<MockMultipartUploader>>,
        fail_oss_complete: AtomicBool,
    }

    impl TierStorageManager for OssCapableMockStorageManager {
        fn local_or_dfs_storage_available(&self) -> bool {
            self.inner.local_or_dfs_storage_available()
        }

        fn create_memory_file_info(
            &self,
            app_id: &str,
            shuffle_id: i32,
            file_name: &str,
            user_identifier: &UserIdentifier,
            partition_type: PartitionType,
            partition_split_enabled: bool,
        ) -> io::Result<Arc<MemoryFileInfo>> {
            self.inner.create_memory_file_info(
                app_id,
                shuffle_id,
                file_name,
                user_identifier,
                partition_type,
                partition_split_enabled,
            )
        }

        fn create_disk_file(
            &self,
            location: &PartitionLocation,
            app_id: &str,
            shuffle_id: i32,
            file_name: &str,
            user_identifier: &UserIdentifier,
            partition_type: PartitionType,
            partition_split_enabled: bool,
            override_storage_type: Option<StorageType>,
        ) -> io::Result<CreatedDiskFile> {
            self.inner.create_disk_file(
                location,
                app_id,
                shuffle_id,
                file_name,
                user_identifier,
                partition_type,
                partition_split_enabled,
                override_storage_type,
            )
        }

        fn register_memory_partition_writer(
            &self,
            writer: Arc<PartitionDataWriter>,
            file_info: Arc<MemoryFileInfo>,
        ) {
            self.inner
                .register_memory_partition_writer(writer, file_info);
        }

        fn unregister_memory_partition_writer_and_file_info(
            &self,
            file_info: &Arc<MemoryFileInfo>,
            shuffle_key: &str,
            file_name: &str,
        ) {
            self.inner.unregister_memory_partition_writer_and_file_info(
                file_info,
                shuffle_key,
                file_name,
            );
        }

        fn register_disk_file_partition_writer(
            &self,
            writer: Arc<PartitionDataWriter>,
            working_dir: Option<&Path>,
            file_info: Arc<DiskFileInfo>,
        ) {
            self.inner
                .register_disk_file_partition_writer(writer, working_dir, file_info);
        }

        fn notify_file_info_committed(
            &self,
            shuffle_key: &str,
            file_name: &str,
            file_info: Arc<DiskFileInfo>,
        ) {
            self.inner
                .notify_file_info_committed(shuffle_key, file_name, file_info);
        }

        fn dfs_file_system(&self, storage_type: StorageType) -> Option<Arc<dyn DfsFileSystem>> {
            if storage_type == StorageType::Oss {
                Some(Arc::clone(&self.oss_fs) as Arc<dyn DfsFileSystem>)
            } else {
                self.inner.dfs_file_system(storage_type)
            }
        }

        fn create_s3_multipart_upload_handler(
            &self,
            file_path: &str,
        ) -> io::Result<Arc<dyn MultipartUploadHandler>> {
            self.inner.create_s3_multipart_upload_handler(file_path)
        }

        fn create_oss_multipart_upload_handler(
            &self,
            file_path: &str,
        ) -> io::Result<Arc<dyn MultipartUploadHandler>> {
            let uploader = MockMultipartUploader::new(file_path, Some(Arc::clone(&self.oss_fs)));
            if self.fail_oss_complete.load(Ordering::Acquire) {
                uploader.fail_complete.store(true, Ordering::Release);
            }
            self.oss_uploaders
                .insert(file_path.to_string(), Arc::clone(&uploader));
            Ok(uploader)
        }
    }

    #[test]
    fn dfs_and_s3_close_abort_and_skip_publish_on_body_error_without_notifier() {
        let conf = CelebornConf::new();
        conf.set("celeborn.shuffle.chunk.size", "64").unwrap();
        conf.set("celeborn.worker.flusher.s3.buffer.size", "4096")
            .unwrap();
        conf.set("celeborn.worker.flusher.hdfs.buffer.size", "4096")
            .unwrap();
        let source = test_worker_source(&conf);
        let mm = test_memory_manager(&conf, &source, 64 * 1024 * 1024);

        let s3_fs = InMemoryDfsFs::new(StorageType::S3);
        let hdfs_fs = InMemoryDfsFs::new(StorageType::Hdfs);
        let oss_fs = InMemoryDfsFs::new(StorageType::Oss);
        let s3_flusher = Arc::new(S3Flusher::with_options(
            Arc::clone(&source),
            1,
            64,
            false,
            4096,
            FlusherOptions {
                memory_manager: Some(Arc::clone(&mm)),
                ..Default::default()
            },
        ));
        let hdfs_flusher = Arc::new(HdfsFlusher::with_options(
            Arc::clone(&source),
            1,
            64,
            false,
            4096,
            FlusherOptions {
                memory_manager: Some(Arc::clone(&mm)),
                ..Default::default()
            },
        ));
        let base_sm = MockStorageManager::new(
            conf.clone(),
            None,
            None,
            Some(Arc::clone(&hdfs_flusher)),
            Some(Arc::clone(&s3_flusher)),
            Some(Arc::clone(&hdfs_fs)),
            Some(Arc::clone(&s3_fs)),
        );
        let sm = Arc::new(OssCapableMockStorageManager {
            inner: Arc::clone(&base_sm),
            oss_fs: Arc::clone(&oss_fs),
            oss_uploaders: DashMap::new(),
            fail_oss_complete: AtomicBool::new(false),
        });

        // 1. S3TierWriter: after_close() fails without setting notifier -> must abort upload
        //    and must NOT complete or write .success / .index files.
        let s3_loc = test_location(
            10,
            0,
            PartitionMode::Primary,
            StorageType::S3,
            StorageInfo::S3_MASK,
        );
        let s3_ctx = PartitionDataWriterContext::new(
            4096,
            PartitionSplitMode::Soft,
            false,
            s3_loc.clone(),
            "app-body-err",
            0,
            test_user(),
            PartitionType::Reduce,
            true,
            false,
        );
        let s3_file_info = Arc::new(DiskFileInfo::new(
            test_user(),
            true,
            FileMeta::Reduce(ReduceFileMeta::new(64)),
            format!("s3://test-bucket/app-body-err/0/{}", s3_loc.file_name()),
            StorageType::S3,
        ));
        let s3_meta = Arc::new(FailingAfterCloseMetaHandler {
            inner: ReducePartitionMetaHandler::new(
                false,
                WriterFileInfo::Disk(Arc::clone(&s3_file_info)),
            ),
        });
        let s3_notifier = Arc::new(FlushNotifier::new());
        let s3_writer = S3TierWriter::new(
            &conf,
            s3_meta,
            Arc::new(AtomicI32::new(0)),
            Arc::clone(&s3_notifier),
            Arc::clone(&s3_flusher) as Arc<dyn Flusher>,
            MetricsSource::from(Arc::clone(&source)),
            Arc::clone(&s3_file_info),
            &s3_ctx,
            Arc::clone(&sm) as Arc<dyn TierStorageManager>,
            Some(Arc::clone(&mm)),
            None,
        )
        .unwrap();
        s3_writer
            .write(make_reduce_batch(0, 0, 0, &[0x11; 24]))
            .unwrap();
        let err = s3_writer
            .close()
            .expect_err("S3TierWriter::close must propagate after_close error");
        assert!(err.to_string().contains("after_close"));
        assert!(!s3_notifier.has_exception());
        let s3_uploader = base_sm
            .s3_uploaders
            .get(s3_file_info.file_path())
            .unwrap()
            .clone();
        assert_eq!(s3_uploader.completed.load(Ordering::Acquire), 0);
        assert_eq!(s3_uploader.aborted.load(Ordering::Acquire), 1);
        assert_eq!(s3_uploader.closed.load(Ordering::Acquire), 1);
        assert!(s3_fs
            .get_file(&s3_file_info.dfs_writer_success_path())
            .is_none());
        assert!(s3_fs.get_file(&s3_file_info.dfs_index_path()).is_none());
        assert!(s3_fs.get_file(s3_file_info.file_path()).is_none());
        assert!(base_sm.committed_files.is_empty());

        // 2. DfsTierWriter (OSS): after_close() fails without setting notifier -> must abort
        //    OSS upload and must NOT complete or write .success / .index files.
        let oss_loc = test_location(
            11,
            0,
            PartitionMode::Primary,
            StorageType::Oss,
            StorageInfo::OSS_MASK,
        );
        let oss_ctx = PartitionDataWriterContext::new(
            4096,
            PartitionSplitMode::Soft,
            false,
            oss_loc.clone(),
            "app-body-err",
            0,
            test_user(),
            PartitionType::Reduce,
            true,
            false,
        );
        let oss_file_info = Arc::new(DiskFileInfo::new(
            test_user(),
            true,
            FileMeta::Reduce(ReduceFileMeta::new(64)),
            format!("oss://test-bucket/app-body-err/0/{}", oss_loc.file_name()),
            StorageType::Oss,
        ));
        let oss_meta = Arc::new(FailingAfterCloseMetaHandler {
            inner: ReducePartitionMetaHandler::new(
                false,
                WriterFileInfo::Disk(Arc::clone(&oss_file_info)),
            ),
        });
        let oss_notifier = Arc::new(FlushNotifier::new());
        let oss_writer = DfsTierWriter::new(
            &conf,
            oss_meta,
            Arc::new(AtomicI32::new(0)),
            Arc::clone(&oss_notifier),
            Arc::clone(&hdfs_flusher) as Arc<dyn Flusher>,
            MetricsSource::from(Arc::clone(&source)),
            Arc::clone(&oss_file_info),
            StorageType::Oss,
            &oss_ctx,
            Arc::clone(&sm) as Arc<dyn TierStorageManager>,
            Some(Arc::clone(&mm)),
            None,
        )
        .unwrap();
        oss_writer
            .write(make_reduce_batch(0, 0, 0, &[0x22; 24]))
            .unwrap();
        let err = oss_writer
            .close()
            .expect_err("DfsTierWriter(OSS)::close must propagate after_close error");
        assert!(err.to_string().contains("after_close"));
        assert!(!oss_notifier.has_exception());
        let oss_uploader = sm
            .oss_uploaders
            .get(oss_file_info.file_path())
            .unwrap()
            .clone();
        assert_eq!(oss_uploader.completed.load(Ordering::Acquire), 0);
        assert_eq!(oss_uploader.aborted.load(Ordering::Acquire), 1);
        assert_eq!(oss_uploader.closed.load(Ordering::Acquire), 1);
        assert!(oss_fs
            .get_file(&oss_file_info.dfs_writer_success_path())
            .is_none());
        assert!(oss_fs.get_file(&oss_file_info.dfs_index_path()).is_none());
        assert!(oss_fs.get_file(oss_file_info.file_path()).is_none());

        // 3. DfsTierWriter (HDFS): after_close() fails without setting notifier -> must NOT
        //    write .success / .index markers.
        let hdfs_loc = test_location(
            12,
            0,
            PartitionMode::Primary,
            StorageType::Hdfs,
            StorageInfo::HDFS_MASK,
        );
        let hdfs_ctx = PartitionDataWriterContext::new(
            4096,
            PartitionSplitMode::Soft,
            false,
            hdfs_loc.clone(),
            "app-body-err",
            0,
            test_user(),
            PartitionType::Reduce,
            true,
            false,
        );
        let hdfs_file_info = Arc::new(DiskFileInfo::new(
            test_user(),
            true,
            FileMeta::Reduce(ReduceFileMeta::new(64)),
            format!("hdfs://ns/celeborn/app-body-err/0/{}", hdfs_loc.file_name()),
            StorageType::Hdfs,
        ));
        let hdfs_meta = Arc::new(FailingAfterCloseMetaHandler {
            inner: ReducePartitionMetaHandler::new(
                false,
                WriterFileInfo::Disk(Arc::clone(&hdfs_file_info)),
            ),
        });
        let hdfs_notifier = Arc::new(FlushNotifier::new());
        let hdfs_writer = DfsTierWriter::new(
            &conf,
            hdfs_meta,
            Arc::new(AtomicI32::new(0)),
            Arc::clone(&hdfs_notifier),
            Arc::clone(&hdfs_flusher) as Arc<dyn Flusher>,
            MetricsSource::from(Arc::clone(&source)),
            Arc::clone(&hdfs_file_info),
            StorageType::Hdfs,
            &hdfs_ctx,
            Arc::clone(&sm) as Arc<dyn TierStorageManager>,
            Some(Arc::clone(&mm)),
            None,
        )
        .unwrap();
        hdfs_writer
            .write(make_reduce_batch(0, 0, 0, &[0x33; 24]))
            .unwrap();
        let err = hdfs_writer
            .close()
            .expect_err("DfsTierWriter(HDFS)::close must propagate after_close error");
        assert!(err.to_string().contains("after_close"));
        assert!(!hdfs_notifier.has_exception());
        assert!(hdfs_fs
            .get_file(&hdfs_file_info.dfs_writer_success_path())
            .is_none());
        assert!(hdfs_fs.get_file(&hdfs_file_info.dfs_index_path()).is_none());
        assert!(base_sm.committed_files.is_empty());

        s3_flusher.stop();
        hdfs_flusher.stop();
        mm.close();
    }

    #[test]
    fn dfs_oss_close_aborts_multipart_upload_on_complete_failure() {
        let conf = CelebornConf::new();
        conf.set("celeborn.shuffle.chunk.size", "64").unwrap();
        conf.set("celeborn.worker.flusher.hdfs.buffer.size", "4096")
            .unwrap();
        let source = test_worker_source(&conf);
        let mm = test_memory_manager(&conf, &source, 64 * 1024 * 1024);

        let oss_fs = InMemoryDfsFs::new(StorageType::Oss);
        let hdfs_flusher = Arc::new(HdfsFlusher::with_options(
            Arc::clone(&source),
            1,
            64,
            false,
            4096,
            FlusherOptions {
                memory_manager: Some(Arc::clone(&mm)),
                ..Default::default()
            },
        ));
        let base_sm = MockStorageManager::new(
            conf.clone(),
            None,
            None,
            Some(Arc::clone(&hdfs_flusher)),
            None,
            None,
            None,
        );
        let sm = Arc::new(OssCapableMockStorageManager {
            inner: Arc::clone(&base_sm),
            oss_fs: Arc::clone(&oss_fs),
            oss_uploaders: DashMap::new(),
            fail_oss_complete: AtomicBool::new(true),
        });

        let oss_loc = test_location(
            13,
            0,
            PartitionMode::Primary,
            StorageType::Oss,
            StorageInfo::OSS_MASK,
        );
        let oss_ctx = PartitionDataWriterContext::new(
            4096,
            PartitionSplitMode::Soft,
            false,
            oss_loc.clone(),
            "app-oss-complete-err",
            0,
            test_user(),
            PartitionType::Reduce,
            true,
            false,
        );
        let oss_file_info = Arc::new(DiskFileInfo::new(
            test_user(),
            true,
            FileMeta::Reduce(ReduceFileMeta::new(64)),
            format!(
                "oss://test-bucket/app-oss-complete-err/0/{}",
                oss_loc.file_name()
            ),
            StorageType::Oss,
        ));
        let oss_meta = Arc::new(ReducePartitionMetaHandler::new(
            false,
            WriterFileInfo::Disk(Arc::clone(&oss_file_info)),
        ));
        let oss_writer = DfsTierWriter::new(
            &conf,
            oss_meta,
            Arc::new(AtomicI32::new(0)),
            Arc::new(FlushNotifier::new()),
            Arc::clone(&hdfs_flusher) as Arc<dyn Flusher>,
            MetricsSource::from(Arc::clone(&source)),
            Arc::clone(&oss_file_info),
            StorageType::Oss,
            &oss_ctx,
            Arc::clone(&sm) as Arc<dyn TierStorageManager>,
            Some(Arc::clone(&mm)),
            None,
        )
        .unwrap();
        oss_writer
            .write(make_reduce_batch(0, 0, 0, &[0x44; 24]))
            .unwrap();

        let err = oss_writer
            .close()
            .expect_err("DfsTierWriter(OSS)::close must fail when complete() fails");
        assert!(err.to_string().contains("complete failure"));

        let uploader = sm
            .oss_uploaders
            .get(oss_file_info.file_path())
            .unwrap()
            .clone();
        assert_eq!(uploader.completed.load(Ordering::Acquire), 0);
        assert_eq!(uploader.aborted.load(Ordering::Acquire), 1);
        assert_eq!(uploader.closed.load(Ordering::Acquire), 1);
        assert!(oss_fs
            .get_file(&oss_file_info.dfs_writer_success_path())
            .is_none());
        assert!(oss_fs.get_file(&oss_file_info.dfs_index_path()).is_none());
        assert!(base_sm.committed_files.is_empty());

        hdfs_flusher.stop();
        mm.close();
    }

    struct RacingRegistrationStorageManager {
        inner: Arc<MockStorageManager>,
        destroy_on_disk_register: AtomicBool,
        evict_on_memory_register: AtomicBool,
        spawned_destroy: Mutex<Option<thread::JoinHandle<()>>>,
        spawned_evict: Mutex<Option<thread::JoinHandle<io::Result<bool>>>>,
    }

    impl TierStorageManager for RacingRegistrationStorageManager {
        fn local_or_dfs_storage_available(&self) -> bool {
            self.inner.local_or_dfs_storage_available()
        }

        fn create_memory_file_info(
            &self,
            app_id: &str,
            shuffle_id: i32,
            file_name: &str,
            user_identifier: &UserIdentifier,
            partition_type: PartitionType,
            partition_split_enabled: bool,
        ) -> io::Result<Arc<MemoryFileInfo>> {
            self.inner.create_memory_file_info(
                app_id,
                shuffle_id,
                file_name,
                user_identifier,
                partition_type,
                partition_split_enabled,
            )
        }

        fn create_disk_file(
            &self,
            location: &PartitionLocation,
            app_id: &str,
            shuffle_id: i32,
            file_name: &str,
            user_identifier: &UserIdentifier,
            partition_type: PartitionType,
            partition_split_enabled: bool,
            override_storage_type: Option<StorageType>,
        ) -> io::Result<CreatedDiskFile> {
            self.inner.create_disk_file(
                location,
                app_id,
                shuffle_id,
                file_name,
                user_identifier,
                partition_type,
                partition_split_enabled,
                override_storage_type,
            )
        }

        fn register_memory_partition_writer(
            &self,
            writer: Arc<PartitionDataWriter>,
            file_info: Arc<MemoryFileInfo>,
        ) {
            self.inner
                .register_memory_partition_writer(Arc::clone(&writer), file_info);
            if self.evict_on_memory_register.swap(false, Ordering::AcqRel) {
                let handle = thread::spawn(move || writer.evict(true));
                *self.spawned_evict.lock() = Some(handle);
                // Widen the window before returning from registration.
                thread::sleep(Duration::from_millis(20));
            }
        }

        fn unregister_memory_partition_writer_and_file_info(
            &self,
            file_info: &Arc<MemoryFileInfo>,
            shuffle_key: &str,
            file_name: &str,
        ) {
            self.inner.unregister_memory_partition_writer_and_file_info(
                file_info,
                shuffle_key,
                file_name,
            );
        }

        fn register_disk_file_partition_writer(
            &self,
            writer: Arc<PartitionDataWriter>,
            working_dir: Option<&Path>,
            file_info: Arc<DiskFileInfo>,
        ) {
            self.inner.register_disk_file_partition_writer(
                Arc::clone(&writer),
                working_dir,
                file_info,
            );
            if self.destroy_on_disk_register.swap(false, Ordering::AcqRel) {
                let handle = thread::spawn(move || {
                    writer.destroy(io::Error::other("concurrent disk failure during init"));
                });
                *self.spawned_destroy.lock() = Some(handle);
                // Widen the window before returning from registration.
                thread::sleep(Duration::from_millis(20));
            }
        }

        fn notify_file_info_committed(
            &self,
            shuffle_key: &str,
            file_name: &str,
            file_info: Arc<DiskFileInfo>,
        ) {
            self.inner
                .notify_file_info_committed(shuffle_key, file_name, file_info);
        }

        fn record_evicted_file(&self, target_storage_type: StorageType) {
            self.inner.record_evicted_file(target_storage_type);
        }
    }

    #[test]
    fn partition_data_writer_registration_race_destroy_and_evict_wait_for_initial_tier() {
        let dir = TempDir::new().unwrap();
        let conf = CelebornConf::new();
        conf.set(
            "celeborn.worker.directMemoryRatioForMemoryFileStorage",
            "0.2",
        )
        .unwrap();
        conf.set("celeborn.shuffle.chunk.size", "64").unwrap();
        conf.set("celeborn.worker.flusher.buffer.size", "4096")
            .unwrap();
        conf.set("celeborn.worker.memoryFileStorage.maxFileSize", "4096")
            .unwrap();
        conf.set(
            "celeborn.worker.storage.storagePolicy.createFilePolicy",
            "MEMORY,HDD",
        )
        .unwrap();
        conf.set(
            "celeborn.worker.storage.storagePolicy.evictPolicy",
            "MEMORY,HDD",
        )
        .unwrap();

        let source = test_worker_source(&conf);
        let mm = test_memory_manager(&conf, &source, 64 * 1024 * 1024);
        let local_flusher = LocalFlusher::with_options(
            Arc::clone(&source),
            empty_device_monitor(),
            1,
            64,
            "/mnt/race-init",
            StorageType::Hdd,
            None,
            4096,
            FlusherOptions {
                memory_manager: Some(Arc::clone(&mm)),
                ..Default::default()
            },
        );
        let base_sm = MockStorageManager::new(
            conf.clone(),
            Some(dir.path().to_path_buf()),
            Some(Arc::clone(&local_flusher)),
            None,
            None,
            None,
            None,
        );
        let racing_sm = Arc::new(RacingRegistrationStorageManager {
            inner: Arc::clone(&base_sm),
            destroy_on_disk_register: AtomicBool::new(true),
            evict_on_memory_register: AtomicBool::new(false),
            spawned_destroy: Mutex::new(None),
            spawned_evict: Mutex::new(None),
        });

        // 1. Concurrent destroy() firing right after LocalTierWriter registers must wait for
        //    initial_tier installation and destroy initial_tier (never leaving it open).
        let disk_policy = Arc::new(
            StoragePolicy::new(
                {
                    let c = conf.clone();
                    c.set(
                        "celeborn.worker.storage.storagePolicy.createFilePolicy",
                        "HDD",
                    )
                    .unwrap();
                    c
                },
                Arc::clone(&racing_sm) as Arc<dyn TierStorageManager>,
                Arc::clone(&source),
            )
            .with_memory_manager(Arc::clone(&mm)),
        );
        let loc_disk = test_location(
            1,
            0,
            PartitionMode::Primary,
            StorageType::Hdd,
            StorageInfo::LOCAL_DISK_MASK,
        );
        let ctx_disk = Arc::new(PartitionDataWriterContext::new(
            4096,
            PartitionSplitMode::Soft,
            false,
            loc_disk,
            "app-race-destroy",
            0,
            test_user(),
            PartitionType::Reduce,
            true,
            false,
        ));
        let disk_writer = PartitionDataWriter::new(
            Arc::clone(&racing_sm) as Arc<dyn TierStorageManager>,
            disk_policy,
            Arc::clone(&source),
            &conf,
            empty_device_monitor(),
            ctx_disk,
        )
        .unwrap();

        racing_sm
            .spawned_destroy
            .lock()
            .take()
            .expect("destroy thread must have been spawned")
            .join()
            .unwrap();

        assert!(disk_writer.is_closed());
        assert!(disk_writer.get_exception().is_some());
        {
            let guard = disk_writer.current_tier_writer.read();
            let tier = guard.as_ref().expect("initial tier must be installed");
            assert!(
                tier.is_closed(),
                "underlying tier writer must be destroyed, not left open"
            );
        }
        assert!(
            disk_writer
                .write(make_reduce_batch(0, 0, 0, &[0xAA; 16]))
                .is_err(),
            "writes must fail after concurrent destroy during init"
        );

        // 2. Concurrent evict(true) firing right after MemoryTierWriter registers must wait for
        //    initial_tier installation and evict MEMORY -> HDD (not observe None and return false).
        racing_sm
            .evict_on_memory_register
            .store(true, Ordering::Release);
        let mem_policy = Arc::new(
            StoragePolicy::new(
                conf.clone(),
                Arc::clone(&racing_sm) as Arc<dyn TierStorageManager>,
                Arc::clone(&source),
            )
            .with_memory_manager(Arc::clone(&mm)),
        );
        let loc_mem = test_location(
            2,
            0,
            PartitionMode::Primary,
            StorageType::Hdd,
            StorageInfo::MEMORY_MASK | StorageInfo::LOCAL_DISK_MASK,
        );
        let ctx_mem = Arc::new(PartitionDataWriterContext::new(
            4096,
            PartitionSplitMode::Soft,
            false,
            loc_mem,
            "app-race-evict",
            0,
            test_user(),
            PartitionType::Reduce,
            true,
            false,
        ));
        let mem_writer = PartitionDataWriter::new(
            Arc::clone(&racing_sm) as Arc<dyn TierStorageManager>,
            mem_policy,
            Arc::clone(&source),
            &conf,
            empty_device_monitor(),
            ctx_mem,
        )
        .unwrap();

        let evicted = racing_sm
            .spawned_evict
            .lock()
            .take()
            .expect("evict thread must have been spawned")
            .join()
            .unwrap()
            .expect("concurrent evict(true) must succeed");
        assert!(
            evicted,
            "concurrent evict(true) must evict initial memory tier"
        );
        assert_eq!(mem_writer.current_storage_type(), Some(StorageType::Hdd));

        mem_writer.close().unwrap();
        local_flusher.stop();
        mm.close();
    }

    #[tokio::test]
    async fn remote_tier_writers_do_not_deadlock_with_current_thread_runtime_handle() {
        struct DelayedDfsSink {
            path: String,
            files: Arc<DashMap<String, Vec<u8>>>,
        }

        impl DfsFlushSink for DelayedDfsSink {
            fn write_bytes(&self, data: Bytes) -> BoxFuture<'_, RemoteStorageResult<usize>> {
                let path = self.path.clone();
                let files = Arc::clone(&self.files);
                Box::pin(async move {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    let len = data.len();
                    files.entry(path).or_default().extend_from_slice(&data);
                    Ok(len)
                })
            }
        }

        struct DelayedDfsFs {
            storage_type: StorageType,
            files: Arc<DashMap<String, Vec<u8>>>,
        }

        impl DelayedDfsFs {
            fn new(storage_type: StorageType) -> Arc<Self> {
                Arc::new(Self {
                    storage_type,
                    files: Arc::new(DashMap::new()),
                })
            }
        }

        impl DfsFileSystem for DelayedDfsFs {
            fn storage_type(&self) -> StorageType {
                self.storage_type
            }

            fn create_empty<'a>(
                &'a self,
                path: &'a str,
                _overwrite: bool,
                _replication: Option<u32>,
            ) -> BoxFuture<'a, RemoteStorageResult<()>> {
                Box::pin(async move {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    self.files.insert(path.to_string(), Vec::new());
                    Ok(())
                })
            }

            fn create_writer<'a>(
                &'a self,
                path: &'a str,
                _overwrite: bool,
                _replication: Option<u32>,
            ) -> BoxFuture<'a, RemoteStorageResult<DfsWriterHandle>> {
                Box::pin(async move {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    self.files.insert(path.to_string(), Vec::new());
                    Ok(DfsWriterHandle::Custom(Arc::new(DelayedDfsSink {
                        path: path.to_string(),
                        files: Arc::clone(&self.files),
                    })))
                })
            }

            fn write_file<'a>(
                &'a self,
                path: &'a str,
                data: Bytes,
                _overwrite: bool,
                _replication: Option<u32>,
            ) -> BoxFuture<'a, RemoteStorageResult<()>> {
                Box::pin(async move {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    self.files.insert(path.to_string(), data.to_vec());
                    Ok(())
                })
            }

            fn append_bytes<'a>(
                &'a self,
                path: &'a str,
                data: Bytes,
            ) -> BoxFuture<'a, RemoteStorageResult<()>> {
                Box::pin(async move {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    self.files
                        .entry(path.to_string())
                        .or_default()
                        .extend_from_slice(&data);
                    Ok(())
                })
            }

            fn exists<'a>(&'a self, path: &'a str) -> BoxFuture<'a, RemoteStorageResult<bool>> {
                Box::pin(async move {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    Ok(self.files.contains_key(path))
                })
            }

            fn delete<'a>(
                &'a self,
                path: &'a str,
                _recursive: bool,
            ) -> BoxFuture<'a, RemoteStorageResult<bool>> {
                Box::pin(async move {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    Ok(self.files.remove(path).is_some())
                })
            }

            fn custom_append_sink(&self, path: &str) -> Option<Arc<dyn DfsFlushSink>> {
                Some(Arc::new(DelayedDfsSink {
                    path: path.to_string(),
                    files: Arc::clone(&self.files),
                }))
            }
        }

        struct DelayedUploader {
            parts: Mutex<Vec<(i32, Bytes)>>,
            completed: AtomicBool,
        }

        impl MultipartUploadHandler for DelayedUploader {
            fn start_upload(&self) -> BoxFuture<'_, RemoteStorageResult<()>> {
                Box::pin(async move {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    Ok(())
                })
            }

            fn put_part(
                &self,
                data: Bytes,
                part_number: i32,
                _final_flush: bool,
            ) -> BoxFuture<'_, RemoteStorageResult<()>> {
                Box::pin(async move {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    self.parts.lock().push((part_number, data));
                    Ok(())
                })
            }

            fn complete(&self) -> BoxFuture<'_, RemoteStorageResult<()>> {
                Box::pin(async move {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    self.completed.store(true, Ordering::Release);
                    Ok(())
                })
            }

            fn abort(&self) -> BoxFuture<'_, RemoteStorageResult<()>> {
                Box::pin(async { Ok(()) })
            }

            fn close(&self) {}
        }

        struct DelayedRemoteSm {
            inner: Arc<MockStorageManager>,
            hdfs_fs: Arc<DelayedDfsFs>,
            s3_fs: Arc<DelayedDfsFs>,
            uploader: Arc<DelayedUploader>,
        }

        impl TierStorageManager for DelayedRemoteSm {
            fn local_or_dfs_storage_available(&self) -> bool {
                self.inner.local_or_dfs_storage_available()
            }

            fn create_memory_file_info(
                &self,
                app_id: &str,
                shuffle_id: i32,
                file_name: &str,
                user_identifier: &UserIdentifier,
                partition_type: PartitionType,
                partition_split_enabled: bool,
            ) -> io::Result<Arc<MemoryFileInfo>> {
                self.inner.create_memory_file_info(
                    app_id,
                    shuffle_id,
                    file_name,
                    user_identifier,
                    partition_type,
                    partition_split_enabled,
                )
            }

            fn create_disk_file(
                &self,
                location: &PartitionLocation,
                app_id: &str,
                shuffle_id: i32,
                file_name: &str,
                user_identifier: &UserIdentifier,
                partition_type: PartitionType,
                partition_split_enabled: bool,
                override_storage_type: Option<StorageType>,
            ) -> io::Result<CreatedDiskFile> {
                self.inner.create_disk_file(
                    location,
                    app_id,
                    shuffle_id,
                    file_name,
                    user_identifier,
                    partition_type,
                    partition_split_enabled,
                    override_storage_type,
                )
            }

            fn register_memory_partition_writer(
                &self,
                writer: Arc<PartitionDataWriter>,
                file_info: Arc<MemoryFileInfo>,
            ) {
                self.inner
                    .register_memory_partition_writer(writer, file_info);
            }

            fn unregister_memory_partition_writer_and_file_info(
                &self,
                file_info: &Arc<MemoryFileInfo>,
                shuffle_key: &str,
                file_name: &str,
            ) {
                self.inner.unregister_memory_partition_writer_and_file_info(
                    file_info,
                    shuffle_key,
                    file_name,
                );
            }

            fn register_disk_file_partition_writer(
                &self,
                writer: Arc<PartitionDataWriter>,
                working_dir: Option<&Path>,
                file_info: Arc<DiskFileInfo>,
            ) {
                self.inner
                    .register_disk_file_partition_writer(writer, working_dir, file_info);
            }

            fn notify_file_info_committed(
                &self,
                shuffle_key: &str,
                file_name: &str,
                file_info: Arc<DiskFileInfo>,
            ) {
                self.inner
                    .notify_file_info_committed(shuffle_key, file_name, file_info);
            }

            fn record_evicted_file(&self, target_storage_type: StorageType) {
                self.inner.record_evicted_file(target_storage_type);
            }

            fn dfs_file_system(&self, storage_type: StorageType) -> Option<Arc<dyn DfsFileSystem>> {
                match storage_type {
                    StorageType::Hdfs => Some(Arc::clone(&self.hdfs_fs) as Arc<dyn DfsFileSystem>),
                    StorageType::S3 => Some(Arc::clone(&self.s3_fs) as Arc<dyn DfsFileSystem>),
                    _ => None,
                }
            }

            fn create_s3_multipart_upload_handler(
                &self,
                _key: &str,
            ) -> io::Result<Arc<dyn MultipartUploadHandler>> {
                Ok(Arc::clone(&self.uploader) as Arc<dyn MultipartUploadHandler>)
            }
        }

        let handle = tokio::runtime::Handle::current();
        assert_eq!(
            handle.runtime_flavor(),
            tokio::runtime::RuntimeFlavor::CurrentThread
        );

        let conf = CelebornConf::new();
        conf.set("celeborn.worker.flusher.hdfs.buffer.size", "32")
            .unwrap();
        conf.set("celeborn.worker.flusher.s3.buffer.size", "32")
            .unwrap();
        conf.set("celeborn.worker.writer.close.timeout", "3s")
            .unwrap();
        conf.set(
            "celeborn.worker.storage.storagePolicy.createFilePolicy",
            "HDFS,S3",
        )
        .unwrap();

        let source = test_worker_source(&conf);
        let mm = test_memory_manager(&conf, &source, 64 * 1024 * 1024);
        let hdfs_flusher = Arc::new(HdfsFlusher::with_options(
            Arc::clone(&source),
            1,
            16,
            false,
            4096,
            FlusherOptions {
                memory_manager: Some(Arc::clone(&mm)),
                ..Default::default()
            },
        ));
        let s3_flusher = Arc::new(S3Flusher::with_options(
            Arc::clone(&source),
            1,
            16,
            false,
            4096,
            FlusherOptions {
                memory_manager: Some(Arc::clone(&mm)),
                ..Default::default()
            },
        ));
        let inner_sm = MockStorageManager::new(
            conf.clone(),
            None,
            None,
            Some(Arc::clone(&hdfs_flusher)),
            Some(Arc::clone(&s3_flusher)),
            None,
            None,
        );
        let hdfs_fs = DelayedDfsFs::new(StorageType::Hdfs);
        let s3_fs = DelayedDfsFs::new(StorageType::S3);
        let uploader = Arc::new(DelayedUploader {
            parts: Mutex::new(Vec::new()),
            completed: AtomicBool::new(false),
        });
        let sm = Arc::new(DelayedRemoteSm {
            inner: inner_sm,
            hdfs_fs: Arc::clone(&hdfs_fs),
            s3_fs: Arc::clone(&s3_fs),
            uploader: Arc::clone(&uploader),
        });

        // Forward a CurrentThread runtime handle through StoragePolicy -> DfsTierWriter / S3TierWriter.
        let policy = Arc::new(
            StoragePolicy::new(
                conf.clone(),
                Arc::clone(&sm) as Arc<dyn TierStorageManager>,
                Arc::clone(&source),
            )
            .with_memory_manager(Arc::clone(&mm))
            .with_runtime_handle(handle),
        );

        // 1. HDFS PartitionDataWriter::write + synchronous close() on CurrentThread runtime.
        let loc_hdfs = test_location(
            0,
            0,
            PartitionMode::Primary,
            StorageType::Hdfs,
            StorageInfo::HDFS_MASK,
        );
        let ctx_hdfs = Arc::new(PartitionDataWriterContext::new(
            4096,
            PartitionSplitMode::Soft,
            false,
            loc_hdfs,
            "app-ct-hdfs",
            0,
            test_user(),
            PartitionType::Reduce,
            true,
            false,
        ));
        let hdfs_writer = PartitionDataWriter::new(
            Arc::clone(&sm) as Arc<dyn TierStorageManager>,
            Arc::clone(&policy),
            Arc::clone(&source),
            &conf,
            empty_device_monitor(),
            ctx_hdfs,
        )
        .unwrap();
        let batch = make_reduce_batch(0, 0, 0, &[0x42; 64]);
        let expected_len = batch.len() as i64;
        hdfs_writer.increment_pending_writes();
        hdfs_writer.write(batch.clone()).unwrap();
        assert_eq!(hdfs_writer.close().unwrap(), expected_len);
        assert!(hdfs_fs
            .files
            .iter()
            .any(|e| e.value().len() as i64 == expected_len));

        // 2. S3 PartitionDataWriter::write + synchronous close() on CurrentThread runtime.
        let loc_s3 = test_location(
            1,
            0,
            PartitionMode::Primary,
            StorageType::S3,
            StorageInfo::S3_MASK,
        );
        let ctx_s3 = Arc::new(PartitionDataWriterContext::new(
            4096,
            PartitionSplitMode::Soft,
            false,
            loc_s3,
            "app-ct-s3",
            0,
            test_user(),
            PartitionType::Reduce,
            true,
            false,
        ));
        let s3_writer = PartitionDataWriter::new(
            Arc::clone(&sm) as Arc<dyn TierStorageManager>,
            policy,
            Arc::clone(&source),
            &conf,
            empty_device_monitor(),
            ctx_s3,
        )
        .unwrap();
        s3_writer.increment_pending_writes();
        s3_writer.write(batch).unwrap();
        assert_eq!(s3_writer.close().unwrap(), expected_len);
        assert!(uploader.completed.load(Ordering::Acquire));
        assert!(!uploader.parts.lock().is_empty());

        hdfs_flusher.stop();
        s3_flusher.stop();
        mm.close();
    }
}
