//! Out-of-order multi-mapper `PartitionFilesSorter` with sub-range reads and crash recovery.
//!
//! Mirrors `org.apache.celeborn.service.deploy.worker.storage.PartitionFilesSorter` and
//! `PartitionFilesCleaner` under `#![forbid(unsafe_code)]`:
//!
//! - Asynchronous bounded out-of-order sorting of reduce partition files by their 16-byte
//!   native-endian batch header (`[mapId, attemptId, batchId, compressedSize]`), leaving
//!   compressed client payloads (LZ4Block / ZSTDBlock / raw) completely opaque.
//! - Multi-backend `.sorted` and `.index` writing and reading across local disk, HDFS
//!   ([`HdfsClient`]), and S3 ([`S3Client`] with single-PUT for small objects and streaming
//!   multipart upload with abort-on-error for large objects).
//! - Sub-range `[startMapIndex, endMapIndex)` resolution spanning multiple chunks for both
//!   on-disk/DFS ([`DiskFileInfo`]) and in-memory ([`MemoryFileInfo`]) partitions.
//! - Bounded weight- and access-TTL-limited [`IndexCache`] with `SorterCacheHitRate` gauge.
//! - `MemoryManager` sort-memory reservation and backpressure when prefetching local files.
//! - Deferred deletion of unsorted origin files via `PartitionFilesCleaner` once all active
//!   unsorted fetch streams close.
//! - Crash-recovery metadata persistence in `redb` via [`SortedShuffleFilesStore`] strictly
//!   under `celeborn.worker.graceful.shutdown.recoverPath`, surviving immediate `SIGKILL`
//!   while purging expired shuffles atomically.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fmt;
use std::fs::{self, File};
use std::io::{self, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use futures::future::BoxFuture;
use parking_lot::{Condvar, Mutex, RwLock};
use thiserror::Error;
use tokio::runtime::{Handle, Runtime};
use tokio::sync::{mpsc, watch, Notify, Semaphore};
use tokio::task::JoinHandle;
use tracing::{debug, error, info, warn};

use crate::common::conf::CelebornConf;
use crate::common::error::CelebornError;
use crate::common::utils::{FileChannelUtils, ReduceBatchHeader, BATCH_HEADER_SIZE};
use crate::metrics::core::{AbstractSource, Labels};
use crate::metrics::sources::WorkerSource;
use crate::proto::domain::{CelebornExitKind, StorageType, UserIdentifier};
use crate::proto::file_meta::{
    encode_shuffle_block_infos, get_chunk_offsets_from_shuffle_block_infos, get_index_file_path,
    get_sorted_file_path, infer_storage_type_from_path, parse_shuffle_block_infos, CompositeBuffer,
    DiskFileInfo, FileInfo, FileMeta, FileMetaError, MemoryFileInfo, ReduceFileMeta,
    ShuffleBlockInfo,
};

use crate::storage::memory::MemoryManager;
use crate::storage::recovery_db::{
    MetadataMetricsSource, RecoveryDbError, SortedShuffleFilesStore,
};
use crate::storage::remote::{
    HdfsClient, HdfsFileReader, HdfsFileWriter, HdfsWriteOptions, MultipartUploadHandler,
    RemoteStorageError, S3Client, S3MultipartUploadHandler,
};

/// Default maximum number of queued pending sort tasks before backpressure applies.
pub const DEFAULT_MAX_PENDING_SORT_TASKS: usize = 65_536;

/// Default copy chunk size (256 KiB) used when transferring shuffle blocks on local disk.
pub const DEFAULT_LOCAL_TRANSFER_BUFFER_SIZE: usize = 256 * 1024;

/// Default maximum single remote read size (4 MiB) when streaming a large block from DFS.
pub const DEFAULT_REMOTE_TRANSFER_CHUNK_SIZE: usize = 4 * 1024 * 1024;

/// Standard minimum S3 multipart upload part size (5 MiB).
pub const DEFAULT_S3_MULTIPART_PART_SIZE: usize = 5 * 1024 * 1024;

/// Default interval between cleaner polls while waiting for active fetch streams to close.
pub const DEFAULT_CLEANER_POLL_INTERVAL: Duration = Duration::from_millis(50);

/// Upper cap for a single partition prefetch buffer allocation (64 MiB).
const MAX_PREFETCH_BUFFER_BYTES: usize = 64 * 1024 * 1024;

/// Minimum local prefetch buffer allocation (4 KiB).
const MIN_PREFETCH_BUFFER_BYTES: usize = 4 * 1024;

/// Result type for [`PartitionFilesSorter`] operations.
pub type SorterResult<T> = std::result::Result<T, SorterError>;

/// Errors returned by [`PartitionFilesSorter`].
#[derive(Debug, Error)]
pub enum SorterError {
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),

    #[error("configuration error: {0}")]
    Config(#[from] CelebornError),

    #[error("file metadata error: {0}")]
    FileMeta(#[from] FileMetaError),

    #[error("recovery DB error: {0}")]
    RecoveryDb(#[from] RecoveryDbError),

    #[error("remote storage error: {0}")]
    RemoteStorage(#[from] RemoteStorageError),

    #[error(
        "sorting file {file_id} path {file_path} length {file_length} timeout after {timeout_ms}ms"
    )]
    Timeout {
        file_id: String,
        file_path: String,
        file_length: i64,
        timeout_ms: i64,
    },

    #[error("sorting shuffle file for {shuffle_key} {file_path} failed: {reason}")]
    SortFailed {
        shuffle_key: String,
        file_path: String,
        reason: String,
    },

    #[error("corrupt reduce batch header in '{file_path}' at offset {offset}: {detail}")]
    CorruptBatchHeader {
        file_path: String,
        offset: u64,
        detail: String,
    },

    #[error("unexpected EOF in '{file_path}' at position {position} (expected {expected} bytes)")]
    UnexpectedEof {
        file_path: String,
        position: u64,
        expected: u64,
    },

    #[error("unsupported or unconfigured remote storage backend: {0}")]
    UnsupportedStorage(String),

    #[error("partition files sorter is shutting down: {0}")]
    Shutdown(String),

    #[error("invalid sorter state: {0}")]
    InvalidState(String),
}

impl From<SorterError> for io::Error {
    fn from(err: SorterError) -> Self {
        match err {
            SorterError::Io(io_err) => io_err,
            SorterError::Timeout { .. } => io::Error::new(io::ErrorKind::TimedOut, err.to_string()),
            SorterError::UnexpectedEof { .. } => {
                io::Error::new(io::ErrorKind::UnexpectedEof, err.to_string())
            }
            SorterError::CorruptBatchHeader { .. } => {
                io::Error::new(io::ErrorKind::InvalidData, err.to_string())
            }
            SorterError::Shutdown(_) => io::Error::new(io::ErrorKind::Interrupted, err.to_string()),
            other => io::Error::other(other.to_string()),
        }
    }
}

// ---------------------------------------------------------------------------
// Remote Storage Abstraction (HDFS / S3 / Pluggable Backends)
// ---------------------------------------------------------------------------

/// Streaming random-access reader for a remote partition file (HDFS / S3).
pub trait SorterRemoteReader: Send {
    /// Reads up to `len` bytes starting at `offset` without changing other readers.
    fn read_range<'a>(&'a mut self, offset: u64, len: usize) -> BoxFuture<'a, SorterResult<Bytes>>;
}

/// Streaming writer for a remote `.sorted` partition file (HDFS / S3).
pub trait SorterRemoteWriter: Send {
    /// Appends a chunk of sorted bytes to the remote output stream.
    fn write_chunk<'a>(&'a mut self, data: Bytes) -> BoxFuture<'a, SorterResult<()>>;

    /// Flushes and commits the remote file (e.g., HDFS `complete` or S3 `PutObject`/`CompleteMultipartUpload`).
    fn finish<'a>(&'a mut self) -> BoxFuture<'a, SorterResult<()>>;

    /// Best-effort abort and cleanup of an incomplete remote upload.
    fn abort<'a>(&'a mut self) -> BoxFuture<'a, SorterResult<()>>;
}

/// Remote filesystem adapter used by [`PartitionFilesSorter`] for HDFS / S3 / OSS storage tiers.
pub trait SorterRemoteFs: Send + Sync {
    /// Reads the entire object/file at `path` (used for `.index` files).
    fn read_all<'a>(&'a self, path: &'a str) -> BoxFuture<'a, SorterResult<Bytes>>;

    /// Reads up to `len` bytes starting at `offset` from `path`.
    fn read_range<'a>(
        &'a self,
        path: &'a str,
        offset: u64,
        len: usize,
    ) -> BoxFuture<'a, SorterResult<Bytes>>;

    /// Opens a reusable random-access reader for `path` (avoids repeated metadata RPCs on HDFS).
    fn open_reader<'a>(
        &'a self,
        path: &'a str,
    ) -> BoxFuture<'a, SorterResult<Box<dyn SorterRemoteReader>>> {
        let path_owned = path.to_string();
        Box::pin(async move {
            Ok(Box::new(StatelessRemoteReader {
                fs: self.clone_box(),
                path: path_owned,
            }) as Box<dyn SorterRemoteReader>)
        })
    }

    /// Returns the total byte length of the file/object at `path`.
    fn file_len<'a>(&'a self, path: &'a str) -> BoxFuture<'a, SorterResult<u64>>;

    /// Atomically writes a complete small file/object at `path` (used for `.index` files).
    fn write_file<'a>(&'a self, path: &'a str, data: Bytes) -> BoxFuture<'a, SorterResult<()>>;

    /// Opens a streaming writer for `path` (used for `.sorted` files).
    fn create_writer<'a>(
        &'a self,
        path: &'a str,
    ) -> BoxFuture<'a, SorterResult<Box<dyn SorterRemoteWriter>>>;

    /// Deletes the file/object at `path`, returning `true` if deleted (or absent).
    fn delete<'a>(&'a self, path: &'a str) -> BoxFuture<'a, SorterResult<bool>>;

    /// Returns `true` if the file/object at `path` exists.
    fn exists<'a>(&'a self, path: &'a str) -> BoxFuture<'a, SorterResult<bool>>;

    /// Clones this backend handle as an `Arc<dyn SorterRemoteFs>`.
    fn clone_box(&self) -> Arc<dyn SorterRemoteFs>;
}

struct StatelessRemoteReader {
    fs: Arc<dyn SorterRemoteFs>,
    path: String,
}

impl SorterRemoteReader for StatelessRemoteReader {
    fn read_range<'a>(&'a mut self, offset: u64, len: usize) -> BoxFuture<'a, SorterResult<Bytes>> {
        Box::pin(async move { self.fs.read_range(&self.path, offset, len).await })
    }
}

// --- HDFS adapter ---

struct HdfsRemoteReader {
    reader: HdfsFileReader,
}

impl SorterRemoteReader for HdfsRemoteReader {
    fn read_range<'a>(&'a mut self, offset: u64, len: usize) -> BoxFuture<'a, SorterResult<Bytes>> {
        Box::pin(async move { Ok(self.reader.read_at(offset, len).await?) })
    }
}

struct HdfsRemoteWriter {
    client: HdfsClient,
    path: String,
    writer: Option<HdfsFileWriter>,
    finished: bool,
}

impl SorterRemoteWriter for HdfsRemoteWriter {
    fn write_chunk<'a>(&'a mut self, data: Bytes) -> BoxFuture<'a, SorterResult<()>> {
        Box::pin(async move {
            if data.is_empty() {
                return Ok(());
            }
            let writer = self.writer.as_mut().ok_or_else(|| {
                SorterError::InvalidState(format!(
                    "HDFS sorted writer for '{}' is closed",
                    self.path
                ))
            })?;
            writer.write(data).await?;
            Ok(())
        })
    }

    fn finish<'a>(&'a mut self) -> BoxFuture<'a, SorterResult<()>> {
        Box::pin(async move {
            if self.finished {
                return Ok(());
            }
            if let Some(mut writer) = self.writer.take() {
                writer.close().await?;
            }
            self.finished = true;
            Ok(())
        })
    }

    fn abort<'a>(&'a mut self) -> BoxFuture<'a, SorterResult<()>> {
        Box::pin(async move {
            if let Some(mut writer) = self.writer.take() {
                let _ = writer.close().await;
            }
            let _ = self.client.delete(&self.path, false).await;
            self.finished = true;
            Ok(())
        })
    }
}

/// [`SorterRemoteFs`] adapter backed by [`HdfsClient`] (`hdfs-native`).
#[derive(Clone, Debug)]
pub struct HdfsRemoteFs {
    client: HdfsClient,
}

impl HdfsRemoteFs {
    /// Wraps an [`HdfsClient`] for use by [`PartitionFilesSorter`].
    pub fn new(client: HdfsClient) -> Self {
        Self { client }
    }

    /// Returns the underlying [`HdfsClient`].
    pub fn client(&self) -> &HdfsClient {
        &self.client
    }
}

impl SorterRemoteFs for HdfsRemoteFs {
    fn read_all<'a>(&'a self, path: &'a str) -> BoxFuture<'a, SorterResult<Bytes>> {
        Box::pin(async move { Ok(self.client.read_all(path).await?) })
    }

    fn read_range<'a>(
        &'a self,
        path: &'a str,
        offset: u64,
        len: usize,
    ) -> BoxFuture<'a, SorterResult<Bytes>> {
        Box::pin(async move { Ok(self.client.read_at(path, offset, len).await?) })
    }

    fn open_reader<'a>(
        &'a self,
        path: &'a str,
    ) -> BoxFuture<'a, SorterResult<Box<dyn SorterRemoteReader>>> {
        Box::pin(async move {
            let reader = self.client.open_reader(path).await?;
            Ok(Box::new(HdfsRemoteReader { reader }) as Box<dyn SorterRemoteReader>)
        })
    }

    fn file_len<'a>(&'a self, path: &'a str) -> BoxFuture<'a, SorterResult<u64>> {
        Box::pin(async move {
            let status = self.client.get_file_status(path).await?;
            Ok(status.length)
        })
    }

    fn write_file<'a>(&'a self, path: &'a str, data: Bytes) -> BoxFuture<'a, SorterResult<()>> {
        Box::pin(async move {
            self.client.write_file(path, data, true).await?;
            Ok(())
        })
    }

    fn create_writer<'a>(
        &'a self,
        path: &'a str,
    ) -> BoxFuture<'a, SorterResult<Box<dyn SorterRemoteWriter>>> {
        let path_owned = path.to_string();
        Box::pin(async move {
            let writer = self
                .client
                .create(
                    &path_owned,
                    HdfsWriteOptions::new().overwrite(true).create_parent(true),
                )
                .await?;
            Ok(Box::new(HdfsRemoteWriter {
                client: self.client.clone(),
                path: path_owned,
                writer: Some(writer),
                finished: false,
            }) as Box<dyn SorterRemoteWriter>)
        })
    }

    fn delete<'a>(&'a self, path: &'a str) -> BoxFuture<'a, SorterResult<bool>> {
        Box::pin(async move { Ok(self.client.delete(path, false).await?) })
    }

    fn exists<'a>(&'a self, path: &'a str) -> BoxFuture<'a, SorterResult<bool>> {
        Box::pin(async move { Ok(self.client.exists(path).await?) })
    }

    fn clone_box(&self) -> Arc<dyn SorterRemoteFs> {
        Arc::new(self.clone())
    }
}

// --- S3 adapter ---

struct S3RemoteWriter {
    client: S3Client,
    path: String,
    part_size: usize,
    buffer: BytesMut,
    multipart: Option<S3MultipartUploadHandler>,
    next_part_number: i32,
    finished: bool,
}

impl S3RemoteWriter {
    async fn flush_full_parts(&mut self) -> SorterResult<()> {
        while self.buffer.len() >= self.part_size {
            if self.multipart.is_none() {
                let handler = self.client.new_multipart_upload_handler(&self.path)?;
                handler.start_upload().await?;
                self.multipart = Some(handler);
            }
            let chunk = self.buffer.split_to(self.part_size).freeze();
            let part_number = self.next_part_number;
            self.next_part_number = self
                .next_part_number
                .checked_add(1)
                .ok_or_else(|| SorterError::InvalidState("S3 part number overflow".to_string()))?;
            if let Some(handler) = self.multipart.as_ref() {
                handler.put_part(chunk, part_number, false).await?;
            }
        }
        Ok(())
    }
}

impl SorterRemoteWriter for S3RemoteWriter {
    fn write_chunk<'a>(&'a mut self, data: Bytes) -> BoxFuture<'a, SorterResult<()>> {
        Box::pin(async move {
            if self.finished {
                return Err(SorterError::InvalidState(format!(
                    "S3 sorted writer for '{}' is already finished",
                    self.path
                )));
            }
            if data.is_empty() {
                return Ok(());
            }
            self.buffer.extend_from_slice(&data);
            if self.buffer.len() >= self.part_size {
                self.flush_full_parts().await?;
            }
            Ok(())
        })
    }

    fn finish<'a>(&'a mut self) -> BoxFuture<'a, SorterResult<()>> {
        Box::pin(async move {
            if self.finished {
                return Ok(());
            }
            if let Some(handler) = self.multipart.take() {
                if !self.buffer.is_empty() {
                    let tail = self.buffer.split().freeze();
                    let part_number = self.next_part_number;
                    self.next_part_number = self.next_part_number.saturating_add(1);
                    if let Err(err) = handler.put_part(tail, part_number, true).await {
                        let _ = handler.abort().await;
                        handler.close();
                        self.finished = true;
                        return Err(err.into());
                    }
                }
                let complete_res = handler.complete().await;
                if complete_res.is_err() {
                    let _ = handler.abort().await;
                }
                handler.close();
                self.finished = true;
                complete_res?;
            } else {
                // Small object (< part_size): upload atomically via single PutObject.
                let data = self.buffer.split().freeze();
                self.client.put_object(&self.path, data).await?;
                self.finished = true;
            }
            Ok(())
        })
    }

    fn abort<'a>(&'a mut self) -> BoxFuture<'a, SorterResult<()>> {
        Box::pin(async move {
            self.buffer.clear();
            if let Some(handler) = self.multipart.take() {
                let _ = handler.abort().await;
                handler.close();
            }
            self.finished = true;
            Ok(())
        })
    }
}

/// [`SorterRemoteFs`] adapter backed by [`S3Client`].
///
/// Uses single `PutObject` for `.index` files and small `.sorted` files (`< part_size`), and
/// streams larger `.sorted` files via [`S3MultipartUploadHandler`] (automatically aborting
/// incomplete multipart uploads on error).
#[derive(Clone, Debug)]
pub struct S3RemoteFs {
    client: S3Client,
    part_size: usize,
}

impl S3RemoteFs {
    /// Wraps an [`S3Client`] with the standard 5 MiB S3 multipart threshold.
    pub fn new(client: S3Client) -> Self {
        Self {
            client,
            part_size: DEFAULT_S3_MULTIPART_PART_SIZE,
        }
    }

    /// Wraps an [`S3Client`] with a custom multipart part threshold (minimum 1 byte).
    pub fn with_part_size(client: S3Client, part_size: usize) -> Self {
        Self {
            client,
            part_size: part_size.max(1),
        }
    }

    /// Returns the underlying [`S3Client`].
    pub fn client(&self) -> &S3Client {
        &self.client
    }
}

impl SorterRemoteFs for S3RemoteFs {
    fn read_all<'a>(&'a self, path: &'a str) -> BoxFuture<'a, SorterResult<Bytes>> {
        Box::pin(async move { Ok(self.client.get_object(path).await?) })
    }

    fn read_range<'a>(
        &'a self,
        path: &'a str,
        offset: u64,
        len: usize,
    ) -> BoxFuture<'a, SorterResult<Bytes>> {
        Box::pin(async move {
            Ok(self
                .client
                .get_object_range(path, offset, len as u64)
                .await?)
        })
    }

    fn file_len<'a>(&'a self, path: &'a str) -> BoxFuture<'a, SorterResult<u64>> {
        Box::pin(async move {
            let meta = self.client.head_object(path).await?;
            Ok(meta.size)
        })
    }

    fn write_file<'a>(&'a self, path: &'a str, data: Bytes) -> BoxFuture<'a, SorterResult<()>> {
        Box::pin(async move {
            self.client.put_object(path, data).await?;
            Ok(())
        })
    }

    fn create_writer<'a>(
        &'a self,
        path: &'a str,
    ) -> BoxFuture<'a, SorterResult<Box<dyn SorterRemoteWriter>>> {
        let path_owned = path.to_string();
        let client = self.client.clone();
        let part_size = self.part_size;
        Box::pin(async move {
            Ok(Box::new(S3RemoteWriter {
                client,
                path: path_owned,
                part_size,
                buffer: BytesMut::with_capacity(part_size.min(DEFAULT_LOCAL_TRANSFER_BUFFER_SIZE)),
                multipart: None,
                next_part_number: 1,
                finished: false,
            }) as Box<dyn SorterRemoteWriter>)
        })
    }

    fn delete<'a>(&'a self, path: &'a str) -> BoxFuture<'a, SorterResult<bool>> {
        Box::pin(async move {
            match self.client.delete_object(path).await {
                Ok(()) => Ok(true),
                Err(RemoteStorageError::NotFound(_)) => Ok(false),
                Err(err) => Err(err.into()),
            }
        })
    }

    fn exists<'a>(&'a self, path: &'a str) -> BoxFuture<'a, SorterResult<bool>> {
        Box::pin(async move { Ok(self.client.exists(path).await?) })
    }

    fn clone_box(&self) -> Arc<dyn SorterRemoteFs> {
        Arc::new(self.clone())
    }
}

/// Thread-safe registry mapping remote [`StorageType`]s (`Hdfs`, `S3`, `Oss`) to [`SorterRemoteFs`]
/// implementations.
#[derive(Clone, Default)]
pub struct RemoteStorageRegistry {
    backends: Arc<RwLock<HashMap<StorageType, Arc<dyn SorterRemoteFs>>>>,
}

impl fmt::Debug for RemoteStorageRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let keys: Vec<StorageType> = self.backends.read().keys().copied().collect();
        f.debug_struct("RemoteStorageRegistry")
            .field("registered_types", &keys)
            .finish()
    }
}

impl RemoteStorageRegistry {
    /// Creates an empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a [`SorterRemoteFs`] backend for `storage_type`.
    pub fn register(&self, storage_type: StorageType, backend: Arc<dyn SorterRemoteFs>) {
        self.backends.write().insert(storage_type, backend);
    }

    /// Registers an [`HdfsClient`] under [`StorageType::Hdfs`].
    pub fn set_hdfs_client(&self, client: HdfsClient) {
        self.register(StorageType::Hdfs, Arc::new(HdfsRemoteFs::new(client)));
    }

    /// Registers an [`S3Client`] under [`StorageType::S3`].
    pub fn set_s3_client(&self, client: S3Client) {
        self.register(StorageType::S3, Arc::new(S3RemoteFs::new(client)));
    }

    /// Removes the backend registered for `storage_type`.
    pub fn remove(&self, storage_type: StorageType) -> Option<Arc<dyn SorterRemoteFs>> {
        self.backends.write().remove(&storage_type)
    }

    /// Looks up the backend for `storage_type`, or returns [`SorterError::UnsupportedStorage`].
    pub fn get(&self, storage_type: StorageType) -> SorterResult<Arc<dyn SorterRemoteFs>> {
        self.backends
            .read()
            .get(&storage_type)
            .cloned()
            .ok_or_else(|| {
                SorterError::UnsupportedStorage(format!(
                    "no remote storage backend registered for {storage_type:?}"
                ))
            })
    }
}

// ---------------------------------------------------------------------------
// Bounded Weight-Aware, Access-Expiring IndexCache
// ---------------------------------------------------------------------------

/// Shared sorted index map (`mapId -> Vec<ShuffleBlockInfo>`).
pub type SortedIndexMap = Arc<BTreeMap<i32, Vec<ShuffleBlockInfo>>>;

struct IndexCacheEntry {
    value: SortedIndexMap,
    weight: usize,
    last_access: Instant,
    seq: u64,
}

struct IndexCacheState {
    entries: HashMap<String, IndexCacheEntry>,
    lru: BTreeMap<u64, String>,
    total_weight: usize,
    next_seq: u64,
}

impl IndexCacheState {
    fn new() -> Self {
        Self {
            entries: HashMap::new(),
            lru: BTreeMap::new(),
            total_weight: 0,
            next_seq: 0,
        }
    }

    fn next_sequence(&mut self) -> u64 {
        let seq = self.next_seq;
        self.next_seq = self.next_seq.wrapping_add(1);
        seq
    }

    fn remove_key(&mut self, key: &str) -> bool {
        if let Some(entry) = self.entries.remove(key) {
            self.lru.remove(&entry.seq);
            self.total_weight = self.total_weight.saturating_sub(entry.weight);
            true
        } else {
            false
        }
    }

    fn prune_expired(&mut self, now: Instant, expire_after_access: Duration) {
        if expire_after_access.is_zero() {
            return;
        }
        while let Some((&oldest_seq, oldest_key)) = self.lru.iter().next() {
            let is_expired = self.entries.get(oldest_key).is_none_or(|entry| {
                now.saturating_duration_since(entry.last_access) >= expire_after_access
            });
            if !is_expired {
                break;
            }
            if let Some(key) = self.lru.remove(&oldest_seq) {
                if let Some(entry) = self.entries.remove(&key) {
                    self.total_weight = self.total_weight.saturating_sub(entry.weight);
                }
            }
        }
    }

    fn evict_to_max_weight(&mut self, max_weight: usize) {
        while self.total_weight > max_weight {
            let Some((&oldest_seq, _)) = self.lru.iter().next() else {
                break;
            };
            if let Some(key) = self.lru.remove(&oldest_seq) {
                if let Some(entry) = self.entries.remove(&key) {
                    self.total_weight = self.total_weight.saturating_sub(entry.weight);
                }
            }
        }
    }
}

/// Bounded LRU + `expire_after_access` + weight-limited cache for parsed `.index` maps.
///
/// Mirrors the Guava `Cache<String, Map<Integer, List<ShuffleBlockInfo>>>` in
/// `PartitionFilesSorter.java`, where each entry's weight equals its total number of
/// [`ShuffleBlockInfo`] records.
pub struct IndexCache {
    max_weight: usize,
    expire_after_access: Duration,
    state: Mutex<IndexCacheState>,
    hits: AtomicU64,
    misses: AtomicU64,
}

impl fmt::Debug for IndexCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.state.lock();
        f.debug_struct("IndexCache")
            .field("max_weight", &self.max_weight)
            .field("expire_after_access", &self.expire_after_access)
            .field("entries", &state.entries.len())
            .field("total_weight", &state.total_weight)
            .field("hits", &self.hit_count())
            .field("misses", &self.miss_count())
            .finish()
    }
}

impl IndexCache {
    /// Creates a new [`IndexCache`] with the given `max_weight` and access TTL.
    pub fn new(max_weight: usize, expire_after_access: Duration) -> Self {
        Self {
            max_weight,
            expire_after_access,
            state: Mutex::new(IndexCacheState::new()),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }
    }

    /// Computes the Guava-compatible weight of an index map (total `ShuffleBlockInfo` count).
    #[inline]
    pub fn entry_weight(map: &BTreeMap<i32, Vec<ShuffleBlockInfo>>) -> usize {
        map.values().map(Vec::len).sum()
    }

    /// Looks up `key`, refreshing its access timestamp on hit and recording hit/miss stats.
    pub fn get(&self, key: &str) -> Option<SortedIndexMap> {
        let now = Instant::now();
        let mut state = self.state.lock();
        state.prune_expired(now, self.expire_after_access);

        let expired = state.entries.get(key).is_some_and(|entry| {
            !self.expire_after_access.is_zero()
                && now.saturating_duration_since(entry.last_access) >= self.expire_after_access
        });
        if expired {
            state.remove_key(key);
        }

        let new_seq = state.next_sequence();
        if let Some(entry) = state.entries.get_mut(key) {
            let old_seq = entry.seq;
            entry.seq = new_seq;
            entry.last_access = now;
            let value = Arc::clone(&entry.value);
            state.lru.remove(&old_seq);
            state.lru.insert(new_seq, key.to_string());
            drop(state);
            self.hits.fetch_add(1, Ordering::Relaxed);
            Some(value)
        } else {
            drop(state);
            self.misses.fetch_add(1, Ordering::Relaxed);
            None
        }
    }

    /// Inserts or replaces `key -> value`, enforcing both access TTL and `max_weight`.
    pub fn insert(&self, key: String, value: SortedIndexMap) {
        let now = Instant::now();
        let weight = Self::entry_weight(&value);
        let mut state = self.state.lock();
        state.prune_expired(now, self.expire_after_access);
        state.remove_key(&key);

        if self.max_weight == 0 || weight > self.max_weight {
            return;
        }

        let seq = state.next_sequence();
        state.lru.insert(seq, key.clone());
        state.entries.insert(
            key,
            IndexCacheEntry {
                value,
                weight,
                last_access: now,
                seq,
            },
        );
        state.total_weight = state.total_weight.saturating_add(weight);
        state.evict_to_max_weight(self.max_weight);
    }

    /// Invalidates a single cached `key`.
    pub fn invalidate(&self, key: &str) {
        let mut state = self.state.lock();
        state.remove_key(key);
    }

    /// Clears all entries from the cache.
    pub fn invalidate_all(&self) {
        let mut state = self.state.lock();
        state.entries.clear();
        state.lru.clear();
        state.total_weight = 0;
    }

    /// Current number of cached entries (before pruning).
    pub fn len(&self) -> usize {
        self.state.lock().entries.len()
    }

    /// Returns `true` if the cache has no entries.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Current aggregate weight across all cached entries.
    pub fn total_weight(&self) -> usize {
        self.state.lock().total_weight
    }

    /// Cumulative cache hits.
    pub fn hit_count(&self) -> u64 {
        self.hits.load(Ordering::Relaxed)
    }

    /// Cumulative cache misses.
    pub fn miss_count(&self) -> u64 {
        self.misses.load(Ordering::Relaxed)
    }

    /// Returns the cache hit rate in `[0.0, 1.0]`, returning `1.0` when no lookups have occurred
    /// (matching Guava `CacheStats.hitRate()`).
    pub fn hit_rate(&self) -> f64 {
        let hits = self.hit_count();
        let misses = self.miss_count();
        let total = hits.saturating_add(misses);
        if total == 0 {
            1.0
        } else {
            (hits as f64) / (total as f64)
        }
    }
}

// ---------------------------------------------------------------------------
// Options & Internal Coordination State
// ---------------------------------------------------------------------------

/// Construction options for [`PartitionFilesSorter::with_options`].
#[derive(Clone, Debug)]
pub struct PartitionFilesSorterOptions {
    /// Optional Tokio runtime handle to drive async scheduler, DFS sorting, and cleaner tasks.
    /// If `None`, uses `tokio::runtime::Handle::try_current()` if available, or spawns an
    /// owned dedicated Tokio runtime.
    pub runtime_handle: Option<Handle>,
    /// Pre-configured remote storage registry (HDFS / S3 / custom).
    pub remote_storage: RemoteStorageRegistry,
    /// Maximum number of queued pending sort tasks.
    pub max_pending_tasks: usize,
    /// Interval between cleaner polls while waiting for active fetch streams to close.
    pub cleaner_poll_interval: Duration,
    /// Whether to auto-register `WorkerSource::SORTER_CACHE_HIT_RATE` and `SORT_TIME` on the
    /// provided metrics source during construction (default `true`, matching Java).
    pub auto_register_metrics: bool,
}

impl Default for PartitionFilesSorterOptions {
    fn default() -> Self {
        Self {
            runtime_handle: None,
            remote_storage: RemoteStorageRegistry::new(),
            max_pending_tasks: DEFAULT_MAX_PENDING_SORT_TASKS,
            cleaner_poll_interval: DEFAULT_CLEANER_POLL_INTERVAL,
            auto_register_metrics: true,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum SortOutcome {
    Pending,
    Completed,
    Failed(String),
    Shutdown,
}

struct InflightSortEntry {
    tx: watch::Sender<SortOutcome>,
    rx: watch::Receiver<SortOutcome>,
}

struct SortRegistry {
    /// `shuffleKey -> Set<fileId>` for completed sorted files.
    sorted: HashMap<String, HashSet<String>>,
    /// `shuffleKey -> Map<fileId, InflightSortEntry>` for queued or running sort tasks.
    sorting: HashMap<String, HashMap<String, InflightSortEntry>>,
}

impl SortRegistry {
    fn new() -> Self {
        Self {
            sorted: HashMap::new(),
            sorting: HashMap::new(),
        }
    }

    fn total_sorting_count(&self) -> usize {
        self.sorting.values().map(HashMap::len).sum()
    }
}

struct FileSortTask {
    origin_file_info: Arc<FileInfo>,
    origin_file_path: String,
    sorted_file_path: String,
    index_file_path: String,
    origin_file_len: u64,
    file_id: String,
    shuffle_key: String,
    storage_type: StorageType,
    is_dfs: bool,
    is_prefetch: bool,
    completion_tx: watch::Sender<SortOutcome>,
}

struct CleanerEntry {
    shuffle_key: String,
    origin_file_info: Arc<FileInfo>,
    origin_file_path: String,
    storage_type: StorageType,
    is_dfs: bool,
}

/// Deferred cleaner that deletes original unsorted partition files once all active unsorted
/// fetch streams referencing them have closed (`is_streams_empty() == true`).
///
/// Mirrors `PartitionFilesCleaner` in `PartitionFilesSorter.java`, avoiding busy-spin loops.
struct PartitionFilesCleaner {
    entries: Mutex<VecDeque<CleanerEntry>>,
    notify: Notify,
    poll_interval: Duration,
    closed: AtomicBool,
}

impl PartitionFilesCleaner {
    fn new(poll_interval: Duration) -> Self {
        Self {
            entries: Mutex::new(VecDeque::new()),
            notify: Notify::new(),
            poll_interval: poll_interval.max(Duration::from_millis(5)),
            closed: AtomicBool::new(false),
        }
    }

    fn add(&self, entry: CleanerEntry) {
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        self.entries.lock().push_back(entry);
        self.notify.notify_one();
    }

    fn cleanup_expired_shuffle_keys(&self, expired_shuffle_keys: &HashSet<String>) {
        let mut queue = self.entries.lock();
        queue.retain(|entry| !expired_shuffle_keys.contains(&entry.shuffle_key));
    }

    fn pending_count(&self) -> usize {
        self.entries.lock().len()
    }

    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.entries.lock().clear();
        self.notify.notify_waiters();
    }

    async fn run_loop(
        self: Arc<Self>,
        shutdown: Arc<AtomicBool>,
        remote_storage: RemoteStorageRegistry,
    ) {
        while !shutdown.load(Ordering::Acquire) && !self.closed.load(Ordering::Acquire) {
            // Drain snapshot of entries ready to be inspected.
            let candidates: Vec<CleanerEntry> = {
                let mut queue = self.entries.lock();
                if queue.is_empty() {
                    Vec::new()
                } else {
                    queue.drain(..).collect()
                }
            };

            if candidates.is_empty() {
                tokio::select! {
                    _ = self.notify.notified() => {}
                    _ = tokio::time::sleep(self.poll_interval) => {}
                }
                continue;
            }

            let mut still_active = Vec::new();
            for entry in candidates {
                if shutdown.load(Ordering::Acquire) || self.closed.load(Ordering::Acquire) {
                    return;
                }
                match entry.origin_file_info.is_streams_empty() {
                    Ok(true) => {
                        debug!(
                            shuffle_key = %entry.shuffle_key,
                            origin_path = %entry.origin_file_path,
                            "Deleting original unsorted file after sort completion"
                        );
                        if let Err(err) = delete_origin_file(
                            &entry.origin_file_path,
                            entry.storage_type,
                            entry.is_dfs,
                            &remote_storage,
                        )
                        .await
                        {
                            error!(
                                shuffle_key = %entry.shuffle_key,
                                origin_path = %entry.origin_file_path,
                                error = %err,
                                "Failed to delete original unsorted file"
                            );
                        }
                    }
                    Ok(false) => {
                        still_active.push(entry);
                    }
                    Err(err) => {
                        warn!(
                            shuffle_key = %entry.shuffle_key,
                            origin_path = %entry.origin_file_path,
                            error = %err,
                            "Skipping origin file cleanup because streams state could not be read"
                        );
                    }
                }
            }

            if !still_active.is_empty() && !self.closed.load(Ordering::Acquire) {
                {
                    let mut queue = self.entries.lock();
                    for entry in still_active.into_iter().rev() {
                        queue.push_front(entry);
                    }
                }
                tokio::select! {
                    _ = self.notify.notified() => {}
                    _ = tokio::time::sleep(self.poll_interval) => {}
                }
            }
        }
    }
}

async fn delete_origin_file(
    origin_file_path: &str,
    storage_type: StorageType,
    is_dfs: bool,
    remote_storage: &RemoteStorageRegistry,
) -> SorterResult<()> {
    if is_dfs {
        let fs = remote_storage.get(storage_type)?;
        let deleted = fs.delete(origin_file_path).await?;
        if !deleted {
            warn!(
                origin_path = %origin_file_path,
                "Clean origin DFS file returned false"
            );
        }
    } else {
        let path = origin_file_path.to_string();
        let res = tokio::task::spawn_blocking(move || fs::remove_file(&path))
            .await
            .map_err(|err| SorterError::InvalidState(format!("cleaner task join error: {err}")))?;
        match res {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                debug!(
                    origin_path = %origin_file_path,
                    "Origin local file already removed before cleaner ran"
                );
            }
            Err(err) => return Err(SorterError::Io(err)),
        }
    }
    Ok(())
}

/// RAII guard guaranteeing `MemoryManager::release_sort_memory` runs even on early return/cancel.
struct SortMemoryGuard {
    memory_manager: Arc<MemoryManager>,
    bytes: i64,
    active: bool,
}

impl SortMemoryGuard {
    fn reserve(memory_manager: Arc<MemoryManager>, bytes: i64) -> Self {
        memory_manager.reserve_sort_memory(bytes);
        Self {
            memory_manager,
            bytes,
            active: true,
        }
    }

    fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for SortMemoryGuard {
    fn drop(&mut self) {
        if self.active {
            self.memory_manager.release_sort_memory(self.bytes);
            self.active = false;
        }
    }
}

/// RAII guard for active sort task tracking (used for graceful shutdown draining).
struct ActiveTaskGuard {
    active_count: Arc<AtomicUsize>,
    drain_mu: Arc<Mutex<()>>,
    drain_cv: Arc<Condvar>,
}

impl ActiveTaskGuard {
    fn enter(
        active_count: Arc<AtomicUsize>,
        drain_mu: Arc<Mutex<()>>,
        drain_cv: Arc<Condvar>,
    ) -> Self {
        active_count.fetch_add(1, Ordering::AcqRel);
        Self {
            active_count,
            drain_mu,
            drain_cv,
        }
    }
}

impl Drop for ActiveTaskGuard {
    fn drop(&mut self) {
        let prev = self.active_count.fetch_sub(1, Ordering::AcqRel);
        if prev == 1 {
            let _guard = self.drain_mu.lock();
            self.drain_cv.notify_all();
        }
    }
}

/// RAII guard ensuring `WorkerSource::SORT_TIME` timer is always stopped on scope exit.
struct SortTimerGuard {
    source: Option<MetadataMetricsSource>,
    file_id: String,
}

impl SortTimerGuard {
    fn start(source: Option<MetadataMetricsSource>, file_id: String) -> Self {
        if let Some(src) = source.as_ref() {
            src.as_abstract().start_timer_with_labels(
                WorkerSource::SORT_TIME,
                &file_id,
                &Labels::new(),
            );
        }
        Self { source, file_id }
    }
}

impl Drop for SortTimerGuard {
    fn drop(&mut self) {
        if let Some(src) = self.source.as_ref() {
            src.as_abstract().stop_timer_with_labels(
                WorkerSource::SORT_TIME,
                &self.file_id,
                &Labels::new(),
            );
        }
    }
}

struct BackgroundHandles {
    scheduler: Option<JoinHandle<()>>,
    cleaner: Option<JoinHandle<()>>,
    worker_tasks: Vec<JoinHandle<()>>,
}

// ---------------------------------------------------------------------------
// PartitionFilesSorter
// ---------------------------------------------------------------------------

/// Out-of-order multi-mapper reduce partition sorter with sub-range resolution, remote HDFS/S3
/// support, bounded index caching, and `redb` crash-recovery persistence.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.storage.PartitionFilesSorter`.
pub struct PartitionFilesSorter {
    memory_manager: Arc<MemoryManager>,
    source: Option<MetadataMetricsSource>,
    remote_storage: RemoteStorageRegistry,

    // Configuration
    sort_timeout: Duration,
    shuffle_chunk_size: i64,
    compaction_factor: f64,
    prefetch_enabled: bool,
    reserved_memory_per_partition: i64,
    partition_sorter_shutdown_await_time: Duration,
    sort_time_log_threshold_ms: i64,
    sorter_threads: usize,

    // Lock discipline: ALWAYS acquire `db_lock` before `registry` when both are needed.
    db_lock: Mutex<()>,
    registry: Mutex<SortRegistry>,
    sorted_files_db: Mutex<Option<SortedShuffleFilesStore>>,
    sorted_files_db_path: Option<PathBuf>,

    // Bounded index cache & shuffle -> cached file_id tracking
    index_cache: Arc<IndexCache>,
    index_cache_names: Mutex<HashMap<String, HashSet<String>>>,

    // Counters
    pending_sort_tasks: AtomicUsize,
    sorted_file_count: AtomicUsize,
    sorted_files_size: AtomicI64,

    // Async execution & graceful shutdown
    shutdown: Arc<AtomicBool>,
    closed: AtomicBool,
    task_tx: Mutex<Option<mpsc::Sender<FileSortTask>>>,
    concurrency_permits: Arc<Semaphore>,
    active_sort_tasks: Arc<AtomicUsize>,
    drain_mu: Arc<Mutex<()>>,
    drain_cv: Arc<Condvar>,
    cleaner: Arc<PartitionFilesCleaner>,
    bg_handles: Mutex<BackgroundHandles>,
    runtime_handle: Handle,
    owned_runtime: Mutex<Option<Runtime>>,
}

impl fmt::Debug for PartitionFilesSorter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PartitionFilesSorter")
            .field("pending_sort_tasks", &self.get_pending_sort_task_count())
            .field("sorting_count", &self.get_sorting_count())
            .field("sorted_count", &self.get_sorted_count())
            .field("sorted_size", &self.get_sorted_size())
            .field("shutdown", &self.is_shutdown())
            .field("sorted_files_db_path", &self.sorted_files_db_path)
            .finish()
    }
}

impl PartitionFilesSorter {
    /// Creates a new [`PartitionFilesSorter`] using default options.
    ///
    /// When `celeborn.worker.graceful.shutdown.enabled` is `true`, opens the `redb`
    /// `sortedFiles` recovery store under `celeborn.worker.graceful.shutdown.recoverPath`
    /// and reloads previously persisted sorted partition sets.
    pub fn new(
        memory_manager: Arc<MemoryManager>,
        conf: &CelebornConf,
        source: Option<MetadataMetricsSource>,
    ) -> SorterResult<Arc<Self>> {
        Self::with_options(
            memory_manager,
            conf,
            source,
            PartitionFilesSorterOptions::default(),
        )
    }

    /// Creates a new [`PartitionFilesSorter`] with explicit [`PartitionFilesSorterOptions`].
    pub fn with_options(
        memory_manager: Arc<MemoryManager>,
        conf: &CelebornConf,
        source: Option<MetadataMetricsSource>,
        options: PartitionFilesSorterOptions,
    ) -> SorterResult<Arc<Self>> {
        let sort_timeout_ms = conf
            .worker_partition_sorter_sort_partition_timeout()?
            .max(1);
        let shuffle_chunk_size = conf.shuffle_chunk_size()?.max(1);
        let compaction_factor = conf
            .worker_partition_sorter_shuffle_block_compaction_factor()?
            .clamp(0.0, 1.0);
        let prefetch_enabled = conf.worker_partition_sorter_prefetch_enabled()?;
        let reserved_memory_per_partition = conf
            .worker_partition_sorter_reserved_memory_per_partition()?
            .max(0);
        let partition_sorter_shutdown_await_ms = conf
            .worker_graceful_shutdown_partition_sorter_close_await_time_ms()?
            .max(0);
        let sort_time_log_threshold_ms = conf.worker_partition_sorter_sort_time_log_threshold()?;
        let index_cache_max_weight = conf
            .worker_partition_sorter_index_cache_max_weight()?
            .max(0) as usize;
        let index_cache_expire_ms = conf.worker_partition_sorter_index_expire()?.max(0) as u64;
        let sorter_threads = conf.worker_partition_sorter_threads()?.max(1) as usize;
        let graceful_shutdown = conf.worker_graceful_shutdown()?;

        let mut initial_registry = SortRegistry::new();
        let (sorted_files_db, sorted_files_db_path) = if graceful_shutdown {
            let store = SortedShuffleFilesStore::open_from_conf(conf, source.clone())?;
            let db_path = store.db_file().to_path_buf();
            // Keep persisted entries in redb after reload (delete_after_reload = false) so an
            // immediate SIGKILL before graceful shutdown still retains recovered sorted metadata.
            // Expired shuffles are explicitly removed via `cleanup` -> `delete_expired_shuffles`.
            let reloaded = store.reload_sorted_files(false)?;
            for (shuffle_key, files) in reloaded {
                debug!(
                    shuffle_key = %shuffle_key,
                    file_count = files.len(),
                    "Reloaded sorted shuffle files from recovery DB"
                );
                initial_registry.sorted.insert(shuffle_key, files);
            }
            (Some(store), Some(db_path))
        } else {
            (None, None)
        };

        let (runtime_handle, owned_runtime) = if let Some(handle) = options.runtime_handle {
            (handle, None)
        } else if let Ok(handle) = Handle::try_current() {
            (handle, None)
        } else {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(sorter_threads.clamp(1, 8))
                .thread_name("worker-file-sorter")
                .enable_all()
                .build()
                .map_err(SorterError::Io)?;
            let handle = rt.handle().clone();
            (handle, Some(rt))
        };

        let index_cache = Arc::new(IndexCache::new(
            index_cache_max_weight,
            Duration::from_millis(index_cache_expire_ms),
        ));

        if options.auto_register_metrics {
            if let Some(src) = source.as_ref() {
                let abstract_src = src.as_abstract();
                abstract_src.add_timer(WorkerSource::SORT_TIME);
                let weak_cache = Arc::downgrade(&index_cache);
                abstract_src.add_gauge(WorkerSource::SORTER_CACHE_HIT_RATE, move || {
                    weak_cache.upgrade().map_or(1.0_f64, |c| c.hit_rate())
                });
            }
        }

        let max_pending = options.max_pending_tasks.max(1);
        let (task_tx, task_rx) = mpsc::channel(max_pending);
        let cleaner = Arc::new(PartitionFilesCleaner::new(options.cleaner_poll_interval));
        let shutdown = Arc::new(AtomicBool::new(false));

        let sorter = Arc::new(Self {
            memory_manager,
            source,
            remote_storage: options.remote_storage,
            sort_timeout: Duration::from_millis(sort_timeout_ms as u64),
            shuffle_chunk_size,
            compaction_factor,
            prefetch_enabled,
            reserved_memory_per_partition,
            partition_sorter_shutdown_await_time: Duration::from_millis(
                partition_sorter_shutdown_await_ms as u64,
            ),
            sort_time_log_threshold_ms,
            sorter_threads,
            db_lock: Mutex::new(()),
            registry: Mutex::new(initial_registry),
            sorted_files_db: Mutex::new(sorted_files_db),
            sorted_files_db_path,
            index_cache,
            index_cache_names: Mutex::new(HashMap::new()),
            pending_sort_tasks: AtomicUsize::new(0),
            sorted_file_count: AtomicUsize::new(0),
            sorted_files_size: AtomicI64::new(0),
            shutdown: Arc::clone(&shutdown),
            closed: AtomicBool::new(false),
            task_tx: Mutex::new(Some(task_tx)),
            concurrency_permits: Arc::new(Semaphore::new(sorter_threads)),
            active_sort_tasks: Arc::new(AtomicUsize::new(0)),
            drain_mu: Arc::new(Mutex::new(())),
            drain_cv: Arc::new(Condvar::new()),
            cleaner: Arc::clone(&cleaner),
            bg_handles: Mutex::new(BackgroundHandles {
                scheduler: None,
                cleaner: None,
                worker_tasks: Vec::new(),
            }),
            runtime_handle: runtime_handle.clone(),
            owned_runtime: Mutex::new(owned_runtime),
        });

        let weak_sorter = Arc::downgrade(&sorter);
        let scheduler_handle = runtime_handle.spawn(scheduler_loop(weak_sorter, task_rx));
        let cleaner_handle = runtime_handle
            .spawn(cleaner.run_loop(Arc::clone(&shutdown), sorter.remote_storage.clone()));

        {
            let mut handles = sorter.bg_handles.lock();
            handles.scheduler = Some(scheduler_handle);
            handles.cleaner = Some(cleaner_handle);
        }

        Ok(sorter)
    }

    // ---- Metrics Registration & Inspection ----

    /// Registers all Celeborn `WorkerSource` sorter gauges backed by `Weak<PartitionFilesSorter>`.
    pub fn register_metrics(self: &Arc<Self>, source: &AbstractSource) {
        source.add_timer(WorkerSource::SORT_TIME);

        let w = Arc::downgrade(self);
        source.add_gauge(WorkerSource::PENDING_SORT_TASKS, move || {
            w.upgrade()
                .map_or(0_i64, |s| s.get_pending_sort_task_count() as i64)
        });
        let w = Arc::downgrade(self);
        source.add_gauge(WorkerSource::SORTING_FILES, move || {
            w.upgrade().map_or(0_i64, |s| s.get_sorting_count() as i64)
        });
        let w = Arc::downgrade(self);
        source.add_gauge(WorkerSource::SORTED_FILES, move || {
            w.upgrade().map_or(0_i64, |s| s.get_sorted_count() as i64)
        });
        let w = Arc::downgrade(self);
        source.add_gauge(WorkerSource::SORTED_FILE_SIZE, move || {
            w.upgrade().map_or(0_i64, |s| s.get_sorted_size())
        });
        let w = Arc::downgrade(self);
        source.add_gauge(WorkerSource::SORTER_CACHE_HIT_RATE, move || {
            w.upgrade().map_or(1.0_f64, |s| s.index_cache_hit_rate())
        });
    }

    /// Returns the shared [`RemoteStorageRegistry`] for wiring HDFS / S3 backends.
    #[inline]
    pub fn remote_storage(&self) -> &RemoteStorageRegistry {
        &self.remote_storage
    }

    /// Registers a remote filesystem backend for `storage_type`.
    pub fn register_remote_fs(&self, storage_type: StorageType, backend: Arc<dyn SorterRemoteFs>) {
        self.remote_storage.register(storage_type, backend);
    }

    /// Registers an [`HdfsClient`] for HDFS partition sorting and index reads.
    pub fn set_hdfs_client(&self, client: HdfsClient) {
        self.remote_storage.set_hdfs_client(client);
    }

    /// Registers an [`S3Client`] for S3 partition sorting and index reads.
    pub fn set_s3_client(&self, client: S3Client) {
        self.remote_storage.set_s3_client(client);
    }

    /// Number of sort tasks currently waiting in the scheduler queue.
    #[inline]
    pub fn get_pending_sort_task_count(&self) -> usize {
        self.pending_sort_tasks.load(Ordering::Relaxed)
    }

    /// Number of partition files currently queued or actively sorting.
    #[inline]
    pub fn get_sorting_count(&self) -> usize {
        self.registry.lock().total_sorting_count()
    }

    /// Cumulative count of partition files sorted by this instance.
    #[inline]
    pub fn get_sorted_count(&self) -> usize {
        self.sorted_file_count.load(Ordering::Relaxed)
    }

    /// Cumulative byte size of partition files sorted by this instance.
    #[inline]
    pub fn get_sorted_size(&self) -> i64 {
        self.sorted_files_size.load(Ordering::Relaxed)
    }

    /// Current index cache hit rate (`0.0..=1.0`, `1.0` before any lookup).
    #[inline]
    pub fn index_cache_hit_rate(&self) -> f64 {
        self.index_cache.hit_rate()
    }

    /// Returns a reference to the bounded [`IndexCache`].
    #[inline]
    pub fn index_cache(&self) -> &IndexCache {
        &self.index_cache
    }

    /// Returns the path of the `redb` sorted-files recovery DB, if graceful shutdown recovery is enabled.
    #[inline]
    pub fn sorted_files_db_path(&self) -> Option<&Path> {
        self.sorted_files_db_path.as_deref()
    }

    /// Number of completed sort tasks still queued in the deferred origin-file cleaner.
    #[inline]
    pub fn pending_clean_count(&self) -> usize {
        self.cleaner.pending_count()
    }

    /// Configured sorter worker thread concurrency limit.
    #[inline]
    pub fn sorter_threads(&self) -> usize {
        self.sorter_threads
    }

    /// Returns `true` once shutdown has been initiated.
    #[inline]
    pub fn is_shutdown(&self) -> bool {
        self.shutdown.load(Ordering::Acquire)
    }

    // ---- Core Sorting & Sub-Range Resolution API ----

    /// Returns a temporary sorted [`FileInfo`] view covering `[start_map_index, end_map_index)`.
    ///
    /// - For [`FileInfo::Memory`]: synchronously sorts the in-memory [`CompositeBuffer`] (once,
    ///   under `ReduceFileMeta::with_sorted_lock`) and returns a zero-copy sliced [`MemoryFileInfo`].
    /// - For [`FileInfo::Disk`]:
    ///   1. If the sorted file already exists in `sorted_shuffle_files`, immediately resolves
    ///      chunk offsets for `[start_map_index, end_map_index)` from the cached/loaded `.index`.
    ///   2. Otherwise enqueues a bounded async sort task (deduplicating concurrent callers for
    ///      the same `shuffle_key-file_name`), awaits completion up to `sort_timeout`, and
    ///      resolves the requested map range.
    pub async fn get_sorted_file_info(
        &self,
        shuffle_key: &str,
        file_name: &str,
        file_info: Arc<FileInfo>,
        start_map_index: i32,
        end_map_index: i32,
    ) -> SorterResult<FileInfo> {
        match file_info.as_ref() {
            FileInfo::Memory(memory_file_info) => {
                Self::sort_memory_shuffle_file(memory_file_info)?;
                let sliced = memory_file_info
                    .slice_sorted_for_map_range(
                        start_map_index,
                        end_map_index,
                        self.shuffle_chunk_size,
                    )
                    .ok_or_else(|| {
                        SorterError::InvalidState(
                            "memory file sorted buffer/indexes missing after sort".to_string(),
                        )
                    })?;
                Ok(FileInfo::Memory(sliced))
            }
            FileInfo::Disk(disk_file_info) => {
                // Validate that this is a reduce partition before enqueueing.
                let _ = disk_file_info.reduce_file_meta()?;

                let file_id = format!("{shuffle_key}-{file_name}");
                let user_identifier = disk_file_info.user_identifier().clone();
                let origin_path = disk_file_info.file_path().to_string();
                let sorted_file_path = disk_file_info.sorted_path();
                let index_file_path = disk_file_info.index_path();
                let storage_type = disk_file_info.storage_type();
                let origin_file_len_i64 = disk_file_info.file_length();
                if origin_file_len_i64 < 0 {
                    return Err(SorterError::InvalidState(format!(
                        "negative origin file length {origin_file_len_i64} for '{origin_path}'"
                    )));
                }
                let origin_file_len = origin_file_len_i64 as u64;
                let is_dfs = disk_file_info.is_dfs();

                enum SortAction {
                    AlreadySorted,
                    Wait(watch::Receiver<SortOutcome>),
                    Enqueue(FileSortTask, watch::Receiver<SortOutcome>),
                }

                let action = {
                    let mut reg = self.registry.lock();
                    if self.shutdown.load(Ordering::Acquire) {
                        return Err(SorterError::Shutdown("sorter is shutting down".to_string()));
                    }
                    let sorted_set = reg.sorted.entry(shuffle_key.to_string()).or_default();
                    if sorted_set.contains(&file_id) {
                        SortAction::AlreadySorted
                    } else {
                        let sorting_map = reg.sorting.entry(shuffle_key.to_string()).or_default();
                        if let Some(existing) = sorting_map.get(&file_id) {
                            SortAction::Wait(existing.rx.clone())
                        } else {
                            let (tx, rx) = watch::channel(SortOutcome::Pending);
                            sorting_map.insert(
                                file_id.clone(),
                                InflightSortEntry {
                                    tx: tx.clone(),
                                    rx: rx.clone(),
                                },
                            );
                            let task = FileSortTask {
                                origin_file_info: Arc::clone(&file_info),
                                origin_file_path: origin_path.clone(),
                                sorted_file_path: sorted_file_path.clone(),
                                index_file_path: index_file_path.clone(),
                                origin_file_len,
                                file_id: file_id.clone(),
                                shuffle_key: shuffle_key.to_string(),
                                storage_type,
                                is_dfs,
                                is_prefetch: !is_dfs && self.prefetch_enabled,
                                completion_tx: tx,
                            };
                            SortAction::Enqueue(task, rx)
                        }
                    }
                };

                let mut maybe_rx = match action {
                    SortAction::AlreadySorted => None,
                    SortAction::Wait(rx) => Some(rx),
                    SortAction::Enqueue(task, rx) => {
                        debug!(
                            shuffle_key = %shuffle_key,
                            file_name = %file_name,
                            "Adding sorter task to sort queue"
                        );
                        let sender = self.task_tx.lock().clone();
                        match sender {
                            Some(tx) => {
                                self.pending_sort_tasks.fetch_add(1, Ordering::Relaxed);
                                if let Err(send_err) = tx.send(task).await {
                                    self.pending_sort_tasks.fetch_sub(1, Ordering::Relaxed);
                                    let rejected = send_err.0;
                                    self.abort_unstarted_task(
                                        &rejected.shuffle_key,
                                        &rejected.file_id,
                                        SortOutcome::Shutdown,
                                    );
                                    return Err(SorterError::Shutdown(
                                        "sort scheduler queue closed".to_string(),
                                    ));
                                }
                                Some(rx)
                            }
                            None => {
                                self.abort_unstarted_task(
                                    &task.shuffle_key,
                                    &task.file_id,
                                    SortOutcome::Shutdown,
                                );
                                return Err(SorterError::Shutdown(
                                    "sort scheduler is shut down".to_string(),
                                ));
                            }
                        }
                    }
                };

                if let Some(ref mut rx) = maybe_rx {
                    self.await_sort_completion(
                        rx,
                        shuffle_key,
                        &file_id,
                        &origin_path,
                        origin_file_len_i64,
                    )
                    .await?;
                }

                let resolved = self
                    .resolve(
                        shuffle_key,
                        &file_id,
                        user_identifier,
                        &sorted_file_path,
                        &index_file_path,
                        storage_type,
                        start_map_index,
                        end_map_index,
                    )
                    .await?;
                Ok(FileInfo::Disk(resolved))
            }
        }
    }

    /// Synchronous convenience wrapper around [`Self::get_sorted_file_info`] for non-async callers.
    pub fn get_sorted_file_info_blocking(
        &self,
        shuffle_key: &str,
        file_name: &str,
        file_info: Arc<FileInfo>,
        start_map_index: i32,
        end_map_index: i32,
    ) -> SorterResult<FileInfo> {
        self.runtime_handle.block_on(self.get_sorted_file_info(
            shuffle_key,
            file_name,
            file_info,
            start_map_index,
            end_map_index,
        ))
    }

    async fn await_sort_completion(
        &self,
        rx: &mut watch::Receiver<SortOutcome>,
        shuffle_key: &str,
        file_id: &str,
        origin_path: &str,
        origin_file_len: i64,
    ) -> SorterResult<()> {
        let deadline = tokio::time::Instant::now() + self.sort_timeout;
        loop {
            match rx.borrow().clone() {
                SortOutcome::Completed => return Ok(()),
                SortOutcome::Failed(reason) => {
                    return Err(SorterError::SortFailed {
                        shuffle_key: shuffle_key.to_string(),
                        file_path: origin_path.to_string(),
                        reason,
                    });
                }
                SortOutcome::Shutdown => {
                    return Err(SorterError::Shutdown(
                        "sort scheduler thread is interrupted: worker is shutting down".to_string(),
                    ));
                }
                SortOutcome::Pending => {}
            }

            let now = tokio::time::Instant::now();
            if now >= deadline {
                let timeout_ms = self.sort_timeout.as_millis() as i64;
                error!(
                    file_id = %file_id,
                    path = %origin_path,
                    length = origin_file_len,
                    timeout_ms,
                    "Sorting file timed out"
                );
                return Err(SorterError::Timeout {
                    file_id: file_id.to_string(),
                    file_path: origin_path.to_string(),
                    file_length: origin_file_len,
                    timeout_ms,
                });
            }

            match tokio::time::timeout_at(deadline, rx.changed()).await {
                Ok(Ok(())) => continue,
                Ok(Err(_)) => {
                    // Sender dropped without sending final state; re-check registry.
                    let is_sorted = self
                        .registry
                        .lock()
                        .sorted
                        .get(shuffle_key)
                        .is_some_and(|set| set.contains(file_id));
                    if is_sorted {
                        return Ok(());
                    }
                    return Err(SorterError::SortFailed {
                        shuffle_key: shuffle_key.to_string(),
                        file_path: origin_path.to_string(),
                        reason: "sort task exited unexpectedly".to_string(),
                    });
                }
                Err(_) => {
                    let timeout_ms = self.sort_timeout.as_millis() as i64;
                    error!(
                        file_id = %file_id,
                        path = %origin_path,
                        length = origin_file_len,
                        timeout_ms,
                        "Sorting file timed out"
                    );
                    return Err(SorterError::Timeout {
                        file_id: file_id.to_string(),
                        file_path: origin_path.to_string(),
                        file_length: origin_file_len,
                        timeout_ms,
                    });
                }
            }
        }
    }

    /// Sorts an in-memory reduce partition [`MemoryFileInfo`] in-place (idempotently), grouping
    /// batches by ascending `map_id` via their 16-byte native-endian [`ReduceBatchHeader`] and
    /// building zero-copy [`CompositeBuffer`] slices plus `sorted_indexes`.
    ///
    /// Mirrors `PartitionFilesSorter.sortMemoryShuffleFile`.
    pub fn sort_memory_shuffle_file(memory_file_info: &MemoryFileInfo) -> SorterResult<()> {
        let reduce_file_meta = memory_file_info.reduce_file_meta()?;
        reduce_file_meta.with_sorted_lock(|sorted_flag| {
            if sorted_flag.load(Ordering::Acquire) {
                return Ok(());
            }

            let origin_buffer = memory_file_info.buffer().unwrap_or_default();
            let buf_len = origin_buffer.len();
            let mut blocks_map: BTreeMap<i32, Vec<ShuffleBlockInfo>> = BTreeMap::new();
            let mut index: usize = 0;
            let mut header_bytes = [0u8; BATCH_HEADER_SIZE];

            while index < buf_len {
                if !origin_buffer.read_exact_at(index, &mut header_bytes) {
                    return Err(SorterError::UnexpectedEof {
                        file_path: "<memory>".to_string(),
                        position: index as u64,
                        expected: BATCH_HEADER_SIZE as u64,
                    });
                }
                let header = ReduceBatchHeader::decode(&header_bytes).map_err(|err| {
                    SorterError::CorruptBatchHeader {
                        file_path: "<memory>".to_string(),
                        offset: index as u64,
                        detail: err.to_string(),
                    }
                })?;
                let total_len =
                    header
                        .total_batch_len()
                        .map_err(|err| SorterError::CorruptBatchHeader {
                            file_path: "<memory>".to_string(),
                            offset: index as u64,
                            detail: err.to_string(),
                        })?;
                let next_index = index.checked_add(total_len).ok_or_else(|| {
                    SorterError::CorruptBatchHeader {
                        file_path: "<memory>".to_string(),
                        offset: index as u64,
                        detail: "batch end offset overflow".to_string(),
                    }
                })?;
                if next_index > buf_len {
                    return Err(SorterError::UnexpectedEof {
                        file_path: "<memory>".to_string(),
                        position: index as u64,
                        expected: total_len as u64,
                    });
                }
                blocks_map
                    .entry(header.map_id)
                    .or_default()
                    .push(ShuffleBlockInfo::new(index as i64, total_len as i64));
                index = next_index;
            }

            let mut sorted_buffer = CompositeBuffer::new();
            let mut sorted_blocks: BTreeMap<i32, Vec<ShuffleBlockInfo>> = BTreeMap::new();
            let mut sorted_buffer_index: i64 = 0;

            for (map_id, block_infos) in blocks_map {
                let mut sorted_map_blocks = Vec::with_capacity(block_infos.len());
                for block_info in block_infos {
                    let offset = usize::try_from(block_info.offset).map_err(|_| {
                        SorterError::InvalidState(format!(
                            "invalid negative block offset {}",
                            block_info.offset
                        ))
                    })?;
                    let length = usize::try_from(block_info.length).map_err(|_| {
                        SorterError::InvalidState(format!(
                            "invalid negative block length {}",
                            block_info.length
                        ))
                    })?;
                    let slice = origin_buffer.slice(offset, length).ok_or_else(|| {
                        SorterError::UnexpectedEof {
                            file_path: "<memory>".to_string(),
                            position: offset as u64,
                            expected: length as u64,
                        }
                    })?;
                    sorted_buffer.extend_from_composite(&slice);
                    sorted_map_blocks.push(ShuffleBlockInfo::new(
                        sorted_buffer_index,
                        block_info.length,
                    ));
                    sorted_buffer_index = sorted_buffer_index.saturating_add(block_info.length);
                }
                sorted_blocks.insert(map_id, sorted_map_blocks);
            }

            memory_file_info.set_sorted_buffer(sorted_buffer);
            memory_file_info.set_sorted_indexes(sorted_blocks);
            // Set the flag directly while holding `sorted_lock` (do NOT call `set_sorted()`
            // which would re-acquire the same non-reentrant mutex).
            sorted_flag.store(true, Ordering::Release);
            Ok(())
        })
    }

    /// Resolves a sorted `.sorted` + `.index` file pair into a temporary [`DiskFileInfo`] with
    /// chunk offsets covering `[start_map_index, end_map_index)`.
    ///
    /// Mirrors `PartitionFilesSorter.resolve`.
    #[allow(clippy::too_many_arguments)]
    pub async fn resolve(
        &self,
        shuffle_key: &str,
        file_id: &str,
        user_identifier: UserIdentifier,
        sorted_file_path: &str,
        index_file_path: &str,
        storage_type: StorageType,
        start_map_index: i32,
        end_map_index: i32,
    ) -> SorterResult<DiskFileInfo> {
        let resolved_storage_type = if storage_type.is_dfs() {
            storage_type
        } else {
            let inferred = infer_storage_type_from_path(index_file_path);
            if inferred.is_dfs() {
                inferred
            } else {
                storage_type
            }
        };

        let index_map = self
            .load_or_cache_index(shuffle_key, file_id, index_file_path, resolved_storage_type)
            .await?;

        let chunk_offsets = get_chunk_offsets_from_shuffle_block_infos(
            start_map_index,
            end_map_index,
            self.shuffle_chunk_size,
            &index_map,
            false,
        );
        let range_bytes = match (chunk_offsets.first(), chunk_offsets.last()) {
            (Some(&first), Some(&last)) if last >= first => last - first,
            _ => 0,
        };
        let reduce_file_meta =
            ReduceFileMeta::with_offsets_and_chunk_size(chunk_offsets, self.shuffle_chunk_size);
        reduce_file_meta.set_sorted();

        Ok(DiskFileInfo::with_bytes_flushed(
            user_identifier,
            true,
            FileMeta::Reduce(reduce_file_meta),
            sorted_file_path,
            Some(resolved_storage_type),
            range_bytes,
        ))
    }

    /// Synchronous convenience wrapper around [`Self::resolve`].
    #[allow(clippy::too_many_arguments)]
    pub fn resolve_blocking(
        &self,
        shuffle_key: &str,
        file_id: &str,
        user_identifier: UserIdentifier,
        sorted_file_path: &str,
        index_file_path: &str,
        storage_type: StorageType,
        start_map_index: i32,
        end_map_index: i32,
    ) -> SorterResult<DiskFileInfo> {
        self.runtime_handle.block_on(self.resolve(
            shuffle_key,
            file_id,
            user_identifier,
            sorted_file_path,
            index_file_path,
            storage_type,
            start_map_index,
            end_map_index,
        ))
    }

    async fn load_or_cache_index(
        &self,
        shuffle_key: &str,
        file_id: &str,
        index_file_path: &str,
        storage_type: StorageType,
    ) -> SorterResult<SortedIndexMap> {
        if let Some(cached) = self.index_cache.get(file_id) {
            return Ok(cached);
        }

        let raw_bytes = if storage_type.is_dfs() {
            let fs = self.remote_storage.get(storage_type)?;
            fs.read_all(index_file_path).await?
        } else {
            let path = index_file_path.to_string();
            let bytes = tokio::task::spawn_blocking(move || read_local_file_fully(&path))
                .await
                .map_err(|err| {
                    SorterError::InvalidState(format!("index reader task join error: {err}"))
                })??;
            Bytes::from(bytes)
        };

        let parsed = Arc::new(parse_shuffle_block_infos(&raw_bytes)?);
        self.index_cache
            .insert(file_id.to_string(), Arc::clone(&parsed));
        self.index_cache_names
            .lock()
            .entry(shuffle_key.to_string())
            .or_default()
            .insert(file_id.to_string());
        Ok(parsed)
    }

    // ---- Shuffle Lifecycle, Recovery DB, and Cleanup ----

    /// Cleans up all in-memory tracking, cached indexes, pending cleaner entries, and `redb`
    /// recovery metadata for `expired_shuffle_keys`.
    ///
    /// Mirrors `PartitionFilesSorter.cleanup` and also purges expired shuffles from `redb`
    /// atomically so they never resurrect after a restart/SIGKILL.
    pub fn cleanup(&self, expired_shuffle_keys: &HashSet<String>) {
        if expired_shuffle_keys.is_empty() {
            return;
        }

        let cancelled_senders = {
            let _db_guard = self.db_lock.lock();
            let mut senders = Vec::new();
            {
                let mut reg = self.registry.lock();
                for expired_key in expired_shuffle_keys {
                    reg.sorted.remove(expired_key);
                    if let Some(inflight) = reg.sorting.remove(expired_key) {
                        for (_, entry) in inflight {
                            senders.push(entry.tx);
                        }
                    }
                }
            }
            if let Some(store) = self.sorted_files_db.lock().as_ref() {
                if let Err(err) = store.delete_expired_shuffles(expired_shuffle_keys) {
                    error!(
                        error = %err,
                        count = expired_shuffle_keys.len(),
                        "Failed to delete expired shuffle keys from sorted files recovery DB"
                    );
                }
            }
            senders
        };

        for tx in cancelled_senders {
            let _ = tx.send(SortOutcome::Failed(
                "shuffle expired during sorting".to_string(),
            ));
        }

        {
            let mut cache_names = self.index_cache_names.lock();
            for expired_key in expired_shuffle_keys {
                if let Some(file_ids) = cache_names.remove(expired_key) {
                    for file_id in file_ids {
                        self.index_cache.invalidate(&file_id);
                    }
                }
            }
        }

        self.cleaner
            .cleanup_expired_shuffle_keys(expired_shuffle_keys);
    }

    /// Removes expired shuffle keys from the deferred origin-file cleaner queue.
    ///
    /// Mirrors `PartitionFilesSorter.cleanupExpiredShuffleKey` (called by `FetchHandler`).
    pub fn cleanup_expired_shuffle_key(&self, expired_shuffle_keys: &HashSet<String>) {
        self.cleaner
            .cleanup_expired_shuffle_keys(expired_shuffle_keys);
    }

    /// Shuts down the sorter according to `exit_kind`.
    ///
    /// - [`CelebornExitKind::WorkerGracefulShutdown`]: stops accepting new tasks, awaits
    ///   in-flight sort tasks up to `partitionSorter.shutdownTimeout`, flushes all sorted file
    ///   sets to `redb`, and closes the DB cleanly while preserving the recovery file.
    /// - Other exit kinds (`ExitImmediately`, `WorkerDecommission`): immediately cancels
    ///   background scheduler/worker/cleaner tasks, closes and deletes the `redb` file, and
    ///   invalidates the index cache.
    pub fn close(&self, exit_kind: CelebornExitKind) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        info!(?exit_kind, "Closing PartitionFilesSorter");
        self.shutdown.store(true, Ordering::Release);

        // Stop accepting new tasks.
        self.task_tx.lock().take();

        if exit_kind == CelebornExitKind::WorkerGracefulShutdown {
            let start = Instant::now();
            self.wait_for_active_tasks(self.partition_sorter_shutdown_await_time);

            // Abort any tasks still running after the await timeout, plus scheduler & cleaner.
            self.abort_background_tasks();
            self.cleaner.close();

            {
                let _db_guard = self.db_lock.lock();
                if let Some(store) = self.sorted_files_db.lock().take() {
                    let snapshot = self.registry.lock().sorted.clone();
                    if let Err(err) = store.save_all_sorted_files(&snapshot, true) {
                        error!(error = %err, "Failed to save sorted shuffle files to recovery DB on graceful shutdown");
                    }
                    if let Err(err) = store.close() {
                        error!(error = %err, "Failed to close sorted shuffle files recovery DB");
                    }
                }
            }

            info!(
                elapsed_ms = start.elapsed().as_millis(),
                "Await partition sorter executor complete"
            );
        } else {
            self.abort_background_tasks();
            self.cleaner.close();

            {
                let _db_guard = self.db_lock.lock();
                if let Some(store) = self.sorted_files_db.lock().take() {
                    if let Err(err) = store.close_and_delete() {
                        error!(error = %err, "Failed to clean sorted shuffle files recovery DB");
                    }
                }
            }
        }

        // Unblock any remaining waiters.
        let remaining_senders: Vec<watch::Sender<SortOutcome>> = {
            let mut reg = self.registry.lock();
            reg.sorting
                .drain()
                .flat_map(|(_, map)| map.into_values().map(|e| e.tx))
                .collect()
        };
        for tx in remaining_senders {
            let _ = tx.send(SortOutcome::Shutdown);
        }

        self.index_cache.invalidate_all();
        self.index_cache_names.lock().clear();

        if let Some(rt) = self.owned_runtime.lock().take() {
            rt.shutdown_background();
        }
    }

    fn wait_for_active_tasks(&self, timeout: Duration) {
        if self.active_sort_tasks.load(Ordering::Acquire) == 0 {
            return;
        }
        let deadline = Instant::now() + timeout;
        let mut guard = self.drain_mu.lock();
        while self.active_sort_tasks.load(Ordering::Acquire) > 0 {
            let now = Instant::now();
            if now >= deadline {
                warn!(
                    remaining_tasks = self.active_sort_tasks.load(Ordering::Relaxed),
                    "Timed out awaiting active sort tasks during graceful shutdown"
                );
                break;
            }
            let _ = self.drain_cv.wait_until(&mut guard, deadline);
        }
    }

    fn abort_background_tasks(&self) {
        let mut handles = self.bg_handles.lock();
        if let Some(h) = handles.scheduler.take() {
            h.abort();
        }
        if let Some(h) = handles.cleaner.take() {
            h.abort();
        }
        for h in handles.worker_tasks.drain(..) {
            h.abort();
        }
    }

    /// Persists all in-memory sorted file sets to the `redb` recovery store atomically.
    ///
    /// Mirrors `PartitionFilesSorter.updateSortedShuffleFilesInDB`.
    pub fn update_sorted_shuffle_files_in_db(&self) -> SorterResult<()> {
        let _db_guard = self.db_lock.lock();
        let db_guard = self.sorted_files_db.lock();
        let Some(store) = db_guard.as_ref() else {
            return Ok(());
        };
        let snapshot = self.registry.lock().sorted.clone();
        store.save_all_sorted_files(&snapshot, true)?;
        Ok(())
    }

    /// Ensures an empty sorted-files entry exists for `shuffle_key` (mirrors Java `@VisibleForTesting`).
    pub fn init_sorted_shuffle_files(&self, shuffle_key: &str) {
        self.registry
            .lock()
            .sorted
            .entry(shuffle_key.to_string())
            .or_default();
    }

    /// Records `file_id` as sorted under `shuffle_key`, updates counters, and persists to `redb`
    /// if crash recovery is enabled.
    ///
    /// Mirrors `PartitionFilesSorter.updateSortedShuffleFiles`.
    pub fn update_sorted_shuffle_files(&self, shuffle_key: &str, file_id: &str, file_length: i64) {
        {
            let _db_guard = self.db_lock.lock();
            let updated_set = {
                let mut reg = self.registry.lock();
                if let Some(files) = reg.sorted.get_mut(shuffle_key) {
                    files.insert(file_id.to_string());
                    Some(files.clone())
                } else {
                    None
                }
            };

            if let Some(files) = updated_set {
                if let Some(store) = self.sorted_files_db.lock().as_ref() {
                    if let Err(err) = store.save_sorted_files(shuffle_key, &files, None) {
                        error!(
                            shuffle_key = %shuffle_key,
                            file_id = %file_id,
                            error = %err,
                            "Failed to persist sorted shuffle file to recovery DB"
                        );
                    }
                }
            }
        }
        self.sorted_file_count.fetch_add(1, Ordering::Relaxed);
        self.sorted_files_size
            .fetch_add(file_length, Ordering::Relaxed);
    }

    /// Removes `expired_shuffle_key` from `sorted_shuffle_files` and the `redb` recovery store.
    ///
    /// Mirrors `PartitionFilesSorter.deleteSortedShuffleFiles`.
    pub fn delete_sorted_shuffle_files(&self, expired_shuffle_key: &str) {
        let _db_guard = self.db_lock.lock();
        self.registry.lock().sorted.remove(expired_shuffle_key);
        if let Some(store) = self.sorted_files_db.lock().as_ref() {
            if let Err(err) = store.delete_shuffle(expired_shuffle_key) {
                error!(
                    shuffle_key = %expired_shuffle_key,
                    error = %err,
                    "Failed to delete shuffle key from sorted files recovery DB"
                );
            }
        }
    }

    /// Returns a snapshot of the sorted file IDs recorded for `shuffle_key`, if any.
    ///
    /// Mirrors `PartitionFilesSorter.getSortedShuffleFiles`.
    pub fn get_sorted_shuffle_files(&self, shuffle_key: &str) -> Option<HashSet<String>> {
        self.registry.lock().sorted.get(shuffle_key).cloned()
    }

    // ---- Internal Task Execution Helpers ----

    fn abort_unstarted_task(&self, shuffle_key: &str, file_id: &str, outcome: SortOutcome) {
        let entry = {
            let mut reg = self.registry.lock();
            let removed = reg
                .sorting
                .get_mut(shuffle_key)
                .and_then(|map| map.remove(file_id));
            if reg.sorting.get(shuffle_key).is_some_and(HashMap::is_empty) {
                reg.sorting.remove(shuffle_key);
            }
            removed
        };
        if let Some(e) = entry {
            let _ = e.tx.send(outcome);
        }
    }

    fn complete_sort_success(&self, task: &FileSortTask) {
        {
            let _db_guard = self.db_lock.lock();
            let updated_set = {
                let mut reg = self.registry.lock();
                if let Some(map) = reg.sorting.get_mut(&task.shuffle_key) {
                    map.remove(&task.file_id);
                    if map.is_empty() {
                        reg.sorting.remove(&task.shuffle_key);
                    }
                }
                if let Some(files) = reg.sorted.get_mut(&task.shuffle_key) {
                    files.insert(task.file_id.clone());
                    Some(files.clone())
                } else {
                    None
                }
            };

            // Persist synchronously under `db_lock` before waking waiters so immediate SIGKILL
            // after `get_sorted_file_info` returns still recovers this sorted file, and an
            // expired shuffle purged by `cleanup` cannot be resurrected.
            if let Some(files) = updated_set {
                if let Some(store) = self.sorted_files_db.lock().as_ref() {
                    if let Err(err) = store.save_sorted_files(&task.shuffle_key, &files, None) {
                        error!(
                            shuffle_key = %task.shuffle_key,
                            file_id = %task.file_id,
                            error = %err,
                            "Failed to persist sorted shuffle file to recovery DB"
                        );
                    }
                }
            }
        }

        self.sorted_file_count.fetch_add(1, Ordering::Relaxed);
        self.sorted_files_size
            .fetch_add(task.origin_file_len as i64, Ordering::Relaxed);

        if let Ok(reduce_meta) = task.origin_file_info.reduce_file_meta() {
            reduce_meta.set_sorted();
        }

        self.cleaner.add(CleanerEntry {
            shuffle_key: task.shuffle_key.clone(),
            origin_file_info: Arc::clone(&task.origin_file_info),
            origin_file_path: task.origin_file_path.clone(),
            storage_type: task.storage_type,
            is_dfs: task.is_dfs,
        });

        let _ = task.completion_tx.send(SortOutcome::Completed);
    }

    fn complete_sort_failure(&self, task: &FileSortTask, reason: String) {
        {
            let mut reg = self.registry.lock();
            if let Some(map) = reg.sorting.get_mut(&task.shuffle_key) {
                map.remove(&task.file_id);
                if map.is_empty() {
                    reg.sorting.remove(&task.shuffle_key);
                }
            }
        }
        let _ = task.completion_tx.send(SortOutcome::Failed(reason));
    }

    async fn execute_sort_task(self: Arc<Self>, task: FileSortTask) {
        let _timer_guard = SortTimerGuard::start(self.source.clone(), task.file_id.clone());
        let start = Instant::now();

        let sort_res = if task.is_dfs {
            self.sort_dfs_file(&task).await
        } else {
            let origin_path = task.origin_file_path.clone();
            let sorted_path = task.sorted_file_path.clone();
            let index_path = task.index_file_path.clone();
            let origin_len = task.origin_file_len;
            let shuffle_chunk_size = self.shuffle_chunk_size;
            let compaction_factor = self.compaction_factor;
            let prefetch = task.is_prefetch;
            let reserved_mem = self.reserved_memory_per_partition;

            tokio::task::spawn_blocking(move || {
                sort_local_file_blocking(
                    &origin_path,
                    &sorted_path,
                    &index_path,
                    origin_len,
                    shuffle_chunk_size,
                    compaction_factor,
                    prefetch,
                    reserved_mem,
                )
            })
            .await
            .map_err(|err| SorterError::InvalidState(format!("sort worker join error: {err}")))
            .and_then(|r| r)
        };

        match sort_res {
            Ok(()) => {
                debug!(
                    shuffle_key = %task.shuffle_key,
                    origin_path = %task.origin_file_path,
                    "Partition file sort completed"
                );
                self.complete_sort_success(&task);
            }
            Err(err) => {
                error!(
                    file_id = %task.file_id,
                    origin_path = %task.origin_file_path,
                    error = %err,
                    "Sorting shuffle file failed"
                );
                // Best-effort cleanup of any partial `.sorted` / `.index` artifacts.
                cleanup_partial_outputs(&task, &self.remote_storage).await;
                self.complete_sort_failure(&task, err.to_string());
            }
        }

        if self.sort_time_log_threshold_ms > 0 {
            let elapsed_ms = start.elapsed().as_millis() as i64;
            if elapsed_ms > self.sort_time_log_threshold_ms {
                info!(
                    elapsed_ms,
                    file_id = %task.file_id,
                    shuffle_key = %task.shuffle_key,
                    origin_path = %task.origin_file_path,
                    origin_file_len = task.origin_file_len,
                    "File sorting exceeded sortTimeLogThreshold"
                );
            }
        }
    }

    async fn sort_dfs_file(&self, task: &FileSortTask) -> SorterResult<()> {
        let fs = self.remote_storage.get(task.storage_type)?;

        // Clean any stale sorted/index outputs before starting.
        if fs.exists(&task.sorted_file_path).await.unwrap_or(false) {
            let _ = fs.delete(&task.sorted_file_path).await;
        }
        if fs.exists(&task.index_file_path).await.unwrap_or(false) {
            let _ = fs.delete(&task.index_file_path).await;
        }

        let mut reader = fs.open_reader(&task.origin_file_path).await?;
        let mut origin_blocks: BTreeMap<i32, Vec<ShuffleBlockInfo>> = BTreeMap::new();
        let mut index: u64 = 0;

        // Pass 1: Scan 16-byte native-endian batch headers without prefetching payloads.
        while index < task.origin_file_len {
            let remaining = task.origin_file_len - index;
            if remaining < BATCH_HEADER_SIZE as u64 {
                return Err(SorterError::UnexpectedEof {
                    file_path: task.origin_file_path.clone(),
                    position: index,
                    expected: BATCH_HEADER_SIZE as u64,
                });
            }
            let header_buf = reader.read_range(index, BATCH_HEADER_SIZE).await?;
            if header_buf.len() < BATCH_HEADER_SIZE {
                return Err(SorterError::UnexpectedEof {
                    file_path: task.origin_file_path.clone(),
                    position: index,
                    expected: BATCH_HEADER_SIZE as u64,
                });
            }
            let header = ReduceBatchHeader::decode(&header_buf).map_err(|err| {
                SorterError::CorruptBatchHeader {
                    file_path: task.origin_file_path.clone(),
                    offset: index,
                    detail: err.to_string(),
                }
            })?;
            let total_len =
                header
                    .total_batch_len()
                    .map_err(|err| SorterError::CorruptBatchHeader {
                        file_path: task.origin_file_path.clone(),
                        offset: index,
                        detail: err.to_string(),
                    })? as u64;
            let next_index =
                index
                    .checked_add(total_len)
                    .ok_or_else(|| SorterError::CorruptBatchHeader {
                        file_path: task.origin_file_path.clone(),
                        offset: index,
                        detail: "batch end offset overflow".to_string(),
                    })?;
            if next_index > task.origin_file_len {
                return Err(SorterError::UnexpectedEof {
                    file_path: task.origin_file_path.clone(),
                    position: index,
                    expected: total_len,
                });
            }

            origin_blocks
                .entry(header.map_id)
                .or_default()
                .push(ShuffleBlockInfo::new(index as i64, total_len as i64));
            index = next_index;
        }

        // Pass 2: Stream sorted blocks in ascending `map_id` order to remote `.sorted` file.
        let mut writer = fs.create_writer(&task.sorted_file_path).await?;
        let compaction_limit = self.compaction_factor * (self.shuffle_chunk_size as f64);
        let mut sorted_block_info_map: BTreeMap<i32, Vec<ShuffleBlockInfo>> = BTreeMap::new();
        let mut file_index: i64 = 0;

        let transfer_result: SorterResult<()> = async {
            for (map_id, blocks) in origin_blocks {
                let mut sorted_blocks: Vec<ShuffleBlockInfo> = Vec::new();
                for block in blocks {
                    let compacted = if let Some(last) = sorted_blocks.last_mut() {
                        if ((last.length + block.length) as f64) <= compaction_limit {
                            last.length += block.length;
                            true
                        } else {
                            false
                        }
                    } else {
                        false
                    };
                    if !compacted {
                        sorted_blocks.push(ShuffleBlockInfo::new(file_index, block.length));
                    }

                    let mut offset = block.offset as u64;
                    let mut left = block.length as u64;
                    while left > 0 {
                        let to_read = (left as usize).min(DEFAULT_REMOTE_TRANSFER_CHUNK_SIZE);
                        let chunk = reader.read_range(offset, to_read).await?;
                        if chunk.is_empty() {
                            return Err(SorterError::UnexpectedEof {
                                file_path: task.origin_file_path.clone(),
                                position: offset,
                                expected: left,
                            });
                        }
                        let read_len = chunk.len() as u64;
                        writer.write_chunk(chunk).await?;
                        offset = offset.saturating_add(read_len);
                        left = left.saturating_sub(read_len);
                    }
                    file_index = file_index.saturating_add(block.length);
                }
                sorted_block_info_map.insert(map_id, sorted_blocks);
            }
            writer.finish().await?;
            Ok(())
        }
        .await;

        if let Err(err) = transfer_result {
            let _ = writer.abort().await;
            return Err(err);
        }

        // Pass 3: Write big-endian `.index` file.
        let index_bytes = encode_shuffle_block_infos(&sorted_block_info_map);
        fs.write_file(&task.index_file_path, Bytes::from(index_bytes))
            .await?;

        Ok(())
    }
}

impl Drop for PartitionFilesSorter {
    fn drop(&mut self) {
        // On drop without explicit `close`, stop background workers cleanly WITHOUT deleting
        // the recovery DB file (so SIGKILL-style restart tests can reopen persisted metadata).
        self.shutdown.store(true, Ordering::Release);
        self.task_tx.lock().take();
        self.cleaner.close();
        self.abort_background_tasks();
        if let Some(store) = self.sorted_files_db.lock().take() {
            let _ = store.close();
        }
        if let Some(rt) = self.owned_runtime.lock().take() {
            rt.shutdown_background();
        }
    }
}

// ---------------------------------------------------------------------------
// Scheduler Loop & Local Blocking Sort Implementation
// ---------------------------------------------------------------------------

async fn scheduler_loop(
    weak_sorter: Weak<PartitionFilesSorter>,
    mut task_rx: mpsc::Receiver<FileSortTask>,
) {
    while let Some(task) = task_rx.recv().await {
        let Some(sorter) = weak_sorter.upgrade() else {
            let _ = task.completion_tx.send(SortOutcome::Shutdown);
            break;
        };
        sorter.pending_sort_tasks.fetch_sub(1, Ordering::Relaxed);

        if sorter.is_shutdown() {
            sorter.abort_unstarted_task(&task.shuffle_key, &task.file_id, SortOutcome::Shutdown);
            continue;
        }

        // Reserve sort memory and enforce MemoryManager backpressure for local prefetching.
        let mem_guard = if task.is_prefetch {
            let guard = SortMemoryGuard::reserve(
                Arc::clone(&sorter.memory_manager),
                sorter.reserved_memory_per_partition,
            );
            while !sorter.memory_manager.sort_memory_ready() {
                if sorter.is_shutdown() {
                    // `guard` drops here, releasing reserved sort memory cleanly.
                    sorter.abort_unstarted_task(
                        &task.shuffle_key,
                        &task.file_id,
                        SortOutcome::Shutdown,
                    );
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Some(guard)
        } else {
            None
        };

        // Bound active sort concurrency to `sorter_threads`.
        let permit = match Arc::clone(&sorter.concurrency_permits)
            .acquire_owned()
            .await
        {
            Ok(p) => p,
            Err(_) => {
                sorter.abort_unstarted_task(
                    &task.shuffle_key,
                    &task.file_id,
                    SortOutcome::Shutdown,
                );
                return;
            }
        };

        if sorter.is_shutdown() {
            sorter.abort_unstarted_task(&task.shuffle_key, &task.file_id, SortOutcome::Shutdown);
            return;
        }

        let active_guard = ActiveTaskGuard::enter(
            Arc::clone(&sorter.active_sort_tasks),
            Arc::clone(&sorter.drain_mu),
            Arc::clone(&sorter.drain_cv),
        );

        let sorter_for_task = Arc::clone(&sorter);
        let handle = sorter.runtime_handle.spawn(async move {
            let _permit = permit;
            let _active_guard = active_guard;
            let _mem_guard = mem_guard;
            sorter_for_task.execute_sort_task(task).await;
        });

        let mut handles = sorter.bg_handles.lock();
        handles.worker_tasks.retain(|h| !h.is_finished());
        handles.worker_tasks.push(handle);
    }
}

#[allow(clippy::too_many_arguments)]
fn sort_local_file_blocking(
    origin_file_path: &str,
    sorted_file_path: &str,
    index_file_path: &str,
    origin_file_len: u64,
    shuffle_chunk_size: i64,
    compaction_factor: f64,
    prefetch_enabled: bool,
    reserved_memory_per_partition: i64,
) -> SorterResult<()> {
    // Delete any stale `.sorted` / `.index` artifacts before creating fresh ones.
    remove_file_if_exists(sorted_file_path)?;
    remove_file_if_exists(index_file_path)?;

    let mut origin_file = FileChannelUtils::open_readable_file(origin_file_path)?;
    let actual_len = origin_file.metadata()?.len();
    if actual_len < origin_file_len {
        return Err(SorterError::UnexpectedEof {
            file_path: origin_file_path.to_string(),
            position: actual_len,
            expected: origin_file_len,
        });
    }

    // Pass 1: Scan 16-byte native-endian batch headers and index blocks by ascending `map_id`.
    let mut origin_blocks: BTreeMap<i32, Vec<ShuffleBlockInfo>> = BTreeMap::new();
    let mut header_buf = [0u8; BATCH_HEADER_SIZE];
    let mut prefetch_buf = if prefetch_enabled {
        let cap = usize::try_from(reserved_memory_per_partition)
            .unwrap_or(MIN_PREFETCH_BUFFER_BYTES)
            .clamp(MIN_PREFETCH_BUFFER_BYTES, MAX_PREFETCH_BUFFER_BYTES);
        Some(vec![0u8; cap])
    } else {
        None
    };

    let mut index: u64 = 0;
    while index < origin_file_len {
        let remaining = origin_file_len - index;
        if remaining < BATCH_HEADER_SIZE as u64 {
            return Err(SorterError::UnexpectedEof {
                file_path: origin_file_path.to_string(),
                position: index,
                expected: BATCH_HEADER_SIZE as u64,
            });
        }
        read_exact_checked(&mut origin_file, &mut header_buf, origin_file_path, index)?;
        let header = ReduceBatchHeader::decode(&header_buf).map_err(|err| {
            SorterError::CorruptBatchHeader {
                file_path: origin_file_path.to_string(),
                offset: index,
                detail: err.to_string(),
            }
        })?;
        let compressed_size = header.compressed_size as u64;
        let total_len = header
            .total_batch_len()
            .map_err(|err| SorterError::CorruptBatchHeader {
                file_path: origin_file_path.to_string(),
                offset: index,
                detail: err.to_string(),
            })? as u64;
        let next_index =
            index
                .checked_add(total_len)
                .ok_or_else(|| SorterError::CorruptBatchHeader {
                    file_path: origin_file_path.to_string(),
                    offset: index,
                    detail: "batch end offset overflow".to_string(),
                })?;
        if next_index > origin_file_len {
            return Err(SorterError::UnexpectedEof {
                file_path: origin_file_path.to_string(),
                position: index,
                expected: total_len,
            });
        }

        origin_blocks
            .entry(header.map_id)
            .or_default()
            .push(ShuffleBlockInfo::new(index as i64, total_len as i64));

        if let Some(buf) = prefetch_buf.as_mut() {
            read_and_discard_checked(
                &mut origin_file,
                buf,
                compressed_size,
                origin_file_path,
                index + BATCH_HEADER_SIZE as u64,
            )?;
        } else {
            origin_file.seek(SeekFrom::Start(next_index))?;
        }
        index = next_index;
    }

    // Pass 2: Write blocks grouped by ascending `map_id` to `.sorted` and compact block infos.
    let sorted_file = FileChannelUtils::create_writable_file(sorted_file_path)?;
    let mut sorted_writer =
        BufWriter::with_capacity(DEFAULT_LOCAL_TRANSFER_BUFFER_SIZE, sorted_file);
    let mut copy_buf = vec![0u8; DEFAULT_LOCAL_TRANSFER_BUFFER_SIZE];

    let compaction_limit = compaction_factor * (shuffle_chunk_size as f64);
    let mut sorted_block_info_map: BTreeMap<i32, Vec<ShuffleBlockInfo>> = BTreeMap::new();
    let mut file_index: i64 = 0;

    for (map_id, blocks) in origin_blocks {
        let mut sorted_blocks: Vec<ShuffleBlockInfo> = Vec::new();
        for block in blocks {
            let compacted = if let Some(last) = sorted_blocks.last_mut() {
                if ((last.length + block.length) as f64) <= compaction_limit {
                    last.length += block.length;
                    true
                } else {
                    false
                }
            } else {
                false
            };
            if !compacted {
                sorted_blocks.push(ShuffleBlockInfo::new(file_index, block.length));
            }

            let offset = block.offset as u64;
            let length = block.length as u64;
            origin_file.seek(SeekFrom::Start(offset))?;
            copy_exact_checked(
                &mut origin_file,
                &mut sorted_writer,
                &mut copy_buf,
                length,
                origin_file_path,
                offset,
            )?;
            file_index = file_index.saturating_add(block.length);
        }
        sorted_block_info_map.insert(map_id, sorted_blocks);
    }

    sorted_writer.flush()?;
    drop(sorted_writer);

    // Pass 3: Write big-endian `.index` file.
    let index_bytes = encode_shuffle_block_infos(&sorted_block_info_map);
    let mut index_file = FileChannelUtils::create_writable_file(index_file_path)?;
    index_file.write_all(&index_bytes)?;
    index_file.flush()?;

    Ok(())
}

async fn cleanup_partial_outputs(task: &FileSortTask, remote_storage: &RemoteStorageRegistry) {
    if task.is_dfs {
        if let Ok(fs) = remote_storage.get(task.storage_type) {
            let _ = fs.delete(&task.sorted_file_path).await;
            let _ = fs.delete(&task.index_file_path).await;
        }
    } else {
        let sorted = task.sorted_file_path.clone();
        let index = task.index_file_path.clone();
        let _ = tokio::task::spawn_blocking(move || {
            let _ = remove_file_if_exists(&sorted);
            let _ = remove_file_if_exists(&index);
        })
        .await;
    }
}

fn remove_file_if_exists(path: &str) -> io::Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err),
    }
}

fn read_local_file_fully(path: &str) -> SorterResult<Vec<u8>> {
    let mut file = FileChannelUtils::open_readable_file(path)?;
    let len = file.metadata()?.len() as usize;
    let mut buf = Vec::with_capacity(len);
    file.read_to_end(&mut buf)?;
    Ok(buf)
}

fn read_exact_checked(
    file: &mut File,
    dst: &mut [u8],
    path: &str,
    start_pos: u64,
) -> SorterResult<()> {
    let mut offset = 0usize;
    while offset < dst.len() {
        let n = file.read(&mut dst[offset..])?;
        if n == 0 {
            return Err(SorterError::UnexpectedEof {
                file_path: path.to_string(),
                position: start_pos + offset as u64,
                expected: dst.len() as u64,
            });
        }
        offset += n;
    }
    Ok(())
}

fn read_and_discard_checked(
    file: &mut File,
    scratch: &mut [u8],
    mut remaining: u64,
    path: &str,
    mut pos: u64,
) -> SorterResult<()> {
    while remaining > 0 {
        let to_read = (remaining as usize).min(scratch.len());
        let n = file.read(&mut scratch[..to_read])?;
        if n == 0 {
            return Err(SorterError::UnexpectedEof {
                file_path: path.to_string(),
                position: pos,
                expected: remaining,
            });
        }
        remaining -= n as u64;
        pos += n as u64;
    }
    Ok(())
}

fn copy_exact_checked<W: Write>(
    src: &mut File,
    dst: &mut W,
    buf: &mut [u8],
    mut remaining: u64,
    path: &str,
    mut pos: u64,
) -> SorterResult<()> {
    while remaining > 0 {
        let to_read = (remaining as usize).min(buf.len());
        let n = src.read(&mut buf[..to_read])?;
        if n == 0 {
            return Err(SorterError::UnexpectedEof {
                file_path: path.to_string(),
                position: pos,
                expected: remaining,
            });
        }
        dst.write_all(&buf[..n])?;
        remaining -= n as u64;
        pos += n as u64;
    }
    Ok(())
}

/// Convenience helper for deriving sorted file path (`<path>.sorted`).
#[inline]
pub fn sorted_file_path(origin_path: &str) -> String {
    get_sorted_file_path(origin_path)
}

/// Convenience helper for deriving index file path (`<path>.index`).
#[inline]
pub fn index_file_path(origin_path: &str) -> String {
    get_index_file_path(origin_path)
}

/// Disarming helper exposed only for compile-time verification of guard ergonomics.
#[allow(dead_code)]
fn _assert_send_sync() {
    fn assert_ss<T: Send + Sync>() {}
    assert_ss::<PartitionFilesSorter>();
    assert_ss::<IndexCache>();
    assert_ss::<RemoteStorageRegistry>();
    assert_ss::<HdfsRemoteFs>();
    assert_ss::<S3RemoteFs>();
    let _ = SortMemoryGuard::disarm;
}

// ---------------------------------------------------------------------------
// Unit Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    use crate::common::utils::S3ClientConfig;
    use crate::metrics::sources::WorkerSource;
    use crate::proto::file_meta::MapFileMeta;
    use tempfile::TempDir;

    use crate::storage::memory::{MemoryManager, MemoryManagerOptions};
    use crate::storage::remote::{S3HttpRequest, S3HttpResponse, S3HttpTransport};

    fn make_batch(map_id: i32, attempt_id: i32, batch_id: i32, payload: &[u8]) -> Vec<u8> {
        let header = ReduceBatchHeader {
            map_id,
            attempt_id,
            batch_id,
            compressed_size: payload.len() as i32,
        };
        let mut out = Vec::with_capacity(BATCH_HEADER_SIZE + payload.len());
        out.extend_from_slice(&header.encode());
        out.extend_from_slice(payload);
        out
    }

    fn decode_all_batches(mut data: &[u8]) -> Vec<(ReduceBatchHeader, Vec<u8>)> {
        let mut out = Vec::new();
        while !data.is_empty() {
            let header = ReduceBatchHeader::decode(&data[..BATCH_HEADER_SIZE])
                .expect("decode reduce batch header");
            let total = header.total_batch_len().expect("total batch len");
            let payload = data[BATCH_HEADER_SIZE..total].to_vec();
            out.push((header, payload));
            data = &data[total..];
        }
        out
    }

    fn read_chunks_from_disk(disk_info: &DiskFileInfo) -> Vec<Vec<u8>> {
        let meta = disk_info.reduce_file_meta().expect("reduce meta");
        let offsets = meta.chunk_offsets();
        let file_bytes = fs::read(disk_info.file_path()).expect("read sorted file");
        let mut chunks = Vec::new();
        for win in offsets.windows(2) {
            let start = win[0] as usize;
            let end = win[1] as usize;
            chunks.push(file_bytes[start..end].to_vec());
        }
        chunks
    }

    fn base_conf(chunk_size: i64) -> CelebornConf {
        let conf = CelebornConf::new();
        conf.set("celeborn.shuffle.chunk.size", chunk_size.to_string())
            .unwrap();
        conf.set("celeborn.worker.graceful.shutdown.enabled", "false")
            .unwrap();
        conf.set("celeborn.worker.sortPartition.threads", "4")
            .unwrap();
        conf.set("celeborn.worker.sortPartition.timeout", "10s")
            .unwrap();
        conf
    }

    fn make_memory_manager(conf: &CelebornConf, max_direct: i64) -> Arc<MemoryManager> {
        MemoryManager::with_options(
            conf,
            MemoryManagerOptions {
                max_direct_memory: Some(max_direct),
                start_background_tasks: false,
                ..MemoryManagerOptions::default()
            },
        )
        .expect("create MemoryManager")
    }

    fn write_origin_disk_file(
        dir: &Path,
        name: &str,
        batches: &[Vec<u8>],
        chunk_size: i64,
    ) -> Arc<FileInfo> {
        let path = dir.join(name);
        let mut file = File::create(&path).expect("create origin file");
        let mut total_len = 0i64;
        for b in batches {
            file.write_all(b).expect("write batch");
            total_len += b.len() as i64;
        }
        file.flush().expect("flush origin");

        let user = UserIdentifier::default();
        let disk = DiskFileInfo::with_bytes_flushed(
            user,
            true,
            FileMeta::Reduce(ReduceFileMeta::new(chunk_size)),
            path.to_string_lossy().to_string(),
            Some(StorageType::Hdd),
            total_len,
        );
        Arc::new(FileInfo::Disk(disk))
    }

    // ---- In-memory mock SorterRemoteFs for HDFS/S3/OSS testing ----

    #[derive(Clone, Default)]
    struct InMemoryRemoteFs {
        files: Arc<RwLock<HashMap<String, Bytes>>>,
        fail_write_after_chunks: Arc<AtomicUsize>,
        aborted_uploads: Arc<AtomicUsize>,
    }

    struct InMemoryRemoteWriter {
        fs: InMemoryRemoteFs,
        path: String,
        buf: BytesMut,
        chunks_written: usize,
    }

    impl SorterRemoteWriter for InMemoryRemoteWriter {
        fn write_chunk<'a>(&'a mut self, data: Bytes) -> BoxFuture<'a, SorterResult<()>> {
            Box::pin(async move {
                self.chunks_written += 1;
                let fail_after = self.fs.fail_write_after_chunks.load(Ordering::Relaxed);
                if fail_after > 0 && self.chunks_written >= fail_after {
                    return Err(SorterError::RemoteStorage(RemoteStorageError::Io(
                        io::Error::other("injected remote write failure"),
                    )));
                }
                self.buf.extend_from_slice(&data);
                Ok(())
            })
        }

        fn finish<'a>(&'a mut self) -> BoxFuture<'a, SorterResult<()>> {
            Box::pin(async move {
                self.fs
                    .files
                    .write()
                    .insert(self.path.clone(), self.buf.split().freeze());
                Ok(())
            })
        }

        fn abort<'a>(&'a mut self) -> BoxFuture<'a, SorterResult<()>> {
            Box::pin(async move {
                self.buf.clear();
                self.fs.aborted_uploads.fetch_add(1, Ordering::Relaxed);
                self.fs.files.write().remove(&self.path);
                Ok(())
            })
        }
    }

    impl SorterRemoteFs for InMemoryRemoteFs {
        fn read_all<'a>(&'a self, path: &'a str) -> BoxFuture<'a, SorterResult<Bytes>> {
            let path = path.to_string();
            Box::pin(async move {
                self.files
                    .read()
                    .get(&path)
                    .cloned()
                    .ok_or_else(|| SorterError::RemoteStorage(RemoteStorageError::NotFound(path)))
            })
        }

        fn read_range<'a>(
            &'a self,
            path: &'a str,
            offset: u64,
            len: usize,
        ) -> BoxFuture<'a, SorterResult<Bytes>> {
            let path = path.to_string();
            Box::pin(async move {
                let data = self.files.read().get(&path).cloned().ok_or_else(|| {
                    SorterError::RemoteStorage(RemoteStorageError::NotFound(path))
                })?;
                let start = (offset as usize).min(data.len());
                let end = start.saturating_add(len).min(data.len());
                Ok(data.slice(start..end))
            })
        }

        fn file_len<'a>(&'a self, path: &'a str) -> BoxFuture<'a, SorterResult<u64>> {
            let path = path.to_string();
            Box::pin(async move {
                self.files
                    .read()
                    .get(&path)
                    .map(|b| b.len() as u64)
                    .ok_or_else(|| SorterError::RemoteStorage(RemoteStorageError::NotFound(path)))
            })
        }

        fn write_file<'a>(&'a self, path: &'a str, data: Bytes) -> BoxFuture<'a, SorterResult<()>> {
            let path = path.to_string();
            Box::pin(async move {
                self.files.write().insert(path, data);
                Ok(())
            })
        }

        fn create_writer<'a>(
            &'a self,
            path: &'a str,
        ) -> BoxFuture<'a, SorterResult<Box<dyn SorterRemoteWriter>>> {
            let path = path.to_string();
            let fs = self.clone();
            Box::pin(async move {
                Ok(Box::new(InMemoryRemoteWriter {
                    fs,
                    path,
                    buf: BytesMut::new(),
                    chunks_written: 0,
                }) as Box<dyn SorterRemoteWriter>)
            })
        }

        fn delete<'a>(&'a self, path: &'a str) -> BoxFuture<'a, SorterResult<bool>> {
            let path = path.to_string();
            Box::pin(async move { Ok(self.files.write().remove(&path).is_some()) })
        }

        fn exists<'a>(&'a self, path: &'a str) -> BoxFuture<'a, SorterResult<bool>> {
            let path = path.to_string();
            Box::pin(async move { Ok(self.files.read().contains_key(&path)) })
        }

        fn clone_box(&self) -> Arc<dyn SorterRemoteFs> {
            Arc::new(self.clone())
        }
    }

    #[tokio::test]
    async fn local_disk_out_of_order_sort_and_multi_chunk_subrange_reads() {
        let dir = TempDir::new().unwrap();
        let conf = base_conf(100);
        // Compaction factor 0.25 -> 25 bytes, so ~60-byte batches stay as distinct blocks.
        conf.set(
            "celeborn.shuffle.sortPartition.block.compactionFactor",
            "0.25",
        )
        .unwrap();
        let mm = make_memory_manager(&conf, 64 * 1024 * 1024);
        let ws = Arc::new(WorkerSource::new(&conf));
        let sorter =
            PartitionFilesSorter::new(Arc::clone(&mm), &conf, Some(Arc::clone(&ws).into()))
                .expect("create sorter");
        sorter.register_metrics(ws.inner());

        // Out-of-order batches with opaque LZ4/ZSTD-like payloads and multiple batches per map.
        let lz4_magic = b"LZ4Block\x01\x02\x03\x04payload-map3-batch0-opaque-bytes-1234567890";
        let zstd_magic = b"ZSTDBlock\x28\xb5\x2f\xfdpayload-map1-batch0-opaque-bytes-abcdef";
        let raw_map1_b1 = b"map1-attempt1-batch1-opaque-data-xyz-01234567890123456";
        let raw_map0 = b"map0-batch0-payload-with-nulls-\x00\xff\xfe-012345678901234567";
        let raw_map2 = b"map2-batch0-payload-0123456789-abcdefghijklmnopqrstuvwxyz";
        let raw_map4 = b"map4-batch0-payload-0123456789-ABCDEFGHIJKLMNOPQRSTUVWXYZ";

        let batches = vec![
            make_batch(3, 0, 0, lz4_magic),
            make_batch(1, 0, 0, zstd_magic),
            make_batch(4, 0, 0, raw_map4),
            make_batch(1, 1, 1, raw_map1_b1),
            make_batch(0, 0, 0, raw_map0),
            make_batch(2, 0, 0, raw_map2),
        ];

        let origin = write_origin_disk_file(dir.path(), "0-0-0", &batches, 100);
        // Sub-range [1, 4) spans map 1 (2 batches), map 2 (1 batch), map 3 (1 batch) -> > 200 bytes -> multiple chunks!
        let resolved = sorter
            .get_sorted_file_info("app1-0", "0-0-0", Arc::clone(&origin), 1, 4)
            .await
            .expect("sort and resolve [1, 4)");

        let disk = resolved.as_disk().expect("disk file info");
        let meta = disk.reduce_file_meta().expect("reduce meta");
        assert!(meta.is_sorted());
        assert!(
            meta.num_chunks() >= 2,
            "expected sub-range [1,4) to span multiple chunks, got offsets {:?}",
            meta.chunk_offsets()
        );

        // Reassemble all chunks for [1, 4) and verify exact batch order and opaque payloads.
        let chunks = read_chunks_from_disk(disk);
        assert_eq!(chunks.len(), meta.num_chunks());
        let combined: Vec<u8> = chunks.into_iter().flatten().collect();
        let decoded = decode_all_batches(&combined);
        assert_eq!(decoded.len(), 4);
        assert_eq!(decoded[0].0.map_id, 1);
        assert_eq!(decoded[0].0.attempt_id, 0);
        assert_eq!(decoded[0].1, zstd_magic);
        assert_eq!(decoded[1].0.map_id, 1);
        assert_eq!(decoded[1].0.attempt_id, 1);
        assert_eq!(decoded[1].1, raw_map1_b1);
        assert_eq!(decoded[2].0.map_id, 2);
        assert_eq!(decoded[2].1, raw_map2);
        assert_eq!(decoded[3].0.map_id, 3);
        assert_eq!(decoded[3].1, lz4_magic);

        // Full range [0, i32::MAX) hits already-sorted path + index cache!
        let full = sorter
            .get_sorted_file_info("app1-0", "0-0-0", Arc::clone(&origin), 0, i32::MAX)
            .await
            .expect("resolve full range");
        let full_disk = full.as_disk().expect("disk file info");
        let full_bytes: Vec<u8> = read_chunks_from_disk(full_disk)
            .into_iter()
            .flatten()
            .collect();
        let full_decoded = decode_all_batches(&full_bytes);
        let map_ids: Vec<i32> = full_decoded.iter().map(|(h, _)| h.map_id).collect();
        assert_eq!(map_ids, vec![0, 1, 1, 2, 3, 4]);

        // Empty sub-range [10, 20) returns 0 chunks cleanly.
        let empty = sorter
            .get_sorted_file_info("app1-0", "0-0-0", Arc::clone(&origin), 10, 20)
            .await
            .expect("resolve empty range");
        assert_eq!(
            empty
                .as_disk()
                .unwrap()
                .reduce_file_meta()
                .unwrap()
                .num_chunks(),
            0
        );

        // Counters, memory release, and WorkerSource metrics checks.
        assert_eq!(sorter.get_sorted_count(), 1);
        assert_eq!(sorter.get_sorting_count(), 0);
        assert_eq!(mm.get_sort_memory_counter(), 0);
        assert!(sorter.index_cache().hit_count() >= 2);
        assert_eq!(sorter.index_cache().miss_count(), 1);
        assert!(sorter.index_cache_hit_rate() > 0.5);
        assert!(ws
            .inner()
            .gauges()
            .iter()
            .any(|g| g.name == WorkerSource::SORTER_CACHE_HIT_RATE));
        assert!(ws
            .inner()
            .gauges()
            .iter()
            .any(|g| g.name == WorkerSource::SORTED_FILES));

        // Cleanup invalidates index cache entries for the expired shuffle.
        let expired: HashSet<String> = ["app1-0".to_string()].into_iter().collect();
        sorter.cleanup(&expired);
        assert!(sorter.index_cache().is_empty());

        sorter.close(CelebornExitKind::ExitImmediately);
    }

    #[tokio::test]
    async fn block_compaction_combines_small_blocks_for_same_mapper() {
        let dir = TempDir::new().unwrap();
        let conf = base_conf(400);
        // 0.25 * 400 = 100 bytes compaction limit.
        conf.set(
            "celeborn.shuffle.sortPartition.block.compactionFactor",
            "0.25",
        )
        .unwrap();
        let mm = make_memory_manager(&conf, 16 * 1024 * 1024);
        let sorter = PartitionFilesSorter::new(mm, &conf, None).unwrap();

        // Each batch is 16 + 14 = 30 bytes.
        // Map 0 has 4 batches (30 * 4 = 120 bytes):
        //   first 3 compact into 90 bytes (<= 100), 4th starts new block of 30 bytes -> 2 blocks!
        // Map 1 has 2 batches (30 * 2 = 60 bytes <= 100) -> 1 compacted block!
        let p = [b'x'; 14];
        let batches = vec![
            make_batch(1, 0, 0, &p),
            make_batch(0, 0, 0, &p),
            make_batch(0, 0, 1, &p),
            make_batch(1, 0, 1, &p),
            make_batch(0, 0, 2, &p),
            make_batch(0, 0, 3, &p),
        ];
        let origin = write_origin_disk_file(dir.path(), "0-0-0", &batches, 400);

        let _ = sorter
            .get_sorted_file_info("app-compact-0", "0-0-0", Arc::clone(&origin), 0, 2)
            .await
            .unwrap();

        let index_bytes = fs::read(origin.as_disk().unwrap().index_path()).unwrap();
        let parsed = parse_shuffle_block_infos(&index_bytes).unwrap();
        assert_eq!(
            parsed[&0],
            vec![ShuffleBlockInfo::new(0, 90), ShuffleBlockInfo::new(90, 30),]
        );
        assert_eq!(parsed[&1], vec![ShuffleBlockInfo::new(120, 60)]);

        sorter.close(CelebornExitKind::ExitImmediately);
    }

    #[tokio::test]
    async fn memory_file_sort_and_multi_chunk_subrange_slicing() {
        let conf = base_conf(80);
        let mm = make_memory_manager(&conf, 16 * 1024 * 1024);
        let sorter = PartitionFilesSorter::new(mm, &conf, None).unwrap();

        let mut composite = CompositeBuffer::new();
        // Split across multiple components to verify cross-component header/payload reading.
        let b2 = make_batch(2, 0, 0, b"map2-data-01234567890123456789012345");
        let b0 = make_batch(0, 0, 0, b"map0-data-abcdefghijklmnopqrstuvwxyz");
        let b1a = make_batch(1, 0, 0, b"map1-batch0-012345678901234567890123");
        let b1b = make_batch(1, 0, 1, b"map1-batch1-987654321098765432109876");
        let mut all = Vec::new();
        all.extend_from_slice(&b2);
        all.extend_from_slice(&b0);
        all.extend_from_slice(&b1a);
        all.extend_from_slice(&b1b);
        // Feed in 11-byte fragments so headers straddle component boundaries!
        for chunk in all.chunks(11) {
            composite.push(Bytes::copy_from_slice(chunk));
        }

        let mem_info = Arc::new(FileInfo::Memory(MemoryFileInfo::with_buffer(
            UserIdentifier::default(),
            true,
            FileMeta::Reduce(ReduceFileMeta::new(80)),
            composite,
        )));

        let sub = sorter
            .get_sorted_file_info("app-mem-0", "0-0-0", Arc::clone(&mem_info), 1, 3)
            .await
            .unwrap();
        let sub_mem = sub.as_memory().expect("memory file info");
        let sub_meta = sub_mem.reduce_file_meta().unwrap();
        assert!(sub_meta.num_chunks() >= 2);
        let buf_bytes = sub_mem.buffer().unwrap().to_bytes();
        let decoded = decode_all_batches(&buf_bytes);
        let ids: Vec<(i32, i32)> = decoded
            .iter()
            .map(|(h, _)| (h.map_id, h.batch_id))
            .collect();
        assert_eq!(ids, vec![(1, 0), (1, 1), (2, 0)]);

        // Second call is idempotent (already marked sorted).
        assert!(mem_info
            .as_memory()
            .unwrap()
            .reduce_file_meta()
            .unwrap()
            .is_sorted());
        let full = sorter
            .get_sorted_file_info("app-mem-0", "0-0-0", Arc::clone(&mem_info), 0, i32::MAX)
            .await
            .unwrap();
        let full_decoded =
            decode_all_batches(&full.as_memory().unwrap().buffer().unwrap().to_bytes());
        assert_eq!(full_decoded.len(), 4);
        assert_eq!(full_decoded[0].0.map_id, 0);

        sorter.close(CelebornExitKind::ExitImmediately);
    }

    #[tokio::test]
    async fn concurrent_requests_deduplicate_single_sort_and_resolve_distinct_ranges() {
        let dir = TempDir::new().unwrap();
        let conf = base_conf(128);
        let mm = make_memory_manager(&conf, 32 * 1024 * 1024);
        let sorter = PartitionFilesSorter::new(mm, &conf, None).unwrap();

        let mut batches = Vec::new();
        for map_id in (0..8).rev() {
            let payload = format!("mapper-{map_id}-payload-data").into_bytes();
            batches.push(make_batch(map_id, 0, 0, &payload));
        }
        let origin = write_origin_disk_file(dir.path(), "1-0-0", &batches, 128);

        let mut handles = Vec::new();
        for start in 0..8 {
            let s = Arc::clone(&sorter);
            let o = Arc::clone(&origin);
            handles.push(tokio::spawn(async move {
                s.get_sorted_file_info("app-conc-0", "1-0-0", o, start, start + 1)
                    .await
            }));
        }

        for (start, handle) in handles.into_iter().enumerate() {
            let resolved = handle.await.unwrap().expect("concurrent sort ok");
            let data: Vec<u8> = read_chunks_from_disk(resolved.as_disk().unwrap())
                .into_iter()
                .flatten()
                .collect();
            let decoded = decode_all_batches(&data);
            assert_eq!(decoded.len(), 1);
            assert_eq!(decoded[0].0.map_id, start as i32);
        }

        // Only ONE sort task actually ran.
        assert_eq!(sorter.get_sorted_count(), 1);
        sorter.close(CelebornExitKind::ExitImmediately);
    }

    #[tokio::test]
    async fn deferred_origin_deletion_waits_for_active_streams_to_close() {
        let dir = TempDir::new().unwrap();
        let conf = base_conf(256);
        let mm = make_memory_manager(&conf, 16 * 1024 * 1024);
        let sorter = PartitionFilesSorter::with_options(
            mm,
            &conf,
            None,
            PartitionFilesSorterOptions {
                cleaner_poll_interval: Duration::from_millis(10),
                ..PartitionFilesSorterOptions::default()
            },
        )
        .unwrap();

        let batches = vec![make_batch(1, 0, 0, b"hello"), make_batch(0, 0, 0, b"world")];
        let origin = write_origin_disk_file(dir.path(), "2-0-0", &batches, 256);
        let origin_path = origin.as_disk().unwrap().file_path().to_string();

        // Register an active unsorted fetch stream before sorting starts.
        assert!(origin.add_stream(42).unwrap());

        let _ = sorter
            .get_sorted_file_info("app-clean-0", "2-0-0", Arc::clone(&origin), 0, 2)
            .await
            .unwrap();

        // New unsorted streams are rejected now that the file is sorted.
        assert!(!origin.add_stream(43).unwrap());

        // Origin file MUST still exist while stream 42 is open.
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert!(Path::new(&origin_path).exists());

        // Close stream 42 -> cleaner deletes original unsorted file while keeping .sorted/.index.
        origin.close_stream(42).unwrap();
        let mut deleted = false;
        for _ in 0..50 {
            if !Path::new(&origin_path).exists() {
                deleted = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert!(deleted, "origin file should be deleted after streams close");
        assert!(Path::new(&origin.as_disk().unwrap().sorted_path()).exists());
        assert!(Path::new(&origin.as_disk().unwrap().index_path()).exists());

        sorter.close(CelebornExitKind::ExitImmediately);
    }

    #[tokio::test]
    async fn sort_memory_backpressure_and_timeout() {
        let dir = TempDir::new().unwrap();
        let conf = base_conf(256);
        // Set max_sort_memory = 0.1 * 10_000 = 1_000 bytes, reserved_per_partition = 1_000 bytes.
        // Because sort_memory_ready checks `sort_memory_counter < max_sort_memory`, reserving 1000
        // makes sort_memory_ready() == false until memory is released!
        conf.set(
            "celeborn.worker.partitionSorter.directMemoryRatioThreshold",
            "0.1",
        )
        .unwrap();
        conf.set(
            "celeborn.worker.sortPartition.reservedMemoryPerPartition",
            "1000b",
        )
        .unwrap();
        conf.set("celeborn.worker.sortPartition.timeout", "150ms")
            .unwrap();

        let mm = make_memory_manager(&conf, 10_000);
        // Pre-occupy 500 bytes of sort memory so reserving another 1000 pushes counter to 1500 >= 1000.
        mm.reserve_sort_memory(500);

        let sorter = PartitionFilesSorter::new(Arc::clone(&mm), &conf, None).unwrap();
        let batches = vec![make_batch(0, 0, 0, b"payload")];
        let origin = write_origin_disk_file(dir.path(), "3-0-0", &batches, 256);

        let err = sorter
            .get_sorted_file_info("app-bp-0", "3-0-0", Arc::clone(&origin), 0, 1)
            .await
            .expect_err("expected sort timeout under sort-memory backpressure");
        assert!(matches!(err, SorterError::Timeout { .. }), "got {err:?}");

        // Release our pre-occupied 500 bytes and also bump threshold / close cleanly:
        // Shutting down while blocked must release the scheduler's reserved 1000 bytes too!
        sorter.close(CelebornExitKind::ExitImmediately);
        mm.release_sort_memory(500);
        // Allow scheduler task abort/cleanup to settle.
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(mm.get_sort_memory_counter(), 0);
    }

    #[tokio::test]
    async fn corrupt_header_fails_cleanly_without_panic_and_cleans_partials() {
        let dir = TempDir::new().unwrap();
        let conf = base_conf(256);
        let mm = make_memory_manager(&conf, 16 * 1024 * 1024);
        let sorter = PartitionFilesSorter::new(mm, &conf, None).unwrap();

        // Header claims compressed_size = 500, but file only has 20 bytes total!
        let mut bad_bytes = Vec::new();
        let bad_header = ReduceBatchHeader {
            map_id: 0,
            attempt_id: 0,
            batch_id: 0,
            compressed_size: 500,
        };
        bad_bytes.extend_from_slice(&bad_header.encode());
        bad_bytes.extend_from_slice(b"1234");
        let origin = write_origin_disk_file(dir.path(), "bad-0-0", &[bad_bytes], 256);

        let err = sorter
            .get_sorted_file_info("app-bad-0", "bad-0-0", Arc::clone(&origin), 0, 1)
            .await
            .expect_err("corrupt file must fail");
        assert!(matches!(err, SorterError::SortFailed { .. }));
        assert!(!Path::new(&origin.as_disk().unwrap().sorted_path()).exists());
        assert!(!Path::new(&origin.as_disk().unwrap().index_path()).exists());
        assert_eq!(sorter.get_sorting_count(), 0);

        // Also test negative compressed_size in memory sorter.
        let mut neg_header = [0u8; BATCH_HEADER_SIZE];
        neg_header[12..16].copy_from_slice(&(-7i32).to_ne_bytes());
        let bad_mem = MemoryFileInfo::with_buffer(
            UserIdentifier::default(),
            true,
            FileMeta::Reduce(ReduceFileMeta::new(256)),
            CompositeBuffer::from_bytes(Bytes::copy_from_slice(&neg_header)),
        );
        let mem_err = PartitionFilesSorter::sort_memory_shuffle_file(&bad_mem)
            .expect_err("negative size must fail");
        assert!(matches!(mem_err, SorterError::CorruptBatchHeader { .. }));

        // Also test non-reduce MapFileMeta rejection.
        let map_disk = Arc::new(FileInfo::Disk(DiskFileInfo::new(
            UserIdentifier::default(),
            false,
            FileMeta::Map(MapFileMeta::new(32 * 1024, 4)),
            dir.path().join("map-0-0").to_string_lossy().to_string(),
            StorageType::Hdd,
        )));
        let map_err = sorter
            .get_sorted_file_info("app-map-0", "map-0-0", map_disk, 0, 1)
            .await
            .expect_err("map partition must be rejected");
        assert!(matches!(
            map_err,
            SorterError::FileMeta(FileMetaError::NotReduceFileMeta)
        ));

        sorter.close(CelebornExitKind::ExitImmediately);
    }

    #[tokio::test]
    async fn redb_crash_recovery_survives_sigkill_and_purges_expired_shuffles() {
        let dir = TempDir::new().unwrap();
        let recover_dir = dir.path().join("recover");
        let storage_dir = dir.path().join("storage");
        fs::create_dir_all(&recover_dir).unwrap();
        fs::create_dir_all(&storage_dir).unwrap();

        let make_recovery_conf = || {
            let conf = base_conf(128);
            conf.set("celeborn.worker.graceful.shutdown.enabled", "true")
                .unwrap();
            conf.set(
                "celeborn.worker.graceful.shutdown.recoverPath",
                recover_dir.to_str().unwrap(),
            )
            .unwrap();
            conf.set(
                "celeborn.worker.storage.dirs",
                storage_dir.to_str().unwrap(),
            )
            .unwrap();
            conf.set(
                "celeborn.worker.graceful.shutdown.saveCommittedFileInfo.sync",
                "true",
            )
            .unwrap();
            conf
        };

        let batches_a = vec![
            make_batch(2, 0, 0, b"a-map2"),
            make_batch(0, 0, 0, b"a-map0"),
        ];
        let batches_b = vec![
            make_batch(1, 0, 0, b"b-map1"),
            make_batch(0, 0, 0, b"b-map0"),
        ];
        let origin_a = write_origin_disk_file(&storage_dir, "a-0-0", &batches_a, 128);
        let origin_b = write_origin_disk_file(&storage_dir, "b-0-0", &batches_b, 128);

        // Instance 1: sort both shuffles, then drop WITHOUT graceful close (simulating SIGKILL).
        let db_path = {
            let conf = make_recovery_conf();
            let mm = make_memory_manager(&conf, 16 * 1024 * 1024);
            let sorter1 = PartitionFilesSorter::new(mm, &conf, None).unwrap();
            let _ = sorter1
                .get_sorted_file_info("app-keep-0", "a-0-0", Arc::clone(&origin_a), 0, 3)
                .await
                .unwrap();
            let _ = sorter1
                .get_sorted_file_info("app-expire-0", "b-0-0", Arc::clone(&origin_b), 0, 2)
                .await
                .unwrap();
            let p = sorter1.sorted_files_db_path().unwrap().to_path_buf();
            assert!(p.starts_with(&recover_dir));
            assert!(!p.starts_with(&storage_dir));
            drop(sorter1);
            p
        };
        assert!(db_path.exists());

        // Instance 2: restarts after SIGKILL -> recovers BOTH shuffles without re-sorting!
        {
            let conf = make_recovery_conf();
            let mm = make_memory_manager(&conf, 16 * 1024 * 1024);
            let sorter2 = PartitionFilesSorter::new(mm, &conf, None).unwrap();
            assert!(sorter2
                .get_sorted_shuffle_files("app-keep-0")
                .unwrap()
                .contains("app-keep-0-a-0-0"));
            assert!(sorter2
                .get_sorted_shuffle_files("app-expire-0")
                .unwrap()
                .contains("app-expire-0-b-0-0"));

            // Resolve sub-range directly from recovered .sorted + .index without re-sorting!
            let recovered_view = sorter2
                .get_sorted_file_info("app-keep-0", "a-0-0", Arc::clone(&origin_a), 2, 3)
                .await
                .unwrap();
            assert_eq!(sorter2.get_sorted_count(), 0);
            let data: Vec<u8> = read_chunks_from_disk(recovered_view.as_disk().unwrap())
                .into_iter()
                .flatten()
                .collect();
            let decoded = decode_all_batches(&data);
            assert_eq!(decoded.len(), 1);
            assert_eq!(decoded[0].0.map_id, 2);
            assert_eq!(decoded[0].1, b"a-map2");

            // Expire `app-expire-0` -> must be removed from memory, index cache, and redb!
            let expired: HashSet<String> = ["app-expire-0".to_string()].into_iter().collect();
            sorter2.cleanup(&expired);
            assert!(sorter2.get_sorted_shuffle_files("app-expire-0").is_none());

            // Graceful shutdown preserves remaining `app-keep-0`.
            sorter2.close(CelebornExitKind::WorkerGracefulShutdown);
        }

        // Instance 3: restarts after graceful shutdown -> `app-keep-0` present, `app-expire-0` gone!
        {
            let conf = make_recovery_conf();
            let mm = make_memory_manager(&conf, 16 * 1024 * 1024);
            let sorter3 = PartitionFilesSorter::new(mm, &conf, None).unwrap();
            assert!(sorter3
                .get_sorted_shuffle_files("app-keep-0")
                .unwrap()
                .contains("app-keep-0-a-0-0"));
            assert!(sorter3.get_sorted_shuffle_files("app-expire-0").is_none());

            // Non-graceful ExitImmediately deletes the recovery DB file.
            sorter3.close(CelebornExitKind::ExitImmediately);
        }
        assert!(!db_path.exists());
    }

    #[tokio::test]
    async fn remote_hdfs_and_s3_sort_subrange_and_failure_abort() {
        let conf = base_conf(64);
        let mm = make_memory_manager(&conf, 16 * 1024 * 1024);
        let remote_hdfs = InMemoryRemoteFs::default();
        let remote_s3 = InMemoryRemoteFs::default();

        let registry = RemoteStorageRegistry::new();
        registry.register(StorageType::Hdfs, Arc::new(remote_hdfs.clone()));
        registry.register(StorageType::S3, Arc::new(remote_s3.clone()));

        let sorter = PartitionFilesSorter::with_options(
            mm,
            &conf,
            None,
            PartitionFilesSorterOptions {
                remote_storage: registry,
                cleaner_poll_interval: Duration::from_millis(10),
                ..PartitionFilesSorterOptions::default()
            },
        )
        .unwrap();

        let batches = vec![
            make_batch(2, 0, 0, b"hdfs-map2-payload-01234567890123456789"),
            make_batch(0, 0, 0, b"hdfs-map0-payload-01234567890123456789"),
            make_batch(1, 0, 0, b"hdfs-map1-payload-01234567890123456789"),
        ];
        let mut raw = Vec::new();
        for b in &batches {
            raw.extend_from_slice(b);
        }
        let hdfs_path = "hdfs://nn:8020/celeborn/app1/0/0-0-0";
        remote_hdfs
            .write_file(hdfs_path, Bytes::from(raw.clone()))
            .await
            .unwrap();

        let hdfs_info = Arc::new(FileInfo::Disk(DiskFileInfo::with_bytes_flushed(
            UserIdentifier::default(),
            true,
            FileMeta::Reduce(ReduceFileMeta::new(64)),
            hdfs_path,
            Some(StorageType::Hdfs),
            raw.len() as i64,
        )));

        let resolved = sorter
            .get_sorted_file_info("app-hdfs-0", "0-0-0", Arc::clone(&hdfs_info), 1, 3)
            .await
            .unwrap();
        let resolved_disk = resolved.as_disk().unwrap();
        assert!(resolved_disk.is_hdfs());
        assert_eq!(resolved_disk.file_path(), sorted_file_path(hdfs_path));

        let sorted_bytes = remote_hdfs
            .read_all(&sorted_file_path(hdfs_path))
            .await
            .unwrap();
        let offsets = resolved_disk.reduce_file_meta().unwrap().chunk_offsets();
        assert!(offsets.len() >= 2);
        let sub_slice =
            &sorted_bytes[*offsets.first().unwrap() as usize..*offsets.last().unwrap() as usize];
        let decoded = decode_all_batches(sub_slice);
        assert_eq!(decoded.len(), 2);
        assert_eq!(decoded[0].0.map_id, 1);
        assert_eq!(decoded[1].0.map_id, 2);

        // Cleaner deletes remote origin file once streams are empty.
        let mut origin_deleted = false;
        for _ in 0..50 {
            if !remote_hdfs.exists(hdfs_path).await.unwrap() {
                origin_deleted = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            origin_deleted,
            "remote HDFS origin file should be cleaned up"
        );

        // Test S3 write failure triggers abort() cleanly and leaves no partial sorted object.
        let s3_path = "s3a://bucket/celeborn/app1/0/1-0-0";
        remote_s3
            .write_file(s3_path, Bytes::from(raw.clone()))
            .await
            .unwrap();
        remote_s3
            .fail_write_after_chunks
            .store(2, Ordering::Relaxed);

        let s3_info = Arc::new(FileInfo::Disk(DiskFileInfo::with_bytes_flushed(
            UserIdentifier::default(),
            true,
            FileMeta::Reduce(ReduceFileMeta::new(64)),
            s3_path,
            Some(StorageType::S3),
            raw.len() as i64,
        )));
        let err = sorter
            .get_sorted_file_info("app-s3-0", "1-0-0", s3_info, 0, 3)
            .await
            .expect_err("injected S3 write failure must fail sort");
        assert!(matches!(err, SorterError::SortFailed { .. }));
        assert_eq!(remote_s3.aborted_uploads.load(Ordering::Relaxed), 1);
        assert!(!remote_s3.exists(&sorted_file_path(s3_path)).await.unwrap());
        assert!(!remote_s3.exists(&index_file_path(s3_path)).await.unwrap());

        sorter.close(CelebornExitKind::ExitImmediately);
    }

    #[tokio::test]
    async fn real_s3_client_adapter_supports_single_put_and_multipart_sort() {
        // Minimal in-process mock S3 transport supporting PutObject, GetObject (with Range),
        // HeadObject, DeleteObject, InitiateMultipartUpload, UploadPart, ListParts, CompleteMultipartUpload.
        #[derive(Default)]
        struct MockS3State {
            objects: HashMap<String, Vec<u8>>,
            uploads: HashMap<String, (String, BTreeMap<i32, Vec<u8>>)>,
            next_upload_id: u64,
            multipart_completed: usize,
        }

        struct MockS3Transport {
            state: Arc<Mutex<MockS3State>>,
        }

        impl S3HttpTransport for MockS3Transport {
            fn send(
                &self,
                request: S3HttpRequest,
            ) -> BoxFuture<'_, crate::storage::remote::RemoteStorageResult<S3HttpResponse>>
            {
                let st = Arc::clone(&self.state);
                Box::pin(async move {
                    let (path_only, query) = request
                        .target
                        .split_once('?')
                        .unwrap_or((request.target.as_str(), ""));
                    let key = path_only
                        .trim_start_matches('/')
                        .strip_prefix("test-bucket/")
                        .unwrap_or(path_only.trim_start_matches('/'))
                        .to_string();
                    let range_header = request.headers.get("range").cloned();
                    let body = request.body.to_vec();

                    let parse_query = |q: &str, name: &str| -> Option<String> {
                        for pair in q.split('&') {
                            if let Some((k, v)) = pair.split_once('=') {
                                if k == name {
                                    return Some(v.to_string());
                                }
                            } else if pair == name {
                                return Some(String::new());
                            }
                        }
                        None
                    };

                    let (status, headers, resp_body): (u16, Vec<(String, String)>, Vec<u8>) =
                        match request.method.as_str() {
                            "POST" if parse_query(query, "uploads").is_some() => {
                                let mut s = st.lock();
                                s.next_upload_id += 1;
                                let uid = format!("upload-{}", s.next_upload_id);
                                s.uploads
                                    .insert(uid.clone(), (key.clone(), BTreeMap::new()));
                                let xml = format!(
                                    "<InitiateMultipartUploadResult><Bucket>test-bucket</Bucket><Key>{key}</Key><UploadId>{uid}</UploadId></InitiateMultipartUploadResult>"
                                );
                                (200, vec![], xml.into_bytes())
                            }
                            "POST" if parse_query(query, "uploadId").is_some() => {
                                let uid = parse_query(query, "uploadId").unwrap();
                                let mut s = st.lock();
                                if let Some((k, uploaded_parts)) = s.uploads.remove(&uid) {
                                    let mut combined = Vec::new();
                                    for (_, data) in uploaded_parts {
                                        combined.extend_from_slice(&data);
                                    }
                                    s.objects.insert(k.clone(), combined);
                                    s.multipart_completed += 1;
                                    let xml = format!(
                                        "<CompleteMultipartUploadResult><Location>/{k}</Location><Bucket>test-bucket</Bucket><Key>{k}</Key><ETag>\"mp-etag\"</ETag></CompleteMultipartUploadResult>"
                                    );
                                    (200, vec![], xml.into_bytes())
                                } else {
                                    (404, vec![], Vec::new())
                                }
                            }
                            "PUT" if parse_query(query, "uploadId").is_some() => {
                                let uid = parse_query(query, "uploadId").unwrap();
                                let part_num: i32 =
                                    parse_query(query, "partNumber").unwrap().parse().unwrap();
                                let mut s = st.lock();
                                if let Some((_, uploaded_parts)) = s.uploads.get_mut(&uid) {
                                    uploaded_parts.insert(part_num, body);
                                    (
                                        200,
                                        vec![("ETag".to_string(), format!("\"part-{part_num}\""))],
                                        Vec::new(),
                                    )
                                } else {
                                    (404, vec![], Vec::new())
                                }
                            }
                            "PUT" => {
                                st.lock().objects.insert(key, body);
                                (
                                    200,
                                    vec![("ETag".to_string(), "\"put-etag\"".to_string())],
                                    Vec::new(),
                                )
                            }
                            "GET" if parse_query(query, "uploadId").is_some() => {
                                let uid = parse_query(query, "uploadId").unwrap();
                                let s = st.lock();
                                if let Some((_, uploaded_parts)) = s.uploads.get(&uid) {
                                    let mut parts_xml = String::new();
                                    for (pn, data) in uploaded_parts {
                                        parts_xml.push_str(&format!(
                                            "<Part><PartNumber>{pn}</PartNumber><ETag>\"part-{pn}\"</ETag><Size>{}</Size></Part>",
                                            data.len()
                                        ));
                                    }
                                    let xml = format!(
                                        "<ListPartsResult><IsTruncated>false</IsTruncated>{parts_xml}</ListPartsResult>"
                                    );
                                    (200, vec![], xml.into_bytes())
                                } else {
                                    (404, vec![], Vec::new())
                                }
                            }
                            "GET" => {
                                let s = st.lock();
                                if let Some(obj) = s.objects.get(&key) {
                                    if let Some(range) = range_header {
                                        let spec = range.strip_prefix("bytes=").unwrap_or("0-0");
                                        let (start_s, end_s) = spec.split_once('-').unwrap();
                                        let start: usize = start_s.parse().unwrap_or(0);
                                        let end: usize = end_s
                                            .parse::<usize>()
                                            .unwrap_or(obj.len().saturating_sub(1))
                                            .min(obj.len().saturating_sub(1));
                                        if start >= obj.len() {
                                            (416, vec![], Vec::new())
                                        } else {
                                            (206, vec![], obj[start..=end].to_vec())
                                        }
                                    } else {
                                        (200, vec![], obj.clone())
                                    }
                                } else {
                                    (404, vec![], Vec::new())
                                }
                            }
                            "HEAD" => {
                                let s = st.lock();
                                if let Some(obj) = s.objects.get(&key) {
                                    (
                                        200,
                                        vec![("Content-Length".to_string(), obj.len().to_string())],
                                        Vec::new(),
                                    )
                                } else {
                                    (404, vec![], Vec::new())
                                }
                            }
                            "DELETE" => {
                                let mut s = st.lock();
                                if let Some(uid) = parse_query(query, "uploadId") {
                                    s.uploads.remove(&uid);
                                } else {
                                    s.objects.remove(&key);
                                }
                                (204, vec![], Vec::new())
                            }
                            _ => (400, vec![], Vec::new()),
                        };

                    Ok(S3HttpResponse {
                        status,
                        headers,
                        body: Bytes::from(resp_body),
                    })
                })
            }
        }

        let state = Arc::new(Mutex::new(MockS3State::default()));
        let transport: Arc<dyn S3HttpTransport> = Arc::new(MockS3Transport {
            state: Arc::clone(&state),
        });

        let s3_cfg = S3ClientConfig {
            dir: "s3a://test-bucket/celeborn".to_string(),
            bucket: "test-bucket".to_string(),
            prefix: String::new(),
            endpoint: Some("http://127.0.0.1:3900".to_string()),
            region: "us-east-1".to_string(),
            access_key: Some("access".to_string()),
            secret_key: Some("secret".to_string()),
            session_token: None,
            path_style_access: true,
            max_retries: 2,
            base_delay_ms: 10,
            max_backoff_ms: 100,
            properties: BTreeMap::new(),
        };
        let s3_client = S3Client::from_config(s3_cfg)
            .unwrap()
            .with_http_transport(transport);

        // Use a small 64-byte multipart threshold so our test exercises real multipart upload!
        let s3_fs = Arc::new(S3RemoteFs::with_part_size(s3_client.clone(), 64));
        let registry = RemoteStorageRegistry::new();
        registry.register(StorageType::S3, s3_fs);

        let conf = base_conf(80);
        let mm = make_memory_manager(&conf, 16 * 1024 * 1024);
        let sorter = PartitionFilesSorter::with_options(
            mm,
            &conf,
            None,
            PartitionFilesSorterOptions {
                remote_storage: registry,
                cleaner_poll_interval: Duration::from_millis(10),
                ..PartitionFilesSorterOptions::default()
            },
        )
        .unwrap();

        let batches = vec![
            make_batch(2, 0, 0, b"s3-real-map2-payload-01234567890123456789"),
            make_batch(0, 0, 0, b"s3-real-map0-payload-01234567890123456789"),
            make_batch(1, 0, 0, b"s3-real-map1-payload-01234567890123456789"),
        ];
        let raw: Vec<u8> = batches.into_iter().flatten().collect();
        let s3_path = "s3a://test-bucket/celeborn/app-s3/0/0-0-0";
        s3_client
            .put_object(s3_path, Bytes::from(raw.clone()))
            .await
            .unwrap();

        let file_info = Arc::new(FileInfo::Disk(DiskFileInfo::with_bytes_flushed(
            UserIdentifier::default(),
            true,
            FileMeta::Reduce(ReduceFileMeta::new(80)),
            s3_path,
            Some(StorageType::S3),
            raw.len() as i64,
        )));

        let resolved = sorter
            .get_sorted_file_info("app-s3-0", "0-0-0", file_info, 0, 2)
            .await
            .expect("S3 real multipart sort");
        assert!(resolved.as_disk().unwrap().is_s3());
        assert_eq!(state.lock().multipart_completed, 1);

        let sorted_obj = s3_client
            .get_object(&sorted_file_path(s3_path))
            .await
            .unwrap();
        let offsets = resolved
            .as_disk()
            .unwrap()
            .reduce_file_meta()
            .unwrap()
            .chunk_offsets();
        let sub =
            &sorted_obj[*offsets.first().unwrap() as usize..*offsets.last().unwrap() as usize];
        let decoded = decode_all_batches(sub);
        assert_eq!(decoded.len(), 2);
        assert_eq!(decoded[0].0.map_id, 0);
        assert_eq!(decoded[1].0.map_id, 1);

        // Also test small S3 object (< 64 bytes) taking the single-PutObject fast path.
        let small_raw = make_batch(0, 0, 0, b"tiny");
        let small_path = "s3a://test-bucket/celeborn/app-s3/0/1-0-0";
        s3_client
            .put_object(small_path, Bytes::from(small_raw.clone()))
            .await
            .unwrap();
        let small_info = Arc::new(FileInfo::Disk(DiskFileInfo::with_bytes_flushed(
            UserIdentifier::default(),
            true,
            FileMeta::Reduce(ReduceFileMeta::new(80)),
            small_path,
            Some(StorageType::S3),
            small_raw.len() as i64,
        )));
        let small_resolved = sorter
            .get_sorted_file_info("app-s3-0", "1-0-0", small_info, 0, 1)
            .await
            .expect("S3 small single-PutObject sort");
        assert_eq!(state.lock().multipart_completed, 1);
        let small_sorted = s3_client
            .get_object(&sorted_file_path(small_path))
            .await
            .unwrap();
        assert_eq!(small_sorted.as_ref(), small_raw.as_slice());
        assert_eq!(
            small_resolved
                .as_disk()
                .unwrap()
                .reduce_file_meta()
                .unwrap()
                .num_chunks(),
            1
        );

        sorter.close(CelebornExitKind::ExitImmediately);
    }

    #[tokio::test]
    async fn prefetch_disabled_sorts_without_reserving_sort_memory() {
        let dir = TempDir::new().unwrap();
        let conf = base_conf(128);
        conf.set("celeborn.worker.sortPartition.prefetch.enabled", "false")
            .unwrap();
        conf.set(
            "celeborn.worker.partitionSorter.directMemoryRatioThreshold",
            "0.1",
        )
        .unwrap();
        let mm = make_memory_manager(&conf, 10_000);
        // Exhaust sort memory completely; with prefetch disabled, sorting still succeeds!
        mm.reserve_sort_memory(5_000);
        assert!(!mm.sort_memory_ready());

        let sorter = PartitionFilesSorter::new(Arc::clone(&mm), &conf, None).unwrap();
        let batches = vec![
            make_batch(2, 0, 0, b"no-prefetch-map2"),
            make_batch(0, 0, 0, b"no-prefetch-map0"),
            make_batch(1, 0, 0, b"no-prefetch-map1"),
        ];
        let origin = write_origin_disk_file(dir.path(), "np-0-0", &batches, 128);
        let resolved = sorter
            .get_sorted_file_info("app-np-0", "np-0-0", origin, 0, 3)
            .await
            .expect("sort succeeds without prefetch even when sort memory is full");
        let combined: Vec<u8> = read_chunks_from_disk(resolved.as_disk().unwrap())
            .into_iter()
            .flatten()
            .collect();
        let decoded = decode_all_batches(&combined);
        let map_ids: Vec<i32> = decoded.iter().map(|(h, _)| h.map_id).collect();
        assert_eq!(map_ids, vec![0, 1, 2]);
        assert_eq!(mm.get_sort_memory_counter(), 5_000);

        mm.release_sort_memory(5_000);
        sorter.close(CelebornExitKind::ExitImmediately);
    }

    #[test]
    fn index_cache_weight_lru_eviction_and_expiration() {
        let cache = IndexCache::new(3, Duration::from_millis(60));
        assert_eq!(cache.hit_rate(), 1.0);

        let mut map_a = BTreeMap::new();
        map_a.insert(
            0,
            vec![ShuffleBlockInfo::new(0, 10), ShuffleBlockInfo::new(10, 10)],
        );
        let mut map_b = BTreeMap::new();
        map_b.insert(0, vec![ShuffleBlockInfo::new(0, 10)]);
        let mut map_c = BTreeMap::new();
        map_c.insert(
            0,
            vec![ShuffleBlockInfo::new(0, 10), ShuffleBlockInfo::new(10, 10)],
        );

        cache.insert("a".to_string(), Arc::new(map_a)); // weight 2
        cache.insert("b".to_string(), Arc::new(map_b)); // weight 1 -> total 3
        assert_eq!(cache.total_weight(), 3);

        // Touch "a" so "b" becomes LRU.
        assert!(cache.get("a").is_some());
        assert_eq!(cache.hit_count(), 1);
        assert_eq!(cache.miss_count(), 0);

        // Insert "c" (weight 2) -> must evict "b" (total 4 > 3), then "a" (total 4 > 3) -> leaves "c" (weight 2).
        cache.insert("c".to_string(), Arc::new(map_c));
        assert!(cache.get("b").is_none());
        assert!(cache.get("a").is_none());
        assert!(cache.get("c").is_some());
        assert_eq!(cache.total_weight(), 2);

        // Wait past TTL -> "c" expires!
        std::thread::sleep(Duration::from_millis(80));
        assert!(cache.get("c").is_none());
        assert_eq!(cache.total_weight(), 0);
    }

    #[test]
    fn empty_file_and_blocking_wrapper_work_without_tokio_context() {
        let dir = TempDir::new().unwrap();
        let conf = base_conf(128);
        let mm = make_memory_manager(&conf, 16 * 1024 * 1024);
        // Constructed outside a Tokio runtime -> spins up owned runtime automatically.
        let sorter = PartitionFilesSorter::new(mm, &conf, None).unwrap();

        let empty_origin = write_origin_disk_file(dir.path(), "empty-0-0", &[], 128);
        let resolved = sorter
            .get_sorted_file_info_blocking("app-empty-0", "empty-0-0", empty_origin, 0, i32::MAX)
            .expect("empty file sort ok");
        assert_eq!(
            resolved
                .as_disk()
                .unwrap()
                .reduce_file_meta()
                .unwrap()
                .num_chunks(),
            0
        );
        sorter.close(CelebornExitKind::ExitImmediately);
    }
}
