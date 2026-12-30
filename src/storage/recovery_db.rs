//! Pure-Rust `redb` crash-recovery metadata store under `celeborn.worker.graceful.shutdown.recoverPath`.
//!
//! Mirrors Apache Celeborn 0.7.0 worker recovery metadata components:
//! - [`StoreVersion`]: major.minor compatibility versioning (`StoreVersion.java`)
//! - [`DBBackend`]: backend naming, file suffixes, and metric labels (`DBBackend.java`)
//! - [`MetadataMetrics`]: read/write success/fail counter recording (`MetadataMetrics.java`)
//! - [`DB`] and [`DBIterator`]: key-value store and seekable iterator traits (`DB.java`, `DBIterator.java`)
//! - [`RedbStore`] and [`RedbIterator`]: pure-Rust `redb`-backed implementation with atomic MVCC
//!   durability (`Durability::Immediate` with 2-phase commit for sync writes and 1-phase commit
//!   for non-sync writes), corruption recovery on open,
//!   reopen auto-recovery, and generation-checked iterators (`RocksDB.java`, `RocksDBIterator.java`,
//!   `RocksDBProvider.java`, `LevelDBProvider.java`)
//! - [`DBProvider`]: factory enforcing placement strictly under
//!   `celeborn.worker.graceful.shutdown.recoverPath` and never inside `celeborn.worker.storage.dirs`
//!   (`DBProvider.java`)
//! - [`ShuffleRecoverHelper`]: `SHUFFLE-KEY;<shuffleKey>` key codec and shared constants
//!   (`ShuffleRecoverHelper.java`)
//! - [`CommittedFileInfoStore`] & [`SortedShuffleFilesStore`]: high-level stores for committed
//!   reduce/map partition metadata (`PbFileInfoMap`) and sorted partition file sets
//!   (`PbSortedShuffleFileSet`), honoring `saveCommittedFileInfo.interval`,
//!   `saveCommittedFileInfo.sync`, and `dbDeleteFailurePolicy`.

use std::borrow::Borrow;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crate::common::conf::{CelebornConf, DbDeleteFailurePolicy};
use crate::common::CelebornError;
use crate::metrics::sources::WorkerSource;
use crate::metrics::{AbstractSource, Labels};
use crate::proto::file_meta::DiskFileInfo;
use crate::proto::pb::PbFileInfoMap;
use crate::proto::pb_serde::PbSerDeUtils;
use parking_lot::RwLock;
use prost::Message;
use redb::{Database, Durability, ReadableDatabase, ReadableTable, TableDefinition};
use thiserror::Error;
use tokio::sync::{oneshot, Notify};
use tokio::task::JoinHandle;
use tracing::{debug, error, info, warn};

/// Single key-value table stored inside each `redb` recovery database file.
const KV_TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("celeborn_kv");

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

/// Errors produced by the worker crash-recovery metadata store.
#[derive(Debug, Error)]
pub enum RecoveryDbError {
    /// Operation attempted after the database was closed.
    #[error("recovery DB is closed")]
    Closed,

    /// Iterator became invalid because the underlying DB instance was reopened/recovered.
    #[error("DB instance was recreated, iterator is stale")]
    StaleIterator,

    /// Major version mismatch between the on-disk DB and expected [`StoreVersion`].
    #[error(
        "Cannot read state DB with version {found}, incompatible with current version {expected}"
    )]
    IncompatibleVersion {
        found: StoreVersion,
        expected: StoreVersion,
    },

    /// Unsupported `celeborn.worker.graceful.shutdown.recoverDbBackend` value.
    #[error("unsupported DBBackend: {0}")]
    InvalidBackend(String),

    /// Malformed `SHUFFLE-KEY;<shuffleKey>` database key.
    #[error("invalid recovery DB shuffle key: {0}")]
    InvalidShuffleKey(String),

    /// Recovery path is empty, escapes `recoverPath`, or overlaps `celeborn.worker.storage.dirs`.
    #[error("invalid recovery DB path: {0}")]
    InvalidRecoverPath(String),

    /// Filesystem I/O error while creating, opening, or removing recovery DB files.
    #[error("recovery DB I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// Embedded `redb` database error.
    #[error("recovery DB storage error: {0}")]
    Storage(String),

    /// Protobuf or domain serialization/deserialization error.
    #[error("recovery DB codec error: {0}")]
    Codec(String),

    /// Configuration lookup or validation error.
    #[error("recovery DB config error: {0}")]
    Config(#[from] CelebornError),
}

impl From<RecoveryDbError> for CelebornError {
    fn from(err: RecoveryDbError) -> Self {
        match err {
            RecoveryDbError::Closed => CelebornError::already_closed("recovery DB is closed"),
            RecoveryDbError::Io(io_err) => CelebornError::Io(io_err),
            RecoveryDbError::InvalidBackend(msg) | RecoveryDbError::InvalidRecoverPath(msg) => {
                CelebornError::InvalidConfig(msg)
            }
            RecoveryDbError::Config(conf_err) => conf_err,
            other => CelebornError::celeborn_io(other.to_string()),
        }
    }
}

/// Convenience result alias for recovery DB operations.
pub type RecoveryDbResult<T> = std::result::Result<T, RecoveryDbError>;

// ---------------------------------------------------------------------------
// StoreVersion (StoreVersion.java)
// ---------------------------------------------------------------------------

/// Identifies the schema version of data persisted in the local shuffle recovery DB.
///
/// Any incompatible schema changes bump `major`. Minor version differences are compatible
/// in both directions (older or newer minor versions are accepted and updated on open).
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.shuffledb.StoreVersion`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct StoreVersion {
    pub major: i32,
    pub minor: i32,
}

impl StoreVersion {
    /// Metadata key storing the protobuf-encoded [`StoreVersion`] (`"StoreVersion"`).
    pub const KEY: &'static [u8] = b"StoreVersion";

    /// Current worker recovery DB schema version (`1.0`).
    pub const CURRENT: Self = Self::new(1, 0);

    /// Creates a new `StoreVersion(major, minor)`.
    #[inline]
    pub const fn new(major: i32, minor: i32) -> Self {
        Self { major, minor }
    }

    /// Returns `true` if `self` is major-version compatible with `expected`.
    #[inline]
    pub const fn is_compatible_with(self, expected: Self) -> bool {
        self.major == expected.major
    }

    /// Encodes this version using Celeborn's `PbStoreVersion` protobuf format.
    pub fn to_bytes(self) -> Vec<u8> {
        PbSerDeUtils::to_pb_store_version(self.major, self.minor)
    }

    /// Decodes a `StoreVersion` from Celeborn's `PbStoreVersion` protobuf bytes.
    pub fn from_bytes(bytes: &[u8]) -> RecoveryDbResult<Self> {
        let (major, minor) = PbSerDeUtils::from_pb_store_version(bytes)
            .map_err(|e| RecoveryDbError::Codec(format!("failed to decode PbStoreVersion: {e}")))?;
        Ok(Self::new(major, minor))
    }
}

impl fmt::Display for StoreVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "StoreVersion[{}.{}]", self.major, self.minor)
    }
}

// ---------------------------------------------------------------------------
// DBBackend (DBBackend.java)
// ---------------------------------------------------------------------------

/// Configured recovery DB backend identifier controlling file suffixes and Prometheus labels.
///
/// Both `LEVELDB` and `ROCKSDB` configuration values are executed by the pure-Rust `redb`
/// engine while preserving exact Celeborn file naming (`.ldb` / `.rdb`) and `dbBackend`
/// metric label parity.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.shuffledb.DBBackend`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum DBBackend {
    LevelDb,
    #[default]
    RocksDb,
}

impl DBBackend {
    /// Returns the file suffix for this backend (`".ldb"` or `".rdb"`).
    #[inline]
    pub const fn file_suffix(self) -> &'static str {
        match self {
            Self::LevelDb => ".ldb",
            Self::RocksDb => ".rdb",
        }
    }

    /// Returns the canonical uppercase enum name (`"LEVELDB"` or `"ROCKSDB"`).
    #[inline]
    pub const fn name(self) -> &'static str {
        match self {
            Self::LevelDb => "LEVELDB",
            Self::RocksDb => "ROCKSDB",
        }
    }

    /// Builds `<prefix><file_suffix>`, matching `DBBackend.fileName(String prefix)`.
    pub fn file_name(self, prefix: &str) -> String {
        format!("{prefix}{}", self.file_suffix())
    }

    /// Parses a backend name case-insensitively, matching `DBBackend.byName`.
    pub fn by_name(value: &str) -> RecoveryDbResult<Self> {
        match value.trim().to_ascii_uppercase().as_str() {
            "LEVELDB" => Ok(Self::LevelDb),
            "ROCKSDB" => Ok(Self::RocksDb),
            _ => Err(RecoveryDbError::InvalidBackend(value.to_string())),
        }
    }
}

impl fmt::Display for DBBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl FromStr for DBBackend {
    type Err = RecoveryDbError;

    fn from_str(s: &str) -> RecoveryDbResult<Self> {
        Self::by_name(s)
    }
}

// ---------------------------------------------------------------------------
// ShuffleRecoverHelper (ShuffleRecoverHelper.java)
// ---------------------------------------------------------------------------

/// Shared constants and key encoding/decoding helpers for shuffle crash-recovery metadata.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.ShuffleRecoverHelper`.
pub struct ShuffleRecoverHelper;

impl ShuffleRecoverHelper {
    /// Prefix for all per-shuffle metadata entries (`"SHUFFLE-KEY"`).
    pub const SHUFFLE_KEY_PREFIX: &'static str = "SHUFFLE-KEY";

    /// UTF-8 byte prefix for seeking shuffle keys (`b"SHUFFLE-KEY"`).
    pub const SHUFFLE_KEY_PREFIX_BYTES: &'static [u8] = b"SHUFFLE-KEY";

    /// Full prefix including the `;` delimiter (`"SHUFFLE-KEY;"`).
    pub const SHUFFLE_KEY_DELIMITER_PREFIX: &'static str = "SHUFFLE-KEY;";

    /// Current recovery DB store version (`1.0`).
    pub const CURRENT_VERSION: StoreVersion = StoreVersion::CURRENT;

    /// File name prefix used by `StorageManager` for committed file infos (`"recovery"`).
    pub const RECOVERY_FILE_NAME_PREFIX: &'static str = "recovery";

    /// File name prefix used by `PartitionFilesSorter` for sorted shuffle files (`"sortedFiles"`).
    pub const RECOVERY_SORTED_FILES_FILE_NAME_PREFIX: &'static str = "sortedFiles";

    /// Encodes a shuffle key into its DB key bytes (`"SHUFFLE-KEY;<shuffleKey>"`),
    /// matching `ShuffleRecoverHelper.dbShuffleKey`.
    pub fn db_shuffle_key(shuffle_key: &str) -> Vec<u8> {
        let mut key =
            Vec::with_capacity(Self::SHUFFLE_KEY_DELIMITER_PREFIX.len() + shuffle_key.len());
        key.extend_from_slice(Self::SHUFFLE_KEY_DELIMITER_PREFIX.as_bytes());
        key.extend_from_slice(shuffle_key.as_bytes());
        key
    }

    /// Parses `<shuffleKey>` out of `"SHUFFLE-KEY;<shuffleKey>"`,
    /// matching `ShuffleRecoverHelper.parseDbShuffleKey`.
    pub fn parse_db_shuffle_key(s: &str) -> RecoveryDbResult<String> {
        s.strip_prefix(Self::SHUFFLE_KEY_DELIMITER_PREFIX)
            .map(ToOwned::to_owned)
            .ok_or_else(|| {
                RecoveryDbError::InvalidShuffleKey(format!(
                    "expected a string starting with '{}', got '{s}'",
                    Self::SHUFFLE_KEY_DELIMITER_PREFIX
                ))
            })
    }

    /// Parses `<shuffleKey>` from raw UTF-8 DB key bytes.
    pub fn parse_db_shuffle_key_bytes(bytes: &[u8]) -> RecoveryDbResult<String> {
        let s = std::str::from_utf8(bytes).map_err(|e| {
            RecoveryDbError::InvalidShuffleKey(format!("key is not valid UTF-8: {e}"))
        })?;
        Self::parse_db_shuffle_key(s)
    }

    /// Returns `true` if `bytes` starts with `"SHUFFLE-KEY;"`.
    #[inline]
    pub fn is_shuffle_key(bytes: &[u8]) -> bool {
        bytes.starts_with(Self::SHUFFLE_KEY_DELIMITER_PREFIX.as_bytes())
    }
}

// ---------------------------------------------------------------------------
// MetadataMetrics (MetadataMetrics.java)
// ---------------------------------------------------------------------------

/// Handle to a Celeborn metrics source (`WorkerSource` or `AbstractSource`) for recording
/// `MetadataOperationStatusCount` counters.
#[derive(Clone)]
pub enum MetadataMetricsSource {
    Worker(Arc<WorkerSource>),
    Abstract(Arc<AbstractSource>),
}

impl MetadataMetricsSource {
    #[inline]
    pub fn as_abstract(&self) -> &AbstractSource {
        match self {
            Self::Worker(w) => w.inner(),
            Self::Abstract(a) => a.as_ref(),
        }
    }
}

impl fmt::Debug for MetadataMetricsSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Worker(_) => f.write_str("MetadataMetricsSource::Worker(..)"),
            Self::Abstract(_) => f.write_str("MetadataMetricsSource::Abstract(..)"),
        }
    }
}

impl From<Arc<WorkerSource>> for MetadataMetricsSource {
    fn from(source: Arc<WorkerSource>) -> Self {
        Self::Worker(source)
    }
}

impl From<Arc<AbstractSource>> for MetadataMetricsSource {
    fn from(source: Arc<AbstractSource>) -> Self {
        Self::Abstract(source)
    }
}

/// Records `MetadataOperationStatusCount` read/write success/fail counters for recovery DB ops.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.shuffledb.MetadataMetrics`.
#[derive(Clone, Debug)]
pub struct MetadataMetrics {
    source: Option<MetadataMetricsSource>,
    write_success_labels: Labels,
    write_fail_labels: Labels,
    read_success_labels: Labels,
    read_fail_labels: Labels,
}

impl MetadataMetrics {
    /// Creates a new `MetadataMetrics` recorder and pre-registers all four
    /// `MetadataOperationStatusCount` label combinations on `source` (if present).
    pub fn new(source: Option<MetadataMetricsSource>, db_backend: DBBackend) -> Self {
        let backend = db_backend.name();
        let write_success_labels = WorkerSource::write_success_count_labels(backend);
        let write_fail_labels = WorkerSource::write_fail_count_labels(backend);
        let read_success_labels = WorkerSource::read_success_count_labels(backend);
        let read_fail_labels = WorkerSource::read_fail_count_labels(backend);

        if let Some(ref src) = source {
            let abs = src.as_abstract();
            let name = WorkerSource::METADATA_OPERATION_STATUS_COUNT;
            abs.add_counter_with_labels(name, write_success_labels.clone());
            abs.add_counter_with_labels(name, write_fail_labels.clone());
            abs.add_counter_with_labels(name, read_success_labels.clone());
            abs.add_counter_with_labels(name, read_fail_labels.clone());
        }

        Self {
            source,
            write_success_labels,
            write_fail_labels,
            read_success_labels,
            read_fail_labels,
        }
    }

    /// Executes a write operation and increments the write success or fail counter.
    pub fn on_write<T, F>(&self, action: F) -> RecoveryDbResult<T>
    where
        F: FnOnce() -> RecoveryDbResult<T>,
    {
        self.record(action, &self.write_success_labels, &self.write_fail_labels)
    }

    /// Executes a read operation and increments the read success or fail counter.
    pub fn on_read<T, F>(&self, action: F) -> RecoveryDbResult<T>
    where
        F: FnOnce() -> RecoveryDbResult<T>,
    {
        self.record(action, &self.read_success_labels, &self.read_fail_labels)
    }

    /// Returns the label set for successful writes.
    #[inline]
    pub fn write_success_labels(&self) -> &Labels {
        &self.write_success_labels
    }

    /// Returns the label set for failed writes.
    #[inline]
    pub fn write_fail_labels(&self) -> &Labels {
        &self.write_fail_labels
    }

    /// Returns the label set for successful reads.
    #[inline]
    pub fn read_success_labels(&self) -> &Labels {
        &self.read_success_labels
    }

    /// Returns the label set for failed reads.
    #[inline]
    pub fn read_fail_labels(&self) -> &Labels {
        &self.read_fail_labels
    }

    fn record<T, F>(
        &self,
        action: F,
        success_labels: &Labels,
        fail_labels: &Labels,
    ) -> RecoveryDbResult<T>
    where
        F: FnOnce() -> RecoveryDbResult<T>,
    {
        match action() {
            Ok(value) => {
                self.inc_counter(success_labels);
                Ok(value)
            }
            Err(err) => {
                self.inc_counter(fail_labels);
                Err(err)
            }
        }
    }

    fn inc_counter(&self, labels: &Labels) {
        if let Some(ref src) = self.source {
            src.as_abstract().inc_counter_with_labels(
                WorkerSource::METADATA_OPERATION_STATUS_COUNT,
                1,
                labels,
            );
        }
    }
}

// ---------------------------------------------------------------------------
// DBIterator & DB traits (DBIterator.java, DB.java)
// ---------------------------------------------------------------------------

/// Seekable ordered key-value iterator over a recovery [`DB`].
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.shuffledb.DBIterator`.
pub trait DBIterator: Send {
    /// Positions the iterator at the first entry whose key is lexicographically `>= key`.
    fn seek(&mut self, key: &[u8]) -> RecoveryDbResult<()>;

    /// Returns `true` if another entry is available.
    fn has_next(&mut self) -> RecoveryDbResult<bool>;

    /// Advances the iterator and returns the next `(key, value)` pair, or `None` when exhausted.
    fn next_entry(&mut self) -> RecoveryDbResult<Option<(Vec<u8>, Vec<u8>)>>;

    /// Closes this iterator and releases its buffered state.
    fn close(&mut self) -> RecoveryDbResult<()>;
}

/// Common key-value metadata store interface with metric recording.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.shuffledb.DB`.
pub trait DB: Send + Sync {
    /// Returns the logical [`DBBackend`] configured for this store.
    fn backend(&self) -> DBBackend;

    /// Inserts or updates `key -> value` with default (eventual) durability.
    fn put(&self, key: &[u8], value: &[u8]) -> RecoveryDbResult<()>;

    /// Inserts or updates `key -> value`, forcing `fsync` (`Durability::Immediate`) when `sync` is `true`.
    fn put_with_sync(&self, key: &[u8], value: &[u8], sync: bool) -> RecoveryDbResult<()>;

    /// Atomically writes multiple `(key, value)` entries in a single transaction.
    fn put_batch(&self, entries: &[(&[u8], &[u8])], sync: bool) -> RecoveryDbResult<()>;

    /// Fetches the value associated with `key`, if present.
    fn get(&self, key: &[u8]) -> RecoveryDbResult<Option<Vec<u8>>>;

    /// Deletes `key` (if present) with durable persistence (`Durability::Immediate`).
    fn delete(&self, key: &[u8]) -> RecoveryDbResult<()>;

    /// Deletes `key` (if present) with configurable `sync` durability.
    fn delete_with_sync(&self, key: &[u8], sync: bool) -> RecoveryDbResult<()>;

    /// Atomically deletes multiple keys in a single transaction.
    fn delete_batch(&self, keys: &[&[u8]], sync: bool) -> RecoveryDbResult<()>;

    /// Scans all entries whose keys start with `prefix` in lexicographical order.
    fn scan_prefix(&self, prefix: &[u8]) -> RecoveryDbResult<Vec<(Vec<u8>, Vec<u8>)>>;

    /// Opens a seekable point-in-time [`DBIterator`] over all entries in the database.
    fn iterator(&self) -> RecoveryDbResult<Box<dyn DBIterator>>;

    /// Closes the database cleanly. Subsequent reads/writes return [`RecoveryDbError::Closed`].
    fn close(&self) -> RecoveryDbResult<()>;

    /// Returns `true` if [`DB::close`] has been called.
    fn is_closed(&self) -> bool;
}

// ---------------------------------------------------------------------------
// Path Normalization & Storage-Dir Exclusion Validation
// ---------------------------------------------------------------------------

/// Normalizes a path by resolving `.` / `..` components and canonicalizing the longest
/// existing ancestor so symlinked roots (e.g. `/var` -> `/private/var` on macOS) compare equal.
fn normalize_path(path: &Path) -> PathBuf {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("."))
            .join(path)
    };

    // Collapse lexical `.` and `..` components first.
    let mut lexical = PathBuf::new();
    for comp in abs.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                lexical.pop();
            }
            other => lexical.push(other.as_os_str()),
        }
    }

    // Canonicalize the longest existing prefix so symlinks are resolved uniformly.
    let mut probe = lexical.as_path();
    let mut suffix_components = Vec::new();
    loop {
        if let Ok(canon) = fs::canonicalize(probe) {
            let mut result = canon;
            for part in suffix_components.into_iter().rev() {
                result.push(part);
            }
            return result;
        }
        match (probe.parent(), probe.file_name()) {
            (Some(parent), Some(name)) => {
                suffix_components.push(name.to_os_string());
                probe = parent;
            }
            _ => return lexical,
        }
    }
}

/// Validates that `candidate` is not located equal to or inside any directory configured in
/// `celeborn.worker.storage.dirs`.
pub fn validate_not_in_storage_dirs(candidate: &Path, conf: &CelebornConf) -> RecoveryDbResult<()> {
    let storage_dirs = match conf.worker_base_dirs() {
        Ok(dirs) => dirs,
        Err(_) => return Ok(()),
    };
    if storage_dirs.is_empty() {
        return Ok(());
    }

    let norm_candidate = normalize_path(candidate);
    for base in storage_dirs {
        let storage_path = Path::new(&base.dir);
        let norm_storage = normalize_path(storage_path);
        if norm_candidate == norm_storage || norm_candidate.starts_with(&norm_storage) {
            return Err(RecoveryDbError::InvalidRecoverPath(format!(
                "recovery DB path '{}' must not reside inside celeborn.worker.storage.dirs entry '{}'",
                candidate.display(),
                base.dir
            )));
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// RedbIterator (RocksDBIterator.java parity)
// ---------------------------------------------------------------------------

/// Point-in-time seekable iterator over a [`RedbStore`] snapshot.
///
/// Snapshot semantics prevent lock inversion when callers mutate or delete keys while
/// iterating (matching `StorageManager.reloadAndCleanFileInfos` and
/// `PartitionFilesSorter.reloadAndCleanSortedShuffleFiles`).
///
/// Fails fast with [`RecoveryDbError::StaleIterator`] if a DB reopen/recovery event
/// increments the store's generation counter mid-iteration.
pub struct RedbIterator {
    entries: Vec<(Vec<u8>, Vec<u8>)>,
    pos: usize,
    metrics: MetadataMetrics,
    db_generation: Arc<AtomicU64>,
    creation_generation: u64,
    closed: bool,
}

impl RedbIterator {
    fn new(
        entries: Vec<(Vec<u8>, Vec<u8>)>,
        metrics: MetadataMetrics,
        db_generation: Arc<AtomicU64>,
        creation_generation: u64,
    ) -> Self {
        Self {
            entries,
            pos: 0,
            metrics,
            db_generation,
            creation_generation,
            closed: false,
        }
    }

    fn check_generation(&mut self) -> RecoveryDbResult<()> {
        if self.db_generation.load(Ordering::Acquire) != self.creation_generation {
            self.closed = true;
            self.entries.clear();
            return Err(RecoveryDbError::StaleIterator);
        }
        Ok(())
    }
}

impl DBIterator for RedbIterator {
    fn seek(&mut self, key: &[u8]) -> RecoveryDbResult<()> {
        self.check_generation()?;
        self.metrics.on_read(|| {
            if self.closed {
                return Err(RecoveryDbError::Closed);
            }
            self.pos = self.entries.partition_point(|(k, _)| k.as_slice() < key);
            Ok(())
        })
    }

    fn has_next(&mut self) -> RecoveryDbResult<bool> {
        self.check_generation()?;
        if self.closed || self.pos >= self.entries.len() {
            self.closed = true;
            return Ok(false);
        }
        Ok(true)
    }

    fn next_entry(&mut self) -> RecoveryDbResult<Option<(Vec<u8>, Vec<u8>)>> {
        self.check_generation()?;
        if !self.has_next()? {
            return Ok(None);
        }
        self.metrics.on_read(|| {
            let entry = self.entries[self.pos].clone();
            self.pos += 1;
            if self.pos >= self.entries.len() {
                self.closed = true;
            }
            Ok(Some(entry))
        })
    }

    fn close(&mut self) -> RecoveryDbResult<()> {
        if !self.closed {
            self.closed = true;
            self.entries.clear();
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// RedbStore (DB.java + RocksDB.java + RocksDBProvider.java parity)
// ---------------------------------------------------------------------------

/// Pure-Rust `redb`-backed implementation of [`DB`].
///
/// Guarantees:
/// - Atomic MVCC commits (`Durability::Immediate`, with 2-phase commit when `sync = true`
///   and 1-phase commit when `sync = false`, never `Durability::None`) so committed
///   metadata survives immediate `SIGKILL` without corruption or partial writes.
/// - Schema compatibility via [`StoreVersion`] (major-version mismatch fails fast without
///   deleting existing state; minor-version differences are upgraded in place).
/// - Corrupt file recovery on open (logs error, deletes corrupt file, recreates fresh store).
/// - Optional auto-recovery via safe reopen without delete-and-recreate fallback when
///   `celeborn.worker.graceful.shutdown.recoverDb.rocksdb.autoRecovery.enabled` is true.
/// - Full `MetadataOperationStatusCount` counter instrumentation.
pub struct RedbStore {
    inner: RwLock<Option<Database>>,
    db_file: PathBuf,
    backend: DBBackend,
    metrics: MetadataMetrics,
    auto_recovery_enabled: bool,
    generation: Arc<AtomicU64>,
    closed: AtomicBool,
}

impl fmt::Debug for RedbStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RedbStore")
            .field("db_file", &self.db_file)
            .field("backend", &self.backend)
            .field("auto_recovery_enabled", &self.auto_recovery_enabled)
            .field("generation", &self.generation.load(Ordering::Acquire))
            .field("closed", &self.closed.load(Ordering::Acquire))
            .finish()
    }
}

impl RedbStore {
    /// Opens an existing `redb` database or creates a new one at `db_file`, verifying
    /// [`StoreVersion`] and recovering from corrupt on-disk files.
    pub fn open_or_create(
        db_file: &Path,
        version: StoreVersion,
        backend: DBBackend,
        source: Option<MetadataMetricsSource>,
        conf: &CelebornConf,
    ) -> RecoveryDbResult<Self> {
        validate_not_in_storage_dirs(db_file, conf)?;

        if let Some(parent) = db_file.parent() {
            if !parent.as_os_str().is_empty() && !parent.exists() {
                fs::create_dir_all(parent)?;
            }
        }

        let db = open_redb_with_recovery(db_file)?;
        if let Err(err) = check_version(&db, version) {
            drop(db);
            return Err(err);
        }

        let auto_recovery_enabled = conf
            .worker_recover_db_rocksdb_auto_recovery_enabled()
            .unwrap_or(true);
        let metrics = MetadataMetrics::new(source, backend);

        Ok(Self {
            inner: RwLock::new(Some(db)),
            db_file: db_file.to_path_buf(),
            backend,
            metrics,
            auto_recovery_enabled,
            generation: Arc::new(AtomicU64::new(0)),
            closed: AtomicBool::new(false),
        })
    }

    /// Returns the filesystem path to the underlying `redb` file.
    #[inline]
    pub fn db_file(&self) -> &Path {
        &self.db_file
    }

    /// Returns the attached [`MetadataMetrics`] recorder.
    #[inline]
    pub fn metrics(&self) -> &MetadataMetrics {
        &self.metrics
    }

    /// Returns the current DB reopen generation counter (used for stale-iterator checks).
    #[inline]
    pub fn db_generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    /// Forces an in-place safe reopen recovery attempt at the current generation.
    pub fn force_recovery(&self) {
        self.try_recover_db_instance(self.db_generation());
    }

    /// Forces an in-place safe reopen recovery attempt if `self.db_generation() == at_generation`.
    pub fn force_recovery_at(&self, at_generation: u64) {
        self.try_recover_db_instance(at_generation);
    }

    /// Attempts to recover the `redb` instance by closing and safely reopening it without
    /// deleting existing state (matching `RocksDB.tryRecoverDBInstance`).
    fn try_recover_db_instance(&self, failed_generation: u64) {
        if self.is_closed() {
            return;
        }

        let mut guard = self.inner.write();
        let current_gen = self.generation.load(Ordering::Acquire);
        if current_gen != failed_generation {
            info!(
                "Recovery already attempted by another thread (generation {} -> {}); \
                 if DB is still unhealthy, the next operation will retry",
                failed_generation, current_gen
            );
            return;
        }
        if self.is_closed() {
            return;
        }

        // Drop the previous handle before reopening the file lock.
        *guard = None;
        self.generation.fetch_add(1, Ordering::AcqRel);

        match reopen_redb(&self.db_file) {
            Ok(reopened) => {
                *guard = Some(reopened);
                info!(
                    "Recovery DB instance recovered at {}",
                    self.db_file.display()
                );
            }
            Err(err) => {
                error!(
                    "Safe reopen failed for recovery DB at {}: {}",
                    self.db_file.display(),
                    err
                );
            }
        }
    }

    fn with_recovery<T, F>(&self, op: F) -> RecoveryDbResult<T>
    where
        F: FnOnce(&Database) -> RecoveryDbResult<T>,
    {
        if self.is_closed() {
            return Err(RecoveryDbError::Closed);
        }

        let (result, generation) = {
            let guard = self.inner.read();
            if self.is_closed() {
                return Err(RecoveryDbError::Closed);
            }
            let generation = self.generation.load(Ordering::Acquire);
            let db = match guard.as_ref() {
                Some(db) => db,
                None => {
                    return Err(RecoveryDbError::Storage(format!(
                        "recovery DB at {} is unavailable",
                        self.db_file.display()
                    )));
                }
            };
            (op(db), generation)
        };

        if let Err(ref err) = result {
            if self.auto_recovery_enabled && matches!(err, RecoveryDbError::Storage(_)) {
                self.try_recover_db_instance(generation);
            }
        }
        result
    }

    fn put_internal(&self, key: &[u8], value: &[u8], sync: bool) -> RecoveryDbResult<()> {
        self.with_recovery(|db| write_kv_batch(db, &[(key, value)], sync))
    }

    fn put_batch_internal(&self, entries: &[(&[u8], &[u8])], sync: bool) -> RecoveryDbResult<()> {
        self.with_recovery(|db| write_kv_batch(db, entries, sync))
    }

    fn get_internal(&self, key: &[u8]) -> RecoveryDbResult<Option<Vec<u8>>> {
        self.with_recovery(|db| read_kv(db, key))
    }

    fn delete_internal(&self, key: &[u8], sync: bool) -> RecoveryDbResult<()> {
        self.with_recovery(|db| delete_kv_batch(db, &[key], sync))
    }

    fn delete_batch_internal(&self, keys: &[&[u8]], sync: bool) -> RecoveryDbResult<()> {
        self.with_recovery(|db| delete_kv_batch(db, keys, sync))
    }

    fn scan_prefix_internal(&self, prefix: &[u8]) -> RecoveryDbResult<Vec<(Vec<u8>, Vec<u8>)>> {
        self.with_recovery(|db| scan_kv_prefix(db, prefix))
    }
}

impl DB for RedbStore {
    fn backend(&self) -> DBBackend {
        self.backend
    }

    fn put(&self, key: &[u8], value: &[u8]) -> RecoveryDbResult<()> {
        self.metrics
            .on_write(|| self.put_internal(key, value, false))
    }

    fn put_with_sync(&self, key: &[u8], value: &[u8], sync: bool) -> RecoveryDbResult<()> {
        self.metrics
            .on_write(|| self.put_internal(key, value, sync))
    }

    fn put_batch(&self, entries: &[(&[u8], &[u8])], sync: bool) -> RecoveryDbResult<()> {
        if entries.is_empty() {
            return Ok(());
        }
        self.metrics
            .on_write(|| self.put_batch_internal(entries, sync))
    }

    fn get(&self, key: &[u8]) -> RecoveryDbResult<Option<Vec<u8>>> {
        self.metrics.on_read(|| self.get_internal(key))
    }

    fn delete(&self, key: &[u8]) -> RecoveryDbResult<()> {
        self.metrics.on_write(|| self.delete_internal(key, true))
    }

    fn delete_with_sync(&self, key: &[u8], sync: bool) -> RecoveryDbResult<()> {
        self.metrics.on_write(|| self.delete_internal(key, sync))
    }

    fn delete_batch(&self, keys: &[&[u8]], sync: bool) -> RecoveryDbResult<()> {
        if keys.is_empty() {
            return Ok(());
        }
        self.metrics
            .on_write(|| self.delete_batch_internal(keys, sync))
    }

    fn scan_prefix(&self, prefix: &[u8]) -> RecoveryDbResult<Vec<(Vec<u8>, Vec<u8>)>> {
        self.metrics.on_read(|| self.scan_prefix_internal(prefix))
    }

    fn iterator(&self) -> RecoveryDbResult<Box<dyn DBIterator>> {
        if self.is_closed() {
            return Err(RecoveryDbError::Closed);
        }
        let (entries, generation) = {
            let guard = self.inner.read();
            if self.is_closed() {
                return Err(RecoveryDbError::Closed);
            }
            let generation = self.generation.load(Ordering::Acquire);
            let db = guard.as_ref().ok_or_else(|| {
                RecoveryDbError::Storage(format!(
                    "recovery DB at {} is unavailable",
                    self.db_file.display()
                ))
            })?;
            let entries = snapshot_all_kv(db)?;
            (entries, generation)
        };
        Ok(Box::new(RedbIterator::new(
            entries,
            self.metrics.clone(),
            Arc::clone(&self.generation),
            generation,
        )))
    }

    fn close(&self) -> RecoveryDbResult<()> {
        let mut guard = self.inner.write();
        self.closed.store(true, Ordering::Release);
        *guard = None;
        Ok(())
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }
}

// ---------------------------------------------------------------------------
// Low-level redb helpers
// ---------------------------------------------------------------------------

#[inline]
fn configure_write_durability(
    write_txn: &mut redb::WriteTransaction,
    sync: bool,
) -> RecoveryDbResult<()> {
    write_txn
        .set_durability(Durability::Immediate)
        .map_err(|e| RecoveryDbError::Storage(e.to_string()))?;
    write_txn.set_two_phase_commit(sync);
    Ok(())
}

fn reopen_redb(db_file: &Path) -> RecoveryDbResult<Database> {
    if !db_file.exists() {
        return Err(RecoveryDbError::Io(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!("recovery DB path does not exist: {}", db_file.display()),
        )));
    }
    Database::open(db_file).map_err(|e| {
        RecoveryDbError::Storage(format!(
            "failed to reopen recovery DB at {}: {e}",
            db_file.display()
        ))
    })
}

fn open_redb_with_recovery(db_file: &Path) -> RecoveryDbResult<Database> {
    if !db_file.exists() {
        info!("Creating state database at {}", db_file.display());
        let db = Database::create(db_file).map_err(|e| {
            RecoveryDbError::Storage(format!(
                "unable to create state store at {}: {e}",
                db_file.display()
            ))
        })?;
        ensure_table_initialized(&db)?;
        return Ok(db);
    }

    if db_file.is_dir() {
        error!(
            "Recovery DB path {} is a directory rather than a redb file; \
             removing and recreating fresh state store",
            db_file.display()
        );
        fs::remove_dir_all(db_file)?;
        let db = Database::create(db_file).map_err(|e| {
            RecoveryDbError::Storage(format!(
                "unable to recreate state store at {}: {e}",
                db_file.display()
            ))
        })?;
        ensure_table_initialized(&db)?;
        return Ok(db);
    }

    match Database::open(db_file) {
        Ok(db) => {
            ensure_table_initialized(&db)?;
            Ok(db)
        }
        Err(open_err) => {
            // The DB file appears corrupt. Blow it away and create a new one so the worker can
            // continue serving new applications, matching RocksDBProvider.initRockDB.
            error!(
                "Error opening recovery DB file {}: {}. Creating new file, will not be able to \
                 recover state for existing applications",
                db_file.display(),
                open_err
            );
            if let Err(rm_err) = fs::remove_file(db_file) {
                warn!(
                    "Error deleting corrupt recovery DB file {}: {}",
                    db_file.display(),
                    rm_err
                );
            }
            let db = Database::create(db_file).map_err(|e| {
                RecoveryDbError::Storage(format!(
                    "unable to create state store at {} after corruption reset: {e}",
                    db_file.display()
                ))
            })?;
            ensure_table_initialized(&db)?;
            Ok(db)
        }
    }
}

fn ensure_table_initialized(db: &Database) -> RecoveryDbResult<()> {
    let read_txn = db
        .begin_read()
        .map_err(|e| RecoveryDbError::Storage(e.to_string()))?;
    if read_txn.open_table(KV_TABLE).is_ok() {
        return Ok(());
    }
    drop(read_txn);

    let mut write_txn = db
        .begin_write()
        .map_err(|e| RecoveryDbError::Storage(e.to_string()))?;
    configure_write_durability(&mut write_txn, true)?;
    {
        let _table = write_txn
            .open_table(KV_TABLE)
            .map_err(|e| RecoveryDbError::Storage(e.to_string()))?;
    }
    write_txn
        .commit()
        .map_err(|e| RecoveryDbError::Storage(e.to_string()))?;
    Ok(())
}

/// Checks the persisted [`StoreVersion`] against `new_version`, failing on major version
/// mismatch and updating the stored version on compatible opens.
///
/// Mirrors `RocksDBProvider.checkVersion` / `LevelDBProvider.checkVersion`.
pub fn check_version(db: &Database, new_version: StoreVersion) -> RecoveryDbResult<()> {
    match read_kv(db, StoreVersion::KEY)? {
        None => store_version(db, new_version),
        Some(bytes) => {
            let found = StoreVersion::from_bytes(&bytes)?;
            if !found.is_compatible_with(new_version) {
                return Err(RecoveryDbError::IncompatibleVersion {
                    found,
                    expected: new_version,
                });
            }
            store_version(db, new_version)
        }
    }
}

/// Persists `version` under [`StoreVersion::KEY`] with `Durability::Immediate`.
pub fn store_version(db: &Database, version: StoreVersion) -> RecoveryDbResult<()> {
    let encoded = version.to_bytes();
    write_kv_batch(db, &[(StoreVersion::KEY, encoded.as_slice())], true)
}

fn write_kv_batch(db: &Database, entries: &[(&[u8], &[u8])], sync: bool) -> RecoveryDbResult<()> {
    let mut write_txn = db
        .begin_write()
        .map_err(|e| RecoveryDbError::Storage(e.to_string()))?;
    configure_write_durability(&mut write_txn, sync)?;
    {
        let mut table = write_txn
            .open_table(KV_TABLE)
            .map_err(|e| RecoveryDbError::Storage(e.to_string()))?;
        for &(key, value) in entries {
            table
                .insert(key, value)
                .map_err(|e| RecoveryDbError::Storage(e.to_string()))?;
        }
    }
    write_txn
        .commit()
        .map_err(|e| RecoveryDbError::Storage(e.to_string()))?;
    Ok(())
}

fn delete_kv_batch(db: &Database, keys: &[&[u8]], sync: bool) -> RecoveryDbResult<()> {
    let mut write_txn = db
        .begin_write()
        .map_err(|e| RecoveryDbError::Storage(e.to_string()))?;
    configure_write_durability(&mut write_txn, sync)?;
    {
        let mut table = write_txn
            .open_table(KV_TABLE)
            .map_err(|e| RecoveryDbError::Storage(e.to_string()))?;
        for &key in keys {
            table
                .remove(key)
                .map_err(|e| RecoveryDbError::Storage(e.to_string()))?;
        }
    }
    write_txn
        .commit()
        .map_err(|e| RecoveryDbError::Storage(e.to_string()))?;
    Ok(())
}

fn read_kv(db: &Database, key: &[u8]) -> RecoveryDbResult<Option<Vec<u8>>> {
    let read_txn = db
        .begin_read()
        .map_err(|e| RecoveryDbError::Storage(e.to_string()))?;
    let table = match read_txn.open_table(KV_TABLE) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(err) => return Err(RecoveryDbError::Storage(err.to_string())),
    };
    let val = table
        .get(key)
        .map_err(|e| RecoveryDbError::Storage(e.to_string()))?;
    Ok(val.map(|guard| guard.value().to_vec()))
}

fn snapshot_all_kv(db: &Database) -> RecoveryDbResult<Vec<(Vec<u8>, Vec<u8>)>> {
    let read_txn = db
        .begin_read()
        .map_err(|e| RecoveryDbError::Storage(e.to_string()))?;
    let table = match read_txn.open_table(KV_TABLE) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
        Err(err) => return Err(RecoveryDbError::Storage(err.to_string())),
    };
    let mut entries = Vec::new();
    let iter = table
        .iter()
        .map_err(|e| RecoveryDbError::Storage(e.to_string()))?;
    for item in iter {
        let (k, v) = item.map_err(|e| RecoveryDbError::Storage(e.to_string()))?;
        entries.push((k.value().to_vec(), v.value().to_vec()));
    }
    Ok(entries)
}

fn scan_kv_prefix(db: &Database, prefix: &[u8]) -> RecoveryDbResult<Vec<(Vec<u8>, Vec<u8>)>> {
    let read_txn = db
        .begin_read()
        .map_err(|e| RecoveryDbError::Storage(e.to_string()))?;
    let table = match read_txn.open_table(KV_TABLE) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
        Err(err) => return Err(RecoveryDbError::Storage(err.to_string())),
    };
    let mut entries = Vec::new();
    let range = table
        .range(prefix..)
        .map_err(|e| RecoveryDbError::Storage(e.to_string()))?;
    for item in range {
        let (k, v) = item.map_err(|e| RecoveryDbError::Storage(e.to_string()))?;
        let key_bytes = k.value();
        if !key_bytes.starts_with(prefix) {
            break;
        }
        entries.push((key_bytes.to_vec(), v.value().to_vec()));
    }
    Ok(entries)
}

// ---------------------------------------------------------------------------
// DBProvider (DBProvider.java)
// ---------------------------------------------------------------------------

/// Factory for opening crash-recovery metadata databases strictly under
/// `celeborn.worker.graceful.shutdown.recoverPath`.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.shuffledb.DBProvider`.
pub struct DBProvider;

impl DBProvider {
    /// Resolves `(DBBackend, PathBuf)` for `prefix` strictly under
    /// `celeborn.worker.graceful.shutdown.recoverPath`, validating that the target path
    /// cannot escape `recoverPath` and does not reside inside `celeborn.worker.storage.dirs`.
    pub fn resolve_db_file(
        conf: &CelebornConf,
        prefix: &str,
    ) -> RecoveryDbResult<(DBBackend, PathBuf)> {
        if prefix.is_empty()
            || prefix.contains('/')
            || prefix.contains('\\')
            || prefix.contains("..")
        {
            return Err(RecoveryDbError::InvalidRecoverPath(format!(
                "invalid recovery DB file prefix '{prefix}'"
            )));
        }

        let recover_path_str = conf.worker_graceful_shutdown_recover_path()?;
        if recover_path_str.trim().is_empty() {
            return Err(RecoveryDbError::InvalidRecoverPath(
                "celeborn.worker.graceful.shutdown.recoverPath must not be empty".to_string(),
            ));
        }

        let recover_dir = PathBuf::from(recover_path_str.trim());
        validate_not_in_storage_dirs(&recover_dir, conf)?;

        let backend_name = conf.worker_graceful_shutdown_recover_db_backend()?;
        let db_backend = DBBackend::by_name(&backend_name)?;
        let db_file = recover_dir.join(db_backend.file_name(prefix));
        validate_not_in_storage_dirs(&db_file, conf)?;

        // Confirm normalized db_file stays strictly inside normalized recover_dir.
        let norm_dir = normalize_path(&recover_dir);
        let norm_file = normalize_path(&db_file);
        if !norm_file.starts_with(&norm_dir) || norm_file == norm_dir {
            return Err(RecoveryDbError::InvalidRecoverPath(format!(
                "resolved recovery DB file '{}' escapes recoverPath '{}'",
                db_file.display(),
                recover_dir.display()
            )));
        }

        Ok((db_backend, db_file))
    }

    /// Initializes a recovery [`RedbStore`] at an explicit `db_file` path.
    ///
    /// Mirrors `DBProvider.initDB(DBBackend, File, StoreVersion, AbstractSource, CelebornConf)`.
    pub fn init_db(
        db_backend: DBBackend,
        db_file: &Path,
        version: StoreVersion,
        source: Option<MetadataMetricsSource>,
        conf: &CelebornConf,
    ) -> RecoveryDbResult<Arc<RedbStore>> {
        if db_backend == DBBackend::LevelDb {
            warn!("The LEVELDB is deprecated. Please use ROCKSDB instead.");
        }
        let store = RedbStore::open_or_create(db_file, version, db_backend, source, conf)?;
        Ok(Arc::new(store))
    }

    /// Resolves the recovery file for `prefix` strictly under
    /// `celeborn.worker.graceful.shutdown.recoverPath` and initializes a [`RedbStore`].
    pub fn init_db_from_conf(
        prefix: &str,
        version: StoreVersion,
        source: Option<MetadataMetricsSource>,
        conf: &CelebornConf,
    ) -> RecoveryDbResult<(Arc<RedbStore>, PathBuf)> {
        let (db_backend, db_file) = Self::resolve_db_file(conf, prefix)?;
        let store = Self::init_db(db_backend, &db_file, version, source, conf)?;
        Ok((store, db_file))
    }
}

// ---------------------------------------------------------------------------
// Delete Failure Handling Outcome
// ---------------------------------------------------------------------------

/// Result of applying `celeborn.worker.graceful.shutdown.dbDeleteFailurePolicy` when
/// deleting expired shuffle entries from the recovery DB.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeleteFailureOutcome {
    /// All requested deletions succeeded.
    Succeeded,
    /// One or more deletions failed and were ignored under `DbDeleteFailurePolicy::Ignore`.
    Ignored { failed_keys: Vec<String> },
    /// A deletion failed under `DbDeleteFailurePolicy::Exit`; caller should initiate
    /// graceful worker exit (kept non-fatal inside library code for testability).
    ExitRequested { shuffle_key: String, reason: String },
}

// ---------------------------------------------------------------------------
// CommittedFileInfoStore (StorageManager recovery DB wrapper)
// ---------------------------------------------------------------------------

/// High-level crash-recovery metadata store for committed reduce and map partition
/// [`DiskFileInfo`] maps (`shuffleKey -> (fileName -> DiskFileInfo)`).
///
/// Honors:
/// - `celeborn.worker.graceful.shutdown.recoverPath` (never inside `storage.dirs`)
/// - `celeborn.worker.graceful.shutdown.saveCommittedFileInfo.interval`
/// - `celeborn.worker.graceful.shutdown.saveCommittedFileInfo.sync`
/// - `celeborn.worker.graceful.shutdown.dbDeleteFailurePolicy`
pub struct CommittedFileInfoStore {
    db: Arc<RedbStore>,
    db_file: PathBuf,
    save_interval: Duration,
    save_sync: bool,
    delete_failure_policy: DbDeleteFailurePolicy,
}

impl fmt::Debug for CommittedFileInfoStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CommittedFileInfoStore")
            .field("db_file", &self.db_file)
            .field("save_interval", &self.save_interval)
            .field("save_sync", &self.save_sync)
            .field("delete_failure_policy", &self.delete_failure_policy)
            .finish()
    }
}

impl CommittedFileInfoStore {
    /// Opens or creates the committed file-info recovery DB strictly under
    /// `celeborn.worker.graceful.shutdown.recoverPath` using the `"recovery"` prefix.
    pub fn open_from_conf(
        conf: &CelebornConf,
        source: Option<MetadataMetricsSource>,
    ) -> RecoveryDbResult<Self> {
        let (db, db_file) = DBProvider::init_db_from_conf(
            ShuffleRecoverHelper::RECOVERY_FILE_NAME_PREFIX,
            ShuffleRecoverHelper::CURRENT_VERSION,
            source,
            conf,
        )?;
        let interval_ms = conf
            .worker_graceful_shutdown_save_committed_file_info_interval()?
            .max(1) as u64;
        let save_sync = conf.worker_graceful_shutdown_save_committed_file_info_sync()?;
        let delete_failure_policy = conf.worker_graceful_shutdown_db_delete_failure_policy()?;

        Ok(Self {
            db,
            db_file,
            save_interval: Duration::from_millis(interval_ms),
            save_sync,
            delete_failure_policy,
        })
    }

    /// Returns a shared handle to the underlying [`RedbStore`].
    #[inline]
    pub fn db(&self) -> &Arc<RedbStore> {
        &self.db
    }

    /// Returns the filesystem path to the underlying `redb` database file.
    #[inline]
    pub fn db_file(&self) -> &Path {
        &self.db_file
    }

    /// Returns the configured periodic flush interval (`saveCommittedFileInfo.interval`).
    #[inline]
    pub fn save_interval(&self) -> Duration {
        self.save_interval
    }

    /// Returns whether periodic flushes use `Durability::Immediate` (`saveCommittedFileInfo.sync`).
    #[inline]
    pub fn save_sync(&self) -> bool {
        self.save_sync
    }

    /// Returns the configured delete failure policy (`dbDeleteFailurePolicy`).
    #[inline]
    pub fn delete_failure_policy(&self) -> DbDeleteFailurePolicy {
        self.delete_failure_policy
    }

    /// Reloads all persisted committed reduce and map partition [`DiskFileInfo`] maps.
    ///
    /// Corrupt individual shuffle entries are logged and skipped without aborting reload
    /// of other valid shuffles. When `delete_after_reload` is `true`, each reloaded entry
    /// is removed from the DB (matching Java `StorageManager.reloadAndCleanFileInfos`);
    /// when `false`, entries remain durably stored until explicitly deleted on shuffle expiry,
    /// protecting against an immediate second `SIGKILL` prior to the next flush cycle.
    pub fn reload_committed_file_infos(
        &self,
        mount_points: Option<&HashSet<String>>,
        delete_after_reload: bool,
    ) -> RecoveryDbResult<HashMap<String, HashMap<String, DiskFileInfo>>> {
        let mut reloaded = HashMap::new();
        let mut keys_to_delete = Vec::new();
        let mut iter = self.db.iterator()?;
        iter.seek(ShuffleRecoverHelper::SHUFFLE_KEY_PREFIX_BYTES)?;

        while let Some((raw_key, raw_value)) = iter.next_entry()? {
            if !raw_key.starts_with(ShuffleRecoverHelper::SHUFFLE_KEY_PREFIX_BYTES) {
                break;
            }
            let shuffle_key = match ShuffleRecoverHelper::parse_db_shuffle_key_bytes(&raw_key) {
                Ok(key) => key,
                Err(err) => {
                    error!("Skipping malformed shuffle key in recovery DB: {err}");
                    continue;
                }
            };
            match PbSerDeUtils::from_pb_file_info_map(&raw_value, mount_points) {
                Ok(files) => {
                    debug!(
                        "Reload recovery DB: {} -> {} file(s)",
                        shuffle_key,
                        files.len()
                    );
                    reloaded.insert(shuffle_key, files);
                    if delete_after_reload {
                        keys_to_delete.push(raw_key);
                    }
                }
                Err(err) => {
                    error!(
                        "Reload recovery DB for shuffle {} failed: {}",
                        shuffle_key, err
                    );
                }
            }
        }
        iter.close()?;

        if !keys_to_delete.is_empty() {
            let key_refs: Vec<&[u8]> = keys_to_delete.iter().map(Vec::as_slice).collect();
            self.db.delete_batch(&key_refs, true)?;
        }

        Ok(reloaded)
    }

    /// Persists committed file infos for a single shuffle atomically.
    ///
    /// Accepts either owned `DiskFileInfo` or shared `Arc<DiskFileInfo>` values.
    /// Uses `sync_override` if provided, otherwise falls back to `saveCommittedFileInfo.sync`.
    pub fn save_shuffle<T: Borrow<DiskFileInfo>>(
        &self,
        shuffle_key: &str,
        files: &HashMap<String, T>,
        sync_override: Option<bool>,
    ) -> RecoveryDbResult<()> {
        let key = ShuffleRecoverHelper::db_shuffle_key(shuffle_key);
        let value = encode_disk_file_info_map(files);
        let sync = sync_override.unwrap_or(self.save_sync);
        self.db.put_with_sync(&key, &value, sync)
    }

    /// Persists all committed file infos across all shuffles in a single atomic transaction.
    ///
    /// Accepts either owned `DiskFileInfo` or shared `Arc<DiskFileInfo>` values.
    pub fn save_all<T: Borrow<DiskFileInfo>>(
        &self,
        all_committed: &HashMap<String, HashMap<String, T>>,
        sync: bool,
    ) -> RecoveryDbResult<()> {
        if all_committed.is_empty() {
            return Ok(());
        }
        let encoded: Vec<(Vec<u8>, Vec<u8>)> = all_committed
            .iter()
            .map(|(shuffle_key, files)| {
                (
                    ShuffleRecoverHelper::db_shuffle_key(shuffle_key),
                    encode_disk_file_info_map(files),
                )
            })
            .collect();
        let refs: Vec<(&[u8], &[u8])> = encoded
            .iter()
            .map(|(k, v)| (k.as_slice(), v.as_slice()))
            .collect();
        self.db.put_batch(&refs, sync)
    }

    /// Safely deletes a single expired shuffle key from the recovery DB with `Durability::Immediate`,
    /// enforcing `celeborn.worker.graceful.shutdown.dbDeleteFailurePolicy`.
    pub fn delete_shuffle(&self, shuffle_key: &str) -> RecoveryDbResult<DeleteFailureOutcome> {
        let db_key = ShuffleRecoverHelper::db_shuffle_key(shuffle_key);
        match self.db.delete(&db_key) {
            Ok(()) => Ok(DeleteFailureOutcome::Succeeded),
            Err(err) => self.handle_delete_failure(err, shuffle_key),
        }
    }

    /// Safely deletes a batch of expired shuffle keys from the recovery DB with
    /// `Durability::Immediate`, enforcing `celeborn.worker.graceful.shutdown.dbDeleteFailurePolicy`.
    pub fn delete_expired_shuffles<I, S>(
        &self,
        expired_shuffle_keys: I,
    ) -> RecoveryDbResult<DeleteFailureOutcome>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let keys: Vec<String> = expired_shuffle_keys
            .into_iter()
            .map(|s| s.as_ref().to_string())
            .collect();
        if keys.is_empty() {
            return Ok(DeleteFailureOutcome::Succeeded);
        }

        // Attempt a single atomic batch delete first for efficiency and SIGKILL consistency.
        let encoded_keys: Vec<Vec<u8>> = keys
            .iter()
            .map(|k| ShuffleRecoverHelper::db_shuffle_key(k))
            .collect();
        let key_refs: Vec<&[u8]> = encoded_keys.iter().map(Vec::as_slice).collect();
        if self.db.delete_batch(&key_refs, true).is_ok() {
            return Ok(DeleteFailureOutcome::Succeeded);
        }

        // Fall back to per-key deletion so policy handling reports exact failing shuffle keys.
        let mut ignored = Vec::new();
        for (shuffle_key, raw_key) in keys.iter().zip(encoded_keys.iter()) {
            if let Err(err) = self.db.delete(raw_key) {
                match self.handle_delete_failure(err, shuffle_key)? {
                    DeleteFailureOutcome::Succeeded => {}
                    DeleteFailureOutcome::Ignored { failed_keys } => {
                        ignored.extend(failed_keys);
                    }
                    exit @ DeleteFailureOutcome::ExitRequested { .. } => {
                        return Ok(exit);
                    }
                }
            }
        }

        if ignored.is_empty() {
            Ok(DeleteFailureOutcome::Succeeded)
        } else {
            Ok(DeleteFailureOutcome::Ignored {
                failed_keys: ignored,
            })
        }
    }

    fn handle_delete_failure(
        &self,
        err: RecoveryDbError,
        shuffle_key: &str,
    ) -> RecoveryDbResult<DeleteFailureOutcome> {
        error!(
            "Failed to delete recovery DB entry for shuffle key {}: {}",
            shuffle_key, err
        );
        match self.delete_failure_policy {
            DbDeleteFailurePolicy::Throw => Err(err),
            DbDeleteFailurePolicy::Ignore => {
                warn!(
                    "DB delete failed for shuffle key {}, ignoring error and continuing execution",
                    shuffle_key
                );
                Ok(DeleteFailureOutcome::Ignored {
                    failed_keys: vec![shuffle_key.to_string()],
                })
            }
            DbDeleteFailurePolicy::Exit => {
                error!(
                    "Triggering graceful shutdown due to DB delete failure for shuffle key {}",
                    shuffle_key
                );
                Ok(DeleteFailureOutcome::ExitRequested {
                    shuffle_key: shuffle_key.to_string(),
                    reason: err.to_string(),
                })
            }
        }
    }

    /// Spawns a periodic Tokio background task that flushes the snapshot returned by
    /// `snapshot_provider` every `saveCommittedFileInfo.interval` with `saveCommittedFileInfo.sync`.
    ///
    /// Call [`CommittedFileInfoSaverHandle::shutdown_and_flush`] during graceful shutdown to stop
    /// the background loop and execute a final `sync = true` write-through commit.
    pub fn start_periodic_saver<F>(
        self: &Arc<Self>,
        snapshot_provider: F,
    ) -> CommittedFileInfoSaverHandle
    where
        F: Fn() -> CommittedFileInfoSnapshot + Send + Sync + 'static,
    {
        let store = Arc::clone(self);
        let provider: Arc<SnapshotProvider> = Arc::new(snapshot_provider);
        let provider_for_task = Arc::clone(&provider);
        let flush_notify = Arc::new(Notify::new());
        let flush_notify_for_task = Arc::clone(&flush_notify);
        let (stop_tx, mut stop_rx) = oneshot::channel::<()>();

        let handle = tokio::spawn(async move {
            let interval = store.save_interval;
            let sync = store.save_sync;
            loop {
                tokio::select! {
                    _ = &mut stop_rx => {
                        break;
                    }
                    _ = flush_notify_for_task.notified() => {
                        let snapshot = provider_for_task();
                        if !snapshot.is_empty() {
                            if let Err(err) = store.save_all(&snapshot, sync) {
                                error!("On-demand save of committed file infos failed: {err}");
                            }
                        }
                    }
                    _ = tokio::time::sleep(interval) => {
                        let snapshot = provider_for_task();
                        if !snapshot.is_empty() {
                            debug!(
                                "Save committed fileinfo with {} shuffle keys (sync={})",
                                snapshot.len(),
                                sync
                            );
                            if let Err(err) = store.save_all(&snapshot, sync) {
                                error!("Periodic save of committed file infos failed: {err}");
                            }
                        }
                    }
                }
            }
        });

        CommittedFileInfoSaverHandle {
            store: Arc::clone(self),
            provider,
            flush_notify,
            stop_tx: Some(stop_tx),
            join_handle: Some(handle),
        }
    }

    /// Closes the underlying recovery DB cleanly, preserving the file on disk for restart recovery.
    pub fn close(&self) -> RecoveryDbResult<()> {
        self.db.close()
    }

    /// Closes the underlying recovery DB and removes the database file (non-graceful shutdown).
    pub fn close_and_delete(&self) -> RecoveryDbResult<()> {
        self.db.close()?;
        if self.db_file.exists() {
            fs::remove_file(&self.db_file)?;
        }
        Ok(())
    }
}

fn encode_disk_file_info_map<T: Borrow<DiskFileInfo>>(files: &HashMap<String, T>) -> Vec<u8> {
    let values = files
        .iter()
        .map(|(k, v)| (k.clone(), v.borrow().to_pb()))
        .collect();
    PbFileInfoMap { values }.encode_to_vec()
}

/// Snapshot of all committed partition file infos (`shuffleKey -> (fileName -> DiskFileInfo)`).
pub type CommittedFileInfoSnapshot = HashMap<String, HashMap<String, Arc<DiskFileInfo>>>;

type SnapshotProvider = dyn Fn() -> CommittedFileInfoSnapshot + Send + Sync;

/// Lifecycle handle for the periodic committed-file-info saver task.
pub struct CommittedFileInfoSaverHandle {
    store: Arc<CommittedFileInfoStore>,
    provider: Arc<SnapshotProvider>,
    flush_notify: Arc<Notify>,
    stop_tx: Option<oneshot::Sender<()>>,
    join_handle: Option<JoinHandle<()>>,
}

impl CommittedFileInfoSaverHandle {
    /// Signals the background saver task to flush promptly.
    pub fn trigger_flush(&self) {
        self.flush_notify.notify_one();
    }

    /// Immediately writes the current committed snapshot to `redb` with the given `sync` setting.
    pub fn flush_now(&self, sync: bool) -> RecoveryDbResult<()> {
        let snapshot = (self.provider)();
        self.store.save_all(&snapshot, sync)
    }

    /// Stops the periodic background task (waiting up to `save_interval`) and performs a final
    /// `sync = true` (`Durability::Immediate`) write-through commit of all committed file infos.
    ///
    /// Mirrors `StorageManager.saveAllCommittedFileInfosToDB`.
    pub async fn shutdown_and_flush(mut self) -> RecoveryDbResult<()> {
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.join_handle.take() {
            let _ = tokio::time::timeout(self.store.save_interval, handle).await;
        }
        let snapshot = (self.provider)();
        self.store.save_all(&snapshot, true)
    }
}

impl Drop for CommittedFileInfoSaverHandle {
    fn drop(&mut self) {
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.join_handle.take() {
            handle.abort();
        }
    }
}

// ---------------------------------------------------------------------------
// SortedShuffleFilesStore (PartitionFilesSorter recovery DB wrapper)
// ---------------------------------------------------------------------------

/// High-level crash-recovery metadata store for sorted partition file sets
/// (`shuffleKey -> Set<fileId>`), mirroring `PartitionFilesSorter`'s `sortedFilesDb`.
pub struct SortedShuffleFilesStore {
    db: Arc<RedbStore>,
    db_file: PathBuf,
    save_sync: bool,
}

impl fmt::Debug for SortedShuffleFilesStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SortedShuffleFilesStore")
            .field("db_file", &self.db_file)
            .field("save_sync", &self.save_sync)
            .finish()
    }
}

impl SortedShuffleFilesStore {
    /// Opens or creates the sorted-files recovery DB strictly under
    /// `celeborn.worker.graceful.shutdown.recoverPath` using the `"sortedFiles"` prefix.
    pub fn open_from_conf(
        conf: &CelebornConf,
        source: Option<MetadataMetricsSource>,
    ) -> RecoveryDbResult<Self> {
        let (db, db_file) = DBProvider::init_db_from_conf(
            ShuffleRecoverHelper::RECOVERY_SORTED_FILES_FILE_NAME_PREFIX,
            ShuffleRecoverHelper::CURRENT_VERSION,
            source,
            conf,
        )?;
        let save_sync = conf.worker_graceful_shutdown_save_committed_file_info_sync()?;
        Ok(Self {
            db,
            db_file,
            save_sync,
        })
    }

    /// Returns a shared handle to the underlying [`RedbStore`].
    #[inline]
    pub fn db(&self) -> &Arc<RedbStore> {
        &self.db
    }

    /// Returns the filesystem path to the underlying `redb` database file.
    #[inline]
    pub fn db_file(&self) -> &Path {
        &self.db_file
    }

    /// Reloads all persisted sorted shuffle file sets (`shuffleKey -> Set<fileId>`).
    ///
    /// Corrupt individual shuffle entries are logged and skipped. When `delete_after_reload`
    /// is `true`, reloaded keys are deleted from the DB (matching Java
    /// `PartitionFilesSorter.reloadAndCleanSortedShuffleFiles`).
    pub fn reload_sorted_files(
        &self,
        delete_after_reload: bool,
    ) -> RecoveryDbResult<HashMap<String, HashSet<String>>> {
        let mut reloaded = HashMap::new();
        let mut keys_to_delete = Vec::new();
        let mut iter = self.db.iterator()?;
        iter.seek(ShuffleRecoverHelper::SHUFFLE_KEY_PREFIX_BYTES)?;

        while let Some((raw_key, raw_value)) = iter.next_entry()? {
            if !raw_key.starts_with(ShuffleRecoverHelper::SHUFFLE_KEY_PREFIX_BYTES) {
                break;
            }
            let shuffle_key = match ShuffleRecoverHelper::parse_db_shuffle_key_bytes(&raw_key) {
                Ok(key) => key,
                Err(err) => {
                    error!("Skipping malformed sorted-files shuffle key: {err}");
                    continue;
                }
            };
            match PbSerDeUtils::from_pb_sorted_shuffle_file_set(&raw_value) {
                Ok(files) => {
                    debug!(
                        "Reload sorted files DB: {} -> {} file(s)",
                        shuffle_key,
                        files.len()
                    );
                    reloaded.insert(shuffle_key, files);
                    if delete_after_reload {
                        keys_to_delete.push(raw_key);
                    }
                }
                Err(err) => {
                    error!(
                        "Reload sorted files DB for shuffle {} failed: {}",
                        shuffle_key, err
                    );
                }
            }
        }
        iter.close()?;

        if !keys_to_delete.is_empty() {
            let key_refs: Vec<&[u8]> = keys_to_delete.iter().map(Vec::as_slice).collect();
            self.db.delete_batch(&key_refs, true)?;
        }

        Ok(reloaded)
    }

    /// Persists the sorted file ID set for a single shuffle atomically.
    pub fn save_sorted_files(
        &self,
        shuffle_key: &str,
        files: &HashSet<String>,
        sync_override: Option<bool>,
    ) -> RecoveryDbResult<()> {
        let key = ShuffleRecoverHelper::db_shuffle_key(shuffle_key);
        let value = PbSerDeUtils::to_pb_sorted_shuffle_file_set(files);
        let sync = sync_override.unwrap_or(self.save_sync);
        self.db.put_with_sync(&key, &value, sync)
    }

    /// Persists all sorted shuffle file sets in a single atomic transaction.
    ///
    /// Mirrors `PartitionFilesSorter.updateSortedShuffleFilesInDB`.
    pub fn save_all_sorted_files(
        &self,
        all_sorted: &HashMap<String, HashSet<String>>,
        sync: bool,
    ) -> RecoveryDbResult<()> {
        if all_sorted.is_empty() {
            return Ok(());
        }
        let encoded: Vec<(Vec<u8>, Vec<u8>)> = all_sorted
            .iter()
            .map(|(shuffle_key, files)| {
                (
                    ShuffleRecoverHelper::db_shuffle_key(shuffle_key),
                    PbSerDeUtils::to_pb_sorted_shuffle_file_set(files),
                )
            })
            .collect();
        let refs: Vec<(&[u8], &[u8])> = encoded
            .iter()
            .map(|(k, v)| (k.as_slice(), v.as_slice()))
            .collect();
        self.db.put_batch(&refs, sync)
    }

    /// Deletes a single expired shuffle key from the sorted-files recovery DB with
    /// `Durability::Immediate`.
    pub fn delete_shuffle(&self, shuffle_key: &str) -> RecoveryDbResult<()> {
        let key = ShuffleRecoverHelper::db_shuffle_key(shuffle_key);
        self.db.delete(&key)
    }

    /// Atomically deletes a set of expired shuffle keys from the sorted-files recovery DB
    /// with `Durability::Immediate`.
    pub fn delete_expired_shuffles<I, S>(&self, expired_shuffle_keys: I) -> RecoveryDbResult<()>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let encoded: Vec<Vec<u8>> = expired_shuffle_keys
            .into_iter()
            .map(|k| ShuffleRecoverHelper::db_shuffle_key(k.as_ref()))
            .collect();
        if encoded.is_empty() {
            return Ok(());
        }
        let refs: Vec<&[u8]> = encoded.iter().map(Vec::as_slice).collect();
        self.db.delete_batch(&refs, true)
    }

    /// Closes the sorted-files recovery DB cleanly, preserving the file for restart recovery.
    pub fn close(&self) -> RecoveryDbResult<()> {
        self.db.close()
    }

    /// Closes the sorted-files recovery DB and deletes its file (non-graceful shutdown).
    pub fn close_and_delete(&self) -> RecoveryDbResult<()> {
        self.db.close()?;
        if self.db_file.exists() {
            fs::remove_file(&self.db_file)?;
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Unit Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    use crate::proto::domain::{StorageType, UserIdentifier};
    use crate::proto::file_meta::{FileMeta, MapFileMeta, ReduceFileMeta, SegmentIndex};
    use tempfile::TempDir;

    fn test_conf(recover_dir: &Path, storage_dir: &Path) -> CelebornConf {
        let conf = CelebornConf::new();
        conf.set("celeborn.worker.graceful.shutdown.enabled", "true")
            .unwrap();
        conf.set(
            "celeborn.worker.graceful.shutdown.recoverPath",
            recover_dir.to_string_lossy().as_ref(),
        )
        .unwrap();
        conf.set(
            "celeborn.worker.storage.dirs",
            storage_dir.to_string_lossy().as_ref(),
        )
        .unwrap();
        conf
    }

    fn make_reduce_file_info(path: &str, bytes_flushed: i64, chunks: &[i64]) -> DiskFileInfo {
        let user = UserIdentifier::new("tenant-a", "alice").unwrap();
        let meta = ReduceFileMeta::with_offsets_and_chunk_size(chunks.to_vec(), 8 * 1024 * 1024);
        let info = DiskFileInfo::new(
            user,
            true,
            FileMeta::Reduce(meta),
            path.to_string(),
            StorageType::Ssd,
        );
        info.update_bytes_flushed(bytes_flushed);
        info
    }

    fn make_map_file_info(path: &str, bytes_flushed: i64) -> DiskFileInfo {
        let user = UserIdentifier::new("tenant-b", "bob").unwrap();
        let mut writing_segments = HashMap::new();
        writing_segments.insert(0, 2);
        writing_segments.insert(1, 0);
        let mut seg0 = HashMap::new();
        seg0.insert(0, 0);
        seg0.insert(4, 1);
        let mut seg1 = HashMap::new();
        seg1.insert(0, 0);
        let meta = MapFileMeta::with_segments(
            32 * 1024,
            2,
            true,
            writing_segments,
            vec![SegmentIndex::from_map(seg0), SegmentIndex::from_map(seg1)],
        );
        let info = DiskFileInfo::new(
            user,
            false,
            FileMeta::Map(meta),
            path.to_string(),
            StorageType::Hdd,
        );
        info.update_bytes_flushed(bytes_flushed);
        info
    }

    #[test]
    fn test_store_version_serde_and_display() {
        let v = StoreVersion::new(1, 2);
        assert_eq!(v.to_string(), "StoreVersion[1.2]");
        let encoded = v.to_bytes();
        let decoded = StoreVersion::from_bytes(&encoded).unwrap();
        assert_eq!(decoded, v);
        assert!(v.is_compatible_with(StoreVersion::new(1, 0)));
        assert!(v.is_compatible_with(StoreVersion::new(1, 9)));
        assert!(!v.is_compatible_with(StoreVersion::new(2, 0)));
    }

    #[test]
    fn test_db_backend_parsing_and_file_names() {
        assert_eq!(DBBackend::by_name("rocksdb").unwrap(), DBBackend::RocksDb);
        assert_eq!(DBBackend::by_name("ROCKSDB").unwrap(), DBBackend::RocksDb);
        assert_eq!(DBBackend::by_name("leveldb").unwrap(), DBBackend::LevelDb);
        assert_eq!(DBBackend::by_name("LevelDB").unwrap(), DBBackend::LevelDb);
        assert!(DBBackend::by_name("sqlite").is_err());

        assert_eq!(DBBackend::RocksDb.file_name("recovery"), "recovery.rdb");
        assert_eq!(DBBackend::LevelDb.file_name("recovery"), "recovery.ldb");
        assert_eq!(
            DBBackend::RocksDb.file_name("sortedFiles"),
            "sortedFiles.rdb"
        );
    }

    #[test]
    fn test_shuffle_recover_helper_key_codec() {
        let encoded = ShuffleRecoverHelper::db_shuffle_key("app-123-0");
        assert_eq!(encoded, b"SHUFFLE-KEY;app-123-0");
        assert!(ShuffleRecoverHelper::is_shuffle_key(&encoded));
        assert_eq!(
            ShuffleRecoverHelper::parse_db_shuffle_key_bytes(&encoded).unwrap(),
            "app-123-0"
        );
        assert!(ShuffleRecoverHelper::parse_db_shuffle_key("OTHER;app-1").is_err());
        assert!(ShuffleRecoverHelper::parse_db_shuffle_key("SHUFFLE-KEY").is_err());
        assert!(ShuffleRecoverHelper::parse_db_shuffle_key("SHUFFLE-KEYxapp-1").is_err());
        assert!(ShuffleRecoverHelper::parse_db_shuffle_key_bytes(&[0xff, 0xfe]).is_err());
    }

    #[test]
    fn test_recover_path_strictly_outside_storage_dirs() {
        let tmp = TempDir::new().unwrap();
        let storage_dir = tmp.path().join("storage_disk0");
        fs::create_dir_all(&storage_dir).unwrap();

        // Placing recoverPath directly inside storage_dirs must fail.
        let nested_recover = storage_dir.join("recover");
        let bad_conf = test_conf(&nested_recover, &storage_dir);
        let err = DBProvider::resolve_db_file(&bad_conf, "recovery").unwrap_err();
        assert!(
            matches!(err, RecoveryDbError::InvalidRecoverPath(_)),
            "expected InvalidRecoverPath, got {err:?}"
        );

        // Equal to storage_dir must also fail.
        let equal_conf = test_conf(&storage_dir, &storage_dir);
        assert!(matches!(
            DBProvider::resolve_db_file(&equal_conf, "recovery"),
            Err(RecoveryDbError::InvalidRecoverPath(_))
        ));

        // Traversal prefix must fail.
        let sibling_recover = tmp.path().join("recover");
        let good_conf = test_conf(&sibling_recover, &storage_dir);
        assert!(matches!(
            DBProvider::resolve_db_file(&good_conf, "../escape"),
            Err(RecoveryDbError::InvalidRecoverPath(_))
        ));

        // Sibling directory with similar name prefix (`storage_disk0_recover`) is allowed!
        let similar_prefix = tmp.path().join("storage_disk0_recover");
        let similar_conf = test_conf(&similar_prefix, &storage_dir);
        let (backend, file) = DBProvider::resolve_db_file(&similar_conf, "recovery").unwrap();
        assert_eq!(backend, DBBackend::RocksDb);
        assert_eq!(file, similar_prefix.join("recovery.rdb"));
    }

    #[test]
    fn test_redb_crud_iterator_seek_and_metrics() {
        let tmp = TempDir::new().unwrap();
        let recover_dir = tmp.path().join("recover");
        let storage_dir = tmp.path().join("storage");
        let conf = test_conf(&recover_dir, &storage_dir);
        let worker_source = Arc::new(WorkerSource::new(&conf));

        let (db, db_file) = DBProvider::init_db_from_conf(
            "recovery",
            StoreVersion::CURRENT,
            Some(worker_source.clone().into()),
            &conf,
        )
        .unwrap();
        assert!(db_file.starts_with(&recover_dir));
        assert!(db_file.exists());

        // Put sync & non-sync entries + verify reads.
        db.put(b"SHUFFLE-KEY;app1-1", b"val1").unwrap();
        db.put_with_sync(b"SHUFFLE-KEY;app1-2", b"val2", true)
            .unwrap();
        db.put(b"OTHER-KEY;z", b"other").unwrap();

        assert_eq!(
            db.get(b"SHUFFLE-KEY;app1-1").unwrap(),
            Some(b"val1".to_vec())
        );
        assert_eq!(
            db.get(b"SHUFFLE-KEY;app1-2").unwrap(),
            Some(b"val2".to_vec())
        );
        assert_eq!(db.get(b"MISSING").unwrap(), None);

        // Seek iterator and delete during iteration without deadlock.
        let mut iter = db.iterator().unwrap();
        iter.seek(b"SHUFFLE-KEY").unwrap();
        let mut seen = Vec::new();
        while let Some((k, v)) = iter.next_entry().unwrap() {
            if !k.starts_with(b"SHUFFLE-KEY") {
                break;
            }
            seen.push((k.clone(), v));
            if k == b"SHUFFLE-KEY;app1-1" {
                db.delete(&k).unwrap();
            }
        }
        iter.close().unwrap();
        assert_eq!(seen.len(), 2);
        assert_eq!(db.get(b"SHUFFLE-KEY;app1-1").unwrap(), None);
        assert_eq!(
            db.get(b"SHUFFLE-KEY;app1-2").unwrap(),
            Some(b"val2".to_vec())
        );

        // Verify scan_prefix returns only remaining SHUFFLE-KEY entry.
        let remaining = db.scan_prefix(b"SHUFFLE-KEY;").unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].0, b"SHUFFLE-KEY;app1-2");

        // Verify MetadataOperationStatusCount counters recorded writes & reads.
        let write_ok = WorkerSource::write_success_count_labels("ROCKSDB");
        let read_ok = WorkerSource::read_success_count_labels("ROCKSDB");
        let write_fail = WorkerSource::write_fail_count_labels("ROCKSDB");
        let read_fail = WorkerSource::read_fail_count_labels("ROCKSDB");

        assert!(
            worker_source
                .inner()
                .get_counter(WorkerSource::METADATA_OPERATION_STATUS_COUNT, &write_ok)
                .unwrap()
                .counter
                .count()
                >= 4
        );
        assert!(
            worker_source
                .inner()
                .get_counter(WorkerSource::METADATA_OPERATION_STATUS_COUNT, &read_ok)
                .unwrap()
                .counter
                .count()
                >= 6
        );

        // Close DB and ensure subsequent operations fail and increment fail counters.
        db.close().unwrap();
        assert!(db.is_closed());
        assert!(matches!(db.put(b"k", b"v"), Err(RecoveryDbError::Closed)));
        assert!(matches!(db.get(b"k"), Err(RecoveryDbError::Closed)));
        assert_eq!(
            worker_source
                .inner()
                .get_counter(WorkerSource::METADATA_OPERATION_STATUS_COUNT, &write_fail)
                .unwrap()
                .counter
                .count(),
            1
        );
        assert_eq!(
            worker_source
                .inner()
                .get_counter(WorkerSource::METADATA_OPERATION_STATUS_COUNT, &read_fail)
                .unwrap()
                .counter
                .count(),
            1
        );
    }

    #[test]
    fn test_version_compatibility_and_mismatch_preserves_db() {
        let tmp = TempDir::new().unwrap();
        let recover_dir = tmp.path().join("recover");
        let storage_dir = tmp.path().join("storage");
        let conf = test_conf(&recover_dir, &storage_dir);

        // Create with v1.0 and write a key.
        {
            let (db, _) =
                DBProvider::init_db_from_conf("recovery", StoreVersion::new(1, 0), None, &conf)
                    .unwrap();
            db.put_with_sync(b"SHUFFLE-KEY;app-1", b"payload", true)
                .unwrap();
            db.close().unwrap();
        }

        // Minor version upgrade (v1.0 -> v1.2) succeeds and preserves data.
        {
            let (db, _) =
                DBProvider::init_db_from_conf("recovery", StoreVersion::new(1, 2), None, &conf)
                    .unwrap();
            assert_eq!(
                db.get(b"SHUFFLE-KEY;app-1").unwrap(),
                Some(b"payload".to_vec())
            );
            let stored_ver =
                StoreVersion::from_bytes(&db.get(StoreVersion::KEY).unwrap().unwrap()).unwrap();
            assert_eq!(stored_ver, StoreVersion::new(1, 2));
            db.close().unwrap();
        }

        // Major version mismatch (v1.2 -> v2.0) fails without wiping existing DB.
        let err = DBProvider::init_db_from_conf("recovery", StoreVersion::new(2, 0), None, &conf)
            .unwrap_err();
        assert!(matches!(
            err,
            RecoveryDbError::IncompatibleVersion {
                found: StoreVersion { major: 1, minor: 2 },
                expected: StoreVersion { major: 2, minor: 0 },
            }
        ));

        // Reopening with compatible v1.0 still sees the preserved data.
        let (db, _) =
            DBProvider::init_db_from_conf("recovery", StoreVersion::new(1, 0), None, &conf)
                .unwrap();
        assert_eq!(
            db.get(b"SHUFFLE-KEY;app-1").unwrap(),
            Some(b"payload".to_vec())
        );
        db.close().unwrap();
    }

    #[test]
    fn test_corrupt_file_recovery_on_open() {
        let tmp = TempDir::new().unwrap();
        let recover_dir = tmp.path().join("recover");
        let storage_dir = tmp.path().join("storage");
        fs::create_dir_all(&recover_dir).unwrap();
        let corrupt_file = recover_dir.join("recovery.rdb");
        fs::write(&corrupt_file, b"not-a-valid-redb-file-corrupted-bytes").unwrap();

        let conf = test_conf(&recover_dir, &storage_dir);
        let (db, db_file) =
            DBProvider::init_db_from_conf("recovery", StoreVersion::CURRENT, None, &conf).unwrap();
        assert_eq!(db_file, corrupt_file);
        db.put_with_sync(b"SHUFFLE-KEY;fresh-1", b"ok", true)
            .unwrap();
        assert_eq!(
            db.get(b"SHUFFLE-KEY;fresh-1").unwrap(),
            Some(b"ok".to_vec())
        );
        db.close().unwrap();
    }

    #[test]
    fn test_auto_recovery_reopen_invalidates_stale_iterator() {
        let tmp = TempDir::new().unwrap();
        let recover_dir = tmp.path().join("recover");
        let storage_dir = tmp.path().join("storage");
        let conf = test_conf(&recover_dir, &storage_dir);

        let (db, _) =
            DBProvider::init_db_from_conf("recovery", StoreVersion::CURRENT, None, &conf).unwrap();
        db.put_with_sync(b"SHUFFLE-KEY;app-1", b"v1", true).unwrap();
        db.put_with_sync(b"SHUFFLE-KEY;app-2", b"v2", true).unwrap();

        let mut iter = db.iterator().unwrap();
        iter.seek(b"SHUFFLE-KEY").unwrap();
        assert!(iter.has_next().unwrap());

        // Trigger reopen recovery (generation 0 -> 1).
        assert_eq!(db.db_generation(), 0);
        db.force_recovery();
        assert_eq!(db.db_generation(), 1);

        // Stale recovery call at old generation 0 is deduplicated.
        db.force_recovery_at(0);
        assert_eq!(db.db_generation(), 1);

        // Stale iterator fails fast with StaleIterator.
        assert!(matches!(
            iter.has_next(),
            Err(RecoveryDbError::StaleIterator)
        ));
        assert!(matches!(
            iter.next_entry(),
            Err(RecoveryDbError::StaleIterator)
        ));

        // DB itself remains fully operational after safe reopen.
        assert_eq!(db.get(b"SHUFFLE-KEY;app-1").unwrap(), Some(b"v1".to_vec()));
        db.close().unwrap();
    }

    #[test]
    fn test_committed_reduce_and_map_partition_recovery_and_expiry_deletion() {
        let tmp = TempDir::new().unwrap();
        let recover_dir = tmp.path().join("recover");
        let storage_dir = tmp.path().join("storage");
        let conf = test_conf(&recover_dir, &storage_dir);
        conf.set(
            "celeborn.worker.graceful.shutdown.saveCommittedFileInfo.sync",
            "true",
        )
        .unwrap();

        let mount_path = storage_dir.to_string_lossy().into_owned();
        let mut mounts = HashSet::new();
        mounts.insert(mount_path.clone());

        let reduce_path = format!("{mount_path}/app1/0/0-0-0");
        let map_path = format!("{mount_path}/app2/1/3-0-0");

        // Persist committed reduce + map partitions, then close & reopen (simulating restart).
        {
            let store = CommittedFileInfoStore::open_from_conf(&conf, None).unwrap();
            assert!(store.save_sync());

            let mut app1_files = HashMap::new();
            app1_files.insert(
                "0-0-0".to_string(),
                make_reduce_file_info(&reduce_path, 16_384, &[0, 8_192, 16_384]),
            );
            let mut app2_files = HashMap::new();
            app2_files.insert("3-0-0".to_string(), make_map_file_info(&map_path, 65_536));

            let mut all = HashMap::new();
            all.insert("app1-0".to_string(), app1_files);
            all.insert("app2-1".to_string(), app2_files);
            store.save_all(&all, true).unwrap();
            store.close().unwrap();
        }

        // Reopen and reload (preserving entries across reload, then deleting expired shuffle).
        {
            let store = CommittedFileInfoStore::open_from_conf(&conf, None).unwrap();
            let reloaded = store
                .reload_committed_file_infos(Some(&mounts), false)
                .unwrap();
            assert_eq!(reloaded.len(), 2);

            let reduce_info = &reloaded["app1-0"]["0-0-0"];
            assert_eq!(reduce_info.file_path(), reduce_path);
            assert_eq!(reduce_info.bytes_flushed(), 16_384);
            assert_eq!(reduce_info.storage_type(), StorageType::Ssd);
            assert_eq!(
                reduce_info.reduce_file_meta().unwrap().chunk_offsets(),
                vec![0, 8_192, 16_384]
            );

            let map_info = &reloaded["app2-1"]["3-0-0"];
            assert_eq!(map_info.file_path(), map_path);
            assert_eq!(map_info.bytes_flushed(), 65_536);
            assert_eq!(map_info.storage_type(), StorageType::Hdd);
            let map_meta = map_info.map_file_meta().unwrap();
            assert_eq!(map_meta.buffer_size(), 32 * 1024);
            assert_eq!(map_meta.num_sub_partitions(), 2);
            assert!(map_meta.is_segment_granularity_visible());
            assert_eq!(map_meta.mount_point().as_deref(), Some(mount_path.as_str()));

            // Delete expired shuffle app1-0 and verify it is permanently removed on restart.
            let outcome = store.delete_expired_shuffles(["app1-0"]).unwrap();
            assert_eq!(outcome, DeleteFailureOutcome::Succeeded);
            store.close().unwrap();
        }

        // Reopen again: expired shuffle app1-0 must NOT reappear; app2-1 must survive.
        {
            let store = CommittedFileInfoStore::open_from_conf(&conf, None).unwrap();
            let reloaded = store
                .reload_committed_file_infos(Some(&mounts), true)
                .unwrap();
            assert!(!reloaded.contains_key("app1-0"));
            assert!(reloaded.contains_key("app2-1"));

            // Because delete_after_reload=true was passed, DB is now empty.
            let second_reload = store
                .reload_committed_file_infos(Some(&mounts), false)
                .unwrap();
            assert!(second_reload.is_empty());
            store.close().unwrap();
        }
    }

    #[test]
    fn test_db_delete_failure_policies() {
        let tmp = TempDir::new().unwrap();
        let storage_dir = tmp.path().join("storage");

        for (policy_str, expected_mode) in [
            ("THROW", DbDeleteFailurePolicy::Throw),
            ("IGNORE", DbDeleteFailurePolicy::Ignore),
            ("EXIT", DbDeleteFailurePolicy::Exit),
        ] {
            let recover_dir = tmp.path().join(format!("recover_{policy_str}"));
            let conf = test_conf(&recover_dir, &storage_dir);
            conf.set(
                "celeborn.worker.graceful.shutdown.dbDeleteFailurePolicy",
                policy_str,
            )
            .unwrap();

            let store = CommittedFileInfoStore::open_from_conf(&conf, None).unwrap();
            assert_eq!(store.delete_failure_policy(), expected_mode);
            // Close the DB to force delete failure deterministically.
            store.close().unwrap();

            let res = store.delete_expired_shuffles(["app-expired-0"]);
            match expected_mode {
                DbDeleteFailurePolicy::Throw => {
                    assert!(matches!(res, Err(RecoveryDbError::Closed)));
                }
                DbDeleteFailurePolicy::Ignore => {
                    assert_eq!(
                        res.unwrap(),
                        DeleteFailureOutcome::Ignored {
                            failed_keys: vec!["app-expired-0".to_string()],
                        }
                    );
                }
                DbDeleteFailurePolicy::Exit => {
                    assert!(matches!(
                        res.unwrap(),
                        DeleteFailureOutcome::ExitRequested { ref shuffle_key, .. }
                            if shuffle_key == "app-expired-0"
                    ));
                }
            }
        }
    }

    #[test]
    fn test_sorted_shuffle_files_store_round_trip_and_expiry() {
        let tmp = TempDir::new().unwrap();
        let recover_dir = tmp.path().join("recover");
        let storage_dir = tmp.path().join("storage");
        let conf = test_conf(&recover_dir, &storage_dir);

        {
            let store = SortedShuffleFilesStore::open_from_conf(&conf, None).unwrap();
            assert_eq!(store.db_file(), recover_dir.join("sortedFiles.rdb"));

            let mut set1 = HashSet::new();
            set1.insert("0-0-0".to_string());
            set1.insert("1-0-0".to_string());

            let mut set2 = HashSet::new();
            set2.insert("2-0-0".to_string());

            let mut all = HashMap::new();
            all.insert("app1-0".to_string(), set1);
            all.insert("app2-0".to_string(), set2);
            store.save_all_sorted_files(&all, true).unwrap();
            store.close().unwrap();
        }

        {
            let store = SortedShuffleFilesStore::open_from_conf(&conf, None).unwrap();
            let reloaded = store.reload_sorted_files(false).unwrap();
            assert_eq!(reloaded.len(), 2);
            assert!(reloaded["app1-0"].contains("0-0-0"));
            assert!(reloaded["app1-0"].contains("1-0-0"));
            assert!(reloaded["app2-0"].contains("2-0-0"));

            store.delete_expired_shuffles(["app1-0"]).unwrap();
            store.close().unwrap();
        }

        {
            let store = SortedShuffleFilesStore::open_from_conf(&conf, None).unwrap();
            let reloaded = store.reload_sorted_files(false).unwrap();
            assert!(!reloaded.contains_key("app1-0"));
            assert!(reloaded.contains_key("app2-0"));
            store.close_and_delete().unwrap();
            assert!(!store.db_file().exists());
        }
    }

    #[tokio::test]
    async fn test_periodic_saver_interval_sync_and_graceful_flush() {
        let tmp = TempDir::new().unwrap();
        let recover_dir = tmp.path().join("recover");
        let storage_dir = tmp.path().join("storage");
        let conf = test_conf(&recover_dir, &storage_dir);
        conf.set(
            "celeborn.worker.graceful.shutdown.saveCommittedFileInfo.interval",
            "50ms",
        )
        .unwrap();
        conf.set(
            "celeborn.worker.graceful.shutdown.saveCommittedFileInfo.sync",
            "true",
        )
        .unwrap();

        let store = Arc::new(CommittedFileInfoStore::open_from_conf(&conf, None).unwrap());
        assert_eq!(store.save_interval(), Duration::from_millis(50));
        assert!(store.save_sync());

        let state: Arc<Mutex<CommittedFileInfoSnapshot>> = Arc::new(Mutex::new(HashMap::new()));
        {
            let mut guard = state.lock().unwrap();
            let mut files = HashMap::new();
            files.insert(
                "0-0-0".to_string(),
                Arc::new(make_reduce_file_info(
                    "/mnt/ssd0/app-periodic/0/0-0-0",
                    4096,
                    &[0, 4096],
                )),
            );
            guard.insert("app-periodic-0".to_string(), files);
        }

        let state_clone = Arc::clone(&state);
        let saver = store.start_periodic_saver(move || state_clone.lock().unwrap().clone());

        // Wait for at least one periodic tick to persist `app-periodic-0`.
        tokio::time::sleep(Duration::from_millis(120)).await;
        let mid = store.reload_committed_file_infos(None, false).unwrap();
        assert!(mid.contains_key("app-periodic-0"));

        // Add another committed shuffle right before graceful shutdown and flush.
        {
            let mut guard = state.lock().unwrap();
            let mut files = HashMap::new();
            files.insert(
                "5-0-0".to_string(),
                Arc::new(make_map_file_info("/mnt/hdd0/app-final/1/5-0-0", 8192)),
            );
            guard.insert("app-final-1".to_string(), files);
        }

        saver.shutdown_and_flush().await.unwrap();
        store.close().unwrap();

        // Reopen fresh handle and confirm both periodic and final-flush shuffles survived.
        let reopened = CommittedFileInfoStore::open_from_conf(&conf, None).unwrap();
        let after_restart = reopened.reload_committed_file_infos(None, false).unwrap();
        assert!(after_restart.contains_key("app-periodic-0"));
        assert!(after_restart.contains_key("app-final-1"));
        reopened.close().unwrap();
    }

    #[test]
    fn test_leveldb_backend_suffix_and_corrupt_entry_skipped_on_reload() {
        let tmp = TempDir::new().unwrap();
        let recover_dir = tmp.path().join("recover");
        let storage_dir = tmp.path().join("storage");
        let conf = test_conf(&recover_dir, &storage_dir);
        conf.set(
            "celeborn.worker.graceful.shutdown.recoverDbBackend",
            "LEVELDB",
        )
        .unwrap();

        let worker_source = Arc::new(WorkerSource::new(&conf));
        let store =
            CommittedFileInfoStore::open_from_conf(&conf, Some(worker_source.clone().into()))
                .unwrap();
        assert_eq!(store.db_file(), recover_dir.join("recovery.ldb"));
        assert_eq!(store.db().backend(), DBBackend::LevelDb);

        let mut valid_files = HashMap::new();
        valid_files.insert(
            "0-0-0".to_string(),
            make_reduce_file_info("/mnt/ssd0/app-good/0/0-0-0", 1024, &[0, 1024]),
        );
        store
            .save_shuffle("app-good-0", &valid_files, Some(true))
            .unwrap();
        // Inject one corrupt protobuf entry under SHUFFLE-KEY;
        store
            .db()
            .put_with_sync(b"SHUFFLE-KEY;app-bad-0", &[0xff, 0xff, 0x01, 0x02], true)
            .unwrap();

        let reloaded = store.reload_committed_file_infos(None, false).unwrap();
        assert!(reloaded.contains_key("app-good-0"));
        assert!(!reloaded.contains_key("app-bad-0"));

        let ldb_write_ok = WorkerSource::write_success_count_labels("LEVELDB");
        assert!(
            worker_source
                .inner()
                .get_counter(WorkerSource::METADATA_OPERATION_STATUS_COUNT, &ldb_write_ok)
                .unwrap()
                .counter
                .count()
                >= 2
        );
        store.close().unwrap();
    }
}
