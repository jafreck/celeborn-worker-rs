//! Shared Worker utilities mirroring Apache Celeborn 0.7.0 `common.util`, `common.network`,
//! `common.identity`, `common.internal.Logging`, and `server.common.container`.
//!
//! Includes:
//! - [`Utils`]: shuffle/partition/attempt key helpers, URL & host/port parsing, IEC byte and
//!   duration formatting, properties loading, secret redaction, port binding with retry,
//!   slot distribution accounting, and thread dump formatting
//! - [`JavaUtils`]: time/byte string parsing, symlink-safe recursive deletion, channel reads,
//!   Fisher-Yates shuffling, and local host helpers
//! - [`DiskUtils`]: POSIX filesystem total/usable space checks and disk reserve calculations
//! - [`FileChannelUtils`]: sync and async file channel open helpers
//! - [`ShuffleBlockInfoUtils`], [`ReduceBatchHeader`], and [`MapRecordHeader`]: 16-byte
//!   native-endian reduce batch header (`[mapId, attemptId, batchId, compressedSize]`),
//!   16-byte big-endian map record header, and sorted shuffle block index / slice helpers
//! - [`KeyLock`] and [`AsyncKeyLock`]: striped per-key sync and async mutual exclusion
//! - [`WorkerStatusUtils`]: worker event final-state checks
//! - [`CollectionUtils`]: collection/map emptiness helpers
//! - [`ShutdownHookManager`]: deterministic priority-ordered shutdown hooks with per-hook timeouts
//! - [`SignalUtils`] / [`SignalRegistry`]: POSIX `SIGINT`/`SIGTERM`/`SIGHUP` async signal hooks
//! - [`CelebornRackResolver`]: Hadoop-compatible script/table rack resolution with caching & refresh
//! - [`CelebornHadoopUtils`]: `celeborn.hadoop.*` extraction for `hdfs-native`, S3, and OSS clients
//! - [`IdentityProvider`] / [`DefaultIdentityProvider`]: multi-tenant user identity resolution
//! - [`ContainerInfoProvider`] / [`DefaultContainerInfoProvider`]: OpenAPI `ContainerInfo` provider
//! - [`LoggerRegistry`] / [`LoggingConfig`]: `tracing`-based dynamic logger level management

use std::backtrace::Backtrace;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::ffi::OsStr;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::future::Future;
use std::hash::{BuildHasher, Hash, Hasher};
use std::io::{self, Read};
use std::net::{IpAddr, UdpSocket};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant, SystemTime};

use crate::proto::domain::{
    self as proto_domain, DiskInfo, DiskStatus, PartitionLocation, PartitionSplitMode,
    PartitionType, RpcNameConstants, StorageType, UserIdentifier, WorkerEventInfo, WorkerInfo,
    WorkerStatus, DEFAULT_NETWORK_LOCATION,
};
use crate::proto::pb::{pb_worker_status, WorkerEventType};
use crate::proto::pb_serde::WorkerResource;
use byteorder::{BigEndian, ByteOrder};
use bytes::{BufMut, Bytes, BytesMut};
use chrono::{DateTime, Local, TimeZone, Utc};
use dashmap::DashMap;
use once_cell::sync::Lazy;
use parking_lot::{Condvar, Mutex, RwLock};
use regex::Regex;
use serde::{Deserialize, Serialize};
use tracing::{debug, error, info, warn};
use uuid::Uuid;

use crate::common::conf::{
    self, CelebornConf, DEFAULT_REDACTION_REGEX, REDACTION_REPLACEMENT_TEXT as CONF_REDACTION_TEXT,
};
use crate::common::config_entry::{
    parse_byte_string_as, parse_byte_string_as_bytes, parse_byte_string_as_gb,
    parse_byte_string_as_kb, parse_byte_string_as_mb, parse_time_string_as,
    parse_time_string_as_ms, parse_time_string_as_sec, string_to_seq as config_string_to_seq,
    ByteUnit, TimeUnit,
};
use crate::common::error::{CelebornError, Result};

// ============================================================================
// Constants
// ============================================================================

/// Replacement string used when redacting sensitive configuration values.
pub const REDACTION_REPLACEMENT_TEXT: &str = CONF_REDACTION_TEXT;

/// File suffix for sorted shuffle files.
pub const SORTED_SUFFIX: &str = ".sorted";

/// File suffix for sorted shuffle index files.
pub const INDEX_SUFFIX: &str = ".index";

/// Marker suffix for HDFS write success files.
pub const SUFFIX_HDFS_WRITE_SUCCESS: &str = ".success";

/// Sentinel unknown application shuffle ID.
pub const UNKNOWN_APP_SHUFFLE_ID: i32 = -1;

/// Maximum port selected by [`Utils::select_random_port`].
pub const MAX_SELECTABLE_PORT: u16 = 32768;

/// Minimum graceful shutdown timeout in milliseconds (`ShutdownHookManager.TIMEOUT_MINIMUM`).
pub const SHUTDOWN_TIMEOUT_MINIMUM_MS: i64 = 1000;

/// Default Hadoop-compatible rack location (`/default-rack`).
pub const DEFAULT_RACK: &str = DEFAULT_NETWORK_LOCATION;

/// Byte length of the reduce batch header and map partition record header.
pub const BATCH_HEADER_SIZE: usize = 16;

/// Default tenant ID (`IdentityProvider.DEFAULT_TENANT_ID`).
pub const DEFAULT_TENANT_ID: &str = "default";

/// Default username (`IdentityProvider.DEFAULT_USERNAME`).
pub const DEFAULT_USERNAME: &str = "default";

/// Default `IdentityProvider` class name.
pub const DEFAULT_IDENTITY_PROVIDER_CLASS: &str =
    "org.apache.celeborn.common.identity.DefaultIdentityProvider";

/// Hadoop-based `IdentityProvider` class name.
pub const HADOOP_BASED_IDENTITY_PROVIDER_CLASS: &str =
    "org.apache.celeborn.common.identity.HadoopBasedIdentityProvider";

/// Default `ContainerInfoProvider` class name.
pub const DEFAULT_CONTAINER_INFO_PROVIDER_CLASS: &str =
    "org.apache.celeborn.server.common.container.DefaultContainerInfoProvider";

/// Default container name (`ContainerInfoProvider.DEFAULT_CONTAINER_NAME`).
pub const DEFAULT_CONTAINER_NAME: &str = "default_container_name";

/// Default container data center (`ContainerInfoProvider.DEFAULT_CONTAINER_DATA_CENTER`).
pub const DEFAULT_CONTAINER_DATA_CENTER: &str = "default_container_data_center";

/// Default container availability zone (`ContainerInfoProvider.DEFAULT_CONTAINER_AVAILABILITY_ZONE`).
pub const DEFAULT_CONTAINER_AVAILABILITY_ZONE: &str = "default_container_availability_zone";

/// Default container cluster (`ContainerInfoProvider.DEFAULT_CONTAINER_CLUSTER`).
pub const DEFAULT_CONTAINER_CLUSTER: &str = "default_container_cluster";

// ============================================================================
// Internal Fast Pure-Rust PRNG (seeded from Uuid::new_v4 entropy)
// ============================================================================

struct FastRng {
    state: u64,
}

impl FastRng {
    fn from_entropy() -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0x9E37_79B9_7F4A_7C15);
        let bytes = *Uuid::new_v4().as_bytes();
        let lo = u64::from_le_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ]);
        let hi = u64::from_le_bytes([
            bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15],
        ]);
        let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
        let seed = lo ^ hi.rotate_left(29) ^ seq.wrapping_mul(0xBF58_476D_1CE4_E5B9);
        Self::from_seed(if seed == 0 {
            0xCAFE_BABE_DEAD_BEEF
        } else {
            seed
        })
    }

    const fn from_seed(seed: u64) -> Self {
        Self {
            state: if seed == 0 {
                0x9E37_79B9_7F4A_7C15
            } else {
                seed
            },
        }
    }

    #[inline]
    fn next_u64(&mut self) -> u64 {
        // SplitMix64
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    #[inline]
    fn gen_range_usize(&mut self, upper: usize) -> usize {
        if upper <= 1 {
            return 0;
        }
        (self.next_u64() % (upper as u64)) as usize
    }
}

// ============================================================================
// CollectionUtils
// ============================================================================

/// Collection and map emptiness helpers mirroring `org.apache.celeborn.common.util.CollectionUtils`.
pub struct CollectionUtils;

impl CollectionUtils {
    /// Returns `true` if `slice` is `None` or empty.
    #[inline]
    pub fn is_empty_slice<T>(slice: Option<&[T]>) -> bool {
        slice.is_none_or(|s| s.is_empty())
    }

    /// Returns `true` if `slice` is `Some` and non-empty.
    #[inline]
    pub fn is_not_empty_slice<T>(slice: Option<&[T]>) -> bool {
        !Self::is_empty_slice(slice)
    }

    /// Returns `true` if `map` is `None` or empty.
    #[inline]
    pub fn is_empty_map<K, V, S>(map: Option<&HashMap<K, V, S>>) -> bool {
        map.is_none_or(|m| m.is_empty())
    }

    /// Returns `true` if `map` is `Some` and non-empty.
    #[inline]
    pub fn is_not_empty_map<K, V, S>(map: Option<&HashMap<K, V, S>>) -> bool {
        !Self::is_empty_map(map)
    }

    /// Returns `true` if `map` is `None` or empty.
    #[inline]
    pub fn is_empty_btree_map<K, V>(map: Option<&BTreeMap<K, V>>) -> bool {
        map.is_none_or(|m| m.is_empty())
    }

    /// Returns `true` if `map` is `Some` and non-empty.
    #[inline]
    pub fn is_not_empty_btree_map<K, V>(map: Option<&BTreeMap<K, V>>) -> bool {
        !Self::is_empty_btree_map(map)
    }

    /// Returns `true` if `set` is `None` or empty.
    #[inline]
    pub fn is_empty_set<T, S>(set: Option<&HashSet<T, S>>) -> bool {
        set.is_none_or(|s| s.is_empty())
    }

    /// Returns `true` if `set` is `Some` and non-empty.
    #[inline]
    pub fn is_not_empty_set<T, S>(set: Option<&HashSet<T, S>>) -> bool {
        !Self::is_empty_set(set)
    }
}

// ============================================================================
// FileChannelUtils
// ============================================================================

/// Sync and async file open helpers mirroring `org.apache.celeborn.common.util.FileChannelUtils`.
pub struct FileChannelUtils;

impl FileChannelUtils {
    /// Opens or creates a writable file without truncating existing data,
    /// matching `FileChannel.open(path, CREATE, WRITE)`.
    pub fn create_writable_file(path: impl AsRef<Path>) -> io::Result<File> {
        OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .open(path)
    }

    /// Opens an existing file for reading, matching `FileChannel.open(path, READ)`.
    pub fn open_readable_file(path: impl AsRef<Path>) -> io::Result<File> {
        OpenOptions::new().read(true).open(path)
    }

    /// Async counterpart to [`Self::create_writable_file`] returning a [`tokio::fs::File`].
    pub async fn create_writable_async_file(path: impl AsRef<Path>) -> io::Result<tokio::fs::File> {
        tokio::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .open(path)
            .await
    }

    /// Async counterpart to [`Self::open_readable_file`] returning a [`tokio::fs::File`].
    pub async fn open_readable_async_file(path: impl AsRef<Path>) -> io::Result<tokio::fs::File> {
        tokio::fs::OpenOptions::new().read(true).open(path).await
    }
}

// ============================================================================
// JavaUtils
// ============================================================================

/// General network/OS/parsing utilities mirroring `org.apache.celeborn.common.util.JavaUtils`.
pub struct JavaUtils;

impl JavaUtils {
    /// Returns a non-negative 32-bit hash matching Spark/Celeborn `JavaUtils.nonNegativeHash`.
    #[inline]
    pub const fn non_negative_hash_i32(hash: i32) -> i32 {
        if hash != i32::MIN {
            hash.abs()
        } else {
            0
        }
    }

    /// Computes Java's exact UTF-16 `String.hashCode()` for cross-JVM hash parity.
    pub fn java_string_hash_code(s: &str) -> i32 {
        let mut h: i32 = 0;
        for unit in s.encode_utf16() {
            h = h.wrapping_mul(31).wrapping_add(i32::from(unit));
        }
        h
    }

    /// Returns `non_negative_hash_i32(java_string_hash_code(s))`.
    #[inline]
    pub fn non_negative_string_hash(s: &str) -> i32 {
        Self::non_negative_hash_i32(Self::java_string_hash_code(s))
    }

    /// Encodes a UTF-8 string into [`Bytes`], matching `JavaUtils.stringToBytes`.
    #[inline]
    pub fn string_to_bytes(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }

    /// Decodes UTF-8 bytes into a `String`, matching `JavaUtils.bytesToString`.
    pub fn bytes_to_string(bytes: &[u8]) -> Result<String> {
        String::from_utf8(bytes.to_vec())
            .map_err(|e| CelebornError::invalid_config(format!("Invalid UTF-8 bytes: {e}")))
    }

    /// Deletes a file or directory tree recursively without following directory symlinks.
    ///
    /// Matches `JavaUtils.deleteRecursively(File)`.
    pub fn delete_recursively(path: impl AsRef<Path>) -> io::Result<()> {
        Self::delete_recursively_impl(path.as_ref(), None::<&fn(&Path) -> bool>)
    }

    /// Deletes a file or directory tree recursively, deleting only children accepted by `filter`.
    /// Directory symlinks are never traversed; directories are only removed once empty.
    ///
    /// Matches `JavaUtils.deleteRecursively(File, FilenameFilter)`.
    pub fn delete_recursively_with_filter<F>(path: impl AsRef<Path>, filter: F) -> io::Result<()>
    where
        F: Fn(&Path) -> bool,
    {
        Self::delete_recursively_impl(path.as_ref(), Some(&filter))
    }

    fn delete_recursively_impl<F>(path: &Path, filter: Option<&F>) -> io::Result<()>
    where
        F: Fn(&Path) -> bool,
    {
        let meta = match fs::symlink_metadata(path) {
            Ok(m) => m,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e),
        };

        if meta.file_type().is_symlink() {
            // Never follow symlinks into target directories; remove the symlink entry itself.
            return match fs::remove_file(path) {
                Ok(()) => Ok(()),
                Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
                Err(e) => Err(e),
            };
        }

        if meta.is_dir() {
            let mut last_err: Option<io::Error> = None;
            let entries = fs::read_dir(path)?;
            for entry_res in entries {
                match entry_res {
                    Ok(entry) => {
                        let child_path = entry.path();
                        if let Some(f) = filter {
                            if !f(&child_path) {
                                continue;
                            }
                        }
                        if let Err(e) = Self::delete_recursively_impl(&child_path, filter) {
                            last_err = Some(e);
                        }
                    }
                    Err(e) => last_err = Some(e),
                }
            }
            if let Some(err) = last_err {
                return Err(err);
            }

            // Delete directory only when empty (matching JavaUtils.deleteRecursivelyUsingJavaIO).
            if fs::read_dir(path)?.next().is_none() {
                match fs::remove_dir(path) {
                    Ok(()) => {}
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e),
                }
            }
            return Ok(());
        }

        // Regular file or special non-dir file.
        match fs::remove_file(path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// Parses a time string (e.g. `"50s"`, `"100ms"`, `"250us"`) into the requested [`TimeUnit`].
    #[inline]
    pub fn time_string_as(input: &str, unit: TimeUnit) -> Result<i64> {
        parse_time_string_as(input, unit)
    }

    /// Parses a time string into milliseconds (defaulting to ms if no unit suffix is present).
    #[inline]
    pub fn time_string_as_ms(input: &str) -> Result<i64> {
        parse_time_string_as_ms(input)
    }

    /// Parses a time string into seconds (defaulting to seconds if no unit suffix is present).
    #[inline]
    pub fn time_string_as_sec(input: &str) -> Result<i64> {
        parse_time_string_as_sec(input)
    }

    /// Parses a byte-size string (e.g. `"50b"`, `"100k"`, `"250m"`) into the requested [`ByteUnit`].
    #[inline]
    pub fn byte_string_as(input: &str, unit: ByteUnit) -> Result<i64> {
        parse_byte_string_as(input, unit)
    }

    /// Parses a byte-size string into bytes.
    #[inline]
    pub fn byte_string_as_bytes(input: &str) -> Result<i64> {
        parse_byte_string_as_bytes(input)
    }

    /// Parses a byte-size string into KiB.
    #[inline]
    pub fn byte_string_as_kb(input: &str) -> Result<i64> {
        parse_byte_string_as_kb(input)
    }

    /// Parses a byte-size string into MiB.
    #[inline]
    pub fn byte_string_as_mb(input: &str) -> Result<i64> {
        parse_byte_string_as_mb(input)
    }

    /// Parses a byte-size string into GiB.
    #[inline]
    pub fn byte_string_as_gb(input: &str) -> Result<i64> {
        parse_byte_string_as_gb(input)
    }

    /// Reads exactly `dst.len()` bytes from `reader`, returning `UnexpectedEof` if EOF is hit early.
    pub fn read_fully<R: Read>(reader: &mut R, dst: &mut [u8]) -> io::Result<()> {
        let expected = dst.len();
        let mut read_total = 0;
        while read_total < expected {
            match reader.read(&mut dst[read_total..]) {
                Ok(0) => {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        format!("Not enough bytes in channel (expected {expected})."),
                    ));
                }
                Ok(n) => read_total += n,
                Err(ref e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    /// Joins string slices with `sep`, matching `JavaUtils.mkString`.
    pub fn mk_string<S: AsRef<str>>(arr: &[S], sep: &str) -> String {
        let mut out = String::new();
        for (idx, item) in arr.iter().enumerate() {
            if idx > 0 {
                out.push_str(sep);
            }
            out.push_str(item.as_ref());
        }
        out
    }

    /// Shuffles `arr` in place using Fisher-Yates.
    pub fn randomize_in_place<T>(arr: &mut [T]) {
        let mut rng = FastRng::from_entropy();
        Self::randomize_in_place_with_rng(arr, &mut rng);
    }

    /// Deterministically shuffles `arr` in place using the given seed.
    pub fn randomize_in_place_with_seed<T>(arr: &mut [T], seed: u64) {
        let mut rng = FastRng::from_seed(seed);
        Self::randomize_in_place_with_rng(arr, &mut rng);
    }

    fn randomize_in_place_with_rng<T>(arr: &mut [T], rng: &mut FastRng) {
        for i in (1..arr.len()).rev() {
            let j = rng.gen_range_usize(i + 1);
            arr.swap(i, j);
        }
    }

    /// Fills `arr` with a random permutation of `0..arr.len()` and populates `inversed` such that
    /// `inversed[arr[i]] == i`, matching `JavaUtils.shuffleArray`.
    pub fn shuffle_array(arr: &mut [usize], inversed: &mut [usize]) {
        if arr.len() != inversed.len() {
            return;
        }
        for (i, slot) in arr.iter_mut().enumerate() {
            *slot = i;
        }
        Self::randomize_in_place(arr);
        for (i, &val) in arr.iter().enumerate() {
            inversed[val] = i;
        }
    }

    /// Polls `condition` every `poll_interval` until it returns `true` or `timeout` elapses.
    /// Returns `true` if the condition was satisfied before timing out.
    pub fn time_out_or_meet_condition<F>(
        timeout: Duration,
        poll_interval: Duration,
        mut condition: F,
    ) -> bool
    where
        F: FnMut() -> bool,
    {
        let deadline = Instant::now() + timeout;
        loop {
            if condition() {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            std::thread::sleep(poll_interval);
        }
    }

    /// Async counterpart to [`Self::time_out_or_meet_condition`].
    pub async fn time_out_or_meet_condition_async<F>(
        timeout: Duration,
        poll_interval: Duration,
        mut condition: F,
    ) -> bool
    where
        F: FnMut() -> bool,
    {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if condition() {
                return true;
            }
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(poll_interval).await;
        }
    }

    /// Returns the local host IP address string, matching `JavaUtils.getLocalHost`.
    pub fn get_local_host() -> Result<String> {
        if let Ok(ip) = find_local_ip_address() {
            return Ok(ip.to_string());
        }
        Ok("127.0.0.1".to_string())
    }
}

// ============================================================================
// ShuffleBlockInfoUtils & 16-Byte Batch Header Utilities
// ============================================================================

/// 16-byte native-endian reduce shuffle batch header:
/// `[map_id: i32, attempt_id: i32, batch_id: i32, compressed_size: i32]`.
///
/// Mirrors JVM `Platform.getInt` batch header layout used by `PushDataHandler`
/// and `PartitionFilesSorter`. Client payloads following this header (including
/// LZ4Block / ZSTDBlock compressed data) are opaque to the Worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ReduceBatchHeader {
    pub map_id: i32,
    pub attempt_id: i32,
    pub batch_id: i32,
    pub compressed_size: i32,
}

impl ReduceBatchHeader {
    /// Decodes a 16-byte native-endian reduce batch header from the start of `bytes`.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < BATCH_HEADER_SIZE {
            return Err(CelebornError::file_corrupted(format!(
                "Truncated reduce batch header: expected {BATCH_HEADER_SIZE} bytes, got {}",
                bytes.len()
            )));
        }
        let map_id = i32::from_ne_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
        let attempt_id = i32::from_ne_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]);
        let batch_id = i32::from_ne_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]);
        let compressed_size = i32::from_ne_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]);
        if compressed_size < 0 {
            return Err(CelebornError::file_corrupted(format!(
                "Negative compressed batch size in reduce header: {compressed_size}"
            )));
        }
        Ok(Self {
            map_id,
            attempt_id,
            batch_id,
            compressed_size,
        })
    }

    /// Fast 8-byte decode of `(map_id, attempt_id)` matching `PushDataHandler.getMapAttempt`.
    pub fn decode_map_attempt(bytes: &[u8]) -> Result<(i32, i32)> {
        if bytes.len() < 8 {
            return Err(CelebornError::file_corrupted(format!(
                "Truncated reduce batch header prefix: expected at least 8 bytes, got {}",
                bytes.len()
            )));
        }
        let map_id = i32::from_ne_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
        let attempt_id = i32::from_ne_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]);
        Ok((map_id, attempt_id))
    }

    /// Encodes this header into 16 native-endian bytes.
    pub fn encode(&self) -> [u8; BATCH_HEADER_SIZE] {
        let mut out = [0u8; BATCH_HEADER_SIZE];
        out[0..4].copy_from_slice(&self.map_id.to_ne_bytes());
        out[4..8].copy_from_slice(&self.attempt_id.to_ne_bytes());
        out[8..12].copy_from_slice(&self.batch_id.to_ne_bytes());
        out[12..16].copy_from_slice(&self.compressed_size.to_ne_bytes());
        out
    }

    /// Writes this header into the first 16 bytes of `dst`.
    pub fn write_to(&self, dst: &mut [u8]) -> Result<()> {
        if dst.len() < BATCH_HEADER_SIZE {
            return Err(CelebornError::invalid_config(format!(
                "Destination slice too small for batch header: need {BATCH_HEADER_SIZE}, got {}",
                dst.len()
            )));
        }
        dst[..BATCH_HEADER_SIZE].copy_from_slice(&self.encode());
        Ok(())
    }

    /// Returns total batch byte length (`16 + compressed_size`), checking for negative/overflow.
    pub fn total_batch_len(&self) -> Result<usize> {
        if self.compressed_size < 0 {
            return Err(CelebornError::file_corrupted(format!(
                "Negative compressed batch size: {}",
                self.compressed_size
            )));
        }
        BATCH_HEADER_SIZE
            .checked_add(self.compressed_size as usize)
            .ok_or_else(|| CelebornError::file_corrupted("Reduce batch length overflow"))
    }
}

/// 16-byte big-endian map partition record header:
/// `[sub_partition_id: i32, attempt_id: i32, batch_id: i32, data_length: i32]`.
///
/// Mirrors Netty `ByteBuf.readInt()` big-endian layout for map partition buffers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MapRecordHeader {
    pub sub_partition_id: i32,
    pub attempt_id: i32,
    pub batch_id: i32,
    pub data_length: i32,
}

impl MapRecordHeader {
    /// Decodes a 16-byte big-endian map partition record header from the start of `bytes`.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < BATCH_HEADER_SIZE {
            return Err(CelebornError::file_corrupted(format!(
                "Truncated map record header: expected {BATCH_HEADER_SIZE} bytes, got {}",
                bytes.len()
            )));
        }
        let sub_partition_id = BigEndian::read_i32(&bytes[0..4]);
        let attempt_id = BigEndian::read_i32(&bytes[4..8]);
        let batch_id = BigEndian::read_i32(&bytes[8..12]);
        let data_length = BigEndian::read_i32(&bytes[12..16]);
        if data_length < 0 {
            return Err(CelebornError::file_corrupted(format!(
                "Negative data length in map record header: {data_length}"
            )));
        }
        Ok(Self {
            sub_partition_id,
            attempt_id,
            batch_id,
            data_length,
        })
    }

    /// Encodes this header into 16 big-endian bytes.
    pub fn encode(&self) -> [u8; BATCH_HEADER_SIZE] {
        let mut out = [0u8; BATCH_HEADER_SIZE];
        BigEndian::write_i32(&mut out[0..4], self.sub_partition_id);
        BigEndian::write_i32(&mut out[4..8], self.attempt_id);
        BigEndian::write_i32(&mut out[8..12], self.batch_id);
        BigEndian::write_i32(&mut out[12..16], self.data_length);
        out
    }

    /// Returns total record byte length (`16 + data_length`).
    pub fn total_record_len(&self) -> Result<usize> {
        if self.data_length < 0 {
            return Err(CelebornError::file_corrupted(format!(
                "Negative map record data length: {}",
                self.data_length
            )));
        }
        BATCH_HEADER_SIZE
            .checked_add(self.data_length as usize)
            .ok_or_else(|| CelebornError::file_corrupted("Map record length overflow"))
    }
}

/// Offset and byte length of a sorted shuffle block within a partition file or memory buffer.
///
/// Mirrors `ShuffleBlockInfoUtils.ShuffleBlockInfo`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ShuffleBlockInfo {
    pub offset: i64,
    pub length: i64,
}

impl ShuffleBlockInfo {
    #[inline]
    pub const fn new(offset: i64, length: i64) -> Self {
        Self { offset, length }
    }
}

/// Helpers for sorted shuffle index files, chunk offset calculation, and range slicing.
///
/// Mirrors `org.apache.celeborn.common.util.ShuffleBlockInfoUtils`.
pub struct ShuffleBlockInfoUtils;

impl ShuffleBlockInfoUtils {
    /// Computes chunk boundary offsets for a `[start_map_index, end_map_index)` range read,
    /// matching `ShuffleBlockInfoUtils.getChunkOffsetsFromShuffleBlockInfos`.
    pub fn get_chunk_offsets_from_shuffle_block_infos(
        start_map_index: i32,
        end_map_index: i32,
        fetch_chunk_size: i64,
        index_map: &HashMap<i32, Vec<ShuffleBlockInfo>>,
        is_in_memory: bool,
    ) -> Vec<i64> {
        let mut sorted_chunk_offset = Vec::new();
        let max_map_index = if end_map_index == i32::MAX {
            match index_map.keys().max().copied() {
                Some(max_key) => max_key.saturating_add(1),
                None => {
                    if is_in_memory {
                        sorted_chunk_offset.push(0);
                    }
                    return sorted_chunk_offset;
                }
            }
        } else {
            end_map_index
        };

        if is_in_memory {
            let mut current_chunk_offset: i64 = 0;
            let mut last_chunk_offset: i64 = 0;
            sorted_chunk_offset.push(0);
            for map_id in start_map_index..max_map_index {
                if let Some(block_infos) = index_map.get(&map_id) {
                    for info in block_infos {
                        current_chunk_offset += info.length;
                        if current_chunk_offset - last_chunk_offset > fetch_chunk_size {
                            last_chunk_offset = current_chunk_offset;
                            sorted_chunk_offset.push(current_chunk_offset);
                        }
                    }
                }
            }
            if last_chunk_offset != current_chunk_offset {
                sorted_chunk_offset.push(current_chunk_offset);
            }
        } else {
            let mut last_block: Option<ShuffleBlockInfo> = None;
            for map_id in start_map_index..max_map_index {
                if let Some(block_infos) = index_map.get(&map_id) {
                    for &info in block_infos {
                        if sorted_chunk_offset.is_empty() {
                            sorted_chunk_offset.push(info.offset);
                        }
                        if let Some(&last_offset) = sorted_chunk_offset.last() {
                            if info.offset - last_offset >= fetch_chunk_size {
                                sorted_chunk_offset.push(info.offset);
                            }
                        }
                        last_block = Some(info);
                    }
                }
            }
            if let Some(last) = last_block {
                let end_chunk_offset = last.length + last.offset;
                if !sorted_chunk_offset.contains(&end_chunk_offset) {
                    sorted_chunk_offset.push(end_chunk_offset);
                }
            }
        }

        sorted_chunk_offset
    }

    /// Parses a `.index` buffer encoded in Java `ByteBuffer` big-endian format:
    /// repeated `[mapId: i32][count: i32]([offset: i64][length: i64]){count}`.
    ///
    /// Mirrors `ShuffleBlockInfoUtils.parseShuffleBlockInfosFromByteBuffer`.
    pub fn parse_shuffle_block_infos_from_bytes(
        buffer: &[u8],
    ) -> Result<HashMap<i32, Vec<ShuffleBlockInfo>>> {
        let mut index_map = HashMap::new();
        let mut cursor = 0usize;
        let len = buffer.len();

        while cursor < len {
            if len - cursor < 8 {
                return Err(CelebornError::file_corrupted(format!(
                    "Truncated shuffle block index header at byte {cursor} (len={len})"
                )));
            }
            let map_id = BigEndian::read_i32(&buffer[cursor..cursor + 4]);
            let count = BigEndian::read_i32(&buffer[cursor + 4..cursor + 8]);
            cursor += 8;

            if count < 0 {
                return Err(CelebornError::file_corrupted(format!(
                    "Negative block count {count} for map_id {map_id}"
                )));
            }
            let count_usize = count as usize;
            let entries_bytes = count_usize.checked_mul(16).ok_or_else(|| {
                CelebornError::file_corrupted(format!(
                    "Block count overflow ({count}) for map_id {map_id}"
                ))
            })?;
            if len - cursor < entries_bytes {
                return Err(CelebornError::file_corrupted(format!(
                    "Truncated shuffle block entries for map_id {map_id}: need {entries_bytes} bytes, remaining {}",
                    len - cursor
                )));
            }

            let mut block_infos = Vec::with_capacity(count_usize);
            for _ in 0..count_usize {
                let offset = BigEndian::read_i64(&buffer[cursor..cursor + 8]);
                let block_len = BigEndian::read_i64(&buffer[cursor + 8..cursor + 16]);
                cursor += 16;
                block_infos.push(ShuffleBlockInfo::new(offset, block_len));
            }
            index_map.insert(map_id, block_infos);
        }

        Ok(index_map)
    }

    /// Serializes a sorted shuffle block index map into the wire/on-disk `.index` big-endian format.
    pub fn encode_shuffle_block_infos_to_bytes(
        index_map: &HashMap<i32, Vec<ShuffleBlockInfo>>,
    ) -> Bytes {
        let mut keys: Vec<i32> = index_map.keys().copied().collect();
        keys.sort_unstable();

        let total_size: usize = keys.iter().map(|k| 8 + index_map[k].len() * 16).sum();
        let mut buf = BytesMut::with_capacity(total_size);
        for map_id in keys {
            let blocks = &index_map[&map_id];
            buf.put_i32(map_id);
            buf.put_i32(blocks.len() as i32);
            for b in blocks {
                buf.put_i64(b.offset);
                buf.put_i64(b.length);
            }
        }
        buf.freeze()
    }

    /// Produces zero-copy [`Bytes`] slices covering `[start_map_index, end_map_index)` from a
    /// sorted in-memory buffer, matching `ShuffleBlockInfoUtils.sliceSortedBufferByMapRange`.
    pub fn slice_sorted_buffer_by_map_range(
        start_map_index: i32,
        end_map_index: i32,
        index_map: &HashMap<i32, Vec<ShuffleBlockInfo>>,
        sorted_buf: &Bytes,
        shuffle_chunk_size: i64,
    ) -> Result<Vec<Bytes>> {
        let max_map_index = if end_map_index == i32::MAX {
            match index_map.keys().max().copied() {
                Some(max_key) => max_key.saturating_add(1),
                None => return Ok(Vec::new()),
            }
        } else {
            end_map_index
        };

        let mut slices = Vec::new();
        let mut offset: usize = 0;
        let mut length: usize = 0;
        let mut block_boundary = true;

        for map_id in start_map_index..max_map_index {
            if let Some(block_infos) = index_map.get(&map_id) {
                for block_info in block_infos {
                    if block_info.offset < 0 || block_info.length < 0 {
                        return Err(CelebornError::file_corrupted(format!(
                            "Negative block range offset={} length={}",
                            block_info.offset, block_info.length
                        )));
                    }
                    let b_offset = block_info.offset as usize;
                    let b_len = block_info.length as usize;
                    let b_end = b_offset.checked_add(b_len).ok_or_else(|| {
                        CelebornError::file_corrupted("Shuffle block offset+length overflow")
                    })?;
                    if b_end > sorted_buf.len() {
                        return Err(CelebornError::file_corrupted(format!(
                            "Shuffle block [{b_offset}, {b_end}) out of bounds for buffer len {}",
                            sorted_buf.len()
                        )));
                    }

                    if block_boundary {
                        offset = b_offset;
                        block_boundary = false;
                    } else if b_offset != offset + length {
                        // Flush current contiguous slice before starting a disjoint range.
                        if length > 0 {
                            slices.push(sorted_buf.slice(offset..offset + length));
                        }
                        offset = b_offset;
                        length = 0;
                    }

                    length += b_len;
                    if shuffle_chunk_size > 0 && (length as i64) > shuffle_chunk_size {
                        slices.push(sorted_buf.slice(offset..offset + length));
                        block_boundary = true;
                        length = 0;
                    }
                }
            }
        }

        if length > 0 {
            slices.push(sorted_buf.slice(offset..offset + length));
        }

        Ok(slices)
    }
}

// ============================================================================
// DiskUtils
// ============================================================================

/// Filesystem space measurements returned by [`DiskUtils`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiskSpaceInfo {
    pub total_bytes: i64,
    pub usable_bytes: i64,
    pub used_bytes: i64,
    pub mount_point: String,
}

/// Disk space and reservation helpers mirroring `org.apache.celeborn.common.util.DiskUtils`.
pub struct DiskUtils;

impl DiskUtils {
    /// Queries total and usable filesystem space for `path` using POSIX `df -kP`
    /// (pure safe Rust, zero `unsafe` FFI).
    pub fn get_disk_space(path: impl AsRef<Path>) -> Result<DiskSpaceInfo> {
        let path_ref = path.as_ref();
        let output = Command::new("df")
            .arg("-kP")
            .arg(path_ref)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .output()
            .map_err(|e| {
                CelebornError::celeborn_io_with_source(
                    format!("Failed to execute df -kP for {}", path_ref.display()),
                    e,
                )
            })?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(CelebornError::celeborn_io(format!(
                "df -kP failed for {} (status {}): {}",
                path_ref.display(),
                output.status,
                stderr.trim()
            )));
        }

        let stdout = String::from_utf8_lossy(&output.stdout);
        Self::parse_df_posix_output(&stdout)
    }

    /// Parses POSIX `df -kP` stdout into a [`DiskSpaceInfo`].
    pub fn parse_df_posix_output(stdout: &str) -> Result<DiskSpaceInfo> {
        let data_line = stdout
            .lines()
            .rev()
            .find(|line| !line.trim().is_empty())
            .ok_or_else(|| CelebornError::celeborn_io("Empty output from df -kP"))?;

        let tokens: Vec<&str> = data_line.split_whitespace().collect();
        // POSIX format: <fs> <1024-blocks> <Used> <Available> <Capacity%> <Mounted on...>
        // Locate the capacity column (ends with '%' or is '-') from the right-ish side so
        // filesystem names with spaces don't shift indices.
        let cap_idx = tokens
            .iter()
            .enumerate()
            .skip(4)
            .find(|(_, tok)| tok.ends_with('%') || **tok == "-")
            .map(|(i, _)| i)
            .ok_or_else(|| {
                CelebornError::celeborn_io(format!("Unexpected df -kP output line: {data_line}"))
            })?;

        if cap_idx < 4 || cap_idx + 1 >= tokens.len() {
            return Err(CelebornError::celeborn_io(format!(
                "Malformed df -kP output line: {data_line}"
            )));
        }

        let total_kib: i64 = tokens[cap_idx - 3].parse().map_err(|e| {
            CelebornError::celeborn_io(format!(
                "Invalid df total blocks '{}': {e}",
                tokens[cap_idx - 3]
            ))
        })?;
        let used_kib: i64 = tokens[cap_idx - 2].parse().map_err(|e| {
            CelebornError::celeborn_io(format!(
                "Invalid df used blocks '{}': {e}",
                tokens[cap_idx - 2]
            ))
        })?;
        let avail_kib: i64 = tokens[cap_idx - 1].parse().map_err(|e| {
            CelebornError::celeborn_io(format!(
                "Invalid df available blocks '{}': {e}",
                tokens[cap_idx - 1]
            ))
        })?;
        let mount_point = tokens[cap_idx + 1..].join(" ");

        Ok(DiskSpaceInfo {
            total_bytes: total_kib.saturating_mul(1024),
            used_bytes: used_kib.saturating_mul(1024),
            usable_bytes: avail_kib.saturating_mul(1024),
            mount_point,
        })
    }

    /// Returns the total space in bytes for the filesystem containing `path`.
    pub fn get_total_space(path: impl AsRef<Path>) -> Result<i64> {
        Ok(Self::get_disk_space(path)?.total_bytes)
    }

    /// Returns the usable (available) space in bytes for the filesystem containing `path`.
    pub fn get_usable_space(path: impl AsRef<Path>) -> Result<i64> {
        Ok(Self::get_disk_space(path)?.usable_bytes)
    }

    /// Computes the actual reserved disk space in bytes, taking the larger of `disk_reserve_size`
    /// and `total_space * disk_reserve_ratio`, matching `DiskUtils.getActualReserveSize`.
    pub fn get_actual_reserve_size(
        disk_info: &DiskInfo,
        disk_reserve_size: i64,
        disk_reserve_ratio: Option<f64>,
    ) -> i64 {
        let Some(ratio) = disk_reserve_ratio else {
            return disk_reserve_size;
        };
        let total_space = Self::get_total_space(&disk_info.mount_point)
            .ok()
            .filter(|&v| v > 0)
            .or_else(|| (disk_info.total_space > 0).then_some(disk_info.total_space));

        match total_space {
            Some(total) => {
                Self::get_actual_reserve_size_for_total(total, disk_reserve_size, Some(ratio))
            }
            None => disk_reserve_size,
        }
    }

    /// Pure calculation helper taking an explicit `total_space`.
    pub fn get_actual_reserve_size_for_total(
        total_space: i64,
        disk_reserve_size: i64,
        disk_reserve_ratio: Option<f64>,
    ) -> i64 {
        let mut actual_reserve_size = disk_reserve_size;
        if let Some(ratio) = disk_reserve_ratio {
            if total_space > 0 && ratio.is_finite() && ratio > 0.0 {
                let ratio_reserve = ((total_space as f64) * ratio) as i64;
                if ratio_reserve > actual_reserve_size {
                    actual_reserve_size = ratio_reserve;
                }
            }
        }
        actual_reserve_size
    }
}

// ============================================================================
// KeyLock (Striped Per-Key Sync & Async Locking)
// ============================================================================

const DEFAULT_KEY_LOCK_STRIPES: usize = 64;

struct SyncKeySlot {
    locked: Mutex<bool>,
    cvar: Condvar,
}

impl SyncKeySlot {
    fn new() -> Self {
        Self {
            locked: Mutex::new(false),
            cvar: Condvar::new(),
        }
    }
}

struct SyncKeyEntry {
    slot: Arc<SyncKeySlot>,
    refs: usize,
}

/// Striped per-key synchronous mutual exclusion lock mirroring `org.apache.celeborn.common.util.KeyLock`.
///
/// Shards key lookup tables across `N` stripes to reduce contention while giving each distinct key
/// its own lock slot that is automatically reclaimed when no thread holds or awaits it.
pub struct KeyLock<K> {
    shards: Vec<Mutex<HashMap<K, SyncKeyEntry>>>,
    hasher: std::collections::hash_map::RandomState,
}

impl<K: Eq + Hash> Default for KeyLock<K> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: Eq + Hash> KeyLock<K> {
    /// Creates a `KeyLock` with the default number of stripes (64).
    pub fn new() -> Self {
        Self::with_stripes(DEFAULT_KEY_LOCK_STRIPES)
    }

    /// Creates a `KeyLock` with `stripes` shards (minimum 1).
    pub fn with_stripes(stripes: usize) -> Self {
        let count = stripes.max(1);
        let mut shards = Vec::with_capacity(count);
        for _ in 0..count {
            shards.push(Mutex::new(HashMap::new()));
        }
        Self {
            shards,
            hasher: std::collections::hash_map::RandomState::new(),
        }
    }

    fn shard_index(&self, key: &K) -> usize {
        (self.hasher.hash_one(key) as usize) % self.shards.len()
    }

    fn release_ref(&self, shard_idx: usize, key: &K, slot: &Arc<SyncKeySlot>) {
        let mut shard = self.shards[shard_idx].lock();
        if let Some(entry) = shard.get_mut(key) {
            debug_assert!(Arc::ptr_eq(&entry.slot, slot));
            debug_assert!(entry.refs > 0);
            entry.refs = entry.refs.saturating_sub(1);
            if entry.refs == 0 {
                shard.remove(key);
            }
        }
    }

    /// Acquires exclusive ownership of `key` and returns an RAII [`KeyLockGuard`].
    pub fn lock(&self, key: K) -> KeyLockGuard<'_, K>
    where
        K: Clone,
    {
        let shard_idx = self.shard_index(&key);
        let slot = {
            let mut shard = self.shards[shard_idx].lock();
            if let Some(entry) = shard.get_mut(&key) {
                entry.refs += 1;
                Arc::clone(&entry.slot)
            } else {
                let slot = Arc::new(SyncKeySlot::new());
                shard.insert(
                    key.clone(),
                    SyncKeyEntry {
                        slot: Arc::clone(&slot),
                        refs: 1,
                    },
                );
                slot
            }
        };

        let mut locked = slot.locked.lock();
        while *locked {
            slot.cvar.wait(&mut locked);
        }
        *locked = true;
        drop(locked);

        KeyLockGuard {
            parent: self,
            shard_idx,
            key,
            slot,
        }
    }

    /// Runs `f` while exclusively holding the lock for `key`, matching `KeyLock.withLock`.
    pub fn with_lock<T, F>(&self, key: K, f: F) -> T
    where
        K: Clone,
        F: FnOnce() -> T,
    {
        let _guard = self.lock(key);
        f()
    }

    /// Returns the number of currently active (held or waited-on) key entries across all shards.
    pub fn active_key_count(&self) -> usize {
        self.shards.iter().map(|s| s.lock().len()).sum()
    }
}

/// RAII guard returned by [`KeyLock::lock`]. Releases the key lock and reclaims idle slots on drop.
pub struct KeyLockGuard<'a, K: Eq + Hash> {
    parent: &'a KeyLock<K>,
    shard_idx: usize,
    key: K,
    slot: Arc<SyncKeySlot>,
}

impl<K: Eq + Hash> Drop for KeyLockGuard<'_, K> {
    fn drop(&mut self) {
        {
            let mut locked = self.slot.locked.lock();
            *locked = false;
            self.slot.cvar.notify_one();
        }
        self.parent
            .release_ref(self.shard_idx, &self.key, &self.slot);
    }
}

struct AsyncKeyEntry {
    mutex: Arc<tokio::sync::Mutex<()>>,
    refs: usize,
}

/// Striped per-key asynchronous mutual exclusion lock built on `tokio::sync::Mutex`.
///
/// Cancellation-safe and panic-safe: idle key entries are reclaimed automatically when the last
/// holder or cancelled waiter drops.
pub struct AsyncKeyLock<K> {
    shards: Vec<Mutex<HashMap<K, AsyncKeyEntry>>>,
    hasher: std::collections::hash_map::RandomState,
}

impl<K: Eq + Hash> Default for AsyncKeyLock<K> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: Eq + Hash> AsyncKeyLock<K> {
    /// Creates an `AsyncKeyLock` with the default number of stripes (64).
    pub fn new() -> Self {
        Self::with_stripes(DEFAULT_KEY_LOCK_STRIPES)
    }

    /// Creates an `AsyncKeyLock` with `stripes` shards (minimum 1).
    pub fn with_stripes(stripes: usize) -> Self {
        let count = stripes.max(1);
        let mut shards = Vec::with_capacity(count);
        for _ in 0..count {
            shards.push(Mutex::new(HashMap::new()));
        }
        Self {
            shards,
            hasher: std::collections::hash_map::RandomState::new(),
        }
    }

    fn shard_index(&self, key: &K) -> usize {
        (self.hasher.hash_one(key) as usize) % self.shards.len()
    }

    fn release_ref(&self, shard_idx: usize, key: &K) {
        let mut shard = self.shards[shard_idx].lock();
        if let Some(entry) = shard.get_mut(key) {
            debug_assert!(entry.refs > 0);
            entry.refs = entry.refs.saturating_sub(1);
            if entry.refs == 0 {
                shard.remove(key);
            }
        }
    }

    /// Asynchronously acquires exclusive ownership of `key` and returns an [`AsyncKeyLockGuard`].
    pub async fn lock(&self, key: K) -> AsyncKeyLockGuard<'_, K>
    where
        K: Clone,
    {
        struct WaiterCleanup<'a, K: Eq + Hash> {
            parent: &'a AsyncKeyLock<K>,
            shard_idx: usize,
            key: Option<K>,
        }

        impl<K: Eq + Hash> Drop for WaiterCleanup<'_, K> {
            fn drop(&mut self) {
                if let Some(ref key) = self.key {
                    self.parent.release_ref(self.shard_idx, key);
                }
            }
        }

        let shard_idx = self.shard_index(&key);
        let mutex = {
            let mut shard = self.shards[shard_idx].lock();
            if let Some(entry) = shard.get_mut(&key) {
                entry.refs += 1;
                Arc::clone(&entry.mutex)
            } else {
                let mutex = Arc::new(tokio::sync::Mutex::new(()));
                shard.insert(
                    key.clone(),
                    AsyncKeyEntry {
                        mutex: Arc::clone(&mutex),
                        refs: 1,
                    },
                );
                mutex
            }
        };

        let mut waiter = WaiterCleanup {
            parent: self,
            shard_idx,
            key: Some(key),
        };

        let owned_guard = mutex.lock_owned().await;
        let key = waiter
            .key
            .take()
            .expect("key remains armed until async lock acquisition completes");

        AsyncKeyLockGuard {
            parent: self,
            shard_idx,
            key,
            guard: Some(owned_guard),
        }
    }

    /// Runs an async closure while exclusively holding the lock for `key`.
    pub async fn with_lock<T, F, Fut>(&self, key: K, f: F) -> T
    where
        K: Clone,
        F: FnOnce() -> Fut,
        Fut: Future<Output = T>,
    {
        let _guard = self.lock(key).await;
        f().await
    }

    /// Returns the number of currently active (held or waited-on) key entries across all shards.
    pub fn active_key_count(&self) -> usize {
        self.shards.iter().map(|s| s.lock().len()).sum()
    }
}

/// RAII guard returned by [`AsyncKeyLock::lock`].
pub struct AsyncKeyLockGuard<'a, K: Eq + Hash> {
    parent: &'a AsyncKeyLock<K>,
    shard_idx: usize,
    key: K,
    guard: Option<tokio::sync::OwnedMutexGuard<()>>,
}

impl<K: Eq + Hash> Drop for AsyncKeyLockGuard<'_, K> {
    fn drop(&mut self) {
        // Release the tokio OwnedMutexGuard first so waiters can proceed before
        // taking the shard lock to decrement the reference count.
        drop(self.guard.take());
        self.parent.release_ref(self.shard_idx, &self.key);
    }
}

// ============================================================================
// WorkerStatusUtils
// ============================================================================

/// Worker lifecycle state checks mirroring `org.apache.celeborn.common.util.WorkerStatusUtils`.
pub struct WorkerStatusUtils;

impl WorkerStatusUtils {
    /// Returns `true` if `worker_status` has reached the terminal state for `worker_event_info`.
    pub fn meet_final_state(
        worker_event_info: &WorkerEventInfo,
        worker_status: Option<&WorkerStatus>,
    ) -> bool {
        match worker_event_info.event_type() {
            Some(WorkerEventType::DecommissionThenIdle) => {
                worker_status.and_then(WorkerStatus::state) == Some(pb_worker_status::State::Idle)
            }
            Some(WorkerEventType::Recommission | WorkerEventType::None) => {
                worker_status.and_then(WorkerStatus::state) == Some(pb_worker_status::State::Normal)
            }
            Some(
                WorkerEventType::Immediately
                | WorkerEventType::Decommission
                | WorkerEventType::Graceful,
            )
            | None => false,
        }
    }
}

// ============================================================================
// ShutdownHookManager
// ============================================================================

/// Unique registration identifier for a shutdown hook.
pub type ShutdownHookId = u64;

type ShutdownHookFn = Arc<dyn Fn() + Send + Sync + 'static>;

#[derive(Clone)]
struct HookEntry {
    id: ShutdownHookId,
    name: String,
    priority: i32,
    timeout: Duration,
    hook: ShutdownHookFn,
}

/// Runs registered shutdown hooks deterministically in descending priority order,
/// enforcing per-hook timeouts.
///
/// Mirrors `org.apache.celeborn.common.util.ShutdownHookManager`.
pub struct ShutdownHookManager {
    hooks: Mutex<Vec<HookEntry>>,
    shutdown_in_progress: AtomicBool,
    next_id: AtomicU64,
}

static GLOBAL_SHUTDOWN_HOOK_MANAGER: Lazy<ShutdownHookManager> =
    Lazy::new(ShutdownHookManager::new);

impl Default for ShutdownHookManager {
    fn default() -> Self {
        Self::new()
    }
}

impl ShutdownHookManager {
    /// Returns the process-wide singleton [`ShutdownHookManager`].
    pub fn global() -> &'static Self {
        &GLOBAL_SHUTDOWN_HOOK_MANAGER
    }

    /// Creates an isolated [`ShutdownHookManager`] instance (primarily for testing).
    pub fn new() -> Self {
        Self {
            hooks: Mutex::new(Vec::new()),
            shutdown_in_progress: AtomicBool::new(false),
            next_id: AtomicU64::new(1),
        }
    }

    /// Computes the shutdown hook timeout from `CelebornConf`, clamped to at least 1000 ms.
    pub fn get_shutdown_timeout(conf: &CelebornConf) -> Duration {
        let ms = conf
            .worker_graceful_shutdown_timeout_ms()
            .unwrap_or(600_000)
            .max(SHUTDOWN_TIMEOUT_MINIMUM_MS);
        Duration::from_millis(ms as u64)
    }

    /// Registers a shutdown hook with the given `priority` (higher runs earlier) and default timeout.
    pub fn add_shutdown_hook<F>(&self, priority: i32, hook: F) -> Result<ShutdownHookId>
    where
        F: Fn() + Send + Sync + 'static,
    {
        let timeout = Self::get_shutdown_timeout(&CelebornConf::new());
        self.add_named_shutdown_hook("shutdown-hook", priority, timeout, hook)
    }

    /// Registers a shutdown hook with an explicit `priority` and `timeout`.
    pub fn add_shutdown_hook_with_timeout<F>(
        &self,
        priority: i32,
        timeout: Duration,
        hook: F,
    ) -> Result<ShutdownHookId>
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.add_named_shutdown_hook("shutdown-hook", priority, timeout, hook)
    }

    /// Registers a named shutdown hook with an explicit `priority` and `timeout`.
    pub fn add_named_shutdown_hook<F>(
        &self,
        name: impl Into<String>,
        priority: i32,
        timeout: Duration,
        hook: F,
    ) -> Result<ShutdownHookId>
    where
        F: Fn() + Send + Sync + 'static,
    {
        if self.shutdown_in_progress.load(Ordering::SeqCst) {
            return Err(CelebornError::runtime(
                "Shutdown in progress, cannot add a shutdownHook",
            ));
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let mut hooks = self.hooks.lock();
        if self.shutdown_in_progress.load(Ordering::SeqCst) {
            return Err(CelebornError::runtime(
                "Shutdown in progress, cannot add a shutdownHook",
            ));
        }
        hooks.push(HookEntry {
            id,
            name: name.into(),
            priority,
            timeout,
            hook: Arc::new(hook),
        });
        Ok(id)
    }

    /// Updates the timeout of all currently registered shutdown hooks.
    pub fn update_timeout(&self, timeout: Duration) {
        let mut hooks = self.hooks.lock();
        for entry in hooks.iter_mut() {
            entry.timeout = timeout;
        }
    }

    /// Removes a previously registered shutdown hook by ID.
    pub fn remove_shutdown_hook(&self, id: ShutdownHookId) -> Result<bool> {
        if self.shutdown_in_progress.load(Ordering::SeqCst) {
            return Err(CelebornError::runtime(
                "Shutdown in progress, cannot remove a shutdownHook",
            ));
        }
        let mut hooks = self.hooks.lock();
        let before = hooks.len();
        hooks.retain(|e| e.id != id);
        Ok(hooks.len() != before)
    }

    /// Returns `true` if a hook with `id` is currently registered.
    pub fn has_shutdown_hook(&self, id: ShutdownHookId) -> bool {
        self.hooks.lock().iter().any(|e| e.id == id)
    }

    /// Returns `true` if shutdown execution has started.
    pub fn is_shutdown_in_progress(&self) -> bool {
        self.shutdown_in_progress.load(Ordering::SeqCst)
    }

    /// Removes all registered shutdown hooks.
    pub fn clear_shutdown_hooks(&self) {
        self.hooks.lock().clear();
    }

    fn hooks_in_order(&self) -> Vec<HookEntry> {
        let mut entries = self.hooks.lock().clone();
        // Higher priority executes first; preserve registration order on ties.
        entries.sort_by(|a, b| b.priority.cmp(&a.priority).then_with(|| a.id.cmp(&b.id)));
        entries
    }

    /// Executes all registered shutdown hooks sequentially in descending priority order,
    /// returning the number of hooks that timed out.
    pub fn execute_shutdown(&self) -> usize {
        if self.shutdown_in_progress.swap(true, Ordering::SeqCst) {
            info!("Shutdown process invoked a second time: ignoring");
            return 0;
        }
        let started = Instant::now();
        let mut timeouts = 0usize;

        for entry in self.hooks_in_order() {
            info!(
                "Executing shutdown hook '{}' (priority={}, timeout={})",
                entry.name,
                entry.priority,
                Utils::ms_duration_to_string(entry.timeout.as_millis() as i64)
            );
            let (tx, rx) = mpsc::channel();
            let hook_fn = Arc::clone(&entry.hook);
            let hook_name = entry.name.clone();
            let spawn_res = std::thread::Builder::new()
                .name(format!("celeborn-shutdown-hook-{}", entry.id))
                .spawn(move || {
                    let result =
                        std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                            (hook_fn)();
                        }));
                    let _ = tx.send(result);
                });

            match spawn_res {
                Ok(_handle) => match rx.recv_timeout(entry.timeout) {
                    Ok(Ok(())) => {}
                    Ok(Err(_panic)) => {
                        warn!("ShutdownHook '{}' panicked", hook_name);
                    }
                    Err(mpsc::RecvTimeoutError::Timeout) => {
                        timeouts += 1;
                        warn!("ShutdownHook '{}' timeout", hook_name);
                    }
                    Err(mpsc::RecvTimeoutError::Disconnected) => {
                        warn!("ShutdownHook '{}' terminated unexpectedly", hook_name);
                    }
                },
                Err(e) => {
                    warn!(
                        "Failed to spawn thread for ShutdownHook '{}': {}",
                        hook_name, e
                    );
                }
            }
        }

        debug!(
            "Completed shutdown in {:.3} seconds; Timeouts: {}",
            started.elapsed().as_secs_f64(),
            timeouts
        );
        timeouts
    }

    /// Async counterpart to [`Self::execute_shutdown`] using `tokio::time::timeout`.
    pub async fn execute_shutdown_async(&self) -> usize {
        if self.shutdown_in_progress.swap(true, Ordering::SeqCst) {
            info!("Shutdown process invoked a second time: ignoring");
            return 0;
        }
        let started = Instant::now();
        let mut timeouts = 0usize;

        for entry in self.hooks_in_order() {
            let hook_fn = Arc::clone(&entry.hook);
            let hook_name = entry.name.clone();
            let handle = tokio::task::spawn_blocking(move || {
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                    (hook_fn)();
                }));
            });
            match tokio::time::timeout(entry.timeout, handle).await {
                Ok(Ok(())) => {}
                Ok(Err(join_err)) => {
                    warn!("ShutdownHook '{}' failed: {}", hook_name, join_err);
                }
                Err(_) => {
                    timeouts += 1;
                    warn!("ShutdownHook '{}' timeout", hook_name);
                }
            }
        }

        debug!(
            "Completed async shutdown in {:.3} seconds; Timeouts: {}",
            started.elapsed().as_secs_f64(),
            timeouts
        );
        timeouts
    }
}

// ============================================================================
// SignalUtils (SIGINT / SIGTERM / SIGHUP Async Hooks)
// ============================================================================

/// POSIX signals tracked by [`SignalUtils`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PosixSignal {
    Term,
    Int,
    Hup,
}

impl PosixSignal {
    /// Returns the short signal name matching Java `sun.misc.Signal` (`"TERM"`, `"INT"`, `"HUP"`).
    #[inline]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Term => "TERM",
            Self::Int => "INT",
            Self::Hup => "HUP",
        }
    }

    /// Parses `"TERM"` / `"SIGTERM"`, `"INT"` / `"SIGINT"`, or `"HUP"` / `"SIGHUP"` (case-insensitive).
    pub fn from_name(name: &str) -> Option<Self> {
        match name.trim().to_ascii_uppercase().as_str() {
            "TERM" | "SIGTERM" => Some(Self::Term),
            "INT" | "SIGINT" => Some(Self::Int),
            "HUP" | "SIGHUP" => Some(Self::Hup),
            _ => None,
        }
    }
}

impl fmt::Display for PosixSignal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

type SignalAction = Arc<dyn Fn() -> bool + Send + Sync + 'static>;

/// Thread-safe registry for POSIX signal callbacks and async Tokio signal listeners.
///
/// Mirrors `org.apache.celeborn.common.util.SignalUtils` under `#![forbid(unsafe_code)]`.
pub struct SignalRegistry {
    logger_registered: AtomicBool,
    handlers: Mutex<HashMap<PosixSignal, Vec<SignalAction>>>,
}

static GLOBAL_SIGNAL_REGISTRY: Lazy<Arc<SignalRegistry>> =
    Lazy::new(|| Arc::new(SignalRegistry::new()));

impl Default for SignalRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl SignalRegistry {
    /// Creates an isolated [`SignalRegistry`] (useful for unit testing).
    pub fn new() -> Self {
        Self {
            logger_registered: AtomicBool::new(false),
            handlers: Mutex::new(HashMap::new()),
        }
    }

    /// Registers a default logging handler for `TERM`, `HUP`, and `INT` once.
    pub fn register_logger(&self) {
        if self.logger_registered.swap(true, Ordering::SeqCst) {
            return;
        }
        for sig in [PosixSignal::Term, PosixSignal::Hup, PosixSignal::Int] {
            self.register(sig, move || {
                error!("RECEIVED SIGNAL {}", sig.name());
                false
            });
        }
    }

    /// Registers an action callback for `signal`.
    ///
    /// Callbacks return `true` if the signal is handled (suppressing escalation) or `false` to
    /// allow escalation, matching `SignalUtils.register`.
    pub fn register<F>(&self, signal: PosixSignal, action: F)
    where
        F: Fn() -> bool + Send + Sync + 'static,
    {
        let mut map = self.handlers.lock();
        let entry = map.entry(signal).or_insert_with(|| {
            info!("Registering signal handler for {}", signal.name());
            Vec::new()
        });
        entry.push(Arc::new(action));
    }

    /// Registers an action callback by signal name (e.g. `"TERM"`, `"SIGINT"`, `"HUP"`).
    pub fn register_by_name<F>(&self, signal_name: &str, action: F) -> Result<()>
    where
        F: Fn() -> bool + Send + Sync + 'static,
    {
        let sig = PosixSignal::from_name(signal_name).ok_or_else(|| {
            CelebornError::invalid_config(format!("Unsupported POSIX signal: {signal_name}"))
        })?;
        self.register(sig, action);
        Ok(())
    }

    /// Invokes every registered action for `signal` without short-circuiting.
    ///
    /// Returns `true` if at least one handler claimed the signal (`!escalate`), or `false` if all
    /// handlers returned `false` (escalate).
    pub fn dispatch_signal(&self, signal: PosixSignal) -> bool {
        let actions: Vec<SignalAction> = {
            let map = self.handlers.lock();
            map.get(&signal).cloned().unwrap_or_default()
        };
        let mut handled = false;
        for action in actions {
            if action() {
                handled = true;
            }
        }
        handled
    }

    /// Spawns a Tokio background task listening for `SIGTERM`, `SIGINT`, and `SIGHUP` on Unix
    /// (or Ctrl-C on non-Unix) and dispatching into this registry.
    ///
    /// Whenever an unhandled `SIGTERM`/`SIGINT` arrives, the task sends the signal on the returned
    /// [`tokio::sync::watch::Receiver<Option<PosixSignal>>`].
    pub fn spawn_async_listener(
        self: &Arc<Self>,
    ) -> Result<(
        tokio::sync::watch::Receiver<Option<PosixSignal>>,
        tokio::task::JoinHandle<()>,
    )> {
        let (tx, rx) = tokio::sync::watch::channel(None);
        let registry = Arc::clone(self);

        #[cfg(unix)]
        {
            use tokio::signal::unix::{signal, SignalKind};
            let mut sig_term = signal(SignalKind::terminate()).map_err(|e| {
                CelebornError::celeborn_io_with_source("Failed to register SIGTERM handler", e)
            })?;
            let mut sig_int = signal(SignalKind::interrupt()).map_err(|e| {
                CelebornError::celeborn_io_with_source("Failed to register SIGINT handler", e)
            })?;
            let mut sig_hup = signal(SignalKind::hangup()).map_err(|e| {
                CelebornError::celeborn_io_with_source("Failed to register SIGHUP handler", e)
            })?;

            let handle = tokio::spawn(async move {
                loop {
                    let received = tokio::select! {
                        Some(()) = sig_term.recv() => PosixSignal::Term,
                        Some(()) = sig_int.recv() => PosixSignal::Int,
                        Some(()) = sig_hup.recv() => PosixSignal::Hup,
                        else => break,
                    };
                    let handled = registry.dispatch_signal(received);
                    if !handled && matches!(received, PosixSignal::Term | PosixSignal::Int) {
                        let _ = tx.send(Some(received));
                        break;
                    }
                }
            });
            Ok((rx, handle))
        }

        #[cfg(not(unix))]
        {
            let handle = tokio::spawn(async move {
                if tokio::signal::ctrl_c().await.is_ok() {
                    let handled = registry.dispatch_signal(PosixSignal::Int);
                    if !handled {
                        let _ = tx.send(Some(PosixSignal::Int));
                    }
                }
            });
            Ok((rx, handle))
        }
    }
}

/// Static facade over the global [`SignalRegistry`], mirroring `SignalUtils`.
pub struct SignalUtils;

impl SignalUtils {
    /// Returns the global [`SignalRegistry`].
    pub fn global() -> &'static Arc<SignalRegistry> {
        &GLOBAL_SIGNAL_REGISTRY
    }

    /// Registers the default signal logger for `TERM`, `HUP`, and `INT`.
    pub fn register_logger() {
        GLOBAL_SIGNAL_REGISTRY.register_logger();
    }

    /// Registers a callback for `signal` on the global registry.
    pub fn register<F>(signal: PosixSignal, action: F)
    where
        F: Fn() -> bool + Send + Sync + 'static,
    {
        GLOBAL_SIGNAL_REGISTRY.register(signal, action);
    }

    /// Registers a callback by signal name on the global registry.
    pub fn register_by_name<F>(signal_name: &str, action: F) -> Result<()>
    where
        F: Fn() -> bool + Send + Sync + 'static,
    {
        GLOBAL_SIGNAL_REGISTRY.register_by_name(signal_name, action)
    }

    /// Waits asynchronously for either `SIGTERM` or `SIGINT`.
    pub async fn wait_for_shutdown_signal() -> Result<PosixSignal> {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{signal, SignalKind};
            let mut sig_term = signal(SignalKind::terminate()).map_err(|e| {
                CelebornError::celeborn_io_with_source("Failed to register SIGTERM handler", e)
            })?;
            let mut sig_int = signal(SignalKind::interrupt()).map_err(|e| {
                CelebornError::celeborn_io_with_source("Failed to register SIGINT handler", e)
            })?;
            tokio::select! {
                _ = sig_term.recv() => Ok(PosixSignal::Term),
                _ = sig_int.recv() => Ok(PosixSignal::Int),
            }
        }
        #[cfg(not(unix))]
        {
            tokio::signal::ctrl_c().await.map_err(|e| {
                CelebornError::celeborn_io_with_source("Failed to wait for Ctrl-C signal", e)
            })?;
            Ok(PosixSignal::Int)
        }
    }
}

// ============================================================================
// CelebornHadoopUtils (HDFS / S3A / OSS Configuration Extraction)
// ============================================================================

/// Pure-Rust representation of a Hadoop `Configuration` property bag extracted from `CelebornConf`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HadoopConfiguration {
    props: BTreeMap<String, String>,
}

impl HadoopConfiguration {
    /// Creates an empty `HadoopConfiguration`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Inserts or overrides a Hadoop configuration property.
    pub fn set(&mut self, key: impl Into<String>, value: impl Into<String>) {
        self.props.insert(key.into(), value.into());
    }

    /// Gets a property value by key.
    pub fn get(&self, key: &str) -> Option<&str> {
        self.props.get(key).map(String::as_str)
    }

    /// Gets a property value or returns `default`.
    pub fn get_or<'a>(&'a self, key: &str, default: &'a str) -> &'a str {
        self.get(key).unwrap_or(default)
    }

    /// Parses a boolean property value or returns `default`.
    pub fn get_bool(&self, key: &str, default: bool) -> bool {
        self.get(key)
            .and_then(|v| match v.trim().to_ascii_lowercase().as_str() {
                "true" => Some(true),
                "false" => Some(false),
                _ => None,
            })
            .unwrap_or(default)
    }

    /// Parses an integer property value or returns `default`.
    pub fn get_i32(&self, key: &str, default: i32) -> i32 {
        self.get(key)
            .and_then(|v| v.trim().parse::<i32>().ok())
            .unwrap_or(default)
    }

    /// Returns a reference to all key-value properties.
    pub fn as_map(&self) -> &BTreeMap<String, String> {
        &self.props
    }

    /// Consumes this configuration and returns the underlying property map.
    pub fn into_map(self) -> BTreeMap<String, String> {
        self.props
    }

    /// Converts properties into a `HashMap<String, String>` suitable for `hdfs-native`.
    pub fn to_hash_map(&self) -> HashMap<String, String> {
        self.props
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }
}

/// Extracted HDFS client configuration for `hdfs-native`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HdfsClientConfig {
    pub dir: String,
    pub scheme: String,
    pub default_fs: String,
    pub replication: i32,
    pub kerberos_enabled: bool,
    pub kerberos_principal: Option<String>,
    pub kerberos_keytab: Option<String>,
    pub properties: BTreeMap<String, String>,
}

/// Extracted S3/S3A client configuration for rustls-backed S3 multipart upload/read/expiry clients.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3ClientConfig {
    pub dir: String,
    pub bucket: String,
    pub prefix: String,
    pub endpoint: Option<String>,
    pub region: String,
    pub access_key: Option<String>,
    pub secret_key: Option<String>,
    pub session_token: Option<String>,
    pub path_style_access: bool,
    pub max_retries: i32,
    pub base_delay_ms: i32,
    pub max_backoff_ms: i32,
    pub properties: BTreeMap<String, String>,
}

/// Extracted Aliyun OSS client configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OssClientConfig {
    pub dir: String,
    pub bucket: String,
    pub prefix: String,
    pub endpoint: String,
    pub access_key: String,
    pub secret_key: String,
    pub ignore_credentials: bool,
    pub properties: BTreeMap<String, String>,
}

static HADOOP_OVERRIDE_LOG_PRINTED: AtomicBool = AtomicBool::new(false);

/// Extracts Hadoop, HDFS, S3A, and OSS settings from `CelebornConf`.
///
/// Mirrors `org.apache.celeborn.common.util.CelebornHadoopUtils`.
pub struct CelebornHadoopUtils;

impl CelebornHadoopUtils {
    /// Builds a [`HadoopConfiguration`] from `conf`, applying Celeborn's default overrides for
    /// HDFS, S3A, and OSS before overlaying any user-provided `celeborn.hadoop.*` properties.
    pub fn new_configuration(conf: &CelebornConf) -> Result<HadoopConfiguration> {
        let mut hadoop_conf = HadoopConfiguration::new();
        hadoop_conf.set("fs.automatic.close", "false");

        let hdfs_dir = conf.hdfs_dir()?;
        if !hdfs_dir.is_empty() {
            let scheme = extract_uri_scheme(&hdfs_dir).unwrap_or("hdfs");
            let disable_cache_name = format!("fs.{scheme}.impl.disable.cache");
            hadoop_conf.set("dfs.replication", "2");
            hadoop_conf.set(&disable_cache_name, "false");
            if HADOOP_OVERRIDE_LOG_PRINTED
                .compare_exchange(false, true, Ordering::SeqCst, Ordering::Relaxed)
                .is_ok()
            {
                info!(
                    "Celeborn overrides some HDFS settings defined in Hadoop configuration files, \
                     including '{disable_cache_name}=false' and 'dfs.replication=2'. \
                     It can be overridden again in Celeborn configuration with the additional \
                     prefix 'celeborn.hadoop.', e.g. 'celeborn.hadoop.dfs.replication=3'"
                );
            }
        }

        let s3_dir = conf.s3_dir()?;
        let oss_dir = conf.oss_dir()?;

        if !s3_dir.is_empty() {
            let region = conf.s3_endpoint_region()?;
            if region.is_empty() {
                return Err(CelebornError::celeborn(
                    "S3 storage is enabled but s3EndpointRegion is not set",
                ));
            }
            hadoop_conf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem");
            hadoop_conf.set("fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem");
            hadoop_conf.set(
                "fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider,\
                 org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider,\
                 com.amazonaws.auth.EnvironmentVariableCredentialsProvider,\
                 org.apache.hadoop.fs.s3a.auth.IAMInstanceCredentialsProvider",
            );
            hadoop_conf.set("fs.s3a.endpoint.region", region);
        } else if !oss_dir.is_empty() {
            let access_key = conf.oss_access_key()?;
            let secret_key = conf.oss_secret_key()?;
            let endpoint = conf.oss_endpoint()?;
            if access_key.is_empty() || secret_key.is_empty() || endpoint.is_empty() {
                return Err(CelebornError::celeborn(
                    "OSS storage is enabled but ossAccessKey, ossSecretKey, or ossEndpoint is not set",
                ));
            }
            if conf.oss_ignore_credentials()? {
                hadoop_conf.set("fs.oss.credentials.provider", "");
            }
            hadoop_conf.set(
                "fs.oss.impl",
                "org.apache.hadoop.fs.aliyun.oss.AliyunOSSFileSystem",
            );
            hadoop_conf.set("fs.oss.accessKeyId", access_key);
            hadoop_conf.set("fs.oss.accessKeySecret", secret_key);
            hadoop_conf.set("fs.oss.endpoint", endpoint);
        }

        Self::append_spark_hadoop_configs(conf, &mut hadoop_conf);
        Ok(hadoop_conf)
    }

    /// Copies all `celeborn.hadoop.<k>=<v>` settings into `hadoop_conf` as `<k>=<v>`.
    pub fn append_spark_hadoop_configs(conf: &CelebornConf, hadoop_conf: &mut HadoopConfiguration) {
        for (key, value) in conf.hadoop_conf_properties() {
            hadoop_conf.set(key, value);
        }
    }

    /// Validates Kerberos authentication configuration when
    /// `hadoop.security.authentication=kerberos`, matching `CelebornHadoopUtils.initKerberos`.
    ///
    /// Returns `Ok(true)` if Kerberos auth is enabled, `Ok(false)` otherwise.
    pub fn validate_kerberos(
        conf: &CelebornConf,
        hadoop_conf: &HadoopConfiguration,
    ) -> Result<bool> {
        let auth = hadoop_conf
            .get("hadoop.security.authentication")
            .unwrap_or("simple");
        if !auth.eq_ignore_ascii_case("kerberos") {
            return Ok(false);
        }

        let principal = conf.hdfs_storage_kerberos_principal()?;
        let keytab = conf.hdfs_storage_kerberos_keytab()?;
        match (principal, keytab) {
            (Some(p), Some(k)) => {
                info!("Attempting to login to Kerberos using principal: {p} and keytab: {k}");
                if !Path::new(&k).exists() {
                    return Err(CelebornError::celeborn(format!(
                        "Keytab file: {k} does not exist"
                    )));
                }
            }
            _ => {
                info!(
                    "Kerberos is enabled without principal and keytab supplied, \
                     assuming keytab is managed externally"
                );
            }
        }
        Ok(true)
    }

    /// Extracts typed HDFS configuration for `hdfs-native`, or `Ok(None)` if HDFS is not configured.
    pub fn extract_hdfs_config(conf: &CelebornConf) -> Result<Option<HdfsClientConfig>> {
        let hdfs_dir = conf.hdfs_dir()?;
        if hdfs_dir.is_empty() {
            return Ok(None);
        }
        let hadoop_conf = Self::new_configuration(conf)?;
        let kerberos_enabled = Self::validate_kerberos(conf, &hadoop_conf)?;
        let scheme = extract_uri_scheme(&hdfs_dir).unwrap_or("hdfs").to_string();
        let default_fs = hadoop_conf
            .get("fs.defaultFS")
            .map(ToString::to_string)
            .unwrap_or_else(|| extract_uri_authority_root(&hdfs_dir));
        let replication = hadoop_conf.get_i32("dfs.replication", 2);

        Ok(Some(HdfsClientConfig {
            dir: hdfs_dir,
            scheme,
            default_fs,
            replication,
            kerberos_enabled,
            kerberos_principal: conf.hdfs_storage_kerberos_principal()?,
            kerberos_keytab: conf.hdfs_storage_kerberos_keytab()?,
            properties: hadoop_conf.into_map(),
        }))
    }

    /// Extracts typed S3/S3A configuration for rustls S3 clients, or `Ok(None)` if S3 is not configured.
    pub fn extract_s3_config(conf: &CelebornConf) -> Result<Option<S3ClientConfig>> {
        let s3_dir = conf.s3_dir()?;
        if s3_dir.is_empty() {
            return Ok(None);
        }
        let hadoop_conf = Self::new_configuration(conf)?;
        let (bucket, prefix) = parse_object_store_uri(&s3_dir)?;
        let region = hadoop_conf
            .get("fs.s3a.endpoint.region")
            .map(ToString::to_string)
            .unwrap_or_else(|| conf.s3_endpoint_region().unwrap_or_default());
        let endpoint = hadoop_conf
            .get("fs.s3a.endpoint")
            .filter(|v| !v.is_empty())
            .map(ToString::to_string);
        let access_key = hadoop_conf
            .get("fs.s3a.access.key")
            .filter(|v| !v.is_empty())
            .map(ToString::to_string);
        let secret_key = hadoop_conf
            .get("fs.s3a.secret.key")
            .filter(|v| !v.is_empty())
            .map(ToString::to_string);
        let session_token = hadoop_conf
            .get("fs.s3a.session.token")
            .filter(|v| !v.is_empty())
            .map(ToString::to_string);
        let path_style_access = hadoop_conf.get_bool("fs.s3a.path.style.access", false);

        Ok(Some(S3ClientConfig {
            dir: s3_dir,
            bucket,
            prefix,
            endpoint,
            region,
            access_key,
            secret_key,
            session_token,
            path_style_access,
            max_retries: conf.s3_multiple_part_upload_max_retries()?,
            base_delay_ms: conf.s3_multiple_part_upload_base_delay()?,
            max_backoff_ms: conf.s3_multiple_part_upload_max_backoff()?,
            properties: hadoop_conf.into_map(),
        }))
    }

    /// Extracts typed Aliyun OSS configuration, or `Ok(None)` if OSS is not configured.
    pub fn extract_oss_config(conf: &CelebornConf) -> Result<Option<OssClientConfig>> {
        let oss_dir = conf.oss_dir()?;
        if oss_dir.is_empty() {
            return Ok(None);
        }
        let hadoop_conf = Self::new_configuration(conf)?;
        let (bucket, prefix) = parse_object_store_uri(&oss_dir)?;
        let endpoint = hadoop_conf
            .get("fs.oss.endpoint")
            .map(ToString::to_string)
            .unwrap_or_else(|| conf.oss_endpoint().unwrap_or_default());
        let access_key = hadoop_conf
            .get("fs.oss.accessKeyId")
            .map(ToString::to_string)
            .unwrap_or_else(|| conf.oss_access_key().unwrap_or_default());
        let secret_key = hadoop_conf
            .get("fs.oss.accessKeySecret")
            .map(ToString::to_string)
            .unwrap_or_else(|| conf.oss_secret_key().unwrap_or_default());

        Ok(Some(OssClientConfig {
            dir: oss_dir,
            bucket,
            prefix,
            endpoint,
            access_key,
            secret_key,
            ignore_credentials: conf.oss_ignore_credentials()?,
            properties: hadoop_conf.into_map(),
        }))
    }

    /// Returns the configured remote storage directories keyed by [`StorageType`].
    pub fn remote_storage_dirs(conf: &CelebornConf) -> Result<HashMap<StorageType, String>> {
        let mut out = HashMap::new();
        if let Some(dirs) = conf.remote_storage_dirs()? {
            for (st, dir) in dirs {
                out.insert(st, dir);
            }
        }
        Ok(out)
    }
}

fn extract_uri_scheme(uri: &str) -> Option<&str> {
    let idx = uri.find("://")?;
    let scheme = &uri[..idx];
    if !scheme.is_empty()
        && scheme
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '+' || c == '-' || c == '.')
    {
        Some(scheme)
    } else {
        None
    }
}

fn extract_uri_authority_root(uri: &str) -> String {
    if let Some(scheme_idx) = uri.find("://") {
        let after_scheme = &uri[scheme_idx + 3..];
        if let Some(slash_idx) = after_scheme.find('/') {
            return uri[..scheme_idx + 3 + slash_idx].to_string();
        }
    }
    uri.to_string()
}

fn parse_object_store_uri(uri: &str) -> Result<(String, String)> {
    let scheme_idx = uri.find("://").ok_or_else(|| {
        CelebornError::invalid_config(format!("Invalid object store URI (missing scheme): {uri}"))
    })?;
    let rest = &uri[scheme_idx + 3..];
    let (bucket, raw_prefix) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx + 1..]),
        None => (rest, ""),
    };
    if bucket.is_empty() {
        return Err(CelebornError::invalid_config(format!(
            "Invalid object store URI (empty bucket): {uri}"
        )));
    }
    let prefix = raw_prefix.trim_matches('/').to_string();
    Ok((bucket.to_string(), prefix))
}

// ============================================================================
// CelebornRackResolver
// ============================================================================

/// Hadoop `net.topology.node.switch.mapping.impl` config key.
pub const NET_TOPOLOGY_NODE_SWITCH_MAPPING_IMPL_KEY: &str = "net.topology.node.switch.mapping.impl";
/// Hadoop `net.topology.script.file.name` config key.
pub const NET_TOPOLOGY_SCRIPT_FILE_NAME_KEY: &str = "net.topology.script.file.name";
/// Hadoop `net.topology.table.file.name` config key.
pub const NET_TOPOLOGY_TABLE_MAPPING_FILE_KEY: &str = "net.topology.table.file.name";

/// Resolved network topology node matching Hadoop `NodeBase`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TopologyNode {
    pub name: String,
    pub network_location: String,
}

impl TopologyNode {
    pub fn new(name: impl Into<String>, network_location: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            network_location: network_location.into(),
        }
    }

    #[inline]
    pub fn name(&self) -> &str {
        &self.name
    }

    #[inline]
    pub fn network_location(&self) -> &str {
        &self.network_location
    }
}

impl fmt::Display for TopologyNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.network_location, self.name)
    }
}

/// Pluggable host-to-rack mapping mirroring Hadoop `DNSToSwitchMapping`.
pub trait DnsToSwitchMapping: Send + Sync {
    /// Resolves each hostname in `names` to a rack path (e.g. `"/rack1"`).
    /// An empty string or empty result falls back to [`DEFAULT_RACK`].
    fn resolve(&self, names: &[String]) -> Vec<String>;

    /// Clears or reloads any cached mappings.
    fn reload_cached_mappings(&self) {}
}

/// Hadoop `TableMapping` implementation reading `<host> <rack>` lines from a file.
pub struct TableMapping {
    file_path: Option<PathBuf>,
    table: RwLock<HashMap<String, String>>,
}

impl TableMapping {
    pub fn new(file_path: Option<PathBuf>) -> Self {
        let mapping = Self {
            file_path,
            table: RwLock::new(HashMap::new()),
        };
        mapping.reload_cached_mappings();
        mapping
    }

    fn load_table(path: &Path) -> io::Result<HashMap<String, String>> {
        let content = fs::read_to_string(path)?;
        let mut map = HashMap::new();
        for raw_line in content.lines() {
            let line = raw_line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let mut parts = line.split_whitespace();
            if let (Some(host), Some(rack)) = (parts.next(), parts.next()) {
                map.insert(host.to_string(), rack.to_string());
            }
        }
        Ok(map)
    }
}

impl DnsToSwitchMapping for TableMapping {
    fn resolve(&self, names: &[String]) -> Vec<String> {
        let guard = self.table.read();
        names
            .iter()
            .map(|name| {
                guard
                    .get(name)
                    .cloned()
                    .unwrap_or_else(|| DEFAULT_RACK.to_string())
            })
            .collect()
    }

    fn reload_cached_mappings(&self) {
        let Some(ref path) = self.file_path else {
            return;
        };
        match Self::load_table(path) {
            Ok(loaded) => {
                *self.table.write() = loaded;
            }
            Err(e) => {
                warn!(
                    "Failed to load rack table mapping file {}: {}",
                    path.display(),
                    e
                );
            }
        }
    }
}

/// Hadoop `ScriptBasedMapping` implementation invoking an external topology script.
pub struct ScriptBasedMapping {
    script_path: Option<PathBuf>,
}

impl ScriptBasedMapping {
    pub fn new(script_path: Option<PathBuf>) -> Self {
        Self { script_path }
    }
}

impl DnsToSwitchMapping for ScriptBasedMapping {
    fn resolve(&self, names: &[String]) -> Vec<String> {
        if names.is_empty() {
            return Vec::new();
        }
        let Some(ref script) = self.script_path else {
            return vec![DEFAULT_RACK.to_string(); names.len()];
        };

        let output = Command::new(script)
            .args(names)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .output();

        match output {
            Ok(out) if out.status.success() => {
                let stdout = String::from_utf8_lossy(&out.stdout);
                let racks: Vec<String> =
                    stdout.split_whitespace().map(ToString::to_string).collect();
                if racks.len() == names.len() {
                    racks
                } else {
                    warn!(
                        "Topology script {} returned {} racks for {} hosts; falling back to {}",
                        script.display(),
                        racks.len(),
                        names.len(),
                        DEFAULT_RACK
                    );
                    Vec::new()
                }
            }
            Ok(out) => {
                warn!(
                    "Topology script {} exited with {}: {}",
                    script.display(),
                    out.status,
                    String::from_utf8_lossy(&out.stderr).trim()
                );
                Vec::new()
            }
            Err(e) => {
                warn!(
                    "Failed to execute topology script {}: {}",
                    script.display(),
                    e
                );
                Vec::new()
            }
        }
    }
}

/// Caching wrapper around any [`DnsToSwitchMapping`], matching Hadoop `CachedDNSToSwitchMapping`.
pub struct CachedDnsToSwitchMapping {
    inner: Arc<dyn DnsToSwitchMapping>,
    cache: DashMap<String, String>,
}

impl CachedDnsToSwitchMapping {
    pub fn new(inner: Arc<dyn DnsToSwitchMapping>) -> Self {
        Self {
            inner,
            cache: DashMap::new(),
        }
    }
}

impl DnsToSwitchMapping for CachedDnsToSwitchMapping {
    fn resolve(&self, names: &[String]) -> Vec<String> {
        if names.is_empty() {
            return Vec::new();
        }
        let mut uncached: Vec<String> = Vec::new();
        for name in names {
            if !self.cache.contains_key(name) && !uncached.contains(name) {
                uncached.push(name.clone());
            }
        }

        if !uncached.is_empty() {
            let resolved = self.inner.resolve(&uncached);
            if resolved.len() == uncached.len() {
                for (host, rack) in uncached.into_iter().zip(resolved) {
                    if !rack.is_empty() {
                        self.cache.insert(host, rack);
                    }
                }
            }
        }

        names
            .iter()
            .map(|name| {
                self.cache
                    .get(name)
                    .map(|v| v.value().clone())
                    .unwrap_or_default()
            })
            .collect()
    }

    fn reload_cached_mappings(&self) {
        self.cache.clear();
        self.inner.reload_cached_mappings();
    }
}

/// Rack topology resolver with cached mappings and periodic refresh.
///
/// Mirrors `org.apache.celeborn.common.network.CelebornRackResolver`.
pub struct CelebornRackResolver {
    mapping: Arc<CachedDnsToSwitchMapping>,
    watched_file: Option<PathBuf>,
    last_modified: Mutex<Option<SystemTime>>,
    refresh_interval: Duration,
    stopped: Arc<AtomicBool>,
    refresh_thread: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl CelebornRackResolver {
    /// Creates a `CelebornRackResolver` configured from `conf`.
    ///
    /// Reads `net.topology.node.switch.mapping.impl`, `net.topology.script.file.name`,
    /// `net.topology.table.file.name` (via `celeborn.hadoop.*`), and
    /// `celeborn.rackResolver.refresh.interval`.
    pub fn new(conf: &CelebornConf) -> Self {
        let hadoop_conf = CelebornHadoopUtils::new_configuration(conf).unwrap_or_default();
        let impl_name = hadoop_conf
            .get(NET_TOPOLOGY_NODE_SWITCH_MAPPING_IMPL_KEY)
            .unwrap_or("org.apache.hadoop.net.ScriptBasedMapping");

        let (inner, watched_file): (Arc<dyn DnsToSwitchMapping>, Option<PathBuf>) =
            if impl_name.contains("TableMapping") {
                let file = hadoop_conf
                    .get(NET_TOPOLOGY_TABLE_MAPPING_FILE_KEY)
                    .filter(|s| !s.is_empty())
                    .map(PathBuf::from);
                (Arc::new(TableMapping::new(file.clone())), file)
            } else {
                let file = hadoop_conf
                    .get(NET_TOPOLOGY_SCRIPT_FILE_NAME_KEY)
                    .filter(|s| !s.is_empty())
                    .map(PathBuf::from);
                (Arc::new(ScriptBasedMapping::new(file.clone())), file)
            };

        let refresh_ms = conf
            .rack_resolver_refresh_interval()
            .unwrap_or(30_000)
            .max(1);
        let last_modified = watched_file
            .as_ref()
            .and_then(|p| fs::metadata(p).ok())
            .and_then(|m| m.modified().ok());

        Self {
            mapping: Arc::new(CachedDnsToSwitchMapping::new(inner)),
            watched_file,
            last_modified: Mutex::new(last_modified),
            refresh_interval: Duration::from_millis(refresh_ms as u64),
            stopped: Arc::new(AtomicBool::new(false)),
            refresh_thread: Mutex::new(None),
        }
    }

    /// Creates a `CelebornRackResolver` backed by a custom [`DnsToSwitchMapping`].
    pub fn with_mapping(mapping: Arc<dyn DnsToSwitchMapping>) -> Self {
        Self {
            mapping: Arc::new(CachedDnsToSwitchMapping::new(mapping)),
            watched_file: None,
            last_modified: Mutex::new(None),
            refresh_interval: Duration::from_secs(30),
            stopped: Arc::new(AtomicBool::new(false)),
            refresh_thread: Mutex::new(None),
        }
    }

    /// Starts the background periodic cache refresh thread (idempotent).
    pub fn start_refresh(&self) {
        let mut guard = self.refresh_thread.lock();
        if guard.is_some() || self.stopped.load(Ordering::SeqCst) {
            return;
        }
        let mapping = Arc::clone(&self.mapping);
        let watched_file = self.watched_file.clone();
        let initial_mtime = *self.last_modified.lock();
        let interval = self.refresh_interval;
        let stopped = Arc::clone(&self.stopped);

        if let Ok(handle) = std::thread::Builder::new()
            .name("celeborn-rack-resolver-refresher".to_string())
            .spawn(move || {
                let mut last_mtime = initial_mtime;
                let step = Duration::from_millis(100);
                while !stopped.load(Ordering::SeqCst) {
                    let mut slept = Duration::ZERO;
                    while slept < interval && !stopped.load(Ordering::SeqCst) {
                        let chunk = (interval - slept).min(step);
                        std::thread::sleep(chunk);
                        slept += chunk;
                    }
                    if stopped.load(Ordering::SeqCst) {
                        break;
                    }
                    match watched_file {
                        Some(ref path) => match fs::metadata(path).and_then(|m| m.modified()) {
                            Ok(cur_mtime) => {
                                if Some(cur_mtime) != last_mtime {
                                    last_mtime = Some(cur_mtime);
                                    mapping.reload_cached_mappings();
                                }
                            }
                            Err(_) => {
                                warn!(
                                    "Script/table file {} is not readable, reload cache directly",
                                    path.display()
                                );
                                mapping.reload_cached_mappings();
                            }
                        },
                        None => {
                            mapping.reload_cached_mappings();
                        }
                    }
                }
            })
        {
            *guard = Some(handle);
        }
    }

    /// Checks watched file mtime once and reloads cached mappings if modified or unreadable.
    pub fn refresh_if_changed(&self) {
        match self.watched_file {
            Some(ref path) => match fs::metadata(path).and_then(|m| m.modified()) {
                Ok(cur_mtime) => {
                    let mut last = self.last_modified.lock();
                    if *last != Some(cur_mtime) {
                        *last = Some(cur_mtime);
                        self.mapping.reload_cached_mappings();
                    }
                }
                Err(_) => {
                    warn!(
                        "Script/table file {} is not readable, reload cache directly",
                        path.display()
                    );
                    self.mapping.reload_cached_mappings();
                }
            },
            None => self.mapping.reload_cached_mappings(),
        }
    }

    /// Forces an immediate cache reload.
    pub fn reload_cached_mappings(&self) {
        self.mapping.reload_cached_mappings();
    }

    /// Stops any running background refresh thread.
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        if let Some(handle) = self.refresh_thread.lock().take() {
            let _ = handle.join();
        }
    }

    /// Resolves a single hostname to a [`TopologyNode`].
    pub fn resolve(&self, host_name: &str) -> TopologyNode {
        let mut nodes = self.resolve_all(&[host_name.to_string()]);
        nodes
            .pop()
            .unwrap_or_else(|| TopologyNode::new(host_name, DEFAULT_RACK))
    }

    /// Resolves a list of hostnames to [`TopologyNode`]s in the same order.
    pub fn resolve_all(&self, host_names: &[String]) -> Vec<TopologyNode> {
        if host_names.is_empty() {
            return Vec::new();
        }
        let racks = self.mapping.resolve(host_names);
        if racks.is_empty() {
            info!(
                "Got an error when resolving hostNames. Falling back to {} for all",
                DEFAULT_RACK
            );
            return host_names
                .iter()
                .map(|h| TopologyNode::new(h, DEFAULT_RACK))
                .collect();
        }

        host_names
            .iter()
            .zip(racks)
            .map(|(host, rack)| {
                if rack.is_empty() {
                    debug!("Could not resolve {host}. Falling back to {DEFAULT_RACK}");
                    TopologyNode::new(host, DEFAULT_RACK)
                } else {
                    TopologyNode::new(host, rack)
                }
            })
            .collect()
    }

    /// Resolves `host_names` into a `hostname -> TopologyNode` map.
    pub fn resolve_to_map(&self, host_names: &[String]) -> HashMap<String, TopologyNode> {
        let nodes = self.resolve_all(host_names);
        host_names.iter().cloned().zip(nodes).collect()
    }

    /// Returns `true` if `primary_host` and `replica_host` resolve to the same network location.
    pub fn is_on_same_rack(&self, primary_host: &str, replica_host: &str) -> bool {
        let nodes = self.resolve_all(&[primary_host.to_string(), replica_host.to_string()]);
        match (nodes.first(), nodes.last()) {
            (Some(p), Some(r)) => p.network_location == r.network_location,
            _ => false,
        }
    }
}

impl Drop for CelebornRackResolver {
    fn drop(&mut self) {
        self.stop();
    }
}

// ============================================================================
// IdentityProvider & DefaultIdentityProvider
// ============================================================================

/// Multi-tenant user identity provider mirroring `org.apache.celeborn.common.identity.IdentityProvider`.
pub trait IdentityProvider: Send + Sync {
    /// Returns the resolved [`UserIdentifier`].
    fn provide(&self) -> Result<UserIdentifier>;
}

/// Default [`IdentityProvider`] reading `celeborn.identity.user-specific.tenant` and
/// `celeborn.identity.user-specific.userName` (with fallback to deprecated
/// `celeborn.quota.identity.user-specific.*` keys and `"default"`).
///
/// Mirrors `org.apache.celeborn.common.identity.DefaultIdentityProvider`.
#[derive(Debug, Clone)]
pub struct DefaultIdentityProvider {
    tenant_id: String,
    username: String,
}

impl DefaultIdentityProvider {
    /// Constructs a `DefaultIdentityProvider` from `CelebornConf`.
    pub fn new(conf: &CelebornConf) -> Self {
        let tenant_id = conf
            .get_option("celeborn.identity.user-specific.tenant")
            .or_else(|| conf.get_option("celeborn.quota.identity.user-specific.tenant"))
            .unwrap_or_else(|| DEFAULT_TENANT_ID.to_string());
        let username = conf
            .get_option("celeborn.identity.user-specific.userName")
            .or_else(|| conf.get_option("celeborn.quota.identity.user-specific.userName"))
            .unwrap_or_else(|| DEFAULT_USERNAME.to_string());
        Self {
            tenant_id,
            username,
        }
    }

    /// Constructs a `DefaultIdentityProvider` with explicit tenant and username.
    pub fn with_credentials(tenant_id: impl Into<String>, username: impl Into<String>) -> Self {
        Self {
            tenant_id: tenant_id.into(),
            username: username.into(),
        }
    }
}

impl IdentityProvider for DefaultIdentityProvider {
    fn provide(&self) -> Result<UserIdentifier> {
        Ok(UserIdentifier::new(&self.tenant_id, &self.username)?)
    }
}

/// OS/Hadoop-style [`IdentityProvider`] using the current OS username and configured/default tenant.
#[derive(Debug, Clone)]
pub struct HadoopBasedIdentityProvider {
    tenant_id: String,
}

impl HadoopBasedIdentityProvider {
    pub fn new(conf: &CelebornConf) -> Self {
        let tenant_id = conf
            .get_option("celeborn.identity.user-specific.tenant")
            .or_else(|| conf.get_option("celeborn.quota.identity.user-specific.tenant"))
            .unwrap_or_else(|| DEFAULT_TENANT_ID.to_string());
        Self { tenant_id }
    }
}

impl IdentityProvider for HadoopBasedIdentityProvider {
    fn provide(&self) -> Result<UserIdentifier> {
        let user = whoami::username().unwrap_or_default();
        let username = if user.is_empty() {
            DEFAULT_USERNAME.to_string()
        } else {
            user
        };
        Ok(UserIdentifier::new(&self.tenant_id, username)?)
    }
}

/// Instantiates the configured [`IdentityProvider`] from `conf`, matching `IdentityProvider.instantiate`.
pub fn instantiate_identity_provider(conf: &CelebornConf) -> Result<Arc<dyn IdentityProvider>> {
    let class_name = conf
        .get_option("celeborn.identity.provider")
        .or_else(|| conf.get_option("celeborn.quota.identity.provider"))
        .unwrap_or_else(|| DEFAULT_IDENTITY_PROVIDER_CLASS.to_string());
    debug!("Creating instance of {class_name}");
    match class_name.as_str() {
        DEFAULT_IDENTITY_PROVIDER_CLASS | "DefaultIdentityProvider" => {
            Ok(Arc::new(DefaultIdentityProvider::new(conf)))
        }
        HADOOP_BASED_IDENTITY_PROVIDER_CLASS | "HadoopBasedIdentityProvider" => {
            Ok(Arc::new(HadoopBasedIdentityProvider::new(conf)))
        }
        other => Err(CelebornError::celeborn(format!(
            "Failed to instantiate class {other} with celeborn conf."
        ))),
    }
}

// ============================================================================
// ContainerInfoProvider & DefaultContainerInfoProvider
// ============================================================================

/// Container runtime metadata matching OpenAPI `ContainerInfo` (`openapi/worker_rest_v1.yaml`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContainerInfo {
    pub container_name: String,
    pub container_address: String,
    pub container_host_name: String,
    pub container_data_center: String,
    pub container_availability_zone: String,
    pub container_user: String,
    pub container_cluster: String,
    pub container_tags: Vec<String>,
}

/// Provider of [`ContainerInfo`] mirroring
/// `org.apache.celeborn.server.common.container.ContainerInfoProvider`.
pub trait ContainerInfoProvider: Send + Sync {
    fn get_container_info(&self) -> ContainerInfo;
}

/// Default [`ContainerInfoProvider`] mirroring `DefaultContainerInfoProvider`.
#[derive(Debug, Clone, Default)]
pub struct DefaultContainerInfoProvider;

impl DefaultContainerInfoProvider {
    pub fn new() -> Self {
        Self
    }
}

impl ContainerInfoProvider for DefaultContainerInfoProvider {
    fn get_container_info(&self) -> ContainerInfo {
        ContainerInfo {
            container_name: DEFAULT_CONTAINER_NAME.to_string(),
            container_host_name: Utils::get_host_name(false),
            container_address: Utils::get_host_name(true),
            container_data_center: DEFAULT_CONTAINER_DATA_CENTER.to_string(),
            container_availability_zone: DEFAULT_CONTAINER_AVAILABILITY_ZONE.to_string(),
            container_user: whoami::username().unwrap_or_default(),
            container_cluster: DEFAULT_CONTAINER_CLUSTER.to_string(),
            container_tags: Vec::new(),
        }
    }
}

/// Instantiates the configured [`ContainerInfoProvider`] from `conf`.
pub fn instantiate_container_info_provider(
    conf: &CelebornConf,
) -> Result<Arc<dyn ContainerInfoProvider>> {
    let class_name = conf.container_info_provider_class()?;
    debug!("Creating instance of {class_name}");
    match class_name.as_str() {
        DEFAULT_CONTAINER_INFO_PROVIDER_CLASS | "DefaultContainerInfoProvider" => {
            Ok(Arc::new(DefaultContainerInfoProvider::new()))
        }
        other => Err(CelebornError::celeborn(format!(
            "Failed to instantiate ContainerInfoProvider class {other}"
        ))),
    }
}

// ============================================================================
// ThreadStackTrace (OpenAPI ThreadStack & Spark/Celeborn Formatting)
// ============================================================================

/// Thread stack trace metadata matching `ThreadStackTrace` and OpenAPI `ThreadStack`
/// (`openapi/worker_rest_v1.yaml`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ThreadStackTrace {
    pub thread_id: i64,
    pub thread_name: String,
    pub thread_state: String,
    pub stack_trace: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub blocked_by_thread_id: Option<i64>,
    pub blocked_by_lock: String,
    pub holding_locks: Vec<String>,
    pub synchronizers: Vec<String>,
    pub monitors: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lock_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lock_owner_name: Option<String>,
    pub suspended: bool,
    pub in_native: bool,
}

impl fmt::Display for ThreadStackTrace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "\"{}\" Id={} {}",
            self.thread_name, self.thread_id, self.thread_state
        )?;
        if let Some(ref lock) = self.lock_name {
            write!(f, " on {lock}")?;
        }
        if let Some(ref owner) = self.lock_owner_name {
            write!(f, " owned by \"{owner}\"")?;
        }
        if let Some(blocked_id) = self.blocked_by_thread_id {
            write!(f, " Id={blocked_id}")?;
        }
        if self.suspended {
            write!(f, " (suspended)")?;
        }
        if self.in_native {
            write!(f, " (in native)")?;
        }
        writeln!(f)?;

        for frame in &self.stack_trace {
            if frame.ends_with('\n') {
                write!(f, "\tat {frame}")?;
            } else {
                writeln!(f, "\tat {frame}")?;
            }
        }

        if !self.synchronizers.is_empty() {
            writeln!(
                f,
                "\n\tNumber of locked synchronizers = {}",
                self.synchronizers.len()
            )?;
            for sync in &self.synchronizers {
                writeln!(f, "\t- {sync}")?;
            }
        }
        writeln!(f)
    }
}

// ============================================================================
// Tracing-Based Logging Setup & Dynamic Logger Registry
// ============================================================================

/// Supported logging levels matching Log4j/SLF4J and `tracing`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum LogLevel {
    Off,
    Error,
    Warn,
    Info,
    Debug,
    Trace,
}

impl LogLevel {
    /// Returns the uppercase level name (`"INFO"`, `"DEBUG"`, etc.).
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Off => "OFF",
            Self::Error => "ERROR",
            Self::Warn => "WARN",
            Self::Info => "INFO",
            Self::Debug => "DEBUG",
            Self::Trace => "TRACE",
        }
    }

    /// Returns the lowercase `tracing_subscriber::EnvFilter` directive name.
    #[inline]
    pub const fn directive_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Error => "error",
            Self::Warn => "warn",
            Self::Info => "info",
            Self::Debug => "debug",
            Self::Trace => "trace",
        }
    }

    /// Converts to a [`tracing::level_filters::LevelFilter`].
    #[inline]
    pub const fn to_tracing_filter(self) -> tracing::level_filters::LevelFilter {
        match self {
            Self::Off => tracing::level_filters::LevelFilter::OFF,
            Self::Error => tracing::level_filters::LevelFilter::ERROR,
            Self::Warn => tracing::level_filters::LevelFilter::WARN,
            Self::Info => tracing::level_filters::LevelFilter::INFO,
            Self::Debug => tracing::level_filters::LevelFilter::DEBUG,
            Self::Trace => tracing::level_filters::LevelFilter::TRACE,
        }
    }
}

impl FromStr for LogLevel {
    type Err = CelebornError;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_uppercase().as_str() {
            "OFF" => Ok(Self::Off),
            "FATAL" | "ERROR" => Ok(Self::Error),
            "WARN" | "WARNING" => Ok(Self::Warn),
            "INFO" => Ok(Self::Info),
            "DEBUG" => Ok(Self::Debug),
            "TRACE" | "ALL" => Ok(Self::Trace),
            other => Err(CelebornError::invalid_config(format!(
                "Invalid log level: {other}"
            ))),
        }
    }
}

impl fmt::Display for LogLevel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Single logger entry matching OpenAPI `LoggerInfo` (`openapi/worker_rest_v1.yaml`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LoggerInfo {
    pub name: String,
    pub level: String,
}

/// Declarative `tracing` filter configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoggingConfig {
    pub root_level: LogLevel,
    pub module_levels: BTreeMap<String, LogLevel>,
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            root_level: LogLevel::Info,
            module_levels: BTreeMap::new(),
        }
    }
}

impl LoggingConfig {
    /// Builds a `LoggingConfig` from `RUST_LOG` or `CELEBORN_LOG_LEVEL` if present, defaulting to `INFO`.
    pub fn from_env_or_default() -> Self {
        let mut cfg = Self::default();
        if let Ok(raw) = std::env::var("RUST_LOG").or_else(|_| std::env::var("CELEBORN_LOG_LEVEL"))
        {
            for part in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                if let Some((target, lvl)) = part.split_once('=') {
                    if let Ok(parsed) = LogLevel::from_str(lvl) {
                        cfg.module_levels.insert(target.trim().to_string(), parsed);
                    }
                } else if let Ok(parsed) = LogLevel::from_str(part) {
                    cfg.root_level = parsed;
                }
            }
        }
        cfg
    }

    /// Formats this configuration into a `tracing_subscriber::EnvFilter` directive string
    /// (e.g. `"info,celeborn_worker=debug"`).
    pub fn env_filter_directive(&self) -> String {
        let mut parts = Vec::with_capacity(1 + self.module_levels.len());
        parts.push(self.root_level.directive_str().to_string());
        for (target, level) in &self.module_levels {
            parts.push(format!("{target}={}", level.directive_str()));
        }
        parts.join(",")
    }
}

type ReloadHook = Arc<dyn Fn(&str) -> Result<()> + Send + Sync>;

/// Dynamic logger registry backing `/api/v1/loggers` and `tracing` reload hooks.
pub struct LoggerRegistry {
    config: RwLock<LoggingConfig>,
    reload_hook: RwLock<Option<ReloadHook>>,
}

static GLOBAL_LOGGER_REGISTRY: Lazy<LoggerRegistry> =
    Lazy::new(|| LoggerRegistry::with_config(LoggingConfig::from_env_or_default()));

impl Default for LoggerRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl LoggerRegistry {
    /// Returns the global [`LoggerRegistry`].
    pub fn global() -> &'static Self {
        &GLOBAL_LOGGER_REGISTRY
    }

    /// Creates a fresh [`LoggerRegistry`] with default `INFO` root level.
    pub fn new() -> Self {
        Self::with_config(LoggingConfig::default())
    }

    /// Creates a [`LoggerRegistry`] seeded with `config`.
    pub fn with_config(config: LoggingConfig) -> Self {
        Self {
            config: RwLock::new(config),
            reload_hook: RwLock::new(None),
        }
    }

    /// Installs a reload callback (e.g. wired to `tracing_subscriber::reload::Handle`) that is
    /// invoked with the new `EnvFilter` directive string whenever a logger level changes.
    pub fn set_reload_hook<F>(&self, hook: F)
    where
        F: Fn(&str) -> Result<()> + Send + Sync + 'static,
    {
        *self.reload_hook.write() = Some(Arc::new(hook));
    }

    /// Returns the current `EnvFilter` directive string.
    pub fn current_filter_directive(&self) -> String {
        self.config.read().env_filter_directive()
    }

    /// Lists configured loggers (optionally filtered by `name`).
    pub fn get_loggers(&self, name: Option<&str>, _all: bool) -> Vec<LoggerInfo> {
        let cfg = self.config.read();
        if let Some(target) = name {
            if target.eq_ignore_ascii_case("root") || target.is_empty() {
                return vec![LoggerInfo {
                    name: "root".to_string(),
                    level: cfg.root_level.as_str().to_string(),
                }];
            }
            if let Some(&lvl) = cfg.module_levels.get(target) {
                return vec![LoggerInfo {
                    name: target.to_string(),
                    level: lvl.as_str().to_string(),
                }];
            }
            return vec![LoggerInfo {
                name: target.to_string(),
                level: cfg.root_level.as_str().to_string(),
            }];
        }

        let mut out = Vec::with_capacity(1 + cfg.module_levels.len());
        out.push(LoggerInfo {
            name: "root".to_string(),
            level: cfg.root_level.as_str().to_string(),
        });
        for (target, level) in &cfg.module_levels {
            out.push(LoggerInfo {
                name: target.clone(),
                level: level.as_str().to_string(),
            });
        }
        out
    }

    /// Updates a logger's level (use `"root"` for the root logger) and invokes the reload hook if set.
    pub fn set_logger_level(&self, name: &str, level: &str) -> Result<()> {
        let parsed = LogLevel::from_str(level)?;
        let directive = {
            let mut cfg = self.config.write();
            if name.is_empty() || name.eq_ignore_ascii_case("root") {
                cfg.root_level = parsed;
            } else {
                cfg.module_levels.insert(name.to_string(), parsed);
            }
            cfg.env_filter_directive()
        };

        if let Some(hook) = self.reload_hook.read().clone() {
            hook(&directive)?;
        }
        Ok(())
    }

    /// Logs the redacted `CelebornConf` entries via `tracing::info!` if enabled in `conf`.
    pub fn log_celeborn_conf(conf: &CelebornConf) {
        if !conf.log_celeborn_conf_enabled().unwrap_or(false) {
            return;
        }
        let redacted = conf.get_all_redacted_map();
        let mut lines = String::from("Celeborn configuration:\n");
        for (k, v) in redacted {
            lines.push_str(&format!("  {k} = {v}\n"));
        }
        info!("{lines}");
    }
}

/// Optional ergonomic logging trait mirroring `org.apache.celeborn.common.internal.Logging`.
pub trait Logging {
    fn log_name(&self) -> &'static str {
        std::any::type_name::<Self>()
    }

    fn log_trace(&self, msg: &str) {
        tracing::trace!(target: "celeborn", logger = self.log_name(), "{msg}");
    }

    fn log_debug(&self, msg: &str) {
        tracing::debug!(target: "celeborn", logger = self.log_name(), "{msg}");
    }

    fn log_info(&self, msg: &str) {
        tracing::info!(target: "celeborn", logger = self.log_name(), "{msg}");
    }

    fn log_warning(&self, msg: &str) {
        tracing::warn!(target: "celeborn", logger = self.log_name(), "{msg}");
    }

    fn log_error(&self, msg: &str) {
        tracing::error!(target: "celeborn", logger = self.log_name(), "{msg}");
    }
}

// ============================================================================
// Utils
// ============================================================================

static CUSTOM_HOSTNAME: Lazy<RwLock<Option<String>>> = Lazy::new(|| RwLock::new(None));

static HOST_PORT_CACHE: Lazy<DashMap<String, (String, i32)>> = Lazy::new(DashMap::new);

#[inline]
fn is_link_local(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_link_local(),
        IpAddr::V6(v6) => (v6.segments()[0] & 0xffc0) == 0xfe80,
    }
}

#[inline]
pub(crate) fn format_ip_for_host(ip: IpAddr) -> String {
    match ip {
        IpAddr::V6(_) => format!("[{ip}]"),
        IpAddr::V4(_) => ip.to_string(),
    }
}

pub(crate) fn find_local_ip_address_with_env<F>(getenv: F) -> Result<IpAddr>
where
    F: Fn(&str) -> Option<String>,
{
    if let Some(override_ip) = getenv("CELEBORN_LOCAL_IP") {
        let trimmed = override_ip.trim();
        if !trimmed.is_empty() {
            let bare = trimmed
                .strip_prefix('[')
                .and_then(|s| s.strip_suffix(']'))
                .unwrap_or(trimmed);
            if let Ok(ip) = bare.parse::<IpAddr>() {
                return Ok(ip);
            }
            if let Ok(ips) = dns_lookup::lookup_host(bare) {
                if let Some(ip) = ips.into_iter().next() {
                    return Ok(ip);
                }
            }
        }
    }

    if let Ok(sock) = UdpSocket::bind("0.0.0.0:0") {
        if sock.connect("8.8.8.8:80").is_ok() {
            if let Ok(addr) = sock.local_addr() {
                let ip = addr.ip();
                if !ip.is_loopback() && !ip.is_unspecified() {
                    return Ok(ip);
                }
            }
        }
    }

    if let Ok(host) = dns_lookup::get_hostname() {
        if let Ok(ips) = dns_lookup::lookup_host(&host) {
            let ips: Vec<IpAddr> = ips.collect();
            if let Some(non_loopback) = ips
                .iter()
                .copied()
                .find(|ip| ip.is_ipv4() && !ip.is_loopback() && !is_link_local(*ip))
                .or_else(|| {
                    ips.iter()
                        .copied()
                        .find(|ip| !ip.is_loopback() && !is_link_local(*ip))
                })
                .or_else(|| ips.iter().copied().find(|ip| !ip.is_loopback()))
            {
                return Ok(non_loopback);
            }
            if let Some(first) = ips.into_iter().next() {
                return Ok(first);
            }
        }
    }

    Ok(IpAddr::from([127, 0, 0, 1]))
}

fn find_local_ip_address() -> Result<IpAddr> {
    find_local_ip_address_with_env(|k| std::env::var(k).ok())
}

/// Unified local hostname/IP resolution shared by [`CelebornConf`] and [`Utils`].
///
/// Honors `CELEBORN_LOCAL_HOSTNAME`, [`Utils::set_custom_hostname`], `CELEBORN_LOCAL_IP`
/// (including IPv6 `[...]` bracketing and hostname resolution), UDP route probing, and
/// `dns_lookup::get_hostname()` + `dns_lookup::lookup_host()` fallback.
pub(crate) fn resolve_host_name_with_env<F>(
    prefer_ip: bool,
    has_custom_env: bool,
    getenv: F,
) -> String
where
    F: Fn(&str) -> Option<String>,
{
    if has_custom_env {
        if let Some(h) = getenv("CELEBORN_LOCAL_HOSTNAME") {
            if !h.is_empty() {
                return h;
            }
        }
    }
    if let Some(ref custom) = *CUSTOM_HOSTNAME.read() {
        return custom.clone();
    }
    if !has_custom_env {
        if let Some(h) = getenv("CELEBORN_LOCAL_HOSTNAME") {
            if !h.is_empty() {
                return h;
            }
        }
    }

    let has_ip_override = getenv("CELEBORN_LOCAL_IP")
        .map(|s| !s.trim().is_empty())
        .unwrap_or(false);
    let ip =
        find_local_ip_address_with_env(&getenv).unwrap_or_else(|_| IpAddr::from([127, 0, 0, 1]));

    if prefer_ip {
        format_ip_for_host(ip)
    } else {
        match dns_lookup::lookup_addr(&ip) {
            Ok(host) if !host.is_empty() => {
                if let Ok(parsed_ip) = host.parse::<IpAddr>() {
                    format_ip_for_host(parsed_ip)
                } else {
                    host
                }
            }
            _ if has_ip_override => format_ip_for_host(ip),
            _ => dns_lookup::get_hostname()
                .ok()
                .filter(|h| !h.is_empty())
                .unwrap_or_else(|| format_ip_for_host(ip)),
        }
    }
}

/// Core shared Worker utilities mirroring `org.apache.celeborn.common.util.Utils`.
pub struct Utils;

impl Utils {
    // ---- String & Unit Parsing / Formatting ----

    /// Splits a comma-separated string, trims elements, and discards empty items.
    #[inline]
    pub fn string_to_seq(s: &str) -> Vec<String> {
        config_string_to_seq(s)
    }

    #[inline]
    pub fn time_string_as_ms(s: &str) -> Result<i64> {
        JavaUtils::time_string_as_ms(s)
    }

    #[inline]
    pub fn time_string_as_seconds(s: &str) -> Result<i64> {
        JavaUtils::time_string_as_sec(s)
    }

    #[inline]
    pub fn byte_string_as_bytes(s: &str) -> Result<i64> {
        JavaUtils::byte_string_as_bytes(s)
    }

    #[inline]
    pub fn byte_string_as_kb(s: &str) -> Result<i64> {
        JavaUtils::byte_string_as_kb(s)
    }

    #[inline]
    pub fn byte_string_as_mb(s: &str) -> Result<i64> {
        JavaUtils::byte_string_as_mb(s)
    }

    #[inline]
    pub fn byte_string_as_gb(s: &str) -> Result<i64> {
        JavaUtils::byte_string_as_gb(s)
    }

    /// Converts a memory size string to whole MiB, matching `Utils.memoryStringToMb`.
    pub fn memory_string_to_mb(s: &str) -> Result<i32> {
        let bytes = JavaUtils::byte_string_as_bytes(s)?;
        Self::checked_down_cast(bytes / 1024 / 1024)
    }

    /// Converts a byte count into a human-readable IEC string (e.g. `"4.0 MiB"`).
    #[inline]
    pub fn bytes_to_string(size: i64) -> String {
        proto_domain::bytes_to_string(size)
    }

    /// Converts a large `u128` byte count to a human-readable string, matching `Utils.bytesToString(BigInt)`.
    pub fn bytes_to_string_u128(size: u128) -> String {
        const EIB: u128 = 1_u128 << 60;
        if size <= i64::MAX as u128 {
            Self::bytes_to_string(size as i64)
        } else if size < (2_u128 << 10) * EIB {
            format!("{:.1} EiB", size as f64 / EIB as f64)
        } else {
            format!("{:.2E} B", size as f64)
        }
    }

    /// Converts a megabyte count into a human-readable IEC string.
    #[inline]
    pub fn megabytes_to_string(megabytes: i64) -> String {
        Self::bytes_to_string(megabytes.saturating_mul(1024 * 1024))
    }

    /// Converts a millisecond duration to a human-readable string (`"35 ms"`, `"2.5 s"`, `"1.5 m"`, `"2.00 h"`).
    pub fn ms_duration_to_string(ms: i64) -> String {
        const SECOND: i64 = 1_000;
        const MINUTE: i64 = 60 * SECOND;
        const HOUR: i64 = 60 * MINUTE;

        if ms < SECOND {
            format!("{ms} ms")
        } else if ms < MINUTE {
            format!("{:.1} s", ms as f32 / SECOND as f32)
        } else if ms < HOUR {
            format!("{:.1} m", ms as f32 / MINUTE as f32)
        } else {
            format!("{:.2} h", ms as f32 / HOUR as f32)
        }
    }

    /// Converts a nanosecond duration to a human-readable string.
    #[inline]
    pub fn nano_duration_to_string(ns: i64) -> String {
        proto_domain::nano_duration_to_string(ns)
    }

    /// Formats an epoch-millisecond timestamp using `yyyy-MM-dd'T'HH:mm:ss.SSSZ` (local offset).
    pub fn format_timestamp(timestamp_ms: i64) -> String {
        match Local.timestamp_millis_opt(timestamp_ms).single() {
            Some(dt) => dt.format("%Y-%m-%dT%H:%M:%S%.3f%z").to_string(),
            None => {
                let dt: DateTime<Utc> = Utc
                    .timestamp_millis_opt(timestamp_ms)
                    .single()
                    .unwrap_or(DateTime::<Utc>::UNIX_EPOCH);
                dt.format("%Y-%m-%dT%H:%M:%S%.3f+0000").to_string()
            }
        }
    }

    /// Formats an epoch-millisecond timestamp in UTC (`yyyy-MM-dd'T'HH:mm:ss.SSS+0000`).
    pub fn format_timestamp_utc(timestamp_ms: i64) -> String {
        let dt = Utc
            .timestamp_millis_opt(timestamp_ms)
            .single()
            .unwrap_or(DateTime::<Utc>::UNIX_EPOCH);
        dt.format("%Y-%m-%dT%H:%M:%S%.3f+0000").to_string()
    }

    /// Joins string slices with `sep`.
    #[inline]
    pub fn mk_string<S: AsRef<str>>(args: &[S], sep: &str) -> String {
        JavaUtils::mk_string(args, sep)
    }

    // ---- URL, Host & Port Parsing ----

    /// Parses `celeborn://<host>:<port>` and returns `(host, port)`.
    ///
    /// Rejects non-`celeborn` schemes, missing host/port, userinfo, path, query, or fragment.
    pub fn extract_host_port_from_celeborn_url(celeborn_url: &str) -> Result<(String, i32)> {
        let rest = celeborn_url.strip_prefix("celeborn://").ok_or_else(|| {
            CelebornError::celeborn(format!("Invalid master URL: {celeborn_url}"))
        })?;
        if rest.is_empty()
            || rest.contains('/')
            || rest.contains('?')
            || rest.contains('#')
            || rest.contains('@')
        {
            return Err(CelebornError::celeborn(format!(
                "Invalid master URL: {celeborn_url}"
            )));
        }
        let (host, port) = Self::parse_strict_host_port(rest, celeborn_url, "Invalid master URL")?;
        Ok((host, port))
    }

    /// Parses `celeborn://<name>@<host>:<port>` and returns `(host, port, name)`.
    pub fn extract_host_port_name_from_celeborn_url(
        celeborn_url: &str,
    ) -> Result<(String, i32, String)> {
        let rest = celeborn_url.strip_prefix("celeborn://").ok_or_else(|| {
            CelebornError::celeborn(format!("Invalid Celeborn URL: {celeborn_url}"))
        })?;
        if rest.is_empty() || rest.contains('/') || rest.contains('?') || rest.contains('#') {
            return Err(CelebornError::celeborn(format!(
                "Invalid Celeborn URL: {celeborn_url}"
            )));
        }
        let (name, host_port) = rest.split_once('@').ok_or_else(|| {
            CelebornError::celeborn(format!("Invalid Celeborn URL: {celeborn_url}"))
        })?;
        if name.is_empty() || host_port.contains('@') {
            return Err(CelebornError::celeborn(format!(
                "Invalid Celeborn URL: {celeborn_url}"
            )));
        }
        let (host, port) =
            Self::parse_strict_host_port(host_port, celeborn_url, "Invalid Celeborn URL")?;
        Ok((host, port, name.to_string()))
    }

    fn parse_strict_host_port(
        authority: &str,
        full_url: &str,
        err_prefix: &str,
    ) -> Result<(String, i32)> {
        let (host, port_str) = if authority.starts_with('[') {
            let idx = authority
                .rfind("]:")
                .ok_or_else(|| CelebornError::celeborn(format!("{err_prefix}: {full_url}")))?;
            (&authority[..=idx], &authority[idx + 2..])
        } else {
            let idx = authority
                .rfind(':')
                .ok_or_else(|| CelebornError::celeborn(format!("{err_prefix}: {full_url}")))?;
            let h = &authority[..idx];
            if h.contains(':') {
                return Err(CelebornError::celeborn(format!("{err_prefix}: {full_url}")));
            }
            (h, &authority[idx + 1..])
        };

        if host.is_empty() || port_str.is_empty() {
            return Err(CelebornError::celeborn(format!("{err_prefix}: {full_url}")));
        }
        let port: i32 = port_str
            .parse()
            .map_err(|_| CelebornError::celeborn(format!("{err_prefix}: {full_url}")))?;
        if port < 0 {
            return Err(CelebornError::celeborn(format!("{err_prefix}: {full_url}")));
        }
        Ok((host.to_string(), port))
    }

    /// Validates that `host` is a bare hostname/IPv4 or bracketed IPv6 (`[...]`) without a port.
    pub fn check_host(host: &str) -> Result<()> {
        if host.is_empty() {
            return Err(CelebornError::invalid_config(
                "Expected hostname or IP but got empty string",
            ));
        }
        let colon_count = host.bytes().filter(|&b| b == b':').count();
        if colon_count > 1 {
            if !(host.starts_with('[') && host.ends_with(']')) {
                return Err(CelebornError::invalid_config(format!(
                    "Expected hostname or IPv6 IP enclosed in [] but got {host}"
                )));
            }
        } else if colon_count == 1 {
            return Err(CelebornError::invalid_config(format!(
                "Expected hostname or IP but got {host}"
            )));
        }
        Ok(())
    }

    /// Validates that `host_port` contains a port (`host:port` or `[ipv6]:port`).
    pub fn check_host_port(host_port: &str) -> Result<()> {
        let colon_count = host_port.bytes().filter(|&b| b == b':').count();
        if colon_count > 1 {
            if !host_port.contains("]:") {
                return Err(CelebornError::invalid_config(format!(
                    "Expected host and port but got {host_port}"
                )));
            }
        } else if !host_port.contains(':') {
            return Err(CelebornError::invalid_config(format!(
                "Expected host and port but got {host_port}"
            )));
        }
        Ok(())
    }

    /// Parses a `host:port` (including bracketed IPv6 `[::1]:9097`) with caching,
    /// matching `Utils.parseHostPort`.
    pub fn parse_host_port(host_port: &str) -> Result<(String, i32)> {
        if let Some(cached) = HOST_PORT_CACHE.get(host_port) {
            return Ok(cached.value().clone());
        }
        let parsed = conf::parse_host_port(host_port)?;
        HOST_PORT_CACHE.insert(host_port.to_string(), parsed.clone());
        Ok(parsed)
    }

    /// Splits `host:p1:p2:...:pN` into `[host, p1, ..., pN]`, preserving colons inside IPv6 hosts.
    #[inline]
    pub fn parse_colon_separated_host_ports(id: &str, ports_num: usize) -> Result<Vec<&str>> {
        Ok(proto_domain::parse_colon_separated_host_ports(
            id, ports_num,
        )?)
    }

    /// Converts an `ip:port` or `host:port` address into `(ip:port, host:port)`.
    pub fn address_to_ip_host_address_pair(address: &str) -> Result<(String, String)> {
        let (host, port) = Self::parse_host_port(address)?;
        let bare_host = host.trim_start_matches('[').trim_end_matches(']');
        let (ip_str, host_str) = match bare_host.parse::<IpAddr>() {
            Ok(ip) => {
                let canonical = dns_lookup::lookup_addr(&ip).unwrap_or_else(|_| host.clone());
                (host.clone(), canonical)
            }
            Err(_) => match dns_lookup::lookup_host(bare_host)
                .ok()
                .and_then(|ips| ips.into_iter().next())
            {
                Some(ip) => {
                    let formatted_ip = match ip {
                        IpAddr::V6(_) => format!("[{ip}]"),
                        IpAddr::V4(_) => ip.to_string(),
                    };
                    (formatted_ip, host.clone())
                }
                None => (host.clone(), host.clone()),
            },
        };
        Ok((format!("{ip_str}:{port}"), format!("{host_str}:{port}")))
    }

    /// Sets or clears the process-wide custom hostname override (primarily for tests).
    pub fn set_custom_hostname(hostname: Option<String>) -> Result<()> {
        if let Some(ref h) = hostname {
            Self::check_host(h)?;
        }
        *CUSTOM_HOSTNAME.write() = hostname;
        Ok(())
    }

    /// Returns the local hostname or IP address, honoring `CELEBORN_LOCAL_HOSTNAME`,
    /// `set_custom_hostname`, `CELEBORN_LOCAL_IP`, and `prefer_ip`.
    pub fn get_host_name(prefer_ip: bool) -> String {
        resolve_host_name_with_env(prefer_ip, false, |k| std::env::var(k).ok())
    }

    /// Returns the local bind hostname/IP honoring `celeborn.network.bind.preferIpAddress`.
    pub fn local_host_name(conf: &CelebornConf) -> String {
        conf.local_host_name()
    }

    /// Returns the advertise hostname/IP for the given RPC environment name.
    pub fn local_host_name_for_advertise_address(conf: &CelebornConf, env: &str) -> String {
        if env == RpcNameConstants::MASTER_SYS || env == RpcNameConstants::MASTER_INTERNAL_SYS {
            conf.advertise_address_master_host()
                .unwrap_or_else(|_| conf.advertise_host_name())
        } else {
            conf.advertise_host_name()
        }
    }

    // ---- Random & Port Selection / Retry ----

    /// Returns a random integer in `[from, until)`.
    pub fn select_random_int(from: i32, until: i32) -> i32 {
        if until <= from {
            return from;
        }
        let span = (until as i64 - from as i64) as usize;
        let mut rng = FastRng::from_entropy();
        from + rng.gen_range_usize(span) as i32
    }

    /// Returns a random unprivileged port in `[1024, 32768)`.
    pub fn select_random_port() -> u16 {
        Self::select_random_int(1024, i32::from(MAX_SELECTABLE_PORT)) as u16
    }

    /// Wraps `base + offset` within `[1024, 65535]`, matching `Utils.userPort`.
    #[inline]
    pub fn user_port(base: u16, offset: u16) -> u16 {
        let shifted = (u32::from(base) + u32::from(offset)).saturating_sub(1024);
        ((shifted % (65536 - 1024)) + 1024) as u16
    }

    /// Returns `true` if `err` represents an address-already-in-use bind collision.
    #[inline]
    pub fn is_bind_collision(err: &io::Error) -> bool {
        err.kind() == io::ErrorKind::AddrInUse
    }

    /// Starts a service on `start_port` (or ephemeral port `0`), retrying on bind collisions up to
    /// `conf.port_max_retries()`, matching `Utils.startServiceOnPort`.
    pub fn start_service_on_port<T, F>(
        start_port: u16,
        conf: &CelebornConf,
        service_name: &str,
        mut start_service: F,
    ) -> Result<(T, u16)>
    where
        F: FnMut(u16) -> io::Result<(T, u16)>,
    {
        if start_port != 0 && start_port < 1024 {
            return Err(CelebornError::invalid_config(
                "startPort should be between 1024 and 65535 (inclusive), or 0 for a random free port.",
            ));
        }

        let service_string = if service_name.is_empty() {
            String::new()
        } else {
            format!(" '{service_name}'")
        };
        let max_retries = conf.port_max_retries().unwrap_or(16).max(0) as u16;

        for offset in 0..=max_retries {
            let try_port = if start_port == 0 {
                0
            } else {
                Self::user_port(start_port, offset)
            };
            match start_service(try_port) {
                Ok((service, bound_port)) => {
                    info!("Successfully started service{service_string} on port {bound_port}.");
                    return Ok((service, bound_port));
                }
                Err(e) if Self::is_bind_collision(&e) => {
                    if offset >= max_retries {
                        let msg = if start_port == 0 {
                            format!(
                                "{e}: Service{service_string} failed after {max_retries} retries \
                                 (on a random free port)! Consider explicitly setting the \
                                 appropriate binding address for the service{service_string}."
                            )
                        } else {
                            format!(
                                "{e}: Service{service_string} failed after {max_retries} retries \
                                 (starting from {start_port})! Consider explicitly setting the \
                                 appropriate port or increasing celeborn.port.maxRetries."
                            )
                        };
                        return Err(CelebornError::celeborn_io_with_source(msg, e));
                    }
                    if start_port == 0 {
                        warn!(
                            "Service{service_string} could not bind on a random free port. \
                             You may check whether configuring an appropriate binding address."
                        );
                    } else {
                        warn!(
                            "Service{service_string} could not bind on port {try_port}. \
                             Attempting port {}.",
                            Self::user_port(start_port, offset + 1)
                        );
                    }
                }
                Err(e) => return Err(CelebornError::Io(e)),
            }
        }

        Err(CelebornError::celeborn(format!(
            "Failed to start service{service_string} on port {start_port}"
        )))
    }

    /// Async counterpart to [`Self::start_service_on_port`].
    pub async fn start_service_on_port_async<T, F, Fut>(
        start_port: u16,
        conf: &CelebornConf,
        service_name: &str,
        mut start_service: F,
    ) -> Result<(T, u16)>
    where
        F: FnMut(u16) -> Fut,
        Fut: Future<Output = io::Result<(T, u16)>>,
    {
        if start_port != 0 && start_port < 1024 {
            return Err(CelebornError::invalid_config(
                "startPort should be between 1024 and 65535 (inclusive), or 0 for a random free port.",
            ));
        }

        let service_string = if service_name.is_empty() {
            String::new()
        } else {
            format!(" '{service_name}'")
        };
        let max_retries = conf.port_max_retries().unwrap_or(16).max(0) as u16;

        for offset in 0..=max_retries {
            let try_port = if start_port == 0 {
                0
            } else {
                Self::user_port(start_port, offset)
            };
            match start_service(try_port).await {
                Ok((service, bound_port)) => {
                    info!("Successfully started service{service_string} on port {bound_port}.");
                    return Ok((service, bound_port));
                }
                Err(e) if Self::is_bind_collision(&e) => {
                    if offset >= max_retries {
                        let msg = format!(
                            "{e}: Service{service_string} failed after {max_retries} retries \
                             (starting from {start_port})."
                        );
                        return Err(CelebornError::celeborn_io_with_source(msg, e));
                    }
                    warn!("Service{service_string} could not bind on port {try_port}, retrying...");
                }
                Err(e) => return Err(CelebornError::Io(e)),
            }
        }

        Err(CelebornError::celeborn(format!(
            "Failed to start service{service_string} on port {start_port}"
        )))
    }

    // ---- Shuffle, Partition, Attempt & Stream Key Helpers ----

    /// Formats `<application_id>-<shuffle_id>`.
    #[inline]
    pub fn make_shuffle_key(application_id: &str, shuffle_id: i32) -> String {
        proto_domain::make_shuffle_key(application_id, shuffle_id)
    }

    /// Splits `<application_id>-<shuffle_id>` on the last `-`.
    #[inline]
    pub fn split_shuffle_key(shuffle_key: &str) -> Result<(&str, i32)> {
        Ok(proto_domain::split_shuffle_key(shuffle_key)?)
    }

    /// Splits `<partition_id>-<epoch>` into `(partition_id, epoch)`.
    #[inline]
    pub fn split_partition_location_unique_id(unique_id: &str) -> Result<(i32, i32)> {
        Ok(PartitionLocation::split_unique_id(unique_id)?)
    }

    /// Formats `<shuffle_id>-<partition_id>`.
    #[inline]
    pub fn make_reducer_key(shuffle_id: i32, partition_id: i32) -> String {
        format!("{shuffle_id}-{partition_id}")
    }

    /// Formats `<application_id>-<shuffle_id>-<map_id>-<attempt_id>`.
    #[inline]
    pub fn make_map_key(
        application_id: &str,
        shuffle_id: i32,
        map_id: i32,
        attempt_id: i32,
    ) -> String {
        format!("{application_id}-{shuffle_id}-{map_id}-{attempt_id}")
    }

    /// Formats `<shuffle_id>-<map_id>-<attempt_id>`.
    #[inline]
    pub fn make_short_map_key(shuffle_id: i32, map_id: i32, attempt_id: i32) -> String {
        format!("{shuffle_id}-{map_id}-{attempt_id}")
    }

    /// Formats `<map_id>-<attempt_id>`.
    #[inline]
    pub fn make_attempt_key(map_id: i32, attempt_id: i32) -> String {
        format!("{map_id}-{attempt_id}")
    }

    /// Splits `<map_id>-<attempt_id>` into `(map_id, attempt_id)`.
    pub fn split_attempt_key(attempt_key: &str) -> Result<(i32, i32)> {
        let (left, right) = attempt_key.split_once('-').ok_or_else(|| {
            CelebornError::invalid_config(format!("Invalid attempt key: {attempt_key}"))
        })?;
        let map_id = left.parse::<i32>().map_err(|_| {
            CelebornError::invalid_config(format!("Invalid mapId in attempt key: {attempt_key}"))
        })?;
        let attempt_id = right.parse::<i32>().map_err(|_| {
            CelebornError::invalid_config(format!(
                "Invalid attemptId in attempt key: {attempt_key}"
            ))
        })?;
        Ok((map_id, attempt_id))
    }

    /// Returns `<shuffle_key>-`.
    #[inline]
    pub fn shuffle_key_prefix(shuffle_key: &str) -> String {
        format!("{shuffle_key}-")
    }

    /// Formats `<shuffle_key>-<client_channel_id>-<rpc_request_id>`.
    #[inline]
    pub fn make_open_stream_request_id(
        shuffle_key: &str,
        client_channel_id: &str,
        rpc_request_id: i64,
    ) -> String {
        format!("{shuffle_key}-{client_channel_id}-{rpc_request_id}")
    }

    // ---- Properties Loading & Redaction ----

    /// Loads key-value properties from a Java `.properties` file.
    pub fn get_properties_from_file(path: impl AsRef<Path>) -> Result<HashMap<String, String>> {
        let pairs = conf::load_properties_from_file(path.as_ref())?;
        Ok(pairs.into_iter().collect())
    }

    /// Resolves the default `celeborn-defaults.conf` path from `CELEBORN_CONF_DIR` / `CELEBORN_HOME`.
    #[inline]
    pub fn get_default_properties_file() -> Option<PathBuf> {
        conf::default_properties_file()
    }

    /// Resolves the default `celeborn-defaults.conf` path using a custom environment lookup.
    #[inline]
    pub fn get_default_properties_file_with_env<F>(getenv: F) -> Option<PathBuf>
    where
        F: Fn(&str) -> Option<String>,
    {
        conf::default_properties_file_with_env(getenv)
    }

    /// Loads `celeborn.*` properties from `file_path` (or the default properties file) into `conf`.
    #[inline]
    pub fn load_default_celeborn_properties(
        conf: &CelebornConf,
        file_path: Option<&Path>,
    ) -> Result<Option<PathBuf>> {
        conf.load_default_properties(file_path)
    }

    /// Redacts sensitive entries in `kvs` using `conf.secret_redaction_pattern()`.
    pub fn redact(conf: &CelebornConf, kvs: &[(String, String)]) -> Vec<(String, String)> {
        let pattern = conf
            .secret_redaction_pattern()
            .unwrap_or_else(|_| Regex::new(DEFAULT_REDACTION_REGEX).expect("valid default regex"));
        Self::redact_with_pattern(&pattern, kvs)
    }

    /// Redacts entries whose key or value matches `pattern`.
    pub fn redact_with_pattern(pattern: &Regex, kvs: &[(String, String)]) -> Vec<(String, String)> {
        kvs.iter()
            .map(|(k, v)| {
                if pattern.is_match(k) || pattern.is_match(v) {
                    (k.clone(), REDACTION_REPLACEMENT_TEXT.to_string())
                } else {
                    (k.clone(), v.clone())
                }
            })
            .collect()
    }

    // ---- Path, File & Storage Helpers ----

    #[inline]
    pub fn is_hdfs_path(path: &str) -> bool {
        conf::is_hdfs_path(path)
    }

    #[inline]
    pub fn is_s3_path(path: &str) -> bool {
        conf::is_s3_path(path)
    }

    #[inline]
    pub fn is_oss_path(path: &str) -> bool {
        conf::is_oss_path(path)
    }

    #[inline]
    pub fn get_sorted_file_path(path: &str) -> String {
        format!("{path}{SORTED_SUFFIX}")
    }

    #[inline]
    pub fn get_index_file_path(path: &str) -> String {
        format!("{path}{INDEX_SUFFIX}")
    }

    #[inline]
    pub fn get_write_success_file_path(path: &str) -> String {
        format!("{path}{SUFFIX_HDFS_WRITE_SUCCESS}")
    }

    /// Toggles the trailing `'0'`/`'1'` mode character of a partition file path,
    /// matching `Utils.getPeerPath`.
    pub fn get_peer_path(path: &str) -> String {
        if path.is_empty() {
            return String::new();
        }
        if let Some(prefix) = path.strip_suffix('0') {
            format!("{prefix}1")
        } else {
            let mut chars = path.chars();
            chars.next_back();
            format!("{}0", chars.as_str())
        }
    }

    /// Percent-encodes a single filename component as a URI raw path segment, rejecting `/` and `\`.
    pub fn encode_file_name_to_uri_raw_path(file_name: &str) -> Result<String> {
        if file_name.contains('/') || file_name.contains('\\') {
            return Err(CelebornError::invalid_config(format!(
                "File name must not contain path separators: {file_name}"
            )));
        }
        let mut encoded = String::with_capacity(file_name.len());
        for &b in file_name.as_bytes() {
            let is_unreserved = b.is_ascii_alphanumeric()
                || matches!(
                    b,
                    b'-' | b'_'
                        | b'.'
                        | b'!'
                        | b'~'
                        | b'*'
                        | b'\''
                        | b'('
                        | b')'
                        | b':'
                        | b'@'
                        | b'&'
                        | b'='
                        | b'+'
                        | b'$'
                        | b','
                        | b';'
                );
            if is_unreserved {
                encoded.push(b as char);
            } else {
                encoded.push_str(&format!("%{b:02X}"));
            }
        }
        Ok(encoded)
    }

    /// Creates a uniquely named directory under `root` (up to 10 attempts), returning its canonical path.
    pub fn create_directory(root: impl AsRef<Path>, name_prefix: &str) -> io::Result<PathBuf> {
        let root_path = root.as_ref();
        fs::create_dir_all(root_path)?;
        let max_attempts = 10;
        for _ in 0..max_attempts {
            let candidate = root_path.join(format!("{name_prefix}-{}", Uuid::new_v4()));
            if !candidate.exists() && fs::create_dir(&candidate).is_ok() {
                return fs::canonicalize(&candidate).or(Ok(candidate));
            }
        }
        Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!(
                "Failed to create a temp directory (under {}) after {max_attempts} attempts!",
                root_path.display()
            ),
        ))
    }

    /// Creates a temporary directory under `root` (defaulting to `std::env::temp_dir()`) and
    /// registers a shutdown hook to recursively remove it on exit.
    pub fn create_temp_dir(root: Option<&Path>, name_prefix: &str) -> io::Result<PathBuf> {
        let base = root.map(PathBuf::from).unwrap_or_else(std::env::temp_dir);
        let dir = Self::create_directory(&base, name_prefix)?;
        let cleanup_dir = dir.clone();
        let _ = ShutdownHookManager::global().add_named_shutdown_hook(
            "delete-temp-dir",
            0,
            Duration::from_secs(10),
            move || {
                let _ = JavaUtils::delete_recursively(&cleanup_dir);
            },
        );
        Ok(dir)
    }

    // ---- Numeric / Binary / Integrity / Enum Helpers ----

    /// Converts 4 bytes to an `i32` in big-endian or little-endian order.
    pub fn bytes_to_int(bytes: &[u8], big_endian: bool) -> Result<i32> {
        if bytes.len() < 4 {
            return Err(CelebornError::invalid_config(format!(
                "Expected at least 4 bytes for i32, got {}",
                bytes.len()
            )));
        }
        let arr = [bytes[0], bytes[1], bytes[2], bytes[3]];
        Ok(if big_endian {
            i32::from_be_bytes(arr)
        } else {
            i32::from_le_bytes(arr)
        })
    }

    /// Downcasts `i64` to `i32`, returning an error on overflow (`Utils.checkedDownCast`).
    pub fn checked_down_cast(value: i64) -> Result<i32> {
        i32::try_from(value).map_err(|_| {
            CelebornError::invalid_config(format!("Cannot downcast long value {value} to integer."))
        })
    }

    /// Validates that at least `length` bytes remain in a file, returning
    /// [`CelebornError::FileCorrupted`] otherwise (`Utils.checkFileIntegrity`).
    pub fn check_file_integrity(remaining_bytes: i64, length: i32, file_path: &str) -> Result<()> {
        if remaining_bytes < i64::from(length) {
            error!(
                "File remaining bytes not enough, remaining: {remaining_bytes}, wanted: {length}."
            );
            return Err(CelebornError::file_corrupted(format!(
                "File is corrupted {file_path}"
            )));
        }
        Ok(())
    }

    /// Parses a `"key=value"` string, matching `Utils.parseKeyValuePair`.
    #[inline]
    pub fn parse_key_value_pair(pair: &str) -> Result<(String, String)> {
        conf::parse_key_value_pair(pair)
    }

    /// Converts an integer wire value to [`PartitionSplitMode`], falling back to `Soft` with warning.
    #[inline]
    pub fn to_shuffle_split_mode(mode: i32) -> PartitionSplitMode {
        PartitionSplitMode::from_i32_or_default(mode)
    }

    /// Converts an integer wire value to [`PartitionType`], falling back to `Reduce` with warning.
    #[inline]
    pub fn to_partition_type(value: i32) -> PartitionType {
        PartitionType::from_i32_or_default(value)
    }

    /// Converts an integer wire value to `Option<DiskStatus>`.
    #[inline]
    pub fn to_disk_status(value: i32) -> Option<DiskStatus> {
        DiskStatus::from_i32(value).ok()
    }

    // ---- Slot Distribution Helpers ----

    /// Counts allocated slots per disk mount point from primary and replica partition locations.
    pub fn get_slots_per_disk_from_locations(
        primary_locations: &[PartitionLocation],
        replica_locations: &[PartitionLocation],
    ) -> HashMap<String, i32> {
        let mut dist = HashMap::new();
        for loc in primary_locations.iter().chain(replica_locations.iter()) {
            let mount = loc.storage_info.mount_point.clone();
            *dist.entry(mount).or_insert(0) += 1;
        }
        dist
    }

    /// Counts allocated slots per worker and per disk mount point from a [`WorkerResource`].
    pub fn get_slots_per_disk(
        slots: &WorkerResource,
    ) -> HashMap<String, (WorkerInfo, HashMap<String, i32>)> {
        let mut result = HashMap::with_capacity(slots.len());
        for (worker_info, (primaries, replicas)) in slots.iter() {
            let dist = Self::get_slots_per_disk_from_locations(primaries, replicas);
            result.insert(worker_info.to_unique_id(), (worker_info.clone(), dist));
        }
        result
    }

    // ---- Platform, Process, Command, Retry & Timing Helpers ----

    /// Returns the current OS process ID as a string.
    #[inline]
    pub fn get_process_id() -> String {
        std::process::id().to_string()
    }

    #[inline]
    pub const fn is_windows() -> bool {
        cfg!(target_os = "windows")
    }

    #[inline]
    pub const fn is_mac() -> bool {
        cfg!(target_os = "macos")
    }

    #[inline]
    pub const fn is_mac_on_apple_silicon() -> bool {
        cfg!(all(target_os = "macos", target_arch = "aarch64"))
    }

    /// Executes `f` and returns `(result, elapsed_millis)`.
    pub fn time_it<R, F: FnOnce() -> R>(f: F) -> (R, u128) {
        let start = Instant::now();
        let res = f();
        (res, start.elapsed().as_millis())
    }

    /// Executes a command with optional working directory and extra environment variables,
    /// returning stdout if exit status is 0.
    pub fn execute_and_get_output<S: AsRef<OsStr>>(
        command: &[S],
        working_dir: Option<&Path>,
        extra_env: &HashMap<String, String>,
    ) -> Result<String> {
        let Some((program, args)) = command.split_first() else {
            return Err(CelebornError::invalid_config("Command must not be empty"));
        };
        let mut cmd = Command::new(program);
        cmd.args(args).stdout(Stdio::piped()).stderr(Stdio::piped());
        if let Some(dir) = working_dir {
            cmd.current_dir(dir);
        }
        for (k, v) in extra_env {
            cmd.env(k, v);
        }
        let output = cmd.output().map_err(CelebornError::Io)?;
        let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            error!(
                "Process exited with code {:?}: stdout={} stderr={}",
                output.status.code(),
                stdout,
                stderr
            );
            return Err(CelebornError::celeborn(format!(
                "Process exited with status {}",
                output.status
            )));
        }
        Ok(stdout)
    }

    /// Returns `true` if `err` is considered a critical fetch failure (`Utils.isCriticalCauseForFetch`).
    pub fn is_critical_cause_for_fetch(err: &CelebornError) -> bool {
        match err {
            CelebornError::RpcTimeout { .. } => true,
            CelebornError::CelebornIo {
                message, source, ..
            } => {
                message.starts_with("Connecting to")
                    || message.starts_with("Failed to")
                    || source.is_some()
            }
            CelebornError::Io(io_err) => {
                io_err.kind() == io::ErrorKind::TimedOut
                    || io_err.kind() == io::ErrorKind::ConnectionRefused
                    || io_err.kind() == io::ErrorKind::ConnectionReset
            }
            _ => false,
        }
    }

    /// Retries `block` up to `num_retries` times on I/O or RPC timeout errors with randomized
    /// backoff in `[0, retry_wait_ms)`.
    pub fn with_retry_on_timeout_or_io_exception<T, F>(
        num_retries: usize,
        retry_wait_ms: u64,
        mut block: F,
    ) -> Result<T>
    where
        F: FnMut() -> Result<T>,
    {
        let mut retries_left = num_retries;
        let mut rng = FastRng::from_entropy();
        loop {
            match block() {
                Ok(val) => return Ok(val),
                Err(e) => {
                    let retryable = matches!(
                        e,
                        CelebornError::RpcTimeout { .. }
                            | CelebornError::Io(_)
                            | CelebornError::CelebornIo { .. }
                    ) || matches!(
                        &e,
                        CelebornError::Celeborn {
                            source: Some(_),
                            ..
                        }
                    );

                    if retryable && retries_left > 0 {
                        retries_left -= 1;
                        if retry_wait_ms > 0 {
                            let sleep_ms = rng.gen_range_usize(retry_wait_ms as usize) as u64;
                            std::thread::sleep(Duration::from_millis(sleep_ms));
                        }
                    } else {
                        return Err(e);
                    }
                }
            }
        }
    }

    /// Async counterpart to [`Self::with_retry_on_timeout_or_io_exception`].
    pub async fn with_retry_on_timeout_or_io_exception_async<T, F, Fut>(
        num_retries: usize,
        retry_wait_ms: u64,
        mut block: F,
    ) -> Result<T>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        let mut retries_left = num_retries;
        let mut rng = FastRng::from_entropy();
        loop {
            match block().await {
                Ok(val) => return Ok(val),
                Err(e) => {
                    let retryable = matches!(
                        e,
                        CelebornError::RpcTimeout { .. }
                            | CelebornError::Io(_)
                            | CelebornError::CelebornIo { .. }
                    ) || matches!(
                        &e,
                        CelebornError::Celeborn {
                            source: Some(_),
                            ..
                        }
                    );

                    if retryable && retries_left > 0 {
                        retries_left -= 1;
                        if retry_wait_ms > 0 {
                            let sleep_ms = rng.gen_range_usize(retry_wait_ms as usize) as u64;
                            tokio::time::sleep(Duration::from_millis(sleep_ms)).await;
                        }
                    } else {
                        return Err(e);
                    }
                }
            }
        }
    }

    // ---- Thread Dump Formatting ----

    /// Captures a best-effort thread stack trace for the current Rust thread (using
    /// `std::backtrace::Backtrace::force_capture()`), formatted as [`ThreadStackTrace`] entries.
    pub fn get_thread_dump() -> Vec<ThreadStackTrace> {
        let current = std::thread::current();
        let thread_name = current.name().unwrap_or("unnamed-thread").to_string();
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        current.id().hash(&mut hasher);
        let thread_id = (hasher.finish() & (i64::MAX as u64)) as i64;

        let bt = Backtrace::force_capture().to_string();
        let stack_trace: Vec<String> = bt
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .map(|l| format!("{l}\n"))
            .collect();

        vec![ThreadStackTrace {
            thread_id,
            thread_name,
            thread_state: "RUNNABLE".to_string(),
            stack_trace,
            blocked_by_thread_id: None,
            blocked_by_lock: String::new(),
            holding_locks: Vec::new(),
            synchronizers: Vec::new(),
            monitors: Vec::new(),
            lock_name: None,
            lock_owner_name: None,
            suspended: false,
            in_native: false,
        }]
    }

    /// Formats a slice of [`ThreadStackTrace`] entries into a plain-text thread dump.
    pub fn format_thread_dump(traces: &[ThreadStackTrace]) -> String {
        let mut sorted: Vec<&ThreadStackTrace> = traces.iter().collect();
        sorted.sort_by(|a, b| {
            let cmp = a
                .thread_name
                .to_ascii_lowercase()
                .cmp(&b.thread_name.to_ascii_lowercase());
            if cmp == std::cmp::Ordering::Equal {
                a.thread_id.cmp(&b.thread_id)
            } else {
                cmp
            }
        });
        let mut out = String::new();
        for trace in sorted {
            out.push_str(&trace.to_string());
        }
        out
    }
}

// ============================================================================
// Unit Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::sync::atomic::AtomicUsize;

    #[test]
    fn collection_utils_checks_empty_and_non_empty() {
        let empty_vec: Vec<i32> = vec![];
        let full_vec = vec![1, 2];
        assert!(CollectionUtils::is_empty_slice(None::<&[i32]>));
        assert!(CollectionUtils::is_empty_slice(Some(empty_vec.as_slice())));
        assert!(CollectionUtils::is_not_empty_slice(Some(
            full_vec.as_slice()
        )));

        let mut map: HashMap<String, i32> = HashMap::new();
        assert!(CollectionUtils::is_empty_map(None::<&HashMap<String, i32>>));
        assert!(CollectionUtils::is_empty_map(Some(&map)));
        map.insert("a".into(), 1);
        assert!(CollectionUtils::is_not_empty_map(Some(&map)));

        let mut set: HashSet<i32> = HashSet::new();
        assert!(CollectionUtils::is_empty_set(Some(&set)));
        set.insert(42);
        assert!(CollectionUtils::is_not_empty_set(Some(&set)));
    }

    #[tokio::test]
    async fn file_channel_utils_sync_and_async_roundtrip() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("data.bin");

        {
            let mut f = FileChannelUtils::create_writable_file(&path).unwrap();
            f.write_all(b"hello-celeborn").unwrap();
        }
        {
            let mut f = FileChannelUtils::open_readable_file(&path).unwrap();
            let mut buf = [0u8; 14];
            JavaUtils::read_fully(&mut f, &mut buf).unwrap();
            assert_eq!(&buf, b"hello-celeborn");
        }
        {
            use tokio::io::AsyncReadExt;
            let mut af = FileChannelUtils::open_readable_async_file(&path)
                .await
                .unwrap();
            let mut out = Vec::new();
            af.read_to_end(&mut out).await.unwrap();
            assert_eq!(out, b"hello-celeborn");
        }
    }

    #[test]
    fn java_utils_parsing_hashing_shuffling_and_delete_recursively_symlink_safe() {
        assert_eq!(JavaUtils::non_negative_hash_i32(i32::MIN), 0);
        assert_eq!(JavaUtils::non_negative_hash_i32(-42), 42);
        assert_eq!(JavaUtils::java_string_hash_code("abc"), 96354);
        assert_eq!(JavaUtils::time_string_as_ms("5s").unwrap(), 5000);
        assert_eq!(JavaUtils::time_string_as_sec("2m").unwrap(), 120);
        assert_eq!(JavaUtils::byte_string_as_bytes("2k").unwrap(), 2048);
        assert_eq!(JavaUtils::byte_string_as_mb("1g").unwrap(), 1024);

        let b = JavaUtils::string_to_bytes("celeborn");
        assert_eq!(JavaUtils::bytes_to_string(&b).unwrap(), "celeborn");
        assert_eq!(JavaUtils::mk_string(&["a", "b", "c"], ","), "a,b,c");

        let mut arr = [0usize; 16];
        let mut inv = [0usize; 16];
        JavaUtils::shuffle_array(&mut arr, &mut inv);
        for i in 0..16 {
            assert_eq!(inv[arr[i]], i);
        }

        // Symlink-safe recursive deletion test
        let tmp = tempfile::tempdir().unwrap();
        let outside_dir = tmp.path().join("outside");
        fs::create_dir_all(&outside_dir).unwrap();
        let outside_file = outside_dir.join("keep.txt");
        fs::write(&outside_file, b"must-survive").unwrap();

        let target_dir = tmp.path().join("target");
        fs::create_dir_all(target_dir.join("nested")).unwrap();
        fs::write(target_dir.join("nested/a.tmp"), b"1").unwrap();
        fs::write(target_dir.join("nested/b.keep"), b"2").unwrap();

        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(&outside_dir, target_dir.join("link_to_outside")).unwrap();
        }

        // Filtered delete removes only *.tmp and leaves non-empty dir intact
        JavaUtils::delete_recursively_with_filter(&target_dir, |p| {
            p.is_dir() || p.extension().and_then(|e| e.to_str()) == Some("tmp")
        })
        .unwrap();
        assert!(!target_dir.join("nested/a.tmp").exists());
        assert!(target_dir.join("nested/b.keep").exists());

        // Full recursive delete removes target_dir & symlink without touching outside_dir contents
        JavaUtils::delete_recursively(&target_dir).unwrap();
        assert!(!target_dir.exists());
        assert!(outside_file.exists());
        assert_eq!(fs::read(&outside_file).unwrap(), b"must-survive");
    }

    #[test]
    fn reduce_and_map_batch_headers_endianness_and_validation() {
        let reduce = ReduceBatchHeader {
            map_id: 7,
            attempt_id: 2,
            batch_id: 19,
            compressed_size: 4096,
        };
        let encoded = reduce.encode();
        assert_eq!(encoded.len(), BATCH_HEADER_SIZE);
        assert_eq!(i32::from_ne_bytes(encoded[0..4].try_into().unwrap()), 7);
        assert_eq!(
            i32::from_ne_bytes(encoded[12..16].try_into().unwrap()),
            4096
        );
        assert_eq!(ReduceBatchHeader::decode(&encoded).unwrap(), reduce);
        assert_eq!(
            ReduceBatchHeader::decode_map_attempt(&encoded).unwrap(),
            (7, 2)
        );
        assert_eq!(reduce.total_batch_len().unwrap(), 4096 + 16);

        // Truncated & negative size rejected
        assert!(ReduceBatchHeader::decode(&encoded[..12]).is_err());
        let mut bad = encoded;
        bad[12..16].copy_from_slice(&(-1i32).to_ne_bytes());
        assert!(ReduceBatchHeader::decode(&bad).is_err());

        let map_hdr = MapRecordHeader {
            sub_partition_id: 3,
            attempt_id: 1,
            batch_id: 5,
            data_length: 1024,
        };
        let map_enc = map_hdr.encode();
        assert_eq!(BigEndian::read_i32(&map_enc[0..4]), 3);
        assert_eq!(BigEndian::read_i32(&map_enc[12..16]), 1024);
        assert_eq!(MapRecordHeader::decode(&map_enc).unwrap(), map_hdr);
        assert_eq!(map_hdr.total_record_len().unwrap(), 1040);
    }

    #[test]
    fn shuffle_block_info_utils_parse_offsets_and_slice() {
        let mut index_map = HashMap::new();
        index_map.insert(
            0,
            vec![
                ShuffleBlockInfo::new(0, 100),
                ShuffleBlockInfo::new(100, 150),
            ],
        );
        index_map.insert(1, vec![ShuffleBlockInfo::new(250, 200)]);
        index_map.insert(2, vec![ShuffleBlockInfo::new(450, 50)]);

        let encoded = ShuffleBlockInfoUtils::encode_shuffle_block_infos_to_bytes(&index_map);
        let parsed = ShuffleBlockInfoUtils::parse_shuffle_block_infos_from_bytes(&encoded).unwrap();
        assert_eq!(parsed, index_map);

        // Corrupted/truncated buffer returns error rather than panicking
        assert!(
            ShuffleBlockInfoUtils::parse_shuffle_block_infos_from_bytes(&encoded[..5]).is_err()
        );

        // Disk offsets (is_in_memory = false)
        let disk_offsets = ShuffleBlockInfoUtils::get_chunk_offsets_from_shuffle_block_infos(
            0,
            i32::MAX,
            200,
            &index_map,
            false,
        );
        assert_eq!(disk_offsets, vec![0, 250, 450, 500]);

        // Sub-range [1, 3)
        let sub_offsets = ShuffleBlockInfoUtils::get_chunk_offsets_from_shuffle_block_infos(
            1, 3, 1000, &index_map, false,
        );
        assert_eq!(sub_offsets, vec![250, 500]);

        // In-memory offsets (is_in_memory = true) start at 0
        let mem_offsets = ShuffleBlockInfoUtils::get_chunk_offsets_from_shuffle_block_infos(
            1, 3, 150, &index_map, true,
        );
        assert_eq!(mem_offsets, vec![0, 200, 250]);

        // Slice sorted buffer for range [1, 3) -> bytes 250..500
        let raw: Vec<u8> = (0..500u32).map(|i| (i % 251) as u8).collect();
        let sorted_buf = Bytes::from(raw.clone());
        let slices = ShuffleBlockInfoUtils::slice_sorted_buffer_by_map_range(
            1,
            3,
            &index_map,
            &sorted_buf,
            150,
        )
        .unwrap();
        let reassembled: Vec<u8> = slices.iter().flat_map(|s| s.iter().copied()).collect();
        assert_eq!(reassembled, &raw[250..500]);
    }

    #[test]
    fn disk_utils_parses_df_and_computes_reserve_size() {
        let mac_df = "Filesystem     1024-blocks      Used Available Capacity  Mounted on\n\
                      /dev/disk3s1     100000000  20000000  80000000    20%    /System/Volumes/Data\n";
        let info = DiskUtils::parse_df_posix_output(mac_df).unwrap();
        assert_eq!(info.total_bytes, 100_000_000 * 1024);
        assert_eq!(info.used_bytes, 20_000_000 * 1024);
        assert_eq!(info.usable_bytes, 80_000_000 * 1024);
        assert_eq!(info.mount_point, "/System/Volumes/Data");

        let tmp = tempfile::tempdir().unwrap();
        let real = DiskUtils::get_disk_space(tmp.path()).unwrap();
        assert!(real.total_bytes > 0);
        assert!(real.usable_bytes >= 0);

        let fixed = DiskUtils::get_actual_reserve_size_for_total(10_000, 5_000, Some(0.1));
        assert_eq!(fixed, 5_000);
        let ratio = DiskUtils::get_actual_reserve_size_for_total(100_000, 5_000, Some(0.2));
        assert_eq!(ratio, 20_000);
        let none = DiskUtils::get_actual_reserve_size_for_total(100_000, 5_000, None);
        assert_eq!(none, 5_000);

        let mut disk_info = DiskInfo::new(tmp.path().to_string_lossy(), 1000, 0, 0, 0);
        disk_info.set_total_space(real.total_bytes);
        let computed = DiskUtils::get_actual_reserve_size(&disk_info, 1, Some(0.05));
        assert!(computed >= (real.total_bytes as f64 * 0.04) as i64);
    }

    #[test]
    fn sync_key_lock_enforces_mutual_exclusion_and_cleans_up() {
        let lock = Arc::new(KeyLock::<String>::new());
        let counter = Arc::new(AtomicUsize::new(0));
        let in_cs = Arc::new(AtomicUsize::new(0));
        let max_in_cs = Arc::new(AtomicUsize::new(0));

        let mut handles = Vec::new();
        for _ in 0..8 {
            let l = Arc::clone(&lock);
            let c = Arc::clone(&counter);
            let cur = Arc::clone(&in_cs);
            let max = Arc::clone(&max_in_cs);
            handles.push(std::thread::spawn(move || {
                for _ in 0..25 {
                    l.with_lock("same-key".to_string(), || {
                        let active = cur.fetch_add(1, Ordering::SeqCst) + 1;
                        max.fetch_max(active, Ordering::SeqCst);
                        c.fetch_add(1, Ordering::SeqCst);
                        std::thread::yield_now();
                        cur.fetch_sub(1, Ordering::SeqCst);
                    });
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(counter.load(Ordering::SeqCst), 200);
        assert_eq!(max_in_cs.load(Ordering::SeqCst), 1);
        assert_eq!(lock.active_key_count(), 0);
    }

    #[tokio::test]
    async fn async_key_lock_enforces_exclusion_and_cleans_up() {
        let lock = Arc::new(AsyncKeyLock::<String>::new());
        let counter = Arc::new(AtomicUsize::new(0));
        let in_cs = Arc::new(AtomicUsize::new(0));
        let max_in_cs = Arc::new(AtomicUsize::new(0));

        let mut tasks = Vec::new();
        for _ in 0..8 {
            let l = Arc::clone(&lock);
            let c = Arc::clone(&counter);
            let cur = Arc::clone(&in_cs);
            let max = Arc::clone(&max_in_cs);
            tasks.push(tokio::spawn(async move {
                for _ in 0..20 {
                    l.with_lock("app-1-0".to_string(), || async {
                        let active = cur.fetch_add(1, Ordering::SeqCst) + 1;
                        max.fetch_max(active, Ordering::SeqCst);
                        tokio::task::yield_now().await;
                        c.fetch_add(1, Ordering::SeqCst);
                        cur.fetch_sub(1, Ordering::SeqCst);
                    })
                    .await;
                }
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        assert_eq!(counter.load(Ordering::SeqCst), 160);
        assert_eq!(max_in_cs.load(Ordering::SeqCst), 1);
        assert_eq!(lock.active_key_count(), 0);
    }

    #[test]
    fn worker_status_utils_matches_celeborn_rules() {
        let normal = WorkerStatus::from_state(pb_worker_status::State::Normal, 1);
        let idle = WorkerStatus::from_state(pb_worker_status::State::Idle, 1);

        let dti = WorkerEventInfo::from_event_type(WorkerEventType::DecommissionThenIdle, 1);
        assert!(WorkerStatusUtils::meet_final_state(&dti, Some(&idle)));
        assert!(!WorkerStatusUtils::meet_final_state(&dti, Some(&normal)));
        assert!(!WorkerStatusUtils::meet_final_state(&dti, None));

        let recomm = WorkerEventInfo::from_event_type(WorkerEventType::Recommission, 1);
        assert!(WorkerStatusUtils::meet_final_state(&recomm, Some(&normal)));
        assert!(!WorkerStatusUtils::meet_final_state(&recomm, Some(&idle)));

        let none = WorkerEventInfo::from_event_type(WorkerEventType::None, 1);
        assert!(WorkerStatusUtils::meet_final_state(&none, Some(&normal)));

        for ev in [
            WorkerEventType::Immediately,
            WorkerEventType::Decommission,
            WorkerEventType::Graceful,
        ] {
            let info = WorkerEventInfo::from_event_type(ev, 1);
            assert!(!WorkerStatusUtils::meet_final_state(&info, Some(&normal)));
            assert!(!WorkerStatusUtils::meet_final_state(&info, Some(&idle)));
        }
    }

    #[test]
    fn shutdown_hook_manager_priority_removal_and_timeout() {
        let mgr = ShutdownHookManager::new();
        let order = Arc::new(Mutex::new(Vec::new()));

        let o1 = Arc::clone(&order);
        let _id1 = mgr
            .add_shutdown_hook_with_timeout(10, Duration::from_secs(2), move || {
                o1.lock().push("low");
            })
            .unwrap();

        let o2 = Arc::clone(&order);
        let id2 = mgr
            .add_shutdown_hook_with_timeout(100, Duration::from_secs(2), move || {
                o2.lock().push("high");
            })
            .unwrap();

        let id_removed = mgr
            .add_shutdown_hook_with_timeout(50, Duration::from_secs(2), || {})
            .unwrap();
        assert!(mgr.has_shutdown_hook(id_removed));
        assert!(mgr.remove_shutdown_hook(id_removed).unwrap());
        assert!(!mgr.has_shutdown_hook(id_removed));
        assert!(mgr.has_shutdown_hook(id2));

        // Add a slow hook that times out quickly
        mgr.add_shutdown_hook_with_timeout(50, Duration::from_millis(30), || {
            std::thread::sleep(Duration::from_millis(250));
        })
        .unwrap();

        let timeouts = mgr.execute_shutdown();
        assert_eq!(timeouts, 1);
        assert!(mgr.is_shutdown_in_progress());
        assert_eq!(*order.lock(), vec!["high", "low"]);

        // Second execution is ignored; adding hooks after shutdown starts fails
        assert_eq!(mgr.execute_shutdown(), 0);
        assert!(mgr.add_shutdown_hook(1, || {}).is_err());
    }

    #[test]
    fn signal_registry_dispatches_all_actions_and_escalates_properly() {
        let reg = SignalRegistry::new();
        let calls = Arc::new(AtomicUsize::new(0));

        let c1 = Arc::clone(&calls);
        reg.register(PosixSignal::Term, move || {
            c1.fetch_add(1, Ordering::SeqCst);
            false
        });
        let c2 = Arc::clone(&calls);
        reg.register_by_name("SIGTERM", move || {
            c2.fetch_add(1, Ordering::SeqCst);
            true
        })
        .unwrap();
        let c3 = Arc::clone(&calls);
        reg.register(PosixSignal::Term, move || {
            c3.fetch_add(1, Ordering::SeqCst);
            false
        });

        // Must run all 3 actions (no short-circuit) and return true (handled)
        assert!(reg.dispatch_signal(PosixSignal::Term));
        assert_eq!(calls.load(Ordering::SeqCst), 3);

        // INT has no handlers -> escalate (returns false)
        assert!(!reg.dispatch_signal(PosixSignal::Int));

        // register_logger is idempotent
        reg.register_logger();
        reg.register_logger();
        assert!(!reg.dispatch_signal(PosixSignal::Hup));
        assert!(reg.register_by_name("SIGFAKE", || false).is_err());
    }

    #[test]
    fn celeborn_hadoop_utils_extracts_hdfs_s3_oss_and_overrides() {
        // HDFS defaults + celeborn.hadoop.* override
        let conf = CelebornConf::new();
        conf.set("celeborn.storage.hdfs.dir", "hdfs://nn:9000/celeborn")
            .unwrap();
        conf.set("celeborn.hadoop.dfs.replication", "3").unwrap();
        conf.set("celeborn.hadoop.fs.defaultFS", "hdfs://nn:9000")
            .unwrap();

        let hconf = CelebornHadoopUtils::new_configuration(&conf).unwrap();
        assert_eq!(hconf.get("fs.automatic.close"), Some("false"));
        assert_eq!(hconf.get("fs.hdfs.impl.disable.cache"), Some("false"));
        // User celeborn.hadoop.* overrides Celeborn's default dfs.replication=2
        assert_eq!(hconf.get("dfs.replication"), Some("3"));

        let hdfs_cfg = CelebornHadoopUtils::extract_hdfs_config(&conf)
            .unwrap()
            .unwrap();
        assert_eq!(hdfs_cfg.scheme, "hdfs");
        assert_eq!(hdfs_cfg.replication, 3);
        assert!(!hdfs_cfg.kerberos_enabled);

        // Kerberos missing keytab fails validation
        conf.set("celeborn.hadoop.hadoop.security.authentication", "kerberos")
            .unwrap();
        conf.set("celeborn.storage.hdfs.kerberos.principal", "celeborn@REALM")
            .unwrap();
        conf.set(
            "celeborn.storage.hdfs.kerberos.keytab",
            "/nonexistent/path/celeborn.keytab",
        )
        .unwrap();
        assert!(CelebornHadoopUtils::extract_hdfs_config(&conf).is_err());

        // S3 missing region fails
        let s3_bad = CelebornConf::new();
        s3_bad
            .set("celeborn.storage.s3.dir", "s3a://my-bucket/celeborn")
            .unwrap();
        assert!(CelebornHadoopUtils::new_configuration(&s3_bad).is_err());

        // S3 valid config
        let s3_conf = CelebornConf::new();
        s3_conf
            .set("celeborn.storage.s3.dir", "s3a://my-bucket/prefix/path")
            .unwrap();
        s3_conf
            .set("celeborn.storage.s3.endpoint.region", "us-east-1")
            .unwrap();
        s3_conf
            .set("celeborn.hadoop.fs.s3a.endpoint", "http://127.0.0.1:3900")
            .unwrap();
        s3_conf
            .set("celeborn.hadoop.fs.s3a.access.key", "GK123")
            .unwrap();
        s3_conf
            .set("celeborn.hadoop.fs.s3a.secret.key", "SECRET")
            .unwrap();
        s3_conf
            .set("celeborn.hadoop.fs.s3a.path.style.access", "true")
            .unwrap();

        let s3 = CelebornHadoopUtils::extract_s3_config(&s3_conf)
            .unwrap()
            .unwrap();
        assert_eq!(s3.bucket, "my-bucket");
        assert_eq!(s3.prefix, "prefix/path");
        assert_eq!(s3.region, "us-east-1");
        assert_eq!(s3.endpoint.as_deref(), Some("http://127.0.0.1:3900"));
        assert_eq!(s3.access_key.as_deref(), Some("GK123"));
        assert_eq!(s3.secret_key.as_deref(), Some("SECRET"));
        assert!(s3.path_style_access);
    }

    #[test]
    fn rack_resolver_table_mapping_cache_and_reload() {
        let tmp = tempfile::tempdir().unwrap();
        let table_file = tmp.path().join("racks.txt");
        fs::write(
            &table_file,
            "# comment\nhost-a /rack1\nhost-b /rack1\nhost-c /rack2\n",
        )
        .unwrap();

        let conf = CelebornConf::new();
        conf.set(
            "celeborn.hadoop.net.topology.node.switch.mapping.impl",
            "org.apache.hadoop.net.TableMapping",
        )
        .unwrap();
        conf.set(
            "celeborn.hadoop.net.topology.table.file.name",
            table_file.to_string_lossy(),
        )
        .unwrap();

        let resolver = CelebornRackResolver::new(&conf);
        assert_eq!(resolver.resolve("host-a").network_location(), "/rack1");
        assert_eq!(resolver.resolve("host-c").network_location(), "/rack2");
        assert_eq!(resolver.resolve("unknown").network_location(), DEFAULT_RACK);
        assert!(resolver.is_on_same_rack("host-a", "host-b"));
        assert!(!resolver.is_on_same_rack("host-a", "host-c"));

        let map = resolver.resolve_to_map(&["host-a".into(), "host-c".into()]);
        assert_eq!(map["host-a"].network_location, "/rack1");
        assert_eq!(map["host-c"].network_location, "/rack2");

        // Update file and reload cache
        fs::write(&table_file, "host-a /rack9\n").unwrap();
        resolver.reload_cached_mappings();
        assert_eq!(resolver.resolve("host-a").network_location(), "/rack9");
    }

    #[test]
    fn identity_and_container_info_providers_match_defaults_and_openapi() {
        let conf = CelebornConf::new();
        let provider = instantiate_identity_provider(&conf).unwrap();
        let id = provider.provide().unwrap();
        assert_eq!(id.tenant_id, "default");
        assert_eq!(id.name, "default");

        conf.set("celeborn.identity.user-specific.tenant", "team-a")
            .unwrap();
        conf.set("celeborn.identity.user-specific.userName", "alice")
            .unwrap();
        let id2 = instantiate_identity_provider(&conf)
            .unwrap()
            .provide()
            .unwrap();
        assert_eq!(id2.tenant_id, "team-a");
        assert_eq!(id2.name, "alice");

        let container_provider = instantiate_container_info_provider(&conf).unwrap();
        let info = container_provider.get_container_info();
        assert_eq!(info.container_name, DEFAULT_CONTAINER_NAME);
        assert_eq!(info.container_data_center, DEFAULT_CONTAINER_DATA_CENTER);
        assert_eq!(
            info.container_availability_zone,
            DEFAULT_CONTAINER_AVAILABILITY_ZONE
        );
        assert_eq!(info.container_cluster, DEFAULT_CONTAINER_CLUSTER);
        assert!(!info.container_host_name.is_empty());
        assert!(!info.container_address.is_empty());

        let json = serde_json::to_value(&info).unwrap();
        assert!(json.get("containerName").is_some());
        assert!(json.get("containerHostName").is_some());
        assert!(json.get("containerAddress").is_some());
        assert!(json.get("containerTags").is_some());
    }

    #[test]
    fn logger_registry_updates_levels_and_invokes_reload_hook() {
        let reg = LoggerRegistry::new();
        let last_directive = Arc::new(Mutex::new(String::new()));
        let captured = Arc::clone(&last_directive);
        reg.set_reload_hook(move |dir| {
            *captured.lock() = dir.to_string();
            Ok(())
        });

        assert_eq!(reg.current_filter_directive(), "info");
        reg.set_logger_level("crate::worker::push", "DEBUG")
            .unwrap();
        assert_eq!(*last_directive.lock(), "info,crate::worker::push=debug");
        reg.set_logger_level("root", "WARN").unwrap();
        assert_eq!(*last_directive.lock(), "warn,crate::worker::push=debug");

        let all = reg.get_loggers(None, false);
        assert_eq!(all.len(), 2);
        assert_eq!(all[0].name, "root");
        assert_eq!(all[0].level, "WARN");
        assert!(reg.set_logger_level("root", "INVALID_LEVEL").is_err());
    }

    #[test]
    fn utils_keys_urls_formatting_redaction_port_retry_and_thread_dump() {
        // Shuffle/partition/attempt keys
        let sk = Utils::make_shuffle_key("application_1700-001", 42);
        assert_eq!(sk, "application_1700-001-42");
        assert_eq!(
            Utils::split_shuffle_key(&sk).unwrap(),
            ("application_1700-001", 42)
        );
        assert_eq!(
            Utils::split_partition_location_unique_id("12-3").unwrap(),
            (12, 3)
        );
        assert_eq!(Utils::make_reducer_key(4, 9), "4-9");
        assert_eq!(Utils::make_map_key("app1", 2, 3, 1), "app1-2-3-1");
        assert_eq!(Utils::make_short_map_key(2, 3, 1), "2-3-1");
        assert_eq!(Utils::make_attempt_key(5, 2), "5-2");
        assert_eq!(Utils::split_attempt_key("5-2").unwrap(), (5, 2));
        assert_eq!(Utils::shuffle_key_prefix("app-1"), "app-1-");
        assert_eq!(
            Utils::make_open_stream_request_id("app-1", "ch0", 99),
            "app-1-ch0-99"
        );

        // URL parsing
        assert_eq!(
            Utils::extract_host_port_from_celeborn_url("celeborn://master-1:9097").unwrap(),
            ("master-1".to_string(), 9097)
        );
        assert_eq!(
            Utils::extract_host_port_from_celeborn_url("celeborn://[::1]:9097").unwrap(),
            ("[::1]".to_string(), 9097)
        );
        assert!(Utils::extract_host_port_from_celeborn_url("http://master:9097").is_err());
        assert!(Utils::extract_host_port_from_celeborn_url("celeborn://master:9097/path").is_err());
        assert_eq!(
            Utils::extract_host_port_name_from_celeborn_url("celeborn://MasterEndpoint@host1:9097")
                .unwrap(),
            ("host1".to_string(), 9097, "MasterEndpoint".to_string())
        );

        // Host & port checks
        assert!(Utils::check_host("127.0.0.1").is_ok());
        assert!(Utils::check_host("[::1]").is_ok());
        assert!(Utils::check_host("::1").is_err());
        assert!(Utils::check_host("host:9097").is_err());
        assert!(Utils::check_host_port("127.0.0.1:9097").is_ok());
        assert!(Utils::check_host_port("[::1]:9097").is_ok());
        assert!(Utils::check_host_port("127.0.0.1").is_err());

        // Formatting
        assert_eq!(Utils::bytes_to_string(4 * 1024 * 1024), "4.0 MiB");
        assert_eq!(Utils::megabytes_to_string(4), "4.0 MiB");
        assert_eq!(Utils::ms_duration_to_string(35), "35 ms");
        assert_eq!(Utils::ms_duration_to_string(2500), "2.5 s");
        assert_eq!(Utils::ms_duration_to_string(90_000), "1.5 m");
        assert_eq!(Utils::ms_duration_to_string(7_200_000), "2.00 h");
        assert_eq!(Utils::nano_duration_to_string(500), "500 ns");
        assert_eq!(
            Utils::format_timestamp_utc(0),
            "1970-01-01T00:00:00.000+0000"
        );

        // Path & integrity helpers
        assert_eq!(Utils::get_peer_path("/mnt/0-0-0"), "/mnt/0-0-1");
        assert_eq!(Utils::get_peer_path("/mnt/0-0-1"), "/mnt/0-0-0");
        assert_eq!(Utils::get_sorted_file_path("/a/b"), "/a/b.sorted");
        assert_eq!(Utils::get_index_file_path("/a/b"), "/a/b.index");
        assert_eq!(Utils::get_write_success_file_path("/a/b"), "/a/b.success");
        assert_eq!(
            Utils::encode_file_name_to_uri_raw_path("file name#1").unwrap(),
            "file%20name%231"
        );
        assert!(Utils::encode_file_name_to_uri_raw_path("a/b").is_err());
        assert!(Utils::check_file_integrity(100, 100, "/tmp/x").is_ok());
        assert!(Utils::check_file_integrity(99, 100, "/tmp/x").is_err());
        assert_eq!(Utils::checked_down_cast(42).unwrap(), 42);
        assert!(Utils::checked_down_cast(i64::MAX).is_err());

        // Redaction
        let conf = CelebornConf::new();
        let kvs = vec![
            ("celeborn.worker.port".to_string(), "9096".to_string()),
            (
                "celeborn.s3.secret.key".to_string(),
                "my-secret".to_string(),
            ),
            (
                "celeborn.other".to_string(),
                "contains_password_here".to_string(),
            ),
        ];
        let redacted = Utils::redact(&conf, &kvs);
        assert_eq!(redacted[0].1, "9096");
        assert_eq!(redacted[1].1, REDACTION_REPLACEMENT_TEXT);
        assert_eq!(redacted[2].1, REDACTION_REPLACEMENT_TEXT);

        // start_service_on_port retries on bind collision (simulated in-process so it
        // runs deterministically even in sandboxes that disallow socket bind)
        let occupied_port: u16 = 29096;
        conf.set("celeborn.port.maxRetries", "5").unwrap();
        let mut tried_ports = Vec::new();
        let (service_tag, bound_port) =
            Utils::start_service_on_port(occupied_port, &conf, "test-svc", |port| {
                tried_ports.push(port);
                if port == occupied_port {
                    Err(io::Error::new(
                        io::ErrorKind::AddrInUse,
                        "address already in use",
                    ))
                } else {
                    Ok(("bound", port))
                }
            })
            .unwrap();
        assert_eq!(service_tag, "bound");
        assert_eq!(bound_port, occupied_port + 1);
        assert_eq!(tried_ports, vec![occupied_port, occupied_port + 1]);

        // Exhausting retries returns an error, and privileged ports (<1024, !=0) are rejected.
        conf.set("celeborn.port.maxRetries", "2").unwrap();
        let mut exhausted_ports = Vec::new();
        let exhausted = Utils::start_service_on_port(65535, &conf, "wrap-svc", |port| {
            exhausted_ports.push(port);
            Err::<((), u16), _>(io::Error::new(
                io::ErrorKind::AddrInUse,
                "address already in use",
            ))
        });
        assert!(exhausted.is_err());
        assert_eq!(exhausted_ports, vec![65535, 1024, 1025]);
        assert!(
            Utils::start_service_on_port(80, &conf, "priv-svc", |port| Ok(((), port))).is_err()
        );

        // Retry helper
        let attempts = AtomicUsize::new(0);
        let val = Utils::with_retry_on_timeout_or_io_exception(3, 1, || {
            let n = attempts.fetch_add(1, Ordering::SeqCst);
            if n < 2 {
                Err(CelebornError::rpc_timeout("transient"))
            } else {
                Ok(123)
            }
        })
        .unwrap();
        assert_eq!(val, 123);
        assert_eq!(attempts.load(Ordering::SeqCst), 3);

        // Thread dump
        let dump = Utils::get_thread_dump();
        assert_eq!(dump.len(), 1);
        assert_eq!(dump[0].thread_state, "RUNNABLE");
        let text = Utils::format_thread_dump(&dump);
        assert!(text.contains("RUNNABLE"));
        let json = serde_json::to_value(&dump[0]).unwrap();
        assert!(json.get("threadId").is_some());
        assert!(json.get("threadName").is_some());
        assert!(json.get("stackTrace").is_some());

        // Slot distribution accounting
        let loc1 = PartitionLocation::with_details(
            0,
            0,
            "host1",
            1,
            2,
            3,
            4,
            proto_domain::PartitionMode::Primary,
            None,
            proto_domain::StorageInfo::with_mount_point("/mnt/disk0", StorageType::Ssd, 0),
            Default::default(),
        );
        let loc2 = PartitionLocation::with_details(
            1,
            0,
            "host1",
            1,
            2,
            3,
            4,
            proto_domain::PartitionMode::Replica,
            None,
            proto_domain::StorageInfo::with_mount_point("/mnt/disk0", StorageType::Ssd, 0),
            Default::default(),
        );
        let loc3 = PartitionLocation::with_details(
            2,
            0,
            "host1",
            1,
            2,
            3,
            4,
            proto_domain::PartitionMode::Primary,
            None,
            proto_domain::StorageInfo::with_mount_point("/mnt/disk1", StorageType::Hdd, 0),
            Default::default(),
        );
        let mut wr = WorkerResource::new();
        let worker = WorkerInfo::new("host1", 1, 2, 3, 4);
        wr.insert(worker.clone(), vec![loc1, loc3], vec![loc2]);
        let per_worker = Utils::get_slots_per_disk(&wr);
        let (_, disk_slots) = &per_worker[&worker.to_unique_id()];
        assert_eq!(disk_slots["/mnt/disk0"], 2);
        assert_eq!(disk_slots["/mnt/disk1"], 1);
    }

    #[test]
    fn key_lock_panic_safety_and_oss_config_and_script_rack_mapping() {
        // Sync KeyLock releases cleanly after a panic inside the critical section
        let lock = Arc::new(KeyLock::<String>::new());
        let l_clone = Arc::clone(&lock);
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            l_clone.with_lock("panic-key".to_string(), || {
                panic!("boom");
            });
        }));
        assert!(res.is_err());
        assert_eq!(lock.active_key_count(), 0);
        assert_eq!(lock.with_lock("panic-key".to_string(), || 42), 42);
        assert_eq!(lock.active_key_count(), 0);

        // OSS config validation and extraction
        let oss_bad = CelebornConf::new();
        oss_bad
            .set("celeborn.storage.oss.dir", "oss://oss-bucket/celeborn")
            .unwrap();
        assert!(CelebornHadoopUtils::new_configuration(&oss_bad).is_err());

        let oss_conf = CelebornConf::new();
        oss_conf
            .set("celeborn.storage.oss.dir", "oss://oss-bucket/data")
            .unwrap();
        oss_conf
            .set(
                "celeborn.storage.oss.endpoint",
                "oss-cn-hangzhou.aliyuncs.com",
            )
            .unwrap();
        oss_conf
            .set("celeborn.storage.oss.access.key", "ak")
            .unwrap();
        oss_conf
            .set("celeborn.storage.oss.secret.key", "sk")
            .unwrap();
        let oss = CelebornHadoopUtils::extract_oss_config(&oss_conf)
            .unwrap()
            .unwrap();
        assert_eq!(oss.bucket, "oss-bucket");
        assert_eq!(oss.prefix, "data");
        assert_eq!(oss.access_key, "ak");
        assert_eq!(oss.secret_key, "sk");

        // ScriptBasedMapping with an executable script on Unix
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let tmp = tempfile::tempdir().unwrap();
            let script = tmp.path().join("topology.sh");
            fs::write(
                &script,
                "#!/bin/sh\nfor h in \"$@\"; do\n  echo \"/rack-$h\"\ndone\n",
            )
            .unwrap();
            let mut perms = fs::metadata(&script).unwrap().permissions();
            perms.set_mode(0o755);
            fs::set_permissions(&script, perms).unwrap();

            let conf = CelebornConf::new();
            conf.set(
                "celeborn.hadoop.net.topology.script.file.name",
                script.to_string_lossy(),
            )
            .unwrap();
            let resolver = CelebornRackResolver::new(&conf);
            assert_eq!(resolver.resolve("w1").network_location(), "/rack-w1");
            assert!(!resolver.is_on_same_rack("w1", "w2"));
            assert!(resolver.is_on_same_rack("w1", "w1"));
        }
    }

    #[tokio::test]
    async fn async_key_lock_cancellation_cleans_up_entries() {
        let lock = Arc::new(AsyncKeyLock::<String>::new());
        let guard = lock.lock("k1".to_string()).await;

        let waiter_lock = Arc::clone(&lock);
        let waiter = tokio::spawn(async move {
            let _g = waiter_lock.lock("k1".to_string()).await;
        });

        tokio::time::sleep(Duration::from_millis(20)).await;
        waiter.abort();
        let _ = waiter.await;

        drop(guard);
        assert_eq!(lock.active_key_count(), 0);
    }

    #[test]
    fn sync_key_lock_high_churn_has_no_entry_leaks() {
        let lock = Arc::new(KeyLock::<String>::with_stripes(4));
        let barrier = Arc::new(std::sync::Barrier::new(8));
        let mut handles = Vec::new();
        for t in 0..8 {
            let l = Arc::clone(&lock);
            let b = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                b.wait();
                for iter in 0..500 {
                    // Rapidly contend on a small set of rotating keys to maximize
                    // release/re-acquire overlap on the same shard entry.
                    let key = format!("shuffle-{}", iter % 7);
                    let _guard = l.lock(key);
                    if (iter + t) % 3 == 0 {
                        std::thread::yield_now();
                    }
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(lock.active_key_count(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn async_key_lock_high_churn_and_cancellation_has_no_entry_leaks() {
        let lock = Arc::new(AsyncKeyLock::<String>::with_stripes(4));
        let mut tasks = Vec::new();
        for t in 0..8 {
            let l = Arc::clone(&lock);
            tasks.push(tokio::spawn(async move {
                for iter in 0..400 {
                    let key = format!("partition-{}", iter % 7);
                    let _guard = l.lock(key).await;
                    if (iter + t) % 4 == 0 {
                        tokio::task::yield_now().await;
                    }
                }
            }));
        }
        // Interleave tasks that cancel pending waiters on the same rotating keys.
        for iter in 0..100 {
            let l = Arc::clone(&lock);
            let key = format!("partition-{}", iter % 7);
            let handle = tokio::spawn(async move {
                let _g = l.lock(key).await;
                tokio::task::yield_now().await;
            });
            if iter % 2 == 0 {
                handle.abort();
                let _ = handle.await;
            } else {
                tasks.push(handle);
            }
        }
        for t in tasks {
            t.await.unwrap();
        }
        assert_eq!(lock.active_key_count(), 0);
    }

    #[test]
    fn unified_host_resolution_ipv6_env_custom_hostname_and_master_advertise() {
        static HOST_TEST_GUARD: Lazy<Mutex<()>> = Lazy::new(|| Mutex::new(()));
        let _serial = HOST_TEST_GUARD.lock();

        struct CustomHostReset;
        impl Drop for CustomHostReset {
            fn drop(&mut self) {
                let _ = Utils::set_custom_hostname(None);
            }
        }
        let _reset = CustomHostReset;
        Utils::set_custom_hostname(None).unwrap();

        // 1. CELEBORN_LOCAL_IP with bare IPv6 and bracketed IPv6 produces valid bracketed host
        //    under both prefer_ip=true and prefer_ip=false (when no PTR exists).
        for raw_ipv6 in ["fd00::1", "[fd00::1]"] {
            let raw_owned = raw_ipv6.to_string();
            let conf = CelebornConf::with_env(move |k| match k {
                "CELEBORN_LOCAL_IP" => Some(raw_owned.clone()),
                _ => None,
            });
            assert_eq!(conf.local_host_name(), "[fd00::1]");
            assert_eq!(Utils::local_host_name(&conf), "[fd00::1]");
            assert_eq!(conf.worker_http_host().unwrap(), "[fd00::1]");
            assert_eq!(
                Utils::local_host_name_for_advertise_address(&conf, RpcNameConstants::WORKER_SYS),
                "[fd00::1]"
            );
            assert!(Utils::check_host(&conf.local_host_name()).is_ok());

            // With prefer_ip=false, CELEBORN_LOCAL_IP is still honored and valid under check_host.
            conf.set("celeborn.network.bind.preferIpAddress", "false")
                .unwrap();
            let host_no_prefer_ip = conf.local_host_name();
            assert!(
                Utils::check_host(&host_no_prefer_ip).is_ok(),
                "expected valid host, got {host_no_prefer_ip}"
            );
            assert_eq!(Utils::local_host_name(&conf), host_no_prefer_ip);
            assert_eq!(conf.worker_http_host().unwrap(), host_no_prefer_ip);
        }

        // 2. CELEBORN_LOCAL_IP with a hostname resolves to a concrete IP when prefer_ip=true.
        let conf_hostname_ip = CelebornConf::with_env(|k| match k {
            "CELEBORN_LOCAL_IP" => Some("localhost".to_string()),
            _ => None,
        });
        let resolved_ip = conf_hostname_ip.local_host_name();
        assert!(Utils::check_host(&resolved_ip).is_ok());
        let bare = resolved_ip
            .strip_prefix('[')
            .and_then(|s| s.strip_suffix(']'))
            .unwrap_or(&resolved_ip);
        assert!(
            bare.parse::<IpAddr>().is_ok(),
            "expected resolved IP for CELEBORN_LOCAL_IP=localhost, got {resolved_ip}"
        );
        assert_eq!(conf_hostname_ip.worker_http_host().unwrap(), resolved_ip);

        // 3. CELEBORN_LOCAL_IP with IPv4 is honored when prefer_ip=false (via reverse lookup).
        let conf_v4 = CelebornConf::with_env(|k| match k {
            "CELEBORN_LOCAL_IP" => Some("127.0.0.1".to_string()),
            _ => None,
        });
        assert_eq!(conf_v4.local_host_name(), "127.0.0.1");
        conf_v4
            .set("celeborn.network.bind.preferIpAddress", "false")
            .unwrap();
        let expected_rev = dns_lookup::lookup_addr(&IpAddr::from([127, 0, 0, 1]))
            .ok()
            .filter(|h| !h.is_empty())
            .unwrap_or_else(|| "127.0.0.1".to_string());
        assert_eq!(conf_v4.local_host_name(), expected_rev);
        assert_eq!(conf_v4.worker_http_host().unwrap(), expected_rev);

        // 4. Master advertise address uses celeborn.master.host with <localhost> replacement.
        let conf_master = CelebornConf::with_env(|k| match k {
            "CELEBORN_LOCAL_IP" => Some("10.20.30.40".to_string()),
            _ => None,
        });
        // Default celeborn.master.host is "<localhost>" -> replaced with advertise host.
        assert_eq!(
            Utils::local_host_name_for_advertise_address(
                &conf_master,
                RpcNameConstants::MASTER_SYS
            ),
            "10.20.30.40"
        );
        assert_eq!(
            Utils::local_host_name_for_advertise_address(
                &conf_master,
                RpcNameConstants::MASTER_INTERNAL_SYS
            ),
            "10.20.30.40"
        );
        // Template with <localhost> gets substituted.
        conf_master
            .set("celeborn.master.host", "master-<localhost>")
            .unwrap();
        assert_eq!(
            Utils::local_host_name_for_advertise_address(
                &conf_master,
                RpcNameConstants::MASTER_SYS
            ),
            "master-10.20.30.40"
        );
        // Explicit master host is returned verbatim.
        conf_master
            .set("celeborn.master.host", "master-node-0.prod")
            .unwrap();
        assert_eq!(
            Utils::local_host_name_for_advertise_address(
                &conf_master,
                RpcNameConstants::MASTER_SYS
            ),
            "master-node-0.prod"
        );
        assert_eq!(
            Utils::local_host_name_for_advertise_address(
                &conf_master,
                RpcNameConstants::MASTER_INTERNAL_SYS
            ),
            "master-node-0.prod"
        );
        // Worker env still uses advertise host, not celeborn.master.host.
        assert_eq!(
            Utils::local_host_name_for_advertise_address(
                &conf_master,
                RpcNameConstants::WORKER_SYS
            ),
            "10.20.30.40"
        );

        // 5. Default (no overrides) resolution agrees across CelebornConf and Utils.
        let default_conf = CelebornConf::new();
        assert_eq!(default_conf.local_host_name(), Utils::get_host_name(true));
        assert_eq!(
            default_conf.worker_http_host().unwrap(),
            Utils::get_host_name(true)
        );
        assert_eq!(
            Utils::local_host_name(&default_conf),
            Utils::get_host_name(true)
        );
        assert_eq!(
            Utils::local_host_name_for_advertise_address(
                &default_conf,
                RpcNameConstants::WORKER_SYS
            ),
            Utils::get_host_name(true)
        );
        default_conf
            .set("celeborn.network.bind.preferIpAddress", "false")
            .unwrap();
        assert_eq!(default_conf.local_host_name(), Utils::get_host_name(false));
        assert_eq!(
            default_conf.worker_http_host().unwrap(),
            Utils::get_host_name(false)
        );

        // 6. Utils::set_custom_hostname is honored by both Utils and CelebornConf (including worker_http_host).
        Utils::set_custom_hostname(Some("custom-worker.local".to_string())).unwrap();
        let conf_plain = CelebornConf::new();
        assert_eq!(Utils::get_host_name(true), "custom-worker.local");
        assert_eq!(Utils::get_host_name(false), "custom-worker.local");
        assert_eq!(conf_plain.local_host_name(), "custom-worker.local");
        assert_eq!(conf_plain.advertise_host_name(), "custom-worker.local");
        assert_eq!(
            conf_plain.worker_http_host().unwrap(),
            "custom-worker.local"
        );
        assert_eq!(conf_plain.master_host().unwrap(), "custom-worker.local");
        assert_eq!(Utils::local_host_name(&conf_plain), "custom-worker.local");
        assert_eq!(
            Utils::local_host_name_for_advertise_address(&conf_plain, RpcNameConstants::WORKER_SYS),
            "custom-worker.local"
        );
        assert_eq!(
            Utils::local_host_name_for_advertise_address(&conf_plain, RpcNameConstants::MASTER_SYS),
            "custom-worker.local"
        );
    }
}
