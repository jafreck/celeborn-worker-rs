//! Core Celeborn 0.7.0 protocol enums, constants, and metadata domain models.
//!
//! Mirrors `org.apache.celeborn.common.protocol.*`, `org.apache.celeborn.common.meta.*`,
//! `org.apache.celeborn.common.identity.UserIdentifier`, `org.apache.celeborn.common.quota.*`,
//! `org.apache.celeborn.common.tags.WorkerTagsMeta`, and `CelebornExitKind`.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::hash::{Hash, Hasher};
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Mutex, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use roaring::RoaringBitmap;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tracing::{error, warn};

use crate::proto::pb::{pb_partition_location, pb_worker_status, PbStorageInfo, WorkerEventType};

/// Default Hadoop-compatible network topology rack for workers.
pub const DEFAULT_NETWORK_LOCATION: &str = "/default-rack";

/// Errors returned when validating or converting Celeborn domain types.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum DomainError {
    /// Numeric status code is outside `[0, 256)` or does not map to a known [`StatusCode`].
    #[error("unknown status code: {0}")]
    UnknownStatusCode(i32),

    /// Numeric value does not map to a known [`DiskStatus`].
    #[error("unknown disk status: {0}")]
    UnknownDiskStatus(i32),

    /// Numeric value does not map to a known [`StorageType`].
    #[error("unknown storage type: {0}")]
    UnknownStorageType(i32),

    /// String does not map to a known [`StorageType`].
    #[error("unknown storage type name: {0}")]
    UnknownStorageTypeName(String),

    /// Numeric value does not map to a known [`PartitionType`].
    #[error("unknown partition type: {0}")]
    UnknownPartitionType(i32),

    /// Numeric value does not map to a known [`PartitionSplitMode`].
    #[error("unknown partition split mode: {0}")]
    UnknownPartitionSplitMode(i32),

    /// Numeric value does not map to a known [`PartitionMode`].
    #[error("unknown partition mode: {0}")]
    UnknownPartitionMode(u8),

    /// String does not map to a known [`CompressionCodec`].
    #[error("unknown compression codec: {0}")]
    UnknownCompressionCodec(String),

    /// Numeric value does not map to a known [`CelebornExitKind`].
    #[error("unknown exit kind: {0}")]
    UnknownExitKind(i32),

    /// Numeric value does not map to a known `PbWorkerStatus.State`.
    #[error("unknown worker status state: {0}")]
    UnknownWorkerState(i32),

    /// Numeric value does not map to a known `WorkerEventType`.
    #[error("unknown worker event type: {0}")]
    UnknownWorkerEventType(i32),

    /// `UserIdentifier` string or component failed validation.
    #[error("invalid user identifier: {0}")]
    InvalidUserIdentifier(String),

    /// `WorkerInfo` unique ID could not be parsed.
    #[error("invalid worker unique id: {0}")]
    InvalidWorkerUniqueId(String),

    /// Shuffle key could not be split into `(application_id, shuffle_id)`.
    #[error("invalid shuffle key: {0}")]
    InvalidShuffleKey(String),

    /// Partition unique ID could not be split into `(partition_id, epoch)`.
    #[error("invalid partition unique id: {0}")]
    InvalidPartitionUniqueId(String),
}

// ---------------------------------------------------------------------------
// Formatting & key-parsing helpers (matching Celeborn Utils)
// ---------------------------------------------------------------------------

/// Formats a shuffle key as `<application_id>-<shuffle_id>`.
#[inline]
pub fn make_shuffle_key(application_id: &str, shuffle_id: i32) -> String {
    format!("{application_id}-{shuffle_id}")
}

/// Splits a shuffle key `<application_id>-<shuffle_id>` on the last `-`.
///
/// Mirrors `Utils.splitShuffleKey`: `application_id` may itself contain `-`
/// (e.g. `application_1700000000_0001-12`).
pub fn split_shuffle_key(shuffle_key: &str) -> Result<(&str, i32), DomainError> {
    let idx = shuffle_key
        .rfind('-')
        .ok_or_else(|| DomainError::InvalidShuffleKey(shuffle_key.to_string()))?;
    let app_id = &shuffle_key[..idx];
    let shuffle_id = shuffle_key[idx + 1..]
        .parse::<i32>()
        .map_err(|_| DomainError::InvalidShuffleKey(shuffle_key.to_string()))?;
    Ok((app_id, shuffle_id))
}

/// Parses a colon-separated `host:p1:p2:...:pN` string into `[host, p1, ..., pN]`.
///
/// Mirrors `Utils.parseColonSeparatedHostPorts`, preserving colons inside IPv6 hostnames.
pub fn parse_colon_separated_host_ports(
    id: &str,
    ports_num: usize,
) -> Result<Vec<&str>, DomainError> {
    let parts: Vec<&str> = id.split(':').collect();
    if parts.len() <= ports_num {
        return Err(DomainError::InvalidWorkerUniqueId(id.to_string()));
    }
    let host_end_parts = parts.len() - ports_num;
    // Reconstruct the exact slice for the host portion from `id` without allocating.
    let mut host_byte_len = 0usize;
    for (i, part) in parts.iter().take(host_end_parts).enumerate() {
        if i > 0 {
            host_byte_len += 1; // ':'
        }
        host_byte_len += part.len();
    }
    let mut result = Vec::with_capacity(ports_num + 1);
    result.push(&id[..host_byte_len]);
    result.extend_from_slice(&parts[host_end_parts..]);
    Ok(result)
}

/// Converts a byte count to a human-readable IEC string (e.g. `"4.0 MiB"`),
/// matching `org.apache.celeborn.common.util.Utils.bytesToString`.
pub fn bytes_to_string(size: i64) -> String {
    const SI_BYTE_SIZES: [i64; 7] = [
        1_i64 << 60,
        1_i64 << 50,
        1_i64 << 40,
        1_i64 << 30,
        1_i64 << 20,
        1_i64 << 10,
        1,
    ];
    const SI_BYTE_SUFFIXES: [&str; 7] = ["EiB", "PiB", "TiB", "GiB", "MiB", "KiB", "B"];

    let mut i = 0;
    while i < SI_BYTE_SIZES.len() - 1 && size < 2 * SI_BYTE_SIZES[i] {
        i += 1;
    }
    format!(
        "{:.1} {}",
        size as f64 / SI_BYTE_SIZES[i] as f64,
        SI_BYTE_SUFFIXES[i]
    )
}

/// Converts a duration in nanoseconds to a human-readable string,
/// matching `org.apache.celeborn.common.util.Utils.nanoDurationToString`.
pub fn nano_duration_to_string(ns: i64) -> String {
    const MS: i64 = 1_000 * 1_000;
    const SECOND: i64 = 1_000 * MS;
    const MINUTE: i64 = 60 * SECOND;
    const HOUR: i64 = 60 * MINUTE;

    if ns < MS {
        format!("{ns} ns")
    } else if ns < SECOND {
        format!("{:.1} ms", ns as f32 / MS as f32)
    } else if ns < MINUTE {
        format!("{:.1} s", ns as f32 / SECOND as f32)
    } else if ns < HOUR {
        format!("{:.1} m", ns as f32 / MINUTE as f32)
    } else {
        format!("{:.2} h", ns as f32 / HOUR as f32)
    }
}

#[inline]
fn current_time_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

// ---------------------------------------------------------------------------
// StatusCode
// ---------------------------------------------------------------------------

/// Wire status codes exchanged across Celeborn control and data plane RPCs.
///
/// Discriminants match `org.apache.celeborn.common.protocol.message.StatusCode` (0.7.0)
/// byte-for-byte.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
#[repr(u8)]
pub enum StatusCode {
    // 1/0 Status
    Success = 0,
    PartialSuccess = 1,
    RequestFailed = 2,

    // Specific Status
    ShuffleAlreadyRegistered = 3,
    ShuffleUnregistered = 4,
    ReserveSlotsFailed = 5,
    SlotNotAvailable = 6,
    WorkerNotFound = 7,
    PartitionNotFound = 8,
    ReplicaPartitionNotFound = 9,
    DeleteFilesFailed = 10,
    PartitionExists = 11,
    ReviveFailed = 12,
    ReplicateDataFailed = 13,
    NumMapperZero = 14,
    MapEnded = 15,
    StageEnded = 16,

    // Push data fail causes
    PushDataFailNonCriticalCausePrimary = 17,
    PushDataWriteFailReplica = 18,
    PushDataWriteFailPrimary = 19,
    PushDataFailPartitionNotFound = 20,

    HardSplit = 21,
    SoftSplit = 22,

    StageEndTimeout = 23,
    ShuffleDataLost = 24,
    WorkerShutdown = 25,
    NoAvailableWorkingDir = 26,
    WorkerExcluded = 27,
    WorkerUnknown = 28,

    CommitFileException = 29,

    // Rate limit / congestion statuses
    PushDataSuccessPrimaryCongested = 30,
    PushDataSuccessReplicaCongested = 31,

    PushDataHandshakeFailReplica = 32,
    PushDataHandshakeFailPrimary = 33,
    RegionStartFailReplica = 34,
    RegionStartFailPrimary = 35,
    RegionFinishFailReplica = 36,
    RegionFinishFailPrimary = 37,

    PushDataCreateConnectionFailPrimary = 38,
    PushDataCreateConnectionFailReplica = 39,
    PushDataConnectionExceptionPrimary = 40,
    PushDataConnectionExceptionReplica = 41,
    PushDataTimeoutPrimary = 42,
    PushDataTimeoutReplica = 43,
    PushDataPrimaryWorkerExcluded = 44,
    PushDataReplicaWorkerExcluded = 45,

    FetchDataTimeout = 46,
    ReviveInitialized = 47,
    DestroySlotsMockFailure = 48,
    CommitFilesMockFailure = 49,
    PushDataFailNonCriticalCauseReplica = 50,
    OpenStreamFailed = 51,
    SegmentStartFailReplica = 52,
    SegmentStartFailPrimary = 53,
    NoSplit = 54,
    WorkerUnresponsive = 55,
    ReadReducerPartitionEndFailed = 56,
}

impl StatusCode {
    /// Returns the single-byte wire code.
    #[inline]
    pub const fn value(self) -> u8 {
        self as u8
    }

    /// Returns the protobuf `int32` wire code.
    #[inline]
    pub const fn as_i32(self) -> i32 {
        self as i32
    }

    /// Resolves a `StatusCode` from its `u8` wire discriminant.
    pub const fn from_u8(value: u8) -> Option<Self> {
        match value {
            0 => Some(Self::Success),
            1 => Some(Self::PartialSuccess),
            2 => Some(Self::RequestFailed),
            3 => Some(Self::ShuffleAlreadyRegistered),
            4 => Some(Self::ShuffleUnregistered),
            5 => Some(Self::ReserveSlotsFailed),
            6 => Some(Self::SlotNotAvailable),
            7 => Some(Self::WorkerNotFound),
            8 => Some(Self::PartitionNotFound),
            9 => Some(Self::ReplicaPartitionNotFound),
            10 => Some(Self::DeleteFilesFailed),
            11 => Some(Self::PartitionExists),
            12 => Some(Self::ReviveFailed),
            13 => Some(Self::ReplicateDataFailed),
            14 => Some(Self::NumMapperZero),
            15 => Some(Self::MapEnded),
            16 => Some(Self::StageEnded),
            17 => Some(Self::PushDataFailNonCriticalCausePrimary),
            18 => Some(Self::PushDataWriteFailReplica),
            19 => Some(Self::PushDataWriteFailPrimary),
            20 => Some(Self::PushDataFailPartitionNotFound),
            21 => Some(Self::HardSplit),
            22 => Some(Self::SoftSplit),
            23 => Some(Self::StageEndTimeout),
            24 => Some(Self::ShuffleDataLost),
            25 => Some(Self::WorkerShutdown),
            26 => Some(Self::NoAvailableWorkingDir),
            27 => Some(Self::WorkerExcluded),
            28 => Some(Self::WorkerUnknown),
            29 => Some(Self::CommitFileException),
            30 => Some(Self::PushDataSuccessPrimaryCongested),
            31 => Some(Self::PushDataSuccessReplicaCongested),
            32 => Some(Self::PushDataHandshakeFailReplica),
            33 => Some(Self::PushDataHandshakeFailPrimary),
            34 => Some(Self::RegionStartFailReplica),
            35 => Some(Self::RegionStartFailPrimary),
            36 => Some(Self::RegionFinishFailReplica),
            37 => Some(Self::RegionFinishFailPrimary),
            38 => Some(Self::PushDataCreateConnectionFailPrimary),
            39 => Some(Self::PushDataCreateConnectionFailReplica),
            40 => Some(Self::PushDataConnectionExceptionPrimary),
            41 => Some(Self::PushDataConnectionExceptionReplica),
            42 => Some(Self::PushDataTimeoutPrimary),
            43 => Some(Self::PushDataTimeoutReplica),
            44 => Some(Self::PushDataPrimaryWorkerExcluded),
            45 => Some(Self::PushDataReplicaWorkerExcluded),
            46 => Some(Self::FetchDataTimeout),
            47 => Some(Self::ReviveInitialized),
            48 => Some(Self::DestroySlotsMockFailure),
            49 => Some(Self::CommitFilesMockFailure),
            50 => Some(Self::PushDataFailNonCriticalCauseReplica),
            51 => Some(Self::OpenStreamFailed),
            52 => Some(Self::SegmentStartFailReplica),
            53 => Some(Self::SegmentStartFailPrimary),
            54 => Some(Self::NoSplit),
            55 => Some(Self::WorkerUnresponsive),
            56 => Some(Self::ReadReducerPartitionEndFailed),
            _ => None,
        }
    }

    /// Resolves a `StatusCode` from an `i32` wire value, validating `0 <= value < 256`.
    pub fn from_i32(value: i32) -> Result<Self, DomainError> {
        if !(0..256).contains(&value) {
            return Err(DomainError::UnknownStatusCode(value));
        }
        Self::from_u8(value as u8).ok_or(DomainError::UnknownStatusCode(value))
    }

    /// Returns the exact Java enum constant name (e.g. `"HARD_SPLIT"`).
    pub const fn name(self) -> &'static str {
        match self {
            Self::Success => "SUCCESS",
            Self::PartialSuccess => "PARTIAL_SUCCESS",
            Self::RequestFailed => "REQUEST_FAILED",
            Self::ShuffleAlreadyRegistered => "SHUFFLE_ALREADY_REGISTERED",
            Self::ShuffleUnregistered => "SHUFFLE_UNREGISTERED",
            Self::ReserveSlotsFailed => "RESERVE_SLOTS_FAILED",
            Self::SlotNotAvailable => "SLOT_NOT_AVAILABLE",
            Self::WorkerNotFound => "WORKER_NOT_FOUND",
            Self::PartitionNotFound => "PARTITION_NOT_FOUND",
            Self::ReplicaPartitionNotFound => "REPLICA_PARTITION_NOT_FOUND",
            Self::DeleteFilesFailed => "DELETE_FILES_FAILED",
            Self::PartitionExists => "PARTITION_EXISTS",
            Self::ReviveFailed => "REVIVE_FAILED",
            Self::ReplicateDataFailed => "REPLICATE_DATA_FAILED",
            Self::NumMapperZero => "NUM_MAPPER_ZERO",
            Self::MapEnded => "MAP_ENDED",
            Self::StageEnded => "STAGE_ENDED",
            Self::PushDataFailNonCriticalCausePrimary => {
                "PUSH_DATA_FAIL_NON_CRITICAL_CAUSE_PRIMARY"
            }
            Self::PushDataWriteFailReplica => "PUSH_DATA_WRITE_FAIL_REPLICA",
            Self::PushDataWriteFailPrimary => "PUSH_DATA_WRITE_FAIL_PRIMARY",
            Self::PushDataFailPartitionNotFound => "PUSH_DATA_FAIL_PARTITION_NOT_FOUND",
            Self::HardSplit => "HARD_SPLIT",
            Self::SoftSplit => "SOFT_SPLIT",
            Self::StageEndTimeout => "STAGE_END_TIMEOUT",
            Self::ShuffleDataLost => "SHUFFLE_DATA_LOST",
            Self::WorkerShutdown => "WORKER_SHUTDOWN",
            Self::NoAvailableWorkingDir => "NO_AVAILABLE_WORKING_DIR",
            Self::WorkerExcluded => "WORKER_EXCLUDED",
            Self::WorkerUnknown => "WORKER_UNKNOWN",
            Self::CommitFileException => "COMMIT_FILE_EXCEPTION",
            Self::PushDataSuccessPrimaryCongested => "PUSH_DATA_SUCCESS_PRIMARY_CONGESTED",
            Self::PushDataSuccessReplicaCongested => "PUSH_DATA_SUCCESS_REPLICA_CONGESTED",
            Self::PushDataHandshakeFailReplica => "PUSH_DATA_HANDSHAKE_FAIL_REPLICA",
            Self::PushDataHandshakeFailPrimary => "PUSH_DATA_HANDSHAKE_FAIL_PRIMARY",
            Self::RegionStartFailReplica => "REGION_START_FAIL_REPLICA",
            Self::RegionStartFailPrimary => "REGION_START_FAIL_PRIMARY",
            Self::RegionFinishFailReplica => "REGION_FINISH_FAIL_REPLICA",
            Self::RegionFinishFailPrimary => "REGION_FINISH_FAIL_PRIMARY",
            Self::PushDataCreateConnectionFailPrimary => "PUSH_DATA_CREATE_CONNECTION_FAIL_PRIMARY",
            Self::PushDataCreateConnectionFailReplica => "PUSH_DATA_CREATE_CONNECTION_FAIL_REPLICA",
            Self::PushDataConnectionExceptionPrimary => "PUSH_DATA_CONNECTION_EXCEPTION_PRIMARY",
            Self::PushDataConnectionExceptionReplica => "PUSH_DATA_CONNECTION_EXCEPTION_REPLICA",
            Self::PushDataTimeoutPrimary => "PUSH_DATA_TIMEOUT_PRIMARY",
            Self::PushDataTimeoutReplica => "PUSH_DATA_TIMEOUT_REPLICA",
            Self::PushDataPrimaryWorkerExcluded => "PUSH_DATA_PRIMARY_WORKER_EXCLUDED",
            Self::PushDataReplicaWorkerExcluded => "PUSH_DATA_REPLICA_WORKER_EXCLUDED",
            Self::FetchDataTimeout => "FETCH_DATA_TIMEOUT",
            Self::ReviveInitialized => "REVIVE_INITIALIZED",
            Self::DestroySlotsMockFailure => "DESTROY_SLOTS_MOCK_FAILURE",
            Self::CommitFilesMockFailure => "COMMIT_FILES_MOCK_FAILURE",
            Self::PushDataFailNonCriticalCauseReplica => {
                "PUSH_DATA_FAIL_NON_CRITICAL_CAUSE_REPLICA"
            }
            Self::OpenStreamFailed => "OPEN_STREAM_FAILED",
            Self::SegmentStartFailReplica => "SEGMENT_START_FAIL_REPLICA",
            Self::SegmentStartFailPrimary => "SEGMENT_START_FAIL_PRIMARY",
            Self::NoSplit => "NO_SPLIT",
            Self::WorkerUnresponsive => "WORKER_UNRESPONSIVE",
            Self::ReadReducerPartitionEndFailed => "READ_REDUCER_PARTITION_END_FAILED",
        }
    }
}

impl From<StatusCode> for u8 {
    #[inline]
    fn from(code: StatusCode) -> Self {
        code.value()
    }
}

impl From<StatusCode> for i32 {
    #[inline]
    fn from(code: StatusCode) -> Self {
        code.as_i32()
    }
}

impl TryFrom<u8> for StatusCode {
    type Error = DomainError;

    #[inline]
    fn try_from(value: u8) -> Result<Self, Self::Error> {
        Self::from_u8(value).ok_or(DomainError::UnknownStatusCode(i32::from(value)))
    }
}

impl TryFrom<i32> for StatusCode {
    type Error = DomainError;

    #[inline]
    fn try_from(value: i32) -> Result<Self, Self::Error> {
        Self::from_i32(value)
    }
}

impl fmt::Display for StatusCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

// ---------------------------------------------------------------------------
// PartitionType
// ---------------------------------------------------------------------------

/// Shuffle partition type (`REDUCE = 0`, `MAP = 1`).
///
/// Mirrors `org.apache.celeborn.common.protocol.PartitionType`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
#[repr(i32)]
pub enum PartitionType {
    #[default]
    Reduce = 0,
    Map = 1,
}

impl PartitionType {
    /// Returns the wire `int32` discriminant.
    #[inline]
    pub const fn value(self) -> i32 {
        self as i32
    }

    /// Parses strictly from an `i32`.
    pub const fn from_i32(value: i32) -> Result<Self, DomainError> {
        match value {
            0 => Ok(Self::Reduce),
            1 => Ok(Self::Map),
            other => Err(DomainError::UnknownPartitionType(other)),
        }
    }

    /// Mirrors `Utils.toPartitionType`: falls back to `Reduce` with a warning on unknown values.
    pub fn from_i32_or_default(value: i32) -> Self {
        match Self::from_i32(value) {
            Ok(pt) => pt,
            Err(_) => {
                warn!("invalid partitionType {value}, fallback to ReducePartition");
                Self::Reduce
            }
        }
    }

    /// Returns the Java enum name (`"REDUCE"` or `"MAP"`).
    #[inline]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Reduce => "REDUCE",
            Self::Map => "MAP",
        }
    }
}

impl From<PartitionType> for i32 {
    #[inline]
    fn from(pt: PartitionType) -> Self {
        pt.value()
    }
}

impl TryFrom<i32> for PartitionType {
    type Error = DomainError;

    #[inline]
    fn try_from(value: i32) -> Result<Self, Self::Error> {
        Self::from_i32(value)
    }
}

impl FromStr for PartitionType {
    type Err = DomainError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if s.eq_ignore_ascii_case("REDUCE") {
            Ok(Self::Reduce)
        } else if s.eq_ignore_ascii_case("MAP") {
            Ok(Self::Map)
        } else {
            Err(DomainError::UnknownPartitionType(-1))
        }
    }
}

impl fmt::Display for PartitionType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

// ---------------------------------------------------------------------------
// PartitionSplitMode
// ---------------------------------------------------------------------------

/// Partition split mode (`SOFT = 0`, `HARD = 1`).
///
/// Mirrors `org.apache.celeborn.common.protocol.PartitionSplitMode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
#[repr(u8)]
pub enum PartitionSplitMode {
    /// Partition accepts pushes until the split request completes.
    #[default]
    Soft = 0,
    /// Partition stops accepting pushes once it hits the split threshold.
    Hard = 1,
}

impl PartitionSplitMode {
    /// Returns the wire `u8` discriminant.
    #[inline]
    pub const fn value(self) -> u8 {
        self as u8
    }

    /// Returns the wire `i32` discriminant.
    #[inline]
    pub const fn as_i32(self) -> i32 {
        self as i32
    }

    /// Parses strictly from a `u8`.
    pub const fn from_u8(value: u8) -> Option<Self> {
        match value {
            0 => Some(Self::Soft),
            1 => Some(Self::Hard),
            _ => None,
        }
    }

    /// Parses strictly from an `i32`.
    pub const fn from_i32(value: i32) -> Result<Self, DomainError> {
        match value {
            0 => Ok(Self::Soft),
            1 => Ok(Self::Hard),
            other => Err(DomainError::UnknownPartitionSplitMode(other)),
        }
    }

    /// Mirrors `Utils.toShuffleSplitMode`: falls back to `Soft` with a warning on unknown values.
    pub fn from_i32_or_default(value: i32) -> Self {
        match Self::from_i32(value) {
            Ok(mode) => mode,
            Err(_) => {
                warn!("invalid shuffle mode {value}, fallback to soft");
                Self::Soft
            }
        }
    }

    /// Returns the Java enum name (`"SOFT"` or `"HARD"`).
    #[inline]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Soft => "SOFT",
            Self::Hard => "HARD",
        }
    }
}

impl From<PartitionSplitMode> for u8 {
    #[inline]
    fn from(mode: PartitionSplitMode) -> Self {
        mode.value()
    }
}

impl From<PartitionSplitMode> for i32 {
    #[inline]
    fn from(mode: PartitionSplitMode) -> Self {
        mode.as_i32()
    }
}

impl TryFrom<u8> for PartitionSplitMode {
    type Error = DomainError;

    #[inline]
    fn try_from(value: u8) -> Result<Self, Self::Error> {
        Self::from_u8(value).ok_or(DomainError::UnknownPartitionSplitMode(i32::from(value)))
    }
}

impl TryFrom<i32> for PartitionSplitMode {
    type Error = DomainError;

    #[inline]
    fn try_from(value: i32) -> Result<Self, Self::Error> {
        Self::from_i32(value)
    }
}

impl FromStr for PartitionSplitMode {
    type Err = DomainError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if s.eq_ignore_ascii_case("SOFT") {
            Ok(Self::Soft)
        } else if s.eq_ignore_ascii_case("HARD") {
            Ok(Self::Hard)
        } else {
            Err(DomainError::UnknownPartitionSplitMode(-1))
        }
    }
}

impl fmt::Display for PartitionSplitMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ShuffleSplitMode{{value={}}}", self.name())
    }
}

// ---------------------------------------------------------------------------
// CompressionCodec
// ---------------------------------------------------------------------------

/// Shuffle compression codec (`LZ4`, `ZSTD`, `NONE`).
///
/// Mirrors `org.apache.celeborn.common.protocol.CompressionCodec`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum CompressionCodec {
    #[default]
    Lz4,
    Zstd,
    None,
}

impl CompressionCodec {
    /// Returns the Java enum name (`"LZ4"`, `"ZSTD"`, or `"NONE"`).
    #[inline]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Lz4 => "LZ4",
            Self::Zstd => "ZSTD",
            Self::None => "NONE",
        }
    }
}

impl FromStr for CompressionCodec {
    type Err = DomainError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if s.eq_ignore_ascii_case("LZ4") {
            Ok(Self::Lz4)
        } else if s.eq_ignore_ascii_case("ZSTD") {
            Ok(Self::Zstd)
        } else if s.eq_ignore_ascii_case("NONE") {
            Ok(Self::None)
        } else {
            Err(DomainError::UnknownCompressionCodec(s.to_string()))
        }
    }
}

impl fmt::Display for CompressionCodec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

// ---------------------------------------------------------------------------
// StorageType & StorageInfo
// ---------------------------------------------------------------------------

/// Storage tier type with wire numeric code, DFS classification, and bitmask.
///
/// Mirrors `org.apache.celeborn.common.protocol.StorageInfo.Type`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
#[repr(i32)]
pub enum StorageType {
    #[default]
    Memory = 0,
    Hdd = 1,
    Ssd = 2,
    Hdfs = 3,
    Oss = 4,
    S3 = 5,
}

impl StorageType {
    /// All valid storage types in discriminant order.
    pub const ALL: [StorageType; 6] = [
        Self::Memory,
        Self::Hdd,
        Self::Ssd,
        Self::Hdfs,
        Self::Oss,
        Self::S3,
    ];

    /// Returns the protobuf `int32` discriminant.
    #[inline]
    pub const fn value(self) -> i32 {
        self as i32
    }

    /// Returns `true` for distributed/remote storage backends (`HDFS`, `OSS`, `S3`).
    #[inline]
    pub const fn is_dfs(self) -> bool {
        matches!(self, Self::Hdfs | Self::Oss | Self::S3)
    }

    /// Returns `true` for local disk tiers (`HDD`, `SSD`).
    #[inline]
    pub const fn is_local_disk(self) -> bool {
        matches!(self, Self::Hdd | Self::Ssd)
    }

    /// Returns the bitmask associated with this storage type.
    #[inline]
    pub const fn mask(self) -> i32 {
        match self {
            Self::Memory => StorageInfo::MEMORY_MASK,
            Self::Hdd | Self::Ssd => StorageInfo::LOCAL_DISK_MASK,
            Self::Hdfs => StorageInfo::HDFS_MASK,
            Self::Oss => StorageInfo::OSS_MASK,
            Self::S3 => StorageInfo::S3_MASK,
        }
    }

    /// Returns the canonical Java enum name (e.g. `"SSD"`, `"HDFS"`, `"S3"`).
    #[inline]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Memory => "MEMORY",
            Self::Hdd => "HDD",
            Self::Ssd => "SSD",
            Self::Hdfs => "HDFS",
            Self::Oss => "OSS",
            Self::S3 => "S3",
        }
    }

    /// Parses strictly from the wire `int32` discriminant.
    pub const fn from_i32(value: i32) -> Result<Self, DomainError> {
        match value {
            0 => Ok(Self::Memory),
            1 => Ok(Self::Hdd),
            2 => Ok(Self::Ssd),
            3 => Ok(Self::Hdfs),
            4 => Ok(Self::Oss),
            5 => Ok(Self::S3),
            other => Err(DomainError::UnknownStorageType(other)),
        }
    }

    /// Parses from exact canonical name (matching Java `StorageInfo.fromStrToType`).
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "MEMORY" => Some(Self::Memory),
            "HDD" => Some(Self::Hdd),
            "SSD" => Some(Self::Ssd),
            "HDFS" => Some(Self::Hdfs),
            "OSS" => Some(Self::Oss),
            "S3" => Some(Self::S3),
            _ => None,
        }
    }

    /// Returns `true` if `type_str` is an exact valid `StorageType` name.
    #[inline]
    pub fn validate(type_str: &str) -> bool {
        Self::from_name(type_str).is_some()
    }
}

impl From<StorageType> for i32 {
    #[inline]
    fn from(st: StorageType) -> Self {
        st.value()
    }
}

impl TryFrom<i32> for StorageType {
    type Error = DomainError;

    #[inline]
    fn try_from(value: i32) -> Result<Self, Self::Error> {
        Self::from_i32(value)
    }
}

impl FromStr for StorageType {
    type Err = DomainError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::from_name(s).ok_or_else(|| DomainError::UnknownStorageTypeName(s.to_string()))
    }
}

impl fmt::Display for StorageType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// Partition storage tier hint, mount point, committed file path, and availability bitmask.
///
/// Mirrors `org.apache.celeborn.common.protocol.StorageInfo`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct StorageInfo {
    /// Storage tier (defaults to [`StorageType::Memory`]).
    pub storage_type: StorageType,
    /// Mount point (empty string for memory or remote tiers without local mount).
    pub mount_point: String,
    /// `true` once the partition file has been committed.
    pub final_result: bool,
    /// Committed file path (empty when uncommitted or unspecified).
    pub file_path: String,
    /// Bitmask of available storage types (`0` means all types available).
    pub available_storage_types: i32,
    /// Committed file size in bytes.
    pub file_size: i64,
    /// Chunk boundary offsets for reduce partitions.
    pub chunk_offsets: Vec<i64>,
}

impl StorageInfo {
    pub const MEMORY_MASK: i32 = 0b1;
    pub const LOCAL_DISK_MASK: i32 = 0b10;
    pub const HDFS_MASK: i32 = 0b100;
    pub const OSS_MASK: i32 = 0b1000;
    pub const S3_MASK: i32 = 0b10000;
    pub const ALL_TYPES_AVAILABLE_MASK: i32 = 0;

    /// Creates a `StorageInfo` with explicit `storage_type`, `final_result`, and `file_path`.
    pub fn with_type_and_path(
        storage_type: StorageType,
        final_result: bool,
        file_path: impl Into<String>,
    ) -> Self {
        Self {
            storage_type,
            mount_point: String::new(),
            final_result,
            file_path: file_path.into(),
            available_storage_types: Self::ALL_TYPES_AVAILABLE_MASK,
            file_size: 0,
            chunk_offsets: Vec::new(),
        }
    }

    /// Creates a `StorageInfo` with `mount_point`, `storage_type`, and `available_storage_types`.
    pub fn with_mount_point(
        mount_point: impl Into<String>,
        storage_type: StorageType,
        available_storage_types: i32,
    ) -> Self {
        Self {
            storage_type,
            mount_point: mount_point.into(),
            final_result: false,
            file_path: String::new(),
            available_storage_types,
            file_size: 0,
            chunk_offsets: Vec::new(),
        }
    }

    /// Creates a fully populated `StorageInfo`.
    pub fn new(
        storage_type: StorageType,
        mount_point: impl Into<String>,
        final_result: bool,
        file_path: impl Into<String>,
        available_storage_types: i32,
        file_size: i64,
        chunk_offsets: Vec<i64>,
    ) -> Self {
        Self {
            storage_type,
            mount_point: mount_point.into(),
            final_result,
            file_path: file_path.into(),
            available_storage_types,
            file_size,
            chunk_offsets,
        }
    }

    /// Returns `Some(&str)` if `file_path` is non-empty, otherwise `None`.
    #[inline]
    pub fn file_path_opt(&self) -> Option<&str> {
        if self.file_path.is_empty() {
            None
        } else {
            Some(&self.file_path)
        }
    }

    #[inline]
    pub const fn memory_available_mask(available_storage_types: i32) -> bool {
        available_storage_types == Self::ALL_TYPES_AVAILABLE_MASK
            || (available_storage_types & Self::MEMORY_MASK) > 0
    }

    #[inline]
    pub const fn is_memory_available(&self) -> bool {
        Self::memory_available_mask(self.available_storage_types)
    }

    #[inline]
    pub const fn local_disk_available_mask(available_storage_types: i32) -> bool {
        available_storage_types == Self::ALL_TYPES_AVAILABLE_MASK
            || (available_storage_types & Self::LOCAL_DISK_MASK) > 0
    }

    #[inline]
    pub const fn is_local_disk_available(&self) -> bool {
        Self::local_disk_available_mask(self.available_storage_types)
    }

    #[inline]
    pub const fn hdfs_available_mask(available_storage_types: i32) -> bool {
        available_storage_types == Self::ALL_TYPES_AVAILABLE_MASK
            || (available_storage_types & Self::HDFS_MASK) > 0
    }

    #[inline]
    pub const fn is_hdfs_available(&self) -> bool {
        Self::hdfs_available_mask(self.available_storage_types)
    }

    #[inline]
    pub const fn hdfs_only_mask(available_storage_types: i32) -> bool {
        available_storage_types == Self::HDFS_MASK
    }

    #[inline]
    pub const fn s3_only_mask(available_storage_types: i32) -> bool {
        available_storage_types == Self::S3_MASK
    }

    #[inline]
    pub const fn oss_only_mask(available_storage_types: i32) -> bool {
        available_storage_types == Self::OSS_MASK
    }

    #[inline]
    pub const fn oss_available_mask(available_storage_types: i32) -> bool {
        available_storage_types == Self::ALL_TYPES_AVAILABLE_MASK
            || (available_storage_types & Self::OSS_MASK) > 0
    }

    #[inline]
    pub const fn is_oss_available(&self) -> bool {
        Self::oss_available_mask(self.available_storage_types)
    }

    #[inline]
    pub const fn s3_available_mask(available_storage_types: i32) -> bool {
        available_storage_types == Self::ALL_TYPES_AVAILABLE_MASK
            || (available_storage_types & Self::S3_MASK) > 0
    }

    #[inline]
    pub const fn is_s3_available(&self) -> bool {
        Self::s3_available_mask(self.available_storage_types)
    }

    #[inline]
    pub const fn is_available(storage_type: StorageType, available_storage_types: i32) -> bool {
        available_storage_types == Self::ALL_TYPES_AVAILABLE_MASK
            || (available_storage_types & storage_type.mask()) > 0
    }

    /// Combines a slice of [`StorageType`] values into an `available_storage_types` bitmask.
    pub fn get_available_types(types: &[StorageType]) -> i32 {
        types.iter().fold(0, |acc, t| acc | t.mask())
    }

    /// Validates whether `type_str` matches a canonical [`StorageType`] name.
    #[inline]
    pub fn validate(type_str: &str) -> bool {
        StorageType::validate(type_str)
    }

    /// Converts a canonical storage type string to [`StorageType`].
    #[inline]
    pub fn from_str_to_type(type_str: &str) -> Option<StorageType> {
        StorageType::from_name(type_str)
    }

    /// Converts this `StorageInfo` into its protobuf wire representation [`PbStorageInfo`].
    pub fn to_pb(&self) -> PbStorageInfo {
        PbStorageInfo {
            r#type: self.storage_type.value(),
            mount_point: self.mount_point.clone(),
            final_result: self.final_result,
            file_path: self.file_path.clone(),
            available_storage_types: self.available_storage_types,
            file_size: self.file_size,
            chunk_offsets: self.chunk_offsets.clone(),
        }
    }

    /// Converts a protobuf [`PbStorageInfo`] into a domain [`StorageInfo`].
    pub fn from_pb(pb: &PbStorageInfo) -> Result<Self, DomainError> {
        let storage_type = StorageType::from_i32(pb.r#type)?;
        Ok(Self {
            storage_type,
            mount_point: pb.mount_point.clone(),
            final_result: pb.final_result,
            file_path: pb.file_path.clone(),
            available_storage_types: pb.available_storage_types,
            file_size: pb.file_size,
            chunk_offsets: pb.chunk_offsets.clone(),
        })
    }
}

impl fmt::Display for StorageInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "StorageInfo{{type={}, mountPoint='{}', finalResult={}, filePath={}, fileSize={}, chunkOffsets={:?}}}",
            self.storage_type,
            self.mount_point,
            self.final_result,
            self.file_path,
            self.file_size,
            self.chunk_offsets
        )
    }
}

// ---------------------------------------------------------------------------
// PartitionMode & PartitionLocation
// ---------------------------------------------------------------------------

/// Partition replica role (`PRIMARY = 0`, `REPLICA = 1`).
///
/// Mirrors `org.apache.celeborn.common.protocol.PartitionLocation.Mode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
#[repr(u8)]
pub enum PartitionMode {
    #[default]
    Primary = 0,
    Replica = 1,
}

impl PartitionMode {
    /// Returns the wire byte value (`0` for primary, `1` for replica).
    #[inline]
    pub const fn mode(self) -> u8 {
        self as u8
    }

    /// Mirrors Java `PartitionLocation.getMode(byte)`: `0 => Primary`, anything else => `Replica`.
    #[inline]
    pub const fn from_u8_lossy(mode: u8) -> Self {
        if mode == 0 {
            Self::Primary
        } else {
            Self::Replica
        }
    }

    /// Strict conversion from `u8`.
    #[inline]
    pub const fn from_u8(mode: u8) -> Result<Self, DomainError> {
        match mode {
            0 => Ok(Self::Primary),
            1 => Ok(Self::Replica),
            other => Err(DomainError::UnknownPartitionMode(other)),
        }
    }

    /// Converts from protobuf `pb_partition_location::Mode`.
    #[inline]
    pub const fn from_pb(mode: pb_partition_location::Mode) -> Self {
        match mode {
            pb_partition_location::Mode::Primary => Self::Primary,
            pb_partition_location::Mode::Replica => Self::Replica,
        }
    }

    /// Converts to protobuf `pb_partition_location::Mode`.
    #[inline]
    pub const fn to_pb(self) -> pb_partition_location::Mode {
        match self {
            Self::Primary => pb_partition_location::Mode::Primary,
            Self::Replica => pb_partition_location::Mode::Replica,
        }
    }

    /// Returns the Java enum name (`"PRIMARY"` or `"REPLICA"`).
    #[inline]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Primary => "PRIMARY",
            Self::Replica => "REPLICA",
        }
    }
}

impl From<PartitionMode> for u8 {
    #[inline]
    fn from(mode: PartitionMode) -> Self {
        mode.mode()
    }
}

impl TryFrom<u8> for PartitionMode {
    type Error = DomainError;

    #[inline]
    fn try_from(value: u8) -> Result<Self, Self::Error> {
        Self::from_u8(value)
    }
}

impl fmt::Display for PartitionMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

mod roaring_serde {
    use roaring::RoaringBitmap;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S>(bitmap: &RoaringBitmap, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut buf = Vec::with_capacity(bitmap.serialized_size());
        bitmap
            .serialize_into(&mut buf)
            .map_err(serde::ser::Error::custom)?;
        buf.serialize(serializer)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<RoaringBitmap, D::Error>
    where
        D: Deserializer<'de>,
    {
        let buf = Vec::<u8>::deserialize(deserializer)?;
        if buf.is_empty() {
            return Ok(RoaringBitmap::new());
        }
        RoaringBitmap::deserialize_from(&buf[..]).map_err(serde::de::Error::custom)
    }
}

/// Identifies a single primary or replica partition allocation on a Celeborn Worker.
///
/// Mirrors `org.apache.celeborn.common.protocol.PartitionLocation`.
///
/// Equality and hashing follow Java `PartitionLocation.equals` / `hashCode` semantics:
/// two locations are equal iff `(id, epoch, host, rpc_port, push_port, fetch_port)` match.
/// Use [`PartitionLocation::full_eq`] when comparing mutable metadata (`mode`, `peer`,
/// `storage_info`, `map_id_bitmap`, `replicate_port`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionLocation {
    pub id: i32,
    pub epoch: i32,
    pub host: String,
    pub rpc_port: i32,
    pub push_port: i32,
    pub fetch_port: i32,
    pub replicate_port: i32,
    pub mode: PartitionMode,
    /// Optional peer location (depth-1 acyclic representation matching `PbPartitionLocation`).
    pub peer: Option<Box<PartitionLocation>>,
    pub storage_info: StorageInfo,
    #[serde(with = "roaring_serde")]
    pub map_id_bitmap: RoaringBitmap,
}

impl PartitionLocation {
    /// Creates a `PartitionLocation` with no peer, default `StorageInfo`, and empty `RoaringBitmap`.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        id: i32,
        epoch: i32,
        host: impl Into<String>,
        rpc_port: i32,
        push_port: i32,
        fetch_port: i32,
        replicate_port: i32,
        mode: PartitionMode,
    ) -> Self {
        Self {
            id,
            epoch,
            host: host.into(),
            rpc_port,
            push_port,
            fetch_port,
            replicate_port,
            mode,
            peer: None,
            storage_info: StorageInfo::default(),
            map_id_bitmap: RoaringBitmap::new(),
        }
    }

    /// Creates a `PartitionLocation` with all metadata fields populated.
    #[allow(clippy::too_many_arguments)]
    pub fn with_details(
        id: i32,
        epoch: i32,
        host: impl Into<String>,
        rpc_port: i32,
        push_port: i32,
        fetch_port: i32,
        replicate_port: i32,
        mode: PartitionMode,
        peer: Option<PartitionLocation>,
        storage_info: StorageInfo,
        map_id_bitmap: RoaringBitmap,
    ) -> Self {
        Self {
            id,
            epoch,
            host: host.into(),
            rpc_port,
            push_port,
            fetch_port,
            replicate_port,
            mode,
            peer: peer.map(Box::new),
            storage_info,
            map_id_bitmap,
        }
    }

    /// Formats the partition file name from a `unique_id` (`"<id>-<epoch>"`) and [`PartitionMode`].
    #[inline]
    pub fn file_name_for(unique_id: &str, mode: PartitionMode) -> String {
        format!("{unique_id}-{}", mode.mode())
    }

    /// Splits a partition `unique_id` (`"<id>-<epoch>"`) into `(partition_id, epoch)`.
    pub fn split_unique_id(unique_id: &str) -> Result<(i32, i32), DomainError> {
        let idx = unique_id
            .rfind('-')
            .ok_or_else(|| DomainError::InvalidPartitionUniqueId(unique_id.to_string()))?;
        let id = unique_id[..idx]
            .parse::<i32>()
            .map_err(|_| DomainError::InvalidPartitionUniqueId(unique_id.to_string()))?;
        let epoch = unique_id[idx + 1..]
            .parse::<i32>()
            .map_err(|_| DomainError::InvalidPartitionUniqueId(unique_id.to_string()))?;
        Ok((id, epoch))
    }

    /// Returns `"<id>-<epoch>"`.
    #[inline]
    pub fn unique_id(&self) -> String {
        format!("{}-{}", self.id, self.epoch)
    }

    /// Returns `"<id>-<epoch>-<mode>"` (e.g. `"3-0-0"` for primary, `"3-0-1"` for replica).
    #[inline]
    pub fn file_name(&self) -> String {
        format!("{}-{}-{}", self.id, self.epoch, self.mode.mode())
    }

    /// Formats `"host-rpcPort-pushPort-fetchPort-replicatePort:<h>-<r>-<p>-<f>-<rep>"`.
    pub fn host_and_ports(&self) -> String {
        format!(
            "host-rpcPort-pushPort-fetchPort-replicatePort:{}-{}-{}-{}-{}",
            self.host, self.rpc_port, self.push_port, self.fetch_port, self.replicate_port
        )
    }

    /// Formats `"<host>:<fetch_port>"`.
    #[inline]
    pub fn host_and_fetch_port(&self) -> String {
        format!("{}:{}", self.host, self.fetch_port)
    }

    /// Formats `"<host>:<push_port>"`.
    #[inline]
    pub fn host_and_push_port(&self) -> String {
        format!("{}:{}", self.host, self.push_port)
    }

    /// Returns `true` if this location has a configured peer.
    #[inline]
    pub fn has_peer(&self) -> bool {
        self.peer.is_some()
    }

    /// Returns a reference to the peer location, if present.
    #[inline]
    pub fn peer(&self) -> Option<&PartitionLocation> {
        self.peer.as_deref()
    }

    /// Sets or clears the peer location.
    pub fn set_peer(&mut self, peer: Option<PartitionLocation>) {
        self.peer = peer.map(Box::new);
    }

    /// Constructs a [`WorkerInfo`] representing the worker hosting this partition.
    pub fn worker(&self) -> WorkerInfo {
        WorkerInfo::new(
            self.host.clone(),
            self.rpc_port,
            self.push_port,
            self.fetch_port,
            self.replicate_port,
        )
    }

    /// Compares all fields (including `mode`, `replicate_port`, `peer`, `storage_info`,
    /// and `map_id_bitmap`).
    pub fn full_eq(&self, other: &Self) -> bool {
        self.id == other.id
            && self.epoch == other.epoch
            && self.host == other.host
            && self.rpc_port == other.rpc_port
            && self.push_port == other.push_port
            && self.fetch_port == other.fetch_port
            && self.replicate_port == other.replicate_port
            && self.mode == other.mode
            && self.storage_info == other.storage_info
            && self.map_id_bitmap == other.map_id_bitmap
            && match (&self.peer, &other.peer) {
                (None, None) => true,
                (Some(a), Some(b)) => a.full_eq(b),
                _ => false,
            }
    }
}

impl PartialEq for PartitionLocation {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
            && self.epoch == other.epoch
            && self.host == other.host
            && self.rpc_port == other.rpc_port
            && self.push_port == other.push_port
            && self.fetch_port == other.fetch_port
    }
}

impl Eq for PartitionLocation {}

impl Hash for PartitionLocation {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.id.hash(state);
        self.epoch.hash(state);
        self.host.hash(state);
        self.rpc_port.hash(state);
        self.push_port.hash(state);
        self.fetch_port.hash(state);
    }
}

impl fmt::Display for PartitionLocation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let peer_addr = self
            .peer
            .as_deref()
            .map(Self::host_and_ports)
            .unwrap_or_else(|| "empty".to_string());
        write!(
            f,
            "PartitionLocation[\n  id-epoch:{}-{}\n  host-rpcPort-pushPort-fetchPort-replicatePort:{}-{}-{}-{}-{}\n  mode:{}\n  peer:({})\n  storage hint:{}\n  mapIdBitMap:{:?}]",
            self.id,
            self.epoch,
            self.host,
            self.rpc_port,
            self.push_port,
            self.fetch_port,
            self.replicate_port,
            self.mode,
            peer_addr,
            self.storage_info,
            self.map_id_bitmap
        )
    }
}

// ---------------------------------------------------------------------------
// RpcNameConstants, TransportModuleConstants, CelebornExitKind
// ---------------------------------------------------------------------------

/// Well-known Celeborn RPC system and endpoint names.
///
/// Mirrors `org.apache.celeborn.common.protocol.RpcNameConstants`.
pub struct RpcNameConstants;

impl RpcNameConstants {
    // Master
    pub const MASTER_SYS: &'static str = "Master";
    pub const MASTER_INTERNAL_SYS: &'static str = "MasterInternal";
    pub const MASTER_EP: &'static str = "MasterEndpoint";
    pub const MASTER_INTERNAL_EP: &'static str = "MasterInternalEndpoint";

    // Worker
    pub const WORKER_SYS: &'static str = "Worker";
    pub const WORKER_INTERNAL_SYS: &'static str = "WorkerInternal";
    pub const WORKER_EP: &'static str = "WorkerEndpoint";
    pub const WORKER_INTERNAL_EP: &'static str = "WorkerInternalEndpoint";

    // LifecycleManager
    pub const LIFECYCLE_MANAGER_SYS: &'static str = "LifecycleManager";
    pub const LIFECYCLE_MANAGER_MASTER_SYS: &'static str = "LifecycleManagerMasterSys";
    pub const LIFECYCLE_MANAGER_WORKER_SYS: &'static str = "LifecycleManagerWorkerSys";
    pub const LIFECYCLE_MANAGER_EP: &'static str = "LifecycleManagerEndpoint";

    // Shuffle Client
    pub const SHUFFLE_CLIENT_SYS: &'static str = "ShuffleClient";
}

/// Transport module names used for `celeborn.<module>.*` configuration resolution.
///
/// Mirrors `org.apache.celeborn.common.protocol.TransportModuleConstants`.
pub struct TransportModuleConstants;

impl TransportModuleConstants {
    pub const PUSH_MODULE: &'static str = "push";
    pub const REPLICATE_MODULE: &'static str = "replicate";
    pub const FETCH_MODULE: &'static str = "fetch";

    pub const RPC_APP_MODULE: &'static str = "rpc_app";
    pub const RPC_SERVICE_MODULE: &'static str = "rpc_service";

    pub const RPC_LIFECYCLEMANAGER_MODULE: &'static str = "rpc_app_lifecyclemanager";
    pub const RPC_APP_CLIENT_MODULE: &'static str = "rpc_app_client";

    /// Deprecated backward-compatibility fallback module name.
    pub const RPC_MODULE: &'static str = "rpc";

    pub const DATA_MODULE: &'static str = "data";

    /// Wildcard bind address (`None` mirrors Java `null`).
    pub const WILDCARD_BIND_ADDRESS: Option<&'static str> = None;
}

/// Worker exit kinds triggered by shutdown / decommission hooks.
///
/// Mirrors `org.apache.celeborn.common.util.CelebornExitKind`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(i32)]
pub enum CelebornExitKind {
    ExitImmediately = 0,
    WorkerGracefulShutdown = 1,
    WorkerDecommission = 2,
}

impl CelebornExitKind {
    pub const EXIT_IMMEDIATELY: i32 = 0;
    pub const WORKER_GRACEFUL_SHUTDOWN: i32 = 1;
    pub const WORKER_DECOMMISSION: i32 = 2;

    #[inline]
    pub const fn value(self) -> i32 {
        self as i32
    }

    pub const fn from_i32(value: i32) -> Result<Self, DomainError> {
        match value {
            0 => Ok(Self::ExitImmediately),
            1 => Ok(Self::WorkerGracefulShutdown),
            2 => Ok(Self::WorkerDecommission),
            other => Err(DomainError::UnknownExitKind(other)),
        }
    }
}

impl From<CelebornExitKind> for i32 {
    #[inline]
    fn from(kind: CelebornExitKind) -> Self {
        kind.value()
    }
}

impl TryFrom<i32> for CelebornExitKind {
    type Error = DomainError;

    #[inline]
    fn try_from(value: i32) -> Result<Self, Self::Error> {
        Self::from_i32(value)
    }
}

// ---------------------------------------------------------------------------
// UserIdentifier
// ---------------------------------------------------------------------------

/// Multi-tenant user identifier formatted as `` `<tenantId>`.`<name>` ``.
///
/// Mirrors `org.apache.celeborn.common.identity.UserIdentifier`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct UserIdentifier {
    pub tenant_id: String,
    pub name: String,
}

impl UserIdentifier {
    /// Creates a new `UserIdentifier`, rejecting empty `tenant_id` or `name`.
    pub fn new(tenant_id: impl Into<String>, name: impl Into<String>) -> Result<Self, DomainError> {
        let tenant_id = tenant_id.into();
        let name = name.into();
        if tenant_id.is_empty() {
            return Err(DomainError::InvalidUserIdentifier(
                "UserIdentifier's tenantId should not be empty".to_string(),
            ));
        }
        if name.is_empty() {
            return Err(DomainError::InvalidUserIdentifier(
                "UserIdentifier's name should not be empty".to_string(),
            ));
        }
        Ok(Self { tenant_id, name })
    }

    /// Parses a serialized user identifier matching `` ^`(.+)`\.`(.+)`$ ``.
    pub fn parse(user_identifier: &str) -> Result<Self, DomainError> {
        if user_identifier.contains(['\n', '\r'])
            || !user_identifier.starts_with('`')
            || !user_identifier.ends_with('`')
            || user_identifier.len() < 5
        {
            error!("Failed to parse user identifier: {user_identifier}");
            return Err(DomainError::InvalidUserIdentifier(
                user_identifier.to_string(),
            ));
        }
        let inner = &user_identifier[1..user_identifier.len() - 1];
        // Greedy first capture group `(.+)` splits on the last "`.`" delimiter.
        let sep_idx = inner.rfind("`.`").ok_or_else(|| {
            error!("Failed to parse user identifier: {user_identifier}");
            DomainError::InvalidUserIdentifier(user_identifier.to_string())
        })?;
        let tenant_id = &inner[..sep_idx];
        let name = &inner[sep_idx + 3..];
        if tenant_id.is_empty() || name.is_empty() {
            error!("Failed to parse user identifier: {user_identifier}");
            return Err(DomainError::InvalidUserIdentifier(
                user_identifier.to_string(),
            ));
        }
        Ok(Self {
            tenant_id: tenant_id.to_string(),
            name: name.to_string(),
        })
    }

    /// Converts to a two-entry map `{"tenantId": ..., "name": ...}` matching Scala `toMap`.
    pub fn to_map(&self) -> HashMap<String, String> {
        let mut map = HashMap::with_capacity(2);
        map.insert("tenantId".to_string(), self.tenant_id.clone());
        map.insert("name".to_string(), self.name.clone());
        map
    }
}

impl Default for UserIdentifier {
    fn default() -> Self {
        Self {
            tenant_id: "default".to_string(),
            name: "default".to_string(),
        }
    }
}

impl FromStr for UserIdentifier {
    type Err = DomainError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl fmt::Display for UserIdentifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "`{}`.`{}`", self.tenant_id, self.name)
    }
}

// ---------------------------------------------------------------------------
// ResourceConsumption, StorageQuota, UserTrafficQuota, WorkerTrafficQuota, WorkerTagsMeta
// ---------------------------------------------------------------------------

/// Per-user or per-application disk and DFS resource consumption metrics.
///
/// Mirrors `org.apache.celeborn.common.quota.ResourceConsumption`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ResourceConsumption {
    pub disk_bytes_written: i64,
    pub disk_file_count: i64,
    pub hdfs_bytes_written: i64,
    pub hdfs_file_count: i64,
    #[serde(default)]
    pub sub_resource_consumptions: HashMap<String, ResourceConsumption>,
}

impl ResourceConsumption {
    /// Creates a `ResourceConsumption` with empty `sub_resource_consumptions`.
    pub fn new(
        disk_bytes_written: i64,
        disk_file_count: i64,
        hdfs_bytes_written: i64,
        hdfs_file_count: i64,
    ) -> Self {
        Self {
            disk_bytes_written,
            disk_file_count,
            hdfs_bytes_written,
            hdfs_file_count,
            sub_resource_consumptions: HashMap::new(),
        }
    }

    /// Attaches per-application sub-resource consumptions.
    pub fn with_sub_resource_consumptions(
        mut self,
        sub_resource_consumptions: HashMap<String, ResourceConsumption>,
    ) -> Self {
        self.sub_resource_consumptions = sub_resource_consumptions;
        self
    }

    /// Adds the four top-level counters, returning a new `ResourceConsumption` with empty sub-map.
    pub fn add(&self, other: &Self) -> Self {
        Self::new(
            self.disk_bytes_written + other.disk_bytes_written,
            self.disk_file_count + other.disk_file_count,
            self.hdfs_bytes_written + other.hdfs_bytes_written,
            self.hdfs_file_count + other.hdfs_file_count,
        )
    }

    /// Subtracts the four top-level counters, returning a new `ResourceConsumption`.
    pub fn subtract(&self, other: &Self) -> Self {
        Self::new(
            self.disk_bytes_written - other.disk_bytes_written,
            self.disk_file_count - other.disk_file_count,
            self.hdfs_bytes_written - other.hdfs_bytes_written,
            self.hdfs_file_count - other.hdfs_file_count,
        )
    }

    /// Merges this instance's `sub_resource_consumptions` into `other_sub`.
    pub fn add_sub_resource_consumptions(
        &self,
        other_sub: &HashMap<String, ResourceConsumption>,
    ) -> HashMap<String, ResourceConsumption> {
        let mut merged = other_sub.clone();
        for (key, value) in &self.sub_resource_consumptions {
            merged
                .entry(key.clone())
                .and_modify(|existing| *existing = value.add(existing))
                .or_insert_with(|| value.clone());
        }
        merged
    }

    /// Adds both top-level and sub-resource consumptions in a single call.
    pub fn add_with_sub_resource_consumptions(
        &self,
        other: &Self,
        other_sub: &HashMap<String, ResourceConsumption>,
    ) -> (Self, HashMap<String, ResourceConsumption>) {
        (
            self.add(other),
            self.add_sub_resource_consumptions(other_sub),
        )
    }

    /// Compact string representation without `subResourceConsumptions`.
    pub fn simple_string(&self) -> String {
        format!(
            "ResourceConsumption(diskBytesWritten: {}, diskFileCount: {}, hdfsBytesWritten: {}, hdfsFileCount: {})",
            bytes_to_string(self.disk_bytes_written),
            self.disk_file_count,
            bytes_to_string(self.hdfs_bytes_written),
            self.hdfs_file_count,
        )
    }
}

impl fmt::Display for ResourceConsumption {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let sub_str = if self.sub_resource_consumptions.is_empty() {
            "empty".to_string()
        } else {
            let mut entries: Vec<(&String, &ResourceConsumption)> =
                self.sub_resource_consumptions.iter().collect();
            entries.sort_by_key(|(a, _)| *a);
            let joined = entries
                .into_iter()
                .map(|(id, rc)| format!("{id} -> {rc}"))
                .collect::<Vec<_>>()
                .join(",");
            format!("({joined})")
        };
        write!(
            f,
            "ResourceConsumption(diskBytesWritten: {}, diskFileCount: {}, hdfsBytesWritten: {}, hdfsFileCount: {}, subResourceConsumptions: {})",
            bytes_to_string(self.disk_bytes_written),
            self.disk_file_count,
            bytes_to_string(self.hdfs_bytes_written),
            self.hdfs_file_count,
            sub_str
        )
    }
}

/// Storage quota limits for disk and HDFS bytes/file counts.
///
/// Mirrors `org.apache.celeborn.common.quota.StorageQuota`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct StorageQuota {
    pub disk_bytes_written: i64,
    pub disk_file_count: i64,
    pub hdfs_bytes_written: i64,
    pub hdfs_file_count: i64,
}

impl StorageQuota {
    /// Unlimited default storage quota (`i64::MAX` for all dimensions).
    pub const DEFAULT_QUOTA: Self = Self {
        disk_bytes_written: i64::MAX,
        disk_file_count: i64::MAX,
        hdfs_bytes_written: i64::MAX,
        hdfs_file_count: i64::MAX,
    };

    pub const fn new(
        disk_bytes_written: i64,
        disk_file_count: i64,
        hdfs_bytes_written: i64,
        hdfs_file_count: i64,
    ) -> Self {
        Self {
            disk_bytes_written,
            disk_file_count,
            hdfs_bytes_written,
            hdfs_file_count,
        }
    }
}

impl Default for StorageQuota {
    fn default() -> Self {
        Self::DEFAULT_QUOTA
    }
}

impl fmt::Display for StorageQuota {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Quota[diskBytesWritten={}, diskFileCount={}, hdfsBytesWritten={}, hdfsFileCount={}]",
            bytes_to_string(self.disk_bytes_written),
            self.disk_file_count,
            bytes_to_string(self.hdfs_bytes_written),
            self.hdfs_file_count
        )
    }
}

/// Per-user produce speed congestion watermarks.
///
/// Mirrors `org.apache.celeborn.common.quota.UserTrafficQuota`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub struct UserTrafficQuota {
    pub user_produce_speed_high_watermark: i64,
    pub user_produce_speed_low_watermark: i64,
}

impl UserTrafficQuota {
    pub const fn new(
        user_produce_speed_high_watermark: i64,
        user_produce_speed_low_watermark: i64,
    ) -> Self {
        Self {
            user_produce_speed_high_watermark,
            user_produce_speed_low_watermark,
        }
    }
}

/// Worker-level disk buffer and produce speed congestion watermarks.
///
/// Mirrors `org.apache.celeborn.common.quota.WorkerTrafficQuota`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub struct WorkerTrafficQuota {
    pub disk_buffer_high_watermark: i64,
    pub disk_buffer_low_watermark: i64,
    pub worker_produce_speed_high_watermark: i64,
    pub worker_produce_speed_low_watermark: i64,
}

impl WorkerTrafficQuota {
    pub const fn new(
        disk_buffer_high_watermark: i64,
        disk_buffer_low_watermark: i64,
        worker_produce_speed_high_watermark: i64,
        worker_produce_speed_low_watermark: i64,
    ) -> Self {
        Self {
            disk_buffer_high_watermark,
            disk_buffer_low_watermark,
            worker_produce_speed_high_watermark,
            worker_produce_speed_low_watermark,
        }
    }
}

/// Worker tag expression metadata.
///
/// Mirrors `org.apache.celeborn.common.tags.WorkerTagsMeta`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub struct WorkerTagsMeta {
    pub tags_expr: String,
    pub prefer_client_tag_expr: bool,
}

impl WorkerTagsMeta {
    pub fn new(tags_expr: impl Into<String>, prefer_client_tag_expr: bool) -> Self {
        Self {
            tags_expr: tags_expr.into(),
            prefer_client_tag_expr,
        }
    }
}

impl fmt::Display for WorkerTagsMeta {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "WorkerTagsMeta[tagsExpr={}, preferClientTagExp={}]",
            self.tags_expr, self.prefer_client_tag_expr
        )
    }
}

// ---------------------------------------------------------------------------
// ApplicationInfo & ApplicationMeta
// ---------------------------------------------------------------------------

/// Application registration metadata.
///
/// Mirrors `org.apache.celeborn.common.meta.ApplicationInfo`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApplicationInfo {
    pub app_id: String,
    pub user_identifier: UserIdentifier,
    pub extra_info: HashMap<String, String>,
    pub registration_time: i64,
}

impl ApplicationInfo {
    pub fn new(
        app_id: impl Into<String>,
        user_identifier: UserIdentifier,
        extra_info: HashMap<String, String>,
        registration_time: i64,
    ) -> Self {
        Self {
            app_id: app_id.into(),
            user_identifier,
            extra_info,
            registration_time,
        }
    }
}

/// Application SASL secret metadata.
///
/// Mirrors `org.apache.celeborn.common.meta.ApplicationMeta`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ApplicationMeta {
    pub app_id: String,
    pub secret: String,
}

impl ApplicationMeta {
    pub fn new(app_id: impl Into<String>, secret: impl Into<String>) -> Self {
        Self {
            app_id: app_id.into(),
            secret: secret.into(),
        }
    }
}

// ---------------------------------------------------------------------------
// DiskStatus, TimeWindow, DeviceInfo, DiskInfo
// ---------------------------------------------------------------------------

/// Health status of a local worker disk.
///
/// Mirrors `org.apache.celeborn.common.meta.DiskStatus`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
#[repr(u8)]
pub enum DiskStatus {
    #[default]
    Healthy = 0,
    ReadOrWriteFailure = 1,
    IoHang = 2,
    HighDiskUsage = 3,
    CriticalError = 4,
}

impl DiskStatus {
    /// Returns the wire `u8` discriminant.
    #[inline]
    pub const fn value(self) -> u8 {
        self as u8
    }

    /// Returns the wire `i32` discriminant.
    #[inline]
    pub const fn as_i32(self) -> i32 {
        self as i32
    }

    pub const fn from_u8(value: u8) -> Option<Self> {
        match value {
            0 => Some(Self::Healthy),
            1 => Some(Self::ReadOrWriteFailure),
            2 => Some(Self::IoHang),
            3 => Some(Self::HighDiskUsage),
            4 => Some(Self::CriticalError),
            _ => None,
        }
    }

    pub const fn from_i32(value: i32) -> Result<Self, DomainError> {
        match value {
            0 => Ok(Self::Healthy),
            1 => Ok(Self::ReadOrWriteFailure),
            2 => Ok(Self::IoHang),
            3 => Ok(Self::HighDiskUsage),
            4 => Ok(Self::CriticalError),
            other => Err(DomainError::UnknownDiskStatus(other)),
        }
    }

    /// Returns the Java enum constant name (e.g. `"HIGH_DISK_USAGE"`).
    #[inline]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Healthy => "HEALTHY",
            Self::ReadOrWriteFailure => "READ_OR_WRITE_FAILURE",
            Self::IoHang => "IO_HANG",
            Self::HighDiskUsage => "HIGH_DISK_USAGE",
            Self::CriticalError => "CRITICAL_ERROR",
        }
    }

    /// Returns the PascalCase metric suffix matching Java `DiskStatus.toMetric()`.
    #[inline]
    pub const fn to_metric(self) -> &'static str {
        match self {
            Self::Healthy => "Healthy",
            Self::ReadOrWriteFailure => "ReadOrWriteFailure",
            Self::IoHang => "IoHang",
            Self::HighDiskUsage => "HighDiskUsage",
            Self::CriticalError => "CriticalError",
        }
    }
}

impl From<DiskStatus> for u8 {
    #[inline]
    fn from(status: DiskStatus) -> Self {
        status.value()
    }
}

impl From<DiskStatus> for i32 {
    #[inline]
    fn from(status: DiskStatus) -> Self {
        status.as_i32()
    }
}

impl TryFrom<u8> for DiskStatus {
    type Error = DomainError;

    #[inline]
    fn try_from(value: u8) -> Result<Self, Self::Error> {
        Self::from_u8(value).ok_or(DomainError::UnknownDiskStatus(i32::from(value)))
    }
}

impl TryFrom<i32> for DiskStatus {
    type Error = DomainError;

    #[inline]
    fn try_from(value: i32) -> Result<Self, Self::Error> {
        Self::from_i32(value)
    }
}

impl fmt::Display for DiskStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

#[derive(Debug, Clone)]
struct TimeWindowRing {
    buckets: Vec<(i64, i64)>,
    index: usize,
}

/// Thread-safe sliding time-window average calculator for disk flush/fetch latency.
///
/// Mirrors `org.apache.celeborn.common.meta.TimeWindow`.
pub struct TimeWindow {
    window_size: usize,
    min_window_count: i64,
    total_count: AtomicI64,
    total_time: AtomicI64,
    ring: Mutex<TimeWindowRing>,
}

impl TimeWindow {
    /// Creates a new `TimeWindow` with `window_size` sliding buckets and `min_window_count`
    /// threshold required before rotating a bucket into the window.
    pub fn new(window_size: usize, min_window_count: i64) -> Self {
        Self {
            window_size,
            min_window_count,
            total_count: AtomicI64::new(0),
            total_time: AtomicI64::new(0),
            ring: Mutex::new(TimeWindowRing {
                buckets: vec![(0, 0); window_size],
                index: 0,
            }),
        }
    }

    /// Records a single latency observation (in nanoseconds).
    #[inline]
    pub fn update(&self, delta: i64) {
        self.total_time.fetch_add(delta, Ordering::Relaxed);
        self.total_count.fetch_add(1, Ordering::Relaxed);
    }

    /// Drains the current accumulators into the sliding window (if `count >= min_window_count`)
    /// and returns the average latency across all populated window buckets.
    pub fn get_average(&self) -> i64 {
        let current_time = self.total_time.swap(0, Ordering::AcqRel);
        let current_count = self.total_count.swap(0, Ordering::AcqRel);

        if self.window_size == 0 {
            return 0;
        }

        let mut ring = self
            .ring
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        if current_count >= self.min_window_count {
            let idx = ring.index;
            ring.buckets[idx] = (current_time, current_count);
            ring.index = (idx + 1) % self.window_size;
        }

        let (total_time, total_count) = ring
            .buckets
            .iter()
            .fold((0_i64, 0_i64), |(acc_t, acc_c), &(t, c)| {
                (acc_t.saturating_add(t), acc_c.saturating_add(c))
            });

        if total_count != 0 {
            total_time / total_count
        } else {
            0
        }
    }

    /// Returns the configured sliding window bucket count.
    #[inline]
    pub const fn window_size(&self) -> usize {
        self.window_size
    }

    /// Returns the configured minimum observation count per bucket.
    #[inline]
    pub const fn min_window_count(&self) -> i64 {
        self.min_window_count
    }
}

impl Clone for TimeWindow {
    fn clone(&self) -> Self {
        let ring = self
            .ring
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        Self {
            window_size: self.window_size,
            min_window_count: self.min_window_count,
            total_count: AtomicI64::new(self.total_count.load(Ordering::Relaxed)),
            total_time: AtomicI64::new(self.total_time.load(Ordering::Relaxed)),
            ring: Mutex::new(ring),
        }
    }
}

impl fmt::Debug for TimeWindow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TimeWindow")
            .field("window_size", &self.window_size)
            .field("min_window_count", &self.min_window_count)
            .field("total_count", &self.total_count.load(Ordering::Relaxed))
            .field("total_time", &self.total_time.load(Ordering::Relaxed))
            .finish()
    }
}

/// Local or remote disk/mount metadata tracked by a Celeborn Worker and reported to Master.
///
/// Mirrors `org.apache.celeborn.common.meta.DiskInfo`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiskInfo {
    pub mount_point: String,
    pub actual_usable_space: i64,
    /// Average flush duration in nanoseconds.
    pub avg_flush_time: i64,
    /// Average fetch duration in nanoseconds.
    pub avg_fetch_time: i64,
    pub active_slots: i64,
    #[serde(default)]
    pub dirs: Vec<PathBuf>,
    /// Block device name (e.g. `"nvme0n1"`, `"vdb"`), avoiding cyclic refs with [`DeviceInfo`].
    #[serde(default)]
    pub device_name: Option<String>,
    #[serde(skip)]
    pub flush_time_metrics: Option<TimeWindow>,
    #[serde(skip)]
    pub fetch_time_metrics: Option<TimeWindow>,
    pub status: DiskStatus,
    pub thread_count: usize,
    pub configured_usable_space: i64,
    pub total_space: i64,
    pub storage_type: StorageType,
    pub max_slots: i64,
    pub available_slots: i64,
    #[serde(default)]
    pub shuffle_allocations: HashMap<String, i32>,
    #[serde(default)]
    pub application_allocations: HashMap<String, i32>,
}

impl DiskInfo {
    /// Creates a `DiskInfo` with default `SSD` storage type and `Healthy` status.
    pub fn new(
        mount_point: impl Into<String>,
        usable_space: i64,
        avg_flush_time: i64,
        avg_fetch_time: i64,
        active_slots: i64,
    ) -> Self {
        Self {
            mount_point: mount_point.into(),
            actual_usable_space: usable_space,
            avg_flush_time,
            avg_fetch_time,
            active_slots,
            dirs: Vec::new(),
            device_name: None,
            flush_time_metrics: None,
            fetch_time_metrics: None,
            status: DiskStatus::Healthy,
            thread_count: 1,
            configured_usable_space: 0,
            total_space: 0,
            storage_type: StorageType::Ssd,
            max_slots: 0,
            available_slots: 0,
            shuffle_allocations: HashMap::new(),
            application_allocations: HashMap::new(),
        }
    }

    /// Creates a `DiskInfo` with an explicit [`StorageType`].
    pub fn with_storage_type(
        mount_point: impl Into<String>,
        usable_space: i64,
        avg_flush_time: i64,
        avg_fetch_time: i64,
        active_slots: i64,
        storage_type: StorageType,
    ) -> Self {
        let mut info = Self::new(
            mount_point,
            usable_space,
            avg_flush_time,
            avg_fetch_time,
            active_slots,
        );
        info.storage_type = storage_type;
        info
    }

    /// Creates a worker-local `DiskInfo` initialized with working directories, device name,
    /// and flush/fetch sliding `TimeWindow`s.
    pub fn with_dirs_and_metrics(
        mount_point: impl Into<String>,
        dirs: Vec<PathBuf>,
        device_name: Option<String>,
        window_size: usize,
        min_flush_count: i64,
        min_fetch_count: i64,
    ) -> Self {
        let mut info = Self::new(mount_point, 0, 0, 0, 0);
        info.dirs = dirs;
        info.device_name = device_name;
        info.flush_time_metrics = Some(TimeWindow::new(window_size, min_flush_count));
        info.fetch_time_metrics = Some(TimeWindow::new(window_size, min_fetch_count));
        info
    }

    /// Returns `true` iff the disk status is [`DiskStatus::Healthy`] and usable space is positive.
    #[inline]
    pub fn is_healthy(&self) -> bool {
        self.status == DiskStatus::Healthy && self.actual_usable_space > 0
    }

    pub fn set_storage_type(&mut self, storage_type: StorageType) -> &mut Self {
        self.storage_type = storage_type;
        self
    }

    pub fn set_status(&mut self, status: DiskStatus) -> &mut Self {
        self.status = status;
        self
    }

    pub fn set_usable_space(&mut self, usable_space: i64) -> &mut Self {
        self.actual_usable_space = usable_space;
        self
    }

    pub fn set_total_space(&mut self, total_space: i64) -> &mut Self {
        self.total_space = total_space;
        self
    }

    /// Recomputes `avg_flush_time` from `flush_time_metrics`, if initialized.
    pub fn update_flush_time(&mut self) {
        if let Some(ref metrics) = self.flush_time_metrics {
            self.avg_flush_time = metrics.get_average();
        }
    }

    /// Recomputes `avg_fetch_time` from `fetch_time_metrics`, if initialized.
    pub fn update_fetch_time(&mut self) {
        if let Some(ref metrics) = self.fetch_time_metrics {
            self.avg_fetch_time = metrics.get_average();
        }
    }

    /// Returns available slots clamped to `>= 0`.
    #[inline]
    pub fn available_slots(&self) -> i64 {
        self.available_slots.max(0)
    }

    /// Allocates `slots` for `shuffle_key`, updating per-shuffle, per-application, and active slot counts.
    pub fn allocate_slots(&mut self, shuffle_key: &str, slots: i32) {
        let application_id = split_shuffle_key(shuffle_key)
            .map(|(app, _)| app)
            .unwrap_or(shuffle_key);
        *self
            .shuffle_allocations
            .entry(shuffle_key.to_string())
            .or_insert(0) += slots;
        *self
            .application_allocations
            .entry(application_id.to_string())
            .or_insert(0) += slots;
        self.active_slots += i64::from(slots);
    }

    /// Releases `slots` for `shuffle_key`, matching Scala `DiskInfo.releaseSlots(shuffleKey, slots)`.
    pub fn release_slots(&mut self, shuffle_key: &str, slots: i32) {
        let application_id = split_shuffle_key(shuffle_key)
            .map(|(app, _)| app)
            .unwrap_or(shuffle_key);
        let shuffle_allocated = self
            .shuffle_allocations
            .get(shuffle_key)
            .copied()
            .unwrap_or(0);
        let app_allocated = self
            .application_allocations
            .get(application_id)
            .copied()
            .unwrap_or(0);

        if shuffle_allocated < slots {
            error!("allocated {shuffle_allocated} is less than to release {slots} !");
        } else {
            self.shuffle_allocations
                .insert(shuffle_key.to_string(), shuffle_allocated - slots);
            self.application_allocations
                .insert(application_id.to_string(), app_allocated - slots);
        }
        self.active_slots -= i64::from(shuffle_allocated.min(slots));
    }

    /// Releases all slots associated with `shuffle_key`, removing its entry and cleaning up empty applications.
    pub fn release_all_slots_for_shuffle(&mut self, shuffle_key: &str) {
        if let Some(allocated) = self.shuffle_allocations.remove(shuffle_key) {
            let application_id = split_shuffle_key(shuffle_key)
                .map(|(app, _)| app)
                .unwrap_or(shuffle_key);
            let app_allocated = self
                .application_allocations
                .get(application_id)
                .copied()
                .unwrap_or(0)
                - allocated;
            if app_allocated <= 0 {
                self.application_allocations.remove(application_id);
            } else {
                self.application_allocations
                    .insert(application_id.to_string(), app_allocated);
            }
            self.active_slots -= i64::from(allocated);
        }
    }

    /// Returns a snapshot set of all shuffle keys currently tracked on this disk.
    pub fn shuffle_key_set(&self) -> HashSet<String> {
        self.shuffle_allocations.keys().cloned().collect()
    }

    /// Returns a snapshot set of all application IDs currently tracked on this disk.
    pub fn application_id_set(&self) -> HashSet<String> {
        self.application_allocations.keys().cloned().collect()
    }
}

impl fmt::Display for DiskInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let empty_shuffles = self
            .shuffle_allocations
            .values()
            .filter(|&&v| v == 0)
            .count();
        let non_empty_shuffles: HashMap<&String, &i32> = self
            .shuffle_allocations
            .iter()
            .filter(|(_, &v)| v != 0)
            .collect();
        let dirs_str = self
            .dirs
            .iter()
            .map(|p| p.display().to_string())
            .collect::<Vec<_>>()
            .join("\t");
        write!(
            f,
            "DiskInfo(maxSlots: {}, availableSlots: {}, committed shuffles {}, running applications {}, mountPoint: {}, usableSpace: {}, totalSpace: {}, avgFlushTime: {}, avgFetchTime: {}, activeSlots: {}, storageType: {}) status: {} dirs {} shuffleAllocations: {:?}",
            self.max_slots,
            self.available_slots,
            empty_shuffles,
            self.application_allocations.len(),
            self.mount_point,
            bytes_to_string(self.actual_usable_space),
            bytes_to_string(self.total_space),
            nano_duration_to_string(self.avg_flush_time),
            nano_duration_to_string(self.avg_fetch_time),
            self.active_slots,
            self.storage_type,
            self.status,
            dirs_str,
            non_empty_shuffles
        )
    }
}

/// Physical block device grouping one or more [`DiskInfo`] mount points.
///
/// Mirrors `org.apache.celeborn.common.meta.DeviceInfo`. Equality and hashing are keyed
/// solely on `name`, matching Scala `DeviceInfo`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeviceInfo {
    pub name: String,
    pub disk_infos: Vec<DiskInfo>,
    /// `false` if the device was not found in `/sys/block/`.
    pub device_stat_available: bool,
}

impl DeviceInfo {
    /// Creates a new `DeviceInfo` with `device_stat_available = true`.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            disk_infos: Vec::new(),
            device_stat_available: true,
        }
    }

    /// Associates a [`DiskInfo`] mount with this device.
    pub fn add_disk_info(&mut self, disk_info: DiskInfo) {
        self.disk_infos.push(disk_info);
    }

    /// Finds the longest matching mount point prefix for `abs_path`.
    ///
    /// Mirrors `DeviceInfo.getMountPoint`, enforcing path-segment boundaries so
    /// `/mnt/disk10` does not falsely match `/mnt/disk1`.
    pub fn get_mount_point<'a, I>(abs_path: &str, mount_points: I) -> String
    where
        I: IntoIterator<Item = &'a str>,
    {
        let mut cur_max: isize = -1;
        let mut cur_mount = String::new();
        for mount in mount_points {
            let mount_len = mount.len() as isize;
            if abs_path.starts_with(mount) && mount_len > cur_max {
                if abs_path.len() == mount.len() {
                    return mount.to_string();
                } else if abs_path.len() > mount.len()
                    && (mount == "/" || abs_path.as_bytes()[mount.len()] == b'/')
                {
                    cur_max = mount_len;
                    cur_mount = mount.to_string();
                }
            }
        }
        cur_mount
    }

    /// Convenience overload matching `DeviceInfo.getMountPoint(absPath, diskInfos)`.
    pub fn get_mount_point_from_disks(
        abs_path: &str,
        disk_infos: &HashMap<String, DiskInfo>,
    ) -> String {
        Self::get_mount_point(abs_path, disk_infos.keys().map(String::as_str))
    }

    /// Pure parser mirroring `DeviceInfo.getDeviceAndDiskInfos` without spawning processes.
    ///
    /// Maps working directories `(path, max_usable_space, thread_count, storage_type)` against
    /// `df -ah` output lines and `/sys/block/` device names.
    pub fn parse_device_and_disk_infos(
        working_dirs: &[(PathBuf, i64, usize, StorageType)],
        df_output: &str,
        sys_block_output: &str,
        window_size: usize,
        min_flush_count: i64,
        min_fetch_count: i64,
    ) -> (HashMap<String, DeviceInfo>, HashMap<String, DiskInfo>) {
        let blocks: Vec<&str> = sys_block_output.split_whitespace().collect();

        let mut device_stat_map: HashMap<String, bool> = HashMap::new();
        let mut mount_point_to_device_name: HashMap<String, String> = HashMap::new();

        for line in df_output.trim().lines().skip(1) {
            let tokens: Vec<&str> = line.split_whitespace().collect();
            if tokens.len() < 2 {
                continue;
            }
            let file_system = tokens[0];
            let mount_point = tokens[tokens.len() - 1];
            let device_name = file_system.rsplit('/').next().unwrap_or(file_system);

            let matched_block = blocks
                .iter()
                .filter(|&&block| !block.is_empty() && device_name.starts_with(block))
                .max_by_key(|&&block| block.len())
                .copied();

            let (resolved_name, stat_available) = match matched_block {
                Some(block) => (block.to_string(), true),
                None => (device_name.to_string(), false),
            };
            device_stat_map
                .entry(resolved_name.clone())
                .or_insert(stat_available);
            mount_point_to_device_name
                .entry(mount_point.to_string())
                .or_insert(resolved_name);
        }

        let mut grouped: HashMap<String, Vec<&(PathBuf, i64, usize, StorageType)>> = HashMap::new();
        for entry in working_dirs {
            let abs_str = entry.0.to_string_lossy();
            let mount_point = Self::get_mount_point(
                &abs_str,
                mount_point_to_device_name.keys().map(String::as_str),
            );
            grouped.entry(mount_point).or_default().push(entry);
        }

        let mut ret_devices: HashMap<String, DeviceInfo> = HashMap::new();
        let mut ret_disks: HashMap<String, DiskInfo> = HashMap::new();

        for (mount_point, dirs) in grouped {
            if mount_point.is_empty() {
                warn!("Can't find mount point for {:?}", dirs);
                continue;
            }
            let Some(dev_name) = mount_point_to_device_name.get(&mount_point) else {
                continue;
            };
            let (_, max_usable_space, thread_count, storage_type) = dirs[0];
            let dir_paths: Vec<PathBuf> = dirs.iter().map(|d| d.0.clone()).collect();
            let mut disk_info = DiskInfo::with_dirs_and_metrics(
                mount_point.clone(),
                dir_paths,
                Some(dev_name.clone()),
                window_size,
                min_flush_count,
                min_fetch_count,
            );
            disk_info.configured_usable_space = *max_usable_space;
            disk_info.total_space = *max_usable_space;
            disk_info.thread_count = *thread_count;
            disk_info.storage_type = *storage_type;

            let dev_entry = ret_devices.entry(dev_name.clone()).or_insert_with(|| {
                let mut dev = DeviceInfo::new(dev_name.clone());
                dev.device_stat_available = device_stat_map.get(dev_name).copied().unwrap_or(false);
                dev
            });
            dev_entry.add_disk_info(disk_info.clone());
            ret_disks.insert(mount_point, disk_info);
        }

        (ret_devices, ret_disks)
    }
}

impl PartialEq for DeviceInfo {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}

impl Eq for DeviceInfo {}

impl Hash for DeviceInfo {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name.hash(state);
    }
}

impl fmt::Display for DeviceInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mounts = self
            .disk_infos
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("\n");
        write!(f, "DeviceName: {}\tMount Infos: {}", self.name, mounts)
    }
}

// ---------------------------------------------------------------------------
// WorkerStatus & WorkerEventInfo
// ---------------------------------------------------------------------------

/// Worker lifecycle state and transition timestamp.
///
/// Mirrors `org.apache.celeborn.common.meta.WorkerStatus`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct WorkerStatus {
    pub state_value: i32,
    pub state_start_time: i64,
}

impl WorkerStatus {
    /// Creates a `WorkerStatus` from a raw protobuf state value and epoch-millis timestamp.
    pub const fn new(state_value: i32, state_start_time: i64) -> Self {
        Self {
            state_value,
            state_start_time,
        }
    }

    /// Creates a `WorkerStatus` from a typed [`pb_worker_status::State`].
    pub const fn from_state(state: pb_worker_status::State, state_start_time: i64) -> Self {
        Self {
            state_value: state as i32,
            state_start_time,
        }
    }

    /// Creates a `Normal` status stamped with the current epoch time in milliseconds.
    pub fn normal() -> Self {
        Self::from_state(pb_worker_status::State::Normal, current_time_millis())
    }

    #[inline]
    pub const fn state_value(&self) -> i32 {
        self.state_value
    }

    /// Resolves the typed `PbWorkerStatus.State`, or `None` if `state_value` is unknown.
    #[inline]
    pub fn state(&self) -> Option<pb_worker_status::State> {
        pb_worker_status::State::try_from(self.state_value).ok()
    }

    #[inline]
    pub const fn state_start_time(&self) -> i64 {
        self.state_start_time
    }
}

impl Default for WorkerStatus {
    fn default() -> Self {
        Self::normal()
    }
}

impl fmt::Display for WorkerStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.state() {
            Some(state) => write!(
                f,
                "WorkerStatus{{state={state:?}, stateStartTime={}}}",
                self.state_start_time
            ),
            None => write!(
                f,
                "WorkerStatus{{state=Unknown({}), stateStartTime={}}}",
                self.state_value, self.state_start_time
            ),
        }
    }
}

/// Worker administrative event (`DECOMMISSION`, `RECOMMISSION`, `IMMEDIATELY`, etc.) and start time.
///
/// Mirrors `org.apache.celeborn.common.meta.WorkerEventInfo`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct WorkerEventInfo {
    pub event_type_value: i32,
    pub event_start_time: i64,
}

impl WorkerEventInfo {
    pub const fn new(event_type_value: i32, event_start_time: i64) -> Self {
        Self {
            event_type_value,
            event_start_time,
        }
    }

    pub const fn from_event_type(event_type: WorkerEventType, event_start_time: i64) -> Self {
        Self {
            event_type_value: event_type as i32,
            event_start_time,
        }
    }

    #[inline]
    pub const fn is_same_event(&self, event_type_value: i32) -> bool {
        self.event_type_value == event_type_value
    }

    #[inline]
    pub fn event_type(&self) -> Option<WorkerEventType> {
        WorkerEventType::try_from(self.event_type_value).ok()
    }

    #[inline]
    pub const fn event_start_time(&self) -> i64 {
        self.event_start_time
    }

    #[inline]
    pub fn set_event_start_time(&mut self, event_start_time: i64) {
        self.event_start_time = event_start_time;
    }
}

impl fmt::Display for WorkerEventInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.event_type() {
            Some(event_type) => write!(
                f,
                "WorkerEventInfo{{eventType={event_type:?}, eventStartTime={}}}",
                self.event_start_time
            ),
            None => write!(
                f,
                "WorkerEventInfo{{eventType=Unknown({}), eventStartTime={}}}",
                self.event_type_value, self.event_start_time
            ),
        }
    }
}

// ---------------------------------------------------------------------------
// WorkerInfo
// ---------------------------------------------------------------------------

/// Metadata and network endpoints describing a Celeborn Worker instance.
///
/// Mirrors `org.apache.celeborn.common.meta.WorkerInfo`.
///
/// Equality and hashing follow Scala `WorkerInfo.equals` / `hashCode`:
/// two workers are equal iff `(host, rpc_port, push_port, fetch_port, replicate_port)` match.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerInfo {
    pub host: String,
    pub rpc_port: i32,
    pub push_port: i32,
    pub fetch_port: i32,
    pub replicate_port: i32,
    pub internal_port: i32,
    pub network_location: String,
    pub next_interruption_notice: i64,
    pub last_heartbeat: i64,
    pub worker_status: WorkerStatus,
    pub is_high_workload: bool,
    pub disk_infos: HashMap<String, DiskInfo>,
    pub user_resource_consumption: HashMap<UserIdentifier, ResourceConsumption>,
}

impl WorkerInfo {
    /// Creates a `WorkerInfo` with `internal_port = -1` and empty disks/consumption maps.
    pub fn new(
        host: impl Into<String>,
        rpc_port: i32,
        push_port: i32,
        fetch_port: i32,
        replicate_port: i32,
    ) -> Self {
        Self::with_internal_port(host, rpc_port, push_port, fetch_port, replicate_port, -1)
    }

    /// Creates a `WorkerInfo` with an explicit `internal_port`.
    pub fn with_internal_port(
        host: impl Into<String>,
        rpc_port: i32,
        push_port: i32,
        fetch_port: i32,
        replicate_port: i32,
        internal_port: i32,
    ) -> Self {
        Self::with_details(
            host,
            rpc_port,
            push_port,
            fetch_port,
            replicate_port,
            internal_port,
            HashMap::new(),
            HashMap::new(),
        )
    }

    /// Creates a `WorkerInfo` with disk infos and per-user resource consumption maps.
    #[allow(clippy::too_many_arguments)]
    pub fn with_details(
        host: impl Into<String>,
        rpc_port: i32,
        push_port: i32,
        fetch_port: i32,
        replicate_port: i32,
        internal_port: i32,
        disk_infos: HashMap<String, DiskInfo>,
        user_resource_consumption: HashMap<UserIdentifier, ResourceConsumption>,
    ) -> Self {
        Self {
            host: host.into(),
            rpc_port,
            push_port,
            fetch_port,
            replicate_port,
            internal_port,
            network_location: DEFAULT_NETWORK_LOCATION.to_string(),
            next_interruption_notice: i64::MAX,
            last_heartbeat: 0,
            worker_status: WorkerStatus::normal(),
            is_high_workload: false,
            disk_infos,
            user_resource_consumption,
        }
    }

    /// Parses `"<host>:<rpcPort>:<pushPort>:<fetchPort>:<replicatePort>"` into a [`WorkerInfo`].
    pub fn from_unique_id(id: &str) -> Result<Self, DomainError> {
        let parts = parse_colon_separated_host_ports(id, 4)?;
        let host = parts[0];
        let rpc_port = parts[1]
            .parse::<i32>()
            .map_err(|_| DomainError::InvalidWorkerUniqueId(id.to_string()))?;
        let push_port = parts[2]
            .parse::<i32>()
            .map_err(|_| DomainError::InvalidWorkerUniqueId(id.to_string()))?;
        let fetch_port = parts[3]
            .parse::<i32>()
            .map_err(|_| DomainError::InvalidWorkerUniqueId(id.to_string()))?;
        let replicate_port = parts[4]
            .parse::<i32>()
            .map_err(|_| DomainError::InvalidWorkerUniqueId(id.to_string()))?;
        Ok(Self::new(
            host,
            rpc_port,
            push_port,
            fetch_port,
            replicate_port,
        ))
    }

    /// Formats `"<host>:<rpcPort>:<pushPort>:<fetchPort>:<replicatePort>"`.
    pub fn to_unique_id(&self) -> String {
        format!(
            "{}:{}:{}:{}:{}",
            self.host, self.rpc_port, self.push_port, self.fetch_port, self.replicate_port
        )
    }

    /// Formats `"Host:<h>:RpcPort:<r>:PushPort:<p>:FetchPort:<f>:ReplicatePort:<rep>[:InternalPort:<i>]"`.
    pub fn readable_address(&self) -> String {
        if self.internal_port > 0 {
            format!(
                "Host:{}:RpcPort:{}:PushPort:{}:FetchPort:{}:ReplicatePort:{}:InternalPort:{}",
                self.host,
                self.rpc_port,
                self.push_port,
                self.fetch_port,
                self.replicate_port,
                self.internal_port
            )
        } else {
            format!(
                "Host:{}:RpcPort:{}:PushPort:{}:FetchPort:{}:ReplicatePort:{}",
                self.host, self.rpc_port, self.push_port, self.fetch_port, self.replicate_port
            )
        }
    }

    /// Returns `true` iff host and all four primary network ports match.
    #[inline]
    pub fn has_same_info_with(&self, other: &Self) -> bool {
        self == other
    }

    /// Total active slots across all disks.
    pub fn used_slots(&self) -> i64 {
        self.disk_infos.values().map(|d| d.active_slots).sum()
    }

    /// Allocates per-disk slots for `shuffle_key`.
    pub fn allocate_slots(&mut self, shuffle_key: &str, slots_per_disk: &HashMap<String, i32>) {
        for (disk, &slots) in slots_per_disk {
            if let Some(disk_info) = self.disk_infos.get_mut(disk) {
                disk_info.allocate_slots(shuffle_key, slots);
            }
        }
    }

    /// Releases per-disk slots for `shuffle_key`.
    pub fn release_slots(&mut self, shuffle_key: &str, slots_per_disk: &HashMap<String, i32>) {
        for (disk, &slots) in slots_per_disk {
            if let Some(disk_info) = self.disk_infos.get_mut(disk) {
                disk_info.release_slots(shuffle_key, slots);
            }
        }
    }

    /// Releases all slots belonging to `shuffle_key` across every disk.
    pub fn release_all_slots_for_shuffle(&mut self, shuffle_key: &str) {
        for disk_info in self.disk_infos.values_mut() {
            disk_info.release_all_slots_for_shuffle(shuffle_key);
        }
    }

    /// Collects all shuffle keys allocated across all disks.
    pub fn shuffle_key_set(&self) -> HashSet<String> {
        let mut keys = HashSet::new();
        for disk in self.disk_infos.values() {
            keys.extend(disk.shuffle_allocations.keys().cloned());
        }
        keys
    }

    /// Collects all application IDs allocated across all disks.
    pub fn application_id_set(&self) -> HashSet<String> {
        let mut apps = HashSet::new();
        for disk in self.disk_infos.values() {
            apps.extend(disk.application_allocations.keys().cloned());
        }
        apps
    }

    /// Returns `true` if at least one disk has `available_slots > 0`.
    pub fn slot_available(&self) -> bool {
        self.disk_infos.values().any(|d| d.available_slots > 0)
    }

    /// Sum of `max_slots` across all disks.
    pub fn total_slots(&self) -> i64 {
        self.disk_infos.values().map(|d| d.max_slots).sum()
    }

    /// Sum of clamped `available_slots()` across all disks.
    pub fn total_available_slots(&self) -> i64 {
        self.disk_infos
            .values()
            .map(DiskInfo::available_slots)
            .sum()
    }

    /// Sum of `total_space` across all disks.
    pub fn total_space(&self) -> i64 {
        self.disk_infos.values().map(|d| d.total_space).sum()
    }

    /// Sum of `actual_usable_space` across all disks.
    pub fn total_actual_usable_space(&self) -> i64 {
        self.disk_infos
            .values()
            .map(|d| d.actual_usable_space)
            .sum()
    }

    /// Updates `max_slots` and `available_slots` on every disk given `estimated_partition_size`.
    pub fn update_disk_slots(&mut self, estimated_partition_size: i64) {
        if estimated_partition_size <= 0 {
            return;
        }
        for disk in self.disk_infos.values_mut() {
            disk.max_slots = disk.total_space / estimated_partition_size;
            disk.available_slots = disk.actual_usable_space / estimated_partition_size;
        }
    }

    /// Merges heartbeat `new_disk_infos` into `self.disk_infos`, removing vanished mount points,
    /// and returns a snapshot clone.
    pub fn update_then_get_disk_infos(
        &mut self,
        new_disk_infos: HashMap<String, DiskInfo>,
        estimated_partition_size: Option<i64>,
    ) -> HashMap<String, DiskInfo> {
        let valid_mount_points: HashSet<String> = new_disk_infos.keys().cloned().collect();

        for (mount_point, mut new_disk) in new_disk_infos {
            if let Some(est) = estimated_partition_size {
                if est > 0 && !new_disk.storage_type.is_dfs() {
                    new_disk.max_slots = new_disk.total_space / est;
                    new_disk.available_slots = new_disk.actual_usable_space / est;
                }
            }
            if let Some(cur_disk) = self.disk_infos.get_mut(&mount_point) {
                cur_disk.actual_usable_space = new_disk.actual_usable_space;
                cur_disk.total_space = new_disk.total_space;
                cur_disk.active_slots = new_disk.active_slots;
                cur_disk.avg_flush_time = new_disk.avg_flush_time;
                cur_disk.avg_fetch_time = new_disk.avg_fetch_time;
                cur_disk.max_slots = new_disk.max_slots;
                cur_disk.available_slots = new_disk.available_slots;
                cur_disk.set_status(new_disk.status);
            } else {
                self.disk_infos.insert(mount_point, new_disk);
            }
        }

        self.disk_infos
            .retain(|mount_point, _| valid_mount_points.contains(mount_point));

        self.disk_infos.clone()
    }

    /// Updates `user_resource_consumption`, zeroing out users omitted from the new report.
    pub fn update_then_get_user_resource_consumption(
        &mut self,
        resource_consumptions: HashMap<UserIdentifier, ResourceConsumption>,
    ) -> HashMap<UserIdentifier, ResourceConsumption> {
        for (user, consumption) in &mut self.user_resource_consumption {
            if !resource_consumptions.contains_key(user) {
                *consumption = ResourceConsumption::new(0, 0, 0, 0);
            }
        }
        self.user_resource_consumption.extend(resource_consumptions);
        self.user_resource_consumption.clone()
    }

    /// Returns `true` if `next_interruption_notice` has been set (i.e. `!= i64::MAX`).
    #[inline]
    pub const fn has_interruption_notice(&self) -> bool {
        self.next_interruption_notice != i64::MAX
    }

    /// Returns `true` if any configured disk uses local `SSD` or `HDD` storage.
    pub fn has_disk(&self) -> bool {
        self.disk_infos
            .values()
            .any(|d| matches!(d.storage_type, StorageType::Ssd | StorageType::Hdd))
    }
}

impl PartialEq for WorkerInfo {
    fn eq(&self, other: &Self) -> bool {
        self.host == other.host
            && self.rpc_port == other.rpc_port
            && self.push_port == other.push_port
            && self.fetch_port == other.fetch_port
            && self.replicate_port == other.replicate_port
    }
}

impl Eq for WorkerInfo {}

impl Hash for WorkerInfo {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.host.hash(state);
        self.rpc_port.hash(state);
        self.push_port.hash(state);
        self.fetch_port.hash(state);
        self.replicate_port.hash(state);
    }
}

impl fmt::Display for WorkerInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (disks_str, slots) = if self.disk_infos.is_empty() {
            ("empty".to_string(), 0)
        } else {
            let mut disks: Vec<&DiskInfo> = self.disk_infos.values().collect();
            disks.sort_by(|a, b| a.mount_point.cmp(&b.mount_point));
            let s = disks
                .into_iter()
                .enumerate()
                .map(|(i, d)| format!("\n  DiskInfo{i}: {d}"))
                .collect::<String>();
            (s, self.used_slots())
        };
        let consumption_str = if self.user_resource_consumption.is_empty() {
            "empty".to_string()
        } else {
            let mut entries: Vec<(&UserIdentifier, &ResourceConsumption)> =
                self.user_resource_consumption.iter().collect();
            entries.sort_by_key(|(a, _)| a.to_string());
            entries
                .into_iter()
                .map(|(u, rc)| format!("\n  UserIdentifier: {u}, ResourceConsumption: {rc}"))
                .collect::<String>()
        };
        let elapsed_secs = (current_time_millis().saturating_sub(self.last_heartbeat)) / 1000;
        let interruption = if self.has_interruption_notice() {
            self.next_interruption_notice.to_string()
        } else {
            "None".to_string()
        };
        write!(
            f,
            "\nHost: {}\nRpcPort: {}\nPushPort: {}\nFetchPort: {}\nReplicatePort: {}\nInternalPort: {}\nSlotsUsed: {}\nLastHeartbeat: {}\nHeartbeatElapsedSeconds: {}\nDisks: {}\nUserResourceConsumption: {}\nWorkerStatus: {}\nNetworkLocation: {}\nNextInterruptionNotice: {}\n",
            self.host,
            self.rpc_port,
            self.push_port,
            self.fetch_port,
            self.replicate_port,
            self.internal_port,
            slots,
            self.last_heartbeat,
            elapsed_secs,
            disks_str,
            consumption_str,
            self.worker_status,
            self.network_location,
            interruption
        )
    }
}

// ---------------------------------------------------------------------------
// WorkerPartitionLocationInfo
// ---------------------------------------------------------------------------

type PartitionLocationTable = HashMap<String, HashMap<String, PartitionLocation>>;

/// Thread-safe registry of active primary and replica [`PartitionLocation`]s on a Worker.
///
/// Mirrors `org.apache.celeborn.common.meta.WorkerPartitionLocationInfo`.
#[derive(Debug, Default)]
pub struct WorkerPartitionLocationInfo {
    primary_partition_locations: RwLock<PartitionLocationTable>,
    replica_partition_locations: RwLock<PartitionLocationTable>,
}

impl WorkerPartitionLocationInfo {
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the union of shuffle keys across primary and replica tables.
    pub fn shuffle_key_set(&self) -> HashSet<String> {
        let mut keys = HashSet::new();
        {
            let primaries = self
                .primary_partition_locations
                .read()
                .unwrap_or_else(|p| p.into_inner());
            keys.extend(primaries.keys().cloned());
        }
        {
            let replicas = self
                .replica_partition_locations
                .read()
                .unwrap_or_else(|p| p.into_inner());
            keys.extend(replicas.keys().cloned());
        }
        keys
    }

    /// Returns `true` if `shuffle_key` is present in either the primary or replica table.
    pub fn contains_shuffle(&self, shuffle_key: &str) -> bool {
        let in_primary = self
            .primary_partition_locations
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .contains_key(shuffle_key);
        if in_primary {
            return true;
        }
        self.replica_partition_locations
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .contains_key(shuffle_key)
    }

    /// Returns `true` if `shuffle_key` has no primary and no replica partitions.
    pub fn empty_shuffle(&self, shuffle_key: &str) -> bool {
        let primary_empty = self
            .primary_partition_locations
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(shuffle_key)
            .is_none_or(HashMap::is_empty);
        if !primary_empty {
            return false;
        }
        self.replica_partition_locations
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(shuffle_key)
            .is_none_or(HashMap::is_empty)
    }

    /// Inserts primary partition locations for `shuffle_key` using `putIfAbsent` semantics.
    pub fn add_primary_partitions<I>(&self, shuffle_key: &str, locations: I)
    where
        I: IntoIterator<Item = PartitionLocation>,
    {
        Self::add_partitions(&self.primary_partition_locations, shuffle_key, locations);
    }

    /// Inserts replica partition locations for `shuffle_key` using `putIfAbsent` semantics.
    pub fn add_replica_partitions<I>(&self, shuffle_key: &str, locations: I)
    where
        I: IntoIterator<Item = PartitionLocation>,
    {
        Self::add_partitions(&self.replica_partition_locations, shuffle_key, locations);
    }

    /// Looks up a single primary partition location by `(shuffle_key, unique_id)`.
    pub fn get_primary_location(
        &self,
        shuffle_key: &str,
        unique_id: &str,
    ) -> Option<PartitionLocation> {
        Self::get_location(&self.primary_partition_locations, shuffle_key, unique_id)
    }

    /// Looks up a batch of primary partition locations, preserving input order.
    pub fn get_primary_locations(
        &self,
        shuffle_key: &str,
        unique_ids: &[String],
    ) -> Vec<(String, Option<PartitionLocation>)> {
        Self::get_locations(&self.primary_partition_locations, shuffle_key, unique_ids)
    }

    /// Looks up a single replica partition location by `(shuffle_key, unique_id)`.
    pub fn get_replica_location(
        &self,
        shuffle_key: &str,
        unique_id: &str,
    ) -> Option<PartitionLocation> {
        Self::get_location(&self.replica_partition_locations, shuffle_key, unique_id)
    }

    /// Looks up a batch of replica partition locations, preserving input order.
    pub fn get_replica_locations(
        &self,
        shuffle_key: &str,
        unique_ids: &[String],
    ) -> Vec<(String, Option<PartitionLocation>)> {
        Self::get_locations(&self.replica_partition_locations, shuffle_key, unique_ids)
    }

    /// Removes all primary and replica entries for `shuffle_key`.
    pub fn remove_shuffle(&self, shuffle_key: &str) {
        self.primary_partition_locations
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .remove(shuffle_key);
        self.replica_partition_locations
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .remove(shuffle_key);
    }

    /// Removes the specified primary partitions and returns `(slots_freed_per_mount_point, total_freed)`.
    pub fn remove_primary_partitions<S: AsRef<str>>(
        &self,
        shuffle_key: &str,
        unique_ids: &[S],
    ) -> (HashMap<String, i32>, i32) {
        Self::remove_partitions(&self.primary_partition_locations, shuffle_key, unique_ids)
    }

    /// Removes the specified replica partitions and returns `(slots_freed_per_mount_point, total_freed)`.
    pub fn remove_replica_partitions<S: AsRef<str>>(
        &self,
        shuffle_key: &str,
        unique_ids: &[S],
    ) -> (HashMap<String, i32>, i32) {
        Self::remove_partitions(&self.replica_partition_locations, shuffle_key, unique_ids)
    }

    /// Returns `true` if no primary or replica partition locations remain.
    pub fn is_empty(&self) -> bool {
        let primary_empty = self
            .primary_partition_locations
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .all(HashMap::is_empty);
        if !primary_empty {
            return false;
        }
        self.replica_partition_locations
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .all(HashMap::is_empty)
    }

    /// Returns a cloned snapshot of all primary partition locations.
    pub fn primary_locations_snapshot(&self) -> PartitionLocationTable {
        self.primary_partition_locations
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// Returns a cloned snapshot of all replica partition locations.
    pub fn replica_locations_snapshot(&self) -> PartitionLocationTable {
        self.replica_partition_locations
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// Compact summary matching Scala `WorkerPartitionLocationInfo.toStringSimplified`.
    pub fn to_string_simplified(&self) -> String {
        let primary_str = Self::format_simplified(&self.primary_partition_locations);
        let replica_str = Self::format_simplified(&self.replica_partition_locations);
        format!("\n Partition Location Info:\n primary: {primary_str}\n replica: {replica_str}\n")
    }

    fn format_simplified(table: &RwLock<PartitionLocationTable>) -> String {
        let guard = table.read().unwrap_or_else(|p| p.into_inner());
        let mut keys: Vec<&String> = guard.keys().collect();
        keys.sort();
        let mut out = String::new();
        for shuffle_key in keys {
            if let Some(locs) = guard.get(shuffle_key) {
                if !locs.is_empty() {
                    let mut ids: Vec<&String> = locs.keys().collect();
                    ids.sort();
                    out.push_str(&format!("({shuffle_key}: {ids:?}) "));
                }
            }
        }
        out
    }

    fn add_partitions<I>(table: &RwLock<PartitionLocationTable>, shuffle_key: &str, locations: I)
    where
        I: IntoIterator<Item = PartitionLocation>,
    {
        let mut iter = locations.into_iter().peekable();
        if iter.peek().is_none() {
            return;
        }
        let mut guard = table.write().unwrap_or_else(|p| p.into_inner());
        let partition_map = guard.entry(shuffle_key.to_string()).or_default();
        for loc in iter {
            partition_map.entry(loc.unique_id()).or_insert(loc);
        }
    }

    fn get_location(
        table: &RwLock<PartitionLocationTable>,
        shuffle_key: &str,
        unique_id: &str,
    ) -> Option<PartitionLocation> {
        let guard = table.read().unwrap_or_else(|p| p.into_inner());
        guard
            .get(shuffle_key)
            .and_then(|m| m.get(unique_id))
            .cloned()
    }

    fn get_locations(
        table: &RwLock<PartitionLocationTable>,
        shuffle_key: &str,
        unique_ids: &[String],
    ) -> Vec<(String, Option<PartitionLocation>)> {
        let guard = table.read().unwrap_or_else(|p| p.into_inner());
        let shuffle_map = guard.get(shuffle_key);
        unique_ids
            .iter()
            .map(|uid| {
                let loc = shuffle_map.and_then(|m| m.get(uid)).cloned();
                (uid.clone(), loc)
            })
            .collect()
    }

    fn remove_partitions<S: AsRef<str>>(
        table: &RwLock<PartitionLocationTable>,
        shuffle_key: &str,
        unique_ids: &[S],
    ) -> (HashMap<String, i32>, i32) {
        let mut guard = table.write().unwrap_or_else(|p| p.into_inner());
        let Some(partition_map) = guard.get_mut(shuffle_key) else {
            return (HashMap::new(), 0);
        };
        let mut loc_map: HashMap<String, i32> = HashMap::new();
        let mut num_slots_released: i32 = 0;
        for id in unique_ids {
            if let Some(loc) = partition_map.remove(id.as_ref()) {
                num_slots_released += 1;
                *loc_map
                    .entry(loc.storage_info.mount_point.clone())
                    .or_insert(0) += 1;
            }
        }
        (loc_map, num_slots_released)
    }
}

impl fmt::Display for WorkerPartitionLocationInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let primaries = self
            .primary_partition_locations
            .read()
            .unwrap_or_else(|p| p.into_inner());
        let replicas = self
            .replica_partition_locations
            .read()
            .unwrap_or_else(|p| p.into_inner());
        write!(
            f,
            "\n Partition Location Info:\n primary: {:?}\n replica: {:?}\n",
            *primaries, *replicas
        )
    }
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_code_wire_discriminants_and_round_trip() {
        let key_codes = [
            (StatusCode::Success, 0, "SUCCESS"),
            (StatusCode::PartialSuccess, 1, "PARTIAL_SUCCESS"),
            (StatusCode::RequestFailed, 2, "REQUEST_FAILED"),
            (StatusCode::MapEnded, 15, "MAP_ENDED"),
            (StatusCode::StageEnded, 16, "STAGE_ENDED"),
            (
                StatusCode::PushDataFailNonCriticalCausePrimary,
                17,
                "PUSH_DATA_FAIL_NON_CRITICAL_CAUSE_PRIMARY",
            ),
            (StatusCode::HardSplit, 21, "HARD_SPLIT"),
            (StatusCode::SoftSplit, 22, "SOFT_SPLIT"),
            (StatusCode::WorkerShutdown, 25, "WORKER_SHUTDOWN"),
            (
                StatusCode::PushDataSuccessPrimaryCongested,
                30,
                "PUSH_DATA_SUCCESS_PRIMARY_CONGESTED",
            ),
            (
                StatusCode::PushDataSuccessReplicaCongested,
                31,
                "PUSH_DATA_SUCCESS_REPLICA_CONGESTED",
            ),
            (StatusCode::NoSplit, 54, "NO_SPLIT"),
            (StatusCode::WorkerUnresponsive, 55, "WORKER_UNRESPONSIVE"),
            (
                StatusCode::ReadReducerPartitionEndFailed,
                56,
                "READ_REDUCER_PARTITION_END_FAILED",
            ),
        ];

        for (code, expected_val, expected_name) in key_codes {
            assert_eq!(code.value(), expected_val);
            assert_eq!(code.as_i32(), i32::from(expected_val));
            assert_eq!(code.name(), expected_name);
            assert_eq!(code.to_string(), expected_name);
            assert_eq!(StatusCode::from_u8(expected_val), Some(code));
            assert_eq!(StatusCode::from_i32(i32::from(expected_val)), Ok(code));
        }

        // Every value 0..=56 must resolve cleanly and round-trip.
        for v in 0_u8..=56 {
            let code = StatusCode::from_u8(v).expect("valid status code");
            assert_eq!(code.value(), v);
            assert_eq!(StatusCode::try_from(v), Ok(code));
            assert_eq!(StatusCode::try_from(i32::from(v)), Ok(code));
        }

        // Out-of-range and unassigned values must fail.
        for invalid in [-1, 57, 128, 255, 256, 1000] {
            assert!(StatusCode::from_i32(invalid).is_err());
        }
    }

    #[test]
    fn partition_type_split_mode_and_compression_codec() {
        assert_eq!(PartitionType::Reduce.value(), 0);
        assert_eq!(PartitionType::Map.value(), 1);
        assert_eq!(PartitionType::from_i32(0), Ok(PartitionType::Reduce));
        assert_eq!(PartitionType::from_i32(1), Ok(PartitionType::Map));
        assert!(PartitionType::from_i32(2).is_err());
        assert_eq!(
            PartitionType::from_i32_or_default(99),
            PartitionType::Reduce
        );
        assert_eq!("map".parse::<PartitionType>(), Ok(PartitionType::Map));

        assert_eq!(PartitionSplitMode::Soft.value(), 0);
        assert_eq!(PartitionSplitMode::Hard.value(), 1);
        assert_eq!(
            PartitionSplitMode::from_i32_or_default(99),
            PartitionSplitMode::Soft
        );
        assert_eq!(
            PartitionSplitMode::Hard.to_string(),
            "ShuffleSplitMode{value=HARD}"
        );
        assert_eq!(
            "hard".parse::<PartitionSplitMode>(),
            Ok(PartitionSplitMode::Hard)
        );

        assert_eq!("lz4".parse::<CompressionCodec>(), Ok(CompressionCodec::Lz4));
        assert_eq!(
            "ZSTD".parse::<CompressionCodec>(),
            Ok(CompressionCodec::Zstd)
        );
        assert_eq!(
            "NONE".parse::<CompressionCodec>(),
            Ok(CompressionCodec::None)
        );
        assert!("SNAPPY".parse::<CompressionCodec>().is_err());
    }

    #[test]
    fn storage_info_bitmasks_and_pb_round_trip() {
        assert_eq!(StorageInfo::MEMORY_MASK, 0b1);
        assert_eq!(StorageInfo::LOCAL_DISK_MASK, 0b10);
        assert_eq!(StorageInfo::HDFS_MASK, 0b100);
        assert_eq!(StorageInfo::OSS_MASK, 0b1000);
        assert_eq!(StorageInfo::S3_MASK, 0b10000);
        assert_eq!(StorageInfo::ALL_TYPES_AVAILABLE_MASK, 0);

        // ALL_TYPES_AVAILABLE_MASK (0) enables every tier.
        for t in StorageType::ALL {
            assert!(StorageInfo::is_available(
                t,
                StorageInfo::ALL_TYPES_AVAILABLE_MASK
            ));
        }

        let mask = StorageInfo::get_available_types(&[StorageType::Memory, StorageType::Ssd]);
        assert_eq!(
            mask,
            StorageInfo::MEMORY_MASK | StorageInfo::LOCAL_DISK_MASK
        );
        assert!(StorageInfo::memory_available_mask(mask));
        assert!(StorageInfo::local_disk_available_mask(mask));
        assert!(!StorageInfo::hdfs_available_mask(mask));
        assert!(!StorageInfo::s3_available_mask(mask));
        assert!(!StorageInfo::oss_available_mask(mask));

        assert!(StorageInfo::hdfs_only_mask(StorageInfo::HDFS_MASK));
        assert!(StorageInfo::s3_only_mask(StorageInfo::S3_MASK));
        assert!(StorageInfo::oss_only_mask(StorageInfo::OSS_MASK));
        assert!(!StorageInfo::s3_only_mask(
            StorageInfo::S3_MASK | StorageInfo::MEMORY_MASK
        ));

        assert!(StorageType::Hdfs.is_dfs());
        assert!(StorageType::S3.is_dfs());
        assert!(StorageType::Oss.is_dfs());
        assert!(!StorageType::Memory.is_dfs());
        assert!(!StorageType::Hdd.is_dfs());
        assert!(!StorageType::Ssd.is_dfs());
        assert!(StorageInfo::validate("S3"));
        assert!(!StorageInfo::validate("s3"));

        let info = StorageInfo::new(
            StorageType::S3,
            "s3://bucket/celeborn",
            true,
            "s3://bucket/celeborn/app-1/0/3-0-0",
            StorageInfo::S3_MASK,
            8192,
            vec![0, 4096, 8192],
        );
        let pb = info.to_pb();
        let decoded = StorageInfo::from_pb(&pb).expect("valid pb storage info");
        assert_eq!(decoded, info);
    }

    #[test]
    fn partition_location_formatting_identity_and_bitmap_serde() {
        let mut bitmap = RoaringBitmap::new();
        bitmap.insert(0);
        bitmap.insert(7);
        bitmap.insert(42);

        let replica = PartitionLocation::new(
            5,
            2,
            "10.0.0.2",
            9091,
            9092,
            9093,
            9094,
            PartitionMode::Replica,
        );
        let primary = PartitionLocation::with_details(
            5,
            2,
            "10.0.0.1",
            9091,
            9092,
            9093,
            9094,
            PartitionMode::Primary,
            Some(replica.clone()),
            StorageInfo::with_mount_point(
                "/mnt/disk1",
                StorageType::Ssd,
                StorageInfo::LOCAL_DISK_MASK,
            ),
            bitmap.clone(),
        );

        assert_eq!(primary.unique_id(), "5-2");
        assert_eq!(primary.file_name(), "5-2-0");
        assert_eq!(replica.file_name(), "5-2-1");
        assert_eq!(
            PartitionLocation::file_name_for("5-2", PartitionMode::Replica),
            "5-2-1"
        );
        assert_eq!(PartitionLocation::split_unique_id("5-2"), Ok((5, 2)));
        assert_eq!(primary.host_and_fetch_port(), "10.0.0.1:9093");
        assert_eq!(primary.host_and_push_port(), "10.0.0.1:9092");
        assert!(primary.has_peer());
        assert_eq!(
            primary.worker().to_unique_id(),
            "10.0.0.1:9091:9092:9093:9094"
        );

        // Equality matches Java PartitionLocation.equals (identity without mutable metadata).
        let primary_bare = PartitionLocation::new(
            5,
            2,
            "10.0.0.1",
            9091,
            9092,
            9093,
            9999,
            PartitionMode::Replica,
        );
        assert_eq!(primary, primary_bare);
        assert!(!primary.full_eq(&primary_bare));

        // JSON serde preserves RoaringBitmap.
        let json = serde_json::to_string(&primary).expect("serialize partition location");
        let parsed: PartitionLocation =
            serde_json::from_str(&json).expect("deserialize partition location");
        assert!(primary.full_eq(&parsed));
        assert_eq!(parsed.map_id_bitmap, bitmap);
    }

    #[test]
    fn constants_and_exit_kinds() {
        assert_eq!(RpcNameConstants::MASTER_SYS, "Master");
        assert_eq!(RpcNameConstants::MASTER_EP, "MasterEndpoint");
        assert_eq!(RpcNameConstants::WORKER_SYS, "Worker");
        assert_eq!(RpcNameConstants::WORKER_EP, "WorkerEndpoint");
        assert_eq!(
            RpcNameConstants::WORKER_INTERNAL_EP,
            "WorkerInternalEndpoint"
        );
        assert_eq!(TransportModuleConstants::PUSH_MODULE, "push");
        assert_eq!(TransportModuleConstants::REPLICATE_MODULE, "replicate");
        assert_eq!(TransportModuleConstants::FETCH_MODULE, "fetch");
        assert_eq!(TransportModuleConstants::RPC_SERVICE_MODULE, "rpc_service");
        assert_eq!(TransportModuleConstants::WILDCARD_BIND_ADDRESS, None);

        assert_eq!(CelebornExitKind::ExitImmediately.value(), 0);
        assert_eq!(CelebornExitKind::WorkerGracefulShutdown.value(), 1);
        assert_eq!(CelebornExitKind::WorkerDecommission.value(), 2);
        assert_eq!(
            CelebornExitKind::from_i32(2),
            Ok(CelebornExitKind::WorkerDecommission)
        );
        assert!(CelebornExitKind::from_i32(3).is_err());
    }

    #[test]
    fn user_identifier_parse_and_display() {
        let uid = UserIdentifier::new("tenant-a", "alice").expect("valid user");
        assert_eq!(uid.to_string(), "`tenant-a`.`alice`");
        assert_eq!(UserIdentifier::parse(&uid.to_string()), Ok(uid.clone()));
        assert_eq!(
            uid.to_map().get("tenantId").map(String::as_str),
            Some("tenant-a")
        );
        assert_eq!(uid.to_map().get("name").map(String::as_str), Some("alice"));

        // Greedy matching mirrors Scala regex ^`(.+)`\.`(.+)`$.
        let tricky = UserIdentifier::parse("`a`.`b`.`c`").expect("greedy parse");
        assert_eq!(tricky.tenant_id, "a`.`b");
        assert_eq!(tricky.name, "c");

        assert!(UserIdentifier::new("", "alice").is_err());
        assert!(UserIdentifier::new("t", "").is_err());
        assert!(UserIdentifier::parse("``.``").is_err());
        assert!(UserIdentifier::parse("`a`.``").is_err());
        assert!(UserIdentifier::parse("no-backticks").is_err());
        assert!(UserIdentifier::parse("`a`.`b`\n").is_err());
    }

    #[test]
    fn resource_consumption_and_quotas() {
        let mut a = ResourceConsumption::new(1024, 2, 2048, 1);
        a.sub_resource_consumptions
            .insert("app-1".to_string(), ResourceConsumption::new(1024, 2, 0, 0));
        let b = ResourceConsumption::new(512, 1, 1024, 3);
        let sum = a.add(&b);
        assert_eq!(sum, ResourceConsumption::new(1536, 3, 3072, 4));
        assert_eq!(sum.subtract(&b), ResourceConsumption::new(1024, 2, 2048, 1));

        let mut other_subs = HashMap::new();
        other_subs.insert("app-1".to_string(), ResourceConsumption::new(100, 1, 0, 0));
        other_subs.insert("app-2".to_string(), ResourceConsumption::new(200, 2, 0, 0));
        let merged = a.add_sub_resource_consumptions(&other_subs);
        assert_eq!(merged["app-1"], ResourceConsumption::new(1124, 3, 0, 0));
        assert_eq!(merged["app-2"], ResourceConsumption::new(200, 2, 0, 0));

        assert_eq!(StorageQuota::default(), StorageQuota::DEFAULT_QUOTA);
        assert_eq!(StorageQuota::DEFAULT_QUOTA.disk_bytes_written, i64::MAX);

        let utq = UserTrafficQuota::new(1000, 500);
        assert_eq!(utq.user_produce_speed_high_watermark, 1000);
        let wtq = WorkerTrafficQuota::new(10_000, 5_000, 2000, 1000);
        assert_eq!(wtq.disk_buffer_low_watermark, 5_000);

        let tags = WorkerTagsMeta::new("rack=r1", true);
        assert_eq!(
            tags.to_string(),
            "WorkerTagsMeta[tagsExpr=rack=r1, preferClientTagExp=true]"
        );
    }

    #[test]
    fn disk_status_time_window_device_and_disk_info() {
        assert_eq!(DiskStatus::Healthy.to_metric(), "Healthy");
        assert_eq!(
            DiskStatus::ReadOrWriteFailure.to_metric(),
            "ReadOrWriteFailure"
        );
        assert_eq!(DiskStatus::IoHang.to_metric(), "IoHang");
        assert_eq!(DiskStatus::HighDiskUsage.to_metric(), "HighDiskUsage");
        assert_eq!(DiskStatus::CriticalError.to_metric(), "CriticalError");

        let tw = TimeWindow::new(2, 2);
        tw.update(100);
        assert_eq!(tw.get_average(), 0); // below min_window_count=2
        tw.update(100);
        tw.update(300);
        assert_eq!(tw.get_average(), 200);
        tw.update(500);
        tw.update(700);
        assert_eq!(tw.get_average(), 400); // (400 + 1200) / 4

        // Mount point boundary check.
        let mounts = ["/", "/mnt/disk1", "/mnt/disk10"];
        assert_eq!(
            DeviceInfo::get_mount_point("/mnt/disk10/celeborn", mounts),
            "/mnt/disk10"
        );
        assert_eq!(
            DeviceInfo::get_mount_point("/mnt/disk1/celeborn", mounts),
            "/mnt/disk1"
        );
        assert_eq!(
            DeviceInfo::get_mount_point("/mnt/disk11/celeborn", mounts),
            "/"
        );
        assert_eq!(
            DeviceInfo::get_mount_point("/mnt/disk1", mounts),
            "/mnt/disk1"
        );

        // Pure device & disk info parsing.
        let df_out = "Filesystem Size Used Avail Use% Mounted on\n/dev/nvme0n1p1 1T 0 1T 0% /mnt/disk1\n/dev/vdb1 1T 0 1T 0% /mnt/disk2\n";
        let sys_blocks = "nvme0n1 vda vdb";
        let working_dirs = vec![
            (
                PathBuf::from("/mnt/disk1/celeborn"),
                100_i64 * 1024 * 1024,
                2,
                StorageType::Ssd,
            ),
            (
                PathBuf::from("/mnt/disk2/celeborn"),
                200_i64 * 1024 * 1024,
                1,
                StorageType::Hdd,
            ),
        ];
        let (devices, disks) =
            DeviceInfo::parse_device_and_disk_infos(&working_dirs, df_out, sys_blocks, 4, 1, 1);
        assert_eq!(devices.len(), 2);
        assert!(devices["nvme0n1"].device_stat_available);
        assert_eq!(disks["/mnt/disk1"].storage_type, StorageType::Ssd);
        assert_eq!(disks["/mnt/disk2"].storage_type, StorageType::Hdd);

        // DiskInfo slot allocation & release.
        let mut disk = DiskInfo::new("/mnt/disk1", 1024, 0, 0, 0);
        assert!(disk.is_healthy());
        disk.allocate_slots("app-1-0", 3);
        disk.allocate_slots("app-1-1", 2);
        assert_eq!(disk.active_slots, 5);
        assert_eq!(disk.application_allocations.get("app-1"), Some(&5));
        disk.release_slots("app-1-0", 1);
        assert_eq!(disk.active_slots, 4);
        disk.release_all_slots_for_shuffle("app-1-0");
        assert_eq!(disk.active_slots, 2);
        assert_eq!(disk.application_allocations.get("app-1"), Some(&2));
        disk.release_all_slots_for_shuffle("app-1-1");
        assert_eq!(disk.active_slots, 0);
        assert!(!disk.application_allocations.contains_key("app-1"));
    }

    #[test]
    fn worker_status_event_and_worker_info() {
        let status = WorkerStatus::from_state(pb_worker_status::State::InDecommission, 12345);
        assert_eq!(
            status.state(),
            Some(pb_worker_status::State::InDecommission)
        );
        assert_eq!(status.state_start_time(), 12345);

        let mut event = WorkerEventInfo::from_event_type(WorkerEventType::Decommission, 100);
        assert!(event.is_same_event(WorkerEventType::Decommission as i32));
        assert_eq!(event.event_type(), Some(WorkerEventType::Decommission));
        event.set_event_start_time(200);
        assert_eq!(event.event_start_time(), 200);

        // IPv4 and IPv6 uniqueId parsing.
        let w = WorkerInfo::from_unique_id("127.0.0.1:9091:9092:9093:9094").expect("ipv4");
        assert_eq!(w.to_unique_id(), "127.0.0.1:9091:9092:9093:9094");
        assert_eq!(w.network_location, DEFAULT_NETWORK_LOCATION);
        assert!(!w.has_interruption_notice());

        let w_v6 = WorkerInfo::from_unique_id("[::1]:9091:9092:9093:9094").expect("ipv6");
        assert_eq!(w_v6.host, "[::1]");
        assert_eq!(w_v6.replicate_port, 9094);

        let mut w2 = WorkerInfo::with_internal_port("127.0.0.1", 9091, 9092, 9093, 9094, 9095);
        assert_eq!(w, w2); // internal_port excluded from equality
        assert!(w2.readable_address().ends_with(":InternalPort:9095"));

        let mut new_disks = HashMap::new();
        let mut d1 = DiskInfo::new("/mnt/d1", 1000, 10, 20, 3);
        d1.total_space = 2000;
        new_disks.insert("/mnt/d1".to_string(), d1);
        w2.update_then_get_disk_infos(new_disks, Some(100));
        assert!(w2.has_disk());
        assert_eq!(w2.total_slots(), 20);
        assert_eq!(w2.total_available_slots(), 10);
        assert_eq!(w2.used_slots(), 3);
    }

    #[test]
    fn worker_partition_location_info_lifecycle() {
        let info = WorkerPartitionLocationInfo::new();
        assert!(info.is_empty());

        let mut p1 = PartitionLocation::new(
            0,
            0,
            "127.0.0.1",
            9091,
            9092,
            9093,
            9094,
            PartitionMode::Primary,
        );
        p1.storage_info.mount_point = "/mnt/disk1".to_string();
        let mut p2 = PartitionLocation::new(
            1,
            0,
            "127.0.0.1",
            9091,
            9092,
            9093,
            9094,
            PartitionMode::Primary,
        );
        p2.storage_info.mount_point = "/mnt/disk1".to_string();

        info.add_primary_partitions("app-1-0", vec![p1.clone(), p2.clone()]);
        assert!(info.contains_shuffle("app-1-0"));
        assert!(!info.empty_shuffle("app-1-0"));
        assert!(!info.is_empty());
        assert_eq!(info.get_primary_location("app-1-0", "0-0"), Some(p1));

        let (freed_per_disk, total_freed) =
            info.remove_primary_partitions("app-1-0", &["0-0", "1-0", "missing"]);
        assert_eq!(total_freed, 2);
        assert_eq!(freed_per_disk.get("/mnt/disk1"), Some(&2));
        assert!(info.empty_shuffle("app-1-0"));
        assert!(info.is_empty());

        info.remove_shuffle("app-1-0");
        assert!(!info.contains_shuffle("app-1-0"));
    }
}
