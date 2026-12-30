//! Bidirectional protobuf serialization/deserialization helpers mirroring
//! `org.apache.celeborn.common.util.PbSerDeUtils`.
//!
//! Covers:
//! - Portable `RoaringBitmap` encoding/decoding (`mapIdBitmap` in `PbPartitionLocation`,
//!   `PbPackedPartitionLocations`, and `PbCommitFilesResponse`)
//! - `PbPackedPartitionLocationsPair` and `PbPackedWorkerResource` packing/unpacking
//! - `PbStorageInfo`, `PbPartitionLocation`, `PbWorkerResource`
//! - `PbDiskInfo`, `PbWorkerInfo`, `PbUserIdentifier`, `PbResourceConsumption`
//! - `PbWorkerStatus`, `PbWorkerEventInfo`, `PbApplicationMeta`, `PbApplicationInfo`
//! - `PbFileInfo`, `PbFileInfoMap`, `PbDiskFileInfo`, `PbSortedShuffleFileSet`, `PbStoreVersion`
//! - `PbFailedBatches`, `PbLocationPushFailedBatches`

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use prost::Message;
use roaring::RoaringBitmap;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::proto::domain::{
    parse_colon_separated_host_ports, ApplicationInfo, ApplicationMeta, DiskInfo, DiskStatus,
    DomainError, PartitionLocation, PartitionMode, ResourceConsumption, StorageInfo, StorageType,
    UserIdentifier, WorkerEventInfo, WorkerInfo, WorkerStatus,
};
use crate::proto::file_meta::{
    decode_file_info_map, encode_file_info_map, DiskFileInfo, FileMetaError,
};
use crate::proto::pb::{
    pb_partition_location, PbApplicationInfo, PbApplicationMeta, PbChunkOffsets, PbDiskFileInfo,
    PbDiskInfo, PbFailedBatches, PbFileInfo, PbLocationPushFailedBatches,
    PbPackedPartitionLocations, PbPackedPartitionLocationsPair, PbPackedWorkerResource,
    PbPartitionLocation, PbResourceConsumption, PbSortedShuffleFileSet, PbStorageInfo,
    PbStoreVersion, PbUserIdentifier, PbWorkerEventInfo, PbWorkerInfo, PbWorkerResource,
    PbWorkerStatus,
};

/// Pair of `(primary_locations, replica_locations)` assigned to a single worker.
pub type PartitionLocationsPair = (Vec<PartitionLocation>, Vec<PartitionLocation>);

/// Mapping from [`WorkerInfo`] to `(primary_locations, replica_locations)`,
/// matching `ControlMessages.WorkerResource`.
///
/// Keyed internally by [`WorkerInfo::to_unique_id`] so callers avoid
/// `clippy::mutable_key_type` warnings on [`WorkerInfo`]'s interior-mutable disk metrics.
#[derive(Debug, Clone, Default)]
pub struct WorkerResource {
    entries: HashMap<String, (WorkerInfo, PartitionLocationsPair)>,
}

impl WorkerResource {
    /// Creates an empty `WorkerResource`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates an empty `WorkerResource` with at least the specified capacity.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            entries: HashMap::with_capacity(capacity),
        }
    }

    /// Inserts or replaces the `(primaries, replicas)` allocation for `worker`.
    pub fn insert(
        &mut self,
        worker: WorkerInfo,
        primaries: Vec<PartitionLocation>,
        replicas: Vec<PartitionLocation>,
    ) {
        let key = worker.to_unique_id();
        self.entries.insert(key, (worker, (primaries, replicas)));
    }

    /// Looks up `(primaries, replicas)` for `worker`.
    pub fn get(&self, worker: &WorkerInfo) -> Option<&PartitionLocationsPair> {
        self.entries
            .get(&worker.to_unique_id())
            .map(|(_, locs)| locs)
    }

    /// Looks up `(worker_info, (primaries, replicas))` by worker unique ID string.
    pub fn get_by_unique_id(
        &self,
        unique_id: &str,
    ) -> Option<&(WorkerInfo, PartitionLocationsPair)> {
        self.entries.get(unique_id)
    }

    /// Returns the number of workers in this resource map.
    #[inline]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns `true` if no workers are present.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Iterates over `(&WorkerInfo, &(primaries, replicas))` entries.
    pub fn iter(&self) -> impl Iterator<Item = (&WorkerInfo, &PartitionLocationsPair)> {
        self.entries.values().map(|(w, locs)| (w, locs))
    }

    /// Iterates over all [`WorkerInfo`] keys.
    pub fn workers(&self) -> impl Iterator<Item = &WorkerInfo> {
        self.entries.values().map(|(w, _)| w)
    }
}

impl PartialEq for WorkerResource {
    fn eq(&self, other: &Self) -> bool {
        self.entries == other.entries
    }
}

impl Eq for WorkerResource {}

/// Global flag mirroring `PbSerDeUtils.masterPersistWorkerNetworkLocation`.
static MASTER_PERSIST_WORKER_NETWORK_LOCATION: AtomicBool = AtomicBool::new(false);

/// Errors returned when converting between Celeborn protobuf wire messages and domain types.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum PbSerDeError {
    /// Failed to decode a protobuf payload from wire bytes.
    #[error("protobuf decode error: {0}")]
    Decode(#[from] prost::DecodeError),

    /// Domain validation failed (unknown enum discriminant, invalid user/worker ID, etc.).
    #[error("domain conversion error: {0}")]
    Domain(#[from] DomainError),

    /// File metadata conversion or recovery decoding failed.
    #[error("file metadata conversion error: {0}")]
    FileMeta(#[from] FileMetaError),

    /// Portable `RoaringBitmap` serialization or deserialization failed.
    #[error("roaring bitmap codec error: {0}")]
    RoaringBitmap(String),

    /// `PbPackedPartitionLocationsPair` or `PbPackedPartitionLocations` failed structural validation.
    #[error("invalid packed partition locations: {0}")]
    InvalidPackedLocations(String),

    /// A required nested protobuf submessage was absent.
    #[error("missing required protobuf field: {0}")]
    MissingField(&'static str),
}

// ---------------------------------------------------------------------------
// LocationPushFailedBatches (org.apache.celeborn.common.write.LocationPushFailedBatches)
// ---------------------------------------------------------------------------

/// Tracks failed batch IDs per `mapId-attemptId` for a partition location.
///
/// Mirrors `org.apache.celeborn.common.write.LocationPushFailedBatches`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct LocationPushFailedBatches {
    /// Mapping from `"<mapId>-<attemptId>"` to the set of failed batch IDs.
    pub failed_batches: HashMap<String, HashSet<i32>>,
}

impl LocationPushFailedBatches {
    /// Creates an empty `LocationPushFailedBatches`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Formats the attempt key `"<mapId>-<attemptId>"`, matching `Utils.makeAttemptKey`.
    #[inline]
    pub fn make_attempt_key(map_id: i32, attempt_id: i32) -> String {
        format!("{map_id}-{attempt_id}")
    }

    /// Records a failed batch ID for `(map_id, attempt_id)`.
    pub fn add_failed_batch(&mut self, map_id: i32, attempt_id: i32, batch_id: i32) {
        self.failed_batches
            .entry(Self::make_attempt_key(map_id, attempt_id))
            .or_default()
            .insert(batch_id);
    }

    /// Returns `true` if `(map_id, attempt_id, batch_id)` was recorded as failed.
    pub fn contains(&self, map_id: i32, attempt_id: i32, batch_id: i32) -> bool {
        self.failed_batches
            .get(&Self::make_attempt_key(map_id, attempt_id))
            .is_some_and(|batches| batches.contains(&batch_id))
    }

    /// Merges all failed batches from `other` into `self`.
    pub fn merge(&mut self, other: &Self) {
        for (attempt_key, batches) in &other.failed_batches {
            self.failed_batches
                .entry(attempt_key.clone())
                .or_default()
                .extend(batches.iter().copied());
        }
    }
}

impl fmt::Display for LocationPushFailedBatches {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "LocationPushFailedBatches{{failedBatches=")?;
        let mut keys: Vec<&String> = self.failed_batches.keys().collect();
        keys.sort();
        for key in keys {
            if let Some(batches) = self.failed_batches.get(key) {
                let mut sorted_batches: Vec<i32> = batches.iter().copied().collect();
                sorted_batches.sort_unstable();
                let joined = sorted_batches
                    .iter()
                    .map(i32::to_string)
                    .collect::<Vec<_>>()
                    .join(",");
                write!(f, "failed attemptKey:{key} fail batch Ids:{joined}")?;
            }
        }
        write!(f, "}}")
    }
}

// ---------------------------------------------------------------------------
// Global network-location persistence toggle
// ---------------------------------------------------------------------------

/// Sets whether `from_pb_worker_info` / `to_pb_worker_info` include `network_location`.
///
/// Mirrors `PbSerDeUtils.setMasterPersistWorkerNetworkLocation`.
#[inline]
pub fn set_master_persist_worker_network_location(persist: bool) {
    MASTER_PERSIST_WORKER_NETWORK_LOCATION.store(persist, Ordering::Release);
}

/// Returns whether `from_pb_worker_info` / `to_pb_worker_info` include `network_location`.
#[inline]
pub fn master_persist_worker_network_location() -> bool {
    MASTER_PERSIST_WORKER_NETWORK_LOCATION.load(Ordering::Acquire)
}

// ---------------------------------------------------------------------------
// Portable RoaringBitmap serialization
// ---------------------------------------------------------------------------

/// Serializes a [`RoaringBitmap`] in the portable Roaring Format Specification.
///
/// Matches `Utils.roaringBitmapToByteString`: returns empty [`Bytes`] when the bitmap
/// is empty, otherwise writes the portable binary representation compatible with Java
/// `org.roaringbitmap.RoaringBitmap`.
pub fn roaring_bitmap_to_bytes(bitmap: &RoaringBitmap) -> Result<Bytes, PbSerDeError> {
    if bitmap.is_empty() {
        return Ok(Bytes::new());
    }
    let mut buf = Vec::with_capacity(bitmap.serialized_size());
    bitmap
        .serialize_into(&mut buf)
        .map_err(|err| PbSerDeError::RoaringBitmap(err.to_string()))?;
    Ok(Bytes::from(buf))
}

/// Deserializes a portable [`RoaringBitmap`] from wire bytes.
///
/// Matches `Utils.byteStringToRoaringBitmap`: empty bytes yield an empty [`RoaringBitmap`].
pub fn bytes_to_roaring_bitmap(bytes: &[u8]) -> Result<RoaringBitmap, PbSerDeError> {
    if bytes.is_empty() {
        return Ok(RoaringBitmap::new());
    }
    let mut slice = bytes;
    let bitmap = RoaringBitmap::deserialize_from(&mut slice)
        .map_err(|err| PbSerDeError::RoaringBitmap(err.to_string()))?;
    if !slice.is_empty() {
        return Err(PbSerDeError::RoaringBitmap(format!(
            "unexpected {} trailing bytes after RoaringBitmap payload",
            slice.len()
        )));
    }
    Ok(bitmap)
}

/// Converts a map of `partitionUniqueId -> RoaringBitmap` to protobuf `map<string, bytes>`
/// (used by `PbCommitFilesResponse.mapIdBitmap`).
pub fn to_pb_map_id_bitmap(
    map: &HashMap<String, RoaringBitmap>,
) -> Result<HashMap<String, Bytes>, PbSerDeError> {
    let mut out = HashMap::with_capacity(map.len());
    for (key, bitmap) in map {
        out.insert(key.clone(), roaring_bitmap_to_bytes(bitmap)?);
    }
    Ok(out)
}

/// Converts a protobuf `map<string, bytes>` (`PbCommitFilesResponse.mapIdBitmap`) into
/// `partitionUniqueId -> RoaringBitmap`.
pub fn from_pb_map_id_bitmap(
    map: &HashMap<String, Bytes>,
) -> Result<HashMap<String, RoaringBitmap>, PbSerDeError> {
    let mut out = HashMap::with_capacity(map.len());
    for (key, bytes) in map {
        out.insert(key.clone(), bytes_to_roaring_bitmap(bytes)?);
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// SortedShuffleFileSet & StoreVersion (crash recovery metadata)
// ---------------------------------------------------------------------------

/// Decodes a [`PbSortedShuffleFileSet`] protobuf payload into a set of sorted shuffle file paths.
///
/// Mirrors `PbSerDeUtils.fromPbSortedShuffleFileSet`.
pub fn from_pb_sorted_shuffle_file_set(data: &[u8]) -> Result<HashSet<String>, PbSerDeError> {
    let pb = PbSortedShuffleFileSet::decode(data)?;
    Ok(pb.files.into_iter().collect())
}

/// Encodes sorted shuffle file paths into [`PbSortedShuffleFileSet`] protobuf bytes.
///
/// Mirrors `PbSerDeUtils.toPbSortedShuffleFileSet`.
pub fn to_pb_sorted_shuffle_file_set<I, S>(files: I) -> Vec<u8>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let files = files.into_iter().map(|s| s.as_ref().to_string()).collect();
    PbSortedShuffleFileSet { files }.encode_to_vec()
}

/// Decodes a [`PbStoreVersion`] protobuf payload into `(major, minor)`.
///
/// Mirrors `PbSerDeUtils.fromPbStoreVersion`.
pub fn from_pb_store_version(data: &[u8]) -> Result<(i32, i32), PbSerDeError> {
    let pb = PbStoreVersion::decode(data)?;
    Ok((pb.major, pb.minor))
}

/// Encodes `(major, minor)` into [`PbStoreVersion`] protobuf bytes.
///
/// Mirrors `PbSerDeUtils.toPbStoreVersion`.
pub fn to_pb_store_version(major: i32, minor: i32) -> Vec<u8> {
    PbStoreVersion { major, minor }.encode_to_vec()
}

// ---------------------------------------------------------------------------
// PbStorageInfo
// ---------------------------------------------------------------------------

/// Converts [`PbStorageInfo`] into domain [`StorageInfo`].
#[inline]
pub fn from_pb_storage_info(pb: &PbStorageInfo) -> Result<StorageInfo, PbSerDeError> {
    Ok(StorageInfo::from_pb(pb)?)
}

/// Converts an optional [`PbStorageInfo`] into domain [`StorageInfo`], defaulting to
/// [`StorageInfo::default()`] when `None` (matching proto3 default instance semantics).
#[inline]
pub fn from_pb_storage_info_opt(pb: Option<&PbStorageInfo>) -> Result<StorageInfo, PbSerDeError> {
    match pb {
        Some(pb) => from_pb_storage_info(pb),
        None => Ok(StorageInfo::default()),
    }
}

/// Converts domain [`StorageInfo`] into [`PbStorageInfo`].
#[inline]
pub fn to_pb_storage_info(storage_info: &StorageInfo) -> PbStorageInfo {
    storage_info.to_pb()
}

// ---------------------------------------------------------------------------
// PbDiskInfo
// ---------------------------------------------------------------------------

/// Converts [`PbDiskInfo`] into domain [`DiskInfo`].
///
/// Mirrors `PbSerDeUtils.fromPbDiskInfo`.
pub fn from_pb_disk_info(pb: &PbDiskInfo) -> Result<DiskInfo, PbSerDeError> {
    let status = DiskStatus::from_i32(pb.status)?;
    let storage_type = StorageType::from_i32(pb.storage_type)?;
    let mut disk_info = DiskInfo::new(
        pb.mount_point.clone(),
        pb.usable_space,
        pb.avg_flush_time,
        pb.avg_fetch_time,
        pb.used_slots,
    );
    disk_info
        .set_status(status)
        .set_total_space(pb.total_space)
        .set_storage_type(storage_type);
    Ok(disk_info)
}

/// Converts domain [`DiskInfo`] into [`PbDiskInfo`].
///
/// Mirrors `PbSerDeUtils.toPbDiskInfo`.
pub fn to_pb_disk_info(disk_info: &DiskInfo) -> PbDiskInfo {
    PbDiskInfo {
        mount_point: disk_info.mount_point.clone(),
        usable_space: disk_info.actual_usable_space,
        avg_flush_time: disk_info.avg_flush_time,
        used_slots: disk_info.active_slots,
        status: disk_info.status.as_i32(),
        avg_fetch_time: disk_info.avg_fetch_time,
        storage_type: disk_info.storage_type.value(),
        total_space: disk_info.total_space,
    }
}

// ---------------------------------------------------------------------------
// PbFileInfo / PbDiskFileInfo / PbFileInfoMap (crash recovery)
// ---------------------------------------------------------------------------

/// Converts [`PbFileInfo`] into [`DiskFileInfo`].
///
/// Mirrors `PbSerDeUtils.fromPbFileInfo(PbFileInfo)`.
#[inline]
pub fn from_pb_file_info(pb: &PbFileInfo) -> Result<DiskFileInfo, PbSerDeError> {
    Ok(DiskFileInfo::from_pb(pb)?)
}

/// Converts [`PbFileInfo`] into [`DiskFileInfo`] with a pre-resolved [`UserIdentifier`].
///
/// Mirrors `PbSerDeUtils.fromPbFileInfo(PbFileInfo, UserIdentifier)`.
#[inline]
pub fn from_pb_file_info_with_user(
    pb: &PbFileInfo,
    user_identifier: UserIdentifier,
) -> Result<DiskFileInfo, PbSerDeError> {
    Ok(DiskFileInfo::from_pb_with_user(pb, user_identifier)?)
}

/// Converts [`DiskFileInfo`] into [`PbFileInfo`].
///
/// Mirrors `PbSerDeUtils.toPbFileInfo`.
#[inline]
pub fn to_pb_file_info(file_info: &DiskFileInfo) -> PbFileInfo {
    file_info.to_pb()
}

/// Converts [`PbDiskFileInfo`] into [`DiskFileInfo`].
#[inline]
pub fn from_pb_disk_file_info(pb: &PbDiskFileInfo) -> Result<DiskFileInfo, PbSerDeError> {
    Ok(DiskFileInfo::from_pb_disk_file_info(pb)?)
}

/// Converts [`DiskFileInfo`] into [`PbDiskFileInfo`].
#[inline]
pub fn to_pb_disk_file_info(file_info: &DiskFileInfo) -> PbDiskFileInfo {
    file_info.to_pb_disk_file_info()
}

/// Decodes [`PbFileInfoMap`] bytes into `fileName -> DiskFileInfo`, resolving map-partition
/// mount points when `mount_points` is provided.
///
/// Mirrors `PbSerDeUtils.fromPbFileInfoMap`.
#[inline]
pub fn from_pb_file_info_map(
    data: &[u8],
    mount_points: Option<&HashSet<String>>,
) -> Result<HashMap<String, DiskFileInfo>, PbSerDeError> {
    Ok(decode_file_info_map(data, mount_points)?)
}

/// Encodes `fileName -> DiskFileInfo` into [`PbFileInfoMap`] bytes.
///
/// Mirrors `PbSerDeUtils.toPbFileInfoMap`.
#[inline]
pub fn to_pb_file_info_map(file_info_map: &HashMap<String, DiskFileInfo>) -> Vec<u8> {
    encode_file_info_map(file_info_map)
}

// ---------------------------------------------------------------------------
// PbUserIdentifier
// ---------------------------------------------------------------------------

/// Converts [`PbUserIdentifier`] into domain [`UserIdentifier`].
///
/// Mirrors `PbSerDeUtils.fromPbUserIdentifier`.
#[inline]
pub fn from_pb_user_identifier(pb: &PbUserIdentifier) -> Result<UserIdentifier, PbSerDeError> {
    Ok(UserIdentifier::new(&pb.tenant_id, &pb.name)?)
}

/// Converts an optional [`PbUserIdentifier`] into domain [`UserIdentifier`].
#[inline]
pub fn from_pb_user_identifier_opt(
    pb: Option<&PbUserIdentifier>,
) -> Result<UserIdentifier, PbSerDeError> {
    let pb = pb.ok_or(PbSerDeError::MissingField("userIdentifier"))?;
    from_pb_user_identifier(pb)
}

/// Converts domain [`UserIdentifier`] into [`PbUserIdentifier`].
///
/// Mirrors `PbSerDeUtils.toPbUserIdentifier`.
#[inline]
pub fn to_pb_user_identifier(user_identifier: &UserIdentifier) -> PbUserIdentifier {
    PbUserIdentifier {
        tenant_id: user_identifier.tenant_id.clone(),
        name: user_identifier.name.clone(),
    }
}

// ---------------------------------------------------------------------------
// PbResourceConsumption
// ---------------------------------------------------------------------------

/// Converts [`PbResourceConsumption`] into domain [`ResourceConsumption`].
///
/// Mirrors `PbSerDeUtils.fromPbResourceConsumption`.
pub fn from_pb_resource_consumption(pb: &PbResourceConsumption) -> ResourceConsumption {
    ResourceConsumption::new(
        pb.disk_bytes_written,
        pb.disk_file_count,
        pb.hdfs_bytes_written,
        pb.hdfs_file_count,
    )
    .with_sub_resource_consumptions(from_pb_sub_resource_consumptions(
        &pb.sub_resource_consumptions,
    ))
}

/// Converts domain [`ResourceConsumption`] into [`PbResourceConsumption`].
///
/// Mirrors `PbSerDeUtils.toPbResourceConsumption`.
pub fn to_pb_resource_consumption(rc: &ResourceConsumption) -> PbResourceConsumption {
    PbResourceConsumption {
        disk_bytes_written: rc.disk_bytes_written,
        disk_file_count: rc.disk_file_count,
        hdfs_bytes_written: rc.hdfs_bytes_written,
        hdfs_file_count: rc.hdfs_file_count,
        sub_resource_consumptions: to_pb_sub_resource_consumptions(&rc.sub_resource_consumptions),
    }
}

/// Converts a map of `appId -> PbResourceConsumption` into `appId -> ResourceConsumption`.
///
/// Mirrors `PbSerDeUtils.fromPbSubResourceConsumptions`.
pub fn from_pb_sub_resource_consumptions(
    pb: &HashMap<String, PbResourceConsumption>,
) -> HashMap<String, ResourceConsumption> {
    pb.iter()
        .map(|(k, v)| (k.clone(), from_pb_resource_consumption(v)))
        .collect()
}

/// Converts a map of `appId -> ResourceConsumption` into `appId -> PbResourceConsumption`.
///
/// Mirrors `PbSerDeUtils.toPbSubResourceConsumptions`.
pub fn to_pb_sub_resource_consumptions(
    subs: &HashMap<String, ResourceConsumption>,
) -> HashMap<String, PbResourceConsumption> {
    subs.iter()
        .map(|(k, v)| (k.clone(), to_pb_resource_consumption(v)))
        .collect()
}

/// Converts a map of serialized `UserIdentifier -> PbResourceConsumption` into domain types.
///
/// Mirrors `PbSerDeUtils.fromPbUserResourceConsumption`.
pub fn from_pb_user_resource_consumption(
    pb: &HashMap<String, PbResourceConsumption>,
) -> Result<HashMap<UserIdentifier, ResourceConsumption>, PbSerDeError> {
    let mut out = HashMap::with_capacity(pb.len());
    for (user_str, pb_rc) in pb {
        let user_id = UserIdentifier::parse(user_str)?;
        out.insert(user_id, from_pb_resource_consumption(pb_rc));
    }
    Ok(out)
}

/// Converts a map of `UserIdentifier -> ResourceConsumption` into protobuf map entries keyed by
/// `` `<tenantId>`.`<name>` ``.
///
/// Mirrors `PbSerDeUtils.toPbUserResourceConsumption`.
pub fn to_pb_user_resource_consumption(
    map: &HashMap<UserIdentifier, ResourceConsumption>,
) -> HashMap<String, PbResourceConsumption> {
    map.iter()
        .map(|(user_id, rc)| (user_id.to_string(), to_pb_resource_consumption(rc)))
        .collect()
}

// ---------------------------------------------------------------------------
// PbWorkerInfo
// ---------------------------------------------------------------------------

/// Converts [`PbWorkerInfo`] into domain [`WorkerInfo`] using the global
/// `master_persist_worker_network_location` setting.
///
/// Mirrors `PbSerDeUtils.fromPbWorkerInfo`.
#[inline]
pub fn from_pb_worker_info(pb: &PbWorkerInfo) -> Result<WorkerInfo, PbSerDeError> {
    from_pb_worker_info_with_network_location(pb, master_persist_worker_network_location())
}

/// Converts [`PbWorkerInfo`] into domain [`WorkerInfo`] with an explicit
/// `persist_network_location` flag.
pub fn from_pb_worker_info_with_network_location(
    pb: &PbWorkerInfo,
    persist_network_location: bool,
) -> Result<WorkerInfo, PbSerDeError> {
    let mut disks = HashMap::with_capacity(pb.disks.len());
    for pb_disk in &pb.disks {
        let disk = from_pb_disk_info(pb_disk)?;
        disks.insert(disk.mount_point.clone(), disk);
    }
    let user_resource_consumption =
        from_pb_user_resource_consumption(&pb.user_resource_consumption)?;
    let mut worker_info = WorkerInfo::with_details(
        pb.host.clone(),
        pb.rpc_port,
        pb.push_port,
        pb.fetch_port,
        pb.replicate_port,
        pb.internal_port,
        disks,
        user_resource_consumption,
    );
    if persist_network_location {
        worker_info.network_location = pb.network_location.clone();
    }
    // If nextInterruptionNotice is unset (0 in proto3), default to i64::MAX (Long.MaxValue).
    worker_info.next_interruption_notice = if pb.next_interruption_notice == 0 {
        i64::MAX
    } else {
        pb.next_interruption_notice
    };
    Ok(worker_info)
}

/// Converts domain [`WorkerInfo`] into [`PbWorkerInfo`] using the global
/// `master_persist_worker_network_location` setting.
///
/// Mirrors `PbSerDeUtils.toPbWorkerInfo`.
#[inline]
pub fn to_pb_worker_info(
    worker_info: &WorkerInfo,
    eliminate_user_resource_consumption: bool,
    eliminate_disk_info: bool,
) -> PbWorkerInfo {
    to_pb_worker_info_with_network_location(
        worker_info,
        eliminate_user_resource_consumption,
        eliminate_disk_info,
        master_persist_worker_network_location(),
    )
}

/// Converts domain [`WorkerInfo`] into [`PbWorkerInfo`] with an explicit
/// `persist_network_location` flag.
pub fn to_pb_worker_info_with_network_location(
    worker_info: &WorkerInfo,
    eliminate_user_resource_consumption: bool,
    eliminate_disk_info: bool,
    persist_network_location: bool,
) -> PbWorkerInfo {
    let user_resource_consumption = if eliminate_user_resource_consumption {
        HashMap::new()
    } else {
        to_pb_user_resource_consumption(&worker_info.user_resource_consumption)
    };
    let disks = if eliminate_disk_info {
        Vec::new()
    } else {
        let mut sorted: Vec<&DiskInfo> = worker_info.disk_infos.values().collect();
        sorted.sort_by(|a, b| a.mount_point.cmp(&b.mount_point));
        sorted.into_iter().map(to_pb_disk_info).collect()
    };
    let network_location = if persist_network_location {
        worker_info.network_location.clone()
    } else {
        String::new()
    };
    PbWorkerInfo {
        host: worker_info.host.clone(),
        rpc_port: worker_info.rpc_port,
        push_port: worker_info.push_port,
        fetch_port: worker_info.fetch_port,
        replicate_port: worker_info.replicate_port,
        disks,
        user_resource_consumption,
        internal_port: worker_info.internal_port,
        network_location,
        next_interruption_notice: worker_info.next_interruption_notice,
    }
}

// ---------------------------------------------------------------------------
// PbPartitionLocation
// ---------------------------------------------------------------------------

#[inline]
fn pb_mode_to_partition_mode(mode: i32) -> PartitionMode {
    if mode == pb_partition_location::Mode::Replica as i32 {
        PartitionMode::Replica
    } else {
        PartitionMode::Primary
    }
}

fn from_pb_partition_location_without_peer(
    pb: &PbPartitionLocation,
) -> Result<PartitionLocation, PbSerDeError> {
    let mode = pb_mode_to_partition_mode(pb.mode);
    let storage_info = from_pb_storage_info_opt(pb.storage_info.as_ref())?;
    let map_id_bitmap = bytes_to_roaring_bitmap(&pb.map_id_bitmap)?;
    Ok(PartitionLocation::with_details(
        pb.id,
        pb.epoch,
        pb.host.clone(),
        pb.rpc_port,
        pb.push_port,
        pb.fetch_port,
        pb.replicate_port,
        mode,
        None,
        storage_info,
        map_id_bitmap,
    ))
}

/// Converts [`PbPartitionLocation`] (including at most 1 level of nested `peer`) into domain
/// [`PartitionLocation`].
///
/// Mirrors `PbSerDeUtils.fromPbPartitionLocation`.
pub fn from_pb_partition_location(
    pb: &PbPartitionLocation,
) -> Result<PartitionLocation, PbSerDeError> {
    let mut loc = from_pb_partition_location_without_peer(pb)?;
    if let Some(peer_pb) = pb.peer.as_deref() {
        let peer_loc = from_pb_partition_location_without_peer(peer_pb)?;
        loc.set_peer(Some(peer_loc));
    }
    Ok(loc)
}

fn to_pb_partition_location_without_peer(
    location: &PartitionLocation,
) -> Result<PbPartitionLocation, PbSerDeError> {
    Ok(PbPartitionLocation {
        mode: location.mode.to_pb() as i32,
        id: location.id,
        epoch: location.epoch,
        host: location.host.clone(),
        rpc_port: location.rpc_port,
        push_port: location.push_port,
        fetch_port: location.fetch_port,
        replicate_port: location.replicate_port,
        peer: None,
        storage_info: Some(to_pb_storage_info(&location.storage_info)),
        map_id_bitmap: roaring_bitmap_to_bytes(&location.map_id_bitmap)?,
    })
}

/// Converts domain [`PartitionLocation`] (and its optional depth-1 `peer`) into
/// [`PbPartitionLocation`].
///
/// Mirrors `PbSerDeUtils.toPbPartitionLocation`.
pub fn to_pb_partition_location(
    location: &PartitionLocation,
) -> Result<PbPartitionLocation, PbSerDeError> {
    let mut pb = to_pb_partition_location_without_peer(location)?;
    if let Some(peer) = location.peer() {
        let peer_pb = to_pb_partition_location_without_peer(peer)?;
        pb.peer = Some(Box::new(peer_pb));
    }
    Ok(pb)
}

// ---------------------------------------------------------------------------
// PbPackedPartitionLocationsPair
// ---------------------------------------------------------------------------

fn intern_string(
    value: &str,
    values: &mut Vec<String>,
    index_map: &mut HashMap<String, i32>,
) -> Result<i32, PbSerDeError> {
    if let Some(&idx) = index_map.get(value) {
        return Ok(idx);
    }
    let idx = i32::try_from(values.len()).map_err(|_| {
        PbSerDeError::InvalidPackedLocations("dictionary size exceeds i32::MAX".to_string())
    })?;
    let owned = value.to_string();
    values.push(owned.clone());
    index_map.insert(owned, idx);
    Ok(idx)
}

fn push_packed_partition_location(
    packed: &mut PbPackedPartitionLocations,
    worker_id_index: &HashMap<String, i32>,
    mount_point_index: &HashMap<String, i32>,
    location: &PartitionLocation,
) -> Result<(), PbSerDeError> {
    let worker_unique_id = location.worker().to_unique_id();
    let worker_idx = *worker_id_index.get(&worker_unique_id).ok_or_else(|| {
        PbSerDeError::InvalidPackedLocations(format!("missing worker id {worker_unique_id}"))
    })?;
    let mount_point = &location.storage_info.mount_point;
    let mount_idx = *mount_point_index.get(mount_point).ok_or_else(|| {
        PbSerDeError::InvalidPackedLocations(format!("missing mount point {mount_point}"))
    })?;

    let relative_file_path = if location.storage_info.file_path.is_empty() {
        String::new()
    } else {
        location
            .storage_info
            .file_path
            .strip_prefix(mount_point.as_str())
            .ok_or_else(|| {
                PbSerDeError::InvalidPackedLocations(format!(
                    "filePath '{}' does not start with mountPoint '{}'",
                    location.storage_info.file_path, mount_point
                ))
            })?
            .to_string()
    };

    packed.ids.push(location.id);
    packed.epoches.push(location.epoch);
    packed.worker_ids.push(worker_idx);
    packed
        .map_id_bit_map
        .push(roaring_bitmap_to_bytes(&location.map_id_bitmap)?);
    packed
        .types
        .push(location.storage_info.storage_type.value());
    packed.mount_points.push(mount_idx);
    packed.final_result.push(location.storage_info.final_result);
    packed.file_paths.push(relative_file_path);
    packed
        .available_storage_types
        .push(location.storage_info.available_storage_types);
    packed.modes.push(i32::from(location.mode.mode()));
    packed.file_sizes.push(location.storage_info.file_size);
    packed.chunks_offsets.push(PbChunkOffsets {
        chunk_offset: location.storage_info.chunk_offsets.clone(),
    });
    Ok(())
}

/// Packs a slice of [`PartitionLocation`]s and their implicit peers into a columnar
/// [`PbPackedPartitionLocationsPair`].
///
/// Mirrors `PbSerDeUtils.toPbPackedPartitionLocationsPair`:
/// - `input_locations` occupy indices `0..input_locations.len()`.
/// - Every `Some(peer)` on an input location is appended as an implicit peer entry at index
///   `>= input_locations.len()`, with symmetric `peer_indexes` pointing both `input -> peer`
///   and `peer -> input` for full JVM interoperability.
/// - Locations without a peer record `i32::MAX` (`Integer.MAX_VALUE`) in `peer_indexes`.
pub fn to_pb_packed_partition_locations_pair(
    input_locations: &[PartitionLocation],
) -> Result<PbPackedPartitionLocationsPair, PbSerDeError> {
    let input_len = input_locations.len();
    let input_location_size = i32::try_from(input_len).map_err(|_| {
        PbSerDeError::InvalidPackedLocations("input_locations length exceeds i32::MAX".to_string())
    })?;

    // Collect implicit peers and record symmetric peer indices.
    let mut implicit_peers: Vec<(&PartitionLocation, i32)> = Vec::new();
    let mut peer_indexes: Vec<i32> = Vec::with_capacity(input_len * 2);

    for (input_idx, loc) in input_locations.iter().enumerate() {
        if let Some(peer) = loc.peer() {
            let peer_slot = input_len + implicit_peers.len();
            let peer_slot_i32 = i32::try_from(peer_slot).map_err(|_| {
                PbSerDeError::InvalidPackedLocations(
                    "packed location count exceeds i32::MAX".to_string(),
                )
            })?;
            let input_idx_i32 = i32::try_from(input_idx).map_err(|_| {
                PbSerDeError::InvalidPackedLocations(
                    "input location index exceeds i32::MAX".to_string(),
                )
            })?;
            peer_indexes.push(peer_slot_i32);
            implicit_peers.push((peer, input_idx_i32));
        } else {
            peer_indexes.push(i32::MAX);
        }
    }

    for &(_, back_index) in &implicit_peers {
        peer_indexes.push(back_index);
    }

    let total_len = input_len + implicit_peers.len();

    // Build deterministic worker ID and mount point dictionaries.
    let mut worker_ids_set: Vec<String> = Vec::new();
    let mut worker_id_index: HashMap<String, i32> = HashMap::new();
    let mut mount_points_set: Vec<String> = Vec::new();
    let mut mount_point_index: HashMap<String, i32> = HashMap::new();

    for loc in input_locations
        .iter()
        .chain(implicit_peers.iter().map(|&(peer, _)| peer))
    {
        let worker_uid = loc.worker().to_unique_id();
        intern_string(&worker_uid, &mut worker_ids_set, &mut worker_id_index)?;
        intern_string(
            &loc.storage_info.mount_point,
            &mut mount_points_set,
            &mut mount_point_index,
        )?;
    }

    let mut packed = PbPackedPartitionLocations {
        ids: Vec::with_capacity(total_len),
        epoches: Vec::with_capacity(total_len),
        worker_ids: Vec::with_capacity(total_len),
        worker_ids_set,
        map_id_bit_map: Vec::with_capacity(total_len),
        types: Vec::with_capacity(total_len),
        mount_points: Vec::with_capacity(total_len),
        mount_points_set,
        final_result: Vec::with_capacity(total_len),
        file_paths: Vec::with_capacity(total_len),
        available_storage_types: Vec::with_capacity(total_len),
        modes: Vec::with_capacity(total_len),
        file_sizes: Vec::with_capacity(total_len),
        chunks_offsets: Vec::with_capacity(total_len),
    };

    for loc in input_locations
        .iter()
        .chain(implicit_peers.iter().map(|&(peer, _)| peer))
    {
        push_packed_partition_location(&mut packed, &worker_id_index, &mount_point_index, loc)?;
    }

    Ok(PbPackedPartitionLocationsPair {
        locations: Some(packed),
        peer_indexes,
        input_location_size,
    })
}

fn unpack_single_packed_location(
    pb: &PbPackedPartitionLocations,
    index: usize,
    has_file_sizes_and_chunks: bool,
) -> Result<PartitionLocation, PbSerDeError> {
    let worker_dict_idx = usize::try_from(pb.worker_ids[index]).map_err(|_| {
        PbSerDeError::InvalidPackedLocations(format!(
            "negative worker_ids[{index}] = {}",
            pb.worker_ids[index]
        ))
    })?;
    let worker_uid = pb.worker_ids_set.get(worker_dict_idx).ok_or_else(|| {
        PbSerDeError::InvalidPackedLocations(format!(
            "worker_ids[{index}] = {worker_dict_idx} out of bounds (len={})",
            pb.worker_ids_set.len()
        ))
    })?;

    let worker_parts = parse_colon_separated_host_ports(worker_uid, 4)?;
    let host = worker_parts[0].trim();
    let parse_port = |s: &str| {
        s.trim().parse::<i32>().map_err(|_| {
            PbSerDeError::InvalidPackedLocations(format!(
                "invalid port '{s}' in workerIdsSet entry '{worker_uid}'"
            ))
        })
    };
    let rpc_port = parse_port(worker_parts[1])?;
    let push_port = parse_port(worker_parts[2])?;
    let fetch_port = parse_port(worker_parts[3])?;
    let replicate_port = parse_port(worker_parts[4])?;

    let mount_dict_idx = usize::try_from(pb.mount_points[index]).map_err(|_| {
        PbSerDeError::InvalidPackedLocations(format!(
            "negative mount_points[{index}] = {}",
            pb.mount_points[index]
        ))
    })?;
    let mount_point = pb.mount_points_set.get(mount_dict_idx).ok_or_else(|| {
        PbSerDeError::InvalidPackedLocations(format!(
            "mount_points[{index}] = {mount_dict_idx} out of bounds (len={})",
            pb.mount_points_set.len()
        ))
    })?;

    let raw_file_path = &pb.file_paths[index];
    let file_path = if raw_file_path.is_empty() {
        String::new()
    } else {
        format!("{mount_point}{raw_file_path}")
    };

    let mode = if pb.modes[index] == i32::from(PartitionMode::Primary.mode()) {
        PartitionMode::Primary
    } else {
        PartitionMode::Replica
    };

    let storage_type = StorageType::from_i32(pb.types[index])?;
    let (file_size, chunk_offsets) = if has_file_sizes_and_chunks {
        (
            pb.file_sizes[index],
            pb.chunks_offsets[index].chunk_offset.clone(),
        )
    } else {
        (0, Vec::new())
    };

    let storage_info = StorageInfo::new(
        storage_type,
        mount_point.clone(),
        pb.final_result[index],
        file_path,
        pb.available_storage_types[index],
        file_size,
        chunk_offsets,
    );

    let map_id_bitmap = bytes_to_roaring_bitmap(&pb.map_id_bit_map[index])?;

    Ok(PartitionLocation::with_details(
        pb.ids[index],
        pb.epoches[index],
        host,
        rpc_port,
        push_port,
        fetch_port,
        replicate_port,
        mode,
        None,
        storage_info,
        map_id_bitmap,
    ))
}

/// Unpacks a [`PbPackedPartitionLocationsPair`] into `(primary_locations, replica_locations)`
/// with depth-1 peer links attached.
///
/// Mirrors `PbSerDeUtils.fromPbPackedPartitionLocationsPair`, validating all column lengths
/// and dictionary/peer indices so malformed wire inputs return [`PbSerDeError`] without panicking.
pub fn from_pb_packed_partition_locations_pair(
    pb_pair: &PbPackedPartitionLocationsPair,
) -> Result<(Vec<PartitionLocation>, Vec<PartitionLocation>), PbSerDeError> {
    let Some(pb_locs) = pb_pair.locations.as_ref() else {
        if pb_pair.input_location_size == 0 && pb_pair.peer_indexes.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        return Err(PbSerDeError::InvalidPackedLocations(
            "missing locations in non-empty PbPackedPartitionLocationsPair".to_string(),
        ));
    };

    let location_count = pb_locs.ids.len();
    let input_location_size = usize::try_from(pb_pair.input_location_size).map_err(|_| {
        PbSerDeError::InvalidPackedLocations(format!(
            "negative inputLocationSize: {}",
            pb_pair.input_location_size
        ))
    })?;

    if input_location_size > location_count {
        return Err(PbSerDeError::InvalidPackedLocations(format!(
            "inputLocationSize ({input_location_size}) exceeds location count ({location_count})"
        )));
    }

    if location_count == 0 {
        return Ok((Vec::new(), Vec::new()));
    }

    let check_col = |name: &str, len: usize| -> Result<(), PbSerDeError> {
        if len != location_count {
            Err(PbSerDeError::InvalidPackedLocations(format!(
                "column '{name}' length ({len}) does not match ids length ({location_count})"
            )))
        } else {
            Ok(())
        }
    };

    check_col("epoches", pb_locs.epoches.len())?;
    check_col("workerIds", pb_locs.worker_ids.len())?;
    check_col("mapIdBitMap", pb_locs.map_id_bit_map.len())?;
    check_col("types", pb_locs.types.len())?;
    check_col("mountPoints", pb_locs.mount_points.len())?;
    check_col("finalResult", pb_locs.final_result.len())?;
    check_col("filePaths", pb_locs.file_paths.len())?;
    check_col(
        "availableStorageTypes",
        pb_locs.available_storage_types.len(),
    )?;
    check_col("modes", pb_locs.modes.len())?;

    if pb_pair.peer_indexes.len() < input_location_size {
        return Err(PbSerDeError::InvalidPackedLocations(format!(
            "peerIndexes length ({}) is smaller than inputLocationSize ({input_location_size})",
            pb_pair.peer_indexes.len()
        )));
    }

    // Backward compatibility: older senders omit fileSizes and/or chunksOffsets.
    let has_file_sizes_and_chunks =
        !pb_locs.file_sizes.is_empty() && !pb_locs.chunks_offsets.is_empty();
    if has_file_sizes_and_chunks {
        check_col("fileSizes", pb_locs.file_sizes.len())?;
        check_col("chunksOffsets", pb_locs.chunks_offsets.len())?;
    }

    let mut base_locations = Vec::with_capacity(location_count);
    for idx in 0..location_count {
        base_locations.push(unpack_single_packed_location(
            pb_locs,
            idx,
            has_file_sizes_and_chunks,
        )?);
    }

    let mut primary_locations = Vec::new();
    let mut replica_locations = Vec::new();

    for idx in 0..input_location_size {
        let mut loc = base_locations[idx].clone();
        let peer_index = pb_pair.peer_indexes[idx];
        if peer_index != i32::MAX {
            let peer_idx_usize = usize::try_from(peer_index).map_err(|_| {
                PbSerDeError::InvalidPackedLocations(format!(
                    "negative peerIndexes[{idx}] = {peer_index}"
                ))
            })?;
            let peer_loc = base_locations.get(peer_idx_usize).ok_or_else(|| {
                PbSerDeError::InvalidPackedLocations(format!(
                    "peerIndexes[{idx}] = {peer_idx_usize} out of bounds (location_count={location_count})"
                ))
            })?;
            loc.set_peer(Some(peer_loc.clone()));
        }

        match loc.mode {
            PartitionMode::Primary => primary_locations.push(loc),
            PartitionMode::Replica => replica_locations.push(loc),
        }
    }

    Ok((primary_locations, replica_locations))
}

// ---------------------------------------------------------------------------
// PbWorkerResource & PbPackedWorkerResource
// ---------------------------------------------------------------------------

/// Converts `workerUniqueId -> PbWorkerResource` into [`WorkerResource`].
///
/// Mirrors `PbSerDeUtils.fromPbWorkerResource`.
pub fn from_pb_worker_resource(
    pb_map: &HashMap<String, PbWorkerResource>,
) -> Result<WorkerResource, PbSerDeError> {
    let mut slots = WorkerResource::with_capacity(pb_map.len());
    for (unique_id, pb_res) in pb_map {
        let mut worker_info = WorkerInfo::from_unique_id(unique_id)?;
        worker_info.network_location = pb_res.network_location.clone();
        let primaries = pb_res
            .primary_partitions
            .iter()
            .map(from_pb_partition_location)
            .collect::<Result<Vec<_>, _>>()?;
        let replicas = pb_res
            .replica_partitions
            .iter()
            .map(from_pb_partition_location)
            .collect::<Result<Vec<_>, _>>()?;
        slots.insert(worker_info, primaries, replicas);
    }
    Ok(slots)
}

/// Converts [`WorkerResource`] into `workerUniqueId -> PbWorkerResource`.
///
/// Mirrors `PbSerDeUtils.toPbWorkerResource`.
pub fn to_pb_worker_resource(
    worker_resource: &WorkerResource,
) -> Result<HashMap<String, PbWorkerResource>, PbSerDeError> {
    let mut out = HashMap::with_capacity(worker_resource.len());
    for (worker_info, (primaries, replicas)) in worker_resource.iter() {
        let primary_partitions = primaries
            .iter()
            .map(to_pb_partition_location)
            .collect::<Result<Vec<_>, _>>()?;
        let replica_partitions = replicas
            .iter()
            .map(to_pb_partition_location)
            .collect::<Result<Vec<_>, _>>()?;
        out.insert(
            worker_info.to_unique_id(),
            PbWorkerResource {
                primary_partitions,
                replica_partitions,
                network_location: worker_info.network_location.clone(),
            },
        );
    }
    Ok(out)
}

/// Converts `workerUniqueId -> PbPackedWorkerResource` into [`WorkerResource`].
///
/// Mirrors `PbSerDeUtils.fromPbPackedWorkerResource`.
pub fn from_pb_packed_worker_resource(
    pb_map: &HashMap<String, PbPackedWorkerResource>,
) -> Result<WorkerResource, PbSerDeError> {
    let mut slots = WorkerResource::with_capacity(pb_map.len());
    for (unique_id, pb_res) in pb_map {
        let mut worker_info = WorkerInfo::from_unique_id(unique_id)?;
        worker_info.network_location = pb_res.network_location.clone();
        let (primaries, replicas) = match pb_res.location_pairs.as_ref() {
            Some(pairs) => from_pb_packed_partition_locations_pair(pairs)?,
            None => (Vec::new(), Vec::new()),
        };
        slots.insert(worker_info, primaries, replicas);
    }
    Ok(slots)
}

/// Converts [`WorkerResource`] into `workerUniqueId -> PbPackedWorkerResource`.
///
/// Mirrors `PbSerDeUtils.toPbPackedWorkerResource`.
pub fn to_pb_packed_worker_resource(
    worker_resource: &WorkerResource,
) -> Result<HashMap<String, PbPackedWorkerResource>, PbSerDeError> {
    let mut out = HashMap::with_capacity(worker_resource.len());
    for (worker_info, (primaries, replicas)) in worker_resource.iter() {
        let mut combined = Vec::with_capacity(primaries.len() + replicas.len());
        combined.extend(primaries.iter().cloned());
        combined.extend(replicas.iter().cloned());
        let location_pairs = to_pb_packed_partition_locations_pair(&combined)?;
        out.insert(
            worker_info.to_unique_id(),
            PbPackedWorkerResource {
                location_pairs: Some(location_pairs),
                network_location: worker_info.network_location.clone(),
            },
        );
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// PbApplicationMeta & PbApplicationInfo
// ---------------------------------------------------------------------------

/// Converts domain [`ApplicationMeta`] into [`PbApplicationMeta`].
///
/// Mirrors `PbSerDeUtils.toPbApplicationMeta`.
#[inline]
pub fn to_pb_application_meta(meta: &ApplicationMeta) -> PbApplicationMeta {
    PbApplicationMeta {
        app_id: meta.app_id.clone(),
        secret: meta.secret.clone(),
    }
}

/// Converts [`PbApplicationMeta`] into domain [`ApplicationMeta`].
///
/// Mirrors `PbSerDeUtils.fromPbApplicationMeta`.
#[inline]
pub fn from_pb_application_meta(pb: &PbApplicationMeta) -> ApplicationMeta {
    ApplicationMeta::new(pb.app_id.clone(), pb.secret.clone())
}

/// Converts domain [`ApplicationInfo`] into [`PbApplicationInfo`].
///
/// Mirrors `PbSerDeUtils.toPbApplicationInfo`.
pub fn to_pb_application_info(info: &ApplicationInfo) -> PbApplicationInfo {
    PbApplicationInfo {
        app_id: info.app_id.clone(),
        user_identifier: Some(to_pb_user_identifier(&info.user_identifier)),
        extra_info: info.extra_info.clone(),
        registration_time: info.registration_time,
    }
}

/// Converts [`PbApplicationInfo`] into domain [`ApplicationInfo`].
///
/// Mirrors `PbSerDeUtils.fromPbApplicationInfo`.
pub fn from_pb_application_info(pb: &PbApplicationInfo) -> Result<ApplicationInfo, PbSerDeError> {
    let user_identifier = from_pb_user_identifier_opt(pb.user_identifier.as_ref())?;
    Ok(ApplicationInfo::new(
        pb.app_id.clone(),
        user_identifier,
        pb.extra_info.clone(),
        pb.registration_time,
    ))
}

// ---------------------------------------------------------------------------
// PbWorkerStatus & PbWorkerEventInfo
// ---------------------------------------------------------------------------

/// Converts domain [`WorkerStatus`] into [`PbWorkerStatus`].
///
/// Mirrors `PbSerDeUtils.toPbWorkerStatus`.
#[inline]
pub fn to_pb_worker_status(status: &WorkerStatus) -> PbWorkerStatus {
    PbWorkerStatus {
        state: status.state_value(),
        state_start_time: status.state_start_time(),
    }
}

/// Converts [`PbWorkerStatus`] into domain [`WorkerStatus`].
///
/// Mirrors `PbSerDeUtils.fromPbWorkerStatus`.
#[inline]
pub fn from_pb_worker_status(pb: &PbWorkerStatus) -> WorkerStatus {
    WorkerStatus::new(pb.state, pb.state_start_time)
}

/// Converts domain [`WorkerEventInfo`] into [`PbWorkerEventInfo`].
///
/// Mirrors `PbSerDeUtils.toPbWorkerEventInfo`.
#[inline]
pub fn to_pb_worker_event_info(event_info: &WorkerEventInfo) -> PbWorkerEventInfo {
    PbWorkerEventInfo {
        worker_event_type: event_info.event_type_value,
        event_start_time: event_info.event_start_time(),
    }
}

/// Converts [`PbWorkerEventInfo`] into domain [`WorkerEventInfo`].
///
/// Mirrors `PbSerDeUtils.fromPbWorkerEventInfo`.
#[inline]
pub fn from_pb_worker_event_info(pb: &PbWorkerEventInfo) -> WorkerEventInfo {
    WorkerEventInfo::new(pb.worker_event_type, pb.event_start_time)
}

// ---------------------------------------------------------------------------
// PbFailedBatches & PbLocationPushFailedBatches
// ---------------------------------------------------------------------------

/// Converts a set of failed batch IDs into [`PbFailedBatches`].
///
/// Mirrors `PbSerDeUtils.toPbFailedBatches`.
pub fn to_pb_failed_batches(failed_batches: &HashSet<i32>) -> PbFailedBatches {
    let mut sorted: Vec<i32> = failed_batches.iter().copied().collect();
    sorted.sort_unstable();
    PbFailedBatches {
        failed_batches: sorted,
    }
}

/// Converts [`PbFailedBatches`] into a set of failed batch IDs.
///
/// Mirrors `PbSerDeUtils.fromPbFailedBatches`.
pub fn from_pb_failed_batches(pb: &PbFailedBatches) -> HashSet<i32> {
    pb.failed_batches.iter().copied().collect()
}

/// Converts [`LocationPushFailedBatches`] into [`PbLocationPushFailedBatches`].
///
/// Mirrors `PbSerDeUtils.toPbLocationPushFailedBatches`.
pub fn to_pb_location_push_failed_batches(
    batches: &LocationPushFailedBatches,
) -> PbLocationPushFailedBatches {
    let failed_batches = batches
        .failed_batches
        .iter()
        .map(|(attempt_key, ids)| (attempt_key.clone(), to_pb_failed_batches(ids)))
        .collect();
    PbLocationPushFailedBatches { failed_batches }
}

/// Converts [`PbLocationPushFailedBatches`] into [`LocationPushFailedBatches`].
///
/// Mirrors `PbSerDeUtils.fromPbLocationPushFailedBatches`.
pub fn from_pb_location_push_failed_batches(
    pb: &PbLocationPushFailedBatches,
) -> LocationPushFailedBatches {
    let failed_batches = pb
        .failed_batches
        .iter()
        .map(|(attempt_key, pb_batches)| (attempt_key.clone(), from_pb_failed_batches(pb_batches)))
        .collect();
    LocationPushFailedBatches { failed_batches }
}

// ---------------------------------------------------------------------------
// Namespace struct PbSerDeUtils (Scala-parity entry points)
// ---------------------------------------------------------------------------

/// Namespace struct providing Scala-parity entry points matching
/// `org.apache.celeborn.common.util.PbSerDeUtils`.
pub struct PbSerDeUtils;

impl PbSerDeUtils {
    #[inline]
    pub fn set_master_persist_worker_network_location(persist: bool) {
        set_master_persist_worker_network_location(persist);
    }

    #[inline]
    pub fn master_persist_worker_network_location() -> bool {
        master_persist_worker_network_location()
    }

    #[inline]
    pub fn roaring_bitmap_to_bytes(bitmap: &RoaringBitmap) -> Result<Bytes, PbSerDeError> {
        roaring_bitmap_to_bytes(bitmap)
    }

    #[inline]
    pub fn bytes_to_roaring_bitmap(bytes: &[u8]) -> Result<RoaringBitmap, PbSerDeError> {
        bytes_to_roaring_bitmap(bytes)
    }

    #[inline]
    pub fn to_pb_map_id_bitmap(
        map: &HashMap<String, RoaringBitmap>,
    ) -> Result<HashMap<String, Bytes>, PbSerDeError> {
        to_pb_map_id_bitmap(map)
    }

    #[inline]
    pub fn from_pb_map_id_bitmap(
        map: &HashMap<String, Bytes>,
    ) -> Result<HashMap<String, RoaringBitmap>, PbSerDeError> {
        from_pb_map_id_bitmap(map)
    }

    #[inline]
    pub fn from_pb_sorted_shuffle_file_set(data: &[u8]) -> Result<HashSet<String>, PbSerDeError> {
        from_pb_sorted_shuffle_file_set(data)
    }

    #[inline]
    pub fn to_pb_sorted_shuffle_file_set<I, S>(files: I) -> Vec<u8>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        to_pb_sorted_shuffle_file_set(files)
    }

    #[inline]
    pub fn from_pb_store_version(data: &[u8]) -> Result<(i32, i32), PbSerDeError> {
        from_pb_store_version(data)
    }

    #[inline]
    pub fn to_pb_store_version(major: i32, minor: i32) -> Vec<u8> {
        to_pb_store_version(major, minor)
    }

    #[inline]
    pub fn from_pb_storage_info(pb: &PbStorageInfo) -> Result<StorageInfo, PbSerDeError> {
        from_pb_storage_info(pb)
    }

    #[inline]
    pub fn from_pb_storage_info_opt(
        pb: Option<&PbStorageInfo>,
    ) -> Result<StorageInfo, PbSerDeError> {
        from_pb_storage_info_opt(pb)
    }

    #[inline]
    pub fn to_pb_storage_info(storage_info: &StorageInfo) -> PbStorageInfo {
        to_pb_storage_info(storage_info)
    }

    #[inline]
    pub fn from_pb_disk_info(pb: &PbDiskInfo) -> Result<DiskInfo, PbSerDeError> {
        from_pb_disk_info(pb)
    }

    #[inline]
    pub fn to_pb_disk_info(disk_info: &DiskInfo) -> PbDiskInfo {
        to_pb_disk_info(disk_info)
    }

    #[inline]
    pub fn from_pb_file_info(pb: &PbFileInfo) -> Result<DiskFileInfo, PbSerDeError> {
        from_pb_file_info(pb)
    }

    #[inline]
    pub fn from_pb_file_info_with_user(
        pb: &PbFileInfo,
        user_identifier: UserIdentifier,
    ) -> Result<DiskFileInfo, PbSerDeError> {
        from_pb_file_info_with_user(pb, user_identifier)
    }

    #[inline]
    pub fn to_pb_file_info(file_info: &DiskFileInfo) -> PbFileInfo {
        to_pb_file_info(file_info)
    }

    #[inline]
    pub fn from_pb_disk_file_info(pb: &PbDiskFileInfo) -> Result<DiskFileInfo, PbSerDeError> {
        from_pb_disk_file_info(pb)
    }

    #[inline]
    pub fn to_pb_disk_file_info(file_info: &DiskFileInfo) -> PbDiskFileInfo {
        to_pb_disk_file_info(file_info)
    }

    #[inline]
    pub fn from_pb_file_info_map(
        data: &[u8],
        mount_points: Option<&HashSet<String>>,
    ) -> Result<HashMap<String, DiskFileInfo>, PbSerDeError> {
        from_pb_file_info_map(data, mount_points)
    }

    #[inline]
    pub fn to_pb_file_info_map(file_info_map: &HashMap<String, DiskFileInfo>) -> Vec<u8> {
        to_pb_file_info_map(file_info_map)
    }

    #[inline]
    pub fn from_pb_user_identifier(pb: &PbUserIdentifier) -> Result<UserIdentifier, PbSerDeError> {
        from_pb_user_identifier(pb)
    }

    #[inline]
    pub fn from_pb_user_identifier_opt(
        pb: Option<&PbUserIdentifier>,
    ) -> Result<UserIdentifier, PbSerDeError> {
        from_pb_user_identifier_opt(pb)
    }

    #[inline]
    pub fn to_pb_user_identifier(user_identifier: &UserIdentifier) -> PbUserIdentifier {
        to_pb_user_identifier(user_identifier)
    }

    #[inline]
    pub fn from_pb_resource_consumption(pb: &PbResourceConsumption) -> ResourceConsumption {
        from_pb_resource_consumption(pb)
    }

    #[inline]
    pub fn to_pb_resource_consumption(rc: &ResourceConsumption) -> PbResourceConsumption {
        to_pb_resource_consumption(rc)
    }

    #[inline]
    pub fn from_pb_sub_resource_consumptions(
        pb: &HashMap<String, PbResourceConsumption>,
    ) -> HashMap<String, ResourceConsumption> {
        from_pb_sub_resource_consumptions(pb)
    }

    #[inline]
    pub fn to_pb_sub_resource_consumptions(
        subs: &HashMap<String, ResourceConsumption>,
    ) -> HashMap<String, PbResourceConsumption> {
        to_pb_sub_resource_consumptions(subs)
    }

    #[inline]
    pub fn from_pb_user_resource_consumption(
        pb: &HashMap<String, PbResourceConsumption>,
    ) -> Result<HashMap<UserIdentifier, ResourceConsumption>, PbSerDeError> {
        from_pb_user_resource_consumption(pb)
    }

    #[inline]
    pub fn to_pb_user_resource_consumption(
        map: &HashMap<UserIdentifier, ResourceConsumption>,
    ) -> HashMap<String, PbResourceConsumption> {
        to_pb_user_resource_consumption(map)
    }

    #[inline]
    pub fn from_pb_worker_info(pb: &PbWorkerInfo) -> Result<WorkerInfo, PbSerDeError> {
        from_pb_worker_info(pb)
    }

    #[inline]
    pub fn from_pb_worker_info_with_network_location(
        pb: &PbWorkerInfo,
        persist_network_location: bool,
    ) -> Result<WorkerInfo, PbSerDeError> {
        from_pb_worker_info_with_network_location(pb, persist_network_location)
    }

    #[inline]
    pub fn to_pb_worker_info(
        worker_info: &WorkerInfo,
        eliminate_user_resource_consumption: bool,
        eliminate_disk_info: bool,
    ) -> PbWorkerInfo {
        to_pb_worker_info(
            worker_info,
            eliminate_user_resource_consumption,
            eliminate_disk_info,
        )
    }

    #[inline]
    pub fn to_pb_worker_info_with_network_location(
        worker_info: &WorkerInfo,
        eliminate_user_resource_consumption: bool,
        eliminate_disk_info: bool,
        persist_network_location: bool,
    ) -> PbWorkerInfo {
        to_pb_worker_info_with_network_location(
            worker_info,
            eliminate_user_resource_consumption,
            eliminate_disk_info,
            persist_network_location,
        )
    }

    #[inline]
    pub fn from_pb_partition_location(
        pb: &PbPartitionLocation,
    ) -> Result<PartitionLocation, PbSerDeError> {
        from_pb_partition_location(pb)
    }

    #[inline]
    pub fn to_pb_partition_location(
        location: &PartitionLocation,
    ) -> Result<PbPartitionLocation, PbSerDeError> {
        to_pb_partition_location(location)
    }

    #[inline]
    pub fn to_pb_packed_partition_locations_pair(
        input_locations: &[PartitionLocation],
    ) -> Result<PbPackedPartitionLocationsPair, PbSerDeError> {
        to_pb_packed_partition_locations_pair(input_locations)
    }

    #[inline]
    pub fn from_pb_packed_partition_locations_pair(
        pb_pair: &PbPackedPartitionLocationsPair,
    ) -> Result<(Vec<PartitionLocation>, Vec<PartitionLocation>), PbSerDeError> {
        from_pb_packed_partition_locations_pair(pb_pair)
    }

    #[inline]
    pub fn from_pb_worker_resource(
        pb_map: &HashMap<String, PbWorkerResource>,
    ) -> Result<WorkerResource, PbSerDeError> {
        from_pb_worker_resource(pb_map)
    }

    #[inline]
    pub fn to_pb_worker_resource(
        worker_resource: &WorkerResource,
    ) -> Result<HashMap<String, PbWorkerResource>, PbSerDeError> {
        to_pb_worker_resource(worker_resource)
    }

    #[inline]
    pub fn from_pb_packed_worker_resource(
        pb_map: &HashMap<String, PbPackedWorkerResource>,
    ) -> Result<WorkerResource, PbSerDeError> {
        from_pb_packed_worker_resource(pb_map)
    }

    #[inline]
    pub fn to_pb_packed_worker_resource(
        worker_resource: &WorkerResource,
    ) -> Result<HashMap<String, PbPackedWorkerResource>, PbSerDeError> {
        to_pb_packed_worker_resource(worker_resource)
    }

    #[inline]
    pub fn to_pb_application_meta(meta: &ApplicationMeta) -> PbApplicationMeta {
        to_pb_application_meta(meta)
    }

    #[inline]
    pub fn from_pb_application_meta(pb: &PbApplicationMeta) -> ApplicationMeta {
        from_pb_application_meta(pb)
    }

    #[inline]
    pub fn to_pb_application_info(info: &ApplicationInfo) -> PbApplicationInfo {
        to_pb_application_info(info)
    }

    #[inline]
    pub fn from_pb_application_info(
        pb: &PbApplicationInfo,
    ) -> Result<ApplicationInfo, PbSerDeError> {
        from_pb_application_info(pb)
    }

    #[inline]
    pub fn to_pb_worker_status(status: &WorkerStatus) -> PbWorkerStatus {
        to_pb_worker_status(status)
    }

    #[inline]
    pub fn from_pb_worker_status(pb: &PbWorkerStatus) -> WorkerStatus {
        from_pb_worker_status(pb)
    }

    #[inline]
    pub fn to_pb_worker_event_info(event_info: &WorkerEventInfo) -> PbWorkerEventInfo {
        to_pb_worker_event_info(event_info)
    }

    #[inline]
    pub fn from_pb_worker_event_info(pb: &PbWorkerEventInfo) -> WorkerEventInfo {
        from_pb_worker_event_info(pb)
    }

    #[inline]
    pub fn to_pb_failed_batches(failed_batches: &HashSet<i32>) -> PbFailedBatches {
        to_pb_failed_batches(failed_batches)
    }

    #[inline]
    pub fn from_pb_failed_batches(pb: &PbFailedBatches) -> HashSet<i32> {
        from_pb_failed_batches(pb)
    }

    #[inline]
    pub fn to_pb_location_push_failed_batches(
        batches: &LocationPushFailedBatches,
    ) -> PbLocationPushFailedBatches {
        to_pb_location_push_failed_batches(batches)
    }

    #[inline]
    pub fn from_pb_location_push_failed_batches(
        pb: &PbLocationPushFailedBatches,
    ) -> LocationPushFailedBatches {
        from_pb_location_push_failed_batches(pb)
    }
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::domain::{PartitionType, DEFAULT_NETWORK_LOCATION};
    use crate::proto::file_meta::{FileMeta, MapFileMeta, ReduceFileMeta, SegmentIndex};
    use crate::proto::pb::{pb_worker_status, WorkerEventType};

    #[allow(clippy::too_many_arguments)]
    fn sample_partition_location(
        id: i32,
        epoch: i32,
        host: &str,
        base_port: i32,
        mode: PartitionMode,
        mount_point: &str,
        file_path: &str,
        map_ids: &[u32],
    ) -> PartitionLocation {
        let mut bitmap = RoaringBitmap::new();
        for &m in map_ids {
            bitmap.insert(m);
        }
        let storage_info = StorageInfo::new(
            StorageType::Ssd,
            mount_point,
            !file_path.is_empty(),
            file_path,
            StorageInfo::LOCAL_DISK_MASK | StorageInfo::MEMORY_MASK,
            4096,
            vec![0, 2048, 4096],
        );
        PartitionLocation::with_details(
            id,
            epoch,
            host,
            base_port,
            base_port + 1,
            base_port + 2,
            base_port + 3,
            mode,
            None,
            storage_info,
            bitmap,
        )
    }

    #[test]
    fn roaring_bitmap_portable_wire_format_and_empty_behavior() {
        // Empty bitmap encodes to empty Bytes (matching Java Utils.roaringBitmapToByteString).
        let empty = RoaringBitmap::new();
        let empty_bytes = PbSerDeUtils::roaring_bitmap_to_bytes(&empty).expect("encode empty");
        assert!(empty_bytes.is_empty());
        assert_eq!(
            PbSerDeUtils::bytes_to_roaring_bitmap(&empty_bytes).expect("decode empty"),
            empty
        );

        // Verify exact portable Roaring Format Specification header bytes for {1, 2, 1000}:
        // - cookie = 12346 (0x303a LE)
        // - size = 1 container (0x00000001 LE)
        // - descriptive header: key=0 (u16 LE), cardinality-1=2 (u16 LE)
        // - offset header: offset=16 (u32 LE)
        // - array container: [1, 2, 1000] (u16 LE each)
        let mut bm = RoaringBitmap::new();
        bm.insert(1);
        bm.insert(2);
        bm.insert(1000);
        let wire = PbSerDeUtils::roaring_bitmap_to_bytes(&bm).expect("encode bitmap");
        let expected_wire: Vec<u8> = vec![
            0x3a, 0x30, 0x00, 0x00, // SERIAL_COOKIE_NO_RUNCONTAINER = 12346
            0x01, 0x00, 0x00, 0x00, // 1 container
            0x00, 0x00, // key = 0
            0x02, 0x00, // cardinality - 1 = 2 (3 elements)
            0x10, 0x00, 0x00, 0x00, // offset = 16
            0x01, 0x00, // 1
            0x02, 0x00, // 2
            0xe8, 0x03, // 1000
        ];
        assert_eq!(wire.as_ref(), expected_wire.as_slice());

        let decoded = PbSerDeUtils::bytes_to_roaring_bitmap(&wire).expect("decode bitmap");
        assert_eq!(decoded, bm);

        // Large bitmap spanning both bitmap container (>4096 entries) and high-key container.
        let mut large = RoaringBitmap::new();
        for i in (0_u32..10_000).step_by(2) {
            large.insert(i);
        }
        large.insert(70_000);
        large.insert(131_072);
        let large_bytes = PbSerDeUtils::roaring_bitmap_to_bytes(&large).expect("encode large");
        assert_eq!(
            PbSerDeUtils::bytes_to_roaring_bitmap(&large_bytes).expect("decode large"),
            large
        );

        // Trailing garbage and truncated bytes must fail cleanly without panicking.
        let mut with_trailing = wire.to_vec();
        with_trailing.push(0xff);
        assert!(matches!(
            PbSerDeUtils::bytes_to_roaring_bitmap(&with_trailing),
            Err(PbSerDeError::RoaringBitmap(_))
        ));
        assert!(matches!(
            PbSerDeUtils::bytes_to_roaring_bitmap(&wire[..5]),
            Err(PbSerDeError::RoaringBitmap(_))
        ));

        // CommitFilesResponse mapIdBitmap map round-trip.
        let mut map = HashMap::new();
        map.insert("0-0".to_string(), bm.clone());
        map.insert("1-0".to_string(), empty.clone());
        let pb_map = PbSerDeUtils::to_pb_map_id_bitmap(&map).expect("encode map");
        assert!(pb_map["1-0"].is_empty());
        assert_eq!(pb_map["0-0"], wire);
        let round_trip = PbSerDeUtils::from_pb_map_id_bitmap(&pb_map).expect("decode map");
        assert_eq!(round_trip, map);
    }

    #[test]
    fn sorted_shuffle_file_set_and_store_version_round_trip() {
        let files: HashSet<String> = [
            "/mnt/disk1/app-1/0/0-0-0".to_string(),
            "/mnt/disk1/app-1/0/1-0-0".to_string(),
        ]
        .into_iter()
        .collect();
        let encoded = PbSerDeUtils::to_pb_sorted_shuffle_file_set(&files);
        let decoded =
            PbSerDeUtils::from_pb_sorted_shuffle_file_set(&encoded).expect("decode file set");
        assert_eq!(decoded, files);

        let ver_bytes = PbSerDeUtils::to_pb_store_version(1, 0);
        assert_eq!(
            PbSerDeUtils::from_pb_store_version(&ver_bytes).expect("decode store version"),
            (1, 0)
        );
    }

    #[test]
    fn storage_info_and_disk_info_round_trip() {
        let storage = StorageInfo::new(
            StorageType::S3,
            "",
            true,
            "s3://celeborn-bucket/app-1/0/3-0-0",
            StorageInfo::S3_MASK,
            16384,
            vec![0, 8192, 16384],
        );
        let pb_storage = PbSerDeUtils::to_pb_storage_info(&storage);
        assert_eq!(
            PbSerDeUtils::from_pb_storage_info(&pb_storage).expect("decode storage"),
            storage
        );
        assert_eq!(
            PbSerDeUtils::from_pb_storage_info_opt(None).expect("default storage"),
            StorageInfo::default()
        );

        let mut disk = DiskInfo::new("/mnt/disk1", 500_000, 1200, 800, 42);
        disk.set_status(DiskStatus::HighDiskUsage)
            .set_total_space(1_000_000)
            .set_storage_type(StorageType::Hdd);
        let pb_disk = PbSerDeUtils::to_pb_disk_info(&disk);
        let decoded_disk = PbSerDeUtils::from_pb_disk_info(&pb_disk).expect("decode disk");
        assert_eq!(decoded_disk.mount_point, "/mnt/disk1");
        assert_eq!(decoded_disk.actual_usable_space, 500_000);
        assert_eq!(decoded_disk.avg_flush_time, 1200);
        assert_eq!(decoded_disk.avg_fetch_time, 800);
        assert_eq!(decoded_disk.active_slots, 42);
        assert_eq!(decoded_disk.status, DiskStatus::HighDiskUsage);
        assert_eq!(decoded_disk.total_space, 1_000_000);
        assert_eq!(decoded_disk.storage_type, StorageType::Hdd);

        let mut bad_disk = pb_disk.clone();
        bad_disk.status = 99;
        assert!(matches!(
            PbSerDeUtils::from_pb_disk_info(&bad_disk),
            Err(PbSerDeError::Domain(DomainError::UnknownDiskStatus(99)))
        ));
    }

    #[test]
    fn resource_consumption_and_worker_info_round_trip() {
        let user1 = UserIdentifier::new("tenant1", "alice").expect("user1");
        let user2 = UserIdentifier::new("tenant2", "bob").expect("user2");

        let mut app_subs = HashMap::new();
        app_subs.insert(
            "app-1".to_string(),
            ResourceConsumption::new(1024, 2, 4096, 1),
        );
        let rc1 =
            ResourceConsumption::new(1024, 2, 4096, 1).with_sub_resource_consumptions(app_subs);
        let rc2 = ResourceConsumption::new(2048, 3, 0, 0);

        let mut user_rc = HashMap::new();
        user_rc.insert(user1.clone(), rc1.clone());
        user_rc.insert(user2.clone(), rc2.clone());

        let mut disks = HashMap::new();
        let mut d1 = DiskInfo::new("/mnt/disk1", 10_000, 100, 50, 3);
        d1.set_total_space(20_000)
            .set_storage_type(StorageType::Ssd);
        disks.insert(d1.mount_point.clone(), d1);

        let mut worker = WorkerInfo::with_details(
            "10.0.0.1",
            9091,
            9092,
            9093,
            9094,
            9095,
            disks,
            user_rc.clone(),
        );
        worker.network_location = "/rack-1".to_string();
        worker.next_interruption_notice = 1_700_000_000_000;

        // With network_location persisted and full disks/consumption.
        let pb_full =
            PbSerDeUtils::to_pb_worker_info_with_network_location(&worker, false, false, true);
        assert_eq!(pb_full.network_location, "/rack-1");
        assert_eq!(pb_full.disks.len(), 1);
        assert_eq!(pb_full.user_resource_consumption.len(), 2);

        let decoded = PbSerDeUtils::from_pb_worker_info_with_network_location(&pb_full, true)
            .expect("decode worker");
        assert_eq!(decoded, worker);
        assert_eq!(decoded.internal_port, 9095);
        assert_eq!(decoded.network_location, "/rack-1");
        assert_eq!(decoded.next_interruption_notice, 1_700_000_000_000);
        assert_eq!(decoded.disk_infos.len(), 1);
        assert_eq!(decoded.user_resource_consumption, user_rc);

        // Eliminating user resource consumption and disk info + unset interruption notice (0 => i64::MAX).
        let mut pb_slim =
            PbSerDeUtils::to_pb_worker_info_with_network_location(&worker, true, true, false);
        assert!(pb_slim.disks.is_empty());
        assert!(pb_slim.user_resource_consumption.is_empty());
        assert!(pb_slim.network_location.is_empty());
        pb_slim.next_interruption_notice = 0;

        let decoded_slim = PbSerDeUtils::from_pb_worker_info_with_network_location(&pb_slim, false)
            .expect("decode slim worker");
        assert_eq!(decoded_slim.network_location, DEFAULT_NETWORK_LOCATION);
        assert_eq!(decoded_slim.next_interruption_notice, i64::MAX);
        assert!(decoded_slim.disk_infos.is_empty());
        assert!(decoded_slim.user_resource_consumption.is_empty());
    }

    #[test]
    fn partition_location_round_trip_and_depth_limit() {
        let replica = sample_partition_location(
            7,
            2,
            "10.0.0.2",
            9100,
            PartitionMode::Replica,
            "/mnt/disk2",
            "/mnt/disk2/app-1/0/7-2-1",
            &[1, 3, 5],
        );
        let mut primary = sample_partition_location(
            7,
            2,
            "10.0.0.1",
            9000,
            PartitionMode::Primary,
            "/mnt/disk1",
            "/mnt/disk1/app-1/0/7-2-0",
            &[1, 3, 5],
        );
        primary.set_peer(Some(replica));

        let pb = PbSerDeUtils::to_pb_partition_location(&primary).expect("encode loc");
        let wire = pb.encode_to_vec();
        let pb_decoded = PbPartitionLocation::decode(wire.as_slice()).expect("proto decode");
        let decoded = PbSerDeUtils::from_pb_partition_location(&pb_decoded).expect("from pb loc");
        assert!(primary.full_eq(&decoded));

        // Even if a malicious payload nests peer.peer, decoding stops at depth 1.
        let mut nested = pb_decoded.clone();
        if let Some(peer) = nested.peer.as_deref_mut() {
            peer.peer = Some(Box::new(pb_decoded.clone()));
        }
        let decoded_nested =
            PbSerDeUtils::from_pb_partition_location(&nested).expect("depth-1 decode");
        assert!(decoded_nested.peer().is_some());
        assert!(decoded_nested.peer().unwrap().peer().is_none());

        // Missing storageInfo defaults to StorageInfo::default().
        let mut no_storage = pb_decoded;
        no_storage.storage_info = None;
        let decoded_no_storage =
            PbSerDeUtils::from_pb_partition_location(&no_storage).expect("no storage decode");
        assert_eq!(decoded_no_storage.storage_info, StorageInfo::default());
    }

    #[test]
    fn packed_partition_locations_pair_round_trip_and_wire_layout() {
        let r0 = sample_partition_location(
            0,
            0,
            "10.0.0.2",
            9100,
            PartitionMode::Replica,
            "/mnt/disk2",
            "/mnt/disk2/app-1/0/0-0-1",
            &[0, 2, 4],
        );
        let mut p0 = sample_partition_location(
            0,
            0,
            "10.0.0.1",
            9000,
            PartitionMode::Primary,
            "/mnt/disk1",
            "/mnt/disk1/app-1/0/0-0-0",
            &[0, 2, 4],
        );
        p0.set_peer(Some(r0));

        // Standalone primary without a peer (e.g. replication disabled) + IPv6 host + empty filePath.
        let p1 = sample_partition_location(
            1,
            0,
            "[::1]",
            9200,
            PartitionMode::Primary,
            "/mnt/disk1",
            "",
            &[],
        );

        // Replica input with a primary peer on S3 (empty mount point).
        let p2 = PartitionLocation::with_details(
            2,
            1,
            "10.0.0.1",
            9000,
            9001,
            9002,
            9003,
            PartitionMode::Primary,
            None,
            StorageInfo::new(
                StorageType::S3,
                "",
                true,
                "s3://my-bucket/app-1/0/2-1-0",
                StorageInfo::S3_MASK,
                8192,
                vec![0, 8192],
            ),
            RoaringBitmap::from_iter([10_u32, 20]),
        );
        let r2 = PartitionLocation::with_details(
            2,
            1,
            "10.0.0.3",
            9300,
            9301,
            9302,
            9303,
            PartitionMode::Replica,
            Some(p2),
            StorageInfo::new(
                StorageType::S3,
                "",
                true,
                "s3://my-bucket/app-1/0/2-1-1",
                StorageInfo::S3_MASK,
                8192,
                vec![0, 8192],
            ),
            RoaringBitmap::from_iter([10_u32, 20]),
        );

        let inputs = vec![p0.clone(), p1.clone(), r2.clone()];
        let packed_pair =
            PbSerDeUtils::to_pb_packed_partition_locations_pair(&inputs).expect("pack");

        // Verify exact Java-compatible wire layout:
        // 3 inputs + 2 implicit peers = 5 total entries; peerIndexes = [3, MAX, 4, 0, 2].
        assert_eq!(packed_pair.input_location_size, 3);
        assert_eq!(packed_pair.peer_indexes, vec![3, i32::MAX, 4, 0, 2]);
        let locs = packed_pair.locations.as_ref().expect("packed locations");
        assert_eq!(locs.ids, vec![0, 1, 2, 0, 2]);
        assert_eq!(locs.file_paths[0], "/app-1/0/0-0-0");
        assert_eq!(locs.file_paths[1], "");
        assert_eq!(locs.file_paths[2], "s3://my-bucket/app-1/0/2-1-1");
        assert_eq!(locs.file_paths[3], "/app-1/0/0-0-1");

        // Round-trip through protobuf wire bytes.
        let bytes = packed_pair.encode_to_vec();
        let wire_pair = PbPackedPartitionLocationsPair::decode(bytes.as_slice()).expect("decode");
        let (primaries, replicas) =
            PbSerDeUtils::from_pb_packed_partition_locations_pair(&wire_pair).expect("unpack");

        assert_eq!(primaries.len(), 2);
        assert_eq!(replicas.len(), 1);
        assert!(primaries[0].full_eq(&p0));
        assert!(primaries[1].full_eq(&p1));
        assert!(replicas[0].full_eq(&r2));

        // Legacy packed message without fileSizes / chunksOffsets decodes with 0 / empty.
        let mut legacy_pair = wire_pair;
        let legacy_locs = legacy_pair.locations.as_mut().unwrap();
        legacy_locs.file_sizes.clear();
        legacy_locs.chunks_offsets.clear();
        let (legacy_primaries, legacy_replicas) =
            PbSerDeUtils::from_pb_packed_partition_locations_pair(&legacy_pair)
                .expect("legacy unpack");
        assert_eq!(legacy_primaries.len(), 2);
        assert_eq!(legacy_replicas.len(), 1);
        assert_eq!(legacy_primaries[0].storage_info.file_size, 0);
        assert!(legacy_primaries[0].storage_info.chunk_offsets.is_empty());
    }

    #[test]
    fn packed_partition_locations_rejects_malformed_inputs_without_panicking() {
        // Empty pair returns empty lists.
        let empty = PbPackedPartitionLocationsPair::default();
        assert_eq!(
            PbSerDeUtils::from_pb_packed_partition_locations_pair(&empty).expect("empty pair"),
            (Vec::new(), Vec::new())
        );

        // Missing locations with non-zero input_location_size fails.
        let missing_locs = PbPackedPartitionLocationsPair {
            locations: None,
            peer_indexes: vec![0],
            input_location_size: 1,
        };
        assert!(matches!(
            PbSerDeUtils::from_pb_packed_partition_locations_pair(&missing_locs),
            Err(PbSerDeError::InvalidPackedLocations(_))
        ));

        // Mismatched column length fails.
        let p0 = sample_partition_location(
            0,
            0,
            "10.0.0.1",
            9000,
            PartitionMode::Primary,
            "/mnt/disk1",
            "",
            &[],
        );
        let mut bad_col =
            PbSerDeUtils::to_pb_packed_partition_locations_pair(std::slice::from_ref(&p0))
                .expect("pack");
        bad_col.locations.as_mut().unwrap().epoches.pop();
        assert!(matches!(
            PbSerDeUtils::from_pb_packed_partition_locations_pair(&bad_col),
            Err(PbSerDeError::InvalidPackedLocations(_))
        ));

        // Out-of-bounds peer index fails.
        let mut bad_peer =
            PbSerDeUtils::to_pb_packed_partition_locations_pair(std::slice::from_ref(&p0))
                .expect("pack");
        bad_peer.peer_indexes[0] = 99;
        assert!(matches!(
            PbSerDeUtils::from_pb_packed_partition_locations_pair(&bad_peer),
            Err(PbSerDeError::InvalidPackedLocations(_))
        ));

        // Out-of-bounds worker dictionary index fails.
        let mut bad_worker_idx =
            PbSerDeUtils::to_pb_packed_partition_locations_pair(&[p0]).expect("pack");
        bad_worker_idx.locations.as_mut().unwrap().worker_ids[0] = 5;
        assert!(matches!(
            PbSerDeUtils::from_pb_packed_partition_locations_pair(&bad_worker_idx),
            Err(PbSerDeError::InvalidPackedLocations(_))
        ));

        // Non-prefixed file_path fails cleanly on pack.
        let bad_path_loc = sample_partition_location(
            0,
            0,
            "10.0.0.1",
            9000,
            PartitionMode::Primary,
            "/mnt/disk1",
            "/other/mount/file",
            &[],
        );
        assert!(matches!(
            PbSerDeUtils::to_pb_packed_partition_locations_pair(&[bad_path_loc]),
            Err(PbSerDeError::InvalidPackedLocations(_))
        ));
    }

    #[test]
    fn worker_resource_and_packed_worker_resource_round_trip() {
        let mut w1 = WorkerInfo::new("10.0.0.1", 9091, 9092, 9093, 9094);
        w1.network_location = "/rack-a".to_string();

        let r0 = sample_partition_location(
            0,
            0,
            "10.0.0.2",
            9091,
            PartitionMode::Replica,
            "/mnt/d2",
            "",
            &[1],
        );
        let mut p0 = sample_partition_location(
            0,
            0,
            "10.0.0.1",
            9091,
            PartitionMode::Primary,
            "/mnt/d1",
            "",
            &[1],
        );
        p0.set_peer(Some(r0));

        let r1 = sample_partition_location(
            1,
            0,
            "10.0.0.1",
            9091,
            PartitionMode::Replica,
            "/mnt/d1",
            "",
            &[2],
        );

        let mut resources = WorkerResource::new();
        resources.insert(w1.clone(), vec![p0.clone()], vec![r1.clone()]);

        // Unpacked PbWorkerResource round-trip.
        let pb_res = PbSerDeUtils::to_pb_worker_resource(&resources).expect("to pb worker res");
        let decoded = PbSerDeUtils::from_pb_worker_resource(&pb_res).expect("from pb worker res");
        let (dec_p, dec_r) = decoded.get(&w1).expect("worker entry");
        assert_eq!(dec_p.len(), 1);
        assert_eq!(dec_r.len(), 1);
        assert!(dec_p[0].full_eq(&p0));
        assert!(dec_r[0].full_eq(&r1));

        // Packed PbPackedWorkerResource round-trip.
        let pb_packed = PbSerDeUtils::to_pb_packed_worker_resource(&resources)
            .expect("to pb packed worker res");
        let decoded_packed = PbSerDeUtils::from_pb_packed_worker_resource(&pb_packed)
            .expect("from pb packed worker res");
        let (dec_pp, dec_pr) = decoded_packed.get(&w1).expect("packed worker entry");
        assert_eq!(dec_pp.len(), 1);
        assert_eq!(dec_pr.len(), 1);
        assert!(dec_pp[0].full_eq(&p0));
        assert!(dec_pr[0].full_eq(&r1));
        let decoded_worker = decoded_packed.workers().next().unwrap();
        assert_eq!(decoded_worker.network_location, "/rack-a");
    }

    #[test]
    fn file_info_recovery_round_trip_reduce_map_and_dfs() {
        let user = UserIdentifier::new("tenant-x", "spark").expect("user");

        // Reduce DiskFileInfo
        let reduce_meta = ReduceFileMeta::with_offsets(vec![0, 4096, 8192]);
        let reduce_file = DiskFileInfo::with_bytes_flushed(
            user.clone(),
            true,
            FileMeta::Reduce(reduce_meta),
            "/mnt/disk1/app-1/0/0-0-0",
            Some(StorageType::Ssd),
            8192,
        );
        let pb_reduce = PbSerDeUtils::to_pb_file_info(&reduce_file);
        assert_eq!(pb_reduce.partition_type, PartitionType::Reduce.value());
        let decoded_reduce = PbSerDeUtils::from_pb_file_info(&pb_reduce).expect("decode reduce");
        assert_eq!(decoded_reduce, reduce_file);

        // PbDiskFileInfo round-trip
        let pb_disk_file = PbSerDeUtils::to_pb_disk_file_info(&reduce_file);
        let decoded_disk_file =
            PbSerDeUtils::from_pb_disk_file_info(&pb_disk_file).expect("decode pb disk file");
        assert_eq!(decoded_disk_file, reduce_file);

        // Map DiskFileInfo with segment granularity
        let mut writing_segment = HashMap::new();
        writing_segment.insert(0, 2);
        writing_segment.insert(1, 1);
        let mut seg0 = SegmentIndex::new();
        seg0.add_first_buffer_index_and_segment_id(0, 0);
        seg0.add_first_buffer_index_and_segment_id(5, 1);
        let map_meta = MapFileMeta::with_segments(32768, 2, true, writing_segment, vec![seg0]);
        map_meta.set_is_writer_closed(true);
        let map_file = DiskFileInfo::with_bytes_flushed(
            user.clone(),
            false,
            FileMeta::Map(map_meta),
            "/mnt/disk2/app-1/1/0-0-0",
            Some(StorageType::Hdd),
            65536,
        );

        // PbFileInfoMap round-trip with mount point resolution for MapFileMeta.
        let mut file_map = HashMap::new();
        file_map.insert("0-0-0".to_string(), reduce_file.deep_clone());
        file_map.insert("1-0-0".to_string(), map_file.deep_clone());
        let map_bytes = PbSerDeUtils::to_pb_file_info_map(&file_map);
        let mounts: HashSet<String> = ["/mnt/disk1".to_string(), "/mnt/disk2".to_string()]
            .into_iter()
            .collect();
        let decoded_map =
            PbSerDeUtils::from_pb_file_info_map(&map_bytes, Some(&mounts)).expect("decode map");
        assert_eq!(decoded_map["0-0-0"], reduce_file);
        let decoded_map_file = &decoded_map["1-0-0"];
        assert_eq!(
            decoded_map_file.mount_point().expect("map mount"),
            Some("/mnt/disk2".to_string())
        );
        assert!(decoded_map_file
            .map_file_meta()
            .expect("map meta")
            .is_writer_closed());
        assert!(decoded_map_file
            .map_file_meta()
            .expect("map meta")
            .is_segment_granularity_visible());

        // Legacy PbFileInfo with storage_type == 0 infers S3 / HDFS from path.
        let mut pb_s3 = pb_reduce;
        pb_s3.storage_type = 0;
        pb_s3.file_path = "s3a://my-bucket/celeborn/app-1/0/0-0-0".to_string();
        let decoded_s3 = PbSerDeUtils::from_pb_file_info(&pb_s3).expect("decode s3");
        assert_eq!(decoded_s3.storage_type(), StorageType::S3);
    }

    #[test]
    fn application_meta_info_worker_status_event_and_failed_batches() {
        let app_meta = ApplicationMeta::new("app-123", "super-secret");
        let pb_meta = PbSerDeUtils::to_pb_application_meta(&app_meta);
        assert_eq!(PbSerDeUtils::from_pb_application_meta(&pb_meta), app_meta);

        let user = UserIdentifier::new("default", "alice").expect("user");
        let mut extra = HashMap::new();
        extra.insert("env".to_string(), "prod".to_string());
        let app_info = ApplicationInfo::new("app-123", user, extra, 1_700_000_000);
        let pb_info = PbSerDeUtils::to_pb_application_info(&app_info);
        assert_eq!(
            PbSerDeUtils::from_pb_application_info(&pb_info).expect("decode app info"),
            app_info
        );

        let status = WorkerStatus::from_state(pb_worker_status::State::InDecommissionThenIdle, 999);
        let pb_status = PbSerDeUtils::to_pb_worker_status(&status);
        assert_eq!(PbSerDeUtils::from_pb_worker_status(&pb_status), status);

        let event = WorkerEventInfo::from_event_type(WorkerEventType::Recommission, 1234);
        let pb_event = PbSerDeUtils::to_pb_worker_event_info(&event);
        assert_eq!(PbSerDeUtils::from_pb_worker_event_info(&pb_event), event);

        let mut failed = LocationPushFailedBatches::new();
        failed.add_failed_batch(0, 1, 10);
        failed.add_failed_batch(0, 1, 20);
        failed.add_failed_batch(3, 0, 5);
        assert!(failed.contains(0, 1, 10));
        assert!(!failed.contains(0, 1, 99));

        let pb_failed = PbSerDeUtils::to_pb_location_push_failed_batches(&failed);
        let decoded_failed = PbSerDeUtils::from_pb_location_push_failed_batches(&pb_failed);
        assert_eq!(decoded_failed, failed);
    }
}
