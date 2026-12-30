//! Typed control-plane messages exchanged between Master, Worker, and Clients.
//!
//! Mirrors `org.apache.celeborn.common.protocol.message.ControlMessages` and
//! `org.apache.celeborn.common.rpc.netty.RpcEndpointVerifier.CheckExistence`,
//! providing wire-exact bidirectional conversion with [`TransportMessage`] and [`MessageType`].

use std::collections::{HashMap, HashSet};

use bytes::Bytes;
use prost::Message as ProstMessage;
use roaring::RoaringBitmap;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tracing::error;

use crate::proto::domain::{
    make_shuffle_key, ApplicationMeta, DiskInfo, DomainError, PartitionLocation,
    PartitionSplitMode, PartitionType, ResourceConsumption, StatusCode, StorageInfo,
    UserIdentifier, WorkerInfo, WorkerStatus,
};
pub use crate::proto::pb::PbRegisterWorkerResponse;
use crate::proto::pb::{
    MessageType, PbApplicationLost, PbApplicationLostResponse, PbApplicationMeta,
    PbApplicationMetaRequest, PbBatchUnregisterShuffleResponse, PbBatchUnregisterShuffles,
    PbChangeLocationPartitionInfo, PbChangeLocationResponse, PbCheckForWorkerTimeout, PbCheckQuota,
    PbCheckQuotaResponse, PbCheckWorkersAvailable, PbCheckWorkersAvailableResponse, PbCommitFiles,
    PbCommitFilesResponse, PbDestroyWorkerSlots, PbDestroyWorkerSlotsResponse, PbFileGroup,
    PbGetReducerFileGroup, PbGetReducerFileGroupResponse, PbGetShuffleId, PbGetShuffleIdResponse,
    PbGetStageEnd, PbGetStageEndResponse, PbHeartbeatFromApplication,
    PbHeartbeatFromApplicationResponse, PbHeartbeatFromWorker, PbHeartbeatFromWorkerResponse,
    PbMapperEnd, PbMapperEndResponse, PbPartitionSplit, PbPushMergedDataSplitPartitionInfo,
    PbReadReducerPartitionEnd, PbReadReducerPartitionEndResponse, PbRegisterApplicationInfo,
    PbRegisterMapPartitionTask, PbRegisterShuffle, PbRegisterShuffleResponse, PbRegisterWorker,
    PbRemoveWorkersUnavailableInfo, PbReportBarrierStageAttemptFailure,
    PbReportBarrierStageAttemptFailureResponse, PbReportShuffleFetchFailure,
    PbReportShuffleFetchFailureResponse, PbReportWorkerDecommission, PbReportWorkerUnavailable,
    PbRequestSlots, PbRequestSlotsResponse, PbReserveSlots, PbReserveSlotsResponse,
    PbReviseLostShuffles, PbReviseLostShufflesResponse, PbRevive, PbRevivePartitionInfo,
    PbStageEnd, PbStageEndResponse, PbUnregisterShuffle, PbUnregisterShuffleResponse,
    PbWorkerEventRequest, PbWorkerEventResponse, PbWorkerExclude, PbWorkerExcludeResponse,
    PbWorkerLost, PbWorkerLostResponse, PbWorkerStatus, WorkerEventType,
};
use crate::proto::pb_serde::{
    from_pb_application_meta, from_pb_disk_info, from_pb_location_push_failed_batches,
    from_pb_map_id_bitmap, from_pb_packed_partition_locations_pair, from_pb_packed_worker_resource,
    from_pb_partition_location, from_pb_storage_info, from_pb_user_identifier_opt,
    from_pb_user_resource_consumption, from_pb_worker_info, from_pb_worker_resource,
    from_pb_worker_status, to_pb_application_meta, to_pb_disk_info,
    to_pb_location_push_failed_batches, to_pb_map_id_bitmap, to_pb_packed_partition_locations_pair,
    to_pb_packed_worker_resource, to_pb_partition_location, to_pb_storage_info,
    to_pb_user_identifier, to_pb_user_resource_consumption, to_pb_worker_info,
    to_pb_worker_resource, to_pb_worker_status, LocationPushFailedBatches, PbSerDeError,
    WorkerResource,
};
use crate::proto::transport_message::{SerdeVersion, TransportMessage};

/// Default unset request identifier (`new UUID(0L, 0L).toString()`).
///
/// Mirrors `ControlMessages.ZERO_UUID`.
pub const ZERO_UUID: &str = "00000000-0000-0000-0000-000000000000";

/// RPC endpoint name for endpoint existence verification (`"endpoint-verifier"`).
///
/// Mirrors `RpcEndpointVerifier.NAME`.
pub const ENDPOINT_VERIFIER_NAME: &str = "endpoint-verifier";

/// Java `Serializable` `serialVersionUID` for `java.lang.Boolean` returned by `CheckExistence`.
pub const JAVA_BOOLEAN_SERIAL_VERSION_UID: i64 = -3665804199014368530;

/// Type alias for `PbRegisterWorkerResponse`.
pub type RegisterWorkerResponse = PbRegisterWorkerResponse;

/// Type alias for `PbApplicationMetaRequest`.
pub type ApplicationMetaRequest = PbApplicationMetaRequest;

/// Type alias for `PbWorkerLostResponse`.
pub type WorkerLostResponse = PbWorkerLostResponse;

/// Errors produced when encoding or decoding [`ControlMessage`] values.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ControlMessageError {
    /// `message_type_value` was `UNKNOWN_MESSAGE` (0) or not a valid [`MessageType`].
    #[error("received unknown control message type: {0}")]
    UnknownMessageType(i32),

    /// A valid [`MessageType`] does not map to a control-plane message.
    #[error("unsupported control message type: {0:?}")]
    UnsupportedMessageType(MessageType),

    /// Decoded a [`TransportMessage`] into the wrong typed control message struct.
    #[error("unexpected message type: expected {expected:?}, got {actual}")]
    UnexpectedMessageType { expected: MessageType, actual: i32 },

    /// Protobuf payload failed to decode.
    #[error("failed to decode control message protobuf: {0}")]
    ProtobufDecode(#[from] prost::DecodeError),

    /// Domain/protobuf conversion failed (packed locations, RoaringBitmap, DiskInfo, etc.).
    #[error("control message pb serde error: {0}")]
    PbSerDe(#[from] PbSerDeError),

    /// Domain validation failed (unknown status code, invalid user identifier, etc.).
    #[error("control message domain error: {0}")]
    Domain(#[from] DomainError),

    /// Unknown `WorkerEventType` discriminant on wire.
    #[error("invalid WorkerEventType wire value: {0}")]
    InvalidWorkerEventType(i32),

    /// Structural payload invariant was violated (e.g., mismatched repeated field lengths).
    #[error("invalid control message payload: {0}")]
    InvalidPayload(String),
}

// ---------------------------------------------------------------------------
// CheckExistence (RpcEndpointVerifier)
// ---------------------------------------------------------------------------

/// RPC request sent to `endpoint-verifier` to test whether a named `RpcEndpoint` exists.
///
/// Mirrors `org.apache.celeborn.common.rpc.netty.RpcEndpointVerifier.CheckExistence`.
/// On the wire, this message is serialized directly via Java `ObjectOutputStream`
/// (`0xACED0005`) rather than wrapped in a [`TransportMessage`].
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CheckExistence {
    pub name: String,
}

impl CheckExistence {
    /// Remote verifier endpoint name (`"endpoint-verifier"`).
    pub const ENDPOINT_NAME: &'static str = ENDPOINT_VERIFIER_NAME;

    /// Fully-qualified JVM class name for `ObjectOutputStream` encoding/decoding.
    pub const JAVA_CLASS_NAME: &'static str =
        "org.apache.celeborn.common.rpc.netty.RpcEndpointVerifier$CheckExistence";

    /// Java `Serializable` `serialVersionUID` (`492543523453L`).
    pub const SERIAL_VERSION_UID: i64 = 492543523453;

    /// Creates a new `CheckExistence` request for the given endpoint name.
    #[inline]
    pub fn new(name: impl Into<String>) -> Self {
        Self { name: name.into() }
    }
}

// ---------------------------------------------------------------------------
// OneWayMessageResponse
// ---------------------------------------------------------------------------

/// Response acknowledging a one-way Master RPC so HA leader failover can detect non-leader replies.
///
/// Mirrors `ControlMessages.OneWayMessageResponse` (`MessageType::OneWayMessageResponse = 40`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub struct OneWayMessageResponse;

impl OneWayMessageResponse {
    /// Encodes into an empty-payload [`TransportMessage`].
    #[inline]
    pub fn to_transport_message(self) -> TransportMessage {
        TransportMessage::new(MessageType::OneWayMessageResponse, Bytes::new())
    }

    /// Validates that `msg` is a [`MessageType::OneWayMessageResponse`].
    pub fn from_transport_message(msg: &TransportMessage) -> Result<Self, ControlMessageError> {
        expect_message_type(msg, MessageType::OneWayMessageResponse)?;
        Ok(Self)
    }
}

// ---------------------------------------------------------------------------
// Worker <-> Master control messages
// ---------------------------------------------------------------------------

/// Worker registration request sent to Master (`MessageType::RegisterWorker = 1`).
///
/// Mirrors `ControlMessages.RegisterWorker` / `PbRegisterWorker`.
#[derive(Debug, Clone)]
pub struct RegisterWorker {
    pub host: String,
    pub rpc_port: i32,
    pub push_port: i32,
    pub fetch_port: i32,
    pub replicate_port: i32,
    pub internal_port: i32,
    pub network_location: String,
    pub disks: HashMap<String, DiskInfo>,
    pub user_resource_consumption: HashMap<UserIdentifier, ResourceConsumption>,
    pub request_id: String,
}

impl RegisterWorker {
    /// Converts into wire [`PbRegisterWorker`] with deterministically sorted disks.
    pub fn to_pb(&self) -> PbRegisterWorker {
        let mut sorted_disks: Vec<&DiskInfo> = self.disks.values().collect();
        sorted_disks.sort_by(|a, b| a.mount_point.cmp(&b.mount_point));
        let disks = sorted_disks.into_iter().map(to_pb_disk_info).collect();
        let user_resource_consumption =
            to_pb_user_resource_consumption(&self.user_resource_consumption);
        PbRegisterWorker {
            host: self.host.clone(),
            rpc_port: self.rpc_port,
            push_port: self.push_port,
            fetch_port: self.fetch_port,
            replicate_port: self.replicate_port,
            disks,
            request_id: self.request_id.clone(),
            user_resource_consumption,
            internal_port: self.internal_port,
            network_location: self.network_location.clone(),
        }
    }

    /// Converts from wire [`PbRegisterWorker`].
    pub fn from_pb(pb: &PbRegisterWorker) -> Result<Self, ControlMessageError> {
        let mut disks = HashMap::with_capacity(pb.disks.len());
        for pb_disk in &pb.disks {
            let disk = from_pb_disk_info(pb_disk)?;
            disks.insert(disk.mount_point.clone(), disk);
        }
        let user_resource_consumption =
            from_pb_user_resource_consumption(&pb.user_resource_consumption)?;
        Ok(Self {
            host: pb.host.clone(),
            rpc_port: pb.rpc_port,
            push_port: pb.push_port,
            fetch_port: pb.fetch_port,
            replicate_port: pb.replicate_port,
            internal_port: pb.internal_port,
            network_location: pb.network_location.clone(),
            disks,
            user_resource_consumption,
            request_id: pb.request_id.clone(),
        })
    }

    /// Encodes into a [`TransportMessage`] with [`MessageType::RegisterWorker`].
    pub fn to_transport_message(&self) -> TransportMessage {
        TransportMessage::from_proto(MessageType::RegisterWorker, &self.to_pb())
    }

    /// Decodes from a [`TransportMessage`] with [`MessageType::RegisterWorker`].
    pub fn from_transport_message(msg: &TransportMessage) -> Result<Self, ControlMessageError> {
        expect_message_type(msg, MessageType::RegisterWorker)?;
        let pb = PbRegisterWorker::decode(msg.payload())?;
        Self::from_pb(&pb)
    }
}

/// Builds a [`PbRegisterWorkerResponse`], mirroring `ControlMessages.RegisterWorkerResponse.apply`.
#[inline]
pub fn register_worker_response(
    success: bool,
    message: impl Into<String>,
) -> PbRegisterWorkerResponse {
    PbRegisterWorkerResponse {
        success,
        message: message.into(),
    }
}

/// Periodic heartbeat sent from Worker to Master (`MessageType::HeartbeatFromWorker = 2`).
///
/// Mirrors `ControlMessages.HeartbeatFromWorker`.
#[derive(Debug, Clone)]
pub struct HeartbeatFromWorker {
    pub host: String,
    pub rpc_port: i32,
    pub push_port: i32,
    pub fetch_port: i32,
    pub replicate_port: i32,
    pub disks: Vec<DiskInfo>,
    pub user_resource_consumption: HashMap<UserIdentifier, ResourceConsumption>,
    pub active_shuffle_keys: HashSet<String>,
    pub high_workload: bool,
    pub worker_status: WorkerStatus,
    pub request_id: String,
}

impl HeartbeatFromWorker {
    /// Converts into wire [`PbHeartbeatFromWorker`].
    pub fn to_pb(&self) -> PbHeartbeatFromWorker {
        let disks = self.disks.iter().map(to_pb_disk_info).collect();
        let user_resource_consumption =
            to_pb_user_resource_consumption(&self.user_resource_consumption);
        let mut active_shuffle_keys: Vec<String> =
            self.active_shuffle_keys.iter().cloned().collect();
        active_shuffle_keys.sort();
        PbHeartbeatFromWorker {
            host: self.host.clone(),
            rpc_port: self.rpc_port,
            push_port: self.push_port,
            fetch_port: self.fetch_port,
            replicate_port: self.replicate_port,
            disks,
            active_shuffle_keys,
            request_id: self.request_id.clone(),
            user_resource_consumption,
            estimated_app_disk_usage: HashMap::new(),
            high_workload: self.high_workload,
            worker_status: Some(to_pb_worker_status(&self.worker_status)),
        }
    }

    /// Converts from wire [`PbHeartbeatFromWorker`].
    pub fn from_pb(pb: &PbHeartbeatFromWorker) -> Result<Self, ControlMessageError> {
        let disks = pb
            .disks
            .iter()
            .map(from_pb_disk_info)
            .collect::<Result<Vec<_>, _>>()?;
        let user_resource_consumption =
            from_pb_user_resource_consumption(&pb.user_resource_consumption)?;
        let active_shuffle_keys = pb.active_shuffle_keys.iter().cloned().collect();
        let worker_status = pb
            .worker_status
            .as_ref()
            .map(from_pb_worker_status)
            .unwrap_or_else(|| from_pb_worker_status(&PbWorkerStatus::default()));
        Ok(Self {
            host: pb.host.clone(),
            rpc_port: pb.rpc_port,
            push_port: pb.push_port,
            fetch_port: pb.fetch_port,
            replicate_port: pb.replicate_port,
            disks,
            user_resource_consumption,
            active_shuffle_keys,
            high_workload: pb.high_workload,
            worker_status,
            request_id: pb.request_id.clone(),
        })
    }

    /// Encodes into a [`TransportMessage`] with [`MessageType::HeartbeatFromWorker`].
    pub fn to_transport_message(&self) -> TransportMessage {
        TransportMessage::from_proto(MessageType::HeartbeatFromWorker, &self.to_pb())
    }

    /// Decodes from a [`TransportMessage`] with [`MessageType::HeartbeatFromWorker`].
    pub fn from_transport_message(msg: &TransportMessage) -> Result<Self, ControlMessageError> {
        expect_message_type(msg, MessageType::HeartbeatFromWorker)?;
        let pb = PbHeartbeatFromWorker::decode(msg.payload())?;
        Self::from_pb(&pb)
    }
}

/// Master response to a Worker heartbeat (`MessageType::HeartbeatFromWorkerResponse = 3`).
///
/// Mirrors `ControlMessages.HeartbeatFromWorkerResponse`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeartbeatFromWorkerResponse {
    pub expired_shuffle_keys: HashSet<String>,
    pub registered: bool,
    pub worker_event: WorkerEventType,
}

impl HeartbeatFromWorkerResponse {
    /// Creates a new `HeartbeatFromWorkerResponse`.
    pub fn new(
        expired_shuffle_keys: HashSet<String>,
        registered: bool,
        worker_event: WorkerEventType,
    ) -> Self {
        Self {
            expired_shuffle_keys,
            registered,
            worker_event,
        }
    }

    /// Converts into wire [`PbHeartbeatFromWorkerResponse`].
    pub fn to_pb(&self) -> PbHeartbeatFromWorkerResponse {
        let mut expired_shuffle_keys: Vec<String> =
            self.expired_shuffle_keys.iter().cloned().collect();
        expired_shuffle_keys.sort();
        PbHeartbeatFromWorkerResponse {
            expired_shuffle_keys,
            registered: self.registered,
            worker_event_type: self.worker_event as i32,
        }
    }

    /// Converts from wire [`PbHeartbeatFromWorkerResponse`].
    pub fn from_pb(pb: &PbHeartbeatFromWorkerResponse) -> Result<Self, ControlMessageError> {
        let worker_event = WorkerEventType::try_from(pb.worker_event_type)
            .map_err(|_| ControlMessageError::InvalidWorkerEventType(pb.worker_event_type))?;
        Ok(Self {
            expired_shuffle_keys: pb.expired_shuffle_keys.iter().cloned().collect(),
            registered: pb.registered,
            worker_event,
        })
    }

    /// Encodes into a [`TransportMessage`] with [`MessageType::HeartbeatFromWorkerResponse`].
    pub fn to_transport_message(&self) -> TransportMessage {
        TransportMessage::from_proto(MessageType::HeartbeatFromWorkerResponse, &self.to_pb())
    }

    /// Decodes from a [`TransportMessage`] with [`MessageType::HeartbeatFromWorkerResponse`].
    pub fn from_transport_message(msg: &TransportMessage) -> Result<Self, ControlMessageError> {
        expect_message_type(msg, MessageType::HeartbeatFromWorkerResponse)?;
        let pb = PbHeartbeatFromWorkerResponse::decode(msg.payload())?;
        Self::from_pb(&pb)
    }
}

/// Slot reservation request sent to a Worker (`MessageType::ReserveSlots = 28`).
///
/// Always encodes locations into the compact columnar [`PbPackedPartitionLocationsPair`], and
/// decodes both packed (`partition_locations_pair`) and legacy unpacked
/// (`primary_locations` / `replica_locations`) wire payloads.
///
/// Mirrors `ControlMessages.ReserveSlots`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReserveSlots {
    pub application_id: String,
    pub shuffle_id: i32,
    pub primary_locations: Vec<PartitionLocation>,
    pub replica_locations: Vec<PartitionLocation>,
    pub split_threshold: i64,
    pub split_mode: PartitionSplitMode,
    pub partition_type: PartitionType,
    pub range_read_filter: bool,
    pub user_identifier: UserIdentifier,
    pub push_data_timeout: i64,
    pub partition_split_enabled: bool,
    pub is_segment_granularity_visible: bool,
}

impl ReserveSlots {
    /// Returns the `"<applicationId>-<shuffleId>"` shuffle key.
    #[inline]
    pub fn shuffle_key(&self) -> String {
        make_shuffle_key(&self.application_id, self.shuffle_id)
    }

    /// Converts into wire [`PbReserveSlots`] using packed partition locations.
    pub fn to_pb(&self) -> Result<PbReserveSlots, ControlMessageError> {
        let mut combined =
            Vec::with_capacity(self.primary_locations.len() + self.replica_locations.len());
        combined.extend(self.primary_locations.iter().cloned());
        combined.extend(self.replica_locations.iter().cloned());
        let packed_pair = to_pb_packed_partition_locations_pair(&combined)?;

        Ok(PbReserveSlots {
            application_id: self.application_id.clone(),
            shuffle_id: self.shuffle_id,
            primary_locations: Vec::new(),
            replica_locations: Vec::new(),
            split_threshold: self.split_threshold,
            split_mode: self.split_mode.as_i32(),
            partition_type: self.partition_type.value(),
            range_read_filter: self.range_read_filter,
            user_identifier: Some(to_pb_user_identifier(&self.user_identifier)),
            push_data_timeout: self.push_data_timeout,
            partition_split_enabled: self.partition_split_enabled,
            available_storage_types: 0,
            partition_locations_pair: Some(packed_pair),
            is_segment_granularity_visible: self.is_segment_granularity_visible,
        })
    }

    /// Converts from wire [`PbReserveSlots`], supporting both packed and legacy unpacked formats.
    pub fn from_pb(pb: &PbReserveSlots) -> Result<Self, ControlMessageError> {
        let user_identifier = from_pb_user_identifier_opt(pb.user_identifier.as_ref())?;
        let (primary_locations, replica_locations) =
            if pb.primary_locations.is_empty() && pb.replica_locations.is_empty() {
                match pb.partition_locations_pair.as_ref() {
                    Some(pair) => from_pb_packed_partition_locations_pair(pair)?,
                    None => (Vec::new(), Vec::new()),
                }
            } else {
                let primaries = pb
                    .primary_locations
                    .iter()
                    .map(from_pb_partition_location)
                    .collect::<Result<Vec<_>, _>>()?;
                let replicas = pb
                    .replica_locations
                    .iter()
                    .map(from_pb_partition_location)
                    .collect::<Result<Vec<_>, _>>()?;
                (primaries, replicas)
            };

        Ok(Self {
            application_id: pb.application_id.clone(),
            shuffle_id: pb.shuffle_id,
            primary_locations,
            replica_locations,
            split_threshold: pb.split_threshold,
            split_mode: PartitionSplitMode::from_i32_or_default(pb.split_mode),
            partition_type: PartitionType::from_i32_or_default(pb.partition_type),
            range_read_filter: pb.range_read_filter,
            user_identifier,
            push_data_timeout: pb.push_data_timeout,
            partition_split_enabled: pb.partition_split_enabled,
            is_segment_granularity_visible: pb.is_segment_granularity_visible,
        })
    }

    /// Encodes into a [`TransportMessage`] with [`MessageType::ReserveSlots`].
    pub fn to_transport_message(&self) -> Result<TransportMessage, ControlMessageError> {
        Ok(TransportMessage::from_proto(
            MessageType::ReserveSlots,
            &self.to_pb()?,
        ))
    }

    /// Decodes from a [`TransportMessage`] with [`MessageType::ReserveSlots`].
    pub fn from_transport_message(msg: &TransportMessage) -> Result<Self, ControlMessageError> {
        expect_message_type(msg, MessageType::ReserveSlots)?;
        let pb = PbReserveSlots::decode(msg.payload())?;
        Self::from_pb(&pb)
    }
}

/// Worker response to [`ReserveSlots`] (`MessageType::ReserveSlotsResponse = 29`).
///
/// Mirrors `ControlMessages.ReserveSlotsResponse`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReserveSlotsResponse {
    pub status: StatusCode,
    pub reason: String,
}

impl ReserveSlotsResponse {
    /// Creates a new `ReserveSlotsResponse`.
    #[inline]
    pub fn new(status: StatusCode, reason: impl Into<String>) -> Self {
        Self {
            status,
            reason: reason.into(),
        }
    }

    /// Creates a successful `ReserveSlotsResponse` with an empty reason.
    #[inline]
    pub fn ok() -> Self {
        Self::new(StatusCode::Success, String::new())
    }

    /// Converts into wire [`PbReserveSlotsResponse`].
    #[inline]
    pub fn to_pb(&self) -> PbReserveSlotsResponse {
        PbReserveSlotsResponse {
            status: self.status.as_i32(),
            reason: self.reason.clone(),
        }
    }

    /// Converts from wire [`PbReserveSlotsResponse`].
    pub fn from_pb(pb: &PbReserveSlotsResponse) -> Result<Self, ControlMessageError> {
        Ok(Self {
            status: StatusCode::from_i32(pb.status)?,
            reason: pb.reason.clone(),
        })
    }

    /// Encodes into a [`TransportMessage`] with [`MessageType::ReserveSlotsResponse`].
    pub fn to_transport_message(&self) -> TransportMessage {
        TransportMessage::from_proto(MessageType::ReserveSlotsResponse, &self.to_pb())
    }

    /// Decodes from a [`TransportMessage`] with [`MessageType::ReserveSlotsResponse`].
    pub fn from_transport_message(msg: &TransportMessage) -> Result<Self, ControlMessageError> {
        expect_message_type(msg, MessageType::ReserveSlotsResponse)?;
        let pb = PbReserveSlotsResponse::decode(msg.payload())?;
        Self::from_pb(&pb)
    }
}

/// Commit files request sent to a Worker (`MessageType::CommitFiles = 30`).
///
/// Mirrors `ControlMessages.CommitFiles`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitFiles {
    pub application_id: String,
    pub shuffle_id: i32,
    pub primary_ids: Vec<String>,
    pub replica_ids: Vec<String>,
    pub map_attempts: Vec<i32>,
    pub epoch: i64,
    pub mock_failure: bool,
}

impl CommitFiles {
    /// Returns the `"<applicationId>-<shuffleId>"` shuffle key.
    #[inline]
    pub fn shuffle_key(&self) -> String {
        make_shuffle_key(&self.application_id, self.shuffle_id)
    }

    /// Converts into wire [`PbCommitFiles`].
    pub fn to_pb(&self) -> PbCommitFiles {
        PbCommitFiles {
            application_id: self.application_id.clone(),
            shuffle_id: self.shuffle_id,
            primary_ids: self.primary_ids.clone(),
            replica_ids: self.replica_ids.clone(),
            map_attempts: self.map_attempts.clone(),
            epoch: self.epoch,
            mock_failure: self.mock_failure,
        }
    }

    /// Converts from wire [`PbCommitFiles`].
    pub fn from_pb(pb: &PbCommitFiles) -> Self {
        Self {
            application_id: pb.application_id.clone(),
            shuffle_id: pb.shuffle_id,
            primary_ids: pb.primary_ids.clone(),
            replica_ids: pb.replica_ids.clone(),
            map_attempts: pb.map_attempts.clone(),
            epoch: pb.epoch,
            mock_failure: pb.mock_failure,
        }
    }

    /// Encodes into a [`TransportMessage`] with [`MessageType::CommitFiles`].
    pub fn to_transport_message(&self) -> TransportMessage {
        TransportMessage::from_proto(MessageType::CommitFiles, &self.to_pb())
    }

    /// Decodes from a [`TransportMessage`] with [`MessageType::CommitFiles`].
    pub fn from_transport_message(msg: &TransportMessage) -> Result<Self, ControlMessageError> {
        expect_message_type(msg, MessageType::CommitFiles)?;
        let pb = PbCommitFiles::decode(msg.payload())?;
        Ok(Self::from_pb(&pb))
    }
}

/// Worker response to [`CommitFiles`] (`MessageType::CommitFilesResponse = 31`).
///
/// Includes committed/failed partition IDs, per-partition [`StorageInfo`], and portable
/// [`RoaringBitmap`] `mapIdBitmap` entries.
///
/// Mirrors `ControlMessages.CommitFilesResponse`.
#[derive(Debug, Clone, PartialEq)]
pub struct CommitFilesResponse {
    pub status: StatusCode,
    pub committed_primary_ids: Vec<String>,
    pub committed_replica_ids: Vec<String>,
    pub failed_primary_ids: Vec<String>,
    pub failed_replica_ids: Vec<String>,
    pub committed_primary_storage_infos: HashMap<String, StorageInfo>,
    pub committed_replica_storage_infos: HashMap<String, StorageInfo>,
    pub committed_map_id_bitmap: HashMap<String, RoaringBitmap>,
    pub total_written: i64,
    pub file_count: i32,
}

impl CommitFilesResponse {
    /// Converts into wire [`PbCommitFilesResponse`], encoding `committed_map_id_bitmap` in the
    /// portable Roaring Format Specification.
    pub fn to_pb(&self) -> Result<PbCommitFilesResponse, ControlMessageError> {
        let committed_primary_storage_infos = self
            .committed_primary_storage_infos
            .iter()
            .map(|(k, v)| (k.clone(), to_pb_storage_info(v)))
            .collect();
        let committed_replica_storage_infos = self
            .committed_replica_storage_infos
            .iter()
            .map(|(k, v)| (k.clone(), to_pb_storage_info(v)))
            .collect();
        let map_id_bitmap = to_pb_map_id_bitmap(&self.committed_map_id_bitmap)?;

        Ok(PbCommitFilesResponse {
            status: self.status.as_i32(),
            committed_primary_ids: self.committed_primary_ids.clone(),
            committed_replica_ids: self.committed_replica_ids.clone(),
            failed_primary_ids: self.failed_primary_ids.clone(),
            failed_replica_ids: self.failed_replica_ids.clone(),
            committed_primary_storage_infos,
            committed_replica_storage_infos,
            map_id_bitmap,
            total_written: self.total_written,
            file_count: self.file_count,
        })
    }

    /// Converts from wire [`PbCommitFilesResponse`].
    pub fn from_pb(pb: &PbCommitFilesResponse) -> Result<Self, ControlMessageError> {
        let status = StatusCode::from_i32(pb.status)?;
        let mut committed_primary_storage_infos =
            HashMap::with_capacity(pb.committed_primary_storage_infos.len());
        for (k, v) in &pb.committed_primary_storage_infos {
            committed_primary_storage_infos.insert(k.clone(), from_pb_storage_info(v)?);
        }
        let mut committed_replica_storage_infos =
            HashMap::with_capacity(pb.committed_replica_storage_infos.len());
        for (k, v) in &pb.committed_replica_storage_infos {
            committed_replica_storage_infos.insert(k.clone(), from_pb_storage_info(v)?);
        }
        let committed_map_id_bitmap = from_pb_map_id_bitmap(&pb.map_id_bitmap)?;

        Ok(Self {
            status,
            committed_primary_ids: pb.committed_primary_ids.clone(),
            committed_replica_ids: pb.committed_replica_ids.clone(),
            failed_primary_ids: pb.failed_primary_ids.clone(),
            failed_replica_ids: pb.failed_replica_ids.clone(),
            committed_primary_storage_infos,
            committed_replica_storage_infos,
            committed_map_id_bitmap,
            total_written: pb.total_written,
            file_count: pb.file_count,
        })
    }

    /// Encodes into a [`TransportMessage`] with [`MessageType::CommitFilesResponse`].
    pub fn to_transport_message(&self) -> Result<TransportMessage, ControlMessageError> {
        Ok(TransportMessage::from_proto(
            MessageType::CommitFilesResponse,
            &self.to_pb()?,
        ))
    }

    /// Decodes from a [`TransportMessage`] with [`MessageType::CommitFilesResponse`].
    pub fn from_transport_message(msg: &TransportMessage) -> Result<Self, ControlMessageError> {
        expect_message_type(msg, MessageType::CommitFilesResponse)?;
        let pb = PbCommitFilesResponse::decode(msg.payload())?;
        Self::from_pb(&pb)
    }
}

/// Slot destruction request sent to a Worker (`MessageType::Destroy = 32`).
///
/// Mirrors `ControlMessages.DestroyWorkerSlots`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DestroyWorkerSlots {
    pub shuffle_key: String,
    pub primary_locations: Vec<String>,
    pub replica_locations: Vec<String>,
    pub mock_failure: bool,
}

impl DestroyWorkerSlots {
    /// Converts into wire [`PbDestroyWorkerSlots`].
    pub fn to_pb(&self) -> PbDestroyWorkerSlots {
        PbDestroyWorkerSlots {
            shuffle_key: self.shuffle_key.clone(),
            primary_locations: self.primary_locations.clone(),
            replica_location: self.replica_locations.clone(),
            mock_failure: self.mock_failure,
        }
    }

    /// Converts from wire [`PbDestroyWorkerSlots`].
    pub fn from_pb(pb: &PbDestroyWorkerSlots) -> Self {
        Self {
            shuffle_key: pb.shuffle_key.clone(),
            primary_locations: pb.primary_locations.clone(),
            replica_locations: pb.replica_location.clone(),
            mock_failure: pb.mock_failure,
        }
    }

    /// Encodes into a [`TransportMessage`] with [`MessageType::Destroy`].
    pub fn to_transport_message(&self) -> TransportMessage {
        TransportMessage::from_proto(MessageType::Destroy, &self.to_pb())
    }

    /// Decodes from a [`TransportMessage`] with [`MessageType::Destroy`].
    pub fn from_transport_message(msg: &TransportMessage) -> Result<Self, ControlMessageError> {
        expect_message_type(msg, MessageType::Destroy)?;
        let pb = PbDestroyWorkerSlots::decode(msg.payload())?;
        Ok(Self::from_pb(&pb))
    }
}

/// Worker response to [`DestroyWorkerSlots`] (`MessageType::DestroyResponse = 33`).
///
/// Mirrors `ControlMessages.DestroyWorkerSlotsResponse`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DestroyWorkerSlotsResponse {
    pub status: StatusCode,
    pub failed_primaries: Vec<String>,
    pub failed_replicas: Vec<String>,
}

impl DestroyWorkerSlotsResponse {
    /// Converts into wire [`PbDestroyWorkerSlotsResponse`].
    pub fn to_pb(&self) -> PbDestroyWorkerSlotsResponse {
        PbDestroyWorkerSlotsResponse {
            status: self.status.as_i32(),
            failed_primaries: self.failed_primaries.clone(),
            failed_replicas: self.failed_replicas.clone(),
        }
    }

    /// Converts from wire [`PbDestroyWorkerSlotsResponse`].
    pub fn from_pb(pb: &PbDestroyWorkerSlotsResponse) -> Result<Self, ControlMessageError> {
        Ok(Self {
            status: StatusCode::from_i32(pb.status)?,
            failed_primaries: pb.failed_primaries.clone(),
            failed_replicas: pb.failed_replicas.clone(),
        })
    }

    /// Encodes into a [`TransportMessage`] with [`MessageType::DestroyResponse`].
    pub fn to_transport_message(&self) -> TransportMessage {
        TransportMessage::from_proto(MessageType::DestroyResponse, &self.to_pb())
    }

    /// Decodes from a [`TransportMessage`] with [`MessageType::DestroyResponse`].
    pub fn from_transport_message(msg: &TransportMessage) -> Result<Self, ControlMessageError> {
        expect_message_type(msg, MessageType::DestroyResponse)?;
        let pb = PbDestroyWorkerSlotsResponse::decode(msg.payload())?;
        Self::from_pb(&pb)
    }
}

/// Graceful/immediate worker shutdown notification to Master (`MessageType::WorkerLost = 43`).
///
/// Mirrors `ControlMessages.WorkerLost` / `PbWorkerLost`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerLost {
    pub host: String,
    pub rpc_port: i32,
    pub push_port: i32,
    pub fetch_port: i32,
    pub replicate_port: i32,
    pub request_id: String,
}

impl WorkerLost {
    /// Converts into wire [`PbWorkerLost`].
    pub fn to_pb(&self) -> PbWorkerLost {
        PbWorkerLost {
            host: self.host.clone(),
            rpc_port: self.rpc_port,
            push_port: self.push_port,
            fetch_port: self.fetch_port,
            replicate_port: self.replicate_port,
            request_id: self.request_id.clone(),
        }
    }

    /// Converts from wire [`PbWorkerLost`].
    pub fn from_pb(pb: &PbWorkerLost) -> Self {
        Self {
            host: pb.host.clone(),
            rpc_port: pb.rpc_port,
            push_port: pb.push_port,
            fetch_port: pb.fetch_port,
            replicate_port: pb.replicate_port,
            request_id: pb.request_id.clone(),
        }
    }

    /// Encodes into a [`TransportMessage`] with [`MessageType::WorkerLost`].
    pub fn to_transport_message(&self) -> TransportMessage {
        TransportMessage::from_proto(MessageType::WorkerLost, &self.to_pb())
    }

    /// Decodes from a [`TransportMessage`] with [`MessageType::WorkerLost`].
    pub fn from_transport_message(msg: &TransportMessage) -> Result<Self, ControlMessageError> {
        expect_message_type(msg, MessageType::WorkerLost)?;
        let pb = PbWorkerLost::decode(msg.payload())?;
        Ok(Self::from_pb(&pb))
    }
}

/// Builds a [`PbWorkerLostResponse`], mirroring `ControlMessages.WorkerLostResponse.apply`.
#[inline]
pub fn worker_lost_response(success: bool) -> PbWorkerLostResponse {
    PbWorkerLostResponse { success }
}

/// Report unavailable workers to Master (`MessageType::ReportWorkerFailure = 25`).
///
/// Mirrors `ControlMessages.ReportWorkerUnavailable`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReportWorkerUnavailable {
    pub unavailable: Vec<WorkerInfo>,
    pub request_id: String,
}

impl ReportWorkerUnavailable {
    /// Creates a new `ReportWorkerUnavailable` with default [`ZERO_UUID`] request ID.
    pub fn new(unavailable: Vec<WorkerInfo>) -> Self {
        Self {
            unavailable,
            request_id: ZERO_UUID.to_string(),
        }
    }

    /// Converts into wire [`PbReportWorkerUnavailable`], eliminating user resource consumption
    /// while preserving disk info (matching `PbSerDeUtils.toPbWorkerInfo(_, true, false)`).
    pub fn to_pb(&self) -> PbReportWorkerUnavailable {
        PbReportWorkerUnavailable {
            unavailable: self
                .unavailable
                .iter()
                .map(|w| to_pb_worker_info(w, true, false))
                .collect(),
            request_id: self.request_id.clone(),
        }
    }

    /// Converts from wire [`PbReportWorkerUnavailable`].
    pub fn from_pb(pb: &PbReportWorkerUnavailable) -> Result<Self, ControlMessageError> {
        let unavailable = pb
            .unavailable
            .iter()
            .map(from_pb_worker_info)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            unavailable,
            request_id: pb.request_id.clone(),
        })
    }

    /// Encodes into a [`TransportMessage`] with [`MessageType::ReportWorkerFailure`].
    pub fn to_transport_message(&self) -> TransportMessage {
        TransportMessage::from_proto(MessageType::ReportWorkerFailure, &self.to_pb())
    }

    /// Decodes from a [`TransportMessage`] with [`MessageType::ReportWorkerFailure`].
    pub fn from_transport_message(msg: &TransportMessage) -> Result<Self, ControlMessageError> {
        expect_message_type(msg, MessageType::ReportWorkerFailure)?;
        let pb = PbReportWorkerUnavailable::decode(msg.payload())?;
        Self::from_pb(&pb)
    }
}

/// Report decommissioning workers to Master (`MessageType::ReportWorkerDecommission = 82`).
///
/// Mirrors `ControlMessages.ReportWorkerDecommission`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReportWorkerDecommission {
    pub workers: Vec<WorkerInfo>,
    pub request_id: String,
}

impl ReportWorkerDecommission {
    /// Creates a new `ReportWorkerDecommission` with default [`ZERO_UUID`] request ID.
    pub fn new(workers: Vec<WorkerInfo>) -> Self {
        Self {
            workers,
            request_id: ZERO_UUID.to_string(),
        }
    }

    /// Converts into wire [`PbReportWorkerDecommission`], eliminating user resource consumption
    /// while preserving disk info (matching `PbSerDeUtils.toPbWorkerInfo(_, true, false)`).
    pub fn to_pb(&self) -> PbReportWorkerDecommission {
        PbReportWorkerDecommission {
            workers: self
                .workers
                .iter()
                .map(|w| to_pb_worker_info(w, true, false))
                .collect(),
            request_id: self.request_id.clone(),
        }
    }

    /// Converts from wire [`PbReportWorkerDecommission`].
    pub fn from_pb(pb: &PbReportWorkerDecommission) -> Result<Self, ControlMessageError> {
        let workers = pb
            .workers
            .iter()
            .map(from_pb_worker_info)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            workers,
            request_id: pb.request_id.clone(),
        })
    }

    /// Encodes into a [`TransportMessage`] with [`MessageType::ReportWorkerDecommission`].
    pub fn to_transport_message(&self) -> TransportMessage {
        TransportMessage::from_proto(MessageType::ReportWorkerDecommission, &self.to_pb())
    }

    /// Decodes from a [`TransportMessage`] with [`MessageType::ReportWorkerDecommission`].
    pub fn from_transport_message(msg: &TransportMessage) -> Result<Self, ControlMessageError> {
        expect_message_type(msg, MessageType::ReportWorkerDecommission)?;
        let pb = PbReportWorkerDecommission::decode(msg.payload())?;
        Self::from_pb(&pb)
    }
}

/// Builds a [`PbApplicationMetaRequest`] for fetching an application's SASL secret from Master.
#[inline]
pub fn application_meta_request(app_id: impl Into<String>) -> PbApplicationMetaRequest {
    PbApplicationMetaRequest {
        app_id: app_id.into(),
    }
}

// ---------------------------------------------------------------------------
// Additional ControlMessages.scala message types
// ---------------------------------------------------------------------------

/// `ControlMessages.RegisterShuffle` (`MessageType::RegisterShuffle = 4`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegisterShuffle {
    pub shuffle_id: i32,
    pub num_mappers: i32,
    pub num_partitions: i32,
    pub serde_version: SerdeVersion,
}

/// `ControlMessages.RegisterShuffleResponse` (`MessageType::RegisterShuffleResponse = 5`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegisterShuffleResponse {
    pub status: StatusCode,
    pub partition_locations: Vec<PartitionLocation>,
    pub serde_version: SerdeVersion,
}

/// `ControlMessages.RequestSlots` (`MessageType::RequestSlots = 6`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestSlots {
    pub application_id: String,
    pub shuffle_id: i32,
    pub partition_id_list: Vec<i32>,
    pub hostname: String,
    pub should_replicate: bool,
    pub should_rack_aware: bool,
    pub user_identifier: UserIdentifier,
    pub max_workers: i32,
    pub available_storage_types: i32,
    pub excluded_workers: Vec<WorkerInfo>,
    pub packed: bool,
    pub tags_expr: String,
    pub request_id: String,
}

/// `ControlMessages.RequestSlotsResponse` (`MessageType::RequestSlotsResponse = 9`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestSlotsResponse {
    pub status: StatusCode,
    pub worker_resource: WorkerResource,
    pub packed: bool,
}

/// Partition revival request item (`org.apache.celeborn.common.protocol.ReviveRequest`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReviveRequest {
    pub shuffle_id: i32,
    pub map_id: i32,
    pub attempt_id: i32,
    pub partition_id: i32,
    pub epoch: i32,
    pub loc: Option<PartitionLocation>,
    pub cause: StatusCode,
    pub revive_status: StatusCode,
}

/// `ControlMessages.Revive` (`MessageType::ChangeLocation = 10`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Revive {
    pub shuffle_id: i32,
    pub map_ids: Vec<i32>,
    pub revive_requests: Vec<ReviveRequest>,
    pub serde_version: SerdeVersion,
}

/// Per-partition outcome entry in [`ChangeLocationResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangeLocationPartitionEntry {
    pub status: StatusCode,
    pub old_available: bool,
    pub partition: Option<PartitionLocation>,
}

/// `ControlMessages.ChangeLocationResponse` (`MessageType::ChangeLocationResponse = 11`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangeLocationResponse {
    pub ended_map_ids: Vec<i32>,
    pub new_locs: HashMap<i32, ChangeLocationPartitionEntry>,
    pub serde_version: SerdeVersion,
}

/// `ControlMessages.MapperEnd` (`MessageType::MapperEnd = 12`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MapperEnd {
    pub shuffle_id: i32,
    pub map_id: i32,
    pub attempt_id: i32,
    pub num_mappers: i32,
    pub partition_id: i32,
    pub failed_batch_set: HashMap<String, LocationPushFailedBatches>,
    pub num_partitions: i32,
    pub crc32_per_partition: Vec<i32>,
    pub bytes_written_per_partition: Vec<i64>,
    pub serde_version: SerdeVersion,
}

/// `ControlMessages.MapperEndResponse` (`MessageType::MapperEndResponse = 13`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MapperEndResponse {
    pub status: StatusCode,
    pub serde_version: SerdeVersion,
}

/// `ControlMessages.ReadReducerPartitionEnd` (`MessageType::ReadReducerPartitionEnd = 94`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadReducerPartitionEnd {
    pub shuffle_id: i32,
    pub partition_id: i32,
    /// Maps to wire field `PbReadReducerPartitionEnd.startMaxIndex`.
    pub start_map_index: i32,
    pub end_map_index: i32,
    pub crc32: i32,
    pub bytes_written: i64,
}

/// `ControlMessages.GetReducerFileGroup` (`MessageType::GetReducerFileGroup = 14`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GetReducerFileGroup {
    pub shuffle_id: i32,
    pub is_segment_granularity_visible: bool,
    pub serde_version: SerdeVersion,
}

/// `ControlMessages.GetReducerFileGroupResponse` (`MessageType::GetReducerFileGroupResponse = 15`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GetReducerFileGroupResponse {
    pub status: StatusCode,
    pub file_group: HashMap<i32, Vec<PartitionLocation>>,
    pub attempts: Vec<i32>,
    pub partition_ids: HashSet<i32>,
    pub push_failed_batches: HashMap<String, LocationPushFailedBatches>,
    pub broadcast: Bytes,
    pub serde_version: SerdeVersion,
}

/// `ControlMessages.StageEnd` (`MessageType::StageEnd = 45`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StageEnd {
    pub shuffle_id: i32,
}

/// `ControlMessages.StageEndResponse` (`MessageType::StageEndResponse = 46`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StageEndResponse {
    pub status: StatusCode,
}

/// `ControlMessages.ApplicationLost` (`MessageType::ApplicationLost = 18`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApplicationLost {
    pub app_id: String,
    pub request_id: String,
}

/// `ControlMessages.ApplicationLostResponse` (`MessageType::ApplicationLostResponse = 19`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ApplicationLostResponse {
    pub status: StatusCode,
}

/// `ControlMessages.RegisterApplicationInfo` (`MessageType::RegisterApplicationInfo = 96`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegisterApplicationInfo {
    pub application_id: String,
    pub user_identifier: UserIdentifier,
    pub extra_info: HashMap<String, String>,
    pub request_id: String,
}

/// `ControlMessages.HeartbeatFromApplication` (`MessageType::HeartbeatFromApplication = 20`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeartbeatFromApplication {
    pub app_id: String,
    pub total_written: i64,
    pub file_count: i64,
    pub shuffle_count: i64,
    pub application_count: i64,
    pub shuffle_fallback_counts: HashMap<String, i64>,
    pub application_fallback_counts: HashMap<String, i64>,
    pub need_checked_worker_list: Vec<WorkerInfo>,
    pub request_id: String,
    pub should_response: bool,
}

/// `ControlMessages.CheckQuota` (`MessageType::CheckQuota = 23`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckQuota {
    pub user_identifier: UserIdentifier,
}

/// `ControlMessages.CheckQuotaResponse` (`MessageType::CheckQuotaResponse = 24`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckQuotaResponse {
    pub is_available: bool,
    pub reason: String,
}

/// `ControlMessages.HeartbeatFromApplicationResponse`
/// (`MessageType::HeartbeatFromApplicationResponse = 49`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeartbeatFromApplicationResponse {
    pub status_code: StatusCode,
    pub excluded_workers: Vec<WorkerInfo>,
    pub unknown_workers: Vec<WorkerInfo>,
    pub shutting_workers: Vec<WorkerInfo>,
    pub registered_shuffles: Vec<i32>,
    pub check_quota_response: CheckQuotaResponse,
}

// ---------------------------------------------------------------------------
// Unified ControlMessage enum & dispatch
// ---------------------------------------------------------------------------

/// Typed union of all Celeborn control-plane messages mapped by `ControlMessages`.
///
/// Large struct payloads are boxed so `ControlMessage` remains compact on the stack.
#[derive(Debug, Clone)]
pub enum ControlMessage {
    // --- Worker <-> Master lifecycle & status ---
    RegisterWorker(Box<RegisterWorker>),
    RegisterWorkerResponse(PbRegisterWorkerResponse),
    HeartbeatFromWorker(Box<HeartbeatFromWorker>),
    HeartbeatFromWorkerResponse(HeartbeatFromWorkerResponse),
    ReserveSlots(Box<ReserveSlots>),
    ReserveSlotsResponse(ReserveSlotsResponse),
    CommitFiles(Box<CommitFiles>),
    CommitFilesResponse(Box<CommitFilesResponse>),
    DestroyWorkerSlots(Box<DestroyWorkerSlots>),
    DestroyWorkerSlotsResponse(Box<DestroyWorkerSlotsResponse>),
    WorkerLost(Box<WorkerLost>),
    WorkerLostResponse(PbWorkerLostResponse),
    ReportWorkerUnavailable(Box<ReportWorkerUnavailable>),
    ReportWorkerDecommission(Box<ReportWorkerDecommission>),
    ApplicationMeta(ApplicationMeta),
    ApplicationMetaRequest(PbApplicationMetaRequest),
    OneWayMessageResponse,
    PushMergedDataSplitPartitionInfo(PbPushMergedDataSplitPartitionInfo),

    // --- Timer/internal singleton triggers ---
    CheckForWorkerTimeout,
    CheckForApplicationTimeout,
    CheckForDfsExpiredDirsTimeout,
    RemoveExpiredShuffle,

    // --- Shuffle / client / master control messages ---
    RegisterShuffle(RegisterShuffle),
    RegisterShuffleResponse(Box<RegisterShuffleResponse>),
    RegisterMapPartitionTask(PbRegisterMapPartitionTask),
    RequestSlots(Box<RequestSlots>),
    RequestSlotsResponse(Box<RequestSlotsResponse>),
    Revive(Box<Revive>),
    ChangeLocationResponse(Box<ChangeLocationResponse>),
    PartitionSplit(Box<PbPartitionSplit>),
    MapperEnd(Box<MapperEnd>),
    MapperEndResponse(MapperEndResponse),
    ReadReducerPartitionEnd(ReadReducerPartitionEnd),
    ReadReducerPartitionEndResponse(PbReadReducerPartitionEndResponse),
    GetReducerFileGroup(GetReducerFileGroup),
    GetReducerFileGroupResponse(Box<GetReducerFileGroupResponse>),
    GetShuffleId(PbGetShuffleId),
    GetShuffleIdResponse(PbGetShuffleIdResponse),
    ReportShuffleFetchFailure(PbReportShuffleFetchFailure),
    ReportShuffleFetchFailureResponse(PbReportShuffleFetchFailureResponse),
    ReportBarrierStageAttemptFailure(PbReportBarrierStageAttemptFailure),
    ReportBarrierStageAttemptFailureResponse(PbReportBarrierStageAttemptFailureResponse),
    GetStageEnd(PbGetStageEnd),
    GetStageEndResponse(PbGetStageEndResponse),
    StageEnd(StageEnd),
    StageEndResponse(StageEndResponse),
    UnregisterShuffle(PbUnregisterShuffle),
    UnregisterShuffleResponse(PbUnregisterShuffleResponse),
    BatchUnregisterShuffles(PbBatchUnregisterShuffles),
    BatchUnregisterShuffleResponse(PbBatchUnregisterShuffleResponse),
    ReviseLostShuffles(PbReviseLostShuffles),
    ReviseLostShufflesResponse(PbReviseLostShufflesResponse),
    ApplicationLost(ApplicationLost),
    ApplicationLostResponse(ApplicationLostResponse),
    RegisterApplicationInfo(Box<RegisterApplicationInfo>),
    HeartbeatFromApplication(Box<HeartbeatFromApplication>),
    HeartbeatFromApplicationResponse(Box<HeartbeatFromApplicationResponse>),
    CheckQuota(CheckQuota),
    CheckQuotaResponse(CheckQuotaResponse),
    CheckWorkersAvailable(PbCheckWorkersAvailable),
    CheckWorkersAvailableResponse(PbCheckWorkersAvailableResponse),
    WorkerExclude(Box<PbWorkerExclude>),
    WorkerExcludeResponse(PbWorkerExcludeResponse),
    RemoveWorkersUnavailableInfo(PbRemoveWorkersUnavailableInfo),
    WorkerEventRequest(PbWorkerEventRequest),
    WorkerEventResponse(PbWorkerEventResponse),
}

impl ControlMessage {
    /// Returns the wire [`MessageType`] associated with this control message.
    pub const fn message_type(&self) -> MessageType {
        match self {
            Self::RegisterWorker(_) => MessageType::RegisterWorker,
            Self::RegisterWorkerResponse(_) => MessageType::RegisterWorkerResponse,
            Self::HeartbeatFromWorker(_) => MessageType::HeartbeatFromWorker,
            Self::HeartbeatFromWorkerResponse(_) => MessageType::HeartbeatFromWorkerResponse,
            Self::ReserveSlots(_) => MessageType::ReserveSlots,
            Self::ReserveSlotsResponse(_) => MessageType::ReserveSlotsResponse,
            Self::CommitFiles(_) => MessageType::CommitFiles,
            Self::CommitFilesResponse(_) => MessageType::CommitFilesResponse,
            Self::DestroyWorkerSlots(_) => MessageType::Destroy,
            Self::DestroyWorkerSlotsResponse(_) => MessageType::DestroyResponse,
            Self::WorkerLost(_) => MessageType::WorkerLost,
            Self::WorkerLostResponse(_) => MessageType::WorkerLostResponse,
            Self::ReportWorkerUnavailable(_) => MessageType::ReportWorkerFailure,
            Self::ReportWorkerDecommission(_) => MessageType::ReportWorkerDecommission,
            Self::ApplicationMeta(_) => MessageType::ApplicationMeta,
            Self::ApplicationMetaRequest(_) => MessageType::ApplicationMetaRequest,
            Self::OneWayMessageResponse => MessageType::OneWayMessageResponse,
            Self::PushMergedDataSplitPartitionInfo(_) => {
                MessageType::PushMergedDataSplitPartitionInfo
            }
            Self::CheckForWorkerTimeout => MessageType::CheckWorkerTimeout,
            Self::CheckForApplicationTimeout => MessageType::CheckApplicationTimeout,
            Self::CheckForDfsExpiredDirsTimeout => MessageType::CheckForDfsExpiredDirsTimeout,
            Self::RemoveExpiredShuffle => MessageType::RemoveExpiredShuffle,
            Self::RegisterShuffle(_) => MessageType::RegisterShuffle,
            Self::RegisterShuffleResponse(_) => MessageType::RegisterShuffleResponse,
            Self::RegisterMapPartitionTask(_) => MessageType::RegisterMapPartitionTask,
            Self::RequestSlots(_) => MessageType::RequestSlots,
            Self::RequestSlotsResponse(_) => MessageType::RequestSlotsResponse,
            Self::Revive(_) => MessageType::ChangeLocation,
            Self::ChangeLocationResponse(_) => MessageType::ChangeLocationResponse,
            Self::PartitionSplit(_) => MessageType::PartitionSplit,
            Self::MapperEnd(_) => MessageType::MapperEnd,
            Self::MapperEndResponse(_) => MessageType::MapperEndResponse,
            Self::ReadReducerPartitionEnd(_) => MessageType::ReadReducerPartitionEnd,
            Self::ReadReducerPartitionEndResponse(_) => {
                MessageType::ReadReducerPartitionEndResponse
            }
            Self::GetReducerFileGroup(_) => MessageType::GetReducerFileGroup,
            Self::GetReducerFileGroupResponse(_) => MessageType::GetReducerFileGroupResponse,
            Self::GetShuffleId(_) => MessageType::GetShuffleId,
            Self::GetShuffleIdResponse(_) => MessageType::GetShuffleIdResponse,
            Self::ReportShuffleFetchFailure(_) => MessageType::ReportShuffleFetchFailure,
            Self::ReportShuffleFetchFailureResponse(_) => {
                MessageType::ReportShuffleFetchFailureResponse
            }
            Self::ReportBarrierStageAttemptFailure(_) => {
                MessageType::ReportBarrierStageAttemptFailure
            }
            Self::ReportBarrierStageAttemptFailureResponse(_) => {
                MessageType::ReportBarrierStageAttemptFailureResponse
            }
            Self::GetStageEnd(_) => MessageType::GetStageEnd,
            Self::GetStageEndResponse(_) => MessageType::GetStageEndResponse,
            Self::StageEnd(_) => MessageType::StageEnd,
            Self::StageEndResponse(_) => MessageType::StageEndResponse,
            Self::UnregisterShuffle(_) => MessageType::UnregisterShuffle,
            Self::UnregisterShuffleResponse(_) => MessageType::UnregisterShuffleResponse,
            Self::BatchUnregisterShuffles(_) => MessageType::BatchUnregisterShuffles,
            Self::BatchUnregisterShuffleResponse(_) => MessageType::BatchUnregisterShuffleResponse,
            Self::ReviseLostShuffles(_) => MessageType::ReviseLostShuffles,
            Self::ReviseLostShufflesResponse(_) => MessageType::ReviseLostShufflesResponse,
            Self::ApplicationLost(_) => MessageType::ApplicationLost,
            Self::ApplicationLostResponse(_) => MessageType::ApplicationLostResponse,
            Self::RegisterApplicationInfo(_) => MessageType::RegisterApplicationInfo,
            Self::HeartbeatFromApplication(_) => MessageType::HeartbeatFromApplication,
            Self::HeartbeatFromApplicationResponse(_) => {
                MessageType::HeartbeatFromApplicationResponse
            }
            Self::CheckQuota(_) => MessageType::CheckQuota,
            Self::CheckQuotaResponse(_) => MessageType::CheckQuotaResponse,
            Self::CheckWorkersAvailable(_) => MessageType::CheckWorkersAvailable,
            Self::CheckWorkersAvailableResponse(_) => MessageType::CheckWorkersAvailableResponse,
            Self::WorkerExclude(_) => MessageType::WorkerExclude,
            Self::WorkerExcludeResponse(_) => MessageType::WorkerExcludeResponse,
            Self::RemoveWorkersUnavailableInfo(_) => MessageType::RemoveWorkersUnavailableInfo,
            Self::WorkerEventRequest(_) => MessageType::WorkerEventRequest,
            Self::WorkerEventResponse(_) => MessageType::WorkerEventResponse,
        }
    }

    /// Returns the [`SerdeVersion`] carried by this control message (`V1` unless explicitly set).
    pub const fn serde_version(&self) -> SerdeVersion {
        match self {
            Self::RegisterShuffle(m) => m.serde_version,
            Self::RegisterShuffleResponse(m) => m.serde_version,
            Self::Revive(m) => m.serde_version,
            Self::ChangeLocationResponse(m) => m.serde_version,
            Self::MapperEnd(m) => m.serde_version,
            Self::MapperEndResponse(m) => m.serde_version,
            Self::GetReducerFileGroup(m) => m.serde_version,
            Self::GetReducerFileGroupResponse(m) => m.serde_version,
            _ => SerdeVersion::V1,
        }
    }

    /// Returns the Ratis idempotency `request_id` if this message carries one.
    pub fn request_id(&self) -> Option<&str> {
        match self {
            Self::RegisterWorker(m) => Some(&m.request_id),
            Self::HeartbeatFromWorker(m) => Some(&m.request_id),
            Self::WorkerLost(m) => Some(&m.request_id),
            Self::ReportWorkerUnavailable(m) => Some(&m.request_id),
            Self::ReportWorkerDecommission(m) => Some(&m.request_id),
            Self::RequestSlots(m) => Some(&m.request_id),
            Self::ApplicationLost(m) => Some(&m.request_id),
            Self::RegisterApplicationInfo(m) => Some(&m.request_id),
            Self::HeartbeatFromApplication(m) => Some(&m.request_id),
            Self::UnregisterShuffle(m) => Some(&m.request_id),
            Self::BatchUnregisterShuffles(m) => Some(&m.request_id),
            Self::ReviseLostShuffles(m) => Some(&m.request_id),
            Self::WorkerExclude(m) => Some(&m.request_id),
            Self::RemoveWorkersUnavailableInfo(m) => Some(&m.request_id),
            Self::WorkerEventRequest(m) => Some(&m.request_id),
            _ => None,
        }
    }

    /// Updates the Ratis idempotency `request_id` if this message carries one.
    ///
    /// Returns `true` if updated, or `false` if this variant has no `request_id`.
    pub fn set_request_id(&mut self, request_id: impl Into<String>) -> bool {
        match self {
            Self::RegisterWorker(m) => m.request_id = request_id.into(),
            Self::HeartbeatFromWorker(m) => m.request_id = request_id.into(),
            Self::WorkerLost(m) => m.request_id = request_id.into(),
            Self::ReportWorkerUnavailable(m) => m.request_id = request_id.into(),
            Self::ReportWorkerDecommission(m) => m.request_id = request_id.into(),
            Self::RequestSlots(m) => m.request_id = request_id.into(),
            Self::ApplicationLost(m) => m.request_id = request_id.into(),
            Self::RegisterApplicationInfo(m) => m.request_id = request_id.into(),
            Self::HeartbeatFromApplication(m) => m.request_id = request_id.into(),
            Self::UnregisterShuffle(m) => m.request_id = request_id.into(),
            Self::BatchUnregisterShuffles(m) => m.request_id = request_id.into(),
            Self::ReviseLostShuffles(m) => m.request_id = request_id.into(),
            Self::WorkerExclude(m) => m.request_id = request_id.into(),
            Self::RemoveWorkersUnavailableInfo(m) => m.request_id = request_id.into(),
            Self::WorkerEventRequest(m) => m.request_id = request_id.into(),
            _ => return false,
        }
        true
    }

    /// Encodes this control message into a wire [`TransportMessage`].
    ///
    /// Mirrors `ControlMessages.toTransportMessage`.
    pub fn to_transport_message(&self) -> Result<TransportMessage, ControlMessageError> {
        let msg = match self {
            Self::RegisterWorker(m) => m.to_transport_message(),
            Self::RegisterWorkerResponse(pb) => {
                TransportMessage::from_proto(MessageType::RegisterWorkerResponse, pb)
            }
            Self::HeartbeatFromWorker(m) => m.to_transport_message(),
            Self::HeartbeatFromWorkerResponse(m) => m.to_transport_message(),
            Self::ReserveSlots(m) => m.to_transport_message()?,
            Self::ReserveSlotsResponse(m) => m.to_transport_message(),
            Self::CommitFiles(m) => m.to_transport_message(),
            Self::CommitFilesResponse(m) => m.to_transport_message()?,
            Self::DestroyWorkerSlots(m) => m.to_transport_message(),
            Self::DestroyWorkerSlotsResponse(m) => m.to_transport_message(),
            Self::WorkerLost(m) => m.to_transport_message(),
            Self::WorkerLostResponse(pb) => {
                TransportMessage::from_proto(MessageType::WorkerLostResponse, pb)
            }
            Self::ReportWorkerUnavailable(m) => m.to_transport_message(),
            Self::ReportWorkerDecommission(m) => m.to_transport_message(),
            Self::ApplicationMeta(meta) => TransportMessage::from_proto(
                MessageType::ApplicationMeta,
                &to_pb_application_meta(meta),
            ),
            Self::ApplicationMetaRequest(pb) => {
                TransportMessage::from_proto(MessageType::ApplicationMetaRequest, pb)
            }
            Self::OneWayMessageResponse => {
                TransportMessage::new(MessageType::OneWayMessageResponse, Bytes::new())
            }
            Self::PushMergedDataSplitPartitionInfo(pb) => {
                TransportMessage::from_proto(MessageType::PushMergedDataSplitPartitionInfo, pb)
            }

            Self::CheckForWorkerTimeout => {
                TransportMessage::new(MessageType::CheckWorkerTimeout, Bytes::new())
            }
            Self::CheckForApplicationTimeout => {
                TransportMessage::new(MessageType::CheckApplicationTimeout, Bytes::new())
            }
            Self::CheckForDfsExpiredDirsTimeout => {
                TransportMessage::new(MessageType::CheckForDfsExpiredDirsTimeout, Bytes::new())
            }
            Self::RemoveExpiredShuffle => {
                TransportMessage::new(MessageType::RemoveExpiredShuffle, Bytes::new())
            }

            Self::RegisterShuffle(m) => {
                let pb = PbRegisterShuffle {
                    shuffle_id: m.shuffle_id,
                    num_mappers: m.num_mappers,
                    num_partitions: m.num_partitions,
                };
                TransportMessage::from_proto_with_version(
                    MessageType::RegisterShuffle,
                    &pb,
                    m.serde_version,
                )
            }
            Self::RegisterShuffleResponse(m) => {
                let pb = PbRegisterShuffleResponse {
                    status: m.status.as_i32(),
                    partition_locations: Vec::new(),
                    packed_partition_locations_pair: Some(to_pb_packed_partition_locations_pair(
                        &m.partition_locations,
                    )?),
                };
                TransportMessage::from_proto_with_version(
                    MessageType::RegisterShuffleResponse,
                    &pb,
                    m.serde_version,
                )
            }
            Self::RegisterMapPartitionTask(pb) => {
                TransportMessage::from_proto(MessageType::RegisterMapPartitionTask, pb)
            }
            Self::RequestSlots(m) => {
                let pb = PbRequestSlots {
                    application_id: m.application_id.clone(),
                    shuffle_id: m.shuffle_id,
                    partition_id_list: m.partition_id_list.clone(),
                    hostname: m.hostname.clone(),
                    should_replicate: m.should_replicate,
                    request_id: m.request_id.clone(),
                    storage_type: 0,
                    user_identifier: Some(to_pb_user_identifier(&m.user_identifier)),
                    should_rack_aware: m.should_rack_aware,
                    max_workers: m.max_workers,
                    available_storage_types: m.available_storage_types,
                    excluded_worker_set: m
                        .excluded_workers
                        .iter()
                        .map(|w| to_pb_worker_info(w, true, true))
                        .collect(),
                    packed: m.packed,
                    tags_expr: m.tags_expr.clone(),
                };
                TransportMessage::from_proto(MessageType::RequestSlots, &pb)
            }
            Self::RequestSlotsResponse(m) => {
                let (worker_resource, packed_worker_resource) = if m.worker_resource.is_empty() {
                    (HashMap::new(), HashMap::new())
                } else if m.packed {
                    (
                        HashMap::new(),
                        to_pb_packed_worker_resource(&m.worker_resource)?,
                    )
                } else {
                    (to_pb_worker_resource(&m.worker_resource)?, HashMap::new())
                };
                let pb = PbRequestSlotsResponse {
                    status: m.status.as_i32(),
                    worker_resource,
                    packed_worker_resource,
                };
                TransportMessage::from_proto(MessageType::RequestSlotsResponse, &pb)
            }
            Self::Revive(m) => {
                let mut partition_info = Vec::with_capacity(m.revive_requests.len());
                for req in &m.revive_requests {
                    let partition = match req.loc.as_ref() {
                        Some(loc) => Some(to_pb_partition_location(loc)?),
                        None => None,
                    };
                    partition_info.push(PbRevivePartitionInfo {
                        partition_id: req.partition_id,
                        epoch: req.epoch,
                        partition,
                        status: req.cause.as_i32(),
                    });
                }
                let pb = PbRevive {
                    shuffle_id: m.shuffle_id,
                    map_id: m.map_ids.clone(),
                    partition_info,
                };
                TransportMessage::from_proto_with_version(
                    MessageType::ChangeLocation,
                    &pb,
                    m.serde_version,
                )
            }
            Self::ChangeLocationResponse(m) => {
                let mut keys: Vec<i32> = m.new_locs.keys().copied().collect();
                keys.sort_unstable();
                let mut partition_info = Vec::with_capacity(keys.len());
                for partition_id in keys {
                    if let Some(entry) = m.new_locs.get(&partition_id) {
                        let partition = match entry.partition.as_ref() {
                            Some(loc) => Some(to_pb_partition_location(loc)?),
                            None => None,
                        };
                        partition_info.push(PbChangeLocationPartitionInfo {
                            partition_id,
                            status: entry.status.as_i32(),
                            partition,
                            old_available: entry.old_available,
                        });
                    }
                }
                let pb = PbChangeLocationResponse {
                    ended_map_id: m.ended_map_ids.clone(),
                    partition_info,
                };
                TransportMessage::from_proto_with_version(
                    MessageType::ChangeLocationResponse,
                    &pb,
                    m.serde_version,
                )
            }
            Self::PartitionSplit(pb) => {
                TransportMessage::from_proto(MessageType::PartitionSplit, pb.as_ref())
            }
            Self::MapperEnd(m) => {
                if m.crc32_per_partition.len() != m.bytes_written_per_partition.len() {
                    return Err(ControlMessageError::InvalidPayload(format!(
                        "MapperEnd crc32_per_partition length ({}) != bytes_written_per_partition length ({})",
                        m.crc32_per_partition.len(),
                        m.bytes_written_per_partition.len()
                    )));
                }
                let push_failure_batches = m
                    .failed_batch_set
                    .iter()
                    .map(|(k, v)| (k.clone(), to_pb_location_push_failed_batches(v)))
                    .collect();
                let pb = PbMapperEnd {
                    shuffle_id: m.shuffle_id,
                    map_id: m.map_id,
                    attempt_id: m.attempt_id,
                    num_mappers: m.num_mappers,
                    partition_id: m.partition_id,
                    push_failure_batches,
                    num_partitions: m.num_partitions,
                    crc32_per_partition: m.crc32_per_partition.clone(),
                    bytes_written_per_partition: m.bytes_written_per_partition.clone(),
                };
                TransportMessage::from_proto_with_version(
                    MessageType::MapperEnd,
                    &pb,
                    m.serde_version,
                )
            }
            Self::MapperEndResponse(m) => {
                let pb = PbMapperEndResponse {
                    status: m.status.as_i32(),
                };
                TransportMessage::from_proto_with_version(
                    MessageType::MapperEndResponse,
                    &pb,
                    m.serde_version,
                )
            }
            Self::ReadReducerPartitionEnd(m) => {
                let pb = PbReadReducerPartitionEnd {
                    shuffle_id: m.shuffle_id,
                    partition_id: m.partition_id,
                    start_max_index: m.start_map_index,
                    end_map_index: m.end_map_index,
                    crc32: m.crc32,
                    bytes_written: m.bytes_written,
                };
                TransportMessage::from_proto(MessageType::ReadReducerPartitionEnd, &pb)
            }
            Self::ReadReducerPartitionEndResponse(pb) => {
                TransportMessage::from_proto(MessageType::ReadReducerPartitionEndResponse, pb)
            }
            Self::GetReducerFileGroup(m) => {
                let pb = PbGetReducerFileGroup {
                    shuffle_id: m.shuffle_id,
                    is_segment_granularity_visible: m.is_segment_granularity_visible,
                };
                TransportMessage::from_proto_with_version(
                    MessageType::GetReducerFileGroup,
                    &pb,
                    m.serde_version,
                )
            }
            Self::GetReducerFileGroupResponse(m) => {
                let mut file_groups = HashMap::with_capacity(m.file_group.len());
                for (&partition_id, locs) in &m.file_group {
                    file_groups.insert(
                        partition_id,
                        PbFileGroup {
                            locations: Vec::new(),
                            partition_locations_pair: Some(to_pb_packed_partition_locations_pair(
                                locs,
                            )?),
                        },
                    );
                }
                let mut partition_ids: Vec<i32> = m.partition_ids.iter().copied().collect();
                partition_ids.sort_unstable();
                let push_failed_batches = m
                    .push_failed_batches
                    .iter()
                    .map(|(k, v)| (k.clone(), to_pb_location_push_failed_batches(v)))
                    .collect();
                let pb = PbGetReducerFileGroupResponse {
                    status: m.status.as_i32(),
                    file_groups,
                    attempts: m.attempts.clone(),
                    partition_ids,
                    push_failed_batches,
                    broadcast: m.broadcast.clone(),
                };
                TransportMessage::from_proto_with_version(
                    MessageType::GetReducerFileGroupResponse,
                    &pb,
                    m.serde_version,
                )
            }
            Self::GetShuffleId(pb) => TransportMessage::from_proto(MessageType::GetShuffleId, pb),
            Self::GetShuffleIdResponse(pb) => {
                TransportMessage::from_proto(MessageType::GetShuffleIdResponse, pb)
            }
            Self::ReportShuffleFetchFailure(pb) => {
                TransportMessage::from_proto(MessageType::ReportShuffleFetchFailure, pb)
            }
            Self::ReportShuffleFetchFailureResponse(pb) => {
                TransportMessage::from_proto(MessageType::ReportShuffleFetchFailureResponse, pb)
            }
            Self::ReportBarrierStageAttemptFailure(pb) => {
                TransportMessage::from_proto(MessageType::ReportBarrierStageAttemptFailure, pb)
            }
            Self::ReportBarrierStageAttemptFailureResponse(pb) => TransportMessage::from_proto(
                MessageType::ReportBarrierStageAttemptFailureResponse,
                pb,
            ),
            Self::GetStageEnd(pb) => TransportMessage::from_proto(MessageType::GetStageEnd, pb),
            Self::GetStageEndResponse(pb) => {
                TransportMessage::from_proto(MessageType::GetStageEndResponse, pb)
            }
            Self::StageEnd(m) => TransportMessage::from_proto(
                MessageType::StageEnd,
                &PbStageEnd {
                    shuffle_id: m.shuffle_id,
                },
            ),
            Self::StageEndResponse(m) => TransportMessage::from_proto(
                MessageType::StageEndResponse,
                &PbStageEndResponse {
                    status: m.status.as_i32(),
                },
            ),
            Self::UnregisterShuffle(pb) => {
                TransportMessage::from_proto(MessageType::UnregisterShuffle, pb)
            }
            Self::UnregisterShuffleResponse(pb) => {
                TransportMessage::from_proto(MessageType::UnregisterShuffleResponse, pb)
            }
            Self::BatchUnregisterShuffles(pb) => {
                TransportMessage::from_proto(MessageType::BatchUnregisterShuffles, pb)
            }
            Self::BatchUnregisterShuffleResponse(pb) => {
                TransportMessage::from_proto(MessageType::BatchUnregisterShuffleResponse, pb)
            }
            Self::ReviseLostShuffles(pb) => {
                TransportMessage::from_proto(MessageType::ReviseLostShuffles, pb)
            }
            Self::ReviseLostShufflesResponse(pb) => {
                TransportMessage::from_proto(MessageType::ReviseLostShufflesResponse, pb)
            }
            Self::ApplicationLost(m) => TransportMessage::from_proto(
                MessageType::ApplicationLost,
                &PbApplicationLost {
                    app_id: m.app_id.clone(),
                    request_id: m.request_id.clone(),
                },
            ),
            Self::ApplicationLostResponse(m) => TransportMessage::from_proto(
                MessageType::ApplicationLostResponse,
                &PbApplicationLostResponse {
                    status: m.status.as_i32(),
                },
            ),
            Self::RegisterApplicationInfo(m) => TransportMessage::from_proto(
                MessageType::RegisterApplicationInfo,
                &PbRegisterApplicationInfo {
                    app_id: m.application_id.clone(),
                    user_identifier: Some(to_pb_user_identifier(&m.user_identifier)),
                    extra_info: m.extra_info.clone(),
                    request_id: m.request_id.clone(),
                },
            ),
            Self::HeartbeatFromApplication(m) => TransportMessage::from_proto(
                MessageType::HeartbeatFromApplication,
                &PbHeartbeatFromApplication {
                    app_id: m.app_id.clone(),
                    total_written: m.total_written,
                    file_count: m.file_count,
                    request_id: m.request_id.clone(),
                    need_checked_worker_list: m
                        .need_checked_worker_list
                        .iter()
                        .map(|w| to_pb_worker_info(w, true, true))
                        .collect(),
                    should_response: m.should_response,
                    shuffle_count: m.shuffle_count,
                    shuffle_fallback_counts: m.shuffle_fallback_counts.clone(),
                    application_count: m.application_count,
                    application_fallback_counts: m.application_fallback_counts.clone(),
                    heartbeat_info: None,
                },
            ),
            Self::HeartbeatFromApplicationResponse(m) => TransportMessage::from_proto(
                MessageType::HeartbeatFromApplicationResponse,
                &PbHeartbeatFromApplicationResponse {
                    status: m.status_code.as_i32(),
                    excluded_workers: m
                        .excluded_workers
                        .iter()
                        .map(|w| to_pb_worker_info(w, true, true))
                        .collect(),
                    unknown_workers: m
                        .unknown_workers
                        .iter()
                        .map(|w| to_pb_worker_info(w, true, true))
                        .collect(),
                    shutting_workers: m
                        .shutting_workers
                        .iter()
                        .map(|w| to_pb_worker_info(w, true, true))
                        .collect(),
                    registered_shuffles: m.registered_shuffles.clone(),
                    check_quota_response: Some(PbCheckQuotaResponse {
                        available: m.check_quota_response.is_available,
                        reason: m.check_quota_response.reason.clone(),
                    }),
                },
            ),
            Self::CheckQuota(m) => TransportMessage::from_proto(
                MessageType::CheckQuota,
                &PbCheckQuota {
                    user_identifier: Some(to_pb_user_identifier(&m.user_identifier)),
                },
            ),
            Self::CheckQuotaResponse(m) => TransportMessage::from_proto(
                MessageType::CheckQuotaResponse,
                &PbCheckQuotaResponse {
                    available: m.is_available,
                    reason: m.reason.clone(),
                },
            ),
            Self::CheckWorkersAvailable(pb) => {
                TransportMessage::from_proto(MessageType::CheckWorkersAvailable, pb)
            }
            Self::CheckWorkersAvailableResponse(pb) => {
                TransportMessage::from_proto(MessageType::CheckWorkersAvailableResponse, pb)
            }
            Self::WorkerExclude(pb) => {
                TransportMessage::from_proto(MessageType::WorkerExclude, pb.as_ref())
            }
            Self::WorkerExcludeResponse(pb) => {
                TransportMessage::from_proto(MessageType::WorkerExcludeResponse, pb)
            }
            Self::RemoveWorkersUnavailableInfo(pb) => {
                TransportMessage::from_proto(MessageType::RemoveWorkersUnavailableInfo, pb)
            }
            Self::WorkerEventRequest(pb) => {
                TransportMessage::from_proto(MessageType::WorkerEventRequest, pb)
            }
            Self::WorkerEventResponse(pb) => {
                TransportMessage::from_proto(MessageType::WorkerEventResponse, pb)
            }
        };
        Ok(msg)
    }

    /// Decodes a wire [`TransportMessage`] into a typed [`ControlMessage`].
    ///
    /// Mirrors `ControlMessages.fromTransportMessage`.
    pub fn from_transport_message(message: &TransportMessage) -> Result<Self, ControlMessageError> {
        let raw_type = message.message_type_value();
        let Some(msg_type) = message.message_type() else {
            error!("received unknown control message type value: {raw_type}");
            return Err(ControlMessageError::UnknownMessageType(raw_type));
        };
        if msg_type == MessageType::UnknownMessage {
            error!("received UNKNOWN_MESSAGE (0)");
            return Err(ControlMessageError::UnknownMessageType(raw_type));
        }

        let payload = message.payload();
        let serde_version = message.serde_version();

        let decoded = match msg_type {
            MessageType::RegisterWorker => {
                let pb = PbRegisterWorker::decode(payload)?;
                Self::RegisterWorker(Box::new(RegisterWorker::from_pb(&pb)?))
            }
            MessageType::RegisterWorkerResponse => {
                Self::RegisterWorkerResponse(PbRegisterWorkerResponse::decode(payload)?)
            }
            MessageType::HeartbeatFromWorker => {
                let pb = PbHeartbeatFromWorker::decode(payload)?;
                Self::HeartbeatFromWorker(Box::new(HeartbeatFromWorker::from_pb(&pb)?))
            }
            MessageType::HeartbeatFromWorkerResponse => {
                let pb = PbHeartbeatFromWorkerResponse::decode(payload)?;
                Self::HeartbeatFromWorkerResponse(HeartbeatFromWorkerResponse::from_pb(&pb)?)
            }
            MessageType::ReserveSlots => {
                let pb = PbReserveSlots::decode(payload)?;
                Self::ReserveSlots(Box::new(ReserveSlots::from_pb(&pb)?))
            }
            MessageType::ReserveSlotsResponse => {
                let pb = PbReserveSlotsResponse::decode(payload)?;
                Self::ReserveSlotsResponse(ReserveSlotsResponse::from_pb(&pb)?)
            }
            MessageType::CommitFiles => {
                let pb = PbCommitFiles::decode(payload)?;
                Self::CommitFiles(Box::new(CommitFiles::from_pb(&pb)))
            }
            MessageType::CommitFilesResponse => {
                let pb = PbCommitFilesResponse::decode(payload)?;
                Self::CommitFilesResponse(Box::new(CommitFilesResponse::from_pb(&pb)?))
            }
            MessageType::Destroy => {
                let pb = PbDestroyWorkerSlots::decode(payload)?;
                Self::DestroyWorkerSlots(Box::new(DestroyWorkerSlots::from_pb(&pb)))
            }
            MessageType::DestroyResponse => {
                let pb = PbDestroyWorkerSlotsResponse::decode(payload)?;
                Self::DestroyWorkerSlotsResponse(Box::new(DestroyWorkerSlotsResponse::from_pb(
                    &pb,
                )?))
            }
            MessageType::WorkerLost => {
                let pb = PbWorkerLost::decode(payload)?;
                Self::WorkerLost(Box::new(WorkerLost::from_pb(&pb)))
            }
            MessageType::WorkerLostResponse => {
                Self::WorkerLostResponse(PbWorkerLostResponse::decode(payload)?)
            }
            MessageType::ReportWorkerFailure => {
                let pb = PbReportWorkerUnavailable::decode(payload)?;
                Self::ReportWorkerUnavailable(Box::new(ReportWorkerUnavailable::from_pb(&pb)?))
            }
            MessageType::ReportWorkerDecommission => {
                let pb = PbReportWorkerDecommission::decode(payload)?;
                Self::ReportWorkerDecommission(Box::new(ReportWorkerDecommission::from_pb(&pb)?))
            }
            MessageType::ApplicationMeta => {
                let pb = PbApplicationMeta::decode(payload)?;
                Self::ApplicationMeta(from_pb_application_meta(&pb))
            }
            MessageType::ApplicationMetaRequest => {
                Self::ApplicationMetaRequest(PbApplicationMetaRequest::decode(payload)?)
            }
            MessageType::OneWayMessageResponse => Self::OneWayMessageResponse,
            MessageType::PushMergedDataSplitPartitionInfo => {
                Self::PushMergedDataSplitPartitionInfo(PbPushMergedDataSplitPartitionInfo::decode(
                    payload,
                )?)
            }

            MessageType::CheckWorkerTimeout => {
                // Validate empty/valid PbCheckForWorkerTimeout payload when present.
                let _ = PbCheckForWorkerTimeout::decode(payload)?;
                Self::CheckForWorkerTimeout
            }
            MessageType::CheckApplicationTimeout => Self::CheckForApplicationTimeout,
            MessageType::CheckForDfsExpiredDirsTimeout => Self::CheckForDfsExpiredDirsTimeout,
            MessageType::RemoveExpiredShuffle => Self::RemoveExpiredShuffle,

            MessageType::RegisterShuffle => {
                let pb = PbRegisterShuffle::decode(payload)?;
                Self::RegisterShuffle(RegisterShuffle {
                    shuffle_id: pb.shuffle_id,
                    num_mappers: pb.num_mappers,
                    num_partitions: pb.num_partitions,
                    serde_version,
                })
            }
            MessageType::RegisterShuffleResponse => {
                let pb = PbRegisterShuffleResponse::decode(payload)?;
                let partition_locations =
                    if let Some(pair) = pb.packed_partition_locations_pair.as_ref() {
                        from_pb_packed_partition_locations_pair(pair)?.0
                    } else if !pb.partition_locations.is_empty() {
                        pb.partition_locations
                            .iter()
                            .map(from_pb_partition_location)
                            .collect::<Result<Vec<_>, _>>()?
                    } else {
                        Vec::new()
                    };
                Self::RegisterShuffleResponse(Box::new(RegisterShuffleResponse {
                    status: StatusCode::from_i32(pb.status)?,
                    partition_locations,
                    serde_version,
                }))
            }
            MessageType::RegisterMapPartitionTask => {
                Self::RegisterMapPartitionTask(PbRegisterMapPartitionTask::decode(payload)?)
            }
            MessageType::RequestSlots => {
                let pb = PbRequestSlots::decode(payload)?;
                let user_identifier = from_pb_user_identifier_opt(pb.user_identifier.as_ref())?;
                let excluded_workers = pb
                    .excluded_worker_set
                    .iter()
                    .map(from_pb_worker_info)
                    .collect::<Result<Vec<_>, _>>()?;
                Self::RequestSlots(Box::new(RequestSlots {
                    application_id: pb.application_id,
                    shuffle_id: pb.shuffle_id,
                    partition_id_list: pb.partition_id_list,
                    hostname: pb.hostname,
                    should_replicate: pb.should_replicate,
                    should_rack_aware: pb.should_rack_aware,
                    user_identifier,
                    max_workers: pb.max_workers,
                    available_storage_types: pb.available_storage_types,
                    excluded_workers,
                    packed: pb.packed,
                    tags_expr: pb.tags_expr,
                    request_id: pb.request_id,
                }))
            }
            MessageType::RequestSlotsResponse => {
                let pb = PbRequestSlotsResponse::decode(payload)?;
                let packed = pb.worker_resource.is_empty() && !pb.packed_worker_resource.is_empty();
                let worker_resource = if pb.worker_resource.is_empty() {
                    from_pb_packed_worker_resource(&pb.packed_worker_resource)?
                } else {
                    from_pb_worker_resource(&pb.worker_resource)?
                };
                Self::RequestSlotsResponse(Box::new(RequestSlotsResponse {
                    status: StatusCode::from_i32(pb.status)?,
                    worker_resource,
                    packed,
                }))
            }
            MessageType::ChangeLocation => {
                let pb = PbRevive::decode(payload)?;
                let shuffle_id = pb.shuffle_id;
                let mut revive_requests = Vec::with_capacity(pb.partition_info.len());
                for info in &pb.partition_info {
                    let loc = match info.partition.as_ref() {
                        Some(pb_loc) => Some(from_pb_partition_location(pb_loc)?),
                        None => None,
                    };
                    revive_requests.push(ReviveRequest {
                        shuffle_id,
                        map_id: -1,
                        attempt_id: -1,
                        partition_id: info.partition_id,
                        epoch: info.epoch,
                        loc,
                        cause: StatusCode::from_i32(info.status)?,
                        revive_status: StatusCode::ReviveInitialized,
                    });
                }
                Self::Revive(Box::new(Revive {
                    shuffle_id,
                    map_ids: pb.map_id,
                    revive_requests,
                    serde_version,
                }))
            }
            MessageType::ChangeLocationResponse => {
                let pb = PbChangeLocationResponse::decode(payload)?;
                let mut new_locs = HashMap::with_capacity(pb.partition_info.len());
                for info in &pb.partition_info {
                    let partition = match info.partition.as_ref() {
                        Some(pb_loc) => Some(from_pb_partition_location(pb_loc)?),
                        None => None,
                    };
                    new_locs.insert(
                        info.partition_id,
                        ChangeLocationPartitionEntry {
                            status: StatusCode::from_i32(info.status)?,
                            old_available: info.old_available,
                            partition,
                        },
                    );
                }
                Self::ChangeLocationResponse(Box::new(ChangeLocationResponse {
                    ended_map_ids: pb.ended_map_id,
                    new_locs,
                    serde_version,
                }))
            }
            MessageType::PartitionSplit => {
                Self::PartitionSplit(Box::new(PbPartitionSplit::decode(payload)?))
            }
            MessageType::MapperEnd => {
                let pb = PbMapperEnd::decode(payload)?;
                if pb.crc32_per_partition.len() != pb.bytes_written_per_partition.len() {
                    return Err(ControlMessageError::InvalidPayload(format!(
                        "MapperEnd crc32PerPartition count ({}) != bytesWrittenPerPartition count ({})",
                        pb.crc32_per_partition.len(),
                        pb.bytes_written_per_partition.len()
                    )));
                }
                let failed_batch_set = pb
                    .push_failure_batches
                    .iter()
                    .map(|(k, v)| (k.clone(), from_pb_location_push_failed_batches(v)))
                    .collect();
                Self::MapperEnd(Box::new(MapperEnd {
                    shuffle_id: pb.shuffle_id,
                    map_id: pb.map_id,
                    attempt_id: pb.attempt_id,
                    num_mappers: pb.num_mappers,
                    partition_id: pb.partition_id,
                    failed_batch_set,
                    num_partitions: pb.num_partitions,
                    crc32_per_partition: pb.crc32_per_partition,
                    bytes_written_per_partition: pb.bytes_written_per_partition,
                    serde_version,
                }))
            }
            MessageType::MapperEndResponse => {
                let pb = PbMapperEndResponse::decode(payload)?;
                Self::MapperEndResponse(MapperEndResponse {
                    status: StatusCode::from_i32(pb.status)?,
                    serde_version,
                })
            }
            MessageType::ReadReducerPartitionEnd => {
                let pb = PbReadReducerPartitionEnd::decode(payload)?;
                Self::ReadReducerPartitionEnd(ReadReducerPartitionEnd {
                    shuffle_id: pb.shuffle_id,
                    partition_id: pb.partition_id,
                    start_map_index: pb.start_max_index,
                    end_map_index: pb.end_map_index,
                    crc32: pb.crc32,
                    bytes_written: pb.bytes_written,
                })
            }
            MessageType::ReadReducerPartitionEndResponse => Self::ReadReducerPartitionEndResponse(
                PbReadReducerPartitionEndResponse::decode(payload)?,
            ),
            MessageType::GetReducerFileGroup => {
                let pb = PbGetReducerFileGroup::decode(payload)?;
                Self::GetReducerFileGroup(GetReducerFileGroup {
                    shuffle_id: pb.shuffle_id,
                    is_segment_granularity_visible: pb.is_segment_granularity_visible,
                    serde_version,
                })
            }
            MessageType::GetReducerFileGroupResponse => {
                let pb = PbGetReducerFileGroupResponse::decode(payload)?;
                let mut file_group = HashMap::with_capacity(pb.file_groups.len());
                for (&partition_id, pb_fg) in &pb.file_groups {
                    let mut combined = Vec::new();
                    if let Some(pair) = pb_fg.partition_locations_pair.as_ref() {
                        let (pris, reps) = from_pb_packed_partition_locations_pair(pair)?;
                        for loc in pris.into_iter().chain(reps) {
                            if !combined.contains(&loc) {
                                combined.push(loc);
                            }
                        }
                    } else if !pb_fg.locations.is_empty() {
                        for pb_loc in &pb_fg.locations {
                            let loc = from_pb_partition_location(pb_loc)?;
                            if !combined.contains(&loc) {
                                combined.push(loc);
                            }
                        }
                    }
                    file_group.insert(partition_id, combined);
                }
                let partition_ids = pb.partition_ids.into_iter().collect();
                let push_failed_batches = pb
                    .push_failed_batches
                    .iter()
                    .map(|(k, v)| (k.clone(), from_pb_location_push_failed_batches(v)))
                    .collect();
                Self::GetReducerFileGroupResponse(Box::new(GetReducerFileGroupResponse {
                    status: StatusCode::from_i32(pb.status)?,
                    file_group,
                    attempts: pb.attempts,
                    partition_ids,
                    push_failed_batches,
                    broadcast: pb.broadcast,
                    serde_version,
                }))
            }
            MessageType::GetShuffleId => Self::GetShuffleId(PbGetShuffleId::decode(payload)?),
            MessageType::GetShuffleIdResponse => {
                Self::GetShuffleIdResponse(PbGetShuffleIdResponse::decode(payload)?)
            }
            MessageType::ReportShuffleFetchFailure => {
                Self::ReportShuffleFetchFailure(PbReportShuffleFetchFailure::decode(payload)?)
            }
            MessageType::ReportShuffleFetchFailureResponse => {
                Self::ReportShuffleFetchFailureResponse(
                    PbReportShuffleFetchFailureResponse::decode(payload)?,
                )
            }
            MessageType::ReportBarrierStageAttemptFailure => {
                Self::ReportBarrierStageAttemptFailure(PbReportBarrierStageAttemptFailure::decode(
                    payload,
                )?)
            }
            MessageType::ReportBarrierStageAttemptFailureResponse => {
                Self::ReportBarrierStageAttemptFailureResponse(
                    PbReportBarrierStageAttemptFailureResponse::decode(payload)?,
                )
            }
            MessageType::GetStageEnd => Self::GetStageEnd(PbGetStageEnd::decode(payload)?),
            MessageType::GetStageEndResponse => {
                Self::GetStageEndResponse(PbGetStageEndResponse::decode(payload)?)
            }
            MessageType::StageEnd => {
                let pb = PbStageEnd::decode(payload)?;
                Self::StageEnd(StageEnd {
                    shuffle_id: pb.shuffle_id,
                })
            }
            MessageType::StageEndResponse => {
                let pb = PbStageEndResponse::decode(payload)?;
                Self::StageEndResponse(StageEndResponse {
                    status: StatusCode::from_i32(pb.status)?,
                })
            }
            MessageType::UnregisterShuffle => {
                Self::UnregisterShuffle(PbUnregisterShuffle::decode(payload)?)
            }
            MessageType::UnregisterShuffleResponse => {
                Self::UnregisterShuffleResponse(PbUnregisterShuffleResponse::decode(payload)?)
            }
            MessageType::BatchUnregisterShuffles => {
                Self::BatchUnregisterShuffles(PbBatchUnregisterShuffles::decode(payload)?)
            }
            MessageType::BatchUnregisterShuffleResponse => Self::BatchUnregisterShuffleResponse(
                PbBatchUnregisterShuffleResponse::decode(payload)?,
            ),
            MessageType::ReviseLostShuffles => {
                Self::ReviseLostShuffles(PbReviseLostShuffles::decode(payload)?)
            }
            MessageType::ReviseLostShufflesResponse => {
                Self::ReviseLostShufflesResponse(PbReviseLostShufflesResponse::decode(payload)?)
            }
            MessageType::ApplicationLost => {
                let pb = PbApplicationLost::decode(payload)?;
                Self::ApplicationLost(ApplicationLost {
                    app_id: pb.app_id,
                    request_id: pb.request_id,
                })
            }
            MessageType::ApplicationLostResponse => {
                let pb = PbApplicationLostResponse::decode(payload)?;
                Self::ApplicationLostResponse(ApplicationLostResponse {
                    status: StatusCode::from_i32(pb.status)?,
                })
            }
            MessageType::RegisterApplicationInfo => {
                let pb = PbRegisterApplicationInfo::decode(payload)?;
                let user_identifier = from_pb_user_identifier_opt(pb.user_identifier.as_ref())?;
                Self::RegisterApplicationInfo(Box::new(RegisterApplicationInfo {
                    application_id: pb.app_id,
                    user_identifier,
                    extra_info: pb.extra_info,
                    request_id: pb.request_id,
                }))
            }
            MessageType::HeartbeatFromApplication => {
                let pb = PbHeartbeatFromApplication::decode(payload)?;
                let need_checked_worker_list = pb
                    .need_checked_worker_list
                    .iter()
                    .map(from_pb_worker_info)
                    .collect::<Result<Vec<_>, _>>()?;
                Self::HeartbeatFromApplication(Box::new(HeartbeatFromApplication {
                    app_id: pb.app_id,
                    total_written: pb.total_written,
                    file_count: pb.file_count,
                    shuffle_count: pb.shuffle_count,
                    application_count: pb.application_count,
                    shuffle_fallback_counts: pb.shuffle_fallback_counts,
                    application_fallback_counts: pb.application_fallback_counts,
                    need_checked_worker_list,
                    request_id: pb.request_id,
                    should_response: pb.should_response,
                }))
            }
            MessageType::HeartbeatFromApplicationResponse => {
                let pb = PbHeartbeatFromApplicationResponse::decode(payload)?;
                let check_quota_response = match pb.check_quota_response {
                    Some(q) => CheckQuotaResponse {
                        is_available: q.available,
                        reason: q.reason,
                    },
                    None => CheckQuotaResponse {
                        is_available: true,
                        reason: String::new(),
                    },
                };
                let excluded_workers = pb
                    .excluded_workers
                    .iter()
                    .map(from_pb_worker_info)
                    .collect::<Result<Vec<_>, _>>()?;
                let unknown_workers = pb
                    .unknown_workers
                    .iter()
                    .map(from_pb_worker_info)
                    .collect::<Result<Vec<_>, _>>()?;
                let shutting_workers = pb
                    .shutting_workers
                    .iter()
                    .map(from_pb_worker_info)
                    .collect::<Result<Vec<_>, _>>()?;
                Self::HeartbeatFromApplicationResponse(Box::new(HeartbeatFromApplicationResponse {
                    status_code: StatusCode::from_i32(pb.status)?,
                    excluded_workers,
                    unknown_workers,
                    shutting_workers,
                    registered_shuffles: pb.registered_shuffles,
                    check_quota_response,
                }))
            }
            MessageType::CheckQuota => {
                let pb = PbCheckQuota::decode(payload)?;
                Self::CheckQuota(CheckQuota {
                    user_identifier: from_pb_user_identifier_opt(pb.user_identifier.as_ref())?,
                })
            }
            MessageType::CheckQuotaResponse => {
                let pb = PbCheckQuotaResponse::decode(payload)?;
                Self::CheckQuotaResponse(CheckQuotaResponse {
                    is_available: pb.available,
                    reason: pb.reason,
                })
            }
            MessageType::CheckWorkersAvailable => {
                Self::CheckWorkersAvailable(PbCheckWorkersAvailable::decode(payload)?)
            }
            MessageType::CheckWorkersAvailableResponse => Self::CheckWorkersAvailableResponse(
                PbCheckWorkersAvailableResponse::decode(payload)?,
            ),
            MessageType::WorkerExclude => {
                Self::WorkerExclude(Box::new(PbWorkerExclude::decode(payload)?))
            }
            MessageType::WorkerExcludeResponse => {
                Self::WorkerExcludeResponse(PbWorkerExcludeResponse::decode(payload)?)
            }
            MessageType::RemoveWorkersUnavailableInfo => {
                Self::RemoveWorkersUnavailableInfo(PbRemoveWorkersUnavailableInfo::decode(payload)?)
            }
            MessageType::WorkerEventRequest => {
                Self::WorkerEventRequest(PbWorkerEventRequest::decode(payload)?)
            }
            MessageType::WorkerEventResponse => {
                Self::WorkerEventResponse(PbWorkerEventResponse::decode(payload)?)
            }

            other => return Err(ControlMessageError::UnsupportedMessageType(other)),
        };

        Ok(decoded)
    }
}

// ---------------------------------------------------------------------------
// Namespace struct ControlMessages (Scala-parity entry points)
// ---------------------------------------------------------------------------

/// Namespace struct providing Scala-parity entry points matching
/// `org.apache.celeborn.common.protocol.message.ControlMessages`.
pub struct ControlMessages;

impl ControlMessages {
    /// Default unset request identifier (`"00000000-0000-0000-0000-000000000000"`).
    pub const ZERO_UUID: &'static str = ZERO_UUID;

    /// Encodes a [`ControlMessage`] into a wire [`TransportMessage`].
    #[inline]
    pub fn to_transport_message(
        message: &ControlMessage,
    ) -> Result<TransportMessage, ControlMessageError> {
        message.to_transport_message()
    }

    /// Decodes a wire [`TransportMessage`] into a [`ControlMessage`].
    #[inline]
    pub fn from_transport_message(
        message: &TransportMessage,
    ) -> Result<ControlMessage, ControlMessageError> {
        ControlMessage::from_transport_message(message)
    }
}

// ---------------------------------------------------------------------------
// Ergonomic From conversions into ControlMessage
// ---------------------------------------------------------------------------

impl From<RegisterWorker> for ControlMessage {
    fn from(m: RegisterWorker) -> Self {
        Self::RegisterWorker(Box::new(m))
    }
}

impl From<PbRegisterWorkerResponse> for ControlMessage {
    fn from(m: PbRegisterWorkerResponse) -> Self {
        Self::RegisterWorkerResponse(m)
    }
}

impl From<HeartbeatFromWorker> for ControlMessage {
    fn from(m: HeartbeatFromWorker) -> Self {
        Self::HeartbeatFromWorker(Box::new(m))
    }
}

impl From<HeartbeatFromWorkerResponse> for ControlMessage {
    fn from(m: HeartbeatFromWorkerResponse) -> Self {
        Self::HeartbeatFromWorkerResponse(m)
    }
}

impl From<ReserveSlots> for ControlMessage {
    fn from(m: ReserveSlots) -> Self {
        Self::ReserveSlots(Box::new(m))
    }
}

impl From<ReserveSlotsResponse> for ControlMessage {
    fn from(m: ReserveSlotsResponse) -> Self {
        Self::ReserveSlotsResponse(m)
    }
}

impl From<CommitFiles> for ControlMessage {
    fn from(m: CommitFiles) -> Self {
        Self::CommitFiles(Box::new(m))
    }
}

impl From<CommitFilesResponse> for ControlMessage {
    fn from(m: CommitFilesResponse) -> Self {
        Self::CommitFilesResponse(Box::new(m))
    }
}

impl From<DestroyWorkerSlots> for ControlMessage {
    fn from(m: DestroyWorkerSlots) -> Self {
        Self::DestroyWorkerSlots(Box::new(m))
    }
}

impl From<DestroyWorkerSlotsResponse> for ControlMessage {
    fn from(m: DestroyWorkerSlotsResponse) -> Self {
        Self::DestroyWorkerSlotsResponse(Box::new(m))
    }
}

impl From<WorkerLost> for ControlMessage {
    fn from(m: WorkerLost) -> Self {
        Self::WorkerLost(Box::new(m))
    }
}

impl From<PbWorkerLostResponse> for ControlMessage {
    fn from(m: PbWorkerLostResponse) -> Self {
        Self::WorkerLostResponse(m)
    }
}

impl From<ReportWorkerUnavailable> for ControlMessage {
    fn from(m: ReportWorkerUnavailable) -> Self {
        Self::ReportWorkerUnavailable(Box::new(m))
    }
}

impl From<ReportWorkerDecommission> for ControlMessage {
    fn from(m: ReportWorkerDecommission) -> Self {
        Self::ReportWorkerDecommission(Box::new(m))
    }
}

impl From<ApplicationMeta> for ControlMessage {
    fn from(m: ApplicationMeta) -> Self {
        Self::ApplicationMeta(m)
    }
}

impl From<PbApplicationMeta> for ControlMessage {
    fn from(pb: PbApplicationMeta) -> Self {
        Self::ApplicationMeta(from_pb_application_meta(&pb))
    }
}

impl From<PbApplicationMetaRequest> for ControlMessage {
    fn from(m: PbApplicationMetaRequest) -> Self {
        Self::ApplicationMetaRequest(m)
    }
}

impl From<OneWayMessageResponse> for ControlMessage {
    fn from(_: OneWayMessageResponse) -> Self {
        Self::OneWayMessageResponse
    }
}

impl From<PbPushMergedDataSplitPartitionInfo> for ControlMessage {
    fn from(m: PbPushMergedDataSplitPartitionInfo) -> Self {
        Self::PushMergedDataSplitPartitionInfo(m)
    }
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

#[inline]
fn expect_message_type(
    msg: &TransportMessage,
    expected: MessageType,
) -> Result<(), ControlMessageError> {
    if msg.message_type() == Some(expected) {
        Ok(())
    } else {
        Err(ControlMessageError::UnexpectedMessageType {
            expected,
            actual: msg.message_type_value(),
        })
    }
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::domain::{DiskStatus, PartitionMode, StorageType};
    use crate::proto::pb::pb_worker_status;

    fn sample_disk(mount_point: &str, storage_type: StorageType, active_slots: i64) -> DiskInfo {
        let mut d = DiskInfo::new(mount_point, 100_000_000, 12_345, 6_789, active_slots);
        d.set_status(DiskStatus::Healthy)
            .set_total_space(500_000_000)
            .set_storage_type(storage_type);
        d
    }

    fn sample_worker(host: &str, base_port: i32) -> WorkerInfo {
        let mut disks = HashMap::new();
        disks.insert(
            "/mnt/disk1".to_string(),
            sample_disk("/mnt/disk1", StorageType::Ssd, 4),
        );
        let mut rc = HashMap::new();
        rc.insert(
            UserIdentifier::new("tenant1", "alice").unwrap(),
            ResourceConsumption::new(1024, 2, 2048, 1),
        );
        let mut w = WorkerInfo::with_details(
            host,
            base_port,
            base_port + 1,
            base_port + 2,
            base_port + 3,
            base_port + 4,
            disks,
            rc,
        );
        w.network_location = "/rack-1".to_string();
        w
    }

    fn sample_partition_location(
        id_epoch: (i32, i32),
        host: &str,
        base_port: i32,
        mode: PartitionMode,
        mount_point: &str,
        rel_path: &str,
        peer: Option<PartitionLocation>,
    ) -> PartitionLocation {
        let (id, epoch) = id_epoch;
        let mut bitmap = RoaringBitmap::new();
        bitmap.insert(0);
        bitmap.insert(42);
        bitmap.insert(100_000);
        let storage_info = StorageInfo::new(
            StorageType::Ssd,
            mount_point,
            true,
            format!("{mount_point}{rel_path}"),
            StorageInfo::ALL_TYPES_AVAILABLE_MASK,
            8192,
            vec![0, 4096, 8192],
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
            peer,
            storage_info,
            bitmap,
        )
    }

    fn wire_round_trip(msg: &ControlMessage) -> ControlMessage {
        let tm = ControlMessages::to_transport_message(msg).expect("encode to TransportMessage");
        assert_eq!(tm.message_type(), Some(msg.message_type()));
        assert_eq!(tm.serde_version(), msg.serde_version());
        let bytes = tm.try_to_bytes().expect("serialize TransportMessage");
        let mut decoded_tm =
            TransportMessage::from_bytes(bytes).expect("deserialize TransportMessage");
        if msg.serde_version() == SerdeVersion::V2 {
            let v2_bytes = tm.to_v2_bytes().expect("serialize V2 TransportMessage");
            decoded_tm =
                TransportMessage::from_v2_bytes(v2_bytes).expect("deserialize V2 TransportMessage");
        }
        ControlMessages::from_transport_message(&decoded_tm).expect("decode ControlMessage")
    }

    #[test]
    fn register_worker_and_response_round_trip() {
        let mut disks = HashMap::new();
        disks.insert(
            "/mnt/disk2".to_string(),
            sample_disk("/mnt/disk2", StorageType::Hdd, 7),
        );
        disks.insert(
            "/mnt/disk1".to_string(),
            sample_disk("/mnt/disk1", StorageType::Ssd, 3),
        );
        let mut consumption = HashMap::new();
        let user = UserIdentifier::new("default", "spark").unwrap();
        consumption.insert(user.clone(), ResourceConsumption::new(4096, 3, 8192, 1));

        let req = RegisterWorker {
            host: "10.0.0.1".to_string(),
            rpc_port: 9091,
            push_port: 9092,
            fetch_port: 9093,
            replicate_port: 9094,
            internal_port: 9095,
            network_location: "/rack-a".to_string(),
            disks,
            user_resource_consumption: consumption.clone(),
            request_id: "req-123".to_string(),
        };

        let pb = req.to_pb();
        // Disks must be deterministically ordered by mount_point.
        assert_eq!(pb.disks.len(), 2);
        assert_eq!(pb.disks[0].mount_point, "/mnt/disk1");
        assert_eq!(pb.disks[1].mount_point, "/mnt/disk2");

        let ControlMessage::RegisterWorker(decoded) = wire_round_trip(&ControlMessage::from(req))
        else {
            panic!("expected RegisterWorker");
        };
        assert_eq!(decoded.host, "10.0.0.1");
        assert_eq!(decoded.rpc_port, 9091);
        assert_eq!(decoded.push_port, 9092);
        assert_eq!(decoded.fetch_port, 9093);
        assert_eq!(decoded.replicate_port, 9094);
        assert_eq!(decoded.internal_port, 9095);
        assert_eq!(decoded.network_location, "/rack-a");
        assert_eq!(decoded.request_id, "req-123");
        assert_eq!(decoded.disks.len(), 2);
        assert_eq!(decoded.disks["/mnt/disk1"].storage_type, StorageType::Ssd);
        assert_eq!(decoded.disks["/mnt/disk2"].active_slots, 7);
        assert_eq!(decoded.user_resource_consumption, consumption);

        let resp = register_worker_response(true, "registered");
        let ControlMessage::RegisterWorkerResponse(decoded_resp) =
            wire_round_trip(&ControlMessage::from(resp.clone()))
        else {
            panic!("expected RegisterWorkerResponse");
        };
        assert_eq!(decoded_resp, resp);
    }

    #[test]
    fn heartbeat_from_worker_and_response_round_trip() {
        let mut consumption = HashMap::new();
        consumption.insert(
            UserIdentifier::new("t1", "u1").unwrap(),
            ResourceConsumption::new(100, 1, 200, 2),
        );
        let active_shuffle_keys: HashSet<String> =
            ["app1-0".to_string(), "app1-1".to_string()].into();
        let status = WorkerStatus::from_state(pb_worker_status::State::InDecommission, 1_700_000);

        let hb = HeartbeatFromWorker {
            host: "127.0.0.1".to_string(),
            rpc_port: 10001,
            push_port: 10002,
            fetch_port: 10003,
            replicate_port: 10004,
            disks: vec![sample_disk("/data/0", StorageType::Ssd, 12)],
            user_resource_consumption: consumption.clone(),
            active_shuffle_keys: active_shuffle_keys.clone(),
            high_workload: true,
            worker_status: status,
            request_id: ZERO_UUID.to_string(),
        };

        let ControlMessage::HeartbeatFromWorker(decoded) =
            wire_round_trip(&ControlMessage::from(hb))
        else {
            panic!("expected HeartbeatFromWorker");
        };
        assert_eq!(decoded.host, "127.0.0.1");
        assert_eq!(decoded.replicate_port, 10004);
        assert_eq!(decoded.disks.len(), 1);
        assert_eq!(decoded.disks[0].mount_point, "/data/0");
        assert_eq!(decoded.user_resource_consumption, consumption);
        assert_eq!(decoded.active_shuffle_keys, active_shuffle_keys);
        assert!(decoded.high_workload);
        assert_eq!(decoded.worker_status, status);
        assert_eq!(decoded.request_id, ZERO_UUID);

        // Missing worker_status in proto3 defaults to Normal with timestamp 0.
        let pb_default_status = PbHeartbeatFromWorker {
            host: "127.0.0.1".to_string(),
            worker_status: None,
            ..Default::default()
        };
        let parsed = HeartbeatFromWorker::from_pb(&pb_default_status).unwrap();
        assert_eq!(
            parsed.worker_status,
            WorkerStatus::from_state(pb_worker_status::State::Normal, 0)
        );

        // HeartbeatFromWorkerResponse across all WorkerEventType values.
        for event in [
            WorkerEventType::None,
            WorkerEventType::Immediately,
            WorkerEventType::Decommission,
            WorkerEventType::DecommissionThenIdle,
            WorkerEventType::Graceful,
            WorkerEventType::Recommission,
        ] {
            let resp = HeartbeatFromWorkerResponse::new(
                ["app-old-1".to_string(), "app-old-2".to_string()].into(),
                true,
                event,
            );
            let ControlMessage::HeartbeatFromWorkerResponse(decoded_resp) =
                wire_round_trip(&ControlMessage::from(resp.clone()))
            else {
                panic!("expected HeartbeatFromWorkerResponse");
            };
            assert_eq!(decoded_resp, resp);
        }
    }

    #[test]
    fn reserve_slots_packed_and_legacy_unpacked_round_trip() {
        let peer = sample_partition_location(
            (5, 1),
            "10.0.0.2",
            20000,
            PartitionMode::Replica,
            "/mnt/disk2",
            "/app1/7/5-1-1",
            None,
        );
        let primary = sample_partition_location(
            (5, 1),
            "10.0.0.1",
            10000,
            PartitionMode::Primary,
            "/mnt/disk1",
            "/app1/7/5-1-0",
            Some(peer.clone()),
        );
        let replica = sample_partition_location(
            (6, 0),
            "10.0.0.1",
            10000,
            PartitionMode::Replica,
            "/mnt/disk1",
            "/app1/7/6-0-1",
            None,
        );

        let reserve = ReserveSlots {
            application_id: "app-1".to_string(),
            shuffle_id: 7,
            primary_locations: vec![primary.clone()],
            replica_locations: vec![replica.clone()],
            split_threshold: 256 * 1024 * 1024,
            split_mode: PartitionSplitMode::Hard,
            partition_type: PartitionType::Map,
            range_read_filter: true,
            user_identifier: UserIdentifier::new("tenantA", "userB").unwrap(),
            push_data_timeout: 120_000,
            partition_split_enabled: true,
            is_segment_granularity_visible: true,
        };
        assert_eq!(reserve.shuffle_key(), "app-1-7");

        // Verify wire message uses packed partition_locations_pair (not legacy repeated lists).
        let pb = reserve.to_pb().unwrap();
        assert!(pb.primary_locations.is_empty());
        assert!(pb.replica_locations.is_empty());
        assert!(pb.partition_locations_pair.is_some());

        let ControlMessage::ReserveSlots(decoded) =
            wire_round_trip(&ControlMessage::from(reserve.clone()))
        else {
            panic!("expected ReserveSlots");
        };
        assert_eq!(*decoded, reserve);
        assert_eq!(decoded.primary_locations[0].peer(), Some(&peer));
        assert_eq!(
            decoded.primary_locations[0].storage_info,
            primary.storage_info
        );
        assert_eq!(
            decoded.primary_locations[0].map_id_bitmap,
            primary.map_id_bitmap
        );

        // Verify backward-compatible decoding of legacy unpacked PbReserveSlots.
        let legacy_pb = PbReserveSlots {
            application_id: "app-legacy".to_string(),
            shuffle_id: 3,
            primary_locations: vec![to_pb_partition_location(&primary).unwrap()],
            replica_locations: vec![to_pb_partition_location(&replica).unwrap()],
            split_threshold: 1024,
            split_mode: 99, // unknown -> fallback to Soft like Utils.toShuffleSplitMode
            partition_type: 7, // unknown -> fallback to Reduce like Utils.toPartitionType
            range_read_filter: false,
            user_identifier: Some(to_pb_user_identifier(&UserIdentifier::default())),
            push_data_timeout: 30_000,
            partition_split_enabled: false,
            available_storage_types: 0,
            partition_locations_pair: None,
            is_segment_granularity_visible: false,
        };
        let tm = TransportMessage::from_proto(MessageType::ReserveSlots, &legacy_pb);
        let decoded_legacy = ReserveSlots::from_transport_message(&tm).unwrap();
        assert_eq!(decoded_legacy.primary_locations.len(), 1);
        assert_eq!(decoded_legacy.replica_locations.len(), 1);
        assert_eq!(decoded_legacy.primary_locations[0].peer(), Some(&peer));
        assert_eq!(decoded_legacy.split_mode, PartitionSplitMode::Soft);
        assert_eq!(decoded_legacy.partition_type, PartitionType::Reduce);

        // ReserveSlotsResponse round-trip.
        let resp = ReserveSlotsResponse::new(StatusCode::SlotNotAvailable, "no healthy disks");
        let ControlMessage::ReserveSlotsResponse(decoded_resp) =
            wire_round_trip(&ControlMessage::from(resp.clone()))
        else {
            panic!("expected ReserveSlotsResponse");
        };
        assert_eq!(decoded_resp, resp);
        assert_eq!(ReserveSlotsResponse::ok().status, StatusCode::Success);
    }

    #[test]
    fn commit_files_and_response_with_roaring_bitmap_round_trip() {
        let req = CommitFiles {
            application_id: "app-42".to_string(),
            shuffle_id: 9,
            primary_ids: vec!["0-0".to_string(), "1-0".to_string()],
            replica_ids: vec!["2-0".to_string()],
            map_attempts: vec![0, -1, 1, 2],
            epoch: 5,
            mock_failure: false,
        };
        assert_eq!(req.shuffle_key(), "app-42-9");

        let ControlMessage::CommitFiles(decoded_req) =
            wire_round_trip(&ControlMessage::from(req.clone()))
        else {
            panic!("expected CommitFiles");
        };
        assert_eq!(*decoded_req, req);

        let mut primary_storage = HashMap::new();
        primary_storage.insert(
            "0-0".to_string(),
            StorageInfo::new(
                StorageType::Ssd,
                "/mnt/ssd0",
                true,
                "/mnt/ssd0/app-42/9/0-0-0",
                StorageInfo::LOCAL_DISK_MASK,
                16384,
                vec![0, 8192, 16384],
            ),
        );
        let mut replica_storage = HashMap::new();
        replica_storage.insert(
            "2-0".to_string(),
            StorageInfo::new(
                StorageType::S3,
                "s3a://bucket/celeborn",
                true,
                "s3a://bucket/celeborn/app-42/9/2-0-1",
                StorageInfo::S3_MASK,
                4096,
                vec![0, 4096],
            ),
        );

        let mut bm_non_empty = RoaringBitmap::new();
        bm_non_empty.insert(0);
        bm_non_empty.insert(17);
        bm_non_empty.insert(65_536);
        bm_non_empty.insert(131_072);

        let mut bitmaps = HashMap::new();
        bitmaps.insert("0-0".to_string(), bm_non_empty.clone());
        bitmaps.insert("2-0".to_string(), RoaringBitmap::new());

        let resp = CommitFilesResponse {
            status: StatusCode::PartialSuccess,
            committed_primary_ids: vec!["0-0".to_string()],
            committed_replica_ids: vec!["2-0".to_string()],
            failed_primary_ids: vec!["1-0".to_string()],
            failed_replica_ids: vec![],
            committed_primary_storage_infos: primary_storage,
            committed_replica_storage_infos: replica_storage,
            committed_map_id_bitmap: bitmaps,
            total_written: 20_480,
            file_count: 2,
        };

        let pb_resp = resp.to_pb().unwrap();
        assert!(!pb_resp.map_id_bitmap["0-0"].is_empty());
        assert!(pb_resp.map_id_bitmap["2-0"].is_empty());

        let ControlMessage::CommitFilesResponse(decoded_resp) =
            wire_round_trip(&ControlMessage::from(resp.clone()))
        else {
            panic!("expected CommitFilesResponse");
        };
        assert_eq!(*decoded_resp, resp);
        assert_eq!(decoded_resp.committed_map_id_bitmap["0-0"], bm_non_empty);
        assert!(decoded_resp.committed_map_id_bitmap["2-0"].is_empty());
    }

    #[test]
    fn destroy_worker_slots_worker_lost_reports_app_meta_and_one_way_round_trip() {
        let destroy = DestroyWorkerSlots {
            shuffle_key: "app-1-0".to_string(),
            primary_locations: vec!["0-0".to_string()],
            replica_locations: vec!["1-0".to_string(), "2-0".to_string()],
            mock_failure: true,
        };
        let ControlMessage::DestroyWorkerSlots(d) =
            wire_round_trip(&ControlMessage::from(destroy.clone()))
        else {
            panic!("expected DestroyWorkerSlots");
        };
        assert_eq!(*d, destroy);

        let destroy_resp = DestroyWorkerSlotsResponse {
            status: StatusCode::PartialSuccess,
            failed_primaries: vec!["0-0".to_string()],
            failed_replicas: vec![],
        };
        let ControlMessage::DestroyWorkerSlotsResponse(dr) =
            wire_round_trip(&ControlMessage::from(destroy_resp.clone()))
        else {
            panic!("expected DestroyWorkerSlotsResponse");
        };
        assert_eq!(*dr, destroy_resp);

        let lost = WorkerLost {
            host: "10.0.0.9".to_string(),
            rpc_port: 9091,
            push_port: 9092,
            fetch_port: 9093,
            replicate_port: 9094,
            request_id: "wl-1".to_string(),
        };
        let ControlMessage::WorkerLost(wl) = wire_round_trip(&ControlMessage::from(lost.clone()))
        else {
            panic!("expected WorkerLost");
        };
        assert_eq!(*wl, lost);

        let wl_resp = worker_lost_response(true);
        let ControlMessage::WorkerLostResponse(wlr) =
            wire_round_trip(&ControlMessage::from(wl_resp))
        else {
            panic!("expected WorkerLostResponse");
        };
        assert_eq!(wlr, wl_resp);

        let w = sample_worker("10.0.0.5", 15000);
        let unavail = ReportWorkerUnavailable {
            unavailable: vec![w.clone()],
            request_id: "ru-1".to_string(),
        };
        let pb_unavail = unavail.to_pb();
        // Verify eliminate_user_resource_consumption=true, eliminate_disk_info=false.
        assert!(pb_unavail.unavailable[0]
            .user_resource_consumption
            .is_empty());
        assert_eq!(pb_unavail.unavailable[0].disks.len(), 1);
        let tm_unavail = unavail.to_transport_message();
        assert_eq!(
            tm_unavail.message_type(),
            Some(MessageType::ReportWorkerFailure)
        );
        let ControlMessage::ReportWorkerUnavailable(decoded_unavail) =
            wire_round_trip(&ControlMessage::from(unavail.clone()))
        else {
            panic!("expected ReportWorkerUnavailable");
        };
        assert_eq!(decoded_unavail.request_id, "ru-1");
        assert_eq!(decoded_unavail.unavailable, vec![w.clone()]);

        let decomm = ReportWorkerDecommission {
            workers: vec![w.clone()],
            request_id: "rd-1".to_string(),
        };
        let pb_decomm = decomm.to_pb();
        assert!(pb_decomm.workers[0].user_resource_consumption.is_empty());
        assert_eq!(pb_decomm.workers[0].disks.len(), 1);
        let ControlMessage::ReportWorkerDecommission(decoded_decomm) =
            wire_round_trip(&ControlMessage::from(decomm))
        else {
            panic!("expected ReportWorkerDecommission");
        };
        assert_eq!(decoded_decomm.request_id, "rd-1");
        assert_eq!(decoded_decomm.workers, vec![w]);

        let app_meta = ApplicationMeta::new("app-sec-1", "super-secret-token");
        let ControlMessage::ApplicationMeta(decoded_meta) =
            wire_round_trip(&ControlMessage::from(app_meta.clone()))
        else {
            panic!("expected ApplicationMeta");
        };
        assert_eq!(decoded_meta, app_meta);

        let meta_req = application_meta_request("app-sec-1");
        let ControlMessage::ApplicationMetaRequest(decoded_meta_req) =
            wire_round_trip(&ControlMessage::from(meta_req.clone()))
        else {
            panic!("expected ApplicationMetaRequest");
        };
        assert_eq!(decoded_meta_req, meta_req);

        let owm_tm = OneWayMessageResponse.to_transport_message();
        assert_eq!(
            owm_tm.message_type(),
            Some(MessageType::OneWayMessageResponse)
        );
        assert!(owm_tm.payload().is_empty());
        assert_eq!(
            OneWayMessageResponse::from_transport_message(&owm_tm).unwrap(),
            OneWayMessageResponse
        );
        assert!(matches!(
            wire_round_trip(&ControlMessage::OneWayMessageResponse),
            ControlMessage::OneWayMessageResponse
        ));

        let split_info = PbPushMergedDataSplitPartitionInfo {
            split_partition_indexes: vec![0, 2],
            status_codes: vec![
                StatusCode::SoftSplit.as_i32(),
                StatusCode::HardSplit.as_i32(),
            ],
        };
        let ControlMessage::PushMergedDataSplitPartitionInfo(decoded_split) =
            wire_round_trip(&ControlMessage::from(split_info.clone()))
        else {
            panic!("expected PushMergedDataSplitPartitionInfo");
        };
        assert_eq!(decoded_split, split_info);
    }

    #[test]
    fn check_existence_wire_constants() {
        let ce = CheckExistence::new("WorkerEndpoint");
        assert_eq!(ce.name, "WorkerEndpoint");
        assert_eq!(CheckExistence::ENDPOINT_NAME, "endpoint-verifier");
        assert_eq!(CheckExistence::SERIAL_VERSION_UID, 492_543_523_453);
        assert_eq!(
            CheckExistence::JAVA_CLASS_NAME,
            "org.apache.celeborn.common.rpc.netty.RpcEndpointVerifier$CheckExistence"
        );
        assert_eq!(JAVA_BOOLEAN_SERIAL_VERSION_UID, -3_665_804_199_014_368_530);
    }

    #[test]
    fn serde_version_v2_and_additional_control_messages_round_trip() {
        // SerdeVersion::V2 preserved across RegisterShuffle / Revive / MapperEnd / GetReducerFileGroup
        let reg_shuffle = ControlMessage::RegisterShuffle(RegisterShuffle {
            shuffle_id: 11,
            num_mappers: 4,
            num_partitions: 8,
            serde_version: SerdeVersion::V2,
        });
        let ControlMessage::RegisterShuffle(rs) = wire_round_trip(&reg_shuffle) else {
            panic!("expected RegisterShuffle");
        };
        assert_eq!(rs.shuffle_id, 11);
        assert_eq!(rs.serde_version, SerdeVersion::V2);

        let loc = sample_partition_location(
            (0, 0),
            "10.0.0.1",
            10000,
            PartitionMode::Primary,
            "/mnt/d1",
            "/a/1/0-0-0",
            None,
        );
        let reg_resp = ControlMessage::RegisterShuffleResponse(Box::new(RegisterShuffleResponse {
            status: StatusCode::Success,
            partition_locations: vec![loc.clone()],
            serde_version: SerdeVersion::V2,
        }));
        let ControlMessage::RegisterShuffleResponse(rsr) = wire_round_trip(&reg_resp) else {
            panic!("expected RegisterShuffleResponse");
        };
        assert_eq!(rsr.status, StatusCode::Success);
        assert_eq!(rsr.partition_locations, vec![loc.clone()]);
        assert_eq!(rsr.serde_version, SerdeVersion::V2);

        // RequestSlotsResponse packed & unpacked
        let mut wr = WorkerResource::new();
        wr.insert(sample_worker("10.0.0.1", 10000), vec![loc.clone()], vec![]);
        for packed in [false, true] {
            let msg = ControlMessage::RequestSlotsResponse(Box::new(RequestSlotsResponse {
                status: StatusCode::Success,
                worker_resource: wr.clone(),
                packed,
            }));
            let ControlMessage::RequestSlotsResponse(decoded) = wire_round_trip(&msg) else {
                panic!("expected RequestSlotsResponse");
            };
            assert_eq!(decoded.status, StatusCode::Success);
            assert_eq!(decoded.worker_resource, wr);
            assert_eq!(decoded.packed, packed);
        }

        // MapperEnd & ReadReducerPartitionEnd (startMapIndex <-> startMaxIndex wire mapping)
        let mut failed_batches = HashMap::new();
        let mut lfb = LocationPushFailedBatches::new();
        lfb.add_failed_batch(1, 0, 99);
        failed_batches.insert("0-0".to_string(), lfb);
        let mapper_end = ControlMessage::MapperEnd(Box::new(MapperEnd {
            shuffle_id: 2,
            map_id: 1,
            attempt_id: 0,
            num_mappers: 4,
            partition_id: 0,
            failed_batch_set: failed_batches.clone(),
            num_partitions: 2,
            crc32_per_partition: vec![111, 222],
            bytes_written_per_partition: vec![1000, 2000],
            serde_version: SerdeVersion::V2,
        }));
        let ControlMessage::MapperEnd(me) = wire_round_trip(&mapper_end) else {
            panic!("expected MapperEnd");
        };
        assert_eq!(me.failed_batch_set, failed_batches);
        assert_eq!(me.crc32_per_partition, vec![111, 222]);
        assert_eq!(me.bytes_written_per_partition, vec![1000, 2000]);
        assert_eq!(me.serde_version, SerdeVersion::V2);

        let rpe = ControlMessage::ReadReducerPartitionEnd(ReadReducerPartitionEnd {
            shuffle_id: 3,
            partition_id: 4,
            start_map_index: 5,
            end_map_index: 10,
            crc32: 0x1234,
            bytes_written: 9999,
        });
        let ControlMessage::ReadReducerPartitionEnd(decoded_rpe) = wire_round_trip(&rpe) else {
            panic!("expected ReadReducerPartitionEnd");
        };
        assert_eq!(decoded_rpe.start_map_index, 5);
        assert_eq!(decoded_rpe.end_map_index, 10);

        // HeartbeatFromApplicationResponse default CheckQuotaResponse when omitted on wire
        let pb_hb_app_resp = PbHeartbeatFromApplicationResponse {
            status: StatusCode::Success.as_i32(),
            check_quota_response: None,
            ..Default::default()
        };
        let tm = TransportMessage::from_proto(
            MessageType::HeartbeatFromApplicationResponse,
            &pb_hb_app_resp,
        );
        let ControlMessage::HeartbeatFromApplicationResponse(decoded_app_resp) =
            ControlMessage::from_transport_message(&tm).unwrap()
        else {
            panic!("expected HeartbeatFromApplicationResponse");
        };
        assert!(decoded_app_resp.check_quota_response.is_available);
        assert!(decoded_app_resp.check_quota_response.reason.is_empty());

        // Unit timeout & cleanup signals
        for unit_msg in [
            ControlMessage::CheckForWorkerTimeout,
            ControlMessage::CheckForApplicationTimeout,
            ControlMessage::CheckForDfsExpiredDirsTimeout,
            ControlMessage::RemoveExpiredShuffle,
        ] {
            let decoded = wire_round_trip(&unit_msg);
            assert_eq!(decoded.message_type(), unit_msg.message_type());
        }
    }

    #[test]
    fn request_id_get_and_set_for_master_requests() {
        let mut msg = ControlMessage::from(ReportWorkerUnavailable::new(vec![]));
        assert_eq!(msg.request_id(), Some(ZERO_UUID));
        assert!(msg.set_request_id("uuid-1:42"));
        assert_eq!(msg.request_id(), Some("uuid-1:42"));

        let mut non_request = ControlMessage::OneWayMessageResponse;
        assert_eq!(non_request.request_id(), None);
        assert!(!non_request.set_request_id("ignored"));
    }

    #[test]
    fn rejects_unknown_unsupported_and_malformed_messages_without_panicking() {
        // UNKNOWN_MESSAGE (0)
        let unknown = TransportMessage::new(MessageType::UnknownMessage, Bytes::new());
        assert!(matches!(
            ControlMessage::from_transport_message(&unknown),
            Err(ControlMessageError::UnknownMessageType(0))
        ));

        // Unrecognized raw message type value
        let invalid_raw = TransportMessage::from_raw(9999, Bytes::new(), SerdeVersion::V1);
        assert!(matches!(
            ControlMessage::from_transport_message(&invalid_raw),
            Err(ControlMessageError::UnknownMessageType(9999))
        ));

        // Valid MessageType that is data-plane, not control-plane
        let data_plane = TransportMessage::new(MessageType::OpenStream, Bytes::new());
        assert!(matches!(
            ControlMessage::from_transport_message(&data_plane),
            Err(ControlMessageError::UnsupportedMessageType(
                MessageType::OpenStream
            ))
        ));

        // Corrupt protobuf payload
        let corrupt = TransportMessage::new(
            MessageType::RegisterWorkerResponse,
            Bytes::from_static(&[0xff, 0xff, 0xff, 0xff, 0xff]),
        );
        assert!(matches!(
            ControlMessage::from_transport_message(&corrupt),
            Err(ControlMessageError::ProtobufDecode(_))
        ));

        // Invalid WorkerEventType in HeartbeatFromWorkerResponse
        let bad_event = TransportMessage::from_proto(
            MessageType::HeartbeatFromWorkerResponse,
            &PbHeartbeatFromWorkerResponse {
                expired_shuffle_keys: vec![],
                registered: true,
                worker_event_type: 999,
            },
        );
        assert!(matches!(
            ControlMessage::from_transport_message(&bad_event),
            Err(ControlMessageError::InvalidWorkerEventType(999))
        ));

        // Corrupt RoaringBitmap bytes in CommitFilesResponse
        let mut bad_bitmaps = HashMap::new();
        bad_bitmaps.insert("0-0".to_string(), Bytes::from_static(&[0xde, 0xad, 0xbe]));
        let bad_commit = TransportMessage::from_proto(
            MessageType::CommitFilesResponse,
            &PbCommitFilesResponse {
                status: StatusCode::Success.as_i32(),
                map_id_bitmap: bad_bitmaps,
                ..Default::default()
            },
        );
        assert!(matches!(
            ControlMessage::from_transport_message(&bad_commit),
            Err(ControlMessageError::PbSerDe(PbSerDeError::RoaringBitmap(_)))
        ));

        // Mismatched MapperEnd arrays
        let bad_mapper_end = TransportMessage::from_proto(
            MessageType::MapperEnd,
            &PbMapperEnd {
                crc32_per_partition: vec![1, 2],
                bytes_written_per_partition: vec![10],
                ..Default::default()
            },
        );
        assert!(matches!(
            ControlMessage::from_transport_message(&bad_mapper_end),
            Err(ControlMessageError::InvalidPayload(_))
        ));

        // Wrong message type passed to typed decoder
        let wrong_type = OneWayMessageResponse.to_transport_message();
        assert!(matches!(
            ReserveSlots::from_transport_message(&wrong_type),
            Err(ControlMessageError::UnexpectedMessageType {
                expected: MessageType::ReserveSlots,
                actual: 40,
            })
        ));
    }
}
