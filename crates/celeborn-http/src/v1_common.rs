//! Shared OpenAPI v1 JSON endpoints, schema DTOs, `ApiUtils`, and OpenAPI spec serving.
//!
//! Mirrors Apache Celeborn 0.7.0 `org.apache.celeborn.server.common.http.api`:
//! - `ApiV1BaseResource` (`/api/v1/container_info`, `/api/v1/thread_dump`)
//! - `ConfResource` (`/api/v1/conf`, `/api/v1/conf/dynamic`, `/api/v1/conf/dynamic/upsert`,
//!   `/api/v1/conf/dynamic/delete`)
//! - `LoggerResource` (`/api/v1/loggers` GET & POST with dynamic `tracing` reload)
//! - `CelebornOpenApiResource` (`/openapi.json`, `/openapi.yaml`)
//! - `ApiUtils` and all OpenAPI v1 schema DTOs matching `openapi/worker_rest_v1.yaml`

use std::collections::{BTreeMap, HashMap};
use std::fmt::{self, Write as _};
use std::str::FromStr;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::extract::rejection::{JsonRejection, QueryRejection};
use axum::extract::{Query, State};
use axum::http::header::{CONTENT_TYPE, HOST};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use celeborn_common::conf::entries as conf_entries;
use celeborn_common::dynamic_config::{ConfigLevel, ConfigService};
use celeborn_common::error::CelebornError;
pub use celeborn_common::utils::{ContainerInfo, LoggerInfo};
use celeborn_common::utils::{LogLevel, ThreadStackTrace};
use celeborn_proto::domain::{
    PartitionLocation, PartitionMode, StorageType, WorkerInfo, WorkerStatus,
};
use celeborn_proto::pb::pb_worker_status;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{json, Value};
use tracing::warn;

use crate::backend::{WorkerExitType, WorkerHttpBackend};

/// Media type returned by `/openapi.yaml`.
pub const APPLICATION_YAML: &str = "application/yaml";

/// Media type returned by `/openapi.json` and v1 JSON endpoints.
pub const APPLICATION_JSON: &str = "application/json";

/// Maximum rendered length of a `RoaringBitmap` string before appending `"..."`,
/// matching Java `org.roaringbitmap.RoaringBitmap.toString()` (`0x80000`).
pub const MAX_BITMAP_STRING_LEN: usize = 0x80000;

// ============================================================================
// REST API Error Responses (RestExceptionMapper parity)
// ============================================================================

/// JSON error payload mirroring `RestExceptionMapper` (`{"message": "..."}`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApiErrorResponse {
    pub message: String,
}

/// Structured HTTP error returned by OpenAPI v1 handlers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApiError {
    /// `400 Bad Request`
    BadRequest(String),
    /// `415 Unsupported Media Type`
    UnsupportedMediaType(String),
    /// `503 Service Unavailable`
    ServiceUnavailable(String),
    /// `500 Internal Server Error`
    Internal(String),
}

impl ApiError {
    /// Creates a `400 Bad Request` error.
    pub fn bad_request(message: impl Into<String>) -> Self {
        Self::BadRequest(message.into())
    }

    /// Creates a `415 Unsupported Media Type` error.
    pub fn unsupported_media_type(message: impl Into<String>) -> Self {
        Self::UnsupportedMediaType(message.into())
    }

    /// Creates a `503 Service Unavailable` error.
    pub fn service_unavailable(message: impl Into<String>) -> Self {
        Self::ServiceUnavailable(message.into())
    }

    /// Creates a `500 Internal Server Error` error.
    pub fn internal(message: impl Into<String>) -> Self {
        Self::Internal(message.into())
    }

    /// Maps an Axum [`JsonRejection`] into a JSON-formatted [`ApiError`] (`400` or `415`),
    /// mirroring `RestExceptionMapper`.
    pub fn from_json_rejection(rejection: JsonRejection) -> Self {
        match &rejection {
            JsonRejection::MissingJsonContentType(_) => {
                Self::UnsupportedMediaType(rejection.body_text())
            }
            _ => Self::BadRequest(rejection.body_text()),
        }
    }

    /// Maps an Axum [`QueryRejection`] into a `400 Bad Request` JSON [`ApiError`],
    /// mirroring `RestExceptionMapper`.
    pub fn from_query_rejection(rejection: QueryRejection) -> Self {
        Self::BadRequest(rejection.body_text())
    }

    /// Maps a [`CelebornError`] into an appropriate HTTP status error.
    pub fn from_celeborn_error(err: CelebornError) -> Self {
        match err {
            CelebornError::InvalidConfig(msg) => Self::BadRequest(msg),
            other => Self::Internal(other.to_string()),
        }
    }

    /// Returns the HTTP [`StatusCode`] for this error.
    pub fn status_code(&self) -> StatusCode {
        match self {
            Self::BadRequest(_) => StatusCode::BAD_REQUEST,
            Self::UnsupportedMediaType(_) => StatusCode::UNSUPPORTED_MEDIA_TYPE,
            Self::ServiceUnavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
            Self::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    /// Returns the human-readable error message.
    pub fn message(&self) -> &str {
        match self {
            Self::BadRequest(m)
            | Self::UnsupportedMediaType(m)
            | Self::ServiceUnavailable(m)
            | Self::Internal(m) => m,
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = self.status_code();
        let message = match self {
            Self::BadRequest(m)
            | Self::UnsupportedMediaType(m)
            | Self::ServiceUnavailable(m)
            | Self::Internal(m) => m,
        };
        warn!(status = %status, "Error occurs on accessing REST API: {message}");
        (status, Json(ApiErrorResponse { message })).into_response()
    }
}

// ============================================================================
// OpenAPI v1 Schema DTOs (openapi/worker_rest_v1.yaml & master_rest_v1.yaml)
// ============================================================================

/// Dynamic configuration level enum (`SYSTEM`, `TENANT`, `TENANT_USER`).
pub type DynamicConfigLevel = ConfigLevel;

/// Single configuration key-value pair (`ConfigData`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConfigData {
    pub name: String,
    pub value: String,
}

impl ConfigData {
    pub fn new(name: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            value: value.into(),
        }
    }
}

/// Response payload for `GET /api/v1/conf` (`ConfResponse`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConfResponse {
    #[serde(default)]
    pub configs: Vec<ConfigData>,
}

/// Dynamic configuration block for a single level/tenant/user (`DynamicConfig`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DynamicConfig {
    pub level: DynamicConfigLevel,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub desc: Option<String>,
    #[serde(default)]
    pub configs: Vec<ConfigData>,
}

/// Response payload for `GET /api/v1/conf/dynamic` (`DynamicConfigResponse`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DynamicConfigResponse {
    #[serde(default)]
    pub configs: Vec<DynamicConfig>,
}

/// Request payload for `POST /api/v1/conf/dynamic/upsert` (`UpsertDynamicConfigRequest`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpsertDynamicConfigRequest {
    pub level: DynamicConfigLevel,
    #[serde(default)]
    pub configs: HashMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

impl fmt::Display for UpsertDynamicConfigRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut sorted: Vec<(&String, &String)> = self.configs.iter().collect();
        sorted.sort_by_key(|(k, _)| *k);
        write!(
            f,
            "UpsertDynamicConfigRequest {{ level: {}, tenant: {:?}, name: {:?}, configs: {:?} }}",
            self.level, self.tenant, self.name, sorted
        )
    }
}

/// Request payload for `POST /api/v1/conf/dynamic/delete` (`DeleteDynamicConfigRequest`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeleteDynamicConfigRequest {
    pub level: DynamicConfigLevel,
    #[serde(default)]
    pub configs: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

impl fmt::Display for DeleteDynamicConfigRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "DeleteDynamicConfigRequest {{ level: {}, tenant: {:?}, name: {:?}, configs: {:?} }}",
            self.level, self.tenant, self.name, self.configs
        )
    }
}

/// Thread stack trace entry matching OpenAPI `ThreadStack`.
pub type ThreadStack = ThreadStackTrace;

/// Response payload for `GET /api/v1/thread_dump` (`ThreadStackResponse`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ThreadStackResponse {
    #[serde(default)]
    pub thread_stacks: Vec<ThreadStack>,
}

/// Response payload for `GET /api/v1/loggers` (`LoggerInfos`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LoggerInfos {
    #[serde(default)]
    pub loggers: Vec<LoggerInfo>,
}

/// Standard operation outcome payload (`HandleResponse`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HandleResponse {
    pub success: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

impl HandleResponse {
    /// Creates a new [`HandleResponse`].
    pub fn new(success: bool, message: Option<String>) -> Self {
        Self { success, message }
    }

    /// Creates a successful [`HandleResponse`] with a message.
    pub fn ok(message: impl Into<String>) -> Self {
        Self::success(message)
    }

    /// Creates a failed [`HandleResponse`] with a message.
    pub fn err(message: impl Into<String>) -> Self {
        Self::failure(message)
    }

    /// Creates a successful [`HandleResponse`] with a message.
    pub fn success(message: impl Into<String>) -> Self {
        Self {
            success: true,
            message: Some(message.into()),
        }
    }

    /// Creates a failed [`HandleResponse`] with an error message.
    pub fn failure(message: impl Into<String>) -> Self {
        Self {
            success: false,
            message: Some(message.into()),
        }
    }
}

/// Response payload for `GET /api/v1/shuffles` (`ShufflesResponse`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ShufflesResponse {
    #[serde(default)]
    pub shuffle_ids: Vec<String>,
}

/// Response payload for `GET /api/v1/applications` (`ApplicationsResponse`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApplicationsResponse {
    #[serde(default)]
    pub applications: Vec<String>,
}

/// Per-user or per-application resource consumption (`WorkerResourceConsumption`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerResourceConsumption {
    #[serde(default)]
    pub disk_bytes_written: i64,
    #[serde(default)]
    pub disk_file_count: i64,
    #[serde(default)]
    pub hdfs_bytes_written: i64,
    #[serde(default)]
    pub hdfs_file_count: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sub_resource_consumptions: Option<BTreeMap<String, WorkerResourceConsumption>>,
}

/// Worker snapshot payload (`WorkerData`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerData {
    pub host: String,
    pub rpc_port: i32,
    pub push_port: i32,
    pub fetch_port: i32,
    pub replicate_port: i32,
    #[serde(default)]
    pub internal_port: i32,
    #[serde(default)]
    pub slot_used: i64,
    #[serde(default)]
    pub last_heartbeat_timestamp: i64,
    #[serde(default)]
    pub heartbeat_elapsed_seconds: i64,
    #[serde(default)]
    pub disk_infos: BTreeMap<String, String>,
    #[serde(default)]
    pub resource_consumptions: BTreeMap<String, WorkerResourceConsumption>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_ref: Option<String>,
    #[serde(default)]
    pub worker_state: String,
    #[serde(default)]
    pub worker_state_start_time: i64,
    #[serde(default)]
    pub next_interruption_notice: i64,
    #[serde(default)]
    pub network_location: String,
}

/// Response payload for `GET /api/v1/workers` (`WorkerInfoResponse`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerInfoResponse {
    pub host: String,
    pub rpc_port: i32,
    pub push_port: i32,
    pub fetch_port: i32,
    pub replicate_port: i32,
    pub internal_port: i32,
    #[serde(default)]
    pub slot_used: i64,
    #[serde(default)]
    pub last_heartbeat_timestamp: i64,
    #[serde(default)]
    pub heartbeat_elapsed_seconds: i64,
    #[serde(default)]
    pub disk_infos: BTreeMap<String, String>,
    #[serde(default)]
    pub resource_consumptions: BTreeMap<String, WorkerResourceConsumption>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_ref: Option<String>,
    #[serde(default)]
    pub worker_state: String,
    #[serde(default)]
    pub worker_state_start_time: i64,
    pub is_registered: bool,
    pub is_shutdown: bool,
    pub is_decommissioning: bool,
    #[serde(default)]
    pub next_interruption_notice: i64,
    #[serde(default)]
    pub network_location: String,
}

/// Unavailable peer entry pairing a worker with its timeout timestamp (`WorkerTimestampData`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerTimestampData {
    pub worker: WorkerData,
    pub timestamp: i64,
}

/// Response payload for `GET /api/v1/workers/unavailable_peers` (`UnAvailablePeersResponse`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UnAvailablePeersResponse {
    #[serde(default)]
    pub peers: Vec<WorkerTimestampData>,
}

/// Worker identity tuple (`WorkerId`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerId {
    pub host: String,
    pub rpc_port: i32,
    pub push_port: i32,
    pub fetch_port: i32,
    pub replicate_port: i32,
}

/// Request payload for `POST /api/v1/workers/exit` (`WorkerExitRequest`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerExitRequest {
    #[serde(
        rename = "type",
        default,
        deserialize_with = "deserialize_worker_exit_type"
    )]
    pub exit_type: WorkerExitType,
}

impl WorkerExitRequest {
    /// Creates a new [`WorkerExitRequest`] with the given [`WorkerExitType`].
    pub const fn new(exit_type: WorkerExitType) -> Self {
        Self { exit_type }
    }
}

fn deserialize_worker_exit_type<'de, D>(deserializer: D) -> Result<WorkerExitType, D::Error>
where
    D: Deserializer<'de>,
{
    Ok(Option::<WorkerExitType>::deserialize(deserializer)?.unwrap_or(WorkerExitType::None))
}

/// OpenAPI `PartitionLocationData.mode` enum (`PRIMARY`, `REPLICA`).
pub type PartitionLocationMode = PartitionMode;

/// OpenAPI `PartitionLocationData.storage` enum (`MEMORY`, `HDD`, `SSD`, `HDFS`, `OSS`, `S3`).
pub type PartitionLocationStorage = StorageType;

/// Partition location summary (`PartitionLocationData`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PartitionLocationData {
    #[serde(default)]
    pub id_epoch: String,
    #[serde(default)]
    pub host_and_ports: String,
    #[serde(default)]
    pub mode: PartitionLocationMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer: Option<String>,
    #[serde(default)]
    pub storage: PartitionLocationStorage,
    #[serde(
        rename = "mapIdBitMap",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub map_id_bit_map: Option<String>,
}

/// Map of partition unique ID (`"<id>-<epoch>"`) to [`PartitionLocationData`] (`PartitionLocations`).
pub type PartitionLocations = BTreeMap<String, PartitionLocationData>;

/// Map of shuffle key to [`PartitionLocations`] (`ShufflePartitionLocations`).
pub type ShufflePartitionLocations = BTreeMap<String, PartitionLocations>;

/// Response payload for `GET /api/v1/shuffles/partitions` (`ShufflePartitionsResponse`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ShufflePartitionsResponse {
    #[serde(default)]
    pub primary_partitions: ShufflePartitionLocations,
    #[serde(default)]
    pub replica_partitions: ShufflePartitionLocations,
}

// ============================================================================
// ApiUtils (org.apache.celeborn.server.common.http.api.v1.ApiUtils)
// ============================================================================

/// Domain-to-DTO conversion helpers mirroring `org.apache.celeborn.server.common.http.api.v1.ApiUtils`.
pub struct ApiUtils;

impl ApiUtils {
    /// Formats a [`WorkerStatus`] state matching Java `PbWorkerStatus.State.toString()`.
    pub fn worker_state_name(status: WorkerStatus) -> String {
        match status.state() {
            Some(state) => state.as_str_name().to_string(),
            None => format!("UNKNOWN({})", status.state_value()),
        }
    }

    /// Converts a [`WorkerInfo`]'s `user_resource_consumption` map into OpenAPI
    /// `WorkerResourceConsumption` entries, filtering out users with empty
    /// `sub_resource_consumptions` (matching `ApiUtils.workerResourceConsumptions`).
    pub fn worker_resource_consumptions(
        worker_info: &WorkerInfo,
    ) -> BTreeMap<String, WorkerResourceConsumption> {
        let mut result = BTreeMap::new();
        for (user_identifier, rc) in &worker_info.user_resource_consumption {
            if rc.sub_resource_consumptions.is_empty() {
                continue;
            }
            let mut sub_consumptions = BTreeMap::new();
            for (sub_id, sub_rc) in &rc.sub_resource_consumptions {
                sub_consumptions.insert(
                    sub_id.clone(),
                    WorkerResourceConsumption {
                        disk_bytes_written: sub_rc.disk_bytes_written,
                        disk_file_count: sub_rc.disk_file_count,
                        hdfs_bytes_written: sub_rc.hdfs_bytes_written,
                        hdfs_file_count: sub_rc.hdfs_file_count,
                        sub_resource_consumptions: None,
                    },
                );
            }
            result.insert(
                user_identifier.to_string(),
                WorkerResourceConsumption {
                    disk_bytes_written: rc.disk_bytes_written,
                    disk_file_count: rc.disk_file_count,
                    hdfs_bytes_written: rc.hdfs_bytes_written,
                    hdfs_file_count: rc.hdfs_file_count,
                    sub_resource_consumptions: Some(sub_consumptions),
                },
            );
        }
        result
    }

    /// Converts a [`WorkerInfo`] into a [`WorkerData`] using the current wall-clock timestamp.
    pub fn worker_data(worker_info: &WorkerInfo, worker_ref: Option<&str>) -> WorkerData {
        Self::worker_data_at(worker_info, worker_ref, current_time_millis())
    }

    /// Converts a [`WorkerInfo`] into a [`WorkerData`] using an explicit epoch-millis `now_ms`.
    pub fn worker_data_at(
        worker_info: &WorkerInfo,
        worker_ref: Option<&str>,
        now_ms: i64,
    ) -> WorkerData {
        let disk_infos: BTreeMap<String, String> = worker_info
            .disk_infos
            .iter()
            .map(|(disk, info)| (disk.clone(), info.to_string()))
            .collect();
        let slot_used = worker_info.used_slots();
        let heartbeat_elapsed_seconds = elapsed_seconds(now_ms, worker_info.last_heartbeat);

        WorkerData {
            host: worker_info.host.clone(),
            rpc_port: worker_info.rpc_port,
            push_port: worker_info.push_port,
            fetch_port: worker_info.fetch_port,
            replicate_port: worker_info.replicate_port,
            internal_port: worker_info.internal_port,
            slot_used,
            last_heartbeat_timestamp: worker_info.last_heartbeat,
            heartbeat_elapsed_seconds,
            disk_infos,
            resource_consumptions: Self::worker_resource_consumptions(worker_info),
            worker_ref: worker_ref.map(ToOwned::to_owned),
            worker_state: Self::worker_state_name(worker_info.worker_status),
            worker_state_start_time: worker_info.worker_status.state_start_time(),
            next_interruption_notice: worker_info.next_interruption_notice,
            network_location: worker_info.network_location.clone(),
        }
    }

    /// Converts worker runtime state into a [`WorkerInfoResponse`] using the current clock.
    pub fn worker_info_response(
        worker_info: &WorkerInfo,
        worker_ref: Option<&str>,
        current_status: WorkerStatus,
        is_shutdown: bool,
        is_registered: bool,
    ) -> WorkerInfoResponse {
        Self::worker_info_response_at(
            worker_info,
            worker_ref,
            current_status,
            is_shutdown,
            is_registered,
            current_time_millis(),
        )
    }

    /// Converts worker runtime state into a [`WorkerInfoResponse`] using an explicit `now_ms`.
    pub fn worker_info_response_at(
        worker_info: &WorkerInfo,
        worker_ref: Option<&str>,
        current_status: WorkerStatus,
        is_shutdown: bool,
        is_registered: bool,
        now_ms: i64,
    ) -> WorkerInfoResponse {
        let is_decommissioning = is_shutdown
            && matches!(
                current_status.state(),
                Some(
                    pb_worker_status::State::InDecommission
                        | pb_worker_status::State::InDecommissionThenIdle
                )
            );
        Self::worker_info_response_with_decommissioning_at(
            worker_info,
            worker_ref,
            current_status,
            is_shutdown,
            is_registered,
            is_decommissioning,
            now_ms,
        )
    }

    /// Converts worker runtime state into a [`WorkerInfoResponse`] using an explicit
    /// `is_decommissioning` flag and `now_ms`.
    pub fn worker_info_response_with_decommissioning_at(
        worker_info: &WorkerInfo,
        worker_ref: Option<&str>,
        current_status: WorkerStatus,
        is_shutdown: bool,
        is_registered: bool,
        is_decommissioning: bool,
        now_ms: i64,
    ) -> WorkerInfoResponse {
        let data = Self::worker_data_at(worker_info, worker_ref, now_ms);

        WorkerInfoResponse {
            host: data.host,
            rpc_port: data.rpc_port,
            push_port: data.push_port,
            fetch_port: data.fetch_port,
            replicate_port: data.replicate_port,
            internal_port: data.internal_port,
            slot_used: data.slot_used,
            last_heartbeat_timestamp: data.last_heartbeat_timestamp,
            heartbeat_elapsed_seconds: data.heartbeat_elapsed_seconds,
            disk_infos: data.disk_infos,
            resource_consumptions: data.resource_consumptions,
            worker_ref: data.worker_ref,
            worker_state: Self::worker_state_name(current_status),
            worker_state_start_time: current_status.state_start_time(),
            is_registered,
            is_shutdown,
            is_decommissioning,
            next_interruption_notice: data.next_interruption_notice,
            network_location: data.network_location,
        }
    }

    /// Builds a [`WorkerInfoResponse`] directly from a [`WorkerHttpBackend`].
    pub fn worker_info_response_from_backend(
        backend: &dyn WorkerHttpBackend,
    ) -> WorkerInfoResponse {
        let worker_info = backend.worker_info();
        let current_status = backend.worker_status();
        let worker_ref = backend.worker_ref();
        Self::worker_info_response_with_decommissioning_at(
            &worker_info,
            worker_ref.as_deref(),
            current_status,
            backend.is_shutdown(),
            backend.is_registered(),
            backend.is_decommissioning(),
            current_time_millis(),
        )
    }

    /// Builds a [`WorkerInfo`] from an OpenAPI [`WorkerId`].
    pub fn to_worker_info(worker_id: &WorkerId) -> WorkerInfo {
        WorkerInfo::new(
            worker_id.host.clone(),
            worker_id.rpc_port,
            worker_id.push_port,
            worker_id.fetch_port,
            worker_id.replicate_port,
        )
    }

    /// Converts a [`PartitionLocation`] into a [`PartitionLocationData`],
    /// mirroring `ApiUtils.partitionLocationData` (emitting `"{}"` when `map_id_bitmap` is empty).
    pub fn partition_location_data(
        partition_location: &PartitionLocation,
    ) -> PartitionLocationData {
        PartitionLocationData {
            id_epoch: partition_location.unique_id(),
            host_and_ports: partition_location.host_and_ports(),
            mode: partition_location.mode,
            peer: partition_location
                .peer()
                .map(PartitionLocation::host_and_ports),
            storage: partition_location.storage_info.storage_type,
            map_id_bit_map: Some(format_roaring_bitmap(
                partition_location.map_id_bitmap.iter(),
            )),
        }
    }
}

/// Formats sorted `RoaringBitmap` entries matching Java `RoaringBitmap.toString()`:
/// `"{}"` when empty, `"{1,3,5}"` otherwise, capped at [`MAX_BITMAP_STRING_LEN`].
pub fn format_roaring_bitmap<I>(values: I) -> String
where
    I: IntoIterator<Item = u32>,
{
    let mut out = String::from("{");
    let mut iter = values.into_iter();
    if let Some(first) = iter.next() {
        let _ = write!(&mut out, "{first}");
        for val in iter {
            out.push(',');
            if out.len() > MAX_BITMAP_STRING_LEN {
                out.push_str("...");
                break;
            }
            let _ = write!(&mut out, "{val}");
        }
    }
    out.push('}');
    out
}

#[inline]
pub(crate) fn current_time_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

#[inline]
fn elapsed_seconds(now_ms: i64, last_heartbeat_ms: i64) -> i64 {
    ((i128::from(now_ms) - i128::from(last_heartbeat_ms)) / 1_000) as i64
}

// ============================================================================
// Query Parameter Extractors
// ============================================================================

/// Query parameters for `GET /api/v1/conf/dynamic`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct DynamicConfQuery {
    #[serde(default)]
    pub level: Option<String>,
    #[serde(default)]
    pub tenant: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
}

/// Query parameters for `GET /api/v1/loggers`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct LoggerQuery {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub all: Option<bool>,
}

// ============================================================================
// Router Construction
// ============================================================================

/// Builds the stateless Axum sub-router for all common OpenAPI v1 routes and OpenAPI spec serving.
///
/// Mounted routes:
/// - `GET /api/v1/conf`
/// - `GET /api/v1/conf/dynamic`
/// - `POST /api/v1/conf/dynamic/upsert`
/// - `POST /api/v1/conf/dynamic/delete`
/// - `GET /api/v1/container_info`
/// - `GET /api/v1/thread_dump`
/// - `GET /api/v1/loggers`
/// - `POST /api/v1/loggers`
/// - `GET /openapi.json`
/// - `GET /openapi.yaml`
pub fn v1_common_routes() -> Router<Arc<dyn WorkerHttpBackend>> {
    Router::new()
        .route("/api/v1/conf", get(get_conf))
        .route("/api/v1/conf/dynamic", get(get_dynamic_conf))
        .route("/api/v1/conf/dynamic/upsert", post(upsert_dynamic_conf))
        .route("/api/v1/conf/dynamic/delete", post(delete_dynamic_conf))
        .route("/api/v1/container_info", get(get_container_info))
        .route("/api/v1/thread_dump", get(get_thread_dump))
        .route("/api/v1/loggers", get(get_loggers).post(set_logger_level))
        .route("/openapi.json", get(get_openapi_json))
        .route("/openapi.yaml", get(get_openapi_yaml))
}

/// Convenience wrapper attaching `backend` state to [`v1_common_routes`].
pub fn v1_common_router(backend: Arc<dyn WorkerHttpBackend>) -> Router {
    v1_common_routes().with_state(backend)
}

// ============================================================================
// Route Handlers
// ============================================================================

fn dynamic_config_disabled_error() -> ApiError {
    ApiError::service_unavailable(format!(
        "Dynamic configuration is disabled. Please check whether to config `{}`.",
        conf_entries::DYNAMIC_CONFIG_STORE_BACKEND.key()
    ))
}

/// `GET /api/v1/conf`: lists all static configuration entries sorted by key with secrets redacted.
pub async fn get_conf(State(backend): State<Arc<dyn WorkerHttpBackend>>) -> Json<ConfResponse> {
    let configs = backend
        .conf()
        .get_all_redacted()
        .into_iter()
        .map(|(name, value)| ConfigData { name, value })
        .collect();
    Json(ConfResponse { configs })
}

/// `GET /api/v1/conf/dynamic`: lists dynamic configs filtered by `level`, `tenant`, and `name`.
pub async fn get_dynamic_conf(
    State(backend): State<Arc<dyn WorkerHttpBackend>>,
    query: Result<Query<DynamicConfQuery>, QueryRejection>,
) -> Result<Json<DynamicConfigResponse>, ApiError> {
    let Query(query) = query.map_err(ApiError::from_query_rejection)?;
    let config_service = backend
        .config_service()
        .ok_or_else(dynamic_config_disabled_error)?;

    let level = query.level.as_deref().map(str::trim).unwrap_or("");
    let tenant = query.tenant.as_deref().map(str::trim).unwrap_or("");
    let name = query.name.as_deref().map(str::trim).unwrap_or("");

    let configs = if level.is_empty() {
        let mut all = Vec::new();
        for config_level in ConfigLevel::ALL {
            all.extend(collect_dynamic_configs(
                config_service.as_ref(),
                config_level.as_str(),
                tenant,
                name,
            ));
        }
        all
    } else {
        collect_dynamic_configs(config_service.as_ref(), level, tenant, name)
    };

    Ok(Json(DynamicConfigResponse { configs }))
}

fn sorted_config_data(map: HashMap<String, String>) -> Vec<ConfigData> {
    let mut entries: Vec<(String, String)> = map.into_iter().collect();
    entries.sort_by(|a, b| a.0.cmp(&b.0));
    entries
        .into_iter()
        .map(|(name, value)| ConfigData { name, value })
        .collect()
}

fn collect_dynamic_configs(
    config_service: &dyn ConfigService,
    level: &str,
    tenant: &str,
    name: &str,
) -> Vec<DynamicConfig> {
    if level.eq_ignore_ascii_case(ConfigLevel::System.as_str()) {
        let sys_configs = config_service.get_system_config_from_cache().get_configs();
        vec![DynamicConfig {
            level: ConfigLevel::System,
            desc: None,
            configs: sorted_config_data(sys_configs),
        }]
    } else if level.eq_ignore_ascii_case(ConfigLevel::Tenant.as_str()) {
        let mut tenant_configs = if tenant.is_empty() {
            config_service.list_raw_tenant_configs_from_cache()
        } else {
            config_service
                .get_raw_tenant_config_from_cache(tenant)
                .into_iter()
                .collect()
        };
        tenant_configs.sort_by(|a, b| a.tenant_id().cmp(b.tenant_id()));
        tenant_configs
            .into_iter()
            .map(|tc| DynamicConfig {
                level: ConfigLevel::Tenant,
                desc: Some(format!("Tenant: {}", tc.tenant_id())),
                configs: sorted_config_data(tc.get_configs()),
            })
            .collect()
    } else if level.eq_ignore_ascii_case(ConfigLevel::TenantUser.as_str()) {
        let mut tenant_user_configs = if tenant.is_empty() && name.is_empty() {
            config_service.list_raw_tenant_user_configs_from_cache()
        } else if !tenant.is_empty() && !name.is_empty() {
            config_service
                .get_raw_tenant_user_config_from_cache(tenant, name)
                .into_iter()
                .collect()
        } else {
            Vec::new()
        };
        tenant_user_configs.sort_by(|a, b| {
            a.tenant_id()
                .cmp(b.tenant_id())
                .then_with(|| a.name().unwrap_or("").cmp(b.name().unwrap_or("")))
        });
        tenant_user_configs
            .into_iter()
            .map(|tuc| DynamicConfig {
                level: ConfigLevel::TenantUser,
                desc: Some(format!(
                    "Tenant: {}, User: {}",
                    tuc.tenant_id(),
                    tuc.name().unwrap_or_default()
                )),
                configs: sorted_config_data(tuc.get_configs()),
            })
            .collect()
    } else {
        Vec::new()
    }
}

/// `POST /api/v1/conf/dynamic/upsert`: upserts SYSTEM, TENANT, or TENANT_USER dynamic configs.
pub async fn upsert_dynamic_conf(
    State(backend): State<Arc<dyn WorkerHttpBackend>>,
    payload: Result<Json<UpsertDynamicConfigRequest>, JsonRejection>,
) -> Result<Json<HandleResponse>, ApiError> {
    let Json(request) = payload.map_err(ApiError::from_json_rejection)?;
    let config_service = backend
        .config_service()
        .ok_or_else(dynamic_config_disabled_error)?;

    match request.level {
        ConfigLevel::System => {
            config_service
                .upsert_system_config(request.configs.clone())
                .map_err(ApiError::from_celeborn_error)?;
        }
        ConfigLevel::Tenant | ConfigLevel::TenantUser => {
            let tenant = request.tenant.as_deref().unwrap_or("");
            let name = request.name.as_deref().filter(|s| !s.is_empty());
            config_service
                .upsert_tenant_config(request.level, tenant, name, request.configs.clone())
                .map_err(ApiError::from_celeborn_error)?;
        }
    }

    Ok(Json(HandleResponse::ok(format!(
        "Upsert dynamic configs of `{request}`."
    ))))
}

/// `POST /api/v1/conf/dynamic/delete`: deletes dynamic config keys at SYSTEM/TENANT/TENANT_USER.
pub async fn delete_dynamic_conf(
    State(backend): State<Arc<dyn WorkerHttpBackend>>,
    payload: Result<Json<DeleteDynamicConfigRequest>, JsonRejection>,
) -> Result<Json<HandleResponse>, ApiError> {
    let Json(request) = payload.map_err(ApiError::from_json_rejection)?;
    let config_service = backend
        .config_service()
        .ok_or_else(dynamic_config_disabled_error)?;

    match request.level {
        ConfigLevel::System => {
            config_service
                .delete_system_config_by_keys(&request.configs)
                .map_err(ApiError::from_celeborn_error)?;
        }
        ConfigLevel::Tenant | ConfigLevel::TenantUser => {
            let tenant = request.tenant.as_deref().unwrap_or("");
            let name = request.name.as_deref().filter(|s| !s.is_empty());
            config_service
                .delete_tenant_config_by_keys(request.level, tenant, name, &request.configs)
                .map_err(ApiError::from_celeborn_error)?;
        }
    }

    Ok(Json(HandleResponse::ok(format!(
        "Delete dynamic configs of `{request}`."
    ))))
}

/// `GET /api/v1/container_info`: returns container runtime metadata.
pub async fn get_container_info(
    State(backend): State<Arc<dyn WorkerHttpBackend>>,
) -> Json<ContainerInfo> {
    Json(backend.container_info())
}

/// `GET /api/v1/thread_dump`: returns current thread stack traces.
pub async fn get_thread_dump(
    State(backend): State<Arc<dyn WorkerHttpBackend>>,
) -> Json<ThreadStackResponse> {
    Json(ThreadStackResponse {
        thread_stacks: backend.thread_dump(),
    })
}

/// `GET /api/v1/loggers`: returns logger levels (single logger if `name` is set, else all sorted).
pub async fn get_loggers(
    State(backend): State<Arc<dyn WorkerHttpBackend>>,
    query: Result<Query<LoggerQuery>, QueryRejection>,
) -> Result<Json<LoggerInfos>, ApiError> {
    let Query(query) = query.map_err(ApiError::from_query_rejection)?;
    let all = query.all.unwrap_or(false);
    let mut loggers = backend
        .logger_registry()
        .get_loggers(query.name.as_deref(), all);
    loggers.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(Json(LoggerInfos { loggers }))
}

/// `POST /api/v1/loggers`: updates a logger's tracing filter level dynamically.
pub async fn set_logger_level(
    State(backend): State<Arc<dyn WorkerHttpBackend>>,
    payload: Result<Json<LoggerInfo>, JsonRejection>,
) -> Result<Json<HandleResponse>, ApiError> {
    let Json(request) = payload.map_err(ApiError::from_json_rejection)?;
    let registry = backend.logger_registry();
    let original_level = registry
        .get_loggers(Some(&request.name), false)
        .into_iter()
        .next()
        .map(|info| info.level)
        .unwrap_or_else(|| LogLevel::Info.as_str().to_string());

    let parsed_level = LogLevel::from_str(&request.level).map_err(ApiError::from_celeborn_error)?;
    registry
        .set_logger_level(&request.name, parsed_level.as_str())
        .map_err(ApiError::from_celeborn_error)?;

    Ok(Json(HandleResponse::ok(format!(
        "Set logger `{}` level from `{original_level}` to `{}`.",
        request.name,
        parsed_level.as_str()
    ))))
}

// ============================================================================
// OpenAPI Spec Serving (`CelebornOpenApiResource.scala`)
// ============================================================================

/// `GET /openapi.json`: serves the dynamic OpenAPI 3.0.0 specification as pretty JSON.
pub async fn get_openapi_json(
    State(backend): State<Arc<dyn WorkerHttpBackend>>,
    headers: HeaderMap,
) -> Response {
    let doc = build_openapi_document(backend.as_ref(), &headers);
    let body = serde_json::to_string_pretty(&doc).unwrap_or_else(|_| "{}".to_string());
    (
        StatusCode::OK,
        [(CONTENT_TYPE, HeaderValue::from_static(APPLICATION_JSON))],
        body,
    )
        .into_response()
}

/// `GET /openapi.yaml`: serves the dynamic OpenAPI 3.0.0 specification as YAML.
pub async fn get_openapi_yaml(
    State(backend): State<Arc<dyn WorkerHttpBackend>>,
    headers: HeaderMap,
) -> Response {
    let doc = build_openapi_document(backend.as_ref(), &headers);
    let body = json_value_to_yaml(&doc);
    (
        StatusCode::OK,
        [(CONTENT_TYPE, HeaderValue::from_static(APPLICATION_YAML))],
        body,
    )
        .into_response()
}

/// Builds the complete self-contained OpenAPI 3.0.0 worker REST specification matching
/// `openapi/worker_rest_v1.yaml`, `openapi/master_rest_v1.yaml` (dynamic config request schemas),
/// and `CelebornOpenApiResource.setCelebornOpenAPIDefinition`.
pub fn build_openapi_document(backend: &dyn WorkerHttpBackend, headers: &HeaderMap) -> Value {
    let conf = backend.conf();
    let scheme = if conf.worker_http_ssl_enabled().unwrap_or(false) {
        "https"
    } else {
        "http"
    };

    let mut server_urls: Vec<String> = Vec::with_capacity(2);
    if let Some(host_hdr) = headers.get(HOST).and_then(|v| v.to_str().ok()) {
        let trimmed = host_hdr.trim();
        if !trimmed.is_empty() {
            server_urls.push(format!("{scheme}://{trimmed}/"));
        }
    }

    let configured_host = conf
        .worker_http_host()
        .unwrap_or_else(|_| "localhost".to_string());
    let configured_port = conf.worker_http_port().unwrap_or(9096);
    let formatted_host = if configured_host.contains(':') && !configured_host.starts_with('[') {
        format!("[{configured_host}]")
    } else {
        configured_host
    };
    let configured_url = format!("{scheme}://{formatted_host}:{configured_port}/");
    if !server_urls.contains(&configured_url) {
        server_urls.push(configured_url);
    }

    let servers: Vec<Value> = server_urls
        .into_iter()
        .map(|url| json!({ "url": url }))
        .collect();

    json!({
        "openapi": "3.0.0",
        "info": {
            "title": "Apache Celeborn REST API Documentation",
            "description": format!("Role: {}", backend.service_name()),
            "license": {
                "name": "Apache License 2.0",
                "url": "https://www.apache.org/licenses/LICENSE-2.0.txt"
            },
            "version": "1.0.0"
        },
        "servers": servers,
        "security": [
            {
                "BasicAuth": [],
                "BearerAuth": []
            }
        ],
        "paths": openapi_paths(),
        "components": {
            "schemas": openapi_schemas(),
            "securitySchemes": {
                "BasicAuth": {
                    "type": "http",
                    "scheme": "Basic"
                },
                "BearerAuth": {
                    "type": "http",
                    "scheme": "Bearer",
                    "bearerFormat": "JWT"
                }
            }
        }
    })
}

fn openapi_paths() -> Value {
    let mut paths = serde_json::Map::new();
    paths.insert(
        "/api/v1/conf".to_string(),
        json!({
            "get": {
                "tags": ["Conf"],
                "operationId": "getConf",
                "description": "List the conf setting.",
                "responses": {
                    "200": {
                        "description": "The request was successful.",
                        "content": {
                            "application/json": {
                                "schema": { "$ref": "#/components/schemas/ConfResponse" }
                            }
                        }
                    }
                }
            }
        }),
    );
    paths.insert(
        "/api/v1/container_info".to_string(),
        json!({
            "get": {
                "operationId": "getContainerInfo",
                "description": "List the container info that the Master or Worker is running on.",
                "responses": {
                    "200": {
                        "description": "The request was successful.",
                        "content": {
                            "application/json": {
                                "schema": { "$ref": "#/components/schemas/ContainerInfo" }
                            }
                        }
                    }
                }
            }
        }),
    );
    paths.insert(
        "/api/v1/conf/dynamic".to_string(),
        json!({
            "get": {
                "tags": ["Conf"],
                "operationId": "getDynamicConf",
                "description": "List the dynamic configs. The parameter level specifies the config level of dynamic configs. The parameter tenant specifies the tenant id of TENANT or TENANT_USER level. The parameter name specifies the user name of TENANT_USER level. Meanwhile, either none or all of the parameter tenant and name are specified for TENANT_USER level.",
                "parameters": [
                    {
                        "name": "level",
                        "in": "query",
                        "description": "the config level of dynamic configs.",
                        "required": false,
                        "schema": { "type": "string" }
                    },
                    {
                        "name": "tenant",
                        "in": "query",
                        "description": "the tenant id of TENANT or TENANT_USER level.",
                        "required": false,
                        "schema": { "type": "string" }
                    },
                    {
                        "name": "name",
                        "in": "query",
                        "description": "the user name of TENANT_USER level.",
                        "required": false,
                        "schema": { "type": "string" }
                    }
                ],
                "responses": {
                    "200": {
                        "description": "The request was successful.",
                        "content": {
                            "application/json": {
                                "schema": { "$ref": "#/components/schemas/DynamicConfigResponse" }
                            }
                        }
                    },
                    "503": {
                        "description": "Dynamic configuration is disabled."
                    }
                }
            }
        }),
    );
    paths.insert(
        "/api/v1/conf/dynamic/upsert".to_string(),
        json!({
            "post": {
                "tags": ["Conf"],
                "operationId": "upsertDynamicConf",
                "description": "Upsert the dynamic configs. The parameter level specifies the config level of dynamic configs. The parameter tenant specifies the tenant id of TENANT or TENANT_USER level. The parameter name specifies the user name of TENANT_USER level. Meanwhile, either none or all of the parameter tenant and name are specified for TENANT_USER level.",
                "requestBody": {
                    "content": {
                        "application/json": {
                            "schema": { "$ref": "#/components/schemas/UpsertDynamicConfigRequest" }
                        }
                    }
                },
                "responses": {
                    "200": {
                        "description": "The request was successful.",
                        "content": {
                            "application/json": {
                                "schema": { "$ref": "#/components/schemas/HandleResponse" }
                            }
                        }
                    },
                    "503": {
                        "description": "Dynamic configuration is disabled."
                    }
                }
            }
        }),
    );
    paths.insert(
        "/api/v1/conf/dynamic/delete".to_string(),
        json!({
            "post": {
                "tags": ["Conf"],
                "operationId": "deleteDynamicConf",
                "description": "Delete the dynamic configs. The parameter level specifies the config level of dynamic configs. The parameter tenant specifies the tenant id of TENANT or TENANT_USER level. The parameter name specifies the user name of TENANT_USER level. Meanwhile, either none or all of the parameter tenant and name are specified for TENANT_USER level.",
                "requestBody": {
                    "content": {
                        "application/json": {
                            "schema": { "$ref": "#/components/schemas/DeleteDynamicConfigRequest" }
                        }
                    }
                },
                "responses": {
                    "200": {
                        "description": "The request was successful.",
                        "content": {
                            "application/json": {
                                "schema": { "$ref": "#/components/schemas/HandleResponse" }
                            }
                        }
                    },
                    "503": {
                        "description": "Dynamic configuration is disabled."
                    }
                }
            }
        }),
    );
    paths.insert(
        "/api/v1/thread_dump".to_string(),
        json!({
            "get": {
                "operationId": "getThreadDump",
                "description": "List the current thread dump.",
                "responses": {
                    "200": {
                        "description": "The request was successful.",
                        "content": {
                            "application/json": {
                                "schema": { "$ref": "#/components/schemas/ThreadStackResponse" }
                            }
                        }
                    }
                }
            }
        }),
    );
    paths.insert(
        "/api/v1/shuffles".to_string(),
        json!({
            "get": {
                "tags": ["Shuffle"],
                "operationId": "getShuffles",
                "description": "List all the running shuffle keys of the worker. It only return keys of shuffles running in that worker.",
                "responses": {
                    "200": {
                        "description": "The request was successful.",
                        "content": {
                            "application/json": {
                                "schema": { "$ref": "#/components/schemas/ShufflesResponse" }
                            }
                        }
                    }
                }
            }
        }),
    );
    paths.insert(
        "/api/v1/shuffles/partitions".to_string(),
        json!({
            "get": {
                "tags": ["Shuffle"],
                "operationId": "getShufflePartitions",
                "description": "List all the living shuffle PartitionLocation information in the worker.",
                "responses": {
                    "200": {
                        "description": "The request was successful.",
                        "content": {
                            "application/json": {
                                "schema": { "$ref": "#/components/schemas/ShufflePartitionsResponse" }
                            }
                        }
                    }
                }
            }
        }),
    );
    paths.insert(
        "/api/v1/workers".to_string(),
        json!({
            "get": {
                "tags": ["Worker"],
                "operationId": "getWorkerInfo",
                "description": "List the worker information.",
                "responses": {
                    "200": {
                        "description": "The request was successful.",
                        "content": {
                            "application/json": {
                                "schema": { "$ref": "#/components/schemas/WorkerInfoResponse" }
                            }
                        }
                    }
                }
            }
        }),
    );
    paths.insert(
        "/api/v1/workers/unavailable_peers".to_string(),
        json!({
            "get": {
                "tags": ["Worker"],
                "operationId": "unavailablePeers",
                "description": "List the unavailable peers of the worker, this always means the worker connect to the peer failed.",
                "responses": {
                    "200": {
                        "description": "The request was successful.",
                        "content": {
                            "application/json": {
                                "schema": { "$ref": "#/components/schemas/UnAvailablePeersResponse" }
                            }
                        }
                    }
                }
            }
        }),
    );
    paths.insert(
        "/api/v1/workers/exit".to_string(),
        json!({
            "post": {
                "tags": ["Worker"],
                "operationId": "workerExit",
                "description": "Trigger this worker to exit. Legal exit types are 'DECOMMISSION', 'GRACEFUL' and 'IMMEDIATELY'.",
                "requestBody": {
                    "content": {
                        "application/json": {
                            "schema": { "$ref": "#/components/schemas/WorkerExitRequest" }
                        }
                    }
                },
                "responses": {
                    "200": {
                        "description": "The request was successful.",
                        "content": {
                            "application/json": {
                                "schema": { "$ref": "#/components/schemas/HandleResponse" }
                            }
                        }
                    }
                }
            }
        }),
    );
    paths.insert(
        "/api/v1/applications".to_string(),
        json!({
            "get": {
                "tags": ["Application"],
                "operationId": "getApplicationList",
                "description": "List all running application's ids of the worker. It only return application ids running in that worker.",
                "responses": {
                    "200": {
                        "description": "The request was successful.",
                        "content": {
                            "application/json": {
                                "schema": { "$ref": "#/components/schemas/ApplicationsResponse" }
                            }
                        }
                    }
                }
            }
        }),
    );
    paths.insert(
        "/api/v1/loggers".to_string(),
        json!({
            "get": {
                "tags": ["Logger"],
                "operationId": "getLogger",
                "description": "Get the logger level, return all loggers if no name specified.",
                "parameters": [
                    {
                        "name": "name",
                        "in": "query",
                        "description": "The logger name.",
                        "required": false,
                        "schema": { "type": "string" }
                    },
                    {
                        "name": "all",
                        "in": "query",
                        "description": "Return all logger instances if true, otherwise return all configured loggers.",
                        "required": false,
                        "schema": { "type": "boolean", "default": false }
                    }
                ],
                "responses": {
                    "200": {
                        "description": "The request was successful.",
                        "content": {
                            "application/json": {
                                "schema": { "$ref": "#/components/schemas/LoggerInfos" }
                            }
                        }
                    }
                }
            },
            "post": {
                "tags": ["Logger"],
                "operationId": "setLogger",
                "description": "Set the logger level.",
                "requestBody": {
                    "content": {
                        "application/json": {
                            "schema": { "$ref": "#/components/schemas/LoggerInfo" }
                        }
                    }
                },
                "responses": {
                    "200": {
                        "description": "The request was successful.",
                        "content": {
                            "application/json": {
                                "schema": { "$ref": "#/components/schemas/HandleResponse" }
                            }
                        }
                    }
                }
            }
        }),
    );
    Value::Object(paths)
}

fn openapi_schemas() -> Value {
    let mut schemas = serde_json::Map::new();
    schemas.insert(
        "ConfigData".to_string(),
        json!({
            "type": "object",
            "properties": {
                "name": { "type": "string", "description": "The config name." },
                "value": { "type": "string", "description": "The config value." }
            },
            "required": ["name", "value"]
        }),
    );
    schemas.insert(
        "ConfResponse".to_string(),
        json!({
            "type": "object",
            "properties": {
                "configs": {
                    "type": "array",
                    "items": { "$ref": "#/components/schemas/ConfigData" }
                }
            }
        }),
    );
    schemas.insert(
        "DynamicConfig".to_string(),
        json!({
            "type": "object",
            "properties": {
                "level": {
                    "type": "string",
                    "description": "the config level of dynamic configs.",
                    "enum": ["SYSTEM", "TENANT", "TENANT_USER"]
                },
                "desc": {
                    "type": "string",
                    "description": "additional description of the dynamic config, such as tenantId and user identifier."
                },
                "configs": {
                    "type": "array",
                    "description": "the config items.",
                    "items": { "$ref": "#/components/schemas/ConfigData" }
                }
            }
        }),
    );
    schemas.insert(
        "DynamicConfigResponse".to_string(),
        json!({
            "type": "object",
            "properties": {
                "configs": {
                    "type": "array",
                    "items": { "$ref": "#/components/schemas/DynamicConfig" }
                }
            }
        }),
    );
    schemas.insert(
        "UpsertDynamicConfigRequest".to_string(),
        json!({
            "type": "object",
            "properties": {
                "level": {
                    "type": "string",
                    "description": "The config level of dynamic configs.",
                    "enum": ["SYSTEM", "TENANT", "TENANT_USER"]
                },
                "configs": {
                    "type": "object",
                    "description": "The dynamic configs to upsert.",
                    "additionalProperties": { "type": "string" }
                },
                "tenant": {
                    "type": "string",
                    "description": "The tenant id of TENANT or TENANT_USER level."
                },
                "name": {
                    "type": "string",
                    "description": "The user name of TENANT_USER level."
                }
            },
            "required": ["level", "configs"]
        }),
    );
    schemas.insert(
        "DeleteDynamicConfigRequest".to_string(),
        json!({
            "type": "object",
            "properties": {
                "level": {
                    "type": "string",
                    "description": "The config level of dynamic configs.",
                    "enum": ["SYSTEM", "TENANT", "TENANT_USER"]
                },
                "configs": {
                    "type": "array",
                    "description": "The dynamic configs to delete.",
                    "items": { "type": "string" }
                },
                "tenant": {
                    "type": "string",
                    "description": "The tenant id of TENANT or TENANT_USER level."
                },
                "name": {
                    "type": "string",
                    "description": "The user name of TENANT_USER level."
                }
            },
            "required": ["level", "configs"]
        }),
    );
    schemas.insert(
        "ThreadStack".to_string(),
        json!({
            "type": "object",
            "properties": {
                "threadId": { "type": "integer", "format": "int64", "description": "The id of the thread." },
                "threadName": { "type": "string", "description": "The name of the thread." },
                "threadState": { "type": "string", "description": "The state of the thread." },
                "stackTrace": { "type": "array", "description": "The stacktrace of the thread.", "items": { "type": "string" } },
                "blockedByThreadId": { "type": "integer", "format": "int64", "description": "The id of the thread that the current thread is blocked by." },
                "blockedByLock": { "type": "string", "description": "The lock that the current thread is blocked by." },
                "holdingLocks": { "type": "array", "description": "The locks that the current thread is holding.", "items": { "type": "string" } },
                "synchronizers": { "type": "array", "description": "The ownable synchronizers locked by the thread.", "items": { "type": "string" } },
                "monitors": { "type": "array", "description": "The object monitors locked by the thread.", "items": { "type": "string" } },
                "lockName": { "type": "string", "description": "The string representation of the object on which the thread is blocked if any." },
                "lockOwnerName": { "type": "string", "description": "The name of the thread that owns the object this thread is blocked on." },
                "suspended": { "type": "boolean", "description": "Whether the thread is suspended." },
                "inNative": { "type": "boolean", "description": "Whether the thread is executing native code." }
            },
            "required": ["threadId", "threadName", "threadState", "stackTrace"]
        }),
    );
    schemas.insert(
        "ThreadStackResponse".to_string(),
        json!({
            "type": "object",
            "properties": {
                "threadStacks": {
                    "type": "array",
                    "description": "The thread stacks.",
                    "items": { "$ref": "#/components/schemas/ThreadStack" }
                }
            },
            "required": ["threadStacks"]
        }),
    );
    schemas.insert(
        "ShufflesResponse".to_string(),
        json!({
            "type": "object",
            "properties": {
                "shuffleIds": {
                    "type": "array",
                    "description": "The shuffle keys.",
                    "items": { "type": "string" }
                }
            }
        }),
    );
    schemas.insert(
        "ApplicationsResponse".to_string(),
        json!({
            "type": "object",
            "properties": {
                "applications": {
                    "type": "array",
                    "description": "The applications information.",
                    "items": { "type": "string" }
                }
            },
            "required": ["applications"]
        }),
    );
    schemas.insert(
        "WorkerInfoResponse".to_string(),
        json!({
            "type": "object",
            "properties": {
                "host": { "type": "string", "description": "The host of the worker." },
                "rpcPort": { "type": "integer", "format": "int32", "description": "The rpc port of the worker." },
                "pushPort": { "type": "integer", "format": "int32", "description": "The push port of the worker." },
                "fetchPort": { "type": "integer", "format": "int32", "description": "The fetch port of the worker." },
                "replicatePort": { "type": "integer", "format": "int32", "description": "The replicate port of the worker." },
                "internalPort": { "type": "integer", "format": "int32", "description": "The internal port of the worker." },
                "slotUsed": { "type": "integer", "format": "int64", "description": "The slot used of the worker." },
                "lastHeartbeatTimestamp": { "type": "integer", "format": "int64", "description": "The last heartbeat timestamp of the worker." },
                "heartbeatElapsedSeconds": { "type": "integer", "format": "int64", "description": "The elapsed seconds since the last heartbeat of the worker." },
                "diskInfos": { "type": "object", "description": "A map of disk name and disk info.", "additionalProperties": { "type": "string" } },
                "resourceConsumptions": { "type": "object", "description": "A map of user identifier and resource consumption.", "additionalProperties": { "$ref": "#/components/schemas/WorkerResourceConsumption" } },
                "workerRef": { "type": "string", "description": "The reference of the worker." },
                "workerState": { "type": "string", "description": "The state of the worker." },
                "workerStateStartTime": { "type": "integer", "format": "int64", "description": "The start time of the worker state." },
                "isRegistered": { "type": "boolean", "description": "The registration status of the worker." },
                "isShutdown": { "type": "boolean", "description": "The shutdown status of the worker." },
                "isDecommissioning": { "type": "boolean", "description": "The decommission status of the worker." },
                "nextInterruptionNotice": { "type": "integer", "format": "int64", "description": "The next interruption notice of the worker." },
                "networkLocation": { "type": "string", "description": "The network location of the worker." }
            },
            "required": ["host", "rpcPort", "pushPort", "fetchPort", "replicatePort", "internalPort", "isRegistered", "isShutdown", "isDecommissioning"]
        }),
    );
    schemas.insert(
        "ContainerInfo".to_string(),
        json!({
            "type": "object",
            "properties": {
                "containerName": { "type": "string", "description": "The name of the container." },
                "containerAddress": { "type": "string", "description": "The IP address of the container." },
                "containerHostName": { "type": "string", "description": "The hostname of the container." },
                "containerDataCenter": { "type": "string", "description": "The datacenter of the container." },
                "containerAvailabilityZone": { "type": "string", "description": "The availability zone of the container." },
                "containerUser": { "type": "string", "description": "The user of the container." },
                "containerCluster": { "type": "string", "description": "The cluster that the container is part of." },
                "containerTags": { "type": "array", "description": "The tags applied to this container if any.", "items": { "type": "string" } }
            }
        }),
    );
    schemas.insert(
        "WorkerData".to_string(),
        json!({
            "type": "object",
            "properties": {
                "host": { "type": "string", "description": "The host of the worker." },
                "rpcPort": { "type": "integer", "format": "int32", "description": "The rpc port of the worker." },
                "pushPort": { "type": "integer", "format": "int32", "description": "The push port of the worker." },
                "fetchPort": { "type": "integer", "format": "int32", "description": "The fetch port of the worker." },
                "replicatePort": { "type": "integer", "format": "int32", "description": "The replicate port of the worker." },
                "internalPort": { "type": "integer", "format": "int32", "description": "The internal port of the worker." },
                "slotUsed": { "type": "integer", "format": "int64", "description": "The slot used of the worker." },
                "lastHeartbeatTimestamp": { "type": "integer", "format": "int64", "description": "The last heartbeat timestamp of the worker." },
                "heartbeatElapsedSeconds": { "type": "integer", "format": "int64", "description": "The elapsed seconds since the last heartbeat of the worker." },
                "diskInfos": { "type": "object", "description": "A map of disk name and disk info.", "additionalProperties": { "type": "string" } },
                "resourceConsumptions": { "type": "object", "description": "A map of user identifier and resource consumption.", "additionalProperties": { "$ref": "#/components/schemas/WorkerResourceConsumption" } },
                "workerRef": { "type": "string", "description": "The reference of the worker." },
                "workerState": { "type": "string", "description": "The state of the worker." },
                "workerStateStartTime": { "type": "integer", "format": "int64", "description": "The start time of the worker state." },
                "nextInterruptionNotice": { "type": "integer", "format": "int64", "description": "The next interruption notice of the worker." },
                "networkLocation": { "type": "string", "description": "The network location of the worker." }
            },
            "required": ["host", "rpcPort", "pushPort", "fetchPort", "replicatePort"]
        }),
    );
    schemas.insert(
        "WorkerResourceConsumption".to_string(),
        json!({
            "type": "object",
            "properties": {
                "diskBytesWritten": { "type": "integer", "format": "int64" },
                "diskFileCount": { "type": "integer", "format": "int64" },
                "hdfsBytesWritten": { "type": "integer", "format": "int64" },
                "hdfsFileCount": { "type": "integer", "format": "int64" },
                "subResourceConsumptions": {
                    "type": "object",
                    "additionalProperties": { "$ref": "#/components/schemas/WorkerResourceConsumption" }
                }
            }
        }),
    );
    schemas.insert(
        "WorkerTimestampData".to_string(),
        json!({
            "type": "object",
            "properties": {
                "worker": { "$ref": "#/components/schemas/WorkerData" },
                "timestamp": { "type": "integer", "format": "int64" }
            },
            "required": ["worker", "timestamp"]
        }),
    );
    schemas.insert(
        "UnAvailablePeersResponse".to_string(),
        json!({
            "type": "object",
            "properties": {
                "peers": {
                    "type": "array",
                    "description": "The unavailable peers.",
                    "items": { "$ref": "#/components/schemas/WorkerTimestampData" }
                }
            }
        }),
    );
    schemas.insert(
        "PartitionLocationData".to_string(),
        json!({
            "type": "object",
            "properties": {
                "idEpoch": { "type": "string", "description": "The id and epoch." },
                "hostAndPorts": { "type": "string", "description": "The host-rpcPort-pushPort-fetchPort-replicatePort." },
                "mode": { "type": "string", "description": "partition mode.", "enum": ["PRIMARY", "REPLICA"] },
                "peer": { "type": "string", "description": "The peer address." },
                "storage": { "type": "string", "description": "The storage hint.", "enum": ["MEMORY", "HDD", "SSD", "HDFS", "OSS", "S3"] },
                "mapIdBitMap": { "type": "string", "description": "The map id bitmap hint." }
            }
        }),
    );
    schemas.insert(
        "PartitionLocations".to_string(),
        json!({
            "type": "object",
            "default": {},
            "additionalProperties": { "$ref": "#/components/schemas/PartitionLocationData" }
        }),
    );
    schemas.insert(
        "ShufflePartitionLocations".to_string(),
        json!({
            "type": "object",
            "default": {},
            "additionalProperties": { "$ref": "#/components/schemas/PartitionLocations" }
        }),
    );
    schemas.insert(
        "ShufflePartitionsResponse".to_string(),
        json!({
            "type": "object",
            "properties": {
                "primaryPartitions": { "$ref": "#/components/schemas/ShufflePartitionLocations" },
                "replicaPartitions": { "$ref": "#/components/schemas/ShufflePartitionLocations" }
            }
        }),
    );
    schemas.insert(
        "WorkerId".to_string(),
        json!({
            "type": "object",
            "properties": {
                "host": { "type": "string", "description": "The host of the worker." },
                "rpcPort": { "type": "integer", "format": "int32", "description": "The rpc port of the worker." },
                "pushPort": { "type": "integer", "format": "int32", "description": "The push port of the worker." },
                "fetchPort": { "type": "integer", "format": "int32", "description": "The fetch port of the worker." },
                "replicatePort": { "type": "integer", "format": "int32", "description": "The replicate port of the worker." }
            },
            "required": ["host", "rpcPort", "pushPort", "fetchPort", "replicatePort"]
        }),
    );
    schemas.insert(
        "WorkerExitRequest".to_string(),
        json!({
            "type": "object",
            "properties": {
                "type": {
                    "type": "string",
                    "default": "NONE",
                    "description": "The type of the worker exit request.",
                    "enum": ["DECOMMISSION", "GRACEFUL", "IMMEDIATELY", "NONE"]
                }
            }
        }),
    );
    schemas.insert(
        "LoggerInfo".to_string(),
        json!({
            "type": "object",
            "properties": {
                "name": { "type": "string", "description": "The logger name." },
                "level": { "type": "string", "description": "The logger level." }
            },
            "required": ["name", "level"]
        }),
    );
    schemas.insert(
        "LoggerInfos".to_string(),
        json!({
            "type": "object",
            "properties": {
                "loggers": {
                    "type": "array",
                    "description": "The logger infos.",
                    "items": { "$ref": "#/components/schemas/LoggerInfo" }
                }
            }
        }),
    );
    schemas.insert(
        "HandleResponse".to_string(),
        json!({
            "type": "object",
            "properties": {
                "success": { "type": "boolean", "description": "The result of the request." },
                "message": { "type": "string", "description": "The message of the request." }
            },
            "required": ["success"]
        }),
    );
    Value::Object(schemas)
}

/// Renders a [`serde_json::Value`] into valid, deterministic YAML 1.2 text.
pub fn json_value_to_yaml(value: &Value) -> String {
    let mut out = String::new();
    write_yaml_value(value, 0, &mut out);
    if !out.ends_with('\n') {
        out.push('\n');
    }
    out
}

fn write_yaml_indent(indent: usize, out: &mut String) {
    for _ in 0..indent {
        out.push(' ');
    }
}

fn write_yaml_value(value: &Value, indent: usize, out: &mut String) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => out.push_str(&n.to_string()),
        Value::String(s) => write_yaml_scalar(s, out),
        Value::Array(arr) => {
            if arr.is_empty() {
                out.push_str("[]");
                return;
            }
            for (idx, item) in arr.iter().enumerate() {
                if idx > 0 {
                    out.push('\n');
                    write_yaml_indent(indent, out);
                }
                match item {
                    Value::Object(map) if !map.is_empty() => {
                        out.push_str("- ");
                        write_yaml_object(map, indent + 2, true, out);
                    }
                    Value::Array(inner) if !inner.is_empty() => {
                        out.push_str("-\n");
                        write_yaml_indent(indent + 2, out);
                        write_yaml_value(item, indent + 2, out);
                    }
                    _ => {
                        out.push_str("- ");
                        write_yaml_value(item, indent + 2, out);
                    }
                }
            }
        }
        Value::Object(map) => {
            if map.is_empty() {
                out.push_str("{}");
            } else {
                write_yaml_object(map, indent, false, out);
            }
        }
    }
}

fn write_yaml_object(
    map: &serde_json::Map<String, Value>,
    indent: usize,
    inline_first_key: bool,
    out: &mut String,
) {
    for (idx, (key, val)) in map.iter().enumerate() {
        if idx > 0 {
            out.push('\n');
            write_yaml_indent(indent, out);
        } else if !inline_first_key && indent > 0 && out.ends_with('\n') {
            write_yaml_indent(indent, out);
        }

        write_yaml_scalar(key, out);
        match val {
            Value::Object(inner) if !inner.is_empty() => {
                out.push_str(":\n");
                write_yaml_indent(indent + 2, out);
                write_yaml_object(inner, indent + 2, false, out);
            }
            Value::Array(inner) if !inner.is_empty() => {
                out.push_str(":\n");
                write_yaml_indent(indent + 2, out);
                write_yaml_value(val, indent + 2, out);
            }
            _ => {
                out.push_str(": ");
                write_yaml_value(val, indent + 2, out);
            }
        }
    }
}

fn write_yaml_scalar(s: &str, out: &mut String) {
    if needs_yaml_quotes(s) {
        out.push('"');
        for ch in s.chars() {
            match ch {
                '\\' => out.push_str("\\\\"),
                '"' => out.push_str("\\\""),
                '\n' => out.push_str("\\n"),
                '\r' => out.push_str("\\r"),
                '\t' => out.push_str("\\t"),
                c if c.is_control() => {
                    out.push_str(&format!("\\u{:04x}", c as u32));
                }
                c => out.push(c),
            }
        }
        out.push('"');
    } else {
        out.push_str(s);
    }
}

fn needs_yaml_quotes(s: &str) -> bool {
    if s.is_empty() {
        return true;
    }
    if s.starts_with(char::is_whitespace) || s.ends_with(char::is_whitespace) {
        return true;
    }
    if matches!(
        s.to_ascii_lowercase().as_str(),
        "null" | "~" | "true" | "false" | "yes" | "no" | "on" | "off" | ".nan" | ".inf" | "-.inf"
    ) {
        return true;
    }
    if s.parse::<i64>().is_ok() || s.parse::<f64>().is_ok() {
        return true;
    }
    let first = s.chars().next().unwrap_or('\0');
    if matches!(
        first,
        '-' | '?'
            | ':'
            | ','
            | '['
            | ']'
            | '{'
            | '}'
            | '#'
            | '&'
            | '*'
            | '!'
            | '|'
            | '>'
            | '\''
            | '"'
            | '%'
            | '@'
            | '`'
    ) {
        return true;
    }
    s.chars().any(|c| {
        c.is_control()
            || matches!(
                c,
                ':' | '#'
                    | '['
                    | ']'
                    | '{'
                    | '}'
                    | ','
                    | '&'
                    | '*'
                    | '!'
                    | '|'
                    | '>'
                    | '\''
                    | '"'
                    | '%'
                    | '@'
                    | '`'
            )
    })
}

// ============================================================================
// Unit & Integration Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use axum::body::{to_bytes, Body};
    use axum::http::{Method, Request};
    use celeborn_common::conf::CelebornConf;
    use celeborn_common::dynamic_config::FsConfigServiceImpl;
    use celeborn_proto::domain::{DiskInfo, ResourceConsumption, StorageInfo, UserIdentifier};
    use tempfile::tempdir;
    use tower::ServiceExt as _;

    use super::*;
    use crate::auth::{authentication_middleware, AuthenticationFilter};
    use crate::backend::{InMemoryWorkerHttpBackend, SERVICE_WORKER};

    fn make_backend(conf: CelebornConf) -> Arc<InMemoryWorkerHttpBackend> {
        let worker_info = WorkerInfo::with_internal_port("127.0.0.1", 9091, 9092, 9093, 9094, 9095);
        Arc::new(InMemoryWorkerHttpBackend::new(conf, worker_info))
    }

    async fn read_body_bytes(response: Response) -> Vec<u8> {
        to_bytes(response.into_body(), 4 * 1024 * 1024)
            .await
            .expect("read response body")
            .to_vec()
    }

    #[tokio::test]
    async fn get_conf_returns_sorted_redacted_entries() {
        let conf = CelebornConf::new();
        conf.set("celeborn.worker.http.port", "19096").unwrap();
        conf.set(
            "celeborn.worker.http.ssl.keystorePassword",
            "super-secret-pw",
        )
        .unwrap();
        conf.set("celeborn.alpha.setting", "alpha-val").unwrap();
        conf.set("celeborn.auth.token", "my-bearer-token").unwrap();

        let backend = make_backend(conf);
        let app = v1_common_router(backend);

        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/conf")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = read_body_bytes(resp).await;
        let parsed: ConfResponse = serde_json::from_slice(&body).unwrap();

        // Keys must be sorted lexicographically.
        let names: Vec<&str> = parsed.configs.iter().map(|c| c.name.as_str()).collect();
        let mut sorted = names.clone();
        sorted.sort();
        assert_eq!(names, sorted);

        let map: HashMap<String, String> = parsed
            .configs
            .into_iter()
            .map(|c| (c.name, c.value))
            .collect();
        assert_eq!(
            map.get("celeborn.alpha.setting").map(String::as_str),
            Some("alpha-val")
        );
        assert_eq!(
            map.get("celeborn.worker.http.port").map(String::as_str),
            Some("19096")
        );
        assert_eq!(
            map.get("celeborn.worker.http.ssl.keystorePassword")
                .map(String::as_str),
            Some("*********(redacted)")
        );
        assert_eq!(
            map.get("celeborn.auth.token").map(String::as_str),
            Some("*********(redacted)")
        );
    }

    #[tokio::test]
    async fn dynamic_conf_returns_503_when_disabled() {
        let backend = make_backend(CelebornConf::new());
        let app = v1_common_router(backend);

        // GET /api/v1/conf/dynamic
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/conf/dynamic")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        let err: ApiErrorResponse = serde_json::from_slice(&read_body_bytes(resp).await).unwrap();
        assert!(err.message.contains("celeborn.dynamicConfig.store.backend"));

        // POST /api/v1/conf/dynamic/upsert
        let upsert_body = serde_json::to_vec(&UpsertDynamicConfigRequest {
            level: ConfigLevel::System,
            configs: HashMap::from([("k".to_string(), "v".to_string())]),
            tenant: None,
            name: None,
        })
        .unwrap();
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/conf/dynamic/upsert")
                    .header(CONTENT_TYPE, APPLICATION_JSON)
                    .body(Body::from(upsert_body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);

        // POST /api/v1/conf/dynamic/delete
        let delete_body = serde_json::to_vec(&DeleteDynamicConfigRequest {
            level: ConfigLevel::System,
            configs: vec!["k".to_string()],
            tenant: None,
            name: None,
        })
        .unwrap();
        let resp = app
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/conf/dynamic/delete")
                    .header(CONTENT_TYPE, APPLICATION_JSON)
                    .body(Body::from(delete_body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn dynamic_conf_get_upsert_delete_across_all_levels() {
        let dir = tempdir().unwrap();
        let yaml_path = dir.path().join("dynamicConfig.yaml");
        std::fs::write(
            &yaml_path,
            r#"
- level: SYSTEM
  config:
    celeborn.test.sys.b: "2"
    celeborn.test.sys.a: "1"
- tenantId: tenant_b
  level: TENANT
  config:
    celeborn.quota.tenant.diskFileCount: "200"
  users:
    - name: bob
      config:
        celeborn.quota.user.diskFileCount: "50"
- tenantId: tenant_a
  level: TENANT
  config:
    celeborn.quota.tenant.diskFileCount: "100"
  users:
    - name: alice
      config:
        celeborn.quota.user.diskFileCount: "25"
"#,
        )
        .unwrap();

        let conf = CelebornConf::new();
        conf.set("celeborn.dynamicConfig.store.backend", "FS")
            .unwrap();
        conf.set(
            "celeborn.dynamicConfig.store.fs.path",
            yaml_path.to_str().unwrap(),
        )
        .unwrap();
        let config_service: Arc<dyn ConfigService> =
            Arc::new(FsConfigServiceImpl::new(conf.clone()).unwrap());
        let backend = make_backend(conf);
        backend.set_config_service(Some(Arc::clone(&config_service)));

        let app = v1_common_router(backend);

        // 1. GET all levels (no level param)
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/conf/dynamic")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let all: DynamicConfigResponse =
            serde_json::from_slice(&read_body_bytes(resp).await).unwrap();
        // 1 SYSTEM + 2 TENANT + 2 TENANT_USER
        assert_eq!(all.configs.len(), 5);
        assert_eq!(all.configs[0].level, ConfigLevel::System);
        assert_eq!(all.configs[0].desc, None);
        assert_eq!(
            all.configs[0].configs,
            vec![
                ConfigData::new("celeborn.test.sys.a", "1"),
                ConfigData::new("celeborn.test.sys.b", "2"),
            ]
        );
        assert_eq!(all.configs[1].level, ConfigLevel::Tenant);
        assert_eq!(all.configs[1].desc.as_deref(), Some("Tenant: tenant_a"));
        assert_eq!(all.configs[2].desc.as_deref(), Some("Tenant: tenant_b"));
        assert_eq!(all.configs[3].level, ConfigLevel::TenantUser);
        assert_eq!(
            all.configs[3].desc.as_deref(),
            Some("Tenant: tenant_a, User: alice")
        );
        assert_eq!(
            all.configs[4].desc.as_deref(),
            Some("Tenant: tenant_b, User: bob")
        );

        // 2. Filter TENANT by tenant=tenant_b
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/conf/dynamic?level=TENANT&tenant=tenant_b")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let filtered: DynamicConfigResponse =
            serde_json::from_slice(&read_body_bytes(resp).await).unwrap();
        assert_eq!(filtered.configs.len(), 1);
        assert_eq!(
            filtered.configs[0].desc.as_deref(),
            Some("Tenant: tenant_b")
        );

        // 3. Filter TENANT_USER with only tenant (no name) returns empty per spec
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/conf/dynamic?level=TENANT_USER&tenant=tenant_a")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let partial: DynamicConfigResponse =
            serde_json::from_slice(&read_body_bytes(resp).await).unwrap();
        assert!(partial.configs.is_empty());

        // 4. Filter TENANT_USER with both tenant and name
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/conf/dynamic?level=TENANT_USER&tenant=tenant_a&name=alice")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let user_only: DynamicConfigResponse =
            serde_json::from_slice(&read_body_bytes(resp).await).unwrap();
        assert_eq!(user_only.configs.len(), 1);
        assert_eq!(
            user_only.configs[0].configs,
            vec![ConfigData::new("celeborn.quota.user.diskFileCount", "25")]
        );

        // 5. POST upsert SYSTEM config
        let upsert_sys = serde_json::to_vec(&UpsertDynamicConfigRequest {
            level: ConfigLevel::System,
            configs: HashMap::from([("celeborn.test.sys.c".to_string(), "3".to_string())]),
            tenant: None,
            name: None,
        })
        .unwrap();
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/conf/dynamic/upsert")
                    .header(CONTENT_TYPE, APPLICATION_JSON)
                    .body(Body::from(upsert_sys))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let handle: HandleResponse = serde_json::from_slice(&read_body_bytes(resp).await).unwrap();
        assert!(handle.success);
        assert!(handle.message.unwrap().contains("Upsert dynamic configs"));

        // 6. POST upsert TENANT_USER config
        let upsert_tu = serde_json::to_vec(&UpsertDynamicConfigRequest {
            level: ConfigLevel::TenantUser,
            configs: HashMap::from([(
                "celeborn.quota.user.diskFileCount".to_string(),
                "99".to_string(),
            )]),
            tenant: Some("tenant_a".to_string()),
            name: Some("alice".to_string()),
        })
        .unwrap();
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/conf/dynamic/upsert")
                    .header(CONTENT_TYPE, APPLICATION_JSON)
                    .body(Body::from(upsert_tu))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        // 7. POST delete SYSTEM key
        let delete_sys = serde_json::to_vec(&DeleteDynamicConfigRequest {
            level: ConfigLevel::System,
            configs: vec!["celeborn.test.sys.a".to_string()],
            tenant: None,
            name: None,
        })
        .unwrap();
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/conf/dynamic/delete")
                    .header(CONTENT_TYPE, APPLICATION_JSON)
                    .body(Body::from(delete_sys))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let del_handle: HandleResponse =
            serde_json::from_slice(&read_body_bytes(resp).await).unwrap();
        assert!(del_handle.success);
        assert!(del_handle
            .message
            .unwrap()
            .contains("Delete dynamic configs"));

        // Verify mutations took effect
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/conf/dynamic?level=SYSTEM")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let sys_after: DynamicConfigResponse =
            serde_json::from_slice(&read_body_bytes(resp).await).unwrap();
        assert_eq!(
            sys_after.configs[0].configs,
            vec![
                ConfigData::new("celeborn.test.sys.b", "2"),
                ConfigData::new("celeborn.test.sys.c", "3"),
            ]
        );

        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/conf/dynamic?level=TENANT_USER&tenant=tenant_a&name=alice")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let tu_after: DynamicConfigResponse =
            serde_json::from_slice(&read_body_bytes(resp).await).unwrap();
        assert_eq!(
            tu_after.configs[0].configs,
            vec![ConfigData::new("celeborn.quota.user.diskFileCount", "99")]
        );

        // 8. Validation error returns 400 Bad Request when TENANT_USER misses name
        let invalid_upsert = serde_json::to_vec(&UpsertDynamicConfigRequest {
            level: ConfigLevel::TenantUser,
            configs: HashMap::from([("k".to_string(), "v".to_string())]),
            tenant: Some("tenant_a".to_string()),
            name: None,
        })
        .unwrap();
        let resp = app
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/conf/dynamic/upsert")
                    .header(CONTENT_TYPE, APPLICATION_JSON)
                    .body(Body::from(invalid_upsert))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        config_service.shutdown();
    }

    #[tokio::test]
    async fn container_info_and_thread_dump_endpoints() {
        let backend = make_backend(CelebornConf::new());
        backend.set_container_info(Some(ContainerInfo {
            container_name: "worker-pod-0".to_string(),
            container_address: "10.0.0.12".to_string(),
            container_host_name: "worker-pod-0.svc.local".to_string(),
            container_data_center: "us-west".to_string(),
            container_availability_zone: "us-west-2a".to_string(),
            container_user: "celeborn".to_string(),
            container_cluster: "prod-shuffle".to_string(),
            container_tags: vec!["ssd".to_string(), "rack-1".to_string()],
        }));
        backend.set_thread_dump(Some(vec![ThreadStackTrace {
            thread_id: 42,
            thread_name: "worker-push-1".to_string(),
            thread_state: "RUNNABLE".to_string(),
            stack_trace: vec!["celeborn_worker::push::handle".to_string()],
            blocked_by_thread_id: None,
            blocked_by_lock: String::new(),
            holding_locks: vec![],
            synchronizers: vec![],
            monitors: vec![],
            lock_name: None,
            lock_owner_name: None,
            suspended: false,
            in_native: false,
        }]));

        let app = v1_common_router(backend);

        // GET /api/v1/container_info
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/container_info")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let raw_ci: Value = serde_json::from_slice(&read_body_bytes(resp).await).unwrap();
        assert_eq!(raw_ci["containerName"], "worker-pod-0");
        assert_eq!(raw_ci["containerAddress"], "10.0.0.12");
        assert_eq!(raw_ci["containerHostName"], "worker-pod-0.svc.local");
        assert_eq!(raw_ci["containerDataCenter"], "us-west");
        assert_eq!(raw_ci["containerAvailabilityZone"], "us-west-2a");
        assert_eq!(raw_ci["containerUser"], "celeborn");
        assert_eq!(raw_ci["containerCluster"], "prod-shuffle");
        assert_eq!(raw_ci["containerTags"], json!(["ssd", "rack-1"]));

        // GET /api/v1/thread_dump
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/thread_dump")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let raw_td: Value = serde_json::from_slice(&read_body_bytes(resp).await).unwrap();
        assert_eq!(raw_td["threadStacks"][0]["threadId"], 42);
        assert_eq!(raw_td["threadStacks"][0]["threadName"], "worker-push-1");
        assert_eq!(raw_td["threadStacks"][0]["threadState"], "RUNNABLE");
        assert_eq!(
            raw_td["threadStacks"][0]["stackTrace"],
            json!(["celeborn_worker::push::handle"])
        );
    }

    #[tokio::test]
    async fn loggers_get_and_post_dynamic_tracing_reload() {
        let backend = make_backend(CelebornConf::new());
        let recorded_directives: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let hook_sink = Arc::clone(&recorded_directives);
        backend.logger_registry().set_reload_hook(move |directive| {
            hook_sink.lock().unwrap().push(directive.to_string());
            Ok(())
        });

        let app = v1_common_router(Arc::clone(&backend) as Arc<dyn WorkerHttpBackend>);

        // Initial GET /api/v1/loggers returns root=INFO
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/loggers")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let initial: LoggerInfos = serde_json::from_slice(&read_body_bytes(resp).await).unwrap();
        assert_eq!(
            initial.loggers,
            vec![LoggerInfo {
                name: "root".to_string(),
                level: "INFO".to_string(),
            }]
        );

        // POST /api/v1/loggers updates module level & fires tracing reload hook
        let set_req = serde_json::to_vec(&LoggerInfo {
            name: "celeborn_storage".to_string(),
            level: "debug".to_string(),
        })
        .unwrap();
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/loggers")
                    .header(CONTENT_TYPE, APPLICATION_JSON)
                    .body(Body::from(set_req))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let set_resp: HandleResponse =
            serde_json::from_slice(&read_body_bytes(resp).await).unwrap();
        assert!(set_resp.success);
        assert_eq!(
            set_resp.message.as_deref(),
            Some("Set logger `celeborn_storage` level from `INFO` to `DEBUG`.")
        );
        assert_eq!(
            recorded_directives.lock().unwrap().as_slice(),
            &["info,celeborn_storage=debug"]
        );

        // GET /api/v1/loggers?name=celeborn_storage
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/loggers?name=celeborn_storage")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let single: LoggerInfos = serde_json::from_slice(&read_body_bytes(resp).await).unwrap();
        assert_eq!(
            single.loggers,
            vec![LoggerInfo {
                name: "celeborn_storage".to_string(),
                level: "DEBUG".to_string(),
            }]
        );

        // GET /api/v1/loggers returns sorted loggers
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/loggers?all=true")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let all: LoggerInfos = serde_json::from_slice(&read_body_bytes(resp).await).unwrap();
        assert_eq!(
            all.loggers,
            vec![
                LoggerInfo {
                    name: "celeborn_storage".to_string(),
                    level: "DEBUG".to_string(),
                },
                LoggerInfo {
                    name: "root".to_string(),
                    level: "INFO".to_string(),
                },
            ]
        );

        // POST invalid level returns 400 Bad Request
        let bad_req = serde_json::to_vec(&LoggerInfo {
            name: "celeborn_storage".to_string(),
            level: "NOT_A_LEVEL".to_string(),
        })
        .unwrap();
        let resp = app
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/loggers")
                    .header(CONTENT_TYPE, APPLICATION_JSON)
                    .body(Body::from(bad_req))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn openapi_json_and_yaml_serving_and_auth_bypass() {
        let conf = CelebornConf::new();
        conf.set("celeborn.worker.http.host", "127.0.0.1").unwrap();
        conf.set("celeborn.worker.http.port", "9096").unwrap();
        conf.set("celeborn.worker.http.ssl.enabled", "true")
            .unwrap();
        conf.set("celeborn.worker.http.auth.supportedSchemes", "BASIC")
            .unwrap();

        let backend = make_backend(conf.clone());
        let filter = Arc::new(AuthenticationFilter::new(conf, SERVICE_WORKER).unwrap());
        let app = v1_common_router(backend).layer(axum::middleware::from_fn_with_state(
            filter,
            authentication_middleware,
        ));

        // /openapi.json bypasses auth and reflects https + Host header + configured server
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/openapi.json")
                    .header(HOST, "worker-01.internal:9096")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers()
                .get(CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some(APPLICATION_JSON)
        );
        let doc: Value = serde_json::from_slice(&read_body_bytes(resp).await).unwrap();
        assert_eq!(doc["openapi"], "3.0.0");
        assert_eq!(
            doc["info"]["title"],
            "Apache Celeborn REST API Documentation"
        );
        assert_eq!(doc["info"]["description"], "Role: worker");
        assert_eq!(doc["servers"][0]["url"], "https://worker-01.internal:9096/");
        assert_eq!(doc["servers"][1]["url"], "https://127.0.0.1:9096/");
        assert!(doc["paths"]["/api/v1/conf"]["get"].is_object());
        assert!(doc["paths"]["/api/v1/conf/dynamic"]["get"].is_object());
        assert!(doc["paths"]["/api/v1/conf/dynamic/upsert"]["post"].is_object());
        assert!(doc["paths"]["/api/v1/conf/dynamic/delete"]["post"].is_object());
        assert!(doc["paths"]["/api/v1/container_info"]["get"].is_object());
        assert!(doc["paths"]["/api/v1/thread_dump"]["get"].is_object());
        assert!(doc["paths"]["/api/v1/loggers"]["get"].is_object());
        assert!(doc["paths"]["/api/v1/loggers"]["post"].is_object());
        assert!(doc["paths"]["/api/v1/workers"]["get"].is_object());
        assert!(doc["paths"]["/api/v1/workers/exit"]["post"].is_object());
        assert!(doc["paths"]["/api/v1/workers/unavailable_peers"]["get"].is_object());
        assert!(doc["paths"]["/api/v1/shuffles"]["get"].is_object());
        assert!(doc["paths"]["/api/v1/shuffles/partitions"]["get"].is_object());
        assert!(doc["paths"]["/api/v1/applications"]["get"].is_object());
        assert!(doc["components"]["schemas"]["UpsertDynamicConfigRequest"].is_object());
        assert!(doc["components"]["schemas"]["DeleteDynamicConfigRequest"].is_object());
        assert!(doc["components"]["securitySchemes"]["BasicAuth"].is_object());
        assert!(doc["components"]["securitySchemes"]["BearerAuth"].is_object());

        // /openapi.yaml bypasses auth and emits valid YAML text
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/openapi.yaml")
                    .header(HOST, "127.0.0.1:9096")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers()
                .get(CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some(APPLICATION_YAML)
        );
        let yaml = String::from_utf8(read_body_bytes(resp).await).unwrap();
        assert!(yaml.contains("openapi: 3.0.0"));
        assert!(yaml.contains("title: Apache Celeborn REST API Documentation"));
        assert!(yaml.contains("url: \"https://127.0.0.1:9096/\""));
        assert!(yaml.contains("/api/v1/conf:"));
        assert!(yaml.contains("/api/v1/loggers:"));
        assert!(yaml.contains("BasicAuth:"));
        assert!(yaml.contains("BearerAuth:"));
    }

    #[test]
    fn api_utils_worker_and_partition_conversions() {
        let mut disk_infos = HashMap::new();
        let mut disk = DiskInfo::new("/mnt/disk0", 1024 * 1024, 100, 100, 0);
        disk.allocate_slots("app-1", 4);
        disk_infos.insert("/mnt/disk0".to_string(), disk);

        let user_with_sub = UserIdentifier::new("t1", "alice").unwrap();
        let user_empty_sub = UserIdentifier::new("t1", "bob").unwrap();
        let mut user_rc = HashMap::new();
        user_rc.insert(
            user_with_sub.clone(),
            ResourceConsumption::new(1000, 2, 500, 1).with_sub_resource_consumptions(
                HashMap::from([(
                    "app-1".to_string(),
                    ResourceConsumption::new(1000, 2, 500, 1),
                )]),
            ),
        );
        // Should be filtered out because sub_resource_consumptions is empty
        user_rc.insert(user_empty_sub, ResourceConsumption::new(200, 1, 0, 0));

        let mut worker_info = WorkerInfo::with_details(
            "10.0.0.1", 9091, 9092, 9093, 9094, 9095, disk_infos, user_rc,
        );
        worker_info.last_heartbeat = 10_000;
        worker_info.network_location = "/rack-1".to_string();
        worker_info.next_interruption_notice = 999_999;

        let status = WorkerStatus::from_state(pb_worker_status::State::InDecommission, 12_000);
        let resp = ApiUtils::worker_info_response_at(
            &worker_info,
            Some("NettyRpcEndpointRef(celeborn://WorkerEndpoint@10.0.0.1:9091)"),
            status,
            true,
            true,
            15_500,
        );
        assert_eq!(resp.host, "10.0.0.1");
        assert_eq!(resp.internal_port, 9095);
        assert_eq!(resp.slot_used, 4);
        assert_eq!(resp.last_heartbeat_timestamp, 10_000);
        assert_eq!(resp.heartbeat_elapsed_seconds, 5);
        assert_eq!(resp.worker_state, "InDecommission");
        assert_eq!(resp.worker_state_start_time, 12_000);
        assert!(resp.is_registered);
        assert!(resp.is_shutdown);
        assert!(resp.is_decommissioning);
        assert_eq!(resp.network_location, "/rack-1");
        assert_eq!(resp.next_interruption_notice, 999_999);
        assert_eq!(resp.disk_infos.len(), 1);
        assert_eq!(resp.resource_consumptions.len(), 1);
        let alice_rc = &resp.resource_consumptions[&user_with_sub.to_string()];
        assert_eq!(alice_rc.disk_bytes_written, 1000);
        assert_eq!(
            alice_rc
                .sub_resource_consumptions
                .as_ref()
                .unwrap()
                .get("app-1")
                .unwrap()
                .hdfs_bytes_written,
            500
        );

        // to_worker_info round-trip
        let worker_id = WorkerId {
            host: "10.0.0.2".to_string(),
            rpc_port: 1,
            push_port: 2,
            fetch_port: 3,
            replicate_port: 4,
        };
        let converted = ApiUtils::to_worker_info(&worker_id);
        assert_eq!(converted.to_unique_id(), "10.0.0.2:1:2:3:4");

        // partition_location_data
        let peer = PartitionLocation::new(
            7,
            2,
            "10.0.0.2",
            9091,
            9092,
            9093,
            9094,
            PartitionMode::Replica,
        );
        let mut loc = PartitionLocation::new(
            7,
            2,
            "10.0.0.1",
            9091,
            9092,
            9093,
            9094,
            PartitionMode::Primary,
        );
        loc.set_peer(Some(peer));
        loc.storage_info = StorageInfo::with_mount_point("/mnt/ssd0", StorageType::Ssd, 0);
        loc.map_id_bitmap.insert(1);
        loc.map_id_bitmap.insert(3);
        loc.map_id_bitmap.insert(5);
        let dto = ApiUtils::partition_location_data(&loc);
        assert_eq!(dto.id_epoch, "7-2");
        assert_eq!(dto.mode, PartitionMode::Primary);
        assert_eq!(dto.storage, StorageType::Ssd);
        assert_eq!(dto.map_id_bit_map.as_deref(), Some("{1,3,5}"));
        assert!(dto.peer.as_deref().unwrap().contains("10.0.0.2"));

        let json_val = serde_json::to_value(&dto).unwrap();
        assert_eq!(json_val["idEpoch"], "7-2");
        assert_eq!(json_val["mode"], "PRIMARY");
        assert_eq!(json_val["storage"], "SSD");
        assert_eq!(json_val["mapIdBitMap"], "{1,3,5}");
    }

    #[test]
    fn worker_exit_request_default_and_serde() {
        let parsed: WorkerExitRequest = serde_json::from_str("{}").unwrap();
        assert_eq!(parsed.exit_type, WorkerExitType::None);

        let parsed_null: WorkerExitRequest = serde_json::from_str(r#"{"type":null}"#).unwrap();
        assert_eq!(parsed_null.exit_type, WorkerExitType::None);

        let parsed: WorkerExitRequest = serde_json::from_str(r#"{"type":"DECOMMISSION"}"#).unwrap();
        assert_eq!(parsed.exit_type, WorkerExitType::Decommission);
    }

    #[test]
    fn consolidated_dtos_minimal_deserialization_and_parity() {
        // Minimal WorkerData with only OpenAPI required fields deserializes cleanly.
        let minimal_worker_data: WorkerData = serde_json::from_str(
            r#"{"host":"10.0.0.1","rpcPort":1,"pushPort":2,"fetchPort":3,"replicatePort":4}"#,
        )
        .unwrap();
        assert_eq!(minimal_worker_data.host, "10.0.0.1");
        assert_eq!(minimal_worker_data.internal_port, 0);
        assert_eq!(minimal_worker_data.slot_used, 0);
        assert!(minimal_worker_data.disk_infos.is_empty());

        // Minimal WorkerInfoResponse with only OpenAPI required fields deserializes cleanly.
        let minimal_worker_info: WorkerInfoResponse = serde_json::from_str(
            r#"{"host":"10.0.0.1","rpcPort":1,"pushPort":2,"fetchPort":3,"replicatePort":4,"internalPort":5,"isRegistered":true,"isShutdown":false,"isDecommissioning":false}"#,
        )
        .unwrap();
        assert!(minimal_worker_info.is_registered);
        assert_eq!(minimal_worker_info.slot_used, 0);
        assert!(minimal_worker_info.worker_ref.is_none());

        // Minimal WorkerResourceConsumption and PartitionLocationData deserialize from "{}".
        let minimal_rc: WorkerResourceConsumption = serde_json::from_str("{}").unwrap();
        assert_eq!(minimal_rc, WorkerResourceConsumption::default());
        let minimal_loc: PartitionLocationData = serde_json::from_str("{}").unwrap();
        assert_eq!(minimal_loc.id_epoch, "");

        // Empty map_id_bitmap emits Some("{}") and large bitmaps are bounded at 0x80000.
        let empty_loc = PartitionLocation::new(
            1,
            0,
            "10.0.0.1",
            9091,
            9092,
            9093,
            9094,
            PartitionMode::Replica,
        );
        let empty_dto = ApiUtils::partition_location_data(&empty_loc);
        assert_eq!(empty_dto.map_id_bit_map.as_deref(), Some("{}"));
        let truncated = format_roaring_bitmap(0..200_000);
        assert!(truncated.ends_with(",...}"));
        assert!(truncated.len() <= MAX_BITMAP_STRING_LEN + 16);

        // Unknown worker state formats as "UNKNOWN(n)".
        assert_eq!(
            ApiUtils::worker_state_name(WorkerStatus::new(99, 0)),
            "UNKNOWN(99)"
        );

        // Verify nominal type identity across v1_common, v1_worker, and crate root re-exports.
        let _: crate::v1_worker::WorkerData = minimal_worker_data.clone();
        let _: crate::WorkerData = minimal_worker_data;
        let _: crate::v1_worker::WorkerInfoResponse = minimal_worker_info.clone();
        let _: crate::WorkerInfoResponse = minimal_worker_info;
        let _: crate::v1_worker::HandleResponse = HandleResponse::ok("ok");
        let _: crate::HandleResponse = HandleResponse::success("ok");
    }

    #[tokio::test]
    async fn extractor_rejections_return_json_api_error_responses() {
        let backend = make_backend(CelebornConf::new());
        let app = v1_common_router(backend);

        // 1. GET /api/v1/loggers?all=notabool -> 400 Bad Request with JSON {"message": ...}
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/loggers?all=notabool")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        assert!(resp
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .starts_with(APPLICATION_JSON));
        let err: ApiErrorResponse = serde_json::from_slice(&read_body_bytes(resp).await).unwrap();
        assert!(!err.message.is_empty());

        // 2. GET /api/v1/conf/dynamic with duplicate query key -> 400 Bad Request JSON
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/conf/dynamic?level=SYSTEM&level=TENANT")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        assert!(resp
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .starts_with(APPLICATION_JSON));
        let err: ApiErrorResponse = serde_json::from_slice(&read_body_bytes(resp).await).unwrap();
        assert!(!err.message.is_empty());

        // 3. POST /api/v1/conf/dynamic/upsert: malformed JSON, invalid enum, missing level, missing CT
        for (body, content_type, expected_status) in [
            ("{broken", Some(APPLICATION_JSON), StatusCode::BAD_REQUEST),
            (
                r#"{"level":"INVALID","configs":{}}"#,
                Some(APPLICATION_JSON),
                StatusCode::BAD_REQUEST,
            ),
            (
                r#"{"configs":{"a":"1"}}"#,
                Some(APPLICATION_JSON),
                StatusCode::BAD_REQUEST,
            ),
            (
                r#"{"level":"SYSTEM","configs":{"a":"1"}}"#,
                None,
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
            ),
        ] {
            let mut builder = Request::builder()
                .method(Method::POST)
                .uri("/api/v1/conf/dynamic/upsert");
            if let Some(ct) = content_type {
                builder = builder.header(CONTENT_TYPE, ct);
            }
            let resp = app
                .clone()
                .oneshot(builder.body(Body::from(body)).unwrap())
                .await
                .unwrap();
            assert_eq!(resp.status(), expected_status, "upsert body={body}");
            assert!(resp
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .starts_with(APPLICATION_JSON));
            let err: ApiErrorResponse =
                serde_json::from_slice(&read_body_bytes(resp).await).unwrap();
            assert!(!err.message.is_empty());
        }

        // 4. POST /api/v1/conf/dynamic/delete: malformed JSON, invalid enum, missing CT
        for (body, content_type, expected_status) in [
            ("{broken", Some(APPLICATION_JSON), StatusCode::BAD_REQUEST),
            (
                r#"{"level":"BOGUS","configs":["k"]}"#,
                Some(APPLICATION_JSON),
                StatusCode::BAD_REQUEST,
            ),
            (
                r#"{"level":"SYSTEM","configs":["k"]}"#,
                None,
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
            ),
        ] {
            let mut builder = Request::builder()
                .method(Method::POST)
                .uri("/api/v1/conf/dynamic/delete");
            if let Some(ct) = content_type {
                builder = builder.header(CONTENT_TYPE, ct);
            }
            let resp = app
                .clone()
                .oneshot(builder.body(Body::from(body)).unwrap())
                .await
                .unwrap();
            assert_eq!(resp.status(), expected_status, "delete body={body}");
            assert!(resp
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .starts_with(APPLICATION_JSON));
            let err: ApiErrorResponse =
                serde_json::from_slice(&read_body_bytes(resp).await).unwrap();
            assert!(!err.message.is_empty());
        }

        // 5. POST /api/v1/loggers: malformed JSON, missing required field, missing CT
        for (body, content_type, expected_status) in [
            ("{broken", Some(APPLICATION_JSON), StatusCode::BAD_REQUEST),
            (
                r#"{"name":"root"}"#,
                Some(APPLICATION_JSON),
                StatusCode::BAD_REQUEST,
            ),
            (
                r#"{"name":"root","level":"INFO"}"#,
                None,
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
            ),
        ] {
            let mut builder = Request::builder()
                .method(Method::POST)
                .uri("/api/v1/loggers");
            if let Some(ct) = content_type {
                builder = builder.header(CONTENT_TYPE, ct);
            }
            let resp = app
                .clone()
                .oneshot(builder.body(Body::from(body)).unwrap())
                .await
                .unwrap();
            assert_eq!(resp.status(), expected_status, "loggers body={body}");
            assert!(resp
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .starts_with(APPLICATION_JSON));
            let err: ApiErrorResponse =
                serde_json::from_slice(&read_body_bytes(resp).await).unwrap();
            assert!(!err.message.is_empty());
        }
    }
}
