//! Worker OpenAPI v1 JSON routes and DTOs matching `openapi/worker_rest_v1.yaml`.
//!
//! Mirrors Celeborn's worker v1 JAX-RS resources:
//! - `ApiV1WorkerResource` (`/api/v1/*`)
//! - `WorkerResource` (`GET /api/v1/workers`, `GET /api/v1/workers/unavailable_peers`,
//!   `POST /api/v1/workers/exit`)
//! - `ShuffleResource` (`GET /api/v1/shuffles`, `GET /api/v1/shuffles/partitions`)
//! - `ApplicationResource` (`GET /api/v1/applications`)
//! - `ApiUtils` worker/partition DTO converters

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use crate::proto::domain::{PartitionLocation, WorkerInfo, WorkerStatus};
use axum::extract::rejection::JsonRejection;
use axum::extract::State;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use http::StatusCode;

use crate::http::backend::WorkerHttpBackend;
use crate::http::v1_common::current_time_millis;

pub use crate::http::v1_common::{
    ApiUtils, ApplicationsResponse, HandleResponse, PartitionLocationData, PartitionLocations,
    ShufflePartitionLocations, ShufflePartitionsResponse, ShufflesResponse,
    UnAvailablePeersResponse, WorkerData, WorkerExitRequest, WorkerId, WorkerInfoResponse,
    WorkerResourceConsumption, WorkerTimestampData,
};

/// Route path for worker information (`GET /api/v1/workers`).
pub const PATH_WORKERS: &str = "/api/v1/workers";

/// Route path for unavailable peers (`GET /api/v1/workers/unavailable_peers`).
pub const PATH_WORKERS_UNAVAILABLE_PEERS: &str = "/api/v1/workers/unavailable_peers";

/// Route path for worker exit trigger (`POST /api/v1/workers/exit`).
pub const PATH_WORKERS_EXIT: &str = "/api/v1/workers/exit";

/// Route path for active shuffle keys (`GET /api/v1/shuffles`).
pub const PATH_SHUFFLES: &str = "/api/v1/shuffles";

/// Route path for living shuffle partition locations (`GET /api/v1/shuffles/partitions`).
pub const PATH_SHUFFLES_PARTITIONS: &str = "/api/v1/shuffles/partitions";

/// Route path for running application IDs (`GET /api/v1/applications`).
pub const PATH_APPLICATIONS: &str = "/api/v1/applications";

// ============================================================================
// ApiUtils-delegating DTO Converters
// ============================================================================

/// Returns the canonical `PbWorkerStatus.State` string matching Java `State.toString()`.
pub fn worker_state_name(status: WorkerStatus) -> String {
    ApiUtils::worker_state_name(status)
}

/// Converts a [`WorkerInfo`] into [`WorkerData`] mirroring `ApiUtils.workerData`.
pub fn worker_data(worker_info: &WorkerInfo) -> WorkerData {
    ApiUtils::worker_data(worker_info, None)
}

/// Converts a [`WorkerInfo`] and optional RPC endpoint string into [`WorkerData`].
pub fn worker_data_with_ref(worker_info: &WorkerInfo, worker_ref: Option<String>) -> WorkerData {
    ApiUtils::worker_data(worker_info, worker_ref.as_deref())
}

/// Converts `workerInfo.userResourceConsumption` mirroring `ApiUtils.workerResourceConsumptions`.
///
/// Users whose `sub_resource_consumptions` map is empty are filtered out, matching Celeborn.
pub fn worker_resource_consumptions(
    worker_info: &WorkerInfo,
) -> BTreeMap<String, WorkerResourceConsumption> {
    ApiUtils::worker_resource_consumptions(worker_info)
}

/// Builds a [`WorkerInfoResponse`] mirroring `ApiUtils.workerInfoResponse`.
pub fn worker_info_response(
    worker_info: &WorkerInfo,
    current_status: WorkerStatus,
    worker_ref: Option<String>,
    is_shutdown: bool,
    is_registered: bool,
) -> WorkerInfoResponse {
    ApiUtils::worker_info_response(
        worker_info,
        worker_ref.as_deref(),
        current_status,
        is_shutdown,
        is_registered,
    )
}

/// Converts a [`WorkerId`] DTO into a [`WorkerInfo`], mirroring `ApiUtils.toWorkerInfo`.
pub fn to_worker_info(worker_id: &WorkerId) -> WorkerInfo {
    ApiUtils::to_worker_info(worker_id)
}

/// Converts a [`PartitionLocation`] into [`PartitionLocationData`],
/// mirroring `ApiUtils.partitionLocationData`.
pub fn partition_location_data(location: &PartitionLocation) -> PartitionLocationData {
    ApiUtils::partition_location_data(location)
}

fn convert_partition_table(
    table: &HashMap<String, HashMap<String, PartitionLocation>>,
) -> ShufflePartitionLocations {
    table
        .iter()
        .map(|(shuffle_key, locations)| {
            let entries: PartitionLocations = locations
                .iter()
                .map(|(id, loc)| (id.clone(), partition_location_data(loc)))
                .collect();
            (shuffle_key.clone(), entries)
        })
        .collect()
}

// ============================================================================
// Axum Router & Route Handlers
// ============================================================================

/// Builds the stateful Axum sub-router for all OpenAPI v1 worker endpoints:
/// - `GET  /api/v1/workers`
/// - `GET  /api/v1/workers/unavailable_peers`
/// - `POST /api/v1/workers/exit`
/// - `GET  /api/v1/shuffles`
/// - `GET  /api/v1/shuffles/partitions`
/// - `GET  /api/v1/applications`
pub fn routes() -> Router<Arc<dyn WorkerHttpBackend>> {
    Router::new()
        .route(PATH_WORKERS, get(get_worker_info))
        .route(PATH_WORKERS_UNAVAILABLE_PEERS, get(get_unavailable_peers))
        .route(PATH_WORKERS_EXIT, post(post_worker_exit))
        .route(PATH_SHUFFLES, get(get_shuffles))
        .route(PATH_SHUFFLES_PARTITIONS, get(get_shuffle_partitions))
        .route(PATH_APPLICATIONS, get(get_applications))
}

/// Builds a ready-to-serve Axum [`Router`] backed by `backend`.
pub fn router(backend: Arc<dyn WorkerHttpBackend>) -> Router {
    routes().with_state(backend)
}

async fn get_worker_info(
    State(backend): State<Arc<dyn WorkerHttpBackend>>,
) -> Json<WorkerInfoResponse> {
    Json(ApiUtils::worker_info_response_from_backend(
        backend.as_ref(),
    ))
}

async fn get_unavailable_peers(
    State(backend): State<Arc<dyn WorkerHttpBackend>>,
) -> Json<UnAvailablePeersResponse> {
    let now_ms = current_time_millis();
    let peers = backend
        .unavailable_peers()
        .into_iter()
        .map(|peer| WorkerTimestampData {
            worker: ApiUtils::worker_data_at(&peer.worker, None, now_ms),
            timestamp: peer.last_timeout_ms,
        })
        .collect();
    Json(UnAvailablePeersResponse { peers })
}

async fn post_worker_exit(
    State(backend): State<Arc<dyn WorkerHttpBackend>>,
    payload: Result<Json<WorkerExitRequest>, JsonRejection>,
) -> Response {
    match payload {
        Ok(Json(request)) => {
            let message = backend.exit(request.exit_type.as_str());
            (StatusCode::OK, Json(HandleResponse::success(message))).into_response()
        }
        Err(rejection) => {
            let status = match &rejection {
                JsonRejection::MissingJsonContentType(_) => StatusCode::UNSUPPORTED_MEDIA_TYPE,
                _ => StatusCode::BAD_REQUEST,
            };
            (status, Json(HandleResponse::failure(rejection.body_text()))).into_response()
        }
    }
}

async fn get_shuffles(State(backend): State<Arc<dyn WorkerHttpBackend>>) -> Json<ShufflesResponse> {
    Json(ShufflesResponse {
        shuffle_ids: backend.shuffle_keys(),
    })
}

async fn get_shuffle_partitions(
    State(backend): State<Arc<dyn WorkerHttpBackend>>,
) -> Json<ShufflePartitionsResponse> {
    let info = backend.partition_location_info();
    let primary_partitions = convert_partition_table(&info.primary_locations_snapshot());
    let replica_partitions = convert_partition_table(&info.replica_locations_snapshot());
    Json(ShufflePartitionsResponse {
        primary_partitions,
        replica_partitions,
    })
}

async fn get_applications(
    State(backend): State<Arc<dyn WorkerHttpBackend>>,
) -> Json<ApplicationsResponse> {
    Json(ApplicationsResponse {
        applications: backend.application_ids(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::conf::CelebornConf;
    use crate::proto::domain::{
        DiskInfo, PartitionMode, ResourceConsumption, StorageInfo, StorageType, UserIdentifier,
    };
    use crate::proto::pb::pb_worker_status;
    use axum::body::{to_bytes, Body};
    use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
    use base64::Engine as _;
    use http::header::{AUTHORIZATION, CONTENT_TYPE};
    use http::{Method, Request};
    use serde_json::Value;
    use tower::ServiceExt;

    use crate::http::auth::{
        AuthenticationError, AuthenticationFilter, BasicPrincipal, HttpAuthenticationFactory,
        PasswdAuthenticationProvider, PasswordCredential, Principal,
    };
    use crate::http::backend::{InMemoryWorkerHttpBackend, UnavailablePeer};

    fn sample_worker_info() -> WorkerInfo {
        let mut disk1 = DiskInfo::new("/mnt/disk1", 1024 * 1024 * 1024, 100, 50, 0);
        disk1.storage_type = StorageType::Ssd;
        disk1.allocate_slots("app-1-0", 3);
        disk1.allocate_slots("app-2-1", 2);

        let mut disk2 = DiskInfo::new("/mnt/disk2", 2 * 1024 * 1024 * 1024, 200, 60, 0);
        disk2.storage_type = StorageType::Hdd;
        disk2.allocate_slots("app-1-0", 4);

        let mut disk_infos = HashMap::new();
        disk_infos.insert("/mnt/disk1".to_string(), disk1);
        disk_infos.insert("/mnt/disk2".to_string(), disk2);

        // User with active sub-resource consumptions (included in JSON response).
        let user1 = UserIdentifier::new("tenant-a", "alice").unwrap();
        let mut sub1 = HashMap::new();
        sub1.insert("app-1".to_string(), ResourceConsumption::new(1024, 4, 0, 0));
        sub1.insert(
            "app-2".to_string(),
            ResourceConsumption::new(2048, 8, 512, 1),
        );
        let rc1 = ResourceConsumption::new(3072, 12, 512, 1).with_sub_resource_consumptions(sub1);

        // User with empty sub-resource consumptions (filtered out per ApiUtils).
        let user2 = UserIdentifier::new("tenant-b", "bob").unwrap();
        let rc2 = ResourceConsumption::new(999, 1, 0, 0);

        let mut user_rc = HashMap::new();
        user_rc.insert(user1, rc1);
        user_rc.insert(user2, rc2);

        let mut info = WorkerInfo::with_details(
            "10.0.0.10",
            9091,
            9092,
            9093,
            9094,
            9095,
            disk_infos,
            user_rc,
        );
        info.network_location = "/rack-1".to_string();
        info.last_heartbeat = 1_700_000_000_000;
        info.next_interruption_notice = 1_800_000_000_000;
        info.worker_status = WorkerStatus::from_state(pb_worker_status::State::Normal, 1_699_000);
        info
    }

    async fn send_request(app: Router, req: Request<Body>) -> (StatusCode, String, Vec<u8>) {
        let resp = app.oneshot(req).await.expect("oneshot request failed");
        let status = resp.status();
        let content_type = resp
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        let body = to_bytes(resp.into_body(), usize::MAX)
            .await
            .expect("failed to read response body")
            .to_vec();
        (status, content_type, body)
    }

    #[tokio::test]
    async fn get_worker_info_matches_openapi_schema_and_api_utils() {
        let backend = Arc::new(InMemoryWorkerHttpBackend::new(
            CelebornConf::new(),
            sample_worker_info(),
        ));
        backend.set_registered(true);
        backend.set_shutdown(true);
        backend.set_worker_status(WorkerStatus::from_state(
            pb_worker_status::State::InDecommission,
            1_700_001_234_000,
        ));
        backend.set_worker_ref(Some(
            "NettyRpcEndpointRef(celeborn://Worker@10.0.0.10:9091)".into(),
        ));

        let app = router(backend);
        let req = Request::builder()
            .method(Method::GET)
            .uri(PATH_WORKERS)
            .body(Body::empty())
            .unwrap();
        let (status, content_type, body) = send_request(app, req).await;

        assert_eq!(status, StatusCode::OK);
        assert!(content_type.starts_with("application/json"));

        let json: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["host"], "10.0.0.10");
        assert_eq!(json["rpcPort"], 9091);
        assert_eq!(json["pushPort"], 9092);
        assert_eq!(json["fetchPort"], 9093);
        assert_eq!(json["replicatePort"], 9094);
        assert_eq!(json["internalPort"], 9095);
        assert_eq!(json["slotUsed"], 9);
        assert_eq!(json["lastHeartbeatTimestamp"], 1_700_000_000_000_i64);
        assert!(json["heartbeatElapsedSeconds"].is_i64());
        assert_eq!(json["workerState"], "InDecommission");
        assert_eq!(json["workerStateStartTime"], 1_700_001_234_000_i64);
        assert_eq!(json["isRegistered"], true);
        assert_eq!(json["isShutdown"], true);
        assert_eq!(json["isDecommissioning"], true);
        assert_eq!(json["nextInterruptionNotice"], 1_800_000_000_000_i64);
        assert_eq!(json["networkLocation"], "/rack-1");
        assert_eq!(
            json["workerRef"],
            "NettyRpcEndpointRef(celeborn://Worker@10.0.0.10:9091)"
        );

        let disk_infos = json["diskInfos"].as_object().unwrap();
        assert_eq!(disk_infos.len(), 2);
        assert!(disk_infos["/mnt/disk1"]
            .as_str()
            .unwrap()
            .contains("mountPoint: /mnt/disk1"));
        assert!(disk_infos["/mnt/disk2"]
            .as_str()
            .unwrap()
            .contains("mountPoint: /mnt/disk2"));

        // Only user with non-empty subResourceConsumptions should appear.
        let rcs = json["resourceConsumptions"].as_object().unwrap();
        assert_eq!(rcs.len(), 1);
        let alice = &rcs["`tenant-a`.`alice`"];
        assert_eq!(alice["diskBytesWritten"], 3072);
        assert_eq!(alice["diskFileCount"], 12);
        assert_eq!(alice["hdfsBytesWritten"], 512);
        assert_eq!(alice["hdfsFileCount"], 1);
        let subs = alice["subResourceConsumptions"].as_object().unwrap();
        assert_eq!(subs.len(), 2);
        assert_eq!(subs["app-1"]["diskBytesWritten"], 1024);
        assert!(subs["app-1"].get("subResourceConsumptions").is_none());
        assert_eq!(subs["app-2"]["hdfsBytesWritten"], 512);

        // Round-trip deserialize into typed DTO.
        let dto: WorkerInfoResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!(dto.host, "10.0.0.10");
        assert!(dto.is_decommissioning);
        assert_eq!(dto.worker_state, "InDecommission");
    }

    #[test]
    fn worker_info_response_decommissioning_and_elapsed_seconds_semantics() {
        let info = sample_worker_info();
        let status = WorkerStatus::from_state(
            pb_worker_status::State::InDecommissionThenIdle,
            1_700_000_050_000,
        );

        // Not decommissioning when is_shutdown = false.
        let resp_not_shutdown = ApiUtils::worker_info_response_with_decommissioning_at(
            &info,
            None,
            status,
            false,
            true,
            false,
            1_700_000_042_500,
        );
        assert!(!resp_not_shutdown.is_decommissioning);
        assert_eq!(resp_not_shutdown.heartbeat_elapsed_seconds, 42);
        assert_eq!(resp_not_shutdown.worker_state, "InDecommissionThenIdle");

        // Decommissioning when is_shutdown = true and state is InDecommissionThenIdle.
        let resp = worker_info_response(&info, status, None, true, true);
        assert!(resp.is_decommissioning);
        assert!(resp.worker_ref.is_none());

        // Serialized JSON omits optional workerRef when None.
        let val = serde_json::to_value(&resp).unwrap();
        assert!(val.get("workerRef").is_none());

        // All protobuf state names match Java State.toString().
        assert_eq!(
            worker_state_name(WorkerStatus::from_state(pb_worker_status::State::Normal, 0)),
            "Normal"
        );
        assert_eq!(
            worker_state_name(WorkerStatus::from_state(pb_worker_status::State::Idle, 0)),
            "Idle"
        );
        assert_eq!(
            worker_state_name(WorkerStatus::from_state(pb_worker_status::State::Exit, 0)),
            "Exit"
        );
        assert_eq!(
            worker_state_name(WorkerStatus::from_state(
                pb_worker_status::State::InDecommissionThenIdle,
                0
            )),
            "InDecommissionThenIdle"
        );
        assert_eq!(
            worker_state_name(WorkerStatus::from_state(
                pb_worker_status::State::InDecommission,
                0
            )),
            "InDecommission"
        );
        assert_eq!(
            worker_state_name(WorkerStatus::from_state(
                pb_worker_status::State::InGraceFul,
                0
            )),
            "InGraceFul"
        );
        assert_eq!(
            worker_state_name(WorkerStatus::from_state(pb_worker_status::State::InExit, 0)),
            "InExit"
        );
        assert_eq!(worker_state_name(WorkerStatus::new(99, 0)), "UNKNOWN(99)");
    }

    #[tokio::test]
    async fn get_unavailable_peers_returns_peers_with_timestamps() {
        let backend = Arc::new(InMemoryWorkerHttpBackend::new(
            CelebornConf::new(),
            sample_worker_info(),
        ));
        let mut peer1 = WorkerInfo::with_internal_port("10.0.0.11", 9091, 9092, 9093, 9094, 9095);
        peer1.last_heartbeat = 1_700_000_000_000;
        let peer2 = WorkerInfo::new("10.0.0.12", 9191, 9192, 9193, 9194);
        backend.set_unavailable_peers(vec![
            UnavailablePeer::new(peer1, 1_700_000_111_000),
            UnavailablePeer::new(peer2, 1_700_000_222_000),
        ]);

        let app = router(backend);
        let req = Request::builder()
            .method(Method::GET)
            .uri(PATH_WORKERS_UNAVAILABLE_PEERS)
            .body(Body::empty())
            .unwrap();
        let (status, content_type, body) = send_request(app, req).await;

        assert_eq!(status, StatusCode::OK);
        assert!(content_type.starts_with("application/json"));

        let parsed: UnAvailablePeersResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!(parsed.peers.len(), 2);
        assert_eq!(parsed.peers[0].worker.host, "10.0.0.11");
        assert_eq!(parsed.peers[0].worker.internal_port, 9095);
        assert_eq!(parsed.peers[0].timestamp, 1_700_000_111_000);
        assert_eq!(parsed.peers[1].worker.host, "10.0.0.12");
        assert_eq!(parsed.peers[1].worker.rpc_port, 9191);
        assert_eq!(parsed.peers[1].timestamp, 1_700_000_222_000);
    }

    #[tokio::test]
    async fn post_worker_exit_handles_all_exit_types_defaults_and_rejections() {
        let backend = Arc::new(InMemoryWorkerHttpBackend::new(
            CelebornConf::new(),
            sample_worker_info(),
        ));

        for (payload, expected_type) in [
            (r#"{"type":"DECOMMISSION"}"#, "DECOMMISSION"),
            (r#"{"type":"GRACEFUL"}"#, "GRACEFUL"),
            (r#"{"type":"IMMEDIATELY"}"#, "IMMEDIATELY"),
            (r#"{"type":"NONE"}"#, "NONE"),
            (r#"{}"#, "NONE"),
            (r#"{"type":null}"#, "NONE"),
            (r#"{"type":"GRACEFUL","ignoredExtra":123}"#, "GRACEFUL"),
        ] {
            let app = router(Arc::clone(&backend) as Arc<dyn WorkerHttpBackend>);
            let req = Request::builder()
                .method(Method::POST)
                .uri(PATH_WORKERS_EXIT)
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(payload))
                .unwrap();
            let (status, content_type, body) = send_request(app, req).await;
            assert_eq!(status, StatusCode::OK, "payload={payload}");
            assert!(content_type.starts_with("application/json"));

            let resp: HandleResponse = serde_json::from_slice(&body).unwrap();
            assert!(resp.success);
            assert!(resp
                .message
                .as_deref()
                .unwrap()
                .contains(&format!("Exit worker by {expected_type} triggered")));
        }

        assert_eq!(
            backend.recorded_exit_calls(),
            vec![
                "DECOMMISSION",
                "GRACEFUL",
                "IMMEDIATELY",
                "NONE",
                "NONE",
                "NONE",
                "GRACEFUL",
            ]
        );

        // Invalid enum value returns 400 Bad Request with HandleResponse { success: false }.
        let app = router(Arc::clone(&backend) as Arc<dyn WorkerHttpBackend>);
        let req = Request::builder()
            .method(Method::POST)
            .uri(PATH_WORKERS_EXIT)
            .header(CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"type":"INVALID_MODE"}"#))
            .unwrap();
        let (status, _, body) = send_request(app, req).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let err_resp: HandleResponse = serde_json::from_slice(&body).unwrap();
        assert!(!err_resp.success);
        assert!(err_resp.message.is_some());

        // Malformed JSON returns 400 Bad Request without panicking.
        let app = router(Arc::clone(&backend) as Arc<dyn WorkerHttpBackend>);
        let req = Request::builder()
            .method(Method::POST)
            .uri(PATH_WORKERS_EXIT)
            .header(CONTENT_TYPE, "application/json")
            .body(Body::from("{broken"))
            .unwrap();
        let (status, _, _) = send_request(app, req).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        // Missing Content-Type: application/json returns 415 Unsupported Media Type.
        let app = router(Arc::clone(&backend) as Arc<dyn WorkerHttpBackend>);
        let req = Request::builder()
            .method(Method::POST)
            .uri(PATH_WORKERS_EXIT)
            .body(Body::from(r#"{"type":"GRACEFUL"}"#))
            .unwrap();
        let (status, _, _) = send_request(app, req).await;
        assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }

    #[tokio::test]
    async fn get_shuffles_and_shuffle_partitions_match_openapi_schema() {
        let backend = Arc::new(InMemoryWorkerHttpBackend::new(
            CelebornConf::new(),
            sample_worker_info(),
        ));
        backend.set_shuffle_keys(vec!["app-1-0".to_string(), "app-2-1".to_string()]);

        let peer = PartitionLocation::new(
            0,
            1,
            "10.0.0.20",
            9091,
            9092,
            9093,
            9094,
            PartitionMode::Replica,
        );
        let mut primary = PartitionLocation::new(
            0,
            1,
            "10.0.0.10",
            9091,
            9092,
            9093,
            9094,
            PartitionMode::Primary,
        );
        primary.set_peer(Some(peer));
        primary.storage_info = StorageInfo::with_mount_point("/mnt/disk1", StorageType::Ssd, 0);
        primary.map_id_bitmap.insert(3);
        primary.map_id_bitmap.insert(1);
        primary.map_id_bitmap.insert(7);

        let mut replica = PartitionLocation::new(
            2,
            0,
            "10.0.0.10",
            9091,
            9092,
            9093,
            9094,
            PartitionMode::Replica,
        );
        replica.storage_info = StorageInfo::with_type_and_path(StorageType::S3, false, "");

        let part_info = backend.partition_location_info();
        part_info.add_primary_partitions("app-1-0", vec![primary]);
        part_info.add_replica_partitions("app-2-1", vec![replica]);

        // GET /api/v1/shuffles
        let app = router(Arc::clone(&backend) as Arc<dyn WorkerHttpBackend>);
        let req = Request::builder()
            .method(Method::GET)
            .uri(PATH_SHUFFLES)
            .body(Body::empty())
            .unwrap();
        let (status, content_type, body) = send_request(app, req).await;
        assert_eq!(status, StatusCode::OK);
        assert!(content_type.starts_with("application/json"));
        let shuffles_json: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            shuffles_json["shuffleIds"],
            serde_json::json!(["app-1-0", "app-2-1"])
        );

        // GET /api/v1/shuffles/partitions
        let app = router(backend);
        let req = Request::builder()
            .method(Method::GET)
            .uri(PATH_SHUFFLES_PARTITIONS)
            .body(Body::empty())
            .unwrap();
        let (status, content_type, body) = send_request(app, req).await;
        assert_eq!(status, StatusCode::OK);
        assert!(content_type.starts_with("application/json"));

        let json: Value = serde_json::from_slice(&body).unwrap();
        let p0 = &json["primaryPartitions"]["app-1-0"]["0-1"];
        assert_eq!(p0["idEpoch"], "0-1");
        assert_eq!(
            p0["hostAndPorts"],
            "host-rpcPort-pushPort-fetchPort-replicatePort:10.0.0.10-9091-9092-9093-9094"
        );
        assert_eq!(p0["mode"], "PRIMARY");
        assert_eq!(
            p0["peer"],
            "host-rpcPort-pushPort-fetchPort-replicatePort:10.0.0.20-9091-9092-9093-9094"
        );
        assert_eq!(p0["storage"], "SSD");
        // Verify exact OpenAPI property spelling `mapIdBitMap` and Java RoaringBitmap.toString().
        assert_eq!(p0["mapIdBitMap"], "{1,3,7}");

        let r0 = &json["replicaPartitions"]["app-2-1"]["2-0"];
        assert_eq!(r0["idEpoch"], "2-0");
        assert_eq!(r0["mode"], "REPLICA");
        assert!(r0.get("peer").is_none());
        assert_eq!(r0["storage"], "S3");
        assert_eq!(r0["mapIdBitMap"], "{}");

        // Round-trip deserialize into typed DTO.
        let parsed: ShufflePartitionsResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            parsed.primary_partitions["app-1-0"]["0-1"].mode,
            PartitionMode::Primary
        );
        assert_eq!(
            parsed.replica_partitions["app-2-1"]["2-0"].storage,
            StorageType::S3
        );
    }

    #[tokio::test]
    async fn get_applications_returns_active_application_ids() {
        let backend = Arc::new(InMemoryWorkerHttpBackend::new(
            CelebornConf::new(),
            sample_worker_info(),
        ));
        let app = router(backend);
        let req = Request::builder()
            .method(Method::GET)
            .uri(PATH_APPLICATIONS)
            .body(Body::empty())
            .unwrap();
        let (status, content_type, body) = send_request(app, req).await;

        assert_eq!(status, StatusCode::OK);
        assert!(content_type.starts_with("application/json"));

        let parsed: ApplicationsResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            parsed.applications,
            vec!["app-1".to_string(), "app-2".to_string()]
        );
    }

    #[test]
    fn to_worker_info_and_bitmap_truncation_work() {
        use crate::http::v1_common::{format_roaring_bitmap, MAX_BITMAP_STRING_LEN};
        let worker_id = WorkerId {
            host: "worker-1".to_string(),
            rpc_port: 1001,
            push_port: 1002,
            fetch_port: 1003,
            replicate_port: 1004,
        };
        let info = to_worker_info(&worker_id);
        assert_eq!(info.host, "worker-1");
        assert_eq!(info.rpc_port, 1001);
        assert_eq!(info.push_port, 1002);
        assert_eq!(info.fetch_port, 1003);
        assert_eq!(info.replicate_port, 1004);
        assert_eq!(info.internal_port, -1);

        assert_eq!(format_roaring_bitmap(std::iter::empty()), "{}");
        assert_eq!(format_roaring_bitmap([42]), "{42}");
        assert_eq!(format_roaring_bitmap([1, 2, 10]), "{1,2,10}");

        // Large bitmap is bounded and truncated with "...}" matching Java RoaringBitmap.toString().
        let truncated = format_roaring_bitmap(0..200_000);
        assert!(truncated.ends_with(",...}"));
        assert!(truncated.len() <= MAX_BITMAP_STRING_LEN + 16);
    }

    #[tokio::test]
    async fn v1_worker_routes_integrate_with_authentication_filter() {
        struct StaticPasswdProvider;
        impl PasswdAuthenticationProvider for StaticPasswdProvider {
            fn authenticate(
                &self,
                credential: &dyn PasswordCredential,
            ) -> Result<Box<dyn Principal>, AuthenticationError> {
                match (credential.username(), credential.password()) {
                    ("admin", "secret") => Ok(Box::new(BasicPrincipal::new("admin"))),
                    ("viewer", "pass") => Ok(Box::new(BasicPrincipal::new("viewer"))),
                    _ => Err(AuthenticationError::failed("bad credentials")),
                }
            }
        }

        let factory = HttpAuthenticationFactory::new();
        factory.register_password_provider(
            "test.StaticPasswdProvider",
            Arc::new(|_conf| Ok(Arc::new(StaticPasswdProvider))),
        );

        let conf = CelebornConf::new();
        conf.set("celeborn.worker.http.auth.supportedSchemes", "BASIC")
            .unwrap();
        conf.set(
            "celeborn.worker.http.auth.basic.provider",
            "test.StaticPasswdProvider",
        )
        .unwrap();
        conf.set("celeborn.worker.http.auth.administers", "admin")
            .unwrap();

        let filter = Arc::new(
            AuthenticationFilter::with_factory(conf.clone(), "worker", Arc::new(factory)).unwrap(),
        );
        let backend = Arc::new(InMemoryWorkerHttpBackend::new(conf, sample_worker_info()));
        let app = filter.layer_router(router(Arc::clone(&backend) as Arc<dyn WorkerHttpBackend>));

        // Unauthenticated GET -> 401 Unauthorized.
        let req = Request::builder()
            .method(Method::GET)
            .uri(PATH_WORKERS)
            .body(Body::empty())
            .unwrap();
        let (status, _, _) = send_request(app.clone(), req).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        // Authenticated non-admin GET -> 200 OK.
        let viewer_auth = format!("Basic {}", BASE64_STANDARD.encode("viewer:pass"));
        let req = Request::builder()
            .method(Method::GET)
            .uri(PATH_APPLICATIONS)
            .header(AUTHORIZATION, &viewer_auth)
            .body(Body::empty())
            .unwrap();
        let (status, _, _) = send_request(app.clone(), req).await;
        assert_eq!(status, StatusCode::OK);

        // Non-admin POST /api/v1/workers/exit -> 403 Forbidden.
        let req = Request::builder()
            .method(Method::POST)
            .uri(PATH_WORKERS_EXIT)
            .header(AUTHORIZATION, &viewer_auth)
            .header(CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"type":"DECOMMISSION"}"#))
            .unwrap();
        let (status, _, _) = send_request(app.clone(), req).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert!(backend.recorded_exit_calls().is_empty());

        // Admin POST /api/v1/workers/exit -> 200 OK and invokes backend.exit("DECOMMISSION").
        let admin_auth = format!("Basic {}", BASE64_STANDARD.encode("admin:secret"));
        let req = Request::builder()
            .method(Method::POST)
            .uri(PATH_WORKERS_EXIT)
            .header(AUTHORIZATION, &admin_auth)
            .header(CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"type":"DECOMMISSION"}"#))
            .unwrap();
        let (status, _, body) = send_request(app, req).await;
        assert_eq!(status, StatusCode::OK);
        let resp: HandleResponse = serde_json::from_slice(&body).unwrap();
        assert!(resp.success);
        assert_eq!(backend.recorded_exit_calls(), vec!["DECOMMISSION"]);
    }
}
