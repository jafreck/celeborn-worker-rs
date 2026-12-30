//! `PushDataHandler` for both push and replicate `TransportServer`s.
//!
//! Mirrors Apache Celeborn 0.7.0 `org.apache.celeborn.service.deploy.worker.PushDataHandler`
//! under `#![forbid(unsafe_code)]`:
//! - Handles reduce `PushData` and `PushMergedData` with opaque compressed batch storage
//!   (inspecting only the 16-byte native-endian batch header when needed), soft/hard split
//!   detection, `PbPushMergedDataSplitPartitionInfo` response encoding/unioning, late push
//!   `HARD_SPLIT` (`mapAttempts[mapId] == -1`) vs `MAP_ENDED` (`!= -1`), epoch rotation, and
//!   congestion feedback (`PUSH_DATA_SUCCESS_PRIMARY_CONGESTED` /
//!   `PUSH_DATA_SUCCESS_REPLICA_CONGESTED`).
//! - Performs live primary-to-replica replication over TCP/TLS with `unavailable_peers` tracking,
//!   fast-fail, and replica failure cause classification.
//! - Handles map-partition `PushData` and `RpcRequest` control events (`PbPushDataHandShake`,
//!   `PbRegionStart`, `PbRegionFinish`, `PbSegmentStart`, plus legacy binary `PushDataHandShake`,
//!   `RegionStart`, and `RegionFinish` fallback) with SASL cross-application isolation.

use std::collections::BTreeMap;
use std::fmt;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::common::error::{CelebornError, Result as CelebornResult};
use crate::common::utils::{ReduceBatchHeader, Utils};
use crate::metrics::sources::WorkerSource;
use crate::metrics::Source;
use crate::proto::domain::{
    DiskStatus, PartitionLocation, PartitionMode, PartitionSplitMode, PartitionType, StatusCode,
    WorkerInfo,
};
use crate::proto::pb::{
    pb_partition_location, MessageType as ProtoMessageType, PbPushDataHandShake,
    PbPushMergedDataSplitPartitionInfo, PbRegionFinish, PbRegionStart,
};
use crate::proto::{ParsedPayload, TransportMessage};
use crate::storage::congestion::CongestionController;
use crate::storage::tier_writer::{PartitionDataWriter, PartitionEvent, WorkingPartition};
use crate::transport::buffers::ManagedBuffer;
use crate::transport::client::{RpcResponseCallback, TransportClient, TransportClientFactory};
use crate::transport::protocol::{
    Message, MessageType, PushData, PushMergedData, RequestMessage, ResponseMessage, RpcFailure,
    RpcRequest, RpcResponse,
};
use crate::transport::server::BaseMessageHandler;
use bytes::{BufMut, Bytes, BytesMut};
use parking_lot::Mutex;
use tokio::sync::{oneshot, OwnedSemaphorePermit, Semaphore};
use tracing::{debug, error, info, trace, warn};

use crate::worker::state::{MapperAttempts, WorkerState};

/// Default push-data timeout fallback (ms) when neither `shuffle_push_data_timeout` nor
/// `CelebornConf` provides one.
const DEFAULT_PUSH_DATA_TIMEOUT_MS: i64 = 120_000;

/// Minimum bounded replication concurrency permit count to avoid starving burst traffic.
const MIN_REPLICATE_CONCURRENCY_PERMITS: usize = 1024;

/// Per-replicate-thread in-flight permit multiplier for bounded async replication tasks.
const REPLICATE_PERMITS_PER_THREAD: usize = 64;

#[inline]
fn system_now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

#[inline]
fn channel_id_for_client(client: &TransportClient) -> String {
    let id = Arc::as_ptr(client.handler()) as usize as u64;
    format!("{id:x}")
}

#[inline]
fn is_already_closed_io_error(err: &io::Error) -> bool {
    let msg = err.to_string();
    (err.kind() == io::ErrorKind::BrokenPipe && msg.contains("already closed"))
        || msg.contains("AlreadyClosedException")
        || msg.contains("PartitionDataWriter has already closed")
}

#[inline]
fn single_status_bytes(status: StatusCode) -> Bytes {
    Bytes::copy_from_slice(&[status.value()])
}

#[inline]
fn peer_worker_info(peer: &PartitionLocation) -> WorkerInfo {
    WorkerInfo::new(
        peer.host.clone(),
        peer.rpc_port,
        peer.push_port,
        peer.fetch_port,
        peer.replicate_port,
    )
}

// ============================================================================
// WorkingPartitionRegistry (shared via crate::worker::state)
// ============================================================================

pub use crate::worker::state::WorkingPartitionRegistry;

// ============================================================================
// Response Callbacks & Timer Guards
// ============================================================================

/// Writes a single `RpcResponse` or `RpcFailure` back on `client` for `PushData` and
/// `PushMergedData` requests (which arrive via `BaseMessageHandler::receive` rather than
/// `receive_with_callback`).
///
/// Mirrors `PushDataHandler.SimpleRpcResponseCallback`.
pub struct SimpleRpcResponseCallback {
    client: TransportClient,
    request_id: i64,
    shuffle_key: String,
    responded: AtomicBool,
}

impl SimpleRpcResponseCallback {
    /// Creates a new [`SimpleRpcResponseCallback`].
    pub fn new(client: TransportClient, request_id: i64, shuffle_key: impl Into<String>) -> Self {
        Self {
            client,
            request_id,
            shuffle_key: shuffle_key.into(),
            responded: AtomicBool::new(false),
        }
    }

    #[inline]
    pub fn shuffle_key(&self) -> &str {
        &self.shuffle_key
    }
}

impl RpcResponseCallback for SimpleRpcResponseCallback {
    fn on_success(&self, response: Bytes) {
        if self.responded.swap(true, Ordering::AcqRel) {
            return;
        }
        let msg = Message::Response(ResponseMessage::RpcResponse(RpcResponse::new(
            self.request_id,
            ManagedBuffer::from_bytes(response),
        )));
        if let Err(err) = self.client.send_message(msg) {
            warn!(
                request_id = self.request_id,
                shuffle_key = %self.shuffle_key,
                error = %err,
                "Failed to write PushData RpcResponse; closing channel"
            );
            self.client.close();
        }
    }

    fn on_failure(&self, error: CelebornError) {
        if self.responded.swap(true, Ordering::AcqRel) {
            return;
        }
        let msg = Message::Response(ResponseMessage::RpcFailure(RpcFailure::new(
            self.request_id,
            error.to_string(),
        )));
        if let Err(err) = self.client.send_message(msg) {
            warn!(
                request_id = self.request_id,
                shuffle_key = %self.shuffle_key,
                error = %err,
                "Failed to write PushData RpcFailure; closing channel"
            );
            self.client.close();
        }
    }
}

/// Wraps an [`RpcResponseCallback`] with a `WorkerSource` timer that starts on construction and
/// stops at most once when the response completes (or on drop) without allocating a `String`
/// timer key or inserting into the active-timer `DashMap`.
///
/// Mirrors `PushDataHandler.RpcResponseCallbackWithTimer`.
pub struct RpcResponseCallbackWithTimer {
    source: Arc<WorkerSource>,
    metric_name: &'static str,
    start_time: Instant,
    callback: Arc<dyn RpcResponseCallback>,
    stopped: AtomicBool,
}

impl RpcResponseCallbackWithTimer {
    /// Starts timing `metric_name` on the stack and wraps `callback`.
    pub fn new(
        source: Arc<WorkerSource>,
        metric_name: &'static str,
        callback: Arc<dyn RpcResponseCallback>,
    ) -> Self {
        Self {
            source,
            metric_name,
            start_time: Instant::now(),
            callback,
            stopped: AtomicBool::new(false),
        }
    }

    #[inline]
    fn stop_timer_once(&self) {
        if !self.stopped.swap(true, Ordering::AcqRel) {
            self.source
                .record_timer_duration(self.metric_name, self.start_time.elapsed());
        }
    }
}

impl RpcResponseCallback for RpcResponseCallbackWithTimer {
    fn on_success(&self, response: Bytes) {
        self.callback.on_success(response);
        self.stop_timer_once();
    }

    fn on_failure(&self, error: CelebornError) {
        self.callback.on_failure(error);
        self.stop_timer_once();
    }
}

impl Drop for RpcResponseCallbackWithTimer {
    fn drop(&mut self) {
        self.stop_timer_once();
    }
}

/// Aggregates per-partition `SOFT_SPLIT` / `HARD_SPLIT` statuses across primary and replica
/// workers for a `PushMergedData` batch and encodes the wire response payload
/// (`[status_byte]` or `[HARD_SPLIT|SOFT_SPLIT][TransportMessage(PbPushMergedDataSplitPartitionInfo)]`).
///
/// Mirrors `PushDataHandler.PushMergedDataCallback`.
pub struct PushMergedDataCallback {
    callback: Arc<dyn RpcResponseCallback>,
    shuffle_key: String,
    split_partition_statuses: Mutex<BTreeMap<i32, u8>>,
}

impl PushMergedDataCallback {
    /// Creates a new [`PushMergedDataCallback`].
    pub fn new(callback: Arc<dyn RpcResponseCallback>, shuffle_key: impl Into<String>) -> Self {
        Self {
            callback,
            shuffle_key: shuffle_key.into(),
            split_partition_statuses: Mutex::new(BTreeMap::new()),
        }
    }

    /// Records a split status (`SOFT_SPLIT` or `HARD_SPLIT`) for `index`.
    pub fn add_split_partition(&self, index: usize, status_code: StatusCode) {
        if let Ok(idx) = i32::try_from(index) {
            self.split_partition_statuses
                .lock()
                .insert(idx, status_code.value());
        }
    }

    /// Returns `true` if `index` is currently marked `HARD_SPLIT`.
    pub fn is_hard_split_partition(&self, index: usize) -> bool {
        let Ok(idx) = i32::try_from(index) else {
            return false;
        };
        self.split_partition_statuses
            .lock()
            .get(&idx)
            .copied()
            .is_some_and(|code| code == StatusCode::HardSplit.value())
    }

    /// Merges split partition statuses reported by the replica into this callback.
    ///
    /// `HARD_SPLIT` takes precedence over `SOFT_SPLIT` on the same partition index.
    pub fn union_replica_split_partitions(
        &self,
        replica_partition_indexes: &[i32],
        replica_status_codes: &[i32],
    ) -> CelebornResult<()> {
        if replica_partition_indexes.len() != replica_status_codes.len() {
            return Err(CelebornError::celeborn_io(
                "replicaPartitionIndexes and replicaStatusCodes must have the same size",
            ));
        }
        let mut guard = self.split_partition_statuses.lock();
        for (&index, &raw_code) in replica_partition_indexes
            .iter()
            .zip(replica_status_codes.iter())
        {
            let is_hard = guard
                .get(&index)
                .copied()
                .is_some_and(|c| c == StatusCode::HardSplit.value());
            if !is_hard {
                let code_byte = u8::try_from(raw_code).map_err(|_| {
                    CelebornError::celeborn_io(format!(
                        "Invalid replica split status code {raw_code} for partition index {index}"
                    ))
                })?;
                guard.insert(index, code_byte);
            }
        }
        Ok(())
    }

    /// Returns the sorted partition indexes that are marked `HARD_SPLIT` (not writable).
    pub fn get_hard_split_indexes(&self) -> Vec<usize> {
        let guard = self.split_partition_statuses.lock();
        guard
            .iter()
            .filter_map(|(&idx, &code)| {
                if code == StatusCode::HardSplit.value() {
                    usize::try_from(idx).ok()
                } else {
                    None
                }
            })
            .collect()
    }

    /// Finalizes the `PushMergedData` response, attaching `PbPushMergedDataSplitPartitionInfo`
    /// whenever any partition triggered `SOFT_SPLIT` or `HARD_SPLIT` (unless `status == MAP_ENDED`).
    pub fn on_success(&self, status: StatusCode) {
        let (split_indexes, status_codes, has_hard_split) = {
            let guard = self.split_partition_statuses.lock();
            if guard.is_empty() || status == StatusCode::MapEnded {
                drop(guard);
                self.callback.on_success(single_status_bytes(status));
                return;
            }
            let mut indexes = Vec::with_capacity(guard.len());
            let mut codes = Vec::with_capacity(guard.len());
            let mut hard = false;
            for (&idx, &code) in guard.iter() {
                indexes.push(idx);
                codes.push(i32::from(code));
                if code == StatusCode::HardSplit.value() {
                    hard = true;
                }
            }
            (indexes, codes, hard)
        };

        let pb_info = PbPushMergedDataSplitPartitionInfo {
            split_partition_indexes: split_indexes.clone(),
            status_codes,
        };
        let tm_bytes = TransportMessage::from_proto(
            ProtoMessageType::PushMergedDataSplitPartitionInfo,
            &pb_info,
        )
        .to_bytes();

        let mut response = BytesMut::with_capacity(1 + tm_bytes.len());
        if !has_hard_split {
            debug!(
                shuffle_key = %self.shuffle_key,
                split_partition_indexes = ?split_indexes,
                "PushMergedData has no hard split for shuffle {}",
                self.shuffle_key
            );
            response.put_u8(StatusCode::SoftSplit.value());
        } else {
            response.put_u8(StatusCode::HardSplit.value());
        }
        response.extend_from_slice(&tm_bytes);
        self.callback.on_success(response.freeze());
    }

    /// Propagates a fatal push failure to the underlying callback.
    pub fn on_failure(&self, error: CelebornError) {
        self.callback.on_failure(error);
    }
}

/// Callback wrapper for map-partition `PushData` and control RPCs (`PushDataHandShake`,
/// `RegionStart`, `RegionFinish`, `SegmentStart`) handling timer completion and failure metrics.
///
/// Mirrors `PushDataHandler.WrappedRpcResponseCallback`.
struct WrappedMapRpcCallback {
    worker_source: Arc<WorkerSource>,
    message_type: MessageType,
    location: Option<PartitionLocation>,
    timer_metric: &'static str,
    timer_key: String,
    callback: Arc<dyn RpcResponseCallback>,
    timer_stopped: AtomicBool,
}

impl WrappedMapRpcCallback {
    fn new(
        worker_source: Arc<WorkerSource>,
        message_type: MessageType,
        location: Option<PartitionLocation>,
        timer_metric: &'static str,
        timer_key: String,
        callback: Arc<dyn RpcResponseCallback>,
    ) -> Self {
        let timer_enabled = worker_source.is_metrics_enabled();
        if timer_enabled {
            worker_source.start_timer(timer_metric, &timer_key);
        }
        Self {
            worker_source,
            message_type,
            location,
            timer_metric,
            timer_key,
            callback,
            timer_stopped: AtomicBool::new(!timer_enabled),
        }
    }

    #[inline]
    fn stop_timer_once(&self) {
        if !self.timer_stopped.swap(true, Ordering::AcqRel) {
            self.worker_source
                .stop_timer(self.timer_metric, &self.timer_key);
        }
    }

    /// Completes directly on the inner callback (without map-failure counter increment) while
    /// still ensuring the started timer is cleanly stopped.
    fn finish_direct_success(&self, response: Bytes) {
        self.stop_timer_once();
        self.callback.on_success(response);
    }

    /// Fails directly on the inner callback (without map-failure counter increment) while still
    /// ensuring the started timer is cleanly stopped.
    fn finish_direct_failure(&self, error: CelebornError) {
        self.stop_timer_once();
        self.callback.on_failure(error);
    }
}

impl RpcResponseCallback for WrappedMapRpcCallback {
    fn on_success(&self, response: Bytes) {
        self.stop_timer_once();
        self.callback.on_success(response);
    }

    fn on_failure(&self, error: CelebornError) {
        self.stop_timer_once();
        if let Some(ref loc) = self.location {
            error!(
                msg_type = ?self.message_type,
                partition_location = %loc,
                error = %error,
                "[handle{:?}.onFailure] partitionLocation: {}",
                self.message_type,
                loc
            );
        }
        match self.message_type {
            MessageType::PushDataHandShake => {
                self.worker_source
                    .inc_counter(WorkerSource::PUSH_DATA_HANDSHAKE_FAIL_COUNT, 1);
                self.callback
                    .on_failure(CelebornError::celeborn_io_status_with_source(
                        StatusCode::PushDataHandshakeFailReplica,
                        error,
                    ));
            }
            MessageType::RegionStart => {
                self.worker_source
                    .inc_counter(WorkerSource::REGION_START_FAIL_COUNT, 1);
                self.callback
                    .on_failure(CelebornError::celeborn_io_status_with_source(
                        StatusCode::RegionStartFailReplica,
                        error,
                    ));
            }
            MessageType::RegionFinish => {
                self.worker_source
                    .inc_counter(WorkerSource::REGION_FINISH_FAIL_COUNT, 1);
                self.callback
                    .on_failure(CelebornError::celeborn_io_status_with_source(
                        StatusCode::RegionFinishFailReplica,
                        error,
                    ));
            }
            MessageType::SegmentStart => {
                self.worker_source
                    .inc_counter(WorkerSource::SEGMENT_START_FAIL_COUNT, 1);
                self.callback
                    .on_failure(CelebornError::celeborn_io_status_with_source(
                        StatusCode::SegmentStartFailReplica,
                        error,
                    ));
            }
            _ => {
                self.worker_source
                    .inc_counter(WorkerSource::REPLICATE_DATA_FAIL_COUNT, 1);
                if matches!(error, CelebornError::CelebornIo { .. }) {
                    self.callback.on_failure(error);
                } else {
                    self.callback
                        .on_failure(CelebornError::celeborn_io_status_with_source(
                            StatusCode::ReplicateDataFailed,
                            error,
                        ));
                }
            }
        }
    }
}

impl Drop for WrappedMapRpcCallback {
    fn drop(&mut self) {
        self.stop_timer_once();
    }
}

fn fail_replicated_push_data(
    callback: &Arc<dyn RpcResponseCallback>,
    worker_source: &WorkerSource,
    file_writer: &PartitionDataWriter,
    shuffle_key: &str,
    err: CelebornError,
) {
    error!(
        shuffle_key = %shuffle_key,
        writer = %file_writer,
        error = %err,
        "PushData replication failed for shuffle: {}, writer: {}",
        shuffle_key,
        file_writer
    );
    let mapped = classify_replica_failure(worker_source, err);
    callback.on_failure(mapped);
}

#[allow(clippy::too_many_arguments)]
fn finish_replicated_push_data(
    callback: &Arc<dyn RpcResponseCallback>,
    worker_source: &WorkerSource,
    file_writer: &PartitionDataWriter,
    congestion_controller: Option<&CongestionController>,
    shuffle_key: &str,
    soft_split: bool,
    local_res: CelebornResult<StatusCode>,
    replica_res: CelebornResult<Bytes>,
) {
    match replica_res {
        Ok(response) => match local_res {
            Ok(status) => {
                if status != StatusCode::Success {
                    callback.on_success(single_status_bytes(status));
                } else if !response.is_empty() {
                    callback.on_success(response);
                } else if soft_split {
                    callback.on_success(single_status_bytes(StatusCode::SoftSplit));
                } else if is_writer_user_congested(congestion_controller, file_writer) {
                    callback.on_success(single_status_bytes(
                        StatusCode::PushDataSuccessPrimaryCongested,
                    ));
                } else {
                    callback.on_success(Bytes::new());
                }
            }
            Err(local_err) => callback.on_failure(local_err),
        },
        Err(err) => {
            fail_replicated_push_data(callback, worker_source, file_writer, shuffle_key, err)
        }
    }
}

fn fail_replicated_push_merged_data(
    merged_cb: &PushMergedDataCallback,
    worker_source: &WorkerSource,
    shuffle_key: &str,
    err: CelebornError,
) {
    error!(
        shuffle_key = %shuffle_key,
        error = %err,
        "PushMergedData replicate failed for shuffle: {}",
        shuffle_key
    );
    let mapped = classify_replica_failure(worker_source, err);
    merged_cb.on_failure(mapped);
}

#[allow(clippy::too_many_arguments)]
fn finish_replicated_push_merged_data(
    merged_cb: &PushMergedDataCallback,
    worker_source: &WorkerSource,
    first_writer: Option<&PartitionDataWriter>,
    congestion_controller: Option<&CongestionController>,
    shuffle_key: &str,
    map_id: i32,
    attempt_id: i32,
    total_partitions: usize,
    local_res: CelebornResult<Vec<StatusCode>>,
    replica_res: CelebornResult<Bytes>,
) {
    match replica_res {
        Ok(response) => match local_res {
            Ok(local_result) => {
                for (idx, &code) in local_result.iter().enumerate() {
                    if code == StatusCode::HardSplit {
                        merged_cb.add_split_partition(idx, StatusCode::HardSplit);
                    }
                }

                let (replica_reason, remainder) = if !response.is_empty() {
                    (response[0], response.slice(1..))
                } else {
                    (StatusCode::Success.value(), Bytes::new())
                };

                if replica_reason == StatusCode::HardSplit.value()
                    || replica_reason == StatusCode::SoftSplit.value()
                {
                    if !remainder.is_empty() {
                        match decode_replica_split_partition_info(remainder) {
                            Ok(pb_info) => {
                                if let Err(err) = merged_cb.union_replica_split_partitions(
                                    &pb_info.split_partition_indexes,
                                    &pb_info.status_codes,
                                ) {
                                    merged_cb.on_failure(err);
                                    return;
                                }
                            }
                            Err(err) => {
                                merged_cb.on_failure(err);
                                return;
                            }
                        }
                    } else {
                        // Rolling-upgrade compatibility with pre-CELEBORN-1721 replicas.
                        warn!(
                            shuffle_key = %shuffle_key,
                            map_id,
                            attempt_id,
                            "The response status from the replica (shuffle {} map {} attempt {}) is HARD_SPLIT, but no PbPushMergedDataSplitPartitionInfo is present.",
                            shuffle_key,
                            map_id,
                            attempt_id
                        );
                        for idx in 0..total_partitions {
                            merged_cb.add_split_partition(idx, StatusCode::HardSplit);
                        }
                    }
                    merged_cb.on_success(StatusCode::HardSplit);
                    return;
                }

                let primary_congested = first_writer
                    .is_some_and(|fw| is_writer_user_congested(congestion_controller, fw));
                if primary_congested {
                    merged_cb.on_success(StatusCode::PushDataSuccessPrimaryCongested);
                } else if replica_reason == StatusCode::PushDataSuccessReplicaCongested.value() {
                    merged_cb.on_success(StatusCode::PushDataSuccessReplicaCongested);
                } else {
                    merged_cb.on_success(StatusCode::Success);
                }
            }
            Err(local_err) => merged_cb.on_failure(local_err),
        },
        Err(err) => fail_replicated_push_merged_data(merged_cb, worker_source, shuffle_key, err),
    }
}

struct ReplicatePushJoinState {
    local_result: Option<CelebornResult<StatusCode>>,
    replica_result: Option<CelebornResult<Bytes>>,
    completed: bool,
}

/// Lightweight callback joining local primary write completion with non-blocking replica
/// `TransportClient::try_push_data` completion without spawning a per-packet Tokio task.
struct ReplicatePushDataJoin {
    callback: Arc<dyn RpcResponseCallback>,
    worker_source: Arc<WorkerSource>,
    file_writer: Arc<PartitionDataWriter>,
    congestion_controller: Option<Arc<CongestionController>>,
    shuffle_key: String,
    soft_split: bool,
    _permit: OwnedSemaphorePermit,
    state: Mutex<ReplicatePushJoinState>,
}

impl ReplicatePushDataJoin {
    fn new(
        callback: Arc<dyn RpcResponseCallback>,
        worker_source: Arc<WorkerSource>,
        file_writer: Arc<PartitionDataWriter>,
        congestion_controller: Option<Arc<CongestionController>>,
        shuffle_key: String,
        soft_split: bool,
        permit: OwnedSemaphorePermit,
    ) -> Self {
        Self {
            callback,
            worker_source,
            file_writer,
            congestion_controller,
            shuffle_key,
            soft_split,
            _permit: permit,
            state: Mutex::new(ReplicatePushJoinState {
                local_result: None,
                replica_result: None,
                completed: false,
            }),
        }
    }

    fn complete_local(&self, local_result: CelebornResult<StatusCode>) {
        let ready = {
            let mut guard = self.state.lock();
            if guard.completed {
                return;
            }
            guard.local_result = Some(local_result);
            if guard.replica_result.is_some() {
                guard.completed = true;
                Some((
                    guard.local_result.take().expect("just set"),
                    guard.replica_result.take().expect("checked is_some"),
                ))
            } else {
                None
            }
        };
        if let Some((local_res, replica_res)) = ready {
            finish_replicated_push_data(
                &self.callback,
                &self.worker_source,
                &self.file_writer,
                self.congestion_controller.as_deref(),
                &self.shuffle_key,
                self.soft_split,
                local_res,
                replica_res,
            );
        }
    }
}

impl RpcResponseCallback for ReplicatePushDataJoin {
    fn on_success(&self, response: Bytes) {
        let ready = {
            let mut guard = self.state.lock();
            if guard.completed {
                return;
            }
            guard.replica_result = Some(Ok(response));
            if guard.local_result.is_some() {
                guard.completed = true;
                Some((
                    guard.local_result.take().expect("checked is_some"),
                    guard.replica_result.take().expect("just set"),
                ))
            } else {
                None
            }
        };
        if let Some((local_res, replica_res)) = ready {
            finish_replicated_push_data(
                &self.callback,
                &self.worker_source,
                &self.file_writer,
                self.congestion_controller.as_deref(),
                &self.shuffle_key,
                self.soft_split,
                local_res,
                replica_res,
            );
        }
    }

    fn on_failure(&self, error: CelebornError) {
        let should_fail = {
            let mut guard = self.state.lock();
            if guard.completed {
                false
            } else {
                guard.completed = true;
                true
            }
        };
        if should_fail {
            fail_replicated_push_data(
                &self.callback,
                &self.worker_source,
                &self.file_writer,
                &self.shuffle_key,
                error,
            );
        }
    }
}

struct ReplicatePushMergedJoinState {
    local_result: Option<CelebornResult<Vec<StatusCode>>>,
    replica_result: Option<CelebornResult<Bytes>>,
    completed: bool,
}

/// Lightweight callback joining local `PushMergedData` write completion with non-blocking
/// replica `TransportClient::try_push_merged_data` completion without spawning a Tokio task.
struct ReplicatePushMergedDataJoin {
    merged_cb: Arc<PushMergedDataCallback>,
    worker_source: Arc<WorkerSource>,
    first_writer: Option<Arc<PartitionDataWriter>>,
    congestion_controller: Option<Arc<CongestionController>>,
    shuffle_key: String,
    map_id: i32,
    attempt_id: i32,
    total_partitions: usize,
    _permit: OwnedSemaphorePermit,
    state: Mutex<ReplicatePushMergedJoinState>,
}

impl ReplicatePushMergedDataJoin {
    #[allow(clippy::too_many_arguments)]
    fn new(
        merged_cb: Arc<PushMergedDataCallback>,
        worker_source: Arc<WorkerSource>,
        first_writer: Option<Arc<PartitionDataWriter>>,
        congestion_controller: Option<Arc<CongestionController>>,
        shuffle_key: String,
        map_id: i32,
        attempt_id: i32,
        total_partitions: usize,
        permit: OwnedSemaphorePermit,
    ) -> Self {
        Self {
            merged_cb,
            worker_source,
            first_writer,
            congestion_controller,
            shuffle_key,
            map_id,
            attempt_id,
            total_partitions,
            _permit: permit,
            state: Mutex::new(ReplicatePushMergedJoinState {
                local_result: None,
                replica_result: None,
                completed: false,
            }),
        }
    }

    fn complete_local(&self, local_result: CelebornResult<Vec<StatusCode>>) {
        let ready = {
            let mut guard = self.state.lock();
            if guard.completed {
                return;
            }
            guard.local_result = Some(local_result);
            if guard.replica_result.is_some() {
                guard.completed = true;
                Some((
                    guard.local_result.take().expect("just set"),
                    guard.replica_result.take().expect("checked is_some"),
                ))
            } else {
                None
            }
        };
        if let Some((local_res, replica_res)) = ready {
            finish_replicated_push_merged_data(
                &self.merged_cb,
                &self.worker_source,
                self.first_writer.as_deref(),
                self.congestion_controller.as_deref(),
                &self.shuffle_key,
                self.map_id,
                self.attempt_id,
                self.total_partitions,
                local_res,
                replica_res,
            );
        }
    }
}

impl RpcResponseCallback for ReplicatePushMergedDataJoin {
    fn on_success(&self, response: Bytes) {
        let ready = {
            let mut guard = self.state.lock();
            if guard.completed {
                return;
            }
            guard.replica_result = Some(Ok(response));
            if guard.local_result.is_some() {
                guard.completed = true;
                Some((
                    guard.local_result.take().expect("checked is_some"),
                    guard.replica_result.take().expect("just set"),
                ))
            } else {
                None
            }
        };
        if let Some((local_res, replica_res)) = ready {
            finish_replicated_push_merged_data(
                &self.merged_cb,
                &self.worker_source,
                self.first_writer.as_deref(),
                self.congestion_controller.as_deref(),
                &self.shuffle_key,
                self.map_id,
                self.attempt_id,
                self.total_partitions,
                local_res,
                replica_res,
            );
        }
    }

    fn on_failure(&self, error: CelebornError) {
        let should_fail = {
            let mut guard = self.state.lock();
            if guard.completed {
                false
            } else {
                guard.completed = true;
                true
            }
        };
        if should_fail {
            fail_replicated_push_merged_data(
                &self.merged_cb,
                &self.worker_source,
                &self.shuffle_key,
                error,
            );
        }
    }
}

// ============================================================================
// Decoded Map-Partition RPC Request
// ============================================================================

struct DecodedMapRpcRequest {
    event: PartitionEvent,
    message_type: MessageType,
    mode: PartitionMode,
    shuffle_key: String,
    partition_unique_id: String,
    check_split: bool,
}

fn pb_mode_to_partition_mode(mode: i32) -> PartitionMode {
    if mode == pb_partition_location::Mode::Primary as i32 {
        PartitionMode::Primary
    } else {
        PartitionMode::Replica
    }
}

fn decode_map_partition_rpc_request(
    rpc_request: &RpcRequest,
) -> CelebornResult<DecodedMapRpcRequest> {
    let raw = rpc_request.body().to_bytes().map_err(CelebornError::Io)?;

    // First attempt modern TransportMessage + protobuf decoding.
    if let Ok(tm) = TransportMessage::from_bytes(raw.clone()) {
        if let Ok(parsed) = tm.get_parsed_payload() {
            match parsed {
                ParsedPayload::PushDataHandShake(pb) => {
                    let mode = pb_mode_to_partition_mode(pb.mode);
                    let shuffle_key = pb.shuffle_key.clone();
                    let partition_unique_id = pb.partition_unique_id.clone();
                    return Ok(DecodedMapRpcRequest {
                        event: PartitionEvent::PushDataHandShake(pb),
                        message_type: MessageType::PushDataHandShake,
                        mode,
                        shuffle_key,
                        partition_unique_id,
                        check_split: true,
                    });
                }
                ParsedPayload::RegionStart(pb) => {
                    let mode = pb_mode_to_partition_mode(pb.mode);
                    let shuffle_key = pb.shuffle_key.clone();
                    let partition_unique_id = pb.partition_unique_id.clone();
                    return Ok(DecodedMapRpcRequest {
                        event: PartitionEvent::RegionStart(pb),
                        message_type: MessageType::RegionStart,
                        mode,
                        shuffle_key,
                        partition_unique_id,
                        check_split: true,
                    });
                }
                ParsedPayload::RegionFinish(pb) => {
                    let mode = pb_mode_to_partition_mode(pb.mode);
                    let shuffle_key = pb.shuffle_key.clone();
                    let partition_unique_id = pb.partition_unique_id.clone();
                    return Ok(DecodedMapRpcRequest {
                        event: PartitionEvent::RegionFinish(pb),
                        message_type: MessageType::RegionFinish,
                        mode,
                        shuffle_key,
                        partition_unique_id,
                        check_split: false,
                    });
                }
                ParsedPayload::SegmentStart(pb) => {
                    let mode = pb_mode_to_partition_mode(pb.mode);
                    let shuffle_key = pb.shuffle_key.clone();
                    let partition_unique_id = pb.partition_unique_id.clone();
                    return Ok(DecodedMapRpcRequest {
                        event: PartitionEvent::SegmentStart(pb),
                        message_type: MessageType::SegmentStart,
                        mode,
                        shuffle_key,
                        partition_unique_id,
                        check_split: false,
                    });
                }
                other => {
                    return Err(CelebornError::celeborn_io(format!(
                        "Unsupported map partition RPC payload type: {:?}",
                        other.message_type()
                    )));
                }
            }
        }
    }

    // Fallback to legacy binary Message.decode(ByteBuffer) frames.
    let legacy = Message::decode_from_byte_buffer(raw).map_err(|err| {
        CelebornError::celeborn_io(format!("Failed to decode map partition RPC request: {err}"))
    })?;
    match legacy {
        Message::Request(RequestMessage::PushDataHandShake(p)) => {
            let mode = PartitionMode::from_u8_lossy(p.mode);
            let pb = PbPushDataHandShake {
                mode: i32::from(p.mode),
                shuffle_key: p.shuffle_key.clone(),
                partition_unique_id: p.partition_unique_id.clone(),
                attempt_id: p.attempt_id,
                num_partitions: p.num_partitions,
                buffer_size: p.buffer_size,
            };
            Ok(DecodedMapRpcRequest {
                event: PartitionEvent::PushDataHandShake(pb),
                message_type: MessageType::PushDataHandShake,
                mode,
                shuffle_key: p.shuffle_key,
                partition_unique_id: p.partition_unique_id,
                check_split: true,
            })
        }
        Message::Request(RequestMessage::RegionStart(rs)) => {
            let mode = PartitionMode::from_u8_lossy(rs.mode);
            let pb = PbRegionStart {
                mode: i32::from(rs.mode),
                shuffle_key: rs.shuffle_key.clone(),
                partition_unique_id: rs.partition_unique_id.clone(),
                attempt_id: rs.attempt_id,
                current_region_index: rs.current_region_index,
                is_broadcast: rs.is_broadcast,
            };
            Ok(DecodedMapRpcRequest {
                event: PartitionEvent::RegionStart(pb),
                message_type: MessageType::RegionStart,
                mode,
                shuffle_key: rs.shuffle_key,
                partition_unique_id: rs.partition_unique_id,
                check_split: true,
            })
        }
        Message::Request(RequestMessage::RegionFinish(rf)) => {
            let mode = PartitionMode::from_u8_lossy(rf.mode);
            let pb = PbRegionFinish {
                mode: i32::from(rf.mode),
                shuffle_key: rf.shuffle_key.clone(),
                partition_unique_id: rf.partition_unique_id.clone(),
                attempt_id: rf.attempt_id,
            };
            Ok(DecodedMapRpcRequest {
                event: PartitionEvent::RegionFinish(pb),
                message_type: MessageType::RegionFinish,
                mode,
                shuffle_key: rf.shuffle_key,
                partition_unique_id: rf.partition_unique_id,
                check_split: false,
            })
        }
        other => Err(CelebornError::celeborn_io(format!(
            "Unsupported legacy map partition RPC message: {:?}",
            other.msg_type()
        ))),
    }
}

// ============================================================================
// PushDataHandler
// ============================================================================

/// Server-side handler registered on both the Worker `push` and `replicate` `TransportServer`s.
///
/// Mirrors Apache Celeborn 0.7.0 `org.apache.celeborn.service.deploy.worker.PushDataHandler`.
pub struct PushDataHandler {
    state: Arc<WorkerState>,
    working_partitions: Arc<WorkingPartitionRegistry>,
    fallback_worker_source: Arc<WorkerSource>,

    partition_split_minimum_size: i64,
    partition_split_maximum_size: i64,
    worker_partition_split_enabled: bool,
    worker_replicate_random_connection_enabled: bool,
    default_push_data_timeout_ms: i64,

    test_push_primary_data_timeout: bool,
    test_push_replica_data_timeout: bool,
    push_primary_data_timeout_tested: AtomicBool,
    push_replica_data_timeout_tested: AtomicBool,
    push_primary_merge_data_timeout_tested: AtomicBool,
    push_replica_merge_data_timeout_tested: AtomicBool,

    replicate_semaphore: Arc<Semaphore>,
    runtime_handle: Option<tokio::runtime::Handle>,
    clock: Arc<dyn Fn() -> i64 + Send + Sync>,
}

impl fmt::Debug for PushDataHandler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PushDataHandler")
            .field(
                "worker_partition_split_enabled",
                &self.worker_partition_split_enabled,
            )
            .field(
                "partition_split_minimum_size",
                &self.partition_split_minimum_size,
            )
            .field(
                "partition_split_maximum_size",
                &self.partition_split_maximum_size,
            )
            .field(
                "worker_replicate_random_connection_enabled",
                &self.worker_replicate_random_connection_enabled,
            )
            .field(
                "default_push_data_timeout_ms",
                &self.default_push_data_timeout_ms,
            )
            .finish()
    }
}

impl PushDataHandler {
    /// Creates a new [`PushDataHandler`] bound to shared `state` and `working_partitions`.
    pub fn new(state: Arc<WorkerState>, working_partitions: Arc<WorkingPartitionRegistry>) -> Self {
        let conf = state.conf();
        let partition_split_minimum_size =
            conf.partition_split_minimum_size().unwrap_or(1024 * 1024);
        let partition_split_maximum_size = conf.partition_split_maximum_size().unwrap_or(i64::MAX);
        let worker_partition_split_enabled = conf.worker_partition_split_enabled().unwrap_or(true);
        let worker_replicate_random_connection_enabled = conf
            .worker_replicate_random_connection_enabled()
            .unwrap_or(true);
        let default_push_data_timeout_ms = conf
            .push_data_timeout_ms()
            .unwrap_or(DEFAULT_PUSH_DATA_TIMEOUT_MS)
            .max(0);
        let test_push_primary_data_timeout = conf.test_push_primary_data_timeout().unwrap_or(false);
        let test_push_replica_data_timeout = conf.test_push_replica_data_timeout().unwrap_or(false);
        let replicate_threads = conf.worker_replicate_threads().unwrap_or(64).max(1) as usize;
        let max_permits = replicate_threads
            .saturating_mul(REPLICATE_PERMITS_PER_THREAD)
            .max(MIN_REPLICATE_CONCURRENCY_PERMITS);

        let fallback_worker_source = state
            .worker_source()
            .unwrap_or_else(|| Arc::new(WorkerSource::new(conf)));

        Self {
            state,
            working_partitions,
            fallback_worker_source,
            partition_split_minimum_size,
            partition_split_maximum_size,
            worker_partition_split_enabled,
            worker_replicate_random_connection_enabled,
            default_push_data_timeout_ms,
            test_push_primary_data_timeout,
            test_push_replica_data_timeout,
            push_primary_data_timeout_tested: AtomicBool::new(false),
            push_replica_data_timeout_tested: AtomicBool::new(false),
            push_primary_merge_data_timeout_tested: AtomicBool::new(false),
            push_replica_merge_data_timeout_tested: AtomicBool::new(false),
            replicate_semaphore: Arc::new(Semaphore::new(max_permits)),
            runtime_handle: None,
            clock: Arc::new(system_now_ms),
        }
    }

    /// Creates a [`PushDataHandler`] with a new [`WorkingPartitionRegistry`] synchronized with
    /// `state.partition_location_info()`.
    pub fn from_state(state: Arc<WorkerState>) -> Self {
        let registry = Arc::new(WorkingPartitionRegistry::synced(Arc::clone(
            state.partition_location_info(),
        )));
        Self::new(state, registry)
    }

    /// Attaches an explicit Tokio [`tokio::runtime::Handle`] for spawning async replication tasks.
    pub fn with_runtime_handle(mut self, handle: tokio::runtime::Handle) -> Self {
        self.runtime_handle = Some(handle);
        self
    }

    /// Attaches a custom epoch-millis clock (useful for deterministic unavailable-peer tests).
    pub fn with_clock(mut self, clock: Arc<dyn Fn() -> i64 + Send + Sync>) -> Self {
        self.clock = clock;
        self
    }

    /// Returns the shared [`WorkerState`].
    #[inline]
    pub fn state(&self) -> &Arc<WorkerState> {
        &self.state
    }

    /// Returns the active [`WorkingPartitionRegistry`].
    #[inline]
    pub fn working_partitions(&self) -> &Arc<WorkingPartitionRegistry> {
        &self.working_partitions
    }

    /// Returns the active [`WorkerSource`].
    #[inline]
    pub fn worker_source(&self) -> Arc<WorkerSource> {
        self.state
            .worker_source()
            .unwrap_or_else(|| Arc::clone(&self.fallback_worker_source))
    }

    #[inline]
    fn active_congestion_controller(&self) -> Option<Arc<CongestionController>> {
        self.state
            .congestion_controller()
            .or_else(CongestionController::instance)
    }

    #[inline]
    fn resolve_runtime_handle(&self) -> Option<tokio::runtime::Handle> {
        self.runtime_handle
            .clone()
            .or_else(|| tokio::runtime::Handle::try_current().ok())
    }

    #[inline]
    fn push_timeout_duration(&self, shuffle_key: &str) -> Duration {
        let timeout_ms = self
            .state
            .push_data_timeout_ms(shuffle_key, self.default_push_data_timeout_ms);
        Duration::from_millis(timeout_ms.max(0) as u64)
    }

    #[inline]
    fn get_working_partition(
        &self,
        is_primary: bool,
        shuffle_key: &str,
        unique_id: &str,
    ) -> Option<WorkingPartition> {
        if is_primary {
            self.working_partitions.get_primary(shuffle_key, unique_id)
        } else {
            self.working_partitions.get_replica(shuffle_key, unique_id)
        }
    }

    #[inline]
    fn get_working_partitions(
        &self,
        is_primary: bool,
        shuffle_key: &str,
        unique_ids: &[String],
    ) -> Vec<(String, Option<WorkingPartition>)> {
        if is_primary {
            self.working_partitions
                .get_primaries(shuffle_key, unique_ids)
        } else {
            self.working_partitions
                .get_replicas(shuffle_key, unique_ids)
        }
    }

    fn check_auth_for_shuffle_key(
        &self,
        client: &TransportClient,
        shuffle_key: &str,
    ) -> CelebornResult<()> {
        let (app_id, _) = Utils::split_shuffle_key(shuffle_key)?;
        self.check_auth(client, app_id)
    }

    /// Evaluates whether the local disk backing `file_writer` is full (`HIGH_DISK_USAGE` or
    /// `actual_usable_space <= 0`).
    fn check_disk_full(&self, file_writer: &PartitionDataWriter) -> bool {
        let Some(flusher) = file_writer.get_flusher() else {
            return false;
        };
        // Only local disk flushers report disk-full split pressure.
        if flusher.get_flush_time_metric() != WorkerSource::FLUSH_LOCAL_DATA_TIME {
            return false;
        }
        let mount_point = flusher.mount_point();

        let worker_info_full = self.state.with_worker_info(|wi| {
            wi.disk_infos.get(mount_point).is_some_and(|disk| {
                disk.status == DiskStatus::HighDiskUsage || disk.actual_usable_space <= 0
            })
        });
        if worker_info_full {
            return true;
        }

        if let Some(sm) = self.state.storage_manager() {
            if let Some(shared) = sm.disk_infos().get(mount_point) {
                let disk = shared.read();
                if disk.status == DiskStatus::HighDiskUsage || disk.actual_usable_space <= 0 {
                    return true;
                }
            }
        }
        false
    }

    /// Checks whether `file_writer` should trigger `HARD_SPLIT`, `SOFT_SPLIT`, or `NO_SPLIT`,
    /// mirroring `PushDataHandler.checkDiskFullAndSplit`.
    pub fn check_disk_full_and_split(
        &self,
        file_writer: &PartitionDataWriter,
        is_primary: bool,
    ) -> StatusCode {
        if file_writer.need_hard_split_for_memory_shuffle_storage() {
            let mem_len = file_writer
                .get_memory_file_info()
                .map(|m| m.file_length())
                .unwrap_or(0);
            info!(
                file_length = mem_len,
                "Do hardSplit for memory shuffle file fileLength:{mem_len}"
            );
            return StatusCode::HardSplit;
        }

        let disk_full = self.check_disk_full(file_writer);
        if let Some(current_info) = file_writer.get_current_file_info() {
            trace!(
                disk_full,
                partition_split_minimum_size = self.partition_split_minimum_size,
                split_threshold = file_writer.get_split_threshold(),
                file_length = current_info.file_length(),
                file_name = %current_info.file_path(),
                "CheckDiskFullAndSplit"
            );
        }

        if self.worker_partition_split_enabled {
            if let Some(disk_file_info) = file_writer.get_disk_file_info() {
                let file_length = disk_file_info.file_length();
                let split_status = if disk_full && file_length > self.partition_split_minimum_size {
                    StatusCode::HardSplit
                } else if is_primary && file_length > file_writer.get_split_threshold() {
                    if file_writer.get_split_mode() == PartitionSplitMode::Soft
                        && file_length < self.partition_split_maximum_size
                    {
                        StatusCode::SoftSplit
                    } else {
                        StatusCode::HardSplit
                    }
                } else {
                    StatusCode::NoSplit
                };
                if split_status == StatusCode::HardSplit {
                    info!(
                        disk_full,
                        partition_split_minimum_size = self.partition_split_minimum_size,
                        split_threshold = file_writer.get_split_threshold(),
                        file_length,
                        file_name = %disk_file_info.file_path(),
                        "CheckDiskFullAndSplit hardSplit"
                    );
                }
                return split_status;
            }
        }
        StatusCode::NoSplit
    }

    /// Handles a reduce-partition [`PushData`] frame on either the primary (`push`) or replica
    /// (`replicate`) server.
    pub fn handle_push_data(&self, push_data: PushData, callback: Arc<dyn RpcResponseCallback>) {
        let shuffle_key = push_data.shuffle_key;
        let partition_unique_id = push_data.partition_unique_id;
        let mode = PartitionMode::from_u8_lossy(push_data.mode);
        let is_primary = mode == PartitionMode::Primary;

        // Test timeout injection hooks matching PushDataHandler.scala.
        if is_primary
            && self.test_push_primary_data_timeout
            && !self
                .push_primary_data_timeout_tested
                .swap(true, Ordering::AcqRel)
        {
            return;
        }
        if !is_primary
            && self.test_push_replica_data_timeout
            && !self
                .push_replica_data_timeout_tested
                .swap(true, Ordering::AcqRel)
        {
            return;
        }

        let worker_source = self.worker_source();
        let callback_with_timer: Arc<dyn RpcResponseCallback> =
            if worker_source.should_sample_timer() {
                let timer_metric = if is_primary {
                    WorkerSource::PRIMARY_PUSH_DATA_TIME
                } else {
                    WorkerSource::REPLICA_PUSH_DATA_TIME
                };
                Arc::new(RpcResponseCallbackWithTimer::new(
                    Arc::clone(&worker_source),
                    timer_metric,
                    callback,
                ))
            } else {
                callback
            };

        let body = match push_data.body.to_bytes() {
            Ok(bytes) => bytes,
            Err(err) => {
                callback_with_timer.on_failure(CelebornError::Io(err));
                return;
            }
        };

        let working_partition =
            self.get_working_partition(is_primary, &shuffle_key, &partition_unique_id);
        let do_replicate = is_primary && working_partition.as_ref().is_some_and(|wp| wp.has_peer());
        let mut soft_split = false;

        let Some(working_partition) = working_partition else {
            let (map_id, attempt_id) = match ReduceBatchHeader::decode_map_attempt(&body) {
                Ok(pair) => pair,
                Err(err) => {
                    callback_with_timer.on_failure(err);
                    return;
                }
            };
            self.handle_missing_push_data_location(
                &shuffle_key,
                &partition_unique_id,
                map_id,
                attempt_id,
                &worker_source,
                &callback_with_timer,
            );
            return;
        };

        // During worker shutdown, return HARD_SPLIT so clients revive and retry on healthy workers.
        if self.state.is_shutdown() {
            info!(
                shuffle_key = %shuffle_key,
                "Push data return HARD_SPLIT for shuffle {shuffle_key} since worker shutdown."
            );
            callback_with_timer.on_success(single_status_bytes(StatusCode::HardSplit));
            return;
        }

        let file_writer = Arc::clone(working_partition.get_file_writer());
        if let Some(exception) = file_writer.get_exception() {
            let cause = if is_primary {
                StatusCode::PushDataWriteFailPrimary
            } else {
                StatusCode::PushDataWriteFailReplica
            };
            error!(
                cause = cause.name(),
                writer = %file_writer,
                error = %exception,
                "While handling PushData, throw {}, fileWriter {} has exception.",
                cause.name(),
                file_writer
            );
            worker_source.inc_counter(WorkerSource::WRITE_DATA_FAIL_COUNT, 1);
            callback_with_timer.on_failure(CelebornError::celeborn_io_status(cause));
            return;
        }

        let split_status = self.check_disk_full_and_split(&file_writer, is_primary);
        if split_status == StatusCode::HardSplit {
            worker_source.inc_counter(WorkerSource::WRITE_DATA_HARD_SPLIT_COUNT, 1);
            callback_with_timer.on_success(single_status_bytes(StatusCode::HardSplit));
            return;
        } else if split_status == StatusCode::SoftSplit {
            soft_split = true;
        }

        file_writer.increment_pending_writes();

        if file_writer.is_closed() {
            let (path, len) = file_writer
                .get_current_file_info()
                .map(|fi| (fi.file_path().to_string(), fi.file_length()))
                .unwrap_or_default();
            warn!(
                file_path = %path,
                file_length = len,
                "[handlePushData] FileWriter is already closed! File path {path} length {len}"
            );
            callback_with_timer.on_success(single_status_bytes(StatusCode::HardSplit));
            file_writer.decrement_pending_writes();
            return;
        }

        if do_replicate {
            let Some(peer) = working_partition.peer() else {
                file_writer.decrement_pending_writes();
                callback_with_timer.on_failure(CelebornError::celeborn_io_status(
                    StatusCode::PushDataCreateConnectionFailReplica,
                ));
                return;
            };

            if self.state.has_unavailable_peers() {
                let peer_worker = peer_worker_info(peer);
                if self.state.is_peer_unavailable(&peer_worker) {
                    let location_for_log = working_partition.partition_location().clone();
                    file_writer.decrement_pending_writes();
                    Self::handle_push_data_connection_fail(
                        &worker_source,
                        &callback_with_timer,
                        &location_for_log,
                    );
                    return;
                }
            }

            let Some(factory) = self.state.replicate_client_factory() else {
                let peer_worker = peer_worker_info(peer);
                let location_for_log = working_partition.partition_location().clone();
                file_writer.decrement_pending_writes();
                self.state
                    .mark_peer_unavailable(peer_worker, (self.clock)());
                Self::handle_push_data_connection_fail(
                    &worker_source,
                    &callback_with_timer,
                    &location_for_log,
                );
                return;
            };

            let partition_id = working_partition.partition_location().id;
            let slot_partition = if self.worker_replicate_random_connection_enabled {
                -1
            } else {
                partition_id
            };

            // Fast path: reuse cached active peer client without spawning a Tokio task, while
            // strictly honoring `replicate_semaphore` and outbound queue backpressure (falling back
            // to the async path if either is momentarily saturated rather than closing the peer
            // channel).
            let mut partition_unique_id = partition_unique_id;
            if let Ok(replicate_port) = u16::try_from(peer.replicate_port) {
                if let (Ok(permit), Some(client)) = (
                    Arc::clone(&self.replicate_semaphore).try_acquire_owned(),
                    factory.get_cached_client(&peer.host, replicate_port, slot_partition),
                ) {
                    let timeout = self.push_timeout_duration(&shuffle_key);
                    let join = Arc::new(ReplicatePushDataJoin::new(
                        Arc::clone(&callback_with_timer),
                        Arc::clone(&worker_source),
                        Arc::clone(&file_writer),
                        self.active_congestion_controller(),
                        shuffle_key.clone(),
                        soft_split,
                        permit,
                    ));
                    let new_push_data = PushData::new(
                        PartitionMode::Replica.mode(),
                        shuffle_key.clone(),
                        partition_unique_id,
                        ManagedBuffer::from_bytes(body.clone()),
                    );
                    match client.try_push_data(
                        new_push_data,
                        timeout,
                        Arc::clone(&join) as Arc<dyn RpcResponseCallback>,
                    ) {
                        Ok(_) => {
                            let write_result = self.write_local_data_single(
                                &file_writer,
                                &body,
                                &shuffle_key,
                                is_primary,
                                &worker_source,
                            );
                            join.complete_local(write_result);
                            return;
                        }
                        Err(returned) => {
                            partition_unique_id = returned.partition_unique_id;
                        }
                    }
                }
            }

            let peer = peer.clone();
            let peer_worker = peer_worker_info(&peer);
            let location_for_log = working_partition.partition_location().clone();

            let Some(handle) = self.resolve_runtime_handle() else {
                file_writer.decrement_pending_writes();
                Self::handle_push_data_connection_fail(
                    &worker_source,
                    &callback_with_timer,
                    &location_for_log,
                );
                return;
            };

            let (write_tx, write_rx) = oneshot::channel::<CelebornResult<StatusCode>>();

            let state = Arc::clone(&self.state);
            let ws = Arc::clone(&worker_source);
            let cb = Arc::clone(&callback_with_timer);
            let fw_for_repl = Arc::clone(&file_writer);
            let body_for_repl = body.clone();
            let shuffle_key_for_repl = shuffle_key.clone();
            let unique_id_for_repl = partition_unique_id;
            let timeout = self.push_timeout_duration(&shuffle_key);
            let random_conn = self.worker_replicate_random_connection_enabled;
            let clock = Arc::clone(&self.clock);
            let semaphore = Arc::clone(&self.replicate_semaphore);
            let congestion_controller = self.active_congestion_controller();

            handle.spawn(async move {
                let _permit = match semaphore.acquire_owned().await {
                    Ok(permit) => permit,
                    Err(_) => {
                        Self::handle_push_data_connection_fail(&ws, &cb, &location_for_log);
                        return;
                    }
                };

                if state.has_unavailable_peers() && state.is_peer_unavailable(&peer_worker) {
                    Self::handle_push_data_connection_fail(&ws, &cb, &location_for_log);
                    return;
                }

                let Ok(replicate_port) = u16::try_from(peer.replicate_port) else {
                    state.mark_peer_unavailable(peer_worker, clock());
                    ws.inc_counter(WorkerSource::REPLICATE_DATA_CREATE_CONNECTION_FAIL_COUNT, 1);
                    error!(
                        partition_location = %location_for_log,
                        replicate_port = peer.replicate_port,
                        "PushData replication failed due to invalid peer replicate_port"
                    );
                    cb.on_failure(CelebornError::celeborn_io_status(
                        StatusCode::PushDataCreateConnectionFailReplica,
                    ));
                    return;
                };

                let client = match get_replicate_client(
                    &factory,
                    &peer.host,
                    replicate_port,
                    partition_id,
                    random_conn,
                )
                .await
                {
                    Ok(client) => client,
                    Err(err) => {
                        state.mark_peer_unavailable(peer_worker, clock());
                        ws.inc_counter(WorkerSource::REPLICATE_DATA_CREATE_CONNECTION_FAIL_COUNT, 1);
                        error!(
                            partition_location = %location_for_log,
                            error = %err,
                            "PushData replication failed during connecting peer for partitionLocation: {}",
                            location_for_log
                        );
                        cb.on_failure(CelebornError::celeborn_io_status(
                            StatusCode::PushDataCreateConnectionFailReplica,
                        ));
                        return;
                    }
                };

                let new_push_data = PushData::new(
                    PartitionMode::Replica.mode(),
                    shuffle_key_for_repl.clone(),
                    unique_id_for_repl,
                    ManagedBuffer::from_bytes(body_for_repl),
                );

                match client.push_data_async(new_push_data, timeout).await {
                    Ok(response) => {
                        let local_res = write_rx.await.unwrap_or_else(|_| {
                            Err(CelebornError::celeborn_io_status(
                                StatusCode::PushDataWriteFailPrimary,
                            ))
                        });
                        finish_replicated_push_data(
                            &cb,
                            &ws,
                            &fw_for_repl,
                            congestion_controller.as_deref(),
                            &shuffle_key_for_repl,
                            soft_split,
                            local_res,
                            Ok(response),
                        );
                    }
                    Err(err) => {
                        fail_replicated_push_data(
                            &cb,
                            &ws,
                            &fw_for_repl,
                            &shuffle_key_for_repl,
                            err,
                        );
                    }
                }
            });

            let write_result = self.write_local_data_single(
                &file_writer,
                &body,
                &shuffle_key,
                is_primary,
                &worker_source,
            );
            let _ = write_tx.send(write_result);
        } else {
            let write_result = self.write_local_data_single(
                &file_writer,
                &body,
                &shuffle_key,
                is_primary,
                &worker_source,
            );
            match write_result {
                Ok(status) => {
                    if status != StatusCode::Success {
                        callback_with_timer.on_success(single_status_bytes(status));
                    } else if soft_split {
                        callback_with_timer.on_success(single_status_bytes(StatusCode::SoftSplit));
                    } else if is_writer_user_congested(
                        self.active_congestion_controller().as_deref(),
                        &file_writer,
                    ) {
                        let congested_code = if is_primary {
                            StatusCode::PushDataSuccessPrimaryCongested
                        } else {
                            StatusCode::PushDataSuccessReplicaCongested
                        };
                        callback_with_timer.on_success(single_status_bytes(congested_code));
                    } else {
                        callback_with_timer.on_success(Bytes::new());
                    }
                }
                Err(err) => callback_with_timer.on_failure(err),
            }
        }
    }

    fn handle_missing_push_data_location(
        &self,
        shuffle_key: &str,
        partition_unique_id: &str,
        map_id: i32,
        attempt_id: i32,
        worker_source: &WorkerSource,
        callback: &Arc<dyn RpcResponseCallback>,
    ) {
        if let Some(attempts) = self.state.shuffle_mapper_attempts().get(shuffle_key) {
            let Ok(map_idx) = usize::try_from(map_id) else {
                callback.on_failure(CelebornError::celeborn_io(format!(
                    "Invalid negative mapId {map_id} for shuffle {shuffle_key}"
                )));
                return;
            };
            let Some(recorded_attempt) = attempts.get(map_idx) else {
                callback.on_failure(CelebornError::celeborn_io(format!(
                    "mapId {map_id} out of bounds (len={}) for shuffle {shuffle_key}",
                    attempts.len()
                )));
                return;
            };
            if recorded_attempt != MapperAttempts::UNFINISHED_ATTEMPT {
                debug!(
                    shuffle_key = %shuffle_key,
                    map_id,
                    attempt_id,
                    "[Case1] Receive push data from speculative task(shuffle {shuffle_key}, map {map_id}, attempt {attempt_id}), but this mapper has already been ended."
                );
                callback.on_success(single_status_bytes(StatusCode::MapEnded));
            } else {
                debug!(
                    shuffle_key = %shuffle_key,
                    map_id,
                    attempt_id,
                    "Receive push data for committed hard split partition of (shuffle {shuffle_key}, map {map_id} attempt {attempt_id})"
                );
                worker_source.inc_counter(WorkerSource::WRITE_DATA_HARD_SPLIT_COUNT, 1);
                callback.on_success(single_status_bytes(StatusCode::HardSplit));
            }
        } else if self.state.storage_shuffle_key_set().contains(shuffle_key) {
            debug!(
                shuffle_key = %shuffle_key,
                map_id,
                attempt_id,
                "[Case2] Receive push data for committed hard split partition of (shuffle {shuffle_key}, map {map_id} attempt {attempt_id})"
            );
            worker_source.inc_counter(WorkerSource::WRITE_DATA_HARD_SPLIT_COUNT, 1);
            callback.on_success(single_status_bytes(StatusCode::HardSplit));
        } else {
            warn!(
                shuffle_key = %shuffle_key,
                map_id,
                attempt_id,
                unique_id = %partition_unique_id,
                "While handle PushData, Partition location wasn't found for task(shuffle {shuffle_key}, map {map_id}, attempt {attempt_id}, uniqueId {partition_unique_id})."
            );
            callback.on_failure(CelebornError::celeborn_io_status(
                StatusCode::PushDataFailPartitionNotFound,
            ));
        }
    }

    fn handle_push_data_connection_fail(
        worker_source: &WorkerSource,
        callback: &Arc<dyn RpcResponseCallback>,
        location: &PartitionLocation,
    ) {
        worker_source.inc_counter(WorkerSource::REPLICATE_DATA_CREATE_CONNECTION_FAIL_COUNT, 1);
        error!(
            partition_location = %location,
            "PushData replication failed caused by unavailable peer for partitionLocation: {location}"
        );
        callback.on_failure(CelebornError::celeborn_io_status(
            StatusCode::PushDataCreateConnectionFailReplica,
        ));
    }

    fn handle_push_merged_data_connection_fail(
        worker_source: &WorkerSource,
        push_merged_data_callback: &PushMergedDataCallback,
        location: &PartitionLocation,
    ) {
        worker_source.inc_counter(WorkerSource::REPLICATE_DATA_CREATE_CONNECTION_FAIL_COUNT, 1);
        error!(
            partition_location = %location,
            "PushMergedData replication failed caused by unavailable peer for partitionLocation: {location}"
        );
        push_merged_data_callback.on_failure(CelebornError::celeborn_io_status(
            StatusCode::PushDataCreateConnectionFailReplica,
        ));
    }

    /// Handles a reduce-partition [`PushMergedData`] frame on either the primary (`push`) or
    /// replica (`replicate`) server.
    pub fn handle_push_merged_data(
        &self,
        push_merged_data: PushMergedData,
        callback: Arc<dyn RpcResponseCallback>,
    ) {
        let shuffle_key = push_merged_data.shuffle_key;
        let mode = PartitionMode::from_u8_lossy(push_merged_data.mode);
        let is_primary = mode == PartitionMode::Primary;
        let partition_unique_ids = push_merged_data.partition_unique_ids;
        let batch_offsets = push_merged_data.batch_offsets;

        let worker_source = self.worker_source();
        let callback_with_timer: Arc<dyn RpcResponseCallback> =
            if worker_source.should_sample_timer() {
                let timer_metric = if is_primary {
                    WorkerSource::PRIMARY_PUSH_DATA_TIME
                } else {
                    WorkerSource::REPLICA_PUSH_DATA_TIME
                };
                Arc::new(RpcResponseCallbackWithTimer::new(
                    Arc::clone(&worker_source),
                    timer_metric,
                    callback,
                ))
            } else {
                callback
            };
        let push_merged_data_callback = Arc::new(PushMergedDataCallback::new(
            Arc::clone(&callback_with_timer),
            shuffle_key.clone(),
        ));

        // Test timeout injection hooks matching PushDataHandler.scala.
        if is_primary
            && self.test_push_primary_data_timeout
            && !self
                .push_primary_merge_data_timeout_tested
                .swap(true, Ordering::AcqRel)
        {
            return;
        }
        if !is_primary
            && self.test_push_replica_data_timeout
            && !self
                .push_replica_merge_data_timeout_tested
                .swap(true, Ordering::AcqRel)
        {
            return;
        }

        let body = match push_merged_data.body.to_bytes() {
            Ok(bytes) => bytes,
            Err(err) => {
                push_merged_data_callback.on_failure(CelebornError::Io(err));
                return;
            }
        };

        if let Err(err) =
            validate_merged_batch_offsets(&partition_unique_ids, &batch_offsets, body.len())
        {
            push_merged_data_callback.on_failure(err);
            return;
        }

        let (map_id, attempt_id) = match ReduceBatchHeader::decode_map_attempt(&body) {
            Ok(pair) => pair,
            Err(err) => {
                push_merged_data_callback.on_failure(err);
                return;
            }
        };

        let partition_id_to_locations =
            self.get_working_partitions(is_primary, &shuffle_key, &partition_unique_ids);
        let do_replicate = is_primary
            && partition_id_to_locations
                .iter()
                .any(|(_, loc)| loc.as_ref().is_some_and(|wp| wp.has_peer()));

        // Validate every partition location; handle late pushes on committed/split partitions.
        for (index, (id, loc_opt)) in partition_id_to_locations.iter().enumerate() {
            if loc_opt.is_none() {
                if let Some(attempts) = self.state.shuffle_mapper_attempts().get(&shuffle_key) {
                    let Ok(map_idx) = usize::try_from(map_id) else {
                        push_merged_data_callback.on_failure(CelebornError::celeborn_io(format!(
                            "Invalid negative mapId {map_id} for shuffle {shuffle_key}"
                        )));
                        return;
                    };
                    let Some(recorded_attempt) = attempts.get(map_idx) else {
                        push_merged_data_callback.on_failure(CelebornError::celeborn_io(format!(
                            "mapId {map_id} out of bounds (len={}) for shuffle {shuffle_key}",
                            attempts.len()
                        )));
                        return;
                    };
                    if recorded_attempt != MapperAttempts::UNFINISHED_ATTEMPT {
                        debug!(
                            shuffle_key = %shuffle_key,
                            map_id,
                            attempt_id,
                            "Receive push merged data from speculative task(shuffle {shuffle_key}, map {map_id}, attempt {attempt_id}), but this mapper has already been ended."
                        );
                        push_merged_data_callback.on_success(StatusCode::MapEnded);
                        return;
                    } else {
                        debug!(
                            shuffle_key = %shuffle_key,
                            map_id,
                            attempt_id,
                            "[Case1] Receive push merged data for committed hard split partition of (shuffle {shuffle_key}, map {map_id} attempt {attempt_id})"
                        );
                        worker_source.inc_counter(WorkerSource::WRITE_DATA_HARD_SPLIT_COUNT, 1);
                        push_merged_data_callback.add_split_partition(index, StatusCode::HardSplit);
                    }
                } else if self.state.storage_shuffle_key_set().contains(&shuffle_key) {
                    debug!(
                        shuffle_key = %shuffle_key,
                        map_id,
                        attempt_id,
                        "[Case2] Receive push merged data for committed hard split partition of (shuffle {shuffle_key}, map {map_id} attempt {attempt_id})"
                    );
                    worker_source.inc_counter(WorkerSource::WRITE_DATA_HARD_SPLIT_COUNT, 1);
                    push_merged_data_callback.add_split_partition(index, StatusCode::HardSplit);
                } else {
                    warn!(
                        shuffle_key = %shuffle_key,
                        map_id,
                        attempt_id,
                        unique_id = %id,
                        "While handling PushMergedData, Partition location wasn't found for task(shuffle {shuffle_key}, map {map_id}, attempt {attempt_id}, uniqueId {id})."
                    );
                    push_merged_data_callback.on_failure(CelebornError::celeborn_io_status(
                        StatusCode::PushDataFailPartitionNotFound,
                    ));
                    return;
                }
            }
        }

        // During worker shutdown, mark all partitions HARD_SPLIT so clients revive and retry.
        if self.state.is_shutdown() {
            for index in 0..partition_id_to_locations.len() {
                push_merged_data_callback.add_split_partition(index, StatusCode::HardSplit);
            }
            push_merged_data_callback.on_success(StatusCode::HardSplit);
            return;
        }

        let (file_writers, exception_writer_index) = get_file_writers(&partition_id_to_locations);
        if let Some(exc_idx) = exception_writer_index {
            if let Some(ref fw) = file_writers[exc_idx] {
                let cause = if is_primary {
                    StatusCode::PushDataWriteFailPrimary
                } else {
                    StatusCode::PushDataWriteFailReplica
                };
                error!(
                    cause = cause.name(),
                    writer = %fw,
                    error = ?fw.get_exception(),
                    "While handling PushMergedData, throw {}, fileWriter {} has exception.",
                    cause.name(),
                    fw
                );
                worker_source.inc_counter(WorkerSource::WRITE_DATA_FAIL_COUNT, 1);
                push_merged_data_callback.on_failure(CelebornError::celeborn_io_status(cause));
                return;
            }
        }

        let total_file_writers = file_writers.len();
        for (idx, fw_opt) in file_writers.iter().enumerate() {
            match fw_opt {
                None => {
                    if !push_merged_data_callback.is_hard_split_partition(idx) {
                        decrement_pending_for_range(&file_writers, &push_merged_data_callback, idx);
                        push_merged_data_callback.on_failure(CelebornError::celeborn_io(format!(
                            "Partition {idx}'s fileWriter not found, but it hasn't been identified in the previous validation step."
                        )));
                        return;
                    }
                }
                Some(fw) => {
                    if fw.is_closed() {
                        let (path, len) = fw
                            .get_current_file_info()
                            .map(|fi| (fi.file_path().to_string(), fi.file_length()))
                            .unwrap_or_default();
                        warn!(
                            file_path = %path,
                            file_length = len,
                            "[handlePushMergedData] FileWriter is already closed! File path {path} length {len}"
                        );
                        push_merged_data_callback.add_split_partition(idx, StatusCode::HardSplit);
                    } else {
                        let split_status = self.check_disk_full_and_split(fw, is_primary);
                        if split_status == StatusCode::HardSplit {
                            warn!(
                                shuffle_key = %shuffle_key,
                                map_id,
                                attempt_id,
                                "return hard split for disk full with shuffle {shuffle_key} map {map_id} attempt {attempt_id}"
                            );
                            worker_source.inc_counter(WorkerSource::WRITE_DATA_HARD_SPLIT_COUNT, 1);
                            push_merged_data_callback
                                .add_split_partition(idx, StatusCode::HardSplit);
                        } else if split_status == StatusCode::SoftSplit {
                            push_merged_data_callback
                                .add_split_partition(idx, StatusCode::SoftSplit);
                        }
                    }
                    if !push_merged_data_callback.is_hard_split_partition(idx) {
                        fw.increment_pending_writes();
                    }
                }
            }
        }

        let hard_split_indexes = push_merged_data_callback.get_hard_split_indexes();

        if do_replicate {
            let Some(rep_wp) = partition_id_to_locations
                .iter()
                .find_map(|(_, wp_opt)| wp_opt.as_ref().filter(|wp| wp.has_peer()))
            else {
                decrement_pending_for_range(
                    &file_writers,
                    &push_merged_data_callback,
                    total_file_writers,
                );
                push_merged_data_callback.on_failure(CelebornError::celeborn_io_status(
                    StatusCode::PushDataCreateConnectionFailReplica,
                ));
                return;
            };
            let Some(peer) = rep_wp.peer() else {
                decrement_pending_for_range(
                    &file_writers,
                    &push_merged_data_callback,
                    total_file_writers,
                );
                push_merged_data_callback.on_failure(CelebornError::celeborn_io_status(
                    StatusCode::PushDataCreateConnectionFailReplica,
                ));
                return;
            };

            if self.state.has_unavailable_peers() {
                let peer_worker = peer_worker_info(peer);
                if self.state.is_peer_unavailable(&peer_worker) {
                    let location_for_log = rep_wp.partition_location().clone();
                    decrement_pending_for_range(
                        &file_writers,
                        &push_merged_data_callback,
                        total_file_writers,
                    );
                    Self::handle_push_merged_data_connection_fail(
                        &worker_source,
                        &push_merged_data_callback,
                        &location_for_log,
                    );
                    return;
                }
            }

            let Some(factory) = self.state.replicate_client_factory() else {
                let peer_worker = peer_worker_info(peer);
                let location_for_log = rep_wp.partition_location().clone();
                decrement_pending_for_range(
                    &file_writers,
                    &push_merged_data_callback,
                    total_file_writers,
                );
                self.state
                    .mark_peer_unavailable(peer_worker, (self.clock)());
                Self::handle_push_merged_data_connection_fail(
                    &worker_source,
                    &push_merged_data_callback,
                    &location_for_log,
                );
                return;
            };

            let partition_id = rep_wp.partition_location().id;
            let slot_partition = if self.worker_replicate_random_connection_enabled {
                -1
            } else {
                partition_id
            };

            // Fast path: reuse cached active peer client without spawning a Tokio task, while
            // strictly honoring `replicate_semaphore` and outbound queue backpressure.
            let mut partition_unique_ids = partition_unique_ids;
            if let Ok(replicate_port) = u16::try_from(peer.replicate_port) {
                if let (Ok(permit), Some(client)) = (
                    Arc::clone(&self.replicate_semaphore).try_acquire_owned(),
                    factory.get_cached_client(&peer.host, replicate_port, slot_partition),
                ) {
                    let first_writer = file_writers.iter().find_map(|w| w.clone());
                    let total_partitions = partition_id_to_locations.len();
                    let timeout = self.push_timeout_duration(&shuffle_key);
                    let join = Arc::new(ReplicatePushMergedDataJoin::new(
                        Arc::clone(&push_merged_data_callback),
                        Arc::clone(&worker_source),
                        first_writer,
                        self.active_congestion_controller(),
                        shuffle_key.clone(),
                        map_id,
                        attempt_id,
                        total_partitions,
                        permit,
                    ));
                    let new_push_merged_data = PushMergedData::new(
                        PartitionMode::Replica.mode(),
                        shuffle_key.clone(),
                        partition_unique_ids,
                        batch_offsets.clone(),
                        ManagedBuffer::from_bytes(body.clone()),
                    );
                    match client.try_push_merged_data(
                        new_push_merged_data,
                        timeout,
                        Arc::clone(&join) as Arc<dyn RpcResponseCallback>,
                    ) {
                        Ok(_) => {
                            let write_result = self.write_local_data(
                                &file_writers,
                                &body,
                                &shuffle_key,
                                is_primary,
                                Some(&batch_offsets),
                                &hard_split_indexes,
                                &worker_source,
                            );
                            join.complete_local(write_result);
                            return;
                        }
                        Err(returned) => {
                            partition_unique_ids = returned.partition_unique_ids;
                        }
                    }
                }
            }

            let peer = peer.clone();
            let peer_worker = peer_worker_info(&peer);
            let location_for_log = rep_wp.partition_location().clone();

            let Some(handle) = self.resolve_runtime_handle() else {
                decrement_pending_for_range(
                    &file_writers,
                    &push_merged_data_callback,
                    total_file_writers,
                );
                Self::handle_push_merged_data_connection_fail(
                    &worker_source,
                    &push_merged_data_callback,
                    &location_for_log,
                );
                return;
            };

            let (write_tx, write_rx) = oneshot::channel::<CelebornResult<Vec<StatusCode>>>();

            let state = Arc::clone(&self.state);
            let ws = Arc::clone(&worker_source);
            let merged_cb = Arc::clone(&push_merged_data_callback);
            let first_writer = file_writers.iter().find_map(|w| w.clone());
            let total_partitions = partition_id_to_locations.len();
            let body_for_repl = body.clone();
            let shuffle_key_for_repl = shuffle_key.clone();
            let unique_ids_for_repl = partition_unique_ids;
            let batch_offsets_for_repl = batch_offsets.clone();
            let timeout = self.push_timeout_duration(&shuffle_key);
            let random_conn = self.worker_replicate_random_connection_enabled;
            let partition_id = location_for_log.id;
            let clock = Arc::clone(&self.clock);
            let semaphore = Arc::clone(&self.replicate_semaphore);
            let congestion_controller = self.active_congestion_controller();

            handle.spawn(async move {
                let _permit = match semaphore.acquire_owned().await {
                    Ok(permit) => permit,
                    Err(_) => {
                        Self::handle_push_merged_data_connection_fail(
                            &ws,
                            &merged_cb,
                            &location_for_log,
                        );
                        return;
                    }
                };

                if state.has_unavailable_peers() && state.is_peer_unavailable(&peer_worker) {
                    Self::handle_push_merged_data_connection_fail(
                        &ws,
                        &merged_cb,
                        &location_for_log,
                    );
                    return;
                }

                let Ok(replicate_port) = u16::try_from(peer.replicate_port) else {
                    state.mark_peer_unavailable(peer_worker, clock());
                    ws.inc_counter(WorkerSource::REPLICATE_DATA_CREATE_CONNECTION_FAIL_COUNT, 1);
                    error!(
                        partition_location = %location_for_log,
                        replicate_port = peer.replicate_port,
                        "PushMergedData replication failed due to invalid peer replicate_port"
                    );
                    merged_cb.on_failure(CelebornError::celeborn_io_status(
                        StatusCode::PushDataCreateConnectionFailReplica,
                    ));
                    return;
                };

                let client = match get_replicate_client(
                    &factory,
                    &peer.host,
                    replicate_port,
                    partition_id,
                    random_conn,
                )
                .await
                {
                    Ok(client) => client,
                    Err(err) => {
                        state.mark_peer_unavailable(peer_worker, clock());
                        ws.inc_counter(WorkerSource::REPLICATE_DATA_CREATE_CONNECTION_FAIL_COUNT, 1);
                        error!(
                            partition_location = %location_for_log,
                            error = %err,
                            "PushMergedData replication failed during connecting peer for partitionLocation: {}",
                            location_for_log
                        );
                        merged_cb.on_failure(CelebornError::celeborn_io_status(
                            StatusCode::PushDataCreateConnectionFailReplica,
                        ));
                        return;
                    }
                };

                let new_push_merged_data = PushMergedData::new(
                    PartitionMode::Replica.mode(),
                    shuffle_key_for_repl.clone(),
                    unique_ids_for_repl,
                    batch_offsets_for_repl,
                    ManagedBuffer::from_bytes(body_for_repl),
                );

                match client
                    .push_merged_data_async(new_push_merged_data, timeout)
                    .await
                {
                    Ok(response) => {
                        let local_res = write_rx.await.unwrap_or_else(|_| {
                            Err(CelebornError::celeborn_io_status(
                                StatusCode::PushDataWriteFailPrimary,
                            ))
                        });
                        finish_replicated_push_merged_data(
                            &merged_cb,
                            &ws,
                            first_writer.as_deref(),
                            congestion_controller.as_deref(),
                            &shuffle_key_for_repl,
                            map_id,
                            attempt_id,
                            total_partitions,
                            local_res,
                            Ok(response),
                        );
                    }
                    Err(err) => {
                        fail_replicated_push_merged_data(
                            &merged_cb,
                            &ws,
                            &shuffle_key_for_repl,
                            err,
                        );
                    }
                }
            });

            let write_result = self.write_local_data(
                &file_writers,
                &body,
                &shuffle_key,
                is_primary,
                Some(&batch_offsets),
                &hard_split_indexes,
                &worker_source,
            );
            let _ = write_tx.send(write_result);
        } else {
            let write_result = self.write_local_data(
                &file_writers,
                &body,
                &shuffle_key,
                is_primary,
                Some(&batch_offsets),
                &hard_split_indexes,
                &worker_source,
            );
            match write_result {
                Ok(result) => {
                    for (idx, &code) in result.iter().enumerate() {
                        if code == StatusCode::HardSplit {
                            push_merged_data_callback
                                .add_split_partition(idx, StatusCode::HardSplit);
                        }
                    }
                    let user_congested =
                        file_writers
                            .iter()
                            .find_map(|w| w.as_ref())
                            .is_some_and(|fw| {
                                is_writer_user_congested(
                                    self.active_congestion_controller().as_deref(),
                                    fw,
                                )
                            });
                    if user_congested {
                        if is_primary {
                            push_merged_data_callback
                                .on_success(StatusCode::PushDataSuccessPrimaryCongested);
                        } else {
                            push_merged_data_callback
                                .on_success(StatusCode::PushDataSuccessReplicaCongested);
                        }
                    } else {
                        push_merged_data_callback.on_success(StatusCode::Success);
                    }
                }
                Err(err) => push_merged_data_callback.on_failure(err),
            }
        }
    }

    /// Handles a map-partition [`PushData`] frame.
    pub fn handle_map_partition_push_data(
        &self,
        push_data: PushData,
        callback: Arc<dyn RpcResponseCallback>,
    ) {
        let shuffle_key = push_data.shuffle_key;
        let partition_unique_id = push_data.partition_unique_id;
        let mode = PartitionMode::from_u8_lossy(push_data.mode);
        let is_primary = mode == PartitionMode::Primary;

        let worker_source = self.worker_source();
        let timer_metric = if is_primary {
            WorkerSource::PRIMARY_PUSH_DATA_TIME
        } else {
            WorkerSource::REPLICA_PUSH_DATA_TIME
        };
        let timer_start = worker_source.should_sample_timer().then(Instant::now);
        let stop_timer = |ws: &WorkerSource| {
            if let Some(start) = timer_start {
                ws.record_timer_duration(timer_metric, start.elapsed());
            }
        };

        let Some(working_partition) =
            self.get_working_partition(is_primary, &shuffle_key, &partition_unique_id)
        else {
            warn!(
                shuffle_key = %shuffle_key,
                unique_id = %partition_unique_id,
                "[handlePushData] Partition location wasn't found for task(shuffle {shuffle_key}, uniqueId {partition_unique_id})."
            );
            stop_timer(&worker_source);
            callback.on_failure(CelebornError::celeborn_io_status(
                StatusCode::PushDataFailPartitionNotFound,
            ));
            return;
        };

        let file_writer = Arc::clone(working_partition.get_file_writer());
        if let Some(exception) = file_writer.get_exception() {
            stop_timer(&worker_source);
            callback.on_failure(Self::file_writer_exception_error(
                &worker_source,
                MessageType::PushData,
                is_primary,
                &file_writer,
                &exception,
            ));
            return;
        }

        let body = match push_data.body.to_bytes() {
            Ok(bytes) => bytes,
            Err(err) => {
                stop_timer(&worker_source);
                callback.on_failure(CelebornError::Io(err));
                return;
            }
        };

        // For map partitions we do not check disk-full or split on data frames.
        file_writer.increment_pending_writes();
        if file_writer.is_closed() {
            let (path, len) = file_writer
                .get_current_file_info()
                .map(|fi| (fi.file_path().to_string(), fi.file_length()))
                .unwrap_or_default();
            warn!(
                file_path = %path,
                file_length = len,
                "[handleMapPartitionPushData] FileWriter is already closed! File path {path} length {len}"
            );
            file_writer.decrement_pending_writes();
            stop_timer(&worker_source);
            callback.on_failure(CelebornError::celeborn_io("File already closed!"));
            return;
        }

        let write_result = self.write_local_data_single(
            &file_writer,
            &body,
            &shuffle_key,
            is_primary,
            &worker_source,
        );
        match write_result {
            Ok(StatusCode::Success) => {
                stop_timer(&worker_source);
                callback.on_success(Bytes::new());
            }
            Ok(_) => {
                let err = CelebornError::celeborn_io("Write data failed!");
                stop_timer(&worker_source);
                let loc = working_partition.partition_location();
                error!(
                    msg_type = ?MessageType::PushData,
                    partition_location = %loc,
                    error = %err,
                    "[handle{:?}.onFailure] partitionLocation: {}",
                    MessageType::PushData,
                    loc
                );
                worker_source.inc_counter(WorkerSource::REPLICATE_DATA_FAIL_COUNT, 1);
                callback.on_failure(err);
            }
            Err(err) => {
                stop_timer(&worker_source);
                let loc = working_partition.partition_location();
                error!(
                    msg_type = ?MessageType::PushData,
                    partition_location = %loc,
                    error = %err,
                    "[handle{:?}.onFailure] partitionLocation: {}",
                    MessageType::PushData,
                    loc
                );
                worker_source.inc_counter(WorkerSource::REPLICATE_DATA_FAIL_COUNT, 1);
                if matches!(err, CelebornError::CelebornIo { .. }) {
                    callback.on_failure(err);
                } else {
                    callback.on_failure(CelebornError::celeborn_io_status_with_source(
                        StatusCode::ReplicateDataFailed,
                        err,
                    ));
                }
            }
        }
    }

    /// Handles a map-partition control [`RpcRequest`] (`PbPushDataHandShake`, `PbRegionStart`,
    /// `PbRegionFinish`, `PbSegmentStart`, or legacy binary fallback).
    pub fn handle_rpc_request(
        &self,
        client: &TransportClient,
        rpc_request: RpcRequest,
        callback: Arc<dyn RpcResponseCallback>,
    ) {
        let request_id = rpc_request.request_id;
        let decoded = match decode_map_partition_rpc_request(&rpc_request) {
            Ok(d) => d,
            Err(err) => {
                error!(
                    request_id,
                    error = %err,
                    "Failed to decode map partition RpcRequest {request_id}"
                );
                callback.on_failure(err);
                return;
            }
        };

        let worker_source = self.worker_source();
        if worker_source.is_metrics_app_level_enabled() {
            let channel_id = channel_id_for_client(client);
            worker_source.record_app_active_connection(&channel_id, &decoded.shuffle_key);
        }

        if let Err(err) = self.check_auth_for_shuffle_key(client, &decoded.shuffle_key) {
            warn!(
                request_id,
                shuffle_key = %decoded.shuffle_key,
                error = %err,
                "Unauthorized map partition RPC request rejected"
            );
            callback.on_failure(err);
            return;
        }

        self.handle_map_partition_rpc_request_core(request_id, decoded, callback);
    }

    fn handle_map_partition_rpc_request_core(
        &self,
        request_id: i64,
        decoded: DecodedMapRpcRequest,
        callback: Arc<dyn RpcResponseCallback>,
    ) {
        let DecodedMapRpcRequest {
            event,
            message_type,
            mode,
            shuffle_key,
            partition_unique_id,
            check_split,
        } = decoded;

        debug!(
            request_id,
            msg_type = ?message_type,
            mode = ?mode,
            shuffle_key = %shuffle_key,
            partition_unique_id = %partition_unique_id,
            "requestId:{request_id}, pushdata rpc:{message_type:?}, mode:{mode:?}, shuffleKey:{shuffle_key}, partitionUniqueId:{partition_unique_id}"
        );

        let is_primary = mode == PartitionMode::Primary;
        let (primary_timer, replica_timer) = match message_type {
            MessageType::PushDataHandShake => (
                WorkerSource::PRIMARY_PUSH_DATA_HANDSHAKE_TIME,
                WorkerSource::REPLICA_PUSH_DATA_HANDSHAKE_TIME,
            ),
            MessageType::RegionStart => (
                WorkerSource::PRIMARY_REGION_START_TIME,
                WorkerSource::REPLICA_REGION_START_TIME,
            ),
            MessageType::RegionFinish => (
                WorkerSource::PRIMARY_REGION_FINISH_TIME,
                WorkerSource::REPLICA_REGION_FINISH_TIME,
            ),
            MessageType::SegmentStart => (
                WorkerSource::PRIMARY_SEGMENT_START_TIME,
                WorkerSource::REPLICA_SEGMENT_START_TIME,
            ),
            other => {
                callback.on_failure(CelebornError::celeborn_io(format!(
                    "Not support {other:?} yet"
                )));
                return;
            }
        };

        let worker_source = self.worker_source();
        let timer_metric = if is_primary {
            primary_timer
        } else {
            replica_timer
        };

        let working_partition =
            self.get_working_partition(is_primary, &shuffle_key, &partition_unique_id);
        let wrapped = Arc::new(WrappedMapRpcCallback::new(
            Arc::clone(&worker_source),
            message_type,
            working_partition
                .as_ref()
                .map(|wp| wp.partition_location().clone()),
            timer_metric,
            request_id.to_string(),
            callback,
        ));

        let Some(working_partition) = working_partition else {
            warn!(
                msg_type = ?message_type,
                shuffle_key = %shuffle_key,
                unique_id = %partition_unique_id,
                "[handle{message_type:?}] Partition location wasn't found for task(shuffle {shuffle_key}, uniqueId {partition_unique_id})."
            );
            wrapped.finish_direct_failure(CelebornError::celeborn_io_status(
                StatusCode::PushDataFailPartitionNotFound,
            ));
            return;
        };

        let file_writer = working_partition.get_file_writer();
        if let Some(exception) = file_writer.get_exception() {
            Self::fail_file_writer_exception(
                &worker_source,
                message_type,
                is_primary,
                file_writer,
                &exception,
                &wrapped,
            );
            return;
        }

        let is_partition_split_enabled = file_writer.writer_context().is_partition_split_enabled();
        let is_split_eligible_msg = matches!(
            message_type,
            MessageType::RegionStart | MessageType::PushDataHandShake
        );

        // During worker shutdown, return HARD_SPLIT for split-enabled map partitions so clients
        // can revive and retry.
        if self.state.is_shutdown() && is_split_eligible_msg && is_partition_split_enabled {
            info!(
                msg_type = ?message_type,
                shuffle_key = %shuffle_key,
                "{message_type:?} return HARD_SPLIT for shuffle {shuffle_key} since worker shutdown."
            );
            wrapped.finish_direct_success(single_status_bytes(StatusCode::HardSplit));
            return;
        }

        if check_split
            && is_split_eligible_msg
            && is_partition_split_enabled
            && self.check_disk_full_and_split(file_writer, is_primary) == StatusCode::HardSplit
        {
            worker_source.inc_counter(WorkerSource::WRITE_DATA_HARD_SPLIT_COUNT, 1);
            wrapped.finish_direct_success(single_status_bytes(StatusCode::HardSplit));
            return;
        }

        match file_writer.handle_events(&event) {
            Ok(()) => wrapped.on_success(Bytes::new()),
            Err(err) => {
                wrapped.finish_direct_failure(CelebornError::celeborn_io_with_source(
                    format!("{message_type:?} failed"),
                    err,
                ));
            }
        }
    }

    fn file_writer_exception_error(
        worker_source: &WorkerSource,
        message_type: MessageType,
        is_primary: bool,
        file_writer: &PartitionDataWriter,
        exception: &Arc<io::Error>,
    ) -> CelebornError {
        warn!(
            msg_type = ?message_type,
            writer = %file_writer,
            error = %exception,
            "[handle{message_type:?}] fileWriter {file_writer} has Exception {exception}"
        );
        let (primary_code, replica_code) = match message_type {
            MessageType::PushData => {
                worker_source.inc_counter(WorkerSource::WRITE_DATA_FAIL_COUNT, 1);
                (
                    StatusCode::PushDataWriteFailPrimary,
                    StatusCode::PushDataWriteFailReplica,
                )
            }
            MessageType::PushDataHandShake => (
                StatusCode::PushDataHandshakeFailPrimary,
                StatusCode::PushDataHandshakeFailReplica,
            ),
            MessageType::RegionStart => (
                StatusCode::RegionStartFailPrimary,
                StatusCode::RegionStartFailReplica,
            ),
            MessageType::RegionFinish => (
                StatusCode::RegionFinishFailPrimary,
                StatusCode::RegionFinishFailReplica,
            ),
            MessageType::SegmentStart => (
                StatusCode::SegmentStartFailPrimary,
                StatusCode::SegmentStartFailReplica,
            ),
            other => {
                return CelebornError::celeborn_io(format!("Not support {other:?} yet"));
            }
        };
        let status = if is_primary {
            primary_code
        } else {
            replica_code
        };
        CelebornError::celeborn_io_status_with_source(
            status,
            io::Error::new(exception.kind(), exception.to_string()),
        )
    }

    fn fail_file_writer_exception(
        worker_source: &WorkerSource,
        message_type: MessageType,
        is_primary: bool,
        file_writer: &PartitionDataWriter,
        exception: &Arc<io::Error>,
        wrapped: &WrappedMapRpcCallback,
    ) {
        wrapped.finish_direct_failure(Self::file_writer_exception_error(
            worker_source,
            message_type,
            is_primary,
            file_writer,
            exception,
        ));
    }

    fn write_local_data_single(
        &self,
        fw: &PartitionDataWriter,
        body: &Bytes,
        shuffle_key: &str,
        is_primary: bool,
        worker_source: &WorkerSource,
    ) -> CelebornResult<StatusCode> {
        match fw.write(body.clone()) {
            Ok(()) => {
                worker_source.inc_counter(WorkerSource::WRITE_DATA_SUCCESS_COUNT, 1);
                Ok(StatusCode::Success)
            }
            Err(err) => {
                if is_already_closed_io_error(&err) {
                    let (map_id, attempt_id) =
                        ReduceBatchHeader::decode_map_attempt(body).unwrap_or((-1, -1));
                    let ended_attempt = self
                        .state
                        .shuffle_mapper_attempts()
                        .get(shuffle_key)
                        .and_then(|attempts| {
                            usize::try_from(map_id).ok().and_then(|m| attempts.get(m))
                        })
                        .unwrap_or(MapperAttempts::UNFINISHED_ATTEMPT);
                    warn!(
                        shuffle_key = %shuffle_key,
                        map_id,
                        attempt_id,
                        ended_attempt,
                        error = %err,
                        "Append data failed for task(shuffle {shuffle_key}, map {map_id}, attempt {attempt_id}), caused by AlreadyClosedException, endedAttempt {ended_attempt}, error message: {err}"
                    );
                    worker_source.inc_counter(WorkerSource::WRITE_DATA_HARD_SPLIT_COUNT, 1);
                    fw.decrement_pending_writes();
                    worker_source.inc_counter(WorkerSource::WRITE_DATA_SUCCESS_COUNT, 1);
                    Ok(StatusCode::HardSplit)
                } else {
                    error!(
                        shuffle_key = %shuffle_key,
                        writer = %fw,
                        error = %err,
                        "Exception encountered when write."
                    );
                    worker_source.inc_counter(WorkerSource::WRITE_DATA_FAIL_COUNT, 1);
                    let cause = if is_primary {
                        StatusCode::PushDataWriteFailPrimary
                    } else {
                        StatusCode::PushDataWriteFailReplica
                    };
                    fw.decrement_pending_writes();
                    Err(CelebornError::celeborn_io_status_with_source(cause, err))
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn write_local_data(
        &self,
        file_writers: &[Option<Arc<PartitionDataWriter>>],
        body: &Bytes,
        shuffle_key: &str,
        is_primary: bool,
        batch_offsets: Option<&[i32]>,
        hard_split_indexes: &[usize],
        worker_source: &WorkerSource,
    ) -> CelebornResult<Vec<StatusCode>> {
        let mut result = vec![StatusCode::Success; file_writers.len()];
        let mut failed_error: Option<CelebornError> = None;

        let write_one = |fw: &PartitionDataWriter,
                         slice: Bytes,
                         idx: usize,
                         result: &mut [StatusCode],
                         failed_error: &mut Option<CelebornError>| {
            match fw.write(slice.clone()) {
                Ok(()) => {
                    result[idx] = StatusCode::Success;
                }
                Err(err) => {
                    if is_already_closed_io_error(&err) {
                        let (map_id, attempt_id) =
                            ReduceBatchHeader::decode_map_attempt(&slice).unwrap_or((-1, -1));
                        let ended_attempt = self
                            .state
                            .shuffle_mapper_attempts()
                            .get(shuffle_key)
                            .and_then(|attempts| {
                                usize::try_from(map_id).ok().and_then(|m| attempts.get(m))
                            })
                            .unwrap_or(MapperAttempts::UNFINISHED_ATTEMPT);
                        warn!(
                            shuffle_key = %shuffle_key,
                            map_id,
                            attempt_id,
                            ended_attempt,
                            error = %err,
                            "Append data failed for task(shuffle {shuffle_key}, map {map_id}, attempt {attempt_id}), caused by AlreadyClosedException, endedAttempt {ended_attempt}, error message: {err}"
                        );
                        worker_source.inc_counter(WorkerSource::WRITE_DATA_HARD_SPLIT_COUNT, 1);
                        result[idx] = StatusCode::HardSplit;
                    } else {
                        error!(
                            shuffle_key = %shuffle_key,
                            writer = %fw,
                            error = %err,
                            "Exception encountered when write."
                        );
                        worker_source.inc_counter(WorkerSource::WRITE_DATA_FAIL_COUNT, 1);
                        let cause = if is_primary {
                            StatusCode::PushDataWriteFailPrimary
                        } else {
                            StatusCode::PushDataWriteFailReplica
                        };
                        *failed_error =
                            Some(CelebornError::celeborn_io_status_with_source(cause, err));
                    }
                    fw.decrement_pending_writes();
                }
            }
        };

        match batch_offsets {
            Some(offsets) => {
                let mut hard_cursor = 0usize;
                for (index, fw_opt) in file_writers.iter().enumerate() {
                    if hard_cursor < hard_split_indexes.len()
                        && hard_split_indexes[hard_cursor] == index
                    {
                        hard_cursor += 1;
                        continue;
                    }
                    let Some(fw) = fw_opt else {
                        continue;
                    };
                    if failed_error.is_none() {
                        let start = offsets[index] as usize;
                        let end = if index + 1 == file_writers.len() {
                            body.len()
                        } else {
                            offsets[index + 1] as usize
                        };
                        let batch_body = body.slice(start..end);
                        write_one(fw, batch_body, index, &mut result, &mut failed_error);
                    } else {
                        fw.decrement_pending_writes();
                    }
                }
            }
            None => {
                if let Some(Some(fw)) = file_writers.first() {
                    write_one(fw, body.clone(), 0, &mut result, &mut failed_error);
                }
            }
        }

        if let Some(err) = failed_error {
            Err(err)
        } else {
            worker_source.inc_counter(WorkerSource::WRITE_DATA_SUCCESS_COUNT, 1);
            Ok(result)
        }
    }
}

impl BaseMessageHandler for PushDataHandler {
    fn receive(&self, client: &TransportClient, msg: RequestMessage) -> CelebornResult<()> {
        let worker_source = self.worker_source();
        let track_app_conn = worker_source.is_metrics_app_level_enabled();

        match msg {
            RequestMessage::PushData(push_data) => {
                let shuffle_key = push_data.shuffle_key.clone();
                let request_id = push_data.request_id;
                if track_app_conn {
                    let channel_id = channel_id_for_client(client);
                    worker_source.record_app_active_connection(&channel_id, &shuffle_key);
                }
                let callback: Arc<dyn RpcResponseCallback> = Arc::new(
                    SimpleRpcResponseCallback::new(client.clone(), request_id, &shuffle_key),
                );
                if let Err(err) = self.check_auth_for_shuffle_key(client, &shuffle_key) {
                    warn!(
                        request_id,
                        shuffle_key = %shuffle_key,
                        error = %err,
                        "Unauthorized PushData rejected"
                    );
                    callback.on_failure(err);
                    return Ok(());
                }
                let partition_type = self.state.partition_type_or_default(&shuffle_key);
                match partition_type {
                    PartitionType::Reduce => self.handle_push_data(push_data, callback),
                    PartitionType::Map => self.handle_map_partition_push_data(push_data, callback),
                }
                Ok(())
            }
            RequestMessage::PushMergedData(push_merged_data) => {
                let shuffle_key = push_merged_data.shuffle_key.clone();
                let request_id = push_merged_data.request_id;
                if track_app_conn {
                    let channel_id = channel_id_for_client(client);
                    worker_source.record_app_active_connection(&channel_id, &shuffle_key);
                }
                let callback: Arc<dyn RpcResponseCallback> = Arc::new(
                    SimpleRpcResponseCallback::new(client.clone(), request_id, &shuffle_key),
                );
                if let Err(err) = self.check_auth_for_shuffle_key(client, &shuffle_key) {
                    warn!(
                        request_id,
                        shuffle_key = %shuffle_key,
                        error = %err,
                        "Unauthorized PushMergedData rejected"
                    );
                    callback.on_failure(err);
                    return Ok(());
                }
                self.handle_push_merged_data(push_merged_data, callback);
                Ok(())
            }
            other => Err(CelebornError::runtime(format!(
                "UnsupportedOperationException: PushDataHandler does not handle {:?}",
                other.msg_type()
            ))),
        }
    }

    fn receive_with_callback(
        &self,
        client: &TransportClient,
        msg: RequestMessage,
        callback: Arc<dyn RpcResponseCallback>,
    ) -> CelebornResult<()> {
        match msg {
            RequestMessage::RpcRequest(rpc_request) => {
                self.handle_rpc_request(client, rpc_request, callback);
                Ok(())
            }
            other => {
                let err = CelebornError::runtime(format!(
                    "UnsupportedOperationException: expected RpcRequest, got {:?}",
                    other.msg_type()
                ));
                callback.on_failure(err);
                Ok(())
            }
        }
    }

    fn check_registered(&self) -> bool {
        self.state.is_registered()
    }

    fn channel_active(&self, client: &TransportClient) {
        let channel_id = channel_id_for_client(client);
        self.worker_source().connection_active(&channel_id);
    }

    fn channel_inactive(&self, client: &TransportClient) {
        let channel_id = channel_id_for_client(client);
        self.worker_source().connection_inactive(&channel_id);
    }
}

// ============================================================================
// Internal Helpers
// ============================================================================

async fn get_replicate_client(
    factory: &TransportClientFactory,
    host: &str,
    port: u16,
    partition_id: i32,
    random_connection: bool,
) -> CelebornResult<TransportClient> {
    if random_connection {
        factory.create_client(host, port).await
    } else {
        factory
            .create_client_with_partition(host, port, partition_id)
            .await
    }
}

fn classify_replica_failure(worker_source: &WorkerSource, err: CelebornError) -> CelebornError {
    let msg = err.to_string();
    if err.status_code() == Some(StatusCode::PushDataWriteFailReplica)
        || msg.starts_with(StatusCode::PushDataWriteFailReplica.name())
    {
        worker_source.inc_counter(WorkerSource::REPLICATE_DATA_WRITE_FAIL_COUNT, 1);
        err
    } else if err.status_code() == Some(StatusCode::PushDataTimeoutReplica)
        || msg.starts_with(StatusCode::PushDataTimeoutReplica.name())
    {
        worker_source.inc_counter(WorkerSource::REPLICATE_DATA_TIMEOUT_COUNT, 1);
        err
    } else if err.is_connect_fail() {
        worker_source.inc_counter(WorkerSource::REPLICATE_DATA_CONNECTION_EXCEPTION_COUNT, 1);
        CelebornError::celeborn_io_status(StatusCode::PushDataConnectionExceptionReplica)
    } else {
        worker_source.inc_counter(
            WorkerSource::REPLICATE_DATA_FAIL_NON_CRITICAL_CAUSE_COUNT,
            1,
        );
        CelebornError::celeborn_io_status(StatusCode::PushDataFailNonCriticalCauseReplica)
    }
}

fn is_writer_user_congested(
    congestion_controller: Option<&CongestionController>,
    file_writer: &PartitionDataWriter,
) -> bool {
    let Some(cc) = congestion_controller else {
        return false;
    };
    let Some(ctx) = file_writer.get_user_congestion_control_context() else {
        return false;
    };
    cc.is_user_congested(&ctx)
}

fn decode_replica_split_partition_info(
    bytes: Bytes,
) -> CelebornResult<PbPushMergedDataSplitPartitionInfo> {
    let tm = TransportMessage::from_bytes(bytes)?;
    match tm.get_parsed_payload()? {
        ParsedPayload::PushMergedDataSplitPartitionInfo(info) => Ok(info),
        other => Err(CelebornError::celeborn_io(format!(
            "Expected PbPushMergedDataSplitPartitionInfo from replica, got {:?}",
            other.message_type()
        ))),
    }
}

fn get_file_writers(
    partition_id_to_locations: &[(String, Option<WorkingPartition>)],
) -> (Vec<Option<Arc<PartitionDataWriter>>>, Option<usize>) {
    let mut writers = Vec::with_capacity(partition_id_to_locations.len());
    let mut exception_index = None;
    for (idx, (_, wp_opt)) in partition_id_to_locations.iter().enumerate() {
        if let Some(wp) = wp_opt {
            let fw = Arc::clone(wp.get_file_writer());
            if fw.get_exception().is_some() {
                exception_index = Some(idx);
            }
            writers.push(Some(fw));
        } else {
            writers.push(None);
        }
    }
    (writers, exception_index)
}

fn decrement_pending_for_range(
    file_writers: &[Option<Arc<PartitionDataWriter>>],
    merged_cb: &PushMergedDataCallback,
    exclusive_end: usize,
) {
    for (idx, fw_opt) in file_writers.iter().take(exclusive_end).enumerate() {
        if let Some(fw) = fw_opt {
            if !merged_cb.is_hard_split_partition(idx) {
                fw.decrement_pending_writes();
            }
        }
    }
}

fn validate_merged_batch_offsets(
    partition_unique_ids: &[String],
    batch_offsets: &[i32],
    body_len: usize,
) -> CelebornResult<()> {
    if partition_unique_ids.is_empty() {
        return Err(CelebornError::celeborn_io(
            "PushMergedData contains empty partitionUniqueIds",
        ));
    }
    if partition_unique_ids.len() != batch_offsets.len() {
        return Err(CelebornError::celeborn_io(format!(
            "PushMergedData partitionUniqueIds len ({}) != batchOffsets len ({})",
            partition_unique_ids.len(),
            batch_offsets.len()
        )));
    }
    let mut prev = 0usize;
    for (i, &raw_offset) in batch_offsets.iter().enumerate() {
        let offset = usize::try_from(raw_offset).map_err(|_| {
            CelebornError::celeborn_io(format!(
                "PushMergedData negative batchOffset {raw_offset} at index {i}"
            ))
        })?;
        if offset > body_len {
            return Err(CelebornError::celeborn_io(format!(
                "PushMergedData batchOffset {offset} exceeds body length {body_len} at index {i}"
            )));
        }
        if i > 0 && offset < prev {
            return Err(CelebornError::celeborn_io(format!(
                "PushMergedData batchOffsets not monotonic at index {i}: {offset} < {prev}"
            )));
        }
        prev = offset;
    }
    Ok(())
}

// ============================================================================
// Unit & Integration Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::fs;
    use std::net::SocketAddr;
    use std::path::Path;
    use std::sync::atomic::{AtomicI64, AtomicU16};

    use crate::common::conf::{transport_module, CelebornConf};
    use crate::common::transport_conf::TransportConf;
    use crate::common::utils::BATCH_HEADER_SIZE;
    use crate::proto::domain::UserIdentifier;
    use crate::proto::pb::PbSegmentStart;
    use crate::storage::congestion::{Clock, MemoryUsageProvider};
    use crate::storage::storage_manager::StorageManager;
    use crate::transport::client::{
        rpc_callback, ConnectionOptions, TransportClientBootstrap, TransportClientFactory,
    };
    use crate::transport::protocol::{
        Encodable, PushDataHandShake as LegacyPushDataHandShake,
        RegionFinish as LegacyRegionFinish, RegionStart as LegacyRegionStart,
    };
    use crate::transport::sasl::{
        SaslClientBootstrap, SaslCredentials, SaslServerBootstrap, SecretRegistry,
        SecretRegistryImpl,
    };
    use crate::transport::server::{
        NoOpMessageHandler, TransportChannelHandler, TransportContext, TransportServer,
        TransportServerBootstrap,
    };
    use crate::transport::tls::{
        generate_self_signed_pkcs12_file, write_pkcs12_truststore, SelfSignedCertificateConfig,
        SslFactory,
    };
    use byteorder::{BigEndian, ByteOrder};
    use tempfile::TempDir;

    use super::*;

    #[derive(Debug)]
    struct FixedClock(AtomicI64);

    impl FixedClock {
        fn new(ms: i64) -> Arc<Self> {
            Arc::new(Self(AtomicI64::new(ms)))
        }
    }

    impl Clock for FixedClock {
        fn current_time_millis(&self) -> i64 {
            self.0.load(Ordering::SeqCst)
        }
    }

    struct FixedMemoryUsage(AtomicI64);

    impl FixedMemoryUsage {
        fn new(bytes: i64) -> Arc<Self> {
            Arc::new(Self(AtomicI64::new(bytes)))
        }
    }

    impl MemoryUsageProvider for FixedMemoryUsage {
        fn get_memory_usage(&self) -> i64 {
            self.0.load(Ordering::SeqCst)
        }

        fn trim_all_listeners(&self) {}
    }

    fn make_reduce_batch(map_id: i32, attempt_id: i32, batch_id: i32, payload: &[u8]) -> Bytes {
        let header = ReduceBatchHeader {
            map_id,
            attempt_id,
            batch_id,
            compressed_size: payload.len() as i32,
        };
        let mut buf = BytesMut::with_capacity(BATCH_HEADER_SIZE + payload.len());
        buf.extend_from_slice(&header.encode());
        buf.extend_from_slice(payload);
        buf.freeze()
    }

    fn make_map_record(
        sub_partition_id: i32,
        attempt_id: i32,
        batch_id: i32,
        payload: &[u8],
    ) -> Bytes {
        let mut buf = BytesMut::with_capacity(16 + payload.len());
        let mut hdr = [0u8; 16];
        BigEndian::write_i32(&mut hdr[0..4], sub_partition_id);
        BigEndian::write_i32(&mut hdr[4..8], attempt_id);
        BigEndian::write_i32(&mut hdr[8..12], batch_id);
        BigEndian::write_i32(&mut hdr[12..16], payload.len() as i32);
        buf.extend_from_slice(&hdr);
        buf.extend_from_slice(payload);
        buf.freeze()
    }

    fn encode_legacy_message(msg_type: MessageType, body: &impl Encodable) -> Bytes {
        let mut buf = BytesMut::with_capacity(1 + body.encoded_length());
        buf.put_u8(msg_type.id() as u8);
        body.encode(&mut buf);
        buf.freeze()
    }

    struct WorkerFixture {
        _tmp: TempDir,
        state: Arc<WorkerState>,
        storage_manager: Arc<StorageManager>,
        handler: Arc<PushDataHandler>,
        worker_source: Arc<WorkerSource>,
    }

    fn create_worker_fixture(conf_overrides: &[(&str, &str)]) -> WorkerFixture {
        let tmp = TempDir::new().expect("tempdir");
        let storage_dir = tmp.path().join("storage");
        fs::create_dir_all(&storage_dir).expect("create storage dir");

        let conf = CelebornConf::new();
        conf.set(
            "celeborn.worker.storage.dirs",
            format!("{}:disktype=SSD", storage_dir.display()),
        )
        .expect("set storage dirs");
        conf.set(
            "celeborn.worker.storage.storagePolicy.createFilePolicy",
            "SSD,HDD",
        )
        .expect("set createFilePolicy");
        conf.set("celeborn.worker.flusher.buffer.initialSize", "1k")
            .expect("set initial buffer size");
        conf.set("celeborn.worker.flusher.buffer.size", "4k")
            .expect("set flush buffer size");
        conf.set("celeborn.worker.monitor.disk.enabled", "false")
            .expect("disable disk monitor");
        for (k, v) in conf_overrides {
            conf.set(k, v).expect("set conf override");
        }

        let worker_source = Arc::new(WorkerSource::new(&conf));
        let storage_manager =
            StorageManager::new(conf.clone(), Arc::clone(&worker_source)).expect("storage manager");

        let mut disk_infos = HashMap::new();
        for disk in storage_manager.local_disks_snapshot() {
            disk_infos.insert(disk.mount_point.clone(), disk);
        }
        let worker_info = WorkerInfo::with_details(
            "127.0.0.1",
            9091,
            9092,
            9093,
            9094,
            9095,
            disk_infos,
            HashMap::new(),
        );
        let state = WorkerState::new(conf, worker_info);
        state.set_registered(true);
        state.set_worker_source(Arc::clone(&worker_source));
        state.set_storage_manager(Arc::clone(&storage_manager));

        let handler = Arc::new(PushDataHandler::from_state(Arc::clone(&state)));

        WorkerFixture {
            _tmp: tmp,
            state,
            storage_manager,
            handler,
            worker_source,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn reserve_partition(
        fixture: &WorkerFixture,
        app_id: &str,
        shuffle_id: i32,
        partition_id: i32,
        epoch: i32,
        mode: PartitionMode,
        peer: Option<PartitionLocation>,
        split_threshold: i64,
        split_mode: PartitionSplitMode,
        partition_type: PartitionType,
        partition_split_enabled: bool,
        is_segment_granularity_visible: bool,
    ) -> WorkingPartition {
        let shuffle_key = format!("{app_id}-{shuffle_id}");
        fixture
            .state
            .shuffle_partition_type()
            .insert(shuffle_key.clone(), partition_type);

        let mut loc = PartitionLocation::new(
            partition_id,
            epoch,
            "127.0.0.1",
            9091,
            9092,
            9093,
            9094,
            mode,
        );
        loc.storage_info.storage_type = crate::proto::domain::StorageType::Ssd;
        if let Some(p) = peer {
            loc.set_peer(Some(p));
        }

        let writer = fixture
            .storage_manager
            .create_partition_data_writer(
                app_id,
                shuffle_id,
                loc.clone(),
                split_threshold,
                split_mode,
                partition_type,
                false,
                UserIdentifier::default(),
                partition_split_enabled,
                is_segment_granularity_visible,
            )
            .expect("create partition data writer");
        let wp = WorkingPartition::new(loc, writer);
        if mode == PartitionMode::Primary {
            fixture
                .handler
                .working_partitions()
                .add_primary(&shuffle_key, wp.clone());
        } else {
            fixture
                .handler
                .working_partitions()
                .add_replica(&shuffle_key, wp.clone());
        }
        wp
    }

    fn capture_callback() -> (
        Arc<dyn RpcResponseCallback>,
        std::sync::mpsc::Receiver<CelebornResult<Bytes>>,
    ) {
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let tx_ok = Mutex::new(Some(tx.clone()));
        let tx_err = Mutex::new(Some(tx));
        let cb = rpc_callback(
            move |bytes| {
                if let Some(sender) = tx_ok.lock().take() {
                    let _ = sender.send(Ok(bytes));
                }
            },
            move |err| {
                if let Some(sender) = tx_err.lock().take() {
                    let _ = sender.send(Err(err));
                }
            },
        );
        (cb, rx)
    }

    #[test]
    fn reduce_push_data_stores_opaque_compressed_batch_and_updates_metrics() {
        let fixture = create_worker_fixture(&[]);
        let wp = reserve_partition(
            &fixture,
            "app-1",
            0,
            0,
            0,
            PartitionMode::Primary,
            None,
            1024 * 1024,
            PartitionSplitMode::Soft,
            PartitionType::Reduce,
            true,
            false,
        );

        // Opaque LZ4Block-like compressed bytes following the 16-byte native-endian header.
        let opaque_payload: Vec<u8> = b"LZ4Block\x01\x02\x00\xffopaque-compressed-payload".to_vec();
        let batch = make_reduce_batch(3, 1, 7, &opaque_payload);

        let (cb, rx) = capture_callback();
        let push = PushData::with_request_id(
            100,
            PartitionMode::Primary.mode(),
            "app-1-0",
            "0-0",
            ManagedBuffer::from_bytes(batch.clone()),
        );
        fixture.handler.handle_push_data(push, cb);

        let resp = rx.recv().expect("response").expect("push success");
        assert!(
            resp.is_empty(),
            "ordinary reduce PushData success returns empty body"
        );
        assert_eq!(
            fixture
                .worker_source
                .get_counter_count(WorkerSource::WRITE_DATA_SUCCESS_COUNT),
            1
        );

        let committed_len = wp.get_file_writer().close().expect("close writer");
        assert_eq!(committed_len as usize, batch.len());
        let file_path = wp.get_file_writer().get_file_path();
        let on_disk = fs::read(Path::new(&file_path)).expect("read partition file");
        assert_eq!(on_disk.as_slice(), batch.as_ref());
    }

    #[test]
    fn reduce_late_push_hard_split_vs_map_ended_vs_not_found_and_epoch_rotation() {
        let fixture = create_worker_fixture(&[]);
        let shuffle_key = "app-rot-1";

        // Reserve epoch 0 and epoch 1 concurrently (epoch rotation).
        let wp_e0 = reserve_partition(
            &fixture,
            "app-rot",
            1,
            0,
            0,
            PartitionMode::Primary,
            None,
            1024 * 1024,
            PartitionSplitMode::Soft,
            PartitionType::Reduce,
            true,
            false,
        );
        let wp_e1 = reserve_partition(
            &fixture,
            "app-rot",
            1,
            0,
            1,
            PartitionMode::Primary,
            None,
            1024 * 1024,
            PartitionSplitMode::Soft,
            PartitionType::Reduce,
            true,
            false,
        );

        // Commit & remove epoch 0 while mapper 0 has NOT ended (mapAttempts[0] == -1).
        wp_e0.get_file_writer().close().expect("close e0");
        fixture
            .handler
            .working_partitions()
            .remove_primary(shuffle_key, "0-0");
        let attempts = Arc::new(MapperAttempts::new(4));
        fixture
            .state
            .shuffle_mapper_attempts()
            .insert(shuffle_key.to_string(), Arc::clone(&attempts));

        // Late push to removed epoch 0 with mapAttempts[0] == -1 => HARD_SPLIT.
        let (cb1, rx1) = capture_callback();
        fixture.handler.handle_push_data(
            PushData::with_request_id(
                1,
                PartitionMode::Primary.mode(),
                shuffle_key,
                "0-0",
                ManagedBuffer::from_bytes(make_reduce_batch(0, 0, 1, b"late-split")),
            ),
            cb1,
        );
        let resp1 = rx1.recv().unwrap().unwrap();
        assert_eq!(resp1.as_ref(), &[StatusCode::HardSplit.value()]);
        assert_eq!(
            fixture
                .worker_source
                .get_counter_count(WorkerSource::WRITE_DATA_HARD_SPLIT_COUNT),
            1
        );

        // Push to rotated epoch 1 succeeds cleanly.
        let (cb_e1, rx_e1) = capture_callback();
        let e1_batch = make_reduce_batch(0, 0, 2, b"epoch-1-data");
        fixture.handler.handle_push_data(
            PushData::with_request_id(
                2,
                PartitionMode::Primary.mode(),
                shuffle_key,
                "0-1",
                ManagedBuffer::from_bytes(e1_batch.clone()),
            ),
            cb_e1,
        );
        assert!(rx_e1.recv().unwrap().unwrap().is_empty());
        assert_eq!(
            wp_e1.get_file_writer().close().unwrap() as usize,
            e1_batch.len()
        );

        // Mark mapper 0 finished (attempt 0) => late speculative push returns MAP_ENDED.
        attempts.set(0, 0);
        let (cb2, rx2) = capture_callback();
        fixture.handler.handle_push_data(
            PushData::with_request_id(
                3,
                PartitionMode::Primary.mode(),
                shuffle_key,
                "0-0",
                ManagedBuffer::from_bytes(make_reduce_batch(0, 1, 3, b"speculative")),
            ),
            cb2,
        );
        let resp2 = rx2.recv().unwrap().unwrap();
        assert_eq!(resp2.as_ref(), &[StatusCode::MapEnded.value()]);

        // Case 2: No shuffle_mapper_attempts entry (e.g., post-restart recovery), but
        // StorageManager still knows about the shuffle key => HARD_SPLIT.
        fixture.state.shuffle_mapper_attempts().remove(shuffle_key);
        let (cb3, rx3) = capture_callback();
        fixture.handler.handle_push_data(
            PushData::with_request_id(
                4,
                PartitionMode::Primary.mode(),
                shuffle_key,
                "0-0",
                ManagedBuffer::from_bytes(make_reduce_batch(0, 0, 4, b"post-restart")),
            ),
            cb3,
        );
        assert_eq!(
            rx3.recv().unwrap().unwrap().as_ref(),
            &[StatusCode::HardSplit.value()]
        );

        // Unknown shuffle key => PUSH_DATA_FAIL_PARTITION_NOT_FOUND.
        let (cb4, rx4) = capture_callback();
        fixture.handler.handle_push_data(
            PushData::with_request_id(
                5,
                PartitionMode::Primary.mode(),
                "unknown-app-99",
                "0-0",
                ManagedBuffer::from_bytes(make_reduce_batch(0, 0, 5, b"missing")),
            ),
            cb4,
        );
        let err4 = rx4.recv().unwrap().unwrap_err();
        assert_eq!(
            err4.status_code(),
            Some(StatusCode::PushDataFailPartitionNotFound)
        );
    }

    #[test]
    fn reduce_push_data_soft_split_hard_split_disk_full_shutdown_and_closed() {
        let fixture = create_worker_fixture(&[
            ("celeborn.worker.shuffle.partitionSplit.min", "16"),
            ("celeborn.worker.shuffle.partitionSplit.max", "128"),
        ]);

        // Soft split threshold = 32 bytes, max = 128 bytes.
        let wp_soft = reserve_partition(
            &fixture,
            "app-sp",
            0,
            0,
            0,
            PartitionMode::Primary,
            None,
            32,
            PartitionSplitMode::Soft,
            PartitionType::Reduce,
            true,
            false,
        );
        let wp_hard = reserve_partition(
            &fixture,
            "app-sp",
            0,
            1,
            0,
            PartitionMode::Primary,
            None,
            32,
            PartitionSplitMode::Hard,
            PartitionType::Reduce,
            true,
            false,
        );
        let wp_replica = reserve_partition(
            &fixture,
            "app-sp",
            0,
            2,
            0,
            PartitionMode::Replica,
            None,
            32,
            PartitionSplitMode::Hard,
            PartitionType::Reduce,
            true,
            false,
        );

        // Simulate flushed bytes exceeding split_threshold (64 > 32, < 128).
        wp_soft
            .get_file_writer()
            .get_disk_file_info()
            .unwrap()
            .update_bytes_flushed(64);
        wp_hard
            .get_file_writer()
            .get_disk_file_info()
            .unwrap()
            .update_bytes_flushed(64);
        wp_replica
            .get_file_writer()
            .get_disk_file_info()
            .unwrap()
            .update_bytes_flushed(64);

        // Soft split returns SOFT_SPLIT (and still writes the batch).
        let (cb_s, rx_s) = capture_callback();
        fixture.handler.handle_push_data(
            PushData::with_request_id(
                10,
                PartitionMode::Primary.mode(),
                "app-sp-0",
                "0-0",
                ManagedBuffer::from_bytes(make_reduce_batch(0, 0, 1, b"soft-payload")),
            ),
            cb_s,
        );
        assert_eq!(
            rx_s.recv().unwrap().unwrap().as_ref(),
            &[StatusCode::SoftSplit.value()]
        );

        // Soft split exceeding partition_split_maximum_size (128) escalates to HARD_SPLIT.
        wp_soft
            .get_file_writer()
            .get_disk_file_info()
            .unwrap()
            .update_bytes_flushed(100);
        let (cb_s2, rx_s2) = capture_callback();
        fixture.handler.handle_push_data(
            PushData::with_request_id(
                11,
                PartitionMode::Primary.mode(),
                "app-sp-0",
                "0-0",
                ManagedBuffer::from_bytes(make_reduce_batch(0, 0, 2, b"too-large")),
            ),
            cb_s2,
        );
        assert_eq!(
            rx_s2.recv().unwrap().unwrap().as_ref(),
            &[StatusCode::HardSplit.value()]
        );

        // Hard split mode above threshold immediately returns HARD_SPLIT.
        let (cb_h, rx_h) = capture_callback();
        fixture.handler.handle_push_data(
            PushData::with_request_id(
                12,
                PartitionMode::Primary.mode(),
                "app-sp-0",
                "1-0",
                ManagedBuffer::from_bytes(make_reduce_batch(0, 0, 3, b"hard")),
            ),
            cb_h,
        );
        assert_eq!(
            rx_h.recv().unwrap().unwrap().as_ref(),
            &[StatusCode::HardSplit.value()]
        );

        // Replica does NOT split on split_threshold alone.
        let (cb_r, rx_r) = capture_callback();
        fixture.handler.handle_push_data(
            PushData::with_request_id(
                13,
                PartitionMode::Replica.mode(),
                "app-sp-0",
                "2-0",
                ManagedBuffer::from_bytes(make_reduce_batch(0, 0, 4, b"replica-ok")),
            ),
            cb_r,
        );
        assert!(rx_r.recv().unwrap().unwrap().is_empty());

        // Disk full (HIGH_DISK_USAGE) triggers HARD_SPLIT even on replica when fileLen > minSize.
        fixture.state.with_worker_info_mut(|wi| {
            for disk in wi.disk_infos.values_mut() {
                disk.status = DiskStatus::HighDiskUsage;
            }
        });
        assert_eq!(
            fixture
                .handler
                .check_disk_full_and_split(wp_replica.get_file_writer(), false),
            StatusCode::HardSplit
        );

        // Reset disk status and test closed writer + worker shutdown.
        fixture.state.with_worker_info_mut(|wi| {
            for disk in wi.disk_infos.values_mut() {
                disk.status = DiskStatus::Healthy;
                disk.actual_usable_space = 1024 * 1024;
            }
        });
        wp_replica.get_file_writer().close().unwrap();
        let (cb_closed, rx_closed) = capture_callback();
        fixture.handler.handle_push_data(
            PushData::with_request_id(
                14,
                PartitionMode::Replica.mode(),
                "app-sp-0",
                "2-0",
                ManagedBuffer::from_bytes(make_reduce_batch(0, 0, 5, b"after-close")),
            ),
            cb_closed,
        );
        assert_eq!(
            rx_closed.recv().unwrap().unwrap().as_ref(),
            &[StatusCode::HardSplit.value()]
        );
        assert_eq!(wp_replica.get_file_writer().num_pending_writes(), 0);

        // Worker shutdown returns HARD_SPLIT.
        fixture.state.set_shutdown(true);
        let (cb_shut, rx_shut) = capture_callback();
        fixture.handler.handle_push_data(
            PushData::with_request_id(
                15,
                PartitionMode::Primary.mode(),
                "app-sp-0",
                "0-0",
                ManagedBuffer::from_bytes(make_reduce_batch(0, 0, 6, b"shutdown")),
            ),
            cb_shut,
        );
        assert_eq!(
            rx_shut.recv().unwrap().unwrap().as_ref(),
            &[StatusCode::HardSplit.value()]
        );

        let _ = wp_soft.get_file_writer().close();
        let _ = wp_hard.get_file_writer().close();
    }

    #[test]
    fn reduce_push_data_and_merged_congestion_feedback() {
        let fixture = create_worker_fixture(&[
            ("celeborn.worker.congestionControl.enabled", "true"),
            ("celeborn.worker.congestionControl.high.watermark", "100"),
            ("celeborn.worker.congestionControl.low.watermark", "50"),
            (
                "celeborn.worker.congestionControl.user.inactive.interval",
                "60s",
            ),
        ]);

        let clock = FixedClock::new(10_000);
        let mem = FixedMemoryUsage::new(500);
        let cc = CongestionController::with_clock_and_options(
            Arc::clone(&fixture.worker_source),
            10,
            fixture.state.conf(),
            None,
            mem,
            clock,
            false,
        )
        .expect("congestion controller");
        fixture.state.set_congestion_controller(Arc::clone(&cc));

        // Put CongestionController into over-high-watermark state and congest default user.
        cc.check_congestion();
        assert!(cc.is_over_high_watermark());
        let user_ctx = cc.get_user_congestion_context(&UserIdentifier::default());
        user_ctx.update_user_traffic_quota(crate::proto::domain::UserTrafficQuota::new(100, 50));
        user_ctx.update_produce_bytes(1_000_000);
        assert!(cc.is_user_congested(&user_ctx));

        // Attach CC into storage policy via global or re-created writers.
        // Because CongestionController::new/instance is used by PartitionDataWriter::new, install
        // a writer whose context has our congestion context by registering `cc` on storage policy.
        let wp_p = {
            let mut loc = PartitionLocation::new(
                0,
                0,
                "127.0.0.1",
                9091,
                9092,
                9093,
                9094,
                PartitionMode::Primary,
            );
            loc.storage_info.storage_type = crate::proto::domain::StorageType::Ssd;
            let ctx = Arc::new(
                crate::storage::tier_writer::PartitionDataWriterContext::new(
                    1024 * 1024,
                    PartitionSplitMode::Soft,
                    false,
                    loc.clone(),
                    "app-cg",
                    0,
                    UserIdentifier::default(),
                    PartitionType::Reduce,
                    true,
                    false,
                ),
            );
            let policy = Arc::new(
                crate::storage::tier_writer::StoragePolicy::new(
                    fixture.state.conf().clone(),
                    Arc::clone(&fixture.storage_manager)
                        as Arc<dyn crate::storage::tier_writer::TierStorageManager>,
                    Arc::clone(&fixture.worker_source),
                )
                .with_congestion_controller(Arc::clone(&cc)),
            );
            let writer = PartitionDataWriter::new(
                Arc::clone(&fixture.storage_manager)
                    as Arc<dyn crate::storage::tier_writer::TierStorageManager>,
                policy,
                Arc::clone(&fixture.worker_source),
                fixture.state.conf(),
                Arc::clone(fixture.storage_manager.device_monitor()),
                ctx,
            )
            .unwrap();
            let wp = WorkingPartition::new(loc, writer);
            fixture
                .handler
                .working_partitions()
                .add_primary("app-cg-0", wp.clone());
            wp
        };

        let wp_r = {
            let mut loc = PartitionLocation::new(
                1,
                0,
                "127.0.0.1",
                9091,
                9092,
                9093,
                9094,
                PartitionMode::Replica,
            );
            loc.storage_info.storage_type = crate::proto::domain::StorageType::Ssd;
            let ctx = Arc::new(
                crate::storage::tier_writer::PartitionDataWriterContext::new(
                    1024 * 1024,
                    PartitionSplitMode::Soft,
                    false,
                    loc.clone(),
                    "app-cg",
                    0,
                    UserIdentifier::default(),
                    PartitionType::Reduce,
                    true,
                    false,
                ),
            );
            let policy = Arc::new(
                crate::storage::tier_writer::StoragePolicy::new(
                    fixture.state.conf().clone(),
                    Arc::clone(&fixture.storage_manager)
                        as Arc<dyn crate::storage::tier_writer::TierStorageManager>,
                    Arc::clone(&fixture.worker_source),
                )
                .with_congestion_controller(Arc::clone(&cc)),
            );
            let writer = PartitionDataWriter::new(
                Arc::clone(&fixture.storage_manager)
                    as Arc<dyn crate::storage::tier_writer::TierStorageManager>,
                policy,
                Arc::clone(&fixture.worker_source),
                fixture.state.conf(),
                Arc::clone(fixture.storage_manager.device_monitor()),
                ctx,
            )
            .unwrap();
            let wp = WorkingPartition::new(loc, writer);
            fixture
                .handler
                .working_partitions()
                .add_replica("app-cg-0", wp.clone());
            wp
        };

        // Primary PushData -> PUSH_DATA_SUCCESS_PRIMARY_CONGESTED.
        let (cb_p, rx_p) = capture_callback();
        fixture.handler.handle_push_data(
            PushData::with_request_id(
                1,
                PartitionMode::Primary.mode(),
                "app-cg-0",
                "0-0",
                ManagedBuffer::from_bytes(make_reduce_batch(0, 0, 1, b"primary-cong")),
            ),
            cb_p,
        );
        assert_eq!(
            rx_p.recv().unwrap().unwrap().as_ref(),
            &[StatusCode::PushDataSuccessPrimaryCongested.value()]
        );

        // Replica PushData -> PUSH_DATA_SUCCESS_REPLICA_CONGESTED.
        let (cb_r, rx_r) = capture_callback();
        fixture.handler.handle_push_data(
            PushData::with_request_id(
                2,
                PartitionMode::Replica.mode(),
                "app-cg-0",
                "1-0",
                ManagedBuffer::from_bytes(make_reduce_batch(0, 0, 2, b"replica-cong")),
            ),
            cb_r,
        );
        assert_eq!(
            rx_r.recv().unwrap().unwrap().as_ref(),
            &[StatusCode::PushDataSuccessReplicaCongested.value()]
        );

        // Primary PushMergedData -> PUSH_DATA_SUCCESS_PRIMARY_CONGESTED.
        let (cb_mp, rx_mp) = capture_callback();
        fixture.handler.handle_push_merged_data(
            PushMergedData::with_request_id(
                3,
                PartitionMode::Primary.mode(),
                "app-cg-0",
                vec!["0-0".to_string()],
                vec![0],
                ManagedBuffer::from_bytes(make_reduce_batch(0, 0, 3, b"merged-p")),
            ),
            cb_mp,
        );
        assert_eq!(
            rx_mp.recv().unwrap().unwrap().as_ref(),
            &[StatusCode::PushDataSuccessPrimaryCongested.value()]
        );

        // Replica PushMergedData -> PUSH_DATA_SUCCESS_REPLICA_CONGESTED.
        let (cb_mr, rx_mr) = capture_callback();
        fixture.handler.handle_push_merged_data(
            PushMergedData::with_request_id(
                4,
                PartitionMode::Replica.mode(),
                "app-cg-0",
                vec!["1-0".to_string()],
                vec![0],
                ManagedBuffer::from_bytes(make_reduce_batch(0, 0, 4, b"merged-r")),
            ),
            cb_mr,
        );
        assert_eq!(
            rx_mr.recv().unwrap().unwrap().as_ref(),
            &[StatusCode::PushDataSuccessReplicaCongested.value()]
        );

        let _ = wp_p.get_file_writer().close();
        let _ = wp_r.get_file_writer().close();
    }

    #[test]
    fn reduce_push_merged_data_writes_slices_and_encodes_split_partition_info() {
        let fixture = create_worker_fixture(&[
            ("celeborn.worker.shuffle.partitionSplit.min", "16"),
            ("celeborn.worker.shuffle.partitionSplit.max", "1024"),
        ]);
        let wp0 = reserve_partition(
            &fixture,
            "app-m",
            0,
            0,
            0,
            PartitionMode::Primary,
            None,
            1024,
            PartitionSplitMode::Soft,
            PartitionType::Reduce,
            true,
            false,
        );
        let wp1 = reserve_partition(
            &fixture,
            "app-m",
            0,
            1,
            0,
            PartitionMode::Primary,
            None,
            32,
            PartitionSplitMode::Soft,
            PartitionType::Reduce,
            true,
            false,
        );
        let wp2 = reserve_partition(
            &fixture,
            "app-m",
            0,
            2,
            0,
            PartitionMode::Primary,
            None,
            32,
            PartitionSplitMode::Hard,
            PartitionType::Reduce,
            true,
            false,
        );

        // wp1 triggers SOFT_SPLIT; wp2 triggers HARD_SPLIT.
        wp1.get_file_writer()
            .get_disk_file_info()
            .unwrap()
            .update_bytes_flushed(64);
        wp2.get_file_writer()
            .get_disk_file_info()
            .unwrap()
            .update_bytes_flushed(64);

        let b0 = make_reduce_batch(1, 0, 0, b"part0-data");
        let b1 = make_reduce_batch(1, 0, 1, b"part1-soft");
        let b2 = make_reduce_batch(1, 0, 2, b"part2-hard-skip");
        let mut merged_body = BytesMut::new();
        let off0 = 0i32;
        merged_body.extend_from_slice(&b0);
        let off1 = merged_body.len() as i32;
        merged_body.extend_from_slice(&b1);
        let off2 = merged_body.len() as i32;
        merged_body.extend_from_slice(&b2);

        let (cb, rx) = capture_callback();
        fixture.handler.handle_push_merged_data(
            PushMergedData::with_request_id(
                77,
                PartitionMode::Primary.mode(),
                "app-m-0",
                vec!["0-0".into(), "1-0".into(), "2-0".into()],
                vec![off0, off1, off2],
                ManagedBuffer::from_bytes(merged_body.freeze()),
            ),
            cb,
        );

        let resp = rx.recv().unwrap().unwrap();
        assert_eq!(resp[0], StatusCode::HardSplit.value());
        let pb_info = decode_replica_split_partition_info(resp.slice(1..))
            .expect("valid PbPushMergedDataSplitPartitionInfo");
        assert_eq!(pb_info.split_partition_indexes, vec![1, 2]);
        assert_eq!(
            pb_info.status_codes,
            vec![
                i32::from(StatusCode::SoftSplit.value()),
                i32::from(StatusCode::HardSplit.value()),
            ]
        );

        // Close and verify wp0 & wp1 received their exact slices while wp2 (HARD_SPLIT) was skipped.
        wp0.get_file_writer().close().unwrap();
        wp1.get_file_writer().close().unwrap();
        wp2.get_file_writer().close().unwrap();
        assert_eq!(
            fs::read(wp0.get_file_writer().get_file_path()).unwrap(),
            b0.as_ref()
        );
        assert_eq!(
            fs::read(wp1.get_file_writer().get_file_path()).unwrap(),
            b1.as_ref()
        );
        assert!(fs::read(wp2.get_file_writer().get_file_path())
            .unwrap()
            .is_empty());

        // Malformed offsets rejected cleanly without panicking.
        let (cb_bad, rx_bad) = capture_callback();
        fixture.handler.handle_push_merged_data(
            PushMergedData::with_request_id(
                78,
                PartitionMode::Primary.mode(),
                "app-m-0",
                vec!["0-0".into(), "1-0".into()],
                vec![0],
                ManagedBuffer::from_bytes(b0),
            ),
            cb_bad,
        );
        assert!(rx_bad.recv().unwrap().is_err());
    }

    fn is_permission_denied(err: &CelebornError) -> bool {
        match err {
            CelebornError::Io(io_err) => io_err.kind() == std::io::ErrorKind::PermissionDenied,
            other => other.to_string().contains("Operation not permitted"),
        }
    }

    fn force_duplex() -> bool {
        std::env::var_os("CELEBORN_TEST_FORCE_DUPLEX")
            .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"))
    }

    async fn try_create_server(
        ctx: &TransportContext,
        bootstraps: Vec<Arc<dyn TransportServerBootstrap>>,
    ) -> Option<TransportServer> {
        if force_duplex() {
            return None;
        }
        match ctx.create_server(Some("127.0.0.1"), 0, bootstraps).await {
            Ok(server) => Some(server),
            Err(ref err) if is_permission_denied(err) => None,
            Err(err) => panic!("bind TransportServer: {err:?}"),
        }
    }

    struct TestPushConnection {
        client: TransportClient,
        factory: Option<TransportClientFactory>,
        server: Option<TransportServer>,
        _server_channel: Option<TransportChannelHandler>,
    }

    impl TestPushConnection {
        async fn connect(
            server_ctx: &TransportContext,
            server_bootstraps: Vec<Arc<dyn TransportServerBootstrap>>,
            client_conf: TransportConf,
            client_bootstraps: Vec<Arc<dyn TransportClientBootstrap>>,
        ) -> Self {
            static NEXT_CLIENT_PORT: AtomicU16 = AtomicU16::new(41_000);
            if let Some(server) = try_create_server(server_ctx, server_bootstraps.clone()).await {
                let client_ctx = TransportContext::new(client_conf, Arc::new(NoOpMessageHandler))
                    .expect("client ctx");
                let factory = client_ctx
                    .create_client_factory(client_bootstraps)
                    .expect("client factory");
                let client = factory
                    .create_client("127.0.0.1", server.port())
                    .await
                    .expect("connect to push server");
                return Self {
                    client,
                    factory: Some(factory),
                    server: Some(server),
                    _server_channel: None,
                };
            }

            // Sandboxed fallback: exercise the exact same TransportChannelHandler,
            // SASL bootstrap, framing, and PushDataHandler pipeline over an in-memory duplex.
            let client_port = NEXT_CLIENT_PORT.fetch_add(1, Ordering::Relaxed);
            let server_addr = SocketAddr::from(([127, 0, 0, 1], 19_092));
            let client_addr = SocketAddr::from(([127, 0, 0, 1], client_port));
            let (server_io, client_io) = tokio::io::duplex(256 * 1024);

            let mut resolved_handler = Arc::clone(server_ctx.msg_handler());
            for bootstrap in &server_bootstraps {
                resolved_handler = bootstrap.do_bootstrap(Some(client_addr), resolved_handler);
            }
            let server_channel = server_ctx
                .initialize_pipeline(
                    server_io,
                    Some(server_addr),
                    Some(client_addr),
                    resolved_handler,
                    false,
                )
                .expect("initialize in-memory server pipeline");

            let client = TransportClient::from_stream(
                client_io,
                client_conf,
                Some(client_addr),
                Some(server_addr),
                ConnectionOptions::default(),
            );
            for bootstrap in &client_bootstraps {
                bootstrap
                    .do_bootstrap(&client)
                    .await
                    .expect("client bootstrap over duplex");
            }
            Self {
                client,
                factory: None,
                server: None,
                _server_channel: Some(server_channel),
            }
        }

        fn close(self) {
            self.client.close();
            if let Some(factory) = self.factory {
                factory.close();
            }
            if let Some(server) = self.server {
                server.close();
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn live_tcp_primary_to_replica_replication_and_split_union() {
        let primary_fix = create_worker_fixture(&[
            ("celeborn.worker.shuffle.partitionSplit.min", "16"),
            ("celeborn.worker.shuffle.partitionSplit.max", "1024"),
        ]);
        let replica_fix = create_worker_fixture(&[
            ("celeborn.worker.shuffle.partitionSplit.min", "16"),
            ("celeborn.worker.shuffle.partitionSplit.max", "1024"),
        ]);

        // Start replica TransportServer on loopback.
        let rep_server_conf = TransportConf::from_celeborn_conf(
            replica_fix.state.conf(),
            transport_module::REPLICATE_MODULE,
            2,
        )
        .expect("rep server conf");
        let rep_ctx = TransportContext::new(
            rep_server_conf,
            Arc::clone(&replica_fix.handler) as Arc<dyn BaseMessageHandler>,
        )
        .expect("replica context");
        let Some(rep_server) = try_create_server(&rep_ctx, Vec::new()).await else {
            return;
        };
        let rep_port = rep_server.port() as i32;

        // Wire primary's replicate TransportClientFactory.
        let rep_client_conf = TransportConf::from_celeborn_conf(
            primary_fix.state.conf(),
            transport_module::REPLICATE_MODULE,
            2,
        )
        .expect("rep client conf");
        let rep_client_ctx = TransportContext::new(rep_client_conf, Arc::new(NoOpMessageHandler))
            .expect("rep client context");
        let rep_factory = Arc::new(
            rep_client_ctx
                .create_client_factory(Vec::new())
                .expect("replicate client factory"),
        );
        primary_fix
            .state
            .set_replicate_client_factory(Arc::clone(&rep_factory));

        // Start primary push TransportServer.
        let push_server_conf = TransportConf::from_celeborn_conf(
            primary_fix.state.conf(),
            transport_module::PUSH_MODULE,
            2,
        )
        .expect("push server conf");
        let push_ctx = TransportContext::new(
            push_server_conf,
            Arc::clone(&primary_fix.handler) as Arc<dyn BaseMessageHandler>,
        )
        .expect("push context");
        let Some(push_server) = try_create_server(&push_ctx, Vec::new()).await else {
            rep_factory.close();
            rep_server.close();
            return;
        };
        let push_port = push_server.port();

        // Reserve matching primary + replica partitions (0-0 and 1-0).
        let peer_loc0 = PartitionLocation::new(
            0,
            0,
            "127.0.0.1",
            9191,
            9192,
            9193,
            rep_port,
            PartitionMode::Replica,
        );
        let peer_loc1 = PartitionLocation::new(
            1,
            0,
            "127.0.0.1",
            9191,
            9192,
            9193,
            rep_port,
            PartitionMode::Replica,
        );
        let p_wp0 = reserve_partition(
            &primary_fix,
            "app-repl",
            0,
            0,
            0,
            PartitionMode::Primary,
            Some(peer_loc0),
            1024 * 1024,
            PartitionSplitMode::Soft,
            PartitionType::Reduce,
            true,
            false,
        );
        let p_wp1 = reserve_partition(
            &primary_fix,
            "app-repl",
            0,
            1,
            0,
            PartitionMode::Primary,
            Some(peer_loc1),
            32,
            PartitionSplitMode::Soft,
            PartitionType::Reduce,
            true,
            false,
        );
        let r_wp0 = reserve_partition(
            &replica_fix,
            "app-repl",
            0,
            0,
            0,
            PartitionMode::Replica,
            None,
            1024 * 1024,
            PartitionSplitMode::Soft,
            PartitionType::Reduce,
            true,
            false,
        );
        let r_wp1 = reserve_partition(
            &replica_fix,
            "app-repl",
            0,
            1,
            0,
            PartitionMode::Replica,
            None,
            1024 * 1024,
            PartitionSplitMode::Soft,
            PartitionType::Reduce,
            true,
            false,
        );

        // Client pushes to primary PushData server.
        let client_conf = TransportConf::from_celeborn_conf(
            &CelebornConf::new(),
            transport_module::DATA_MODULE,
            2,
        )
        .expect("client conf");
        let client_ctx =
            TransportContext::new(client_conf, Arc::new(NoOpMessageHandler)).expect("client ctx");
        let client_factory = client_ctx
            .create_client_factory(Vec::new())
            .expect("client factory");
        let client = client_factory
            .create_client("127.0.0.1", push_port)
            .await
            .expect("connect to primary");

        // 1. Live PushData replicated to replica.
        let batch0 = make_reduce_batch(0, 0, 1, b"live-replicated-tcp-payload");
        let push_resp = client
            .push_data_async(
                PushData::new(
                    PartitionMode::Primary.mode(),
                    "app-repl-0",
                    "0-0",
                    ManagedBuffer::from_bytes(batch0.clone()),
                ),
                Duration::from_secs(10),
            )
            .await
            .expect("replicated push_data");
        assert!(push_resp.is_empty());

        // 2. Live PushMergedData where primary sees SOFT_SPLIT on idx 1 AND replica disk-full
        //    triggers HARD_SPLIT on idx 1 -> union preserves HARD_SPLIT priority!
        p_wp1
            .get_file_writer()
            .get_disk_file_info()
            .unwrap()
            .update_bytes_flushed(64);
        r_wp1
            .get_file_writer()
            .get_disk_file_info()
            .unwrap()
            .update_bytes_flushed(64);
        replica_fix.state.with_worker_info_mut(|wi| {
            for disk in wi.disk_infos.values_mut() {
                disk.status = DiskStatus::HighDiskUsage;
            }
        });

        let mb0 = make_reduce_batch(0, 0, 2, b"merged-part0");
        let mb1 = make_reduce_batch(0, 0, 3, b"merged-part1");
        let mut merged_buf = BytesMut::new();
        merged_buf.extend_from_slice(&mb0);
        let off1 = merged_buf.len() as i32;
        merged_buf.extend_from_slice(&mb1);

        let merged_resp = client
            .push_merged_data_async(
                PushMergedData::new(
                    PartitionMode::Primary.mode(),
                    "app-repl-0",
                    vec!["0-0".into(), "1-0".into()],
                    vec![0, off1],
                    ManagedBuffer::from_bytes(merged_buf.freeze()),
                ),
                Duration::from_secs(10),
            )
            .await
            .expect("replicated push_merged_data");

        assert_eq!(merged_resp[0], StatusCode::HardSplit.value());
        let split_info = decode_replica_split_partition_info(merged_resp.slice(1..))
            .expect("decode unioned split info");
        assert_eq!(split_info.split_partition_indexes, vec![1]);
        assert_eq!(
            split_info.status_codes,
            vec![i32::from(StatusCode::HardSplit.value())]
        );

        // Verify partition 0-0 contains identical data on BOTH primary and replica!
        p_wp0.get_file_writer().close().unwrap();
        r_wp0.get_file_writer().close().unwrap();
        p_wp1.get_file_writer().close().unwrap();
        r_wp1.get_file_writer().close().unwrap();

        let primary_bytes = fs::read(p_wp0.get_file_writer().get_file_path()).unwrap();
        let replica_bytes = fs::read(r_wp0.get_file_writer().get_file_path()).unwrap();
        let mut expected = Vec::new();
        expected.extend_from_slice(&batch0);
        expected.extend_from_slice(&mb0);
        assert_eq!(primary_bytes, expected);
        assert_eq!(replica_bytes, expected);

        client_factory.close();
        rep_factory.close();
        push_server.close();
        rep_server.close();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn live_tls_primary_to_replica_replication_over_pkcs12() {
        let cert_dir = TempDir::new().expect("cert tempdir");
        let keystore_path = cert_dir.path().join("worker.jks");
        let truststore_path = cert_dir.path().join("truststore.jks");
        let password = "changeit";

        let material = generate_self_signed_pkcs12_file(
            &keystore_path,
            "celeborn-worker",
            password,
            &SelfSignedCertificateConfig::default(),
        )
        .expect("generate pkcs12 keystore");
        write_pkcs12_truststore(
            &truststore_path,
            &[("celeborn-worker", material.cert_chain()[0].clone())],
            password,
        )
        .expect("write pkcs12 truststore");

        let server_ssl = SslFactory::builder()
            .requested_protocol(Some("TLSv1.3"))
            .key_store(Some(keystore_path.clone()), Some(password.to_string()))
            .trust_store(
                Some(truststore_path.clone()),
                Some(password.to_string()),
                false,
                Duration::ZERO,
            )
            .build()
            .expect("server SslFactory");
        let client_ssl = SslFactory::builder()
            .requested_protocol(Some("TLSv1.3"))
            .trust_store(
                Some(truststore_path.clone()),
                Some(password.to_string()),
                false,
                Duration::ZERO,
            )
            .build()
            .expect("client SslFactory");

        let primary_fix = create_worker_fixture(&[]);
        let replica_fix = create_worker_fixture(&[]);

        // TLS replica server.
        let rep_server_conf = TransportConf::from_celeborn_conf(
            replica_fix.state.conf(),
            transport_module::REPLICATE_MODULE,
            2,
        )
        .expect("rep server conf");
        let rep_ctx = TransportContext::builder(
            rep_server_conf,
            Arc::clone(&replica_fix.handler) as Arc<dyn BaseMessageHandler>,
        )
        .ssl_factory(Some(server_ssl))
        .build()
        .expect("TLS replica context");
        let Some(rep_server) = try_create_server(&rep_ctx, Vec::new()).await else {
            return;
        };
        let rep_port = rep_server.port() as i32;

        // TLS replicate client factory on primary.
        let rep_client_conf = TransportConf::from_celeborn_conf(
            primary_fix.state.conf(),
            transport_module::REPLICATE_MODULE,
            2,
        )
        .expect("rep client conf");
        let rep_client_ctx =
            TransportContext::builder(rep_client_conf, Arc::new(NoOpMessageHandler))
                .ssl_factory(Some(client_ssl))
                .build()
                .expect("TLS client context");
        let rep_factory = Arc::new(
            rep_client_ctx
                .create_client_factory(Vec::new())
                .expect("TLS replicate client factory"),
        );
        primary_fix
            .state
            .set_replicate_client_factory(Arc::clone(&rep_factory));

        let peer_loc = PartitionLocation::new(
            0,
            0,
            "127.0.0.1",
            9291,
            9292,
            9293,
            rep_port,
            PartitionMode::Replica,
        );
        let p_wp = reserve_partition(
            &primary_fix,
            "app-tls",
            0,
            0,
            0,
            PartitionMode::Primary,
            Some(peer_loc),
            1024 * 1024,
            PartitionSplitMode::Soft,
            PartitionType::Reduce,
            true,
            false,
        );
        let r_wp = reserve_partition(
            &replica_fix,
            "app-tls",
            0,
            0,
            0,
            PartitionMode::Replica,
            None,
            1024 * 1024,
            PartitionSplitMode::Soft,
            PartitionType::Reduce,
            true,
            false,
        );

        let batch = make_reduce_batch(2, 0, 9, b"tls-encrypted-replica-data");
        let (tx, rx) = oneshot::channel();
        let shared_tx = Arc::new(Mutex::new(Some(tx)));
        let tx_s = Arc::clone(&shared_tx);
        let tx_f = Arc::clone(&shared_tx);
        let cb = rpc_callback(
            move |b| {
                if let Some(s) = tx_s.lock().take() {
                    let _ = s.send(Ok(b));
                }
            },
            move |e| {
                if let Some(s) = tx_f.lock().take() {
                    let _ = s.send(Err(e));
                }
            },
        );

        primary_fix.handler.handle_push_data(
            PushData::with_request_id(
                55,
                PartitionMode::Primary.mode(),
                "app-tls-0",
                "0-0",
                ManagedBuffer::from_bytes(batch.clone()),
            ),
            cb,
        );

        let resp = rx
            .await
            .expect("oneshot")
            .expect("TLS replicated push success");
        assert!(resp.is_empty());

        p_wp.get_file_writer().close().unwrap();
        r_wp.get_file_writer().close().unwrap();
        assert_eq!(
            fs::read(p_wp.get_file_writer().get_file_path()).unwrap(),
            batch.as_ref()
        );
        assert_eq!(
            fs::read(r_wp.get_file_writer().get_file_path()).unwrap(),
            batch.as_ref()
        );

        rep_factory.close();
        rep_server.close();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn unavailable_peer_tracking_and_fast_fail() {
        let fixture = create_worker_fixture(&[
            ("celeborn.replicate.io.maxRetries", "1"),
            ("celeborn.replicate.io.retryWait", "1ms"),
        ]);

        // Bind and immediately drop a TCP listener to obtain an unused loopback port.
        // In sandboxes where TCP bind is denied (EPERM), any unserved loopback port also
        // fails to connect and exercises the exact same unavailable-peer fast-fail path.
        let dead_port = match tokio::net::TcpListener::bind("127.0.0.1:0").await {
            Ok(listener) => listener.local_addr().unwrap().port() as i32,
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => 59_999,
            Err(err) => panic!("bind temp listener: {err:?}"),
        };

        let rep_client_conf = TransportConf::from_celeborn_conf(
            fixture.state.conf(),
            transport_module::REPLICATE_MODULE,
            2,
        )
        .expect("rep client conf");
        let rep_client_ctx = TransportContext::new(rep_client_conf, Arc::new(NoOpMessageHandler))
            .expect("rep client ctx");
        let rep_factory = Arc::new(
            rep_client_ctx
                .create_client_factory(Vec::new())
                .expect("rep factory"),
        );
        fixture
            .state
            .set_replicate_client_factory(Arc::clone(&rep_factory));

        let dead_peer = PartitionLocation::new(
            0,
            0,
            "127.0.0.1",
            9391,
            9392,
            9393,
            dead_port,
            PartitionMode::Replica,
        );
        let wp = reserve_partition(
            &fixture,
            "app-fail",
            0,
            0,
            0,
            PartitionMode::Primary,
            Some(dead_peer.clone()),
            1024 * 1024,
            PartitionSplitMode::Soft,
            PartitionType::Reduce,
            true,
            false,
        );

        // First push attempts connect -> fails -> records peer in unavailable_peers.
        let (tx1, rx1) = oneshot::channel();
        let stx1 = Arc::new(Mutex::new(Some(tx1)));
        let (s1, f1) = (Arc::clone(&stx1), Arc::clone(&stx1));
        fixture.handler.handle_push_data(
            PushData::with_request_id(
                1,
                PartitionMode::Primary.mode(),
                "app-fail-0",
                "0-0",
                ManagedBuffer::from_bytes(make_reduce_batch(0, 0, 1, b"first-try")),
            ),
            rpc_callback(
                move |b| {
                    if let Some(s) = s1.lock().take() {
                        let _ = s.send(Ok(b));
                    }
                },
                move |e| {
                    if let Some(s) = f1.lock().take() {
                        let _ = s.send(Err(e));
                    }
                },
            ),
        );
        let err1 = rx1.await.unwrap().unwrap_err();
        assert_eq!(
            err1.status_code(),
            Some(StatusCode::PushDataCreateConnectionFailReplica)
        );
        let peer_info = peer_worker_info(&dead_peer);
        assert!(fixture.state.is_peer_unavailable(&peer_info));
        assert_eq!(
            fixture
                .worker_source
                .get_counter_count(WorkerSource::REPLICATE_DATA_CREATE_CONNECTION_FAIL_COUNT),
            1
        );

        // Second push fast-fails synchronously via unavailable_peers without incrementing pending.
        let (cb2, rx2) = capture_callback();
        fixture.handler.handle_push_data(
            PushData::with_request_id(
                2,
                PartitionMode::Primary.mode(),
                "app-fail-0",
                "0-0",
                ManagedBuffer::from_bytes(make_reduce_batch(0, 0, 2, b"fast-fail")),
            ),
            cb2,
        );
        let err2 = rx2.recv().unwrap().unwrap_err();
        assert_eq!(
            err2.status_code(),
            Some(StatusCode::PushDataCreateConnectionFailReplica)
        );
        assert_eq!(wp.get_file_writer().num_pending_writes(), 0);
        assert_eq!(
            fixture
                .worker_source
                .get_counter_count(WorkerSource::REPLICATE_DATA_CREATE_CONNECTION_FAIL_COUNT),
            2
        );

        // PushMergedData also fast-fails cleanly.
        let (cb3, rx3) = capture_callback();
        fixture.handler.handle_push_merged_data(
            PushMergedData::with_request_id(
                3,
                PartitionMode::Primary.mode(),
                "app-fail-0",
                vec!["0-0".into()],
                vec![0],
                ManagedBuffer::from_bytes(make_reduce_batch(0, 0, 3, b"merged-fast-fail")),
            ),
            cb3,
        );
        let err3 = rx3.recv().unwrap().unwrap_err();
        assert_eq!(
            err3.status_code(),
            Some(StatusCode::PushDataCreateConnectionFailReplica)
        );
        assert_eq!(wp.get_file_writer().num_pending_writes(), 0);

        let _ = wp.get_file_writer().close();
        rep_factory.close();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn map_partition_protobuf_and_legacy_rpcs_and_segment_start() {
        let fixture = create_worker_fixture(&[]);
        let wp = reserve_partition(
            &fixture,
            "app-map",
            0,
            0,
            0,
            PartitionMode::Primary,
            None,
            1024 * 1024,
            PartitionSplitMode::Soft,
            PartitionType::Map,
            true,
            true,
        );
        let wp_legacy = reserve_partition(
            &fixture,
            "app-map",
            0,
            1,
            0,
            PartitionMode::Primary,
            None,
            1024 * 1024,
            PartitionSplitMode::Soft,
            PartitionType::Map,
            true,
            false,
        );

        let server_conf = TransportConf::from_celeborn_conf(
            fixture.state.conf(),
            transport_module::PUSH_MODULE,
            2,
        )
        .expect("server conf");
        let server_ctx = TransportContext::new(
            server_conf,
            Arc::clone(&fixture.handler) as Arc<dyn BaseMessageHandler>,
        )
        .expect("map server ctx");
        let client_conf = TransportConf::from_celeborn_conf(
            &CelebornConf::new(),
            transport_module::DATA_MODULE,
            2,
        )
        .expect("client conf");
        let conn =
            TestPushConnection::connect(&server_ctx, Vec::new(), client_conf, Vec::new()).await;
        let client = &conn.client;

        // 1. PbPushDataHandShake
        let hs = TransportMessage::from_proto(
            ProtoMessageType::PushDataHandShake,
            &PbPushDataHandShake {
                mode: pb_partition_location::Mode::Primary as i32,
                shuffle_key: "app-map-0".into(),
                partition_unique_id: "0-0".into(),
                attempt_id: 0,
                num_partitions: 2,
                buffer_size: 4096,
            },
        )
        .to_bytes();
        assert!(client
            .send_rpc_async(hs, Duration::from_secs(5))
            .await
            .expect("handshake")
            .is_empty());

        // 2. PbRegionStart
        let rs = TransportMessage::from_proto(
            ProtoMessageType::RegionStart,
            &PbRegionStart {
                mode: pb_partition_location::Mode::Primary as i32,
                shuffle_key: "app-map-0".into(),
                partition_unique_id: "0-0".into(),
                attempt_id: 0,
                current_region_index: 0,
                is_broadcast: false,
            },
        )
        .to_bytes();
        assert!(client
            .send_rpc_async(rs, Duration::from_secs(5))
            .await
            .expect("region start")
            .is_empty());

        // 3. PbSegmentStart (segment-granular map partition)
        let ss = TransportMessage::from_proto(
            ProtoMessageType::SegmentStart,
            &PbSegmentStart {
                mode: pb_partition_location::Mode::Primary as i32,
                shuffle_key: "app-map-0".into(),
                partition_unique_id: "0-0".into(),
                attempt_id: 0,
                sub_partition_id: 0,
                segment_id: 0,
            },
        )
        .to_bytes();
        assert!(client
            .send_rpc_async(ss, Duration::from_secs(5))
            .await
            .expect("segment start")
            .is_empty());

        // 4. Map partition PushData (16-byte BE record header + payload)
        let record = make_map_record(0, 0, 1, b"map-segment-record-payload");
        assert!(client
            .push_data_async(
                PushData::new(
                    PartitionMode::Primary.mode(),
                    "app-map-0",
                    "0-0",
                    ManagedBuffer::from_bytes(record.clone()),
                ),
                Duration::from_secs(5),
            )
            .await
            .expect("map push_data")
            .is_empty());

        // 5. PbRegionFinish
        let rf = TransportMessage::from_proto(
            ProtoMessageType::RegionFinish,
            &PbRegionFinish {
                mode: pb_partition_location::Mode::Primary as i32,
                shuffle_key: "app-map-0".into(),
                partition_unique_id: "0-0".into(),
                attempt_id: 0,
            },
        )
        .to_bytes();
        assert!(client
            .send_rpc_async(rf, Duration::from_secs(5))
            .await
            .expect("region finish")
            .is_empty());

        // 6. Legacy binary PushDataHandShake / RegionStart / RegionFinish fallback on partition 1-0.
        let legacy_hs = encode_legacy_message(
            MessageType::PushDataHandShake,
            &LegacyPushDataHandShake::new(
                PartitionMode::Primary.mode(),
                "app-map-0",
                "1-0",
                0,
                2,
                4096,
            ),
        );
        assert!(client
            .send_rpc_async(legacy_hs, Duration::from_secs(5))
            .await
            .expect("legacy handshake")
            .is_empty());

        let legacy_rs = encode_legacy_message(
            MessageType::RegionStart,
            &LegacyRegionStart::new(
                PartitionMode::Primary.mode(),
                "app-map-0",
                "1-0",
                0,
                0,
                false,
            ),
        );
        assert!(client
            .send_rpc_async(legacy_rs, Duration::from_secs(5))
            .await
            .expect("legacy region start")
            .is_empty());

        let legacy_rf = encode_legacy_message(
            MessageType::RegionFinish,
            &LegacyRegionFinish::new(PartitionMode::Primary.mode(), "app-map-0", "1-0", 0),
        );
        assert!(client
            .send_rpc_async(legacy_rf, Duration::from_secs(5))
            .await
            .expect("legacy region finish")
            .is_empty());

        // 7. Shutdown returns HARD_SPLIT for split-enabled RegionStart.
        fixture.state.set_shutdown(true);
        let rs_shut = TransportMessage::from_proto(
            ProtoMessageType::RegionStart,
            &PbRegionStart {
                mode: pb_partition_location::Mode::Primary as i32,
                shuffle_key: "app-map-0".into(),
                partition_unique_id: "1-0".into(),
                attempt_id: 0,
                current_region_index: 1,
                is_broadcast: false,
            },
        )
        .to_bytes();
        let shut_resp = client
            .send_rpc_async(rs_shut, Duration::from_secs(5))
            .await
            .expect("shutdown region start");
        assert_eq!(shut_resp.as_ref(), &[StatusCode::HardSplit.value()]);

        // 8. Malformed RpcRequest fails cleanly without panicking.
        let malformed_err = client
            .send_rpc_async(Bytes::from_static(b"\xfe\xfe"), Duration::from_secs(5))
            .await
            .unwrap_err();
        assert!(!malformed_err.to_string().is_empty());

        wp.get_file_writer().close().unwrap();
        wp_legacy.get_file_writer().close().unwrap();
        assert_eq!(
            fs::read(wp.get_file_writer().get_file_path()).unwrap(),
            record.as_ref()
        );

        conn.close();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn sasl_cross_app_isolation_for_push_merged_and_map_rpcs() {
        let fixture = create_worker_fixture(&[]);
        let wp_allowed = reserve_partition(
            &fixture,
            "app-allowed",
            0,
            0,
            0,
            PartitionMode::Primary,
            None,
            1024 * 1024,
            PartitionSplitMode::Soft,
            PartitionType::Reduce,
            true,
            false,
        );
        let wp_other = reserve_partition(
            &fixture,
            "app-other",
            0,
            0,
            0,
            PartitionMode::Primary,
            None,
            1024 * 1024,
            PartitionSplitMode::Soft,
            PartitionType::Reduce,
            true,
            false,
        );
        let wp_other_map = reserve_partition(
            &fixture,
            "app-other",
            1,
            0,
            0,
            PartitionMode::Primary,
            None,
            1024 * 1024,
            PartitionSplitMode::Soft,
            PartitionType::Map,
            true,
            false,
        );

        let registry = Arc::new(SecretRegistryImpl::new());
        registry
            .register("app-allowed", "secret-allowed-123")
            .expect("register allowed");
        registry
            .register("app-other", "secret-other-456")
            .expect("register other");
        let secret_registry: Arc<dyn SecretRegistry> = registry;

        let server_conf = TransportConf::from_celeborn_conf(
            fixture.state.conf(),
            transport_module::PUSH_MODULE,
            2,
        )
        .expect("server conf");
        let server_ctx = TransportContext::new(
            server_conf.clone(),
            Arc::clone(&fixture.handler) as Arc<dyn BaseMessageHandler>,
        )
        .expect("sasl server ctx");
        let server_bootstraps: Vec<Arc<dyn TransportServerBootstrap>> = vec![Arc::new(
            SaslServerBootstrap::new(server_conf, secret_registry),
        )];

        let client_conf = TransportConf::from_celeborn_conf(
            &CelebornConf::new(),
            transport_module::DATA_MODULE,
            2,
        )
        .expect("client conf");
        let client_bootstraps: Vec<Arc<dyn TransportClientBootstrap>> =
            vec![Arc::new(SaslClientBootstrap::new(
                client_conf.clone(),
                "app-allowed",
                SaslCredentials::new("app-allowed", "secret-allowed-123"),
            ))];
        let conn = TestPushConnection::connect(
            &server_ctx,
            server_bootstraps,
            client_conf,
            client_bootstraps,
        )
        .await;
        let client = &conn.client;

        // Own application PushData succeeds.
        let batch = make_reduce_batch(0, 0, 1, b"authorized-payload");
        assert!(client
            .push_data_async(
                PushData::new(
                    PartitionMode::Primary.mode(),
                    "app-allowed-0",
                    "0-0",
                    ManagedBuffer::from_bytes(batch.clone()),
                ),
                Duration::from_secs(5),
            )
            .await
            .expect("authorized push_data")
            .is_empty());

        // Cross-app PushData is rejected.
        let err_push = client
            .push_data_async(
                PushData::new(
                    PartitionMode::Primary.mode(),
                    "app-other-0",
                    "0-0",
                    ManagedBuffer::from_bytes(batch.clone()),
                ),
                Duration::from_secs(5),
            )
            .await
            .unwrap_err();
        assert!(
            err_push.to_string().contains("not authorized"),
            "unexpected error: {err_push}"
        );

        // Cross-app PushMergedData is rejected.
        let err_merged = client
            .push_merged_data_async(
                PushMergedData::new(
                    PartitionMode::Primary.mode(),
                    "app-other-0",
                    vec!["0-0".into()],
                    vec![0],
                    ManagedBuffer::from_bytes(batch),
                ),
                Duration::from_secs(5),
            )
            .await
            .unwrap_err();
        assert!(
            err_merged.to_string().contains("not authorized"),
            "unexpected error: {err_merged}"
        );

        // Cross-app map-partition RpcRequest is rejected.
        let hs = TransportMessage::from_proto(
            ProtoMessageType::PushDataHandShake,
            &PbPushDataHandShake {
                mode: pb_partition_location::Mode::Primary as i32,
                shuffle_key: "app-other-1".into(),
                partition_unique_id: "0-0".into(),
                attempt_id: 0,
                num_partitions: 1,
                buffer_size: 4096,
            },
        )
        .to_bytes();
        let err_map = client
            .send_rpc_async(hs, Duration::from_secs(5))
            .await
            .unwrap_err();
        assert!(
            err_map.to_string().contains("not authorized"),
            "unexpected error: {err_map}"
        );

        wp_allowed.get_file_writer().close().unwrap();
        wp_other.get_file_writer().close().unwrap();
        wp_other_map.get_file_writer().close().unwrap();
        // Verify app-other received zero bytes.
        assert!(fs::read(wp_other.get_file_writer().get_file_path())
            .unwrap()
            .is_empty());

        conn.close();
    }

    #[test]
    fn check_registered_and_working_partition_registry_sync_with_cleanup() {
        let fixture = create_worker_fixture(&[]);
        assert!(fixture.handler.check_registered());
        fixture.state.set_registered(false);
        assert!(!fixture.handler.check_registered());

        let wp = reserve_partition(
            &fixture,
            "app-sync",
            0,
            0,
            0,
            PartitionMode::Primary,
            None,
            1024,
            PartitionSplitMode::Soft,
            PartitionType::Reduce,
            true,
            false,
        );
        assert!(fixture
            .state
            .partition_location_info()
            .get_primary_location("app-sync-0", "0-0")
            .is_some());
        assert!(fixture
            .handler
            .working_partitions()
            .get_primary("app-sync-0", "0-0")
            .is_some());

        // Direct cleanup via WorkerState prunes visibility in WorkingPartitionRegistry too.
        fixture.state.cleanup_shuffle_state("app-sync-0");
        assert!(fixture
            .handler
            .working_partitions()
            .get_primary("app-sync-0", "0-0")
            .is_none());
        let _ = wp.get_file_writer().close();
    }

    #[test]
    fn push_merged_late_push_writer_exception_and_replica_error_classification() {
        let fixture = create_worker_fixture(&[]);
        let shuffle_key = "app-edge-0";

        let wp0 = reserve_partition(
            &fixture,
            "app-edge",
            0,
            0,
            0,
            PartitionMode::Primary,
            None,
            1024 * 1024,
            PartitionSplitMode::Soft,
            PartitionType::Reduce,
            true,
            false,
        );
        let wp1 = reserve_partition(
            &fixture,
            "app-edge",
            0,
            1,
            0,
            PartitionMode::Primary,
            None,
            1024 * 1024,
            PartitionSplitMode::Soft,
            PartitionType::Reduce,
            true,
            false,
        );

        // Remove partition 1-0 and install mapper attempts with map 0 unfinished (-1).
        wp1.get_file_writer().close().unwrap();
        fixture
            .handler
            .working_partitions()
            .remove_primary(shuffle_key, "1-0");
        let attempts = Arc::new(MapperAttempts::new(2));
        fixture
            .state
            .shuffle_mapper_attempts()
            .insert(shuffle_key.to_string(), Arc::clone(&attempts));

        let b0 = make_reduce_batch(0, 0, 1, b"still-live");
        let b1 = make_reduce_batch(0, 0, 2, b"late-hard-split");
        let mut merged = BytesMut::new();
        merged.extend_from_slice(&b0);
        let off1 = merged.len() as i32;
        merged.extend_from_slice(&b1);

        // Late PushMergedData with mapAttempts[0] == -1 marks idx 1 as HARD_SPLIT and writes idx 0.
        let (cb1, rx1) = capture_callback();
        fixture.handler.handle_push_merged_data(
            PushMergedData::with_request_id(
                10,
                PartitionMode::Primary.mode(),
                shuffle_key,
                vec!["0-0".into(), "1-0".into()],
                vec![0, off1],
                ManagedBuffer::from_bytes(merged.clone().freeze()),
            ),
            cb1,
        );
        let resp1 = rx1.recv().unwrap().unwrap();
        assert_eq!(resp1[0], StatusCode::HardSplit.value());
        let pb = decode_replica_split_partition_info(resp1.slice(1..)).unwrap();
        assert_eq!(pb.split_partition_indexes, vec![1]);
        assert_eq!(
            pb.status_codes,
            vec![i32::from(StatusCode::HardSplit.value())]
        );

        // Once mapper 0 finishes (attempt = 0), late PushMergedData returns MAP_ENDED immediately.
        attempts.set(0, 0);
        let (cb2, rx2) = capture_callback();
        fixture.handler.handle_push_merged_data(
            PushMergedData::with_request_id(
                11,
                PartitionMode::Primary.mode(),
                shuffle_key,
                vec!["0-0".into(), "1-0".into()],
                vec![0, off1],
                ManagedBuffer::from_bytes(merged.freeze()),
            ),
            cb2,
        );
        assert_eq!(
            rx2.recv().unwrap().unwrap().as_ref(),
            &[StatusCode::MapEnded.value()]
        );

        // Record a flush exception on wp0 -> PushData fails with PUSH_DATA_WRITE_FAIL_PRIMARY.
        wp0.get_file_writer()
            .notifier()
            .set_exception(io::Error::other("simulated disk write failure"));
        let (cb3, rx3) = capture_callback();
        fixture.handler.handle_push_data(
            PushData::with_request_id(
                12,
                PartitionMode::Primary.mode(),
                shuffle_key,
                "0-0",
                ManagedBuffer::from_bytes(b0),
            ),
            cb3,
        );
        let err3 = rx3.recv().unwrap().unwrap_err();
        assert_eq!(
            err3.status_code(),
            Some(StatusCode::PushDataWriteFailPrimary)
        );
        assert_eq!(
            fixture
                .worker_source
                .get_counter_count(WorkerSource::WRITE_DATA_FAIL_COUNT),
            1
        );

        // Verify all 4 replica failure classifications and exact WorkerSource counters.
        let ws = &fixture.worker_source;
        let r_write = classify_replica_failure(
            ws,
            CelebornError::celeborn_io_status(StatusCode::PushDataWriteFailReplica),
        );
        assert_eq!(
            r_write.status_code(),
            Some(StatusCode::PushDataWriteFailReplica)
        );
        assert_eq!(
            ws.get_counter_count(WorkerSource::REPLICATE_DATA_WRITE_FAIL_COUNT),
            1
        );

        let r_timeout = classify_replica_failure(
            ws,
            CelebornError::celeborn_io_status(StatusCode::PushDataTimeoutReplica),
        );
        assert_eq!(
            r_timeout.status_code(),
            Some(StatusCode::PushDataTimeoutReplica)
        );
        assert_eq!(
            ws.get_counter_count(WorkerSource::REPLICATE_DATA_TIMEOUT_COUNT),
            1
        );

        let r_conn =
            classify_replica_failure(ws, CelebornError::celeborn_io("Connection reset by peer"));
        assert_eq!(
            r_conn.status_code(),
            Some(StatusCode::PushDataConnectionExceptionReplica)
        );
        assert_eq!(
            ws.get_counter_count(WorkerSource::REPLICATE_DATA_CONNECTION_EXCEPTION_COUNT),
            1
        );

        let r_other = classify_replica_failure(ws, CelebornError::celeborn_io("unexpected error"));
        assert_eq!(
            r_other.status_code(),
            Some(StatusCode::PushDataFailNonCriticalCauseReplica)
        );
        assert_eq!(
            ws.get_counter_count(WorkerSource::REPLICATE_DATA_FAIL_NON_CRITICAL_CAUSE_COUNT),
            1
        );

        wp0.get_file_writer()
            .destroy(io::Error::other("cleanup test writer"));
    }
}
