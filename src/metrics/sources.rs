//! Celeborn metric sources and instrumentation trackers.
//!
//! Mirrors Apache Celeborn 0.7.0 metric sources:
//! - [`WorkerSource`] (`WorkerSource.scala`)
//! - [`ResourceConsumptionSource`] (`ResourceConsumptionSource.scala`)
//! - [`SystemMiscSource`] (`SystemMiscSource.scala`)
//! - [`ThreadPoolSource`] (`ThreadPoolSource.scala`)
//! - [`RpcSource`] and [`RpcMetricsTracker`] (`RpcSource.scala`, `RpcMetricsTracker.scala`)
//! - [`NettyMemoryMetrics`] (`NettyMemoryMetrics.java`)

use std::fmt;
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::common::conf::CelebornConf;
use crate::common::utils::Utils;
use crate::proto::domain::RpcNameConstants;
use dashmap::{DashMap, DashSet};
use parking_lot::{Mutex, RwLock};
use rand::RngExt;
use tracing::{debug, info, warn};

use crate::metrics::core::{AbstractSource, Labels, MetricRegistry, Role, Snapshot, Source};

// ============================================================================
// WorkerSource
// ============================================================================

/// Worker metrics source registering all exact Celeborn worker counters, timers,
/// histograms, metadata operation counters, and per-application active connection tracking.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.WorkerSource`.
pub struct WorkerSource {
    inner: AbstractSource,
    app_active_connections: DashMap<String, DashSet<String>>,
    metrics_app_level_enabled: bool,
    configured_db_backend: String,
}

impl fmt::Debug for WorkerSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkerSource")
            .field("inner", &self.inner)
            .field("metrics_app_level_enabled", &self.metrics_app_level_enabled)
            .field("configured_db_backend", &self.configured_db_backend)
            .field("tracked_channels", &self.app_active_connections.len())
            .finish()
    }
}

impl Deref for WorkerSource {
    type Target = AbstractSource;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl Source for WorkerSource {
    #[inline]
    fn source_name(&self) -> &str {
        self.inner.source_name()
    }

    #[inline]
    fn metric_registry(&self) -> &Arc<MetricRegistry> {
        self.inner.metric_registry()
    }

    #[inline]
    fn start_timer(&self, metrics_name: &str, key: &str) {
        self.inner.start_timer(metrics_name, key);
    }

    #[inline]
    fn stop_timer(&self, metrics_name: &str, key: &str) {
        self.inner.stop_timer(metrics_name, key);
    }

    #[inline]
    fn inc_counter(&self, metrics_name: &str, inc_v: i64) {
        self.inner.inc_counter(metrics_name, inc_v);
    }

    #[inline]
    fn sample<T, F>(&self, metrics_name: &str, key: &str, f: F) -> T
    where
        Self: Sized,
        F: FnOnce() -> T,
    {
        self.inner.sample(metrics_name, key, f)
    }

    #[inline]
    fn get_metrics(&self) -> String {
        self.inner.get_metrics()
    }

    fn destroy(&self) {
        self.app_active_connections.clear();
        self.inner.destroy();
    }

    #[inline]
    fn as_abstract_source(&self) -> Option<&AbstractSource> {
        Some(&self.inner)
    }
}

impl WorkerSource {
    pub const SOURCE_NAME: &'static str = "worker";

    // General
    pub const REGISTERED_SHUFFLE_COUNT: &'static str = "RegisteredShuffleCount";
    pub const RUNNING_APPLICATION_COUNT: &'static str = "RunningApplicationCount";
    pub const REGISTER_WITH_MASTER_FAIL_COUNT: &'static str = "RegisterWithMasterFailCount";

    // Fetch data
    pub const OPEN_STREAM_TIME: &'static str = "OpenStreamTime";
    pub const FETCH_MEMORY_CHUNK_TIME: &'static str = "FetchMemoryChunkTime";
    pub const FETCH_LOCAL_CHUNK_TIME: &'static str = "FetchLocalChunkTime";
    pub const ACTIVE_CHUNK_STREAM_COUNT: &'static str = "ActiveChunkStreamCount";
    pub const OPEN_STREAM_SUCCESS_COUNT: &'static str = "OpenStreamSuccessCount";
    pub const OPEN_STREAM_FAIL_COUNT: &'static str = "OpenStreamFailCount";
    pub const FETCH_MEMORY_CHUNK_SUCCESS_COUNT: &'static str = "FetchMemoryChunkSuccessCount";
    pub const FETCH_LOCAL_CHUNK_SUCCESS_COUNT: &'static str = "FetchLocalChunkSuccessCount";
    pub const FETCH_MEMORY_CHUNK_FAIL_COUNT: &'static str = "FetchMemoryChunkFailCount";
    pub const FETCH_LOCAL_CHUNK_FAIL_COUNT: &'static str = "FetchLocalChunkFailCount";
    pub const FETCH_CHUNK_TRANSFER_SIZE: &'static str = "FetchChunkTransferSize";
    pub const FETCH_CHUNK_TRANSFER_TIME: &'static str = "FetchChunkTransferTime";

    // Push data
    pub const PRIMARY_PUSH_DATA_TIME: &'static str = "PrimaryPushDataTime";
    pub const REPLICA_PUSH_DATA_TIME: &'static str = "ReplicaPushDataTime";
    pub const WRITE_DATA_HARD_SPLIT_COUNT: &'static str = "WriteDataHardSplitCount";
    pub const WRITE_DATA_SUCCESS_COUNT: &'static str = "WriteDataSuccessCount";
    pub const WRITE_DATA_FAIL_COUNT: &'static str = "WriteDataFailCount";
    pub const REPLICATE_DATA_FAIL_COUNT: &'static str = "ReplicateDataFailCount";
    pub const REPLICATE_DATA_WRITE_FAIL_COUNT: &'static str = "ReplicateDataWriteFailCount";
    pub const REPLICATE_DATA_CREATE_CONNECTION_FAIL_COUNT: &'static str =
        "ReplicateDataCreateConnectionFailCount";
    pub const REPLICATE_DATA_CONNECTION_EXCEPTION_COUNT: &'static str =
        "ReplicateDataConnectionExceptionCount";
    pub const REPLICATE_DATA_FAIL_NON_CRITICAL_CAUSE_COUNT: &'static str =
        "ReplicateDataFailNonCriticalCauseCount";
    pub const REPLICATE_DATA_TIMEOUT_COUNT: &'static str = "ReplicateDataTimeoutCount";
    pub const PUSH_DATA_HANDSHAKE_FAIL_COUNT: &'static str = "PushDataHandshakeFailCount";
    pub const REGION_START_FAIL_COUNT: &'static str = "RegionStartFailCount";
    pub const REGION_FINISH_FAIL_COUNT: &'static str = "RegionFinishFailCount";
    pub const SEGMENT_START_FAIL_COUNT: &'static str = "SegmentStartFailCount";
    pub const PRIMARY_PUSH_DATA_HANDSHAKE_TIME: &'static str = "PrimaryPushDataHandshakeTime";
    pub const REPLICA_PUSH_DATA_HANDSHAKE_TIME: &'static str = "ReplicaPushDataHandshakeTime";
    pub const PRIMARY_REGION_START_TIME: &'static str = "PrimaryRegionStartTime";
    pub const REPLICA_REGION_START_TIME: &'static str = "ReplicaRegionStartTime";
    pub const PRIMARY_REGION_FINISH_TIME: &'static str = "PrimaryRegionFinishTime";
    pub const REPLICA_REGION_FINISH_TIME: &'static str = "ReplicaRegionFinishTime";
    pub const PRIMARY_SEGMENT_START_TIME: &'static str = "PrimarySegmentStartTime";
    pub const REPLICA_SEGMENT_START_TIME: &'static str = "ReplicaSegmentStartTime";

    // Pause push data
    pub const PAUSE_PUSH_DATA_TIME: &'static str = "PausePushDataTime";
    pub const PAUSE_PUSH_DATA_COUNT: &'static str = "PausePushData";
    pub const PAUSE_PUSH_DATA_STATUS: &'static str = "PausePushDataStatus";
    pub const PAUSE_PUSH_DATA_AND_REPLICATE_TIME: &'static str = "PausePushDataAndReplicateTime";
    pub const PAUSE_PUSH_DATA_AND_REPLICATE_COUNT: &'static str = "PausePushDataAndReplicate";
    pub const PAUSE_PUSH_DATA_AND_REPLICATE_STATUS: &'static str =
        "PausePushDataAndReplicateStatus";

    // Flush
    pub const TAKE_BUFFER_TIME: &'static str = "TakeBufferTime";
    pub const FLUSH_LOCAL_DATA_TIME: &'static str = "FlushLocalDataTime";
    pub const FLUSH_HDFS_DATA_TIME: &'static str = "FlushHdfsDataTime";
    pub const FLUSH_OSS_DATA_TIME: &'static str = "FlushOssDataTime";
    pub const FLUSH_S3_DATA_TIME: &'static str = "FlushS3DataTime";
    pub const COMMIT_FILES_TIME: &'static str = "CommitFilesTime";
    pub const COMMIT_FILES_FAIL_COUNT: &'static str = "CommitFilesFailCount";
    pub const FLUSH_WORKING_QUEUE_SIZE: &'static str = "FlushWorkingQueueSize";
    pub const LOCAL_FLUSH_COUNT: &'static str = "LocalFlushCount";
    pub const LOCAL_FLUSH_SIZE: &'static str = "LocalFlushSize";
    pub const HDFS_FLUSH_COUNT: &'static str = "HdfsFlushCount";
    pub const HDFS_FLUSH_SIZE: &'static str = "HdfsFlushSize";
    pub const OSS_FLUSH_COUNT: &'static str = "OssFlushCount";
    pub const OSS_FLUSH_SIZE: &'static str = "OssFlushSize";
    pub const S3_FLUSH_COUNT: &'static str = "S3FlushCount";
    pub const S3_FLUSH_SIZE: &'static str = "S3FlushSize";

    // Slots
    pub const SLOTS_ALLOCATED: &'static str = "SlotsAllocated";
    pub const ACTIVE_SLOTS_COUNT: &'static str = "ActiveSlotsCount";
    pub const RESERVE_SLOTS_TIME: &'static str = "ReserveSlotsTime";

    // Connection
    pub const ACTIVE_CONNECTION_COUNT: &'static str = "ActiveConnectionCount";

    // Memory
    pub const NETTY_MEMORY: &'static str = "NettyMemory";
    pub const SORT_TIME: &'static str = "SortTime";
    pub const SORT_MEMORY: &'static str = "SortMemory";
    pub const SORTING_FILES: &'static str = "SortingFiles";
    pub const PENDING_SORT_TASKS: &'static str = "PendingSortTasks";
    pub const SORTED_FILES: &'static str = "SortedFiles";
    pub const SORTED_FILE_SIZE: &'static str = "SortedFileSize";
    pub const SORTER_CACHE_HIT_RATE: &'static str = "SorterCacheHitRate";
    pub const DISK_BUFFER: &'static str = "DiskBuffer";
    pub const BUFFER_STREAM_READ_BUFFER: &'static str = "BufferStreamReadBuffer";
    pub const READ_BUFFER_DISPATCHER_REQUESTS_LENGTH: &'static str =
        "ReadBufferDispatcherRequestsLength";
    pub const READ_BUFFER_ALLOCATED_COUNT: &'static str = "ReadBufferAllocatedCount";
    pub const AVAILABLE_READ_BUFFER: &'static str = "AvailableReadBuffer";
    pub const READ_BUFFER_USAGE_RATIO: &'static str = "ReadBufferUsageRatio";
    pub const MEMORY_FILE_STORAGE_SIZE: &'static str = "MemoryFileStorageSize";
    pub const DIRECT_MEMORY_USAGE_RATIO: &'static str = "DirectMemoryUsageRatio";
    pub const EVICTED_FILE_COUNT: &'static str = "EvictedFileCount";
    pub const EVICTED_LOCAL_FILE_COUNT: &'static str = "EvictedLocalFileCount";
    pub const EVICTED_DFS_FILE_COUNT: &'static str = "EvictedDfsFileCount";
    pub const MEMORY_STORAGE_FILE_COUNT: &'static str = "MemoryStorageFileCount";
    pub const IS_HIGH_WORKLOAD: &'static str = "IsHighWorkload";

    // Credit
    pub const ACTIVE_CREDIT_STREAM_COUNT: &'static str = "ActiveCreditStreamCount";
    pub const ACTIVE_MAP_PARTITION_COUNT: &'static str = "ActiveMapPartitionCount";

    // Local device
    pub const DEVICE_OS_FREE_CAPACITY: &'static str = "DeviceOSFreeBytes";
    pub const DEVICE_OS_TOTAL_CAPACITY: &'static str = "DeviceOSTotalBytes";
    pub const DEVICE_CELEBORN_FREE_CAPACITY: &'static str = "DeviceCelebornFreeBytes";
    pub const DEVICE_CELEBORN_TOTAL_CAPACITY: &'static str = "DeviceCelebornTotalBytes";
    pub const PARTITION_FILE_SIZE: &'static str = "PartitionFileSizeBytes";

    // Congestion control
    pub const POTENTIAL_CONSUME_SPEED: &'static str = "PotentialConsumeSpeed";
    pub const USER_PRODUCE_SPEED: &'static str = "UserProduceSpeed";
    pub const WORKER_CONSUME_SPEED: &'static str = "WorkerConsumeSpeed";

    // Active shuffle
    pub const ACTIVE_SHUFFLE_SIZE: &'static str = "ActiveShuffleSize";
    pub const ACTIVE_SHUFFLE_FILE_COUNT: &'static str = "ActiveShuffleFileCount";

    // Decommission
    pub const IS_DECOMMISSIONING_WORKER: &'static str = "IsDecommissioningWorker";
    pub const UNRELEASED_SHUFFLE_COUNT: &'static str = "UnreleasedShuffleCount";

    // Graceful
    pub const UNRELEASED_PARTITION_LOCATION_COUNT: &'static str =
        "UnreleasedPartitionLocationCount";

    // Clean
    pub const CLEAN_TASK_QUEUE_SIZE: &'static str = "CleanTaskQueueSize";
    pub const CLEAN_EXPIRED_SHUFFLE_KEYS_TIME: &'static str = "CleanExpiredShuffleKeysTime";

    // Metadata operations
    pub const METADATA_OPERATION_STATUS_COUNT: &'static str = "MetadataOperationStatusCount";
    pub const OPERATION_LABEL_KEY: &'static str = "operation";
    pub const STATUS_LABEL_KEY: &'static str = "status";
    pub const DB_BACKEND_LABEL_KEY: &'static str = "dbBackend";
    pub const WRITE_OPERATION_LABEL: (&'static str, &'static str) = ("operation", "write");
    pub const READ_OPERATION_LABEL: (&'static str, &'static str) = ("operation", "read");
    pub const SUCCESS_STATUS_LABEL: (&'static str, &'static str) = ("status", "success");
    pub const FAIL_STATUS_LABEL: (&'static str, &'static str) = ("status", "fail");

    /// Builds `{"dbBackend": db_backend.to_ascii_lowercase()}` matching `WorkerSource.dbBackendLabel`.
    pub fn db_backend_label(db_backend: &str) -> Labels {
        let mut labels = Labels::new();
        labels.insert(
            Self::DB_BACKEND_LABEL_KEY.to_string(),
            db_backend.to_ascii_lowercase(),
        );
        labels
    }

    pub fn write_fail_count_labels(db_backend: &str) -> Labels {
        Self::metadata_labels(
            Self::WRITE_OPERATION_LABEL,
            Self::FAIL_STATUS_LABEL,
            db_backend,
        )
    }

    pub fn write_success_count_labels(db_backend: &str) -> Labels {
        Self::metadata_labels(
            Self::WRITE_OPERATION_LABEL,
            Self::SUCCESS_STATUS_LABEL,
            db_backend,
        )
    }

    pub fn read_fail_count_labels(db_backend: &str) -> Labels {
        Self::metadata_labels(
            Self::READ_OPERATION_LABEL,
            Self::FAIL_STATUS_LABEL,
            db_backend,
        )
    }

    pub fn read_success_count_labels(db_backend: &str) -> Labels {
        Self::metadata_labels(
            Self::READ_OPERATION_LABEL,
            Self::SUCCESS_STATUS_LABEL,
            db_backend,
        )
    }

    fn metadata_labels(
        op: (&'static str, &'static str),
        status: (&'static str, &'static str),
        db_backend: &str,
    ) -> Labels {
        let mut labels = Self::db_backend_label(db_backend);
        labels.insert(op.0.to_string(), op.1.to_string());
        labels.insert(status.0.to_string(), status.1.to_string());
        labels
    }

    /// Creates a new [`WorkerSource`], pre-registering all worker counters, timers,
    /// histograms, and starting the background stale-timer cleaner.
    pub fn new(conf: &CelebornConf) -> Self {
        let inner = AbstractSource::new(conf, Role::WORKER, Self::SOURCE_NAME);
        let metrics_app_level_enabled = conf.metrics_worker_app_level_enabled().unwrap_or(true);
        let configured_db_backend = conf
            .worker_graceful_shutdown_recover_db_backend()
            .unwrap_or_else(|_| "ROCKSDB".to_string());

        // Pre-register counters
        for counter in [
            Self::OPEN_STREAM_SUCCESS_COUNT,
            Self::OPEN_STREAM_FAIL_COUNT,
            Self::FETCH_MEMORY_CHUNK_SUCCESS_COUNT,
            Self::FETCH_LOCAL_CHUNK_SUCCESS_COUNT,
            Self::FETCH_MEMORY_CHUNK_FAIL_COUNT,
            Self::FETCH_LOCAL_CHUNK_FAIL_COUNT,
            Self::WRITE_DATA_HARD_SPLIT_COUNT,
            Self::WRITE_DATA_SUCCESS_COUNT,
            Self::WRITE_DATA_FAIL_COUNT,
            Self::REPLICATE_DATA_FAIL_COUNT,
            Self::REPLICATE_DATA_WRITE_FAIL_COUNT,
            Self::REPLICATE_DATA_CREATE_CONNECTION_FAIL_COUNT,
            Self::REPLICATE_DATA_CONNECTION_EXCEPTION_COUNT,
            Self::REPLICATE_DATA_FAIL_NON_CRITICAL_CAUSE_COUNT,
            Self::REPLICATE_DATA_TIMEOUT_COUNT,
            Self::PUSH_DATA_HANDSHAKE_FAIL_COUNT,
            Self::REGION_START_FAIL_COUNT,
            Self::REGION_FINISH_FAIL_COUNT,
            Self::ACTIVE_CONNECTION_COUNT,
            Self::SEGMENT_START_FAIL_COUNT,
            Self::SLOTS_ALLOCATED,
            Self::REGISTER_WITH_MASTER_FAIL_COUNT,
            Self::COMMIT_FILES_FAIL_COUNT,
            Self::LOCAL_FLUSH_COUNT,
            Self::LOCAL_FLUSH_SIZE,
            Self::HDFS_FLUSH_COUNT,
            Self::HDFS_FLUSH_SIZE,
            Self::OSS_FLUSH_COUNT,
            Self::OSS_FLUSH_SIZE,
            Self::S3_FLUSH_COUNT,
            Self::S3_FLUSH_SIZE,
        ] {
            inner.add_counter(counter);
        }

        // Metadata operation status counters
        inner.add_counter_with_labels(
            Self::METADATA_OPERATION_STATUS_COUNT,
            Self::write_fail_count_labels(&configured_db_backend),
        );
        inner.add_counter_with_labels(
            Self::METADATA_OPERATION_STATUS_COUNT,
            Self::write_success_count_labels(&configured_db_backend),
        );
        inner.add_counter_with_labels(
            Self::METADATA_OPERATION_STATUS_COUNT,
            Self::read_fail_count_labels(&configured_db_backend),
        );
        inner.add_counter_with_labels(
            Self::METADATA_OPERATION_STATUS_COUNT,
            Self::read_success_count_labels(&configured_db_backend),
        );

        // Pre-register timers
        for timer in [
            Self::COMMIT_FILES_TIME,
            Self::RESERVE_SLOTS_TIME,
            Self::FLUSH_LOCAL_DATA_TIME,
            Self::FLUSH_HDFS_DATA_TIME,
            Self::FLUSH_OSS_DATA_TIME,
            Self::FLUSH_S3_DATA_TIME,
            Self::PRIMARY_PUSH_DATA_TIME,
            Self::REPLICA_PUSH_DATA_TIME,
            Self::PRIMARY_PUSH_DATA_HANDSHAKE_TIME,
            Self::REPLICA_PUSH_DATA_HANDSHAKE_TIME,
            Self::PRIMARY_REGION_START_TIME,
            Self::REPLICA_REGION_START_TIME,
            Self::PRIMARY_REGION_FINISH_TIME,
            Self::REPLICA_REGION_FINISH_TIME,
            Self::PRIMARY_SEGMENT_START_TIME,
            Self::REPLICA_SEGMENT_START_TIME,
            Self::FETCH_MEMORY_CHUNK_TIME,
            Self::FETCH_LOCAL_CHUNK_TIME,
            Self::OPEN_STREAM_TIME,
            Self::TAKE_BUFFER_TIME,
            Self::SORT_TIME,
            Self::FETCH_CHUNK_TRANSFER_TIME,
            Self::CLEAN_EXPIRED_SHUFFLE_KEYS_TIME,
        ] {
            inner.add_timer(timer);
        }

        // Pre-register histograms
        inner.add_histogram(Self::FETCH_CHUNK_TRANSFER_SIZE);
        inner.add_histogram(Self::PARTITION_FILE_SIZE);

        inner.start_cleaner();

        Self {
            inner,
            app_active_connections: DashMap::new(),
            metrics_app_level_enabled,
            configured_db_backend,
        }
    }

    /// Returns the underlying [`AbstractSource`].
    #[inline]
    pub fn inner(&self) -> &AbstractSource {
        &self.inner
    }

    /// Returns whether per-application metrics tracking is enabled.
    #[inline]
    pub fn metrics_app_level_enabled(&self) -> bool {
        self.metrics_app_level_enabled
    }

    /// Returns the configured recovery DB backend label value (raw config string).
    #[inline]
    pub fn configured_db_backend(&self) -> &str {
        &self.configured_db_backend
    }

    /// Returns the active channel-to-applications tracking table.
    #[inline]
    pub fn app_active_connections(&self) -> &DashMap<String, DashSet<String>> {
        &self.app_active_connections
    }

    /// Returns whether per-application connection tracking metrics are enabled.
    #[inline]
    pub fn is_metrics_app_level_enabled(&self) -> bool {
        self.inner.is_metrics_enabled() && self.metrics_app_level_enabled
    }

    /// Returns whether an unlabeled timer sample should be recorded for the current request.
    #[inline]
    pub fn should_sample_timer(&self) -> bool {
        self.inner.should_sample_timer()
    }

    /// Records a pre-measured duration directly onto an unlabeled timer without allocating a
    /// string timer key or touching the active-timer map.
    #[inline]
    pub fn record_timer_duration(&self, metrics_name: &str, elapsed: Duration) {
        self.inner.record_timer_duration(metrics_name, elapsed);
    }

    /// Returns the current value of an unlabeled counter (or `0` if not registered),
    /// matching `WorkerSource.getCounterCount`.
    pub fn get_counter_count(&self, metrics_name: &str) -> i64 {
        self.inner.get_counter_count(metrics_name).unwrap_or(0)
    }

    /// Records a newly opened transport connection (`channel_id`),
    /// matching `WorkerSource.connectionActive`.
    pub fn connection_active(&self, channel_id: &str) {
        if self.metrics_app_level_enabled {
            self.app_active_connections
                .entry(channel_id.to_string())
                .or_default();
        }
        self.inner.inc_counter(Self::ACTIVE_CONNECTION_COUNT, 1);
    }

    /// Records closure of a transport connection (`channel_id`), decrementing global
    /// and all associated per-application `ActiveConnectionCount` counters,
    /// matching `WorkerSource.connectionInactive`.
    pub fn connection_inactive(&self, channel_id: &str) {
        self.inner.inc_counter(Self::ACTIVE_CONNECTION_COUNT, -1);
        if self.metrics_app_level_enabled {
            if let Some((_, app_ids)) = self.app_active_connections.remove(channel_id) {
                for app_id in app_ids.iter() {
                    let mut labels = Labels::new();
                    labels.insert(
                        AbstractSource::APPLICATION_LABEL.to_string(),
                        app_id.clone(),
                    );
                    self.inner
                        .inc_counter_with_labels(Self::ACTIVE_CONNECTION_COUNT, -1, &labels);
                }
            }
        }
    }

    /// Associates a `shuffle_key` (extracting its `applicationId`) with an active `channel_id`,
    /// registering and incrementing the per-application `ActiveConnectionCount` counter at most
    /// once per `(channel_id, applicationId)` pair, matching `WorkerSource.recordAppActiveConnection`.
    pub fn record_app_active_connection(&self, channel_id: &str, shuffle_key: &str) {
        if !self.is_metrics_app_level_enabled() {
            return;
        }
        let application_id = match Utils::split_shuffle_key(shuffle_key) {
            Ok((app_id, _)) => app_id,
            Err(err) => {
                warn!("Failed to split shuffleKey '{shuffle_key}' for active connection metric: {err}");
                return;
            }
        };

        if let Some(app_ids) = self.app_active_connections.get(channel_id) {
            if app_ids.insert(application_id.to_string()) {
                let mut labels = Labels::new();
                labels.insert(
                    AbstractSource::APPLICATION_LABEL.to_string(),
                    application_id.to_string(),
                );
                self.inner
                    .add_counter_with_labels(Self::ACTIVE_CONNECTION_COUNT, labels.clone());
                self.inner
                    .inc_counter_with_labels(Self::ACTIVE_CONNECTION_COUNT, 1, &labels);
            }
        }
    }

    /// Removes per-application `ActiveConnectionCount` counters and clears those application IDs
    /// from all active connection tracking sets, matching `WorkerSource.removeAppActiveConnection`.
    pub fn remove_app_active_connection<I, S>(&self, application_ids: I)
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        if !self.metrics_app_level_enabled {
            return;
        }
        let app_ids: Vec<String> = application_ids
            .into_iter()
            .map(|s| s.as_ref().to_string())
            .collect();
        if app_ids.is_empty() {
            return;
        }

        for app_id in &app_ids {
            let mut labels = Labels::new();
            labels.insert(
                AbstractSource::APPLICATION_LABEL.to_string(),
                app_id.clone(),
            );
            self.inner
                .remove_counter(Self::ACTIVE_CONNECTION_COUNT, &labels);
        }

        for entry in self.app_active_connections.iter() {
            let conn_apps = entry.value();
            for app_id in &app_ids {
                conn_apps.remove(app_id);
            }
        }
    }
}

// ============================================================================
// ResourceConsumptionSource
// ============================================================================

/// Metrics source for per-user and per-application disk and HDFS resource consumption.
///
/// Mirrors `org.apache.celeborn.common.metrics.source.ResourceConsumptionSource`.
#[derive(Debug)]
pub struct ResourceConsumptionSource {
    inner: AbstractSource,
}

impl ResourceConsumptionSource {
    pub const SOURCE_NAME: &'static str = "ResourceConsumption";
    pub const DISK_FILE_COUNT: &'static str = "diskFileCount";
    pub const DISK_BYTES_WRITTEN: &'static str = "diskBytesWritten";
    pub const HDFS_FILE_COUNT: &'static str = "hdfsFileCount";
    pub const HDFS_BYTES_WRITTEN: &'static str = "hdfsBytesWritten";

    pub fn new(conf: &CelebornConf, role: impl Into<String>) -> Self {
        Self {
            inner: AbstractSource::new(conf, role, Self::SOURCE_NAME),
        }
    }

    #[inline]
    pub fn inner(&self) -> &AbstractSource {
        &self.inner
    }
}

impl Deref for ResourceConsumptionSource {
    type Target = AbstractSource;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl Source for ResourceConsumptionSource {
    #[inline]
    fn source_name(&self) -> &str {
        self.inner.source_name()
    }

    #[inline]
    fn metric_registry(&self) -> &Arc<MetricRegistry> {
        self.inner.metric_registry()
    }

    #[inline]
    fn start_timer(&self, metrics_name: &str, key: &str) {
        self.inner.start_timer(metrics_name, key);
    }

    #[inline]
    fn stop_timer(&self, metrics_name: &str, key: &str) {
        self.inner.stop_timer(metrics_name, key);
    }

    #[inline]
    fn inc_counter(&self, metrics_name: &str, inc_v: i64) {
        self.inner.inc_counter(metrics_name, inc_v);
    }

    #[inline]
    fn sample<T, F>(&self, metrics_name: &str, key: &str, f: F) -> T
    where
        Self: Sized,
        F: FnOnce() -> T,
    {
        self.inner.sample(metrics_name, key, f)
    }

    #[inline]
    fn get_metrics(&self) -> String {
        self.inner.get_metrics()
    }

    #[inline]
    fn destroy(&self) {
        self.inner.destroy();
    }

    #[inline]
    fn as_abstract_source(&self) -> Option<&AbstractSource> {
        Some(&self.inner)
    }
}

// ============================================================================
// SystemMiscSource
// ============================================================================

/// Metrics source exposing OS-level system load average and available processor count.
///
/// Mirrors `org.apache.celeborn.common.metrics.source.SystemMiscSource`.
#[derive(Debug)]
pub struct SystemMiscSource {
    inner: AbstractSource,
}

impl SystemMiscSource {
    pub const SOURCE_NAME: &'static str = "system";
    pub const SYSTEM_LOAD: &'static str = "LastMinuteSystemLoad";
    pub const AVAILABLE_PROCESSORS: &'static str = "AvailableProcessors";

    pub fn new(conf: &CelebornConf, role: impl Into<String>) -> Self {
        let inner = AbstractSource::new(conf, role, Self::SOURCE_NAME);
        inner.add_gauge(Self::SYSTEM_LOAD, system_load_average);
        inner.add_gauge(Self::AVAILABLE_PROCESSORS, available_processors);
        inner.start_cleaner();
        Self { inner }
    }

    #[inline]
    pub fn inner(&self) -> &AbstractSource {
        &self.inner
    }
}

impl Deref for SystemMiscSource {
    type Target = AbstractSource;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl Source for SystemMiscSource {
    #[inline]
    fn source_name(&self) -> &str {
        self.inner.source_name()
    }

    #[inline]
    fn metric_registry(&self) -> &Arc<MetricRegistry> {
        self.inner.metric_registry()
    }

    #[inline]
    fn start_timer(&self, metrics_name: &str, key: &str) {
        self.inner.start_timer(metrics_name, key);
    }

    #[inline]
    fn stop_timer(&self, metrics_name: &str, key: &str) {
        self.inner.stop_timer(metrics_name, key);
    }

    #[inline]
    fn inc_counter(&self, metrics_name: &str, inc_v: i64) {
        self.inner.inc_counter(metrics_name, inc_v);
    }

    #[inline]
    fn sample<T, F>(&self, metrics_name: &str, key: &str, f: F) -> T
    where
        Self: Sized,
        F: FnOnce() -> T,
    {
        self.inner.sample(metrics_name, key, f)
    }

    #[inline]
    fn get_metrics(&self) -> String {
        self.inner.get_metrics()
    }

    #[inline]
    fn destroy(&self) {
        self.inner.destroy();
    }

    #[inline]
    fn as_abstract_source(&self) -> Option<&AbstractSource> {
        Some(&self.inner)
    }
}

/// Returns the number of logical processors available to the process.
pub fn available_processors() -> i32 {
    std::thread::available_parallelism()
        .map(|n| n.get().min(i32::MAX as usize) as i32)
        .unwrap_or(1)
}

/// Returns the 1-minute system load average, or `-1.0` if unavailable
/// (matching `OperatingSystemMXBean.getSystemLoadAverage`).
pub fn system_load_average() -> f64 {
    if let Ok(content) = std::fs::read_to_string("/proc/loadavg") {
        if let Some(load) = parse_proc_loadavg(&content) {
            return load;
        }
    }

    #[cfg(target_os = "macos")]
    {
        if let Ok(output) = std::process::Command::new("sysctl")
            .args(["-n", "vm.loadavg"])
            .output()
        {
            if output.status.success() {
                if let Ok(stdout) = std::str::from_utf8(&output.stdout) {
                    if let Some(load) = parse_sysctl_loadavg(stdout) {
                        return load;
                    }
                }
            }
        }
    }

    -1.0
}

fn parse_proc_loadavg(content: &str) -> Option<f64> {
    let first = content.split_whitespace().next()?;
    let val: f64 = first.parse().ok()?;
    if val.is_finite() {
        Some(val)
    } else {
        None
    }
}

#[cfg_attr(not(any(target_os = "macos", test)), allow(dead_code))]
fn parse_sysctl_loadavg(content: &str) -> Option<f64> {
    let trimmed = content.trim().trim_start_matches('{').trim_end_matches('}');
    let first = trimmed.split_whitespace().next()?;
    let val: f64 = first.parse().ok()?;
    if val.is_finite() {
        Some(val)
    } else {
        None
    }
}

// ============================================================================
// ThreadPoolSource
// ============================================================================

/// Live statistics for a thread pool, corresponding to Java `ThreadPoolExecutor` metrics
/// consumed by [`ThreadPoolSource`].
pub trait ThreadPoolMetrics: Send + Sync {
    fn active_thread_count(&self) -> i64;
    fn pending_task_count(&self) -> i64;
    fn pool_size(&self) -> i64;
    fn core_pool_size(&self) -> i64;
    fn maximum_pool_size(&self) -> i64;
    fn largest_pool_size(&self) -> i64;
    fn is_terminating(&self) -> bool;
    fn is_terminated(&self) -> bool;
    fn is_shutdown(&self) -> bool;
}

/// Atomic-backed [`ThreadPoolMetrics`] implementation for Rust worker/executor pools.
#[derive(Debug, Default)]
pub struct AtomicThreadPoolMetrics {
    pub active_thread_count: AtomicI64,
    pub pending_task_count: AtomicI64,
    pub pool_size: AtomicI64,
    pub core_pool_size: AtomicI64,
    pub maximum_pool_size: AtomicI64,
    pub largest_pool_size: AtomicI64,
    pub is_terminating: AtomicBool,
    pub is_terminated: AtomicBool,
    pub is_shutdown: AtomicBool,
}

impl AtomicThreadPoolMetrics {
    pub fn new(core_pool_size: i64, maximum_pool_size: i64) -> Self {
        Self {
            active_thread_count: AtomicI64::new(0),
            pending_task_count: AtomicI64::new(0),
            pool_size: AtomicI64::new(core_pool_size),
            core_pool_size: AtomicI64::new(core_pool_size),
            maximum_pool_size: AtomicI64::new(maximum_pool_size),
            largest_pool_size: AtomicI64::new(core_pool_size),
            is_terminating: AtomicBool::new(false),
            is_terminated: AtomicBool::new(false),
            is_shutdown: AtomicBool::new(false),
        }
    }

    pub fn set_pool_size(&self, size: i64) {
        self.pool_size.store(size, Ordering::Relaxed);
        self.largest_pool_size.fetch_max(size, Ordering::Relaxed);
    }
}

impl ThreadPoolMetrics for AtomicThreadPoolMetrics {
    fn active_thread_count(&self) -> i64 {
        self.active_thread_count.load(Ordering::Relaxed)
    }

    fn pending_task_count(&self) -> i64 {
        self.pending_task_count.load(Ordering::Relaxed)
    }

    fn pool_size(&self) -> i64 {
        self.pool_size.load(Ordering::Relaxed)
    }

    fn core_pool_size(&self) -> i64 {
        self.core_pool_size.load(Ordering::Relaxed)
    }

    fn maximum_pool_size(&self) -> i64 {
        self.maximum_pool_size.load(Ordering::Relaxed)
    }

    fn largest_pool_size(&self) -> i64 {
        self.largest_pool_size.load(Ordering::Relaxed)
    }

    fn is_terminating(&self) -> bool {
        self.is_terminating.load(Ordering::Relaxed)
    }

    fn is_terminated(&self) -> bool {
        self.is_terminated.load(Ordering::Relaxed)
    }

    fn is_shutdown(&self) -> bool {
        self.is_shutdown.load(Ordering::Relaxed)
    }
}

/// Lifecycle status of an individual single-threaded executor/worker,
/// corresponding to `ExecutorService` entries in `ThreadPoolSource.registerSource(name, Array[ExecutorService])`.
pub trait ExecutorThreadStatus: Send + Sync {
    fn is_terminated(&self) -> bool;
    fn is_shutdown(&self) -> bool;
}

/// Atomic-backed [`ExecutorThreadStatus`] implementation.
#[derive(Debug, Default)]
pub struct AtomicExecutorThreadStatus {
    pub is_terminated: AtomicBool,
    pub is_shutdown: AtomicBool,
}

impl AtomicExecutorThreadStatus {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn mark_shutdown(&self) {
        self.is_shutdown.store(true, Ordering::Release);
    }

    pub fn mark_terminated(&self) {
        self.is_shutdown.store(true, Ordering::Release);
        self.is_terminated.store(true, Ordering::Release);
    }
}

impl ExecutorThreadStatus for AtomicExecutorThreadStatus {
    fn is_terminated(&self) -> bool {
        self.is_terminated.load(Ordering::Acquire)
    }

    fn is_shutdown(&self) -> bool {
        self.is_shutdown.load(Ordering::Acquire)
    }
}

static GLOBAL_THREAD_POOL_SOURCE: RwLock<Option<Arc<ThreadPoolSource>>> = RwLock::new(None);

/// Metrics source tracking thread-pool and worker-thread lifecycle gauges labeled by `threadPool`.
///
/// Mirrors `org.apache.celeborn.common.metrics.source.ThreadPoolSource`.
#[derive(Debug)]
pub struct ThreadPoolSource {
    inner: AbstractSource,
}

impl ThreadPoolSource {
    pub const SOURCE_NAME: &'static str = "ThreadPool";
    pub const THREAD_POOL_LABEL: &'static str = "threadPool";

    pub const ACTIVE_THREAD_COUNT: &'static str = "active_thread_count";
    pub const PENDING_TASK_COUNT: &'static str = "pending_task_count";
    pub const POOL_SIZE: &'static str = "pool_size";
    pub const CORE_POOL_SIZE: &'static str = "core_pool_size";
    pub const MAXIMUM_POOL_SIZE: &'static str = "maximum_pool_size";
    pub const LARGEST_POOL_SIZE: &'static str = "largest_pool_size";
    pub const IS_TERMINATING: &'static str = "is_terminating";
    pub const IS_TERMINATED: &'static str = "is_terminated";
    pub const IS_SHUTDOWN: &'static str = "is_shutdown";
    pub const THREAD_COUNT: &'static str = "thread_count";
    pub const THREAD_IS_TERMINATED_COUNT: &'static str = "thread_is_terminated_count";
    pub const THREAD_IS_SHUTDOWN_COUNT: &'static str = "thread_is_shutdown_count";

    pub fn new(conf: &CelebornConf, role: impl Into<String>) -> Self {
        Self {
            inner: AbstractSource::new(conf, role, Self::SOURCE_NAME),
        }
    }

    /// Returns or initializes the process-wide [`ThreadPoolSource`] singleton,
    /// matching `ThreadPoolSource.apply(conf, role)`.
    pub fn global(conf: &CelebornConf, role: impl Into<String>) -> Arc<Self> {
        if let Some(existing) = GLOBAL_THREAD_POOL_SOURCE.read().as_ref() {
            return Arc::clone(existing);
        }
        let mut guard = GLOBAL_THREAD_POOL_SOURCE.write();
        if let Some(existing) = guard.as_ref() {
            return Arc::clone(existing);
        }
        let source = Arc::new(Self::new(conf, role));
        *guard = Some(Arc::clone(&source));
        source
    }

    /// Returns the process-wide [`ThreadPoolSource`] if initialized.
    pub fn get_global() -> Option<Arc<Self>> {
        GLOBAL_THREAD_POOL_SOURCE.read().clone()
    }

    /// Registers a thread pool on the process-wide [`ThreadPoolSource`] if initialized.
    pub fn register_global_source(
        thread_pool_name: impl Into<String>,
        pool: Arc<dyn ThreadPoolMetrics>,
    ) {
        if let Some(src) = Self::get_global() {
            src.register_source(thread_pool_name, pool);
        }
    }

    /// Registers an array of worker executors on the process-wide [`ThreadPoolSource`] if initialized.
    pub fn register_global_threads(
        thread_pool_name: impl Into<String>,
        threads: Vec<Arc<dyn ExecutorThreadStatus>>,
    ) {
        if let Some(src) = Self::get_global() {
            src.register_threads(thread_pool_name, threads);
        }
    }

    /// Unregisters a thread pool from the process-wide [`ThreadPoolSource`] if initialized.
    pub fn unregister_global_source(thread_pool_name: &str) {
        if let Some(src) = Self::get_global() {
            src.unregister_source(thread_pool_name);
        }
    }

    /// Clears the process-wide [`ThreadPoolSource`] singleton (primarily for tests/shutdown).
    pub fn reset_global() {
        *GLOBAL_THREAD_POOL_SOURCE.write() = None;
    }

    #[inline]
    pub fn inner(&self) -> &AbstractSource {
        &self.inner
    }

    fn pool_label(thread_pool_name: &str) -> Labels {
        let mut label = Labels::new();
        label.insert(
            Self::THREAD_POOL_LABEL.to_string(),
            thread_pool_name.to_string(),
        );
        label
    }

    /// Registers the 9 standard thread-pool gauges labeled with `threadPool=<thread_pool_name>`.
    pub fn register_source(
        &self,
        thread_pool_name: impl Into<String>,
        pool: Arc<dyn ThreadPoolMetrics>,
    ) {
        let name = thread_pool_name.into();
        let label = Self::pool_label(&name);

        let p = Arc::clone(&pool);
        self.inner
            .add_gauge_with_labels(Self::ACTIVE_THREAD_COUNT, label.clone(), move || {
                p.active_thread_count()
            });

        let p = Arc::clone(&pool);
        self.inner
            .add_gauge_with_labels(Self::PENDING_TASK_COUNT, label.clone(), move || {
                p.pending_task_count()
            });

        let p = Arc::clone(&pool);
        self.inner
            .add_gauge_with_labels(Self::POOL_SIZE, label.clone(), move || p.pool_size());

        let p = Arc::clone(&pool);
        self.inner
            .add_gauge_with_labels(Self::CORE_POOL_SIZE, label.clone(), move || {
                p.core_pool_size()
            });

        let p = Arc::clone(&pool);
        self.inner
            .add_gauge_with_labels(Self::MAXIMUM_POOL_SIZE, label.clone(), move || {
                p.maximum_pool_size()
            });

        let p = Arc::clone(&pool);
        self.inner
            .add_gauge_with_labels(Self::LARGEST_POOL_SIZE, label.clone(), move || {
                p.largest_pool_size()
            });

        let p = Arc::clone(&pool);
        self.inner
            .add_gauge_with_labels(Self::IS_TERMINATING, label.clone(), move || {
                i32::from(p.is_terminating())
            });

        let p = Arc::clone(&pool);
        self.inner
            .add_gauge_with_labels(Self::IS_TERMINATED, label.clone(), move || {
                i32::from(p.is_terminated())
            });

        self.inner
            .add_gauge_with_labels(Self::IS_SHUTDOWN, label, move || {
                i32::from(pool.is_shutdown())
            });
    }

    /// Registers the 3 worker-thread array gauges (`thread_count`, `thread_is_terminated_count`,
    /// `thread_is_shutdown_count`) labeled with `threadPool=<thread_pool_name>`.
    pub fn register_threads(
        &self,
        thread_pool_name: impl Into<String>,
        threads: Vec<Arc<dyn ExecutorThreadStatus>>,
    ) {
        let name = thread_pool_name.into();
        let label = Self::pool_label(&name);
        let threads = Arc::new(threads);

        let t = Arc::clone(&threads);
        self.inner
            .add_gauge_with_labels(Self::THREAD_COUNT, label.clone(), move || t.len() as i32);

        let t = Arc::clone(&threads);
        self.inner.add_gauge_with_labels(
            Self::THREAD_IS_TERMINATED_COUNT,
            label.clone(),
            move || t.iter().filter(|e| e.is_terminated()).count() as i32,
        );

        self.inner
            .add_gauge_with_labels(Self::THREAD_IS_SHUTDOWN_COUNT, label, move || {
                threads.iter().filter(|e| e.is_shutdown()).count() as i32
            });
    }

    /// Removes all 12 gauges associated with `thread_pool_name`.
    pub fn unregister_source(&self, thread_pool_name: &str) {
        let label = Self::pool_label(thread_pool_name);
        for metric in [
            Self::ACTIVE_THREAD_COUNT,
            Self::PENDING_TASK_COUNT,
            Self::POOL_SIZE,
            Self::CORE_POOL_SIZE,
            Self::MAXIMUM_POOL_SIZE,
            Self::LARGEST_POOL_SIZE,
            Self::IS_TERMINATING,
            Self::IS_TERMINATED,
            Self::IS_SHUTDOWN,
            Self::THREAD_COUNT,
            Self::THREAD_IS_TERMINATED_COUNT,
            Self::THREAD_IS_SHUTDOWN_COUNT,
        ] {
            self.inner.remove_gauge_with_labels(metric, &label);
        }
    }
}

impl Deref for ThreadPoolSource {
    type Target = AbstractSource;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl Source for ThreadPoolSource {
    #[inline]
    fn source_name(&self) -> &str {
        self.inner.source_name()
    }

    #[inline]
    fn metric_registry(&self) -> &Arc<MetricRegistry> {
        self.inner.metric_registry()
    }

    #[inline]
    fn start_timer(&self, metrics_name: &str, key: &str) {
        self.inner.start_timer(metrics_name, key);
    }

    #[inline]
    fn stop_timer(&self, metrics_name: &str, key: &str) {
        self.inner.stop_timer(metrics_name, key);
    }

    #[inline]
    fn inc_counter(&self, metrics_name: &str, inc_v: i64) {
        self.inner.inc_counter(metrics_name, inc_v);
    }

    #[inline]
    fn sample<T, F>(&self, metrics_name: &str, key: &str, f: F) -> T
    where
        Self: Sized,
        F: FnOnce() -> T,
    {
        self.inner.sample(metrics_name, key, f)
    }

    #[inline]
    fn get_metrics(&self) -> String {
        self.inner.get_metrics()
    }

    #[inline]
    fn destroy(&self) {
        self.inner.destroy();
    }

    #[inline]
    fn as_abstract_source(&self) -> Option<&AbstractSource> {
        Some(&self.inner)
    }
}

// ============================================================================
// RpcSource & RpcMetricsTracker
// ============================================================================

/// Metrics source for RPC inbox queue length, queue wait time, and message processing time.
///
/// Mirrors `org.apache.celeborn.common.rpc.RpcSource`.
#[derive(Debug)]
pub struct RpcSource {
    inner: AbstractSource,
}

impl RpcSource {
    pub const SOURCE_NAME: &'static str = "RPC";
    pub const QUEUE_LENGTH: &'static str = "RpcQueueLength";
    pub const QUEUE_TIME: &'static str = "RpcQueueTime";
    pub const PROCESS_TIME: &'static str = "RpcProcessTime";

    pub fn new(conf: &CelebornConf, role: impl Into<String>) -> Self {
        let inner = AbstractSource::new(conf, role, Self::SOURCE_NAME);
        inner.start_cleaner();
        Self { inner }
    }

    #[inline]
    pub fn inner(&self) -> &AbstractSource {
        &self.inner
    }
}

impl Deref for RpcSource {
    type Target = AbstractSource;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl Source for RpcSource {
    #[inline]
    fn source_name(&self) -> &str {
        self.inner.source_name()
    }

    #[inline]
    fn metric_registry(&self) -> &Arc<MetricRegistry> {
        self.inner.metric_registry()
    }

    #[inline]
    fn start_timer(&self, metrics_name: &str, key: &str) {
        self.inner.start_timer(metrics_name, key);
    }

    #[inline]
    fn stop_timer(&self, metrics_name: &str, key: &str) {
        self.inner.stop_timer(metrics_name, key);
    }

    #[inline]
    fn inc_counter(&self, metrics_name: &str, inc_v: i64) {
        self.inner.inc_counter(metrics_name, inc_v);
    }

    #[inline]
    fn sample<T, F>(&self, metrics_name: &str, key: &str, f: F) -> T
    where
        Self: Sized,
        F: FnOnce() -> T,
    {
        self.inner.sample(metrics_name, key, f)
    }

    #[inline]
    fn get_metrics(&self) -> String {
        self.inner.get_metrics()
    }

    #[inline]
    fn destroy(&self) {
        self.inner.destroy();
    }

    #[inline]
    fn as_abstract_source(&self) -> Option<&AbstractSource> {
        Some(&self.inner)
    }
}

/// Uniform-sampling histogram using Vitter's Algorithm R (default capacity 1028),
/// matching Dropwizard `new Histogram(new UniformReservoir())` used by [`RpcMetricsTracker`].
#[derive(Debug)]
pub struct UniformHistogram {
    capacity: usize,
    count: AtomicU64,
    values: Mutex<Vec<i64>>,
}

impl Default for UniformHistogram {
    fn default() -> Self {
        Self::new()
    }
}

impl UniformHistogram {
    pub const DEFAULT_RESERVOIR_SIZE: usize = 1028;

    pub fn new() -> Self {
        Self::with_capacity(Self::DEFAULT_RESERVOIR_SIZE)
    }

    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            capacity,
            count: AtomicU64::new(0),
            values: Mutex::new(Vec::with_capacity(capacity.min(1028))),
        }
    }

    pub fn update(&self, value: i64) {
        let c = self.count.fetch_add(1, Ordering::Relaxed) + 1;
        if self.capacity == 0 {
            return;
        }
        let mut guard = self.values.lock();
        if guard.len() < self.capacity {
            guard.push(value);
        } else {
            let idx = rand::rng().random_range(0..c);
            if (idx as usize) < self.capacity {
                guard[idx as usize] = value;
            }
        }
    }

    #[inline]
    pub fn count(&self) -> i64 {
        self.count.load(Ordering::Relaxed).min(i64::MAX as u64) as i64
    }

    pub fn snapshot(&self) -> Snapshot {
        let data = self.values.lock().clone();
        Snapshot::new(data)
    }
}

/// Endpoint name of `RpcEndpointVerifier`, matching `RpcEndpointVerifier.NAME`.
pub const RPC_ENDPOINT_VERIFIER_NAME: &str = "endpoint-verifier";

/// Tracks per-endpoint RPC inbox queue lengths, queue wait times, message processing times,
/// slow-RPC warnings, and histogram dumps.
///
/// Mirrors `org.apache.celeborn.common.rpc.RpcMetricsTracker`.
pub struct RpcMetricsTracker {
    name: String,
    rpc_source: Arc<RpcSource>,
    histogram_map: DashMap<String, Arc<UniformHistogram>>,
    max_queue_length: AtomicI64,
    slow_rpc_threshold_ns: i64,
    slow_rpc_interval_ms: i64,
    rpc_dump_interval_ms: i64,
    last_dump_time_ms: AtomicI64,
    last_slow_log_time_ms: AtomicI64,
    use_histogram: bool,
    name_label: Labels,
    queue_length_func: RwLock<Option<Arc<dyn Fn() -> i64 + Send + Sync>>>,
}

impl fmt::Debug for RpcMetricsTracker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RpcMetricsTracker")
            .field("name", &self.name)
            .field("use_histogram", &self.use_histogram)
            .field("max_queue_length", &self.max_queue_length())
            .field("slow_rpc_threshold_ns", &self.slow_rpc_threshold_ns)
            .field("slow_rpc_interval_ms", &self.slow_rpc_interval_ms)
            .field("rpc_dump_interval_ms", &self.rpc_dump_interval_ms)
            .field("histograms", &self.histogram_map.len())
            .finish()
    }
}

impl RpcMetricsTracker {
    pub const NAME_LABEL_KEY: &'static str = "name";

    pub fn new(name: impl Into<String>, rpc_source: Arc<RpcSource>, conf: &CelebornConf) -> Self {
        let name = name.into();
        let use_histogram =
            name == RpcNameConstants::LIFECYCLE_MANAGER_EP || name == RPC_ENDPOINT_VERIFIER_NAME;
        let mut name_label = Labels::new();
        if !name.is_empty() {
            name_label.insert(Self::NAME_LABEL_KEY.to_string(), name.clone());
        }

        let slow_rpc_threshold_ns = conf.rpc_slow_threshold_ns().unwrap_or(500_000_000);
        let slow_rpc_interval_ms = conf.rpc_slow_interval_ms().unwrap_or(-1);
        let rpc_dump_interval_ms = conf.rpc_dump_interval_ms().unwrap_or(300_000);

        Self {
            name,
            rpc_source,
            histogram_map: DashMap::new(),
            max_queue_length: AtomicI64::new(0),
            slow_rpc_threshold_ns,
            slow_rpc_interval_ms,
            rpc_dump_interval_ms,
            last_dump_time_ms: AtomicI64::new(0),
            last_slow_log_time_ms: AtomicI64::new(0),
            use_histogram,
            name_label,
            queue_length_func: RwLock::new(None),
        }
    }

    #[inline]
    pub fn name(&self) -> &str {
        &self.name
    }

    #[inline]
    pub fn use_histogram(&self) -> bool {
        self.use_histogram
    }

    #[inline]
    pub fn rpc_source(&self) -> &Arc<RpcSource> {
        &self.rpc_source
    }

    #[inline]
    pub fn name_label(&self) -> &Labels {
        &self.name_label
    }

    #[inline]
    pub fn max_queue_length(&self) -> i64 {
        self.max_queue_length.load(Ordering::Relaxed)
    }

    /// Returns the local uniform histogram for `key` (populated when [`Self::use_histogram`] is true).
    pub fn histogram(&self, key: &str) -> Option<Arc<UniformHistogram>> {
        self.histogram_map.get(key).map(|e| Arc::clone(e.value()))
    }

    /// Returns the current inbox queue length via the registered callback, or `0` if uninitialized.
    pub fn current_queue_length(&self) -> i64 {
        let guard = self.queue_length_func.read();
        guard.as_ref().map(|f| f()).unwrap_or(0)
    }

    /// Registers `RpcQueueLength`, `RpcQueueTime`, and `RpcProcessTime` metrics on [`RpcSource`],
    /// matching `RpcMetricsTracker.init`.
    pub fn init<F>(&self, length_func: F)
    where
        F: Fn() -> i64 + Send + Sync + 'static,
    {
        let func: Arc<dyn Fn() -> i64 + Send + Sync> = Arc::new(length_func);
        *self.queue_length_func.write() = Some(Arc::clone(&func));

        if !self.name.is_empty() {
            let gauge_fn = Arc::clone(&func);
            self.rpc_source.add_gauge_with_labels(
                RpcSource::QUEUE_LENGTH,
                self.name_label.clone(),
                move || gauge_fn(),
            );
            self.rpc_source
                .add_timer_with_labels(RpcSource::QUEUE_TIME, self.name_label.clone());
            self.rpc_source
                .add_timer_with_labels(RpcSource::PROCESS_TIME, self.name_label.clone());
        }
    }

    /// Clears local histograms and unregisters this endpoint's gauge and timers from [`RpcSource`].
    pub fn close(&self) {
        self.histogram_map.clear();
        self.rpc_source
            .remove_gauge_with_labels(RpcSource::QUEUE_LENGTH, &self.name_label);
        self.rpc_source
            .remove_timer_with_labels(RpcSource::QUEUE_TIME, &self.name_label);
        self.rpc_source
            .remove_timer_with_labels(RpcSource::PROCESS_TIME, &self.name_label);
    }

    /// Records `value` into the local uniform histogram keyed by `name`.
    pub fn update_histogram(&self, name: &str, value: i64) {
        let hist = self
            .histogram_map
            .entry(name.to_string())
            .or_insert_with(|| Arc::new(UniformHistogram::new()));
        hist.value().update(value);
    }

    /// Updates the high-water mark of the inbox queue length.
    pub fn update_max_length(&self) {
        let len = self.current_queue_length();
        self.max_queue_length.fetch_max(len, Ordering::Relaxed);
    }

    /// Records queue and processing latencies (in nanoseconds) for `message_name`,
    /// routing either to local histograms (for `LifecycleManagerEndpoint` / `endpoint-verifier`)
    /// or to [`RpcSource`] timers.
    pub fn record(&self, message_name: &str, queue_time_ns: i64, process_time_ns: i64) {
        let msg_name = if message_name.is_empty() {
            "unknown"
        } else {
            message_name
        };

        if self.use_histogram {
            self.update_histogram(RpcSource::QUEUE_TIME, queue_time_ns);
            self.update_histogram(RpcSource::PROCESS_TIME, process_time_ns);
            self.update_histogram(msg_name, process_time_ns);
        } else {
            self.rpc_source.update_timer_with_labels(
                RpcSource::QUEUE_TIME,
                queue_time_ns,
                self.name_label.clone(),
            );
            self.rpc_source.update_timer_with_labels(
                RpcSource::PROCESS_TIME,
                process_time_ns,
                self.name_label.clone(),
            );
            self.rpc_source.update_timer(msg_name, process_time_ns);
        }
    }

    /// Records RPC latencies and emits slow-RPC warnings/dumps when threshold is exceeded.
    pub fn update(&self, message_name: &str, queue_time_ns: i64, process_time_ns: i64) {
        self.record(message_name, queue_time_ns, process_time_ns);
        self.log_slow_rpc(message_name, queue_time_ns, process_time_ns);
    }

    /// Convenience helper computing queue and process durations from monotonic nanosecond timestamps.
    pub fn update_from_timestamps(
        &self,
        message_name: &str,
        message_desc: &str,
        enqueue_time_ns: i64,
        dequeue_time_ns: i64,
        end_process_time_ns: i64,
    ) {
        let queue_time_ns = dequeue_time_ns.saturating_sub(enqueue_time_ns);
        let process_time_ns = end_process_time_ns.saturating_sub(dequeue_time_ns);
        self.record(message_name, queue_time_ns, process_time_ns);
        self.log_slow_rpc(message_desc, queue_time_ns, process_time_ns);
    }

    fn log_slow_rpc(&self, message: &str, queue_time_ns: i64, process_time_ns: i64) {
        if queue_time_ns.saturating_add(process_time_ns) <= self.slow_rpc_threshold_ns {
            return;
        }

        let now_ms = current_time_ms();
        let last_log = self.last_slow_log_time_ms.load(Ordering::Relaxed);
        let should_log = self.slow_rpc_interval_ms < 0
            || (now_ms.saturating_sub(last_log) > self.slow_rpc_interval_ms
                && self
                    .last_slow_log_time_ms
                    .compare_exchange(last_log, now_ms, Ordering::AcqRel, Ordering::Relaxed)
                    .is_ok());
        if should_log {
            warn!(
                "slow rpc detected: currentQueueSize = {}, queueTime={}(ns) processTime={}(ns) message={}",
                self.current_queue_length(),
                queue_time_ns,
                process_time_ns,
                message
            );
        }

        if self.use_histogram {
            let last_dump = self.last_dump_time_ms.load(Ordering::Relaxed);
            if now_ms.saturating_sub(last_dump) > self.rpc_dump_interval_ms
                && self
                    .last_dump_time_ms
                    .compare_exchange(last_dump, now_ms, Ordering::AcqRel, Ordering::Relaxed)
                    .is_ok()
            {
                self.dump();
            }
        }
    }

    /// Formats the RPC histogram statistics report when [`Self::use_histogram`] is enabled,
    /// matching the exact line layout of `RpcMetricsTracker.dump`.
    pub fn format_dump(&self) -> Option<String> {
        if !self.use_histogram {
            return None;
        }
        use std::fmt::Write;
        let mut out = String::new();
        let _ = writeln!(out, "RPC statistics for {} (time unit: ns)", self.name);
        let _ = writeln!(out, "current queue size = {}", self.current_queue_length());
        let _ = writeln!(out, "max queue length = {}", self.max_queue_length());

        let mut entries: Vec<(String, Arc<UniformHistogram>)> = self
            .histogram_map
            .iter()
            .map(|e| (e.key().clone(), Arc::clone(e.value())))
            .collect();
        entries.sort_by(|a, b| a.0.cmp(&b.0));

        for (key, histogram) in entries {
            let snapshot = histogram.snapshot();
            let _ = writeln!(out, "histogram for {} RPC metrics: {}", self.name, key);
            let _ = writeln!(out, "count: {}", histogram.count());
            let _ = writeln!(out, "min: {}", snapshot.min());
            let _ = writeln!(out, "mean: {}", snapshot.mean());
            let _ = writeln!(out, "p50: {}", snapshot.median());
            let _ = writeln!(out, "p75: {}", snapshot.p75());
            let _ = writeln!(out, "p95: {}", snapshot.p95());
            let _ = writeln!(out, "p99: {}", snapshot.p99());
            let _ = writeln!(out, "max: {}", snapshot.max());
        }
        Some(out)
    }

    /// Logs the formatted RPC histogram statistics report when [`Self::use_histogram`] is enabled.
    pub fn dump(&self) {
        if let Some(report) = self.format_dump() {
            info!("{report}");
        }
    }
}

fn current_time_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

// ============================================================================
// NettyMemoryMetrics
// ============================================================================

/// Per-arena verbose metrics corresponding to Netty `PoolArenaMetric`.
pub trait PoolArenaMetrics: Send + Sync {
    fn num_allocations(&self) -> i64;
    fn num_tiny_allocations(&self) -> i64;
    fn num_small_allocations(&self) -> i64;
    fn num_normal_allocations(&self) -> i64;
    fn num_huge_allocations(&self) -> i64;
    fn num_deallocations(&self) -> i64;
    fn num_tiny_deallocations(&self) -> i64;
    fn num_small_deallocations(&self) -> i64;
    fn num_normal_deallocations(&self) -> i64;
    fn num_huge_deallocations(&self) -> i64;
    fn num_active_allocations(&self) -> i64;
    fn num_active_tiny_allocations(&self) -> i64;
    fn num_active_small_allocations(&self) -> i64;
    fn num_active_normal_allocations(&self) -> i64;
    fn num_active_huge_allocations(&self) -> i64;
    fn num_active_bytes(&self) -> i64;
}

/// Atomic-backed [`PoolArenaMetrics`] implementation.
#[derive(Debug, Default)]
pub struct AtomicPoolArenaMetrics {
    pub num_allocations: AtomicI64,
    pub num_tiny_allocations: AtomicI64,
    pub num_small_allocations: AtomicI64,
    pub num_normal_allocations: AtomicI64,
    pub num_huge_allocations: AtomicI64,
    pub num_deallocations: AtomicI64,
    pub num_tiny_deallocations: AtomicI64,
    pub num_small_deallocations: AtomicI64,
    pub num_normal_deallocations: AtomicI64,
    pub num_huge_deallocations: AtomicI64,
    pub num_active_allocations: AtomicI64,
    pub num_active_tiny_allocations: AtomicI64,
    pub num_active_small_allocations: AtomicI64,
    pub num_active_normal_allocations: AtomicI64,
    pub num_active_huge_allocations: AtomicI64,
    pub num_active_bytes: AtomicI64,
}

impl PoolArenaMetrics for AtomicPoolArenaMetrics {
    fn num_allocations(&self) -> i64 {
        self.num_allocations.load(Ordering::Relaxed)
    }
    fn num_tiny_allocations(&self) -> i64 {
        self.num_tiny_allocations.load(Ordering::Relaxed)
    }
    fn num_small_allocations(&self) -> i64 {
        self.num_small_allocations.load(Ordering::Relaxed)
    }
    fn num_normal_allocations(&self) -> i64 {
        self.num_normal_allocations.load(Ordering::Relaxed)
    }
    fn num_huge_allocations(&self) -> i64 {
        self.num_huge_allocations.load(Ordering::Relaxed)
    }
    fn num_deallocations(&self) -> i64 {
        self.num_deallocations.load(Ordering::Relaxed)
    }
    fn num_tiny_deallocations(&self) -> i64 {
        self.num_tiny_deallocations.load(Ordering::Relaxed)
    }
    fn num_small_deallocations(&self) -> i64 {
        self.num_small_deallocations.load(Ordering::Relaxed)
    }
    fn num_normal_deallocations(&self) -> i64 {
        self.num_normal_deallocations.load(Ordering::Relaxed)
    }
    fn num_huge_deallocations(&self) -> i64 {
        self.num_huge_deallocations.load(Ordering::Relaxed)
    }
    fn num_active_allocations(&self) -> i64 {
        self.num_active_allocations.load(Ordering::Relaxed)
    }
    fn num_active_tiny_allocations(&self) -> i64 {
        self.num_active_tiny_allocations.load(Ordering::Relaxed)
    }
    fn num_active_small_allocations(&self) -> i64 {
        self.num_active_small_allocations.load(Ordering::Relaxed)
    }
    fn num_active_normal_allocations(&self) -> i64 {
        self.num_active_normal_allocations.load(Ordering::Relaxed)
    }
    fn num_active_huge_allocations(&self) -> i64 {
        self.num_active_huge_allocations.load(Ordering::Relaxed)
    }
    fn num_active_bytes(&self) -> i64 {
        self.num_active_bytes.load(Ordering::Relaxed)
    }
}

/// Metrics interface for an unpooled buffer allocator, corresponding to Netty `UnpooledByteBufAllocator`.
pub trait UnpooledAllocatorMetrics: Send + Sync {
    fn used_heap_memory(&self) -> i64;
    fn used_direct_memory(&self) -> i64;
}

/// Atomic-backed [`UnpooledAllocatorMetrics`] implementation.
#[derive(Debug, Default)]
pub struct AtomicUnpooledAllocatorMetrics {
    pub used_heap_memory: AtomicI64,
    pub used_direct_memory: AtomicI64,
}

impl UnpooledAllocatorMetrics for AtomicUnpooledAllocatorMetrics {
    fn used_heap_memory(&self) -> i64 {
        self.used_heap_memory.load(Ordering::Relaxed)
    }

    fn used_direct_memory(&self) -> i64 {
        self.used_direct_memory.load(Ordering::Relaxed)
    }
}

/// Metrics interface for a pooled buffer allocator, corresponding to Netty `PooledByteBufAllocator`.
pub trait PooledAllocatorMetrics: Send + Sync {
    fn used_heap_memory(&self) -> i64;
    fn used_direct_memory(&self) -> i64;
    fn num_heap_arenas(&self) -> i32;
    fn num_direct_arenas(&self) -> i32;
    fn tiny_cache_size(&self) -> i32;
    fn small_cache_size(&self) -> i32;
    fn normal_cache_size(&self) -> i32;
    fn num_thread_local_caches(&self) -> i32;
    fn chunk_size(&self) -> i32;
    fn pinned_heap_memory(&self) -> i64;
    fn pinned_direct_memory(&self) -> i64;

    fn direct_arenas(&self) -> Vec<Arc<dyn PoolArenaMetrics>> {
        Vec::new()
    }

    fn heap_arenas(&self) -> Vec<Arc<dyn PoolArenaMetrics>> {
        Vec::new()
    }
}

/// Atomic-backed [`PooledAllocatorMetrics`] implementation.
#[derive(Default)]
pub struct AtomicPooledAllocatorMetrics {
    pub used_heap_memory: AtomicI64,
    pub used_direct_memory: AtomicI64,
    pub num_heap_arenas: AtomicI32,
    pub num_direct_arenas: AtomicI32,
    pub tiny_cache_size: AtomicI32,
    pub small_cache_size: AtomicI32,
    pub normal_cache_size: AtomicI32,
    pub num_thread_local_caches: AtomicI32,
    pub chunk_size: AtomicI32,
    pub pinned_heap_memory: AtomicI64,
    pub pinned_direct_memory: AtomicI64,
    pub direct_arenas: Vec<Arc<dyn PoolArenaMetrics>>,
    pub heap_arenas: Vec<Arc<dyn PoolArenaMetrics>>,
}

impl fmt::Debug for AtomicPooledAllocatorMetrics {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AtomicPooledAllocatorMetrics")
            .field("used_heap_memory", &self.used_heap_memory())
            .field("used_direct_memory", &self.used_direct_memory())
            .field("num_heap_arenas", &self.num_heap_arenas())
            .field("num_direct_arenas", &self.num_direct_arenas())
            .field("chunk_size", &self.chunk_size())
            .finish()
    }
}

impl PooledAllocatorMetrics for AtomicPooledAllocatorMetrics {
    fn used_heap_memory(&self) -> i64 {
        self.used_heap_memory.load(Ordering::Relaxed)
    }
    fn used_direct_memory(&self) -> i64 {
        self.used_direct_memory.load(Ordering::Relaxed)
    }
    fn num_heap_arenas(&self) -> i32 {
        self.num_heap_arenas.load(Ordering::Relaxed)
    }
    fn num_direct_arenas(&self) -> i32 {
        self.num_direct_arenas.load(Ordering::Relaxed)
    }
    fn tiny_cache_size(&self) -> i32 {
        self.tiny_cache_size.load(Ordering::Relaxed)
    }
    fn small_cache_size(&self) -> i32 {
        self.small_cache_size.load(Ordering::Relaxed)
    }
    fn normal_cache_size(&self) -> i32 {
        self.normal_cache_size.load(Ordering::Relaxed)
    }
    fn num_thread_local_caches(&self) -> i32 {
        self.num_thread_local_caches.load(Ordering::Relaxed)
    }
    fn chunk_size(&self) -> i32 {
        self.chunk_size.load(Ordering::Relaxed)
    }
    fn pinned_heap_memory(&self) -> i64 {
        self.pinned_heap_memory.load(Ordering::Relaxed)
    }
    fn pinned_direct_memory(&self) -> i64 {
        self.pinned_direct_memory.load(Ordering::Relaxed)
    }
    fn direct_arenas(&self) -> Vec<Arc<dyn PoolArenaMetrics>> {
        self.direct_arenas.clone()
    }
    fn heap_arenas(&self) -> Vec<Arc<dyn PoolArenaMetrics>> {
        self.heap_arenas.clone()
    }
}

/// Allocator variant passed to [`NettyMemoryMetrics`].
#[derive(Clone)]
pub enum ByteBufAllocatorMetrics {
    Unpooled(Arc<dyn UnpooledAllocatorMetrics>),
    Pooled(Arc<dyn PooledAllocatorMetrics>),
}

impl fmt::Debug for ByteBufAllocatorMetrics {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unpooled(a) => f
                .debug_struct("Unpooled")
                .field("used_heap_memory", &a.used_heap_memory())
                .field("used_direct_memory", &a.used_direct_memory())
                .finish(),
            Self::Pooled(a) => f
                .debug_struct("Pooled")
                .field("used_heap_memory", &a.used_heap_memory())
                .field("used_direct_memory", &a.used_direct_memory())
                .field("num_heap_arenas", &a.num_heap_arenas())
                .field("num_direct_arenas", &a.num_direct_arenas())
                .finish(),
        }
    }
}

/// Registers Netty-compatible buffer allocator memory gauges on an [`AbstractSource`].
///
/// Mirrors `org.apache.celeborn.common.network.util.NettyMemoryMetrics`.
#[derive(Debug)]
pub struct NettyMemoryMetrics {
    allocator: ByteBufAllocatorMetrics,
    metric_prefix: String,
    verbose_metrics_enabled: bool,
    labels: Labels,
    registered_metrics: Vec<String>,
}

impl NettyMemoryMetrics {
    /// Exact set of per-arena verbose metric names registered when `verbose_metrics_enabled` is true.
    pub const VERBOSE_METRICS: &'static [&'static str] = &[
        "numAllocations",
        "numTinyAllocations",
        "numSmallAllocations",
        "numNormalAllocations",
        "numHugeAllocations",
        "numDeallocations",
        "numTinyDeallocations",
        "numSmallDeallocations",
        "numNormalDeallocations",
        "numHugeDeallocations",
        "numActiveAllocations",
        "numActiveTinyAllocations",
        "numActiveSmallAllocations",
        "numActiveNormalAllocations",
        "numActiveHugeAllocations",
        "numActiveBytes",
    ];

    /// Constructs a [`NettyMemoryMetrics`] instance and immediately registers its gauges on `source`
    /// when `source` is `Some`.
    pub fn new(
        allocator: ByteBufAllocatorMetrics,
        metric_prefix: impl Into<String>,
        verbose_metrics_enabled: bool,
        source: Option<&AbstractSource>,
        labels: Labels,
    ) -> Self {
        let mut metrics = Self {
            allocator,
            metric_prefix: metric_prefix.into(),
            verbose_metrics_enabled,
            labels,
            registered_metrics: Vec::new(),
        };
        if let Some(src) = source {
            metrics.register_metrics(src);
        }
        metrics
    }

    #[inline]
    pub fn metric_prefix(&self) -> &str {
        &self.metric_prefix
    }

    #[inline]
    pub fn verbose_metrics_enabled(&self) -> bool {
        self.verbose_metrics_enabled
    }

    #[inline]
    pub fn labels(&self) -> &Labels {
        &self.labels
    }

    #[inline]
    pub fn allocator(&self) -> &ByteBufAllocatorMetrics {
        &self.allocator
    }

    /// Removes all gauges registered by this [`NettyMemoryMetrics`] instance from `source`.
    pub fn unregister(&self, source: &AbstractSource) {
        for name in &self.registered_metrics {
            source.remove_gauge_with_labels(name, &self.labels);
        }
    }

    fn register_metrics(&mut self, source: &AbstractSource) {
        match self.allocator.clone() {
            ByteBufAllocatorMetrics::Unpooled(unpooled) => {
                debug!("Setup netty metrics for UnpooledByteBufAllocator");
                let a = Arc::clone(&unpooled);
                self.add_gauge(source, &["usedHeapMemory"], move || a.used_heap_memory());

                self.add_gauge(source, &["usedDirectMemory"], move || {
                    unpooled.used_direct_memory()
                });
            }
            ByteBufAllocatorMetrics::Pooled(pooled) => {
                debug!("Setup netty metrics for PooledByteBufAllocator");
                let a = Arc::clone(&pooled);
                self.add_gauge(source, &["usedHeapMemory"], move || a.used_heap_memory());

                let a = Arc::clone(&pooled);
                self.add_gauge(source, &["usedDirectMemory"], move || {
                    a.used_direct_memory()
                });

                let a = Arc::clone(&pooled);
                self.add_gauge(source, &["numHeapArenas"], move || a.num_heap_arenas());

                let a = Arc::clone(&pooled);
                self.add_gauge(source, &["numDirectArenas"], move || a.num_direct_arenas());

                let a = Arc::clone(&pooled);
                self.add_gauge(source, &["tinyCacheSize"], move || a.tiny_cache_size());

                let a = Arc::clone(&pooled);
                self.add_gauge(source, &["smallCacheSize"], move || a.small_cache_size());

                let a = Arc::clone(&pooled);
                self.add_gauge(source, &["normalCacheSize"], move || a.normal_cache_size());

                let a = Arc::clone(&pooled);
                self.add_gauge(source, &["numThreadLocalCaches"], move || {
                    a.num_thread_local_caches()
                });

                let a = Arc::clone(&pooled);
                self.add_gauge(source, &["chunkSize"], move || a.chunk_size());

                let a = Arc::clone(&pooled);
                self.add_gauge(source, &["pinnedHeapMemory"], move || {
                    a.pinned_heap_memory()
                });

                let a = Arc::clone(&pooled);
                self.add_gauge(source, &["pinnedDirectMemory"], move || {
                    a.pinned_direct_memory()
                });

                if self.verbose_metrics_enabled {
                    let direct_arenas = pooled.direct_arenas();
                    for (idx, arena) in direct_arenas.into_iter().enumerate() {
                        self.register_arena_metric(source, arena, &format!("directArena{idx}"));
                    }

                    let heap_arenas = pooled.heap_arenas();
                    for (idx, arena) in heap_arenas.into_iter().enumerate() {
                        self.register_arena_metric(source, arena, &format!("heapArena{idx}"));
                    }
                }
            }
        }
    }

    fn add_gauge<F, T>(&mut self, source: &AbstractSource, parts: &[&str], f: F)
    where
        F: Fn() -> T + Send + Sync + 'static,
        T: Into<crate::metrics::core::GaugeValue>,
    {
        let metric_name = MetricRegistry::name(&self.metric_prefix, parts);
        source.add_gauge_with_labels(metric_name.clone(), self.labels.clone(), f);
        self.registered_metrics.push(metric_name);
    }

    fn register_arena_metric(
        &mut self,
        source: &AbstractSource,
        arena: Arc<dyn PoolArenaMetrics>,
        arena_name: &str,
    ) {
        for &metric in Self::VERBOSE_METRICS {
            let a = Arc::clone(&arena);
            self.add_gauge(source, &[arena_name, metric], move || match metric {
                "numAllocations" => a.num_allocations(),
                "numTinyAllocations" => a.num_tiny_allocations(),
                "numSmallAllocations" => a.num_small_allocations(),
                "numNormalAllocations" => a.num_normal_allocations(),
                "numHugeAllocations" => a.num_huge_allocations(),
                "numDeallocations" => a.num_deallocations(),
                "numTinyDeallocations" => a.num_tiny_deallocations(),
                "numSmallDeallocations" => a.num_small_deallocations(),
                "numNormalDeallocations" => a.num_normal_deallocations(),
                "numHugeDeallocations" => a.num_huge_deallocations(),
                "numActiveAllocations" => a.num_active_allocations(),
                "numActiveTinyAllocations" => a.num_active_tiny_allocations(),
                "numActiveSmallAllocations" => a.num_active_small_allocations(),
                "numActiveNormalAllocations" => a.num_active_normal_allocations(),
                "numActiveHugeAllocations" => a.num_active_huge_allocations(),
                "numActiveBytes" => a.num_active_bytes(),
                _ => -1,
            });
        }
    }
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::core::GaugeValue;

    fn test_conf() -> CelebornConf {
        let conf = CelebornConf::new();
        conf.set("celeborn.worker.http.port", "9096").unwrap();
        conf
    }

    #[test]
    fn worker_source_pre_registers_all_counters_timers_histograms_and_metadata_labels() {
        let conf = test_conf();
        conf.set(
            "celeborn.worker.graceful.shutdown.recoverDbBackend",
            "ROCKSDB",
        )
        .unwrap();
        let ws = WorkerSource::new(&conf);

        assert_eq!(ws.source_name(), "worker");
        assert_eq!(ws.role(), Role::WORKER);
        // 31 unlabeled + 4 metadata labeled = 35 counters
        assert_eq!(ws.counters().len(), 35);
        // 23 timers
        assert_eq!(ws.timers().len(), 23);
        // 2 histograms
        assert_eq!(ws.histograms().len(), 2);

        // Exercise push/fetch/replicate/commit/flush/metadata counters and timers.
        ws.inc_counter(WorkerSource::WRITE_DATA_SUCCESS_COUNT, 10);
        ws.inc_counter(WorkerSource::WRITE_DATA_HARD_SPLIT_COUNT, 2);
        ws.inc_counter(WorkerSource::REPLICATE_DATA_TIMEOUT_COUNT, 1);
        ws.inc_counter(WorkerSource::COMMIT_FILES_FAIL_COUNT, 3);
        ws.inc_counter(WorkerSource::S3_FLUSH_COUNT, 4);
        ws.inc_counter(WorkerSource::S3_FLUSH_SIZE, 65536);
        assert_eq!(
            ws.get_counter_count(WorkerSource::WRITE_DATA_SUCCESS_COUNT),
            10
        );
        assert_eq!(ws.get_counter_count(WorkerSource::S3_FLUSH_SIZE), 65536);
        assert_eq!(ws.get_counter_count("NonExistentCounter"), 0);

        let write_ok = WorkerSource::write_success_count_labels("ROCKSDB");
        assert_eq!(
            write_ok.get("dbBackend").map(String::as_str),
            Some("rocksdb")
        );
        assert_eq!(write_ok.get("operation").map(String::as_str), Some("write"));
        assert_eq!(write_ok.get("status").map(String::as_str), Some("success"));
        ws.inc_counter_with_labels(WorkerSource::METADATA_OPERATION_STATUS_COUNT, 5, &write_ok);
        assert_eq!(
            ws.get_counter(WorkerSource::METADATA_OPERATION_STATUS_COUNT, &write_ok)
                .unwrap()
                .counter
                .count(),
            5
        );

        ws.update_histogram(WorkerSource::PARTITION_FILE_SIZE, 1024 * 1024);
        ws.update_histogram(WorkerSource::FETCH_CHUNK_TRANSFER_SIZE, 4096);
        ws.update_timer(WorkerSource::SORT_TIME, 2_500_000);
        ws.sample(WorkerSource::COMMIT_FILES_TIME, "commit-1", || ());

        let prom = ws.get_metrics();
        assert!(prom.contains("metrics_WriteDataSuccessCount_Count{"));
        assert!(prom.contains("metrics_MetadataOperationStatusCount_Count{"));
        assert!(prom.contains(r#"dbBackend="rocksdb""#));
        assert!(prom.contains(r#"operation="write""#));
        assert!(prom.contains(r#"status="success""#));
        assert!(prom.contains("metrics_PartitionFileSizeBytes_Count{"));
        assert!(prom.contains("metrics_SortTime_Max{"));
        assert!(prom.contains("metrics_CommitFilesTime_Count{"));
    }

    #[test]
    fn worker_source_active_connection_tracking_per_app() {
        let conf = test_conf();
        conf.set("celeborn.metrics.worker.appLevel.enabled", "true")
            .unwrap();
        let ws = WorkerSource::new(&conf);

        ws.connection_active("ch-1");
        ws.connection_active("ch-2");
        assert_eq!(
            ws.get_counter_count(WorkerSource::ACTIVE_CONNECTION_COUNT),
            2
        );

        // Same app recorded multiple times on ch-1 counts only once for that channel.
        ws.record_app_active_connection("ch-1", "app-1-0");
        ws.record_app_active_connection("ch-1", "app-1-1");
        ws.record_app_active_connection("ch-2", "app-1-0");
        ws.record_app_active_connection("ch-2", "app-2-3");
        // Invalid shuffleKey and unknown channel are ignored gracefully without panicking.
        ws.record_app_active_connection("ch-1", "malformed");
        ws.record_app_active_connection("ch-unknown", "app-3-0");

        let mut app1_label = Labels::new();
        app1_label.insert("applicationId".to_string(), "app-1".to_string());
        let mut app2_label = Labels::new();
        app2_label.insert("applicationId".to_string(), "app-2".to_string());

        assert_eq!(
            ws.get_counter(WorkerSource::ACTIVE_CONNECTION_COUNT, &app1_label)
                .unwrap()
                .counter
                .count(),
            2
        );
        assert_eq!(
            ws.get_counter(WorkerSource::ACTIVE_CONNECTION_COUNT, &app2_label)
                .unwrap()
                .counter
                .count(),
            1
        );

        // Closing ch-1 decrements global and app-1, leaves app-2 untouched.
        ws.connection_inactive("ch-1");
        assert_eq!(
            ws.get_counter_count(WorkerSource::ACTIVE_CONNECTION_COUNT),
            1
        );
        assert_eq!(
            ws.get_counter(WorkerSource::ACTIVE_CONNECTION_COUNT, &app1_label)
                .unwrap()
                .counter
                .count(),
            1
        );
        assert_eq!(
            ws.get_counter(WorkerSource::ACTIVE_CONNECTION_COUNT, &app2_label)
                .unwrap()
                .counter
                .count(),
            1
        );

        // Expiring app-1 removes its counter and cleans it from ch-2's set.
        ws.remove_app_active_connection(["app-1"]);
        assert!(ws
            .get_counter(WorkerSource::ACTIVE_CONNECTION_COUNT, &app1_label)
            .is_none());
        assert!(!ws
            .app_active_connections()
            .get("ch-2")
            .unwrap()
            .contains("app-1"));

        // Closing ch-2 now only decrements global and app-2 (app-1 already removed).
        ws.connection_inactive("ch-2");
        assert_eq!(
            ws.get_counter_count(WorkerSource::ACTIVE_CONNECTION_COUNT),
            0
        );
        assert_eq!(
            ws.get_counter(WorkerSource::ACTIVE_CONNECTION_COUNT, &app2_label)
                .unwrap()
                .counter
                .count(),
            0
        );
    }

    #[test]
    fn worker_source_app_level_disabled_skips_per_app_tracking() {
        let conf = test_conf();
        conf.set("celeborn.metrics.worker.appLevel.enabled", "false")
            .unwrap();
        let ws = WorkerSource::new(&conf);

        ws.connection_active("ch-1");
        ws.record_app_active_connection("ch-1", "app-1-0");
        assert!(ws.app_active_connections().is_empty());

        let mut app1_label = Labels::new();
        app1_label.insert("applicationId".to_string(), "app-1".to_string());
        assert!(ws
            .get_counter(WorkerSource::ACTIVE_CONNECTION_COUNT, &app1_label)
            .is_none());
        assert_eq!(
            ws.get_counter_count(WorkerSource::ACTIVE_CONNECTION_COUNT),
            1
        );

        ws.connection_inactive("ch-1");
        assert_eq!(
            ws.get_counter_count(WorkerSource::ACTIVE_CONNECTION_COUNT),
            0
        );
    }

    #[test]
    fn resource_consumption_source_gauges_and_constants() {
        let conf = test_conf();
        let rcs = ResourceConsumptionSource::new(&conf, Role::WORKER);
        assert_eq!(rcs.source_name(), "ResourceConsumption");

        let mut labels = Labels::new();
        labels.insert("tenantId".to_string(), "default".to_string());
        labels.insert("name".to_string(), "alice".to_string());
        labels.insert(
            AbstractSource::APPLICATION_LABEL.to_string(),
            "app-1".to_string(),
        );

        rcs.add_gauge_with_labels(
            ResourceConsumptionSource::DISK_FILE_COUNT,
            labels.clone(),
            || 4i64,
        );
        rcs.add_gauge_with_labels(
            ResourceConsumptionSource::DISK_BYTES_WRITTEN,
            labels.clone(),
            || 4096i64,
        );
        rcs.add_gauge_with_labels(
            ResourceConsumptionSource::HDFS_FILE_COUNT,
            labels.clone(),
            || 2i64,
        );
        rcs.add_gauge_with_labels(
            ResourceConsumptionSource::HDFS_BYTES_WRITTEN,
            labels.clone(),
            || 8192i64,
        );

        let prom = rcs.get_metrics();
        assert!(prom.contains("metrics_diskFileCount_Value{"));
        assert!(prom.contains("metrics_diskBytesWritten_Value{"));
        assert!(prom.contains("metrics_hdfsFileCount_Value{"));
        assert!(prom.contains("metrics_hdfsBytesWritten_Value{"));
        assert!(prom.contains(r#"tenantId="default""#));
    }

    #[test]
    fn system_misc_source_and_loadavg_parsers() {
        assert_eq!(
            parse_proc_loadavg("0.42 0.35 0.28 1/234 5678\n"),
            Some(0.42)
        );
        assert_eq!(parse_proc_loadavg(""), None);
        assert_eq!(parse_proc_loadavg("not-a-number 0.1"), None);

        assert_eq!(parse_sysctl_loadavg("{ 2.45 2.10 1.98 }\n"), Some(2.45));
        assert_eq!(parse_sysctl_loadavg("1.25 1.00 0.75"), Some(1.25));
        assert_eq!(parse_sysctl_loadavg("{}"), None);

        let conf = test_conf();
        let sys = SystemMiscSource::new(&conf, Role::WORKER);
        assert_eq!(sys.source_name(), "system");

        let procs = sys
            .get_gauge(SystemMiscSource::AVAILABLE_PROCESSORS, &Labels::new())
            .unwrap()
            .gauge
            .value();
        assert!(procs.as_f64() >= 1.0);

        let load = sys
            .get_gauge(SystemMiscSource::SYSTEM_LOAD, &Labels::new())
            .unwrap()
            .gauge
            .value();
        // Either valid >= 0.0 load average or -1.0 when unavailable
        assert!(load.as_f64() >= 0.0 || load == GaugeValue::Float(-1.0));

        let prom = sys.get_metrics();
        assert!(prom.contains("metrics_LastMinuteSystemLoad_Value{"));
        assert!(prom.contains("metrics_AvailableProcessors_Value{"));
    }

    #[test]
    fn thread_pool_source_register_and_unregister() {
        let conf = test_conf();
        let tps = ThreadPoolSource::new(&conf, Role::WORKER);
        assert_eq!(tps.source_name(), "ThreadPool");

        let pool = Arc::new(AtomicThreadPoolMetrics::new(2, 8));
        pool.active_thread_count.store(3, Ordering::Relaxed);
        pool.pending_task_count.store(12, Ordering::Relaxed);
        pool.set_pool_size(5);
        pool.is_shutdown.store(true, Ordering::Relaxed);

        tps.register_source(
            "worker-push",
            Arc::clone(&pool) as Arc<dyn ThreadPoolMetrics>,
        );

        let mut label = Labels::new();
        label.insert("threadPool".to_string(), "worker-push".to_string());
        assert_eq!(
            tps.get_gauge(ThreadPoolSource::ACTIVE_THREAD_COUNT, &label)
                .unwrap()
                .gauge
                .value(),
            GaugeValue::Int(3)
        );
        assert_eq!(
            tps.get_gauge(ThreadPoolSource::PENDING_TASK_COUNT, &label)
                .unwrap()
                .gauge
                .value(),
            GaugeValue::Int(12)
        );
        assert_eq!(
            tps.get_gauge(ThreadPoolSource::LARGEST_POOL_SIZE, &label)
                .unwrap()
                .gauge
                .value(),
            GaugeValue::Int(5)
        );
        assert_eq!(
            tps.get_gauge(ThreadPoolSource::IS_SHUTDOWN, &label)
                .unwrap()
                .gauge
                .value(),
            GaugeValue::Int(1)
        );
        assert_eq!(
            tps.get_gauge(ThreadPoolSource::IS_TERMINATED, &label)
                .unwrap()
                .gauge
                .value(),
            GaugeValue::Int(0)
        );

        let t1 = Arc::new(AtomicExecutorThreadStatus::new());
        let t2 = Arc::new(AtomicExecutorThreadStatus::new());
        t1.mark_shutdown();
        t2.mark_terminated();
        tps.register_threads(
            "flusher-disk0",
            vec![
                Arc::clone(&t1) as Arc<dyn ExecutorThreadStatus>,
                Arc::clone(&t2) as Arc<dyn ExecutorThreadStatus>,
            ],
        );

        let mut flusher_label = Labels::new();
        flusher_label.insert("threadPool".to_string(), "flusher-disk0".to_string());
        assert_eq!(
            tps.get_gauge(ThreadPoolSource::THREAD_COUNT, &flusher_label)
                .unwrap()
                .gauge
                .value(),
            GaugeValue::Int(2)
        );
        assert_eq!(
            tps.get_gauge(ThreadPoolSource::THREAD_IS_SHUTDOWN_COUNT, &flusher_label)
                .unwrap()
                .gauge
                .value(),
            GaugeValue::Int(2)
        );
        assert_eq!(
            tps.get_gauge(ThreadPoolSource::THREAD_IS_TERMINATED_COUNT, &flusher_label)
                .unwrap()
                .gauge
                .value(),
            GaugeValue::Int(1)
        );

        tps.unregister_source("worker-push");
        assert!(!tps.gauge_exists(ThreadPoolSource::ACTIVE_THREAD_COUNT, &label));
        assert!(!tps.gauge_exists(ThreadPoolSource::IS_SHUTDOWN, &label));

        tps.unregister_source("flusher-disk0");
        assert!(!tps.gauge_exists(ThreadPoolSource::THREAD_COUNT, &flusher_label));
    }

    #[test]
    fn rpc_source_and_tracker_timer_and_histogram_modes() {
        let conf = test_conf();
        conf.set("celeborn.rpc.slow.threshold", "1ms").unwrap();
        let rpc_source = Arc::new(RpcSource::new(&conf, Role::WORKER));
        assert_eq!(rpc_source.source_name(), "RPC");

        // Standard worker endpoint -> uses RpcSource timers.
        let worker_tracker =
            RpcMetricsTracker::new(RpcNameConstants::WORKER_EP, Arc::clone(&rpc_source), &conf);
        assert!(!worker_tracker.use_histogram());
        let queue_len = Arc::new(AtomicI64::new(3));
        let q = Arc::clone(&queue_len);
        worker_tracker.init(move || q.load(Ordering::Relaxed));
        worker_tracker.update_max_length();
        assert_eq!(worker_tracker.max_queue_length(), 3);

        worker_tracker.update_from_timestamps(
            "ReserveSlots",
            "ReserveSlots(s1)",
            100,
            600,
            2_000_600,
        );

        let name_label = worker_tracker.name_label().clone();
        assert_eq!(
            rpc_source
                .get_gauge(RpcSource::QUEUE_LENGTH, &name_label)
                .unwrap()
                .gauge
                .value(),
            GaugeValue::Int(3)
        );
        assert_eq!(
            rpc_source
                .get_timer(RpcSource::QUEUE_TIME, &name_label)
                .unwrap()
                .timer
                .count(),
            1
        );
        assert_eq!(
            rpc_source
                .get_timer(RpcSource::PROCESS_TIME, &name_label)
                .unwrap()
                .timer
                .count(),
            1
        );
        assert_eq!(
            rpc_source
                .get_timer("ReserveSlots", &Labels::new())
                .unwrap()
                .timer
                .count(),
            1
        );
        assert!(worker_tracker.format_dump().is_none());

        worker_tracker.close();
        assert!(!rpc_source.gauge_exists(RpcSource::QUEUE_LENGTH, &name_label));
        assert!(rpc_source
            .get_timer(RpcSource::QUEUE_TIME, &name_label)
            .is_none());

        // Endpoint verifier -> uses local uniform histograms and dump report.
        let verifier_tracker =
            RpcMetricsTracker::new(RPC_ENDPOINT_VERIFIER_NAME, Arc::clone(&rpc_source), &conf);
        assert!(verifier_tracker.use_histogram());
        verifier_tracker.init(|| 5);
        verifier_tracker.update_max_length();
        verifier_tracker.update("CheckExistence", 500_000, 2_000_000);
        verifier_tracker.update("CheckExistence", 100_000, 3_000_000);

        let hist = verifier_tracker.histogram("CheckExistence").unwrap();
        assert_eq!(hist.count(), 2);
        let snap = hist.snapshot();
        assert_eq!(snap.min(), 2_000_000);
        assert_eq!(snap.max(), 3_000_000);

        let report = verifier_tracker.format_dump().unwrap();
        assert!(report.contains("RPC statistics for endpoint-verifier (time unit: ns)"));
        assert!(report.contains("current queue size = 5"));
        assert!(report.contains("max queue length = 5"));
        assert!(report.contains("histogram for endpoint-verifier RPC metrics: CheckExistence"));
        assert!(report.contains("count: 2"));
        verifier_tracker.close();
        assert!(verifier_tracker.histogram("CheckExistence").is_none());
    }

    #[test]
    fn netty_memory_metrics_unpooled_and_pooled_verbose() {
        let conf = test_conf();
        let source = AbstractSource::new(&conf, Role::WORKER, "worker");

        // Unpooled
        let unpooled = Arc::new(AtomicUnpooledAllocatorMetrics::default());
        unpooled.used_heap_memory.store(1024, Ordering::Relaxed);
        unpooled.used_direct_memory.store(2048, Ordering::Relaxed);
        let unpooled_metrics = NettyMemoryMetrics::new(
            ByteBufAllocatorMetrics::Unpooled(unpooled),
            "unpooled-push",
            false,
            Some(&source),
            Labels::new(),
        );
        assert_eq!(
            source
                .get_gauge("unpooled-push.usedHeapMemory", &Labels::new())
                .unwrap()
                .gauge
                .value(),
            GaugeValue::Int(1024)
        );
        assert_eq!(
            source
                .get_gauge("unpooled-push.usedDirectMemory", &Labels::new())
                .unwrap()
                .gauge
                .value(),
            GaugeValue::Int(2048)
        );

        // Pooled with verbose direct + heap arenas
        let direct_arena = Arc::new(AtomicPoolArenaMetrics::default());
        direct_arena.num_allocations.store(15, Ordering::Relaxed);
        direct_arena
            .num_active_bytes
            .store(65536, Ordering::Relaxed);

        let heap_arena = Arc::new(AtomicPoolArenaMetrics::default());
        heap_arena.num_deallocations.store(7, Ordering::Relaxed);

        let pooled = Arc::new(AtomicPooledAllocatorMetrics {
            used_heap_memory: AtomicI64::new(4096),
            used_direct_memory: AtomicI64::new(131072),
            num_heap_arenas: AtomicI32::new(1),
            num_direct_arenas: AtomicI32::new(1),
            tiny_cache_size: AtomicI32::new(512),
            small_cache_size: AtomicI32::new(256),
            normal_cache_size: AtomicI32::new(64),
            num_thread_local_caches: AtomicI32::new(4),
            chunk_size: AtomicI32::new(4 * 1024 * 1024),
            pinned_heap_memory: AtomicI64::new(0),
            pinned_direct_memory: AtomicI64::new(32768),
            direct_arenas: vec![direct_arena],
            heap_arenas: vec![heap_arena],
        });

        let mut labels = Labels::new();
        labels.insert("allocatorIndex".to_string(), "0".to_string());
        let pooled_metrics = NettyMemoryMetrics::new(
            ByteBufAllocatorMetrics::Pooled(pooled),
            "push",
            true,
            Some(&source),
            labels.clone(),
        );

        assert_eq!(
            source
                .get_gauge("push.usedDirectMemory", &labels)
                .unwrap()
                .gauge
                .value(),
            GaugeValue::Int(131072)
        );
        assert_eq!(
            source
                .get_gauge("push.pinnedDirectMemory", &labels)
                .unwrap()
                .gauge
                .value(),
            GaugeValue::Int(32768)
        );
        assert_eq!(
            source
                .get_gauge("push.directArena0.numAllocations", &labels)
                .unwrap()
                .gauge
                .value(),
            GaugeValue::Int(15)
        );
        assert_eq!(
            source
                .get_gauge("push.directArena0.numActiveBytes", &labels)
                .unwrap()
                .gauge
                .value(),
            GaugeValue::Int(65536)
        );
        assert_eq!(
            source
                .get_gauge("push.heapArena0.numDeallocations", &labels)
                .unwrap()
                .gauge
                .value(),
            GaugeValue::Int(7)
        );

        // Verify all 16 verbose metrics exist for both directArena0 and heapArena0.
        for &m in NettyMemoryMetrics::VERBOSE_METRICS {
            assert!(source.gauge_exists(&format!("push.directArena0.{m}"), &labels));
            assert!(source.gauge_exists(&format!("push.heapArena0.{m}"), &labels));
        }

        // Unregister removes all gauges cleanly.
        unpooled_metrics.unregister(&source);
        pooled_metrics.unregister(&source);
        assert!(!source.gauge_exists("unpooled-push.usedHeapMemory", &Labels::new()));
        assert!(!source.gauge_exists("push.directArena0.numActiveBytes", &labels));
    }

    #[test]
    fn uniform_histogram_respects_capacity_bound() {
        let hist = UniformHistogram::with_capacity(16);
        for i in 1..=200 {
            hist.update(i);
        }
        assert_eq!(hist.count(), 200);
        let snap = hist.snapshot();
        assert_eq!(snap.size(), 16);
        assert!(snap.min() >= 1 && snap.max() <= 200);
    }

    #[test]
    fn thread_pool_source_global_singleton_and_netty_non_verbose() {
        let conf = test_conf();
        ThreadPoolSource::reset_global();
        assert!(ThreadPoolSource::get_global().is_none());

        let global1 = ThreadPoolSource::global(&conf, Role::WORKER);
        let global2 = ThreadPoolSource::global(&conf, Role::WORKER);
        assert!(Arc::ptr_eq(&global1, &global2));

        let pool = Arc::new(AtomicThreadPoolMetrics::new(1, 4));
        ThreadPoolSource::register_global_source(
            "global-pool",
            Arc::clone(&pool) as Arc<dyn ThreadPoolMetrics>,
        );
        let mut label = Labels::new();
        label.insert("threadPool".to_string(), "global-pool".to_string());
        assert!(global1.gauge_exists(ThreadPoolSource::POOL_SIZE, &label));

        ThreadPoolSource::unregister_global_source("global-pool");
        assert!(!global1.gauge_exists(ThreadPoolSource::POOL_SIZE, &label));
        ThreadPoolSource::reset_global();

        // NettyMemoryMetrics with verbose=false skips arena metrics, and source=None is a no-op.
        let direct_arena = Arc::new(AtomicPoolArenaMetrics::default());
        let pooled = Arc::new(AtomicPooledAllocatorMetrics {
            direct_arenas: vec![direct_arena],
            ..Default::default()
        });
        let source = AbstractSource::new(&conf, Role::WORKER, "worker");
        let _m1 = NettyMemoryMetrics::new(
            ByteBufAllocatorMetrics::Pooled(Arc::clone(&pooled) as Arc<dyn PooledAllocatorMetrics>),
            "quiet-pool",
            false,
            Some(&source),
            Labels::new(),
        );
        assert!(source.gauge_exists("quiet-pool.usedDirectMemory", &Labels::new()));
        assert!(!source.gauge_exists("quiet-pool.directArena0.numAllocations", &Labels::new()));

        let _m2 = NettyMemoryMetrics::new(
            ByteBufAllocatorMetrics::Pooled(pooled),
            "none-pool",
            true,
            None,
            Labels::new(),
        );
        assert!(!source.gauge_exists("none-pool.usedDirectMemory", &Labels::new()));

        // RpcMetricsTracker enables histogram mode for LifecycleManagerEndpoint as well.
        let rpc_source = Arc::new(RpcSource::new(&conf, Role::CLIENT));
        let lm_tracker = RpcMetricsTracker::new(
            RpcNameConstants::LIFECYCLE_MANAGER_EP,
            Arc::clone(&rpc_source),
            &conf,
        );
        assert!(lm_tracker.use_histogram());
        lm_tracker.record("", 10, 20);
        assert_eq!(lm_tracker.histogram("unknown").unwrap().count(), 1);
    }

    #[test]
    fn concrete_source_wrappers_delegate_sample_correctly() {
        fn assert_sample_delegation<S: Source>(source: &S) {
            let inner = source.as_abstract_source().unwrap();
            inner.add_timer("DelegationTimer");

            // With metrics.sample.rate=0.0, an unsampled source.sample() call must NOT
            // stop a pre-existing in-flight timer sharing the same key.
            inner.do_start_timer("DelegationTimer", "shared-key", &Labels::new());
            let out = source.sample("DelegationTimer", "shared-key", || 42);
            assert_eq!(out, 42);
            assert_eq!(
                inner
                    .get_timer("DelegationTimer", &Labels::new())
                    .unwrap()
                    .timer
                    .count(),
                0
            );
            inner.do_stop_timer("DelegationTimer", "shared-key", &Labels::new());
            assert_eq!(
                inner
                    .get_timer("DelegationTimer", &Labels::new())
                    .unwrap()
                    .timer
                    .count(),
                1
            );
        }

        fn assert_sample_unwind_safe<S: Source>(source: &S) {
            let inner = source.as_abstract_source().unwrap();
            inner.add_timer("PanicDelegationTimer");

            let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                source.sample("PanicDelegationTimer", "panic-key", || -> () {
                    panic!("expected panic");
                });
            }));
            assert!(panicked.is_err());
            assert_eq!(
                inner
                    .get_timer("PanicDelegationTimer", &Labels::new())
                    .unwrap()
                    .timer
                    .count(),
                1
            );
        }

        let unsampled_conf = test_conf();
        unsampled_conf
            .set("celeborn.metrics.sample.rate", "0.0")
            .unwrap();
        assert_sample_delegation(&WorkerSource::new(&unsampled_conf));
        assert_sample_delegation(&ResourceConsumptionSource::new(
            &unsampled_conf,
            Role::WORKER,
        ));
        assert_sample_delegation(&SystemMiscSource::new(&unsampled_conf, Role::WORKER));
        assert_sample_delegation(&ThreadPoolSource::new(&unsampled_conf, Role::WORKER));
        assert_sample_delegation(&RpcSource::new(&unsampled_conf, Role::WORKER));

        let sampled_conf = test_conf();
        sampled_conf
            .set("celeborn.metrics.sample.rate", "1.0")
            .unwrap();
        assert_sample_unwind_safe(&WorkerSource::new(&sampled_conf));
        assert_sample_unwind_safe(&ResourceConsumptionSource::new(&sampled_conf, Role::WORKER));
        assert_sample_unwind_safe(&SystemMiscSource::new(&sampled_conf, Role::WORKER));
        assert_sample_unwind_safe(&ThreadPoolSource::new(&sampled_conf, Role::WORKER));
        assert_sample_unwind_safe(&RpcSource::new(&sampled_conf, Role::WORKER));
    }
}
