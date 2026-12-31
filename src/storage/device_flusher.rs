//! `DeviceObserver`, `ObservedDevice`, `DeviceMonitor`, `FlushNotifier`, `FlushTask`, and
//! bounded-queue asynchronous `Flusher` implementations (`LocalFlusher`, `HdfsFlusher`/`DfsFlusher`,
//! `S3Flusher`, `OssFlusher`).
//!
//! Mirrors Apache Celeborn 0.7.0 storage device monitoring and async flushing:
//! - `DeviceObserver.scala`
//! - `ObservedDevice.scala`
//! - `DeviceMonitor.scala`
//! - `FlushNotifier.java`
//! - `FlushTask.scala`
//! - `Flusher.scala`

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::fs::File;
use std::hash::{Hash, Hasher};
use std::io::{self, BufRead, BufReader, IoSlice, Write};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, OnceLock, Weak};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::common::conf::CelebornConf;
use crate::common::utils::{DiskUtils, Utils};
use crate::metrics::sources::{
    AtomicExecutorThreadStatus, ExecutorThreadStatus, ThreadPoolSource, WorkerSource,
};
use crate::metrics::{AbstractSource, Labels, Source};
use crate::proto::domain::{DeviceInfo, DiskInfo, DiskStatus, StorageType, TimeWindow};
use bytes::{Bytes, BytesMut};
use dashmap::DashMap;
use futures::future::BoxFuture;
use parking_lot::{Condvar, Mutex, RwLock};
use tracing::{debug, error, info, warn};

use crate::storage::congestion::CongestionController;
use crate::storage::memory::MemoryManager;
use crate::storage::remote::{
    HdfsClient, HdfsFileWriter, MultipartUploadHandler, RemoteStorageResult,
};

// ============================================================================
// Constants & Shared Helpers
// ============================================================================

/// Default per-worker-thread flush queue capacity (`usize::MAX`, matching upstream Apache Celeborn
/// `Flusher.scala`'s unbounded `LinkedBlockingQueue[FlushTask]`, where backpressure is enforced by
/// `MemoryManager`'s byte watermarks rather than a fixed task-count ceiling).
pub const DEFAULT_FLUSH_QUEUE_CAPACITY: usize = usize::MAX;

/// Default bounded pool capacity for recycled [`FlushBuffer`] containers.
pub const DEFAULT_BUFFER_POOL_CAPACITY: usize = 64;

/// Maximum pre-allocated reusable copy buffer size per flusher worker thread (64 MiB).
const MAX_PREALLOC_COPY_BUFFER_BYTES: usize = 64 * 1024 * 1024;

static NEXT_OBSERVER_ID: AtomicU64 = AtomicU64::new(1);
static NEXT_FLUSHER_ID: AtomicU64 = AtomicU64::new(1);
static NEXT_PROBE_FILE_ID: AtomicU64 = AtomicU64::new(1);

/// Shared mutable [`DiskInfo`] handle shared across `StorageManager`, `DeviceMonitor`,
/// `ObservedDevice`, and `LocalFlusher`.
pub type SharedDiskInfo = Arc<RwLock<DiskInfo>>;

/// Wall-clock source returning epoch milliseconds (injectable for deterministic tests).
pub type ClockFn = Arc<dyn Fn() -> i64 + Send + Sync>;

/// Unique handle identifying a registered [`DeviceObserver`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ObserverId(pub u64);

fn system_now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

fn default_clock() -> ClockFn {
    Arc::new(system_now_ms)
}

fn monotonic_nanos() -> i64 {
    static ANCHOR: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    let anchor = ANCHOR.get_or_init(Instant::now);
    anchor.elapsed().as_nanos().min(i64::MAX as u128).max(1) as i64
}

fn clone_io_error(err: &io::Error) -> io::Error {
    io::Error::new(err.kind(), err.to_string())
}

/// Handle to a Celeborn metrics source (`WorkerSource` or `AbstractSource`).
#[derive(Clone)]
pub enum MetricsSource {
    Worker(Arc<WorkerSource>),
    Abstract(Arc<AbstractSource>),
}

impl MetricsSource {
    #[inline]
    pub fn as_abstract(&self) -> &AbstractSource {
        match self {
            Self::Worker(w) => w,
            Self::Abstract(a) => a.as_ref(),
        }
    }
}

impl fmt::Debug for MetricsSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Worker(_) => f.write_str("MetricsSource::Worker(..)"),
            Self::Abstract(_) => f.write_str("MetricsSource::Abstract(..)"),
        }
    }
}

impl From<Arc<WorkerSource>> for MetricsSource {
    fn from(source: Arc<WorkerSource>) -> Self {
        Self::Worker(source)
    }
}

impl From<Arc<AbstractSource>> for MetricsSource {
    fn from(source: Arc<AbstractSource>) -> Self {
        Self::Abstract(source)
    }
}

/// Callback trait allowing `Flusher` to report flushed bytes to `CongestionController`
/// without creating a circular dependency between `device_flusher` and `congestion`.
pub trait FlushConsumeObserver: Send + Sync {
    /// Called when `num_bytes` of buffered disk data have been flushed and released.
    fn consume_bytes(&self, num_bytes: i64);
}

/// Target for recording flush latency into a [`TimeWindow`].
#[derive(Clone)]
pub enum FlushTimeMetric {
    /// Standalone shared [`TimeWindow`].
    TimeWindow(Arc<TimeWindow>),
    /// Updates `disk_info.flush_time_metrics` directly inside a [`SharedDiskInfo`].
    Disk(SharedDiskInfo),
}

impl FlushTimeMetric {
    #[inline]
    pub fn update(&self, delta_nanos: i64) {
        match self {
            Self::TimeWindow(tw) => tw.update(delta_nanos),
            Self::Disk(disk) => {
                if let Some(ref tw) = disk.read().flush_time_metrics {
                    tw.update(delta_nanos);
                }
            }
        }
    }
}

impl fmt::Debug for FlushTimeMetric {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TimeWindow(tw) => f.debug_tuple("TimeWindow").field(tw).finish(),
            Self::Disk(disk) => f
                .debug_tuple("Disk")
                .field(&disk.read().mount_point)
                .finish(),
        }
    }
}

impl From<Arc<TimeWindow>> for FlushTimeMetric {
    fn from(tw: Arc<TimeWindow>) -> Self {
        Self::TimeWindow(tw)
    }
}

impl From<SharedDiskInfo> for FlushTimeMetric {
    fn from(disk: SharedDiskInfo) -> Self {
        Self::Disk(disk)
    }
}

// ============================================================================
// DeviceObserver
// ============================================================================

/// Observer notified when a monitored storage device changes health or disk usage status.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.storage.DeviceObserver`.
pub trait DeviceObserver: Send + Sync {
    /// Called on critical device/disk errors (e.g. `CRITICAL_ERROR`).
    fn notify_error(&self, _mount_point: &str, _disk_status: DiskStatus) {}

    /// Called on non-critical errors (e.g. `IO_HANG`, `READ_OR_WRITE_FAILURE`).
    fn notify_non_critical_error(&self, _mount_point: &str, _disk_status: DiskStatus) {}

    /// Called when a previously unhealthy or checked mount point is healthy.
    fn notify_healthy(&self, _mount_point: &str) {}

    /// Called when disk free space drops below the reserved threshold or usable space is `<= 0`.
    fn notify_high_disk_usage(&self, _mount_point: &str) {}
}

// ============================================================================
// ObservedDevice
// ============================================================================

#[derive(Debug)]
struct IoHangState {
    last_read_complete: i64,
    last_write_complete: i64,
    last_read_in_flight: i64,
    last_write_in_flight: i64,
}

impl Default for IoHangState {
    fn default() -> Self {
        Self {
            last_read_complete: -1,
            last_write_complete: -1,
            last_read_in_flight: -1,
            last_write_in_flight: -1,
        }
    }
}

#[derive(Clone)]
enum RegisteredObserver {
    Strong(Arc<dyn DeviceObserver>),
    Weak(Weak<dyn DeviceObserver>),
}

impl RegisteredObserver {
    fn upgrade(&self) -> Option<Arc<dyn DeviceObserver>> {
        match self {
            Self::Strong(arc) => Some(Arc::clone(arc)),
            Self::Weak(weak) => weak.upgrade(),
        }
    }
}

#[derive(Default)]
struct ObserverRegistry {
    by_id: HashMap<ObserverId, (usize, RegisteredObserver)>,
    ptr_to_id: HashMap<usize, ObserverId>,
}

impl ObserverRegistry {
    fn insert_strong(&mut self, observer: Arc<dyn DeviceObserver>) -> ObserverId {
        let ptr_key = Arc::as_ptr(&observer).cast::<()>() as usize;
        if let Some(&existing_id) = self.ptr_to_id.get(&ptr_key) {
            return existing_id;
        }
        let id = ObserverId(NEXT_OBSERVER_ID.fetch_add(1, Ordering::Relaxed));
        self.ptr_to_id.insert(ptr_key, id);
        self.by_id
            .insert(id, (ptr_key, RegisteredObserver::Strong(observer)));
        id
    }

    fn insert_weak(&mut self, observer: &Arc<dyn DeviceObserver>) -> ObserverId {
        let ptr_key = Arc::as_ptr(observer).cast::<()>() as usize;
        if let Some(&existing_id) = self.ptr_to_id.get(&ptr_key) {
            return existing_id;
        }
        let id = ObserverId(NEXT_OBSERVER_ID.fetch_add(1, Ordering::Relaxed));
        let weak = Arc::downgrade(observer);
        self.ptr_to_id.insert(ptr_key, id);
        self.by_id
            .insert(id, (ptr_key, RegisteredObserver::Weak(weak)));
        id
    }

    fn remove_by_arc(&mut self, observer: &Arc<dyn DeviceObserver>) -> bool {
        let ptr_key = Arc::as_ptr(observer).cast::<()>() as usize;
        if let Some(id) = self.ptr_to_id.remove(&ptr_key) {
            self.by_id.remove(&id);
            true
        } else {
            false
        }
    }

    fn remove_by_id(&mut self, id: ObserverId) -> bool {
        if let Some((ptr_key, _)) = self.by_id.remove(&id) {
            self.ptr_to_id.remove(&ptr_key);
            true
        } else {
            false
        }
    }

    fn snapshot_live(&mut self) -> Vec<Arc<dyn DeviceObserver>> {
        let mut live = Vec::with_capacity(self.by_id.len());
        let mut dead = Vec::new();
        for (&id, (ptr_key, entry)) in &self.by_id {
            if let Some(arc) = entry.upgrade() {
                live.push(arc);
            } else {
                dead.push((id, *ptr_key));
            }
        }
        for (id, ptr_key) in dead {
            self.by_id.remove(&id);
            self.ptr_to_id.remove(&ptr_key);
        }
        live
    }

    fn len(&self) -> usize {
        self.by_id.len()
    }

    fn clear(&mut self) {
        self.by_id.clear();
        self.ptr_to_id.clear();
    }
}

/// Tracks health, non-critical error history, `/sys/block/<dev>/{stat,inflight}` IO hang state,
/// and registered [`DeviceObserver`]s for a physical block device.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.storage.ObservedDevice`.
pub struct ObservedDevice {
    device_info: DeviceInfo,
    disk_infos: HashMap<String, SharedDiskInfo>,
    observers: Mutex<ObserverRegistry>,
    sys_block_dir: PathBuf,
    stat_file: PathBuf,
    in_flight_file: PathBuf,
    non_critical_errors: DashMap<DiskStatus, Arc<RwLock<Vec<i64>>>>,
    notify_error_threshold: usize,
    notify_error_expire_timeout_ms: i64,
    io_hang_state: Mutex<IoHangState>,
    worker_source: MetricsSource,
    clock: ClockFn,
}

impl fmt::Debug for ObservedDevice {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObservedDevice")
            .field("device_name", &self.device_info.name)
            .field("mount_points", &self.disk_infos.keys().collect::<Vec<_>>())
            .field("observer_count", &self.observer_count())
            .field("notify_error_threshold", &self.notify_error_threshold)
            .field(
                "notify_error_expire_timeout_ms",
                &self.notify_error_expire_timeout_ms,
            )
            .finish()
    }
}

impl fmt::Display for ObservedDevice {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mounts = self
            .disk_infos
            .values()
            .map(|d| d.read().to_string())
            .collect::<Vec<_>>()
            .join("\n");
        write!(
            f,
            "DeviceName: {}\tMount Infos: {}",
            self.device_info.name, mounts
        )
    }
}

impl ObservedDevice {
    /// Creates an [`ObservedDevice`] from `device_info`, shared `disk_infos`, `conf`, and `worker_source`.
    ///
    /// Any mount point belonging to `device_info` that is present in `shared_disks` reuses that
    /// [`SharedDiskInfo`]; otherwise a new `Arc<RwLock<DiskInfo>>` is created from `device_info`.
    pub fn new(
        device_info: DeviceInfo,
        shared_disks: &HashMap<String, SharedDiskInfo>,
        conf: &CelebornConf,
        worker_source: impl Into<MetricsSource>,
    ) -> Self {
        Self::with_clock(
            device_info,
            shared_disks,
            conf,
            worker_source,
            default_clock(),
        )
    }

    /// Creates an [`ObservedDevice`] with an explicit clock (for deterministic expiration tests).
    pub fn with_clock(
        device_info: DeviceInfo,
        shared_disks: &HashMap<String, SharedDiskInfo>,
        conf: &CelebornConf,
        worker_source: impl Into<MetricsSource>,
        clock: ClockFn,
    ) -> Self {
        let mut disk_infos = HashMap::new();
        for disk in &device_info.disk_infos {
            let shared = shared_disks
                .get(&disk.mount_point)
                .cloned()
                .unwrap_or_else(|| Arc::new(RwLock::new(disk.clone())));
            disk_infos.insert(disk.mount_point.clone(), shared);
        }
        // Also pick up any shared disks explicitly bound to this device name.
        for (mount, shared) in shared_disks {
            if shared.read().device_name.as_deref() == Some(device_info.name.as_str()) {
                disk_infos
                    .entry(mount.clone())
                    .or_insert_with(|| Arc::clone(shared));
            }
        }

        let sys_block_dir = PathBuf::from(
            conf.worker_disk_monitor_sys_block_dir()
                .unwrap_or_else(|_| "/sys/block".to_string()),
        );
        let stat_file = sys_block_dir.join(&device_info.name).join("stat");
        let in_flight_file = sys_block_dir.join(&device_info.name).join("inflight");
        let notify_error_threshold = conf
            .worker_disk_monitor_notify_error_threshold()
            .unwrap_or(64)
            .max(0) as usize;
        let notify_error_expire_timeout_ms = conf
            .worker_disk_monitor_notify_error_expire_timeout()
            .unwrap_or(600_000)
            .max(0);

        Self {
            device_info,
            disk_infos,
            observers: Mutex::new(ObserverRegistry::default()),
            sys_block_dir,
            stat_file,
            in_flight_file,
            non_critical_errors: DashMap::new(),
            notify_error_threshold,
            notify_error_expire_timeout_ms,
            io_hang_state: Mutex::new(IoHangState::default()),
            worker_source: worker_source.into(),
            clock,
        }
    }

    #[inline]
    pub fn device_info(&self) -> &DeviceInfo {
        &self.device_info
    }

    #[inline]
    pub fn disk_infos(&self) -> &HashMap<String, SharedDiskInfo> {
        &self.disk_infos
    }

    pub fn mount_points(&self) -> Vec<String> {
        self.disk_infos.keys().cloned().collect()
    }

    #[inline]
    pub fn sys_block_dir(&self) -> &Path {
        &self.sys_block_dir
    }

    #[inline]
    pub fn stat_file(&self) -> &Path {
        &self.stat_file
    }

    #[inline]
    pub fn in_flight_file(&self) -> &Path {
        &self.in_flight_file
    }

    #[inline]
    pub fn notify_error_threshold(&self) -> usize {
        self.notify_error_threshold
    }

    #[inline]
    pub fn notify_error_expire_timeout_ms(&self) -> i64 {
        self.notify_error_expire_timeout_ms
    }

    /// Registers an observer strongly (deduplicated by `Arc` address).
    pub fn add_observer(&self, observer: Arc<dyn DeviceObserver>) -> ObserverId {
        self.observers.lock().insert_strong(observer)
    }

    /// Registers an observer weakly (used for `LocalFlusher` to prevent `Arc` cycles with `DeviceMonitor`).
    pub fn add_weak_observer(&self, observer: &Arc<dyn DeviceObserver>) -> ObserverId {
        self.observers.lock().insert_weak(observer)
    }

    /// Unregisters an observer by `Arc` identity.
    pub fn remove_observer(&self, observer: &Arc<dyn DeviceObserver>) -> bool {
        self.observers.lock().remove_by_arc(observer)
    }

    /// Unregisters an observer by [`ObserverId`].
    pub fn remove_observer_by_id(&self, id: ObserverId) -> bool {
        self.observers.lock().remove_by_id(id)
    }

    /// Returns the number of currently registered observer entries.
    pub fn observer_count(&self) -> usize {
        self.observers.lock().len()
    }

    /// Clears all observers (used during monitor shutdown).
    pub fn clear_observers(&self) {
        self.observers.lock().clear();
    }

    /// Transitions `mount_points` to `disk_status` and notifies all registered observers of a
    /// critical device error. Snapshots observers before invoking callbacks so observers may
    /// safely unregister themselves during `notify_error`.
    pub fn notify_observers_on_error(&self, mount_points: &[String], disk_status: DiskStatus) {
        for mount_point in mount_points {
            if let Some(disk) = self.disk_infos.get(mount_point) {
                disk.write().set_status(disk_status);
            }
        }
        let snapshot = self.observers.lock().snapshot_live();
        for observer in snapshot {
            for mount_point in mount_points {
                observer.notify_error(mount_point, disk_status);
            }
        }
    }

    /// Records a timestamped non-critical error, registers the per-device error count gauge
    /// (`Device_<device>_<status>_Count`) if absent, transitions `mount_points` to `disk_status`,
    /// and notifies all observers.
    pub fn notify_observers_on_non_critical_error(
        &self,
        mount_points: &[String],
        disk_status: DiskStatus,
    ) {
        let now = (self.clock)();
        let list = self
            .non_critical_errors
            .entry(disk_status)
            .or_insert_with(|| {
                let timestamps = Arc::new(RwLock::new(Vec::new()));
                let gauge_name = format!(
                    "Device_{}_{}_Count",
                    self.device_info.name,
                    disk_status.to_metric()
                );
                let ts_ref = Arc::clone(&timestamps);
                self.worker_source
                    .as_abstract()
                    .add_gauge(gauge_name, move || ts_ref.read().len() as i64);
                timestamps
            })
            .clone();
        list.write().push(now);

        for mount_point in mount_points {
            if let Some(disk) = self.disk_infos.get(mount_point) {
                disk.write().set_status(disk_status);
            }
        }
        let snapshot = self.observers.lock().snapshot_live();
        for observer in snapshot {
            for mount_point in mount_points {
                observer.notify_non_critical_error(mount_point, disk_status);
            }
        }
    }

    /// Transitions `mount_point` to [`DiskStatus::Healthy`] and notifies all observers.
    pub fn notify_observers_on_healthy(&self, mount_point: &str) {
        if let Some(disk) = self.disk_infos.get(mount_point) {
            disk.write().set_status(DiskStatus::Healthy);
        }
        let snapshot = self.observers.lock().snapshot_live();
        for observer in snapshot {
            observer.notify_healthy(mount_point);
        }
    }

    /// Transitions `mount_point` to [`DiskStatus::HighDiskUsage`] and notifies all observers.
    pub fn notify_observers_on_high_disk_usage(&self, mount_point: &str) {
        if let Some(disk) = self.disk_infos.get(mount_point) {
            disk.write().set_status(DiskStatus::HighDiskUsage);
        }
        let snapshot = self.observers.lock().snapshot_live();
        for observer in snapshot {
            observer.notify_high_disk_usage(mount_point);
        }
    }

    /// Expires non-critical errors older than `notify_error_expire_timeout_ms` using the
    /// configured clock and returns the remaining non-critical error count across all statuses.
    pub fn purge_expired_non_critical_errors(&self) -> usize {
        self.purge_expired_non_critical_errors_at((self.clock)())
    }

    /// Expires non-critical errors older than `notify_error_expire_timeout_ms` relative to `now_ms`
    /// and returns the remaining non-critical error count.
    pub fn purge_expired_non_critical_errors_at(&self, now_ms: i64) -> usize {
        let expire_ms = self.notify_error_expire_timeout_ms;
        let mut total = 0usize;
        for entry in self.non_critical_errors.iter() {
            let mut list = entry.value().write();
            list.retain(|&ts| now_ms.saturating_sub(ts) <= expire_ms);
            total += list.len();
        }
        total
    }

    /// Returns the total number of currently tracked non-critical errors across all statuses.
    pub fn non_critical_error_count(&self) -> usize {
        self.non_critical_errors
            .iter()
            .map(|entry| entry.value().read().len())
            .sum()
    }

    /// Returns the number of currently tracked non-critical errors for a specific [`DiskStatus`].
    pub fn non_critical_error_count_for(&self, status: DiskStatus) -> usize {
        self.non_critical_errors
            .get(&status)
            .map(|entry| entry.value().read().len())
            .unwrap_or(0)
    }

    /// Checks `/sys/block/<device>/stat` and `/sys/block/<device>/inflight` to detect stalled I/O.
    ///
    /// Returns `true` only when direct evidence of an IO hang is observed (matching
    /// `ObservedDevice.ioHang`).
    pub fn io_hang(&self) -> bool {
        if !self.device_info.device_stat_available {
            return false;
        }

        let parse_result = (|| -> io::Result<(i64, i64, i64, i64)> {
            let stat_line = read_first_line(&self.stat_file)?;
            let inflight_line = read_first_line(&self.in_flight_file)?;
            let stats: Vec<&str> = stat_line.split_whitespace().collect();
            let inflight: Vec<&str> = inflight_line.split_whitespace().collect();
            if stats.len() < 5 || inflight.len() < 2 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "unexpected sysfs stat/inflight format for device {}",
                        self.device_info.name
                    ),
                ));
            }
            let read_complete = stats[0].parse::<i64>().map_err(|e| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("invalid read_complete: {e}"),
                )
            })?;
            let write_complete = stats[4].parse::<i64>().map_err(|e| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("invalid write_complete: {e}"),
                )
            })?;
            let read_inflight = inflight[0].parse::<i64>().map_err(|e| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("invalid read_inflight: {e}"),
                )
            })?;
            let write_inflight = inflight[1].parse::<i64>().map_err(|e| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("invalid write_inflight: {e}"),
                )
            })?;
            Ok((read_complete, write_complete, read_inflight, write_inflight))
        })();

        let (read_complete, write_complete, read_inflight, write_inflight) = match parse_result {
            Ok(vals) => vals,
            Err(e) => {
                warn!(
                    device = %self.device_info.name,
                    error = %e,
                    "Encounter exception when checking IO hang for device"
                );
                return false;
            }
        };

        let mut state = self.io_hang_state.lock();
        if state.last_read_complete == -1 {
            state.last_read_complete = read_complete;
            state.last_write_complete = write_complete;
            state.last_read_in_flight = read_inflight;
            state.last_write_in_flight = write_inflight;
            false
        } else {
            let is_read_hang = state.last_read_complete == read_complete
                && read_inflight >= state.last_read_in_flight
                && state.last_read_in_flight > 0;
            let is_write_hang = state.last_write_complete == write_complete
                && write_inflight >= state.last_write_in_flight
                && state.last_write_in_flight > 0;

            if is_read_hang || is_write_hang {
                info!(
                    device = %self.device_info.name,
                    current = ?(read_complete, write_complete, read_inflight, write_inflight),
                    previous = ?(
                        state.last_read_complete,
                        state.last_write_complete,
                        state.last_read_in_flight,
                        state.last_write_in_flight
                    ),
                    observer_cnt = self.observer_count(),
                    "Result of DeviceInfo.checkIoHang"
                );
                error!(
                    device = %self.device_info.name,
                    read_hang = is_read_hang,
                    write_hang = is_write_hang,
                    "IO Hang detected"
                );
            }

            state.last_read_complete = read_complete;
            state.last_write_complete = write_complete;
            state.last_read_in_flight = read_inflight;
            state.last_write_in_flight = write_inflight;

            is_read_hang || is_write_hang
        }
    }
}

fn read_first_line(path: &Path) -> io::Result<String> {
    let file = File::open(path)?;
    let mut reader = BufReader::new(file);
    let mut line = String::new();
    let n = reader.read_line(&mut line)?;
    if n == 0 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!("empty file {}", path.display()),
        ));
    }
    Ok(line)
}

// ============================================================================
// DeviceMonitor, EmptyDeviceMonitor & LocalDeviceMonitor
// ============================================================================

/// OS-reported disk capacity and usage snapshot in bytes.
///
/// Mirrors `DeviceMonitor.DiskUsageInfo`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DiskUsageInfo {
    pub total_space: i64,
    pub free_space: i64,
    pub used_space: i64,
    pub used_percent: i32,
}

/// Error returned by disk status probes, distinguishing critical filesystem failures
/// (equivalent to Java `FileSystemException`, triggering `CRITICAL_ERROR`) from transient I/O errors.
#[derive(Debug, thiserror::Error)]
pub enum DiskCheckError {
    #[error("critical filesystem error: {0}")]
    CriticalFsError(String),
    #[error("disk check I/O error: {0}")]
    Io(#[from] io::Error),
}

/// Pluggable disk health probe used by [`LocalDeviceMonitor`].
///
/// The default [`SystemDiskCheckProbe`] queries POSIX `df -kP` and performs `_SUCCESS_*`
/// read/write verification with the configured status check timeout.
pub trait DiskCheckProbe: Send + Sync {
    fn get_disk_usage(&self, mount_point: &str) -> Result<DiskUsageInfo, DiskCheckError>;

    fn check_high_disk_usage(
        &self,
        conf: &CelebornConf,
        disk_info: &DiskInfo,
    ) -> Result<bool, DiskCheckError>;

    fn check_read_write_error(&self, conf: &CelebornConf, data_dir: &Path) -> bool;
}

/// Default OS-backed [`DiskCheckProbe`].
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemDiskCheckProbe;

impl DiskCheckProbe for SystemDiskCheckProbe {
    fn get_disk_usage(&self, mount_point: &str) -> Result<DiskUsageInfo, DiskCheckError> {
        get_disk_usage_infos(mount_point)
    }

    fn check_high_disk_usage(
        &self,
        conf: &CelebornConf,
        disk_info: &DiskInfo,
    ) -> Result<bool, DiskCheckError> {
        high_disk_usage(conf, disk_info)
    }

    fn check_read_write_error(&self, conf: &CelebornConf, data_dir: &Path) -> bool {
        read_write_error(conf, data_dir)
    }
}

/// Queries OS total/free/used bytes and usage percentage for `mount_point`.
///
/// Mirrors `DeviceMonitor.getDiskUsageInfos`.
pub fn get_disk_usage_infos(mount_point: &str) -> Result<DiskUsageInfo, DiskCheckError> {
    let path = Path::new(mount_point);
    if !path.exists() {
        return Err(DiskCheckError::CriticalFsError(format!(
            "mount point '{mount_point}' does not exist"
        )));
    }
    let space = DiskUtils::get_disk_space(path).map_err(|e| {
        if !path.exists() {
            DiskCheckError::CriticalFsError(format!(
                "mount point '{mount_point}' became unavailable: {e}"
            ))
        } else {
            DiskCheckError::CriticalFsError(format!(
                "failed to query filesystem space for '{mount_point}': {e}"
            ))
        }
    })?;
    let total_space = space.total_bytes;
    let free_space = space.usable_bytes;
    let used_space = total_space.saturating_sub(free_space);
    let used_percent = if total_space > 0 {
        ((used_space as f64) * 100.0 / (total_space as f64)) as i32
    } else {
        0
    };
    Ok(DiskUsageInfo {
        total_space,
        free_space,
        used_space,
        used_percent,
    })
}

fn run_with_timeout<T, F>(timeout_ms: i64, timeout_msg: &str, default_val: T, f: F) -> T
where
    T: Send + 'static,
    F: FnOnce() -> T + Send + 'static,
{
    let timeout = Duration::from_millis(timeout_ms.max(1) as u64);
    let (tx, rx) = mpsc::sync_channel(1);
    let spawned = thread::Builder::new()
        .name("worker-device-checker".to_string())
        .spawn(move || {
            let res = f();
            let _ = tx.send(res);
        });
    if let Err(e) = spawned {
        warn!(error = %e, msg = timeout_msg, "Failed to spawn device check helper thread");
        return default_val;
    }
    match rx.recv_timeout(timeout) {
        Ok(v) => v,
        Err(mpsc::RecvTimeoutError::Timeout) => {
            warn!("{timeout_msg}");
            default_val
        }
        Err(mpsc::RecvTimeoutError::Disconnected) => default_val,
    }
}

/// Checks whether `disk_info` has exceeded its high disk usage threshold.
///
/// Mirrors `DeviceMonitor.highDiskUsage`.
pub fn high_disk_usage(conf: &CelebornConf, disk_info: &DiskInfo) -> Result<bool, DiskCheckError> {
    let mount_point = disk_info.mount_point.clone();
    let reserve_size = conf
        .worker_disk_reserve_size()
        .unwrap_or(5 * 1024 * 1024 * 1024);
    let reserve_ratio = conf.worker_disk_reserve_ratio().unwrap_or(None);
    let actual_usable_space = disk_info.actual_usable_space;
    let configured_usable_space = disk_info.configured_usable_space;
    let timeout_ms = conf
        .worker_disk_monitor_status_check_timeout()
        .unwrap_or(600_000);
    let timeout_msg = format!("Disk: {mount_point} Usage Check Timeout");

    run_with_timeout(timeout_ms, &timeout_msg, Ok(false), move || {
        let usage = get_disk_usage_infos(&mount_point)?;
        let actual_reserve_size = DiskUtils::get_actual_reserve_size_for_total(
            usage.total_space,
            reserve_size,
            reserve_ratio,
        );
        let is_high = usage.free_space < actual_reserve_size || actual_usable_space <= 0;
        if is_high {
            warn!(
                mount_point = %mount_point,
                os_total = %Utils::bytes_to_string(usage.total_space),
                os_free = %Utils::bytes_to_string(usage.free_space),
                os_used_percent = usage.used_percent,
                celeborn_total = %Utils::bytes_to_string(configured_usable_space),
                celeborn_free = %Utils::bytes_to_string(actual_usable_space),
                "Disk usage is above threshold"
            );
        }
        Ok(is_high)
    })
}

/// Verifies read/write health of `data_dir` by creating, writing, reading, and deleting
/// a `_SUCCESS_*` probe file within `worker_disk_monitor_status_check_timeout`.
///
/// Returns `true` if a read/write error occurred, `false` if healthy or timed out.
/// Mirrors `DeviceMonitor.readWriteError`.
pub fn read_write_error(conf: &CelebornConf, data_dir: &Path) -> bool {
    let dir = data_dir.to_path_buf();
    let timeout_ms = conf
        .worker_disk_monitor_status_check_timeout()
        .unwrap_or(600_000);
    let timeout_msg = format!("Disk: {} Read_Write Check Timeout", dir.display());

    run_with_timeout(timeout_ms, &timeout_msg, false, move || {
        let probe = (|| -> io::Result<()> {
            if !dir.exists() {
                std::fs::create_dir_all(&dir)?;
            }
            let seq = NEXT_PROBE_FILE_ID.fetch_add(1, Ordering::Relaxed);
            let file_path = dir.join(format!("_SUCCESS_{}_{}", system_now_ms(), seq));
            {
                let mut f = File::options()
                    .write(true)
                    .create_new(true)
                    .open(&file_path)?;
                f.write_all(b"test")?;
                f.flush()?;
            }
            let line = read_first_line(&file_path)?;
            if line.trim_end() != "test" {
                let _ = std::fs::remove_file(&file_path);
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unexpected probe content '{line}'"),
                ));
            }
            std::fs::remove_file(&file_path)?;
            Ok(())
        })();

        match probe {
            Ok(()) => false,
            Err(e) => {
                error!(dir = %dir.display(), error = %e, "Disk dir cannot read or write");
                true
            }
        }
    })
}

/// Device health monitor interface for tracking local disks, file writers, and local flushers.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.storage.DeviceMonitor`.
pub trait DeviceMonitor: Send + Sync {
    /// Starts periodic background device health checking.
    fn start_check(&self) {}

    /// Registers a partition writer observer for the device owning `file_path`.
    fn register_file_writer(
        &self,
        _writer: Arc<dyn DeviceObserver>,
        _file_path: &str,
    ) -> Option<ObserverId> {
        None
    }

    /// Unregisters a partition writer observer associated with `file_path`.
    fn unregister_file_writer(&self, _writer: &Arc<dyn DeviceObserver>, _file_path: &str) {}

    /// Unregisters a partition writer observer by [`ObserverId`] for `file_path`.
    fn unregister_file_writer_by_id(&self, _file_path: &str, _id: ObserverId) {}

    /// Registers a [`LocalFlusher`] as an observer of its mount point's device.
    fn register_flusher(&self, _flusher: Arc<LocalFlusher>) -> Option<ObserverId> {
        None
    }

    /// Unregisters a [`LocalFlusher`] from its mount point's device.
    fn unregister_flusher(&self, _flusher: &Arc<LocalFlusher>) {}

    /// Unregisters an observer on `mount_point` by [`ObserverId`].
    fn unregister_observer_on_mount(&self, _mount_point: &str, _id: ObserverId) {}

    /// Reports a non-critical I/O error observed on `mount_point`.
    fn report_non_critical_error(
        &self,
        _mount_point: &str,
        _err: &io::Error,
        _disk_status: DiskStatus,
    ) {
    }

    /// Stops periodic checking and releases monitor resources.
    fn close(&self) {}
}

/// No-op [`DeviceMonitor`] used when `celeborn.worker.monitor.disk.enabled = false`.
///
/// Mirrors `EmptyDeviceMonitor`.
#[derive(Debug, Default, Clone, Copy)]
pub struct EmptyDeviceMonitor;

impl DeviceMonitor for EmptyDeviceMonitor {}

/// Returns a no-op [`EmptyDeviceMonitor`].
pub fn empty_device_monitor() -> Arc<dyn DeviceMonitor> {
    Arc::new(EmptyDeviceMonitor)
}

/// Factory creating either a [`LocalDeviceMonitor`] or [`EmptyDeviceMonitor`] based on
/// `celeborn.worker.monitor.disk.enabled`.
///
/// Mirrors `DeviceMonitor.createDeviceMonitor`.
pub fn create_device_monitor(
    conf: &CelebornConf,
    observer: Arc<dyn DeviceObserver>,
    device_infos: HashMap<String, DeviceInfo>,
    disk_infos: HashMap<String, SharedDiskInfo>,
    worker_source: impl Into<MetricsSource>,
) -> Arc<dyn DeviceMonitor> {
    let enabled = conf.worker_disk_monitor_enabled().unwrap_or(true);
    if enabled {
        let monitor = LocalDeviceMonitor::new(
            conf.clone(),
            observer,
            device_infos,
            disk_infos,
            worker_source,
        );
        info!("Device monitor init success");
        Arc::new(monitor)
    } else {
        Arc::new(EmptyDeviceMonitor)
    }
}

struct LocalDeviceMonitorInner {
    conf: CelebornConf,
    observed_devices: HashMap<String, Arc<ObservedDevice>>,
    disk_infos: HashMap<String, SharedDiskInfo>,
    mount_to_device: HashMap<String, String>,
    disk_check_interval_ms: u64,
    check_io_hang: bool,
    check_read_write: bool,
    check_disk_usage: bool,
    probe: Arc<dyn DiskCheckProbe>,
    stop_mu: Mutex<bool>,
    stop_cv: Condvar,
    closed: AtomicBool,
}

impl LocalDeviceMonitorInner {
    fn check_once(&self) {
        debug!("Device check start");
        for device in self.observed_devices.values() {
            let mount_points = device.mount_points();
            let non_critical_error_sum = device.purge_expired_non_critical_errors();

            if non_critical_error_sum > device.notify_error_threshold() {
                error!(
                    device = %device.device_info().name,
                    non_critical_error_sum,
                    expire_window = %Utils::ms_duration_to_string(device.notify_error_expire_timeout_ms()),
                    threshold = device.notify_error_threshold(),
                    "Device accumulated non-critical errors exceeding threshold; notifying CRITICAL_ERROR"
                );
                device.notify_observers_on_error(&mount_points, DiskStatus::CriticalError);
                continue;
            }

            if self.check_io_hang && device.io_hang() {
                error!(
                    device = %device.device_info().name,
                    "Encounter device io hang error, notify observers"
                );
                device.notify_observers_on_non_critical_error(&mount_points, DiskStatus::IoHang);
                continue;
            }

            for (mount_point, shared_disk) in device.disk_infos() {
                let disk_snapshot = shared_disk.read().clone();
                if self.check_disk_usage {
                    match self.probe.check_high_disk_usage(&self.conf, &disk_snapshot) {
                        Ok(true) => {
                            error!(
                                mount_point = %mount_point,
                                "high_disk_usage error, notify observers"
                            );
                            device.notify_observers_on_high_disk_usage(mount_point);
                            continue;
                        }
                        Ok(false) => {}
                        Err(DiskCheckError::CriticalFsError(msg)) => {
                            error!(
                                mount_point = %mount_point,
                                error = %msg,
                                "critical error, notify observers"
                            );
                            device.notify_observers_on_error(
                                std::slice::from_ref(mount_point),
                                DiskStatus::CriticalError,
                            );
                            continue;
                        }
                        Err(DiskCheckError::Io(e)) => {
                            error!(
                                mount_point = %mount_point,
                                error = %e,
                                "disk usage check failed"
                            );
                            continue;
                        }
                    }
                }

                if self.check_read_write {
                    if let Some(first_dir) = disk_snapshot.dirs.first() {
                        if self.probe.check_read_write_error(&self.conf, first_dir) {
                            error!(
                                mount_point = %mount_point,
                                dir = %first_dir.display(),
                                "read-write error, notify observers"
                            );
                            device.notify_observers_on_non_critical_error(
                                std::slice::from_ref(mount_point),
                                DiskStatus::ReadOrWriteFailure,
                            );
                            continue;
                        }
                    }
                }

                if (non_critical_error_sum as f64) <= (device.notify_error_threshold() as f64) * 0.5
                {
                    device.notify_observers_on_healthy(mount_point);
                }
            }
        }
    }

    fn resolve_observed_device_by_mount(&self, mount_point: &str) -> Option<&Arc<ObservedDevice>> {
        let dev_name = self.mount_to_device.get(mount_point)?;
        self.observed_devices.get(dev_name)
    }

    fn resolve_observed_device_by_path(&self, file_path: &str) -> Option<&Arc<ObservedDevice>> {
        let mount_point =
            DeviceInfo::get_mount_point(file_path, self.disk_infos.keys().map(String::as_str));
        if mount_point.is_empty() {
            return None;
        }
        self.resolve_observed_device_by_mount(&mount_point)
    }
}

/// Periodic local disk health monitor tracking IO hangs, high disk usage, read/write failures,
/// non-critical error accumulation, and OS/Celeborn capacity Prometheus gauges.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.storage.LocalDeviceMonitor`.
pub struct LocalDeviceMonitor {
    inner: Arc<LocalDeviceMonitorInner>,
    checker_thread: Mutex<Option<JoinHandle<()>>>,
}

impl fmt::Debug for LocalDeviceMonitor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalDeviceMonitor")
            .field("devices", &self.inner.observed_devices.len())
            .field("disks", &self.inner.disk_infos.len())
            .field("check_interval_ms", &self.inner.disk_check_interval_ms)
            .field("check_io_hang", &self.inner.check_io_hang)
            .field("check_read_write", &self.inner.check_read_write)
            .field("check_disk_usage", &self.inner.check_disk_usage)
            .field("closed", &self.is_closed())
            .finish()
    }
}

impl LocalDeviceMonitor {
    /// Creates and initializes a [`LocalDeviceMonitor`] with the system disk probe and wall clock.
    pub fn new(
        conf: CelebornConf,
        observer: Arc<dyn DeviceObserver>,
        device_infos: HashMap<String, DeviceInfo>,
        disk_infos: HashMap<String, SharedDiskInfo>,
        worker_source: impl Into<MetricsSource>,
    ) -> Self {
        Self::with_probe_and_clock(
            conf,
            observer,
            device_infos,
            disk_infos,
            worker_source,
            Arc::new(SystemDiskCheckProbe),
            default_clock(),
        )
    }

    /// Creates and initializes a [`LocalDeviceMonitor`] with custom [`DiskCheckProbe`] and [`ClockFn`].
    pub fn with_probe_and_clock(
        conf: CelebornConf,
        observer: Arc<dyn DeviceObserver>,
        device_infos: HashMap<String, DeviceInfo>,
        disk_infos: HashMap<String, SharedDiskInfo>,
        worker_source: impl Into<MetricsSource>,
        probe: Arc<dyn DiskCheckProbe>,
        clock: ClockFn,
    ) -> Self {
        let worker_source: MetricsSource = worker_source.into();
        let disk_check_interval_ms = conf
            .worker_disk_monitor_check_interval()
            .unwrap_or(60_000)
            .max(1) as u64;
        let check_list = conf
            .worker_disk_monitor_check_list()
            .unwrap_or_else(|_| vec!["readwrite".to_string(), "diskusage".to_string()]);
        let check_io_hang = check_list.iter().any(|c| c.eq_ignore_ascii_case("iohang"));
        let check_read_write = check_list
            .iter()
            .any(|c| c.eq_ignore_ascii_case("readwrite"));
        let check_disk_usage = check_list
            .iter()
            .any(|c| c.eq_ignore_ascii_case("diskusage"));

        let mut observed_devices = HashMap::with_capacity(device_infos.len());
        let mut mount_to_device = HashMap::new();

        for (device_name, device_info) in device_infos {
            if !device_info.device_stat_available {
                warn!(
                    device = %device_name,
                    "Device monitor may not work properly because device stat is not available"
                );
            }
            let observed = Arc::new(ObservedDevice::with_clock(
                device_info,
                &disk_infos,
                &conf,
                worker_source.clone(),
                Arc::clone(&clock),
            ));
            observed.add_observer(Arc::clone(&observer));
            for mount in observed.disk_infos().keys() {
                mount_to_device.insert(mount.clone(), observed.device_info().name.clone());
            }
            observed_devices.insert(observed.device_info().name.clone(), observed);
        }

        // Register per-device capacity gauges matching LocalDeviceMonitor.init().
        for (device_name, observed) in &observed_devices {
            let disks: Vec<SharedDiskInfo> = observed.disk_infos().values().cloned().collect();
            if disks.is_empty() {
                continue;
            }
            let first_mount = disks[0].read().mount_point.clone();
            let mut device_label = Labels::new();
            device_label.insert("device".to_string(), device_name.clone());

            let probe_total = Arc::clone(&probe);
            let mount_total = first_mount.clone();
            worker_source.as_abstract().add_gauge_with_labels(
                WorkerSource::DEVICE_OS_TOTAL_CAPACITY,
                device_label.clone(),
                move || match probe_total.get_disk_usage(&mount_total) {
                    Ok(usage) => usage.total_space,
                    Err(e) => {
                        error!(
                            mount_point = %mount_total,
                            error = %e,
                            "Device monitor get OS total capacity failed"
                        );
                        0_i64
                    }
                },
            );

            let probe_free = Arc::clone(&probe);
            let mount_free = first_mount;
            worker_source.as_abstract().add_gauge_with_labels(
                WorkerSource::DEVICE_OS_FREE_CAPACITY,
                device_label.clone(),
                move || match probe_free.get_disk_usage(&mount_free) {
                    Ok(usage) => usage.free_space,
                    Err(e) => {
                        error!(
                            mount_point = %mount_free,
                            error = %e,
                            "Device monitor get OS free capacity failed"
                        );
                        0_i64
                    }
                },
            );

            let disks_total = disks.clone();
            worker_source.as_abstract().add_gauge_with_labels(
                WorkerSource::DEVICE_CELEBORN_TOTAL_CAPACITY,
                device_label.clone(),
                move || {
                    disks_total
                        .iter()
                        .map(|d| d.read().total_space)
                        .sum::<i64>()
                },
            );

            worker_source.as_abstract().add_gauge_with_labels(
                WorkerSource::DEVICE_CELEBORN_FREE_CAPACITY,
                device_label,
                move || {
                    disks
                        .iter()
                        .map(|d| d.read().actual_usable_space)
                        .sum::<i64>()
                },
            );
        }

        let inner = Arc::new(LocalDeviceMonitorInner {
            conf,
            observed_devices,
            disk_infos,
            mount_to_device,
            disk_check_interval_ms,
            check_io_hang,
            check_read_write,
            check_disk_usage,
            probe,
            stop_mu: Mutex::new(false),
            stop_cv: Condvar::new(),
            closed: AtomicBool::new(false),
        });

        Self {
            inner,
            checker_thread: Mutex::new(None),
        }
    }

    /// Executes a single synchronous health-check pass across all observed devices.
    pub fn check_once(&self) {
        self.inner.check_once();
    }

    /// Returns the [`ObservedDevice`] tracked for `device_name`, if any.
    pub fn observed_device(&self, device_name: &str) -> Option<Arc<ObservedDevice>> {
        self.inner.observed_devices.get(device_name).cloned()
    }

    /// Returns all observed devices keyed by block device name.
    pub fn observed_devices(&self) -> &HashMap<String, Arc<ObservedDevice>> {
        &self.inner.observed_devices
    }

    /// Returns all monitored mount points and their shared [`DiskInfo`] handles.
    pub fn disk_infos(&self) -> &HashMap<String, SharedDiskInfo> {
        &self.inner.disk_infos
    }

    /// Returns whether the background checker thread is currently started and not closed.
    pub fn is_running(&self) -> bool {
        !self.is_closed() && self.checker_thread.lock().is_some()
    }

    /// Returns whether [`DeviceMonitor::close`] has been invoked.
    pub fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::Acquire)
    }
}

impl DeviceMonitor for LocalDeviceMonitor {
    fn start_check(&self) {
        if self.inner.closed.load(Ordering::Acquire) {
            return;
        }
        let mut slot = self.checker_thread.lock();
        if slot.is_some() {
            return;
        }
        let inner = Arc::clone(&self.inner);
        let interval = Duration::from_millis(inner.disk_check_interval_ms);
        match thread::Builder::new()
            .name("worker-disk-checker".to_string())
            .spawn(move || loop {
                if inner.closed.load(Ordering::Acquire) {
                    break;
                }
                if catch_unwind(AssertUnwindSafe(|| {
                    inner.check_once();
                }))
                .is_err()
                {
                    error!("Device check panicked");
                }
                let mut stopped = inner.stop_mu.lock();
                if *stopped || inner.closed.load(Ordering::Acquire) {
                    break;
                }
                inner.stop_cv.wait_for(&mut stopped, interval);
                if *stopped || inner.closed.load(Ordering::Acquire) {
                    break;
                }
            }) {
            Ok(handle) => {
                *slot = Some(handle);
            }
            Err(e) => {
                error!(error = %e, "Failed to spawn worker-disk-checker thread");
            }
        }
    }

    fn register_file_writer(
        &self,
        writer: Arc<dyn DeviceObserver>,
        file_path: &str,
    ) -> Option<ObserverId> {
        let device = self.inner.resolve_observed_device_by_path(file_path)?;
        Some(device.add_observer(writer))
    }

    fn unregister_file_writer(&self, writer: &Arc<dyn DeviceObserver>, file_path: &str) {
        if let Some(device) = self.inner.resolve_observed_device_by_path(file_path) {
            device.remove_observer(writer);
        }
    }

    fn unregister_file_writer_by_id(&self, file_path: &str, id: ObserverId) {
        if let Some(device) = self.inner.resolve_observed_device_by_path(file_path) {
            device.remove_observer_by_id(id);
        }
    }

    fn register_flusher(&self, flusher: Arc<LocalFlusher>) -> Option<ObserverId> {
        let device = self
            .inner
            .resolve_observed_device_by_mount(flusher.mount_point())?;
        let observer: Arc<dyn DeviceObserver> = flusher;
        Some(device.add_weak_observer(&observer))
    }

    fn unregister_flusher(&self, flusher: &Arc<LocalFlusher>) {
        if let Some(device) = self
            .inner
            .resolve_observed_device_by_mount(flusher.mount_point())
        {
            let observer: Arc<dyn DeviceObserver> = Arc::clone(flusher) as Arc<dyn DeviceObserver>;
            device.remove_observer(&observer);
        }
    }

    fn unregister_observer_on_mount(&self, mount_point: &str, id: ObserverId) {
        if let Some(device) = self.inner.resolve_observed_device_by_mount(mount_point) {
            device.remove_observer_by_id(id);
        }
    }

    fn report_non_critical_error(
        &self,
        mount_point: &str,
        err: &io::Error,
        disk_status: DiskStatus,
    ) {
        error!(
            mount_point = %mount_point,
            disk_status = %disk_status,
            error = %err,
            "Receive non-critical exception"
        );
        if let Some(device) = self.inner.resolve_observed_device_by_mount(mount_point) {
            device.notify_observers_on_non_critical_error(&[mount_point.to_string()], disk_status);
        } else {
            warn!(
                mount_point = %mount_point,
                "Reported non-critical error for unknown mount point"
            );
        }
    }

    fn close(&self) {
        if self.inner.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        {
            let mut stopped = self.inner.stop_mu.lock();
            *stopped = true;
            self.inner.stop_cv.notify_all();
        }
        let handle = self.checker_thread.lock().take();
        if let Some(handle) = handle {
            if handle.thread().id() != thread::current().id() {
                let _ = handle.join();
            }
        }
        for device in self.inner.observed_devices.values() {
            device.clear_observers();
        }
    }
}

impl Drop for LocalDeviceMonitor {
    fn drop(&mut self) {
        self.close();
    }
}

// ============================================================================
// FlushNotifier
// ============================================================================

/// Coordinates pending async flush tasks and propagates the first flush I/O failure.
///
/// Once an exception is recorded on `FlushNotifier`, subsequent flush tasks sharing this
/// notifier are skipped and [`FlushNotifier::check_exception`] fails with that error.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.storage.FlushNotifier`.
pub struct FlushNotifier {
    num_pending_flushes: AtomicI32,
    has_exception: AtomicBool,
    exception: Mutex<Option<Arc<io::Error>>>,
    drain_mu: Mutex<()>,
    drain_cv: Condvar,
}

impl fmt::Debug for FlushNotifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlushNotifier")
            .field("num_pending_flushes", &self.num_pending_flushes())
            .field("has_exception", &self.has_exception())
            .finish()
    }
}

impl Default for FlushNotifier {
    fn default() -> Self {
        Self::new()
    }
}

impl FlushNotifier {
    pub fn new() -> Self {
        Self {
            num_pending_flushes: AtomicI32::new(0),
            has_exception: AtomicBool::new(false),
            exception: Mutex::new(None),
            drain_mu: Mutex::new(()),
            drain_cv: Condvar::new(),
        }
    }

    /// Returns the number of currently queued/in-flight flush tasks.
    #[inline]
    pub fn num_pending_flushes(&self) -> i32 {
        self.num_pending_flushes.load(Ordering::Acquire)
    }

    /// Increments the pending flush count and returns the updated value.
    #[inline]
    pub fn inc_pending_flushes(&self) -> i32 {
        self.num_pending_flushes.fetch_add(1, Ordering::AcqRel) + 1
    }

    /// Decrements the pending flush count, waking any waiters once all flushes drain,
    /// and returns the updated value.
    #[inline]
    pub fn dec_pending_flushes(&self) -> i32 {
        let prev = self.num_pending_flushes.fetch_sub(1, Ordering::AcqRel);
        let remaining = prev - 1;
        if remaining <= 0 {
            let _guard = self.drain_mu.lock();
            self.drain_cv.notify_all();
        }
        remaining
    }

    /// Records an I/O error on this notifier.
    pub fn set_exception(&self, err: io::Error) {
        self.set_exception_arc(Arc::new(err));
    }

    /// Records a shared [`io::Error`] on this notifier and wakes any blocked waiters.
    pub fn set_exception_arc(&self, err: Arc<io::Error>) {
        *self.exception.lock() = Some(err);
        self.has_exception.store(true, Ordering::Release);
        let _guard = self.drain_mu.lock();
        self.drain_cv.notify_all();
    }

    /// Lock-free check for whether an error has been recorded.
    #[inline]
    pub fn has_exception(&self) -> bool {
        self.has_exception.load(Ordering::Acquire)
    }

    /// Returns the recorded [`io::Error`], if any.
    pub fn exception(&self) -> Option<Arc<io::Error>> {
        self.exception.lock().clone()
    }

    /// Returns `Err` if an exception was recorded, otherwise `Ok(())`.
    pub fn check_exception(&self) -> io::Result<()> {
        if !self.has_exception() {
            return Ok(());
        }
        if let Some(err) = self.exception.lock().as_ref() {
            return Err(clone_io_error(err));
        }
        Ok(())
    }

    /// Blocks up to `timeout` until `num_pending_flushes() <= 0`.
    /// Returns `true` if all flushes finished before the deadline.
    pub fn wait_all_flushes_done(&self, timeout: Duration) -> bool {
        if self.num_pending_flushes() <= 0 {
            return true;
        }
        let deadline = Instant::now() + timeout;
        let mut guard = self.drain_mu.lock();
        while self.num_pending_flushes() > 0 {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            self.drain_cv.wait_until(&mut guard, deadline);
        }
        true
    }

    /// Waits up to `timeout` until either `num_pending_flushes() <= 0` or an exception is
    /// recorded on this notifier. Fails fast with `Err` as soon as an exception is recorded
    /// (woken immediately by [`set_exception`](Self::set_exception) /
    /// [`set_exception_arc`](Self::set_exception_arc)), returning `Ok(true)` if all flushes
    /// finished before the deadline or `Ok(false)` if the deadline expired with no exception.
    pub fn wait_and_check(&self, timeout: Duration) -> io::Result<bool> {
        self.check_exception()?;
        if self.num_pending_flushes() <= 0 {
            return Ok(true);
        }
        let deadline = Instant::now() + timeout;
        let mut guard = self.drain_mu.lock();
        while self.num_pending_flushes() > 0 {
            self.check_exception()?;
            let now = Instant::now();
            if now >= deadline {
                return Ok(false);
            }
            self.drain_cv.wait_until(&mut guard, deadline);
        }
        self.check_exception()?;
        Ok(true)
    }
}

// ============================================================================
// FlushBuffer
// ============================================================================

/// Zero-copy composite buffer accumulated by writers and flushed asynchronously by [`Flusher`].
///
/// Replaces Netty `CompositeByteBuf` in the Rust storage engine, enabling vectored writes
/// (`write_vectored`) without copying components for local disk flushes and zero-copy fast paths
/// for single-component remote flushes.
#[derive(Debug, Default, Clone)]
pub struct FlushBuffer {
    components: Vec<Bytes>,
    readable_bytes: usize,
    max_components: usize,
}

impl FlushBuffer {
    /// Creates an empty [`FlushBuffer`] configured with `max_components`.
    pub fn new(max_components: usize) -> Self {
        let cap = max_components.min(1024);
        Self {
            components: Vec::with_capacity(cap),
            readable_bytes: 0,
            max_components,
        }
    }

    /// Appends a non-empty [`Bytes`] chunk without copying its payload.
    pub fn add_component(&mut self, buf: Bytes) {
        if !buf.is_empty() {
            self.readable_bytes = self.readable_bytes.saturating_add(buf.len());
            self.components.push(buf);
        }
    }

    /// Total readable bytes across all components.
    #[inline]
    pub fn readable_bytes(&self) -> usize {
        self.readable_bytes
    }

    /// Returns `true` if there are no readable bytes.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.readable_bytes == 0
    }

    /// Number of buffered [`Bytes`] components.
    #[inline]
    pub fn num_components(&self) -> usize {
        self.components.len()
    }

    /// Configured maximum component hint.
    #[inline]
    pub fn max_components(&self) -> usize {
        self.max_components
    }

    /// Returns the component slices in append order.
    #[inline]
    pub fn components(&self) -> &[Bytes] {
        &self.components
    }

    /// Consumes this [`FlushBuffer`] and returns its underlying [`Bytes`] components without cloning.
    #[inline]
    pub fn into_components(self) -> Vec<Bytes> {
        self.components
    }

    /// Releases all component references while retaining the outer `Vec` capacity for buffer pooling.
    #[inline]
    pub fn clear(&mut self) {
        self.components.clear();
        self.readable_bytes = 0;
    }

    /// Returns all buffered bytes as a single contiguous [`Bytes`] (zero-copy when 0 or 1 component).
    pub fn to_contiguous_bytes(&self) -> Bytes {
        match self.components.len() {
            0 => Bytes::new(),
            1 => self.components[0].clone(),
            _ => {
                let mut out = BytesMut::with_capacity(self.readable_bytes);
                for c in &self.components {
                    out.extend_from_slice(c);
                }
                out.freeze()
            }
        }
    }

    /// Copies all buffered bytes into a reusable `scratch` vector (or borrows zero-copy when 1 component).
    pub fn copy_to_slice<'a>(&'a self, scratch: &'a mut Vec<u8>) -> &'a [u8] {
        match self.components.len() {
            0 => &[],
            1 => self.components[0].as_ref(),
            _ => {
                scratch.clear();
                if scratch.capacity() < self.readable_bytes {
                    scratch.reserve(self.readable_bytes - scratch.len());
                }
                for c in &self.components {
                    scratch.extend_from_slice(c);
                }
                scratch.as_slice()
            }
        }
    }

    /// Copies all buffered bytes into a [`Bytes`], reusing `scratch` when `reuse_copy_buffer` is active.
    pub fn to_bytes_with_scratch(&self, scratch: &mut Vec<u8>) -> Bytes {
        match self.components.len() {
            0 => Bytes::new(),
            1 => self.components[0].clone(),
            _ => {
                let slice = self.copy_to_slice(scratch);
                Bytes::copy_from_slice(slice)
            }
        }
    }
}

impl From<Bytes> for FlushBuffer {
    fn from(buf: Bytes) -> Self {
        let mut fb = Self::new(1);
        fb.add_component(buf);
        fb
    }
}

impl From<Vec<u8>> for FlushBuffer {
    fn from(vec: Vec<u8>) -> Self {
        Self::from(Bytes::from(vec))
    }
}

impl From<Vec<Bytes>> for FlushBuffer {
    fn from(chunks: Vec<Bytes>) -> Self {
        let mut fb = Self::new(chunks.len());
        for chunk in chunks {
            fb.add_component(chunk);
        }
        fb
    }
}

// ============================================================================
// FlushTask Trait & Implementations
// ============================================================================

/// Unit of asynchronous flush work submitted to a [`Flusher`].
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.storage.FlushTask`.
pub trait FlushTask: Send {
    /// Returns a reference to the flush payload buffer.
    fn buffer(&self) -> &FlushBuffer;

    /// Takes ownership of the buffer so the [`Flusher`] can release disk buffer memory and
    /// optionally recycle it into the buffer pool.
    fn take_buffer(&mut self) -> FlushBuffer;

    /// Returns the shared [`FlushNotifier`] for this writer.
    fn notifier(&self) -> &Arc<FlushNotifier>;

    /// Whether the [`Flusher`] should return the cleared buffer container to its pool.
    fn keep_buffer(&self) -> bool;

    /// Executes the underlying local/DFS/S3/OSS/MapPartition flush.
    fn flush(&mut self, copy_bytes: &mut Vec<u8>) -> io::Result<()>;
}

fn write_all_vectored(mut file: &File, components: &[Bytes]) -> io::Result<()> {
    if components.len() == 1 {
        if !components[0].is_empty() {
            file.write_all(&components[0])?;
        }
        return Ok(());
    }

    const STACK_IOV: usize = 64;
    let mut comp_idx = 0usize;
    let mut comp_offset = 0usize;
    let mut stack_slices: [IoSlice<'_>; STACK_IOV] = [IoSlice::new(&[]); STACK_IOV];

    while comp_idx < components.len() {
        let mut count = 0usize;
        let mut scan = comp_idx;
        while scan < components.len() && count < STACK_IOV {
            let start = if scan == comp_idx { comp_offset } else { 0 };
            if start < components[scan].len() {
                stack_slices[count] = IoSlice::new(&components[scan][start..]);
                count += 1;
            }
            scan += 1;
        }
        if count == 0 {
            break;
        }
        let written = match if count == 1 {
            file.write(stack_slices[0].as_ref())
        } else {
            file.write_vectored(&stack_slices[..count])
        } {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "failed to write whole buffer via write_vectored",
                ));
            }
            Ok(n) => n,
            Err(ref e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        let mut remaining = written;
        while comp_idx < components.len() && remaining > 0 {
            let avail = components[comp_idx].len().saturating_sub(comp_offset);
            if remaining < avail {
                comp_offset += remaining;
                remaining = 0;
            } else {
                remaining -= avail;
                comp_idx += 1;
                comp_offset = 0;
            }
        }
    }
    Ok(())
}

fn write_components_to_file(
    mut file: &File,
    components: &[Bytes],
    gather_api_enabled: bool,
) -> io::Result<()> {
    if gather_api_enabled {
        write_all_vectored(file, components)
    } else {
        for comp in components {
            if !comp.is_empty() {
                file.write_all(comp)?;
            }
        }
        Ok(())
    }
}

fn shared_remote_runtime() -> io::Result<&'static tokio::runtime::Runtime> {
    static REMOTE_RUNTIME: OnceLock<Result<tokio::runtime::Runtime, String>> = OnceLock::new();
    match REMOTE_RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("celeborn-remote-io")
            .enable_all()
            .build()
            .map_err(|e| e.to_string())
    }) {
        Ok(rt) => Ok(rt),
        Err(msg) => Err(io::Error::other(format!(
            "failed to initialize persistent remote I/O Tokio runtime: {msg}"
        ))),
    }
}

/// Resolves a persistent multi-thread Tokio runtime handle for remote storage I/O (`HdfsClient`,
/// `S3Client`, `OssClient`).
///
/// Prefers an explicit `MultiThread` caller handle, then the ambient `MultiThread` runtime if
/// present, and otherwise falls back to a process-wide persistent multi-thread runtime so
/// background I/O tasks (hyper HTTP connection pool drivers, `hdfs-native` RPC tasks) survive
/// across calls without creating/dropping ephemeral runtimes or deadlocking `CurrentThread`
/// runtimes.
pub(crate) fn resolve_remote_runtime_handle(
    handle: Option<&tokio::runtime::Handle>,
) -> io::Result<tokio::runtime::Handle> {
    if let Some(h) =
        handle.filter(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread)
    {
        return Ok(h.clone());
    }
    if let Ok(h) = tokio::runtime::Handle::try_current() {
        if h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread {
            return Ok(h);
        }
    }
    Ok(shared_remote_runtime()?.handle().clone())
}

/// Executes an async remote storage operation from synchronous flusher, writer, or storage
/// manager code without panicking, deadlocking, or tearing down background I/O tasks regardless
/// of whether the caller runs on a plain OS thread, a multi-thread Tokio runtime, or a
/// current-thread Tokio runtime.
pub(crate) fn block_on_remote<F, T>(
    handle: Option<&tokio::runtime::Handle>,
    fut: F,
) -> io::Result<T>
where
    F: std::future::Future<Output = io::Result<T>> + Send,
    T: Send,
{
    let target_handle = resolve_remote_runtime_handle(handle)?;
    let execute = move || target_handle.block_on(fut);

    if tokio::runtime::Handle::try_current().is_ok() {
        return thread::scope(|scope| {
            scope
                .spawn(execute)
                .join()
                .map_err(|_| io::Error::other("remote storage async bridge thread panicked"))?
        });
    }

    execute()
}

/// Local filesystem flush task supporting gather I/O (`write_vectored`) and sequential writes.
///
/// Mirrors `LocalFlushTask`.
pub struct LocalFlushTask {
    buffer: FlushBuffer,
    file: Arc<File>,
    notifier: Arc<FlushNotifier>,
    keep_buffer: bool,
    source: MetricsSource,
    gather_api_enabled: bool,
    sync_data: bool,
}

impl fmt::Debug for LocalFlushTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalFlushTask")
            .field("readable_bytes", &self.buffer.readable_bytes())
            .field("components", &self.buffer.num_components())
            .field("keep_buffer", &self.keep_buffer)
            .field("gather_api_enabled", &self.gather_api_enabled)
            .field("sync_data", &self.sync_data)
            .finish()
    }
}

impl LocalFlushTask {
    pub fn new(
        buffer: FlushBuffer,
        file: Arc<File>,
        notifier: Arc<FlushNotifier>,
        keep_buffer: bool,
        source: impl Into<MetricsSource>,
        gather_api_enabled: bool,
    ) -> Self {
        Self {
            buffer,
            file,
            notifier,
            keep_buffer,
            source: source.into(),
            gather_api_enabled,
            sync_data: false,
        }
    }

    /// Enables `File::sync_data` after writing (e.g., for concurrent hybrid-shuffle visibility).
    pub fn with_sync_data(mut self, sync_data: bool) -> Self {
        self.sync_data = sync_data;
        self
    }
}

impl FlushTask for LocalFlushTask {
    fn buffer(&self) -> &FlushBuffer {
        &self.buffer
    }

    fn take_buffer(&mut self) -> FlushBuffer {
        std::mem::take(&mut self.buffer)
    }

    fn notifier(&self) -> &Arc<FlushNotifier> {
        &self.notifier
    }

    fn keep_buffer(&self) -> bool {
        self.keep_buffer
    }

    fn flush(&mut self, _copy_bytes: &mut Vec<u8>) -> io::Result<()> {
        let readable_bytes = self.buffer.readable_bytes();
        write_components_to_file(
            &self.file,
            self.buffer.components(),
            self.gather_api_enabled,
        )?;
        if self.sync_data {
            self.file.sync_data()?;
        }
        let metrics = self.source.as_abstract();
        metrics.inc_counter(WorkerSource::LOCAL_FLUSH_COUNT, 1);
        metrics.inc_counter(WorkerSource::LOCAL_FLUSH_SIZE, readable_bytes as i64);
        Ok(())
    }
}

/// Callback invoked after a [`MapPartitionFlushTask`] completes writing data (and optional index).
pub type MapPartitionFlushCallback = Box<dyn FnOnce(usize) + Send>;

/// Map-partition flush task flushing partition data (with optional `sync_data` for concurrent
/// readers), optional region index bytes, and an optional post-flush completion hook.
pub struct MapPartitionFlushTask {
    buffer: FlushBuffer,
    data_file: Arc<File>,
    index_file: Option<Arc<File>>,
    index_bytes: Option<Bytes>,
    notifier: Arc<FlushNotifier>,
    keep_buffer: bool,
    source: MetricsSource,
    gather_api_enabled: bool,
    force_sync: bool,
    on_flushed: Option<MapPartitionFlushCallback>,
}

impl fmt::Debug for MapPartitionFlushTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MapPartitionFlushTask")
            .field("readable_bytes", &self.buffer.readable_bytes())
            .field("has_index_flush", &self.index_bytes.is_some())
            .field("gather_api_enabled", &self.gather_api_enabled)
            .field("force_sync", &self.force_sync)
            .finish()
    }
}

impl MapPartitionFlushTask {
    pub fn new(
        buffer: FlushBuffer,
        data_file: Arc<File>,
        notifier: Arc<FlushNotifier>,
        keep_buffer: bool,
        source: impl Into<MetricsSource>,
        gather_api_enabled: bool,
    ) -> Self {
        Self {
            buffer,
            data_file,
            index_file: None,
            index_bytes: None,
            notifier,
            keep_buffer,
            source: source.into(),
            gather_api_enabled,
            force_sync: false,
            on_flushed: None,
        }
    }

    /// Attaches region index bytes to be written to `index_file` immediately after the data payload.
    pub fn with_index_flush(mut self, index_file: Arc<File>, index_bytes: Bytes) -> Self {
        self.index_file = Some(index_file);
        self.index_bytes = Some(index_bytes);
        self
    }

    /// Enables `sync_data` on data (and index, if present) files after writing.
    pub fn with_force_sync(mut self, force_sync: bool) -> Self {
        self.force_sync = force_sync;
        self
    }

    /// Registers a completion callback invoked with the number of flushed data bytes.
    pub fn with_on_flushed<F>(mut self, callback: F) -> Self
    where
        F: FnOnce(usize) + Send + 'static,
    {
        self.on_flushed = Some(Box::new(callback));
        self
    }
}

impl FlushTask for MapPartitionFlushTask {
    fn buffer(&self) -> &FlushBuffer {
        &self.buffer
    }

    fn take_buffer(&mut self) -> FlushBuffer {
        std::mem::take(&mut self.buffer)
    }

    fn notifier(&self) -> &Arc<FlushNotifier> {
        &self.notifier
    }

    fn keep_buffer(&self) -> bool {
        self.keep_buffer
    }

    fn flush(&mut self, _copy_bytes: &mut Vec<u8>) -> io::Result<()> {
        let readable_bytes = self.buffer.readable_bytes();
        write_components_to_file(
            &self.data_file,
            self.buffer.components(),
            self.gather_api_enabled,
        )?;
        if self.force_sync {
            self.data_file.sync_data()?;
        }

        if let (Some(ref index_file), Some(ref index_bytes)) = (&self.index_file, &self.index_bytes)
        {
            if !index_bytes.is_empty() {
                let mut f = index_file.as_ref();
                f.write_all(index_bytes)?;
                if self.force_sync {
                    index_file.sync_data()?;
                }
            }
        }

        let metrics = self.source.as_abstract();
        metrics.inc_counter(WorkerSource::LOCAL_FLUSH_COUNT, 1);
        metrics.inc_counter(WorkerSource::LOCAL_FLUSH_SIZE, readable_bytes as i64);

        if let Some(callback) = self.on_flushed.take() {
            callback(readable_bytes);
        }
        Ok(())
    }
}

/// Pluggable async sink for DFS flush operations (enables mocking HDFS writes in unit tests).
pub trait DfsFlushSink: Send + Sync {
    fn write_bytes(&self, data: Bytes) -> BoxFuture<'_, RemoteStorageResult<usize>>;
}

/// Destination for [`HdfsFlushTask`].
pub enum HdfsFlushTarget {
    /// Reuses an open [`HdfsFileWriter`] protected by an async mutex.
    Writer(Arc<tokio::sync::Mutex<HdfsFileWriter>>),
    /// Opens an append stream via [`HdfsClient`], writes the payload, and closes it.
    Append {
        client: Arc<HdfsClient>,
        path: String,
    },
    /// Custom async sink (e.g. mock DFS stream in tests).
    Custom(Arc<dyn DfsFlushSink>),
}

impl fmt::Debug for HdfsFlushTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Writer(_) => f.write_str("HdfsFlushTarget::Writer(..)"),
            Self::Append { path, .. } => f
                .debug_struct("HdfsFlushTarget::Append")
                .field("path", path)
                .finish(),
            Self::Custom(_) => f.write_str("HdfsFlushTarget::Custom(..)"),
        }
    }
}

/// HDFS flush task supporting both reused [`HdfsFileWriter`] streams and per-flush append streams.
///
/// Mirrors `HdfsFlushTask` (`FlushTask.scala`).
pub struct HdfsFlushTask {
    buffer: FlushBuffer,
    target: HdfsFlushTarget,
    path: String,
    notifier: Arc<FlushNotifier>,
    keep_buffer: bool,
    source: MetricsSource,
    runtime_handle: Option<tokio::runtime::Handle>,
}

/// Alias matching task/architecture terminology (`DfsFlushTask`).
pub type DfsFlushTask = HdfsFlushTask;

impl fmt::Debug for HdfsFlushTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HdfsFlushTask")
            .field("path", &self.path)
            .field("target", &self.target)
            .field("readable_bytes", &self.buffer.readable_bytes())
            .field("keep_buffer", &self.keep_buffer)
            .finish()
    }
}

impl HdfsFlushTask {
    /// Creates an [`HdfsFlushTask`] targeting a reused [`HdfsFileWriter`].
    pub fn with_writer(
        buffer: FlushBuffer,
        writer: Arc<tokio::sync::Mutex<HdfsFileWriter>>,
        path: impl Into<String>,
        notifier: Arc<FlushNotifier>,
        keep_buffer: bool,
        source: impl Into<MetricsSource>,
    ) -> Self {
        Self {
            buffer,
            target: HdfsFlushTarget::Writer(writer),
            path: path.into(),
            notifier,
            keep_buffer,
            source: source.into(),
            runtime_handle: tokio::runtime::Handle::try_current().ok(),
        }
    }

    /// Creates an [`HdfsFlushTask`] that appends to `path` via `client` and closes the stream.
    pub fn with_append(
        buffer: FlushBuffer,
        client: Arc<HdfsClient>,
        path: impl Into<String>,
        notifier: Arc<FlushNotifier>,
        keep_buffer: bool,
        source: impl Into<MetricsSource>,
    ) -> Self {
        let path_str = path.into();
        Self {
            buffer,
            target: HdfsFlushTarget::Append {
                client,
                path: path_str.clone(),
            },
            path: path_str,
            notifier,
            keep_buffer,
            source: source.into(),
            runtime_handle: tokio::runtime::Handle::try_current().ok(),
        }
    }

    /// Creates an [`HdfsFlushTask`] backed by a custom [`DfsFlushSink`].
    pub fn with_sink(
        buffer: FlushBuffer,
        sink: Arc<dyn DfsFlushSink>,
        path: impl Into<String>,
        notifier: Arc<FlushNotifier>,
        keep_buffer: bool,
        source: impl Into<MetricsSource>,
    ) -> Self {
        Self {
            buffer,
            target: HdfsFlushTarget::Custom(sink),
            path: path.into(),
            notifier,
            keep_buffer,
            source: source.into(),
            runtime_handle: tokio::runtime::Handle::try_current().ok(),
        }
    }

    /// Overrides the Tokio runtime handle used when executing on a synchronous flusher thread.
    pub fn with_runtime_handle(mut self, handle: tokio::runtime::Handle) -> Self {
        self.runtime_handle = Some(handle);
        self
    }

    #[inline]
    pub fn path(&self) -> &str {
        &self.path
    }

    /// Executes the HDFS flush asynchronously.
    pub async fn flush_async(&mut self, copy_bytes: &mut Vec<u8>) -> io::Result<()> {
        let readable_bytes = self.buffer.readable_bytes();
        let data = self.buffer.to_bytes_with_scratch(copy_bytes);
        match &self.target {
            HdfsFlushTarget::Writer(writer) => {
                let mut guard = writer.lock().await;
                guard
                    .write(data)
                    .await
                    .map_err(|e| io::Error::other(e.to_string()))?;
            }
            HdfsFlushTarget::Append { client, path } => {
                client
                    .append_bytes(path, data)
                    .await
                    .map_err(|e| io::Error::other(e.to_string()))?;
            }
            HdfsFlushTarget::Custom(sink) => {
                sink.write_bytes(data)
                    .await
                    .map_err(|e| io::Error::other(e.to_string()))?;
            }
        }
        let metrics = self.source.as_abstract();
        metrics.inc_counter(WorkerSource::HDFS_FLUSH_COUNT, 1);
        metrics.inc_counter(WorkerSource::HDFS_FLUSH_SIZE, readable_bytes as i64);
        Ok(())
    }
}

impl FlushTask for HdfsFlushTask {
    fn buffer(&self) -> &FlushBuffer {
        &self.buffer
    }

    fn take_buffer(&mut self) -> FlushBuffer {
        std::mem::take(&mut self.buffer)
    }

    fn notifier(&self) -> &Arc<FlushNotifier> {
        &self.notifier
    }

    fn keep_buffer(&self) -> bool {
        self.keep_buffer
    }

    fn flush(&mut self, copy_bytes: &mut Vec<u8>) -> io::Result<()> {
        let handle = self.runtime_handle.clone();
        block_on_remote(handle.as_ref(), self.flush_async(copy_bytes))
    }
}

/// S3 multipart part-upload flush task.
///
/// Mirrors `S3FlushTask` (`FlushTask.scala`).
pub struct S3FlushTask {
    buffer: FlushBuffer,
    notifier: Arc<FlushNotifier>,
    keep_buffer: bool,
    source: MetricsSource,
    uploader: Arc<dyn MultipartUploadHandler>,
    part_number: i32,
    final_flush: bool,
    runtime_handle: Option<tokio::runtime::Handle>,
}

impl fmt::Debug for S3FlushTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3FlushTask")
            .field("readable_bytes", &self.buffer.readable_bytes())
            .field("part_number", &self.part_number)
            .field("final_flush", &self.final_flush)
            .field("keep_buffer", &self.keep_buffer)
            .finish()
    }
}

impl S3FlushTask {
    pub fn new(
        buffer: FlushBuffer,
        notifier: Arc<FlushNotifier>,
        keep_buffer: bool,
        source: impl Into<MetricsSource>,
        uploader: Arc<dyn MultipartUploadHandler>,
        part_number: i32,
        final_flush: bool,
    ) -> Self {
        Self {
            buffer,
            notifier,
            keep_buffer,
            source: source.into(),
            uploader,
            part_number,
            final_flush,
            runtime_handle: tokio::runtime::Handle::try_current().ok(),
        }
    }

    pub fn with_runtime_handle(mut self, handle: tokio::runtime::Handle) -> Self {
        self.runtime_handle = Some(handle);
        self
    }

    #[inline]
    pub fn part_number(&self) -> i32 {
        self.part_number
    }

    #[inline]
    pub fn final_flush(&self) -> bool {
        self.final_flush
    }

    /// Executes the S3 multipart upload flush asynchronously.
    pub async fn flush_async(&mut self, copy_bytes: &mut Vec<u8>) -> io::Result<()> {
        let readable_bytes = self.buffer.readable_bytes();
        let data = self.buffer.to_bytes_with_scratch(copy_bytes);
        self.uploader
            .put_part(data, self.part_number, self.final_flush)
            .await
            .map_err(|e| io::Error::other(e.to_string()))?;
        let metrics = self.source.as_abstract();
        metrics.inc_counter(WorkerSource::S3_FLUSH_COUNT, 1);
        metrics.inc_counter(WorkerSource::S3_FLUSH_SIZE, readable_bytes as i64);
        Ok(())
    }
}

impl FlushTask for S3FlushTask {
    fn buffer(&self) -> &FlushBuffer {
        &self.buffer
    }

    fn take_buffer(&mut self) -> FlushBuffer {
        std::mem::take(&mut self.buffer)
    }

    fn notifier(&self) -> &Arc<FlushNotifier> {
        &self.notifier
    }

    fn keep_buffer(&self) -> bool {
        self.keep_buffer
    }

    fn flush(&mut self, copy_bytes: &mut Vec<u8>) -> io::Result<()> {
        let handle = self.runtime_handle.clone();
        block_on_remote(handle.as_ref(), self.flush_async(copy_bytes))
    }
}

/// OSS multipart part-upload flush task.
///
/// Mirrors `OssFlushTask` (`FlushTask.scala`).
pub struct OssFlushTask {
    buffer: FlushBuffer,
    notifier: Arc<FlushNotifier>,
    keep_buffer: bool,
    source: MetricsSource,
    uploader: Arc<dyn MultipartUploadHandler>,
    part_number: i32,
    final_flush: bool,
    runtime_handle: Option<tokio::runtime::Handle>,
}

impl fmt::Debug for OssFlushTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OssFlushTask")
            .field("readable_bytes", &self.buffer.readable_bytes())
            .field("part_number", &self.part_number)
            .field("final_flush", &self.final_flush)
            .field("keep_buffer", &self.keep_buffer)
            .finish()
    }
}

impl OssFlushTask {
    pub fn new(
        buffer: FlushBuffer,
        notifier: Arc<FlushNotifier>,
        keep_buffer: bool,
        source: impl Into<MetricsSource>,
        uploader: Arc<dyn MultipartUploadHandler>,
        part_number: i32,
        final_flush: bool,
    ) -> Self {
        Self {
            buffer,
            notifier,
            keep_buffer,
            source: source.into(),
            uploader,
            part_number,
            final_flush,
            runtime_handle: tokio::runtime::Handle::try_current().ok(),
        }
    }

    pub fn with_runtime_handle(mut self, handle: tokio::runtime::Handle) -> Self {
        self.runtime_handle = Some(handle);
        self
    }

    #[inline]
    pub fn part_number(&self) -> i32 {
        self.part_number
    }

    #[inline]
    pub fn final_flush(&self) -> bool {
        self.final_flush
    }

    /// Executes the OSS multipart upload flush asynchronously.
    pub async fn flush_async(&mut self, copy_bytes: &mut Vec<u8>) -> io::Result<()> {
        let readable_bytes = self.buffer.readable_bytes();
        let data = self.buffer.to_bytes_with_scratch(copy_bytes);
        self.uploader
            .put_part(data, self.part_number, self.final_flush)
            .await
            .map_err(|e| io::Error::other(e.to_string()))?;
        let metrics = self.source.as_abstract();
        metrics.inc_counter(WorkerSource::OSS_FLUSH_COUNT, 1);
        metrics.inc_counter(WorkerSource::OSS_FLUSH_SIZE, readable_bytes as i64);
        Ok(())
    }
}

impl FlushTask for OssFlushTask {
    fn buffer(&self) -> &FlushBuffer {
        &self.buffer
    }

    fn take_buffer(&mut self) -> FlushBuffer {
        std::mem::take(&mut self.buffer)
    }

    fn notifier(&self) -> &Arc<FlushNotifier> {
        &self.notifier
    }

    fn keep_buffer(&self) -> bool {
        self.keep_buffer
    }

    fn flush(&mut self, copy_bytes: &mut Vec<u8>) -> io::Result<()> {
        let handle = self.runtime_handle.clone();
        block_on_remote(handle.as_ref(), self.flush_async(copy_bytes))
    }
}

// ============================================================================
// Bounded Flush Queue & Buffer Pool
// ============================================================================

struct BoundedTaskQueue {
    capacity: usize,
    queue: Mutex<VecDeque<Box<dyn FlushTask>>>,
    len: AtomicUsize,
    stopped: AtomicBool,
    not_empty: Condvar,
    not_full: Condvar,
}

impl BoundedTaskQueue {
    fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            queue: Mutex::new(VecDeque::with_capacity(capacity.clamp(1, 1024))),
            len: AtomicUsize::new(0),
            stopped: AtomicBool::new(false),
            not_empty: Condvar::new(),
            not_full: Condvar::new(),
        }
    }

    #[inline]
    fn len(&self) -> usize {
        self.len.load(Ordering::Acquire)
    }

    #[inline]
    fn capacity(&self) -> usize {
        self.capacity
    }

    fn offer(&self, task: Box<dyn FlushTask>, timeout: Duration) -> Result<(), Box<dyn FlushTask>> {
        if self.stopped.load(Ordering::Acquire) {
            return Err(task);
        }
        // Fast path: non-blocking enqueue when capacity is available (always true for
        // the default MemoryManager-governed queue).
        {
            let mut q = self.queue.lock();
            if self.stopped.load(Ordering::Acquire) {
                return Err(task);
            }
            if q.len() < self.capacity {
                q.push_back(task);
                self.len.fetch_add(1, Ordering::Release);
                self.not_empty.notify_one();
                return Ok(());
            }
        }

        // Slow path: caller configured a finite `queue_capacity` and the queue is full.
        // Use `block_in_place` when running on a multi-thread Tokio runtime so waiting
        // for space does not starve sibling async I/O tasks.
        let wait_enqueue = || {
            let deadline = Instant::now() + timeout;
            let mut q = self.queue.lock();
            while q.len() >= self.capacity {
                if self.stopped.load(Ordering::Acquire) {
                    return Err(task);
                }
                if Instant::now() >= deadline {
                    return Err(task);
                }
                self.not_full.wait_until(&mut q, deadline);
            }
            if self.stopped.load(Ordering::Acquire) {
                return Err(task);
            }
            q.push_back(task);
            self.len.fetch_add(1, Ordering::Release);
            self.not_empty.notify_one();
            Ok(())
        };

        match tokio::runtime::Handle::try_current() {
            Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
                tokio::task::block_in_place(wait_enqueue)
            }
            _ => wait_enqueue(),
        }
    }

    fn take(&self) -> Option<Box<dyn FlushTask>> {
        let mut q = self.queue.lock();
        loop {
            if let Some(task) = q.pop_front() {
                self.len.fetch_sub(1, Ordering::Release);
                self.not_full.notify_one();
                return Some(task);
            }
            if self.stopped.load(Ordering::Acquire) {
                return None;
            }
            self.not_empty.wait(&mut q);
        }
    }

    fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
        let _guard = self.queue.lock();
        self.not_empty.notify_all();
        self.not_full.notify_all();
    }

    fn drain_remaining(&self) -> Vec<Box<dyn FlushTask>> {
        let mut q = self.queue.lock();
        let drained: Vec<_> = q.drain(..).collect();
        self.len.store(0, Ordering::Release);
        self.not_full.notify_all();
        drained
    }
}

struct BoundedBufferPool {
    capacity: usize,
    pool: Mutex<VecDeque<FlushBuffer>>,
}

impl BoundedBufferPool {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            pool: Mutex::new(VecDeque::with_capacity(capacity.min(256))),
        }
    }

    fn take(&self, max_components: usize) -> FlushBuffer {
        if let Some(buf) = self.pool.lock().pop_front() {
            buf
        } else {
            FlushBuffer::new(max_components)
        }
    }

    fn put(&self, buf: FlushBuffer) {
        if self.capacity == 0 {
            return;
        }
        let mut pool = self.pool.lock();
        if pool.len() < self.capacity {
            pool.push_back(buf);
        }
    }

    fn len(&self) -> usize {
        self.pool.lock().len()
    }
}

// ============================================================================
// Flusher Trait, Options & Shared Engine
// ============================================================================

/// Tuning and dependency injection options for constructing a [`Flusher`].
#[derive(Clone)]
pub struct FlusherOptions {
    /// Maximum number of queued tasks per flusher worker thread (`DEFAULT_FLUSH_QUEUE_CAPACITY`
    /// is `usize::MAX`, delegating memory backpressure to `MemoryManager`).
    pub queue_capacity: usize,
    /// Maximum number of recycled [`FlushBuffer`] containers retained in the pool (bounded).
    pub buffer_pool_capacity: usize,
    /// Explicit [`MemoryManager`] instance (falls back to `MemoryManager::global_instance()`).
    pub memory_manager: Option<Arc<MemoryManager>>,
    /// Optional congestion-control hook notified when buffered bytes are flushed and released
    /// (falls back to `CongestionController::instance()` when `None`).
    pub consume_observer: Option<Arc<dyn FlushConsumeObserver>>,
}

impl fmt::Debug for FlusherOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlusherOptions")
            .field("queue_capacity", &self.queue_capacity)
            .field("buffer_pool_capacity", &self.buffer_pool_capacity)
            .field("has_memory_manager", &self.memory_manager.is_some())
            .field("has_consume_observer", &self.consume_observer.is_some())
            .finish()
    }
}

impl Default for FlusherOptions {
    fn default() -> Self {
        Self {
            queue_capacity: DEFAULT_FLUSH_QUEUE_CAPACITY,
            buffer_pool_capacity: DEFAULT_BUFFER_POOL_CAPACITY,
            memory_manager: None,
            consume_observer: None,
        }
    }
}

/// Asynchronous multi-worker flusher interface.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.storage.Flusher`.
pub trait Flusher: Send + Sync {
    /// Metrics source associated with this flusher.
    fn worker_source(&self) -> &AbstractSource;

    /// Number of dedicated worker threads in this flusher.
    fn thread_count(&self) -> usize;

    /// Maximum composite buffer component hint.
    fn max_components(&self) -> usize;

    /// Configured maximum flush task size in bytes.
    fn max_task_size(&self) -> usize;

    /// Mount point or backend tag (`"/mnt/disk1"`, `"HDFS"`, `"S3"`, `"OSS"`).
    fn mount_point(&self) -> &str;

    /// Returns the next worker queue index in round-robin order.
    fn get_worker_index(&self) -> usize;

    /// Borrows a [`FlushBuffer`] from the bounded pool or allocates a new one.
    fn take_buffer(&self) -> FlushBuffer;

    /// Releases disk-buffer memory accounting, notifies congestion control, clears `buffer`,
    /// and optionally returns the empty container to the bounded pool.
    fn return_buffer(&self, buffer: FlushBuffer, keep_buffer: bool);

    /// Submits a flush task to `worker_index`'s bounded queue, waiting up to `timeout`.
    /// Returns `Ok(())` if enqueued, or `Err(task)` returning the rejected task on timeout
    /// or if the flusher is stopped so callers can release its buffer and pending counter.
    fn try_add_task(
        &self,
        task: Box<dyn FlushTask>,
        timeout: Duration,
        worker_index: usize,
    ) -> Result<(), Box<dyn FlushTask>>;

    /// Submits a flush task to `worker_index`'s bounded queue, waiting up to `timeout`.
    /// Returns `true` if enqueued, `false` on timeout or if stopped.
    fn add_task(&self, task: Box<dyn FlushTask>, timeout: Duration, worker_index: usize) -> bool {
        self.try_add_task(task, timeout, worker_index).is_ok()
    }

    /// Handles an I/O exception encountered while flushing a task.
    fn process_io_exception(&self, err: &io::Error, device_error_type: DiskStatus);

    /// Returns the `WorkerSource` timer metric name for this flusher.
    fn get_flush_time_metric(&self) -> &'static str;

    /// Returns the monotonic start timestamp (nanos) of the in-flight flush on `worker_index`,
    /// or `-1` when idle (`None` if `worker_index` is out of range).
    fn last_begin_flush_time(&self, worker_index: usize) -> Option<i64>;

    /// Total number of tasks currently queued across all worker queues.
    fn pending_tasks(&self) -> usize;

    /// Current queue depth for `worker_index`.
    fn queue_size(&self, worker_index: usize) -> Option<usize>;

    /// Configured per-worker bounded queue capacity.
    fn queue_capacity(&self) -> usize;

    /// Returns whether this flusher has been stopped.
    fn is_stopped(&self) -> bool;

    /// Gracefully stops the flusher, draining already-enqueued tasks and joining worker threads.
    fn stop(&self);
}

type IoErrorHandler = Arc<dyn Fn(&io::Error, DiskStatus) + Send + Sync>;

struct FlusherState {
    flusher_name: String,
    worker_source: MetricsSource,
    thread_count: usize,
    max_components: usize,
    flush_time_metric: Option<FlushTimeMetric>,
    reuse_copy_buffer: bool,
    max_task_size: usize,
    flush_time_metric_name: &'static str,
    working_queues: Vec<Arc<BoundedTaskQueue>>,
    buffer_pool: BoundedBufferPool,
    next_worker_index: AtomicUsize,
    last_begin_flush_time: Vec<AtomicI64>,
    stop_flag: AtomicBool,
    thread_statuses: Vec<Arc<AtomicExecutorThreadStatus>>,
    memory_manager: Option<Arc<MemoryManager>>,
    consume_observer: Option<Arc<dyn FlushConsumeObserver>>,
    io_error_handler: IoErrorHandler,
}

impl FlusherState {
    fn return_buffer(&self, mut buffer: FlushBuffer, keep_buffer: bool) {
        let buffer_size = buffer.readable_bytes() as i64;
        if buffer_size > 0 {
            if let Some(ref mm) = self.memory_manager {
                mm.release_disk_buffer(buffer_size);
            } else if let Some(mm) = MemoryManager::global_instance() {
                mm.release_disk_buffer(buffer_size);
            }
            if let Some(ref observer) = self.consume_observer {
                observer.consume_bytes(buffer_size);
            } else if let Some(cc) = CongestionController::instance() {
                cc.consume_bytes(buffer_size);
            }
        }
        buffer.clear();
        if keep_buffer {
            self.buffer_pool.put(buffer);
        }
    }

    fn execute_task(
        &self,
        worker_idx: usize,
        mut task: Box<dyn FlushTask>,
        copy_bytes: &mut Vec<u8>,
    ) {
        let run_body = || {
            let notifier = Arc::clone(task.notifier());
            if !notifier.has_exception() {
                let begin_mono = monotonic_nanos();
                let begin_instant = Instant::now();
                self.last_begin_flush_time[worker_idx].store(begin_mono, Ordering::Release);

                let flush_res = catch_unwind(AssertUnwindSafe(|| task.flush(copy_bytes)));
                match flush_res {
                    Ok(Ok(())) => {
                        if let Some(ref metric) = self.flush_time_metric {
                            let delta =
                                begin_instant.elapsed().as_nanos().min(i64::MAX as u128) as i64;
                            metric.update(delta);
                        }
                    }
                    Ok(Err(e)) => {
                        notifier.set_exception(clone_io_error(&e));
                        (self.io_error_handler)(&e, DiskStatus::ReadOrWriteFailure);
                        warn!(
                            flusher = %self.flusher_name,
                            thread = worker_idx,
                            error = %e,
                            "Flusher thread encountered I/O exception"
                        );
                    }
                    Err(_) => {
                        let e = io::Error::other(format!(
                            "Flusher-{}-thread-{worker_idx} task panicked",
                            self.flusher_name
                        ));
                        notifier.set_exception(clone_io_error(&e));
                        (self.io_error_handler)(&e, DiskStatus::ReadOrWriteFailure);
                        error!(
                            flusher = %self.flusher_name,
                            thread = worker_idx,
                            "Flusher thread caught task panic"
                        );
                    }
                }

                self.last_begin_flush_time[worker_idx].store(-1, Ordering::Release);
            }

            let buffer = task.take_buffer();
            let keep_buffer = task.keep_buffer();
            self.return_buffer(buffer, keep_buffer);
            notifier.dec_pending_flushes();
        };

        self.worker_source
            .as_abstract()
            .time_sampled(self.flush_time_metric_name, run_body);
    }
}

struct FlusherCore {
    state: Arc<FlusherState>,
    workers: Mutex<Vec<JoinHandle<()>>>,
}

impl FlusherCore {
    #[allow(clippy::too_many_arguments)]
    fn new(
        flusher_name: String,
        worker_source: MetricsSource,
        thread_count: usize,
        max_components: usize,
        flush_time_metric: Option<FlushTimeMetric>,
        mount_point: String,
        reuse_copy_buffer: bool,
        max_task_size: usize,
        flush_time_metric_name: &'static str,
        options: FlusherOptions,
        io_error_handler: IoErrorHandler,
    ) -> Self {
        let thread_count = thread_count.max(1);
        let queue_capacity = options.queue_capacity.max(1);

        let mut working_queues = Vec::with_capacity(thread_count);
        let mut last_begin_flush_time = Vec::with_capacity(thread_count);
        let mut thread_statuses = Vec::with_capacity(thread_count);

        for index in 0..thread_count {
            let queue = Arc::new(BoundedTaskQueue::new(queue_capacity));
            let mut labels = Labels::new();
            labels.insert("mountpoint".to_string(), format!("{mount_point}-{index}"));
            let q_ref = Arc::clone(&queue);
            worker_source.as_abstract().add_gauge_with_labels(
                WorkerSource::FLUSH_WORKING_QUEUE_SIZE,
                labels,
                move || q_ref.len() as i64,
            );
            working_queues.push(queue);
            last_begin_flush_time.push(AtomicI64::new(-1));
            thread_statuses.push(Arc::new(AtomicExecutorThreadStatus::new()));
        }

        let statuses_for_source: Vec<Arc<dyn ExecutorThreadStatus>> = thread_statuses
            .iter()
            .map(|s| Arc::clone(s) as Arc<dyn ExecutorThreadStatus>)
            .collect();
        ThreadPoolSource::register_global_threads(flusher_name.clone(), statuses_for_source);

        let state = Arc::new(FlusherState {
            flusher_name: flusher_name.clone(),
            worker_source,
            thread_count,
            max_components,
            flush_time_metric,
            reuse_copy_buffer,
            max_task_size,
            flush_time_metric_name,
            working_queues,
            buffer_pool: BoundedBufferPool::new(options.buffer_pool_capacity),
            next_worker_index: AtomicUsize::new(0),
            last_begin_flush_time,
            stop_flag: AtomicBool::new(false),
            thread_statuses,
            memory_manager: options.memory_manager,
            consume_observer: options.consume_observer,
            io_error_handler,
        });

        let mut workers = Vec::with_capacity(thread_count);
        for index in 0..thread_count {
            let st = Arc::clone(&state);
            let thread_name = format!("{flusher_name}-{index}");
            match thread::Builder::new().name(thread_name).spawn(move || {
                let mut copy_bytes = if st.reuse_copy_buffer {
                    let cap = st.max_task_size.min(MAX_PREALLOC_COPY_BUFFER_BYTES);
                    Vec::with_capacity(cap)
                } else {
                    Vec::new()
                };

                while let Some(task) = st.working_queues[index].take() {
                    st.execute_task(index, task, &mut copy_bytes);
                }
                st.thread_statuses[index].mark_terminated();
            }) {
                Ok(handle) => workers.push(handle),
                Err(e) => {
                    error!(
                        flusher = %flusher_name,
                        index,
                        error = %e,
                        "Failed to spawn flusher worker thread"
                    );
                    state.thread_statuses[index].mark_terminated();
                }
            }
        }

        Self {
            state,
            workers: Mutex::new(workers),
        }
    }

    fn get_worker_index(&self) -> usize {
        let count = self.state.thread_count;
        self.state
            .next_worker_index
            .fetch_add(1, Ordering::Relaxed)
            .wrapping_add(1)
            % count
    }

    fn take_buffer(&self) -> FlushBuffer {
        self.state.buffer_pool.take(self.state.max_components)
    }

    fn return_buffer(&self, buffer: FlushBuffer, keep_buffer: bool) {
        self.state.return_buffer(buffer, keep_buffer);
    }

    fn try_add_task(
        &self,
        task: Box<dyn FlushTask>,
        timeout: Duration,
        worker_index: usize,
    ) -> Result<(), Box<dyn FlushTask>> {
        if self.state.stop_flag.load(Ordering::Acquire) {
            return Err(task);
        }
        let idx = worker_index % self.state.thread_count;
        self.state.working_queues[idx].offer(task, timeout)
    }

    fn last_begin_flush_time(&self, worker_index: usize) -> Option<i64> {
        self.state
            .last_begin_flush_time
            .get(worker_index)
            .map(|v| v.load(Ordering::Acquire))
    }

    fn pending_tasks(&self) -> usize {
        self.state.working_queues.iter().map(|q| q.len()).sum()
    }

    fn queue_size(&self, worker_index: usize) -> Option<usize> {
        self.state.working_queues.get(worker_index).map(|q| q.len())
    }

    fn queue_capacity(&self) -> usize {
        self.state
            .working_queues
            .first()
            .map(|q| q.capacity())
            .unwrap_or(0)
    }

    fn pooled_buffer_count(&self) -> usize {
        self.state.buffer_pool.len()
    }

    fn is_stopped(&self) -> bool {
        self.state.stop_flag.load(Ordering::Acquire)
    }

    /// Gracefully stops accepting new tasks, lets workers drain queued tasks, and joins threads.
    fn stop(&self) {
        if self.state.stop_flag.swap(true, Ordering::AcqRel) {
            return;
        }
        for (idx, q) in self.state.working_queues.iter().enumerate() {
            self.state.thread_statuses[idx].mark_shutdown();
            q.stop();
        }
        let handles: Vec<JoinHandle<()>> = self.workers.lock().drain(..).collect();
        let current_id = thread::current().id();
        for handle in handles {
            if handle.thread().id() != current_id {
                let _ = handle.join();
            }
        }
        // Fail-safe cleanup in case any worker failed to spawn.
        for q in &self.state.working_queues {
            for mut task in q.drain_remaining() {
                let notifier = Arc::clone(task.notifier());
                if !notifier.has_exception() {
                    notifier.set_exception(io::Error::new(
                        io::ErrorKind::Interrupted,
                        format!(
                            "Flusher {} stopped before flushing task",
                            self.state.flusher_name
                        ),
                    ));
                }
                let buffer = task.take_buffer();
                let keep = task.keep_buffer();
                self.state.return_buffer(buffer, keep);
                notifier.dec_pending_flushes();
            }
        }
        ThreadPoolSource::unregister_global_source(&self.state.flusher_name);
    }
}

impl Drop for FlusherCore {
    fn drop(&mut self) {
        self.stop();
    }
}

// ============================================================================
// LocalFlusher
// ============================================================================

/// Local disk asynchronous flusher bound to a mount point and registered with [`DeviceMonitor`].
///
/// Mirrors `LocalFlusher` (`Flusher.scala`).
pub struct LocalFlusher {
    flusher_id: u64,
    core: FlusherCore,
    device_monitor: Arc<dyn DeviceMonitor>,
    mount_point: String,
    disk_type: StorageType,
    observer_id: Mutex<Option<ObserverId>>,
}

impl fmt::Debug for LocalFlusher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalFlusher")
            .field("flusher_id", &self.flusher_id)
            .field("mount_point", &self.mount_point)
            .field("disk_type", &self.disk_type)
            .field("thread_count", &self.thread_count())
            .finish()
    }
}

impl fmt::Display for LocalFlusher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "LocalFlusher@{}-{}", self.flusher_id, self.mount_point)
    }
}

impl PartialEq for LocalFlusher {
    fn eq(&self, other: &Self) -> bool {
        self.mount_point == other.mount_point
    }
}

impl Eq for LocalFlusher {}

impl Hash for LocalFlusher {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.mount_point.hash(state);
    }
}

impl LocalFlusher {
    /// Creates a [`LocalFlusher`] with default [`FlusherOptions`] and registers it with `device_monitor`.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        worker_source: impl Into<MetricsSource>,
        device_monitor: Arc<dyn DeviceMonitor>,
        thread_count: usize,
        max_components: usize,
        mount_point: impl Into<String>,
        disk_type: StorageType,
        time_window: Option<FlushTimeMetric>,
        max_task_size: usize,
    ) -> Arc<Self> {
        Self::with_options(
            worker_source,
            device_monitor,
            thread_count,
            max_components,
            mount_point,
            disk_type,
            time_window,
            max_task_size,
            FlusherOptions::default(),
        )
    }

    /// Creates a [`LocalFlusher`] with explicit [`FlusherOptions`] and registers it with `device_monitor`.
    #[allow(clippy::too_many_arguments)]
    pub fn with_options(
        worker_source: impl Into<MetricsSource>,
        device_monitor: Arc<dyn DeviceMonitor>,
        thread_count: usize,
        max_components: usize,
        mount_point: impl Into<String>,
        disk_type: StorageType,
        time_window: Option<FlushTimeMetric>,
        max_task_size: usize,
        options: FlusherOptions,
    ) -> Arc<Self> {
        let flusher_id = NEXT_FLUSHER_ID.fetch_add(1, Ordering::Relaxed);
        let mount_point = mount_point.into();
        let flusher_name = format!("LocalFlusher@{flusher_id}-{mount_point}");

        let dm_ref = Arc::clone(&device_monitor);
        let mp_ref = mount_point.clone();
        let name_ref = flusher_name.clone();
        let io_error_handler: IoErrorHandler = Arc::new(move |err, status| {
            error!(
                flusher = %name_ref,
                mount_point = %mp_ref,
                error = %err,
                "LocalFlusher write failed, reporting to DeviceMonitor"
            );
            dm_ref.report_non_critical_error(&mp_ref, err, status);
        });

        let core = FlusherCore::new(
            flusher_name,
            worker_source.into(),
            thread_count,
            max_components,
            time_window,
            mount_point.clone(),
            false,
            max_task_size,
            WorkerSource::FLUSH_LOCAL_DATA_TIME,
            options,
            io_error_handler,
        );

        let flusher = Arc::new(Self {
            flusher_id,
            core,
            device_monitor,
            mount_point,
            disk_type,
            observer_id: Mutex::new(None),
        });

        let id = flusher
            .device_monitor
            .register_flusher(Arc::clone(&flusher));
        *flusher.observer_id.lock() = id;
        flusher
    }

    #[inline]
    pub fn disk_type(&self) -> StorageType {
        self.disk_type
    }

    #[inline]
    pub fn device_monitor(&self) -> &Arc<dyn DeviceMonitor> {
        &self.device_monitor
    }

    #[inline]
    pub fn pooled_buffer_count(&self) -> usize {
        self.core.pooled_buffer_count()
    }
}

impl DeviceObserver for LocalFlusher {
    fn notify_error(&self, mount_point: &str, disk_status: DiskStatus) {
        error!(
            flusher = %self,
            mount_point = %mount_point,
            disk_status = %disk_status,
            "LocalFlusher is notified of disk error; won't stop LocalFlusher"
        );
    }
}

impl Flusher for LocalFlusher {
    fn worker_source(&self) -> &AbstractSource {
        self.core.state.worker_source.as_abstract()
    }

    fn thread_count(&self) -> usize {
        self.core.state.thread_count
    }

    fn max_components(&self) -> usize {
        self.core.state.max_components
    }

    fn max_task_size(&self) -> usize {
        self.core.state.max_task_size
    }

    fn mount_point(&self) -> &str {
        &self.mount_point
    }

    fn get_worker_index(&self) -> usize {
        self.core.get_worker_index()
    }

    fn take_buffer(&self) -> FlushBuffer {
        self.core.take_buffer()
    }

    fn return_buffer(&self, buffer: FlushBuffer, keep_buffer: bool) {
        self.core.return_buffer(buffer, keep_buffer);
    }

    fn try_add_task(
        &self,
        task: Box<dyn FlushTask>,
        timeout: Duration,
        worker_index: usize,
    ) -> Result<(), Box<dyn FlushTask>> {
        self.core.try_add_task(task, timeout, worker_index)
    }

    fn process_io_exception(&self, err: &io::Error, device_error_type: DiskStatus) {
        (self.core.state.io_error_handler)(err, device_error_type);
    }

    fn get_flush_time_metric(&self) -> &'static str {
        WorkerSource::FLUSH_LOCAL_DATA_TIME
    }

    fn last_begin_flush_time(&self, worker_index: usize) -> Option<i64> {
        self.core.last_begin_flush_time(worker_index)
    }

    fn pending_tasks(&self) -> usize {
        self.core.pending_tasks()
    }

    fn queue_size(&self, worker_index: usize) -> Option<usize> {
        self.core.queue_size(worker_index)
    }

    fn queue_capacity(&self) -> usize {
        self.core.queue_capacity()
    }

    fn is_stopped(&self) -> bool {
        self.core.is_stopped()
    }

    fn stop(&self) {
        if let Some(id) = self.observer_id.lock().take() {
            self.device_monitor
                .unregister_observer_on_mount(&self.mount_point, id);
        }
        self.core.stop();
    }
}

impl Drop for LocalFlusher {
    fn drop(&mut self) {
        if let Some(id) = self.observer_id.get_mut().take() {
            self.device_monitor
                .unregister_observer_on_mount(&self.mount_point, id);
        }
    }
}

// ============================================================================
// HdfsFlusher (DfsFlusher), S3Flusher & OssFlusher
// ============================================================================

/// Asynchronous HDFS flusher with bounded per-worker queues and optional reusable copy buffers.
///
/// Mirrors `HdfsFlusher` (`Flusher.scala`).
pub struct HdfsFlusher {
    flusher_id: u64,
    core: FlusherCore,
}

/// Alias matching task terminology (`DfsFlusher`).
pub type DfsFlusher = HdfsFlusher;

impl fmt::Debug for HdfsFlusher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HdfsFlusher")
            .field("flusher_id", &self.flusher_id)
            .field("thread_count", &self.thread_count())
            .finish()
    }
}

impl fmt::Display for HdfsFlusher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "HdfsFlusher@{}", self.flusher_id)
    }
}

impl HdfsFlusher {
    pub fn new(
        worker_source: impl Into<MetricsSource>,
        hdfs_flusher_threads: usize,
        max_components: usize,
        reuse_copy_buffer: bool,
        max_task_size: usize,
    ) -> Self {
        Self::with_options(
            worker_source,
            hdfs_flusher_threads,
            max_components,
            reuse_copy_buffer,
            max_task_size,
            FlusherOptions::default(),
        )
    }

    pub fn with_options(
        worker_source: impl Into<MetricsSource>,
        hdfs_flusher_threads: usize,
        max_components: usize,
        reuse_copy_buffer: bool,
        max_task_size: usize,
        options: FlusherOptions,
    ) -> Self {
        let flusher_id = NEXT_FLUSHER_ID.fetch_add(1, Ordering::Relaxed);
        let flusher_name = format!("HdfsFlusher@{flusher_id}");
        let name_ref = flusher_name.clone();
        let io_error_handler: IoErrorHandler = Arc::new(move |err, status| {
            error!(
                flusher = %name_ref,
                reason = %status,
                error = %err,
                "HdfsFlusher write failed"
            );
        });
        let core = FlusherCore::new(
            flusher_name,
            worker_source.into(),
            hdfs_flusher_threads,
            max_components,
            None,
            "HDFS".to_string(),
            reuse_copy_buffer,
            max_task_size,
            WorkerSource::FLUSH_HDFS_DATA_TIME,
            options,
            io_error_handler,
        );
        Self { flusher_id, core }
    }

    #[inline]
    pub fn pooled_buffer_count(&self) -> usize {
        self.core.pooled_buffer_count()
    }
}

impl Flusher for HdfsFlusher {
    fn worker_source(&self) -> &AbstractSource {
        self.core.state.worker_source.as_abstract()
    }

    fn thread_count(&self) -> usize {
        self.core.state.thread_count
    }

    fn max_components(&self) -> usize {
        self.core.state.max_components
    }

    fn max_task_size(&self) -> usize {
        self.core.state.max_task_size
    }

    fn mount_point(&self) -> &str {
        "HDFS"
    }

    fn get_worker_index(&self) -> usize {
        self.core.get_worker_index()
    }

    fn take_buffer(&self) -> FlushBuffer {
        self.core.take_buffer()
    }

    fn return_buffer(&self, buffer: FlushBuffer, keep_buffer: bool) {
        self.core.return_buffer(buffer, keep_buffer);
    }

    fn try_add_task(
        &self,
        task: Box<dyn FlushTask>,
        timeout: Duration,
        worker_index: usize,
    ) -> Result<(), Box<dyn FlushTask>> {
        self.core.try_add_task(task, timeout, worker_index)
    }

    fn process_io_exception(&self, err: &io::Error, device_error_type: DiskStatus) {
        (self.core.state.io_error_handler)(err, device_error_type);
    }

    fn get_flush_time_metric(&self) -> &'static str {
        WorkerSource::FLUSH_HDFS_DATA_TIME
    }

    fn last_begin_flush_time(&self, worker_index: usize) -> Option<i64> {
        self.core.last_begin_flush_time(worker_index)
    }

    fn pending_tasks(&self) -> usize {
        self.core.pending_tasks()
    }

    fn queue_size(&self, worker_index: usize) -> Option<usize> {
        self.core.queue_size(worker_index)
    }

    fn queue_capacity(&self) -> usize {
        self.core.queue_capacity()
    }

    fn is_stopped(&self) -> bool {
        self.core.is_stopped()
    }

    fn stop(&self) {
        self.core.stop();
    }
}

/// Asynchronous S3 flusher with bounded per-worker queues and optional reusable copy buffers.
///
/// Mirrors `S3Flusher` (`Flusher.scala`).
pub struct S3Flusher {
    flusher_id: u64,
    core: FlusherCore,
}

impl fmt::Debug for S3Flusher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3Flusher")
            .field("flusher_id", &self.flusher_id)
            .field("thread_count", &self.thread_count())
            .finish()
    }
}

impl fmt::Display for S3Flusher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "s3Flusher@{}", self.flusher_id)
    }
}

impl S3Flusher {
    pub fn new(
        worker_source: impl Into<MetricsSource>,
        s3_flusher_threads: usize,
        max_components: usize,
        reuse_copy_buffer: bool,
        max_task_size: usize,
    ) -> Self {
        Self::with_options(
            worker_source,
            s3_flusher_threads,
            max_components,
            reuse_copy_buffer,
            max_task_size,
            FlusherOptions::default(),
        )
    }

    pub fn with_options(
        worker_source: impl Into<MetricsSource>,
        s3_flusher_threads: usize,
        max_components: usize,
        reuse_copy_buffer: bool,
        max_task_size: usize,
        options: FlusherOptions,
    ) -> Self {
        let flusher_id = NEXT_FLUSHER_ID.fetch_add(1, Ordering::Relaxed);
        let flusher_name = format!("s3Flusher@{flusher_id}");
        let name_ref = flusher_name.clone();
        let io_error_handler: IoErrorHandler = Arc::new(move |err, status| {
            error!(
                flusher = %name_ref,
                reason = %status,
                error = %err,
                "S3Flusher write failed"
            );
        });
        let core = FlusherCore::new(
            flusher_name,
            worker_source.into(),
            s3_flusher_threads,
            max_components,
            None,
            "S3".to_string(),
            reuse_copy_buffer,
            max_task_size,
            WorkerSource::FLUSH_S3_DATA_TIME,
            options,
            io_error_handler,
        );
        Self { flusher_id, core }
    }

    #[inline]
    pub fn pooled_buffer_count(&self) -> usize {
        self.core.pooled_buffer_count()
    }
}

impl Flusher for S3Flusher {
    fn worker_source(&self) -> &AbstractSource {
        self.core.state.worker_source.as_abstract()
    }

    fn thread_count(&self) -> usize {
        self.core.state.thread_count
    }

    fn max_components(&self) -> usize {
        self.core.state.max_components
    }

    fn max_task_size(&self) -> usize {
        self.core.state.max_task_size
    }

    fn mount_point(&self) -> &str {
        "S3"
    }

    fn get_worker_index(&self) -> usize {
        self.core.get_worker_index()
    }

    fn take_buffer(&self) -> FlushBuffer {
        self.core.take_buffer()
    }

    fn return_buffer(&self, buffer: FlushBuffer, keep_buffer: bool) {
        self.core.return_buffer(buffer, keep_buffer);
    }

    fn try_add_task(
        &self,
        task: Box<dyn FlushTask>,
        timeout: Duration,
        worker_index: usize,
    ) -> Result<(), Box<dyn FlushTask>> {
        self.core.try_add_task(task, timeout, worker_index)
    }

    fn process_io_exception(&self, err: &io::Error, device_error_type: DiskStatus) {
        (self.core.state.io_error_handler)(err, device_error_type);
    }

    fn get_flush_time_metric(&self) -> &'static str {
        WorkerSource::FLUSH_S3_DATA_TIME
    }

    fn last_begin_flush_time(&self, worker_index: usize) -> Option<i64> {
        self.core.last_begin_flush_time(worker_index)
    }

    fn pending_tasks(&self) -> usize {
        self.core.pending_tasks()
    }

    fn queue_size(&self, worker_index: usize) -> Option<usize> {
        self.core.queue_size(worker_index)
    }

    fn queue_capacity(&self) -> usize {
        self.core.queue_capacity()
    }

    fn is_stopped(&self) -> bool {
        self.core.is_stopped()
    }

    fn stop(&self) {
        self.core.stop();
    }
}

/// Asynchronous OSS flusher with bounded per-worker queues and optional reusable copy buffers.
///
/// Mirrors `OssFlusher` (`Flusher.scala`).
pub struct OssFlusher {
    flusher_id: u64,
    core: FlusherCore,
}

impl fmt::Debug for OssFlusher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OssFlusher")
            .field("flusher_id", &self.flusher_id)
            .field("thread_count", &self.thread_count())
            .finish()
    }
}

impl fmt::Display for OssFlusher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ossFlusher@{}", self.flusher_id)
    }
}

impl OssFlusher {
    pub fn new(
        worker_source: impl Into<MetricsSource>,
        oss_flusher_threads: usize,
        max_components: usize,
        reuse_copy_buffer: bool,
        max_task_size: usize,
    ) -> Self {
        Self::with_options(
            worker_source,
            oss_flusher_threads,
            max_components,
            reuse_copy_buffer,
            max_task_size,
            FlusherOptions::default(),
        )
    }

    pub fn with_options(
        worker_source: impl Into<MetricsSource>,
        oss_flusher_threads: usize,
        max_components: usize,
        reuse_copy_buffer: bool,
        max_task_size: usize,
        options: FlusherOptions,
    ) -> Self {
        let flusher_id = NEXT_FLUSHER_ID.fetch_add(1, Ordering::Relaxed);
        let flusher_name = format!("ossFlusher@{flusher_id}");
        let name_ref = flusher_name.clone();
        let io_error_handler: IoErrorHandler = Arc::new(move |err, status| {
            error!(
                flusher = %name_ref,
                reason = %status,
                error = %err,
                "OssFlusher write failed"
            );
        });
        let core = FlusherCore::new(
            flusher_name,
            worker_source.into(),
            oss_flusher_threads,
            max_components,
            None,
            "OSS".to_string(),
            reuse_copy_buffer,
            max_task_size,
            WorkerSource::FLUSH_OSS_DATA_TIME,
            options,
            io_error_handler,
        );
        Self { flusher_id, core }
    }

    #[inline]
    pub fn pooled_buffer_count(&self) -> usize {
        self.core.pooled_buffer_count()
    }
}

impl Flusher for OssFlusher {
    fn worker_source(&self) -> &AbstractSource {
        self.core.state.worker_source.as_abstract()
    }

    fn thread_count(&self) -> usize {
        self.core.state.thread_count
    }

    fn max_components(&self) -> usize {
        self.core.state.max_components
    }

    fn max_task_size(&self) -> usize {
        self.core.state.max_task_size
    }

    fn mount_point(&self) -> &str {
        "OSS"
    }

    fn get_worker_index(&self) -> usize {
        self.core.get_worker_index()
    }

    fn take_buffer(&self) -> FlushBuffer {
        self.core.take_buffer()
    }

    fn return_buffer(&self, buffer: FlushBuffer, keep_buffer: bool) {
        self.core.return_buffer(buffer, keep_buffer);
    }

    fn try_add_task(
        &self,
        task: Box<dyn FlushTask>,
        timeout: Duration,
        worker_index: usize,
    ) -> Result<(), Box<dyn FlushTask>> {
        self.core.try_add_task(task, timeout, worker_index)
    }

    fn process_io_exception(&self, err: &io::Error, device_error_type: DiskStatus) {
        (self.core.state.io_error_handler)(err, device_error_type);
    }

    fn get_flush_time_metric(&self) -> &'static str {
        WorkerSource::FLUSH_OSS_DATA_TIME
    }

    fn last_begin_flush_time(&self, worker_index: usize) -> Option<i64> {
        self.core.last_begin_flush_time(worker_index)
    }

    fn pending_tasks(&self) -> usize {
        self.core.pending_tasks()
    }

    fn queue_size(&self, worker_index: usize) -> Option<usize> {
        self.core.queue_size(worker_index)
    }

    fn queue_capacity(&self) -> usize {
        self.core.queue_capacity()
    }

    fn is_stopped(&self) -> bool {
        self.core.is_stopped()
    }

    fn stop(&self) {
        self.core.stop();
    }
}

// ============================================================================
// Unit Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::memory::MemoryManagerOptions;
    use crate::storage::remote::RemoteStorageError;
    use std::sync::Barrier;
    use tempfile::TempDir;

    #[derive(Debug, Default)]
    struct RecordingObserver {
        errors: Mutex<Vec<(String, DiskStatus)>>,
        non_critical_errors: Mutex<Vec<(String, DiskStatus)>>,
        healthy: Mutex<Vec<String>>,
        high_usage: Mutex<Vec<String>>,
    }

    impl DeviceObserver for RecordingObserver {
        fn notify_error(&self, mount_point: &str, disk_status: DiskStatus) {
            self.errors
                .lock()
                .push((mount_point.to_string(), disk_status));
        }

        fn notify_non_critical_error(&self, mount_point: &str, disk_status: DiskStatus) {
            self.non_critical_errors
                .lock()
                .push((mount_point.to_string(), disk_status));
        }

        fn notify_healthy(&self, mount_point: &str) {
            self.healthy.lock().push(mount_point.to_string());
        }

        fn notify_high_disk_usage(&self, mount_point: &str) {
            self.high_usage.lock().push(mount_point.to_string());
        }
    }

    struct SelfRemovingObserver {
        device: Arc<ObservedDevice>,
        removed: AtomicBool,
        id: Mutex<Option<ObserverId>>,
    }

    impl DeviceObserver for SelfRemovingObserver {
        fn notify_error(&self, _mount_point: &str, _disk_status: DiskStatus) {
            if let Some(id) = self.id.lock().take() {
                self.removed
                    .store(self.device.remove_observer_by_id(id), Ordering::SeqCst);
            }
        }
    }

    struct MockDiskProbe {
        usage: Mutex<HashMap<String, DiskUsageInfo>>,
        high_usage: Mutex<HashMap<String, Result<bool, String>>>,
        rw_error: Mutex<HashMap<PathBuf, bool>>,
    }

    impl MockDiskProbe {
        fn new() -> Self {
            Self {
                usage: Mutex::new(HashMap::new()),
                high_usage: Mutex::new(HashMap::new()),
                rw_error: Mutex::new(HashMap::new()),
            }
        }

        fn set_usage(&self, mount: &str, info: DiskUsageInfo) {
            self.usage.lock().insert(mount.to_string(), info);
        }

        fn set_high_usage(&self, mount: &str, val: Result<bool, &str>) {
            self.high_usage
                .lock()
                .insert(mount.to_string(), val.map_err(|s| s.to_string()));
        }

        fn set_rw_error(&self, dir: &Path, err: bool) {
            self.rw_error.lock().insert(dir.to_path_buf(), err);
        }
    }

    impl DiskCheckProbe for MockDiskProbe {
        fn get_disk_usage(&self, mount_point: &str) -> Result<DiskUsageInfo, DiskCheckError> {
            self.usage
                .lock()
                .get(mount_point)
                .copied()
                .ok_or_else(|| DiskCheckError::CriticalFsError(format!("missing {mount_point}")))
        }

        fn check_high_disk_usage(
            &self,
            _conf: &CelebornConf,
            disk_info: &DiskInfo,
        ) -> Result<bool, DiskCheckError> {
            match self.high_usage.lock().get(&disk_info.mount_point) {
                Some(Ok(v)) => Ok(*v),
                Some(Err(msg)) => Err(DiskCheckError::CriticalFsError(msg.clone())),
                None => Ok(disk_info.actual_usable_space <= 0),
            }
        }

        fn check_read_write_error(&self, _conf: &CelebornConf, data_dir: &Path) -> bool {
            self.rw_error.lock().get(data_dir).copied().unwrap_or(false)
        }
    }

    struct MockConsumeObserver {
        consumed: AtomicI64,
    }

    impl MockConsumeObserver {
        fn new() -> Self {
            Self {
                consumed: AtomicI64::new(0),
            }
        }

        fn total(&self) -> i64 {
            self.consumed.load(Ordering::SeqCst)
        }
    }

    impl FlushConsumeObserver for MockConsumeObserver {
        fn consume_bytes(&self, num_bytes: i64) {
            self.consumed.fetch_add(num_bytes, Ordering::SeqCst);
        }
    }

    struct MockDfsSink {
        writes: Mutex<Vec<Bytes>>,
        fail_msg: Mutex<Option<String>>,
    }

    impl MockDfsSink {
        fn new() -> Self {
            Self {
                writes: Mutex::new(Vec::new()),
                fail_msg: Mutex::new(None),
            }
        }

        fn set_failure(&self, msg: Option<&str>) {
            *self.fail_msg.lock() = msg.map(str::to_string);
        }

        fn written_bytes(&self) -> Vec<u8> {
            let guard = self.writes.lock();
            let mut out = Vec::new();
            for chunk in guard.iter() {
                out.extend_from_slice(chunk);
            }
            out
        }
    }

    impl DfsFlushSink for MockDfsSink {
        fn write_bytes(&self, data: Bytes) -> BoxFuture<'_, RemoteStorageResult<usize>> {
            Box::pin(async move {
                if let Some(msg) = self.fail_msg.lock().clone() {
                    return Err(RemoteStorageError::Io(io::Error::other(msg)));
                }
                let len = data.len();
                self.writes.lock().push(data);
                Ok(len)
            })
        }
    }

    struct MockMultipartUploader {
        parts: Mutex<Vec<(i32, bool, Bytes)>>,
        fail_msg: Mutex<Option<String>>,
    }

    impl MockMultipartUploader {
        fn new() -> Self {
            Self {
                parts: Mutex::new(Vec::new()),
                fail_msg: Mutex::new(None),
            }
        }

        fn set_failure(&self, msg: Option<&str>) {
            *self.fail_msg.lock() = msg.map(str::to_string);
        }
    }

    impl MultipartUploadHandler for MockMultipartUploader {
        fn start_upload(&self) -> BoxFuture<'_, RemoteStorageResult<()>> {
            Box::pin(async { Ok(()) })
        }

        fn put_part(
            &self,
            data: Bytes,
            part_number: i32,
            final_flush: bool,
        ) -> BoxFuture<'_, RemoteStorageResult<()>> {
            Box::pin(async move {
                if let Some(msg) = self.fail_msg.lock().clone() {
                    return Err(RemoteStorageError::Io(io::Error::other(msg)));
                }
                self.parts.lock().push((part_number, final_flush, data));
                Ok(())
            })
        }

        fn complete(&self) -> BoxFuture<'_, RemoteStorageResult<()>> {
            Box::pin(async { Ok(()) })
        }

        fn abort(&self) -> BoxFuture<'_, RemoteStorageResult<()>> {
            Box::pin(async { Ok(()) })
        }

        fn close(&self) {}
    }

    struct BlockingFlushTask {
        buffer: FlushBuffer,
        notifier: Arc<FlushNotifier>,
        entered: Arc<Barrier>,
        release: Arc<Barrier>,
        fail: bool,
    }

    impl FlushTask for BlockingFlushTask {
        fn buffer(&self) -> &FlushBuffer {
            &self.buffer
        }

        fn take_buffer(&mut self) -> FlushBuffer {
            std::mem::take(&mut self.buffer)
        }

        fn notifier(&self) -> &Arc<FlushNotifier> {
            &self.notifier
        }

        fn keep_buffer(&self) -> bool {
            true
        }

        fn flush(&mut self, _copy_bytes: &mut Vec<u8>) -> io::Result<()> {
            self.entered.wait();
            self.release.wait();
            if self.fail {
                Err(io::Error::other("injected flush failure"))
            } else {
                Ok(())
            }
        }
    }

    struct FailingFlushTask {
        buffer: FlushBuffer,
        notifier: Arc<FlushNotifier>,
        ran: Arc<AtomicBool>,
        error_msg: Option<String>,
    }

    impl FlushTask for FailingFlushTask {
        fn buffer(&self) -> &FlushBuffer {
            &self.buffer
        }

        fn take_buffer(&mut self) -> FlushBuffer {
            std::mem::take(&mut self.buffer)
        }

        fn notifier(&self) -> &Arc<FlushNotifier> {
            &self.notifier
        }

        fn keep_buffer(&self) -> bool {
            true
        }

        fn flush(&mut self, _copy_bytes: &mut Vec<u8>) -> io::Result<()> {
            self.ran.store(true, Ordering::SeqCst);
            if let Some(ref msg) = self.error_msg {
                Err(io::Error::other(msg.clone()))
            } else {
                Ok(())
            }
        }
    }

    fn make_worker_source(conf: &CelebornConf) -> Arc<WorkerSource> {
        Arc::new(WorkerSource::new(conf))
    }

    fn make_test_memory_manager(conf: &CelebornConf) -> Arc<MemoryManager> {
        MemoryManager::with_options(
            conf,
            MemoryManagerOptions {
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .expect("init test MemoryManager")
    }

    #[test]
    fn test_flush_notifier_lifecycle_and_error() {
        let notifier = FlushNotifier::new();
        assert_eq!(notifier.num_pending_flushes(), 0);
        assert!(!notifier.has_exception());
        assert!(notifier.check_exception().is_ok());
        assert!(notifier.wait_all_flushes_done(Duration::from_millis(10)));

        assert_eq!(notifier.inc_pending_flushes(), 1);
        assert_eq!(notifier.inc_pending_flushes(), 2);
        assert!(!notifier.wait_all_flushes_done(Duration::from_millis(15)));

        assert_eq!(notifier.dec_pending_flushes(), 1);
        assert_eq!(notifier.dec_pending_flushes(), 0);
        assert!(notifier.wait_all_flushes_done(Duration::from_millis(50)));

        notifier.set_exception(io::Error::new(io::ErrorKind::BrokenPipe, "disk failed"));
        assert!(notifier.has_exception());
        let err = notifier.check_exception().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::BrokenPipe);
        assert!(err.to_string().contains("disk failed"));
    }

    #[test]
    fn test_observed_device_io_hang_detection() {
        let tmp = TempDir::new().unwrap();
        let dev_dir = tmp.path().join("nvme0n1");
        std::fs::create_dir_all(&dev_dir).unwrap();
        let stat_file = dev_dir.join("stat");
        let inflight_file = dev_dir.join("inflight");

        let conf = CelebornConf::new();
        conf.set(
            "celeborn.worker.monitor.disk.sys.block.dir",
            tmp.path().to_string_lossy(),
        )
        .unwrap();
        let source = make_worker_source(&conf);

        let mut dev = DeviceInfo::new("nvme0n1");
        dev.device_stat_available = true;
        let disk = DiskInfo::new("/mnt/disk1", 1024 * 1024, 0, 0, 0);
        dev.add_disk_info(disk);

        let observed = ObservedDevice::new(dev, &HashMap::new(), &conf, source);

        // First sample initializes baseline -> false
        std::fs::write(&stat_file, "100 0 0 0 200 0 0 0 0 0 0\n").unwrap();
        std::fs::write(&inflight_file, "2 0\n").unwrap();
        assert!(!observed.io_hang());

        // Same readComplete (100) and readInflight >= last (3 >= 2, last > 0) -> read hang!
        std::fs::write(&stat_file, "100 0 0 0 205 0 0 0 0 0 0\n").unwrap();
        std::fs::write(&inflight_file, "3 0\n").unwrap();
        assert!(observed.io_hang());

        // Progressing readComplete and writeComplete -> healthy (false)
        std::fs::write(&stat_file, "105 0 0 0 210 0 0 0 0 0 0\n").unwrap();
        std::fs::write(&inflight_file, "0 4\n").unwrap();
        assert!(!observed.io_hang());

        // Same writeComplete (210) and writeInflight >= last (4 >= 4, last > 0) -> write hang!
        std::fs::write(&stat_file, "106 0 0 0 210 0 0 0 0 0 0\n").unwrap();
        std::fs::write(&inflight_file, "0 4\n").unwrap();
        assert!(observed.io_hang());

        // Progressing with 0 inflight -> healthy
        std::fs::write(&stat_file, "106 0 0 0 215 0 0 0 0 0 0\n").unwrap();
        std::fs::write(&inflight_file, "0 0\n").unwrap();
        assert!(!observed.io_hang());
    }

    #[test]
    fn test_observed_device_self_removing_observer_no_deadlock() {
        let conf = CelebornConf::new();
        let source = make_worker_source(&conf);
        let mut dev = DeviceInfo::new("vda");
        let shared = Arc::new(RwLock::new(DiskInfo::new("/mnt/disk1", 1024, 0, 0, 0)));
        dev.add_disk_info(shared.read().clone());
        let mut map = HashMap::new();
        map.insert("/mnt/disk1".to_string(), Arc::clone(&shared));

        let observed = Arc::new(ObservedDevice::new(dev, &map, &conf, source));
        let self_rem = Arc::new(SelfRemovingObserver {
            device: Arc::clone(&observed),
            removed: AtomicBool::new(false),
            id: Mutex::new(None),
        });
        let id = observed.add_observer(Arc::clone(&self_rem) as Arc<dyn DeviceObserver>);
        *self_rem.id.lock() = Some(id);
        assert_eq!(observed.observer_count(), 1);

        observed.notify_observers_on_error(&["/mnt/disk1".to_string()], DiskStatus::CriticalError);
        assert!(self_rem.removed.load(Ordering::SeqCst));
        assert_eq!(observed.observer_count(), 0);
        assert_eq!(shared.read().status, DiskStatus::CriticalError);
    }

    #[test]
    fn test_device_monitor_status_transitions_expiration_and_gauges() {
        let conf = CelebornConf::new();
        conf.set("celeborn.worker.monitor.disk.notifyError.threshold", "2")
            .unwrap();
        conf.set(
            "celeborn.worker.monitor.disk.notifyError.expireTimeout",
            "1000ms",
        )
        .unwrap();
        conf.set(
            "celeborn.worker.monitor.disk.checkList",
            "readwrite,diskusage",
        )
        .unwrap();
        let source = make_worker_source(&conf);

        let now = Arc::new(AtomicI64::new(10_000));
        let now_clone = Arc::clone(&now);
        let clock: ClockFn = Arc::new(move || now_clone.load(Ordering::SeqCst));

        let data_dir = PathBuf::from("/mnt/disk1/celeborn");
        let mut disk = DiskInfo::with_dirs_and_metrics(
            "/mnt/disk1",
            vec![data_dir.clone()],
            Some("vdb".to_string()),
            16,
            1,
            1,
        );
        disk.total_space = 100_000;
        disk.actual_usable_space = 80_000;
        let shared_disk = Arc::new(RwLock::new(disk.clone()));

        let mut dev = DeviceInfo::new("vdb");
        dev.device_stat_available = false;
        dev.add_disk_info(disk);

        let mut device_infos = HashMap::new();
        device_infos.insert("vdb".to_string(), dev);
        let mut disk_infos = HashMap::new();
        disk_infos.insert("/mnt/disk1".to_string(), Arc::clone(&shared_disk));

        let probe = Arc::new(MockDiskProbe::new());
        probe.set_usage(
            "/mnt/disk1",
            DiskUsageInfo {
                total_space: 200_000,
                free_space: 150_000,
                used_space: 50_000,
                used_percent: 25,
            },
        );
        probe.set_high_usage("/mnt/disk1", Ok(false));
        probe.set_rw_error(&data_dir, false);

        let observer = Arc::new(RecordingObserver::default());
        let monitor = LocalDeviceMonitor::with_probe_and_clock(
            conf,
            Arc::clone(&observer) as Arc<dyn DeviceObserver>,
            device_infos,
            disk_infos,
            Arc::clone(&source),
            Arc::clone(&probe) as Arc<dyn DiskCheckProbe>,
            clock,
        );

        // Verify per-device capacity gauges were registered.
        let mut dev_labels = Labels::new();
        dev_labels.insert("device".to_string(), "vdb".to_string());
        assert!(source.gauge_exists(WorkerSource::DEVICE_OS_TOTAL_CAPACITY, &dev_labels));
        assert!(source.gauge_exists(WorkerSource::DEVICE_OS_FREE_CAPACITY, &dev_labels));
        assert!(source.gauge_exists(WorkerSource::DEVICE_CELEBORN_TOTAL_CAPACITY, &dev_labels));
        assert!(source.gauge_exists(WorkerSource::DEVICE_CELEBORN_FREE_CAPACITY, &dev_labels));

        // 1. High disk usage transition
        probe.set_high_usage("/mnt/disk1", Ok(true));
        monitor.check_once();
        assert_eq!(shared_disk.read().status, DiskStatus::HighDiskUsage);
        assert_eq!(observer.high_usage.lock().as_slice(), &["/mnt/disk1"]);

        // 2. Recover to healthy
        probe.set_high_usage("/mnt/disk1", Ok(false));
        monitor.check_once();
        assert_eq!(shared_disk.read().status, DiskStatus::Healthy);
        assert_eq!(observer.healthy.lock().len(), 1);

        // 3. Read/write failure -> non-critical error #1 (<= threshold 2)
        probe.set_rw_error(&data_dir, true);
        monitor.check_once();
        assert_eq!(shared_disk.read().status, DiskStatus::ReadOrWriteFailure);
        assert_eq!(observer.non_critical_errors.lock().len(), 1);
        assert!(source.gauge_exists("Device_vdb_ReadOrWriteFailure_Count", &Labels::new()));

        // 4. Second & third non-critical errors -> exceeds threshold (3 > 2) -> CRITICAL_ERROR!
        monitor.report_non_critical_error(
            "/mnt/disk1",
            &io::Error::other("io err 2"),
            DiskStatus::ReadOrWriteFailure,
        );
        monitor.report_non_critical_error(
            "/mnt/disk1",
            &io::Error::other("io err 3"),
            DiskStatus::ReadOrWriteFailure,
        );
        monitor.check_once();
        assert_eq!(shared_disk.read().status, DiskStatus::CriticalError);
        assert_eq!(
            observer.errors.lock().as_slice(),
            &[("/mnt/disk1".to_string(), DiskStatus::CriticalError)]
        );

        // 5. Advance clock past expireTimeout (1000ms) & fix read/write -> errors expire -> Healthy!
        now.fetch_add(2_000, Ordering::SeqCst);
        probe.set_rw_error(&data_dir, false);
        monitor.check_once();
        assert_eq!(shared_disk.read().status, DiskStatus::Healthy);
        assert_eq!(
            monitor
                .observed_device("vdb")
                .unwrap()
                .non_critical_error_count(),
            0
        );

        // 6. Critical filesystem exception during high_disk_usage check -> CRITICAL_ERROR!
        probe.set_high_usage("/mnt/disk1", Err("FileSystemException: stale mount"));
        monitor.check_once();
        assert_eq!(shared_disk.read().status, DiskStatus::CriticalError);
        assert_eq!(observer.errors.lock().len(), 2);

        monitor.close();
        assert!(monitor.is_closed());
    }

    #[test]
    fn test_real_system_disk_usage_and_read_write_probe() {
        let tmp = TempDir::new().unwrap();
        let conf = CelebornConf::new();

        let usage = get_disk_usage_infos(tmp.path().to_str().unwrap()).unwrap();
        assert!(usage.total_space > 0);
        assert!(usage.free_space >= 0);

        // Read/write check on writable temp dir succeeds (false = no error)
        assert!(!read_write_error(&conf, tmp.path()));
        // Verify probe file was cleaned up
        let remaining: Vec<_> = std::fs::read_dir(tmp.path()).unwrap().collect();
        assert!(remaining.is_empty());

        // Non-existent mount point yields CriticalFsError
        let missing = tmp.path().join("does-not-exist-mount");
        let err = get_disk_usage_infos(missing.to_str().unwrap()).unwrap_err();
        assert!(matches!(err, DiskCheckError::CriticalFsError(_)));
    }

    #[test]
    fn test_local_flusher_gather_and_non_gather_and_metrics() {
        let tmp = TempDir::new().unwrap();
        let conf = CelebornConf::new();
        let source = make_worker_source(&conf);
        let mm = make_test_memory_manager(&conf);
        let consume = Arc::new(MockConsumeObserver::new());

        let disk = DiskInfo::with_dirs_and_metrics(
            "/mnt/disk1",
            vec![tmp.path().to_path_buf()],
            Some("nvme0n1".to_string()),
            8,
            1,
            1,
        );
        let shared_disk = Arc::new(RwLock::new(disk));

        let flusher = LocalFlusher::with_options(
            Arc::clone(&source),
            empty_device_monitor(),
            2,
            64,
            "/mnt/disk1",
            StorageType::Ssd,
            Some(FlushTimeMetric::Disk(Arc::clone(&shared_disk))),
            256 * 1024,
            FlusherOptions {
                queue_capacity: 16,
                buffer_pool_capacity: 8,
                memory_manager: Some(Arc::clone(&mm)),
                consume_observer: Some(Arc::clone(&consume) as Arc<dyn FlushConsumeObserver>),
            },
        );

        // Queue size gauges registered per thread
        for idx in 0..2 {
            let mut labels = Labels::new();
            labels.insert("mountpoint".to_string(), format!("/mnt/disk1-{idx}"));
            assert!(source.gauge_exists(WorkerSource::FLUSH_WORKING_QUEUE_SIZE, &labels));
        }

        // Round-robin worker index
        let idx1 = flusher.get_worker_index();
        let idx2 = flusher.get_worker_index();
        assert_ne!(idx1, idx2);

        // Flush with gather_api_enabled = true and false into two files
        for gather in [true, false] {
            let file_path = tmp.path().join(format!("part_gather_{gather}.dat"));
            let file = Arc::new(
                File::options()
                    .create(true)
                    .write(true)
                    .truncate(true)
                    .open(&file_path)
                    .unwrap(),
            );
            let notifier = Arc::new(FlushNotifier::new());
            let mut buf = flusher.take_buffer();
            buf.add_component(Bytes::from_static(b"hello "));
            buf.add_component(Bytes::from_static(b"celeborn "));
            buf.add_component(Bytes::from_static(b"worker!"));
            let len = buf.readable_bytes() as i64;
            mm.increment_disk_buffer(len);

            notifier.inc_pending_flushes();
            let task = LocalFlushTask::new(
                buf,
                Arc::clone(&file),
                Arc::clone(&notifier),
                true,
                Arc::clone(&source),
                gather,
            );
            assert!(flusher.add_task(Box::new(task), Duration::from_secs(2), idx1));
            assert!(notifier.wait_and_check(Duration::from_secs(5)).unwrap());
            assert_eq!(
                std::fs::read(&file_path).unwrap(),
                b"hello celeborn worker!"
            );
        }

        assert_eq!(mm.get_disk_buffer_counter(), 0);
        assert_eq!(consume.total(), 44);
        assert_eq!(source.get_counter_count(WorkerSource::LOCAL_FLUSH_COUNT), 2);
        assert_eq!(source.get_counter_count(WorkerSource::LOCAL_FLUSH_SIZE), 44);
        assert!(flusher.pooled_buffer_count() >= 1);

        // Flush time was recorded into DiskInfo's TimeWindow
        shared_disk.write().update_flush_time();
        assert!(shared_disk.read().avg_flush_time > 0);

        flusher.stop();
        assert!(flusher.is_stopped());
    }

    #[test]
    fn test_map_partition_flush_task_writes_data_and_index() {
        let tmp = TempDir::new().unwrap();
        let conf = CelebornConf::new();
        let source = make_worker_source(&conf);

        let data_path = tmp.path().join("map_part.data");
        let index_path = tmp.path().join("map_part.index");
        let data_file = Arc::new(
            File::options()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&data_path)
                .unwrap(),
        );
        let index_file = Arc::new(
            File::options()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&index_path)
                .unwrap(),
        );

        let flusher = LocalFlusher::new(
            Arc::clone(&source),
            empty_device_monitor(),
            1,
            16,
            "/mnt/map1",
            StorageType::Hdd,
            None,
            64 * 1024,
        );

        let callback_bytes = Arc::new(AtomicUsize::new(0));
        let cb_ref = Arc::clone(&callback_bytes);
        let notifier = Arc::new(FlushNotifier::new());
        let mut buf = flusher.take_buffer();
        buf.add_component(Bytes::from_static(b"subpart-0-bytes"));
        buf.add_component(Bytes::from_static(b"subpart-1-bytes"));

        let mut index_payload = Vec::new();
        index_payload.extend_from_slice(&0_u64.to_be_bytes());
        index_payload.extend_from_slice(&15_u64.to_be_bytes());
        index_payload.extend_from_slice(&15_u64.to_be_bytes());
        index_payload.extend_from_slice(&15_u64.to_be_bytes());

        notifier.inc_pending_flushes();
        let task = MapPartitionFlushTask::new(
            buf,
            data_file,
            Arc::clone(&notifier),
            true,
            Arc::clone(&source),
            true,
        )
        .with_index_flush(index_file, Bytes::from(index_payload.clone()))
        .with_force_sync(true)
        .with_on_flushed(move |n| {
            cb_ref.store(n, Ordering::SeqCst);
        });

        assert!(flusher.add_task(Box::new(task), Duration::from_secs(2), 0));
        assert!(notifier.wait_and_check(Duration::from_secs(5)).unwrap());
        assert_eq!(
            std::fs::read(&data_path).unwrap(),
            b"subpart-0-bytessubpart-1-bytes"
        );
        assert_eq!(std::fs::read(&index_path).unwrap(), index_payload);
        assert_eq!(callback_bytes.load(Ordering::SeqCst), 30);

        flusher.stop();
    }

    #[test]
    fn test_flusher_bounded_queue_backpressure_and_last_begin_flush_time() {
        let conf = CelebornConf::new();
        let source = make_worker_source(&conf);
        let flusher = LocalFlusher::with_options(
            source,
            empty_device_monitor(),
            1,
            8,
            "/mnt/bounded",
            StorageType::Ssd,
            None,
            4096,
            FlusherOptions {
                queue_capacity: 1,
                buffer_pool_capacity: 4,
                memory_manager: None,
                consume_observer: None,
            },
        );
        assert_eq!(flusher.queue_capacity(), 1);
        assert_eq!(flusher.last_begin_flush_time(0), Some(-1));

        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let notifier = Arc::new(FlushNotifier::new());

        // Task 1 occupies the single worker thread.
        notifier.inc_pending_flushes();
        let t1 = BlockingFlushTask {
            buffer: FlushBuffer::from(Bytes::from_static(b"t1")),
            notifier: Arc::clone(&notifier),
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
            fail: false,
        };
        assert!(flusher.add_task(Box::new(t1), Duration::from_secs(1), 0));
        entered.wait();

        // Worker is mid-flush -> last_begin_flush_time > 0
        assert!(flusher.last_begin_flush_time(0).unwrap() > 0);

        // Task 2 fills the bounded queue (capacity = 1).
        notifier.inc_pending_flushes();
        let t2 = FailingFlushTask {
            buffer: FlushBuffer::from(Bytes::from_static(b"t2")),
            notifier: Arc::clone(&notifier),
            ran: Arc::new(AtomicBool::new(false)),
            error_msg: None,
        };
        assert!(flusher.add_task(Box::new(t2), Duration::from_secs(1), 0));
        assert_eq!(flusher.queue_size(0), Some(1));

        // Task 3 must time out because queue is bounded at capacity 1!
        let t3 = FailingFlushTask {
            buffer: FlushBuffer::from(Bytes::from_static(b"t3")),
            notifier: Arc::clone(&notifier),
            ran: Arc::new(AtomicBool::new(false)),
            error_msg: None,
        };
        assert!(!flusher.add_task(Box::new(t3), Duration::from_millis(30), 0));

        // Unblock task 1 -> both task 1 and task 2 finish cleanly.
        release.wait();
        assert!(notifier.wait_and_check(Duration::from_secs(5)).unwrap());
        assert_eq!(flusher.last_begin_flush_time(0), Some(-1));
        assert_eq!(flusher.pending_tasks(), 0);

        flusher.stop();
    }

    #[test]
    fn test_local_flusher_default_queue_accepts_burst_beyond_1024_without_blocking() {
        let conf = CelebornConf::new();
        let source = make_worker_source(&conf);
        let flusher = LocalFlusher::new(
            source,
            empty_device_monitor(),
            1,
            8,
            "/mnt/default-burst",
            StorageType::Ssd,
            None,
            4096,
        );
        assert_eq!(flusher.queue_capacity(), DEFAULT_FLUSH_QUEUE_CAPACITY);

        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let notifier = Arc::new(FlushNotifier::new());

        // Block the single worker thread so subsequent tasks accumulate in the queue.
        notifier.inc_pending_flushes();
        let blocker = BlockingFlushTask {
            buffer: FlushBuffer::from(Bytes::from_static(b"b")),
            notifier: Arc::clone(&notifier),
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
            fail: false,
        };
        assert!(flusher.add_task(Box::new(blocker), Duration::from_secs(1), 0));
        entered.wait();

        // Enqueue 1,500 tasks (> old 1,024 ceiling) with Duration::ZERO timeout: must never block.
        let burst = 1_500usize;
        for _ in 0..burst {
            notifier.inc_pending_flushes();
            let t = FailingFlushTask {
                buffer: FlushBuffer::from(Bytes::from_static(b"x")),
                notifier: Arc::clone(&notifier),
                ran: Arc::new(AtomicBool::new(false)),
                error_msg: None,
            };
            assert!(flusher.add_task(Box::new(t), Duration::ZERO, 0));
        }
        assert_eq!(flusher.queue_size(0), Some(burst));

        release.wait();
        assert!(notifier.wait_and_check(Duration::from_secs(5)).unwrap());
        assert_eq!(flusher.pending_tasks(), 0);
        flusher.stop();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_bounded_flusher_offer_does_not_starve_tokio_multithread_runtime() {
        let conf = CelebornConf::new();
        let source = make_worker_source(&conf);
        let flusher = Arc::new(LocalFlusher::with_options(
            source,
            empty_device_monitor(),
            1,
            8,
            "/mnt/tokio-no-starve",
            StorageType::Ssd,
            None,
            4096,
            FlusherOptions {
                queue_capacity: 1,
                buffer_pool_capacity: 4,
                memory_manager: None,
                consume_observer: None,
            },
        ));

        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let notifier = Arc::new(FlushNotifier::new());

        notifier.inc_pending_flushes();
        let t1 = BlockingFlushTask {
            buffer: FlushBuffer::from(Bytes::from_static(b"t1")),
            notifier: Arc::clone(&notifier),
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
            fail: false,
        };
        assert!(flusher.add_task(Box::new(t1), Duration::from_secs(1), 0));
        entered.wait();

        notifier.inc_pending_flushes();
        let t2 = FailingFlushTask {
            buffer: FlushBuffer::from(Bytes::from_static(b"t2")),
            notifier: Arc::clone(&notifier),
            ran: Arc::new(AtomicBool::new(false)),
            error_msg: None,
        };
        assert!(flusher.add_task(Box::new(t2), Duration::from_secs(1), 0));

        // Spawn a sibling task on this 1-worker Tokio runtime that unblocks t1 after 30 ms.
        // Without `block_in_place`, offering t3 on the single Tokio worker would starve the
        // sibling task and time out; with `block_in_place`, the sibling runs and t3 succeeds.
        let release_clone = Arc::clone(&release);
        let unblocker = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            release_clone.wait();
        });

        notifier.inc_pending_flushes();
        let t3 = FailingFlushTask {
            buffer: FlushBuffer::from(Bytes::from_static(b"t3")),
            notifier: Arc::clone(&notifier),
            ran: Arc::new(AtomicBool::new(false)),
            error_msg: None,
        };
        assert!(flusher.add_task(Box::new(t3), Duration::from_secs(2), 0));
        unblocker.await.unwrap();
        assert!(notifier.wait_and_check(Duration::from_secs(5)).unwrap());
        flusher.stop();
    }

    #[test]
    fn test_flusher_error_propagates_to_device_monitor_and_skips_subsequent_tasks() {
        let conf = CelebornConf::new();
        let source = make_worker_source(&conf);
        let observer = Arc::new(RecordingObserver::default());
        let shared_disk = Arc::new(RwLock::new(DiskInfo::new("/mnt/errdisk", 1024, 0, 0, 0)));
        let mut dev = DeviceInfo::new("sdc");
        dev.device_stat_available = false;
        dev.add_disk_info(shared_disk.read().clone());

        let mut devices = HashMap::new();
        devices.insert("sdc".to_string(), dev);
        let mut disks = HashMap::new();
        disks.insert("/mnt/errdisk".to_string(), Arc::clone(&shared_disk));

        let monitor = Arc::new(LocalDeviceMonitor::with_probe_and_clock(
            conf,
            Arc::clone(&observer) as Arc<dyn DeviceObserver>,
            devices,
            disks,
            Arc::clone(&source),
            Arc::new(MockDiskProbe::new()),
            default_clock(),
        ));

        let flusher = LocalFlusher::new(
            Arc::clone(&source),
            Arc::clone(&monitor) as Arc<dyn DeviceMonitor>,
            1,
            8,
            "/mnt/errdisk",
            StorageType::Hdd,
            None,
            4096,
        );

        let notifier = Arc::new(FlushNotifier::new());
        let ran1 = Arc::new(AtomicBool::new(false));
        let ran2 = Arc::new(AtomicBool::new(false));

        notifier.inc_pending_flushes();
        let t1 = FailingFlushTask {
            buffer: FlushBuffer::from(Bytes::from_static(b"fail")),
            notifier: Arc::clone(&notifier),
            ran: Arc::clone(&ran1),
            error_msg: Some("EIO write error".to_string()),
        };
        notifier.inc_pending_flushes();
        let t2 = FailingFlushTask {
            buffer: FlushBuffer::from(Bytes::from_static(b"should-skip")),
            notifier: Arc::clone(&notifier),
            ran: Arc::clone(&ran2),
            error_msg: None,
        };

        assert!(flusher.add_task(Box::new(t1), Duration::from_secs(1), 0));
        assert!(flusher.add_task(Box::new(t2), Duration::from_secs(1), 0));
        assert!(notifier.wait_all_flushes_done(Duration::from_secs(5)));
        assert!(notifier.has_exception());
        assert!(ran1.load(Ordering::SeqCst));
        assert!(!ran2.load(Ordering::SeqCst));
        assert_eq!(shared_disk.read().status, DiskStatus::ReadOrWriteFailure);
        assert_eq!(
            observer.non_critical_errors.lock().as_slice(),
            &[("/mnt/errdisk".to_string(), DiskStatus::ReadOrWriteFailure)]
        );

        flusher.stop();
        monitor.close();
    }

    #[tokio::test]
    async fn test_hdfs_s3_and_oss_flushers_end_to_end() {
        let conf = CelebornConf::new();
        let source = make_worker_source(&conf);
        let mm = make_test_memory_manager(&conf);

        // 1. HdfsFlusher (DfsFlusher)
        let dfs_sink = Arc::new(MockDfsSink::new());
        let hdfs_flusher = DfsFlusher::with_options(
            Arc::clone(&source),
            2,
            16,
            true,
            16 * 1024,
            FlusherOptions {
                queue_capacity: 16,
                buffer_pool_capacity: 4,
                memory_manager: Some(Arc::clone(&mm)),
                consume_observer: None,
            },
        );
        let hdfs_notifier = Arc::new(FlushNotifier::new());
        let mut hbuf = hdfs_flusher.take_buffer();
        hbuf.add_component(Bytes::from_static(b"hdfs-part-1-"));
        hbuf.add_component(Bytes::from_static(b"hdfs-part-2"));
        mm.increment_disk_buffer(hbuf.readable_bytes() as i64);
        hdfs_notifier.inc_pending_flushes();
        let htask = HdfsFlushTask::with_sink(
            hbuf,
            Arc::clone(&dfs_sink) as Arc<dyn DfsFlushSink>,
            "/celeborn/app1/0/part0",
            Arc::clone(&hdfs_notifier),
            true,
            Arc::clone(&source),
        );
        let widx = hdfs_flusher.get_worker_index();
        assert!(hdfs_flusher.add_task(Box::new(htask), Duration::from_secs(2), widx));
        assert!(hdfs_notifier
            .wait_and_check(Duration::from_secs(5))
            .unwrap());
        assert_eq!(dfs_sink.written_bytes(), b"hdfs-part-1-hdfs-part-2");
        assert_eq!(source.get_counter_count(WorkerSource::HDFS_FLUSH_COUNT), 1);
        assert_eq!(source.get_counter_count(WorkerSource::HDFS_FLUSH_SIZE), 23);

        // 2. S3Flusher
        let s3_uploader = Arc::new(MockMultipartUploader::new());
        let s3_flusher = S3Flusher::with_options(
            Arc::clone(&source),
            2,
            16,
            true,
            16 * 1024,
            FlusherOptions {
                queue_capacity: 16,
                buffer_pool_capacity: 4,
                memory_manager: Some(Arc::clone(&mm)),
                consume_observer: None,
            },
        );
        let s3_notifier = Arc::new(FlushNotifier::new());
        let mut s3buf = s3_flusher.take_buffer();
        s3buf.add_component(Bytes::from_static(b"s3-chunk-a"));
        s3buf.add_component(Bytes::from_static(b"-s3-chunk-b"));
        mm.increment_disk_buffer(s3buf.readable_bytes() as i64);
        s3_notifier.inc_pending_flushes();
        let s3task = S3FlushTask::new(
            s3buf,
            Arc::clone(&s3_notifier),
            true,
            Arc::clone(&source),
            Arc::clone(&s3_uploader) as Arc<dyn MultipartUploadHandler>,
            1,
            true,
        );
        assert!(s3_flusher.add_task(Box::new(s3task), Duration::from_secs(2), 0));
        assert!(s3_notifier.wait_and_check(Duration::from_secs(5)).unwrap());
        let parts = s3_uploader.parts.lock().clone();
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].0, 1);
        assert!(parts[0].1);
        assert_eq!(parts[0].2, Bytes::from_static(b"s3-chunk-a-s3-chunk-b"));
        assert_eq!(source.get_counter_count(WorkerSource::S3_FLUSH_COUNT), 1);
        assert_eq!(source.get_counter_count(WorkerSource::S3_FLUSH_SIZE), 21);

        // 3. OssFlusher with error handling
        let oss_uploader = Arc::new(MockMultipartUploader::new());
        oss_uploader.set_failure(Some("oss 503 unavailable"));
        let oss_flusher = OssFlusher::new(Arc::clone(&source), 1, 8, false, 8192);
        let oss_notifier = Arc::new(FlushNotifier::new());
        oss_notifier.inc_pending_flushes();
        let osstask = OssFlushTask::new(
            FlushBuffer::from(Bytes::from_static(b"oss-data")),
            Arc::clone(&oss_notifier),
            false,
            Arc::clone(&source),
            Arc::clone(&oss_uploader) as Arc<dyn MultipartUploadHandler>,
            1,
            false,
        );
        assert!(oss_flusher.add_task(Box::new(osstask), Duration::from_secs(2), 0));
        assert!(oss_notifier.wait_all_flushes_done(Duration::from_secs(5)));
        assert!(oss_notifier.has_exception());
        assert!(oss_notifier
            .check_exception()
            .unwrap_err()
            .to_string()
            .contains("oss 503 unavailable"));

        // Verify all disk buffers were released back to 0.
        assert_eq!(mm.get_disk_buffer_counter(), 0);

        // Also test failing DFS sink propagates to notifier
        dfs_sink.set_failure(Some("hdfs datanode down"));
        let hdfs_err_notifier = Arc::new(FlushNotifier::new());
        hdfs_err_notifier.inc_pending_flushes();
        let err_task = HdfsFlushTask::with_sink(
            FlushBuffer::from(Bytes::from_static(b"fail")),
            Arc::clone(&dfs_sink) as Arc<dyn DfsFlushSink>,
            "/celeborn/fail",
            Arc::clone(&hdfs_err_notifier),
            true,
            Arc::clone(&source),
        );
        assert!(hdfs_flusher.add_task(Box::new(err_task), Duration::from_secs(2), 0));
        assert!(hdfs_err_notifier.wait_all_flushes_done(Duration::from_secs(5)));
        assert!(hdfs_err_notifier.has_exception());

        hdfs_flusher.stop();
        s3_flusher.stop();
        oss_flusher.stop();
    }

    #[test]
    fn test_device_monitor_background_loop_writer_registration_and_hysteresis() {
        let conf = CelebornConf::new();
        conf.set("celeborn.worker.monitor.disk.checkInterval", "20ms")
            .unwrap();
        conf.set("celeborn.worker.monitor.disk.notifyError.threshold", "4")
            .unwrap();
        conf.set(
            "celeborn.worker.monitor.disk.notifyError.expireTimeout",
            "500ms",
        )
        .unwrap();
        conf.set("celeborn.worker.monitor.disk.checkList", "diskusage")
            .unwrap();
        let source = make_worker_source(&conf);

        let now = Arc::new(AtomicI64::new(1_000));
        let now_ref = Arc::clone(&now);
        let clock: ClockFn = Arc::new(move || now_ref.load(Ordering::SeqCst));

        let shared_disk = Arc::new(RwLock::new(DiskInfo::new("/mnt/d1", 10_000, 0, 0, 0)));
        let mut dev = DeviceInfo::new("vdc");
        dev.device_stat_available = false;
        dev.add_disk_info(shared_disk.read().clone());
        let mut devices = HashMap::new();
        devices.insert("vdc".to_string(), dev);
        let mut disks = HashMap::new();
        disks.insert("/mnt/d1".to_string(), Arc::clone(&shared_disk));

        let probe = Arc::new(MockDiskProbe::new());
        probe.set_high_usage("/mnt/d1", Ok(false));

        let root_obs = Arc::new(RecordingObserver::default());
        let monitor = LocalDeviceMonitor::with_probe_and_clock(
            conf.clone(),
            Arc::clone(&root_obs) as Arc<dyn DeviceObserver>,
            devices,
            disks,
            Arc::clone(&source),
            probe,
            clock,
        );

        // Register a file writer observer under /mnt/d1/shuffle/part0
        let writer_obs = Arc::new(RecordingObserver::default());
        let writer_arc: Arc<dyn DeviceObserver> =
            Arc::clone(&writer_obs) as Arc<dyn DeviceObserver>;
        let writer_id = monitor
            .register_file_writer(Arc::clone(&writer_arc), "/mnt/d1/shuffle/part0")
            .expect("writer registered");

        // Record 3 non-critical errors (> 0.5 * 4 = 2, <= 4) -> hysteresis prevents Healthy recovery
        for _ in 0..3 {
            monitor.report_non_critical_error(
                "/mnt/d1",
                &io::Error::other("transient"),
                DiskStatus::ReadOrWriteFailure,
            );
        }
        assert_eq!(writer_obs.non_critical_errors.lock().len(), 3);
        monitor.check_once();
        assert_eq!(shared_disk.read().status, DiskStatus::ReadOrWriteFailure);
        assert!(writer_obs.healthy.lock().is_empty());

        // Start periodic background loop, expire errors, and verify transition back to Healthy
        now.fetch_add(1_000, Ordering::SeqCst);
        monitor.start_check();
        assert!(monitor.is_running());

        let deadline = Instant::now() + Duration::from_secs(2);
        while shared_disk.read().status != DiskStatus::Healthy && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(shared_disk.read().status, DiskStatus::Healthy);
        assert!(!writer_obs.healthy.lock().is_empty());

        // Unregister writer and close monitor cleanly
        monitor.unregister_file_writer_by_id("/mnt/d1/shuffle/part0", writer_id);
        monitor.close();
        assert!(monitor.is_closed());

        // Verify factory returns EmptyDeviceMonitor when disabled
        let disabled_conf = CelebornConf::new();
        disabled_conf
            .set("celeborn.worker.monitor.disk.enabled", "false")
            .unwrap();
        let empty = create_device_monitor(
            &disabled_conf,
            root_obs,
            HashMap::new(),
            HashMap::new(),
            source,
        );
        empty.start_check();
        empty.close();
    }

    #[test]
    fn test_flush_notifier_wait_and_check_aborts_immediately_on_exception() {
        let notifier = Arc::new(FlushNotifier::new());
        notifier.inc_pending_flushes();

        let n_clone = Arc::clone(&notifier);
        let setter = thread::spawn(move || {
            thread::sleep(Duration::from_millis(20));
            n_clone.set_exception(io::Error::other("injected flush failure"));
        });

        let start = Instant::now();
        let err = notifier
            .wait_and_check(Duration::from_secs(30))
            .expect_err("wait_and_check must fail fast on exception");
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "wait_and_check stalled instead of waking on exception: {:?}",
            start.elapsed()
        );
        assert!(err.to_string().contains("injected flush failure"));
        setter.join().unwrap();

        // Already-set exception must fail immediately even with pending flushes > 0.
        let start2 = Instant::now();
        let err2 = notifier
            .wait_and_check(Duration::from_secs(30))
            .expect_err("wait_and_check must immediately return existing exception");
        assert!(start2.elapsed() < Duration::from_millis(200));
        assert!(err2.to_string().contains("injected flush failure"));
    }

    #[test]
    fn test_try_add_task_returns_rejected_task_when_stopped() {
        let conf = CelebornConf::new();
        let source = make_worker_source(&conf);
        let mm = make_test_memory_manager(&conf);
        let flusher = HdfsFlusher::with_options(
            Arc::clone(&source),
            1,
            8,
            false,
            4096,
            FlusherOptions {
                memory_manager: Some(Arc::clone(&mm)),
                ..Default::default()
            },
        );
        flusher.stop();

        let notifier = Arc::new(FlushNotifier::new());
        let payload = Bytes::from_static(b"rejected-payload");
        mm.increment_disk_buffer(payload.len() as i64);
        notifier.inc_pending_flushes();

        let task = FailingFlushTask {
            buffer: FlushBuffer::from(payload),
            notifier: Arc::clone(&notifier),
            ran: Arc::new(AtomicBool::new(false)),
            error_msg: None,
        };
        let mut rejected = flusher
            .try_add_task(Box::new(task), Duration::from_millis(50), 0)
            .expect_err("stopped flusher must return rejected task");
        let buf = rejected.take_buffer();
        flusher.return_buffer(buf, rejected.keep_buffer());
        notifier.dec_pending_flushes();

        assert_eq!(mm.get_disk_buffer_counter(), 0);
        assert_eq!(notifier.num_pending_flushes(), 0);
    }

    #[test]
    fn test_return_buffer_falls_back_to_late_initialized_global_congestion_controller() {
        use crate::proto::domain::UserIdentifier;
        use crate::storage::congestion::{NoopMemoryUsageProvider, GLOBAL_SINGLETON_TEST_LOCK};

        let _guard = GLOBAL_SINGLETON_TEST_LOCK.lock();
        CongestionController::destroy();
        assert!(CongestionController::instance().is_none());

        let conf = CelebornConf::new();
        let source = make_worker_source(&conf);
        let mm = make_test_memory_manager(&conf);

        // Construct flusher BEFORE CongestionController::initialize (matching Worker.scala order).
        let flusher = HdfsFlusher::with_options(
            Arc::clone(&source),
            1,
            8,
            false,
            4096,
            FlusherOptions {
                memory_manager: Some(Arc::clone(&mm)),
                consume_observer: None,
                ..Default::default()
            },
        );

        // Initialize the global CongestionController after the flusher already exists.
        let cc = CongestionController::initialize(
            Arc::clone(&source),
            5,
            &conf,
            None,
            NoopMemoryUsageProvider::shared(),
        )
        .expect("initialize global congestion controller");
        let user = UserIdentifier::new("t1", "u1").unwrap();
        let user_ctx = cc.get_user_congestion_context(&user);
        user_ctx.update_produce_bytes(1024);

        let payload = Bytes::from(vec![0xAB; 4096]);
        mm.increment_disk_buffer(payload.len() as i64);
        flusher.return_buffer(FlushBuffer::from(payload), false);

        assert_eq!(mm.get_disk_buffer_counter(), 0);
        assert!(
            cc.consumed_buffer_status_hub().avg_bytes_per_sec() > 0,
            "FlusherState::return_buffer must report consumed bytes to late-initialized CongestionController::instance()"
        );
        assert!(
            cc.get_potential_consume_speed() > 0,
            "POTENTIAL_CONSUME_SPEED must reflect bytes consumed via global fallback"
        );

        // Explicit consume_observer still takes precedence over CongestionController::instance().
        let observed = Arc::new(AtomicI64::new(0));
        struct CountingObserver(Arc<AtomicI64>);
        impl FlushConsumeObserver for CountingObserver {
            fn consume_bytes(&self, bytes: i64) {
                self.0.fetch_add(bytes, Ordering::SeqCst);
            }
        }
        let explicit_flusher = HdfsFlusher::with_options(
            Arc::clone(&source),
            1,
            8,
            false,
            4096,
            FlusherOptions {
                memory_manager: Some(Arc::clone(&mm)),
                consume_observer: Some(Arc::new(CountingObserver(Arc::clone(&observed)))),
                ..Default::default()
            },
        );
        let before_cc = cc.consumed_buffer_status_hub().avg_bytes_per_sec();
        explicit_flusher.return_buffer(FlushBuffer::from(Bytes::from(vec![0xCD; 512])), false);
        assert_eq!(observed.load(Ordering::SeqCst), 512);
        assert_eq!(
            cc.consumed_buffer_status_hub().avg_bytes_per_sec(),
            before_cc
        );

        explicit_flusher.stop();
        flusher.stop();
        CongestionController::destroy();
    }

    struct DelayedDfsSink {
        writes: Mutex<Vec<Bytes>>,
    }

    impl DelayedDfsSink {
        fn new() -> Self {
            Self {
                writes: Mutex::new(Vec::new()),
            }
        }

        fn written_bytes(&self) -> Vec<u8> {
            self.writes
                .lock()
                .iter()
                .flat_map(|b| b.iter().copied())
                .collect()
        }
    }

    impl DfsFlushSink for DelayedDfsSink {
        fn write_bytes(&self, data: Bytes) -> BoxFuture<'_, RemoteStorageResult<usize>> {
            Box::pin(async move {
                tokio::time::sleep(Duration::from_millis(5)).await;
                let len = data.len();
                self.writes.lock().push(data);
                Ok(len)
            })
        }
    }

    struct DelayedMultipartUploader {
        parts: Mutex<Vec<(i32, bool, Bytes)>>,
    }

    impl DelayedMultipartUploader {
        fn new() -> Self {
            Self {
                parts: Mutex::new(Vec::new()),
            }
        }
    }

    impl MultipartUploadHandler for DelayedMultipartUploader {
        fn start_upload(&self) -> BoxFuture<'_, RemoteStorageResult<()>> {
            Box::pin(async {
                tokio::time::sleep(Duration::from_millis(5)).await;
                Ok(())
            })
        }

        fn put_part(
            &self,
            data: Bytes,
            part_number: i32,
            final_flush: bool,
        ) -> BoxFuture<'_, RemoteStorageResult<()>> {
            Box::pin(async move {
                tokio::time::sleep(Duration::from_millis(5)).await;
                self.parts.lock().push((part_number, final_flush, data));
                Ok(())
            })
        }

        fn complete(&self) -> BoxFuture<'_, RemoteStorageResult<()>> {
            Box::pin(async {
                tokio::time::sleep(Duration::from_millis(5)).await;
                Ok(())
            })
        }

        fn abort(&self) -> BoxFuture<'_, RemoteStorageResult<()>> {
            Box::pin(async { Ok(()) })
        }

        fn close(&self) {}
    }

    #[tokio::test]
    async fn test_block_on_remote_current_thread_runtime_no_panic_or_deadlock() {
        let handle = tokio::runtime::Handle::current();
        assert_eq!(
            handle.runtime_flavor(),
            tokio::runtime::RuntimeFlavor::CurrentThread
        );

        // 1. Direct calls on a CurrentThread Tokio runtime thread must bridge via thread::scope
        //    and run on a dedicated local current_thread runtime without panicking or deadlocking.
        let v1 = block_on_remote(Some(&handle), async {
            tokio::time::sleep(Duration::from_millis(5)).await;
            Ok(42usize)
        })
        .expect("block_on_remote with Some(CurrentThread) on Tokio thread");
        assert_eq!(v1, 42);

        let v2 = block_on_remote(None, async {
            tokio::time::sleep(Duration::from_millis(5)).await;
            Ok(99usize)
        })
        .expect("block_on_remote with None on Tokio thread");
        assert_eq!(v2, 99);

        // 2. OS thread holding a captured CurrentThread handle while the CurrentThread runtime
        //    thread is synchronously blocked joining it must NOT deadlock.
        let h_clone = handle.clone();
        let v3 = thread::spawn(move || {
            block_on_remote(Some(&h_clone), async {
                tokio::time::sleep(Duration::from_millis(5)).await;
                Ok(7usize)
            })
        })
        .join()
        .expect("os thread must not panic")
        .expect("block_on_remote on OS thread with CurrentThread handle must not deadlock");
        assert_eq!(v3, 7);

        // 3. Direct HdfsFlushTask::flush, S3FlushTask::flush, and OssFlushTask::flush on a
        //    Tokio runtime thread must not panic.
        let conf = CelebornConf::new();
        let source = make_worker_source(&conf);
        let notifier = Arc::new(FlushNotifier::new());
        let mut scratch = Vec::new();

        let dfs_sink = Arc::new(DelayedDfsSink::new());
        let mut hdfs_task = HdfsFlushTask::with_sink(
            FlushBuffer::from(Bytes::from_static(b"hdfs-direct")),
            Arc::clone(&dfs_sink) as Arc<dyn DfsFlushSink>,
            "hdfs://nn/direct",
            Arc::clone(&notifier),
            false,
            Arc::clone(&source),
        );
        hdfs_task
            .flush(&mut scratch)
            .expect("HdfsFlushTask::flush on CurrentThread runtime");
        assert_eq!(dfs_sink.written_bytes(), b"hdfs-direct");

        let s3_uploader = Arc::new(DelayedMultipartUploader::new());
        let mut s3_task = S3FlushTask::new(
            FlushBuffer::from(Bytes::from_static(b"s3-direct")),
            Arc::clone(&notifier),
            false,
            Arc::clone(&source),
            Arc::clone(&s3_uploader) as Arc<dyn MultipartUploadHandler>,
            1,
            false,
        );
        s3_task
            .flush(&mut scratch)
            .expect("S3FlushTask::flush on CurrentThread runtime");
        assert_eq!(s3_uploader.parts.lock().len(), 1);

        let oss_uploader = Arc::new(DelayedMultipartUploader::new());
        let mut oss_task = OssFlushTask::new(
            FlushBuffer::from(Bytes::from_static(b"oss-direct")),
            Arc::clone(&notifier),
            false,
            Arc::clone(&source),
            Arc::clone(&oss_uploader) as Arc<dyn MultipartUploadHandler>,
            1,
            true,
        );
        oss_task
            .flush(&mut scratch)
            .expect("OssFlushTask::flush on CurrentThread runtime");
        assert_eq!(oss_uploader.parts.lock().len(), 1);

        // 4. Tasks constructed on CurrentThread runtime (capturing CurrentThread handle) executed
        //    by OS flusher threads while the CurrentThread runtime thread synchronously blocks on
        //    FlushNotifier (simulating PartitionDataWriter::close -> wait_on_no_pending_flushes).
        let mm = make_test_memory_manager(&conf);
        let opts = FlusherOptions {
            memory_manager: Some(Arc::clone(&mm)),
            ..Default::default()
        };
        let hdfs_flusher =
            HdfsFlusher::with_options(Arc::clone(&source), 1, 8, false, 4096, opts.clone());
        let s3_flusher =
            S3Flusher::with_options(Arc::clone(&source), 1, 8, false, 4096, opts.clone());
        let oss_flusher = OssFlusher::with_options(Arc::clone(&source), 1, 8, false, 4096, opts);

        let bg_notifier = Arc::new(FlushNotifier::new());
        let bg_dfs = Arc::new(DelayedDfsSink::new());
        let bg_s3 = Arc::new(DelayedMultipartUploader::new());
        let bg_oss = Arc::new(DelayedMultipartUploader::new());

        bg_notifier.inc_pending_flushes();
        mm.increment_disk_buffer(10);
        assert!(hdfs_flusher.add_task(
            Box::new(
                HdfsFlushTask::with_sink(
                    FlushBuffer::from(Bytes::from_static(b"hdfs-async")),
                    Arc::clone(&bg_dfs) as Arc<dyn DfsFlushSink>,
                    "hdfs://nn/async",
                    Arc::clone(&bg_notifier),
                    false,
                    Arc::clone(&source),
                )
                .with_runtime_handle(handle.clone()),
            ),
            Duration::from_secs(1),
            0,
        ));

        bg_notifier.inc_pending_flushes();
        mm.increment_disk_buffer(8);
        assert!(s3_flusher.add_task(
            Box::new(
                S3FlushTask::new(
                    FlushBuffer::from(Bytes::from_static(b"s3-async")),
                    Arc::clone(&bg_notifier),
                    false,
                    Arc::clone(&source),
                    Arc::clone(&bg_s3) as Arc<dyn MultipartUploadHandler>,
                    1,
                    false,
                )
                .with_runtime_handle(handle.clone()),
            ),
            Duration::from_secs(1),
            0,
        ));

        bg_notifier.inc_pending_flushes();
        mm.increment_disk_buffer(9);
        assert!(oss_flusher.add_task(
            Box::new(
                OssFlushTask::new(
                    FlushBuffer::from(Bytes::from_static(b"oss-async")),
                    Arc::clone(&bg_notifier),
                    false,
                    Arc::clone(&source),
                    Arc::clone(&bg_oss) as Arc<dyn MultipartUploadHandler>,
                    1,
                    true,
                )
                .with_runtime_handle(handle.clone()),
            ),
            Duration::from_secs(1),
            0,
        ));

        // Synchronously block the single CurrentThread runtime thread until all flushes finish.
        let deadline = Instant::now() + Duration::from_secs(5);
        while bg_notifier.num_pending_flushes() > 0 {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for remote flush tasks (CurrentThread deadlock)"
            );
            thread::sleep(Duration::from_millis(5));
        }
        bg_notifier.check_exception().expect("no flush exception");
        assert_eq!(bg_dfs.written_bytes(), b"hdfs-async");
        assert_eq!(bg_s3.parts.lock().len(), 1);
        assert_eq!(bg_oss.parts.lock().len(), 1);

        hdfs_flusher.stop();
        s3_flusher.stop();
        oss_flusher.stop();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_block_on_remote_multi_thread_runtime_no_panic() {
        let handle = tokio::runtime::Handle::current();
        assert_eq!(
            handle.runtime_flavor(),
            tokio::runtime::RuntimeFlavor::MultiThread
        );

        let v1 = block_on_remote(Some(&handle), async {
            tokio::time::sleep(Duration::from_millis(5)).await;
            Ok(11usize)
        })
        .expect("block_on_remote with Some(MultiThread) on Tokio thread");
        assert_eq!(v1, 11);

        let v2 = block_on_remote(None, async {
            tokio::time::sleep(Duration::from_millis(5)).await;
            Ok(22usize)
        })
        .expect("block_on_remote with None on MultiThread Tokio thread");
        assert_eq!(v2, 22);

        let h_clone = handle.clone();
        let v3 = thread::spawn(move || {
            block_on_remote(Some(&h_clone), async {
                tokio::time::sleep(Duration::from_millis(5)).await;
                Ok(33usize)
            })
        })
        .join()
        .expect("os thread must not panic")
        .expect("block_on_remote on OS thread with MultiThread handle");
        assert_eq!(v3, 33);

        let conf = CelebornConf::new();
        let source = make_worker_source(&conf);
        let notifier = Arc::new(FlushNotifier::new());
        let mut scratch = Vec::new();
        let dfs_sink = Arc::new(DelayedDfsSink::new());
        let mut hdfs_task = HdfsFlushTask::with_sink(
            FlushBuffer::from(Bytes::from_static(b"mt-direct")),
            Arc::clone(&dfs_sink) as Arc<dyn DfsFlushSink>,
            "hdfs://nn/mt",
            notifier,
            false,
            source,
        );
        hdfs_task
            .flush(&mut scratch)
            .expect("HdfsFlushTask::flush on MultiThread runtime");
        assert_eq!(dfs_sink.written_bytes(), b"mt-direct");
    }

    #[test]
    fn test_block_on_remote_persistent_runtime_preserves_background_io_tasks() {
        // Simulate a pooled client (like reqwest hyper HTTP pool or hdfs-native RPC driver)
        // spawning a long-lived background driver task onto the polling runtime during the
        // first synchronous call, then communicating with that same task on subsequent calls.
        let (req_tx, mut req_rx) =
            tokio::sync::mpsc::channel::<(u32, tokio::sync::oneshot::Sender<u32>)>(8);

        // Call 1 with handle=None on a plain OS thread: spawn the background driver task.
        block_on_remote(None, async move {
            tokio::spawn(async move {
                while let Some((val, resp_tx)) = req_rx.recv().await {
                    let _ = resp_tx.send(val * 10);
                }
            });
            Ok(())
        })
        .expect("spawn driver task via block_on_remote(None)");

        // Calls 2 and 3 on plain OS threads must still reach the live background driver task
        // (an ephemeral per-call runtime would have terminated it upon returning from call 1).
        for input in [2u32, 7u32] {
            let tx = req_tx.clone();
            let output = block_on_remote(None, async move {
                let (resp_tx, resp_rx) = tokio::sync::oneshot::channel();
                tx.send((input, resp_tx))
                    .await
                    .map_err(|_| io::Error::other("background driver task terminated"))?;
                resp_rx
                    .await
                    .map_err(|_| io::Error::other("background driver response dropped"))
            })
            .expect("subsequent block_on_remote(None) must reach live background task");
            assert_eq!(output, input * 10);
        }

        // Also verify calling from a CurrentThread runtime preserves the same persistent driver.
        let ct_rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let ct_handle = ct_rt.handle().clone();
        let tx = req_tx.clone();
        let output = ct_rt.block_on(async move {
            block_on_remote(Some(&ct_handle), async move {
                let (resp_tx, resp_rx) = tokio::sync::oneshot::channel();
                tx.send((9, resp_tx))
                    .await
                    .map_err(|_| io::Error::other("background driver task terminated"))?;
                resp_rx
                    .await
                    .map_err(|_| io::Error::other("background driver response dropped"))
            })
        });
        assert_eq!(
            output.expect("CurrentThread fallback reaches live driver"),
            90
        );

        // Explicit MultiThread handle must be preferred over fallback even from an OS thread
        // or inside a CurrentThread runtime.
        let mt_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let mt_handle = mt_rt.handle().clone();
        let resolved_os = resolve_remote_runtime_handle(Some(&mt_handle)).unwrap();
        assert_eq!(resolved_os.id(), mt_handle.id());

        let mt_handle_for_ct = mt_handle.clone();
        let resolved_in_ct = ct_rt.block_on(async move {
            resolve_remote_runtime_handle(Some(&mt_handle_for_ct)).unwrap()
        });
        assert_eq!(resolved_in_ct.id(), mt_handle.id());

        // Passing a CurrentThread handle resolves to the persistent MultiThread fallback.
        let resolved_ct = resolve_remote_runtime_handle(Some(ct_rt.handle())).unwrap();
        assert_eq!(
            resolved_ct.runtime_flavor(),
            tokio::runtime::RuntimeFlavor::MultiThread
        );
    }
}
