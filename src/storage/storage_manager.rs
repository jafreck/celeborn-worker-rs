//! Top-level [`StorageManager`] coordinating local/remote disks, working directory health,
//! flushers, multi-tier [`PartitionDataWriter`] creation, memory-pressure eviction, `redb`
//! crash-recovery persistence, resource consumption snapshots, and expired-shuffle cleanup.
//!
//! Mirrors Apache Celeborn 0.7.0 `org.apache.celeborn.service.deploy.worker.storage.StorageManager`.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::fs::{self, OpenOptions};
use std::io;
use std::path::{Component, Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::common::conf::CelebornConf;
use crate::common::utils::DiskUtils;
use crate::metrics::sources::{AtomicExecutorThreadStatus, ExecutorThreadStatus, ThreadPoolSource};
use crate::proto::domain::{
    make_shuffle_key, split_shuffle_key, CelebornExitKind, DeviceInfo, DiskInfo, DiskStatus,
    PartitionLocation, PartitionSplitMode, PartitionType, ResourceConsumption, StorageInfo,
    StorageType, TimeWindow, UserIdentifier,
};
use crate::proto::file_meta::{
    DiskFileInfo, FileMeta, MapFileMeta, MemoryFileInfo, ReduceFileMeta,
};
use dashmap::DashMap;
use parking_lot::{Condvar, Mutex, RwLock};
use tracing::{debug, error, info, warn};

use crate::storage::congestion::CongestionController;
use crate::storage::device_flusher::{
    block_on_remote, create_device_monitor, empty_device_monitor, resolve_remote_runtime_handle,
    ClockFn, DeviceMonitor, DeviceObserver, DiskCheckProbe, FlushConsumeObserver, FlushTimeMetric,
    Flusher, FlusherOptions, HdfsFlusher, LocalDeviceMonitor, LocalFlusher, MetricsSource,
    OssFlusher, S3Flusher, SharedDiskInfo, SystemDiskCheckProbe,
};
use crate::storage::memory::{
    ListenerId, MemoryFileEvictor, MemoryManager, MemoryPressureListener,
};
use crate::storage::recovery_db::{
    CommittedFileInfoSnapshot, CommittedFileInfoStore, DeleteFailureOutcome, MetadataMetricsSource,
    RecoveryDbResult,
};
use crate::storage::remote::{
    HdfsClient, MultipartUploadHandler, RemoteStorageError, S3Client,
    S3MultipartUploadHandlerSharedState, DEFAULT_HDFS_DIR_PERMISSION,
};
use crate::storage::tier_writer::{
    CreatedDiskFile, DfsFileSystem, HdfsFileSystemAdapter, PartitionDataWriter,
    PartitionDataWriterContext, S3FileSystemAdapter, StoragePolicy, TierStorageManager,
    TierWriterHelper, WriterFileInfo,
};

/// Default bounded capacity for each per-mount disk cleaner queue.
const DEFAULT_DISK_CLEANER_QUEUE_CAPACITY: usize = 4_096;

/// Periodic interval (30 minutes) for expired application directory cleanup,
/// matching `StorageManager.storageScheduler`.
const EXPIRED_APP_DIR_CLEAN_INTERVAL: Duration = Duration::from_secs(30 * 60);

/// Maximum retries for local directory deletion, matching `StorageManager.deleteDirectoryWithRetry`
/// (`while (!deleteSuccess && retryCount <= 3)` -> 4 attempts total).
const MAX_DELETE_DIRECTORY_RETRIES: usize = 3;

/// Default remote disk reported flush/fetch latency placeholder (matching `StorageManager.scala`).
const REMOTE_DISK_DEFAULT_LATENCY_NS: i64 = 999_999;

// ============================================================================
// Path & Time Helpers
// ============================================================================

fn remote_err_to_io(err: RemoteStorageError) -> io::Error {
    match err {
        RemoteStorageError::Io(io_err) => io_err,
        RemoteStorageError::NotFound(msg) => io::Error::new(io::ErrorKind::NotFound, msg),
        RemoteStorageError::AlreadyExists(msg) => io::Error::new(io::ErrorKind::AlreadyExists, msg),
        RemoteStorageError::Closed(msg) => io::Error::new(io::ErrorKind::BrokenPipe, msg),
        other => io::Error::other(other.to_string()),
    }
}

fn system_now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

fn default_clock() -> ClockFn {
    Arc::new(system_now_ms)
}

/// Joins remote base directory, working directory, `app_id`, and `shuffle_id` with `/` separators.
fn join_remote_shuffle_dir(
    base_dir: &str,
    working_dir: &str,
    app_id: &str,
    shuffle_id: i32,
) -> String {
    let base = base_dir.trim_end_matches('/');
    let work = working_dir.trim_matches('/');
    if base.is_empty() {
        if work.is_empty() {
            format!("{app_id}/{shuffle_id}")
        } else {
            format!("{work}/{app_id}/{shuffle_id}")
        }
    } else if work.is_empty() {
        format!("{base}/{app_id}/{shuffle_id}")
    } else {
        format!("{base}/{work}/{app_id}/{shuffle_id}")
    }
}

/// Joins remote base directory and working directory with `/` separators.
fn join_remote_working_dir(base_dir: &str, working_dir: &str) -> String {
    let base = base_dir.trim_end_matches('/');
    let work = working_dir.trim_matches('/');
    if base.is_empty() {
        work.to_string()
    } else if work.is_empty() {
        base.to_string()
    } else {
        format!("{base}/{work}")
    }
}

/// Normalizes a path by canonicalizing its deepest existing ancestor and re-appending remaining
/// lexical components (so symlinks like `/var` -> `/private/var` on macOS resolve consistently
/// even before the leaf working directory has been created).
fn canonicalize_best_effort(path: &Path) -> PathBuf {
    if let Ok(canon) = fs::canonicalize(path) {
        return canon;
    }

    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("/"))
            .join(path)
    };

    let mut existing = abs.as_path();
    let mut tail = Vec::new();
    while !existing.exists() {
        let Some(name) = existing.file_name() else {
            break;
        };
        tail.push(name.to_os_string());
        match existing.parent() {
            Some(parent) => existing = parent,
            None => break,
        }
    }

    let mut base = fs::canonicalize(existing).unwrap_or_else(|_| existing.to_path_buf());
    for part in tail.into_iter().rev() {
        base.push(part);
    }

    // Collapse lexical `.` / `..` components without touching the filesystem.
    let mut normalized = PathBuf::new();
    for comp in base.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                normalized.pop();
            }
            other => normalized.push(other.as_os_str()),
        }
    }
    normalized
}

/// Extracts the base partition file name by stripping Celeborn auxiliary suffixes
/// (`.sorted`, `.index`, `.success`).
fn base_partition_file_name(entry_name: &str) -> &str {
    for suffix in [".sorted", ".index", ".success"] {
        if let Some(stripped) = entry_name.strip_suffix(suffix) {
            return stripped;
        }
    }
    entry_name
}

/// Extracts the OSS bucket name from an `oss://<bucket>/...` URI.
fn extract_oss_bucket(oss_dir: &str) -> Option<String> {
    let rest = oss_dir
        .strip_prefix("oss://")
        .or_else(|| oss_dir.strip_prefix("os://"))?;
    let bucket = match rest.split_once('/') {
        Some((b, _)) => b,
        None => rest,
    };
    if bucket.is_empty() {
        None
    } else {
        Some(bucket.to_string())
    }
}

/// Queries POSIX `df -kP <path>` and returns `(filesystem_name, mount_point)`.
fn query_df_filesystem_and_mount(path: &Path) -> Option<(String, String)> {
    let mut probe = path;
    while !probe.exists() {
        probe = probe.parent()?;
    }

    let output = Command::new("df")
        .arg("-kP")
        .arg(probe)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let space = DiskUtils::parse_df_posix_output(&stdout).ok()?;
    let data_line = stdout.lines().rev().find(|l| !l.trim().is_empty())?;
    let fs_token = data_line.split_whitespace().next()?.to_string();
    Some((fs_token, space.mount_point))
}

/// Lists block device names under `sys_block_dir` (e.g. `/sys/block`).
fn read_sys_block_names(sys_block_dir: &Path) -> Vec<String> {
    let Ok(entries) = fs::read_dir(sys_block_dir) else {
        return Vec::new();
    };
    entries
        .flatten()
        .filter_map(|e| e.file_name().into_string().ok())
        .filter(|name| !name.is_empty())
        .collect()
}

/// Resolves `(deviceName -> DeviceInfo, mountPoint -> DiskInfo)` for local working directories,
/// mirroring `DeviceInfo.getDeviceAndDiskInfos` in portable pure-safe Rust across Linux and macOS.
pub fn resolve_device_and_disk_infos(
    working_dirs: &[(PathBuf, i64, usize, StorageType)],
    conf: &CelebornConf,
) -> (HashMap<String, DeviceInfo>, HashMap<String, DiskInfo>) {
    let window_size = conf
        .worker_disk_time_sliding_window_size()
        .unwrap_or(20)
        .max(0) as usize;
    let min_flush_count = i64::from(
        conf.worker_disk_time_sliding_window_min_flush_count()
            .unwrap_or(1),
    );
    let min_fetch_count = i64::from(
        conf.worker_disk_time_sliding_window_min_fetch_count()
            .unwrap_or(1),
    );
    let sys_block_dir = PathBuf::from(
        conf.worker_disk_monitor_sys_block_dir()
            .unwrap_or_else(|_| "/sys/block".to_string()),
    );
    let blocks = read_sys_block_names(&sys_block_dir);

    let mut device_stat_map: HashMap<String, bool> = HashMap::new();
    let mut mount_to_device: HashMap<String, String> = HashMap::new();
    let mut grouped: HashMap<String, Vec<(PathBuf, i64, usize, StorageType)>> = HashMap::new();

    for (raw_dir, max_space, flush_threads, storage_type) in working_dirs {
        let canonical = canonicalize_best_effort(raw_dir);
        let canonical_str = canonical.to_string_lossy();
        let (fs_name, raw_mount_point) = query_df_filesystem_and_mount(&canonical)
            .unwrap_or_else(|| ("unknown".to_string(), "/".to_string()));
        // On macOS APFS firmlinks, `df -kP /private/var/...` reports `/System/Volumes/Data`
        // which does not lexically prefix `/private/var/...`. Fall back to `/` when the reported
        // mount point does not prefix the canonical working dir so DeviceInfo::get_mount_point
        // matches consistently across StorageManager, DeviceMonitor, and recovery DB reload.
        let mount_point =
            if DeviceInfo::get_mount_point(&canonical_str, [raw_mount_point.as_str()]).is_empty() {
                "/".to_string()
            } else {
                raw_mount_point
            };
        let raw_dev = fs_name.rsplit('/').next().unwrap_or(&fs_name);
        let matched_block = blocks
            .iter()
            .filter(|block| !block.is_empty() && raw_dev.starts_with(block.as_str()))
            .max_by_key(|block| block.len())
            .cloned();
        let (resolved_dev, stat_available) = match matched_block {
            Some(b) => (b, true),
            None => (raw_dev.to_string(), false),
        };

        device_stat_map
            .entry(resolved_dev.clone())
            .or_insert(stat_available);
        mount_to_device
            .entry(mount_point.clone())
            .or_insert(resolved_dev);
        grouped.entry(mount_point).or_default().push((
            canonical,
            *max_space,
            (*flush_threads).max(1),
            *storage_type,
        ));
    }

    let mut ret_devices: HashMap<String, DeviceInfo> = HashMap::new();
    let mut ret_disks: HashMap<String, DiskInfo> = HashMap::new();

    for (mount_point, dirs) in grouped {
        let Some(dev_name) = mount_to_device.get(&mount_point) else {
            continue;
        };
        let (_, max_usable_space, thread_count, storage_type) = dirs[0];
        let dir_paths: Vec<PathBuf> = dirs.into_iter().map(|(p, _, _, _)| p).collect();
        let mut disk_info = DiskInfo::with_dirs_and_metrics(
            mount_point.clone(),
            dir_paths,
            Some(dev_name.clone()),
            window_size,
            min_flush_count,
            min_fetch_count,
        );
        disk_info.configured_usable_space = max_usable_space;
        disk_info.total_space = max_usable_space;
        disk_info.thread_count = thread_count;
        disk_info.storage_type = storage_type;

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

// ============================================================================
// FetchTimeMetric & Adapter Bridges
// ============================================================================

/// Thread-safe handle updating [`DiskInfo::fetch_time_metrics`] in-place on the shared disk entry.
///
/// Returned by [`StorageManager::get_fetch_time_metric`] so fetch handlers record disk read
/// latencies directly into the mount point's sliding [`TimeWindow`].
#[derive(Clone)]
pub struct FetchTimeMetric {
    disk: SharedDiskInfo,
}

impl FetchTimeMetric {
    #[inline]
    fn new(disk: SharedDiskInfo) -> Self {
        Self { disk }
    }

    /// Records a single fetch duration observation in nanoseconds.
    #[inline]
    pub fn update(&self, delta_nanos: i64) {
        if let Some(ref tw) = self.disk.read().fetch_time_metrics {
            tw.update(delta_nanos);
        }
    }

    /// Returns the mount point owning this fetch time metric.
    pub fn mount_point(&self) -> String {
        self.disk.read().mount_point.clone()
    }

    /// Returns a cloned snapshot of the underlying [`TimeWindow`], if present.
    pub fn snapshot(&self) -> Option<TimeWindow> {
        self.disk.read().fetch_time_metrics.clone()
    }
}

impl fmt::Debug for FetchTimeMetric {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FetchTimeMetric")
            .field("mount_point", &self.disk.read().mount_point)
            .finish()
    }
}

/// Bridges `Flusher` flushed-byte release notifications into [`CongestionController`].
struct CongestionConsumeObserver {
    controller: Arc<CongestionController>,
}

impl FlushConsumeObserver for CongestionConsumeObserver {
    fn consume_bytes(&self, num_bytes: i64) {
        self.controller.consume_bytes(num_bytes);
    }
}

/// Cycle-free weak [`TierStorageManager`] passed into [`PartitionDataWriter`] instances so that
/// `StorageManager` can retain strong `Arc<PartitionDataWriter>` entries without creating an
/// `Arc` reference cycle (`StorageManager -> PartitionDataWriter -> StorageManager`).
struct WeakTierStorageManager {
    manager: Weak<StorageManager>,
}

impl WeakTierStorageManager {
    fn upgrade(&self) -> io::Result<Arc<StorageManager>> {
        self.manager
            .upgrade()
            .ok_or_else(|| io::Error::other("StorageManager has already been dropped"))
    }
}

impl TierStorageManager for WeakTierStorageManager {
    fn local_or_dfs_storage_available(&self) -> bool {
        self.manager
            .upgrade()
            .is_some_and(|sm| sm.local_or_dfs_storage_available())
    }

    fn create_memory_file_info(
        &self,
        app_id: &str,
        shuffle_id: i32,
        file_name: &str,
        user_identifier: &UserIdentifier,
        partition_type: PartitionType,
        partition_split_enabled: bool,
    ) -> io::Result<Arc<MemoryFileInfo>> {
        let sm = self.upgrade()?;
        TierStorageManager::create_memory_file_info(
            sm.as_ref(),
            app_id,
            shuffle_id,
            file_name,
            user_identifier,
            partition_type,
            partition_split_enabled,
        )
    }

    fn create_disk_file(
        &self,
        location: &PartitionLocation,
        app_id: &str,
        shuffle_id: i32,
        file_name: &str,
        user_identifier: &UserIdentifier,
        partition_type: PartitionType,
        partition_split_enabled: bool,
        override_storage_type: Option<StorageType>,
    ) -> io::Result<CreatedDiskFile> {
        let sm = self.upgrade()?;
        TierStorageManager::create_disk_file(
            sm.as_ref(),
            location,
            app_id,
            shuffle_id,
            file_name,
            user_identifier,
            partition_type,
            partition_split_enabled,
            override_storage_type,
        )
    }

    fn register_memory_partition_writer(
        &self,
        writer: Arc<PartitionDataWriter>,
        file_info: Arc<MemoryFileInfo>,
    ) {
        if let Some(sm) = self.manager.upgrade() {
            TierStorageManager::register_memory_partition_writer(sm.as_ref(), writer, file_info);
        }
    }

    fn unregister_memory_partition_writer_and_file_info(
        &self,
        file_info: &Arc<MemoryFileInfo>,
        shuffle_key: &str,
        file_name: &str,
    ) {
        if let Some(sm) = self.manager.upgrade() {
            TierStorageManager::unregister_memory_partition_writer_and_file_info(
                sm.as_ref(),
                file_info,
                shuffle_key,
                file_name,
            );
        }
    }

    fn register_disk_file_partition_writer(
        &self,
        writer: Arc<PartitionDataWriter>,
        working_dir: Option<&Path>,
        file_info: Arc<DiskFileInfo>,
    ) {
        if let Some(sm) = self.manager.upgrade() {
            TierStorageManager::register_disk_file_partition_writer(
                sm.as_ref(),
                writer,
                working_dir,
                file_info,
            );
        }
    }

    fn unregister_disk_file_partition_writer_and_file_info(
        &self,
        shuffle_key: &str,
        file_name: &str,
        working_dir: Option<&Path>,
        file_info: &Arc<DiskFileInfo>,
    ) {
        if let Some(sm) = self.manager.upgrade() {
            TierStorageManager::unregister_disk_file_partition_writer_and_file_info(
                sm.as_ref(),
                shuffle_key,
                file_name,
                working_dir,
                file_info,
            );
        }
    }

    fn notify_file_info_committed(
        &self,
        shuffle_key: &str,
        file_name: &str,
        file_info: Arc<DiskFileInfo>,
    ) {
        if let Some(sm) = self.manager.upgrade() {
            TierStorageManager::notify_file_info_committed(
                sm.as_ref(),
                shuffle_key,
                file_name,
                file_info,
            );
        }
    }

    fn record_evicted_file(&self, target_storage_type: StorageType) {
        if let Some(sm) = self.manager.upgrade() {
            TierStorageManager::record_evicted_file(sm.as_ref(), target_storage_type);
        }
    }

    fn dfs_file_system(&self, storage_type: StorageType) -> Option<Arc<dyn DfsFileSystem>> {
        self.manager
            .upgrade()
            .and_then(|sm| TierStorageManager::dfs_file_system(sm.as_ref(), storage_type))
    }

    fn s3_multipart_upload_shared_state(&self) -> Option<Arc<S3MultipartUploadHandlerSharedState>> {
        self.manager
            .upgrade()
            .and_then(|sm| TierStorageManager::s3_multipart_upload_shared_state(sm.as_ref()))
    }

    fn create_s3_multipart_upload_handler(
        &self,
        file_path: &str,
    ) -> io::Result<Arc<dyn MultipartUploadHandler>> {
        let sm = self.upgrade()?;
        TierStorageManager::create_s3_multipart_upload_handler(sm.as_ref(), file_path)
    }

    fn create_oss_multipart_upload_handler(
        &self,
        file_path: &str,
    ) -> io::Result<Arc<dyn MultipartUploadHandler>> {
        let sm = self.upgrade()?;
        TierStorageManager::create_oss_multipart_upload_handler(sm.as_ref(), file_path)
    }
}

/// Cycle-free weak [`DeviceObserver`] forwarding device health callbacks to [`StorageManager`].
struct WeakDeviceObserver {
    manager: Weak<StorageManager>,
}

impl DeviceObserver for WeakDeviceObserver {
    fn notify_error(&self, mount_point: &str, disk_status: DiskStatus) {
        if let Some(sm) = self.manager.upgrade() {
            DeviceObserver::notify_error(sm.as_ref(), mount_point, disk_status);
        }
    }

    fn notify_non_critical_error(&self, mount_point: &str, disk_status: DiskStatus) {
        if let Some(sm) = self.manager.upgrade() {
            DeviceObserver::notify_non_critical_error(sm.as_ref(), mount_point, disk_status);
        }
    }

    fn notify_healthy(&self, mount_point: &str) {
        if let Some(sm) = self.manager.upgrade() {
            DeviceObserver::notify_healthy(sm.as_ref(), mount_point);
        }
    }

    fn notify_high_disk_usage(&self, mount_point: &str) {
        if let Some(sm) = self.manager.upgrade() {
            DeviceObserver::notify_high_disk_usage(sm.as_ref(), mount_point);
        }
    }
}

// ============================================================================
// DiskCleanerPool (Per-Mount Asynchronous Directory Cleaner)
// ============================================================================

type CleanerTask = Box<dyn FnOnce() + Send + 'static>;

struct DiskCleanerQueue {
    capacity: usize,
    queue: Mutex<VecDeque<CleanerTask>>,
    not_empty: Condvar,
    not_full: Condvar,
    stopped: AtomicBool,
}

impl DiskCleanerQueue {
    fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            queue: Mutex::new(VecDeque::with_capacity(capacity.min(256))),
            not_empty: Condvar::new(),
            not_full: Condvar::new(),
            stopped: AtomicBool::new(false),
        }
    }

    fn submit(&self, task: CleanerTask) -> Result<(), CleanerTask> {
        let mut q = self.queue.lock();
        if self.stopped.load(Ordering::Acquire) {
            return Err(task);
        }
        while q.len() >= self.capacity {
            if self.stopped.load(Ordering::Acquire) {
                return Err(task);
            }
            self.not_full.wait(&mut q);
        }
        q.push_back(task);
        self.not_empty.notify_one();
        Ok(())
    }

    fn take(&self) -> Option<CleanerTask> {
        let mut q = self.queue.lock();
        loop {
            if let Some(task) = q.pop_front() {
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

    fn drain_remaining(&self) -> Vec<CleanerTask> {
        let mut q = self.queue.lock();
        let drained: Vec<_> = q.drain(..).collect();
        self.not_full.notify_all();
        drained
    }
}

/// Bounded per-mount daemon worker pool for asynchronous shuffle/app directory deletion.
///
/// Mirrors `StorageManager.diskOperators` (`worker-disk-<mountPoint>-cleaner`).
struct DiskCleanerPool {
    pool_name: String,
    queue: Arc<DiskCleanerQueue>,
    statuses: Vec<Arc<AtomicExecutorThreadStatus>>,
    workers: Mutex<Vec<JoinHandle<()>>>,
    stopped: AtomicBool,
}

impl DiskCleanerPool {
    fn new(mount_point: &str, thread_count: usize) -> Self {
        let pool_name = format!("worker-disk-{mount_point}-cleaner");
        let thread_count = thread_count.max(1);
        let queue = Arc::new(DiskCleanerQueue::new(DEFAULT_DISK_CLEANER_QUEUE_CAPACITY));
        let mut statuses = Vec::with_capacity(thread_count);
        let mut workers = Vec::with_capacity(thread_count);

        for idx in 0..thread_count {
            let status = Arc::new(AtomicExecutorThreadStatus::new());
            statuses.push(Arc::clone(&status));
            let q = Arc::clone(&queue);
            let tname = format!("{pool_name}-{idx}");
            match thread::Builder::new().name(tname).spawn(move || {
                while let Some(task) = q.take() {
                    task();
                }
                status.mark_terminated();
            }) {
                Ok(handle) => workers.push(handle),
                Err(err) => {
                    error!(
                        pool = %pool_name,
                        index = idx,
                        error = %err,
                        "Failed to spawn disk cleaner thread"
                    );
                    statuses[idx].mark_terminated();
                }
            }
        }

        let source_statuses: Vec<Arc<dyn ExecutorThreadStatus>> = statuses
            .iter()
            .map(|s| Arc::clone(s) as Arc<dyn ExecutorThreadStatus>)
            .collect();
        ThreadPoolSource::register_global_threads(pool_name.clone(), source_statuses);

        Self {
            pool_name,
            queue,
            statuses,
            workers: Mutex::new(workers),
            stopped: AtomicBool::new(false),
        }
    }

    /// Submits `task` to the cleaner pool; returns `Err(task)` if already stopped.
    fn submit(&self, task: CleanerTask) -> Result<(), CleanerTask> {
        if self.stopped.load(Ordering::Acquire) {
            return Err(task);
        }
        self.queue.submit(task)
    }

    /// Stops accepting new tasks, lets queued deletions finish up to `timeout`, and joins workers.
    fn shutdown(&self, timeout: Duration) {
        if self.stopped.swap(true, Ordering::AcqRel) {
            return;
        }
        for s in &self.statuses {
            s.mark_shutdown();
        }
        self.queue.stop();

        let deadline = Instant::now() + timeout;
        let handles: Vec<JoinHandle<()>> = self.workers.lock().drain(..).collect();
        let current_id = thread::current().id();
        for handle in handles {
            if handle.thread().id() == current_id {
                continue;
            }
            if timeout.is_zero() {
                let _ = handle.join();
            } else {
                while !handle.is_finished() && Instant::now() < deadline {
                    thread::sleep(Duration::from_millis(5));
                }
                if handle.is_finished() {
                    let _ = handle.join();
                }
            }
        }
        // Execute any remaining tasks inline if worker threads never spawned.
        let _ = self.queue.drain_remaining();
        ThreadPoolSource::unregister_global_source(&self.pool_name);
    }
}

impl Drop for DiskCleanerPool {
    fn drop(&mut self) {
        self.shutdown(Duration::from_secs(5));
    }
}

// ============================================================================
// BackgroundLoopHandle (Condvar-Woken Daemon Thread)
// ============================================================================

struct LoopSignal {
    state: Mutex<(bool, bool)>, // (stop_requested, wake_requested)
    cv: Condvar,
}

impl LoopSignal {
    fn new() -> Self {
        Self {
            state: Mutex::new((false, false)),
            cv: Condvar::new(),
        }
    }

    fn wake(&self) {
        let mut s = self.state.lock();
        s.1 = true;
        self.cv.notify_one();
    }

    fn stop(&self) {
        let mut s = self.state.lock();
        s.0 = true;
        self.cv.notify_all();
    }

    /// Waits for `interval`, returning `false` if stop was requested.
    fn wait_interval(&self, interval: Duration) -> bool {
        let mut s = self.state.lock();
        if s.0 {
            return false;
        }
        if s.1 {
            s.1 = false;
            return true;
        }
        let _ = self.cv.wait_for(&mut s, interval);
        if s.0 {
            return false;
        }
        s.1 = false;
        true
    }
}

struct BackgroundLoopHandle {
    signal: Arc<LoopSignal>,
    join_handle: Mutex<Option<JoinHandle<()>>>,
}

impl BackgroundLoopHandle {
    fn spawn<F>(name: &str, interval: Duration, initial_delay: bool, mut tick: F) -> Self
    where
        F: FnMut() + Send + 'static,
    {
        let signal = Arc::new(LoopSignal::new());
        let sig = Arc::clone(&signal);
        let handle = thread::Builder::new()
            .name(name.to_string())
            .spawn(move || {
                if !initial_delay {
                    tick();
                }
                while sig.wait_interval(interval) {
                    tick();
                }
            })
            .ok();

        Self {
            signal,
            join_handle: Mutex::new(handle),
        }
    }

    fn wake(&self) {
        self.signal.wake();
    }

    fn stop_and_join(&self, timeout: Duration) {
        self.signal.stop();
        let Some(handle) = self.join_handle.lock().take() else {
            return;
        };
        if handle.thread().id() == thread::current().id() {
            return;
        }
        if timeout.is_zero() {
            let _ = handle.join();
            return;
        }
        let deadline = Instant::now() + timeout;
        while !handle.is_finished() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(5));
        }
        if handle.is_finished() {
            let _ = handle.join();
        }
    }
}

impl Drop for BackgroundLoopHandle {
    fn drop(&mut self) {
        self.stop_and_join(Duration::from_secs(2));
    }
}

// ============================================================================
// StorageManagerOptions
// ============================================================================

/// Dependency injection and tuning options for constructing a [`StorageManager`].
pub struct StorageManagerOptions {
    /// Explicit [`MemoryManager`] instance (falls back to `MemoryManager::global_instance()`).
    pub memory_manager: Option<Arc<MemoryManager>>,
    /// When `true` and a `MemoryManager` is resolved, registers `StorageManager` as both a
    /// [`MemoryPressureListener`] and [`MemoryFileEvictor`] on startup.
    pub register_with_memory_manager: bool,
    /// Explicit [`CongestionController`] instance (falls back to `CongestionController::instance()`).
    pub congestion_controller: Option<Arc<CongestionController>>,
    /// Optional Tokio runtime handle used for async HDFS/S3 operations.
    pub runtime_handle: Option<tokio::runtime::Handle>,
    /// Optional custom [`DiskCheckProbe`] (defaults to [`SystemDiskCheckProbe`]).
    pub disk_check_probe: Option<Arc<dyn DiskCheckProbe>>,
    /// Optional wall-clock source in epoch milliseconds (defaults to system time).
    pub clock: Option<ClockFn>,
    /// Optional pre-constructed [`HdfsClient`] override.
    pub hdfs_client: Option<Arc<HdfsClient>>,
    /// Optional pre-constructed [`S3Client`] override.
    pub s3_client: Option<Arc<S3Client>>,
    /// Optional pre-constructed S3-compatible OSS client override.
    pub oss_client: Option<Arc<S3Client>>,
    /// Optional custom remote [`DfsFileSystem`] overrides keyed by [`StorageType`].
    pub dfs_filesystems: HashMap<StorageType, Arc<dyn DfsFileSystem>>,
    /// Optional pre-resolved `(deviceInfos, diskInfos)` map (useful for multi-mount tests).
    pub custom_device_and_disk_infos:
        Option<(HashMap<String, DeviceInfo>, HashMap<String, DiskInfo>)>,
    /// Optional override for `StoragePolicy` file-creation tier order.
    pub create_file_order_override: Option<Vec<String>>,
    /// Optional override for `StoragePolicy` eviction tier map.
    pub evict_file_order_override: Option<HashMap<String, Vec<String>>>,
    /// When `true` (default), spawns periodic expired-app-dir cleanup and (when graceful shutdown
    /// is enabled) periodic committed-file-info persistence threads.
    pub start_background_tasks: bool,
    /// When `true` (default), runs [`StorageManager::update_disk_infos`] once during initialization
    /// so local disks start with accurate usable/total space.
    pub update_disk_infos_on_init: bool,
    /// When `false` (default), reloaded recovery DB entries stay persisted until shuffle expiry so
    /// an immediate second `SIGKILL` before the next flush cycle does not lose committed files.
    pub delete_db_entries_on_reload: bool,
}

impl Default for StorageManagerOptions {
    fn default() -> Self {
        Self {
            memory_manager: None,
            register_with_memory_manager: true,
            congestion_controller: None,
            runtime_handle: None,
            disk_check_probe: None,
            clock: None,
            hdfs_client: None,
            s3_client: None,
            oss_client: None,
            dfs_filesystems: HashMap::new(),
            custom_device_and_disk_infos: None,
            create_file_order_override: None,
            evict_file_order_override: None,
            start_background_tasks: true,
            update_disk_infos_on_init: true,
            delete_db_entries_on_reload: false,
        }
    }
}

impl fmt::Debug for StorageManagerOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StorageManagerOptions")
            .field("has_memory_manager", &self.memory_manager.is_some())
            .field(
                "register_with_memory_manager",
                &self.register_with_memory_manager,
            )
            .field(
                "has_congestion_controller",
                &self.congestion_controller.is_some(),
            )
            .field("has_runtime_handle", &self.runtime_handle.is_some())
            .field("has_hdfs_client", &self.hdfs_client.is_some())
            .field("has_s3_client", &self.s3_client.is_some())
            .field("has_oss_client", &self.oss_client.is_some())
            .field("dfs_fs_count", &self.dfs_filesystems.len())
            .field("start_background_tasks", &self.start_background_tasks)
            .field("update_disk_infos_on_init", &self.update_disk_infos_on_init)
            .field(
                "delete_db_entries_on_reload",
                &self.delete_db_entries_on_reload,
            )
            .finish()
    }
}

// ============================================================================
// StorageManager
// ============================================================================

/// Central Celeborn Worker storage orchestrator managing local disks, remote HDFS/S3/OSS
/// storage, multi-tier partition writers, memory-pressure eviction, `redb` crash recovery,
/// resource consumption reporting, and expired shuffle cleanup.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.storage.StorageManager`.
pub struct StorageManager {
    conf: CelebornConf,
    worker_source: MetricsSource,

    // Storage configuration flags & paths
    has_hdfs_storage: bool,
    has_s3_storage: bool,
    has_oss_storage: bool,
    remote_storage_dirs: Option<HashSet<(StorageType, String)>>,
    hdfs_dir: String,
    s3_dir: String,
    oss_dir: String,
    worker_working_dir: String,
    shuffle_chunk_size: i64,
    active_types: i32,
    storage_expire_dir_timeout: i64,
    disk_reserve_size: i64,
    disk_reserve_ratio: Option<f64>,
    worker_graceful_shutdown: bool,
    save_committed_file_info_sync: bool,
    save_committed_file_info_interval: Duration,

    // Device & disk state
    device_infos: HashMap<String, DeviceInfo>,
    disk_infos: HashMap<String, SharedDiskInfo>,
    disk_mount_order: Vec<String>,
    mount_points: HashSet<String>,
    working_dir_to_mount: HashMap<PathBuf, String>,
    remote_disk_infos: Vec<DiskInfo>,
    disk_check_probe: Arc<dyn DiskCheckProbe>,
    clock: ClockFn,
    disk_update_lock: Mutex<()>,
    observer_lock: Mutex<()>,

    // Runtime & late-bound cyclic components (initialized inside `with_options`)
    runtime_handle: Option<tokio::runtime::Handle>,
    memory_manager: Option<Arc<MemoryManager>>,
    memory_listener_id: Mutex<Option<ListenerId>>,
    congestion_controller: Option<Arc<CongestionController>>,
    device_monitor: OnceLock<Arc<dyn DeviceMonitor>>,
    storage_policy: OnceLock<Arc<StoragePolicy>>,

    // Flushers & remote storage clients
    local_flushers: DashMap<String, Arc<LocalFlusher>>,
    hdfs_flusher: Option<Arc<HdfsFlusher>>,
    s3_flusher: Option<Arc<S3Flusher>>,
    oss_flusher: Option<Arc<OssFlusher>>,
    total_local_flusher_threads: AtomicUsize,
    total_hdfs_flusher_threads: usize,
    total_s3_flusher_threads: usize,
    total_oss_flusher_threads: usize,
    dfs_filesystems: RwLock<HashMap<StorageType, Arc<dyn DfsFileSystem>>>,
    s3_multipart_shared_state: Mutex<Option<Arc<S3MultipartUploadHandlerSharedState>>>,
    oss_client: Mutex<Option<Arc<S3Client>>>,

    // Per-mount directory cleaner pools
    disk_operators: DashMap<String, Arc<DiskCleanerPool>>,

    // Active writers & file infos
    working_dir_writers: DashMap<PathBuf, DashMap<String, Arc<PartitionDataWriter>>>,
    hdfs_writers: DashMap<String, Arc<PartitionDataWriter>>,
    s3_writers: DashMap<String, Arc<PartitionDataWriter>>,
    oss_writers: DashMap<String, Arc<PartitionDataWriter>>,
    /// Keyed by `Arc::as_ptr(&MemoryFileInfo) as usize` (holding the `Arc` prevents address reuse).
    memory_writers: DashMap<usize, (Arc<MemoryFileInfo>, Arc<PartitionDataWriter>)>,
    /// `shuffleKey -> (fileName -> DiskFileInfo)`
    disk_file_infos: DashMap<String, DashMap<String, Arc<DiskFileInfo>>>,
    /// `shuffleKey -> (fileName -> MemoryFileInfo)`
    memory_file_infos: DashMap<String, DashMap<String, Arc<MemoryFileInfo>>>,
    /// `shuffleKey -> (fileName -> DiskFileInfo)` (only committed files, persisted to `redb`)
    committed_file_infos: DashMap<String, DashMap<String, Arc<DiskFileInfo>>>,
    committed_dirty: AtomicBool,

    // Round-robin working directory selector
    working_dir_counter: AtomicUsize,

    // Eviction counters
    evicted_file_count: AtomicI64,
    evicted_local_file_count: AtomicI64,
    evicted_dfs_file_count: AtomicI64,

    // Crash recovery store & background tasks
    committed_store: Option<Arc<CommittedFileInfoStore>>,
    /// Serializes all `committed_store` writes/deletes and coordinated `committed_file_infos`
    /// snapshots/removals so periodic saves can never resurrect expired or emptied shuffle keys.
    recovery_db_lock: Mutex<()>,
    /// Shuffle keys whose committed file set became empty and require deletion from `redb`
    /// (retried on subsequent flushes if an immediate delete failed or was ignored).
    pending_deleted_committed_shuffles: Mutex<HashSet<String>>,
    committed_saver_loop: Mutex<Option<BackgroundLoopHandle>>,
    storage_scheduler: Mutex<Option<BackgroundLoopHandle>>,
    db_delete_exit_requested: AtomicBool,
    closed: AtomicBool,
}

impl fmt::Debug for StorageManager {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StorageManager")
            .field("local_mounts", &self.disk_mount_order)
            .field("remote_disks", &self.remote_disk_infos.len())
            .field("has_hdfs", &self.has_hdfs_storage)
            .field("has_s3", &self.has_s3_storage)
            .field("has_oss", &self.has_oss_storage)
            .field("graceful_shutdown", &self.worker_graceful_shutdown)
            .field("active_shuffles", &self.disk_file_infos.len())
            .field("memory_writers", &self.memory_writers.len())
            .field("closed", &self.is_closed())
            .finish()
    }
}

impl StorageManager {
    /// Creates a new [`StorageManager`] with default [`StorageManagerOptions`].
    pub fn new(
        conf: CelebornConf,
        worker_source: impl Into<MetricsSource>,
    ) -> io::Result<Arc<Self>> {
        Self::with_options(conf, worker_source, StorageManagerOptions::default())
    }

    /// Creates a new [`StorageManager`] with explicit [`StorageManagerOptions`].
    pub fn with_options(
        conf: CelebornConf,
        worker_source: impl Into<MetricsSource>,
        options: StorageManagerOptions,
    ) -> io::Result<Arc<Self>> {
        let worker_source: MetricsSource = worker_source.into();
        let conf_err = |e: crate::common::CelebornError| {
            io::Error::new(io::ErrorKind::InvalidInput, e.to_string())
        };

        let has_hdfs_storage = conf.has_hdfs_storage().map_err(conf_err)?;
        let has_s3_storage = conf.has_s3_storage().map_err(conf_err)?;
        let has_oss_storage = conf.has_oss_storage().map_err(conf_err)?;
        let remote_storage_dirs = conf.remote_storage_dirs().map_err(conf_err)?;
        let hdfs_dir = conf.hdfs_dir().map_err(conf_err)?;
        let s3_dir = conf.s3_dir().map_err(conf_err)?;
        let oss_dir = conf.oss_dir().map_err(conf_err)?;
        let worker_working_dir = conf.worker_working_dir().map_err(conf_err)?;
        let shuffle_chunk_size = conf.shuffle_chunk_size().map_err(conf_err)?;
        let active_types = conf.available_storage_types().map_err(conf_err)?;
        let storage_expire_dir_timeout =
            conf.worker_storage_expire_dir_timeout().map_err(conf_err)?;
        let disk_reserve_size = conf.worker_disk_reserve_size().map_err(conf_err)?;
        let disk_reserve_ratio = conf.worker_disk_reserve_ratio().map_err(conf_err)?;
        let worker_graceful_shutdown = conf.worker_graceful_shutdown().map_err(conf_err)?;
        let save_committed_file_info_sync = conf
            .worker_graceful_shutdown_save_committed_file_info_sync()
            .map_err(conf_err)?;
        let save_committed_file_info_interval = Duration::from_millis(
            conf.worker_graceful_shutdown_save_committed_file_info_interval()
                .map_err(conf_err)?
                .max(1) as u64,
        );

        let (device_infos, raw_disk_infos) = match options.custom_device_and_disk_infos {
            Some(custom) => custom,
            None => {
                let base_dirs = conf.worker_base_dirs().map_err(conf_err)?;
                let working_dir_infos: Vec<(PathBuf, i64, usize, StorageType)> = base_dirs
                    .into_iter()
                    .map(|bd| {
                        (
                            Path::new(&bd.dir).join(&worker_working_dir),
                            bd.max_capacity_bytes,
                            bd.flush_threads.max(1) as usize,
                            bd.disk_type,
                        )
                    })
                    .collect();

                if working_dir_infos.is_empty() && remote_storage_dirs.is_none() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "Empty working directory configuration!",
                    ));
                }

                resolve_device_and_disk_infos(&working_dir_infos, &conf)
            }
        };

        if raw_disk_infos.is_empty()
            && remote_storage_dirs.is_none()
            && options.dfs_filesystems.is_empty()
            && options.hdfs_client.is_none()
            && options.s3_client.is_none()
            && options.oss_client.is_none()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Empty working directory configuration!",
            ));
        }

        let mut disk_mount_order: Vec<String> = raw_disk_infos.keys().cloned().collect();
        disk_mount_order.sort();
        let mount_points: HashSet<String> = disk_mount_order.iter().cloned().collect();
        let mut working_dir_to_mount: HashMap<PathBuf, String> = HashMap::new();
        for (mp, info) in &raw_disk_infos {
            for dir in &info.dirs {
                working_dir_to_mount.insert(dir.clone(), mp.clone());
            }
        }
        let disk_infos: HashMap<String, SharedDiskInfo> = raw_disk_infos
            .into_iter()
            .map(|(mp, info)| (mp, Arc::new(RwLock::new(info))))
            .collect();

        let remote_disk_infos: Vec<DiskInfo> = remote_storage_dirs
            .as_ref()
            .map(|dirs| {
                let mut list: Vec<DiskInfo> = dirs
                    .iter()
                    .map(|(st, _)| {
                        DiskInfo::with_storage_type(
                            st.name(),
                            i64::MAX,
                            REMOTE_DISK_DEFAULT_LATENCY_NS,
                            REMOTE_DISK_DEFAULT_LATENCY_NS,
                            0,
                            *st,
                        )
                    })
                    .collect();
                list.sort_by(|a, b| a.mount_point.cmp(&b.mount_point));
                list
            })
            .unwrap_or_default();

        let disk_check_probe = options
            .disk_check_probe
            .unwrap_or_else(|| Arc::new(SystemDiskCheckProbe));
        let clock = options.clock.unwrap_or_else(default_clock);

        let memory_manager = options
            .memory_manager
            .or_else(MemoryManager::global_instance);
        let explicit_congestion_controller = options.congestion_controller;
        let congestion_controller = explicit_congestion_controller
            .clone()
            .or_else(CongestionController::instance);

        let consume_observer: Option<Arc<dyn FlushConsumeObserver>> =
            explicit_congestion_controller.as_ref().map(|cc| {
                Arc::new(CongestionConsumeObserver {
                    controller: Arc::clone(cc),
                }) as Arc<dyn FlushConsumeObserver>
            });
        let base_flusher_options = FlusherOptions {
            memory_manager: memory_manager.clone(),
            consume_observer,
            ..FlusherOptions::default()
        };

        let max_components = conf.worker_push_max_components().map_err(conf_err)?.max(1) as usize;
        let reuse_copy_buffer = conf
            .worker_flush_reuse_copy_buffer_enabled()
            .map_err(conf_err)?;

        // Initialize remote DFS clients & flushers (HDFS, S3, OSS).
        let mut dfs_filesystems = options.dfs_filesystems;

        let enable_hdfs = has_hdfs_storage
            || options.hdfs_client.is_some()
            || dfs_filesystems.contains_key(&StorageType::Hdfs);
        let enable_s3 = has_s3_storage
            || options.s3_client.is_some()
            || dfs_filesystems.contains_key(&StorageType::S3);
        let enable_oss = has_oss_storage
            || options.oss_client.is_some()
            || dfs_filesystems.contains_key(&StorageType::Oss);

        let runtime_handle = if enable_hdfs || enable_s3 || enable_oss {
            Some(resolve_remote_runtime_handle(
                options.runtime_handle.as_ref(),
            )?)
        } else {
            options
                .runtime_handle
                .filter(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread)
                .or_else(|| {
                    tokio::runtime::Handle::try_current().ok().filter(|h| {
                        h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread
                    })
                })
        };

        let (hdfs_flusher, total_hdfs_flusher_threads) = if enable_hdfs {
            info!(hdfs_dir = %hdfs_dir, "Initialize HDFS support");
            if let std::collections::hash_map::Entry::Vacant(entry) =
                dfs_filesystems.entry(StorageType::Hdfs)
            {
                let client = match options.hdfs_client {
                    Some(c) => Some(c),
                    None if has_hdfs_storage => {
                        HdfsClient::from_celeborn_conf_with_runtime(&conf, runtime_handle.clone())
                            .map_err(remote_err_to_io)?
                            .map(Arc::new)
                    }
                    None => None,
                };
                if let Some(c) = client {
                    entry.insert(Arc::new(HdfsFileSystemAdapter::new(c)));
                }
            }
            let threads = conf.worker_hdfs_flusher_threads().map_err(conf_err)?.max(1) as usize;
            let buf_size = conf
                .worker_hdfs_flusher_buffer_size()
                .map_err(conf_err)?
                .max(1024) as usize;
            (
                Some(Arc::new(HdfsFlusher::with_options(
                    worker_source.clone(),
                    threads,
                    max_components,
                    reuse_copy_buffer,
                    buf_size,
                    base_flusher_options.clone(),
                ))),
                threads,
            )
        } else {
            (None, 0)
        };

        let mut initial_s3_shared_state: Option<Arc<S3MultipartUploadHandlerSharedState>> = None;
        let (s3_flusher, total_s3_flusher_threads) = if enable_s3 {
            info!(s3_dir = %s3_dir, "Initialize S3 support");
            let client = match options.s3_client {
                Some(c) => Some(c),
                None if has_s3_storage && !dfs_filesystems.contains_key(&StorageType::S3) => {
                    S3Client::from_celeborn_conf(&conf)
                        .map_err(remote_err_to_io)?
                        .map(Arc::new)
                }
                None => dfs_filesystems
                    .get(&StorageType::S3)
                    .and_then(|fs| fs.s3_client()),
            };
            if let Some(c) = client {
                initial_s3_shared_state = Some(Arc::clone(&c));
                dfs_filesystems
                    .entry(StorageType::S3)
                    .or_insert_with(|| Arc::new(S3FileSystemAdapter::new(c)));
            }
            let threads = conf.worker_s3_flusher_threads().map_err(conf_err)?.max(1) as usize;
            let buf_size = conf
                .worker_s3_flusher_buffer_size()
                .map_err(conf_err)?
                .max(1024) as usize;
            (
                Some(Arc::new(S3Flusher::with_options(
                    worker_source.clone(),
                    threads,
                    max_components,
                    reuse_copy_buffer,
                    buf_size,
                    base_flusher_options.clone(),
                ))),
                threads,
            )
        } else {
            (None, 0)
        };

        let mut initial_oss_client: Option<Arc<S3Client>> = None;
        let (oss_flusher, total_oss_flusher_threads) = if enable_oss {
            info!(oss_dir = %oss_dir, "Initialize OSS support");
            if let Some(c) = options.oss_client {
                initial_oss_client = Some(Arc::clone(&c));
                dfs_filesystems
                    .entry(StorageType::Oss)
                    .or_insert_with(|| Arc::new(S3FileSystemAdapter::for_oss(c)));
            }
            let threads = conf.worker_oss_flusher_threads().map_err(conf_err)?.max(1) as usize;
            let buf_size = conf
                .worker_oss_flusher_buffer_size()
                .map_err(conf_err)?
                .max(1024) as usize;
            (
                Some(Arc::new(OssFlusher::with_options(
                    worker_source.clone(),
                    threads,
                    max_components,
                    reuse_copy_buffer,
                    buf_size,
                    base_flusher_options.clone(),
                ))),
                threads,
            )
        } else {
            (None, 0)
        };

        // Initialize per-mount disk cleaner thread pools.
        let clean_threads = conf.worker_disk_clean_threads().map_err(conf_err)?.max(1) as usize;
        let disk_operators = DashMap::new();
        for mp in &disk_mount_order {
            disk_operators.insert(
                mp.clone(),
                Arc::new(DiskCleanerPool::new(mp, clean_threads)),
            );
        }

        // Open redb crash-recovery store when graceful shutdown / recovery is enabled.
        let committed_store = if worker_graceful_shutdown {
            let meta_source = match &worker_source {
                MetricsSource::Worker(w) => Some(MetadataMetricsSource::Worker(Arc::clone(w))),
                MetricsSource::Abstract(a) => Some(MetadataMetricsSource::Abstract(Arc::clone(a))),
            };
            let store =
                CommittedFileInfoStore::open_from_conf(&conf, meta_source).map_err(|e| {
                    io::Error::other(format!(
                        "Failed to initialize db for recovery during graceful worker shutdown: {e}"
                    ))
                })?;
            Some(Arc::new(store))
        } else {
            None
        };

        let manager = Arc::new(Self {
            conf: conf.clone(),
            worker_source: worker_source.clone(),
            has_hdfs_storage,
            has_s3_storage,
            has_oss_storage,
            remote_storage_dirs,
            hdfs_dir,
            s3_dir,
            oss_dir,
            worker_working_dir,
            shuffle_chunk_size,
            active_types,
            storage_expire_dir_timeout,
            disk_reserve_size,
            disk_reserve_ratio,
            worker_graceful_shutdown,
            save_committed_file_info_sync,
            save_committed_file_info_interval,
            device_infos: device_infos.clone(),
            disk_infos: disk_infos.clone(),
            disk_mount_order,
            mount_points,
            working_dir_to_mount,
            remote_disk_infos,
            disk_check_probe: Arc::clone(&disk_check_probe),
            clock: Arc::clone(&clock),
            disk_update_lock: Mutex::new(()),
            observer_lock: Mutex::new(()),
            runtime_handle: runtime_handle.clone(),
            memory_manager: memory_manager.clone(),
            memory_listener_id: Mutex::new(None),
            congestion_controller: congestion_controller.clone(),
            device_monitor: OnceLock::new(),
            storage_policy: OnceLock::new(),
            local_flushers: DashMap::new(),
            hdfs_flusher,
            s3_flusher,
            oss_flusher,
            total_local_flusher_threads: AtomicUsize::new(0),
            total_hdfs_flusher_threads,
            total_s3_flusher_threads,
            total_oss_flusher_threads,
            dfs_filesystems: RwLock::new(dfs_filesystems),
            s3_multipart_shared_state: Mutex::new(initial_s3_shared_state),
            oss_client: Mutex::new(initial_oss_client),
            disk_operators,
            working_dir_writers: DashMap::new(),
            hdfs_writers: DashMap::new(),
            s3_writers: DashMap::new(),
            oss_writers: DashMap::new(),
            memory_writers: DashMap::new(),
            disk_file_infos: DashMap::new(),
            memory_file_infos: DashMap::new(),
            committed_file_infos: DashMap::new(),
            committed_dirty: AtomicBool::new(false),
            working_dir_counter: AtomicUsize::new(0),
            evicted_file_count: AtomicI64::new(0),
            evicted_local_file_count: AtomicI64::new(0),
            evicted_dfs_file_count: AtomicI64::new(0),
            committed_store,
            recovery_db_lock: Mutex::new(()),
            pending_deleted_committed_shuffles: Mutex::new(HashSet::new()),
            committed_saver_loop: Mutex::new(None),
            storage_scheduler: Mutex::new(None),
            db_delete_exit_requested: AtomicBool::new(false),
            closed: AtomicBool::new(false),
        });

        // Wire cycle-free DeviceMonitor (using custom probe & clock when monitor is enabled).
        let weak_observer: Arc<dyn DeviceObserver> = Arc::new(WeakDeviceObserver {
            manager: Arc::downgrade(&manager),
        });
        let device_monitor: Arc<dyn DeviceMonitor> =
            if conf.worker_disk_monitor_enabled().unwrap_or(true) {
                Arc::new(LocalDeviceMonitor::with_probe_and_clock(
                    conf.clone(),
                    weak_observer,
                    device_infos,
                    disk_infos,
                    worker_source.clone(),
                    Arc::clone(&disk_check_probe),
                    Arc::clone(&clock),
                ))
            } else {
                create_device_monitor(
                    &conf,
                    weak_observer,
                    device_infos,
                    disk_infos,
                    worker_source.clone(),
                )
            };
        let _ = manager.device_monitor.set(Arc::clone(&device_monitor));

        // Wire cycle-free StoragePolicy holding WeakTierStorageManager (no Arc cycle).
        let weak_tier_manager: Arc<dyn TierStorageManager> = Arc::new(WeakTierStorageManager {
            manager: Arc::downgrade(&manager),
        });
        let mut policy = StoragePolicy::new(conf.clone(), weak_tier_manager, worker_source.clone());
        if let Some(ref mm) = memory_manager {
            policy = policy.with_memory_manager(Arc::clone(mm));
        }
        if let Some(ref cc) = explicit_congestion_controller {
            policy = policy.with_congestion_controller(Arc::clone(cc));
        }
        if let Some(ref rt) = runtime_handle {
            policy = policy.with_runtime_handle(rt.clone());
        }
        if let Some(order) = options.create_file_order_override {
            policy = policy.with_create_file_order(order);
        }
        if let Some(evict) = options.evict_file_order_override {
            policy = policy.with_evict_file_order(evict);
        }
        let _ = manager.storage_policy.set(Arc::new(policy));

        // Initialize per-mount LocalFlushers attached to DeviceMonitor.
        let local_flusher_buf_size = conf
            .worker_flusher_buffer_size()
            .map_err(conf_err)?
            .max(1024) as usize;
        let mut total_local_threads = 0usize;
        for mount_point in &manager.disk_mount_order {
            if let Some(shared_disk) = manager.disk_infos.get(mount_point) {
                let (thread_count, storage_type) = {
                    let guard = shared_disk.read();
                    (guard.thread_count.max(1), guard.storage_type)
                };
                let flusher = LocalFlusher::with_options(
                    worker_source.clone(),
                    Arc::clone(&device_monitor),
                    thread_count,
                    max_components,
                    mount_point.clone(),
                    storage_type,
                    Some(FlushTimeMetric::Disk(Arc::clone(shared_disk))),
                    local_flusher_buf_size,
                    base_flusher_options.clone(),
                );
                manager.local_flushers.insert(mount_point.clone(), flusher);
                total_local_threads += thread_count;
            }
        }
        manager
            .total_local_flusher_threads
            .store(total_local_threads, Ordering::Release);

        // Populate initial usable/total disk space so healthy_local_working_dirs() is immediately ready.
        if options.update_disk_infos_on_init && !manager.disk_infos.is_empty() {
            manager.update_disk_infos();
        }

        // Reload committed FileInfos from redb and discard stale/partial/uncommitted local files.
        if manager.worker_graceful_shutdown {
            manager.reload_and_clean_file_infos(options.delete_db_entries_on_reload);
        }

        // Clean up expired app directories on local disks before startup registration.
        let expire_before = (manager.clock)().saturating_sub(manager.storage_expire_dir_timeout);
        manager.cleanup_expired_app_dirs(expire_before);
        if !manager.check_if_working_dir_cleaned() {
            warn!(
                "Worker still has residual files in the working directory before registering with Master; \
                 consider increasing celeborn.worker.checkFileClean.timeout."
            );
        } else {
            info!("Successfully verified working directories are clean.");
        }

        // Optionally register with MemoryManager as both MemoryPressureListener and MemoryFileEvictor.
        if options.register_with_memory_manager {
            if let Some(ref mm) = memory_manager {
                let _ = manager.register_with_memory_manager(mm);
            }
        }

        // Start periodic background tasks (committed file-info saver + expired app dir cleaner).
        if options.start_background_tasks {
            manager.start_background_tasks();
        }

        Ok(manager)
    }

    /// Starts periodic background threads for committed-file-info persistence (when recovery is
    /// enabled) and expired application directory cleanup. Safe to call multiple times (idempotent).
    pub fn start_background_tasks(self: &Arc<Self>) {
        if self.is_closed() {
            return;
        }
        if self.worker_graceful_shutdown && self.committed_store.is_some() {
            let mut slot = self.committed_saver_loop.lock();
            if slot.is_none() {
                let weak_sm = Arc::downgrade(self);
                let interval = self.save_committed_file_info_interval;
                let sync = self.save_committed_file_info_sync;
                let handle = BackgroundLoopHandle::spawn(
                    "worker-storage-manager-committed-fileinfo-saver",
                    interval,
                    true,
                    move || {
                        let Some(sm) = weak_sm.upgrade() else {
                            return;
                        };
                        if sm.is_closed() {
                            return;
                        }
                        if sm.committed_dirty.swap(false, Ordering::AcqRel) {
                            if let Err(err) = sm.flush_committed_file_infos_now(Some(sync)) {
                                // Restore dirty flag so next tick retries persistence.
                                sm.committed_dirty.store(true, Ordering::Release);
                                error!(error = %err, "Periodic save of committed file infos failed");
                            }
                        }
                    },
                );
                *slot = Some(handle);
            }
        }

        let mut sched = self.storage_scheduler.lock();
        if sched.is_none() {
            let weak_sm = Arc::downgrade(self);
            let handle = BackgroundLoopHandle::spawn(
                "worker-storage-manager-scheduler",
                EXPIRED_APP_DIR_CLEAN_INTERVAL,
                true,
                move || {
                    let Some(sm) = weak_sm.upgrade() else {
                        return;
                    };
                    if sm.is_closed() {
                        return;
                    }
                    let expire_before = (sm.clock)().saturating_sub(sm.storage_expire_dir_timeout);
                    sm.cleanup_expired_app_dirs(expire_before);
                },
            );
            *sched = Some(handle);
        }
    }

    /// Registers this `StorageManager` on `memory_manager` as both a [`MemoryPressureListener`]
    /// (for trim/flush actions) and the [`MemoryFileEvictor`] (for largest-first memory-tier
    /// eviction under memory pressure).
    pub fn register_with_memory_manager(
        self: &Arc<Self>,
        memory_manager: &Arc<MemoryManager>,
    ) -> ListenerId {
        let mut id_guard = self.memory_listener_id.lock();
        if let Some(existing) = *id_guard {
            return existing;
        }
        let listener: Arc<dyn MemoryPressureListener> =
            Arc::clone(self) as Arc<dyn MemoryPressureListener>;
        let evictor: Arc<dyn MemoryFileEvictor> = Arc::clone(self) as Arc<dyn MemoryFileEvictor>;
        let id = memory_manager.register_memory_listener(listener);
        memory_manager.set_memory_file_evictor(evictor);
        *id_guard = Some(id);
        id
    }

    /// Starts periodic background local device health checks (`DeviceMonitor.startCheck`).
    pub fn start_device_monitor(&self) {
        self.device_monitor().start_check();
    }

    // ------------------------------------------------------------------------
    // Accessors
    // ------------------------------------------------------------------------

    #[inline]
    pub fn conf(&self) -> &CelebornConf {
        &self.conf
    }

    #[inline]
    pub fn worker_source(&self) -> &MetricsSource {
        &self.worker_source
    }

    #[inline]
    pub fn storage_policy(&self) -> &Arc<StoragePolicy> {
        self.storage_policy
            .get()
            .expect("StoragePolicy initialized during StorageManager construction")
    }

    #[inline]
    pub fn device_monitor(&self) -> &Arc<dyn DeviceMonitor> {
        static EMPTY: OnceLock<Arc<dyn DeviceMonitor>> = OnceLock::new();
        self.device_monitor
            .get()
            .unwrap_or_else(|| EMPTY.get_or_init(empty_device_monitor))
    }

    #[inline]
    pub fn memory_manager(&self) -> Option<&Arc<MemoryManager>> {
        self.memory_manager.as_ref()
    }

    #[inline]
    pub fn congestion_controller(&self) -> Option<&Arc<CongestionController>> {
        self.congestion_controller.as_ref()
    }

    #[inline]
    pub fn has_hdfs_storage(&self) -> bool {
        self.has_hdfs_storage
    }

    #[inline]
    pub fn has_s3_storage(&self) -> bool {
        self.has_s3_storage
    }

    #[inline]
    pub fn has_oss_storage(&self) -> bool {
        self.has_oss_storage
    }

    #[inline]
    pub fn remote_storage_dirs(&self) -> Option<&HashSet<(StorageType, String)>> {
        self.remote_storage_dirs.as_ref()
    }

    #[inline]
    pub fn hdfs_dir(&self) -> &str {
        &self.hdfs_dir
    }

    #[inline]
    pub fn s3_dir(&self) -> &str {
        &self.s3_dir
    }

    #[inline]
    pub fn oss_dir(&self) -> &str {
        &self.oss_dir
    }

    #[inline]
    pub fn worker_working_dir(&self) -> &str {
        &self.worker_working_dir
    }

    #[inline]
    pub fn worker_graceful_shutdown(&self) -> bool {
        self.worker_graceful_shutdown
    }

    #[inline]
    pub fn committed_file_info_store(&self) -> Option<&Arc<CommittedFileInfoStore>> {
        self.committed_store.as_ref()
    }

    #[inline]
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Returns `true` if a `redb` delete failure triggered `DbDeleteFailurePolicy::Exit`.
    #[inline]
    pub fn db_delete_exit_requested(&self) -> bool {
        self.db_delete_exit_requested.load(Ordering::Acquire)
    }

    /// Total number of flusher worker threads across local, HDFS, S3, and OSS flushers.
    #[inline]
    pub fn total_flusher_thread(&self) -> usize {
        self.total_local_flusher_threads.load(Ordering::Acquire)
            + self.total_hdfs_flusher_threads
            + self.total_s3_flusher_threads
            + self.total_oss_flusher_threads
    }

    /// Returns `true` if any local disk or remote DFS (HDFS/S3/OSS) storage tier is available.
    #[inline]
    pub fn local_or_dfs_storage_available(&self) -> bool {
        StorageInfo::oss_available_mask(self.active_types)
            || StorageInfo::s3_available_mask(self.active_types)
            || StorageInfo::hdfs_available_mask(self.active_types)
            || StorageInfo::local_disk_available_mask(self.active_types)
            || !self.hdfs_dir.is_empty()
            || !self.disk_infos.is_empty()
            || !self.s3_dir.is_empty()
            || !self.oss_dir.is_empty()
            || !self.dfs_filesystems.read().is_empty()
    }

    /// Returns the map of configured local device infos (`deviceName -> DeviceInfo`).
    #[inline]
    pub fn device_infos(&self) -> &HashMap<String, DeviceInfo> {
        &self.device_infos
    }

    /// Returns the shared mutable map of local disk infos (`mountPoint -> SharedDiskInfo`).
    #[inline]
    pub fn disk_infos(&self) -> &HashMap<String, SharedDiskInfo> {
        &self.disk_infos
    }

    /// Returns the set of configured local disk mount points.
    #[inline]
    pub fn mount_points(&self) -> &HashSet<String> {
        &self.mount_points
    }

    /// Returns a cloned snapshot of all local [`DiskInfo`] entries in deterministic mount order.
    pub fn local_disks_snapshot(&self) -> Vec<DiskInfo> {
        self.disk_mount_order
            .iter()
            .filter_map(|mp| self.disk_infos.get(mp).map(|d| d.read().clone()))
            .collect()
    }

    /// Returns the remote [`DiskInfo`] entries (HDFS/S3/OSS).
    pub fn remote_disk_infos(&self) -> &[DiskInfo] {
        &self.remote_disk_infos
    }

    /// Returns a cloned snapshot of all local and remote [`DiskInfo`] entries.
    pub fn all_disks_snapshot(&self) -> Vec<DiskInfo> {
        let mut disks = self.local_disks_snapshot();
        disks.extend(self.remote_disk_infos.iter().cloned());
        disks
    }

    /// Returns all working directories belonging to currently healthy local disks.
    pub fn healthy_local_working_dirs(&self) -> Vec<PathBuf> {
        self.local_disks_snapshot()
            .into_iter()
            .filter(DiskInfo::is_healthy)
            .flat_map(|d| d.dirs)
            .collect()
    }

    /// Returns the [`LocalFlusher`] bound to `mount_point`, if present.
    pub fn local_flusher(&self, mount_point: &str) -> Option<Arc<LocalFlusher>> {
        self.local_flushers.get(mount_point).map(|f| Arc::clone(&f))
    }

    #[inline]
    pub fn hdfs_flusher(&self) -> Option<&Arc<HdfsFlusher>> {
        self.hdfs_flusher.as_ref()
    }

    #[inline]
    pub fn s3_flusher(&self) -> Option<&Arc<S3Flusher>> {
        self.s3_flusher.as_ref()
    }

    #[inline]
    pub fn oss_flusher(&self) -> Option<&Arc<OssFlusher>> {
        self.oss_flusher.as_ref()
    }

    /// Returns `true` if a disk cleaner pool is currently registered for `mount_point`.
    pub fn has_disk_operator(&self, mount_point: &str) -> bool {
        self.disk_operators.contains_key(mount_point)
    }

    /// Returns the number of active per-mount disk cleaner pools.
    pub fn disk_operator_count(&self) -> usize {
        self.disk_operators.len()
    }

    /// Total number of memory-tier files evicted to any lower tier.
    #[inline]
    pub fn evicted_file_count(&self) -> i64 {
        self.evicted_file_count.load(Ordering::Acquire)
    }

    /// Number of memory-tier files evicted to local disks (`HDD`/`SSD`).
    #[inline]
    pub fn evicted_local_file_count(&self) -> i64 {
        self.evicted_local_file_count.load(Ordering::Acquire)
    }

    /// Number of memory-tier files evicted to remote DFS (`HDFS`/`S3`/`OSS`).
    #[inline]
    pub fn evicted_dfs_file_count(&self) -> i64 {
        self.evicted_dfs_file_count.load(Ordering::Acquire)
    }

    /// Number of currently active memory-tier partition writers.
    #[inline]
    pub fn memory_writers_count(&self) -> usize {
        self.memory_writers.len()
    }

    /// Total flushed byte size of all active disk/DFS shuffle files.
    pub fn get_active_shuffle_size(&self) -> i64 {
        self.disk_file_infos
            .iter()
            .map(|entry| {
                entry
                    .value()
                    .iter()
                    .map(|f| f.value().file_length())
                    .sum::<i64>()
            })
            .sum()
    }

    /// Total count of active disk/DFS shuffle files.
    pub fn get_active_shuffle_file_count(&self) -> i64 {
        self.disk_file_infos
            .iter()
            .map(|entry| entry.value().len() as i64)
            .sum()
    }

    /// Total flushed byte size of all active memory-tier shuffle files.
    pub fn get_memory_shuffle_size(&self) -> i64 {
        self.memory_file_infos
            .iter()
            .map(|entry| {
                entry
                    .value()
                    .iter()
                    .map(|f| f.value().file_length())
                    .sum::<i64>()
            })
            .sum()
    }

    /// Returns the set of all active shuffle keys tracked across disk/DFS and memory tiers.
    pub fn shuffle_key_set(&self) -> HashSet<String> {
        let mut keys = HashSet::new();
        for entry in &self.disk_file_infos {
            keys.insert(entry.key().clone());
        }
        for entry in &self.memory_file_infos {
            if !entry.value().is_empty() {
                keys.insert(entry.key().clone());
            }
        }
        keys
    }

    /// Returns the set of shuffle keys currently having committed file infos.
    pub fn committed_shuffle_key_set(&self) -> HashSet<String> {
        self.committed_file_infos
            .iter()
            .filter(|e| !e.value().is_empty())
            .map(|e| e.key().clone())
            .collect()
    }

    /// Produces a point-in-time snapshot of all committed [`DiskFileInfo`] maps for `redb`
    /// persistence.
    pub fn committed_file_infos_snapshot(&self) -> CommittedFileInfoSnapshot {
        let mut snapshot = HashMap::with_capacity(self.committed_file_infos.len());
        for entry in &self.committed_file_infos {
            let files: HashMap<String, Arc<DiskFileInfo>> = entry
                .value()
                .iter()
                .map(|f| (f.key().clone(), Arc::clone(f.value())))
                .collect();
            if !files.is_empty() {
                snapshot.insert(entry.key().clone(), files);
            }
        }
        snapshot
    }

    // ------------------------------------------------------------------------
    // Recovery DB Reload & Persistence
    // ------------------------------------------------------------------------

    /// Reloads committed [`DiskFileInfo`] maps from `redb`, filters out stale local entries whose
    /// files no longer exist on disk, and removes residual uncommitted/partial local files inside
    /// recovered shuffle directories so partial/uncommitted/stale data is never published.
    fn reload_and_clean_file_infos(&self, delete_after_reload: bool) {
        let Some(ref store) = self.committed_store else {
            return;
        };

        let reloaded = {
            let _db_guard = self.recovery_db_lock.lock();
            match store.reload_committed_file_infos(Some(&self.mount_points), delete_after_reload) {
                Ok(map) => map,
                Err(err) => {
                    error!(error = %err, "Failed to reload committed file infos from recovery DB");
                    return;
                }
            }
        };

        let mut stale_shuffles_to_prune = Vec::new();
        let mut recovered_apps: HashSet<String> = HashSet::new();

        for (shuffle_key, files) in reloaded {
            let valid_disk_map = DashMap::new();
            let valid_committed_map = DashMap::new();
            let mut pruned_any = false;

            for (file_name, disk_file_info) in files {
                let exists = if disk_file_info.is_dfs() {
                    true
                } else {
                    let orig = Path::new(disk_file_info.file_path());
                    let sorted = PathBuf::from(disk_file_info.sorted_path());
                    orig.exists() || sorted.exists()
                };
                if !exists {
                    warn!(
                        shuffle_key = %shuffle_key,
                        file_name = %file_name,
                        file_path = %disk_file_info.file_path(),
                        "Discarding stale recovery entry whose local shuffle file no longer exists"
                    );
                    pruned_any = true;
                    continue;
                }
                let arc_info = Arc::new(disk_file_info);
                valid_disk_map.insert(file_name.clone(), Arc::clone(&arc_info));
                valid_committed_map.insert(file_name, arc_info);
            }

            if valid_disk_map.is_empty() {
                stale_shuffles_to_prune.push(shuffle_key);
                continue;
            }

            if let Ok((app_id, _)) = split_shuffle_key(&shuffle_key) {
                recovered_apps.insert(app_id.to_string());
            }

            debug!(
                shuffle_key = %shuffle_key,
                file_count = valid_disk_map.len(),
                "Reloaded committed shuffle files from recovery DB"
            );
            self.disk_file_infos
                .insert(shuffle_key.clone(), valid_disk_map);
            self.committed_file_infos
                .insert(shuffle_key.clone(), valid_committed_map);

            if pruned_any && !delete_after_reload {
                let _db_guard = self.recovery_db_lock.lock();
                if let Some(files_map) = self.committed_file_infos.get(&shuffle_key) {
                    let snapshot: HashMap<String, Arc<DiskFileInfo>> = files_map
                        .iter()
                        .map(|e| (e.key().clone(), Arc::clone(e.value())))
                        .collect();
                    if let Err(err) = store.save_shuffle(&shuffle_key, &snapshot, Some(true)) {
                        warn!(
                            shuffle_key = %shuffle_key,
                            error = %err,
                            "Failed to update pruned shuffle entry in recovery DB"
                        );
                    }
                }
            }
        }

        if !stale_shuffles_to_prune.is_empty() && !delete_after_reload {
            let _db_guard = self.recovery_db_lock.lock();
            if let Err(err) = store.delete_expired_shuffles(&stale_shuffles_to_prune) {
                warn!(error = %err, "Failed to prune stale empty shuffle keys from recovery DB");
            }
        }

        // Clean residual uncommitted/partial files inside recovered application directories so
        // pre-crash partial writes are discarded immediately on startup.
        self.clean_uncommitted_local_files_for_recovered_apps(&recovered_apps);
    }

    fn clean_uncommitted_local_files_for_recovered_apps(&self, recovered_apps: &HashSet<String>) {
        if recovered_apps.is_empty() {
            return;
        }
        for disk in self.local_disks_snapshot() {
            if disk.status != DiskStatus::Healthy && disk.status != DiskStatus::HighDiskUsage {
                continue;
            }
            for working_dir in &disk.dirs {
                if !working_dir.exists() {
                    continue;
                }
                for app_id in recovered_apps {
                    let app_dir = working_dir.join(app_id);
                    let Ok(shuffle_entries) = fs::read_dir(&app_dir) else {
                        continue;
                    };
                    for shuffle_entry in shuffle_entries.flatten() {
                        let shuffle_path = shuffle_entry.path();
                        let Ok(shuffle_id_str) = shuffle_entry.file_name().into_string() else {
                            continue;
                        };
                        let Ok(shuffle_id) = shuffle_id_str.parse::<i32>() else {
                            continue;
                        };
                        let shuffle_key = make_shuffle_key(app_id, shuffle_id);
                        match self.committed_file_infos.get(&shuffle_key) {
                            None => {
                                // Uncommitted shuffle directory under a recovered app -> delete.
                                debug!(
                                    path = %shuffle_path.display(),
                                    shuffle_key = %shuffle_key,
                                    "Removing uncommitted shuffle directory during recovery"
                                );
                                delete_directory_with_retry(&shuffle_path);
                            }
                            Some(committed_files) => {
                                let Ok(file_entries) = fs::read_dir(&shuffle_path) else {
                                    continue;
                                };
                                for file_entry in file_entries.flatten() {
                                    let entry_path = file_entry.path();
                                    let Ok(entry_name) = file_entry.file_name().into_string()
                                    else {
                                        continue;
                                    };
                                    let base = base_partition_file_name(&entry_name);
                                    if !committed_files.contains_key(base) {
                                        debug!(
                                            path = %entry_path.display(),
                                            shuffle_key = %shuffle_key,
                                            "Removing uncommitted/partial partition file during recovery"
                                        );
                                        if entry_path.is_dir() {
                                            delete_directory_with_retry(&entry_path);
                                        } else {
                                            let _ = fs::remove_file(&entry_path);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    /// Immediately persists all committed [`DiskFileInfo`] entries to `redb` (and deletes any
    /// shuffle keys whose committed file set became empty) using `sync_override` (or the
    /// configured `saveCommittedFileInfo.sync` when `None`).
    ///
    /// Serialized with `recovery_db_lock` against [`cleanup_expired_shuffle_key`](Self::cleanup_expired_shuffle_key)
    /// and [`clean_file`](Self::clean_file) so expired or emptied shuffles can never be resurrected.
    pub fn flush_committed_file_infos_now(
        &self,
        sync_override: Option<bool>,
    ) -> RecoveryDbResult<()> {
        let Some(ref store) = self.committed_store else {
            return Ok(());
        };
        let _db_guard = self.recovery_db_lock.lock();
        let snapshot = self.committed_file_infos_snapshot();
        let keys_to_delete: Vec<String> = {
            let mut pending = self.pending_deleted_committed_shuffles.lock();
            // Do not delete a key that received new committed files after previously becoming empty.
            pending.retain(|k| !snapshot.contains_key(k));
            pending.iter().cloned().collect()
        };
        if snapshot.is_empty() && keys_to_delete.is_empty() {
            return Ok(());
        }
        let sync = sync_override.unwrap_or(self.save_committed_file_info_sync);
        debug!(
            shuffles = snapshot.len(),
            deletes = keys_to_delete.len(),
            sync,
            "Flushing committed file infos to recovery DB"
        );
        if !snapshot.is_empty() {
            store.save_all(&snapshot, sync)?;
        }
        if !keys_to_delete.is_empty() {
            match store.delete_expired_shuffles(&keys_to_delete)? {
                DeleteFailureOutcome::Succeeded => {
                    let mut pending = self.pending_deleted_committed_shuffles.lock();
                    for k in &keys_to_delete {
                        pending.remove(k);
                    }
                }
                DeleteFailureOutcome::Ignored { failed_keys } => {
                    let failed_set: HashSet<&str> =
                        failed_keys.iter().map(String::as_str).collect();
                    let mut pending = self.pending_deleted_committed_shuffles.lock();
                    for k in &keys_to_delete {
                        if !failed_set.contains(k.as_str()) {
                            pending.remove(k);
                        }
                    }
                }
                DeleteFailureOutcome::ExitRequested { .. } => {
                    self.db_delete_exit_requested.store(true, Ordering::Release);
                }
            }
        }
        Ok(())
    }

    /// Signals the periodic committed-file-info saver thread to flush promptly.
    pub fn trigger_committed_file_info_flush(&self) {
        self.committed_dirty.store(true, Ordering::Release);
        if let Some(ref loop_handle) = *self.committed_saver_loop.lock() {
            loop_handle.wake();
        }
    }

    /// Stops the periodic committed-file-info saver thread (waiting up to
    /// `saveCommittedFileInfo.interval`) and executes a final `sync = true` write-through commit
    /// of all committed file infos (and pending empty-shuffle deletions) to `redb`.
    ///
    /// Mirrors `StorageManager.saveAllCommittedFileInfosToDB`.
    pub fn save_all_committed_file_infos_to_db(&self) {
        if let Some(loop_handle) = self.committed_saver_loop.lock().take() {
            loop_handle.stop_and_join(self.save_committed_file_info_interval);
        }
        if self.committed_store.is_none() {
            return;
        }
        if let Err(err) = self.flush_committed_file_infos_now(Some(true)) {
            error!(
                error = %err,
                "Final write-through save of committed file infos to recovery DB failed"
            );
        } else {
            self.committed_dirty.store(false, Ordering::Release);
            debug!("Saved all committed file infos to recovery DB");
        }
    }

    /// Evicts all active memory-tier writers to local disk/DFS so committed in-memory partitions
    /// are persisted to `redb` during graceful shutdown.
    ///
    /// Mirrors `StorageManager.saveAllMemoryStorageFileInfosToDB`.
    pub fn save_all_memory_storage_file_infos_to_db(&self) {
        let writers: Vec<Arc<PartitionDataWriter>> = self
            .memory_writers
            .iter()
            .map(|e| Arc::clone(&e.value().1))
            .collect();

        for writer in writers {
            let was_closed = writer.is_closed();
            match writer.evict(false) {
                Ok(true) => {
                    if was_closed {
                        if let Err(err) = writer.close() {
                            error!(
                                writer = %writer,
                                error = %err,
                                "Failed to finalize evicted committed memory writer during graceful shutdown"
                            );
                        }
                    }
                }
                Ok(false) => {}
                Err(err) => {
                    error!(
                        writer = %writer,
                        error = %err,
                        "Failed to evict memory writer during graceful shutdown"
                    );
                }
            }
        }
    }

    // ------------------------------------------------------------------------
    // PartitionDataWriter & File Creation
    // ------------------------------------------------------------------------

    /// Lazily ensures the shared S3 multipart upload client state is initialized.
    ///
    /// Mirrors `StorageManager.ensureS3MultipartUploaderSharedState`.
    pub fn ensure_s3_multipart_uploader_shared_state(
        &self,
    ) -> io::Result<Arc<S3MultipartUploadHandlerSharedState>> {
        let mut guard = self.s3_multipart_shared_state.lock();
        if let Some(ref existing) = *guard {
            return Ok(Arc::clone(existing));
        }

        if let Some(client) = self
            .dfs_filesystems
            .read()
            .get(&StorageType::S3)
            .and_then(|fs| fs.s3_client())
        {
            *guard = Some(Arc::clone(&client));
            return Ok(client);
        }

        if !self.has_s3_storage {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "S3 is not configured",
            ));
        }

        let client = TierWriterHelper::get_s3_multipart_upload_handler_shared_state(&self.conf)
            .map_err(remote_err_to_io)?
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "S3 is not configured"))?;
        info!(
            bucket = %client.bucket(),
            endpoint = %client.endpoint(),
            "Initialized S3 multipart upload shared state"
        );
        *guard = Some(Arc::clone(&client));
        self.dfs_filesystems
            .write()
            .entry(StorageType::S3)
            .or_insert_with(|| Arc::new(S3FileSystemAdapter::new(Arc::clone(&client))));
        Ok(client)
    }

    /// Ensures S3 backend state is initialized for `(app_id, shuffle_id)`.
    ///
    /// Mirrors `StorageManager.ensureS3DirectoryForShuffleKey`.
    pub fn ensure_s3_directory_for_shuffle_key(
        &self,
        app_id: &str,
        shuffle_id: i32,
    ) -> io::Result<()> {
        if self.dfs_filesystems.read().contains_key(&StorageType::S3)
            && self.s3_multipart_shared_state.lock().is_none()
            && !self.has_s3_storage
        {
            // Custom mock DfsFileSystem injected without a live S3Client.
            debug!(
                app_id,
                shuffle_id, "Using injected custom S3 DfsFileSystem for shuffle directory"
            );
            return Ok(());
        }
        let client = self.ensure_s3_multipart_uploader_shared_state()?;
        let prefix = client.shuffle_prefix(&self.worker_working_dir, app_id, shuffle_id);
        debug!(
            bucket = %client.bucket(),
            prefix = %prefix,
            "Prepared S3 shuffle prefix"
        );
        Ok(())
    }

    /// Creates a [`PartitionDataWriter`] with default `partition_split_enabled = true` and
    /// `is_segment_granularity_visible = false`.
    #[allow(clippy::too_many_arguments)]
    pub fn create_partition_data_writer_default(
        self: &Arc<Self>,
        app_id: &str,
        shuffle_id: i32,
        location: PartitionLocation,
        split_threshold: i64,
        split_mode: PartitionSplitMode,
        partition_type: PartitionType,
        range_read_filter: bool,
        user_identifier: UserIdentifier,
    ) -> io::Result<Arc<PartitionDataWriter>> {
        self.create_partition_data_writer(
            app_id,
            shuffle_id,
            location,
            split_threshold,
            split_mode,
            partition_type,
            range_read_filter,
            user_identifier,
            true,
            false,
        )
    }

    /// Creates a multi-tier [`PartitionDataWriter`] for the given partition reservation.
    ///
    /// Mirrors `StorageManager.createPartitionDataWriter`.
    #[allow(clippy::too_many_arguments)]
    pub fn create_partition_data_writer(
        self: &Arc<Self>,
        app_id: &str,
        shuffle_id: i32,
        location: PartitionLocation,
        split_threshold: i64,
        split_mode: PartitionSplitMode,
        partition_type: PartitionType,
        range_read_filter: bool,
        user_identifier: UserIdentifier,
        partition_split_enabled: bool,
        is_segment_granularity_visible: bool,
    ) -> io::Result<Arc<PartitionDataWriter>> {
        if self.healthy_local_working_dirs().is_empty()
            && self.remote_storage_dirs.is_none()
            && self.dfs_filesystems.read().is_empty()
        {
            return Err(io::Error::other("No available working dirs!"));
        }

        let context = Arc::new(PartitionDataWriterContext::new(
            split_threshold,
            split_mode,
            range_read_filter,
            location,
            app_id,
            shuffle_id,
            user_identifier,
            partition_type,
            partition_split_enabled,
            is_segment_granularity_visible,
        ));

        self.create_partition_data_writer_with_context(context)
    }

    /// Creates a [`PartitionDataWriter`] from a pre-constructed [`PartitionDataWriterContext`].
    pub fn create_partition_data_writer_with_context(
        self: &Arc<Self>,
        context: Arc<PartitionDataWriterContext>,
    ) -> io::Result<Arc<PartitionDataWriter>> {
        if self.healthy_local_working_dirs().is_empty()
            && self.remote_storage_dirs.is_none()
            && self.dfs_filesystems.read().is_empty()
        {
            return Err(io::Error::other("No available working dirs!"));
        }

        let weak_tier_manager: Arc<dyn TierStorageManager> = Arc::new(WeakTierStorageManager {
            manager: Arc::downgrade(self),
        });
        PartitionDataWriter::new(
            weak_tier_manager,
            Arc::clone(self.storage_policy()),
            self.worker_source.clone(),
            &self.conf,
            Arc::clone(self.device_monitor()),
            context,
        )
    }

    /// Convenience helper mirroring `StorageManager.createFile(context, useMemoryShuffle)`.
    pub fn create_file(
        &self,
        context: &PartitionDataWriterContext,
        use_memory_shuffle: bool,
    ) -> io::Result<(Option<Arc<MemoryFileInfo>>, Option<CreatedDiskFile>)> {
        let location = context.partition_location();
        let mem_available = self
            .effective_memory_manager()
            .is_some_and(|mm| mm.memory_file_storage_available());

        if use_memory_shuffle
            && context.partition_type() == PartitionType::Reduce
            && location.storage_info.is_memory_available()
            && mem_available
        {
            let mem_info = TierStorageManager::create_memory_file_info(
                self,
                context.app_id(),
                context.shuffle_id(),
                &location.file_name(),
                context.user_identifier(),
                context.partition_type(),
                context.is_partition_split_enabled(),
            )?;
            Ok((Some(mem_info), None))
        } else if location.storage_info.is_local_disk_available()
            || location.storage_info.is_hdfs_available()
            || location.storage_info.is_s3_available()
            || location.storage_info.is_oss_available()
        {
            let created = TierStorageManager::create_disk_file(
                self,
                location,
                context.app_id(),
                context.shuffle_id(),
                &location.file_name(),
                context.user_identifier(),
                context.partition_type(),
                context.is_partition_split_enabled(),
                None,
            )?;
            Ok((None, Some(created)))
        } else {
            Ok((None, None))
        }
    }

    // ------------------------------------------------------------------------
    // FileInfo Lookup & Single-File / Expired-Shuffle Cleanup
    // ------------------------------------------------------------------------

    /// Looks up the active [`WriterFileInfo`] (checking memory tier first, then disk/DFS).
    ///
    /// Mirrors `StorageManager.getFileInfo`.
    pub fn get_file_info(&self, shuffle_key: &str, file_name: &str) -> Option<WriterFileInfo> {
        if let Some(mem_map) = self.memory_file_infos.get(shuffle_key) {
            if let Some(mem_info) = mem_map.get(file_name) {
                return Some(WriterFileInfo::Memory(Arc::clone(mem_info.value())));
            }
        }
        if let Some(disk_map) = self.disk_file_infos.get(shuffle_key) {
            if let Some(disk_info) = disk_map.get(file_name) {
                return Some(WriterFileInfo::Disk(Arc::clone(disk_info.value())));
            }
        }
        None
    }

    /// Looks up a disk/DFS [`DiskFileInfo`] directly.
    pub fn get_disk_file_info(
        &self,
        shuffle_key: &str,
        file_name: &str,
    ) -> Option<Arc<DiskFileInfo>> {
        self.disk_file_infos
            .get(shuffle_key)
            .and_then(|m| m.get(file_name).map(|v| Arc::clone(v.value())))
    }

    /// Looks up a memory-tier [`MemoryFileInfo`] directly.
    pub fn get_memory_file_info(
        &self,
        shuffle_key: &str,
        file_name: &str,
    ) -> Option<Arc<MemoryFileInfo>> {
        self.memory_file_infos
            .get(shuffle_key)
            .and_then(|m| m.get(file_name).map(|v| Arc::clone(v.value())))
    }

    fn remove_file_info(&self, shuffle_key: &str, file_name: &str) -> Option<WriterFileInfo> {
        if let Some(mem_map) = self.memory_file_infos.get(shuffle_key) {
            if let Some((_, mem_info)) = mem_map.remove(file_name) {
                return Some(WriterFileInfo::Memory(mem_info));
            }
        }
        let removed_disk = self
            .disk_file_infos
            .get(shuffle_key)
            .and_then(|disk_map| disk_map.remove(file_name).map(|(_, info)| info));
        if let Some(disk_info) = removed_disk {
            if self.worker_graceful_shutdown {
                let _db_guard = self.recovery_db_lock.lock();
                let removed_committed = self
                    .committed_file_infos
                    .get(shuffle_key)
                    .is_some_and(|committed_map| committed_map.remove(file_name).is_some());
                if removed_committed {
                    let became_empty = self
                        .committed_file_infos
                        .remove_if(shuffle_key, |_, m| m.is_empty())
                        .is_some();
                    if became_empty {
                        if let Some(ref store) = self.committed_store {
                            match store.delete_shuffle(shuffle_key) {
                                Ok(DeleteFailureOutcome::Succeeded) => {
                                    self.pending_deleted_committed_shuffles
                                        .lock()
                                        .remove(shuffle_key);
                                }
                                Ok(DeleteFailureOutcome::Ignored { .. }) => {
                                    self.pending_deleted_committed_shuffles
                                        .lock()
                                        .insert(shuffle_key.to_string());
                                    self.committed_dirty.store(true, Ordering::Release);
                                }
                                Ok(DeleteFailureOutcome::ExitRequested { .. }) => {
                                    self.db_delete_exit_requested.store(true, Ordering::Release);
                                }
                                Err(err) => {
                                    warn!(
                                        shuffle_key = %shuffle_key,
                                        error = %err,
                                        "Failed to delete emptied shuffle key from recovery DB; scheduling retry"
                                    );
                                    self.pending_deleted_committed_shuffles
                                        .lock()
                                        .insert(shuffle_key.to_string());
                                    self.committed_dirty.store(true, Ordering::Release);
                                }
                            }
                        } else {
                            self.committed_dirty.store(true, Ordering::Release);
                        }
                    } else {
                        self.committed_dirty.store(true, Ordering::Release);
                    }
                }
            }
            return Some(WriterFileInfo::Disk(disk_info));
        }
        None
    }

    /// Removes and destroys a single partition file (including aborting active writers / S3
    /// multipart uploads and deleting local/remote files).
    ///
    /// Mirrors `StorageManager.cleanFile`.
    pub fn clean_file(&self, shuffle_key: &str, file_name: &str) {
        let Some(file_info) = self.remove_file_info(shuffle_key, file_name) else {
            return;
        };
        let had_writer = self.clean_file_internal_with_presence(shuffle_key, &file_info);
        match &file_info {
            WriterFileInfo::Memory(mem_info) => {
                let released = mem_info.release_memory_buffers() as i64;
                if released > 0 {
                    if let Some(mm) = self.effective_memory_manager() {
                        mm.release_memory_file_storage(released);
                    }
                }
            }
            WriterFileInfo::Disk(disk_info) => {
                if !had_writer {
                    if disk_info.is_local_disk() {
                        disk_info.delete_local_files();
                    } else if let Some(fs) = self.dfs_file_system(disk_info.storage_type()) {
                        let paths = disk_info.all_dfs_paths();
                        let _ = block_on_remote(self.runtime_handle.as_ref(), async {
                            for p in &paths {
                                let _ = fs.delete(p, false).await;
                            }
                            Ok(())
                        });
                    }
                }
            }
        }
    }

    /// Destroys any active writer owning `file_info`. Returns `true` if `file_info` is a DFS file
    /// (HDFS/S3/OSS), mirroring `StorageManager.cleanFileInternal`.
    pub fn clean_file_internal(
        &self,
        shuffle_key: &str,
        file_info: Option<&WriterFileInfo>,
    ) -> bool {
        let Some(info) = file_info else {
            return false;
        };
        let _ = self.clean_file_internal_with_presence(shuffle_key, info);
        matches!(info, WriterFileInfo::Disk(d) if d.is_dfs())
    }

    /// Destroys the active writer for `file_info` if present, returning `true` if a writer was
    /// found and destroyed.
    fn clean_file_internal_with_presence(
        &self,
        shuffle_key: &str,
        file_info: &WriterFileInfo,
    ) -> bool {
        match file_info {
            WriterFileInfo::Disk(info) => {
                let file_path = info.file_path();
                if info.is_hdfs() {
                    if let Some((_, writer)) = self.hdfs_writers.remove(file_path) {
                        writer.destroy(io::Error::other(format!(
                            "Destroy FileWriter {writer} caused by shuffle {shuffle_key} expired."
                        )));
                        return true;
                    }
                } else if info.is_s3() {
                    if let Some((_, writer)) = self.s3_writers.remove(file_path) {
                        writer.destroy(io::Error::other(format!(
                            "Destroy FileWriter {writer} caused by shuffle {shuffle_key} expired."
                        )));
                        return true;
                    }
                } else if info.is_oss() {
                    if let Some((_, writer)) = self.oss_writers.remove(file_path) {
                        writer.destroy(io::Error::other(format!(
                            "Destroy FileWriter {writer} caused by shuffle {shuffle_key} expired."
                        )));
                        return true;
                    }
                } else if let Some(working_dir) = info
                    .path()
                    .parent()
                    .and_then(Path::parent)
                    .and_then(Path::parent)
                {
                    if let Some(writers) = self.working_dir_writers.get(working_dir) {
                        if let Some((_, writer)) = writers.remove(file_path) {
                            writer.destroy(io::Error::other(format!(
                                "Destroy FileWriter {writer} caused by shuffle {shuffle_key} expired."
                            )));
                            return true;
                        }
                    }
                }
                false
            }
            WriterFileInfo::Memory(m_info) => {
                let key = Arc::as_ptr(m_info) as usize;
                if let Some((_, (_, memory_writer))) = self.memory_writers.remove(&key) {
                    memory_writer.destroy(io::Error::other(format!(
                        "Destroy FileWriter {memory_writer} caused by shuffle {shuffle_key} expired."
                    )));
                    return true;
                }
                false
            }
        }
    }

    /// Thoroughly deletes all data, active writers, local directories, remote HDFS/S3/OSS
    /// directories/prefixes (including orphaned S3 multipart uploads), memory buffers, and `redb`
    /// recovery records for every shuffle key in `expired_shuffle_keys`.
    ///
    /// Mirrors `StorageManager.cleanupExpiredShuffleKey`.
    pub fn cleanup_expired_shuffle_key<I, S>(
        &self,
        expired_shuffle_keys: I,
        clean_db: bool,
    ) -> RecoveryDbResult<DeleteFailureOutcome>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut ignored_keys = Vec::new();
        let mut exit_requested: Option<DeleteFailureOutcome> = None;

        for raw_key in expired_shuffle_keys {
            let shuffle_key = raw_key.as_ref();
            info!(shuffle_key = %shuffle_key, "Cleanup expired shuffle");

            let mut expire_storage_types: HashSet<StorageType> = HashSet::new();
            let had_disk_entry =
                if let Some((_, removed_files)) = self.disk_file_infos.remove(shuffle_key) {
                    for entry in &removed_files {
                        let file_info = entry.value();
                        if self.clean_file_internal(
                            shuffle_key,
                            Some(&WriterFileInfo::Disk(Arc::clone(file_info))),
                        ) {
                            expire_storage_types.insert(file_info.storage_type());
                        }
                    }
                    true
                } else {
                    false
                };

            if had_disk_entry {
                if let Ok((app_id, shuffle_id)) = split_shuffle_key(shuffle_key) {
                    // Delete local shuffle directories across healthy / high-usage local disks.
                    for disk_info in self.local_disks_snapshot() {
                        if disk_info.status == DiskStatus::Healthy
                            || disk_info.status == DiskStatus::HighDiskUsage
                        {
                            for dir in &disk_info.dirs {
                                let shuffle_dir = dir.join(app_id).join(shuffle_id.to_string());
                                self.delete_directory(&shuffle_dir, &disk_info.mount_point);
                            }
                        }
                    }

                    // Delete remote HDFS / S3 / OSS shuffle trees (including S3 multipart abort).
                    for storage_type in expire_storage_types {
                        self.cleanup_remote_shuffle(storage_type, app_id, shuffle_id);
                    }
                }
            }

            // Always remove from committed_file_infos and purge from redb under recovery_db_lock
            // so a concurrent periodic saver cannot snapshot and resurrect an expired shuffle.
            {
                let _db_guard = self.recovery_db_lock.lock();
                let removed_committed = self.committed_file_infos.remove(shuffle_key).is_some();
                let had_pending_delete = self
                    .pending_deleted_committed_shuffles
                    .lock()
                    .contains(shuffle_key);
                if self.worker_graceful_shutdown
                    && clean_db
                    && (had_disk_entry || removed_committed || had_pending_delete)
                {
                    if let Some(ref store) = self.committed_store {
                        match store.delete_shuffle(shuffle_key)? {
                            DeleteFailureOutcome::Succeeded => {
                                self.pending_deleted_committed_shuffles
                                    .lock()
                                    .remove(shuffle_key);
                            }
                            DeleteFailureOutcome::Ignored { failed_keys } => {
                                ignored_keys.extend(failed_keys);
                            }
                            exit @ DeleteFailureOutcome::ExitRequested { .. } => {
                                self.db_delete_exit_requested.store(true, Ordering::Release);
                                if exit_requested.is_none() {
                                    exit_requested = Some(exit);
                                }
                            }
                        }
                    }
                }
            }

            // Clean up memory-tier files and release memory-file storage accounting.
            if let Some((_, memory_file_map)) = self.memory_file_infos.remove(shuffle_key) {
                let mm = self.effective_memory_manager();
                for entry in &memory_file_map {
                    let mem_info = entry.value();
                    let _ = self.clean_file_internal(
                        shuffle_key,
                        Some(&WriterFileInfo::Memory(Arc::clone(mem_info))),
                    );
                    let released = mem_info.release_memory_buffers() as i64;
                    if released > 0 {
                        if let Some(ref mm) = mm {
                            mm.release_memory_file_storage(released);
                        }
                    }
                }
            }
        }

        if let Some(exit) = exit_requested {
            return Ok(exit);
        }
        if !ignored_keys.is_empty() {
            return Ok(DeleteFailureOutcome::Ignored {
                failed_keys: ignored_keys,
            });
        }
        Ok(DeleteFailureOutcome::Succeeded)
    }

    fn cleanup_remote_shuffle(&self, storage_type: StorageType, app_id: &str, shuffle_id: i32) {
        match storage_type {
            StorageType::Hdfs => {
                let Some(fs) = self.dfs_file_system(StorageType::Hdfs) else {
                    return;
                };
                let res = if let Some(hdfs_client) = fs.hdfs_client() {
                    let working_dir = self.worker_working_dir.clone();
                    let app = app_id.to_string();
                    block_on_remote(self.runtime_handle.as_ref(), async move {
                        hdfs_client
                            .cleanup_shuffle(&working_dir, &app, shuffle_id)
                            .await
                            .map(|_| ())
                            .map_err(remote_err_to_io)
                    })
                } else {
                    let dir = join_remote_shuffle_dir(
                        &self.hdfs_dir,
                        &self.worker_working_dir,
                        app_id,
                        shuffle_id,
                    );
                    block_on_remote(self.runtime_handle.as_ref(), async move {
                        fs.delete(&dir, true)
                            .await
                            .map(|_| ())
                            .map_err(remote_err_to_io)
                    })
                };
                if let Err(err) = res {
                    warn!(
                        storage_type = %storage_type,
                        app_id,
                        shuffle_id,
                        error = %err,
                        "Clean expired HDFS shuffle failed"
                    );
                }
            }
            StorageType::S3 => {
                let s3_client = self.s3_multipart_upload_shared_state().or_else(|| {
                    self.dfs_file_system(StorageType::S3)
                        .and_then(|fs| fs.s3_client())
                });
                let res = if let Some(client) = s3_client {
                    let working_dir = self.worker_working_dir.clone();
                    let app = app_id.to_string();
                    block_on_remote(self.runtime_handle.as_ref(), async move {
                        client
                            .cleanup_shuffle(&working_dir, &app, shuffle_id)
                            .await
                            .map(|_| ())
                            .map_err(remote_err_to_io)
                    })
                } else if let Some(fs) = self.dfs_file_system(StorageType::S3) {
                    let dir = join_remote_shuffle_dir(
                        &self.s3_dir,
                        &self.worker_working_dir,
                        app_id,
                        shuffle_id,
                    );
                    block_on_remote(self.runtime_handle.as_ref(), async move {
                        fs.delete(&dir, true)
                            .await
                            .map(|_| ())
                            .map_err(remote_err_to_io)
                    })
                } else {
                    return;
                };
                if let Err(err) = res {
                    warn!(
                        storage_type = %storage_type,
                        app_id,
                        shuffle_id,
                        error = %err,
                        "Clean expired S3 shuffle failed"
                    );
                }
            }
            StorageType::Oss => {
                let oss_client = self.oss_client.lock().clone().or_else(|| {
                    self.dfs_file_system(StorageType::Oss)
                        .and_then(|fs| fs.s3_client())
                });
                let res = if let Some(client) = oss_client {
                    let working_dir = self.worker_working_dir.clone();
                    let app = app_id.to_string();
                    block_on_remote(self.runtime_handle.as_ref(), async move {
                        client
                            .cleanup_shuffle(&working_dir, &app, shuffle_id)
                            .await
                            .map(|_| ())
                            .map_err(remote_err_to_io)
                    })
                } else if let Some(fs) = self.dfs_file_system(StorageType::Oss) {
                    let dir = join_remote_shuffle_dir(
                        &self.oss_dir,
                        &self.worker_working_dir,
                        app_id,
                        shuffle_id,
                    );
                    block_on_remote(self.runtime_handle.as_ref(), async move {
                        fs.delete(&dir, true)
                            .await
                            .map(|_| ())
                            .map_err(remote_err_to_io)
                    })
                } else {
                    return;
                };
                if let Err(err) = res {
                    warn!(
                        storage_type = %storage_type,
                        app_id,
                        shuffle_id,
                        error = %err,
                        "Clean expired OSS shuffle failed"
                    );
                }
            }
            _ => {}
        }
    }

    /// Cleans up local application directories whose last-modified timestamp is older than
    /// `expire_before_ms` and whose application ID is not referenced by any active shuffle.
    ///
    /// Mirrors `StorageManager.cleanupExpiredAppDirs`.
    pub fn cleanup_expired_app_dirs(&self, expire_before_ms: i64) {
        let active_app_ids: HashSet<String> = self
            .shuffle_key_set()
            .into_iter()
            .filter_map(|key| split_shuffle_key(&key).ok().map(|(app, _)| app.to_string()))
            .collect();

        for disk_info in self.local_disks_snapshot() {
            if disk_info.status != DiskStatus::Healthy
                && disk_info.status != DiskStatus::HighDiskUsage
            {
                continue;
            }
            for working_dir in &disk_info.dirs {
                if !working_dir.exists() {
                    continue;
                }
                let Ok(entries) = fs::read_dir(working_dir) else {
                    continue;
                };
                for entry in entries.flatten() {
                    let app_dir = entry.path();
                    let app_name = entry.file_name().to_string_lossy().into_owned();
                    if active_app_ids.contains(&app_name) {
                        continue;
                    }
                    let modified_ms = entry
                        .metadata()
                        .ok()
                        .and_then(|m| m.modified().ok())
                        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                        .map(|d| d.as_millis().min(i64::MAX as u128) as i64)
                        .unwrap_or(i64::MAX);
                    if modified_ms < expire_before_ms {
                        self.delete_directory(&app_dir, &disk_info.mount_point);
                        info!(app_dir = %app_dir.display(), "Delete expired app dir");
                    }
                }
            }
        }
    }

    fn delete_directory(&self, dir: &Path, mount_point: &str) {
        if !dir.exists() {
            return;
        }
        let dir_owned = dir.to_path_buf();
        let task: CleanerTask = Box::new(move || {
            delete_directory_with_retry(&dir_owned);
        });
        if let Some(pool) = self.disk_operators.get(mount_point) {
            if let Err(returned_task) = pool.submit(task) {
                returned_task();
            }
        } else {
            task();
        }
    }

    /// Checks whether all local working directories (excluding apps with recovered file infos)
    /// and configured remote DFS working directories contain no residual files.
    ///
    /// Mirrors `StorageManager.checkIfWorkingDirCleaned`.
    pub fn check_if_working_dir_cleaned(&self) -> bool {
        let max_retries = self
            .conf
            .worker_check_file_clean_max_retries()
            .unwrap_or(5)
            .max(1);
        let timeout_ms = self
            .conf
            .worker_check_file_clean_timeout()
            .unwrap_or(1_000)
            .max(0) as u64;

        let active_app_ids: HashSet<String> = self
            .shuffle_key_set()
            .into_iter()
            .filter_map(|key| split_shuffle_key(&key).ok().map(|(app, _)| app.to_string()))
            .collect();

        for retry in 0..max_retries {
            let local_cleaned = !self
                .local_disks_snapshot()
                .into_iter()
                .filter(|d| d.status != DiskStatus::IoHang)
                .any(|disk_info| {
                    disk_info.dirs.iter().any(|working_dir| {
                        if !working_dir.exists() {
                            return false;
                        }
                        let Ok(entries) = fs::read_dir(working_dir) else {
                            return false;
                        };
                        entries.flatten().any(|entry| {
                            let name = entry.file_name().to_string_lossy().into_owned();
                            !active_app_ids.contains(&name)
                        })
                    })
                });

            let dfs_cleaned = self.check_remote_working_dirs_cleaned();
            if local_cleaned && dfs_cleaned {
                return true;
            }
            if retry + 1 < max_retries {
                info!(
                    attempt = retry + 2,
                    wait_ms = timeout_ms,
                    "Working directory files have not been cleaned up completely; retrying"
                );
                if timeout_ms > 0 {
                    thread::sleep(Duration::from_millis(timeout_ms));
                }
            }
        }
        false
    }

    fn check_remote_working_dirs_cleaned(&self) -> bool {
        let filesystems: Vec<(StorageType, Arc<dyn DfsFileSystem>)> = self
            .dfs_filesystems
            .read()
            .iter()
            .map(|(&st, fs)| (st, Arc::clone(fs)))
            .collect();

        for (storage_type, fs) in filesystems {
            let cleaned = match storage_type {
                StorageType::Hdfs => {
                    if let Some(hdfs_client) = fs.hdfs_client() {
                        let work_dir = self.worker_working_dir.clone();
                        match block_on_remote(self.runtime_handle.as_ref(), async move {
                            hdfs_client
                                .is_working_dir_cleaned(&work_dir)
                                .await
                                .map_err(remote_err_to_io)
                        }) {
                            Ok(v) => v,
                            Err(err) => {
                                error!(
                                    storage_type = %storage_type,
                                    error = %err,
                                    "checkIfWorkingDirCleaned failed for HDFS; assuming cleaned"
                                );
                                true
                            }
                        }
                    } else {
                        true
                    }
                }
                StorageType::S3 | StorageType::Oss => {
                    if let Some(s3_client) = fs.s3_client() {
                        let base_dir = if storage_type == StorageType::S3 {
                            &self.s3_dir
                        } else {
                            &self.oss_dir
                        };
                        let work_uri = if base_dir.is_empty() {
                            join_remote_working_dir(s3_client.prefix(), &self.worker_working_dir)
                        } else {
                            join_remote_working_dir(base_dir, &self.worker_working_dir)
                        };
                        let work_prefix = if storage_type == StorageType::Oss {
                            TierWriterHelper::extract_object_key(
                                &work_uri,
                                Some(s3_client.bucket()),
                            )
                            .unwrap_or_else(|_| {
                                self.worker_working_dir.trim_matches('/').to_string()
                            })
                        } else {
                            s3_client.resolve_key(&work_uri).unwrap_or_else(|_| {
                                self.worker_working_dir.trim_matches('/').to_string()
                            })
                        };
                        match block_on_remote(self.runtime_handle.as_ref(), async move {
                            s3_client
                                .is_working_dir_cleaned(&work_prefix)
                                .await
                                .map_err(remote_err_to_io)
                        }) {
                            Ok(v) => v,
                            Err(err) => {
                                error!(
                                    storage_type = %storage_type,
                                    error = %err,
                                    "checkIfWorkingDirCleaned failed for object storage; assuming cleaned"
                                );
                                true
                            }
                        }
                    } else {
                        true
                    }
                }
                _ => true,
            };
            if !cleaned {
                return false;
            }
        }
        true
    }

    // ------------------------------------------------------------------------
    // Disk Space Updates, Fetch Metrics & Resource Consumption
    // ------------------------------------------------------------------------

    /// Refreshes `actual_usable_space`, `total_space`, `avg_flush_time`, and `avg_fetch_time` on
    /// every non-failed local disk.
    ///
    /// Mirrors `StorageManager.updateDiskInfos`.
    pub fn update_disk_infos(&self) {
        let _guard = self.disk_update_lock.lock();

        for mount_point in &self.disk_mount_order {
            let Some(shared_disk) = self.disk_infos.get(mount_point) else {
                continue;
            };
            let (status, dirs, configured_usable_space) = {
                let d = shared_disk.read();
                (d.status, d.dirs.clone(), d.configured_usable_space)
            };
            if status == DiskStatus::IoHang || status == DiskStatus::ReadOrWriteFailure {
                continue;
            }

            let total_usage: i64 = dirs
                .iter()
                .map(|dir| {
                    self.working_dir_writers.get(dir).map_or(0_i64, |writers| {
                        writers
                            .iter()
                            .map(|w| {
                                w.value()
                                    .get_disk_file_info()
                                    .map_or(0_i64, |info| info.file_length())
                            })
                            .sum::<i64>()
                    })
                })
                .sum();

            match self.get_file_system_reported_space(mount_point) {
                Ok((fs_usable, fs_total)) => {
                    let actual_reserve_size = DiskUtils::get_actual_reserve_size_for_total(
                        fs_total,
                        self.disk_reserve_size,
                        self.disk_reserve_ratio,
                    );
                    let working_dir_usable_space = (configured_usable_space
                        .saturating_sub(total_usage))
                    .min(fs_usable.saturating_sub(actual_reserve_size));
                    let usable_space = working_dir_usable_space.max(0);
                    debug!(
                        mount_point = %mount_point,
                        working_dir_usable_space,
                        fs_usable,
                        configured_usable_space,
                        total_usage,
                        fs_total,
                        actual_reserve_size,
                        usable_space,
                        "Updated diskInfo"
                    );
                    let mut d = shared_disk.write();
                    d.set_usable_space(usable_space);
                    d.set_total_space(fs_total);
                }
                Err(err) => {
                    error!(
                        mount_point = %mount_point,
                        error = %err,
                        "Update diskInfo failed"
                    );
                }
            }

            let mut d = shared_disk.write();
            d.update_flush_time();
            d.update_fetch_time();
        }
    }

    /// Queries `(usable_space_bytes, total_space_bytes)` for `mount_point`.
    ///
    /// Mirrors `StorageManager.getFileSystemReportedSpace`.
    pub fn get_file_system_reported_space(&self, mount_point: &str) -> io::Result<(i64, i64)> {
        let usage = self
            .disk_check_probe
            .get_disk_usage(mount_point)
            .map_err(|e| io::Error::other(e.to_string()))?;
        Ok((usage.free_space, usage.total_space))
    }

    /// Returns a thread-safe [`FetchTimeMetric`] handle for the mount point owning `file`.
    ///
    /// Mirrors `StorageManager.getFetchTimeMetric`.
    pub fn get_fetch_time_metric(&self, file: &Path) -> Option<FetchTimeMetric> {
        let mut matched_mount: Option<String> = None;
        let mut best_len = 0usize;
        for (dir, mp) in &self.working_dir_to_mount {
            if file.starts_with(dir) {
                let len = dir.as_os_str().len();
                if len >= best_len {
                    best_len = len;
                    matched_mount = Some(mp.clone());
                }
            }
        }
        let mount_point = matched_mount.unwrap_or_else(|| {
            let file_str = file.to_string_lossy();
            DeviceInfo::get_mount_point(&file_str, self.mount_points.iter().map(String::as_str))
        });
        self.disk_infos
            .get(&mount_point)
            .map(|d| FetchTimeMetric::new(Arc::clone(d)))
    }

    /// Records a fetch duration observation (in nanoseconds) directly onto the disk owning `file`.
    pub fn record_fetch_time(&self, file: &Path, delta_nanos: i64) {
        if let Some(metric) = self.get_fetch_time_metric(file) {
            metric.update(delta_nanos);
        }
    }

    /// Computes a per-user and per-application [`ResourceConsumption`] snapshot across all active
    /// disk and HDFS files.
    ///
    /// Mirrors `StorageManager.userResourceConsumptionSnapshot`.
    pub fn user_resource_consumption_snapshot(
        &self,
    ) -> HashMap<UserIdentifier, ResourceConsumption> {
        let mut by_user: HashMap<UserIdentifier, HashMap<String, Vec<Arc<DiskFileInfo>>>> =
            HashMap::new();

        for shuffle_entry in &self.disk_file_infos {
            let shuffle_key = shuffle_entry.key();
            let app_id = split_shuffle_key(shuffle_key)
                .map(|(app, _)| app)
                .unwrap_or(shuffle_key.as_str());
            for file_entry in shuffle_entry.value() {
                let file_info = file_entry.value();
                by_user
                    .entry(file_info.user_identifier().clone())
                    .or_default()
                    .entry(app_id.to_string())
                    .or_default()
                    .push(Arc::clone(file_info));
            }
        }

        let mut result = HashMap::with_capacity(by_user.len());
        for (user, app_map) in by_user {
            let mut sub_consumptions = HashMap::with_capacity(app_map.len());
            let mut total = ResourceConsumption::default();
            for (app_id, files) in app_map {
                let rc = Self::resource_consumption(&files);
                total = total.add(&rc);
                sub_consumptions.insert(app_id, rc);
            }
            result.insert(user, total.with_sub_resource_consumptions(sub_consumptions));
        }
        result
    }

    /// Computes aggregate disk and HDFS [`ResourceConsumption`] for a slice of [`DiskFileInfo`].
    ///
    /// Mirrors `StorageManager.resourceConsumption`.
    pub fn resource_consumption(file_infos: &[Arc<DiskFileInfo>]) -> ResourceConsumption {
        let mut disk_bytes = 0i64;
        let mut disk_files = 0i64;
        let mut hdfs_bytes = 0i64;
        let mut hdfs_files = 0i64;

        for info in file_infos {
            if !info.is_dfs() {
                disk_bytes = disk_bytes.saturating_add(info.file_length());
                disk_files += 1;
            } else if info.is_hdfs() {
                hdfs_bytes = hdfs_bytes.saturating_add(info.file_length());
                hdfs_files += 1;
            }
        }

        ResourceConsumption::new(disk_bytes, disk_files, hdfs_bytes, hdfs_files)
    }

    // ------------------------------------------------------------------------
    // Memory Pressure Flushing & Eviction
    // ------------------------------------------------------------------------

    /// Flushes all active local and remote partition writers to relieve direct memory pressure.
    ///
    /// Mirrors `StorageManager.flushFileWriters`.
    pub fn flush_file_writers(&self) {
        for dir_entry in &self.working_dir_writers {
            self.flush_writers_map(dir_entry.value());
        }
        self.flush_writers_map(&self.hdfs_writers);
        self.flush_writers_map(&self.s3_writers);
        self.flush_writers_map(&self.oss_writers);
    }

    fn flush_writers_map(&self, writers: &DashMap<String, Arc<PartitionDataWriter>>) {
        let snapshot: Vec<Arc<PartitionDataWriter>> =
            writers.iter().map(|e| Arc::clone(e.value())).collect();
        for writer in snapshot {
            if let Some(exc) = writer.get_exception() {
                warn!(
                    writer = %writer,
                    error = %exc,
                    "Skip flushOnMemoryPressure because writer already has an error"
                );
                continue;
            }
            if let Err(err) = writer.flush_on_memory_pressure() {
                error!(
                    writer = %writer,
                    error = %err,
                    "PartitionDataWriter failed during flush_on_memory_pressure"
                );
            }
        }
    }

    /// Evicts in-memory partition writers largest-first until `should_evict()` returns `false`.
    pub fn evict_memory_files_now(&self, should_evict: &dyn Fn() -> bool) {
        if !self.local_or_dfs_storage_available() {
            return;
        }
        let mut candidates: Vec<(i64, Arc<PartitionDataWriter>)> = self
            .memory_writers
            .iter()
            .map(|entry| {
                let (mem_info, writer) = entry.value();
                (mem_info.file_length(), Arc::clone(writer))
            })
            .collect();
        if candidates.is_empty() {
            return;
        }
        info!(count = candidates.len(), "Start evicting memory file infos");
        // Always evict the largest memory file info first.
        candidates.sort_by_key(|a| std::cmp::Reverse(a.0));

        for (_len, writer) in candidates {
            if !should_evict() {
                break;
            }
            debug!(writer = %writer, "Evicting memory writer under pressure");
            if let Err(err) = writer.evict(true) {
                error!(
                    writer = %writer,
                    error = %err,
                    "Memory writer eviction failed"
                );
            }
        }
    }

    // ------------------------------------------------------------------------
    // Shutdown & Lifecycle
    // ------------------------------------------------------------------------

    /// Shuts down `StorageManager` according to `exit_kind`.
    ///
    /// - For [`CelebornExitKind::WorkerGracefulShutdown`]: evicts in-memory writers to disk/DFS,
    ///   flushes all committed file infos to `redb` with `sync = true`, and preserves `recovery.rdb`.
    /// - For other exit kinds: deletes `recovery.rdb` and cleans up active shuffle files.
    ///
    /// Mirrors `StorageManager.close(exitKind)`.
    pub fn close(&self, exit_kind: CelebornExitKind) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }

        // Stop periodic app-dir cleanup scheduler.
        if let Some(sched) = self.storage_scheduler.lock().take() {
            sched.stop_and_join(Duration::from_secs(2));
        }

        // Unregister memory pressure listener if registered.
        if let Some(listener_id) = self.memory_listener_id.lock().take() {
            if let Some(mm) = self.effective_memory_manager() {
                mm.unregister_memory_listener(listener_id);
            }
        }

        // Handle recovery DB according to exit kind.
        if let Some(ref store) = self.committed_store {
            if exit_kind == CelebornExitKind::WorkerGracefulShutdown {
                self.save_all_memory_storage_file_infos_to_db();
                self.save_all_committed_file_infos_to_db();
                let _db_guard = self.recovery_db_lock.lock();
                if let Err(err) = store.close() {
                    error!(error = %err, "Failed to close recovery DB during graceful shutdown");
                }
            } else {
                if let Some(loop_handle) = self.committed_saver_loop.lock().take() {
                    loop_handle.stop_and_join(Duration::from_secs(1));
                }
                let _db_guard = self.recovery_db_lock.lock();
                if let Err(err) = store.close_and_delete() {
                    error!(error = %err, "Failed to close and delete recovery DB");
                }
            }
        }

        // On non-graceful shutdown, clean active shuffles (without touching deleted DB).
        if exit_kind != CelebornExitKind::WorkerGracefulShutdown {
            let active_keys = self.shuffle_key_set();
            let _ = self.cleanup_expired_shuffle_key(&active_keys, false);
        }

        // Clear active writer registries so references are released promptly.
        self.working_dir_writers.clear();
        self.hdfs_writers.clear();
        self.s3_writers.clear();
        self.oss_writers.clear();
        self.memory_writers.clear();

        // Shut down per-mount disk cleaner pools.
        let flusher_timeout = Duration::from_millis(
            self.conf
                .worker_graceful_shutdown_flusher_shutdown_timeout_ms()
                .unwrap_or(10_000)
                .max(0) as u64,
        );
        let pools: Vec<Arc<DiskCleanerPool>> = self
            .disk_operators
            .iter()
            .map(|e| Arc::clone(e.value()))
            .collect();
        self.disk_operators.clear();
        for pool in pools {
            pool.shutdown(flusher_timeout);
        }

        // Stop all flushers.
        for entry in &self.local_flushers {
            entry.value().stop();
        }
        if let Some(ref f) = self.hdfs_flusher {
            f.stop();
        }
        if let Some(ref f) = self.s3_flusher {
            f.stop();
        }
        if let Some(ref f) = self.oss_flusher {
            f.stop();
        }

        // Close DeviceMonitor.
        self.device_monitor().close();

        // Close S3/OSS client shared state.
        if let Some(client) = self.s3_multipart_shared_state.lock().take() {
            client.close();
        }
        if let Some(client) = self.oss_client.lock().take() {
            client.close();
        }
    }

    /// Convenience overload accepting a raw integer exit code matching `CelebornExitKind`.
    pub fn close_with_code(&self, exit_kind: i32) {
        let kind =
            CelebornExitKind::from_i32(exit_kind).unwrap_or(CelebornExitKind::ExitImmediately);
        self.close(kind);
    }

    // ------------------------------------------------------------------------
    // Internal Helpers
    // ------------------------------------------------------------------------

    fn effective_memory_manager(&self) -> Option<Arc<MemoryManager>> {
        self.memory_manager
            .clone()
            .or_else(MemoryManager::global_instance)
    }

    fn next_working_dir_index(&self, dir_count: usize) -> usize {
        if dir_count == 0 {
            return 0;
        }
        self.working_dir_counter.fetch_add(1, Ordering::Relaxed) % dir_count
    }

    fn get_file_meta(
        partition_type: PartitionType,
        mount_point: Option<&str>,
        chunk_size: i64,
    ) -> FileMeta {
        match partition_type {
            PartitionType::Reduce => FileMeta::Reduce(ReduceFileMeta::new(chunk_size)),
            PartitionType::Map => {
                let map_meta = MapFileMeta::default();
                if let Some(mp) = mount_point {
                    if !mp.is_empty() {
                        map_meta.set_mount_point(mp);
                    }
                }
                FileMeta::Map(map_meta)
            }
        }
    }

    fn select_local_dirs(
        &self,
        suggested_mount_point: &str,
        target_storage_type: StorageType,
    ) -> Vec<PathBuf> {
        if !suggested_mount_point.is_empty() {
            if let Some(shared_disk) = self.disk_infos.get(suggested_mount_point) {
                let d = shared_disk.read();
                if d.is_healthy() && !d.dirs.is_empty() {
                    return d.dirs.clone();
                } else {
                    info!(
                        mount_point = %d.mount_point,
                        suggested_mount_point,
                        "Suggested disk is unavailable; falling back to all healthy working dirs"
                    );
                }
            } else {
                info!(
                    suggested_mount_point,
                    "Disk info not found for suggestedMountPoint; falling back to all healthy working dirs"
                );
            }
        } else {
            debug!("Location suggestedMountPoint is not set; selecting from healthy working dirs");
        }

        // When a specific local tier (SSD vs HDD) is requested, prefer healthy disks of that
        // storage type if any exist, otherwise fall back to all healthy local disks.
        if target_storage_type.is_local_disk() {
            let matching: Vec<PathBuf> = self
                .local_disks_snapshot()
                .into_iter()
                .filter(|d| d.is_healthy() && d.storage_type == target_storage_type)
                .flat_map(|d| d.dirs)
                .collect();
            if !matching.is_empty() {
                return matching;
            }
        }

        self.healthy_local_working_dirs()
    }
}

impl Drop for StorageManager {
    fn drop(&mut self) {
        // Stop background threads & flushers cleanly without deleting `recovery.rdb` or running
        // graceful-shutdown flush (preserving exact crash / SIGKILL semantics when dropped
        // without calling `close()`).
        self.closed.store(true, Ordering::Release);
        if let Some(sched) = self.storage_scheduler.get_mut().take() {
            sched.stop_and_join(Duration::from_secs(1));
        }
        if let Some(saver) = self.committed_saver_loop.get_mut().take() {
            saver.stop_and_join(Duration::from_secs(1));
        }
        if let Some(dm) = self.device_monitor.get() {
            dm.close();
        }
        for entry in &self.local_flushers {
            entry.value().stop();
        }
        if let Some(ref f) = self.hdfs_flusher {
            f.stop();
        }
        if let Some(ref f) = self.s3_flusher {
            f.stop();
        }
        if let Some(ref f) = self.oss_flusher {
            f.stop();
        }
        let pools: Vec<Arc<DiskCleanerPool>> = self
            .disk_operators
            .iter()
            .map(|e| Arc::clone(e.value()))
            .collect();
        self.disk_operators.clear();
        for pool in pools {
            pool.shutdown(Duration::from_secs(1));
        }
    }
}

// ============================================================================
// Trait Implementations: TierStorageManager, DeviceObserver, MemoryPressureListener,
//                        MemoryFileEvictor
// ============================================================================

impl TierStorageManager for StorageManager {
    fn local_or_dfs_storage_available(&self) -> bool {
        StorageManager::local_or_dfs_storage_available(self)
    }

    fn create_memory_file_info(
        &self,
        app_id: &str,
        shuffle_id: i32,
        file_name: &str,
        user_identifier: &UserIdentifier,
        partition_type: PartitionType,
        partition_split_enabled: bool,
    ) -> io::Result<Arc<MemoryFileInfo>> {
        let file_meta = Self::get_file_meta(partition_type, None, self.shuffle_chunk_size);
        let shuffle_key = make_shuffle_key(app_id, shuffle_id);
        let info = Arc::new(MemoryFileInfo::new(
            user_identifier.clone(),
            partition_split_enabled,
            file_meta,
        ));
        debug!(
            shuffle_key = %shuffle_key,
            file_name,
            "Created MemoryFileInfo and registered in memory_file_infos"
        );
        self.memory_file_infos
            .entry(shuffle_key)
            .or_default()
            .insert(file_name.to_string(), Arc::clone(&info));
        Ok(info)
    }

    fn create_disk_file(
        &self,
        location: &PartitionLocation,
        app_id: &str,
        shuffle_id: i32,
        file_name: &str,
        user_identifier: &UserIdentifier,
        partition_type: PartitionType,
        partition_split_enabled: bool,
        override_storage_type: Option<StorageType>,
    ) -> io::Result<CreatedDiskFile> {
        let suggested_mount_point = location.storage_info.mount_point.as_str();
        let storage_type = override_storage_type.unwrap_or(location.storage_info.storage_type);
        let shuffle_key = make_shuffle_key(app_id, shuffle_id);
        let max_attempts = self
            .conf
            .worker_create_writer_max_attempts()
            .unwrap_or(3)
            .max(1);

        let mut last_error: Option<io::Error> = None;

        for _attempt in 0..max_attempts {
            let dirs = self.select_local_dirs(suggested_mount_point, storage_type);
            if dirs.is_empty()
                && self.hdfs_flusher.is_none()
                && self.s3_flusher.is_none()
                && self.oss_flusher.is_none()
            {
                return Err(io::Error::other(format!(
                    "No available disks! suggested mountPoint {suggested_mount_point}"
                )));
            }

            if storage_type == StorageType::Hdfs && location.storage_info.is_hdfs_available() {
                let hdfs_flusher = self.hdfs_flusher.as_ref().ok_or_else(|| {
                    io::Error::other(format!(
                        "HDFS flusher is not configured for location: {location}"
                    ))
                })?;
                let shuffle_dir = join_remote_shuffle_dir(
                    &self.hdfs_dir,
                    &self.worker_working_dir,
                    app_id,
                    shuffle_id,
                );
                if let Some(hdfs_client) = self
                    .dfs_file_system(StorageType::Hdfs)
                    .and_then(|fs| fs.hdfs_client())
                {
                    let dir_clone = shuffle_dir.clone();
                    block_on_remote(self.runtime_handle.as_ref(), async move {
                        hdfs_client
                            .mkdirs(&dir_clone, DEFAULT_HDFS_DIR_PERMISSION, true)
                            .await
                            .map_err(remote_err_to_io)
                    })?;
                }
                let hdfs_file_path = format!("{shuffle_dir}/{file_name}");
                let file_meta =
                    Self::get_file_meta(partition_type, Some("hdfs"), self.shuffle_chunk_size);
                let disk_file_info = Arc::new(DiskFileInfo::new(
                    user_identifier.clone(),
                    partition_split_enabled,
                    file_meta,
                    hdfs_file_path,
                    StorageType::Hdfs,
                ));
                self.disk_file_infos
                    .entry(shuffle_key)
                    .or_default()
                    .insert(file_name.to_string(), Arc::clone(&disk_file_info));
                let flusher = Arc::clone(hdfs_flusher) as Arc<dyn Flusher>;
                return Ok(CreatedDiskFile {
                    flusher,
                    disk_file_info,
                    working_dir: None,
                    is_local_flusher: false,
                });
            } else if storage_type == StorageType::S3 && location.storage_info.is_s3_available() {
                let s3_flusher = self.s3_flusher.as_ref().ok_or_else(|| {
                    io::Error::other(format!(
                        "S3 flusher is not configured for location: {location}"
                    ))
                })?;
                let shuffle_dir = join_remote_shuffle_dir(
                    &self.s3_dir,
                    &self.worker_working_dir,
                    app_id,
                    shuffle_id,
                );
                let s3_file_path = format!("{shuffle_dir}/{file_name}");
                let file_meta = Self::get_file_meta(partition_type, None, self.shuffle_chunk_size);
                let disk_file_info = Arc::new(DiskFileInfo::new(
                    user_identifier.clone(),
                    partition_split_enabled,
                    file_meta,
                    s3_file_path,
                    StorageType::S3,
                ));
                self.disk_file_infos
                    .entry(shuffle_key)
                    .or_default()
                    .insert(file_name.to_string(), Arc::clone(&disk_file_info));
                let flusher = Arc::clone(s3_flusher) as Arc<dyn Flusher>;
                return Ok(CreatedDiskFile {
                    flusher,
                    disk_file_info,
                    working_dir: None,
                    is_local_flusher: false,
                });
            } else if storage_type == StorageType::Oss && location.storage_info.is_oss_available() {
                let oss_flusher = self.oss_flusher.as_ref().ok_or_else(|| {
                    io::Error::other(format!(
                        "OSS flusher is not configured for location: {location}"
                    ))
                })?;
                let shuffle_dir = join_remote_shuffle_dir(
                    &self.oss_dir,
                    &self.worker_working_dir,
                    app_id,
                    shuffle_id,
                );
                let oss_file_path = format!("{shuffle_dir}/{file_name}");
                let file_meta = Self::get_file_meta(partition_type, None, self.shuffle_chunk_size);
                let disk_file_info = Arc::new(DiskFileInfo::new(
                    user_identifier.clone(),
                    partition_split_enabled,
                    file_meta,
                    oss_file_path,
                    StorageType::Oss,
                ));
                self.disk_file_infos
                    .entry(shuffle_key)
                    .or_default()
                    .insert(file_name.to_string(), Arc::clone(&disk_file_info));
                let flusher = Arc::clone(oss_flusher) as Arc<dyn Flusher>;
                return Ok(CreatedDiskFile {
                    flusher,
                    disk_file_info,
                    working_dir: None,
                    is_local_flusher: false,
                });
            } else if !dirs.is_empty() && location.storage_info.is_local_disk_available() {
                let dir = &dirs[self.next_working_dir_index(dirs.len())];
                let mount_point =
                    self.working_dir_to_mount
                        .get(dir)
                        .cloned()
                        .unwrap_or_else(|| {
                            let dir_str = dir.to_string_lossy();
                            DeviceInfo::get_mount_point(
                                &dir_str,
                                self.mount_points.iter().map(String::as_str),
                            )
                        });
                let shuffle_dir = dir.join(app_id).join(shuffle_id.to_string());
                let file_path = shuffle_dir.join(file_name);

                let create_res = (|| -> io::Result<()> {
                    fs::create_dir_all(&shuffle_dir)?;
                    OpenOptions::new()
                        .write(true)
                        .create_new(true)
                        .open(&file_path)?;
                    Ok(())
                })();

                if let Err(err) = create_res {
                    if err.kind() == io::ErrorKind::AlreadyExists {
                        error!(
                            file_path = %file_path.display(),
                            "Failed to create partition file because it already exists"
                        );
                        return Err(io::Error::new(
                            io::ErrorKind::AlreadyExists,
                            format!("Shuffle data file {} already exists.", file_path.display()),
                        ));
                    }
                    error!(
                        file_path = %file_path.display(),
                        mount_point = %mount_point,
                        error = %err,
                        "Create partition file failed; reporting non-critical error to DeviceMonitor"
                    );
                    self.device_monitor().report_non_critical_error(
                        &mount_point,
                        &err,
                        DiskStatus::ReadOrWriteFailure,
                    );
                    return Err(err);
                }

                let file_path_str = file_path.to_string_lossy().into_owned();
                let file_meta = Self::get_file_meta(
                    partition_type,
                    Some(&mount_point),
                    self.shuffle_chunk_size,
                );
                let disk_storage_type = self
                    .disk_infos
                    .get(&mount_point)
                    .map(|d| d.read().storage_type)
                    .unwrap_or(StorageType::Hdd);
                let flusher = self
                    .local_flushers
                    .get(&mount_point)
                    .map(|f| Arc::clone(f.value()) as Arc<dyn Flusher>)
                    .ok_or_else(|| {
                        io::Error::other(format!(
                            "No LocalFlusher registered for mount point {mount_point}"
                        ))
                    })?;

                let disk_file_info = Arc::new(DiskFileInfo::new(
                    user_identifier.clone(),
                    partition_split_enabled,
                    file_meta,
                    file_path_str.clone(),
                    disk_storage_type,
                ));
                info!(file_path = %file_path_str, "Created shuffle partition file");
                self.disk_file_infos
                    .entry(shuffle_key)
                    .or_default()
                    .insert(file_name.to_string(), Arc::clone(&disk_file_info));

                return Ok(CreatedDiskFile {
                    flusher,
                    disk_file_info,
                    working_dir: Some(dir.clone()),
                    is_local_flusher: true,
                });
            } else {
                last_error = Some(io::Error::other(format!(
                    "No storage available for location: {location}"
                )));
            }
        }

        Err(last_error.unwrap_or_else(|| {
            io::Error::other(format!("No storage available for location: {location}"))
        }))
    }

    fn register_memory_partition_writer(
        &self,
        writer: Arc<PartitionDataWriter>,
        file_info: Arc<MemoryFileInfo>,
    ) {
        let key = Arc::as_ptr(&file_info) as usize;
        self.memory_writers.insert(key, (file_info, writer));
    }

    fn unregister_memory_partition_writer_and_file_info(
        &self,
        file_info: &Arc<MemoryFileInfo>,
        shuffle_key: &str,
        file_name: &str,
    ) {
        let key = Arc::as_ptr(file_info) as usize;
        self.memory_writers.remove(&key);
        if let Some(map) = self.memory_file_infos.get(shuffle_key) {
            map.remove(file_name);
        }
    }

    fn register_disk_file_partition_writer(
        &self,
        writer: Arc<PartitionDataWriter>,
        working_dir: Option<&Path>,
        file_info: Arc<DiskFileInfo>,
    ) {
        let file_path = file_info.file_path().to_string();
        if file_info.is_hdfs() {
            self.hdfs_writers.insert(file_path, writer);
            return;
        }
        if file_info.is_s3() {
            self.s3_writers.insert(file_path, writer);
            return;
        }
        if file_info.is_oss() {
            self.oss_writers.insert(file_path, writer);
            return;
        }

        let obs: Arc<dyn DeviceObserver> = Arc::clone(&writer) as Arc<dyn DeviceObserver>;
        let obs_id = self.device_monitor().register_file_writer(obs, &file_path);
        writer.writer_context().set_device_observer_id(obs_id);

        let dir_key = working_dir
            .map(Path::to_path_buf)
            .or_else(|| {
                file_info
                    .path()
                    .parent()
                    .and_then(Path::parent)
                    .and_then(Path::parent)
                    .map(Path::to_path_buf)
            })
            .unwrap_or_default();
        self.working_dir_writers
            .entry(dir_key)
            .or_default()
            .insert(file_path, writer);
    }

    fn unregister_disk_file_partition_writer_and_file_info(
        &self,
        shuffle_key: &str,
        file_name: &str,
        working_dir: Option<&Path>,
        file_info: &Arc<DiskFileInfo>,
    ) {
        if let Some(disk_map) = self.disk_file_infos.get(shuffle_key) {
            disk_map.remove_if(file_name, |_, existing| Arc::ptr_eq(existing, file_info));
        }
        self.disk_file_infos
            .remove_if(shuffle_key, |_, m| m.is_empty());

        let file_path = file_info.file_path();
        if file_info.is_hdfs() {
            self.hdfs_writers.remove(file_path);
            return;
        }
        if file_info.is_s3() {
            self.s3_writers.remove(file_path);
            return;
        }
        if file_info.is_oss() {
            self.oss_writers.remove(file_path);
            return;
        }

        let dir_key = working_dir
            .map(Path::to_path_buf)
            .or_else(|| {
                file_info
                    .path()
                    .parent()
                    .and_then(Path::parent)
                    .and_then(Path::parent)
                    .map(Path::to_path_buf)
            })
            .unwrap_or_default();
        let removed_writer = self
            .working_dir_writers
            .get(&dir_key)
            .and_then(|writers| writers.remove(file_path).map(|(_, w)| w));
        if let Some(writer) = removed_writer {
            if let Some(obs_id) = writer.writer_context().device_observer_id() {
                self.device_monitor()
                    .unregister_file_writer_by_id(file_path, obs_id);
                writer.writer_context().set_device_observer_id(None);
            } else {
                let obs: Arc<dyn DeviceObserver> = writer;
                self.device_monitor()
                    .unregister_file_writer(&obs, file_path);
            }
        }
    }

    fn notify_file_info_committed(
        &self,
        shuffle_key: &str,
        file_name: &str,
        file_info: Arc<DiskFileInfo>,
    ) {
        self.committed_file_infos
            .entry(shuffle_key.to_string())
            .or_default()
            .insert(file_name.to_string(), file_info);
        self.committed_dirty.store(true, Ordering::Release);
    }

    fn record_evicted_file(&self, target_storage_type: StorageType) {
        self.evicted_file_count.fetch_add(1, Ordering::AcqRel);
        if target_storage_type.is_local_disk() {
            self.evicted_local_file_count.fetch_add(1, Ordering::AcqRel);
        } else if target_storage_type.is_dfs() {
            self.evicted_dfs_file_count.fetch_add(1, Ordering::AcqRel);
        }
    }

    fn dfs_file_system(&self, storage_type: StorageType) -> Option<Arc<dyn DfsFileSystem>> {
        self.dfs_filesystems.read().get(&storage_type).cloned()
    }

    fn s3_multipart_upload_shared_state(&self) -> Option<Arc<S3MultipartUploadHandlerSharedState>> {
        if let Some(existing) = self.s3_multipart_shared_state.lock().clone() {
            return Some(existing);
        }
        if self.has_s3_storage {
            return self.ensure_s3_multipart_uploader_shared_state().ok();
        }
        None
    }

    fn create_oss_multipart_upload_handler(
        &self,
        file_path: &str,
    ) -> io::Result<Arc<dyn MultipartUploadHandler>> {
        if let Some(client) = self.oss_client.lock().clone() {
            let handler = client
                .new_multipart_upload_handler(file_path)
                .map_err(remote_err_to_io)?;
            return Ok(Arc::new(handler));
        }
        let endpoint = self
            .conf
            .oss_endpoint()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
        let bucket = extract_oss_bucket(&self.oss_dir).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("Invalid OSS directory URI: {}", self.oss_dir),
            )
        })?;
        let access_key = self.conf.oss_access_key().unwrap_or_default();
        let secret_key = self.conf.oss_secret_key().unwrap_or_default();
        TierWriterHelper::get_oss_multipart_upload_handler(
            &endpoint,
            &bucket,
            &access_key,
            &secret_key,
            file_path,
        )
        .map_err(remote_err_to_io)
    }
}

impl DeviceObserver for StorageManager {
    fn notify_error(&self, mount_point: &str, disk_status: DiskStatus) {
        let _guard = self.observer_lock.lock();
        if disk_status == DiskStatus::CriticalError {
            info!(
                mount_point,
                "Disk faces CRITICAL_ERROR; removing its disk cleaner operator"
            );
            if let Some((_, operator)) = self.disk_operators.remove(mount_point) {
                operator.shutdown(Duration::from_secs(2));
            } else {
                ThreadPoolSource::unregister_global_source(&format!(
                    "worker-disk-{mount_point}-cleaner"
                ));
            }
        }
    }

    fn notify_healthy(&self, mount_point: &str) {
        let _guard = self.observer_lock.lock();
        if !self.disk_operators.contains_key(mount_point)
            && self.disk_infos.contains_key(mount_point)
        {
            let clean_threads = self.conf.worker_disk_clean_threads().unwrap_or(2).max(1) as usize;
            self.disk_operators.insert(
                mount_point.to_string(),
                Arc::new(DiskCleanerPool::new(mount_point, clean_threads)),
            );
        }
    }
}

impl MemoryPressureListener for StorageManager {
    fn on_pause(&self, _module_name: &str) {}

    fn on_resume(&self, _module_name: &str) {}

    fn on_trim(&self) {
        info!("Trigger StorageManager trim action");
        self.flush_file_writers();
        let wait_ms = self
            .conf
            .worker_direct_memory_trim_flush_wait_interval()
            .unwrap_or(100)
            .max(0) as u64;
        if wait_ms > 0 && !self.is_closed() {
            thread::sleep(Duration::from_millis(wait_ms));
        }
    }
}

impl MemoryFileEvictor for StorageManager {
    fn local_or_dfs_storage_available(&self) -> bool {
        StorageManager::local_or_dfs_storage_available(self)
    }

    fn evict_memory_files(&self, should_evict: &dyn Fn() -> bool) {
        self.evict_memory_files_now(should_evict);
    }
}

/// Recursively deletes `dir` with up to 3 retries on transient I/O errors.
fn delete_directory_with_retry(dir: &Path) {
    let mut retry_count = 0usize;
    while retry_count <= MAX_DELETE_DIRECTORY_RETRIES {
        match fs::remove_dir_all(dir) {
            Ok(()) => return,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return,
            Err(err) => {
                retry_count += 1;
                if retry_count > MAX_DELETE_DIRECTORY_RETRIES {
                    warn!(
                        dir = %dir.display(),
                        error = %err,
                        "Failed to delete directory after retries"
                    );
                    return;
                }
            }
        }
    }
}

// ============================================================================
// Unit Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::sync::atomic::AtomicU64;

    use crate::common::utils::S3ClientConfig;
    use crate::metrics::sources::WorkerSource;
    use crate::proto::domain::PartitionMode;
    use bytes::Bytes;
    use futures::future::BoxFuture;
    use tempfile::TempDir;

    use crate::storage::device_flusher::{DfsFlushSink, DiskCheckError, DiskUsageInfo};
    use crate::storage::memory::{AtomicDirectMemoryMonitor, MemoryManagerOptions};
    use crate::storage::remote::{
        RemoteStorageResult, S3HttpRequest, S3HttpResponse, S3HttpTransport,
    };
    use crate::storage::tier_writer::DfsWriterHandle;

    fn test_user(tenant: &str, name: &str) -> UserIdentifier {
        UserIdentifier::new(tenant, name).expect("valid user")
    }

    fn test_source(conf: &CelebornConf) -> Arc<WorkerSource> {
        Arc::new(WorkerSource::new(conf))
    }

    fn make_location(
        id: i32,
        epoch: i32,
        mode: PartitionMode,
        storage_type: StorageType,
        mount_point: &str,
        available_types: i32,
    ) -> PartitionLocation {
        let mut loc = PartitionLocation::new(id, epoch, "127.0.0.1", 9091, 9092, 9093, 9094, mode);
        loc.storage_info = StorageInfo::new(
            storage_type,
            mount_point,
            false,
            "",
            available_types,
            0,
            Vec::new(),
        );
        loc
    }

    fn build_local_conf(storage_dir: &Path) -> CelebornConf {
        let conf = CelebornConf::new();
        conf.set(
            "celeborn.worker.storage.dirs",
            format!(
                "{}:capacity=10GB:disktype=SSD:flushthread=2",
                storage_dir.display()
            ),
        )
        .unwrap();
        conf.set("celeborn.worker.monitor.disk.enabled", "false")
            .unwrap();
        conf.set("celeborn.worker.flusher.buffer.size", "4KB")
            .unwrap();
        conf.set("celeborn.worker.checkFileClean.maxRetries", "1")
            .unwrap();
        conf.set("celeborn.worker.checkFileClean.timeout", "1ms")
            .unwrap();
        conf.set("celeborn.worker.directMemory.trimFlushWaitInterval", "1ms")
            .unwrap();
        conf
    }

    #[derive(Debug)]
    struct MockDiskProbe {
        spaces: RwLock<HashMap<String, DiskUsageInfo>>,
    }

    impl MockDiskProbe {
        fn new(entries: Vec<(&str, i64, i64)>) -> Self {
            let mut map = HashMap::new();
            for (mp, total, free) in entries {
                map.insert(
                    mp.to_string(),
                    DiskUsageInfo {
                        total_space: total,
                        free_space: free,
                        used_space: total.saturating_sub(free),
                        used_percent: if total > 0 {
                            (((total.saturating_sub(free)) as f64 / total as f64) * 100.0) as i32
                        } else {
                            0
                        },
                    },
                );
            }
            Self {
                spaces: RwLock::new(map),
            }
        }
    }

    impl DiskCheckProbe for MockDiskProbe {
        fn get_disk_usage(&self, mount_point: &str) -> Result<DiskUsageInfo, DiskCheckError> {
            self.spaces.read().get(mount_point).cloned().ok_or_else(|| {
                DiskCheckError::Io(io::Error::new(io::ErrorKind::NotFound, mount_point))
            })
        }

        fn check_high_disk_usage(
            &self,
            _conf: &CelebornConf,
            _disk_info: &DiskInfo,
        ) -> Result<bool, DiskCheckError> {
            Ok(false)
        }

        fn check_read_write_error(&self, _conf: &CelebornConf, _data_dir: &Path) -> bool {
            false
        }
    }

    struct InMemoryAppendSink {
        path: String,
        files: Arc<DashMap<String, Vec<u8>>>,
    }

    impl DfsFlushSink for InMemoryAppendSink {
        fn write_bytes(&self, data: Bytes) -> BoxFuture<'_, RemoteStorageResult<usize>> {
            Box::pin(async move {
                let len = data.len();
                self.files
                    .entry(self.path.clone())
                    .or_default()
                    .extend_from_slice(&data);
                Ok(len)
            })
        }
    }

    /// In-memory mock `DfsFileSystem` for testing HDFS/S3/OSS lifecycle without external daemons.
    struct InMemoryDfsFs {
        storage_type: StorageType,
        files: Arc<DashMap<String, Vec<u8>>>,
        deleted_prefixes: Arc<Mutex<Vec<String>>>,
    }

    impl InMemoryDfsFs {
        fn new(storage_type: StorageType) -> Self {
            Self {
                storage_type,
                files: Arc::new(DashMap::new()),
                deleted_prefixes: Arc::new(Mutex::new(Vec::new())),
            }
        }
    }

    impl DfsFileSystem for InMemoryDfsFs {
        fn storage_type(&self) -> StorageType {
            self.storage_type
        }

        fn create_empty<'a>(
            &'a self,
            path: &'a str,
            _overwrite: bool,
            _replication: Option<u32>,
        ) -> BoxFuture<'a, RemoteStorageResult<()>> {
            Box::pin(async move {
                self.files.insert(path.to_string(), Vec::new());
                Ok(())
            })
        }

        fn create_writer<'a>(
            &'a self,
            path: &'a str,
            _overwrite: bool,
            _replication: Option<u32>,
        ) -> BoxFuture<'a, RemoteStorageResult<DfsWriterHandle>> {
            Box::pin(async move {
                self.files.entry(path.to_string()).or_default();
                Ok(DfsWriterHandle::None)
            })
        }

        fn write_file<'a>(
            &'a self,
            path: &'a str,
            data: Bytes,
            _overwrite: bool,
            _replication: Option<u32>,
        ) -> BoxFuture<'a, RemoteStorageResult<()>> {
            Box::pin(async move {
                self.files.insert(path.to_string(), data.to_vec());
                Ok(())
            })
        }

        fn append_bytes<'a>(
            &'a self,
            path: &'a str,
            data: Bytes,
        ) -> BoxFuture<'a, RemoteStorageResult<()>> {
            Box::pin(async move {
                self.files
                    .entry(path.to_string())
                    .or_default()
                    .extend_from_slice(&data);
                Ok(())
            })
        }

        fn exists<'a>(&'a self, path: &'a str) -> BoxFuture<'a, RemoteStorageResult<bool>> {
            Box::pin(async move { Ok(self.files.contains_key(path)) })
        }

        fn delete<'a>(
            &'a self,
            path: &'a str,
            recursive: bool,
        ) -> BoxFuture<'a, RemoteStorageResult<bool>> {
            Box::pin(async move {
                self.deleted_prefixes.lock().push(path.to_string());
                if recursive {
                    let prefix = format!("{}/", path.trim_end_matches('/'));
                    let keys: Vec<String> = self
                        .files
                        .iter()
                        .filter(|e| e.key() == path || e.key().starts_with(&prefix))
                        .map(|e| e.key().clone())
                        .collect();
                    let removed = !keys.is_empty();
                    for k in keys {
                        self.files.remove(&k);
                    }
                    Ok(removed)
                } else {
                    Ok(self.files.remove(path).is_some())
                }
            })
        }

        fn custom_append_sink(&self, path: &str) -> Option<Arc<dyn DfsFlushSink>> {
            Some(Arc::new(InMemoryAppendSink {
                path: path.to_string(),
                files: Arc::clone(&self.files),
            }))
        }
    }

    // ------------------------------------------------------------------------
    // Minimal In-Process Mock S3 Transport (for real S3Client tests)
    // ------------------------------------------------------------------------

    #[derive(Default)]
    struct MockS3State {
        objects: BTreeMap<String, Vec<u8>>,
        uploads: BTreeMap<String, (String, BTreeMap<i32, Vec<u8>>)>,
        next_upload_id: u64,
        aborted_uploads: Vec<String>,
    }

    struct MockS3Transport {
        state: Arc<Mutex<MockS3State>>,
    }

    impl S3HttpTransport for MockS3Transport {
        fn send(
            &self,
            request: S3HttpRequest,
        ) -> BoxFuture<'_, RemoteStorageResult<S3HttpResponse>> {
            let st = Arc::clone(&self.state);
            Box::pin(async move {
                let (path_only, query) = request
                    .target
                    .split_once('?')
                    .unwrap_or((request.target.as_str(), ""));
                let trimmed = path_only.trim_start_matches('/');
                let (bucket, key) = trimmed.split_once('/').unwrap_or((trimmed, ""));
                let query_params: HashMap<&str, &str> = query
                    .split('&')
                    .filter(|p| !p.is_empty())
                    .map(|p| p.split_once('=').unwrap_or((p, "")))
                    .collect();

                let (status, resp_headers, resp_body) = match request.method.as_str() {
                    "POST" if query_params.contains_key("uploads") => {
                        let mut guard = st.lock();
                        guard.next_upload_id += 1;
                        let uid = format!("upload-{}", guard.next_upload_id);
                        guard
                            .uploads
                            .insert(uid.clone(), (key.to_string(), BTreeMap::new()));
                        let xml = format!(
                            "<InitiateMultipartUploadResult><Bucket>{bucket}</Bucket><Key>{key}</Key><UploadId>{uid}</UploadId></InitiateMultipartUploadResult>"
                        );
                        (200, vec![], xml)
                    }
                    "POST" if query_params.contains_key("uploadId") => {
                        let uid = query_params["uploadId"];
                        let mut guard = st.lock();
                        if let Some((obj_key, parts_map)) = guard.uploads.remove(uid) {
                            let mut combined = Vec::new();
                            for p in parts_map.values() {
                                combined.extend_from_slice(p);
                            }
                            guard.objects.insert(obj_key.clone(), combined);
                            let xml = format!(
                                "<CompleteMultipartUploadResult><Bucket>{bucket}</Bucket><Key>{obj_key}</Key><ETag>\"etag-final\"</ETag></CompleteMultipartUploadResult>"
                            );
                            (200, vec![], xml)
                        } else {
                            (
                                404,
                                vec![],
                                "<Error><Code>NoSuchUpload</Code></Error>".to_string(),
                            )
                        }
                    }
                    "PUT" if query_params.contains_key("uploadId") => {
                        let uid = query_params["uploadId"];
                        let part_num: i32 = query_params
                            .get("partNumber")
                            .and_then(|v| v.parse().ok())
                            .unwrap_or(1);
                        let mut guard = st.lock();
                        if let Some((_, parts_map)) = guard.uploads.get_mut(uid) {
                            parts_map.insert(part_num, request.body.to_vec());
                            (
                                200,
                                vec![("ETag".to_string(), format!("\"part-{part_num}\""))],
                                String::new(),
                            )
                        } else {
                            (
                                404,
                                vec![],
                                "<Error><Code>NoSuchUpload</Code></Error>".to_string(),
                            )
                        }
                    }
                    "PUT" => {
                        st.lock()
                            .objects
                            .insert(key.to_string(), request.body.to_vec());
                        (
                            200,
                            vec![("ETag".to_string(), "\"put-etag\"".to_string())],
                            String::new(),
                        )
                    }
                    "GET" if query_params.contains_key("uploadId") => {
                        let uid = query_params["uploadId"];
                        let guard = st.lock();
                        let mut parts_xml = String::new();
                        if let Some((_, parts_map)) = guard.uploads.get(uid) {
                            for (num, data) in parts_map {
                                parts_xml.push_str(&format!(
                                    "<Part><PartNumber>{num}</PartNumber><ETag>\"part-{num}\"</ETag><Size>{}</Size></Part>",
                                    data.len()
                                ));
                            }
                        }
                        let xml = format!(
                            "<ListPartsResult><Bucket>{bucket}</Bucket><Key>{key}</Key><UploadId>{uid}</UploadId><IsTruncated>false</IsTruncated>{parts_xml}</ListPartsResult>"
                        );
                        (200, vec![], xml)
                    }
                    "GET" if query_params.contains_key("uploads") => {
                        let prefix = percent_encoding::percent_decode_str(
                            query_params.get("prefix").copied().unwrap_or(""),
                        )
                        .decode_utf8_lossy()
                        .into_owned();
                        let guard = st.lock();
                        let mut items = String::new();
                        for (uid, (ukey, _)) in &guard.uploads {
                            if ukey.starts_with(&prefix) {
                                items.push_str(&format!(
                                    "<Upload><Key>{ukey}</Key><UploadId>{uid}</UploadId></Upload>"
                                ));
                            }
                        }
                        let xml = format!(
                            "<ListMultipartUploadsResult><Bucket>{bucket}</Bucket><IsTruncated>false</IsTruncated>{items}</ListMultipartUploadsResult>"
                        );
                        (200, vec![], xml)
                    }
                    "GET" if query_params.get("list-type").copied() == Some("2") => {
                        let prefix = percent_encoding::percent_decode_str(
                            query_params.get("prefix").copied().unwrap_or(""),
                        )
                        .decode_utf8_lossy()
                        .into_owned();
                        let guard = st.lock();
                        let mut items = String::new();
                        for (okey, odata) in &guard.objects {
                            if okey.starts_with(&prefix) {
                                items.push_str(&format!(
                                    "<Contents><Key>{okey}</Key><Size>{}</Size></Contents>",
                                    odata.len()
                                ));
                            }
                        }
                        let xml = format!(
                            "<ListBucketResult><Name>{bucket}</Name><IsTruncated>false</IsTruncated>{items}</ListBucketResult>"
                        );
                        (200, vec![], xml)
                    }
                    "DELETE" if query_params.contains_key("uploadId") => {
                        let uid = query_params["uploadId"];
                        let mut guard = st.lock();
                        guard.uploads.remove(uid);
                        guard.aborted_uploads.push(uid.to_string());
                        (204, vec![], String::new())
                    }
                    "DELETE" => {
                        st.lock().objects.remove(key);
                        (204, vec![], String::new())
                    }
                    "HEAD" => {
                        let guard = st.lock();
                        if let Some(data) = guard.objects.get(key) {
                            (
                                200,
                                vec![("Content-Length".to_string(), data.len().to_string())],
                                String::new(),
                            )
                        } else {
                            (404, vec![], String::new())
                        }
                    }
                    _ => (404, vec![], String::new()),
                };

                Ok(S3HttpResponse {
                    status,
                    headers: resp_headers,
                    body: Bytes::from(resp_body),
                })
            })
        }
    }

    fn create_mock_s3_transport() -> (String, Arc<Mutex<MockS3State>>, Arc<dyn S3HttpTransport>) {
        let state = Arc::new(Mutex::new(MockS3State::default()));
        let transport: Arc<dyn S3HttpTransport> = Arc::new(MockS3Transport {
            state: Arc::clone(&state),
        });
        ("http://127.0.0.1:3900".to_string(), state, transport)
    }

    // ------------------------------------------------------------------------
    // Tests
    // ------------------------------------------------------------------------

    #[test]
    fn empty_working_dirs_and_no_remote_storage_fails_cleanly() {
        let conf = CelebornConf::new();
        conf.set("celeborn.worker.storage.dirs", "").unwrap();
        let source = test_source(&conf);
        let err = StorageManager::with_options(
            conf,
            source,
            StorageManagerOptions {
                custom_device_and_disk_infos: Some((HashMap::new(), HashMap::new())),
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn disk_snapshots_space_update_fetch_metrics_and_device_observer_health() {
        let tmp = TempDir::new().unwrap();
        let dir1 = tmp
            .path()
            .join("disk1")
            .join("celeborn-worker/shuffle_data");
        let dir2 = tmp
            .path()
            .join("disk2")
            .join("celeborn-worker/shuffle_data");
        fs::create_dir_all(&dir1).unwrap();
        fs::create_dir_all(&dir2).unwrap();

        let conf = build_local_conf(tmp.path());
        conf.set("celeborn.worker.storage.disk.reserve.size", "100MB")
            .unwrap();
        conf.set("celeborn.worker.storage.disk.reserve.ratio", "0.2")
            .unwrap();

        let mut d1 = DiskInfo::with_dirs_and_metrics(
            "/mnt/disk1",
            vec![dir1.clone()],
            Some("nvme0".to_string()),
            4,
            1,
            1,
        );
        d1.configured_usable_space = 800 * 1024 * 1024;
        d1.storage_type = StorageType::Ssd;
        d1.thread_count = 2;

        let mut d2 = DiskInfo::with_dirs_and_metrics(
            "/mnt/disk2",
            vec![dir2.clone()],
            Some("sda".to_string()),
            4,
            1,
            1,
        );
        d2.configured_usable_space = 500 * 1024 * 1024;
        d2.storage_type = StorageType::Hdd;
        d2.thread_count = 1;

        let mut dev1 = DeviceInfo::new("nvme0");
        dev1.add_disk_info(d1.clone());
        let mut dev2 = DeviceInfo::new("sda");
        dev2.add_disk_info(d2.clone());

        let mut device_map = HashMap::new();
        device_map.insert("nvme0".to_string(), dev1);
        device_map.insert("sda".to_string(), dev2);
        let mut disk_map = HashMap::new();
        disk_map.insert("/mnt/disk1".to_string(), d1);
        disk_map.insert("/mnt/disk2".to_string(), d2);

        // /mnt/disk1: total=1000MiB, free=700MiB, reserve=max(100MiB, 200MiB)=200MiB -> usable=min(800, 500)=500MiB
        // /mnt/disk2: total=1000MiB, free=100MiB, reserve=200MiB -> usable=max(0, -100)=0 (unhealthy!)
        let mib = 1024 * 1024;
        let probe = Arc::new(MockDiskProbe::new(vec![
            ("/mnt/disk1", 1000 * mib, 700 * mib),
            ("/mnt/disk2", 1000 * mib, 100 * mib),
        ]));

        let source = test_source(&conf);
        let sm = StorageManager::with_options(
            conf,
            source,
            StorageManagerOptions {
                disk_check_probe: Some(probe),
                custom_device_and_disk_infos: Some((device_map, disk_map)),
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .unwrap();

        assert_eq!(sm.total_flusher_thread(), 3);
        let local = sm.local_disks_snapshot();
        assert_eq!(local.len(), 2);
        assert_eq!(local[0].mount_point, "/mnt/disk1");
        assert_eq!(local[0].actual_usable_space, 500 * mib);
        assert_eq!(local[0].total_space, 1000 * mib);
        assert!(local[0].is_healthy());
        assert_eq!(local[1].mount_point, "/mnt/disk2");
        assert_eq!(local[1].actual_usable_space, 0);
        assert!(!local[1].is_healthy());

        // Only disk1 working dir should be reported healthy.
        let healthy = sm.healthy_local_working_dirs();
        assert_eq!(healthy, vec![dir1.clone()]);

        // Record fetch latency via FetchTimeMetric and confirm update_disk_infos computes avg.
        let sample_file = PathBuf::from("/mnt/disk1/app1/0/0-0-0");
        let fetch_metric = sm.get_fetch_time_metric(&sample_file).unwrap();
        fetch_metric.update(400);
        fetch_metric.update(600);
        sm.update_disk_infos();
        assert_eq!(sm.local_disks_snapshot()[0].avg_fetch_time, 500);

        // DeviceObserver: CRITICAL_ERROR removes disk cleaner operator; notify_healthy recreates it.
        assert!(sm.has_disk_operator("/mnt/disk1"));
        DeviceObserver::notify_error(sm.as_ref(), "/mnt/disk1", DiskStatus::CriticalError);
        assert!(!sm.has_disk_operator("/mnt/disk1"));
        DeviceObserver::notify_healthy(sm.as_ref(), "/mnt/disk1");
        assert!(sm.has_disk_operator("/mnt/disk1"));

        sm.close(CelebornExitKind::ExitImmediately);
        assert!(sm.is_closed());
    }

    #[test]
    fn local_reduce_and_map_partition_writers_commit_and_resource_consumption() {
        let tmp = TempDir::new().unwrap();
        let conf = build_local_conf(tmp.path());
        let source = test_source(&conf);
        let sm = StorageManager::with_options(
            conf,
            source,
            StorageManagerOptions {
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .unwrap();

        let user_a = test_user("t1", "alice");
        let user_b = test_user("t1", "bob");

        // Create & commit a reduce partition for user_a (app1, shuffle 0).
        let loc_reduce = make_location(
            0,
            0,
            PartitionMode::Primary,
            StorageType::Ssd,
            "",
            StorageInfo::ALL_TYPES_AVAILABLE_MASK,
        );
        let w_reduce = sm
            .create_partition_data_writer_default(
                "app1",
                0,
                loc_reduce.clone(),
                64 * 1024 * 1024,
                PartitionSplitMode::Soft,
                PartitionType::Reduce,
                false,
                user_a.clone(),
            )
            .unwrap();
        w_reduce.increment_pending_writes();
        w_reduce.write(Bytes::from(vec![b'a'; 1024])).unwrap();
        let len_reduce = w_reduce.close().unwrap();
        assert_eq!(len_reduce, 1024);

        // Create & commit a map partition for user_b (app2, shuffle 1).
        let loc_map = make_location(
            1,
            0,
            PartitionMode::Primary,
            StorageType::Ssd,
            "",
            StorageInfo::ALL_TYPES_AVAILABLE_MASK,
        );
        let w_map = sm
            .create_partition_data_writer(
                "app2",
                1,
                loc_map.clone(),
                64 * 1024 * 1024,
                PartitionSplitMode::Hard,
                PartitionType::Map,
                false,
                user_b.clone(),
                true,
                false,
            )
            .unwrap();
        w_map.push_data_handshake(2, 4096).unwrap();
        w_map.region_start(0, false).unwrap();
        // Write a 16-byte map header (subpartition 0, attempt 0, batch 0, len 10) + 10-byte payload.
        let mut map_rec = Vec::with_capacity(26);
        map_rec.extend_from_slice(&0i32.to_be_bytes());
        map_rec.extend_from_slice(&0i32.to_be_bytes());
        map_rec.extend_from_slice(&0i32.to_be_bytes());
        map_rec.extend_from_slice(&10i32.to_be_bytes());
        map_rec.extend_from_slice(&[b'm'; 10]);
        w_map.increment_pending_writes();
        w_map.write(Bytes::from(map_rec)).unwrap();
        w_map.region_finish().unwrap();
        let len_map = w_map.close().unwrap();
        assert_eq!(len_map, 26);

        // Verify lookup & active shuffle metrics.
        assert!(sm
            .get_file_info("app1-0", &loc_reduce.file_name())
            .is_some());
        assert!(sm.get_file_info("app2-1", &loc_map.file_name()).is_some());
        assert_eq!(sm.get_active_shuffle_file_count(), 2);
        assert_eq!(sm.get_active_shuffle_size(), 1024 + 26);

        // Verify user resource consumption snapshot.
        let rc = sm.user_resource_consumption_snapshot();
        assert_eq!(rc.len(), 2);
        let rc_a = &rc[&user_a];
        assert_eq!(rc_a.disk_bytes_written, 1024);
        assert_eq!(rc_a.disk_file_count, 1);
        assert_eq!(
            rc_a.sub_resource_consumptions["app1"].disk_bytes_written,
            1024
        );
        let rc_b = &rc[&user_b];
        assert_eq!(rc_b.disk_bytes_written, 26);
        assert_eq!(rc_b.disk_file_count, 1);
        assert_eq!(
            rc_b.sub_resource_consumptions["app2"].disk_bytes_written,
            26
        );

        // Creating duplicate file at same path fails with AlreadyExists.
        let dup_err = TierStorageManager::create_disk_file(
            sm.as_ref(),
            &loc_reduce,
            "app1",
            0,
            &loc_reduce.file_name(),
            &user_a,
            PartitionType::Reduce,
            true,
            None,
        )
        .unwrap_err();
        assert_eq!(dup_err.kind(), io::ErrorKind::AlreadyExists);

        sm.close(CelebornExitKind::ExitImmediately);
    }

    #[test]
    fn memory_tier_eviction_on_pressure_evicts_largest_first_and_stops_early() {
        let tmp = TempDir::new().unwrap();
        let conf = build_local_conf(tmp.path());
        conf.set(
            "celeborn.worker.storage.storagePolicy.createFilePolicy",
            "MEMORY,SSD,HDD",
        )
        .unwrap();
        conf.set(
            "celeborn.worker.storage.storagePolicy.evictPolicy",
            "MEMORY,SSD,HDD",
        )
        .unwrap();
        conf.set("celeborn.worker.directMemoryRatioForReadBuffer", "0.05")
            .unwrap();
        conf.set(
            "celeborn.worker.directMemoryRatioForMemoryFileStorage",
            "0.4",
        )
        .unwrap();
        conf.set("celeborn.worker.directMemoryRatioToPauseReceive", "0.7")
            .unwrap();
        conf.set("celeborn.worker.directMemoryRatioToPauseReplicate", "0.85")
            .unwrap();
        conf.set("celeborn.worker.directMemoryRatioToResume", "0.5")
            .unwrap();
        conf.set("celeborn.worker.memoryFileStorage.evict.ratio", "0.5")
            .unwrap();
        conf.set("celeborn.worker.memoryFileStorage.maxFileSize", "10MB")
            .unwrap();

        let source = test_source(&conf);
        let direct_monitor = Arc::new(AtomicDirectMemoryMonitor::new());
        let mm = MemoryManager::with_options(
            &conf,
            MemoryManagerOptions {
                max_direct_memory: Some(100_000),
                direct_memory_monitor: Some(Arc::clone(&direct_monitor) as _),
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .unwrap();

        let sm = StorageManager::with_options(
            conf,
            source,
            StorageManagerOptions {
                memory_manager: Some(Arc::clone(&mm)),
                register_with_memory_manager: true,
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .unwrap();

        let user = test_user("t1", "evict-user");
        let loc_small = make_location(
            0,
            0,
            PartitionMode::Primary,
            StorageType::Ssd,
            "",
            StorageInfo::ALL_TYPES_AVAILABLE_MASK,
        );
        let loc_large = make_location(
            1,
            0,
            PartitionMode::Primary,
            StorageType::Ssd,
            "",
            StorageInfo::ALL_TYPES_AVAILABLE_MASK,
        );

        let w_small = sm
            .create_partition_data_writer_default(
                "app-ev",
                0,
                loc_small.clone(),
                64 * 1024 * 1024,
                PartitionSplitMode::Soft,
                PartitionType::Reduce,
                false,
                user.clone(),
            )
            .unwrap();
        let w_large = sm
            .create_partition_data_writer_default(
                "app-ev",
                0,
                loc_large.clone(),
                64 * 1024 * 1024,
                PartitionSplitMode::Soft,
                PartitionType::Reduce,
                false,
                user.clone(),
            )
            .unwrap();

        // Write 5,000 bytes to small and 20,000 bytes to large (total 25,000 >= 0.5 * 40,000 = 20,000).
        w_small.increment_pending_writes();
        w_small.write(Bytes::from(vec![b's'; 5_000])).unwrap();
        w_large.increment_pending_writes();
        w_large.write(Bytes::from(vec![b'L'; 20_000])).unwrap();

        assert_eq!(w_small.current_storage_type(), Some(StorageType::Memory));
        assert_eq!(w_large.current_storage_type(), Some(StorageType::Memory));
        assert_eq!(sm.memory_writers_count(), 2);

        // Push direct memory above pausePushDataThreshold (70,000) so serving_state becomes PushPaused.
        direct_monitor.set(55_000, 55_000);
        mm.switch_serving_state();
        assert!(mm.should_evict_default());

        // Trigger eviction pass via MemoryManager -> should evict w_large (20,000 bytes) first,
        // dropping memory_file_storage_counter from 25,000 to 5,000 (< 20,000), and stop BEFORE
        // evicting w_small!
        mm.check_memory_file_eviction();

        assert_eq!(sm.evicted_file_count(), 1);
        assert_eq!(sm.evicted_local_file_count(), 1);
        assert_eq!(sm.evicted_dfs_file_count(), 0);
        assert_eq!(w_large.current_storage_type(), Some(StorageType::Ssd));
        assert_eq!(w_small.current_storage_type(), Some(StorageType::Memory));
        assert_eq!(sm.memory_writers_count(), 1);

        // Verify on_trim flushes writers without panicking.
        MemoryPressureListener::on_trim(sm.as_ref());

        // Commit both and verify data persisted on disk for evicted partition.
        assert_eq!(w_large.close().unwrap(), 20_000);
        assert_eq!(w_small.close().unwrap(), 5_000);
        let disk_info = sm
            .get_disk_file_info("app-ev-0", &loc_large.file_name())
            .expect("evicted disk file info");
        assert_eq!(fs::read(disk_info.file_path()).unwrap(), vec![b'L'; 20_000]);

        // Cleanup expired shuffle releases remaining memory buffers too.
        sm.cleanup_expired_shuffle_key(["app-ev-0"], true).unwrap();
        assert_eq!(mm.get_memory_file_storage_counter(), 0);
        assert!(sm
            .get_file_info("app-ev-0", &loc_small.file_name())
            .is_none());

        sm.close(CelebornExitKind::ExitImmediately);
    }

    #[test]
    fn redb_crash_recovery_survives_sigkill_discards_uncommitted_and_purges_expired() {
        let storage_tmp = TempDir::new().unwrap();
        let recover_tmp = TempDir::new().unwrap();

        let make_conf = || {
            let conf = build_local_conf(storage_tmp.path());
            conf.set("celeborn.worker.graceful.shutdown.enabled", "true")
                .unwrap();
            conf.set(
                "celeborn.worker.graceful.shutdown.recoverPath",
                recover_tmp.path().display().to_string(),
            )
            .unwrap();
            conf.set(
                "celeborn.worker.graceful.shutdown.saveCommittedFileInfo.interval",
                "30ms",
            )
            .unwrap();
            conf.set(
                "celeborn.worker.graceful.shutdown.saveCommittedFileInfo.sync",
                "true",
            )
            .unwrap();
            conf
        };

        let user = test_user("tenant-rec", "carol");
        let loc_committed = make_location(
            0,
            0,
            PartitionMode::Primary,
            StorageType::Ssd,
            "",
            StorageInfo::ALL_TYPES_AVAILABLE_MASK,
        );
        let loc_uncommitted = make_location(
            1,
            0,
            PartitionMode::Primary,
            StorageType::Ssd,
            "",
            StorageInfo::ALL_TYPES_AVAILABLE_MASK,
        );
        let loc_expired = make_location(
            2,
            0,
            PartitionMode::Primary,
            StorageType::Ssd,
            "",
            StorageInfo::ALL_TYPES_AVAILABLE_MASK,
        );

        let uncommitted_path;
        let committed_path;

        // Run #1: write & commit app-rec-0 (partition 0), write uncommitted app-rec-0 (partition 1),
        // write & commit app-exp-0 (partition 2) then expire it, wait for periodic saver, then
        // simulate immediate SIGKILL by dropping StorageManager WITHOUT calling close().
        {
            let conf = make_conf();
            let source = test_source(&conf);
            let sm = StorageManager::with_options(
                conf,
                source,
                StorageManagerOptions {
                    start_background_tasks: true,
                    ..Default::default()
                },
            )
            .unwrap();

            let w_committed = sm
                .create_partition_data_writer_default(
                    "app-rec",
                    0,
                    loc_committed.clone(),
                    64 * 1024 * 1024,
                    PartitionSplitMode::Soft,
                    PartitionType::Reduce,
                    false,
                    user.clone(),
                )
                .unwrap();
            w_committed.increment_pending_writes();
            w_committed.write(Bytes::from(vec![b'C'; 4096])).unwrap();
            w_committed.close().unwrap();
            committed_path = w_committed.get_file_path();

            let w_uncommitted = sm
                .create_partition_data_writer_default(
                    "app-rec",
                    0,
                    loc_uncommitted.clone(),
                    64 * 1024 * 1024,
                    PartitionSplitMode::Soft,
                    PartitionType::Reduce,
                    false,
                    user.clone(),
                )
                .unwrap();
            w_uncommitted.increment_pending_writes();
            w_uncommitted.write(Bytes::from(vec![b'U'; 1024])).unwrap();
            w_uncommitted.flush().unwrap();
            uncommitted_path = w_uncommitted.get_file_path();
            // Intentionally do NOT close/commit w_uncommitted!

            let w_expired = sm
                .create_partition_data_writer_default(
                    "app-exp",
                    0,
                    loc_expired.clone(),
                    64 * 1024 * 1024,
                    PartitionSplitMode::Soft,
                    PartitionType::Reduce,
                    false,
                    user.clone(),
                )
                .unwrap();
            w_expired.increment_pending_writes();
            w_expired.write(Bytes::from(vec![b'E'; 2048])).unwrap();
            w_expired.close().unwrap();

            // Wait for periodic saver to flush both committed shuffles to redb.
            thread::sleep(Duration::from_millis(120));

            // Expire app-exp-0 (must purge from disk AND redb!).
            sm.cleanup_expired_shuffle_key(["app-exp-0"], true).unwrap();
            // Wait briefly for async disk cleaner to delete app-exp/0.
            thread::sleep(Duration::from_millis(80));
            // Drop sm WITHOUT close() -> simulated SIGKILL!
        }

        // Verify redb file exists strictly under recover_tmp (not storage_tmp).
        assert!(recover_tmp.path().join("recovery.rdb").exists());

        // Run #2: restart after SIGKILL #1.
        {
            let conf = make_conf();
            let source = test_source(&conf);
            let sm2 = StorageManager::with_options(
                conf,
                source,
                StorageManagerOptions {
                    start_background_tasks: false,
                    ..Default::default()
                },
            )
            .unwrap();

            // Committed file survived SIGKILL and is served.
            let recovered = sm2
                .get_disk_file_info("app-rec-0", &loc_committed.file_name())
                .expect("committed partition must survive SIGKILL");
            assert_eq!(recovered.file_length(), 4096);
            assert_eq!(recovered.file_path(), committed_path);
            assert_eq!(fs::read(&committed_path).unwrap(), vec![b'C'; 4096]);

            // Uncommitted partial file is NEVER published and was cleaned from disk!
            assert!(sm2
                .get_file_info("app-rec-0", &loc_uncommitted.file_name())
                .is_none());
            assert!(!Path::new(&uncommitted_path).exists());

            // Expired shuffle was purged from redb and did NOT come back!
            assert!(sm2
                .get_file_info("app-exp-0", &loc_expired.file_name())
                .is_none());
            assert!(!sm2.shuffle_key_set().contains("app-exp-0"));

            // Drop sm2 WITHOUT close() -> immediate second SIGKILL!
        }

        // Run #3: restart after second immediate SIGKILL -> committed partition STILL survives!
        {
            let conf = make_conf();
            let source = test_source(&conf);
            let sm3 = StorageManager::with_options(
                conf,
                source,
                StorageManagerOptions {
                    start_background_tasks: false,
                    ..Default::default()
                },
            )
            .unwrap();

            assert!(sm3
                .get_disk_file_info("app-rec-0", &loc_committed.file_name())
                .is_some());

            // Non-graceful shutdown cleans active shuffles and removes recovery.rdb.
            sm3.close(CelebornExitKind::ExitImmediately);
        }

        assert!(!recover_tmp.path().join("recovery.rdb").exists());
    }

    #[test]
    fn graceful_shutdown_evicts_committed_memory_partition_and_recovers_on_restart() {
        let storage_tmp = TempDir::new().unwrap();
        let recover_tmp = TempDir::new().unwrap();

        let make_conf = || {
            let conf = build_local_conf(storage_tmp.path());
            conf.set("celeborn.worker.graceful.shutdown.enabled", "true")
                .unwrap();
            conf.set(
                "celeborn.worker.graceful.shutdown.recoverPath",
                recover_tmp.path().display().to_string(),
            )
            .unwrap();
            conf.set(
                "celeborn.worker.storage.storagePolicy.createFilePolicy",
                "MEMORY,SSD,HDD",
            )
            .unwrap();
            conf.set(
                "celeborn.worker.storage.storagePolicy.evictPolicy",
                "MEMORY,SSD,HDD",
            )
            .unwrap();
            conf.set("celeborn.worker.directMemoryRatioForReadBuffer", "0.05")
                .unwrap();
            conf.set(
                "celeborn.worker.directMemoryRatioForMemoryFileStorage",
                "0.4",
            )
            .unwrap();
            conf.set("celeborn.worker.directMemoryRatioToResume", "0.5")
                .unwrap();
            conf
        };

        let user = test_user("t-gs", "dave");
        let loc = make_location(
            0,
            0,
            PartitionMode::Primary,
            StorageType::Ssd,
            "",
            StorageInfo::ALL_TYPES_AVAILABLE_MASK,
        );

        {
            let conf = make_conf();
            let source = test_source(&conf);
            let mm = MemoryManager::with_options(
                &conf,
                MemoryManagerOptions {
                    max_direct_memory: Some(1_000_000),
                    start_background_tasks: false,
                    ..Default::default()
                },
            )
            .unwrap();
            let sm = StorageManager::with_options(
                conf,
                source,
                StorageManagerOptions {
                    memory_manager: Some(mm),
                    start_background_tasks: false,
                    ..Default::default()
                },
            )
            .unwrap();

            let writer = sm
                .create_partition_data_writer_default(
                    "app-mem-gs",
                    0,
                    loc.clone(),
                    64 * 1024 * 1024,
                    PartitionSplitMode::Soft,
                    PartitionType::Reduce,
                    false,
                    user.clone(),
                )
                .unwrap();
            assert_eq!(writer.current_storage_type(), Some(StorageType::Memory));
            writer.increment_pending_writes();
            writer.write(Bytes::from(vec![b'G'; 3072])).unwrap();
            assert_eq!(writer.close().unwrap(), 3072);

            sm.close(CelebornExitKind::WorkerGracefulShutdown);
        }

        // Restart and verify the formerly in-memory committed partition is recovered from disk!
        let conf = make_conf();
        let source = test_source(&conf);
        let sm2 = StorageManager::with_options(
            conf,
            source,
            StorageManagerOptions {
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .unwrap();

        let recovered = sm2
            .get_disk_file_info("app-mem-gs-0", &loc.file_name())
            .expect("evicted memory partition should recover on restart");
        assert_eq!(recovered.file_length(), 3072);
        assert_eq!(fs::read(recovered.file_path()).unwrap(), vec![b'G'; 3072]);
        sm2.close(CelebornExitKind::ExitImmediately);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn remote_hdfs_and_s3_writers_and_thorough_expiry_cleanup() {
        let (s3_endpoint, s3_state, s3_transport) = create_mock_s3_transport();
        let s3_client = Arc::new(
            S3Client::from_config(S3ClientConfig {
                dir: "s3a://celeborn-bucket/root".to_string(),
                bucket: "celeborn-bucket".to_string(),
                prefix: "root".to_string(),
                endpoint: Some(s3_endpoint),
                region: "us-east-1".to_string(),
                access_key: Some("test-ak".to_string()),
                secret_key: Some("test-sk".to_string()),
                session_token: None,
                path_style_access: true,
                max_retries: 1,
                base_delay_ms: 5,
                max_backoff_ms: 20,
                properties: BTreeMap::new(),
            })
            .unwrap()
            .with_http_transport(s3_transport),
        );

        let hdfs_fs = Arc::new(InMemoryDfsFs::new(StorageType::Hdfs));

        let conf = CelebornConf::new();
        conf.set("celeborn.storage.availableTypes", "S3,HDFS")
            .unwrap();
        conf.set("celeborn.storage.s3.dir", "s3a://celeborn-bucket/root")
            .unwrap();
        conf.set("celeborn.storage.hdfs.dir", "hdfs://nn:9000/celeborn")
            .unwrap();
        conf.set(
            "celeborn.worker.storage.workingDir",
            "celeborn-worker/shuffle_data",
        )
        .unwrap();
        conf.set("celeborn.worker.monitor.disk.enabled", "false")
            .unwrap();
        conf.set("celeborn.worker.flusher.s3.buffer.size", "4KB")
            .unwrap();
        conf.set("celeborn.worker.flusher.hdfs.buffer.size", "4KB")
            .unwrap();
        conf.set(
            "celeborn.worker.storage.storagePolicy.createFilePolicy",
            "S3,HDFS",
        )
        .unwrap();
        conf.set("celeborn.worker.checkFileClean.maxRetries", "1")
            .unwrap();
        conf.set("celeborn.worker.checkFileClean.timeout", "1ms")
            .unwrap();

        let mut dfs_map: HashMap<StorageType, Arc<dyn DfsFileSystem>> = HashMap::new();
        dfs_map.insert(
            StorageType::Hdfs,
            Arc::clone(&hdfs_fs) as Arc<dyn DfsFileSystem>,
        );

        let source = test_source(&conf);
        let sm = StorageManager::with_options(
            conf,
            source,
            StorageManagerOptions {
                s3_client: Some(Arc::clone(&s3_client)),
                dfs_filesystems: dfs_map,
                custom_device_and_disk_infos: Some((HashMap::new(), HashMap::new())),
                runtime_handle: Some(tokio::runtime::Handle::current()),
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .unwrap();

        // Remote disk snapshot should expose both HDFS and S3 virtual DiskInfos.
        let remote_disks = sm.all_disks_snapshot();
        assert!(remote_disks
            .iter()
            .any(|d| d.storage_type == StorageType::S3));
        assert!(remote_disks
            .iter()
            .any(|d| d.storage_type == StorageType::Hdfs));

        sm.ensure_s3_directory_for_shuffle_key("app-s3", 0).unwrap();

        let user = test_user("t-rem", "erin");

        // 1. S3 committed partition + S3 orphaned in-progress multipart upload.
        let loc_s3 = make_location(
            0,
            0,
            PartitionMode::Primary,
            StorageType::S3,
            "S3",
            StorageInfo::S3_MASK,
        );
        let w_s3 = sm
            .create_partition_data_writer_default(
                "app-s3",
                0,
                loc_s3.clone(),
                64 * 1024 * 1024,
                PartitionSplitMode::Soft,
                PartitionType::Reduce,
                false,
                user.clone(),
            )
            .unwrap();
        w_s3.increment_pending_writes();
        w_s3.write(Bytes::from(vec![b'Z'; 5_000])).unwrap();
        assert_eq!(w_s3.close().unwrap(), 5_000);

        // Create an orphaned multipart upload under the same S3 shuffle prefix.
        let orphan_key = format!(
            "{}orphan-file",
            s3_client.shuffle_prefix("celeborn-worker/shuffle_data", "app-s3", 0)
        );
        let _orphan_uid = s3_client
            .initiate_multipart_upload(&orphan_key)
            .await
            .unwrap();
        assert!(!s3_state.lock().objects.is_empty());
        assert_eq!(s3_state.lock().uploads.len(), 1);

        // 2. HDFS partition via injected mock DfsFileSystem.
        let loc_hdfs = make_location(
            0,
            0,
            PartitionMode::Primary,
            StorageType::Hdfs,
            "HDFS",
            StorageInfo::HDFS_MASK,
        );
        let w_hdfs = sm
            .create_partition_data_writer_default(
                "app-hdfs",
                1,
                loc_hdfs.clone(),
                64 * 1024 * 1024,
                PartitionSplitMode::Soft,
                PartitionType::Reduce,
                false,
                user.clone(),
            )
            .unwrap();
        w_hdfs.increment_pending_writes();
        w_hdfs.write(Bytes::from(vec![b'H'; 2_048])).unwrap();
        assert_eq!(w_hdfs.close().unwrap(), 2_048);

        // Resource consumption tracks HDFS bytes/files accurately.
        let rc = sm.user_resource_consumption_snapshot();
        assert_eq!(rc[&user].hdfs_bytes_written, 2_048);
        assert_eq!(rc[&user].hdfs_file_count, 1);

        // Expire both S3 and HDFS shuffles.
        sm.cleanup_expired_shuffle_key(["app-s3-0", "app-hdfs-1"], true)
            .unwrap();

        // S3 objects deleted AND orphaned multipart upload aborted!
        assert!(s3_state.lock().objects.is_empty());
        assert!(s3_state.lock().uploads.is_empty());
        assert!(!s3_state.lock().aborted_uploads.is_empty());

        // HDFS recursive delete invoked for app-hdfs/1.
        assert!(hdfs_fs
            .deleted_prefixes
            .lock()
            .iter()
            .any(|p| p.contains("app-hdfs/1")));

        sm.close(CelebornExitKind::ExitImmediately);
    }

    #[test]
    fn expired_app_dir_cleanup_and_working_dir_clean_check() {
        let tmp = TempDir::new().unwrap();
        let conf = build_local_conf(tmp.path());
        let source = test_source(&conf);

        let now_ms = Arc::new(AtomicU64::new(10_000_000_000));
        let clock: ClockFn = {
            let now = Arc::clone(&now_ms);
            Arc::new(move || now.load(Ordering::Acquire) as i64)
        };

        let sm = StorageManager::with_options(
            conf,
            source,
            StorageManagerOptions {
                clock: Some(clock),
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .unwrap();

        let working_dir = sm.healthy_local_working_dirs()[0].clone();
        let stale_app_dir = working_dir.join("stale-app-123");
        fs::create_dir_all(stale_app_dir.join("0")).unwrap();
        fs::write(stale_app_dir.join("0").join("0-0-0"), b"stale").unwrap();

        // Working dir is NOT clean while residual app dir exists.
        assert!(!sm.check_if_working_dir_cleaned());

        // Clean up app dirs older than far-future cutoff -> stale_app_dir gets deleted!
        let future_cutoff = system_now_ms() + 60_000;
        sm.cleanup_expired_app_dirs(future_cutoff);

        // Wait briefly for disk cleaner pool to remove stale_app_dir.
        let deadline = Instant::now() + Duration::from_secs(3);
        while stale_app_dir.exists() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        assert!(!stale_app_dir.exists());
        assert!(sm.check_if_working_dir_cleaned());

        sm.close(CelebornExitKind::ExitImmediately);
    }

    #[test]
    fn suggested_mount_round_robin_and_map_partition_sigkill_recovery_with_stale_pruning() {
        let storage_tmp = TempDir::new().unwrap();
        let recover_tmp = TempDir::new().unwrap();
        let dir1 = storage_tmp
            .path()
            .join("d1")
            .join("celeborn-worker/shuffle_data");
        let dir2 = storage_tmp
            .path()
            .join("d2")
            .join("celeborn-worker/shuffle_data");
        fs::create_dir_all(&dir1).unwrap();
        fs::create_dir_all(&dir2).unwrap();

        let make_conf = || {
            let conf = build_local_conf(storage_tmp.path());
            conf.set("celeborn.worker.graceful.shutdown.enabled", "true")
                .unwrap();
            conf.set(
                "celeborn.worker.graceful.shutdown.recoverPath",
                recover_tmp.path().display().to_string(),
            )
            .unwrap();
            conf.set(
                "celeborn.worker.graceful.shutdown.saveCommittedFileInfo.sync",
                "true",
            )
            .unwrap();
            conf
        };

        let build_disks = || {
            let mut d1 = DiskInfo::with_dirs_and_metrics(
                "/mnt/ssd1",
                vec![dir1.clone()],
                Some("nvme0".to_string()),
                4,
                1,
                1,
            );
            d1.configured_usable_space = 500 * 1024 * 1024;
            d1.storage_type = StorageType::Ssd;
            d1.thread_count = 1;

            let mut d2 = DiskInfo::with_dirs_and_metrics(
                "/mnt/ssd2",
                vec![dir2.clone()],
                Some("nvme1".to_string()),
                4,
                1,
                1,
            );
            d2.configured_usable_space = 500 * 1024 * 1024;
            d2.storage_type = StorageType::Ssd;
            d2.thread_count = 1;

            let mut dev1 = DeviceInfo::new("nvme0");
            dev1.add_disk_info(d1.clone());
            let mut dev2 = DeviceInfo::new("nvme1");
            dev2.add_disk_info(d2.clone());

            let mut devs = HashMap::new();
            devs.insert("nvme0".to_string(), dev1);
            devs.insert("nvme1".to_string(), dev2);
            let mut disks = HashMap::new();
            disks.insert("/mnt/ssd1".to_string(), d1);
            disks.insert("/mnt/ssd2".to_string(), d2);
            (devs, disks)
        };

        let mib = 1024 * 1024;
        let user = test_user("t-rr", "frank");
        let loc_p0 = make_location(
            0,
            0,
            PartitionMode::Primary,
            StorageType::Ssd,
            "/mnt/ssd2",
            StorageInfo::ALL_TYPES_AVAILABLE_MASK,
        );
        let loc_p1 = make_location(
            1,
            0,
            PartitionMode::Primary,
            StorageType::Ssd,
            "",
            StorageInfo::ALL_TYPES_AVAILABLE_MASK,
        );
        let loc_p2 = make_location(
            2,
            0,
            PartitionMode::Primary,
            StorageType::Ssd,
            "",
            StorageInfo::ALL_TYPES_AVAILABLE_MASK,
        );

        let stale_path;
        let map_path;

        {
            let conf = make_conf();
            let source = test_source(&conf);
            let probe = Arc::new(MockDiskProbe::new(vec![
                ("/mnt/ssd1", 10_000 * mib, 9_000 * mib),
                ("/mnt/ssd2", 10_000 * mib, 9_000 * mib),
            ]));
            let sm = StorageManager::with_options(
                conf,
                source,
                StorageManagerOptions {
                    disk_check_probe: Some(probe),
                    custom_device_and_disk_infos: Some(build_disks()),
                    start_background_tasks: false,
                    ..Default::default()
                },
            )
            .unwrap();

            // Suggested mount point `/mnt/ssd2` must place the file under `dir2`.
            let w0 = sm
                .create_partition_data_writer(
                    "app-map",
                    0,
                    loc_p0.clone(),
                    64 * 1024 * 1024,
                    PartitionSplitMode::Soft,
                    PartitionType::Map,
                    false,
                    user.clone(),
                    true,
                    true,
                )
                .unwrap();
            assert!(Path::new(&w0.get_file_path()).starts_with(&dir2));
            w0.push_data_handshake(2, 4096).unwrap();
            w0.region_start(0, false).unwrap();
            w0.segment_start(0, 0).unwrap();
            let mut rec = Vec::with_capacity(24);
            rec.extend_from_slice(&0i32.to_be_bytes());
            rec.extend_from_slice(&0i32.to_be_bytes());
            rec.extend_from_slice(&0i32.to_be_bytes());
            rec.extend_from_slice(&8i32.to_be_bytes());
            rec.extend_from_slice(b"segdata!");
            w0.increment_pending_writes();
            w0.write(Bytes::from(rec)).unwrap();
            w0.region_finish().unwrap();
            assert_eq!(w0.close().unwrap(), 24);
            map_path = w0.get_file_path();

            // Without suggested mount point, round-robin alternates across dir1 and dir2.
            let w1 = sm
                .create_partition_data_writer_default(
                    "app-rr",
                    1,
                    loc_p1.clone(),
                    64 * 1024 * 1024,
                    PartitionSplitMode::Soft,
                    PartitionType::Reduce,
                    false,
                    user.clone(),
                )
                .unwrap();
            w1.increment_pending_writes();
            w1.write(Bytes::from_static(b"part1")).unwrap();
            w1.close().unwrap();

            let w2 = sm
                .create_partition_data_writer_default(
                    "app-rr",
                    1,
                    loc_p2.clone(),
                    64 * 1024 * 1024,
                    PartitionSplitMode::Soft,
                    PartitionType::Reduce,
                    false,
                    user.clone(),
                )
                .unwrap();
            w2.increment_pending_writes();
            w2.write(Bytes::from_static(b"part2")).unwrap();
            w2.close().unwrap();

            assert_ne!(
                Path::new(&w1.get_file_path()).starts_with(&dir1),
                Path::new(&w2.get_file_path()).starts_with(&dir1),
                "round-robin should distribute across healthy local working dirs"
            );
            stale_path = w2.get_file_path();

            // Persist committed file infos to redb, then drop without close (SIGKILL).
            sm.flush_committed_file_infos_now(Some(true)).unwrap();
        }

        // Externally delete w2's file before restart to verify stale recovery pruning.
        fs::remove_file(&stale_path).unwrap();

        let conf = make_conf();
        let source = test_source(&conf);
        let probe = Arc::new(MockDiskProbe::new(vec![
            ("/mnt/ssd1", 10_000 * mib, 9_000 * mib),
            ("/mnt/ssd2", 10_000 * mib, 9_000 * mib),
        ]));
        let sm2 = StorageManager::with_options(
            conf,
            source,
            StorageManagerOptions {
                disk_check_probe: Some(probe),
                custom_device_and_disk_infos: Some(build_disks()),
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .unwrap();

        // Map partition recovered with segment visibility & closed flag intact.
        let rec_map = sm2
            .get_disk_file_info("app-map-0", &loc_p0.file_name())
            .expect("committed map partition should recover");
        assert_eq!(rec_map.file_path(), map_path);
        let map_meta = rec_map.map_file_meta().expect("MapFileMeta");
        assert!(map_meta.is_writer_closed());
        assert!(map_meta.is_segment_granularity_visible());
        assert_eq!(map_meta.num_sub_partitions(), 2);

        // Existing reduce file recovered, stale missing reduce file pruned!
        assert!(sm2
            .get_disk_file_info("app-rr-1", &loc_p1.file_name())
            .is_some());
        assert!(sm2
            .get_disk_file_info("app-rr-1", &loc_p2.file_name())
            .is_none());

        sm2.close(CelebornExitKind::ExitImmediately);
    }

    #[test]
    fn clean_file_emptying_shuffle_deletes_key_from_recovery_db() {
        let storage_tmp = TempDir::new().unwrap();
        let recover_tmp = TempDir::new().unwrap();
        let make_conf = || {
            let conf = build_local_conf(storage_tmp.path());
            conf.set("celeborn.worker.graceful.shutdown.enabled", "true")
                .unwrap();
            conf.set(
                "celeborn.worker.graceful.shutdown.recoverPath",
                recover_tmp.path().display().to_string(),
            )
            .unwrap();
            conf.set(
                "celeborn.worker.graceful.shutdown.saveCommittedFileInfo.sync",
                "true",
            )
            .unwrap();
            conf
        };

        let user = test_user("t", "u");
        let loc0 = make_location(
            0,
            0,
            PartitionMode::Primary,
            StorageType::Hdd,
            "",
            StorageInfo::LOCAL_DISK_MASK,
        );
        let loc1 = make_location(
            1,
            0,
            PartitionMode::Primary,
            StorageType::Hdd,
            "",
            StorageInfo::LOCAL_DISK_MASK,
        );

        {
            let conf = make_conf();
            let sm = StorageManager::with_options(
                conf.clone(),
                test_source(&conf),
                StorageManagerOptions {
                    start_background_tasks: false,
                    ..Default::default()
                },
            )
            .unwrap();

            for loc in [&loc0, &loc1] {
                let w = sm
                    .create_partition_data_writer_default(
                        "app-clean",
                        0,
                        loc.clone(),
                        64 * 1024 * 1024,
                        PartitionSplitMode::Soft,
                        PartitionType::Reduce,
                        false,
                        user.clone(),
                    )
                    .unwrap();
                w.increment_pending_writes();
                w.write(Bytes::from_static(b"payload-data")).unwrap();
                w.close().unwrap();
            }
            sm.flush_committed_file_infos_now(Some(true)).unwrap();

            // Remove first file -> shuffle still has 1 committed file.
            sm.clean_file("app-clean-0", &loc0.file_name());
            sm.flush_committed_file_infos_now(Some(true)).unwrap();
            let reloaded = sm
                .committed_file_info_store()
                .unwrap()
                .reload_committed_file_infos(None, false)
                .unwrap();
            assert_eq!(reloaded["app-clean-0"].len(), 1);
            assert!(reloaded["app-clean-0"].contains_key(&loc1.file_name()));

            // Remove second (last) file -> shuffle key must be removed from committed_file_infos
            // AND deleted from redb so restart/SIGKILL never resurrects stale entries.
            sm.clean_file("app-clean-0", &loc1.file_name());
            assert!(!sm.committed_shuffle_key_set().contains("app-clean-0"));
            let reloaded_after = sm
                .committed_file_info_store()
                .unwrap()
                .reload_committed_file_infos(None, false)
                .unwrap();
            assert!(!reloaded_after.contains_key("app-clean-0"));

            sm.close(CelebornExitKind::WorkerGracefulShutdown);
        }

        // Restart and verify the emptied shuffle is not resurrected.
        let conf = make_conf();
        let sm2 = StorageManager::with_options(
            conf.clone(),
            test_source(&conf),
            StorageManagerOptions {
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(sm2
            .get_disk_file_info("app-clean-0", &loc0.file_name())
            .is_none());
        assert!(sm2
            .get_disk_file_info("app-clean-0", &loc1.file_name())
            .is_none());
        sm2.close(CelebornExitKind::ExitImmediately);
    }

    #[test]
    fn concurrent_saver_and_expire_cleanup_never_resurrect_expired_shuffles() {
        let storage_tmp = TempDir::new().unwrap();
        let recover_tmp = TempDir::new().unwrap();
        let conf = build_local_conf(storage_tmp.path());
        conf.set("celeborn.worker.graceful.shutdown.enabled", "true")
            .unwrap();
        conf.set(
            "celeborn.worker.graceful.shutdown.recoverPath",
            recover_tmp.path().display().to_string(),
        )
        .unwrap();
        conf.set(
            "celeborn.worker.graceful.shutdown.saveCommittedFileInfo.sync",
            "true",
        )
        .unwrap();

        let sm = StorageManager::with_options(
            conf.clone(),
            test_source(&conf),
            StorageManagerOptions {
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .unwrap();

        let stop = Arc::new(AtomicBool::new(false));
        let stop_saver = Arc::clone(&stop);
        let sm_saver = Arc::clone(&sm);
        let saver_thread = thread::spawn(move || {
            while !stop_saver.load(Ordering::Acquire) {
                let _ = sm_saver.flush_committed_file_infos_now(Some(true));
                thread::yield_now();
            }
        });

        let user = test_user("t", "u");
        for i in 0..30 {
            let loc = make_location(
                0,
                0,
                PartitionMode::Primary,
                StorageType::Hdd,
                "",
                StorageInfo::LOCAL_DISK_MASK,
            );
            let w = sm
                .create_partition_data_writer_default(
                    "app-race",
                    i,
                    loc,
                    64 * 1024 * 1024,
                    PartitionSplitMode::Soft,
                    PartitionType::Reduce,
                    false,
                    user.clone(),
                )
                .unwrap();
            w.increment_pending_writes();
            w.write(Bytes::from_static(b"race-payload")).unwrap();
            w.close().unwrap();

            let key = format!("app-race-{i}");
            sm.cleanup_expired_shuffle_key([key.as_str()], true)
                .unwrap();
        }

        stop.store(true, Ordering::Release);
        saver_thread.join().unwrap();

        // No expired shuffle may have been resurrected in redb by the concurrent saver.
        let persisted = sm
            .committed_file_info_store()
            .unwrap()
            .reload_committed_file_infos(None, false)
            .unwrap();
        assert!(
            persisted.is_empty(),
            "expired shuffles resurrected in recovery DB: {:?}",
            persisted.keys().collect::<Vec<_>>()
        );

        sm.close(CelebornExitKind::ExitImmediately);
    }

    #[test]
    fn s3_recovery_restart_passes_working_dir_clean_check_without_delay() {
        let storage_tmp = TempDir::new().unwrap();
        let recover_tmp = TempDir::new().unwrap();
        let (endpoint, s3_state, transport) = create_mock_s3_transport();

        let make_s3_client = || {
            let cfg = S3ClientConfig {
                dir: "s3a://rec-bucket/celeborn".to_string(),
                endpoint: Some(endpoint.clone()),
                bucket: "rec-bucket".to_string(),
                prefix: "celeborn".to_string(),
                region: "us-east-1".to_string(),
                access_key: Some("ak".to_string()),
                secret_key: Some("sk".to_string()),
                session_token: None,
                path_style_access: true,
                max_retries: 1,
                base_delay_ms: 5,
                max_backoff_ms: 20,
                properties: BTreeMap::new(),
            };
            Arc::new(
                S3Client::from_config(cfg)
                    .unwrap()
                    .with_http_transport(Arc::clone(&transport)),
            )
        };

        let make_conf = || {
            let conf = build_local_conf(storage_tmp.path());
            conf.set("celeborn.storage.availableTypes", "HDD,S3")
                .unwrap();
            conf.set("celeborn.storage.s3.dir", "s3a://rec-bucket/celeborn")
                .unwrap();
            conf.set("celeborn.worker.graceful.shutdown.enabled", "true")
                .unwrap();
            conf.set(
                "celeborn.worker.graceful.shutdown.recoverPath",
                recover_tmp.path().display().to_string(),
            )
            .unwrap();
            conf.set("celeborn.worker.checkFileClean.maxRetries", "3")
                .unwrap();
            conf.set("celeborn.worker.checkFileClean.timeout", "400ms")
                .unwrap();
            conf
        };

        let loc = make_location(
            0,
            0,
            PartitionMode::Primary,
            StorageType::S3,
            "",
            StorageInfo::S3_MASK,
        );

        {
            let conf = make_conf();
            let sm = StorageManager::with_options(
                conf.clone(),
                test_source(&conf),
                StorageManagerOptions {
                    s3_client: Some(make_s3_client()),
                    start_background_tasks: false,
                    ..Default::default()
                },
            )
            .unwrap();
            let w = sm
                .create_partition_data_writer_default(
                    "app-s3-rec",
                    0,
                    loc.clone(),
                    64 * 1024 * 1024,
                    PartitionSplitMode::Soft,
                    PartitionType::Reduce,
                    false,
                    test_user("t", "u"),
                )
                .unwrap();
            w.increment_pending_writes();
            w.write(Bytes::from_static(b"s3-recovered-payload"))
                .unwrap();
            w.close().unwrap();
            sm.flush_committed_file_infos_now(Some(true)).unwrap();
            // Simulate SIGKILL (drop without close).
        }

        // Verify mock S3 contains the partition objects under the app subdirectory.
        assert!(!s3_state.lock().objects.is_empty());

        // Restart StorageManager: working dir clean check must pass immediately without delaying!
        let started = Instant::now();
        let conf = make_conf();
        let sm2 = StorageManager::with_options(
            conf.clone(),
            test_source(&conf),
            StorageManagerOptions {
                s3_client: Some(make_s3_client()),
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(
            started.elapsed() < Duration::from_millis(350),
            "restart should not stall on checkFileClean retries: elapsed {:?}",
            started.elapsed()
        );
        assert!(sm2.check_if_working_dir_cleaned());
        assert!(sm2
            .get_disk_file_info("app-s3-rec-0", &loc.file_name())
            .is_some());

        // A stray direct file under the S3 working directory must still be flagged as dirty.
        s3_state.lock().objects.insert(
            "celeborn/celeborn-worker/shuffle_data/stray.tmp".to_string(),
            b"stray".to_vec(),
        );
        // Set maxRetries=1 check on a fresh check call by lowering wait only in assertion timing:
        assert!(!sm2.check_remote_working_dirs_cleaned());

        // Removing the stray direct file makes it clean again even while app subdirs remain.
        s3_state
            .lock()
            .objects
            .remove("celeborn/celeborn-worker/shuffle_data/stray.tmp");
        assert!(sm2.check_remote_working_dirs_cleaned());

        sm2.close(CelebornExitKind::ExitImmediately);
    }

    #[test]
    fn test_storage_manager_flushers_report_consumed_bytes_to_late_initialized_congestion_controller(
    ) {
        use crate::storage::congestion::{NoopMemoryUsageProvider, GLOBAL_SINGLETON_TEST_LOCK};

        let _guard = GLOBAL_SINGLETON_TEST_LOCK.lock();
        CongestionController::destroy();
        assert!(CongestionController::instance().is_none());

        let tmp = tempfile::tempdir().unwrap();
        let storage_dir = tmp.path().join("disk1");
        fs::create_dir_all(&storage_dir).unwrap();
        let conf = build_local_conf(&storage_dir);
        let source = Arc::new(WorkerSource::new(&conf));

        // Construct StorageManager BEFORE CongestionController::initialize (Worker.scala order).
        let sm = StorageManager::with_options(
            conf.clone(),
            Arc::clone(&source),
            StorageManagerOptions {
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .unwrap();

        let cc = CongestionController::initialize(
            Arc::clone(&source),
            5,
            &conf,
            None,
            NoopMemoryUsageProvider::shared(),
        )
        .expect("initialize global congestion controller");
        let user = test_user("t1", "u1");
        let user_ctx = cc.get_user_congestion_context(&user);
        user_ctx.update_produce_bytes(1024);

        let loc = make_location(
            0,
            0,
            PartitionMode::Primary,
            StorageType::Ssd,
            "",
            StorageInfo::ALL_TYPES_AVAILABLE_MASK,
        );
        let writer = sm
            .create_partition_data_writer_default(
                "app-late-cc",
                0,
                loc,
                64 * 1024 * 1024,
                PartitionSplitMode::Soft,
                PartitionType::Reduce,
                false,
                user,
            )
            .unwrap();
        writer.increment_pending_writes();
        writer.write(Bytes::from(vec![0x5Au8; 8192])).unwrap();
        writer.close().unwrap();

        assert!(
            cc.consumed_buffer_status_hub().avg_bytes_per_sec() > 0,
            "LocalFlusher created before CongestionController::initialize must report consumed bytes"
        );
        assert!(
            cc.get_potential_consume_speed() > 0,
            "POTENTIAL_CONSUME_SPEED must be updated when StorageManager flushes after late CongestionController::initialize"
        );

        sm.close(CelebornExitKind::ExitImmediately);
        CongestionController::destroy();
    }

    #[tokio::test]
    async fn storage_manager_remote_ops_do_not_deadlock_on_current_thread_runtime() {
        let handle = tokio::runtime::Handle::current();
        assert_eq!(
            handle.runtime_flavor(),
            tokio::runtime::RuntimeFlavor::CurrentThread
        );

        struct DelayedHdfsSink {
            path: String,
            files: Arc<DashMap<String, Vec<u8>>>,
        }

        impl crate::storage::device_flusher::DfsFlushSink for DelayedHdfsSink {
            fn write_bytes(
                &self,
                data: Bytes,
            ) -> futures::future::BoxFuture<'_, crate::storage::remote::RemoteStorageResult<usize>>
            {
                let path = self.path.clone();
                let files = Arc::clone(&self.files);
                Box::pin(async move {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    let len = data.len();
                    files.entry(path).or_default().extend_from_slice(&data);
                    Ok(len)
                })
            }
        }

        struct DelayedHdfsFs {
            files: Arc<DashMap<String, Vec<u8>>>,
            deleted_prefixes: Mutex<Vec<String>>,
        }

        impl DelayedHdfsFs {
            fn new() -> Arc<Self> {
                Arc::new(Self {
                    files: Arc::new(DashMap::new()),
                    deleted_prefixes: Mutex::new(Vec::new()),
                })
            }
        }

        impl DfsFileSystem for DelayedHdfsFs {
            fn storage_type(&self) -> StorageType {
                StorageType::Hdfs
            }

            fn create_empty<'a>(
                &'a self,
                path: &'a str,
                _overwrite: bool,
                _replication: Option<u32>,
            ) -> futures::future::BoxFuture<'a, crate::storage::remote::RemoteStorageResult<()>>
            {
                Box::pin(async move {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    self.files.insert(path.to_string(), Vec::new());
                    Ok(())
                })
            }

            fn create_writer<'a>(
                &'a self,
                path: &'a str,
                _overwrite: bool,
                _replication: Option<u32>,
            ) -> futures::future::BoxFuture<
                'a,
                crate::storage::remote::RemoteStorageResult<
                    crate::storage::tier_writer::DfsWriterHandle,
                >,
            > {
                Box::pin(async move {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    self.files.insert(path.to_string(), Vec::new());
                    Ok(crate::storage::tier_writer::DfsWriterHandle::Custom(
                        Arc::new(DelayedHdfsSink {
                            path: path.to_string(),
                            files: Arc::clone(&self.files),
                        }),
                    ))
                })
            }

            fn write_file<'a>(
                &'a self,
                path: &'a str,
                data: Bytes,
                _overwrite: bool,
                _replication: Option<u32>,
            ) -> futures::future::BoxFuture<'a, crate::storage::remote::RemoteStorageResult<()>>
            {
                Box::pin(async move {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    self.files.insert(path.to_string(), data.to_vec());
                    Ok(())
                })
            }

            fn append_bytes<'a>(
                &'a self,
                path: &'a str,
                data: Bytes,
            ) -> futures::future::BoxFuture<'a, crate::storage::remote::RemoteStorageResult<()>>
            {
                Box::pin(async move {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    self.files
                        .entry(path.to_string())
                        .or_default()
                        .extend_from_slice(&data);
                    Ok(())
                })
            }

            fn exists<'a>(
                &'a self,
                path: &'a str,
            ) -> futures::future::BoxFuture<'a, crate::storage::remote::RemoteStorageResult<bool>>
            {
                Box::pin(async move {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    Ok(self.files.contains_key(path))
                })
            }

            fn delete<'a>(
                &'a self,
                path: &'a str,
                _recursive: bool,
            ) -> futures::future::BoxFuture<'a, crate::storage::remote::RemoteStorageResult<bool>>
            {
                Box::pin(async move {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    self.deleted_prefixes.lock().push(path.to_string());
                    Ok(true)
                })
            }

            fn custom_append_sink(
                &self,
                path: &str,
            ) -> Option<Arc<dyn crate::storage::device_flusher::DfsFlushSink>> {
                Some(Arc::new(DelayedHdfsSink {
                    path: path.to_string(),
                    files: Arc::clone(&self.files),
                }))
            }
        }

        let hdfs_fs = DelayedHdfsFs::new();
        let conf = CelebornConf::new();
        conf.set("celeborn.storage.availableTypes", "HDFS").unwrap();
        conf.set("celeborn.storage.hdfs.dir", "hdfs://nn:9000/celeborn")
            .unwrap();
        conf.set(
            "celeborn.worker.storage.workingDir",
            "celeborn-worker/shuffle_data",
        )
        .unwrap();
        conf.set("celeborn.worker.monitor.disk.enabled", "false")
            .unwrap();
        conf.set("celeborn.worker.flusher.hdfs.buffer.size", "64")
            .unwrap();
        conf.set("celeborn.worker.writer.close.timeout", "3s")
            .unwrap();
        conf.set(
            "celeborn.worker.storage.storagePolicy.createFilePolicy",
            "HDFS",
        )
        .unwrap();

        let mut dfs_map: HashMap<StorageType, Arc<dyn DfsFileSystem>> = HashMap::new();
        dfs_map.insert(
            StorageType::Hdfs,
            Arc::clone(&hdfs_fs) as Arc<dyn DfsFileSystem>,
        );

        let source = test_source(&conf);
        let sm = StorageManager::with_options(
            conf,
            source,
            StorageManagerOptions {
                dfs_filesystems: dfs_map,
                custom_device_and_disk_infos: Some((HashMap::new(), HashMap::new())),
                runtime_handle: Some(handle),
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .unwrap();

        let user = test_user("t-ct", "alice");
        let loc_hdfs = make_location(
            0,
            0,
            PartitionMode::Primary,
            StorageType::Hdfs,
            "HDFS",
            StorageInfo::HDFS_MASK,
        );
        let writer = sm
            .create_partition_data_writer_default(
                "app-ct",
                1,
                loc_hdfs,
                64 * 1024 * 1024,
                PartitionSplitMode::Soft,
                PartitionType::Reduce,
                false,
                user,
            )
            .unwrap();
        writer.increment_pending_writes();
        writer.write(Bytes::from(vec![b'Z'; 256])).unwrap();
        assert_eq!(writer.close().unwrap(), 256);

        // Invoke remote cleanup from a plain OS thread while the CurrentThread runtime thread
        // synchronously blocks joining it — exercises StorageManager's non-Tokio branch with a
        // captured CurrentThread handle.
        let sm_for_thread = Arc::clone(&sm);
        thread::spawn(move || {
            sm_for_thread
                .cleanup_expired_shuffle_key(["app-ct-1"], true)
                .unwrap();
        })
        .join()
        .expect("cleanup thread must not panic");

        assert!(hdfs_fs
            .deleted_prefixes
            .lock()
            .iter()
            .any(|p| p.contains("app-ct/1")));

        sm.close(CelebornExitKind::ExitImmediately);
    }

    #[test]
    fn storage_manager_passes_explicit_runtime_handle_to_hdfs_client() {
        let mt_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let mt_handle = mt_rt.handle().clone();

        let conf = CelebornConf::new();
        conf.set("celeborn.storage.availableTypes", "HDFS").unwrap();
        conf.set(
            "celeborn.storage.hdfs.dir",
            "hdfs://127.0.0.1:9000/celeborn",
        )
        .unwrap();
        conf.set("celeborn.hadoop.dfs.client.failover.max.attempts", "0")
            .unwrap();
        conf.set("celeborn.hadoop.dfs.client.failover.sleep.base.millis", "1")
            .unwrap();
        conf.set("celeborn.worker.monitor.disk.enabled", "false")
            .unwrap();

        // Construct StorageManager on a plain OS thread while passing an explicit MultiThread
        // runtime_handle in StorageManagerOptions.
        let source = test_source(&conf);
        let sm = StorageManager::with_options(
            conf.clone(),
            source,
            StorageManagerOptions {
                custom_device_and_disk_infos: Some((HashMap::new(), HashMap::new())),
                runtime_handle: Some(mt_handle.clone()),
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .unwrap();

        let hdfs_client = sm
            .dfs_file_system(StorageType::Hdfs)
            .and_then(|fs| fs.hdfs_client())
            .expect("HdfsClient constructed from conf");
        assert_eq!(hdfs_client.io_runtime_handle().id(), mt_handle.id());
        sm.close(CelebornExitKind::ExitImmediately);

        // Construct StorageManager on a plain OS thread with runtime_handle=None: must bind
        // HdfsClient to the persistent MultiThread fallback runtime.
        let source2 = test_source(&conf);
        let sm2 = StorageManager::with_options(
            conf,
            source2,
            StorageManagerOptions {
                custom_device_and_disk_infos: Some((HashMap::new(), HashMap::new())),
                runtime_handle: None,
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .unwrap();
        let hdfs_client2 = sm2
            .dfs_file_system(StorageType::Hdfs)
            .and_then(|fs| fs.hdfs_client())
            .expect("HdfsClient constructed with fallback runtime");
        assert_eq!(
            hdfs_client2.io_runtime_handle().runtime_flavor(),
            tokio::runtime::RuntimeFlavor::MultiThread
        );
        sm2.close(CelebornExitKind::ExitImmediately);
    }

    #[test]
    fn failed_eviction_cleans_up_local_file_registry_and_device_monitor() {
        let tmp = TempDir::new().unwrap();
        let storage_dir = tmp.path().join("ssd0");
        fs::create_dir_all(&storage_dir).unwrap();

        let conf = CelebornConf::new();
        conf.set(
            "celeborn.worker.storage.dirs",
            format!(
                "{}:capacity=10GB:disktype=SSD:flushthread=2",
                storage_dir.display()
            ),
        )
        .unwrap();
        conf.set("celeborn.storage.availableTypes", "MEMORY,SSD")
            .unwrap();
        conf.set(
            "celeborn.worker.storage.storagePolicy.createFilePolicy",
            "MEMORY,SSD",
        )
        .unwrap();
        conf.set(
            "celeborn.worker.storage.storagePolicy.evictPolicy",
            "MEMORY,SSD",
        )
        .unwrap();
        conf.set("celeborn.shuffle.chunk.size", "8").unwrap();
        conf.set(
            "celeborn.worker.directMemoryRatioForMemoryFileStorage",
            "0.2",
        )
        .unwrap();
        conf.set("celeborn.worker.monitor.disk.enabled", "true")
            .unwrap();
        conf.set("celeborn.worker.monitor.disk.checkInterval", "60s")
            .unwrap();
        conf.set("celeborn.worker.flusher.buffer.size", "4KB")
            .unwrap();
        conf.set("celeborn.worker.checkFileClean.maxRetries", "1")
            .unwrap();
        conf.set("celeborn.worker.checkFileClean.timeout", "1ms")
            .unwrap();

        let source = test_source(&conf);
        let mm = MemoryManager::with_options(
            &conf,
            MemoryManagerOptions {
                max_direct_memory: Some(64 * 1024 * 1024),
                direct_memory_monitor: Some(Arc::new(AtomicDirectMemoryMonitor::new())),
                start_background_tasks: false,
                ..Default::default()
            },
        )
        .unwrap();
        let probe = Arc::new(MockDiskProbe::new(vec![(
            storage_dir.to_str().unwrap(),
            10 * 1024 * 1024 * 1024,
            8 * 1024 * 1024 * 1024,
        )]));

        let working_dir = storage_dir.join("celeborn-worker/shuffle_data");
        fs::create_dir_all(&working_dir).unwrap();
        let mount_point = storage_dir.to_string_lossy().to_string();
        let mut raw_disk = DiskInfo::with_storage_type(
            &mount_point,
            8 * 1024 * 1024 * 1024,
            0,
            0,
            0,
            StorageType::Ssd,
        );
        raw_disk.dirs = vec![working_dir.clone()];
        raw_disk.thread_count = 2;
        raw_disk.total_space = 10 * 1024 * 1024 * 1024;
        raw_disk.configured_usable_space = 8 * 1024 * 1024 * 1024;
        raw_disk.actual_usable_space = 8 * 1024 * 1024 * 1024;

        let mut raw_disks = HashMap::new();
        raw_disks.insert(mount_point.clone(), raw_disk.clone());
        let mut dev_info = DeviceInfo::new("dev-ssd0");
        dev_info.disk_infos = vec![raw_disk];
        let mut raw_devices = HashMap::new();
        raw_devices.insert("dev-ssd0".to_string(), dev_info);

        let sm = StorageManager::with_options(
            conf,
            source,
            StorageManagerOptions {
                memory_manager: Some(Arc::clone(&mm)),
                disk_check_probe: Some(probe),
                custom_device_and_disk_infos: Some((raw_devices, raw_disks)),
                start_background_tasks: false,
                register_with_memory_manager: false,
                ..Default::default()
            },
        )
        .unwrap();

        let user = test_user("t-evict", "alice");
        let loc = make_location(
            0,
            0,
            PartitionMode::Primary,
            StorageType::Ssd,
            &mount_point,
            StorageInfo::MEMORY_MASK | StorageInfo::LOCAL_DISK_MASK,
        );
        let file_name = loc.file_name();
        let shuffle_key = "app-evict-local-1";

        let writer = sm
            .create_partition_data_writer_default(
                "app-evict-local",
                1,
                loc.clone(),
                64 * 1024 * 1024,
                PartitionSplitMode::Soft,
                PartitionType::Reduce,
                false,
                user.clone(),
            )
            .unwrap();
        assert_eq!(writer.current_storage_type(), Some(StorageType::Memory));

        // Write a corrupt reduce batch (> chunk_size=8 with negative compressed_size) so
        // rebuild_chunk_offsets_for_buffer fails with InvalidData during eviction.
        let mut corrupt_batch = Vec::with_capacity(16);
        corrupt_batch.extend_from_slice(&0i32.to_ne_bytes()); // mapId
        corrupt_batch.extend_from_slice(&0i32.to_ne_bytes()); // attemptId
        corrupt_batch.extend_from_slice(&0i32.to_ne_bytes()); // batchId
        corrupt_batch.extend_from_slice(&(-1i32).to_ne_bytes()); // invalid negative compressedSize
        writer.increment_pending_writes();
        writer.write(Bytes::from(corrupt_batch)).unwrap();
        assert_eq!(mm.get_memory_file_storage_counter(), 16);

        let expected_local_path = working_dir
            .join("app-evict-local")
            .join("1")
            .join(&file_name);

        let err = writer
            .evict(false)
            .expect_err("corrupt batch must fail eviction");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);

        // Verify all eagerly created local resources were rolled back cleanly:
        assert!(
            !expected_local_path.exists(),
            "failed eviction must delete newly created local file"
        );
        assert!(
            sm.get_disk_file_info(shuffle_key, &file_name).is_none(),
            "failed eviction must unregister DiskFileInfo from StorageManager"
        );
        assert!(
            sm.working_dir_writers
                .get(&working_dir)
                .is_none_or(|m| m.is_empty()),
            "failed eviction must unregister writer from working_dir_writers"
        );
        assert!(
            writer.writer_context().device_observer_id().is_none(),
            "failed eviction must unregister DeviceMonitor observer"
        );
        assert!(
            writer.writer_context().working_dir().is_none(),
            "failed eviction must restore context working_dir"
        );
        assert!(
            writer.get_exception().is_none(),
            "failed eviction cleanup must not poison shared FlushNotifier"
        );
        assert_eq!(writer.current_storage_type(), Some(StorageType::Memory));
        assert_eq!(mm.get_memory_file_storage_counter(), 16);
        assert_eq!(mm.get_disk_buffer_counter(), 0);

        // Because the stale local file was deleted, retrying eviction must NOT fail with
        // AlreadyExists (it fails again with InvalidData from the corrupt batch, not AlreadyExists).
        let err2 = writer
            .evict(false)
            .expect_err("retry still hits corrupt batch");
        assert_eq!(err2.kind(), io::ErrorKind::InvalidData);
        assert!(!expected_local_path.exists());
        assert!(sm.get_disk_file_info(shuffle_key, &file_name).is_none());

        // Destroy the corrupt memory writer and verify a fresh writer for the same partition file
        // can immediately create and evict to local disk without AlreadyExists.
        writer.destroy(io::Error::other("cleanup"));
        sm.clean_file(shuffle_key, &file_name);

        let writer2 = sm
            .create_partition_data_writer_default(
                "app-evict-local",
                1,
                loc,
                64 * 1024 * 1024,
                PartitionSplitMode::Soft,
                PartitionType::Reduce,
                false,
                user,
            )
            .unwrap();
        let mut valid_batch = Vec::with_capacity(20);
        valid_batch.extend_from_slice(&0i32.to_ne_bytes()); // mapId
        valid_batch.extend_from_slice(&0i32.to_ne_bytes()); // attemptId
        valid_batch.extend_from_slice(&0i32.to_ne_bytes()); // batchId
        valid_batch.extend_from_slice(&4i32.to_ne_bytes()); // compressedSize
        valid_batch.extend_from_slice(b"good");
        writer2.increment_pending_writes();
        writer2.write(Bytes::from(valid_batch)).unwrap();
        assert!(writer2.evict(false).unwrap());
        assert_eq!(writer2.current_storage_type(), Some(StorageType::Ssd));
        assert_eq!(writer2.close().unwrap(), 20);

        sm.close(CelebornExitKind::ExitImmediately);
    }

    #[test]
    fn failed_eviction_aborts_s3_oss_and_deletes_hdfs_resources() {
        #[derive(Default)]
        struct TrackingS3State {
            next_id: usize,
            initiated_uploads: Vec<String>,
            aborted_uploads: Vec<String>,
            deleted_keys: Vec<String>,
        }

        struct TrackingS3Transport {
            state: Arc<Mutex<TrackingS3State>>,
        }

        impl S3HttpTransport for TrackingS3Transport {
            fn send(
                &self,
                request: S3HttpRequest,
            ) -> BoxFuture<'_, RemoteStorageResult<S3HttpResponse>> {
                let state = Arc::clone(&self.state);
                Box::pin(async move {
                    let mut st = state.lock();
                    if request.method == "POST" && request.target.contains("uploads") {
                        st.next_id += 1;
                        let id = format!("upload-{}", st.next_id);
                        st.initiated_uploads.push(id.clone());
                        let body = format!(
                            "<InitiateMultipartUploadResult><UploadId>{id}</UploadId></InitiateMultipartUploadResult>"
                        );
                        return Ok(S3HttpResponse {
                            status: 200,
                            headers: Vec::new(),
                            body: Bytes::from(body),
                        });
                    }
                    if request.method == "DELETE" && request.target.contains("uploadId=") {
                        if let Some(id) = request.target.split("uploadId=").nth(1) {
                            let id = id.split('&').next().unwrap_or(id).to_string();
                            st.aborted_uploads.push(id);
                        }
                        return Ok(S3HttpResponse {
                            status: 204,
                            headers: Vec::new(),
                            body: Bytes::new(),
                        });
                    }
                    if request.method == "DELETE" {
                        st.deleted_keys.push(request.target.clone());
                        return Ok(S3HttpResponse {
                            status: 204,
                            headers: Vec::new(),
                            body: Bytes::new(),
                        });
                    }
                    Ok(S3HttpResponse {
                        status: 200,
                        headers: Vec::new(),
                        body: Bytes::new(),
                    })
                })
            }
        }

        // 1. S3 eviction failure aborts multipart upload and cleans StorageManager maps.
        {
            let s3_state = Arc::new(Mutex::new(TrackingS3State::default()));
            let s3_client = Arc::new(
                S3Client::from_config(S3ClientConfig {
                    dir: "s3a://evict-bucket/celeborn".to_string(),
                    bucket: "evict-bucket".to_string(),
                    prefix: "celeborn".to_string(),
                    endpoint: Some("http://127.0.0.1:3900".to_string()),
                    region: "us-east-1".to_string(),
                    access_key: Some("ak".to_string()),
                    secret_key: Some("sk".to_string()),
                    session_token: None,
                    path_style_access: true,
                    max_retries: 1,
                    base_delay_ms: 1,
                    max_backoff_ms: 5,
                    properties: BTreeMap::new(),
                })
                .unwrap()
                .with_http_transport(Arc::new(TrackingS3Transport {
                    state: Arc::clone(&s3_state),
                })),
            );

            let conf = CelebornConf::new();
            conf.set("celeborn.storage.availableTypes", "MEMORY,S3")
                .unwrap();
            conf.set("celeborn.storage.s3.dir", "s3a://evict-bucket/celeborn")
                .unwrap();
            conf.set(
                "celeborn.worker.storage.storagePolicy.createFilePolicy",
                "MEMORY,S3",
            )
            .unwrap();
            conf.set(
                "celeborn.worker.storage.storagePolicy.evictPolicy",
                "MEMORY,S3",
            )
            .unwrap();
            conf.set("celeborn.shuffle.chunk.size", "8").unwrap();
            conf.set(
                "celeborn.worker.directMemoryRatioForMemoryFileStorage",
                "0.2",
            )
            .unwrap();
            conf.set("celeborn.worker.monitor.disk.enabled", "false")
                .unwrap();

            let source = test_source(&conf);
            let mm = MemoryManager::with_options(
                &conf,
                MemoryManagerOptions {
                    max_direct_memory: Some(64 * 1024 * 1024),
                    direct_memory_monitor: Some(Arc::new(AtomicDirectMemoryMonitor::new())),
                    start_background_tasks: false,
                    ..Default::default()
                },
            )
            .unwrap();
            let sm = StorageManager::with_options(
                conf,
                source,
                StorageManagerOptions {
                    memory_manager: Some(Arc::clone(&mm)),
                    s3_client: Some(s3_client),
                    custom_device_and_disk_infos: Some((HashMap::new(), HashMap::new())),
                    start_background_tasks: false,
                    register_with_memory_manager: false,
                    ..Default::default()
                },
            )
            .unwrap();

            let loc = make_location(
                0,
                0,
                PartitionMode::Primary,
                StorageType::S3,
                "S3",
                StorageInfo::MEMORY_MASK | StorageInfo::S3_MASK,
            );
            let file_name = loc.file_name();
            let writer = sm
                .create_partition_data_writer_default(
                    "app-evict-s3",
                    1,
                    loc,
                    64 * 1024 * 1024,
                    PartitionSplitMode::Soft,
                    PartitionType::Reduce,
                    false,
                    test_user("t-s3", "alice"),
                )
                .unwrap();
            let mut corrupt_batch = Vec::with_capacity(16);
            corrupt_batch.extend_from_slice(&0i32.to_ne_bytes());
            corrupt_batch.extend_from_slice(&0i32.to_ne_bytes());
            corrupt_batch.extend_from_slice(&0i32.to_ne_bytes());
            corrupt_batch.extend_from_slice(&(-1i32).to_ne_bytes());
            writer.increment_pending_writes();
            writer.write(Bytes::from(corrupt_batch)).unwrap();

            let err = writer
                .evict(false)
                .expect_err("corrupt batch fails S3 eviction");
            assert_eq!(err.kind(), io::ErrorKind::InvalidData);

            let st = s3_state.lock();
            assert_eq!(st.initiated_uploads, vec!["upload-1".to_string()]);
            assert_eq!(
                st.aborted_uploads,
                vec!["upload-1".to_string()],
                "initiated S3 multipart upload must be aborted on eviction failure"
            );
            drop(st);

            assert!(sm
                .get_disk_file_info("app-evict-s3-1", &file_name)
                .is_none());
            assert!(sm.s3_writers.is_empty());
            assert_eq!(writer.current_storage_type(), Some(StorageType::Memory));

            sm.close(CelebornExitKind::ExitImmediately);
        }

        // 2. OSS eviction failure aborts multipart upload and cleans StorageManager maps.
        {
            let oss_state = Arc::new(Mutex::new(TrackingS3State::default()));
            let oss_client = Arc::new(
                S3Client::from_config(S3ClientConfig {
                    dir: "oss://evict-oss-bucket/celeborn".to_string(),
                    bucket: "evict-oss-bucket".to_string(),
                    prefix: "celeborn".to_string(),
                    endpoint: Some("http://127.0.0.1:3901".to_string()),
                    region: "us-east-1".to_string(),
                    access_key: Some("ak".to_string()),
                    secret_key: Some("sk".to_string()),
                    session_token: None,
                    path_style_access: true,
                    max_retries: 1,
                    base_delay_ms: 1,
                    max_backoff_ms: 5,
                    properties: BTreeMap::new(),
                })
                .unwrap()
                .with_http_transport(Arc::new(TrackingS3Transport {
                    state: Arc::clone(&oss_state),
                })),
            );

            let conf = CelebornConf::new();
            conf.set("celeborn.storage.availableTypes", "MEMORY,OSS")
                .unwrap();
            conf.set(
                "celeborn.storage.oss.dir",
                "oss://evict-oss-bucket/celeborn",
            )
            .unwrap();
            conf.set(
                "celeborn.worker.storage.storagePolicy.createFilePolicy",
                "MEMORY,OSS",
            )
            .unwrap();
            conf.set(
                "celeborn.worker.storage.storagePolicy.evictPolicy",
                "MEMORY,OSS",
            )
            .unwrap();
            conf.set("celeborn.shuffle.chunk.size", "8").unwrap();
            conf.set(
                "celeborn.worker.directMemoryRatioForMemoryFileStorage",
                "0.2",
            )
            .unwrap();
            conf.set("celeborn.worker.monitor.disk.enabled", "false")
                .unwrap();

            let source = test_source(&conf);
            let mm = MemoryManager::with_options(
                &conf,
                MemoryManagerOptions {
                    max_direct_memory: Some(64 * 1024 * 1024),
                    direct_memory_monitor: Some(Arc::new(AtomicDirectMemoryMonitor::new())),
                    start_background_tasks: false,
                    ..Default::default()
                },
            )
            .unwrap();
            let sm = StorageManager::with_options(
                conf,
                source,
                StorageManagerOptions {
                    memory_manager: Some(Arc::clone(&mm)),
                    oss_client: Some(oss_client),
                    custom_device_and_disk_infos: Some((HashMap::new(), HashMap::new())),
                    start_background_tasks: false,
                    register_with_memory_manager: false,
                    ..Default::default()
                },
            )
            .unwrap();

            let loc = make_location(
                0,
                0,
                PartitionMode::Primary,
                StorageType::Oss,
                "OSS",
                StorageInfo::MEMORY_MASK | StorageInfo::OSS_MASK,
            );
            let file_name = loc.file_name();
            let writer = sm
                .create_partition_data_writer_default(
                    "app-evict-oss",
                    1,
                    loc,
                    64 * 1024 * 1024,
                    PartitionSplitMode::Soft,
                    PartitionType::Reduce,
                    false,
                    test_user("t-oss", "alice"),
                )
                .unwrap();
            let mut corrupt_batch = Vec::with_capacity(16);
            corrupt_batch.extend_from_slice(&0i32.to_ne_bytes());
            corrupt_batch.extend_from_slice(&0i32.to_ne_bytes());
            corrupt_batch.extend_from_slice(&0i32.to_ne_bytes());
            corrupt_batch.extend_from_slice(&(-1i32).to_ne_bytes());
            writer.increment_pending_writes();
            writer.write(Bytes::from(corrupt_batch)).unwrap();

            let err = writer
                .evict(false)
                .expect_err("corrupt batch fails OSS eviction");
            assert_eq!(err.kind(), io::ErrorKind::InvalidData);

            let st = oss_state.lock();
            assert_eq!(st.initiated_uploads, vec!["upload-1".to_string()]);
            assert_eq!(
                st.aborted_uploads,
                vec!["upload-1".to_string()],
                "initiated OSS multipart upload must be aborted on eviction failure"
            );
            drop(st);

            assert!(sm
                .get_disk_file_info("app-evict-oss-1", &file_name)
                .is_none());
            assert!(sm.oss_writers.is_empty());
            assert_eq!(writer.current_storage_type(), Some(StorageType::Memory));

            sm.close(CelebornExitKind::ExitImmediately);
        }

        // 3. HDFS eviction failure deletes created DFS file and cleans StorageManager maps.
        {
            struct MockHdfsSink;
            impl DfsFlushSink for MockHdfsSink {
                fn write_bytes(&self, data: Bytes) -> BoxFuture<'_, RemoteStorageResult<usize>> {
                    let len = data.len();
                    Box::pin(async move { Ok(len) })
                }
            }

            #[derive(Default)]
            struct TrackingHdfsFs {
                created: Mutex<Vec<String>>,
                deleted: Mutex<Vec<String>>,
            }

            impl DfsFileSystem for TrackingHdfsFs {
                fn storage_type(&self) -> StorageType {
                    StorageType::Hdfs
                }

                fn create_empty<'a>(
                    &'a self,
                    path: &'a str,
                    _overwrite: bool,
                    _replication: Option<u32>,
                ) -> BoxFuture<'a, RemoteStorageResult<()>> {
                    Box::pin(async move {
                        self.created.lock().push(path.to_string());
                        Ok(())
                    })
                }

                fn create_writer<'a>(
                    &'a self,
                    path: &'a str,
                    _overwrite: bool,
                    _replication: Option<u32>,
                ) -> BoxFuture<'a, RemoteStorageResult<DfsWriterHandle>> {
                    Box::pin(async move {
                        self.created.lock().push(path.to_string());
                        Ok(DfsWriterHandle::Custom(Arc::new(MockHdfsSink)))
                    })
                }

                fn close_writer<'a>(
                    &'a self,
                    _handle: DfsWriterHandle,
                ) -> BoxFuture<'a, RemoteStorageResult<()>> {
                    Box::pin(async { Ok(()) })
                }

                fn write_file<'a>(
                    &'a self,
                    path: &'a str,
                    _data: Bytes,
                    _overwrite: bool,
                    _replication: Option<u32>,
                ) -> BoxFuture<'a, RemoteStorageResult<()>> {
                    Box::pin(async move {
                        self.created.lock().push(path.to_string());
                        Ok(())
                    })
                }

                fn append_bytes<'a>(
                    &'a self,
                    _path: &'a str,
                    _data: Bytes,
                ) -> BoxFuture<'a, RemoteStorageResult<()>> {
                    Box::pin(async { Ok(()) })
                }

                fn exists<'a>(
                    &'a self,
                    _path: &'a str,
                ) -> BoxFuture<'a, RemoteStorageResult<bool>> {
                    Box::pin(async { Ok(false) })
                }

                fn delete<'a>(
                    &'a self,
                    path: &'a str,
                    _recursive: bool,
                ) -> BoxFuture<'a, RemoteStorageResult<bool>> {
                    Box::pin(async move {
                        self.deleted.lock().push(path.to_string());
                        Ok(true)
                    })
                }
            }

            let hdfs_fs = Arc::new(TrackingHdfsFs::default());
            let conf = CelebornConf::new();
            conf.set("celeborn.storage.availableTypes", "MEMORY,HDFS")
                .unwrap();
            conf.set("celeborn.storage.hdfs.dir", "hdfs://nn:9000/celeborn")
                .unwrap();
            conf.set(
                "celeborn.worker.storage.storagePolicy.createFilePolicy",
                "MEMORY,HDFS",
            )
            .unwrap();
            conf.set(
                "celeborn.worker.storage.storagePolicy.evictPolicy",
                "MEMORY,HDFS",
            )
            .unwrap();
            conf.set("celeborn.shuffle.chunk.size", "8").unwrap();
            conf.set(
                "celeborn.worker.directMemoryRatioForMemoryFileStorage",
                "0.2",
            )
            .unwrap();
            conf.set("celeborn.worker.monitor.disk.enabled", "false")
                .unwrap();

            let mut dfs_map: HashMap<StorageType, Arc<dyn DfsFileSystem>> = HashMap::new();
            dfs_map.insert(
                StorageType::Hdfs,
                Arc::clone(&hdfs_fs) as Arc<dyn DfsFileSystem>,
            );

            let source = test_source(&conf);
            let mm = MemoryManager::with_options(
                &conf,
                MemoryManagerOptions {
                    max_direct_memory: Some(64 * 1024 * 1024),
                    direct_memory_monitor: Some(Arc::new(AtomicDirectMemoryMonitor::new())),
                    start_background_tasks: false,
                    ..Default::default()
                },
            )
            .unwrap();
            let sm = StorageManager::with_options(
                conf,
                source,
                StorageManagerOptions {
                    memory_manager: Some(Arc::clone(&mm)),
                    dfs_filesystems: dfs_map,
                    custom_device_and_disk_infos: Some((HashMap::new(), HashMap::new())),
                    start_background_tasks: false,
                    register_with_memory_manager: false,
                    ..Default::default()
                },
            )
            .unwrap();

            let loc = make_location(
                0,
                0,
                PartitionMode::Primary,
                StorageType::Hdfs,
                "HDFS",
                StorageInfo::MEMORY_MASK | StorageInfo::HDFS_MASK,
            );
            let file_name = loc.file_name();
            let writer = sm
                .create_partition_data_writer_default(
                    "app-evict-hdfs",
                    1,
                    loc,
                    64 * 1024 * 1024,
                    PartitionSplitMode::Soft,
                    PartitionType::Reduce,
                    false,
                    test_user("t-hdfs", "alice"),
                )
                .unwrap();
            let mut corrupt_batch = Vec::with_capacity(16);
            corrupt_batch.extend_from_slice(&0i32.to_ne_bytes());
            corrupt_batch.extend_from_slice(&0i32.to_ne_bytes());
            corrupt_batch.extend_from_slice(&0i32.to_ne_bytes());
            corrupt_batch.extend_from_slice(&(-1i32).to_ne_bytes());
            writer.increment_pending_writes();
            writer.write(Bytes::from(corrupt_batch)).unwrap();

            let err = writer
                .evict(false)
                .expect_err("corrupt batch fails HDFS eviction");
            assert_eq!(err.kind(), io::ErrorKind::InvalidData);

            assert_eq!(hdfs_fs.created.lock().len(), 1);
            let created_path = hdfs_fs.created.lock()[0].clone();
            assert!(
                hdfs_fs.deleted.lock().contains(&created_path),
                "newly created HDFS file must be deleted on eviction failure"
            );
            assert!(sm
                .get_disk_file_info("app-evict-hdfs-1", &file_name)
                .is_none());
            assert!(sm.hdfs_writers.is_empty());
            assert_eq!(writer.current_storage_type(), Some(StorageType::Memory));

            sm.close(CelebornExitKind::ExitImmediately);
        }
    }

    #[test]
    fn create_disk_file_returns_error_when_remote_tier_flusher_unconfigured_without_local_fallthrough(
    ) {
        let tmp = TempDir::new().unwrap();
        let conf = build_local_conf(tmp.path());
        let source = test_source(&conf);
        let sm = StorageManager::with_options(
            conf,
            source,
            StorageManagerOptions {
                start_background_tasks: false,
                register_with_memory_manager: false,
                ..Default::default()
            },
        )
        .unwrap();

        assert!(sm.hdfs_flusher.is_none());
        assert!(sm.s3_flusher.is_none());
        assert!(sm.oss_flusher.is_none());
        assert!(!sm.healthy_local_working_dirs().is_empty());

        let user = test_user("t-remote-err", "alice");
        let cases = [
            (StorageType::Hdfs, StorageInfo::HDFS_MASK, "HDFS", "hdfs"),
            (StorageType::S3, StorageInfo::S3_MASK, "S3", "s3"),
            (StorageType::Oss, StorageInfo::OSS_MASK, "OSS", "oss"),
        ];

        for (idx, (storage_type, tier_mask, mount_point, label)) in cases.iter().enumerate() {
            let loc = make_location(
                idx as i32,
                0,
                PartitionMode::Primary,
                *storage_type,
                mount_point,
                StorageInfo::LOCAL_DISK_MASK | *tier_mask,
            );
            let file_name = loc.file_name();
            let app_id = format!("app-unconfigured-{label}");

            let err = TierStorageManager::create_disk_file(
                sm.as_ref(),
                &loc,
                &app_id,
                1,
                &file_name,
                &user,
                PartitionType::Reduce,
                false,
                None,
            )
            .expect_err(
                "unconfigured remote tier must error instead of falling through to local disk",
            );
            assert!(
                err.to_string().contains(mount_point),
                "expected error mentioning {mount_point}, got: {err}"
            );
            assert!(
                sm.get_disk_file_info(&format!("{app_id}-1"), &file_name)
                    .is_none(),
                "no DiskFileInfo should be registered for unconfigured {mount_point} tier"
            );
            for dir in sm.healthy_local_working_dirs() {
                let candidate = dir.join(&app_id).join("1").join(&file_name);
                assert!(
                    !candidate.exists(),
                    "local fallback file {} must not be created for unconfigured {mount_point}",
                    candidate.display()
                );
            }

            // Also verify override_storage_type matching an unconfigured remote tier does not fall through.
            let local_loc = make_location(
                (idx + 10) as i32,
                0,
                PartitionMode::Primary,
                StorageType::Hdd,
                "",
                StorageInfo::ALL_TYPES_AVAILABLE_MASK,
            );
            let override_file = local_loc.file_name();
            let override_app = format!("app-override-{label}");
            let err = TierStorageManager::create_disk_file(
                sm.as_ref(),
                &local_loc,
                &override_app,
                2,
                &override_file,
                &user,
                PartitionType::Reduce,
                false,
                Some(*storage_type),
            )
            .expect_err(
                "override to unconfigured remote tier must error without local fallthrough",
            );
            assert!(
                err.to_string().contains(mount_point),
                "expected error mentioning {mount_point}, got: {err}"
            );
            assert!(sm
                .get_disk_file_info(&format!("{override_app}-2"), &override_file)
                .is_none());
            for dir in sm.healthy_local_working_dirs() {
                let candidate = dir.join(&override_app).join("2").join(&override_file);
                assert!(
                    !candidate.exists(),
                    "local fallback file {} must not be created for override {mount_point}",
                    candidate.display()
                );
            }
        }

        // Sanity check: local disk allocation still succeeds when local tier is selected.
        let local_ok = make_location(
            99,
            0,
            PartitionMode::Primary,
            StorageType::Hdd,
            "",
            StorageInfo::ALL_TYPES_AVAILABLE_MASK,
        );
        let created = TierStorageManager::create_disk_file(
            sm.as_ref(),
            &local_ok,
            "app-local-ok",
            1,
            &local_ok.file_name(),
            &user,
            PartitionType::Reduce,
            false,
            None,
        )
        .expect("local disk allocation should succeed");
        assert!(created.is_local_flusher);
        assert!(created.disk_file_info.is_local_disk());

        sm.close(CelebornExitKind::ExitImmediately);
    }
}
