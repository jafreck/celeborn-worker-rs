//! Worker and user-level congestion control.
//!
//! Mirrors Apache Celeborn 0.7.0 `org.apache.celeborn.service.deploy.worker.congestcontrol`:
//! - [`TimeSlidingNode`] and [`TimeSlidingHub`]: 1-second bucketed sliding time window with
//!   incremental sum maintenance and out-of-order timestamp handling (`TimeSlidingHub.java`).
//! - [`BufferStatusNode`] and [`BufferStatusHub`]: byte-volume specialization computing
//!   `avg_bytes_per_sec` over the active window (`BufferStatusHub.java`).
//! - [`UserBufferInfo`]: per-user last-active timestamp and [`BufferStatusHub`]
//!   (`UserBufferInfo.java`).
//! - [`UserCongestionControlContext`]: per-user produce byte tracking, dynamic
//!   [`UserTrafficQuota`], congestion hysteresis flag, and `UserProduceSpeed` gauge registration
//!   (`UserCongestionControlContext.java`).
//! - [`CongestionController`]: worker-wide and per-user congestion tracking, periodic watermark
//!   checking & memory trimming, inactive-user expiration, dynamic [`ConfigService`] quota hot
//!   reload, and status helpers for `PUSH_DATA_SUCCESS_PRIMARY_CONGESTED`,
//!   `PUSH_DATA_SUCCESS_REPLICA_CONGESTED`, and `HeartbeatFromWorker.high_workload`
//!   (`CongestionController.java`).

use std::collections::VecDeque;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use celeborn_common::conf::CelebornConf;
use celeborn_common::dynamic_config::ConfigService;
use celeborn_common::{CelebornError, Result};
use celeborn_metrics::sources::WorkerSource;
use celeborn_metrics::{AbstractSource, Labels};
use celeborn_proto::domain::{StatusCode, UserIdentifier, UserTrafficQuota, WorkerTrafficQuota};
use dashmap::DashMap;
use parking_lot::{Condvar, Mutex, RwLock};
use tracing::{debug, info};

/// Bucket width in milliseconds (1 second), matching `TimeSlidingHub.intervalPerBucketInMills`.
pub const INTERVAL_PER_BUCKET_IN_MILLIS: i64 = 1_000;

// ---------------------------------------------------------------------------
// Clock & MemoryUsageProvider Abstractions
// ---------------------------------------------------------------------------

/// Millisecond wall-clock source used by [`TimeSlidingHub`], [`UserCongestionControlContext`],
/// and [`CongestionController`].
///
/// Mirrors `@VisibleForTesting protected long currentTimeMillis()` in `TimeSlidingHub.java`
/// and `System.currentTimeMillis()` calls in `CongestionController.java`.
pub trait Clock: Send + Sync + fmt::Debug {
    /// Returns the current timestamp in milliseconds since the Unix epoch.
    fn current_time_millis(&self) -> i64;
}

/// Default wall-clock implementation backed by [`SystemTime::now`].
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl SystemClock {
    /// Creates a shared [`SystemClock`] instance.
    pub fn shared() -> Arc<dyn Clock> {
        Arc::new(Self)
    }
}

impl Clock for SystemClock {
    fn current_time_millis(&self) -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis().min(i64::MAX as u128) as i64)
            .unwrap_or(0)
    }
}

/// Abstraction over `MemoryManager` used by [`CongestionController`] to query pending
/// memory usage and trigger memory trimming when over the high watermark.
///
/// Mirrors `MemoryManager.instance().getMemoryUsage()` and
/// `MemoryManager.instance().trimAllListeners()`.
pub trait MemoryUsageProvider: Send + Sync {
    /// Returns total pending memory usage in bytes.
    fn get_memory_usage(&self) -> i64;

    /// Triggers trimming across all registered memory pressure listeners.
    fn trim_all_listeners(&self);
}

/// No-op [`MemoryUsageProvider`] that always reports `0` pending bytes and performs no trimming.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopMemoryUsageProvider;

impl NoopMemoryUsageProvider {
    /// Creates a shared [`NoopMemoryUsageProvider`].
    pub fn shared() -> Arc<dyn MemoryUsageProvider> {
        Arc::new(Self)
    }
}

impl MemoryUsageProvider for NoopMemoryUsageProvider {
    fn get_memory_usage(&self) -> i64 {
        0
    }

    fn trim_all_listeners(&self) {}
}

// ---------------------------------------------------------------------------
// TimeSlidingNode & TimeSlidingHub
// ---------------------------------------------------------------------------

/// Accumulatable bucket value stored inside a [`TimeSlidingHub`].
///
/// Mirrors `TimeSlidingHub.TimeSlidingNode`.
pub trait TimeSlidingNode: Clone + Send + Sync + 'static {
    /// Returns an identity/empty node (equivalent to `TimeSlidingHub.newEmptyNode()`).
    fn empty() -> Self;

    /// Merges `other` into `self` (`combineNode`).
    fn combine_node(&mut self, other: &Self);

    /// Subtracts `other` from `self` (`separateNode`).
    fn separate_node(&mut self, other: &Self);
}

#[derive(Debug)]
struct BucketEntry<N> {
    timestamp_ms: i64,
    node: N,
}

#[derive(Debug)]
struct TimeSlidingHubInner<N> {
    deque: VecDeque<BucketEntry<N>>,
    sum_node: N,
    count: usize,
}

/// Thread-safe sliding time window grouping [`TimeSlidingNode`] entries into exact 1-second
/// buckets while maintaining a running aggregate sum.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.congestcontrol.TimeSlidingHub`.
pub struct TimeSlidingHub<N: TimeSlidingNode> {
    time_windows_in_millis: i64,
    max_queue_size: usize,
    clock: Arc<dyn Clock>,
    inner: Mutex<TimeSlidingHubInner<N>>,
}

impl<N: TimeSlidingNode + fmt::Debug> fmt::Debug for TimeSlidingHub<N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let inner = self.inner.lock();
        f.debug_struct("TimeSlidingHub")
            .field("time_windows_in_millis", &self.time_windows_in_millis)
            .field("max_queue_size", &self.max_queue_size)
            .field("count", &inner.count)
            .field("sum_node", &inner.sum_node)
            .finish()
    }
}

impl<N: TimeSlidingNode> TimeSlidingHub<N> {
    /// Creates a new [`TimeSlidingHub`] covering `time_windows_in_secs` 1-second buckets
    /// using [`SystemClock`].
    pub fn new(time_windows_in_secs: usize) -> Self {
        Self::with_clock(time_windows_in_secs, SystemClock::shared())
    }

    /// Creates a new [`TimeSlidingHub`] with an explicit [`Clock`].
    pub fn with_clock(time_windows_in_secs: usize, clock: Arc<dyn Clock>) -> Self {
        let max_queue_size = time_windows_in_secs.max(1);
        let time_windows_in_millis =
            (max_queue_size as i64).saturating_mul(INTERVAL_PER_BUCKET_IN_MILLIS);
        Self {
            time_windows_in_millis,
            max_queue_size,
            clock,
            inner: Mutex::new(TimeSlidingHubInner {
                deque: VecDeque::with_capacity(max_queue_size.min(64)),
                sum_node: N::empty(),
                count: 0,
            }),
        }
    }

    /// Returns the bucket interval in milliseconds (`1000`).
    #[inline]
    pub const fn interval_per_bucket_in_millis(&self) -> i64 {
        INTERVAL_PER_BUCKET_IN_MILLIS
    }

    /// Returns the configured sliding window duration in milliseconds.
    #[inline]
    pub const fn time_windows_in_millis(&self) -> i64 {
        self.time_windows_in_millis
    }

    /// Returns the maximum number of 1-second buckets retained by this hub.
    #[inline]
    pub const fn max_queue_size(&self) -> usize {
        self.max_queue_size
    }

    /// Returns the current clock timestamp in milliseconds.
    #[inline]
    pub fn current_time_millis(&self) -> i64 {
        self.clock.current_time_millis()
    }

    /// Evicts expired buckets relative to `self.current_time_millis()` and returns the
    /// current `(sum_node, bucket_count)` snapshot.
    pub fn sum(&self) -> (N, usize) {
        let now = self.clock.current_time_millis();
        let mut inner = self.inner.lock();
        self.remove_expired_nodes_locked(&mut inner, now);
        (inner.sum_node.clone(), inner.count)
    }

    /// Adds `new_node` at `self.current_time_millis()`.
    pub fn add(&self, new_node: N) {
        let now = self.clock.current_time_millis();
        self.add_at(now, new_node);
    }

    /// Adds `new_node` with explicit timestamp `current_timestamp` (milliseconds).
    ///
    /// Preserves exact `TimeSlidingHub.add(long, N)` semantics, including:
    /// - Resetting the deque when the gap spans at least `max_queue_size` buckets.
    /// - Inserting empty intermediate buckets for multi-second gaps inside the window.
    /// - Folding out-of-order timestamps (`time_diff < 0`) into the matching historical
    ///   bucket when within the active window, or ignoring them when older.
    pub fn add_at(&self, current_timestamp: i64, new_node: N) {
        let mut inner = self.inner.lock();

        if inner.count == 0 {
            inner.sum_node = new_node.clone();
            inner.deque.push_back(BucketEntry {
                timestamp_ms: current_timestamp,
                node: new_node,
            });
            inner.count = 1;
            return;
        }

        let Some(last_ts) = inner.deque.back().map(|entry| entry.timestamp_ms) else {
            inner.sum_node = new_node.clone();
            inner.deque.push_back(BucketEntry {
                timestamp_ms: current_timestamp,
                node: new_node,
            });
            inner.count = 1;
            return;
        };

        let time_diff = current_timestamp.saturating_sub(last_ts);

        if time_diff >= INTERVAL_PER_BUCKET_IN_MILLIS {
            let nodes_to_add_i64 = time_diff / INTERVAL_PER_BUCKET_IN_MILLIS;
            if nodes_to_add_i64 >= self.max_queue_size as i64 {
                // Gap exceeds the entire sliding window: reset and start a fresh window.
                inner.deque.clear();
                inner.sum_node = new_node.clone();
                inner.deque.push_back(BucketEntry {
                    timestamp_ms: current_timestamp,
                    node: new_node,
                });
                inner.count = 1;
                return;
            }

            let nodes_to_add = nodes_to_add_i64 as usize;
            let mut cursor_ts = last_ts;
            for _ in 1..nodes_to_add {
                cursor_ts = cursor_ts.saturating_add(INTERVAL_PER_BUCKET_IN_MILLIS);
                inner.deque.push_back(BucketEntry {
                    timestamp_ms: cursor_ts,
                    node: N::empty(),
                });
            }

            cursor_ts = cursor_ts.saturating_add(INTERVAL_PER_BUCKET_IN_MILLIS);
            inner.sum_node.combine_node(&new_node);
            inner.deque.push_back(BucketEntry {
                timestamp_ms: cursor_ts,
                node: new_node,
            });
            inner.count += nodes_to_add;

            let now = self.clock.current_time_millis();
            self.remove_expired_nodes_locked(&mut inner, now);
            return;
        }

        if time_diff < 0 {
            let lag = last_ts.saturating_sub(current_timestamp);
            let max_lag = INTERVAL_PER_BUCKET_IN_MILLIS
                .saturating_mul((inner.count.saturating_sub(1)) as i64);
            if lag < max_lag {
                for entry in inner.deque.iter_mut().rev() {
                    if current_timestamp >= entry.timestamp_ms {
                        entry.node.combine_node(&new_node);
                        inner.sum_node.combine_node(&new_node);
                        return;
                    }
                }
            }
            // Out of the time window: ignore this value.
            return;
        }

        // Belongs to the latest bucket (0 <= time_diff < INTERVAL_PER_BUCKET_IN_MILLIS).
        if let Some(last_entry) = inner.deque.back_mut() {
            last_entry.node.combine_node(&new_node);
            inner.sum_node.combine_node(&new_node);
        }
    }

    /// Clears all buckets and resets the running sum to empty.
    pub fn clear(&self) {
        let mut inner = self.inner.lock();
        inner.deque.clear();
        inner.sum_node = N::empty();
        inner.count = 0;
    }

    fn remove_expired_nodes_locked(&self, inner: &mut TimeSlidingHubInner<N>, current_time: i64) {
        while let Some(front) = inner.deque.front() {
            if current_time.saturating_sub(front.timestamp_ms) >= self.time_windows_in_millis {
                if let Some(removed) = inner.deque.pop_front() {
                    inner.sum_node.separate_node(&removed.node);
                    inner.count = inner.count.saturating_sub(1);
                }
            } else {
                break;
            }
        }
    }
}

// ---------------------------------------------------------------------------
// BufferStatusNode & BufferStatusHub
// ---------------------------------------------------------------------------

/// Byte-volume node tracked by [`BufferStatusHub`].
///
/// Mirrors `BufferStatusHub.BufferStatusNode`.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct BufferStatusNode {
    num_bytes: i64,
}

impl BufferStatusNode {
    /// Creates a node initialized with `num_bytes`.
    #[inline]
    pub const fn new(num_bytes: i64) -> Self {
        Self { num_bytes }
    }

    /// Returns the accumulated byte count in this node.
    #[inline]
    pub const fn num_bytes(&self) -> i64 {
        self.num_bytes
    }
}

impl TimeSlidingNode for BufferStatusNode {
    #[inline]
    fn empty() -> Self {
        Self { num_bytes: 0 }
    }

    #[inline]
    fn combine_node(&mut self, other: &Self) {
        if other.num_bytes != 0 {
            self.num_bytes = self.num_bytes.saturating_add(other.num_bytes);
        }
    }

    #[inline]
    fn separate_node(&mut self, other: &Self) {
        if other.num_bytes != 0 {
            self.num_bytes = self.num_bytes.saturating_sub(other.num_bytes);
        }
    }
}

impl fmt::Display for BufferStatusNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "BufferStatusNode: {{bytes: {}}}", self.num_bytes)
    }
}

/// Sliding-window byte-rate tracker calculating average throughput in bytes/second.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.congestcontrol.BufferStatusHub`.
#[derive(Debug)]
pub struct BufferStatusHub {
    hub: TimeSlidingHub<BufferStatusNode>,
}

impl BufferStatusHub {
    /// Creates a new [`BufferStatusHub`] with a sliding window of `time_windows_in_secs` seconds.
    pub fn new(time_windows_in_secs: usize) -> Self {
        Self {
            hub: TimeSlidingHub::new(time_windows_in_secs),
        }
    }

    /// Creates a new [`BufferStatusHub`] with an explicit [`Clock`].
    pub fn with_clock(time_windows_in_secs: usize, clock: Arc<dyn Clock>) -> Self {
        Self {
            hub: TimeSlidingHub::with_clock(time_windows_in_secs, clock),
        }
    }

    /// Adds `node` at the hub's current clock time.
    #[inline]
    pub fn add(&self, node: BufferStatusNode) {
        self.hub.add(node);
    }

    /// Adds `node` at the explicit `timestamp_ms`.
    #[inline]
    pub fn add_at(&self, timestamp_ms: i64, node: BufferStatusNode) {
        self.hub.add_at(timestamp_ms, node);
    }

    /// Returns the current `(sum_node, bucket_count)` snapshot after evicting expired buckets.
    #[inline]
    pub fn sum(&self) -> (BufferStatusNode, usize) {
        self.hub.sum()
    }

    /// Clears all buffered buckets and resets the running total.
    #[inline]
    pub fn clear(&self) {
        self.hub.clear();
    }

    /// Computes average bytes per second over the active sliding window buckets.
    ///
    /// Returns `0` when no positive bytes are present in the active window.
    pub fn avg_bytes_per_sec(&self) -> i64 {
        let (sum_node, bucket_count) = self.hub.sum();
        let current_num_bytes = sum_node.num_bytes();
        if current_num_bytes > 0 && bucket_count > 0 {
            let numerator = i128::from(current_num_bytes) * 1_000;
            let denominator =
                (bucket_count as i128) * i128::from(self.hub.interval_per_bucket_in_millis());
            (numerator / denominator).min(i128::from(i64::MAX)) as i64
        } else {
            0
        }
    }
}

// ---------------------------------------------------------------------------
// UserBufferInfo
// ---------------------------------------------------------------------------

/// Tracks a user's last activity timestamp and per-user [`BufferStatusHub`].
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.congestcontrol.UserBufferInfo`.
#[derive(Debug)]
pub struct UserBufferInfo {
    timestamp_ms: AtomicI64,
    update_lock: Mutex<()>,
    buffer_status_hub: Arc<BufferStatusHub>,
}

impl UserBufferInfo {
    /// Creates a new [`UserBufferInfo`] initialized at `timestamp_ms`.
    pub fn new(timestamp_ms: i64, buffer_status_hub: Arc<BufferStatusHub>) -> Self {
        Self {
            timestamp_ms: AtomicI64::new(timestamp_ms),
            update_lock: Mutex::new(()),
            buffer_status_hub,
        }
    }

    /// Updates the user's last-active timestamp and appends `node` to the user's hub.
    pub fn update_info(&self, timestamp_ms: i64, node: BufferStatusNode) {
        let _guard = self.update_lock.lock();
        self.timestamp_ms.store(timestamp_ms, Ordering::Release);
        self.buffer_status_hub.add_at(timestamp_ms, node);
    }

    /// Returns the last-active timestamp in milliseconds.
    #[inline]
    pub fn timestamp(&self) -> i64 {
        self.timestamp_ms.load(Ordering::Acquire)
    }

    /// Returns the per-user [`BufferStatusHub`].
    #[inline]
    pub fn buffer_status_hub(&self) -> &Arc<BufferStatusHub> {
        &self.buffer_status_hub
    }
}

// ---------------------------------------------------------------------------
// UserCongestionControlContext
// ---------------------------------------------------------------------------

/// Converts a [`UserIdentifier`] into sorted metric [`Labels`] (`{"tenantId", "name"}`).
fn user_identifier_labels(user_identifier: &UserIdentifier) -> Labels {
    user_identifier.to_map().into_iter().collect()
}

/// Per-user congestion control context held by partition data writers and consulted on push paths.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.congestcontrol.UserCongestionControlContext`.
pub struct UserCongestionControlContext {
    congestion_control_flag: AtomicBool,
    user_buffer_info: Arc<UserBufferInfo>,
    worker_buffer_status_hub: Arc<BufferStatusHub>,
    user_identifier: UserIdentifier,
    user_traffic_quota: RwLock<UserTrafficQuota>,
    clock: Arc<dyn Clock>,
}

impl fmt::Debug for UserCongestionControlContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UserCongestionControlContext")
            .field("user_identifier", &self.user_identifier)
            .field(
                "congestion_control_flag",
                &self.congestion_control_flag.load(Ordering::Relaxed),
            )
            .field("user_traffic_quota", &*self.user_traffic_quota.read())
            .finish()
    }
}

impl UserCongestionControlContext {
    /// Creates a new [`UserCongestionControlContext`] using [`SystemClock`] and registers
    /// the labeled `UserProduceSpeed` gauge on `worker_source`.
    pub fn new(
        user_traffic_quota: UserTrafficQuota,
        worker_buffer_status_hub: Arc<BufferStatusHub>,
        user_buffer_info: Arc<UserBufferInfo>,
        worker_source: &AbstractSource,
        user_identifier: UserIdentifier,
    ) -> Self {
        Self::with_clock(
            user_traffic_quota,
            worker_buffer_status_hub,
            user_buffer_info,
            worker_source,
            user_identifier,
            SystemClock::shared(),
        )
    }

    /// Creates a new [`UserCongestionControlContext`] with an explicit [`Clock`].
    pub fn with_clock(
        user_traffic_quota: UserTrafficQuota,
        worker_buffer_status_hub: Arc<BufferStatusHub>,
        user_buffer_info: Arc<UserBufferInfo>,
        worker_source: &AbstractSource,
        user_identifier: UserIdentifier,
        clock: Arc<dyn Clock>,
    ) -> Self {
        let gauge_hub = Arc::clone(user_buffer_info.buffer_status_hub());
        let labels = user_identifier_labels(&user_identifier);
        worker_source.add_gauge_with_labels(WorkerSource::USER_PRODUCE_SPEED, labels, move || {
            gauge_hub.avg_bytes_per_sec()
        });

        Self {
            congestion_control_flag: AtomicBool::new(false),
            user_buffer_info,
            worker_buffer_status_hub,
            user_identifier,
            user_traffic_quota: RwLock::new(user_traffic_quota),
            clock,
        }
    }

    /// Marks this user as under per-user produce-speed congestion control.
    #[inline]
    pub fn on_congestion_control(&self) {
        self.congestion_control_flag.store(true, Ordering::Release);
    }

    /// Clears this user's per-user produce-speed congestion control flag.
    #[inline]
    pub fn off_congestion_control(&self) {
        self.congestion_control_flag.store(false, Ordering::Release);
    }

    /// Returns whether this user is currently flagged under per-user congestion control.
    #[inline]
    pub fn in_congestion_control(&self) -> bool {
        self.congestion_control_flag.load(Ordering::Acquire)
    }

    /// Records `num_bytes` produced by this user at the context's current clock time,
    /// updating both the per-user hub and the worker-global produced hub.
    pub fn update_produce_bytes(&self, num_bytes: i64) {
        let time_now = self.clock.current_time_millis();
        self.update_produce_bytes_at(time_now, num_bytes);
    }

    /// Records `num_bytes` produced by this user at `timestamp_ms`.
    pub fn update_produce_bytes_at(&self, timestamp_ms: i64, num_bytes: i64) {
        let node = BufferStatusNode::new(num_bytes);
        self.user_buffer_info.update_info(timestamp_ms, node);
        self.worker_buffer_status_hub.add_at(timestamp_ms, node);
    }

    /// Returns the per-user [`UserBufferInfo`].
    #[inline]
    pub fn user_buffer_info(&self) -> &Arc<UserBufferInfo> {
        &self.user_buffer_info
    }

    /// Returns the [`UserIdentifier`] associated with this context.
    #[inline]
    pub fn user_identifier(&self) -> &UserIdentifier {
        &self.user_identifier
    }

    /// Returns a snapshot of this user's active [`UserTrafficQuota`].
    #[inline]
    pub fn user_traffic_quota(&self) -> UserTrafficQuota {
        *self.user_traffic_quota.read()
    }

    /// Replaces this user's [`UserTrafficQuota`] (invoked on dynamic config updates).
    #[inline]
    pub fn update_user_traffic_quota(&self, user_traffic_quota: UserTrafficQuota) {
        *self.user_traffic_quota.write() = user_traffic_quota;
    }
}

// ---------------------------------------------------------------------------
// Background Periodic Worker Helper
// ---------------------------------------------------------------------------

struct PeriodicWorker {
    stop_signal: Arc<(Mutex<bool>, Condvar)>,
    thread: Option<JoinHandle<()>>,
}

impl PeriodicWorker {
    fn spawn<F>(name: &str, interval: Duration, task: F) -> Result<Self>
    where
        F: Fn() -> bool + Send + 'static,
    {
        let stop_signal = Arc::new((Mutex::new(false), Condvar::new()));
        let worker_signal = Arc::clone(&stop_signal);

        let handle = thread::Builder::new()
            .name(name.to_string())
            .spawn(move || {
                let (lock, cvar) = &*worker_signal;
                loop {
                    {
                        let stopped = lock.lock();
                        if *stopped {
                            break;
                        }
                    }

                    // Initial delay is 0ms (matches ScheduledExecutorService.scheduleWithFixedDelay(..., 0, delay)).
                    if !task() {
                        break;
                    }

                    let mut stopped = lock.lock();
                    if *stopped {
                        break;
                    }
                    cvar.wait_for(&mut stopped, interval);
                    if *stopped {
                        break;
                    }
                }
            })
            .map_err(CelebornError::Io)?;

        Ok(Self {
            stop_signal,
            thread: Some(handle),
        })
    }

    fn stop(&mut self) {
        {
            let (lock, cvar) = &*self.stop_signal;
            let mut stopped = lock.lock();
            *stopped = true;
            cvar.notify_all();
        }
        if let Some(handle) = self.thread.take() {
            if handle.thread().id() != thread::current().id() {
                let _ = handle.join();
            }
        }
    }
}

// ---------------------------------------------------------------------------
// CongestionController
// ---------------------------------------------------------------------------

static GLOBAL_INSTANCE: Mutex<Option<Arc<CongestionController>>> = Mutex::new(None);

#[cfg(test)]
pub(crate) static GLOBAL_SINGLETON_TEST_LOCK: Mutex<()> = Mutex::new(());

/// Worker-wide and per-user congestion controller.
///
/// Tracks pending worker memory usage, global produce/consume throughput, and per-user produce
/// throughput over a sliding time window, refreshes watermarks dynamically via [`ConfigService`],
/// and exposes congestion decisions for push status codes and heartbeat `highWorkload`.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.congestcontrol.CongestionController`.
pub struct CongestionController {
    worker_source: Arc<WorkerSource>,
    sample_time_window_seconds: usize,
    user_inactive_time_millis: i64,
    over_high_watermark: AtomicBool,
    consumed_buffer_status_hub: Arc<BufferStatusHub>,
    produced_buffer_status_hub: Arc<BufferStatusHub>,
    user_buffer_statuses: DashMap<UserIdentifier, Arc<UserBufferInfo>>,
    user_congestion_context_map: DashMap<UserIdentifier, Arc<UserCongestionControlContext>>,
    config_service: Option<Arc<dyn ConfigService>>,
    default_user_quota: UserTrafficQuota,
    worker_traffic_quota: RwLock<WorkerTrafficQuota>,
    memory_provider: Arc<dyn MemoryUsageProvider>,
    clock: Arc<dyn Clock>,
    remove_user_worker: Mutex<Option<PeriodicWorker>>,
    check_worker: Mutex<Option<PeriodicWorker>>,
    closed: AtomicBool,
}

impl fmt::Debug for CongestionController {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CongestionController")
            .field(
                "sample_time_window_seconds",
                &self.sample_time_window_seconds,
            )
            .field("user_inactive_time_millis", &self.user_inactive_time_millis)
            .field(
                "over_high_watermark",
                &self.over_high_watermark.load(Ordering::Relaxed),
            )
            .field("active_users", &self.user_buffer_statuses.len())
            .field("worker_traffic_quota", &*self.worker_traffic_quota.read())
            .field("closed", &self.closed.load(Ordering::Relaxed))
            .finish()
    }
}

impl Drop for CongestionController {
    fn drop(&mut self) {
        self.stop_workers();
    }
}

impl CongestionController {
    /// Initializes and installs the process-wide [`CongestionController`] singleton,
    /// mirroring `CongestionController.initialize(...)`.
    ///
    /// If a previous singleton exists, it is closed before being replaced.
    pub fn initialize(
        worker_source: Arc<WorkerSource>,
        sample_time_window_seconds: usize,
        conf: &CelebornConf,
        config_service: Option<Arc<dyn ConfigService>>,
        memory_provider: Arc<dyn MemoryUsageProvider>,
    ) -> Result<Arc<Self>> {
        let controller = Self::new(
            worker_source,
            sample_time_window_seconds,
            conf,
            config_service,
            memory_provider,
        )?;
        let prev = {
            let mut guard = GLOBAL_INSTANCE.lock();
            guard.replace(Arc::clone(&controller))
        };
        if let Some(old) = prev {
            old.close();
        }
        Ok(controller)
    }

    /// Returns the process-wide [`CongestionController`] singleton if initialized.
    pub fn instance() -> Option<Arc<Self>> {
        GLOBAL_INSTANCE.lock().clone()
    }

    /// Closes and clears the process-wide [`CongestionController`] singleton,
    /// mirroring `CongestionController.destroy()`.
    pub fn destroy() {
        let existing = GLOBAL_INSTANCE.lock().take();
        if let Some(controller) = existing {
            controller.close();
        }
    }

    /// Constructs a [`CongestionController`] reading `sample_time_window_seconds` from `conf`.
    pub fn from_conf(
        worker_source: Arc<WorkerSource>,
        conf: &CelebornConf,
        config_service: Option<Arc<dyn ConfigService>>,
        memory_provider: Arc<dyn MemoryUsageProvider>,
    ) -> Result<Arc<Self>> {
        let window_secs = conf.worker_congestion_control_sample_time_window_seconds()?;
        if window_secs <= 0 {
            return Err(CelebornError::invalid_config(format!(
                "celeborn.worker.congestionControl.sample.time.window must be positive, got {window_secs}s"
            )));
        }
        Self::new(
            worker_source,
            window_secs as usize,
            conf,
            config_service,
            memory_provider,
        )
    }

    /// Constructs a [`CongestionController`] with [`SystemClock`] and active background
    /// checker and inactive-user remover threads.
    pub fn new(
        worker_source: Arc<WorkerSource>,
        sample_time_window_seconds: usize,
        conf: &CelebornConf,
        config_service: Option<Arc<dyn ConfigService>>,
        memory_provider: Arc<dyn MemoryUsageProvider>,
    ) -> Result<Arc<Self>> {
        Self::with_clock_and_options(
            worker_source,
            sample_time_window_seconds,
            conf,
            config_service,
            memory_provider,
            SystemClock::shared(),
            true,
        )
    }

    /// Constructs a [`CongestionController`] with an injectable [`Clock`] and explicit control
    /// over whether background checker/remover threads are started.
    #[allow(clippy::too_many_arguments)]
    pub fn with_clock_and_options(
        worker_source: Arc<WorkerSource>,
        sample_time_window_seconds: usize,
        conf: &CelebornConf,
        config_service: Option<Arc<dyn ConfigService>>,
        memory_provider: Arc<dyn MemoryUsageProvider>,
        clock: Arc<dyn Clock>,
        start_background_tasks: bool,
    ) -> Result<Arc<Self>> {
        if sample_time_window_seconds == 0 {
            return Err(CelebornError::invalid_config(
                "sample_time_window_seconds must be positive",
            ));
        }

        let user_inactive_time_millis =
            conf.worker_congestion_control_user_inactive_interval_ms()?;
        if user_inactive_time_millis <= 0 {
            return Err(CelebornError::invalid_config(format!(
                "celeborn.worker.congestionControl.user.inactive.interval must be positive, got {user_inactive_time_millis}ms"
            )));
        }

        let check_interval_ms = conf.worker_congestion_control_check_interval_ms()?;
        if check_interval_ms <= 0 {
            return Err(CelebornError::invalid_config(format!(
                "celeborn.worker.congestionControl.check.interval must be positive, got {check_interval_ms}ms"
            )));
        }

        let default_user_quota = UserTrafficQuota::new(
            conf.worker_congestion_control_user_produce_speed_high_watermark()?,
            conf.worker_congestion_control_user_produce_speed_low_watermark()?,
        );
        let worker_traffic_quota = WorkerTrafficQuota::new(
            conf.worker_congestion_control_disk_buffer_high_watermark()?,
            conf.worker_congestion_control_disk_buffer_low_watermark()?,
            conf.worker_congestion_control_worker_produce_speed_high_watermark()?,
            conf.worker_congestion_control_worker_produce_speed_low_watermark()?,
        );

        let consumed_buffer_status_hub = Arc::new(BufferStatusHub::with_clock(
            sample_time_window_seconds,
            Arc::clone(&clock),
        ));
        let produced_buffer_status_hub = Arc::new(BufferStatusHub::with_clock(
            sample_time_window_seconds,
            Arc::clone(&clock),
        ));

        let controller = Arc::new(Self {
            worker_source: Arc::clone(&worker_source),
            sample_time_window_seconds,
            user_inactive_time_millis,
            over_high_watermark: AtomicBool::new(false),
            consumed_buffer_status_hub: Arc::clone(&consumed_buffer_status_hub),
            produced_buffer_status_hub,
            user_buffer_statuses: DashMap::new(),
            user_congestion_context_map: DashMap::new(),
            config_service: config_service.clone(),
            default_user_quota,
            worker_traffic_quota: RwLock::new(worker_traffic_quota),
            memory_provider,
            clock,
            remove_user_worker: Mutex::new(None),
            check_worker: Mutex::new(None),
            closed: AtomicBool::new(false),
        });

        // Register worker-level congestion gauges on WorkerSource.
        let weak_for_gauge = Arc::downgrade(&controller);
        worker_source.add_gauge(WorkerSource::POTENTIAL_CONSUME_SPEED, move || {
            weak_for_gauge
                .upgrade()
                .map(|ctrl| ctrl.get_potential_consume_speed())
                .unwrap_or(0)
        });

        let consumed_for_gauge = Arc::clone(&consumed_buffer_status_hub);
        worker_source.add_gauge(WorkerSource::WORKER_CONSUME_SPEED, move || {
            consumed_for_gauge.avg_bytes_per_sec()
        });

        // Initial dynamic quota sync + listener registration.
        if let Some(cs) = config_service {
            controller.update_quota();
            let weak_for_config = Arc::downgrade(&controller);
            cs.register_listener_on_config_update(Arc::new(move || {
                if let Some(ctrl) = weak_for_config.upgrade() {
                    ctrl.update_quota();
                }
            }));
        }

        if start_background_tasks {
            let weak_for_remover = Arc::downgrade(&controller);
            let remover = PeriodicWorker::spawn(
                "worker-congestion-controller-inactive-user-remover",
                Duration::from_millis(user_inactive_time_millis as u64),
                move || match weak_for_remover.upgrade() {
                    Some(ctrl) if !ctrl.is_closed() => {
                        ctrl.remove_inactive_users();
                        true
                    }
                    _ => false,
                },
            )?;
            *controller.remove_user_worker.lock() = Some(remover);

            let weak_for_checker = Arc::downgrade(&controller);
            let checker = PeriodicWorker::spawn(
                "worker-congestion-controller-checker",
                Duration::from_millis(check_interval_ms as u64),
                move || match weak_for_checker.upgrade() {
                    Some(ctrl) if !ctrl.is_closed() => {
                        ctrl.check_congestion();
                        true
                    }
                    _ => false,
                },
            )?;
            *controller.check_worker.lock() = Some(checker);
        }

        Ok(controller)
    }

    /// Evaluates whether the user represented by `context` should be congested.
    ///
    /// Mirrors `CongestionController.isUserCongested`:
    /// 1. When no active users are tracked, returns `false`.
    /// 2. When the worker is over its high watermark (`over_high_watermark == true`), congests
    ///    users whose produce speed strictly exceeds [`Self::get_potential_produce_speed`].
    /// 3. Independently applies per-user produce-speed high/low watermark hysteresis via
    ///    `context`'s [`UserTrafficQuota`].
    pub fn is_user_congested(&self, context: &UserCongestionControlContext) -> bool {
        if self.user_buffer_statuses.is_empty() {
            return false;
        }

        let user_identifier = context.user_identifier();
        let user_produce_speed = self.get_user_produce_speed(context.user_buffer_info());
        let user_traffic_quota = context.user_traffic_quota();

        // If worker is over high watermark and user produce speed exceeds average produce speed,
        // congest this user immediately.
        if self.over_high_watermark.load(Ordering::Acquire) {
            let avg_produce_speed = self.get_potential_produce_speed();
            if user_produce_speed > avg_produce_speed {
                debug!(
                    "The user {}, produceSpeed is {}, while consumeSpeed is {}, need to congest it.",
                    user_identifier, user_produce_speed, avg_produce_speed
                );
                return true;
            }
        }

        if user_produce_speed > user_traffic_quota.user_produce_speed_high_watermark {
            context.on_congestion_control();
            debug!(
                "The user {}, produceSpeed is {}, while userProduceSpeedHighWatermark is {}, need to congest it.",
                user_identifier,
                user_produce_speed,
                user_traffic_quota.user_produce_speed_high_watermark
            );
        } else if context.in_congestion_control()
            && user_produce_speed < user_traffic_quota.user_produce_speed_low_watermark
        {
            context.off_congestion_control();
        }

        context.in_congestion_control()
    }

    /// Returns the push-data congestion [`StatusCode`] for `context`, if congested:
    /// - `Some(StatusCode::PushDataSuccessPrimaryCongested)` when `is_primary == true`
    /// - `Some(StatusCode::PushDataSuccessReplicaCongested)` when `is_primary == false`
    /// - `None` when not congested
    pub fn push_data_congestion_status(
        &self,
        context: &UserCongestionControlContext,
        is_primary: bool,
    ) -> Option<StatusCode> {
        if self.is_user_congested(context) {
            if is_primary {
                Some(StatusCode::PushDataSuccessPrimaryCongested)
            } else {
                Some(StatusCode::PushDataSuccessReplicaCongested)
            }
        } else {
            None
        }
    }

    /// Resolves the final success [`StatusCode`] for a primary push that also replicated to a
    /// peer worker (matching `PushDataHandler.scala`):
    /// - Primary congestion takes precedence (`PushDataSuccessPrimaryCongested`).
    /// - Otherwise preserves `PushDataSuccessReplicaCongested` if reported by the replica.
    /// - Otherwise returns `StatusCode::Success`.
    pub fn resolve_primary_push_status(
        &self,
        context: &UserCongestionControlContext,
        replica_status: Option<StatusCode>,
    ) -> StatusCode {
        if self.is_user_congested(context) {
            StatusCode::PushDataSuccessPrimaryCongested
        } else if replica_status == Some(StatusCode::PushDataSuccessReplicaCongested) {
            StatusCode::PushDataSuccessReplicaCongested
        } else {
            StatusCode::Success
        }
    }

    /// Looks up or initializes the [`UserBufferInfo`] for `user_identifier`.
    pub fn get_user_buffer(&self, user_identifier: &UserIdentifier) -> Arc<UserBufferInfo> {
        if let Some(existing) = self.user_buffer_statuses.get(user_identifier) {
            return Arc::clone(existing.value());
        }

        self.user_buffer_statuses
            .entry(user_identifier.clone())
            .or_insert_with(|| {
                info!(
                    "New user {} comes, initializing its rate status",
                    user_identifier
                );
                let buffer_status_hub = Arc::new(BufferStatusHub::with_clock(
                    self.sample_time_window_seconds,
                    Arc::clone(&self.clock),
                ));
                Arc::new(UserBufferInfo::new(
                    self.clock.current_time_millis(),
                    buffer_status_hub,
                ))
            })
            .value()
            .clone()
    }

    /// Looks up or initializes the [`UserCongestionControlContext`] for `user_identifier`.
    pub fn get_user_congestion_context(
        &self,
        user_identifier: &UserIdentifier,
    ) -> Arc<UserCongestionControlContext> {
        if let Some(existing) = self.user_congestion_context_map.get(user_identifier) {
            return Arc::clone(existing.value());
        }

        // Acquire UserBufferInfo before taking a write lock on user_congestion_context_map
        // to avoid cross-map lock ordering cycles.
        let user_buffer_info = self.get_user_buffer(user_identifier);

        self.user_congestion_context_map
            .entry(user_identifier.clone())
            .or_insert_with(|| {
                let user_traffic_quota = match &self.config_service {
                    None => self.default_user_quota,
                    Some(cs) => cs
                        .get_tenant_user_config_from_cache(
                            &user_identifier.tenant_id,
                            &user_identifier.name,
                        )
                        .get_user_traffic_quota(),
                };
                Arc::new(UserCongestionControlContext::with_clock(
                    user_traffic_quota,
                    Arc::clone(&self.produced_buffer_status_hub),
                    user_buffer_info,
                    self.worker_source.inner(),
                    user_identifier.clone(),
                    Arc::clone(&self.clock),
                ))
            })
            .value()
            .clone()
    }

    /// Records `num_bytes` flushed/consumed by the worker at the current clock timestamp.
    pub fn consume_bytes(&self, num_bytes: i64) {
        let now = self.clock.current_time_millis();
        self.consumed_buffer_status_hub
            .add_at(now, BufferStatusNode::new(num_bytes));
    }

    /// Returns total pending bytes reported by the configured [`MemoryUsageProvider`].
    #[inline]
    pub fn get_total_pending_bytes(&self) -> i64 {
        self.memory_provider.get_memory_usage()
    }

    /// Invokes memory trimming on the configured [`MemoryUsageProvider`].
    #[inline]
    pub fn trim_memory_usage(&self) {
        self.memory_provider.trim_all_listeners();
    }

    /// Computes average consumed bytes/sec divided by the number of active users.
    pub fn get_potential_consume_speed(&self) -> i64 {
        let active_users = self.user_buffer_statuses.len();
        if active_users == 0 {
            return 0;
        }
        self.consumed_buffer_status_hub.avg_bytes_per_sec() / active_users as i64
    }

    /// Computes average produced bytes/sec divided by the number of active users.
    pub fn get_potential_produce_speed(&self) -> i64 {
        let active_users = self.user_buffer_statuses.len();
        if active_users == 0 {
            return 0;
        }
        self.produced_buffer_status_hub.avg_bytes_per_sec() / active_users as i64
    }

    /// Returns the average user produce speed in bytes/sec.
    #[inline]
    fn get_user_produce_speed(&self, user_buffer_info: &UserBufferInfo) -> i64 {
        user_buffer_info.buffer_status_hub().avg_bytes_per_sec()
    }

    /// Evicts users whose last activity timestamp is at least `user_inactive_time_millis` old,
    /// removing their [`UserBufferInfo`], [`UserCongestionControlContext`], and `UserProduceSpeed`
    /// gauge from [`WorkerSource`].
    pub fn remove_inactive_users(&self) {
        let current_time_millis = self.clock.current_time_millis();
        let inactive_threshold = self.user_inactive_time_millis;

        let expired_users: Vec<UserIdentifier> = self
            .user_buffer_statuses
            .iter()
            .filter_map(|entry| {
                let age = current_time_millis.saturating_sub(entry.value().timestamp());
                if age >= inactive_threshold {
                    Some(entry.key().clone())
                } else {
                    None
                }
            })
            .collect();

        for user_identifier in expired_users {
            // Re-verify expiration atomically under shard lock so a concurrent update_info is
            // never evicted.
            let removed = self
                .user_buffer_statuses
                .remove_if(&user_identifier, |_, info| {
                    current_time_millis.saturating_sub(info.timestamp()) >= inactive_threshold
                })
                .is_some();

            if removed {
                self.user_congestion_context_map.remove(&user_identifier);
                let labels = user_identifier_labels(&user_identifier);
                self.worker_source
                    .remove_gauge_with_labels(WorkerSource::USER_PRODUCE_SPEED, &labels);
                info!(
                    "User {} has been expired, remove from rate limit list",
                    user_identifier
                );
            }
        }
    }

    /// Evaluates worker-wide pending bytes and worker produce speed against the active
    /// [`WorkerTrafficQuota`], updating `over_high_watermark` and triggering
    /// [`Self::trim_memory_usage`] while over the high watermark.
    pub fn check_congestion(&self) {
        let quota = *self.worker_traffic_quota.read();
        let pending_consume = self.get_total_pending_bytes();
        let worker_produce_speed = self.produced_buffer_status_hub.avg_bytes_per_sec();

        if pending_consume < quota.disk_buffer_low_watermark
            && worker_produce_speed < quota.worker_produce_speed_low_watermark
        {
            if self
                .over_high_watermark
                .compare_exchange(true, false, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                info!(
                    "Pending consume and produce speed is lower than low watermark, exit congestion control"
                );
            }
            return;
        } else if (pending_consume > quota.disk_buffer_high_watermark
            || worker_produce_speed > quota.worker_produce_speed_high_watermark)
            && self
                .over_high_watermark
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
        {
            info!(
                "Pending consume or produce speed is higher than high watermark, need congestion control"
            );
        }

        if self.over_high_watermark.load(Ordering::Acquire) {
            self.trim_memory_usage();
        }
    }

    /// Returns whether the worker is currently over its congestion high watermark.
    #[inline]
    pub fn is_over_high_watermark(&self) -> bool {
        self.over_high_watermark.load(Ordering::Acquire)
    }

    /// Returns whether congestion control considers this worker under high workload
    /// (used by `HeartbeatFromWorker.high_workload` and `WorkerSource.IS_HIGH_WORKLOAD`).
    #[inline]
    pub fn is_high_workload(&self) -> bool {
        self.is_over_high_watermark()
    }

    /// Refreshes worker and per-user traffic quotas from [`ConfigService`], if configured.
    pub fn update_quota(&self) {
        let Some(cs) = &self.config_service else {
            return;
        };

        let new_worker_quota = cs.get_system_config_from_cache().get_worker_traffic_quota();
        *self.worker_traffic_quota.write() = new_worker_quota;

        let entries: Vec<(UserIdentifier, Arc<UserCongestionControlContext>)> = self
            .user_congestion_context_map
            .iter()
            .map(|entry| (entry.key().clone(), Arc::clone(entry.value())))
            .collect();

        for (user, context) in entries {
            let new_user_quota = cs
                .get_tenant_user_config_from_cache(&user.tenant_id, &user.name)
                .get_user_traffic_quota();
            context.update_user_traffic_quota(new_user_quota);
        }
    }

    /// Returns a snapshot of the active [`WorkerTrafficQuota`].
    #[inline]
    pub fn worker_traffic_quota(&self) -> WorkerTrafficQuota {
        *self.worker_traffic_quota.read()
    }

    /// Returns the static default [`UserTrafficQuota`] derived from [`CelebornConf`].
    #[inline]
    pub fn default_user_quota(&self) -> UserTrafficQuota {
        self.default_user_quota
    }

    /// Returns the worker-wide produced [`BufferStatusHub`].
    #[inline]
    pub fn produced_buffer_status_hub(&self) -> &Arc<BufferStatusHub> {
        &self.produced_buffer_status_hub
    }

    /// Returns the worker-wide consumed [`BufferStatusHub`].
    #[inline]
    pub fn consumed_buffer_status_hub(&self) -> &Arc<BufferStatusHub> {
        &self.consumed_buffer_status_hub
    }

    /// Returns the concurrent map of active per-user [`UserCongestionControlContext`]s.
    #[inline]
    pub fn user_congestion_context_map(
        &self,
    ) -> &DashMap<UserIdentifier, Arc<UserCongestionControlContext>> {
        &self.user_congestion_context_map
    }

    /// Returns the number of currently tracked active users.
    #[inline]
    pub fn active_user_count(&self) -> usize {
        self.user_buffer_statuses.len()
    }

    /// Returns `true` if [`Self::close`] has been called.
    #[inline]
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Stops only the background congestion check service (mirrors `shutDownCheckService`).
    pub fn shut_down_check_service(&self) {
        if let Some(mut worker) = self.check_worker.lock().take() {
            worker.stop();
        }
    }

    /// Stops all background threads and clears tracked user and buffer state.
    ///
    /// Safe to invoke multiple times.
    pub fn close(&self) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        info!("Closing CongestionController");
        self.stop_workers();

        let users: Vec<UserIdentifier> = self
            .user_congestion_context_map
            .iter()
            .map(|entry| entry.key().clone())
            .collect();
        for user in users {
            let labels = user_identifier_labels(&user);
            self.worker_source
                .remove_gauge_with_labels(WorkerSource::USER_PRODUCE_SPEED, &labels);
        }

        self.user_buffer_statuses.clear();
        self.user_congestion_context_map.clear();
        self.consumed_buffer_status_hub.clear();
        self.produced_buffer_status_hub.clear();
    }

    fn stop_workers(&self) {
        if let Some(mut worker) = self.remove_user_worker.lock().take() {
            worker.stop();
        }
        if let Some(mut worker) = self.check_worker.lock().take() {
            worker.stop();
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::atomic::AtomicUsize;

    use celeborn_common::dynamic_config::{ConfigLevel, FsConfigServiceImpl};
    use celeborn_metrics::GaugeValue;
    use tempfile::TempDir;

    use super::*;

    #[derive(Debug)]
    struct ManualClock {
        now_ms: AtomicI64,
    }

    impl ManualClock {
        fn new(initial_ms: i64) -> Arc<Self> {
            Arc::new(Self {
                now_ms: AtomicI64::new(initial_ms),
            })
        }

        fn set(&self, ms: i64) {
            self.now_ms.store(ms, Ordering::SeqCst);
        }
    }

    impl Clock for ManualClock {
        fn current_time_millis(&self) -> i64 {
            self.now_ms.load(Ordering::SeqCst)
        }
    }

    struct MockMemoryProvider {
        usage: AtomicI64,
        trim_count: AtomicUsize,
    }

    impl MockMemoryProvider {
        fn new(initial_bytes: i64) -> Arc<Self> {
            Arc::new(Self {
                usage: AtomicI64::new(initial_bytes),
                trim_count: AtomicUsize::new(0),
            })
        }

        fn set_usage(&self, bytes: i64) {
            self.usage.store(bytes, Ordering::SeqCst);
        }

        fn trim_calls(&self) -> usize {
            self.trim_count.load(Ordering::SeqCst)
        }
    }

    impl MemoryUsageProvider for MockMemoryProvider {
        fn get_memory_usage(&self) -> i64 {
            self.usage.load(Ordering::SeqCst)
        }

        fn trim_all_listeners(&self) {
            self.trim_count.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn gauge_i64(source: &WorkerSource, name: &str, labels: &Labels) -> Option<i64> {
        let ng = source.get_gauge(name, labels)?;
        match ng.gauge.value() {
            GaugeValue::Int(v) => Some(v),
            GaugeValue::UInt(v) => Some(v as i64),
            GaugeValue::Float(v) => Some(v as i64),
        }
    }

    fn make_test_conf() -> CelebornConf {
        let conf = CelebornConf::new();
        conf.set("celeborn.worker.congestionControl.enabled", "true")
            .unwrap();
        conf.set("celeborn.worker.congestionControl.sample.time.window", "5s")
            .unwrap();
        conf.set(
            "celeborn.worker.congestionControl.diskBuffer.high.watermark",
            "1000",
        )
        .unwrap();
        conf.set(
            "celeborn.worker.congestionControl.diskBuffer.low.watermark",
            "500",
        )
        .unwrap();
        conf.set(
            "celeborn.worker.congestionControl.workerProduceSpeed.high.watermark",
            "2000",
        )
        .unwrap();
        conf.set(
            "celeborn.worker.congestionControl.workerProduceSpeed.low.watermark",
            "1000",
        )
        .unwrap();
        conf.set(
            "celeborn.worker.congestionControl.userProduceSpeed.high.watermark",
            "800",
        )
        .unwrap();
        conf.set(
            "celeborn.worker.congestionControl.userProduceSpeed.low.watermark",
            "400",
        )
        .unwrap();
        conf.set(
            "celeborn.worker.congestionControl.user.inactive.interval",
            "5000ms",
        )
        .unwrap();
        conf.set("celeborn.worker.congestionControl.check.interval", "20ms")
            .unwrap();
        conf
    }

    // -----------------------------------------------------------------------
    // TimeSlidingHub & BufferStatusHub tests
    // -----------------------------------------------------------------------

    #[test]
    fn buffer_status_node_display_and_combine_separate() {
        let mut node = BufferStatusNode::new(100);
        assert_eq!(node.num_bytes(), 100);
        assert_eq!(node.to_string(), "BufferStatusNode: {bytes: 100}");

        node.combine_node(&BufferStatusNode::new(50));
        assert_eq!(node.num_bytes(), 150);

        node.separate_node(&BufferStatusNode::new(70));
        assert_eq!(node.num_bytes(), 80);

        node.combine_node(&BufferStatusNode::empty());
        assert_eq!(node.num_bytes(), 80);
    }

    #[test]
    fn time_sliding_hub_basic_buckets_gaps_and_expiration() {
        let clock = ManualClock::new(10_000);
        let hub = BufferStatusHub::with_clock(5, clock.clone());

        assert_eq!(hub.sum(), (BufferStatusNode::new(0), 0));
        assert_eq!(hub.avg_bytes_per_sec(), 0);

        // First bucket at t=10_000
        hub.add(BufferStatusNode::new(100));
        assert_eq!(hub.sum(), (BufferStatusNode::new(100), 1));
        assert_eq!(hub.avg_bytes_per_sec(), 100);

        // Same bucket at t=10_500 (timeDiff = 500 < 1000)
        clock.set(10_500);
        hub.add(BufferStatusNode::new(200));
        assert_eq!(hub.sum(), (BufferStatusNode::new(300), 1));
        assert_eq!(hub.avg_bytes_per_sec(), 300);

        // Next bucket at t=11_000 (timeDiff = 1000, nodesToAdd = 1)
        clock.set(11_000);
        hub.add(BufferStatusNode::new(300));
        assert_eq!(hub.sum(), (BufferStatusNode::new(600), 2));
        assert_eq!(hub.avg_bytes_per_sec(), 300);

        // Sparse 2-second gap: t=13_200 -> adds empty bucket 12_000 and value bucket 13_000
        clock.set(13_200);
        hub.add(BufferStatusNode::new(400));
        assert_eq!(hub.sum(), (BufferStatusNode::new(1_000), 4));
        assert_eq!(hub.avg_bytes_per_sec(), 250);

        // Just before expiration of bucket 10_000 (window = 5000ms)
        clock.set(14_999);
        assert_eq!(hub.sum(), (BufferStatusNode::new(1_000), 4));

        // Exact expiration boundary: 15_000 - 10_000 == 5_000 >= 5_000
        clock.set(15_000);
        assert_eq!(hub.sum(), (BufferStatusNode::new(700), 3));
        assert_eq!(hub.avg_bytes_per_sec(), 700 / 3);

        // Advance past bucket 11_000 (16_000 - 11_000 == 5_000)
        clock.set(16_000);
        assert_eq!(hub.sum(), (BufferStatusNode::new(400), 2));
        assert_eq!(hub.avg_bytes_per_sec(), 200);

        // Advance past all buckets -> empty
        clock.set(25_000);
        assert_eq!(hub.sum(), (BufferStatusNode::new(0), 0));
        assert_eq!(hub.avg_bytes_per_sec(), 0);
    }

    #[test]
    fn time_sliding_hub_gap_exceeding_window_resets() {
        let clock = ManualClock::new(1_000);
        let hub = BufferStatusHub::with_clock(3, clock.clone());

        hub.add(BufferStatusNode::new(500));
        clock.set(2_000);
        hub.add(BufferStatusNode::new(700));
        assert_eq!(hub.sum(), (BufferStatusNode::new(1_200), 2));

        // Gap of 3 seconds == max_queue_size (3): clears old buckets and starts fresh
        clock.set(5_000);
        hub.add(BufferStatusNode::new(900));
        assert_eq!(hub.sum(), (BufferStatusNode::new(900), 1));
        assert_eq!(hub.avg_bytes_per_sec(), 900);
    }

    #[test]
    fn time_sliding_hub_out_of_order_timestamps() {
        let clock = ManualClock::new(10_000);
        let hub = BufferStatusHub::with_clock(5, clock.clone());

        hub.add_at(10_000, BufferStatusNode::new(100));
        clock.set(11_000);
        hub.add_at(11_000, BufferStatusNode::new(200));
        clock.set(12_000);
        hub.add_at(12_000, BufferStatusNode::new(300));
        assert_eq!(hub.sum(), (BufferStatusNode::new(600), 3));

        // Late arrival belonging to bucket 11_000 (lag = 500 < 2000)
        hub.add_at(11_500, BufferStatusNode::new(50));
        assert_eq!(hub.sum(), (BufferStatusNode::new(650), 3));

        // Late arrival belonging to bucket 10_000 (lag = 1500 < 2000)
        hub.add_at(10_500, BufferStatusNode::new(25));
        assert_eq!(hub.sum(), (BufferStatusNode::new(675), 3));

        // Exact boundary (lag = 2000 == interval * (count - 1)) is ignored per Java TimeSlidingHub
        hub.add_at(10_000, BufferStatusNode::new(999));
        assert_eq!(hub.sum(), (BufferStatusNode::new(675), 3));

        // Older than window (lag = 2500) is ignored
        hub.add_at(9_500, BufferStatusNode::new(999));
        assert_eq!(hub.sum(), (BufferStatusNode::new(675), 3));

        // When bucket 10_000 expires, both original 100 and late 25 are removed cleanly.
        clock.set(15_000);
        assert_eq!(hub.sum(), (BufferStatusNode::new(550), 2));

        // When bucket 11_000 expires, both original 200 and late 50 are removed cleanly.
        clock.set(16_000);
        assert_eq!(hub.sum(), (BufferStatusNode::new(300), 1));
    }

    #[test]
    fn buffer_status_hub_clear_and_large_values_no_overflow() {
        let clock = ManualClock::new(1_000);
        let hub = BufferStatusHub::with_clock(5, clock.clone());

        // Large byte count that would overflow i64 if multiplied by 1000 in i64
        let huge = i64::MAX / 10;
        hub.add(BufferStatusNode::new(huge));
        assert_eq!(hub.avg_bytes_per_sec(), huge);

        hub.clear();
        assert_eq!(hub.sum(), (BufferStatusNode::new(0), 0));
        assert_eq!(hub.avg_bytes_per_sec(), 0);

        // Negative or zero sum yields 0 avg_bytes_per_sec
        hub.add(BufferStatusNode::new(0));
        assert_eq!(hub.avg_bytes_per_sec(), 0);
    }

    #[test]
    fn buffer_status_hub_concurrent_adds_are_thread_safe() {
        let clock = ManualClock::new(50_000);
        let hub = Arc::new(BufferStatusHub::with_clock(10, clock.clone()));

        let mut handles = Vec::new();
        for _ in 0..8 {
            let h = Arc::clone(&hub);
            handles.push(thread::spawn(move || {
                for _ in 0..250 {
                    h.add(BufferStatusNode::new(10));
                }
            }));
        }
        for handle in handles {
            handle.join().expect("thread join");
        }

        let (sum_node, count) = hub.sum();
        assert_eq!(count, 1);
        assert_eq!(sum_node.num_bytes(), 8 * 250 * 10);
        assert_eq!(hub.avg_bytes_per_sec(), 20_000);
    }

    // -----------------------------------------------------------------------
    // UserBufferInfo & UserCongestionControlContext tests
    // -----------------------------------------------------------------------

    #[test]
    fn user_context_updates_both_hubs_and_registers_gauge() {
        let conf = make_test_conf();
        let source = WorkerSource::new(&conf);
        let clock = ManualClock::new(1_000);
        let user_hub = Arc::new(BufferStatusHub::with_clock(5, clock.clone()));
        let worker_hub = Arc::new(BufferStatusHub::with_clock(5, clock.clone()));
        let user_info = Arc::new(UserBufferInfo::new(1_000, user_hub));
        let user = UserIdentifier::new("tenantA", "alice").expect("valid user");

        let ctx = UserCongestionControlContext::with_clock(
            UserTrafficQuota::new(800, 400),
            Arc::clone(&worker_hub),
            Arc::clone(&user_info),
            source.inner(),
            user.clone(),
            clock.clone(),
        );

        let labels = user_identifier_labels(&user);
        assert!(source.gauge_exists(WorkerSource::USER_PRODUCE_SPEED, &labels));
        assert_eq!(
            gauge_i64(&source, WorkerSource::USER_PRODUCE_SPEED, &labels),
            Some(0)
        );

        clock.set(2_000);
        ctx.update_produce_bytes(600);
        assert_eq!(user_info.timestamp(), 2_000);
        assert_eq!(user_info.buffer_status_hub().avg_bytes_per_sec(), 600);
        assert_eq!(worker_hub.avg_bytes_per_sec(), 600);
        assert_eq!(
            gauge_i64(&source, WorkerSource::USER_PRODUCE_SPEED, &labels),
            Some(600)
        );

        assert!(!ctx.in_congestion_control());
        ctx.on_congestion_control();
        assert!(ctx.in_congestion_control());
        ctx.off_congestion_control();
        assert!(!ctx.in_congestion_control());
    }

    // -----------------------------------------------------------------------
    // CongestionController tests
    // -----------------------------------------------------------------------

    #[test]
    fn congestion_controller_worker_disk_buffer_watermarks_hysteresis_and_trim() {
        let conf = make_test_conf();
        let source = Arc::new(WorkerSource::new(&conf));
        let memory = MockMemoryProvider::new(0);
        let clock = ManualClock::new(10_000);

        let ctrl = CongestionController::with_clock_and_options(
            Arc::clone(&source),
            5,
            &conf,
            None,
            memory.clone(),
            clock,
            false,
        )
        .expect("controller");

        // Below low watermark (0 < 500): not congested, no trim
        ctrl.check_congestion();
        assert!(!ctrl.is_over_high_watermark());
        assert!(!ctrl.is_high_workload());
        assert_eq!(memory.trim_calls(), 0);

        // Between low and high watermark (800 in [500, 1000]): stays non-congested
        memory.set_usage(800);
        ctrl.check_congestion();
        assert!(!ctrl.is_over_high_watermark());
        assert_eq!(memory.trim_calls(), 0);

        // Exactly at high watermark (1000): strict > required
        memory.set_usage(1_000);
        ctrl.check_congestion();
        assert!(!ctrl.is_over_high_watermark());
        assert_eq!(memory.trim_calls(), 0);

        // Exceeds high watermark (1001 > 1000): enters congestion & trims
        memory.set_usage(1_001);
        ctrl.check_congestion();
        assert!(ctrl.is_over_high_watermark());
        assert!(ctrl.is_high_workload());
        assert_eq!(memory.trim_calls(), 1);

        // Drops to low watermark (500): strict < required, stays congested & trims again
        memory.set_usage(500);
        ctrl.check_congestion();
        assert!(ctrl.is_over_high_watermark());
        assert_eq!(memory.trim_calls(), 2);

        // Drops below low watermark (499 < 500): exits congestion, no trim on exit
        memory.set_usage(499);
        ctrl.check_congestion();
        assert!(!ctrl.is_over_high_watermark());
        assert!(!ctrl.is_high_workload());
        assert_eq!(memory.trim_calls(), 2);

        ctrl.close();
    }

    #[test]
    fn congestion_controller_worker_produce_speed_watermarks_and_combined_exit() {
        let conf = make_test_conf();
        let source = Arc::new(WorkerSource::new(&conf));
        let memory = MockMemoryProvider::new(100); // below disk buffer low watermark (500)
        let clock = ManualClock::new(10_000);

        let ctrl = CongestionController::with_clock_and_options(
            Arc::clone(&source),
            5,
            &conf,
            None,
            memory.clone(),
            clock.clone(),
            false,
        )
        .expect("controller");

        let user = UserIdentifier::new("t1", "u1").expect("user");
        let ctx = ctrl.get_user_congestion_context(&user);

        // Worker produce speed 2500 > high (2000) triggers worker congestion even with low pending bytes
        ctx.update_produce_bytes(2_500);
        ctrl.check_congestion();
        assert!(ctrl.is_over_high_watermark());
        assert_eq!(memory.trim_calls(), 1);

        // Advance 1s so avg worker produce speed becomes 2500 / 2 = 1250 (>= low 1000)
        clock.set(11_000);
        ctx.update_produce_bytes(0);
        assert_eq!(ctrl.produced_buffer_status_hub().avg_bytes_per_sec(), 1_250);
        ctrl.check_congestion();
        assert!(ctrl.is_over_high_watermark());
        assert_eq!(memory.trim_calls(), 2);

        // Advance another 1s so avg becomes 2500 / 3 = 833 (< low 1000), and pending bytes (100 < 500)
        clock.set(12_000);
        ctx.update_produce_bytes(0);
        assert_eq!(ctrl.produced_buffer_status_hub().avg_bytes_per_sec(), 833);
        ctrl.check_congestion();
        assert!(!ctrl.is_over_high_watermark());

        ctrl.close();
    }

    #[test]
    fn congestion_controller_per_user_and_relative_congestion_status_codes() {
        let conf = make_test_conf();
        let source = Arc::new(WorkerSource::new(&conf));
        let memory = MockMemoryProvider::new(0);
        let clock = ManualClock::new(10_000);

        let ctrl = CongestionController::with_clock_and_options(
            Arc::clone(&source),
            5,
            &conf,
            None,
            memory.clone(),
            clock.clone(),
            false,
        )
        .expect("controller");

        let heavy_user = UserIdentifier::new("t1", "heavy").expect("heavy");
        let light_user = UserIdentifier::new("t1", "light").expect("light");
        let heavy_ctx = ctrl.get_user_congestion_context(&heavy_user);
        let light_ctx = ctrl.get_user_congestion_context(&light_user);

        // Both below per-user high watermark (800): neither congested while worker is healthy
        heavy_ctx.update_produce_bytes(600);
        light_ctx.update_produce_bytes(200);
        assert!(!ctrl.is_user_congested(&heavy_ctx));
        assert!(!ctrl.is_user_congested(&light_ctx));
        assert_eq!(ctrl.push_data_congestion_status(&heavy_ctx, true), None);
        assert_eq!(
            ctrl.resolve_primary_push_status(
                &heavy_ctx,
                Some(StatusCode::PushDataSuccessReplicaCongested)
            ),
            StatusCode::PushDataSuccessReplicaCongested
        );
        assert_eq!(
            ctrl.resolve_primary_push_status(&heavy_ctx, Some(StatusCode::Success)),
            StatusCode::Success
        );

        // Trigger worker high watermark (disk buffer > 1000).
        // Potential produce speed = (600 + 200) / 2 = 400.
        // heavy (600 > 400) -> congested; light (200 <= 400) -> not congested!
        memory.set_usage(1_500);
        ctrl.check_congestion();
        assert!(ctrl.is_over_high_watermark());
        assert_eq!(ctrl.get_potential_produce_speed(), 400);

        assert!(ctrl.is_user_congested(&heavy_ctx));
        assert!(!ctrl.is_user_congested(&light_ctx));
        assert_eq!(
            ctrl.push_data_congestion_status(&heavy_ctx, true),
            Some(StatusCode::PushDataSuccessPrimaryCongested)
        );
        assert_eq!(
            ctrl.push_data_congestion_status(&heavy_ctx, false),
            Some(StatusCode::PushDataSuccessReplicaCongested)
        );
        // Primary congestion takes precedence over replica congestion
        assert_eq!(
            ctrl.resolve_primary_push_status(
                &heavy_ctx,
                Some(StatusCode::PushDataSuccessReplicaCongested)
            ),
            StatusCode::PushDataSuccessPrimaryCongested
        );

        // Exit worker high watermark -> heavy user was NOT flagged by per-user quota, so immediately clears
        memory.set_usage(100);
        ctrl.check_congestion();
        assert!(!ctrl.is_over_high_watermark());
        assert!(!ctrl.is_user_congested(&heavy_ctx));

        // Now exceed per-user produce speed high watermark (> 800) with worker healthy
        heavy_ctx.update_produce_bytes(400); // total 1000 > 800
        assert!(ctrl.is_user_congested(&heavy_ctx));
        assert!(heavy_ctx.in_congestion_control());
        assert_eq!(
            ctrl.push_data_congestion_status(&heavy_ctx, true),
            Some(StatusCode::PushDataSuccessPrimaryCongested)
        );

        // Hysteresis: advance 1s -> heavy avg becomes 1000 / 2 = 500 (between 400 and 800), stays congested
        clock.set(11_000);
        heavy_ctx.update_produce_bytes(0);
        assert!(ctrl.is_user_congested(&heavy_ctx));
        assert!(heavy_ctx.in_congestion_control());

        // Advance another 1s -> heavy avg becomes 1000 / 3 = 333 (< low 400), exits congestion
        clock.set(12_000);
        heavy_ctx.update_produce_bytes(0);
        assert!(!ctrl.is_user_congested(&heavy_ctx));
        assert!(!heavy_ctx.in_congestion_control());

        ctrl.close();
    }

    #[test]
    fn congestion_controller_gauges_and_consume_speed() {
        let conf = make_test_conf();
        let source = Arc::new(WorkerSource::new(&conf));
        let clock = ManualClock::new(10_000);

        let ctrl = CongestionController::with_clock_and_options(
            Arc::clone(&source),
            5,
            &conf,
            None,
            NoopMemoryUsageProvider::shared(),
            clock,
            false,
        )
        .expect("controller");

        let empty_labels = Labels::new();
        assert!(source.gauge_exists(WorkerSource::POTENTIAL_CONSUME_SPEED, &empty_labels));
        assert!(source.gauge_exists(WorkerSource::WORKER_CONSUME_SPEED, &empty_labels));

        // 0 active users -> potential consume speed is 0 even with consumed bytes
        ctrl.consume_bytes(1_000);
        assert_eq!(ctrl.get_potential_consume_speed(), 0);
        assert_eq!(
            gauge_i64(&source, WorkerSource::WORKER_CONSUME_SPEED, &empty_labels),
            Some(1_000)
        );
        assert_eq!(
            gauge_i64(
                &source,
                WorkerSource::POTENTIAL_CONSUME_SPEED,
                &empty_labels
            ),
            Some(0)
        );

        // Add 2 active users -> potential consume speed = 1000 / 2 = 500
        let _u1 = ctrl.get_user_congestion_context(&UserIdentifier::new("t1", "u1").unwrap());
        let _u2 = ctrl.get_user_congestion_context(&UserIdentifier::new("t1", "u2").unwrap());
        assert_eq!(ctrl.get_potential_consume_speed(), 500);
        assert_eq!(
            gauge_i64(
                &source,
                WorkerSource::POTENTIAL_CONSUME_SPEED,
                &empty_labels
            ),
            Some(500)
        );

        ctrl.close();
    }

    #[test]
    fn congestion_controller_removes_inactive_users_and_gauges() {
        let conf = make_test_conf(); // inactive interval = 5000ms
        let source = Arc::new(WorkerSource::new(&conf));
        let clock = ManualClock::new(10_000);

        let ctrl = CongestionController::with_clock_and_options(
            Arc::clone(&source),
            5,
            &conf,
            None,
            NoopMemoryUsageProvider::shared(),
            clock.clone(),
            false,
        )
        .expect("controller");

        let user1 = UserIdentifier::new("t1", "idle").unwrap();
        let user2 = UserIdentifier::new("t1", "active").unwrap();
        let ctx1 = ctrl.get_user_congestion_context(&user1);
        let ctx2 = ctrl.get_user_congestion_context(&user2);

        let labels1 = user_identifier_labels(&user1);
        let labels2 = user_identifier_labels(&user2);
        assert!(source.gauge_exists(WorkerSource::USER_PRODUCE_SPEED, &labels1));
        assert!(source.gauge_exists(WorkerSource::USER_PRODUCE_SPEED, &labels2));
        assert_eq!(ctrl.active_user_count(), 2);

        // At t=13_000, user2 produces data; user1 stays idle since t=10_000
        clock.set(13_000);
        ctx2.update_produce_bytes(100);

        // At t=14_999, user1 age is 4_999 < 5_000 -> neither evicted
        clock.set(14_999);
        ctrl.remove_inactive_users();
        assert_eq!(ctrl.active_user_count(), 2);

        // At t=15_000, user1 age is 5_000 >= 5_000 -> evicted; user2 age is 2_000 -> kept
        clock.set(15_000);
        ctrl.remove_inactive_users();
        assert_eq!(ctrl.active_user_count(), 1);
        assert!(!ctrl.user_congestion_context_map().contains_key(&user1));
        assert!(ctrl.user_congestion_context_map().contains_key(&user2));
        assert!(!source.gauge_exists(WorkerSource::USER_PRODUCE_SPEED, &labels1));
        assert!(source.gauge_exists(WorkerSource::USER_PRODUCE_SPEED, &labels2));

        // User1 returning creates a fresh context and re-registers its gauge
        let ctx1_new = ctrl.get_user_congestion_context(&user1);
        assert!(!Arc::ptr_eq(&ctx1, &ctx1_new));
        assert!(source.gauge_exists(WorkerSource::USER_PRODUCE_SPEED, &labels1));
        assert_eq!(ctrl.active_user_count(), 2);

        ctrl.close();
    }

    #[test]
    fn congestion_controller_dynamic_config_refresh_updates_worker_and_user_quotas() {
        let dir = TempDir::new().expect("tempdir");
        let cfg_path = dir.path().join("dynamicConfig.yaml");
        std::fs::write(
            &cfg_path,
            r#"
- level: SYSTEM
  config:
    celeborn.worker.congestionControl.diskBuffer.high.watermark: 4000
    celeborn.worker.congestionControl.diskBuffer.low.watermark: 2000
    celeborn.worker.congestionControl.workerProduceSpeed.high.watermark: 8000
    celeborn.worker.congestionControl.workerProduceSpeed.low.watermark: 4000
    celeborn.worker.congestionControl.userProduceSpeed.high.watermark: 1500
    celeborn.worker.congestionControl.userProduceSpeed.low.watermark: 750
- level: TENANT
  tenantId: t1
  config:
    celeborn.worker.congestionControl.userProduceSpeed.high.watermark: 1200
    celeborn.worker.congestionControl.userProduceSpeed.low.watermark: 600
  users:
    - name: alice
      config:
        celeborn.worker.congestionControl.userProduceSpeed.high.watermark: 900
        celeborn.worker.congestionControl.userProduceSpeed.low.watermark: 450
"#,
        )
        .expect("write dynamic config");

        let conf = make_test_conf();
        conf.set(
            "celeborn.dynamicConfig.store.fs.path",
            cfg_path.to_str().unwrap(),
        )
        .unwrap();
        conf.set("celeborn.dynamicConfig.refresh.interval", "60s")
            .unwrap();

        let config_service: Arc<dyn ConfigService> =
            Arc::new(FsConfigServiceImpl::new(conf.clone()).expect("fs config service"));
        let source = Arc::new(WorkerSource::new(&conf));
        let memory = MockMemoryProvider::new(0);
        let clock = ManualClock::new(10_000);

        let ctrl = CongestionController::with_clock_and_options(
            source,
            5,
            &conf,
            Some(Arc::clone(&config_service)),
            memory,
            clock,
            false,
        )
        .expect("controller");

        // Initial system quota loaded from dynamic config
        assert_eq!(
            ctrl.worker_traffic_quota(),
            WorkerTrafficQuota::new(4_000, 2_000, 8_000, 4_000)
        );

        let alice = UserIdentifier::new("t1", "alice").unwrap();
        let bob = UserIdentifier::new("t1", "bob").unwrap();
        let other = UserIdentifier::new("t2", "charlie").unwrap();

        let alice_ctx = ctrl.get_user_congestion_context(&alice);
        let bob_ctx = ctrl.get_user_congestion_context(&bob);
        let other_ctx = ctrl.get_user_congestion_context(&other);

        // Tenant-user > Tenant > System hierarchy
        assert_eq!(
            alice_ctx.user_traffic_quota(),
            UserTrafficQuota::new(900, 450)
        );
        assert_eq!(
            bob_ctx.user_traffic_quota(),
            UserTrafficQuota::new(1_200, 600)
        );
        assert_eq!(
            other_ctx.user_traffic_quota(),
            UserTrafficQuota::new(1_500, 750)
        );

        // Dynamically upsert system & tenant-user quotas -> listener automatically refreshes controller
        let mut new_sys = HashMap::new();
        new_sys.insert(
            "celeborn.worker.congestionControl.diskBuffer.high.watermark".to_string(),
            "6000".to_string(),
        );
        new_sys.insert(
            "celeborn.worker.congestionControl.userProduceSpeed.high.watermark".to_string(),
            "2200".to_string(),
        );
        config_service
            .upsert_system_config(new_sys)
            .expect("upsert system");

        assert_eq!(
            ctrl.worker_traffic_quota().disk_buffer_high_watermark,
            6_000
        );
        assert_eq!(
            other_ctx
                .user_traffic_quota()
                .user_produce_speed_high_watermark,
            2_200
        );

        let mut new_alice = HashMap::new();
        new_alice.insert(
            "celeborn.worker.congestionControl.userProduceSpeed.high.watermark".to_string(),
            "500".to_string(),
        );
        new_alice.insert(
            "celeborn.worker.congestionControl.userProduceSpeed.low.watermark".to_string(),
            "250".to_string(),
        );
        config_service
            .upsert_tenant_config(ConfigLevel::TenantUser, "t1", Some("alice"), new_alice)
            .expect("upsert alice");

        assert_eq!(
            alice_ctx.user_traffic_quota(),
            UserTrafficQuota::new(500, 250)
        );

        // Verify updated quota immediately takes effect on congestion evaluation
        alice_ctx.update_produce_bytes(600);
        assert!(ctrl.is_user_congested(&alice_ctx));

        ctrl.close();
        config_service.shutdown();
    }

    #[test]
    fn congestion_controller_background_threads_and_shutdown() {
        let conf = make_test_conf();
        conf.set("celeborn.worker.congestionControl.check.interval", "10ms")
            .unwrap();
        conf.set(
            "celeborn.worker.congestionControl.user.inactive.interval",
            "30ms",
        )
        .unwrap();

        let source = Arc::new(WorkerSource::new(&conf));
        let memory = MockMemoryProvider::new(1_500); // > 1000 high watermark

        let ctrl = CongestionController::from_conf(source, &conf, None, memory.clone())
            .expect("controller");

        // Wait for background checker to detect high watermark and trim
        let mut detected = false;
        for _ in 0..50 {
            if ctrl.is_over_high_watermark() && memory.trim_calls() > 0 {
                detected = true;
                break;
            }
            thread::sleep(Duration::from_millis(10));
        }
        assert!(detected, "background checker should set overHighWatermark");

        // Create a user and wait for background inactive-user remover to evict it
        let user = UserIdentifier::new("t1", "ephemeral").unwrap();
        let _ctx = ctrl.get_user_congestion_context(&user);
        assert_eq!(ctrl.active_user_count(), 1);

        let mut evicted = false;
        for _ in 0..50 {
            if ctrl.active_user_count() == 0 {
                evicted = true;
                break;
            }
            thread::sleep(Duration::from_millis(10));
        }
        assert!(evicted, "background remover should evict inactive user");

        // Stopping check service prevents further automatic updates
        ctrl.shut_down_check_service();
        let trims_after_stop = memory.trim_calls();
        memory.set_usage(0);
        thread::sleep(Duration::from_millis(40));
        assert!(ctrl.is_over_high_watermark());
        assert_eq!(memory.trim_calls(), trims_after_stop);

        // Idempotent close
        ctrl.close();
        ctrl.close();
        assert!(ctrl.is_closed());
    }

    #[test]
    fn congestion_controller_global_singleton_and_invalid_config() {
        let _guard = GLOBAL_SINGLETON_TEST_LOCK.lock();
        let bad_conf = make_test_conf();
        bad_conf
            .set("celeborn.worker.congestionControl.check.interval", "0ms")
            .unwrap();
        let source = Arc::new(WorkerSource::new(&bad_conf));
        assert!(CongestionController::new(
            Arc::clone(&source),
            5,
            &bad_conf,
            None,
            NoopMemoryUsageProvider::shared()
        )
        .is_err());

        let conf = make_test_conf();
        assert!(CongestionController::new(
            Arc::clone(&source),
            0,
            &conf,
            None,
            NoopMemoryUsageProvider::shared()
        )
        .is_err());

        let inst = CongestionController::initialize(
            source,
            5,
            &conf,
            None,
            NoopMemoryUsageProvider::shared(),
        )
        .expect("initialize singleton");
        assert!(Arc::ptr_eq(
            &inst,
            &CongestionController::instance().expect("singleton present")
        ));

        CongestionController::destroy();
        assert!(CongestionController::instance().is_none());
        assert!(inst.is_closed());
    }
}
