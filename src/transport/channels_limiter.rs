//! `ChannelsLimiter` read-pause backpressure controller.
//!
//! Mirrors `org.apache.celeborn.service.deploy.worker.memory.ChannelsLimiter`
//! and `MemoryManager.MemoryPressureListener` for async Tokio transport channels.
//!
//! Each transport module (`push`, `replicate`, etc.) owns a shareable
//! [`ChannelsLimiter`] instance. When worker memory usage crosses pressure
//! thresholds, `MemoryManager` notifies registered [`MemoryPressureListener`]
//! instances via [`on_pause`](ChannelsLimiter::on_pause),
//! [`on_resume`](ChannelsLimiter::on_resume), and
//! [`on_trim`](ChannelsLimiter::on_trim).
//!
//! Registered channels pause inbound reads (equivalent to Netty's
//! `channel.config().setAutoRead(false)`) while allowing outbound writes and
//! in-flight responses to continue draining. When memory pressure subsides,
//! paused channels are immediately woken to resume reading.

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use crate::common::conf::{transport_module, CelebornConf};
use crate::common::Result as CelebornResult;
use parking_lot::{Condvar, Mutex};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::{watch, Notify};
use tracing::{debug, info};

/// Case-insensitive wildcard module name that resumes every [`ChannelsLimiter`],
/// matching `moduleName.equalsIgnoreCase("all")` in Java `ChannelsLimiter`.
pub const ALL_MODULES: &str = "all";

/// Default wait interval after triggering channel cache trim (`1s`), matching
/// `celeborn.worker.monitor.memory.trimChannelWaitInterval`.
pub const DEFAULT_TRIM_WAIT_INTERVAL: Duration = Duration::from_secs(1);

// ---------------------------------------------------------------------------
// MemoryPressureListener
// ---------------------------------------------------------------------------

/// Listener notified by `MemoryManager` when worker memory pressure crosses
/// pause/resume thresholds or requests buffer-cache trimming.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.memory.MemoryManager.MemoryPressureListener`.
pub trait MemoryPressureListener: Send + Sync {
    /// Pause inbound channel reads for the given transport module (e.g. `"push"`, `"replicate"`).
    fn on_pause(&self, module_name: &str);

    /// Resume inbound channel reads for the given transport module, or for all modules
    /// when `module_name` matches [`ALL_MODULES`] case-insensitively.
    fn on_resume(&self, module_name: &str);

    /// Trigger per-channel buffer cache trimming when enabled.
    fn on_trim(&self);
}

// ---------------------------------------------------------------------------
// ChannelId
// ---------------------------------------------------------------------------

/// Unique identifier for a channel registered with a [`ChannelsLimiter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ChannelId(u64);

impl ChannelId {
    /// Returns the raw numeric identifier.
    #[inline]
    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

impl fmt::Display for ChannelId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "channel-{}", self.0)
    }
}

// ---------------------------------------------------------------------------
// Internal State
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TrimSignal {
    Idle,
    Trim(u64),
    Closed,
}

type TrimCallback = Arc<dyn Fn() + Send + Sync>;

enum TrimMode {
    None,
    Callback(TrimCallback),
    Async(watch::Sender<TrimSignal>),
}

struct ReadWaitState {
    auto_read: bool,
    wakers: Vec<Waker>,
}

struct ChannelEntry {
    id: ChannelId,
    /// Lock-free fast-path mirror of `read_wait.auto_read` (`true` = readable, `false` = paused).
    auto_read: AtomicBool,
    /// Synchronizes `auto_read` updates with waker registration.
    read_wait: Mutex<ReadWaitState>,
    /// Optional per-channel trim hook or async notification channel.
    trim: TrimMode,
    /// Trim round epoch awaiting completion from this channel (`0` = none pending).
    pending_trim_epoch: AtomicU64,
    /// Set to `true` under `trim_state` lock when the channel unregisters.
    unregistered: AtomicBool,
}

impl ChannelEntry {
    fn new(id: ChannelId, auto_read: bool, trim: TrimMode) -> Self {
        Self {
            id,
            auto_read: AtomicBool::new(auto_read),
            read_wait: Mutex::new(ReadWaitState {
                auto_read,
                wakers: Vec::new(),
            }),
            trim,
            pending_trim_epoch: AtomicU64::new(0),
            unregistered: AtomicBool::new(false),
        }
    }

    #[inline]
    fn is_auto_read(&self) -> bool {
        self.auto_read.load(Ordering::Acquire)
    }

    /// Updates `auto_read` and returns any wakers that must be woken outside locks.
    fn set_auto_read(&self, enabled: bool) -> Vec<Waker> {
        let mut guard = self.read_wait.lock();
        if guard.auto_read == enabled {
            return Vec::new();
        }
        guard.auto_read = enabled;
        self.auto_read.store(enabled, Ordering::Release);
        if enabled {
            std::mem::take(&mut guard.wakers)
        } else {
            Vec::new()
        }
    }

    /// Polls until `auto_read` is `true`, registering `cx.waker()` if currently paused.
    fn poll_read_ready(&self, cx: &mut Context<'_>) -> Poll<()> {
        if self.auto_read.load(Ordering::Acquire) {
            return Poll::Ready(());
        }
        let mut guard = self.read_wait.lock();
        if guard.auto_read {
            return Poll::Ready(());
        }
        if !guard.wakers.iter().any(|w| w.will_wake(cx.waker())) {
            guard.wakers.push(cx.waker().clone());
        }
        Poll::Pending
    }
}

struct LimiterState {
    paused: bool,
    channels: HashMap<ChannelId, Arc<ChannelEntry>>,
}

struct TrimState {
    epoch: u64,
    pending: usize,
}

struct LimiterInner {
    module_name: String,
    wait_trim_interval: Duration,
    allow_cache: bool,
    /// Lock-free fast-path mirror of `state.paused`.
    paused: AtomicBool,
    /// Synchronizes pause/resume transitions with channel registration/unregistration.
    state: Mutex<LimiterState>,
    /// Level-triggered broadcast of global pause state (`true` = paused, `false` = active).
    pause_tx: watch::Sender<bool>,
    /// Monotonic counter for channel IDs.
    next_channel_id: AtomicU64,
    /// Coordinates bounded trim wait rounds across sync and async callers.
    trim_state: Mutex<TrimState>,
    trim_condvar: Condvar,
    trim_notify: Notify,
    /// Operational counters for diagnostics and testing.
    pause_count: AtomicU64,
    resume_count: AtomicU64,
    trim_count: AtomicU64,
}

impl LimiterInner {
    fn register_channel_entry(
        self: &Arc<Self>,
        trim: TrimMode,
    ) -> (ChannelRegistration, Arc<ChannelEntry>) {
        let id = ChannelId(self.next_channel_id.fetch_add(1, Ordering::Relaxed) + 1);
        let entry = {
            // Atomically observe `paused` and insert the channel under the same lock,
            // preventing any race with concurrent `pause_all_channels` / `resume_all_channels`.
            let mut guard = self.state.lock();
            let auto_read = !guard.paused;
            let entry = Arc::new(ChannelEntry::new(id, auto_read, trim));
            guard.channels.insert(id, Arc::clone(&entry));
            entry
        };
        let reg = ChannelRegistration {
            inner: Arc::clone(self),
            entry: Arc::clone(&entry),
            active: true,
        };
        (reg, entry)
    }

    fn unregister_channel_entry(&self, entry: &Arc<ChannelEntry>) {
        let wakers = {
            let mut guard = self.state.lock();
            guard.channels.remove(&entry.id);
            // Mirror Netty `handlerRemoved`: restore `autoRead = true` before leaving.
            entry.set_auto_read(true)
        };
        for waker in wakers {
            waker.wake();
        }

        // Mark unregistered and complete any pending trim obligation for this channel
        // so `on_trim` / `on_trim_async` never stalls on a closed connection.
        let mut should_notify = false;
        {
            let mut trim_guard = self.trim_state.lock();
            entry.unregistered.store(true, Ordering::Release);
            if let TrimMode::Async(ref tx) = entry.trim {
                let _ = tx.send(TrimSignal::Closed);
            }
            let prev_epoch = entry.pending_trim_epoch.swap(0, Ordering::AcqRel);
            if prev_epoch != 0 && prev_epoch == trim_guard.epoch && trim_guard.pending > 0 {
                trim_guard.pending -= 1;
                if trim_guard.pending == 0 {
                    should_notify = true;
                }
            }
        }
        if should_notify {
            self.trim_condvar.notify_all();
            self.trim_notify.notify_waiters();
        }
    }

    fn ack_channel_trim(&self, entry: &ChannelEntry, epoch: u64) {
        if epoch == 0 {
            return;
        }
        if entry
            .pending_trim_epoch
            .compare_exchange(epoch, 0, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }

        let mut should_notify = false;
        {
            let mut trim_guard = self.trim_state.lock();
            if trim_guard.epoch == epoch && trim_guard.pending > 0 {
                trim_guard.pending -= 1;
                if trim_guard.pending == 0 {
                    should_notify = true;
                }
            }
        }
        if should_notify {
            self.trim_condvar.notify_all();
            self.trim_notify.notify_waiters();
        }
    }

    fn pause_all_channels(&self) {
        let active_count = {
            let mut guard = self.state.lock();
            guard.paused = true;
            self.paused.store(true, Ordering::Release);
            for channel in guard.channels.values() {
                if channel.is_auto_read() {
                    let _ = channel.set_auto_read(false);
                }
            }
            guard.channels.len()
        };
        self.pause_count.fetch_add(1, Ordering::Relaxed);
        self.pause_tx.send_if_modified(|paused| {
            if !*paused {
                *paused = true;
                true
            } else {
                false
            }
        });
        debug!(
            module = %self.module_name,
            active_channels = active_count,
            "Paused inbound reads on channels"
        );
    }

    fn resume_all_channels(&self) {
        let (wakers, active_count) = {
            let mut guard = self.state.lock();
            guard.paused = false;
            self.paused.store(false, Ordering::Release);
            let mut all_wakers = Vec::new();
            for channel in guard.channels.values() {
                if !channel.is_auto_read() {
                    all_wakers.extend(channel.set_auto_read(true));
                }
            }
            (all_wakers, guard.channels.len())
        };
        self.resume_count.fetch_add(1, Ordering::Relaxed);
        self.pause_tx.send_if_modified(|paused| {
            if *paused {
                *paused = false;
                true
            } else {
                false
            }
        });
        for waker in wakers {
            waker.wake();
        }
        debug!(
            module = %self.module_name,
            active_channels = active_count,
            "Resumed inbound reads on channels"
        );
    }

    fn start_trim_round(&self) -> Option<u64> {
        if !self.allow_cache {
            return None;
        }
        self.trim_count.fetch_add(1, Ordering::Relaxed);

        let snapshot: Vec<Arc<ChannelEntry>> = {
            let guard = self.state.lock();
            guard.channels.values().cloned().collect()
        };

        let mut callbacks: Vec<TrimCallback> = Vec::new();
        let epoch = {
            let mut trim_guard = self.trim_state.lock();
            let mut next_epoch = trim_guard.epoch.wrapping_add(1);
            if next_epoch == 0 {
                next_epoch = 1;
            }
            trim_guard.epoch = next_epoch;
            trim_guard.pending = 0;

            for channel in &snapshot {
                if channel.unregistered.load(Ordering::Acquire) {
                    continue;
                }
                match &channel.trim {
                    TrimMode::None => {}
                    TrimMode::Callback(cb) => callbacks.push(Arc::clone(cb)),
                    TrimMode::Async(tx) => {
                        channel
                            .pending_trim_epoch
                            .store(next_epoch, Ordering::Release);
                        trim_guard.pending += 1;
                        let _ = tx.send(TrimSignal::Trim(next_epoch));
                    }
                }
            }
            next_epoch
        };

        // Wake any prior superseded trim round waiters so they observe the epoch change.
        self.trim_condvar.notify_all();
        self.trim_notify.notify_waiters();

        // Execute synchronous channel trim callbacks outside all locks.
        for cb in callbacks {
            cb();
        }

        Some(epoch)
    }
}

// ---------------------------------------------------------------------------
// ChannelsLimiter
// ---------------------------------------------------------------------------

/// Shareable read-pause backpressure controller for a single transport module
/// (typically `"push"` or `"replicate"`).
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.memory.ChannelsLimiter`.
/// Cloning a [`ChannelsLimiter`] is cheap (`Arc` clone) and shares the same
/// channel registry and pause state between transport servers and memory
/// pressure listeners.
#[derive(Clone)]
pub struct ChannelsLimiter {
    inner: Arc<LimiterInner>,
}

impl fmt::Debug for ChannelsLimiter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ChannelsLimiter")
            .field("module_name", &self.inner.module_name)
            .field("paused", &self.is_paused())
            .field("active_channels", &self.active_channel_count())
            .field("wait_trim_interval", &self.inner.wait_trim_interval)
            .field("allow_cache", &self.inner.allow_cache)
            .finish()
    }
}

impl ChannelsLimiter {
    /// Creates a new [`ChannelsLimiter`] for `module_name` with explicit settings.
    pub fn new(
        module_name: impl Into<String>,
        wait_trim_interval: Duration,
        allow_cache: bool,
    ) -> Self {
        let (pause_tx, _pause_rx) = watch::channel(false);
        Self {
            inner: Arc::new(LimiterInner {
                module_name: module_name.into(),
                wait_trim_interval,
                allow_cache,
                paused: AtomicBool::new(false),
                state: Mutex::new(LimiterState {
                    paused: false,
                    channels: HashMap::new(),
                }),
                pause_tx,
                next_channel_id: AtomicU64::new(0),
                trim_state: Mutex::new(TrimState {
                    epoch: 0,
                    pending: 0,
                }),
                trim_condvar: Condvar::new(),
                trim_notify: Notify::new(),
                pause_count: AtomicU64::new(0),
                resume_count: AtomicU64::new(0),
                trim_count: AtomicU64::new(0),
            }),
        }
    }

    /// Creates a new [`ChannelsLimiter`] configured from [`CelebornConf`].
    ///
    /// Reads:
    /// - `celeborn.worker.monitor.memory.trimChannelWaitInterval`
    /// - `celeborn.network.memory.allocator.allowCache`
    pub fn from_conf(module_name: impl Into<String>, conf: &CelebornConf) -> CelebornResult<Self> {
        let wait_ms = conf.worker_direct_memory_trim_channel_wait_interval()?;
        let allow_cache = conf.network_memory_allocator_allow_cache()?;
        let wait_interval = Duration::from_millis(wait_ms.max(0) as u64);
        Ok(Self::new(module_name, wait_interval, allow_cache))
    }

    /// Convenience constructor for the `"push"` transport module.
    pub fn push(conf: &CelebornConf) -> CelebornResult<Self> {
        Self::from_conf(transport_module::PUSH_MODULE, conf)
    }

    /// Convenience constructor for the `"replicate"` transport module.
    pub fn replicate(conf: &CelebornConf) -> CelebornResult<Self> {
        Self::from_conf(transport_module::REPLICATE_MODULE, conf)
    }

    /// Returns the transport module name owned by this limiter (e.g. `"push"`, `"replicate"`).
    #[inline]
    pub fn module_name(&self) -> &str {
        &self.inner.module_name
    }

    /// Returns `true` if reads are currently paused for this module.
    #[inline]
    pub fn is_paused(&self) -> bool {
        self.inner.paused.load(Ordering::Acquire)
    }

    /// Returns the configured maximum wait interval for cache-trim rounds.
    #[inline]
    pub fn wait_trim_interval(&self) -> Duration {
        self.inner.wait_trim_interval
    }

    /// Returns whether per-channel cache trimming is enabled.
    #[inline]
    pub fn allow_cache(&self) -> bool {
        self.inner.allow_cache
    }

    /// Returns the number of currently registered channels.
    pub fn active_channel_count(&self) -> usize {
        self.inner.state.lock().channels.len()
    }

    /// Returns the number of currently registered channels whose reads are paused.
    pub fn paused_channel_count(&self) -> usize {
        self.inner
            .state
            .lock()
            .channels
            .values()
            .filter(|c| !c.is_auto_read())
            .count()
    }

    /// Returns the number of channels that have not yet acknowledged the active trim round.
    pub fn need_trim_channels(&self) -> usize {
        self.inner.trim_state.lock().pending
    }

    /// Returns the total number of times pause was triggered on this limiter.
    #[inline]
    pub fn pause_count(&self) -> u64 {
        self.inner.pause_count.load(Ordering::Relaxed)
    }

    /// Returns the total number of times resume was triggered on this limiter.
    #[inline]
    pub fn resume_count(&self) -> u64 {
        self.inner.resume_count.load(Ordering::Relaxed)
    }

    /// Returns the total number of cache-trim rounds initiated on this limiter.
    #[inline]
    pub fn trim_count(&self) -> u64 {
        self.inner.trim_count.load(Ordering::Relaxed)
    }

    /// Subscribes to level-triggered pause state updates (`true` = paused, `false` = readable).
    pub fn subscribe_pause_state(&self) -> watch::Receiver<bool> {
        self.inner.pause_tx.subscribe()
    }

    /// Waits until inbound reads are permitted on this limiter.
    ///
    /// Returns immediately without allocating or locking when not paused.
    pub async fn wait_readable(&self) {
        if !self.is_paused() {
            return;
        }
        let mut rx = self.inner.pause_tx.subscribe();
        let _ = rx.wait_for(|paused| !*paused).await;
    }

    /// Registers a channel with this limiter (equivalent to Netty `handlerAdded`).
    ///
    /// If the limiter is currently paused, the returned [`ChannelRegistration`]
    /// atomically starts with `is_auto_read() == false`. Dropping the registration
    /// automatically unregisters the channel (equivalent to Netty `handlerRemoved`).
    pub fn register_channel(&self) -> ChannelRegistration {
        let (reg, _) = self.inner.register_channel_entry(TrimMode::None);
        reg
    }

    /// Registers a channel with a synchronous callback executed during `on_trim`
    /// when `allow_cache` is enabled.
    pub fn register_channel_with_trim_callback<F>(&self, on_trim: F) -> ChannelRegistration
    where
        F: Fn() + Send + Sync + 'static,
    {
        let (reg, _) = self
            .inner
            .register_channel_entry(TrimMode::Callback(Arc::new(on_trim)));
        reg
    }

    /// Registers a channel that receives asynchronous cache-trim notifications
    /// via the returned [`TrimReceiver`].
    ///
    /// Equivalent to Netty's `fireUserEventTriggered(new TrimCache())` dispatch.
    pub fn register_channel_with_async_trim(&self) -> (ChannelRegistration, TrimReceiver) {
        let (tx, rx) = watch::channel(TrimSignal::Idle);
        let (reg, entry) = self.inner.register_channel_entry(TrimMode::Async(tx));
        let receiver = TrimReceiver {
            inner: Arc::clone(&self.inner),
            channel: entry,
            rx,
            last_seen_epoch: 0,
        };
        (reg, receiver)
    }

    /// Wraps an async I/O stream with read-pause backpressure managed by this limiter.
    ///
    /// Inbound [`AsyncRead`] operations pause while the limiter is paused, while
    /// outbound [`AsyncWrite`] operations pass through unimpeded.
    pub fn wrap_stream<S>(&self, stream: S) -> LimitedStream<S> {
        LimitedStream::new(stream, self.register_channel())
    }

    /// Wraps an async I/O stream with read-pause backpressure and a synchronous trim callback.
    pub fn wrap_stream_with_trim_callback<S, F>(&self, stream: S, on_trim: F) -> LimitedStream<S>
    where
        F: Fn() + Send + Sync + 'static,
    {
        LimitedStream::new(stream, self.register_channel_with_trim_callback(on_trim))
    }

    /// Wraps an async I/O stream with read-pause backpressure and an async [`TrimReceiver`].
    pub fn wrap_stream_with_async_trim<S>(&self, stream: S) -> (LimitedStream<S>, TrimReceiver) {
        let (reg, trim_rx) = self.register_channel_with_async_trim();
        (LimitedStream::new(stream, reg), trim_rx)
    }

    /// Unconditionally pauses inbound reads on all channels registered with this limiter.
    pub fn pause_all_channels(&self) {
        self.inner.pause_all_channels();
    }

    /// Unconditionally resumes inbound reads on all channels registered with this limiter.
    pub fn resume_all_channels(&self) {
        self.inner.resume_all_channels();
    }

    /// Handles a memory-pressure pause notification for `module_name`.
    ///
    /// Only pauses if `module_name == self.module_name()`.
    pub fn on_pause(&self, module_name: &str) {
        if self.inner.module_name == module_name {
            info!("{} channels pause read.", self.inner.module_name);
            self.pause_all_channels();
        }
    }

    /// Handles a memory-pressure resume notification for `module_name`.
    ///
    /// Resumes if `module_name` matches `"all"` (case-insensitive) or equals
    /// `self.module_name()`.
    pub fn on_resume(&self, module_name: &str) {
        if module_name.eq_ignore_ascii_case(ALL_MODULES) || self.inner.module_name == module_name {
            info!("{} channels resume read.", self.inner.module_name);
            self.resume_all_channels();
        }
    }

    /// Triggers per-channel buffer cache trimming synchronously when `allow_cache`
    /// is enabled, waiting up to [`wait_trim_interval`](Self::wait_trim_interval)
    /// for async-trim channels to acknowledge completion.
    pub fn on_trim(&self) {
        let Some(epoch) = self.inner.start_trim_round() else {
            return;
        };
        if self.inner.wait_trim_interval.is_zero() {
            return;
        }
        let deadline = Instant::now() + self.inner.wait_trim_interval;
        let mut guard = self.inner.trim_state.lock();
        while guard.epoch == epoch && guard.pending > 0 {
            let result = self.inner.trim_condvar.wait_until(&mut guard, deadline);
            if result.timed_out() {
                debug!(
                    module = %self.inner.module_name,
                    pending = guard.pending,
                    wait_ms = self.inner.wait_trim_interval.as_millis(),
                    "Channel cache trim wait interval elapsed with pending channels"
                );
                break;
            }
        }
    }

    /// Async-friendly equivalent of [`on_trim`](Self::on_trim) that awaits channel
    /// trim acknowledgements without blocking a Tokio worker thread.
    pub async fn on_trim_async(&self) {
        let Some(epoch) = self.inner.start_trim_round() else {
            return;
        };
        if self.inner.wait_trim_interval.is_zero() {
            return;
        }
        let deadline = tokio::time::Instant::now() + self.inner.wait_trim_interval;
        loop {
            let notified = self.inner.trim_notify.notified();
            tokio::pin!(notified);
            // Register waiter before checking state to eliminate missed notifications.
            notified.as_mut().enable();
            {
                let guard = self.inner.trim_state.lock();
                if guard.epoch != epoch || guard.pending == 0 {
                    break;
                }
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                let pending = self.inner.trim_state.lock().pending;
                debug!(
                    module = %self.inner.module_name,
                    pending,
                    wait_ms = self.inner.wait_trim_interval.as_millis(),
                    "Async channel cache trim wait interval elapsed with pending channels"
                );
                break;
            }
        }
    }
}

impl MemoryPressureListener for ChannelsLimiter {
    fn on_pause(&self, module_name: &str) {
        ChannelsLimiter::on_pause(self, module_name);
    }

    fn on_resume(&self, module_name: &str) {
        ChannelsLimiter::on_resume(self, module_name);
    }

    fn on_trim(&self) {
        ChannelsLimiter::on_trim(self);
    }
}

// ---------------------------------------------------------------------------
// ChannelRegistration & WaitReadable
// ---------------------------------------------------------------------------

/// RAII handle representing a channel registered with a [`ChannelsLimiter`].
///
/// Mirrors the lifecycle of Netty's `handlerAdded` / `handlerRemoved` hooks on
/// `ChannelsLimiter`. Dropping the handle restores `auto_read = true`, removes
/// the channel from the limiter, and completes any outstanding trim wait.
pub struct ChannelRegistration {
    inner: Arc<LimiterInner>,
    entry: Arc<ChannelEntry>,
    active: bool,
}

impl fmt::Debug for ChannelRegistration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ChannelRegistration")
            .field("id", &self.entry.id)
            .field("module_name", &self.inner.module_name)
            .field("auto_read", &self.is_auto_read())
            .field("active", &self.active)
            .finish()
    }
}

impl ChannelRegistration {
    /// Returns the unique [`ChannelId`] assigned by the limiter.
    #[inline]
    pub fn id(&self) -> ChannelId {
        self.entry.id
    }

    /// Returns the transport module name of the owning [`ChannelsLimiter`].
    #[inline]
    pub fn module_name(&self) -> &str {
        &self.inner.module_name
    }

    /// Returns `true` if inbound reads are currently enabled for this channel
    /// (mirrors Netty's `channel.config().isAutoRead()`).
    #[inline]
    pub fn is_auto_read(&self) -> bool {
        self.entry.is_auto_read()
    }

    /// Returns `true` if inbound reads are currently paused for this channel.
    #[inline]
    pub fn is_paused(&self) -> bool {
        !self.is_auto_read()
    }

    /// Polls whether this channel is currently allowed to read.
    ///
    /// Returns `Poll::Ready(())` immediately on the lock-free fast path when
    /// `is_auto_read()` is `true`; otherwise registers `cx.waker()` to be woken
    /// when reads resume or the channel unregisters.
    #[inline]
    pub fn poll_read_ready(&self, cx: &mut Context<'_>) -> Poll<()> {
        self.entry.poll_read_ready(cx)
    }

    /// Returns a future that resolves as soon as inbound reads are enabled for
    /// this channel.
    #[inline]
    pub fn wait_readable(&self) -> WaitReadable<'_> {
        WaitReadable { registration: self }
    }

    /// Explicitly unregisters the channel from the limiter (same effect as `Drop`).
    pub fn unregister(mut self) {
        self.unregister_inner();
    }

    fn unregister_inner(&mut self) {
        if self.active {
            self.active = false;
            self.inner.unregister_channel_entry(&self.entry);
        }
    }
}

impl Drop for ChannelRegistration {
    fn drop(&mut self) {
        self.unregister_inner();
    }
}

/// Future returned by [`ChannelRegistration::wait_readable`].
pub struct WaitReadable<'a> {
    registration: &'a ChannelRegistration,
}

impl Future for WaitReadable<'_> {
    type Output = ();

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.registration.poll_read_ready(cx)
    }
}

// ---------------------------------------------------------------------------
// TrimReceiver & TrimGuard
// ---------------------------------------------------------------------------

/// Receiver for per-channel asynchronous cache-trim events.
pub struct TrimReceiver {
    inner: Arc<LimiterInner>,
    channel: Arc<ChannelEntry>,
    rx: watch::Receiver<TrimSignal>,
    last_seen_epoch: u64,
}

impl fmt::Debug for TrimReceiver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TrimReceiver")
            .field("channel_id", &self.channel.id)
            .field("last_seen_epoch", &self.last_seen_epoch)
            .finish()
    }
}

impl TrimReceiver {
    /// Waits for the next cache-trim notification, returning `None` once the
    /// associated [`ChannelRegistration`] is unregistered/dropped.
    pub async fn wait_trim(&mut self) -> Option<TrimGuard> {
        let last = self.last_seen_epoch;
        let result = self
            .rx
            .wait_for(|signal| match *signal {
                TrimSignal::Idle => false,
                TrimSignal::Trim(epoch) => epoch != last,
                TrimSignal::Closed => true,
            })
            .await;

        match result {
            Ok(signal) => match *signal {
                TrimSignal::Trim(epoch) => {
                    self.last_seen_epoch = epoch;
                    Some(TrimGuard {
                        inner: Arc::clone(&self.inner),
                        channel: Arc::clone(&self.channel),
                        epoch,
                        completed: false,
                    })
                }
                TrimSignal::Closed | TrimSignal::Idle => None,
            },
            Err(_) => None,
        }
    }

    /// Non-blocking check for a pending cache-trim notification.
    pub fn try_recv_trim(&mut self) -> Option<TrimGuard> {
        let signal = *self.rx.borrow_and_update();
        match signal {
            TrimSignal::Trim(epoch) if epoch != self.last_seen_epoch => {
                self.last_seen_epoch = epoch;
                Some(TrimGuard {
                    inner: Arc::clone(&self.inner),
                    channel: Arc::clone(&self.channel),
                    epoch,
                    completed: false,
                })
            }
            _ => None,
        }
    }
}

/// RAII acknowledgement guard for a per-channel cache-trim request.
///
/// Calling [`complete`](Self::complete) or dropping this guard decrements the
/// limiter's pending trim count and wakes any waiting `on_trim` / `on_trim_async`
/// call once all channels finish trimming.
pub struct TrimGuard {
    inner: Arc<LimiterInner>,
    channel: Arc<ChannelEntry>,
    epoch: u64,
    completed: bool,
}

impl fmt::Debug for TrimGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TrimGuard")
            .field("channel_id", &self.channel.id)
            .field("epoch", &self.epoch)
            .field("completed", &self.completed)
            .finish()
    }
}

impl TrimGuard {
    /// Returns the trim round epoch associated with this notification.
    #[inline]
    pub const fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Marks the channel's cache trim as complete (also invoked automatically on `Drop`).
    pub fn complete(mut self) {
        self.complete_inner();
    }

    fn complete_inner(&mut self) {
        if !self.completed {
            self.completed = true;
            self.inner.ack_channel_trim(&self.channel, self.epoch);
        }
    }
}

impl Drop for TrimGuard {
    fn drop(&mut self) {
        self.complete_inner();
    }
}

// ---------------------------------------------------------------------------
// LimitedStream
// ---------------------------------------------------------------------------

/// Async stream wrapper applying [`ChannelsLimiter`] read-pause backpressure.
///
/// While paused, [`AsyncRead::poll_read`] returns `Poll::Pending` without
/// draining bytes from the underlying socket (letting TCP flow control apply
/// backpressure to peers), while [`AsyncWrite`] passes straight through so
/// responses and heartbeats continue flowing.
#[derive(Debug)]
pub struct LimitedStream<S> {
    inner: S,
    registration: ChannelRegistration,
}

impl<S> LimitedStream<S> {
    /// Wraps `inner` with the given [`ChannelRegistration`].
    pub fn new(inner: S, registration: ChannelRegistration) -> Self {
        Self {
            inner,
            registration,
        }
    }

    /// Returns a shared reference to the underlying stream.
    #[inline]
    pub fn get_ref(&self) -> &S {
        &self.inner
    }

    /// Returns a mutable reference to the underlying stream.
    #[inline]
    pub fn get_mut(&mut self) -> &mut S {
        &mut self.inner
    }

    /// Returns a reference to the channel's [`ChannelRegistration`].
    #[inline]
    pub fn registration(&self) -> &ChannelRegistration {
        &self.registration
    }

    /// Returns `true` if inbound reads are currently enabled.
    #[inline]
    pub fn is_auto_read(&self) -> bool {
        self.registration.is_auto_read()
    }

    /// Returns `true` if inbound reads are currently paused.
    #[inline]
    pub fn is_paused(&self) -> bool {
        self.registration.is_paused()
    }

    /// Unwraps the underlying stream and unregisters the channel from the limiter.
    pub fn into_inner(self) -> S {
        self.inner
    }

    /// Splits the wrapper into its underlying stream and [`ChannelRegistration`].
    pub fn into_parts(self) -> (S, ChannelRegistration) {
        (self.inner, self.registration)
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for LimitedStream<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.registration.poll_read_ready(cx).is_pending() {
            return Poll::Pending;
        }
        Pin::new(&mut this.inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for LimitedStream<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }
}

// ---------------------------------------------------------------------------
// ChannelsLimiterRegistry
// ---------------------------------------------------------------------------

/// Coordinates multiple per-module [`ChannelsLimiter`] instances (e.g. `push`
/// and `replicate`) behind a single [`MemoryPressureListener`].
#[derive(Debug, Default, Clone)]
pub struct ChannelsLimiterRegistry {
    limiters: Arc<Mutex<HashMap<String, ChannelsLimiter>>>,
}

impl ChannelsLimiterRegistry {
    /// Creates an empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a registry pre-populated with both `push` and `replicate` limiters
    /// configured from [`CelebornConf`].
    pub fn for_worker(conf: &CelebornConf) -> CelebornResult<Self> {
        let registry = Self::new();
        registry.register(ChannelsLimiter::push(conf)?);
        registry.register(ChannelsLimiter::replicate(conf)?);
        Ok(registry)
    }

    /// Registers a [`ChannelsLimiter`] keyed by its [`module_name`](ChannelsLimiter::module_name).
    pub fn register(&self, limiter: ChannelsLimiter) -> Option<ChannelsLimiter> {
        self.limiters
            .lock()
            .insert(limiter.module_name().to_string(), limiter)
    }

    /// Looks up the [`ChannelsLimiter`] for `module_name`.
    pub fn get(&self, module_name: &str) -> Option<ChannelsLimiter> {
        self.limiters.lock().get(module_name).cloned()
    }

    /// Returns the `"push"` limiter, if registered.
    pub fn push_limiter(&self) -> Option<ChannelsLimiter> {
        self.get(transport_module::PUSH_MODULE)
    }

    /// Returns the `"replicate"` limiter, if registered.
    pub fn replicate_limiter(&self) -> Option<ChannelsLimiter> {
        self.get(transport_module::REPLICATE_MODULE)
    }

    /// Returns a snapshot of all registered limiters.
    pub fn limiters(&self) -> Vec<ChannelsLimiter> {
        self.limiters.lock().values().cloned().collect()
    }

    /// Triggers async cache trim across all registered limiters.
    pub async fn on_trim_async(&self) {
        let snapshot = self.limiters();
        for limiter in snapshot {
            limiter.on_trim_async().await;
        }
    }
}

impl MemoryPressureListener for ChannelsLimiterRegistry {
    fn on_pause(&self, module_name: &str) {
        for limiter in self.limiters() {
            limiter.on_pause(module_name);
        }
    }

    fn on_resume(&self, module_name: &str) {
        for limiter in self.limiters() {
            limiter.on_resume(module_name);
        }
    }

    fn on_trim(&self) {
        for limiter in self.limiters() {
            limiter.on_trim();
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::time::timeout;

    fn make_conf(trim_wait: &str, allow_cache: bool) -> CelebornConf {
        let conf = CelebornConf::new();
        conf.set(
            "celeborn.worker.monitor.memory.trimChannelWaitInterval",
            trim_wait,
        )
        .unwrap();
        conf.set(
            "celeborn.network.memory.allocator.allowCache",
            if allow_cache { "true" } else { "false" },
        )
        .unwrap();
        conf
    }

    #[test]
    fn from_conf_reads_defaults_and_overrides() {
        let default_conf = CelebornConf::new();
        let limiter = ChannelsLimiter::push(&default_conf).unwrap();
        assert_eq!(limiter.module_name(), transport_module::PUSH_MODULE);
        assert_eq!(limiter.wait_trim_interval(), DEFAULT_TRIM_WAIT_INTERVAL);
        assert!(!limiter.allow_cache());
        assert!(!limiter.is_paused());
        assert_eq!(limiter.active_channel_count(), 0);

        let custom_conf = make_conf("250ms", true);
        let rep = ChannelsLimiter::replicate(&custom_conf).unwrap();
        assert_eq!(rep.module_name(), transport_module::REPLICATE_MODULE);
        assert_eq!(rep.wait_trim_interval(), Duration::from_millis(250));
        assert!(rep.allow_cache());
    }

    #[test]
    fn module_scoped_pause_resume_and_all_wildcard() {
        let conf = CelebornConf::new();
        let registry = ChannelsLimiterRegistry::for_worker(&conf).unwrap();
        let push = registry.push_limiter().unwrap();
        let replicate = registry.replicate_limiter().unwrap();

        let push_ch = push.register_channel();
        let rep_ch = replicate.register_channel();

        assert!(push_ch.is_auto_read());
        assert!(rep_ch.is_auto_read());

        // NONE_PAUSED -> PUSH_PAUSED: only push pauses.
        registry.on_pause(transport_module::PUSH_MODULE);
        assert!(push.is_paused());
        assert!(push_ch.is_paused());
        assert!(!replicate.is_paused());
        assert!(rep_ch.is_auto_read());

        // PUSH_PAUSED -> PUSH_AND_REPLICATE_PAUSED: both paused.
        registry.on_pause(transport_module::PUSH_MODULE);
        registry.on_pause(transport_module::REPLICATE_MODULE);
        assert!(push.is_paused());
        assert!(push_ch.is_paused());
        assert!(replicate.is_paused());
        assert!(rep_ch.is_paused());

        // PUSH_AND_REPLICATE_PAUSED -> PUSH_PAUSED: only replicate resumes.
        registry.on_resume(transport_module::REPLICATE_MODULE);
        assert!(push.is_paused());
        assert!(push_ch.is_paused());
        assert!(!replicate.is_paused());
        assert!(rep_ch.is_auto_read());

        // Pause replicate again, then verify case-insensitive "ALL" resumes both.
        registry.on_pause(transport_module::REPLICATE_MODULE);
        assert!(push.is_paused());
        assert!(replicate.is_paused());

        registry.on_resume("ALL");
        assert!(!push.is_paused());
        assert!(push_ch.is_auto_read());
        assert!(!replicate.is_paused());
        assert!(rep_ch.is_auto_read());

        // Pause via "all" is intentionally a no-op (matching Java exact match on onPause).
        registry.on_pause("all");
        assert!(!push.is_paused());
        assert!(!replicate.is_paused());
    }

    #[test]
    fn channel_added_while_paused_starts_paused_and_restores_on_drop() {
        let limiter = ChannelsLimiter::new("push", Duration::from_millis(100), false);
        limiter.on_pause("push");

        let ch1 = limiter.register_channel();
        assert!(ch1.is_paused());
        assert!(!ch1.is_auto_read());
        assert_eq!(limiter.active_channel_count(), 1);
        assert_eq!(limiter.paused_channel_count(), 1);

        // Keep an Arc clone of the underlying entry via LimitedStream check?
        // Dropping ch1 unregisters it and clears paused channel count.
        let ch2 = limiter.register_channel();
        assert_eq!(limiter.active_channel_count(), 2);
        assert_eq!(limiter.paused_channel_count(), 2);

        drop(ch1);
        assert_eq!(limiter.active_channel_count(), 1);
        assert_eq!(limiter.paused_channel_count(), 1);

        limiter.on_resume("push");
        assert!(ch2.is_auto_read());
        assert_eq!(limiter.paused_channel_count(), 0);

        ch2.unregister();
        assert_eq!(limiter.active_channel_count(), 0);
    }

    #[tokio::test]
    async fn wait_readable_blocks_while_paused_and_wakes_on_resume() {
        let limiter = ChannelsLimiter::new("push", Duration::from_millis(100), false);
        let ch = limiter.register_channel();

        // Fast path when not paused.
        timeout(Duration::from_millis(50), ch.wait_readable())
            .await
            .expect("unpaused channel must be immediately readable");
        timeout(Duration::from_millis(50), limiter.wait_readable())
            .await
            .expect("unpaused limiter must be immediately readable");

        // Pause and verify wait_readable stays pending.
        limiter.on_pause("push");
        assert!(timeout(Duration::from_millis(30), ch.wait_readable())
            .await
            .is_err());

        let limiter_for_task = limiter.clone();
        let wake_task = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(25)).await;
            limiter_for_task.on_resume("push");
        });

        timeout(Duration::from_millis(500), ch.wait_readable())
            .await
            .expect("channel must wake promptly on resume");
        wake_task.await.unwrap();
    }

    #[tokio::test]
    async fn limited_stream_pauses_reads_while_allowing_writes() {
        let limiter = ChannelsLimiter::new("push", Duration::from_millis(100), false);
        let (client, server) = tokio::io::duplex(1024);
        let mut limited_server = limiter.wrap_stream(server);
        let (mut client_read, mut client_write) = tokio::io::split(client);

        // Pause inbound reads on server.
        limiter.on_pause("push");
        assert!(limited_server.is_paused());

        // Client writes data to server, but server read must stay paused.
        client_write.write_all(b"hello-push").await.unwrap();
        let mut buf = [0u8; 16];
        assert!(
            timeout(Duration::from_millis(30), limited_server.read(&mut buf))
                .await
                .is_err()
        );

        // Outbound writes from server to client must STILL succeed while inbound reads are paused.
        limited_server.write_all(b"ack-ok").await.unwrap();
        limited_server.flush().await.unwrap();
        let mut ack = [0u8; 6];
        timeout(Duration::from_millis(200), client_read.read_exact(&mut ack))
            .await
            .expect("outbound write should not be blocked by read pause")
            .unwrap();
        assert_eq!(&ack, b"ack-ok");

        // Resume reads and verify buffered inbound bytes are read immediately.
        let limiter_resume = limiter.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            limiter_resume.on_resume("push");
        });

        let n = timeout(Duration::from_millis(500), limited_server.read(&mut buf))
            .await
            .expect("inbound read must resume after on_resume")
            .unwrap();
        assert_eq!(&buf[..n], b"hello-push");

        // Dropping LimitedStream unregisters channel cleanly.
        drop(limited_server);
        assert_eq!(limiter.active_channel_count(), 0);
    }

    #[tokio::test]
    async fn limited_stream_over_real_tcp_pauses_and_resumes() {
        let limiter = ChannelsLimiter::new("replicate", Duration::from_millis(100), false);
        let listener = crate::transport::test_net::TestListener::bind_local().unwrap();
        let addr = listener.local_addr().unwrap();

        let connect_fut = crate::transport::test_net::TestStream::connect(addr);
        let accept_fut = listener.accept();
        let (client_res, accept_res) = tokio::join!(connect_fut, accept_fut);
        let mut client = client_res.unwrap();
        let (server_stream, _) = accept_res.unwrap();

        let mut limited = limiter.wrap_stream(server_stream);
        limiter.on_pause("replicate");

        client.write_all(b"block-payload").await.unwrap();
        let mut recv_buf = [0u8; 13];
        assert!(
            timeout(Duration::from_millis(30), limited.read_exact(&mut recv_buf))
                .await
                .is_err()
        );

        limiter.on_resume("replicate");
        timeout(
            Duration::from_millis(500),
            limited.read_exact(&mut recv_buf),
        )
        .await
        .expect("TCP read should resume after on_resume")
        .unwrap();
        assert_eq!(&recv_buf, b"block-payload");
    }

    #[test]
    fn on_trim_respects_allow_cache_and_invokes_sync_callbacks() {
        let disabled = ChannelsLimiter::new("push", Duration::from_millis(100), false);
        let called_disabled = Arc::new(AtomicUsize::new(0));
        let c1 = Arc::clone(&called_disabled);
        let _ch_disabled = disabled.register_channel_with_trim_callback(move || {
            c1.fetch_add(1, Ordering::SeqCst);
        });
        disabled.on_trim();
        assert_eq!(called_disabled.load(Ordering::SeqCst), 0);
        assert_eq!(disabled.trim_count(), 0);

        let enabled = ChannelsLimiter::new("push", Duration::from_millis(200), true);
        let called_enabled = Arc::new(AtomicUsize::new(0));
        let c2 = Arc::clone(&called_enabled);
        let c3 = Arc::clone(&called_enabled);
        let _ch1 = enabled.register_channel_with_trim_callback(move || {
            c2.fetch_add(1, Ordering::SeqCst);
        });
        let _ch2 = enabled.register_channel_with_trim_callback(move || {
            c3.fetch_add(1, Ordering::SeqCst);
        });

        enabled.on_trim();
        assert_eq!(called_enabled.load(Ordering::SeqCst), 2);
        assert_eq!(enabled.trim_count(), 1);
        assert_eq!(enabled.need_trim_channels(), 0);
    }

    #[tokio::test]
    async fn async_trim_waits_for_acknowledgement_and_wakes_on_drop_or_timeout() {
        // 1. Prompt acknowledgement finishes well before wait_trim_interval.
        let limiter = ChannelsLimiter::new("push", Duration::from_secs(2), true);
        let (_reg, mut trim_rx) = limiter.register_channel_with_async_trim();

        let worker = tokio::spawn(async move {
            let guard = trim_rx
                .wait_trim()
                .await
                .expect("should receive trim event");
            assert_eq!(guard.epoch(), 1);
            tokio::time::sleep(Duration::from_millis(15)).await;
            guard.complete();
        });

        let start = Instant::now();
        limiter.on_trim_async().await;
        assert!(
            start.elapsed() < Duration::from_millis(500),
            "on_trim_async should wake immediately upon ack"
        );
        assert_eq!(limiter.need_trim_channels(), 0);
        worker.await.unwrap();

        // 2. Dropping channel registration while trim is pending wakes on_trim_async immediately.
        let limiter2 = ChannelsLimiter::new("push", Duration::from_secs(2), true);
        let (reg2, mut trim_rx2) = limiter2.register_channel_with_async_trim();

        let dropper = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            drop(reg2);
            assert!(
                trim_rx2.wait_trim().await.is_none(),
                "TrimReceiver should observe closure after ChannelRegistration drops"
            );
        });

        let start2 = Instant::now();
        limiter2.on_trim_async().await;
        assert!(
            start2.elapsed() < Duration::from_millis(500),
            "on_trim_async should wake when pending channel closes"
        );
        assert_eq!(limiter2.need_trim_channels(), 0);
        dropper.await.unwrap();

        // 3. Unresponsive channel is bounded by wait_trim_interval (never hangs).
        let limiter3 = ChannelsLimiter::new("push", Duration::from_millis(40), true);
        let (_reg3, _trim_rx3) = limiter3.register_channel_with_async_trim();

        let start3 = Instant::now();
        limiter3.on_trim_async().await;
        let elapsed3 = start3.elapsed();
        assert!(elapsed3 >= Duration::from_millis(30));
        assert!(elapsed3 < Duration::from_millis(500));
        assert_eq!(limiter3.need_trim_channels(), 1);
    }

    #[test]
    fn sync_on_trim_waits_and_times_out_cleanly() {
        let limiter = ChannelsLimiter::new("push", Duration::from_millis(50), true);
        let (_reg, mut trim_rx) = limiter.register_channel_with_async_trim();

        // Unacknowledged trim returns after ~50ms rather than hanging.
        let start = Instant::now();
        limiter.on_trim();
        let elapsed = start.elapsed();
        assert!(elapsed >= Duration::from_millis(40));
        assert!(elapsed < Duration::from_millis(500));

        // Non-blocking drain sees the trim notification and acks it.
        let guard = trim_rx
            .try_recv_trim()
            .expect("trim notification should be queued");
        guard.complete();
        assert_eq!(limiter.need_trim_channels(), 0);
    }

    #[tokio::test]
    async fn concurrent_pause_resume_and_channel_lifecycle_has_no_stuck_channels() {
        let limiter = ChannelsLimiter::new("push", Duration::from_millis(20), true);

        let mut handles = Vec::new();
        for _ in 0..8 {
            let l = limiter.clone();
            handles.push(tokio::spawn(async move {
                for _ in 0..40 {
                    let ch = l.register_channel();
                    tokio::task::yield_now().await;
                    drop(ch);
                }
            }));
        }

        let toggler = {
            let l = limiter.clone();
            tokio::spawn(async move {
                for _ in 0..50 {
                    l.on_pause("push");
                    tokio::task::yield_now().await;
                    l.on_trim_async().await;
                    l.on_resume("push");
                    tokio::task::yield_now().await;
                }
            })
        };

        for h in handles {
            h.await.unwrap();
        }
        toggler.await.unwrap();

        // Ensure final resumed state leaves zero channels paused and newly registered channels active.
        limiter.on_resume("push");
        assert!(!limiter.is_paused());
        assert_eq!(limiter.active_channel_count(), 0);
        let final_ch = limiter.register_channel();
        assert!(final_ch.is_auto_read());
        timeout(Duration::from_millis(50), final_ch.wait_readable())
            .await
            .expect("final channel must not be stuck paused");
    }

    #[tokio::test]
    async fn subscribe_pause_state_tracks_transitions() {
        let limiter = ChannelsLimiter::new("push", Duration::from_millis(50), false);
        let mut rx = limiter.subscribe_pause_state();
        assert!(!*rx.borrow());

        limiter.on_pause("push");
        timeout(Duration::from_millis(100), rx.changed())
            .await
            .unwrap()
            .unwrap();
        assert!(*rx.borrow());

        limiter.on_resume("push");
        timeout(Duration::from_millis(100), rx.changed())
            .await
            .unwrap()
            .unwrap();
        assert!(!*rx.borrow());
    }
}
