//! Pooled async Tokio `TransportClient`, `TransportClientFactory`, and `TransportResponseHandler`.
//!
//! Mirrors Apache Celeborn 0.7.0's client transport stack:
//! - `ChunkReceivedCallback`
//! - `RpcResponseCallback`
//! - `FetchRequestInfo` / `PushRequestInfo`
//! - `TransportResponseHandler`
//! - `TransportClient`
//! - `TransportClientBootstrap` (re-exported from [`crate::transport::sasl`])
//! - `TransportClientFactory`

use std::fmt;
use std::future::Future;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::common::conf::transport_module;
use crate::common::error::{CelebornError, Result as CelebornResult};
use crate::common::transport_conf::TransportConf;
use crate::metrics::AbstractSource;
use crate::proto::domain::StatusCode;
use crate::proto::pb::{MessageType as ProtoMessageType, PbChunkFetchRequest};
use crate::proto::TransportMessage;
use bytes::{Bytes, BytesMut};
use dashmap::DashMap;
use parking_lot::{Mutex, RwLock};
use rand::RngExt;
use socket2::SockRef;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot, Mutex as AsyncMutex, Notify};
use tokio::task::JoinHandle;
use tokio_util::codec::Decoder;
use tracing::{debug, error, info, trace, warn};

use crate::transport::buffers::ManagedBuffer;
use crate::transport::channels_limiter::ChannelsLimiter;
use crate::transport::protocol::{
    FileSendWriter, GenericTransportWriter, Heartbeat, Message, MessageEncoder, OneWayMessage,
    PushData, PushMergedData, RequestMessage, ResponseMessage, RpcFailure, RpcRequest, RpcResponse,
    SslMessageEncoder, StreamChunkSlice, TransportFrameDecoder,
};
use crate::transport::sasl::{
    BaseMessageHandler, BlockingSaslRpcTransport, RpcResponseCallback as SaslRpcResponseCallback,
    SaslClientContext, SaslError, SaslRpcTransport,
};
use crate::transport::tls::SslFactory;

pub use crate::transport::sasl::{SaslClientBootstrap, TransportClientBootstrap};

// ---------------------------------------------------------------------------
// Constants & Bounds
// ---------------------------------------------------------------------------

/// Default capacity of the bounded per-connection outbound frame queue.
pub const DEFAULT_OUTBOUND_QUEUE_CAPACITY: usize = 4096;

/// Default maximum number of concurrent in-flight requests tracked per connection.
pub const DEFAULT_MAX_OUTSTANDING_REQUESTS: usize = 65_536;

/// Default maximum number of distinct peer pools tracked by a [`TransportClientFactory`].
pub const DEFAULT_MAX_POOLED_PEERS: usize = 4096;

/// Hard upper bound on pooled connections per peer to prevent unbounded allocations.
pub const MAX_CONNECTIONS_PER_PEER: usize = 1024;

/// Maximum number of immediately available frames coalesced before flushing the socket.
const MAX_WRITE_BATCH_SIZE: usize = 32;

/// Initial read buffer capacity per connection (256 KiB) so multiple 64 KiB `PushData` frames
/// can be read in a single `read(2)` syscall without splitting across reallocations.
const INITIAL_READ_BUF_CAPACITY: usize = 256 * 1024;

/// Minimum spare read buffer capacity maintained before issuing `read_buf` (72 KiB > 64 KiB
/// payload + frame header), preventing 64 KiB partial-frame reallocations.
const MIN_READ_BUF_SPARE: usize = 72 * 1024;

/// Global monotonic request ID generator mirroring `TransportClient.counter`.
static REQUEST_ID_COUNTER: AtomicI64 = AtomicI64::new(0);

// ---------------------------------------------------------------------------
// Callbacks
// ---------------------------------------------------------------------------

/// Callback for the result of a single RPC or push request.
///
/// Mirrors `org.apache.celeborn.common.network.client.RpcResponseCallback`.
/// Invoked at most once with either success or failure.
pub trait RpcResponseCallback: Send + Sync {
    /// Successful serialized result from server.
    fn on_success(&self, response: Bytes);

    /// Error either propagated from server or raised on client side.
    fn on_failure(&self, error: CelebornError);
}

/// Callback for the result of a single chunk fetch request.
///
/// Mirrors `org.apache.celeborn.common.network.client.ChunkReceivedCallback`.
pub trait ChunkReceivedCallback: Send + Sync {
    /// Called upon receipt of a particular chunk.
    fn on_success(&self, chunk_index: i32, buffer: ManagedBuffer);

    /// Called upon failure to fetch a particular chunk.
    fn on_failure(&self, chunk_index: i32, error: CelebornError);
}

/// Closure-backed [`RpcResponseCallback`] adapter.
pub struct FnRpcResponseCallback<S, F>
where
    S: Fn(Bytes) + Send + Sync,
    F: Fn(CelebornError) + Send + Sync,
{
    on_success_fn: S,
    on_failure_fn: F,
}

impl<S, F> FnRpcResponseCallback<S, F>
where
    S: Fn(Bytes) + Send + Sync,
    F: Fn(CelebornError) + Send + Sync,
{
    /// Creates a new closure-backed [`RpcResponseCallback`].
    pub fn new(on_success_fn: S, on_failure_fn: F) -> Self {
        Self {
            on_success_fn,
            on_failure_fn,
        }
    }
}

impl<S, F> RpcResponseCallback for FnRpcResponseCallback<S, F>
where
    S: Fn(Bytes) + Send + Sync,
    F: Fn(CelebornError) + Send + Sync,
{
    fn on_success(&self, response: Bytes) {
        (self.on_success_fn)(response);
    }

    fn on_failure(&self, error: CelebornError) {
        (self.on_failure_fn)(error);
    }
}

/// Constructs a boxed `Arc<dyn RpcResponseCallback>` from success/failure closures.
pub fn rpc_callback<S, F>(on_success: S, on_failure: F) -> Arc<dyn RpcResponseCallback>
where
    S: Fn(Bytes) + Send + Sync + 'static,
    F: Fn(CelebornError) + Send + Sync + 'static,
{
    Arc::new(FnRpcResponseCallback::new(on_success, on_failure))
}

/// Closure-backed [`ChunkReceivedCallback`] adapter.
pub struct FnChunkReceivedCallback<S, F>
where
    S: Fn(i32, ManagedBuffer) + Send + Sync,
    F: Fn(i32, CelebornError) + Send + Sync,
{
    on_success_fn: S,
    on_failure_fn: F,
}

impl<S, F> FnChunkReceivedCallback<S, F>
where
    S: Fn(i32, ManagedBuffer) + Send + Sync,
    F: Fn(i32, CelebornError) + Send + Sync,
{
    /// Creates a new closure-backed [`ChunkReceivedCallback`].
    pub fn new(on_success_fn: S, on_failure_fn: F) -> Self {
        Self {
            on_success_fn,
            on_failure_fn,
        }
    }
}

impl<S, F> ChunkReceivedCallback for FnChunkReceivedCallback<S, F>
where
    S: Fn(i32, ManagedBuffer) + Send + Sync,
    F: Fn(i32, CelebornError) + Send + Sync,
{
    fn on_success(&self, chunk_index: i32, buffer: ManagedBuffer) {
        (self.on_success_fn)(chunk_index, buffer);
    }

    fn on_failure(&self, chunk_index: i32, error: CelebornError) {
        (self.on_failure_fn)(chunk_index, error);
    }
}

/// Constructs a boxed `Arc<dyn ChunkReceivedCallback>` from success/failure closures.
pub fn chunk_callback<S, F>(on_success: S, on_failure: F) -> Arc<dyn ChunkReceivedCallback>
where
    S: Fn(i32, ManagedBuffer) + Send + Sync + 'static,
    F: Fn(i32, CelebornError) + Send + Sync + 'static,
{
    Arc::new(FnChunkReceivedCallback::new(on_success, on_failure))
}

struct OneshotRpcCallback {
    tx: Mutex<Option<oneshot::Sender<CelebornResult<Bytes>>>>,
}

impl OneshotRpcCallback {
    fn pair() -> (Arc<Self>, oneshot::Receiver<CelebornResult<Bytes>>) {
        let (tx, rx) = oneshot::channel();
        (
            Arc::new(Self {
                tx: Mutex::new(Some(tx)),
            }),
            rx,
        )
    }
}

impl RpcResponseCallback for OneshotRpcCallback {
    fn on_success(&self, response: Bytes) {
        if let Some(tx) = self.tx.lock().take() {
            let _ = tx.send(Ok(response));
        }
    }

    fn on_failure(&self, error: CelebornError) {
        if let Some(tx) = self.tx.lock().take() {
            let _ = tx.send(Err(error));
        }
    }
}

struct SyncRpcCallback {
    tx: Mutex<Option<std::sync::mpsc::SyncSender<CelebornResult<Bytes>>>>,
}

impl SyncRpcCallback {
    fn pair() -> (Arc<Self>, std::sync::mpsc::Receiver<CelebornResult<Bytes>>) {
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        (
            Arc::new(Self {
                tx: Mutex::new(Some(tx)),
            }),
            rx,
        )
    }
}

impl RpcResponseCallback for SyncRpcCallback {
    fn on_success(&self, response: Bytes) {
        if let Some(tx) = self.tx.lock().take() {
            let _ = tx.send(Ok(response));
        }
    }

    fn on_failure(&self, error: CelebornError) {
        if let Some(tx) = self.tx.lock().take() {
            let _ = tx.send(Err(error));
        }
    }
}

type ChunkFetchResult = CelebornResult<(i32, ManagedBuffer)>;

struct OneshotChunkCallback {
    tx: Mutex<Option<oneshot::Sender<ChunkFetchResult>>>,
}

impl OneshotChunkCallback {
    fn pair() -> (Arc<Self>, oneshot::Receiver<ChunkFetchResult>) {
        let (tx, rx) = oneshot::channel();
        (
            Arc::new(Self {
                tx: Mutex::new(Some(tx)),
            }),
            rx,
        )
    }
}

impl ChunkReceivedCallback for OneshotChunkCallback {
    fn on_success(&self, chunk_index: i32, buffer: ManagedBuffer) {
        if let Some(tx) = self.tx.lock().take() {
            let _ = tx.send(Ok((chunk_index, buffer)));
        }
    }

    fn on_failure(&self, _chunk_index: i32, error: CelebornError) {
        if let Some(tx) = self.tx.lock().take() {
            let _ = tx.send(Err(error));
        }
    }
}

// ---------------------------------------------------------------------------
// OutboundWriteHandle, FetchRequestInfo, PushRequestInfo
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct OutboundWriteState {
    cancelled: AtomicBool,
    done: AtomicBool,
    succeeded: AtomicBool,
    error: Mutex<Option<String>>,
    done_notify: Notify,
}

/// Handle representing an enqueued outbound wire write, mirroring Netty's `ChannelFuture`
/// cancellation and completion tracking used by `FetchRequestInfo` and `PushRequestInfo`.
#[derive(Debug, Clone)]
pub struct OutboundWriteHandle {
    state: Arc<OutboundWriteState>,
}

impl Default for OutboundWriteHandle {
    fn default() -> Self {
        Self::new()
    }
}

impl OutboundWriteHandle {
    /// Creates a new pending outbound write handle.
    pub fn new() -> Self {
        Self {
            state: Arc::new(OutboundWriteState {
                cancelled: AtomicBool::new(false),
                done: AtomicBool::new(false),
                succeeded: AtomicBool::new(false),
                error: Mutex::new(None),
                done_notify: Notify::new(),
            }),
        }
    }

    /// Cancels this write if it has not yet completed.
    ///
    /// If cancelled before the writer task pops the message, the message is skipped and never
    /// written to the socket.
    pub fn cancel(&self) -> bool {
        if self.state.done.load(Ordering::Acquire) {
            return false;
        }
        let was_cancelled = self.state.cancelled.swap(true, Ordering::AcqRel);
        if !was_cancelled && !self.state.done.swap(true, Ordering::AcqRel) {
            self.state.done_notify.notify_waiters();
            return true;
        }
        false
    }

    /// Returns `true` if [`Self::cancel`] was called before write completion.
    #[inline]
    pub fn is_cancelled(&self) -> bool {
        self.state.cancelled.load(Ordering::Acquire)
    }

    /// Returns `true` once the write has succeeded, failed, or been cancelled.
    #[inline]
    pub fn is_done(&self) -> bool {
        self.state.done.load(Ordering::Acquire)
    }

    /// Returns `true` if the write completed successfully.
    #[inline]
    pub fn is_success(&self) -> bool {
        self.state.succeeded.load(Ordering::Acquire)
    }

    /// Returns the failure message if the write failed.
    pub fn error(&self) -> Option<String> {
        self.state.error.lock().clone()
    }

    /// Awaits completion of this outbound write.
    pub async fn await_completion(&self) -> Result<(), String> {
        loop {
            let notified = self.state.done_notify.notified();
            if self.state.done.load(Ordering::Acquire) {
                if self.state.succeeded.load(Ordering::Acquire) {
                    return Ok(());
                }
                if self.state.cancelled.load(Ordering::Acquire) {
                    return Err("outbound write cancelled".to_string());
                }
                return Err(self
                    .state
                    .error
                    .lock()
                    .clone()
                    .unwrap_or_else(|| "outbound write failed".to_string()));
            }
            notified.await;
        }
    }

    pub(crate) fn mark_success(&self) {
        if !self.state.done.swap(true, Ordering::AcqRel) {
            self.state.succeeded.store(true, Ordering::Release);
            self.state.done_notify.notify_waiters();
        }
    }

    pub(crate) fn mark_failure(&self, err: String) {
        if !self.state.done.swap(true, Ordering::AcqRel) {
            *self.state.error.lock() = Some(err);
            self.state.done_notify.notify_waiters();
        }
    }
}

/// Tracks an in-flight chunk fetch request, its deadline, cancellation handle, and callback.
///
/// Mirrors `org.apache.celeborn.common.read.FetchRequestInfo`.
pub struct FetchRequestInfo {
    pub cancel_handle: Option<OutboundWriteHandle>,
    pub due_time: Instant,
    pub callback: Arc<dyn ChunkReceivedCallback>,
}

impl fmt::Debug for FetchRequestInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FetchRequestInfo")
            .field("due_time", &self.due_time)
            .field("has_cancel_handle", &self.cancel_handle.is_some())
            .finish()
    }
}

impl FetchRequestInfo {
    /// Creates a new `FetchRequestInfo` with an explicit monotonic deadline.
    pub fn new(due_time: Instant, callback: Arc<dyn ChunkReceivedCallback>) -> Self {
        Self {
            cancel_handle: None,
            due_time,
            callback,
        }
    }

    /// Creates a new `FetchRequestInfo` expiring after `timeout` from now.
    pub fn with_timeout(timeout: Duration, callback: Arc<dyn ChunkReceivedCallback>) -> Self {
        let due_time = Instant::now()
            .checked_add(timeout)
            .unwrap_or_else(|| Instant::now() + Duration::from_secs(365 * 24 * 3600));
        Self::new(due_time, callback)
    }

    /// Attaches the outbound write handle (mirrors `setChannelFuture`).
    pub fn set_cancel_handle(&mut self, handle: OutboundWriteHandle) {
        self.cancel_handle = Some(handle);
    }

    /// Cancels the attached outbound write handle, if present.
    pub fn cancel(&self) {
        if let Some(ref handle) = self.cancel_handle {
            handle.cancel();
        }
    }

    /// Returns `true` if `self.due_time <= now`.
    #[inline]
    pub fn is_expired(&self, now: Instant) -> bool {
        self.due_time <= now
    }
}

/// Tracks an in-flight push (`PushData` / `PushMergedData`) request, its deadline, cancellation
/// handle, and response callback.
///
/// Mirrors `org.apache.celeborn.common.write.PushRequestInfo`.
pub struct PushRequestInfo {
    pub cancel_handle: Option<OutboundWriteHandle>,
    pub due_time: Instant,
    pub callback: Arc<dyn RpcResponseCallback>,
}

impl fmt::Debug for PushRequestInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PushRequestInfo")
            .field("due_time", &self.due_time)
            .field("has_cancel_handle", &self.cancel_handle.is_some())
            .finish()
    }
}

impl PushRequestInfo {
    /// Creates a new `PushRequestInfo` with an explicit monotonic deadline.
    pub fn new(due_time: Instant, callback: Arc<dyn RpcResponseCallback>) -> Self {
        Self {
            cancel_handle: None,
            due_time,
            callback,
        }
    }

    /// Creates a new `PushRequestInfo` expiring after `timeout` from now.
    pub fn with_timeout(timeout: Duration, callback: Arc<dyn RpcResponseCallback>) -> Self {
        let due_time = Instant::now()
            .checked_add(timeout)
            .unwrap_or_else(|| Instant::now() + Duration::from_secs(365 * 24 * 3600));
        Self::new(due_time, callback)
    }

    /// Attaches the outbound write handle (mirrors `setChannelFuture`).
    pub fn set_cancel_handle(&mut self, handle: OutboundWriteHandle) {
        self.cancel_handle = Some(handle);
    }

    /// Cancels the attached outbound write handle, if present.
    pub fn cancel(&self) {
        if let Some(ref handle) = self.cancel_handle {
            handle.cancel();
        }
    }

    /// Returns `true` if `self.due_time <= now`.
    #[inline]
    pub fn is_expired(&self, now: Instant) -> bool {
        self.due_time <= now
    }
}

// ---------------------------------------------------------------------------
// TransportResponseHandler
// ---------------------------------------------------------------------------

/// Processes server responses for requests issued by a [`TransportClient`], tracking in-flight
/// RPCs, `PushData`/`PushMergedData` requests, and `ChunkFetch` requests with periodic timeout
/// sweeps.
///
/// Mirrors `org.apache.celeborn.common.network.client.TransportResponseHandler`.
///
/// Concurrency: thread-safe and safe to call from multiple tasks/threads simultaneously.
pub struct TransportResponseHandler {
    conf: TransportConf,
    remote_addr: Option<SocketAddr>,
    outstanding_fetches: DashMap<StreamChunkSlice, FetchRequestInfo>,
    outstanding_rpcs: DashMap<i64, Arc<dyn RpcResponseCallback>>,
    outstanding_pushes: DashMap<i64, PushRequestInfo>,
    created_at: Instant,
    time_of_last_request_ns: AtomicU64,
    push_timeout_check_interval: Duration,
    fetch_timeout_check_interval: Duration,
    check_push_timeout: bool,
    check_fetch_timeout: bool,
    max_outstanding_requests: usize,
    checker_stop: Notify,
    checker_stopped: AtomicBool,
    checker_handles: Mutex<Vec<JoinHandle<()>>>,
}

impl fmt::Debug for TransportResponseHandler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransportResponseHandler")
            .field("module", &self.conf.module_name())
            .field("remote_addr", &self.remote_addr)
            .field("outstanding_fetches", &self.outstanding_fetches.len())
            .field("outstanding_rpcs", &self.outstanding_rpcs.len())
            .field("outstanding_pushes", &self.outstanding_pushes.len())
            .field("check_push_timeout", &self.check_push_timeout)
            .field("check_fetch_timeout", &self.check_fetch_timeout)
            .finish()
    }
}

impl TransportResponseHandler {
    /// Creates a new [`TransportResponseHandler`] configured from [`TransportConf`].
    ///
    /// Timeout checker enablement follows Celeborn's exact module rules:
    /// - `"data"`: both push and fetch timeout checkers enabled.
    /// - `"push"` or `"replicate"`: push timeout checker enabled.
    /// - Other modules: periodic checkers disabled (explicit sweep methods remain available).
    pub fn new(conf: TransportConf, remote_addr: Option<SocketAddr>) -> Self {
        Self::with_max_outstanding(conf, remote_addr, DEFAULT_MAX_OUTSTANDING_REQUESTS)
    }

    /// Creates a new [`TransportResponseHandler`] with an explicit bound on concurrent
    /// outstanding requests.
    pub fn with_max_outstanding(
        conf: TransportConf,
        remote_addr: Option<SocketAddr>,
        max_outstanding_requests: usize,
    ) -> Self {
        let push_timeout_check_interval = conf
            .push_data_timeout_check_interval()
            .unwrap_or_else(|_| Duration::from_secs(5));
        let fetch_timeout_check_interval = conf
            .fetch_data_timeout_check_interval()
            .unwrap_or_else(|_| Duration::from_secs(5));

        let module = conf.module_name();
        let (check_push_timeout, check_fetch_timeout) = if module == transport_module::DATA_MODULE {
            (true, true)
        } else if module == transport_module::PUSH_MODULE
            || module == transport_module::REPLICATE_MODULE
        {
            (true, false)
        } else {
            (false, false)
        };

        Self {
            conf,
            remote_addr,
            outstanding_fetches: DashMap::new(),
            outstanding_rpcs: DashMap::new(),
            outstanding_pushes: DashMap::new(),
            created_at: Instant::now(),
            time_of_last_request_ns: AtomicU64::new(0),
            push_timeout_check_interval,
            fetch_timeout_check_interval,
            check_push_timeout,
            check_fetch_timeout,
            max_outstanding_requests: max_outstanding_requests.max(1),
            checker_stop: Notify::new(),
            checker_stopped: AtomicBool::new(false),
            checker_handles: Mutex::new(Vec::new()),
        }
    }

    /// Starts periodic Tokio timeout-checker tasks for push and/or fetch requests when enabled by
    /// the module configuration. Uses [`std::sync::Weak`] references so dropping the handler
    /// never leaks background tasks.
    pub fn start_timeout_checkers(self: &Arc<Self>) {
        if self.checker_stopped.load(Ordering::Acquire) {
            return;
        }
        let Ok(rt) = tokio::runtime::Handle::try_current() else {
            return;
        };

        let mut handles = self.checker_handles.lock();
        if !handles.is_empty() {
            return;
        }

        if self.check_push_timeout && !self.push_timeout_check_interval.is_zero() {
            let weak = Arc::downgrade(self);
            let interval_dur = self.push_timeout_check_interval;
            let handle = rt.spawn(async move {
                let mut ticker = tokio::time::interval_at(
                    tokio::time::Instant::now() + interval_dur,
                    interval_dur,
                );
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    let Some(handler) = weak.upgrade() else {
                        break;
                    };
                    if handler.checker_stopped.load(Ordering::Acquire) {
                        break;
                    }
                    let stopped = handler.checker_stop.notified();
                    tokio::pin!(stopped);
                    tokio::select! {
                        biased;
                        _ = &mut stopped => break,
                        _ = ticker.tick() => {
                            handler.fail_expired_push_requests();
                        }
                    }
                }
            });
            handles.push(handle);
        }

        if self.check_fetch_timeout && !self.fetch_timeout_check_interval.is_zero() {
            let weak = Arc::downgrade(self);
            let interval_dur = self.fetch_timeout_check_interval;
            let handle = rt.spawn(async move {
                let mut ticker = tokio::time::interval_at(
                    tokio::time::Instant::now() + interval_dur,
                    interval_dur,
                );
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    let Some(handler) = weak.upgrade() else {
                        break;
                    };
                    if handler.checker_stopped.load(Ordering::Acquire) {
                        break;
                    }
                    let stopped = handler.checker_stop.notified();
                    tokio::pin!(stopped);
                    tokio::select! {
                        biased;
                        _ = &mut stopped => break,
                        _ = ticker.tick() => {
                            handler.fail_expired_fetch_requests();
                        }
                    }
                }
            });
            handles.push(handle);
        }
    }

    /// Stops any active background timeout-checker tasks.
    pub fn stop_timeout_checkers(&self) {
        self.checker_stopped.store(true, Ordering::Release);
        self.checker_stop.notify_waiters();
        let mut handles = self.checker_handles.lock();
        for handle in handles.drain(..) {
            handle.abort();
        }
    }

    /// Returns the configured [`TransportConf`].
    #[inline]
    pub fn conf(&self) -> &TransportConf {
        &self.conf
    }

    /// Returns the remote peer socket address, if known.
    #[inline]
    pub fn remote_addr(&self) -> Option<SocketAddr> {
        self.remote_addr
    }

    fn remote_addr_display(&self) -> String {
        self.remote_addr
            .map(|a| a.to_string())
            .unwrap_or_else(|| "<unknown>".to_string())
    }

    /// Returns whether the push timeout checker is enabled for this module.
    #[inline]
    pub fn is_push_timeout_check_enabled(&self) -> bool {
        self.check_push_timeout
    }

    /// Returns whether the fetch timeout checker is enabled for this module.
    #[inline]
    pub fn is_fetch_timeout_check_enabled(&self) -> bool {
        self.check_fetch_timeout
    }

    fn push_timeout_error(&self) -> CelebornError {
        let module = self.conf.module_name();
        if module == transport_module::DATA_MODULE {
            CelebornError::celeborn_io_status(StatusCode::PushDataTimeoutPrimary)
        } else if module == transport_module::PUSH_MODULE
            || module == transport_module::REPLICATE_MODULE
        {
            CelebornError::celeborn_io_status(StatusCode::PushDataTimeoutReplica)
        } else {
            CelebornError::celeborn_io_status(StatusCode::PushDataTimeoutPrimary)
        }
    }

    /// Sweeps and fails all expired push requests whose `due_time <= Instant::now()`.
    pub fn fail_expired_push_requests(&self) -> usize {
        self.fail_expired_push_requests_at(Instant::now())
    }

    /// Sweeps and fails all push requests whose `due_time <= now`.
    pub fn fail_expired_push_requests_at(&self, now: Instant) -> usize {
        let expired_keys: Vec<i64> = self
            .outstanding_pushes
            .iter()
            .filter_map(|entry| {
                if entry.value().is_expired(now) {
                    Some(*entry.key())
                } else {
                    None
                }
            })
            .collect();

        let mut failed = 0usize;
        for request_id in expired_keys {
            if let Some(info) = self.remove_push_request(request_id) {
                info.cancel();
                info.callback.on_failure(self.push_timeout_error());
                failed += 1;
            }
        }
        failed
    }

    /// Sweeps and fails all expired fetch requests whose `due_time <= Instant::now()`.
    pub fn fail_expired_fetch_requests(&self) -> usize {
        self.fail_expired_fetch_requests_at(Instant::now())
    }

    /// Sweeps and fails all fetch requests whose `due_time <= now`.
    pub fn fail_expired_fetch_requests_at(&self, now: Instant) -> usize {
        let expired_keys: Vec<StreamChunkSlice> = self
            .outstanding_fetches
            .iter()
            .filter_map(|entry| {
                if entry.value().is_expired(now) {
                    Some(*entry.key())
                } else {
                    None
                }
            })
            .collect();

        let mut failed = 0usize;
        for slice in expired_keys {
            if let Some(info) = self.remove_fetch_request(&slice) {
                info.cancel();
                info!(
                    stream_id = slice.stream_id,
                    chunk_index = slice.chunk_index,
                    offset = slice.offset,
                    len = slice.len,
                    "Fail expire fetch request {},{},{},{}",
                    slice.stream_id,
                    slice.chunk_index,
                    slice.offset,
                    slice.len
                );
                info.callback.on_failure(
                    slice.chunk_index,
                    CelebornError::celeborn_io_status(StatusCode::FetchDataTimeout),
                );
                failed += 1;
            }
        }
        failed
    }

    fn check_capacity(&self) -> CelebornResult<()> {
        if self.num_outstanding_requests() >= self.max_outstanding_requests {
            return Err(CelebornError::celeborn_io(format!(
                "Outstanding request limit ({}) exceeded for connection to {}",
                self.max_outstanding_requests,
                self.remote_addr_display()
            )));
        }
        Ok(())
    }

    /// Registers an in-flight chunk fetch request.
    ///
    /// Returns `Err` if the per-connection outstanding request bound is exceeded.
    pub fn try_add_fetch_request(
        &self,
        stream_chunk_slice: StreamChunkSlice,
        info: FetchRequestInfo,
    ) -> CelebornResult<()> {
        self.check_capacity()?;
        self.add_fetch_request(stream_chunk_slice, info);
        Ok(())
    }

    /// Registers an in-flight chunk fetch request, updating `time_of_last_request_ns`.
    pub fn add_fetch_request(&self, stream_chunk_slice: StreamChunkSlice, info: FetchRequestInfo) {
        self.update_time_of_last_request();
        if self.outstanding_fetches.contains_key(&stream_chunk_slice) {
            warn!(
                slice = %stream_chunk_slice,
                "[addFetchRequest] streamChunkSlice {} already exists!",
                stream_chunk_slice
            );
        }
        self.outstanding_fetches.insert(stream_chunk_slice, info);
    }

    /// Removes and returns an in-flight fetch request, if present.
    pub fn remove_fetch_request(
        &self,
        stream_chunk_slice: &StreamChunkSlice,
    ) -> Option<FetchRequestInfo> {
        self.outstanding_fetches
            .remove(stream_chunk_slice)
            .map(|(_, v)| v)
    }

    /// Registers an in-flight RPC request with capacity checking.
    pub fn try_add_rpc_request(
        &self,
        request_id: i64,
        callback: Arc<dyn RpcResponseCallback>,
    ) -> CelebornResult<()> {
        self.check_capacity()?;
        self.add_rpc_request(request_id, callback);
        Ok(())
    }

    /// Registers an in-flight RPC request, updating `time_of_last_request_ns`.
    pub fn add_rpc_request(&self, request_id: i64, callback: Arc<dyn RpcResponseCallback>) {
        self.update_time_of_last_request();
        if self.outstanding_rpcs.contains_key(&request_id) {
            warn!(
                request_id,
                "[addRpcRequest] requestId {} already exists!", request_id
            );
        }
        self.outstanding_rpcs.insert(request_id, callback);
    }

    /// Removes and returns an in-flight RPC callback, if present.
    pub fn remove_rpc_request(&self, request_id: i64) -> Option<Arc<dyn RpcResponseCallback>> {
        self.outstanding_rpcs.remove(&request_id).map(|(_, v)| v)
    }

    /// Registers an in-flight push request with capacity checking.
    pub fn try_add_push_request(
        &self,
        request_id: i64,
        info: PushRequestInfo,
    ) -> CelebornResult<()> {
        self.check_capacity()?;
        self.add_push_request(request_id, info);
        Ok(())
    }

    /// Registers an in-flight push request, updating `time_of_last_request_ns`.
    pub fn add_push_request(&self, request_id: i64, info: PushRequestInfo) {
        self.update_time_of_last_request();
        if self.outstanding_pushes.contains_key(&request_id) {
            warn!(
                request_id,
                "[addPushRequest] requestId {} already exists!", request_id
            );
        }
        self.outstanding_pushes.insert(request_id, info);
    }

    /// Removes and returns an in-flight push request, if present.
    pub fn remove_push_request(&self, request_id: i64) -> Option<PushRequestInfo> {
        self.outstanding_pushes.remove(&request_id).map(|(_, v)| v)
    }

    /// Fires the failure callback for every currently outstanding fetch, RPC, and push request.
    fn fail_outstanding_requests<F>(&self, make_error: F)
    where
        F: Fn() -> CelebornError,
    {
        let fetch_keys: Vec<StreamChunkSlice> =
            self.outstanding_fetches.iter().map(|e| *e.key()).collect();
        for slice in fetch_keys {
            if let Some(info) = self.remove_fetch_request(&slice) {
                info.cancel();
                info.callback.on_failure(slice.chunk_index, make_error());
            }
        }

        let rpc_keys: Vec<i64> = self.outstanding_rpcs.iter().map(|e| *e.key()).collect();
        for request_id in rpc_keys {
            if let Some(callback) = self.remove_rpc_request(request_id) {
                callback.on_failure(make_error());
            }
        }

        let push_keys: Vec<i64> = self.outstanding_pushes.iter().map(|e| *e.key()).collect();
        for request_id in push_keys {
            if let Some(info) = self.remove_push_request(request_id) {
                info.cancel();
                info.callback.on_failure(make_error());
            }
        }
    }

    /// Invoked when the underlying connection becomes active.
    pub fn channel_active(&self) {}

    /// Invoked when the underlying connection closes or becomes inactive.
    ///
    /// Fails all remaining outstanding requests and stops periodic timeout checkers.
    pub fn channel_inactive(&self) {
        if self.has_outstanding_requests() {
            let remote = self.remote_addr_display();
            if !self.outstanding_fetches.is_empty() {
                for entry in self.outstanding_fetches.iter() {
                    debug!(
                        slice = %entry.key(),
                        "The channel is closed, but there is still outstanding Fetch {}",
                        entry.key()
                    );
                }
            } else {
                debug!("The channel is closed, the outstanding Fetches are empty");
            }
            error!(
                outstanding = self.num_outstanding_requests(),
                remote = %remote,
                "Still have {} requests outstanding when connection from {} is closed",
                self.num_outstanding_requests(),
                remote
            );
            self.fail_outstanding_requests(|| {
                CelebornError::Io(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    format!("Connection from {remote} closed"),
                ))
            });
        }
        self.stop_timeout_checkers();
    }

    /// Invoked when an unhandled transport or decoding error occurs on the connection.
    ///
    /// Fails all remaining outstanding requests and stops periodic timeout checkers.
    pub fn exception_caught(&self, cause: &str) {
        if self.has_outstanding_requests() {
            let remote = self.remote_addr_display();
            error!(
                outstanding = self.num_outstanding_requests(),
                remote = %remote,
                cause = %cause,
                "Still have {} requests outstanding when connection from {} is closed",
                self.num_outstanding_requests(),
                remote
            );
            self.fail_outstanding_requests(|| CelebornError::celeborn_io(cause.to_string()));
        }
        self.stop_timeout_checkers();
    }

    /// Dispatches a decoded [`ResponseMessage`] to its matching in-flight request callback.
    pub fn handle(&self, message: ResponseMessage) {
        match message {
            ResponseMessage::ChunkFetchSuccess(resp) => {
                debug!(
                    slice = %resp.stream_chunk_slice,
                    "Chunk {} fetch succeeded", resp.stream_chunk_slice
                );
                let slice = resp.stream_chunk_slice;
                match self.remove_fetch_request(&slice) {
                    None => {
                        warn!(
                            slice = %slice,
                            remote = %self.remote_addr_display(),
                            "Ignoring response for block {} from {} since it is not outstanding",
                            slice,
                            self.remote_addr_display()
                        );
                        resp.body.release();
                    }
                    Some(info) => {
                        info.callback.on_success(slice.chunk_index, resp.body);
                    }
                }
            }
            ResponseMessage::ChunkFetchFailure(resp) => {
                error!(
                    slice = %resp.stream_chunk_slice,
                    error = %resp.error_string,
                    "chunk {} fetch failed, errorMessage {}",
                    resp.stream_chunk_slice,
                    resp.error_string
                );
                let slice = resp.stream_chunk_slice;
                match self.remove_fetch_request(&slice) {
                    None => {
                        warn!(
                            slice = %slice,
                            remote = %self.remote_addr_display(),
                            error = %resp.error_string,
                            "Ignoring response for block {} from {} ({}) since it is not outstanding",
                            slice,
                            self.remote_addr_display(),
                            resp.error_string
                        );
                    }
                    Some(info) => {
                        warn!(
                            error = %resp.error_string,
                            "Receive ChunkFetchFailure, errorMsg {}", resp.error_string
                        );
                        info.callback.on_failure(
                            slice.chunk_index,
                            CelebornError::chunk_fetch_failure(format!(
                                "Failure while fetching {}: {}",
                                slice, resp.error_string
                            )),
                        );
                    }
                }
            }
            ResponseMessage::RpcResponse(resp) => {
                if let Some(info) = self.remove_push_request(resp.request_id) {
                    match resp.body.to_bytes() {
                        Ok(bytes) => info.callback.on_success(bytes),
                        Err(err) => info.callback.on_failure(CelebornError::Io(err)),
                    }
                } else if let Some(listener) = self.remove_rpc_request(resp.request_id) {
                    match resp.body.to_bytes() {
                        Ok(bytes) => listener.on_success(bytes),
                        Err(err) => listener.on_failure(CelebornError::Io(err)),
                    }
                } else {
                    warn!(
                        request_id = resp.request_id,
                        remote = %self.remote_addr_display(),
                        bytes = resp.body.size(),
                        "Ignoring response for RPC {} from {} ({} bytes) since it is not outstanding",
                        resp.request_id,
                        self.remote_addr_display(),
                        resp.body.size()
                    );
                    resp.body.release();
                }
            }
            ResponseMessage::RpcFailure(resp) => {
                if let Some(info) = self.remove_push_request(resp.request_id) {
                    info.callback
                        .on_failure(CelebornError::celeborn_io(resp.error_string));
                } else if let Some(listener) = self.remove_rpc_request(resp.request_id) {
                    listener.on_failure(CelebornError::Io(io::Error::other(resp.error_string)));
                } else {
                    warn!(
                        request_id = resp.request_id,
                        remote = %self.remote_addr_display(),
                        error = %resp.error_string,
                        "Ignoring response for RPC {} from {} ({}) since it is not outstanding",
                        resp.request_id,
                        self.remote_addr_display(),
                        resp.error_string
                    );
                }
            }
        }
    }

    /// Returns total number of outstanding requests (fetches + RPCs + pushes).
    pub fn num_outstanding_requests(&self) -> usize {
        self.outstanding_fetches.len() + self.outstanding_rpcs.len() + self.outstanding_pushes.len()
    }

    /// Returns `true` if there are any outstanding fetch, RPC, or push requests.
    pub fn has_outstanding_requests(&self) -> bool {
        !self.outstanding_fetches.is_empty()
            || !self.outstanding_rpcs.is_empty()
            || !self.outstanding_pushes.is_empty()
    }

    /// Returns the monotonic nanosecond timestamp (relative to handler creation) of the last
    /// request sent on this channel.
    #[inline]
    pub fn time_of_last_request_ns(&self) -> u64 {
        self.time_of_last_request_ns.load(Ordering::Acquire)
    }

    /// Returns the elapsed duration since the last request was recorded.
    pub fn elapsed_since_last_request(&self) -> Duration {
        let now_ns = self.created_at.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        let last_ns = self.time_of_last_request_ns.load(Ordering::Acquire);
        Duration::from_nanos(now_ns.saturating_sub(last_ns))
    }

    /// Updates the timestamp of the last request to the current monotonic time.
    pub fn update_time_of_last_request(&self) {
        let now_ns = self.created_at.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        self.time_of_last_request_ns
            .store(now_ns, Ordering::Release);
    }

    /// Handles an outbound write failure for an RPC request.
    pub fn handle_rpc_failure(&self, rpc_request_id: i64, error_msg: &str) {
        if let Some(callback) = self.remove_rpc_request(rpc_request_id) {
            callback.on_failure(CelebornError::celeborn_io(error_msg.to_string()));
        } else {
            warn!(
                rpc_request_id,
                "RpcResponseCallback {} not found/already addressed when listener handles rpc request failure",
                rpc_request_id
            );
        }
    }

    /// Handles an outbound write failure for a push request.
    pub fn handle_push_failure(&self, push_request_id: i64, error_msg: &str) {
        if let Some(info) = self.remove_push_request(push_request_id) {
            info.callback
                .on_failure(CelebornError::celeborn_io(error_msg.to_string()));
        } else {
            warn!(
                push_request_id,
                "PushRequestInfo {} not found/already addressed when listener handles push request failure",
                push_request_id
            );
        }
    }

    /// Handles an outbound write failure for a chunk fetch request.
    pub fn handle_fetch_failure(&self, stream_chunk_slice: &StreamChunkSlice, error_msg: &str) {
        if let Some(info) = self.remove_fetch_request(stream_chunk_slice) {
            info.callback.on_failure(
                stream_chunk_slice.chunk_index,
                CelebornError::Io(io::Error::other(error_msg.to_string())),
            );
        } else {
            warn!(
                slice = %stream_chunk_slice,
                "FetchRequestInfo ({}) not found/already addressed when listener handles fetch request failure",
                stream_chunk_slice
            );
        }
    }
}

impl Drop for TransportResponseHandler {
    fn drop(&mut self) {
        self.stop_timeout_checkers();
    }
}

// ---------------------------------------------------------------------------
// InboundMessageHandler & BaseMessageHandlerAdapter (Bidirectional Support)
// ---------------------------------------------------------------------------

/// Handler for inbound [`RequestMessage`] frames arriving on a bidirectional [`TransportClient`]
/// connection (used by server-accepted connections and bidirectional client channels).
pub trait InboundMessageHandler: Send + Sync {
    /// Handles an inbound request frame received from the remote peer.
    fn handle_request(&self, client: &TransportClient, request: RequestMessage);

    /// Invoked when the connection becomes active.
    fn channel_active(&self, _client: &TransportClient) {}

    /// Invoked when the connection closes or becomes inactive.
    fn channel_inactive(&self, _client: &TransportClient) {}

    /// Invoked when a framing or I/O error occurs on the connection.
    fn exception_caught(&self, _client: &TransportClient, _cause: &str) {}
}

struct WireRpcResponseCallback {
    request_id: i64,
    client: TransportClient,
}

impl SaslRpcResponseCallback for WireRpcResponseCallback {
    fn on_success(&self, response: Bytes) {
        let msg = Message::Response(ResponseMessage::RpcResponse(RpcResponse::new(
            self.request_id,
            ManagedBuffer::from_bytes(response),
        )));
        if let Err(err) = self.client.send_message(msg) {
            warn!(
                request_id = self.request_id,
                error = %err,
                "Failed to enqueue RpcResponse"
            );
        }
    }

    fn on_failure(&self, error: SaslError) {
        let msg = Message::Response(ResponseMessage::RpcFailure(RpcFailure::new(
            self.request_id,
            error.to_string(),
        )));
        if let Err(err) = self.client.send_message(msg) {
            warn!(
                request_id = self.request_id,
                error = %err,
                "Failed to enqueue RpcFailure"
            );
        }
    }
}

/// Bridges a [`BaseMessageHandler`] (such as [`crate::transport::sasl::SaslRpcHandler`]) into an
/// [`InboundMessageHandler`] that writes `RpcResponse` / `RpcFailure` replies directly back over
/// the [`TransportClient`].
pub struct BaseMessageHandlerAdapter {
    delegate: Arc<dyn BaseMessageHandler>,
}

impl BaseMessageHandlerAdapter {
    /// Wraps a [`BaseMessageHandler`] for use on a [`TransportClient`] connection.
    pub fn new(delegate: Arc<dyn BaseMessageHandler>) -> Self {
        Self { delegate }
    }
}

impl InboundMessageHandler for BaseMessageHandlerAdapter {
    fn handle_request(&self, client: &TransportClient, request: RequestMessage) {
        match request {
            RequestMessage::RpcRequest(ref rpc) => {
                let request_id = rpc.request_id;
                let callback = Arc::new(WireRpcResponseCallback {
                    request_id,
                    client: client.clone(),
                });
                if let Err(err) =
                    self.delegate
                        .receive_with_callback(client, request, callback.clone())
                {
                    callback.on_failure(err);
                }
            }
            other => {
                if let Err(err) = self.delegate.receive(client, other) {
                    warn!(
                        peer = ?client.socket_address(),
                        error = %err,
                        "BaseMessageHandler::receive failed"
                    );
                }
            }
        }
    }

    fn channel_active(&self, client: &TransportClient) {
        self.delegate.channel_active(client);
    }

    fn channel_inactive(&self, client: &TransportClient) {
        self.delegate.channel_inactive(client);
    }

    fn exception_caught(&self, client: &TransportClient, cause: &str) {
        self.delegate.exception_caught(cause, client);
    }
}

// ---------------------------------------------------------------------------
// Connection Spawn Options & Outbound Queue Item
// ---------------------------------------------------------------------------

/// Configuration controlling a live [`TransportClient`] connection's framing, heartbeat, idle
/// timeout, and queue bounds.
#[derive(Clone)]
pub struct ConnectionOptions {
    /// Whether this stream is TLS-encrypted (selects [`SslMessageEncoder`] vs [`MessageEncoder`]).
    pub is_tls: bool,
    /// Whether to close the connection when idle beyond `connection_timeout`.
    pub close_idle_connections: bool,
    /// Whether this side periodically emits [`Heartbeat`] frames.
    pub enable_heartbeat: bool,
    /// Bounded capacity of the outbound message channel.
    pub outbound_queue_capacity: usize,
    /// Maximum number of concurrent in-flight requests tracked by [`TransportResponseHandler`].
    pub max_outstanding_requests: usize,
    /// Optional metrics source for transfer instrumentation.
    pub metrics_source: Option<Arc<AbstractSource>>,
    /// Optional handler for inbound [`RequestMessage`] frames on bidirectional channels.
    pub inbound_handler: Option<Arc<dyn InboundMessageHandler>>,
}

impl fmt::Debug for ConnectionOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectionOptions")
            .field("is_tls", &self.is_tls)
            .field("close_idle_connections", &self.close_idle_connections)
            .field("enable_heartbeat", &self.enable_heartbeat)
            .field("outbound_queue_capacity", &self.outbound_queue_capacity)
            .field("max_outstanding_requests", &self.max_outstanding_requests)
            .field("has_metrics_source", &self.metrics_source.is_some())
            .field("has_inbound_handler", &self.inbound_handler.is_some())
            .finish()
    }
}

impl Default for ConnectionOptions {
    fn default() -> Self {
        Self {
            is_tls: false,
            close_idle_connections: false,
            enable_heartbeat: false,
            outbound_queue_capacity: DEFAULT_OUTBOUND_QUEUE_CAPACITY,
            max_outstanding_requests: DEFAULT_MAX_OUTSTANDING_REQUESTS,
            metrics_source: None,
            inbound_handler: None,
        }
    }
}

type WriteCompletionHook = Box<dyn FnOnce(Result<(), String>) + Send>;

struct OutboundCompletion {
    cancel_handle: Option<OutboundWriteHandle>,
    on_complete: Option<WriteCompletionHook>,
}

impl OutboundCompletion {
    #[inline]
    fn complete_ok(self) {
        if let Some(ref handle) = self.cancel_handle {
            handle.mark_success();
        }
        if let Some(hook) = self.on_complete {
            hook(Ok(()));
        }
    }

    #[inline]
    fn complete_err(self, err: String) {
        if let Some(ref handle) = self.cancel_handle {
            handle.mark_failure(err.clone());
        }
        if let Some(hook) = self.on_complete {
            hook(Err(err));
        }
    }
}

struct OutboundItem {
    message: Message,
    cancel_handle: Option<OutboundWriteHandle>,
    on_complete: Option<WriteCompletionHook>,
}

impl OutboundItem {
    fn plain(message: Message) -> Self {
        Self {
            message,
            cancel_handle: None,
            on_complete: None,
        }
    }

    #[inline]
    fn into_parts(self) -> (Message, OutboundCompletion) {
        (
            self.message,
            OutboundCompletion {
                cancel_handle: self.cancel_handle,
                on_complete: self.on_complete,
            },
        )
    }

    fn complete_err(self, err: String) {
        self.into_parts().1.complete_err(err);
    }
}

// ---------------------------------------------------------------------------
// TransportClient
// ---------------------------------------------------------------------------

struct ClientInner {
    outbound_tx: mpsc::Sender<OutboundItem>,
    handler: Arc<TransportResponseHandler>,
    local_addr: Option<SocketAddr>,
    remote_addr: Option<SocketAddr>,
    is_open: AtomicBool,
    timed_out: AtomicBool,
    client_id: RwLock<Option<String>>,
    close_notify: Notify,
    created_at: Instant,
    last_activity_ns: AtomicU64,
    last_read_ns: AtomicU64,
}

impl ClientInner {
    fn now_ns(&self) -> u64 {
        self.created_at.elapsed().as_nanos().min(u64::MAX as u128) as u64
    }

    fn touch_activity(&self) {
        self.last_activity_ns
            .store(self.now_ns(), Ordering::Release);
    }

    fn touch_read(&self) {
        let now = self.now_ns();
        self.last_read_ns.store(now, Ordering::Release);
        self.last_activity_ns.store(now, Ordering::Release);
    }

    fn is_active(&self) -> bool {
        !self.timed_out.load(Ordering::Acquire) && self.is_open.load(Ordering::Acquire)
    }

    fn mark_timed_out(&self) {
        self.timed_out.store(true, Ordering::Release);
    }

    fn mark_closed(&self) {
        let was_open = self.is_open.swap(false, Ordering::AcqRel);
        if was_open {
            self.close_notify.notify_waiters();
        }
    }

    fn close_connection(&self) {
        self.timed_out.store(true, Ordering::Release);
        self.mark_closed();
        self.handler.channel_inactive();
    }

    fn remote_addr_display(&self) -> String {
        self.remote_addr
            .map(|a| a.to_string())
            .unwrap_or_else(|| "<unknown>".to_string())
    }
}

struct ClientLifecycle {
    inner: Arc<ClientInner>,
}

impl Drop for ClientLifecycle {
    fn drop(&mut self) {
        self.inner.close_connection();
    }
}

/// Async client for sending control-plane RPCs, pushing shuffle data, and fetching stream chunks
/// over a single bidirectional Celeborn transport connection.
///
/// Mirrors `org.apache.celeborn.common.network.client.TransportClient`.
///
/// Cloning a `TransportClient` shares the underlying connection cheaply via `Arc`; when the last
/// external handle is dropped (or [`TransportClient::close`] is called), the connection and its
/// background tasks shut down cleanly.
#[derive(Clone)]
pub struct TransportClient {
    lifecycle: Arc<ClientLifecycle>,
}

impl fmt::Debug for TransportClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransportClient")
            .field("remote_addr", &self.lifecycle.inner.remote_addr)
            .field("local_addr", &self.lifecycle.inner.local_addr)
            .field("client_id", &self.client_id())
            .field("is_active", &self.is_active())
            .finish()
    }
}

impl fmt::Display for TransportClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "TransportClient[remoteAddress={:?},clientId={:?},isActive={}]",
            self.lifecycle.inner.remote_addr,
            self.client_id(),
            self.is_active()
        )
    }
}

impl TransportClient {
    /// Generates the next globally unique request ID (mirrors `TransportClient.requestId()`).
    #[inline]
    pub fn next_request_id() -> i64 {
        REQUEST_ID_COUNTER.fetch_add(1, Ordering::Relaxed)
    }

    /// Spawns reader, writer, heartbeat, and timeout-checker background tasks on `stream` and
    /// returns the live [`TransportClient`].
    ///
    /// Works with plain `TcpStream`, `tokio_rustls::client::TlsStream`,
    /// `tokio_rustls::server::TlsStream`, [`crate::transport::channels_limiter::LimitedStream`], and
    /// `tokio::io::DuplexStream`.
    pub fn from_stream<S>(
        stream: S,
        conf: TransportConf,
        local_addr: Option<SocketAddr>,
        remote_addr: Option<SocketAddr>,
        options: ConnectionOptions,
    ) -> Self
    where
        S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    {
        let (read_half, write_half) = tokio::io::split(stream);
        Self::from_split_halves(
            read_half,
            GenericTransportWriter(write_half),
            conf,
            local_addr,
            remote_addr,
            options,
        )
    }

    /// Plaintext TCP specialization of [`Self::from_stream`] that uses lock-free
    /// [`TcpStream::into_split`] (avoiding `tokio::io::split` BiLock contention), wraps only the
    /// read half with any [`ChannelsLimiter`], and preserves [`tokio::net::tcp::OwnedWriteHalf`]
    /// for zero-copy `sendfile(2)` transfers and vectored socket writes.
    pub(crate) fn from_tcp_stream(
        stream: TcpStream,
        limiter: Option<&ChannelsLimiter>,
        conf: TransportConf,
        local_addr: Option<SocketAddr>,
        remote_addr: Option<SocketAddr>,
        options: ConnectionOptions,
    ) -> Self {
        let (read_half, write_half) = stream.into_split();
        if let Some(limiter) = limiter {
            let limited_read = limiter.wrap_stream(read_half);
            Self::from_split_halves(
                limited_read,
                write_half,
                conf,
                local_addr,
                remote_addr,
                options,
            )
        } else {
            Self::from_split_halves(
                read_half,
                write_half,
                conf,
                local_addr,
                remote_addr,
                options,
            )
        }
    }

    fn from_split_halves<R, W>(
        read_half: R,
        write_half: W,
        conf: TransportConf,
        local_addr: Option<SocketAddr>,
        remote_addr: Option<SocketAddr>,
        options: ConnectionOptions,
    ) -> Self
    where
        R: AsyncRead + Send + Unpin + 'static,
        W: FileSendWriter + Send + 'static,
    {
        let queue_cap = options.outbound_queue_capacity.max(1);
        let (outbound_tx, outbound_rx) = mpsc::channel(queue_cap);
        let handler = Arc::new(TransportResponseHandler::with_max_outstanding(
            conf.clone(),
            remote_addr,
            options.max_outstanding_requests,
        ));

        let inner = Arc::new(ClientInner {
            outbound_tx,
            handler: Arc::clone(&handler),
            local_addr,
            remote_addr,
            is_open: AtomicBool::new(true),
            timed_out: AtomicBool::new(false),
            client_id: RwLock::new(None),
            close_notify: Notify::new(),
            created_at: Instant::now(),
            last_activity_ns: AtomicU64::new(0),
            last_read_ns: AtomicU64::new(0),
        });

        let client = Self {
            lifecycle: Arc::new(ClientLifecycle {
                inner: Arc::clone(&inner),
            }),
        };

        // Start push/fetch timeout checkers if enabled for this module.
        handler.start_timeout_checkers();
        handler.channel_active();
        if let Some(ref inbound) = options.inbound_handler {
            inbound.channel_active(&client);
        }

        let mut plain_encoder = MessageEncoder::from_transport_conf(&conf);
        if let Some(source) = options.metrics_source.clone() {
            plain_encoder.set_source(Some(source));
        }
        let ssl_encoder = SslMessageEncoder::from_transport_conf(&conf);
        let heartbeat_interval = conf
            .channel_heartbeat_interval()
            .unwrap_or_else(|_| Duration::from_secs(60));
        let connection_timeout = conf
            .connection_timeout()
            .unwrap_or_else(|_| Duration::from_secs(240));
        let decoder = TransportFrameDecoder::from_transport_conf(&conf);

        // Writer task
        {
            let writer_inner = Arc::clone(&inner);
            let is_tls = options.is_tls;
            let enable_heartbeat = options.enable_heartbeat;
            tokio::spawn(async move {
                run_writer_loop(
                    write_half,
                    outbound_rx,
                    plain_encoder,
                    ssl_encoder,
                    is_tls,
                    enable_heartbeat,
                    heartbeat_interval,
                    writer_inner,
                )
                .await;
            });
        }

        // Reader task
        {
            let reader_inner = Arc::clone(&inner);
            let inbound_handler = options.inbound_handler;
            let close_idle_connections = options.close_idle_connections;
            let enable_heartbeat = options.enable_heartbeat;
            let module_name = conf.module_name().to_string();
            // Weak lifecycle for dispatching inbound callbacks without preventing Drop cleanup.
            let weak_lifecycle = Arc::downgrade(&client.lifecycle);
            tokio::spawn(async move {
                run_reader_loop(
                    read_half,
                    decoder,
                    reader_inner,
                    weak_lifecycle,
                    inbound_handler,
                    connection_timeout,
                    close_idle_connections,
                    enable_heartbeat,
                    module_name,
                )
                .await;
            });
        }

        client
    }

    #[inline]
    fn inner(&self) -> &Arc<ClientInner> {
        &self.lifecycle.inner
    }

    /// Returns `true` if this connection is open and has not timed out.
    #[inline]
    pub fn is_active(&self) -> bool {
        self.inner().is_active()
    }

    /// Returns the remote peer socket address, if available.
    #[inline]
    pub fn socket_address(&self) -> Option<SocketAddr> {
        self.inner().remote_addr
    }

    /// Returns the local socket address, if available.
    #[inline]
    pub fn local_address(&self) -> Option<SocketAddr> {
        self.inner().local_addr
    }

    /// Returns a reference to the underlying [`TransportResponseHandler`].
    #[inline]
    pub fn handler(&self) -> &Arc<TransportResponseHandler> {
        &self.inner().handler
    }

    /// Marks this connection as having timed out (mirrors `TransportClient.timeOut()`).
    pub fn time_out(&self) {
        self.inner().mark_timed_out();
    }

    /// Closes this connection, marking it inactive and failing all outstanding requests.
    pub fn close(&self) {
        self.inner().close_connection();
    }

    /// Removes any state associated with the given RPC request ID.
    pub fn remove_rpc_request(&self, request_id: i64) {
        let _ = self.inner().handler.remove_rpc_request(request_id);
    }

    /// Returns the authenticated `clientId` (application ID), or `None` if unauthenticated.
    pub fn client_id(&self) -> Option<String> {
        self.inner().client_id.read().clone()
    }

    /// Sets the authenticated `clientId`, failing if a different ID was already bound.
    ///
    /// Mirrors `TransportClient.setClientId(String)`.
    pub fn try_set_client_id(&self, id: String) -> CelebornResult<()> {
        let mut guard = self.inner().client_id.write();
        if let Some(ref existing) = *guard {
            if existing != &id {
                return Err(CelebornError::runtime(format!(
                    "Client ID has already been set to '{existing}', cannot overwrite with '{id}'."
                )));
            }
            return Ok(());
        }
        *guard = Some(id);
        Ok(())
    }

    /// Enqueues an arbitrary protocol [`Message`] for asynchronous transmission (non-blocking).
    pub fn send_message(&self, message: Message) -> CelebornResult<()> {
        if !self.is_active() {
            return Err(CelebornError::already_closed(format!(
                "TransportClient to {} is closed",
                self.inner().remote_addr_display()
            )));
        }
        self.inner()
            .outbound_tx
            .try_send(OutboundItem::plain(message))
            .map_err(|err| match err {
                mpsc::error::TrySendError::Full(_) => CelebornError::celeborn_io(format!(
                    "Outbound transport queue is full for {}",
                    self.inner().remote_addr_display()
                )),
                mpsc::error::TrySendError::Closed(_) => CelebornError::already_closed(format!(
                    "TransportClient to {} is closed",
                    self.inner().remote_addr_display()
                )),
            })
    }

    /// Enqueues an arbitrary protocol [`Message`], awaiting bounded queue backpressure.
    pub async fn send_message_async(&self, message: Message) -> CelebornResult<()> {
        if !self.is_active() {
            return Err(CelebornError::already_closed(format!(
                "TransportClient to {} is closed",
                self.inner().remote_addr_display()
            )));
        }
        self.inner()
            .outbound_tx
            .send(OutboundItem::plain(message))
            .await
            .map_err(|_| {
                CelebornError::already_closed(format!(
                    "TransportClient to {} is closed",
                    self.inner().remote_addr_display()
                ))
            })
    }

    /// Enqueues an arbitrary protocol [`Message`] (non-blocking) and invokes `on_complete` once
    /// the frame has been encoded, written, and flushed to the underlying stream (or failed /
    /// closed).
    pub fn send_message_with_callback<F>(
        &self,
        message: Message,
        on_complete: F,
    ) -> OutboundWriteHandle
    where
        F: FnOnce(Result<(), String>) + Send + 'static,
    {
        let handle = OutboundWriteHandle::new();
        self.enqueue_item_nonblocking(OutboundItem {
            message,
            cancel_handle: Some(handle.clone()),
            on_complete: Some(Box::new(on_complete)),
        });
        handle
    }

    /// Enqueues an arbitrary protocol [`Message`], awaiting bounded queue backpressure, and
    /// invokes `on_complete` once the frame has been encoded, written, and flushed to the
    /// underlying stream (or failed / closed).
    pub async fn send_message_async_with_callback<F>(
        &self,
        message: Message,
        on_complete: F,
    ) -> OutboundWriteHandle
    where
        F: FnOnce(Result<(), String>) + Send + 'static,
    {
        let handle = OutboundWriteHandle::new();
        self.enqueue_item_async(OutboundItem {
            message,
            cancel_handle: Some(handle.clone()),
            on_complete: Some(Box::new(on_complete)),
        })
        .await;
        handle
    }

    fn enqueue_item_nonblocking(&self, item: OutboundItem) {
        if !self.is_active() {
            let msg = format!(
                "Failed to send request to {}: channel is closed",
                self.inner().remote_addr_display()
            );
            item.complete_err(msg);
            return;
        }
        if let Err(err) = self.inner().outbound_tx.try_send(item) {
            match err {
                mpsc::error::TrySendError::Full(item) => {
                    let msg = format!(
                        "Failed to send request to {}: outbound queue full",
                        self.inner().remote_addr_display()
                    );
                    item.complete_err(msg);
                }
                mpsc::error::TrySendError::Closed(item) => {
                    let msg = format!(
                        "Failed to send request to {}: channel closed",
                        self.inner().remote_addr_display()
                    );
                    item.complete_err(msg);
                }
            }
        }
    }

    async fn enqueue_item_async(&self, item: OutboundItem) {
        if !self.is_active() {
            let msg = format!(
                "Failed to send request to {}: channel is closed",
                self.inner().remote_addr_display()
            );
            item.complete_err(msg);
            return;
        }
        if let Err(mpsc::error::SendError(item)) = self.inner().outbound_tx.send(item).await {
            let msg = format!(
                "Failed to send request to {}: channel closed",
                self.inner().remote_addr_display()
            );
            item.complete_err(msg);
        }
    }

    // -----------------------------------------------------------------------
    // Chunk Fetch
    // -----------------------------------------------------------------------

    /// Requests an entire chunk (`offset = 0`, `len = i32::MAX`) from a pre-negotiated stream.
    ///
    /// Uses Celeborn 0.7.0's exact wire format: an [`RpcRequest`] carrying a serialized
    /// `TransportMessage(CHUNK_FETCH_REQUEST = 63, PbChunkFetchRequest)`.
    pub fn fetch_chunk(
        &self,
        stream_id: i64,
        chunk_index: i32,
        fetch_data_timeout: Duration,
        callback: Arc<dyn ChunkReceivedCallback>,
    ) -> OutboundWriteHandle {
        self.fetch_chunk_slice(
            stream_id,
            chunk_index,
            0,
            i32::MAX,
            fetch_data_timeout,
            callback,
        )
    }

    /// Requests a byte sub-range `[offset, offset + len)` of a chunk from a pre-negotiated stream.
    pub fn fetch_chunk_slice(
        &self,
        stream_id: i64,
        chunk_index: i32,
        offset: i32,
        len: i32,
        fetch_data_timeout: Duration,
        callback: Arc<dyn ChunkReceivedCallback>,
    ) -> OutboundWriteHandle {
        let slice = StreamChunkSlice::with_range(stream_id, chunk_index, offset, len);
        debug!(
            slice = %slice,
            remote = %self.inner().remote_addr_display(),
            "Sending fetch chunk request {} to {}.",
            slice,
            self.inner().remote_addr_display()
        );

        let write_handle = OutboundWriteHandle::new();
        let mut info = FetchRequestInfo::with_timeout(fetch_data_timeout, callback.clone());
        info.set_cancel_handle(write_handle.clone());

        if let Err(err) = self.inner().handler.try_add_fetch_request(slice, info) {
            write_handle.mark_failure(err.to_string());
            callback.on_failure(chunk_index, err);
            return write_handle;
        }

        let pb_req = PbChunkFetchRequest {
            stream_chunk_slice: Some(slice.to_proto()),
        };
        let payload =
            TransportMessage::from_proto(ProtoMessageType::ChunkFetchRequest, &pb_req).to_bytes();
        let rpc_req = RpcRequest::new(Self::next_request_id(), ManagedBuffer::from_bytes(payload));

        let inner = Arc::clone(self.inner());
        let on_complete: WriteCompletionHook = Box::new(move |res| {
            if let Err(err_msg) = res {
                let formatted = format!(
                    "Failed to send request {} to {}: {}, channel will be closed",
                    slice,
                    inner.remote_addr_display(),
                    err_msg
                );
                warn!("{}", formatted);
                inner.mark_closed();
                inner.handler.handle_fetch_failure(&slice, &formatted);
            }
        });

        self.enqueue_item_nonblocking(OutboundItem {
            message: Message::Request(RequestMessage::RpcRequest(rpc_req)),
            cancel_handle: Some(write_handle.clone()),
            on_complete: Some(on_complete),
        });
        write_handle
    }

    /// Async convenience wrapper around [`Self::fetch_chunk_slice`], awaiting either the received
    /// chunk buffer or timeout/error.
    pub async fn fetch_chunk_async(
        &self,
        stream_id: i64,
        chunk_index: i32,
        offset: i32,
        len: i32,
        timeout: Duration,
    ) -> CelebornResult<ManagedBuffer> {
        let slice = StreamChunkSlice::with_range(stream_id, chunk_index, offset, len);
        let (callback, rx) = OneshotChunkCallback::pair();
        let handle = self.fetch_chunk_slice(stream_id, chunk_index, offset, len, timeout, callback);

        let wait_fut = async move {
            rx.await.map_err(|_| {
                CelebornError::Io(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    format!("Fetch request {slice} cancelled"),
                ))
            })?
        };

        if timeout.is_zero() {
            return wait_fut.await.map(|(_, buf)| buf);
        }

        match tokio::time::timeout(timeout, wait_fut).await {
            Ok(res) => res.map(|(_, buf)| buf),
            Err(_) => {
                handle.cancel();
                let _ = self.inner().handler.remove_fetch_request(&slice);
                Err(CelebornError::celeborn_io_status(
                    StatusCode::FetchDataTimeout,
                ))
            }
        }
    }

    // -----------------------------------------------------------------------
    // Control / Data RPCs
    // -----------------------------------------------------------------------

    /// Sends an opaque RPC payload to the remote server and delivers the reply to `callback`.
    ///
    /// Returns the assigned `request_id`.
    pub fn send_rpc(&self, message: Bytes, callback: Arc<dyn RpcResponseCallback>) -> i64 {
        trace!(
            remote = %self.inner().remote_addr_display(),
            "Sending RPC to {}",
            self.inner().remote_addr_display()
        );
        let request_id = Self::next_request_id();
        if let Err(err) = self
            .inner()
            .handler
            .try_add_rpc_request(request_id, callback.clone())
        {
            callback.on_failure(err);
            return request_id;
        }

        let inner = Arc::clone(self.inner());
        let on_complete: WriteCompletionHook = Box::new(move |res| {
            if let Err(err_msg) = res {
                let formatted = format!(
                    "Failed to send request RPC {} to {}: {}, channel will be closed",
                    request_id,
                    inner.remote_addr_display(),
                    err_msg
                );
                warn!("{}", formatted);
                inner.mark_closed();
                inner.handler.handle_rpc_failure(request_id, &formatted);
            }
        });

        let rpc_req = RpcRequest::new(request_id, ManagedBuffer::from_bytes(message));
        self.enqueue_item_nonblocking(OutboundItem {
            message: Message::Request(RequestMessage::RpcRequest(rpc_req)),
            cancel_handle: None,
            on_complete: Some(on_complete),
        });
        request_id
    }

    /// Sends an RPC frame without registering a response callback (mirrors 1-arg `sendRpc`).
    pub fn send_rpc_no_reply(&self, message: Bytes) -> CelebornResult<i64> {
        trace!(
            remote = %self.inner().remote_addr_display(),
            "Sending RPC to {}",
            self.inner().remote_addr_display()
        );
        let request_id = Self::next_request_id();
        let rpc_req = RpcRequest::new(request_id, ManagedBuffer::from_bytes(message));
        self.send_message(Message::Request(RequestMessage::RpcRequest(rpc_req)))?;
        Ok(request_id)
    }

    /// Asynchronously sends an RPC payload and awaits the server's reply within `timeout`.
    ///
    /// Async idiomatic counterpart to Java's `sendRpcSync(ByteBuffer, long)`.
    pub async fn send_rpc_async(&self, message: Bytes, timeout: Duration) -> CelebornResult<Bytes> {
        let request_id = Self::next_request_id();
        let (callback, rx) = OneshotRpcCallback::pair();
        self.inner()
            .handler
            .try_add_rpc_request(request_id, callback)?;

        let inner = Arc::clone(self.inner());
        let on_complete: WriteCompletionHook = Box::new(move |res| {
            if let Err(err_msg) = res {
                let formatted = format!(
                    "Failed to send request RPC {} to {}: {}, channel will be closed",
                    request_id,
                    inner.remote_addr_display(),
                    err_msg
                );
                warn!("{}", formatted);
                inner.mark_closed();
                inner.handler.handle_rpc_failure(request_id, &formatted);
            }
        });

        let rpc_req = RpcRequest::new(request_id, ManagedBuffer::from_bytes(message));
        let item = OutboundItem {
            message: Message::Request(RequestMessage::RpcRequest(rpc_req)),
            cancel_handle: None,
            on_complete: Some(on_complete),
        };

        let send_and_wait = async move {
            self.enqueue_item_async(item).await;
            rx.await.map_err(|_| {
                CelebornError::Io(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    format!(
                        "RPC {} to {} cancelled before response",
                        request_id,
                        self.inner().remote_addr_display()
                    ),
                ))
            })?
        };

        if timeout.is_zero() {
            return send_and_wait.await;
        }

        match tokio::time::timeout(timeout, send_and_wait).await {
            Ok(res) => res,
            Err(_) => {
                let _ = self.inner().handler.remove_rpc_request(request_id);
                Err(CelebornError::rpc_timeout(format!(
                    "RPC {} to {} timed out after {} ms",
                    request_id,
                    self.inner().remote_addr_display(),
                    timeout.as_millis()
                )))
            }
        }
    }

    /// Asynchronously sends an RPC payload, delivering the outcome to `callback` within `timeout`.
    pub async fn send_rpc_async_with_callback(
        &self,
        message: Bytes,
        callback: Arc<dyn RpcResponseCallback>,
        timeout: Duration,
    ) -> CelebornResult<()> {
        match self.send_rpc_async(message, timeout).await {
            Ok(resp) => {
                callback.on_success(resp);
                Ok(())
            }
            Err(err) => {
                let msg = err.to_string();
                callback.on_failure(err);
                Err(CelebornError::celeborn_io(format!(
                    "Exception in send_rpc_async_with_callback to {}: {}",
                    self.inner().remote_addr_display(),
                    msg
                )))
            }
        }
    }

    /// Synchronously sends an RPC payload and blocks the calling OS thread until the reply arrives
    /// or `timeout` elapses.
    ///
    /// Prefer [`Self::send_rpc_async`] from async Tokio tasks.
    pub fn send_rpc_sync(&self, message: Bytes, timeout: Duration) -> CelebornResult<Bytes> {
        let (callback, rx) = SyncRpcCallback::pair();
        let request_id = self.send_rpc(message, callback);
        let res = if timeout.is_zero() {
            rx.recv().map_err(|_| {
                CelebornError::Io(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    format!(
                        "Connection to {} closed during send_rpc_sync",
                        self.inner().remote_addr_display()
                    ),
                ))
            })?
        } else {
            match rx.recv_timeout(timeout) {
                Ok(inner_res) => inner_res,
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                    let _ = self.inner().handler.remove_rpc_request(request_id);
                    Err(CelebornError::rpc_timeout(format!(
                        "Exception in sendRpcSync to: {} (timed out after {} ms)",
                        self.inner().remote_addr_display(),
                        timeout.as_millis()
                    )))
                }
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                    Err(CelebornError::Io(io::Error::new(
                        io::ErrorKind::ConnectionReset,
                        format!(
                            "Connection to {} closed during send_rpc_sync",
                            self.inner().remote_addr_display()
                        ),
                    )))
                }
            }
        };
        res
    }

    /// Sends a fire-and-forget [`OneWayMessage`] with no reply expected.
    pub fn send(&self, message: Bytes) -> CelebornResult<()> {
        let one_way = OneWayMessage::new(ManagedBuffer::from_bytes(message));
        self.send_message(Message::Request(RequestMessage::OneWayMessage(one_way)))
    }

    /// Async counterpart to [`Self::send`].
    pub async fn send_async(&self, message: Bytes) -> CelebornResult<()> {
        let one_way = OneWayMessage::new(ManagedBuffer::from_bytes(message));
        self.send_message_async(Message::Request(RequestMessage::OneWayMessage(one_way)))
            .await
    }

    // -----------------------------------------------------------------------
    // PushData / PushMergedData
    // -----------------------------------------------------------------------

    /// Sends a [`PushData`] frame and tracks its response and deadline.
    pub fn push_data(
        &self,
        push_data: PushData,
        push_data_timeout: Duration,
        callback: Arc<dyn RpcResponseCallback>,
    ) -> OutboundWriteHandle {
        self.push_data_with_sendout_callback(push_data, push_data_timeout, callback, None)
    }

    /// Sends a [`PushData`] frame with an optional `rpc_sendout_callback` invoked once the socket
    /// write finishes (whether it succeeded or failed), mirroring `PushChannelListener`.
    pub fn push_data_with_sendout_callback(
        &self,
        mut push_data: PushData,
        push_data_timeout: Duration,
        callback: Arc<dyn RpcResponseCallback>,
        rpc_sendout_callback: Option<Box<dyn FnOnce() + Send>>,
    ) -> OutboundWriteHandle {
        trace!(
            remote = %self.inner().remote_addr_display(),
            "Pushing data to {}",
            self.inner().remote_addr_display()
        );
        let request_id = Self::next_request_id();
        push_data.request_id = request_id;

        let write_handle = OutboundWriteHandle::new();
        let mut info = PushRequestInfo::with_timeout(push_data_timeout, callback.clone());
        info.set_cancel_handle(write_handle.clone());

        if let Err(err) = self.inner().handler.try_add_push_request(request_id, info) {
            write_handle.mark_failure(err.to_string());
            callback.on_failure(err);
            if let Some(sendout) = rpc_sendout_callback {
                sendout();
            }
            return write_handle;
        }

        let inner = Arc::clone(self.inner());
        let on_complete: WriteCompletionHook = Box::new(move |res| {
            if let Err(err_msg) = res {
                let formatted = format!(
                    "Failed to send request PUSH {} to {}: {}, channel will be closed",
                    request_id,
                    inner.remote_addr_display(),
                    err_msg
                );
                warn!("{}", formatted);
                inner.mark_closed();
                inner.handler.handle_push_failure(request_id, &formatted);
            }
            if let Some(sendout) = rpc_sendout_callback {
                sendout();
            }
        });

        self.enqueue_item_nonblocking(OutboundItem {
            message: Message::Request(RequestMessage::PushData(push_data)),
            cancel_handle: Some(write_handle.clone()),
            on_complete: Some(on_complete),
        });
        write_handle
    }

    /// Non-blocking fast-path variant of [`Self::push_data`] that reserves outbound queue space
    /// before registering the request. Returns `Err(push_data)` without closing the channel if
    /// the channel is inactive or the outbound queue is momentarily full so callers can fall back
    /// to [`Self::push_data_async`] with backpressure.
    pub(crate) fn try_push_data(
        &self,
        mut push_data: PushData,
        push_data_timeout: Duration,
        callback: Arc<dyn RpcResponseCallback>,
    ) -> Result<OutboundWriteHandle, PushData> {
        if !self.is_active() {
            return Err(push_data);
        }
        let Ok(permit) = self.inner().outbound_tx.try_reserve() else {
            return Err(push_data);
        };

        let request_id = Self::next_request_id();
        push_data.request_id = request_id;

        let write_handle = OutboundWriteHandle::new();
        let mut info = PushRequestInfo::with_timeout(push_data_timeout, callback.clone());
        info.set_cancel_handle(write_handle.clone());

        if let Err(err) = self.inner().handler.try_add_push_request(request_id, info) {
            write_handle.mark_failure(err.to_string());
            callback.on_failure(err);
            return Ok(write_handle);
        }

        let inner = Arc::clone(self.inner());
        let on_complete: WriteCompletionHook = Box::new(move |res| {
            if let Err(err_msg) = res {
                let formatted = format!(
                    "Failed to send request PUSH {} to {}: {}, channel will be closed",
                    request_id,
                    inner.remote_addr_display(),
                    err_msg
                );
                warn!("{}", formatted);
                inner.mark_closed();
                inner.handler.handle_push_failure(request_id, &formatted);
            }
        });

        permit.send(OutboundItem {
            message: Message::Request(RequestMessage::PushData(push_data)),
            cancel_handle: Some(write_handle.clone()),
            on_complete: Some(on_complete),
        });
        Ok(write_handle)
    }

    /// Async convenience helper that sends a [`PushData`] frame and awaits the server's reply.
    pub async fn push_data_async(
        &self,
        mut push_data: PushData,
        push_data_timeout: Duration,
    ) -> CelebornResult<Bytes> {
        let request_id = Self::next_request_id();
        push_data.request_id = request_id;

        let write_handle = OutboundWriteHandle::new();
        let (callback, rx) = OneshotRpcCallback::pair();
        let mut info = PushRequestInfo::with_timeout(push_data_timeout, callback);
        info.set_cancel_handle(write_handle.clone());
        self.inner()
            .handler
            .try_add_push_request(request_id, info)?;

        let inner = Arc::clone(self.inner());
        let on_complete: WriteCompletionHook = Box::new(move |res| {
            if let Err(err_msg) = res {
                let formatted = format!(
                    "Failed to send request PUSH {} to {}: {}, channel will be closed",
                    request_id,
                    inner.remote_addr_display(),
                    err_msg
                );
                warn!("{}", formatted);
                inner.mark_closed();
                inner.handler.handle_push_failure(request_id, &formatted);
            }
        });

        let item = OutboundItem {
            message: Message::Request(RequestMessage::PushData(push_data)),
            cancel_handle: Some(write_handle.clone()),
            on_complete: Some(on_complete),
        };

        let fut = async move {
            self.enqueue_item_async(item).await;
            rx.await.map_err(|_| {
                CelebornError::Io(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    format!("PushData {request_id} cancelled"),
                ))
            })?
        };

        if push_data_timeout.is_zero() {
            return fut.await;
        }

        match tokio::time::timeout(push_data_timeout, fut).await {
            Ok(res) => res,
            Err(_) => {
                write_handle.cancel();
                let _ = self.inner().handler.remove_push_request(request_id);
                Err(self.inner().handler.push_timeout_error())
            }
        }
    }

    /// Sends a [`PushMergedData`] frame and tracks its response and deadline.
    pub fn push_merged_data(
        &self,
        mut push_merged_data: PushMergedData,
        push_data_timeout: Duration,
        callback: Arc<dyn RpcResponseCallback>,
    ) -> OutboundWriteHandle {
        trace!(
            remote = %self.inner().remote_addr_display(),
            "Pushing merged data to {}",
            self.inner().remote_addr_display()
        );
        let request_id = Self::next_request_id();
        push_merged_data.request_id = request_id;

        let write_handle = OutboundWriteHandle::new();
        let mut info = PushRequestInfo::with_timeout(push_data_timeout, callback.clone());
        info.set_cancel_handle(write_handle.clone());

        if let Err(err) = self.inner().handler.try_add_push_request(request_id, info) {
            write_handle.mark_failure(err.to_string());
            callback.on_failure(err);
            return write_handle;
        }

        let inner = Arc::clone(self.inner());
        let on_complete: WriteCompletionHook = Box::new(move |res| {
            if let Err(err_msg) = res {
                let formatted = format!(
                    "Failed to send request PUSH {} to {}: {}, channel will be closed",
                    request_id,
                    inner.remote_addr_display(),
                    err_msg
                );
                warn!("{}", formatted);
                inner.mark_closed();
                inner.handler.handle_push_failure(request_id, &formatted);
            }
        });

        self.enqueue_item_nonblocking(OutboundItem {
            message: Message::Request(RequestMessage::PushMergedData(push_merged_data)),
            cancel_handle: Some(write_handle.clone()),
            on_complete: Some(on_complete),
        });
        write_handle
    }

    /// Non-blocking fast-path variant of [`Self::push_merged_data`] that reserves outbound queue
    /// space before registering the request. Returns `Err(push_merged_data)` without closing the
    /// channel if the channel is inactive or momentarily full so callers can fall back to
    /// [`Self::push_merged_data_async`] with backpressure.
    pub(crate) fn try_push_merged_data(
        &self,
        mut push_merged_data: PushMergedData,
        push_data_timeout: Duration,
        callback: Arc<dyn RpcResponseCallback>,
    ) -> Result<OutboundWriteHandle, Box<PushMergedData>> {
        if !self.is_active() {
            return Err(Box::new(push_merged_data));
        }
        let Ok(permit) = self.inner().outbound_tx.try_reserve() else {
            return Err(Box::new(push_merged_data));
        };

        let request_id = Self::next_request_id();
        push_merged_data.request_id = request_id;

        let write_handle = OutboundWriteHandle::new();
        let mut info = PushRequestInfo::with_timeout(push_data_timeout, callback.clone());
        info.set_cancel_handle(write_handle.clone());

        if let Err(err) = self.inner().handler.try_add_push_request(request_id, info) {
            write_handle.mark_failure(err.to_string());
            callback.on_failure(err);
            return Ok(write_handle);
        }

        let inner = Arc::clone(self.inner());
        let on_complete: WriteCompletionHook = Box::new(move |res| {
            if let Err(err_msg) = res {
                let formatted = format!(
                    "Failed to send request PUSH {} to {}: {}, channel will be closed",
                    request_id,
                    inner.remote_addr_display(),
                    err_msg
                );
                warn!("{}", formatted);
                inner.mark_closed();
                inner.handler.handle_push_failure(request_id, &formatted);
            }
        });

        permit.send(OutboundItem {
            message: Message::Request(RequestMessage::PushMergedData(push_merged_data)),
            cancel_handle: Some(write_handle.clone()),
            on_complete: Some(on_complete),
        });
        Ok(write_handle)
    }

    /// Async convenience helper that sends a [`PushMergedData`] frame and awaits the server's
    /// reply.
    pub async fn push_merged_data_async(
        &self,
        mut push_merged_data: PushMergedData,
        push_data_timeout: Duration,
    ) -> CelebornResult<Bytes> {
        let request_id = Self::next_request_id();
        push_merged_data.request_id = request_id;

        let write_handle = OutboundWriteHandle::new();
        let (callback, rx) = OneshotRpcCallback::pair();
        let mut info = PushRequestInfo::with_timeout(push_data_timeout, callback);
        info.set_cancel_handle(write_handle.clone());
        self.inner()
            .handler
            .try_add_push_request(request_id, info)?;

        let inner = Arc::clone(self.inner());
        let on_complete: WriteCompletionHook = Box::new(move |res| {
            if let Err(err_msg) = res {
                let formatted = format!(
                    "Failed to send request PUSH {} to {}: {}, channel will be closed",
                    request_id,
                    inner.remote_addr_display(),
                    err_msg
                );
                warn!("{}", formatted);
                inner.mark_closed();
                inner.handler.handle_push_failure(request_id, &formatted);
            }
        });

        let item = OutboundItem {
            message: Message::Request(RequestMessage::PushMergedData(push_merged_data)),
            cancel_handle: Some(write_handle.clone()),
            on_complete: Some(on_complete),
        };

        let fut = async move {
            self.enqueue_item_async(item).await;
            rx.await.map_err(|_| {
                CelebornError::Io(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    format!("PushMergedData {request_id} cancelled"),
                ))
            })?
        };

        if push_data_timeout.is_zero() {
            return fut.await;
        }

        match tokio::time::timeout(push_data_timeout, fut).await {
            Ok(res) => res,
            Err(_) => {
                write_handle.cancel();
                let _ = self.inner().handler.remove_push_request(request_id);
                Err(self.inner().handler.push_timeout_error())
            }
        }
    }
}

impl SaslClientContext for TransportClient {
    fn client_id(&self) -> Option<String> {
        TransportClient::client_id(self)
    }

    fn set_client_id(&self, client_id: String) {
        if let Err(err) = self.try_set_client_id(client_id) {
            error!(error = %err, "Refusing to overwrite already-bound TransportClient client_id");
        }
    }

    fn peer_addr(&self) -> Option<SocketAddr> {
        self.socket_address()
    }
}

impl SaslRpcTransport for TransportClient {
    fn send_rpc<'a>(
        &'a self,
        payload: Bytes,
        timeout: Duration,
    ) -> Pin<Box<dyn Future<Output = Result<Bytes, SaslError>> + Send + 'a>> {
        Box::pin(async move {
            self.send_rpc_async(payload, timeout)
                .await
                .map_err(celeborn_error_to_sasl_error)
        })
    }
}

impl BlockingSaslRpcTransport for TransportClient {
    fn send_rpc_sync(&self, payload: Bytes, timeout: Duration) -> Result<Bytes, SaslError> {
        TransportClient::send_rpc_sync(self, payload, timeout).map_err(celeborn_error_to_sasl_error)
    }
}

fn celeborn_error_to_sasl_error(err: CelebornError) -> SaslError {
    match err {
        CelebornError::RpcTimeout { message, .. } | CelebornError::SaslTimeout { message, .. } => {
            SaslError::Timeout(message)
        }
        CelebornError::Io(io_err) if io_err.kind() == io::ErrorKind::TimedOut => {
            SaslError::Timeout(io_err.to_string())
        }
        other => SaslError::Transport(other.to_string()),
    }
}

// ---------------------------------------------------------------------------
// Connection Reader & Writer Background Loops
// ---------------------------------------------------------------------------

enum PendingVectoredSlice {
    Header(std::ops::Range<usize>),
    Body(usize),
}

async fn write_all_vectored_slices<W: AsyncWrite + Unpin>(
    writer: &mut W,
    slices: &[&[u8]],
) -> io::Result<()> {
    const MAX_IOV: usize = 64;
    let mut idx = 0usize;
    let mut partial_off = 0usize;
    let mut iov: [io::IoSlice<'_>; MAX_IOV] = [io::IoSlice::new(&[]); MAX_IOV];

    while idx < slices.len() {
        if partial_off >= slices[idx].len() {
            idx += 1;
            partial_off = 0;
            continue;
        }

        let mut count = 0usize;
        let mut scan = idx;
        while scan < slices.len() && count < MAX_IOV {
            let s = if scan == idx {
                &slices[scan][partial_off..]
            } else {
                slices[scan]
            };
            if !s.is_empty() {
                iov[count] = io::IoSlice::new(s);
                count += 1;
            }
            scan += 1;
        }
        if count == 0 {
            break;
        }

        let mut written = if count == 1 {
            writer.write(iov[0].as_ref()).await?
        } else {
            writer.write_vectored(&iov[..count]).await?
        };
        if written == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "failed to write whole vectored batch",
            ));
        }

        while written > 0 && idx < slices.len() {
            let avail = slices[idx].len() - partial_off;
            if written < avail {
                partial_off += written;
                written = 0;
            } else {
                written -= avail;
                idx += 1;
                partial_off = 0;
            }
        }
    }

    Ok(())
}

async fn flush_vectored_batch<W: AsyncWrite + Unpin>(
    writer: &mut W,
    header_buf: &mut BytesMut,
    pending_bodies: &mut Vec<ManagedBuffer>,
    pending_slices: &mut Vec<PendingVectoredSlice>,
) -> io::Result<()> {
    if pending_slices.is_empty() {
        return Ok(());
    }

    let mut slice_refs: Vec<&[u8]> = Vec::with_capacity(pending_slices.len());
    for entry in pending_slices.iter() {
        match entry {
            PendingVectoredSlice::Header(range) => {
                let slice = &header_buf[range.clone()];
                if !slice.is_empty() {
                    slice_refs.push(slice);
                }
            }
            PendingVectoredSlice::Body(body_idx) => match &pending_bodies[*body_idx] {
                ManagedBuffer::Netty(b) => {
                    if !b.is_empty() {
                        slice_refs.push(b.as_slice());
                    }
                }
                ManagedBuffer::Nio(b) => {
                    if !b.is_empty() {
                        slice_refs.push(b.as_slice());
                    }
                }
                ManagedBuffer::Composite(c) => {
                    for comp in c.components() {
                        if !comp.is_empty() {
                            slice_refs.push(comp);
                        }
                    }
                }
                ManagedBuffer::FileSegment(_) => {
                    debug_assert!(
                        false,
                        "file segments must be streamed outside vectored batch"
                    );
                }
            },
        }
    }

    let res = write_all_vectored_slices(writer, &slice_refs).await;
    drop(slice_refs);
    pending_slices.clear();
    pending_bodies.clear();
    header_buf.clear();
    res
}

#[allow(clippy::too_many_arguments)]
async fn run_writer_loop<W>(
    mut writer: W,
    mut outbound_rx: mpsc::Receiver<OutboundItem>,
    plain_encoder: MessageEncoder,
    ssl_encoder: SslMessageEncoder,
    is_tls: bool,
    enable_heartbeat: bool,
    heartbeat_interval: Duration,
    inner: Arc<ClientInner>,
) where
    W: FileSendWriter,
{
    let mut heartbeat_ticker = if enable_heartbeat && !heartbeat_interval.is_zero() {
        let mut ticker = tokio::time::interval(heartbeat_interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        Some(ticker)
    } else {
        None
    };

    let mut batch: Vec<OutboundItem> = Vec::with_capacity(MAX_WRITE_BATCH_SIZE);
    let mut written_items: Vec<(OutboundCompletion, Option<String>)> =
        Vec::with_capacity(MAX_WRITE_BATCH_SIZE);
    let mut header_buf = BytesMut::with_capacity(MAX_WRITE_BATCH_SIZE * 64);
    let mut pending_bodies: Vec<ManagedBuffer> = Vec::with_capacity(MAX_WRITE_BATCH_SIZE);
    let mut pending_slices: Vec<PendingVectoredSlice> =
        Vec::with_capacity(MAX_WRITE_BATCH_SIZE * 2);

    loop {
        let close_fut = inner.close_notify.notified();
        tokio::pin!(close_fut);

        if !inner.is_open.load(Ordering::Acquire) {
            break;
        }

        let next_event = tokio::select! {
            biased;
            _ = &mut close_fut => None,
            _ = async {
                if let Some(ref mut ticker) = heartbeat_ticker {
                    ticker.tick().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => Some(WriterEvent::Heartbeat),
            maybe_item = outbound_rx.recv() => maybe_item.map(WriterEvent::Item),
        };

        let Some(event) = next_event else {
            break;
        };

        match event {
            WriterEvent::Heartbeat => {
                debug!(
                    remote = %inner.remote_addr_display(),
                    "Send heartbeat to {}.",
                    inner.remote_addr_display()
                );
                let hb = Message::Request(RequestMessage::Heartbeat(Heartbeat));
                let write_res = if is_tls {
                    ssl_encoder.write_message(hb, &mut writer).await
                } else {
                    plain_encoder.write_message(hb, &mut writer).await
                };
                if let Err(err) = write_res {
                    warn!(
                        remote = %inner.remote_addr_display(),
                        error = %err,
                        "Failed to write heartbeat; closing connection"
                    );
                    inner.mark_closed();
                    break;
                }
                if let Err(err) = writer.flush().await {
                    warn!(
                        remote = %inner.remote_addr_display(),
                        error = %err,
                        "Failed to flush heartbeat; closing connection"
                    );
                    inner.mark_closed();
                    break;
                }
                inner.touch_activity();
            }
            WriterEvent::Item(first_item) => {
                batch.clear();
                batch.push(first_item);
                while batch.len() < MAX_WRITE_BATCH_SIZE {
                    match outbound_rx.try_recv() {
                        Ok(item) => batch.push(item),
                        Err(_) => break,
                    }
                }

                written_items.clear();
                header_buf.clear();
                pending_bodies.clear();
                pending_slices.clear();
                let mut write_error: Option<String> = None;

                let mut drain = batch.drain(..);
                if is_tls {
                    while let Some(item) = drain.next() {
                        if item
                            .cancel_handle
                            .as_ref()
                            .is_some_and(OutboundWriteHandle::is_cancelled)
                        {
                            trace!("Skipping cancelled outbound frame");
                            continue;
                        }
                        let (msg, completion) = item.into_parts();
                        match ssl_encoder
                            .write_message_with_body_status(msg, &mut writer)
                            .await
                        {
                            Ok((_, body_error)) => {
                                written_items.push((completion, body_error));
                            }
                            Err(err) => {
                                let err_str = err.to_string();
                                completion.complete_err(err_str.clone());
                                for remaining in drain {
                                    remaining.complete_err(err_str.clone());
                                }
                                write_error = Some(err_str);
                                break;
                            }
                        }
                    }
                } else {
                    while let Some(item) = drain.next() {
                        if item
                            .cancel_handle
                            .as_ref()
                            .is_some_and(OutboundWriteHandle::is_cancelled)
                        {
                            trace!("Skipping cancelled outbound frame");
                            continue;
                        }
                        let (msg, completion) = item.into_parts();
                        if msg.body().is_some_and(ManagedBuffer::is_file_segment) {
                            if let Err(err) = flush_vectored_batch(
                                &mut writer,
                                &mut header_buf,
                                &mut pending_bodies,
                                &mut pending_slices,
                            )
                            .await
                            {
                                let err_str = err.to_string();
                                completion.complete_err(err_str.clone());
                                for remaining in drain {
                                    remaining.complete_err(err_str.clone());
                                }
                                write_error = Some(err_str);
                                break;
                            }
                            match plain_encoder
                                .write_message_to_transport(msg, &mut writer)
                                .await
                            {
                                Ok((_, body_error)) => {
                                    written_items.push((completion, body_error));
                                }
                                Err(err) => {
                                    let err_str = err.to_string();
                                    completion.complete_err(err_str.clone());
                                    for remaining in drain {
                                        remaining.complete_err(err_str.clone());
                                    }
                                    write_error = Some(err_str);
                                    break;
                                }
                            }
                        } else {
                            let body_size = msg.body().map_or(0, ManagedBuffer::size);
                            match plain_encoder.encode_wire_header_into(
                                &msg,
                                body_size,
                                &mut header_buf,
                            ) {
                                Ok(hdr_range) => {
                                    if let Some(PendingVectoredSlice::Header(prev)) =
                                        pending_slices.last_mut()
                                    {
                                        if prev.end == hdr_range.start {
                                            prev.end = hdr_range.end;
                                        } else {
                                            pending_slices
                                                .push(PendingVectoredSlice::Header(hdr_range));
                                        }
                                    } else {
                                        pending_slices
                                            .push(PendingVectoredSlice::Header(hdr_range));
                                    }
                                    if let Some(body) = msg.into_body().filter(|b| !b.is_empty()) {
                                        let body_idx = pending_bodies.len();
                                        pending_bodies.push(body);
                                        pending_slices.push(PendingVectoredSlice::Body(body_idx));
                                    }
                                    written_items.push((completion, None));
                                }
                                Err(err) => {
                                    let err_str = err.to_string();
                                    completion.complete_err(err_str.clone());
                                    for remaining in drain {
                                        remaining.complete_err(err_str.clone());
                                    }
                                    write_error = Some(err_str);
                                    break;
                                }
                            }
                        }
                    }

                    if write_error.is_none() && !pending_slices.is_empty() {
                        if let Err(err) = flush_vectored_batch(
                            &mut writer,
                            &mut header_buf,
                            &mut pending_bodies,
                            &mut pending_slices,
                        )
                        .await
                        {
                            write_error = Some(err.to_string());
                        }
                    }
                }

                if let Some(err_str) = write_error {
                    for (completion, _) in written_items.drain(..) {
                        completion.complete_err(err_str.clone());
                    }
                    inner.mark_closed();
                    break;
                }

                if !written_items.is_empty() {
                    if let Err(err) = writer.flush().await {
                        let err_str = err.to_string();
                        for (completion, _) in written_items.drain(..) {
                            completion.complete_err(err_str.clone());
                        }
                        inner.mark_closed();
                        break;
                    }
                    inner.touch_activity();
                    for (completion, body_error) in written_items.drain(..) {
                        if let Some(err_str) = body_error {
                            completion.complete_err(err_str);
                        } else {
                            completion.complete_ok();
                        }
                    }
                }
            }
        }
    }

    // Drain any items still buffered in the outbound channel so their callbacks fail promptly.
    outbound_rx.close();
    while let Some(item) = outbound_rx.recv().await {
        if !item
            .cancel_handle
            .as_ref()
            .is_some_and(OutboundWriteHandle::is_cancelled)
        {
            item.complete_err("Connection closed".to_string());
        }
    }

    let _ = writer.shutdown().await;
}

enum WriterEvent {
    Heartbeat,
    Item(OutboundItem),
}

#[allow(clippy::too_many_arguments)]
async fn run_reader_loop<R>(
    mut reader: R,
    mut decoder: TransportFrameDecoder,
    inner: Arc<ClientInner>,
    weak_lifecycle: std::sync::Weak<ClientLifecycle>,
    inbound_handler: Option<Arc<dyn InboundMessageHandler>>,
    connection_timeout: Duration,
    close_idle_connections: bool,
    enable_heartbeat: bool,
    module_name: String,
) where
    R: AsyncRead + Unpin,
{
    let mut read_buf = BytesMut::with_capacity(INITIAL_READ_BUF_CAPACITY);
    let mut had_exception = false;

    let has_idle_timeout = !connection_timeout.is_zero();
    let idle_sleep = tokio::time::sleep(if has_idle_timeout {
        connection_timeout
    } else {
        Duration::from_secs(3600)
    });
    tokio::pin!(idle_sleep);

    'outer: loop {
        // Decode all complete frames currently buffered.
        loop {
            match decoder.decode(&mut read_buf) {
                Ok(Some(msg)) => {
                    inner.touch_read();
                    match msg {
                        Message::Response(resp) => {
                            inner.handler.handle(resp);
                        }
                        Message::Request(RequestMessage::Heartbeat(hb)) => {
                            debug!(
                                remote = %inner.remote_addr_display(),
                                "Received heartbeat from {}.",
                                inner.remote_addr_display()
                            );
                            if !enable_heartbeat {
                                // Echo heartbeat to prevent reader idleness on peer.
                                let _ = inner.outbound_tx.try_send(OutboundItem::plain(
                                    Message::Request(RequestMessage::Heartbeat(Heartbeat)),
                                ));
                            }
                            if let Some(ref handler) = inbound_handler {
                                if let Some(lifecycle) = weak_lifecycle.upgrade() {
                                    let client = TransportClient { lifecycle };
                                    handler.handle_request(&client, RequestMessage::Heartbeat(hb));
                                }
                            }
                        }
                        Message::Request(req) => {
                            if let Some(ref handler) = inbound_handler {
                                if let Some(lifecycle) = weak_lifecycle.upgrade() {
                                    let client = TransportClient { lifecycle };
                                    handler.handle_request(&client, req);
                                }
                            } else {
                                warn!(
                                    remote = %inner.remote_addr_display(),
                                    msg_type = ?req.msg_type(),
                                    "Received unexpected inbound request on client-only connection"
                                );
                            }
                        }
                    }
                }
                Ok(None) => break,
                Err(err) => {
                    let cause = err.to_string();
                    warn!(
                        remote = %inner.remote_addr_display(),
                        error = %cause,
                        "Protocol decode error on connection; closing"
                    );
                    had_exception = true;
                    inner.mark_closed();
                    if let Some(ref handler) = inbound_handler {
                        if let Some(lifecycle) = weak_lifecycle.upgrade() {
                            let client = TransportClient { lifecycle };
                            handler.exception_caught(&client, &cause);
                        }
                    }
                    inner.handler.exception_caught(&cause);
                    break 'outer;
                }
            }
        }

        if !inner.is_open.load(Ordering::Acquire) {
            break;
        }

        let spare = read_buf.capacity() - read_buf.len();
        if let Some(pending) = decoder.pending_header() {
            let needed = pending.frame_size().saturating_sub(read_buf.len());
            if spare < needed {
                read_buf.reserve(needed.max(MIN_READ_BUF_SPARE));
            }
        } else if spare < MIN_READ_BUF_SPARE {
            read_buf.reserve(INITIAL_READ_BUF_CAPACITY);
        }

        let close_fut = inner.close_notify.notified();
        tokio::pin!(close_fut);

        tokio::select! {
            biased;
            _ = &mut close_fut => {
                break 'outer;
            }
            _ = &mut idle_sleep, if has_idle_timeout => {
                let now_ns = inner.now_ns();
                let ref_ns = if enable_heartbeat {
                    inner.last_read_ns.load(Ordering::Acquire)
                } else {
                    inner.last_activity_ns.load(Ordering::Acquire)
                };
                let idle_elapsed = Duration::from_nanos(now_ns.saturating_sub(ref_ns));
                if idle_elapsed < connection_timeout {
                    let remaining = connection_timeout
                        .saturating_sub(idle_elapsed)
                        .max(Duration::from_millis(1));
                    idle_sleep
                        .as_mut()
                        .reset(tokio::time::Instant::now() + remaining);
                    continue;
                }
                let is_actually_overdue =
                    inner.handler.elapsed_since_last_request() > connection_timeout;
                if is_actually_overdue {
                    if inner.handler.has_outstanding_requests() {
                        error!(
                            remote = %inner.remote_addr_display(),
                            timeout_ms = connection_timeout.as_millis(),
                            module = %module_name,
                            "Connection to {} has been quiet for {} ms while there are outstanding requests. Assuming the connection is dead, consider adjusting celeborn.{}.io.connectionTimeout if this is wrong.",
                            inner.remote_addr_display(),
                            connection_timeout.as_millis(),
                            module_name
                        );
                    }
                    if close_idle_connections {
                        inner.mark_timed_out();
                        inner.mark_closed();
                        break 'outer;
                    }
                    // Reset baseline to avoid busy-spinning when close_idle_connections is false.
                    inner.touch_read();
                }
                idle_sleep
                    .as_mut()
                    .reset(tokio::time::Instant::now() + connection_timeout.max(Duration::from_millis(1)));
            }
            read_res = reader.read_buf(&mut read_buf) => {
                match read_res {
                    Ok(0) => {
                        if let Err(err) = decoder.decode_eof(&mut read_buf) {
                            debug!(
                                remote = %inner.remote_addr_display(),
                                error = %err,
                                "Trailing incomplete frame at EOF"
                            );
                        }
                        break 'outer;
                    }
                    Ok(_) => {
                        inner.touch_read();
                    }
                    Err(err) => {
                        let cause = err.to_string();
                        warn!(
                            remote = %inner.remote_addr_display(),
                            error = %cause,
                            "Exception in connection from {}",
                            inner.remote_addr_display()
                        );
                        had_exception = true;
                        inner.mark_closed();
                        if let Some(ref handler) = inbound_handler {
                            if let Some(lifecycle) = weak_lifecycle.upgrade() {
                                let client = TransportClient { lifecycle };
                                handler.exception_caught(&client, &cause);
                            }
                        }
                        inner.handler.exception_caught(&cause);
                        break 'outer;
                    }
                }
            }
        }
    }

    inner.mark_closed();
    if let Some(ref handler) = inbound_handler {
        if let Some(lifecycle) = weak_lifecycle.upgrade() {
            let client = TransportClient { lifecycle };
            handler.channel_inactive(&client);
        }
    }
    if !had_exception {
        inner.handler.channel_inactive();
    }
}

// ---------------------------------------------------------------------------
// TransportClientFactory & Builder
// ---------------------------------------------------------------------------

struct ClientSlot {
    client: RwLock<Option<TransportClient>>,
    connect_lock: AsyncMutex<()>,
}

impl ClientSlot {
    fn new() -> Self {
        Self {
            client: RwLock::new(None),
            connect_lock: AsyncMutex::new(()),
        }
    }
}

struct ClientPool {
    slots: Vec<ClientSlot>,
}

impl ClientPool {
    fn new(size: usize) -> Self {
        let mut slots = Vec::with_capacity(size);
        for _ in 0..size {
            slots.push(ClientSlot::new());
        }
        Self { slots }
    }

    fn has_active_client(&self) -> bool {
        self.slots
            .iter()
            .any(|slot| slot.client.read().as_ref().is_some_and(|c| c.is_active()))
    }
}

/// Builder for configuring and creating a [`TransportClientFactory`].
pub struct TransportClientFactoryBuilder {
    conf: TransportConf,
    client_bootstraps: Vec<Arc<dyn TransportClientBootstrap>>,
    ssl_factory: Option<SslFactory>,
    ssl_factory_explicit: bool,
    channels_limiter: Option<ChannelsLimiter>,
    inbound_handler: Option<Arc<dyn InboundMessageHandler>>,
    metrics_source: Option<Arc<AbstractSource>>,
    close_idle_connections: Option<bool>,
    enable_heartbeat: bool,
    outbound_queue_capacity: usize,
    max_outstanding_requests: usize,
    max_pooled_peers: usize,
}

impl TransportClientFactoryBuilder {
    /// Creates a new builder backed by module-scoped [`TransportConf`].
    pub fn new(conf: TransportConf) -> Self {
        Self {
            conf,
            client_bootstraps: Vec::new(),
            ssl_factory: None,
            ssl_factory_explicit: false,
            channels_limiter: None,
            inbound_handler: None,
            metrics_source: None,
            close_idle_connections: None,
            enable_heartbeat: false,
            outbound_queue_capacity: DEFAULT_OUTBOUND_QUEUE_CAPACITY,
            max_outstanding_requests: DEFAULT_MAX_OUTSTANDING_REQUESTS,
            max_pooled_peers: DEFAULT_MAX_POOLED_PEERS,
        }
    }

    /// Sets the list of once-per-connection client bootstraps (e.g. [`SaslClientBootstrap`]).
    pub fn client_bootstraps(mut self, bootstraps: Vec<Arc<dyn TransportClientBootstrap>>) -> Self {
        self.client_bootstraps = bootstraps;
        self
    }

    /// Appends a single client bootstrap.
    pub fn add_bootstrap(mut self, bootstrap: Arc<dyn TransportClientBootstrap>) -> Self {
        self.client_bootstraps.push(bootstrap);
        self
    }

    /// Injects an explicit [`SslFactory`] (overrides auto-building from `TransportConf`).
    pub fn ssl_factory(mut self, ssl_factory: Option<SslFactory>) -> Self {
        self.ssl_factory = ssl_factory;
        self.ssl_factory_explicit = true;
        self
    }

    /// Attaches a [`ChannelsLimiter`] for read-pause backpressure on client channels.
    pub fn channels_limiter(mut self, limiter: ChannelsLimiter) -> Self {
        self.channels_limiter = Some(limiter);
        self
    }

    /// Attaches an [`InboundMessageHandler`] for handling inbound requests on client channels.
    pub fn inbound_handler(mut self, handler: Arc<dyn InboundMessageHandler>) -> Self {
        self.inbound_handler = Some(handler);
        self
    }

    /// Attaches an [`AbstractSource`] for transfer metrics instrumentation.
    pub fn metrics_source(mut self, source: Arc<AbstractSource>) -> Self {
        self.metrics_source = Some(source);
        self
    }

    /// Explicitly configures whether idle connections are closed after `connection_timeout`.
    pub fn close_idle_connections(mut self, close: bool) -> Self {
        self.close_idle_connections = Some(close);
        self
    }

    /// Enables or disables periodic client-side heartbeats.
    pub fn enable_heartbeat(mut self, enable: bool) -> Self {
        self.enable_heartbeat = enable;
        self
    }

    /// Sets the bounded outbound frame queue capacity per connection.
    pub fn outbound_queue_capacity(mut self, capacity: usize) -> Self {
        self.outbound_queue_capacity = capacity.max(1);
        self
    }

    /// Sets the maximum number of concurrent in-flight requests per connection.
    pub fn max_outstanding_requests(mut self, max: usize) -> Self {
        self.max_outstanding_requests = max.max(1);
        self
    }

    /// Sets the maximum number of distinct peers cached in the connection pool.
    pub fn max_pooled_peers(mut self, max_peers: usize) -> Self {
        self.max_pooled_peers = max_peers.max(1);
        self
    }

    /// Builds the [`TransportClientFactory`].
    pub fn build(self) -> CelebornResult<TransportClientFactory> {
        let (ssl_factory, owns_ssl_factory) = if self.ssl_factory_explicit {
            (self.ssl_factory, false)
        } else {
            let built = SslFactory::from_transport_conf(&self.conf).map_err(|err| {
                CelebornError::invalid_config(format!("Failed to initialize SSLFactory: {err}"))
            })?;
            let owns = built.is_some();
            (built, owns)
        };

        let num_connections_per_peer =
            self.conf
                .num_connections_per_peer()
                .unwrap_or(1)
                .clamp(1, MAX_CONNECTIONS_PER_PEER as i32) as usize;
        let connect_timeout = self
            .conf
            .connect_timeout()
            .unwrap_or_else(|_| Duration::from_secs(10));
        let connection_timeout = self
            .conf
            .connection_timeout()
            .unwrap_or_else(|_| Duration::from_secs(240));
        let ssl_handshake_timeout = self
            .conf
            .ssl_handshake_timeout()
            .unwrap_or_else(|_| Duration::from_secs(10));
        let receive_buf = self.conf.receive_buf().unwrap_or(0);
        let send_buf = self.conf.send_buf().unwrap_or(0);
        let max_client_connect_retries = self.conf.max_io_retries().unwrap_or(3).max(0) as usize;
        let retry_wait_time = self
            .conf
            .io_retry_wait_time()
            .unwrap_or_else(|_| Duration::from_secs(5));
        let close_idle_connections = self
            .close_idle_connections
            .unwrap_or_else(|| self.conf.close_idle_connections().unwrap_or(false));

        Ok(TransportClientFactory {
            inner: Arc::new(FactoryInner {
                conf: self.conf,
                client_bootstraps: self.client_bootstraps,
                connection_pool: DashMap::new(),
                pooled_peer_count: AtomicUsize::new(0),
                num_connections_per_peer,
                connect_timeout,
                connection_timeout,
                ssl_handshake_timeout,
                receive_buf,
                send_buf,
                max_client_connect_retries,
                retry_wait_time,
                ssl_factory,
                owns_ssl_factory,
                channels_limiter: self.channels_limiter,
                inbound_handler: self.inbound_handler,
                metrics_source: self.metrics_source,
                close_idle_connections,
                enable_heartbeat: self.enable_heartbeat,
                outbound_queue_capacity: self.outbound_queue_capacity,
                max_outstanding_requests: self.max_outstanding_requests,
                max_pooled_peers: self.max_pooled_peers,
                closed: AtomicBool::new(false),
                close_notify: Notify::new(),
            }),
        })
    }
}

type HostPortPools = RwLock<Vec<(u16, Arc<ClientPool>)>>;

struct FactoryInner {
    conf: TransportConf,
    client_bootstraps: Vec<Arc<dyn TransportClientBootstrap>>,
    connection_pool: DashMap<String, HostPortPools>,
    pooled_peer_count: AtomicUsize,
    num_connections_per_peer: usize,
    connect_timeout: Duration,
    connection_timeout: Duration,
    ssl_handshake_timeout: Duration,
    receive_buf: i32,
    send_buf: i32,
    max_client_connect_retries: usize,
    retry_wait_time: Duration,
    ssl_factory: Option<SslFactory>,
    owns_ssl_factory: bool,
    channels_limiter: Option<ChannelsLimiter>,
    inbound_handler: Option<Arc<dyn InboundMessageHandler>>,
    metrics_source: Option<Arc<AbstractSource>>,
    close_idle_connections: bool,
    enable_heartbeat: bool,
    outbound_queue_capacity: usize,
    max_outstanding_requests: usize,
    max_pooled_peers: usize,
    closed: AtomicBool,
    close_notify: Notify,
}

/// Factory for creating and pooling [`TransportClient`] connections to remote peers.
///
/// Mirrors `org.apache.celeborn.common.network.client.TransportClientFactory`:
/// - Maintains a bounded pool of `num_connections_per_peer` slots per `(host, port)`.
/// - Supports both random slot selection (`partition_id < 0`) and deterministic partitioned
///   selection (`partition_id % num_connections_per_peer`) for ordered primary->replica
///   replication.
/// - Serializes concurrent connection creation per `(peer, slot)` while allowing parallel
///   connections across distinct peers and slots.
/// - Executes TLS handshakes (when SSL is enabled) and all configured
///   [`TransportClientBootstrap`]s (such as [`SaslClientBootstrap`]) before returning a client.
/// - Retries transient connection failures up to `max_io_retries` with `io_retry_wait_time`.
#[derive(Clone)]
pub struct TransportClientFactory {
    inner: Arc<FactoryInner>,
}

impl fmt::Debug for TransportClientFactory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransportClientFactory")
            .field("module", &self.inner.conf.module_name())
            .field(
                "num_connections_per_peer",
                &self.inner.num_connections_per_peer,
            )
            .field(
                "pooled_peers",
                &self.inner.pooled_peer_count.load(Ordering::Relaxed),
            )
            .field("ssl_enabled", &self.inner.ssl_factory.is_some())
            .field("bootstraps", &self.inner.client_bootstraps.len())
            .field("closed", &self.is_closed())
            .finish()
    }
}

impl TransportClientFactory {
    /// Creates a [`TransportClientFactoryBuilder`] from [`TransportConf`].
    pub fn builder(conf: TransportConf) -> TransportClientFactoryBuilder {
        TransportClientFactoryBuilder::new(conf)
    }

    /// Creates a [`TransportClientFactory`] with default options and the given client bootstraps.
    pub fn new(
        conf: TransportConf,
        client_bootstraps: Vec<Arc<dyn TransportClientBootstrap>>,
    ) -> CelebornResult<Self> {
        Self::builder(conf)
            .client_bootstraps(client_bootstraps)
            .build()
    }

    /// Returns the module-scoped [`TransportConf`].
    #[inline]
    pub fn conf(&self) -> &TransportConf {
        &self.inner.conf
    }

    /// Returns whether TLS encryption is enabled for connections created by this factory.
    #[inline]
    pub fn ssl_encryption_enabled(&self) -> bool {
        self.inner.ssl_factory.is_some()
    }

    /// Returns the configured pool size per peer (`numConnectionsPerPeer`).
    #[inline]
    pub fn num_connections_per_peer(&self) -> usize {
        self.inner.num_connections_per_peer
    }

    /// Returns the number of distinct peer entries currently in the connection pool.
    #[inline]
    pub fn pooled_peer_count(&self) -> usize {
        self.inner.pooled_peer_count.load(Ordering::Relaxed)
    }

    /// Returns `true` if [`Self::close`] has been called.
    #[inline]
    pub fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::Acquire)
    }

    /// Selects the pool slot index for `partition_id`:
    /// - `partition_id < 0`: random slot in `0..num_connections_per_peer`.
    /// - `partition_id >= 0`: deterministic `(partition_id as usize) % num_connections_per_peer`.
    #[inline]
    pub fn select_slot_index(&self, partition_id: i32) -> usize {
        if self.inner.num_connections_per_peer == 1 {
            return 0;
        }
        if partition_id < 0 {
            rand::rng().random_range(0..self.inner.num_connections_per_peer)
        } else {
            (partition_id as usize) % self.inner.num_connections_per_peer
        }
    }

    /// Zero-allocation, non-blocking fast-path lookup returning an active pooled
    /// [`TransportClient`] for `(remote_host, remote_port, partition_id)` if one is already
    /// connected and cached.
    pub fn get_cached_client(
        &self,
        remote_host: &str,
        remote_port: u16,
        partition_id: i32,
    ) -> Option<TransportClient> {
        if self.is_closed() {
            return None;
        }
        let pool = self.find_peer_pool(remote_host, remote_port)?;
        let client_index = self.select_slot_index(partition_id);
        let slot = &pool.slots[client_index];
        let cached = slot.client.read().clone()?;
        if cached.is_active() {
            cached.handler().update_time_of_last_request();
            if cached.is_active() {
                return Some(cached);
            }
        }
        None
    }

    #[inline]
    fn find_peer_pool(&self, remote_host: &str, remote_port: u16) -> Option<Arc<ClientPool>> {
        let host_entry = self.inner.connection_pool.get(remote_host)?;
        let ports = host_entry.value().read();
        for (port, pool) in ports.iter() {
            if *port == remote_port {
                return Some(Arc::clone(pool));
            }
        }
        None
    }

    /// Gets or creates a pooled [`TransportClient`] to `(remote_host, remote_port)` using random
    /// connection selection (`partition_id = -1`).
    pub async fn create_client(
        &self,
        remote_host: &str,
        remote_port: u16,
    ) -> CelebornResult<TransportClient> {
        self.create_client_with_partition(remote_host, remote_port, -1)
            .await
    }

    /// Gets or creates a pooled [`TransportClient`] to `(remote_host, remote_port)` using
    /// partitioned (`partition_id >= 0`) or random (`partition_id < 0`) slot selection, retrying
    /// transient connection failures up to `max_io_retries`.
    pub async fn create_client_with_partition(
        &self,
        remote_host: &str,
        remote_port: u16,
        partition_id: i32,
    ) -> CelebornResult<TransportClient> {
        let max_attempts = self.inner.max_client_connect_retries.max(1);
        let mut attempt = 0usize;

        loop {
            if self.is_closed() {
                return Err(CelebornError::already_closed(
                    "TransportClientFactory is closed",
                ));
            }

            match self
                .create_client_once(remote_host, remote_port, partition_id)
                .await
            {
                Ok(client) => return Ok(client),
                Err(err) => {
                    if matches!(
                        err,
                        CelebornError::AlreadyClosed { .. } | CelebornError::Interrupted(_)
                    ) {
                        return Err(err);
                    }
                    attempt += 1;
                    warn!(
                        attempt,
                        max_attempts,
                        host = %remote_host,
                        port = remote_port,
                        error = %err,
                        "Retry create client, times {}/{} with error: {}",
                        attempt,
                        max_attempts,
                        err
                    );
                    if attempt >= max_attempts {
                        return Err(err);
                    }
                    if !self.inner.retry_wait_time.is_zero() {
                        let closed = self.inner.close_notify.notified();
                        tokio::pin!(closed);
                        tokio::select! {
                            biased;
                            _ = &mut closed => {
                                return Err(CelebornError::already_closed(
                                    "TransportClientFactory closed while waiting to retry",
                                ));
                            }
                            _ = tokio::time::sleep(self.inner.retry_wait_time) => {}
                        }
                    }
                }
            }
        }
    }

    /// Single-attempt pooled client lookup/creation (mirrors `TransportClientFactory.createClient`).
    async fn create_client_once(
        &self,
        remote_host: &str,
        remote_port: u16,
        partition_id: i32,
    ) -> CelebornResult<TransportClient> {
        if self.is_closed() {
            return Err(CelebornError::already_closed(
                "TransportClientFactory is closed",
            ));
        }

        let pool = self.get_or_create_peer_pool(remote_host, remote_port)?;
        let client_index = self.select_slot_index(partition_id);
        let slot = &pool.slots[client_index];

        // Fast path: reuse active pooled connection without DNS lookup or slot mutex.
        if let Some(cached) = slot.client.read().clone() {
            if cached.is_active() {
                cached.handler().update_time_of_last_request();
                if cached.is_active() {
                    debug!(
                        local = ?cached.local_address(),
                        remote = ?cached.socket_address(),
                        client = %cached,
                        "Returning cached connection from {:?} to {:?}: {}",
                        cached.local_address(),
                        cached.socket_address(),
                        cached
                    );
                    return Ok(cached);
                }
            }
        }

        // Slow path: serialize connection creation for this specific slot.
        let _guard = slot.connect_lock.lock().await;

        if self.is_closed() {
            return Err(CelebornError::already_closed(
                "TransportClientFactory is closed",
            ));
        }

        if let Some(cached) = slot.client.read().clone() {
            if cached.is_active() {
                cached.handler().update_time_of_last_request();
                if cached.is_active() {
                    debug!(
                        local = ?cached.local_address(),
                        remote = ?cached.socket_address(),
                        client = %cached,
                        "Returning cached connection from {:?} to {:?}: {}",
                        cached.local_address(),
                        cached.socket_address(),
                        cached
                    );
                    return Ok(cached);
                }
            } else {
                info!(
                    host = %remote_host,
                    port = remote_port,
                    "Found inactive connection to {}:{}, creating a new one.",
                    remote_host,
                    remote_port
                );
            }
        }

        let new_client = self
            .internal_create_client(remote_host, remote_port)
            .await?;

        if self.is_closed() {
            new_client.close();
            return Err(CelebornError::already_closed(
                "TransportClientFactory was closed during connection establishment",
            ));
        }

        *slot.client.write() = Some(new_client.clone());
        Ok(new_client)
    }

    fn get_or_create_peer_pool(
        &self,
        remote_host: &str,
        remote_port: u16,
    ) -> CelebornResult<Arc<ClientPool>> {
        if let Some(existing) = self.find_peer_pool(remote_host, remote_port) {
            return Ok(existing);
        }

        // Enforce peer pool bound by evicting idle/empty peers first.
        if self.inner.pooled_peer_count.load(Ordering::Acquire) >= self.inner.max_pooled_peers {
            let mut empty_hosts: Vec<String> = Vec::new();
            let mut evicted = 0usize;
            for entry in self.inner.connection_pool.iter() {
                let mut ports = entry.value().write();
                let before = ports.len();
                ports.retain(|(_, pool)| pool.has_active_client());
                evicted += before - ports.len();
                if ports.is_empty() {
                    empty_hosts.push(entry.key().clone());
                }
            }
            if evicted > 0 {
                self.inner
                    .pooled_peer_count
                    .fetch_sub(evicted, Ordering::AcqRel);
            }
            for host in empty_hosts {
                self.inner
                    .connection_pool
                    .remove_if(&host, |_, ports| ports.read().is_empty());
            }
            if self.inner.pooled_peer_count.load(Ordering::Acquire) >= self.inner.max_pooled_peers {
                return Err(CelebornError::celeborn_io(format!(
                    "TransportClientFactory peer pool limit ({}) reached",
                    self.inner.max_pooled_peers
                )));
            }
        }

        let num_conns = self.inner.num_connections_per_peer;
        let host_entry = self
            .inner
            .connection_pool
            .entry(remote_host.to_string())
            .or_insert_with(|| RwLock::new(Vec::with_capacity(1)));
        let mut ports = host_entry.value().write();
        for (port, pool) in ports.iter() {
            if *port == remote_port {
                return Ok(Arc::clone(pool));
            }
        }
        let pool = Arc::new(ClientPool::new(num_conns));
        ports.push((remote_port, Arc::clone(&pool)));
        self.inner.pooled_peer_count.fetch_add(1, Ordering::AcqRel);
        Ok(pool)
    }

    /// Creates a brand new unpooled [`TransportClient`] connected to `(remote_host, remote_port)`.
    ///
    /// Mirrors `TransportClientFactory.createUnmanagedClient(String, int)`.
    pub async fn create_unmanaged_client(
        &self,
        remote_host: &str,
        remote_port: u16,
    ) -> CelebornResult<TransportClient> {
        if self.is_closed() {
            return Err(CelebornError::already_closed(
                "TransportClientFactory is closed",
            ));
        }
        self.internal_create_client(remote_host, remote_port).await
    }

    async fn internal_create_client(
        &self,
        remote_host: &str,
        remote_port: u16,
    ) -> CelebornResult<TransportClient> {
        let pre_connect = Instant::now();

        // Resolve target host/port (logging slow DNS resolutions > 2000ms).
        let pre_resolve = Instant::now();
        let resolved_addrs: Vec<SocketAddr> = if let Ok(ip) = remote_host.parse::<IpAddr>() {
            vec![SocketAddr::new(ip, remote_port)]
        } else {
            tokio::net::lookup_host((remote_host, remote_port))
                .await
                .map_err(|err| {
                    let resolve_ms = pre_resolve.elapsed().as_millis();
                    if resolve_ms > 2000 {
                        warn!(
                            host = %remote_host,
                            port = remote_port,
                            resolve_ms,
                            "DNS resolution failed for {}:{} took {} ms",
                            remote_host,
                            remote_port,
                            resolve_ms
                        );
                    }
                    CelebornError::celeborn_io_with_source(
                        format!("Failed to resolve {remote_host}:{remote_port}"),
                        err,
                    )
                })?
                .collect()
        };
        let resolve_ms = pre_resolve.elapsed().as_millis();
        if resolve_ms > 2000 {
            warn!(
                host = %remote_host,
                port = remote_port,
                resolve_ms,
                "DNS resolution succeed for {}:{} took {} ms",
                remote_host,
                remote_port,
                resolve_ms
            );
        } else {
            trace!(
                host = %remote_host,
                port = remote_port,
                resolve_ms,
                "DNS resolution succeed for {}:{} took {} ms",
                remote_host,
                remote_port,
                resolve_ms
            );
        }

        if resolved_addrs.is_empty() {
            return Err(CelebornError::celeborn_io(format!(
                "Failed to resolve {remote_host}:{remote_port}: no addresses returned"
            )));
        }

        // TCP connect with connect_timeout.
        let connect_fut = async {
            let mut last_err: Option<io::Error> = None;
            for addr in &resolved_addrs {
                match connect_client_stream(*addr).await {
                    Ok(stream) => return Ok((stream, *addr)),
                    Err(err) => last_err = Some(err),
                }
            }
            Err(last_err.unwrap_or_else(|| {
                io::Error::new(io::ErrorKind::AddrNotAvailable, "no reachable addresses")
            }))
        };

        let (tcp_stream, remote_addr) = if self.inner.connect_timeout.is_zero() {
            connect_fut.await.map_err(|err| {
                CelebornError::celeborn_io_with_source(
                    format!("Failed to connect to {remote_host}:{remote_port}"),
                    err,
                )
            })?
        } else {
            match tokio::time::timeout(self.inner.connect_timeout, connect_fut).await {
                Ok(Ok(pair)) => pair,
                Ok(Err(err)) => {
                    return Err(CelebornError::celeborn_io_with_source(
                        format!("Failed to connect to {remote_host}:{remote_port}"),
                        err,
                    ));
                }
                Err(_) => {
                    return Err(CelebornError::celeborn_io(format!(
                        "Connecting to {}:{} timed out ({} ms)",
                        remote_host,
                        remote_port,
                        self.inner.connect_timeout.as_millis()
                    )));
                }
            }
        };

        // Configure socket options (TCP_NODELAY, SO_KEEPALIVE, SO_RCVBUF, SO_SNDBUF).
        configure_client_stream(&tcp_stream, self.inner.receive_buf, self.inner.send_buf);
        let local_addr = tcp_stream.local_addr().ok();

        let conn_options = ConnectionOptions {
            is_tls: self.inner.ssl_factory.is_some(),
            close_idle_connections: self.inner.close_idle_connections,
            enable_heartbeat: self.inner.enable_heartbeat,
            outbound_queue_capacity: self.inner.outbound_queue_capacity,
            max_outstanding_requests: self.inner.max_outstanding_requests,
            metrics_source: self.inner.metrics_source.clone(),
            inbound_handler: self.inner.inbound_handler.clone(),
        };

        // Optional TLS handshake + optional ChannelsLimiter wrapping.
        let client = if let Some(ref ssl_factory) = self.inner.ssl_factory {
            let handshake_timeout = effective_handshake_timeout(
                self.inner.ssl_handshake_timeout,
                self.inner.connection_timeout,
            );
            let tls_stream = ssl_factory
                .connect_with_timeout(remote_host, tcp_stream, handshake_timeout)
                .await
                .map_err(|err| {
                    info!(
                        remote = %remote_addr,
                        error = %err,
                        "failed to complete TLS handshake to {}",
                        remote_addr
                    );
                    CelebornError::celeborn_io_with_source(
                        format!("Failed to complete TLS handshake to {remote_addr}"),
                        err,
                    )
                })?;
            debug!(
                remote = %remote_addr,
                "successfully completed TLS handshake to {}",
                remote_addr
            );

            if let Some(ref limiter) = self.inner.channels_limiter {
                let limited = limiter.wrap_stream(tls_stream);
                TransportClient::from_stream(
                    limited,
                    self.inner.conf.clone(),
                    local_addr,
                    Some(remote_addr),
                    conn_options,
                )
            } else {
                TransportClient::from_stream(
                    tls_stream,
                    self.inner.conf.clone(),
                    local_addr,
                    Some(remote_addr),
                    conn_options,
                )
            }
        } else {
            #[cfg(not(test))]
            {
                TransportClient::from_tcp_stream(
                    tcp_stream,
                    self.inner.channels_limiter.as_ref(),
                    self.inner.conf.clone(),
                    local_addr,
                    Some(remote_addr),
                    conn_options,
                )
            }
            #[cfg(test)]
            {
                match tcp_stream {
                    crate::transport::test_net::TestStream::Tcp(tcp) => {
                        TransportClient::from_tcp_stream(
                            tcp,
                            self.inner.channels_limiter.as_ref(),
                            self.inner.conf.clone(),
                            local_addr,
                            Some(remote_addr),
                            conn_options,
                        )
                    }
                    other => {
                        if let Some(ref limiter) = self.inner.channels_limiter {
                            let limited = limiter.wrap_stream(other);
                            TransportClient::from_stream(
                                limited,
                                self.inner.conf.clone(),
                                local_addr,
                                Some(remote_addr),
                                conn_options,
                            )
                        } else {
                            TransportClient::from_stream(
                                other,
                                self.inner.conf.clone(),
                                local_addr,
                                Some(remote_addr),
                                conn_options,
                            )
                        }
                    }
                }
            }
        };

        // Run all client bootstraps sequentially before returning the client.
        let pre_bootstrap = Instant::now();
        if !self.inner.client_bootstraps.is_empty() {
            debug!(
                remote = %remote_addr,
                count = self.inner.client_bootstraps.len(),
                "Running bootstraps for {} ...",
                remote_addr
            );
        }
        for bootstrap in &self.inner.client_bootstraps {
            if let Err(err) = bootstrap.do_bootstrap(&client).await {
                error!(
                    remote = %remote_addr,
                    elapsed_ms = pre_bootstrap.elapsed().as_millis(),
                    error = %err,
                    "Exception while bootstrapping client after {} ms",
                    pre_bootstrap.elapsed().as_millis()
                );
                client.close();
                return Err(CelebornError::from(err));
            }
        }

        debug!(
            remote = %remote_addr,
            total_ms = pre_connect.elapsed().as_millis(),
            bootstrap_ms = pre_bootstrap.elapsed().as_millis(),
            "Successfully created connection to {} after {} ms ({} ms spent in bootstraps)",
            remote_addr,
            pre_connect.elapsed().as_millis(),
            pre_bootstrap.elapsed().as_millis()
        );

        Ok(client)
    }

    /// Closes all pooled connections and marks this factory as closed.
    ///
    /// Mirrors `TransportClientFactory.close()`. Safe to call multiple times.
    pub fn close(&self) {
        self.inner.closed.store(true, Ordering::Release);
        self.inner.close_notify.notify_waiters();

        let mut pools: Vec<Arc<ClientPool>> = Vec::new();
        for entry in self.inner.connection_pool.iter() {
            for (_, pool) in entry.value().read().iter() {
                pools.push(Arc::clone(pool));
            }
        }
        self.inner.connection_pool.clear();
        self.inner.pooled_peer_count.store(0, Ordering::Release);

        for pool in pools {
            for slot in &pool.slots {
                if let Some(client) = slot.client.write().take() {
                    client.close();
                }
            }
        }

        if self.inner.owns_ssl_factory {
            if let Some(ref ssl) = self.inner.ssl_factory {
                ssl.destroy();
            }
        }
    }
}

#[cfg(not(test))]
async fn connect_client_stream(addr: SocketAddr) -> io::Result<TcpStream> {
    TcpStream::connect(addr).await
}

#[cfg(test)]
async fn connect_client_stream(
    addr: SocketAddr,
) -> io::Result<crate::transport::test_net::TestStream> {
    crate::transport::test_net::TestStream::connect(addr).await
}

#[cfg(not(test))]
fn configure_client_stream(stream: &TcpStream, receive_buf: i32, send_buf: i32) {
    configure_tcp_socket(stream, receive_buf, send_buf);
}

#[cfg(test)]
fn configure_client_stream(
    stream: &crate::transport::test_net::TestStream,
    receive_buf: i32,
    send_buf: i32,
) {
    if let Some(tcp) = stream.as_tcp() {
        configure_tcp_socket(tcp, receive_buf, send_buf);
    }
}

fn configure_tcp_socket(stream: &TcpStream, receive_buf: i32, send_buf: i32) {
    if let Err(err) = stream.set_nodelay(true) {
        debug!(error = %err, "Failed to set TCP_NODELAY on client socket");
    }
    let sock_ref = SockRef::from(stream);
    if let Err(err) = sock_ref.set_keepalive(true) {
        debug!(error = %err, "Failed to set SO_KEEPALIVE on client socket");
    }
    if receive_buf > 0 {
        if let Err(err) = sock_ref.set_recv_buffer_size(receive_buf as usize) {
            debug!(
                receive_buf,
                error = %err,
                "Failed to set SO_RCVBUF on client socket"
            );
        }
    }
    if send_buf > 0 {
        if let Err(err) = sock_ref.set_send_buffer_size(send_buf as usize) {
            debug!(
                send_buf,
                error = %err,
                "Failed to set SO_SNDBUF on client socket"
            );
        }
    }
}

fn effective_handshake_timeout(ssl_handshake: Duration, connection: Duration) -> Duration {
    match (ssl_handshake.is_zero(), connection.is_zero()) {
        (true, true) => Duration::ZERO,
        (false, true) => ssl_handshake,
        (true, false) => connection,
        (false, false) => ssl_handshake.min(connection),
    }
}

// ---------------------------------------------------------------------------
// Unit & Integration Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    use std::collections::HashSet;
    use std::sync::atomic::AtomicUsize;

    use crate::common::conf::CelebornConf;
    use tokio_util::codec::{Encoder, Framed};

    use crate::transport::test_net::TestListener;

    use crate::transport::protocol::{
        ChunkFetchFailure, ChunkFetchSuccess, Message as WireMessage, TransportCodec,
    };
    use crate::transport::sasl::{
        SaslCredentials, SaslServerBootstrap, SecretRegistry, SecretRegistryImpl,
        TransportServerBootstrap, ANONYMOUS, DIGEST_MD5,
    };
    use crate::transport::tls::{
        generate_ca_signed_certificate, generate_self_signed_certificate, write_pkcs12_keystore,
        write_pkcs12_truststore, SelfSignedCertificateConfig,
    };

    fn make_conf(module: &str) -> TransportConf {
        TransportConf::new(module, CelebornConf::new())
    }

    // -----------------------------------------------------------------------
    // Helper: minimal async echo / programmable TCP server for tests
    // -----------------------------------------------------------------------

    async fn spawn_test_server<F>(handler: F) -> (SocketAddr, JoinHandle<()>)
    where
        F: Fn(RequestMessage) -> Option<ResponseMessage> + Send + Sync + 'static,
    {
        let listener = TestListener::bind_local().unwrap();
        let addr = listener.local_addr().unwrap();
        let handler = Arc::new(handler);

        let task = tokio::spawn(async move {
            while let Ok((stream, _peer)) = listener.accept().await {
                let handler = Arc::clone(&handler);
                tokio::spawn(async move {
                    use futures::{SinkExt, StreamExt};
                    let mut framed = Framed::new(stream, TransportCodec::new());
                    while let Some(Ok(msg)) = framed.next().await {
                        if let WireMessage::Request(req) = msg {
                            if let Some(resp) = handler(req) {
                                if framed.send(WireMessage::Response(resp)).await.is_err() {
                                    break;
                                }
                            }
                        }
                    }
                });
            }
        });

        (addr, task)
    }

    // -----------------------------------------------------------------------
    // 1. OutboundWriteHandle, FetchRequestInfo, PushRequestInfo
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn outbound_write_handle_cancel_and_completion() {
        let h1 = OutboundWriteHandle::new();
        assert!(!h1.is_done());
        assert!(!h1.is_cancelled());
        assert!(h1.cancel());
        assert!(!h1.cancel()); // idempotent
        assert!(h1.is_cancelled());
        assert!(h1.is_done());
        assert!(!h1.is_success());
        assert!(h1.await_completion().await.is_err());

        let h2 = OutboundWriteHandle::new();
        h2.mark_success();
        assert!(h2.is_done());
        assert!(h2.is_success());
        assert!(!h2.cancel());
        assert!(h2.await_completion().await.is_ok());

        let h3 = OutboundWriteHandle::new();
        h3.mark_failure("broken pipe".to_string());
        assert!(h3.is_done());
        assert!(!h3.is_success());
        assert_eq!(h3.error().as_deref(), Some("broken pipe"));
        assert!(h3.await_completion().await.is_err());
    }

    #[test]
    fn fetch_and_push_request_info_expiry_and_cancel() {
        let now = Instant::now();
        let past = now - Duration::from_millis(10);
        let future = now + Duration::from_secs(60);

        let fetch_cb = chunk_callback(|_, _| {}, |_, _| {});
        let mut fetch_info = FetchRequestInfo::new(past, fetch_cb);
        let fetch_handle = OutboundWriteHandle::new();
        fetch_info.set_cancel_handle(fetch_handle.clone());
        assert!(fetch_info.is_expired(now));
        fetch_info.cancel();
        assert!(fetch_handle.is_cancelled());

        let push_cb = rpc_callback(|_| {}, |_| {});
        let mut push_info = PushRequestInfo::new(future, push_cb);
        let push_handle = OutboundWriteHandle::new();
        push_info.set_cancel_handle(push_handle.clone());
        assert!(!push_info.is_expired(now));
        push_info.cancel();
        assert!(push_handle.is_cancelled());
    }

    // -----------------------------------------------------------------------
    // 2. TransportResponseHandler unit tests
    // -----------------------------------------------------------------------

    #[test]
    fn response_handler_dispatches_rpc_push_and_fetch_callbacks() {
        let handler = TransportResponseHandler::new(make_conf("data"), None);
        assert!(handler.is_push_timeout_check_enabled());
        assert!(handler.is_fetch_timeout_check_enabled());

        // RPC success & failure
        let rpc_ok: Arc<Mutex<Option<Bytes>>> = Arc::new(Mutex::new(None));
        let rpc_ok_c = Arc::clone(&rpc_ok);
        handler.add_rpc_request(
            1,
            rpc_callback(
                move |b| *rpc_ok_c.lock() = Some(b),
                |_| panic!("unexpected failure"),
            ),
        );
        handler.handle(ResponseMessage::RpcResponse(RpcResponse::new(
            1,
            ManagedBuffer::from_static(b"rpc-pong"),
        )));
        assert_eq!(
            rpc_ok.lock().take().unwrap(),
            Bytes::from_static(b"rpc-pong")
        );

        let rpc_err = Arc::new(Mutex::new(None));
        let rpc_err_c = Arc::clone(&rpc_err);
        handler.add_rpc_request(
            2,
            rpc_callback(
                |_| panic!("unexpected success"),
                move |e| *rpc_err_c.lock() = Some(e.to_string()),
            ),
        );
        handler.handle(ResponseMessage::RpcFailure(RpcFailure::new(
            2,
            "rpc exploded",
        )));
        assert_eq!(rpc_err.lock().take().unwrap(), "rpc exploded");

        // Push success & failure
        let push_ok = Arc::new(Mutex::new(None));
        let push_ok_c = Arc::clone(&push_ok);
        handler.add_push_request(
            10,
            PushRequestInfo::with_timeout(
                Duration::from_secs(30),
                rpc_callback(
                    move |b| *push_ok_c.lock() = Some(b),
                    |_| panic!("unexpected failure"),
                ),
            ),
        );
        handler.handle(ResponseMessage::RpcResponse(RpcResponse::new(
            10,
            ManagedBuffer::from_static(b"push-ack"),
        )));
        assert_eq!(
            push_ok.lock().take().unwrap(),
            Bytes::from_static(b"push-ack")
        );

        let push_err = Arc::new(Mutex::new(None));
        let push_err_c = Arc::clone(&push_err);
        handler.add_push_request(
            11,
            PushRequestInfo::with_timeout(
                Duration::from_secs(30),
                rpc_callback(
                    |_| panic!("unexpected success"),
                    move |e| *push_err_c.lock() = Some(e),
                ),
            ),
        );
        handler.handle(ResponseMessage::RpcFailure(RpcFailure::new(
            11,
            "disk full",
        )));
        let err = push_err.lock().take().unwrap();
        assert!(matches!(err, CelebornError::CelebornIo { .. }));
        assert_eq!(err.to_string(), "disk full");

        // Chunk fetch success & failure
        let slice_ok = StreamChunkSlice::with_range(100, 3, 0, 1024);
        let chunk_ok = Arc::new(Mutex::new(None));
        let chunk_ok_c = Arc::clone(&chunk_ok);
        handler.add_fetch_request(
            slice_ok,
            FetchRequestInfo::with_timeout(
                Duration::from_secs(30),
                chunk_callback(
                    move |idx, buf| *chunk_ok_c.lock() = Some((idx, buf.to_bytes().unwrap())),
                    |_, _| panic!("unexpected failure"),
                ),
            ),
        );
        handler.handle(ResponseMessage::ChunkFetchSuccess(ChunkFetchSuccess::new(
            slice_ok,
            ManagedBuffer::from_static(b"chunk-3-data"),
        )));
        assert_eq!(
            chunk_ok.lock().take().unwrap(),
            (3, Bytes::from_static(b"chunk-3-data"))
        );

        let slice_err = StreamChunkSlice::new(100, 4);
        let chunk_err = Arc::new(Mutex::new(None));
        let chunk_err_c = Arc::clone(&chunk_err);
        handler.add_fetch_request(
            slice_err,
            FetchRequestInfo::with_timeout(
                Duration::from_secs(30),
                chunk_callback(
                    |_, _| panic!("unexpected success"),
                    move |idx, e| *chunk_err_c.lock() = Some((idx, e)),
                ),
            ),
        );
        handler.handle(ResponseMessage::ChunkFetchFailure(ChunkFetchFailure::new(
            slice_err,
            "stream closed",
        )));
        let (idx, err) = chunk_err.lock().take().unwrap();
        assert_eq!(idx, 4);
        assert!(matches!(err, CelebornError::ChunkFetchFailure { .. }));
        assert!(err.to_string().contains("stream closed"));

        // Unknown responses are ignored cleanly without panicking.
        handler.handle(ResponseMessage::RpcResponse(RpcResponse::new(
            9999,
            ManagedBuffer::from_static(b"stray"),
        )));
        handler.handle(ResponseMessage::RpcFailure(RpcFailure::new(9998, "stray")));
        handler.handle(ResponseMessage::ChunkFetchSuccess(ChunkFetchSuccess::new(
            StreamChunkSlice::new(9, 9),
            ManagedBuffer::from_static(b"stray"),
        )));
        handler.handle(ResponseMessage::ChunkFetchFailure(ChunkFetchFailure::new(
            StreamChunkSlice::new(9, 8),
            "stray",
        )));

        assert!(!handler.has_outstanding_requests());
        assert_eq!(handler.num_outstanding_requests(), 0);
    }

    #[test]
    fn response_handler_timeout_status_codes_match_module() {
        let now = Instant::now();
        let expired = now - Duration::from_millis(5);
        let future = now + Duration::from_secs(60);

        // DATA_MODULE -> PushDataTimeoutPrimary + FetchDataTimeout
        let data_handler =
            TransportResponseHandler::new(make_conf(transport_module::DATA_MODULE), None);
        let push_status = Arc::new(Mutex::new(None));
        let push_status_c = Arc::clone(&push_status);
        let push_handle = OutboundWriteHandle::new();
        let mut pinfo = PushRequestInfo::new(
            expired,
            rpc_callback(
                |_| panic!("should time out"),
                move |e| *push_status_c.lock() = e.status_code(),
            ),
        );
        pinfo.set_cancel_handle(push_handle.clone());
        data_handler.add_push_request(1, pinfo);
        data_handler.add_push_request(
            2,
            PushRequestInfo::new(future, rpc_callback(|_| {}, |_| panic!("not expired"))),
        );

        let fetch_status = Arc::new(Mutex::new(None));
        let fetch_status_c = Arc::clone(&fetch_status);
        let fetch_handle = OutboundWriteHandle::new();
        let mut finfo = FetchRequestInfo::new(
            expired,
            chunk_callback(
                |_, _| panic!("should time out"),
                move |_, e| *fetch_status_c.lock() = e.status_code(),
            ),
        );
        finfo.set_cancel_handle(fetch_handle.clone());
        data_handler.add_fetch_request(StreamChunkSlice::new(1, 0), finfo);

        assert_eq!(data_handler.fail_expired_push_requests_at(now), 1);
        assert_eq!(data_handler.fail_expired_fetch_requests_at(now), 1);
        assert_eq!(
            *push_status.lock(),
            Some(StatusCode::PushDataTimeoutPrimary)
        );
        assert_eq!(*fetch_status.lock(), Some(StatusCode::FetchDataTimeout));
        assert!(push_handle.is_cancelled());
        assert!(fetch_handle.is_cancelled());
        assert_eq!(data_handler.num_outstanding_requests(), 1); // non-expired push #2 remains

        // REPLICATE_MODULE & PUSH_MODULE -> PushDataTimeoutReplica
        for module in [
            transport_module::PUSH_MODULE,
            transport_module::REPLICATE_MODULE,
        ] {
            let h = TransportResponseHandler::new(make_conf(module), None);
            assert!(h.is_push_timeout_check_enabled());
            assert!(!h.is_fetch_timeout_check_enabled());

            let status = Arc::new(Mutex::new(None));
            let status_c = Arc::clone(&status);
            h.add_push_request(
                7,
                PushRequestInfo::new(
                    expired,
                    rpc_callback(
                        |_| panic!("should time out"),
                        move |e| *status_c.lock() = e.status_code(),
                    ),
                ),
            );
            assert_eq!(h.fail_expired_push_requests_at(now), 1);
            assert_eq!(*status.lock(), Some(StatusCode::PushDataTimeoutReplica));
        }

        // RPC module disables periodic push/fetch timeout checkers.
        let rpc_handler =
            TransportResponseHandler::new(make_conf(transport_module::RPC_MODULE), None);
        assert!(!rpc_handler.is_push_timeout_check_enabled());
        assert!(!rpc_handler.is_fetch_timeout_check_enabled());
    }

    #[test]
    fn response_handler_channel_inactive_fails_all_outstanding_once() {
        let handler = TransportResponseHandler::new(make_conf("data"), None);
        let failures = Arc::new(AtomicUsize::new(0));

        let f1 = Arc::clone(&failures);
        handler.add_rpc_request(
            1,
            rpc_callback(
                |_| {},
                move |_| {
                    f1.fetch_add(1, Ordering::SeqCst);
                },
            ),
        );
        let f2 = Arc::clone(&failures);
        handler.add_push_request(
            2,
            PushRequestInfo::with_timeout(
                Duration::from_secs(30),
                rpc_callback(
                    |_| {},
                    move |_| {
                        f2.fetch_add(1, Ordering::SeqCst);
                    },
                ),
            ),
        );
        let f3 = Arc::clone(&failures);
        handler.add_fetch_request(
            StreamChunkSlice::new(5, 0),
            FetchRequestInfo::with_timeout(
                Duration::from_secs(30),
                chunk_callback(
                    |_, _| {},
                    move |_, _| {
                        f3.fetch_add(1, Ordering::SeqCst);
                    },
                ),
            ),
        );
        assert_eq!(handler.num_outstanding_requests(), 3);

        handler.channel_inactive();
        handler.channel_inactive(); // idempotent
        assert_eq!(failures.load(Ordering::SeqCst), 3);
        assert!(!handler.has_outstanding_requests());
    }

    #[tokio::test]
    async fn response_handler_background_timeout_checker_fires() {
        let celeborn_conf = CelebornConf::new();
        celeborn_conf
            .set("celeborn.data.push.timeoutCheck.interval", "20ms")
            .unwrap();
        celeborn_conf
            .set("celeborn.data.fetch.timeoutCheck.interval", "20ms")
            .unwrap();
        let conf = TransportConf::new(transport_module::DATA_MODULE, celeborn_conf);
        let handler = Arc::new(TransportResponseHandler::new(conf, None));
        handler.start_timeout_checkers();

        let (push_cb, push_rx) = OneshotRpcCallback::pair();
        handler.add_push_request(
            1,
            PushRequestInfo::with_timeout(Duration::from_millis(30), push_cb),
        );

        let (fetch_cb, fetch_rx) = OneshotChunkCallback::pair();
        handler.add_fetch_request(
            StreamChunkSlice::new(1, 0),
            FetchRequestInfo::with_timeout(Duration::from_millis(30), fetch_cb),
        );

        let push_res = tokio::time::timeout(Duration::from_secs(2), push_rx)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            push_res.unwrap_err().status_code(),
            Some(StatusCode::PushDataTimeoutPrimary)
        );

        let fetch_res = tokio::time::timeout(Duration::from_secs(2), fetch_rx)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            fetch_res.unwrap_err().status_code(),
            Some(StatusCode::FetchDataTimeout)
        );

        handler.stop_timeout_checkers();
    }

    // -----------------------------------------------------------------------
    // 3. TransportClient end-to-end wire protocol tests (RPC, Push, Fetch, OneWay)
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn client_rpc_push_fetch_and_one_way_wire_roundtrip() {
        let one_way_received = Arc::new(Mutex::new(Vec::<Bytes>::new()));
        let one_way_clone = Arc::clone(&one_way_received);

        let (addr, server_task) = spawn_test_server(move |req| match req {
            RequestMessage::RpcRequest(rpc) => {
                let body = rpc.body.to_bytes().unwrap();
                // Check if this is a PbChunkFetchRequest wrapped in TransportMessage (type 63)
                if let Ok(tm) = TransportMessage::from_bytes(body.clone()) {
                    if tm.message_type() == Some(ProtoMessageType::ChunkFetchRequest) {
                        let pb_req: PbChunkFetchRequest = tm.parse_payload().unwrap();
                        let slice = StreamChunkSlice::from_proto(
                            pb_req.stream_chunk_slice.as_ref().unwrap(),
                        );
                        if slice.chunk_index == 0 {
                            return Some(ResponseMessage::ChunkFetchSuccess(
                                ChunkFetchSuccess::new(
                                    slice,
                                    ManagedBuffer::from_static(b"chunk-zero-payload"),
                                ),
                            ));
                        } else {
                            return Some(ResponseMessage::ChunkFetchFailure(
                                ChunkFetchFailure::new(slice, "chunk out of range"),
                            ));
                        }
                    }
                }
                if body.as_ref() == b"fail-me" {
                    Some(ResponseMessage::RpcFailure(RpcFailure::new(
                        rpc.request_id,
                        "server rejected rpc",
                    )))
                } else {
                    Some(ResponseMessage::RpcResponse(RpcResponse::new(
                        rpc.request_id,
                        ManagedBuffer::from_bytes(body),
                    )))
                }
            }
            RequestMessage::PushData(push) => {
                let payload = push.body.to_bytes().unwrap();
                let ack = format!(
                    "ack:{}:{}:{}",
                    push.shuffle_key,
                    push.partition_unique_id,
                    payload.len()
                );
                Some(ResponseMessage::RpcResponse(RpcResponse::new(
                    push.request_id,
                    ManagedBuffer::from_vec(ack.into_bytes()),
                )))
            }
            RequestMessage::PushMergedData(merged) => {
                let ack = format!(
                    "merged:{}:{}",
                    merged.shuffle_key,
                    merged.partition_unique_ids.len()
                );
                Some(ResponseMessage::RpcResponse(RpcResponse::new(
                    merged.request_id,
                    ManagedBuffer::from_vec(ack.into_bytes()),
                )))
            }
            RequestMessage::OneWayMessage(one_way) => {
                one_way_clone.lock().push(one_way.body.to_bytes().unwrap());
                None
            }
            _ => None,
        })
        .await;

        let factory = TransportClientFactory::new(make_conf("data"), vec![]).unwrap();
        let client = factory
            .create_client("127.0.0.1", addr.port())
            .await
            .unwrap();
        assert!(client.is_active());

        // 1. send_rpc_async success
        let resp = client
            .send_rpc_async(
                Bytes::from_static(b"hello-celeborn"),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
        assert_eq!(resp, Bytes::from_static(b"hello-celeborn"));

        // 2. send_rpc_async failure
        let err = client
            .send_rpc_async(Bytes::from_static(b"fail-me"), Duration::from_secs(5))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("server rejected rpc"));

        // 3. push_data with sendout callback
        let sendout_called = Arc::new(AtomicBool::new(false));
        let sendout_c = Arc::clone(&sendout_called);
        let (push_cb, push_rx) = OneshotRpcCallback::pair();
        let push_handle = client.push_data_with_sendout_callback(
            PushData::new(
                0,
                "app-1-0",
                "3-0",
                ManagedBuffer::from_static(b"batch-bytes"),
            ),
            Duration::from_secs(5),
            push_cb,
            Some(Box::new(move || {
                sendout_c.store(true, Ordering::SeqCst);
            })),
        );
        let push_resp = push_rx.await.unwrap().unwrap();
        assert_eq!(push_resp, Bytes::from_static(b"ack:app-1-0:3-0:11"));
        assert!(push_handle.await_completion().await.is_ok());
        assert!(sendout_called.load(Ordering::SeqCst));

        // 4. push_merged_data_async
        let merged_resp = client
            .push_merged_data_async(
                PushMergedData::new(
                    1,
                    "app-1-2",
                    vec!["0-0".to_string(), "1-0".to_string()],
                    vec![0, 4],
                    ManagedBuffer::from_static(b"aaaabbbb"),
                ),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
        assert_eq!(merged_resp, Bytes::from_static(b"merged:app-1-2:2"));

        // 5. fetch_chunk_async success (verifies exact RpcRequest(PbChunkFetchRequest) wire format)
        let chunk = client
            .fetch_chunk_async(42, 0, 0, i32::MAX, Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(
            chunk.to_bytes().unwrap(),
            Bytes::from_static(b"chunk-zero-payload")
        );

        // 6. fetch_chunk_async failure
        let fetch_err = client
            .fetch_chunk_async(42, 1, 0, 100, Duration::from_secs(5))
            .await
            .unwrap_err();
        assert!(matches!(fetch_err, CelebornError::ChunkFetchFailure { .. }));
        assert!(fetch_err.to_string().contains("chunk out of range"));

        // 7. OneWayMessage
        client
            .send_async(Bytes::from_static(b"fire-forget"))
            .await
            .unwrap();
        // Follow with a synchronous RPC barrier so we know the server processed the preceding frame.
        let _ = client
            .send_rpc_async(Bytes::from_static(b"barrier"), Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(
            one_way_received.lock().as_slice(),
            &[Bytes::from_static(b"fire-forget")]
        );

        // 8. client_id immutability
        assert!(client.client_id().is_none());
        client.try_set_client_id("app-123".to_string()).unwrap();
        assert_eq!(client.client_id().as_deref(), Some("app-123"));
        client.try_set_client_id("app-123".to_string()).unwrap(); // same ID ok
        assert!(client.try_set_client_id("app-other".to_string()).is_err());

        factory.close();
        assert!(!client.is_active());
        server_task.abort();
    }

    #[tokio::test]
    async fn client_send_rpc_sync_works_from_blocking_thread() {
        let (addr, server_task) = spawn_test_server(|req| match req {
            RequestMessage::RpcRequest(rpc) => Some(ResponseMessage::RpcResponse(
                RpcResponse::new(rpc.request_id, rpc.body),
            )),
            _ => None,
        })
        .await;

        let factory = TransportClientFactory::new(make_conf("rpc"), vec![]).unwrap();
        let client = factory
            .create_client("127.0.0.1", addr.port())
            .await
            .unwrap();

        let client_clone = client.clone();
        let reply = tokio::task::spawn_blocking(move || {
            client_clone.send_rpc_sync(Bytes::from_static(b"sync-call"), Duration::from_secs(5))
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(reply, Bytes::from_static(b"sync-call"));

        factory.close();
        server_task.abort();
    }

    // -----------------------------------------------------------------------
    // 4. Connection pooling, partitioned vs random selection, concurrency, retries
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn factory_pooling_partitioned_and_random_selection() {
        let accepted = Arc::new(AtomicUsize::new(0));
        let accepted_c = Arc::clone(&accepted);

        let listener = TestListener::bind_local().unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                accepted_c.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    use futures::{SinkExt, StreamExt};
                    let mut framed = Framed::new(stream, TransportCodec::new());
                    while let Some(Ok(WireMessage::Request(RequestMessage::RpcRequest(rpc)))) =
                        framed.next().await
                    {
                        let _ = framed
                            .send(WireMessage::Response(ResponseMessage::RpcResponse(
                                RpcResponse::new(rpc.request_id, rpc.body),
                            )))
                            .await;
                    }
                });
            }
        });

        let celeborn_conf = CelebornConf::new();
        celeborn_conf
            .set("celeborn.replicate.io.numConnectionsPerPeer", "4")
            .unwrap();
        let conf = TransportConf::new(transport_module::REPLICATE_MODULE, celeborn_conf);
        let factory = TransportClientFactory::new(conf, vec![]).unwrap();
        assert_eq!(factory.num_connections_per_peer(), 4);

        // Partitioned selection: partition 0 and partition 4 map to slot 0 (same local port!).
        let c0 = factory
            .create_client_with_partition("127.0.0.1", addr.port(), 0)
            .await
            .unwrap();
        let c4 = factory
            .create_client_with_partition("127.0.0.1", addr.port(), 4)
            .await
            .unwrap();
        assert_eq!(c0.local_address(), c4.local_address());
        // Round-trip an RPC so the server task has definitely accepted c0.
        let _ = c0
            .send_rpc_async(Bytes::from_static(b"slot0"), Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(accepted.load(Ordering::SeqCst), 1);

        // Partition 1 maps to slot 1 (different connection).
        let c1 = factory
            .create_client_with_partition("127.0.0.1", addr.port(), 1)
            .await
            .unwrap();
        assert_ne!(c0.local_address(), c1.local_address());
        let _ = c1
            .send_rpc_async(Bytes::from_static(b"slot1"), Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(accepted.load(Ordering::SeqCst), 2);

        // Concurrent creation race on slot 2 must create only ONE connection.
        let mut join_set = tokio::task::JoinSet::new();
        for _ in 0..8 {
            let f = factory.clone();
            let port = addr.port();
            join_set
                .spawn(async move { f.create_client_with_partition("127.0.0.1", port, 2).await });
        }
        let mut slot2_addrs = HashSet::new();
        let mut slot2_client = None;
        while let Some(res) = join_set.join_next().await {
            let c = res.unwrap().unwrap();
            slot2_addrs.insert(c.local_address());
            slot2_client = Some(c);
        }
        assert_eq!(slot2_addrs.len(), 1);
        let _ = slot2_client
            .unwrap()
            .send_rpc_async(Bytes::from_static(b"slot2"), Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(accepted.load(Ordering::SeqCst), 3);

        // Closing slot 0 causes next lookup for partition 0 to reconnect cleanly.
        let old_slot0_addr = c0.local_address();
        c0.close();
        assert!(!c0.is_active());
        let c0_new = factory
            .create_client_with_partition("127.0.0.1", addr.port(), 0)
            .await
            .unwrap();
        assert!(c0_new.is_active());
        assert_ne!(c0_new.local_address(), old_slot0_addr);

        // Random selection (partition_id < 0) spans available slots and never exceeds pool size.
        let mut random_addrs = HashSet::new();
        for _ in 0..40 {
            let c = factory
                .create_client("127.0.0.1", addr.port())
                .await
                .unwrap();
            random_addrs.insert(c.local_address());
        }
        assert!(random_addrs.len() >= 2);
        assert!(random_addrs.len() <= 4);

        // Unmanaged client creates a fresh connection not stored in the pool.
        let unmanaged = factory
            .create_unmanaged_client("127.0.0.1", addr.port())
            .await
            .unwrap();
        assert!(!random_addrs.contains(&unmanaged.local_address()));
        unmanaged.close();

        // Closing factory closes all pooled clients and rejects subsequent calls.
        factory.close();
        assert!(factory.is_closed());
        assert!(!c0_new.is_active());
        assert!(!c1.is_active());
        assert!(matches!(
            factory.create_client("127.0.0.1", addr.port()).await,
            Err(CelebornError::AlreadyClosed { .. })
        ));

        server_task.abort();
    }

    #[tokio::test]
    async fn factory_retries_on_connect_failure_and_exhausts() {
        // Bind then drop an ephemeral port so connections immediately fail with ConnectionRefused.
        let listener = TestListener::bind_local().unwrap();
        let closed_port = listener.local_addr().unwrap().port();
        drop(listener);

        let celeborn_conf = CelebornConf::new();
        celeborn_conf
            .set("celeborn.rpc.io.maxRetries", "2")
            .unwrap();
        celeborn_conf
            .set("celeborn.rpc.io.retryWait", "10ms")
            .unwrap();
        celeborn_conf
            .set("celeborn.rpc.io.connectTimeout", "200ms")
            .unwrap();
        let conf = TransportConf::new(transport_module::RPC_MODULE, celeborn_conf);
        let factory = TransportClientFactory::new(conf, vec![]).unwrap();

        let start = Instant::now();
        let res = factory.create_client("127.0.0.1", closed_port).await;
        assert!(res.is_err());
        // With 2 attempts and 10ms retryWait, at least ~10ms elapsed between attempt 1 and 2.
        assert!(start.elapsed() >= Duration::from_millis(8));
    }

    // -----------------------------------------------------------------------
    // 5. TLS 1.2/1.3 & SASL DIGEST-MD5 / ANONYMOUS Bootstrap Integration
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn factory_tls_handshake_verified_and_rejects_untrusted() {
        let dir = tempfile::tempdir().unwrap();
        let ca = generate_self_signed_certificate(&SelfSignedCertificateConfig {
            common_name: "celeborn-test-ca".to_string(),
            is_ca: true,
            ..SelfSignedCertificateConfig::default()
        })
        .unwrap();
        let now_unix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let leaf_cfg = SelfSignedCertificateConfig {
            common_name: "127.0.0.1".to_string(),
            is_ca: false,
            ..SelfSignedCertificateConfig::default()
        };
        let server_km = generate_ca_signed_certificate(
            "celeborn-test-ca",
            &ca,
            &leaf_cfg,
            now_unix.saturating_sub(3600),
            now_unix + 86_400,
        )
        .unwrap();
        let rogue_km = generate_self_signed_certificate(&SelfSignedCertificateConfig {
            common_name: "rogue-server".to_string(),
            ..SelfSignedCertificateConfig::default()
        })
        .unwrap();

        let ks_path = dir.path().join("server.jks");
        let ts_path = dir.path().join("trust.jks");
        write_pkcs12_keystore(&ks_path, "server", &server_km, "changeit").unwrap();
        write_pkcs12_truststore(&ts_path, &[("ca", ca.cert_chain()[0].clone())], "changeit")
            .unwrap();

        let server_ssl = SslFactory::builder()
            .key_store(Some(ks_path), Some("changeit".to_string()))
            .build()
            .unwrap();
        let client_ssl = SslFactory::builder()
            .trust_store(
                Some(ts_path.clone()),
                Some("changeit".to_string()),
                false,
                Duration::from_secs(10),
            )
            .build()
            .unwrap();

        // Start TLS echo server.
        let listener = TestListener::bind_local().unwrap();
        let addr = listener.local_addr().unwrap();
        let server_ssl_clone = server_ssl.clone();
        let server_task = tokio::spawn(async move {
            while let Ok((tcp, _)) = listener.accept().await {
                let ssl = server_ssl_clone.clone();
                tokio::spawn(async move {
                    let Ok(tls) = ssl.accept(tcp).await else {
                        return;
                    };
                    use futures::{SinkExt, StreamExt};
                    let mut framed = Framed::new(tls, TransportCodec::new());
                    while let Some(Ok(WireMessage::Request(RequestMessage::RpcRequest(rpc)))) =
                        framed.next().await
                    {
                        let _ = framed
                            .send(WireMessage::Response(ResponseMessage::RpcResponse(
                                RpcResponse::new(rpc.request_id, rpc.body),
                            )))
                            .await;
                    }
                });
            }
        });

        let factory = TransportClientFactory::builder(make_conf("replicate"))
            .ssl_factory(Some(client_ssl.clone()))
            .build()
            .unwrap();
        assert!(factory.ssl_encryption_enabled());

        let client = factory
            .create_client("127.0.0.1", addr.port())
            .await
            .unwrap();
        let reply = client
            .send_rpc_async(
                Bytes::from_static(b"tls-secret-payload"),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
        assert_eq!(reply, Bytes::from_static(b"tls-secret-payload"));
        factory.close();
        server_task.abort();

        // Rogue untrusted server must be rejected by the truststore-backed client.
        let rogue_ks = dir.path().join("rogue.jks");
        write_pkcs12_keystore(&rogue_ks, "rogue", &rogue_km, "changeit").unwrap();
        let rogue_ssl = SslFactory::builder()
            .key_store(Some(rogue_ks), Some("changeit".to_string()))
            .build()
            .unwrap();

        let rogue_listener = TestListener::bind_local().unwrap();
        let rogue_addr = rogue_listener.local_addr().unwrap();
        let rogue_task = tokio::spawn(async move {
            if let Ok((tcp, _)) = rogue_listener.accept().await {
                let _ = rogue_ssl.accept(tcp).await;
            }
        });

        let celeborn_conf = CelebornConf::new();
        celeborn_conf
            .set("celeborn.replicate.io.maxRetries", "1")
            .unwrap();
        let untrusted_factory = TransportClientFactory::builder(TransportConf::new(
            transport_module::REPLICATE_MODULE,
            celeborn_conf,
        ))
        .ssl_factory(Some(client_ssl))
        .build()
        .unwrap();

        let res = untrusted_factory
            .create_client("127.0.0.1", rogue_addr.port())
            .await;
        assert!(res.is_err());
        untrusted_factory.close();
        rogue_task.abort();
    }

    struct EchoBaseHandler;

    impl BaseMessageHandler for EchoBaseHandler {
        fn receive_with_callback(
            &self,
            client: &dyn SaslClientContext,
            message: RequestMessage,
            callback: Arc<dyn SaslRpcResponseCallback>,
        ) -> Result<(), SaslError> {
            match message {
                RequestMessage::RpcRequest(rpc) => {
                    let body = rpc.body.to_bytes().unwrap_or_default();
                    let cid = client.client_id().unwrap_or_else(|| "none".to_string());
                    let out = format!("{cid}:{}", String::from_utf8_lossy(&body));
                    callback.on_success(Bytes::from(out));
                    Ok(())
                }
                _ => Ok(()),
            }
        }
    }

    #[tokio::test]
    async fn factory_sasl_digest_md5_and_tls_end_to_end() {
        let secret_registry = Arc::new(SecretRegistryImpl::new());
        secret_registry
            .register("app-42", "super-secret-key")
            .unwrap();

        let server_bootstrap = SaslServerBootstrap::new(make_conf("push"), secret_registry.clone());
        let server_ssl = SslFactory::builder()
            .auto_ssl_enabled(true)
            .build()
            .unwrap();
        let client_ssl = SslFactory::builder().build().unwrap(); // credulous client

        let listener = TestListener::bind_local().unwrap();
        let addr = listener.local_addr().unwrap();
        let server_ssl_c = server_ssl.clone();

        let server_task = tokio::spawn(async move {
            while let Ok((tcp, peer)) = listener.accept().await {
                let ssl = server_ssl_c.clone();
                let handler = server_bootstrap.do_bootstrap(Arc::new(EchoBaseHandler));
                let local = tcp.local_addr().ok();
                tokio::spawn(async move {
                    let Ok(tls) = ssl.accept(tcp).await else {
                        return;
                    };
                    let _server_conn = TransportClient::from_stream(
                        tls,
                        make_conf("push"),
                        local,
                        Some(peer),
                        ConnectionOptions {
                            is_tls: true,
                            inbound_handler: Some(Arc::new(BaseMessageHandlerAdapter::new(
                                handler,
                            ))),
                            ..ConnectionOptions::default()
                        },
                    );
                    // Keep server connection handle alive until peer disconnects.
                    while _server_conn.is_active() {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                });
            }
        });

        // 1. Valid DIGEST-MD5 credentials over TLS succeed and bind client_id.
        let good_bootstrap = Arc::new(SaslClientBootstrap::with_mechanism(
            make_conf("push"),
            "app-42",
            SaslCredentials::new("app-42", "super-secret-key"),
            DIGEST_MD5,
        ));
        let good_factory = TransportClientFactory::builder(make_conf("push"))
            .ssl_factory(Some(client_ssl.clone()))
            .add_bootstrap(good_bootstrap)
            .build()
            .unwrap();

        let client = good_factory
            .create_client("127.0.0.1", addr.port())
            .await
            .unwrap();
        assert_eq!(client.client_id().as_deref(), Some("app-42"));
        let resp = client
            .send_rpc_async(Bytes::from_static(b"hello-sasl"), Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(resp, Bytes::from_static(b"app-42:hello-sasl"));
        good_factory.close();

        // 2. Wrong secret fails SASL bootstrap and closes client cleanly.
        let celeborn_conf = CelebornConf::new();
        celeborn_conf
            .set("celeborn.push.io.maxRetries", "1")
            .unwrap();
        let bad_conf = TransportConf::new("push", celeborn_conf);
        let bad_bootstrap = Arc::new(SaslClientBootstrap::with_mechanism(
            bad_conf.clone(),
            "app-42",
            SaslCredentials::new("app-42", "wrong-secret"),
            DIGEST_MD5,
        ));
        let bad_factory = TransportClientFactory::builder(bad_conf)
            .ssl_factory(Some(client_ssl))
            .add_bootstrap(bad_bootstrap)
            .build()
            .unwrap();

        let err = bad_factory
            .create_client("127.0.0.1", addr.port())
            .await
            .unwrap_err();
        assert!(!err.to_string().is_empty());
        bad_factory.close();

        server_task.abort();
    }

    #[tokio::test]
    async fn factory_sasl_anonymous_bootstrap_end_to_end() {
        let secret_registry = Arc::new(SecretRegistryImpl::new());
        let server_bootstrap =
            SaslServerBootstrap::with_mechanism(make_conf("rpc"), secret_registry, ANONYMOUS);

        let listener = TestListener::bind_local().unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            while let Ok((tcp, peer)) = listener.accept().await {
                let handler = server_bootstrap.do_bootstrap(Arc::new(EchoBaseHandler));
                let local = tcp.local_addr().ok();
                tokio::spawn(async move {
                    let server_conn = TransportClient::from_stream(
                        tcp,
                        make_conf("rpc"),
                        local,
                        Some(peer),
                        ConnectionOptions {
                            inbound_handler: Some(Arc::new(BaseMessageHandlerAdapter::new(
                                handler,
                            ))),
                            ..ConnectionOptions::default()
                        },
                    );
                    while server_conn.is_active() {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                });
            }
        });

        let bootstrap = Arc::new(SaslClientBootstrap::with_mechanism(
            make_conf("rpc"),
            "anon-app",
            SaslCredentials::new("anon-app", ""),
            ANONYMOUS,
        ));
        let factory = TransportClientFactory::new(make_conf("rpc"), vec![bootstrap]).unwrap();
        let client = factory
            .create_client("127.0.0.1", addr.port())
            .await
            .unwrap();
        assert_eq!(client.client_id().as_deref(), Some("anon-app"));
        let resp = client
            .send_rpc_async(Bytes::from_static(b"ping"), Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(resp, Bytes::from_static(b"ANONYMOUS:ping"));

        factory.close();
        server_task.abort();
    }

    // -----------------------------------------------------------------------
    // 6. Malformed frames, idle timeout, heartbeat, and ChannelsLimiter
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn client_handles_malformed_frame_without_panicking() {
        let (client_stream, mut server_stream) = tokio::io::duplex(4096);
        let client = TransportClient::from_stream(
            client_stream,
            make_conf("rpc"),
            None,
            None,
            ConnectionOptions::default(),
        );

        let rpc_fut = client.send_rpc_async(Bytes::from_static(b"req"), Duration::from_secs(5));

        // Server writes an invalid frame type byte (0x7f) with bogus header.
        let server_task = tokio::spawn(async move {
            let mut buf = [0u8; 64];
            let _ = server_stream.read(&mut buf).await;
            let mut bad_frame = Vec::new();
            bad_frame.extend_from_slice(&4i32.to_be_bytes()); // message_size = 4
            bad_frame.push(0x7fu8); // invalid MessageType
            bad_frame.extend_from_slice(&0i32.to_be_bytes()); // body_size = 0
            bad_frame.extend_from_slice(&[1, 2, 3, 4]);
            let _ = server_stream.write_all(&bad_frame).await;
            let _ = server_stream.flush().await;
        });

        let err = rpc_fut.await.unwrap_err();
        assert!(!err.to_string().is_empty());
        // Connection closes cleanly after protocol error.
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!client.is_active());
        server_task.await.unwrap();
    }

    #[tokio::test]
    async fn client_closes_idle_connection_when_enabled() {
        let (client_stream, _server_stream) = tokio::io::duplex(1024);
        let celeborn_conf = CelebornConf::new();
        celeborn_conf
            .set("celeborn.rpc.io.connectionTimeout", "40ms")
            .unwrap();
        let conf = TransportConf::new(transport_module::RPC_MODULE, celeborn_conf);

        let client = TransportClient::from_stream(
            client_stream,
            conf,
            None,
            None,
            ConnectionOptions {
                close_idle_connections: true,
                ..ConnectionOptions::default()
            },
        );
        assert!(client.is_active());

        tokio::time::sleep(Duration::from_millis(120)).await;
        assert!(!client.is_active());
    }

    #[tokio::test]
    async fn client_sends_and_echoes_heartbeats() {
        let (client_stream, mut server_stream) = tokio::io::duplex(4096);
        let celeborn_conf = CelebornConf::new();
        celeborn_conf
            .set("celeborn.rpc.heartbeat.interval", "25ms")
            .unwrap();
        let conf = TransportConf::new(transport_module::RPC_MODULE, celeborn_conf);

        let _client = TransportClient::from_stream(
            client_stream,
            conf,
            None,
            None,
            ConnectionOptions {
                enable_heartbeat: true,
                ..ConnectionOptions::default()
            },
        );

        let mut buf = BytesMut::with_capacity(64);
        let mut decoder = TransportFrameDecoder::new();
        let received = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let n = server_stream.read_buf(&mut buf).await.unwrap();
                assert!(n > 0);
                if let Some(msg) = decoder.decode(&mut buf).unwrap() {
                    return msg;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(
            received,
            WireMessage::Request(RequestMessage::Heartbeat(Heartbeat))
        );

        // Verify non-heartbeat client echoes inbound Heartbeat frames.
        let (c2_stream, mut s2_stream) = tokio::io::duplex(4096);
        let _c2 = TransportClient::from_stream(
            c2_stream,
            make_conf("rpc"),
            None,
            None,
            ConnectionOptions {
                enable_heartbeat: false,
                ..ConnectionOptions::default()
            },
        );

        let mut enc = MessageEncoder::new();
        let mut out = BytesMut::new();
        enc.encode(
            WireMessage::Request(RequestMessage::Heartbeat(Heartbeat)),
            &mut out,
        )
        .unwrap();
        s2_stream.write_all(&out).await.unwrap();
        s2_stream.flush().await.unwrap();

        let mut echo_buf = BytesMut::with_capacity(64);
        let mut echo_dec = TransportFrameDecoder::new();
        let echoed = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let n = s2_stream.read_buf(&mut echo_buf).await.unwrap();
                assert!(n > 0);
                if let Some(msg) = echo_dec.decode(&mut echo_buf).unwrap() {
                    return msg;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(
            echoed,
            WireMessage::Request(RequestMessage::Heartbeat(Heartbeat))
        );
    }

    #[tokio::test]
    async fn factory_integrates_channels_limiter() {
        let (addr, server_task) = spawn_test_server(|req| match req {
            RequestMessage::RpcRequest(rpc) => Some(ResponseMessage::RpcResponse(
                RpcResponse::new(rpc.request_id, rpc.body),
            )),
            _ => None,
        })
        .await;

        let limiter = ChannelsLimiter::new("push", Duration::from_millis(50), false);
        let factory = TransportClientFactory::builder(make_conf("push"))
            .channels_limiter(limiter.clone())
            .build()
            .unwrap();

        let client = factory
            .create_client("127.0.0.1", addr.port())
            .await
            .unwrap();
        assert_eq!(limiter.active_channel_count(), 1);

        let resp = client
            .send_rpc_async(Bytes::from_static(b"limited-ok"), Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(resp, Bytes::from_static(b"limited-ok"));

        factory.close();
        drop(client);
        // Allow background tasks to exit and drop the LimitedStream registration.
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(limiter.active_channel_count(), 0);
        server_task.abort();
    }

    #[test]
    fn response_handler_enforces_max_outstanding_limit() {
        let handler = TransportResponseHandler::with_max_outstanding(make_conf("data"), None, 2);
        handler
            .try_add_rpc_request(1, rpc_callback(|_| {}, |_| {}))
            .unwrap();
        handler
            .try_add_rpc_request(2, rpc_callback(|_| {}, |_| {}))
            .unwrap();
        let err = handler
            .try_add_rpc_request(3, rpc_callback(|_| {}, |_| {}))
            .unwrap_err();
        assert!(err.to_string().contains("Outstanding request limit"));
        assert_eq!(handler.num_outstanding_requests(), 2);
    }

    #[tokio::test]
    async fn factory_enforces_max_pooled_peers_and_evicts_inactive() {
        let (addr1, task1) = spawn_test_server(|req| match req {
            RequestMessage::RpcRequest(rpc) => Some(ResponseMessage::RpcResponse(
                RpcResponse::new(rpc.request_id, rpc.body),
            )),
            _ => None,
        })
        .await;
        let (addr2, task2) = spawn_test_server(|req| match req {
            RequestMessage::RpcRequest(rpc) => Some(ResponseMessage::RpcResponse(
                RpcResponse::new(rpc.request_id, rpc.body),
            )),
            _ => None,
        })
        .await;

        let celeborn_conf = CelebornConf::new();
        celeborn_conf
            .set("celeborn.rpc.io.maxRetries", "1")
            .unwrap();
        let factory = TransportClientFactory::builder(TransportConf::new("rpc", celeborn_conf))
            .max_pooled_peers(1)
            .build()
            .unwrap();

        let c1 = factory
            .create_client("127.0.0.1", addr1.port())
            .await
            .unwrap();
        assert_eq!(factory.pooled_peer_count(), 1);

        // With peer 1 active and max_pooled_peers=1, peer 2 is rejected.
        let err = factory
            .create_client("127.0.0.1", addr2.port())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("peer pool limit"));

        // Closing peer 1 allows evicting its inactive pool and connecting to peer 2.
        c1.close();
        let c2 = factory
            .create_client("127.0.0.1", addr2.port())
            .await
            .unwrap();
        assert!(c2.is_active());
        assert_eq!(factory.pooled_peer_count(), 1);

        factory.close();
        task1.abort();
        task2.abort();
    }

    #[tokio::test]
    async fn try_push_data_full_queue_returns_err_without_closing_channel() {
        let (client_stream, _server_stream) = tokio::io::duplex(64);
        let options = ConnectionOptions {
            outbound_queue_capacity: 1,
            ..ConnectionOptions::default()
        };
        let client = TransportClient::from_stream(
            client_stream,
            make_conf("replicate"),
            None,
            None,
            options,
        );

        let payload = Bytes::from(vec![7u8; 256]);
        let mut hit_full = false;
        for i in 0..32 {
            let msg = PushData::new(
                1,
                "app-1".to_string(),
                format!("{i}-0"),
                ManagedBuffer::from_bytes(payload.clone()),
            );
            let cb = rpc_callback(|_| {}, |_| {});
            if let Err(returned) = client.try_push_data(msg, Duration::from_secs(5), cb) {
                assert_eq!(returned.partition_unique_id, format!("{i}-0"));
                hit_full = true;
                break;
            }
        }

        assert!(hit_full, "expected outbound queue saturation");
        assert!(
            client.is_active(),
            "try_push_data must not close a healthy channel when outbound queue is full"
        );
        client.close();
    }
}
