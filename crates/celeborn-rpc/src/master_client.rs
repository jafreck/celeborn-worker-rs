//! High-availability `MasterClient`, `MasterEndpointResolver`, and `StaticMasterEndpointResolver`.
//!
//! Mirrors Apache Celeborn 0.7.0:
//! - `org.apache.celeborn.common.client.MasterClient`
//! - `org.apache.celeborn.common.client.MasterEndpointResolver`
//! - `org.apache.celeborn.common.client.StaticMasterEndpointResolver`
//!
//! Provides:
//! - Monotonic Ratis-compatible request ID generation (`<uuid>#<callId>`)
//! - External (`MasterEndpoint`, default port `9097`) and worker-internal
//!   (`MasterInternalEndpoint`, default port `8097`) endpoint resolution
//! - Round-robin failover across `celeborn.master.endpoints` / `celeborn.master.internal.endpoints`
//! - Structured `MasterNotLeaderException` leader-redirect failover (including cause-chain
//!   inspection, chained setup redirects, cycle detection, and `LEADER_NOT_PRESENTED` handling)
//! - Retry/backoff on `IOException`, `RpcTimeoutException`, and `OutboxStoppedException`
//! - `ask_sync`, `ask_transport`, `ask_proto`, `ask_wire`, and sequential background one-way `send`

use std::collections::HashSet;
use std::error::Error as StdError;
use std::fmt;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use celeborn_common::conf::CelebornConf;
use celeborn_common::error::{
    CelebornError, MasterNotLeaderInfo, Result, RpcTimeout, LEADER_NOT_PRESENTED,
};
use celeborn_common::utils::Utils;
use celeborn_proto::control_messages::{ControlMessage, OneWayMessageResponse};
use celeborn_proto::domain::RpcNameConstants;
use celeborn_proto::pb::MessageType;
use celeborn_proto::TransportMessage;
use parking_lot::{Mutex, RwLock};
use prost::Message as ProstMessage;
use rand::RngCore;
use tokio::sync::{mpsc, Notify};
use tokio::task::JoinHandle;
use tracing::{debug, error, info, warn};

use crate::java_serde::RpcWireMessage;
use crate::rpc_core::{RpcAddress, RpcEndpointRef, RpcEnv};

// ============================================================================
// Constants
// ============================================================================

/// Separator between UUID and monotonic call ID in Ratis request IDs (`"<uuid>#<callId>"`).
///
/// Mirrors `MasterClient.SPLITTER`.
pub const REQUEST_ID_SPLITTER: &str = "#";

/// Default HA master external RPC port (`celeborn.master.ha.node.<id>.port`).
pub const DEFAULT_HA_MASTER_PORT: i32 = 9097;

/// Default HA master internal RPC port (`celeborn.master.ha.node.<id>.internal.port`).
pub const DEFAULT_HA_MASTER_INTERNAL_PORT: i32 = 8097;

/// Default `celeborn.master.endpoints.resolver` class name.
pub const STATIC_MASTER_ENDPOINT_RESOLVER_CLASS: &str =
    "org.apache.celeborn.common.client.StaticMasterEndpointResolver";

/// Default per-retry linear backoff step in milliseconds (`numTries * 100L`).
pub const DEFAULT_RETRY_SLEEP_STEP_MS: u64 = 100;

/// Default maximum retry backoff sleep in milliseconds (`sleepLimitTime = 2000`).
pub const DEFAULT_RETRY_SLEEP_LIMIT_MS: u64 = 2000;

/// Bounded queue capacity for asynchronous one-way messages submitted via [`MasterClient::send`].
pub const DEFAULT_ONE_WAY_QUEUE_CAPACITY: usize = 1024;

static CALL_ID_COUNTER: AtomicU64 = AtomicU64::new(0);

// ============================================================================
// Request ID Utilities
// ============================================================================

/// Returns the next monotonic non-negative call ID (`CALL_ID_COUNTER.getAndIncrement() & Long.MAX_VALUE`).
#[inline]
pub fn next_call_id() -> i64 {
    (CALL_ID_COUNTER.fetch_add(1, Ordering::Relaxed) & (i64::MAX as u64)) as i64
}

/// Encodes `(uuid, call_id)` as `"<uuid>#<call_id>"`, matching `MasterClient.encodeRequestId`.
#[inline]
pub fn encode_request_id(uuid: &str, call_id: i64) -> String {
    format!("{uuid}{REQUEST_ID_SPLITTER}{call_id}")
}

/// Decodes `"<uuid>#<call_id>"` into `(uuid, call_id)`, returning `None` if malformed.
///
/// Mirrors `MasterClient.decodeRequestId`.
pub fn decode_request_id(request_id: &str) -> Option<(String, i64)> {
    let (uuid, rest) = request_id.split_once(REQUEST_ID_SPLITTER)?;
    let call_part = rest.split(REQUEST_ID_SPLITTER).next()?;
    let call_id = call_part.parse::<i64>().ok()?;
    Some((uuid.to_string(), call_id))
}

/// Generates a fresh RFC 4122 UUIDv4 combined with a monotonic call ID (`"<uuid>#<callId>"`).
///
/// Mirrors `MasterClient.genRequestId`.
pub fn gen_request_id() -> String {
    encode_request_id(&generate_uuid_v4(), next_call_id())
}

fn generate_uuid_v4() -> String {
    let mut bytes = [0u8; 16];
    rand::rng().fill_bytes(&mut bytes);
    // RFC 4122 version 4 and variant 10xx.
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        bytes[4],
        bytes[5],
        bytes[6],
        bytes[7],
        bytes[8],
        bytes[9],
        bytes[10],
        bytes[11],
        bytes[12],
        bytes[13],
        bytes[14],
        bytes[15],
    )
}

// ============================================================================
// MasterEndpointResolver & StaticMasterEndpointResolver
// ============================================================================

/// Resolves and maintains the list of active Celeborn Master RPC endpoints.
///
/// Mirrors `org.apache.celeborn.common.client.MasterEndpointResolver`.
pub trait MasterEndpointResolver: Send + Sync + fmt::Debug {
    /// Returns the target master RPC endpoint name:
    /// - [`RpcNameConstants::MASTER_INTERNAL_EP`] when `is_worker && conf.internal_port_enabled()`
    /// - [`RpcNameConstants::MASTER_EP`] otherwise.
    fn master_endpoint_name(&self) -> &str;

    /// Atomically returns whether active master endpoints were updated since the last call
    /// and resets the flag to `false`.
    fn get_updated_and_reset(&self) -> bool;

    /// Returns a snapshot of currently active master `"host:port"` endpoint strings.
    fn get_active_master_endpoints(&self) -> Vec<String>;

    /// Resolves raw configured endpoint strings into normalized `"host:port"` addresses.
    fn resolve(&self, endpoints: &[String]) -> Result<()>;

    /// Updates active master endpoints dynamically (no-op for static resolvers).
    fn update(&self, endpoints: &[String]) -> Result<()>;
}

/// Determines the target master endpoint name from configuration and role.
pub fn resolve_master_endpoint_name(conf: &CelebornConf, is_worker: bool) -> Result<&'static str> {
    if is_worker && conf.internal_port_enabled()? {
        Ok(RpcNameConstants::MASTER_INTERNAL_EP)
    } else {
        Ok(RpcNameConstants::MASTER_EP)
    }
}

/// Normalizes configured master endpoint entries by replacing `<localhost>` with
/// [`Utils::local_host_name`] and filling omitted ports with `default_port`.
pub fn normalize_master_endpoints(
    endpoints: &[String],
    local_host: &str,
    default_port: i32,
) -> Result<Vec<String>> {
    let mut resolved = Vec::with_capacity(endpoints.len());
    for raw in endpoints {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        let substituted = trimmed.replace("<localhost>", local_host);
        let (host, port) = Utils::parse_host_port(&substituted)?;
        let effective_port = if port == 0 { default_port } else { port };
        resolved.push(format!("{host}:{effective_port}"));
    }
    Ok(resolved)
}

/// Static [`MasterEndpointResolver`] backed by `celeborn.master.endpoints` or
/// `celeborn.master.internal.endpoints`.
///
/// Mirrors `org.apache.celeborn.common.client.StaticMasterEndpointResolver`.
pub struct StaticMasterEndpointResolver {
    conf: CelebornConf,
    is_worker: bool,
    master_endpoint_name: &'static str,
    active_master_endpoints: RwLock<Vec<String>>,
    updated: AtomicBool,
}

impl fmt::Debug for StaticMasterEndpointResolver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StaticMasterEndpointResolver")
            .field("is_worker", &self.is_worker)
            .field("master_endpoint_name", &self.master_endpoint_name)
            .field(
                "active_master_endpoints",
                &*self.active_master_endpoints.read(),
            )
            .finish()
    }
}

impl StaticMasterEndpointResolver {
    /// Creates a new [`StaticMasterEndpointResolver`] from `conf` and `is_worker`.
    pub fn new(conf: CelebornConf, is_worker: bool) -> Result<Self> {
        let master_endpoint_name = resolve_master_endpoint_name(&conf, is_worker)?;
        let raw_endpoints = if master_endpoint_name == RpcNameConstants::MASTER_INTERNAL_EP {
            conf.master_internal_endpoints()?
        } else {
            conf.master_endpoints()?
        };

        let resolver = Self {
            conf,
            is_worker,
            master_endpoint_name,
            active_master_endpoints: RwLock::new(Vec::new()),
            updated: AtomicBool::new(false),
        };
        resolver.resolve(&raw_endpoints)?;
        Ok(resolver)
    }

    /// Returns whether this resolver was constructed for a worker process.
    #[inline]
    pub const fn is_worker(&self) -> bool {
        self.is_worker
    }

    /// Returns the default HA master port for this resolver (`8097` internal / `9097` external).
    #[inline]
    pub fn default_ha_master_port(&self) -> i32 {
        if self.master_endpoint_name == RpcNameConstants::MASTER_INTERNAL_EP {
            DEFAULT_HA_MASTER_INTERNAL_PORT
        } else {
            DEFAULT_HA_MASTER_PORT
        }
    }
}

impl MasterEndpointResolver for StaticMasterEndpointResolver {
    fn master_endpoint_name(&self) -> &str {
        self.master_endpoint_name
    }

    fn get_updated_and_reset(&self) -> bool {
        self.updated
            .compare_exchange(true, false, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    fn get_active_master_endpoints(&self) -> Vec<String> {
        self.active_master_endpoints.read().clone()
    }

    fn resolve(&self, endpoints: &[String]) -> Result<()> {
        let ha_master_port = self.default_ha_master_port();
        let local_host = Utils::local_host_name(&self.conf);
        let resolved = normalize_master_endpoints(endpoints, &local_host, ha_master_port)?;
        info!(
            endpoint_name = self.master_endpoint_name,
            master_endpoints = ?resolved,
            "masterEndpoints = {:?}",
            resolved
        );
        *self.active_master_endpoints.write() = resolved;
        Ok(())
    }

    fn update(&self, _endpoints: &[String]) -> Result<()> {
        Ok(())
    }
}

/// Instantiates the [`MasterEndpointResolver`] configured by `celeborn.master.endpoints.resolver`.
///
/// Mirrors `Utils.instantiateMasterEndpointResolver`.
pub fn instantiate_master_endpoint_resolver(
    conf: &CelebornConf,
    is_worker: bool,
) -> Result<Arc<dyn MasterEndpointResolver>> {
    let class_name = conf.master_endpoint_resolver()?;
    match class_name.trim() {
        STATIC_MASTER_ENDPOINT_RESOLVER_CLASS | "StaticMasterEndpointResolver" => Ok(Arc::new(
            StaticMasterEndpointResolver::new(conf.clone(), is_worker)?,
        )),
        other => Err(CelebornError::celeborn(format!(
            "Failed to instantiate masterEndpointResolver {other}."
        ))),
    }
}

// ============================================================================
// MasterClient
// ============================================================================

struct MasterClientInner {
    rpc_env: Arc<dyn RpcEnv>,
    master_endpoint_resolver: Arc<dyn MasterEndpointResolver>,
    max_retries: AtomicUsize,
    rpc_timeout: RpcTimeout,
    rpc_endpoint_ref: Mutex<Option<Arc<dyn RpcEndpointRef>>>,
    conf: CelebornConf,
    is_worker: bool,
    retry_sleep_step_ms: u64,
    retry_sleep_limit_ms: u64,
    closed: AtomicBool,
    shutdown_notify: Notify,
}

struct OneWaySenderState {
    tx: Option<mpsc::Sender<RpcWireMessage>>,
    handle: Option<JoinHandle<()>>,
}

/// High-availability RPC client communicating with Celeborn Master (single-node or Raft HA).
///
/// Mirrors `org.apache.celeborn.common.client.MasterClient`.
pub struct MasterClient {
    inner: Arc<MasterClientInner>,
    one_way: Mutex<OneWaySenderState>,
    one_way_queue_capacity: usize,
}

impl fmt::Debug for MasterClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MasterClient")
            .field("is_worker", &self.inner.is_worker)
            .field(
                "master_endpoint_name",
                &self.inner.master_endpoint_resolver.master_endpoint_name(),
            )
            .field("max_retries", &self.max_retries())
            .field("rpc_timeout", &self.inner.rpc_timeout)
            .field("current_endpoint", &self.current_endpoint_address())
            .field("closed", &self.is_closed())
            .finish()
    }
}

impl MasterClient {
    /// Creates a new [`MasterClient`] resolving master endpoints from `conf`.
    pub fn new(rpc_env: Arc<dyn RpcEnv>, conf: CelebornConf, is_worker: bool) -> Result<Self> {
        let resolver = instantiate_master_endpoint_resolver(&conf, is_worker)?;
        Self::with_resolver(rpc_env, conf, is_worker, resolver)
    }

    /// Creates a new [`MasterClient`] using an explicit [`MasterEndpointResolver`].
    pub fn with_resolver(
        rpc_env: Arc<dyn RpcEnv>,
        conf: CelebornConf,
        is_worker: bool,
        master_endpoint_resolver: Arc<dyn MasterEndpointResolver>,
    ) -> Result<Self> {
        let max_retries = conf.master_client_max_retries()?.max(0) as usize;
        let rpc_timeout = conf.master_client_rpc_ask_timeout()?;

        Ok(Self {
            inner: Arc::new(MasterClientInner {
                rpc_env,
                master_endpoint_resolver,
                max_retries: AtomicUsize::new(max_retries),
                rpc_timeout,
                rpc_endpoint_ref: Mutex::new(None),
                conf,
                is_worker,
                retry_sleep_step_ms: DEFAULT_RETRY_SLEEP_STEP_MS,
                retry_sleep_limit_ms: DEFAULT_RETRY_SLEEP_LIMIT_MS,
                closed: AtomicBool::new(false),
                shutdown_notify: Notify::new(),
            }),
            one_way: Mutex::new(OneWaySenderState {
                tx: None,
                handle: None,
            }),
            one_way_queue_capacity: DEFAULT_ONE_WAY_QUEUE_CAPACITY,
        })
    }

    /// Overrides retry backoff parameters (defaults: `100ms` step, `2000ms` cap).
    ///
    /// Must be called before sharing the client across tasks.
    pub fn with_retry_backoff(mut self, step_ms: u64, limit_ms: u64) -> Self {
        if let Some(inner) = Arc::get_mut(&mut self.inner) {
            inner.retry_sleep_step_ms = step_ms;
            inner.retry_sleep_limit_ms = limit_ms;
        }
        self
    }

    /// Overrides the bounded queue capacity for asynchronous one-way [`Self::send`] calls.
    pub fn with_one_way_queue_capacity(mut self, capacity: usize) -> Self {
        self.one_way_queue_capacity = capacity.max(1);
        self
    }

    /// Returns the next monotonic non-negative call ID.
    #[inline]
    pub fn next_call_id() -> i64 {
        next_call_id()
    }

    /// Encodes `(uuid, call_id)` as `"<uuid>#<call_id>"`.
    #[inline]
    pub fn encode_request_id(uuid: &str, call_id: i64) -> String {
        encode_request_id(uuid, call_id)
    }

    /// Decodes `"<uuid>#<call_id>"` into `(uuid, call_id)`.
    #[inline]
    pub fn decode_request_id(request_id: &str) -> Option<(String, i64)> {
        decode_request_id(request_id)
    }

    /// Generates a fresh `"<uuid>#<call_id>"` Ratis request ID.
    #[inline]
    pub fn gen_request_id() -> String {
        gen_request_id()
    }

    /// Returns the current effective `max_retries` value (mirrors `MasterClient.getMaxRetries`).
    #[inline]
    pub fn max_retries(&self) -> usize {
        self.inner.max_retries.load(Ordering::Acquire)
    }

    /// Returns the configured RPC ask timeout (`celeborn.masterClient.rpcAskTimeout`).
    #[inline]
    pub fn rpc_timeout(&self) -> &RpcTimeout {
        &self.inner.rpc_timeout
    }

    /// Returns whether this client belongs to a worker node.
    #[inline]
    pub fn is_worker(&self) -> bool {
        self.inner.is_worker
    }

    /// Returns the target master endpoint name (`MasterEndpoint` or `MasterInternalEndpoint`).
    #[inline]
    pub fn master_endpoint_name(&self) -> &str {
        self.inner.master_endpoint_resolver.master_endpoint_name()
    }

    /// Returns a snapshot of active master endpoints from the resolver.
    #[inline]
    pub fn active_master_endpoints(&self) -> Vec<String> {
        self.inner
            .master_endpoint_resolver
            .get_active_master_endpoints()
    }

    /// Returns the currently cached master [`RpcAddress`], if connected.
    #[inline]
    pub fn current_endpoint_address(&self) -> Option<RpcAddress> {
        self.inner
            .rpc_endpoint_ref
            .lock()
            .as_ref()
            .and_then(|r| r.address())
    }

    /// Returns the underlying [`MasterEndpointResolver`].
    #[inline]
    pub fn resolver(&self) -> &Arc<dyn MasterEndpointResolver> {
        &self.inner.master_endpoint_resolver
    }

    /// Returns the underlying [`RpcEnv`].
    #[inline]
    pub fn rpc_env(&self) -> &Arc<dyn RpcEnv> {
        &self.inner.rpc_env
    }

    /// Returns the [`CelebornConf`] associated with this client.
    #[inline]
    pub fn conf(&self) -> &CelebornConf {
        &self.inner.conf
    }

    /// Returns `true` if [`Self::close`] has been invoked.
    #[inline]
    pub fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::Acquire)
    }

    /// Submits a one-way [`ControlMessage`] to the sequential background sender.
    ///
    /// Automatically assigns a fresh Ratis `request_id` if `message` is a master request message.
    /// Internally executes a synchronous `ask` expecting [`OneWayMessageResponse`] so HA leader
    /// failover is still observed, matching `MasterClient.send(Message)`.
    pub fn send(&self, mut message: ControlMessage) -> Result<()> {
        if message.request_id().is_some() {
            message.set_request_id(gen_request_id());
        }
        let tm = message
            .to_transport_message()
            .map_err(|e| CelebornError::celeborn_io(e.to_string()))?;
        self.send_transport(tm)
    }

    /// Submits a raw [`TransportMessage`] to the sequential background one-way sender.
    pub fn send_transport(&self, message: TransportMessage) -> Result<()> {
        self.send_wire(RpcWireMessage::TransportMessage(message))
    }

    /// Submits a raw [`RpcWireMessage`] to the sequential background one-way sender.
    pub fn send_wire(&self, message: RpcWireMessage) -> Result<()> {
        if self.is_closed() {
            return Err(CelebornError::already_closed("MasterClient is closed"));
        }

        let tx = {
            let mut state = self.one_way.lock();
            if self.is_closed() {
                return Err(CelebornError::already_closed("MasterClient is closed"));
            }
            if let Some(existing) = &state.tx {
                existing.clone()
            } else {
                let runtime = tokio::runtime::Handle::try_current().map_err(|_| {
                    CelebornError::runtime(
                        "No active Tokio runtime available for MasterClient::send",
                    )
                })?;
                let (tx, mut rx) = mpsc::channel::<RpcWireMessage>(self.one_way_queue_capacity);
                let inner = Arc::clone(&self.inner);
                let handle = runtime.spawn(async move {
                    while let Some(msg) = rx.recv().await {
                        if inner.closed.load(Ordering::Acquire) {
                            break;
                        }
                        match inner.send_message_inner(msg).await {
                            Ok(RpcWireMessage::TransportMessage(tm)) => {
                                if let Err(e) = OneWayMessageResponse::from_transport_message(&tm) {
                                    warn!(
                                        error = %e,
                                        "Unexpected reply for one-way message (expected OneWayMessageResponse)."
                                    );
                                }
                            }
                            Ok(other) => {
                                warn!(
                                    reply = ?other,
                                    "Unexpected wire reply for one-way message (expected OneWayMessageResponse)."
                                );
                            }
                            Err(e) => {
                                warn!(
                                    error = %e,
                                    "Exception occurs while send one-way message."
                                );
                            }
                        }
                    }
                });
                state.tx = Some(tx.clone());
                state.handle = Some(handle);
                tx
            }
        };

        debug!(message = ?message, "Send one-way message.");
        tx.try_send(message).map_err(|err| match err {
            mpsc::error::TrySendError::Full(_) => {
                warn!("MasterClient one-way message queue is full; dropping message.");
                CelebornError::runtime("MasterClient one-way message queue is full")
            }
            mpsc::error::TrySendError::Closed(_) => {
                CelebornError::already_closed("MasterClient one-way sender is closed")
            }
        })
    }

    /// Sends a typed [`ControlMessage`] request to Master and awaits the decoded [`ControlMessage`]
    /// reply, automatically assigning a fresh Ratis `request_id` (if applicable) and failing over
    /// across HA masters on `MasterNotLeader` or retryable RPC failures.
    ///
    /// Mirrors `MasterClient.askSync(Message, Class<T>)`.
    pub async fn ask_sync(&self, mut message: ControlMessage) -> Result<ControlMessage> {
        if message.request_id().is_some() {
            message.set_request_id(gen_request_id());
        }
        let tm = message
            .to_transport_message()
            .map_err(|e| CelebornError::celeborn_io(e.to_string()))?;
        let reply_tm = self.ask_transport(tm).await?;
        ControlMessage::from_transport_message(&reply_tm)
            .map_err(|e| CelebornError::celeborn_io(e.to_string()))
    }

    /// Sends a [`ControlMessage`] expecting [`OneWayMessageResponse`] synchronously with HA
    /// failover (e.g., `ReportWorkerUnavailable`, `ReportWorkerDecommission`).
    pub async fn ask_one_way_sync(
        &self,
        mut message: ControlMessage,
    ) -> Result<OneWayMessageResponse> {
        if message.request_id().is_some() {
            message.set_request_id(gen_request_id());
        }
        let tm = message
            .to_transport_message()
            .map_err(|e| CelebornError::celeborn_io(e.to_string()))?;
        let reply_tm = self.ask_transport(tm).await?;
        OneWayMessageResponse::from_transport_message(&reply_tm)
            .map_err(|e| CelebornError::celeborn_io(e.to_string()))
    }

    /// Sends a raw protobuf message (`req_type`, `req`) and decodes the expected protobuf response
    /// (`expected_resp_type`), mirroring `MasterClient.askSync(GeneratedMessageV3, Class<T>)`.
    pub async fn ask_proto<Req, Resp>(
        &self,
        req_type: MessageType,
        req: &Req,
        expected_resp_type: MessageType,
    ) -> Result<Resp>
    where
        Req: ProstMessage,
        Resp: ProstMessage + Default,
    {
        let tm = TransportMessage::from_proto(req_type, req);
        let reply_tm = self.ask_transport(tm).await?;
        if reply_tm.message_type() != Some(expected_resp_type) {
            return Err(CelebornError::celeborn(format!(
                "Unexpected Master reply message type: expected {:?}, got {}",
                expected_resp_type,
                reply_tm.message_type_value()
            )));
        }
        reply_tm.parse_payload::<Resp>().map_err(Into::into)
    }

    /// Sends a [`TransportMessage`] to Master and awaits a [`TransportMessage`] reply with HA
    /// failover and retries.
    pub async fn ask_transport(&self, message: TransportMessage) -> Result<TransportMessage> {
        let reply = self
            .ask_wire(RpcWireMessage::TransportMessage(message))
            .await?;
        match reply {
            RpcWireMessage::TransportMessage(tm) => Ok(tm),
            RpcWireMessage::RpcFailure(err) | RpcWireMessage::Throwable(err) => {
                Err(err.to_celeborn_error())
            }
            other => Err(CelebornError::celeborn(format!(
                "Unexpected Master RPC reply: expected TransportMessage, got {other:?}"
            ))),
        }
    }

    /// Core request-reply entry point sending an [`RpcWireMessage`] with HA failover and retries.
    pub async fn ask_wire(&self, message: RpcWireMessage) -> Result<RpcWireMessage> {
        if self.is_closed() {
            return Err(CelebornError::already_closed("MasterClient is closed"));
        }
        self.inner.send_message_inner(message).await
    }

    /// Closes this client and stops its background one-way message sender.
    ///
    /// Mirrors `MasterClient.close`.
    pub fn close(&self) {
        self.inner.closed.store(true, Ordering::Release);
        self.inner.shutdown_notify.notify_waiters();
        let mut state = self.one_way.lock();
        state.tx.take();
        if let Some(handle) = state.handle.take() {
            handle.abort();
        }
    }

    /// Closes this client and awaits termination of the background one-way sender task.
    pub async fn close_and_wait(&self) {
        self.inner.closed.store(true, Ordering::Release);
        self.inner.shutdown_notify.notify_waiters();
        let handle = {
            let mut state = self.one_way.lock();
            state.tx.take();
            state.handle.take()
        };
        if let Some(handle) = handle {
            let _ = handle.await;
        }
    }
}

impl Drop for MasterClient {
    fn drop(&mut self) {
        self.close();
    }
}

impl MasterClientInner {
    async fn send_message_inner(&self, message: RpcWireMessage) -> Result<RpcWireMessage> {
        let mut last_err: Option<CelebornError> = None;
        let mut num_tries: usize = 0;
        let mut should_retry = true;

        debug!(message = ?message, "Send rpc message.");
        let mut current_master_idx: usize = 0;

        while num_tries <= self.max_retries.load(Ordering::Acquire) && should_retry {
            if self.closed.load(Ordering::Acquire) {
                return Err(last_err
                    .unwrap_or_else(|| CelebornError::already_closed("MasterClient is closed")));
            }

            let mut endpoint_ref: Option<Arc<dyn RpcEndpointRef>> = None;
            let attempt_result = async {
                let ref_ = self
                    .get_or_setup_rpc_endpoint_ref(&mut current_master_idx)
                    .await?;
                endpoint_ref = Some(Arc::clone(&ref_));
                let reply = ref_
                    .ask_sync_with_timeout(message.clone(), self.rpc_timeout.clone())
                    .await?;
                match reply {
                    RpcWireMessage::RpcFailure(t) | RpcWireMessage::Throwable(t) => {
                        Err(t.to_celeborn_error())
                    }
                    other => Ok(other),
                }
            }
            .await;

            match attempt_result {
                Ok(reply) => return Ok(reply),
                Err(err) => {
                    should_retry = self.should_retry(endpoint_ref.as_ref(), &err).await;
                    last_err = Some(err);
                    if should_retry {
                        num_tries = num_tries.saturating_add(1);
                        let max_retries = self.max_retries.load(Ordering::Acquire);
                        if num_tries <= max_retries {
                            let sleep_ms = compute_backoff_ms(
                                num_tries,
                                self.retry_sleep_step_ms,
                                self.retry_sleep_limit_ms,
                            );
                            if sleep_ms > 0 {
                                tokio::select! {
                                    () = tokio::time::sleep(Duration::from_millis(sleep_ms)) => {}
                                    () = self.shutdown_notify.notified() => {
                                        return Err(last_err.unwrap_or_else(|| {
                                            CelebornError::already_closed("MasterClient is closed")
                                        }));
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        let max_retries = self.max_retries.load(Ordering::Acquire);
        let final_err = last_err
            .unwrap_or_else(|| CelebornError::celeborn("Send rpc failed without an error detail"));
        error!(
            num_tries = num_tries,
            max_retries = max_retries,
            error = %final_err,
            "Send rpc with failure, has tried {}, max try {}!",
            num_tries,
            max_retries
        );
        Err(final_err)
    }

    fn suggested_leader_address<'a>(&self, info: &'a MasterNotLeaderInfo) -> &'a str {
        if self.is_worker {
            let internal = info.suggested_internal_leader_address();
            if !internal.is_empty() {
                internal
            } else {
                info.suggested_leader_address()
            }
        } else {
            info.suggested_leader_address()
        }
    }

    async fn should_retry(
        &self,
        old_ref: Option<&Arc<dyn RpcEndpointRef>>,
        err: &CelebornError,
    ) -> bool {
        // A redirect can arrive wrapped by await_result or by endpoint setup during bootstrap.
        // Search the full cause chain so both paths can retry against the suggested leader.
        if let Some(info) = find_master_not_leader(err) {
            let leader_addr = self.suggested_leader_address(info);
            if leader_addr != LEADER_NOT_PRESENTED {
                if !self.set_rpc_endpoint_ref(leader_addr).await {
                    self.reset_rpc_endpoint_ref(old_ref);
                }
            } else {
                warn!("Master leader is not present currently, please check masters' status!");
                self.reset_rpc_endpoint_ref(old_ref);
            }
            return true;
        }
        if is_retryable_rpc_failure(err) {
            self.reset_rpc_endpoint_ref(old_ref);
            return true;
        }
        false
    }

    async fn set_rpc_endpoint_ref(&self, master_endpoint: &str) -> bool {
        let mut next_master_endpoint = master_endpoint.to_string();
        let mut tried_master_endpoints = HashSet::new();

        while tried_master_endpoints.insert(next_master_endpoint.clone()) {
            match self.setup_endpoint_ref(&next_master_endpoint).await {
                Ok(Some(endpoint_ref)) => {
                    *self.rpc_endpoint_ref.lock() = Some(endpoint_ref);
                    info!(
                        master_endpoint = %next_master_endpoint,
                        "Fail over to master {}.",
                        next_master_endpoint
                    );
                    return true;
                }
                Ok(None) => break,
                Err(err) => {
                    let Some(info) = find_master_not_leader(&err) else {
                        break;
                    };
                    let leader_addr = self.suggested_leader_address(info);
                    if leader_addr == LEADER_NOT_PRESENTED {
                        break;
                    }
                    next_master_endpoint = leader_addr.to_string();
                }
            }
        }

        *self.rpc_endpoint_ref.lock() = None;
        info!(
            master_endpoint = %master_endpoint,
            "Fail over to master {} failed during endpoint setup; will retry with another master.",
            master_endpoint
        );
        false
    }

    fn reset_rpc_endpoint_ref(&self, old_ref: Option<&Arc<dyn RpcEndpointRef>>) {
        let mut guard = self.rpc_endpoint_ref.lock();
        let matches = match (guard.as_ref(), old_ref) {
            (Some(current), Some(old)) => Arc::ptr_eq(current, old),
            (None, None) => true,
            _ => false,
        };
        if matches {
            let prev_addr = guard.as_ref().and_then(|r| r.address());
            *guard = None;
            debug!(
                master_address = ?prev_addr,
                "Reset the connection to master {:?}.",
                prev_addr
            );
        }
    }

    async fn get_or_setup_rpc_endpoint_ref(
        &self,
        current_index: &mut usize,
    ) -> Result<Arc<dyn RpcEndpointRef>> {
        let mut endpoint_ref = self.rpc_endpoint_ref.lock().clone();

        let active_master_endpoints = self.master_endpoint_resolver.get_active_master_endpoints();
        self.max_retries
            .fetch_max(active_master_endpoints.len(), Ordering::AcqRel);

        if self.master_endpoint_resolver.get_updated_and_reset() {
            *current_index = 0;
        }

        if endpoint_ref.is_none() {
            if active_master_endpoints.is_empty() {
                return Err(CelebornError::runtime(
                    "After trying all the available Master Addresses(), an usable link still couldn't be created.",
                ));
            }

            let len = active_master_endpoints.len();
            let start_index = *current_index % len;
            *current_index = start_index;
            let mut index = start_index;

            loop {
                let temp_ref = match self
                    .setup_endpoint_ref(&active_master_endpoints[index])
                    .await
                {
                    Ok(r) => r,
                    Err(err) => {
                        *current_index = (index + 1) % len;
                        return Err(err);
                    }
                };

                // Mirrors Java `rpcEndpointRef.compareAndSet(null, tempEndpointRef)`:
                // succeeds when the shared slot is still None (even if temp_ref is None),
                // advancing the round-robin index; if another task installed a live ref,
                // keep it without overwriting.
                let was_none = {
                    let mut guard = self.rpc_endpoint_ref.lock();
                    if guard.is_none() {
                        *guard = temp_ref;
                        true
                    } else {
                        false
                    }
                };
                if was_none {
                    index = (index + 1) % len;
                }

                endpoint_ref = self.rpc_endpoint_ref.lock().clone();
                if endpoint_ref.is_some() || index == start_index {
                    break;
                }
            }

            *current_index = index;

            match endpoint_ref {
                Some(ref_val) => {
                    info!(
                        master_address = ?ref_val.address(),
                        "connect to master {:?}.",
                        ref_val.address()
                    );
                    return Ok(ref_val);
                }
                None => {
                    return Err(CelebornError::runtime(format!(
                        "After trying all the available Master Addresses({}), an usable link still couldn't be created.",
                        active_master_endpoints.join(",")
                    )));
                }
            }
        }

        endpoint_ref.ok_or_else(|| {
            CelebornError::runtime("Master RpcEndpointRef unexpectedly empty after check")
        })
    }

    async fn setup_endpoint_ref(&self, endpoint: &str) -> Result<Option<Arc<dyn RpcEndpointRef>>> {
        let addr = match RpcAddress::from_host_and_port(endpoint) {
            Ok(a) => a,
            Err(err) => {
                info!(endpoint = %endpoint, error = %err, "Connect to {} failed.", endpoint);
                return Ok(None);
            }
        };

        let endpoint_name = self.master_endpoint_resolver.master_endpoint_name();
        match self.rpc_env.setup_endpoint_ref(addr, endpoint_name).await {
            Ok(endpoint_ref) => Ok(Some(endpoint_ref)),
            Err(err) => {
                if let Some(info) = find_master_not_leader(&err) {
                    let leader_addr = self.suggested_leader_address(info);
                    if leader_addr != LEADER_NOT_PRESENTED {
                        return Err(err);
                    }
                }
                info!(endpoint = %endpoint, error = %err, "Connect to {} failed.", endpoint);
                Ok(None)
            }
        }
    }
}

// ============================================================================
// Error Inspection & Backoff Helpers
// ============================================================================

/// Searches `err` and its entire [`StdError::source`] causal chain for a
/// [`CelebornError::MasterNotLeader`] payload.
///
/// Mirrors `MasterClient.findMasterNotLeaderException`.
pub fn find_master_not_leader<'a>(err: &'a CelebornError) -> Option<&'a MasterNotLeaderInfo> {
    if let Some(info) = err.as_master_not_leader() {
        return Some(info);
    }
    let mut current: Option<&'a (dyn StdError + 'static)> = err.source();
    while let Some(cause) = current {
        if let Some(ce) = cause.downcast_ref::<CelebornError>() {
            if let Some(info) = ce.as_master_not_leader() {
                return Some(info);
            }
        }
        current = cause.source();
    }
    None
}

/// Returns `true` if `err` (or a cause in its causal chain) represents a retryable RPC failure:
/// `IOException` / `CelebornIOException`, `RpcTimeoutException`, or `OutboxStoppedException`.
///
/// Mirrors `MasterClient.isRetryableRpcFailure`.
pub fn is_retryable_rpc_failure(err: &CelebornError) -> bool {
    if matches!(
        err,
        CelebornError::Io(_)
            | CelebornError::CelebornIo { .. }
            | CelebornError::RpcTimeout { .. }
            | CelebornError::OutboxStopped
    ) {
        return true;
    }

    let mut current: Option<&(dyn StdError + 'static)> = err.source();
    while let Some(cause) = current {
        if cause.downcast_ref::<io::Error>().is_some() {
            return true;
        }
        if let Some(ce) = cause.downcast_ref::<CelebornError>() {
            if matches!(
                ce,
                CelebornError::Io(_)
                    | CelebornError::CelebornIo { .. }
                    | CelebornError::RpcTimeout { .. }
                    | CelebornError::OutboxStopped
            ) {
                return true;
            }
        }
        current = cause.source();
    }
    false
}

/// Computes the retry backoff duration in milliseconds: `min(num_tries * step_ms, limit_ms)`.
#[inline]
pub fn compute_backoff_ms(num_tries: usize, step_ms: u64, limit_ms: u64) -> u64 {
    (num_tries as u64).saturating_mul(step_ms).min(limit_ms)
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::io;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use celeborn_common::conf::CelebornConf;
    use celeborn_common::error::{
        CelebornError, MasterNotLeaderInfo, Result, RpcTimeout, LEADER_NOT_PRESENTED,
    };
    use celeborn_metrics::sources::RpcSource;
    use celeborn_proto::control_messages::{
        ControlMessage, OneWayMessageResponse, RegisterWorker, RegisterWorkerResponse,
        ReportWorkerUnavailable, WorkerLost, ZERO_UUID,
    };
    use celeborn_proto::domain::{
        ApplicationMeta, RpcNameConstants, TransportModuleConstants, WorkerInfo,
    };
    use celeborn_proto::pb::{MessageType, PbApplicationMeta, PbApplicationMetaRequest};
    use parking_lot::Mutex;

    use super::*;
    use crate::java_serde::RpcWireMessage;
    use crate::netty_rpc_env::NettyRpcEnv;
    use crate::rpc_core::{
        BoxFuture, RpcAddress, RpcCallContext, RpcEndpoint, RpcEndpointAddress, RpcEndpointRef,
        RpcEnv, RpcEnvConfig,
    };

    // ------------------------------------------------------------------------
    // Mock RpcEnv & RpcEndpointRef for deterministic HA failover unit tests
    // ------------------------------------------------------------------------

    type SetupHandler = Box<
        dyn Fn(&RpcAddress, &str, usize) -> Result<Arc<dyn RpcEndpointRef>> + Send + Sync + 'static,
    >;
    type AskHandler = Box<
        dyn Fn(&RpcAddress, &RpcWireMessage, usize) -> Result<RpcWireMessage>
            + Send
            + Sync
            + 'static,
    >;

    struct MockEndpointRef {
        addr: RpcAddress,
        name: String,
        ask_count: AtomicUsize,
        on_ask: Arc<AskHandler>,
        default_timeout: RpcTimeout,
    }

    impl fmt::Debug for MockEndpointRef {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("MockEndpointRef")
                .field("addr", &self.addr)
                .field("name", &self.name)
                .finish()
        }
    }

    impl RpcEndpointRef for MockEndpointRef {
        fn address(&self) -> Option<RpcAddress> {
            Some(self.addr.clone())
        }

        fn name(&self) -> &str {
            &self.name
        }

        fn default_ask_timeout(&self) -> RpcTimeout {
            self.default_timeout.clone()
        }

        fn default_retry_wait_ms(&self) -> u64 {
            10
        }

        fn send(&self, _message: RpcWireMessage) -> Result<()> {
            Ok(())
        }

        fn ask_with_timeout(
            &self,
            message: RpcWireMessage,
            _timeout: RpcTimeout,
        ) -> BoxFuture<'_, Result<RpcWireMessage>> {
            let attempt = self.ask_count.fetch_add(1, Ordering::SeqCst);
            let res = (self.on_ask)(&self.addr, &message, attempt);
            Box::pin(async move { res })
        }
    }

    struct MockRpcEnv {
        setup_calls: Mutex<Vec<(RpcAddress, String)>>,
        setup_count: AtomicUsize,
        on_setup: SetupHandler,
        rpc_source: Arc<RpcSource>,
    }

    impl MockRpcEnv {
        fn new(on_setup: SetupHandler) -> Arc<Self> {
            Arc::new(Self {
                setup_calls: Mutex::new(Vec::new()),
                setup_count: AtomicUsize::new(0),
                on_setup,
                rpc_source: Arc::new(RpcSource::new(&CelebornConf::new(), "test")),
            })
        }

        fn setup_calls(&self) -> Vec<(RpcAddress, String)> {
            self.setup_calls.lock().clone()
        }
    }

    impl RpcEnv for MockRpcEnv {
        fn address(&self) -> Option<RpcAddress> {
            None
        }

        fn default_lookup_timeout(&self) -> RpcTimeout {
            RpcTimeout::from_secs(5, "celeborn.rpc.lookupTimeout")
        }

        fn default_retry_wait_ms(&self) -> u64 {
            10
        }

        fn endpoint_ref(&self, _name: &str) -> Option<Arc<dyn RpcEndpointRef>> {
            None
        }

        fn setup_endpoint(
            &self,
            _name: &str,
            _endpoint: Arc<dyn RpcEndpoint>,
        ) -> Result<Arc<dyn RpcEndpointRef>> {
            Err(CelebornError::runtime("unsupported in MockRpcEnv"))
        }

        fn async_setup_endpoint_ref_by_addr(
            &self,
            addr: RpcEndpointAddress,
        ) -> BoxFuture<'_, Result<Arc<dyn RpcEndpointRef>>> {
            let rpc_addr = addr
                .rpc_address
                .unwrap_or_else(|| RpcAddress::new("127.0.0.1", 0));
            let name = addr.name;
            self.setup_calls
                .lock()
                .push((rpc_addr.clone(), name.clone()));
            let idx = self.setup_count.fetch_add(1, Ordering::SeqCst);
            let res = (self.on_setup)(&rpc_addr, &name, idx);
            Box::pin(async move { res })
        }

        fn stop(&self, _endpoint: &dyn RpcEndpointRef) {}

        fn shutdown(&self) {}

        fn await_termination(&self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }

        fn rpc_source(&self) -> Arc<RpcSource> {
            Arc::clone(&self.rpc_source)
        }
    }

    fn make_mock_ref(addr: RpcAddress, name: &str, on_ask: AskHandler) -> Arc<dyn RpcEndpointRef> {
        Arc::new(MockEndpointRef {
            addr,
            name: name.to_string(),
            ask_count: AtomicUsize::new(0),
            on_ask: Arc::new(on_ask),
            default_timeout: RpcTimeout::from_secs(5, "celeborn.rpc.askTimeout"),
        })
    }

    fn test_conf(endpoints: &str, max_retries: i32) -> CelebornConf {
        let conf = CelebornConf::new();
        conf.set("celeborn.master.endpoints", endpoints).unwrap();
        conf.set("celeborn.masterClient.maxRetries", max_retries.to_string())
            .unwrap();
        conf.set("celeborn.masterClient.rpcAskTimeout", "5s")
            .unwrap();
        conf
    }

    fn sample_register_worker() -> ControlMessage {
        ControlMessage::RegisterWorker(Box::new(RegisterWorker {
            host: "127.0.0.1".to_string(),
            rpc_port: 1001,
            push_port: 1002,
            fetch_port: 1003,
            replicate_port: 1004,
            internal_port: 1005,
            network_location: "/default-rack".to_string(),
            disks: HashMap::new(),
            user_resource_consumption: HashMap::new(),
            request_id: ZERO_UUID.to_string(),
        }))
    }

    fn ok_register_response() -> RpcWireMessage {
        let resp = ControlMessage::RegisterWorkerResponse(RegisterWorkerResponse {
            success: true,
            message: "registered".to_string(),
        });
        RpcWireMessage::TransportMessage(resp.to_transport_message().unwrap())
    }

    // ------------------------------------------------------------------------
    // 1. Request ID & Backoff Tests
    // ------------------------------------------------------------------------

    #[test]
    fn request_id_monotonic_and_roundtrip() {
        let c1 = MasterClient::next_call_id();
        let c2 = MasterClient::next_call_id();
        let c3 = MasterClient::next_call_id();
        assert!(c1 >= 0);
        assert!(c2 > c1);
        assert!(c3 > c2);

        let encoded = MasterClient::encode_request_id("550e8400-e29b-41d4-a716-446655440000", 42);
        assert_eq!(encoded, "550e8400-e29b-41d4-a716-446655440000#42");
        assert_eq!(
            MasterClient::decode_request_id(&encoded),
            Some(("550e8400-e29b-41d4-a716-446655440000".to_string(), 42))
        );
        assert_eq!(MasterClient::decode_request_id("no-splitter"), None);
        assert_eq!(MasterClient::decode_request_id("uuid#not-a-number"), None);

        let r1 = MasterClient::gen_request_id();
        let r2 = MasterClient::gen_request_id();
        let (u1, id1) = MasterClient::decode_request_id(&r1).expect("valid request id");
        let (u2, id2) = MasterClient::decode_request_id(&r2).expect("valid request id");
        assert_eq!(u1.len(), 36);
        assert_eq!(u2.len(), 36);
        assert_eq!(&u1[14..15], "4");
        assert!(matches!(&u1[19..20], "8" | "9" | "a" | "b"));
        assert_ne!(u1, u2);
        assert!(id2 > id1);
    }

    #[test]
    fn backoff_formula_caps_at_limit() {
        assert_eq!(
            compute_backoff_ms(1, DEFAULT_RETRY_SLEEP_STEP_MS, DEFAULT_RETRY_SLEEP_LIMIT_MS),
            100
        );
        assert_eq!(
            compute_backoff_ms(5, DEFAULT_RETRY_SLEEP_STEP_MS, DEFAULT_RETRY_SLEEP_LIMIT_MS),
            500
        );
        assert_eq!(
            compute_backoff_ms(
                20,
                DEFAULT_RETRY_SLEEP_STEP_MS,
                DEFAULT_RETRY_SLEEP_LIMIT_MS
            ),
            2000
        );
        assert_eq!(
            compute_backoff_ms(
                50,
                DEFAULT_RETRY_SLEEP_STEP_MS,
                DEFAULT_RETRY_SLEEP_LIMIT_MS
            ),
            2000
        );
    }

    // ------------------------------------------------------------------------
    // 2. MasterEndpointResolver & StaticMasterEndpointResolver Tests
    // ------------------------------------------------------------------------

    #[test]
    fn static_resolver_external_and_internal_endpoints() {
        let conf = CelebornConf::new();
        conf.set(
            "celeborn.master.endpoints",
            "<localhost>:9097,master2,master3:19097,[::1],[::1]:29097",
        )
        .unwrap();
        conf.set(
            "celeborn.master.internal.endpoints",
            "<localhost>:8097,master2,master3:18097",
        )
        .unwrap();
        let local = Utils::local_host_name(&conf);

        // External (client)
        let client_resolver = StaticMasterEndpointResolver::new(conf.clone(), false).unwrap();
        assert_eq!(
            client_resolver.master_endpoint_name(),
            RpcNameConstants::MASTER_EP
        );
        assert_eq!(
            client_resolver.get_active_master_endpoints(),
            vec![
                format!("{local}:9097"),
                "master2:9097".to_string(),
                "master3:19097".to_string(),
                "[::1]:9097".to_string(),
                "[::1]:29097".to_string(),
            ]
        );
        assert!(!client_resolver.get_updated_and_reset());

        // Worker with internal port disabled -> still uses MasterEndpoint & external endpoints
        let worker_ext = StaticMasterEndpointResolver::new(conf.clone(), true).unwrap();
        assert_eq!(
            worker_ext.master_endpoint_name(),
            RpcNameConstants::MASTER_EP
        );
        assert_eq!(worker_ext.get_active_master_endpoints().len(), 5);

        // Worker with internal port enabled -> uses MasterInternalEndpoint & internal endpoints
        conf.set("celeborn.internal.port.enabled", "true").unwrap();
        let worker_int = StaticMasterEndpointResolver::new(conf.clone(), true).unwrap();
        assert_eq!(
            worker_int.master_endpoint_name(),
            RpcNameConstants::MASTER_INTERNAL_EP
        );
        assert_eq!(
            worker_int.get_active_master_endpoints(),
            vec![
                format!("{local}:8097"),
                "master2:8097".to_string(),
                "master3:18097".to_string(),
            ]
        );

        // Client with internal port enabled still uses external MasterEndpoint
        let client_still_ext = StaticMasterEndpointResolver::new(conf.clone(), false).unwrap();
        assert_eq!(
            client_still_ext.master_endpoint_name(),
            RpcNameConstants::MASTER_EP
        );

        // Factory instantiation
        let inst = instantiate_master_endpoint_resolver(&conf, true).unwrap();
        assert_eq!(
            inst.master_endpoint_name(),
            RpcNameConstants::MASTER_INTERNAL_EP
        );

        conf.set(
            "celeborn.master.endpoints.resolver",
            "com.example.NonExistentResolver",
        )
        .unwrap();
        assert!(instantiate_master_endpoint_resolver(&conf, true).is_err());
    }

    // ------------------------------------------------------------------------
    // 3. Round-Robin & All-Unreachable Tests
    // ------------------------------------------------------------------------

    #[tokio::test]
    async fn round_robin_skips_unreachable_masters_and_raises_max_retries() {
        let conf = test_conf("10.0.0.1:9097,10.0.0.2:9097,10.0.0.3:9097", 1);
        let env = MockRpcEnv::new(Box::new(|addr, name, _idx| {
            if addr.host == "10.0.0.3" {
                Ok(make_mock_ref(
                    addr.clone(),
                    name,
                    Box::new(|_addr, _msg, _attempt| Ok(ok_register_response())),
                ))
            } else {
                Err(CelebornError::Io(io::Error::new(
                    io::ErrorKind::ConnectionRefused,
                    "refused",
                )))
            }
        }));

        let client = MasterClient::new(env.clone(), conf, true)
            .unwrap()
            .with_retry_backoff(1, 5);
        assert_eq!(client.max_retries(), 1);

        let reply = client.ask_sync(sample_register_worker()).await.unwrap();
        assert!(matches!(
            reply,
            ControlMessage::RegisterWorkerResponse(RegisterWorkerResponse { success: true, .. })
        ));
        // max_retries raised to active_master_endpoints.len() == 3
        assert_eq!(client.max_retries(), 3);
        assert_eq!(
            client.current_endpoint_address(),
            Some(RpcAddress::new("10.0.0.3", 9097))
        );

        let calls = env.setup_calls();
        assert_eq!(calls.len(), 3);
        assert_eq!(calls[0].0, RpcAddress::new("10.0.0.1", 9097));
        assert_eq!(calls[1].0, RpcAddress::new("10.0.0.2", 9097));
        assert_eq!(calls[2].0, RpcAddress::new("10.0.0.3", 9097));
    }

    #[tokio::test]
    async fn all_masters_unreachable_fails_without_burning_retries() {
        let conf = test_conf("10.0.0.1:9097,10.0.0.2:9097", 5);
        let env = MockRpcEnv::new(Box::new(|_addr, _name, _idx| {
            Err(CelebornError::Io(io::Error::new(
                io::ErrorKind::ConnectionRefused,
                "refused",
            )))
        }));

        let client = MasterClient::new(env.clone(), conf, false)
            .unwrap()
            .with_retry_backoff(1, 5);
        let err = client.ask_sync(sample_register_worker()).await.unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains(
                "After trying all the available Master Addresses(10.0.0.1:9097,10.0.0.2:9097)"
            ),
            "unexpected error: {msg}"
        );
        // Should only try each endpoint once (2 setup calls total)
        assert_eq!(env.setup_calls().len(), 2);
    }

    // ------------------------------------------------------------------------
    // 4. MasterNotLeader Failover (Direct, Wrapped, Worker Internal, Chained, Cycle, No Leader)
    // ------------------------------------------------------------------------

    #[tokio::test]
    async fn master_not_leader_redirect_preserves_request_id_and_uses_internal_for_worker() {
        let conf = test_conf("10.0.0.1:9097,10.0.0.2:9097", 5);
        conf.set("celeborn.internal.port.enabled", "true").unwrap();
        conf.set(
            "celeborn.master.internal.endpoints",
            "10.0.0.1:8097,10.0.0.2:8097",
        )
        .unwrap();

        let observed_request_ids: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let req_ids_clone = Arc::clone(&observed_request_ids);

        let env = MockRpcEnv::new(Box::new(move |addr, name, _idx| {
            assert_eq!(name, RpcNameConstants::MASTER_INTERNAL_EP);
            let req_ids = Arc::clone(&req_ids_clone);
            Ok(make_mock_ref(
                addr.clone(),
                name,
                Box::new(move |target_addr, msg, _attempt| {
                    if let RpcWireMessage::TransportMessage(tm) = msg {
                        let cm = ControlMessage::from_transport_message(tm).unwrap();
                        if let Some(rid) = cm.request_id() {
                            req_ids.lock().push(rid.to_string());
                        }
                    }
                    if target_addr.host == "10.0.0.1" {
                        // Wrap MasterNotLeader inside CelebornError::Runtime to also verify
                        // causal-chain inspection.
                        let info = MasterNotLeaderInfo::with_internal_peer(
                            "10.0.0.1:9097",
                            ("10.0.0.2:9097".to_string(), "10.0.0.2:9097".to_string()),
                            ("10.0.0.2:8097".to_string(), "10.0.0.2:8097".to_string()),
                            false,
                            None,
                        );
                        let mnl = CelebornError::master_not_leader_info(info, None);
                        Err(CelebornError::runtime_with_source("wrapped redirect", mnl))
                    } else {
                        assert_eq!(target_addr, &RpcAddress::new("10.0.0.2", 8097));
                        Ok(ok_register_response())
                    }
                }),
            ))
        }));

        let client = MasterClient::new(env.clone(), conf, true)
            .unwrap()
            .with_retry_backoff(1, 5);

        let reply = client.ask_sync(sample_register_worker()).await.unwrap();
        assert!(matches!(
            reply,
            ControlMessage::RegisterWorkerResponse(RegisterWorkerResponse { success: true, .. })
        ));
        assert_eq!(
            client.current_endpoint_address(),
            Some(RpcAddress::new("10.0.0.2", 8097))
        );

        let ids = observed_request_ids.lock().clone();
        assert_eq!(ids.len(), 2);
        // Same request_id reused across failover retry for Ratis idempotency!
        assert_eq!(ids[0], ids[1]);
        assert!(MasterClient::decode_request_id(&ids[0]).is_some());
        assert_ne!(ids[0], ZERO_UUID);
    }

    #[tokio::test]
    async fn client_mode_uses_external_suggested_leader_and_cas_reset_preserves_newer_ref() {
        let conf = test_conf("10.0.0.1:9097,10.0.0.2:9097", 5);
        let env = MockRpcEnv::new(Box::new(|addr, name, _idx| {
            assert_eq!(name, RpcNameConstants::MASTER_EP);
            Ok(make_mock_ref(
                addr.clone(),
                name,
                Box::new(|target_addr, _msg, _attempt| {
                    if target_addr.host == "10.0.0.1" {
                        let info = MasterNotLeaderInfo::with_internal_peer(
                            "10.0.0.1:9097",
                            ("10.0.0.2:9097".to_string(), "10.0.0.2:9097".to_string()),
                            ("10.0.0.2:8097".to_string(), "10.0.0.2:8097".to_string()),
                            false,
                            None,
                        );
                        Err(CelebornError::master_not_leader_info(info, None))
                    } else {
                        assert_eq!(target_addr, &RpcAddress::new("10.0.0.2", 9097));
                        Ok(ok_register_response())
                    }
                }),
            ))
        }));

        let client = MasterClient::new(env, conf, false)
            .unwrap()
            .with_retry_backoff(1, 5);
        let reply = client.ask_sync(sample_register_worker()).await.unwrap();
        assert!(matches!(reply, ControlMessage::RegisterWorkerResponse(_)));
        assert_eq!(
            client.current_endpoint_address(),
            Some(RpcAddress::new("10.0.0.2", 9097))
        );

        // Stale reset_rpc_endpoint_ref with a different Arc must NOT clear the active ref
        let stale_ref = make_mock_ref(
            RpcAddress::new("10.0.0.1", 9097),
            RpcNameConstants::MASTER_EP,
            Box::new(|_, _, _| Ok(ok_register_response())),
        );
        client.inner.reset_rpc_endpoint_ref(Some(&stale_ref));
        assert_eq!(
            client.current_endpoint_address(),
            Some(RpcAddress::new("10.0.0.2", 9097))
        );

        // Reset with the actual installed Arc clears it
        let current = client.inner.rpc_endpoint_ref.lock().clone();
        client.inner.reset_rpc_endpoint_ref(current.as_ref());
        assert_eq!(client.current_endpoint_address(), None);
    }

    #[tokio::test]
    async fn chained_redirects_and_cycle_detection_during_setup() {
        // Case A: Chained redirect during setup (m1 -> m2 -> m3)
        let conf = test_conf("10.0.0.1:9097,10.0.0.2:9097,10.0.0.3:9097", 5);
        let env = MockRpcEnv::new(Box::new(|addr, name, _idx| match addr.host.as_str() {
            "10.0.0.1" => Err(CelebornError::master_not_leader(
                "10.0.0.1:9097",
                "10.0.0.2:9097",
            )),
            "10.0.0.2" => Err(CelebornError::master_not_leader(
                "10.0.0.2:9097",
                "10.0.0.3:9097",
            )),
            "10.0.0.3" => Ok(make_mock_ref(
                addr.clone(),
                name,
                Box::new(|_addr, _msg, _attempt| Ok(ok_register_response())),
            )),
            other => panic!("unexpected host {other}"),
        }));

        let client = MasterClient::new(env.clone(), conf, false)
            .unwrap()
            .with_retry_backoff(1, 5);
        let reply = client.ask_sync(sample_register_worker()).await.unwrap();
        assert!(matches!(reply, ControlMessage::RegisterWorkerResponse(_)));
        assert_eq!(
            client.current_endpoint_address(),
            Some(RpcAddress::new("10.0.0.3", 9097))
        );

        // Case B: Redirect cycle during set_rpc_endpoint_ref (m1 -> m2 -> m1),
        // then falls back to round-robin and reaches m3!
        let conf2 = test_conf("10.0.0.1:9097,10.0.0.2:9097,10.0.0.3:9097", 6);
        let env2 = MockRpcEnv::new(Box::new(|addr, name, _idx| match addr.host.as_str() {
            "10.0.0.1" => Err(CelebornError::master_not_leader(
                "10.0.0.1:9097",
                "10.0.0.2:9097",
            )),
            "10.0.0.2" => Err(CelebornError::master_not_leader(
                "10.0.0.2:9097",
                "10.0.0.1:9097",
            )),
            "10.0.0.3" => Ok(make_mock_ref(
                addr.clone(),
                name,
                Box::new(|_addr, _msg, _attempt| Ok(ok_register_response())),
            )),
            other => panic!("unexpected host {other}"),
        }));

        let client2 = MasterClient::new(env2.clone(), conf2, false)
            .unwrap()
            .with_retry_backoff(1, 5);
        let reply2 = client2.ask_sync(sample_register_worker()).await.unwrap();
        assert!(matches!(reply2, ControlMessage::RegisterWorkerResponse(_)));
        assert_eq!(
            client2.current_endpoint_address(),
            Some(RpcAddress::new("10.0.0.3", 9097))
        );
    }

    #[tokio::test]
    async fn leader_not_presented_retries_until_leader_elected() {
        let conf = test_conf("10.0.0.1:9097,10.0.0.2:9097", 5);
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_clone = Arc::clone(&attempts);

        let env = MockRpcEnv::new(Box::new(move |addr, name, _idx| {
            let attempts = Arc::clone(&attempts_clone);
            Ok(make_mock_ref(
                addr.clone(),
                name,
                Box::new(move |_addr, _msg, _a| {
                    let n = attempts.fetch_add(1, Ordering::SeqCst);
                    if n < 2 {
                        Err(CelebornError::master_not_leader(
                            "10.0.0.1:9097",
                            LEADER_NOT_PRESENTED,
                        ))
                    } else {
                        Ok(ok_register_response())
                    }
                }),
            ))
        }));

        let client = MasterClient::new(env, conf, true)
            .unwrap()
            .with_retry_backoff(1, 5);
        let reply = client.ask_sync(sample_register_worker()).await.unwrap();
        assert!(matches!(reply, ControlMessage::RegisterWorkerResponse(_)));
        assert_eq!(attempts.load(Ordering::SeqCst), 3);
    }

    // ------------------------------------------------------------------------
    // 5. Retryable vs Non-Retryable Failures & Dynamic Resolver Reset
    // ------------------------------------------------------------------------

    #[tokio::test]
    async fn retries_on_timeout_io_and_outbox_stopped_but_not_on_non_retryable() {
        let conf = test_conf("10.0.0.1:9097,10.0.0.2:9097", 5);
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_clone = Arc::clone(&attempts);

        let env = MockRpcEnv::new(Box::new(move |addr, name, _idx| {
            let attempts = Arc::clone(&attempts_clone);
            Ok(make_mock_ref(
                addr.clone(),
                name,
                Box::new(
                    move |_addr, _msg, _a| match attempts.fetch_add(1, Ordering::SeqCst) {
                        0 => Err(CelebornError::rpc_timeout("timed out")),
                        1 => Err(CelebornError::OutboxStopped),
                        2 => Err(CelebornError::runtime_with_source(
                            "wrapped io",
                            io::Error::new(io::ErrorKind::BrokenPipe, "broken pipe"),
                        )),
                        _ => Ok(ok_register_response()),
                    },
                ),
            ))
        }));

        let client = MasterClient::new(env, conf.clone(), false)
            .unwrap()
            .with_retry_backoff(1, 5);
        let reply = client.ask_sync(sample_register_worker()).await.unwrap();
        assert!(matches!(reply, ControlMessage::RegisterWorkerResponse(_)));
        assert_eq!(attempts.load(Ordering::SeqCst), 4);

        // Non-retryable error fails immediately after 1 attempt
        let nr_attempts = Arc::new(AtomicUsize::new(0));
        let nr_clone = Arc::clone(&nr_attempts);
        let env2 = MockRpcEnv::new(Box::new(move |addr, name, _idx| {
            let nr = Arc::clone(&nr_clone);
            Ok(make_mock_ref(
                addr.clone(),
                name,
                Box::new(move |_addr, _msg, _a| {
                    nr.fetch_add(1, Ordering::SeqCst);
                    Err(CelebornError::celeborn("permanent business logic error"))
                }),
            ))
        }));
        let client2 = MasterClient::new(env2, conf, false)
            .unwrap()
            .with_retry_backoff(1, 5);
        let err = client2
            .ask_sync(sample_register_worker())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("permanent business logic error"));
        assert_eq!(nr_attempts.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn exhausts_max_retries_with_exact_attempt_count() {
        let conf = test_conf("10.0.0.1:9097", 3);
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_clone = Arc::clone(&attempts);

        let env = MockRpcEnv::new(Box::new(move |addr, name, _idx| {
            let attempts = Arc::clone(&attempts_clone);
            Ok(make_mock_ref(
                addr.clone(),
                name,
                Box::new(move |_addr, _msg, _a| {
                    attempts.fetch_add(1, Ordering::SeqCst);
                    Err(CelebornError::OutboxStopped)
                }),
            ))
        }));

        let client = MasterClient::new(env, conf, false)
            .unwrap()
            .with_retry_backoff(1, 5);
        let err = client.ask_sync(sample_register_worker()).await.unwrap_err();
        assert!(matches!(err, CelebornError::OutboxStopped));
        // 1 initial attempt + 3 retries = 4 total attempts
        assert_eq!(attempts.load(Ordering::SeqCst), 4);
    }

    #[derive(Debug)]
    struct DynamicTestResolver {
        endpoints: RwLock<Vec<String>>,
        updated: AtomicBool,
    }

    impl DynamicTestResolver {
        fn new(initial: Vec<&str>) -> Self {
            Self {
                endpoints: RwLock::new(initial.into_iter().map(str::to_string).collect()),
                updated: AtomicBool::new(false),
            }
        }
    }

    impl MasterEndpointResolver for DynamicTestResolver {
        fn master_endpoint_name(&self) -> &str {
            RpcNameConstants::MASTER_EP
        }

        fn get_updated_and_reset(&self) -> bool {
            self.updated
                .compare_exchange(true, false, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
        }

        fn get_active_master_endpoints(&self) -> Vec<String> {
            self.endpoints.read().clone()
        }

        fn resolve(&self, endpoints: &[String]) -> Result<()> {
            *self.endpoints.write() = endpoints.to_vec();
            Ok(())
        }

        fn update(&self, endpoints: &[String]) -> Result<()> {
            *self.endpoints.write() = endpoints.to_vec();
            self.updated.store(true, Ordering::Release);
            Ok(())
        }
    }

    #[tokio::test]
    async fn dynamic_resolver_update_resets_round_robin_index() {
        let conf = test_conf("10.0.0.1:9097", 4);
        let resolver = Arc::new(DynamicTestResolver::new(vec![
            "10.0.0.1:9097",
            "10.0.0.2:9097",
        ]));
        let resolver_in_ask = Arc::clone(&resolver);

        let env = MockRpcEnv::new(Box::new(move |addr, name, _idx| {
            let resolver_ref = Arc::clone(&resolver_in_ask);
            Ok(make_mock_ref(
                addr.clone(),
                name,
                Box::new(move |target_addr, _msg, _a| {
                    if target_addr.host == "10.0.0.1" {
                        // Simulate dynamic resolver refresh before retry
                        resolver_ref.update(&["10.0.0.9:9097".to_string()]).unwrap();
                        Err(CelebornError::rpc_timeout("old master timed out"))
                    } else {
                        assert_eq!(target_addr.host, "10.0.0.9");
                        Ok(ok_register_response())
                    }
                }),
            ))
        }));

        let client = MasterClient::with_resolver(env, conf, false, resolver)
            .unwrap()
            .with_retry_backoff(1, 5);
        let reply = client.ask_sync(sample_register_worker()).await.unwrap();
        assert!(matches!(reply, ControlMessage::RegisterWorkerResponse(_)));
        assert_eq!(
            client.current_endpoint_address(),
            Some(RpcAddress::new("10.0.0.9", 9097))
        );
    }

    // ------------------------------------------------------------------------
    // 6. One-Way Send & Close Tests
    // ------------------------------------------------------------------------

    #[tokio::test]
    async fn one_way_send_executes_sequentially_with_failover_and_close_rejects() {
        let conf = test_conf("10.0.0.1:9097,10.0.0.2:9097", 5);
        let delivered = Arc::new(Mutex::new(Vec::<String>::new()));
        let delivered_clone = Arc::clone(&delivered);
        let done_notify = Arc::new(Notify::new());
        let done_clone = Arc::clone(&done_notify);

        let env = MockRpcEnv::new(Box::new(move |addr, name, _idx| {
            let delivered = Arc::clone(&delivered_clone);
            let done = Arc::clone(&done_clone);
            Ok(make_mock_ref(
                addr.clone(),
                name,
                Box::new(move |target_addr, msg, _a| {
                    if target_addr.host == "10.0.0.1" {
                        return Err(CelebornError::master_not_leader(
                            "10.0.0.1:9097",
                            "10.0.0.2:9097",
                        ));
                    }
                    if let RpcWireMessage::TransportMessage(tm) = msg {
                        let cm = ControlMessage::from_transport_message(tm).unwrap();
                        if let Some(rid) = cm.request_id() {
                            let mut guard = delivered.lock();
                            guard.push(rid.to_string());
                            if guard.len() == 2 {
                                done.notify_one();
                            }
                        }
                    }
                    Ok(RpcWireMessage::TransportMessage(
                        OneWayMessageResponse.to_transport_message(),
                    ))
                }),
            ))
        }));

        let client = MasterClient::new(env, conf, false)
            .unwrap()
            .with_retry_backoff(1, 5);

        let msg1 = ControlMessage::ReportWorkerUnavailable(Box::new(ReportWorkerUnavailable {
            unavailable: vec![WorkerInfo::new("127.0.0.1", 1, 2, 3, 4)],
            request_id: ZERO_UUID.to_string(),
        }));
        let msg2 = ControlMessage::WorkerLost(Box::new(WorkerLost {
            host: "127.0.0.1".to_string(),
            rpc_port: 1,
            push_port: 2,
            fetch_port: 3,
            replicate_port: 4,
            request_id: ZERO_UUID.to_string(),
        }));

        client.send(msg1).unwrap();
        client.send(msg2).unwrap();

        tokio::time::timeout(Duration::from_secs(5), done_notify.notified())
            .await
            .expect("one-way messages should be delivered");

        let ids = delivered.lock().clone();
        assert_eq!(ids.len(), 2);
        let (_, call_1) = MasterClient::decode_request_id(&ids[0]).unwrap();
        let (_, call_2) = MasterClient::decode_request_id(&ids[1]).unwrap();
        assert!(call_2 > call_1);

        client.close_and_wait().await;
        assert!(client.is_closed());
        let after_close = client.send(sample_register_worker());
        assert!(matches!(
            after_close,
            Err(CelebornError::AlreadyClosed { .. })
        ));
    }

    // ------------------------------------------------------------------------
    // 7. Live NettyRpcEnv End-to-End HA Failover Test (TCP + Java ObjectOutputStream)
    // ------------------------------------------------------------------------

    struct StandbyMasterEndpoint {
        current_peer: String,
        leader_external: String,
        leader_internal: String,
    }

    impl RpcEndpoint for StandbyMasterEndpoint {
        fn receive_and_reply(
            &self,
            _message: RpcWireMessage,
            context: Arc<dyn RpcCallContext>,
        ) -> Result<()> {
            let info = MasterNotLeaderInfo::with_internal_peer(
                &self.current_peer,
                (self.leader_external.clone(), self.leader_external.clone()),
                (self.leader_internal.clone(), self.leader_internal.clone()),
                false,
                None,
            );
            context.send_failure(CelebornError::master_not_leader_info(info, None));
            Ok(())
        }
    }

    struct LeaderMasterEndpoint {
        received_requests: Arc<Mutex<Vec<MessageType>>>,
    }

    impl RpcEndpoint for LeaderMasterEndpoint {
        fn receive_and_reply(
            &self,
            message: RpcWireMessage,
            context: Arc<dyn RpcCallContext>,
        ) -> Result<()> {
            let RpcWireMessage::TransportMessage(tm) = message else {
                context.send_failure(CelebornError::runtime("expected TransportMessage"));
                return Ok(());
            };
            let msg_type = tm.message_type().unwrap_or(MessageType::UnknownMessage);
            self.received_requests.lock().push(msg_type);

            match msg_type {
                MessageType::RegisterWorker => {
                    let resp = ControlMessage::RegisterWorkerResponse(RegisterWorkerResponse {
                        success: true,
                        message: "leader-accepted".to_string(),
                    });
                    context.reply_transport(resp.to_transport_message().unwrap());
                }
                MessageType::ApplicationMetaRequest => {
                    let req = tm.parse_payload::<PbApplicationMetaRequest>().unwrap();
                    let meta = ApplicationMeta::new(req.app_id, "top-secret-key");
                    let resp = ControlMessage::ApplicationMeta(meta);
                    context.reply_transport(resp.to_transport_message().unwrap());
                }
                MessageType::ReportWorkerFailure => {
                    context.reply_transport(OneWayMessageResponse.to_transport_message());
                }
                other => {
                    context.send_failure(CelebornError::runtime(format!(
                        "unexpected message type {other:?}"
                    )));
                }
            }
            Ok(())
        }
    }

    async fn try_create_tcp_env(config: RpcEnvConfig) -> Option<Arc<NettyRpcEnv>> {
        match NettyRpcEnv::create(config).await {
            Ok(env) => Some(env),
            Err(CelebornError::Io(ref io_err))
                if io_err.kind() == io::ErrorKind::PermissionDenied =>
            {
                None
            }
            Err(err) if err.to_string().contains("Operation not permitted") => None,
            Err(err) => panic!("Unexpected NettyRpcEnv::create failure: {err}"),
        }
    }

    #[tokio::test]
    async fn ask_proto_and_ask_one_way_sync_failover_and_validate_reply_type() {
        let conf = test_conf("10.0.0.1:9097,10.0.0.2:9097", 5);
        let env = MockRpcEnv::new(Box::new(move |addr, name, _idx| {
            Ok(make_mock_ref(
                addr.clone(),
                name,
                Box::new(move |target_addr, msg, _a| {
                    if target_addr.host == "10.0.0.1" {
                        return Err(CelebornError::master_not_leader(
                            "10.0.0.1:9097",
                            "10.0.0.2:9097",
                        ));
                    }
                    let RpcWireMessage::TransportMessage(tm) = msg else {
                        return Err(CelebornError::runtime("expected TransportMessage"));
                    };
                    match tm.message_type() {
                        Some(MessageType::ApplicationMetaRequest) => {
                            let req = tm.parse_payload::<PbApplicationMetaRequest>()?;
                            if req.app_id == "wrong-type" {
                                return Ok(RpcWireMessage::TransportMessage(
                                    OneWayMessageResponse.to_transport_message(),
                                ));
                            }
                            let meta = ApplicationMeta::new(req.app_id, "mock-secret");
                            let resp = ControlMessage::ApplicationMeta(meta)
                                .to_transport_message()
                                .map_err(|e| CelebornError::celeborn_io(e.to_string()))?;
                            Ok(RpcWireMessage::TransportMessage(resp))
                        }
                        Some(MessageType::ReportWorkerFailure) => {
                            Ok(RpcWireMessage::TransportMessage(
                                OneWayMessageResponse.to_transport_message(),
                            ))
                        }
                        other => Err(CelebornError::runtime(format!("unexpected {other:?}"))),
                    }
                }),
            ))
        }));

        let master_client = MasterClient::new(env, conf, false)
            .unwrap()
            .with_retry_backoff(1, 5);

        let pb_meta: PbApplicationMeta = master_client
            .ask_proto(
                MessageType::ApplicationMetaRequest,
                &PbApplicationMetaRequest {
                    app_id: "app-42".to_string(),
                },
                MessageType::ApplicationMeta,
            )
            .await
            .unwrap();
        assert_eq!(pb_meta.app_id, "app-42");
        assert_eq!(pb_meta.secret, "mock-secret");
        assert_eq!(
            master_client.current_endpoint_address(),
            Some(RpcAddress::new("10.0.0.2", 9097))
        );

        let mismatch_err = master_client
            .ask_proto::<PbApplicationMetaRequest, PbApplicationMeta>(
                MessageType::ApplicationMetaRequest,
                &PbApplicationMetaRequest {
                    app_id: "wrong-type".to_string(),
                },
                MessageType::ApplicationMeta,
            )
            .await
            .unwrap_err();
        assert!(matches!(mismatch_err, CelebornError::Celeborn { .. }));

        let owm = master_client
            .ask_one_way_sync(ControlMessage::ReportWorkerUnavailable(Box::new(
                ReportWorkerUnavailable {
                    unavailable: vec![WorkerInfo::new("127.0.0.1", 1, 2, 3, 4)],
                    request_id: ZERO_UUID.to_string(),
                },
            )))
            .await
            .unwrap();
        assert_eq!(owm, OneWayMessageResponse);

        master_client.close_and_wait().await;
    }

    #[tokio::test]
    async fn live_netty_rpc_env_ha_master_not_leader_failover_and_ask_proto() {
        let base_conf = CelebornConf::new();

        // Start Leader Master NettyRpcEnv on ephemeral loopback port
        let leader_cfg = RpcEnvConfig::new(
            base_conf.clone(),
            RpcNameConstants::MASTER_INTERNAL_SYS,
            TransportModuleConstants::RPC_SERVICE_MODULE,
            Some("127.0.0.1".to_string()),
            "127.0.0.1",
            0,
            2,
            "master",
            None,
            None,
        )
        .unwrap();
        let Some(leader_env) = try_create_tcp_env(leader_cfg).await else {
            // Sandbox prohibits loopback TCP sockets; skip live TCP assertions cleanly.
            return;
        };
        let leader_addr = leader_env.address().unwrap();
        let leader_requests = Arc::new(Mutex::new(Vec::new()));
        leader_env
            .setup_endpoint(
                RpcNameConstants::MASTER_INTERNAL_EP,
                Arc::new(LeaderMasterEndpoint {
                    received_requests: Arc::clone(&leader_requests),
                }),
            )
            .unwrap();

        // Start Standby Master NettyRpcEnv on ephemeral loopback port
        let standby_cfg = RpcEnvConfig::new(
            base_conf.clone(),
            RpcNameConstants::MASTER_INTERNAL_SYS,
            TransportModuleConstants::RPC_SERVICE_MODULE,
            Some("127.0.0.1".to_string()),
            "127.0.0.1",
            0,
            2,
            "master",
            None,
            None,
        )
        .unwrap();
        let Some(standby_env) = try_create_tcp_env(standby_cfg).await else {
            leader_env.shutdown();
            leader_env.await_termination().await;
            return;
        };
        let standby_addr = standby_env.address().unwrap();
        standby_env
            .setup_endpoint(
                RpcNameConstants::MASTER_INTERNAL_EP,
                Arc::new(StandbyMasterEndpoint {
                    current_peer: standby_addr.host_port(),
                    leader_external: "127.0.0.1:9999".to_string(),
                    leader_internal: leader_addr.host_port(),
                }),
            )
            .unwrap();

        // Start Worker NettyRpcEnv
        let worker_conf = CelebornConf::new();
        worker_conf
            .set("celeborn.internal.port.enabled", "true")
            .unwrap();
        worker_conf
            .set(
                "celeborn.master.internal.endpoints",
                format!("{},{}", standby_addr.host_port(), leader_addr.host_port()),
            )
            .unwrap();
        worker_conf
            .set("celeborn.masterClient.maxRetries", "5")
            .unwrap();
        worker_conf
            .set("celeborn.masterClient.rpcAskTimeout", "5s")
            .unwrap();

        let worker_cfg = RpcEnvConfig::new(
            worker_conf.clone(),
            RpcNameConstants::WORKER_INTERNAL_SYS,
            TransportModuleConstants::RPC_SERVICE_MODULE,
            Some("127.0.0.1".to_string()),
            "127.0.0.1",
            0,
            2,
            "worker",
            None,
            None,
        )
        .unwrap();
        let Some(worker_env) = try_create_tcp_env(worker_cfg).await else {
            standby_env.shutdown();
            leader_env.shutdown();
            standby_env.await_termination().await;
            leader_env.await_termination().await;
            return;
        };

        let master_client = MasterClient::new(worker_env.clone(), worker_conf, true)
            .unwrap()
            .with_retry_backoff(10, 50);

        // 1. RegisterWorker hits Standby first, receives real Java-serialized
        //    MasterNotLeaderException with internalLeaderPeer == leader_addr, fails over to Leader!
        let reg_reply = master_client
            .ask_sync(sample_register_worker())
            .await
            .unwrap();
        match reg_reply {
            ControlMessage::RegisterWorkerResponse(resp) => {
                assert!(resp.success);
                assert_eq!(resp.message, "leader-accepted");
            }
            other => panic!("unexpected response: {other:?}"),
        }
        assert_eq!(master_client.current_endpoint_address(), Some(leader_addr));

        // 2. ask_proto (like WorkerSecretRegistryImpl fetching PbApplicationMeta) reuses cached Leader
        let pb_meta: PbApplicationMeta = master_client
            .ask_proto(
                MessageType::ApplicationMetaRequest,
                &PbApplicationMetaRequest {
                    app_id: "app-42".to_string(),
                },
                MessageType::ApplicationMeta,
            )
            .await
            .unwrap();
        assert_eq!(pb_meta.app_id, "app-42");
        assert_eq!(pb_meta.secret, "top-secret-key");

        // 3. ask_one_way_sync (like Worker.shutdownGracefully ReportWorkerUnavailable)
        let owm = master_client
            .ask_one_way_sync(ControlMessage::ReportWorkerUnavailable(Box::new(
                ReportWorkerUnavailable {
                    unavailable: vec![WorkerInfo::new("127.0.0.1", 1, 2, 3, 4)],
                    request_id: ZERO_UUID.to_string(),
                },
            )))
            .await
            .unwrap();
        assert_eq!(owm, OneWayMessageResponse);

        let seen = leader_requests.lock().clone();
        assert_eq!(
            seen,
            vec![
                MessageType::RegisterWorker,
                MessageType::ApplicationMetaRequest,
                MessageType::ReportWorkerFailure,
            ]
        );

        master_client.close_and_wait().await;
        worker_env.shutdown();
        standby_env.shutdown();
        leader_env.shutdown();
        worker_env.await_termination().await;
        standby_env.await_termination().await;
        leader_env.await_termination().await;
    }
}
