//! `NettyRpcEnv`, `RequestMessage` wire framing, `Dispatcher`, `Inbox`, `Outbox`,
//! `NettyRpcCallContext`, and `RpcEndpointVerifier`.
//!
//! Mirrors Apache Celeborn 0.7.0 `org.apache.celeborn.common.rpc.netty`:
//! - `RequestMessage` (`[senderAddress][receiverAddress][receiverName][content]`)
//! - `NettyRpcCallContext`, `LocalNettyRpcCallContext`, `RemoteNettyRpcCallContext`
//! - `Inbox` and `InboxMessage`
//! - `Dispatcher` (including optional dedicated `EndpointVerifierMessageLoop`)
//! - `Outbox` and `OutboxMessage`
//! - `RpcEndpointVerifier` (`endpoint-verifier`)
//! - `NettyRpcEndpointRef`, `NettyRpcHandler`, `NettyRpcEnv`, and `NettyRpcEnvFactory`

use std::collections::VecDeque;
use std::fmt;
use std::io;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::Instant;

use bytes::{BufMut, Bytes, BytesMut};
use celeborn_common::conf::CelebornConf;
use celeborn_common::error::{CelebornError, Result, RpcTimeout};
use celeborn_common::transport_conf::TransportConf;
use celeborn_common::utils::Utils;
use celeborn_metrics::sources::{RpcMetricsTracker, RpcSource};
use celeborn_metrics::Source;
use celeborn_proto::control_messages::CheckExistence;
use celeborn_proto::domain::RpcNameConstants;
use celeborn_transport::client::{
    rpc_callback, RpcResponseCallback, SaslClientBootstrap, TransportClient,
    TransportClientBootstrap, TransportClientFactory,
};
use celeborn_transport::protocol::RequestMessage as TransportRequestMessage;
use celeborn_transport::server::{
    BaseMessageHandler, SaslServerBootstrap, TransportContext, TransportServer,
    TransportServerBootstrap,
};
use dashmap::DashMap;
use parking_lot::{Mutex, RwLock};
use tokio::sync::{oneshot, Notify};
use tokio::task::JoinHandle;
use tracing::{debug, error, info, trace, warn};

use crate::java_serde::{
    decode_modified_utf8, encode_modified_utf8, JavaSerdeError, JavaSerializer, JavaThrowable,
    RpcWireMessage,
};
use crate::rpc_core::{
    BoxFuture, RpcAddress, RpcCallContext, RpcEndpoint, RpcEndpointAddress, RpcEndpointRef, RpcEnv,
    RpcEnvConfig, RpcEnvFactory,
};

// ============================================================================
// Constants & Helpers
// ============================================================================

/// Safety upper bound for per-endpoint [`Inbox`] capacity when `celeborn.rpc.inbox.capacity`
/// is unset or `0`.
pub const DEFAULT_MAX_INBOX_CAPACITY: usize = 65_536;

/// Bounded per-peer [`Outbox`] message queue capacity.
pub const DEFAULT_MAX_OUTBOX_CAPACITY: usize = 65_536;

/// Upper bound on concurrent [`Dispatcher`] worker tasks.
pub const MAX_DISPATCHER_WORKERS: usize = 256;

/// Registered name of [`RpcEndpointVerifier`], matching `RpcEndpointVerifier.NAME`.
pub const ENDPOINT_VERIFIER_NAME: &str = CheckExistence::ENDPOINT_NAME;

/// Number of messages processed per inbox batch before cooperatively yielding to Tokio.
const INBOX_YIELD_INTERVAL: usize = 16;

tokio::task_local! {
    /// Marks tasks executing inside the dedicated `EndpointVerifierMessageLoop`.
    static IN_VERIFIER_LOOP: bool;
}

static MONOTONIC_EPOCH: OnceLock<Instant> = OnceLock::new();

#[inline]
fn monotonic_nanos() -> i64 {
    let epoch = MONOTONIC_EPOCH.get_or_init(Instant::now);
    Instant::now()
        .saturating_duration_since(*epoch)
        .as_nanos()
        .min(i64::MAX as u128) as i64
}

fn map_serde_err(err: JavaSerdeError) -> CelebornError {
    CelebornError::celeborn_io(format!("RPC serialization error: {err}"))
}

// ============================================================================
// RequestMessage Wire Framing
// ============================================================================

/// Control-plane `NettyRpcEnv` request envelope carried as the body of transport
/// `RpcRequest` and `OneWayMessage` frames.
///
/// Exact JVM wire layout (`NettyRpcEnv.scala` `RequestMessage.serialize`):
/// - `senderAddress`: `[has_addr: u8 (0|1)]` + if `1`: `[host: DataOutputStream.writeUTF][port: i32 BE]`
/// - `receiverAddress`: `[has_addr: u8 (0|1)]` + if `1`: `[host: DataOutputStream.writeUTF][port: i32 BE]`
/// - `receiverName`: `[name: DataOutputStream.writeUTF]`
/// - `content`:
///   - `SerdeVersion::V2`: `[0xFF][message_type: i32 BE][payload_len: i32 BE][payload]`
///   - `SerdeVersion::V1` / Java objects: `[0xACED0005][Java ObjectOutputStream payload]`
#[derive(Clone)]
pub struct RequestMessage {
    /// Sender's listening [`RpcAddress`], or `None` when sent from a client-only `RpcEnv`.
    pub sender_address: Option<RpcAddress>,
    /// Target endpoint address (`rpc_address` may be `None` for client-only endpoints).
    pub receiver: RpcEndpointAddress,
    /// Allow-listed wire message content.
    pub content: RpcWireMessage,
    /// Originating [`TransportClient`] when decoded from a remote connection.
    pub client: Option<TransportClient>,
}

impl fmt::Debug for RequestMessage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RequestMessage")
            .field("sender_address", &self.sender_address)
            .field("receiver", &self.receiver)
            .field("content", &self.content)
            .field("has_client", &self.client.is_some())
            .finish()
    }
}

impl RequestMessage {
    /// Creates a new outbound [`RequestMessage`].
    pub fn new(
        sender_address: Option<RpcAddress>,
        receiver: RpcEndpointAddress,
        content: RpcWireMessage,
    ) -> Self {
        Self {
            sender_address,
            receiver,
            content,
            client: None,
        }
    }

    /// Creates a [`RequestMessage`] associated with an inbound remote [`TransportClient`].
    pub fn with_client(
        sender_address: Option<RpcAddress>,
        receiver: RpcEndpointAddress,
        content: RpcWireMessage,
        client: TransportClient,
    ) -> Self {
        Self {
            sender_address,
            receiver,
            content,
            client: Some(client),
        }
    }

    /// Serializes this [`RequestMessage`] into a [`Bytes`] buffer using `serializer`.
    pub fn serialize(&self, serializer: &JavaSerializer) -> Result<Bytes> {
        let mut buf = BytesMut::with_capacity(128);
        self.serialize_into(serializer, &mut buf)?;
        Ok(buf.freeze())
    }

    /// Appends the wire representation of this [`RequestMessage`] into `dst`.
    pub fn serialize_into(&self, serializer: &JavaSerializer, dst: &mut BytesMut) -> Result<()> {
        write_rpc_address(dst, self.sender_address.as_ref())?;
        write_rpc_address(dst, self.receiver.rpc_address.as_ref())?;
        write_java_utf(dst, &self.receiver.name)?;
        serializer
            .serialize_into(&self.content, dst)
            .map_err(map_serde_err)?;
        Ok(())
    }

    /// Deserializes a [`RequestMessage`] from `bytes`, slicing the remaining content bytes
    /// zero-copy into `serializer.deserialize`.
    pub fn deserialize(bytes: Bytes, serializer: &JavaSerializer) -> Result<Self> {
        if bytes.len() > serializer.limits().max_stream_bytes {
            return Err(CelebornError::celeborn_io(format!(
                "RequestMessage frame size {} exceeds maxStreamBytes {}",
                bytes.len(),
                serializer.limits().max_stream_bytes
            )));
        }
        let mut pos = 0usize;
        let sender_address = read_rpc_address(&bytes, &mut pos)?;
        let receiver_addr = read_rpc_address(&bytes, &mut pos)?;
        let receiver_name = read_java_utf(&bytes, &mut pos)?;
        let content_bytes = bytes.slice(pos..);
        let content = serializer
            .deserialize(content_bytes)
            .map_err(map_serde_err)?;
        Ok(Self {
            sender_address,
            receiver: RpcEndpointAddress::new(receiver_addr, receiver_name),
            content,
            client: None,
        })
    }

    /// Deserializes a [`RequestMessage`] and binds the originating [`TransportClient`].
    pub fn deserialize_with_client(
        bytes: Bytes,
        serializer: &JavaSerializer,
        client: TransportClient,
    ) -> Result<Self> {
        let mut msg = Self::deserialize(bytes, serializer)?;
        msg.client = Some(client);
        Ok(msg)
    }
}

fn write_rpc_address(dst: &mut BytesMut, addr: Option<&RpcAddress>) -> Result<()> {
    match addr {
        None => {
            dst.put_u8(0);
            Ok(())
        }
        Some(a) => {
            dst.put_u8(1);
            write_java_utf(dst, &a.host)?;
            dst.put_i32(a.port);
            Ok(())
        }
    }
}

fn write_java_utf(dst: &mut BytesMut, s: &str) -> Result<()> {
    let encoded = encode_modified_utf8(s);
    let len = u16::try_from(encoded.len()).map_err(|_| {
        CelebornError::celeborn_io(format!(
            "DataOutputStream.writeUTF length {} exceeds 65535 bytes",
            encoded.len()
        ))
    })?;
    dst.put_u16(len);
    dst.put_slice(&encoded);
    Ok(())
}

fn read_u8(bytes: &[u8], pos: &mut usize) -> Result<u8> {
    if *pos >= bytes.len() {
        return Err(CelebornError::celeborn_io(
            "Unexpected EOF reading RequestMessage header",
        ));
    }
    let val = bytes[*pos];
    *pos += 1;
    Ok(val)
}

fn read_u16_be(bytes: &[u8], pos: &mut usize) -> Result<u16> {
    if bytes.len().saturating_sub(*pos) < 2 {
        return Err(CelebornError::celeborn_io(
            "Unexpected EOF reading UTF length in RequestMessage",
        ));
    }
    let val = u16::from_be_bytes([bytes[*pos], bytes[*pos + 1]]);
    *pos += 2;
    Ok(val)
}

fn read_i32_be(bytes: &[u8], pos: &mut usize) -> Result<i32> {
    if bytes.len().saturating_sub(*pos) < 4 {
        return Err(CelebornError::celeborn_io(
            "Unexpected EOF reading port in RequestMessage",
        ));
    }
    let val = i32::from_be_bytes([
        bytes[*pos],
        bytes[*pos + 1],
        bytes[*pos + 2],
        bytes[*pos + 3],
    ]);
    *pos += 4;
    Ok(val)
}

fn read_java_utf(bytes: &[u8], pos: &mut usize) -> Result<String> {
    let len = usize::from(read_u16_be(bytes, pos)?);
    if bytes.len().saturating_sub(*pos) < len {
        return Err(CelebornError::celeborn_io(format!(
            "Unexpected EOF reading UTF string of length {len} in RequestMessage"
        )));
    }
    let slice = &bytes[*pos..*pos + len];
    *pos += len;
    decode_modified_utf8(slice).map_err(map_serde_err)
}

fn read_rpc_address(bytes: &[u8], pos: &mut usize) -> Result<Option<RpcAddress>> {
    let has_addr = read_u8(bytes, pos)? != 0;
    if !has_addr {
        return Ok(None);
    }
    let host = read_java_utf(bytes, pos)?;
    let port = read_i32_be(bytes, pos)?;
    Ok(Some(RpcAddress::new(host, port)))
}

// ============================================================================
// NettyRpcCallContext
// ============================================================================

/// Local in-process [`RpcCallContext`] delivering a reply or failure directly through a oneshot
/// channel without network serialization.
///
/// Mirrors `org.apache.celeborn.common.rpc.netty.LocalNettyRpcCallContext`.
pub struct LocalNettyRpcCallContext {
    sender_address: Option<RpcAddress>,
    reply_tx: Mutex<Option<oneshot::Sender<Result<RpcWireMessage>>>>,
}

impl fmt::Debug for LocalNettyRpcCallContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalNettyRpcCallContext")
            .field("sender_address", &self.sender_address)
            .field("replied", &self.reply_tx.lock().is_none())
            .finish()
    }
}

impl LocalNettyRpcCallContext {
    /// Creates a [`LocalNettyRpcCallContext`] paired with its oneshot receiver.
    pub fn pair(
        sender_address: Option<RpcAddress>,
    ) -> (Arc<Self>, oneshot::Receiver<Result<RpcWireMessage>>) {
        let (tx, rx) = oneshot::channel();
        (
            Arc::new(Self {
                sender_address,
                reply_tx: Mutex::new(Some(tx)),
            }),
            rx,
        )
    }

    /// Creates a [`LocalNettyRpcCallContext`] from an existing oneshot sender.
    pub fn new(
        sender_address: Option<RpcAddress>,
        reply_tx: oneshot::Sender<Result<RpcWireMessage>>,
    ) -> Self {
        Self {
            sender_address,
            reply_tx: Mutex::new(Some(reply_tx)),
        }
    }

    /// Returns `true` if a reply or failure has already been delivered.
    pub fn is_replied(&self) -> bool {
        self.reply_tx.lock().is_none()
    }
}

impl RpcCallContext for LocalNettyRpcCallContext {
    fn reply(&self, response: RpcWireMessage) {
        if let Some(tx) = self.reply_tx.lock().take() {
            let _ = tx.send(Ok(response));
        } else {
            warn!("Ignored duplicate reply on LocalNettyRpcCallContext");
        }
    }

    fn send_failure(&self, error: CelebornError) {
        if let Some(tx) = self.reply_tx.lock().take() {
            let _ = tx.send(Err(error));
        } else {
            warn!(
                error = %error,
                "Ignored duplicate failure on LocalNettyRpcCallContext"
            );
        }
    }

    fn sender_address(&self) -> Option<RpcAddress> {
        self.sender_address.clone()
    }

    fn client_id(&self) -> Option<String> {
        None
    }
}

/// Remote [`RpcCallContext`] that serializes replies (and `RpcFailure(Throwable)` error frames)
/// using [`JavaSerializer`] and delivers them over [`RpcResponseCallback`], while preserving the
/// underlying [`TransportClient`] so endpoints can perform SASL cross-application authorization
/// checks via [`RpcCallContext::client_id`] and [`RpcCallContext::check_auth`].
///
/// Mirrors `org.apache.celeborn.common.rpc.netty.RemoteNettyRpcCallContext`.
pub struct RemoteNettyRpcCallContext {
    serializer: JavaSerializer,
    callback: Arc<dyn RpcResponseCallback>,
    sender_address: Option<RpcAddress>,
    transport_client: TransportClient,
    replied: AtomicBool,
}

impl fmt::Debug for RemoteNettyRpcCallContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteNettyRpcCallContext")
            .field("sender_address", &self.sender_address)
            .field("client_id", &self.transport_client.client_id())
            .field("replied", &self.is_replied())
            .finish()
    }
}

impl RemoteNettyRpcCallContext {
    /// Creates a new [`RemoteNettyRpcCallContext`].
    pub fn new(
        serializer: JavaSerializer,
        callback: Arc<dyn RpcResponseCallback>,
        sender_address: Option<RpcAddress>,
        transport_client: TransportClient,
    ) -> Self {
        Self {
            serializer,
            callback,
            sender_address,
            transport_client,
            replied: AtomicBool::new(false),
        }
    }

    /// Returns the underlying remote [`TransportClient`].
    #[inline]
    pub fn transport_client(&self) -> &TransportClient {
        &self.transport_client
    }

    /// Returns `true` if a reply or failure has already been sent.
    #[inline]
    pub fn is_replied(&self) -> bool {
        self.replied.load(Ordering::Acquire)
    }

    fn send_wire(&self, message: &RpcWireMessage) {
        if self.replied.swap(true, Ordering::AcqRel) {
            warn!("Ignored duplicate response on RemoteNettyRpcCallContext");
            return;
        }
        match self.serializer.serialize(message) {
            Ok(bytes) => self.callback.on_success(bytes),
            Err(err) => {
                error!(error = %err, "Failed to serialize RPC response");
                self.callback.on_failure(map_serde_err(err));
            }
        }
    }
}

impl RpcCallContext for RemoteNettyRpcCallContext {
    fn reply(&self, response: RpcWireMessage) {
        self.send_wire(&response);
    }

    fn send_failure(&self, error: CelebornError) {
        // Matches `NettyRpcCallContext.sendFailure(e)` -> `send(RpcFailure(e))` serialized
        // inside the RPC response payload so JVM peers deserialize structured exceptions
        // such as `MasterNotLeaderException`.
        let throwable = JavaThrowable::from_celeborn_error(&error);
        self.send_wire(&RpcWireMessage::RpcFailure(throwable));
    }

    fn sender_address(&self) -> Option<RpcAddress> {
        self.sender_address.clone()
    }

    fn client_id(&self) -> Option<String> {
        self.transport_client.client_id()
    }
}

/// Unified [`RpcCallContext`] enum covering both local and remote Netty RPC invocations.
#[derive(Debug)]
pub enum NettyRpcCallContext {
    Local(LocalNettyRpcCallContext),
    Remote(RemoteNettyRpcCallContext),
}

impl NettyRpcCallContext {
    /// Returns the remote [`TransportClient`] when this context originated from a remote peer.
    pub fn transport_client(&self) -> Option<&TransportClient> {
        match self {
            Self::Local(_) => None,
            Self::Remote(remote) => Some(remote.transport_client()),
        }
    }
}

impl RpcCallContext for NettyRpcCallContext {
    fn reply(&self, response: RpcWireMessage) {
        match self {
            Self::Local(local) => local.reply(response),
            Self::Remote(remote) => remote.reply(response),
        }
    }

    fn send_failure(&self, error: CelebornError) {
        match self {
            Self::Local(local) => local.send_failure(error),
            Self::Remote(remote) => remote.send_failure(error),
        }
    }

    fn sender_address(&self) -> Option<RpcAddress> {
        match self {
            Self::Local(local) => local.sender_address(),
            Self::Remote(remote) => remote.sender_address(),
        }
    }

    fn client_id(&self) -> Option<String> {
        match self {
            Self::Local(local) => local.client_id(),
            Self::Remote(remote) => remote.client_id(),
        }
    }
}

// ============================================================================
// Inbox & InboxMessage
// ============================================================================

/// Event or RPC message stored in an endpoint's [`Inbox`].
///
/// Mirrors `org.apache.celeborn.common.rpc.netty.InboxMessage`.
pub enum InboxMessage {
    /// One-way message delivered to [`RpcEndpoint::receive`].
    OneWayMessage {
        sender_address: Option<RpcAddress>,
        content: RpcWireMessage,
    },
    /// Request-reply message delivered to [`RpcEndpoint::receive_and_reply`].
    RpcMessage {
        sender_address: Option<RpcAddress>,
        content: RpcWireMessage,
        context: Arc<dyn RpcCallContext>,
    },
    /// Lifecycle start notification delivered to [`RpcEndpoint::on_start`].
    OnStart,
    /// Lifecycle stop notification delivered to [`RpcEndpoint::on_stop`].
    OnStop,
    /// Notification that a remote process has connected.
    RemoteProcessConnected(RpcAddress),
    /// Notification that a remote process has disconnected.
    RemoteProcessDisconnected(RpcAddress),
    /// Notification that a network error occurred on a remote connection.
    RemoteProcessConnectionError {
        cause: String,
        remote_address: RpcAddress,
    },
}

impl InboxMessage {
    fn metric_name(&self) -> &'static str {
        match self {
            Self::OneWayMessage { content, .. } | Self::RpcMessage { content, .. } => {
                wire_message_metric_name(content)
            }
            Self::OnStart => "OnStart",
            Self::OnStop => "OnStop",
            Self::RemoteProcessConnected(_) => "RemoteProcessConnected",
            Self::RemoteProcessDisconnected(_) => "RemoteProcessDisconnected",
            Self::RemoteProcessConnectionError { .. } => "RemoteProcessConnectionError",
        }
    }

    fn try_clone_broadcast(&self) -> Option<Self> {
        match self {
            Self::OnStart => Some(Self::OnStart),
            Self::OnStop => Some(Self::OnStop),
            Self::RemoteProcessConnected(addr) => Some(Self::RemoteProcessConnected(addr.clone())),
            Self::RemoteProcessDisconnected(addr) => {
                Some(Self::RemoteProcessDisconnected(addr.clone()))
            }
            Self::RemoteProcessConnectionError {
                cause,
                remote_address,
            } => Some(Self::RemoteProcessConnectionError {
                cause: cause.clone(),
                remote_address: remote_address.clone(),
            }),
            Self::OneWayMessage {
                sender_address,
                content,
            } => Some(Self::OneWayMessage {
                sender_address: sender_address.clone(),
                content: content.clone(),
            }),
            Self::RpcMessage {
                sender_address,
                content,
                context,
            } => Some(Self::RpcMessage {
                sender_address: sender_address.clone(),
                content: content.clone(),
                context: Arc::clone(context),
            }),
        }
    }
}

impl fmt::Debug for InboxMessage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::OneWayMessage {
                sender_address,
                content,
            } => f
                .debug_struct("OneWayMessage")
                .field("sender_address", sender_address)
                .field("content", content)
                .finish(),
            Self::RpcMessage {
                sender_address,
                content,
                ..
            } => f
                .debug_struct("RpcMessage")
                .field("sender_address", sender_address)
                .field("content", content)
                .finish(),
            Self::OnStart => f.write_str("OnStart"),
            Self::OnStop => f.write_str("OnStop"),
            Self::RemoteProcessConnected(addr) => {
                f.debug_tuple("RemoteProcessConnected").field(addr).finish()
            }
            Self::RemoteProcessDisconnected(addr) => f
                .debug_tuple("RemoteProcessDisconnected")
                .field(addr)
                .finish(),
            Self::RemoteProcessConnectionError {
                cause,
                remote_address,
            } => f
                .debug_struct("RemoteProcessConnectionError")
                .field("cause", cause)
                .field("remote_address", remote_address)
                .finish(),
        }
    }
}

fn wire_message_metric_name(msg: &RpcWireMessage) -> &'static str {
    match msg {
        RpcWireMessage::TransportMessage(tm) => tm
            .message_type()
            .map(|t| t.as_str_name())
            .unwrap_or("UNKNOWN_MESSAGE_TYPE"),
        RpcWireMessage::CheckExistence(_) => "CheckExistence",
        RpcWireMessage::Boolean(_) => "Boolean",
        RpcWireMessage::RpcFailure(_) => "RpcFailure",
        RpcWireMessage::Throwable(_) => "Throwable",
    }
}

/// Error returned when posting to an [`Inbox`] fails immediately.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InboxPostError {
    /// The inbox (and its endpoint) has already been stopped.
    Stopped,
    /// The inbox reached its configured bounded capacity.
    Full {
        endpoint_name: String,
        capacity: usize,
    },
}

impl fmt::Display for InboxPostError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stopped => f.write_str("Inbox has been stopped"),
            Self::Full {
                endpoint_name,
                capacity,
            } => write!(
                f,
                "Inbox for endpoint '{endpoint_name}' is full (capacity={capacity})"
            ),
        }
    }
}

impl std::error::Error for InboxPostError {}

struct InboxEnvelope {
    message: InboxMessage,
    enqueue_time_ns: i64,
    dequeue_time_ns: i64,
}

struct InboxState {
    messages: VecDeque<InboxEnvelope>,
    stopped: bool,
    enable_concurrent: bool,
    num_active_threads: usize,
}

/// Bounded thread-safe mailbox for a single [`RpcEndpoint`].
///
/// Enforces Celeborn's strict endpoint lifecycle invariants:
/// 1. `OnStart` always completes before any other message is dispatched.
/// 2. Concurrent processing is enabled after `OnStart` only if `!endpoint.is_thread_safe()`.
/// 3. `OnStop` always executes last with `num_active_threads == 1`, after all prior messages
///    have completed.
/// 4. Queue depth is bounded to `celeborn.rpc.inbox.capacity` (or [`DEFAULT_MAX_INBOX_CAPACITY`]
///    when configured as `0`).
///
/// Mirrors `org.apache.celeborn.common.rpc.netty.Inbox`.
pub struct Inbox {
    endpoint_name: String,
    endpoint: Arc<dyn RpcEndpoint>,
    capacity: usize,
    state: Mutex<InboxState>,
    message_count: Arc<AtomicI64>,
    not_full: Notify,
    metrics: Arc<RpcMetricsTracker>,
    dropped_count: AtomicUsize,
}

impl fmt::Debug for Inbox {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.state.lock();
        f.debug_struct("Inbox")
            .field("endpoint_name", &self.endpoint_name)
            .field("capacity", &self.capacity)
            .field("queued", &state.messages.len())
            .field("stopped", &state.stopped)
            .field("enable_concurrent", &state.enable_concurrent)
            .field("num_active_threads", &state.num_active_threads)
            .finish()
    }
}

impl Inbox {
    /// Creates a new [`Inbox`] initialized with [`InboxMessage::OnStart`] as its first message.
    pub fn new(
        endpoint_name: impl Into<String>,
        endpoint: Arc<dyn RpcEndpoint>,
        conf: &CelebornConf,
        metrics: Arc<RpcMetricsTracker>,
    ) -> Self {
        let endpoint_name = endpoint_name.into();
        let configured_cap = conf.rpc_in_memory_bounded_inbox_capacity().unwrap_or(0);
        let capacity = if configured_cap > 0 {
            configured_cap as usize
        } else {
            DEFAULT_MAX_INBOX_CAPACITY
        };

        let message_count = Arc::new(AtomicI64::new(0));
        let counter_for_gauge = Arc::clone(&message_count);
        metrics.init(move || counter_for_gauge.load(Ordering::Relaxed));

        let mut messages = VecDeque::with_capacity(capacity.min(64));
        messages.push_back(InboxEnvelope {
            message: InboxMessage::OnStart,
            enqueue_time_ns: monotonic_nanos(),
            dequeue_time_ns: 0,
        });
        message_count.fetch_add(1, Ordering::Relaxed);
        metrics.update_max_length();

        Self {
            endpoint_name,
            endpoint,
            capacity,
            state: Mutex::new(InboxState {
                messages,
                stopped: false,
                enable_concurrent: false,
                num_active_threads: 0,
            }),
            message_count,
            not_full: Notify::new(),
            metrics,
            dropped_count: AtomicUsize::new(0),
        }
    }

    /// Returns the effective bounded capacity of this inbox.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Returns the registered name of the owning endpoint.
    #[inline]
    pub fn endpoint_name(&self) -> &str {
        &self.endpoint_name
    }

    /// Returns the current number of queued messages.
    #[inline]
    pub fn len(&self) -> usize {
        self.message_count.load(Ordering::Acquire).max(0) as usize
    }

    /// Returns `true` if no messages are currently queued.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.state.lock().messages.is_empty()
    }

    /// Returns `true` if [`Self::stop`] has been called.
    #[inline]
    pub fn is_stopped(&self) -> bool {
        self.state.lock().stopped
    }

    /// Returns the number of workers currently processing messages for this inbox.
    #[inline]
    pub fn num_active_threads(&self) -> usize {
        self.state.lock().num_active_threads
    }

    /// Returns the number of messages dropped after the inbox was stopped.
    #[inline]
    pub fn dropped_count(&self) -> usize {
        self.dropped_count.load(Ordering::Relaxed)
    }

    /// Returns the [`RpcMetricsTracker`] bound to this inbox.
    #[inline]
    pub fn metrics(&self) -> &Arc<RpcMetricsTracker> {
        &self.metrics
    }

    /// Non-blockingly posts `message` into the inbox, respecting the bounded [`Self::capacity`].
    pub fn try_post(&self, message: InboxMessage) -> std::result::Result<(), InboxPostError> {
        let mut state = self.state.lock();
        if state.stopped {
            drop(state);
            self.on_drop(&message);
            return Err(InboxPostError::Stopped);
        }
        if state.messages.len() >= self.capacity {
            return Err(InboxPostError::Full {
                endpoint_name: self.endpoint_name.clone(),
                capacity: self.capacity,
            });
        }
        state.messages.push_back(InboxEnvelope {
            message,
            enqueue_time_ns: monotonic_nanos(),
            dequeue_time_ns: 0,
        });
        let qlen = self.message_count.fetch_add(1, Ordering::Release) + 1;
        drop(state);
        self.metrics.update_max_length();
        trace!(
            endpoint = %self.endpoint_name,
            queue_length = qlen,
            "Posted message to inbox"
        );
        Ok(())
    }

    /// Asynchronously waits until the inbox has capacity for another message or has stopped.
    pub async fn wait_not_full(&self) {
        loop {
            let notified = self.not_full.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let state = self.state.lock();
                if state.stopped || state.messages.len() < self.capacity {
                    return;
                }
            }
            notified.await;
        }
    }

    /// Asynchronously posts `message`, awaiting backpressure if the bounded inbox is currently full.
    pub async fn post_async(
        &self,
        message: InboxMessage,
    ) -> std::result::Result<(), InboxPostError> {
        let mut pending = Some(message);
        loop {
            let notified = self.not_full.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut state = self.state.lock();
                if state.stopped {
                    let msg = pending.take().expect("message present while waiting");
                    drop(state);
                    self.on_drop(&msg);
                    return Err(InboxPostError::Stopped);
                }
                if state.messages.len() < self.capacity {
                    let msg = pending.take().expect("message present while waiting");
                    state.messages.push_back(InboxEnvelope {
                        message: msg,
                        enqueue_time_ns: monotonic_nanos(),
                        dequeue_time_ns: 0,
                    });
                    self.message_count.fetch_add(1, Ordering::Release);
                    drop(state);
                    self.metrics.update_max_length();
                    return Ok(());
                }
            }
            notified.await;
        }
    }

    /// Stops this inbox: disables concurrency, drops all subsequent posts, dumps and closes
    /// metrics, and appends [`InboxMessage::OnStop`] as the terminal message.
    pub fn stop(&self) {
        let should_notify = {
            let mut state = self.state.lock();
            if !state.stopped {
                state.enable_concurrent = false;
                state.stopped = true;
                state.messages.push_back(InboxEnvelope {
                    message: InboxMessage::OnStop,
                    enqueue_time_ns: monotonic_nanos(),
                    dequeue_time_ns: 0,
                });
                self.message_count.fetch_add(1, Ordering::Release);
                true
            } else {
                false
            }
        };
        if should_notify {
            self.metrics.dump();
            self.not_full.notify_waiters();
        }
        self.metrics.close();
    }

    fn on_drop(&self, message: &InboxMessage) {
        self.dropped_count.fetch_add(1, Ordering::Relaxed);
        warn!(
            endpoint = %self.endpoint_name,
            message = ?message,
            "Drop {:?} because {} is stopped",
            message,
            self.endpoint_name
        );
    }

    /// Processes available messages from this inbox asynchronously, yielding cooperatively every
    /// [`INBOX_YIELD_INTERVAL`] messages while holding no locks.
    pub async fn process(&self, dispatcher: &Dispatcher) {
        let Some(mut envelope) = self.take_initial_message() else {
            return;
        };

        let mut processed_in_turn = 0usize;
        loop {
            self.safely_call(dispatcher, &envelope);
            processed_in_turn += 1;

            if processed_in_turn.is_multiple_of(INBOX_YIELD_INTERVAL) {
                tokio::task::yield_now().await;
            }

            match self.take_next_message() {
                Some(next) => envelope = next,
                None => return,
            }
        }
    }

    /// Synchronous inbox drain loop (primarily useful for deterministic unit testing).
    pub fn process_sync(&self, dispatcher: &Dispatcher) {
        let Some(mut envelope) = self.take_initial_message() else {
            return;
        };
        loop {
            self.safely_call(dispatcher, &envelope);
            match self.take_next_message() {
                Some(next) => envelope = next,
                None => return,
            }
        }
    }

    fn take_initial_message(&self) -> Option<InboxEnvelope> {
        let mut state = self.state.lock();
        if !state.enable_concurrent && state.num_active_threads != 0 {
            return None;
        }
        let mut envelope = state.messages.pop_front()?;
        state.num_active_threads += 1;
        envelope.dequeue_time_ns = monotonic_nanos();
        let remaining = self.message_count.fetch_sub(1, Ordering::AcqRel) - 1;
        drop(state);
        if (remaining as usize) < self.capacity {
            self.not_full.notify_one();
        }
        Some(envelope)
    }

    fn take_next_message(&self) -> Option<InboxEnvelope> {
        let mut state = self.state.lock();
        if !state.enable_concurrent && state.num_active_threads != 1 {
            state.num_active_threads = state.num_active_threads.saturating_sub(1);
            return None;
        }
        let Some(mut envelope) = state.messages.pop_front() else {
            state.num_active_threads = state.num_active_threads.saturating_sub(1);
            return None;
        };
        envelope.dequeue_time_ns = monotonic_nanos();
        let remaining = self.message_count.fetch_sub(1, Ordering::AcqRel) - 1;
        drop(state);
        if (remaining as usize) < self.capacity {
            self.not_full.notify_one();
        }
        Some(envelope)
    }

    fn invoke_on_error(&self, err: &CelebornError) {
        if let Err(panic_payload) = catch_unwind(AssertUnwindSafe(|| self.endpoint.on_error(err))) {
            let panic_msg = extract_panic_message(panic_payload.as_ref());
            if self.is_stopped() {
                debug!(
                    endpoint = %self.endpoint_name,
                    panic = %panic_msg,
                    "Ignoring panic in endpoint.on_error while stopped"
                );
            } else {
                error!(
                    endpoint = %self.endpoint_name,
                    panic = %panic_msg,
                    "Panic in endpoint.on_error"
                );
            }
        }
    }

    fn safely_call(&self, dispatcher: &Dispatcher, envelope: &InboxEnvelope) {
        let msg_name = envelope.message.metric_name();
        let call_result = catch_unwind(AssertUnwindSafe(|| {
            self.process_internal(dispatcher, &envelope.message)
        }));

        match call_result {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                // Report the original structured error to endpoint.on_error first (taking `&err`),
                // then move the exact `CelebornError` variant into `context.send_failure(err)` so
                // neither local callers nor remote wire serialization lose the concrete variant.
                self.invoke_on_error(&err);
                if let InboxMessage::RpcMessage { context, .. } = &envelope.message {
                    if let Err(panic_payload) =
                        catch_unwind(AssertUnwindSafe(|| context.send_failure(err)))
                    {
                        let panic_msg = extract_panic_message(panic_payload.as_ref());
                        error!(
                            endpoint = %self.endpoint_name,
                            message = msg_name,
                            panic = %panic_msg,
                            "Panic in context.send_failure while reporting endpoint error"
                        );
                    }
                }
            }
            Err(panic_payload) => {
                let panic_msg = extract_panic_message(panic_payload.as_ref());
                error!(
                    endpoint = %self.endpoint_name,
                    message = msg_name,
                    panic = %panic_msg,
                    "Panic while processing message in inbox"
                );
                if let InboxMessage::RpcMessage { context, .. } = &envelope.message {
                    let _ = catch_unwind(AssertUnwindSafe(|| {
                        context.send_failure(CelebornError::runtime(format!(
                            "Endpoint '{}' panicked while processing {}: {}",
                            self.endpoint_name, msg_name, panic_msg
                        )));
                    }));
                }
                let err = CelebornError::runtime(format!(
                    "Endpoint '{}' panicked: {}",
                    self.endpoint_name, panic_msg
                ));
                self.invoke_on_error(&err);
            }
        }

        let end_process_time_ns = monotonic_nanos();
        self.metrics.update_from_timestamps(
            msg_name,
            msg_name,
            envelope.enqueue_time_ns,
            envelope.dequeue_time_ns,
            end_process_time_ns,
        );
    }

    fn process_internal(&self, dispatcher: &Dispatcher, message: &InboxMessage) -> Result<()> {
        match message {
            InboxMessage::RpcMessage {
                sender_address,
                content,
                context,
            } => {
                if let Err(err) = self
                    .endpoint
                    .receive_and_reply(content.clone(), Arc::clone(context))
                {
                    debug!(
                        endpoint = %self.endpoint_name,
                        sender = ?sender_address,
                        error = %err,
                        "Endpoint receive_and_reply returned error"
                    );
                    return Err(err);
                }
                Ok(())
            }
            InboxMessage::OneWayMessage { content, .. } => self.endpoint.receive(content.clone()),
            InboxMessage::OnStart => {
                self.endpoint.on_start();
                if !self.endpoint.is_thread_safe() {
                    let wake_extra = {
                        let mut state = self.state.lock();
                        if !state.stopped {
                            state.enable_concurrent = true;
                            !state.messages.is_empty()
                        } else {
                            false
                        }
                    };
                    if wake_extra {
                        dispatcher.notify_endpoint_ready(&self.endpoint_name);
                    }
                }
                Ok(())
            }
            InboxMessage::OnStop => {
                let active_threads = self.state.lock().num_active_threads;
                debug_assert_eq!(
                    active_threads, 1,
                    "There should be only a single active thread on OnStop, found {active_threads}"
                );
                dispatcher.remove_rpc_endpoint_ref(&self.endpoint_name);
                self.endpoint.on_stop();
                debug_assert!(self.is_empty(), "OnStop should be the last message");
                Ok(())
            }
            InboxMessage::RemoteProcessConnected(remote_addr) => {
                self.endpoint.on_connected(remote_addr);
                Ok(())
            }
            InboxMessage::RemoteProcessDisconnected(remote_addr) => {
                self.endpoint.on_disconnected(remote_addr);
                Ok(())
            }
            InboxMessage::RemoteProcessConnectionError {
                cause,
                remote_address,
            } => {
                let err = CelebornError::celeborn_io(cause.clone());
                self.endpoint.on_network_error(&err, remote_address);
                Ok(())
            }
        }
    }
}

fn extract_panic_message(payload: &(dyn std::any::Any + Send)) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "unknown panic payload".to_string()
    }
}

// ============================================================================
// RpcEndpointVerifier
// ============================================================================

/// Built-in [`RpcEndpoint`] registered under `"endpoint-verifier"` that answers
/// [`CheckExistence`] queries from remote `RpcEnv`s setting up endpoint references.
///
/// Mirrors `org.apache.celeborn.common.rpc.netty.RpcEndpointVerifier`.
pub struct RpcEndpointVerifier {
    rpc_env: Weak<NettyRpcEnv>,
    dispatcher: Weak<Dispatcher>,
}

impl RpcEndpointVerifier {
    /// Registered endpoint name (`"endpoint-verifier"`).
    pub const NAME: &'static str = ENDPOINT_VERIFIER_NAME;

    /// Creates a new [`RpcEndpointVerifier`] bound to `rpc_env` and `dispatcher`.
    pub fn new(rpc_env: Weak<NettyRpcEnv>, dispatcher: Weak<Dispatcher>) -> Self {
        Self {
            rpc_env,
            dispatcher,
        }
    }
}

impl RpcEndpoint for RpcEndpointVerifier {
    fn rpc_env(&self) -> Option<Arc<dyn RpcEnv>> {
        self.rpc_env.upgrade().map(|env| env as Arc<dyn RpcEnv>)
    }

    fn endpoint_name(&self) -> Option<&str> {
        Some(Self::NAME)
    }

    fn receive_and_reply(
        &self,
        message: RpcWireMessage,
        context: Arc<dyn RpcCallContext>,
    ) -> Result<()> {
        match message {
            RpcWireMessage::CheckExistence(CheckExistence { name }) => {
                let exists = self
                    .dispatcher
                    .upgrade()
                    .map(|d| d.verify(&name))
                    .unwrap_or(false);
                context.reply(RpcWireMessage::Boolean(exists));
                Ok(())
            }
            other => Err(CelebornError::celeborn(format!(
                "Unsupported message {other:?} received by {}",
                Self::NAME
            ))),
        }
    }
}

// ============================================================================
// Dispatcher
// ============================================================================

struct EndpointData {
    name: String,
    inbox: Inbox,
}

struct ReceiverQueue {
    queue: Mutex<VecDeque<Arc<EndpointData>>>,
    closed: AtomicBool,
    notify: Notify,
}

impl ReceiverQueue {
    fn new() -> Self {
        Self {
            queue: Mutex::new(VecDeque::new()),
            closed: AtomicBool::new(false),
            notify: Notify::new(),
        }
    }

    fn push(&self, data: Arc<EndpointData>) {
        self.queue.lock().push_back(data);
        self.notify.notify_one();
    }

    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }

    async fn pop(&self) -> Option<Arc<EndpointData>> {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let (item, has_more) = {
                let mut q = self.queue.lock();
                let item = q.pop_front();
                let has_more = !q.is_empty();
                (item, has_more)
            };

            if let Some(data) = item {
                if has_more {
                    self.notify.notify_one();
                }
                return Some(data);
            }

            if self.closed.load(Ordering::Acquire) {
                let mut q = self.queue.lock();
                if let Some(data) = q.pop_front() {
                    if !q.is_empty() {
                        self.notify.notify_one();
                    }
                    return Some(data);
                }
                return None;
            }

            notified.await;
        }
    }
}

/// Routes inbound local and remote RPC messages to registered [`RpcEndpoint`] [`Inbox`]es and
/// runs the Tokio dispatcher worker loops (including optional dedicated `endpoint-verifier`
/// processing).
///
/// Mirrors `org.apache.celeborn.common.rpc.netty.Dispatcher`.
pub struct Dispatcher {
    conf: CelebornConf,
    serializer: JavaSerializer,
    rpc_source: Arc<RpcSource>,
    endpoints: DashMap<String, Arc<EndpointData>>,
    endpoint_refs: DashMap<String, Arc<NettyRpcEndpointRef>>,
    receivers: ReceiverQueue,
    verifier_queue: ReceiverQueue,
    endpoint_verifier_separate: bool,
    test_process_endpoint_verifier_separate: bool,
    test_process_endpoint_verifier_separate_result: AtomicBool,
    lifecycle_lock: Mutex<()>,
    stopped: AtomicBool,
    workers_started: AtomicBool,
    workers: Mutex<Vec<JoinHandle<()>>>,
    runtime_handle: OnceLock<tokio::runtime::Handle>,
    self_weak: OnceLock<Weak<Dispatcher>>,
    num_workers: usize,
}

impl fmt::Debug for Dispatcher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Dispatcher")
            .field("endpoints", &self.endpoints.len())
            .field(
                "endpoint_verifier_separate",
                &self.endpoint_verifier_separate,
            )
            .field("num_workers", &self.num_workers)
            .field("stopped", &self.is_stopped())
            .finish()
    }
}

impl Dispatcher {
    /// Creates a new [`Dispatcher`] and spawns its Tokio dispatch worker loops when a Tokio
    /// runtime is active.
    pub fn new(
        conf: CelebornConf,
        serializer: JavaSerializer,
        rpc_source: Arc<RpcSource>,
        role: &str,
        num_usable_cores: usize,
    ) -> Arc<Self> {
        let endpoint_verifier_separate = conf.endpoint_verifier_separate_enabled().unwrap_or(false);
        let test_process_endpoint_verifier_separate = conf
            .test_process_endpoint_verifier_separate()
            .unwrap_or(false);

        let available_cores = if num_usable_cores > 0 {
            num_usable_cores as i32
        } else {
            let cpus = std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(16);
            cpus.max(16) as i32
        };

        let role_lower = role.to_lowercase();
        let configured_threads = conf
            .rpc_dispatcher_num_threads_for_role(available_cores, &role_lower)
            .unwrap_or(available_cores)
            .max(1) as usize;
        let num_workers = configured_threads.clamp(1, MAX_DISPATCHER_WORKERS);

        let dispatcher = Arc::new(Self {
            conf,
            serializer,
            rpc_source,
            endpoints: DashMap::new(),
            endpoint_refs: DashMap::new(),
            receivers: ReceiverQueue::new(),
            verifier_queue: ReceiverQueue::new(),
            endpoint_verifier_separate,
            test_process_endpoint_verifier_separate,
            test_process_endpoint_verifier_separate_result: AtomicBool::new(false),
            lifecycle_lock: Mutex::new(()),
            stopped: AtomicBool::new(false),
            workers_started: AtomicBool::new(false),
            workers: Mutex::new(Vec::new()),
            runtime_handle: OnceLock::new(),
            self_weak: OnceLock::new(),
            num_workers,
        });

        let _ = dispatcher.self_weak.set(Arc::downgrade(&dispatcher));
        dispatcher.ensure_workers_started();
        dispatcher
    }

    /// Ensures the Tokio dispatcher worker loops have been spawned (idempotent).
    ///
    /// If [`Dispatcher::new`] was called outside an active Tokio runtime, worker startup is
    /// deferred until this method is invoked inside a Tokio runtime (or via
    /// [`Self::ensure_workers_started_with_handle`]).
    pub fn ensure_workers_started(self: &Arc<Self>) {
        if self.workers_started.load(Ordering::Acquire) || self.is_stopped() {
            return;
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            self.ensure_workers_started_with_handle(&handle);
        } else if let Some(handle) = self.runtime_handle.get() {
            self.ensure_workers_started_with_handle(handle);
        } else {
            debug!("No active Tokio runtime during Dispatcher worker startup; workers deferred");
        }
    }

    /// Ensures the Tokio dispatcher worker loops have been spawned using `handle` (idempotent).
    pub fn ensure_workers_started_with_handle(self: &Arc<Self>, handle: &tokio::runtime::Handle) {
        let _ = self.runtime_handle.set(handle.clone());
        if self.workers_started.load(Ordering::Acquire) || self.is_stopped() {
            return;
        }

        let mut workers = self.workers.lock();
        if !workers.is_empty() || self.is_stopped() {
            return;
        }

        let regular_count = if self.endpoint_verifier_separate {
            self.num_workers.saturating_sub(1).max(1)
        } else {
            self.num_workers
        };

        info!(
            num_workers = self.num_workers,
            regular_count,
            verifier_separate = self.endpoint_verifier_separate,
            "Starting Celeborn RPC dispatcher loops"
        );

        for _ in 0..regular_count {
            let d = Arc::clone(self);
            workers.push(handle.spawn(async move {
                while let Some(data) = d.receivers.pop().await {
                    data.inbox.process(&d).await;
                }
            }));
        }

        if self.endpoint_verifier_separate {
            let d = Arc::clone(self);
            workers.push(handle.spawn(IN_VERIFIER_LOOP.scope(true, async move {
                while let Some(data) = d.verifier_queue.pop().await {
                    data.inbox.process(&d).await;
                }
            })));
            info!("EndpointVerifierMessageLoop started");
        }

        self.workers_started.store(true, Ordering::Release);
    }

    /// Returns `true` if the Tokio dispatcher worker loops have been started.
    #[inline]
    pub fn has_started_workers(&self) -> bool {
        self.workers_started.load(Ordering::Acquire)
    }

    fn maybe_start_workers(&self) {
        if self.workers_started.load(Ordering::Acquire) || self.is_stopped() {
            return;
        }
        if let Some(this) = self.self_weak.get().and_then(Weak::upgrade) {
            this.ensure_workers_started();
        }
    }

    /// Returns `true` if [`Self::stop`] has been called.
    #[inline]
    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }

    /// Returns whether `endpoint-verifier` uses a dedicated message loop.
    #[inline]
    pub fn endpoint_verifier_separate(&self) -> bool {
        self.endpoint_verifier_separate
    }

    /// Test hook mirroring `Dispatcher.testProcessEndpointVerifierSeparateResult`.
    #[inline]
    pub fn test_process_endpoint_verifier_separate_result(&self) -> bool {
        self.test_process_endpoint_verifier_separate_result
            .load(Ordering::Acquire)
    }

    /// Registers an [`RpcEndpoint`] under `name` and queues its initial [`InboxMessage::OnStart`].
    pub fn register_rpc_endpoint(
        &self,
        name: &str,
        endpoint: Arc<dyn RpcEndpoint>,
        endpoint_ref: Arc<NettyRpcEndpointRef>,
    ) -> Result<Arc<NettyRpcEndpointRef>> {
        let _guard = self.lifecycle_lock.lock();
        if self.is_stopped() {
            return Err(CelebornError::RpcEnvStopped);
        }
        if self.endpoints.contains_key(name) {
            return Err(CelebornError::invalid_config(format!(
                "There is already an RpcEndpoint called {name}"
            )));
        }

        let tracker = Arc::new(RpcMetricsTracker::new(
            name,
            Arc::clone(&self.rpc_source),
            &self.conf,
        ));
        let inbox = Inbox::new(name, endpoint, &self.conf, tracker);
        let data = Arc::new(EndpointData {
            name: name.to_string(),
            inbox,
        });

        self.endpoints.insert(name.to_string(), Arc::clone(&data));
        self.endpoint_refs
            .insert(name.to_string(), Arc::clone(&endpoint_ref));

        self.enqueue_endpoint_data(data);
        drop(_guard);
        self.maybe_start_workers();
        Ok(endpoint_ref)
    }

    /// Returns the registered [`NettyRpcEndpointRef`] for `name`, if still active.
    pub fn get_rpc_endpoint_ref(&self, name: &str) -> Option<Arc<NettyRpcEndpointRef>> {
        self.endpoint_refs.get(name).map(|e| Arc::clone(e.value()))
    }

    /// Removes `name` from the active endpoint reference map (invoked by [`Inbox`] on `OnStop`).
    pub fn remove_rpc_endpoint_ref(&self, name: &str) {
        let _ = self.endpoint_refs.remove(name);
    }

    fn enqueue_endpoint_data(&self, data: Arc<EndpointData>) {
        if self.endpoint_verifier_separate && data.name == RpcEndpointVerifier::NAME {
            self.verifier_queue.push(data);
        } else {
            self.receivers.push(data);
        }
    }

    fn notify_endpoint_ready(&self, endpoint_name: &str) {
        if let Some(entry) = self.endpoints.get(endpoint_name) {
            self.enqueue_endpoint_data(Arc::clone(entry.value()));
        }
    }

    fn unregister_rpc_endpoint(&self, name: &str) {
        if let Some((_, data)) = self.endpoints.remove(name) {
            data.inbox.stop();
            self.enqueue_endpoint_data(data);
        }
    }

    /// Stops a single registered endpoint by name (idempotent).
    pub fn stop_endpoint(&self, name: &str) {
        let _guard = self.lifecycle_lock.lock();
        if self.is_stopped() {
            return;
        }
        self.unregister_rpc_endpoint(name);
    }

    /// Returns whether an endpoint named `name` is currently registered.
    pub fn verify(&self, name: &str) -> bool {
        if self.test_process_endpoint_verifier_separate
            && !self
                .test_process_endpoint_verifier_separate_result
                .load(Ordering::Relaxed)
            && IN_VERIFIER_LOOP.try_with(|v| *v).unwrap_or(false)
        {
            self.test_process_endpoint_verifier_separate_result
                .store(true, Ordering::Release);
        }
        self.endpoints.contains_key(name)
    }

    /// Broadcasts `message` to all currently registered endpoints.
    pub fn post_to_all(&self, message: InboxMessage) {
        let names: Vec<String> = self.endpoints.iter().map(|e| e.key().clone()).collect();
        for name in names {
            let Some(cloned) = message.try_clone_broadcast() else {
                continue;
            };
            if let Err(err) = self.post_message(&name, cloned) {
                match err {
                    CelebornError::RpcEnvStopped => {
                        debug!(endpoint = %name, error = %err, "Broadcast message dropped");
                    }
                    other => {
                        warn!(endpoint = %name, error = %other, "Broadcast message dropped");
                    }
                }
            }
        }
    }

    /// Posts an inbound remote request-reply RPC to its target endpoint.
    pub fn post_remote_message(
        &self,
        message: RequestMessage,
        callback: Arc<dyn RpcResponseCallback>,
        client: TransportClient,
    ) {
        let receiver_name = message.receiver.name;
        let ctx: Arc<dyn RpcCallContext> = Arc::new(RemoteNettyRpcCallContext::new(
            self.serializer.clone(),
            Arc::clone(&callback),
            message.sender_address.clone(),
            client,
        ));
        let inbox_msg = InboxMessage::RpcMessage {
            sender_address: message.sender_address,
            content: message.content,
            context: ctx,
        };
        if let Err(err) = self.post_message(&receiver_name, inbox_msg) {
            callback.on_failure(err);
        }
    }

    /// Posts an in-process local request-reply RPC to its target endpoint.
    pub fn post_local_message(
        &self,
        message: RequestMessage,
        context: Arc<LocalNettyRpcCallContext>,
    ) {
        let receiver_name = message.receiver.name;
        let ctx_dyn: Arc<dyn RpcCallContext> = context.clone();
        let inbox_msg = InboxMessage::RpcMessage {
            sender_address: message.sender_address,
            content: message.content,
            context: ctx_dyn,
        };
        if let Err(err) = self.post_message(&receiver_name, inbox_msg) {
            context.send_failure(err);
        }
    }

    /// Posts a one-way message to its target endpoint.
    pub fn post_one_way_message(&self, message: RequestMessage) -> Result<()> {
        let receiver_name = message.receiver.name;
        let inbox_msg = InboxMessage::OneWayMessage {
            sender_address: message.sender_address,
            content: message.content,
        };
        self.post_message(&receiver_name, inbox_msg)
    }

    /// Non-blockingly posts `message` to the named endpoint's [`Inbox`].
    pub fn post_message(&self, endpoint_name: &str, message: InboxMessage) -> Result<()> {
        self.maybe_start_workers();
        let data = {
            let _guard = self.lifecycle_lock.lock();
            if self.is_stopped() {
                return Err(CelebornError::RpcEnvStopped);
            }
            let Some(entry) = self.endpoints.get(endpoint_name) else {
                return Err(CelebornError::celeborn(format!(
                    "Could not find {endpoint_name}."
                )));
            };
            Arc::clone(entry.value())
        };

        match data.inbox.try_post(message) {
            Ok(()) => {
                self.enqueue_endpoint_data(data);
                Ok(())
            }
            Err(InboxPostError::Stopped) => {
                if self.is_stopped() {
                    Err(CelebornError::RpcEnvStopped)
                } else {
                    Err(CelebornError::celeborn(format!(
                        "Could not find {endpoint_name}."
                    )))
                }
            }
            Err(InboxPostError::Full {
                endpoint_name,
                capacity,
            }) => Err(CelebornError::celeborn(format!(
                "Inbox for {endpoint_name} is full (capacity {capacity})."
            ))),
        }
    }

    /// Asynchronously posts `message` to `endpoint_name`, awaiting bounded-inbox backpressure
    /// if the endpoint's mailbox is temporarily full.
    pub async fn post_message_async(
        &self,
        endpoint_name: &str,
        message: InboxMessage,
    ) -> Result<()> {
        self.maybe_start_workers();
        let data = {
            let _guard = self.lifecycle_lock.lock();
            if self.is_stopped() {
                return Err(CelebornError::RpcEnvStopped);
            }
            let Some(entry) = self.endpoints.get(endpoint_name) else {
                return Err(CelebornError::celeborn(format!(
                    "Could not find {endpoint_name}."
                )));
            };
            Arc::clone(entry.value())
        };

        data.inbox.wait_not_full().await;

        match data.inbox.post_async(message).await {
            Ok(()) => {
                self.enqueue_endpoint_data(data);
                Ok(())
            }
            Err(InboxPostError::Stopped) => {
                if self.is_stopped() {
                    Err(CelebornError::RpcEnvStopped)
                } else {
                    Err(CelebornError::celeborn(format!(
                        "Could not find {endpoint_name}."
                    )))
                }
            }
            Err(InboxPostError::Full {
                endpoint_name,
                capacity,
            }) => Err(CelebornError::celeborn(format!(
                "Inbox for {endpoint_name} is full (capacity {capacity})."
            ))),
        }
    }

    /// Stops all registered endpoints and signals all dispatcher loops to exit after draining
    /// terminal `OnStop` notifications.
    pub fn stop(&self) {
        let _guard = self.lifecycle_lock.lock();
        if self.stopped.swap(true, Ordering::AcqRel) {
            return;
        }
        let names: Vec<String> = self.endpoints.iter().map(|e| e.key().clone()).collect();
        for name in names {
            self.unregister_rpc_endpoint(&name);
        }
        self.receivers.close();
        self.verifier_queue.close();
    }

    /// Waits until all dispatcher worker tasks have exited cleanly.
    pub async fn await_termination(&self) {
        let handles: Vec<JoinHandle<()>> = {
            let mut workers = self.workers.lock();
            std::mem::take(&mut *workers)
        };
        for handle in handles {
            let _ = handle.await;
        }
    }
}

// ============================================================================
// Outbox & OutboxMessage
// ============================================================================

/// One-way serialized frame queued in an [`Outbox`].
#[derive(Debug, Clone)]
pub struct OneWayOutboxMessage {
    content: Bytes,
}

impl OneWayOutboxMessage {
    /// Creates a new [`OneWayOutboxMessage`].
    pub fn new(content: Bytes) -> Self {
        Self { content }
    }

    /// Returns the serialized payload bytes.
    #[inline]
    pub fn content(&self) -> &Bytes {
        &self.content
    }

    fn send_with(&self, client: &TransportClient) -> Result<()> {
        client.send(self.content.clone())
    }

    fn on_failure(&self, err: CelebornError) {
        match err {
            CelebornError::RpcEnvStopped => debug!(error = %err, "One-way RPC dropped on shutdown"),
            other => warn!(error = %other, "Failed to send one-way RPC"),
        }
    }
}

type RpcSuccessCallback = Box<dyn FnOnce(TransportClient, Bytes) + Send>;
type RpcFailureCallback = Box<dyn FnOnce(CelebornError) + Send>;

struct RpcOutboxCallbacks {
    on_success: Option<RpcSuccessCallback>,
    on_failure: Option<RpcFailureCallback>,
    sent_request: Option<(TransportClient, i64)>,
}

/// Request-reply serialized frame queued in an [`Outbox`], supporting timeout cancellation even
/// before the underlying TCP/TLS connection has completed.
///
/// Mirrors `org.apache.celeborn.common.rpc.netty.RpcOutboxMessage`.
pub struct RpcOutboxMessage {
    content: Bytes,
    callbacks: Mutex<RpcOutboxCallbacks>,
    timed_out: AtomicBool,
}

impl fmt::Debug for RpcOutboxMessage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RpcOutboxMessage")
            .field("content_len", &self.content.len())
            .field("timed_out", &self.timed_out.load(Ordering::Acquire))
            .finish()
    }
}

impl RpcOutboxMessage {
    /// Creates a new [`RpcOutboxMessage`] with one-shot success and failure callbacks.
    pub fn new<S, F>(content: Bytes, on_failure: F, on_success: S) -> Arc<Self>
    where
        S: FnOnce(TransportClient, Bytes) + Send + 'static,
        F: FnOnce(CelebornError) + Send + 'static,
    {
        Arc::new(Self {
            content,
            callbacks: Mutex::new(RpcOutboxCallbacks {
                on_success: Some(Box::new(on_success)),
                on_failure: Some(Box::new(on_failure)),
                sent_request: None,
            }),
            timed_out: AtomicBool::new(false),
        })
    }

    /// Cancels an in-flight RPC request if already sent, or marks it timed out so it will not be
    /// transmitted when the outbox drains.
    pub fn on_timeout(&self) {
        self.timed_out.store(true, Ordering::Release);
        let sent = {
            let mut cb = self.callbacks.lock();
            cb.on_success = None;
            cb.on_failure = None;
            cb.sent_request.take()
        };
        if let Some((client, request_id)) = sent {
            client.remove_rpc_request(request_id);
        } else {
            debug!("Ask timeout before connecting/sending successfully");
        }
    }

    fn on_failure(&self, err: CelebornError) {
        let failure_cb = {
            let mut cb = self.callbacks.lock();
            cb.on_success = None;
            cb.on_failure.take()
        };
        if let Some(f) = failure_cb {
            f(err);
        }
    }

    fn on_success(&self, client: TransportClient, response: Bytes) {
        let success_cb = {
            let mut cb = self.callbacks.lock();
            cb.on_failure = None;
            cb.on_success.take()
        };
        if let Some(s) = success_cb {
            s(client, response);
        }
    }

    fn send_with(self: &Arc<Self>, client: &TransportClient) -> Result<()> {
        if self.timed_out.load(Ordering::Acquire) {
            return Ok(());
        }
        if !client.is_active() {
            return Err(CelebornError::celeborn_io(
                "TransportClient is inactive while sending RPC",
            ));
        }

        let this_for_ok = Arc::clone(self);
        let this_for_err = Arc::clone(self);
        let client_for_ok = client.clone();

        let callback = rpc_callback(
            move |resp| this_for_ok.on_success(client_for_ok.clone(), resp),
            move |err| this_for_err.on_failure(err),
        );

        let request_id = client.send_rpc(self.content.clone(), callback);

        let should_remove = {
            let mut cb = self.callbacks.lock();
            if self.timed_out.load(Ordering::Acquire) {
                true
            } else {
                cb.sent_request = Some((client.clone(), request_id));
                false
            }
        };
        if should_remove {
            client.remove_rpc_request(request_id);
        }
        Ok(())
    }
}

/// Outbound message queued in an [`Outbox`].
#[derive(Debug)]
pub enum OutboxMessage {
    OneWay(OneWayOutboxMessage),
    Rpc(Arc<RpcOutboxMessage>),
}

impl OutboxMessage {
    fn send_with(&self, client: &TransportClient) -> Result<()> {
        match self {
            Self::OneWay(m) => m.send_with(client),
            Self::Rpc(m) => m.send_with(client),
        }
    }

    fn on_failure(&self, err: CelebornError) {
        match self {
            Self::OneWay(m) => m.on_failure(err),
            Self::Rpc(m) => m.on_failure(err),
        }
    }
}

#[derive(Debug, Clone)]
enum StopCauseKind {
    RpcEnvStopped,
    OutboxStopped,
    Network(String),
}

impl StopCauseKind {
    fn to_error(&self) -> CelebornError {
        match self {
            Self::RpcEnvStopped => CelebornError::RpcEnvStopped,
            Self::OutboxStopped => CelebornError::OutboxStopped,
            Self::Network(msg) => CelebornError::celeborn_io(msg.clone()),
        }
    }

    fn from_error(err: &CelebornError) -> Self {
        match err {
            CelebornError::RpcEnvStopped => Self::RpcEnvStopped,
            CelebornError::OutboxStopped => Self::OutboxStopped,
            other => Self::Network(other.to_string()),
        }
    }
}

struct OutboxState {
    messages: VecDeque<OutboxMessage>,
    client: Option<TransportClient>,
    connecting: bool,
    connect_handle: Option<JoinHandle<()>>,
    draining: bool,
    stopped: bool,
    stop_cause: Option<StopCauseKind>,
}

enum LaunchOutcome {
    Launched,
    Failed {
        env: Option<Arc<NettyRpcEnv>>,
        cause: StopCauseKind,
        pending: Vec<OutboxMessage>,
    },
}

/// Per-peer batched outbound queue managing lazy async connection establishment and ordered
/// message draining for a single remote [`RpcAddress`].
///
/// Mirrors `org.apache.celeborn.common.rpc.netty.Outbox`.
pub struct Outbox {
    env: Weak<NettyRpcEnv>,
    address: RpcAddress,
    max_capacity: usize,
    state: Mutex<OutboxState>,
}

impl fmt::Debug for Outbox {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.state.lock();
        f.debug_struct("Outbox")
            .field("address", &self.address)
            .field("queued", &state.messages.len())
            .field("connecting", &state.connecting)
            .field("draining", &state.draining)
            .field("stopped", &state.stopped)
            .finish()
    }
}

impl Outbox {
    /// Creates a new [`Outbox`] bound to `address`.
    pub fn new(env: Weak<NettyRpcEnv>, address: RpcAddress) -> Arc<Self> {
        Self::with_capacity(env, address, DEFAULT_MAX_OUTBOX_CAPACITY)
    }

    /// Creates a new [`Outbox`] with an explicit bounded queue capacity.
    pub fn with_capacity(
        env: Weak<NettyRpcEnv>,
        address: RpcAddress,
        max_capacity: usize,
    ) -> Arc<Self> {
        Arc::new(Self {
            env,
            address,
            max_capacity: max_capacity.max(1),
            state: Mutex::new(OutboxState {
                messages: VecDeque::new(),
                client: None,
                connecting: false,
                connect_handle: None,
                draining: false,
                stopped: false,
                stop_cause: None,
            }),
        })
    }

    /// Returns the target remote [`RpcAddress`].
    #[inline]
    pub fn address(&self) -> &RpcAddress {
        &self.address
    }

    /// Returns `true` if this outbox has been stopped.
    #[inline]
    pub fn is_stopped(&self) -> bool {
        self.state.lock().stopped
    }

    /// Returns the number of queued messages awaiting transmission.
    #[inline]
    pub fn queued_len(&self) -> usize {
        self.state.lock().messages.len()
    }

    /// Queues `message` for asynchronous delivery (establishing a connection on demand) or fails
    /// immediately if the outbox is stopped or full.
    pub fn send(self: &Arc<Self>, message: OutboxMessage) {
        let immediate_error = {
            let mut state = self.state.lock();
            if state.stopped {
                let err = state
                    .stop_cause
                    .as_ref()
                    .map(StopCauseKind::to_error)
                    .unwrap_or(CelebornError::OutboxStopped);
                Some((message, err))
            } else if state.messages.len() >= self.max_capacity {
                let err = CelebornError::celeborn_io(format!(
                    "Outbox queue for {} is full (capacity {})",
                    self.address, self.max_capacity
                ));
                Some((message, err))
            } else {
                state.messages.push_back(message);
                None
            }
        };

        if let Some((msg, err)) = immediate_error {
            msg.on_failure(err);
        } else {
            self.drain_outbox();
        }
    }

    fn drain_outbox(self: &Arc<Self>) {
        enum DrainAction {
            Return,
            Send(OutboxMessage, TransportClient),
            FailConnect {
                env: Option<Arc<NettyRpcEnv>>,
                cause: StopCauseKind,
                pending: Vec<OutboxMessage>,
            },
        }

        let action = {
            let mut state = self.state.lock();
            if state.stopped || state.connecting || state.draining || state.messages.is_empty() {
                DrainAction::Return
            } else {
                let client_active = state
                    .client
                    .as_ref()
                    .is_some_and(TransportClient::is_active);
                if !client_active {
                    state.client = None;
                    match self.launch_connect_task_locked(&mut state) {
                        LaunchOutcome::Launched => DrainAction::Return,
                        LaunchOutcome::Failed {
                            env,
                            cause,
                            pending,
                        } => DrainAction::FailConnect {
                            env,
                            cause,
                            pending,
                        },
                    }
                } else {
                    match state.messages.pop_front() {
                        Some(msg) => {
                            let client = state.client.clone().expect("checked active");
                            state.draining = true;
                            DrainAction::Send(msg, client)
                        }
                        None => DrainAction::Return,
                    }
                }
            }
        };

        let (mut message, mut active_client) = match action {
            DrainAction::Return => return,
            DrainAction::FailConnect {
                env,
                cause,
                pending,
            } => {
                if let Some(env) = env {
                    env.remove_outbox_if_same(&self.address, self);
                }
                for msg in pending {
                    msg.on_failure(cause.to_error());
                }
                return;
            }
            DrainAction::Send(msg, client) => (msg, client),
        };

        loop {
            if let Err(err) = message.send_with(&active_client) {
                message.on_failure(CelebornError::celeborn_io(err.to_string()));
                self.handle_network_failure(err);
                return;
            }

            let next = {
                let mut state = self.state.lock();
                if state.stopped {
                    state.draining = false;
                    return;
                }
                match state.messages.pop_front() {
                    Some(m) => {
                        let Some(c) = state.client.clone() else {
                            state.messages.push_front(m);
                            state.draining = false;
                            return;
                        };
                        Some((m, c))
                    }
                    None => {
                        state.draining = false;
                        None
                    }
                }
            };

            match next {
                Some((m, c)) => {
                    message = m;
                    active_client = c;
                }
                None => return,
            }
        }
    }

    fn launch_connect_task_locked(self: &Arc<Self>, state: &mut OutboxState) -> LaunchOutcome {
        let Some(env) = self.env.upgrade() else {
            state.stopped = true;
            state.draining = false;
            let cause = StopCauseKind::RpcEnvStopped;
            state.stop_cause = Some(cause.clone());
            let pending: Vec<OutboxMessage> = state.messages.drain(..).collect();
            return LaunchOutcome::Failed {
                env: None,
                cause,
                pending,
            };
        };

        let Some(handle) = env.runtime_handle() else {
            state.stopped = true;
            state.draining = false;
            let err = CelebornError::celeborn_io(format!(
                "No Tokio runtime available to connect Outbox to {}",
                self.address
            ));
            let cause = StopCauseKind::from_error(&err);
            state.stop_cause = Some(cause.clone());
            let pending: Vec<OutboxMessage> = state.messages.drain(..).collect();
            return LaunchOutcome::Failed {
                env: Some(env),
                cause,
                pending,
            };
        };

        state.connecting = true;
        let outbox = Arc::clone(self);
        let address = self.address.clone();

        let join = handle.spawn(async move {
            match env.create_client(&address).await {
                Ok(client) => {
                    {
                        let mut st = outbox.state.lock();
                        st.connecting = false;
                        st.connect_handle = None;
                        if st.stopped {
                            // Do not close pooled client; just drop our handle.
                            st.client = None;
                            return;
                        }
                        st.client = Some(client);
                    }
                    outbox.drain_outbox();
                }
                Err(err) => {
                    {
                        let mut st = outbox.state.lock();
                        st.connecting = false;
                        st.connect_handle = None;
                    }
                    outbox.handle_network_failure(err);
                }
            }
        });
        state.connect_handle = Some(join);
        LaunchOutcome::Launched
    }

    fn handle_network_failure(self: &Arc<Self>, err: CelebornError) {
        let cause_kind = StopCauseKind::from_error(&err);
        let pending = {
            let mut state = self.state.lock();
            if state.stopped {
                return;
            }
            state.stopped = true;
            state.draining = false;
            state.stop_cause = Some(cause_kind.clone());
            state.client = None;
            state.messages.drain(..).collect::<Vec<_>>()
        };

        if let Some(env) = self.env.upgrade() {
            env.remove_outbox_if_same(&self.address, self);
        }

        for msg in pending {
            msg.on_failure(cause_kind.to_error());
        }
    }

    /// Stops this outbox with the default terminal cause (`RpcEnvStopped` when the owning
    /// environment is stopped, `OutboxStopped` otherwise).
    pub fn stop_default(&self) {
        let cause = match self.env.upgrade() {
            Some(env) if env.is_stopped() => CelebornError::RpcEnvStopped,
            None => CelebornError::RpcEnvStopped,
            Some(_) => CelebornError::OutboxStopped,
        };
        self.stop(cause);
    }

    /// Stops this outbox, aborts any in-flight connect task, and notifies all remaining queued
    /// messages with `cause`.
    pub fn stop(&self, cause: CelebornError) {
        let cause_kind = StopCauseKind::from_error(&cause);
        let pending = {
            let mut state = self.state.lock();
            if state.stopped {
                return;
            }
            state.stopped = true;
            state.draining = false;
            state.connecting = false;
            state.stop_cause = Some(cause_kind.clone());
            if let Some(handle) = state.connect_handle.take() {
                handle.abort();
            }
            state.client = None;
            state.messages.drain(..).collect::<Vec<_>>()
        };

        for msg in pending {
            msg.on_failure(cause_kind.to_error());
        }
    }
}

// ============================================================================
// NettyRpcEndpointRef
// ============================================================================

/// Concrete [`RpcEndpointRef`] backed by [`NettyRpcEnv`].
///
/// Mirrors `org.apache.celeborn.common.rpc.netty.NettyRpcEndpointRef`.
pub struct NettyRpcEndpointRef {
    conf: CelebornConf,
    endpoint_address: RpcEndpointAddress,
    netty_env: Weak<NettyRpcEnv>,
    client: RwLock<Option<TransportClient>>,
}

impl fmt::Debug for NettyRpcEndpointRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NettyRpcEndpointRef")
            .field("endpoint_address", &self.endpoint_address)
            .field("has_client", &self.client.read().is_some())
            .finish()
    }
}

impl fmt::Display for NettyRpcEndpointRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "NettyRpcEndpointRef({})", self.endpoint_address)
    }
}

impl PartialEq for NettyRpcEndpointRef {
    fn eq(&self, other: &Self) -> bool {
        self.endpoint_address == other.endpoint_address
    }
}

impl Eq for NettyRpcEndpointRef {}

impl NettyRpcEndpointRef {
    /// Creates a new [`NettyRpcEndpointRef`].
    pub fn new(
        conf: CelebornConf,
        endpoint_address: RpcEndpointAddress,
        netty_env: Weak<NettyRpcEnv>,
    ) -> Self {
        Self {
            conf,
            endpoint_address,
            netty_env,
            client: RwLock::new(None),
        }
    }

    /// Associates a reverse [`TransportClient`] connection with this endpoint reference
    /// (used for client-only endpoints that do not listen on a TCP port).
    pub fn set_client(&self, client: TransportClient) {
        *self.client.write() = Some(client);
    }

    /// Returns the attached [`TransportClient`], if any.
    pub fn client(&self) -> Option<TransportClient> {
        self.client.read().clone()
    }

    fn upgrade_env(&self) -> Result<Arc<NettyRpcEnv>> {
        self.netty_env.upgrade().ok_or(CelebornError::RpcEnvStopped)
    }
}

impl RpcEndpointRef for NettyRpcEndpointRef {
    fn address(&self) -> Option<RpcAddress> {
        self.endpoint_address.rpc_address.clone()
    }

    fn name(&self) -> &str {
        &self.endpoint_address.name
    }

    fn endpoint_address(&self) -> RpcEndpointAddress {
        self.endpoint_address.clone()
    }

    fn default_ask_timeout(&self) -> RpcTimeout {
        self.conf
            .rpc_ask_timeout()
            .unwrap_or_else(|_| RpcTimeout::from_secs(240, "celeborn.rpc.askTimeout"))
    }

    fn default_retry_wait_ms(&self) -> u64 {
        self.conf.rpc_retry_wait().unwrap_or(3000).max(0) as u64
    }

    fn send(&self, message: RpcWireMessage) -> Result<()> {
        let env = self.upgrade_env()?;
        env.send_request(self, message)
    }

    fn ask_with_timeout(
        &self,
        message: RpcWireMessage,
        timeout: RpcTimeout,
    ) -> BoxFuture<'_, Result<RpcWireMessage>> {
        Box::pin(async move {
            let env = self.upgrade_env()?;
            env.ask_request(self, message, timeout).await
        })
    }
}

// ============================================================================
// NettyRpcHandler (Transport Server BaseMessageHandler)
// ============================================================================

struct NettyRpcHandler {
    env: OnceLock<Weak<NettyRpcEnv>>,
    remote_addresses: DashMap<RpcAddress, RpcAddress>,
}

impl NettyRpcHandler {
    fn new() -> Self {
        Self {
            env: OnceLock::new(),
            remote_addresses: DashMap::new(),
        }
    }

    fn attach_env(&self, env: Weak<NettyRpcEnv>) {
        let _ = self.env.set(env);
    }

    fn upgrade_env(&self) -> Option<Arc<NettyRpcEnv>> {
        self.env.get().and_then(Weak::upgrade)
    }

    fn internal_receive(
        &self,
        env: &NettyRpcEnv,
        client: &TransportClient,
        body: Bytes,
    ) -> Result<RequestMessage> {
        let client_addr = client.socket_address().map(RpcAddress::from_socket_addr);
        let mut request_msg =
            RequestMessage::deserialize_with_client(body, &env.serializer, client.clone())?;

        if request_msg.sender_address.is_none() {
            request_msg.sender_address = client_addr;
        } else if let (Some(ca), Some(remote_env_addr)) =
            (client_addr, request_msg.sender_address.clone())
        {
            use dashmap::mapref::entry::Entry;
            if let Entry::Vacant(vacant) = self.remote_addresses.entry(ca) {
                vacant.insert(remote_env_addr.clone());
                env.dispatcher
                    .post_to_all(InboxMessage::RemoteProcessConnected(remote_env_addr));
            }
        }
        Ok(request_msg)
    }
}

impl BaseMessageHandler for NettyRpcHandler {
    fn receive(&self, client: &TransportClient, msg: TransportRequestMessage) -> Result<()> {
        let Some(env) = self.upgrade_env() else {
            return Err(CelebornError::RpcEnvStopped);
        };
        let Some(body_buf) = msg.body() else {
            return Err(CelebornError::celeborn(format!(
                "Unexpected transport frame without body in NettyRpcHandler: {:?}",
                msg.msg_type()
            )));
        };
        let body_bytes = body_buf.to_bytes().map_err(|e| {
            CelebornError::celeborn_io(format!("Failed reading one-way RPC body: {e}"))
        })?;
        match self.internal_receive(&env, client, body_bytes) {
            Ok(req) => {
                if let Err(err) = env.dispatcher.post_one_way_message(req) {
                    error!(
                        error = %err,
                        "Error while dispatching one-way message in NettyRpcHandler"
                    );
                }
            }
            Err(err) => {
                error!(
                    error = %err,
                    "Error while invoking NettyRpcHandler#receive() for one-way message"
                );
            }
        }
        Ok(())
    }

    fn receive_with_callback(
        &self,
        client: &TransportClient,
        msg: TransportRequestMessage,
        callback: Arc<dyn RpcResponseCallback>,
    ) -> Result<()> {
        let Some(env) = self.upgrade_env() else {
            callback.on_failure(CelebornError::RpcEnvStopped);
            return Ok(());
        };
        let request_id = match &msg {
            TransportRequestMessage::RpcRequest(r) => Some(r.request_id),
            _ => None,
        };
        let Some(body_buf) = msg.body() else {
            callback.on_failure(CelebornError::celeborn(format!(
                "Unexpected transport frame without body in NettyRpcHandler: {:?}",
                msg.msg_type()
            )));
            return Ok(());
        };
        let body_bytes = match body_buf.to_bytes() {
            Ok(b) => b,
            Err(e) => {
                callback.on_failure(CelebornError::celeborn_io(format!(
                    "Failed reading RPC request body: {e}"
                )));
                return Ok(());
            }
        };

        match self.internal_receive(&env, client, body_bytes) {
            Ok(req) => {
                env.dispatcher
                    .post_remote_message(req, callback, client.clone());
            }
            Err(err) => {
                error!(
                    request_id = ?request_id,
                    error = %err,
                    "Error while invoking NettyRpcHandler#receive() on RPC"
                );
                callback.on_failure(err);
            }
        }
        Ok(())
    }

    fn check_registered(&self) -> bool {
        self.upgrade_env()
            .map(|env| env.check_registered())
            .unwrap_or(false)
    }

    fn channel_active(&self, client: &TransportClient) {
        let Some(env) = self.upgrade_env() else {
            return;
        };
        if let Some(addr) = client.socket_address() {
            let client_addr = RpcAddress::from_socket_addr(addr);
            env.dispatcher
                .post_to_all(InboxMessage::RemoteProcessConnected(client_addr));
        }
    }

    fn channel_inactive(&self, client: &TransportClient) {
        let Some(env) = self.upgrade_env() else {
            return;
        };
        if let Some(addr) = client.socket_address() {
            let client_addr = RpcAddress::from_socket_addr(addr);
            env.remove_outbox(&client_addr);
            env.dispatcher
                .post_to_all(InboxMessage::RemoteProcessDisconnected(client_addr.clone()));
            if let Some((_, remote_env_addr)) = self.remote_addresses.remove(&client_addr) {
                env.dispatcher
                    .post_to_all(InboxMessage::RemoteProcessDisconnected(remote_env_addr));
            }
        }
    }

    fn exception_caught(&self, cause: &str, client: &TransportClient) {
        let Some(env) = self.upgrade_env() else {
            return;
        };
        if let Some(addr) = client.socket_address() {
            let client_addr = RpcAddress::from_socket_addr(addr);
            env.dispatcher
                .post_to_all(InboxMessage::RemoteProcessConnectionError {
                    cause: cause.to_string(),
                    remote_address: client_addr.clone(),
                });
            if let Some(remote_env_addr) = self
                .remote_addresses
                .get(&client_addr)
                .map(|r| r.value().clone())
            {
                env.dispatcher
                    .post_to_all(InboxMessage::RemoteProcessConnectionError {
                        cause: cause.to_string(),
                        remote_address: remote_env_addr,
                    });
            }
        } else {
            error!(cause, "Exception before connecting to the client");
        }
    }
}

// ============================================================================
// NettyRpcEnv & NettyRpcEnvFactory
// ============================================================================

/// Control-plane Netty-wire-compatible [`RpcEnv`] running over `celeborn-transport`'s async Tokio
/// TCP/TLS/SASL stack.
///
/// Mirrors `org.apache.celeborn.common.rpc.netty.NettyRpcEnv`.
pub struct NettyRpcEnv {
    config: RpcEnvConfig,
    transport_conf: TransportConf,
    serializer: JavaSerializer,
    rpc_source: Arc<RpcSource>,
    dispatcher: Arc<Dispatcher>,
    transport_context: TransportContext,
    client_factory: TransportClientFactory,
    server: RwLock<Option<TransportServer>>,
    address: RwLock<Option<RpcAddress>>,
    worker_endpoint: RwLock<Option<Arc<dyn RpcEndpoint>>>,
    outboxes: DashMap<RpcAddress, Arc<Outbox>>,
    stopped: AtomicBool,
    runtime_handle: OnceLock<tokio::runtime::Handle>,
    self_weak: OnceLock<Weak<NettyRpcEnv>>,
}

impl fmt::Debug for NettyRpcEnv {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NettyRpcEnv")
            .field("name", &self.config.name)
            .field("address", &self.address())
            .field("stopped", &self.is_stopped())
            .field("outboxes", &self.outboxes.len())
            .finish()
    }
}

impl NettyRpcEnv {
    /// Constructs a new [`NettyRpcEnv`] (client-ready; call [`Self::start_server`] to bind a
    /// listening TCP/TLS socket and register `endpoint-verifier`, or use [`Self::create`]).
    pub fn new(config: RpcEnvConfig) -> Result<Arc<Self>> {
        let io_threads = config
            .conf
            .rpc_io_threads()?
            .map(|v| v.max(0) as usize)
            .unwrap_or(config.num_usable_cores);
        let transport_conf =
            TransportConf::from_celeborn_conf(&config.conf, &config.transport_module, io_threads)?;
        let serializer = JavaSerializer::from_conf(&config.conf);
        let rpc_source = Arc::new(RpcSource::new(&config.conf, &config.role));

        let dispatcher = Dispatcher::new(
            config.conf.clone(),
            serializer.clone(),
            Arc::clone(&rpc_source),
            &config.name,
            config.num_usable_cores,
        );

        let rpc_handler = Arc::new(NettyRpcHandler::new());
        let transport_context =
            TransportContext::builder(transport_conf.clone(), rpc_handler.clone())
                .close_idle_connections(false)
                .enable_heartbeat(false)
                .source_opt(config.source.clone())
                .build()?;

        let client_bootstraps = create_client_bootstraps(&config, &transport_conf);
        let client_factory = transport_context.create_client_factory(client_bootstraps)?;

        let env = Arc::new(Self {
            config,
            transport_conf,
            serializer,
            rpc_source,
            dispatcher,
            transport_context,
            client_factory,
            server: RwLock::new(None),
            address: RwLock::new(None),
            worker_endpoint: RwLock::new(None),
            outboxes: DashMap::new(),
            stopped: AtomicBool::new(false),
            runtime_handle: OnceLock::new(),
            self_weak: OnceLock::new(),
        });

        let weak = Arc::downgrade(&env);
        let _ = env.self_weak.set(weak.clone());
        rpc_handler.attach_env(weak);
        env.capture_runtime_handle();

        Ok(env)
    }

    /// Creates and starts a listening [`NettyRpcEnv`] using [`Utils::start_service_on_port_async`]
    /// port retry semantics, matching `NettyRpcEnvFactory.create`.
    pub async fn create(config: RpcEnvConfig) -> Result<Arc<Self>> {
        let start_port = u16::try_from(config.port).map_err(|_| {
            CelebornError::invalid_config(format!(
                "Invalid port {} for RpcEnv '{}'",
                config.port, config.name
            ))
        })?;
        let conf = config.conf.clone();
        let service_name = config.name.clone();
        let bind_address = config.bind_address.clone();
        let advertise_address = config.advertise_address.clone();
        let bind_wildcard = conf.bind_wildcard_address().unwrap_or(false);

        let env = Self::new(config)?;
        let env_for_bind = Arc::clone(&env);
        let service_name_for_bind = service_name.clone();

        let bind_result = Utils::start_service_on_port_async(
            start_port,
            &conf,
            &service_name,
            move |try_port| {
                let env_ref = Arc::clone(&env_for_bind);
                let bind_addr = bind_address.clone();
                let adv_addr = advertise_address.clone();
                let svc_name = service_name_for_bind.clone();
                async move {
                    if bind_wildcard {
                        info!(
                            "Starting RPC Server [{}] on wildcard address with port {}, and advertised endpoint {}:{}",
                            svc_name, try_port, adv_addr, try_port
                        );
                    } else {
                        info!(
                            "Starting RPC Server [{}] on {:?}:{} with advertised endpoint {}:{}",
                            svc_name, bind_addr, try_port, adv_addr, try_port
                        );
                    }
                    match env_ref.start_server(bind_addr.as_deref(), try_port).await {
                        Ok(bound_port) => Ok(((), bound_port)),
                        Err(err) => Err(celeborn_error_to_bind_io_error(err)),
                    }
                }
            },
        )
        .await;

        if let Err(err) = bind_result {
            env.shutdown();
            return Err(err);
        }

        Ok(env)
    }

    /// Binds the underlying [`TransportServer`] and registers [`RpcEndpointVerifier`] under
    /// `"endpoint-verifier"`.
    pub async fn start_server(&self, bind_address: Option<&str>, port: u16) -> Result<u16> {
        if self.is_stopped() {
            return Err(CelebornError::RpcEnvStopped);
        }
        self.capture_runtime_handle();
        let server_bootstraps = create_server_bootstraps(&self.config, &self.transport_conf);
        let server = self
            .transport_context
            .create_server(bind_address, port, server_bootstraps)
            .await?;
        let bound_port = server.port();

        let adv_host = if !self.config.advertise_address.is_empty() {
            self.config.advertise_address.clone()
        } else {
            bind_address.unwrap_or("127.0.0.1").to_string()
        };
        let listen_addr = RpcAddress::new(adv_host, i32::from(bound_port));

        *self.server.write() = Some(server);
        *self.address.write() = Some(listen_addr);

        // Register built-in endpoint-verifier once server is listening.
        let weak_self = self.weak_self();
        let verifier = Arc::new(RpcEndpointVerifier::new(
            weak_self,
            Arc::downgrade(&self.dispatcher),
        ));
        let verifier_ref = self.create_endpoint_ref(RpcEndpointAddress::new(
            self.address(),
            RpcEndpointVerifier::NAME,
        ));
        self.dispatcher
            .register_rpc_endpoint(RpcEndpointVerifier::NAME, verifier, verifier_ref)?;

        Ok(bound_port)
    }

    fn weak_self(&self) -> Weak<NettyRpcEnv> {
        self.self_weak.get().cloned().unwrap_or_default()
    }

    fn runtime_handle(&self) -> Option<tokio::runtime::Handle> {
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let _ = self.runtime_handle.set(handle.clone());
            return Some(handle);
        }
        self.runtime_handle.get().cloned()
    }

    fn capture_runtime_handle(&self) {
        if let Some(handle) = self.runtime_handle() {
            self.dispatcher.ensure_workers_started_with_handle(&handle);
        }
    }

    /// Returns the [`RpcEnvConfig`] used to create this environment.
    #[inline]
    pub fn config(&self) -> &RpcEnvConfig {
        &self.config
    }

    /// Returns the [`CelebornConf`] backing this environment.
    #[inline]
    pub fn conf(&self) -> &CelebornConf {
        &self.config.conf
    }

    /// Returns the module-scoped [`TransportConf`].
    #[inline]
    pub fn transport_conf(&self) -> &TransportConf {
        &self.transport_conf
    }

    /// Returns the underlying [`TransportContext`].
    #[inline]
    pub fn transport_context(&self) -> &TransportContext {
        &self.transport_context
    }

    /// Returns the underlying [`TransportClientFactory`].
    #[inline]
    pub fn client_factory(&self) -> &TransportClientFactory {
        &self.client_factory
    }

    /// Returns the message [`Dispatcher`].
    #[inline]
    pub fn dispatcher(&self) -> &Arc<Dispatcher> {
        &self.dispatcher
    }

    /// Returns the allow-listed [`JavaSerializer`].
    #[inline]
    pub fn serializer(&self) -> &JavaSerializer {
        &self.serializer
    }

    /// Returns `true` if [`RpcEnv::shutdown`] has been invoked.
    #[inline]
    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }

    /// Returns the actual bound TCP port, or `None` if no server has been started.
    pub fn bound_port(&self) -> Option<u16> {
        self.server.read().as_ref().map(TransportServer::port)
    }

    /// Checks whether the registered worker endpoint (if any) has completed registration.
    pub fn check_registered(&self) -> bool {
        match self.worker_endpoint.read().as_ref() {
            None => true,
            Some(worker) => worker.check_registered(),
        }
    }

    /// Creates a [`NettyRpcEndpointRef`] pointing at `addr` without performing remote verification.
    pub fn create_endpoint_ref(&self, addr: RpcEndpointAddress) -> Arc<NettyRpcEndpointRef> {
        Arc::new(NettyRpcEndpointRef::new(
            self.config.conf.clone(),
            addr,
            self.weak_self(),
        ))
    }

    /// Registers an [`RpcEndpoint`] under `name` and returns its concrete [`NettyRpcEndpointRef`].
    pub fn register_endpoint(
        &self,
        name: &str,
        endpoint: Arc<dyn RpcEndpoint>,
    ) -> Result<Arc<NettyRpcEndpointRef>> {
        self.capture_runtime_handle();
        if name == RpcNameConstants::WORKER_EP || name == RpcNameConstants::WORKER_INTERNAL_EP {
            *self.worker_endpoint.write() = Some(Arc::clone(&endpoint));
        }
        let addr = RpcEndpointAddress::new(self.address(), name);
        let endpoint_ref = self.create_endpoint_ref(addr);
        self.dispatcher
            .register_rpc_endpoint(name, endpoint, endpoint_ref)
    }

    /// Establishes or reuses a pooled [`TransportClient`] connected to `address`.
    pub async fn create_client(&self, address: &RpcAddress) -> Result<TransportClient> {
        self.capture_runtime_handle();
        let port = address.port_u16()?;
        self.client_factory.create_client(&address.host, port).await
    }

    /// Removes and stops the [`Outbox`] for `address`, if present.
    pub fn remove_outbox(&self, address: &RpcAddress) {
        if let Some((_, outbox)) = self.outboxes.remove(address) {
            outbox.stop_default();
        }
    }

    fn remove_outbox_if_same(&self, address: &RpcAddress, expected: &Arc<Outbox>) {
        self.outboxes
            .remove_if(address, |_, current| Arc::ptr_eq(current, expected));
    }

    fn post_to_outbox(&self, receiver: &NettyRpcEndpointRef, message: OutboxMessage) -> Result<()> {
        if let Some(client) = receiver.client() {
            if client.is_active() {
                if let Err(err) = message.send_with(&client) {
                    message.on_failure(err);
                }
                return Ok(());
            }
        }

        let Some(target_addr) = receiver.address() else {
            let err = CelebornError::invalid_config(
                "Cannot send message to client endpoint with no listen address.",
            );
            message.on_failure(CelebornError::invalid_config(err.to_string()));
            return Err(err);
        };

        let target_outbox = {
            let candidate = self
                .outboxes
                .entry(target_addr.clone())
                .or_insert_with(|| Outbox::new(self.weak_self(), target_addr.clone()))
                .value()
                .clone();
            if candidate.is_stopped() && !self.is_stopped() {
                self.remove_outbox_if_same(&target_addr, &candidate);
                self.outboxes
                    .entry(target_addr.clone())
                    .or_insert_with(|| Outbox::new(self.weak_self(), target_addr.clone()))
                    .value()
                    .clone()
            } else {
                candidate
            }
        };

        if self.is_stopped() {
            self.remove_outbox_if_same(&target_addr, &target_outbox);
            target_outbox.stop(CelebornError::RpcEnvStopped);
            message.on_failure(CelebornError::RpcEnvStopped);
            return Err(CelebornError::RpcEnvStopped);
        }

        target_outbox.send(message);
        Ok(())
    }

    /// Sends a one-way [`RpcWireMessage`] to `receiver`.
    pub fn send_request(
        &self,
        receiver: &NettyRpcEndpointRef,
        content: RpcWireMessage,
    ) -> Result<()> {
        self.capture_runtime_handle();
        let local_addr = self.address();
        let remote_addr = receiver.address();
        let req = RequestMessage::new(local_addr.clone(), receiver.endpoint_address(), content);

        if is_same_local_address(remote_addr.as_ref(), local_addr.as_ref()) {
            match self.dispatcher.post_one_way_message(req) {
                Ok(()) => Ok(()),
                Err(CelebornError::RpcEnvStopped) => {
                    debug!("One-way local message dropped because RpcEnv is stopped");
                    Ok(())
                }
                Err(err) => Err(err),
            }
        } else {
            let bytes = req.serialize(&self.serializer)?;
            self.post_to_outbox(
                receiver,
                OutboxMessage::OneWay(OneWayOutboxMessage::new(bytes)),
            )
        }
    }

    /// Sends a request-reply [`RpcWireMessage`] to `receiver` and awaits the response within
    /// `timeout`.
    pub async fn ask_request(
        &self,
        receiver: &NettyRpcEndpointRef,
        content: RpcWireMessage,
        timeout: RpcTimeout,
    ) -> Result<RpcWireMessage> {
        self.capture_runtime_handle();
        let local_addr = self.address();
        let remote_addr = receiver.address();
        let addr_display = remote_addr
            .as_ref()
            .map(ToString::to_string)
            .unwrap_or_else(|| receiver.endpoint_address().to_string());
        let req = RequestMessage::new(local_addr.clone(), receiver.endpoint_address(), content);

        let (rx, remote_outbox_msg): (
            oneshot::Receiver<Result<RpcWireMessage>>,
            Option<Arc<RpcOutboxMessage>>,
        ) = if is_same_local_address(remote_addr.as_ref(), local_addr.as_ref()) {
            let (ctx, rx) = LocalNettyRpcCallContext::pair(req.sender_address.clone());
            self.dispatcher.post_local_message(req, ctx);
            (rx, None)
        } else {
            let bytes = req.serialize(&self.serializer)?;
            let (tx, rx) = oneshot::channel::<Result<RpcWireMessage>>();
            let tx_holder = Arc::new(Mutex::new(Some(tx)));
            let tx_ok = Arc::clone(&tx_holder);
            let tx_err = Arc::clone(&tx_holder);
            let serializer = self.serializer.clone();

            let rpc_msg = RpcOutboxMessage::new(
                bytes,
                move |err| {
                    if let Some(tx) = tx_err.lock().take() {
                        let _ = tx.send(Err(err));
                    }
                },
                move |_client, resp_bytes| {
                    let decoded = serializer
                        .deserialize(resp_bytes)
                        .map_err(map_serde_err)
                        .and_then(unwrap_rpc_failure);
                    if let Some(tx) = tx_ok.lock().take() {
                        let _ = tx.send(decoded);
                    }
                },
            );

            self.post_to_outbox(receiver, OutboxMessage::Rpc(Arc::clone(&rpc_msg)))?;
            (rx, Some(rpc_msg))
        };

        // Ensures `rpc_msg.on_timeout()` runs even when an outer timer (such as
        // `RpcTimeout::await_result` in `ask_sync_with_timeout` or `setup_endpoint_ref_by_addr`)
        // or `tokio::select!` drops this future before it completes.
        let mut timeout_guard = RpcOutboxTimeoutGuard::new(remote_outbox_msg);

        let wait_fut = async move {
            match rx.await {
                Ok(res) => res.and_then(unwrap_rpc_failure),
                Err(_) => Err(CelebornError::celeborn(format!(
                    "RPC call to {addr_display} cancelled before reply"
                ))),
            }
        };

        let duration = timeout.duration();
        let result = if duration.is_zero() {
            wait_fut.await
        } else {
            match tokio::time::timeout(duration, wait_fut).await {
                Ok(res) => res,
                Err(_) => {
                    drop(timeout_guard);
                    return Err(timeout.create_timeout_error(
                        format!(
                            "Cannot receive any reply from {} in {:?}",
                            receiver.endpoint_address(),
                            duration
                        ),
                        receiver
                            .address()
                            .map(|a| a.to_string())
                            .unwrap_or_else(|| receiver.endpoint_address().to_string()),
                    ));
                }
            }
        };
        timeout_guard.disarm();
        result
    }

    fn cleanup(&self) {
        if self.stopped.swap(true, Ordering::AcqRel) {
            return;
        }

        let keys: Vec<RpcAddress> = self.outboxes.iter().map(|e| e.key().clone()).collect();
        for addr in keys {
            if let Some((_, outbox)) = self.outboxes.remove(&addr) {
                outbox.stop(CelebornError::RpcEnvStopped);
            }
        }

        self.dispatcher.stop();

        if let Some(server) = self.server.write().take() {
            server.close();
        }
        self.client_factory.close();
        self.transport_context.close();
        self.rpc_source.destroy();
    }
}

impl RpcEnv for NettyRpcEnv {
    fn address(&self) -> Option<RpcAddress> {
        self.address.read().clone()
    }

    fn default_lookup_timeout(&self) -> RpcTimeout {
        self.config
            .conf
            .rpc_lookup_timeout()
            .unwrap_or_else(|_| RpcTimeout::from_secs(30, "celeborn.rpc.lookupTimeout"))
    }

    fn default_retry_wait_ms(&self) -> u64 {
        self.config.conf.rpc_retry_wait().unwrap_or(3000).max(0) as u64
    }

    fn endpoint_ref(&self, name: &str) -> Option<Arc<dyn RpcEndpointRef>> {
        self.dispatcher
            .get_rpc_endpoint_ref(name)
            .map(|r| r as Arc<dyn RpcEndpointRef>)
    }

    fn setup_endpoint(
        &self,
        name: &str,
        endpoint: Arc<dyn RpcEndpoint>,
    ) -> Result<Arc<dyn RpcEndpointRef>> {
        let endpoint_ref = self.register_endpoint(name, endpoint)?;
        Ok(endpoint_ref as Arc<dyn RpcEndpointRef>)
    }

    fn async_setup_endpoint_ref_by_addr(
        &self,
        addr: RpcEndpointAddress,
    ) -> BoxFuture<'_, Result<Arc<dyn RpcEndpointRef>>> {
        Box::pin(async move {
            self.capture_runtime_handle();
            let verifier = self.create_endpoint_ref(RpcEndpointAddress::new(
                addr.rpc_address.clone(),
                RpcEndpointVerifier::NAME,
            ));
            let timeout = self.default_lookup_timeout();
            let reply = verifier
                .ask_with_timeout(
                    RpcWireMessage::CheckExistence(CheckExistence::new(&addr.name)),
                    timeout,
                )
                .await?;
            match reply {
                RpcWireMessage::Boolean(true) => {
                    Ok(self.create_endpoint_ref(addr) as Arc<dyn RpcEndpointRef>)
                }
                RpcWireMessage::Boolean(false) => {
                    Err(CelebornError::rpc_endpoint_not_found(addr.to_string()))
                }
                other => Err(CelebornError::celeborn(format!(
                    "Unexpected reply from {} for {}: {:?}",
                    RpcEndpointVerifier::NAME,
                    addr,
                    other
                ))),
            }
        })
    }

    fn stop(&self, endpoint: &dyn RpcEndpointRef) {
        self.dispatcher.stop_endpoint(endpoint.name());
    }

    fn shutdown(&self) {
        self.cleanup();
    }

    fn await_termination(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.dispatcher.await_termination().await;
        })
    }

    fn rpc_source(&self) -> Arc<RpcSource> {
        Arc::clone(&self.rpc_source)
    }
}

/// [`RpcEnvFactory`] creating [`NettyRpcEnv`] instances.
///
/// Mirrors `org.apache.celeborn.common.rpc.netty.NettyRpcEnvFactory`.
#[derive(Debug, Default, Clone, Copy)]
pub struct NettyRpcEnvFactory;

impl RpcEnvFactory for NettyRpcEnvFactory {
    fn create(&self, config: RpcEnvConfig) -> BoxFuture<'_, Result<Arc<dyn RpcEnv>>> {
        Box::pin(async move {
            let env = NettyRpcEnv::create(config).await?;
            Ok(env as Arc<dyn RpcEnv>)
        })
    }
}

/// Drop guard ensuring an in-flight remote [`RpcOutboxMessage`] is cancelled via
/// [`RpcOutboxMessage::on_timeout`] if the enclosing `ask_request` future is dropped before
/// receiving a reply (for example, when an outer `RpcTimeout::await_result` expires first).
struct RpcOutboxTimeoutGuard {
    rpc_msg: Option<Arc<RpcOutboxMessage>>,
}

impl RpcOutboxTimeoutGuard {
    fn new(rpc_msg: Option<Arc<RpcOutboxMessage>>) -> Self {
        Self { rpc_msg }
    }

    fn disarm(&mut self) {
        self.rpc_msg = None;
    }
}

impl Drop for RpcOutboxTimeoutGuard {
    fn drop(&mut self) {
        if let Some(rpc_msg) = self.rpc_msg.take() {
            rpc_msg.on_timeout();
        }
    }
}

fn is_same_local_address(remote: Option<&RpcAddress>, local: Option<&RpcAddress>) -> bool {
    matches!((remote, local), (Some(r), Some(l)) if r == l)
}

fn unwrap_rpc_failure(msg: RpcWireMessage) -> Result<RpcWireMessage> {
    match msg {
        RpcWireMessage::RpcFailure(t) | RpcWireMessage::Throwable(t) => Err(t.to_celeborn_error()),
        other => Ok(other),
    }
}

fn create_client_bootstraps(
    config: &RpcEnvConfig,
    transport_conf: &TransportConf,
) -> Vec<Arc<dyn TransportClientBootstrap>> {
    let mut bootstraps: Vec<Arc<dyn TransportClientBootstrap>> = Vec::new();
    if let Some(client_sasl) = config
        .security_context
        .as_ref()
        .and_then(|ctx| ctx.client_sasl_context())
    {
        if client_sasl.add_registration_bootstrap() {
            info!(
                app_id = %client_sasl.app_id(),
                "Client SASL registration bootstrap requested; installing SASL client bootstrap"
            );
        } else {
            info!(
                app_id = %client_sasl.app_id(),
                "Add sasl client bootstrap"
            );
        }
        bootstraps.push(Arc::new(SaslClientBootstrap::new(
            transport_conf.clone(),
            client_sasl.app_id().to_string(),
            client_sasl.sasl_credentials().clone(),
        )));
    }
    bootstraps
}

fn create_server_bootstraps(
    config: &RpcEnvConfig,
    transport_conf: &TransportConf,
) -> Vec<Arc<dyn TransportServerBootstrap>> {
    let mut bootstraps: Vec<Arc<dyn TransportServerBootstrap>> = Vec::new();
    if let Some(server_sasl) = config
        .security_context
        .as_ref()
        .and_then(|ctx| ctx.server_sasl_context())
    {
        if server_sasl.add_registration_bootstrap() {
            info!("Server SASL registration bootstrap requested; installing SASL server bootstrap");
        } else {
            info!("Add sasl server bootstrap");
        }
        bootstraps.push(Arc::new(SaslServerBootstrap::new(
            transport_conf.clone(),
            Arc::clone(server_sasl.secret_registry()),
        )));
    }
    bootstraps
}

fn celeborn_error_to_bind_io_error(err: CelebornError) -> io::Error {
    match err {
        CelebornError::Io(io_err) => io_err,
        other => {
            let msg = other.to_string();
            let lower = msg.to_ascii_lowercase();
            if lower.contains("address already in use") || lower.contains("addrinuse") {
                io::Error::new(io::ErrorKind::AddrInUse, msg)
            } else {
                io::Error::other(msg)
            }
        }
    }
}

// ============================================================================
// Unit & Integration Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    use celeborn_proto::domain::TransportModuleConstants;
    use celeborn_proto::pb::MessageType;
    use celeborn_proto::{SerdeVersion, TransportMessage};
    use celeborn_transport::sasl::{SecretRegistry, SecretRegistryImpl};
    use tokio::sync::Notify as AsyncNotify;

    use super::*;
    use crate::rpc_core::{
        ClientSaslContext, RpcSecurityContext, ServerSaslContext, ThreadSafeEndpointWrapper,
    };

    fn test_conf() -> CelebornConf {
        let conf = CelebornConf::new();
        conf.set("celeborn.rpc.dispatcher.numThreads", "4").unwrap();
        conf.set("celeborn.rpc.askTimeout", "5s").unwrap();
        conf.set("celeborn.rpc.lookupTimeout", "5s").unwrap();
        conf.set("celeborn.rpc.retry.wait", "50ms").unwrap();
        conf.set("celeborn.rpc_service.io.maxRetries", "1").unwrap();
        conf.set("celeborn.rpc_service.io.retryWait", "10ms")
            .unwrap();
        conf.set("celeborn.rpc.io.maxRetries", "1").unwrap();
        conf.set("celeborn.rpc.io.retryWait", "10ms").unwrap();
        conf
    }

    fn loopback_config(
        conf: CelebornConf,
        name: &str,
        security: Option<RpcSecurityContext>,
    ) -> RpcEnvConfig {
        RpcEnvConfig::new(
            conf,
            name,
            TransportModuleConstants::RPC_SERVICE_MODULE,
            Some("127.0.0.1".to_string()),
            "127.0.0.1",
            0,
            2,
            "Worker",
            security,
            None,
        )
        .unwrap()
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

    // ---- RequestMessage Wire Framing Tests ----

    #[test]
    fn request_message_v1_exact_java_data_output_stream_wire_layout() {
        let serializer = JavaSerializer::new();
        let sender = RpcAddress::new("10.0.0.1", 9097);
        let receiver = RpcEndpointAddress::from_host_port("10.0.0.2", 9098, "WorkerEndpoint");
        let tm = TransportMessage::new(MessageType::ReserveSlots, Bytes::from_static(b"hello"));
        let msg = RequestMessage::new(
            Some(sender.clone()),
            receiver.clone(),
            RpcWireMessage::TransportMessage(tm.clone()),
        );

        let encoded = msg.serialize(&serializer).unwrap();

        // Manually build expected Java DataOutputStream prefix:
        // writeBoolean(true), writeUTF("10.0.0.1"), writeInt(9097),
        // writeBoolean(true), writeUTF("10.0.0.2"), writeInt(9098),
        // writeUTF("WorkerEndpoint"), then JavaSerializer(TransportMessage).
        let mut expected = BytesMut::new();
        expected.put_u8(1);
        expected.put_u16(8);
        expected.put_slice(b"10.0.0.1");
        expected.put_i32(9097);
        expected.put_u8(1);
        expected.put_u16(8);
        expected.put_slice(b"10.0.0.2");
        expected.put_i32(9098);
        expected.put_u16(14);
        expected.put_slice(b"WorkerEndpoint");
        let body = serializer
            .serialize(&RpcWireMessage::TransportMessage(tm.clone()))
            .unwrap();
        expected.put_slice(&body);

        assert_eq!(encoded, expected.freeze());

        let decoded = RequestMessage::deserialize(encoded, &serializer).unwrap();
        assert_eq!(decoded.sender_address, Some(sender));
        assert_eq!(decoded.receiver, receiver);
        assert_eq!(decoded.content, RpcWireMessage::TransportMessage(tm));
    }

    #[test]
    fn request_message_null_addresses_v2_cpp_framing_and_check_existence() {
        let serializer = JavaSerializer::new();

        // Null sender + null receiver address + V2 (0xFF) C++ TransportMessage
        let v2_tm = TransportMessage::with_version(
            MessageType::RegisterWorker,
            Bytes::from_static(b"\x01\x02\x03"),
            SerdeVersion::V2,
        );
        let msg = RequestMessage::new(
            None,
            RpcEndpointAddress::client_only("ClientEp"),
            RpcWireMessage::TransportMessage(v2_tm.clone()),
        );
        let encoded = msg.serialize(&serializer).unwrap();
        // Verify exact prefix: [0][0][0,8,"ClientEp"][0xFF]...
        assert_eq!(encoded[0], 0);
        assert_eq!(encoded[1], 0);
        assert_eq!(&encoded[2..12], b"\x00\x08ClientEp");
        assert_eq!(encoded[12], 0xFF);

        let decoded = RequestMessage::deserialize(encoded, &serializer).unwrap();
        assert_eq!(decoded.sender_address, None);
        assert_eq!(
            decoded.receiver,
            RpcEndpointAddress::client_only("ClientEp")
        );
        assert_eq!(decoded.content, RpcWireMessage::TransportMessage(v2_tm));

        // CheckExistence with Unicode / NUL in endpoint name (Modified UTF-8)
        let ce = CheckExistence::new("ep-\0-π-😀");
        let ce_msg = RequestMessage::new(
            Some(RpcAddress::new("host-π", 42)),
            RpcEndpointAddress::from_host_port("127.0.0.1", 9097, RpcEndpointVerifier::NAME),
            RpcWireMessage::CheckExistence(ce.clone()),
        );
        let ce_bytes = ce_msg.serialize(&serializer).unwrap();
        let ce_decoded = RequestMessage::deserialize(ce_bytes, &serializer).unwrap();
        assert_eq!(
            ce_decoded.sender_address,
            Some(RpcAddress::new("host-π", 42))
        );
        assert_eq!(ce_decoded.content, RpcWireMessage::CheckExistence(ce));
    }

    #[test]
    fn request_message_rejects_truncated_and_malformed_frames_without_panicking() {
        let serializer = JavaSerializer::new();
        let msg = RequestMessage::new(
            Some(RpcAddress::new("127.0.0.1", 9097)),
            RpcEndpointAddress::from_host_port("127.0.0.1", 9098, "WorkerEndpoint"),
            RpcWireMessage::Boolean(true),
        );
        let full = msg.serialize(&serializer).unwrap();
        for cut in 0..full.len() {
            assert!(
                RequestMessage::deserialize(full.slice(..cut), &serializer).is_err(),
                "expected error for truncated prefix len={cut}"
            );
        }

        // Oversized frame rejected before parsing
        let tiny_serializer =
            JavaSerializer::with_limits(crate::java_serde::DeserializationLimits {
                max_stream_bytes: 8,
                ..Default::default()
            });
        assert!(RequestMessage::deserialize(full, &tiny_serializer).is_err());
    }

    // ---- CallContext Tests ----

    #[tokio::test]
    async fn local_and_remote_call_context_reply_failure_and_auth() {
        // Local context: reply once, duplicate ignored
        let (local, rx) = LocalNettyRpcCallContext::pair(Some(RpcAddress::new("127.0.0.1", 1000)));
        assert_eq!(
            local.sender_address(),
            Some(RpcAddress::new("127.0.0.1", 1000))
        );
        assert_eq!(local.client_id(), None);
        assert!(local.check_auth("any-app").is_ok());
        local.reply(RpcWireMessage::Boolean(true));
        local.reply(RpcWireMessage::Boolean(false));
        assert!(local.is_replied());
        assert_eq!(rx.await.unwrap().unwrap(), RpcWireMessage::Boolean(true));

        // Local context: failure
        let (local_fail, rx_fail) = LocalNettyRpcCallContext::pair(None);
        local_fail.send_failure(CelebornError::celeborn("boom"));
        assert!(rx_fail
            .await
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("boom"));

        // Remote context over in-memory duplex TransportClient: verifies send_failure writes
        // Java-serialized RpcFailure(MasterNotLeaderException) through callback.on_success and
        // preserves client_id for cross-app SASL checks!
        let (c_stream, _s_stream) = tokio::io::duplex(4096);
        let tconf = TransportConf::from_celeborn_conf(
            &test_conf(),
            TransportModuleConstants::RPC_SERVICE_MODULE,
            1,
        )
        .unwrap();
        let transport_client =
            TransportClient::from_stream(c_stream, tconf, None, None, Default::default());
        transport_client
            .try_set_client_id("app-alpha".to_string())
            .unwrap();

        let captured = Arc::new(Mutex::new(Vec::<Bytes>::new()));
        let captured_ok = Arc::clone(&captured);
        let cb = rpc_callback(
            move |bytes| captured_ok.lock().push(bytes),
            |err| panic!("Unexpected transport-level failure: {err}"),
        );
        let serializer = JavaSerializer::new();
        let remote_ctx = RemoteNettyRpcCallContext::new(
            serializer.clone(),
            cb,
            Some(RpcAddress::new("10.0.0.5", 1234)),
            transport_client.clone(),
        );

        assert_eq!(remote_ctx.client_id().as_deref(), Some("app-alpha"));
        assert!(remote_ctx.check_auth("app-alpha").is_ok());
        let auth_err = remote_ctx.check_auth("app-beta").unwrap_err();
        assert_eq!(
            auth_err.to_string(),
            "Client for app-alpha not authorized for application app-beta."
        );

        // Send MasterNotLeader error -> serialized as RpcFailure(MasterNotLeaderException)
        let mnl = CelebornError::master_not_leader("master-1:9097", "master-2:9097");
        remote_ctx.send_failure(mnl);
        // Duplicate ignored
        remote_ctx.reply(RpcWireMessage::Boolean(true));

        let frames = captured.lock().clone();
        assert_eq!(frames.len(), 1);
        let decoded = serializer.deserialize(frames[0].clone()).unwrap();
        match decoded {
            RpcWireMessage::RpcFailure(JavaThrowable::MasterNotLeader { leader_peer, .. }) => {
                assert_eq!(leader_peer, "master-2:9097");
            }
            other => panic!("Expected RpcFailure(MasterNotLeader), got {other:?}"),
        }
        transport_client.close();
    }

    // ---- Inbox Lifecycle, ThreadSafety & Bounded Capacity Tests ----

    struct LifecycleRecordingEndpoint {
        name: String,
        events: Arc<Mutex<Vec<String>>>,
        thread_safe: bool,
        active_now: Arc<AtomicUsize>,
        max_concurrent: Arc<AtomicUsize>,
        gate: Option<Arc<std::sync::Barrier>>,
    }

    impl RpcEndpoint for LifecycleRecordingEndpoint {
        fn endpoint_name(&self) -> Option<&str> {
            Some(&self.name)
        }

        fn is_thread_safe(&self) -> bool {
            self.thread_safe
        }

        fn on_start(&self) {
            self.events.lock().push("on_start".to_string());
        }

        fn on_stop(&self) {
            self.events.lock().push("on_stop".to_string());
        }

        fn receive(&self, message: RpcWireMessage) -> Result<()> {
            let cur = self.active_now.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_concurrent.fetch_max(cur, Ordering::SeqCst);
            if let Some(ref barrier) = self.gate {
                barrier.wait();
            }
            self.events.lock().push(format!("receive:{message:?}"));
            self.active_now.fetch_sub(1, Ordering::SeqCst);
            Ok(())
        }

        fn receive_and_reply(
            &self,
            message: RpcWireMessage,
            context: Arc<dyn RpcCallContext>,
        ) -> Result<()> {
            if let RpcWireMessage::Boolean(false) = message {
                return Err(CelebornError::celeborn("forced-error"));
            }
            if let RpcWireMessage::CheckExistence(CheckExistence { ref name }) = message {
                if name == "PANIC" {
                    panic!("deliberate test panic");
                }
            }
            self.events.lock().push(format!("ask:{message:?}"));
            context.reply(message);
            Ok(())
        }

        fn on_error(&self, cause: &CelebornError) {
            self.events.lock().push(format!("on_error:{cause}"));
        }

        fn on_connected(&self, remote_address: &RpcAddress) {
            self.events
                .lock()
                .push(format!("connected:{remote_address}"));
        }

        fn on_disconnected(&self, remote_address: &RpcAddress) {
            self.events
                .lock()
                .push(format!("disconnected:{remote_address}"));
        }

        fn on_network_error(&self, cause: &CelebornError, remote_address: &RpcAddress) {
            self.events
                .lock()
                .push(format!("net_err:{remote_address}:{cause}"));
        }
    }

    #[tokio::test]
    async fn inbox_enforces_lifecycle_order_bounded_capacity_error_and_panic_containment() {
        let conf = test_conf();
        conf.set("celeborn.rpc.inbox.capacity", "3").unwrap();
        let rpc_source = Arc::new(RpcSource::new(&conf, "Worker"));
        let dispatcher = Dispatcher::new(
            conf.clone(),
            JavaSerializer::new(),
            Arc::clone(&rpc_source),
            "Worker",
            2,
        );

        let events = Arc::new(Mutex::new(Vec::new()));
        let ep = Arc::new(LifecycleRecordingEndpoint {
            name: "bounded-ep".to_string(),
            events: Arc::clone(&events),
            thread_safe: true,
            active_now: Arc::new(AtomicUsize::new(0)),
            max_concurrent: Arc::new(AtomicUsize::new(0)),
            gate: None,
        });
        let tracker = Arc::new(RpcMetricsTracker::new(
            "bounded-ep",
            Arc::clone(&rpc_source),
            &conf,
        ));
        let inbox = Arc::new(Inbox::new("bounded-ep", ep, &conf, tracker));

        // OnStart already occupies slot 1 of capacity 3.
        assert_eq!(inbox.capacity(), 3);
        assert_eq!(inbox.len(), 1);

        // Post 2 more messages -> fills capacity 3.
        let (ctx_err, rx_err) = LocalNettyRpcCallContext::pair(None);
        inbox
            .try_post(InboxMessage::RpcMessage {
                sender_address: None,
                content: RpcWireMessage::Boolean(false),
                context: ctx_err,
            })
            .unwrap();
        let (ctx_panic, rx_panic) = LocalNettyRpcCallContext::pair(None);
        inbox
            .try_post(InboxMessage::RpcMessage {
                sender_address: None,
                content: RpcWireMessage::CheckExistence(CheckExistence::new("PANIC")),
                context: ctx_panic,
            })
            .unwrap();
        assert_eq!(inbox.len(), 3);

        // 4th synchronous post fails with Full!
        let full_err = inbox
            .try_post(InboxMessage::OneWayMessage {
                sender_address: None,
                content: RpcWireMessage::Boolean(true),
            })
            .unwrap_err();
        assert_eq!(
            full_err,
            InboxPostError::Full {
                endpoint_name: "bounded-ep".to_string(),
                capacity: 3
            }
        );

        // Spawn async poster that waits for space until inbox drains.
        let inbox_bg = Arc::clone(&inbox);
        let posted_notify = Arc::new(AsyncNotify::new());
        let posted_notify_bg = Arc::clone(&posted_notify);
        let bg = tokio::spawn(async move {
            inbox_bg
                .post_async(InboxMessage::OneWayMessage {
                    sender_address: None,
                    content: RpcWireMessage::Boolean(true),
                })
                .await
                .unwrap();
            posted_notify_bg.notify_one();
        });

        // Drain initial 3 messages -> wakes bg poster
        inbox.process(&dispatcher).await;
        tokio::time::timeout(Duration::from_secs(2), posted_notify.notified())
            .await
            .expect("post_async should complete once inbox drains");
        bg.await.unwrap();

        // Stop inbox (always appends OnStop) and reject subsequent posts
        inbox.stop();
        assert_eq!(
            inbox.try_post(InboxMessage::OneWayMessage {
                sender_address: None,
                content: RpcWireMessage::Boolean(true),
            }),
            Err(InboxPostError::Stopped)
        );
        assert_eq!(inbox.dropped_count(), 1);

        // Drain remaining message + OnStop
        inbox.process(&dispatcher).await;
        assert!(inbox.is_empty());
        assert_eq!(inbox.num_active_threads(), 0);

        // Verify error & panic replies delivered to callers
        assert!(rx_err
            .await
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("forced-error"));
        assert!(rx_panic
            .await
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("deliberate test panic"));

        // Verify strict lifecycle ordering: on_start first, on_stop last!
        let recorded = events.lock().clone();
        assert_eq!(recorded.first().map(String::as_str), Some("on_start"));
        assert_eq!(recorded.last().map(String::as_str), Some("on_stop"));
        assert!(recorded.iter().any(|e| e.contains("on_error:forced-error")));
        assert!(recorded.iter().any(|e| e.contains("receive:Boolean(true)")));

        dispatcher.stop();
        dispatcher.await_termination().await;
    }

    // ---- Dispatcher & Separate EndpointVerifier Loop Tests ----

    #[tokio::test]
    async fn dispatcher_routes_messages_and_runs_separate_endpoint_verifier_loop() {
        let conf = test_conf();
        conf.set(
            "celeborn.rpc.dispatcher.endpointVerifier.separate.enabled",
            "true",
        )
        .unwrap();
        conf.set("celeborn.test.RpcEndpointVerifier.separate.enabled", "true")
            .unwrap();

        let env = NettyRpcEnv::new(loopback_config(conf, "Worker", None)).unwrap();
        assert!(env.dispatcher().endpoint_verifier_separate());

        // Manually register endpoint-verifier and a test endpoint in client-only mode
        let verifier = Arc::new(RpcEndpointVerifier::new(
            Arc::downgrade(&env),
            Arc::downgrade(env.dispatcher()),
        ));
        env.register_endpoint(RpcEndpointVerifier::NAME, verifier)
            .unwrap();

        let events = Arc::new(Mutex::new(Vec::new()));
        let ep = Arc::new(LifecycleRecordingEndpoint {
            name: "EchoEndpoint".to_string(),
            events: Arc::clone(&events),
            thread_safe: false,
            active_now: Arc::new(AtomicUsize::new(0)),
            max_concurrent: Arc::new(AtomicUsize::new(0)),
            gate: None,
        });
        let ep_ref = env.register_endpoint("EchoEndpoint", ep).unwrap();

        // Duplicate registration fails
        let dup_ep = Arc::new(LifecycleRecordingEndpoint {
            name: "EchoEndpoint".to_string(),
            events: Arc::clone(&events),
            thread_safe: false,
            active_now: Arc::new(AtomicUsize::new(0)),
            max_concurrent: Arc::new(AtomicUsize::new(0)),
            gate: None,
        });
        assert!(env.register_endpoint("EchoEndpoint", dup_ep).is_err());

        // Ask endpoint-verifier locally via Dispatcher::post_local_message
        let (ctx_found, rx_found) = LocalNettyRpcCallContext::pair(None);
        env.dispatcher().post_local_message(
            RequestMessage::new(
                None,
                RpcEndpointAddress::client_only(RpcEndpointVerifier::NAME),
                RpcWireMessage::CheckExistence(CheckExistence::new("EchoEndpoint")),
            ),
            ctx_found,
        );
        assert_eq!(
            rx_found.await.unwrap().unwrap(),
            RpcWireMessage::Boolean(true)
        );
        assert!(
            env.dispatcher()
                .test_process_endpoint_verifier_separate_result(),
            "CheckExistence must execute on dedicated EndpointVerifierMessageLoop"
        );

        // Non-existent endpoint returns Boolean(false)
        let (ctx_missing, rx_missing) = LocalNettyRpcCallContext::pair(None);
        env.dispatcher().post_local_message(
            RequestMessage::new(
                None,
                RpcEndpointAddress::client_only(RpcEndpointVerifier::NAME),
                RpcWireMessage::CheckExistence(CheckExistence::new("NoSuchEndpoint")),
            ),
            ctx_missing,
        );
        assert_eq!(
            rx_missing.await.unwrap().unwrap(),
            RpcWireMessage::Boolean(false)
        );

        // Broadcast connection events
        let peer = RpcAddress::new("10.0.0.9", 5555);
        env.dispatcher()
            .post_to_all(InboxMessage::RemoteProcessConnected(peer.clone()));
        env.dispatcher()
            .post_to_all(InboxMessage::RemoteProcessConnectionError {
                cause: "reset".to_string(),
                remote_address: peer.clone(),
            });
        env.dispatcher()
            .post_to_all(InboxMessage::RemoteProcessDisconnected(peer));

        // Stop EchoEndpoint and shut down env
        env.stop(ep_ref.as_ref());
        assert!(!env.dispatcher().verify("EchoEndpoint"));
        env.shutdown();
        env.await_termination().await;

        let recorded = events.lock().clone();
        assert!(recorded.iter().any(|e| e == "on_start"));
        assert!(recorded.iter().any(|e| e == "connected:10.0.0.9:5555"));
        assert!(recorded.iter().any(|e| e == "net_err:10.0.0.9:5555:reset"));
        assert!(recorded.iter().any(|e| e == "disconnected:10.0.0.9:5555"));
        assert_eq!(recorded.last().map(String::as_str), Some("on_stop"));
    }

    // ---- Outbox Unit Tests ----

    #[tokio::test]
    async fn outbox_stop_fails_queued_messages_and_timeout_cancels_pending_rpc() {
        let env = NettyRpcEnv::new(loopback_config(test_conf(), "Client", None)).unwrap();
        let outbox =
            Outbox::with_capacity(Arc::downgrade(&env), RpcAddress::new("127.0.0.1", 1), 2);

        // Stop outbox immediately -> new sends fail with OutboxStopped
        outbox.stop(CelebornError::OutboxStopped);
        let (tx, rx) = oneshot::channel();
        let rpc_msg = RpcOutboxMessage::new(
            Bytes::from_static(b"req"),
            move |err| {
                let _ = tx.send(err);
            },
            |_, _| panic!("should not succeed"),
        );
        outbox.send(OutboxMessage::Rpc(rpc_msg));
        assert!(matches!(rx.await.unwrap(), CelebornError::OutboxStopped));

        // RpcOutboxMessage on_timeout before send prevents late failure/success delivery
        let called = Arc::new(AtomicBool::new(false));
        let called_f = Arc::clone(&called);
        let called_s = Arc::clone(&called);
        let timed_out_msg = RpcOutboxMessage::new(
            Bytes::from_static(b"req2"),
            move |_| {
                called_f.store(true, Ordering::SeqCst);
            },
            move |_, _| {
                called_s.store(true, Ordering::SeqCst);
            },
        );
        timed_out_msg.on_timeout();
        timed_out_msg.on_failure(CelebornError::celeborn("late"));
        assert!(!called.load(Ordering::SeqCst));

        env.shutdown();
        env.await_termination().await;
    }

    // ---- End-to-End NettyRpcEnv Tests (Local, Remote, V1/V2, Failures, Timeouts, SASL) ----

    struct WorkerTestEndpoint {
        name: String,
        registered: Arc<AtomicBool>,
        seen_one_way: Arc<Mutex<Vec<RpcWireMessage>>>,
        seen_client_ids: Arc<Mutex<Vec<Option<String>>>>,
        one_way_notify: Arc<AsyncNotify>,
    }

    impl RpcEndpoint for WorkerTestEndpoint {
        fn endpoint_name(&self) -> Option<&str> {
            Some(&self.name)
        }

        fn check_registered(&self) -> bool {
            self.registered.load(Ordering::Acquire)
        }

        fn receive(&self, message: RpcWireMessage) -> Result<()> {
            self.seen_one_way.lock().push(message);
            self.one_way_notify.notify_waiters();
            Ok(())
        }

        fn receive_and_reply(
            &self,
            message: RpcWireMessage,
            context: Arc<dyn RpcCallContext>,
        ) -> Result<()> {
            self.seen_client_ids.lock().push(context.client_id());
            match message {
                RpcWireMessage::TransportMessage(tm) => {
                    let payload = tm.payload();
                    if payload == b"not-leader" {
                        context.send_failure(CelebornError::master_not_leader(
                            "master-1:9097",
                            "master-2:9097",
                        ));
                    } else if payload == b"sleep-forever" {
                        // Intentionally never reply to trigger RpcTimeout.
                    } else if let Some(app_id) = payload.strip_prefix(b"auth:") {
                        let app_id_str = std::str::from_utf8(app_id).unwrap_or("");
                        match context.check_auth(app_id_str) {
                            Ok(()) => context.reply_transport(TransportMessage::new(
                                MessageType::ReserveSlotsResponse,
                                Bytes::from(format!("authorized:{app_id_str}")),
                            )),
                            Err(err) => context.send_failure(err),
                        }
                    } else {
                        let reply = TransportMessage::with_version(
                            tm.message_type().unwrap_or(MessageType::UnknownMessage),
                            Bytes::from(format!("echo:{}", String::from_utf8_lossy(payload))),
                            tm.serde_version(),
                        );
                        context.reply_transport(reply);
                    }
                    Ok(())
                }
                other => {
                    context.reply(other);
                    Ok(())
                }
            }
        }
    }

    #[tokio::test]
    async fn end_to_end_netty_rpc_env_local_and_remote_v1_v2_failures_timeout_and_registration() {
        let Some(server_env) = try_create_tcp_env(loopback_config(
            test_conf(),
            RpcNameConstants::WORKER_SYS,
            None,
        ))
        .await
        else {
            // Sandbox prohibits loopback TCP sockets; skip live TCP assertions cleanly.
            return;
        };

        let server_addr = server_env.address().expect("server has listen address");
        assert!(server_addr.port > 0);
        assert_eq!(server_env.bound_port(), Some(server_addr.port as u16));

        let registered = Arc::new(AtomicBool::new(true));
        let seen_one_way = Arc::new(Mutex::new(Vec::new()));
        let seen_client_ids = Arc::new(Mutex::new(Vec::new()));
        let one_way_notify = Arc::new(AsyncNotify::new());

        let worker_ep = Arc::new(ThreadSafeEndpointWrapper(WorkerTestEndpoint {
            name: RpcNameConstants::WORKER_EP.to_string(),
            registered: Arc::clone(&registered),
            seen_one_way: Arc::clone(&seen_one_way),
            seen_client_ids: Arc::clone(&seen_client_ids),
            one_way_notify: Arc::clone(&one_way_notify),
        }));
        let local_ref = server_env
            .setup_endpoint(RpcNameConstants::WORKER_EP, worker_ep)
            .unwrap();

        // 1. Local shortcut ask & send
        let local_reply = local_ref
            .ask_transport(TransportMessage::new(
                MessageType::ReserveSlots,
                Bytes::from_static(b"local-ping"),
            ))
            .await
            .unwrap();
        assert_eq!(local_reply.payload(), b"echo:local-ping");

        // 2. Remote client-only NettyRpcEnv connects & verifies endpoint via endpoint-verifier
        let client_env = NettyRpcEnv::new(loopback_config(test_conf(), "Client", None)).unwrap();
        assert_eq!(client_env.address(), None);

        // Missing endpoint -> RpcEndpointNotFound
        let missing_err = client_env
            .setup_endpoint_ref(server_addr.clone(), "DoesNotExist")
            .await
            .unwrap_err();
        assert!(matches!(
            missing_err,
            CelebornError::RpcEndpointNotFound { .. }
        ));

        // Existing endpoint -> returns ref
        let remote_ref = client_env
            .setup_endpoint_ref(server_addr.clone(), RpcNameConstants::WORKER_EP)
            .await
            .unwrap();
        assert_eq!(remote_ref.name(), RpcNameConstants::WORKER_EP);
        assert_eq!(remote_ref.address(), Some(server_addr.clone()));

        // 3. Remote V1 TransportMessage ask
        let v1_reply = remote_ref
            .ask_transport(TransportMessage::new(
                MessageType::ReserveSlots,
                Bytes::from_static(b"remote-v1"),
            ))
            .await
            .unwrap();
        assert_eq!(v1_reply.serde_version(), SerdeVersion::V1);
        assert_eq!(v1_reply.payload(), b"echo:remote-v1");

        // 4. Remote V2 (0xFF C++) TransportMessage ask
        let v2_reply = remote_ref
            .ask_transport(TransportMessage::with_version(
                MessageType::CommitFiles,
                Bytes::from_static(b"remote-v2"),
                SerdeVersion::V2,
            ))
            .await
            .unwrap();
        assert_eq!(v2_reply.serde_version(), SerdeVersion::V2);
        assert_eq!(v2_reply.payload(), b"echo:remote-v2");

        // 5. Remote structured MasterNotLeaderException propagation through RpcFailure
        let mnl_err = remote_ref
            .ask_transport(TransportMessage::new(
                MessageType::HeartbeatFromWorker,
                Bytes::from_static(b"not-leader"),
            ))
            .await
            .unwrap_err();
        match mnl_err {
            CelebornError::MasterNotLeader { info, .. } => {
                assert_eq!(info.suggested_leader_address(), "master-2:9097");
            }
            other => panic!("Expected MasterNotLeader, got {other:?}"),
        }

        // 6. Remote one-way send
        let notified = one_way_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        remote_ref
            .send_transport(TransportMessage::new(
                MessageType::ApplicationLost,
                Bytes::from_static(b"one-way-msg"),
            ))
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), notified)
            .await
            .expect("one-way message should arrive");
        assert_eq!(seen_one_way.lock().len(), 1);

        // 7. Remote ask timeout produces enriched RpcTimeout error
        let short_timeout = RpcTimeout::new(Duration::from_millis(80), "celeborn.rpc.askTimeout");
        let timeout_err = remote_ref
            .ask_transport_with_timeout(
                TransportMessage::new(
                    MessageType::ReserveSlots,
                    Bytes::from_static(b"sleep-forever"),
                ),
                short_timeout,
            )
            .await
            .unwrap_err();
        assert!(matches!(timeout_err, CelebornError::RpcTimeout { .. }));
        assert!(timeout_err.to_string().contains("celeborn.rpc.askTimeout"));

        // 8. check_registered() == false rejects RPCs with "Worker Not Registered!"
        registered.store(false, Ordering::Release);
        let unreg_err = remote_ref
            .ask_transport(TransportMessage::new(
                MessageType::ReserveSlots,
                Bytes::from_static(b"after-unreg"),
            ))
            .await
            .unwrap_err();
        assert!(
            unreg_err.to_string().contains("Worker Not Registered!"),
            "unexpected error: {unreg_err}"
        );

        client_env.shutdown();
        client_env.await_termination().await;
        server_env.shutdown();
        server_env.await_termination().await;
    }

    #[tokio::test]
    async fn end_to_end_netty_rpc_env_sasl_digest_md5_and_cross_app_isolation() {
        let registry = Arc::new(SecretRegistryImpl::new());
        registry.register("app-1", "super-secret-1").unwrap();
        registry.register("app-2", "super-secret-2").unwrap();

        let server_sec = RpcSecurityContext::from_server(
            ServerSaslContext::builder()
                .with_secret_registry(registry.clone())
                .build()
                .unwrap(),
        );
        let Some(server_env) = try_create_tcp_env(loopback_config(
            test_conf(),
            RpcNameConstants::WORKER_SYS,
            Some(server_sec),
        ))
        .await
        else {
            return;
        };

        let server_addr = server_env.address().unwrap();
        let worker_ep = Arc::new(WorkerTestEndpoint {
            name: RpcNameConstants::WORKER_EP.to_string(),
            registered: Arc::new(AtomicBool::new(true)),
            seen_one_way: Arc::new(Mutex::new(Vec::new())),
            seen_client_ids: Arc::new(Mutex::new(Vec::new())),
            one_way_notify: Arc::new(AsyncNotify::new()),
        });
        server_env
            .setup_endpoint(RpcNameConstants::WORKER_EP, worker_ep)
            .unwrap();

        // Client authenticated as app-1
        let client_sec = RpcSecurityContext::from_client(
            ClientSaslContext::builder()
                .with_app_id("app-1")
                .with_sasl_user("app-1")
                .with_sasl_password("super-secret-1")
                .build()
                .unwrap(),
        );
        let client_env =
            NettyRpcEnv::new(loopback_config(test_conf(), "ClientApp1", Some(client_sec))).unwrap();

        let remote_ref = client_env
            .setup_endpoint_ref(server_addr.clone(), RpcNameConstants::WORKER_EP)
            .await
            .unwrap();

        // Authorized for app-1 -> succeeds
        let ok_reply = remote_ref
            .ask_transport(TransportMessage::new(
                MessageType::ReserveSlots,
                Bytes::from_static(b"auth:app-1"),
            ))
            .await
            .unwrap();
        assert_eq!(ok_reply.payload(), b"authorized:app-1");

        // Cross-app request for app-2 -> rejected with exact Celeborn authorization error
        let cross_err = remote_ref
            .ask_transport(TransportMessage::new(
                MessageType::ReserveSlots,
                Bytes::from_static(b"auth:app-2"),
            ))
            .await
            .unwrap_err();
        assert!(
            cross_err
                .to_string()
                .contains("Client for app-1 not authorized for application app-2."),
            "unexpected cross-app error: {cross_err}"
        );

        // Unauthenticated client connecting to SASL server -> rejected
        let unauth_env =
            NettyRpcEnv::new(loopback_config(test_conf(), "UnauthClient", None)).unwrap();
        let unauth_err = unauth_env
            .setup_endpoint_ref(server_addr.clone(), RpcNameConstants::WORKER_EP)
            .await
            .unwrap_err();
        assert!(
            !unauth_err.to_string().is_empty(),
            "unauthenticated client must fail"
        );

        // Wrong password client -> rejected during SASL handshake
        let bad_sec = RpcSecurityContext::from_client(
            ClientSaslContext::builder()
                .with_app_id("app-1")
                .with_sasl_user("app-1")
                .with_sasl_password("wrong-password")
                .build()
                .unwrap(),
        );
        let bad_env =
            NettyRpcEnv::new(loopback_config(test_conf(), "BadPassClient", Some(bad_sec))).unwrap();
        let bad_err = bad_env
            .setup_endpoint_ref(server_addr, RpcNameConstants::WORKER_EP)
            .await
            .unwrap_err();
        assert!(
            !bad_err.to_string().is_empty(),
            "wrong password client must fail"
        );

        bad_env.shutdown();
        bad_env.await_termination().await;
        unauth_env.shutdown();
        unauth_env.await_termination().await;
        client_env.shutdown();
        client_env.await_termination().await;
        server_env.shutdown();
        server_env.await_termination().await;
    }

    #[tokio::test]
    async fn netty_rpc_env_factory_creates_rpc_env_trait_object() {
        let factory = NettyRpcEnvFactory;
        let config = loopback_config(test_conf(), "FactoryEnv", None);
        match factory.create(config).await {
            Ok(env) => {
                assert!(env.address().is_some());
                env.shutdown();
                env.await_termination().await;
            }
            Err(CelebornError::Io(ref io_err))
                if io_err.kind() == io::ErrorKind::PermissionDenied => {}
            Err(err) if err.to_string().contains("Operation not permitted") => {}
            Err(err) => panic!("Unexpected factory error: {err}"),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn inbox_allows_parallel_execution_for_non_thread_safe_and_serializes_thread_safe() {
        let conf = test_conf();
        let env = NettyRpcEnv::new(loopback_config(conf, "Worker", None)).unwrap();

        // Non-thread-safe endpoint: two concurrent messages meet at a 2-thread barrier.
        let concurrent_active = Arc::new(AtomicUsize::new(0));
        let concurrent_max = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let concurrent_ep = Arc::new(LifecycleRecordingEndpoint {
            name: "ConcurrentEp".to_string(),
            events: Arc::new(Mutex::new(Vec::new())),
            thread_safe: false,
            active_now: Arc::clone(&concurrent_active),
            max_concurrent: Arc::clone(&concurrent_max),
            gate: Some(barrier),
        });
        env.register_endpoint("ConcurrentEp", concurrent_ep)
            .unwrap();

        // Thread-safe endpoint: never more than 1 concurrent execution.
        let serial_active = Arc::new(AtomicUsize::new(0));
        let serial_max = Arc::new(AtomicUsize::new(0));
        let serial_events = Arc::new(Mutex::new(Vec::new()));
        let serial_ep = Arc::new(LifecycleRecordingEndpoint {
            name: "SerialEp".to_string(),
            events: Arc::clone(&serial_events),
            thread_safe: true,
            active_now: Arc::clone(&serial_active),
            max_concurrent: Arc::clone(&serial_max),
            gate: None,
        });
        env.register_endpoint("SerialEp", serial_ep).unwrap();

        // Wait briefly so OnStart runs and enables concurrency for ConcurrentEp.
        tokio::time::sleep(Duration::from_millis(20)).await;

        for i in 0..2 {
            env.dispatcher()
                .post_one_way_message(RequestMessage::new(
                    None,
                    RpcEndpointAddress::client_only("ConcurrentEp"),
                    RpcWireMessage::Boolean(i == 0),
                ))
                .unwrap();
        }
        for i in 0..8 {
            env.dispatcher()
                .post_one_way_message(RequestMessage::new(
                    None,
                    RpcEndpointAddress::client_only("SerialEp"),
                    RpcWireMessage::Boolean(i % 2 == 0),
                ))
                .unwrap();
        }

        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if concurrent_max.load(Ordering::SeqCst) >= 2 && serial_events.lock().len() >= 9 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("concurrent and serial endpoints should complete");

        assert!(concurrent_max.load(Ordering::SeqCst) >= 2);
        assert_eq!(serial_max.load(Ordering::SeqCst), 1);

        env.shutdown();
        env.await_termination().await;
    }

    #[tokio::test]
    async fn outbox_batches_concurrent_rpcs_over_lazy_connection_and_handles_disconnect() {
        let Some(server_env) = try_create_tcp_env(loopback_config(
            test_conf(),
            RpcNameConstants::WORKER_SYS,
            None,
        ))
        .await
        else {
            return;
        };
        let server_addr = server_env.address().unwrap();

        let ep = Arc::new(WorkerTestEndpoint {
            name: "BatchEndpoint".to_string(),
            registered: Arc::new(AtomicBool::new(true)),
            seen_one_way: Arc::new(Mutex::new(Vec::new())),
            seen_client_ids: Arc::new(Mutex::new(Vec::new())),
            one_way_notify: Arc::new(AsyncNotify::new()),
        });
        server_env.setup_endpoint("BatchEndpoint", ep).unwrap();

        let client_env =
            NettyRpcEnv::new(loopback_config(test_conf(), "BatchClient", None)).unwrap();
        let remote_ref = client_env.create_endpoint_ref(RpcEndpointAddress::from_address(
            server_addr.clone(),
            "BatchEndpoint",
        ));

        // Fire 16 concurrent asks simultaneously before connection is established so Outbox
        // queues them while connecting and drains them as a batch once connected.
        let mut handles = Vec::with_capacity(16);
        for i in 0..16usize {
            let r = Arc::clone(&remote_ref);
            handles.push(tokio::spawn(async move {
                let resp = r
                    .ask_transport(TransportMessage::new(
                        MessageType::ReserveSlots,
                        Bytes::from(format!("msg-{i}")),
                    ))
                    .await
                    .unwrap();
                assert_eq!(resp.payload(), format!("echo:msg-{i}").as_bytes());
            }));
        }
        for h in handles {
            h.await.unwrap();
        }

        // Shutdown server, verify subsequent call fails cleanly and removes outbox.
        server_env.shutdown();
        server_env.await_termination().await;
        client_env.remove_outbox(&server_addr);

        let err = remote_ref
            .ask_transport_with_timeout(
                TransportMessage::new(MessageType::ReserveSlots, Bytes::from_static(b"after-stop")),
                RpcTimeout::new(Duration::from_secs(2), "celeborn.rpc.askTimeout"),
            )
            .await
            .unwrap_err();
        assert!(!err.to_string().is_empty());

        client_env.shutdown();
        client_env.await_termination().await;
    }

    struct ErrorReturningEndpoint {
        name: String,
        on_error_kinds: Arc<Mutex<Vec<String>>>,
        panic_in_on_error: Arc<AtomicBool>,
    }

    impl RpcEndpoint for ErrorReturningEndpoint {
        fn endpoint_name(&self) -> Option<&str> {
            Some(&self.name)
        }

        fn receive_and_reply(
            &self,
            message: RpcWireMessage,
            _context: Arc<dyn RpcCallContext>,
        ) -> Result<()> {
            match message {
                RpcWireMessage::TransportMessage(tm) => match tm.payload() {
                    b"mnl" => Err(CelebornError::master_not_leader(
                        "master-1:9097",
                        "master-2:9097",
                    )),
                    b"io" => Err(CelebornError::celeborn_io("disk I/O failure")),
                    b"timeout" => Err(CelebornError::rpc_timeout("downstream timeout")),
                    b"auth" => Err(CelebornError::runtime(
                        "Client for app-1 not authorized for application app-2.",
                    )),
                    b"not-found" => Err(CelebornError::rpc_endpoint_not_found(
                        "celeborn://Missing@127.0.0.1:9097",
                    )),
                    _ => Err(CelebornError::celeborn("generic error")),
                },
                _ => Err(CelebornError::celeborn("unexpected wire message")),
            }
        }

        fn on_error(&self, cause: &CelebornError) {
            let tag = match cause {
                CelebornError::MasterNotLeader { .. } => "MasterNotLeader",
                CelebornError::CelebornIo { .. } => "CelebornIo",
                CelebornError::RpcTimeout { .. } => "RpcTimeout",
                CelebornError::Runtime { .. } => "Runtime",
                CelebornError::RpcEndpointNotFound { .. } => "RpcEndpointNotFound",
                _ => "Other",
            };
            self.on_error_kinds.lock().push(tag.to_string());
            if self.panic_in_on_error.load(Ordering::Acquire) {
                panic!("deliberate on_error panic");
            }
        }
    }

    #[tokio::test]
    async fn inbox_preserves_structured_error_variants_on_reply_failure_local_and_remote() {
        let on_error_kinds = Arc::new(Mutex::new(Vec::new()));
        let panic_in_on_error = Arc::new(AtomicBool::new(false));
        let ep = Arc::new(ErrorReturningEndpoint {
            name: "ErrEndpoint".to_string(),
            on_error_kinds: Arc::clone(&on_error_kinds),
            panic_in_on_error: Arc::clone(&panic_in_on_error),
        });

        // 1. Local dispatch preserves exact CelebornError variants and invokes on_error.
        let local_env = NettyRpcEnv::new(loopback_config(test_conf(), "LocalErr", None)).unwrap();
        let _local_ref = local_env
            .register_endpoint("ErrEndpoint", Arc::clone(&ep) as Arc<dyn RpcEndpoint>)
            .unwrap();

        let ask_local = |msg_type: MessageType, payload: &'static [u8]| {
            let (ctx, rx) = LocalNettyRpcCallContext::pair(None);
            local_env.dispatcher().post_local_message(
                RequestMessage::new(
                    None,
                    RpcEndpointAddress::client_only("ErrEndpoint"),
                    RpcWireMessage::TransportMessage(TransportMessage::new(
                        msg_type,
                        Bytes::from_static(payload),
                    )),
                ),
                ctx,
            );
            async move { rx.await.unwrap().unwrap_err() }
        };

        let err_mnl = ask_local(MessageType::HeartbeatFromWorker, b"mnl").await;
        assert!(
            matches!(
                err_mnl,
                CelebornError::MasterNotLeader { ref info, .. }
                    if info.suggested_leader_address() == "master-2:9097"
            ),
            "expected MasterNotLeader, got {err_mnl:?}"
        );

        let err_io = ask_local(MessageType::ReserveSlots, b"io").await;
        assert!(
            matches!(err_io, CelebornError::CelebornIo { .. }),
            "expected CelebornIo, got {err_io:?}"
        );

        let err_timeout = ask_local(MessageType::ReserveSlots, b"timeout").await;
        assert!(
            matches!(err_timeout, CelebornError::RpcTimeout { .. }),
            "expected RpcTimeout, got {err_timeout:?}"
        );

        let err_auth = ask_local(MessageType::ReserveSlots, b"auth").await;
        assert!(
            matches!(err_auth, CelebornError::Runtime { .. }),
            "expected Runtime, got {err_auth:?}"
        );

        let err_not_found = ask_local(MessageType::ReserveSlots, b"not-found").await;
        assert!(
            matches!(
                err_not_found,
                CelebornError::RpcEndpointNotFound { ref uri }
                    if uri == "celeborn://Missing@127.0.0.1:9097"
            ),
            "expected RpcEndpointNotFound, got {err_not_found:?}"
        );

        // Even if endpoint.on_error panics, context.send_failure still delivers the exact error.
        panic_in_on_error.store(true, Ordering::Release);
        let err_after_panic = ask_local(MessageType::HeartbeatFromWorker, b"mnl").await;
        assert!(
            err_after_panic.is_master_not_leader(),
            "expected MasterNotLeader after on_error panic, got {err_after_panic:?}"
        );
        panic_in_on_error.store(false, Ordering::Release);

        assert_eq!(
            on_error_kinds.lock().as_slice(),
            &[
                "MasterNotLeader",
                "CelebornIo",
                "RpcTimeout",
                "Runtime",
                "RpcEndpointNotFound",
                "MasterNotLeader",
            ]
        );

        local_env.shutdown();
        local_env.await_termination().await;

        // 2. Remote wire propagation preserves structured variants through RpcFailure.
        let Some(server_env) = try_create_tcp_env(loopback_config(
            test_conf(),
            RpcNameConstants::WORKER_SYS,
            None,
        ))
        .await
        else {
            return;
        };
        let server_addr = server_env.address().unwrap();
        let remote_on_error = Arc::new(Mutex::new(Vec::new()));
        let remote_ep = Arc::new(ErrorReturningEndpoint {
            name: "RemoteErrEndpoint".to_string(),
            on_error_kinds: Arc::clone(&remote_on_error),
            panic_in_on_error: Arc::new(AtomicBool::new(false)),
        });
        server_env
            .setup_endpoint("RemoteErrEndpoint", remote_ep)
            .unwrap();

        let client_env = NettyRpcEnv::new(loopback_config(test_conf(), "ErrClient", None)).unwrap();
        let remote_ref = client_env
            .setup_endpoint_ref(server_addr, "RemoteErrEndpoint")
            .await
            .unwrap();

        let r_mnl = remote_ref
            .ask_transport(TransportMessage::new(
                MessageType::HeartbeatFromWorker,
                Bytes::from_static(b"mnl"),
            ))
            .await
            .unwrap_err();
        assert!(matches!(
            r_mnl,
            CelebornError::MasterNotLeader { ref info, .. }
                if info.suggested_leader_address() == "master-2:9097"
        ));

        let r_io = remote_ref
            .ask_transport(TransportMessage::new(
                MessageType::ReserveSlots,
                Bytes::from_static(b"io"),
            ))
            .await
            .unwrap_err();
        assert!(r_io.is_io_like(), "expected IO-like error, got {r_io:?}");

        let r_timeout = remote_ref
            .ask_transport(TransportMessage::new(
                MessageType::ReserveSlots,
                Bytes::from_static(b"timeout"),
            ))
            .await
            .unwrap_err();
        assert!(
            matches!(r_timeout, CelebornError::RpcTimeout { .. }),
            "expected RpcTimeout, got {r_timeout:?}"
        );

        let r_auth = remote_ref
            .ask_transport(TransportMessage::new(
                MessageType::ReserveSlots,
                Bytes::from_static(b"auth"),
            ))
            .await
            .unwrap_err();
        assert!(
            matches!(r_auth, CelebornError::Runtime { .. }),
            "expected Runtime, got {r_auth:?}"
        );

        let r_nf = remote_ref
            .ask_transport(TransportMessage::new(
                MessageType::ReserveSlots,
                Bytes::from_static(b"not-found"),
            ))
            .await
            .unwrap_err();
        assert!(
            r_nf.to_string()
                .contains("Cannot find endpoint: celeborn://Missing@127.0.0.1:9097"),
            "unexpected error: {r_nf:?}"
        );

        assert_eq!(remote_on_error.lock().len(), 5);

        client_env.shutdown();
        client_env.await_termination().await;
        server_env.shutdown();
        server_env.await_termination().await;
    }

    #[tokio::test]
    async fn ask_request_drop_guard_cleans_up_outstanding_rpc_when_outer_timeout_cancels() {
        let Some(server_env) = try_create_tcp_env(loopback_config(
            test_conf(),
            RpcNameConstants::WORKER_SYS,
            None,
        ))
        .await
        else {
            return;
        };
        let server_addr = server_env.address().unwrap();

        let ep = Arc::new(WorkerTestEndpoint {
            name: "SlowEndpoint".to_string(),
            registered: Arc::new(AtomicBool::new(true)),
            seen_one_way: Arc::new(Mutex::new(Vec::new())),
            seen_client_ids: Arc::new(Mutex::new(Vec::new())),
            one_way_notify: Arc::new(AsyncNotify::new()),
        });
        server_env.setup_endpoint("SlowEndpoint", ep).unwrap();

        let client_env =
            NettyRpcEnv::new(loopback_config(test_conf(), "TimeoutGuardClient", None)).unwrap();
        let remote_ref = client_env
            .setup_endpoint_ref(server_addr.clone(), "SlowEndpoint")
            .await
            .unwrap();

        // Warm up connection and grab the pooled TransportClient from the peer outbox.
        let ping_resp = remote_ref
            .ask_transport(TransportMessage::new(
                MessageType::ReserveSlots,
                Bytes::from_static(b"ping"),
            ))
            .await
            .unwrap();
        assert_eq!(ping_resp.payload(), b"echo:ping");

        let transport_client = client_env
            .outboxes
            .get(&server_addr)
            .and_then(|entry| entry.value().state.lock().client.clone())
            .expect("outbox should hold active TransportClient");
        assert_eq!(transport_client.handler().num_outstanding_requests(), 0);

        // 1. ask_sync_with_timeout wraps ask_with_timeout in an outer RpcTimeout::await_result
        //    with the exact same duration; when the outer timer fires first and drops ask_request,
        //    RpcOutboxTimeoutGuard must remove the request from outstanding_rpcs.
        for _ in 0..3 {
            let err = remote_ref
                .ask_sync_with_timeout(
                    RpcWireMessage::TransportMessage(TransportMessage::new(
                        MessageType::ReserveSlots,
                        Bytes::from_static(b"sleep-forever"),
                    )),
                    RpcTimeout::new(Duration::from_millis(50), "celeborn.rpc.askTimeout"),
                )
                .await
                .unwrap_err();
            assert!(matches!(err, CelebornError::RpcTimeout { .. }));
            assert_eq!(
                transport_client.handler().num_outstanding_requests(),
                0,
                "outer RpcTimeout::await_result cancellation must clean up outstanding_rpcs"
            );
        }

        // 2. Explicit outer tokio::time::timeout much shorter than inner RpcTimeout (30s)
        //    unconditionally cancels ask_request by drop.
        let outer_res = tokio::time::timeout(
            Duration::from_millis(50),
            remote_ref.ask_with_timeout(
                RpcWireMessage::TransportMessage(TransportMessage::new(
                    MessageType::ReserveSlots,
                    Bytes::from_static(b"sleep-forever"),
                )),
                RpcTimeout::from_secs(30, "celeborn.rpc.askTimeout"),
            ),
        )
        .await;
        assert!(
            outer_res.is_err(),
            "outer timeout should cancel ask_request"
        );
        assert_eq!(
            transport_client.handler().num_outstanding_requests(),
            0,
            "dropping ask_request must call rpc_msg.on_timeout() and remove outstanding_rpc"
        );

        // Connection stays usable for subsequent requests.
        let ping_after = remote_ref
            .ask_transport(TransportMessage::new(
                MessageType::ReserveSlots,
                Bytes::from_static(b"ping-after"),
            ))
            .await
            .unwrap();
        assert_eq!(ping_after.payload(), b"echo:ping-after");
        assert_eq!(transport_client.handler().num_outstanding_requests(), 0);

        client_env.shutdown();
        client_env.await_termination().await;
        server_env.shutdown();
        server_env.await_termination().await;
    }

    #[tokio::test]
    async fn ask_request_drop_guard_marks_pre_connect_outbox_message_timed_out() {
        let client_env =
            NettyRpcEnv::new(loopback_config(test_conf(), "PreConnectClient", None)).unwrap();
        let peer_addr = RpcAddress::new("127.0.0.1", 19999);

        // Insert an Outbox that simulates an in-flight connect (`connecting = true`) so messages
        // posted via `ask_request` stay queued in `state.messages` until connection finishes.
        let outbox = Outbox::new(Arc::downgrade(&client_env), peer_addr.clone());
        outbox.state.lock().connecting = true;
        client_env
            .outboxes
            .insert(peer_addr.clone(), Arc::clone(&outbox));

        let remote_ref = client_env.create_endpoint_ref(RpcEndpointAddress::from_address(
            peer_addr,
            "PendingEndpoint",
        ));

        let cancelled = tokio::time::timeout(
            Duration::from_millis(30),
            client_env.ask_request(
                &remote_ref,
                RpcWireMessage::TransportMessage(TransportMessage::new(
                    MessageType::ReserveSlots,
                    Bytes::from_static(b"queued-before-connect"),
                )),
                RpcTimeout::from_secs(30, "celeborn.rpc.askTimeout"),
            ),
        )
        .await;
        assert!(cancelled.is_err(), "outer timeout should drop ask_request");

        // The queued RpcOutboxMessage must be marked timed_out so drain_outbox skips sending it.
        {
            let state = outbox.state.lock();
            assert_eq!(state.messages.len(), 1);
            match state.messages.front().unwrap() {
                OutboxMessage::Rpc(rpc_msg) => {
                    assert!(
                        rpc_msg.timed_out.load(Ordering::Acquire),
                        "pre-connect RpcOutboxMessage must be marked timed_out on future drop"
                    );
                }
                OutboxMessage::OneWay(_) => panic!("expected OutboxMessage::Rpc"),
            }
        }

        client_env.shutdown();
        client_env.await_termination().await;
    }

    #[tokio::test]
    async fn deferred_dispatcher_workers_start_when_entering_tokio_runtime() {
        let pre_events = Arc::new(Mutex::new(Vec::new()));
        let pre_ep = Arc::new(LifecycleRecordingEndpoint {
            name: "PreRuntimeEp".to_string(),
            events: Arc::clone(&pre_events),
            thread_safe: true,
            active_now: Arc::new(AtomicUsize::new(0)),
            max_concurrent: Arc::new(AtomicUsize::new(0)),
            gate: None,
        });

        // 1. Construct NettyRpcEnv and register an endpoint on a plain OS thread outside Tokio.
        let pre_ep_for_thread = Arc::clone(&pre_ep);
        let env = std::thread::spawn(move || {
            assert!(tokio::runtime::Handle::try_current().is_err());
            let env = NettyRpcEnv::new(loopback_config(
                test_conf(),
                RpcNameConstants::WORKER_SYS,
                None,
            ))
            .unwrap();
            assert!(!env.dispatcher().has_started_workers());
            env.register_endpoint("PreRuntimeEp", pre_ep_for_thread)
                .unwrap();
            assert!(!env.dispatcher().has_started_workers());
            env
        })
        .join()
        .unwrap();

        // 2. Enter Tokio runtime via start_server().await; deferred workers must start and drain
        //    pre-registered OnStart plus handle endpoint-verifier and remote/local RPCs.
        let bound_port = match env.start_server(Some("127.0.0.1"), 0).await {
            Ok(p) => p,
            Err(CelebornError::Io(ref io_err))
                if io_err.kind() == io::ErrorKind::PermissionDenied =>
            {
                assert!(env.dispatcher().has_started_workers());
                env.shutdown();
                env.await_termination().await;
                return;
            }
            Err(err) if err.to_string().contains("Operation not permitted") => {
                assert!(env.dispatcher().has_started_workers());
                env.shutdown();
                env.await_termination().await;
                return;
            }
            Err(err) => panic!("unexpected start_server error: {err}"),
        };
        assert!(bound_port > 0);
        assert!(env.dispatcher().has_started_workers());

        let post_ep = Arc::new(WorkerTestEndpoint {
            name: "PostStartEp".to_string(),
            registered: Arc::new(AtomicBool::new(true)),
            seen_one_way: Arc::new(Mutex::new(Vec::new())),
            seen_client_ids: Arc::new(Mutex::new(Vec::new())),
            one_way_notify: Arc::new(AsyncNotify::new()),
        });
        env.setup_endpoint("PostStartEp", post_ep).unwrap();

        // Pre-runtime endpoint's OnStart must have been drained by the newly started workers.
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if pre_events.lock().iter().any(|e| e == "on_start") {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("pre-runtime endpoint OnStart should execute once Tokio workers start");

        // Remote CheckExistence and RPC must succeed.
        let server_addr = env.address().unwrap();
        let client_env =
            NettyRpcEnv::new(loopback_config(test_conf(), "DeferredCheckClient", None)).unwrap();
        let remote_ref = client_env
            .setup_endpoint_ref(server_addr, "PostStartEp")
            .await
            .unwrap();
        let resp = remote_ref
            .ask_transport(TransportMessage::new(
                MessageType::ReserveSlots,
                Bytes::from_static(b"deferred-ok"),
            ))
            .await
            .unwrap();
        assert_eq!(resp.payload(), b"echo:deferred-ok");

        client_env.shutdown();
        client_env.await_termination().await;
        env.shutdown();
        env.await_termination().await;
    }

    #[tokio::test]
    async fn standalone_dispatcher_starts_deferred_workers_on_ensure_or_post() {
        let conf = test_conf();
        let serializer = JavaSerializer::from_conf(&conf);
        let rpc_source = Arc::new(RpcSource::new(&conf, "DeferredStandalone"));

        let dispatcher = std::thread::spawn(move || {
            assert!(tokio::runtime::Handle::try_current().is_err());
            let d = Dispatcher::new(conf, serializer, rpc_source, "DeferredStandalone", 2);
            assert!(!d.has_started_workers());
            d
        })
        .join()
        .unwrap();

        // Entering Tokio and calling register_rpc_endpoint / post_local_message must start workers.
        let env = NettyRpcEnv::new(loopback_config(test_conf(), "DummyEnv", None)).unwrap();
        let ep = Arc::new(WorkerTestEndpoint {
            name: "StandaloneEp".to_string(),
            registered: Arc::new(AtomicBool::new(true)),
            seen_one_way: Arc::new(Mutex::new(Vec::new())),
            seen_client_ids: Arc::new(Mutex::new(Vec::new())),
            one_way_notify: Arc::new(AsyncNotify::new()),
        });
        let ep_ref = env.create_endpoint_ref(RpcEndpointAddress::client_only("StandaloneEp"));
        dispatcher
            .register_rpc_endpoint("StandaloneEp", ep, ep_ref)
            .unwrap();
        assert!(dispatcher.has_started_workers());

        let (ctx, rx) = LocalNettyRpcCallContext::pair(None);
        dispatcher.post_local_message(
            RequestMessage::new(
                None,
                RpcEndpointAddress::client_only("StandaloneEp"),
                RpcWireMessage::TransportMessage(TransportMessage::new(
                    MessageType::ReserveSlots,
                    Bytes::from_static(b"standalone-ping"),
                )),
            ),
            ctx,
        );
        let reply = tokio::time::timeout(Duration::from_secs(2), rx)
            .await
            .expect("standalone dispatcher should deliver reply")
            .unwrap()
            .unwrap();
        match reply {
            RpcWireMessage::TransportMessage(tm) => {
                assert_eq!(tm.payload(), b"echo:standalone-ping");
            }
            other => panic!("unexpected reply: {other:?}"),
        }

        dispatcher.stop();
        dispatcher.await_termination().await;
        env.shutdown();
        env.await_termination().await;
    }

    #[tokio::test]
    async fn outbox_missing_runtime_does_not_poison_peer_or_deadlock_callbacks() {
        // 1. Re-entrant callback test on BOTH dropped-env and missing-runtime branches:
        //    on_failure calls outbox.is_stopped(), outbox.queued_len(), and env.remove_outbox()
        //    which all acquire outbox.state.lock() and would deadlock if lock were still held.
        let (reentrant_ok_dropped, reentrant_ok_no_rt) = std::thread::spawn(|| {
            assert!(tokio::runtime::Handle::try_current().is_err());

            // (a) Dropped env branch:
            let addr_dropped = RpcAddress::new("127.0.0.1", 19991);
            let outbox_dropped = Outbox::new(Weak::new(), addr_dropped);
            let ob_clone = Arc::clone(&outbox_dropped);
            let failed_dropped = Arc::new(AtomicBool::new(false));
            let failed_dropped_cb = Arc::clone(&failed_dropped);
            let msg_dropped = RpcOutboxMessage::new(
                Bytes::from_static(b"dropped"),
                move |err| {
                    assert!(matches!(err, CelebornError::RpcEnvStopped));
                    // Re-entrantly locks outbox.state: must NOT deadlock!
                    assert!(ob_clone.is_stopped());
                    assert_eq!(ob_clone.queued_len(), 0);
                    failed_dropped_cb.store(true, Ordering::Release);
                },
                |_c, _b| panic!("unexpected success"),
            );
            outbox_dropped.send(OutboxMessage::Rpc(msg_dropped));

            // (b) Missing-runtime branch with live env:
            let env_no_rt =
                NettyRpcEnv::new(loopback_config(test_conf(), "NoRtClient", None)).unwrap();
            let addr_no_rt = RpcAddress::new("127.0.0.1", 19992);
            let outbox_no_rt = Outbox::new(Arc::downgrade(&env_no_rt), addr_no_rt.clone());
            env_no_rt
                .outboxes
                .insert(addr_no_rt.clone(), Arc::clone(&outbox_no_rt));
            let ob_clone2 = Arc::clone(&outbox_no_rt);
            let env_clone2 = Arc::clone(&env_no_rt);
            let addr_clone2 = addr_no_rt.clone();
            let failed_no_rt = Arc::new(AtomicBool::new(false));
            let failed_no_rt_cb = Arc::clone(&failed_no_rt);
            let msg_no_rt = RpcOutboxMessage::new(
                Bytes::from_static(b"no-rt"),
                move |err| {
                    assert!(err.to_string().contains("No Tokio runtime"));
                    // Re-entrantly acquires outbox.state and env.outboxes: must NOT deadlock!
                    assert!(ob_clone2.is_stopped());
                    assert_eq!(ob_clone2.queued_len(), 0);
                    // Outbox must already have been removed from env.outboxes before callback.
                    assert!(env_clone2.outboxes.get(&addr_clone2).is_none());
                    env_clone2.remove_outbox(&addr_clone2);
                    failed_no_rt_cb.store(true, Ordering::Release);
                },
                |_c, _b| panic!("unexpected success"),
            );
            outbox_no_rt.send(OutboxMessage::Rpc(msg_no_rt));
            assert!(env_no_rt.outboxes.get(&addr_no_rt).is_none());
            env_no_rt.shutdown();

            (
                failed_dropped.load(Ordering::Acquire),
                failed_no_rt.load(Ordering::Acquire),
            )
        })
        .join()
        .unwrap();

        assert!(reentrant_ok_dropped);
        assert!(reentrant_ok_no_rt);

        // 2. End-to-end non-poisoning + captured Tokio handle recovery test:
        let Some(server_env) = try_create_tcp_env(loopback_config(
            test_conf(),
            RpcNameConstants::WORKER_SYS,
            None,
        ))
        .await
        else {
            return;
        };
        let server_addr = server_env.address().unwrap();
        let seen_one_way = Arc::new(Mutex::new(Vec::new()));
        let one_way_notify = Arc::new(AsyncNotify::new());
        let ep = Arc::new(WorkerTestEndpoint {
            name: "OutboxRecoveryEp".to_string(),
            registered: Arc::new(AtomicBool::new(true)),
            seen_one_way: Arc::clone(&seen_one_way),
            seen_client_ids: Arc::new(Mutex::new(Vec::new())),
            one_way_notify: Arc::clone(&one_way_notify),
        });
        server_env.setup_endpoint("OutboxRecoveryEp", ep).unwrap();

        // Create client_env outside Tokio and attempt a synchronous send to server_addr.
        let addr_for_thread = server_addr.clone();
        let (client_env, remote_ref) = std::thread::spawn(move || {
            assert!(tokio::runtime::Handle::try_current().is_err());
            let env =
                NettyRpcEnv::new(loopback_config(test_conf(), "OffRuntimeClient", None)).unwrap();
            let r = env.create_endpoint_ref(RpcEndpointAddress::from_address(
                addr_for_thread.clone(),
                "OutboxRecoveryEp",
            ));
            // Triggers Outbox::launch_connect_task_locked with no runtime; must NOT poison map.
            let _ = r.send(RpcWireMessage::TransportMessage(TransportMessage::new(
                MessageType::HeartbeatFromWorker,
                Bytes::from_static(b"before-tokio"),
            )));
            assert!(
                env.outboxes.get(&addr_for_thread).is_none(),
                "failed no-runtime outbox must be evicted from env.outboxes"
            );
            (env, r)
        })
        .join()
        .unwrap();

        // Subsequent ask from inside Tokio on the SAME client_env and peer must succeed
        // (proving peer address was NOT poisoned) AND captures the Tokio runtime handle.
        let resp = remote_ref
            .ask_transport(TransportMessage::new(
                MessageType::ReserveSlots,
                Bytes::from_static(b"recovered"),
            ))
            .await
            .unwrap();
        assert_eq!(resp.payload(), b"echo:recovered");

        // 3. Remove the outbox so no connection exists, then invoke synchronous `send` from a
        //    non-Tokio thread on `client_env` (which now has a captured Tokio handle) and verify
        //    the message connects and delivers over the captured runtime.
        client_env.remove_outbox(&server_addr);
        let ref_for_off_thread = Arc::clone(&remote_ref);
        std::thread::spawn(move || {
            assert!(tokio::runtime::Handle::try_current().is_err());
            ref_for_off_thread
                .send(RpcWireMessage::TransportMessage(TransportMessage::new(
                    MessageType::HeartbeatFromWorker,
                    Bytes::from_static(b"from-os-thread-with-captured-handle"),
                )))
                .unwrap();
        })
        .join()
        .unwrap();

        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if seen_one_way.lock().iter().any(|m| {
                    matches!(
                        m,
                        RpcWireMessage::TransportMessage(tm)
                            if tm.payload() == b"from-os-thread-with-captured-handle"
                    )
                }) {
                    break;
                }
                one_way_notify.notified().await;
            }
        })
        .await
        .expect("off-runtime send using captured Tokio handle should deliver one-way RPC");

        client_env.shutdown();
        client_env.await_termination().await;
        server_env.shutdown();
        server_env.await_termination().await;
    }
}
