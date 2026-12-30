//! Async Tokio `TransportServer`, `TransportContext`, `TransportChannelHandler`,
//! `TransportRequestHandler`, `BaseMessageHandler`, `MessageHandler`, and
//! `TransportServerBootstrap`.
//!
//! Mirrors Apache Celeborn 0.7.0's server-side transport pipeline:
//! - `org.apache.celeborn.common.network.TransportContext`
//! - `org.apache.celeborn.common.network.server.MessageHandler`
//! - `org.apache.celeborn.common.network.server.BaseMessageHandler`
//! - `org.apache.celeborn.common.network.server.TransportServerBootstrap`
//! - `org.apache.celeborn.common.network.server.TransportRequestHandler`
//! - `org.apache.celeborn.common.network.server.TransportChannelHandler`
//! - `org.apache.celeborn.common.network.server.TransportServer`

use std::cell::RefCell;
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crate::common::error::{CelebornError, Result as CelebornResult};
use crate::common::transport_conf::TransportConf;
use crate::metrics::AbstractSource;
use crate::proto::domain::CelebornExitKind;
use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::Mutex;
#[cfg(test)]
use socket2::SockRef;
#[cfg(not(test))]
use socket2::{Domain, Protocol, SockAddr, SockRef, Socket, Type};
use tokio::io::{AsyncRead, AsyncWrite};
#[cfg(test)]
use tokio::net::TcpStream;
#[cfg(not(test))]
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinHandle;
use tracing::{debug, error, info, trace, warn};

use crate::transport::buffers::ManagedBuffer;
use crate::transport::channels_limiter::ChannelsLimiter;
use crate::transport::client::{
    ConnectionOptions, InboundMessageHandler, RpcResponseCallback, TransportClient,
    TransportClientBootstrap, TransportClientFactory, TransportResponseHandler,
    DEFAULT_MAX_OUTSTANDING_REQUESTS, DEFAULT_OUTBOUND_QUEUE_CAPACITY,
};
use crate::transport::protocol::{
    ChunkFetchFailure, Heartbeat, Message, RequestMessage, ResponseMessage, RpcFailure, RpcResponse,
};
use crate::transport::sasl::{
    BaseMessageHandler as SaslBaseMessageHandler, RpcResponseCallback as SaslRpcResponseCallback,
    SaslClientContext, SaslError, TransportServerBootstrap as SaslTransportServerBootstrap,
};
use crate::transport::tls::SslFactory;

pub use crate::transport::sasl::SaslServerBootstrap;

// ---------------------------------------------------------------------------
// Constants & Bounds
// ---------------------------------------------------------------------------

/// Default upper bound on concurrent accepted connections per [`TransportServer`].
pub const DEFAULT_MAX_CONNECTIONS: usize = 10_000;

/// Default TCP listen backlog when `celeborn.<module>.io.backLog` is unset or `<= 0`.
pub const DEFAULT_SERVER_BACKLOG: i32 = 1024;

/// Default bounded quiet period for graceful server shutdown before closing remaining connections.
pub const DEFAULT_GRACEFUL_SHUTDOWN_DRAIN: Duration = Duration::from_millis(50);

/// Error message returned to clients when `BaseMessageHandler::check_registered()` is `false`,
/// matching `new IOException("Worker Not Registered!")` in `TransportRequestHandler.java`.
const WORKER_NOT_REGISTERED_MSG: &str = "java.io.IOException: Worker Not Registered!";

// ---------------------------------------------------------------------------
// MessageHandler<T>
// ---------------------------------------------------------------------------

/// Handles either request or response messages arriving on a transport channel.
///
/// Mirrors `org.apache.celeborn.common.network.server.MessageHandler<T extends Message>`.
pub trait MessageHandler<T>: Send + Sync {
    /// Handles the receipt of a single message.
    fn handle(&self, message: T) -> CelebornResult<()>;

    /// Invoked when the channel associated with this handler becomes active.
    fn channel_active(&self);

    /// Invoked when an exception or I/O error is caught on the channel.
    fn exception_caught(&self, cause: &str);

    /// Invoked when the channel associated with this handler becomes inactive.
    fn channel_inactive(&self);
}

impl MessageHandler<ResponseMessage> for TransportResponseHandler {
    fn handle(&self, message: ResponseMessage) -> CelebornResult<()> {
        TransportResponseHandler::handle(self, message);
        Ok(())
    }

    fn channel_active(&self) {
        TransportResponseHandler::channel_active(self);
    }

    fn exception_caught(&self, cause: &str) {
        TransportResponseHandler::exception_caught(self, cause);
    }

    fn channel_inactive(&self) {
        TransportResponseHandler::channel_inactive(self);
    }
}

// ---------------------------------------------------------------------------
// BaseMessageHandler & NoOpMessageHandler
// ---------------------------------------------------------------------------

/// Server-side handler for inbound messages sent by remote [`TransportClient`]s.
///
/// Mirrors `org.apache.celeborn.common.network.server.BaseMessageHandler`.
pub trait BaseMessageHandler: Send + Sync {
    /// Handles a request message that does not use an [`RpcResponseCallback`] (e.g.,
    /// `OneWayMessage`, `PushData`, `PushMergedData`, `ChunkFetchRequest`, `OpenStream`,
    /// `OpenStreamWithCredit`, `ReadAddCredit`, `RegionStart`, `RegionFinish`,
    /// `PushDataHandShake`, etc.).
    fn receive(&self, _client: &TransportClient, _msg: RequestMessage) -> CelebornResult<()> {
        Err(CelebornError::runtime(
            "UnsupportedOperationException: receive(client, msg)",
        ))
    }

    /// Handles an `RpcRequest` carrying an [`RpcResponseCallback`].
    fn receive_with_callback(
        &self,
        _client: &TransportClient,
        _msg: RequestMessage,
        _callback: Arc<dyn RpcResponseCallback>,
    ) -> CelebornResult<()> {
        Err(CelebornError::runtime(
            "UnsupportedOperationException: receive_with_callback(client, msg, callback)",
        ))
    }

    /// Returns whether the server/worker has completed registration and can serve requests.
    fn check_registered(&self) -> bool {
        true
    }

    /// Invoked when the channel associated with `client` becomes active.
    fn channel_active(&self, _client: &TransportClient) {}

    /// Invoked when the channel associated with `client` becomes inactive.
    /// No further requests will arrive from this client.
    fn channel_inactive(&self, _client: &TransportClient) {}

    /// Invoked when an exception or framing/I/O error occurs on the channel.
    fn exception_caught(&self, _cause: &str, _client: &TransportClient) {}

    /// Verifies that `client` is authorized to act on behalf of `app_id`.
    ///
    /// Mirrors `BaseMessageHandler.checkAuth(TransportClient, String)`:
    /// - If authentication is disabled (`client.client_id()` is `None`), permits the call.
    /// - If `client.client_id()` is `Some(id)` and `id != app_id`, rejects the call.
    fn check_auth(&self, client: &TransportClient, app_id: &str) -> CelebornResult<()> {
        crate::transport::sasl::check_auth(client, app_id).map_err(CelebornError::from)
    }
}

/// Default no-op [`BaseMessageHandler`] suitable for client-only [`TransportContext`]s.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoOpMessageHandler;

impl BaseMessageHandler for NoOpMessageHandler {}

// ---------------------------------------------------------------------------
// Thread-Local Active Client Scope for SASL <-> Server Handler Bridging
// ---------------------------------------------------------------------------

thread_local! {
    /// Stack of active `TransportClient` instances currently executing inside a synchronous
    /// `SaslToServerHandlerBridge` invocation. Avoids storing strong `TransportClient` clones
    /// inside handler graphs (preventing `Arc` cycles while preserving full `&TransportClient`
    /// access through `SaslRpcHandler` -> `server::BaseMessageHandler`).
    static ACTIVE_TRANSPORT_CLIENTS: RefCell<Vec<TransportClient>> = const { RefCell::new(Vec::new()) };
}

struct ActiveClientGuard;

impl ActiveClientGuard {
    fn push(client: &TransportClient) -> Self {
        ACTIVE_TRANSPORT_CLIENTS.with(|stack| {
            stack.borrow_mut().push(client.clone());
        });
        Self
    }

    fn current() -> Option<TransportClient> {
        ACTIVE_TRANSPORT_CLIENTS.with(|stack| stack.borrow().last().cloned())
    }
}

impl Drop for ActiveClientGuard {
    fn drop(&mut self) {
        ACTIVE_TRANSPORT_CLIENTS.with(|stack| {
            let _ = stack.borrow_mut().pop();
        });
    }
}

struct ClientToSaslCallback {
    inner: Arc<dyn RpcResponseCallback>,
}

impl SaslRpcResponseCallback for ClientToSaslCallback {
    fn on_success(&self, response: Bytes) {
        self.inner.on_success(response);
    }

    fn on_failure(&self, error: SaslError) {
        self.inner.on_failure(CelebornError::from(error));
    }
}

struct SaslToClientCallback {
    inner: Arc<dyn SaslRpcResponseCallback>,
}

impl RpcResponseCallback for SaslToClientCallback {
    fn on_success(&self, response: Bytes) {
        self.inner.on_success(response);
    }

    fn on_failure(&self, error: CelebornError) {
        self.inner.on_failure(celeborn_error_to_sasl_error(error));
    }
}

fn celeborn_error_to_sasl_error(err: CelebornError) -> SaslError {
    match err {
        CelebornError::RpcTimeout { message, .. } | CelebornError::SaslTimeout { message, .. } => {
            SaslError::Timeout(message)
        }
        other => SaslError::Transport(other.to_string()),
    }
}

/// Bridges a [`crate::transport::sasl::BaseMessageHandler`] (such as [`crate::transport::sasl::SaslRpcHandler`]) into a
/// server [`BaseMessageHandler`] while propagating the active [`TransportClient`] through the
/// call stack without retaining strong references.
pub struct SaslToServerHandlerBridge {
    inner: Arc<dyn SaslBaseMessageHandler>,
}

impl SaslToServerHandlerBridge {
    /// Wraps a [`crate::transport::sasl::BaseMessageHandler`] as a [`BaseMessageHandler`].
    pub fn new(inner: Arc<dyn SaslBaseMessageHandler>) -> Self {
        Self { inner }
    }
}

impl BaseMessageHandler for SaslToServerHandlerBridge {
    fn receive(&self, client: &TransportClient, msg: RequestMessage) -> CelebornResult<()> {
        let _guard = ActiveClientGuard::push(client);
        self.inner.receive(client, msg).map_err(CelebornError::from)
    }

    fn receive_with_callback(
        &self,
        client: &TransportClient,
        msg: RequestMessage,
        callback: Arc<dyn RpcResponseCallback>,
    ) -> CelebornResult<()> {
        let _guard = ActiveClientGuard::push(client);
        let sasl_cb: Arc<dyn SaslRpcResponseCallback> =
            Arc::new(ClientToSaslCallback { inner: callback });
        self.inner
            .receive_with_callback(client, msg, sasl_cb)
            .map_err(CelebornError::from)
    }

    fn check_registered(&self) -> bool {
        self.inner.check_registered()
    }

    fn channel_active(&self, client: &TransportClient) {
        let _guard = ActiveClientGuard::push(client);
        self.inner.channel_active(client);
    }

    fn channel_inactive(&self, client: &TransportClient) {
        let _guard = ActiveClientGuard::push(client);
        self.inner.channel_inactive(client);
    }

    fn exception_caught(&self, cause: &str, client: &TransportClient) {
        let _guard = ActiveClientGuard::push(client);
        self.inner.exception_caught(cause, client);
    }
}

struct ServerToSaslHandlerBridge {
    delegate: Arc<dyn BaseMessageHandler>,
}

impl SaslBaseMessageHandler for ServerToSaslHandlerBridge {
    fn receive(
        &self,
        _client: &dyn SaslClientContext,
        message: RequestMessage,
    ) -> Result<(), SaslError> {
        let client = ActiveClientGuard::current().ok_or_else(|| {
            SaslError::InvalidState(
                "No active TransportClient available in SASL dispatch scope".to_string(),
            )
        })?;
        self.delegate
            .receive(&client, message)
            .map_err(celeborn_error_to_sasl_error)
    }

    fn receive_with_callback(
        &self,
        _client: &dyn SaslClientContext,
        message: RequestMessage,
        callback: Arc<dyn SaslRpcResponseCallback>,
    ) -> Result<(), SaslError> {
        let client = ActiveClientGuard::current().ok_or_else(|| {
            SaslError::InvalidState(
                "No active TransportClient available in SASL dispatch scope".to_string(),
            )
        })?;
        let client_cb: Arc<dyn RpcResponseCallback> =
            Arc::new(SaslToClientCallback { inner: callback });
        self.delegate
            .receive_with_callback(&client, message, client_cb)
            .map_err(celeborn_error_to_sasl_error)
    }

    fn check_registered(&self) -> bool {
        self.delegate.check_registered()
    }

    fn channel_active(&self, _client: &dyn SaslClientContext) {
        if let Some(client) = ActiveClientGuard::current() {
            self.delegate.channel_active(&client);
        }
    }

    fn channel_inactive(&self, _client: &dyn SaslClientContext) {
        if let Some(client) = ActiveClientGuard::current() {
            self.delegate.channel_inactive(&client);
        }
    }

    fn exception_caught(&self, cause: &str, _client: &dyn SaslClientContext) {
        if let Some(client) = ActiveClientGuard::current() {
            self.delegate.exception_caught(cause, &client);
        }
    }
}

// ---------------------------------------------------------------------------
// TransportServerBootstrap & SASL Bootstrap Adapters
// ---------------------------------------------------------------------------

/// Bootstrap executed once per accepted client connection on a [`TransportServer`].
///
/// Mirrors `org.apache.celeborn.common.network.server.TransportServerBootstrap`, allowing
/// per-connection customization such as wrapping the application handler in a SASL
/// authentication handler before any request frames are dispatched.
pub trait TransportServerBootstrap: Send + Sync {
    /// Customizes and returns the [`BaseMessageHandler`] to use for the newly accepted connection.
    fn do_bootstrap(
        &self,
        remote_addr: Option<SocketAddr>,
        base_message_handler: Arc<dyn BaseMessageHandler>,
    ) -> Arc<dyn BaseMessageHandler>;
}

/// Adapter that exposes any [`crate::transport::sasl::TransportServerBootstrap`] as a server
/// [`TransportServerBootstrap`].
pub struct SaslBootstrapAdapter<B: SaslTransportServerBootstrap> {
    inner: B,
}

impl<B: SaslTransportServerBootstrap> SaslBootstrapAdapter<B> {
    /// Wraps a SASL bootstrap for use with [`TransportServer`].
    pub fn new(inner: B) -> Self {
        Self { inner }
    }
}

impl<B: SaslTransportServerBootstrap> TransportServerBootstrap for SaslBootstrapAdapter<B> {
    fn do_bootstrap(
        &self,
        _remote_addr: Option<SocketAddr>,
        base_message_handler: Arc<dyn BaseMessageHandler>,
    ) -> Arc<dyn BaseMessageHandler> {
        let sasl_delegate: Arc<dyn SaslBaseMessageHandler> = Arc::new(ServerToSaslHandlerBridge {
            delegate: base_message_handler,
        });
        let wrapped = self.inner.do_bootstrap(sasl_delegate);
        Arc::new(SaslToServerHandlerBridge::new(wrapped))
    }
}

impl TransportServerBootstrap for SaslServerBootstrap {
    fn do_bootstrap(
        &self,
        _remote_addr: Option<SocketAddr>,
        base_message_handler: Arc<dyn BaseMessageHandler>,
    ) -> Arc<dyn BaseMessageHandler> {
        let sasl_delegate: Arc<dyn SaslBaseMessageHandler> = Arc::new(ServerToSaslHandlerBridge {
            delegate: base_message_handler,
        });
        let wrapped = SaslTransportServerBootstrap::do_bootstrap(self, sasl_delegate);
        Arc::new(SaslToServerHandlerBridge::new(wrapped))
    }
}

impl TransportServerBootstrap for Arc<dyn SaslTransportServerBootstrap> {
    fn do_bootstrap(
        &self,
        _remote_addr: Option<SocketAddr>,
        base_message_handler: Arc<dyn BaseMessageHandler>,
    ) -> Arc<dyn BaseMessageHandler> {
        let sasl_delegate: Arc<dyn SaslBaseMessageHandler> = Arc::new(ServerToSaslHandlerBridge {
            delegate: base_message_handler,
        });
        let wrapped = self.as_ref().do_bootstrap(sasl_delegate);
        Arc::new(SaslToServerHandlerBridge::new(wrapped))
    }
}

// ---------------------------------------------------------------------------
// TransportRequestHandler
// ---------------------------------------------------------------------------

struct WireRpcResponseCallback {
    request_id: i64,
    client: TransportClient,
    responded: AtomicBool,
}

impl WireRpcResponseCallback {
    fn new(request_id: i64, client: TransportClient) -> Self {
        Self {
            request_id,
            client,
            responded: AtomicBool::new(false),
        }
    }
}

impl RpcResponseCallback for WireRpcResponseCallback {
    fn on_success(&self, response: Bytes) {
        if self.responded.swap(true, Ordering::AcqRel) {
            return;
        }
        let msg = Message::Response(ResponseMessage::RpcResponse(RpcResponse::new(
            self.request_id,
            ManagedBuffer::from_bytes(response),
        )));
        respond_on_client(&self.client, msg);
    }

    fn on_failure(&self, error: CelebornError) {
        if self.responded.swap(true, Ordering::AcqRel) {
            return;
        }
        let msg = Message::Response(ResponseMessage::RpcFailure(RpcFailure::new(
            self.request_id,
            error.to_string(),
        )));
        respond_on_client(&self.client, msg);
    }
}

fn respond_on_client(client: &TransportClient, result: Message) {
    let remote = client.socket_address();
    match client.send_message(result) {
        Ok(()) => {
            trace!(remote = ?remote, "Enqueued response to client");
        }
        Err(err) => {
            warn!(
                remote = ?remote,
                error = %err,
                "Failed to send response to {:?}; closing connection",
                remote
            );
            client.close();
        }
    }
}

fn dispatch_request(
    reverse_client: &TransportClient,
    msg_handler: &dyn BaseMessageHandler,
    request: RequestMessage,
) {
    trace!(
        msg_type = ?request.msg_type(),
        client = %reverse_client,
        "Received request from {}",
        reverse_client
    );

    if !msg_handler.check_registered() {
        match request {
            RequestMessage::RpcRequest(rpc) => {
                respond_on_client(
                    reverse_client,
                    Message::Response(ResponseMessage::RpcFailure(RpcFailure::new(
                        rpc.request_id,
                        WORKER_NOT_REGISTERED_MSG,
                    ))),
                );
            }
            RequestMessage::ChunkFetchRequest(fetch) => {
                respond_on_client(
                    reverse_client,
                    Message::Response(ResponseMessage::ChunkFetchFailure(ChunkFetchFailure::new(
                        fetch.stream_chunk_slice,
                        WORKER_NOT_REGISTERED_MSG,
                    ))),
                );
            }
            RequestMessage::OneWayMessage(_) => {
                warn!("Ignore OneWayMessage since worker is not registered!");
            }
            _ => {}
        }
        return;
    }

    match request {
        RequestMessage::RpcRequest(ref rpc) => {
            let request_id = rpc.request_id;
            trace!(request_id, "Process rpc request {}", request_id);
            let callback = Arc::new(WireRpcResponseCallback::new(
                request_id,
                reverse_client.clone(),
            ));
            if let Err(err) =
                msg_handler.receive_with_callback(reverse_client, request, callback.clone())
            {
                error!(
                    request_id,
                    remote = ?reverse_client.socket_address(),
                    error = %err,
                    "Error while invoking handler#receive() on RPC id {} from {:?}",
                    request_id,
                    reverse_client.socket_address()
                );
                callback.on_failure(err);
            }
        }
        RequestMessage::OneWayMessage(_) => {
            trace!("Process one way request");
            if let Err(err) = msg_handler.receive(reverse_client, request) {
                error!(
                    remote = ?reverse_client.socket_address(),
                    error = %err,
                    "Error while invoking handler#receive() for one-way message from {:?}",
                    reverse_client.socket_address()
                );
            }
        }
        other => {
            trace!(
                msg_type = ?other.msg_type(),
                "Delegating to handler to process other request"
            );
            if let Err(err) = msg_handler.receive(reverse_client, other) {
                error!(
                    remote = ?reverse_client.socket_address(),
                    error = %err,
                    "Error while invoking handler#receive() for other message from {:?}",
                    reverse_client.socket_address()
                );
            }
        }
    }
}

/// Processes inbound [`RequestMessage`] frames on a single channel and writes RPC / failure /
/// heartbeat responses back to the remote peer via `reverse_client`.
///
/// Mirrors `org.apache.celeborn.common.network.server.TransportRequestHandler`.
pub struct TransportRequestHandler {
    reverse_client: TransportClient,
    msg_handler: Arc<dyn BaseMessageHandler>,
}

impl fmt::Debug for TransportRequestHandler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransportRequestHandler")
            .field("reverse_client", &self.reverse_client)
            .finish()
    }
}

impl TransportRequestHandler {
    /// Creates a new `TransportRequestHandler` bound to `reverse_client` and `msg_handler`.
    pub fn new(reverse_client: TransportClient, msg_handler: Arc<dyn BaseMessageHandler>) -> Self {
        Self {
            reverse_client,
            msg_handler,
        }
    }

    /// Returns the bidirectional [`TransportClient`] for sending replies/requests back to the peer.
    #[inline]
    pub fn reverse_client(&self) -> &TransportClient {
        &self.reverse_client
    }

    /// Returns the underlying [`BaseMessageHandler`].
    #[inline]
    pub fn msg_handler(&self) -> &Arc<dyn BaseMessageHandler> {
        &self.msg_handler
    }

    /// Echoes a [`Heartbeat`] back to the remote peer to prevent reader idleness.
    ///
    /// Mirrors `TransportRequestHandler.processHeartbeat()`.
    pub fn process_heartbeat(&self) {
        trace!(
            remote = ?self.reverse_client.socket_address(),
            "Process heartbeat from {:?}",
            self.reverse_client.socket_address()
        );
        if let Err(err) = self.respond(Message::Request(RequestMessage::Heartbeat(Heartbeat))) {
            error!(
                remote = ?self.reverse_client.socket_address(),
                error = %err,
                "Error while invoking handler#respond() on heartbeat from {:?}",
                self.reverse_client.socket_address()
            );
        }
    }

    /// Sends a single protocol [`Message`] back to the remote peer.
    pub fn respond(&self, result: Message) -> CelebornResult<()> {
        let remote = self.reverse_client.socket_address();
        let res = self.reverse_client.send_message(result);
        if let Err(ref err) = res {
            warn!(
                remote = ?remote,
                error = %err,
                "Failed to send result to {:?}; closing connection",
                remote
            );
            self.reverse_client.close();
        }
        res
    }
}

impl MessageHandler<RequestMessage> for TransportRequestHandler {
    fn handle(&self, request: RequestMessage) -> CelebornResult<()> {
        dispatch_request(&self.reverse_client, self.msg_handler.as_ref(), request);
        Ok(())
    }

    fn channel_active(&self) {
        self.msg_handler.channel_active(&self.reverse_client);
    }

    fn exception_caught(&self, cause: &str) {
        self.msg_handler
            .exception_caught(cause, &self.reverse_client);
    }

    fn channel_inactive(&self) {
        self.msg_handler.channel_inactive(&self.reverse_client);
    }
}

// ---------------------------------------------------------------------------
// IdleState & TransportChannelHandler
// ---------------------------------------------------------------------------

/// Channel idle state classification mirroring `io.netty.handler.timeout.IdleState`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(clippy::enum_variant_names)]
pub enum IdleState {
    /// No inbound reads have occurred within the configured timeout.
    ReaderIdle,
    /// No outbound writes have occurred within the configured timeout.
    WriterIdle,
    /// Neither inbound reads nor outbound writes have occurred within the configured timeout.
    AllIdle,
}

/// Transport-level channel handler delegating inbound [`RequestMessage`]s to
/// [`TransportRequestHandler`], inbound [`ResponseMessage`]s to [`TransportResponseHandler`],
/// heartbeats, and idle-timeout enforcement.
///
/// Mirrors `org.apache.celeborn.common.network.server.TransportChannelHandler`.
pub struct TransportChannelHandler {
    client: TransportClient,
    response_handler: Arc<TransportResponseHandler>,
    request_handler: Arc<TransportRequestHandler>,
    request_timeout: Duration,
    close_idle_connections: bool,
    enable_heartbeat: bool,
    heartbeat_interval: Duration,
    transport_context: TransportContext,
    idle_lock: Mutex<()>,
}

impl fmt::Debug for TransportChannelHandler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransportChannelHandler")
            .field("client", &self.client)
            .field("request_timeout", &self.request_timeout)
            .field("close_idle_connections", &self.close_idle_connections)
            .field("enable_heartbeat", &self.enable_heartbeat)
            .field("heartbeat_interval", &self.heartbeat_interval)
            .finish()
    }
}

impl TransportChannelHandler {
    /// Creates a new `TransportChannelHandler`.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        client: TransportClient,
        response_handler: Arc<TransportResponseHandler>,
        request_handler: Arc<TransportRequestHandler>,
        request_timeout: Duration,
        close_idle_connections: bool,
        enable_heartbeat: bool,
        heartbeat_interval: Duration,
        transport_context: TransportContext,
    ) -> Self {
        Self {
            client,
            response_handler,
            request_handler,
            request_timeout,
            close_idle_connections,
            enable_heartbeat,
            heartbeat_interval,
            transport_context,
            idle_lock: Mutex::new(()),
        }
    }

    /// Returns the bidirectional [`TransportClient`] bound to this channel.
    #[inline]
    pub fn client(&self) -> &TransportClient {
        &self.client
    }

    /// Returns the channel's [`TransportResponseHandler`].
    #[inline]
    pub fn response_handler(&self) -> &Arc<TransportResponseHandler> {
        &self.response_handler
    }

    /// Returns the channel's [`TransportRequestHandler`].
    #[inline]
    pub fn request_handler(&self) -> &Arc<TransportRequestHandler> {
        &self.request_handler
    }

    /// Returns the configured request/connection timeout.
    #[inline]
    pub fn request_timeout(&self) -> Duration {
        self.request_timeout
    }

    /// Returns whether idle connections are closed upon timeout.
    #[inline]
    pub fn close_idle_connections(&self) -> bool {
        self.close_idle_connections
    }

    /// Returns whether periodic heartbeats are enabled on this channel.
    #[inline]
    pub fn enable_heartbeat(&self) -> bool {
        self.enable_heartbeat
    }

    /// Returns the configured heartbeat interval.
    #[inline]
    pub fn heartbeat_interval(&self) -> Duration {
        self.heartbeat_interval
    }

    /// Returns the owning [`TransportContext`].
    #[inline]
    pub fn transport_context(&self) -> &TransportContext {
        &self.transport_context
    }

    /// Notifies both request and response handlers that the channel is active.
    pub fn channel_active(&self) {
        self.request_handler.channel_active();
        self.response_handler.channel_active();
    }

    /// Notifies both request and response handlers that the channel is inactive.
    pub fn channel_inactive(&self) {
        self.request_handler.channel_inactive();
        self.response_handler.channel_inactive();
    }

    /// Handles an exception/error on the channel, notifies both handlers, and closes the client.
    pub fn exception_caught(&self, cause: &str) {
        warn!(
            remote = ?self.client.socket_address(),
            cause = %cause,
            "Exception in connection from {:?}: {}",
            self.client.socket_address(),
            cause
        );
        self.request_handler.exception_caught(cause);
        self.response_handler.exception_caught(cause);
        self.client.close();
    }

    /// Routes an inbound protocol [`Message`] to the appropriate handler.
    ///
    /// Mirrors `TransportChannelHandler.channelRead(...)`:
    /// - `Heartbeat` frames are echoed when `!enable_heartbeat` and are not passed to the
    ///   application `BaseMessageHandler`.
    /// - Other `RequestMessage` frames are dispatched to `request_handler`.
    /// - `ResponseMessage` frames are dispatched to `response_handler`.
    pub fn channel_read(&self, message: Message) {
        match message {
            Message::Request(RequestMessage::Heartbeat(_)) => {
                debug!(
                    remote = ?self.client.socket_address(),
                    "Received heartbeat from {:?}",
                    self.client.socket_address()
                );
                if !self.enable_heartbeat {
                    self.request_handler.process_heartbeat();
                }
            }
            Message::Request(req) => {
                let _ = self.request_handler.handle(req);
            }
            Message::Response(resp) => {
                self.response_handler.handle(resp);
            }
        }
    }

    /// Processes an idle-timeout event matching Netty `IdleStateHandler` semantics.
    ///
    /// Returns `true` if the connection was timed out and closed.
    pub fn handle_idle_event(&self, state: IdleState) -> bool {
        let _guard = self.idle_lock.lock();
        let expected_state = if self.enable_heartbeat {
            IdleState::ReaderIdle
        } else {
            IdleState::AllIdle
        };
        let is_actually_overdue =
            self.response_handler.elapsed_since_last_request() > self.request_timeout;

        if state == expected_state && is_actually_overdue {
            if self.response_handler.has_outstanding_requests() {
                error!(
                    remote = ?self.client.socket_address(),
                    timeout_ms = self.request_timeout.as_millis(),
                    module = %self.transport_context.conf().module_name(),
                    "Connection to {:?} has been quiet for {} ms while there are outstanding \
                     requests. Assuming the connection is dead, consider adjusting \
                     celeborn.{}.io.connectionTimeout if this is wrong.",
                    self.client.socket_address(),
                    self.request_timeout.as_millis(),
                    self.transport_context.conf().module_name()
                );
            }
            if self.close_idle_connections {
                self.client.time_out();
                self.client.close();
                return true;
            }
        }
        false
    }
}

// ---------------------------------------------------------------------------
// Connection Tracking & InboundMessageHandler Adapter
// ---------------------------------------------------------------------------

struct ActiveConnectionEntry {
    client: TransportClient,
    tracker: Arc<ConnectionTracker>,
}

struct ConnectionTracker {
    conn_id: u64,
    active_connections: Arc<DashMap<u64, ActiveConnectionEntry>>,
    msg_handler: Arc<dyn BaseMessageHandler>,
    permit: Mutex<Option<OwnedSemaphorePermit>>,
    inactive_notified: AtomicBool,
}

impl ConnectionTracker {
    fn new(
        conn_id: u64,
        active_connections: Arc<DashMap<u64, ActiveConnectionEntry>>,
        msg_handler: Arc<dyn BaseMessageHandler>,
        permit: OwnedSemaphorePermit,
    ) -> Self {
        Self {
            conn_id,
            active_connections,
            msg_handler,
            permit: Mutex::new(Some(permit)),
            inactive_notified: AtomicBool::new(false),
        }
    }

    #[inline]
    fn is_inactive(&self) -> bool {
        self.inactive_notified.load(Ordering::Acquire)
    }

    fn release_permit(&self) {
        let _ = self.permit.lock().take();
    }

    /// Ensures `channel_inactive`, active-map removal, and semaphore permit release happen
    /// exactly once for this connection regardless of whether closure originated from peer EOF,
    /// idle timeout, decode error, or `TransportServer::shutdown`.
    fn notify_inactive_once(&self, client: &TransportClient) {
        if self.inactive_notified.swap(true, Ordering::AcqRel) {
            return;
        }
        self.active_connections.remove(&self.conn_id);
        self.release_permit();
        self.msg_handler.channel_inactive(client);
    }
}

impl Drop for ConnectionTracker {
    fn drop(&mut self) {
        self.release_permit();
    }
}

struct RequestHandlerInboundAdapter {
    msg_handler: Arc<dyn BaseMessageHandler>,
    tracker: Option<Arc<ConnectionTracker>>,
}

impl RequestHandlerInboundAdapter {
    fn new(
        msg_handler: Arc<dyn BaseMessageHandler>,
        tracker: Option<Arc<ConnectionTracker>>,
    ) -> Self {
        Self {
            msg_handler,
            tracker,
        }
    }
}

impl InboundMessageHandler for RequestHandlerInboundAdapter {
    fn handle_request(&self, client: &TransportClient, request: RequestMessage) {
        // Heartbeats are already echoed by `TransportClient`'s reader loop when `!enable_heartbeat`
        // and must not be forwarded to application or SASL handlers.
        if matches!(request, RequestMessage::Heartbeat(_)) {
            return;
        }
        dispatch_request(client, self.msg_handler.as_ref(), request);
    }

    fn channel_active(&self, client: &TransportClient) {
        self.msg_handler.channel_active(client);
    }

    fn channel_inactive(&self, client: &TransportClient) {
        if let Some(ref tracker) = self.tracker {
            tracker.notify_inactive_once(client);
        } else {
            self.msg_handler.channel_inactive(client);
        }
    }

    fn exception_caught(&self, client: &TransportClient, cause: &str) {
        self.msg_handler.exception_caught(cause, client);
    }
}

// ---------------------------------------------------------------------------
// TransportContext & Builder
// ---------------------------------------------------------------------------

struct TransportContextInner {
    conf: TransportConf,
    msg_handler: Arc<dyn BaseMessageHandler>,
    close_idle_connections: bool,
    ssl_factory: Option<SslFactory>,
    channels_limiter: Option<ChannelsLimiter>,
    enable_heartbeat: bool,
    source: Option<Arc<AbstractSource>>,
    collect_fetch_chunk_detail_metrics: bool,
    max_connections: usize,
    outbound_queue_capacity: usize,
    max_outstanding_requests: usize,
    closed: AtomicBool,
}

/// Builder for configuring and constructing a [`TransportContext`].
pub struct TransportContextBuilder {
    conf: TransportConf,
    msg_handler: Arc<dyn BaseMessageHandler>,
    close_idle_connections: bool,
    channels_limiter: Option<ChannelsLimiter>,
    enable_heartbeat: bool,
    source: Option<Arc<AbstractSource>>,
    collect_fetch_chunk_detail_metrics: bool,
    ssl_factory: Option<SslFactory>,
    ssl_factory_explicit: bool,
    max_connections: usize,
    outbound_queue_capacity: usize,
    max_outstanding_requests: usize,
}

impl TransportContextBuilder {
    /// Creates a new builder with the module-scoped [`TransportConf`] and [`BaseMessageHandler`].
    pub fn new(conf: TransportConf, msg_handler: Arc<dyn BaseMessageHandler>) -> Self {
        Self {
            conf,
            msg_handler,
            close_idle_connections: false,
            channels_limiter: None,
            enable_heartbeat: false,
            source: None,
            collect_fetch_chunk_detail_metrics: false,
            ssl_factory: None,
            ssl_factory_explicit: false,
            max_connections: DEFAULT_MAX_CONNECTIONS,
            outbound_queue_capacity: DEFAULT_OUTBOUND_QUEUE_CAPACITY,
            max_outstanding_requests: DEFAULT_MAX_OUTSTANDING_REQUESTS,
        }
    }

    /// Configures whether idle connections are closed after `connection_timeout`.
    pub fn close_idle_connections(mut self, close: bool) -> Self {
        self.close_idle_connections = close;
        self
    }

    /// Attaches a [`ChannelsLimiter`] for read-pause backpressure.
    pub fn channels_limiter(mut self, limiter: ChannelsLimiter) -> Self {
        self.channels_limiter = Some(limiter);
        self
    }

    /// Optionally attaches a [`ChannelsLimiter`].
    pub fn channels_limiter_opt(mut self, limiter: Option<ChannelsLimiter>) -> Self {
        self.channels_limiter = limiter;
        self
    }

    /// Enables or disables periodic channel heartbeats.
    pub fn enable_heartbeat(mut self, enable: bool) -> Self {
        self.enable_heartbeat = enable;
        self
    }

    /// Attaches a metrics [`AbstractSource`].
    pub fn source(mut self, source: Arc<AbstractSource>) -> Self {
        self.source = Some(source);
        self
    }

    /// Optionally attaches a metrics [`AbstractSource`].
    pub fn source_opt(mut self, source: Option<Arc<AbstractSource>>) -> Self {
        self.source = source;
        self
    }

    /// Enables fetch-chunk transfer timing/size metrics on the frame encoder when a `source` is set.
    pub fn collect_fetch_chunk_detail_metrics(mut self, collect: bool) -> Self {
        self.collect_fetch_chunk_detail_metrics = collect;
        self
    }

    /// Explicitly injects an [`SslFactory`], bypassing automatic creation from `TransportConf`.
    pub fn ssl_factory(mut self, ssl_factory: Option<SslFactory>) -> Self {
        self.ssl_factory = ssl_factory;
        self.ssl_factory_explicit = true;
        self
    }

    /// Sets the maximum number of concurrent accepted connections on servers created from this
    /// context.
    pub fn max_connections(mut self, max: usize) -> Self {
        self.max_connections = max.max(1);
        self
    }

    /// Sets the bounded per-connection outbound frame queue capacity.
    pub fn outbound_queue_capacity(mut self, capacity: usize) -> Self {
        self.outbound_queue_capacity = capacity.max(1);
        self
    }

    /// Sets the maximum number of concurrent in-flight requests tracked per connection.
    pub fn max_outstanding_requests(mut self, max: usize) -> Self {
        self.max_outstanding_requests = max.max(1);
        self
    }

    /// Builds the [`TransportContext`], initializing [`SslFactory`] from `TransportConf` if SSL
    /// is enabled and no explicit factory was supplied.
    pub fn build(self) -> CelebornResult<TransportContext> {
        let ssl_factory = if self.ssl_factory_explicit {
            self.ssl_factory
        } else {
            SslFactory::from_transport_conf(&self.conf).map_err(|err| {
                CelebornError::invalid_config(format!(
                    "Failed to create SSLFactory for module {}: {err}",
                    self.conf.module_name()
                ))
            })?
        };

        if let Some(ref factory) = ssl_factory {
            info!(
                module = %self.conf.module_name(),
                has_keys = factory.has_key_managers(),
                "SSL factory created for module {}, has keys ? {}",
                self.conf.module_name(),
                factory.has_key_managers()
            );
        } else {
            info!(
                module = %self.conf.module_name(),
                "SSL not enabled for module = {}",
                self.conf.module_name()
            );
        }

        Ok(TransportContext {
            inner: Arc::new(TransportContextInner {
                conf: self.conf,
                msg_handler: self.msg_handler,
                close_idle_connections: self.close_idle_connections,
                ssl_factory,
                channels_limiter: self.channels_limiter,
                enable_heartbeat: self.enable_heartbeat,
                source: self.source,
                collect_fetch_chunk_detail_metrics: self.collect_fetch_chunk_detail_metrics,
                max_connections: self.max_connections,
                outbound_queue_capacity: self.outbound_queue_capacity,
                max_outstanding_requests: self.max_outstanding_requests,
                closed: AtomicBool::new(false),
            }),
        })
    }
}

/// Shared transport configuration and factory context for creating [`TransportServer`]s,
/// [`TransportClientFactory`] instances, and initializing bidirectional channel pipelines.
///
/// Mirrors `org.apache.celeborn.common.network.TransportContext`.
#[derive(Clone)]
pub struct TransportContext {
    inner: Arc<TransportContextInner>,
}

impl fmt::Debug for TransportContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransportContext")
            .field("module", &self.inner.conf.module_name())
            .field("close_idle_connections", &self.inner.close_idle_connections)
            .field("ssl_enabled", &self.ssl_encryption_enabled())
            .field("has_limiter", &self.inner.channels_limiter.is_some())
            .field("enable_heartbeat", &self.inner.enable_heartbeat)
            .field("max_connections", &self.inner.max_connections)
            .finish()
    }
}

impl TransportContext {
    /// Returns a [`TransportContextBuilder`] for configuring all transport context options.
    pub fn builder(
        conf: TransportConf,
        msg_handler: Arc<dyn BaseMessageHandler>,
    ) -> TransportContextBuilder {
        TransportContextBuilder::new(conf, msg_handler)
    }

    /// Creates a `TransportContext` with default options (`close_idle_connections = false`,
    /// `enable_heartbeat = false`, no limiter or metrics source).
    pub fn new(
        conf: TransportConf,
        msg_handler: Arc<dyn BaseMessageHandler>,
    ) -> CelebornResult<Self> {
        Self::builder(conf, msg_handler).build()
    }

    /// Creates a `TransportContext` with an explicit `close_idle_connections` setting.
    pub fn with_close_idle(
        conf: TransportConf,
        msg_handler: Arc<dyn BaseMessageHandler>,
        close_idle_connections: bool,
    ) -> CelebornResult<Self> {
        Self::builder(conf, msg_handler)
            .close_idle_connections(close_idle_connections)
            .build()
    }

    /// Creates a `TransportContext` matching the full Java constructor signature.
    pub fn with_options(
        conf: TransportConf,
        msg_handler: Arc<dyn BaseMessageHandler>,
        close_idle_connections: bool,
        channels_limiter: Option<ChannelsLimiter>,
        enable_heartbeat: bool,
        source: Option<Arc<AbstractSource>>,
    ) -> CelebornResult<Self> {
        Self::builder(conf, msg_handler)
            .close_idle_connections(close_idle_connections)
            .channels_limiter_opt(channels_limiter)
            .enable_heartbeat(enable_heartbeat)
            .source_opt(source)
            .build()
    }

    /// Returns the module-scoped [`TransportConf`].
    #[inline]
    pub fn conf(&self) -> &TransportConf {
        &self.inner.conf
    }

    /// Returns the application [`BaseMessageHandler`].
    #[inline]
    pub fn msg_handler(&self) -> &Arc<dyn BaseMessageHandler> {
        &self.inner.msg_handler
    }

    /// Returns the optional metrics [`AbstractSource`].
    #[inline]
    pub fn source(&self) -> Option<&Arc<AbstractSource>> {
        self.inner.source.as_ref()
    }

    /// Returns the optional [`ChannelsLimiter`].
    #[inline]
    pub fn channels_limiter(&self) -> Option<&ChannelsLimiter> {
        self.inner.channels_limiter.as_ref()
    }

    /// Returns the optional [`SslFactory`].
    #[inline]
    pub fn ssl_factory(&self) -> Option<&SslFactory> {
        self.inner.ssl_factory.as_ref()
    }

    /// Returns `true` if TLS encryption is enabled on this context.
    #[inline]
    pub fn ssl_encryption_enabled(&self) -> bool {
        self.inner.ssl_factory.is_some()
    }

    /// Returns whether idle connections are closed upon timeout.
    #[inline]
    pub fn close_idle_connections(&self) -> bool {
        self.inner.close_idle_connections
    }

    /// Returns whether periodic channel heartbeats are enabled.
    #[inline]
    pub fn enable_heartbeat(&self) -> bool {
        self.inner.enable_heartbeat
    }

    /// Returns whether fetch-chunk detail metrics are collected on frame encoding.
    #[inline]
    pub fn collect_fetch_chunk_detail_metrics(&self) -> bool {
        self.inner.collect_fetch_chunk_detail_metrics
    }

    /// Returns the configured maximum concurrent connections bound for servers.
    #[inline]
    pub fn max_connections(&self) -> usize {
        self.inner.max_connections
    }

    /// Returns the configured per-connection outbound queue capacity.
    #[inline]
    pub fn outbound_queue_capacity(&self) -> usize {
        self.inner.outbound_queue_capacity
    }

    /// Returns the configured maximum concurrent in-flight requests per connection.
    #[inline]
    pub fn max_outstanding_requests(&self) -> usize {
        self.inner.max_outstanding_requests
    }

    /// Creates a [`TransportClientFactory`] sharing this context's configuration, SSL factory,
    /// `ChannelsLimiter`, heartbeat/idle settings, metrics source, and bidirectional message
    /// handler.
    pub fn create_client_factory(
        &self,
        bootstraps: Vec<Arc<dyn TransportClientBootstrap>>,
    ) -> CelebornResult<TransportClientFactory> {
        let mut builder = TransportClientFactory::builder(self.inner.conf.clone())
            .client_bootstraps(bootstraps)
            .ssl_factory(self.inner.ssl_factory.clone())
            .close_idle_connections(self.inner.close_idle_connections)
            .enable_heartbeat(self.inner.enable_heartbeat)
            .outbound_queue_capacity(self.inner.outbound_queue_capacity)
            .max_outstanding_requests(self.inner.max_outstanding_requests)
            .inbound_handler(Arc::new(RequestHandlerInboundAdapter::new(
                Arc::clone(&self.inner.msg_handler),
                None,
            )));

        if let Some(ref limiter) = self.inner.channels_limiter {
            builder = builder.channels_limiter(limiter.clone());
        }
        if self.inner.collect_fetch_chunk_detail_metrics {
            if let Some(ref source) = self.inner.source {
                builder = builder.metrics_source(Arc::clone(source));
            }
        }
        builder.build()
    }

    /// Creates a [`TransportClientFactory`] with no client bootstraps.
    pub fn create_client_factory_default(&self) -> CelebornResult<TransportClientFactory> {
        self.create_client_factory(Vec::new())
    }

    /// Creates and binds a [`TransportServer`] on `(host, port)` with the provided server
    /// bootstraps (e.g., [`SaslServerBootstrap`]).
    pub async fn create_server(
        &self,
        host: Option<&str>,
        port: u16,
        bootstraps: Vec<Arc<dyn TransportServerBootstrap>>,
    ) -> CelebornResult<TransportServer> {
        TransportServer::bind(self.clone(), host, port, bootstraps).await
    }

    /// Creates and binds a [`TransportServer`] on wildcard address `0.0.0.0:port`.
    pub async fn create_server_on_port(
        &self,
        port: u16,
        bootstraps: Vec<Arc<dyn TransportServerBootstrap>>,
    ) -> CelebornResult<TransportServer> {
        self.create_server(None, port, bootstraps).await
    }

    /// Creates and binds a [`TransportServer`] on an ephemeral port (`0.0.0.0:0`) with no
    /// bootstraps (primarily for testing, mirroring `TransportContext.createServer()`).
    pub async fn create_server_default(&self) -> CelebornResult<TransportServer> {
        self.create_server(None, 0, Vec::new()).await
    }

    /// Initializes the async channel pipeline over an already-connected (and post-TLS handshake,
    /// if TLS is enabled) stream and returns its [`TransportChannelHandler`].
    ///
    /// Mirrors `TransportContext.initializePipeline(...)`.
    pub fn initialize_pipeline<S>(
        &self,
        stream: S,
        local_addr: Option<SocketAddr>,
        remote_addr: Option<SocketAddr>,
        resolved_msg_handler: Arc<dyn BaseMessageHandler>,
        is_client: bool,
    ) -> CelebornResult<TransportChannelHandler>
    where
        S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    {
        self.initialize_pipeline_internal(
            stream,
            local_addr,
            remote_addr,
            resolved_msg_handler,
            is_client,
            None,
        )
    }

    fn initialize_pipeline_internal<S>(
        &self,
        stream: S,
        local_addr: Option<SocketAddr>,
        remote_addr: Option<SocketAddr>,
        resolved_msg_handler: Arc<dyn BaseMessageHandler>,
        is_client: bool,
        tracker: Option<Arc<ConnectionTracker>>,
    ) -> CelebornResult<TransportChannelHandler>
    where
        S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    {
        if let Some(ref ssl) = self.inner.ssl_factory {
            if !is_client && !ssl.has_key_managers() {
                return Err(CelebornError::invalid_config(
                    "Not a client connection and no keys configured",
                ));
            }
        }

        let metrics_source = if self.inner.collect_fetch_chunk_detail_metrics {
            self.inner.source.clone()
        } else {
            None
        };

        let inbound_handler: Arc<dyn InboundMessageHandler> = Arc::new(
            RequestHandlerInboundAdapter::new(Arc::clone(&resolved_msg_handler), tracker),
        );

        let options = ConnectionOptions {
            is_tls: self.ssl_encryption_enabled(),
            close_idle_connections: self.inner.close_idle_connections,
            enable_heartbeat: self.inner.enable_heartbeat,
            outbound_queue_capacity: self.inner.outbound_queue_capacity,
            max_outstanding_requests: self.inner.max_outstanding_requests,
            metrics_source,
            inbound_handler: Some(inbound_handler),
        };

        let client = if let Some(ref limiter) = self.inner.channels_limiter {
            let limited = limiter.wrap_stream(stream);
            TransportClient::from_stream(
                limited,
                self.inner.conf.clone(),
                local_addr,
                remote_addr,
                options,
            )
        } else {
            TransportClient::from_stream(
                stream,
                self.inner.conf.clone(),
                local_addr,
                remote_addr,
                options,
            )
        };

        self.finish_pipeline_handler(client, resolved_msg_handler)
    }

    fn initialize_tcp_pipeline_internal(
        &self,
        stream: TcpStream,
        local_addr: Option<SocketAddr>,
        remote_addr: Option<SocketAddr>,
        resolved_msg_handler: Arc<dyn BaseMessageHandler>,
        is_client: bool,
        tracker: Option<Arc<ConnectionTracker>>,
    ) -> CelebornResult<TransportChannelHandler> {
        if let Some(ref ssl) = self.inner.ssl_factory {
            if !is_client && !ssl.has_key_managers() {
                return Err(CelebornError::invalid_config(
                    "Not a client connection and no keys configured",
                ));
            }
        }

        let metrics_source = if self.inner.collect_fetch_chunk_detail_metrics {
            self.inner.source.clone()
        } else {
            None
        };

        let inbound_handler: Arc<dyn InboundMessageHandler> = Arc::new(
            RequestHandlerInboundAdapter::new(Arc::clone(&resolved_msg_handler), tracker),
        );

        let options = ConnectionOptions {
            is_tls: self.ssl_encryption_enabled(),
            close_idle_connections: self.inner.close_idle_connections,
            enable_heartbeat: self.inner.enable_heartbeat,
            outbound_queue_capacity: self.inner.outbound_queue_capacity,
            max_outstanding_requests: self.inner.max_outstanding_requests,
            metrics_source,
            inbound_handler: Some(inbound_handler),
        };

        let client = TransportClient::from_tcp_stream(
            stream,
            self.inner.channels_limiter.as_ref(),
            self.inner.conf.clone(),
            local_addr,
            remote_addr,
            options,
        );

        self.finish_pipeline_handler(client, resolved_msg_handler)
    }

    fn finish_pipeline_handler(
        &self,
        client: TransportClient,
        resolved_msg_handler: Arc<dyn BaseMessageHandler>,
    ) -> CelebornResult<TransportChannelHandler> {
        let response_handler = Arc::clone(client.handler());
        let request_handler = Arc::new(TransportRequestHandler::new(
            client.clone(),
            resolved_msg_handler,
        ));
        let request_timeout = self
            .inner
            .conf
            .connection_timeout()
            .unwrap_or_else(|_| Duration::from_secs(240));
        let heartbeat_interval = self
            .inner
            .conf
            .channel_heartbeat_interval()
            .unwrap_or_else(|_| Duration::from_secs(60));

        Ok(TransportChannelHandler::new(
            client,
            response_handler,
            request_handler,
            request_timeout,
            self.inner.close_idle_connections,
            self.inner.enable_heartbeat,
            heartbeat_interval,
            self.clone(),
        ))
    }

    /// Destroys any background resources owned by this context (such as a reloading TLS
    /// truststore watcher). Safe to call multiple times.
    pub fn close(&self) {
        if !self.inner.closed.swap(true, Ordering::AcqRel) {
            if let Some(ref ssl) = self.inner.ssl_factory {
                ssl.destroy();
            }
        }
    }
}

// ---------------------------------------------------------------------------
// TransportServer
// ---------------------------------------------------------------------------

struct ServerShared {
    context: TransportContext,
    bootstraps: Vec<Arc<dyn TransportServerBootstrap>>,
    receive_buf: i32,
    send_buf: i32,
    ssl_handshake_timeout: Duration,
    connection_permits: Arc<Semaphore>,
    active_connections: Arc<DashMap<u64, ActiveConnectionEntry>>,
    next_conn_id: AtomicU64,
    total_accepted: AtomicU64,
    rejected_connections: AtomicU64,
    closed: AtomicBool,
    shutdown_notify: Notify,
}

impl ServerShared {
    #[inline]
    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    fn close_all_connections(&self) {
        let keys: Vec<u64> = self
            .active_connections
            .iter()
            .map(|entry| *entry.key())
            .collect();
        for key in keys {
            if let Some((_, entry)) = self.active_connections.remove(&key) {
                entry.client.close();
                entry.tracker.notify_inactive_once(&entry.client);
            }
        }
    }
}

/// Async Tokio TCP/TLS server for Celeborn's binary Netty-compatible transport protocol.
///
/// Mirrors `org.apache.celeborn.common.network.server.TransportServer`:
/// - Binds a configured `(host, port)` with `SO_REUSEADDR`, `SO_BACKLOG`, `TCP_NODELAY`,
///   `SO_KEEPALIVE`, and optional `SO_RCVBUF` / `SO_SNDBUF`.
/// - Enforces bounded concurrent connections via a semaphore (rejecting excess connections cleanly
///   without panicking).
/// - Performs asynchronous per-connection TLS handshakes (with timeout and strict rejection of
///   plaintext/malformed traffic on TLS ports) without stalling the accept loop.
/// - Runs all configured [`TransportServerBootstrap`]s (such as [`SaslServerBootstrap`]) per
///   accepted connection before activating frame dispatch.
/// - Integrates [`ChannelsLimiter`] read-pause backpressure, periodic heartbeats, and idle
///   connection enforcement.
pub struct TransportServer {
    shared: Arc<ServerShared>,
    local_addr: SocketAddr,
    accept_handle: Mutex<Option<JoinHandle<()>>>,
}

impl fmt::Debug for TransportServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransportServer")
            .field("module", &self.shared.context.conf().module_name())
            .field("local_addr", &self.local_addr)
            .field("active_connections", &self.active_connection_count())
            .field("ssl_enabled", &self.shared.context.ssl_encryption_enabled())
            .field("closed", &self.is_closed())
            .finish()
    }
}

impl TransportServer {
    /// Resolves `(host_to_bind, port_to_bind)`, binds the TCP listener, and starts the background
    /// accept loop.
    pub async fn bind(
        context: TransportContext,
        host_to_bind: Option<&str>,
        port_to_bind: u16,
        bootstraps: Vec<Arc<dyn TransportServerBootstrap>>,
    ) -> CelebornResult<Self> {
        let addr = resolve_bind_addr(host_to_bind, port_to_bind).await?;
        Self::bind_socket_addr(context, addr, bootstraps)
    }

    /// Binds directly to an already-resolved [`SocketAddr`] and starts the background accept loop.
    ///
    /// Must be called within an active Tokio runtime.
    pub fn bind_socket_addr(
        context: TransportContext,
        bind_addr: SocketAddr,
        bootstraps: Vec<Arc<dyn TransportServerBootstrap>>,
    ) -> CelebornResult<Self> {
        // Fail fast if TLS is enabled on the server without key material.
        if let Some(ssl) = context.ssl_factory() {
            if !ssl.has_key_managers() {
                return Err(CelebornError::invalid_config(
                    "Not a client connection and no keys configured",
                ));
            }
        }

        let conf = context.conf();
        let backlog = conf.backlog().unwrap_or(0);
        let effective_backlog = if backlog > 0 {
            backlog
        } else {
            DEFAULT_SERVER_BACKLOG
        };
        let receive_buf = conf.receive_buf().unwrap_or(0);
        let send_buf = conf.send_buf().unwrap_or(0);
        let ssl_handshake_timeout = conf
            .ssl_handshake_timeout()
            .unwrap_or_else(|_| Duration::from_secs(10));
        let max_connections = context.max_connections().max(1);

        let listener = bind_tcp_listener(bind_addr, effective_backlog)?;
        let local_addr = listener.local_addr()?;

        debug!(
            module = %conf.module_name(),
            addr = %local_addr,
            ssl = context.ssl_encryption_enabled(),
            bootstraps = bootstraps.len(),
            max_connections,
            "Shuffle server started on {}",
            local_addr
        );

        let shared = Arc::new(ServerShared {
            context,
            bootstraps,
            receive_buf,
            send_buf,
            ssl_handshake_timeout,
            connection_permits: Arc::new(Semaphore::new(max_connections)),
            active_connections: Arc::new(DashMap::new()),
            next_conn_id: AtomicU64::new(1),
            total_accepted: AtomicU64::new(0),
            rejected_connections: AtomicU64::new(0),
            closed: AtomicBool::new(false),
            shutdown_notify: Notify::new(),
        });

        let accept_shared = Arc::clone(&shared);
        let handle = tokio::spawn(async move {
            run_accept_loop(listener, local_addr, accept_shared).await;
        });

        Ok(Self {
            shared,
            local_addr,
            accept_handle: Mutex::new(Some(handle)),
        })
    }

    /// Returns the bound listening port (mirrors `TransportServer.getPort()`).
    #[inline]
    pub fn port(&self) -> u16 {
        self.local_addr.port()
    }

    /// Returns the bound listening [`SocketAddr`].
    #[inline]
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Returns the [`TransportContext`] backing this server.
    #[inline]
    pub fn context(&self) -> &TransportContext {
        &self.shared.context
    }

    /// Returns the number of currently active accepted connections.
    #[inline]
    pub fn active_connection_count(&self) -> usize {
        self.shared.active_connections.len()
    }

    /// Returns the cumulative number of connections accepted by this server.
    #[inline]
    pub fn total_accepted_connections(&self) -> u64 {
        self.shared.total_accepted.load(Ordering::Relaxed)
    }

    /// Returns the cumulative number of connections rejected due to reaching `max_connections`.
    #[inline]
    pub fn rejected_connections(&self) -> u64 {
        self.shared.rejected_connections.load(Ordering::Relaxed)
    }

    /// Returns `true` if [`Self::close`] or [`Self::shutdown`] has been invoked.
    #[inline]
    pub fn is_closed(&self) -> bool {
        self.shared.is_closed()
    }

    /// Shuts down the server gracefully (mirrors `TransportServer.close()`).
    pub fn close(&self) {
        self.shutdown(CelebornExitKind::WORKER_GRACEFUL_SHUTDOWN);
    }

    /// Synchronously stops accepting new connections and closes all active connections.
    ///
    /// Mirrors `TransportServer.shutdown(int exitKind)`. Safe to call multiple times.
    pub fn shutdown(&self, exit_kind: i32) {
        let was_closed = self.shared.closed.swap(true, Ordering::AcqRel);
        if !was_closed {
            debug!(
                addr = %self.local_addr,
                exit_kind,
                "Shutting down TransportServer on {}",
                self.local_addr
            );
            self.shared.shutdown_notify.notify_waiters();
        }
        if let Some(handle) = self.accept_handle.lock().take() {
            handle.abort();
        }
        self.shared.close_all_connections();
    }

    /// Asynchronously stops the listener, awaits accept-loop shutdown (freeing the bound port),
    /// and closes all active connections.
    pub async fn shutdown_async(&self, exit_kind: i32) {
        let was_closed = self.shared.closed.swap(true, Ordering::AcqRel);
        if !was_closed {
            debug!(
                addr = %self.local_addr,
                exit_kind,
                "Shutting down TransportServer asynchronously on {}",
                self.local_addr
            );
            self.shared.shutdown_notify.notify_waiters();
        }

        let handle = self.accept_handle.lock().take();
        if let Some(handle) = handle {
            let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;
        }

        if exit_kind == CelebornExitKind::WORKER_GRACEFUL_SHUTDOWN
            && !self.shared.active_connections.is_empty()
        {
            // Brief bounded pause to let in-flight outbound replies flush before closing channels.
            tokio::time::sleep(DEFAULT_GRACEFUL_SHUTDOWN_DRAIN).await;
        }
        self.shared.close_all_connections();
    }
}

impl Drop for TransportServer {
    fn drop(&mut self) {
        self.shutdown(CelebornExitKind::EXIT_IMMEDIATELY);
    }
}

// ---------------------------------------------------------------------------
// Socket Binding & Accept Loop
// ---------------------------------------------------------------------------

async fn resolve_bind_addr(host: Option<&str>, port: u16) -> CelebornResult<SocketAddr> {
    match host.map(str::trim).filter(|s| !s.is_empty()) {
        None => Ok(SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), port)),
        Some(h) => {
            if let Ok(ip) = h.parse::<IpAddr>() {
                return Ok(SocketAddr::new(ip, port));
            }
            let mut addrs = tokio::net::lookup_host((h, port)).await?;
            addrs.next().ok_or_else(|| {
                CelebornError::invalid_config(format!("Failed to resolve bind host '{h}:{port}'"))
            })
        }
    }
}

#[cfg(not(test))]
type ServerListener = TcpListener;
#[cfg(test)]
type ServerListener = crate::transport::test_net::TestListener;

#[cfg(not(test))]
type ServerStream = TcpStream;
#[cfg(test)]
type ServerStream = crate::transport::test_net::TestStream;

#[cfg(not(test))]
fn bind_tcp_listener(bind_addr: SocketAddr, backlog: i32) -> CelebornResult<ServerListener> {
    let domain = match bind_addr {
        SocketAddr::V4(_) => Domain::IPV4,
        SocketAddr::V6(_) => Domain::IPV6,
    };
    let socket = Socket::new(domain, Type::STREAM, Some(Protocol::TCP))?;
    #[cfg(not(windows))]
    {
        socket.set_reuse_address(true)?;
    }
    socket.set_nonblocking(true)?;
    socket.bind(&SockAddr::from(bind_addr))?;
    socket.listen(backlog.max(1))?;

    let std_listener: std::net::TcpListener = socket.into();
    let listener = TcpListener::from_std(std_listener)?;
    Ok(listener)
}

#[cfg(test)]
fn bind_tcp_listener(bind_addr: SocketAddr, backlog: i32) -> CelebornResult<ServerListener> {
    Ok(crate::transport::test_net::TestListener::bind_socket_addr(
        bind_addr, backlog,
    )?)
}

#[cfg(not(test))]
fn configure_accepted_stream(stream: &ServerStream, receive_buf: i32, send_buf: i32) {
    configure_accepted_socket(stream, receive_buf, send_buf);
}

#[cfg(test)]
fn configure_accepted_stream(stream: &ServerStream, receive_buf: i32, send_buf: i32) {
    if let Some(tcp) = stream.as_tcp() {
        configure_accepted_socket(tcp, receive_buf, send_buf);
    }
}

fn configure_accepted_socket(stream: &TcpStream, receive_buf: i32, send_buf: i32) {
    if let Err(err) = stream.set_nodelay(true) {
        debug!(error = %err, "Failed to set TCP_NODELAY on accepted socket");
    }
    let sock_ref = SockRef::from(stream);
    if let Err(err) = sock_ref.set_keepalive(true) {
        debug!(error = %err, "Failed to set SO_KEEPALIVE on accepted socket");
    }
    if receive_buf > 0 {
        if let Err(err) = sock_ref.set_recv_buffer_size(receive_buf as usize) {
            debug!(
                receive_buf,
                error = %err,
                "Failed to set SO_RCVBUF on accepted socket"
            );
        }
    }
    if send_buf > 0 {
        if let Err(err) = sock_ref.set_send_buffer_size(send_buf as usize) {
            debug!(
                send_buf,
                error = %err,
                "Failed to set SO_SNDBUF on accepted socket"
            );
        }
    }
}

async fn run_accept_loop(
    listener: ServerListener,
    local_addr: SocketAddr,
    shared: Arc<ServerShared>,
) {
    loop {
        if shared.is_closed() {
            break;
        }

        let shutdown_fut = shared.shutdown_notify.notified();
        tokio::pin!(shutdown_fut);

        let accept_res = tokio::select! {
            biased;
            _ = &mut shutdown_fut => break,
            res = listener.accept() => res,
        };

        let (stream, remote_addr) = match accept_res {
            Ok(pair) => pair,
            Err(err) => {
                if shared.is_closed() {
                    break;
                }
                warn!(
                    local = %local_addr,
                    error = %err,
                    "Error accepting connection on {}",
                    local_addr
                );
                // Brief backoff on transient EMFILE/ENFILE errors to avoid tight spin.
                tokio::time::sleep(Duration::from_millis(10)).await;
                continue;
            }
        };

        let Ok(permit) = Arc::clone(&shared.connection_permits).try_acquire_owned() else {
            let rejected = shared.rejected_connections.fetch_add(1, Ordering::Relaxed) + 1;
            warn!(
                local = %local_addr,
                remote = %remote_addr,
                max_connections = shared.context.max_connections(),
                rejected,
                "Rejecting connection from {} because server reached max_connections limit",
                remote_addr
            );
            drop(stream);
            continue;
        };

        shared.total_accepted.fetch_add(1, Ordering::Relaxed);
        configure_accepted_stream(&stream, shared.receive_buf, shared.send_buf);

        let conn_shared = Arc::clone(&shared);
        tokio::spawn(async move {
            handle_accepted_connection(stream, local_addr, remote_addr, permit, conn_shared).await;
        });
    }

    drop(listener);
}

async fn handle_accepted_connection(
    stream: ServerStream,
    local_addr: SocketAddr,
    remote_addr: SocketAddr,
    permit: OwnedSemaphorePermit,
    shared: Arc<ServerShared>,
) {
    if shared.is_closed() {
        drop(permit);
        return;
    }

    // Apply all server bootstraps per connection BEFORE activating frame reading so
    // authentication handlers (e.g. SaslRpcHandler) wrap the handler with zero race window.
    let mut resolved_handler = Arc::clone(shared.context.msg_handler());
    debug!(
        bootstraps = shared.bootstraps.len(),
        remote = %remote_addr,
        "Initializing accepted channel with {} bootstraps",
        shared.bootstraps.len()
    );
    for bootstrap in &shared.bootstraps {
        resolved_handler = bootstrap.do_bootstrap(Some(remote_addr), resolved_handler);
    }

    let conn_id = shared.next_conn_id.fetch_add(1, Ordering::Relaxed);
    let tracker = Arc::new(ConnectionTracker::new(
        conn_id,
        Arc::clone(&shared.active_connections),
        Arc::clone(&resolved_handler),
        permit,
    ));

    let channel_handler = if let Some(ssl_factory) = shared.context.ssl_factory() {
        let handshake_timeout = shared.ssl_handshake_timeout;
        let tls_stream = match ssl_factory
            .accept_with_timeout(stream, handshake_timeout)
            .await
        {
            Ok(tls) => tls,
            Err(err) => {
                warn!(
                    remote = %remote_addr,
                    error = %err,
                    "TLS handshake failed for connection from {}; closing",
                    remote_addr
                );
                tracker.release_permit();
                return;
            }
        };

        if shared.is_closed() {
            tracker.release_permit();
            return;
        }

        match shared.context.initialize_pipeline_internal(
            tls_stream,
            Some(local_addr),
            Some(remote_addr),
            resolved_handler,
            false,
            Some(Arc::clone(&tracker)),
        ) {
            Ok(handler) => handler,
            Err(err) => {
                error!(
                    remote = %remote_addr,
                    error = %err,
                    "Failed to initialize TLS server pipeline for {}",
                    remote_addr
                );
                tracker.release_permit();
                return;
            }
        }
    } else {
        #[cfg(not(test))]
        let init_res = shared.context.initialize_tcp_pipeline_internal(
            stream,
            Some(local_addr),
            Some(remote_addr),
            resolved_handler,
            false,
            Some(Arc::clone(&tracker)),
        );
        #[cfg(test)]
        let init_res = match stream {
            crate::transport::test_net::TestStream::Tcp(tcp) => {
                shared.context.initialize_tcp_pipeline_internal(
                    tcp,
                    Some(local_addr),
                    Some(remote_addr),
                    resolved_handler,
                    false,
                    Some(Arc::clone(&tracker)),
                )
            }
            other => shared.context.initialize_pipeline_internal(
                other,
                Some(local_addr),
                Some(remote_addr),
                resolved_handler,
                false,
                Some(Arc::clone(&tracker)),
            ),
        };
        match init_res {
            Ok(handler) => handler,
            Err(err) => {
                error!(
                    remote = %remote_addr,
                    error = %err,
                    "Failed to initialize server pipeline for {}",
                    remote_addr
                );
                tracker.release_permit();
                return;
            }
        }
    };

    let client = channel_handler.client().clone();
    shared.active_connections.insert(
        conn_id,
        ActiveConnectionEntry {
            client: client.clone(),
            tracker: Arc::clone(&tracker),
        },
    );

    // Guard against concurrent shutdown or instantaneous EOF between pipeline start and insertion.
    if tracker.is_inactive() || shared.is_closed() {
        if let Some((_, entry)) = shared.active_connections.remove(&conn_id) {
            entry.client.close();
            entry.tracker.notify_inactive_once(&entry.client);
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

    use crate::common::conf::{transport_module, CelebornConf};
    use crate::proto::pb::{MessageType as ProtoMessageType, PbChunkFetchRequest, PbStreamHandler};
    use crate::proto::TransportMessage;
    use prost::Message as ProstMessage;
    use tempfile::TempDir;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::sync::Notify as AsyncNotify;

    use crate::transport::buffers::ManagedBuffer;
    use crate::transport::client::{chunk_callback, rpc_callback, SaslClientBootstrap};
    use crate::transport::protocol::{
        ChunkFetchRequest, ChunkFetchSuccess, MessageEncoder, OneWayMessage, PushData,
        PushMergedData, StreamChunkSlice,
    };
    use crate::transport::sasl::{SaslCredentials, SecretRegistry, SecretRegistryImpl, ANONYMOUS};
    use crate::transport::tls::{
        generate_ca_signed_certificate, generate_self_signed_certificate, write_pkcs12_keystore,
        write_pkcs12_truststore, SelfSignedCertificateConfig,
    };
    use tokio_util::codec::Encoder;

    fn test_transport_conf(module: &str) -> TransportConf {
        let conf = CelebornConf::new();
        TransportConf::new(module, conf)
    }

    struct EchoAndDispatchHandler {
        registered: AtomicBool,
        active_count: AtomicUsize,
        inactive_count: AtomicUsize,
        exception_count: AtomicUsize,
        one_way_received: Mutex<Vec<Bytes>>,
        push_received: Mutex<Vec<(String, i32, Bytes)>>,
        merged_push_received: Mutex<Vec<(String, Vec<String>, Bytes)>>,
        last_client_id: Mutex<Option<String>>,
        one_way_notify: AsyncNotify,
        inactive_notify: AsyncNotify,
        /// Optional appId to enforce via `check_auth` on every RPC/push.
        required_app_id: Option<String>,
        /// Optional reverse RPC payload to send back to the client upon receiving a trigger RPC.
        reverse_rpc_trigger: Option<Bytes>,
    }

    impl EchoAndDispatchHandler {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                registered: AtomicBool::new(true),
                active_count: AtomicUsize::new(0),
                inactive_count: AtomicUsize::new(0),
                exception_count: AtomicUsize::new(0),
                one_way_received: Mutex::new(Vec::new()),
                push_received: Mutex::new(Vec::new()),
                merged_push_received: Mutex::new(Vec::new()),
                last_client_id: Mutex::new(None),
                one_way_notify: AsyncNotify::new(),
                inactive_notify: AsyncNotify::new(),
                required_app_id: None,
                reverse_rpc_trigger: None,
            })
        }

        fn with_required_app(app_id: impl Into<String>) -> Arc<Self> {
            let mut h = Arc::try_unwrap(Self::new()).ok().unwrap();
            h.required_app_id = Some(app_id.into());
            Arc::new(h)
        }

        fn with_reverse_rpc_trigger(trigger: Bytes) -> Arc<Self> {
            let mut h = Arc::try_unwrap(Self::new()).ok().unwrap();
            h.reverse_rpc_trigger = Some(trigger);
            Arc::new(h)
        }
    }

    impl BaseMessageHandler for EchoAndDispatchHandler {
        fn receive(&self, client: &TransportClient, msg: RequestMessage) -> CelebornResult<()> {
            *self.last_client_id.lock() = client.client_id();
            if let Some(ref app_id) = self.required_app_id {
                self.check_auth(client, app_id)?;
            }
            match msg {
                RequestMessage::OneWayMessage(ow) => {
                    let bytes = ow.body.to_bytes()?;
                    self.one_way_received.lock().push(bytes);
                    self.one_way_notify.notify_waiters();
                    Ok(())
                }
                RequestMessage::PushData(pd) => {
                    let bytes = pd.body.to_bytes()?;
                    self.push_received
                        .lock()
                        .push((pd.shuffle_key.clone(), pd.mode as i32, bytes));
                    let ack = Message::Response(ResponseMessage::RpcResponse(RpcResponse::new(
                        pd.request_id,
                        ManagedBuffer::from_bytes(Bytes::from_static(&[0u8])),
                    )));
                    client.send_message(ack)
                }
                RequestMessage::PushMergedData(pmd) => {
                    let bytes = pmd.body.to_bytes()?;
                    self.merged_push_received.lock().push((
                        pmd.shuffle_key.clone(),
                        pmd.partition_unique_ids.clone(),
                        bytes,
                    ));
                    let ack = Message::Response(ResponseMessage::RpcResponse(RpcResponse::new(
                        pmd.request_id,
                        ManagedBuffer::from_bytes(Bytes::from_static(&[0u8])),
                    )));
                    client.send_message(ack)
                }
                RequestMessage::ChunkFetchRequest(cfr) => {
                    let payload = format!(
                        "chunk-{}-{}",
                        cfr.stream_chunk_slice.stream_id, cfr.stream_chunk_slice.chunk_index
                    );
                    let resp = Message::Response(ResponseMessage::ChunkFetchSuccess(
                        ChunkFetchSuccess::new(
                            cfr.stream_chunk_slice,
                            ManagedBuffer::from_bytes(Bytes::from(payload)),
                        ),
                    ));
                    client.send_message(resp)
                }
                other => Err(CelebornError::runtime(format!(
                    "Unexpected request type: {}",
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
            *self.last_client_id.lock() = client.client_id();
            if let Some(ref app_id) = self.required_app_id {
                self.check_auth(client, app_id)?;
            }
            let RequestMessage::RpcRequest(rpc) = msg else {
                return Err(CelebornError::runtime("Expected RpcRequest"));
            };
            let body = rpc.body.to_bytes()?;
            // Handle Celeborn 0.7.0 PbChunkFetchRequest sent inside RpcRequest by `fetch_chunk_async`.
            if let Ok(tm) = TransportMessage::from_bytes(body.clone()) {
                if tm.message_type() == Some(ProtoMessageType::ChunkFetchRequest) {
                    if let Ok(pb_req) = PbChunkFetchRequest::decode(tm.payload()) {
                        if let Some(pb_slice) = pb_req.stream_chunk_slice {
                            let slice = StreamChunkSlice::from_proto(&pb_slice);
                            let payload =
                                format!("chunk-{}-{}", slice.stream_id, slice.chunk_index);
                            let resp = Message::Response(ResponseMessage::ChunkFetchSuccess(
                                ChunkFetchSuccess::new(
                                    slice,
                                    ManagedBuffer::from_bytes(Bytes::from(payload)),
                                ),
                            ));
                            return client.send_message(resp);
                        }
                    }
                }
            }
            if body.as_ref() == b"FAIL_ERR" {
                return Err(CelebornError::runtime("boom-from-return"));
            }
            if body.as_ref() == b"FAIL_CB" {
                callback.on_failure(CelebornError::runtime("boom-from-callback"));
                return Ok(());
            }
            if let Some(ref trigger) = self.reverse_rpc_trigger {
                if body == *trigger {
                    // Send an RPC from server back to client on the same bidirectional channel.
                    let reverse_client = client.clone();
                    tokio::spawn(async move {
                        let reply = reverse_client
                            .send_rpc_async(
                                Bytes::from_static(b"server-to-client"),
                                Duration::from_secs(5),
                            )
                            .await;
                        match reply {
                            Ok(resp) => callback.on_success(resp),
                            Err(err) => callback.on_failure(err),
                        }
                    });
                    return Ok(());
                }
            }
            let mut resp = Vec::with_capacity(5 + body.len());
            resp.extend_from_slice(b"echo:");
            resp.extend_from_slice(&body);
            callback.on_success(Bytes::from(resp));
            Ok(())
        }

        fn check_registered(&self) -> bool {
            self.registered.load(Ordering::Acquire)
        }

        fn channel_active(&self, _client: &TransportClient) {
            self.active_count.fetch_add(1, Ordering::AcqRel);
        }

        fn channel_inactive(&self, _client: &TransportClient) {
            self.inactive_count.fetch_add(1, Ordering::AcqRel);
            self.inactive_notify.notify_waiters();
        }

        fn exception_caught(&self, _cause: &str, _client: &TransportClient) {
            self.exception_count.fetch_add(1, Ordering::AcqRel);
        }
    }

    #[tokio::test]
    async fn plain_tcp_rpc_oneway_push_fetch_and_bidirectional() {
        let handler = EchoAndDispatchHandler::with_reverse_rpc_trigger(Bytes::from_static(
            b"TRIGGER_REVERSE",
        ));
        let server_ctx = TransportContext::new(
            test_transport_conf(transport_module::PUSH_MODULE),
            handler.clone(),
        )
        .unwrap();
        let server = server_ctx
            .create_server(Some("127.0.0.1"), 0, Vec::new())
            .await
            .unwrap();
        assert!(server.port() > 0);
        assert_eq!(server.local_addr().ip(), IpAddr::V4(Ipv4Addr::LOCALHOST));

        // Client context with its own handler to answer server-initiated reverse RPCs.
        let client_handler = EchoAndDispatchHandler::new();
        let client_ctx = TransportContext::new(
            test_transport_conf(transport_module::PUSH_MODULE),
            client_handler,
        )
        .unwrap();
        let factory = client_ctx.create_client_factory_default().unwrap();
        let client = factory
            .create_client("127.0.0.1", server.port())
            .await
            .unwrap();

        // 1. RpcRequest -> RpcResponse
        let resp = client
            .send_rpc_async(Bytes::from_static(b"hello-world"), Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(resp, Bytes::from_static(b"echo:hello-world"));

        // 2. RpcFailure from Err return and from callback.on_failure
        let err1 = client
            .send_rpc_async(Bytes::from_static(b"FAIL_ERR"), Duration::from_secs(5))
            .await
            .unwrap_err();
        assert!(err1.to_string().contains("boom-from-return"));

        let err2 = client
            .send_rpc_async(Bytes::from_static(b"FAIL_CB"), Duration::from_secs(5))
            .await
            .unwrap_err();
        assert!(err2.to_string().contains("boom-from-callback"));

        // 3. OneWayMessage
        client.send(Bytes::from_static(b"fire-and-forget")).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if !handler.one_way_received.lock().is_empty() {
                    break;
                }
                handler.one_way_notify.notified().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            handler.one_way_received.lock()[0],
            Bytes::from_static(b"fire-and-forget")
        );

        // 4. PushData
        let pd = PushData::new(
            0,
            "app1-0".to_string(),
            "0-0".to_string(),
            ManagedBuffer::from_bytes(Bytes::from_static(b"push-payload")),
        );
        let ack = client
            .push_data_async(pd, Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(ack, Bytes::from_static(&[0u8]));
        assert_eq!(handler.push_received.lock().len(), 1);
        assert_eq!(
            handler.push_received.lock()[0].2,
            Bytes::from_static(b"push-payload")
        );

        // 5. PushMergedData
        let pmd = PushMergedData::new(
            0,
            "app1-0".to_string(),
            vec!["0-0".to_string(), "1-0".to_string()],
            vec![0, 4],
            ManagedBuffer::from_bytes(Bytes::from_static(b"aaaabbbb")),
        );
        let merged_ack = client
            .push_merged_data_async(pmd, Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(merged_ack, Bytes::from_static(&[0u8]));
        assert_eq!(handler.merged_push_received.lock().len(), 1);

        // 6. ChunkFetchRequest -> ChunkFetchSuccess (both modern PbChunkFetchRequest & legacy frame)
        let buf = client
            .fetch_chunk_async(42, 3, 0, i32::MAX, Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(buf.to_bytes().unwrap(), Bytes::from_static(b"chunk-42-3"));

        // Legacy binary ChunkFetchRequest frame also routes to BaseMessageHandler::receive.
        let legacy_slice = StreamChunkSlice::new(43, 5);
        let (legacy_tx, legacy_rx) = tokio::sync::oneshot::channel::<Bytes>();
        let legacy_tx = Mutex::new(Some(legacy_tx));
        client.handler().add_fetch_request(
            legacy_slice,
            crate::transport::client::FetchRequestInfo::with_timeout(
                Duration::from_secs(5),
                chunk_callback(
                    move |_idx, buf| {
                        if let Some(tx) = legacy_tx.lock().take() {
                            let _ = tx.send(buf.to_bytes().unwrap());
                        }
                    },
                    |_idx, err| panic!("unexpected legacy fetch error: {err}"),
                ),
            ),
        );
        client
            .send_message(Message::Request(RequestMessage::ChunkFetchRequest(
                ChunkFetchRequest::new(legacy_slice),
            )))
            .unwrap();
        let legacy_bytes = tokio::time::timeout(Duration::from_secs(5), legacy_rx)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(legacy_bytes, Bytes::from_static(b"chunk-43-5"));

        // 7. Bidirectional server -> client RPC over the same connection
        let reverse_resp = client
            .send_rpc_async(
                Bytes::from_static(b"TRIGGER_REVERSE"),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
        assert_eq!(reverse_resp, Bytes::from_static(b"echo:server-to-client"));

        assert_eq!(server.active_connection_count(), 1);
        assert_eq!(handler.active_count.load(Ordering::Acquire), 1);

        factory.close();
        server
            .shutdown_async(CelebornExitKind::WORKER_GRACEFUL_SHUTDOWN)
            .await;
        assert_eq!(server.active_connection_count(), 0);
        assert_eq!(handler.inactive_count.load(Ordering::Acquire), 1);
    }

    #[tokio::test]
    async fn unregistered_worker_rejects_rpc_and_chunk_fetch_and_ignores_oneway() {
        let handler = EchoAndDispatchHandler::new();
        handler.registered.store(false, Ordering::Release);

        let ctx = TransportContext::new(
            test_transport_conf(transport_module::FETCH_MODULE),
            handler.clone(),
        )
        .unwrap();
        let server = ctx
            .create_server(Some("127.0.0.1"), 0, Vec::new())
            .await
            .unwrap();
        let factory = ctx.create_client_factory_default().unwrap();
        let client = factory
            .create_client("127.0.0.1", server.port())
            .await
            .unwrap();

        let rpc_err = client
            .send_rpc_async(Bytes::from_static(b"hello"), Duration::from_secs(5))
            .await
            .unwrap_err();
        assert!(
            rpc_err.to_string().contains("Worker Not Registered!"),
            "unexpected rpc error: {rpc_err}"
        );

        // Legacy binary ChunkFetchRequest receives ChunkFetchFailure("Worker Not Registered!").
        let slice = StreamChunkSlice::new(7, 1);
        let (fetch_tx, fetch_rx) = tokio::sync::oneshot::channel();
        let fetch_tx = Mutex::new(Some(fetch_tx));
        client.handler().add_fetch_request(
            slice,
            crate::transport::client::FetchRequestInfo::with_timeout(
                Duration::from_secs(5),
                chunk_callback(
                    |_idx, _buf| panic!("expected ChunkFetchFailure when worker is unregistered"),
                    move |_idx, err| {
                        if let Some(tx) = fetch_tx.lock().take() {
                            let _ = tx.send(err);
                        }
                    },
                ),
            ),
        );
        client
            .send_message(Message::Request(RequestMessage::ChunkFetchRequest(
                ChunkFetchRequest::new(slice),
            )))
            .unwrap();
        let fetch_err = tokio::time::timeout(Duration::from_secs(5), fetch_rx)
            .await
            .unwrap()
            .unwrap();
        assert!(
            fetch_err.to_string().contains("Worker Not Registered!"),
            "unexpected fetch error: {fetch_err}"
        );

        client.send(Bytes::from_static(b"ignored-oneway")).unwrap();
        // FIFO barrier over the same TCP stream: receiving this RpcFailure proves the preceding
        // OneWayMessage was already processed while `registered == false`.
        let barrier_err = client
            .send_rpc_async(Bytes::from_static(b"barrier"), Duration::from_secs(5))
            .await
            .unwrap_err();
        assert!(barrier_err.to_string().contains("Worker Not Registered!"));

        // Flip to registered and verify requests succeed afterward.
        handler.registered.store(true, Ordering::Release);
        let ok = client
            .send_rpc_async(Bytes::from_static(b"now-ready"), Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(ok, Bytes::from_static(b"echo:now-ready"));
        assert!(handler.one_way_received.lock().is_empty());

        factory.close();
        server
            .shutdown_async(CelebornExitKind::EXIT_IMMEDIATELY)
            .await;
    }

    #[tokio::test]
    async fn tls_server_pkcs12_roundtrip_and_plaintext_rejection() {
        let dir = TempDir::new().unwrap();
        let ca = generate_self_signed_certificate(&SelfSignedCertificateConfig {
            common_name: "celeborn-test-ca".to_string(),
            is_ca: true,
            ..Default::default()
        })
        .unwrap();
        let now_unix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let server_cert = generate_ca_signed_certificate(
            "celeborn-test-ca",
            &ca,
            &SelfSignedCertificateConfig {
                common_name: "localhost".to_string(),
                san_dns_names: vec!["localhost".to_string()],
                san_ip_addrs: vec![IpAddr::V4(Ipv4Addr::LOCALHOST)],
                ..Default::default()
            },
            now_unix.saturating_sub(60),
            now_unix + 86_400,
        )
        .unwrap();

        let ks_path = dir.path().join("server.jks");
        let ts_path = dir.path().join("truststore.jks");
        write_pkcs12_keystore(&ks_path, "celeborn", &server_cert, "changeit").unwrap();
        write_pkcs12_truststore(&ts_path, &[("ca", ca.cert_chain()[0].clone())], "changeit")
            .unwrap();

        let server_ssl = SslFactory::builder()
            .requested_protocol(Some("TLSv1.3".to_string()))
            .key_store(Some(ks_path), Some("changeit".to_string()))
            .trust_store(
                Some(ts_path.clone()),
                Some("changeit".to_string()),
                false,
                Duration::from_secs(10),
            )
            .handshake_timeout(Duration::from_secs(2))
            .build()
            .unwrap();

        let client_ssl = SslFactory::builder()
            .requested_protocol(Some("TLSv1.3".to_string()))
            .trust_store(
                Some(ts_path),
                Some("changeit".to_string()),
                false,
                Duration::from_secs(10),
            )
            .handshake_timeout(Duration::from_secs(2))
            .build()
            .unwrap();

        let handler = EchoAndDispatchHandler::new();
        let server_ctx = TransportContext::builder(
            test_transport_conf(transport_module::REPLICATE_MODULE),
            handler.clone(),
        )
        .ssl_factory(Some(server_ssl))
        .build()
        .unwrap();
        assert!(server_ctx.ssl_encryption_enabled());

        let server = server_ctx
            .create_server(Some("127.0.0.1"), 0, Vec::new())
            .await
            .unwrap();

        // 1. Raw plaintext traffic on TLS port must be strictly rejected without panicking.
        let mut raw = crate::transport::test_net::TestStream::connect(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            server.port(),
        ))
        .await
        .unwrap();
        raw.write_all(b"GET /plaintext HTTP/1.1\r\n\r\n")
            .await
            .unwrap();
        let mut buf = [0u8; 64];
        let read_res = tokio::time::timeout(Duration::from_secs(3), raw.read(&mut buf))
            .await
            .unwrap();
        // Either EOF or TLS alert / connection reset — never a valid Celeborn reply.
        match read_res {
            Ok(0) | Err(_) => {}
            Ok(n) => {
                // If rustls sent a TLS fatal alert before closing, the next read must EOF/err.
                assert!(
                    n > 0 && buf[0] == 0x15,
                    "expected TLS alert or close, got {:?}",
                    &buf[..n]
                );
                let follow = raw.read(&mut buf).await;
                assert!(matches!(follow, Ok(0) | Err(_)));
            }
        }

        // 2. Valid TLS client connects and completes RPCs cleanly.
        let client_ctx = TransportContext::builder(
            test_transport_conf(transport_module::REPLICATE_MODULE),
            Arc::new(NoOpMessageHandler),
        )
        .ssl_factory(Some(client_ssl))
        .build()
        .unwrap();
        let factory = client_ctx.create_client_factory_default().unwrap();
        let client = factory
            .create_client("127.0.0.1", server.port())
            .await
            .unwrap();

        let resp = client
            .send_rpc_async(
                Bytes::from_static(b"tls-secret-msg"),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
        assert_eq!(resp, Bytes::from_static(b"echo:tls-secret-msg"));

        factory.close();
        server
            .shutdown_async(CelebornExitKind::WORKER_GRACEFUL_SHUTDOWN)
            .await;
        server_ctx.close();
        client_ctx.close();
    }

    #[tokio::test]
    async fn tls_server_without_keystore_fails_fast() {
        let client_only_ssl = SslFactory::builder()
            .requested_protocol(Some("TLSv1.3".to_string()))
            .build()
            .unwrap();
        assert!(!client_only_ssl.has_key_managers());

        let ctx = TransportContext::builder(
            test_transport_conf(transport_module::PUSH_MODULE),
            Arc::new(NoOpMessageHandler),
        )
        .ssl_factory(Some(client_only_ssl))
        .build()
        .unwrap();

        let err = ctx
            .create_server(Some("127.0.0.1"), 0, Vec::new())
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("no keys configured"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn sasl_digest_md5_enforcement_cross_app_isolation_and_per_connection_state() {
        let secrets = Arc::new(SecretRegistryImpl::new());
        secrets.register("app-alpha", "alpha-secret-123").unwrap();
        secrets.register("app-beta", "beta-secret-456").unwrap();

        let conf = test_transport_conf(transport_module::PUSH_MODULE);
        let handler = EchoAndDispatchHandler::with_required_app("app-alpha");
        let server_ctx = TransportContext::new(conf.clone(), handler.clone()).unwrap();

        let sasl_bootstrap: Arc<dyn TransportServerBootstrap> =
            Arc::new(SaslServerBootstrap::new(conf.clone(), secrets.clone()));
        let server = server_ctx
            .create_server(Some("127.0.0.1"), 0, vec![sasl_bootstrap])
            .await
            .unwrap();

        // 1. Authenticated app-alpha succeeds and binds client_id == "app-alpha".
        let alpha_bootstrap: Arc<dyn TransportClientBootstrap> =
            Arc::new(SaslClientBootstrap::new(
                conf.clone(),
                "app-alpha",
                SaslCredentials::new("app-alpha", "alpha-secret-123"),
            ));
        let alpha_factory = TransportContext::new(conf.clone(), Arc::new(NoOpMessageHandler))
            .unwrap()
            .create_client_factory(vec![alpha_bootstrap])
            .unwrap();
        let alpha_client = alpha_factory
            .create_client("127.0.0.1", server.port())
            .await
            .unwrap();
        let resp = alpha_client
            .send_rpc_async(Bytes::from_static(b"alpha-rpc"), Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(resp, Bytes::from_static(b"echo:alpha-rpc"));
        assert_eq!(handler.last_client_id.lock().as_deref(), Some("app-alpha"));

        // PushData also succeeds for authenticated app-alpha.
        let pd = PushData::new(
            0,
            "app-alpha-0".to_string(),
            "0-0".to_string(),
            ManagedBuffer::from_bytes(Bytes::from_static(b"authed-push")),
        );
        let ack = alpha_client
            .push_data_async(pd, Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(ack, Bytes::from_static(&[0u8]));

        // 2. Authenticated app-beta completes SASL, but cross-app access to app-alpha is rejected!
        let beta_bootstrap: Arc<dyn TransportClientBootstrap> = Arc::new(SaslClientBootstrap::new(
            conf.clone(),
            "app-beta",
            SaslCredentials::new("app-beta", "beta-secret-456"),
        ));
        let beta_factory = TransportContext::new(conf.clone(), Arc::new(NoOpMessageHandler))
            .unwrap()
            .create_client_factory(vec![beta_bootstrap])
            .unwrap();
        let beta_client = beta_factory
            .create_client("127.0.0.1", server.port())
            .await
            .unwrap();
        let cross_app_err = beta_client
            .send_rpc_async(Bytes::from_static(b"steal-alpha"), Duration::from_secs(5))
            .await
            .unwrap_err();
        assert!(
            cross_app_err.to_string().contains("not authorized"),
            "expected cross-app authorization failure, got: {cross_app_err}"
        );

        // 3. Wrong password fails SASL bootstrap.
        let bad_bootstrap: Arc<dyn TransportClientBootstrap> = Arc::new(SaslClientBootstrap::new(
            conf.clone(),
            "app-alpha",
            SaslCredentials::new("app-alpha", "wrong-password"),
        ));
        let bad_conf = CelebornConf::new();
        bad_conf.set("celeborn.push.io.maxRetries", "1").unwrap();
        bad_conf.set("celeborn.push.io.retryWait", "0ms").unwrap();
        let bad_factory = TransportContext::new(
            TransportConf::new(transport_module::PUSH_MODULE, bad_conf),
            Arc::new(NoOpMessageHandler),
        )
        .unwrap()
        .create_client_factory(vec![bad_bootstrap])
        .unwrap();
        assert!(bad_factory
            .create_client("127.0.0.1", server.port())
            .await
            .is_err());

        // 4. Unauthenticated client (no SASL bootstrap) is rejected on RpcRequest & OneWayMessage
        //    without invoking delegate or panicking, even while alpha_client is authenticated.
        let unauthed_factory = TransportContext::new(conf.clone(), Arc::new(NoOpMessageHandler))
            .unwrap()
            .create_client_factory_default()
            .unwrap();
        let unauthed_client = unauthed_factory
            .create_client("127.0.0.1", server.port())
            .await
            .unwrap();
        let unauthed_err = unauthed_client
            .send_rpc_async(Bytes::from_static(b"bypass-auth"), Duration::from_secs(5))
            .await
            .unwrap_err();
        assert!(!unauthed_err.to_string().is_empty());

        unauthed_client
            .send(Bytes::from_static(b"unauthed-oneway"))
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            handler.one_way_received.lock().is_empty(),
            "unauthenticated one-way message must never reach delegate"
        );

        alpha_factory.close();
        beta_factory.close();
        bad_factory.close();
        unauthed_factory.close();
        server
            .shutdown_async(CelebornExitKind::EXIT_IMMEDIATELY)
            .await;
    }

    #[tokio::test]
    async fn sasl_anonymous_over_tls_end_to_end() {
        let server_ssl = SslFactory::builder()
            .auto_ssl_enabled(true)
            .requested_protocol(Some("TLSv1.3".to_string()))
            .build()
            .unwrap();
        let client_ssl = SslFactory::builder()
            .requested_protocol(Some("TLSv1.3".to_string()))
            .build()
            .unwrap();

        let conf = test_transport_conf(transport_module::RPC_SERVICE_MODULE);
        let secrets = Arc::new(SecretRegistryImpl::new());
        let handler = EchoAndDispatchHandler::new();

        let server_ctx = TransportContext::builder(conf.clone(), handler.clone())
            .ssl_factory(Some(server_ssl))
            .build()
            .unwrap();
        let sasl_server: Arc<dyn TransportServerBootstrap> = Arc::new(
            SaslServerBootstrap::with_mechanism(conf.clone(), secrets, ANONYMOUS),
        );
        let server = server_ctx
            .create_server(Some("127.0.0.1"), 0, vec![sasl_server])
            .await
            .unwrap();

        let sasl_client: Arc<dyn TransportClientBootstrap> =
            Arc::new(SaslClientBootstrap::with_mechanism(
                conf.clone(),
                "anon-app",
                SaslCredentials::new("anon-app", ""),
                ANONYMOUS,
            ));
        let client_ctx = TransportContext::builder(conf, Arc::new(NoOpMessageHandler))
            .ssl_factory(Some(client_ssl))
            .build()
            .unwrap();
        let factory = client_ctx.create_client_factory(vec![sasl_client]).unwrap();
        let client = factory
            .create_client("127.0.0.1", server.port())
            .await
            .unwrap();

        let resp = client
            .send_rpc_async(Bytes::from_static(b"anon-tls-ok"), Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(resp, Bytes::from_static(b"echo:anon-tls-ok"));

        factory.close();
        server
            .shutdown_async(CelebornExitKind::EXIT_IMMEDIATELY)
            .await;
    }

    #[tokio::test]
    async fn channels_limiter_pauses_inbound_reads_and_resumes_cleanly() {
        let celeborn_conf = CelebornConf::new();
        let limiter = ChannelsLimiter::push(&celeborn_conf).unwrap();
        let conf = TransportConf::new(transport_module::PUSH_MODULE, celeborn_conf);

        let handler = EchoAndDispatchHandler::new();
        let server_ctx = TransportContext::builder(conf.clone(), handler.clone())
            .channels_limiter(limiter.clone())
            .build()
            .unwrap();
        let server = server_ctx
            .create_server(Some("127.0.0.1"), 0, Vec::new())
            .await
            .unwrap();

        let client_ctx = TransportContext::new(conf, Arc::new(NoOpMessageHandler)).unwrap();
        let factory = client_ctx.create_client_factory_default().unwrap();
        let client = factory
            .create_client("127.0.0.1", server.port())
            .await
            .unwrap();

        // Warm up and verify the connection is registered with ChannelsLimiter.
        let ok = client
            .send_rpc_async(Bytes::from_static(b"before-pause"), Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(ok, Bytes::from_static(b"echo:before-pause"));
        assert_eq!(limiter.active_channel_count(), 1);

        // Pause inbound reads on "push" module.
        limiter.on_pause(transport_module::PUSH_MODULE);
        assert!(limiter.is_paused());
        assert_eq!(limiter.paused_channel_count(), 1);

        // Send an RPC while paused; it must NOT complete while paused.
        let rpc_client = client.clone();
        let in_flight = tokio::spawn(async move {
            rpc_client
                .send_rpc_async(Bytes::from_static(b"during-pause"), Duration::from_secs(5))
                .await
        });
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(
            !in_flight.is_finished(),
            "RPC should remain paused while ChannelsLimiter is paused"
        );

        // Resume via wildcard "all"; in-flight RPC must immediately unblock and complete.
        limiter.on_resume("all");
        assert!(!limiter.is_paused());
        let resp = tokio::time::timeout(Duration::from_secs(5), in_flight)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(resp, Bytes::from_static(b"echo:during-pause"));

        // Closing the client unregisters the channel from the limiter.
        factory.close();
        tokio::time::timeout(Duration::from_secs(5), async {
            while limiter.active_channel_count() > 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(limiter.active_channel_count(), 0);

        server
            .shutdown_async(CelebornExitKind::EXIT_IMMEDIATELY)
            .await;
    }

    #[tokio::test]
    async fn idle_connection_closed_when_enabled_and_kept_alive_with_heartbeat() {
        // Part 1: close_idle_connections = true without heartbeat closes quiet connection.
        let celeborn_conf = CelebornConf::new();
        celeborn_conf
            .set("celeborn.push.io.connectionTimeout", "120ms")
            .unwrap();
        let conf = TransportConf::new(transport_module::PUSH_MODULE, celeborn_conf);

        let handler = EchoAndDispatchHandler::new();
        let server_ctx = TransportContext::builder(conf.clone(), handler.clone())
            .close_idle_connections(true)
            .enable_heartbeat(false)
            .build()
            .unwrap();
        let server = server_ctx
            .create_server(Some("127.0.0.1"), 0, Vec::new())
            .await
            .unwrap();

        let client_ctx = TransportContext::new(conf, Arc::new(NoOpMessageHandler)).unwrap();
        let factory = client_ctx.create_client_factory_default().unwrap();
        let client = factory
            .create_client("127.0.0.1", server.port())
            .await
            .unwrap();

        let resp = client
            .send_rpc_async(Bytes::from_static(b"ping"), Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(resp, Bytes::from_static(b"echo:ping"));
        assert_eq!(server.active_connection_count(), 1);

        // Wait for idle timeout to close the server-side connection.
        tokio::time::timeout(Duration::from_secs(3), async {
            while server.active_connection_count() > 0 {
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(handler.inactive_count.load(Ordering::Acquire), 1);
        factory.close();
        server
            .shutdown_async(CelebornExitKind::EXIT_IMMEDIATELY)
            .await;

        // Part 2: enable_heartbeat = true keeps connection alive past connectionTimeout.
        let hb_celeborn_conf = CelebornConf::new();
        hb_celeborn_conf
            .set("celeborn.push.io.connectionTimeout", "200ms")
            .unwrap();
        hb_celeborn_conf
            .set("celeborn.push.heartbeat.interval", "40ms")
            .unwrap();
        let hb_conf = TransportConf::new(transport_module::PUSH_MODULE, hb_celeborn_conf);

        let hb_handler = EchoAndDispatchHandler::new();
        let hb_server_ctx = TransportContext::builder(hb_conf.clone(), hb_handler.clone())
            .close_idle_connections(true)
            .enable_heartbeat(true)
            .build()
            .unwrap();
        let hb_server = hb_server_ctx
            .create_server(Some("127.0.0.1"), 0, Vec::new())
            .await
            .unwrap();

        // Client does not initiate heartbeats, so it echoes server heartbeats automatically.
        let hb_client_ctx = TransportContext::builder(hb_conf, Arc::new(NoOpMessageHandler))
            .close_idle_connections(true)
            .enable_heartbeat(false)
            .build()
            .unwrap();
        let hb_factory = hb_client_ctx.create_client_factory_default().unwrap();
        let hb_client = hb_factory
            .create_client("127.0.0.1", hb_server.port())
            .await
            .unwrap();

        // Wait longer than 2x connectionTimeout: heartbeats keep the connection alive!
        tokio::time::sleep(Duration::from_millis(450)).await;
        assert!(hb_client.is_active());
        assert_eq!(hb_server.active_connection_count(), 1);
        let after_hb = hb_client
            .send_rpc_async(Bytes::from_static(b"still-alive"), Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(after_hb, Bytes::from_static(b"echo:still-alive"));

        hb_factory.close();
        hb_server
            .shutdown_async(CelebornExitKind::EXIT_IMMEDIATELY)
            .await;
    }

    #[tokio::test]
    async fn bounded_max_connections_rejects_excess_and_recovers_on_close() {
        let conf = test_transport_conf(transport_module::FETCH_MODULE);
        let handler = EchoAndDispatchHandler::new();
        let server_ctx = TransportContext::builder(conf.clone(), handler)
            .max_connections(2)
            .build()
            .unwrap();
        let server = server_ctx
            .create_server(Some("127.0.0.1"), 0, Vec::new())
            .await
            .unwrap();

        let client_ctx = TransportContext::new(conf, Arc::new(NoOpMessageHandler)).unwrap();
        let factory = client_ctx.create_client_factory_default().unwrap();
        let c1 = factory
            .create_unmanaged_client("127.0.0.1", server.port())
            .await
            .unwrap();
        let c2 = factory
            .create_unmanaged_client("127.0.0.1", server.port())
            .await
            .unwrap();

        // Verify both connections are live and accepted on the server.
        assert_eq!(
            c1.send_rpc_async(Bytes::from_static(b"c1"), Duration::from_secs(5))
                .await
                .unwrap(),
            Bytes::from_static(b"echo:c1")
        );
        assert_eq!(
            c2.send_rpc_async(Bytes::from_static(b"c2"), Duration::from_secs(5))
                .await
                .unwrap(),
            Bytes::from_static(b"echo:c2")
        );
        assert_eq!(server.active_connection_count(), 2);

        // 3rd raw connection should be rejected by the semaphore bound and closed promptly.
        let mut excess = crate::transport::test_net::TestStream::connect(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            server.port(),
        ))
        .await
        .unwrap();
        let mut buf = [0u8; 16];
        let res = tokio::time::timeout(Duration::from_secs(3), excess.read(&mut buf))
            .await
            .unwrap();
        assert!(matches!(res, Ok(0) | Err(_)));
        assert!(server.rejected_connections() >= 1);

        // Close c1 and verify permit is released so c3 succeeds.
        c1.close();
        drop(c1);
        tokio::time::timeout(Duration::from_secs(3), async {
            while server.active_connection_count() >= 2 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();

        let c3 = factory
            .create_unmanaged_client("127.0.0.1", server.port())
            .await
            .unwrap();
        assert_eq!(
            c3.send_rpc_async(Bytes::from_static(b"c3"), Duration::from_secs(5))
                .await
                .unwrap(),
            Bytes::from_static(b"echo:c3")
        );

        c2.close();
        c3.close();
        factory.close();
        server
            .shutdown_async(CelebornExitKind::EXIT_IMMEDIATELY)
            .await;
    }

    #[tokio::test]
    async fn malformed_frame_closes_only_bad_connection_without_panic() {
        let conf = test_transport_conf(transport_module::PUSH_MODULE);
        let handler = EchoAndDispatchHandler::new();
        let server_ctx = TransportContext::new(conf.clone(), handler.clone()).unwrap();
        let server = server_ctx
            .create_server(Some("127.0.0.1"), 0, Vec::new())
            .await
            .unwrap();

        let client_ctx = TransportContext::new(conf, Arc::new(NoOpMessageHandler)).unwrap();
        let factory = client_ctx.create_client_factory_default().unwrap();
        let healthy = factory
            .create_client("127.0.0.1", server.port())
            .await
            .unwrap();

        // Send a malformed negative-length frame on a raw TCP connection.
        let mut rogue = crate::transport::test_net::TestStream::connect(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            server.port(),
        ))
        .await
        .unwrap();
        // 9-byte header: message_size = -1, frame_type = 3 (RpcRequest), body_size = 0
        rogue
            .write_all(&[0xFF, 0xFF, 0xFF, 0xFF, 3, 0, 0, 0, 0])
            .await
            .unwrap();
        let mut buf = [0u8; 16];
        let res = tokio::time::timeout(Duration::from_secs(3), rogue.read(&mut buf))
            .await
            .unwrap();
        assert!(matches!(res, Ok(0) | Err(_)));

        // Healthy connection remains completely unaffected.
        let resp = healthy
            .send_rpc_async(Bytes::from_static(b"healthy-ok"), Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(resp, Bytes::from_static(b"echo:healthy-ok"));
        assert!(handler.exception_count.load(Ordering::Acquire) >= 1);

        factory.close();
        server
            .shutdown_async(CelebornExitKind::EXIT_IMMEDIATELY)
            .await;
    }

    #[tokio::test]
    async fn transport_channel_handler_direct_heartbeat_and_idle_state_semantics() {
        // Keep the background connection timeout long so we deterministically exercise
        // `TransportChannelHandler::handle_idle_event` directly without racing the reader loop.
        let conf = test_transport_conf(transport_module::RPC_MODULE);

        let handler = EchoAndDispatchHandler::new();
        let ctx = TransportContext::builder(conf.clone(), handler.clone())
            .close_idle_connections(true)
            .enable_heartbeat(false)
            .build()
            .unwrap();

        let (a, mut b) = tokio::io::duplex(4096);
        let pipeline = ctx
            .initialize_pipeline(a, None, None, handler.clone(), false)
            .unwrap();
        let channel_handler = TransportChannelHandler::new(
            pipeline.client().clone(),
            Arc::clone(pipeline.response_handler()),
            Arc::clone(pipeline.request_handler()),
            Duration::from_millis(40),
            true,
            false,
            Duration::from_secs(60),
            ctx,
        );

        // Direct channel_read(Heartbeat) with enable_heartbeat = false echoes a Heartbeat frame.
        channel_handler.channel_read(Message::Request(RequestMessage::Heartbeat(Heartbeat)));
        let mut expected = bytes::BytesMut::new();
        MessageEncoder::new()
            .encode(
                Message::Request(RequestMessage::Heartbeat(Heartbeat)),
                &mut expected,
            )
            .unwrap();
        let mut received = vec![0u8; expected.len()];
        tokio::time::timeout(Duration::from_secs(2), b.read_exact(&mut received))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(received.as_slice(), expected.as_ref());

        // ReaderIdle should NOT close when enable_heartbeat = false (expects AllIdle).
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert!(!channel_handler.handle_idle_event(IdleState::ReaderIdle));
        assert!(channel_handler.client().is_active());

        // AllIdle closes when overdue and close_idle_connections = true.
        assert!(channel_handler.handle_idle_event(IdleState::AllIdle));
        assert!(!channel_handler.client().is_active());
    }

    #[tokio::test]
    async fn transport_request_handler_message_handler_trait_and_chunk_callbacks() {
        let conf = test_transport_conf(transport_module::FETCH_MODULE);
        let handler = EchoAndDispatchHandler::new();
        let ctx = TransportContext::new(conf, handler.clone()).unwrap();

        let (a, _b) = tokio::io::duplex(4096);
        let ch = ctx
            .initialize_pipeline(a, None, None, handler.clone(), false)
            .unwrap();

        // Verify MessageHandler<RequestMessage> works directly on TransportRequestHandler.
        let req_handler: &dyn MessageHandler<RequestMessage> = ch.request_handler().as_ref();
        req_handler
            .handle(RequestMessage::OneWayMessage(OneWayMessage::new(
                ManagedBuffer::from_bytes(Bytes::from_static(b"direct-ow")),
            )))
            .unwrap();
        assert_eq!(
            handler.one_way_received.lock().as_slice(),
            &[Bytes::from_static(b"direct-ow")]
        );

        // Verify MessageHandler<ResponseMessage> works directly on TransportResponseHandler.
        let got_chunk = Arc::new(AtomicBool::new(false));
        let got_chunk_clone = Arc::clone(&got_chunk);
        ch.response_handler().add_fetch_request(
            StreamChunkSlice::new(10, 2),
            crate::transport::client::FetchRequestInfo::with_timeout(
                Duration::from_secs(5),
                chunk_callback(
                    move |idx, buf| {
                        assert_eq!(idx, 2);
                        assert_eq!(buf.to_bytes().unwrap(), Bytes::from_static(b"chunk-body"));
                        got_chunk_clone.store(true, Ordering::Release);
                    },
                    |_, err| panic!("unexpected fetch failure: {err}"),
                ),
            ),
        );

        let resp_handler: &dyn MessageHandler<ResponseMessage> = ch.response_handler().as_ref();
        resp_handler
            .handle(ResponseMessage::ChunkFetchSuccess(ChunkFetchSuccess::new(
                StreamChunkSlice::new(10, 2),
                ManagedBuffer::from_bytes(Bytes::from_static(b"chunk-body")),
            )))
            .unwrap();
        assert!(got_chunk.load(Ordering::Acquire));

        // Verify RpcResponseCallback + TransportMessage payload roundtrip via TransportRequestHandler.
        let got_rpc = Arc::new(AtomicBool::new(false));
        let got_rpc_clone = Arc::clone(&got_rpc);
        ch.response_handler().add_rpc_request(
            99,
            rpc_callback(
                move |bytes| {
                    let tm = TransportMessage::from_bytes(bytes).unwrap();
                    assert_eq!(tm.message_type(), Some(ProtoMessageType::StreamHandler));
                    got_rpc_clone.store(true, Ordering::Release);
                },
                |err| panic!("unexpected rpc failure: {err}"),
            ),
        );
        let tm = TransportMessage::from_proto(
            ProtoMessageType::StreamHandler,
            &PbStreamHandler {
                stream_id: 7,
                num_chunks: 3,
                chunk_offsets: vec![0, 10, 20, 30],
                full_path: "/tmp/test".to_string(),
            },
        );
        resp_handler
            .handle(ResponseMessage::RpcResponse(RpcResponse::new(
                99,
                ManagedBuffer::from_bytes(tm.to_bytes()),
            )))
            .unwrap();
        assert!(got_rpc.load(Ordering::Acquire));

        ch.client().close();
    }
}
