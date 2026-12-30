//! Unified `CelebornError` hierarchy and exception formatting utilities.
//!
//! Mirrors Apache Celeborn 0.7.0 exceptions across:
//! - `MasterNotLeaderException`
//! - `AlreadyClosedException`, `CelebornException`, `CelebornIOException`,
//!   `CelebornRuntimeException`, `FileCorruptedException`, `PartitionUnRetryAbleException`
//! - `ChunkFetchFailureException`, `SaslTimeoutException`
//! - `OutboxStoppedException`, `RpcEndpointNotFoundException`, `RpcEnvStoppedException`,
//!   `RpcTimeout` / `RpcTimeoutException`
//! - `ExceptionMaker` and `ExceptionUtils`

use std::error::Error as StdError;
use std::fmt;
use std::future::Future;
use std::io;
use std::time::Duration;

use crate::proto::domain::{DomainError, StatusCode};
use crate::proto::TransportMessageError;
use thiserror::Error;

/// Boxed thread-safe error source.
pub type BoxedError = Box<dyn StdError + Send + Sync + 'static>;

/// Crate-wide result alias using [`CelebornError`].
pub type Result<T> = std::result::Result<T, CelebornError>;

/// Default message for [`CelebornError::OutboxStopped`], matching `OutboxStoppedException.MESSAGE`.
pub const OUTBOX_STOPPED_MESSAGE: &str = "Message is dropped because Outbox is stopped";

/// Sentinel leader address indicating no Raft leader is currently elected,
/// matching `MasterNotLeaderException.LEADER_NOT_PRESENTED`.
pub const LEADER_NOT_PRESENTED: &str = "leader is not present";

/// Structured details for a `MasterNotLeaderException`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MasterNotLeaderInfo {
    current_peer: String,
    leader_peer: String,
    internal_leader_peer: String,
    message: String,
}

impl MasterNotLeaderInfo {
    /// Creates a `MasterNotLeaderInfo` with a single suggested leader address,
    /// matching `MasterNotLeaderException(currentPeer, suggestedLeaderPeer, cause)`.
    pub fn new(
        current_peer: impl Into<String>,
        suggested_leader_peer: impl Into<String>,
        cause_message: Option<&str>,
    ) -> Self {
        let suggested = suggested_leader_peer.into();
        Self::with_internal_peer(
            current_peer,
            (suggested.clone(), suggested.clone()),
            (suggested.clone(), suggested),
            false,
            cause_message,
        )
    }

    /// Creates a `MasterNotLeaderInfo` with distinct `(ip, host)` pairs for external and internal
    /// leader endpoints, matching the 5-argument Java `MasterNotLeaderException` constructor.
    pub fn with_internal_peer(
        current_peer: impl Into<String>,
        suggested_leader_peer: (String, String),
        suggested_internal_leader_peer: (String, String),
        bind_prefer_ip: bool,
        cause_message: Option<&str>,
    ) -> Self {
        let current_peer = current_peer.into();
        let leader_peer = if bind_prefer_ip {
            suggested_leader_peer.0.clone()
        } else {
            suggested_leader_peer.1.clone()
        };
        let internal_leader_peer = if bind_prefer_ip {
            suggested_internal_leader_peer.0.clone()
        } else {
            suggested_internal_leader_peer.1.clone()
        };

        let suggested_part = if current_peer == suggested_leader_peer.0 {
            String::new()
        } else {
            format!(
                " Suggested leader is Master:({leader_peer},{leader_peer}) (({internal_leader_peer},{internal_leader_peer}))."
            )
        };
        let cause_part = match cause_message {
            Some(msg) => format!(" Exception:{msg}."),
            None => String::new(),
        };
        let message =
            format!("Master:{current_peer} is not the leader.{suggested_part}{cause_part}");

        Self {
            current_peer,
            leader_peer,
            internal_leader_peer,
            message,
        }
    }

    /// Returns the peer address that rejected the request because it is not the leader.
    #[inline]
    pub fn current_peer(&self) -> &str {
        &self.current_peer
    }

    /// Returns the suggested leader RPC address (`getSuggestedLeaderAddress`).
    #[inline]
    pub fn suggested_leader_address(&self) -> &str {
        &self.leader_peer
    }

    /// Returns the suggested leader internal RPC address (`getSuggestedInternalLeaderAddress`).
    #[inline]
    pub fn suggested_internal_leader_address(&self) -> &str {
        &self.internal_leader_peer
    }

    /// Returns true if the suggested leader address is [`LEADER_NOT_PRESENTED`].
    #[inline]
    pub fn is_leader_not_presented(&self) -> bool {
        self.leader_peer == LEADER_NOT_PRESENTED
    }

    /// Returns the formatted wire/log message.
    #[inline]
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for MasterNotLeaderInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

/// Unified error hierarchy for Celeborn Worker.
#[non_exhaustive]
#[derive(Debug, Error)]
pub enum CelebornError {
    /// Master peer is not the active HA leader (`MasterNotLeaderException`).
    #[error("{info}")]
    MasterNotLeader {
        info: MasterNotLeaderInfo,
        #[source]
        source: Option<BoxedError>,
    },

    /// Resource, writer, or connection has already been closed (`AlreadyClosedException`).
    #[error("{message}")]
    AlreadyClosed {
        message: String,
        #[source]
        source: Option<BoxedError>,
    },

    /// On-disk or remote partition file data is corrupted (`FileCorruptedException`).
    #[error("{message}")]
    FileCorrupted {
        message: String,
        #[source]
        source: Option<BoxedError>,
    },

    /// Partition failure that cannot be retried (`PartitionUnRetryAbleException`).
    #[error("{message}")]
    PartitionUnRetryAble {
        message: String,
        #[source]
        source: Option<BoxedError>,
    },

    /// RPC call timed out (`RpcTimeoutException`).
    #[error("{message}")]
    RpcTimeout {
        message: String,
        rpc_address: Option<String>,
        timeout_prop: Option<String>,
        #[source]
        source: Option<BoxedError>,
    },

    /// Target RPC endpoint could not be resolved (`RpcEndpointNotFoundException`).
    #[error("Cannot find endpoint: {uri}")]
    RpcEndpointNotFound { uri: String },

    /// RPC environment has already been stopped (`RpcEnvStoppedException`).
    #[error("RpcEnv already stopped.")]
    RpcEnvStopped,

    /// RPC outbox is stopped and dropped the outbound message (`OutboxStoppedException`).
    #[error("{OUTBOX_STOPPED_MESSAGE}")]
    OutboxStopped,

    /// SASL authentication handshake timed out (`SaslTimeoutException`).
    #[error("{message}")]
    SaslTimeout {
        message: String,
        #[source]
        source: Option<BoxedError>,
    },

    /// Remote or local chunk fetch failed (`ChunkFetchFailureException`).
    #[error("{message}")]
    ChunkFetchFailure {
        message: String,
        #[source]
        source: Option<BoxedError>,
    },

    /// Standard operating system / network I/O error.
    #[error(transparent)]
    Io(#[from] io::Error),

    /// Celeborn-specific I/O error, optionally carrying a protocol [`StatusCode`] (`CelebornIOException`).
    #[error("{message}")]
    CelebornIo {
        message: String,
        status_code: Option<StatusCode>,
        #[source]
        source: Option<BoxedError>,
    },

    /// General Celeborn checked error (`CelebornException`).
    #[error("{message}")]
    Celeborn {
        message: String,
        #[source]
        source: Option<BoxedError>,
    },

    /// General Celeborn runtime error (`CelebornRuntimeException`).
    #[error("{message}")]
    Runtime {
        message: String,
        #[source]
        source: Option<BoxedError>,
    },

    /// Invalid or missing configuration value, or circular variable reference.
    #[error("{0}")]
    InvalidConfig(String),

    /// Blocking or async operation was interrupted.
    #[error("{0}")]
    Interrupted(String),

    /// Domain model validation or conversion error from `celeborn-proto`.
    #[error(transparent)]
    Domain(#[from] DomainError),

    /// TransportMessage framing or protobuf decoding error from `celeborn-proto`.
    #[error(transparent)]
    TransportMessage(#[from] TransportMessageError),
}

impl CelebornError {
    /// Creates a [`CelebornError::MasterNotLeader`] with a single suggested leader address.
    pub fn master_not_leader(
        current_peer: impl Into<String>,
        suggested_leader_peer: impl Into<String>,
    ) -> Self {
        Self::MasterNotLeader {
            info: MasterNotLeaderInfo::new(current_peer, suggested_leader_peer, None),
            source: None,
        }
    }

    /// Creates a [`CelebornError::MasterNotLeader`] with an underlying cause.
    pub fn master_not_leader_with_source(
        current_peer: impl Into<String>,
        suggested_leader_peer: impl Into<String>,
        source: impl StdError + Send + Sync + 'static,
    ) -> Self {
        let cause_msg = source.to_string();
        Self::MasterNotLeader {
            info: MasterNotLeaderInfo::new(current_peer, suggested_leader_peer, Some(&cause_msg)),
            source: Some(Box::new(source)),
        }
    }

    /// Creates a [`CelebornError::MasterNotLeader`] from a pre-built [`MasterNotLeaderInfo`].
    pub fn master_not_leader_info(info: MasterNotLeaderInfo, source: Option<BoxedError>) -> Self {
        Self::MasterNotLeader { info, source }
    }

    /// Creates a [`CelebornError::AlreadyClosed`].
    pub fn already_closed(message: impl Into<String>) -> Self {
        Self::AlreadyClosed {
            message: message.into(),
            source: None,
        }
    }

    /// Creates a [`CelebornError::AlreadyClosed`] with a cause.
    pub fn already_closed_with_source(
        message: impl Into<String>,
        source: impl StdError + Send + Sync + 'static,
    ) -> Self {
        Self::AlreadyClosed {
            message: message.into(),
            source: Some(Box::new(source)),
        }
    }

    /// Creates a [`CelebornError::FileCorrupted`].
    pub fn file_corrupted(message: impl Into<String>) -> Self {
        Self::FileCorrupted {
            message: message.into(),
            source: None,
        }
    }

    /// Creates a [`CelebornError::FileCorrupted`] with a cause.
    pub fn file_corrupted_with_source(
        message: impl Into<String>,
        source: impl StdError + Send + Sync + 'static,
    ) -> Self {
        Self::FileCorrupted {
            message: message.into(),
            source: Some(Box::new(source)),
        }
    }

    /// Creates a [`CelebornError::PartitionUnRetryAble`].
    pub fn partition_unretryable(message: impl Into<String>) -> Self {
        Self::PartitionUnRetryAble {
            message: message.into(),
            source: None,
        }
    }

    /// Creates a [`CelebornError::PartitionUnRetryAble`] with a cause.
    pub fn partition_unretryable_with_source(
        message: impl Into<String>,
        source: impl StdError + Send + Sync + 'static,
    ) -> Self {
        Self::PartitionUnRetryAble {
            message: message.into(),
            source: Some(Box::new(source)),
        }
    }

    /// Creates a [`CelebornError::RpcTimeout`].
    pub fn rpc_timeout(message: impl Into<String>) -> Self {
        Self::RpcTimeout {
            message: message.into(),
            rpc_address: None,
            timeout_prop: None,
            source: None,
        }
    }

    /// Creates a [`CelebornError::RpcEndpointNotFound`].
    pub fn rpc_endpoint_not_found(uri: impl Into<String>) -> Self {
        Self::RpcEndpointNotFound { uri: uri.into() }
    }

    /// Creates a [`CelebornError::SaslTimeout`].
    pub fn sasl_timeout(message: impl Into<String>) -> Self {
        Self::SaslTimeout {
            message: message.into(),
            source: None,
        }
    }

    /// Creates a [`CelebornError::SaslTimeout`] with a cause.
    pub fn sasl_timeout_with_source(
        message: impl Into<String>,
        source: impl StdError + Send + Sync + 'static,
    ) -> Self {
        Self::SaslTimeout {
            message: message.into(),
            source: Some(Box::new(source)),
        }
    }

    /// Creates a [`CelebornError::ChunkFetchFailure`].
    pub fn chunk_fetch_failure(message: impl Into<String>) -> Self {
        Self::ChunkFetchFailure {
            message: message.into(),
            source: None,
        }
    }

    /// Creates a [`CelebornError::ChunkFetchFailure`] with a cause.
    pub fn chunk_fetch_failure_with_source(
        message: impl Into<String>,
        source: impl StdError + Send + Sync + 'static,
    ) -> Self {
        Self::ChunkFetchFailure {
            message: message.into(),
            source: Some(Box::new(source)),
        }
    }

    /// Creates a [`CelebornError::CelebornIo`] from a message.
    pub fn celeborn_io(message: impl Into<String>) -> Self {
        Self::CelebornIo {
            message: message.into(),
            status_code: None,
            source: None,
        }
    }

    /// Creates a [`CelebornError::CelebornIo`] from a message and cause.
    pub fn celeborn_io_with_source(
        message: impl Into<String>,
        source: impl StdError + Send + Sync + 'static,
    ) -> Self {
        Self::CelebornIo {
            message: message.into(),
            status_code: None,
            source: Some(Box::new(source)),
        }
    }

    /// Creates a [`CelebornError::CelebornIo`] from a protocol [`StatusCode`],
    /// matching `new CelebornIOException(statusCode)`.
    pub fn celeborn_io_status(status_code: StatusCode) -> Self {
        Self::CelebornIo {
            message: status_code.name().to_string(),
            status_code: Some(status_code),
            source: None,
        }
    }

    /// Creates a [`CelebornError::CelebornIo`] from a protocol [`StatusCode`] and cause.
    pub fn celeborn_io_status_with_source(
        status_code: StatusCode,
        source: impl StdError + Send + Sync + 'static,
    ) -> Self {
        Self::CelebornIo {
            message: status_code.name().to_string(),
            status_code: Some(status_code),
            source: Some(Box::new(source)),
        }
    }

    /// Creates a general [`CelebornError::Celeborn`].
    pub fn celeborn(message: impl Into<String>) -> Self {
        Self::Celeborn {
            message: message.into(),
            source: None,
        }
    }

    /// Creates a general [`CelebornError::Celeborn`] with a cause.
    pub fn celeborn_with_source(
        message: impl Into<String>,
        source: impl StdError + Send + Sync + 'static,
    ) -> Self {
        Self::Celeborn {
            message: message.into(),
            source: Some(Box::new(source)),
        }
    }

    /// Creates a [`CelebornError::Runtime`].
    pub fn runtime(message: impl Into<String>) -> Self {
        Self::Runtime {
            message: message.into(),
            source: None,
        }
    }

    /// Creates a [`CelebornError::Runtime`] with a cause.
    pub fn runtime_with_source(
        message: impl Into<String>,
        source: impl StdError + Send + Sync + 'static,
    ) -> Self {
        Self::Runtime {
            message: message.into(),
            source: Some(Box::new(source)),
        }
    }

    /// Creates a [`CelebornError::InvalidConfig`].
    pub fn invalid_config(message: impl Into<String>) -> Self {
        Self::InvalidConfig(message.into())
    }

    /// Returns `true` if this error corresponds to a Java `IOException` hierarchy type.
    pub fn is_io_like(&self) -> bool {
        matches!(
            self,
            Self::Io(_)
                | Self::CelebornIo { .. }
                | Self::MasterNotLeader { .. }
                | Self::AlreadyClosed { .. }
                | Self::FileCorrupted { .. }
                | Self::PartitionUnRetryAble { .. }
                | Self::ChunkFetchFailure { .. }
        )
    }

    /// Returns `true` if this error is [`CelebornError::MasterNotLeader`].
    pub fn is_master_not_leader(&self) -> bool {
        matches!(self, Self::MasterNotLeader { .. })
    }

    /// Extracts [`MasterNotLeaderInfo`] when this error is [`CelebornError::MasterNotLeader`].
    pub fn as_master_not_leader(&self) -> Option<&MasterNotLeaderInfo> {
        match self {
            Self::MasterNotLeader { info, .. } => Some(info),
            _ => None,
        }
    }

    /// Returns the attached [`StatusCode`] if this is a status-backed [`CelebornError::CelebornIo`].
    pub fn status_code(&self) -> Option<StatusCode> {
        match self {
            Self::CelebornIo { status_code, .. } => *status_code,
            _ => None,
        }
    }

    /// Returns `true` if this error's message matches connection failure heuristics
    /// (`ExceptionUtils.connectFail`).
    pub fn is_connect_fail(&self) -> bool {
        exception_utils::connect_fail(&self.to_string())
    }

    /// Formats this error and its full causal chain, matching `ExceptionUtils.stringifyException`.
    pub fn stringify(&self) -> String {
        exception_utils::stringify_error(self)
    }
}

/// Associates a timeout duration with the configuration property controlling it,
/// matching `org.apache.celeborn.common.rpc.RpcTimeout`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RpcTimeout {
    duration: Duration,
    timeout_prop: String,
}

impl RpcTimeout {
    /// Creates a new `RpcTimeout` from a [`Duration`] and configuration property name.
    pub fn new(duration: Duration, timeout_prop: impl Into<String>) -> Self {
        Self {
            duration,
            timeout_prop: timeout_prop.into(),
        }
    }

    /// Creates a new `RpcTimeout` from a whole number of seconds and configuration property name.
    pub fn from_secs(secs: u64, timeout_prop: impl Into<String>) -> Self {
        Self::new(Duration::from_secs(secs), timeout_prop)
    }

    /// Returns the timeout duration.
    #[inline]
    pub fn duration(&self) -> Duration {
        self.duration
    }

    /// Returns the configuration property key controlling this timeout.
    #[inline]
    pub fn timeout_prop(&self) -> &str {
        &self.timeout_prop
    }

    /// Creates an enriched [`CelebornError::RpcTimeout`] naming both the RPC address and property.
    pub fn create_timeout_error(
        &self,
        base_message: impl AsRef<str>,
        rpc_address: impl fmt::Display,
    ) -> CelebornError {
        let addr_str = rpc_address.to_string();
        let message = format!(
            "{}. This timeout of rpc address {} is controlled by {}",
            base_message.as_ref(),
            addr_str,
            self.timeout_prop
        );
        CelebornError::RpcTimeout {
            message,
            rpc_address: Some(addr_str),
            timeout_prop: Some(self.timeout_prop.clone()),
            source: None,
        }
    }

    /// Enriches a timeout error with the RPC address and controlling property.
    ///
    /// Matches `RpcTimeout.addMessageIfTimeout`: already-enriched `RpcTimeout` errors with
    /// `timeout_prop` set are returned unchanged; bare `RpcTimeout` or `TimedOut` I/O errors are
    /// amended with the RPC address and property name; all other errors pass through unchanged.
    pub fn add_message_if_timeout(
        &self,
        err: CelebornError,
        rpc_address: impl fmt::Display,
    ) -> CelebornError {
        match err {
            CelebornError::RpcTimeout {
                timeout_prop: Some(_),
                ..
            } => err,
            CelebornError::RpcTimeout { message, .. } => {
                self.create_timeout_error(message, rpc_address)
            }
            CelebornError::Io(io_err) if io_err.kind() == io::ErrorKind::TimedOut => {
                let addr_str = rpc_address.to_string();
                let message = format!(
                    "{}. This timeout of rpc address {} is controlled by {}",
                    io_err, addr_str, self.timeout_prop
                );
                CelebornError::RpcTimeout {
                    message,
                    rpc_address: Some(addr_str),
                    timeout_prop: Some(self.timeout_prop.clone()),
                    source: Some(Box::new(io_err)),
                }
            }
            other => other,
        }
    }

    /// Awaits a fallible future within this timeout, mapping elapsed timeouts or inner timeout
    /// errors to an enriched [`CelebornError::RpcTimeout`].
    pub async fn await_result<F, T>(&self, future: F, rpc_address: impl fmt::Display) -> Result<T>
    where
        F: Future<Output = Result<T>>,
    {
        match tokio::time::timeout(self.duration, future).await {
            Ok(Ok(val)) => Ok(val),
            Ok(Err(err)) => Err(self.add_message_if_timeout(err, rpc_address)),
            Err(_elapsed) => Err(self.create_timeout_error(
                format!("Futures timed out after [{} ms]", self.duration.as_millis()),
                rpc_address,
            )),
        }
    }
}

/// Factory for creating fetch failure exceptions with shuffle/partition context,
/// matching `org.apache.celeborn.common.util.ExceptionMaker`.
pub trait ExceptionMaker: Send + Sync {
    fn make_fetch_failure_exception(
        &self,
        app_shuffle_id: i32,
        shuffle_id: i32,
        partition_id: i32,
        worker_host: &str,
        err: CelebornError,
    ) -> CelebornError;
}

/// Default [`ExceptionMaker`] that wraps failures in [`CelebornError::ChunkFetchFailure`].
#[derive(Debug, Default, Clone, Copy)]
pub struct DefaultExceptionMaker;

impl ExceptionMaker for DefaultExceptionMaker {
    fn make_fetch_failure_exception(
        &self,
        app_shuffle_id: i32,
        shuffle_id: i32,
        partition_id: i32,
        worker_host: &str,
        err: CelebornError,
    ) -> CelebornError {
        let msg = format!(
            "Failed to fetch appShuffleId={app_shuffle_id}, shuffleId={shuffle_id}, \
             partitionId={partition_id} from worker {worker_host}: {err}"
        );
        CelebornError::chunk_fetch_failure_with_source(msg, err)
    }
}

/// Exception wrapping, inspection, and formatting utilities matching
/// `org.apache.celeborn.common.util.ExceptionUtils`.
pub mod exception_utils {
    use super::*;

    /// Wraps an error into a [`CelebornError::CelebornIo`] if it is not already one,
    /// matching `ExceptionUtils.wrapAndThrowIOException`.
    pub fn wrap_to_celeborn_io(err: CelebornError) -> CelebornError {
        match err {
            e @ CelebornError::CelebornIo { .. } => e,
            other => {
                let msg = other.to_string();
                CelebornError::CelebornIo {
                    message: msg,
                    status_code: None,
                    source: Some(Box::new(other)),
                }
            }
        }
    }

    /// Converts an I/O-like error into [`CelebornError::PartitionUnRetryAble`], returning
    /// non-I/O errors unchanged. Matches `ExceptionUtils.wrapIOExceptionToUnRetryable`.
    pub fn wrap_io_to_unretryable(err: CelebornError) -> CelebornError {
        if err.is_io_like() {
            let msg = err.to_string();
            CelebornError::PartitionUnRetryAble {
                message: msg,
                source: Some(Box::new(err)),
            }
        } else {
            err
        }
    }

    /// Converts a [`CelebornError`] into a [`std::io::Error`], preserving raw `io::Error`
    /// instances directly. Matches `ExceptionUtils.wrapThrowableToIOException`.
    pub fn wrap_to_std_io_error(err: CelebornError) -> io::Error {
        match err {
            CelebornError::Io(io_err) => io_err,
            other => io::Error::other(other),
        }
    }

    /// Walks the error causal chain and returns `true` if any error indicates interruption
    /// (`CelebornError::Interrupted` or `io::ErrorKind::Interrupted`),
    /// matching `ExceptionUtils.findInterruptedException`.
    pub fn has_interrupted_cause(err: &(dyn StdError + 'static)) -> bool {
        let mut current: Option<&(dyn StdError + 'static)> = Some(err);
        while let Some(e) = current {
            if let Some(CelebornError::Interrupted(_)) = e.downcast_ref::<CelebornError>() {
                return true;
            }
            if let Some(io_err) = e.downcast_ref::<io::Error>() {
                if io_err.kind() == io::ErrorKind::Interrupted {
                    return true;
                }
            }
            current = e.source();
        }
        false
    }

    /// Formats an error and its full causal chain into a multi-line string,
    /// matching `ExceptionUtils.stringifyException`.
    pub fn stringify_error(err: &(dyn StdError + 'static)) -> String {
        let mut out = err.to_string();
        let mut current = err.source();
        while let Some(cause) = current {
            out.push_str("\nCaused by: ");
            out.push_str(&cause.to_string());
            current = cause.source();
        }
        out
    }

    /// Formats an optional error reference, returning `"(null)"` for `None`
    /// to match `ExceptionUtils.stringifyException(null)`.
    pub fn stringify_optional_error(err: Option<&(dyn StdError + 'static)>) -> String {
        match err {
            Some(e) => stringify_error(e),
            None => "(null)".to_string(),
        }
    }

    /// Returns `true` if `message` matches Celeborn's connection failure heuristics
    /// (`ExceptionUtils.connectFail`).
    pub fn connect_fail(message: &str) -> bool {
        (message.starts_with("Connection from ") && message.ends_with(" closed"))
            || message == "Connection reset by peer"
            || message.starts_with("Failed to send request ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn master_not_leader_message_formats_exactly_like_java() {
        let info = MasterNotLeaderInfo::new("10.0.0.1:9097", "10.0.0.2:9097", None);
        assert_eq!(
            info.message(),
            "Master:10.0.0.1:9097 is not the leader. Suggested leader is Master:(10.0.0.2:9097,10.0.0.2:9097) ((10.0.0.2:9097,10.0.0.2:9097))."
        );
        assert_eq!(info.suggested_leader_address(), "10.0.0.2:9097");
        assert_eq!(info.suggested_internal_leader_address(), "10.0.0.2:9097");
        assert!(!info.is_leader_not_presented());

        let with_cause = MasterNotLeaderInfo::with_internal_peer(
            "10.0.0.1:9097",
            ("10.0.0.2:9097".to_string(), "master-2:9097".to_string()),
            ("10.0.0.2:8097".to_string(), "master-2:8097".to_string()),
            false,
            Some("not leader"),
        );
        assert_eq!(
            with_cause.message(),
            "Master:10.0.0.1:9097 is not the leader. Suggested leader is Master:(master-2:9097,master-2:9097) ((master-2:8097,master-2:8097)). Exception:not leader."
        );
        assert_eq!(with_cause.suggested_leader_address(), "master-2:9097");
        assert_eq!(
            with_cause.suggested_internal_leader_address(),
            "master-2:8097"
        );

        let prefer_ip = MasterNotLeaderInfo::with_internal_peer(
            "10.0.0.1:9097",
            ("10.0.0.2:9097".to_string(), "master-2:9097".to_string()),
            ("10.0.0.2:8097".to_string(), "master-2:8097".to_string()),
            true,
            None,
        );
        assert_eq!(prefer_ip.suggested_leader_address(), "10.0.0.2:9097");
        assert_eq!(
            prefer_ip.suggested_internal_leader_address(),
            "10.0.0.2:8097"
        );

        // When currentPeer equals suggestedLeaderPeer._1, omit suggested leader clause.
        let same_peer = MasterNotLeaderInfo::new("10.0.0.1:9097", "10.0.0.1:9097", None);
        assert_eq!(
            same_peer.message(),
            "Master:10.0.0.1:9097 is not the leader."
        );

        let no_leader = MasterNotLeaderInfo::new("10.0.0.1:9097", LEADER_NOT_PRESENTED, None);
        assert!(no_leader.is_leader_not_presented());
    }

    #[test]
    fn rpc_and_lifecycle_error_messages_match_celeborn() {
        assert_eq!(
            CelebornError::OutboxStopped.to_string(),
            "Message is dropped because Outbox is stopped"
        );
        assert_eq!(
            CelebornError::RpcEnvStopped.to_string(),
            "RpcEnv already stopped."
        );
        assert_eq!(
            CelebornError::rpc_endpoint_not_found("celeborn://WorkerEndpoint@127.0.0.1:9097")
                .to_string(),
            "Cannot find endpoint: celeborn://WorkerEndpoint@127.0.0.1:9097"
        );

        let status_io = CelebornError::celeborn_io_status(StatusCode::HardSplit);
        assert_eq!(status_io.to_string(), "HARD_SPLIT");
        assert_eq!(status_io.status_code(), Some(StatusCode::HardSplit));
        assert!(status_io.is_io_like());
    }

    #[test]
    fn exception_utils_wrapping_and_inspection() {
        let raw_io = CelebornError::Io(io::Error::new(io::ErrorKind::BrokenPipe, "pipe broken"));
        let wrapped_io = exception_utils::wrap_to_celeborn_io(raw_io);
        assert!(matches!(wrapped_io, CelebornError::CelebornIo { .. }));
        assert!(wrapped_io.to_string().contains("pipe broken"));

        let unretryable = exception_utils::wrap_io_to_unretryable(wrapped_io);
        assert!(matches!(
            unretryable,
            CelebornError::PartitionUnRetryAble { .. }
        ));

        // Non-I/O errors stay untouched.
        let non_io = CelebornError::SaslTimeout {
            message: "sasl expired".to_string(),
            source: None,
        };
        let passthrough = exception_utils::wrap_io_to_unretryable(non_io);
        assert!(matches!(passthrough, CelebornError::SaslTimeout { .. }));

        // Interrupted detection across causal chain.
        let interrupted_io = io::Error::new(io::ErrorKind::Interrupted, "einTR");
        let nested = CelebornError::celeborn_with_source("outer", interrupted_io);
        assert!(exception_utils::has_interrupted_cause(&nested));
        assert!(nested.stringify().contains("outer"));
        assert!(nested.stringify().contains("Caused by: einTR"));
        assert_eq!(exception_utils::stringify_optional_error(None), "(null)");

        // connect_fail heuristics.
        assert!(exception_utils::connect_fail(
            "Connection from /127.0.0.1:9097 closed"
        ));
        assert!(exception_utils::connect_fail("Connection reset by peer"));
        assert!(exception_utils::connect_fail(
            "Failed to send request RPC 42"
        ));
        assert!(!exception_utils::connect_fail("Disk full"));
    }

    #[tokio::test]
    async fn rpc_timeout_enriches_timeout_errors() {
        let timeout = RpcTimeout::new(Duration::from_millis(20), "celeborn.rpc.askTimeout");
        let res: Result<()> = timeout
            .await_result(
                async {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    Ok(())
                },
                "127.0.0.1:9097",
            )
            .await;

        let err = res.expect_err("expected timeout");
        let msg = err.to_string();
        assert!(msg.contains("127.0.0.1:9097"), "msg was: {msg}");
        assert!(msg.contains("celeborn.rpc.askTimeout"), "msg was: {msg}");

        // Already-enriched timeout error is not double-wrapped.
        let unchanged = timeout.add_message_if_timeout(err, "other:1234");
        assert_eq!(unchanged.to_string(), msg);

        // TimedOut io::Error is converted to enriched RpcTimeout.
        let io_to = CelebornError::Io(io::Error::new(io::ErrorKind::TimedOut, "socket timed out"));
        let enriched = timeout.add_message_if_timeout(io_to, "127.0.0.1:9097");
        assert!(matches!(enriched, CelebornError::RpcTimeout { .. }));
        assert!(enriched
            .to_string()
            .contains("socket timed out. This timeout of rpc address 127.0.0.1:9097 is controlled by celeborn.rpc.askTimeout"));
    }

    #[test]
    fn default_exception_maker_wraps_fetch_failure() {
        let maker = DefaultExceptionMaker;
        let err = maker.make_fetch_failure_exception(
            1,
            2,
            3,
            "worker-1",
            CelebornError::file_corrupted("bad crc"),
        );
        assert!(matches!(err, CelebornError::ChunkFetchFailure { .. }));
        assert!(err.to_string().contains("worker-1"));
        assert!(err.to_string().contains("bad crc"));
    }
}
