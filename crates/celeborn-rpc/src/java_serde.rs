//! Allow-listed Java `ObjectOutputStream` (`0xACED0005`) and `SerdeVersion::V2` (`0xFF`) wire codec.
//!
//! Provides wire-exact, `#![forbid(unsafe_code)]`, strictly allow-listed serialization and
//! deserialization for Apache Celeborn 0.7.0's control-plane `NettyRpcEnv` framing:
//!
//! - `org.apache.celeborn.common.network.protocol.TransportMessage`
//!   (`serialVersionUID = -3259000920699629773`, `SerdeVersion::V1` via Java serialization and
//!   `SerdeVersion::V2` via `0xFF` language-agnostic framing for C++ clients)
//! - `org.apache.celeborn.common.rpc.netty.RpcEndpointVerifier$CheckExistence`
//!   (`serialVersionUID = 492543523453`)
//! - `java.lang.Boolean` (`serialVersionUID = -3665804199014368530`)
//! - `org.apache.celeborn.common.rpc.netty.RpcFailure` (`serialVersionUID = 2793139166962436434`)
//! - Allow-listed `java.lang.Throwable` error frames including
//!   `org.apache.celeborn.common.client.MasterNotLeaderException`
//!   (`serialVersionUID = -2552475565785098271`),
//!   `org.apache.celeborn.common.rpc.RpcEndpointNotFoundException`, and core JDK / Celeborn
//!   exception types.
//!
//! Any class outside the explicit allow-list (as well as dynamic proxies, `TC_CLASS`, and
//! malformed/oversized streams) is rejected before object instantiation or unbounded allocation,
//! neutralizing CWE-502 deserialization gadgets and memory exhaustion attacks.

use std::collections::HashMap;
use std::fmt;
use std::io;
use std::sync::Arc;

use bytes::{BufMut, Bytes, BytesMut};
use celeborn_common::conf::CelebornConf;
use celeborn_common::error::{CelebornError, MasterNotLeaderInfo};
use celeborn_proto::control_messages::{CheckExistence, JAVA_BOOLEAN_SERIAL_VERSION_UID};
use celeborn_proto::{SerdeVersion, TransportMessage, TransportMessageError};
use thiserror::Error;

// ---------------------------------------------------------------------------
// Java Object Serialization Stream Protocol constants
// ---------------------------------------------------------------------------

/// Java `ObjectStreamConstants.STREAM_MAGIC` (`0xACED`).
pub const STREAM_MAGIC: u16 = 0xACED;

/// Java `ObjectStreamConstants.STREAM_VERSION` (`0x0005`).
pub const STREAM_VERSION: u16 = 0x0005;

/// 4-byte Java `ObjectOutputStream` header (`[0xAC, 0xED, 0x00, 0x05]`).
pub const JAVA_STREAM_HEADER: [u8; 4] = [0xAC, 0xED, 0x00, 0x05];

/// Initial wire handle assigned by `ObjectOutputStream` (`0x007E0000`).
pub const BASE_WIRE_HANDLE: u32 = 0x007E_0000;

const TC_NULL: u8 = 0x70;
const TC_REFERENCE: u8 = 0x71;
const TC_CLASSDESC: u8 = 0x72;
const TC_OBJECT: u8 = 0x73;
const TC_STRING: u8 = 0x74;
const TC_ARRAY: u8 = 0x75;
const TC_CLASS: u8 = 0x76;
const TC_BLOCKDATA: u8 = 0x77;
const TC_ENDBLOCKDATA: u8 = 0x78;
const TC_RESET: u8 = 0x79;
const TC_BLOCKDATALONG: u8 = 0x7A;
const TC_EXCEPTION: u8 = 0x7B;
const TC_LONGSTRING: u8 = 0x7C;
const TC_PROXYCLASSDESC: u8 = 0x7D;
const TC_ENUM: u8 = 0x7E;

const SC_WRITE_METHOD: u8 = 0x01;
const SC_SERIALIZABLE: u8 = 0x02;
const SC_EXTERNALIZABLE: u8 = 0x04;
const SC_ENUM: u8 = 0x10;

// ---------------------------------------------------------------------------
// Allow-listed JVM class names & serialVersionUID constants
// ---------------------------------------------------------------------------

pub const CLASS_TRANSPORT_MESSAGE: &str =
    "org.apache.celeborn.common.network.protocol.TransportMessage";
pub const CLASS_SERDE_VERSION: &str = "org.apache.celeborn.common.network.protocol.SerdeVersion";
pub const CLASS_CHECK_EXISTENCE: &str = CheckExistence::JAVA_CLASS_NAME;
pub const CLASS_JAVA_BOOLEAN: &str = "java.lang.Boolean";
pub const CLASS_JAVA_ENUM: &str = "java.lang.Enum";
pub const CLASS_RPC_FAILURE: &str = "org.apache.celeborn.common.rpc.netty.RpcFailure";
pub const CLASS_MASTER_NOT_LEADER: &str =
    "org.apache.celeborn.common.client.MasterNotLeaderException";
pub const CLASS_RPC_ENDPOINT_NOT_FOUND: &str =
    "org.apache.celeborn.common.rpc.RpcEndpointNotFoundException";
pub const CLASS_CELEBORN_EXCEPTION: &str = "org.apache.celeborn.common.exception.CelebornException";
pub const CLASS_CELEBORN_IO_EXCEPTION: &str =
    "org.apache.celeborn.common.exception.CelebornIOException";
pub const CLASS_CELEBORN_RUNTIME_EXCEPTION: &str =
    "org.apache.celeborn.common.exception.CelebornRuntimeException";
pub const CLASS_RPC_ENV_STOPPED: &str = "org.apache.celeborn.common.rpc.RpcEnvStoppedException";
pub const CLASS_OUTBOX_STOPPED: &str = "org.apache.celeborn.common.rpc.OutboxStoppedException";
pub const CLASS_RPC_TIMEOUT_EXCEPTION: &str = "org.apache.celeborn.common.rpc.RpcTimeoutException";
pub const CLASS_ALREADY_CLOSED_EXCEPTION: &str =
    "org.apache.celeborn.common.exception.AlreadyClosedException";
pub const CLASS_FILE_CORRUPTED_EXCEPTION: &str =
    "org.apache.celeborn.common.exception.FileCorruptedException";
pub const CLASS_PARTITION_UNRETRYABLE_EXCEPTION: &str =
    "org.apache.celeborn.common.exception.PartitionUnRetryAbleException";
pub const CLASS_CHUNK_FETCH_FAILURE_EXCEPTION: &str =
    "org.apache.celeborn.common.network.client.ChunkFetchFailureException";
pub const CLASS_SASL_TIMEOUT_EXCEPTION: &str =
    "org.apache.celeborn.common.network.sasl.SaslTimeoutException";

pub const CLASS_THROWABLE: &str = "java.lang.Throwable";
pub const CLASS_EXCEPTION: &str = "java.lang.Exception";
pub const CLASS_RUNTIME_EXCEPTION: &str = "java.lang.RuntimeException";
pub const CLASS_IO_EXCEPTION: &str = "java.io.IOException";
pub const CLASS_ERROR: &str = "java.lang.Error";
pub const CLASS_ILLEGAL_ARGUMENT_EXCEPTION: &str = "java.lang.IllegalArgumentException";
pub const CLASS_ILLEGAL_STATE_EXCEPTION: &str = "java.lang.IllegalStateException";
pub const CLASS_UNSUPPORTED_OPERATION_EXCEPTION: &str = "java.lang.UnsupportedOperationException";
pub const CLASS_NULL_POINTER_EXCEPTION: &str = "java.lang.NullPointerException";
pub const CLASS_TIMEOUT_EXCEPTION: &str = "java.util.concurrent.TimeoutException";
pub const CLASS_STACK_TRACE_ELEMENT: &str = "java.lang.StackTraceElement";
pub const CLASS_BYTE_ARRAY: &str = "[B";
pub const CLASS_STACK_TRACE_ARRAY: &str = "[Ljava.lang.StackTraceElement;";
pub const CLASS_EMPTY_LIST: &str = "java.util.Collections$EmptyList";
pub const CLASS_UNMODIFIABLE_RANDOM_ACCESS_LIST: &str =
    "java.util.Collections$UnmodifiableRandomAccessList";
pub const CLASS_UNMODIFIABLE_LIST: &str = "java.util.Collections$UnmodifiableList";
pub const CLASS_UNMODIFIABLE_COLLECTION: &str = "java.util.Collections$UnmodifiableCollection";
pub const CLASS_ARRAY_LIST: &str = "java.util.ArrayList";
pub const CLASS_LINKED_LIST: &str = "java.util.LinkedList";
pub const CLASS_COLL_SER: &str = "java.util.CollSer";
pub const CLASS_IMMUTABLE_LIST_N: &str = "java.util.ImmutableCollections$ListN";
pub const CLASS_IMMUTABLE_ABSTRACT_LIST: &str =
    "java.util.ImmutableCollections$AbstractImmutableList";

pub const SUID_TRANSPORT_MESSAGE: i64 = TransportMessage::SERIAL_VERSION_UID;
pub const SUID_CHECK_EXISTENCE: i64 = CheckExistence::SERIAL_VERSION_UID;
pub const SUID_JAVA_BOOLEAN: i64 = JAVA_BOOLEAN_SERIAL_VERSION_UID;
pub const SUID_RPC_FAILURE: i64 = 2793139166962436434;
pub const SUID_MASTER_NOT_LEADER: i64 = -2552475565785098271;
pub const SUID_THROWABLE: i64 = -3042686055658047285;
pub const SUID_EXCEPTION: i64 = -3387516993124229948;
pub const SUID_RUNTIME_EXCEPTION: i64 = -7034897190745766939;
pub const SUID_IO_EXCEPTION: i64 = 7818375828146090155;
pub const SUID_ERROR: i64 = 4980196508277280342;
pub const SUID_ILLEGAL_ARGUMENT_EXCEPTION: i64 = -5365630128856068164;
pub const SUID_ILLEGAL_STATE_EXCEPTION: i64 = -1848914673093119416;
pub const SUID_UNSUPPORTED_OPERATION_EXCEPTION: i64 = -1242599979055084673;
pub const SUID_NULL_POINTER_EXCEPTION: i64 = 5162710183389028792;
pub const SUID_TIMEOUT_EXCEPTION: i64 = 1900926677490660714;
pub const SUID_STACK_TRACE_ELEMENT: i64 = 6992337162326171013;
pub const SUID_BYTE_ARRAY: i64 = -5984413125824719648;
pub const SUID_STACK_TRACE_ARRAY: i64 = 163864874655228473;
pub const SUID_EMPTY_LIST: i64 = 8842843931221139166;
pub const SUID_UNMODIFIABLE_RANDOM_ACCESS_LIST: i64 = -2542308836966382001;
pub const SUID_UNMODIFIABLE_LIST: i64 = -283967356065247728;
pub const SUID_UNMODIFIABLE_COLLECTION: i64 = 1820017752578914078;
pub const SUID_ARRAY_LIST: i64 = 8683452581122892189;
pub const SUID_LINKED_LIST: i64 = 876323262645176354;
pub const SUID_COLL_SER: i64 = 6309168927139932177;

const DESC_STRING: &str = "Ljava/lang/String;";
const DESC_BYTE_ARRAY: &str = "[B";
const DESC_SERDE_VERSION: &str = "Lorg/apache/celeborn/common/network/protocol/SerdeVersion;";
const DESC_THROWABLE: &str = "Ljava/lang/Throwable;";
const DESC_STACK_TRACE_ARRAY: &str = "[Ljava/lang/StackTraceElement;";
const DESC_LIST: &str = "Ljava/util/List;";

// ---------------------------------------------------------------------------
// Public errors, limits, and wire types
// ---------------------------------------------------------------------------

/// Errors produced by the allow-listed Java serialization and V2 framing codec.
#[derive(Debug, Error)]
pub enum JavaSerdeError {
    /// Stream did not start with `0xACED0005` (V1) or `0xFF` (V2).
    #[error(
        "invalid Java serialization stream header: magic=0x{magic:04x}, version=0x{version:04x}"
    )]
    InvalidStreamHeader { magic: u16, version: u16 },

    /// Input ended before the frame was complete.
    #[error("unexpected end of Java serialization stream")]
    UnexpectedEof,

    /// Class name is not in the strict Celeborn control-plane allow-list.
    #[error("disallowed class in Java deserialization stream: {class_name}")]
    UnsupportedClass { class_name: String },

    /// Class `serialVersionUID` did not match the expected wire constant.
    #[error("serialVersionUID mismatch for {class_name}: expected {expected}, got {actual}")]
    SerialVersionUidMismatch {
        class_name: String,
        expected: i64,
        actual: i64,
    },

    /// Unrecognized or prohibited `TC_*` token byte.
    #[error("unsupported Java serialization type code: 0x{0:02x}")]
    InvalidTypeCode(u8),

    /// Invalid primitive/object field descriptor type code.
    #[error("invalid field type code in class descriptor: 0x{0:02x}")]
    InvalidFieldTypeCode(u8),

    /// Invalid or unresolved `TC_REFERENCE` handle.
    #[error("invalid Java serialization handle reference: 0x{0:08x}")]
    InvalidReference(u32),

    /// Malformed Java Modified UTF-8 string.
    #[error("invalid Modified UTF-8 sequence: {0}")]
    InvalidModifiedUtf8(String),

    /// Enum constant name is not recognized for the given enum class.
    #[error("invalid enum constant {constant} for {enum_class}")]
    InvalidEnumConstant {
        enum_class: String,
        constant: String,
    },

    /// Unsupported `SC_*` class descriptor flags (e.g. `SC_EXTERNALIZABLE`).
    #[error("unsupported class descriptor flags 0x{flags:02x} for {class_name}")]
    InvalidClassFlags { class_name: String, flags: u8 },

    /// Allow-listed class did not match its expected field layout or invariants.
    #[error("invalid object layout: {0}")]
    InvalidObjectLayout(String),

    /// Decoded value is not a valid top-level RPC payload (e.g., `null`, raw `String`, helper).
    #[error("unsupported top-level object in RPC stream: {description}")]
    UnsupportedTopLevelObject { description: String },

    /// Configured deserialization resource limit was exceeded.
    #[error("deserialization {limit} limit exceeded: {actual} > {max}")]
    LimitExceeded {
        limit: &'static str,
        actual: usize,
        max: usize,
    },

    /// `SerdeVersion::V2` `TransportMessage` decode error.
    #[error(transparent)]
    TransportMessage(#[from] TransportMessageError),

    /// Wire encoding constraint failed (e.g., length overflow).
    #[error("Java serialization encoding error: {0}")]
    EncodingError(String),
}

/// Resource bounds enforced while deserializing untrusted Java serialization frames.
///
/// Mirrors `celeborn.serializer.deserialization.filter.*` in `CelebornConf`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeserializationLimits {
    /// Maximum nesting depth of the decoded object graph (`maxDepth`).
    pub max_depth: usize,
    /// Maximum length of object arrays such as `StackTraceElement[]` (`maxArrayLength`).
    ///
    /// Primitive `byte[]` payloads inside `TransportMessage` are bounded by `max_stream_bytes`
    /// and remaining input length (matching `JavaDeserializerFilter`'s primitive-array override).
    pub max_array_length: usize,
    /// Maximum number of handles / references / resets tracked in a single stream (`maxReferences`).
    pub max_references: usize,
    /// Maximum input stream size in bytes (`maxStreamBytes`).
    pub max_stream_bytes: usize,
}

impl Default for DeserializationLimits {
    fn default() -> Self {
        Self {
            max_depth: 100,
            max_array_length: 10_000,
            max_references: 100_000,
            max_stream_bytes: 100_000_000,
        }
    }
}

impl DeserializationLimits {
    /// Builds [`DeserializationLimits`] from [`CelebornConf`].
    pub fn from_conf(conf: &CelebornConf) -> Self {
        let defaults = Self::default();
        let max_depth = conf
            .serializer_deserialization_filter_max_depth()
            .ok()
            .and_then(|v| usize::try_from(v).ok())
            .filter(|&v| v > 0)
            .unwrap_or(defaults.max_depth);
        let max_array_length = conf
            .serializer_deserialization_filter_max_array_length()
            .ok()
            .and_then(|v| usize::try_from(v).ok())
            .filter(|&v| v > 0)
            .unwrap_or(defaults.max_array_length);
        let max_references = conf
            .serializer_deserialization_filter_max_references()
            .ok()
            .and_then(|v| usize::try_from(v).ok())
            .filter(|&v| v > 0)
            .unwrap_or(defaults.max_references);
        let max_stream_bytes = conf
            .serializer_deserialization_filter_max_stream_bytes()
            .ok()
            .and_then(|v| usize::try_from(v).ok())
            .filter(|&v| v > 0)
            .unwrap_or(defaults.max_stream_bytes);
        Self {
            max_depth,
            max_array_length,
            max_references,
            max_stream_bytes,
        }
    }
}

/// Decoded `java.lang.StackTraceElement` attached to a Java `Throwable`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JavaStackTraceElement {
    pub declaring_class: String,
    pub method_name: String,
    pub file_name: Option<String>,
    pub line_number: i32,
    pub class_loader_name: Option<String>,
    pub module_name: Option<String>,
    pub module_version: Option<String>,
}

/// Structured representation of an allow-listed Java `Throwable` error frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JavaThrowable {
    /// `org.apache.celeborn.common.client.MasterNotLeaderException`.
    MasterNotLeader {
        message: Option<String>,
        leader_peer: String,
        internal_leader_peer: String,
        cause: Option<Box<JavaThrowable>>,
        stack_trace: Vec<JavaStackTraceElement>,
    },
    /// `org.apache.celeborn.common.rpc.RpcEndpointNotFoundException`.
    RpcEndpointNotFound {
        message: Option<String>,
        uri: String,
        cause: Option<Box<JavaThrowable>>,
        stack_trace: Vec<JavaStackTraceElement>,
    },
    /// Any other allow-listed `java.lang.Throwable` subclass (e.g. `Throwable`, `Exception`,
    /// `IOException`, `RuntimeException`, `CelebornException`, `CelebornIOException`,
    /// `RpcEnvStoppedException`, `OutboxStoppedException`, `IllegalStateException`, etc.).
    Generic {
        class_name: String,
        message: Option<String>,
        cause: Option<Box<JavaThrowable>>,
        stack_trace: Vec<JavaStackTraceElement>,
    },
}

impl JavaThrowable {
    /// Constructs a [`JavaThrowable::MasterNotLeader`] matching the 3-argument Java constructor.
    pub fn master_not_leader(
        current_peer: impl AsRef<str>,
        suggested_leader_peer: impl Into<String>,
        cause: Option<JavaThrowable>,
    ) -> Self {
        let suggested = suggested_leader_peer.into();
        let cause_msg = cause.as_ref().and_then(Self::message);
        let info = MasterNotLeaderInfo::with_internal_peer(
            current_peer.as_ref(),
            (suggested.clone(), suggested.clone()),
            (suggested.clone(), suggested.clone()),
            false,
            cause_msg,
        );
        Self::MasterNotLeader {
            message: Some(info.message().to_string()),
            leader_peer: info.suggested_leader_address().to_string(),
            internal_leader_peer: info.suggested_internal_leader_address().to_string(),
            cause: cause.map(Box::new),
            stack_trace: Vec::new(),
        }
    }

    /// Constructs a [`JavaThrowable::MasterNotLeader`] with distinct external and internal
    /// leader peer addresses.
    pub fn master_not_leader_with_internal(
        message: impl Into<String>,
        leader_peer: impl Into<String>,
        internal_leader_peer: impl Into<String>,
        cause: Option<JavaThrowable>,
    ) -> Self {
        Self::MasterNotLeader {
            message: Some(message.into()),
            leader_peer: leader_peer.into(),
            internal_leader_peer: internal_leader_peer.into(),
            cause: cause.map(Box::new),
            stack_trace: Vec::new(),
        }
    }

    /// Constructs a [`JavaThrowable::RpcEndpointNotFound`] matching
    /// `new RpcEndpointNotFoundException(uri)`.
    pub fn rpc_endpoint_not_found(uri: impl Into<String>) -> Self {
        let uri = uri.into();
        let message = format!("Cannot find endpoint: {uri}");
        Self::RpcEndpointNotFound {
            message: Some(message),
            uri,
            cause: None,
            stack_trace: Vec::new(),
        }
    }

    /// Constructs a [`JavaThrowable::Generic`] for a given allow-listed JVM exception class name.
    pub fn generic(
        class_name: impl Into<String>,
        message: Option<String>,
        cause: Option<JavaThrowable>,
    ) -> Self {
        Self::Generic {
            class_name: class_name.into(),
            message,
            cause: cause.map(Box::new),
            stack_trace: Vec::new(),
        }
    }

    /// Returns the JVM class name of this exception.
    pub fn class_name(&self) -> &str {
        match self {
            Self::MasterNotLeader { .. } => CLASS_MASTER_NOT_LEADER,
            Self::RpcEndpointNotFound { .. } => CLASS_RPC_ENDPOINT_NOT_FOUND,
            Self::Generic { class_name, .. } => class_name.as_str(),
        }
    }

    /// Returns the `detailMessage` of this exception, if present.
    pub fn message(&self) -> Option<&str> {
        match self {
            Self::MasterNotLeader { message, .. }
            | Self::RpcEndpointNotFound { message, .. }
            | Self::Generic { message, .. } => message.as_deref(),
        }
    }

    /// Returns the nested cause, if present.
    pub fn cause(&self) -> Option<&JavaThrowable> {
        match self {
            Self::MasterNotLeader { cause, .. }
            | Self::RpcEndpointNotFound { cause, .. }
            | Self::Generic { cause, .. } => cause.as_deref(),
        }
    }

    /// Returns the decoded stack trace elements.
    pub fn stack_trace(&self) -> &[JavaStackTraceElement] {
        match self {
            Self::MasterNotLeader { stack_trace, .. }
            | Self::RpcEndpointNotFound { stack_trace, .. }
            | Self::Generic { stack_trace, .. } => stack_trace.as_slice(),
        }
    }

    /// Converts this wire `Throwable` into the unified [`CelebornError`] hierarchy.
    pub fn to_celeborn_error(&self) -> CelebornError {
        match self {
            Self::MasterNotLeader {
                message,
                leader_peer,
                internal_leader_peer,
                cause,
                ..
            } => {
                let current_peer = message
                    .as_deref()
                    .and_then(extract_current_peer_from_message)
                    .unwrap_or("");
                let cause_err = cause.as_deref().map(Self::to_celeborn_error);
                let cause_msg = cause.as_deref().and_then(Self::message);
                let info = MasterNotLeaderInfo::with_internal_peer(
                    current_peer,
                    (leader_peer.clone(), leader_peer.clone()),
                    (internal_leader_peer.clone(), internal_leader_peer.clone()),
                    false,
                    cause_msg,
                );
                CelebornError::master_not_leader_info(
                    info,
                    cause_err.map(|e| Box::new(e) as celeborn_common::error::BoxedError),
                )
            }
            Self::RpcEndpointNotFound { uri, .. } => {
                CelebornError::rpc_endpoint_not_found(uri.clone())
            }
            Self::Generic {
                class_name,
                message,
                cause,
                ..
            } => {
                let msg = message.clone().unwrap_or_else(|| class_name.clone());
                let cause_err = cause.as_deref().map(Self::to_celeborn_error);
                match class_name.as_str() {
                    CLASS_RPC_ENV_STOPPED => CelebornError::RpcEnvStopped,
                    CLASS_OUTBOX_STOPPED => CelebornError::OutboxStopped,
                    CLASS_RPC_TIMEOUT_EXCEPTION | CLASS_TIMEOUT_EXCEPTION => {
                        CelebornError::rpc_timeout(msg)
                    }
                    CLASS_ALREADY_CLOSED_EXCEPTION => match cause_err {
                        Some(c) => CelebornError::already_closed_with_source(msg, c),
                        None => CelebornError::already_closed(msg),
                    },
                    CLASS_FILE_CORRUPTED_EXCEPTION => match cause_err {
                        Some(c) => CelebornError::file_corrupted_with_source(msg, c),
                        None => CelebornError::file_corrupted(msg),
                    },
                    CLASS_PARTITION_UNRETRYABLE_EXCEPTION => match cause_err {
                        Some(c) => CelebornError::partition_unretryable_with_source(msg, c),
                        None => CelebornError::partition_unretryable(msg),
                    },
                    CLASS_CHUNK_FETCH_FAILURE_EXCEPTION => match cause_err {
                        Some(c) => CelebornError::chunk_fetch_failure_with_source(msg, c),
                        None => CelebornError::chunk_fetch_failure(msg),
                    },
                    CLASS_SASL_TIMEOUT_EXCEPTION => match cause_err {
                        Some(c) => CelebornError::sasl_timeout_with_source(msg, c),
                        None => CelebornError::sasl_timeout(msg),
                    },
                    CLASS_CELEBORN_IO_EXCEPTION => match cause_err {
                        Some(c) => CelebornError::celeborn_io_with_source(msg, c),
                        None => CelebornError::celeborn_io(msg),
                    },
                    CLASS_IO_EXCEPTION => CelebornError::Io(io::Error::other(msg)),
                    CLASS_CELEBORN_RUNTIME_EXCEPTION
                    | CLASS_RUNTIME_EXCEPTION
                    | CLASS_ILLEGAL_ARGUMENT_EXCEPTION
                    | CLASS_ILLEGAL_STATE_EXCEPTION
                    | CLASS_UNSUPPORTED_OPERATION_EXCEPTION
                    | CLASS_NULL_POINTER_EXCEPTION => match cause_err {
                        Some(c) => CelebornError::runtime_with_source(msg, c),
                        None => CelebornError::runtime(msg),
                    },
                    _ => match cause_err {
                        Some(c) => CelebornError::celeborn_with_source(msg, c),
                        None => CelebornError::celeborn(msg),
                    },
                }
            }
        }
    }

    /// Converts a [`CelebornError`] into a wire-serializable [`JavaThrowable`].
    ///
    /// Uses JDK/Java classes with stable cross-version `serialVersionUID`s (`MasterNotLeaderException`,
    /// `java.io.IOException`, `java.lang.IllegalStateException`, `java.lang.RuntimeException`,
    /// `java.util.concurrent.TimeoutException`, `java.lang.Exception`) so any JVM
    /// Master/Worker/Client (Scala 2.12 or 2.13, JDK 8–21) can deserialize the error cleanly.
    pub fn from_celeborn_error(err: &CelebornError) -> Self {
        match err {
            CelebornError::MasterNotLeader { info, source } => Self::MasterNotLeader {
                message: Some(info.message().to_string()),
                leader_peer: info.suggested_leader_address().to_string(),
                internal_leader_peer: info.suggested_internal_leader_address().to_string(),
                cause: source.as_deref().map(|s| {
                    Box::new(Self::generic(CLASS_IO_EXCEPTION, Some(s.to_string()), None))
                }),
                stack_trace: Vec::new(),
            },
            CelebornError::RpcEndpointNotFound { .. } => {
                Self::generic(CLASS_EXCEPTION, Some(err.to_string()), None)
            }
            CelebornError::RpcEnvStopped => {
                Self::generic(CLASS_ILLEGAL_STATE_EXCEPTION, Some(err.to_string()), None)
            }
            CelebornError::RpcTimeout { message, .. } => {
                Self::generic(CLASS_TIMEOUT_EXCEPTION, Some(message.clone()), None)
            }
            CelebornError::Io(_)
            | CelebornError::CelebornIo { .. }
            | CelebornError::AlreadyClosed { .. }
            | CelebornError::FileCorrupted { .. }
            | CelebornError::PartitionUnRetryAble { .. }
            | CelebornError::ChunkFetchFailure { .. } => {
                Self::generic(CLASS_IO_EXCEPTION, Some(err.to_string()), None)
            }
            CelebornError::Runtime { message, .. } | CelebornError::SaslTimeout { message, .. } => {
                Self::generic(CLASS_RUNTIME_EXCEPTION, Some(message.clone()), None)
            }
            _ => Self::generic(CLASS_EXCEPTION, Some(err.to_string()), None),
        }
    }
}

impl fmt::Display for JavaThrowable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.message() {
            Some(msg) => write!(f, "{}: {msg}", self.class_name()),
            None => f.write_str(self.class_name()),
        }
    }
}

fn extract_current_peer_from_message(msg: &str) -> Option<&str> {
    let rest = msg.strip_prefix("Master:")?;
    let idx = rest.find(" is not the leader.")?;
    Some(&rest[..idx])
}

fn extract_uri_from_endpoint_not_found_message(msg: &str) -> String {
    msg.strip_prefix("Cannot find endpoint: ")
        .unwrap_or(msg)
        .to_string()
}

/// Top-level allow-listed message carried inside Celeborn's control-plane `JavaSerializer`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RpcWireMessage {
    /// `org.apache.celeborn.common.network.protocol.TransportMessage` (V1 Java stream or V2 `0xFF`).
    TransportMessage(TransportMessage),
    /// `org.apache.celeborn.common.rpc.netty.RpcEndpointVerifier$CheckExistence`.
    CheckExistence(CheckExistence),
    /// `java.lang.Boolean` (reply from `endpoint-verifier`).
    Boolean(bool),
    /// `org.apache.celeborn.common.rpc.netty.RpcFailure` wrapping a `Throwable` error frame.
    RpcFailure(JavaThrowable),
    /// Direct top-level `java.lang.Throwable` error frame (`MasterNotLeaderException`,
    /// `RpcEndpointNotFoundException`, or other allow-listed `Throwable`).
    Throwable(JavaThrowable),
}

impl From<TransportMessage> for RpcWireMessage {
    fn from(msg: TransportMessage) -> Self {
        Self::TransportMessage(msg)
    }
}

impl From<CheckExistence> for RpcWireMessage {
    fn from(msg: CheckExistence) -> Self {
        Self::CheckExistence(msg)
    }
}

impl From<bool> for RpcWireMessage {
    fn from(val: bool) -> Self {
        Self::Boolean(val)
    }
}

impl From<JavaThrowable> for RpcWireMessage {
    fn from(err: JavaThrowable) -> Self {
        Self::Throwable(err)
    }
}

/// Stateless, thread-safe allow-listed Java `ObjectOutputStream` / `ObjectInputStream` and
/// `SerdeVersion::V2` codec mirroring `JavaSerializer` / `JavaSerializerInstance`.
#[derive(Debug, Clone)]
pub struct JavaSerializer {
    limits: DeserializationLimits,
}

impl Default for JavaSerializer {
    fn default() -> Self {
        Self::new()
    }
}

impl JavaSerializer {
    /// Creates a `JavaSerializer` with default [`DeserializationLimits`].
    pub fn new() -> Self {
        Self {
            limits: DeserializationLimits::default(),
        }
    }

    /// Creates a `JavaSerializer` configured from [`CelebornConf`].
    pub fn from_conf(conf: &CelebornConf) -> Self {
        Self {
            limits: DeserializationLimits::from_conf(conf),
        }
    }

    /// Creates a `JavaSerializer` with explicit [`DeserializationLimits`].
    pub fn with_limits(limits: DeserializationLimits) -> Self {
        Self { limits }
    }

    /// Returns the active [`DeserializationLimits`].
    pub fn limits(&self) -> &DeserializationLimits {
        &self.limits
    }

    /// Serializes an [`RpcWireMessage`] into bytes.
    ///
    /// - If `msg` is a [`TransportMessage`] with [`SerdeVersion::V2`], writes the `0xFF` marker
    ///   followed by `[message_type: i32 BE][payload_len: i32 BE][payload]`.
    /// - Otherwise, writes a wire-exact Java `ObjectOutputStream` (`0xACED0005`) stream.
    pub fn serialize(&self, msg: &RpcWireMessage) -> Result<Bytes, JavaSerdeError> {
        let mut buf = BytesMut::with_capacity(estimate_capacity(msg));
        self.serialize_into(msg, &mut buf)?;
        Ok(buf.freeze())
    }

    /// Appends the wire-encoded [`RpcWireMessage`] directly into `dst`.
    pub fn serialize_into(
        &self,
        msg: &RpcWireMessage,
        dst: &mut BytesMut,
    ) -> Result<(), JavaSerdeError> {
        if let RpcWireMessage::TransportMessage(tm) = msg {
            if tm.serde_version() == SerdeVersion::V2 {
                dst.put_u8(SerdeVersion::V2.marker());
                tm.encode_to_buf(dst)?;
                return Ok(());
            }
        }

        let mut writer = JavaStreamWriter::new(dst);
        writer.write_header();
        match msg {
            RpcWireMessage::TransportMessage(tm) => writer.write_transport_message(tm)?,
            RpcWireMessage::CheckExistence(ce) => writer.write_check_existence(ce)?,
            RpcWireMessage::Boolean(b) => writer.write_boolean(*b)?,
            RpcWireMessage::RpcFailure(err) => writer.write_rpc_failure(err)?,
            RpcWireMessage::Throwable(err) => writer.write_throwable(err)?,
        }
        Ok(())
    }

    /// Deserializes an [`RpcWireMessage`] from `bytes` (zero-copy for `TransportMessage` payloads).
    ///
    /// Automatically dispatches `SerdeVersion::V2` (`0xFF`) vs Java `ObjectOutputStream` (`0xACED0005`).
    pub fn deserialize(&self, bytes: Bytes) -> Result<RpcWireMessage, JavaSerdeError> {
        if bytes.len() > self.limits.max_stream_bytes {
            return Err(JavaSerdeError::LimitExceeded {
                limit: "maxStreamBytes",
                actual: bytes.len(),
                max: self.limits.max_stream_bytes,
            });
        }
        if bytes.is_empty() {
            return Err(JavaSerdeError::UnexpectedEof);
        }
        if bytes[0] == SerdeVersion::V2.marker() {
            let tm = TransportMessage::from_v2_bytes(bytes)?;
            return Ok(RpcWireMessage::TransportMessage(tm));
        }

        let mut reader = JavaStreamReader::new(bytes, self.limits);
        reader.read_top_level()
    }

    /// Deserializes an [`RpcWireMessage`] from a byte slice.
    pub fn deserialize_slice(&self, slice: &[u8]) -> Result<RpcWireMessage, JavaSerdeError> {
        if slice.len() > self.limits.max_stream_bytes {
            return Err(JavaSerdeError::LimitExceeded {
                limit: "maxStreamBytes",
                actual: slice.len(),
                max: self.limits.max_stream_bytes,
            });
        }
        self.deserialize(Bytes::copy_from_slice(slice))
    }

    /// Convenience helper to serialize a [`TransportMessage`].
    pub fn serialize_transport_message(
        &self,
        msg: &TransportMessage,
    ) -> Result<Bytes, JavaSerdeError> {
        self.serialize(&RpcWireMessage::TransportMessage(msg.clone()))
    }

    /// Convenience helper to serialize a [`CheckExistence`] request.
    pub fn serialize_check_existence(&self, req: &CheckExistence) -> Result<Bytes, JavaSerdeError> {
        self.serialize(&RpcWireMessage::CheckExistence(req.clone()))
    }

    /// Convenience helper to serialize a `java.lang.Boolean`.
    pub fn serialize_boolean(&self, value: bool) -> Result<Bytes, JavaSerdeError> {
        self.serialize(&RpcWireMessage::Boolean(value))
    }

    /// Convenience helper to serialize an `RpcFailure(Throwable)` response.
    pub fn serialize_rpc_failure(&self, err: &JavaThrowable) -> Result<Bytes, JavaSerdeError> {
        self.serialize(&RpcWireMessage::RpcFailure(err.clone()))
    }

    /// Convenience helper to serialize a top-level `Throwable`.
    pub fn serialize_throwable(&self, err: &JavaThrowable) -> Result<Bytes, JavaSerdeError> {
        self.serialize(&RpcWireMessage::Throwable(err.clone()))
    }
}

fn estimate_capacity(msg: &RpcWireMessage) -> usize {
    match msg {
        RpcWireMessage::TransportMessage(tm) if tm.serde_version() == SerdeVersion::V2 => {
            1 + tm.encoded_len()
        }
        RpcWireMessage::TransportMessage(tm) => 280 + tm.payload().len(),
        RpcWireMessage::CheckExistence(ce) => 128 + ce.name.len(),
        RpcWireMessage::Boolean(_) => 48,
        RpcWireMessage::RpcFailure(_) | RpcWireMessage::Throwable(_) => 512,
    }
}

// ---------------------------------------------------------------------------
// Modified UTF-8 (Java DataInput / DataOutput / ObjectStream) codec
// ---------------------------------------------------------------------------

/// Encodes a Rust UTF-8 string into Java Modified UTF-8 bytes.
///
/// Matches `java.io.DataOutput.writeUTF`:
/// - `U+0000` encodes as `[0xC0, 0x80]`.
/// - `U+0001..=U+007F` encodes as 1 byte.
/// - `U+0080..=U+07FF` encodes as 2 bytes.
/// - `U+0800..=U+FFFF` encodes as 3 bytes.
/// - `U+10000..=U+10FFFF` encodes as a UTF-16 surrogate pair (two 3-byte CESU-8 sequences).
pub(crate) fn encode_modified_utf8(s: &str) -> Vec<u8> {
    // Fast path: pure non-NUL ASCII is identical in UTF-8 and Modified UTF-8.
    if s.bytes().all(|b| b != 0 && b < 0x80) {
        return s.as_bytes().to_vec();
    }

    let mut out = Vec::with_capacity(s.len());
    for ch in s.chars() {
        let code = ch as u32;
        if (0x0001..=0x007F).contains(&code) {
            out.push(code as u8);
        } else if code <= 0x07FF {
            // Includes U+0000 -> 0xC0 0x80
            out.push((0xC0 | ((code >> 6) & 0x1F)) as u8);
            out.push((0x80 | (code & 0x3F)) as u8);
        } else if code <= 0xFFFF {
            out.push((0xE0 | ((code >> 12) & 0x0F)) as u8);
            out.push((0x80 | ((code >> 6) & 0x3F)) as u8);
            out.push((0x80 | (code & 0x3F)) as u8);
        } else {
            // Supplementary code point -> UTF-16 surrogate pair, each as 3-byte MUTF-8
            let mut pair = [0u16; 2];
            for unit in ch.encode_utf16(&mut pair) {
                let u = *unit as u32;
                out.push((0xE0 | ((u >> 12) & 0x0F)) as u8);
                out.push((0x80 | ((u >> 6) & 0x3F)) as u8);
                out.push((0x80 | (u & 0x3F)) as u8);
            }
        }
    }
    out
}

/// Decodes Java Modified UTF-8 bytes into a Rust `String`.
pub(crate) fn decode_modified_utf8(bytes: &[u8]) -> Result<String, JavaSerdeError> {
    // Fast path: pure non-NUL ASCII.
    if bytes.iter().all(|&b| b != 0 && b < 0x80) {
        return String::from_utf8(bytes.to_vec())
            .map_err(|e| JavaSerdeError::InvalidModifiedUtf8(e.to_string()));
    }

    let mut utf16 = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let b0 = bytes[i];
        if b0 == 0 {
            return Err(JavaSerdeError::InvalidModifiedUtf8(
                "unexpected raw 0x00 byte in Modified UTF-8".to_string(),
            ));
        } else if b0 < 0x80 {
            utf16.push(u16::from(b0));
            i += 1;
        } else if (b0 & 0xE0) == 0xC0 {
            if i + 1 >= bytes.len() {
                return Err(JavaSerdeError::InvalidModifiedUtf8(
                    "truncated 2-byte Modified UTF-8 sequence".to_string(),
                ));
            }
            let b1 = bytes[i + 1];
            if (b1 & 0xC0) != 0x80 {
                return Err(JavaSerdeError::InvalidModifiedUtf8(
                    "invalid continuation byte in 2-byte Modified UTF-8 sequence".to_string(),
                ));
            }
            let unit = (u16::from(b0 & 0x1F) << 6) | u16::from(b1 & 0x3F);
            utf16.push(unit);
            i += 2;
        } else if (b0 & 0xF0) == 0xE0 {
            if i + 2 >= bytes.len() {
                return Err(JavaSerdeError::InvalidModifiedUtf8(
                    "truncated 3-byte Modified UTF-8 sequence".to_string(),
                ));
            }
            let b1 = bytes[i + 1];
            let b2 = bytes[i + 2];
            if (b1 & 0xC0) != 0x80 || (b2 & 0xC0) != 0x80 {
                return Err(JavaSerdeError::InvalidModifiedUtf8(
                    "invalid continuation byte in 3-byte Modified UTF-8 sequence".to_string(),
                ));
            }
            let unit =
                (u16::from(b0 & 0x0F) << 12) | (u16::from(b1 & 0x3F) << 6) | u16::from(b2 & 0x3F);
            utf16.push(unit);
            i += 3;
        } else {
            return Err(JavaSerdeError::InvalidModifiedUtf8(format!(
                "invalid leading byte 0x{b0:02x} in Modified UTF-8"
            )));
        }
    }

    String::from_utf16(&utf16)
        .map_err(|e| JavaSerdeError::InvalidModifiedUtf8(format!("unpaired surrogate: {e}")))
}

// ---------------------------------------------------------------------------
// Java ObjectOutputStream writer
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy)]
enum FieldSpec<'a> {
    Primitive {
        type_code: u8,
        name: &'a str,
    },
    Object {
        type_code: u8,
        name: &'a str,
        class_desc: &'a str,
    },
}

struct JavaStreamWriter<'a> {
    buf: &'a mut BytesMut,
    next_handle: u32,
    class_desc_handles: HashMap<String, u32>,
    string_handles: HashMap<String, u32>,
}

impl<'a> JavaStreamWriter<'a> {
    fn new(buf: &'a mut BytesMut) -> Self {
        Self {
            buf,
            next_handle: BASE_WIRE_HANDLE,
            class_desc_handles: HashMap::new(),
            string_handles: HashMap::new(),
        }
    }

    fn alloc_handle(&mut self) -> Result<u32, JavaSerdeError> {
        let h = self.next_handle;
        self.next_handle = self
            .next_handle
            .checked_add(1)
            .ok_or_else(|| JavaSerdeError::EncodingError("handle table overflow".to_string()))?;
        Ok(h)
    }

    fn write_header(&mut self) {
        self.buf.put_slice(&JAVA_STREAM_HEADER);
    }

    fn write_reference(&mut self, handle: u32) {
        self.buf.put_u8(TC_REFERENCE);
        self.buf.put_u32(handle);
    }

    fn write_short_utf(&mut self, s: &str) -> Result<(), JavaSerdeError> {
        let encoded = encode_modified_utf8(s);
        let len = u16::try_from(encoded.len()).map_err(|_| {
            JavaSerdeError::EncodingError(format!(
                "short UTF string exceeds 65535 bytes: {} bytes",
                encoded.len()
            ))
        })?;
        self.buf.put_u16(len);
        self.buf.put_slice(&encoded);
        Ok(())
    }

    /// Writes a string object (`TC_STRING`, `TC_LONGSTRING`, or `TC_REFERENCE` if already seen).
    fn write_string(&mut self, s: &str) -> Result<u32, JavaSerdeError> {
        if let Some(&handle) = self.string_handles.get(s) {
            self.write_reference(handle);
            return Ok(handle);
        }
        let encoded = encode_modified_utf8(s);
        let handle = self.alloc_handle()?;
        if let Ok(short_len) = u16::try_from(encoded.len()) {
            self.buf.put_u8(TC_STRING);
            self.buf.put_u16(short_len);
            self.buf.put_slice(&encoded);
        } else {
            let long_len = encoded.len() as u64;
            self.buf.put_u8(TC_LONGSTRING);
            self.buf.put_u64(long_len);
            self.buf.put_slice(&encoded);
        }
        self.string_handles.insert(s.to_string(), handle);
        Ok(handle)
    }

    fn write_opt_string(&mut self, s: Option<&str>) -> Result<(), JavaSerdeError> {
        match s {
            Some(v) => {
                self.write_string(v)?;
            }
            None => self.buf.put_u8(TC_NULL),
        }
        Ok(())
    }

    /// Writes a `TC_CLASSDESC` (or `TC_REFERENCE` if this class descriptor was already emitted),
    /// invoking `write_super` to emit its `superClassDesc`.
    fn write_class_desc<F>(
        &mut self,
        class_name: &str,
        suid: i64,
        flags: u8,
        fields: &[FieldSpec<'_>],
        write_super: F,
    ) -> Result<u32, JavaSerdeError>
    where
        F: FnOnce(&mut Self) -> Result<(), JavaSerdeError>,
    {
        if let Some(&handle) = self.class_desc_handles.get(class_name) {
            self.write_reference(handle);
            return Ok(handle);
        }

        self.buf.put_u8(TC_CLASSDESC);
        self.write_short_utf(class_name)?;
        self.buf.put_i64(suid);
        let handle = self.alloc_handle()?;
        self.class_desc_handles
            .insert(class_name.to_string(), handle);

        self.buf.put_u8(flags);
        let field_count = u16::try_from(fields.len()).map_err(|_| {
            JavaSerdeError::EncodingError("field count exceeds u16::MAX".to_string())
        })?;
        self.buf.put_u16(field_count);

        for field in fields {
            match *field {
                FieldSpec::Primitive { type_code, name } => {
                    self.buf.put_u8(type_code);
                    self.write_short_utf(name)?;
                }
                FieldSpec::Object {
                    type_code,
                    name,
                    class_desc,
                } => {
                    self.buf.put_u8(type_code);
                    self.write_short_utf(name)?;
                    self.write_string(class_desc)?;
                }
            }
        }

        self.buf.put_u8(TC_ENDBLOCKDATA);
        write_super(self)?;
        Ok(handle)
    }

    fn write_null_super(&mut self) -> Result<(), JavaSerdeError> {
        self.buf.put_u8(TC_NULL);
        Ok(())
    }

    fn write_boolean(&mut self, value: bool) -> Result<(), JavaSerdeError> {
        self.buf.put_u8(TC_OBJECT);
        self.write_class_desc(
            CLASS_JAVA_BOOLEAN,
            SUID_JAVA_BOOLEAN,
            SC_SERIALIZABLE,
            &[FieldSpec::Primitive {
                type_code: b'Z',
                name: "value",
            }],
            Self::write_null_super,
        )?;
        let _obj_handle = self.alloc_handle()?;
        self.buf.put_u8(u8::from(value));
        Ok(())
    }

    fn write_check_existence(&mut self, ce: &CheckExistence) -> Result<(), JavaSerdeError> {
        self.buf.put_u8(TC_OBJECT);
        self.write_class_desc(
            CLASS_CHECK_EXISTENCE,
            SUID_CHECK_EXISTENCE,
            SC_SERIALIZABLE,
            &[FieldSpec::Object {
                type_code: b'L',
                name: "name",
                class_desc: DESC_STRING,
            }],
            Self::write_null_super,
        )?;
        let _obj_handle = self.alloc_handle()?;
        self.write_string(&ce.name)?;
        Ok(())
    }

    fn write_transport_message(&mut self, tm: &TransportMessage) -> Result<(), JavaSerdeError> {
        let payload_len = i32::try_from(tm.payload().len()).map_err(|_| {
            JavaSerdeError::EncodingError(format!(
                "TransportMessage payload length {} exceeds i32::MAX",
                tm.payload().len()
            ))
        })?;

        self.buf.put_u8(TC_OBJECT);
        self.write_class_desc(
            CLASS_TRANSPORT_MESSAGE,
            SUID_TRANSPORT_MESSAGE,
            SC_SERIALIZABLE,
            &[
                FieldSpec::Primitive {
                    type_code: b'I',
                    name: "messageTypeValue",
                },
                FieldSpec::Object {
                    type_code: b'[',
                    name: "payload",
                    class_desc: DESC_BYTE_ARRAY,
                },
                FieldSpec::Object {
                    type_code: b'L',
                    name: "serdeVersion",
                    class_desc: DESC_SERDE_VERSION,
                },
            ],
            Self::write_null_super,
        )?;
        let _obj_handle = self.alloc_handle()?;

        // Field 0: int messageTypeValue
        self.buf.put_i32(tm.message_type_value());

        // Field 1: byte[] payload
        self.buf.put_u8(TC_ARRAY);
        self.write_class_desc(
            CLASS_BYTE_ARRAY,
            SUID_BYTE_ARRAY,
            SC_SERIALIZABLE,
            &[],
            Self::write_null_super,
        )?;
        let _arr_handle = self.alloc_handle()?;
        self.buf.put_i32(payload_len);
        self.buf.put_slice(tm.payload());

        // Field 2: SerdeVersion enum
        self.write_serde_version_enum(tm.serde_version())?;
        Ok(())
    }

    fn write_serde_version_enum(&mut self, version: SerdeVersion) -> Result<(), JavaSerdeError> {
        self.buf.put_u8(TC_ENUM);
        self.write_class_desc(
            CLASS_SERDE_VERSION,
            0,
            SC_SERIALIZABLE | SC_ENUM,
            &[],
            |w| {
                w.write_class_desc(
                    CLASS_JAVA_ENUM,
                    0,
                    SC_SERIALIZABLE | SC_ENUM,
                    &[],
                    Self::write_null_super,
                )?;
                Ok(())
            },
        )?;
        let _enum_handle = self.alloc_handle()?;
        let name = match version {
            SerdeVersion::V1 => "V1",
            SerdeVersion::V2 => "V2",
        };
        self.write_string(name)?;
        Ok(())
    }

    fn write_rpc_failure(&mut self, err: &JavaThrowable) -> Result<(), JavaSerdeError> {
        self.buf.put_u8(TC_OBJECT);
        self.write_class_desc(
            CLASS_RPC_FAILURE,
            SUID_RPC_FAILURE,
            SC_SERIALIZABLE,
            &[FieldSpec::Object {
                type_code: b'L',
                name: "e",
                class_desc: DESC_THROWABLE,
            }],
            Self::write_null_super,
        )?;
        let _obj_handle = self.alloc_handle()?;
        self.write_throwable(err)?;
        Ok(())
    }

    fn write_throwable_class_desc(&mut self) -> Result<(), JavaSerdeError> {
        self.write_class_desc(
            CLASS_THROWABLE,
            SUID_THROWABLE,
            SC_SERIALIZABLE | SC_WRITE_METHOD,
            &[
                FieldSpec::Object {
                    type_code: b'L',
                    name: "cause",
                    class_desc: DESC_THROWABLE,
                },
                FieldSpec::Object {
                    type_code: b'L',
                    name: "detailMessage",
                    class_desc: DESC_STRING,
                },
                FieldSpec::Object {
                    type_code: b'[',
                    name: "stackTrace",
                    class_desc: DESC_STACK_TRACE_ARRAY,
                },
                FieldSpec::Object {
                    type_code: b'L',
                    name: "suppressedExceptions",
                    class_desc: DESC_LIST,
                },
            ],
            Self::write_null_super,
        )?;
        Ok(())
    }

    fn write_exception_class_desc(&mut self) -> Result<(), JavaSerdeError> {
        self.write_class_desc(CLASS_EXCEPTION, SUID_EXCEPTION, SC_SERIALIZABLE, &[], |w| {
            w.write_throwable_class_desc()
        })?;
        Ok(())
    }

    fn write_io_exception_class_desc(&mut self) -> Result<(), JavaSerdeError> {
        self.write_class_desc(
            CLASS_IO_EXCEPTION,
            SUID_IO_EXCEPTION,
            SC_SERIALIZABLE,
            &[],
            |w| w.write_exception_class_desc(),
        )?;
        Ok(())
    }

    fn write_runtime_exception_class_desc(&mut self) -> Result<(), JavaSerdeError> {
        self.write_class_desc(
            CLASS_RUNTIME_EXCEPTION,
            SUID_RUNTIME_EXCEPTION,
            SC_SERIALIZABLE,
            &[],
            |w| w.write_exception_class_desc(),
        )?;
        Ok(())
    }

    fn write_illegal_state_exception_class_desc(&mut self) -> Result<(), JavaSerdeError> {
        self.write_class_desc(
            CLASS_ILLEGAL_STATE_EXCEPTION,
            SUID_ILLEGAL_STATE_EXCEPTION,
            SC_SERIALIZABLE,
            &[],
            |w| w.write_runtime_exception_class_desc(),
        )?;
        Ok(())
    }

    fn write_timeout_exception_class_desc(&mut self) -> Result<(), JavaSerdeError> {
        self.write_class_desc(
            CLASS_TIMEOUT_EXCEPTION,
            SUID_TIMEOUT_EXCEPTION,
            SC_SERIALIZABLE,
            &[],
            |w| w.write_exception_class_desc(),
        )?;
        Ok(())
    }

    fn write_throwable(&mut self, err: &JavaThrowable) -> Result<(), JavaSerdeError> {
        self.buf.put_u8(TC_OBJECT);
        match err {
            JavaThrowable::MasterNotLeader { .. } => {
                self.write_class_desc(
                    CLASS_MASTER_NOT_LEADER,
                    SUID_MASTER_NOT_LEADER,
                    SC_SERIALIZABLE,
                    &[
                        FieldSpec::Object {
                            type_code: b'L',
                            name: "internalLeaderPeer",
                            class_desc: DESC_STRING,
                        },
                        FieldSpec::Object {
                            type_code: b'L',
                            name: "leaderPeer",
                            class_desc: DESC_STRING,
                        },
                    ],
                    |w| w.write_io_exception_class_desc(),
                )?;
            }
            // Non-JDK Scala/Celeborn exceptions without an explicit `@SerialVersionUID` have
            // compiler-computed non-zero default SUIDs that vary across Scala/JDK builds. Map
            // them onto their closest standard JDK Throwable superclass with a verified stable
            // SUID so JVM ObjectInputStream never fails with InvalidClassException.
            JavaThrowable::RpcEndpointNotFound { .. } => {
                self.write_exception_class_desc()?;
            }
            JavaThrowable::Generic { class_name, .. } => match class_name.as_str() {
                CLASS_THROWABLE => {
                    self.write_throwable_class_desc()?;
                }
                CLASS_EXCEPTION
                | CLASS_RPC_ENDPOINT_NOT_FOUND
                | CLASS_CELEBORN_EXCEPTION
                | CLASS_OUTBOX_STOPPED => {
                    self.write_exception_class_desc()?;
                }
                CLASS_IO_EXCEPTION
                | CLASS_CELEBORN_IO_EXCEPTION
                | CLASS_ALREADY_CLOSED_EXCEPTION
                | CLASS_FILE_CORRUPTED_EXCEPTION
                | CLASS_PARTITION_UNRETRYABLE_EXCEPTION
                | CLASS_CHUNK_FETCH_FAILURE_EXCEPTION => {
                    self.write_io_exception_class_desc()?;
                }
                CLASS_RUNTIME_EXCEPTION
                | CLASS_CELEBORN_RUNTIME_EXCEPTION
                | CLASS_SASL_TIMEOUT_EXCEPTION => {
                    self.write_runtime_exception_class_desc()?;
                }
                CLASS_ERROR => {
                    self.write_class_desc(CLASS_ERROR, SUID_ERROR, SC_SERIALIZABLE, &[], |w| {
                        w.write_throwable_class_desc()
                    })?;
                }
                CLASS_ILLEGAL_ARGUMENT_EXCEPTION => {
                    self.write_class_desc(
                        CLASS_ILLEGAL_ARGUMENT_EXCEPTION,
                        SUID_ILLEGAL_ARGUMENT_EXCEPTION,
                        SC_SERIALIZABLE,
                        &[],
                        |w| w.write_runtime_exception_class_desc(),
                    )?;
                }
                CLASS_ILLEGAL_STATE_EXCEPTION | CLASS_RPC_ENV_STOPPED => {
                    self.write_illegal_state_exception_class_desc()?;
                }
                CLASS_UNSUPPORTED_OPERATION_EXCEPTION => {
                    self.write_class_desc(
                        CLASS_UNSUPPORTED_OPERATION_EXCEPTION,
                        SUID_UNSUPPORTED_OPERATION_EXCEPTION,
                        SC_SERIALIZABLE,
                        &[],
                        |w| w.write_runtime_exception_class_desc(),
                    )?;
                }
                CLASS_NULL_POINTER_EXCEPTION => {
                    self.write_class_desc(
                        CLASS_NULL_POINTER_EXCEPTION,
                        SUID_NULL_POINTER_EXCEPTION,
                        SC_SERIALIZABLE,
                        &[],
                        |w| w.write_runtime_exception_class_desc(),
                    )?;
                }
                CLASS_TIMEOUT_EXCEPTION | CLASS_RPC_TIMEOUT_EXCEPTION => {
                    self.write_timeout_exception_class_desc()?;
                }
                other => {
                    return Err(JavaSerdeError::UnsupportedClass {
                        class_name: other.to_string(),
                    });
                }
            },
        }

        let self_handle = self.alloc_handle()?;

        // Classdata for java.lang.Throwable (superclass first):
        // 1. cause (self-reference when None, matching JDK Throwable.cause = this)
        match err.cause() {
            Some(c) => self.write_throwable(c)?,
            None => self.write_reference(self_handle),
        }
        // 2. detailMessage
        let fallback_not_found_msg;
        let detail_message = match err {
            JavaThrowable::RpcEndpointNotFound {
                message: None, uri, ..
            } => {
                fallback_not_found_msg = format!("Cannot find endpoint: {uri}");
                Some(fallback_not_found_msg.as_str())
            }
            _ => err.message(),
        };
        self.write_opt_string(detail_message)?;
        // 3. stackTrace
        self.write_stack_trace_array(err.stack_trace())?;
        // 4. suppressedExceptions -> Collections$EmptyList
        self.write_empty_list()?;
        // Throwable has SC_WRITE_METHOD -> terminate its objectAnnotation with TC_ENDBLOCKDATA
        self.buf.put_u8(TC_ENDBLOCKDATA);

        // Subclass-specific fields (if any):
        if let JavaThrowable::MasterNotLeader {
            leader_peer,
            internal_leader_peer,
            ..
        } = err
        {
            self.write_string(internal_leader_peer)?;
            self.write_string(leader_peer)?;
        }

        Ok(())
    }

    fn write_stack_trace_array(
        &mut self,
        elements: &[JavaStackTraceElement],
    ) -> Result<(), JavaSerdeError> {
        let len = i32::try_from(elements.len()).map_err(|_| {
            JavaSerdeError::EncodingError("stackTrace length exceeds i32::MAX".to_string())
        })?;
        self.buf.put_u8(TC_ARRAY);
        self.write_class_desc(
            CLASS_STACK_TRACE_ARRAY,
            SUID_STACK_TRACE_ARRAY,
            SC_SERIALIZABLE,
            &[],
            Self::write_null_super,
        )?;
        let _arr_handle = self.alloc_handle()?;
        self.buf.put_i32(len);
        for elem in elements {
            self.write_stack_trace_element(elem)?;
        }
        Ok(())
    }

    fn write_stack_trace_element(
        &mut self,
        elem: &JavaStackTraceElement,
    ) -> Result<(), JavaSerdeError> {
        self.buf.put_u8(TC_OBJECT);
        // Emit standard JDK-compatible StackTraceElement fields (readable on JDK 8, 11, 17, 21).
        self.write_class_desc(
            CLASS_STACK_TRACE_ELEMENT,
            SUID_STACK_TRACE_ELEMENT,
            SC_SERIALIZABLE,
            &[
                FieldSpec::Primitive {
                    type_code: b'I',
                    name: "lineNumber",
                },
                FieldSpec::Object {
                    type_code: b'L',
                    name: "declaringClass",
                    class_desc: DESC_STRING,
                },
                FieldSpec::Object {
                    type_code: b'L',
                    name: "fileName",
                    class_desc: DESC_STRING,
                },
                FieldSpec::Object {
                    type_code: b'L',
                    name: "methodName",
                    class_desc: DESC_STRING,
                },
            ],
            Self::write_null_super,
        )?;
        let _handle = self.alloc_handle()?;
        self.buf.put_i32(elem.line_number);
        self.write_string(&elem.declaring_class)?;
        self.write_opt_string(elem.file_name.as_deref())?;
        self.write_string(&elem.method_name)?;
        Ok(())
    }

    fn write_empty_list(&mut self) -> Result<(), JavaSerdeError> {
        self.buf.put_u8(TC_OBJECT);
        self.write_class_desc(
            CLASS_EMPTY_LIST,
            SUID_EMPTY_LIST,
            SC_SERIALIZABLE,
            &[],
            Self::write_null_super,
        )?;
        let _handle = self.alloc_handle()?;
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Strict allow-list policy for Java ObjectInputStream decoding
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClassKind {
    TransportMessage,
    CheckExistence,
    JavaBoolean,
    RpcFailure,
    SerdeVersionEnum,
    JavaEnum,
    ByteArray,
    StackTraceArray,
    StackTraceElement,
    Throwable,
    MasterNotLeader,
    RpcEndpointNotFound,
    OtherThrowable,
    SuppressedListHelper,
}

#[derive(Debug, Clone, Copy)]
struct AllowedClassPolicy {
    kind: ClassKind,
    expected_suid: Option<i64>,
    allow_write_method: bool,
    is_enum: bool,
    is_array: bool,
}

fn lookup_allowed_class(class_name: &str) -> Option<AllowedClassPolicy> {
    let policy = match class_name {
        CLASS_TRANSPORT_MESSAGE => AllowedClassPolicy {
            kind: ClassKind::TransportMessage,
            expected_suid: Some(SUID_TRANSPORT_MESSAGE),
            allow_write_method: false,
            is_enum: false,
            is_array: false,
        },
        CLASS_CHECK_EXISTENCE => AllowedClassPolicy {
            kind: ClassKind::CheckExistence,
            expected_suid: Some(SUID_CHECK_EXISTENCE),
            allow_write_method: false,
            is_enum: false,
            is_array: false,
        },
        CLASS_JAVA_BOOLEAN => AllowedClassPolicy {
            kind: ClassKind::JavaBoolean,
            expected_suid: Some(SUID_JAVA_BOOLEAN),
            allow_write_method: false,
            is_enum: false,
            is_array: false,
        },
        CLASS_RPC_FAILURE => AllowedClassPolicy {
            kind: ClassKind::RpcFailure,
            expected_suid: Some(SUID_RPC_FAILURE),
            allow_write_method: false,
            is_enum: false,
            is_array: false,
        },
        CLASS_SERDE_VERSION => AllowedClassPolicy {
            kind: ClassKind::SerdeVersionEnum,
            expected_suid: Some(0),
            allow_write_method: false,
            is_enum: true,
            is_array: false,
        },
        CLASS_JAVA_ENUM => AllowedClassPolicy {
            kind: ClassKind::JavaEnum,
            expected_suid: Some(0),
            allow_write_method: false,
            is_enum: true,
            is_array: false,
        },
        CLASS_BYTE_ARRAY => AllowedClassPolicy {
            kind: ClassKind::ByteArray,
            expected_suid: None, // JDK ignores SUID on arrays
            allow_write_method: false,
            is_enum: false,
            is_array: true,
        },
        CLASS_STACK_TRACE_ARRAY => AllowedClassPolicy {
            kind: ClassKind::StackTraceArray,
            expected_suid: None, // JDK ignores SUID on arrays
            allow_write_method: false,
            is_enum: false,
            is_array: true,
        },
        CLASS_STACK_TRACE_ELEMENT => AllowedClassPolicy {
            kind: ClassKind::StackTraceElement,
            expected_suid: Some(SUID_STACK_TRACE_ELEMENT),
            allow_write_method: false,
            is_enum: false,
            is_array: false,
        },
        CLASS_THROWABLE => AllowedClassPolicy {
            kind: ClassKind::Throwable,
            expected_suid: Some(SUID_THROWABLE),
            allow_write_method: true,
            is_enum: false,
            is_array: false,
        },
        CLASS_MASTER_NOT_LEADER => AllowedClassPolicy {
            kind: ClassKind::MasterNotLeader,
            expected_suid: Some(SUID_MASTER_NOT_LEADER),
            allow_write_method: false,
            is_enum: false,
            is_array: false,
        },
        CLASS_RPC_ENDPOINT_NOT_FOUND => AllowedClassPolicy {
            kind: ClassKind::RpcEndpointNotFound,
            expected_suid: None, // Scala class without explicit @SerialVersionUID
            allow_write_method: false,
            is_enum: false,
            is_array: false,
        },
        CLASS_EXCEPTION => AllowedClassPolicy {
            kind: ClassKind::OtherThrowable,
            expected_suid: Some(SUID_EXCEPTION),
            allow_write_method: false,
            is_enum: false,
            is_array: false,
        },
        CLASS_RUNTIME_EXCEPTION => AllowedClassPolicy {
            kind: ClassKind::OtherThrowable,
            expected_suid: Some(SUID_RUNTIME_EXCEPTION),
            allow_write_method: false,
            is_enum: false,
            is_array: false,
        },
        CLASS_IO_EXCEPTION => AllowedClassPolicy {
            kind: ClassKind::OtherThrowable,
            expected_suid: Some(SUID_IO_EXCEPTION),
            allow_write_method: false,
            is_enum: false,
            is_array: false,
        },
        CLASS_ERROR => AllowedClassPolicy {
            kind: ClassKind::OtherThrowable,
            expected_suid: Some(SUID_ERROR),
            allow_write_method: false,
            is_enum: false,
            is_array: false,
        },
        CLASS_ILLEGAL_ARGUMENT_EXCEPTION => AllowedClassPolicy {
            kind: ClassKind::OtherThrowable,
            expected_suid: Some(SUID_ILLEGAL_ARGUMENT_EXCEPTION),
            allow_write_method: false,
            is_enum: false,
            is_array: false,
        },
        CLASS_ILLEGAL_STATE_EXCEPTION => AllowedClassPolicy {
            kind: ClassKind::OtherThrowable,
            expected_suid: Some(SUID_ILLEGAL_STATE_EXCEPTION),
            allow_write_method: false,
            is_enum: false,
            is_array: false,
        },
        CLASS_UNSUPPORTED_OPERATION_EXCEPTION => AllowedClassPolicy {
            kind: ClassKind::OtherThrowable,
            expected_suid: Some(SUID_UNSUPPORTED_OPERATION_EXCEPTION),
            allow_write_method: false,
            is_enum: false,
            is_array: false,
        },
        CLASS_NULL_POINTER_EXCEPTION => AllowedClassPolicy {
            kind: ClassKind::OtherThrowable,
            expected_suid: Some(SUID_NULL_POINTER_EXCEPTION),
            allow_write_method: false,
            is_enum: false,
            is_array: false,
        },
        CLASS_TIMEOUT_EXCEPTION => AllowedClassPolicy {
            kind: ClassKind::OtherThrowable,
            expected_suid: Some(SUID_TIMEOUT_EXCEPTION),
            allow_write_method: false,
            is_enum: false,
            is_array: false,
        },
        CLASS_CELEBORN_EXCEPTION
        | CLASS_CELEBORN_IO_EXCEPTION
        | CLASS_CELEBORN_RUNTIME_EXCEPTION
        | CLASS_RPC_ENV_STOPPED
        | CLASS_OUTBOX_STOPPED
        | CLASS_RPC_TIMEOUT_EXCEPTION
        | CLASS_ALREADY_CLOSED_EXCEPTION
        | CLASS_FILE_CORRUPTED_EXCEPTION
        | CLASS_PARTITION_UNRETRYABLE_EXCEPTION
        | CLASS_CHUNK_FETCH_FAILURE_EXCEPTION
        | CLASS_SASL_TIMEOUT_EXCEPTION => AllowedClassPolicy {
            kind: ClassKind::OtherThrowable,
            expected_suid: None, // Scala exceptions without explicit @SerialVersionUID
            allow_write_method: false,
            is_enum: false,
            is_array: false,
        },
        CLASS_EMPTY_LIST => AllowedClassPolicy {
            kind: ClassKind::SuppressedListHelper,
            expected_suid: Some(SUID_EMPTY_LIST),
            allow_write_method: false,
            is_enum: false,
            is_array: false,
        },
        CLASS_UNMODIFIABLE_RANDOM_ACCESS_LIST => AllowedClassPolicy {
            kind: ClassKind::SuppressedListHelper,
            expected_suid: Some(SUID_UNMODIFIABLE_RANDOM_ACCESS_LIST),
            allow_write_method: false,
            is_enum: false,
            is_array: false,
        },
        CLASS_UNMODIFIABLE_LIST => AllowedClassPolicy {
            kind: ClassKind::SuppressedListHelper,
            expected_suid: Some(SUID_UNMODIFIABLE_LIST),
            allow_write_method: false,
            is_enum: false,
            is_array: false,
        },
        CLASS_UNMODIFIABLE_COLLECTION => AllowedClassPolicy {
            kind: ClassKind::SuppressedListHelper,
            expected_suid: Some(SUID_UNMODIFIABLE_COLLECTION),
            allow_write_method: false,
            is_enum: false,
            is_array: false,
        },
        CLASS_ARRAY_LIST => AllowedClassPolicy {
            kind: ClassKind::SuppressedListHelper,
            expected_suid: Some(SUID_ARRAY_LIST),
            allow_write_method: true,
            is_enum: false,
            is_array: false,
        },
        CLASS_LINKED_LIST => AllowedClassPolicy {
            kind: ClassKind::SuppressedListHelper,
            expected_suid: Some(SUID_LINKED_LIST),
            allow_write_method: true,
            is_enum: false,
            is_array: false,
        },
        CLASS_COLL_SER => AllowedClassPolicy {
            kind: ClassKind::SuppressedListHelper,
            expected_suid: Some(SUID_COLL_SER),
            allow_write_method: true,
            is_enum: false,
            is_array: false,
        },
        CLASS_IMMUTABLE_LIST_N | CLASS_IMMUTABLE_ABSTRACT_LIST => AllowedClassPolicy {
            kind: ClassKind::SuppressedListHelper,
            expected_suid: None,
            allow_write_method: true,
            is_enum: false,
            is_array: false,
        },
        _ => return None,
    };
    Some(policy)
}

// ---------------------------------------------------------------------------
// Java ObjectInputStream reader
// ---------------------------------------------------------------------------

/// Minimum decoded-byte budget floor allowing legitimate JVM back-reference string/frame
/// sharing (e.g., repeated class/file names in `StackTraceElement[]`) while capping tiny
/// amplification frames well below OOM thresholds.
const MIN_DECODED_BYTES_BUDGET: usize = 1024 * 1024; // 1 MiB

/// Upper cap on cumulative owned decoded heap bytes for non-zero-copy deserialized objects
/// (e.g., strings, `StackTraceElement[]`, nested `Throwable`s). Primitive `byte[]` payloads
/// inside `TransportMessage` are zero-copy `Bytes` slices bounded by `maxStreamBytes`.
const MAX_DECODED_BYTES_CAP: usize = 32 * 1024 * 1024; // 32 MiB

/// Maximum decoded owned-byte expansion factor relative to wire stream size (above the floor).
const DECODED_EXPANSION_FACTOR: usize = 4;

#[derive(Debug, Clone)]
struct FieldDesc {
    type_code: u8,
    name: String,
}

#[derive(Debug, Clone)]
struct ClassDesc {
    name: String,
    kind: ClassKind,
    flags: u8,
    fields: Vec<FieldDesc>,
    super_desc: Option<Arc<ClassDesc>>,
}

impl ClassDesc {
    fn hierarchy_super_first(&self) -> Vec<&ClassDesc> {
        let mut chain = Vec::new();
        let mut current = Some(self);
        while let Some(desc) = current {
            chain.push(desc);
            current = desc.super_desc.as_deref();
        }
        chain.reverse();
        chain
    }

    fn inherits_throwable(&self) -> bool {
        let mut current = Some(self);
        while let Some(desc) = current {
            if desc.name == CLASS_THROWABLE {
                return true;
            }
            current = desc.super_desc.as_deref();
        }
        false
    }
}

#[derive(Debug, Clone)]
struct DecodedStackTraceElement {
    declaring_class: Arc<String>,
    method_name: Arc<String>,
    file_name: Option<Arc<String>>,
    line_number: i32,
    class_loader_name: Option<Arc<String>>,
    module_name: Option<Arc<String>>,
    module_version: Option<Arc<String>>,
}

impl DecodedStackTraceElement {
    fn expanded_bytes(&self) -> usize {
        std::mem::size_of::<JavaStackTraceElement>()
            .saturating_add(self.declaring_class.len())
            .saturating_add(self.method_name.len())
            .saturating_add(self.file_name.as_deref().map_or(0, String::len))
            .saturating_add(self.class_loader_name.as_deref().map_or(0, String::len))
            .saturating_add(self.module_name.as_deref().map_or(0, String::len))
            .saturating_add(self.module_version.as_deref().map_or(0, String::len))
    }

    fn into_java(self) -> JavaStackTraceElement {
        JavaStackTraceElement {
            declaring_class: unwrap_or_clone_string(self.declaring_class),
            method_name: unwrap_or_clone_string(self.method_name),
            file_name: self.file_name.map(unwrap_or_clone_string),
            line_number: self.line_number,
            class_loader_name: self.class_loader_name.map(unwrap_or_clone_string),
            module_name: self.module_name.map(unwrap_or_clone_string),
            module_version: self.module_version.map(unwrap_or_clone_string),
        }
    }
}

#[derive(Debug, Clone)]
enum DecodedThrowable {
    MasterNotLeader {
        message: Option<Arc<String>>,
        leader_peer: Arc<String>,
        internal_leader_peer: Arc<String>,
        cause: Option<Arc<DecodedThrowable>>,
        stack_trace: Arc<Vec<Arc<DecodedStackTraceElement>>>,
    },
    RpcEndpointNotFound {
        message: Option<Arc<String>>,
        uri: Arc<String>,
        cause: Option<Arc<DecodedThrowable>>,
        stack_trace: Arc<Vec<Arc<DecodedStackTraceElement>>>,
    },
    Generic {
        class_name: Arc<String>,
        message: Option<Arc<String>>,
        cause: Option<Arc<DecodedThrowable>>,
        stack_trace: Arc<Vec<Arc<DecodedStackTraceElement>>>,
    },
}

fn unwrap_or_clone_string(s: Arc<String>) -> String {
    Arc::try_unwrap(s).unwrap_or_else(|arc| (*arc).clone())
}

fn convert_stack_trace(
    frames: Arc<Vec<Arc<DecodedStackTraceElement>>>,
) -> Vec<JavaStackTraceElement> {
    match Arc::try_unwrap(frames) {
        Ok(vec) => vec
            .into_iter()
            .map(|el| match Arc::try_unwrap(el) {
                Ok(owned) => owned.into_java(),
                Err(shared) => (*shared).clone().into_java(),
            })
            .collect(),
        Err(shared_vec) => shared_vec
            .iter()
            .map(|el| (**el).clone().into_java())
            .collect(),
    }
}

fn convert_throwable(t: Arc<DecodedThrowable>) -> JavaThrowable {
    let owned = match Arc::try_unwrap(t) {
        Ok(val) => val,
        Err(shared) => (*shared).clone(),
    };
    match owned {
        DecodedThrowable::MasterNotLeader {
            message,
            leader_peer,
            internal_leader_peer,
            cause,
            stack_trace,
        } => JavaThrowable::MasterNotLeader {
            message: message.map(unwrap_or_clone_string),
            leader_peer: unwrap_or_clone_string(leader_peer),
            internal_leader_peer: unwrap_or_clone_string(internal_leader_peer),
            cause: cause.map(|c| Box::new(convert_throwable(c))),
            stack_trace: convert_stack_trace(stack_trace),
        },
        DecodedThrowable::RpcEndpointNotFound {
            message,
            uri,
            cause,
            stack_trace,
        } => JavaThrowable::RpcEndpointNotFound {
            message: message.map(unwrap_or_clone_string),
            uri: unwrap_or_clone_string(uri),
            cause: cause.map(|c| Box::new(convert_throwable(c))),
            stack_trace: convert_stack_trace(stack_trace),
        },
        DecodedThrowable::Generic {
            class_name,
            message,
            cause,
            stack_trace,
        } => JavaThrowable::Generic {
            class_name: unwrap_or_clone_string(class_name),
            message: message.map(unwrap_or_clone_string),
            cause: cause.map(|c| Box::new(convert_throwable(c))),
            stack_trace: convert_stack_trace(stack_trace),
        },
    }
}

#[derive(Debug, Clone)]
struct DecodedEntry {
    value: DecodedValue,
    expanded_bytes: usize,
    expanded_elements: usize,
}

impl DecodedEntry {
    fn simple(value: DecodedValue) -> Self {
        Self {
            value,
            expanded_bytes: 0,
            expanded_elements: 1,
        }
    }
}

#[derive(Debug, Clone)]
enum DecodedValue {
    Null,
    Bool(bool),
    Int(i32),
    IgnoredPrimitive,
    String(Arc<String>),
    ByteArray(Bytes),
    ObjectArray(Arc<Vec<DecodedEntry>>),
    Enum {
        class_name: Arc<String>,
        constant_name: Arc<String>,
    },
    Object(Arc<DecodedObject>),
    SelfReference(u32),
}

#[derive(Debug, Clone)]
enum DecodedObject {
    TransportMessage(TransportMessage),
    CheckExistence(CheckExistence),
    Boolean(bool),
    RpcFailure(Arc<DecodedThrowable>),
    Throwable(Arc<DecodedThrowable>),
    StackTraceElement(Arc<DecodedStackTraceElement>),
    SuppressedListHelper,
}

#[derive(Debug, Clone)]
enum HandleEntry {
    ClassDesc(Arc<ClassDesc>),
    Value(DecodedEntry),
    InProgressObject,
}

struct JavaStreamReader {
    input: Bytes,
    pos: usize,
    limits: DeserializationLimits,
    handles: Vec<HandleEntry>,
    total_references: usize,
    decoded_bytes: usize,
    max_decoded_bytes: usize,
    decoded_elements: usize,
    max_decoded_elements: usize,
    depth: usize,
}

impl JavaStreamReader {
    fn new(input: Bytes, limits: DeserializationLimits) -> Self {
        let max_decoded_bytes = limits
            .max_stream_bytes
            .saturating_mul(DECODED_EXPANSION_FACTOR)
            .min(
                input
                    .len()
                    .saturating_mul(DECODED_EXPANSION_FACTOR)
                    .max(MIN_DECODED_BYTES_BUDGET),
            )
            .min(MAX_DECODED_BYTES_CAP);
        let max_decoded_elements = limits.max_references.max(limits.max_array_length);
        Self {
            input,
            pos: 0,
            limits,
            handles: Vec::new(),
            total_references: 0,
            decoded_bytes: 0,
            max_decoded_bytes,
            decoded_elements: 0,
            max_decoded_elements,
            depth: 0,
        }
    }

    fn charge_decoded_bytes(&mut self, bytes: usize) -> Result<(), JavaSerdeError> {
        let next = self.decoded_bytes.saturating_add(bytes);
        if next > self.max_decoded_bytes {
            return Err(JavaSerdeError::LimitExceeded {
                limit: "maxDecodedBytes",
                actual: next,
                max: self.max_decoded_bytes,
            });
        }
        self.decoded_bytes = next;
        Ok(())
    }

    fn charge_decoded_elements(&mut self, count: usize) -> Result<(), JavaSerdeError> {
        let next = self.decoded_elements.saturating_add(count);
        if next > self.max_decoded_elements {
            return Err(JavaSerdeError::LimitExceeded {
                limit: "maxDecodedElements",
                actual: next,
                max: self.max_decoded_elements,
            });
        }
        self.decoded_elements = next;
        Ok(())
    }

    #[inline]
    fn remaining(&self) -> usize {
        self.input.len().saturating_sub(self.pos)
    }

    fn read_u8(&mut self) -> Result<u8, JavaSerdeError> {
        if self.pos >= self.input.len() {
            return Err(JavaSerdeError::UnexpectedEof);
        }
        let b = self.input[self.pos];
        self.pos += 1;
        Ok(b)
    }

    fn peek_u8(&self) -> Result<u8, JavaSerdeError> {
        self.input
            .get(self.pos)
            .copied()
            .ok_or(JavaSerdeError::UnexpectedEof)
    }

    fn read_u16(&mut self) -> Result<u16, JavaSerdeError> {
        let slice = self.read_exact_slice(2)?;
        Ok(u16::from_be_bytes([slice[0], slice[1]]))
    }

    fn read_u32(&mut self) -> Result<u32, JavaSerdeError> {
        let slice = self.read_exact_slice(4)?;
        Ok(u32::from_be_bytes([slice[0], slice[1], slice[2], slice[3]]))
    }

    fn read_i32(&mut self) -> Result<i32, JavaSerdeError> {
        let slice = self.read_exact_slice(4)?;
        Ok(i32::from_be_bytes([slice[0], slice[1], slice[2], slice[3]]))
    }

    fn read_u64(&mut self) -> Result<u64, JavaSerdeError> {
        let slice = self.read_exact_slice(8)?;
        Ok(u64::from_be_bytes([
            slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6], slice[7],
        ]))
    }

    fn read_i64(&mut self) -> Result<i64, JavaSerdeError> {
        let slice = self.read_exact_slice(8)?;
        Ok(i64::from_be_bytes([
            slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6], slice[7],
        ]))
    }

    fn read_exact_slice(&mut self, len: usize) -> Result<&[u8], JavaSerdeError> {
        if self.remaining() < len {
            return Err(JavaSerdeError::UnexpectedEof);
        }
        let start = self.pos;
        self.pos += len;
        Ok(&self.input[start..start + len])
    }

    fn read_exact_bytes(&mut self, len: usize) -> Result<Bytes, JavaSerdeError> {
        if self.remaining() < len {
            return Err(JavaSerdeError::UnexpectedEof);
        }
        let start = self.pos;
        self.pos += len;
        Ok(self.input.slice(start..start + len))
    }

    fn read_short_utf(&mut self) -> Result<String, JavaSerdeError> {
        let len = usize::from(self.read_u16()?);
        let slice = self.read_exact_slice(len)?;
        decode_modified_utf8(slice)
    }

    fn read_long_utf(&mut self) -> Result<String, JavaSerdeError> {
        let len_u64 = self.read_u64()?;
        let len = usize::try_from(len_u64).map_err(|_| JavaSerdeError::LimitExceeded {
            limit: "maxStreamBytes",
            actual: usize::MAX,
            max: self.limits.max_stream_bytes,
        })?;
        if len > self.limits.max_stream_bytes {
            return Err(JavaSerdeError::LimitExceeded {
                limit: "maxStreamBytes",
                actual: len,
                max: self.limits.max_stream_bytes,
            });
        }
        if len > self.max_decoded_bytes {
            return Err(JavaSerdeError::LimitExceeded {
                limit: "maxDecodedBytes",
                actual: len,
                max: self.max_decoded_bytes,
            });
        }
        let slice = self.read_exact_slice(len)?;
        decode_modified_utf8(slice)
    }

    fn bump_references(&mut self) -> Result<(), JavaSerdeError> {
        self.total_references += 1;
        if self.total_references > self.limits.max_references {
            return Err(JavaSerdeError::LimitExceeded {
                limit: "maxReferences",
                actual: self.total_references,
                max: self.limits.max_references,
            });
        }
        Ok(())
    }

    fn push_handle(&mut self, entry: HandleEntry) -> Result<u32, JavaSerdeError> {
        self.bump_references()?;
        let idx = self.handles.len();
        let handle = BASE_WIRE_HANDLE
            .checked_add(
                u32::try_from(idx).map_err(|_| JavaSerdeError::LimitExceeded {
                    limit: "maxReferences",
                    actual: idx,
                    max: self.limits.max_references,
                })?,
            )
            .ok_or(JavaSerdeError::LimitExceeded {
                limit: "maxReferences",
                actual: idx,
                max: self.limits.max_references,
            })?;
        self.handles.push(entry);
        Ok(handle)
    }

    fn set_handle(&mut self, handle: u32, entry: HandleEntry) -> Result<(), JavaSerdeError> {
        let idx = handle
            .checked_sub(BASE_WIRE_HANDLE)
            .map(|v| v as usize)
            .ok_or(JavaSerdeError::InvalidReference(handle))?;
        let slot = self
            .handles
            .get_mut(idx)
            .ok_or(JavaSerdeError::InvalidReference(handle))?;
        *slot = entry;
        Ok(())
    }

    fn get_handle(&self, handle: u32) -> Result<&HandleEntry, JavaSerdeError> {
        let idx = handle
            .checked_sub(BASE_WIRE_HANDLE)
            .map(|v| v as usize)
            .ok_or(JavaSerdeError::InvalidReference(handle))?;
        self.handles
            .get(idx)
            .ok_or(JavaSerdeError::InvalidReference(handle))
    }

    fn enter_depth(&mut self) -> Result<(), JavaSerdeError> {
        self.depth += 1;
        if self.depth > self.limits.max_depth {
            return Err(JavaSerdeError::LimitExceeded {
                limit: "maxDepth",
                actual: self.depth,
                max: self.limits.max_depth,
            });
        }
        Ok(())
    }

    fn exit_depth(&mut self) {
        self.depth = self.depth.saturating_sub(1);
    }

    fn read_top_level(&mut self) -> Result<RpcWireMessage, JavaSerdeError> {
        if self.remaining() < 4 {
            let magic = if self.remaining() >= 2 {
                u16::from_be_bytes([self.input[0], self.input[1]])
            } else {
                0
            };
            return Err(JavaSerdeError::InvalidStreamHeader { magic, version: 0 });
        }
        let magic = self.read_u16()?;
        let version = self.read_u16()?;
        if magic != STREAM_MAGIC || version != STREAM_VERSION {
            return Err(JavaSerdeError::InvalidStreamHeader { magic, version });
        }

        let entry = self.read_object_value()?;
        // Release handle table references before converting Arc-backed internal values into
        // owned public structs so uniquely owned values can move without cloning.
        self.handles.clear();

        match entry.value {
            DecodedValue::Object(obj) => {
                match Arc::try_unwrap(obj).unwrap_or_else(|shared| (*shared).clone()) {
                    DecodedObject::TransportMessage(tm) => Ok(RpcWireMessage::TransportMessage(tm)),
                    DecodedObject::CheckExistence(ce) => Ok(RpcWireMessage::CheckExistence(ce)),
                    DecodedObject::Boolean(b) => Ok(RpcWireMessage::Boolean(b)),
                    DecodedObject::RpcFailure(err) => {
                        Ok(RpcWireMessage::RpcFailure(convert_throwable(err)))
                    }
                    DecodedObject::Throwable(err) => {
                        Ok(RpcWireMessage::Throwable(convert_throwable(err)))
                    }
                    DecodedObject::StackTraceElement(_) => {
                        Err(JavaSerdeError::UnsupportedTopLevelObject {
                            description: CLASS_STACK_TRACE_ELEMENT.to_string(),
                        })
                    }
                    DecodedObject::SuppressedListHelper => {
                        Err(JavaSerdeError::UnsupportedTopLevelObject {
                            description: "java.util.List".to_string(),
                        })
                    }
                }
            }
            DecodedValue::Null => Err(JavaSerdeError::UnsupportedTopLevelObject {
                description: "null".to_string(),
            }),
            DecodedValue::String(_) => Err(JavaSerdeError::UnsupportedTopLevelObject {
                description: "java.lang.String".to_string(),
            }),
            DecodedValue::ByteArray(_) => Err(JavaSerdeError::UnsupportedTopLevelObject {
                description: "[B".to_string(),
            }),
            DecodedValue::ObjectArray(_) => Err(JavaSerdeError::UnsupportedTopLevelObject {
                description: "array".to_string(),
            }),
            DecodedValue::Enum { class_name, .. } => {
                Err(JavaSerdeError::UnsupportedTopLevelObject {
                    description: unwrap_or_clone_string(class_name),
                })
            }
            _ => Err(JavaSerdeError::UnsupportedTopLevelObject {
                description: "primitive/reference".to_string(),
            }),
        }
    }

    fn read_object_value(&mut self) -> Result<DecodedEntry, JavaSerdeError> {
        self.enter_depth()?;
        let result = self.read_object_value_inner();
        self.exit_depth();
        result
    }

    fn read_object_value_inner(&mut self) -> Result<DecodedEntry, JavaSerdeError> {
        loop {
            let tc = self.read_u8()?;
            match tc {
                TC_RESET => {
                    self.bump_references()?;
                    self.handles.clear();
                }
                TC_NULL => {
                    self.charge_decoded_elements(1)?;
                    return Ok(DecodedEntry::simple(DecodedValue::Null));
                }
                TC_REFERENCE => {
                    self.bump_references()?;
                    let handle = self.read_u32()?;
                    match self.get_handle(handle)?.clone() {
                        HandleEntry::Value(entry) => {
                            self.charge_decoded_bytes(entry.expanded_bytes)?;
                            self.charge_decoded_elements(entry.expanded_elements)?;
                            return Ok(entry);
                        }
                        HandleEntry::InProgressObject => {
                            self.charge_decoded_elements(1)?;
                            return Ok(DecodedEntry::simple(DecodedValue::SelfReference(handle)));
                        }
                        HandleEntry::ClassDesc(_) => {
                            return Err(JavaSerdeError::InvalidReference(handle));
                        }
                    }
                }
                TC_STRING => {
                    let s = self.read_short_utf()?;
                    let byte_cost = s.len().saturating_add(std::mem::size_of::<String>());
                    self.charge_decoded_bytes(byte_cost)?;
                    self.charge_decoded_elements(1)?;
                    let entry = DecodedEntry {
                        value: DecodedValue::String(Arc::new(s)),
                        expanded_bytes: byte_cost,
                        expanded_elements: 1,
                    };
                    self.push_handle(HandleEntry::Value(entry.clone()))?;
                    return Ok(entry);
                }
                TC_LONGSTRING => {
                    let s = self.read_long_utf()?;
                    let byte_cost = s.len().saturating_add(std::mem::size_of::<String>());
                    self.charge_decoded_bytes(byte_cost)?;
                    self.charge_decoded_elements(1)?;
                    let entry = DecodedEntry {
                        value: DecodedValue::String(Arc::new(s)),
                        expanded_bytes: byte_cost,
                        expanded_elements: 1,
                    };
                    self.push_handle(HandleEntry::Value(entry.clone()))?;
                    return Ok(entry);
                }
                TC_OBJECT => return self.read_ordinary_object(),
                TC_ARRAY => return self.read_array(),
                TC_ENUM => return self.read_enum(),
                TC_CLASS | TC_PROXYCLASSDESC | TC_EXCEPTION => {
                    return Err(JavaSerdeError::InvalidTypeCode(tc));
                }
                other => return Err(JavaSerdeError::InvalidTypeCode(other)),
            }
        }
    }

    fn read_string_value(&mut self) -> Result<Arc<String>, JavaSerdeError> {
        match self.read_object_value()?.value {
            DecodedValue::String(s) => Ok(s),
            other => Err(JavaSerdeError::InvalidObjectLayout(format!(
                "expected String in stream, got {other:?}"
            ))),
        }
    }

    fn read_class_desc(&mut self) -> Result<Option<Arc<ClassDesc>>, JavaSerdeError> {
        self.enter_depth()?;
        let res = self.read_class_desc_inner();
        self.exit_depth();
        res
    }

    fn read_class_desc_inner(&mut self) -> Result<Option<Arc<ClassDesc>>, JavaSerdeError> {
        let tc = self.read_u8()?;
        match tc {
            TC_NULL => Ok(None),
            TC_REFERENCE => {
                self.bump_references()?;
                let handle = self.read_u32()?;
                match self.get_handle(handle)? {
                    HandleEntry::ClassDesc(desc) => Ok(Some(Arc::clone(desc))),
                    _ => Err(JavaSerdeError::InvalidReference(handle)),
                }
            }
            TC_CLASSDESC => {
                let class_name = self.read_short_utf()?;
                let suid = self.read_i64()?;

                let policy = lookup_allowed_class(&class_name).ok_or_else(|| {
                    JavaSerdeError::UnsupportedClass {
                        class_name: class_name.clone(),
                    }
                })?;

                if let Some(expected_suid) = policy.expected_suid {
                    if suid != expected_suid {
                        return Err(JavaSerdeError::SerialVersionUidMismatch {
                            class_name,
                            expected: expected_suid,
                            actual: suid,
                        });
                    }
                }

                // Assign handle BEFORE reading fields (which contain TC_STRING type descriptors)
                // and BEFORE reading superClassDesc, matching OpenJDK ObjectInputStream.
                let placeholder_handle = self.push_handle(HandleEntry::InProgressObject)?;

                let flags = self.read_u8()?;
                if (flags & SC_EXTERNALIZABLE) != 0 {
                    return Err(JavaSerdeError::InvalidClassFlags { class_name, flags });
                }
                if policy.is_enum {
                    if (flags & SC_ENUM) == 0 {
                        return Err(JavaSerdeError::InvalidClassFlags { class_name, flags });
                    }
                } else if (flags & SC_SERIALIZABLE) == 0 {
                    return Err(JavaSerdeError::InvalidClassFlags { class_name, flags });
                }
                if (flags & SC_WRITE_METHOD) != 0 && !policy.allow_write_method {
                    return Err(JavaSerdeError::InvalidClassFlags { class_name, flags });
                }

                let field_count = usize::from(self.read_u16()?);
                if field_count > 64 {
                    return Err(JavaSerdeError::InvalidObjectLayout(format!(
                        "excessive field count {field_count} on {class_name}"
                    )));
                }
                let mut fields = Vec::with_capacity(field_count);
                for _ in 0..field_count {
                    let type_code = self.read_u8()?;
                    let field_name = self.read_short_utf()?;
                    match type_code {
                        b'B' | b'C' | b'D' | b'F' | b'I' | b'J' | b'S' | b'Z' => {}
                        b'[' | b'L' => {
                            let _field_class_name = self.read_string_value()?;
                        }
                        other => return Err(JavaSerdeError::InvalidFieldTypeCode(other)),
                    }
                    fields.push(FieldDesc {
                        type_code,
                        name: field_name,
                    });
                }

                // Read classAnnotation (normally just TC_ENDBLOCKDATA).
                self.skip_annotation_until_endblockdata()?;

                let super_desc = self.read_class_desc()?;

                if policy.is_array && super_desc.is_some() {
                    return Err(JavaSerdeError::InvalidObjectLayout(format!(
                        "array class {class_name} must not have superclass"
                    )));
                }

                let desc = Arc::new(ClassDesc {
                    name: class_name,
                    kind: policy.kind,
                    flags,
                    fields,
                    super_desc,
                });

                // Validate Throwable subclasses actually inherit from java.lang.Throwable.
                if matches!(
                    policy.kind,
                    ClassKind::MasterNotLeader
                        | ClassKind::RpcEndpointNotFound
                        | ClassKind::OtherThrowable
                ) && !desc.inherits_throwable()
                {
                    return Err(JavaSerdeError::InvalidObjectLayout(format!(
                        "exception class {} does not inherit java.lang.Throwable",
                        desc.name
                    )));
                }

                self.set_handle(
                    placeholder_handle,
                    HandleEntry::ClassDesc(Arc::clone(&desc)),
                )?;
                Ok(Some(desc))
            }
            TC_PROXYCLASSDESC => Err(JavaSerdeError::InvalidTypeCode(TC_PROXYCLASSDESC)),
            other => Err(JavaSerdeError::InvalidTypeCode(other)),
        }
    }

    fn skip_annotation_until_endblockdata(&mut self) -> Result<(), JavaSerdeError> {
        loop {
            let tc = self.peek_u8()?;
            match tc {
                TC_ENDBLOCKDATA => {
                    self.read_u8()?;
                    return Ok(());
                }
                TC_BLOCKDATA => {
                    self.bump_references()?;
                    self.read_u8()?;
                    let len = usize::from(self.read_u8()?);
                    let _ = self.read_exact_slice(len)?;
                }
                TC_BLOCKDATALONG => {
                    self.bump_references()?;
                    self.read_u8()?;
                    let len = self.read_u32()? as usize;
                    if len > self.limits.max_stream_bytes {
                        return Err(JavaSerdeError::LimitExceeded {
                            limit: "maxStreamBytes",
                            actual: len,
                            max: self.limits.max_stream_bytes,
                        });
                    }
                    let _ = self.read_exact_slice(len)?;
                }
                _ => {
                    let _ = self.read_object_value()?;
                }
            }
        }
    }

    fn read_enum(&mut self) -> Result<DecodedEntry, JavaSerdeError> {
        let desc = self.read_class_desc()?.ok_or_else(|| {
            JavaSerdeError::InvalidObjectLayout("null enum classDesc".to_string())
        })?;
        if desc.kind != ClassKind::SerdeVersionEnum {
            return Err(JavaSerdeError::UnsupportedClass {
                class_name: desc.name.clone(),
            });
        }

        let handle = self.push_handle(HandleEntry::InProgressObject)?;
        let constant_name = self.read_string_value()?;
        if constant_name.as_str() != "V1" && constant_name.as_str() != "V2" {
            return Err(JavaSerdeError::InvalidEnumConstant {
                enum_class: desc.name.clone(),
                constant: (*constant_name).clone(),
            });
        }
        let byte_cost = desc.name.len().saturating_add(constant_name.len());
        self.charge_decoded_bytes(byte_cost)?;
        self.charge_decoded_elements(1)?;
        let entry = DecodedEntry {
            value: DecodedValue::Enum {
                class_name: Arc::new(desc.name.clone()),
                constant_name,
            },
            expanded_bytes: byte_cost,
            expanded_elements: 1,
        };
        self.set_handle(handle, HandleEntry::Value(entry.clone()))?;
        Ok(entry)
    }

    fn read_array(&mut self) -> Result<DecodedEntry, JavaSerdeError> {
        let desc = self.read_class_desc()?.ok_or_else(|| {
            JavaSerdeError::InvalidObjectLayout("null array classDesc".to_string())
        })?;
        let handle = self.push_handle(HandleEntry::InProgressObject)?;

        let raw_len = self.read_i32()?;
        if raw_len < 0 {
            return Err(JavaSerdeError::InvalidObjectLayout(format!(
                "negative array length {raw_len} for {}",
                desc.name
            )));
        }
        let len = raw_len as usize;

        let entry = match desc.kind {
            ClassKind::ByteArray => {
                if len > self.limits.max_stream_bytes {
                    return Err(JavaSerdeError::LimitExceeded {
                        limit: "maxStreamBytes",
                        actual: len,
                        max: self.limits.max_stream_bytes,
                    });
                }
                // Check remaining bytes BEFORE slicing so an invalid declared length never OOMs.
                let bytes = self.read_exact_bytes(len)?;
                let own_bytes = std::mem::size_of::<Bytes>();
                self.charge_decoded_bytes(own_bytes)?;
                self.charge_decoded_elements(1)?;
                DecodedEntry {
                    value: DecodedValue::ByteArray(bytes),
                    expanded_bytes: own_bytes,
                    expanded_elements: 1,
                }
            }
            ClassKind::StackTraceArray => {
                if len > self.limits.max_array_length {
                    return Err(JavaSerdeError::LimitExceeded {
                        limit: "maxArrayLength",
                        actual: len,
                        max: self.limits.max_array_length,
                    });
                }
                // Each object element takes at least 1 byte (TC_NULL / TC_OBJECT / TC_REFERENCE).
                if len > self.remaining() {
                    return Err(JavaSerdeError::UnexpectedEof);
                }
                let slot_bytes = len.saturating_mul(std::mem::size_of::<DecodedEntry>());
                self.charge_decoded_bytes(slot_bytes)?;
                self.charge_decoded_elements(1)?;
                let mut elements = Vec::with_capacity(len);
                let mut expanded_bytes = slot_bytes;
                let mut expanded_elements = 1usize;
                for _ in 0..len {
                    let elem = self.read_object_value()?;
                    expanded_bytes = expanded_bytes.saturating_add(elem.expanded_bytes);
                    expanded_elements = expanded_elements.saturating_add(elem.expanded_elements);
                    elements.push(elem);
                }
                DecodedEntry {
                    value: DecodedValue::ObjectArray(Arc::new(elements)),
                    expanded_bytes,
                    expanded_elements,
                }
            }
            _ => {
                return Err(JavaSerdeError::UnsupportedClass {
                    class_name: desc.name.clone(),
                });
            }
        };

        self.set_handle(handle, HandleEntry::Value(entry.clone()))?;
        Ok(entry)
    }

    fn read_ordinary_object(&mut self) -> Result<DecodedEntry, JavaSerdeError> {
        let desc = self.read_class_desc()?.ok_or_else(|| {
            JavaSerdeError::InvalidObjectLayout("null object classDesc".to_string())
        })?;

        // Reserve handle for this object instance BEFORE reading classdata so self-references
        // (notably java.lang.Throwable.cause = this) resolve cleanly.
        let obj_handle = self.push_handle(HandleEntry::InProgressObject)?;

        let hierarchy = desc.hierarchy_super_first();
        let mut field_values: HashMap<String, DecodedEntry> = HashMap::new();

        for level in hierarchy {
            for field in &level.fields {
                let value = match field.type_code {
                    b'B' => {
                        let _ = self.read_u8()?;
                        DecodedEntry::simple(DecodedValue::IgnoredPrimitive)
                    }
                    b'C' | b'S' => {
                        let _ = self.read_u16()?;
                        DecodedEntry::simple(DecodedValue::IgnoredPrimitive)
                    }
                    b'D' | b'J' => {
                        let _ = self.read_u64()?;
                        DecodedEntry::simple(DecodedValue::IgnoredPrimitive)
                    }
                    b'F' => {
                        let _ = self.read_u32()?;
                        DecodedEntry::simple(DecodedValue::IgnoredPrimitive)
                    }
                    b'I' => DecodedEntry::simple(DecodedValue::Int(self.read_i32()?)),
                    b'Z' => DecodedEntry::simple(DecodedValue::Bool(self.read_u8()? != 0)),
                    b'[' | b'L' => self.read_object_value()?,
                    other => return Err(JavaSerdeError::InvalidFieldTypeCode(other)),
                };
                field_values.insert(field.name.clone(), value);
            }

            if (level.flags & SC_WRITE_METHOD) != 0 {
                self.skip_annotation_until_endblockdata()?;
            }
        }

        let entry = self.materialize_object(&desc, obj_handle, field_values)?;
        self.set_handle(obj_handle, HandleEntry::Value(entry.clone()))?;
        Ok(entry)
    }

    fn materialize_object(
        &mut self,
        desc: &ClassDesc,
        obj_handle: u32,
        mut fields: HashMap<String, DecodedEntry>,
    ) -> Result<DecodedEntry, JavaSerdeError> {
        match desc.kind {
            ClassKind::JavaBoolean => {
                let value = match fields.remove("value").map(|e| e.value) {
                    Some(DecodedValue::Bool(b)) => b,
                    other => {
                        return Err(JavaSerdeError::InvalidObjectLayout(format!(
                            "java.lang.Boolean missing boolean `value` field: {other:?}"
                        )));
                    }
                };
                self.charge_decoded_elements(1)?;
                Ok(DecodedEntry {
                    value: DecodedValue::Object(Arc::new(DecodedObject::Boolean(value))),
                    expanded_bytes: std::mem::size_of::<bool>(),
                    expanded_elements: 1,
                })
            }
            ClassKind::CheckExistence => {
                let name = match fields.remove("name").map(|e| e.value) {
                    Some(DecodedValue::String(s)) => unwrap_or_clone_string(s),
                    Some(DecodedValue::Null) => String::new(),
                    other => {
                        return Err(JavaSerdeError::InvalidObjectLayout(format!(
                            "CheckExistence missing String `name` field: {other:?}"
                        )));
                    }
                };
                let own_bytes = std::mem::size_of::<CheckExistence>();
                let expanded_bytes = own_bytes.saturating_add(name.len());
                self.charge_decoded_bytes(own_bytes)?;
                self.charge_decoded_elements(1)?;
                Ok(DecodedEntry {
                    value: DecodedValue::Object(Arc::new(DecodedObject::CheckExistence(
                        CheckExistence::new(name),
                    ))),
                    expanded_bytes,
                    expanded_elements: 1,
                })
            }
            ClassKind::TransportMessage => {
                let message_type_value = match fields.remove("messageTypeValue").map(|e| e.value) {
                    Some(DecodedValue::Int(v)) => v,
                    other => {
                        return Err(JavaSerdeError::InvalidObjectLayout(format!(
                            "TransportMessage missing int `messageTypeValue`: {other:?}"
                        )));
                    }
                };
                let payload = match fields.remove("payload").map(|e| e.value) {
                    Some(DecodedValue::ByteArray(b)) => b,
                    Some(DecodedValue::Null) | None => Bytes::new(),
                    other => {
                        return Err(JavaSerdeError::InvalidObjectLayout(format!(
                            "TransportMessage invalid `payload` field: {other:?}"
                        )));
                    }
                };
                let serde_version = match fields.remove("serdeVersion").map(|e| e.value) {
                    Some(DecodedValue::Enum {
                        class_name,
                        constant_name,
                    }) if class_name.as_str() == CLASS_SERDE_VERSION => {
                        match constant_name.as_str() {
                            "V1" => SerdeVersion::V1,
                            "V2" => SerdeVersion::V2,
                            other => {
                                return Err(JavaSerdeError::InvalidEnumConstant {
                                    enum_class: (*class_name).clone(),
                                    constant: other.to_string(),
                                });
                            }
                        }
                    }
                    Some(DecodedValue::Null) | None => SerdeVersion::V1,
                    other => {
                        return Err(JavaSerdeError::InvalidObjectLayout(format!(
                            "TransportMessage invalid `serdeVersion` field: {other:?}"
                        )));
                    }
                };
                let own_bytes = std::mem::size_of::<TransportMessage>();
                self.charge_decoded_bytes(own_bytes)?;
                self.charge_decoded_elements(1)?;
                Ok(DecodedEntry {
                    value: DecodedValue::Object(Arc::new(DecodedObject::TransportMessage(
                        TransportMessage::from_raw(message_type_value, payload, serde_version),
                    ))),
                    expanded_bytes: own_bytes,
                    expanded_elements: 1,
                })
            }
            ClassKind::RpcFailure => {
                let (throwable, inner_bytes, inner_elements) = match fields.remove("e") {
                    Some(entry) => match entry.value {
                        DecodedValue::Object(obj) => match obj.as_ref() {
                            DecodedObject::Throwable(t) => {
                                (Arc::clone(t), entry.expanded_bytes, entry.expanded_elements)
                            }
                            other => {
                                return Err(JavaSerdeError::InvalidObjectLayout(format!(
                                    "RpcFailure field `e` is not an allow-listed Throwable: {other:?}"
                                )));
                            }
                        },
                        DecodedValue::Null => {
                            let own = std::mem::size_of::<JavaThrowable>()
                                .saturating_add(CLASS_THROWABLE.len());
                            self.charge_decoded_bytes(own)?;
                            (
                                Arc::new(DecodedThrowable::Generic {
                                    class_name: Arc::new(CLASS_THROWABLE.to_string()),
                                    message: None,
                                    cause: None,
                                    stack_trace: Arc::new(Vec::new()),
                                }),
                                own,
                                1,
                            )
                        }
                        other => {
                            return Err(JavaSerdeError::InvalidObjectLayout(format!(
                                "RpcFailure field `e` is not an allow-listed Throwable: {other:?}"
                            )));
                        }
                    },
                    None => {
                        return Err(JavaSerdeError::InvalidObjectLayout(
                            "RpcFailure field `e` is missing".to_string(),
                        ));
                    }
                };
                self.charge_decoded_elements(1)?;
                Ok(DecodedEntry {
                    value: DecodedValue::Object(Arc::new(DecodedObject::RpcFailure(throwable))),
                    expanded_bytes: inner_bytes,
                    expanded_elements: 1usize.saturating_add(inner_elements),
                })
            }
            ClassKind::Throwable
            | ClassKind::MasterNotLeader
            | ClassKind::RpcEndpointNotFound
            | ClassKind::OtherThrowable => {
                let message = match fields.remove("detailMessage").map(|e| e.value) {
                    Some(DecodedValue::String(s)) => Some(s),
                    Some(DecodedValue::Null) | None => None,
                    other => {
                        return Err(JavaSerdeError::InvalidObjectLayout(format!(
                            "Throwable invalid `detailMessage`: {other:?}"
                        )));
                    }
                };
                let (cause, cause_bytes, cause_elements) = match fields.remove("cause") {
                    Some(entry) => match entry.value {
                        DecodedValue::SelfReference(h) if h == obj_handle => (None, 0, 0),
                        DecodedValue::Null => (None, 0, 0),
                        DecodedValue::Object(obj) => match obj.as_ref() {
                            DecodedObject::Throwable(t) => (
                                Some(Arc::clone(t)),
                                entry.expanded_bytes,
                                entry.expanded_elements,
                            ),
                            other => {
                                return Err(JavaSerdeError::InvalidObjectLayout(format!(
                                    "Throwable invalid `cause`: {other:?}"
                                )));
                            }
                        },
                        DecodedValue::SelfReference(h) => {
                            return Err(JavaSerdeError::InvalidReference(h));
                        }
                        other => {
                            return Err(JavaSerdeError::InvalidObjectLayout(format!(
                                "Throwable invalid `cause`: {other:?}"
                            )));
                        }
                    },
                    None => (None, 0, 0),
                };
                let (stack_trace, stack_bytes, stack_elements) = match fields.remove("stackTrace") {
                    Some(entry) => match entry.value {
                        DecodedValue::ObjectArray(items) => {
                            let non_null_count = items
                                .iter()
                                .filter(|i| !matches!(i.value, DecodedValue::Null))
                                .count();
                            let mut frames = Vec::with_capacity(non_null_count);
                            let mut bytes = 0usize;
                            let mut elems = 0usize;
                            for item in items.iter() {
                                match &item.value {
                                    DecodedValue::Object(obj) => match obj.as_ref() {
                                        DecodedObject::StackTraceElement(el) => {
                                            bytes = bytes.saturating_add(item.expanded_bytes);
                                            elems = elems.saturating_add(item.expanded_elements);
                                            frames.push(Arc::clone(el));
                                        }
                                        other => {
                                            return Err(JavaSerdeError::InvalidObjectLayout(
                                                format!(
                                                    "Throwable stackTrace element is not StackTraceElement: {other:?}"
                                                ),
                                            ));
                                        }
                                    },
                                    DecodedValue::Null => {}
                                    other => {
                                        return Err(JavaSerdeError::InvalidObjectLayout(format!(
                                            "Throwable stackTrace element is not StackTraceElement: {other:?}"
                                        )));
                                    }
                                }
                            }
                            (Arc::new(frames), bytes, elems)
                        }
                        DecodedValue::Null => (Arc::new(Vec::new()), 0, 0),
                        other => {
                            return Err(JavaSerdeError::InvalidObjectLayout(format!(
                                "Throwable invalid `stackTrace`: {other:?}"
                            )));
                        }
                    },
                    None => (Arc::new(Vec::new()), 0, 0),
                };

                let own_struct_bytes = std::mem::size_of::<JavaThrowable>();
                self.charge_decoded_bytes(own_struct_bytes)?;
                self.charge_decoded_elements(1)?;

                let msg_bytes = message.as_deref().map_or(0, String::len);
                let (throwable, extra_field_bytes) = match desc.kind {
                    ClassKind::MasterNotLeader => {
                        let leader_peer =
                            extract_opt_arc_string(fields.remove("leaderPeer"), "leaderPeer")?
                                .unwrap_or_else(|| Arc::new(String::new()));
                        let internal_leader_peer = match extract_opt_arc_string(
                            fields.remove("internalLeaderPeer"),
                            "internalLeaderPeer",
                        )? {
                            Some(s) => s,
                            None => {
                                self.charge_decoded_bytes(leader_peer.len())?;
                                Arc::clone(&leader_peer)
                            }
                        };
                        let extra = leader_peer.len().saturating_add(internal_leader_peer.len());
                        (
                            DecodedThrowable::MasterNotLeader {
                                message,
                                leader_peer,
                                internal_leader_peer,
                                cause,
                                stack_trace,
                            },
                            extra,
                        )
                    }
                    ClassKind::RpcEndpointNotFound => {
                        let uri = match extract_opt_arc_string(fields.remove("uri"), "uri")? {
                            Some(s) => s,
                            None => {
                                let derived = message
                                    .as_deref()
                                    .map(|m| extract_uri_from_endpoint_not_found_message(m))
                                    .unwrap_or_default();
                                self.charge_decoded_bytes(derived.len())?;
                                Arc::new(derived)
                            }
                        };
                        let extra = uri.len();
                        (
                            DecodedThrowable::RpcEndpointNotFound {
                                message,
                                uri,
                                cause,
                                stack_trace,
                            },
                            extra,
                        )
                    }
                    _ => {
                        self.charge_decoded_bytes(desc.name.len())?;
                        let extra = desc.name.len();
                        (
                            DecodedThrowable::Generic {
                                class_name: Arc::new(desc.name.clone()),
                                message,
                                cause,
                                stack_trace,
                            },
                            extra,
                        )
                    }
                };

                let expanded_bytes = own_struct_bytes
                    .saturating_add(msg_bytes)
                    .saturating_add(extra_field_bytes)
                    .saturating_add(cause_bytes)
                    .saturating_add(stack_bytes);
                let expanded_elements = 1usize
                    .saturating_add(cause_elements)
                    .saturating_add(stack_elements);

                Ok(DecodedEntry {
                    value: DecodedValue::Object(Arc::new(DecodedObject::Throwable(Arc::new(
                        throwable,
                    )))),
                    expanded_bytes,
                    expanded_elements,
                })
            }
            ClassKind::StackTraceElement => {
                let line_number = match fields.remove("lineNumber").map(|e| e.value) {
                    Some(DecodedValue::Int(v)) => v,
                    None => -1,
                    other => {
                        return Err(JavaSerdeError::InvalidObjectLayout(format!(
                            "StackTraceElement invalid `lineNumber`: {other:?}"
                        )));
                    }
                };
                let declaring_class =
                    extract_opt_arc_string(fields.remove("declaringClass"), "declaringClass")?
                        .unwrap_or_else(|| Arc::new(String::new()));
                let method_name =
                    extract_opt_arc_string(fields.remove("methodName"), "methodName")?
                        .unwrap_or_else(|| Arc::new(String::new()));
                let file_name = extract_opt_arc_string(fields.remove("fileName"), "fileName")?;
                let class_loader_name =
                    extract_opt_arc_string(fields.remove("classLoaderName"), "classLoaderName")?;
                let module_name =
                    extract_opt_arc_string(fields.remove("moduleName"), "moduleName")?;
                let module_version =
                    extract_opt_arc_string(fields.remove("moduleVersion"), "moduleVersion")?;

                let own_bytes = std::mem::size_of::<JavaStackTraceElement>();
                self.charge_decoded_bytes(own_bytes)?;
                self.charge_decoded_elements(1)?;

                let el = DecodedStackTraceElement {
                    declaring_class,
                    method_name,
                    file_name,
                    line_number,
                    class_loader_name,
                    module_name,
                    module_version,
                };
                let expanded_bytes = el.expanded_bytes();
                Ok(DecodedEntry {
                    value: DecodedValue::Object(Arc::new(DecodedObject::StackTraceElement(
                        Arc::new(el),
                    ))),
                    expanded_bytes,
                    expanded_elements: 1,
                })
            }
            ClassKind::SuppressedListHelper => {
                self.charge_decoded_elements(1)?;
                Ok(DecodedEntry {
                    value: DecodedValue::Object(Arc::new(DecodedObject::SuppressedListHelper)),
                    expanded_bytes: 0,
                    expanded_elements: 1,
                })
            }
            ClassKind::SerdeVersionEnum
            | ClassKind::JavaEnum
            | ClassKind::ByteArray
            | ClassKind::StackTraceArray => Err(JavaSerdeError::InvalidObjectLayout(format!(
                "class {} cannot appear as an ordinary TC_OBJECT",
                desc.name
            ))),
        }
    }
}

fn extract_opt_arc_string(
    val: Option<DecodedEntry>,
    field_name: &str,
) -> Result<Option<Arc<String>>, JavaSerdeError> {
    match val.map(|e| e.value) {
        Some(DecodedValue::String(s)) => Ok(Some(s)),
        Some(DecodedValue::Null) | None => Ok(None),
        other => Err(JavaSerdeError::InvalidObjectLayout(format!(
            "expected String for `{field_name}`, got {other:?}"
        ))),
    }
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use celeborn_proto::pb::{MessageType, PbOpenStream, PbRegisterWorkerResponse};

    fn hex_decode(s: &str) -> Vec<u8> {
        let cleaned: String = s.chars().filter(|c| !c.is_whitespace()).collect();
        assert_eq!(cleaned.len() % 2, 0);
        (0..cleaned.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&cleaned[i..i + 2], 16).unwrap())
            .collect()
    }

    #[test]
    fn java_boolean_matches_exact_jdk_wire_bytes() {
        let ser = JavaSerializer::new();

        // Exact OpenJDK ObjectOutputStream.writeObject(Boolean.TRUE) byte stream:
        let jdk_true = hex_decode(
            "ac ed 00 05 \
             73 72 00 11 6a 61 76 61 2e 6c 61 6e 67 2e 42 6f 6f 6c 65 61 6e \
             cd 20 72 80 d5 9c fa ee \
             02 00 01 \
             5a 00 05 76 61 6c 75 65 \
             78 70 \
             01",
        );
        let encoded_true = ser.serialize_boolean(true).unwrap();
        assert_eq!(encoded_true.as_ref(), jdk_true.as_slice());
        assert_eq!(
            ser.deserialize(Bytes::from(jdk_true)).unwrap(),
            RpcWireMessage::Boolean(true)
        );

        let mut jdk_false = encoded_true.to_vec();
        *jdk_false.last_mut().unwrap() = 0x00;
        let encoded_false = ser.serialize_boolean(false).unwrap();
        assert_eq!(encoded_false.as_ref(), jdk_false.as_slice());
        assert_eq!(
            ser.deserialize(Bytes::from(jdk_false)).unwrap(),
            RpcWireMessage::Boolean(false)
        );
    }

    #[test]
    fn check_existence_matches_exact_jdk_wire_bytes() {
        let ser = JavaSerializer::new();
        let req = CheckExistence::new("Worker");
        let encoded = ser.serialize_check_existence(&req).unwrap();

        let mut expected = Vec::new();
        expected.extend_from_slice(&JAVA_STREAM_HEADER);
        expected.push(TC_OBJECT);
        expected.push(TC_CLASSDESC);
        expected.extend_from_slice(&(CLASS_CHECK_EXISTENCE.len() as u16).to_be_bytes());
        expected.extend_from_slice(CLASS_CHECK_EXISTENCE.as_bytes());
        expected.extend_from_slice(&492543523453_i64.to_be_bytes());
        expected.push(SC_SERIALIZABLE);
        expected.extend_from_slice(&1u16.to_be_bytes());
        expected.push(b'L');
        expected.extend_from_slice(&4u16.to_be_bytes());
        expected.extend_from_slice(b"name");
        expected.push(TC_STRING);
        expected.extend_from_slice(&(DESC_STRING.len() as u16).to_be_bytes());
        expected.extend_from_slice(DESC_STRING.as_bytes());
        expected.push(TC_ENDBLOCKDATA);
        expected.push(TC_NULL);
        expected.push(TC_STRING);
        expected.extend_from_slice(&6u16.to_be_bytes());
        expected.extend_from_slice(b"Worker");

        assert_eq!(encoded.as_ref(), expected.as_slice());
        assert_eq!(
            ser.deserialize(encoded).unwrap(),
            RpcWireMessage::CheckExistence(req)
        );
    }

    #[test]
    fn transport_message_v1_matches_exact_jdk_wire_bytes_and_roundtrips() {
        let ser = JavaSerializer::new();
        let pb = PbRegisterWorkerResponse {
            success: true,
            message: "registered".to_string(),
        };
        let tm = TransportMessage::from_proto(MessageType::RegisterWorkerResponse, &pb);
        let encoded = ser.serialize_transport_message(&tm).unwrap();

        // Verify exact prefix: 0xACED0005, TC_OBJECT, TC_CLASSDESC TransportMessage, SUID
        assert_eq!(&encoded[0..4], &JAVA_STREAM_HEADER);
        assert_eq!(encoded[4], TC_OBJECT);
        assert_eq!(encoded[5], TC_CLASSDESC);
        let name_len = u16::from_be_bytes([encoded[6], encoded[7]]) as usize;
        assert_eq!(
            &encoded[8..8 + name_len],
            CLASS_TRANSPORT_MESSAGE.as_bytes()
        );
        let suid_offset = 8 + name_len;
        let suid = i64::from_be_bytes(encoded[suid_offset..suid_offset + 8].try_into().unwrap());
        assert_eq!(suid, -3259000920699629773_i64);

        let decoded = ser.deserialize(encoded).unwrap();
        assert_eq!(decoded, RpcWireMessage::TransportMessage(tm.clone()));

        if let RpcWireMessage::TransportMessage(decoded_tm) = decoded {
            assert_eq!(decoded_tm.serde_version(), SerdeVersion::V1);
            assert_eq!(
                decoded_tm
                    .parse_payload::<PbRegisterWorkerResponse>()
                    .unwrap(),
                pb
            );
        } else {
            panic!("expected TransportMessage");
        }
    }

    #[test]
    fn transport_message_v1_supports_large_byte_array_payload_above_max_object_array_len() {
        let ser = JavaSerializer::new();
        // 32 KiB payload > default max_array_length (10_000) must still succeed for byte[].
        let payload = Bytes::from(vec![0xAB; 32 * 1024]);
        let tm = TransportMessage::new(MessageType::ReserveSlots, payload.clone());
        let wire = ser.serialize_transport_message(&tm).unwrap();
        let decoded = ser.deserialize(wire).unwrap();
        assert_eq!(decoded, RpcWireMessage::TransportMessage(tm));
    }

    #[test]
    fn transport_message_v2_cpp_framing_roundtrips_without_java_header() {
        let ser = JavaSerializer::new();
        let open = PbOpenStream {
            shuffle_key: "app-cpp-0".to_string(),
            file_name: "0-0-0".to_string(),
            start_index: 0,
            end_index: 3,
            initial_credit: 4,
            read_local_shuffle: false,
        };
        let tm = TransportMessage::from_proto_with_version(
            MessageType::OpenStream,
            &open,
            SerdeVersion::V2,
        );
        let wire = ser.serialize_transport_message(&tm).unwrap();

        // Must start with 0xFF (SerdeVersion::V2), NOT 0xACED0005.
        assert_eq!(wire[0], 0xFF);
        assert_eq!(
            i32::from_be_bytes(wire[1..5].try_into().unwrap()),
            MessageType::OpenStream as i32
        );
        let payload_len = i32::from_be_bytes(wire[5..9].try_into().unwrap()) as usize;
        assert_eq!(payload_len, tm.payload().len());
        assert_eq!(wire.len(), 1 + 8 + payload_len);

        let decoded = ser.deserialize(wire).unwrap();
        assert_eq!(decoded, RpcWireMessage::TransportMessage(tm));
    }

    #[test]
    fn rpc_failure_master_not_leader_roundtrips_and_converts_to_celeborn_error() {
        let ser = JavaSerializer::new();
        let cause = JavaThrowable::generic(
            CLASS_IO_EXCEPTION,
            Some("not leader in ratis group".to_string()),
            None,
        );
        let mnl = JavaThrowable::MasterNotLeader {
            message: Some(
                "Master:10.0.0.1:9097 is not the leader. Suggested leader is Master:(10.0.0.2:9097,10.0.0.2:9097) ((10.0.0.2:8097,10.0.0.2:8097)). Exception:not leader in ratis group.".to_string(),
            ),
            leader_peer: "10.0.0.2:9097".to_string(),
            internal_leader_peer: "10.0.0.2:8097".to_string(),
            cause: Some(Box::new(cause)),
            stack_trace: vec![JavaStackTraceElement {
                declaring_class: "org.apache.celeborn.service.deploy.master.Master".to_string(),
                method_name: "executeWithLeaderChecker".to_string(),
                file_name: Some("Master.scala".to_string()),
                line_number: 412,
                class_loader_name: None,
                module_name: None,
                module_version: None,
            }],
        };

        let wire = ser.serialize_rpc_failure(&mnl).unwrap();
        let decoded = ser.deserialize(wire).unwrap();
        assert_eq!(decoded, RpcWireMessage::RpcFailure(mnl.clone()));

        let err = mnl.to_celeborn_error();
        let info = err
            .as_master_not_leader()
            .expect("expected MasterNotLeader");
        assert_eq!(info.current_peer(), "10.0.0.1:9097");
        assert_eq!(info.suggested_leader_address(), "10.0.0.2:9097");
        assert_eq!(info.suggested_internal_leader_address(), "10.0.0.2:8097");
    }

    #[test]
    fn rpc_failure_master_not_leader_same_peer_uses_string_backreference() {
        let ser = JavaSerializer::new();
        let mnl = JavaThrowable::master_not_leader("10.0.0.1:9097", "10.0.0.2:9097", None);
        let wire = ser.serialize_rpc_failure(&mnl).unwrap();
        let decoded = ser.deserialize(wire).unwrap();
        assert_eq!(decoded, RpcWireMessage::RpcFailure(mnl));
    }

    #[test]
    fn rpc_endpoint_not_found_and_scala_exceptions_serialize_as_jdk_throwables_with_stable_suids() {
        let ser = JavaSerializer::new();

        // 1. Direct JavaThrowable::RpcEndpointNotFound and CelebornError::RpcEndpointNotFound
        //    serialize on the wire as standard java.lang.Exception (stable SUID, never SUID=0).
        let not_found = JavaThrowable::rpc_endpoint_not_found("celeborn://Worker@127.0.0.1:9099");
        let expected_wire = JavaThrowable::generic(
            CLASS_EXCEPTION,
            Some("Cannot find endpoint: celeborn://Worker@127.0.0.1:9099".to_string()),
            None,
        );
        let wire_wrapped = ser.serialize_rpc_failure(&not_found).unwrap();
        assert_eq!(
            ser.deserialize(wire_wrapped).unwrap(),
            RpcWireMessage::RpcFailure(expected_wire.clone())
        );

        let wire_bare = ser.serialize_throwable(&not_found).unwrap();
        // Verify exact class descriptor emitted: java.lang.Exception with SUID_EXCEPTION != 0.
        assert_eq!(&wire_bare[0..4], &JAVA_STREAM_HEADER);
        assert_eq!(wire_bare[4], TC_OBJECT);
        assert_eq!(wire_bare[5], TC_CLASSDESC);
        let name_len = u16::from_be_bytes([wire_bare[6], wire_bare[7]]) as usize;
        assert_eq!(&wire_bare[8..8 + name_len], CLASS_EXCEPTION.as_bytes());
        let suid_offset = 8 + name_len;
        let suid = i64::from_be_bytes(wire_bare[suid_offset..suid_offset + 8].try_into().unwrap());
        assert_eq!(suid, SUID_EXCEPTION);
        assert_ne!(suid, 0);
        assert_eq!(
            ser.deserialize(wire_bare).unwrap(),
            RpcWireMessage::Throwable(expected_wire.clone())
        );

        // CelebornError::RpcEndpointNotFound maps to java.lang.Exception in from_celeborn_error.
        let from_err = JavaThrowable::from_celeborn_error(&CelebornError::rpc_endpoint_not_found(
            "celeborn://Worker@127.0.0.1:9099",
        ));
        assert_eq!(from_err, expected_wire);

        // In-memory JavaThrowable::RpcEndpointNotFound still converts cleanly to CelebornError.
        assert!(matches!(
            not_found.to_celeborn_error(),
            CelebornError::RpcEndpointNotFound { ref uri }
                if uri == "celeborn://Worker@127.0.0.1:9099"
        ));

        // 2. Every non-JDK Scala/Celeborn exception without an explicit @SerialVersionUID maps to
        //    its standard JDK superclass with a verified non-zero SUID on the wire.
        let scala_mappings = [
            (
                CLASS_RPC_ENDPOINT_NOT_FOUND,
                CLASS_EXCEPTION,
                SUID_EXCEPTION,
            ),
            (CLASS_CELEBORN_EXCEPTION, CLASS_EXCEPTION, SUID_EXCEPTION),
            (CLASS_OUTBOX_STOPPED, CLASS_EXCEPTION, SUID_EXCEPTION),
            (
                CLASS_CELEBORN_IO_EXCEPTION,
                CLASS_IO_EXCEPTION,
                SUID_IO_EXCEPTION,
            ),
            (
                CLASS_ALREADY_CLOSED_EXCEPTION,
                CLASS_IO_EXCEPTION,
                SUID_IO_EXCEPTION,
            ),
            (
                CLASS_FILE_CORRUPTED_EXCEPTION,
                CLASS_IO_EXCEPTION,
                SUID_IO_EXCEPTION,
            ),
            (
                CLASS_PARTITION_UNRETRYABLE_EXCEPTION,
                CLASS_IO_EXCEPTION,
                SUID_IO_EXCEPTION,
            ),
            (
                CLASS_CHUNK_FETCH_FAILURE_EXCEPTION,
                CLASS_IO_EXCEPTION,
                SUID_IO_EXCEPTION,
            ),
            (
                CLASS_CELEBORN_RUNTIME_EXCEPTION,
                CLASS_RUNTIME_EXCEPTION,
                SUID_RUNTIME_EXCEPTION,
            ),
            (
                CLASS_SASL_TIMEOUT_EXCEPTION,
                CLASS_RUNTIME_EXCEPTION,
                SUID_RUNTIME_EXCEPTION,
            ),
            (
                CLASS_RPC_ENV_STOPPED,
                CLASS_ILLEGAL_STATE_EXCEPTION,
                SUID_ILLEGAL_STATE_EXCEPTION,
            ),
            (
                CLASS_RPC_TIMEOUT_EXCEPTION,
                CLASS_TIMEOUT_EXCEPTION,
                SUID_TIMEOUT_EXCEPTION,
            ),
        ];

        for (scala_class, expected_jdk_class, expected_suid) in scala_mappings {
            let input =
                JavaThrowable::generic(scala_class, Some(format!("msg:{scala_class}")), None);
            let wire = ser.serialize_throwable(&input).unwrap();
            let class_len = u16::from_be_bytes([wire[6], wire[7]]) as usize;
            let emitted_class = std::str::from_utf8(&wire[8..8 + class_len]).unwrap();
            let emitted_suid =
                i64::from_be_bytes(wire[8 + class_len..16 + class_len].try_into().unwrap());
            assert_eq!(
                emitted_class, expected_jdk_class,
                "expected {scala_class} to serialize as {expected_jdk_class}"
            );
            assert_eq!(emitted_suid, expected_suid);
            assert_ne!(emitted_suid, 0);

            let decoded = ser.deserialize(wire).unwrap();
            assert_eq!(
                decoded,
                RpcWireMessage::Throwable(JavaThrowable::generic(
                    expected_jdk_class,
                    Some(format!("msg:{scala_class}")),
                    None,
                ))
            );
        }

        // 3. Inbound JVM-produced RpcEndpointNotFoundException (with arbitrary non-zero JVM SUID)
        //    is still decoded to JavaThrowable::RpcEndpointNotFound -> CelebornError::RpcEndpointNotFound.
        let mut jvm_buf = BytesMut::new();
        jvm_buf.put_slice(&JAVA_STREAM_HEADER);
        let write_utf = |b: &mut BytesMut, s: &str| {
            b.put_u16(s.len() as u16);
            b.put_slice(s.as_bytes());
        };
        let write_tc_str = |b: &mut BytesMut, s: &str| {
            b.put_u8(TC_STRING);
            b.put_u16(s.len() as u16);
            b.put_slice(s.as_bytes());
        };
        jvm_buf.put_u8(TC_OBJECT);
        // 0x7e0000: RpcEndpointNotFoundException (non-zero JVM-computed SUID)
        jvm_buf.put_u8(TC_CLASSDESC);
        write_utf(&mut jvm_buf, CLASS_RPC_ENDPOINT_NOT_FOUND);
        jvm_buf.put_i64(0x1122_3344_5566_7788_i64);
        jvm_buf.put_u8(SC_SERIALIZABLE);
        jvm_buf.put_u16(0);
        jvm_buf.put_u8(TC_ENDBLOCKDATA);
        // 0x7e0001: CelebornException (non-zero JVM-computed SUID)
        jvm_buf.put_u8(TC_CLASSDESC);
        write_utf(&mut jvm_buf, CLASS_CELEBORN_EXCEPTION);
        jvm_buf.put_i64(0x2233_4455_6677_8899_i64);
        jvm_buf.put_u8(SC_SERIALIZABLE);
        jvm_buf.put_u16(0);
        jvm_buf.put_u8(TC_ENDBLOCKDATA);
        // 0x7e0002: java.lang.Exception
        jvm_buf.put_u8(TC_CLASSDESC);
        write_utf(&mut jvm_buf, CLASS_EXCEPTION);
        jvm_buf.put_i64(SUID_EXCEPTION);
        jvm_buf.put_u8(SC_SERIALIZABLE);
        jvm_buf.put_u16(0);
        jvm_buf.put_u8(TC_ENDBLOCKDATA);
        // 0x7e0003: java.lang.Throwable
        jvm_buf.put_u8(TC_CLASSDESC);
        write_utf(&mut jvm_buf, CLASS_THROWABLE);
        jvm_buf.put_i64(SUID_THROWABLE);
        jvm_buf.put_u8(SC_SERIALIZABLE | SC_WRITE_METHOD);
        jvm_buf.put_u16(4);
        jvm_buf.put_u8(b'L');
        write_utf(&mut jvm_buf, "cause");
        write_tc_str(&mut jvm_buf, DESC_THROWABLE); // 0x7e0004
        jvm_buf.put_u8(b'L');
        write_utf(&mut jvm_buf, "detailMessage");
        write_tc_str(&mut jvm_buf, DESC_STRING); // 0x7e0005
        jvm_buf.put_u8(b'[');
        write_utf(&mut jvm_buf, "stackTrace");
        write_tc_str(&mut jvm_buf, DESC_STACK_TRACE_ARRAY); // 0x7e0006
        jvm_buf.put_u8(b'L');
        write_utf(&mut jvm_buf, "suppressedExceptions");
        write_tc_str(&mut jvm_buf, DESC_LIST); // 0x7e0007
        jvm_buf.put_u8(TC_ENDBLOCKDATA);
        jvm_buf.put_u8(TC_NULL);
        // Instance handle = 0x7e0008
        jvm_buf.put_u8(TC_REFERENCE);
        jvm_buf.put_u32(BASE_WIRE_HANDLE + 8);
        write_tc_str(
            &mut jvm_buf,
            "Cannot find endpoint: celeborn://Master@10.0.0.1:9097",
        );
        jvm_buf.put_u8(TC_NULL); // stackTrace
        jvm_buf.put_u8(TC_NULL); // suppressedExceptions
        jvm_buf.put_u8(TC_ENDBLOCKDATA);

        let decoded_jvm = ser.deserialize(jvm_buf.freeze()).unwrap();
        assert_eq!(
            decoded_jvm,
            RpcWireMessage::Throwable(JavaThrowable::rpc_endpoint_not_found(
                "celeborn://Master@10.0.0.1:9097"
            ))
        );

        let celeborn_err = CelebornError::celeborn_io("disk full");
        let wire_err = JavaThrowable::from_celeborn_error(&celeborn_err);
        let bytes = ser.serialize_rpc_failure(&wire_err).unwrap();
        let decoded = ser.deserialize(bytes).unwrap();
        assert_eq!(decoded, RpcWireMessage::RpcFailure(wire_err));
    }

    #[test]
    fn decodes_jdk8_unmodifiable_arraylist_suppressed_and_jdk17_stacktrace_fields() {
        // Construct a wire stream mimicking JDK 8 Throwable.suppressedExceptions
        // (Collections$UnmodifiableRandomAccessList -> UnmodifiableList -> UnmodifiableCollection -> ArrayList with SC_WRITE_METHOD)
        // AND JDK 17 StackTraceElement (extra byte `format`, String `classLoaderName`, `moduleName`, `moduleVersion`).
        let mut buf = BytesMut::new();
        buf.put_slice(&JAVA_STREAM_HEADER);

        let write_utf = |b: &mut BytesMut, s: &str| {
            b.put_u16(s.len() as u16);
            b.put_slice(s.as_bytes());
        };
        let write_tc_str = |b: &mut BytesMut, s: &str| {
            b.put_u8(TC_STRING);
            b.put_u16(s.len() as u16);
            b.put_slice(s.as_bytes());
        };

        // TC_OBJECT java.io.IOException -> java.lang.Exception -> java.lang.Throwable
        buf.put_u8(TC_OBJECT);
        // Handle 0x7e0000: IOException classDesc
        buf.put_u8(TC_CLASSDESC);
        write_utf(&mut buf, CLASS_IO_EXCEPTION);
        buf.put_i64(SUID_IO_EXCEPTION);
        buf.put_u8(SC_SERIALIZABLE);
        buf.put_u16(0);
        buf.put_u8(TC_ENDBLOCKDATA);
        // Handle 0x7e0001: Exception classDesc
        buf.put_u8(TC_CLASSDESC);
        write_utf(&mut buf, CLASS_EXCEPTION);
        buf.put_i64(SUID_EXCEPTION);
        buf.put_u8(SC_SERIALIZABLE);
        buf.put_u16(0);
        buf.put_u8(TC_ENDBLOCKDATA);
        // Handle 0x7e0002: Throwable classDesc
        buf.put_u8(TC_CLASSDESC);
        write_utf(&mut buf, CLASS_THROWABLE);
        buf.put_i64(SUID_THROWABLE);
        buf.put_u8(SC_SERIALIZABLE | SC_WRITE_METHOD);
        buf.put_u16(4);
        buf.put_u8(b'L');
        write_utf(&mut buf, "cause");
        write_tc_str(&mut buf, DESC_THROWABLE); // 0x7e0003
        buf.put_u8(b'L');
        write_utf(&mut buf, "detailMessage");
        write_tc_str(&mut buf, DESC_STRING); // 0x7e0004
        buf.put_u8(b'[');
        write_utf(&mut buf, "stackTrace");
        write_tc_str(&mut buf, DESC_STACK_TRACE_ARRAY); // 0x7e0005
        buf.put_u8(b'L');
        write_utf(&mut buf, "suppressedExceptions");
        write_tc_str(&mut buf, DESC_LIST); // 0x7e0006
        buf.put_u8(TC_ENDBLOCKDATA);
        buf.put_u8(TC_NULL);

        // Object handle for IOException instance is 0x7e0007
        let io_ex_handle = BASE_WIRE_HANDLE + 7;
        // cause = self
        buf.put_u8(TC_REFERENCE);
        buf.put_u32(io_ex_handle);
        // detailMessage
        write_tc_str(&mut buf, "jdk8+17-wire-test"); // 0x7e0008
                                                     // stackTrace: 1 JDK-17 StackTraceElement
        buf.put_u8(TC_ARRAY);
        buf.put_u8(TC_CLASSDESC);
        write_utf(&mut buf, CLASS_STACK_TRACE_ARRAY);
        buf.put_i64(SUID_STACK_TRACE_ARRAY);
        buf.put_u8(SC_SERIALIZABLE);
        buf.put_u16(0);
        buf.put_u8(TC_ENDBLOCKDATA);
        buf.put_u8(TC_NULL);
        buf.put_i32(1);
        buf.put_u8(TC_OBJECT);
        buf.put_u8(TC_CLASSDESC);
        write_utf(&mut buf, CLASS_STACK_TRACE_ELEMENT);
        buf.put_i64(SUID_STACK_TRACE_ELEMENT);
        buf.put_u8(SC_SERIALIZABLE);
        buf.put_u16(8);
        buf.put_u8(b'B');
        write_utf(&mut buf, "format");
        buf.put_u8(b'I');
        write_utf(&mut buf, "lineNumber");
        for name in [
            "classLoaderName",
            "declaringClass",
            "fileName",
            "methodName",
            "moduleName",
            "moduleVersion",
        ] {
            buf.put_u8(b'L');
            write_utf(&mut buf, name);
            buf.put_u8(TC_REFERENCE);
            buf.put_u32(BASE_WIRE_HANDLE + 4); // DESC_STRING
        }
        buf.put_u8(TC_ENDBLOCKDATA);
        buf.put_u8(TC_NULL);
        // StackTraceElement field values:
        buf.put_u8(1); // format
        buf.put_i32(99); // lineNumber
        write_tc_str(&mut buf, "app"); // classLoaderName
        write_tc_str(&mut buf, "org.apache.celeborn.Master"); // declaringClass
        write_tc_str(&mut buf, "Master.scala"); // fileName
        write_tc_str(&mut buf, "receive"); // methodName
        write_tc_str(&mut buf, "java.base"); // moduleName
        write_tc_str(&mut buf, "17.0.10"); // moduleVersion

        // suppressedExceptions: Collections$UnmodifiableRandomAccessList -> ArrayList(size=0)
        buf.put_u8(TC_OBJECT);
        buf.put_u8(TC_CLASSDESC);
        write_utf(&mut buf, CLASS_UNMODIFIABLE_RANDOM_ACCESS_LIST);
        buf.put_i64(SUID_UNMODIFIABLE_RANDOM_ACCESS_LIST);
        buf.put_u8(SC_SERIALIZABLE);
        buf.put_u16(0);
        buf.put_u8(TC_ENDBLOCKDATA);
        buf.put_u8(TC_CLASSDESC);
        write_utf(&mut buf, CLASS_UNMODIFIABLE_LIST);
        buf.put_i64(SUID_UNMODIFIABLE_LIST);
        buf.put_u8(SC_SERIALIZABLE);
        buf.put_u16(1);
        buf.put_u8(b'L');
        write_utf(&mut buf, "list");
        buf.put_u8(TC_REFERENCE);
        buf.put_u32(BASE_WIRE_HANDLE + 6); // DESC_LIST
        buf.put_u8(TC_ENDBLOCKDATA);
        buf.put_u8(TC_CLASSDESC);
        write_utf(&mut buf, CLASS_UNMODIFIABLE_COLLECTION);
        buf.put_i64(SUID_UNMODIFIABLE_COLLECTION);
        buf.put_u8(SC_SERIALIZABLE);
        buf.put_u16(1);
        buf.put_u8(b'L');
        write_utf(&mut buf, "c");
        write_tc_str(&mut buf, "Ljava/util/Collection;");
        buf.put_u8(TC_ENDBLOCKDATA);
        buf.put_u8(TC_NULL);
        // UnmodifiableCollection.c = ArrayList(0)
        buf.put_u8(TC_OBJECT);
        buf.put_u8(TC_CLASSDESC);
        write_utf(&mut buf, CLASS_ARRAY_LIST);
        buf.put_i64(SUID_ARRAY_LIST);
        buf.put_u8(SC_SERIALIZABLE | SC_WRITE_METHOD);
        buf.put_u16(1);
        buf.put_u8(b'I');
        write_utf(&mut buf, "size");
        buf.put_u8(TC_ENDBLOCKDATA);
        buf.put_u8(TC_NULL);
        buf.put_i32(0); // size = 0
        buf.put_u8(TC_BLOCKDATA);
        buf.put_u8(4);
        buf.put_i32(0); // capacity = 0
        buf.put_u8(TC_ENDBLOCKDATA); // end ArrayList writeObject
                                     // UnmodifiableList.list = TC_NULL (for simplicity)
        buf.put_u8(TC_NULL);

        // End Throwable.writeObject
        buf.put_u8(TC_ENDBLOCKDATA);

        let ser = JavaSerializer::new();
        let decoded = ser.deserialize(buf.freeze()).unwrap();
        match decoded {
            RpcWireMessage::Throwable(JavaThrowable::Generic {
                class_name,
                message,
                cause,
                stack_trace,
            }) => {
                assert_eq!(class_name, CLASS_IO_EXCEPTION);
                assert_eq!(message.as_deref(), Some("jdk8+17-wire-test"));
                assert!(cause.is_none());
                assert_eq!(stack_trace.len(), 1);
                assert_eq!(stack_trace[0].line_number, 99);
                assert_eq!(stack_trace[0].module_name.as_deref(), Some("java.base"));
                assert_eq!(stack_trace[0].module_version.as_deref(), Some("17.0.10"));
                assert_eq!(stack_trace[0].class_loader_name.as_deref(), Some("app"));
            }
            other => panic!("unexpected decoded message: {other:?}"),
        }
    }

    #[test]
    fn modified_utf8_handles_nul_bmp_and_supplementary_surrogate_pairs_and_longstring() {
        let samples = [
            "",
            "WorkerEndpoint",
            "hello\0world",
            "café-日本語-Ελληνικά",
            "rocket-🚀-and-🦀-celeborn",
        ];
        for s in samples {
            let encoded = encode_modified_utf8(s);
            if s.contains('\0') {
                assert!(
                    !encoded.contains(&0),
                    "Modified UTF-8 must encode NUL as 0xC0 0x80"
                );
            }
            let decoded = decode_modified_utf8(&encoded).unwrap();
            assert_eq!(decoded, s);
        }

        // Verify TC_LONGSTRING (> 65535 bytes) roundtrip via CheckExistence
        let ser = JavaSerializer::new();
        let long_name = "a".repeat(70_000);
        let ce = CheckExistence::new(long_name.clone());
        let wire = ser.serialize_check_existence(&ce).unwrap();
        assert!(wire.contains(&TC_LONGSTRING));
        assert_eq!(
            ser.deserialize(wire).unwrap(),
            RpcWireMessage::CheckExistence(ce)
        );
    }

    #[test]
    fn rejects_disallowed_gadget_classes_and_proxies() {
        let ser = JavaSerializer::new();
        for gadget in [
            "java.lang.Runtime",
            "java.lang.ProcessBuilder",
            "java.util.HashMap",
            "java.util.PriorityQueue",
            "org.apache.commons.collections.functors.InvokerTransformer",
            "javax.management.BadAttributeValueExpException",
        ] {
            let mut buf = BytesMut::new();
            buf.put_slice(&JAVA_STREAM_HEADER);
            buf.put_u8(TC_OBJECT);
            buf.put_u8(TC_CLASSDESC);
            buf.put_u16(gadget.len() as u16);
            buf.put_slice(gadget.as_bytes());
            buf.put_i64(1);
            buf.put_u8(SC_SERIALIZABLE);
            buf.put_u16(0);
            buf.put_u8(TC_ENDBLOCKDATA);
            buf.put_u8(TC_NULL);

            let err = ser.deserialize(buf.freeze()).unwrap_err();
            assert!(
                matches!(err, JavaSerdeError::UnsupportedClass { ref class_name } if class_name == gadget),
                "expected UnsupportedClass for {gadget}, got {err:?}"
            );
        }

        // Reject TC_PROXYCLASSDESC (0x7D)
        let mut proxy = BytesMut::new();
        proxy.put_slice(&JAVA_STREAM_HEADER);
        proxy.put_u8(TC_OBJECT);
        proxy.put_u8(TC_PROXYCLASSDESC);
        assert!(matches!(
            ser.deserialize(proxy.freeze()),
            Err(JavaSerdeError::InvalidTypeCode(TC_PROXYCLASSDESC))
        ));
    }

    #[test]
    fn rejects_suid_mismatch_and_non_rpc_top_level_objects() {
        let ser = JavaSerializer::new();

        // Corrupt SUID of java.lang.Boolean
        let mut bad_bool = ser.serialize_boolean(true).unwrap().to_vec();
        // Offset: 4 (header) + 1 (TC_OBJECT) + 1 (TC_CLASSDESC) + 2 (len) + 17 (name) = 25
        bad_bool[25] ^= 0xFF;
        assert!(matches!(
            ser.deserialize(Bytes::from(bad_bool)),
            Err(JavaSerdeError::SerialVersionUidMismatch { ref class_name, .. })
                if class_name == CLASS_JAVA_BOOLEAN
        ));

        // Bare TC_NULL at top level
        let mut null_stream = BytesMut::new();
        null_stream.put_slice(&JAVA_STREAM_HEADER);
        null_stream.put_u8(TC_NULL);
        assert!(matches!(
            ser.deserialize(null_stream.freeze()),
            Err(JavaSerdeError::UnsupportedTopLevelObject { .. })
        ));

        // Bare TC_STRING at top level
        let mut str_stream = BytesMut::new();
        str_stream.put_slice(&JAVA_STREAM_HEADER);
        str_stream.put_u8(TC_STRING);
        str_stream.put_u16(5);
        str_stream.put_slice(b"hello");
        assert!(matches!(
            ser.deserialize(str_stream.freeze()),
            Err(JavaSerdeError::UnsupportedTopLevelObject { .. })
        ));
    }

    #[test]
    fn rejects_allocation_bombs_depth_bombs_and_reference_bombs() {
        // 1. Byte array claiming i32::MAX length in tiny stream
        let ser = JavaSerializer::new();
        let mut bomb = BytesMut::new();
        bomb.put_slice(&JAVA_STREAM_HEADER);
        bomb.put_u8(TC_ARRAY);
        bomb.put_u8(TC_CLASSDESC);
        bomb.put_u16(2);
        bomb.put_slice(b"[B");
        bomb.put_i64(SUID_BYTE_ARRAY);
        bomb.put_u8(SC_SERIALIZABLE);
        bomb.put_u16(0);
        bomb.put_u8(TC_ENDBLOCKDATA);
        bomb.put_u8(TC_NULL);
        bomb.put_i32(i32::MAX);
        assert!(matches!(
            ser.deserialize(bomb.freeze()),
            Err(JavaSerdeError::LimitExceeded {
                limit: "maxStreamBytes",
                ..
            })
        ));

        // 2. StackTraceElement array exceeding max_array_length
        let tight = JavaSerializer::with_limits(DeserializationLimits {
            max_depth: 16,
            max_array_length: 4,
            max_references: 64,
            max_stream_bytes: 1024 * 1024,
        });
        let mut arr_bomb = BytesMut::new();
        arr_bomb.put_slice(&JAVA_STREAM_HEADER);
        arr_bomb.put_u8(TC_ARRAY);
        arr_bomb.put_u8(TC_CLASSDESC);
        arr_bomb.put_u16(CLASS_STACK_TRACE_ARRAY.len() as u16);
        arr_bomb.put_slice(CLASS_STACK_TRACE_ARRAY.as_bytes());
        arr_bomb.put_i64(SUID_STACK_TRACE_ARRAY);
        arr_bomb.put_u8(SC_SERIALIZABLE);
        arr_bomb.put_u16(0);
        arr_bomb.put_u8(TC_ENDBLOCKDATA);
        arr_bomb.put_u8(TC_NULL);
        arr_bomb.put_i32(10);
        assert!(matches!(
            tight.deserialize(arr_bomb.freeze()),
            Err(JavaSerdeError::LimitExceeded {
                limit: "maxArrayLength",
                ..
            })
        ));

        // 3. Deeply nested Throwable cause chain exceeding max_depth
        let mut deep = JavaThrowable::generic(CLASS_EXCEPTION, Some("root".to_string()), None);
        for i in 0..20 {
            deep = JavaThrowable::generic(CLASS_EXCEPTION, Some(format!("lvl-{i}")), Some(deep));
        }
        let deep_wire = ser.serialize_throwable(&deep).unwrap();
        assert!(matches!(
            tight.deserialize(deep_wire),
            Err(JavaSerdeError::LimitExceeded {
                limit: "maxDepth",
                ..
            })
        ));

        // 4. Excessive TC_RESET stream exceeding max_references
        let mut resets = BytesMut::new();
        resets.put_slice(&JAVA_STREAM_HEADER);
        resets.put_bytes(TC_RESET, 100);
        resets.put_u8(TC_NULL);
        assert!(matches!(
            tight.deserialize(resets.freeze()),
            Err(JavaSerdeError::LimitExceeded {
                limit: "maxReferences",
                ..
            })
        ));

        // 5. Stream exceeding max_stream_bytes
        let tiny_stream = JavaSerializer::with_limits(DeserializationLimits {
            max_stream_bytes: 16,
            ..DeserializationLimits::default()
        });
        let valid_bool = ser.serialize_boolean(true).unwrap();
        assert!(matches!(
            tiny_stream.deserialize(valid_bool),
            Err(JavaSerdeError::LimitExceeded {
                limit: "maxStreamBytes",
                ..
            })
        ));
    }

    #[test]
    fn truncated_prefixes_never_panic_and_always_return_error() {
        let ser = JavaSerializer::new();
        let samples = vec![
            ser.serialize_boolean(true).unwrap(),
            ser.serialize_check_existence(&CheckExistence::new("MasterEndpoint"))
                .unwrap(),
            ser.serialize_transport_message(&TransportMessage::new(
                MessageType::HeartbeatFromWorker,
                Bytes::from_static(b"payload-bytes"),
            ))
            .unwrap(),
            ser.serialize_transport_message(&TransportMessage::with_version(
                MessageType::OpenStream,
                Bytes::from_static(b"v2-payload"),
                SerdeVersion::V2,
            ))
            .unwrap(),
            ser.serialize_rpc_failure(&JavaThrowable::master_not_leader(
                "127.0.0.1:9097",
                "127.0.0.2:9097",
                None,
            ))
            .unwrap(),
        ];

        for full in samples {
            // Every proper prefix must fail cleanly without panicking.
            for cut in 0..full.len() {
                let prefix = full.slice(..cut);
                assert!(
                    ser.deserialize(prefix).is_err(),
                    "expected error for truncated prefix of len {cut}/{}",
                    full.len()
                );
            }
        }
    }

    #[test]
    fn handles_tc_reset_before_object_and_from_conf_limits() {
        let ser = JavaSerializer::new();
        let valid = ser.serialize_boolean(true).unwrap();
        let mut with_reset = BytesMut::new();
        with_reset.put_slice(&valid[..4]); // header
        with_reset.put_u8(TC_RESET);
        with_reset.put_slice(&valid[4..]);
        assert_eq!(
            ser.deserialize(with_reset.freeze()).unwrap(),
            RpcWireMessage::Boolean(true)
        );

        let conf = CelebornConf::new();
        conf.set("celeborn.serializer.deserialization.filter.maxDepth", "42")
            .unwrap();
        conf.set(
            "celeborn.serializer.deserialization.filter.maxArrayLength",
            "512",
        )
        .unwrap();
        conf.set(
            "celeborn.serializer.deserialization.filter.maxReferences",
            "2048",
        )
        .unwrap();
        conf.set(
            "celeborn.serializer.deserialization.filter.maxStreamBytes",
            "65536",
        )
        .unwrap();
        let from_conf = JavaSerializer::from_conf(&conf);
        assert_eq!(from_conf.limits().max_depth, 42);
        assert_eq!(from_conf.limits().max_array_length, 512);
        assert_eq!(from_conf.limits().max_references, 2048);
        assert_eq!(from_conf.limits().max_stream_bytes, 65536);
    }

    #[test]
    fn serialize_into_appends_after_prefix_and_nested_same_class_cause_reuses_classdesc() {
        let ser = JavaSerializer::new();

        // Append V1 and V2 frames after a RequestMessage-like prefix.
        let mut buf = BytesMut::from(&b"HEADER"[..]);
        let tm_v2 = TransportMessage::with_version(
            MessageType::RegionFinish,
            Bytes::from_static(&[1, 2, 3]),
            SerdeVersion::V2,
        );
        ser.serialize_into(&RpcWireMessage::TransportMessage(tm_v2.clone()), &mut buf)
            .unwrap();
        let frozen = buf.freeze();
        assert_eq!(&frozen[..6], b"HEADER");
        assert_eq!(
            ser.deserialize(frozen.slice(6..)).unwrap(),
            RpcWireMessage::TransportMessage(tm_v2)
        );

        // Nested IOException -> IOException exercises TC_REFERENCE reuse of ClassDesc & EmptyList.
        let inner = JavaThrowable::generic(CLASS_IO_EXCEPTION, Some("inner".to_string()), None);
        let outer =
            JavaThrowable::generic(CLASS_IO_EXCEPTION, Some("outer".to_string()), Some(inner));
        let wire = ser.serialize_rpc_failure(&outer).unwrap();
        assert_eq!(
            ser.deserialize(wire).unwrap(),
            RpcWireMessage::RpcFailure(outer)
        );
    }

    /// Helper that builds a `java.lang.Exception` wire stream whose `stackTrace` array contains
    /// `array_len` `TC_REFERENCE` copies of a single `StackTraceElement` whose 6 String fields
    /// all `TC_REFERENCE` a single `TC_STRING` of length `str_len` (<= 65535).
    fn build_tcref_stacktrace_frame(str_len: usize, array_len: i32) -> Bytes {
        let mut buf = BytesMut::new();
        buf.put_slice(&JAVA_STREAM_HEADER);

        let write_utf = |b: &mut BytesMut, s: &str| {
            b.put_u16(s.len() as u16);
            b.put_slice(s.as_bytes());
        };
        let write_tc_str = |b: &mut BytesMut, s: &str| {
            b.put_u8(TC_STRING);
            b.put_u16(s.len() as u16);
            b.put_slice(s.as_bytes());
        };

        // TC_OBJECT java.lang.Exception -> java.lang.Throwable
        buf.put_u8(TC_OBJECT);
        // Handle +0: java.lang.Exception
        buf.put_u8(TC_CLASSDESC);
        write_utf(&mut buf, CLASS_EXCEPTION);
        buf.put_i64(SUID_EXCEPTION);
        buf.put_u8(SC_SERIALIZABLE);
        buf.put_u16(0);
        buf.put_u8(TC_ENDBLOCKDATA);
        // Handle +1: java.lang.Throwable
        buf.put_u8(TC_CLASSDESC);
        write_utf(&mut buf, CLASS_THROWABLE);
        buf.put_i64(SUID_THROWABLE);
        buf.put_u8(SC_SERIALIZABLE | SC_WRITE_METHOD);
        buf.put_u16(4);
        buf.put_u8(b'L');
        write_utf(&mut buf, "cause");
        write_tc_str(&mut buf, DESC_THROWABLE); // Handle +2
        buf.put_u8(b'L');
        write_utf(&mut buf, "detailMessage");
        write_tc_str(&mut buf, DESC_STRING); // Handle +3
        buf.put_u8(b'[');
        write_utf(&mut buf, "stackTrace");
        write_tc_str(&mut buf, DESC_STACK_TRACE_ARRAY); // Handle +4
        buf.put_u8(b'L');
        write_utf(&mut buf, "suppressedExceptions");
        write_tc_str(&mut buf, DESC_LIST); // Handle +5
        buf.put_u8(TC_ENDBLOCKDATA);
        buf.put_u8(TC_NULL);

        // Handle +6: Exception instance
        let ex_handle = BASE_WIRE_HANDLE + 6;
        // cause = self
        buf.put_u8(TC_REFERENCE);
        buf.put_u32(ex_handle);
        // detailMessage = single string of length `str_len` (Handle +7)
        let big_str_handle = BASE_WIRE_HANDLE + 7;
        buf.put_u8(TC_STRING);
        buf.put_u16(str_len as u16);
        buf.put_bytes(b'A', str_len);

        // stackTrace = StackTraceElement[array_len]
        buf.put_u8(TC_ARRAY);
        // Handle +8: [Ljava.lang.StackTraceElement;
        buf.put_u8(TC_CLASSDESC);
        write_utf(&mut buf, CLASS_STACK_TRACE_ARRAY);
        buf.put_i64(SUID_STACK_TRACE_ARRAY);
        buf.put_u8(SC_SERIALIZABLE);
        buf.put_u16(0);
        buf.put_u8(TC_ENDBLOCKDATA);
        buf.put_u8(TC_NULL);
        // Handle +9: array instance
        buf.put_i32(array_len);

        if array_len > 0 {
            // Element 0: full StackTraceElement referencing big_str_handle 6 times
            buf.put_u8(TC_OBJECT);
            // Handle +10: StackTraceElement classDesc
            buf.put_u8(TC_CLASSDESC);
            write_utf(&mut buf, CLASS_STACK_TRACE_ELEMENT);
            buf.put_i64(SUID_STACK_TRACE_ELEMENT);
            buf.put_u8(SC_SERIALIZABLE);
            buf.put_u16(7);
            buf.put_u8(b'I');
            write_utf(&mut buf, "lineNumber");
            for field in [
                "classLoaderName",
                "declaringClass",
                "fileName",
                "methodName",
                "moduleName",
                "moduleVersion",
            ] {
                buf.put_u8(b'L');
                write_utf(&mut buf, field);
                buf.put_u8(TC_REFERENCE);
                buf.put_u32(BASE_WIRE_HANDLE + 3); // DESC_STRING
            }
            buf.put_u8(TC_ENDBLOCKDATA);
            buf.put_u8(TC_NULL);

            // Handle +11: StackTraceElement instance
            let ste_handle = BASE_WIRE_HANDLE + 11;
            buf.put_i32(42);
            for _ in 0..6 {
                buf.put_u8(TC_REFERENCE);
                buf.put_u32(big_str_handle);
            }

            // Remaining elements all TC_REFERENCE the same StackTraceElement
            for _ in 1..array_len {
                buf.put_u8(TC_REFERENCE);
                buf.put_u32(ste_handle);
            }
        }

        // suppressedExceptions = null, end Throwable writeObject
        buf.put_u8(TC_NULL);
        buf.put_u8(TC_ENDBLOCKDATA);

        buf.freeze()
    }

    #[test]
    fn rejects_tcref_memory_amplification_bomb_under_default_limits() {
        let ser = JavaSerializer::new();
        // ~115 KiB frame attempting ~3.84 GiB expansion (64 KiB string * 6 * 10,000 frames)
        // while staying within default maxStreamBytes (100 MB), maxArrayLength (10_000),
        // maxDepth (100), and maxReferences (100_000).
        let bomb = build_tcref_stacktrace_frame(65_000, 10_000);
        assert!(bomb.len() < 128 * 1024);

        let err = ser.deserialize(bomb).unwrap_err();
        assert!(
            matches!(
                err,
                JavaSerdeError::LimitExceeded {
                    limit: "maxDecodedBytes",
                    ..
                }
            ),
            "expected maxDecodedBytes limit error, got {err:?}"
        );
    }

    #[test]
    fn counts_tc_reference_against_max_references_for_values_and_classdescs() {
        // 1. Value TC_REFERENCE counting: tiny 4-byte string referenced 40 times in an array
        //    stays well below decoded-byte limits but exceeds max_references = 30.
        let tight_refs = JavaSerializer::with_limits(DeserializationLimits {
            max_depth: 100,
            max_array_length: 10_000,
            max_references: 30,
            max_stream_bytes: 1024 * 1024,
        });
        let frame = build_tcref_stacktrace_frame(4, 40);
        let err = tight_refs.deserialize(frame).unwrap_err();
        assert!(
            matches!(
                err,
                JavaSerdeError::LimitExceeded {
                    limit: "maxReferences",
                    ..
                }
            ),
            "expected maxReferences limit error for TC_REFERENCE values, got {err:?}"
        );

        // 2. ClassDesc TC_REFERENCE counting: nested Throwable chain reusing IOException
        //    classDesc via TC_REFERENCE must count against max_references.
        let ser = JavaSerializer::new();
        let mut nested = JavaThrowable::generic(CLASS_IO_EXCEPTION, Some("e0".to_string()), None);
        for i in 1..=10 {
            nested =
                JavaThrowable::generic(CLASS_IO_EXCEPTION, Some(format!("e{i}")), Some(nested));
        }
        let wire = ser.serialize_throwable(&nested).unwrap();
        let tight_cd = JavaSerializer::with_limits(DeserializationLimits {
            max_depth: 100,
            max_array_length: 100,
            max_references: 25,
            max_stream_bytes: 1024 * 1024,
        });
        let err_cd = tight_cd.deserialize(wire).unwrap_err();
        assert!(
            matches!(
                err_cd,
                JavaSerdeError::LimitExceeded {
                    limit: "maxReferences",
                    ..
                }
            ),
            "expected maxReferences limit error for repeated ClassDesc TC_REFERENCE, got {err_cd:?}"
        );
    }

    #[test]
    fn allows_legitimate_shared_stack_trace_strings_within_budget() {
        let ser = JavaSerializer::new();
        let legitimate = build_tcref_stacktrace_frame(64, 50);
        let decoded = ser.deserialize(legitimate).unwrap();
        match decoded {
            RpcWireMessage::Throwable(JavaThrowable::Generic { stack_trace, .. }) => {
                assert_eq!(stack_trace.len(), 50);
                assert_eq!(stack_trace[0].declaring_class.len(), 64);
                assert_eq!(stack_trace[49].method_name.len(), 64);
            }
            other => panic!("unexpected decoded message: {other:?}"),
        }
    }
}
