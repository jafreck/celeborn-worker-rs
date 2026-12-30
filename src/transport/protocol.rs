//! Netty 9-byte header framing and binary data-plane/RPC frame codecs.
//!
//! Wire-compatible with Apache Celeborn 0.7.0 (`org.apache.celeborn.common.network.protocol.*`
//! and `org.apache.celeborn.common.network.util.TransportFrameDecoder`):
//!
//! ```text
//! +--------------------+---------------+-----------------+----------------------+-------------------+
//! | message_size (i32) | msg_type (i8) | body_size (i32) | header (msg_size B)  | body (body_size B)|
//! +--------------------+---------------+-----------------+----------------------+-------------------+
//! |<--------------- 9-byte big-endian header ----------->|<------------- frame payload ------------>|
//! ```
//!
//! Every decode path strictly validates lengths, bounds, and UTF-8 before allocating or slicing,
//! rejecting malformed or oversized frames without panicking or causing unbounded memory growth.

use std::borrow::Cow;
use std::fmt;
use std::io::{self, Read, Write};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use crate::common::error::CelebornError;
use crate::common::transport_conf::{
    TransportConf, DEFAULT_MAX_FRAME_SIZE, MAX_PROTOCOL_FRAME_SIZE,
};
use crate::metrics::{AbstractSource, Source};
use crate::proto::pb::{
    PbBacklogAnnouncement, PbBufferStreamEnd, PbStreamChunkSlice, PbTransportableError,
};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use thiserror::Error;
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio_util::codec::{Decoder, Encoder};
use tracing::error;

use crate::transport::buffers::{
    BufferError, FileSegmentStream, ManagedBuffer, ManagedBufferReader, NettyManagedBuffer,
    DEFAULT_FILE_STREAM_CHUNK_SIZE, MAX_FILE_STREAM_CHUNK_SIZE, MIN_FILE_STREAM_CHUNK_SIZE,
};

/// Netty pipeline handler name mirroring `FrameDecoder.HANDLER_NAME`.
pub const FRAME_DECODER_HANDLER_NAME: &str = "frameDecoder";

/// Fixed binary frame header length in bytes: `message_size (4) + msg_type (1) + body_size (4)`.
pub const FRAME_HEADER_SIZE: usize = 9;

/// Maximum per-call write slice size in `MessageWithHeader::transfer_to`, mirroring
/// `MessageWithHeader.NIO_BUFFER_LIMIT` (256 KiB).
pub const NIO_BUFFER_LIMIT: usize = 256 * 1024;

/// Metric name for chunk transfer duration (`WorkerSource.FETCH_CHUNK_TRANSFER_TIME`).
const FETCH_CHUNK_TRANSFER_TIME: &str = "FetchChunkTransferTime";

/// Metric name for chunk transfer size (`WorkerSource.FETCH_CHUNK_TRANSFER_SIZE`).
const FETCH_CHUNK_TRANSFER_SIZE: &str = "FetchChunkTransferSize";

/// Monotonic counter used to generate lightweight unique timer keys without random/UUID overhead.
static TRANSFER_TIMER_SEQ: AtomicU64 = AtomicU64::new(1);

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

/// Errors returned while encoding, framing, validating, or decoding binary protocol frames.
#[derive(Debug, Error)]
pub enum ProtocolError {
    /// Underlying socket or file I/O failure.
    #[error(transparent)]
    Io(#[from] io::Error),

    /// Managed buffer error while preparing or streaming a message body.
    #[error(transparent)]
    Buffer(#[from] BufferError),

    /// Frame type byte `-1` (`UNKNOWN_TYPE`) cannot be decoded on the wire.
    #[error("user type messages (-1) cannot be decoded")]
    UserTypeCannotBeDecoded,

    /// Frame type byte does not correspond to any known Celeborn 0.7.0 `Message.Type`.
    #[error("unknown message type: {0}")]
    UnknownMessageType(i8),

    /// Known `MessageType` that is not decoded as a standalone binary frame
    /// (e.g., `SegmentStart` / `NotifyRequiredSegment` are carried inside protobuf `RpcRequest`).
    #[error("unexpected message type for binary frame decoding: {0}")]
    UnsupportedMessageType(MessageType),

    /// Frame header reported a negative `message_size`.
    #[error("negative frame message_size: {0}")]
    NegativeMessageSize(i32),

    /// Frame header reported a zero `message_size` (every Celeborn message header is >= 1 byte).
    #[error("frame message_size must be positive, got 0")]
    ZeroMessageSize,

    /// Frame header reported a negative `body_size`.
    #[error("negative frame body_size: {0}")]
    NegativeBodySize(i32),

    /// Frame payload (`message_size + body_size`) exceeds the configured or protocol limit.
    #[error("frame size {frame_size} exceeds maximum allowed size {max_frame_size}")]
    FrameTooLarge {
        frame_size: u64,
        max_frame_size: usize,
    },

    /// A bodyless message type arrived with a non-zero `body_size`.
    #[error("message type {msg_type} does not support a body, but body_size={body_size}")]
    UnexpectedBody {
        msg_type: MessageType,
        body_size: i32,
    },

    /// Encoded message header length exceeds `i32::MAX`.
    #[error("encoded message header length {0} exceeds i32::MAX")]
    MessageLengthOverflow(usize),

    /// Message body length exceeds `i32::MAX`.
    #[error("encoded message body length {0} exceeds i32::MAX")]
    BodyLengthOverflow(u64),

    /// Message header slice ended before all fixed fields could be decoded.
    #[error("truncated message header: needed {expected} bytes, only {remaining} remaining")]
    TruncatedMessage { expected: usize, remaining: usize },

    /// `message_size` declared more header bytes than the decoded message consumed.
    #[error("trailing unread bytes in {msg_type} header: {trailing} extra bytes")]
    TrailingHeaderBytes {
        msg_type: MessageType,
        trailing: usize,
    },

    /// Length-prefixed string, array, or byte-slice header was negative or exceeded remaining bytes.
    #[error("invalid length prefix for {field}: declared {length}, remaining bytes {remaining}")]
    InvalidLengthPrefix {
        field: &'static str,
        length: i32,
        remaining: usize,
    },

    /// Length-prefixed UTF-8 string contained invalid UTF-8 bytes.
    #[error("invalid UTF-8 in {field}: {source}")]
    InvalidUtf8 {
        field: &'static str,
        #[source]
        source: std::str::Utf8Error,
    },

    /// Attempted to attach a body to a message variant that does not carry a body.
    #[error("message type {0} does not accept a ManagedBuffer body")]
    MessageHasNoBody(MessageType),

    /// Attempted to call `create_failure_response` on a response variant that does not support it.
    #[error("response message type {0} does not support create_failure_response")]
    UnsupportedFailureResponse(MessageType),

    /// Caller supplied an out-of-sequence `position` to `MessageWithHeader::transfer_to`.
    #[error("invalid transfer position: expected {expected}, got {actual}")]
    InvalidTransferPosition { expected: u64, actual: u64 },

    /// Stream ended mid-frame or before the declared payload length was transferred.
    #[error("unexpected EOF: {0}")]
    UnexpectedEof(&'static str),
}

impl From<ProtocolError> for io::Error {
    fn from(err: ProtocolError) -> Self {
        match err {
            ProtocolError::Io(io_err) => io_err,
            ProtocolError::Buffer(buf_err) => io::Error::from(buf_err),
            ProtocolError::UnexpectedEof(_) => io::Error::new(io::ErrorKind::UnexpectedEof, err),
            other => io::Error::new(io::ErrorKind::InvalidData, other),
        }
    }
}

impl From<ProtocolError> for CelebornError {
    fn from(err: ProtocolError) -> Self {
        match err {
            ProtocolError::Io(io_err) => CelebornError::Io(io_err),
            ProtocolError::Buffer(buf_err) => CelebornError::from(buf_err),
            other => CelebornError::celeborn_io(other.to_string()),
        }
    }
}

// ---------------------------------------------------------------------------
// Encodable & Encoders
// ---------------------------------------------------------------------------

/// Trait for binary protocol types that know their exact serialized byte length and write
/// big-endian Netty-compatible representations.
///
/// Mirrors `org.apache.celeborn.common.network.protocol.Encodable`.
pub trait Encodable {
    /// Number of bytes written by [`Self::encode`].
    fn encoded_length(&self) -> usize;

    /// Appends exactly [`Self::encoded_length`] bytes to `buf`.
    fn encode(&self, buf: &mut BytesMut);
}

/// Canonical big-endian primitive and collection encoders mirroring
/// `org.apache.celeborn.common.network.protocol.Encoders`.
pub mod encoders {
    use super::*;

    /// Reads a big-endian `u8` with bounds validation.
    #[inline]
    pub fn read_u8(buf: &mut &[u8]) -> Result<u8, ProtocolError> {
        if buf.is_empty() {
            return Err(ProtocolError::TruncatedMessage {
                expected: 1,
                remaining: 0,
            });
        }
        let val = buf[0];
        buf.advance(1);
        Ok(val)
    }

    /// Reads a big-endian `i8` with bounds validation.
    #[inline]
    pub fn read_i8(buf: &mut &[u8]) -> Result<i8, ProtocolError> {
        Ok(read_u8(buf)? as i8)
    }

    /// Reads a Java Netty `ByteBuf.readBoolean()` value (`readByte() != 0`).
    #[inline]
    pub fn read_bool(buf: &mut &[u8]) -> Result<bool, ProtocolError> {
        Ok(read_u8(buf)? != 0)
    }

    /// Reads a big-endian `i32` with bounds validation.
    #[inline]
    pub fn read_i32(buf: &mut &[u8]) -> Result<i32, ProtocolError> {
        if buf.len() < 4 {
            return Err(ProtocolError::TruncatedMessage {
                expected: 4,
                remaining: buf.len(),
            });
        }
        let val = i32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
        buf.advance(4);
        Ok(val)
    }

    /// Reads a big-endian `i64` with bounds validation.
    #[inline]
    pub fn read_i64(buf: &mut &[u8]) -> Result<i64, ProtocolError> {
        if buf.len() < 8 {
            return Err(ProtocolError::TruncatedMessage {
                expected: 8,
                remaining: buf.len(),
            });
        }
        let val = i64::from_be_bytes([
            buf[0], buf[1], buf[2], buf[3], buf[4], buf[5], buf[6], buf[7],
        ]);
        buf.advance(8);
        Ok(val)
    }

    /// Length-prefixed UTF-8 string codec (`[len: i32][utf8_bytes]`).
    ///
    /// Mirrors `Encoders.Strings`.
    pub struct Strings;

    impl Strings {
        /// Encoded byte length: `4 + s.len()`.
        #[inline]
        pub fn encoded_length(s: &str) -> usize {
            4 + s.len()
        }

        /// Writes `[len: i32][utf8_bytes]` into `buf`.
        #[inline]
        pub fn encode(buf: &mut BytesMut, s: &str) {
            debug_assert!(s.len() <= i32::MAX as usize);
            buf.put_i32(s.len() as i32);
            buf.put_slice(s.as_bytes());
        }

        /// Decodes a length-prefixed UTF-8 string, validating bounds before allocating.
        pub fn decode(buf: &mut &[u8], field: &'static str) -> Result<String, ProtocolError> {
            let len = read_i32(buf)?;
            if len < 0 {
                return Err(ProtocolError::InvalidLengthPrefix {
                    field,
                    length: len,
                    remaining: buf.len(),
                });
            }
            let len_usize = len as usize;
            if len_usize > buf.len() {
                return Err(ProtocolError::InvalidLengthPrefix {
                    field,
                    length: len,
                    remaining: buf.len(),
                });
            }
            let slice = &buf[..len_usize];
            let s = std::str::from_utf8(slice)
                .map_err(|source| ProtocolError::InvalidUtf8 { field, source })?
                .to_owned();
            buf.advance(len_usize);
            Ok(s)
        }
    }

    /// Length-prefixed byte-array codec (`[len: i32][bytes]`).
    pub struct ByteArrays;

    impl ByteArrays {
        /// Encoded byte length: `4 + bytes.len()`.
        #[inline]
        pub fn encoded_length(bytes: &[u8]) -> usize {
            4 + bytes.len()
        }

        /// Writes `[len: i32][bytes]` into `buf`.
        #[inline]
        pub fn encode(buf: &mut BytesMut, bytes: &[u8]) {
            debug_assert!(bytes.len() <= i32::MAX as usize);
            buf.put_i32(bytes.len() as i32);
            buf.put_slice(bytes);
        }

        /// Decodes a length-prefixed byte slice into [`Bytes`], validating bounds first.
        pub fn decode(buf: &mut &[u8], field: &'static str) -> Result<Bytes, ProtocolError> {
            let len = read_i32(buf)?;
            if len < 0 {
                return Err(ProtocolError::InvalidLengthPrefix {
                    field,
                    length: len,
                    remaining: buf.len(),
                });
            }
            let len_usize = len as usize;
            if len_usize > buf.len() {
                return Err(ProtocolError::InvalidLengthPrefix {
                    field,
                    length: len,
                    remaining: buf.len(),
                });
            }
            let out = Bytes::copy_from_slice(&buf[..len_usize]);
            buf.advance(len_usize);
            Ok(out)
        }
    }

    /// Length-prefixed `i32` array codec (`[count: i32][elem_0: i32]...[elem_n: i32]`).
    ///
    /// Mirrors `Encoders.IntArrays`.
    pub struct IntArrays;

    impl IntArrays {
        /// Encoded byte length: `4 + 4 * ints.len()`.
        #[inline]
        pub fn encoded_length(ints: &[i32]) -> usize {
            4 + ints.len().saturating_mul(4)
        }

        /// Writes `[count: i32][ints...]` into `buf`.
        #[inline]
        pub fn encode(buf: &mut BytesMut, ints: &[i32]) {
            debug_assert!(ints.len() <= i32::MAX as usize);
            buf.put_i32(ints.len() as i32);
            for &v in ints {
                buf.put_i32(v);
            }
        }

        /// Decodes a length-prefixed `Vec<i32>`, validating total byte requirements before allocating.
        pub fn decode(buf: &mut &[u8], field: &'static str) -> Result<Vec<i32>, ProtocolError> {
            let len = read_i32(buf)?;
            if len < 0 {
                return Err(ProtocolError::InvalidLengthPrefix {
                    field,
                    length: len,
                    remaining: buf.len(),
                });
            }
            let count = len as usize;
            let required_bytes = count.checked_mul(4);
            if required_bytes.is_none_or(|req| req > buf.len()) {
                return Err(ProtocolError::InvalidLengthPrefix {
                    field,
                    length: len,
                    remaining: buf.len(),
                });
            }
            let mut ints = Vec::with_capacity(count);
            for _ in 0..count {
                ints.push(read_i32(buf)?);
            }
            Ok(ints)
        }
    }

    /// Length-prefixed string array codec (`[count: i32][Strings(s_0)]...[Strings(s_n)]`).
    ///
    /// Mirrors `Encoders.StringArrays`.
    pub struct StringArrays;

    impl StringArrays {
        /// Encoded byte length: `4 + sum(Strings::encoded_length(s))`.
        #[inline]
        pub fn encoded_length(strings: &[String]) -> usize {
            let mut total = 4usize;
            for s in strings {
                total = total.saturating_add(Strings::encoded_length(s));
            }
            total
        }

        /// Writes `[count: i32][Strings...]` into `buf`.
        #[inline]
        pub fn encode(buf: &mut BytesMut, strings: &[String]) {
            debug_assert!(strings.len() <= i32::MAX as usize);
            buf.put_i32(strings.len() as i32);
            for s in strings {
                Strings::encode(buf, s);
            }
        }

        /// Decodes a length-prefixed `Vec<String>`, ensuring at least `4 * count` bytes remain
        /// before pre-allocating so crafted counts cannot trigger OOM.
        pub fn decode(buf: &mut &[u8], field: &'static str) -> Result<Vec<String>, ProtocolError> {
            let len = read_i32(buf)?;
            if len < 0 {
                return Err(ProtocolError::InvalidLengthPrefix {
                    field,
                    length: len,
                    remaining: buf.len(),
                });
            }
            let count = len as usize;
            let min_required = count.checked_mul(4);
            if min_required.is_none_or(|req| req > buf.len()) {
                return Err(ProtocolError::InvalidLengthPrefix {
                    field,
                    length: len,
                    remaining: buf.len(),
                });
            }
            let mut strings = Vec::with_capacity(count);
            for _ in 0..count {
                strings.push(Strings::decode(buf, field)?);
            }
            Ok(strings)
        }
    }
}

/// Namespace facade mirroring `org.apache.celeborn.common.network.protocol.Encoders`.
pub struct Encoders;

impl Encoders {
    #[inline]
    pub fn string_encoded_length(s: &str) -> usize {
        encoders::Strings::encoded_length(s)
    }

    #[inline]
    pub fn encode_string(buf: &mut BytesMut, s: &str) {
        encoders::Strings::encode(buf, s);
    }

    #[inline]
    pub fn decode_string(buf: &mut &[u8]) -> Result<String, ProtocolError> {
        encoders::Strings::decode(buf, "string")
    }

    #[inline]
    pub fn int_array_encoded_length(ints: &[i32]) -> usize {
        encoders::IntArrays::encoded_length(ints)
    }

    #[inline]
    pub fn encode_int_array(buf: &mut BytesMut, ints: &[i32]) {
        encoders::IntArrays::encode(buf, ints);
    }

    #[inline]
    pub fn decode_int_array(buf: &mut &[u8]) -> Result<Vec<i32>, ProtocolError> {
        encoders::IntArrays::decode(buf, "int_array")
    }

    #[inline]
    pub fn string_array_encoded_length(strings: &[String]) -> usize {
        encoders::StringArrays::encoded_length(strings)
    }

    #[inline]
    pub fn encode_string_array(buf: &mut BytesMut, strings: &[String]) {
        encoders::StringArrays::encode(buf, strings);
    }

    #[inline]
    pub fn decode_string_array(buf: &mut &[u8]) -> Result<Vec<String>, ProtocolError> {
        encoders::StringArrays::decode(buf, "string_array")
    }
}

// ---------------------------------------------------------------------------
// MessageType (exact Apache Celeborn 0.7.0 Message.Type discriminants)
// ---------------------------------------------------------------------------

/// Wire-exact message type byte matching `org.apache.celeborn.common.network.protocol.Message.Type`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i8)]
pub enum MessageType {
    UnknownType = -1,
    ChunkFetchRequest = 0,
    ChunkFetchSuccess = 1,
    ChunkFetchFailure = 2,
    RpcRequest = 3,
    RpcResponse = 4,
    RpcFailure = 5,
    OpenStream = 6,
    StreamHandle = 7,
    OneWayMessage = 9,
    PushData = 11,
    PushMergedData = 12,
    RegionStart = 13,
    RegionFinish = 14,
    PushDataHandShake = 15,
    ReadAddCredit = 16,
    ReadData = 17,
    OpenStreamWithCredit = 18,
    BacklogAnnouncement = 19,
    TransportableError = 20,
    BufferStreamEnd = 21,
    Heartbeat = 22,
    SegmentStart = 23,
    NotifyRequiredSegment = 24,
    SubPartitionReadData = 25,
}

impl MessageType {
    /// Returns the signed wire type ID matching Java `Message.Type.id()`.
    #[inline]
    pub const fn id(self) -> i8 {
        self as i8
    }

    /// Returns the unsigned wire byte (`id as u8`).
    #[inline]
    pub const fn wire_byte(self) -> u8 {
        self as i8 as u8
    }

    /// Decodes a signed wire type ID into a [`MessageType`], mirroring `Message.Type.decode`.
    ///
    /// Rejects `-1` (`UNKNOWN_TYPE`) and all unassigned/gap IDs (`8`, `10`, `< -1`, `> 25`).
    pub const fn from_id(id: i8) -> Result<Self, ProtocolError> {
        match id {
            0 => Ok(Self::ChunkFetchRequest),
            1 => Ok(Self::ChunkFetchSuccess),
            2 => Ok(Self::ChunkFetchFailure),
            3 => Ok(Self::RpcRequest),
            4 => Ok(Self::RpcResponse),
            5 => Ok(Self::RpcFailure),
            6 => Ok(Self::OpenStream),
            7 => Ok(Self::StreamHandle),
            9 => Ok(Self::OneWayMessage),
            11 => Ok(Self::PushData),
            12 => Ok(Self::PushMergedData),
            13 => Ok(Self::RegionStart),
            14 => Ok(Self::RegionFinish),
            15 => Ok(Self::PushDataHandShake),
            16 => Ok(Self::ReadAddCredit),
            17 => Ok(Self::ReadData),
            18 => Ok(Self::OpenStreamWithCredit),
            19 => Ok(Self::BacklogAnnouncement),
            20 => Ok(Self::TransportableError),
            21 => Ok(Self::BufferStreamEnd),
            22 => Ok(Self::Heartbeat),
            23 => Ok(Self::SegmentStart),
            24 => Ok(Self::NotifyRequiredSegment),
            25 => Ok(Self::SubPartitionReadData),
            -1 => Err(ProtocolError::UserTypeCannotBeDecoded),
            other => Err(ProtocolError::UnknownMessageType(other)),
        }
    }

    /// Reads 1 byte from `buf` and decodes it as a [`MessageType`].
    pub fn decode(buf: &mut &[u8]) -> Result<Self, ProtocolError> {
        let id = encoders::read_i8(buf)?;
        Self::from_id(id)
    }

    /// Returns `true` if frames of this type may carry a non-empty payload body (`body_size > 0`).
    #[inline]
    pub const fn has_body(self) -> bool {
        matches!(
            self,
            Self::ChunkFetchSuccess
                | Self::RpcRequest
                | Self::RpcResponse
                | Self::OneWayMessage
                | Self::PushData
                | Self::PushMergedData
                | Self::ReadData
                | Self::SubPartitionReadData
        )
    }

    /// Returns `true` for server-to-client response message types (`ResponseMessage` subclasses).
    #[inline]
    pub const fn is_response(self) -> bool {
        matches!(
            self,
            Self::ChunkFetchSuccess
                | Self::ChunkFetchFailure
                | Self::RpcResponse
                | Self::RpcFailure
        )
    }

    /// Returns `true` for request/data-stream message types (`RequestMessage` subclasses).
    #[inline]
    pub const fn is_request(self) -> bool {
        !self.is_response() && !matches!(self, Self::UnknownType)
    }
}

impl Encodable for MessageType {
    #[inline]
    fn encoded_length(&self) -> usize {
        1
    }

    #[inline]
    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u8(self.wire_byte());
    }
}

impl TryFrom<i8> for MessageType {
    type Error = ProtocolError;

    #[inline]
    fn try_from(value: i8) -> Result<Self, Self::Error> {
        Self::from_id(value)
    }
}

impl TryFrom<u8> for MessageType {
    type Error = ProtocolError;

    #[inline]
    fn try_from(value: u8) -> Result<Self, Self::Error> {
        Self::from_id(value as i8)
    }
}

impl fmt::Display for MessageType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

// ---------------------------------------------------------------------------
// StreamChunkSlice & Concrete Message Types
// ---------------------------------------------------------------------------

/// Encapsulates a request for a particular byte range within a chunk of an open stream.
///
/// Mirrors `org.apache.celeborn.common.network.protocol.StreamChunkSlice`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct StreamChunkSlice {
    pub stream_id: i64,
    pub chunk_index: i32,
    /// Byte offset from the beginning of the chunk.
    pub offset: i32,
    /// Maximum number of bytes to read (`i32::MAX` means the entire chunk).
    pub len: i32,
}

impl StreamChunkSlice {
    /// Fixed wire size of `StreamChunkSlice`: `8 + 4 + 4 + 4 = 20` bytes.
    pub const ENCODED_LENGTH: usize = 20;

    /// Creates a `StreamChunkSlice` covering the entire chunk (`offset = 0`, `len = i32::MAX`).
    #[inline]
    pub const fn new(stream_id: i64, chunk_index: i32) -> Self {
        Self {
            stream_id,
            chunk_index,
            offset: 0,
            len: i32::MAX,
        }
    }

    /// Creates a `StreamChunkSlice` with an explicit byte `[offset, offset + len)` sub-range.
    #[inline]
    pub const fn with_range(stream_id: i64, chunk_index: i32, offset: i32, len: i32) -> Self {
        Self {
            stream_id,
            chunk_index,
            offset,
            len,
        }
    }

    /// Decodes a 20-byte big-endian `StreamChunkSlice` from `buf`.
    pub fn decode(buf: &mut &[u8]) -> Result<Self, ProtocolError> {
        if buf.len() < Self::ENCODED_LENGTH {
            return Err(ProtocolError::TruncatedMessage {
                expected: Self::ENCODED_LENGTH,
                remaining: buf.len(),
            });
        }
        let stream_id = encoders::read_i64(buf)?;
        let chunk_index = encoders::read_i32(buf)?;
        let offset = encoders::read_i32(buf)?;
        let len = encoders::read_i32(buf)?;
        Ok(Self {
            stream_id,
            chunk_index,
            offset,
            len,
        })
    }

    /// Converts to protobuf `PbStreamChunkSlice`.
    #[inline]
    pub fn to_proto(self) -> PbStreamChunkSlice {
        PbStreamChunkSlice {
            stream_id: self.stream_id,
            chunk_index: self.chunk_index,
            offset: self.offset,
            len: self.len,
        }
    }

    /// Converts from protobuf `PbStreamChunkSlice`.
    #[inline]
    pub fn from_proto(pb: &PbStreamChunkSlice) -> Self {
        Self {
            stream_id: pb.stream_id,
            chunk_index: pb.chunk_index,
            offset: pb.offset,
            len: pb.len,
        }
    }
}

impl Encodable for StreamChunkSlice {
    #[inline]
    fn encoded_length(&self) -> usize {
        Self::ENCODED_LENGTH
    }

    #[inline]
    fn encode(&self, buf: &mut BytesMut) {
        buf.put_i64(self.stream_id);
        buf.put_i32(self.chunk_index);
        buf.put_i32(self.offset);
        buf.put_i32(self.len);
    }
}

impl fmt::Display for StreamChunkSlice {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "StreamChunkSlice[streamId={},chunkIndex={},offset={},len={}]",
            self.stream_id, self.chunk_index, self.offset, self.len
        )
    }
}

/// Non-I/O structural equality helper for [`ManagedBuffer`], mirroring Java's buffer equality.
fn managed_buffer_eq(a: &ManagedBuffer, b: &ManagedBuffer) -> bool {
    match (a, b) {
        (ManagedBuffer::FileSegment(fa), ManagedBuffer::FileSegment(fb)) => fa == fb,
        (ManagedBuffer::FileSegment(_), _) | (_, ManagedBuffer::FileSegment(_)) => false,
        (ManagedBuffer::Netty(na), ManagedBuffer::Netty(nb)) => na == nb,
        (ManagedBuffer::Nio(na), ManagedBuffer::Nio(nb)) => na == nb,
        _ => a.size() == b.size() && a.to_bytes().ok() == b.to_bytes().ok(),
    }
}

/// Request to fetch a chunk (legacy binary type `0`, deprecated in favor of `PbChunkFetchRequest`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ChunkFetchRequest {
    pub stream_chunk_slice: StreamChunkSlice,
}

impl ChunkFetchRequest {
    #[inline]
    pub const fn new(stream_chunk_slice: StreamChunkSlice) -> Self {
        Self { stream_chunk_slice }
    }

    #[inline]
    pub const fn msg_type(&self) -> MessageType {
        MessageType::ChunkFetchRequest
    }

    pub fn decode(buf: &mut &[u8]) -> Result<Self, ProtocolError> {
        Ok(Self {
            stream_chunk_slice: StreamChunkSlice::decode(buf)?,
        })
    }
}

impl Encodable for ChunkFetchRequest {
    #[inline]
    fn encoded_length(&self) -> usize {
        self.stream_chunk_slice.encoded_length()
    }

    #[inline]
    fn encode(&self, buf: &mut BytesMut) {
        self.stream_chunk_slice.encode(buf);
    }
}

impl fmt::Display for ChunkFetchRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ChunkFetchRequest[streamChunkId={}]",
            self.stream_chunk_slice
        )
    }
}

/// Response to a chunk fetch request containing the requested slice bytes as body (type `1`).
#[derive(Debug, Clone)]
pub struct ChunkFetchSuccess {
    pub stream_chunk_slice: StreamChunkSlice,
    pub body: ManagedBuffer,
}

impl ChunkFetchSuccess {
    #[inline]
    pub fn new(stream_chunk_slice: StreamChunkSlice, body: ManagedBuffer) -> Self {
        Self {
            stream_chunk_slice,
            body,
        }
    }

    #[inline]
    pub const fn msg_type(&self) -> MessageType {
        MessageType::ChunkFetchSuccess
    }

    #[inline]
    pub fn body(&self) -> &ManagedBuffer {
        &self.body
    }

    /// Creates the matching [`ChunkFetchFailure`] when body preparation fails during encoding.
    #[inline]
    pub fn create_failure_response(&self, error: impl Into<String>) -> ChunkFetchFailure {
        ChunkFetchFailure::new(self.stream_chunk_slice, error)
    }

    pub fn decode_with_body(
        header: &mut &[u8],
        body: Bytes,
        decode_body: bool,
    ) -> Result<Self, ProtocolError> {
        let stream_chunk_slice = StreamChunkSlice::decode(header)?;
        let managed = if decode_body {
            ManagedBuffer::Netty(NettyManagedBuffer::new(body))
        } else {
            ManagedBuffer::empty()
        };
        Ok(Self {
            stream_chunk_slice,
            body: managed,
        })
    }
}

impl PartialEq for ChunkFetchSuccess {
    fn eq(&self, other: &Self) -> bool {
        self.stream_chunk_slice == other.stream_chunk_slice
            && managed_buffer_eq(&self.body, &other.body)
    }
}

impl Eq for ChunkFetchSuccess {}

impl Encodable for ChunkFetchSuccess {
    #[inline]
    fn encoded_length(&self) -> usize {
        self.stream_chunk_slice.encoded_length()
    }

    #[inline]
    fn encode(&self, buf: &mut BytesMut) {
        self.stream_chunk_slice.encode(buf);
    }
}

impl fmt::Display for ChunkFetchSuccess {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ChunkFetchSuccess[streamChunkId={},body={}]",
            self.stream_chunk_slice, self.body
        )
    }
}

/// Failure response to a chunk fetch request (type `2`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ChunkFetchFailure {
    pub stream_chunk_slice: StreamChunkSlice,
    pub error_string: String,
}

impl ChunkFetchFailure {
    #[inline]
    pub fn new(stream_chunk_slice: StreamChunkSlice, error_string: impl Into<String>) -> Self {
        Self {
            stream_chunk_slice,
            error_string: error_string.into(),
        }
    }

    #[inline]
    pub const fn msg_type(&self) -> MessageType {
        MessageType::ChunkFetchFailure
    }

    pub fn decode(buf: &mut &[u8]) -> Result<Self, ProtocolError> {
        let stream_chunk_slice = StreamChunkSlice::decode(buf)?;
        let error_string = encoders::Strings::decode(buf, "ChunkFetchFailure.errorString")?;
        Ok(Self {
            stream_chunk_slice,
            error_string,
        })
    }
}

impl Encodable for ChunkFetchFailure {
    #[inline]
    fn encoded_length(&self) -> usize {
        self.stream_chunk_slice.encoded_length()
            + encoders::Strings::encoded_length(&self.error_string)
    }

    #[inline]
    fn encode(&self, buf: &mut BytesMut) {
        self.stream_chunk_slice.encode(buf);
        encoders::Strings::encode(buf, &self.error_string);
    }
}

impl fmt::Display for ChunkFetchFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ChunkFetchFailure[streamChunkId={},errorString={}]",
            self.stream_chunk_slice, self.error_string
        )
    }
}

/// Generic request-response RPC frame (type `3`).
#[derive(Debug, Clone)]
pub struct RpcRequest {
    pub request_id: i64,
    pub body: ManagedBuffer,
}

impl RpcRequest {
    /// Wire header size: `request_id (8) + compat_body_size (4) = 12`.
    pub const ENCODED_LENGTH: usize = 12;

    #[inline]
    pub fn new(request_id: i64, body: ManagedBuffer) -> Self {
        Self { request_id, body }
    }

    #[inline]
    pub const fn msg_type(&self) -> MessageType {
        MessageType::RpcRequest
    }

    #[inline]
    pub fn body(&self) -> &ManagedBuffer {
        &self.body
    }

    pub fn decode_with_body(
        header: &mut &[u8],
        body: Bytes,
        decode_body: bool,
    ) -> Result<Self, ProtocolError> {
        let request_id = encoders::read_i64(header)?;
        // Backwards-compatibility integer field ignored on decode (body length comes from header).
        let _compat_body_len = encoders::read_i32(header)?;
        let managed = if decode_body {
            ManagedBuffer::Netty(NettyManagedBuffer::new(body))
        } else {
            ManagedBuffer::empty()
        };
        Ok(Self {
            request_id,
            body: managed,
        })
    }
}

impl PartialEq for RpcRequest {
    fn eq(&self, other: &Self) -> bool {
        self.request_id == other.request_id && managed_buffer_eq(&self.body, &other.body)
    }
}

impl Eq for RpcRequest {}

impl Encodable for RpcRequest {
    #[inline]
    fn encoded_length(&self) -> usize {
        Self::ENCODED_LENGTH
    }

    #[inline]
    fn encode(&self, buf: &mut BytesMut) {
        buf.put_i64(self.request_id);
        debug_assert!(self.body.size() <= i32::MAX as u64);
        buf.put_i32(self.body.size() as i32);
    }
}

impl fmt::Display for RpcRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "RpcRequest[requestId={},body={}]",
            self.request_id, self.body
        )
    }
}

/// Successful response to an [`RpcRequest`] (type `4`).
#[derive(Debug, Clone)]
pub struct RpcResponse {
    pub request_id: i64,
    pub body: ManagedBuffer,
}

impl RpcResponse {
    /// Wire header size: `request_id (8) + compat_body_size (4) = 12`.
    pub const ENCODED_LENGTH: usize = 12;

    #[inline]
    pub fn new(request_id: i64, body: ManagedBuffer) -> Self {
        Self { request_id, body }
    }

    #[inline]
    pub const fn msg_type(&self) -> MessageType {
        MessageType::RpcResponse
    }

    #[inline]
    pub fn body(&self) -> &ManagedBuffer {
        &self.body
    }

    /// Creates the matching [`RpcFailure`] when body preparation fails during encoding.
    #[inline]
    pub fn create_failure_response(&self, error: impl Into<String>) -> RpcFailure {
        RpcFailure::new(self.request_id, error)
    }

    pub fn decode_with_body(
        header: &mut &[u8],
        body: Bytes,
        decode_body: bool,
    ) -> Result<Self, ProtocolError> {
        let request_id = encoders::read_i64(header)?;
        let _compat_body_len = encoders::read_i32(header)?;
        let managed = if decode_body {
            ManagedBuffer::Netty(NettyManagedBuffer::new(body))
        } else {
            ManagedBuffer::empty()
        };
        Ok(Self {
            request_id,
            body: managed,
        })
    }
}

impl PartialEq for RpcResponse {
    fn eq(&self, other: &Self) -> bool {
        self.request_id == other.request_id && managed_buffer_eq(&self.body, &other.body)
    }
}

impl Eq for RpcResponse {}

impl Encodable for RpcResponse {
    #[inline]
    fn encoded_length(&self) -> usize {
        Self::ENCODED_LENGTH
    }

    #[inline]
    fn encode(&self, buf: &mut BytesMut) {
        buf.put_i64(self.request_id);
        debug_assert!(self.body.size() <= i32::MAX as u64);
        buf.put_i32(self.body.size() as i32);
    }
}

impl fmt::Display for RpcResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "RpcResponse[requestId={},body={}]",
            self.request_id, self.body
        )
    }
}

/// Failure response to an [`RpcRequest`] (type `5`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RpcFailure {
    pub request_id: i64,
    pub error_string: String,
}

impl RpcFailure {
    #[inline]
    pub fn new(request_id: i64, error_string: impl Into<String>) -> Self {
        Self {
            request_id,
            error_string: error_string.into(),
        }
    }

    #[inline]
    pub const fn msg_type(&self) -> MessageType {
        MessageType::RpcFailure
    }

    pub fn decode(buf: &mut &[u8]) -> Result<Self, ProtocolError> {
        let request_id = encoders::read_i64(buf)?;
        let error_string = encoders::Strings::decode(buf, "RpcFailure.errorString")?;
        Ok(Self {
            request_id,
            error_string,
        })
    }
}

impl Encodable for RpcFailure {
    #[inline]
    fn encoded_length(&self) -> usize {
        8 + encoders::Strings::encoded_length(&self.error_string)
    }

    #[inline]
    fn encode(&self, buf: &mut BytesMut) {
        buf.put_i64(self.request_id);
        encoders::Strings::encode(buf, &self.error_string);
    }
}

impl fmt::Display for RpcFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "RpcFailure[requestId={},errorString={}]",
            self.request_id, self.error_string
        )
    }
}

/// Legacy binary open-stream request (type `6`, deprecated in favor of `PbOpenStream`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct OpenStream {
    pub shuffle_key: Bytes,
    pub file_name: Bytes,
    pub start_map_index: i32,
    pub end_map_index: i32,
}

impl OpenStream {
    #[inline]
    pub fn new(
        shuffle_key: impl AsRef<str>,
        file_name: impl AsRef<str>,
        start_map_index: i32,
        end_map_index: i32,
    ) -> Self {
        Self {
            shuffle_key: Bytes::copy_from_slice(shuffle_key.as_ref().as_bytes()),
            file_name: Bytes::copy_from_slice(file_name.as_ref().as_bytes()),
            start_map_index,
            end_map_index,
        }
    }

    #[inline]
    pub fn from_bytes(
        shuffle_key: Bytes,
        file_name: Bytes,
        start_map_index: i32,
        end_map_index: i32,
    ) -> Self {
        Self {
            shuffle_key,
            file_name,
            start_map_index,
            end_map_index,
        }
    }

    #[inline]
    pub const fn msg_type(&self) -> MessageType {
        MessageType::OpenStream
    }

    #[inline]
    pub fn shuffle_key_str(&self) -> Cow<'_, str> {
        String::from_utf8_lossy(&self.shuffle_key)
    }

    #[inline]
    pub fn file_name_str(&self) -> Cow<'_, str> {
        String::from_utf8_lossy(&self.file_name)
    }

    pub fn decode(buf: &mut &[u8]) -> Result<Self, ProtocolError> {
        let shuffle_key = encoders::ByteArrays::decode(buf, "OpenStream.shuffleKey")?;
        let file_name = encoders::ByteArrays::decode(buf, "OpenStream.fileName")?;
        let start_map_index = encoders::read_i32(buf)?;
        let end_map_index = encoders::read_i32(buf)?;
        Ok(Self {
            shuffle_key,
            file_name,
            start_map_index,
            end_map_index,
        })
    }
}

impl Encodable for OpenStream {
    #[inline]
    fn encoded_length(&self) -> usize {
        encoders::ByteArrays::encoded_length(&self.shuffle_key)
            + encoders::ByteArrays::encoded_length(&self.file_name)
            + 8
    }

    #[inline]
    fn encode(&self, buf: &mut BytesMut) {
        encoders::ByteArrays::encode(buf, &self.shuffle_key);
        encoders::ByteArrays::encode(buf, &self.file_name);
        buf.put_i32(self.start_map_index);
        buf.put_i32(self.end_map_index);
    }
}

impl fmt::Display for OpenStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "OpenStream[shuffleKey={},fileName={},startMapIndex={},endMapIndex={}]",
            self.shuffle_key_str(),
            self.file_name_str(),
            self.start_map_index,
            self.end_map_index
        )
    }
}

/// Legacy stream handle frame (type `7`, deprecated in favor of `PbStreamHandler`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct StreamHandle {
    pub stream_id: i64,
    pub num_chunks: i32,
}

impl StreamHandle {
    pub const ENCODED_LENGTH: usize = 12;

    #[inline]
    pub const fn new(stream_id: i64, num_chunks: i32) -> Self {
        Self {
            stream_id,
            num_chunks,
        }
    }

    #[inline]
    pub const fn msg_type(&self) -> MessageType {
        MessageType::StreamHandle
    }

    pub fn decode(buf: &mut &[u8]) -> Result<Self, ProtocolError> {
        let stream_id = encoders::read_i64(buf)?;
        let num_chunks = encoders::read_i32(buf)?;
        Ok(Self {
            stream_id,
            num_chunks,
        })
    }
}

impl Encodable for StreamHandle {
    #[inline]
    fn encoded_length(&self) -> usize {
        Self::ENCODED_LENGTH
    }

    #[inline]
    fn encode(&self, buf: &mut BytesMut) {
        buf.put_i64(self.stream_id);
        buf.put_i32(self.num_chunks);
    }
}

impl fmt::Display for StreamHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "StreamHandle[streamId={},numChunks={}]",
            self.stream_id, self.num_chunks
        )
    }
}

/// One-way fire-and-forget RPC frame (type `9`).
#[derive(Debug, Clone)]
pub struct OneWayMessage {
    pub body: ManagedBuffer,
}

impl OneWayMessage {
    /// Wire header size: `compat_body_size (4)`.
    pub const ENCODED_LENGTH: usize = 4;

    #[inline]
    pub fn new(body: ManagedBuffer) -> Self {
        Self { body }
    }

    #[inline]
    pub const fn msg_type(&self) -> MessageType {
        MessageType::OneWayMessage
    }

    #[inline]
    pub fn body(&self) -> &ManagedBuffer {
        &self.body
    }

    pub fn decode_with_body(
        header: &mut &[u8],
        body: Bytes,
        decode_body: bool,
    ) -> Result<Self, ProtocolError> {
        let _compat_body_len = encoders::read_i32(header)?;
        let managed = if decode_body {
            ManagedBuffer::Netty(NettyManagedBuffer::new(body))
        } else {
            ManagedBuffer::empty()
        };
        Ok(Self { body: managed })
    }
}

impl PartialEq for OneWayMessage {
    fn eq(&self, other: &Self) -> bool {
        managed_buffer_eq(&self.body, &other.body)
    }
}

impl Eq for OneWayMessage {}

impl Encodable for OneWayMessage {
    #[inline]
    fn encoded_length(&self) -> usize {
        Self::ENCODED_LENGTH
    }

    #[inline]
    fn encode(&self, buf: &mut BytesMut) {
        debug_assert!(self.body.size() <= i32::MAX as u64);
        buf.put_i32(self.body.size() as i32);
    }
}

impl fmt::Display for OneWayMessage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "OneWayMessage[body={}]", self.body)
    }
}

/// Single-partition shuffle data push frame (type `11`).
#[derive(Debug, Clone)]
pub struct PushData {
    pub request_id: i64,
    /// `0` for Primary, `1` for Replica (`PartitionLocation.Mode`).
    pub mode: u8,
    pub shuffle_key: String,
    pub partition_unique_id: String,
    pub body: ManagedBuffer,
}

impl PushData {
    #[inline]
    pub fn new(
        mode: u8,
        shuffle_key: impl Into<String>,
        partition_unique_id: impl Into<String>,
        body: ManagedBuffer,
    ) -> Self {
        Self::with_request_id(0, mode, shuffle_key, partition_unique_id, body)
    }

    #[inline]
    pub fn with_request_id(
        request_id: i64,
        mode: u8,
        shuffle_key: impl Into<String>,
        partition_unique_id: impl Into<String>,
        body: ManagedBuffer,
    ) -> Self {
        Self {
            request_id,
            mode,
            shuffle_key: shuffle_key.into(),
            partition_unique_id: partition_unique_id.into(),
            body,
        }
    }

    #[inline]
    pub const fn msg_type(&self) -> MessageType {
        MessageType::PushData
    }

    #[inline]
    pub fn body(&self) -> &ManagedBuffer {
        &self.body
    }

    pub fn decode_with_body(
        header: &mut &[u8],
        body: Bytes,
        decode_body: bool,
    ) -> Result<Self, ProtocolError> {
        let request_id = encoders::read_i64(header)?;
        let mode = encoders::read_u8(header)?;
        let shuffle_key = encoders::Strings::decode(header, "PushData.shuffleKey")?;
        let partition_unique_id = encoders::Strings::decode(header, "PushData.partitionUniqueId")?;
        let managed = if decode_body {
            ManagedBuffer::Netty(NettyManagedBuffer::new(body))
        } else {
            ManagedBuffer::empty()
        };
        Ok(Self {
            request_id,
            mode,
            shuffle_key,
            partition_unique_id,
            body: managed,
        })
    }
}

impl PartialEq for PushData {
    fn eq(&self, other: &Self) -> bool {
        self.request_id == other.request_id
            && self.mode == other.mode
            && self.shuffle_key == other.shuffle_key
            && self.partition_unique_id == other.partition_unique_id
            && managed_buffer_eq(&self.body, &other.body)
    }
}

impl Eq for PushData {}

impl Encodable for PushData {
    #[inline]
    fn encoded_length(&self) -> usize {
        8 + 1
            + encoders::Strings::encoded_length(&self.shuffle_key)
            + encoders::Strings::encoded_length(&self.partition_unique_id)
    }

    #[inline]
    fn encode(&self, buf: &mut BytesMut) {
        buf.put_i64(self.request_id);
        buf.put_u8(self.mode);
        encoders::Strings::encode(buf, &self.shuffle_key);
        encoders::Strings::encode(buf, &self.partition_unique_id);
    }
}

impl fmt::Display for PushData {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "PushData[requestId={},mode={},shuffleKey={},partitionUniqueId={},body size={}]",
            self.request_id,
            self.mode,
            self.shuffle_key,
            self.partition_unique_id,
            self.body.size()
        )
    }
}

/// Multi-partition merged shuffle data push frame (type `12`).
#[derive(Debug, Clone)]
pub struct PushMergedData {
    pub request_id: i64,
    /// `0` for Primary, `1` for Replica (`PartitionLocation.Mode`).
    pub mode: u8,
    pub shuffle_key: String,
    pub partition_unique_ids: Vec<String>,
    pub batch_offsets: Vec<i32>,
    pub body: ManagedBuffer,
}

impl PushMergedData {
    #[inline]
    pub fn new(
        mode: u8,
        shuffle_key: impl Into<String>,
        partition_unique_ids: Vec<String>,
        batch_offsets: Vec<i32>,
        body: ManagedBuffer,
    ) -> Self {
        Self::with_request_id(
            0,
            mode,
            shuffle_key,
            partition_unique_ids,
            batch_offsets,
            body,
        )
    }

    #[inline]
    pub fn with_request_id(
        request_id: i64,
        mode: u8,
        shuffle_key: impl Into<String>,
        partition_unique_ids: Vec<String>,
        batch_offsets: Vec<i32>,
        body: ManagedBuffer,
    ) -> Self {
        Self {
            request_id,
            mode,
            shuffle_key: shuffle_key.into(),
            partition_unique_ids,
            batch_offsets,
            body,
        }
    }

    #[inline]
    pub const fn msg_type(&self) -> MessageType {
        MessageType::PushMergedData
    }

    #[inline]
    pub fn body(&self) -> &ManagedBuffer {
        &self.body
    }

    pub fn decode_with_body(
        header: &mut &[u8],
        body: Bytes,
        decode_body: bool,
    ) -> Result<Self, ProtocolError> {
        let request_id = encoders::read_i64(header)?;
        let mode = encoders::read_u8(header)?;
        let shuffle_key = encoders::Strings::decode(header, "PushMergedData.shuffleKey")?;
        let partition_unique_ids =
            encoders::StringArrays::decode(header, "PushMergedData.partitionUniqueIds")?;
        let batch_offsets = encoders::IntArrays::decode(header, "PushMergedData.batchOffsets")?;
        let managed = if decode_body {
            ManagedBuffer::Netty(NettyManagedBuffer::new(body))
        } else {
            ManagedBuffer::empty()
        };
        Ok(Self {
            request_id,
            mode,
            shuffle_key,
            partition_unique_ids,
            batch_offsets,
            body: managed,
        })
    }
}

impl PartialEq for PushMergedData {
    fn eq(&self, other: &Self) -> bool {
        self.request_id == other.request_id
            && self.mode == other.mode
            && self.shuffle_key == other.shuffle_key
            && self.partition_unique_ids == other.partition_unique_ids
            && self.batch_offsets == other.batch_offsets
            && managed_buffer_eq(&self.body, &other.body)
    }
}

impl Eq for PushMergedData {}

impl Encodable for PushMergedData {
    #[inline]
    fn encoded_length(&self) -> usize {
        8 + 1
            + encoders::Strings::encoded_length(&self.shuffle_key)
            + encoders::StringArrays::encoded_length(&self.partition_unique_ids)
            + encoders::IntArrays::encoded_length(&self.batch_offsets)
    }

    #[inline]
    fn encode(&self, buf: &mut BytesMut) {
        buf.put_i64(self.request_id);
        buf.put_u8(self.mode);
        encoders::Strings::encode(buf, &self.shuffle_key);
        encoders::StringArrays::encode(buf, &self.partition_unique_ids);
        encoders::IntArrays::encode(buf, &self.batch_offsets);
    }
}

impl fmt::Display for PushMergedData {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "PushMergedData[requestId={},mode={},shuffleKey={},partitionIds={:?},batchOffsets={:?},body size={}]",
            self.request_id,
            self.mode,
            self.shuffle_key,
            self.partition_unique_ids,
            self.batch_offsets,
            self.body.size()
        )
    }
}

/// Legacy map-partition region start frame (type `13`, deprecated in favor of `PbRegionStart`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RegionStart {
    pub mode: u8,
    pub shuffle_key: String,
    pub partition_unique_id: String,
    pub attempt_id: i32,
    pub current_region_index: i32,
    pub is_broadcast: bool,
}

impl RegionStart {
    #[inline]
    pub fn new(
        mode: u8,
        shuffle_key: impl Into<String>,
        partition_unique_id: impl Into<String>,
        attempt_id: i32,
        current_region_index: i32,
        is_broadcast: bool,
    ) -> Self {
        Self {
            mode,
            shuffle_key: shuffle_key.into(),
            partition_unique_id: partition_unique_id.into(),
            attempt_id,
            current_region_index,
            is_broadcast,
        }
    }

    #[inline]
    pub const fn msg_type(&self) -> MessageType {
        MessageType::RegionStart
    }

    pub fn decode(buf: &mut &[u8]) -> Result<Self, ProtocolError> {
        let mode = encoders::read_u8(buf)?;
        let shuffle_key = encoders::Strings::decode(buf, "RegionStart.shuffleKey")?;
        let partition_unique_id = encoders::Strings::decode(buf, "RegionStart.partitionUniqueId")?;
        let attempt_id = encoders::read_i32(buf)?;
        let current_region_index = encoders::read_i32(buf)?;
        let is_broadcast = encoders::read_bool(buf)?;
        Ok(Self {
            mode,
            shuffle_key,
            partition_unique_id,
            attempt_id,
            current_region_index,
            is_broadcast,
        })
    }
}

impl Encodable for RegionStart {
    #[inline]
    fn encoded_length(&self) -> usize {
        1 + encoders::Strings::encoded_length(&self.shuffle_key)
            + encoders::Strings::encoded_length(&self.partition_unique_id)
            + 4
            + 4
            + 1
    }

    #[inline]
    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u8(self.mode);
        encoders::Strings::encode(buf, &self.shuffle_key);
        encoders::Strings::encode(buf, &self.partition_unique_id);
        buf.put_i32(self.attempt_id);
        buf.put_i32(self.current_region_index);
        buf.put_u8(u8::from(self.is_broadcast));
    }
}

impl fmt::Display for RegionStart {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "RegionStart[mode={},shuffleKey={},partitionUniqueId={},attemptId={},currentRegionIndex={},isBroadcast={}]",
            self.mode,
            self.shuffle_key,
            self.partition_unique_id,
            self.attempt_id,
            self.current_region_index,
            self.is_broadcast
        )
    }
}

/// Legacy map-partition region finish frame (type `14`, deprecated in favor of `PbRegionFinish`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RegionFinish {
    pub mode: u8,
    pub shuffle_key: String,
    pub partition_unique_id: String,
    pub attempt_id: i32,
}

impl RegionFinish {
    #[inline]
    pub fn new(
        mode: u8,
        shuffle_key: impl Into<String>,
        partition_unique_id: impl Into<String>,
        attempt_id: i32,
    ) -> Self {
        Self {
            mode,
            shuffle_key: shuffle_key.into(),
            partition_unique_id: partition_unique_id.into(),
            attempt_id,
        }
    }

    #[inline]
    pub const fn msg_type(&self) -> MessageType {
        MessageType::RegionFinish
    }

    pub fn decode(buf: &mut &[u8]) -> Result<Self, ProtocolError> {
        let mode = encoders::read_u8(buf)?;
        let shuffle_key = encoders::Strings::decode(buf, "RegionFinish.shuffleKey")?;
        let partition_unique_id = encoders::Strings::decode(buf, "RegionFinish.partitionUniqueId")?;
        let attempt_id = encoders::read_i32(buf)?;
        Ok(Self {
            mode,
            shuffle_key,
            partition_unique_id,
            attempt_id,
        })
    }
}

impl Encodable for RegionFinish {
    #[inline]
    fn encoded_length(&self) -> usize {
        1 + encoders::Strings::encoded_length(&self.shuffle_key)
            + encoders::Strings::encoded_length(&self.partition_unique_id)
            + 4
    }

    #[inline]
    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u8(self.mode);
        encoders::Strings::encode(buf, &self.shuffle_key);
        encoders::Strings::encode(buf, &self.partition_unique_id);
        buf.put_i32(self.attempt_id);
    }
}

impl fmt::Display for RegionFinish {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "RegionFinish[mode={},shuffleKey={},partitionUniqueId={},attemptId={}]",
            self.mode, self.shuffle_key, self.partition_unique_id, self.attempt_id
        )
    }
}

/// Legacy map-partition push handshake frame (type `15`, deprecated in favor of `PbPushDataHandShake`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PushDataHandShake {
    pub mode: u8,
    pub shuffle_key: String,
    pub partition_unique_id: String,
    pub attempt_id: i32,
    pub num_partitions: i32,
    pub buffer_size: i32,
}

impl PushDataHandShake {
    #[inline]
    pub fn new(
        mode: u8,
        shuffle_key: impl Into<String>,
        partition_unique_id: impl Into<String>,
        attempt_id: i32,
        num_partitions: i32,
        buffer_size: i32,
    ) -> Self {
        Self {
            mode,
            shuffle_key: shuffle_key.into(),
            partition_unique_id: partition_unique_id.into(),
            attempt_id,
            num_partitions,
            buffer_size,
        }
    }

    #[inline]
    pub const fn msg_type(&self) -> MessageType {
        MessageType::PushDataHandShake
    }

    pub fn decode(buf: &mut &[u8]) -> Result<Self, ProtocolError> {
        let mode = encoders::read_u8(buf)?;
        let shuffle_key = encoders::Strings::decode(buf, "PushDataHandShake.shuffleKey")?;
        let partition_unique_id =
            encoders::Strings::decode(buf, "PushDataHandShake.partitionUniqueId")?;
        let attempt_id = encoders::read_i32(buf)?;
        let num_partitions = encoders::read_i32(buf)?;
        let buffer_size = encoders::read_i32(buf)?;
        Ok(Self {
            mode,
            shuffle_key,
            partition_unique_id,
            attempt_id,
            num_partitions,
            buffer_size,
        })
    }
}

impl Encodable for PushDataHandShake {
    #[inline]
    fn encoded_length(&self) -> usize {
        1 + encoders::Strings::encoded_length(&self.shuffle_key)
            + encoders::Strings::encoded_length(&self.partition_unique_id)
            + 12
    }

    #[inline]
    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u8(self.mode);
        encoders::Strings::encode(buf, &self.shuffle_key);
        encoders::Strings::encode(buf, &self.partition_unique_id);
        buf.put_i32(self.attempt_id);
        buf.put_i32(self.num_partitions);
        buf.put_i32(self.buffer_size);
    }
}

impl fmt::Display for PushDataHandShake {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "PushDataHandShake[mode={},shuffleKey={},partitionUniqueId={},attemptId={},numSubPartitions={},bufferSize={}]",
            self.mode,
            self.shuffle_key,
            self.partition_unique_id,
            self.attempt_id,
            self.num_partitions,
            self.buffer_size
        )
    }
}

/// Legacy credit-stream add-credit message (type `16`, deprecated in favor of `PbReadAddCredit`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ReadAddCredit {
    pub stream_id: i64,
    pub credit: i32,
}

impl ReadAddCredit {
    pub const ENCODED_LENGTH: usize = 12;

    #[inline]
    pub const fn new(stream_id: i64, credit: i32) -> Self {
        Self { stream_id, credit }
    }

    #[inline]
    pub const fn msg_type(&self) -> MessageType {
        MessageType::ReadAddCredit
    }

    #[inline]
    pub const fn stream_id(&self) -> i64 {
        self.stream_id
    }

    #[inline]
    pub const fn credit(&self) -> i32 {
        self.credit
    }

    pub fn decode(buf: &mut &[u8]) -> Result<Self, ProtocolError> {
        let stream_id = encoders::read_i64(buf)?;
        let credit = encoders::read_i32(buf)?;
        Ok(Self { stream_id, credit })
    }
}

impl Encodable for ReadAddCredit {
    #[inline]
    fn encoded_length(&self) -> usize {
        Self::ENCODED_LENGTH
    }

    #[inline]
    fn encode(&self, buf: &mut BytesMut) {
        buf.put_i64(self.stream_id);
        buf.put_i32(self.credit);
    }
}

impl fmt::Display for ReadAddCredit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ReadAddCredit{{streamId={}, credit={}}}",
            self.stream_id, self.credit
        )
    }
}

/// Credit-stream map-partition buffer data frame (type `17`).
#[derive(Debug, Clone)]
pub struct ReadData {
    pub stream_id: i64,
    pub body: ManagedBuffer,
}

impl ReadData {
    pub const ENCODED_LENGTH: usize = 8;

    #[inline]
    pub fn new(stream_id: i64, body: ManagedBuffer) -> Self {
        Self { stream_id, body }
    }

    #[inline]
    pub const fn msg_type(&self) -> MessageType {
        MessageType::ReadData
    }

    #[inline]
    pub const fn stream_id(&self) -> i64 {
        self.stream_id
    }

    #[inline]
    pub fn body(&self) -> &ManagedBuffer {
        &self.body
    }

    pub fn decode_with_body(
        header: &mut &[u8],
        body: Bytes,
        decode_body: bool,
    ) -> Result<Self, ProtocolError> {
        let stream_id = encoders::read_i64(header)?;
        let managed = if decode_body {
            ManagedBuffer::Netty(NettyManagedBuffer::new(body))
        } else {
            ManagedBuffer::empty()
        };
        Ok(Self {
            stream_id,
            body: managed,
        })
    }
}

impl PartialEq for ReadData {
    fn eq(&self, other: &Self) -> bool {
        self.stream_id == other.stream_id && managed_buffer_eq(&self.body, &other.body)
    }
}

impl Eq for ReadData {}

impl Encodable for ReadData {
    #[inline]
    fn encoded_length(&self) -> usize {
        Self::ENCODED_LENGTH
    }

    #[inline]
    fn encode(&self, buf: &mut BytesMut) {
        buf.put_i64(self.stream_id);
    }
}

impl fmt::Display for ReadData {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ReadData{{streamId={}}}", self.stream_id)
    }
}

/// Legacy map-partition open-stream-with-credit frame (type `18`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct OpenStreamWithCredit {
    pub shuffle_key: Bytes,
    pub file_name: Bytes,
    pub start_index: i32,
    pub end_index: i32,
    pub initial_credit: i32,
}

impl OpenStreamWithCredit {
    #[inline]
    pub fn new(
        shuffle_key: impl AsRef<str>,
        file_name: impl AsRef<str>,
        start_index: i32,
        end_index: i32,
        initial_credit: i32,
    ) -> Self {
        Self {
            shuffle_key: Bytes::copy_from_slice(shuffle_key.as_ref().as_bytes()),
            file_name: Bytes::copy_from_slice(file_name.as_ref().as_bytes()),
            start_index,
            end_index,
            initial_credit,
        }
    }

    #[inline]
    pub fn from_bytes(
        shuffle_key: Bytes,
        file_name: Bytes,
        start_index: i32,
        end_index: i32,
        initial_credit: i32,
    ) -> Self {
        Self {
            shuffle_key,
            file_name,
            start_index,
            end_index,
            initial_credit,
        }
    }

    #[inline]
    pub const fn msg_type(&self) -> MessageType {
        MessageType::OpenStreamWithCredit
    }

    #[inline]
    pub fn shuffle_key_str(&self) -> Cow<'_, str> {
        String::from_utf8_lossy(&self.shuffle_key)
    }

    #[inline]
    pub fn file_name_str(&self) -> Cow<'_, str> {
        String::from_utf8_lossy(&self.file_name)
    }

    pub fn decode(buf: &mut &[u8]) -> Result<Self, ProtocolError> {
        let shuffle_key = encoders::ByteArrays::decode(buf, "OpenStreamWithCredit.shuffleKey")?;
        let file_name = encoders::ByteArrays::decode(buf, "OpenStreamWithCredit.fileName")?;
        let start_index = encoders::read_i32(buf)?;
        let end_index = encoders::read_i32(buf)?;
        let initial_credit = encoders::read_i32(buf)?;
        Ok(Self {
            shuffle_key,
            file_name,
            start_index,
            end_index,
            initial_credit,
        })
    }
}

impl Encodable for OpenStreamWithCredit {
    #[inline]
    fn encoded_length(&self) -> usize {
        encoders::ByteArrays::encoded_length(&self.shuffle_key)
            + encoders::ByteArrays::encoded_length(&self.file_name)
            + 12
    }

    #[inline]
    fn encode(&self, buf: &mut BytesMut) {
        encoders::ByteArrays::encode(buf, &self.shuffle_key);
        encoders::ByteArrays::encode(buf, &self.file_name);
        buf.put_i32(self.start_index);
        buf.put_i32(self.end_index);
        buf.put_i32(self.initial_credit);
    }
}

impl fmt::Display for OpenStreamWithCredit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "OpenStreamWithCredit[shuffleKey={},fileName={},startIndex={},endIndex={},initialCredit={}]",
            self.shuffle_key_str(),
            self.file_name_str(),
            self.start_index,
            self.end_index,
            self.initial_credit
        )
    }
}

/// Credit-stream backlog announcement sent to map-partition consumers (type `19`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BacklogAnnouncement {
    pub stream_id: i64,
    pub backlog: i32,
}

impl BacklogAnnouncement {
    pub const ENCODED_LENGTH: usize = 12;

    #[inline]
    pub const fn new(stream_id: i64, backlog: i32) -> Self {
        Self { stream_id, backlog }
    }

    #[inline]
    pub const fn msg_type(&self) -> MessageType {
        MessageType::BacklogAnnouncement
    }

    #[inline]
    pub const fn stream_id(&self) -> i64 {
        self.stream_id
    }

    #[inline]
    pub const fn backlog(&self) -> i32 {
        self.backlog
    }

    pub fn decode(buf: &mut &[u8]) -> Result<Self, ProtocolError> {
        let stream_id = encoders::read_i64(buf)?;
        let backlog = encoders::read_i32(buf)?;
        Ok(Self { stream_id, backlog })
    }

    #[inline]
    pub fn from_proto(pb: &PbBacklogAnnouncement) -> Self {
        Self {
            stream_id: pb.stream_id,
            backlog: pb.backlog,
        }
    }

    #[inline]
    pub fn to_proto(self) -> PbBacklogAnnouncement {
        PbBacklogAnnouncement {
            stream_id: self.stream_id,
            backlog: self.backlog,
        }
    }
}

impl Encodable for BacklogAnnouncement {
    #[inline]
    fn encoded_length(&self) -> usize {
        Self::ENCODED_LENGTH
    }

    #[inline]
    fn encode(&self, buf: &mut BytesMut) {
        buf.put_i64(self.stream_id);
        buf.put_i32(self.backlog);
    }
}

impl fmt::Display for BacklogAnnouncement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "BacklogAnnouncement[streamId={},backlog={}]",
            self.stream_id, self.backlog
        )
    }
}

/// Stream error notification frame (type `20`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TransportableError {
    pub stream_id: i64,
    pub error_message: Bytes,
}

impl TransportableError {
    #[inline]
    pub fn new(stream_id: i64, error_message: impl AsRef<str>) -> Self {
        Self {
            stream_id,
            error_message: Bytes::copy_from_slice(error_message.as_ref().as_bytes()),
        }
    }

    #[inline]
    pub fn from_bytes(stream_id: i64, error_message: Bytes) -> Self {
        Self {
            stream_id,
            error_message,
        }
    }

    #[inline]
    pub const fn msg_type(&self) -> MessageType {
        MessageType::TransportableError
    }

    #[inline]
    pub const fn stream_id(&self) -> i64 {
        self.stream_id
    }

    #[inline]
    pub fn error_message_str(&self) -> Cow<'_, str> {
        String::from_utf8_lossy(&self.error_message)
    }

    pub fn decode(buf: &mut &[u8]) -> Result<Self, ProtocolError> {
        let stream_id = encoders::read_i64(buf)?;
        let error_message = encoders::ByteArrays::decode(buf, "TransportableError.errorMessage")?;
        Ok(Self {
            stream_id,
            error_message,
        })
    }

    #[inline]
    pub fn from_proto(pb: &PbTransportableError) -> Self {
        Self::new(pb.stream_id, &pb.message)
    }
}

impl Encodable for TransportableError {
    #[inline]
    fn encoded_length(&self) -> usize {
        8 + encoders::ByteArrays::encoded_length(&self.error_message)
    }

    #[inline]
    fn encode(&self, buf: &mut BytesMut) {
        buf.put_i64(self.stream_id);
        encoders::ByteArrays::encode(buf, &self.error_message);
    }
}

impl fmt::Display for TransportableError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "TransportableError[streamId={},message={}]",
            self.stream_id,
            self.error_message_str()
        )
    }
}

/// Legacy buffer-stream end marker (type `21`, deprecated in favor of `PbBufferStreamEnd`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BufferStreamEnd {
    pub stream_id: i64,
}

impl BufferStreamEnd {
    pub const ENCODED_LENGTH: usize = 8;

    #[inline]
    pub const fn new(stream_id: i64) -> Self {
        Self { stream_id }
    }

    #[inline]
    pub const fn msg_type(&self) -> MessageType {
        MessageType::BufferStreamEnd
    }

    #[inline]
    pub const fn stream_id(&self) -> i64 {
        self.stream_id
    }

    pub fn decode(buf: &mut &[u8]) -> Result<Self, ProtocolError> {
        let stream_id = encoders::read_i64(buf)?;
        Ok(Self { stream_id })
    }

    #[inline]
    pub fn from_proto(pb: &PbBufferStreamEnd) -> Self {
        Self {
            stream_id: pb.stream_id,
        }
    }
}

impl Encodable for BufferStreamEnd {
    #[inline]
    fn encoded_length(&self) -> usize {
        Self::ENCODED_LENGTH
    }

    #[inline]
    fn encode(&self, buf: &mut BytesMut) {
        buf.put_i64(self.stream_id);
    }
}

impl fmt::Display for BufferStreamEnd {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "BufferStreamEnd[streamId={}]", self.stream_id)
    }
}

/// Transport channel keepalive heartbeat frame (type `22`, single 0x00 payload byte).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct Heartbeat;

impl Heartbeat {
    pub const ENCODED_LENGTH: usize = 1;

    #[inline]
    pub const fn msg_type(&self) -> MessageType {
        MessageType::Heartbeat
    }

    pub fn decode(buf: &mut &[u8]) -> Result<Self, ProtocolError> {
        let _padding = encoders::read_u8(buf)?;
        Ok(Self)
    }
}

impl Encodable for Heartbeat {
    #[inline]
    fn encoded_length(&self) -> usize {
        Self::ENCODED_LENGTH
    }

    #[inline]
    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u8(0);
    }
}

impl fmt::Display for Heartbeat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Heartbeat")
    }
}

/// Segment-granular map-partition buffer data frame with `sub_partition_id` (type `25`).
#[derive(Debug, Clone)]
pub struct SubPartitionReadData {
    pub stream_id: i64,
    pub sub_partition_id: i32,
    pub body: ManagedBuffer,
}

impl SubPartitionReadData {
    pub const ENCODED_LENGTH: usize = 12;

    #[inline]
    pub fn new(stream_id: i64, sub_partition_id: i32, body: ManagedBuffer) -> Self {
        Self {
            stream_id,
            sub_partition_id,
            body,
        }
    }

    #[inline]
    pub const fn msg_type(&self) -> MessageType {
        MessageType::SubPartitionReadData
    }

    #[inline]
    pub const fn stream_id(&self) -> i64 {
        self.stream_id
    }

    #[inline]
    pub const fn sub_partition_id(&self) -> i32 {
        self.sub_partition_id
    }

    #[inline]
    pub fn body(&self) -> &ManagedBuffer {
        &self.body
    }

    pub fn decode_with_body(
        header: &mut &[u8],
        body: Bytes,
        decode_body: bool,
    ) -> Result<Self, ProtocolError> {
        let stream_id = encoders::read_i64(header)?;
        let sub_partition_id = encoders::read_i32(header)?;
        let managed = if decode_body {
            ManagedBuffer::Netty(NettyManagedBuffer::new(body))
        } else {
            ManagedBuffer::empty()
        };
        Ok(Self {
            stream_id,
            sub_partition_id,
            body: managed,
        })
    }
}

impl PartialEq for SubPartitionReadData {
    fn eq(&self, other: &Self) -> bool {
        self.stream_id == other.stream_id
            && self.sub_partition_id == other.sub_partition_id
            && managed_buffer_eq(&self.body, &other.body)
    }
}

impl Eq for SubPartitionReadData {}

impl Encodable for SubPartitionReadData {
    #[inline]
    fn encoded_length(&self) -> usize {
        Self::ENCODED_LENGTH
    }

    #[inline]
    fn encode(&self, buf: &mut BytesMut) {
        buf.put_i64(self.stream_id);
        buf.put_i32(self.sub_partition_id);
    }
}

impl fmt::Display for SubPartitionReadData {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "SubpartitionReadData{{streamId={}, subPartitionId={}}}",
            self.stream_id, self.sub_partition_id
        )
    }
}

// ---------------------------------------------------------------------------
// RequestMessage, ResponseMessage, Message
// ---------------------------------------------------------------------------

/// Client-initiated requests and server-pushed credit-stream messages (`RequestMessage` hierarchy).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RequestMessage {
    ChunkFetchRequest(ChunkFetchRequest),
    RpcRequest(RpcRequest),
    OpenStream(OpenStream),
    StreamHandle(StreamHandle),
    OneWayMessage(OneWayMessage),
    PushData(PushData),
    PushMergedData(PushMergedData),
    RegionStart(RegionStart),
    RegionFinish(RegionFinish),
    PushDataHandShake(PushDataHandShake),
    ReadAddCredit(ReadAddCredit),
    ReadData(ReadData),
    OpenStreamWithCredit(OpenStreamWithCredit),
    BacklogAnnouncement(BacklogAnnouncement),
    TransportableError(TransportableError),
    BufferStreamEnd(BufferStreamEnd),
    Heartbeat(Heartbeat),
    SubPartitionReadData(SubPartitionReadData),
}

impl RequestMessage {
    #[inline]
    pub const fn msg_type(&self) -> MessageType {
        match self {
            Self::ChunkFetchRequest(_) => MessageType::ChunkFetchRequest,
            Self::RpcRequest(_) => MessageType::RpcRequest,
            Self::OpenStream(_) => MessageType::OpenStream,
            Self::StreamHandle(_) => MessageType::StreamHandle,
            Self::OneWayMessage(_) => MessageType::OneWayMessage,
            Self::PushData(_) => MessageType::PushData,
            Self::PushMergedData(_) => MessageType::PushMergedData,
            Self::RegionStart(_) => MessageType::RegionStart,
            Self::RegionFinish(_) => MessageType::RegionFinish,
            Self::PushDataHandShake(_) => MessageType::PushDataHandShake,
            Self::ReadAddCredit(_) => MessageType::ReadAddCredit,
            Self::ReadData(_) => MessageType::ReadData,
            Self::OpenStreamWithCredit(_) => MessageType::OpenStreamWithCredit,
            Self::BacklogAnnouncement(_) => MessageType::BacklogAnnouncement,
            Self::TransportableError(_) => MessageType::TransportableError,
            Self::BufferStreamEnd(_) => MessageType::BufferStreamEnd,
            Self::Heartbeat(_) => MessageType::Heartbeat,
            Self::SubPartitionReadData(_) => MessageType::SubPartitionReadData,
        }
    }

    #[inline]
    pub fn body(&self) -> Option<&ManagedBuffer> {
        match self {
            Self::RpcRequest(m) => Some(&m.body),
            Self::OneWayMessage(m) => Some(&m.body),
            Self::PushData(m) => Some(&m.body),
            Self::PushMergedData(m) => Some(&m.body),
            Self::ReadData(m) => Some(&m.body),
            Self::SubPartitionReadData(m) => Some(&m.body),
            _ => None,
        }
    }

    #[inline]
    pub fn into_body(self) -> Option<ManagedBuffer> {
        match self {
            Self::RpcRequest(m) => Some(m.body),
            Self::OneWayMessage(m) => Some(m.body),
            Self::PushData(m) => Some(m.body),
            Self::PushMergedData(m) => Some(m.body),
            Self::ReadData(m) => Some(m.body),
            Self::SubPartitionReadData(m) => Some(m.body),
            _ => None,
        }
    }

    pub fn set_body(&mut self, body: ManagedBuffer) -> Result<(), ProtocolError> {
        match self {
            Self::RpcRequest(m) => {
                m.body = body;
                Ok(())
            }
            Self::OneWayMessage(m) => {
                m.body = body;
                Ok(())
            }
            Self::PushData(m) => {
                m.body = body;
                Ok(())
            }
            Self::PushMergedData(m) => {
                m.body = body;
                Ok(())
            }
            Self::ReadData(m) => {
                m.body = body;
                Ok(())
            }
            Self::SubPartitionReadData(m) => {
                m.body = body;
                Ok(())
            }
            other => Err(ProtocolError::MessageHasNoBody(other.msg_type())),
        }
    }
}

impl Encodable for RequestMessage {
    fn encoded_length(&self) -> usize {
        match self {
            Self::ChunkFetchRequest(m) => m.encoded_length(),
            Self::RpcRequest(m) => m.encoded_length(),
            Self::OpenStream(m) => m.encoded_length(),
            Self::StreamHandle(m) => m.encoded_length(),
            Self::OneWayMessage(m) => m.encoded_length(),
            Self::PushData(m) => m.encoded_length(),
            Self::PushMergedData(m) => m.encoded_length(),
            Self::RegionStart(m) => m.encoded_length(),
            Self::RegionFinish(m) => m.encoded_length(),
            Self::PushDataHandShake(m) => m.encoded_length(),
            Self::ReadAddCredit(m) => m.encoded_length(),
            Self::ReadData(m) => m.encoded_length(),
            Self::OpenStreamWithCredit(m) => m.encoded_length(),
            Self::BacklogAnnouncement(m) => m.encoded_length(),
            Self::TransportableError(m) => m.encoded_length(),
            Self::BufferStreamEnd(m) => m.encoded_length(),
            Self::Heartbeat(m) => m.encoded_length(),
            Self::SubPartitionReadData(m) => m.encoded_length(),
        }
    }

    fn encode(&self, buf: &mut BytesMut) {
        match self {
            Self::ChunkFetchRequest(m) => m.encode(buf),
            Self::RpcRequest(m) => m.encode(buf),
            Self::OpenStream(m) => m.encode(buf),
            Self::StreamHandle(m) => m.encode(buf),
            Self::OneWayMessage(m) => m.encode(buf),
            Self::PushData(m) => m.encode(buf),
            Self::PushMergedData(m) => m.encode(buf),
            Self::RegionStart(m) => m.encode(buf),
            Self::RegionFinish(m) => m.encode(buf),
            Self::PushDataHandShake(m) => m.encode(buf),
            Self::ReadAddCredit(m) => m.encode(buf),
            Self::ReadData(m) => m.encode(buf),
            Self::OpenStreamWithCredit(m) => m.encode(buf),
            Self::BacklogAnnouncement(m) => m.encode(buf),
            Self::TransportableError(m) => m.encode(buf),
            Self::BufferStreamEnd(m) => m.encode(buf),
            Self::Heartbeat(m) => m.encode(buf),
            Self::SubPartitionReadData(m) => m.encode(buf),
        }
    }
}

impl fmt::Display for RequestMessage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ChunkFetchRequest(m) => fmt::Display::fmt(m, f),
            Self::RpcRequest(m) => fmt::Display::fmt(m, f),
            Self::OpenStream(m) => fmt::Display::fmt(m, f),
            Self::StreamHandle(m) => fmt::Display::fmt(m, f),
            Self::OneWayMessage(m) => fmt::Display::fmt(m, f),
            Self::PushData(m) => fmt::Display::fmt(m, f),
            Self::PushMergedData(m) => fmt::Display::fmt(m, f),
            Self::RegionStart(m) => fmt::Display::fmt(m, f),
            Self::RegionFinish(m) => fmt::Display::fmt(m, f),
            Self::PushDataHandShake(m) => fmt::Display::fmt(m, f),
            Self::ReadAddCredit(m) => fmt::Display::fmt(m, f),
            Self::ReadData(m) => fmt::Display::fmt(m, f),
            Self::OpenStreamWithCredit(m) => fmt::Display::fmt(m, f),
            Self::BacklogAnnouncement(m) => fmt::Display::fmt(m, f),
            Self::TransportableError(m) => fmt::Display::fmt(m, f),
            Self::BufferStreamEnd(m) => fmt::Display::fmt(m, f),
            Self::Heartbeat(m) => fmt::Display::fmt(m, f),
            Self::SubPartitionReadData(m) => fmt::Display::fmt(m, f),
        }
    }
}

/// Server-to-client response messages (`ResponseMessage` hierarchy).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResponseMessage {
    ChunkFetchSuccess(ChunkFetchSuccess),
    ChunkFetchFailure(ChunkFetchFailure),
    RpcResponse(RpcResponse),
    RpcFailure(RpcFailure),
}

impl ResponseMessage {
    #[inline]
    pub const fn msg_type(&self) -> MessageType {
        match self {
            Self::ChunkFetchSuccess(_) => MessageType::ChunkFetchSuccess,
            Self::ChunkFetchFailure(_) => MessageType::ChunkFetchFailure,
            Self::RpcResponse(_) => MessageType::RpcResponse,
            Self::RpcFailure(_) => MessageType::RpcFailure,
        }
    }

    #[inline]
    pub fn body(&self) -> Option<&ManagedBuffer> {
        match self {
            Self::ChunkFetchSuccess(m) => Some(&m.body),
            Self::RpcResponse(m) => Some(&m.body),
            Self::ChunkFetchFailure(_) | Self::RpcFailure(_) => None,
        }
    }

    #[inline]
    pub fn into_body(self) -> Option<ManagedBuffer> {
        match self {
            Self::ChunkFetchSuccess(m) => Some(m.body),
            Self::RpcResponse(m) => Some(m.body),
            Self::ChunkFetchFailure(_) | Self::RpcFailure(_) => None,
        }
    }

    pub fn set_body(&mut self, body: ManagedBuffer) -> Result<(), ProtocolError> {
        match self {
            Self::ChunkFetchSuccess(m) => {
                m.body = body;
                Ok(())
            }
            Self::RpcResponse(m) => {
                m.body = body;
                Ok(())
            }
            other => Err(ProtocolError::MessageHasNoBody(other.msg_type())),
        }
    }

    /// Converts a success response into its corresponding wire failure response when payload
    /// preparation fails before writing to the socket.
    ///
    /// Mirrors `ResponseMessage.createFailureResponse(String)`.
    pub fn create_failure_response(
        &self,
        error: impl Into<String>,
    ) -> Result<ResponseMessage, ProtocolError> {
        match self {
            Self::ChunkFetchSuccess(m) => {
                Ok(Self::ChunkFetchFailure(m.create_failure_response(error)))
            }
            Self::RpcResponse(m) => Ok(Self::RpcFailure(m.create_failure_response(error))),
            other => Err(ProtocolError::UnsupportedFailureResponse(other.msg_type())),
        }
    }
}

impl Encodable for ResponseMessage {
    fn encoded_length(&self) -> usize {
        match self {
            Self::ChunkFetchSuccess(m) => m.encoded_length(),
            Self::ChunkFetchFailure(m) => m.encoded_length(),
            Self::RpcResponse(m) => m.encoded_length(),
            Self::RpcFailure(m) => m.encoded_length(),
        }
    }

    fn encode(&self, buf: &mut BytesMut) {
        match self {
            Self::ChunkFetchSuccess(m) => m.encode(buf),
            Self::ChunkFetchFailure(m) => m.encode(buf),
            Self::RpcResponse(m) => m.encode(buf),
            Self::RpcFailure(m) => m.encode(buf),
        }
    }
}

impl fmt::Display for ResponseMessage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ChunkFetchSuccess(m) => fmt::Display::fmt(m, f),
            Self::ChunkFetchFailure(m) => fmt::Display::fmt(m, f),
            Self::RpcResponse(m) => fmt::Display::fmt(m, f),
            Self::RpcFailure(m) => fmt::Display::fmt(m, f),
        }
    }
}

/// Top-level transmittable wire message (`org.apache.celeborn.common.network.protocol.Message`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Message {
    Request(RequestMessage),
    Response(ResponseMessage),
}

impl Message {
    /// Returns the wire [`MessageType`] discriminant.
    #[inline]
    pub const fn msg_type(&self) -> MessageType {
        match self {
            Self::Request(r) => r.msg_type(),
            Self::Response(r) => r.msg_type(),
        }
    }

    /// Returns the optional [`ManagedBuffer`] body carried by this message.
    #[inline]
    pub fn body(&self) -> Option<&ManagedBuffer> {
        match self {
            Self::Request(r) => r.body(),
            Self::Response(r) => r.body(),
        }
    }

    /// Consumes this message and returns its optional [`ManagedBuffer`] body.
    #[inline]
    pub fn into_body(self) -> Option<ManagedBuffer> {
        match self {
            Self::Request(r) => r.into_body(),
            Self::Response(r) => r.into_body(),
        }
    }

    /// Replaces the payload body on message types that support one.
    pub fn set_body(&mut self, body: ManagedBuffer) -> Result<(), ProtocolError> {
        match self {
            Self::Request(r) => r.set_body(body),
            Self::Response(r) => r.set_body(body),
        }
    }

    /// Mirrors `Message.needCopyOut()` (always `false` in Celeborn 0.7.0).
    #[inline]
    pub const fn need_copy_out(&self) -> bool {
        false
    }

    #[inline]
    pub const fn is_request(&self) -> bool {
        matches!(self, Self::Request(_))
    }

    #[inline]
    pub const fn is_response(&self) -> bool {
        matches!(self, Self::Response(_))
    }

    #[inline]
    pub fn as_request(&self) -> Option<&RequestMessage> {
        match self {
            Self::Request(r) => Some(r),
            Self::Response(_) => None,
        }
    }

    #[inline]
    pub fn as_response(&self) -> Option<&ResponseMessage> {
        match self {
            Self::Response(r) => Some(r),
            Self::Request(_) => None,
        }
    }

    /// Serializes `[type_byte][encoded_message]` (without the 9-byte frame header or body),
    /// mirroring `Message.toByteBuffer()`.
    pub fn to_byte_buffer(&self) -> Bytes {
        let len = self.encoded_length();
        let mut buf = BytesMut::with_capacity(1 + len);
        self.msg_type().encode(&mut buf);
        self.encode(&mut buf);
        debug_assert_eq!(buf.len(), 1 + len);
        buf.freeze()
    }

    /// Decodes a standalone `[type_byte][encoded_message(+body)]` buffer, mirroring
    /// `Message.decode(ByteBuffer)`.
    pub fn decode_from_byte_buffer(raw: Bytes) -> Result<Self, ProtocolError> {
        if raw.is_empty() {
            return Err(ProtocolError::TruncatedMessage {
                expected: 1,
                remaining: 0,
            });
        }
        let msg_type = MessageType::from_id(raw[0] as i8)?;
        Self::decode(msg_type, raw.slice(1..))
    }

    /// Decodes a message from a single contiguous `payload` buffer (`header + body`),
    /// mirroring `Message.decode(Type, ByteBuf)`.
    pub fn decode(msg_type: MessageType, payload: Bytes) -> Result<Self, ProtocolError> {
        Self::decode_with_body_flag(msg_type, payload, true)
    }

    /// Decodes a message from a contiguous `payload` buffer with explicit `decode_body` control,
    /// mirroring `Message.decode(Type, ByteBuf, boolean)`.
    pub fn decode_with_body_flag(
        msg_type: MessageType,
        payload: Bytes,
        decode_body: bool,
    ) -> Result<Self, ProtocolError> {
        let total = payload.len();
        let mut slice: &[u8] = &payload;
        let msg = decode_from_contiguous(msg_type, &mut slice, &payload, total, decode_body)?;
        if !msg_type.has_body() && !slice.is_empty() {
            return Err(ProtocolError::TrailingHeaderBytes {
                msg_type,
                trailing: slice.len(),
            });
        }
        Ok(msg)
    }

    /// Decodes a message from pre-split `(header_bytes, body_bytes)` produced by the 9-byte
    /// frame header, enforcing that `header_bytes` is consumed completely without trailing bytes.
    pub fn decode_parts(
        msg_type: MessageType,
        header_bytes: Bytes,
        body_bytes: Bytes,
        decode_body: bool,
    ) -> Result<Self, ProtocolError> {
        if !body_bytes.is_empty() && !msg_type.has_body() {
            let body_size = i32::try_from(body_bytes.len()).unwrap_or(i32::MAX);
            return Err(ProtocolError::UnexpectedBody {
                msg_type,
                body_size,
            });
        }

        let mut slice: &[u8] = &header_bytes;
        let msg = match msg_type {
            MessageType::ChunkFetchRequest => Self::Request(RequestMessage::ChunkFetchRequest(
                ChunkFetchRequest::decode(&mut slice)?,
            )),
            MessageType::ChunkFetchSuccess => Self::Response(ResponseMessage::ChunkFetchSuccess(
                ChunkFetchSuccess::decode_with_body(&mut slice, body_bytes, decode_body)?,
            )),
            MessageType::ChunkFetchFailure => Self::Response(ResponseMessage::ChunkFetchFailure(
                ChunkFetchFailure::decode(&mut slice)?,
            )),
            MessageType::RpcRequest => Self::Request(RequestMessage::RpcRequest(
                RpcRequest::decode_with_body(&mut slice, body_bytes, decode_body)?,
            )),
            MessageType::RpcResponse => Self::Response(ResponseMessage::RpcResponse(
                RpcResponse::decode_with_body(&mut slice, body_bytes, decode_body)?,
            )),
            MessageType::RpcFailure => {
                Self::Response(ResponseMessage::RpcFailure(RpcFailure::decode(&mut slice)?))
            }
            MessageType::OpenStream => {
                Self::Request(RequestMessage::OpenStream(OpenStream::decode(&mut slice)?))
            }
            MessageType::StreamHandle => Self::Request(RequestMessage::StreamHandle(
                StreamHandle::decode(&mut slice)?,
            )),
            MessageType::OneWayMessage => Self::Request(RequestMessage::OneWayMessage(
                OneWayMessage::decode_with_body(&mut slice, body_bytes, decode_body)?,
            )),
            MessageType::PushData => Self::Request(RequestMessage::PushData(
                PushData::decode_with_body(&mut slice, body_bytes, decode_body)?,
            )),
            MessageType::PushMergedData => Self::Request(RequestMessage::PushMergedData(
                PushMergedData::decode_with_body(&mut slice, body_bytes, decode_body)?,
            )),
            MessageType::RegionStart => Self::Request(RequestMessage::RegionStart(
                RegionStart::decode(&mut slice)?,
            )),
            MessageType::RegionFinish => Self::Request(RequestMessage::RegionFinish(
                RegionFinish::decode(&mut slice)?,
            )),
            MessageType::PushDataHandShake => Self::Request(RequestMessage::PushDataHandShake(
                PushDataHandShake::decode(&mut slice)?,
            )),
            MessageType::ReadAddCredit => Self::Request(RequestMessage::ReadAddCredit(
                ReadAddCredit::decode(&mut slice)?,
            )),
            MessageType::ReadData => Self::Request(RequestMessage::ReadData(
                ReadData::decode_with_body(&mut slice, body_bytes, decode_body)?,
            )),
            MessageType::OpenStreamWithCredit => Self::Request(
                RequestMessage::OpenStreamWithCredit(OpenStreamWithCredit::decode(&mut slice)?),
            ),
            MessageType::BacklogAnnouncement => Self::Request(RequestMessage::BacklogAnnouncement(
                BacklogAnnouncement::decode(&mut slice)?,
            )),
            MessageType::TransportableError => Self::Request(RequestMessage::TransportableError(
                TransportableError::decode(&mut slice)?,
            )),
            MessageType::BufferStreamEnd => Self::Request(RequestMessage::BufferStreamEnd(
                BufferStreamEnd::decode(&mut slice)?,
            )),
            MessageType::Heartbeat => {
                Self::Request(RequestMessage::Heartbeat(Heartbeat::decode(&mut slice)?))
            }
            MessageType::SubPartitionReadData => {
                Self::Request(RequestMessage::SubPartitionReadData(
                    SubPartitionReadData::decode_with_body(&mut slice, body_bytes, decode_body)?,
                ))
            }
            MessageType::SegmentStart
            | MessageType::NotifyRequiredSegment
            | MessageType::UnknownType => {
                return Err(ProtocolError::UnsupportedMessageType(msg_type));
            }
        };

        if !slice.is_empty() {
            return Err(ProtocolError::TrailingHeaderBytes {
                msg_type,
                trailing: slice.len(),
            });
        }

        Ok(msg)
    }
}

fn decode_from_contiguous(
    msg_type: MessageType,
    slice: &mut &[u8],
    backing: &Bytes,
    total_len: usize,
    decode_body: bool,
) -> Result<Message, ProtocolError> {
    let take_body = |remaining_slice: &[u8]| -> Bytes {
        if decode_body {
            let consumed = total_len - remaining_slice.len();
            backing.slice(consumed..)
        } else {
            Bytes::new()
        }
    };

    match msg_type {
        MessageType::ChunkFetchRequest => Ok(Message::Request(RequestMessage::ChunkFetchRequest(
            ChunkFetchRequest::decode(slice)?,
        ))),
        MessageType::ChunkFetchSuccess => {
            let stream_chunk_slice = StreamChunkSlice::decode(slice)?;
            let body = take_body(slice);
            let managed = if decode_body {
                ManagedBuffer::Netty(NettyManagedBuffer::new(body))
            } else {
                ManagedBuffer::empty()
            };
            Ok(Message::Response(ResponseMessage::ChunkFetchSuccess(
                ChunkFetchSuccess::new(stream_chunk_slice, managed),
            )))
        }
        MessageType::ChunkFetchFailure => Ok(Message::Response(
            ResponseMessage::ChunkFetchFailure(ChunkFetchFailure::decode(slice)?),
        )),
        MessageType::RpcRequest => {
            let request_id = encoders::read_i64(slice)?;
            let _compat_body_len = encoders::read_i32(slice)?;
            let body = take_body(slice);
            let managed = if decode_body {
                ManagedBuffer::Netty(NettyManagedBuffer::new(body))
            } else {
                ManagedBuffer::empty()
            };
            Ok(Message::Request(RequestMessage::RpcRequest(
                RpcRequest::new(request_id, managed),
            )))
        }
        MessageType::RpcResponse => {
            let request_id = encoders::read_i64(slice)?;
            let _compat_body_len = encoders::read_i32(slice)?;
            let body = take_body(slice);
            let managed = if decode_body {
                ManagedBuffer::Netty(NettyManagedBuffer::new(body))
            } else {
                ManagedBuffer::empty()
            };
            Ok(Message::Response(ResponseMessage::RpcResponse(
                RpcResponse::new(request_id, managed),
            )))
        }
        MessageType::RpcFailure => Ok(Message::Response(ResponseMessage::RpcFailure(
            RpcFailure::decode(slice)?,
        ))),
        MessageType::OpenStream => Ok(Message::Request(RequestMessage::OpenStream(
            OpenStream::decode(slice)?,
        ))),
        MessageType::StreamHandle => Ok(Message::Request(RequestMessage::StreamHandle(
            StreamHandle::decode(slice)?,
        ))),
        MessageType::OneWayMessage => {
            let _compat_body_len = encoders::read_i32(slice)?;
            let body = take_body(slice);
            let managed = if decode_body {
                ManagedBuffer::Netty(NettyManagedBuffer::new(body))
            } else {
                ManagedBuffer::empty()
            };
            Ok(Message::Request(RequestMessage::OneWayMessage(
                OneWayMessage::new(managed),
            )))
        }
        MessageType::PushData => {
            let request_id = encoders::read_i64(slice)?;
            let mode = encoders::read_u8(slice)?;
            let shuffle_key = encoders::Strings::decode(slice, "PushData.shuffleKey")?;
            let partition_unique_id =
                encoders::Strings::decode(slice, "PushData.partitionUniqueId")?;
            let body = take_body(slice);
            let managed = if decode_body {
                ManagedBuffer::Netty(NettyManagedBuffer::new(body))
            } else {
                ManagedBuffer::empty()
            };
            Ok(Message::Request(RequestMessage::PushData(
                PushData::with_request_id(
                    request_id,
                    mode,
                    shuffle_key,
                    partition_unique_id,
                    managed,
                ),
            )))
        }
        MessageType::PushMergedData => {
            let request_id = encoders::read_i64(slice)?;
            let mode = encoders::read_u8(slice)?;
            let shuffle_key = encoders::Strings::decode(slice, "PushMergedData.shuffleKey")?;
            let partition_unique_ids =
                encoders::StringArrays::decode(slice, "PushMergedData.partitionUniqueIds")?;
            let batch_offsets = encoders::IntArrays::decode(slice, "PushMergedData.batchOffsets")?;
            let body = take_body(slice);
            let managed = if decode_body {
                ManagedBuffer::Netty(NettyManagedBuffer::new(body))
            } else {
                ManagedBuffer::empty()
            };
            Ok(Message::Request(RequestMessage::PushMergedData(
                PushMergedData::with_request_id(
                    request_id,
                    mode,
                    shuffle_key,
                    partition_unique_ids,
                    batch_offsets,
                    managed,
                ),
            )))
        }
        MessageType::RegionStart => Ok(Message::Request(RequestMessage::RegionStart(
            RegionStart::decode(slice)?,
        ))),
        MessageType::RegionFinish => Ok(Message::Request(RequestMessage::RegionFinish(
            RegionFinish::decode(slice)?,
        ))),
        MessageType::PushDataHandShake => Ok(Message::Request(RequestMessage::PushDataHandShake(
            PushDataHandShake::decode(slice)?,
        ))),
        MessageType::ReadAddCredit => Ok(Message::Request(RequestMessage::ReadAddCredit(
            ReadAddCredit::decode(slice)?,
        ))),
        MessageType::ReadData => {
            let stream_id = encoders::read_i64(slice)?;
            let body = take_body(slice);
            let managed = if decode_body {
                ManagedBuffer::Netty(NettyManagedBuffer::new(body))
            } else {
                ManagedBuffer::empty()
            };
            Ok(Message::Request(RequestMessage::ReadData(ReadData::new(
                stream_id, managed,
            ))))
        }
        MessageType::OpenStreamWithCredit => Ok(Message::Request(
            RequestMessage::OpenStreamWithCredit(OpenStreamWithCredit::decode(slice)?),
        )),
        MessageType::BacklogAnnouncement => Ok(Message::Request(
            RequestMessage::BacklogAnnouncement(BacklogAnnouncement::decode(slice)?),
        )),
        MessageType::TransportableError => Ok(Message::Request(
            RequestMessage::TransportableError(TransportableError::decode(slice)?),
        )),
        MessageType::BufferStreamEnd => Ok(Message::Request(RequestMessage::BufferStreamEnd(
            BufferStreamEnd::decode(slice)?,
        ))),
        MessageType::Heartbeat => Ok(Message::Request(RequestMessage::Heartbeat(
            Heartbeat::decode(slice)?,
        ))),
        MessageType::SubPartitionReadData => {
            let stream_id = encoders::read_i64(slice)?;
            let sub_partition_id = encoders::read_i32(slice)?;
            let body = take_body(slice);
            let managed = if decode_body {
                ManagedBuffer::Netty(NettyManagedBuffer::new(body))
            } else {
                ManagedBuffer::empty()
            };
            Ok(Message::Request(RequestMessage::SubPartitionReadData(
                SubPartitionReadData::new(stream_id, sub_partition_id, managed),
            )))
        }
        MessageType::SegmentStart
        | MessageType::NotifyRequiredSegment
        | MessageType::UnknownType => Err(ProtocolError::UnsupportedMessageType(msg_type)),
    }
}

impl Encodable for Message {
    #[inline]
    fn encoded_length(&self) -> usize {
        match self {
            Self::Request(r) => r.encoded_length(),
            Self::Response(r) => r.encoded_length(),
        }
    }

    #[inline]
    fn encode(&self, buf: &mut BytesMut) {
        match self {
            Self::Request(r) => r.encode(buf),
            Self::Response(r) => r.encode(buf),
        }
    }
}

impl fmt::Display for Message {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Request(r) => fmt::Display::fmt(r, f),
            Self::Response(r) => fmt::Display::fmt(r, f),
        }
    }
}

macro_rules! impl_request_conversions {
    ($($variant:ident),* $(,)?) => {
        $(
            impl From<$variant> for RequestMessage {
                #[inline]
                fn from(value: $variant) -> Self {
                    Self::$variant(value)
                }
            }

            impl From<$variant> for Message {
                #[inline]
                fn from(value: $variant) -> Self {
                    Self::Request(RequestMessage::$variant(value))
                }
            }
        )*
    };
}

macro_rules! impl_response_conversions {
    ($($variant:ident),* $(,)?) => {
        $(
            impl From<$variant> for ResponseMessage {
                #[inline]
                fn from(value: $variant) -> Self {
                    Self::$variant(value)
                }
            }

            impl From<$variant> for Message {
                #[inline]
                fn from(value: $variant) -> Self {
                    Self::Response(ResponseMessage::$variant(value))
                }
            }
        )*
    };
}

impl_request_conversions!(
    ChunkFetchRequest,
    RpcRequest,
    OpenStream,
    StreamHandle,
    OneWayMessage,
    PushData,
    PushMergedData,
    RegionStart,
    RegionFinish,
    PushDataHandShake,
    ReadAddCredit,
    ReadData,
    OpenStreamWithCredit,
    BacklogAnnouncement,
    TransportableError,
    BufferStreamEnd,
    Heartbeat,
    SubPartitionReadData,
);

impl_response_conversions!(
    ChunkFetchSuccess,
    ChunkFetchFailure,
    RpcResponse,
    RpcFailure,
);

impl From<RequestMessage> for Message {
    #[inline]
    fn from(req: RequestMessage) -> Self {
        Self::Request(req)
    }
}

impl From<ResponseMessage> for Message {
    #[inline]
    fn from(resp: ResponseMessage) -> Self {
        Self::Response(resp)
    }
}

// ---------------------------------------------------------------------------
// FrameHeader, FrameDecoder, TransportFrameDecoder, MessageDecoder
// ---------------------------------------------------------------------------

/// Parsed 9-byte Netty binary frame header: `[message_size: i32][message_type: i8][body_size: i32]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FrameHeader {
    pub message_size: i32,
    pub message_type: MessageType,
    pub body_size: i32,
}

impl FrameHeader {
    /// Decodes and strictly validates a 9-byte Netty frame header against `max_frame_size`.
    ///
    /// Rejects negative lengths, zero `message_size`, unknown or `-1` message types, non-zero
    /// bodies on bodyless message types, and frames exceeding `max_frame_size` (or `i32::MAX - 1`,
    /// matching Java `TransportFrameDecoder`).
    pub fn decode(src: &[u8], max_frame_size: usize) -> Result<Self, ProtocolError> {
        if src.len() < FRAME_HEADER_SIZE {
            return Err(ProtocolError::TruncatedMessage {
                expected: FRAME_HEADER_SIZE,
                remaining: src.len(),
            });
        }

        let message_size = i32::from_be_bytes([src[0], src[1], src[2], src[3]]);
        let type_id = src[4] as i8;
        let body_size = i32::from_be_bytes([src[5], src[6], src[7], src[8]]);

        if message_size < 0 {
            return Err(ProtocolError::NegativeMessageSize(message_size));
        }
        if message_size == 0 {
            return Err(ProtocolError::ZeroMessageSize);
        }
        if body_size < 0 {
            return Err(ProtocolError::NegativeBodySize(body_size));
        }

        let message_type = MessageType::from_id(type_id)?;

        if body_size > 0 && !message_type.has_body() {
            return Err(ProtocolError::UnexpectedBody {
                msg_type: message_type,
                body_size,
            });
        }

        let frame_size = (message_size as u64) + (body_size as u64);
        validate_frame_size(frame_size, max_frame_size)?;

        Ok(Self {
            message_size,
            message_type,
            body_size,
        })
    }

    /// Writes the 9-byte big-endian frame header into `dst`.
    #[inline]
    pub fn encode(&self, dst: &mut BytesMut) {
        dst.put_i32(self.message_size);
        dst.put_u8(self.message_type.wire_byte());
        dst.put_i32(self.body_size);
    }

    /// Total payload bytes following the 9-byte header (`message_size + body_size`).
    #[inline]
    pub const fn frame_size(&self) -> usize {
        (self.message_size as usize) + (self.body_size as usize)
    }
}

fn validate_frame_size(frame_size: u64, max_frame_size: usize) -> Result<(), ProtocolError> {
    let effective_limit = max_frame_size.min(MAX_PROTOCOL_FRAME_SIZE);
    // Java TransportFrameDecoder enforces `frameSize < Integer.MAX_VALUE`.
    let exceeds = if effective_limit == MAX_PROTOCOL_FRAME_SIZE {
        frame_size >= MAX_PROTOCOL_FRAME_SIZE as u64
    } else {
        frame_size > effective_limit as u64
    };
    if exceeds {
        return Err(ProtocolError::FrameTooLarge {
            frame_size,
            max_frame_size: effective_limit,
        });
    }
    Ok(())
}

/// Frame decoder interface mirroring `org.apache.celeborn.common.network.util.FrameDecoder`.
pub trait FrameDecoder {
    const HANDLER_NAME: &'static str = FRAME_DECODER_HANDLER_NAME;
    const HEADER_SIZE: usize = FRAME_HEADER_SIZE;

    /// Returns the configured maximum permitted frame payload size (`message_size + body_size`).
    fn max_frame_size(&self) -> usize;

    /// Attempts to decode the next complete [`Message`] from `src`, returning `Ok(None)` when
    /// more bytes are required.
    fn decode_frame(&mut self, src: &mut BytesMut) -> Result<Option<Message>, ProtocolError>;
}

/// Incremental, zero-copy Netty 9-byte frame decoder mirroring
/// `org.apache.celeborn.common.network.util.TransportFrameDecoder`.
///
/// Validates headers as soon as 9 bytes arrive so malformed or oversized frames fail immediately
/// without buffering untrusted payloads.
#[derive(Debug, Clone)]
pub struct TransportFrameDecoder {
    max_frame_size: usize,
    decode_body: bool,
    pending_header: Option<FrameHeader>,
}

impl Default for TransportFrameDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl TransportFrameDecoder {
    /// Creates a `TransportFrameDecoder` using [`DEFAULT_MAX_FRAME_SIZE`] (256 MiB).
    #[inline]
    pub const fn new() -> Self {
        Self {
            max_frame_size: DEFAULT_MAX_FRAME_SIZE,
            decode_body: true,
            pending_header: None,
        }
    }

    /// Creates a `TransportFrameDecoder` with an explicit maximum frame payload size, clamped to
    /// `[1, MAX_PROTOCOL_FRAME_SIZE]`.
    #[inline]
    pub fn with_max_frame_size(max_frame_size: usize) -> Self {
        Self {
            max_frame_size: max_frame_size.clamp(1, MAX_PROTOCOL_FRAME_SIZE),
            decode_body: true,
            pending_header: None,
        }
    }

    /// Derives a `TransportFrameDecoder` from module-scoped [`TransportConf`].
    pub fn from_transport_conf(conf: &TransportConf) -> Self {
        let limit = conf.max_frame_size().unwrap_or(DEFAULT_MAX_FRAME_SIZE);
        Self::with_max_frame_size(limit)
    }

    /// Configures whether payload bodies are retained (`true`, default) or discarded (`false`).
    #[inline]
    pub const fn with_decode_body(mut self, decode_body: bool) -> Self {
        self.decode_body = decode_body;
        self
    }

    /// Returns the header currently awaiting its payload bytes, if any.
    #[inline]
    pub const fn pending_header(&self) -> Option<FrameHeader> {
        self.pending_header
    }

    /// Resets any partially parsed frame header state.
    #[inline]
    pub fn clear(&mut self) {
        self.pending_header = None;
    }

    /// Drains all complete frames currently buffered in `src`.
    pub fn decode_all(&mut self, src: &mut BytesMut) -> Result<Vec<Message>, ProtocolError> {
        let mut messages = Vec::new();
        while let Some(msg) = self.decode_frame(src)? {
            messages.push(msg);
        }
        Ok(messages)
    }
}

impl FrameDecoder for TransportFrameDecoder {
    #[inline]
    fn max_frame_size(&self) -> usize {
        self.max_frame_size
    }

    fn decode_frame(&mut self, src: &mut BytesMut) -> Result<Option<Message>, ProtocolError> {
        let header = match self.pending_header {
            Some(h) => h,
            None => {
                if src.len() < FRAME_HEADER_SIZE {
                    return Ok(None);
                }
                let parsed = FrameHeader::decode(&src[..FRAME_HEADER_SIZE], self.max_frame_size)?;
                src.advance(FRAME_HEADER_SIZE);
                self.pending_header = Some(parsed);
                parsed
            }
        };

        let frame_size = header.frame_size();
        if src.len() < frame_size {
            return Ok(None);
        }

        self.pending_header = None;

        let msg_size = header.message_size as usize;
        let body_size = header.body_size as usize;

        let header_bytes = src.split_to(msg_size).freeze();
        let body_bytes = if body_size > 0 {
            let raw_body = src.split_to(body_size);
            if self.decode_body {
                raw_body.freeze()
            } else {
                Bytes::new()
            }
        } else {
            Bytes::new()
        };

        Message::decode_parts(
            header.message_type,
            header_bytes,
            body_bytes,
            self.decode_body,
        )
        .map(Some)
    }
}

impl Decoder for TransportFrameDecoder {
    type Item = Message;
    type Error = ProtocolError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        self.decode_frame(src)
    }

    fn decode_eof(&mut self, buf: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        if let Some(msg) = self.decode(buf)? {
            return Ok(Some(msg));
        }
        if self.pending_header.is_some() || !buf.is_empty() {
            return Err(ProtocolError::UnexpectedEof("incomplete frame at EOF"));
        }
        Ok(None)
    }
}

/// Stateless decoder mirroring `org.apache.celeborn.common.network.protocol.MessageDecoder`.
#[derive(Debug, Clone, Copy, Default)]
pub struct MessageDecoder;

impl MessageDecoder {
    pub const INSTANCE: Self = Self;

    /// Decodes a type-prefixed buffer `[msg_type: i8][encoded_message(+body)]`.
    #[inline]
    pub fn decode_type_prefixed(&self, raw: Bytes) -> Result<Message, ProtocolError> {
        Message::decode_from_byte_buffer(raw)
    }

    /// Decodes a payload buffer given an already-decoded [`MessageType`].
    #[inline]
    pub fn decode(&self, msg_type: MessageType, payload: Bytes) -> Result<Message, ProtocolError> {
        Message::decode(msg_type, payload)
    }
}

// ---------------------------------------------------------------------------
// MessageWithHeader & EncryptedMessageWithHeader (bounded streaming writers)
// ---------------------------------------------------------------------------

/// Encodes `[message_size: i32][msg_type: u8][body_size: i32][message_header]` into `dst`,
/// returning the written byte range after validating frame size limits.
fn encode_wire_header_into(
    msg: &Message,
    body_size: u64,
    max_frame_size: usize,
    dst: &mut BytesMut,
) -> Result<std::ops::Range<usize>, ProtocolError> {
    let msg_len = msg.encoded_length();
    let msg_len_i32 =
        i32::try_from(msg_len).map_err(|_| ProtocolError::MessageLengthOverflow(msg_len))?;
    let body_size_i32 =
        i32::try_from(body_size).map_err(|_| ProtocolError::BodyLengthOverflow(body_size))?;

    let frame_size = (msg_len as u64) + body_size;
    validate_frame_size(frame_size, max_frame_size)?;

    let start = dst.len();
    dst.reserve(FRAME_HEADER_SIZE + msg_len);
    FrameHeader {
        message_size: msg_len_i32,
        message_type: msg.msg_type(),
        body_size: body_size_i32,
    }
    .encode(dst);
    msg.encode(dst);
    let end = dst.len();
    debug_assert_eq!(end - start, FRAME_HEADER_SIZE + msg_len);
    Ok(start..end)
}

/// Encodes `[message_size: i32][msg_type: u8][body_size: i32][message_header]` into a single
/// [`Bytes`] header buffer after validating frame size limits.
fn encode_wire_header(
    msg: &Message,
    body_size: u64,
    max_frame_size: usize,
) -> Result<Bytes, ProtocolError> {
    let mut header = BytesMut::new();
    encode_wire_header_into(msg, body_size, max_frame_size, &mut header)?;
    Ok(header.freeze())
}

/// Internal transport writer abstraction allowing zero-copy `sendfile(2)` on plaintext
/// `tokio::net::tcp::OwnedWriteHalf` while falling back transparently to `AsyncWrite` for TLS
/// and generic/in-memory streams.
pub(crate) trait FileSendWriter: AsyncWrite + Unpin {
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[inline]
    fn as_tcp_write_half(&mut self) -> Option<&mut tokio::net::tcp::OwnedWriteHalf> {
        None
    }
}

impl FileSendWriter for tokio::net::tcp::OwnedWriteHalf {
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[inline]
    fn as_tcp_write_half(&mut self) -> Option<&mut tokio::net::tcp::OwnedWriteHalf> {
        Some(self)
    }
}

/// Wrapper implementing [`FileSendWriter`] for arbitrary `AsyncWrite + Unpin` writers (TLS,
/// `tokio::io::duplex`, etc.) without exposing a raw TCP socket for `sendfile(2)`.
pub(crate) struct GenericTransportWriter<W>(pub(crate) W);

impl<W: AsyncWrite + Unpin> AsyncWrite for GenericTransportWriter<W> {
    #[inline]
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        std::pin::Pin::new(&mut self.0).poll_write(cx, buf)
    }

    #[inline]
    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.0).poll_flush(cx)
    }

    #[inline]
    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.0).poll_shutdown(cx)
    }

    #[inline]
    fn poll_write_vectored(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> std::task::Poll<io::Result<usize>> {
        std::pin::Pin::new(&mut self.0).poll_write_vectored(cx, bufs)
    }

    #[inline]
    fn is_write_vectored(&self) -> bool {
        self.0.is_write_vectored()
    }
}

impl<W: AsyncWrite + Unpin> FileSendWriter for GenericTransportWriter<W> {}

/// Wrapper combining a serialized frame header and an optional [`ManagedBuffer`] body for
/// bounded streaming writes over plaintext TCP.
///
/// Mirrors `org.apache.celeborn.common.network.protocol.MessageWithHeader`.
#[derive(Debug)]
pub struct MessageWithHeader {
    header: Bytes,
    header_offset: usize,
    body: Option<ManagedBuffer>,
    body_length: u64,
    total_bytes_transferred: u64,
    sync_body_reader: Option<ManagedBufferReader>,
    source: Option<Arc<AbstractSource>>,
}

impl MessageWithHeader {
    /// Creates a new `MessageWithHeader` owning `header` and an optional `body`.
    pub fn new(header: Bytes, body: Option<ManagedBuffer>) -> Self {
        Self::with_source(header, body, None)
    }

    /// Creates a new `MessageWithHeader` with an optional metrics [`AbstractSource`] for
    /// recording `FetchChunkTransferTime` and `FetchChunkTransferSize` on file-backed bodies.
    pub fn with_source(
        header: Bytes,
        body: Option<ManagedBuffer>,
        source: Option<Arc<AbstractSource>>,
    ) -> Self {
        let body_length = body.as_ref().map_or(0, ManagedBuffer::size);
        Self {
            header,
            header_offset: 0,
            body,
            body_length,
            total_bytes_transferred: 0,
            sync_body_reader: None,
            source,
        }
    }

    /// Total bytes to transfer (`header.len() + body_length`), mirroring `count()`.
    #[inline]
    pub fn count(&self) -> u64 {
        (self.header.len() as u64) + self.body_length
    }

    /// Starting position (`0`), mirroring `FileRegion.position()`.
    #[inline]
    pub const fn position(&self) -> u64 {
        0
    }

    /// Number of bytes transferred so far, mirroring `transferred()`.
    #[inline]
    pub const fn transferred(&self) -> u64 {
        self.total_bytes_transferred
    }

    /// Returns `true` once all header and body bytes have been written.
    #[inline]
    pub fn is_complete(&self) -> bool {
        self.total_bytes_transferred == self.count()
    }

    /// Borrows the serialized frame header bytes.
    #[inline]
    pub fn header(&self) -> &Bytes {
        &self.header
    }

    /// Borrows the optional body buffer.
    #[inline]
    pub fn body(&self) -> Option<&ManagedBuffer> {
        self.body.as_ref()
    }

    /// Returns the declared body length in bytes.
    #[inline]
    pub const fn body_length(&self) -> u64 {
        self.body_length
    }

    /// Streams the complete header and body asynchronously to `writer`, using zero-copy
    /// `sendfile(2)` when writing a local file segment over a plaintext TCP socket.
    pub(crate) async fn write_to_transport<W: FileSendWriter>(
        &mut self,
        writer: &mut W,
    ) -> Result<u64, ProtocolError> {
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        if let Some(ManagedBuffer::FileSegment(seg)) = self.body.as_ref() {
            if self.total_bytes_transferred < self.count() {
                if let Some(tcp_half) = writer.as_tcp_write_half() {
                    let timer_key = self.source.as_ref().map(|src| {
                        let key = next_transfer_timer_key();
                        src.start_timer(FETCH_CHUNK_TRANSFER_TIME, &key);
                        key
                    });

                    let header_rem = &self.header[self.header_offset..];
                    let send_res = seg.sendfile_to_tcp(tcp_half, header_rem).await;

                    if let (Some(src), Some(key)) = (self.source.as_ref(), timer_key.as_deref()) {
                        src.stop_timer(FETCH_CHUNK_TRANSFER_TIME, key);
                    }

                    let (hdr_written, body_written) = send_res?;
                    if let Some(src) = self.source.as_ref() {
                        src.update_histogram(FETCH_CHUNK_TRANSFER_SIZE, body_written as i64);
                    }
                    self.header_offset += hdr_written;
                    let total = hdr_written as u64 + body_written;
                    self.total_bytes_transferred += total;
                    return Ok(total);
                }
            }
        }

        self.write_to(writer).await
    }

    /// Streams the complete header and body asynchronously to `writer` using bounded buffers.
    pub async fn write_to<W: AsyncWrite + Unpin>(
        &mut self,
        writer: &mut W,
    ) -> Result<u64, ProtocolError> {
        let mut written_this_call = 0u64;

        if self.header_offset < self.header.len() {
            let rem = &self.header[self.header_offset..];
            writer.write_all(rem).await?;
            let n = rem.len() as u64;
            self.header_offset = self.header.len();
            self.total_bytes_transferred += n;
            written_this_call += n;
        }

        if let Some(body) = self.body.as_ref() {
            if self.total_bytes_transferred < self.count() {
                let is_file = body.is_file_segment();
                let timer_key = if is_file {
                    self.source.as_ref().map(|src| {
                        let key = next_transfer_timer_key();
                        src.start_timer(FETCH_CHUNK_TRANSFER_TIME, &key);
                        key
                    })
                } else {
                    None
                };

                let write_res = body.write_to(writer).await;

                if let (Some(src), Some(key)) = (self.source.as_ref(), timer_key.as_deref()) {
                    src.stop_timer(FETCH_CHUNK_TRANSFER_TIME, key);
                }

                let written_body = write_res?;
                if is_file {
                    if let Some(src) = self.source.as_ref() {
                        src.update_histogram(FETCH_CHUNK_TRANSFER_SIZE, written_body as i64);
                    }
                }

                self.total_bytes_transferred += written_body;
                written_this_call += written_body;
            }
        }

        Ok(written_this_call)
    }

    /// Synchronous incremental transfer matching `MessageWithHeader.transferTo(target, position)`.
    ///
    /// Writes up to [`NIO_BUFFER_LIMIT`] bytes per invocation and requires
    /// `position == self.transferred()`.
    pub fn transfer_to<W: Write>(
        &mut self,
        target: &mut W,
        position: u64,
    ) -> Result<u64, ProtocolError> {
        if position != self.total_bytes_transferred {
            return Err(ProtocolError::InvalidTransferPosition {
                expected: self.total_bytes_transferred,
                actual: position,
            });
        }
        if self.is_complete() {
            return Ok(0);
        }

        let mut written_header = 0u64;
        if self.header_offset < self.header.len() {
            let rem = &self.header[self.header_offset..];
            let step = rem.len().min(NIO_BUFFER_LIMIT);
            let n = target.write(&rem[..step])?;
            self.header_offset += n;
            self.total_bytes_transferred += n as u64;
            written_header = n as u64;
            if self.header_offset < self.header.len() {
                return Ok(written_header);
            }
        }

        let mut written_body = 0u64;
        if let Some(body) = self.body.as_ref() {
            let remaining_body = self.count().saturating_sub(self.total_bytes_transferred);
            if remaining_body > 0 {
                let is_file = body.is_file_segment();
                let timer_key = if is_file {
                    self.source.as_ref().map(|src| {
                        let key = next_transfer_timer_key();
                        src.start_timer(FETCH_CHUNK_TRANSFER_TIME, &key);
                        key
                    })
                } else {
                    None
                };

                let step_result = if let Some(slice) = body.as_slice() {
                    let body_written_so_far =
                        (self.total_bytes_transferred - self.header.len() as u64) as usize;
                    let rem = &slice[body_written_so_far..];
                    let step = rem.len().min(NIO_BUFFER_LIMIT);
                    target.write(&rem[..step]).map(|n| n as u64)
                } else {
                    if self.sync_body_reader.is_none() {
                        self.sync_body_reader = Some(body.create_input_stream()?);
                    }
                    let reader = self
                        .sync_body_reader
                        .as_mut()
                        .expect("sync_body_reader initialized");
                    let buf_len = usize::try_from(remaining_body)
                        .unwrap_or(NIO_BUFFER_LIMIT)
                        .min(NIO_BUFFER_LIMIT);
                    let mut scratch = vec![0u8; buf_len];
                    match reader.read(&mut scratch) {
                        Ok(0) => Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "body reader reached EOF before declared body_length",
                        )),
                        Ok(n) => {
                            target.write_all(&scratch[..n])?;
                            Ok(n as u64)
                        }
                        Err(e) => Err(e),
                    }
                };

                if let (Some(src), Some(key)) = (self.source.as_ref(), timer_key.as_deref()) {
                    src.stop_timer(FETCH_CHUNK_TRANSFER_TIME, key);
                }

                written_body = step_result?;
                if is_file {
                    if let Some(src) = self.source.as_ref() {
                        src.update_histogram(FETCH_CHUNK_TRANSFER_SIZE, written_body as i64);
                    }
                }
                self.total_bytes_transferred += written_body;
            }
        }

        Ok(written_header + written_body)
    }
}

impl fmt::Display for MessageWithHeader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "MessageWithHeader [headerLength: {}, bodyLength: {}]",
            self.header.len(),
            self.body_length
        )
    }
}

#[inline]
fn next_transfer_timer_key() -> String {
    let id = TRANSFER_TIMER_SEQ.fetch_add(1, Ordering::Relaxed);
    format!("fetch-transfer-{id}")
}

/// Chunked-output state for [`EncryptedMessageWithHeader`].
#[derive(Debug)]
enum EncryptedBodyState {
    None,
    InMemory { bytes: Bytes, offset: usize },
    FilePending(crate::transport::buffers::FileSegmentManagedBuffer),
    FileStreaming(FileSegmentStream),
}

/// Wrapper combining a frame header and body that emits bounded [`Bytes`] chunks suitable for
/// TLS/SSL streams (mirrors `org.apache.celeborn.common.network.protocol.EncryptedMessageWithHeader`).
#[derive(Debug)]
pub struct EncryptedMessageWithHeader {
    header: Bytes,
    header_sent: bool,
    body_state: EncryptedBodyState,
    body_length: u64,
    total_bytes_transferred: u64,
    max_chunk_size: usize,
}

impl EncryptedMessageWithHeader {
    /// Creates an `EncryptedMessageWithHeader` capping emitted body chunks to `max_chunk_size`
    /// (clamped to `[4 KiB, 1 MiB]`).
    pub fn new(header: Bytes, body: Option<ManagedBuffer>, max_chunk_size: usize) -> Self {
        let clamped_chunk =
            max_chunk_size.clamp(MIN_FILE_STREAM_CHUNK_SIZE, MAX_FILE_STREAM_CHUNK_SIZE);
        let body_length = body.as_ref().map_or(0, ManagedBuffer::size);
        let body_state = match body {
            None => EncryptedBodyState::None,
            Some(buf) if buf.is_empty() => EncryptedBodyState::None,
            Some(ManagedBuffer::Netty(b)) => EncryptedBodyState::InMemory {
                bytes: b.into_bytes(),
                offset: 0,
            },
            Some(ManagedBuffer::Nio(b)) => EncryptedBodyState::InMemory {
                bytes: b.into_bytes(),
                offset: 0,
            },
            Some(ManagedBuffer::Composite(b)) => EncryptedBodyState::InMemory {
                bytes: b.to_bytes(),
                offset: 0,
            },
            Some(ManagedBuffer::FileSegment(seg)) => {
                let effective_chunk = seg.stream_chunk_size().min(clamped_chunk);
                EncryptedBodyState::FilePending(seg.with_effective_chunk_size(effective_chunk))
            }
        };

        Self {
            header,
            header_sent: false,
            body_state,
            body_length,
            total_bytes_transferred: 0,
            max_chunk_size: clamped_chunk,
        }
    }

    /// Total wire length (`header.len() + body_length`), mirroring `length()`.
    #[inline]
    pub fn length(&self) -> u64 {
        (self.header.len() as u64) + self.body_length
    }

    /// Total bytes emitted so far, mirroring `progress()`.
    #[inline]
    pub const fn progress(&self) -> u64 {
        self.total_bytes_transferred
    }

    /// Returns `true` when all header and body chunks have been emitted (`isEndOfInput()`).
    #[inline]
    pub fn is_end_of_input(&self) -> bool {
        self.total_bytes_transferred == self.length()
    }

    /// Reads the next bounded [`Bytes`] chunk, or `Ok(None)` when finished (`readChunk`).
    pub async fn read_chunk(&mut self) -> Result<Option<Bytes>, ProtocolError> {
        if self.is_end_of_input() {
            return Ok(None);
        }

        if !self.header_sent {
            self.header_sent = true;
            // For small in-memory payloads that fit together with the header in a single
            // encrypted block, coalesce into one buffer to avoid an extra TLS record.
            if let EncryptedBodyState::InMemory { bytes, offset } = &mut self.body_state {
                if *offset == 0 && self.header.len() + bytes.len() <= self.max_chunk_size {
                    let mut combined = BytesMut::with_capacity(self.header.len() + bytes.len());
                    combined.put_slice(&self.header);
                    combined.put_slice(bytes);
                    *offset = bytes.len();
                    self.total_bytes_transferred = self.length();
                    return Ok(Some(combined.freeze()));
                }
            }
            self.total_bytes_transferred += self.header.len() as u64;
            return Ok(Some(self.header.clone()));
        }

        match &mut self.body_state {
            EncryptedBodyState::None => Ok(None),
            EncryptedBodyState::InMemory { bytes, offset } => {
                if *offset >= bytes.len() {
                    return Ok(None);
                }
                let end = (*offset + self.max_chunk_size).min(bytes.len());
                let chunk = bytes.slice(*offset..end);
                *offset = end;
                self.total_bytes_transferred += chunk.len() as u64;
                Ok(Some(chunk))
            }
            EncryptedBodyState::FilePending(_) => {
                let prev = std::mem::replace(&mut self.body_state, EncryptedBodyState::None);
                let EncryptedBodyState::FilePending(seg) = prev else {
                    unreachable!()
                };
                let mut stream = seg.open_stream().await?;
                let maybe_chunk = stream.next_chunk().await?;
                self.body_state = EncryptedBodyState::FileStreaming(stream);
                match maybe_chunk {
                    Some(chunk) => {
                        self.total_bytes_transferred += chunk.len() as u64;
                        Ok(Some(chunk))
                    }
                    None => Err(ProtocolError::UnexpectedEof(
                        "FileSegmentStream ended before declared body_length",
                    )),
                }
            }
            EncryptedBodyState::FileStreaming(stream) => match stream.next_chunk().await? {
                Some(chunk) => {
                    self.total_bytes_transferred += chunk.len() as u64;
                    Ok(Some(chunk))
                }
                None if self.is_end_of_input() => Ok(None),
                None => Err(ProtocolError::UnexpectedEof(
                    "FileSegmentStream ended before declared body_length",
                )),
            },
        }
    }

    /// Streams every chunk to `writer` (plaintext TCP or `tokio_rustls::TlsStream`), returning
    /// the total number of bytes written.
    pub async fn write_to<W: AsyncWrite + Unpin>(
        &mut self,
        writer: &mut W,
    ) -> Result<u64, ProtocolError> {
        let mut written = 0u64;
        while let Some(chunk) = self.read_chunk().await? {
            if !chunk.is_empty() {
                writer.write_all(&chunk).await?;
                written += chunk.len() as u64;
            }
        }
        Ok(written)
    }
}

// ---------------------------------------------------------------------------
// MessageEncoder & SslMessageEncoder
// ---------------------------------------------------------------------------

/// Validates a file-backed body synchronously before writing its frame header, mirroring the
/// `convertToNetty()` pre-flight error handling in `MessageEncoder` / `SslMessageEncoder`.
fn validate_body_sync(body: &ManagedBuffer) -> Result<(), ProtocolError> {
    if let Some(seg) = body.as_file_segment() {
        seg.validate()?;
    }
    Ok(())
}

/// Async counterpart to [`validate_body_sync`].
async fn validate_body_async(body: &ManagedBuffer) -> Result<(), ProtocolError> {
    if let Some(seg) = body.as_file_segment() {
        seg.validate_async().await?;
    }
    Ok(())
}

/// Plaintext frame encoder mirroring `org.apache.celeborn.common.network.protocol.MessageEncoder`.
#[derive(Debug, Clone)]
pub struct MessageEncoder {
    max_frame_size: usize,
    source: Option<Arc<AbstractSource>>,
}

impl Default for MessageEncoder {
    fn default() -> Self {
        Self::new()
    }
}

impl MessageEncoder {
    /// Creates a `MessageEncoder` using [`DEFAULT_MAX_FRAME_SIZE`].
    #[inline]
    pub const fn new() -> Self {
        Self {
            max_frame_size: DEFAULT_MAX_FRAME_SIZE,
            source: None,
        }
    }

    /// Creates a `MessageEncoder` with an explicit maximum frame payload size.
    #[inline]
    pub fn with_max_frame_size(max_frame_size: usize) -> Self {
        Self {
            max_frame_size: max_frame_size.clamp(1, MAX_PROTOCOL_FRAME_SIZE),
            source: None,
        }
    }

    /// Derives a `MessageEncoder` from [`TransportConf`].
    pub fn from_transport_conf(conf: &TransportConf) -> Self {
        let limit = conf.max_frame_size().unwrap_or(DEFAULT_MAX_FRAME_SIZE);
        Self::with_max_frame_size(limit)
    }

    /// Attaches a metrics [`AbstractSource`] for recording `FetchChunkTransferTime` and
    /// `FetchChunkTransferSize` (mirrors `MessageEncoder.setSource`).
    pub fn set_source(&mut self, source: Option<Arc<AbstractSource>>) {
        self.source = source;
    }

    /// Builder variant of [`Self::set_source`].
    pub fn with_source(mut self, source: Arc<AbstractSource>) -> Self {
        self.source = Some(source);
        self
    }

    /// Returns the configured maximum frame payload size.
    #[inline]
    pub const fn max_frame_size(&self) -> usize {
        self.max_frame_size
    }

    /// Encodes `msg` into a streaming [`MessageWithHeader`].
    ///
    /// If `msg` is a [`ResponseMessage`] whose file-backed body fails validation, automatically
    /// re-encodes it as its corresponding failure response (`ChunkFetchFailure` / `RpcFailure`),
    /// matching Java `MessageEncoder.encode`.
    pub fn encode_message(&self, msg: Message) -> Result<MessageWithHeader, ProtocolError> {
        if let Some(body) = msg.body() {
            if let Err(err) = validate_body_sync(body) {
                if let Message::Response(ref resp) = msg {
                    if let Ok(failure) = resp.create_failure_response(err.to_string()) {
                        error!(message = %msg, error = %err, "Error preparing response body; sending failure response");
                        return self.encode_message(Message::Response(failure));
                    }
                }
                return Err(err);
            }
        }

        let body_size = msg.body().map_or(0, ManagedBuffer::size);
        let header = encode_wire_header(&msg, body_size, self.max_frame_size)?;
        let body = msg.into_body().filter(|b| !b.is_empty());
        Ok(MessageWithHeader::with_source(
            header,
            body,
            self.source.clone(),
        ))
    }

    /// Async version of [`Self::encode_message`], validating file-backed bodies asynchronously.
    pub async fn encode_message_async(
        &self,
        msg: Message,
    ) -> Result<MessageWithHeader, ProtocolError> {
        let (frame, _) = self.encode_message_async_with_status(msg).await?;
        Ok(frame)
    }

    /// Encodes and streams `msg` directly to an async writer.
    pub async fn write_message<W: AsyncWrite + Unpin>(
        &self,
        msg: Message,
        writer: &mut W,
    ) -> Result<u64, ProtocolError> {
        let (written, _) = self.write_message_with_body_status(msg, writer).await?;
        Ok(written)
    }

    /// Encodes and streams `msg` directly to an async writer, also reporting whether a
    /// `ResponseMessage` body failed pre-flight validation and was rewritten into a wire
    /// failure response (`ChunkFetchFailure` / `RpcFailure`).
    pub(crate) async fn write_message_with_body_status<W: AsyncWrite + Unpin>(
        &self,
        msg: Message,
        writer: &mut W,
    ) -> Result<(u64, Option<String>), ProtocolError> {
        let (mut frame, body_error) = self.encode_message_async_with_status(msg).await?;
        let written = frame.write_to(writer).await?;
        Ok((written, body_error))
    }

    /// Transport-aware counterpart to [`Self::write_message_with_body_status`] that uses
    /// zero-copy `sendfile(2)` for local file segments over plaintext TCP sockets.
    pub(crate) async fn write_message_to_transport<W: FileSendWriter>(
        &self,
        msg: Message,
        writer: &mut W,
    ) -> Result<(u64, Option<String>), ProtocolError> {
        let (mut frame, body_error) = self.encode_message_async_with_status(msg).await?;
        let written = frame.write_to_transport(writer).await?;
        Ok((written, body_error))
    }

    /// Appends the wire header for an in-memory/header-only `msg` into `dst`, returning the
    /// encoded byte range so callers can gather multiple frames into a single `write_vectored`
    /// (`writev(2)`) syscall without per-frame heap allocations.
    #[inline]
    pub(crate) fn encode_wire_header_into(
        &self,
        msg: &Message,
        body_size: u64,
        dst: &mut BytesMut,
    ) -> Result<std::ops::Range<usize>, ProtocolError> {
        encode_wire_header_into(msg, body_size, self.max_frame_size, dst)
    }

    async fn encode_message_async_with_status(
        &self,
        msg: Message,
    ) -> Result<(MessageWithHeader, Option<String>), ProtocolError> {
        if let Some(body) = msg.body() {
            if let Err(err) = validate_body_async(body).await {
                if let Message::Response(ref resp) = msg {
                    let err_str = err.to_string();
                    if let Ok(failure) = resp.create_failure_response(err_str.clone()) {
                        error!(message = %msg, error = %err_str, "Error preparing response body; sending failure response");
                        let failure_msg = Message::Response(failure);
                        let header = encode_wire_header(&failure_msg, 0, self.max_frame_size)?;
                        return Ok((
                            MessageWithHeader::with_source(header, None, self.source.clone()),
                            Some(err_str),
                        ));
                    }
                }
                return Err(err);
            }
        }

        let body_size = msg.body().map_or(0, ManagedBuffer::size);
        let header = encode_wire_header(&msg, body_size, self.max_frame_size)?;
        let body = msg.into_body().filter(|b| !b.is_empty());
        Ok((
            MessageWithHeader::with_source(header, body, self.source.clone()),
            None,
        ))
    }
}

impl Encoder<Message> for MessageEncoder {
    type Error = ProtocolError;

    fn encode(&mut self, item: Message, dst: &mut BytesMut) -> Result<(), Self::Error> {
        let mwh = self.encode_message(item)?;
        let header = mwh.header();
        let body_len = usize::try_from(mwh.body_length())
            .map_err(|_| ProtocolError::BodyLengthOverflow(mwh.body_length()))?;
        dst.reserve(header.len() + body_len);
        dst.put_slice(header);

        if let Some(body) = mwh.body() {
            match body {
                ManagedBuffer::Netty(b) => dst.put_slice(b.as_slice()),
                ManagedBuffer::Nio(b) => dst.put_slice(b.as_slice()),
                ManagedBuffer::Composite(c) => {
                    for comp in c.components() {
                        dst.put_slice(comp);
                    }
                }
                ManagedBuffer::FileSegment(seg) => {
                    let bytes = seg.read_bytes()?;
                    dst.put_slice(&bytes);
                }
            }
        }
        Ok(())
    }
}

/// TLS/SSL frame encoder mirroring `org.apache.celeborn.common.network.protocol.SslMessageEncoder`.
///
/// Always emits bounded [`EncryptedMessageWithHeader`] chunks capped at `max_encrypted_block_size`
/// (default 64 KiB) so large file-backed responses stream smoothly through TLS without unbounded
/// buffering or `sendfile`.
#[derive(Debug, Clone)]
pub struct SslMessageEncoder {
    max_frame_size: usize,
    max_encrypted_block_size: usize,
}

impl Default for SslMessageEncoder {
    fn default() -> Self {
        Self::new()
    }
}

impl SslMessageEncoder {
    /// Creates an `SslMessageEncoder` with default limits (256 MiB max frame, 64 KiB block size).
    #[inline]
    pub const fn new() -> Self {
        Self {
            max_frame_size: DEFAULT_MAX_FRAME_SIZE,
            max_encrypted_block_size: DEFAULT_FILE_STREAM_CHUNK_SIZE,
        }
    }

    /// Creates an `SslMessageEncoder` with explicit frame and encrypted block size limits.
    #[inline]
    pub fn with_limits(max_frame_size: usize, max_encrypted_block_size: usize) -> Self {
        Self {
            max_frame_size: max_frame_size.clamp(1, MAX_PROTOCOL_FRAME_SIZE),
            max_encrypted_block_size: max_encrypted_block_size
                .clamp(MIN_FILE_STREAM_CHUNK_SIZE, MAX_FILE_STREAM_CHUNK_SIZE),
        }
    }

    /// Derives an `SslMessageEncoder` from module-scoped [`TransportConf`].
    pub fn from_transport_conf(conf: &TransportConf) -> Self {
        let max_frame = conf.max_frame_size().unwrap_or(DEFAULT_MAX_FRAME_SIZE);
        let block_size = conf
            .max_ssl_encrypted_block_size()
            .ok()
            .and_then(|v| usize::try_from(v).ok())
            .unwrap_or(DEFAULT_FILE_STREAM_CHUNK_SIZE);
        Self::with_limits(max_frame, block_size)
    }

    #[inline]
    pub const fn max_frame_size(&self) -> usize {
        self.max_frame_size
    }

    #[inline]
    pub const fn max_encrypted_block_size(&self) -> usize {
        self.max_encrypted_block_size
    }

    /// Encodes `msg` into a chunked [`EncryptedMessageWithHeader`].
    ///
    /// Mirrors `SslMessageEncoder.encode`: if a [`ResponseMessage`] body fails validation before
    /// sending, re-encodes as the corresponding failure response.
    pub fn encode_message(
        &self,
        msg: Message,
    ) -> Result<EncryptedMessageWithHeader, ProtocolError> {
        if let Some(body) = msg.body() {
            if let Err(err) = validate_body_sync(body) {
                if let Message::Response(ref resp) = msg {
                    if let Ok(failure) = resp.create_failure_response(err.to_string()) {
                        error!(message = %msg, error = %err, "Error preparing SSL response body; sending failure response");
                        return self.encode_message(Message::Response(failure));
                    }
                }
                return Err(err);
            }
        }

        let body_size = msg.body().map_or(0, ManagedBuffer::size);
        let header = encode_wire_header(&msg, body_size, self.max_frame_size)?;
        let body = msg.into_body().filter(|b| !b.is_empty());
        Ok(EncryptedMessageWithHeader::new(
            header,
            body,
            self.max_encrypted_block_size,
        ))
    }

    /// Async version of [`Self::encode_message`], validating file-backed bodies asynchronously.
    pub async fn encode_message_async(
        &self,
        msg: Message,
    ) -> Result<EncryptedMessageWithHeader, ProtocolError> {
        let (frame, _) = self.encode_message_async_with_status(msg).await?;
        Ok(frame)
    }

    /// Encodes and streams `msg` in bounded chunks to an async writer (e.g., `TlsStream`).
    pub async fn write_message<W: AsyncWrite + Unpin>(
        &self,
        msg: Message,
        writer: &mut W,
    ) -> Result<u64, ProtocolError> {
        let (written, _) = self.write_message_with_body_status(msg, writer).await?;
        Ok(written)
    }

    /// Encodes and streams `msg` in bounded chunks to an async writer, also reporting whether a
    /// `ResponseMessage` body failed pre-flight validation and was rewritten into a wire
    /// failure response (`ChunkFetchFailure` / `RpcFailure`).
    pub(crate) async fn write_message_with_body_status<W: AsyncWrite + Unpin>(
        &self,
        msg: Message,
        writer: &mut W,
    ) -> Result<(u64, Option<String>), ProtocolError> {
        let (mut frame, body_error) = self.encode_message_async_with_status(msg).await?;
        let written = frame.write_to(writer).await?;
        Ok((written, body_error))
    }

    async fn encode_message_async_with_status(
        &self,
        msg: Message,
    ) -> Result<(EncryptedMessageWithHeader, Option<String>), ProtocolError> {
        if let Some(body) = msg.body() {
            if let Err(err) = validate_body_async(body).await {
                if let Message::Response(ref resp) = msg {
                    let err_str = err.to_string();
                    if let Ok(failure) = resp.create_failure_response(err_str.clone()) {
                        error!(message = %msg, error = %err_str, "Error preparing SSL response body; sending failure response");
                        let failure_msg = Message::Response(failure);
                        let header = encode_wire_header(&failure_msg, 0, self.max_frame_size)?;
                        return Ok((
                            EncryptedMessageWithHeader::new(
                                header,
                                None,
                                self.max_encrypted_block_size,
                            ),
                            Some(err_str),
                        ));
                    }
                }
                return Err(err);
            }
        }

        let body_size = msg.body().map_or(0, ManagedBuffer::size);
        let header = encode_wire_header(&msg, body_size, self.max_frame_size)?;
        let body = msg.into_body().filter(|b| !b.is_empty());
        Ok((
            EncryptedMessageWithHeader::new(header, body, self.max_encrypted_block_size),
            None,
        ))
    }
}

/// Combined Tokio [`Decoder`] + [`Encoder`] codec wrapping [`TransportFrameDecoder`] and
/// [`MessageEncoder`].
#[derive(Debug, Clone, Default)]
pub struct TransportCodec {
    decoder: TransportFrameDecoder,
    encoder: MessageEncoder,
}

impl TransportCodec {
    #[inline]
    pub const fn new() -> Self {
        Self {
            decoder: TransportFrameDecoder::new(),
            encoder: MessageEncoder::new(),
        }
    }

    #[inline]
    pub fn with_max_frame_size(max_frame_size: usize) -> Self {
        Self {
            decoder: TransportFrameDecoder::with_max_frame_size(max_frame_size),
            encoder: MessageEncoder::with_max_frame_size(max_frame_size),
        }
    }

    pub fn from_transport_conf(conf: &TransportConf) -> Self {
        Self {
            decoder: TransportFrameDecoder::from_transport_conf(conf),
            encoder: MessageEncoder::from_transport_conf(conf),
        }
    }

    #[inline]
    pub fn decoder(&self) -> &TransportFrameDecoder {
        &self.decoder
    }

    #[inline]
    pub fn decoder_mut(&mut self) -> &mut TransportFrameDecoder {
        &mut self.decoder
    }

    #[inline]
    pub fn encoder(&self) -> &MessageEncoder {
        &self.encoder
    }

    #[inline]
    pub fn encoder_mut(&mut self) -> &mut MessageEncoder {
        &mut self.encoder
    }
}

impl Decoder for TransportCodec {
    type Item = Message;
    type Error = ProtocolError;

    #[inline]
    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        self.decoder.decode(src)
    }

    #[inline]
    fn decode_eof(&mut self, buf: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        self.decoder.decode_eof(buf)
    }
}

impl Encoder<Message> for TransportCodec {
    type Error = ProtocolError;

    #[inline]
    fn encode(&mut self, item: Message, dst: &mut BytesMut) -> Result<(), Self::Error> {
        self.encoder.encode(item, dst)
    }
}

// ---------------------------------------------------------------------------
// Unit Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::conf::CelebornConf;
    use crate::metrics::Role;
    use crate::proto::file_meta::CompositeBuffer;
    use crate::transport::buffers::FileSegmentManagedBuffer;
    use futures::{SinkExt, StreamExt};
    use tempfile::NamedTempFile;
    use tokio_util::codec::Framed;

    fn encode_to_bytes(msg: Message) -> BytesMut {
        let mut encoder = MessageEncoder::new();
        let mut buf = BytesMut::new();
        encoder.encode(msg, &mut buf).expect("encode must succeed");
        buf
    }

    fn all_roundtrip_messages() -> Vec<Message> {
        vec![
            ChunkFetchRequest::new(StreamChunkSlice::new(42, 3)).into(),
            ChunkFetchRequest::new(StreamChunkSlice::with_range(99, 7, 128, 4096)).into(),
            ChunkFetchSuccess::new(
                StreamChunkSlice::with_range(7, 2, 16, 64),
                ManagedBuffer::from_static(b"chunk-payload-bytes"),
            )
            .into(),
            ChunkFetchSuccess::new(StreamChunkSlice::new(8, 0), ManagedBuffer::empty()).into(),
            ChunkFetchFailure::new(StreamChunkSlice::new(11, 5), "chunk not found").into(),
            RpcRequest::new(1001, ManagedBuffer::from_static(b"rpc-req-body")).into(),
            RpcRequest::new(1002, ManagedBuffer::empty()).into(),
            RpcResponse::new(1001, ManagedBuffer::from_static(b"rpc-resp-body")).into(),
            RpcResponse::new(1002, ManagedBuffer::empty()).into(),
            RpcFailure::new(1003, "boom: internal error").into(),
            OpenStream::new("app-1-0", "0-0-0", 0, 16).into(),
            StreamHandle::new(555, 12).into(),
            OneWayMessage::new(ManagedBuffer::from_static(b"fire-and-forget")).into(),
            OneWayMessage::new(ManagedBuffer::empty()).into(),
            PushData::with_request_id(
                77,
                0,
                "app-1-0",
                "3-1",
                ManagedBuffer::from_static(b"pushed-reduce-batch"),
            )
            .into(),
            PushData::new(1, "app-1-0", "3-1", ManagedBuffer::empty()).into(),
            PushMergedData::with_request_id(
                88,
                0,
                "app-2-3",
                vec!["0-0".to_string(), "1-0".to_string(), "2-1".to_string()],
                vec![0, 5, 11],
                ManagedBuffer::from_static(b"aaaaabbbbbbcccc"),
            )
            .into(),
            PushMergedData::new(1, "app-empty", vec![], vec![], ManagedBuffer::empty()).into(),
            RegionStart::new(0, "app-map-0", "4-0", 2, 5, true).into(),
            RegionStart::new(1, "app-map-0", "4-0", 2, 0, false).into(),
            RegionFinish::new(0, "app-map-0", "4-0", 2).into(),
            PushDataHandShake::new(0, "app-map-0", "4-0", 1, 64, 32768).into(),
            ReadAddCredit::new(9001, 16).into(),
            ReadData::new(9001, ManagedBuffer::from_static(b"map-partition-buffer")).into(),
            OpenStreamWithCredit::new("app-map-0", "4-0-0", 0, 3, 8).into(),
            BacklogAnnouncement::new(9001, 4).into(),
            TransportableError::new(9001, "disk read failed").into(),
            BufferStreamEnd::new(9001).into(),
            Heartbeat.into(),
            SubPartitionReadData::new(
                9002,
                17,
                ManagedBuffer::from_static(b"segment-subpartition-bytes"),
            )
            .into(),
        ]
    }

    #[test]
    fn message_type_wire_ids_match_celeborn_0_7_0() {
        let expected: &[(i8, MessageType)] = &[
            (0, MessageType::ChunkFetchRequest),
            (1, MessageType::ChunkFetchSuccess),
            (2, MessageType::ChunkFetchFailure),
            (3, MessageType::RpcRequest),
            (4, MessageType::RpcResponse),
            (5, MessageType::RpcFailure),
            (6, MessageType::OpenStream),
            (7, MessageType::StreamHandle),
            (9, MessageType::OneWayMessage),
            (11, MessageType::PushData),
            (12, MessageType::PushMergedData),
            (13, MessageType::RegionStart),
            (14, MessageType::RegionFinish),
            (15, MessageType::PushDataHandShake),
            (16, MessageType::ReadAddCredit),
            (17, MessageType::ReadData),
            (18, MessageType::OpenStreamWithCredit),
            (19, MessageType::BacklogAnnouncement),
            (20, MessageType::TransportableError),
            (21, MessageType::BufferStreamEnd),
            (22, MessageType::Heartbeat),
            (23, MessageType::SegmentStart),
            (24, MessageType::NotifyRequiredSegment),
            (25, MessageType::SubPartitionReadData),
        ];

        for &(id, variant) in expected {
            assert_eq!(variant.id(), id);
            assert_eq!(variant.wire_byte(), id as u8);
            assert_eq!(MessageType::from_id(id).unwrap(), variant);
            assert_eq!(MessageType::try_from(id as u8).unwrap(), variant);
        }

        assert!(matches!(
            MessageType::from_id(-1),
            Err(ProtocolError::UserTypeCannotBeDecoded)
        ));
        assert!(matches!(
            MessageType::try_from(0xFFu8),
            Err(ProtocolError::UserTypeCannotBeDecoded)
        ));
        for gap in [-128i8, -2, 8, 10, 26, 63, 127] {
            assert!(matches!(
                MessageType::from_id(gap),
                Err(ProtocolError::UnknownMessageType(x)) if x == gap
            ));
        }
    }

    #[test]
    fn exact_nine_byte_header_and_payload_layout() {
        // Verify exact big-endian wire bytes against Java MessageEncoder for PushData & Heartbeat.
        let push = PushData::with_request_id(
            0x0102_0304_0506_0708,
            1,
            "s1",
            "p2",
            ManagedBuffer::from_static(b"XYZ"),
        );
        let wire = encode_to_bytes(push.into());
        // Header fields: reqId(8) + mode(1) + len(4)+"s1"(2) + len(4)+"p2"(2) = 21 bytes
        let mut expected = Vec::new();
        expected.extend_from_slice(&21i32.to_be_bytes()); // message_size
        expected.push(11u8); // PUSH_DATA
        expected.extend_from_slice(&3i32.to_be_bytes()); // body_size
        expected.extend_from_slice(&0x0102_0304_0506_0708i64.to_be_bytes());
        expected.push(1u8);
        expected.extend_from_slice(&2i32.to_be_bytes());
        expected.extend_from_slice(b"s1");
        expected.extend_from_slice(&2i32.to_be_bytes());
        expected.extend_from_slice(b"p2");
        expected.extend_from_slice(b"XYZ");
        assert_eq!(wire.as_ref(), expected.as_slice());

        // Verify Heartbeat exact wire bytes: [0,0,0,1][22][0,0,0,0][0]
        let hb_wire = encode_to_bytes(Heartbeat.into());
        assert_eq!(hb_wire.as_ref(), &[0, 0, 0, 1, 22, 0, 0, 0, 0, 0]);

        // Verify SubPartitionReadData exact wire bytes:
        // message_size=12, type=25, body_size=4, streamId(8), subPartitionId(4), body(4)
        let sprd = SubPartitionReadData::new(0x1122, 7, ManagedBuffer::from_static(b"DATA"));
        let sprd_wire = encode_to_bytes(sprd.into());
        let mut exp_sprd = Vec::new();
        exp_sprd.extend_from_slice(&12i32.to_be_bytes());
        exp_sprd.push(25u8);
        exp_sprd.extend_from_slice(&4i32.to_be_bytes());
        exp_sprd.extend_from_slice(&0x1122i64.to_be_bytes());
        exp_sprd.extend_from_slice(&7i32.to_be_bytes());
        exp_sprd.extend_from_slice(b"DATA");
        assert_eq!(sprd_wire.as_ref(), exp_sprd.as_slice());

        // Verify RpcRequest includes 4-byte backwards-compat body length in header.
        let rpc = RpcRequest::new(55, ManagedBuffer::from_static(b"hello"));
        let rpc_wire = encode_to_bytes(rpc.into());
        let mut exp_rpc = Vec::new();
        exp_rpc.extend_from_slice(&12i32.to_be_bytes());
        exp_rpc.push(3u8);
        exp_rpc.extend_from_slice(&5i32.to_be_bytes());
        exp_rpc.extend_from_slice(&55i64.to_be_bytes());
        exp_rpc.extend_from_slice(&5i32.to_be_bytes());
        exp_rpc.extend_from_slice(b"hello");
        assert_eq!(rpc_wire.as_ref(), exp_rpc.as_slice());
    }

    #[test]
    fn roundtrip_all_messages_coalesced_and_byte_by_byte_fragmented() {
        let messages = all_roundtrip_messages();

        // 1) Coalesced into a single buffer.
        let mut combined = BytesMut::new();
        let mut encoder = MessageEncoder::new();
        for msg in &messages {
            encoder.encode(msg.clone(), &mut combined).unwrap();
        }

        let mut decoder = TransportFrameDecoder::new();
        let decoded = decoder.decode_all(&mut combined).unwrap();
        assert_eq!(decoded, messages);
        assert!(combined.is_empty());
        assert!(decoder.decode_eof(&mut combined).unwrap().is_none());

        // 2) Byte-by-byte fragmented delivery across header and payload boundaries.
        let mut wire = BytesMut::new();
        for msg in &messages {
            encoder.encode(msg.clone(), &mut wire).unwrap();
        }
        let mut rx_buf = BytesMut::new();
        let mut frag_decoder = TransportFrameDecoder::new();
        let mut frag_decoded = Vec::new();
        for &b in wire.as_ref() {
            rx_buf.put_u8(b);
            while let Some(msg) = frag_decoder.decode_frame(&mut rx_buf).unwrap() {
                frag_decoded.push(msg);
            }
        }
        assert_eq!(frag_decoded, messages);
        assert!(rx_buf.is_empty());
    }

    #[test]
    fn decode_body_false_strips_payloads_cleanly() {
        let msg: Message =
            PushData::with_request_id(1, 0, "s", "0-0", ManagedBuffer::from_static(b"discard-me"))
                .into();
        let mut wire = encode_to_bytes(msg);
        let mut decoder = TransportFrameDecoder::new().with_decode_body(false);
        let decoded = decoder.decode_frame(&mut wire).unwrap().unwrap();
        assert!(wire.is_empty());
        assert_eq!(decoded.body().unwrap().size(), 0);
    }

    #[test]
    fn standalone_to_byte_buffer_and_message_decoder_roundtrip() {
        let msg: Message = ChunkFetchFailure::new(StreamChunkSlice::new(10, 2), "err").into();
        let raw = msg.to_byte_buffer();
        assert_eq!(raw[0], MessageType::ChunkFetchFailure.wire_byte());
        let decoded = MessageDecoder::INSTANCE.decode_type_prefixed(raw).unwrap();
        assert_eq!(decoded, msg);

        // With body via Message::decode on contiguous payload.
        let rpc: Message = RpcResponse::new(9, ManagedBuffer::from_static(b"ok")).into();
        let mut contiguous = BytesMut::new();
        rpc.encode(&mut contiguous);
        contiguous.put_slice(b"ok");
        let decoded_rpc = MessageDecoder::INSTANCE
            .decode(MessageType::RpcResponse, contiguous.freeze())
            .unwrap();
        assert_eq!(decoded_rpc, rpc);
    }

    #[test]
    fn rejects_malformed_and_oversized_frames_without_panicking() {
        // Negative message_size
        let mut buf = BytesMut::new();
        buf.put_i32(-5);
        buf.put_u8(MessageType::Heartbeat.wire_byte());
        buf.put_i32(0);
        let mut dec = TransportFrameDecoder::new();
        assert!(matches!(
            dec.decode_frame(&mut buf),
            Err(ProtocolError::NegativeMessageSize(-5))
        ));

        // Zero message_size
        buf.clear();
        buf.put_i32(0);
        buf.put_u8(MessageType::Heartbeat.wire_byte());
        buf.put_i32(0);
        assert!(matches!(
            dec.decode_frame(&mut buf),
            Err(ProtocolError::ZeroMessageSize)
        ));

        // Negative body_size
        buf.clear();
        buf.put_i32(12);
        buf.put_u8(MessageType::RpcRequest.wire_byte());
        buf.put_i32(-1);
        assert!(matches!(
            dec.decode_frame(&mut buf),
            Err(ProtocolError::NegativeBodySize(-1))
        ));

        // Unknown frame type and -1 user type
        buf.clear();
        buf.put_i32(4);
        buf.put_u8(0xFF);
        buf.put_i32(0);
        assert!(matches!(
            dec.decode_frame(&mut buf),
            Err(ProtocolError::UserTypeCannotBeDecoded)
        ));

        buf.clear();
        buf.put_i32(4);
        buf.put_u8(10); // unassigned gap
        buf.put_i32(0);
        assert!(matches!(
            dec.decode_frame(&mut buf),
            Err(ProtocolError::UnknownMessageType(10))
        ));

        // Oversized frame rejected immediately after 9-byte header (no body bytes buffered)
        let mut small_dec = TransportFrameDecoder::with_max_frame_size(64);
        buf.clear();
        buf.put_i32(12);
        buf.put_u8(MessageType::RpcRequest.wire_byte());
        buf.put_i32(53); // 12 + 53 = 65 > 64
        assert!(matches!(
            small_dec.decode_frame(&mut buf),
            Err(ProtocolError::FrameTooLarge {
                frame_size: 65,
                max_frame_size: 64
            })
        ));

        // Sum overflow beyond i32::MAX
        let mut max_dec = TransportFrameDecoder::with_max_frame_size(MAX_PROTOCOL_FRAME_SIZE);
        buf.clear();
        buf.put_i32(i32::MAX);
        buf.put_u8(MessageType::RpcRequest.wire_byte());
        buf.put_i32(i32::MAX);
        assert!(matches!(
            max_dec.decode_frame(&mut buf),
            Err(ProtocolError::FrameTooLarge { .. })
        ));

        // Non-zero body on bodyless message
        buf.clear();
        buf.put_i32(1);
        buf.put_u8(MessageType::Heartbeat.wire_byte());
        buf.put_i32(4);
        assert!(matches!(
            dec.decode_frame(&mut buf),
            Err(ProtocolError::UnexpectedBody {
                msg_type: MessageType::Heartbeat,
                body_size: 4
            })
        ));

        // Unsupported raw binary frame type (SegmentStart = 23)
        buf.clear();
        buf.put_i32(4);
        buf.put_u8(MessageType::SegmentStart.wire_byte());
        buf.put_i32(0);
        buf.put_i32(0);
        assert!(matches!(
            dec.decode_frame(&mut buf),
            Err(ProtocolError::UnsupportedMessageType(
                MessageType::SegmentStart
            ))
        ));

        // Truncated header fields inside a complete frame
        buf.clear();
        buf.put_i32(5); // RpcRequest needs 12
        buf.put_u8(MessageType::RpcRequest.wire_byte());
        buf.put_i32(0);
        buf.put_slice(&[0u8; 5]);
        assert!(matches!(
            dec.decode_frame(&mut buf),
            Err(ProtocolError::TruncatedMessage { .. })
        ));

        // Trailing bytes inside message header
        buf.clear();
        buf.put_i32(16); // StreamHandle is 12 bytes
        buf.put_u8(MessageType::StreamHandle.wire_byte());
        buf.put_i32(0);
        buf.put_i64(1);
        buf.put_i32(2);
        buf.put_i32(0xDEAD);
        assert!(matches!(
            dec.decode_frame(&mut buf),
            Err(ProtocolError::TrailingHeaderBytes {
                msg_type: MessageType::StreamHandle,
                trailing: 4
            })
        ));

        // Crafted OOM-bomb string/array length prefix (0x7FFF_FFFF) in small frame
        buf.clear();
        buf.put_i32(12);
        buf.put_u8(MessageType::RpcFailure.wire_byte());
        buf.put_i32(0);
        buf.put_i64(1);
        buf.put_i32(i32::MAX); // claims 2 GiB string with 0 bytes left
        assert!(matches!(
            dec.decode_frame(&mut buf),
            Err(ProtocolError::InvalidLengthPrefix { .. })
        ));

        // Crafted negative string length
        buf.clear();
        buf.put_i32(12);
        buf.put_u8(MessageType::RpcFailure.wire_byte());
        buf.put_i32(0);
        buf.put_i64(1);
        buf.put_i32(-10);
        assert!(matches!(
            dec.decode_frame(&mut buf),
            Err(ProtocolError::InvalidLengthPrefix { .. })
        ));

        // Crafted OOM-bomb StringArrays / IntArrays in PushMergedData
        buf.clear();
        buf.put_i32(8 + 1 + 4 + 4); // reqId + mode + empty shuffleKey + huge partitionIds count
        buf.put_u8(MessageType::PushMergedData.wire_byte());
        buf.put_i32(0);
        buf.put_i64(1);
        buf.put_u8(0);
        buf.put_i32(0); // empty shuffleKey
        buf.put_i32(100_000_000); // huge count
        assert!(matches!(
            dec.decode_frame(&mut buf),
            Err(ProtocolError::InvalidLengthPrefix { .. })
        ));

        // Invalid UTF-8 in String field
        buf.clear();
        buf.put_i32(8 + 4 + 2);
        buf.put_u8(MessageType::RpcFailure.wire_byte());
        buf.put_i32(0);
        buf.put_i64(7);
        buf.put_i32(2);
        buf.put_slice(&[0xFF, 0xFE]);
        assert!(matches!(
            dec.decode_frame(&mut buf),
            Err(ProtocolError::InvalidUtf8 { .. })
        ));

        // Incomplete frame at EOF
        let mut eof_dec = TransportFrameDecoder::new();
        buf.clear();
        buf.put_i32(12);
        buf.put_u8(MessageType::StreamHandle.wire_byte());
        buf.put_i32(0);
        buf.put_i64(1); // missing last 4 bytes
        assert!(eof_dec.decode(&mut buf).unwrap().is_none());
        assert!(matches!(
            eof_dec.decode_eof(&mut buf),
            Err(ProtocolError::UnexpectedEof(_))
        ));
    }

    #[tokio::test]
    async fn message_with_header_and_ssl_encoder_stream_file_segments_with_metrics() {
        let mut tmp = NamedTempFile::new().unwrap();
        let payload: Vec<u8> = (0..(200 * 1024)).map(|i| (i % 251) as u8).collect();
        tmp.write_all(&payload).unwrap();
        tmp.flush().unwrap();

        let seg = FileSegmentManagedBuffer::with_chunk_size(tmp.path(), 1024, 150 * 1024, 8 * 1024);
        let expected_body = &payload[1024..1024 + 150 * 1024];

        // Configure AbstractSource with FetchChunkTransferTime + FetchChunkTransferSize
        let conf = CelebornConf::new();
        let source = Arc::new(AbstractSource::new(&conf, Role::WORKER, "worker"));
        source.add_timer(FETCH_CHUNK_TRANSFER_TIME);
        source.add_histogram(FETCH_CHUNK_TRANSFER_SIZE);

        let encoder = MessageEncoder::new().with_source(Arc::clone(&source));
        let msg: Message = ChunkFetchSuccess::new(
            StreamChunkSlice::with_range(123, 4, 1024, 150 * 1024),
            ManagedBuffer::from_file_segment(seg.clone()),
        )
        .into();

        // 1) Async plaintext MessageWithHeader write_to
        let mut wire_plain = Vec::new();
        let written = encoder
            .write_message(msg.clone(), &mut wire_plain)
            .await
            .unwrap();
        assert_eq!(written, (FRAME_HEADER_SIZE + 20 + 150 * 1024) as u64);

        let mut plain_buf = BytesMut::from(wire_plain.as_slice());
        let mut frame_dec = TransportFrameDecoder::new();
        let decoded = frame_dec.decode_frame(&mut plain_buf).unwrap().unwrap();
        assert!(plain_buf.is_empty());
        assert_eq!(
            decoded.body().unwrap().to_bytes().unwrap().as_ref(),
            expected_body
        );

        // Verify metrics were recorded for file transfer.
        assert!(source.get_metrics().contains(FETCH_CHUNK_TRANSFER_SIZE));

        // 2) Sync MessageWithHeader transfer_to with position validation
        let mut mwh = encoder.encode_message(msg.clone()).unwrap();
        let mut sync_out = Vec::new();
        assert!(matches!(
            mwh.transfer_to(&mut sync_out, 1),
            Err(ProtocolError::InvalidTransferPosition {
                expected: 0,
                actual: 1
            })
        ));
        while !mwh.is_complete() {
            let pos = mwh.transferred();
            let n = mwh.transfer_to(&mut sync_out, pos).unwrap();
            assert!(n > 0);
        }
        assert_eq!(sync_out, wire_plain);

        // 3) SslMessageEncoder / EncryptedMessageWithHeader bounded chunk streaming
        let ssl_encoder = SslMessageEncoder::with_limits(DEFAULT_MAX_FRAME_SIZE, 16 * 1024);
        let mut encrypted = ssl_encoder.encode_message_async(msg).await.unwrap();
        let mut wire_ssl = Vec::new();
        let mut chunk_count = 0usize;
        while let Some(chunk) = encrypted.read_chunk().await.unwrap() {
            assert!(chunk.len() <= 16 * 1024);
            wire_ssl.extend_from_slice(&chunk);
            chunk_count += 1;
        }
        assert!(encrypted.is_end_of_input());
        assert_eq!(encrypted.progress(), encrypted.length());
        assert!(chunk_count > 10);
        assert_eq!(wire_ssl, wire_plain);
    }

    #[tokio::test]
    async fn encoders_convert_broken_response_body_into_failure_response() {
        let missing_seg = FileSegmentManagedBuffer::with_chunk_size(
            "/nonexistent/celeborn/missing_shuffle_file",
            0,
            4096,
            8 * 1024,
        );

        let chunk_resp: Message = ChunkFetchSuccess::new(
            StreamChunkSlice::new(77, 2),
            ManagedBuffer::from_file_segment(missing_seg.clone()),
        )
        .into();

        // Plaintext MessageEncoder converts ChunkFetchSuccess -> ChunkFetchFailure
        let mut plain_wire = Vec::new();
        MessageEncoder::new()
            .write_message(chunk_resp.clone(), &mut plain_wire)
            .await
            .unwrap();
        let mut plain_buf = BytesMut::from(plain_wire.as_slice());
        let decoded = TransportFrameDecoder::new()
            .decode_frame(&mut plain_buf)
            .unwrap()
            .unwrap();
        match decoded {
            Message::Response(ResponseMessage::ChunkFetchFailure(f)) => {
                assert_eq!(f.stream_chunk_slice, StreamChunkSlice::new(77, 2));
                assert!(!f.error_string.is_empty());
            }
            other => panic!("expected ChunkFetchFailure, got {other:?}"),
        }

        // SslMessageEncoder converts RpcResponse -> RpcFailure
        let rpc_resp: Message =
            RpcResponse::new(505, ManagedBuffer::from_file_segment(missing_seg.clone())).into();
        let mut ssl_wire = Vec::new();
        SslMessageEncoder::new()
            .write_message(rpc_resp, &mut ssl_wire)
            .await
            .unwrap();
        let mut ssl_buf = BytesMut::from(ssl_wire.as_slice());
        let decoded_rpc = TransportFrameDecoder::new()
            .decode_frame(&mut ssl_buf)
            .unwrap()
            .unwrap();
        match decoded_rpc {
            Message::Response(ResponseMessage::RpcFailure(f)) => {
                assert_eq!(f.request_id, 505);
                assert!(!f.error_string.is_empty());
            }
            other => panic!("expected RpcFailure, got {other:?}"),
        }

        // RequestMessage (PushData) propagates the error instead of synthesizing a failure response.
        let push_req: Message =
            PushData::new(0, "s", "0-0", ManagedBuffer::from_file_segment(missing_seg)).into();
        assert!(MessageEncoder::new()
            .encode_message(push_req.clone())
            .is_err());
        assert!(SslMessageEncoder::new().encode_message(push_req).is_err());
    }

    #[tokio::test]
    async fn tokio_framed_transport_codec_and_composite_buffer_roundtrip() {
        let (client_io, server_io) = tokio::io::duplex(4096);
        let mut client = Framed::new(client_io, TransportCodec::new());
        let mut server = Framed::new(server_io, TransportCodec::new());

        let mut comp = CompositeBuffer::new();
        comp.push(Bytes::from_static(b"part-1-"));
        comp.push(Bytes::from_static(b"part-2"));

        let req: Message = PushData::with_request_id(
            12,
            0,
            "app-framed-0",
            "1-0",
            ManagedBuffer::from_composite(comp),
        )
        .into();
        let resp: Message = RpcResponse::new(12, ManagedBuffer::from_static(b"ack-ok")).into();

        client.send(req).await.unwrap();
        let received_req = server.next().await.unwrap().unwrap();
        assert_eq!(
            received_req.body().unwrap().to_bytes().unwrap().as_ref(),
            b"part-1-part-2"
        );

        server.send(resp.clone()).await.unwrap();
        let received_resp = client.next().await.unwrap().unwrap();
        assert_eq!(received_resp, resp);
    }

    #[test]
    fn proto_conversions_and_conf_wiring() {
        let slice = StreamChunkSlice::with_range(10, 2, 64, 512);
        assert_eq!(StreamChunkSlice::from_proto(&slice.to_proto()), slice);

        let backlog = BacklogAnnouncement::new(33, 9);
        assert_eq!(
            BacklogAnnouncement::from_proto(&backlog.to_proto()),
            backlog
        );

        let end = BufferStreamEnd::from_proto(&PbBufferStreamEnd {
            stream_type: 1,
            stream_id: 44,
        });
        assert_eq!(end, BufferStreamEnd::new(44));

        let err = TransportableError::from_proto(&PbTransportableError {
            stream_id: 55,
            message: "stream broken".to_string(),
        });
        assert_eq!(err.stream_id(), 55);
        assert_eq!(err.error_message_str(), "stream broken");

        let conf = CelebornConf::new();
        let tconf = TransportConf::new("fetch", conf);
        let dec = TransportFrameDecoder::from_transport_conf(&tconf);
        let enc = MessageEncoder::from_transport_conf(&tconf);
        let ssl = SslMessageEncoder::from_transport_conf(&tconf);
        assert_eq!(dec.max_frame_size(), DEFAULT_MAX_FRAME_SIZE);
        assert_eq!(enc.max_frame_size(), DEFAULT_MAX_FRAME_SIZE);
        assert_eq!(
            ssl.max_encrypted_block_size(),
            DEFAULT_FILE_STREAM_CHUNK_SIZE
        );
    }

    #[tokio::test]
    async fn encoder_limits_failure_responses_and_in_memory_ssl_chunking() {
        // Encoder rejects frames exceeding configured max_frame_size.
        let small_enc = MessageEncoder::with_max_frame_size(32);
        let big_rpc: Message = RpcRequest::new(1, ManagedBuffer::from_vec(vec![0xAB; 40])).into();
        assert!(matches!(
            small_enc.encode_message(big_rpc),
            Err(ProtocolError::FrameTooLarge {
                frame_size: 52,
                max_frame_size: 32
            })
        ));

        // Failure responses do not support create_failure_response.
        let rpc_fail = ResponseMessage::RpcFailure(RpcFailure::new(1, "err"));
        assert!(matches!(
            rpc_fail.create_failure_response("nested"),
            Err(ProtocolError::UnsupportedFailureResponse(
                MessageType::RpcFailure
            ))
        ));

        // Attaching a body to a bodyless message returns MessageHasNoBody.
        let mut hb: Message = Heartbeat.into();
        assert!(matches!(
            hb.set_body(ManagedBuffer::empty()),
            Err(ProtocolError::MessageHasNoBody(MessageType::Heartbeat))
        ));

        // SslMessageEncoder coalesces small in-memory payloads into 1 chunk,
        // and splits large in-memory payloads into <= max_encrypted_block_size chunks.
        let ssl = SslMessageEncoder::with_limits(DEFAULT_MAX_FRAME_SIZE, 4 * 1024);
        let small_msg: Message = RpcRequest::new(7, ManagedBuffer::from_static(b"tiny")).into();
        let mut enc_small = ssl.encode_message(small_msg.clone()).unwrap();
        let first = enc_small.read_chunk().await.unwrap().unwrap();
        assert!(enc_small.read_chunk().await.unwrap().is_none());
        assert!(enc_small.is_end_of_input());
        let mut dec_buf = BytesMut::from(first.as_ref());
        assert_eq!(
            TransportFrameDecoder::new()
                .decode_frame(&mut dec_buf)
                .unwrap()
                .unwrap(),
            small_msg
        );

        let large_body = vec![0x5Au8; 10 * 1024 + 123];
        let large_msg: Message =
            PushData::with_request_id(9, 0, "s", "p", ManagedBuffer::from_vec(large_body.clone()))
                .into();
        let mut enc_large = ssl.encode_message(large_msg.clone()).unwrap();
        let mut wire = BytesMut::new();
        let mut chunks = 0usize;
        while let Some(chunk) = enc_large.read_chunk().await.unwrap() {
            assert!(chunk.len() <= 4 * 1024);
            wire.put_slice(&chunk);
            chunks += 1;
        }
        assert!(chunks >= 4);
        assert_eq!(
            TransportFrameDecoder::new()
                .decode_frame(&mut wire)
                .unwrap()
                .unwrap(),
            large_msg
        );
    }
}
