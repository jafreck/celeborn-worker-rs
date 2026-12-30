//! Wire-exact `TransportMessage` framing, `SerdeVersion` (V1/V2), and `TransportMessagesHelper`.

use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use prost::Message as ProstMessage;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tracing::error;

use crate::proto::pb::{
    MessageType, PbApplicationMeta, PbApplicationMetaRequest, PbAuthenticationInitiationRequest,
    PbAuthenticationInitiationResponse, PbBacklogAnnouncement, PbBufferStreamEnd,
    PbChunkFetchRequest, PbGetShuffleId, PbGetShuffleIdResponse, PbNotifyRequiredSegment,
    PbOpenStream, PbOpenStreamList, PbOpenStreamListResponse, PbPushDataHandShake,
    PbPushMergedDataSplitPartitionInfo, PbReadAddCredit, PbRegionFinish, PbRegionStart,
    PbRegisterApplicationRequest, PbRegisterApplicationResponse,
    PbReportBarrierStageAttemptFailure, PbReportBarrierStageAttemptFailureResponse,
    PbReportShuffleFetchFailure, PbReportShuffleFetchFailureResponse, PbSaslRequest,
    PbSegmentStart, PbStreamChunkSlice, PbStreamHandler, PbTransportableError,
};

/// Serialization version indicator used in Celeborn RPC framing.
///
/// Mirrors `org.apache.celeborn.common.network.protocol.SerdeVersion`:
/// - `V1` (`0xAC`): Java `ObjectOutputStream` serialization (first byte of stream magic `0xACED`).
/// - `V2` (`0xFF`): Language-agnostic framing used by C++ clients.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[repr(u8)]
pub enum SerdeVersion {
    /// Legacy Java serialization stack (leading magic byte `0xAC`).
    #[default]
    V1 = 0xAC,
    /// Language-agnostic framing for C++ clients (leading marker byte `0xFF`).
    V2 = 0xFF,
}

impl SerdeVersion {
    /// Returns the single-byte wire marker (`0xAC` for `V1`, `0xFF` for `V2`).
    #[inline]
    pub const fn marker(self) -> u8 {
        self as u8
    }

    /// Parses a `SerdeVersion` from its single-byte wire marker.
    #[inline]
    pub const fn from_marker(marker: u8) -> Option<Self> {
        match marker {
            0xAC => Some(Self::V1),
            0xFF => Some(Self::V2),
            _ => None,
        }
    }
}

impl From<SerdeVersion> for u8 {
    #[inline]
    fn from(version: SerdeVersion) -> Self {
        version.marker()
    }
}

impl TryFrom<u8> for SerdeVersion {
    type Error = TransportMessageError;

    #[inline]
    fn try_from(marker: u8) -> Result<Self, Self::Error> {
        Self::from_marker(marker).ok_or(TransportMessageError::InvalidSerdeVersionMarker(marker))
    }
}

impl fmt::Display for SerdeVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::V1 => f.write_str("V1"),
            Self::V2 => f.write_str("V2"),
        }
    }
}

/// Errors produced when encoding, decoding, or parsing a [`TransportMessage`].
#[derive(Debug, Error)]
pub enum TransportMessageError {
    /// Buffer did not contain the full 8-byte `[message_type:i32][payload_len:i32]` header.
    #[error("truncated TransportMessage header: expected 8 bytes, got {available}")]
    TruncatedHeader { available: usize },

    /// `message_type_value` does not correspond to any known [`MessageType`] variant.
    #[error("decode failed, fallback to legacy messages: unknown MessageType {0}")]
    UnknownMessageType(i32),

    /// `payload_len` field in header was negative.
    #[error("invalid negative TransportMessage payload length: {0}")]
    NegativePayloadLength(i32),

    /// Payload length exceeded `i32::MAX` when encoding.
    #[error("TransportMessage payload too large to encode: {0} bytes")]
    PayloadTooLarge(usize),

    /// Buffer did not contain all bytes declared by `payload_len`.
    #[error("truncated TransportMessage payload: expected {expected} bytes, got {available}")]
    TruncatedPayload { expected: usize, available: usize },

    /// Leading marker byte did not match a valid [`SerdeVersion`].
    #[error("invalid SerdeVersion marker byte: 0x{0:02x}")]
    InvalidSerdeVersionMarker(u8),

    /// Expected `SerdeVersion::V2` (`0xFF`) leading byte when decoding a V2 frame.
    #[error("expected SerdeVersion::V2 marker (0xff), got {0:?}")]
    UnexpectedSerdeVersion(Option<u8>),

    /// `get_parsed_payload` was called on a [`MessageType`] outside its supported dispatch table.
    #[error("unexpected TransportMessage type for get_parsed_payload: {0}")]
    UnexpectedMessageType(i32),

    /// Protobuf payload could not be decoded.
    #[error("failed to decode protobuf payload: {0}")]
    ProtobufDecode(#[from] prost::DecodeError),
}

/// Typed result returned by [`TransportMessage::get_parsed_payload`], matching the exact
/// `switch (messageTypeValue)` table in Java `TransportMessage.getParsedPayload()`.
#[derive(Debug, Clone, PartialEq)]
pub enum ParsedPayload {
    OpenStream(PbOpenStream),
    StreamHandler(PbStreamHandler),
    PushDataHandShake(PbPushDataHandShake),
    RegionStart(PbRegionStart),
    RegionFinish(PbRegionFinish),
    BacklogAnnouncement(PbBacklogAnnouncement),
    BufferStreamEnd(PbBufferStreamEnd),
    ReadAddCredit(PbReadAddCredit),
    StreamChunkSlice(PbStreamChunkSlice),
    ChunkFetchRequest(PbChunkFetchRequest),
    TransportableError(PbTransportableError),
    GetShuffleId(PbGetShuffleId),
    GetShuffleIdResponse(PbGetShuffleIdResponse),
    ReportShuffleFetchFailure(PbReportShuffleFetchFailure),
    ReportShuffleFetchFailureResponse(PbReportShuffleFetchFailureResponse),
    ReportBarrierStageAttemptFailure(PbReportBarrierStageAttemptFailure),
    ReportBarrierStageAttemptFailureResponse(PbReportBarrierStageAttemptFailureResponse),
    SaslRequest(PbSaslRequest),
    AuthenticationInitiationRequest(PbAuthenticationInitiationRequest),
    AuthenticationInitiationResponse(PbAuthenticationInitiationResponse),
    RegisterApplicationRequest(PbRegisterApplicationRequest),
    RegisterApplicationResponse(PbRegisterApplicationResponse),
    ApplicationMeta(PbApplicationMeta),
    ApplicationMetaRequest(PbApplicationMetaRequest),
    BatchOpenStream(PbOpenStreamList),
    BatchOpenStreamResponse(PbOpenStreamListResponse),
    SegmentStart(PbSegmentStart),
    NotifyRequiredSegment(PbNotifyRequiredSegment),
    PushMergedDataSplitPartitionInfo(PbPushMergedDataSplitPartitionInfo),
}

impl ParsedPayload {
    /// Returns the corresponding [`MessageType`] for this parsed payload.
    pub const fn message_type(&self) -> MessageType {
        match self {
            Self::OpenStream(_) => MessageType::OpenStream,
            Self::StreamHandler(_) => MessageType::StreamHandler,
            Self::PushDataHandShake(_) => MessageType::PushDataHandShake,
            Self::RegionStart(_) => MessageType::RegionStart,
            Self::RegionFinish(_) => MessageType::RegionFinish,
            Self::BacklogAnnouncement(_) => MessageType::BacklogAnnouncement,
            Self::BufferStreamEnd(_) => MessageType::BufferStreamEnd,
            Self::ReadAddCredit(_) => MessageType::ReadAddCredit,
            Self::StreamChunkSlice(_) => MessageType::StreamChunkSlice,
            Self::ChunkFetchRequest(_) => MessageType::ChunkFetchRequest,
            Self::TransportableError(_) => MessageType::TransportableError,
            Self::GetShuffleId(_) => MessageType::GetShuffleId,
            Self::GetShuffleIdResponse(_) => MessageType::GetShuffleIdResponse,
            Self::ReportShuffleFetchFailure(_) => MessageType::ReportShuffleFetchFailure,
            Self::ReportShuffleFetchFailureResponse(_) => {
                MessageType::ReportShuffleFetchFailureResponse
            }
            Self::ReportBarrierStageAttemptFailure(_) => {
                MessageType::ReportBarrierStageAttemptFailure
            }
            Self::ReportBarrierStageAttemptFailureResponse(_) => {
                MessageType::ReportBarrierStageAttemptFailureResponse
            }
            Self::SaslRequest(_) => MessageType::SaslRequest,
            Self::AuthenticationInitiationRequest(_) => {
                MessageType::AuthenticationInitiationRequest
            }
            Self::AuthenticationInitiationResponse(_) => {
                MessageType::AuthenticationInitiationResponse
            }
            Self::RegisterApplicationRequest(_) => MessageType::RegisterApplicationRequest,
            Self::RegisterApplicationResponse(_) => MessageType::RegisterApplicationResponse,
            Self::ApplicationMeta(_) => MessageType::ApplicationMeta,
            Self::ApplicationMetaRequest(_) => MessageType::ApplicationMetaRequest,
            Self::BatchOpenStream(_) => MessageType::BatchOpenStream,
            Self::BatchOpenStreamResponse(_) => MessageType::BatchOpenStreamResponse,
            Self::SegmentStart(_) => MessageType::SegmentStart,
            Self::NotifyRequiredSegment(_) => MessageType::NotifyRequiredSegment,
            Self::PushMergedDataSplitPartitionInfo(_) => {
                MessageType::PushMergedDataSplitPartitionInfo
            }
        }
    }

    /// Encodes this payload into a [`TransportMessage`] with [`SerdeVersion::V1`].
    pub fn to_transport_message(&self) -> TransportMessage {
        self.to_transport_message_with_version(SerdeVersion::V1)
    }

    /// Encodes this payload into a [`TransportMessage`] with the given [`SerdeVersion`].
    pub fn to_transport_message_with_version(
        &self,
        serde_version: SerdeVersion,
    ) -> TransportMessage {
        let payload = match self {
            Self::OpenStream(m) => m.encode_to_vec(),
            Self::StreamHandler(m) => m.encode_to_vec(),
            Self::PushDataHandShake(m) => m.encode_to_vec(),
            Self::RegionStart(m) => m.encode_to_vec(),
            Self::RegionFinish(m) => m.encode_to_vec(),
            Self::BacklogAnnouncement(m) => m.encode_to_vec(),
            Self::BufferStreamEnd(m) => m.encode_to_vec(),
            Self::ReadAddCredit(m) => m.encode_to_vec(),
            Self::StreamChunkSlice(m) => m.encode_to_vec(),
            Self::ChunkFetchRequest(m) => m.encode_to_vec(),
            Self::TransportableError(m) => m.encode_to_vec(),
            Self::GetShuffleId(m) => m.encode_to_vec(),
            Self::GetShuffleIdResponse(m) => m.encode_to_vec(),
            Self::ReportShuffleFetchFailure(m) => m.encode_to_vec(),
            Self::ReportShuffleFetchFailureResponse(m) => m.encode_to_vec(),
            Self::ReportBarrierStageAttemptFailure(m) => m.encode_to_vec(),
            Self::ReportBarrierStageAttemptFailureResponse(m) => m.encode_to_vec(),
            Self::SaslRequest(m) => m.encode_to_vec(),
            Self::AuthenticationInitiationRequest(m) => m.encode_to_vec(),
            Self::AuthenticationInitiationResponse(m) => m.encode_to_vec(),
            Self::RegisterApplicationRequest(m) => m.encode_to_vec(),
            Self::RegisterApplicationResponse(m) => m.encode_to_vec(),
            Self::ApplicationMeta(m) => m.encode_to_vec(),
            Self::ApplicationMetaRequest(m) => m.encode_to_vec(),
            Self::BatchOpenStream(m) => m.encode_to_vec(),
            Self::BatchOpenStreamResponse(m) => m.encode_to_vec(),
            Self::SegmentStart(m) => m.encode_to_vec(),
            Self::NotifyRequiredSegment(m) => m.encode_to_vec(),
            Self::PushMergedDataSplitPartitionInfo(m) => m.encode_to_vec(),
        };
        TransportMessage::with_version(self.message_type(), payload, serde_version)
    }
}

/// Wire-exact Celeborn `TransportMessage` envelope.
///
/// Mirrors `org.apache.celeborn.common.network.protocol.TransportMessage`.
///
/// Binary wire layout (`to_bytes` / `from_bytes`):
/// - `[message_type_value: big-endian i32]` (4 bytes)
/// - `[payload_len: big-endian i32]` (4 bytes)
/// - `[payload: payload_len bytes]` (encoded protobuf message)
///
/// When carried inside a `SerdeVersion::V2` RPC frame, a single `0xFF` marker byte precedes the
/// binary layout above. When carried inside a `SerdeVersion::V1` Java `ObjectOutputStream` frame,
/// the Java serialization class descriptor uses [`TransportMessage::SERIAL_VERSION_UID`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransportMessage {
    message_type_value: i32,
    payload: Bytes,
    serde_version: SerdeVersion,
}

impl TransportMessage {
    /// Java `Serializable` `serialVersionUID` for
    /// `org.apache.celeborn.common.network.protocol.TransportMessage`.
    pub const SERIAL_VERSION_UID: i64 = -3259000920699629773;

    /// Binary header size in bytes: `message_type_value` (4) + `payload_len` (4).
    pub const HEADER_SIZE: usize = 8;

    /// Constructs a new `TransportMessage` with default [`SerdeVersion::V1`].
    #[inline]
    pub fn new(message_type: MessageType, payload: impl Into<Bytes>) -> Self {
        Self::with_version(message_type, payload, SerdeVersion::V1)
    }

    /// Constructs a new `TransportMessage` with an explicit [`SerdeVersion`].
    #[inline]
    pub fn with_version(
        message_type: MessageType,
        payload: impl Into<Bytes>,
        serde_version: SerdeVersion,
    ) -> Self {
        Self {
            message_type_value: message_type as i32,
            payload: payload.into(),
            serde_version,
        }
    }

    /// Constructs a `TransportMessage` from a raw `message_type_value` integer (for example when
    /// deserialized from Java `ObjectInputStream` where `type` is `transient`).
    #[inline]
    pub fn from_raw(
        message_type_value: i32,
        payload: impl Into<Bytes>,
        serde_version: SerdeVersion,
    ) -> Self {
        Self {
            message_type_value,
            payload: payload.into(),
            serde_version,
        }
    }

    /// Encodes a protobuf message into a `TransportMessage` with [`SerdeVersion::V1`].
    pub fn from_proto<M: ProstMessage>(message_type: MessageType, msg: &M) -> Self {
        Self::from_proto_with_version(message_type, msg, SerdeVersion::V1)
    }

    /// Encodes a protobuf message into a `TransportMessage` with an explicit [`SerdeVersion`].
    pub fn from_proto_with_version<M: ProstMessage>(
        message_type: MessageType,
        msg: &M,
        serde_version: SerdeVersion,
    ) -> Self {
        let mut buf = BytesMut::with_capacity(msg.encoded_len());
        // Encoding into a BytesMut never fails unless out of memory.
        msg.encode(&mut buf)
            .expect("encoding protobuf into BytesMut is infallible");
        Self::with_version(message_type, buf.freeze(), serde_version)
    }

    /// Returns the parsed [`MessageType`], or `None` if `message_type_value` is unrecognized.
    #[inline]
    pub fn message_type(&self) -> Option<MessageType> {
        MessageType::try_from(self.message_type_value).ok()
    }

    /// Returns the raw integer `messageTypeValue`.
    #[inline]
    pub const fn message_type_value(&self) -> i32 {
        self.message_type_value
    }

    /// Returns the raw protobuf payload slice.
    #[inline]
    pub fn payload(&self) -> &[u8] {
        self.payload.as_ref()
    }

    /// Returns a reference to the underlying zero-copy [`Bytes`] payload.
    #[inline]
    pub fn payload_bytes(&self) -> &Bytes {
        &self.payload
    }

    /// Consumes the message and returns the underlying [`Bytes`] payload.
    #[inline]
    pub fn into_payload(self) -> Bytes {
        self.payload
    }

    /// Returns the [`SerdeVersion`] associated with this message.
    #[inline]
    pub const fn serde_version(&self) -> SerdeVersion {
        self.serde_version
    }

    /// Returns the exact binary wire size (`8 + payload.len()`).
    #[inline]
    pub fn encoded_len(&self) -> usize {
        Self::HEADER_SIZE + self.payload.len()
    }

    /// Decodes the protobuf payload into any `prost::Message` type `M`.
    pub fn parse_payload<M: ProstMessage + Default>(&self) -> Result<M, TransportMessageError> {
        M::decode(self.payload.as_ref()).map_err(TransportMessageError::ProtobufDecode)
    }

    /// Parses the payload using the dispatch table from Java `TransportMessage.getParsedPayload()`.
    pub fn get_parsed_payload(&self) -> Result<ParsedPayload, TransportMessageError> {
        let msg_type = MessageType::try_from(self.message_type_value)
            .map_err(|_| TransportMessageError::UnexpectedMessageType(self.message_type_value))?;

        let parsed = match msg_type {
            MessageType::OpenStream => ParsedPayload::OpenStream(self.parse_payload()?),
            MessageType::StreamHandler => ParsedPayload::StreamHandler(self.parse_payload()?),
            MessageType::PushDataHandShake => {
                ParsedPayload::PushDataHandShake(self.parse_payload()?)
            }
            MessageType::RegionStart => ParsedPayload::RegionStart(self.parse_payload()?),
            MessageType::RegionFinish => ParsedPayload::RegionFinish(self.parse_payload()?),
            MessageType::BacklogAnnouncement => {
                ParsedPayload::BacklogAnnouncement(self.parse_payload()?)
            }
            MessageType::BufferStreamEnd => ParsedPayload::BufferStreamEnd(self.parse_payload()?),
            MessageType::ReadAddCredit => ParsedPayload::ReadAddCredit(self.parse_payload()?),
            MessageType::StreamChunkSlice => ParsedPayload::StreamChunkSlice(self.parse_payload()?),
            MessageType::ChunkFetchRequest => {
                ParsedPayload::ChunkFetchRequest(self.parse_payload()?)
            }
            MessageType::TransportableError => {
                ParsedPayload::TransportableError(self.parse_payload()?)
            }
            MessageType::GetShuffleId => ParsedPayload::GetShuffleId(self.parse_payload()?),
            MessageType::GetShuffleIdResponse => {
                ParsedPayload::GetShuffleIdResponse(self.parse_payload()?)
            }
            MessageType::ReportShuffleFetchFailure => {
                ParsedPayload::ReportShuffleFetchFailure(self.parse_payload()?)
            }
            MessageType::ReportShuffleFetchFailureResponse => {
                ParsedPayload::ReportShuffleFetchFailureResponse(self.parse_payload()?)
            }
            MessageType::ReportBarrierStageAttemptFailure => {
                ParsedPayload::ReportBarrierStageAttemptFailure(self.parse_payload()?)
            }
            MessageType::ReportBarrierStageAttemptFailureResponse => {
                ParsedPayload::ReportBarrierStageAttemptFailureResponse(self.parse_payload()?)
            }
            MessageType::SaslRequest => ParsedPayload::SaslRequest(self.parse_payload()?),
            MessageType::AuthenticationInitiationRequest => {
                ParsedPayload::AuthenticationInitiationRequest(self.parse_payload()?)
            }
            MessageType::AuthenticationInitiationResponse => {
                ParsedPayload::AuthenticationInitiationResponse(self.parse_payload()?)
            }
            MessageType::RegisterApplicationRequest => {
                ParsedPayload::RegisterApplicationRequest(self.parse_payload()?)
            }
            MessageType::RegisterApplicationResponse => {
                ParsedPayload::RegisterApplicationResponse(self.parse_payload()?)
            }
            MessageType::ApplicationMeta => ParsedPayload::ApplicationMeta(self.parse_payload()?),
            MessageType::ApplicationMetaRequest => {
                ParsedPayload::ApplicationMetaRequest(self.parse_payload()?)
            }
            MessageType::BatchOpenStream => ParsedPayload::BatchOpenStream(self.parse_payload()?),
            MessageType::BatchOpenStreamResponse => {
                ParsedPayload::BatchOpenStreamResponse(self.parse_payload()?)
            }
            MessageType::SegmentStart => ParsedPayload::SegmentStart(self.parse_payload()?),
            MessageType::NotifyRequiredSegment => {
                ParsedPayload::NotifyRequiredSegment(self.parse_payload()?)
            }
            MessageType::PushMergedDataSplitPartitionInfo => {
                ParsedPayload::PushMergedDataSplitPartitionInfo(self.parse_payload()?)
            }
            other => {
                error!(
                    message_type = ?other,
                    message_type_value = self.message_type_value,
                    "Unexpected TransportMessage type in get_parsed_payload"
                );
                return Err(TransportMessageError::UnexpectedMessageType(
                    self.message_type_value,
                ));
            }
        };

        Ok(parsed)
    }

    /// Writes `[message_type_value: i32 BE][payload_len: i32 BE][payload]` into `dst`.
    pub fn encode_to_buf(&self, dst: &mut impl BufMut) -> Result<(), TransportMessageError> {
        let payload_len = i32::try_from(self.payload.len())
            .map_err(|_| TransportMessageError::PayloadTooLarge(self.payload.len()))?;
        dst.put_i32(self.message_type_value);
        dst.put_i32(payload_len);
        dst.put_slice(self.payload.as_ref());
        Ok(())
    }

    /// Serializes to `[message_type_value: i32 BE][payload_len: i32 BE][payload]`.
    pub fn try_to_bytes(&self) -> Result<Bytes, TransportMessageError> {
        let mut buf = BytesMut::with_capacity(self.encoded_len());
        self.encode_to_buf(&mut buf)?;
        Ok(buf.freeze())
    }

    /// Serializes to `[message_type_value: i32 BE][payload_len: i32 BE][payload]`.
    ///
    /// Mirrors `TransportMessage.toByteBuffer()`. Panics only if `payload.len() > i32::MAX`.
    pub fn to_bytes(&self) -> Bytes {
        self.try_to_bytes()
            .expect("TransportMessage payload length exceeds i32::MAX")
    }

    /// Serializes with the leading `SerdeVersion::V2` marker byte (`0xFF`), matching
    /// `JavaSerializerInstance.serialize` and `RequestMessage.serialize` for C++ clients.
    pub fn to_v2_bytes(&self) -> Result<Bytes, TransportMessageError> {
        let mut buf = BytesMut::with_capacity(1 + self.encoded_len());
        buf.put_u8(SerdeVersion::V2.marker());
        self.encode_to_buf(&mut buf)?;
        Ok(buf.freeze())
    }

    /// Decodes a `TransportMessage` from `bytes` (zero-copy payload slice) using [`SerdeVersion::V1`].
    ///
    /// Mirrors `TransportMessage.fromByteBuffer(ByteBuffer)`.
    pub fn from_bytes(bytes: Bytes) -> Result<Self, TransportMessageError> {
        Self::from_bytes_with_version(bytes, SerdeVersion::V1)
    }

    /// Decodes a `TransportMessage` from `bytes` (zero-copy payload slice) with an explicit
    /// [`SerdeVersion`].
    ///
    /// Mirrors `TransportMessage.fromByteBuffer(ByteBuffer, SerdeVersion)`.
    pub fn from_bytes_with_version(
        bytes: Bytes,
        serde_version: SerdeVersion,
    ) -> Result<Self, TransportMessageError> {
        let (msg_type, payload_len) = Self::parse_header(bytes.as_ref())?;
        let payload = bytes.slice(Self::HEADER_SIZE..Self::HEADER_SIZE + payload_len);
        Ok(Self::with_version(msg_type, payload, serde_version))
    }

    /// Decodes a `SerdeVersion::V2`-prefixed frame (`[0xFF][type:i32][len:i32][payload]`).
    pub fn from_v2_bytes(bytes: Bytes) -> Result<Self, TransportMessageError> {
        match bytes.first().copied() {
            Some(marker) if marker == SerdeVersion::V2.marker() => {
                Self::from_bytes_with_version(bytes.slice(1..), SerdeVersion::V2)
            }
            other => Err(TransportMessageError::UnexpectedSerdeVersion(other)),
        }
    }

    /// Decodes a `TransportMessage` from a byte slice using [`SerdeVersion::V1`].
    pub fn from_slice(slice: &[u8]) -> Result<Self, TransportMessageError> {
        Self::from_slice_with_version(slice, SerdeVersion::V1)
    }

    /// Decodes a `TransportMessage` from a byte slice with an explicit [`SerdeVersion`].
    pub fn from_slice_with_version(
        slice: &[u8],
        serde_version: SerdeVersion,
    ) -> Result<Self, TransportMessageError> {
        let (msg_type, payload_len) = Self::parse_header(slice)?;
        let payload =
            Bytes::copy_from_slice(&slice[Self::HEADER_SIZE..Self::HEADER_SIZE + payload_len]);
        Ok(Self::with_version(msg_type, payload, serde_version))
    }

    /// Decodes a `TransportMessage` sequentially from a [`Buf`], advancing it by `8 + payload_len`
    /// bytes on success.
    pub fn from_buf(
        buf: &mut impl Buf,
        serde_version: SerdeVersion,
    ) -> Result<Self, TransportMessageError> {
        if buf.remaining() < Self::HEADER_SIZE {
            return Err(TransportMessageError::TruncatedHeader {
                available: buf.remaining(),
            });
        }
        let message_type_value = buf.get_i32();
        let msg_type = MessageType::try_from(message_type_value)
            .map_err(|_| TransportMessageError::UnknownMessageType(message_type_value))?;
        let payload_len = buf.get_i32();
        if payload_len < 0 {
            return Err(TransportMessageError::NegativePayloadLength(payload_len));
        }
        let payload_len = payload_len as usize;
        if buf.remaining() < payload_len {
            return Err(TransportMessageError::TruncatedPayload {
                expected: payload_len,
                available: buf.remaining(),
            });
        }
        let payload = buf.copy_to_bytes(payload_len);
        Ok(Self::with_version(msg_type, payload, serde_version))
    }

    fn parse_header(slice: &[u8]) -> Result<(MessageType, usize), TransportMessageError> {
        if slice.len() < Self::HEADER_SIZE {
            return Err(TransportMessageError::TruncatedHeader {
                available: slice.len(),
            });
        }
        let message_type_value = i32::from_be_bytes([slice[0], slice[1], slice[2], slice[3]]);
        let msg_type = MessageType::try_from(message_type_value)
            .map_err(|_| TransportMessageError::UnknownMessageType(message_type_value))?;
        let payload_len = i32::from_be_bytes([slice[4], slice[5], slice[6], slice[7]]);
        if payload_len < 0 {
            return Err(TransportMessageError::NegativePayloadLength(payload_len));
        }
        let payload_len = payload_len as usize;
        let available = slice.len() - Self::HEADER_SIZE;
        if available < payload_len {
            return Err(TransportMessageError::TruncatedPayload {
                expected: payload_len,
                available,
            });
        }
        Ok((msg_type, payload_len))
    }
}

impl fmt::Display for TransportMessage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.message_type() {
            Some(msg_type) => write!(
                f,
                "TransportMessage(type={:?}({}), payload_len={}, serde={})",
                msg_type,
                self.message_type_value,
                self.payload.len(),
                self.serde_version
            ),
            None => write!(
                f,
                "TransportMessage(type=Unknown({}), payload_len={}, serde={})",
                self.message_type_value,
                self.payload.len(),
                self.serde_version
            ),
        }
    }
}

/// Rust-native counterpart to `org.apache.celeborn.common.network.protocol.TransportMessagesHelper`.
///
/// In the JVM worker, `TransportMessagesHelper` spawns a daemon thread to eagerly trigger protobuf
/// static class initialization (`TransportMessages.registerAllExtensions`). Prost-generated Rust
/// message types carry no runtime descriptor initialization overhead, so this helper is a
/// lightweight, thread-safe lifecycle handle whose `close()` is idempotent and requires no
/// background thread.
#[derive(Debug)]
pub struct TransportMessagesHelper {
    closed: AtomicBool,
}

impl TransportMessagesHelper {
    /// Creates a new initialized `TransportMessagesHelper`.
    pub fn new() -> Self {
        Self {
            closed: AtomicBool::new(false),
        }
    }

    /// Returns `true` after [`close`](Self::close) has been called.
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Marks the helper closed. Safe to invoke multiple times from any thread.
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }
}

impl Default for TransportMessagesHelper {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for TransportMessagesHelper {
    fn drop(&mut self) {
        self.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::pb::{
        pb_partition_location, PbAuthType, PbSaslMechanism, PbStreamHandlerOpt, StreamType,
    };

    #[test]
    fn serde_version_markers_match_wire_spec() {
        assert_eq!(SerdeVersion::V1.marker(), 0xAC);
        assert_eq!(SerdeVersion::V2.marker(), 0xFF);
        assert_eq!(u8::from(SerdeVersion::V1), 0xAC);
        assert_eq!(u8::from(SerdeVersion::V2), 0xFF);
        assert_eq!(SerdeVersion::from_marker(0xAC), Some(SerdeVersion::V1));
        assert_eq!(SerdeVersion::from_marker(0xFF), Some(SerdeVersion::V2));
        assert_eq!(SerdeVersion::from_marker(0x00), None);
        assert_eq!(SerdeVersion::try_from(0xAC).unwrap(), SerdeVersion::V1);
        assert_eq!(SerdeVersion::try_from(0xFF).unwrap(), SerdeVersion::V2);
        assert!(matches!(
            SerdeVersion::try_from(0x01),
            Err(TransportMessageError::InvalidSerdeVersionMarker(0x01))
        ));
        assert_eq!(SerdeVersion::default(), SerdeVersion::V1);
    }

    #[test]
    fn transport_message_wire_format_is_big_endian_type_len_payload() {
        let payload = Bytes::from_static(b"hello-celeborn");
        let msg = TransportMessage::new(MessageType::OpenStream, payload.clone());
        assert_eq!(msg.message_type(), Some(MessageType::OpenStream));
        assert_eq!(msg.message_type_value(), 51);
        assert_eq!(msg.serde_version(), SerdeVersion::V1);
        assert_eq!(msg.encoded_len(), 8 + payload.len());

        let wire = msg.to_bytes();
        assert_eq!(&wire[0..4], &51i32.to_be_bytes());
        assert_eq!(&wire[4..8], &(payload.len() as i32).to_be_bytes());
        assert_eq!(&wire[8..], payload.as_ref());

        let decoded = TransportMessage::from_bytes(wire.clone()).unwrap();
        assert_eq!(decoded, msg);

        let decoded_slice = TransportMessage::from_slice(&wire).unwrap();
        assert_eq!(decoded_slice, msg);

        let mut cursor = wire;
        let decoded_buf = TransportMessage::from_buf(&mut cursor, SerdeVersion::V1).unwrap();
        assert_eq!(decoded_buf, msg);
        assert_eq!(cursor.remaining(), 0);
    }

    #[test]
    fn transport_message_v2_framing_round_trip() {
        let proto = PbOpenStream {
            shuffle_key: "app-1-0".to_string(),
            file_name: "0-0-0".to_string(),
            start_index: 0,
            end_index: 4,
            initial_credit: 2,
            read_local_shuffle: true,
        };
        let msg = TransportMessage::from_proto_with_version(
            MessageType::OpenStream,
            &proto,
            SerdeVersion::V2,
        );
        let v2_wire = msg.to_v2_bytes().unwrap();
        assert_eq!(v2_wire[0], 0xFF);
        assert_eq!(
            &v2_wire[1..5],
            &(MessageType::OpenStream as i32).to_be_bytes()
        );

        let decoded = TransportMessage::from_v2_bytes(v2_wire).unwrap();
        assert_eq!(decoded.serde_version(), SerdeVersion::V2);
        assert_eq!(decoded, msg);
        assert_eq!(decoded.parse_payload::<PbOpenStream>().unwrap(), proto);
    }

    #[test]
    fn transport_message_rejects_malformed_frames_without_panicking() {
        // Empty / truncated header
        assert!(matches!(
            TransportMessage::from_slice(&[]),
            Err(TransportMessageError::TruncatedHeader { available: 0 })
        ));
        assert!(matches!(
            TransportMessage::from_slice(&[0, 0, 0, 51, 0, 0, 0]),
            Err(TransportMessageError::TruncatedHeader { available: 7 })
        ));

        // Unknown message type (falls back to legacy messages in Celeborn)
        let mut unknown = BytesMut::new();
        unknown.put_i32(21); // removed GET_BLACKLIST
        unknown.put_i32(0);
        assert!(matches!(
            TransportMessage::from_bytes(unknown.freeze()),
            Err(TransportMessageError::UnknownMessageType(21))
        ));

        // Negative payload length
        let mut neg = BytesMut::new();
        neg.put_i32(MessageType::OpenStream as i32);
        neg.put_i32(-1);
        assert!(matches!(
            TransportMessage::from_bytes(neg.freeze()),
            Err(TransportMessageError::NegativePayloadLength(-1))
        ));

        // Claimed huge payload length on tiny buffer (must not allocate/OOM)
        let mut huge = BytesMut::new();
        huge.put_i32(MessageType::OpenStream as i32);
        huge.put_i32(i32::MAX);
        assert!(matches!(
            TransportMessage::from_bytes(huge.freeze()),
            Err(TransportMessageError::TruncatedPayload {
                expected,
                available: 0
            }) if expected == i32::MAX as usize
        ));

        // Invalid V2 marker
        assert!(matches!(
            TransportMessage::from_v2_bytes(Bytes::from_static(&[0xAC, 0, 0, 0, 51, 0, 0, 0, 0])),
            Err(TransportMessageError::UnexpectedSerdeVersion(Some(0xAC)))
        ));
        assert!(matches!(
            TransportMessage::from_v2_bytes(Bytes::new()),
            Err(TransportMessageError::UnexpectedSerdeVersion(None))
        ));
    }

    #[test]
    fn from_buf_preserves_trailing_bytes_like_java_bytebuffer() {
        let m1 = TransportMessage::new(MessageType::RegionFinish, Bytes::from_static(&[1, 2]));
        let m2 = TransportMessage::new(MessageType::ReadAddCredit, Bytes::from_static(&[3, 4, 5]));

        let mut combined = BytesMut::new();
        m1.encode_to_buf(&mut combined).unwrap();
        m2.encode_to_buf(&mut combined).unwrap();
        let mut buf = combined.freeze();

        let d1 = TransportMessage::from_buf(&mut buf, SerdeVersion::V1).unwrap();
        let d2 = TransportMessage::from_buf(&mut buf, SerdeVersion::V2).unwrap();
        assert_eq!(d1, m1);
        assert_eq!(d2.message_type(), Some(MessageType::ReadAddCredit));
        assert_eq!(d2.payload(), &[3, 4, 5]);
        assert_eq!(d2.serde_version(), SerdeVersion::V2);
        assert_eq!(buf.remaining(), 0);
    }

    #[test]
    fn get_parsed_payload_covers_all_29_java_dispatch_cases() {
        let cases: Vec<ParsedPayload> = vec![
            ParsedPayload::OpenStream(PbOpenStream {
                shuffle_key: "app-0".into(),
                file_name: "0-0-0".into(),
                start_index: 0,
                end_index: 10,
                initial_credit: 2,
                read_local_shuffle: false,
            }),
            ParsedPayload::StreamHandler(PbStreamHandler {
                stream_id: 100,
                num_chunks: 2,
                chunk_offsets: vec![0, 512, 1024],
                full_path: "/mnt/disk0/0-0-0".into(),
            }),
            ParsedPayload::PushDataHandShake(PbPushDataHandShake {
                mode: pb_partition_location::Mode::Primary as i32,
                shuffle_key: "app-0".into(),
                partition_unique_id: "0-0".into(),
                attempt_id: 1,
                num_partitions: 8,
                buffer_size: 65536,
            }),
            ParsedPayload::RegionStart(PbRegionStart {
                mode: pb_partition_location::Mode::Replica as i32,
                shuffle_key: "app-0".into(),
                partition_unique_id: "0-0".into(),
                attempt_id: 1,
                current_region_index: 0,
                is_broadcast: true,
            }),
            ParsedPayload::RegionFinish(PbRegionFinish {
                mode: pb_partition_location::Mode::Primary as i32,
                shuffle_key: "app-0".into(),
                partition_unique_id: "0-0".into(),
                attempt_id: 1,
            }),
            ParsedPayload::BacklogAnnouncement(PbBacklogAnnouncement {
                stream_id: 42,
                backlog: 5,
            }),
            ParsedPayload::BufferStreamEnd(PbBufferStreamEnd {
                stream_type: StreamType::CreditStream as i32,
                stream_id: 42,
            }),
            ParsedPayload::ReadAddCredit(PbReadAddCredit {
                stream_id: 42,
                credit: 3,
            }),
            ParsedPayload::StreamChunkSlice(PbStreamChunkSlice {
                stream_id: 42,
                chunk_index: 1,
                offset: 0,
                len: 1024,
            }),
            ParsedPayload::ChunkFetchRequest(PbChunkFetchRequest {
                stream_chunk_slice: Some(PbStreamChunkSlice {
                    stream_id: 42,
                    chunk_index: 0,
                    offset: 16,
                    len: 128,
                }),
            }),
            ParsedPayload::TransportableError(PbTransportableError {
                stream_id: 42,
                message: "boom".into(),
            }),
            ParsedPayload::GetShuffleId(PbGetShuffleId {
                app_shuffle_id: 1,
                app_shuffle_identifier: "s1".into(),
                is_shuffle_writer: true,
                is_barrier_stage: false,
            }),
            ParsedPayload::GetShuffleIdResponse(PbGetShuffleIdResponse {
                shuffle_id: 9,
                success: true,
            }),
            ParsedPayload::ReportShuffleFetchFailure(PbReportShuffleFetchFailure {
                app_shuffle_id: 1,
                shuffle_id: 9,
                task_id: 3,
            }),
            ParsedPayload::ReportShuffleFetchFailureResponse(PbReportShuffleFetchFailureResponse {
                success: true,
            }),
            ParsedPayload::ReportBarrierStageAttemptFailure(PbReportBarrierStageAttemptFailure {
                app_shuffle_id: 1,
                app_shuffle_identifier: "b1".into(),
            }),
            ParsedPayload::ReportBarrierStageAttemptFailureResponse(
                PbReportBarrierStageAttemptFailureResponse { success: true },
            ),
            ParsedPayload::SaslRequest(PbSaslRequest {
                method: "DIGEST-MD5".into(),
                auth_type: PbAuthType::ClientAuth as i32,
                payload: Bytes::from_static(b"challenge"),
            }),
            ParsedPayload::AuthenticationInitiationRequest(PbAuthenticationInitiationRequest {
                version: "1.0".into(),
                auth_enabled: true,
                sasl_mechanisms: vec![PbSaslMechanism {
                    mechanism: "DIGEST-MD5".into(),
                    auth_types: vec![PbAuthType::ClientAuth as i32],
                }],
            }),
            ParsedPayload::AuthenticationInitiationResponse(PbAuthenticationInitiationResponse {
                version: "1.0".into(),
                auth_enabled: true,
                sasl_mechanisms: vec![],
            }),
            ParsedPayload::RegisterApplicationRequest(PbRegisterApplicationRequest {
                id: "app-1".into(),
                secret: "s3cr3t".into(),
            }),
            ParsedPayload::RegisterApplicationResponse(PbRegisterApplicationResponse {
                status: true,
            }),
            ParsedPayload::ApplicationMeta(PbApplicationMeta {
                app_id: "app-1".into(),
                secret: "s3cr3t".into(),
            }),
            ParsedPayload::ApplicationMetaRequest(PbApplicationMetaRequest {
                app_id: "app-1".into(),
            }),
            ParsedPayload::BatchOpenStream(PbOpenStreamList {
                shuffle_key: "app-0".into(),
                file_name: vec!["0-0-0".into()],
                start_index: vec![0],
                end_index: vec![1],
                initial_credit: vec![0],
                read_local_shuffle: vec![false],
            }),
            ParsedPayload::BatchOpenStreamResponse(PbOpenStreamListResponse {
                stream_handler_opt: vec![PbStreamHandlerOpt {
                    status: 0,
                    stream_handler: None,
                    error_msg: String::new(),
                }],
            }),
            ParsedPayload::SegmentStart(PbSegmentStart {
                mode: pb_partition_location::Mode::Primary as i32,
                shuffle_key: "app-0".into(),
                partition_unique_id: "0-0".into(),
                attempt_id: 0,
                sub_partition_id: 2,
                segment_id: 3,
            }),
            ParsedPayload::NotifyRequiredSegment(PbNotifyRequiredSegment {
                stream_id: 99,
                required_segment_id: 3,
                sub_partition_id: 2,
            }),
            ParsedPayload::PushMergedDataSplitPartitionInfo(PbPushMergedDataSplitPartitionInfo {
                split_partition_indexes: vec![0, 2],
                status_codes: vec![28, 30],
            }),
        ];

        assert_eq!(cases.len(), 29);

        for expected in cases {
            let tm = expected.to_transport_message();
            let wire = tm.to_bytes();
            let decoded = TransportMessage::from_bytes(wire).unwrap();
            let parsed = decoded.get_parsed_payload().unwrap();
            assert_eq!(parsed, expected);
        }

        // Control-plane types outside getParsedPayload's 29-case switch return UnexpectedMessageType
        let ctrl = TransportMessage::new(MessageType::ReserveSlots, Bytes::new());
        assert!(matches!(
            ctrl.get_parsed_payload(),
            Err(TransportMessageError::UnexpectedMessageType(28))
        ));
    }

    #[test]
    fn transport_messages_helper_lifecycle_is_idempotent() {
        let helper = TransportMessagesHelper::new();
        assert!(!helper.is_closed());
        helper.close();
        assert!(helper.is_closed());
        helper.close();
        assert!(helper.is_closed());
    }

    #[test]
    fn serial_version_uid_matches_java_class() {
        assert_eq!(TransportMessage::SERIAL_VERSION_UID, -3259000920699629773);
    }
}
