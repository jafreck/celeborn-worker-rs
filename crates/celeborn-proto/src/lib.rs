#![forbid(unsafe_code)]

//! Apache Celeborn 0.7.0 protocol definitions, framing, and domain models.

pub mod control_messages;
pub mod domain;
pub mod file_meta;
pub mod pb;
pub mod pb_serde;
pub mod transport_message;

pub use transport_message::{
    ParsedPayload, SerdeVersion, TransportMessage, TransportMessageError, TransportMessagesHelper,
};
