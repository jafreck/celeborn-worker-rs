#![forbid(unsafe_code)]

//! Netty wire-compatible async TCP/TLS transport with SASL and backpressure.

pub mod buffers;
pub mod channels_limiter;
pub mod client;
pub mod protocol;
pub mod sasl;
pub mod server;
pub mod tls;
