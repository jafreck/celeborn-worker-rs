#![forbid(unsafe_code)]

//! Control-plane `NettyRpcEnv`, Java ObjectOutputStream framing, HA `MasterClient`, and secret registry.

pub mod java_serde;
pub mod master_client;
pub mod netty_rpc_env;
pub mod rpc_core;
pub mod secret_registry;

pub use java_serde::{
    DeserializationLimits, JavaSerdeError, JavaSerializer, JavaStackTraceElement, JavaThrowable,
    RpcWireMessage, JAVA_STREAM_HEADER, STREAM_MAGIC, STREAM_VERSION,
};
