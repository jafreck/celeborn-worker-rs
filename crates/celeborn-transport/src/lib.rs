#![forbid(unsafe_code)]

//! Netty wire-compatible async TCP/TLS transport with SASL and backpressure.

pub mod buffers;
pub mod channels_limiter;
pub mod client;
pub mod protocol;
pub mod sasl;
pub mod server;
#[cfg(test)]
pub(crate) mod test_net;
pub mod tls;

pub use buffers::{
    AsyncLimitedReader, BufferError, ChunkBuffers, ChunkOffsets, CompositeReader, FileChunkBuffers,
    FileSegmentConfig, FileSegmentManagedBuffer, FileSegmentStream, LimitedInputStream,
    ManagedBuffer, ManagedBufferAsyncReader, ManagedBufferReader, MemoryChunkBuffers,
    NettyManagedBuffer, NioManagedBuffer, DEFAULT_FILE_STREAM_CHUNK_SIZE,
    MAX_FILE_STREAM_CHUNK_SIZE, MIN_FILE_STREAM_CHUNK_SIZE,
};
