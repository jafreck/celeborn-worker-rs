#![forbid(unsafe_code)]

//! Worker data-plane fetch, chunk stream, credit stream, and segment map partition streaming.

pub mod chunk_stream;
pub mod credit_stream;
pub mod fetch_handler;
pub mod map_partition;
pub mod readers;
pub mod segment_map_partition;

pub use readers::{
    index_buffer_size_for_range, DfsPartitionDataReader, HdfsPartitionFile,
    LocalPartitionDataReader, PartitionDataReader, RemotePartitionClients, RemotePartitionFile,
    S3PartitionFile, HEADER_BUFFER_SIZE, HEADER_LENGTH_OFFSET, INDEX_ENTRY_SIZE,
};
