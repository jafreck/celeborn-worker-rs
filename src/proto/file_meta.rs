//! File metadata models (`FileMeta`, `ReduceFileMeta`, `MapFileMeta`, `FileInfo`,
//! `DiskFileInfo`, `MemoryFileInfo`) and shuffle block / path utilities.
//!
//! Mirrors `org.apache.celeborn.common.meta.{FileMeta, ReduceFileMeta, MapFileMeta, FileInfo,
//! DiskFileInfo, MemoryFileInfo}` and `ShuffleBlockInfoUtils`.

use std::any::Any;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};

use bytes::{BufMut, Bytes, BytesMut};
use prost::Message;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tracing::{debug, info};

use crate::proto::domain::{
    DeviceInfo, DomainError, PartitionType, StorageInfo, StorageType, UserIdentifier,
};
use crate::proto::pb::{
    PbDiskFileInfo, PbFileInfo, PbFileInfoMap, PbMapFileMeta, PbReduceFileMeta, PbSegmentIndex,
    PbStorageInfo, PbUserIdentifier,
};

/// Suffix appended to sorted shuffle data files (`Utils.SORTED_SUFFIX`).
pub const SORTED_SUFFIX: &str = ".sorted";
/// Suffix appended to shuffle index files (`Utils.INDEX_SUFFIX`).
pub const INDEX_SUFFIX: &str = ".index";
/// Suffix appended to DFS write-success marker files (`Utils.SUFFIX_HDFS_WRITE_SUCCESS`).
pub const SUFFIX_HDFS_WRITE_SUCCESS: &str = ".success";

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

/// Errors produced when inspecting, mutating, or decoding file metadata.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum FileMetaError {
    /// Operation requires a [`ReduceFileMeta`], but the file holds a [`MapFileMeta`].
    #[error("file meta is not ReduceFileMeta")]
    NotReduceFileMeta,

    /// Operation requires a [`MapFileMeta`], but the file holds a [`ReduceFileMeta`].
    #[error("file meta is not MapFileMeta")]
    NotMapFileMeta,

    /// Operation requires a [`DiskFileInfo`], but the file is a [`MemoryFileInfo`].
    #[error("file info is not DiskFileInfo")]
    NotDiskFileInfo,

    /// Operation requires a [`MemoryFileInfo`], but the file is a [`DiskFileInfo`].
    #[error("file info is not MemoryFileInfo")]
    NotMemoryFileInfo,

    /// Sub-partition index is negative or outside `0..num_sub_partitions`.
    #[error(
        "invalid subpartition id {sub_partition_id} (num_sub_partitions={num_sub_partitions})"
    )]
    InvalidSubPartitionId {
        sub_partition_id: i32,
        num_sub_partitions: i32,
    },

    /// `UserIdentifier` embedded in protobuf recovery data was missing or invalid.
    #[error("invalid user identifier: {0}")]
    InvalidUserIdentifier(#[from] DomainError),

    /// Protobuf or binary shuffle block index decoding failed.
    #[error("decode error: {0}")]
    DecodeError(String),
}

// ---------------------------------------------------------------------------
// Path & DFS classification helpers (matching Utils.scala)
// ---------------------------------------------------------------------------

/// Returns `<path>.sorted`, matching `Utils.getSortedFilePath`.
#[inline]
pub fn get_sorted_file_path(path: &str) -> String {
    format!("{path}{SORTED_SUFFIX}")
}

/// Returns `<path>.index`, matching `Utils.getIndexFilePath`.
#[inline]
pub fn get_index_file_path(path: &str) -> String {
    format!("{path}{INDEX_SUFFIX}")
}

/// Returns `<path>.success`, matching `Utils.getWriteSuccessFilePath`.
#[inline]
pub fn get_write_success_file_path(path: &str) -> String {
    format!("{path}{SUFFIX_HDFS_WRITE_SUCCESS}")
}

/// Flips the trailing mode digit (`0` <-> `1`) to compute the peer partition file path,
/// matching `Utils.getPeerPath`.
pub fn get_peer_path(path: &str) -> String {
    if let Some(prefix) = path.strip_suffix('0') {
        format!("{prefix}1")
    } else if let Some((last_idx, _)) = path.char_indices().next_back() {
        format!("{}0", &path[..last_idx])
    } else {
        "0".to_string()
    }
}

/// Validates a bucket name matching `([a-z0-9][a-z0-9-]{1,61}[a-z0-9])`.
fn is_valid_object_bucket(bucket: &str) -> bool {
    let bytes = bucket.as_bytes();
    if bytes.len() < 3 || bytes.len() > 63 {
        return false;
    }
    let is_lower_alnum = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    if !is_lower_alnum(bytes[0]) || !is_lower_alnum(bytes[bytes.len() - 1]) {
        return false;
    }
    bytes[1..bytes.len() - 1]
        .iter()
        .all(|&b| is_lower_alnum(b) || b == b'-')
}

/// Returns `true` if `path` matches Celeborn's `COMPATIBLE_HDFS_REGEX`:
/// `^(?!s3://)(?!s3a://)(?!oss://)[a-zA-Z0-9]+://.*`.
pub fn is_hdfs_path(path: &str) -> bool {
    if path.contains(['\n', '\r']) {
        return false;
    }
    let Some((scheme, _rest)) = path.split_once("://") else {
        return false;
    };
    !scheme.is_empty()
        && scheme.bytes().all(|b| b.is_ascii_alphanumeric())
        && !matches!(scheme, "s3" | "s3a" | "oss")
}

/// Returns `true` if `path` matches Celeborn's `S3_REGEX`:
/// `^s3[a]?://([a-z0-9][a-z0-9-]{1,61}[a-z0-9])(/.*)?$`.
pub fn is_s3_path(path: &str) -> bool {
    if path.contains(['\n', '\r']) {
        return false;
    }
    let Some(rest) = path
        .strip_prefix("s3://")
        .or_else(|| path.strip_prefix("s3a://"))
    else {
        return false;
    };
    let bucket = match rest.split_once('/') {
        Some((b, _)) => b,
        None => rest,
    };
    is_valid_object_bucket(bucket)
}

/// Returns `true` if `path` matches Celeborn's `OSS_REGEX`:
/// `^oss?://([a-z0-9][a-z0-9-]{1,61}[a-z0-9])(/.*)?$`.
pub fn is_oss_path(path: &str) -> bool {
    if path.contains(['\n', '\r']) {
        return false;
    }
    let Some(rest) = path
        .strip_prefix("oss://")
        .or_else(|| path.strip_prefix("os://"))
    else {
        return false;
    };
    let bucket = match rest.split_once('/') {
        Some((b, _)) => b,
        None => rest,
    };
    is_valid_object_bucket(bucket)
}

/// Infers a [`StorageType`] from a path when legacy `PbFileInfo.storageType == 0`,
/// matching `PbSerDeUtils.fromPbFileInfo` + `DiskFileInfo`'s HDD default.
pub fn infer_storage_type_from_path(path: &str) -> StorageType {
    if is_hdfs_path(path) {
        StorageType::Hdfs
    } else if is_oss_path(path) {
        StorageType::Oss
    } else if is_s3_path(path) {
        StorageType::S3
    } else {
        StorageType::Hdd
    }
}

// ---------------------------------------------------------------------------
// ShuffleBlockInfo, SegmentRange, and CompositeBuffer
// ---------------------------------------------------------------------------

/// Offset and byte length of a single sorted shuffle block for one mapper.
///
/// Mirrors `org.apache.celeborn.common.util.ShuffleBlockInfoUtils.ShuffleBlockInfo`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ShuffleBlockInfo {
    pub offset: i64,
    pub length: i64,
}

impl ShuffleBlockInfo {
    /// Creates a new `ShuffleBlockInfo`.
    #[inline]
    pub const fn new(offset: i64, length: i64) -> Self {
        Self { offset, length }
    }

    /// Returns the exclusive end byte offset (`offset + length`).
    #[inline]
    pub const fn end_offset(self) -> i64 {
        self.offset.saturating_add(self.length)
    }
}

/// Half-open byte range `[start_offset, end_offset)` for a chunk or sorted segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct SegmentRange {
    pub start_offset: i64,
    pub end_offset: i64,
}

impl SegmentRange {
    /// Creates a new `SegmentRange`.
    #[inline]
    pub const fn new(start_offset: i64, end_offset: i64) -> Self {
        Self {
            start_offset,
            end_offset,
        }
    }

    /// Returns the byte length of this range, clamped to `0` if inverted.
    #[inline]
    pub const fn len(self) -> i64 {
        let diff = self.end_offset.saturating_sub(self.start_offset);
        if diff < 0 {
            0
        } else {
            diff
        }
    }

    /// Returns `true` if `end_offset <= start_offset`.
    #[inline]
    pub const fn is_empty(self) -> bool {
        self.end_offset <= self.start_offset
    }
}

/// Computes fetch chunk boundary offsets for a `[start_map_index, end_map_index)` sub-range
/// read from a sorted shuffle block index map.
///
/// Mirrors `ShuffleBlockInfoUtils.getChunkOffsetsFromShuffleBlockInfos`.
pub fn get_chunk_offsets_from_shuffle_block_infos(
    start_map_index: i32,
    end_map_index: i32,
    fetch_chunk_size: i64,
    index_map: &BTreeMap<i32, Vec<ShuffleBlockInfo>>,
    is_in_memory: bool,
) -> Vec<i64> {
    let mut sorted_chunk_offsets = Vec::new();
    let max_exclusive = if end_map_index == i32::MAX {
        match index_map.keys().next_back() {
            Some(&max_key) => max_key.saturating_add(1),
            None => {
                if is_in_memory {
                    sorted_chunk_offsets.push(0);
                }
                return sorted_chunk_offsets;
            }
        }
    } else {
        end_map_index
    };

    if start_map_index >= max_exclusive {
        if is_in_memory {
            sorted_chunk_offsets.push(0);
        }
        return sorted_chunk_offsets;
    }

    if is_in_memory {
        let mut current_chunk_offset: i64 = 0;
        let mut last_chunk_offset: i64 = 0;
        sorted_chunk_offsets.push(0);
        for (_map_id, block_infos) in index_map.range(start_map_index..max_exclusive) {
            for info in block_infos {
                current_chunk_offset = current_chunk_offset.saturating_add(info.length);
                if current_chunk_offset - last_chunk_offset > fetch_chunk_size {
                    last_chunk_offset = current_chunk_offset;
                    sorted_chunk_offsets.push(current_chunk_offset);
                }
            }
        }
        if last_chunk_offset != current_chunk_offset {
            sorted_chunk_offsets.push(current_chunk_offset);
        }
    } else {
        let mut last_block: Option<ShuffleBlockInfo> = None;
        for (_map_id, block_infos) in index_map.range(start_map_index..max_exclusive) {
            for info in block_infos {
                if sorted_chunk_offsets.is_empty() {
                    sorted_chunk_offsets.push(info.offset);
                }
                if let Some(&prev) = sorted_chunk_offsets.last() {
                    if info.offset - prev >= fetch_chunk_size && info.offset != prev {
                        sorted_chunk_offsets.push(info.offset);
                    }
                }
                last_block = Some(*info);
            }
        }
        if let Some(last) = last_block {
            let end_chunk_offset = last.end_offset();
            if !sorted_chunk_offsets.contains(&end_chunk_offset) {
                sorted_chunk_offsets.push(end_chunk_offset);
            }
        }
    }

    sorted_chunk_offsets
}

/// Parses a sorted `.index` file payload into `mapId -> Vec<ShuffleBlockInfo>`.
///
/// Mirrors `ShuffleBlockInfoUtils.parseShuffleBlockInfosFromByteBuffer` (big-endian format:
/// repeated `[mapId: i32][count: i32]([offset: i64][length: i64])*`).
pub fn parse_shuffle_block_infos(
    bytes: &[u8],
) -> Result<BTreeMap<i32, Vec<ShuffleBlockInfo>>, FileMetaError> {
    let mut index_map = BTreeMap::new();
    let mut cursor = 0usize;
    while cursor < bytes.len() {
        if bytes.len() - cursor < 8 {
            return Err(FileMetaError::DecodeError(format!(
                "truncated shuffle block index header at byte {cursor}"
            )));
        }
        let map_id = i32::from_be_bytes([
            bytes[cursor],
            bytes[cursor + 1],
            bytes[cursor + 2],
            bytes[cursor + 3],
        ]);
        let count_raw = i32::from_be_bytes([
            bytes[cursor + 4],
            bytes[cursor + 5],
            bytes[cursor + 6],
            bytes[cursor + 7],
        ]);
        cursor += 8;

        if count_raw < 0 {
            return Err(FileMetaError::DecodeError(format!(
                "negative block count {count_raw} for map_id {map_id}"
            )));
        }
        let count = count_raw as usize;
        let needed = count.checked_mul(16).ok_or_else(|| {
            FileMetaError::DecodeError(format!(
                "block count overflow ({count}) for map_id {map_id}"
            ))
        })?;
        if bytes.len() - cursor < needed {
            return Err(FileMetaError::DecodeError(format!(
                "truncated shuffle block entries for map_id {map_id}: need {needed} bytes, have {}",
                bytes.len() - cursor
            )));
        }

        let mut blocks = Vec::with_capacity(count);
        for _ in 0..count {
            let offset = i64::from_be_bytes([
                bytes[cursor],
                bytes[cursor + 1],
                bytes[cursor + 2],
                bytes[cursor + 3],
                bytes[cursor + 4],
                bytes[cursor + 5],
                bytes[cursor + 6],
                bytes[cursor + 7],
            ]);
            let length = i64::from_be_bytes([
                bytes[cursor + 8],
                bytes[cursor + 9],
                bytes[cursor + 10],
                bytes[cursor + 11],
                bytes[cursor + 12],
                bytes[cursor + 13],
                bytes[cursor + 14],
                bytes[cursor + 15],
            ]);
            cursor += 16;
            blocks.push(ShuffleBlockInfo::new(offset, length));
        }
        index_map.insert(map_id, blocks);
    }
    Ok(index_map)
}

/// Serializes `mapId -> Vec<ShuffleBlockInfo>` into the big-endian `.index` file format.
pub fn encode_shuffle_block_infos(index_map: &BTreeMap<i32, Vec<ShuffleBlockInfo>>) -> Vec<u8> {
    let total_bytes: usize = index_map.values().map(|v| 8 + v.len() * 16).sum();
    let mut buf = BytesMut::with_capacity(total_bytes);
    for (&map_id, blocks) in index_map {
        buf.put_i32(map_id);
        buf.put_i32(blocks.len() as i32);
        for block in blocks {
            buf.put_i64(block.offset);
            buf.put_i64(block.length);
        }
    }
    buf.to_vec()
}

/// Zero-copy composite sequence of immutable [`Bytes`] chunks backing [`MemoryFileInfo`].
///
/// Serves as the safe, pure-Rust counterpart to Netty's `CompositeByteBuf` without
/// manual reference counting or unsafe memory access.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CompositeBuffer {
    components: Vec<Bytes>,
    total_len: usize,
}

impl CompositeBuffer {
    /// Creates an empty `CompositeBuffer`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a `CompositeBuffer` containing a single non-empty [`Bytes`] chunk.
    pub fn from_bytes(bytes: Bytes) -> Self {
        let mut buf = Self::new();
        buf.push(bytes);
        buf
    }

    /// Creates a `CompositeBuffer` from an iterator of [`Bytes`] chunks.
    pub fn from_components<I>(iter: I) -> Self
    where
        I: IntoIterator<Item = Bytes>,
    {
        let mut buf = Self::new();
        for chunk in iter {
            buf.push(chunk);
        }
        buf
    }

    /// Appends a [`Bytes`] chunk (ignoring empty slices).
    pub fn push(&mut self, chunk: Bytes) {
        if !chunk.is_empty() {
            self.total_len = self.total_len.saturating_add(chunk.len());
            self.components.push(chunk);
        }
    }

    /// Appends shallow zero-copy clones of all components from `other`.
    pub fn extend_from_composite(&mut self, other: &CompositeBuffer) {
        self.components.reserve(other.components.len());
        for c in &other.components {
            self.push(c.clone());
        }
    }

    /// Total readable byte length across all components.
    #[inline]
    pub fn len(&self) -> usize {
        self.total_len
    }

    /// Returns `true` if this buffer holds zero bytes.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.total_len == 0
    }

    /// Number of constituent [`Bytes`] chunks.
    #[inline]
    pub fn num_components(&self) -> usize {
        self.components.len()
    }

    /// Returns the constituent [`Bytes`] chunks.
    #[inline]
    pub fn components(&self) -> &[Bytes] {
        &self.components
    }

    /// Clears all components and returns the previous total byte length.
    pub fn clear(&mut self) -> usize {
        let prev = self.total_len;
        self.components.clear();
        self.total_len = 0;
        prev
    }

    /// Consolidates multiple components into a single contiguous [`Bytes`] chunk in place.
    pub fn consolidate(&mut self) -> Bytes {
        let consolidated = self.to_bytes();
        self.components.clear();
        if !consolidated.is_empty() {
            self.components.push(consolidated.clone());
        }
        consolidated
    }

    /// Materializes a single contiguous [`Bytes`] buffer (zero-copy when 0 or 1 component).
    pub fn to_bytes(&self) -> Bytes {
        match self.components.len() {
            0 => Bytes::new(),
            1 => self.components[0].clone(),
            _ => {
                let mut out = BytesMut::with_capacity(self.total_len);
                for c in &self.components {
                    out.extend_from_slice(c);
                }
                out.freeze()
            }
        }
    }

    /// Zero-copy slices `[offset, offset + len)` into a new [`CompositeBuffer`].
    ///
    /// Returns `None` if `offset + len > self.len()`.
    pub fn slice(&self, offset: usize, len: usize) -> Option<CompositeBuffer> {
        let end = offset.checked_add(len)?;
        if end > self.total_len {
            return None;
        }
        if len == 0 {
            return Some(CompositeBuffer::new());
        }
        let mut out = CompositeBuffer::new();
        let mut pos = 0usize;
        for c in &self.components {
            let comp_end = pos + c.len();
            if comp_end <= offset {
                pos = comp_end;
                continue;
            }
            if pos >= end {
                break;
            }
            let local_start = offset.saturating_sub(pos);
            let local_end = end.min(comp_end) - pos;
            out.push(c.slice(local_start..local_end));
            pos = comp_end;
        }
        Some(out)
    }

    /// Extracts `[offset, offset + len)` as a single [`Bytes`], zero-copy when contained in one component.
    pub fn slice_bytes(&self, offset: usize, len: usize) -> Option<Bytes> {
        self.slice(offset, len).map(|c| c.to_bytes())
    }

    /// Copies `dst.len()` bytes starting at `offset` into `dst`, returning `false` if out of bounds.
    pub fn read_exact_at(&self, offset: usize, dst: &mut [u8]) -> bool {
        let Some(end) = offset.checked_add(dst.len()) else {
            return false;
        };
        if end > self.total_len {
            return false;
        }
        if dst.is_empty() {
            return true;
        }
        let mut pos = 0usize;
        let mut written = 0usize;
        for c in &self.components {
            let comp_end = pos + c.len();
            if comp_end <= offset {
                pos = comp_end;
                continue;
            }
            if pos >= end {
                break;
            }
            let local_start = offset.saturating_sub(pos);
            let local_end = end.min(comp_end) - pos;
            let count = local_end - local_start;
            dst[written..written + count].copy_from_slice(&c[local_start..local_end]);
            written += count;
            pos = comp_end;
        }
        written == dst.len()
    }
}

/// Slices a sorted in-memory [`CompositeBuffer`] by `[start_map_index, end_map_index)` using
/// `index_map`, matching `ShuffleBlockInfoUtils.sliceSortedBufferByMapRange`.
pub fn slice_sorted_buffer_by_map_range(
    start_map_index: i32,
    end_map_index: i32,
    index_map: &BTreeMap<i32, Vec<ShuffleBlockInfo>>,
    sorted_buffer: &CompositeBuffer,
    shuffle_chunk_size: i64,
) -> CompositeBuffer {
    let max_exclusive = if end_map_index == i32::MAX {
        match index_map.keys().next_back() {
            Some(&max_key) => max_key.saturating_add(1),
            None => return CompositeBuffer::new(),
        }
    } else {
        end_map_index
    };

    if start_map_index >= max_exclusive {
        return CompositeBuffer::new();
    }

    let mut target = CompositeBuffer::new();
    let mut span_start: Option<usize> = None;
    let mut span_len: usize = 0;

    for (_map_id, block_infos) in index_map.range(start_map_index..max_exclusive) {
        for block in block_infos {
            let Ok(block_offset) = usize::try_from(block.offset) else {
                continue;
            };
            let Ok(block_len) = usize::try_from(block.length) else {
                continue;
            };
            if block_len == 0 {
                continue;
            }

            // Flush current contiguous span if this block is non-contiguous.
            if let Some(start) = span_start {
                if start + span_len != block_offset {
                    if let Some(sliced) = sorted_buffer.slice(start, span_len) {
                        target.extend_from_composite(&sliced);
                    }
                    span_start = Some(block_offset);
                    span_len = 0;
                }
            } else {
                span_start = Some(block_offset);
            }

            span_len = span_len.saturating_add(block_len);
            if shuffle_chunk_size > 0 && (span_len as i64) > shuffle_chunk_size {
                if let Some(start) = span_start.take() {
                    if let Some(sliced) = sorted_buffer.slice(start, span_len) {
                        target.extend_from_composite(&sliced);
                    }
                    span_len = 0;
                }
            }
        }
    }

    if let Some(start) = span_start {
        if span_len > 0 {
            if let Some(sliced) = sorted_buffer.slice(start, span_len) {
                target.extend_from_composite(&sliced);
            }
        }
    }

    target
}

// ---------------------------------------------------------------------------
// ReduceFileMeta
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
struct ReduceOffsetsState {
    chunk_offsets: Vec<i64>,
    chunk_size: i64,
    next_boundary: i64,
    segment_ranges: Vec<SegmentRange>,
}

#[derive(Debug)]
struct ReduceFileMetaInner {
    sorted: AtomicBool,
    sorted_lock: Mutex<()>,
    state: Mutex<ReduceOffsetsState>,
}

/// Metadata for a reduce partition shuffle file: chunk boundary offsets, sorted state,
/// and optional byte segment ranges.
///
/// Mirrors `org.apache.celeborn.common.meta.ReduceFileMeta`.
///
/// Cloning a `ReduceFileMeta` produces a cheap shared handle to the same underlying state
/// (matching Java reference semantics); use [`ReduceFileMeta::deep_clone`] for an
/// independent copy.
#[derive(Debug, Clone)]
pub struct ReduceFileMeta {
    inner: Arc<ReduceFileMetaInner>,
}

impl ReduceFileMeta {
    /// Creates a new `ReduceFileMeta` starting with `[0]` and boundary at `chunk_size`.
    pub fn new(chunk_size: i64) -> Self {
        Self {
            inner: Arc::new(ReduceFileMetaInner {
                sorted: AtomicBool::new(false),
                sorted_lock: Mutex::new(()),
                state: Mutex::new(ReduceOffsetsState {
                    chunk_offsets: vec![0],
                    chunk_size,
                    next_boundary: chunk_size,
                    segment_ranges: Vec::new(),
                }),
            }),
        }
    }

    /// Creates a `ReduceFileMeta` with pre-populated `chunk_offsets` and `chunk_size`.
    ///
    /// Matches `new ReduceFileMeta(List<Long> chunkOffsets, long chunkSize)`.
    pub fn with_offsets_and_chunk_size(chunk_offsets: Vec<i64>, chunk_size: i64) -> Self {
        let last = chunk_offsets.last().copied().unwrap_or(0);
        let next_boundary = chunk_size.saturating_add(last);
        Self {
            inner: Arc::new(ReduceFileMetaInner {
                sorted: AtomicBool::new(false),
                sorted_lock: Mutex::new(()),
                state: Mutex::new(ReduceOffsetsState {
                    chunk_offsets,
                    chunk_size,
                    next_boundary,
                    segment_ranges: Vec::new(),
                }),
            }),
        }
    }

    /// Creates a `ReduceFileMeta` from recovered `chunk_offsets` without an active chunk size.
    ///
    /// Matches `new ReduceFileMeta(List<Long> chunkOffsets)`.
    pub fn with_offsets(chunk_offsets: Vec<i64>) -> Self {
        Self {
            inner: Arc::new(ReduceFileMetaInner {
                sorted: AtomicBool::new(false),
                sorted_lock: Mutex::new(()),
                state: Mutex::new(ReduceOffsetsState {
                    chunk_offsets,
                    chunk_size: 0,
                    next_boundary: 0,
                    segment_ranges: Vec::new(),
                }),
            }),
        }
    }

    /// Creates a `ReduceFileMeta` from a protobuf [`PbReduceFileMeta`].
    pub fn from_pb(pb: &PbReduceFileMeta) -> Self {
        let meta = Self::with_offsets(pb.chunk_offsets.clone());
        if pb.sorted {
            meta.set_sorted();
        }
        meta
    }

    /// Serializes to [`PbReduceFileMeta`].
    pub fn to_pb(&self) -> PbReduceFileMeta {
        PbReduceFileMeta {
            chunk_offsets: self.chunk_offsets(),
            sorted: self.is_sorted(),
        }
    }

    /// Returns a snapshot of the chunk boundary offsets.
    pub fn chunk_offsets(&self) -> Vec<i64> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .chunk_offsets
            .clone()
    }

    /// Returns the configured chunk size in bytes.
    pub fn chunk_size(&self) -> i64 {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .chunk_size
    }

    /// Returns the next byte boundary that will trigger a new chunk offset.
    pub fn next_boundary(&self) -> i64 {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .next_boundary
    }

    /// Appends `offset` if it differs from the last recorded offset and advances `next_boundary`.
    ///
    /// Matches `ReduceFileMeta.addChunkOffset`.
    pub fn add_chunk_offset(&self, offset: i64) {
        let mut state = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
        state.next_boundary = offset.saturating_add(state.chunk_size);
        if state.chunk_offsets.last().copied() != Some(offset) {
            state.chunk_offsets.push(offset);
        }
    }

    /// Records `bytes_flushed` as a chunk boundary if it reached `next_boundary` or `force` is `true`.
    ///
    /// Matches `ReduceFileMeta.updateChunkOffset`.
    pub fn update_chunk_offset(&self, bytes_flushed: i64, force: bool) {
        let mut state = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
        if bytes_flushed >= state.next_boundary || force {
            state.next_boundary = bytes_flushed.saturating_add(state.chunk_size);
            if state.chunk_offsets.last().copied() != Some(bytes_flushed) {
                state.chunk_offsets.push(bytes_flushed);
            }
        }
    }

    /// Returns the last chunk offset, or `None` if `chunk_offsets` is empty.
    pub fn last_chunk_offset(&self) -> Option<i64> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .chunk_offsets
            .last()
            .copied()
    }

    /// Returns the number of readable chunks (`chunk_offsets.len().saturating_sub(1)`).
    ///
    /// Matches `ReduceFileMeta.getNumChunks`.
    pub fn num_chunks(&self) -> usize {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .chunk_offsets
            .len()
            .saturating_sub(1)
    }

    /// Returns the byte range `[offsets[chunk_index], offsets[chunk_index + 1])` for `chunk_index`.
    pub fn chunk_range(&self, chunk_index: usize) -> Option<SegmentRange> {
        let state = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
        let start = *state.chunk_offsets.get(chunk_index)?;
        let end = *state.chunk_offsets.get(chunk_index + 1)?;
        Some(SegmentRange::new(start, end))
    }

    /// Returns all chunk byte ranges derived from consecutive `chunk_offsets` pairs.
    pub fn chunk_ranges(&self) -> Vec<SegmentRange> {
        let state = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
        state
            .chunk_offsets
            .windows(2)
            .map(|w| SegmentRange::new(w[0], w[1]))
            .collect()
    }

    /// Sets explicit segment ranges for range-read / sorted views.
    pub fn set_segment_ranges(&self, ranges: Vec<SegmentRange>) {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .segment_ranges = ranges;
    }

    /// Returns explicit segment ranges if set, otherwise returns [`Self::chunk_ranges`].
    pub fn segment_ranges(&self) -> Vec<SegmentRange> {
        let state = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
        if !state.segment_ranges.is_empty() {
            state.segment_ranges.clone()
        } else {
            state
                .chunk_offsets
                .windows(2)
                .map(|w| SegmentRange::new(w[0], w[1]))
                .collect()
        }
    }

    /// Marks the file as sorted under the sorted synchronization lock.
    ///
    /// Matches `ReduceFileMeta.setSorted`.
    pub fn set_sorted(&self) {
        let _guard = self
            .inner
            .sorted_lock
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        self.inner.sorted.store(true, Ordering::Release);
    }

    /// Returns `true` if the partition file has been sorted.
    #[inline]
    pub fn is_sorted(&self) -> bool {
        self.inner.sorted.load(Ordering::Acquire)
    }

    /// Executes `f` while holding the sorted synchronization lock, matching Java's
    /// `synchronized (reduceFileMeta.getSorted())`.
    pub fn with_sorted_lock<R>(&self, f: impl FnOnce(&AtomicBool) -> R) -> R {
        let _guard = self
            .inner
            .sorted_lock
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        f(&self.inner.sorted)
    }

    /// Returns an independent deep copy of this `ReduceFileMeta`.
    pub fn deep_clone(&self) -> Self {
        let state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let sorted = self.is_sorted();
        Self {
            inner: Arc::new(ReduceFileMetaInner {
                sorted: AtomicBool::new(sorted),
                sorted_lock: Mutex::new(()),
                state: Mutex::new(state),
            }),
        }
    }
}

impl PartialEq for ReduceFileMeta {
    fn eq(&self, other: &Self) -> bool {
        if Arc::ptr_eq(&self.inner, &other.inner) {
            return true;
        }
        let a = self
            .inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let b = other
            .inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        self.is_sorted() == other.is_sorted() && a == b
    }
}

impl Eq for ReduceFileMeta {}

#[derive(Serialize, Deserialize)]
struct ReduceFileMetaSerde {
    sorted: bool,
    chunk_offsets: Vec<i64>,
    chunk_size: i64,
    next_boundary: i64,
    #[serde(default)]
    segment_ranges: Vec<SegmentRange>,
}

impl Serialize for ReduceFileMeta {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        ReduceFileMetaSerde {
            sorted: self.is_sorted(),
            chunk_offsets: state.chunk_offsets,
            chunk_size: state.chunk_size,
            next_boundary: state.next_boundary,
            segment_ranges: state.segment_ranges,
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for ReduceFileMeta {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let dto = ReduceFileMetaSerde::deserialize(deserializer)?;
        Ok(Self {
            inner: Arc::new(ReduceFileMetaInner {
                sorted: AtomicBool::new(dto.sorted),
                sorted_lock: Mutex::new(()),
                state: Mutex::new(ReduceOffsetsState {
                    chunk_offsets: dto.chunk_offsets,
                    chunk_size: dto.chunk_size,
                    next_boundary: dto.next_boundary,
                    segment_ranges: dto.segment_ranges,
                }),
            }),
        })
    }
}

// ---------------------------------------------------------------------------
// SegmentIndex & MapFileMeta
// ---------------------------------------------------------------------------

/// Segment index for one sub-partition mapping `firstBufferIndex -> segmentId`.
///
/// Mirrors `org.apache.celeborn.common.meta.MapFileMeta.SegmentIndex`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct SegmentIndex {
    pub first_buffer_index_to_segment: HashMap<i32, i32>,
}

impl SegmentIndex {
    /// Creates an empty `SegmentIndex`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a `SegmentIndex` from an existing map.
    pub fn from_map(first_buffer_index_to_segment: HashMap<i32, i32>) -> Self {
        Self {
            first_buffer_index_to_segment,
        }
    }

    /// Records the `segment_id` starting at `first_buffer_index`.
    #[inline]
    pub fn add_first_buffer_index_and_segment_id(
        &mut self,
        first_buffer_index: i32,
        segment_id: i32,
    ) {
        self.first_buffer_index_to_segment
            .insert(first_buffer_index, segment_id);
    }

    /// Looks up the `segment_id` whose first buffer is `buffer_index`, if any.
    #[inline]
    pub fn segment_id(&self, buffer_index: i32) -> Option<i32> {
        self.first_buffer_index_to_segment
            .get(&buffer_index)
            .copied()
    }

    /// Returns a reference to the underlying map.
    #[inline]
    pub fn first_buffer_index_to_segment(&self) -> &HashMap<i32, i32> {
        &self.first_buffer_index_to_segment
    }

    /// Converts to protobuf [`PbSegmentIndex`].
    pub fn to_pb(&self) -> PbSegmentIndex {
        PbSegmentIndex {
            first_buffer_index_to_segment: self.first_buffer_index_to_segment.clone(),
        }
    }

    /// Converts from protobuf [`PbSegmentIndex`].
    pub fn from_pb(pb: &PbSegmentIndex) -> Self {
        Self {
            first_buffer_index_to_segment: pb.first_buffer_index_to_segment.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
struct MapFileMetaState {
    buffer_size: i32,
    num_sub_partitions: i32,
    mount_point: Option<String>,
    sub_partition_writing_segment_id: Option<HashMap<i32, i32>>,
    sub_partition_segment_indexes: Option<Vec<SegmentIndex>>,
    is_segment_granularity_visible: bool,
}

#[derive(Debug)]
struct MapFileMetaInner {
    is_writer_closed: AtomicBool,
    state: Mutex<MapFileMetaState>,
}

/// Metadata for a map partition shuffle file: buffer size, sub-partition count, mount point,
/// writer closed flag, and segment-granularity index metadata.
///
/// Mirrors `org.apache.celeborn.common.meta.MapFileMeta`.
///
/// Cloning produces a cheap shared handle to the same underlying state; use
/// [`MapFileMeta::deep_clone`] for an independent copy.
#[derive(Debug, Clone)]
pub struct MapFileMeta {
    inner: Arc<MapFileMetaInner>,
}

impl Default for MapFileMeta {
    /// Creates an uninitialized `MapFileMeta` matching Java `new MapFileMeta()`.
    fn default() -> Self {
        Self {
            inner: Arc::new(MapFileMetaInner {
                is_writer_closed: AtomicBool::new(false),
                state: Mutex::new(MapFileMetaState::default()),
            }),
        }
    }
}

impl MapFileMeta {
    /// Creates a `MapFileMeta` with `buffer_size` and `num_sub_partitions` and empty segment maps.
    ///
    /// Matches `new MapFileMeta(int bufferSize, int numSubPartitions)`.
    pub fn new(buffer_size: i32, num_sub_partitions: i32) -> Self {
        Self::with_segments(
            buffer_size,
            num_sub_partitions,
            false,
            HashMap::new(),
            Vec::new(),
        )
    }

    /// Creates a `MapFileMeta` with explicit segment-granularity metadata.
    ///
    /// Matches the 5-argument Java `MapFileMeta` constructor.
    pub fn with_segments(
        buffer_size: i32,
        num_sub_partitions: i32,
        is_segment_granularity_visible: bool,
        sub_partition_writing_segment_id: HashMap<i32, i32>,
        sub_partition_segment_indexes: Vec<SegmentIndex>,
    ) -> Self {
        Self {
            inner: Arc::new(MapFileMetaInner {
                is_writer_closed: AtomicBool::new(false),
                state: Mutex::new(MapFileMetaState {
                    buffer_size,
                    num_sub_partitions,
                    mount_point: None,
                    sub_partition_writing_segment_id: Some(sub_partition_writing_segment_id),
                    sub_partition_segment_indexes: Some(sub_partition_segment_indexes),
                    is_segment_granularity_visible,
                }),
            }),
        }
    }

    /// Creates a `MapFileMeta` from [`PbMapFileMeta`].
    pub fn from_pb_map_file_meta(pb: &PbMapFileMeta) -> Self {
        Self::new(pb.buffer_size, pb.num_sub_partitions)
    }

    /// Serializes basic map file metadata to [`PbMapFileMeta`].
    pub fn to_pb_map_file_meta(&self) -> PbMapFileMeta {
        let state = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
        PbMapFileMeta {
            buffer_size: state.buffer_size,
            num_sub_partitions: state.num_sub_partitions,
        }
    }

    /// Returns the configured map partition buffer size.
    pub fn buffer_size(&self) -> i32 {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .buffer_size
    }

    /// Sets the map partition buffer size.
    pub fn set_buffer_size(&self, buffer_size: i32) {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .buffer_size = buffer_size;
    }

    /// Returns the number of sub-partitions.
    pub fn num_sub_partitions(&self) -> i32 {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .num_sub_partitions
    }

    /// Sets the number of sub-partitions.
    pub fn set_num_sub_partitions(&self, num_sub_partitions: i32) {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .num_sub_partitions = num_sub_partitions;
    }

    /// Returns the mount point for this map partition file, if set.
    pub fn mount_point(&self) -> Option<String> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .mount_point
            .clone()
    }

    /// Sets the mount point for this map partition file.
    pub fn set_mount_point(&self, mount_point: impl Into<String>) {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .mount_point = Some(mount_point.into());
    }

    /// Returns `true` once the map partition writer has closed.
    #[inline]
    pub fn is_writer_closed(&self) -> bool {
        self.inner.is_writer_closed.load(Ordering::Acquire)
    }

    /// Updates the writer-closed flag.
    #[inline]
    pub fn set_is_writer_closed(&self, closed: bool) {
        self.inner.is_writer_closed.store(closed, Ordering::Release);
    }

    /// Returns `true` if segment-granularity visibility is enabled for this map partition.
    pub fn is_segment_granularity_visible(&self) -> bool {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_segment_granularity_visible
    }

    /// Sets the segment-granularity visibility flag.
    pub fn set_segment_granularity_visible(&self, visible: bool) {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_segment_granularity_visible = visible;
    }

    /// Returns a snapshot of `subPartitionId -> writingSegmentId`, if initialized.
    pub fn sub_partition_writing_segment_id(&self) -> Option<HashMap<i32, i32>> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .sub_partition_writing_segment_id
            .clone()
    }

    /// Replaces the `subPartitionId -> writingSegmentId` map.
    pub fn set_sub_partition_writing_segment_id(&self, map: HashMap<i32, i32>) {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .sub_partition_writing_segment_id = Some(map);
    }

    /// Returns a snapshot of the per-sub-partition [`SegmentIndex`] list, if initialized.
    pub fn sub_partition_segment_indexes(&self) -> Option<Vec<SegmentIndex>> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .sub_partition_segment_indexes
            .clone()
    }

    /// Replaces the per-sub-partition [`SegmentIndex`] list.
    pub fn set_sub_partition_segment_indexes(&self, indexes: Vec<SegmentIndex>) {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .sub_partition_segment_indexes = Some(indexes);
    }

    /// Records the currently active `segment_id` for `sub_partition_id`, initializing the map
    /// if needed. Matches `MapFileMeta.addPartitionSegmentId`.
    pub fn add_partition_segment_id(&self, sub_partition_id: i32, segment_id: i32) {
        let mut state = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
        state
            .sub_partition_writing_segment_id
            .get_or_insert_with(HashMap::new)
            .insert(sub_partition_id, segment_id);
    }

    /// Returns `true` if segment IDs have been initialized on this `MapFileMeta`.
    ///
    /// Matches `MapFileMeta.hasPartitionSegmentIds`.
    pub fn has_partition_segment_ids(&self) -> bool {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .sub_partition_writing_segment_id
            .is_some()
    }

    /// Returns the currently writing `segment_id` for `sub_partition_id`, if present.
    ///
    /// Matches `MapFileMeta.getPartitionWritingSegmentId`.
    pub fn partition_writing_segment_id(&self, sub_partition_id: i32) -> Option<i32> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .sub_partition_writing_segment_id
            .as_ref()
            .and_then(|m| m.get(&sub_partition_id).copied())
    }

    /// Records `(first_buffer_index -> segment_id)` for `sub_partition_id`.
    ///
    /// Lazily allocates `num_sub_partitions` [`SegmentIndex`] entries on first write,
    /// matching `MapFileMeta.addSegmentIdAndFirstBufferIndex`.
    pub fn add_segment_id_and_first_buffer_index(
        &self,
        sub_partition_id: i32,
        first_buffer_index: i32,
        segment_id: i32,
    ) -> Result<(), FileMetaError> {
        let mut state = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
        if sub_partition_id < 0 || sub_partition_id >= state.num_sub_partitions {
            return Err(FileMetaError::InvalidSubPartitionId {
                sub_partition_id,
                num_sub_partitions: state.num_sub_partitions,
            });
        }
        let target_len = state.num_sub_partitions as usize;
        let indexes = state
            .sub_partition_segment_indexes
            .get_or_insert_with(|| vec![SegmentIndex::new(); target_len]);
        if indexes.len() < target_len {
            indexes.resize_with(target_len, SegmentIndex::new);
        }
        indexes[sub_partition_id as usize]
            .add_first_buffer_index_and_segment_id(first_buffer_index, segment_id);
        Ok(())
    }

    /// Looks up the `segment_id` starting at `buffer_index` for `sub_partition_id`.
    ///
    /// Matches `MapFileMeta.getSegmentIdByFirstBufferIndex`.
    pub fn segment_id_by_first_buffer_index(
        &self,
        sub_partition_id: i32,
        buffer_index: i32,
    ) -> Option<i32> {
        if sub_partition_id < 0 {
            return None;
        }
        let state = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
        state
            .sub_partition_segment_indexes
            .as_ref()?
            .get(sub_partition_id as usize)?
            .segment_id(buffer_index)
    }

    /// Returns an independent deep copy of this `MapFileMeta`.
    pub fn deep_clone(&self) -> Self {
        let state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let closed = self.is_writer_closed();
        Self {
            inner: Arc::new(MapFileMetaInner {
                is_writer_closed: AtomicBool::new(closed),
                state: Mutex::new(state),
            }),
        }
    }
}

impl PartialEq for MapFileMeta {
    fn eq(&self, other: &Self) -> bool {
        if Arc::ptr_eq(&self.inner, &other.inner) {
            return true;
        }
        let a = self
            .inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let b = other
            .inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        self.is_writer_closed() == other.is_writer_closed() && a == b
    }
}

impl Eq for MapFileMeta {}

#[derive(Serialize, Deserialize)]
struct MapFileMetaSerde {
    buffer_size: i32,
    num_sub_partitions: i32,
    mount_point: Option<String>,
    sub_partition_writing_segment_id: Option<HashMap<i32, i32>>,
    sub_partition_segment_indexes: Option<Vec<SegmentIndex>>,
    is_writer_closed: bool,
    is_segment_granularity_visible: bool,
}

impl Serialize for MapFileMeta {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        MapFileMetaSerde {
            buffer_size: state.buffer_size,
            num_sub_partitions: state.num_sub_partitions,
            mount_point: state.mount_point,
            sub_partition_writing_segment_id: state.sub_partition_writing_segment_id,
            sub_partition_segment_indexes: state.sub_partition_segment_indexes,
            is_writer_closed: self.is_writer_closed(),
            is_segment_granularity_visible: state.is_segment_granularity_visible,
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for MapFileMeta {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let dto = MapFileMetaSerde::deserialize(deserializer)?;
        Ok(Self {
            inner: Arc::new(MapFileMetaInner {
                is_writer_closed: AtomicBool::new(dto.is_writer_closed),
                state: Mutex::new(MapFileMetaState {
                    buffer_size: dto.buffer_size,
                    num_sub_partitions: dto.num_sub_partitions,
                    mount_point: dto.mount_point,
                    sub_partition_writing_segment_id: dto.sub_partition_writing_segment_id,
                    sub_partition_segment_indexes: dto.sub_partition_segment_indexes,
                    is_segment_granularity_visible: dto.is_segment_granularity_visible,
                }),
            }),
        })
    }
}

// ---------------------------------------------------------------------------
// FileMeta
// ---------------------------------------------------------------------------

/// Partition file metadata union: either [`ReduceFileMeta`] or [`MapFileMeta`].
///
/// Mirrors `org.apache.celeborn.common.meta.FileMeta`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum FileMeta {
    Reduce(ReduceFileMeta),
    Map(MapFileMeta),
}

impl FileMeta {
    /// Returns `true` if this metadata is [`FileMeta::Reduce`].
    #[inline]
    pub fn is_reduce(&self) -> bool {
        matches!(self, Self::Reduce(_))
    }

    /// Returns `true` if this metadata is [`FileMeta::Map`].
    #[inline]
    pub fn is_map(&self) -> bool {
        matches!(self, Self::Map(_))
    }

    /// Returns the corresponding [`PartitionType`].
    #[inline]
    pub fn partition_type(&self) -> PartitionType {
        match self {
            Self::Reduce(_) => PartitionType::Reduce,
            Self::Map(_) => PartitionType::Map,
        }
    }

    /// Borrows the inner [`ReduceFileMeta`], if this is a reduce file.
    #[inline]
    pub fn as_reduce(&self) -> Option<&ReduceFileMeta> {
        match self {
            Self::Reduce(meta) => Some(meta),
            Self::Map(_) => None,
        }
    }

    /// Borrows the inner [`MapFileMeta`], if this is a map file.
    #[inline]
    pub fn as_map(&self) -> Option<&MapFileMeta> {
        match self {
            Self::Map(meta) => Some(meta),
            Self::Reduce(_) => None,
        }
    }

    /// Consumes `self` and extracts [`ReduceFileMeta`].
    pub fn into_reduce(self) -> Result<ReduceFileMeta, FileMetaError> {
        match self {
            Self::Reduce(meta) => Ok(meta),
            Self::Map(_) => Err(FileMetaError::NotReduceFileMeta),
        }
    }

    /// Consumes `self` and extracts [`MapFileMeta`].
    pub fn into_map(self) -> Result<MapFileMeta, FileMetaError> {
        match self {
            Self::Map(meta) => Ok(meta),
            Self::Reduce(_) => Err(FileMetaError::NotMapFileMeta),
        }
    }

    /// Returns an independent deep copy of the underlying metadata.
    pub fn deep_clone(&self) -> Self {
        match self {
            Self::Reduce(meta) => Self::Reduce(meta.deep_clone()),
            Self::Map(meta) => Self::Map(meta.deep_clone()),
        }
    }
}

impl From<ReduceFileMeta> for FileMeta {
    #[inline]
    fn from(meta: ReduceFileMeta) -> Self {
        Self::Reduce(meta)
    }
}

impl From<MapFileMeta> for FileMeta {
    #[inline]
    fn from(meta: MapFileMeta) -> Self {
        Self::Map(meta)
    }
}

// ---------------------------------------------------------------------------
// FileInfoCore (shared base state for DiskFileInfo and MemoryFileInfo)
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct FileInfoCore {
    user_identifier: UserIdentifier,
    partition_split_enabled: AtomicBool,
    file_meta: RwLock<FileMeta>,
    streams: Mutex<HashSet<i64>>,
    bytes_flushed: AtomicI64,
    bytes_flushed_lock: Mutex<()>,
}

impl FileInfoCore {
    fn new(
        user_identifier: UserIdentifier,
        partition_split_enabled: bool,
        file_meta: FileMeta,
        bytes_flushed: i64,
    ) -> Self {
        Self {
            user_identifier,
            partition_split_enabled: AtomicBool::new(partition_split_enabled),
            file_meta: RwLock::new(file_meta),
            streams: Mutex::new(HashSet::new()),
            bytes_flushed: AtomicI64::new(bytes_flushed),
            bytes_flushed_lock: Mutex::new(()),
        }
    }

    #[inline]
    fn user_identifier(&self) -> &UserIdentifier {
        &self.user_identifier
    }

    #[inline]
    fn is_partition_split_enabled(&self) -> bool {
        self.partition_split_enabled.load(Ordering::Acquire)
    }

    #[inline]
    fn set_partition_split_enabled(&self, enabled: bool) {
        self.partition_split_enabled
            .store(enabled, Ordering::Release);
    }

    fn file_meta(&self) -> FileMeta {
        self.file_meta
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    fn replace_file_meta(&self, meta: FileMeta) {
        *self.file_meta.write().unwrap_or_else(|p| p.into_inner()) = meta;
    }

    fn reduce_file_meta(&self) -> Result<ReduceFileMeta, FileMetaError> {
        self.file_meta().into_reduce()
    }

    fn map_file_meta(&self) -> Result<MapFileMeta, FileMetaError> {
        self.file_meta().into_map()
    }

    fn is_reduce_file_meta(&self) -> bool {
        self.file_meta
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .is_reduce()
    }

    fn is_map_file_meta(&self) -> bool {
        self.file_meta
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .is_map()
    }

    #[inline]
    fn bytes_flushed(&self) -> i64 {
        self.bytes_flushed.load(Ordering::Acquire)
    }

    fn update_bytes_flushed(&self, bytes: i64) -> i64 {
        let _guard = self
            .bytes_flushed_lock
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let updated = self
            .bytes_flushed
            .fetch_add(bytes, Ordering::AcqRel)
            .saturating_add(bytes);
        let meta = self.file_meta();
        if let FileMeta::Reduce(reduce_meta) = meta {
            reduce_meta.update_chunk_offset(updated, false);
        }
        updated
    }

    fn add_stream(&self, stream_id: i64) -> Result<bool, FileMetaError> {
        let reduce_meta = self.reduce_file_meta()?;
        Ok(reduce_meta.with_sorted_lock(|sorted| {
            if sorted.load(Ordering::Acquire) {
                false
            } else {
                self.streams
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .insert(stream_id);
                true
            }
        }))
    }

    fn close_stream(&self, stream_id: i64) -> Result<(), FileMetaError> {
        let reduce_meta = self.reduce_file_meta()?;
        reduce_meta.with_sorted_lock(|_| {
            self.streams
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(&stream_id);
        });
        Ok(())
    }

    fn is_streams_empty(&self) -> Result<bool, FileMetaError> {
        let reduce_meta = self.reduce_file_meta()?;
        Ok(reduce_meta.with_sorted_lock(|_| {
            self.streams
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_empty()
        }))
    }

    fn stream_count(&self) -> usize {
        self.streams.lock().unwrap_or_else(|p| p.into_inner()).len()
    }

    fn deep_clone(&self) -> Self {
        let streams = self
            .streams
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        Self {
            user_identifier: self.user_identifier.clone(),
            partition_split_enabled: AtomicBool::new(self.is_partition_split_enabled()),
            file_meta: RwLock::new(self.file_meta().deep_clone()),
            streams: Mutex::new(streams),
            bytes_flushed: AtomicI64::new(self.bytes_flushed()),
            bytes_flushed_lock: Mutex::new(()),
        }
    }
}

// ---------------------------------------------------------------------------
// Writer reference handle for DiskFileInfo (type-erased, cycle-safe)
// ---------------------------------------------------------------------------

enum StoredWriterRef {
    Weak(Weak<dyn Any + Send + Sync>),
    Strong(Arc<dyn Any + Send + Sync>),
}

impl fmt::Debug for StoredWriterRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Weak(w) => f
                .debug_struct("WeakWriterRef")
                .field("alive", &(w.strong_count() > 0))
                .finish(),
            Self::Strong(_) => f.write_str("StrongWriterRef(..)"),
        }
    }
}

// ---------------------------------------------------------------------------
// DiskFileInfo
// ---------------------------------------------------------------------------

/// Metadata describing a shuffle file stored on local disk (HDD/SSD) or DFS (HDFS/S3/OSS).
///
/// Mirrors `org.apache.celeborn.common.meta.DiskFileInfo`, including sorted/index/success path
/// derivation, flushed byte tracking, an optional type-erased writer reference, and
/// protobuf crash-recovery serialization (`PbFileInfo`, `PbFileInfoMap`, `PbDiskFileInfo`).
#[derive(Debug)]
pub struct DiskFileInfo {
    core: FileInfoCore,
    file_path: String,
    storage_type: StorageType,
    writer_ref: Mutex<Option<StoredWriterRef>>,
}

impl DiskFileInfo {
    /// Creates a new `DiskFileInfo` with `bytes_flushed = 0`.
    pub fn new(
        user_identifier: UserIdentifier,
        partition_split_enabled: bool,
        file_meta: FileMeta,
        file_path: impl Into<String>,
        storage_type: StorageType,
    ) -> Self {
        Self {
            core: FileInfoCore::new(user_identifier, partition_split_enabled, file_meta, 0),
            file_path: file_path.into(),
            storage_type,
            writer_ref: Mutex::new(None),
        }
    }

    /// Creates a `DiskFileInfo` with explicit `bytes_flushed` (used during recovery restore
    /// and tests). `storage_type: None` defaults to [`StorageType::Hdd`], matching Java.
    pub fn with_bytes_flushed(
        user_identifier: UserIdentifier,
        partition_split_enabled: bool,
        file_meta: FileMeta,
        file_path: impl Into<String>,
        storage_type: Option<StorageType>,
        bytes_flushed: i64,
    ) -> Self {
        Self {
            core: FileInfoCore::new(
                user_identifier,
                partition_split_enabled,
                file_meta,
                bytes_flushed,
            ),
            file_path: file_path.into(),
            storage_type: storage_type.unwrap_or(StorageType::Hdd),
            writer_ref: Mutex::new(None),
        }
    }

    /// Creates a `DiskFileInfo` with `partition_split_enabled = true` and `StorageType::Hdd`.
    ///
    /// Matches `DiskFileInfo(UserIdentifier, FileMeta, String)`.
    pub fn with_default_hdd(
        user_identifier: UserIdentifier,
        file_meta: FileMeta,
        file_path: impl Into<String>,
    ) -> Self {
        Self::new(
            user_identifier,
            true,
            file_meta,
            file_path,
            StorageType::Hdd,
        )
    }

    /// Convenience constructor for a reduce partition file on `HDD` with `chunk_size`.
    ///
    /// Matches the Java test constructor `DiskFileInfo(File, UserIdentifier, CelebornConf)`.
    pub fn for_reduce_file(
        file_path: impl Into<String>,
        user_identifier: UserIdentifier,
        chunk_size: i64,
    ) -> Self {
        Self::new(
            user_identifier,
            true,
            FileMeta::Reduce(ReduceFileMeta::with_offsets_and_chunk_size(
                vec![0],
                chunk_size,
            )),
            file_path,
            StorageType::Hdd,
        )
    }

    // --- Common FileInfo methods ---

    #[inline]
    pub fn user_identifier(&self) -> &UserIdentifier {
        self.core.user_identifier()
    }

    #[inline]
    pub fn is_partition_split_enabled(&self) -> bool {
        self.core.is_partition_split_enabled()
    }

    #[inline]
    pub fn set_partition_split_enabled(&self, enabled: bool) {
        self.core.set_partition_split_enabled(enabled);
    }

    #[inline]
    pub fn file_meta(&self) -> FileMeta {
        self.core.file_meta()
    }

    #[inline]
    pub fn replace_file_meta(&self, meta: FileMeta) {
        self.core.replace_file_meta(meta);
    }

    #[inline]
    pub fn reduce_file_meta(&self) -> Result<ReduceFileMeta, FileMetaError> {
        self.core.reduce_file_meta()
    }

    #[inline]
    pub fn map_file_meta(&self) -> Result<MapFileMeta, FileMetaError> {
        self.core.map_file_meta()
    }

    #[inline]
    pub fn is_reduce_file_meta(&self) -> bool {
        self.core.is_reduce_file_meta()
    }

    #[inline]
    pub fn is_map_file_meta(&self) -> bool {
        self.core.is_map_file_meta()
    }

    /// Returns the total flushed file length in bytes (`FileInfo.getFileLength`).
    #[inline]
    pub fn file_length(&self) -> i64 {
        self.core.bytes_flushed()
    }

    /// Alias for [`Self::file_length`].
    #[inline]
    pub fn bytes_flushed(&self) -> i64 {
        self.core.bytes_flushed()
    }

    /// Atomically increments `bytes_flushed` and updates `ReduceFileMeta` chunk offsets if needed.
    #[inline]
    pub fn update_bytes_flushed(&self, bytes: i64) -> i64 {
        self.core.update_bytes_flushed(bytes)
    }

    /// Registers an active fetch stream on an unsorted reduce file.
    ///
    /// Returns `Ok(false)` if the file is already marked sorted.
    #[inline]
    pub fn add_stream(&self, stream_id: i64) -> Result<bool, FileMetaError> {
        self.core.add_stream(stream_id)
    }

    /// Unregisters a previously added fetch stream on a reduce file.
    #[inline]
    pub fn close_stream(&self, stream_id: i64) -> Result<(), FileMetaError> {
        self.core.close_stream(stream_id)
    }

    /// Returns `Ok(true)` if no unsorted fetch streams are currently reading this reduce file.
    #[inline]
    pub fn is_streams_empty(&self) -> Result<bool, FileMetaError> {
        self.core.is_streams_empty()
    }

    /// Returns the current number of active fetch streams tracked on this file.
    #[inline]
    pub fn stream_count(&self) -> usize {
        self.core.stream_count()
    }

    // --- Path & storage tier methods ---

    /// Returns the raw file path string (local path or HDFS/S3/OSS URI).
    #[inline]
    pub fn file_path(&self) -> &str {
        &self.file_path
    }

    /// Returns `file_path` as a [`std::path::Path`] (for local filesystem files).
    #[inline]
    pub fn path(&self) -> &Path {
        Path::new(&self.file_path)
    }

    /// Returns `<file_path>.sorted`.
    #[inline]
    pub fn sorted_path(&self) -> String {
        get_sorted_file_path(&self.file_path)
    }

    /// Returns `<file_path>.index`.
    #[inline]
    pub fn index_path(&self) -> String {
        get_index_file_path(&self.file_path)
    }

    /// Returns the DFS file URI (`file_path`).
    #[inline]
    pub fn dfs_path(&self) -> &str {
        &self.file_path
    }

    /// Returns the DFS index file URI (`<file_path>.index`).
    #[inline]
    pub fn dfs_index_path(&self) -> String {
        get_index_file_path(&self.file_path)
    }

    /// Returns the DFS sorted file URI (`<file_path>.sorted`).
    #[inline]
    pub fn dfs_sorted_path(&self) -> String {
        get_sorted_file_path(&self.file_path)
    }

    /// Returns the DFS writer-success marker URI (`<file_path>.success`).
    #[inline]
    pub fn dfs_writer_success_path(&self) -> String {
        get_write_success_file_path(&self.file_path)
    }

    /// Returns the peer partition's DFS writer-success marker URI.
    #[inline]
    pub fn dfs_peer_writer_success_path(&self) -> String {
        get_write_success_file_path(&get_peer_path(&self.file_path))
    }

    /// Returns the four DFS paths deleted by `DiskFileInfo.deleteAllFiles`
    /// (`[data, write_success, index, sorted]`).
    pub fn all_dfs_paths(&self) -> [String; 4] {
        [
            self.file_path.clone(),
            self.dfs_writer_success_path(),
            self.dfs_index_path(),
            self.dfs_sorted_path(),
        ]
    }

    /// Best-effort deletion of local data, `.index`, and `.sorted` files when `!is_dfs()`.
    ///
    /// Mirrors the local branch of `DiskFileInfo.deleteAllFiles`.
    pub fn delete_local_files(&self) {
        if self.is_dfs() {
            return;
        }
        for path in [
            self.file_path.clone(),
            self.index_path(),
            self.sorted_path(),
        ] {
            if let Err(err) = std::fs::remove_file(&path) {
                if err.kind() != std::io::ErrorKind::NotFound {
                    debug!(path = %path, error = %err, "failed to delete local shuffle file");
                }
            }
        }
    }

    /// Returns the map partition's mount point, or [`FileMetaError::NotMapFileMeta`].
    pub fn mount_point(&self) -> Result<Option<String>, FileMetaError> {
        Ok(self.map_file_meta()?.mount_point())
    }

    /// Sets the map partition's mount point, or returns [`FileMetaError::NotMapFileMeta`].
    pub fn set_mount_point(&self, mount_point: impl Into<String>) -> Result<(), FileMetaError> {
        self.map_file_meta()?.set_mount_point(mount_point);
        Ok(())
    }

    /// Returns the storage tier type.
    #[inline]
    pub fn storage_type(&self) -> StorageType {
        self.storage_type
    }

    #[inline]
    pub fn is_hdfs(&self) -> bool {
        self.storage_type == StorageType::Hdfs
    }

    #[inline]
    pub fn is_s3(&self) -> bool {
        self.storage_type == StorageType::S3
    }

    #[inline]
    pub fn is_oss(&self) -> bool {
        self.storage_type == StorageType::Oss
    }

    #[inline]
    pub fn is_dfs(&self) -> bool {
        self.storage_type.is_dfs()
    }

    #[inline]
    pub fn is_local_disk(&self) -> bool {
        self.storage_type.is_local_disk()
    }

    // --- Writer reference ---

    /// Attaches a weak, cycle-safe reference to the active writer owning this file.
    pub fn set_writer_weak<T: Any + Send + Sync>(&self, writer: Weak<T>) {
        let weak_any: Weak<dyn Any + Send + Sync> = writer;
        *self.writer_ref.lock().unwrap_or_else(|p| p.into_inner()) =
            Some(StoredWriterRef::Weak(weak_any));
    }

    /// Attaches a strong reference to the active writer owning this file.
    pub fn set_writer<T: Any + Send + Sync>(&self, writer: Arc<T>) {
        let strong_any: Arc<dyn Any + Send + Sync> = writer;
        *self.writer_ref.lock().unwrap_or_else(|p| p.into_inner()) =
            Some(StoredWriterRef::Strong(strong_any));
    }

    /// Clears any attached writer reference.
    pub fn clear_writer(&self) {
        *self.writer_ref.lock().unwrap_or_else(|p| p.into_inner()) = None;
    }

    /// Resolves and downcasts the attached writer reference to `Arc<T>`, if present and alive.
    pub fn writer<T: Any + Send + Sync>(&self) -> Option<Arc<T>> {
        let guard = self.writer_ref.lock().unwrap_or_else(|p| p.into_inner());
        let arc_any = match guard.as_ref()? {
            StoredWriterRef::Weak(w) => w.upgrade()?,
            StoredWriterRef::Strong(s) => Arc::clone(s),
        };
        arc_any.downcast::<T>().ok()
    }

    /// Returns `true` if a live writer reference is currently attached.
    pub fn has_writer(&self) -> bool {
        let guard = self.writer_ref.lock().unwrap_or_else(|p| p.into_inner());
        match guard.as_ref() {
            Some(StoredWriterRef::Weak(w)) => w.strong_count() > 0,
            Some(StoredWriterRef::Strong(_)) => true,
            None => false,
        }
    }

    // --- Recovery serialization (PbFileInfo / PbDiskFileInfo) ---

    /// Converts this `DiskFileInfo` into wire-compatible [`PbFileInfo`] for crash recovery.
    ///
    /// Mirrors `PbSerDeUtils.toPbFileInfo`.
    pub fn to_pb(&self) -> PbFileInfo {
        let user = self.user_identifier();
        let pb_user = PbUserIdentifier {
            tenant_id: user.tenant_id.clone(),
            name: user.name.clone(),
        };
        match self.file_meta() {
            FileMeta::Map(map_meta) => {
                let partition_writing_segment = map_meta
                    .sub_partition_writing_segment_id()
                    .unwrap_or_default();
                let segment_index = map_meta
                    .sub_partition_segment_indexes()
                    .unwrap_or_default()
                    .iter()
                    .map(SegmentIndex::to_pb)
                    .collect();
                PbFileInfo {
                    file_path: self.file_path.clone(),
                    chunk_offsets: Vec::new(),
                    user_identifier: Some(pb_user),
                    partition_type: PartitionType::Map.value(),
                    buffer_size: map_meta.buffer_size(),
                    num_subpartitions: map_meta.num_sub_partitions(),
                    bytes_flushed: self.bytes_flushed(),
                    partition_split_enabled: self.is_partition_split_enabled(),
                    is_segment_granularity_visible: map_meta.is_segment_granularity_visible(),
                    partition_writing_segment,
                    segment_index,
                    storage_type: self.storage_type.value(),
                }
            }
            FileMeta::Reduce(reduce_meta) => PbFileInfo {
                file_path: self.file_path.clone(),
                chunk_offsets: reduce_meta.chunk_offsets(),
                user_identifier: Some(pb_user),
                partition_type: PartitionType::Reduce.value(),
                buffer_size: 0,
                num_subpartitions: 0,
                bytes_flushed: self.bytes_flushed(),
                partition_split_enabled: self.is_partition_split_enabled(),
                is_segment_granularity_visible: false,
                partition_writing_segment: HashMap::new(),
                segment_index: Vec::new(),
                storage_type: self.storage_type.value(),
            },
        }
    }

    /// Reconstructs a `DiskFileInfo` from [`PbFileInfo`].
    ///
    /// Mirrors `PbSerDeUtils.fromPbFileInfo(PbFileInfo)`.
    pub fn from_pb(pb: &PbFileInfo) -> Result<Self, FileMetaError> {
        let pb_user = pb.user_identifier.as_ref().ok_or_else(|| {
            FileMetaError::InvalidUserIdentifier(DomainError::InvalidUserIdentifier(
                "missing userIdentifier in PbFileInfo".to_string(),
            ))
        })?;
        let user_identifier = UserIdentifier::new(&pb_user.tenant_id, &pb_user.name)?;
        Self::from_pb_with_user(pb, user_identifier)
    }

    /// Reconstructs a `DiskFileInfo` from [`PbFileInfo`] with a pre-resolved [`UserIdentifier`].
    ///
    /// Mirrors `PbSerDeUtils.fromPbFileInfo(PbFileInfo, UserIdentifier)`.
    pub fn from_pb_with_user(
        pb: &PbFileInfo,
        user_identifier: UserIdentifier,
    ) -> Result<Self, FileMetaError> {
        let meta = match PartitionType::from_i32_or_default(pb.partition_type) {
            PartitionType::Reduce => {
                FileMeta::Reduce(ReduceFileMeta::with_offsets(pb.chunk_offsets.clone()))
            }
            PartitionType::Map => {
                let segment_indexes = pb.segment_index.iter().map(SegmentIndex::from_pb).collect();
                let map_meta = MapFileMeta::with_segments(
                    pb.buffer_size,
                    pb.num_subpartitions,
                    pb.is_segment_granularity_visible,
                    pb.partition_writing_segment.clone(),
                    segment_indexes,
                );
                // Writer is always closed for committed/recovered file info.
                map_meta.set_is_writer_closed(true);
                FileMeta::Map(map_meta)
            }
        };

        let storage_type = if pb.storage_type == 0 {
            Some(infer_storage_type_from_path(&pb.file_path))
        } else {
            StorageType::from_i32(pb.storage_type).ok()
        };

        Ok(Self::with_bytes_flushed(
            user_identifier,
            pb.partition_split_enabled,
            meta,
            pb.file_path.clone(),
            storage_type,
            pb.bytes_flushed,
        ))
    }

    /// Encodes this `DiskFileInfo` as serialized `PbFileInfo` bytes for redb persistence.
    pub fn encode_recovery_bytes(&self) -> Vec<u8> {
        self.to_pb().encode_to_vec()
    }

    /// Decodes a `DiskFileInfo` from serialized `PbFileInfo` bytes.
    pub fn decode_recovery_bytes(bytes: &[u8]) -> Result<Self, FileMetaError> {
        let pb =
            PbFileInfo::decode(bytes).map_err(|err| FileMetaError::DecodeError(err.to_string()))?;
        Self::from_pb(&pb)
    }

    /// Converts this `DiskFileInfo` into [`PbDiskFileInfo`].
    pub fn to_pb_disk_file_info(&self) -> PbDiskFileInfo {
        let user = self.user_identifier();
        let (map_file_meta, reduce_file_meta, chunk_offsets, mount_point) = match self.file_meta() {
            FileMeta::Map(map_meta) => (
                Some(map_meta.to_pb_map_file_meta()),
                None,
                Vec::new(),
                map_meta.mount_point().unwrap_or_default(),
            ),
            FileMeta::Reduce(reduce_meta) => {
                let offsets = reduce_meta.chunk_offsets();
                (None, Some(reduce_meta.to_pb()), offsets, String::new())
            }
        };

        let storage_info = PbStorageInfo {
            r#type: self.storage_type.value(),
            mount_point,
            final_result: true,
            file_path: self.file_path.clone(),
            available_storage_types: StorageInfo::ALL_TYPES_AVAILABLE_MASK,
            file_size: self.bytes_flushed(),
            chunk_offsets,
        };

        PbDiskFileInfo {
            user_identifier: Some(PbUserIdentifier {
                tenant_id: user.tenant_id.clone(),
                name: user.name.clone(),
            }),
            partition_split_enabled: self.is_partition_split_enabled(),
            map_file_meta,
            reduce_file_meta,
            storage_info: Some(storage_info),
            bytes_flushed: self.bytes_flushed(),
        }
    }

    /// Reconstructs a `DiskFileInfo` from [`PbDiskFileInfo`].
    pub fn from_pb_disk_file_info(pb: &PbDiskFileInfo) -> Result<Self, FileMetaError> {
        let pb_user = pb.user_identifier.as_ref().ok_or_else(|| {
            FileMetaError::InvalidUserIdentifier(DomainError::InvalidUserIdentifier(
                "missing userIdentifier in PbDiskFileInfo".to_string(),
            ))
        })?;
        let user_identifier = UserIdentifier::new(&pb_user.tenant_id, &pb_user.name)?;
        let storage_info = pb.storage_info.as_ref();
        let file_path = storage_info
            .map(|s| s.file_path.clone())
            .unwrap_or_default();
        let storage_type = storage_info
            .and_then(|s| {
                if s.r#type == 0 {
                    Some(infer_storage_type_from_path(&s.file_path))
                } else {
                    StorageType::from_i32(s.r#type).ok()
                }
            })
            .or_else(|| Some(infer_storage_type_from_path(&file_path)));

        let meta = if let Some(map_pb) = pb.map_file_meta.as_ref() {
            let map_meta = MapFileMeta::from_pb_map_file_meta(map_pb);
            if let Some(mp) = storage_info.map(|s| s.mount_point.as_str()) {
                if !mp.is_empty() {
                    map_meta.set_mount_point(mp);
                }
            }
            map_meta.set_is_writer_closed(true);
            FileMeta::Map(map_meta)
        } else if let Some(reduce_pb) = pb.reduce_file_meta.as_ref() {
            FileMeta::Reduce(ReduceFileMeta::from_pb(reduce_pb))
        } else {
            let offsets = storage_info
                .map(|s| s.chunk_offsets.clone())
                .unwrap_or_default();
            FileMeta::Reduce(ReduceFileMeta::with_offsets(offsets))
        };

        Ok(Self::with_bytes_flushed(
            user_identifier,
            pb.partition_split_enabled,
            meta,
            file_path,
            storage_type,
            pb.bytes_flushed,
        ))
    }

    /// Returns an independent deep copy of this `DiskFileInfo` (without carrying over `writer_ref`).
    pub fn deep_clone(&self) -> Self {
        Self {
            core: self.core.deep_clone(),
            file_path: self.file_path.clone(),
            storage_type: self.storage_type,
            writer_ref: Mutex::new(None),
        }
    }
}

impl PartialEq for DiskFileInfo {
    fn eq(&self, other: &Self) -> bool {
        self.file_path == other.file_path
            && self.storage_type == other.storage_type
            && self.user_identifier() == other.user_identifier()
            && self.is_partition_split_enabled() == other.is_partition_split_enabled()
            && self.bytes_flushed() == other.bytes_flushed()
            && self.file_meta() == other.file_meta()
    }
}

impl Eq for DiskFileInfo {}

#[derive(Serialize, Deserialize)]
struct DiskFileInfoSerde {
    user_identifier: UserIdentifier,
    partition_split_enabled: bool,
    file_meta: FileMeta,
    file_path: String,
    storage_type: StorageType,
    bytes_flushed: i64,
}

impl Serialize for DiskFileInfo {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        DiskFileInfoSerde {
            user_identifier: self.user_identifier().clone(),
            partition_split_enabled: self.is_partition_split_enabled(),
            file_meta: self.file_meta(),
            file_path: self.file_path.clone(),
            storage_type: self.storage_type,
            bytes_flushed: self.bytes_flushed(),
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for DiskFileInfo {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let dto = DiskFileInfoSerde::deserialize(deserializer)?;
        Ok(Self::with_bytes_flushed(
            dto.user_identifier,
            dto.partition_split_enabled,
            dto.file_meta,
            dto.file_path,
            Some(dto.storage_type),
            dto.bytes_flushed,
        ))
    }
}

/// Serializes a map of `fileName -> DiskFileInfo` into [`PbFileInfoMap`] bytes.
///
/// Mirrors `PbSerDeUtils.toPbFileInfoMap`.
pub fn encode_file_info_map(file_infos: &HashMap<String, DiskFileInfo>) -> Vec<u8> {
    let values = file_infos
        .iter()
        .map(|(k, v)| (k.clone(), v.to_pb()))
        .collect();
    PbFileInfoMap { values }.encode_to_vec()
}

/// Deserializes [`PbFileInfoMap`] bytes into `fileName -> DiskFileInfo`, populating
/// `MapFileMeta.mount_point` using [`DeviceInfo::get_mount_point`] when `mount_points` is given.
///
/// Mirrors `PbSerDeUtils.fromPbFileInfoMap`.
pub fn decode_file_info_map(
    data: &[u8],
    mount_points: Option<&HashSet<String>>,
) -> Result<HashMap<String, DiskFileInfo>, FileMetaError> {
    let pb_map =
        PbFileInfoMap::decode(data).map_err(|err| FileMetaError::DecodeError(err.to_string()))?;
    let mut user_cache: HashMap<(String, String), UserIdentifier> = HashMap::new();
    let mut result = HashMap::with_capacity(pb_map.values.len());

    for (file_name, pb_file_info) in pb_map.values {
        let pb_user = pb_file_info.user_identifier.as_ref().ok_or_else(|| {
            FileMetaError::InvalidUserIdentifier(DomainError::InvalidUserIdentifier(format!(
                "missing userIdentifier for file {file_name}"
            )))
        })?;
        let cache_key = (pb_user.tenant_id.clone(), pb_user.name.clone());
        let user_id = if let Some(existing) = user_cache.get(&cache_key) {
            existing.clone()
        } else {
            let parsed = UserIdentifier::new(&pb_user.tenant_id, &pb_user.name)?;
            user_cache.insert(cache_key, parsed.clone());
            parsed
        };

        let disk_file_info = DiskFileInfo::from_pb_with_user(&pb_file_info, user_id)?;
        if let (Some(mounts), Ok(map_meta)) = (mount_points, disk_file_info.map_file_meta()) {
            let mp = DeviceInfo::get_mount_point(
                disk_file_info.file_path(),
                mounts.iter().map(String::as_str),
            );
            map_meta.set_mount_point(mp);
        }
        result.insert(file_name, disk_file_info);
    }

    Ok(result)
}

// ---------------------------------------------------------------------------
// MemoryFileInfo
// ---------------------------------------------------------------------------

/// Metadata and in-memory chunk buffers for a shuffle partition stored in RAM.
///
/// Mirrors `org.apache.celeborn.common.meta.MemoryFileInfo`, holding the raw chunk
/// [`CompositeBuffer`], the sorted [`CompositeBuffer`], and the per-mapper
/// `BTreeMap<i32, Vec<ShuffleBlockInfo>>` range index.
#[derive(Debug)]
pub struct MemoryFileInfo {
    core: FileInfoCore,
    buffer: Mutex<Option<CompositeBuffer>>,
    sorted_buffer: Mutex<Option<CompositeBuffer>>,
    sorted_indexes: Mutex<Option<BTreeMap<i32, Vec<ShuffleBlockInfo>>>>,
}

impl MemoryFileInfo {
    /// Creates an empty `MemoryFileInfo` with no allocated buffers yet.
    pub fn new(
        user_identifier: UserIdentifier,
        partition_split_enabled: bool,
        file_meta: FileMeta,
    ) -> Self {
        Self {
            core: FileInfoCore::new(user_identifier, partition_split_enabled, file_meta, 0),
            buffer: Mutex::new(None),
            sorted_buffer: Mutex::new(None),
            sorted_indexes: Mutex::new(None),
        }
    }

    /// Creates a `MemoryFileInfo` pre-populated with `buffer` (used by `PartitionFilesSorter`
    /// for temporary range-read views).
    pub fn with_buffer(
        user_identifier: UserIdentifier,
        partition_split_enabled: bool,
        file_meta: FileMeta,
        buffer: CompositeBuffer,
    ) -> Self {
        let len = buffer.len() as i64;
        Self {
            core: FileInfoCore::new(user_identifier, partition_split_enabled, file_meta, len),
            buffer: Mutex::new(Some(buffer)),
            sorted_buffer: Mutex::new(None),
            sorted_indexes: Mutex::new(None),
        }
    }

    // --- Common FileInfo methods ---

    #[inline]
    pub fn user_identifier(&self) -> &UserIdentifier {
        self.core.user_identifier()
    }

    #[inline]
    pub fn is_partition_split_enabled(&self) -> bool {
        self.core.is_partition_split_enabled()
    }

    #[inline]
    pub fn set_partition_split_enabled(&self, enabled: bool) {
        self.core.set_partition_split_enabled(enabled);
    }

    #[inline]
    pub fn file_meta(&self) -> FileMeta {
        self.core.file_meta()
    }

    #[inline]
    pub fn replace_file_meta(&self, meta: FileMeta) {
        self.core.replace_file_meta(meta);
    }

    #[inline]
    pub fn reduce_file_meta(&self) -> Result<ReduceFileMeta, FileMetaError> {
        self.core.reduce_file_meta()
    }

    #[inline]
    pub fn map_file_meta(&self) -> Result<MapFileMeta, FileMetaError> {
        self.core.map_file_meta()
    }

    #[inline]
    pub fn is_reduce_file_meta(&self) -> bool {
        self.core.is_reduce_file_meta()
    }

    #[inline]
    pub fn is_map_file_meta(&self) -> bool {
        self.core.is_map_file_meta()
    }

    #[inline]
    pub fn file_length(&self) -> i64 {
        self.core.bytes_flushed()
    }

    #[inline]
    pub fn bytes_flushed(&self) -> i64 {
        self.core.bytes_flushed()
    }

    #[inline]
    pub fn update_bytes_flushed(&self, bytes: i64) -> i64 {
        self.core.update_bytes_flushed(bytes)
    }

    #[inline]
    pub fn add_stream(&self, stream_id: i64) -> Result<bool, FileMetaError> {
        self.core.add_stream(stream_id)
    }

    #[inline]
    pub fn close_stream(&self, stream_id: i64) -> Result<(), FileMetaError> {
        self.core.close_stream(stream_id)
    }

    #[inline]
    pub fn is_streams_empty(&self) -> Result<bool, FileMetaError> {
        self.core.is_streams_empty()
    }

    #[inline]
    pub fn stream_count(&self) -> usize {
        self.core.stream_count()
    }

    /// Always returns `""`, matching `MemoryFileInfo.getFilePath()`.
    #[inline]
    pub fn file_path(&self) -> &str {
        ""
    }

    /// Always returns [`StorageType::Memory`].
    #[inline]
    pub fn storage_type(&self) -> StorageType {
        StorageType::Memory
    }

    // --- In-memory buffer & sorted map-range index methods ---

    /// Returns a zero-copy clone of the primary chunk buffer, if present.
    pub fn buffer(&self) -> Option<CompositeBuffer> {
        self.buffer
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// Sets or replaces the primary chunk buffer.
    pub fn set_buffer(&self, buffer: CompositeBuffer) {
        *self.buffer.lock().unwrap_or_else(|p| p.into_inner()) = Some(buffer);
    }

    /// Appends a [`Bytes`] chunk into the primary buffer (lazily creating it if `None`).
    pub fn append_buffer(&self, chunk: Bytes) {
        let mut guard = self.buffer.lock().unwrap_or_else(|p| p.into_inner());
        guard.get_or_insert_with(CompositeBuffer::new).push(chunk);
    }

    /// Returns the readable byte length of the primary buffer (0 if unset/released).
    pub fn buffer_len(&self) -> usize {
        self.buffer
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .map_or(0, CompositeBuffer::len)
    }

    /// Returns a zero-copy clone of the sorted chunk buffer, if present.
    pub fn sorted_buffer(&self) -> Option<CompositeBuffer> {
        self.sorted_buffer
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// Sets or replaces the sorted chunk buffer.
    pub fn set_sorted_buffer(&self, sorted_buffer: CompositeBuffer) {
        *self.sorted_buffer.lock().unwrap_or_else(|p| p.into_inner()) = Some(sorted_buffer);
    }

    /// Returns a snapshot of the sorted map-ID block index (`mapId -> Vec<ShuffleBlockInfo>`).
    pub fn sorted_indexes(&self) -> Option<BTreeMap<i32, Vec<ShuffleBlockInfo>>> {
        self.sorted_indexes
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// Sets or replaces the sorted map-ID block index.
    pub fn set_sorted_indexes(&self, sorted_indexes: BTreeMap<i32, Vec<ShuffleBlockInfo>>) {
        *self
            .sorted_indexes
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(sorted_indexes);
    }

    /// Returns all `(map_id, blocks)` entries in `[start_map_index, end_map_index)` from
    /// `sorted_indexes`, if sorting has populated the index.
    pub fn map_range_blocks(
        &self,
        start_map_index: i32,
        end_map_index: i32,
    ) -> Option<Vec<(i32, Vec<ShuffleBlockInfo>)>> {
        let guard = self
            .sorted_indexes
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let index_map = guard.as_ref()?;
        let max_exclusive = if end_map_index == i32::MAX {
            match index_map.keys().next_back() {
                Some(&max_key) => max_key.saturating_add(1),
                None => return Some(Vec::new()),
            }
        } else {
            end_map_index
        };
        if start_map_index >= max_exclusive {
            return Some(Vec::new());
        }
        Some(
            index_map
                .range(start_map_index..max_exclusive)
                .map(|(&k, v)| (k, v.clone()))
                .collect(),
        )
    }

    /// Constructs a temporary [`MemoryFileInfo`] sliced to `[start_map_index, end_map_index)`
    /// with chunk offsets computed for `fetch_chunk_size`.
    ///
    /// Returns `None` if either `sorted_buffer` or `sorted_indexes` has not been populated yet.
    pub fn slice_sorted_for_map_range(
        &self,
        start_map_index: i32,
        end_map_index: i32,
        fetch_chunk_size: i64,
    ) -> Option<MemoryFileInfo> {
        let sorted_buffer = self.sorted_buffer()?;
        let indexes = self.sorted_indexes()?;
        let chunk_offsets = get_chunk_offsets_from_shuffle_block_infos(
            start_map_index,
            end_map_index,
            fetch_chunk_size,
            &indexes,
            true,
        );
        let reduce_meta =
            ReduceFileMeta::with_offsets_and_chunk_size(chunk_offsets, fetch_chunk_size);
        let target_buffer = slice_sorted_buffer_by_map_range(
            start_map_index,
            end_map_index,
            &indexes,
            &sorted_buffer,
            fetch_chunk_size,
        );
        Some(MemoryFileInfo::with_buffer(
            self.user_identifier().clone(),
            self.is_partition_split_enabled(),
            FileMeta::Reduce(reduce_meta),
            target_buffer,
        ))
    }

    /// Releases in-memory buffers and returns the byte size of the primary buffer that was freed.
    ///
    /// Mirrors `MemoryFileInfo.releaseMemoryBuffers()`.
    pub fn release_memory_buffers(&self) -> usize {
        let buffer_size = self
            .buffer
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
            .map_or(0, |mut b| b.clear());
        self.sorted_buffer
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        self.sorted_indexes
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        info!(
            user = %self.user_identifier(),
            removed_bytes = buffer_size,
            "MemoryFileInfo expired, released memory buffers"
        );
        buffer_size
    }

    /// Returns an independent deep copy of this `MemoryFileInfo`.
    pub fn deep_clone(&self) -> Self {
        Self {
            core: self.core.deep_clone(),
            buffer: Mutex::new(self.buffer()),
            sorted_buffer: Mutex::new(self.sorted_buffer()),
            sorted_indexes: Mutex::new(self.sorted_indexes()),
        }
    }
}

// ---------------------------------------------------------------------------
// FileInfo (unified enum over DiskFileInfo and MemoryFileInfo)
// ---------------------------------------------------------------------------

/// Polymorphic handle over a shuffle partition's file metadata, either on disk/DFS
/// ([`DiskFileInfo`]) or in memory ([`MemoryFileInfo`]).
///
/// Mirrors `org.apache.celeborn.common.meta.FileInfo`.
#[derive(Debug)]
pub enum FileInfo {
    Disk(DiskFileInfo),
    Memory(MemoryFileInfo),
}

impl FileInfo {
    #[inline]
    fn core(&self) -> &FileInfoCore {
        match self {
            Self::Disk(d) => &d.core,
            Self::Memory(m) => &m.core,
        }
    }

    /// Returns `true` if this is a [`FileInfo::Disk`].
    #[inline]
    pub fn is_disk(&self) -> bool {
        matches!(self, Self::Disk(_))
    }

    /// Returns `true` if this is a [`FileInfo::Memory`].
    #[inline]
    pub fn is_memory(&self) -> bool {
        matches!(self, Self::Memory(_))
    }

    /// Borrows the inner [`DiskFileInfo`], if this is a disk/DFS file.
    #[inline]
    pub fn as_disk(&self) -> Option<&DiskFileInfo> {
        match self {
            Self::Disk(d) => Some(d),
            Self::Memory(_) => None,
        }
    }

    /// Borrows the inner [`MemoryFileInfo`], if this is an in-memory file.
    #[inline]
    pub fn as_memory(&self) -> Option<&MemoryFileInfo> {
        match self {
            Self::Memory(m) => Some(m),
            Self::Disk(_) => None,
        }
    }

    /// Extracts [`DiskFileInfo`], or returns [`FileMetaError::NotDiskFileInfo`].
    pub fn into_disk(self) -> Result<DiskFileInfo, FileMetaError> {
        match self {
            Self::Disk(d) => Ok(d),
            Self::Memory(_) => Err(FileMetaError::NotDiskFileInfo),
        }
    }

    /// Extracts [`MemoryFileInfo`], or returns [`FileMetaError::NotMemoryFileInfo`].
    pub fn into_memory(self) -> Result<MemoryFileInfo, FileMetaError> {
        match self {
            Self::Memory(m) => Ok(m),
            Self::Disk(_) => Err(FileMetaError::NotMemoryFileInfo),
        }
    }

    #[inline]
    pub fn user_identifier(&self) -> &UserIdentifier {
        self.core().user_identifier()
    }

    #[inline]
    pub fn is_partition_split_enabled(&self) -> bool {
        self.core().is_partition_split_enabled()
    }

    #[inline]
    pub fn set_partition_split_enabled(&self, enabled: bool) {
        self.core().set_partition_split_enabled(enabled);
    }

    #[inline]
    pub fn file_meta(&self) -> FileMeta {
        self.core().file_meta()
    }

    #[inline]
    pub fn replace_file_meta(&self, meta: FileMeta) {
        self.core().replace_file_meta(meta);
    }

    #[inline]
    pub fn reduce_file_meta(&self) -> Result<ReduceFileMeta, FileMetaError> {
        self.core().reduce_file_meta()
    }

    #[inline]
    pub fn map_file_meta(&self) -> Result<MapFileMeta, FileMetaError> {
        self.core().map_file_meta()
    }

    #[inline]
    pub fn is_reduce_file_meta(&self) -> bool {
        self.core().is_reduce_file_meta()
    }

    #[inline]
    pub fn is_map_file_meta(&self) -> bool {
        self.core().is_map_file_meta()
    }

    #[inline]
    pub fn file_length(&self) -> i64 {
        self.core().bytes_flushed()
    }

    #[inline]
    pub fn bytes_flushed(&self) -> i64 {
        self.core().bytes_flushed()
    }

    #[inline]
    pub fn update_bytes_flushed(&self, bytes: i64) -> i64 {
        self.core().update_bytes_flushed(bytes)
    }

    #[inline]
    pub fn add_stream(&self, stream_id: i64) -> Result<bool, FileMetaError> {
        self.core().add_stream(stream_id)
    }

    #[inline]
    pub fn close_stream(&self, stream_id: i64) -> Result<(), FileMetaError> {
        self.core().close_stream(stream_id)
    }

    #[inline]
    pub fn is_streams_empty(&self) -> Result<bool, FileMetaError> {
        self.core().is_streams_empty()
    }

    #[inline]
    pub fn stream_count(&self) -> usize {
        self.core().stream_count()
    }

    /// Returns the path string for disk/DFS files, or `""` for in-memory files.
    #[inline]
    pub fn file_path(&self) -> &str {
        match self {
            Self::Disk(d) => d.file_path(),
            Self::Memory(m) => m.file_path(),
        }
    }

    /// Returns the [`StorageType`] for this file.
    #[inline]
    pub fn storage_type(&self) -> StorageType {
        match self {
            Self::Disk(d) => d.storage_type(),
            Self::Memory(_) => StorageType::Memory,
        }
    }

    /// Returns an independent deep copy of this `FileInfo`.
    pub fn deep_clone(&self) -> Self {
        match self {
            Self::Disk(d) => Self::Disk(d.deep_clone()),
            Self::Memory(m) => Self::Memory(m.deep_clone()),
        }
    }
}

impl From<DiskFileInfo> for FileInfo {
    #[inline]
    fn from(info: DiskFileInfo) -> Self {
        Self::Disk(info)
    }
}

impl From<MemoryFileInfo> for FileInfo {
    #[inline]
    fn from(info: MemoryFileInfo) -> Self {
        Self::Memory(info)
    }
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn test_user() -> UserIdentifier {
        UserIdentifier::new("tenant-a", "alice").expect("valid user")
    }

    #[test]
    fn path_helpers_match_celeborn_utils() {
        let p = "/mnt/disk1/celeborn-worker/shuffle_data/app-1/0/3-2-0";
        assert_eq!(get_sorted_file_path(p), format!("{p}.sorted"));
        assert_eq!(get_index_file_path(p), format!("{p}.index"));
        assert_eq!(get_write_success_file_path(p), format!("{p}.success"));
        assert_eq!(
            get_peer_path(p),
            "/mnt/disk1/celeborn-worker/shuffle_data/app-1/0/3-2-1"
        );
        assert_eq!(get_peer_path("/mnt/disk1/3-2-1"), "/mnt/disk1/3-2-0");
        assert_eq!(get_peer_path(""), "0");

        assert!(is_hdfs_path("hdfs://namenode:9000/celeborn/app-1/0/0-0-0"));
        assert!(is_hdfs_path("viewfs://cluster/celeborn/0-0-0"));
        assert!(!is_hdfs_path("s3://my-bucket/celeborn/0-0-0"));
        assert!(!is_hdfs_path("s3a://my-bucket/celeborn/0-0-0"));
        assert!(!is_hdfs_path("oss://my-bucket/celeborn/0-0-0"));
        assert!(!is_hdfs_path("/local/path/0-0-0"));

        assert!(is_s3_path("s3://my-bucket-1/celeborn/0-0-0"));
        assert!(is_s3_path("s3a://abc/path"));
        assert!(is_s3_path("s3://abc"));
        assert!(!is_s3_path("s3://ab/too-short"));
        assert!(!is_s3_path("s3://-bad/path"));
        assert!(!is_s3_path("s3://BAD/path"));
        assert!(!is_s3_path("hdfs://nn/path"));

        assert!(is_oss_path("oss://my-oss-bucket/dir/0-0-0"));
        assert!(is_oss_path("os://my-oss-bucket"));
        assert!(!is_oss_path("oss://x/too-short"));
        assert!(!is_oss_path("s3://my-oss-bucket/dir"));

        assert_eq!(
            infer_storage_type_from_path("hdfs://nn:8020/data/0-0-0"),
            StorageType::Hdfs
        );
        assert_eq!(
            infer_storage_type_from_path("s3a://celeborn-bucket/data/0-0-0"),
            StorageType::S3
        );
        assert_eq!(
            infer_storage_type_from_path("oss://celeborn-bucket/data/0-0-0"),
            StorageType::Oss
        );
        assert_eq!(
            infer_storage_type_from_path("/mnt/disk0/0-0-0"),
            StorageType::Hdd
        );
    }

    #[test]
    fn reduce_file_meta_chunk_offsets_sorted_and_ranges() {
        let meta = ReduceFileMeta::new(1024);
        assert_eq!(meta.chunk_offsets(), vec![0]);
        assert_eq!(meta.chunk_size(), 1024);
        assert_eq!(meta.next_boundary(), 1024);
        assert_eq!(meta.num_chunks(), 0);
        assert!(!meta.is_sorted());

        // Below boundary: does not add chunk offset unless forced.
        meta.update_chunk_offset(512, false);
        assert_eq!(meta.chunk_offsets(), vec![0]);
        assert_eq!(meta.num_chunks(), 0);

        // Reaching boundary adds chunk offset and advances next_boundary.
        meta.update_chunk_offset(1024, false);
        assert_eq!(meta.chunk_offsets(), vec![0, 1024]);
        assert_eq!(meta.next_boundary(), 2048);
        assert_eq!(meta.num_chunks(), 1);
        assert_eq!(meta.chunk_range(0), Some(SegmentRange::new(0, 1024)));
        assert_eq!(meta.chunk_range(1), None);

        // Duplicate offset is ignored.
        meta.add_chunk_offset(1024);
        assert_eq!(meta.chunk_offsets(), vec![0, 1024]);

        // Force-flush trailing partial chunk on close.
        meta.update_chunk_offset(1500, true);
        assert_eq!(meta.chunk_offsets(), vec![0, 1024, 1500]);
        assert_eq!(meta.last_chunk_offset(), Some(1500));
        assert_eq!(meta.num_chunks(), 2);
        assert_eq!(
            meta.chunk_ranges(),
            vec![SegmentRange::new(0, 1024), SegmentRange::new(1024, 1500)]
        );
        assert_eq!(meta.segment_ranges(), meta.chunk_ranges());

        // Explicit segment ranges override fallback.
        meta.set_segment_ranges(vec![SegmentRange::new(100, 900)]);
        assert_eq!(meta.segment_ranges(), vec![SegmentRange::new(100, 900)]);

        meta.set_sorted();
        assert!(meta.is_sorted());

        // Protobuf and JSON round trips.
        let pb = meta.to_pb();
        let restored = ReduceFileMeta::from_pb(&pb);
        assert_eq!(restored.chunk_offsets(), vec![0, 1024, 1500]);
        assert!(restored.is_sorted());

        let json = serde_json::to_string(&meta).expect("serialize");
        let from_json: ReduceFileMeta = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(from_json, meta);

        // with_offsets_and_chunk_size sets next_boundary = last + chunk_size.
        let seeded = ReduceFileMeta::with_offsets_and_chunk_size(vec![0, 500], 1024);
        assert_eq!(seeded.next_boundary(), 1524);
    }

    #[test]
    fn map_file_meta_segments_and_bounds() {
        let meta = MapFileMeta::default();
        assert!(!meta.has_partition_segment_ids());
        assert!(!meta.is_writer_closed());
        assert!(!meta.is_segment_granularity_visible());
        assert_eq!(meta.mount_point(), None);

        meta.set_buffer_size(32 * 1024);
        meta.set_num_sub_partitions(4);
        meta.set_mount_point("/mnt/ssd0");
        meta.set_segment_granularity_visible(true);

        meta.add_partition_segment_id(1, 7);
        assert!(meta.has_partition_segment_ids());
        assert_eq!(meta.partition_writing_segment_id(1), Some(7));
        assert_eq!(meta.partition_writing_segment_id(2), None);

        meta.add_segment_id_and_first_buffer_index(1, 0, 7)
            .expect("valid subpartition");
        meta.add_segment_id_and_first_buffer_index(1, 5, 8)
            .expect("valid subpartition");
        assert_eq!(meta.segment_id_by_first_buffer_index(1, 0), Some(7));
        assert_eq!(meta.segment_id_by_first_buffer_index(1, 5), Some(8));
        assert_eq!(meta.segment_id_by_first_buffer_index(1, 1), None);
        assert_eq!(meta.segment_id_by_first_buffer_index(99, 0), None);
        assert_eq!(meta.segment_id_by_first_buffer_index(-1, 0), None);

        // Out-of-range subpartition returns typed error rather than panicking.
        let err = meta
            .add_segment_id_and_first_buffer_index(4, 0, 1)
            .unwrap_err();
        assert_eq!(
            err,
            FileMetaError::InvalidSubPartitionId {
                sub_partition_id: 4,
                num_sub_partitions: 4,
            }
        );

        meta.set_is_writer_closed(true);
        assert!(meta.is_writer_closed());

        let json = serde_json::to_string(&meta).expect("serialize");
        let from_json: MapFileMeta = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(from_json, meta);
    }

    #[test]
    fn file_info_bytes_flushed_and_stream_sorting_coordination() {
        let disk = DiskFileInfo::for_reduce_file("/mnt/hdd0/app-1/0/1-0-0", test_user(), 100);
        let file_info = FileInfo::from(disk);
        assert!(file_info.is_disk());
        assert!(file_info.is_reduce_file_meta());
        assert!(!file_info.is_map_file_meta());

        assert_eq!(file_info.update_bytes_flushed(60), 60);
        assert_eq!(file_info.file_length(), 60);
        assert_eq!(
            file_info.reduce_file_meta().unwrap().chunk_offsets(),
            vec![0]
        );

        assert_eq!(file_info.update_bytes_flushed(50), 110);
        assert_eq!(file_info.file_length(), 110);
        assert_eq!(
            file_info.reduce_file_meta().unwrap().chunk_offsets(),
            vec![0, 110]
        );

        // Stream registration succeeds while unsorted.
        assert!(file_info.add_stream(10).unwrap());
        assert!(file_info.add_stream(20).unwrap());
        assert!(!file_info.is_streams_empty().unwrap());
        assert_eq!(file_info.stream_count(), 2);

        file_info.close_stream(10).unwrap();
        assert!(!file_info.is_streams_empty().unwrap());
        file_info.close_stream(20).unwrap();
        assert!(file_info.is_streams_empty().unwrap());

        // Once sorted, add_stream returns false.
        file_info.reduce_file_meta().unwrap().set_sorted();
        assert!(!file_info.add_stream(30).unwrap());

        // Replacing with MapFileMeta makes stream methods return NotReduceFileMeta.
        file_info.replace_file_meta(FileMeta::Map(MapFileMeta::new(1024, 2)));
        assert!(file_info.is_map_file_meta());
        assert_eq!(
            file_info.add_stream(40),
            Err(FileMetaError::NotReduceFileMeta)
        );
        assert_eq!(
            file_info.close_stream(40),
            Err(FileMetaError::NotReduceFileMeta)
        );
        assert_eq!(
            file_info.is_streams_empty(),
            Err(FileMetaError::NotReduceFileMeta)
        );
    }

    #[test]
    fn disk_file_info_paths_writer_ref_local_delete_and_recovery_serde() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let data_path = tmp.path().join("0-0-0");
        let data_str = data_path.to_string_lossy().to_string();
        std::fs::write(&data_path, b"data").unwrap();
        std::fs::write(get_index_file_path(&data_str), b"idx").unwrap();
        std::fs::write(get_sorted_file_path(&data_str), b"sorted").unwrap();

        let reduce = ReduceFileMeta::with_offsets_and_chunk_size(vec![0, 1024, 2048], 1024);
        let disk = DiskFileInfo::with_bytes_flushed(
            test_user(),
            true,
            FileMeta::Reduce(reduce),
            &data_str,
            Some(StorageType::Ssd),
            2048,
        );

        assert!(disk.is_local_disk());
        assert!(!disk.is_dfs());
        assert_eq!(disk.sorted_path(), format!("{data_str}.sorted"));
        assert_eq!(disk.index_path(), format!("{data_str}.index"));
        assert_eq!(
            disk.dfs_writer_success_path(),
            format!("{data_str}.success")
        );
        assert_eq!(
            disk.dfs_peer_writer_success_path(),
            format!("{}.success", get_peer_path(&data_str))
        );

        // Weak and strong writer references.
        #[derive(Debug, PartialEq)]
        struct DummyWriter(u64);
        assert!(!disk.has_writer());
        {
            let writer = Arc::new(DummyWriter(42));
            disk.set_writer_weak(Arc::downgrade(&writer));
            assert!(disk.has_writer());
            assert_eq!(disk.writer::<DummyWriter>().unwrap().0, 42);
            assert!(disk.writer::<String>().is_none());
        }
        // Weak reference automatically expires once owner drops.
        assert!(!disk.has_writer());
        assert!(disk.writer::<DummyWriter>().is_none());

        disk.set_writer(Arc::new(DummyWriter(99)));
        assert!(disk.has_writer());
        assert_eq!(disk.writer::<DummyWriter>().unwrap().0, 99);
        disk.clear_writer();
        assert!(!disk.has_writer());

        // PbFileInfo recovery round trip.
        let encoded = disk.encode_recovery_bytes();
        let decoded = DiskFileInfo::decode_recovery_bytes(&encoded).expect("decode");
        assert_eq!(decoded.file_path(), disk.file_path());
        assert_eq!(decoded.storage_type(), StorageType::Ssd);
        assert_eq!(decoded.bytes_flushed(), 2048);
        assert_eq!(decoded.user_identifier(), disk.user_identifier());
        assert_eq!(
            decoded.reduce_file_meta().unwrap().chunk_offsets(),
            vec![0, 1024, 2048]
        );

        // PbDiskFileInfo round trip.
        let pb_disk = disk.to_pb_disk_file_info();
        let decoded_disk = DiskFileInfo::from_pb_disk_file_info(&pb_disk).expect("decode disk pb");
        assert_eq!(decoded_disk.file_path(), disk.file_path());
        assert_eq!(decoded_disk.storage_type(), StorageType::Ssd);
        assert_eq!(decoded_disk.bytes_flushed(), 2048);

        // Local file deletion removes data, .index, and .sorted.
        disk.delete_local_files();
        assert!(!data_path.exists());
        assert!(!Path::new(&disk.index_path()).exists());
        assert!(!Path::new(&disk.sorted_path()).exists());
    }

    #[test]
    fn disk_file_info_map_and_dfs_recovery_map_round_trip() {
        let map_meta = MapFileMeta::default();
        map_meta.set_buffer_size(65536);
        map_meta.set_num_sub_partitions(3);
        map_meta.set_segment_granularity_visible(true);
        map_meta.add_partition_segment_id(0, 1);
        map_meta.add_partition_segment_id(2, 4);
        map_meta
            .add_segment_id_and_first_buffer_index(0, 0, 1)
            .unwrap();
        map_meta
            .add_segment_id_and_first_buffer_index(2, 3, 4)
            .unwrap();

        let map_disk = DiskFileInfo::with_bytes_flushed(
            test_user(),
            false,
            FileMeta::Map(map_meta),
            "/mnt/disk1/celeborn/app-1/0/0-0-0",
            Some(StorageType::Hdd),
            4096,
        );

        let s3_disk = DiskFileInfo::with_bytes_flushed(
            test_user(),
            true,
            FileMeta::Reduce(ReduceFileMeta::with_offsets(vec![0, 8192])),
            "s3a://celeborn-bucket/app-1/0/1-0-0",
            Some(StorageType::S3),
            8192,
        );
        assert!(s3_disk.is_s3());
        assert!(s3_disk.is_dfs());

        let mut file_map = HashMap::new();
        file_map.insert("0-0-0".to_string(), map_disk);
        file_map.insert("1-0-0".to_string(), s3_disk);

        let bytes = encode_file_info_map(&file_map);
        let mounts: HashSet<String> = ["/mnt/disk1".to_string(), "/mnt/disk10".to_string()]
            .into_iter()
            .collect();
        let restored = decode_file_info_map(&bytes, Some(&mounts)).expect("decode map");
        assert_eq!(restored.len(), 2);

        let r_map = restored.get("0-0-0").expect("map entry");
        let r_meta = r_map.map_file_meta().expect("map meta");
        assert!(r_meta.is_writer_closed());
        assert!(r_meta.is_segment_granularity_visible());
        assert_eq!(r_meta.buffer_size(), 65536);
        assert_eq!(r_meta.num_sub_partitions(), 3);
        assert_eq!(r_meta.mount_point().as_deref(), Some("/mnt/disk1"));
        assert_eq!(r_meta.partition_writing_segment_id(0), Some(1));
        assert_eq!(r_meta.partition_writing_segment_id(2), Some(4));
        assert_eq!(r_meta.segment_id_by_first_buffer_index(0, 0), Some(1));
        assert_eq!(r_meta.segment_id_by_first_buffer_index(2, 3), Some(4));

        let r_s3 = restored.get("1-0-0").expect("s3 entry");
        assert!(r_s3.is_s3());
        assert_eq!(r_s3.bytes_flushed(), 8192);
        assert_eq!(
            r_s3.reduce_file_meta().unwrap().chunk_offsets(),
            vec![0, 8192]
        );

        // Legacy PbFileInfo with storageType = 0 infers HDFS/S3/OSS/HDD from file_path.
        let mut legacy_pb = r_s3.to_pb();
        legacy_pb.storage_type = 0;
        let inferred = DiskFileInfo::from_pb(&legacy_pb).expect("infer s3");
        assert_eq!(inferred.storage_type(), StorageType::S3);
    }

    #[test]
    fn memory_file_info_composite_buffer_and_sorted_map_range_slicing() {
        let mut buf = CompositeBuffer::new();
        buf.push(Bytes::from_static(b"aaaa")); // map 0: [0..4)
        buf.push(Bytes::from_static(b"bbbbbb")); // map 1: [4..10)
        buf.push(Bytes::from_static(b"cc")); // map 2: [10..12)
        buf.push(Bytes::from_static(b"dddd")); // map 3: [12..16)
        assert_eq!(buf.len(), 16);
        assert_eq!(buf.num_components(), 4);

        // Cross-component read_exact_at and slice.
        let mut scratch = [0u8; 6];
        assert!(buf.read_exact_at(2, &mut scratch));
        assert_eq!(&scratch, b"aabbbb");
        assert!(!buf.read_exact_at(14, &mut scratch));
        assert_eq!(buf.slice_bytes(3, 8).as_deref(), Some(&b"abbbbbbcc"[..8]));

        let mut index_map = BTreeMap::new();
        index_map.insert(0, vec![ShuffleBlockInfo::new(0, 4)]);
        index_map.insert(1, vec![ShuffleBlockInfo::new(4, 6)]);
        index_map.insert(2, vec![ShuffleBlockInfo::new(10, 2)]);
        index_map.insert(3, vec![ShuffleBlockInfo::new(12, 4)]);

        // Encode/parse .index round trip.
        let encoded_idx = encode_shuffle_block_infos(&index_map);
        let parsed_idx = parse_shuffle_block_infos(&encoded_idx).expect("parse index");
        assert_eq!(parsed_idx, index_map);

        let mem = MemoryFileInfo::new(test_user(), true, FileMeta::Reduce(ReduceFileMeta::new(8)));
        mem.set_buffer(buf.clone());
        mem.set_sorted_buffer(buf);
        mem.set_sorted_indexes(index_map.clone());
        mem.reduce_file_meta().unwrap().set_sorted();
        assert_eq!(mem.file_path(), "");
        assert_eq!(mem.storage_type(), StorageType::Memory);
        assert_eq!(mem.buffer_len(), 16);

        // Query map range [1, 3) -> map 1 ("bbbbbb") + map 2 ("cc") = "bbbbbbcc".
        let blocks = mem.map_range_blocks(1, 3).unwrap();
        assert_eq!(blocks.len(), 2);
        assert_eq!(blocks[0].0, 1);
        assert_eq!(blocks[1].0, 2);

        let sliced = mem.slice_sorted_for_map_range(1, 3, 5).expect("sliced");
        assert_eq!(
            sliced.buffer().unwrap().to_bytes(),
            Bytes::from_static(b"bbbbbbcc")
        );
        assert_eq!(
            sliced.reduce_file_meta().unwrap().chunk_offsets(),
            vec![0, 6, 8]
        );

        // Disk-mode chunk offsets for range [1, 4) with chunk size 6.
        let disk_offsets = get_chunk_offsets_from_shuffle_block_infos(1, 4, 6, &index_map, false);
        assert_eq!(disk_offsets, vec![4, 10, 16]);

        // Unbounded end_map_index = i32::MAX works safely.
        let all_sliced = mem.slice_sorted_for_map_range(0, i32::MAX, 100).unwrap();
        assert_eq!(
            all_sliced.buffer().unwrap().to_bytes(),
            Bytes::from_static(b"aaaabbbbbbccdddd")
        );

        // Releasing memory buffers returns primary buffer byte length and clears state.
        assert_eq!(mem.release_memory_buffers(), 16);
        assert_eq!(mem.buffer_len(), 0);
        assert!(mem.sorted_buffer().is_none());
        assert!(mem.sorted_indexes().is_none());
        assert_eq!(mem.release_memory_buffers(), 0);
    }

    #[test]
    fn parse_shuffle_block_infos_rejects_malformed_input() {
        // Truncated header
        assert!(parse_shuffle_block_infos(&[0, 1, 2]).is_err());
        // Negative count
        let mut neg = Vec::new();
        neg.extend_from_slice(&0i32.to_be_bytes());
        neg.extend_from_slice(&(-1i32).to_be_bytes());
        assert!(parse_shuffle_block_infos(&neg).is_err());
        // Truncated body
        let mut trunc = Vec::new();
        trunc.extend_from_slice(&0i32.to_be_bytes());
        trunc.extend_from_slice(&2i32.to_be_bytes());
        trunc.extend_from_slice(&0i64.to_be_bytes());
        assert!(parse_shuffle_block_infos(&trunc).is_err());
    }
}
