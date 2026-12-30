//! Bounded `ManagedBuffer` implementations for zero-copy transport payloads,
//! bounded async file range streaming (with safe `sendfile(2)` on plaintext macOS/Linux TCP and
//! cached-FD `pread(2)` for TLS/generic streams), `LimitedInputStream`,
//! and `ChunkBuffers` (`FileChunkBuffers`, `MemoryChunkBuffers`).
//!
//! Mirrors:
//! - `org.apache.celeborn.common.network.buffer.ManagedBuffer`
//! - `org.apache.celeborn.common.network.buffer.NettyManagedBuffer`
//! - `org.apache.celeborn.common.network.buffer.NioManagedBuffer`
//! - `org.apache.celeborn.common.network.buffer.FileSegmentManagedBuffer`
//! - `org.apache.celeborn.common.network.buffer.ChunkBuffers`
//! - `org.apache.celeborn.common.network.buffer.FileChunkBuffers`
//! - `org.apache.celeborn.common.network.buffer.MemoryChunkBuffers`
//! - `org.apache.celeborn.common.network.util.LimitedInputStream`

use std::fmt;
use std::fs::File as StdFile;
use std::future::Future;
use std::io::{self, Cursor, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use crate::common::error::CelebornError;
use crate::common::transport_conf::{TransportConf, DEFAULT_MAX_FRAME_SIZE};
use crate::proto::file_meta::{
    CompositeBuffer, DiskFileInfo, FileInfo, FileMetaError, MemoryFileInfo, ReduceFileMeta,
};
use bytes::Bytes;
use futures::Stream;
use std::sync::OnceLock;
use thiserror::Error;
use tokio::fs::File as AsyncFile;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncSeekExt, AsyncWrite, AsyncWriteExt, ReadBuf, Take};

/// Default streaming chunk size (64 KiB) used for bounded file-segment transfers,
/// matching `celeborn.ssl.*.maxEncryptedBlockSize` default.
pub const DEFAULT_FILE_STREAM_CHUNK_SIZE: usize = 64 * 1024;

/// Lower bound for file streaming chunk size (4 KiB) to avoid pathological syscall rates.
pub const MIN_FILE_STREAM_CHUNK_SIZE: usize = 4 * 1024;

/// Upper bound for file streaming chunk size (1 MiB) to keep per-stream memory bounded.
pub const MAX_FILE_STREAM_CHUNK_SIZE: usize = 1024 * 1024;

/// Stack buffer size used when skipping bytes from non-seekable `LimitedInputStream` readers.
const SKIP_BUFFER_SIZE: usize = 8 * 1024;

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

/// Errors produced when slicing, validating, or reading managed/chunk buffers.
#[derive(Debug, Error)]
pub enum BufferError {
    /// Underlying filesystem or stream I/O error.
    #[error(transparent)]
    Io(#[from] io::Error),

    /// Partition file metadata error (e.g., expected `ReduceFileMeta`).
    #[error(transparent)]
    FileMeta(#[from] FileMetaError),

    /// Requested chunk index is negative or `>= num_chunks`.
    #[error("chunk index {chunk_index} out of bounds (num_chunks={num_chunks})")]
    ChunkIndexOutOfBounds { chunk_index: i32, num_chunks: usize },

    /// Recorded chunk offsets are negative or non-monotonic.
    #[error("invalid chunk offsets at index {chunk_index}: start={start}, end={end}")]
    InvalidChunkOffsets {
        chunk_index: i32,
        start: i64,
        end: i64,
    },

    /// Slice `offset` or `len` is negative or `offset >= chunk_length`.
    #[error(
        "invalid chunk slice for chunk {chunk_index}: offset={offset}, len={len}, chunk_length={chunk_length}"
    )]
    InvalidSlice {
        chunk_index: i32,
        offset: i32,
        len: i32,
        chunk_length: u64,
    },

    /// Requested byte range exceeds the backing in-memory buffer.
    #[error(
        "memory buffer slice out of bounds: offset={offset}, length={length}, buffer_len={buffer_len}"
    )]
    MemorySliceOutOfBounds {
        offset: u64,
        length: u64,
        buffer_len: usize,
    },

    /// Materializing a buffer into contiguous memory would exceed the configured limit.
    #[error("buffer size {length} exceeds maximum in-memory read limit {max_bytes}")]
    SizeLimitExceeded { length: u64, max_bytes: usize },

    /// Arithmetic or width conversion overflow.
    #[error("integer overflow while computing {0}")]
    IntegerOverflow(&'static str),
}

impl From<BufferError> for io::Error {
    fn from(err: BufferError) -> Self {
        match err {
            BufferError::Io(io_err) => io_err,
            BufferError::SizeLimitExceeded { .. } => {
                io::Error::new(io::ErrorKind::InvalidData, err)
            }
            other => io::Error::new(io::ErrorKind::InvalidInput, other),
        }
    }
}

impl From<BufferError> for CelebornError {
    fn from(err: BufferError) -> Self {
        match err {
            BufferError::Io(io_err) => CelebornError::Io(io_err),
            other => CelebornError::celeborn_io(other.to_string()),
        }
    }
}

// ---------------------------------------------------------------------------
// LimitedInputStream (synchronous) and AsyncLimitedReader (Tokio async)
// ---------------------------------------------------------------------------

/// Wraps a synchronous [`Read`] stream and caps the total number of bytes that may be read.
///
/// Mirrors `org.apache.celeborn.common.network.util.LimitedInputStream`.
///
/// Ownership follows Rust RAII semantics: when dropped, the inner reader is dropped unless
/// reclaimed via [`LimitedInputStream::into_inner`] or borrowed as `&mut R`.
#[derive(Debug)]
pub struct LimitedInputStream<R> {
    inner: R,
    remaining: u64,
    mark: Option<(u64, u64)>,
    close_wrapped_stream: bool,
}

impl<R> LimitedInputStream<R> {
    /// Creates a `LimitedInputStream` capped at `limit` bytes with `close_wrapped_stream = true`.
    pub fn new(inner: R, limit: u64) -> Self {
        Self::with_close_wrapped(inner, limit, true)
    }

    /// Creates a `LimitedInputStream` capped at `limit` bytes and records whether the wrapped
    /// stream should be considered owned/closed with this wrapper.
    pub fn with_close_wrapped(inner: R, limit: u64, close_wrapped_stream: bool) -> Self {
        Self {
            inner,
            remaining: limit,
            mark: None,
            close_wrapped_stream,
        }
    }

    /// Returns the number of bytes remaining before this wrapper reports EOF.
    #[inline]
    pub fn remaining(&self) -> u64 {
        self.remaining
    }

    /// Updates the remaining byte limit.
    #[inline]
    pub fn set_limit(&mut self, limit: u64) {
        self.remaining = limit;
    }

    /// Returns whether `close_wrapped_stream` was requested at construction time.
    #[inline]
    pub fn close_wrapped_stream(&self) -> bool {
        self.close_wrapped_stream
    }

    /// Borrows the underlying reader.
    #[inline]
    pub fn get_ref(&self) -> &R {
        &self.inner
    }

    /// Mutably borrows the underlying reader.
    #[inline]
    pub fn get_mut(&mut self) -> &mut R {
        &mut self.inner
    }

    /// Unwraps and returns the underlying reader without dropping it.
    #[inline]
    pub fn into_inner(self) -> R {
        self.inner
    }
}

impl<R: Read> LimitedInputStream<R> {
    /// Skips up to `min(n, remaining)` bytes from the underlying stream, returning the exact
    /// number of bytes skipped.
    ///
    /// Mirrors `LimitedInputStream.skip(long n)`.
    pub fn skip(&mut self, n: u64) -> io::Result<u64> {
        let mut to_skip = n.min(self.remaining);
        let mut total_skipped = 0u64;
        let mut buf = [0u8; SKIP_BUFFER_SIZE];

        while to_skip > 0 {
            let step = usize::try_from(to_skip)
                .unwrap_or(SKIP_BUFFER_SIZE)
                .min(SKIP_BUFFER_SIZE);
            match self.inner.read(&mut buf[..step]) {
                Ok(0) => break,
                Ok(read) => {
                    let read_u64 = read as u64;
                    self.remaining = self.remaining.saturating_sub(read_u64);
                    to_skip = to_skip.saturating_sub(read_u64);
                    total_skipped += read_u64;
                }
                Err(ref err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(err),
            }
        }

        Ok(total_skipped)
    }
}

impl<R: Seek> LimitedInputStream<R> {
    /// Marks the current stream position and remaining byte limit for a later [`Self::reset`].
    ///
    /// Mirrors `LimitedInputStream.mark(int)`.
    pub fn mark(&mut self) -> io::Result<()> {
        let pos = self.inner.stream_position()?;
        self.mark = Some((pos, self.remaining));
        Ok(())
    }

    /// Restores the stream position and remaining byte limit saved by [`Self::mark`].
    ///
    /// Mirrors `LimitedInputStream.reset()`.
    pub fn reset(&mut self) -> io::Result<()> {
        let Some((pos, saved_remaining)) = self.mark else {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "Mark not set"));
        };
        self.inner.seek(SeekFrom::Start(pos))?;
        self.remaining = saved_remaining;
        Ok(())
    }
}

impl<R: Read> Read for LimitedInputStream<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.remaining == 0 || buf.is_empty() {
            return Ok(0);
        }
        let max = usize::try_from(self.remaining)
            .unwrap_or(usize::MAX)
            .min(buf.len());
        let read = self.inner.read(&mut buf[..max])?;
        self.remaining = self.remaining.saturating_sub(read as u64);
        Ok(read)
    }
}

/// Async counterpart to [`LimitedInputStream`], capping reads from a Tokio [`AsyncRead`] stream.
#[derive(Debug)]
pub struct AsyncLimitedReader<R> {
    inner: Take<R>,
}

impl<R: AsyncRead> AsyncLimitedReader<R> {
    /// Wraps `inner` so at most `limit` bytes can be read asynchronously.
    pub fn new(inner: R, limit: u64) -> Self {
        Self {
            inner: inner.take(limit),
        }
    }

    /// Returns the number of bytes remaining before EOF.
    #[inline]
    pub fn remaining(&self) -> u64 {
        self.inner.limit()
    }

    /// Updates the remaining byte limit.
    #[inline]
    pub fn set_limit(&mut self, limit: u64) {
        self.inner.set_limit(limit);
    }

    /// Borrows the underlying async reader.
    #[inline]
    pub fn get_ref(&self) -> &R {
        self.inner.get_ref()
    }

    /// Mutably borrows the underlying async reader.
    #[inline]
    pub fn get_mut(&mut self) -> &mut R {
        self.inner.get_mut()
    }

    /// Unwraps and returns the underlying async reader.
    #[inline]
    pub fn into_inner(self) -> R {
        self.inner.into_inner()
    }
}

impl<R: AsyncRead + Unpin> AsyncLimitedReader<R> {
    /// Asynchronously skips up to `min(n, remaining)` bytes, returning the exact count skipped.
    pub async fn skip(&mut self, n: u64) -> io::Result<u64> {
        let mut to_skip = n.min(self.remaining());
        let mut total_skipped = 0u64;
        let mut buf = [0u8; SKIP_BUFFER_SIZE];

        while to_skip > 0 {
            let step = usize::try_from(to_skip)
                .unwrap_or(SKIP_BUFFER_SIZE)
                .min(SKIP_BUFFER_SIZE);
            let read = self.inner.read(&mut buf[..step]).await?;
            if read == 0 {
                break;
            }
            let read_u64 = read as u64;
            to_skip = to_skip.saturating_sub(read_u64);
            total_skipped += read_u64;
        }

        Ok(total_skipped)
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for AsyncLimitedReader<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.as_mut().get_mut().inner).poll_read(cx, buf)
    }
}

// ---------------------------------------------------------------------------
// CompositeReader (zero-copy sync & async reader over CompositeBuffer)
// ---------------------------------------------------------------------------

/// Zero-copy [`Read`] and [`AsyncRead`] cursor over a [`CompositeBuffer`].
#[derive(Debug, Clone)]
pub struct CompositeReader {
    buffer: CompositeBuffer,
    component_idx: usize,
    component_offset: usize,
    bytes_read: usize,
}

impl CompositeReader {
    /// Creates a new `CompositeReader` positioned at byte 0 of `buffer`.
    pub fn new(buffer: CompositeBuffer) -> Self {
        Self {
            buffer,
            component_idx: 0,
            component_offset: 0,
            bytes_read: 0,
        }
    }

    /// Returns the number of unread bytes remaining in this reader.
    #[inline]
    pub fn remaining(&self) -> usize {
        self.buffer.len().saturating_sub(self.bytes_read)
    }

    fn read_into_slice(&mut self, dst: &mut [u8]) -> usize {
        if dst.is_empty() {
            return 0;
        }
        let components = self.buffer.components();
        let mut written = 0usize;

        while written < dst.len() && self.component_idx < components.len() {
            let comp = &components[self.component_idx];
            let avail = comp.len().saturating_sub(self.component_offset);
            if avail == 0 {
                self.component_idx += 1;
                self.component_offset = 0;
                continue;
            }
            let to_copy = avail.min(dst.len() - written);
            dst[written..written + to_copy]
                .copy_from_slice(&comp[self.component_offset..self.component_offset + to_copy]);
            written += to_copy;
            self.component_offset += to_copy;
            self.bytes_read += to_copy;
            if self.component_offset >= comp.len() {
                self.component_idx += 1;
                self.component_offset = 0;
            }
        }

        written
    }
}

impl Read for CompositeReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        Ok(self.read_into_slice(buf))
    }
}

impl AsyncRead for CompositeReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.as_mut().get_mut();
        let remaining_dst = buf.remaining();
        if remaining_dst == 0 {
            return Poll::Ready(Ok(()));
        }

        let components = this.buffer.components();
        let mut written = 0usize;

        while written < remaining_dst && this.component_idx < components.len() {
            let comp = &components[this.component_idx];
            let avail = comp.len().saturating_sub(this.component_offset);
            if avail == 0 {
                this.component_idx += 1;
                this.component_offset = 0;
                continue;
            }
            let to_copy = avail.min(remaining_dst - written);
            buf.put_slice(&comp[this.component_offset..this.component_offset + to_copy]);
            written += to_copy;
            this.component_offset += to_copy;
            this.bytes_read += to_copy;
            if this.component_offset >= comp.len() {
                this.component_idx += 1;
                this.component_offset = 0;
            }
        }

        Poll::Ready(Ok(()))
    }
}

// ---------------------------------------------------------------------------
// NettyManagedBuffer & NioManagedBuffer (Bytes-backed zero-copy views)
// ---------------------------------------------------------------------------

/// A `ManagedBuffer` backed by an atomically reference-counted [`Bytes`] slice.
///
/// Mirrors `org.apache.celeborn.common.network.buffer.NettyManagedBuffer`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NettyManagedBuffer {
    buf: Bytes,
}

impl NettyManagedBuffer {
    /// Returns an empty zero-length `NettyManagedBuffer` (mirrors `NettyManagedBuffer.EmptyBuffer`).
    #[inline]
    pub const fn empty() -> Self {
        Self { buf: Bytes::new() }
    }

    /// Creates a `NettyManagedBuffer` wrapping `buf` without copying.
    #[inline]
    pub const fn new(buf: Bytes) -> Self {
        Self { buf }
    }

    /// Creates a `NettyManagedBuffer` taking ownership of `vec` without copying.
    #[inline]
    pub fn from_vec(vec: Vec<u8>) -> Self {
        Self {
            buf: Bytes::from(vec),
        }
    }

    /// Creates a `NettyManagedBuffer` copying `slice`.
    #[inline]
    pub fn from_slice(slice: &[u8]) -> Self {
        Self {
            buf: Bytes::copy_from_slice(slice),
        }
    }

    /// Creates a `NettyManagedBuffer` from a `'static` byte slice without copying.
    #[inline]
    pub const fn from_static(slice: &'static [u8]) -> Self {
        Self {
            buf: Bytes::from_static(slice),
        }
    }

    /// Returns a zero-copy duplicate [`Bytes`] handle (mirrors `getBuf()`).
    #[inline]
    pub fn buf(&self) -> Bytes {
        self.buf.clone()
    }

    /// Consumes this wrapper and returns the underlying [`Bytes`].
    #[inline]
    pub fn into_bytes(self) -> Bytes {
        self.buf
    }

    /// Borrows the underlying byte slice without copying.
    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        self.buf.as_ref()
    }

    /// Returns the payload size in bytes (`ManagedBuffer.size()`).
    #[inline]
    pub fn size(&self) -> u64 {
        self.buf.len() as u64
    }

    /// Returns the payload length in bytes as `usize`.
    #[inline]
    pub fn len(&self) -> usize {
        self.buf.len()
    }

    /// Returns `true` if this buffer has zero bytes.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    /// Returns a checked zero-copy slice `[offset, offset + len)`.
    pub fn try_slice(&self, offset: usize, len: usize) -> Result<Self, BufferError> {
        let end = offset
            .checked_add(len)
            .ok_or(BufferError::IntegerOverflow("netty buffer slice end"))?;
        if end > self.buf.len() {
            return Err(BufferError::MemorySliceOutOfBounds {
                offset: offset as u64,
                length: len as u64,
                buffer_len: self.buf.len(),
            });
        }
        Ok(Self {
            buf: self.buf.slice(offset..end),
        })
    }

    /// Exposes an independent cursor view over the bytes (mirrors `nioByteBuffer()`).
    #[inline]
    pub fn nio_byte_buffer(&self) -> Cursor<Bytes> {
        Cursor::new(self.buf.clone())
    }

    /// Exposes a synchronous bounded input stream over this buffer.
    #[inline]
    pub fn create_input_stream(&self) -> LimitedInputStream<Cursor<Bytes>> {
        LimitedInputStream::new(Cursor::new(self.buf.clone()), self.size())
    }

    /// Exposes an async bounded reader over this buffer.
    #[inline]
    pub fn open_async_reader(&self) -> AsyncLimitedReader<Cursor<Bytes>> {
        AsyncLimitedReader::new(Cursor::new(self.buf.clone()), self.size())
    }

    /// Increments the atomic reference count and returns a zero-copy clone.
    #[inline]
    pub fn retain(&self) -> Self {
        self.clone()
    }

    /// Releases this reference handle (dropping the underlying `Bytes` handle).
    #[inline]
    pub fn release(self) {
        drop(self);
    }

    /// Writes the entire buffer to an async writer, returning bytes written.
    pub async fn write_to<W: AsyncWrite + Unpin>(&self, writer: &mut W) -> io::Result<u64> {
        if !self.buf.is_empty() {
            writer.write_all(&self.buf).await?;
        }
        Ok(self.size())
    }
}

impl AsRef<[u8]> for NettyManagedBuffer {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self.buf.as_ref()
    }
}

impl From<Bytes> for NettyManagedBuffer {
    #[inline]
    fn from(buf: Bytes) -> Self {
        Self::new(buf)
    }
}

impl From<Vec<u8>> for NettyManagedBuffer {
    #[inline]
    fn from(vec: Vec<u8>) -> Self {
        Self::from_vec(vec)
    }
}

impl From<&'static [u8]> for NettyManagedBuffer {
    #[inline]
    fn from(slice: &'static [u8]) -> Self {
        Self::from_static(slice)
    }
}

impl fmt::Display for NettyManagedBuffer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "NettyManagedBuffer[len={}]", self.buf.len())
    }
}

/// A `ManagedBuffer` providing a read-only zero-copy [`Bytes`] view mirroring Java's
/// `NioManagedBuffer(ByteBuffer)`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NioManagedBuffer {
    buf: Bytes,
}

impl NioManagedBuffer {
    /// Returns an empty zero-length `NioManagedBuffer`.
    #[inline]
    pub const fn empty() -> Self {
        Self { buf: Bytes::new() }
    }

    /// Creates a `NioManagedBuffer` wrapping `buf` without copying.
    #[inline]
    pub const fn new(buf: Bytes) -> Self {
        Self { buf }
    }

    /// Creates a `NioManagedBuffer` taking ownership of `vec` without copying.
    #[inline]
    pub fn from_vec(vec: Vec<u8>) -> Self {
        Self {
            buf: Bytes::from(vec),
        }
    }

    /// Creates a `NioManagedBuffer` copying `slice`.
    #[inline]
    pub fn from_slice(slice: &[u8]) -> Self {
        Self {
            buf: Bytes::copy_from_slice(slice),
        }
    }

    /// Creates a `NioManagedBuffer` from a `'static` slice without copying.
    #[inline]
    pub const fn from_static(slice: &'static [u8]) -> Self {
        Self {
            buf: Bytes::from_static(slice),
        }
    }

    /// Returns a zero-copy [`Bytes`] handle.
    #[inline]
    pub fn as_bytes(&self) -> Bytes {
        self.buf.clone()
    }

    /// Consumes this wrapper and returns the underlying [`Bytes`].
    #[inline]
    pub fn into_bytes(self) -> Bytes {
        self.buf
    }

    /// Borrows the underlying byte slice without copying.
    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        self.buf.as_ref()
    }

    /// Returns the payload size in bytes.
    #[inline]
    pub fn size(&self) -> u64 {
        self.buf.len() as u64
    }

    /// Returns the payload length in bytes as `usize`.
    #[inline]
    pub fn len(&self) -> usize {
        self.buf.len()
    }

    /// Returns `true` if this buffer has zero bytes.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    /// Returns a checked zero-copy slice `[offset, offset + len)`.
    pub fn try_slice(&self, offset: usize, len: usize) -> Result<Self, BufferError> {
        let end = offset
            .checked_add(len)
            .ok_or(BufferError::IntegerOverflow("nio buffer slice end"))?;
        if end > self.buf.len() {
            return Err(BufferError::MemorySliceOutOfBounds {
                offset: offset as u64,
                length: len as u64,
                buffer_len: self.buf.len(),
            });
        }
        Ok(Self {
            buf: self.buf.slice(offset..end),
        })
    }

    /// Exposes an independent cursor view over the bytes (mirrors `nioByteBuffer()`).
    #[inline]
    pub fn nio_byte_buffer(&self) -> Cursor<Bytes> {
        Cursor::new(self.buf.clone())
    }

    /// Exposes a synchronous bounded input stream over this buffer.
    #[inline]
    pub fn create_input_stream(&self) -> LimitedInputStream<Cursor<Bytes>> {
        LimitedInputStream::new(Cursor::new(self.buf.clone()), self.size())
    }

    /// Exposes an async bounded reader over this buffer.
    #[inline]
    pub fn open_async_reader(&self) -> AsyncLimitedReader<Cursor<Bytes>> {
        AsyncLimitedReader::new(Cursor::new(self.buf.clone()), self.size())
    }

    /// Increments the atomic reference count and returns a zero-copy clone.
    #[inline]
    pub fn retain(&self) -> Self {
        self.clone()
    }

    /// Releases this reference handle.
    #[inline]
    pub fn release(self) {
        drop(self);
    }

    /// Writes the entire buffer to an async writer, returning bytes written.
    pub async fn write_to<W: AsyncWrite + Unpin>(&self, writer: &mut W) -> io::Result<u64> {
        if !self.buf.is_empty() {
            writer.write_all(&self.buf).await?;
        }
        Ok(self.size())
    }
}

impl AsRef<[u8]> for NioManagedBuffer {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self.buf.as_ref()
    }
}

impl From<Bytes> for NioManagedBuffer {
    #[inline]
    fn from(buf: Bytes) -> Self {
        Self::new(buf)
    }
}

impl From<Vec<u8>> for NioManagedBuffer {
    #[inline]
    fn from(vec: Vec<u8>) -> Self {
        Self::from_vec(vec)
    }
}

impl From<&'static [u8]> for NioManagedBuffer {
    #[inline]
    fn from(slice: &'static [u8]) -> Self {
        Self::from_static(slice)
    }
}

impl fmt::Display for NioManagedBuffer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "NioManagedBuffer[len={}]", self.buf.len())
    }
}

// ---------------------------------------------------------------------------
// FileSegmentManagedBuffer (bounded async file range streaming; no mmap/sendfile)
// ---------------------------------------------------------------------------

/// Resolved transport settings controlling [`FileSegmentManagedBuffer`] reads and streaming.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileSegmentConfig {
    /// Bounded buffer size per streaming chunk (clamped to `[4 KiB, 1 MiB]`).
    pub stream_chunk_size: usize,
    /// Mirrors `celeborn.<module>.io.lazyFD`.
    pub lazy_file_descriptor: bool,
    /// Upper bound for full in-memory materialization (`read_bytes` / `read_bytes_async`).
    pub max_in_memory_bytes: usize,
}

impl Default for FileSegmentConfig {
    fn default() -> Self {
        Self {
            stream_chunk_size: DEFAULT_FILE_STREAM_CHUNK_SIZE,
            lazy_file_descriptor: true,
            max_in_memory_bytes: DEFAULT_MAX_FRAME_SIZE,
        }
    }
}

impl FileSegmentConfig {
    /// Derives a `FileSegmentConfig` from a module-scoped [`TransportConf`].
    pub fn from_transport_conf(conf: &TransportConf) -> Self {
        let raw_chunk_size = conf
            .max_ssl_encrypted_block_size()
            .ok()
            .and_then(|v| usize::try_from(v).ok())
            .unwrap_or(DEFAULT_FILE_STREAM_CHUNK_SIZE);
        let stream_chunk_size =
            raw_chunk_size.clamp(MIN_FILE_STREAM_CHUNK_SIZE, MAX_FILE_STREAM_CHUNK_SIZE);

        let lazy_file_descriptor = conf.lazy_file_descriptor().unwrap_or(true);
        let max_in_memory_bytes = conf.max_frame_size().unwrap_or(DEFAULT_MAX_FRAME_SIZE);

        Self {
            stream_chunk_size,
            lazy_file_descriptor,
            max_in_memory_bytes,
        }
    }

    /// Creates a `FileSegmentConfig` with a custom `stream_chunk_size` (clamped to safe bounds).
    pub fn with_chunk_size(chunk_size: usize) -> Self {
        Self {
            stream_chunk_size: chunk_size
                .clamp(MIN_FILE_STREAM_CHUNK_SIZE, MAX_FILE_STREAM_CHUNK_SIZE),
            ..Self::default()
        }
    }
}

#[derive(Debug)]
struct SharedFileHandle {
    path: PathBuf,
    file: OnceLock<Arc<StdFile>>,
}

impl SharedFileHandle {
    fn new(path: PathBuf) -> Arc<Self> {
        Arc::new(Self {
            path,
            file: OnceLock::new(),
        })
    }

    #[inline]
    fn get(&self) -> Option<Arc<StdFile>> {
        self.file.get().map(Arc::clone)
    }

    fn get_or_open(&self) -> io::Result<Arc<StdFile>> {
        if let Some(file) = self.file.get() {
            return Ok(Arc::clone(file));
        }
        let opened = Arc::new(StdFile::open(&self.path)?);
        Ok(Arc::clone(self.file.get_or_init(|| opened)))
    }
}

#[cfg(unix)]
fn read_exact_at_file(file: &StdFile, mut offset: u64, mut dst: &mut [u8]) -> io::Result<usize> {
    use std::os::unix::fs::FileExt;
    let mut filled = 0usize;
    while !dst.is_empty() {
        match file.read_at(dst, offset) {
            Ok(0) => break,
            Ok(n) => {
                filled += n;
                offset += n as u64;
                dst = &mut dst[n..];
            }
            Err(ref err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
    Ok(filled)
}

#[cfg(not(unix))]
fn read_exact_at_file(file: &StdFile, offset: u64, mut dst: &mut [u8]) -> io::Result<usize> {
    let mut handle = file.try_clone()?;
    handle.seek(SeekFrom::Start(offset))?;
    let mut filled = 0usize;
    while !dst.is_empty() {
        match handle.read(dst) {
            Ok(0) => break,
            Ok(n) => {
                filled += n;
                dst = &mut dst[n..];
            }
            Err(ref err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
    Ok(filled)
}

/// A `ManagedBuffer` backed by a byte range `[offset, offset + length)` of a local file.
///
/// Mirrors `org.apache.celeborn.common.network.buffer.FileSegmentManagedBuffer` under
/// `unsafe_code = "forbid"`: plaintext TCP on macOS/Linux transfers via safe `sendfile(2)` while
/// TLS and generic streams stream bounded chunks asynchronously using a cached FD and `pread(2)`.
#[derive(Debug, Clone)]
pub struct FileSegmentManagedBuffer {
    shared_file: Arc<SharedFileHandle>,
    offset: u64,
    length: u64,
    config: FileSegmentConfig,
}

impl PartialEq for FileSegmentManagedBuffer {
    fn eq(&self, other: &Self) -> bool {
        self.shared_file.path == other.shared_file.path
            && self.offset == other.offset
            && self.length == other.length
            && self.config == other.config
    }
}

impl Eq for FileSegmentManagedBuffer {}

impl FileSegmentManagedBuffer {
    /// Creates a `FileSegmentManagedBuffer` configured from `conf`.
    pub fn new(conf: &TransportConf, file: impl Into<PathBuf>, offset: u64, length: u64) -> Self {
        Self::with_config(
            file,
            offset,
            length,
            FileSegmentConfig::from_transport_conf(conf),
        )
    }

    /// Creates a `FileSegmentManagedBuffer` with explicit [`FileSegmentConfig`].
    pub fn with_config(
        file: impl Into<PathBuf>,
        offset: u64,
        length: u64,
        config: FileSegmentConfig,
    ) -> Self {
        Self {
            shared_file: SharedFileHandle::new(file.into()),
            offset,
            length,
            config,
        }
    }

    fn with_shared_file(
        shared_file: Arc<SharedFileHandle>,
        offset: u64,
        length: u64,
        config: FileSegmentConfig,
    ) -> Self {
        Self {
            shared_file,
            offset,
            length,
            config,
        }
    }

    /// Creates a `FileSegmentManagedBuffer` with a custom bounded streaming chunk size.
    pub fn with_chunk_size(
        file: impl Into<PathBuf>,
        offset: u64,
        length: u64,
        chunk_size: usize,
    ) -> Self {
        Self::with_config(
            file,
            offset,
            length,
            FileSegmentConfig::with_chunk_size(chunk_size),
        )
    }

    /// Clones this segment handle with an overridden streaming chunk size while preserving the
    /// shared cached file descriptor.
    pub(crate) fn with_effective_chunk_size(&self, chunk_size: usize) -> Self {
        let mut config = self.config;
        config.stream_chunk_size =
            chunk_size.clamp(MIN_FILE_STREAM_CHUNK_SIZE, MAX_FILE_STREAM_CHUNK_SIZE);
        Self {
            shared_file: Arc::clone(&self.shared_file),
            offset: self.offset,
            length: self.length,
            config,
        }
    }

    /// Returns the path to the backing file (`getFile()`).
    #[inline]
    pub fn file(&self) -> &Path {
        &self.shared_file.path
    }

    /// Returns the starting byte offset within the file (`getOffset()`).
    #[inline]
    pub fn offset(&self) -> u64 {
        self.offset
    }

    /// Returns the segment length in bytes (`getLength()`).
    #[inline]
    pub fn length(&self) -> u64 {
        self.length
    }

    /// Returns the segment size in bytes (`size()`).
    #[inline]
    pub fn size(&self) -> u64 {
        self.length
    }

    /// Returns `true` if `length == 0`.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.length == 0
    }

    /// Returns the bounded chunk size used when streaming this file segment.
    #[inline]
    pub fn stream_chunk_size(&self) -> usize {
        self.config.stream_chunk_size
    }

    /// Returns whether lazy file-descriptor initialization was configured.
    #[inline]
    pub fn lazy_file_descriptor(&self) -> bool {
        self.config.lazy_file_descriptor
    }

    /// Returns the upper byte limit for in-memory materialization (`read_bytes*`).
    #[inline]
    pub fn max_in_memory_bytes(&self) -> usize {
        self.config.max_in_memory_bytes
    }

    fn open_cached_file(&self) -> io::Result<Arc<StdFile>> {
        self.shared_file
            .get_or_open()
            .map_err(|err| self.contextual_io_error(err, None))
    }

    async fn open_cached_file_async(&self) -> io::Result<Arc<StdFile>> {
        if let Some(file) = self.shared_file.get() {
            return Ok(file);
        }
        let shared = Arc::clone(&self.shared_file);
        let res = tokio::task::spawn_blocking(move || shared.get_or_open())
            .await
            .map_err(|err| io::Error::other(format!("file open task failed: {err}")))?;
        res.map_err(|err| self.contextual_io_error(err, None))
    }

    /// Validates that the backing file exists and contains `[offset, offset + length)`.
    ///
    /// Uses the cached file descriptor if already open, otherwise queries `metadata()` without
    /// opening a file descriptor (preserving `lazy_file_descriptor = true`).
    ///
    /// Returns the actual file size on success.
    pub fn validate(&self) -> io::Result<u64> {
        let end = self.checked_end()?;
        let actual_len = if let Some(file) = self.shared_file.get() {
            file.metadata()
                .map_err(|err| self.contextual_io_error(err, None))?
                .len()
        } else {
            std::fs::metadata(self.file())
                .map_err(|err| self.contextual_io_error(err, None))?
                .len()
        };
        if end > actual_len {
            return Err(self.eof_error(actual_len, end - actual_len));
        }
        Ok(actual_len)
    }

    /// Async counterpart to [`Self::validate`].
    pub async fn validate_async(&self) -> io::Result<u64> {
        let end = self.checked_end()?;
        let actual_len = if let Some(file) = self.shared_file.get() {
            file.metadata()
                .map_err(|err| self.contextual_io_error(err, None))?
                .len()
        } else {
            tokio::fs::metadata(self.file())
                .await
                .map_err(|err| self.contextual_io_error(err, None))?
                .len()
        };
        if end > actual_len {
            return Err(self.eof_error(actual_len, end - actual_len));
        }
        Ok(actual_len)
    }

    /// Synchronously reads the entire segment `[offset, offset + length)` into a [`Bytes`] buffer
    /// without `mmap`, enforcing `max_in_memory_bytes`.
    ///
    /// Mirrors `FileSegmentManagedBuffer.nioByteBuffer()` safely without memory mapping.
    pub fn read_bytes(&self) -> io::Result<Bytes> {
        let len_usize = self.checked_in_memory_len()?;
        let end = self.checked_end()?;
        let file = self.open_cached_file()?;
        let actual_len = file.metadata().ok().map(|m| m.len());
        if let Some(file_len) = actual_len {
            if end > file_len {
                return Err(self.eof_error(file_len, end - file_len));
            }
        }
        if len_usize == 0 {
            return Ok(Bytes::new());
        }

        let mut buf = vec![0u8; len_usize];
        let filled = read_exact_at_file(&file, self.offset, &mut buf).map_err(|err| {
            let cur_len = file.metadata().ok().map(|m| m.len()).or(actual_len);
            self.contextual_io_error(err, cur_len)
        })?;
        if filled < len_usize {
            let cur_len = file.metadata().ok().map(|m| m.len()).or(actual_len);
            return Err(self.unexpected_eof_error(cur_len, (len_usize - filled) as u64));
        }
        Ok(Bytes::from(buf))
    }

    /// Asynchronously reads the entire segment `[offset, offset + length)` into a [`Bytes`] buffer
    /// without `mmap`, enforcing `max_in_memory_bytes`.
    pub async fn read_bytes_async(&self) -> io::Result<Bytes> {
        let len_usize = self.checked_in_memory_len()?;
        let end = self.checked_end()?;
        let file = self.open_cached_file_async().await?;
        let actual_len = file.metadata().ok().map(|m| m.len());
        if let Some(file_len) = actual_len {
            if end > file_len {
                return Err(self.eof_error(file_len, end - file_len));
            }
        }
        if len_usize == 0 {
            return Ok(Bytes::new());
        }

        let seg = self.clone();
        tokio::task::spawn_blocking(move || {
            let mut buf = vec![0u8; len_usize];
            let filled = read_exact_at_file(&file, seg.offset, &mut buf).map_err(|err| {
                let cur_len = file.metadata().ok().map(|m| m.len()).or(actual_len);
                seg.contextual_io_error(err, cur_len)
            })?;
            if filled < len_usize {
                let cur_len = file.metadata().ok().map(|m| m.len()).or(actual_len);
                return Err(seg.unexpected_eof_error(cur_len, (len_usize - filled) as u64));
            }
            Ok(Bytes::from(buf))
        })
        .await
        .map_err(|err| io::Error::other(format!("file segment read task failed: {err}")))?
    }

    /// Opens a synchronous [`LimitedInputStream`] positioned at `offset` and capped at `length`
    /// bytes, matching `FileSegmentManagedBuffer.createInputStream()`.
    pub fn create_input_stream(&self) -> io::Result<LimitedInputStream<StdFile>> {
        let mut file =
            StdFile::open(self.file()).map_err(|err| self.contextual_io_error(err, None))?;
        let actual_len = file.metadata().ok().map(|m| m.len());
        if let Some(file_len) = actual_len {
            if self.offset > file_len {
                return Err(self.eof_error(file_len, self.offset - file_len));
            }
        }
        file.seek(SeekFrom::Start(self.offset))
            .map_err(|err| self.contextual_io_error(err, actual_len))?;
        Ok(LimitedInputStream::new(file, self.length))
    }

    /// Opens an async [`AsyncLimitedReader`] positioned at `offset` and capped at `length` bytes.
    pub async fn open_async_reader(&self) -> io::Result<AsyncLimitedReader<AsyncFile>> {
        let mut file = AsyncFile::open(self.file())
            .await
            .map_err(|err| self.contextual_io_error(err, None))?;
        let actual_len = file.metadata().await.ok().map(|m| m.len());
        if let Some(file_len) = actual_len {
            if self.offset > file_len {
                return Err(self.eof_error(file_len, self.offset - file_len));
            }
        }
        file.seek(SeekFrom::Start(self.offset))
            .await
            .map_err(|err| self.contextual_io_error(err, actual_len))?;
        Ok(AsyncLimitedReader::new(file, self.length))
    }

    /// Opens a bounded async [`FileSegmentStream`] yielding [`Bytes`] chunks of at most
    /// [`Self::stream_chunk_size`] bytes covering `[offset, offset + length)` via the shared
    /// cached file descriptor and positional `pread(2)`.
    pub async fn open_stream(&self) -> io::Result<FileSegmentStream> {
        let end = self.checked_end()?;
        let file = self.open_cached_file_async().await?;
        let actual_len = file.metadata().ok().map(|m| m.len());
        if let Some(file_len) = actual_len {
            if end > file_len {
                return Err(self.eof_error(file_len, end - file_len));
            }
        }
        Ok(FileSegmentStream {
            file,
            path: self.file().to_path_buf(),
            offset: self.offset,
            cur_offset: self.offset,
            total_length: self.length,
            remaining: self.length,
            chunk_size: self.config.stream_chunk_size,
            in_flight: None,
        })
    }

    /// Streams the file segment `[offset, offset + length)` directly to `writer` using the cached
    /// file descriptor and positional `pread(2)` in bounded chunks of `stream_chunk_size`.
    ///
    /// Validates that the file has at least `offset + length` bytes before writing to `writer`,
    /// avoiding partial frame corruption on truncated or missing files.
    pub async fn write_to<W: AsyncWrite + Unpin>(&self, writer: &mut W) -> io::Result<u64> {
        let end = self.checked_end()?;
        let file = self.open_cached_file_async().await?;
        let actual_len = file.metadata().ok().map(|m| m.len());
        if let Some(file_len) = actual_len {
            if end > file_len {
                return Err(self.eof_error(file_len, end - file_len));
            }
        }
        if self.length == 0 {
            return Ok(0);
        }

        let buf_len = usize::try_from(self.length)
            .unwrap_or(self.config.stream_chunk_size)
            .min(self.config.stream_chunk_size);
        let mut scratch = vec![0u8; buf_len];
        let mut cur_offset = self.offset;
        let mut remaining = self.length;
        let mut total_written = 0u64;

        while remaining > 0 {
            let to_read = usize::try_from(remaining).unwrap_or(buf_len).min(buf_len);
            let file_ref = Arc::clone(&file);
            let seg = self.clone();
            let (returned_buf, filled) = tokio::task::spawn_blocking(move || {
                let filled = read_exact_at_file(&file_ref, cur_offset, &mut scratch[..to_read])
                    .map_err(|err| {
                        let cur_len = file_ref.metadata().ok().map(|m| m.len()).or(actual_len);
                        seg.contextual_io_error(err, cur_len)
                    })?;
                if filled < to_read {
                    let cur_len = file_ref.metadata().ok().map(|m| m.len()).or(actual_len);
                    return Err(seg.unexpected_eof_error(cur_len, remaining - filled as u64));
                }
                Ok::<_, io::Error>((scratch, filled))
            })
            .await
            .map_err(|err| io::Error::other(format!("file segment reader task failed: {err}")))??;

            scratch = returned_buf;
            writer.write_all(&scratch[..filled]).await?;
            let n_u64 = filled as u64;
            cur_offset += n_u64;
            remaining -= n_u64;
            total_written += n_u64;
        }

        Ok(total_written)
    }

    /// Zero-copy transfers an optional wire `header` slice followed by `[offset, offset + length)`
    /// directly into a plaintext Tokio [`tokio::net::tcp::OwnedWriteHalf`] via `sendfile(2)`,
    /// avoiding user-space copies while keeping `unsafe_code = "forbid"` in this crate.
    ///
    /// Returns `(header_bytes_written, body_bytes_written)`.
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    pub(crate) async fn sendfile_to_tcp(
        &self,
        writer: &mut tokio::net::tcp::OwnedWriteHalf,
        header: &[u8],
    ) -> io::Result<(usize, u64)> {
        use tokio::io::Interest;

        let end = self.checked_end()?;
        let file = self.open_cached_file_async().await?;
        let actual_len = file.metadata().ok().map(|m| m.len());
        if let Some(file_len) = actual_len {
            if end > file_len {
                return Err(self.eof_error(file_len, end - file_len));
            }
        }
        if self.length == 0 {
            if !header.is_empty() {
                writer.write_all(header).await?;
            }
            return Ok((header.len(), 0));
        }

        #[cfg(target_os = "macos")]
        {
            let tcp = writer.as_ref();
            let mut header_pos = 0usize;
            let mut cur_offset = self.offset;
            let mut remaining = self.length;
            let mut total_body_written = 0u64;

            while remaining > 0 {
                let hdr_slice = &header[header_pos..];
                let target_total = (hdr_slice.len() as u64)
                    .saturating_add(remaining)
                    .min(i64::MAX as u64) as i64;
                let file_off = i64::try_from(cur_offset).map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("File offset exceeds off_t in {self}"),
                    )
                })?;

                let step = tcp.try_io(Interest::WRITABLE, || {
                    let hdr_arr = [hdr_slice];
                    let hdr_opt = (!hdr_slice.is_empty()).then_some(hdr_arr.as_slice());
                    let (res, sent) = nix::sys::sendfile::sendfile(
                        &*file,
                        tcp,
                        file_off,
                        Some(target_total),
                        hdr_opt,
                        None,
                    );
                    if sent > 0 {
                        match res {
                            Ok(())
                            | Err(nix::errno::Errno::EAGAIN)
                            | Err(nix::errno::Errno::EINTR) => Ok((sent as u64, false)),
                            Err(err) => Err(io::Error::from(err)),
                        }
                    } else {
                        match res {
                            Ok(()) => Ok((0, true)),
                            Err(nix::errno::Errno::EAGAIN) => {
                                Err(io::Error::from(io::ErrorKind::WouldBlock))
                            }
                            Err(nix::errno::Errno::EINTR) => Ok((0, false)),
                            Err(err) => Err(io::Error::from(err)),
                        }
                    }
                });

                match step {
                    Ok((0, true)) => {
                        let cur_len = file.metadata().ok().map(|m| m.len()).or(actual_len);
                        return Err(self.unexpected_eof_error(cur_len, remaining));
                    }
                    Ok((0, false)) => continue,
                    Ok((sent, _)) => {
                        let hdr_rem = header.len() - header_pos;
                        let hdr_sent = (sent as usize).min(hdr_rem);
                        header_pos += hdr_sent;
                        let body_sent = sent - hdr_sent as u64;
                        cur_offset += body_sent;
                        remaining -= body_sent;
                        total_body_written += body_sent;
                    }
                    Err(ref err) if err.kind() == io::ErrorKind::WouldBlock => {
                        tcp.writable().await?;
                    }
                    Err(err) => return Err(err),
                }
            }

            Ok((header_pos, total_body_written))
        }

        #[cfg(target_os = "linux")]
        {
            if !header.is_empty() {
                writer.write_all(header).await?;
            }
            let tcp = writer.as_ref();
            let mut cur_offset = i64::try_from(self.offset).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("File offset exceeds off64_t in {self}"),
                )
            })?;
            let mut remaining = self.length;
            let mut total_body_written = 0u64;
            const LINUX_SENDFILE_MAX_STEP: usize = 0x7fff_f000;

            while remaining > 0 {
                let to_send = usize::try_from(remaining)
                    .unwrap_or(LINUX_SENDFILE_MAX_STEP)
                    .min(LINUX_SENDFILE_MAX_STEP);
                let step = tcp.try_io(Interest::WRITABLE, || {
                    let mut off = cur_offset;
                    match nix::sys::sendfile::sendfile64(tcp, &*file, Some(&mut off), to_send) {
                        Ok(n) => Ok((n, off)),
                        Err(nix::errno::Errno::EAGAIN) => {
                            Err(io::Error::from(io::ErrorKind::WouldBlock))
                        }
                        Err(nix::errno::Errno::EINTR) => Ok((0, cur_offset)),
                        Err(err) => Err(io::Error::from(err)),
                    }
                });

                match step {
                    Ok((0, off)) if off == cur_offset => {
                        // Distinguish EINTR (which doesn't advance and retries) vs true EOF:
                        // check current file length before failing.
                        let cur_len = file.metadata().ok().map(|m| m.len()).or(actual_len);
                        if cur_len.is_some_and(|len| (cur_offset as u64) >= len) {
                            return Err(self.unexpected_eof_error(cur_len, remaining));
                        }
                    }
                    Ok((n, off)) => {
                        cur_offset = off;
                        let n_u64 = n as u64;
                        remaining -= n_u64;
                        total_body_written += n_u64;
                    }
                    Err(ref err) if err.kind() == io::ErrorKind::WouldBlock => {
                        tcp.writable().await?;
                    }
                    Err(err) => return Err(err),
                }
            }

            Ok((header.len(), total_body_written))
        }
    }

    /// Returns a clone of this file segment descriptor (mirrors `retain()`).
    #[inline]
    pub fn retain(&self) -> Self {
        self.clone()
    }

    /// No-op release matching Java `FileSegmentManagedBuffer.release()`.
    #[inline]
    pub fn release(self) {
        drop(self);
    }

    fn checked_end(&self) -> io::Result<u64> {
        self.offset.checked_add(self.length).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("Offset + length overflow in {self}"),
            )
        })
    }

    fn checked_in_memory_len(&self) -> io::Result<usize> {
        if self.length > self.config.max_in_memory_bytes as u64 {
            return Err(BufferError::SizeLimitExceeded {
                length: self.length,
                max_bytes: self.config.max_in_memory_bytes,
            }
            .into());
        }
        usize::try_from(self.length).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Segment length exceeds usize in {self}"),
            )
        })
    }

    fn contextual_io_error(&self, err: io::Error, actual_len: Option<u64>) -> io::Error {
        let kind = err.kind();
        let message = match actual_len {
            Some(size) => format!("Error in reading {self} (actual file length {size}): {err}"),
            None => format!("Error in reading {self}: {err}"),
        };
        io::Error::new(kind, message)
    }

    fn eof_error(&self, actual_len: u64, short_by: u64) -> io::Error {
        io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!(
                "Error in reading {self} (actual file length {actual_len}): reached EOF with {short_by} bytes missing"
            ),
        )
    }

    fn unexpected_eof_error(&self, actual_len: Option<u64>, remaining: u64) -> io::Error {
        let message = match actual_len {
            Some(size) => format!(
                "Error in reading {self} (actual file length {size}): reached EOF with {remaining} bytes remaining"
            ),
            None => format!(
                "Error in reading {self}: reached EOF with {remaining} bytes remaining"
            ),
        };
        io::Error::new(io::ErrorKind::UnexpectedEof, message)
    }
}

impl fmt::Display for FileSegmentManagedBuffer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "FileSegmentManagedBuffer[file={},offset={},length={}]",
            self.shared_file.path.display(),
            self.offset,
            self.length
        )
    }
}

/// Bounded asynchronous [`Stream`] yielding [`Bytes`] chunks from a [`FileSegmentManagedBuffer`]
/// using a shared cached file descriptor and positional `pread(2)`.
#[derive(Debug)]
pub struct FileSegmentStream {
    file: Arc<StdFile>,
    path: PathBuf,
    offset: u64,
    cur_offset: u64,
    total_length: u64,
    remaining: u64,
    chunk_size: usize,
    in_flight: Option<tokio::task::JoinHandle<io::Result<Bytes>>>,
}

impl FileSegmentStream {
    /// Returns the number of unread bytes remaining in this stream.
    #[inline]
    pub fn remaining(&self) -> u64 {
        self.remaining
    }

    fn spawn_read_chunk(&self, to_read: usize) -> tokio::task::JoinHandle<io::Result<Bytes>> {
        let file = Arc::clone(&self.file);
        let cur_offset = self.cur_offset;
        let path = self.path.clone();
        let offset = self.offset;
        let total_length = self.total_length;
        let remaining = self.remaining;
        tokio::task::spawn_blocking(move || {
            let mut chunk = vec![0u8; to_read];
            let filled = read_exact_at_file(&file, cur_offset, &mut chunk)?;
            if filled < to_read {
                let rem = remaining - filled as u64;
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    format!(
                        "Error in reading FileSegmentManagedBuffer[file={},offset={},length={}]: reached EOF with {rem} bytes remaining",
                        path.display(),
                        offset,
                        total_length
                    ),
                ));
            }
            chunk.truncate(filled);
            Ok(Bytes::from(chunk))
        })
    }

    /// Reads the next bounded [`Bytes`] chunk, or `Ok(None)` when the segment is exhausted.
    pub async fn next_chunk(&mut self) -> io::Result<Option<Bytes>> {
        if let Some(handle) = self.in_flight.take() {
            let chunk = handle.await.map_err(|err| {
                io::Error::other(format!("file segment stream task failed: {err}"))
            })??;
            let n = chunk.len() as u64;
            self.cur_offset += n;
            self.remaining = self.remaining.saturating_sub(n);
            return Ok(Some(chunk));
        }
        if self.remaining == 0 {
            return Ok(None);
        }
        let to_read = usize::try_from(self.remaining)
            .unwrap_or(self.chunk_size)
            .min(self.chunk_size);
        let chunk = self
            .spawn_read_chunk(to_read)
            .await
            .map_err(|err| io::Error::other(format!("file segment stream task failed: {err}")))??;
        let n = chunk.len() as u64;
        self.cur_offset += n;
        self.remaining = self.remaining.saturating_sub(n);
        Ok(Some(chunk))
    }
}

impl Stream for FileSegmentStream {
    type Item = io::Result<Bytes>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.as_mut().get_mut();
        if this.in_flight.is_none() {
            if this.remaining == 0 {
                return Poll::Ready(None);
            }
            let to_read = usize::try_from(this.remaining)
                .unwrap_or(this.chunk_size)
                .min(this.chunk_size);
            this.in_flight = Some(this.spawn_read_chunk(to_read));
        }

        let handle = this.in_flight.as_mut().expect("in_flight initialized");
        match Pin::new(handle).poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(join_res) => {
                this.in_flight = None;
                match join_res {
                    Ok(Ok(chunk)) => {
                        let n = chunk.len() as u64;
                        this.cur_offset += n;
                        this.remaining = this.remaining.saturating_sub(n);
                        Poll::Ready(Some(Ok(chunk)))
                    }
                    Ok(Err(err)) => {
                        this.remaining = 0;
                        Poll::Ready(Some(Err(err)))
                    }
                    Err(err) => {
                        this.remaining = 0;
                        Poll::Ready(Some(Err(io::Error::other(format!(
                            "file segment stream task failed: {err}"
                        )))))
                    }
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// ManagedBuffer (unified immutable payload handle)
// ---------------------------------------------------------------------------

/// Synchronous [`Read`] stream returned by [`ManagedBuffer::create_input_stream`].
#[derive(Debug)]
pub enum ManagedBufferReader {
    Bytes(LimitedInputStream<Cursor<Bytes>>),
    Composite(LimitedInputStream<CompositeReader>),
    File(LimitedInputStream<StdFile>),
}

impl Read for ManagedBufferReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Bytes(r) => r.read(buf),
            Self::Composite(r) => r.read(buf),
            Self::File(r) => r.read(buf),
        }
    }
}

/// Asynchronous [`AsyncRead`] stream returned by [`ManagedBuffer::open_async_reader`].
#[derive(Debug)]
pub enum ManagedBufferAsyncReader {
    Bytes(AsyncLimitedReader<Cursor<Bytes>>),
    Composite(AsyncLimitedReader<CompositeReader>),
    File(AsyncLimitedReader<AsyncFile>),
}

impl AsyncRead for ManagedBufferAsyncReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.as_mut().get_mut() {
            Self::Bytes(r) => Pin::new(r).poll_read(cx, buf),
            Self::Composite(r) => Pin::new(r).poll_read(cx, buf),
            Self::File(r) => Pin::new(r).poll_read(cx, buf),
        }
    }
}

/// Unified immutable view over transport payload bytes, matching Celeborn's `ManagedBuffer`.
#[derive(Debug, Clone)]
pub enum ManagedBuffer {
    /// Zero-copy [`Bytes`]-backed buffer (mirrors `NettyManagedBuffer`).
    Netty(NettyManagedBuffer),
    /// Zero-copy [`Bytes`]-backed buffer (mirrors `NioManagedBuffer`).
    Nio(NioManagedBuffer),
    /// Zero-copy multi-segment in-memory buffer (used for multi-chunk `MemoryChunkBuffers`).
    Composite(CompositeBuffer),
    /// Bounded local file range streamed without `mmap` or `sendfile`.
    FileSegment(FileSegmentManagedBuffer),
}

impl Default for ManagedBuffer {
    #[inline]
    fn default() -> Self {
        Self::empty()
    }
}

impl ManagedBuffer {
    /// Returns an empty zero-length `ManagedBuffer`.
    #[inline]
    pub const fn empty() -> Self {
        Self::Netty(NettyManagedBuffer::empty())
    }

    /// Creates a `ManagedBuffer` wrapping `bytes` without copying.
    #[inline]
    pub const fn from_bytes(bytes: Bytes) -> Self {
        Self::Netty(NettyManagedBuffer::new(bytes))
    }

    /// Creates a `ManagedBuffer` taking ownership of `vec` without copying.
    #[inline]
    pub fn from_vec(vec: Vec<u8>) -> Self {
        Self::Netty(NettyManagedBuffer::from_vec(vec))
    }

    /// Creates a `ManagedBuffer` copying `slice`.
    #[inline]
    pub fn from_slice(slice: &[u8]) -> Self {
        Self::Netty(NettyManagedBuffer::from_slice(slice))
    }

    /// Creates a `ManagedBuffer` from a `'static` byte slice without copying.
    #[inline]
    pub const fn from_static(slice: &'static [u8]) -> Self {
        Self::Netty(NettyManagedBuffer::from_static(slice))
    }

    /// Creates a `ManagedBuffer` from a [`CompositeBuffer`], unwrapping 0/1-component buffers
    /// into [`ManagedBuffer::Netty`] with zero copies.
    pub fn from_composite(composite: CompositeBuffer) -> Self {
        if composite.num_components() <= 1 {
            Self::Netty(NettyManagedBuffer::new(composite.to_bytes()))
        } else {
            Self::Composite(composite)
        }
    }

    /// Creates a `ManagedBuffer` wrapping a [`FileSegmentManagedBuffer`].
    #[inline]
    pub const fn from_file_segment(segment: FileSegmentManagedBuffer) -> Self {
        Self::FileSegment(segment)
    }

    /// Returns the total byte length of this buffer (`ManagedBuffer.size()`).
    #[inline]
    pub fn size(&self) -> u64 {
        match self {
            Self::Netty(b) => b.size(),
            Self::Nio(b) => b.size(),
            Self::Composite(b) => b.len() as u64,
            Self::FileSegment(b) => b.size(),
        }
    }

    /// Returns `true` if this buffer contains zero bytes.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.size() == 0
    }

    /// Returns `true` if this buffer is backed by a local file segment.
    #[inline]
    pub fn is_file_segment(&self) -> bool {
        matches!(self, Self::FileSegment(_))
    }

    /// Returns `true` if this buffer's bytes reside in memory.
    #[inline]
    pub fn is_in_memory(&self) -> bool {
        !self.is_file_segment()
    }

    /// Borrows the inner [`FileSegmentManagedBuffer`], if this is a file-backed buffer.
    #[inline]
    pub fn as_file_segment(&self) -> Option<&FileSegmentManagedBuffer> {
        match self {
            Self::FileSegment(seg) => Some(seg),
            _ => None,
        }
    }

    /// Returns a direct `&[u8]` slice when the payload is contiguous in memory (zero-copy).
    #[inline]
    pub fn as_slice(&self) -> Option<&[u8]> {
        match self {
            Self::Netty(b) => Some(b.as_slice()),
            Self::Nio(b) => Some(b.as_slice()),
            Self::Composite(b) => match b.components() {
                [] => Some(&[]),
                [single] => Some(single.as_ref()),
                _ => None,
            },
            Self::FileSegment(_) => None,
        }
    }

    /// Materializes this buffer as contiguous [`Bytes`] (zero-copy for `Netty`, `Nio`, and
    /// single-component `Composite`; bounded file read for `FileSegment`).
    pub fn to_bytes(&self) -> io::Result<Bytes> {
        match self {
            Self::Netty(b) => Ok(b.buf()),
            Self::Nio(b) => Ok(b.as_bytes()),
            Self::Composite(b) => Ok(b.to_bytes()),
            Self::FileSegment(b) => b.read_bytes(),
        }
    }

    /// Async counterpart to [`Self::to_bytes`].
    pub async fn to_bytes_async(&self) -> io::Result<Bytes> {
        match self {
            Self::Netty(b) => Ok(b.buf()),
            Self::Nio(b) => Ok(b.as_bytes()),
            Self::Composite(b) => Ok(b.to_bytes()),
            Self::FileSegment(b) => b.read_bytes_async().await,
        }
    }

    /// Opens a synchronous bounded [`Read`] stream over this buffer.
    pub fn create_input_stream(&self) -> io::Result<ManagedBufferReader> {
        match self {
            Self::Netty(b) => Ok(ManagedBufferReader::Bytes(b.create_input_stream())),
            Self::Nio(b) => Ok(ManagedBufferReader::Bytes(b.create_input_stream())),
            Self::Composite(b) => {
                let len = b.len() as u64;
                Ok(ManagedBufferReader::Composite(LimitedInputStream::new(
                    CompositeReader::new(b.clone()),
                    len,
                )))
            }
            Self::FileSegment(b) => Ok(ManagedBufferReader::File(b.create_input_stream()?)),
        }
    }

    /// Opens an asynchronous bounded [`AsyncRead`] stream over this buffer.
    pub async fn open_async_reader(&self) -> io::Result<ManagedBufferAsyncReader> {
        match self {
            Self::Netty(b) => Ok(ManagedBufferAsyncReader::Bytes(b.open_async_reader())),
            Self::Nio(b) => Ok(ManagedBufferAsyncReader::Bytes(b.open_async_reader())),
            Self::Composite(b) => {
                let len = b.len() as u64;
                Ok(ManagedBufferAsyncReader::Composite(
                    AsyncLimitedReader::new(CompositeReader::new(b.clone()), len),
                ))
            }
            Self::FileSegment(b) => {
                Ok(ManagedBufferAsyncReader::File(b.open_async_reader().await?))
            }
        }
    }

    /// Writes this buffer to an async writer (zero-copy for memory buffers, bounded chunked
    /// streaming for file segments), returning total bytes written.
    pub async fn write_to<W: AsyncWrite + Unpin>(&self, writer: &mut W) -> io::Result<u64> {
        match self {
            Self::Netty(b) => b.write_to(writer).await,
            Self::Nio(b) => b.write_to(writer).await,
            Self::Composite(b) => {
                let mut total = 0u64;
                for component in b.components() {
                    if !component.is_empty() {
                        writer.write_all(component).await?;
                        total += component.len() as u64;
                    }
                }
                Ok(total)
            }
            Self::FileSegment(b) => b.write_to(writer).await,
        }
    }

    /// Retains a cheap handle clone (atomic refcount bump for `Bytes`-backed variants).
    #[inline]
    pub fn retain(&self) -> Self {
        self.clone()
    }

    /// Releases this buffer handle.
    #[inline]
    pub fn release(self) {
        drop(self);
    }
}

impl From<NettyManagedBuffer> for ManagedBuffer {
    #[inline]
    fn from(buf: NettyManagedBuffer) -> Self {
        Self::Netty(buf)
    }
}

impl From<NioManagedBuffer> for ManagedBuffer {
    #[inline]
    fn from(buf: NioManagedBuffer) -> Self {
        Self::Nio(buf)
    }
}

impl From<CompositeBuffer> for ManagedBuffer {
    #[inline]
    fn from(buf: CompositeBuffer) -> Self {
        Self::from_composite(buf)
    }
}

impl From<FileSegmentManagedBuffer> for ManagedBuffer {
    #[inline]
    fn from(buf: FileSegmentManagedBuffer) -> Self {
        Self::FileSegment(buf)
    }
}

impl From<Bytes> for ManagedBuffer {
    #[inline]
    fn from(buf: Bytes) -> Self {
        Self::from_bytes(buf)
    }
}

impl From<Vec<u8>> for ManagedBuffer {
    #[inline]
    fn from(vec: Vec<u8>) -> Self {
        Self::from_vec(vec)
    }
}

impl fmt::Display for ManagedBuffer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Netty(b) => fmt::Display::fmt(b, f),
            Self::Nio(b) => fmt::Display::fmt(b, f),
            Self::Composite(b) => write!(
                f,
                "CompositeManagedBuffer[components={},len={}]",
                b.num_components(),
                b.len()
            ),
            Self::FileSegment(b) => fmt::Display::fmt(b, f),
        }
    }
}

// ---------------------------------------------------------------------------
// ChunkOffsets, FileChunkBuffers, MemoryChunkBuffers, ChunkBuffers
// ---------------------------------------------------------------------------

/// Immutable snapshot of chunk boundary offsets extracted from a [`ReduceFileMeta`].
///
/// Mirrors the shared offset-calculation base in `org.apache.celeborn.common.network.buffer.ChunkBuffers`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkOffsets {
    offsets: Vec<i64>,
    num_chunks: usize,
}

impl ChunkOffsets {
    /// Extracts chunk offsets from `reduce_file_meta`, matching `ChunkBuffers(ReduceFileMeta)`.
    pub fn from_reduce_file_meta(reduce_file_meta: &ReduceFileMeta) -> Self {
        let raw = reduce_file_meta.chunk_offsets();
        Self::from_offsets(raw)
    }

    /// Creates `ChunkOffsets` directly from a boundary offset vector.
    ///
    /// When fewer than 2 offsets exist, `num_chunks` is `0` and `offsets` defaults to `[0]`,
    /// matching Java `ChunkBuffers`.
    pub fn from_offsets(offsets: Vec<i64>) -> Self {
        let num_chunks = offsets.len().saturating_sub(1);
        if num_chunks > 0 {
            Self {
                offsets,
                num_chunks,
            }
        } else {
            Self {
                offsets: vec![0],
                num_chunks: 0,
            }
        }
    }

    /// Returns the number of readable chunks (`ChunkBuffers.numChunks()`).
    #[inline]
    pub fn num_chunks(&self) -> usize {
        self.num_chunks
    }

    /// Returns the raw chunk boundary offset array.
    #[inline]
    pub fn offsets(&self) -> &[i64] {
        &self.offsets
    }

    /// Computes `(absolute_offset, clamped_length)` for `(chunk_index, offset, len)`.
    ///
    /// Mirrors `ChunkBuffers.getChunkOffsetLength(int chunkIndex, int offset, int len)` while
    /// validating all bounds and rejecting negative or out-of-range parameters without panicking.
    pub fn get_chunk_offset_length(
        &self,
        chunk_index: i32,
        offset: i32,
        len: i32,
    ) -> Result<(u64, u64), BufferError> {
        if chunk_index < 0 || (chunk_index as usize) >= self.num_chunks {
            return Err(BufferError::ChunkIndexOutOfBounds {
                chunk_index,
                num_chunks: self.num_chunks,
            });
        }
        let idx = chunk_index as usize;
        let chunk_start = self.offsets[idx];
        let chunk_end = self.offsets[idx + 1];
        if chunk_start < 0 || chunk_end < chunk_start {
            return Err(BufferError::InvalidChunkOffsets {
                chunk_index,
                start: chunk_start,
                end: chunk_end,
            });
        }

        let chunk_length = (chunk_end - chunk_start) as u64;
        if offset < 0 || len < 0 || (offset as u64) >= chunk_length {
            return Err(BufferError::InvalidSlice {
                chunk_index,
                offset,
                len,
                chunk_length,
            });
        }

        let start = (chunk_start as u64)
            .checked_add(offset as u64)
            .ok_or(BufferError::IntegerOverflow("chunk absolute offset"))?;
        let length = (chunk_length - offset as u64).min(len as u64);
        Ok((start, length))
    }
}

/// Disk-backed chunk view producing [`FileSegmentManagedBuffer`] instances per chunk slice.
///
/// Mirrors `org.apache.celeborn.common.network.buffer.FileChunkBuffers`.
#[derive(Debug, Clone)]
pub struct FileChunkBuffers {
    offsets: ChunkOffsets,
    shared_file: Arc<SharedFileHandle>,
    config: FileSegmentConfig,
}

impl PartialEq for FileChunkBuffers {
    fn eq(&self, other: &Self) -> bool {
        self.offsets == other.offsets
            && self.shared_file.path == other.shared_file.path
            && self.config == other.config
    }
}

impl Eq for FileChunkBuffers {}

impl FileChunkBuffers {
    /// Creates `FileChunkBuffers` from a [`DiskFileInfo`] and [`TransportConf`].
    pub fn from_disk_file_info(
        file_info: &DiskFileInfo,
        conf: &TransportConf,
    ) -> Result<Self, BufferError> {
        let reduce_meta = file_info.reduce_file_meta()?;
        Ok(Self::new(
            &reduce_meta,
            file_info.path().to_path_buf(),
            conf,
        ))
    }

    /// Creates `FileChunkBuffers` from a [`ReduceFileMeta`], file path, and [`TransportConf`].
    pub fn new(
        reduce_file_meta: &ReduceFileMeta,
        file: impl Into<PathBuf>,
        conf: &TransportConf,
    ) -> Self {
        Self::with_config(
            reduce_file_meta,
            file,
            FileSegmentConfig::from_transport_conf(conf),
        )
    }

    /// Creates `FileChunkBuffers` with explicit [`FileSegmentConfig`].
    pub fn with_config(
        reduce_file_meta: &ReduceFileMeta,
        file: impl Into<PathBuf>,
        config: FileSegmentConfig,
    ) -> Self {
        let shared_file = SharedFileHandle::new(file.into());
        if !config.lazy_file_descriptor {
            let _ = shared_file.get_or_open();
        }
        Self {
            offsets: ChunkOffsets::from_reduce_file_meta(reduce_file_meta),
            shared_file,
            config,
        }
    }

    /// Returns the backing local file path.
    #[inline]
    pub fn file(&self) -> &Path {
        &self.shared_file.path
    }

    /// Returns the number of readable chunks.
    #[inline]
    pub fn num_chunks(&self) -> usize {
        self.offsets.num_chunks()
    }

    /// Returns the raw chunk boundary offsets.
    #[inline]
    pub fn offsets(&self) -> &[i64] {
        self.offsets.offsets()
    }

    /// Resolves `(absolute_offset, length)` for `(chunk_index, offset, len)`.
    #[inline]
    pub fn get_chunk_offset_length(
        &self,
        chunk_index: i32,
        offset: i32,
        len: i32,
    ) -> Result<(u64, u64), BufferError> {
        self.offsets
            .get_chunk_offset_length(chunk_index, offset, len)
    }

    /// Returns a typed [`FileSegmentManagedBuffer`] for `(chunk_index, offset, len)`.
    pub fn file_segment(
        &self,
        chunk_index: i32,
        offset: i32,
        len: i32,
    ) -> Result<FileSegmentManagedBuffer, BufferError> {
        let (abs_offset, slice_len) = self.get_chunk_offset_length(chunk_index, offset, len)?;
        Ok(FileSegmentManagedBuffer::with_shared_file(
            Arc::clone(&self.shared_file),
            abs_offset,
            slice_len,
            self.config,
        ))
    }

    /// Returns a [`ManagedBuffer::FileSegment`] for `(chunk_index, offset, len)`.
    pub fn chunk(
        &self,
        chunk_index: i32,
        offset: i32,
        len: i32,
    ) -> Result<ManagedBuffer, BufferError> {
        Ok(ManagedBuffer::FileSegment(self.file_segment(
            chunk_index,
            offset,
            len,
        )?))
    }
}

/// Memory-backed chunk view producing zero-copy [`ManagedBuffer`] slices over a
/// [`CompositeBuffer`].
///
/// Mirrors `org.apache.celeborn.common.network.buffer.MemoryChunkBuffers`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryChunkBuffers {
    offsets: ChunkOffsets,
    buffer: CompositeBuffer,
}

impl MemoryChunkBuffers {
    /// Creates `MemoryChunkBuffers` from a [`MemoryFileInfo`].
    pub fn from_memory_file_info(file_info: &MemoryFileInfo) -> Result<Self, BufferError> {
        let reduce_meta = file_info.reduce_file_meta()?;
        let buffer = file_info.buffer().unwrap_or_default();
        Ok(Self::new(&reduce_meta, buffer))
    }

    /// Creates `MemoryChunkBuffers` from a [`ReduceFileMeta`] and [`CompositeBuffer`].
    pub fn new(reduce_file_meta: &ReduceFileMeta, buffer: CompositeBuffer) -> Self {
        Self {
            offsets: ChunkOffsets::from_reduce_file_meta(reduce_file_meta),
            buffer,
        }
    }

    /// Creates `MemoryChunkBuffers` from a [`ReduceFileMeta`] and a single [`Bytes`] chunk.
    pub fn from_bytes(reduce_file_meta: &ReduceFileMeta, bytes: Bytes) -> Self {
        Self::new(reduce_file_meta, CompositeBuffer::from_bytes(bytes))
    }

    /// Returns the number of readable chunks.
    #[inline]
    pub fn num_chunks(&self) -> usize {
        self.offsets.num_chunks()
    }

    /// Returns the raw chunk boundary offsets.
    #[inline]
    pub fn offsets(&self) -> &[i64] {
        self.offsets.offsets()
    }

    /// Borrows the underlying [`CompositeBuffer`].
    #[inline]
    pub fn buffer(&self) -> &CompositeBuffer {
        &self.buffer
    }

    /// Resolves `(absolute_offset, length)` for `(chunk_index, offset, len)`.
    #[inline]
    pub fn get_chunk_offset_length(
        &self,
        chunk_index: i32,
        offset: i32,
        len: i32,
    ) -> Result<(u64, u64), BufferError> {
        self.offsets
            .get_chunk_offset_length(chunk_index, offset, len)
    }

    /// Returns a zero-copy [`ManagedBuffer`] slice for `(chunk_index, offset, len)`.
    pub fn chunk(
        &self,
        chunk_index: i32,
        offset: i32,
        len: i32,
    ) -> Result<ManagedBuffer, BufferError> {
        let (abs_offset, slice_len) = self.get_chunk_offset_length(chunk_index, offset, len)?;
        let start = usize::try_from(abs_offset)
            .map_err(|_| BufferError::IntegerOverflow("memory chunk offset"))?;
        let length = usize::try_from(slice_len)
            .map_err(|_| BufferError::IntegerOverflow("memory chunk length"))?;

        let sliced =
            self.buffer
                .slice(start, length)
                .ok_or(BufferError::MemorySliceOutOfBounds {
                    offset: abs_offset,
                    length: slice_len,
                    buffer_len: self.buffer.len(),
                })?;

        Ok(ManagedBuffer::from_composite(sliced))
    }
}

/// Polymorphic chunk buffer provider over local disk ([`FileChunkBuffers`]) or memory
/// ([`MemoryChunkBuffers`]), matching `org.apache.celeborn.common.network.buffer.ChunkBuffers`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChunkBuffers {
    File(FileChunkBuffers),
    Memory(MemoryChunkBuffers),
}

impl ChunkBuffers {
    /// Constructs the appropriate `ChunkBuffers` variant from a [`FileInfo`] and [`TransportConf`].
    pub fn from_file_info(file_info: &FileInfo, conf: &TransportConf) -> Result<Self, BufferError> {
        match file_info {
            FileInfo::Disk(disk) => Ok(Self::File(FileChunkBuffers::from_disk_file_info(
                disk, conf,
            )?)),
            FileInfo::Memory(mem) => Ok(Self::Memory(MemoryChunkBuffers::from_memory_file_info(
                mem,
            )?)),
        }
    }

    /// Returns the number of readable chunks.
    #[inline]
    pub fn num_chunks(&self) -> usize {
        match self {
            Self::File(f) => f.num_chunks(),
            Self::Memory(m) => m.num_chunks(),
        }
    }

    /// Returns the raw chunk boundary offsets.
    #[inline]
    pub fn offsets(&self) -> &[i64] {
        match self {
            Self::File(f) => f.offsets(),
            Self::Memory(m) => m.offsets(),
        }
    }

    /// Returns `true` if backed by local disk ([`FileChunkBuffers`]).
    #[inline]
    pub fn is_file(&self) -> bool {
        matches!(self, Self::File(_))
    }

    /// Returns `true` if backed by RAM ([`MemoryChunkBuffers`]).
    #[inline]
    pub fn is_memory(&self) -> bool {
        matches!(self, Self::Memory(_))
    }

    /// Resolves `(absolute_offset, length)` for `(chunk_index, offset, len)`.
    #[inline]
    pub fn get_chunk_offset_length(
        &self,
        chunk_index: i32,
        offset: i32,
        len: i32,
    ) -> Result<(u64, u64), BufferError> {
        match self {
            Self::File(f) => f.get_chunk_offset_length(chunk_index, offset, len),
            Self::Memory(m) => m.get_chunk_offset_length(chunk_index, offset, len),
        }
    }

    /// Returns a [`ManagedBuffer`] for the requested chunk slice.
    #[inline]
    pub fn chunk(
        &self,
        chunk_index: i32,
        offset: i32,
        len: i32,
    ) -> Result<ManagedBuffer, BufferError> {
        match self {
            Self::File(f) => f.chunk(chunk_index, offset, len),
            Self::Memory(m) => m.chunk(chunk_index, offset, len),
        }
    }
}

impl From<FileChunkBuffers> for ChunkBuffers {
    #[inline]
    fn from(buffers: FileChunkBuffers) -> Self {
        Self::File(buffers)
    }
}

impl From<MemoryChunkBuffers> for ChunkBuffers {
    #[inline]
    fn from(buffers: MemoryChunkBuffers) -> Self {
        Self::Memory(buffers)
    }
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::conf::{transport_module, CelebornConf};
    use crate::proto::domain::UserIdentifier;
    use crate::proto::file_meta::{FileMeta, MapFileMeta};
    use futures::StreamExt;
    use std::io::Write;
    use tempfile::NamedTempFile;

    fn test_transport_conf() -> TransportConf {
        let conf = CelebornConf::new();
        TransportConf::new(transport_module::FETCH_MODULE, conf)
    }

    #[tokio::test]
    async fn netty_and_nio_managed_buffers_zero_copy_views() {
        let payload = Bytes::from_static(b"hello-celeborn-transport");
        let netty = NettyManagedBuffer::new(payload.clone());
        let nio = NioManagedBuffer::new(payload.clone());

        assert_eq!(netty.size(), 24);
        assert_eq!(netty.len(), 24);
        assert!(!netty.is_empty());
        assert_eq!(netty.as_slice(), b"hello-celeborn-transport");
        assert_eq!(netty.buf().as_ptr(), payload.as_ptr());

        assert_eq!(nio.size(), 24);
        assert_eq!(nio.as_slice(), b"hello-celeborn-transport");
        assert_eq!(nio.as_bytes().as_ptr(), payload.as_ptr());

        // Zero-copy slicing preserves pointer into underlying Bytes allocation.
        let sub_netty = netty.try_slice(6, 8).unwrap();
        assert_eq!(sub_netty.as_slice(), b"celeborn");
        assert_eq!(sub_netty.buf().as_ptr(), payload.slice(6..14).as_ptr());

        let sub_nio = nio.try_slice(15, 9).unwrap();
        assert_eq!(sub_nio.as_slice(), b"transport");

        // Out-of-bounds slices fail cleanly without panicking.
        assert!(matches!(
            netty.try_slice(20, 10),
            Err(BufferError::MemorySliceOutOfBounds { .. })
        ));
        assert!(matches!(
            nio.try_slice(usize::MAX, 1),
            Err(BufferError::IntegerOverflow(_))
        ));

        // Empty buffers and retain/release.
        assert!(NettyManagedBuffer::empty().is_empty());
        assert!(NioManagedBuffer::empty().is_empty());
        let retained = netty.retain();
        assert_eq!(retained.as_slice(), netty.as_slice());
        retained.release();

        // Sync input stream + async reader + write_to.
        let mut sync_out = Vec::new();
        netty
            .create_input_stream()
            .read_to_end(&mut sync_out)
            .unwrap();
        assert_eq!(sync_out, payload.as_ref());

        let mut async_out = Vec::new();
        nio.open_async_reader()
            .read_to_end(&mut async_out)
            .await
            .unwrap();
        assert_eq!(async_out, payload.as_ref());

        let mut wire = Vec::new();
        let written = netty.write_to(&mut wire).await.unwrap();
        assert_eq!(written, 24);
        assert_eq!(wire, payload.as_ref());
    }

    #[test]
    fn limited_input_stream_caps_reads_skips_and_supports_mark_reset() {
        let data = b"0123456789abcdef".to_vec();
        let cursor = Cursor::new(data.clone());
        let mut limited = LimitedInputStream::new(cursor, 10);

        assert_eq!(limited.remaining(), 10);
        assert!(limited.close_wrapped_stream());

        let mut first = [0u8; 4];
        assert_eq!(limited.read(&mut first).unwrap(), 4);
        assert_eq!(&first, b"0123");
        assert_eq!(limited.remaining(), 6);

        // Reset before mark must fail cleanly.
        assert!(limited.reset().is_err());

        // Mark, skip, read, then reset back to mark.
        limited.mark().unwrap();
        assert_eq!(limited.skip(3).unwrap(), 3);
        assert_eq!(limited.remaining(), 3);

        let mut tail = Vec::new();
        limited.read_to_end(&mut tail).unwrap();
        assert_eq!(&tail, b"789");
        assert_eq!(limited.remaining(), 0);
        // Further reads report EOF.
        assert_eq!(limited.read(&mut first).unwrap(), 0);

        // Reset restores both position and remaining limit.
        limited.reset().unwrap();
        assert_eq!(limited.remaining(), 6);
        let mut restored = Vec::new();
        limited.read_to_end(&mut restored).unwrap();
        assert_eq!(&restored, b"456789");

        // Underlying stream still holds unread bytes beyond the limit.
        let mut inner = limited.into_inner();
        let mut rest = Vec::new();
        std::io::Read::read_to_end(&mut inner, &mut rest).unwrap();
        assert_eq!(&rest, b"abcdef");
    }

    #[test]
    fn limited_input_stream_skip_capped_at_remaining_and_eof() {
        let mut limited = LimitedInputStream::with_close_wrapped(Cursor::new(b"hello"), 10, false);
        assert!(!limited.close_wrapped_stream());
        assert_eq!(limited.skip(100).unwrap(), 5);
        assert_eq!(limited.remaining(), 5);
        assert_eq!(limited.skip(10).unwrap(), 0);
    }

    #[tokio::test]
    async fn async_limited_reader_caps_reads_and_skip() {
        let mut reader = AsyncLimitedReader::new(Cursor::new(b"abcdefghijklmnop".as_slice()), 10);
        assert_eq!(reader.remaining(), 10);

        let mut prefix = [0u8; 3];
        reader.read_exact(&mut prefix).await.unwrap();
        assert_eq!(&prefix, b"abc");
        assert_eq!(reader.remaining(), 7);

        assert_eq!(reader.skip(2).await.unwrap(), 2);
        assert_eq!(reader.remaining(), 5);

        let mut rest = Vec::new();
        reader.read_to_end(&mut rest).await.unwrap();
        assert_eq!(&rest, b"fghij");
        assert_eq!(reader.remaining(), 0);
    }

    #[tokio::test]
    async fn file_segment_managed_buffer_streams_in_bounded_chunks() {
        let mut tmp = NamedTempFile::new().unwrap();
        // Write 30 KiB pattern so a 4 KiB chunk size exercises multiple bounded reads.
        let total_size = 30 * 1024;
        let data: Vec<u8> = (0..total_size).map(|i| (i % 251) as u8).collect();
        tmp.write_all(&data).unwrap();
        tmp.flush().unwrap();

        let offset = 1234u64;
        let length = 18 * 1024 + 555;
        let expected = &data[offset as usize..(offset + length) as usize];

        let seg = FileSegmentManagedBuffer::with_chunk_size(tmp.path(), offset, length, 4096);
        assert_eq!(seg.size(), length);
        assert_eq!(seg.stream_chunk_size(), 4096);
        assert_eq!(seg.validate().unwrap(), total_size as u64);
        assert_eq!(seg.validate_async().await.unwrap(), total_size as u64);

        // Sync read_bytes and async read_bytes_async.
        assert_eq!(seg.read_bytes().unwrap().as_ref(), expected);
        assert_eq!(seg.read_bytes_async().await.unwrap().as_ref(), expected);

        // Sync LimitedInputStream.
        let mut sync_stream = seg.create_input_stream().unwrap();
        let mut from_sync_stream = Vec::new();
        sync_stream.read_to_end(&mut from_sync_stream).unwrap();
        assert_eq!(from_sync_stream, expected);

        // Async reader.
        let mut async_reader = seg.open_async_reader().await.unwrap();
        let mut from_async_reader = Vec::new();
        async_reader
            .read_to_end(&mut from_async_reader)
            .await
            .unwrap();
        assert_eq!(from_async_reader, expected);

        // Bounded futures::Stream verifies every yielded chunk <= stream_chunk_size.
        let mut chunk_stream = seg.open_stream().await.unwrap();
        let mut streamed = Vec::new();
        let mut chunk_count = 0usize;
        while let Some(chunk) = chunk_stream.next().await {
            let chunk = chunk.unwrap();
            assert!(!chunk.is_empty());
            assert!(chunk.len() <= 4096);
            streamed.extend_from_slice(&chunk);
            chunk_count += 1;
        }
        assert!(chunk_count >= 5);
        assert_eq!(streamed, expected);

        // Direct write_to streaming.
        let mut wire = Vec::new();
        let written = seg.write_to(&mut wire).await.unwrap();
        assert_eq!(written, length);
        assert_eq!(wire, expected);
    }

    #[tokio::test]
    async fn file_segment_rejects_eof_and_in_memory_limit_cleanly() {
        let mut tmp = NamedTempFile::new().unwrap();
        tmp.write_all(b"short-file").unwrap();
        tmp.flush().unwrap();

        // Out-of-bounds offset+length fails before writing anything to the sink.
        let oob = FileSegmentManagedBuffer::with_chunk_size(tmp.path(), 5, 20, 4096);
        let err = oob.validate().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
        assert!(err.to_string().contains("actual file length 10"));

        let mut wire = Vec::new();
        let write_err = oob.write_to(&mut wire).await.unwrap_err();
        assert_eq!(write_err.kind(), io::ErrorKind::UnexpectedEof);
        assert!(wire.is_empty());

        assert_eq!(
            oob.read_bytes().unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
        assert_eq!(
            oob.read_bytes_async().await.unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );

        // Offset past EOF rejected by create_input_stream & open_async_reader.
        let past_eof = FileSegmentManagedBuffer::with_chunk_size(tmp.path(), 100, 1, 4096);
        assert_eq!(
            past_eof.create_input_stream().unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
        assert_eq!(
            past_eof.open_async_reader().await.unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );

        // In-memory materialization enforces max_in_memory_bytes while streaming still works.
        let bounded = FileSegmentManagedBuffer::with_config(
            tmp.path(),
            0,
            10,
            FileSegmentConfig {
                stream_chunk_size: MIN_FILE_STREAM_CHUNK_SIZE,
                lazy_file_descriptor: true,
                max_in_memory_bytes: 4,
            },
        );
        assert_eq!(
            bounded.read_bytes().unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(
            bounded.read_bytes_async().await.unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        let mut streamed = Vec::new();
        assert_eq!(bounded.write_to(&mut streamed).await.unwrap(), 10);
        assert_eq!(&streamed, b"short-file");
    }

    #[tokio::test]
    async fn file_chunk_buffers_and_chunk_offsets_behave_like_celeborn() {
        let mut tmp = NamedTempFile::new().unwrap();
        tmp.write_all(b"AAAAABBBBBCCCCC").unwrap(); // 3 chunks of 5 bytes
        tmp.flush().unwrap();

        let conf = test_transport_conf();
        let meta = ReduceFileMeta::with_offsets(vec![0, 5, 10, 15]);
        let disk_info = DiskFileInfo::with_default_hdd(
            UserIdentifier::default(),
            FileMeta::Reduce(meta),
            tmp.path().to_string_lossy().to_string(),
        );

        let file_buffers = FileChunkBuffers::from_disk_file_info(&disk_info, &conf).unwrap();
        assert_eq!(file_buffers.num_chunks(), 3);

        // Full chunk fetch (offset=0, len=i32::MAX, matching StreamChunkSlice default).
        let c0 = file_buffers.chunk(0, 0, i32::MAX).unwrap();
        assert!(c0.is_file_segment());
        assert_eq!(c0.size(), 5);
        assert_eq!(c0.to_bytes().unwrap().as_ref(), b"AAAAA");

        // Sub-slice within chunk 1.
        let c1_sub = file_buffers.chunk(1, 2, 2).unwrap();
        assert_eq!(c1_sub.size(), 2);
        assert_eq!(c1_sub.to_bytes_async().await.unwrap().as_ref(), b"BB");

        // Clamped len past chunk boundary.
        let c2_clamped = file_buffers.chunk(2, 3, 100).unwrap();
        assert_eq!(c2_clamped.size(), 2);
        assert_eq!(c2_clamped.to_bytes().unwrap().as_ref(), b"CC");

        // Zero-length slice with valid offset < chunk_length.
        let c2_zero = file_buffers.chunk(2, 0, 0).unwrap();
        assert_eq!(c2_zero.size(), 0);
        assert!(c2_zero.to_bytes().unwrap().is_empty());

        // Error cases: negative index, index >= num_chunks, offset >= chunk_length, negative offset/len.
        assert!(matches!(
            file_buffers.chunk(-1, 0, 5),
            Err(BufferError::ChunkIndexOutOfBounds { .. })
        ));
        assert!(matches!(
            file_buffers.chunk(3, 0, 5),
            Err(BufferError::ChunkIndexOutOfBounds { .. })
        ));
        assert!(matches!(
            file_buffers.chunk(0, 5, 1),
            Err(BufferError::InvalidSlice { .. })
        ));
        assert!(matches!(
            file_buffers.chunk(0, -1, 1),
            Err(BufferError::InvalidSlice { .. })
        ));
        assert!(matches!(
            file_buffers.chunk(0, 0, -1),
            Err(BufferError::InvalidSlice { .. })
        ));

        // Non-reduce file info is rejected cleanly.
        let map_disk = DiskFileInfo::with_default_hdd(
            UserIdentifier::default(),
            FileMeta::Map(MapFileMeta::new(1024, 4)),
            tmp.path().to_string_lossy().to_string(),
        );
        assert!(matches!(
            FileChunkBuffers::from_disk_file_info(&map_disk, &conf),
            Err(BufferError::FileMeta(FileMetaError::NotReduceFileMeta))
        ));
    }

    #[tokio::test]
    async fn memory_chunk_buffers_zero_copy_single_and_multi_component() {
        let mut composite = CompositeBuffer::new();
        let part1 = Bytes::from_static(b"012345");
        let part2 = Bytes::from_static(b"6789AB");
        let part3 = Bytes::from_static(b"CDEF");
        composite.push(part1.clone());
        composite.push(part2.clone());
        composite.push(part3.clone());

        // Chunk 0: [0, 4) fits inside part1 -> ManagedBuffer::Netty (zero-copy)
        // Chunk 1: [4, 13) spans part1 + part2 + part3 -> ManagedBuffer::Composite (zero-copy)
        // Chunk 2: [13, 16) fits inside part3 -> ManagedBuffer::Netty (zero-copy)
        let meta = ReduceFileMeta::with_offsets(vec![0, 4, 13, 16]);
        let mem_info = MemoryFileInfo::with_buffer(
            UserIdentifier::default(),
            true,
            FileMeta::Reduce(meta),
            composite,
        );

        let chunk_buffers =
            ChunkBuffers::from_file_info(&FileInfo::Memory(mem_info), &test_transport_conf())
                .unwrap();
        assert!(chunk_buffers.is_memory());
        assert!(!chunk_buffers.is_file());
        assert_eq!(chunk_buffers.num_chunks(), 3);

        let c0 = chunk_buffers.chunk(0, 0, i32::MAX).unwrap();
        assert!(matches!(c0, ManagedBuffer::Netty(_)));
        assert_eq!(c0.as_slice(), Some(b"0123".as_slice()));
        assert_eq!(c0.as_slice().unwrap().as_ptr(), part1.as_ptr());

        let c1 = chunk_buffers.chunk(1, 0, i32::MAX).unwrap();
        assert!(matches!(c1, ManagedBuffer::Composite(_)));
        assert_eq!(c1.size(), 9);
        assert_eq!(c1.to_bytes().unwrap().as_ref(), b"456789ABC");

        // Verify sync reader, async reader, and write_to on multi-component ManagedBuffer::Composite.
        let mut sync_read = Vec::new();
        c1.create_input_stream()
            .unwrap()
            .read_to_end(&mut sync_read)
            .unwrap();
        assert_eq!(sync_read, b"456789ABC");

        let mut async_read = Vec::new();
        c1.open_async_reader()
            .await
            .unwrap()
            .read_to_end(&mut async_read)
            .await
            .unwrap();
        assert_eq!(async_read, b"456789ABC");

        let mut wire = Vec::new();
        assert_eq!(c1.write_to(&mut wire).await.unwrap(), 9);
        assert_eq!(wire, b"456789ABC");

        let c2 = chunk_buffers.chunk(2, 1, 2).unwrap();
        assert_eq!(c2.as_slice(), Some(b"EF".as_slice()));
    }

    #[test]
    fn empty_reduce_meta_produces_zero_chunks() {
        let meta = ReduceFileMeta::with_offsets(vec![0]);
        let offsets = ChunkOffsets::from_reduce_file_meta(&meta);
        assert_eq!(offsets.num_chunks(), 0);
        assert_eq!(offsets.offsets(), &[0]);
        assert!(matches!(
            offsets.get_chunk_offset_length(0, 0, 10),
            Err(BufferError::ChunkIndexOutOfBounds {
                chunk_index: 0,
                num_chunks: 0
            })
        ));

        // Non-monotonic offsets rejected safely.
        let bad = ChunkOffsets::from_offsets(vec![10, 5]);
        assert!(matches!(
            bad.get_chunk_offset_length(0, 0, 1),
            Err(BufferError::InvalidChunkOffsets { .. })
        ));
    }

    #[tokio::test]
    async fn file_segment_config_from_transport_conf_and_next_chunk_stream() {
        let conf = CelebornConf::new();
        conf.set("celeborn.ssl.fetch.maxEncryptedBlockSize", "1024")
            .unwrap(); // clamped up to MIN_FILE_STREAM_CHUNK_SIZE
        conf.set("celeborn.fetch.io.lazyFD", "false").unwrap();
        conf.set("celeborn.fetch.io.maxFrameSize", "16m").unwrap();
        let tc = TransportConf::new(transport_module::FETCH_MODULE, conf);

        let cfg = FileSegmentConfig::from_transport_conf(&tc);
        assert_eq!(cfg.stream_chunk_size, MIN_FILE_STREAM_CHUNK_SIZE);
        assert!(!cfg.lazy_file_descriptor);
        assert_eq!(cfg.max_in_memory_bytes, 16 * 1024 * 1024);

        let mut tmp = NamedTempFile::new().unwrap();
        let data: Vec<u8> = (0..10_000).map(|i| (i % 199) as u8).collect();
        tmp.write_all(&data).unwrap();
        tmp.flush().unwrap();

        let seg = FileSegmentManagedBuffer::new(&tc, tmp.path(), 500, 9_000);
        assert!(!seg.lazy_file_descriptor());
        assert_eq!(seg.stream_chunk_size(), MIN_FILE_STREAM_CHUNK_SIZE);

        let mut stream = seg.open_stream().await.unwrap();
        let mut collected = Vec::new();
        while let Some(chunk) = stream.next_chunk().await.unwrap() {
            assert!(chunk.len() <= MIN_FILE_STREAM_CHUNK_SIZE);
            collected.extend_from_slice(&chunk);
        }
        assert_eq!(stream.remaining(), 0);
        assert_eq!(collected, &data[500..9_500]);

        // Zero-length segment at exact EOF is valid.
        let at_eof = FileSegmentManagedBuffer::new(&tc, tmp.path(), 10_000, 0);
        assert_eq!(at_eof.validate().unwrap(), 10_000);
        assert!(at_eof.read_bytes().unwrap().is_empty());
        let mut sink = Vec::new();
        assert_eq!(at_eof.write_to(&mut sink).await.unwrap(), 0);
        assert!(sink.is_empty());
    }

    #[tokio::test]
    async fn composite_reader_small_reads_and_buffer_error_conversions() {
        let mut composite = CompositeBuffer::new();
        composite.push(Bytes::from_static(b"ab"));
        composite.push(Bytes::from_static(b"cde"));
        composite.push(Bytes::from_static(b"fghi"));

        // Sync 2-byte reads across component boundaries.
        let mut sync_reader = CompositeReader::new(composite.clone());
        assert_eq!(sync_reader.remaining(), 9);
        let mut sync_collected = Vec::new();
        let mut scratch = [0u8; 2];
        loop {
            let n = std::io::Read::read(&mut sync_reader, &mut scratch).unwrap();
            if n == 0 {
                break;
            }
            sync_collected.extend_from_slice(&scratch[..n]);
        }
        assert_eq!(sync_reader.remaining(), 0);
        assert_eq!(sync_collected, b"abcdefghi");

        // Async 2-byte reads across component boundaries.
        let mut async_reader = CompositeReader::new(composite);
        let mut async_collected = Vec::new();
        loop {
            let n = tokio::io::AsyncReadExt::read(&mut async_reader, &mut scratch)
                .await
                .unwrap();
            if n == 0 {
                break;
            }
            async_collected.extend_from_slice(&scratch[..n]);
        }
        assert_eq!(async_collected, b"abcdefghi");

        // Error conversions.
        let io_err: io::Error = BufferError::SizeLimitExceeded {
            length: 100,
            max_bytes: 10,
        }
        .into();
        assert_eq!(io_err.kind(), io::ErrorKind::InvalidData);

        let ce: CelebornError = BufferError::ChunkIndexOutOfBounds {
            chunk_index: 5,
            num_chunks: 2,
        }
        .into();
        assert!(ce.to_string().contains("out of bounds"));
    }
}
