//! Local, HDFS, and S3 [`PartitionDataReader`] implementations for map-partition streaming.
//!
//! Mirrors Apache Celeborn 0.7.0 worker storage partition readers under `#![forbid(unsafe_code)]`:
//! - [`PartitionDataReader`]: common trait mirroring
//!   `org.apache.celeborn.service.deploy.worker.storage.PartitionDataReader`, including the
//!   default [`PartitionDataReader::read_buffer`] implementation that validates the 16-byte
//!   big-endian map-partition record header and checks file integrity before appending to the
//!   destination read buffer.
//! - [`LocalPartitionDataReader`]: local disk reader mirroring `LocalPartitionDataReader.java`,
//!   using positional file reads (`pread` on Unix) so multiple stream readers can safely share
//!   opened `Arc<File>` handles without mutating a shared kernel cursor.
//! - [`DfsPartitionDataReader`]: remote storage reader mirroring `DfsPartitionDataReader.java`,
//!   supporting both HDFS via `hdfs-native` ([`HdfsPartitionFile`]) and S3/OSS via ranged HTTP
//!   `GET` reads ([`S3PartitionFile`]), plus an extensible [`RemotePartitionFile`] trait for
//!   custom backends and deterministic testing.

use std::fmt;
use std::fs::File;
use std::io;
use std::sync::{Arc, OnceLock};
use std::thread;

use byteorder::{BigEndian, ByteOrder};
use bytes::{Bytes, BytesMut};
use celeborn_common::error::{CelebornError, Result};
use celeborn_common::utils::{FileChannelUtils, Utils, BATCH_HEADER_SIZE};
use celeborn_proto::domain::StorageType;
use celeborn_proto::file_meta::DiskFileInfo;
use celeborn_storage::remote::{HdfsClient, HdfsFileReader, RemoteStorageResult, S3Client};
use celeborn_storage::tier_writer::TierStorageManager;
use futures::future::BoxFuture;
use tracing::error;

/// Default byte length of a map-partition record header (`[subPartitionId, attemptId, batchId, length]`,
/// big-endian).
pub const HEADER_BUFFER_SIZE: usize = BATCH_HEADER_SIZE;

/// Byte offset of the big-endian `i32` payload length field inside the 16-byte record header.
pub const HEADER_LENGTH_OFFSET: usize = 12;

/// Byte size of one map-partition region index entry (`[dataOffset: i64 BE, length: i64 BE]`).
pub const INDEX_ENTRY_SIZE: usize = 16;

// ---------------------------------------------------------------------------
// Internal Helpers
// ---------------------------------------------------------------------------

/// Computes the index buffer byte size for `[start_partition_index, end_partition_index]`,
/// matching `16 * (endPartitionIndex - startPartitionIndex + 1)` in `MapPartitionDataReader`.
pub fn index_buffer_size_for_range(
    start_partition_index: i32,
    end_partition_index: i32,
) -> Result<usize> {
    if start_partition_index < 0 || end_partition_index < start_partition_index {
        return Err(CelebornError::invalid_config(format!(
            "invalid subpartition range [{start_partition_index}, {end_partition_index}]"
        )));
    }
    let count = (i64::from(end_partition_index) - i64::from(start_partition_index) + 1) as u64;
    let bytes = count.checked_mul(INDEX_ENTRY_SIZE as u64).ok_or_else(|| {
        CelebornError::invalid_config(format!(
            "index buffer size overflow for range [{start_partition_index}, {end_partition_index}]"
        ))
    })?;
    usize::try_from(bytes).map_err(|_| {
        CelebornError::invalid_config(format!(
            "index buffer size {bytes} exceeds addressable memory"
        ))
    })
}

/// Validates that `length` bytes remain in `file_path` starting at `current_pos`, matching
/// `Utils.checkFileIntegrity(fileSize - pos, length, filePath)`.
fn check_file_integrity_u64(
    file_size: u64,
    current_pos: u64,
    length: usize,
    file_path: &str,
) -> Result<()> {
    let length_i32 = i32::try_from(length).map_err(|_| {
        error!(
            file_path = %file_path,
            wanted = length,
            "Requested read length exceeds i32::MAX"
        );
        CelebornError::file_corrupted(format!("File is corrupted {file_path}"))
    })?;

    let remaining_u64 = match file_size.checked_sub(current_pos) {
        Some(rem) => rem,
        None => {
            return Utils::check_file_integrity(-1, length_i32, file_path);
        }
    };

    if remaining_u64 < length as u64 {
        let remaining_i64 = i64::try_from(remaining_u64).unwrap_or(i64::MAX);
        return Utils::check_file_integrity(remaining_i64, length_i32, file_path);
    }

    Ok(())
}

/// Persistent multi-thread Tokio runtime fallback for synchronous `DfsPartitionDataReader` calls.
fn shared_remote_runtime() -> Result<&'static tokio::runtime::Runtime> {
    static REMOTE_RUNTIME: OnceLock<std::result::Result<tokio::runtime::Runtime, String>> =
        OnceLock::new();
    match REMOTE_RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("celeborn-fetch-remote-io")
            .enable_all()
            .build()
            .map_err(|e| e.to_string())
    }) {
        Ok(rt) => Ok(rt),
        Err(msg) => Err(CelebornError::celeborn_io(format!(
            "failed to initialize persistent remote fetch Tokio runtime: {msg}"
        ))),
    }
}

/// Resolves a multi-thread Tokio runtime handle suitable for running remote storage futures
/// without deadlocking a caller's `current_thread` runtime.
fn resolve_remote_runtime_handle(
    handle: Option<&tokio::runtime::Handle>,
) -> Result<tokio::runtime::Handle> {
    if let Some(h) =
        handle.filter(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread)
    {
        return Ok(h.clone());
    }
    if let Ok(h) = tokio::runtime::Handle::try_current() {
        if h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread {
            return Ok(h);
        }
    }
    Ok(shared_remote_runtime()?.handle().clone())
}

/// Executes an async remote storage operation from synchronous code without panicking or
/// deadlocking whether the caller runs on a plain OS thread, a multi-thread Tokio runtime,
/// or a current-thread Tokio runtime.
fn block_on_remote<F, T>(handle: Option<&tokio::runtime::Handle>, fut: F) -> Result<T>
where
    F: std::future::Future<Output = Result<T>> + Send,
    T: Send,
{
    let target_handle = resolve_remote_runtime_handle(handle)?;
    let execute = move || target_handle.block_on(fut);

    if tokio::runtime::Handle::try_current().is_ok() {
        return thread::scope(|scope| {
            scope.spawn(execute).join().map_err(|_| {
                CelebornError::celeborn_io("remote partition reader async bridge thread panicked")
            })?
        });
    }

    execute()
}

/// Reads exactly `dst.len()` bytes from `file` starting at `offset` without mutating the
/// shared OS file cursor on Unix.
#[cfg(unix)]
fn read_exact_at_file(
    file: &File,
    mut offset: u64,
    mut dst: &mut [u8],
    file_path: &str,
) -> Result<()> {
    use std::os::unix::fs::FileExt;

    while !dst.is_empty() {
        match file.read_at(dst, offset) {
            Ok(0) => {
                error!(
                    file_path = %file_path,
                    offset,
                    remaining = dst.len(),
                    "Unexpected EOF while reading local partition file"
                );
                return Err(CelebornError::file_corrupted(format!(
                    "File is corrupted {file_path}"
                )));
            }
            Ok(n) => {
                offset = offset.checked_add(n as u64).ok_or_else(|| {
                    CelebornError::file_corrupted(format!("File is corrupted {file_path}"))
                })?;
                dst = &mut dst[n..];
            }
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(CelebornError::Io(err)),
        }
    }
    Ok(())
}

/// Portable non-Unix fallback using `Seek + Read` on a cloned handle or synchronized file.
#[cfg(not(unix))]
fn read_exact_at_file(file: &File, offset: u64, mut dst: &mut [u8], file_path: &str) -> Result<()> {
    use std::io::{Read, Seek, SeekFrom};

    let mut handle = file.try_clone()?;
    handle.seek(SeekFrom::Start(offset))?;
    while !dst.is_empty() {
        match handle.read(dst) {
            Ok(0) => {
                error!(
                    file_path = %file_path,
                    offset,
                    remaining = dst.len(),
                    "Unexpected EOF while reading local partition file"
                );
                return Err(CelebornError::file_corrupted(format!(
                    "File is corrupted {file_path}"
                )));
            }
            Ok(n) => {
                dst = &mut dst[n..];
            }
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(CelebornError::Io(err)),
        }
    }
    Ok(())
}

/// Reads exactly `length` bytes from a [`RemotePartitionFile`] starting at `start_offset`,
/// handling short reads and detecting premature EOF as [`CelebornError::FileCorrupted`].
async fn read_exact_remote_range(
    file: &dyn RemotePartitionFile,
    start_offset: u64,
    length: usize,
    file_path: &str,
    mut on_chunk: impl FnMut(&[u8]),
) -> Result<()> {
    let mut remaining = length;
    let mut cursor = start_offset;
    while remaining > 0 {
        let chunk = file.read_range(cursor, remaining).await?;
        if chunk.is_empty() {
            error!(
                file_path = %file_path,
                offset = cursor,
                remaining,
                "Unexpected EOF while reading remote partition file"
            );
            return Err(CelebornError::file_corrupted(format!(
                "File is corrupted {file_path}"
            )));
        }
        let take = chunk.len().min(remaining);
        on_chunk(&chunk[..take]);
        cursor = cursor.checked_add(take as u64).ok_or_else(|| {
            CelebornError::file_corrupted(format!("File is corrupted {file_path}"))
        })?;
        remaining -= take;
    }
    Ok(())
}

/// Validates a big-endian map record header and returns its payload length (`buffer_length`),
/// verifying that `current_len + header.len() + buffer_length <= buffer_capacity` so pooled
/// read buffers never silently reallocate beyond their accounted capacity.
fn validate_header_buffer_length(
    header: &[u8],
    current_len: usize,
    buffer_capacity: usize,
    file_path: &str,
) -> Result<usize> {
    if header.len() < HEADER_BUFFER_SIZE {
        error!(
            file_path = %file_path,
            header_len = header.len(),
            "Header buffer too short to contain 16-byte record header"
        );
        return Err(CelebornError::file_corrupted(format!(
            "File {file_path} is corrupted"
        )));
    }
    let buffer_length =
        BigEndian::read_i32(&header[HEADER_LENGTH_OFFSET..HEADER_LENGTH_OFFSET + 4]);
    let required_len = if buffer_length > 0 {
        current_len
            .checked_add(header.len())
            .and_then(|n| n.checked_add(buffer_length as usize))
    } else {
        None
    };
    if required_len.is_none_or(|n| n > buffer_capacity) {
        error!(
            file_path = %file_path,
            buffer_length,
            current_len,
            header_len = header.len(),
            buffer_capacity,
            "Incorrect buffer header, buffer length: {buffer_length}."
        );
        return Err(CelebornError::file_corrupted(format!(
            "File {file_path} is corrupted"
        )));
    }
    Ok(buffer_length as usize)
}

// ---------------------------------------------------------------------------
// PartitionDataReader Trait
// ---------------------------------------------------------------------------

/// Abstraction for reading map-partition data and index files across local disk and remote DFS
/// backends (HDFS, S3, OSS).
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.storage.PartitionDataReader`.
pub trait PartitionDataReader: Send {
    /// Returns the associated [`DiskFileInfo`].
    fn file_info(&self) -> &Arc<DiskFileInfo>;

    /// Returns the total byte length of the partition data file (`getDataFileSize`).
    fn data_file_size(&self) -> u64;

    /// Returns the total byte length of the partition index file (`getIndexFileSize`).
    fn index_file_size(&self) -> u64;

    /// Returns the current byte position in the data file (`position()`).
    fn position(&self) -> Result<u64>;

    /// Seeks the data file reader to `target_position` (`position(long)`).
    fn set_position(&mut self, target_position: u64) -> Result<()>;

    /// Seeks the index file to `target_position` and reads `index_buffer_capacity()` bytes into
    /// the internal index buffer, returning the populated slice.
    fn read_index_buffer(&mut self, target_position: u64) -> Result<&[u8]>;

    /// Returns the most recently read index buffer bytes.
    fn index_buffer(&self) -> &[u8];

    /// Returns the configured byte capacity of the internal index buffer.
    fn index_buffer_capacity(&self) -> usize {
        self.index_buffer().len()
    }

    /// Reads `header_size` bytes from the current data file position into the internal header
    /// buffer, returning the populated slice.
    fn read_header_buffer(&mut self, header_size: usize) -> Result<&[u8]>;

    /// Returns the most recently read header buffer bytes.
    fn header_buffer(&self) -> &[u8];

    /// Returns the configured byte capacity of the internal header buffer (default 16 bytes).
    fn header_buffer_capacity(&self) -> usize;

    /// Reads `length` payload bytes from the current data file position into `buf`, validating
    /// file integrity against `file_size` and `file_path`.
    fn read_buffer_into_read_buffer(
        &mut self,
        buf: &mut BytesMut,
        file_size: u64,
        length: usize,
        file_path: &str,
    ) -> Result<()>;

    /// Seeks to `data_consuming_offset`, reads and validates the 16-byte big-endian record
    /// header, appends both header and payload bytes into `buffer`, and returns total bytes read
    /// (`header_size + buffer_length`).
    ///
    /// Mirrors `PartitionDataReader.readBuffer(ByteBuf, long)`.
    fn read_buffer(&mut self, buffer: &mut BytesMut, data_consuming_offset: u64) -> Result<usize> {
        self.set_position(data_consuming_offset)?;
        let header_size = self.header_buffer_capacity();
        let file_path = self.file_info().file_path().to_string();
        let data_file_size = self.data_file_size();
        let buffer_capacity = buffer.capacity();

        if header_size < HEADER_BUFFER_SIZE {
            return Err(CelebornError::file_corrupted(format!(
                "File {file_path} is corrupted"
            )));
        }

        // Fast path for the standard 16-byte header avoids any heap allocation.
        if header_size == HEADER_BUFFER_SIZE {
            let old_len = buffer.len();
            let mut header_copy = [0u8; HEADER_BUFFER_SIZE];
            let buffer_length = {
                let header = self.read_header_buffer(header_size)?;
                let len =
                    validate_header_buffer_length(header, old_len, buffer_capacity, &file_path)?;
                header_copy.copy_from_slice(header);
                len
            };
            buffer.extend_from_slice(&header_copy);
            if let Err(err) =
                self.read_buffer_into_read_buffer(buffer, data_file_size, buffer_length, &file_path)
            {
                buffer.truncate(old_len);
                return Err(err);
            }
            header_size.checked_add(buffer_length).ok_or_else(|| {
                CelebornError::file_corrupted(format!("File {file_path} is corrupted"))
            })
        } else {
            let old_len = buffer.len();
            let (buffer_length, header_copy) = {
                let header = self.read_header_buffer(header_size)?;
                let len =
                    validate_header_buffer_length(header, old_len, buffer_capacity, &file_path)?;
                (len, header.to_vec())
            };
            buffer.extend_from_slice(&header_copy);
            if let Err(err) =
                self.read_buffer_into_read_buffer(buffer, data_file_size, buffer_length, &file_path)
            {
                buffer.truncate(old_len);
                return Err(err);
            }
            header_size.checked_add(buffer_length).ok_or_else(|| {
                CelebornError::file_corrupted(format!("File {file_path} is corrupted"))
            })
        }
    }

    /// Returns the number of 16-byte `(offset, length)` entries held in the index buffer.
    fn num_index_entries(&self) -> usize {
        self.index_buffer().len() / INDEX_ENTRY_SIZE
    }

    /// Decodes the big-endian `(data_offset, remaining_bytes)` entry at `entry_index` from the
    /// currently populated index buffer.
    fn index_entry(&self, entry_index: usize) -> Result<(i64, i64)> {
        let buf = self.index_buffer();
        let byte_offset = entry_index.checked_mul(INDEX_ENTRY_SIZE).ok_or_else(|| {
            CelebornError::file_corrupted(format!(
                "File {} is corrupted",
                self.file_info().index_path()
            ))
        })?;
        let end = byte_offset.checked_add(INDEX_ENTRY_SIZE).ok_or_else(|| {
            CelebornError::file_corrupted(format!(
                "File {} is corrupted",
                self.file_info().index_path()
            ))
        })?;
        if end > buf.len() {
            return Err(CelebornError::file_corrupted(format!(
                "Index entry {entry_index} out of bounds (index buffer len={}) for {}",
                buf.len(),
                self.file_info().index_path()
            )));
        }
        let data_offset = BigEndian::read_i64(&buf[byte_offset..byte_offset + 8]);
        let remaining_bytes = BigEndian::read_i64(&buf[byte_offset + 8..end]);
        Ok((data_offset, remaining_bytes))
    }
}

// ---------------------------------------------------------------------------
// LocalPartitionDataReader
// ---------------------------------------------------------------------------

/// Local filesystem implementation of [`PartitionDataReader`].
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.storage.LocalPartitionDataReader`.
/// Uses positional reads on shared `Arc<File>` handles so multiple readers targeting the same
/// partition file can read concurrently without interfering with each other's file offset.
pub struct LocalPartitionDataReader {
    file_info: Arc<DiskFileInfo>,
    index_path: String,
    data_file: Arc<File>,
    index_file: Arc<File>,
    data_file_size: u64,
    index_file_size: u64,
    data_position: u64,
    header_buffer: Vec<u8>,
    header_valid_len: usize,
    index_buffer: Vec<u8>,
}

impl fmt::Debug for LocalPartitionDataReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalPartitionDataReader")
            .field("file_path", &self.file_info.file_path())
            .field("index_path", &self.index_path)
            .field("data_file_size", &self.data_file_size)
            .field("index_file_size", &self.index_file_size)
            .field("data_position", &self.data_position)
            .field("header_buffer_capacity", &self.header_buffer.len())
            .field("index_buffer_capacity", &self.index_buffer.len())
            .finish()
    }
}

impl LocalPartitionDataReader {
    /// Creates a [`LocalPartitionDataReader`] from pre-opened `Arc<File>` handles, querying
    /// their sizes via filesystem metadata.
    pub fn new(
        file_info: Arc<DiskFileInfo>,
        data_file: Arc<File>,
        index_file: Arc<File>,
        header_buffer_size: usize,
        index_buffer_size: usize,
    ) -> Result<Self> {
        let data_file_size = data_file.metadata()?.len();
        let index_file_size = index_file.metadata()?.len();
        let index_path = file_info.index_path();
        Ok(Self {
            file_info,
            index_path,
            data_file,
            index_file,
            data_file_size,
            index_file_size,
            data_position: 0,
            header_buffer: vec![0u8; header_buffer_size],
            header_valid_len: 0,
            index_buffer: vec![0u8; index_buffer_size],
        })
    }

    /// Creates a [`LocalPartitionDataReader`] from pre-opened `Arc<File>` handles sized for
    /// subpartition range `[start_partition_index, end_partition_index]` and the standard
    /// 16-byte record header.
    pub fn with_files_for_subpartitions(
        file_info: Arc<DiskFileInfo>,
        data_file: Arc<File>,
        index_file: Arc<File>,
        start_partition_index: i32,
        end_partition_index: i32,
    ) -> Result<Self> {
        let index_buffer_size =
            index_buffer_size_for_range(start_partition_index, end_partition_index)?;
        Self::new(
            file_info,
            data_file,
            index_file,
            HEADER_BUFFER_SIZE,
            index_buffer_size,
        )
    }

    /// Opens the local data and index files referenced by `file_info` and constructs a
    /// [`LocalPartitionDataReader`].
    pub fn open(
        file_info: Arc<DiskFileInfo>,
        header_buffer_size: usize,
        index_buffer_size: usize,
    ) -> Result<Self> {
        let data_file = Arc::new(FileChannelUtils::open_readable_file(file_info.file_path())?);
        let index_file = Arc::new(FileChannelUtils::open_readable_file(
            file_info.index_path(),
        )?);
        Self::new(
            file_info,
            data_file,
            index_file,
            header_buffer_size,
            index_buffer_size,
        )
    }

    /// Opens the local data and index files referenced by `file_info` for subpartition range
    /// `[start_partition_index, end_partition_index]`.
    pub fn open_for_subpartitions(
        file_info: Arc<DiskFileInfo>,
        start_partition_index: i32,
        end_partition_index: i32,
    ) -> Result<Self> {
        let index_buffer_size =
            index_buffer_size_for_range(start_partition_index, end_partition_index)?;
        Self::open(file_info, HEADER_BUFFER_SIZE, index_buffer_size)
    }

    /// Returns a clone of the shared data [`File`] handle.
    #[inline]
    pub fn data_file(&self) -> &Arc<File> {
        &self.data_file
    }

    /// Returns a clone of the shared index [`File`] handle.
    #[inline]
    pub fn index_file(&self) -> &Arc<File> {
        &self.index_file
    }
}

impl PartitionDataReader for LocalPartitionDataReader {
    #[inline]
    fn file_info(&self) -> &Arc<DiskFileInfo> {
        &self.file_info
    }

    #[inline]
    fn data_file_size(&self) -> u64 {
        self.data_file_size
    }

    #[inline]
    fn index_file_size(&self) -> u64 {
        self.index_file_size
    }

    #[inline]
    fn position(&self) -> Result<u64> {
        Ok(self.data_position)
    }

    #[inline]
    fn set_position(&mut self, target_position: u64) -> Result<()> {
        self.data_position = target_position;
        Ok(())
    }

    fn read_index_buffer(&mut self, target_position: u64) -> Result<&[u8]> {
        let len = self.index_buffer.len();
        check_file_integrity_u64(self.index_file_size, target_position, len, &self.index_path)?;
        if len > 0 {
            read_exact_at_file(
                &self.index_file,
                target_position,
                &mut self.index_buffer[..len],
                &self.index_path,
            )?;
        }
        Ok(&self.index_buffer[..len])
    }

    #[inline]
    fn index_buffer(&self) -> &[u8] {
        &self.index_buffer
    }

    fn read_header_buffer(&mut self, header_size: usize) -> Result<&[u8]> {
        if header_size > self.header_buffer.len() {
            return Err(CelebornError::invalid_config(format!(
                "requested header_size {header_size} exceeds header buffer capacity {}",
                self.header_buffer.len()
            )));
        }
        let file_path = self.file_info.file_path();
        check_file_integrity_u64(
            self.data_file_size,
            self.data_position,
            header_size,
            file_path,
        )?;
        if header_size > 0 {
            read_exact_at_file(
                &self.data_file,
                self.data_position,
                &mut self.header_buffer[..header_size],
                file_path,
            )?;
            self.data_position = self
                .data_position
                .checked_add(header_size as u64)
                .ok_or_else(|| {
                    CelebornError::file_corrupted(format!("File is corrupted {file_path}"))
                })?;
        }
        self.header_valid_len = header_size;
        Ok(&self.header_buffer[..header_size])
    }

    #[inline]
    fn header_buffer(&self) -> &[u8] {
        &self.header_buffer[..self.header_valid_len]
    }

    #[inline]
    fn header_buffer_capacity(&self) -> usize {
        self.header_buffer.len()
    }

    fn read_buffer_into_read_buffer(
        &mut self,
        buf: &mut BytesMut,
        file_size: u64,
        length: usize,
        file_path: &str,
    ) -> Result<()> {
        check_file_integrity_u64(file_size, self.data_position, length, file_path)?;
        if length == 0 {
            return Ok(());
        }
        let old_len = buf.len();
        let new_len = old_len.checked_add(length).ok_or_else(|| {
            CelebornError::file_corrupted(format!("File is corrupted {file_path}"))
        })?;
        buf.resize(new_len, 0);
        if let Err(err) = read_exact_at_file(
            &self.data_file,
            self.data_position,
            &mut buf[old_len..new_len],
            file_path,
        ) {
            buf.truncate(old_len);
            return Err(err);
        }
        self.data_position = self
            .data_position
            .checked_add(length as u64)
            .ok_or_else(|| {
                CelebornError::file_corrupted(format!("File is corrupted {file_path}"))
            })?;
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// RemotePartitionFile Abstraction (HDFS via hdfs-native & S3/OSS Range Reads)
// ---------------------------------------------------------------------------

/// Async random-access handle to a single remote partition data or index file.
///
/// Implementations are safe to share across multiple [`DfsPartitionDataReader`] instances via
/// `Arc<dyn RemotePartitionFile>` because [`Self::read_range`] is purely positional.
pub trait RemotePartitionFile: Send + Sync {
    /// Returns the path or URI of this remote file.
    fn path(&self) -> &str;

    /// Returns the total byte length of this remote file.
    fn file_length(&self) -> u64;

    /// Reads up to `len` bytes starting at `offset` without mutating any shared cursor.
    fn read_range<'a>(
        &'a self,
        offset: u64,
        len: usize,
    ) -> BoxFuture<'a, RemoteStorageResult<Bytes>>;
}

/// HDFS-backed [`RemotePartitionFile`] wrapping `celeborn-storage`'s safe `hdfs-native`
/// [`HdfsFileReader`].
#[derive(Clone, Debug)]
pub struct HdfsPartitionFile {
    reader: Arc<HdfsFileReader>,
}

impl HdfsPartitionFile {
    /// Opens an HDFS file via [`HdfsClient::open_reader`] (retrieving block locations and
    /// file length in one round-trip).
    pub async fn open(client: &HdfsClient, path: &str) -> RemoteStorageResult<Self> {
        let reader = client.open_reader(path).await?;
        Ok(Self {
            reader: Arc::new(reader),
        })
    }

    /// Wraps an already-opened [`HdfsFileReader`].
    pub fn from_reader(reader: Arc<HdfsFileReader>) -> Self {
        Self { reader }
    }

    /// Returns the underlying [`HdfsFileReader`].
    #[inline]
    pub fn reader(&self) -> &Arc<HdfsFileReader> {
        &self.reader
    }
}

impl RemotePartitionFile for HdfsPartitionFile {
    #[inline]
    fn path(&self) -> &str {
        self.reader.path()
    }

    #[inline]
    fn file_length(&self) -> u64 {
        self.reader.file_length()
    }

    fn read_range<'a>(
        &'a self,
        offset: u64,
        len: usize,
    ) -> BoxFuture<'a, RemoteStorageResult<Bytes>> {
        Box::pin(async move { self.reader.read_at(offset, len).await })
    }
}

/// S3/OSS-backed [`RemotePartitionFile`] performing stateless HTTP `Range` `GET` reads via
/// [`S3Client`].
#[derive(Clone, Debug)]
pub struct S3PartitionFile {
    client: S3Client,
    path: String,
    file_length: u64,
}

impl S3PartitionFile {
    /// Queries object metadata via `HEAD` and constructs an [`S3PartitionFile`].
    pub async fn open(client: S3Client, path: impl Into<String>) -> RemoteStorageResult<Self> {
        let path = path.into();
        let meta = client.head_object(&path).await?;
        Ok(Self {
            client,
            path,
            file_length: meta.size,
        })
    }

    /// Constructs an [`S3PartitionFile`] with a pre-known `file_length` (skipping a `HEAD` RPC).
    pub fn with_length(client: S3Client, path: impl Into<String>, file_length: u64) -> Self {
        Self {
            client,
            path: path.into(),
            file_length,
        }
    }

    /// Returns the underlying [`S3Client`].
    #[inline]
    pub fn client(&self) -> &S3Client {
        &self.client
    }
}

impl RemotePartitionFile for S3PartitionFile {
    #[inline]
    fn path(&self) -> &str {
        &self.path
    }

    #[inline]
    fn file_length(&self) -> u64 {
        self.file_length
    }

    fn read_range<'a>(
        &'a self,
        offset: u64,
        len: usize,
    ) -> BoxFuture<'a, RemoteStorageResult<Bytes>> {
        Box::pin(async move {
            self.client
                .get_object_range(&self.path, offset, len as u64)
                .await
        })
    }
}

/// Registry of configured remote storage clients (HDFS, S3, OSS) used to open
/// [`DfsPartitionDataReader`] streams for a given [`DiskFileInfo`].
#[derive(Clone, Default)]
pub struct RemotePartitionClients {
    pub hdfs: Option<Arc<HdfsClient>>,
    pub s3: Option<Arc<S3Client>>,
    pub oss: Option<Arc<S3Client>>,
    pub runtime_handle: Option<tokio::runtime::Handle>,
}

impl fmt::Debug for RemotePartitionClients {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemotePartitionClients")
            .field("has_hdfs", &self.hdfs.is_some())
            .field("has_s3", &self.s3.is_some())
            .field("has_oss", &self.oss.is_some())
            .field("has_runtime_handle", &self.runtime_handle.is_some())
            .finish()
    }
}

impl RemotePartitionClients {
    /// Creates an empty [`RemotePartitionClients`] container.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the HDFS client.
    pub fn with_hdfs(mut self, client: Arc<HdfsClient>) -> Self {
        self.hdfs = Some(client);
        self
    }

    /// Sets the S3 client.
    pub fn with_s3(mut self, client: Arc<S3Client>) -> Self {
        self.s3 = Some(client);
        self
    }

    /// Sets the OSS (S3-compatible) client.
    pub fn with_oss(mut self, client: Arc<S3Client>) -> Self {
        self.oss = Some(client);
        self
    }

    /// Sets an explicit Tokio runtime handle for synchronous bridging.
    pub fn with_runtime_handle(mut self, handle: tokio::runtime::Handle) -> Self {
        self.runtime_handle = Some(handle);
        self
    }

    /// Extracts configured HDFS, S3, and OSS clients from a [`TierStorageManager`]
    /// (such as `celeborn_storage::storage_manager::StorageManager`).
    pub fn from_tier_storage_manager(
        storage_manager: &dyn TierStorageManager,
        runtime_handle: Option<tokio::runtime::Handle>,
    ) -> Self {
        let hdfs = storage_manager
            .dfs_file_system(StorageType::Hdfs)
            .and_then(|fs| fs.hdfs_client());
        let s3 = storage_manager
            .dfs_file_system(StorageType::S3)
            .and_then(|fs| fs.s3_client())
            .or_else(|| storage_manager.s3_multipart_upload_shared_state());
        let oss = storage_manager
            .dfs_file_system(StorageType::Oss)
            .and_then(|fs| fs.s3_client());
        Self {
            hdfs,
            s3,
            oss,
            runtime_handle,
        }
    }

    /// Opens the remote `(data_file, index_file)` pair for `file_info` asynchronously,
    /// dispatching on `file_info.storage_type()` (`HDFS`, `S3`, or `OSS`).
    pub async fn open_remote_files_async(
        &self,
        file_info: &DiskFileInfo,
    ) -> Result<(Arc<dyn RemotePartitionFile>, Arc<dyn RemotePartitionFile>)> {
        let data_path = file_info.dfs_path();
        let index_path = file_info.dfs_index_path();

        if file_info.is_hdfs() {
            let client = self.hdfs.as_ref().ok_or_else(|| {
                CelebornError::invalid_config(format!(
                    "HDFS client is not configured for partition file '{data_path}'"
                ))
            })?;
            let (data_file, index_file) = futures::try_join!(
                HdfsPartitionFile::open(client, data_path),
                HdfsPartitionFile::open(client, &index_path),
            )?;
            Ok((
                Arc::new(data_file) as Arc<dyn RemotePartitionFile>,
                Arc::new(index_file) as Arc<dyn RemotePartitionFile>,
            ))
        } else if file_info.is_s3() {
            let client = self.s3.as_ref().ok_or_else(|| {
                CelebornError::invalid_config(format!(
                    "S3 client is not configured for partition file '{data_path}'"
                ))
            })?;
            let (data_file, index_file) = futures::try_join!(
                S3PartitionFile::open((**client).clone(), data_path),
                S3PartitionFile::open((**client).clone(), index_path),
            )?;
            Ok((
                Arc::new(data_file) as Arc<dyn RemotePartitionFile>,
                Arc::new(index_file) as Arc<dyn RemotePartitionFile>,
            ))
        } else if file_info.is_oss() {
            let client = self.oss.as_ref().ok_or_else(|| {
                CelebornError::invalid_config(format!(
                    "OSS client is not configured for partition file '{data_path}'"
                ))
            })?;
            let (data_file, index_file) = futures::try_join!(
                S3PartitionFile::open((**client).clone(), data_path),
                S3PartitionFile::open((**client).clone(), index_path),
            )?;
            Ok((
                Arc::new(data_file) as Arc<dyn RemotePartitionFile>,
                Arc::new(index_file) as Arc<dyn RemotePartitionFile>,
            ))
        } else {
            Err(CelebornError::invalid_config(format!(
                "partition file '{data_path}' has non-DFS storage type {:?}",
                file_info.storage_type()
            )))
        }
    }

    /// Synchronous wrapper around [`Self::open_remote_files_async`].
    pub fn open_remote_files(
        &self,
        file_info: &DiskFileInfo,
    ) -> Result<(Arc<dyn RemotePartitionFile>, Arc<dyn RemotePartitionFile>)> {
        block_on_remote(
            self.runtime_handle.as_ref(),
            self.open_remote_files_async(file_info),
        )
    }
}

// ---------------------------------------------------------------------------
// DfsPartitionDataReader
// ---------------------------------------------------------------------------

/// Remote DFS (HDFS / S3 / OSS) implementation of [`PartitionDataReader`].
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.storage.DfsPartitionDataReader`:
/// - Uses `hdfs-native` (`HdfsPartitionFile`) for HDFS files.
/// - Uses `rustls`-backed ranged HTTP `GET` (`S3PartitionFile`) for S3 and OSS objects.
/// - Exposes both the synchronous [`PartitionDataReader`] trait (bridged cleanly across any
///   calling thread or Tokio runtime flavor) and native `async` read methods.
pub struct DfsPartitionDataReader {
    file_info: Arc<DiskFileInfo>,
    index_path: String,
    data_file: Arc<dyn RemotePartitionFile>,
    index_file: Arc<dyn RemotePartitionFile>,
    data_file_size: u64,
    index_file_size: u64,
    data_position: u64,
    header_buffer: Vec<u8>,
    header_valid_len: usize,
    index_buffer: Vec<u8>,
    runtime_handle: Option<tokio::runtime::Handle>,
}

impl fmt::Debug for DfsPartitionDataReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DfsPartitionDataReader")
            .field("file_path", &self.file_info.file_path())
            .field("index_path", &self.index_path)
            .field("storage_type", &self.file_info.storage_type())
            .field("data_file_size", &self.data_file_size)
            .field("index_file_size", &self.index_file_size)
            .field("data_position", &self.data_position)
            .field("header_buffer_capacity", &self.header_buffer.len())
            .field("index_buffer_capacity", &self.index_buffer.len())
            .finish()
    }
}

impl DfsPartitionDataReader {
    /// Creates a [`DfsPartitionDataReader`] from pre-opened [`RemotePartitionFile`] handles.
    pub fn new(
        file_info: Arc<DiskFileInfo>,
        data_file: Arc<dyn RemotePartitionFile>,
        index_file: Arc<dyn RemotePartitionFile>,
        header_buffer_size: usize,
        index_buffer_size: usize,
        runtime_handle: Option<tokio::runtime::Handle>,
    ) -> Self {
        let data_file_size = data_file.file_length();
        let index_file_size = index_file.file_length();
        let index_path = file_info.index_path();
        Self {
            file_info,
            index_path,
            data_file,
            index_file,
            data_file_size,
            index_file_size,
            data_position: 0,
            header_buffer: vec![0u8; header_buffer_size],
            header_valid_len: 0,
            index_buffer: vec![0u8; index_buffer_size],
            runtime_handle,
        }
    }

    /// Creates a [`DfsPartitionDataReader`] from pre-opened [`RemotePartitionFile`] handles
    /// sized for subpartition range `[start_partition_index, end_partition_index]`.
    pub fn with_remote_files_for_subpartitions(
        file_info: Arc<DiskFileInfo>,
        data_file: Arc<dyn RemotePartitionFile>,
        index_file: Arc<dyn RemotePartitionFile>,
        start_partition_index: i32,
        end_partition_index: i32,
        runtime_handle: Option<tokio::runtime::Handle>,
    ) -> Result<Self> {
        let index_buffer_size =
            index_buffer_size_for_range(start_partition_index, end_partition_index)?;
        Ok(Self::new(
            file_info,
            data_file,
            index_file,
            HEADER_BUFFER_SIZE,
            index_buffer_size,
            runtime_handle,
        ))
    }

    /// Asynchronously opens an HDFS-backed [`DfsPartitionDataReader`] using [`HdfsClient`].
    pub async fn open_hdfs_async(
        file_info: Arc<DiskFileInfo>,
        hdfs_client: &HdfsClient,
        header_buffer_size: usize,
        index_buffer_size: usize,
        runtime_handle: Option<tokio::runtime::Handle>,
    ) -> Result<Self> {
        let data_path = file_info.dfs_path().to_string();
        let index_path = file_info.dfs_index_path();
        let (data_file, index_file) = futures::try_join!(
            HdfsPartitionFile::open(hdfs_client, &data_path),
            HdfsPartitionFile::open(hdfs_client, &index_path),
        )?;
        Ok(Self::new(
            file_info,
            Arc::new(data_file),
            Arc::new(index_file),
            header_buffer_size,
            index_buffer_size,
            runtime_handle,
        ))
    }

    /// Synchronously opens an HDFS-backed [`DfsPartitionDataReader`] using [`HdfsClient`].
    pub fn open_hdfs(
        file_info: Arc<DiskFileInfo>,
        hdfs_client: &HdfsClient,
        header_buffer_size: usize,
        index_buffer_size: usize,
        runtime_handle: Option<tokio::runtime::Handle>,
    ) -> Result<Self> {
        let handle = runtime_handle.clone();
        block_on_remote(
            handle.as_ref(),
            Self::open_hdfs_async(
                file_info,
                hdfs_client,
                header_buffer_size,
                index_buffer_size,
                runtime_handle,
            ),
        )
    }

    /// Asynchronously opens an S3/OSS-backed [`DfsPartitionDataReader`] using [`S3Client`].
    pub async fn open_s3_async(
        file_info: Arc<DiskFileInfo>,
        s3_client: S3Client,
        header_buffer_size: usize,
        index_buffer_size: usize,
        runtime_handle: Option<tokio::runtime::Handle>,
    ) -> Result<Self> {
        let data_path = file_info.dfs_path().to_string();
        let index_path = file_info.dfs_index_path();
        let (data_file, index_file) = futures::try_join!(
            S3PartitionFile::open(s3_client.clone(), data_path),
            S3PartitionFile::open(s3_client, index_path),
        )?;
        Ok(Self::new(
            file_info,
            Arc::new(data_file),
            Arc::new(index_file),
            header_buffer_size,
            index_buffer_size,
            runtime_handle,
        ))
    }

    /// Synchronously opens an S3/OSS-backed [`DfsPartitionDataReader`] using [`S3Client`].
    pub fn open_s3(
        file_info: Arc<DiskFileInfo>,
        s3_client: S3Client,
        header_buffer_size: usize,
        index_buffer_size: usize,
        runtime_handle: Option<tokio::runtime::Handle>,
    ) -> Result<Self> {
        let handle = runtime_handle.clone();
        block_on_remote(
            handle.as_ref(),
            Self::open_s3_async(
                file_info,
                s3_client,
                header_buffer_size,
                index_buffer_size,
                runtime_handle,
            ),
        )
    }

    /// Asynchronously opens a [`DfsPartitionDataReader`] by selecting the matching HDFS, S3, or
    /// OSS backend from `clients` based on `file_info.storage_type()`.
    pub async fn open_async(
        file_info: Arc<DiskFileInfo>,
        clients: &RemotePartitionClients,
        header_buffer_size: usize,
        index_buffer_size: usize,
    ) -> Result<Self> {
        let (data_file, index_file) = clients.open_remote_files_async(&file_info).await?;
        Ok(Self::new(
            file_info,
            data_file,
            index_file,
            header_buffer_size,
            index_buffer_size,
            clients.runtime_handle.clone(),
        ))
    }

    /// Synchronously opens a [`DfsPartitionDataReader`] by selecting the matching HDFS, S3, or
    /// OSS backend from `clients` based on `file_info.storage_type()`.
    pub fn open(
        file_info: Arc<DiskFileInfo>,
        clients: &RemotePartitionClients,
        header_buffer_size: usize,
        index_buffer_size: usize,
    ) -> Result<Self> {
        block_on_remote(
            clients.runtime_handle.as_ref(),
            Self::open_async(file_info, clients, header_buffer_size, index_buffer_size),
        )
    }

    /// Returns a reference to the shared remote data file handle.
    #[inline]
    pub fn data_file(&self) -> &Arc<dyn RemotePartitionFile> {
        &self.data_file
    }

    /// Returns a reference to the shared remote index file handle.
    #[inline]
    pub fn index_file(&self) -> &Arc<dyn RemotePartitionFile> {
        &self.index_file
    }

    /// Native async version of [`PartitionDataReader::read_index_buffer`].
    pub async fn read_index_buffer_async(&mut self, target_position: u64) -> Result<&[u8]> {
        let len = self.index_buffer.len();
        check_file_integrity_u64(self.index_file_size, target_position, len, &self.index_path)?;
        if len > 0 {
            let mut written = 0usize;
            let dst = &mut self.index_buffer[..len];
            read_exact_remote_range(
                self.index_file.as_ref(),
                target_position,
                len,
                &self.index_path,
                |chunk| {
                    dst[written..written + chunk.len()].copy_from_slice(chunk);
                    written += chunk.len();
                },
            )
            .await?;
        }
        Ok(&self.index_buffer[..len])
    }

    /// Native async version of [`PartitionDataReader::read_header_buffer`].
    pub async fn read_header_buffer_async(&mut self, header_size: usize) -> Result<&[u8]> {
        if header_size > self.header_buffer.len() {
            return Err(CelebornError::invalid_config(format!(
                "requested header_size {header_size} exceeds header buffer capacity {}",
                self.header_buffer.len()
            )));
        }
        let file_path = self.file_info.file_path().to_string();
        check_file_integrity_u64(
            self.data_file_size,
            self.data_position,
            header_size,
            &file_path,
        )?;
        if header_size > 0 {
            let mut written = 0usize;
            let dst = &mut self.header_buffer[..header_size];
            read_exact_remote_range(
                self.data_file.as_ref(),
                self.data_position,
                header_size,
                &file_path,
                |chunk| {
                    dst[written..written + chunk.len()].copy_from_slice(chunk);
                    written += chunk.len();
                },
            )
            .await?;
            self.data_position = self
                .data_position
                .checked_add(header_size as u64)
                .ok_or_else(|| {
                    CelebornError::file_corrupted(format!("File is corrupted {file_path}"))
                })?;
        }
        self.header_valid_len = header_size;
        Ok(&self.header_buffer[..header_size])
    }

    /// Native async version of [`PartitionDataReader::read_buffer_into_read_buffer`].
    pub async fn read_buffer_into_read_buffer_async(
        &mut self,
        buf: &mut BytesMut,
        file_size: u64,
        length: usize,
        file_path: &str,
    ) -> Result<()> {
        check_file_integrity_u64(file_size, self.data_position, length, file_path)?;
        if length == 0 {
            return Ok(());
        }
        let old_len = buf.len();
        buf.reserve(length);
        let res = read_exact_remote_range(
            self.data_file.as_ref(),
            self.data_position,
            length,
            file_path,
            |chunk| {
                buf.extend_from_slice(chunk);
            },
        )
        .await;
        if let Err(err) = res {
            buf.truncate(old_len);
            return Err(err);
        }
        self.data_position = self
            .data_position
            .checked_add(length as u64)
            .ok_or_else(|| {
                CelebornError::file_corrupted(format!("File is corrupted {file_path}"))
            })?;
        Ok(())
    }

    /// Native async version of [`PartitionDataReader::read_buffer`].
    pub async fn read_buffer_async(
        &mut self,
        buffer: &mut BytesMut,
        data_consuming_offset: u64,
    ) -> Result<usize> {
        self.data_position = data_consuming_offset;
        let header_size = self.header_buffer.len();
        let file_path = self.file_info.file_path().to_string();
        let data_file_size = self.data_file_size;
        let buffer_capacity = buffer.capacity();

        if header_size < HEADER_BUFFER_SIZE {
            return Err(CelebornError::file_corrupted(format!(
                "File {file_path} is corrupted"
            )));
        }

        if header_size == HEADER_BUFFER_SIZE {
            let old_len = buffer.len();
            let mut header_copy = [0u8; HEADER_BUFFER_SIZE];
            let buffer_length = {
                let header = self.read_header_buffer_async(header_size).await?;
                let len =
                    validate_header_buffer_length(header, old_len, buffer_capacity, &file_path)?;
                header_copy.copy_from_slice(header);
                len
            };
            buffer.extend_from_slice(&header_copy);
            if let Err(err) = self
                .read_buffer_into_read_buffer_async(
                    buffer,
                    data_file_size,
                    buffer_length,
                    &file_path,
                )
                .await
            {
                buffer.truncate(old_len);
                return Err(err);
            }
            header_size.checked_add(buffer_length).ok_or_else(|| {
                CelebornError::file_corrupted(format!("File {file_path} is corrupted"))
            })
        } else {
            let old_len = buffer.len();
            let (buffer_length, header_copy) = {
                let header = self.read_header_buffer_async(header_size).await?;
                let len =
                    validate_header_buffer_length(header, old_len, buffer_capacity, &file_path)?;
                (len, header.to_vec())
            };
            buffer.extend_from_slice(&header_copy);
            if let Err(err) = self
                .read_buffer_into_read_buffer_async(
                    buffer,
                    data_file_size,
                    buffer_length,
                    &file_path,
                )
                .await
            {
                buffer.truncate(old_len);
                return Err(err);
            }
            header_size.checked_add(buffer_length).ok_or_else(|| {
                CelebornError::file_corrupted(format!("File {file_path} is corrupted"))
            })
        }
    }
}

impl PartitionDataReader for DfsPartitionDataReader {
    #[inline]
    fn file_info(&self) -> &Arc<DiskFileInfo> {
        &self.file_info
    }

    #[inline]
    fn data_file_size(&self) -> u64 {
        self.data_file_size
    }

    #[inline]
    fn index_file_size(&self) -> u64 {
        self.index_file_size
    }

    #[inline]
    fn position(&self) -> Result<u64> {
        Ok(self.data_position)
    }

    #[inline]
    fn set_position(&mut self, target_position: u64) -> Result<()> {
        self.data_position = target_position;
        Ok(())
    }

    fn read_index_buffer(&mut self, target_position: u64) -> Result<&[u8]> {
        let len = self.index_buffer.len();
        check_file_integrity_u64(self.index_file_size, target_position, len, &self.index_path)?;
        if len > 0 {
            let index_file = Arc::clone(&self.index_file);
            let index_path = self.index_path.clone();
            let handle = self.runtime_handle.clone();
            let data = block_on_remote(handle.as_ref(), async move {
                let mut out = Vec::with_capacity(len);
                read_exact_remote_range(
                    index_file.as_ref(),
                    target_position,
                    len,
                    &index_path,
                    |c| {
                        out.extend_from_slice(c);
                    },
                )
                .await?;
                Ok(out)
            })?;
            self.index_buffer[..len].copy_from_slice(&data);
        }
        Ok(&self.index_buffer[..len])
    }

    #[inline]
    fn index_buffer(&self) -> &[u8] {
        &self.index_buffer
    }

    fn read_header_buffer(&mut self, header_size: usize) -> Result<&[u8]> {
        if header_size > self.header_buffer.len() {
            return Err(CelebornError::invalid_config(format!(
                "requested header_size {header_size} exceeds header buffer capacity {}",
                self.header_buffer.len()
            )));
        }
        let file_path = self.file_info.file_path().to_string();
        check_file_integrity_u64(
            self.data_file_size,
            self.data_position,
            header_size,
            &file_path,
        )?;
        if header_size > 0 {
            let data_file = Arc::clone(&self.data_file);
            let start_pos = self.data_position;
            let handle = self.runtime_handle.clone();
            let path_for_async = file_path.clone();
            let data = block_on_remote(handle.as_ref(), async move {
                let mut out = Vec::with_capacity(header_size);
                read_exact_remote_range(
                    data_file.as_ref(),
                    start_pos,
                    header_size,
                    &path_for_async,
                    |c| {
                        out.extend_from_slice(c);
                    },
                )
                .await?;
                Ok(out)
            })?;
            self.header_buffer[..header_size].copy_from_slice(&data);
            self.data_position = self
                .data_position
                .checked_add(header_size as u64)
                .ok_or_else(|| {
                    CelebornError::file_corrupted(format!("File is corrupted {file_path}"))
                })?;
        }
        self.header_valid_len = header_size;
        Ok(&self.header_buffer[..header_size])
    }

    #[inline]
    fn header_buffer(&self) -> &[u8] {
        &self.header_buffer[..self.header_valid_len]
    }

    #[inline]
    fn header_buffer_capacity(&self) -> usize {
        self.header_buffer.len()
    }

    fn read_buffer_into_read_buffer(
        &mut self,
        buf: &mut BytesMut,
        file_size: u64,
        length: usize,
        file_path: &str,
    ) -> Result<()> {
        check_file_integrity_u64(file_size, self.data_position, length, file_path)?;
        if length == 0 {
            return Ok(());
        }
        let data_file = Arc::clone(&self.data_file);
        let start_pos = self.data_position;
        let path_owned = file_path.to_string();
        let handle = self.runtime_handle.clone();

        let chunks = block_on_remote(handle.as_ref(), async move {
            let mut collected: Vec<Bytes> = Vec::with_capacity(1);
            let mut remaining = length;
            let mut cursor = start_pos;
            while remaining > 0 {
                let chunk = data_file.read_range(cursor, remaining).await?;
                if chunk.is_empty() {
                    error!(
                        file_path = %path_owned,
                        offset = cursor,
                        remaining,
                        "Unexpected EOF while reading remote partition file"
                    );
                    return Err(CelebornError::file_corrupted(format!(
                        "File is corrupted {path_owned}"
                    )));
                }
                let take = chunk.len().min(remaining);
                collected.push(if take == chunk.len() {
                    chunk
                } else {
                    chunk.slice(..take)
                });
                cursor = cursor.checked_add(take as u64).ok_or_else(|| {
                    CelebornError::file_corrupted(format!("File is corrupted {path_owned}"))
                })?;
                remaining -= take;
            }
            Ok(collected)
        })?;

        buf.reserve(length);
        for chunk in chunks {
            buf.extend_from_slice(&chunk);
        }
        self.data_position = self
            .data_position
            .checked_add(length as u64)
            .ok_or_else(|| {
                CelebornError::file_corrupted(format!("File is corrupted {file_path}"))
            })?;
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Unit Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    use std::collections::BTreeMap;
    use std::fs;
    use std::io::Write;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use celeborn_common::utils::{MapRecordHeader, S3ClientConfig};
    use celeborn_proto::domain::UserIdentifier;
    use celeborn_proto::file_meta::{FileMeta, MapFileMeta};
    use celeborn_storage::remote::{
        MultipartUploadHandler, S3HttpRequest, S3HttpResponse, S3HttpTransport,
        S3MultipartUploadHandlerSharedState,
    };
    use celeborn_storage::tier_writer::{
        CreatedDiskFile, DfsFileSystem, PartitionDataWriter, S3FileSystemAdapter,
    };
    use parking_lot::Mutex;
    use tempfile::TempDir;

    /// Encodes a map partition record: 16-byte big-endian [`MapRecordHeader`] + payload.
    fn encode_map_record(
        sub_partition_id: i32,
        attempt_id: i32,
        batch_id: i32,
        payload: &[u8],
    ) -> Vec<u8> {
        let header = MapRecordHeader {
            sub_partition_id,
            attempt_id,
            batch_id,
            data_length: payload.len() as i32,
        };
        let mut out = Vec::with_capacity(HEADER_BUFFER_SIZE + payload.len());
        out.extend_from_slice(&header.encode());
        out.extend_from_slice(payload);
        out
    }

    /// Encodes a map partition region index file from `(offset, length)` big-endian pairs.
    fn encode_index_entries(entries: &[(i64, i64)]) -> Vec<u8> {
        let mut out = Vec::with_capacity(entries.len() * INDEX_ENTRY_SIZE);
        for &(offset, length) in entries {
            out.extend_from_slice(&offset.to_be_bytes());
            out.extend_from_slice(&length.to_be_bytes());
        }
        out
    }

    /// Builds a sample 2-region, 3-subpartition map partition dataset:
    /// - Region 0:
    ///   - subpartition 0: 2 records
    ///   - subpartition 1: 1 record
    ///   - subpartition 2: empty (0 bytes)
    /// - Region 1:
    ///   - subpartition 0: 1 record
    ///   - subpartition 1: 2 records
    ///   - subpartition 2: 1 record
    fn build_sample_map_partition() -> (Vec<u8>, Vec<u8>, Vec<(i64, i64)>) {
        let mut data = Vec::new();
        let mut index_entries = Vec::new();

        // Region 0, subpartition 0 (2 records)
        let r0_s0_start = data.len() as i64;
        data.extend_from_slice(&encode_map_record(0, 0, 1, b"r0-s0-b1-payload"));
        data.extend_from_slice(&encode_map_record(0, 0, 2, b"r0-s0-b2-more-data"));
        index_entries.push((r0_s0_start, data.len() as i64 - r0_s0_start));

        // Region 0, subpartition 1 (1 record)
        let r0_s1_start = data.len() as i64;
        data.extend_from_slice(&encode_map_record(1, 0, 1, b"r0-s1-b1"));
        index_entries.push((r0_s1_start, data.len() as i64 - r0_s1_start));

        // Region 0, subpartition 2 (empty)
        let r0_s2_start = data.len() as i64;
        index_entries.push((r0_s2_start, 0));

        // Region 1, subpartition 0 (1 record)
        let r1_s0_start = data.len() as i64;
        data.extend_from_slice(&encode_map_record(0, 1, 3, b"r1-s0-b3"));
        index_entries.push((r1_s0_start, data.len() as i64 - r1_s0_start));

        // Region 1, subpartition 1 (2 records)
        let r1_s1_start = data.len() as i64;
        data.extend_from_slice(&encode_map_record(1, 1, 2, b"r1-s1-b2-alpha"));
        data.extend_from_slice(&encode_map_record(1, 1, 3, b"r1-s1-b3-beta"));
        index_entries.push((r1_s1_start, data.len() as i64 - r1_s1_start));

        // Region 1, subpartition 2 (1 record)
        let r1_s2_start = data.len() as i64;
        data.extend_from_slice(&encode_map_record(2, 0, 1, b"r1-s2-b1-gamma"));
        index_entries.push((r1_s2_start, data.len() as i64 - r1_s2_start));

        let index_bytes = encode_index_entries(&index_entries);
        (data, index_bytes, index_entries)
    }

    fn make_disk_file_info(
        path: &str,
        storage_type: StorageType,
        num_subpartitions: i32,
    ) -> Arc<DiskFileInfo> {
        let map_meta = MapFileMeta::new(32 * 1024, num_subpartitions);
        Arc::new(DiskFileInfo::new(
            UserIdentifier::default(),
            false,
            FileMeta::Map(map_meta),
            path,
            storage_type,
        ))
    }

    // -----------------------------------------------------------------------
    // LocalPartitionDataReader Tests
    // -----------------------------------------------------------------------

    #[test]
    fn local_reader_reads_multi_region_index_and_records() {
        let dir = TempDir::new().unwrap();
        let data_path = dir.path().join("part-0");
        let index_path = dir.path().join("part-0.index");
        let (data_bytes, index_bytes, entries) = build_sample_map_partition();
        fs::write(&data_path, &data_bytes).unwrap();
        fs::write(&index_path, &index_bytes).unwrap();

        let file_info = make_disk_file_info(data_path.to_str().unwrap(), StorageType::Hdd, 3);
        // Read subpartitions [0..=1] across both regions.
        let mut reader =
            LocalPartitionDataReader::open_for_subpartitions(Arc::clone(&file_info), 0, 1).unwrap();

        assert_eq!(reader.data_file_size(), data_bytes.len() as u64);
        assert_eq!(reader.index_file_size(), index_bytes.len() as u64);
        assert_eq!(reader.index_buffer_capacity(), 2 * INDEX_ENTRY_SIZE);
        assert_eq!(reader.header_buffer_capacity(), HEADER_BUFFER_SIZE);

        // Region 0, subpartitions 0..=1
        reader.read_index_buffer(0).unwrap();
        assert_eq!(reader.num_index_entries(), 2);
        assert_eq!(reader.index_entry(0).unwrap(), entries[0]);
        assert_eq!(reader.index_entry(1).unwrap(), entries[1]);

        // Read both records of region 0, subpartition 0
        let (mut offset, mut remaining) = reader.index_entry(0).unwrap();
        let mut payloads = Vec::new();
        while remaining > 0 {
            let mut buf = BytesMut::with_capacity(4096);
            let read_size = reader.read_buffer(&mut buf, offset as u64).unwrap();
            assert_eq!(read_size, buf.len());
            assert_eq!(reader.position().unwrap(), offset as u64 + read_size as u64);
            let hdr = MapRecordHeader::decode(&buf).unwrap();
            assert_eq!(hdr.sub_partition_id, 0);
            payloads.push(buf[HEADER_BUFFER_SIZE..].to_vec());
            offset = reader.position().unwrap() as i64;
            remaining -= read_size as i64;
        }
        assert_eq!(remaining, 0);
        assert_eq!(
            payloads,
            vec![b"r0-s0-b1-payload".to_vec(), b"r0-s0-b2-more-data".to_vec()]
        );

        // Region 1, subpartitions 0..=1 (region size = 3 * 16 = 48 bytes)
        let region1_pos = (3 * INDEX_ENTRY_SIZE) as u64;
        reader.read_index_buffer(region1_pos).unwrap();
        assert_eq!(reader.index_entry(0).unwrap(), entries[3]);
        assert_eq!(reader.index_entry(1).unwrap(), entries[4]);

        let (offset_r1_s1, len_r1_s1) = reader.index_entry(1).unwrap();
        let mut cur = offset_r1_s1 as u64;
        let mut rem = len_r1_s1;
        let mut r1_s1_payloads = Vec::new();
        while rem > 0 {
            let mut buf = BytesMut::with_capacity(1024);
            let read_size = reader.read_buffer(&mut buf, cur).unwrap();
            r1_s1_payloads.push(buf[HEADER_BUFFER_SIZE..].to_vec());
            cur = reader.position().unwrap();
            rem -= read_size as i64;
        }
        assert_eq!(rem, 0);
        assert_eq!(
            r1_s1_payloads,
            vec![b"r1-s1-b2-alpha".to_vec(), b"r1-s1-b3-beta".to_vec()]
        );
    }

    #[test]
    fn local_readers_sharing_arc_files_do_not_interfere_concurrently() {
        let dir = TempDir::new().unwrap();
        let data_path = dir.path().join("shared-part");
        let index_path = dir.path().join("shared-part.index");
        let (data_bytes, index_bytes, entries) = build_sample_map_partition();
        fs::write(&data_path, &data_bytes).unwrap();
        fs::write(&index_path, &index_bytes).unwrap();

        let file_info = make_disk_file_info(data_path.to_str().unwrap(), StorageType::Ssd, 3);
        let data_file = Arc::new(FileChannelUtils::open_readable_file(&data_path).unwrap());
        let index_file = Arc::new(FileChannelUtils::open_readable_file(&index_path).unwrap());

        let handles: Vec<_> = (0..3)
            .map(|sub_id| {
                let fi = Arc::clone(&file_info);
                let df = Arc::clone(&data_file);
                let idxf = Arc::clone(&index_file);
                let expected_entry = entries[3 + sub_id as usize]; // Region 1 entry
                thread::spawn(move || {
                    let mut reader = LocalPartitionDataReader::with_files_for_subpartitions(
                        fi, df, idxf, sub_id, sub_id,
                    )
                    .unwrap();
                    let pos = ((3 + sub_id as usize) * INDEX_ENTRY_SIZE) as u64;
                    for _ in 0..20 {
                        reader.read_index_buffer(pos).unwrap();
                        let (off, len) = reader.index_entry(0).unwrap();
                        assert_eq!((off, len), expected_entry);
                        let mut buf = BytesMut::with_capacity(1024);
                        let n = reader.read_buffer(&mut buf, off as u64).unwrap();
                        let hdr = MapRecordHeader::decode(&buf).unwrap();
                        assert_eq!(hdr.sub_partition_id, sub_id);
                        assert!(n > HEADER_BUFFER_SIZE);
                    }
                })
            })
            .collect();

        for h in handles {
            h.join().unwrap();
        }
    }

    #[test]
    fn local_reader_rejects_corrupted_headers_and_truncated_files() {
        let dir = TempDir::new().unwrap();
        let data_path = dir.path().join("corrupt-part");
        let index_path = dir.path().join("corrupt-part.index");

        // Record 0: negative length (-5)
        // Record 1: zero length (0)
        // Record 2: length 5000 (exceeds 64-byte buffer capacity)
        // Record 3: length 100, but only 10 bytes follow (truncated payload)
        let mut raw = Vec::new();
        let write_hdr = |buf: &mut Vec<u8>, len: i32| {
            buf.extend_from_slice(&0i32.to_be_bytes());
            buf.extend_from_slice(&0i32.to_be_bytes());
            buf.extend_from_slice(&0i32.to_be_bytes());
            buf.extend_from_slice(&len.to_be_bytes());
        };
        let off_neg = raw.len() as u64;
        write_hdr(&mut raw, -5);
        let off_zero = raw.len() as u64;
        write_hdr(&mut raw, 0);
        let off_too_big = raw.len() as u64;
        write_hdr(&mut raw, 5000);
        let off_truncated = raw.len() as u64;
        write_hdr(&mut raw, 100);
        raw.extend_from_slice(&[0xAB; 10]);

        fs::write(&data_path, &raw).unwrap();
        fs::write(&index_path, [0u8; 16]).unwrap();

        let file_info = make_disk_file_info(data_path.to_str().unwrap(), StorageType::Hdd, 1);
        let mut reader = LocalPartitionDataReader::open(file_info, HEADER_BUFFER_SIZE, 16).unwrap();

        let mut buf = BytesMut::with_capacity(256);
        let err = reader.read_buffer(&mut buf, off_neg).unwrap_err();
        assert!(matches!(err, CelebornError::FileCorrupted { .. }));
        assert!(buf.is_empty());

        let err = reader.read_buffer(&mut buf, off_zero).unwrap_err();
        assert!(matches!(err, CelebornError::FileCorrupted { .. }));
        assert!(buf.is_empty());

        let mut small_buf = BytesMut::with_capacity(64);
        let err = reader.read_buffer(&mut small_buf, off_too_big).unwrap_err();
        assert!(matches!(err, CelebornError::FileCorrupted { .. }));
        assert!(small_buf.is_empty());

        let err = reader.read_buffer(&mut buf, off_truncated).unwrap_err();
        assert!(matches!(err, CelebornError::FileCorrupted { .. }));
        // Destination buffer rolled back cleanly on payload truncation error.
        assert!(buf.is_empty());

        // Index out-of-bounds triggers FileCorrupted.
        let err = reader.read_index_buffer(8).unwrap_err();
        assert!(matches!(err, CelebornError::FileCorrupted { .. }));
        let err = reader.read_index_buffer(100).unwrap_err();
        assert!(matches!(err, CelebornError::FileCorrupted { .. }));

        // Header read past EOF triggers FileCorrupted.
        let err = reader.read_buffer(&mut buf, raw.len() as u64).unwrap_err();
        assert!(matches!(err, CelebornError::FileCorrupted { .. }));
    }

    #[test]
    fn local_reader_detects_on_disk_truncation_without_infinite_loop() {
        let dir = TempDir::new().unwrap();
        let data_path = dir.path().join("shrunk-part");
        let index_path = dir.path().join("shrunk-part.index");

        let rec = encode_map_record(0, 0, 1, b"0123456789abcdef");
        fs::write(&data_path, &rec).unwrap();
        fs::write(&index_path, encode_index_entries(&[(0, rec.len() as i64)])).unwrap();

        let file_info = make_disk_file_info(data_path.to_str().unwrap(), StorageType::Hdd, 1);
        let mut reader = LocalPartitionDataReader::open_for_subpartitions(file_info, 0, 0).unwrap();

        // Truncate the data file on disk AFTER reader cached data_file_size.
        let mut f = fs::OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&data_path)
            .unwrap();
        f.write_all(&rec[..20]).unwrap();
        f.sync_all().unwrap();

        let mut buf = BytesMut::with_capacity(256);
        let err = reader.read_buffer(&mut buf, 0).unwrap_err();
        assert!(matches!(err, CelebornError::FileCorrupted { .. }));
        assert!(buf.is_empty());
    }

    #[test]
    fn local_reader_handles_empty_partition_files() {
        let dir = TempDir::new().unwrap();
        let data_path = dir.path().join("empty-part");
        let index_path = dir.path().join("empty-part.index");
        fs::write(&data_path, []).unwrap();
        fs::write(&index_path, []).unwrap();

        let file_info = make_disk_file_info(data_path.to_str().unwrap(), StorageType::Hdd, 0);
        let mut reader = LocalPartitionDataReader::open(file_info, HEADER_BUFFER_SIZE, 0).unwrap();
        assert_eq!(reader.data_file_size(), 0);
        assert_eq!(reader.index_file_size(), 0);
        assert_eq!(reader.read_index_buffer(0).unwrap().len(), 0);
    }

    // -----------------------------------------------------------------------
    // Mock S3 Transport for End-to-End S3 DfsPartitionDataReader Tests
    // -----------------------------------------------------------------------

    #[derive(Default)]
    struct MockS3State {
        objects: BTreeMap<String, Vec<u8>>,
        /// Optional override for `HEAD` Content-Length (to simulate remote object truncation).
        head_len_overrides: BTreeMap<String, u64>,
        /// If true, ignore `Range` header and return HTTP 200 with full body.
        force_full_200: bool,
        requests: Vec<(String, String, Option<String>)>,
    }

    struct MockS3Transport {
        state: Arc<Mutex<MockS3State>>,
    }

    impl MockS3Transport {
        fn new(objects: BTreeMap<String, Vec<u8>>) -> (Self, Arc<Mutex<MockS3State>>) {
            let state = Arc::new(Mutex::new(MockS3State {
                objects,
                ..Default::default()
            }));
            (
                Self {
                    state: Arc::clone(&state),
                },
                state,
            )
        }
    }

    impl S3HttpTransport for MockS3Transport {
        fn send(
            &self,
            request: S3HttpRequest,
        ) -> BoxFuture<'_, RemoteStorageResult<S3HttpResponse>> {
            let state = Arc::clone(&self.state);
            Box::pin(async move {
                let mut guard = state.lock();
                let range_hdr = request.headers.get("range").cloned();
                guard.requests.push((
                    request.method.clone(),
                    request.target.clone(),
                    range_hdr.clone(),
                ));

                // Path-style target: "/<bucket>/<key>"
                let trimmed = request.target.trim_start_matches('/');
                let key = match trimmed.split_once('/') {
                    Some((_bucket, k)) => k.split('?').next().unwrap_or(k),
                    None => "",
                };

                let Some(obj) = guard.objects.get(key).cloned() else {
                    return Ok(S3HttpResponse {
                        status: 404,
                        headers: vec![],
                        body: Bytes::from_static(
                            b"<Error><Code>NoSuchKey</Code><Message>Not found</Message></Error>",
                        ),
                    });
                };

                match request.method.as_str() {
                    "HEAD" => {
                        let reported_len = guard
                            .head_len_overrides
                            .get(key)
                            .copied()
                            .unwrap_or(obj.len() as u64);
                        Ok(S3HttpResponse {
                            status: 200,
                            headers: vec![
                                ("content-length".to_string(), reported_len.to_string()),
                                ("etag".to_string(), "\"mock-etag\"".to_string()),
                            ],
                            body: Bytes::new(),
                        })
                    }
                    "GET" => {
                        if let Some(range) = range_hdr.filter(|_| !guard.force_full_200) {
                            let spec = range.strip_prefix("bytes=").unwrap_or("");
                            let (start_s, end_s) = spec.split_once('-').unwrap_or(("0", "0"));
                            let start: usize = start_s.parse().unwrap_or(0);
                            let end: usize = end_s.parse().unwrap_or(0);
                            if start >= obj.len() {
                                return Ok(S3HttpResponse {
                                    status: 416,
                                    headers: vec![],
                                    body: Bytes::new(),
                                });
                            }
                            let actual_end = end.min(obj.len() - 1);
                            let slice = obj[start..=actual_end].to_vec();
                            Ok(S3HttpResponse {
                                status: 206,
                                headers: vec![(
                                    "content-length".to_string(),
                                    slice.len().to_string(),
                                )],
                                body: Bytes::from(slice),
                            })
                        } else {
                            Ok(S3HttpResponse {
                                status: 200,
                                headers: vec![(
                                    "content-length".to_string(),
                                    obj.len().to_string(),
                                )],
                                body: Bytes::from(obj),
                            })
                        }
                    }
                    _ => Ok(S3HttpResponse {
                        status: 405,
                        headers: vec![],
                        body: Bytes::new(),
                    }),
                }
            })
        }
    }

    fn build_mock_s3_client(
        objects: BTreeMap<String, Vec<u8>>,
    ) -> (S3Client, Arc<Mutex<MockS3State>>) {
        let cfg = S3ClientConfig {
            dir: "s3a://celeborn-bucket/work".to_string(),
            bucket: "celeborn-bucket".to_string(),
            prefix: "work".to_string(),
            endpoint: Some("http://127.0.0.1:3900".to_string()),
            region: "garage".to_string(),
            access_key: Some("GKtestkey".to_string()),
            secret_key: Some("testsecret".to_string()),
            session_token: None,
            path_style_access: true,
            max_retries: 2,
            base_delay_ms: 1,
            max_backoff_ms: 5,
            properties: BTreeMap::new(),
        };
        let base_client = S3Client::from_config(cfg).unwrap();
        let (transport, state) = MockS3Transport::new(objects);
        (base_client.with_http_transport(Arc::new(transport)), state)
    }

    #[test]
    fn dfs_s3_reader_sync_from_os_thread_reads_range_requests() {
        let (data_bytes, index_bytes, entries) = build_sample_map_partition();
        let mut objects = BTreeMap::new();
        objects.insert("work/app1/0/part-0".to_string(), data_bytes.clone());
        objects.insert("work/app1/0/part-0.index".to_string(), index_bytes.clone());
        let (s3_client, state) = build_mock_s3_client(objects);

        let file_info = make_disk_file_info(
            "s3a://celeborn-bucket/work/app1/0/part-0",
            StorageType::S3,
            3,
        );
        let clients = RemotePartitionClients::new().with_s3(Arc::new(s3_client));
        let mut reader = DfsPartitionDataReader::open(
            Arc::clone(&file_info),
            &clients,
            HEADER_BUFFER_SIZE,
            2 * INDEX_ENTRY_SIZE,
        )
        .unwrap();

        assert_eq!(reader.data_file_size(), data_bytes.len() as u64);
        assert_eq!(reader.index_file_size(), index_bytes.len() as u64);

        // Read region 0 index for subpartitions 0..=1
        reader.read_index_buffer(0).unwrap();
        assert_eq!(reader.index_entry(0).unwrap(), entries[0]);
        assert_eq!(reader.index_entry(1).unwrap(), entries[1]);

        let (off, rem) = reader.index_entry(1).unwrap();
        let mut buf = BytesMut::with_capacity(1024);
        let n = reader.read_buffer(&mut buf, off as u64).unwrap();
        assert_eq!(n as i64, rem);
        assert_eq!(&buf[HEADER_BUFFER_SIZE..], b"r0-s1-b1");

        // Verify HEAD + Range GETs were issued with SigV4 transport.
        let reqs = &state.lock().requests;
        assert!(reqs.iter().any(|(m, _, _)| m == "HEAD"));
        assert!(reqs
            .iter()
            .any(|(m, _, r)| m == "GET" && r.as_deref().is_some_and(|v| v.starts_with("bytes="))));
    }

    #[tokio::test]
    async fn dfs_s3_reader_works_both_async_and_sync_inside_current_thread_tokio() {
        let (data_bytes, index_bytes, entries) = build_sample_map_partition();
        let mut objects = BTreeMap::new();
        objects.insert("work/app2/1/part-7".to_string(), data_bytes);
        objects.insert("work/app2/1/part-7.index".to_string(), index_bytes);
        let (s3_client, _state) = build_mock_s3_client(objects);

        let file_info = make_disk_file_info(
            "s3a://celeborn-bucket/work/app2/1/part-7",
            StorageType::S3,
            3,
        );

        // 1. Native async open + read
        let mut async_reader = DfsPartitionDataReader::open_s3_async(
            Arc::clone(&file_info),
            s3_client.clone(),
            HEADER_BUFFER_SIZE,
            INDEX_ENTRY_SIZE,
            None,
        )
        .await
        .unwrap();
        async_reader
            .read_index_buffer_async((5 * INDEX_ENTRY_SIZE) as u64)
            .await
            .unwrap();
        assert_eq!(async_reader.index_entry(0).unwrap(), entries[5]);
        let (off, rem) = async_reader.index_entry(0).unwrap();
        let mut buf = BytesMut::with_capacity(512);
        let read_size = async_reader
            .read_buffer_async(&mut buf, off as u64)
            .await
            .unwrap();
        assert_eq!(read_size as i64, rem);
        assert_eq!(&buf[HEADER_BUFFER_SIZE..], b"r1-s2-b1-gamma");

        // 2. Synchronous PartitionDataReader calls from inside a current_thread #[tokio::test]
        // must never panic or deadlock.
        let mut sync_reader = DfsPartitionDataReader::open_s3(
            Arc::clone(&file_info),
            s3_client,
            HEADER_BUFFER_SIZE,
            INDEX_ENTRY_SIZE,
            None,
        )
        .unwrap();
        sync_reader
            .read_index_buffer((5 * INDEX_ENTRY_SIZE) as u64)
            .unwrap();
        let mut buf2 = BytesMut::with_capacity(512);
        let read_size2 = sync_reader.read_buffer(&mut buf2, off as u64).unwrap();
        assert_eq!(read_size2, read_size);
        assert_eq!(buf2, buf);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dfs_s3_reader_handles_200_fallback_and_truncation_corruption() {
        let (data_bytes, index_bytes, entries) = build_sample_map_partition();
        let mut objects = BTreeMap::new();
        objects.insert("work/app3/0/part-1".to_string(), data_bytes.clone());
        objects.insert("work/app3/0/part-1.index".to_string(), index_bytes);
        let (s3_client, state) = build_mock_s3_client(objects);
        state.lock().force_full_200 = true;

        let file_info = make_disk_file_info(
            "s3a://celeborn-bucket/work/app3/0/part-1",
            StorageType::S3,
            3,
        );
        let mut reader = DfsPartitionDataReader::open_s3(
            Arc::clone(&file_info),
            s3_client.clone(),
            HEADER_BUFFER_SIZE,
            INDEX_ENTRY_SIZE,
            Some(tokio::runtime::Handle::current()),
        )
        .unwrap();

        let (off, _) = entries[3];
        let mut buf = BytesMut::with_capacity(512);
        reader.read_buffer(&mut buf, off as u64).unwrap();
        assert_eq!(&buf[HEADER_BUFFER_SIZE..], b"r1-s0-b3");

        // Now simulate an object truncated on S3 after HEAD reported a larger Content-Length.
        state.lock().head_len_overrides.insert(
            "work/app3/0/part-1".to_string(),
            data_bytes.len() as u64 + 100,
        );
        state.lock().force_full_200 = false;
        let truncated_key = "work/app3/0/part-1";
        let shortened = data_bytes[..20].to_vec();
        state
            .lock()
            .objects
            .insert(truncated_key.to_string(), shortened);

        let mut corrupt_reader = DfsPartitionDataReader::open_s3_async(
            file_info,
            s3_client,
            HEADER_BUFFER_SIZE,
            INDEX_ENTRY_SIZE,
            None,
        )
        .await
        .unwrap();
        let mut out = BytesMut::with_capacity(512);
        let err = corrupt_reader
            .read_buffer_async(&mut out, 0)
            .await
            .unwrap_err();
        assert!(matches!(err, CelebornError::FileCorrupted { .. }));
        assert!(out.is_empty());
    }

    // -----------------------------------------------------------------------
    // Chunked / Short-Read RemotePartitionFile (HDFS / Generic DFS Semantics)
    // -----------------------------------------------------------------------

    struct ChunkedMemoryRemoteFile {
        path: String,
        bytes: Bytes,
        max_chunk: usize,
        reported_len: u64,
        read_calls: AtomicUsize,
    }

    impl ChunkedMemoryRemoteFile {
        fn new(path: &str, bytes: Vec<u8>, max_chunk: usize) -> Self {
            let reported_len = bytes.len() as u64;
            Self {
                path: path.to_string(),
                bytes: Bytes::from(bytes),
                max_chunk: max_chunk.max(1),
                reported_len,
                read_calls: AtomicUsize::new(0),
            }
        }

        fn with_reported_len(mut self, reported_len: u64) -> Self {
            self.reported_len = reported_len;
            self
        }
    }

    impl RemotePartitionFile for ChunkedMemoryRemoteFile {
        fn path(&self) -> &str {
            &self.path
        }

        fn file_length(&self) -> u64 {
            self.reported_len
        }

        fn read_range<'a>(
            &'a self,
            offset: u64,
            len: usize,
        ) -> BoxFuture<'a, RemoteStorageResult<Bytes>> {
            self.read_calls.fetch_add(1, Ordering::Relaxed);
            Box::pin(async move {
                let start = usize::try_from(offset).unwrap_or(usize::MAX);
                if start >= self.bytes.len() || len == 0 {
                    return Ok(Bytes::new());
                }
                let take = len.min(self.max_chunk).min(self.bytes.len() - start);
                Ok(self.bytes.slice(start..start + take))
            })
        }
    }

    #[test]
    fn dfs_reader_stitches_short_chunked_remote_reads_and_detects_eof() {
        let (data_bytes, index_bytes, entries) = build_sample_map_partition();
        let data_remote = Arc::new(ChunkedMemoryRemoteFile::new(
            "hdfs://nn:9000/celeborn/part-0",
            data_bytes.clone(),
            5, // force multiple short reads per header/payload/index
        ));
        let index_remote = Arc::new(ChunkedMemoryRemoteFile::new(
            "hdfs://nn:9000/celeborn/part-0.index",
            index_bytes,
            7,
        ));

        let file_info = make_disk_file_info("hdfs://nn:9000/celeborn/part-0", StorageType::Hdfs, 3);
        let mut reader: Box<dyn PartitionDataReader> = Box::new(
            DfsPartitionDataReader::with_remote_files_for_subpartitions(
                Arc::clone(&file_info),
                Arc::clone(&data_remote) as Arc<dyn RemotePartitionFile>,
                Arc::clone(&index_remote) as Arc<dyn RemotePartitionFile>,
                0,
                2,
                None,
            )
            .unwrap(),
        );

        // Read all 3 subpartitions of region 0 via trait object (`Box<dyn PartitionDataReader>`).
        reader.read_index_buffer(0).unwrap();
        assert_eq!(reader.num_index_entries(), 3);
        assert_eq!(reader.index_entry(0).unwrap(), entries[0]);
        assert_eq!(reader.index_entry(1).unwrap(), entries[1]);
        assert_eq!(reader.index_entry(2).unwrap(), entries[2]);
        assert!(index_remote.read_calls.load(Ordering::Relaxed) > 1);

        let mut buf = BytesMut::with_capacity(1024);
        let n = reader.read_buffer(&mut buf, entries[0].0 as u64).unwrap();
        assert_eq!(n, HEADER_BUFFER_SIZE + b"r0-s0-b1-payload".len());
        assert_eq!(&buf[HEADER_BUFFER_SIZE..], b"r0-s0-b1-payload");
        assert!(data_remote.read_calls.load(Ordering::Relaxed) > 4);

        // Test premature EOF when remote reports larger size than actual bytes.
        let short_remote = Arc::new(
            ChunkedMemoryRemoteFile::new(
                "hdfs://nn:9000/celeborn/bad",
                data_bytes[..20].to_vec(),
                4,
            )
            .with_reported_len(200),
        );
        let mut bad_reader = DfsPartitionDataReader::new(
            file_info,
            short_remote,
            index_remote,
            HEADER_BUFFER_SIZE,
            INDEX_ENTRY_SIZE,
            None,
        );
        let mut out = BytesMut::with_capacity(512);
        let err = bad_reader.read_buffer(&mut out, 0).unwrap_err();
        assert!(matches!(err, CelebornError::FileCorrupted { .. }));
        assert!(out.is_empty());
    }

    // -----------------------------------------------------------------------
    // RemotePartitionClients Dispatch & TierStorageManager Bridge Tests
    // -----------------------------------------------------------------------

    struct StubTierStorageManager {
        s3_fs: Arc<dyn DfsFileSystem>,
    }

    impl TierStorageManager for StubTierStorageManager {
        fn local_or_dfs_storage_available(&self) -> bool {
            true
        }
        fn create_memory_file_info(
            &self,
            _: &str,
            _: i32,
            _: &str,
            _: &UserIdentifier,
            _: celeborn_proto::domain::PartitionType,
            _: bool,
        ) -> io::Result<Arc<celeborn_proto::file_meta::MemoryFileInfo>> {
            Err(io::Error::other("unused in test"))
        }
        fn create_disk_file(
            &self,
            _: &celeborn_proto::domain::PartitionLocation,
            _: &str,
            _: i32,
            _: &str,
            _: &UserIdentifier,
            _: celeborn_proto::domain::PartitionType,
            _: bool,
            _: Option<StorageType>,
        ) -> io::Result<CreatedDiskFile> {
            Err(io::Error::other("unused in test"))
        }
        fn register_memory_partition_writer(
            &self,
            _: Arc<PartitionDataWriter>,
            _: Arc<celeborn_proto::file_meta::MemoryFileInfo>,
        ) {
        }
        fn unregister_memory_partition_writer_and_file_info(
            &self,
            _: &Arc<celeborn_proto::file_meta::MemoryFileInfo>,
            _: &str,
            _: &str,
        ) {
        }
        fn register_disk_file_partition_writer(
            &self,
            _: Arc<PartitionDataWriter>,
            _: Option<&std::path::Path>,
            _: Arc<DiskFileInfo>,
        ) {
        }
        fn unregister_disk_file_partition_writer_and_file_info(
            &self,
            _: &str,
            _: &str,
            _: Option<&std::path::Path>,
            _: &Arc<DiskFileInfo>,
        ) {
        }
        fn notify_file_info_committed(&self, _: &str, _: &str, _: Arc<DiskFileInfo>) {}
        fn record_evicted_file(&self, _: StorageType) {}
        fn dfs_file_system(&self, storage_type: StorageType) -> Option<Arc<dyn DfsFileSystem>> {
            if storage_type == StorageType::S3 {
                Some(Arc::clone(&self.s3_fs))
            } else {
                None
            }
        }
        fn s3_multipart_upload_shared_state(
            &self,
        ) -> Option<Arc<S3MultipartUploadHandlerSharedState>> {
            None
        }
        fn create_s3_multipart_upload_handler(
            &self,
            _: &str,
        ) -> io::Result<Arc<dyn MultipartUploadHandler>> {
            Err(io::Error::other("unused in test"))
        }
        fn create_oss_multipart_upload_handler(
            &self,
            _: &str,
        ) -> io::Result<Arc<dyn MultipartUploadHandler>> {
            Err(io::Error::other("unused in test"))
        }
    }

    #[test]
    fn remote_clients_extracts_from_tier_storage_manager_and_validates_dispatch() {
        let (data_bytes, index_bytes, _) = build_sample_map_partition();
        let mut objects = BTreeMap::new();
        objects.insert("work/a/0/p0".to_string(), data_bytes);
        objects.insert("work/a/0/p0.index".to_string(), index_bytes);
        let (s3_client, _state) = build_mock_s3_client(objects);

        let stub_sm = StubTierStorageManager {
            s3_fs: Arc::new(S3FileSystemAdapter::new(Arc::new(s3_client))),
        };
        let clients = RemotePartitionClients::from_tier_storage_manager(&stub_sm, None);
        assert!(clients.s3.is_some());
        assert!(clients.hdfs.is_none());
        assert!(clients.oss.is_none());

        // S3 succeeds
        let s3_info = make_disk_file_info("s3a://celeborn-bucket/work/a/0/p0", StorageType::S3, 3);
        assert!(DfsPartitionDataReader::open(s3_info, &clients, HEADER_BUFFER_SIZE, 16).is_ok());

        // Missing HDFS client returns InvalidConfig
        let hdfs_info = make_disk_file_info("hdfs://nn:9000/celeborn/p0", StorageType::Hdfs, 3);
        let err =
            DfsPartitionDataReader::open(hdfs_info, &clients, HEADER_BUFFER_SIZE, 16).unwrap_err();
        assert!(matches!(err, CelebornError::InvalidConfig(_)));

        // Missing OSS client returns InvalidConfig
        let oss_info = make_disk_file_info("oss://my-bucket/work/p0", StorageType::Oss, 3);
        let err =
            DfsPartitionDataReader::open(oss_info, &clients, HEADER_BUFFER_SIZE, 16).unwrap_err();
        assert!(matches!(err, CelebornError::InvalidConfig(_)));

        // Non-DFS storage type returns InvalidConfig
        let hdd_info = make_disk_file_info("/tmp/local-p0", StorageType::Hdd, 3);
        let err =
            DfsPartitionDataReader::open(hdd_info, &clients, HEADER_BUFFER_SIZE, 16).unwrap_err();
        assert!(matches!(err, CelebornError::InvalidConfig(_)));

        // Invalid subpartition range validation
        assert!(index_buffer_size_for_range(-1, 0).is_err());
        assert!(index_buffer_size_for_range(3, 2).is_err());
        assert_eq!(index_buffer_size_for_range(0, 0).unwrap(), 16);
        assert_eq!(index_buffer_size_for_range(2, 5).unwrap(), 64);
    }

    #[tokio::test]
    async fn local_and_dfs_readers_reject_header_plus_payload_capacity_overflow_without_reallocation(
    ) {
        let dir = TempDir::new().unwrap();
        let data_path = dir.path().join("cap-check-part");
        let index_path = dir.path().join("cap-check-part.index");

        // 16-byte header + 56-byte payload = 72 bytes total.
        let payload = vec![0x5Au8; 56];
        let rec = encode_map_record(0, 0, 1, &payload);
        assert_eq!(rec.len(), HEADER_BUFFER_SIZE + 56);
        let idx = encode_index_entries(&[(0, rec.len() as i64)]);
        fs::write(&data_path, &rec).unwrap();
        fs::write(&index_path, &idx).unwrap();

        let local_info = make_disk_file_info(data_path.to_str().unwrap(), StorageType::Hdd, 1);
        let mut local_reader =
            LocalPartitionDataReader::open_for_subpartitions(local_info, 0, 0).unwrap();

        let dfs_info =
            make_disk_file_info("hdfs://nn:9000/celeborn/cap-check", StorageType::Hdfs, 1);
        let mut dfs_reader = DfsPartitionDataReader::new(
            dfs_info,
            Arc::new(ChunkedMemoryRemoteFile::new(
                "hdfs://nn:9000/celeborn/cap-check",
                rec.clone(),
                16,
            )),
            Arc::new(ChunkedMemoryRemoteFile::new(
                "hdfs://nn:9000/celeborn/cap-check.index",
                idx,
                16,
            )),
            HEADER_BUFFER_SIZE,
            INDEX_ENTRY_SIZE,
            None,
        );

        // Case 1: payload (56) <= capacity (64), but header (16) + payload (56) = 72 > 64.
        // Must reject with FileCorrupted without reallocating the buffer.
        {
            let mut buf = BytesMut::with_capacity(64);
            let initial_cap = buf.capacity();
            assert!(initial_cap < HEADER_BUFFER_SIZE + payload.len());
            let err = local_reader.read_buffer(&mut buf, 0).unwrap_err();
            assert!(matches!(err, CelebornError::FileCorrupted { .. }));
            assert!(buf.is_empty());
            assert_eq!(buf.capacity(), initial_cap);

            let err = dfs_reader.read_buffer_async(&mut buf, 0).await.unwrap_err();
            assert!(matches!(err, CelebornError::FileCorrupted { .. }));
            assert!(buf.is_empty());
            assert_eq!(buf.capacity(), initial_cap);
        }

        // Case 2: non-empty buffer where existing len + header + payload > capacity.
        {
            let mut buf = BytesMut::with_capacity(80);
            let initial_cap = buf.capacity();
            let prefix_len = initial_cap - (HEADER_BUFFER_SIZE + payload.len()) + 1;
            buf.extend_from_slice(&vec![0x11u8; prefix_len]);
            let err = local_reader.read_buffer(&mut buf, 0).unwrap_err();
            assert!(matches!(err, CelebornError::FileCorrupted { .. }));
            assert_eq!(buf.len(), prefix_len);
            assert_eq!(buf.capacity(), initial_cap);

            let err = dfs_reader.read_buffer_async(&mut buf, 0).await.unwrap_err();
            assert!(matches!(err, CelebornError::FileCorrupted { .. }));
            assert_eq!(buf.len(), prefix_len);
            assert_eq!(buf.capacity(), initial_cap);
        }

        // Case 3: exact fit (existing len + header + payload == capacity) succeeds with zero growth.
        {
            let mut buf = BytesMut::with_capacity(HEADER_BUFFER_SIZE + payload.len());
            let initial_cap = buf.capacity();
            let prefix_len = initial_cap - (HEADER_BUFFER_SIZE + payload.len());
            buf.extend_from_slice(&vec![0x22u8; prefix_len]);
            let n = local_reader.read_buffer(&mut buf, 0).unwrap();
            assert_eq!(n, HEADER_BUFFER_SIZE + payload.len());
            assert_eq!(buf.capacity(), initial_cap);
            assert_eq!(&buf[prefix_len + HEADER_BUFFER_SIZE..], payload.as_slice());

            buf.clear();
            buf.extend_from_slice(&vec![0x22u8; prefix_len]);
            let n_async = dfs_reader.read_buffer_async(&mut buf, 0).await.unwrap();
            assert_eq!(n_async, HEADER_BUFFER_SIZE + payload.len());
            assert_eq!(buf.capacity(), initial_cap);
            assert_eq!(&buf[prefix_len + HEADER_BUFFER_SIZE..], payload.as_slice());
        }
    }
}
