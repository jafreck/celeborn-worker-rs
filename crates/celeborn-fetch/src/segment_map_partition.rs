//! Multi-subpartition segment-granular `SegmentMapPartitionData` and
//! `SegmentMapPartitionDataReader`.
//!
//! Mirrors Apache Celeborn 0.7.0 worker segment-granular map-partition credit streaming under
//! `#![forbid(unsafe_code)]`:
//! - [`SegmentMapPartitionData`] (`SegmentMapPartitionData.java`): wraps [`MapPartitionData`] to
//!   create [`SegmentMapPartitionDataReader`] instances, initialize segment boundaries on open,
//!   and handle client `PbNotifyRequiredSegment` notifications by updating per-subpartition
//!   demand and scheduling asynchronous data transmission.
//! - [`SegmentMapPartitionDataReader`] (`SegmentMapPartitionDataReader.java`): wraps
//!   [`MapPartitionDataReader`] to inspect each map-partition record's `subPartitionId` and
//!   Flink `EndOfSegment` marker (`dataType == 7` at byte offset 16), insert
//!   [`RecyclableSegmentIdBuffer`] sentinels into the send queue, maintain segmented
//!   [`BacklogAnnouncement`](celeborn_transport::protocol::BacklogAnnouncement) buckets across
//!   non-continuous segments, gate transmission on per-subpartition required segment IDs, and emit
//!   [`SubPartitionReadData`] (`frameType = 25`) frames.

use std::any::Any;
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::Arc;

use byteorder::{BigEndian, ByteOrder};
use bytes::BytesMut;
use celeborn_common::error::{CelebornError, Result};
use celeborn_proto::file_meta::{DiskFileInfo, MapFileMeta};
use celeborn_proto::pb::PbNotifyRequiredSegment;
use celeborn_storage::memory::{
    BufferQueue, BufferRecycler, MemoryManager, MemoryResult, RecyclableBuffer,
    RecyclableSegmentIdBuffer,
};
use celeborn_transport::buffers::ManagedBuffer;
use celeborn_transport::protocol::{RequestMessage, SubPartitionReadData};
use dashmap::DashMap;
use parking_lot::Mutex;
use tracing::{debug, info, warn};

use crate::map_partition::{
    CreditStreamChannel, MapPartitionData, MapPartitionDataReader, PartitionFileSource,
    PartitionReaderHandle, ReadExecutor, ReaderSendState, RecycleStreamByIdFn, RecycleStreamFn,
    StorageFetcherPool,
};
use crate::readers::{PartitionDataReader, RemotePartitionClients, HEADER_BUFFER_SIZE};

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

/// Flink `EndOfSegment` buffer `dataType` byte written immediately after the 16-byte Celeborn
/// map-partition record header (`FlinkShuffleClientImpl#pushDataToLocation`).
///
/// Mirrors `SegmentMapPartitionDataReader.END_OF_SEGMENT_BUFFER_DATA_TYPE`.
pub const END_OF_SEGMENT_BUFFER_DATA_TYPE: u8 = 7;

/// Zero-based byte offset of the Flink buffer `dataType` byte inside a map-partition record:
/// `[subPartitionId: i32][attemptId: i32][batchId: i32][length: i32][dataType: u8]`.
pub const END_OF_SEGMENT_DATA_TYPE_OFFSET: usize = HEADER_BUFFER_SIZE;

// ---------------------------------------------------------------------------
// SegmentReaderState (Protected by SegmentMapPartitionDataReader::segment_state)
// ---------------------------------------------------------------------------

/// Mutable per-reader segment tracking state.
///
/// Lock ordering: whenever both [`MapPartitionDataReader::lock_state`] and `segment_state` are
/// needed simultaneously, `base.lock_state()` is ALWAYS acquired before `segment_state.lock()`,
/// and neither lock is ever held across transport I/O or reader recycling.
struct SegmentReaderState {
    /// Queued per-segment-run backlog counts. Continuous segments share the tail bucket;
    /// non-continuous segments open a new bucket via [`Self::add_new_backlog`].
    backlogs: VecDeque<i32>,
    /// `subPartitionId -> requiredSegmentId` requested by the client via
    /// `PbNotifyRequiredSegment`. Initialized to `-1` for all subpartitions in range.
    sub_partition_required_segment_ids: HashMap<i32, i32>,
    /// Set to `true` once [`SegmentMapPartitionDataReader::update_segment_id`] has run on open.
    has_update_segment_id: bool,
    /// `subPartitionId -> lastSegmentId` of the most recently queued segment sentinel per
    /// subpartition. Initialized to `-1`.
    sub_partition_last_segment_ids: HashMap<i32, i32>,
    /// `subPartitionId -> nextBufferIndex` count of data buffers read so far per subpartition.
    /// Initialized to `0`.
    sub_partition_next_buffer_index: HashMap<i32, i32>,
}

impl SegmentReaderState {
    fn new(start_partition_index: i32, end_partition_index: i32) -> Self {
        let count = usize::try_from(
            i64::from(end_partition_index)
                .saturating_sub(i64::from(start_partition_index))
                .saturating_add(1),
        )
        .unwrap_or(0);
        let mut sub_partition_required_segment_ids = HashMap::with_capacity(count);
        let mut sub_partition_last_segment_ids = HashMap::with_capacity(count);
        let mut sub_partition_next_buffer_index = HashMap::with_capacity(count);

        for sub_id in start_partition_index..=end_partition_index {
            sub_partition_last_segment_ids.insert(sub_id, -1);
            sub_partition_required_segment_ids.insert(sub_id, -1);
            sub_partition_next_buffer_index.insert(sub_id, 0);
        }

        Self {
            backlogs: VecDeque::new(),
            sub_partition_required_segment_ids,
            has_update_segment_id: false,
            sub_partition_last_segment_ids,
            sub_partition_next_buffer_index,
        }
    }

    /// Starts a new zero-initialized backlog bucket at the tail of [`Self::backlogs`].
    #[inline]
    fn add_new_backlog(&mut self) {
        self.backlogs.push_back(0);
    }

    /// Increments the tail backlog bucket by `1`, creating a `[1]` bucket if the queue is empty.
    #[inline]
    fn increase_backlog(&mut self) {
        if let Some(last) = self.backlogs.back_mut() {
            *last = last.saturating_add(1);
        } else {
            self.backlogs.push_back(1);
        }
    }

    /// Skips leading zero buckets and polls the first non-zero backlog bucket, or returns `0`
    /// if none remain.
    fn poll_backlog(&mut self) -> i32 {
        while matches!(self.backlogs.front(), Some(&0)) {
            self.backlogs.pop_front();
        }
        self.backlogs.pop_front().unwrap_or(0)
    }
}

// ---------------------------------------------------------------------------
// SegmentMapPartitionDataReader
// ---------------------------------------------------------------------------

/// Segment-granular map-partition stream reader supporting multiple subpartitions,
/// `PbNotifyRequiredSegment` demand gating, segmented backlog announcements, and
/// [`SubPartitionReadData`] (`frameType = 25`) frame emission.
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.storage.segment.SegmentMapPartitionDataReader`.
pub struct SegmentMapPartitionDataReader {
    base: MapPartitionDataReader,
    start_partition_index: i32,
    end_partition_index: i32,
    segment_state: Mutex<SegmentReaderState>,
}

impl fmt::Debug for SegmentMapPartitionDataReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let seg = self.segment_state.lock();
        f.debug_struct("SegmentMapPartitionDataReader")
            .field("start_partition_index", &self.start_partition_index)
            .field("end_partition_index", &self.end_partition_index)
            .field("stream_id", &self.base.stream_id())
            .field("credits", &self.base.credits())
            .field("num_in_use_buffers", &self.base.num_in_use_buffers())
            .field("has_update_segment_id", &seg.has_update_segment_id)
            .field("backlogs", &seg.backlogs)
            .finish()
    }
}

impl fmt::Display for SegmentMapPartitionDataReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "SegmentMapPartitionDataReader{{startPartitionIndex={}, endPartitionIndex={}, streamId={}}}",
            self.start_partition_index,
            self.end_partition_index,
            self.base.stream_id()
        )
    }
}

impl SegmentMapPartitionDataReader {
    /// Creates a new [`SegmentMapPartitionDataReader`] for subpartitions
    /// `[start_partition_index, end_partition_index]`.
    pub fn new(
        start_partition_index: i32,
        end_partition_index: i32,
        file_info: Arc<DiskFileInfo>,
        stream_id: i64,
        associated_channel: Arc<dyn CreditStreamChannel>,
        recycle_stream: RecycleStreamFn,
    ) -> Result<Self> {
        let base = MapPartitionDataReader::new(
            start_partition_index,
            end_partition_index,
            file_info,
            stream_id,
            associated_channel,
            recycle_stream,
        )?;
        Ok(Self {
            base,
            start_partition_index,
            end_partition_index,
            segment_state: Mutex::new(SegmentReaderState::new(
                start_partition_index,
                end_partition_index,
            )),
        })
    }

    /// Lazily opens underlying data/index files from `source` and initializes segment-id
    /// sentinels via [`Self::update_segment_id`].
    pub fn open_from_source(&self, source: &PartitionFileSource) -> Result<()> {
        self.base.open_from_source(source)?;
        self.update_segment_id();
        Ok(())
    }

    /// Lazily opens using a pre-constructed [`PartitionDataReader`] and initializes segment-id
    /// sentinels via [`Self::update_segment_id`].
    pub fn open_with_reader(&self, reader: Box<dyn PartitionDataReader>) -> Result<()> {
        self.base.open_with_reader(reader)?;
        self.update_segment_id();
        Ok(())
    }

    /// Reads buffers from `buffer_queue` into this reader's send queue using segment-aware
    /// buffer queueing ([`Self::add_buffer`]) and backlog notification
    /// ([`Self::try_notify_backlog`]).
    pub fn read_data(
        &self,
        buffer_queue: &BufferQueue,
        buffer_recycler: BufferRecycler,
    ) -> Result<()> {
        self.base.read_data_with(
            buffer_queue,
            buffer_recycler,
            |buffer, recycler| self.add_buffer(buffer, recycler),
            |num_data_buffers| self.try_notify_backlog(num_data_buffers),
        )
    }

    /// Sends the next non-zero segmented backlog count to the consumer.
    ///
    /// Unlike [`MapPartitionDataReader::try_notify_backlog`], this ignores `num_data_buffers`
    /// and polls from the segment-aware `backlogs` deque instead.
    pub fn try_notify_backlog(&self, _num_data_buffers: i32) {
        self.notify_backlog(self.get_backlog());
    }

    /// Emits queued buffers gated by each subpartition's required segment ID and available
    /// credits, recycling the reader once reading has finished and the send queue is empty.
    pub fn send_data(&self) {
        let _send_guard = self.base.lock_send();
        loop {
            enum SendStep {
                SkipNotUpdated,
                Break,
                Send {
                    backlog_to_notify: i32,
                    buffer: Option<RecyclableBuffer>,
                },
            }

            let step = {
                let mut state = self.base.lock_state();
                let mut seg = self.segment_state.lock();

                if !seg.has_update_segment_id {
                    debug!(
                        stream_id = self.base.stream_id(),
                        "The required segment id is not updated for {}, skip sending data.",
                        self.base.stream_id()
                    );
                    SendStep::SkipNotUpdated
                } else {
                    // Verify if the client requires the segmentId of the queued head marker(s).
                    let mut break_loop = false;
                    while let Some(front) = state.buffers_to_send.front() {
                        let Some(segment_id) = front.get_segment_id() else {
                            break;
                        };
                        let sub_partition_id = front.sub_partition_id();
                        let required_segment_id = seg
                            .sub_partition_required_segment_ids
                            .get(&sub_partition_id)
                            .copied()
                            .unwrap_or(-1);
                        if segment_id != required_segment_id {
                            info!(
                                stream_id = self.base.stream_id(),
                                sub_partition_id,
                                segment_id,
                                required_segment_id,
                                reader = %self,
                                "The queued head buffer is not the required segment id, do not sent it. \
                                 details: streamId {}, subPartitionId: {}, current segment id: {}, \
                                 required segment id: {}, reader: {}",
                                self.base.stream_id(),
                                sub_partition_id,
                                segment_id,
                                required_segment_id,
                                self
                            );
                            break_loop = true;
                            break;
                        }
                        state.buffers_to_send.pop_front();
                    }

                    if break_loop || state.is_closing() || state.buffers_to_send.is_empty() {
                        SendStep::Break
                    } else {
                        let num_credit = self.base.credits();
                        let buffer = if num_credit > 0 {
                            state.buffers_to_send.pop_front()
                        } else {
                            None
                        };
                        let backlog_to_notify = if num_credit <= 1 {
                            seg.poll_backlog()
                        } else {
                            0
                        };
                        SendStep::Send {
                            backlog_to_notify,
                            buffer,
                        }
                    }
                }
            };

            match step {
                SendStep::SkipNotUpdated => return,
                SendStep::Break => break,
                SendStep::Send {
                    backlog_to_notify,
                    buffer,
                } => {
                    if backlog_to_notify != 0 {
                        self.notify_backlog(backlog_to_notify);
                    }
                    let Some(buffer) = buffer else {
                        break;
                    };
                    if buffer.is_segment_id_buffer() {
                        warn!(
                            "Wrong type of buffer, the RecyclableSegmentIdBuffer is not expected."
                        );
                        return;
                    }
                    self.base.send_data_internal_with(
                        buffer,
                        |stream_id, sub_partition_id, body| {
                            self.generate_read_data_message(stream_id, sub_partition_id, body)
                        },
                    );
                }
            }
        }

        self.base.try_recycle_reader();
    }

    /// Inspects `buffer`'s 16-byte big-endian record header (`subPartitionId`) and Flink
    /// `EndOfSegment` byte (at offset 16 when `map_file_meta.has_partition_segment_ids()` is
    /// true), queues the buffer with its `subPartitionId`, updates segmented backlogs, and
    /// inserts the next [`RecyclableSegmentIdBuffer`] sentinel on segment boundaries.
    pub fn add_buffer(&self, buffer: BytesMut, buffer_recycler: BufferRecycler) -> Result<()> {
        if buffer.len() < 4 {
            let err = CelebornError::file_corrupted(format!(
                "Segment record too short ({} bytes) for stream {}",
                buffer.len(),
                self.base.stream_id()
            ));
            self.reject_corrupted_buffer(buffer, buffer_recycler, &err);
            return Err(err);
        }

        let sub_partition_id = BigEndian::read_i32(&buffer[0..4]);
        let is_end_of_segment = match self.is_end_of_segment(&buffer, sub_partition_id) {
            Ok(flag) => flag,
            Err(err) => {
                self.reject_corrupted_buffer(buffer, buffer_recycler, &err);
                return Err(err);
            }
        };

        let is_closing = {
            let mut state = self.base.lock_state();
            if !state.is_closing() {
                let mut seg = self.segment_state.lock();
                state.buffers_to_send.push_back(RecyclableBuffer::new(
                    buffer,
                    sub_partition_id,
                    buffer_recycler,
                ));
                seg.increase_backlog();
                *seg.sub_partition_next_buffer_index
                    .entry(sub_partition_id)
                    .or_insert(0) += 1;
                if is_end_of_segment {
                    self.update_segment_id_locked(&mut state, &mut seg, sub_partition_id);
                }
                return Ok(());
            }
            true
        };

        debug_assert!(is_closing);
        // Delegate to `push_data_buffer`, which sees `is_closing() == true`, recycles `buffer`,
        // decrements `num_in_use_buffers`, and returns the closed-reader error.
        self.base
            .push_data_buffer(buffer, sub_partition_id, buffer_recycler)
    }

    fn reject_corrupted_buffer(
        &self,
        buffer: BytesMut,
        buffer_recycler: BufferRecycler,
        err: &CelebornError,
    ) {
        // Notify consumer once and release existing queued buffers without sending
        // `PbBufferStreamEnd`, then recycle `buffer` and balance `num_in_use_buffers` if this
        // buffer was counted by `read_data_with`.
        self.base.recycle_on_error(err);
        if self.base.num_in_use_buffers() > 0 {
            let _ = self.base.push_data_buffer(buffer, -1, buffer_recycler);
        } else {
            buffer_recycler.recycle(buffer);
        }
    }

    /// Polls the next queued buffer if credits are available and notifies the next non-zero
    /// backlog when `credits <= 1`.
    pub fn fetch_buffer_to_send(&self) -> Option<RecyclableBuffer> {
        let (buffer, backlog_to_notify) = {
            let mut state = self.base.lock_state();
            if state.is_closing() || state.buffers_to_send.is_empty() {
                return None;
            }
            let num_credit = self.base.credits();
            let buffer = if num_credit > 0 {
                state.buffers_to_send.pop_front()
            } else {
                None
            };
            let backlog_to_notify = if num_credit <= 1 {
                self.segment_state.lock().poll_backlog()
            } else {
                0
            };
            (buffer, backlog_to_notify)
        };

        if backlog_to_notify != 0 {
            self.notify_backlog(backlog_to_notify);
        }
        buffer
    }

    /// Sends a [`BacklogAnnouncement`](celeborn_transport::protocol::BacklogAnnouncement) unless
    /// `backlog == 0`.
    pub fn notify_backlog(&self, backlog: i32) {
        if backlog == 0 {
            return;
        }
        self.base.notify_backlog(backlog);
    }

    /// Checks whether `buffer` (already known to have `sub_partition_id` in bytes `0..4`) carries
    /// Flink's `EndOfSegment` data type byte (`7`) at byte offset `16`.
    fn is_end_of_segment(&self, buffer: &[u8], sub_partition_id: i32) -> Result<bool> {
        if sub_partition_id < self.start_partition_index
            || sub_partition_id > self.end_partition_index
        {
            return Err(CelebornError::file_corrupted(format!(
                "subPartitionId {} out of range [{}, {}] for stream {}",
                sub_partition_id,
                self.start_partition_index,
                self.end_partition_index,
                self.base.stream_id()
            )));
        }
        if self.base.map_file_meta().has_partition_segment_ids() {
            if buffer.len() <= END_OF_SEGMENT_DATA_TYPE_OFFSET {
                return Err(CelebornError::file_corrupted(format!(
                    "Segment buffer too short ({} bytes, expected > {}) for stream {} subPartitionId {}",
                    buffer.len(),
                    END_OF_SEGMENT_DATA_TYPE_OFFSET,
                    self.base.stream_id(),
                    sub_partition_id
                )));
            }
            Ok(buffer[END_OF_SEGMENT_DATA_TYPE_OFFSET] == END_OF_SEGMENT_BUFFER_DATA_TYPE)
        } else {
            Ok(false)
        }
    }

    fn get_backlog(&self) -> i32 {
        self.segment_state.lock().poll_backlog()
    }

    fn update_segment_id_locked(
        &self,
        state: &mut ReaderSendState,
        seg: &mut SegmentReaderState,
        sub_partition_id: i32,
    ) {
        let next_buffer_index = seg
            .sub_partition_next_buffer_index
            .get(&sub_partition_id)
            .copied()
            .unwrap_or(0);
        let Some(segment_id) = self
            .base
            .map_file_meta()
            .segment_id_by_first_buffer_index(sub_partition_id, next_buffer_index)
        else {
            return;
        };

        if segment_id != -1 {
            // For continuous segments, share the same backlog bucket.
            let last_segment_id = seg
                .sub_partition_last_segment_ids
                .get(&sub_partition_id)
                .copied()
                .unwrap_or(-1);
            if segment_id == 0
                || (segment_id != last_segment_id
                    && Some(segment_id) != last_segment_id.checked_add(1))
            {
                seg.add_new_backlog();
            }
            seg.sub_partition_last_segment_ids
                .insert(sub_partition_id, segment_id);
        }

        debug!(
            sub_partition_id,
            segment_id,
            reader = %self,
            "Insert a buffer to indicate the current segment id subPartitionId={}, segmentId={} for {}.",
            sub_partition_id,
            segment_id,
            self
        );

        // Insert segment-id sentinel ahead of the buffers belonging to this segment.
        state.buffers_to_send.push_back(
            RecyclableSegmentIdBuffer::new(sub_partition_id, segment_id).into_recyclable_buffer(),
        );
    }

    /// Constructs a [`SubPartitionReadData`] (`frameType = 25`) wire message for a data buffer.
    pub fn generate_read_data_message(
        &self,
        stream_id: i64,
        sub_partition_id: i32,
        body: ManagedBuffer,
    ) -> RequestMessage {
        RequestMessage::SubPartitionReadData(SubPartitionReadData::new(
            stream_id,
            sub_partition_id,
            body,
        ))
    }

    /// Updates the client-required segment ID for `sub_partition_id`.
    pub fn notify_required_segment_id(&self, segment_id: i32, sub_partition_id: i32) {
        let mut seg = self.segment_state.lock();
        debug!(
            segment_id,
            reader = %self,
            sub_partition_id,
            "Update the required segment id to {}, {}, subPartitionId: {}",
            segment_id,
            self,
            sub_partition_id
        );
        seg.sub_partition_required_segment_ids
            .insert(sub_partition_id, segment_id);
    }

    /// Marks segment IDs initialized and inserts initial [`RecyclableSegmentIdBuffer`] markers
    /// for all subpartitions in `[start_partition_index, end_partition_index]` that have not yet
    /// observed a non-negative segment ID.
    pub fn update_segment_id(&self) {
        let mut state = self.base.lock_state();
        let mut seg = self.segment_state.lock();
        seg.has_update_segment_id = true;
        for sub_partition_id in self.start_partition_index..=self.end_partition_index {
            let last_seg = seg
                .sub_partition_last_segment_ids
                .get(&sub_partition_id)
                .copied()
                .unwrap_or(-1);
            if last_seg < 0 {
                self.update_segment_id_locked(&mut state, &mut seg, sub_partition_id);
            }
        }
    }

    // -- Delegated MapPartitionDataReader Accessors & Lifecycle --

    /// Adds `credit` to this reader's available send credits.
    #[inline]
    pub fn add_credit(&self, credit: i32) {
        self.base.add_credit(credit);
    }

    /// Returns the current credit count.
    #[inline]
    pub fn credits(&self) -> i32 {
        self.base.credits()
    }

    /// Returns the current data-file offset used to prioritize readers in ascending IO order.
    #[inline]
    pub fn priority(&self) -> u64 {
        self.base.priority()
    }

    /// Returns `true` if this reader has neither finished reading nor been released.
    #[inline]
    pub fn should_read_data(&self) -> bool {
        self.base.should_read_data()
    }

    /// Returns `true` if unread bytes remain in the current/subsequent partition regions.
    #[inline]
    pub fn has_remaining(&self) -> bool {
        self.base.has_remaining()
    }

    /// Releases this reader and schedules stream cleanup via `recycle_stream` at most once.
    #[inline]
    pub fn recycle(&self) {
        self.base.recycle();
    }

    /// Notifies the consumer of `err` (once), suppresses `PbBufferStreamEnd`, and recycles.
    #[inline]
    pub fn recycle_on_error(&self, err: &CelebornError) {
        self.base.recycle_on_error(err);
    }

    /// Releases queued buffers and optionally emits `PbBufferStreamEnd`.
    #[inline]
    pub fn release(&self) {
        self.base.release();
    }

    /// Returns `true` once [`Self::release`] has completed and every in-use buffer has been
    /// returned to the pool.
    #[inline]
    pub fn is_finished(&self) -> bool {
        self.base.is_finished()
    }

    /// Returns `true` if [`Self::release`] has started or completed.
    #[inline]
    pub fn is_released(&self) -> bool {
        self.base.is_released()
    }

    /// Returns this reader's stream ID.
    #[inline]
    pub fn stream_id(&self) -> i64 {
        self.base.stream_id()
    }

    /// Returns the inclusive start subpartition index.
    #[inline]
    pub fn start_partition_index(&self) -> i32 {
        self.start_partition_index
    }

    /// Returns the inclusive end subpartition index.
    #[inline]
    pub fn end_partition_index(&self) -> i32 {
        self.end_partition_index
    }

    /// Returns the associated [`DiskFileInfo`].
    #[inline]
    pub fn file_info(&self) -> &Arc<DiskFileInfo> {
        self.base.file_info()
    }

    /// Returns the associated [`MapFileMeta`].
    #[inline]
    pub fn map_file_meta(&self) -> &MapFileMeta {
        self.base.map_file_meta()
    }

    /// Returns the current in-use read buffer count.
    #[inline]
    pub fn num_in_use_buffers(&self) -> i32 {
        self.base.num_in_use_buffers()
    }

    /// Number of entries (data + segment-id sentinels) currently queued in `buffers_to_send`.
    #[inline]
    pub fn num_buffers_to_send(&self) -> usize {
        self.base.num_buffers_to_send()
    }

    /// Returns a reference to the underlying [`MapPartitionDataReader`].
    #[inline]
    pub fn base(&self) -> &MapPartitionDataReader {
        &self.base
    }

    /// Returns `true` once [`Self::update_segment_id`] has executed.
    pub fn has_updated_segment_id(&self) -> bool {
        self.segment_state.lock().has_update_segment_id
    }

    /// Returns the currently required segment ID for `sub_partition_id`, if tracked.
    pub fn required_segment_id(&self, sub_partition_id: i32) -> Option<i32> {
        self.segment_state
            .lock()
            .sub_partition_required_segment_ids
            .get(&sub_partition_id)
            .copied()
    }

    /// Returns the last queued segment ID for `sub_partition_id`, if tracked.
    pub fn last_segment_id(&self, sub_partition_id: i32) -> Option<i32> {
        self.segment_state
            .lock()
            .sub_partition_last_segment_ids
            .get(&sub_partition_id)
            .copied()
    }

    /// Returns the next buffer index for `sub_partition_id`, if tracked.
    pub fn next_buffer_index(&self, sub_partition_id: i32) -> Option<i32> {
        self.segment_state
            .lock()
            .sub_partition_next_buffer_index
            .get(&sub_partition_id)
            .copied()
    }

    /// Snapshot of pending segmented backlog buckets (primarily for diagnostics and tests).
    pub fn pending_backlogs(&self) -> Vec<i32> {
        self.segment_state.lock().backlogs.iter().copied().collect()
    }
}

impl PartitionReaderHandle for SegmentMapPartitionDataReader {
    #[inline]
    fn as_any(&self) -> &dyn Any {
        self
    }

    #[inline]
    fn as_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
        self
    }

    #[inline]
    fn stream_id(&self) -> i64 {
        self.base.stream_id()
    }

    #[inline]
    fn should_read_data(&self) -> bool {
        self.base.should_read_data()
    }

    fn open_from_source(&self, source: &PartitionFileSource) -> Result<()> {
        SegmentMapPartitionDataReader::open_from_source(self, source)
    }

    #[inline]
    fn priority(&self) -> u64 {
        self.base.priority()
    }

    fn read_data(&self, buffer_queue: &BufferQueue, buffer_recycler: BufferRecycler) -> Result<()> {
        SegmentMapPartitionDataReader::read_data(self, buffer_queue, buffer_recycler)
    }

    #[inline]
    fn add_credit(&self, num_credit: i32) {
        self.base.add_credit(num_credit);
    }

    #[inline]
    fn credits(&self) -> i32 {
        self.base.credits()
    }

    fn send_data(&self) {
        SegmentMapPartitionDataReader::send_data(self);
    }

    fn recycle_on_error(&self, err: &CelebornError) {
        self.base.recycle_on_error(err);
    }

    fn release(&self) {
        self.base.release();
    }

    fn is_finished(&self) -> bool {
        self.base.is_finished()
    }

    #[inline]
    fn file_info(&self) -> &Arc<DiskFileInfo> {
        self.base.file_info()
    }
}

// ---------------------------------------------------------------------------
// SegmentMapPartitionData
// ---------------------------------------------------------------------------

/// Segment-granular map-partition read coordinator managing [`SegmentMapPartitionDataReader`]
/// streams and client `PbNotifyRequiredSegment` notifications over a shared [`MapPartitionData`].
///
/// Mirrors `org.apache.celeborn.service.deploy.worker.storage.segment.SegmentMapPartitionData`.
pub struct SegmentMapPartitionData {
    inner: Arc<MapPartitionData>,
}

impl fmt::Debug for SegmentMapPartitionData {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SegmentMapPartitionData")
            .field("file_path", &self.inner.disk_file_info().file_path())
            .field("readers", &self.inner.reader_count())
            .field("is_released", &self.inner.is_released())
            .field("buffer_queue", self.inner.buffer_queue())
            .finish()
    }
}

impl fmt::Display for SegmentMapPartitionData {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "SegmentMapPartitionData{{filePath={}}}",
            self.inner.disk_file_info().file_path()
        )
    }
}

impl SegmentMapPartitionData {
    /// Opens `disk_file_info` (local disk or DFS via `remote_clients`) and creates a
    /// [`SegmentMapPartitionData`] coordinator backed by [`MapPartitionData`].
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        min_read_buffers: usize,
        max_read_buffers: usize,
        storage_fetcher_pool: &StorageFetcherPool,
        threads_per_mount_point: usize,
        disk_file_info: Arc<DiskFileInfo>,
        recycle_stream: RecycleStreamByIdFn,
        min_buffers_to_trigger_read: usize,
        memory_manager: Arc<MemoryManager>,
        remote_clients: Option<&RemotePartitionClients>,
    ) -> Result<Arc<Self>> {
        let inner = MapPartitionData::new(
            min_read_buffers,
            max_read_buffers,
            storage_fetcher_pool,
            threads_per_mount_point,
            disk_file_info,
            recycle_stream,
            min_buffers_to_trigger_read,
            memory_manager,
            remote_clients,
        )?;
        Ok(Arc::new(Self { inner }))
    }

    /// Async variant of [`Self::new`] for opening remote HDFS/S3/OSS files without blocking an
    /// async worker thread.
    #[allow(clippy::too_many_arguments)]
    pub async fn open_async(
        min_read_buffers: usize,
        max_read_buffers: usize,
        storage_fetcher_pool: &StorageFetcherPool,
        threads_per_mount_point: usize,
        disk_file_info: Arc<DiskFileInfo>,
        recycle_stream: RecycleStreamByIdFn,
        min_buffers_to_trigger_read: usize,
        memory_manager: Arc<MemoryManager>,
        remote_clients: Option<&RemotePartitionClients>,
    ) -> Result<Arc<Self>> {
        let inner = MapPartitionData::open_async(
            min_read_buffers,
            max_read_buffers,
            storage_fetcher_pool,
            threads_per_mount_point,
            disk_file_info,
            recycle_stream,
            min_buffers_to_trigger_read,
            memory_manager,
            remote_clients,
        )
        .await?;
        Ok(Arc::new(Self { inner }))
    }

    /// Constructs a [`SegmentMapPartitionData`] from an already-opened [`PartitionFileSource`].
    #[allow(clippy::too_many_arguments)]
    pub fn with_file_source(
        min_read_buffers: usize,
        max_read_buffers: usize,
        storage_fetcher_pool: &StorageFetcherPool,
        threads_per_mount_point: usize,
        disk_file_info: Arc<DiskFileInfo>,
        recycle_stream: RecycleStreamByIdFn,
        min_buffers_to_trigger_read: usize,
        memory_manager: Arc<MemoryManager>,
        file_source: PartitionFileSource,
    ) -> Result<Arc<Self>> {
        let inner = MapPartitionData::with_file_source(
            min_read_buffers,
            max_read_buffers,
            storage_fetcher_pool,
            threads_per_mount_point,
            disk_file_info,
            recycle_stream,
            min_buffers_to_trigger_read,
            memory_manager,
            file_source,
        )?;
        Ok(Arc::new(Self { inner }))
    }

    /// Wraps an existing [`MapPartitionData`] as a [`SegmentMapPartitionData`].
    #[inline]
    pub fn from_inner(inner: Arc<MapPartitionData>) -> Arc<Self> {
        Arc::new(Self { inner })
    }

    /// Returns a reference to the underlying [`MapPartitionData`].
    #[inline]
    pub fn as_map_partition_data(&self) -> &Arc<MapPartitionData> {
        &self.inner
    }

    /// Creates and registers a [`SegmentMapPartitionDataReader`] for
    /// `[start_sub_index, end_sub_index]`.
    pub fn setup_data_partition_reader(
        &self,
        start_sub_index: i32,
        end_sub_index: i32,
        stream_id: i64,
        channel: Arc<dyn CreditStreamChannel>,
    ) -> Result<Arc<SegmentMapPartitionDataReader>> {
        let recycle_cb = Arc::clone(self.inner.recycle_stream_fn());
        let reader = Arc::new(SegmentMapPartitionDataReader::new(
            start_sub_index,
            end_sub_index,
            Arc::clone(self.inner.disk_file_info()),
            stream_id,
            channel,
            Arc::new(move || recycle_cb(stream_id)),
        )?);
        debug!(
            start_sub_index,
            end_sub_index,
            stream_id,
            "Setup data partition reader from {} to {} with streamId {}",
            start_sub_index,
            end_sub_index,
            stream_id
        );
        self.inner.insert_reader(
            stream_id,
            Arc::clone(&reader) as Arc<dyn PartitionReaderHandle>,
        );
        Ok(reader)
    }

    /// Opens `reader` against this partition's shared [`PartitionFileSource`] and ensures
    /// segment IDs are initialized on [`SegmentMapPartitionDataReader`].
    pub fn open_reader(&self, reader: &dyn PartitionReaderHandle) -> Result<()> {
        self.inner.open_reader(reader)?;
        if reader
            .as_any()
            .downcast_ref::<SegmentMapPartitionDataReader>()
            .is_none()
        {
            warn!("openReader only expects SegmentMapPartitionDataReader.");
        }
        Ok(())
    }

    /// Records the client's required `segment_id` for `(stream_id, sub_partition_id)` and
    /// schedules asynchronous [`SegmentMapPartitionDataReader::send_data`] on this partition's
    /// mount-point [`ReadExecutor`].
    pub fn notify_required_segment_id(
        &self,
        segment_id: i32,
        stream_id: i64,
        sub_partition_id: i32,
    ) {
        let Some(stream_reader) = self
            .inner
            .get_typed_reader::<SegmentMapPartitionDataReader>(stream_id)
        else {
            warn!(
                stream_id,
                sub_partition_id,
                segment_id,
                "notifyRequiredSegmentId only expects non-null SegmentMapPartitionDataReader."
            );
            return;
        };

        stream_reader.notify_required_segment_id(segment_id, sub_partition_id);

        // After notifying the required segment id, try to send queued data again.
        let reader_for_send = Arc::clone(&stream_reader);
        let submitted = self.inner.read_executor().submit(move || {
            reader_for_send.send_data();
        });
        if !submitted {
            warn!(
                stream_id,
                sub_partition_id,
                segment_id,
                "Failed to schedule send_data after notifyRequiredSegmentId: read executor rejected task"
            );
        }
    }

    /// Convenience adapter for handling a decoded [`PbNotifyRequiredSegment`] control message.
    #[inline]
    pub fn notify_required_segment(&self, msg: &PbNotifyRequiredSegment) {
        self.notify_required_segment_id(
            msg.required_segment_id,
            msg.stream_id,
            msg.sub_partition_id,
        );
    }

    // -- Delegated MapPartitionData Operations --

    /// Requests the initial batch of read buffers on first stream registration, or triggers a
    /// read pass for subsequent streams sharing this partition.
    #[inline]
    pub fn try_request_buffer_or_read(&self) {
        self.inner.try_request_buffer_or_read();
    }

    /// Callback delivered by `ReadBufferDispatcher` when requested read buffers arrive or fail.
    #[inline]
    pub fn on_buffer(&self, result: MemoryResult<Vec<BytesMut>>) {
        self.inner.on_buffer(result);
    }

    /// Returns a consumed read buffer to this partition's [`BufferQueue`].
    #[inline]
    pub fn recycle(&self, buffer: BytesMut) {
        self.inner.recycle(buffer);
    }

    /// Runs a serialized IO pass opening readers and reading data into their send queues.
    #[inline]
    pub fn read_buffers(&self) {
        self.inner.read_buffers();
    }

    /// Creates a cycle-safe [`BufferRecycler`] returning buffers to this partition.
    #[inline]
    pub fn make_buffer_recycler(&self) -> BufferRecycler {
        self.inner.make_buffer_recycler()
    }

    /// Adds `num_credit` to the reader for `stream_id` and schedules asynchronous `send_data()`.
    #[inline]
    pub fn add_reader_credit(&self, num_credit: i32, stream_id: i64) {
        self.inner.add_reader_credit(num_credit, stream_id);
    }

    /// Coalesced trigger submitting at most one pending [`Self::read_buffers`] task onto the
    /// mount-point [`ReadExecutor`].
    #[inline]
    pub fn trigger_read(&self) {
        self.inner.trigger_read();
    }

    /// Looks up a registered reader handle by `stream_id`.
    #[inline]
    pub fn get_stream_reader(&self, stream_id: i64) -> Option<Arc<dyn PartitionReaderHandle>> {
        self.inner.get_stream_reader(stream_id)
    }

    /// Looks up a registered [`SegmentMapPartitionDataReader`] by `stream_id`.
    #[inline]
    pub fn get_segment_reader(&self, stream_id: i64) -> Option<Arc<SegmentMapPartitionDataReader>> {
        self.inner
            .get_typed_reader::<SegmentMapPartitionDataReader>(stream_id)
    }

    /// Releases the reader for `stream_id` and removes it once all in-use buffers are returned.
    #[inline]
    pub fn release_reader(&self, stream_id: i64) -> bool {
        self.inner.release_reader(stream_id)
    }

    /// Closes this partition: releases the [`BufferQueue`], drops opened file handles, and
    /// unregisters from [`MemoryManager`].
    #[inline]
    pub fn close(&self) {
        self.inner.close();
    }

    /// Handles [`MemoryManager`] per-partition read-buffer memory budget changes.
    #[inline]
    pub fn on_change(&self, new_memory_target: i64) {
        self.inner.on_change(new_memory_target);
    }

    /// Snapshot of currently registered reader handles without holding `DashMap` locks.
    #[inline]
    pub fn snapshot_readers(&self) -> Vec<Arc<dyn PartitionReaderHandle>> {
        self.inner.snapshot_readers()
    }

    /// Returns a reference to the underlying `DashMap` of active readers.
    #[inline]
    pub fn readers(&self) -> &DashMap<i64, Arc<dyn PartitionReaderHandle>> {
        self.inner.readers()
    }

    /// Number of currently active readers on this partition.
    #[inline]
    pub fn reader_count(&self) -> usize {
        self.inner.reader_count()
    }

    /// Returns `true` if no active readers remain.
    #[inline]
    pub fn is_readers_empty(&self) -> bool {
        self.inner.is_readers_empty()
    }

    /// Returns the associated [`DiskFileInfo`].
    #[inline]
    pub fn disk_file_info(&self) -> &Arc<DiskFileInfo> {
        self.inner.disk_file_info()
    }

    /// Returns the associated [`MapFileMeta`].
    #[inline]
    pub fn map_file_meta(&self) -> &MapFileMeta {
        self.inner.map_file_meta()
    }

    /// Returns the mount-point [`ReadExecutor`].
    #[inline]
    pub fn read_executor(&self) -> &Arc<ReadExecutor> {
        self.inner.read_executor()
    }

    /// Returns a reference to this partition's [`BufferQueue`].
    #[inline]
    pub fn buffer_queue(&self) -> &BufferQueue {
        self.inner.buffer_queue()
    }

    /// Returns the associated [`MemoryManager`].
    #[inline]
    pub fn memory_manager(&self) -> &Arc<MemoryManager> {
        self.inner.memory_manager()
    }

    /// Returns `true` once [`Self::close`] has been called.
    #[inline]
    pub fn is_released(&self) -> bool {
        self.inner.is_released()
    }
}

// ---------------------------------------------------------------------------
// Unit Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    use std::fs;
    use std::path::Path;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use bytes::Bytes;
    use celeborn_common::conf::CelebornConf;
    use celeborn_common::transport_conf::TransportConf;
    use celeborn_proto::domain::{StorageType, UserIdentifier};
    use celeborn_proto::file_meta::FileMeta;
    use celeborn_proto::pb::{MessageType as ProtoMessageType, PbBufferStreamEnd, StreamType};
    use celeborn_proto::TransportMessage;
    use celeborn_storage::memory::MemoryManagerOptions;
    use celeborn_storage::remote::RemoteStorageResult;
    use celeborn_transport::client::{ConnectionOptions, TransportClient};
    use celeborn_transport::protocol::{Message, MessageType, TransportFrameDecoder};
    use futures::future::BoxFuture;
    use tempfile::tempdir;
    use tokio::io::AsyncReadExt;

    use crate::readers::RemotePartitionFile;

    // -----------------------------------------------------------------------
    // Test Helpers
    // -----------------------------------------------------------------------

    #[derive(Default)]
    struct RecordingChannel {
        messages: Mutex<Vec<RequestMessage>>,
        active: AtomicBool,
        fail_next_sub_reads: AtomicUsize,
        fail_closed: AtomicBool,
    }

    impl RecordingChannel {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                messages: Mutex::new(Vec::new()),
                active: AtomicBool::new(true),
                fail_next_sub_reads: AtomicUsize::new(0),
                fail_closed: AtomicBool::new(false),
            })
        }

        fn messages(&self) -> Vec<RequestMessage> {
            self.messages.lock().clone()
        }

        fn sub_partition_reads(&self) -> Vec<(i64, i32, Vec<u8>)> {
            self.messages
                .lock()
                .iter()
                .filter_map(|m| match m {
                    RequestMessage::SubPartitionReadData(r) => Some((
                        r.stream_id(),
                        r.sub_partition_id(),
                        r.body().to_bytes().unwrap_or_default().to_vec(),
                    )),
                    _ => None,
                })
                .collect()
        }

        fn backlogs(&self) -> Vec<(i64, i32)> {
            self.messages
                .lock()
                .iter()
                .filter_map(|m| match m {
                    RequestMessage::BacklogAnnouncement(b) => Some((b.stream_id(), b.backlog())),
                    _ => None,
                })
                .collect()
        }

        fn transport_errors(&self) -> Vec<(i64, String)> {
            self.messages
                .lock()
                .iter()
                .filter_map(|m| match m {
                    RequestMessage::TransportableError(e) => {
                        Some((e.stream_id(), e.error_message_str().to_string()))
                    }
                    _ => None,
                })
                .collect()
        }

        fn stream_ends(&self) -> Vec<PbBufferStreamEnd> {
            self.messages
                .lock()
                .iter()
                .filter_map(|m| match m {
                    RequestMessage::RpcRequest(req) => {
                        let bytes = req.body().to_bytes().ok()?;
                        let tm = TransportMessage::from_bytes(bytes).ok()?;
                        if tm.message_type() == Some(ProtoMessageType::BufferStreamEnd) {
                            tm.parse_payload::<PbBufferStreamEnd>().ok()
                        } else {
                            None
                        }
                    }
                    _ => None,
                })
                .collect()
        }

        fn fail_next_sub_partition_read(&self, count: usize) {
            self.fail_next_sub_reads.store(count, Ordering::Release);
        }

        fn set_fail_closed(&self, closed: bool) {
            self.fail_closed.store(closed, Ordering::Release);
        }
    }

    impl CreditStreamChannel for RecordingChannel {
        fn write_and_flush(&self, msg: RequestMessage) -> Result<()> {
            if self.fail_closed.load(Ordering::Acquire) {
                return Err(CelebornError::already_closed("simulated closed channel"));
            }
            if matches!(msg, RequestMessage::SubPartitionReadData(_)) {
                let prev = self.fail_next_sub_reads.load(Ordering::Acquire);
                if prev > 0
                    && self
                        .fail_next_sub_reads
                        .compare_exchange(prev, prev - 1, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                {
                    return Err(CelebornError::celeborn_io(
                        "simulated SubPartitionReadData write failure",
                    ));
                }
            }
            self.messages.lock().push(msg);
            Ok(())
        }

        fn is_active(&self) -> bool {
            self.active.load(Ordering::Acquire)
        }

        fn remote_address(&self) -> String {
            "127.0.0.1:4243".to_string()
        }

        fn channel_id(&self) -> usize {
            self as *const Self as usize
        }
    }

    struct InMemoryRemoteFile {
        path: String,
        bytes: Bytes,
    }

    impl InMemoryRemoteFile {
        fn new(path: impl Into<String>, bytes: Vec<u8>) -> Arc<Self> {
            Arc::new(Self {
                path: path.into(),
                bytes: Bytes::from(bytes),
            })
        }
    }

    impl RemotePartitionFile for InMemoryRemoteFile {
        fn path(&self) -> &str {
            &self.path
        }

        fn file_length(&self) -> u64 {
            self.bytes.len() as u64
        }

        fn read_range<'a>(
            &'a self,
            offset: u64,
            len: usize,
        ) -> BoxFuture<'a, RemoteStorageResult<Bytes>> {
            let bytes = self.bytes.clone();
            Box::pin(async move {
                let start = offset as usize;
                if start >= bytes.len() || len == 0 {
                    return Ok(Bytes::new());
                }
                let end = start.saturating_add(len).min(bytes.len());
                Ok(bytes.slice(start..end))
            })
        }
    }

    /// Encodes a Flink-style map-partition record:
    /// `[subPartitionId: i32 BE][attemptId: i32 BE][batchId: i32 BE][len: i32 BE][dataType: u8][body...]`.
    fn encode_flink_record(
        subpartition_id: i32,
        batch_id: i32,
        data_type: u8,
        body: &[u8],
    ) -> Vec<u8> {
        let payload_len = 1 + body.len();
        let mut out = vec![0u8; HEADER_BUFFER_SIZE + payload_len];
        BigEndian::write_i32(&mut out[0..4], subpartition_id);
        BigEndian::write_i32(&mut out[4..8], 0);
        BigEndian::write_i32(&mut out[8..12], batch_id);
        BigEndian::write_i32(&mut out[12..16], payload_len as i32);
        out[HEADER_BUFFER_SIZE] = data_type;
        out[HEADER_BUFFER_SIZE + 1..].copy_from_slice(body);
        out
    }

    /// Regular Flink data buffer (`dataType = 1`).
    const DATA_BUFFER_TYPE: u8 = 1;

    type SubpartitionSegmentRecords = Vec<(i32, u8, Vec<u8>)>;
    type RegionRecords = Vec<SubpartitionSegmentRecords>;

    fn build_map_partition_bytes(
        num_subpartitions: usize,
        regions: &[RegionRecords],
    ) -> (Vec<u8>, Vec<u8>) {
        let mut data = Vec::new();
        let mut index = Vec::new();
        for region in regions {
            assert_eq!(region.len(), num_subpartitions);
            for (sub_id, records) in region.iter().enumerate() {
                let start_offset = data.len() as i64;
                for (batch_id, data_type, body) in records {
                    let rec = encode_flink_record(sub_id as i32, *batch_id, *data_type, body);
                    data.extend_from_slice(&rec);
                }
                let len = (data.len() as i64) - start_offset;
                let mut entry = [0u8; 16];
                BigEndian::write_i64(&mut entry[0..8], start_offset);
                BigEndian::write_i64(&mut entry[8..16], len);
                index.extend_from_slice(&entry);
            }
        }
        (data, index)
    }

    #[allow(clippy::too_many_arguments)]
    fn write_segment_disk_file_info(
        dir: &Path,
        name: &str,
        num_subpartitions: i32,
        buffer_size: i32,
        data: &[u8],
        index: &[u8],
        segments: &[(i32, i32, i32)], // (sub_partition_id, first_buffer_index, segment_id)
        partition_split_enabled: bool,
    ) -> Arc<DiskFileInfo> {
        let data_path = dir.join(name);
        let index_path = dir.join(format!("{name}.index"));
        fs::write(&data_path, data).expect("write data file");
        fs::write(&index_path, index).expect("write index file");

        let map_meta = MapFileMeta::new(buffer_size, num_subpartitions);
        map_meta.set_mount_point("/mnt/segtest");
        map_meta.set_segment_granularity_visible(true);
        for &(sub_id, first_buf_idx, seg_id) in segments {
            map_meta.add_partition_segment_id(sub_id, seg_id);
            map_meta
                .add_segment_id_and_first_buffer_index(sub_id, first_buf_idx, seg_id)
                .expect("add segment index");
        }

        Arc::new(DiskFileInfo::new(
            UserIdentifier::default(),
            partition_split_enabled,
            FileMeta::Map(map_meta),
            data_path.to_string_lossy().into_owned(),
            StorageType::Ssd,
        ))
    }

    fn make_memory_manager(max_direct_memory: i64) -> Arc<MemoryManager> {
        let conf = CelebornConf::new();
        conf.set("celeborn.worker.memory.readBuffer.allocationWait", "5ms")
            .expect("set allocationWait");
        conf.set("celeborn.worker.memory.readBuffer.processTimeout", "2s")
            .expect("set processTimeout");
        let opts = MemoryManagerOptions {
            max_direct_memory: Some(max_direct_memory),
            start_background_tasks: false,
            ..Default::default()
        };
        MemoryManager::with_options(&conf, opts).expect("MemoryManager::with_options")
    }

    fn wait_until(timeout: Duration, mut predicate: impl FnMut() -> bool) -> bool {
        let start = Instant::now();
        while start.elapsed() < timeout {
            if predicate() {
                return true;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        predicate()
    }

    // -----------------------------------------------------------------------
    // Tests
    // -----------------------------------------------------------------------

    #[test]
    fn single_subpartition_continuous_and_non_continuous_segments() {
        let tmp = tempdir().expect("tempdir");
        // Subpartition 0:
        // - Segment 0: buf 0 (DATA), buf 1 (EOS)
        // - Segment 1 (continuous with 0): buf 2 (EOS)
        // - Segment 3 (non-continuous after 1): buf 3 (DATA), buf 4 (EOS)
        let regions = vec![vec![vec![
            (0, DATA_BUFFER_TYPE, b"s0-b0".to_vec()),
            (1, END_OF_SEGMENT_BUFFER_DATA_TYPE, b"s0-eos".to_vec()),
            (2, END_OF_SEGMENT_BUFFER_DATA_TYPE, b"s1-eos".to_vec()),
            (3, DATA_BUFFER_TYPE, b"s3-b0".to_vec()),
            (4, END_OF_SEGMENT_BUFFER_DATA_TYPE, b"s3-eos".to_vec()),
        ]]];
        let (data, index) = build_map_partition_bytes(1, &regions);
        let file_info = write_segment_disk_file_info(
            tmp.path(),
            "seg-single",
            1,
            256,
            &data,
            &index,
            &[(0, 0, 0), (0, 2, 1), (0, 3, 3)],
            true,
        );

        let mm = make_memory_manager(1024 * 1024);
        let pool = StorageFetcherPool::new();
        let recycled_ids: Arc<Mutex<Vec<i64>>> = Arc::new(Mutex::new(Vec::new()));
        let recycled_cb = {
            let ids = Arc::clone(&recycled_ids);
            Arc::new(move |id: i64| ids.lock().push(id))
        };

        let seg_data = SegmentMapPartitionData::new(
            8,
            16,
            &pool,
            2,
            Arc::clone(&file_info),
            recycled_cb,
            1,
            Arc::clone(&mm),
            None,
        )
        .expect("SegmentMapPartitionData::new");

        assert_eq!(
            seg_data.to_string(),
            format!(
                "SegmentMapPartitionData{{filePath={}}}",
                file_info.file_path()
            )
        );

        let channel = RecordingChannel::new();
        let stream_id = 101;
        let reader = seg_data
            .setup_data_partition_reader(0, 0, stream_id, Arc::clone(&channel) as _)
            .expect("setup reader");
        assert_eq!(
            reader.to_string(),
            "SegmentMapPartitionDataReader{startPartitionIndex=0, endPartitionIndex=0, streamId=101}"
        );

        // Request read buffers and wait for initial backlog announcement.
        // Continuous segments 0 (2 bufs) + 1 (1 buf) share backlog bucket = 3;
        // non-continuous segment 3 (2 bufs) is held in the second bucket = 2.
        seg_data.try_request_buffer_or_read();
        assert!(
            wait_until(Duration::from_secs(3), || !channel.backlogs().is_empty()),
            "expected initial BacklogAnnouncement"
        );
        assert_eq!(channel.backlogs(), vec![(stream_id, 3)]);
        assert_eq!(reader.pending_backlogs(), vec![2]);

        // Grant credits BEFORE notifying required segment -> nothing may be sent!
        seg_data.add_reader_credit(3, stream_id);
        std::thread::sleep(Duration::from_millis(50));
        assert!(channel.sub_partition_reads().is_empty());
        assert_eq!(reader.credits(), 3);

        // Notify required segment 0 -> only segment 0's 2 buffers should be emitted.
        seg_data.notify_required_segment_id(0, stream_id, 0);
        assert!(
            wait_until(Duration::from_secs(3), || {
                channel.sub_partition_reads().len() == 2
            }),
            "expected 2 buffers from segment 0"
        );
        // Must stall at segment 1 even though 1 credit remains.
        std::thread::sleep(Duration::from_millis(40));
        assert_eq!(channel.sub_partition_reads().len(), 2);
        assert_eq!(reader.credits(), 1);
        assert_eq!(
            &channel.sub_partition_reads()[0].2[HEADER_BUFFER_SIZE + 1..],
            b"s0-b0"
        );
        assert_eq!(
            &channel.sub_partition_reads()[1].2[HEADER_BUFFER_SIZE + 1..],
            b"s0-eos"
        );

        // Notify required segment 1 via PbNotifyRequiredSegment -> emits 1 buffer,
        // and because credits == 1 (<= 1), also announces the second backlog bucket (2)!
        seg_data.notify_required_segment(&PbNotifyRequiredSegment {
            stream_id,
            required_segment_id: 1,
            sub_partition_id: 0,
        });
        assert!(
            wait_until(Duration::from_secs(3), || {
                channel.sub_partition_reads().len() == 3 && channel.backlogs().len() == 2
            }),
            "expected segment 1 buffer + second backlog announcement"
        );
        assert_eq!(channel.backlogs(), vec![(stream_id, 3), (stream_id, 2)]);
        assert_eq!(reader.credits(), 0);
        assert_eq!(
            &channel.sub_partition_reads()[2].2[HEADER_BUFFER_SIZE + 1..],
            b"s1-eos"
        );

        // Notify required segment 3 and grant 2 credits -> emits remaining 2 buffers and recycles.
        seg_data.notify_required_segment_id(3, stream_id, 0);
        seg_data.add_reader_credit(2, stream_id);
        assert!(
            wait_until(Duration::from_secs(3), || {
                channel.sub_partition_reads().len() == 5 && !recycled_ids.lock().is_empty()
            }),
            "expected segment 3 buffers and stream recycle"
        );
        assert_eq!(*recycled_ids.lock(), vec![stream_id]);
        assert_eq!(
            &channel.sub_partition_reads()[3].2[HEADER_BUFFER_SIZE + 1..],
            b"s3-b0"
        );
        assert_eq!(
            &channel.sub_partition_reads()[4].2[HEADER_BUFFER_SIZE + 1..],
            b"s3-eos"
        );
        for (sid, sub_id, _) in channel.sub_partition_reads() {
            assert_eq!(sid, stream_id);
            assert_eq!(sub_id, 0);
        }

        // Partition split enabled -> PbBufferStreamEnd emitted on clean finish.
        let ends = channel.stream_ends();
        assert_eq!(ends.len(), 1);
        assert_eq!(ends[0].stream_id, stream_id);
        assert_eq!(ends[0].stream_type, StreamType::CreditStream as i32);

        assert!(seg_data.release_reader(stream_id));
        assert!(seg_data.is_readers_empty());
        assert!(reader.is_finished());
        assert_eq!(reader.num_in_use_buffers(), 0);

        seg_data.close();
        assert_eq!(mm.get_read_buffer_counter(), 0);
        pool.shutdown(Duration::from_secs(2));
        mm.close();
    }

    #[test]
    fn multi_subpartition_multi_region_segment_gating() {
        let tmp = tempdir().expect("tempdir");
        // 4 subpartitions total; reader requests [1, 2] across 2 regions.
        // Region 0:
        //   sub 0: ignored
        //   sub 1: seg 0 (DATA + EOS)
        //   sub 2: seg 0 (EOS)
        //   sub 3: ignored
        // Region 1:
        //   sub 0: ignored
        //   sub 1: seg 2 (non-continuous, EOS)
        //   sub 2: seg 1 (continuous, DATA + EOS)
        //   sub 3: ignored
        let regions = vec![
            vec![
                vec![(0, DATA_BUFFER_TYPE, b"ignore-0".to_vec())],
                vec![
                    (0, DATA_BUFFER_TYPE, b"sub1-seg0-b0".to_vec()),
                    (
                        1,
                        END_OF_SEGMENT_BUFFER_DATA_TYPE,
                        b"sub1-seg0-eos".to_vec(),
                    ),
                ],
                vec![(
                    0,
                    END_OF_SEGMENT_BUFFER_DATA_TYPE,
                    b"sub2-seg0-eos".to_vec(),
                )],
                vec![(0, DATA_BUFFER_TYPE, b"ignore-3".to_vec())],
            ],
            vec![
                vec![(1, DATA_BUFFER_TYPE, b"ignore-0-r1".to_vec())],
                vec![(
                    2,
                    END_OF_SEGMENT_BUFFER_DATA_TYPE,
                    b"sub1-seg2-eos".to_vec(),
                )],
                vec![
                    (1, DATA_BUFFER_TYPE, b"sub2-seg1-b0".to_vec()),
                    (
                        2,
                        END_OF_SEGMENT_BUFFER_DATA_TYPE,
                        b"sub2-seg1-eos".to_vec(),
                    ),
                ],
                vec![(1, DATA_BUFFER_TYPE, b"ignore-3-r1".to_vec())],
            ],
        ];
        let (data, index) = build_map_partition_bytes(4, &regions);
        let file_info = write_segment_disk_file_info(
            tmp.path(),
            "seg-multi",
            4,
            256,
            &data,
            &index,
            &[(1, 0, 0), (1, 2, 2), (2, 0, 0), (2, 1, 1)],
            false,
        );

        let mm = make_memory_manager(1024 * 1024);
        let pool = StorageFetcherPool::new();
        let recycled = Arc::new(AtomicBool::new(false));
        let recycled_cb = {
            let r = Arc::clone(&recycled);
            Arc::new(move |_id: i64| r.store(true, Ordering::Release))
        };

        let seg_data = SegmentMapPartitionData::new(
            2,
            4,
            &pool,
            2,
            file_info,
            recycled_cb,
            1,
            Arc::clone(&mm),
            None,
        )
        .expect("SegmentMapPartitionData::new");

        let channel = RecordingChannel::new();
        let stream_id = 202;
        let reader = seg_data
            .setup_data_partition_reader(1, 2, stream_id, Arc::clone(&channel) as _)
            .expect("setup reader");

        seg_data.try_request_buffer_or_read();
        // Region 0 reads 3 buffers (2 from sub1 + 1 from sub2).
        assert!(
            wait_until(Duration::from_secs(3), || !channel.backlogs().is_empty()),
            "expected initial backlog"
        );

        // Notify sub2=0 first (out of order relative to Seg(1,0) at head): still blocked on sub1!
        seg_data.notify_required_segment_id(0, stream_id, 2);
        seg_data.add_reader_credit(10, stream_id);
        std::thread::sleep(Duration::from_millis(40));
        assert!(channel.sub_partition_reads().is_empty());

        // Now notify sub1=0 -> Seg(1,0) and Seg(2,0) unblock, emitting sub1's 2 buffers from
        // region 0, and stalling at Seg(1,2) (which was inserted on sub1's EndOfSegment)!
        seg_data.notify_required_segment_id(0, stream_id, 1);
        assert!(
            wait_until(Duration::from_secs(3), || {
                channel.sub_partition_reads().len() == 2
            }),
            "expected 2 buffers from sub1 segment 0"
        );
        std::thread::sleep(Duration::from_millis(40));
        assert_eq!(channel.sub_partition_reads().len(), 2);

        // Notify sub1=2 -> unblocks Seg(1,2), emitting sub2's region-0 buffer and stalling at
        // Seg(2,1) (inserted on sub2's EndOfSegment).
        seg_data.notify_required_segment_id(2, stream_id, 1);
        assert!(
            wait_until(Duration::from_secs(3), || {
                channel.sub_partition_reads().len() == 3
            }),
            "expected sub2 segment 0 buffer after unblocking Seg(1,2)"
        );
        std::thread::sleep(Duration::from_millis(40));
        assert_eq!(channel.sub_partition_reads().len(), 3);

        // Notify sub2=1 -> unblocks Seg(2,1) and drains region 1's remaining 3 buffers.
        seg_data.notify_required_segment_id(1, stream_id, 2);

        assert!(
            wait_until(Duration::from_secs(3), || {
                channel.sub_partition_reads().len() == 6 && recycled.load(Ordering::Acquire)
            }),
            "expected all 6 buffers across 2 regions and stream recycle"
        );

        let reads = channel.sub_partition_reads();
        let summary: Vec<(i32, Vec<u8>)> = reads
            .iter()
            .map(|(_, sub, body)| (*sub, body[HEADER_BUFFER_SIZE + 1..].to_vec()))
            .collect();
        assert_eq!(
            summary,
            vec![
                (1, b"sub1-seg0-b0".to_vec()),
                (1, b"sub1-seg0-eos".to_vec()),
                (2, b"sub2-seg0-eos".to_vec()),
                (1, b"sub1-seg2-eos".to_vec()),
                (2, b"sub2-seg1-b0".to_vec()),
                (2, b"sub2-seg1-eos".to_vec()),
            ]
        );
        // Partition split disabled -> no PbBufferStreamEnd sent.
        assert!(channel.stream_ends().is_empty());

        assert!(seg_data.release_reader(stream_id));
        assert!(reader.is_finished());
        seg_data.close();
        assert_eq!(mm.get_read_buffer_counter(), 0);
        pool.shutdown(Duration::from_secs(2));
        mm.close();
    }

    #[tokio::test]
    async fn live_tcp_wire_format_sub_partition_read_data_frame_type_25() {
        let tmp = tempdir().expect("tempdir");
        let regions = vec![vec![
            vec![(0, END_OF_SEGMENT_BUFFER_DATA_TYPE, b"sub0-wire".to_vec())],
            vec![(1, END_OF_SEGMENT_BUFFER_DATA_TYPE, b"sub1-wire".to_vec())],
        ]];
        let (data, index) = build_map_partition_bytes(2, &regions);
        let file_info = write_segment_disk_file_info(
            tmp.path(),
            "seg-wire",
            2,
            256,
            &data,
            &index,
            &[(0, 0, 0), (1, 0, 0)],
            true,
        );

        // Use an in-memory duplex stream wrapped by TransportClient to inspect exact Netty frames.
        let (server_io, mut client_io) = tokio::io::duplex(64 * 1024);
        let reader_task = tokio::spawn(async move {
            let mut raw = Vec::new();
            let mut buf = [0u8; 4096];
            loop {
                match tokio::time::timeout(Duration::from_millis(500), client_io.read(&mut buf))
                    .await
                {
                    Ok(Ok(0)) | Err(_) => break,
                    Ok(Ok(n)) => raw.extend_from_slice(&buf[..n]),
                    Ok(Err(e)) => panic!("read error: {e}"),
                }
            }
            raw
        });

        let transport_conf = TransportConf::new("fetch", CelebornConf::new());
        let client = Arc::new(TransportClient::from_stream(
            server_io,
            transport_conf,
            None,
            None,
            ConnectionOptions::default(),
        ));

        let mm = make_memory_manager(1024 * 1024);
        let pool = StorageFetcherPool::new();
        let recycled = Arc::new(AtomicBool::new(false));
        let recycled_cb = {
            let r = Arc::clone(&recycled);
            Arc::new(move |_id: i64| r.store(true, Ordering::Release))
        };

        let seg_data = SegmentMapPartitionData::new(
            4,
            8,
            &pool,
            1,
            file_info,
            recycled_cb,
            1,
            Arc::clone(&mm),
            None,
        )
        .expect("SegmentMapPartitionData::new");

        let stream_id = 0x0102_0304_0506_0708i64;
        let reader = seg_data
            .setup_data_partition_reader(0, 1, stream_id, Arc::clone(&client) as _)
            .expect("setup reader");

        // Pre-notify segment IDs and credits before read completes.
        seg_data.notify_required_segment_id(0, stream_id, 0);
        seg_data.notify_required_segment_id(0, stream_id, 1);
        seg_data.add_reader_credit(2, stream_id);
        seg_data.try_request_buffer_or_read();

        let finish_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while !(recycled.load(Ordering::Acquire) && reader.is_finished())
            && tokio::time::Instant::now() < finish_deadline
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(
            recycled.load(Ordering::Acquire) && reader.is_finished(),
            "expected stream recycle and write-completion buffer drain after sending all frames"
        );
        // Allow any trailing PbBufferStreamEnd flush to drain, then close client so reader sees EOF.
        tokio::time::sleep(Duration::from_millis(50)).await;
        client.close();

        let raw_bytes = reader_task.await.expect("reader_task");
        assert!(!raw_bytes.is_empty());

        // Inspect raw frame types directly and decode every Netty 9-byte framed message.
        let mut frame_types = Vec::new();
        let mut cursor = 0usize;
        while cursor + 9 <= raw_bytes.len() {
            let msg_size = BigEndian::read_i32(&raw_bytes[cursor..cursor + 4]) as usize;
            let frame_type = raw_bytes[cursor + 4];
            let body_size = BigEndian::read_i32(&raw_bytes[cursor + 5..cursor + 9]) as usize;
            frame_types.push(frame_type);
            cursor += 9 + msg_size + body_size;
        }
        assert_eq!(cursor, raw_bytes.len(), "frames must align exactly");
        assert!(
            frame_types.contains(&(MessageType::SubPartitionReadData as u8)),
            "expected frameType=25 on wire, got {:?}",
            frame_types
        );
        assert_eq!(
            frame_types
                .iter()
                .filter(|&&t| t == MessageType::SubPartitionReadData as u8)
                .count(),
            2
        );

        let mut decoder = TransportFrameDecoder::new();
        let mut buf = BytesMut::from(raw_bytes.as_slice());
        let decoded = decoder.decode_all(&mut buf).expect("decode_all");

        let sub_reads: Vec<(i64, i32, Vec<u8>)> = decoded
            .iter()
            .filter_map(|m| match m {
                Message::Request(RequestMessage::SubPartitionReadData(r)) => Some((
                    r.stream_id(),
                    r.sub_partition_id(),
                    r.body().to_bytes().unwrap_or_default().to_vec(),
                )),
                _ => None,
            })
            .collect();
        assert_eq!(sub_reads.len(), 2);
        assert_eq!(sub_reads[0].0, stream_id);
        assert_eq!(sub_reads[0].1, 0);
        assert_eq!(&sub_reads[0].2[HEADER_BUFFER_SIZE + 1..], b"sub0-wire");
        assert_eq!(sub_reads[1].0, stream_id);
        assert_eq!(sub_reads[1].1, 1);
        assert_eq!(&sub_reads[1].2[HEADER_BUFFER_SIZE + 1..], b"sub1-wire");

        assert!(seg_data.release_reader(stream_id));
        seg_data.close();
        pool.shutdown(Duration::from_secs(2));
        mm.close();
    }

    #[test]
    fn early_send_before_update_segment_id_skips_without_recycling() {
        let tmp = tempdir().expect("tempdir");
        let regions = vec![vec![vec![(
            0,
            END_OF_SEGMENT_BUFFER_DATA_TYPE,
            b"early".to_vec(),
        )]]];
        let (data, index) = build_map_partition_bytes(1, &regions);
        let file_info = write_segment_disk_file_info(
            tmp.path(),
            "seg-early",
            1,
            256,
            &data,
            &index,
            &[(0, 0, 0)],
            false,
        );

        let channel = RecordingChannel::new();
        let recycled = Arc::new(AtomicBool::new(false));
        let recycled_cb = {
            let r = Arc::clone(&recycled);
            Arc::new(move || r.store(true, Ordering::Release))
        };
        let reader = SegmentMapPartitionDataReader::new(
            0,
            0,
            file_info,
            303,
            Arc::clone(&channel) as _,
            recycled_cb,
        )
        .expect("new reader");

        assert!(!reader.has_updated_segment_id());
        assert_eq!(reader.required_segment_id(0), Some(-1));
        assert_eq!(reader.last_segment_id(0), Some(-1));
        assert_eq!(reader.next_buffer_index(0), Some(0));

        // Even if read_finished were somehow checked, send_data must return early when
        // has_update_segment_id == false without recycling.
        reader.add_credit(5);
        reader.notify_required_segment_id(0, 0);
        reader.send_data();
        assert!(!recycled.load(Ordering::Acquire));
        assert!(!reader.is_released());
        assert!(channel.messages().is_empty());
    }

    #[test]
    fn non_segment_fallback_and_backlog_rules() {
        let tmp = tempdir().expect("tempdir");
        // No segment IDs registered on MapFileMeta (`has_partition_segment_ids() == false`).
        let regions = vec![vec![vec![
            (0, DATA_BUFFER_TYPE, b"plain-0".to_vec()),
            (1, END_OF_SEGMENT_BUFFER_DATA_TYPE, b"plain-1".to_vec()),
        ]]];
        let (data, index) = build_map_partition_bytes(1, &regions);
        let data_path = tmp.path().join("seg-fallback");
        let index_path = tmp.path().join("seg-fallback.index");
        fs::write(&data_path, &data).expect("write data");
        fs::write(&index_path, &index).expect("write index");

        let map_meta = MapFileMeta::default();
        map_meta.set_buffer_size(256);
        map_meta.set_num_sub_partitions(1);
        map_meta.set_mount_point("/mnt/segtest");
        let file_info = Arc::new(DiskFileInfo::new(
            UserIdentifier::default(),
            false,
            FileMeta::Map(map_meta),
            data_path.to_string_lossy().into_owned(),
            StorageType::Ssd,
        ));
        assert!(!file_info
            .map_file_meta()
            .unwrap()
            .has_partition_segment_ids());

        let mm = make_memory_manager(1024 * 1024);
        let pool = StorageFetcherPool::new();
        let recycled = Arc::new(AtomicBool::new(false));
        let seg_data = SegmentMapPartitionData::new(
            4,
            8,
            &pool,
            1,
            file_info,
            {
                let r = Arc::clone(&recycled);
                Arc::new(move |_| r.store(true, Ordering::Release))
            },
            1,
            Arc::clone(&mm),
            None,
        )
        .expect("new");

        let channel = RecordingChannel::new();
        let stream_id = 404;
        let reader = seg_data
            .setup_data_partition_reader(0, 0, stream_id, Arc::clone(&channel) as _)
            .expect("setup");

        // Zero backlog announcement must be suppressed.
        reader.notify_backlog(0);
        assert!(channel.backlogs().is_empty());

        seg_data.try_request_buffer_or_read();
        assert!(wait_until(Duration::from_secs(3), || {
            !channel.backlogs().is_empty()
        }));
        assert_eq!(channel.backlogs(), vec![(stream_id, 2)]);

        // Without segment sentinels, granting credits alone emits SubPartitionReadData.
        seg_data.add_reader_credit(2, stream_id);
        assert!(wait_until(Duration::from_secs(3), || {
            channel.sub_partition_reads().len() == 2 && recycled.load(Ordering::Acquire)
        }));
        assert_eq!(
            &channel.sub_partition_reads()[0].2[HEADER_BUFFER_SIZE + 1..],
            b"plain-0"
        );
        assert_eq!(
            &channel.sub_partition_reads()[1].2[HEADER_BUFFER_SIZE + 1..],
            b"plain-1"
        );

        assert!(seg_data.release_reader(stream_id));
        seg_data.close();
        pool.shutdown(Duration::from_secs(2));
        mm.close();
    }

    #[test]
    fn corrupted_subpartition_and_truncated_buffers_fail_cleanly_without_leaks() {
        let tmp = tempdir().expect("tempdir");
        // Write a data file where subpartition 0's record header falsely claims subPartitionId = 3
        // while the reader only serves [0, 0].
        let bad_record = encode_flink_record(3, 0, DATA_BUFFER_TYPE, b"bad-sub");
        let mut index = [0u8; 16];
        BigEndian::write_i64(&mut index[0..8], 0);
        BigEndian::write_i64(&mut index[8..16], bad_record.len() as i64);

        let file_info = write_segment_disk_file_info(
            tmp.path(),
            "seg-corrupt",
            1,
            256,
            &bad_record,
            &index,
            &[(0, 0, 0)],
            true,
        );

        let mm = make_memory_manager(1024 * 1024);
        let pool = StorageFetcherPool::new();
        let recycled = Arc::new(AtomicBool::new(false));
        let seg_data = SegmentMapPartitionData::new(
            4,
            8,
            &pool,
            1,
            file_info,
            {
                let r = Arc::clone(&recycled);
                Arc::new(move |_| r.store(true, Ordering::Release))
            },
            1,
            Arc::clone(&mm),
            None,
        )
        .expect("new");

        let channel = RecordingChannel::new();
        let stream_id = 505;
        let reader = seg_data
            .setup_data_partition_reader(0, 0, stream_id, Arc::clone(&channel) as _)
            .expect("setup");

        seg_data.try_request_buffer_or_read();
        assert!(
            wait_until(Duration::from_secs(3), || {
                recycled.load(Ordering::Acquire) && !channel.transport_errors().is_empty()
            }),
            "expected TransportableError and recycle on corrupted subPartitionId"
        );
        // Must NOT emit PbBufferStreamEnd on error.
        assert!(channel.stream_ends().is_empty());
        assert_eq!(channel.transport_errors().len(), 1);
        assert!(seg_data.release_reader(stream_id));
        assert!(reader.is_finished());
        assert_eq!(reader.num_in_use_buffers(), 0);

        // Also test direct truncated add_buffer (< 4 bytes and < 17 bytes).
        let channel2 = RecordingChannel::new();
        let reader2 = SegmentMapPartitionDataReader::new(
            0,
            0,
            Arc::clone(seg_data.disk_file_info()),
            506,
            Arc::clone(&channel2) as _,
            Arc::new(|| {}),
        )
        .expect("reader2");
        let recycled_count = Arc::new(AtomicUsize::new(0));
        let recycler = {
            let c = Arc::clone(&recycled_count);
            BufferRecycler::new(move |_buf| {
                c.fetch_add(1, Ordering::AcqRel);
            })
        };
        assert!(reader2
            .add_buffer(BytesMut::from(&[1u8, 2u8][..]), recycler.clone())
            .is_err());
        assert_eq!(recycled_count.load(Ordering::Acquire), 1);
        assert!(reader2.is_finished());

        let reader3 = SegmentMapPartitionDataReader::new(
            0,
            0,
            Arc::clone(seg_data.disk_file_info()),
            507,
            Arc::clone(&channel2) as _,
            Arc::new(|| {}),
        )
        .expect("reader3");
        // Valid 16-byte header for subPartitionId=0, but missing the 17th byte (dataType).
        let mut short_hdr = BytesMut::from(&[0u8; 16][..]);
        BigEndian::write_i32(&mut short_hdr[0..4], 0);
        assert!(reader3.add_buffer(short_hdr, recycler).is_err());
        assert_eq!(recycled_count.load(Ordering::Acquire), 2);
        assert!(reader3.is_finished());

        seg_data.close();
        assert_eq!(mm.get_read_buffer_counter(), 0);
        pool.shutdown(Duration::from_secs(2));
        mm.close();
    }

    #[test]
    fn channel_write_failure_and_release_with_mixed_buffers_do_not_leak() {
        let tmp = tempdir().expect("tempdir");
        let regions = vec![vec![vec![
            (0, DATA_BUFFER_TYPE, b"m0".to_vec()),
            (1, END_OF_SEGMENT_BUFFER_DATA_TYPE, b"m1".to_vec()),
            (2, END_OF_SEGMENT_BUFFER_DATA_TYPE, b"m2".to_vec()),
        ]]];
        let (data, index) = build_map_partition_bytes(1, &regions);
        let file_info = write_segment_disk_file_info(
            tmp.path(),
            "seg-fail-write",
            1,
            256,
            &data,
            &index,
            &[(0, 0, 0), (0, 2, 2)],
            true,
        );

        let mm = make_memory_manager(1024 * 1024);
        let pool = StorageFetcherPool::new();
        let recycled = Arc::new(AtomicBool::new(false));
        let seg_data = SegmentMapPartitionData::new(
            4,
            8,
            &pool,
            1,
            file_info,
            {
                let r = Arc::clone(&recycled);
                Arc::new(move |_| r.store(true, Ordering::Release))
            },
            1,
            Arc::clone(&mm),
            None,
        )
        .expect("new");

        let channel = RecordingChannel::new();
        channel.fail_next_sub_partition_read(1);
        let stream_id = 606;
        let reader = seg_data
            .setup_data_partition_reader(0, 0, stream_id, Arc::clone(&channel) as _)
            .expect("setup");

        seg_data.try_request_buffer_or_read();
        assert!(wait_until(Duration::from_secs(3), || {
            !channel.backlogs().is_empty()
        }));
        seg_data.add_reader_credit(3, stream_id);
        seg_data.notify_required_segment_id(0, stream_id, 0);

        assert!(wait_until(Duration::from_secs(3), || {
            recycled.load(Ordering::Acquire) && !channel.transport_errors().is_empty()
        }));
        assert!(channel.stream_ends().is_empty());
        assert!(seg_data.release_reader(stream_id));
        assert!(reader.is_finished());
        assert_eq!(reader.num_in_use_buffers(), 0);

        // Also verify closed-channel write failure suppresses TransportableError.
        let closed_channel = RecordingChannel::new();
        let reader_closed = seg_data
            .setup_data_partition_reader(0, 0, 607, Arc::clone(&closed_channel) as _)
            .expect("setup closed");
        closed_channel.set_fail_closed(true);
        reader_closed.recycle_on_error(&CelebornError::already_closed("closed"));
        assert!(closed_channel.transport_errors().is_empty());
        assert!(seg_data.release_reader(607));

        // Unknown stream_id and non-segment reader calls should warn cleanly without panicking.
        seg_data.notify_required_segment_id(0, 999_999, 0);
        let plain_reader = MapPartitionDataReader::new(
            0,
            0,
            Arc::clone(seg_data.disk_file_info()),
            608,
            Arc::clone(&channel) as _,
            Arc::new(|| {}),
        )
        .expect("plain reader");
        seg_data
            .open_reader(&plain_reader)
            .expect("open plain reader warns cleanly");

        seg_data.close();
        assert_eq!(mm.get_read_buffer_counter(), 0);
        pool.shutdown(Duration::from_secs(2));
        mm.close();
    }

    #[test]
    fn remote_dfs_source_and_concurrent_segment_streams() {
        let regions = vec![vec![
            vec![
                (0, END_OF_SEGMENT_BUFFER_DATA_TYPE, b"r-sub0-s0".to_vec()),
                (1, END_OF_SEGMENT_BUFFER_DATA_TYPE, b"r-sub0-s1".to_vec()),
            ],
            vec![(0, END_OF_SEGMENT_BUFFER_DATA_TYPE, b"r-sub1-s0".to_vec())],
        ]];
        let (data, index) = build_map_partition_bytes(2, &regions);

        let map_meta = MapFileMeta::new(256, 2);
        map_meta.set_mount_point("/dfs");
        map_meta.set_segment_granularity_visible(true);
        map_meta.add_partition_segment_id(0, 0);
        map_meta.add_partition_segment_id(0, 1);
        map_meta.add_partition_segment_id(1, 0);
        map_meta
            .add_segment_id_and_first_buffer_index(0, 0, 0)
            .unwrap();
        map_meta
            .add_segment_id_and_first_buffer_index(0, 1, 1)
            .unwrap();
        map_meta
            .add_segment_id_and_first_buffer_index(1, 0, 0)
            .unwrap();

        let file_info = Arc::new(DiskFileInfo::new(
            UserIdentifier::default(),
            false,
            FileMeta::Map(map_meta),
            "s3://bucket/app/seg-part".to_string(),
            StorageType::S3,
        ));

        let source = PartitionFileSource::Remote {
            data_file: InMemoryRemoteFile::new("s3://bucket/app/seg-part", data),
            index_file: InMemoryRemoteFile::new("s3://bucket/app/seg-part.index", index),
            runtime_handle: None,
        };

        let mm = make_memory_manager(1024 * 1024);
        let pool = StorageFetcherPool::new();
        let recycled_ids = Arc::new(Mutex::new(Vec::<i64>::new()));
        let seg_data = SegmentMapPartitionData::with_file_source(
            4,
            8,
            &pool,
            2,
            file_info,
            {
                let ids = Arc::clone(&recycled_ids);
                Arc::new(move |id| ids.lock().push(id))
            },
            1,
            Arc::clone(&mm),
            source,
        )
        .expect("with_file_source");

        let ch_a = RecordingChannel::new();
        let ch_b = RecordingChannel::new();
        seg_data
            .setup_data_partition_reader(0, 0, 701, Arc::clone(&ch_a) as _)
            .expect("setup A");
        seg_data
            .setup_data_partition_reader(1, 1, 702, Arc::clone(&ch_b) as _)
            .expect("setup B");
        assert_eq!(seg_data.reader_count(), 2);

        seg_data.try_request_buffer_or_read();
        assert!(wait_until(Duration::from_secs(3), || {
            !ch_a.backlogs().is_empty() && !ch_b.backlogs().is_empty()
        }));

        // Stream B finishes independently while Stream A advances through segments 0 and 1.
        seg_data.add_reader_credit(1, 702);
        seg_data.notify_required_segment_id(0, 702, 1);
        assert!(wait_until(Duration::from_secs(3), || {
            ch_b.sub_partition_reads().len() == 1 && recycled_ids.lock().contains(&702)
        }));
        assert!(seg_data.release_reader(702));
        assert_eq!(seg_data.reader_count(), 1);

        seg_data.add_reader_credit(2, 701);
        seg_data.notify_required_segment_id(0, 701, 0);
        assert!(wait_until(Duration::from_secs(3), || {
            ch_a.sub_partition_reads().len() == 1
        }));
        seg_data.notify_required_segment_id(1, 701, 0);
        assert!(wait_until(Duration::from_secs(3), || {
            ch_a.sub_partition_reads().len() == 2 && recycled_ids.lock().contains(&701)
        }));
        assert!(seg_data.release_reader(701));
        assert!(seg_data.is_readers_empty());

        // Exercise on_change and close.
        seg_data.on_change(512);
        seg_data.close();
        assert!(seg_data.is_released());
        assert_eq!(mm.get_read_buffer_counter(), 0);
        pool.shutdown(Duration::from_secs(2));
        mm.close();
    }
}
