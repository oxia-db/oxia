// Copyright 2026 The Oxia Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::cell::RefCell;
use std::mem;
use std::path::{Path, PathBuf};
use std::rc::Rc;

use buffa::Message;
use oxia_common::metric::{
    self, Counter, KeyValue, LatencyHistogram, SyncGauge, Unit, new_counter, new_latency_histogram,
};
use oxia_proto::replication::LogEntry;
use oxia_runtime::Runtime;
use roble::Fs;
use tokio::sync::{Mutex, RwLock};

use super::codec::{Codec, Record};
use super::file_io::io_error;
use super::options::Options;
use super::readonly_segments::{self, ReadOnlySegments, list_segments};
use super::readwrite_segment::ReadWriteSegment;
use super::recent_entries::RecentEntries;
use super::segment_config::SegmentConfig;
use super::trimmer::Trimmer;
use super::{INVALID_OFFSET, WalError};

/// The offset up to which the entries of the log are committed, as the Go
/// log's `CommitOffsetProvider`: opening a segment asks it, so that the
/// recovery tells a corrupted committed entry from an uncommitted one.
pub type CommitOffset = Rc<dyn Fn() -> i64>;

/// A shard's log, as `oxiad/dataserver/wal` is in Go: the entries, in the
/// order of their offsets, in segment files of the same format.
///
/// It lives on the thread of its shard, and its methods take `&self`, so that
/// the shard's tasks share it. Where Go holds the log's mutex and its
/// truncation lock, a method waits for its turn: the appends, a truncation, a
/// clear and the close take turns, one at a time; the reads and the syncs run
/// beside the appends and beside each other, but not beside a truncation, a
/// clear or the close, which wait for them to end.
pub struct Wal<F: Fs> {
    fs: F,
    runtime: Runtime,
    path: PathBuf,
    options: Options,
    commit_offset: Option<CommitOffset>,
    writes: Mutex<()>,
    files: RwLock<()>,
    syncs: Mutex<()>,
    state: RefCell<State<F>>,
    trimmer: RefCell<Option<Trimmer>>,
    append_latency: LatencyHistogram,
    append_bytes: Counter,
    read_latency: LatencyHistogram,
    read_bytes: Counter,
    trim_ops: Counter,
    read_errors: Counter,
    write_errors: Counter,
    sync_latency: LatencyHistogram,
    /// The entries between the first and the last synced, which the log sets
    /// as they move, until it closes.
    active_entries: RefCell<Option<SyncGauge>>,
}

struct State<F: Fs> {
    current: Option<Rc<ReadWriteSegment<F>>>,
    pending_close: Vec<Rc<ReadWriteSegment<F>>>,
    read_only: Rc<ReadOnlySegments<F>>,
    first_offset: i64,
    last_appended: i64,
    last_synced: i64,
    closed: bool,
    payload: Vec<u8>,
    recent: RecentEntries,
    generation: u64,
}

impl<F: Fs> std::fmt::Debug for Wal<F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = self.state.borrow();
        f.debug_struct("Wal")
            .field("path", &self.path)
            .field("first_offset", &state.first_offset)
            .field("last_appended", &state.last_appended)
            .field("last_synced", &state.last_synced)
            .field("closed", &state.closed)
            .finish()
    }
}

impl<F: Fs> Wal<F> {
    /// Opens the log in `path`, creating the directory when it isn't there,
    /// and recovers its entries, as the Go log does: the last segment becomes
    /// the one that appends go to, and the others are read-only.
    ///
    /// A segment that the recovery finds with no entry, before the last one,
    /// lost its entries in a crash before they were synced: the entries of the
    /// last segment were never acknowledged either, and the recovery removes
    /// that segment, and goes on from the one before it.
    ///
    /// # Errors
    ///
    /// - [`WalError::Io`]: the filesystem failed.
    /// - [`WalError::InvalidSegmentName`]: a segment file isn't named after an
    ///   offset.
    /// - [`WalError::Recovery`], [`WalError::Record`]: a segment is corrupted.
    pub async fn open(
        fs: F,
        runtime: Runtime,
        path: &Path,
        options: Options,
        commit_offset: Option<CommitOffset>,
        labels: &[KeyValue],
    ) -> Result<Self, WalError> {
        let read_only = ReadOnlySegments::open(fs.clone(), runtime.clone(), path).await?;
        let wal = Wal {
            fs,
            runtime,
            path: path.to_path_buf(),
            options,
            commit_offset,
            writes: Default::default(),
            files: Default::default(),
            syncs: Default::default(),
            state: RefCell::new(State {
                current: None,
                pending_close: Vec::new(),
                read_only: Rc::new(read_only),
                first_offset: INVALID_OFFSET,
                last_appended: INVALID_OFFSET,
                last_synced: INVALID_OFFSET,
                closed: false,
                payload: Vec::new(),
                recent: RecentEntries::default(),
                generation: 0,
            }),
            trimmer: RefCell::new(None),
            append_latency: new_latency_histogram(
                "oxia_server_wal_append_latency",
                "The time it takes to append entries to the WAL",
                labels,
            ),
            append_bytes: new_counter(
                "oxia_server_wal_append",
                "Bytes appended to the WAL",
                Unit::BYTES,
                labels,
            ),
            read_latency: new_latency_histogram(
                "oxia_server_wal_read_latency",
                "The time it takes to read an entry from the WAL",
                labels,
            ),
            read_bytes: new_counter(
                "oxia_server_wal_read",
                "Bytes read from the WAL",
                Unit::BYTES,
                labels,
            ),
            trim_ops: new_counter(
                "oxia_server_wal_trim",
                "The number of trim operations happening on the WAL",
                Unit("count"),
                labels,
            ),
            read_errors: new_counter(
                "oxia_server_wal_read_errors",
                "The number of IO errors in the WAL read operations",
                Unit("count"),
                labels,
            ),
            write_errors: new_counter(
                "oxia_server_wal_write_errors",
                "The number of IO errors in the WAL read operations",
                Unit("count"),
                labels,
            ),
            sync_latency: new_latency_histogram(
                "oxia_server_wal_sync_latency",
                "The time it takes to fsync the wal data on disk",
                labels,
            ),
            active_entries: RefCell::new(Some(metric::new_sync_gauge(
                "oxia_server_wal_entries",
                "The number of active entries in the wal",
                Unit("count"),
                labels,
            ))),
        };
        match wal.recover().await {
            Ok(()) => {
                wal.record_entries();
                Ok(wal)
            }
            Err(e) => {
                let _ = wal.read_only().close().await;
                Err(e)
            }
        }
    }

    /// The offset of the first entry, or [`INVALID_OFFSET`] when there is
    /// none.
    pub fn first_offset(&self) -> i64 {
        self.state.borrow().first_offset
    }

    /// The offset of the last synced entry, or [`INVALID_OFFSET`] when there
    /// is none. The entries after it are appended, but not synced yet.
    pub fn last_offset(&self) -> i64 {
        self.state.borrow().last_synced
    }

    /// The size of the largest entry, as encoded, that the log can append: an
    /// entry must fit in a segment.
    pub fn max_entry_size(&self) -> usize {
        (self.options.segment_size - Codec::SUPPORTED[0].header_size()) as usize
    }

    /// Appends `entry`, syncs it, and returns the CRC of its record, which
    /// chains after the CRCs of the entries before it.
    ///
    /// # Errors
    ///
    /// Those of [`append_async`] and of [`sync`].
    ///
    /// [`append_async`]: Self::append_async
    /// [`sync`]: Self::sync
    pub async fn append(&self, entry: &LogEntry) -> Result<u32, WalError> {
        let crc = self.append_async(entry, None).await?;
        self.sync().await?;
        Ok(crc)
    }

    /// Appends `entry` without syncing it, and returns the CRC of its record:
    /// [`sync`] makes it durable, and [`last_offset`] reach it. The entry is
    /// encoded before it returns, and isn't kept.
    ///
    /// The first entry of an empty log can be at any offset, after a snapshot
    /// is installed: its record then chains after `previous_crc`, or after 0.
    /// A segment that fills up is rolled over: the next one starts at the
    /// entry.
    ///
    /// # Errors
    ///
    /// - [`WalError::Closed`]: the log is closed.
    /// - [`WalError::InvalidOffset`]: the offset is negative.
    /// - [`WalError::InvalidNextOffset`]: the offset isn't the one after the last
    ///   entry.
    /// - [`WalError::EmptyPayload`]: the entry encodes to nothing.
    /// - [`WalError::SegmentFull`]: the entry is larger than
    ///   [`max_entry_size`].
    /// - [`WalError::Io`]: rolling the segment over failed.
    ///
    /// [`sync`]: Self::sync
    /// [`last_offset`]: Self::last_offset
    /// [`max_entry_size`]: Self::max_entry_size
    pub async fn append_async(
        &self,
        entry: &LogEntry,
        previous_crc: Option<u32>,
    ) -> Result<u32, WalError> {
        let timer = self.append_latency.timer(&self.runtime);
        let _writes = self.writes.lock().await;
        let appended = self.append_entry(entry, previous_crc).await;
        match &appended {
            Ok(_) | Err(WalError::Closed) => {}
            Err(_) => self.write_errors.inc(),
        }
        timer.done();
        appended
    }

    async fn append_entry(
        &self,
        entry: &LogEntry,
        previous_crc: Option<u32>,
    ) -> Result<u32, WalError> {
        self.check_next_offset(entry.offset)?;
        let mut payload = mem::take(&mut self.state.borrow_mut().payload);
        payload.clear();
        entry.encode(&mut payload);
        let appended = self
            .append_payload(entry.offset, &payload, previous_crc)
            .await;
        if appended.is_ok() {
            self.append_bytes.add(payload.len() as u64);
        }
        self.state.borrow_mut().payload = payload;
        appended
    }

    /// Makes the entries appended before it durable, and moves
    /// [`last_offset`] to the last of them. One sync runs at a time: one that
    /// starts while another runs waits for it, and then syncs what is left.
    ///
    /// The segments rolled over since the last sync are synced and closed
    /// first. Without [`Options::sync_data`], the entries are written to the
    /// segment, and not synced.
    ///
    /// # Errors
    ///
    /// - [`WalError::Closed`]: the log is closed.
    /// - [`WalError::Io`]: a write or a sync failed. The next sync tries again.
    ///
    /// [`last_offset`]: Self::last_offset
    pub async fn sync(&self) -> Result<(), WalError> {
        let _files = self.files.read().await;
        let _turn = self.syncs.lock().await;
        let (current, pending, last_appended) = {
            let state = self.state.borrow();
            if state.closed {
                return Err(WalError::Closed);
            }
            if state.pending_close.is_empty() && state.last_synced == state.last_appended {
                return Ok(());
            }
            let current = state.current.clone().ok_or(WalError::Closed)?;
            (current, state.pending_close.clone(), state.last_appended)
        };
        let timer = self.sync_latency.timer(&self.runtime);
        let synced = self.sync_segments(current, pending).await;
        if synced.is_err() {
            self.write_errors.inc();
            return synced;
        }
        timer.done();
        self.state.borrow_mut().last_synced = last_appended;
        self.record_entries();
        Ok(())
    }

    async fn sync_segments(
        &self,
        current: Rc<ReadWriteSegment<F>>,
        pending: Vec<Rc<ReadWriteSegment<F>>>,
    ) -> Result<(), WalError> {
        for segment in pending {
            segment.sync_file_if_needed().await?;
            segment.flush().await?;
            {
                let mut state = self.state.borrow_mut();
                state.pending_close.remove(0);
                state.read_only.add(segment.base_offset());
            }
            release(segment).await?;
        }
        if self.options.sync_data {
            current.sync_file_if_needed().await?;
            current.flush().await?;
        } else {
            current.write().await?;
        }
        Ok(())
    }

    /// Reads the record of the entry at `offset` into `buf`, from memory for the
    /// recent entries, and from the segments for older ones: its payload is
    /// the entry, encoded. It reads the entries appended and not synced yet
    /// too.
    ///
    /// # Errors
    ///
    /// - [`WalError::Closed`]: the log is closed.
    /// - [`WalError::SegmentNotFound`], [`WalError::OffsetOutOfRange`]: the log
    ///   doesn't hold the entry.
    /// - [`WalError::Record`]: its record is corrupted.
    /// - [`WalError::Io`]: the filesystem failed.
    pub async fn read<'b>(
        &self,
        offset: i64,
        buf: &'b mut Vec<u8>,
    ) -> Result<Record<'b>, WalError> {
        let timer = self.read_latency.timer(&self.runtime);
        let record = self.read_record(offset, buf).await;
        if let Ok(record) = &record {
            self.read_bytes.add(record.payload.len() as u64);
        }
        timer.done();
        record
    }

    async fn read_record<'b>(
        &self,
        offset: i64,
        buf: &'b mut Vec<u8>,
    ) -> Result<Record<'b>, WalError> {
        let _files = self.files.read().await;
        let (segment, read_only) = {
            let state = self.state.borrow();
            if state.closed {
                return Err(WalError::Closed);
            }
            if let Some(crcs) = state.recent.read(offset, buf) {
                return Ok(Record {
                    payload: buf,
                    previous_crc: crcs.previous_crc,
                    payload_crc: crcs.payload_crc,
                });
            }
            let segment = match &state.current {
                Some(current) if offset >= current.base_offset() => Some(current.clone()),
                _ => state
                    .pending_close
                    .iter()
                    .rev()
                    .find(|segment| offset >= segment.base_offset())
                    .cloned(),
            };
            (segment, state.read_only.clone())
        };
        if let Some(segment) = segment {
            let record = segment.read(offset, buf).await;
            self.count_read_error(&record);
            let released = release(segment).await;
            let record = record?;
            released?;
            return Ok(record);
        }
        let segment = read_only.get(offset).await?;
        let record = segment.read(offset, buf).await;
        self.count_read_error(&record);
        let released = readonly_segments::release(segment).await;
        let record = record?;
        released?;
        Ok(record)
    }

    /// Drops the entries after `last_safe_offset`, and returns the last offset
    /// of the log: their records are zeroed, and the segments after the one
    /// that holds `last_safe_offset` are removed. [`INVALID_OFFSET`] clears
    /// the log. The entries left count as synced.
    ///
    /// # Errors
    ///
    /// - [`WalError::Closed`]: the log is closed.
    /// - [`WalError::OffsetOutOfRange`]: `last_safe_offset` is after the last
    ///   entry.
    /// - [`WalError::Io`], [`WalError::Record`]: the filesystem failed, or a segment
    ///   is corrupted. The log may be left without a segment to append to:
    ///   then it can only be closed.
    pub async fn truncate(&self, last_safe_offset: i64) -> Result<i64, WalError> {
        if last_safe_offset == INVALID_OFFSET {
            self.clear().await?;
            return Ok(self.last_offset());
        }
        let _writes = self.writes.lock().await;
        let _files = self.files.write().await;
        let current = self.current()?;
        {
            let mut state = self.state.borrow_mut();
            state.generation += 1;
            state.recent.truncate(last_safe_offset);
        }
        self.drain_pending().await?;
        if self.state.borrow().last_appended == INVALID_OFFSET {
            return Ok(INVALID_OFFSET);
        }
        if last_safe_offset >= current.base_offset() {
            current.truncate(last_safe_offset).await?;
        } else {
            self.state.borrow_mut().current = None;
            unique(current).delete().await?;
            let read_only = self.read_only();
            loop {
                match read_only.pop_highest().await? {
                    None => {
                        self.clear_locked().await?;
                        return Ok(self.last_offset());
                    }
                    Some(segment) if last_safe_offset >= segment.base_offset() => {
                        let (base_offset, last_crc) = (segment.base_offset(), segment.last_crc());
                        readonly_segments::release(segment).await?;
                        let current = Rc::new(self.open_segment(base_offset, last_crc).await?);
                        self.state.borrow_mut().current = Some(current.clone());
                        current.truncate(last_safe_offset).await?;
                        break;
                    }
                    Some(segment) => unique(segment).delete().await?,
                }
            }
        }
        {
            let mut state = self.state.borrow_mut();
            state.last_appended = last_safe_offset;
            state.last_synced = last_safe_offset;
        }
        self.record_entries();
        Ok(last_safe_offset)
    }

    /// Removes all the entries, and their files: the next append starts the
    /// log again, at any offset.
    ///
    /// # Errors
    ///
    /// - [`WalError::Closed`]: the log is closed.
    /// - [`WalError::Io`]: the filesystem failed. The log may be left without a
    ///   segment to append to: then it can only be closed.
    pub async fn clear(&self) -> Result<(), WalError> {
        let _writes = self.writes.lock().await;
        let _files = self.files.write().await;
        if self.state.borrow().closed {
            return Err(WalError::Closed);
        }
        self.clear_locked().await
    }

    /// Stops its [`Trimmer`], if a [`Factory`](super::Factory) started one,
    /// then syncs and closes the segments rolled over, and closes the others,
    /// without syncing the one that appends go to, as the Go log leaves its
    /// mapping's pages to the kernel. Closing it again does nothing.
    ///
    /// # Errors
    ///
    /// [`WalError::Io`]: the filesystem failed. The log is closed all the same.
    pub async fn close(&self) -> Result<(), WalError> {
        let trimmer = self.trimmer.borrow_mut().take();
        if let Some(trimmer) = trimmer {
            trimmer.close().await;
        }
        let _writes = self.writes.lock().await;
        let _files = self.files.write().await;
        if mem::replace(&mut self.state.borrow_mut().closed, true) {
            return Ok(());
        }
        drop(self.active_entries.borrow_mut().take());
        let drained = self.drain_pending().await;
        let current = self.state.borrow_mut().current.take();
        let closed = match current {
            Some(current) => unique(current).close().await,
            None => Ok(()),
        };
        let read_only = self.read_only().close().await;
        drained.and(closed).and(read_only)
    }

    /// Closes the log and removes its files. Its directory is left behind,
    /// empty: roble's filesystem doesn't remove one.
    ///
    /// # Errors
    ///
    /// [`WalError::Io`]: the filesystem failed.
    pub async fn delete(&self) -> Result<(), WalError> {
        self.close().await?;
        let _writes = self.writes.lock().await;
        let _files = self.files.write().await;
        self.remove_files().await
    }

    pub(super) fn set_trimmer(&self, trimmer: Trimmer) {
        *self.trimmer.borrow_mut() = Some(trimmer);
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    /// Incremented when a truncation or a clear drops entries: a trim offset
    /// computed on the entries of an older generation doesn't apply to the
    /// entries that the log holds instead.
    pub(super) fn generation(&self) -> u64 {
        self.state.borrow().generation
    }

    /// Makes `first_offset` the first entry, and removes the read-only
    /// segments that end before the one holding it, calling `before_delete`
    /// first, as `trim` in Go. It does nothing when the generation changed,
    /// or when `first_offset` isn't after the first entry.
    pub(super) async fn trim(
        &self,
        first_offset: i64,
        generation: u64,
        before_delete: impl AsyncFnOnce() -> Result<(), WalError>,
    ) -> Result<(), WalError> {
        let _files = self.files.read().await;
        let (read_only, current) = {
            let state = self.state.borrow();
            if state.closed {
                return Err(WalError::Closed);
            }
            if state.generation != generation || first_offset <= state.first_offset {
                return Ok(());
            }
            let current = state
                .current
                .as_ref()
                .ok_or(WalError::Closed)?
                .base_offset();
            (state.read_only.clone(), current)
        };
        read_only.trim(first_offset, current, before_delete).await?;
        self.trim_ops.inc();
        self.state.borrow_mut().first_offset = first_offset;
        self.record_entries();
        Ok(())
    }

    async fn recover(&self) -> Result<(), WalError> {
        let mut segments = list_segments(&self.fs, &self.path).await?;
        let mut last_crc = 0;
        while let [.., previous, last] = segments[..] {
            match self.read_only().last_crc(previous).await {
                Ok(crc) => {
                    last_crc = crc;
                    break;
                }
                Err(WalError::EmptySegment { .. }) => {}
                Err(e) => return Err(e),
            }
            self.discard_trailing_segment(last).await?;
            segments.pop();
        }
        let first = segments.first().copied().unwrap_or(0);
        let last = segments.last().copied().unwrap_or(0);
        let current = self.open_segment(last, last_crc).await?;
        let mut state = self.state.borrow_mut();
        let last_offset = current.last_offset();
        state.last_appended = last_offset;
        state.last_synced = last_offset;
        state.first_offset = if first != last {
            first
        } else if last_offset >= 0 {
            current.base_offset()
        } else {
            INVALID_OFFSET
        };
        state.current = Some(Rc::new(current));
        Ok(())
    }

    async fn discard_trailing_segment(&self, base_offset: i64) -> Result<(), WalError> {
        tracing::warn!(
            wal_path = %self.path.display(),
            base_offset,
            "Discarding trailing wal segment that follows a segment with no entries."
        );
        SegmentConfig::new(&self.fs, &self.path, base_offset)
            .await?
            .remove_files(&self.fs)
            .await?;
        self.read_only().close().await?;
        self.reopen_read_only().await
    }

    async fn reopen_read_only(&self) -> Result<(), WalError> {
        let read_only =
            ReadOnlySegments::open(self.fs.clone(), self.runtime.clone(), &self.path).await?;
        self.state.borrow_mut().read_only = Rc::new(read_only);
        Ok(())
    }

    fn check_next_offset(&self, offset: i64) -> Result<(), WalError> {
        let state = self.state.borrow();
        if state.closed {
            return Err(WalError::Closed);
        }
        if offset < 0 {
            return Err(WalError::InvalidOffset { offset });
        }
        if state.last_appended != INVALID_OFFSET && offset != state.last_appended + 1 {
            return Err(WalError::InvalidNextOffset {
                offset,
                expected: state.last_appended + 1,
            });
        }
        Ok(())
    }

    async fn append_payload(
        &self,
        offset: i64,
        payload: &[u8],
        previous_crc: Option<u32>,
    ) -> Result<u32, WalError> {
        let restart = {
            let state = self.state.borrow();
            state.last_appended == INVALID_OFFSET
                && offset != 0
                && state.current.as_ref().is_none_or(|c| c.base_offset() == 0)
        };
        if restart {
            self.restart_at(offset, previous_crc.unwrap_or(0)).await?;
        }
        let mut current = self.current()?;
        let previous_crc = current.last_crc();
        match current.append(offset, payload) {
            Ok(()) => {}
            Err(WalError::SegmentFull { .. }) => {
                current = self.roll_over(current).await?;
                current.append(offset, payload)?;
            }
            Err(e) => return Err(e),
        }
        let payload_crc = current.last_crc();
        let mut state = self.state.borrow_mut();
        state.last_appended = offset;
        let first = state.first_offset == INVALID_OFFSET;
        if first {
            state.first_offset = offset;
        }
        state
            .recent
            .push(offset, payload, previous_crc, payload_crc);
        drop(state);
        if first {
            self.record_entries();
        }
        Ok(payload_crc)
    }

    async fn restart_at(&self, offset: i64, last_crc: u32) -> Result<(), WalError> {
        let _files = self.files.write().await;
        let current = {
            let mut state = self.state.borrow_mut();
            state.recent.clear();
            state.current.take()
        };
        if let Some(current) = current {
            unique(current).delete().await?;
        }
        let current = self.open_segment(offset, last_crc).await?;
        self.state.borrow_mut().current = Some(Rc::new(current));
        Ok(())
    }

    async fn roll_over(
        &self,
        rolled: Rc<ReadWriteSegment<F>>,
    ) -> Result<Rc<ReadWriteSegment<F>>, WalError> {
        let base_offset = self.state.borrow().last_appended + 1;
        let next = Rc::new(self.open_segment(base_offset, rolled.last_crc()).await?);
        self.state.borrow_mut().current = Some(next.clone());
        if self.options.sync_data {
            self.state.borrow_mut().pending_close.push(rolled);
            return Ok(next);
        }
        let synced = rolled.sync_file_if_needed().await;
        self.read_only().add(rolled.base_offset());
        let closed = release(rolled).await;
        synced.and(closed)?;
        Ok(next)
    }

    async fn drain_pending(&self) -> Result<(), WalError> {
        let pending = mem::take(&mut self.state.borrow_mut().pending_close);
        let mut result = Ok(());
        for segment in pending {
            let base_offset = segment.base_offset();
            let synced = segment.sync_file_if_needed().await;
            let flushed = segment.flush().await;
            let closed = release(segment).await;
            result = result.and(synced).and(flushed).and(closed);
            self.read_only().add(base_offset);
        }
        result
    }

    async fn clear_locked(&self) -> Result<(), WalError> {
        let cleared = self.clear_files().await;
        if cleared.is_err() {
            self.write_errors.inc();
        }
        self.record_entries();
        cleared
    }

    async fn clear_files(&self) -> Result<(), WalError> {
        {
            let mut state = self.state.borrow_mut();
            state.generation += 1;
            state.recent.clear();
        }
        let drained = self.drain_pending().await;
        let current = self.state.borrow_mut().current.take();
        let closed = match current {
            Some(current) => unique(current).close().await,
            None => Ok(()),
        };
        let read_only = self.read_only().close().await;
        let removed = self.remove_files().await;
        drained.and(closed).and(read_only).and(removed)?;

        let current = self.open_segment(0, 0).await?;
        self.state.borrow_mut().current = Some(Rc::new(current));
        self.reopen_read_only().await?;
        let mut state = self.state.borrow_mut();
        state.first_offset = INVALID_OFFSET;
        state.last_appended = INVALID_OFFSET;
        state.last_synced = INVALID_OFFSET;
        Ok(())
    }

    async fn remove_files(&self) -> Result<(), WalError> {
        let files = self.fs.list(&self.path).await.map_err(io_error(
            "failed to list files in wal directory",
            &self.path,
        ))?;
        for file in files {
            let path = self.path.join(&file.name);
            self.fs
                .remove(&path)
                .await
                .map_err(io_error("failed to remove wal file", &path))?;
        }
        self.fs
            .sync_dir(&self.path)
            .await
            .map_err(io_error("failed to sync the wal directory", &self.path))
    }

    async fn open_segment(
        &self,
        base_offset: i64,
        last_crc: u32,
    ) -> Result<ReadWriteSegment<F>, WalError> {
        let commit_offset = self.commit_offset.as_ref().map(|offset| offset());
        ReadWriteSegment::open(
            self.fs.clone(),
            &self.path,
            base_offset,
            self.options.segment_size,
            last_crc,
            commit_offset,
        )
        .await
    }

    /// Sets the gauge of the entries to what Go's callback reads: from the first
    /// to the last synced.
    fn record_entries(&self) {
        let state = self.state.borrow();
        let gauge = self.active_entries.borrow();
        let gauge = gauge.as_ref().expect("an open log has its gauge");
        gauge.record(state.last_synced - state.first_offset);
    }

    fn count_read_error<T>(&self, read: &Result<T, WalError>) {
        if matches!(read, Err(error) if !matches!(error, WalError::Closed)) {
            self.read_errors.inc();
        }
    }

    fn current(&self) -> Result<Rc<ReadWriteSegment<F>>, WalError> {
        self.state.borrow().current.clone().ok_or(WalError::Closed)
    }

    fn read_only(&self) -> Rc<ReadOnlySegments<F>> {
        self.state.borrow().read_only.clone()
    }
}

async fn release<F: Fs>(segment: Rc<ReadWriteSegment<F>>) -> Result<(), WalError> {
    match Rc::try_unwrap(segment) {
        Ok(segment) => segment.close().await,
        Err(_) => Ok(()),
    }
}

fn unique<T>(segment: Rc<T>) -> T {
    Rc::into_inner(segment).expect("no read or sync holds a segment while the log waits for them")
}

#[cfg(test)]
pub(super) mod tests;
