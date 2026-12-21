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

use oxia_metrics::{
    self as metric, Counter, KeyValue, LatencyHistogram, SyncGauge, Unit, new_counter,
    new_latency_histogram,
};
use oxia_rt::Runtime;
use roble::Fs;
use tokio::sync::{Mutex, RwLock};

use crate::wal::codec::Codec;
use crate::wal::options::Options;
use crate::wal::readonly_segments::ReadOnlySegments;
use crate::wal::readwrite_segment::ReadWriteSegment;
use crate::wal::recent_entries::RecentEntries;
use crate::wal::trimmer::Trimmer;
use crate::wal::{INVALID_OFFSET, WalError};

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
/// clear or the close, which wait for them to end. Without
/// [`Options::sync_data`], an append that rolls a segment over closes it in a
/// turn of the syncs, as a sync would.
pub struct Wal<F: Fs> {
    pub(super) fs: F,
    pub(super) runtime: Runtime,
    pub(super) path: PathBuf,
    pub(super) options: Options,
    commit_offset: Option<CommitOffset>,
    pub(super) writes: Mutex<()>,
    pub(super) files: RwLock<()>,
    pub(super) syncs: Mutex<()>,
    pub(super) state: RefCell<State<F>>,
    trimmer: RefCell<Option<Trimmer>>,
    pub(super) append_latency: LatencyHistogram,
    pub(super) append_bytes: Counter,
    pub(super) read_latency: LatencyHistogram,
    pub(super) read_bytes: Counter,
    pub(super) trim_ops: Counter,
    read_errors: Counter,
    pub(super) write_errors: Counter,
    pub(super) sync_latency: LatencyHistogram,
    active_entries: RefCell<Option<SyncGauge>>,
}

pub(super) struct State<F: Fs> {
    pub(super) current: Option<Rc<ReadWriteSegment<F>>>,
    /// The segments rolled over, oldest first, not handed over to `read_only`
    /// yet: until their records are in their files, the reads find them here.
    pub(super) pending_close: Vec<Rc<ReadWriteSegment<F>>>,
    pub(super) read_only: Rc<ReadOnlySegments<F>>,
    pub(super) first_offset: i64,
    pub(super) last_appended: i64,
    pub(super) last_synced: i64,
    pub(super) closed: bool,
    pub(super) payload: Vec<u8>,
    pub(super) recent: RecentEntries,
    pub(super) generation: u64,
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
    /// A segment before the last one that doesn't end with the entry before
    /// the last one's first, as one with no entry, lost its last entries in a
    /// crash before they were synced: the syncs close the segments rolled over
    /// in order before they acknowledge, so the entries of the last segment
    /// were never acknowledged either, and the recovery removes that segment,
    /// and goes on from the one before it.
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
                "oxia_server_wal_trim_count",
                "The number of trim operations happening on the WAL",
                Unit::NONE,
                labels,
            ),
            read_errors: new_counter(
                "oxia_server_wal_read_errors_count",
                "The number of IO errors in the WAL read operations",
                Unit::NONE,
                labels,
            ),
            write_errors: new_counter(
                "oxia_server_wal_write_errors_count",
                "The number of IO errors in the WAL read operations",
                Unit::NONE,
                labels,
            ),
            sync_latency: new_latency_histogram(
                "oxia_server_wal_sync_latency",
                "The time it takes to fsync the wal data on disk",
                labels,
            ),
            active_entries: RefCell::new(Some(metric::new_sync_gauge(
                "oxia_server_wal_entries_count",
                "The number of active entries in the wal",
                Unit::NONE,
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

    /// Stops its [`Trimmer`], if a [`Factory`](crate::wal::Factory) started one,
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

    pub(in crate::wal) fn set_trimmer(&self, trimmer: Trimmer) {
        *self.trimmer.borrow_mut() = Some(trimmer);
    }

    pub(in crate::wal) fn path(&self) -> &Path {
        &self.path
    }

    /// Incremented when a truncation or a clear drops entries: a trim offset
    /// computed on the entries of an older generation doesn't apply to the
    /// entries that the log holds instead.
    pub(in crate::wal) fn generation(&self) -> u64 {
        self.state.borrow().generation
    }

    pub(super) async fn open_segment(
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
    /// to the last synced.
    pub(super) fn record_entries(&self) {
        let state = self.state.borrow();
        let gauge = self.active_entries.borrow();
        let gauge = gauge.as_ref().expect("an open log has its gauge");
        gauge.record(state.last_synced - state.first_offset);
    }

    pub(super) fn count_read_error<T>(&self, read: &Result<T, WalError>) {
        if matches!(read, Err(error) if !matches!(error, WalError::Closed)) {
            self.read_errors.inc();
        }
    }

    pub(super) fn current(&self) -> Result<Rc<ReadWriteSegment<F>>, WalError> {
        self.state.borrow().current.clone().ok_or(WalError::Closed)
    }

    pub(super) fn read_only(&self) -> Rc<ReadOnlySegments<F>> {
        self.state.borrow().read_only.clone()
    }
}

pub(super) async fn release<F: Fs>(segment: Rc<ReadWriteSegment<F>>) -> Result<(), WalError> {
    match Rc::try_unwrap(segment) {
        Ok(segment) => segment.close().await,
        Err(_) => Ok(()),
    }
}

pub(super) fn unique<T>(segment: Rc<T>) -> T {
    Rc::into_inner(segment).expect("no read or sync holds a segment while the log waits for them")
}
