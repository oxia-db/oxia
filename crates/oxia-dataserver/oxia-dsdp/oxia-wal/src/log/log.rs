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

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::fmt;
use std::path::{Path, PathBuf};
use std::rc::Rc;

use fanwal::{Append, Format, Log, LogBuilder};
use oxia_metrics::KeyValue;
use tokio::sync::Mutex;

use crate::entry_crc::EntryCrc;
use crate::metrics::Metrics;
use crate::options::Options;
use crate::trimmer::LogSlot;
use crate::{INVALID_OFFSET, WalError};

const RECORD_HEADER_SIZE: u32 = 12;

const LARGE_CHUNK: u32 = 256 * 1024;

const BLOCK: u32 = 32 * 1024;

/// A shard's log, as `oxiad/dataserver/wal` is in Go: the entries, in the
/// order of their offsets, in segment files of the Go log's format
/// (`.txnx`/`.idxx`), which [fanwal] writes and reads. A directory moves
/// between the Go log and this one, both ways.
///
/// It lives on the thread of its shard, and its methods take `&self`, so that
/// the shard's tasks share it. The appends, a truncation, a clear and the
/// close take turns, one at a time; one sync runs at a time, beside the
/// appends; the reads run beside all of them, and fail with
/// [`WalError::OffsetOutOfRange`] or [`WalError::Trimmed`] when a truncation
/// or a trimming drops their entry.
///
/// Once a write fails, the log fails: every call returns
/// [`WalError::Failed`] until the log is opened again
/// ([`is_failed`](Self::is_failed)).
pub struct Wal {
    pub(super) log: Log,
    pub(super) path: PathBuf,
    pub(crate) options: Options,
    pub(super) writes: Mutex<()>,
    pub(super) syncs: Mutex<()>,
    pub(super) state: RefCell<State>,
    pub(super) trimming: Option<LogSlot>,
    pub(super) metrics: Rc<Metrics>,
    pub(super) counted: Option<OpenLog>,
}

pub(super) struct OpenLog(Rc<Cell<usize>>);

impl Drop for OpenLog {
    fn drop(&mut self) {
        self.0.set(self.0.get() - 1);
    }
}

pub(super) struct State {
    pub(super) last_appended: i64,
    pub(super) last_synced: i64,
    pub(super) pending: VecDeque<Pending>,
    pub(super) closed: bool,
    pub(super) failed: bool,
    pub(super) payload: Vec<u8>,
}

pub(super) struct Pending {
    pub(super) offset: i64,
    pub(super) append: Append,
    pub(super) crc: EntryCrc,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Operation {
    Open,
    Read,
    Write,
}

impl fmt::Debug for Wal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.state.borrow();
        f.debug_struct("Wal")
            .field("path", &self.path)
            .field("first_offset", &self.first_offset())
            .field("last_appended", &state.last_appended)
            .field("last_synced", &state.last_synced)
            .field("closed", &state.closed)
            .field("failed", &state.failed)
            .finish()
    }
}

impl Wal {
    /// Opens the log in `path`, creating the directory when it isn't there,
    /// and recovers its entries, as the Go log does. A damaged record at the
    /// end of the last segment fails it: without the commit offset, which
    /// [`Factory::new_wal`](crate::Factory::new_wal) gives, it can't tell an
    /// acknowledged entry from one that a crash cut short.
    ///
    /// # Errors
    ///
    /// - [`WalError::Io`]: the filesystem failed.
    /// - [`WalError::Corrupt`]: a segment is damaged.
    /// - [`WalError::Open`]: the directory holds segments of the format before
    ///   `.txnx`, or `options` can't work.
    pub async fn open(
        path: &Path,
        options: Options,
        labels: &[KeyValue],
    ) -> Result<Self, WalError> {
        Wal::open_with(path, options, labels, |builder, _| (builder, None)).await
    }

    pub(crate) async fn open_with(
        path: &Path,
        options: Options,
        labels: &[KeyValue],
        trimming: impl FnOnce(LogBuilder, &Rc<Metrics>) -> (LogBuilder, Option<LogSlot>),
    ) -> Result<Self, WalError> {
        let chunk_size = chunk_size(options.segment_size);
        let builder = Log::builder(path)
            .format(Format::V1)
            .segment_size(u64::from(options.segment_size))
            .chunk_size(chunk_size as usize)
            .max_entry_size(max_entry_size(options.segment_size))
            .memory_limit(options.memory_limit.max(2 * chunk_size as usize))
            .sync(options.sync_data);
        let metrics = Rc::new(Metrics::new(labels));
        let (builder, slot) = trimming(builder, &metrics);
        let log = builder.open().await.map_err(|error| {
            map_error(path, error, Operation::Open, INVALID_OFFSET, INVALID_OFFSET)
        })?;
        if let Some(slot) = &slot {
            slot.set(log.clone());
        }
        let last = if log.head() > log.first_offset() {
            offset(log.head()) - 1
        } else {
            INVALID_OFFSET
        };
        let wal = Wal {
            log,
            path: path.to_path_buf(),
            options,
            writes: Mutex::default(),
            syncs: Mutex::default(),
            state: RefCell::new(State {
                last_appended: last,
                last_synced: last,
                pending: VecDeque::new(),
                closed: false,
                failed: false,
                payload: Vec::new(),
            }),
            trimming: slot,
            metrics,
            counted: None,
        };
        wal.record_entries();
        Ok(wal)
    }

    /// The offset of the first entry, or [`INVALID_OFFSET`] when there is
    /// none.
    pub fn first_offset(&self) -> i64 {
        if self.state.borrow().last_appended == INVALID_OFFSET {
            INVALID_OFFSET
        } else {
            offset(self.log.first_offset())
        }
    }

    /// The offset of the last synced entry, or [`INVALID_OFFSET`] when there
    /// is none. The entries after it are appended, but not synced yet.
    pub fn last_offset(&self) -> i64 {
        self.state.borrow().last_synced
    }

    /// The size of the largest entry, as encoded, that the log can append: an
    /// entry, with the header of its record, must fit in a segment.
    pub fn max_entry_size(&self) -> usize {
        max_entry_size(self.options.segment_size)
    }

    /// Whether a write failed: the log takes nothing more, and its shard must
    /// open it again.
    pub fn is_failed(&self) -> bool {
        self.state.borrow().failed
    }

    /// Stops its trimming, waits for the appends made before it, and closes
    /// the log. Closing it again does nothing, and so does closing a log that
    /// failed, beyond releasing it.
    ///
    /// # Errors
    ///
    /// Those of the last writes: the log is closed all the same.
    pub async fn close(&self) -> Result<(), WalError> {
        self.shut(false).await
    }

    /// Closes the log, as [`close`](Self::close) does, and removes its
    /// directory.
    ///
    /// # Errors
    ///
    /// - [`WalError::Closed`]: the log was closed before.
    /// - [`WalError::Io`]: the directory can't be removed.
    pub async fn delete(&self) -> Result<(), WalError> {
        if self.state.borrow().closed {
            return Err(WalError::Closed);
        }
        self.shut(true).await
    }

    async fn shut(&self, delete: bool) -> Result<(), WalError> {
        if let Some(slot) = &self.trimming {
            slot.clear();
        }
        let _writes = self.writes.lock().await;
        let _turn = self.syncs.lock().await;
        if std::mem::replace(&mut self.state.borrow_mut().closed, true) {
            return Ok(());
        }
        self.metrics.unregister_entries();
        let failed = self.state.borrow().failed;
        let drained = self.drain().await;
        let log = self.log.clone();
        let closed = if delete {
            log.delete().await
        } else {
            log.close().await
        };
        let closed = closed.map_err(|error| self.error(error, Operation::Write, INVALID_OFFSET));
        if failed {
            return Ok(());
        }
        drained.and(closed)
    }

    pub(crate) fn error(
        &self,
        error: fanwal::Error,
        operation: Operation,
        offset: i64,
    ) -> WalError {
        let error = map_error(&self.path, error, operation, offset, self.first_offset());
        if matches!(error, WalError::Failed { .. })
            || (operation == Operation::Write && matches!(error, WalError::Io { .. }))
        {
            self.state.borrow_mut().failed = true;
        }
        error
    }

    pub(crate) fn count_in(&mut self, logs: Rc<Cell<usize>>) {
        logs.set(logs.get() + 1);
        self.counted = Some(OpenLog(logs));
    }

    pub(super) fn record_entries(&self) {
        let state = self.state.borrow();
        let entries = if state.last_synced == INVALID_OFFSET {
            0
        } else {
            state.last_synced - self.first_offset() + 1
        };
        self.metrics.record_entries(entries);
    }

    pub(super) fn check_open(&self) -> Result<(), WalError> {
        let state = self.state.borrow();
        if state.closed {
            Err(WalError::Closed)
        } else if state.failed {
            Err(WalError::Failed {
                path: self.path.clone(),
            })
        } else {
            Ok(())
        }
    }
}

impl Drop for Wal {
    fn drop(&mut self) {
        if let Some(slot) = &self.trimming {
            slot.clear();
        }
    }
}

fn map_error(
    path: &Path,
    error: fanwal::Error,
    operation: Operation,
    offset: i64,
    first: i64,
) -> WalError {
    let path = path.to_path_buf();
    match error {
        fanwal::Error::Trimmed { first } => WalError::Trimmed {
            offset,
            first: self::offset(first),
        },
        fanwal::Error::OutOfRange { head } => WalError::OffsetOutOfRange {
            offset,
            first,
            last: self::offset(head) - 1,
        },
        fanwal::Error::Failed => WalError::Failed { path },
        fanwal::Error::Closed => WalError::Closed,
        fanwal::Error::Corrupt { segment, position } => WalError::Corrupt {
            path,
            segment,
            position,
        },
        fanwal::Error::Io(source) => WalError::Io {
            context: match operation {
                Operation::Open => "failed to open the wal",
                Operation::Read => "failed to read the wal",
                Operation::Write => "failed to write the wal",
            },
            path,
            source,
        },
        source => WalError::Open { path, source },
    }
}

fn chunk_size(segment_size: u32) -> u32 {
    if segment_size.is_multiple_of(LARGE_CHUNK) && segment_size >= 2 * LARGE_CHUNK {
        LARGE_CHUNK
    } else {
        BLOCK
    }
}

fn max_entry_size(segment_size: u32) -> usize {
    segment_size.saturating_sub(RECORD_HEADER_SIZE) as usize
}

pub(crate) fn offset(offset: u64) -> i64 {
    i64::try_from(offset).unwrap_or(i64::MAX)
}

#[cfg(test)]
#[path = "../test/log/log.rs"]
mod tests;
