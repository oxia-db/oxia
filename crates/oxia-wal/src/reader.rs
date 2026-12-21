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

use std::io;

use compio_sim_buggify::buggify;
use roble::Fs;

use super::codec::Record;
use super::{INVALID_OFFSET, Wal, WalError};

/// The failpoint, compio-sim's `buggify!`, that fails [`Reader::read_next`] with
/// an I/O error of the [`io::ErrorKind`] that a test forces, before it reads, as the hooks of `ReadNext` do in Go's
/// tests of the leader.
pub const READ_NEXT: &str = "reader.readNext";

/// Reads the entries of a [`Wal`] one after the other, as the readers of
/// `wal_reader.go` do in Go: forward from an offset, or backward from the
/// last entry.
///
/// A reader sees the entries that are synced: [`has_next`] stops at
/// [`Wal::last_offset`]. [`read_next`] reads the next entry whatever it says,
/// as Go's `ReadNext` does, and fails past the end of the log.
///
/// [`has_next`]: Self::has_next
/// [`read_next`]: Self::read_next
#[derive(Debug)]
pub struct Reader<'a, F: Fs> {
    wal: &'a Wal<F>,
    next_offset: i64,
    direction: Direction,
    closed: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Direction {
    Forward,
    Backward,
}

impl<F: Fs> Wal<F> {
    /// A reader of the entries after `after`, towards the end of the log, as
    /// `NewReader` in Go. [`INVALID_OFFSET`] reads from the first entry.
    ///
    /// # Errors
    ///
    /// [`WalError::Trimmed`]: the entry after `after` is before the first entry
    /// of the log.
    pub fn reader(&self, after: i64) -> Result<Reader<'_, F>, WalError> {
        let next_offset = after + 1;
        let first = self.first_offset();
        if next_offset < first {
            return Err(WalError::Trimmed {
                offset: next_offset,
                first,
            });
        }
        Ok(Reader {
            wal: self,
            next_offset,
            direction: Direction::Forward,
            closed: false,
        })
    }

    /// A reader of the entries from the last synced one, towards the first
    /// one, as `NewReverseReader` in Go.
    pub fn reverse_reader(&self) -> Reader<'_, F> {
        Reader {
            wal: self,
            next_offset: self.last_offset(),
            direction: Direction::Backward,
            closed: false,
        }
    }
}

impl<F: Fs> Reader<'_, F> {
    /// Whether there is an entry to read: a synced one, going forward, or one
    /// from the first entry on, going backward. A closed reader has none.
    #[must_use]
    pub fn has_next(&self) -> bool {
        if self.closed {
            return false;
        }
        match self.direction {
            Direction::Forward => self.next_offset <= self.wal.last_offset(),
            Direction::Backward => {
                let first = self.wal.first_offset();
                first != INVALID_OFFSET && self.next_offset != first - 1
            }
        }
    }

    /// Reads the record of the next entry into `buf`, as [`Wal::read`] does,
    /// and moves the reader past it.
    ///
    /// # Errors
    ///
    /// - [`WalError::ReaderClosed`]: the reader is closed.
    /// - Those of [`Wal::read`]: past the end of the log, or before its first
    ///   entry, [`WalError::OffsetOutOfRange`] or [`WalError::SegmentNotFound`].
    ///   The reader doesn't move.
    pub async fn read_next<'b>(&mut self, buf: &'b mut Vec<u8>) -> Result<Record<'b>, WalError> {
        if self.closed {
            return Err(WalError::ReaderClosed);
        }
        if buggify!(name = READ_NEXT, p = 0.0) {
            let kind = compio_sim_buggify::value(READ_NEXT).unwrap_or(io::ErrorKind::Other);
            return Err(WalError::io(
                "failed to read wal entry",
                self.wal.path(),
                io::Error::from(kind).into(),
            ));
        }
        let record = self.wal.read(self.next_offset, buf).await?;
        match self.direction {
            Direction::Forward => self.next_offset += 1,
            Direction::Backward => self.next_offset -= 1,
        }
        Ok(record)
    }

    /// Closes the reader: it reads nothing more.
    pub fn close(&mut self) {
        self.closed = true;
    }
}

#[cfg(any(test, feature = "test-util"))]
#[allow(
    missing_docs,
    missing_debug_implementations,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::must_use_candidate,
    clippy::return_self_not_must_use,
    clippy::new_without_default
)]
#[cfg_attr(
    not(test),
    allow(dead_code, unused_imports, clippy::all, clippy::pedantic)
)]
#[path = "test/reader.rs"]
pub mod tests;
