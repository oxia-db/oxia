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

use std::fmt;

use fanwal::Cursor;

use super::{INVALID_OFFSET, Wal, WalError};

/// An entry that the log holds, as it reads it back.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Record<'a> {
    /// The entry, encoded.
    pub payload: &'a [u8],
    /// The CRC that the record chains from: the previous record's.
    pub previous_crc: u32,
    /// The CRC of the record.
    pub payload_crc: u32,
}

/// Reads the entries of a [`Wal`] one after the other, as the readers of
/// `wal_reader.go` do in Go: forward from an offset, or backward from the
/// last entry.
///
/// A reader sees the entries that are synced: [`has_next`] stops at
/// [`Wal::last_offset`]. [`read_next`] reads the next durable entry whatever
/// it says, as Go's `ReadNext` does, and fails past them.
///
/// [`has_next`]: Self::has_next
/// [`read_next`]: Self::read_next
pub struct Reader<'a> {
    wal: &'a Wal,
    next_offset: i64,
    direction: Direction,
    closed: bool,
    cursor: Option<Cursor>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Direction {
    Forward,
    Backward,
}

impl fmt::Debug for Reader<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Reader")
            .field("next_offset", &self.next_offset)
            .field("direction", &self.direction)
            .field("closed", &self.closed)
            .finish_non_exhaustive()
    }
}

impl Wal {
    /// A reader of the entries after `after`, towards the end of the log, as
    /// `NewReader` in Go. [`INVALID_OFFSET`] reads from the first entry.
    ///
    /// # Errors
    ///
    /// [`WalError::Trimmed`]: the entry after `after` is before the first entry
    /// of the log.
    pub fn reader(&self, after: i64) -> Result<Reader<'_>, WalError> {
        let next_offset = after + 1;
        let first = self.first_offset();
        if next_offset < first {
            return Err(WalError::Trimmed {
                offset: next_offset,
                first,
            });
        }
        Ok(self.new_reader(next_offset, Direction::Forward))
    }

    /// A reader of the entries from the last synced one, towards the first
    /// one, as `NewReverseReader` in Go.
    pub fn reverse_reader(&self) -> Reader<'_> {
        self.new_reader(self.last_offset(), Direction::Backward)
    }

    fn new_reader(&self, next_offset: i64, direction: Direction) -> Reader<'_> {
        Reader {
            wal: self,
            next_offset,
            direction,
            closed: false,
            cursor: None,
        }
    }
}

impl Reader<'_> {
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
    /// and moves the reader past it. Going forward, it reads through one
    /// cursor of the log; going backward, it opens one per entry.
    ///
    /// # Errors
    ///
    /// - [`WalError::ReaderClosed`]: the reader is closed.
    /// - Those of [`Wal::read`]. The reader doesn't move.
    pub async fn read_next<'b>(&mut self, buf: &'b mut Vec<u8>) -> Result<Record<'b>, WalError> {
        if self.closed {
            return Err(WalError::ReaderClosed);
        }
        let record = match self.direction {
            Direction::Forward => {
                self.wal
                    .read_with(&mut self.cursor, self.next_offset, buf)
                    .await?
            }
            Direction::Backward => self.wal.read(self.next_offset, buf).await?,
        };
        match self.direction {
            Direction::Forward => self.next_offset += 1,
            Direction::Backward => self.next_offset -= 1,
        }
        Ok(record)
    }

    /// Closes the reader: it reads nothing more.
    pub fn close(&mut self) {
        self.closed = true;
        self.cursor = None;
    }
}

#[cfg(test)]
#[path = "test/reader.rs"]
mod tests;
