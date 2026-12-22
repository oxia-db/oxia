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

//! The entries that a follower appended to its WAL and hasn't applied yet,
//! from `appended_entries.go`.

use std::collections::VecDeque;

use oxia_proto::replication::LogEntry;
use oxia_wal::EntryCrc;

/// The most entries that [`AppendedEntries`] holds. A follower that keeps up
/// with the leader only needs the entries between its commit offset and its
/// head; one further behind reads the rest from the WAL.
pub const MAX_APPENDED_ENTRIES: usize = 1024;
/// The most bytes of values that [`AppendedEntries`] holds.
pub const MAX_APPENDED_ENTRIES_BYTES: usize = 4 * 1024 * 1024;

/// An entry that a replication stream appended to the WAL.
#[derive(Debug)]
pub struct AppendedEntry {
    /// The entry.
    pub entry: LogEntry,
    /// The chained CRC of the WAL after the entry, once it is synced.
    pub entry_crc: EntryCrc,
}

/// A bounded FIFO of the entries that a follower's replication stream appended
/// to the WAL, which its state applier applies instead of reading them back
/// from the WAL, as Go's `appendedEntries`.
///
/// It holds consecutive entries, within [`MAX_APPENDED_ENTRIES`] entries and
/// [`MAX_APPENDED_ENTRIES_BYTES`] bytes of values: once an entry doesn't fit,
/// it drops the next ones too, until the state applier has taken all the
/// entries it holds. The state applier reads the dropped entries from the WAL.
#[derive(Debug, Default)]
pub struct AppendedEntries {
    ring: VecDeque<AppendedEntry>,
    bytes: usize,
}

impl AppendedEntries {
    /// An empty buffer, with room for [`MAX_APPENDED_ENTRIES`] entries.
    #[must_use]
    pub fn new() -> Self {
        AppendedEntries {
            ring: VecDeque::with_capacity(MAX_APPENDED_ENTRIES),
            bytes: 0,
        }
    }

    /// Holds an entry appended to the WAL, with the chained CRC of the WAL after
    /// it, unless it doesn't follow the last entry held, or doesn't fit.
    pub fn add(&mut self, entry: LogEntry, entry_crc: EntryCrc) {
        if let Some(last) = self.ring.back()
            && entry.offset != last.entry.offset + 1
        {
            return;
        }
        if self.ring.len() == MAX_APPENDED_ENTRIES
            || self.bytes + entry.value.len() > MAX_APPENDED_ENTRIES_BYTES
        {
            return;
        }
        self.bytes += entry.value.len();
        self.ring.push_back(AppendedEntry { entry, entry_crc });
    }

    /// Removes and returns the entry at `offset`, when it is the first one held
    /// after dropping the entries before it, which the state applier read from
    /// the WAL instead. Also returns the offset of the first entry held:
    /// `offset` when it took the entry, or [`i64::MAX`] when it holds none.
    pub fn take(&mut self, offset: i64) -> (Option<AppendedEntry>, i64) {
        while self
            .ring
            .front()
            .is_some_and(|first| first.entry.offset < offset)
        {
            self.drop_first();
        }
        let Some(first) = self.ring.front() else {
            return (None, i64::MAX);
        };
        if first.entry.offset != offset {
            return (None, first.entry.offset);
        }
        (self.drop_first(), offset)
    }

    /// Drops all the entries held.
    pub fn clear(&mut self) {
        self.ring.clear();
        self.bytes = 0;
    }

    fn drop_first(&mut self) -> Option<AppendedEntry> {
        let first = self.ring.pop_front()?;
        self.bytes -= first.entry.value.len();
        Some(first)
    }
}

#[cfg(test)]
#[path = "../../test/controller/follow/appended_entries.rs"]
mod tests;
