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

use std::collections::VecDeque;

use oxia_proto::replication::LogEntry;

pub(super) const MAX_APPENDED_ENTRIES: usize = 1024;
pub(super) const MAX_APPENDED_ENTRIES_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug)]
pub(super) struct AppendedEntry {
    pub(super) entry: LogEntry,
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "Go records it in the WAL checksum gauge, not ported yet"
        )
    )]
    pub(super) entry_crc: u32,
}

#[derive(Debug, Default)]
pub(super) struct AppendedEntries {
    ring: VecDeque<AppendedEntry>,
    bytes: usize,
}

impl AppendedEntries {
    pub(super) fn new() -> Self {
        AppendedEntries {
            ring: VecDeque::with_capacity(MAX_APPENDED_ENTRIES),
            bytes: 0,
        }
    }

    pub(super) fn add(&mut self, entry: LogEntry, entry_crc: u32) {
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

    pub(super) fn take(&mut self, offset: i64) -> (Option<AppendedEntry>, i64) {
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

    pub(super) fn clear(&mut self) {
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
mod tests;
