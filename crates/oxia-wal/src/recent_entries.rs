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

pub(super) const MAX_ENTRIES: usize = 1024;
pub(super) const MAX_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Default)]
pub(super) struct RecentEntries {
    entries: VecDeque<Entry>,
    bytes: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Crcs {
    pub(super) previous_crc: u32,
    pub(super) payload_crc: u32,
}

#[derive(Debug)]
struct Entry {
    offset: i64,
    payload: Vec<u8>,
    previous_crc: u32,
    payload_crc: u32,
}

impl RecentEntries {
    pub(super) fn push(
        &mut self,
        offset: i64,
        payload: &[u8],
        previous_crc: u32,
        payload_crc: u32,
    ) {
        if self
            .entries
            .back()
            .is_some_and(|last| last.offset + 1 != offset)
        {
            self.clear();
        }
        let mut buf = if self.entries.len() == MAX_ENTRIES {
            self.pop_front()
        } else {
            Vec::new()
        };
        buf.clear();
        buf.extend_from_slice(payload);
        self.bytes += buf.len();
        self.entries.push_back(Entry {
            offset,
            payload: buf,
            previous_crc,
            payload_crc,
        });
        while self.bytes > MAX_BYTES {
            self.pop_front();
        }
    }

    pub(super) fn read(&self, offset: i64, buf: &mut Vec<u8>) -> Option<Crcs> {
        let first = self.entries.front()?.offset;
        let entry = self.entries.get(usize::try_from(offset - first).ok()?)?;
        buf.clear();
        buf.extend_from_slice(&entry.payload);
        Some(Crcs {
            previous_crc: entry.previous_crc,
            payload_crc: entry.payload_crc,
        })
    }

    pub(super) fn truncate(&mut self, last_safe_offset: i64) {
        while self
            .entries
            .back()
            .is_some_and(|last| last.offset > last_safe_offset)
        {
            let last = self.entries.pop_back().expect("checked above");
            self.bytes -= last.payload.len();
        }
    }

    pub(super) fn clear(&mut self) {
        self.entries.clear();
        self.bytes = 0;
    }

    fn pop_front(&mut self) -> Vec<u8> {
        let first = self
            .entries
            .pop_front()
            .expect("only called when not empty");
        self.bytes -= first.payload.len();
        first.payload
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
#[path = "test/recent_entries.rs"]
pub mod tests;
