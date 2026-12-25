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

//! The offsets and the writes of a shard's log.

use buffa::Message;
use fanwal::{Append, Log};
use oxia_proto::replication::{EntryId, LogEntry};

use super::ShardLog;
use super::read;
use crate::error::ShardError;

/// The offset of no entry, as Go's `InvalidOffset`.
pub const INVALID_OFFSET: i64 = -1;

impl ShardLog for Log {
    fn first_entry_offset(&self) -> i64 {
        if ShardLog::is_empty(self) {
            INVALID_OFFSET
        } else {
            to_offset(self.first_offset())
        }
    }

    fn last_offset(&self) -> i64 {
        if ShardLog::is_empty(self) {
            INVALID_OFFSET
        } else {
            to_offset(self.head()) - 1
        }
    }

    fn head_offset(&self) -> i64 {
        to_offset(self.head())
    }

    fn next_entry_offset(&self) -> i64 {
        to_offset(self.next_offset())
    }

    fn is_empty(&self) -> bool {
        self.first_offset() >= self.head()
    }

    fn append_entry(&self, entry: &LogEntry, buf: &mut Vec<u8>) -> Append {
        buf.clear();
        entry.encode(buf);
        // An entry holds its own offset: the log refuses it at any other
        self.append(u64::try_from(entry.offset).unwrap_or(u64::MAX), buf)
    }

    async fn truncate_after(&self, last_safe_offset: i64) -> Result<(), ShardError> {
        let head = u64::try_from(last_safe_offset + 1).unwrap_or(0);
        Ok(self.truncate(head).await?)
    }

    async fn start_at(&self, offset: i64, previous_crc: u32) -> Result<(), ShardError> {
        let offset = u64::try_from(offset).unwrap_or(0);
        Ok(self.reset(offset, previous_crc).await?)
    }

    async fn last_entry_id(&self) -> Result<EntryId, ShardError> {
        read::last_entry_id(self).await
    }

    async fn highest_entry_of_term(&self, term: i64) -> Result<EntryId, ShardError> {
        read::highest_entry_of_term(self, term).await
    }
}

/// An offset of fanwal as an offset of the shard.
pub(crate) fn to_offset(offset: u64) -> i64 {
    i64::try_from(offset).unwrap_or(i64::MAX)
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
#[path = "../test/wal/log.rs"]
pub mod tests;
