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
use fanwal::{Append, CommitWatch, EntryMeta, Log};
use oxia_proto::replication::LogEntry;

use super::ShardLog;
use super::read::term_at;
use crate::error::WalError;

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

    async fn truncate_after(&self, last_safe_offset: i64) -> Result<(), WalError> {
        let head = u64::try_from(last_safe_offset + 1).unwrap_or(0);
        Ok(self.truncate(head).await?)
    }

    async fn start_at(&self, offset: i64, previous_crc: u32) -> Result<(), WalError> {
        let offset = u64::try_from(offset).unwrap_or(0);
        Ok(self.reset(offset, previous_crc).await?)
    }

    async fn read(&self, offset: i64) -> Result<fanwal::Entry, WalError> {
        super::read::read(self, offset).await
    }

    async fn last_entry_id(&self) -> Result<oxia_proto::replication::EntryId, WalError> {
        let last = self.last_offset();
        if last == INVALID_OFFSET {
            return Ok(super::read::entry_id(oxia_db::INVALID_TERM, INVALID_OFFSET));
        }
        Ok(super::read::entry_id(term_at(self, last).await?, last))
    }

    async fn highest_entry_of_term(
        &self,
        term: i64,
    ) -> Result<oxia_proto::replication::EntryId, WalError> {
        super::read::highest_entry_of_term(self, term).await
    }
}

/// A watch of the log, at `offset` of the shard: none at [`INVALID_OFFSET`].
pub(crate) fn commit_watch(offset: i64) -> CommitWatch {
    CommitWatch::new(u64::try_from(offset).ok())
}

/// Sets the offset that the database applied, `applied`, which the log trims
/// up to: an applied entry is committed, so `quorum`, the offset that a
/// quorum committed, moves with it. Neither ever goes back.
pub(crate) fn set_applied(applied: &CommitWatch, quorum: &CommitWatch, offset: i64) {
    if let Ok(offset) = u64::try_from(offset) {
        quorum.set(offset);
        applied.set(offset);
    }
}

/// Sets the offset that a quorum committed, `quorum`, which the log holds: a
/// truncation or a recovery never drops an entry up to it.
pub(crate) fn set_committed(quorum: &CommitWatch, offset: i64) {
    if let Ok(offset) = u64::try_from(offset) {
        quorum.set(offset);
    }
}

/// The CRC of the record of the entry of `offset`, once its append resolved to
/// `appended`.
///
/// # Errors
///
/// The error of the append, and [`WalError::Misplaced`] when the log put the
/// entry at another offset: an append before it failed.
pub(crate) fn appended_crc(
    appended: Result<EntryMeta, fanwal::Error>,
    offset: i64,
) -> Result<u32, WalError> {
    let meta = appended?;
    let actual = to_offset(meta.offset);
    if actual != offset {
        return Err(WalError::Misplaced {
            expected: offset,
            actual,
        });
    }
    Ok(meta.checksum.unwrap_or_default())
}

/// An offset of fanwal as an offset of the shard.
pub(super) fn to_offset(offset: u64) -> i64 {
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
