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

//! What reads the log of a shard: how far it goes, and its entries.

use buffa::MessageView;
use fanwal::Cursor;
use oxia_db::{INVALID_OFFSET, INVALID_TERM};
use oxia_proto::replication::{EntryId, LogEntryView};

use super::{OffsetSubscription, WatchedOffset, to_offset};
use crate::error::ShardError;

/// What reads the [`Log`](super::Log) of a shard. A clone is another reader. None keeps the log open:
/// once it is closed, their cursors end, and they only tell how far it went.
///
/// The entries are [`LogEntry`](oxia_proto::replication::LogEntry)s, at offsets that are `i64`, with
/// [`INVALID_OFFSET`] for none, as in Go; fanwal's are `u64`.
#[derive(Clone, Debug)]
pub(crate) struct LogReader {
    /// fanwal's handle, which only the owner of the log writes with.
    pub(super) wal: fanwal::Log,
    pub(super) quorum_commit: WatchedOffset,
    applied: WatchedOffset,
}

impl LogReader {
    /// The first reader of `wal`, which watches `quorum_commit` and `applied`.
    pub(super) fn new(
        wal: fanwal::Log,
        quorum_commit: WatchedOffset,
        applied: WatchedOffset,
    ) -> Self {
        LogReader {
            wal,
            quorum_commit,
            applied,
        }
    }

    /// Where the log starts: at its first entry, or at the next one when it holds none.
    pub(crate) fn start_offset(&self) -> i64 {
        to_offset(self.wal.first_offset())
    }

    /// The offset of the last entry on the disk of this member, in the log, or, when it holds none, in
    /// the database: a snapshot brought it. [`INVALID_OFFSET`] before the first entry.
    pub(crate) fn durable_offset(&self) -> i64 {
        to_offset(self.wal.head()) - 1
    }

    /// The offset of the first entry of the log, or [`INVALID_OFFSET`] when it holds none.
    pub(crate) fn first_offset(&self) -> i64 {
        if self.is_empty() {
            INVALID_OFFSET
        } else {
            self.start_offset()
        }
    }

    /// The offset of the last durable entry of the log, or [`INVALID_OFFSET`] when it holds
    /// none. The entries appended after it are not durable yet.
    pub(crate) fn last_offset(&self) -> i64 {
        if self.is_empty() {
            INVALID_OFFSET
        } else {
            self.durable_offset()
        }
    }

    fn is_empty(&self) -> bool {
        self.durable_offset() < self.start_offset()
    }

    /// The offset that the next entry appended to the log gets: past those appended, durable
    /// or not. It goes back once an append fails, which drops those after it.
    pub(crate) fn next_offset(&self) -> i64 {
        to_offset(self.wal.next_offset())
    }

    /// The offset up to which a majority holds the entries, and this member too.
    pub(crate) fn quorum_commit_offset(&self) -> i64 {
        self.quorum_commit.get()
    }

    /// For a task that waits for the quorum commit offset.
    pub(crate) fn subscribe_quorum_commit(&self) -> OffsetSubscription {
        self.quorum_commit.subscribe()
    }

    /// The offset of the last entry applied to the database, for what applies them, which moves it: the
    /// log trims up to there.
    pub(crate) fn applied(&self) -> &WatchedOffset {
        &self.applied
    }

    /// The offset of the last entry applied to the database.
    pub(crate) fn applied_offset(&self) -> i64 {
        self.applied.get()
    }

    /// Reads the durable entries from the one at `offset` on, and waits for the next ones.
    ///
    /// # Errors
    ///
    /// Those of the log, [`fanwal::Error::Trimmed`] if it [starts](Self::start_offset) after
    /// `offset`.
    pub(crate) fn cursor(&self, offset: i64) -> Result<Cursor, ShardError> {
        Ok(self.wal.cursor(u64::try_from(offset).unwrap_or(0))?)
    }

    /// The id of the last durable entry of the log, or the invalid one when it holds none, as
    /// Go's `getLastEntryIdInWal`.
    ///
    /// # Errors
    ///
    /// Those of [`entry_id`](Self::entry_id).
    pub(crate) async fn last_entry_id(&self) -> Result<EntryId, ShardError> {
        self.entry_id(self.last_offset()).await
    }

    /// The id of the entry at `offset`, which the log holds, or the invalid one at
    /// [`INVALID_OFFSET`].
    ///
    /// # Errors
    ///
    /// The failures of the log, and [`ShardError::EntryInvalid`].
    pub(crate) async fn entry_id(&self, offset: i64) -> Result<EntryId, ShardError> {
        let entry_id = |term| EntryId {
            term,
            offset,
            ..EntryId::default()
        };
        if offset == INVALID_OFFSET {
            return Ok(entry_id(INVALID_TERM));
        }
        let mut cursor = self.cursor(offset)?;
        let entry = cursor.next().await?.ok_or(fanwal::Error::Closed)?;
        let entry = LogEntryView::decode_view(&entry);
        let entry = entry.map_err(|source| ShardError::EntryInvalid { offset, source })?;
        Ok(entry_id(entry.term))
    }
}

#[cfg(test)]
#[path = "../../test/storage/log/reader.rs"]
mod tests;
