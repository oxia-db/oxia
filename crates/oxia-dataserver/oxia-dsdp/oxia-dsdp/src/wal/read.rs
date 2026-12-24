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

//! The reads of single entries: the head of the log, and where a term ends.

use buffa::MessageView;
use fanwal::Entry;
use oxia_db::INVALID_TERM;
use oxia_proto::replication::{EntryId, LogEntryView};

use super::shard_wal::{INVALID_OFFSET, ShardWal};
use crate::error::WalError;

impl ShardWal {
    /// The durable entry at `offset`.
    ///
    /// # Errors
    ///
    /// [`fanwal::Error::Trimmed`] below the first entry,
    /// [`fanwal::Error::OutOfRange`] at or past the head, and the failures of
    /// the log.
    pub async fn read(&self, offset: i64) -> Result<Entry, WalError> {
        let head = self.log().head();
        let offset = u64::try_from(offset).map_err(|_| fanwal::Error::Trimmed {
            first: self.log().first_offset(),
        })?;
        if offset >= head {
            return Err(fanwal::Error::OutOfRange { head }.into());
        }
        let mut cursor = self.observe(self.log().cursor(offset))?;
        let read = self.observe(cursor.next().await)?;
        read.ok_or_else(|| fanwal::Error::Closed.into())
    }

    /// The id of the last durable entry, or the invalid one if the log holds
    /// none, as Go's `getLastEntryIdInWal`.
    ///
    /// # Errors
    ///
    /// Those of [`read`](Self::read), and [`WalError::Decode`].
    pub async fn last_entry_id(&self) -> Result<EntryId, WalError> {
        let last = self.last_offset();
        if last == INVALID_OFFSET {
            return Ok(entry_id(INVALID_TERM, INVALID_OFFSET));
        }
        Ok(entry_id(self.term_at(last).await?, last))
    }

    /// The id of the last entry of `term` or of an earlier one, or the invalid
    /// one if the log has none, as Go's `getHighestEntryOfTerm`. The terms of
    /// the entries never go down, so it finds it by a binary search, which
    /// reads the entries forward.
    ///
    /// # Errors
    ///
    /// Those of [`read`](Self::read), and [`WalError::Decode`].
    pub async fn highest_entry_of_term(&self, term: i64) -> Result<EntryId, WalError> {
        if self.is_empty() {
            return Ok(entry_id(INVALID_TERM, INVALID_OFFSET));
        }
        // The first entry past `term` is in [low, high]: high when none is
        let (mut low, mut high) = (self.first_offset(), self.head());
        while low < high {
            let middle = low + (high - low) / 2;
            let middle_term = self.term_at(middle).await?;
            if middle_term <= term {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        if low == self.first_offset() {
            return Ok(entry_id(INVALID_TERM, INVALID_OFFSET));
        }
        let offset = low - 1;
        Ok(entry_id(self.term_at(offset).await?, offset))
    }

    async fn term_at(&self, offset: i64) -> Result<i64, WalError> {
        let entry = self.read(offset).await?;
        let view = LogEntryView::decode_view(&entry)
            .map_err(|source| WalError::Decode { offset, source })?;
        Ok(view.term)
    }
}

fn entry_id(term: i64, offset: i64) -> EntryId {
    EntryId {
        term,
        offset,
        ..EntryId::default()
    }
}
