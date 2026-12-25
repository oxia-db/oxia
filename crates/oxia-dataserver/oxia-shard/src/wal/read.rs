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

//! The last entry of the log, and that of a term.

use buffa::MessageView;
use fanwal::Log;
use oxia_db::INVALID_TERM;
use oxia_proto::replication::{EntryId, LogEntryView};

use super::ShardLog;
use super::log::INVALID_OFFSET;
use crate::error::ShardError;

pub(super) async fn last_entry_id(log: &Log) -> Result<EntryId, ShardError> {
    let last = log.last_offset();
    if last == INVALID_OFFSET {
        return Ok(entry_id(INVALID_TERM, INVALID_OFFSET));
    }
    Ok(entry_id(term_at(log, last).await?, last))
}

pub(super) async fn highest_entry_of_term(log: &Log, term: i64) -> Result<EntryId, ShardError> {
    if ShardLog::is_empty(log) {
        return Ok(entry_id(INVALID_TERM, INVALID_OFFSET));
    }
    let first = log.first_entry_offset();
    // The first entry past `term` is in [low, high]: high when none is
    let (mut low, mut high) = (first, log.head_offset());
    while low < high {
        let middle = low + (high - low) / 2;
        let middle_term = term_at(log, middle).await?;
        if middle_term <= term {
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    if low == first {
        return Ok(entry_id(INVALID_TERM, INVALID_OFFSET));
    }
    let offset = low - 1;
    Ok(entry_id(term_at(log, offset).await?, offset))
}

/// The term of the entry at `offset`, which the log holds.
async fn term_at(log: &Log, offset: i64) -> Result<i64, ShardError> {
    let mut cursor = log.cursor(u64::try_from(offset).unwrap_or(0))?;
    let entry = cursor.next().await?.ok_or(fanwal::Error::Closed)?;
    let entry = LogEntryView::decode_view(&entry);
    let entry = entry.map_err(|source| ShardError::InvalidEntry { offset, source })?;
    Ok(entry.term)
}

fn entry_id(term: i64, offset: i64) -> EntryId {
    EntryId {
        term,
        offset,
        ..EntryId::default()
    }
}
