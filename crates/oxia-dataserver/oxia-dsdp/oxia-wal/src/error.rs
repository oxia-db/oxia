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
use std::path::PathBuf;

/// What failed in the log.
#[derive(Debug, thiserror::Error)]
pub enum WalError {
    /// The filesystem failed. If a write failed, the log fails too: it
    /// takes nothing more, and only a reopen recovers it.
    #[error("{context} {}: {source}", path.display())]
    Io {
        /// What the log was doing.
        context: &'static str,
        /// The directory of the log.
        path: PathBuf,
        /// Why.
        source: io::Error,
    },
    /// A segment is damaged where an entry must be, as Go's
    /// `ErrDataCorrupted`: a record fails its CRC, ends early or is missing.
    #[error("data corrupted: wal segment {segment} of {} at byte {position}", path.display())]
    Corrupt {
        /// The directory of the log.
        path: PathBuf,
        /// The first offset of the segment.
        segment: u64,
        /// Where in the segment's file.
        position: u64,
    },
    /// The log can't be opened: its directory holds segments of the format
    /// before `.txnx`, or its options can't work.
    #[error("failed to open the wal in {}: {source}", path.display())]
    Open {
        /// The directory of the log.
        path: PathBuf,
        /// Why.
        source: fanwal::Error,
    },
    /// An earlier write failed: the log takes nothing more until it is
    /// opened again, as the shard is when its controller is replaced.
    #[error("an earlier write of the wal in {} failed: it must be opened again", path.display())]
    Failed {
        /// The directory of the log.
        path: PathBuf,
    },
    /// The log doesn't hold the entry, as `ErrOffsetOverflow` in Go.
    #[error("offset overflow: entry {offset} isn't in the wal, from {first} to {last}")]
    OffsetOutOfRange {
        /// The entry asked for.
        offset: i64,
        /// The first entry of the log.
        first: i64,
        /// The last durable entry of the log.
        last: i64,
    },
    /// An append isn't of the entry after the last one, as
    /// `ErrInvalidArgument` in Go.
    #[error("invalid next offset in wal: {offset}, where {expected} is next")]
    InvalidNextOffset {
        /// The entry appended.
        offset: i64,
        /// The entry after the last one.
        expected: i64,
    },
    /// The entry, as encoded, is larger than [`Wal::max_entry_size`], as
    /// `ErrWALEntryTooLarge` in Go.
    ///
    /// [`Wal::max_entry_size`]: crate::Wal::max_entry_size
    #[error("wal entry of {size} bytes is larger than {max}")]
    EntryTooLarge {
        /// The size of the entry.
        size: usize,
        /// The largest entry the log takes.
        max: usize,
    },
    /// An append of an entry with no bytes, which can't be told from where the
    /// records end, as `ErrWALEmptyPayload` in Go.
    #[error("empty payload")]
    EmptyPayload,
    /// The log is closed, as `ErrResourceUnavailable` in Go.
    #[error("the wal is closed")]
    Closed,
    /// An append of an entry at a negative offset.
    #[error("invalid next offset. {offset} should be > 0")]
    InvalidOffset {
        /// The offset of the entry.
        offset: i64,
    },
    /// A read of an entry that the log no longer holds, as `ErrNotFound` in
    /// Go.
    #[error("not found: entry {offset} is before the first entry of the wal, {first}")]
    Trimmed {
        /// The entry asked for.
        offset: i64,
        /// The first entry of the log.
        first: i64,
    },
    /// A read through a closed reader, as `ErrAlreadyClosed` in Go.
    #[error("reader: already closed")]
    ReaderClosed,
    /// A namespace that can't name the directory of its logs.
    #[error("{source}")]
    InvalidNamespace {
        /// Why.
        source: oxia_key::validation::InvalidNamespace,
    },
}

#[cfg(test)]
#[path = "test/error.rs"]
mod tests;
