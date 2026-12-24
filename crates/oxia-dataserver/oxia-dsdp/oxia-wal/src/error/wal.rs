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

use std::path::PathBuf;

use crate::error::{CodecError, RecoveryError};

/// What failed in the log.
#[derive(Debug, thiserror::Error)]
pub enum WalError {
    /// An operation of the filesystem failed.
    #[error("{context} {}: {source}", path.display())]
    Io {
        /// What the log was doing.
        context: &'static str,
        /// The file or the directory.
        path: PathBuf,
        /// Why.
        source: roble::Error,
    },
    /// The entry isn't in the segment, as `ErrOffsetOverflow` in Go.
    #[error("offset overflow: entry {offset} isn't in the segment, from {first} to {last}")]
    OffsetOutOfRange {
        /// The entry asked for.
        offset: i64,
        /// The first entry of the segment.
        first: i64,
        /// The last entry of the segment.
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
    /// The entry doesn't fit in what is left of the segment, as
    /// `ErrWALSegmentFull` in Go.
    #[error("wal segment full: no room for an entry of {size} bytes")]
    SegmentFull {
        /// The size of the entry.
        size: usize,
    },
    /// An append of an entry with no bytes, which can't be told from where the
    /// records end, as `ErrWALEmptyPayload` in Go.
    #[error("empty payload")]
    EmptyPayload,
    /// The record of an entry is corrupted, cut short, or not there.
    #[error("read record failed in {}. entryOffset: {offset}: {error}", path.display())]
    Record {
        /// The segment's file.
        path: PathBuf,
        /// The entry.
        offset: i64,
        /// What is wrong with it.
        #[source]
        error: CodecError,
    },
    /// Rebuilding the index of a segment found a corrupted record that may
    /// have been acknowledged.
    #[error("failed to rebuild the index of segment file {}: {error}", path.display())]
    Recovery {
        /// The segment's file.
        path: PathBuf,
        /// The record.
        #[source]
        error: RecoveryError,
    },
    /// The segment holds no entry, so it can't be read, as
    /// `ErrWALEmptySegment` in Go.
    #[error("wal segment {} holds no entry", path.display())]
    EmptySegment {
        /// The segment's file.
        path: PathBuf,
    },
    /// No segment of the log holds the entry, as `ErrOffsetOverflow` in Go.
    #[error("offset overflow: no wal segment holds entry {offset}")]
    SegmentNotFound {
        /// The entry asked for.
        offset: i64,
    },
    /// A file of the log's directory is named as a segment, but not after an
    /// offset.
    #[error("invalid wal segment file name {}", path.display())]
    InvalidSegmentName {
        /// The file.
        path: PathBuf,
    },
    /// The log is closed, or a failed truncation or clear left it without a
    /// segment to append to, as `ErrResourceUnavailable` in Go.
    #[error("the wal is closed")]
    Closed,
    /// An append of an entry at a negative offset.
    #[error("invalid next offset. {offset} should be > 0")]
    InvalidOffset {
        /// The offset of the entry.
        offset: i64,
    },
    /// A reader asked to start at an entry that the log no longer holds, as
    /// `ErrNotFound` in Go.
    #[error("not found: entry {offset} is before the first entry of the wal, {first}")]
    Trimmed {
        /// The first entry that the reader would read.
        offset: i64,
        /// The first entry of the log.
        first: i64,
    },
    /// A read through a closed reader, as `ErrAlreadyClosed` in Go.
    #[error("reader: already closed")]
    ReaderClosed,
    /// An entry that the trimming read doesn't decode.
    #[error("failed to decode the wal entry {offset}: {source}")]
    Decode {
        /// The offset of the entry.
        offset: i64,
        /// Why.
        source: buffa::DecodeError,
    },
    /// The flush of the database, before the trimming removes segments,
    /// failed.
    #[error("failed to flush the database: {source}")]
    FlushDatabase {
        /// Why.
        source: Box<dyn std::error::Error>,
    },
    /// A namespace that can't name the directory of its logs.
    #[error("{source}")]
    InvalidNamespace {
        /// Why.
        source: oxia_key::error::InvalidNamespace,
    },
}

impl WalError {
    pub(crate) fn io(
        context: &'static str,
        path: impl Into<PathBuf>,
        source: roble::Error,
    ) -> Self {
        WalError::Io {
            context,
            path: path.into(),
            source,
        }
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
#[path = "../test/error/wal.rs"]
pub mod tests;
