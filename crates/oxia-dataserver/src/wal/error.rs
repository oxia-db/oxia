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

use std::fmt;
use std::path::PathBuf;

use super::codec;

/// What failed in the log.
#[derive(Debug)]
pub enum Error {
    /// An operation of the filesystem failed.
    Io {
        /// What the log was doing.
        context: &'static str,
        /// The file or the directory.
        path: PathBuf,
        /// Why.
        source: roble::Error,
    },
    /// The entry isn't in the segment, as `ErrOffsetOverflow` in Go.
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
    InvalidNextOffset {
        /// The entry appended.
        offset: i64,
        /// The entry after the last one.
        expected: i64,
    },
    /// The entry doesn't fit in what is left of the segment, as
    /// `ErrWALSegmentFull` in Go.
    SegmentFull {
        /// The size of the entry.
        size: usize,
    },
    /// An append of an entry with no bytes, which can't be told from where the
    /// records end, as `ErrWALEmptyPayload` in Go.
    EmptyPayload,
    /// The record of an entry is corrupted, cut short, or not there.
    Record {
        /// The segment's file.
        path: PathBuf,
        /// The entry.
        offset: i64,
        /// What is wrong with it.
        error: codec::Error,
    },
    /// Rebuilding the index of a segment found a corrupted record that may
    /// have been acknowledged.
    Recovery {
        /// The segment's file.
        path: PathBuf,
        /// The record.
        error: codec::RecoveryError,
    },
    /// The segment holds no entry, so it can't be read, as
    /// `ErrWALEmptySegment` in Go.
    EmptySegment {
        /// The segment's file.
        path: PathBuf,
    },
    /// No segment of the log holds the entry, as `ErrOffsetOverflow` in Go.
    SegmentNotFound {
        /// The entry asked for.
        offset: i64,
    },
    /// A file of the log's directory is named as a segment, but not after an
    /// offset.
    InvalidSegmentName {
        /// The file.
        path: PathBuf,
    },
    /// The log is closed, or a failed truncation or clear left it without a
    /// segment to append to, as `ErrResourceUnavailable` in Go.
    Closed,
    /// An append of an entry at a negative offset.
    InvalidOffset {
        /// The offset of the entry.
        offset: i64,
    },
    /// A reader asked to start at an entry that the log no longer holds, as
    /// `ErrNotFound` in Go.
    Trimmed {
        /// The first entry that the reader would read.
        offset: i64,
        /// The first entry of the log.
        first: i64,
    },
    /// A read through a closed reader, as `ErrAlreadyClosed` in Go.
    ReaderClosed,
    /// An entry that the trimming read doesn't decode.
    Decode {
        /// The offset of the entry.
        offset: i64,
        /// Why.
        source: buffa::DecodeError,
    },
    /// The flush of the database, before the trimming removes segments,
    /// failed.
    FlushDatabase {
        /// Why.
        source: Box<dyn std::error::Error>,
    },
    /// A namespace that can't name the directory of its logs.
    InvalidNamespace {
        /// Why.
        source: oxia_common::validation::InvalidNamespace,
    },
}

impl Error {
    pub(super) fn io(
        context: &'static str,
        path: impl Into<PathBuf>,
        source: roble::Error,
    ) -> Self {
        Error::Io {
            context,
            path: path.into(),
            source,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io {
                context,
                path,
                source,
            } => write!(f, "{context} {}: {source}", path.display()),
            Error::OffsetOutOfRange {
                offset,
                first,
                last,
            } => write!(
                f,
                "offset overflow: entry {offset} isn't in the segment, from {first} to {last}"
            ),
            Error::InvalidNextOffset { offset, expected } => write!(
                f,
                "invalid next offset in wal: {offset}, where {expected} is next"
            ),
            Error::SegmentFull { size } => {
                write!(f, "wal segment full: no room for an entry of {size} bytes")
            }
            Error::EmptyPayload => f.write_str("empty payload"),
            Error::Record {
                path,
                offset,
                error,
            } => write!(
                f,
                "read record failed in {}. entryOffset: {offset}: {error}",
                path.display()
            ),
            Error::Recovery { path, error } => write!(
                f,
                "failed to rebuild the index of segment file {}: {error}",
                path.display()
            ),
            Error::EmptySegment { path } => {
                write!(f, "wal segment {} holds no entry", path.display())
            }
            Error::SegmentNotFound { offset } => {
                write!(f, "offset overflow: no wal segment holds entry {offset}")
            }
            Error::InvalidSegmentName { path } => {
                write!(f, "invalid wal segment file name {}", path.display())
            }
            Error::Closed => f.write_str("the wal is closed"),
            Error::InvalidOffset { offset } => {
                write!(f, "invalid next offset. {offset} should be > 0")
            }
            Error::Trimmed { offset, first } => write!(
                f,
                "not found: entry {offset} is before the first entry of the wal, {first}"
            ),
            Error::ReaderClosed => f.write_str("reader: already closed"),
            Error::Decode { offset, source } => {
                write!(f, "failed to decode the wal entry {offset}: {source}")
            }
            Error::FlushDatabase { source } => {
                write!(f, "failed to flush the database: {source}")
            }
            Error::InvalidNamespace { source } => write!(f, "{source}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io { source, .. } => Some(source),
            Error::Record { error, .. } => Some(error),
            Error::Recovery { error, .. } => Some(error),
            Error::Decode { source, .. } => Some(source),
            Error::FlushDatabase { source } => Some(source.as_ref()),
            Error::InvalidNamespace { source } => Some(source),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests;
