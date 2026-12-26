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

//! The errors of the database.

use std::fmt;
use std::path::PathBuf;

use buffa::{DecodeError, EnumValue};
use oxia_key::error::KeyError;
use oxia_proto::replication::Feature;

use crate::kvstore::Comparison;

/// Why a write request was rejected: for its content, or for the records it
/// applies to, rather than for a failure. Every replica that applies it to
/// the same records rejects it the same way, and retrying it can't succeed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Rejection {
    /// A sequential put can't generate its key, for the reason given. With
    /// `FEATURE_SEQUENCE_KEY_VALIDATION`, it fails the put alone instead.
    InvalidSequentialKey(&'static str),
    /// The write reads the notification batch at `key` as a record, e.g. a
    /// range deletion without an end, with the natural key encoding. Each
    /// replica trims the batches when it wants: the request is only rejected
    /// where some are left.
    InvalidSystemRecord {
        /// The key of the batch.
        key: Vec<u8>,
    },
}

impl fmt::Display for Rejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Rejection::InvalidSequentialKey(reason) => {
                write!(f, "invalid sequential key: {reason}")
            }
            Rejection::InvalidSystemRecord { key } => {
                write!(
                    f,
                    "a write reads the notification record {} as a record",
                    key.escape_ascii()
                )
            }
        }
    }
}

/// An error of the database.
#[derive(Debug, thiserror::Error)]
pub enum DbError {
    /// The namespace can't name a directory of the data directory.
    #[error("{0}")]
    InvalidNamespace(#[from] KeyError),
    /// The marker of the store names no key encoding.
    #[error("unknown key encoding {name:?} in the marker of the store in {}", dir.display())]
    UnknownKeyEncoding {
        /// The directory of the store.
        dir: PathBuf,
        /// The name in the marker.
        name: String,
    },
    /// The store has no marker of its key encoding: it is in the encoding
    /// before them, which roble can't read. A Go server of 0.15 or later
    /// converts it when it opens it (D20).
    #[error(
        "the store in {} has no key encoding marker: it is in the encoding before 0.15, which a \
         Go server of 0.15 or later converts when it opens it",
        dir.display()
    )]
    LegacyEncoding {
        /// The directory of the store.
        dir: PathBuf,
    },
    /// The conversion of the store to another key encoding failed at `step`.
    #[error("failed to convert the store in {}: {step}: {source}", dir.display())]
    Conversion {
        /// The directory of the store.
        dir: PathBuf,
        /// The step of the conversion that failed, as Go names it.
        step: &'static str,
        /// Why.
        source: roble::Error,
    },
    /// The store couldn't be opened.
    #[error("failed to open the store in {}: {source}", dir.display())]
    Open {
        /// The directory of the store.
        dir: PathBuf,
        /// Why.
        source: roble::Error,
    },
    /// The store failed.
    #[error("{0}")]
    Store(#[from] roble::Error),
    /// [`Kv::seek`] with a comparison it doesn't take.
    ///
    /// [`Kv::seek`]: crate::kvstore::Kv::seek
    #[error("unsupported comparison type: {0:?}")]
    UnsupportedSeek(Comparison),
    /// The record at `key` doesn't decode: it is damaged.
    #[error("the record {} doesn't decode: {source}", key.escape_ascii())]
    CorruptedRecord {
        /// The key of the record.
        key: Vec<u8>,
        /// Why it doesn't decode.
        source: DecodeError,
    },
    /// A record in which the database keeps a number, such as the commit
    /// offset, holds something else.
    #[error("the record {} holds no number", key.escape_ascii())]
    InvalidNumber {
        /// The key of the record.
        key: &'static [u8],
    },
    /// The record of the options of the term holds no options in JSON.
    #[error("the options of the term don't parse: {0}")]
    InvalidTermOptions(#[source] serde_json::Error),
    /// The record of the filter of a split child holds no filter in JSON.
    #[error("invalid split filter: {0}")]
    InvalidSplitFilter(#[source] serde_json::Error),
    /// A key of the flags of the features names no feature.
    #[error("invalid feature flag key {}", key.escape_ascii())]
    InvalidFeatureFlagKey {
        /// The key.
        key: Vec<u8>,
    },
    /// A key of the notification batches holds no offset.
    #[error("invalid notification batch key {}", key.escape_ascii())]
    InvalidNotificationKey {
        /// The key.
        key: Vec<u8>,
    },
    /// Features that this binary doesn't support, which the database enabled,
    /// or which a control request enables.
    #[error("features not supported by this binary: {0:?}")]
    UnsupportedFeatures(Vec<EnumValue<Feature>>),
    /// The record of the deferred filter of a split child holds no filter in
    /// JSON.
    #[error("invalid deferred split filter: {0}")]
    InvalidDeferredSplitFilter(#[source] serde_json::Error),
    /// The record of the notifications that a split child inherited holds
    /// none in JSON.
    #[error("invalid inherited notifications: {0}")]
    InvalidInheritedNotifications(#[source] serde_json::Error),
    /// A notification batch that a split filters doesn't decode.
    #[error("failed to deserialize notification batch: {0}")]
    CorruptedNotificationBatch(#[source] DecodeError),
    /// A control request that the database doesn't apply: an unknown one.
    #[error("unsupported control request")]
    UnsupportedControlRequest,
    /// A get with a comparison type that doesn't exist.
    #[error("unsupported comparison type: {0}")]
    UnsupportedComparison(i32),
    /// The shadow key `key`, of an ephemeral record of a session that ends,
    /// doesn't unescape to the key of the record: the record can't be
    /// deleted with its session.
    #[error("invalid shadow key {}", key.escape_ascii())]
    InvalidShadowKey {
        /// The shadow key.
        key: Vec<u8>,
    },
    /// The key `key` of an entry of a secondary index doesn't hold a
    /// secondary key and the key of a record, escaped: a read of the index
    /// can't return the record of the entry.
    #[error("invalid secondary index key {}", key.escape_ascii())]
    InvalidIndexEntryKey {
        /// The key of the entry.
        key: Vec<u8>,
    },
    /// The write request was rejected, and recorded as applied, with no
    /// effect.
    #[error("write rejected: {0}")]
    WriteRejected(Rejection),
    /// A reader of the notifications waits while they are disabled.
    #[error("notifications disabled")]
    NotificationsDisabled,
    /// The retention deleted the notification batches up to offset
    /// `trimmed`, some of which a read from offset `start` would skip.
    #[error(
        "the retention deleted the notifications up to offset {trimmed}, reading from \
         offset {start}"
    )]
    NotificationsTrimmed {
        /// The offset of the last batch that the retention deleted.
        trimmed: i64,
        /// The offset that the read starts from.
        start: i64,
    },
    /// The database is closed: its readers of the notifications end.
    #[error("the database is closed")]
    Closed,
    /// A file of a snapshot isn't named as a file in the directory of the
    /// store.
    #[error("invalid snapshot chunk file name: {name:?}")]
    InvalidSnapshotFile {
        /// The name.
        name: String,
    },
    /// The chunks of a snapshot don't follow each other.
    #[error("Inconsistent snapshot: {reason}")]
    InconsistentSnapshot {
        /// What doesn't follow.
        reason: &'static str,
    },
    /// The key encoding of a snapshot that a reader opens can't be read.
    #[error("failed to read the key encoding of the snapshot at {}: {source}", path.display())]
    SnapshotKeyEncoding {
        /// The directory of the snapshot.
        path: PathBuf,
        /// Why.
        source: Box<DbError>,
    },
    /// The files of a snapshot that a reader opens hold no store.
    #[error("failed to open the snapshot at {}: {source}", path.display())]
    OpenSnapshot {
        /// The directory of the snapshot.
        path: PathBuf,
        /// Why.
        source: roble::Error,
    },
    /// A read of a snapshot reader with another comparison than `Equal`.
    #[error("a snapshot reader only supports point reads, got comparison {0:?}")]
    PointReadsOnly(Comparison),
    /// A checkpoint couldn't be read: `step` names what failed.
    #[error("failed to {step}: {source}")]
    ReadCheckpoint {
        /// What failed, such as "open the checkpoint".
        step: &'static str,
        /// Why.
        source: Box<DbError>,
    },
    /// The directory of a new snapshot holds files already, as Pebble refuses
    /// a checkpoint into a directory that exists.
    #[error("checkpoint dir {} already exists", dir.display())]
    SnapshotExists {
        /// The directory of the snapshot.
        dir: PathBuf,
    },
}

/// Why a sequential put has no key.
#[derive(Debug)]
pub(crate) enum SequenceError {
    /// The put expects a version of its key, which a sequential put can't.
    BadVersion,
    /// The put, or the last key of its sequence, gives no key: why.
    InvalidSequentialKey(&'static str),
    /// The store failed.
    Store(DbError),
}
