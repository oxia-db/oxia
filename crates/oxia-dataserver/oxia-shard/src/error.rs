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

//! The error of the shards.

use buffa::{DecodeError, EnumValue};
use bytes::Bytes;
use oxia_db::DbError;
use oxia_error::{Code, ProtocolError, Status};
use oxia_key::error::InvalidNamespace;
use oxia_proto::replication::Feature;

use crate::term::Role;

#[cfg(test)]
#[path = "test/error.rs"]
mod tests;

/// Why a shard fails a call, or a task of its own.
#[derive(Debug, thiserror::Error)]
pub enum ShardError {
    /// The shard is closed, or its server shuts down, as Go's
    /// `ErrResourceUnavailable`.
    #[error("{}", ProtocolError::ResourceUnavailable)]
    Closed,
    /// The shard isn't open here, or has no term yet, as Go's
    /// `ErrNodeIsNotMember`.
    #[error("{}", ProtocolError::NodeIsNotMember)]
    NotMember,
    /// The shard doesn't lead, as Go's `ErrNodeIsNotLeader`.
    #[error("{}", ProtocolError::NodeIsNotLeader)]
    NotLeader {
        /// Its role: a leader refuses the writes while it is frozen, for a split, and once
        /// its term ends.
        role: Role,
    },
    /// The term is not the shard's, or before it, as Go's `ErrInvalidTerm`.
    #[error("{}", ProtocolError::InvalidTerm)]
    InvalidTerm {
        /// The term of the call.
        term: i64,
        /// The term of the shard.
        current: i64,
    },
    /// The shard isn't in the role that the call needs, as Go's
    /// `ErrInvalidStatus`.
    #[error("{}", ProtocolError::InvalidStatus)]
    InvalidStatus {
        /// The role of the shard.
        role: Role,
    },
    /// A new term pins features that this binary doesn't support, as Go's
    /// wrapped `ErrUnsupportedFeatures`.
    #[error(
        "term {term} pins features {features:?} not supported by this binary: {}",
        ProtocolError::UnsupportedFeatures
    )]
    UnsupportedFeatures {
        /// The term.
        term: i64,
        /// The features.
        features: Vec<EnumValue<Feature>>,
    },
    /// The database enabled features that the ensemble of the term doesn't
    /// all support, as Go's wrapped `ErrUnsupportedFeatures`: a member without
    /// them would apply the entries differently.
    #[error(
        "cannot lead term {term}: features {features:?} are enabled in the database but not \
         supported by the whole ensemble: {}",
        ProtocolError::UnsupportedFeatures
    )]
    MissingFeatures {
        /// The term.
        term: i64,
        /// The features.
        features: Vec<EnumValue<Feature>>,
    },
    /// A follower doesn't support the features that the shard requires, as
    /// Go's wrapped `ErrUnsupportedFeatures`.
    #[error(
        "follower {follower} does not support features {features:?} required by the shard: {}",
        ProtocolError::UnsupportedFeatures
    )]
    FollowerMissingFeatures {
        /// The follower.
        follower: String,
        /// The features.
        features: Vec<EnumValue<Feature>>,
    },
    /// A follower committed entries that the leader doesn't have, as Go's
    /// wrapped `ErrResourceConflict`: it must not lead, or they'd get lost.
    #[error(
        "the follower has committed entries the leader doesn't have. follower-commit-offset: \
         {follower_commit_offset} - leader-head-offset: {leader_head_offset}: {}",
        ProtocolError::ResourceConflict
    )]
    FollowerAhead {
        /// The commit offset of the follower.
        follower_commit_offset: i64,
        /// The head offset of the leader.
        leader_head_offset: i64,
    },
    /// The replication factor has no room for another follower.
    #[error("all followers are already attached")]
    AllFollowersAttached,
    /// A new leader has more followers than its replication factor has room
    /// for, as Go's `ErrInvalidArgument`.
    #[error("too many cursors for a replication factor of {replication_factor}")]
    TooManyFollowers {
        /// The number of the members, the leader's included.
        replication_factor: u32,
    },
    /// A follower holds entries past the leader's, once truncated, as Go's
    /// `ErrInvalidArgument`.
    #[error("the ack offset {ack_offset} is past the head offset {head_offset}")]
    AckOffsetPastHead {
        /// The offset of the last entry that the follower holds.
        ack_offset: i64,
        /// The offset of the last entry that the leader made durable.
        head_offset: i64,
    },
    /// A split of a shard that still holds records of its own split outside
    /// its hash range, as Go's `errSplitFilterPending`: the children would
    /// apply the steps of its deferred filter with their own filter, and keep
    /// other records than the shard. The split can start once the filter
    /// completed.
    #[error(
        "the shard still holds records outside its hash range since its split: {}",
        ProtocolError::ResourceUnavailable
    )]
    SplitFilterPending,
    /// The snapshot that seeded a split child holds no entry of the parent: the database had
    /// not applied the committed one yet. The leader sends another.
    #[error("the snapshot sent to the split child holds no entry of the parent")]
    SnapshotWithoutEntry,
    /// A call to a follower failed.
    #[error("{0}")]
    Rpc(#[from] Status),
    /// A truncation below the entries applied, as Go's wrapped
    /// `ErrResourceConflict`.
    #[error(
        "truncating below the commit offset. truncate-offset: {offset} - commit-offset: \
         {commit_offset}: {}",
        ProtocolError::ResourceConflict
    )]
    TruncateBelowCommitOffset {
        /// The head that the truncation asks for.
        offset: i64,
        /// The offset of the last entry applied.
        commit_offset: i64,
    },
    /// A replication stream is open, as Go's `ErrResourceConflict`.
    #[error("{}", ProtocolError::ResourceConflict)]
    Replicating,
    /// An entry that doesn't follow the last one appended: entries were lost
    /// on their way, as Go's wrapped `ErrInvalidArgument`.
    #[error(
        "entry {offset} can not immediately follow {last}: invalid argument: invalid next offset in wal"
    )]
    InvalidNextOffset {
        /// The offset of the entry.
        offset: i64,
        /// The offset of the last entry appended.
        last: i64,
    },
    /// The stream of a leader ended: another took its place, the follower got a
    /// new term or closed, or the leader is gone, as Go's `context.Canceled`.
    #[error("context canceled")]
    StreamEnded,
    /// A message of a stream doesn't decode.
    #[error("grpc: failed to unmarshal the received message: {0}")]
    InvalidMessage(#[source] DecodeError),
    /// An entry larger than a segment of the log, as Go's wrapped
    /// `ErrWALEntryTooLarge`.
    #[error("{size} bytes, larger than {max}: invalid argument: entry too large")]
    EntryTooLarge {
        /// The size of the entry, encoded.
        size: usize,
        /// The size of the largest entry.
        max: usize,
    },
    /// An append before it failed, as when the disk is full, and the log dropped the
    /// entries after it: the client writes again. As Go's wrapped
    /// `ErrResourceUnavailable`.
    #[error(
        "the log dropped the entries after a failed append: {}",
        ProtocolError::ResourceUnavailable
    )]
    Rewound,
    /// The entry was appended, but not applied by this term: it ended, or an
    /// entry before it failed to apply. As Go's wrapped
    /// `ErrResourceUnavailable`.
    #[error(
        "oxia: the term ended before applying the entry {offset}: {}",
        ProtocolError::ResourceUnavailable
    )]
    NotApplied {
        /// The offset of the entry.
        offset: i64,
    },
    /// The term has no notifications, as Go's `ErrNotificationsNotEnabled`.
    #[error("{}", ProtocolError::NotificationsNotEnabled)]
    NotificationsNotEnabled,
    /// The timeout of a new session is out of bounds, as Go's
    /// `ErrInvalidSessionTimeout`.
    #[error("timeoutMs={timeout_ms}: {}", ProtocolError::InvalidSessionTimeout)]
    InvalidSessionTimeout {
        /// The timeout that the client asked for, in milliseconds.
        timeout_ms: u32,
    },
    /// No live session has the id, as Go's `ErrSessionNotFound`.
    #[error("{}", ProtocolError::SessionNotFound)]
    SessionNotFound,
    /// The client of the call is gone, as Go's `context.Canceled`.
    #[error("context canceled")]
    Cancelled,
    /// The database of the shard was replaced since a checkpoint, as Go's
    /// wrapped `ErrUnavailable`.
    #[error("the database of the shard was replaced: unavailable")]
    DatabaseReplaced,
    /// The log, the database or a stream failed while the shard changed role, as
    /// Go's wrapped `ErrResourceUnavailable`.
    #[error("{context}: {}; {source}", ProtocolError::ResourceUnavailable)]
    Unavailable {
        /// What failed.
        context: String,
        /// Why.
        source: Box<ShardError>,
    },
    /// The snapshots that a previous run left of the shard couldn't be removed.
    #[error("failed to delete the database snapshots: {0}")]
    Snapshots(roble::Error),
    /// The log failed: [`fanwal::Error::WriteFailed`] and [`fanwal::Error::DiskFull`] fail
    /// the appends until the disk recovers, and [`fanwal::Error::Failed`] every call, until
    /// the server restarts.
    #[error("{0}")]
    Log(#[from] fanwal::Error),
    /// The namespace can't name the directory of a log.
    #[error("{0}")]
    InvalidNamespace(#[from] InvalidNamespace),
    /// An entry of the log, or its value, doesn't decode.
    #[error("the entry at offset {offset} of the log doesn't decode: {source}")]
    InvalidEntry {
        /// The offset of the entry.
        offset: i64,
        /// Why.
        #[source]
        source: DecodeError,
    },
    /// The log holds an entry at another offset than the entry's own. An append checks it,
    /// so only a version of the server that didn't can have written it.
    #[error("the entry of offset {expected} was appended at offset {actual}")]
    MisplacedEntry {
        /// The offset that the entry holds.
        expected: i64,
        /// The offset that the log has it at.
        actual: i64,
    },
    /// The value of an entry holds no request that this version knows.
    // Go's message
    #[error("unknown proposal type")]
    UnknownEntryType,
    /// The entry of a leader holds other than one write request, as a leader appends one
    /// per entry.
    // Go's message
    #[error("expected a single write request in the log entry, found {0}")]
    WriteRequestCount(usize),
    /// The database failed.
    #[error("{0}")]
    Db(#[from] DbError),
}

impl ShardError {
    /// `self`, which failed `context`.
    pub(crate) fn unavailable(self, context: impl Into<String>) -> Self {
        ShardError::Unavailable {
            context: context.into(),
            source: Box::new(self),
        }
    }

    /// Whether a member said, to a call of its leader, that it isn't one: it lost its files,
    /// or never had any.
    pub(crate) fn is_not_member(&self) -> bool {
        matches!(self, ShardError::Rpc(status)
            if ProtocolError::from_status(status) == Some(ProtocolError::NodeIsNotMember))
    }

    /// The status of the error, as Go's `IntoGrpcStatusError` gives it: the code
    /// and the reason of its protocol error, or `Unknown` with its text.
    pub(crate) fn status(&self) -> Status {
        let protocol = match self {
            ShardError::Closed
            | ShardError::SplitFilterPending
            | ShardError::Rewound
            | ShardError::NotApplied { .. }
            | ShardError::Unavailable { .. }
            | ShardError::Db(DbError::NotificationsTrimmed { .. }) => {
                ProtocolError::ResourceUnavailable
            }
            ShardError::NotMember => ProtocolError::NodeIsNotMember,
            ShardError::NotLeader { .. } => ProtocolError::NodeIsNotLeader,
            ShardError::InvalidTerm { .. } => ProtocolError::InvalidTerm,
            ShardError::InvalidStatus { .. } => ProtocolError::InvalidStatus,
            ShardError::UnsupportedFeatures { .. }
            | ShardError::MissingFeatures { .. }
            | ShardError::FollowerMissingFeatures { .. } => ProtocolError::UnsupportedFeatures,
            ShardError::FollowerAhead { .. }
            | ShardError::TruncateBelowCommitOffset { .. }
            | ShardError::Replicating => ProtocolError::ResourceConflict,
            ShardError::NotificationsNotEnabled => ProtocolError::NotificationsNotEnabled,
            ShardError::InvalidSessionTimeout { .. } => ProtocolError::InvalidSessionTimeout,
            ShardError::SessionNotFound => ProtocolError::SessionNotFound,
            // Without the metadata of the follower's trailers, as grpc-go
            ShardError::Rpc(status) => {
                let details = Bytes::copy_from_slice(status.details());
                return Status::with_details(status.code(), status.message(), details);
            }
            ShardError::Cancelled => return Status::new(Code::Cancelled, self.to_string()),
            ShardError::InvalidMessage(_) => return Status::new(Code::Internal, self.to_string()),
            ShardError::AllFollowersAttached
            | ShardError::TooManyFollowers { .. }
            | ShardError::AckOffsetPastHead { .. }
            | ShardError::SnapshotWithoutEntry
            | ShardError::InvalidNextOffset { .. }
            | ShardError::StreamEnded
            | ShardError::EntryTooLarge { .. }
            | ShardError::DatabaseReplaced
            | ShardError::Snapshots(_)
            | ShardError::Log(_)
            | ShardError::InvalidNamespace(_)
            | ShardError::InvalidEntry { .. }
            | ShardError::MisplacedEntry { .. }
            | ShardError::UnknownEntryType
            | ShardError::WriteRequestCount(_)
            | ShardError::Db(_) => return Status::new(Code::Unknown, self.to_string()),
        };
        protocol.status(self.to_string(), None)
    }
}

impl From<ShardError> for Status {
    fn from(error: ShardError) -> Self {
        error.status()
    }
}
