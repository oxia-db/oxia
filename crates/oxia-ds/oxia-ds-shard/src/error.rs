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
use oxia_ds_db::{DbError, Rejection};
use oxia_error::{Code, ProtocolError, Status};
use oxia_key::error::KeyError;
use oxia_proto::replication::Feature;
use oxia_stream::ClientGone;

use crate::Role;

#[cfg(test)]
#[path = "test/error.rs"]
mod tests;

/// Why a shard fails a call, or a task of its own.
#[derive(Debug, thiserror::Error)]
pub enum ShardError {
    // The state of the shard.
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
    /// The shard isn't in the role that the call needs, as Go's
    /// `ErrInvalidStatus`.
    #[error("{}", ProtocolError::InvalidStatus)]
    RoleInvalid {
        /// The role of the shard.
        role: Role,
    },
    /// The log, the database or a stream failed while the shard changed role, or
    /// was deleted, as Go's wrapped `ErrResourceUnavailable`.
    #[error("{context}: {}; {source}", ProtocolError::ResourceUnavailable)]
    ChangeFailed {
        /// What failed.
        context: String,
        /// Why.
        source: Box<ShardError>,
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
    /// The namespace can't name the directory of a log.
    #[error("{0}")]
    NamespaceInvalid(#[from] KeyError),

    // The term, and its features.
    /// The term is not the shard's, or before it, as Go's `ErrInvalidTerm`.
    #[error("{}", ProtocolError::InvalidTerm)]
    TermInvalid {
        /// The term of the call.
        term: i64,
        /// The term of the shard.
        current: i64,
    },
    /// A new term pins features that this binary doesn't support, as Go's
    /// wrapped `ErrUnsupportedFeatures`.
    #[error(
        "term {term} pins features {features:?} not supported by this binary: {}",
        ProtocolError::UnsupportedFeatures
    )]
    TermFeaturesUnsupported {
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
    EnsembleFeaturesMissing {
        /// The term.
        term: i64,
        /// The features.
        features: Vec<EnumValue<Feature>>,
    },
    /// The term has no notifications, as Go's `ErrNotificationsNotEnabled`.
    #[error("{}", ProtocolError::NotificationsNotEnabled)]
    NotificationsNotEnabled,

    // The followers of a leader.
    /// A follower doesn't support the features that the shard requires, as
    /// Go's wrapped `ErrUnsupportedFeatures`.
    #[error(
        "follower {follower} does not support features {features:?} required by the shard: {}",
        ProtocolError::UnsupportedFeatures
    )]
    FollowerFeaturesMissing {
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
    /// A follower keeps its last entry, which the leader doesn't have, as its server truncates by the
    /// offset alone, like Go's.
    #[error(
        "the follower keeps its last entry, which the leader doesn't have. follower-head-offset: \
         {head_offset}: {}",
        ProtocolError::ResourceConflict
    )]
    FollowerDiverged {
        /// The offset of the last entry of the follower.
        head_offset: i64,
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
    /// The snapshot that seeded a split child holds no entry of the parent: the database had
    /// not applied the committed one yet. The leader sends another.
    #[error("the snapshot sent to the split child holds no entry of the parent")]
    SnapshotWithoutEntry,
    /// A snapshot is late: while it loaded, the member applied more, or acknowledged entries of the term after
    /// it, which it must not lose. Or the member leads that term itself.
    #[error(
        "the member has gone past the snapshot, which ends at {offset}: {}",
        ProtocolError::ResourceConflict
    )]
    SnapshotOutdated {
        /// The offset of the last entry that the snapshot holds.
        offset: i64,
    },
    /// A call to a follower failed.
    #[error("{0}")]
    FollowerCallFailed(#[from] Status),

    // The log, and its entries.
    /// The log failed: [`fanwal::Error::WriteFailed`] and [`fanwal::Error::DiskFull`] fail
    /// the appends until the disk recovers, and [`fanwal::Error::Failed`] every call, until
    /// the server restarts.
    #[error("{0}")]
    LogFailed(#[from] fanwal::Error),
    /// An append before it failed, as when the disk is full, and the log dropped the
    /// entries after it: the client writes again. As Go's wrapped
    /// `ErrResourceUnavailable`.
    #[error(
        "the log dropped the entries after a failed append: {}",
        ProtocolError::ResourceUnavailable
    )]
    LogRewound,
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
    /// An entry that doesn't follow the last one appended: entries were lost
    /// on their way, as Go's wrapped `ErrInvalidArgument`.
    #[error(
        "entry {offset} can not immediately follow {last}: invalid argument: invalid next offset in wal"
    )]
    EntryOffsetInvalid {
        /// The offset of the entry.
        offset: i64,
        /// The offset of the last entry appended.
        last: i64,
    },
    /// An entry larger than a segment of the log, as Go's wrapped
    /// `ErrWALEntryTooLarge`.
    #[error("{size} bytes, larger than {max}: invalid argument: entry too large")]
    EntryTooLarge {
        /// The size of the entry, encoded.
        size: usize,
        /// The size of the largest entry.
        max: usize,
    },
    /// An entry of the log doesn't decode.
    #[error("the entry at offset {offset} of the log doesn't decode: {source}")]
    EntryInvalid {
        /// The offset of the entry.
        offset: i64,
        /// Why.
        #[source]
        source: DecodeError,
    },
    /// The entry was appended, but not applied by this term: it ended, or an
    /// entry before it failed to apply. As Go's wrapped
    /// `ErrResourceUnavailable`.
    #[error(
        "oxia: the term ended before applying the entry {offset}: {}",
        ProtocolError::ResourceUnavailable
    )]
    EntryNotApplied {
        /// The offset of the entry.
        offset: i64,
    },

    // The streams, and the calls.
    /// A replication stream is open, as Go's `ErrResourceConflict`.
    #[error("{}", ProtocolError::ResourceConflict)]
    StreamAlreadyOpen,
    /// A message of a stream doesn't decode.
    #[error("grpc: failed to unmarshal the received message: {0}")]
    MessageInvalid(#[source] DecodeError),
    /// The stream of a leader on another server ended: another leader took its
    /// place, the follower got a new term or closed, or the leader is gone, as
    /// Go's `context.Canceled`. Its status is `Unknown`, as Go's is, where that
    /// of [`Cancelled`](Self::Cancelled), of a caller that is gone, is
    /// `Cancelled`: the text is the same.
    #[error("context canceled")]
    StreamEnded,
    /// The caller is gone, or the shard gave up on the server that the call waited for, as Go's
    /// `context.Canceled`. Not the end of a leader's stream, which is
    /// [`StreamEnded`](Self::StreamEnded).
    #[error("context canceled")]
    Cancelled,

    // The sessions.
    /// No live session has the id, as Go's `ErrSessionNotFound`.
    #[error("{}", ProtocolError::SessionNotFound)]
    SessionNotFound,
    /// The timeout of a new session is out of bounds, as Go's
    /// `ErrInvalidSessionTimeout`.
    #[error("timeoutMs={timeout_ms}: {}", ProtocolError::InvalidSessionTimeout)]
    SessionTimeoutInvalid {
        /// The timeout that the client asked for, in milliseconds.
        timeout_ms: u32,
    },

    // The database.
    /// The database failed. One that is closed is [`Closed`](Self::Closed).
    #[error("{0}")]
    DatabaseFailed(#[source] DbError),
    /// The snapshots that a previous run left of the shard couldn't be removed.
    #[error("failed to delete the database snapshots: {0}")]
    SnapshotRemovalFailed(#[source] DbError),
    /// Every member rejects the write alike: its entry is applied, with no effect.
    #[error("{0}")]
    WriteRejected(Rejection),
}

impl ShardError {
    /// `self`, which failed `context`.
    pub(crate) fn change_failed(self, context: impl Into<String>) -> Self {
        ShardError::ChangeFailed {
            context: context.into(),
            source: Box::new(self),
        }
    }

    /// The status of the error, as Go's `IntoGrpcStatusError` gives it: the code
    /// and the reason of its protocol error, or `Unknown` with its text.
    pub(crate) fn status(&self) -> Status {
        let protocol = match self {
            ShardError::Closed
            | ShardError::SplitFilterPending
            | ShardError::LogRewound
            | ShardError::EntryNotApplied { .. }
            | ShardError::ChangeFailed { .. }
            | ShardError::DatabaseFailed(DbError::NotificationsTrimmed { .. }) => {
                ProtocolError::ResourceUnavailable
            }
            ShardError::NotMember => ProtocolError::NodeIsNotMember,
            ShardError::NotLeader { .. } => ProtocolError::NodeIsNotLeader,
            ShardError::TermInvalid { .. } => ProtocolError::InvalidTerm,
            ShardError::RoleInvalid { .. } => ProtocolError::InvalidStatus,
            ShardError::TermFeaturesUnsupported { .. }
            | ShardError::EnsembleFeaturesMissing { .. }
            | ShardError::FollowerFeaturesMissing { .. } => ProtocolError::UnsupportedFeatures,
            ShardError::FollowerAhead { .. }
            | ShardError::FollowerDiverged { .. }
            | ShardError::TruncateBelowCommitOffset { .. }
            | ShardError::SnapshotOutdated { .. }
            | ShardError::StreamAlreadyOpen => ProtocolError::ResourceConflict,
            ShardError::NotificationsNotEnabled => ProtocolError::NotificationsNotEnabled,
            ShardError::SessionTimeoutInvalid { .. } => ProtocolError::InvalidSessionTimeout,
            ShardError::SessionNotFound => ProtocolError::SessionNotFound,
            // Without the metadata of the follower's trailers, as grpc-go
            ShardError::FollowerCallFailed(status) => {
                let details = Bytes::copy_from_slice(status.details());
                return Status::with_details(status.code(), status.message(), details);
            }
            ShardError::Cancelled => return Status::new(Code::Cancelled, self.to_string()),
            ShardError::MessageInvalid(_) => return Status::new(Code::Internal, self.to_string()),
            ShardError::AllFollowersAttached
            | ShardError::TooManyFollowers { .. }
            | ShardError::AckOffsetPastHead { .. }
            | ShardError::SnapshotWithoutEntry
            | ShardError::EntryOffsetInvalid { .. }
            | ShardError::StreamEnded
            | ShardError::EntryTooLarge { .. }
            | ShardError::SnapshotRemovalFailed(_)
            | ShardError::LogFailed(_)
            | ShardError::NamespaceInvalid(_)
            | ShardError::EntryInvalid { .. }
            | ShardError::WriteRejected(_)
            | ShardError::DatabaseFailed(_) => return Status::new(Code::Unknown, self.to_string()),
        };
        protocol.status(self.to_string(), None)
    }
}

impl From<DbError> for ShardError {
    fn from(error: DbError) -> Self {
        match error {
            // As the shard closes it, for whichever reason: the client is to try again
            DbError::Closed => ShardError::Closed,
            error => ShardError::DatabaseFailed(error),
        }
    }
}

/// The client of the call is gone, or the leader whose stream it is.
impl From<ClientGone> for ShardError {
    fn from(ClientGone: ClientGone) -> Self {
        ShardError::Cancelled
    }
}

impl From<ShardError> for Status {
    fn from(error: ShardError) -> Self {
        error.status()
    }
}
