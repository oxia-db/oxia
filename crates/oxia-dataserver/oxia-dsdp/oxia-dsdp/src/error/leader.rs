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

//! Why the leader of a shard fails a call.

use buffa::EnumValue;
use bytes::Bytes;
use oxia_dsapi::error::Cancelled;
use oxia_error::ProtocolError;
use oxia_error::{Code, Status};
use oxia_proto::replication::Feature;

use crate::controller::term::Role;

use crate::error::WalError;
use crate::error::{QuorumAckError, SessionError, StateMachineError};
use oxia_db::DbError;

/// Why the leader of a shard fails a call.
#[derive(Debug, thiserror::Error)]
pub enum LeaderError {
    /// The term is not the shard's, or before it, as Go's `ErrInvalidTerm`.
    #[error("{}", ProtocolError::InvalidTerm)]
    InvalidTerm {
        /// The term of the call.
        term: i64,
        /// The term of the shard.
        current: i64,
    },
    /// The shard isn't in the status the call needs, as Go's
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
    /// The shard doesn't lead, as Go's `ErrNodeIsNotLeader`.
    #[error("{}", ProtocolError::NodeIsNotLeader)]
    NotLeader,
    /// An entry larger than a segment of the log, as Go's wrapped
    /// `ErrWALEntryTooLarge`.
    #[error("{size} bytes, larger than {max}: invalid argument: entry too large")]
    EntryTooLarge {
        /// The size of the entry, encoded.
        size: usize,
        /// The size of the largest entry.
        max: usize,
    },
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
    /// An append failed, as when the disk is full, and the log is dropping the
    /// entries appended after it: the client writes again. As Go's wrapped
    /// `ErrResourceUnavailable`.
    #[error(
        "the log is dropping the entries after a failed append: {}",
        ProtocolError::ResourceUnavailable
    )]
    Rewinding,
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
    /// The replication factor has no room for another follower.
    #[error("all followers are already attached")]
    AllFollowersAttached,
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
    /// A call to a follower failed.
    #[error("{0}")]
    Rpc(#[from] Status),
    /// The log failed.
    #[error("{0}")]
    Wal(#[from] WalError),
    /// The database failed.
    #[error("{0}")]
    Db(#[from] DbError),
    /// An entry of the log doesn't apply.
    #[error("{0}")]
    Apply(#[from] StateMachineError),
    /// The tracker of the offsets closed before the entries were committed.
    #[error("{0}")]
    Tracker(#[from] QuorumAckError),
    /// The shard is closed, as Go's `ErrResourceUnavailable`.
    #[error("{}", ProtocolError::ResourceUnavailable)]
    Closed,
    /// The term has no notifications, as Go's `ErrNotificationsNotEnabled`.
    #[error("{}", ProtocolError::NotificationsNotEnabled)]
    NotificationsNotEnabled,
    /// A call to the sessions failed.
    #[error("{0}")]
    Session(#[from] SessionError),
    /// The database of the shard was replaced since a checkpoint, as Go's
    /// wrapped `ErrUnavailable`.
    #[error("the database of the shard was replaced: unavailable")]
    DatabaseReplaced,
    /// The client of the call is gone, as Go's `context.Canceled`.
    #[error("context canceled")]
    Cancelled,
}

/// The status of the error, as Go's `IntoGrpcStatusError` gives it: the code
/// and the reason of its protocol error, or `Unknown` with its text.
impl From<LeaderError> for Status {
    fn from(error: LeaderError) -> Self {
        let message = error.to_string();
        let protocol = match error {
            LeaderError::InvalidTerm { .. } => ProtocolError::InvalidTerm,
            LeaderError::InvalidStatus { .. } => ProtocolError::InvalidStatus,
            LeaderError::UnsupportedFeatures { .. }
            | LeaderError::MissingFeatures { .. }
            | LeaderError::FollowerMissingFeatures { .. } => ProtocolError::UnsupportedFeatures,
            LeaderError::NotLeader => ProtocolError::NodeIsNotLeader,
            LeaderError::NotApplied { .. }
            | LeaderError::Rewinding
            | LeaderError::Closed
            | LeaderError::SplitFilterPending
            | LeaderError::Db(DbError::NotificationsTrimmed { .. }) => {
                ProtocolError::ResourceUnavailable
            }
            LeaderError::NotificationsNotEnabled => ProtocolError::NotificationsNotEnabled,
            LeaderError::Session(error) => return error.into(),
            LeaderError::FollowerAhead { .. } => ProtocolError::ResourceConflict,
            // Without the metadata of the follower's trailers, as grpc-go
            LeaderError::Rpc(status) => {
                let details = Bytes::copy_from_slice(status.details());
                return Status::with_details(status.code(), status.message(), details);
            }
            LeaderError::Cancelled => return Status::new(Code::Cancelled, message),
            LeaderError::EntryTooLarge { .. }
            | LeaderError::AllFollowersAttached
            | LeaderError::Wal(_)
            | LeaderError::Db(_)
            | LeaderError::Apply(_)
            | LeaderError::Tracker(_)
            | LeaderError::DatabaseReplaced => return Status::new(Code::Unknown, message),
        };
        protocol.status(message, None)
    }
}

impl From<Cancelled> for LeaderError {
    fn from(_: Cancelled) -> Self {
        LeaderError::Cancelled
    }
}

#[cfg(test)]
#[path = "../test/error/leader.rs"]
mod tests;
