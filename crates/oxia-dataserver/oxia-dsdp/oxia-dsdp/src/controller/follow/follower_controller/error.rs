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

use buffa::{DecodeError, EnumValue};
use oxia_error::ProtocolError;
use oxia_error::{Code, Status};
use oxia_proto::replication::Feature;

use crate::controller::term::Role;

use crate::controller::statemachine::StateMachineError;
use oxia_db::DbError;
use oxia_wal::WalError;

pub(super) fn unavailable(
    context: impl Into<String>,
    source: impl Into<FollowerError>,
) -> FollowerError {
    FollowerError::Unavailable {
        context: context.into(),
        source: Box::new(source.into()),
    }
}

/// Why the follower of a shard fails a call.
#[derive(Debug, thiserror::Error)]
pub enum FollowerError {
    /// The follower is closed, as Go's `ErrResourceConflict`.
    #[error("{}", ProtocolError::ResourceConflict)]
    Closed,
    /// The follower is closed, or installs a snapshot, as Go's
    /// `ErrResourceUnavailable`.
    #[error("{}", ProtocolError::ResourceUnavailable)]
    ResourceUnavailable,
    /// The database of the shard was replaced since a checkpoint, as Go's
    /// wrapped `ErrUnavailable`.
    #[error("the database of the shard was replaced: unavailable")]
    DatabaseReplaced,
    /// A replication stream is open, as Go's `ErrResourceConflict`.
    #[error("{}", ProtocolError::ResourceConflict)]
    Replicating,
    /// The follower changes its log or its database, and the trimming of the
    /// log doesn't wait for it, as Go's wrapped `ErrResourceConflict`.
    #[error("the follower is busy: {}", ProtocolError::ResourceConflict)]
    Busy,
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
    /// The follower has no term yet, as Go's `ErrNodeIsNotMember`.
    #[error("{}", ProtocolError::NodeIsNotMember)]
    NotMember,
    /// The term is not the follower's, or before it, as Go's
    /// `ErrInvalidTerm`.
    #[error("{}", ProtocolError::InvalidTerm)]
    InvalidTerm {
        /// The term of the call.
        term: i64,
        /// The term of the follower.
        current: i64,
    },
    /// The follower isn't in the status the call needs, as Go's
    /// `ErrInvalidStatus`.
    #[error("{}", ProtocolError::InvalidStatus)]
    InvalidStatus {
        /// The role of the follower.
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
    /// The log, the database or a stream failed, as Go's wrapped
    /// `ErrResourceUnavailable`.
    #[error("{context}: {}; {source}", ProtocolError::ResourceUnavailable)]
    Unavailable {
        /// What failed.
        context: String,
        /// Why.
        source: Box<FollowerError>,
    },
    /// The stream ended: the follower replaced it, fenced or closed, or the
    /// leader is gone, as Go's `context.Canceled`.
    #[error("context canceled")]
    Canceled,
    /// A message of a stream doesn't decode.
    #[error("grpc: failed to unmarshal the received message: {0}")]
    InvalidMessage(#[source] DecodeError),
    /// The log failed.
    #[error("{0}")]
    Wal(#[from] WalError),
    /// The database failed.
    #[error("{0}")]
    Db(#[from] DbError),
    /// An entry of the log doesn't apply.
    #[error("{0}")]
    Apply(#[from] StateMachineError),
    /// The database failed, and so did opening it again as it was, as Go's
    /// combined errors: the follower is left without a database.
    #[error("{error}; {recovery}")]
    FailedRecovery {
        /// Why the database failed.
        error: Box<FollowerError>,
        /// Why it couldn't be opened again.
        recovery: Box<FollowerError>,
    },
}

impl FollowerError {
    pub(super) fn status(&self) -> Status {
        let protocol = match self {
            FollowerError::Closed
            | FollowerError::Replicating
            | FollowerError::Busy
            | FollowerError::TruncateBelowCommitOffset { .. } => ProtocolError::ResourceConflict,
            FollowerError::NotMember => ProtocolError::NodeIsNotMember,
            FollowerError::InvalidTerm { .. } => ProtocolError::InvalidTerm,
            FollowerError::InvalidStatus { .. } => ProtocolError::InvalidStatus,
            FollowerError::UnsupportedFeatures { .. } => ProtocolError::UnsupportedFeatures,
            FollowerError::Unavailable { .. } | FollowerError::ResourceUnavailable => {
                ProtocolError::ResourceUnavailable
            }
            FollowerError::InvalidMessage(_) => {
                return Status::new(Code::Internal, self.to_string());
            }
            FollowerError::InvalidNextOffset { .. }
            | FollowerError::Canceled
            | FollowerError::Wal(_)
            | FollowerError::Db(_)
            | FollowerError::Apply(_)
            | FollowerError::FailedRecovery { .. }
            | FollowerError::DatabaseReplaced => {
                return Status::new(Code::Unknown, self.to_string());
            }
        };
        protocol.status(self.to_string(), None)
    }
}

impl From<FollowerError> for Status {
    /// The status that Go's `IntoGrpcStatusError` gives the error.
    fn from(error: FollowerError) -> Self {
        error.status()
    }
}

#[cfg(test)]
#[path = "../../../test/controller/follow/follower_controller/error.rs"]
mod tests;
