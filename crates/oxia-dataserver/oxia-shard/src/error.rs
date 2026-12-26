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

use buffa::DecodeError;
use oxia_db::DbError;
use oxia_error::{Code, ProtocolError, Status};
use oxia_key::error::KeyError;

use crate::Role;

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
    /// The term is not the shard's, as Go's `ErrInvalidTerm`.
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
    /// The client of the call is gone, as Go's `context.Canceled`.
    #[error("context canceled")]
    Cancelled,
    /// The snapshots that a previous run left of the shard couldn't be removed.
    #[error("failed to delete the database snapshots: {0}")]
    Snapshots(#[source] DbError),
    /// The log failed: [`fanwal::Error::WriteFailed`] and [`fanwal::Error::DiskFull`] fail
    /// the appends until the disk recovers, and [`fanwal::Error::Failed`] every call, until
    /// the server restarts.
    #[error("{0}")]
    Log(#[from] fanwal::Error),
    /// The namespace can't name the directory of a log.
    #[error("{0}")]
    InvalidNamespace(#[from] KeyError),
    /// An entry of the log doesn't decode.
    #[error("the entry at offset {offset} of the log doesn't decode: {source}")]
    InvalidEntry {
        /// The offset of the entry.
        offset: i64,
        /// Why.
        #[source]
        source: DecodeError,
    },
    /// The database failed.
    #[error("{0}")]
    Db(#[from] DbError),
}

impl ShardError {
    /// The status of the error, as Go's `IntoGrpcStatusError` gives it: the code
    /// and the reason of its protocol error, or `Unknown` with its text.
    pub(crate) fn status(&self) -> Status {
        let protocol = match self {
            ShardError::Closed => ProtocolError::ResourceUnavailable,
            ShardError::NotMember => ProtocolError::NodeIsNotMember,
            ShardError::InvalidTerm { .. } => ProtocolError::InvalidTerm,
            ShardError::InvalidStatus { .. } => ProtocolError::InvalidStatus,
            ShardError::Cancelled => return Status::new(Code::Cancelled, self.to_string()),
            ShardError::InvalidMessage(_) => return Status::new(Code::Internal, self.to_string()),
            ShardError::InvalidNextOffset { .. }
            | ShardError::StreamEnded
            | ShardError::Snapshots(_)
            | ShardError::Log(_)
            | ShardError::InvalidNamespace(_)
            | ShardError::InvalidEntry { .. }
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
