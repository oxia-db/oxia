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

//! The errors of the calls to the slot of a shard.

use oxia_error::ProtocolError;

use crate::controller::follow::follower_controller::FollowerError;
use crate::controller::lead::leader_controller::LeaderError;

/// Why the director fails to give a controller.
#[derive(Debug, thiserror::Error)]
pub enum DirectorError {
    /// The server shut down, as Go's `ErrResourceUnavailable`.
    #[error("{}", ProtocolError::ResourceUnavailable)]
    Closed,
    /// The shard has no controller, as Go's `ErrNodeIsNotMember`.
    #[error("{}", ProtocolError::NodeIsNotMember)]
    NotMember,
    /// The shard has no follower, as Go's `ErrShardNotMember`.
    #[error("not found: not member: shard {shard}")]
    ShardNotMember {
        /// The shard.
        shard: i64,
    },
    /// The shard leads another term than the follower's, as Go's
    /// `ErrInvalidTerm`.
    #[error("{}", ProtocolError::InvalidTerm)]
    InvalidTerm {
        /// The term of the follower.
        term: i64,
        /// The term of the leader.
        current: i64,
    },
    /// The snapshots that a previous run left of the shard couldn't be removed.
    #[error("failed to delete the database snapshots: {0}")]
    Snapshots(roble::Error),
    /// The leader failed.
    #[error("{0}")]
    Leader(#[from] LeaderError),
    /// The follower failed.
    #[error("{0}")]
    Follower(#[from] FollowerError),
}

impl From<DirectorError> for oxia_error::Status {
    fn from(error: DirectorError) -> Self {
        match error {
            DirectorError::Closed => ProtocolError::ResourceUnavailable.into(),
            DirectorError::InvalidTerm { .. } => ProtocolError::InvalidTerm.into(),
            DirectorError::NotMember => ProtocolError::NodeIsNotMember.into(),
            DirectorError::ShardNotMember { .. } | DirectorError::Snapshots(_) => {
                oxia_error::Status::new(oxia_error::Code::Unknown, error.to_string())
            }
            DirectorError::Leader(error) => error.into(),
            DirectorError::Follower(error) => error.into(),
        }
    }
}
