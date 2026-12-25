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

//! Why sending the entries to a member fails.

use oxia_db::DbError;
use oxia_error::{ProtocolError, Status};

use crate::error::WalError;

/// Why sending the entries to a member fails: the leader tries again.
#[derive(Debug, thiserror::Error)]
pub enum DownstreamError {
    /// A call to the member failed.
    #[error("{0}")]
    Rpc(#[from] Status),
    /// The log failed.
    #[error("{0}")]
    Wal(#[from] WalError),
    /// An entry of the log doesn't decode.
    #[error("invalid log entry: {0}")]
    InvalidEntry(#[from] buffa::DecodeError),
    /// The database failed to take or read the snapshot.
    #[error("{0}")]
    Db(#[from] DbError),
    /// The leader stopped sending: its term ended.
    #[error("the term of the leader ended")]
    Closed,
    /// The snapshot that seeded a split child holds no entry of the parent:
    /// the database had not applied the committed one yet.
    #[error("the snapshot sent to the split child holds no entry of the parent")]
    SnapshotWithoutEntry,
}

impl DownstreamError {
    /// Whether the member said that it isn't one: it lost its files, or never had
    /// any.
    pub(crate) fn is_not_member(&self) -> bool {
        matches!(self, DownstreamError::Rpc(status)
            if ProtocolError::from_status(status) == Some(ProtocolError::NodeIsNotMember))
    }
}
