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

//! Why an attempt of the cursor of a follower fails.

use crate::error::WalError;
use oxia_db::DbError;
use oxia_error::Status;

use crate::error::QuorumAckError;

/// Why an attempt of a cursor fails: the cursor retries it.
#[derive(Debug, thiserror::Error)]
pub enum CursorError {
    /// A call to the follower failed.
    #[error("{0}")]
    Rpc(#[from] Status),
    /// The log failed.
    #[error("{0}")]
    Wal(#[from] WalError),
    /// An entry of the log doesn't decode.
    #[error("invalid log entry: {0}")]
    InvalidEntry(#[from] buffa::DecodeError),
    /// The tracker closed: the term ended.
    #[error("{0}")]
    Tracker(#[from] QuorumAckError),
    /// The database failed to take or read the snapshot.
    #[error("{0}")]
    Db(#[from] DbError),
    /// The cursor closed while it sent a snapshot.
    #[error("the follower cursor closed")]
    Closed,
    /// The snapshot that seeded a split child holds no entry of the parent:
    /// the database had not applied the committed one yet.
    #[error("the snapshot sent to the split child holds no entry of the parent")]
    SnapshotWithoutEntry,
}
