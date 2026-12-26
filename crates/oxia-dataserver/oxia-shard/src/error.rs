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
use oxia_error::ProtocolError;
use oxia_key::error::KeyError;

/// Why a shard fails a call, or a task of its own.
#[derive(Debug, thiserror::Error)]
pub enum ShardError {
    /// The term is not the shard's, as Go's `ErrInvalidTerm`.
    #[error("{}", ProtocolError::InvalidTerm)]
    InvalidTerm {
        /// The term of the call.
        term: i64,
        /// The term of the shard.
        current: i64,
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
