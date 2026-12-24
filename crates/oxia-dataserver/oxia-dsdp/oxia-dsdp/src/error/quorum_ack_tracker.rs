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

//! Why the tracker of the acknowledgments refuses a cursor, or fails a wait.

/// Why the tracker refuses a cursor, or fails a wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum QuorumAckError {
    /// The leader has a cursor for each of its followers already, as Go's
    /// `ErrInvalidArgument`.
    #[error("too many cursors for a replication factor of {replication_factor}")]
    TooManyCursors {
        /// The number of the replicas, the leader's included.
        replication_factor: u32,
    },
    /// A cursor would start past the head offset, from an entry that the
    /// leader didn't write, as Go's `ErrInvalidArgument`.
    #[error("the ack offset {ack_offset} is past the head offset {head_offset}")]
    AckOffsetPastHead {
        /// The offset of the last entry that the follower holds.
        ack_offset: i64,
        /// The offset of the last entry that the leader synced.
        head_offset: i64,
    },
    /// The tracker is closed: its term ended, as Go's
    /// `ErrResourceUnavailable`.
    #[error("the tracker of the acknowledgments is closed")]
    Closed,
}
