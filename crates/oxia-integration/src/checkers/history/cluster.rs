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

//! What the harness did to the cluster and its clients, and the bounds of its
//! network and its shards.

use std::time::Duration;

use super::operation::{ClientId, SessionId, ShardId};
use super::time::Time;

/// An event of the cluster or of a client, outside the calls.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClusterEvent {
    /// A shard got a new leader, at a new term.
    LeaderChange {
        /// The shard.
        shard: ShardId,
        /// The new term.
        term: i64,
        /// When the leader became leader.
        time: Time,
    },
    /// A shard could not commit: it had no leader, or no quorum of followers.
    Unavailable {
        /// The shard.
        shard: ShardId,
        /// When it stopped committing.
        from: Time,
        /// When it committed again.
        to: Time,
    },
    /// A client died: it sends nothing after this time.
    ClientKilled {
        /// The client.
        client: ClientId,
        /// When it died.
        time: Time,
    },
    /// A client stopped the keep-alives of a session without closing it.
    KeepAlivesStopped {
        /// The session.
        session: SessionId,
        /// When the last keep-alive could have been sent.
        time: Time,
    },
}

/// The bounds that the harness guarantees, which the checkers of timing take
/// as given. There is no default: each scenario states its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Bounds {
    /// The longest a message takes from its sender to its receiver, when it
    /// arrives at all.
    pub message_delay: Duration,
    /// The longest a shard with a leader and a quorum takes to commit a write.
    pub commit: Duration,
}
