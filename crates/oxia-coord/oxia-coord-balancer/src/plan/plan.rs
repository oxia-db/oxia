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

//! The plan, and its phases.

use oxia_proto::io::oxia::proto::v1::DataServerIdentity;

use super::blocked::{Blocked, blocked_replicas};
use super::leaders::transfer_leaders;
use super::replicas::replace_replicas;
use super::split::split_shard;
use crate::ClusterStats;

#[cfg(test)]
#[path = "../test/plan/plan.rs"]
mod tests;

/// What a round does.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Plan {
    /// The moves to start, best first, all of one kind.
    pub moves: Vec<Move>,
    /// The replicas on removed data servers that no data server can take, whatever the round moves.
    pub blocked: Vec<Blocked>,
}

/// A change of a shard, as Go's `Candidate` and the action made of it.
#[derive(Debug, Clone, PartialEq)]
pub struct Move {
    /// The namespace of the shard.
    pub namespace: String,
    /// The shard.
    pub shard: i64,
    /// What changes.
    pub change: Change,
    /// Why: what the move improves.
    pub tier: Tier,
}

/// What a move changes of its shard, as Go's `Kind`.
#[derive(Debug, Clone, PartialEq)]
pub enum Change {
    /// A member of its ensemble is replaced: a whole replica is copied, and an election runs.
    ReplaceReplica {
        /// The member that leaves.
        from: DataServerIdentity,
        /// The data server that takes its place.
        to: DataServerIdentity,
    },
    /// Another member leads it, by an election that prefers it.
    TransferLeader {
        /// The leader.
        from: DataServerIdentity,
        /// The member to lead it.
        to: DataServerIdentity,
    },
    /// It is split in two at the middle of its hash range. The two are placed as new shards.
    Split,
}

/// The objectives of a plan, the first one first, as Go's package `tier`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tier {
    /// The removed data servers have no replicas.
    Drain,
    /// The replicas of each namespace are even.
    NamespaceReplicas,
    /// The replicas of all the namespaces together are even.
    TotalReplicas,
    /// The leaders of each namespace are even.
    NamespaceLeaders,
    /// The leaders of all the namespaces together are even.
    TotalLeaders,
    /// No shard is over its split threshold.
    Overshoot,
}

/// Plans a round on `stats`, as Go's `Plan`. The moves of the round before have ended, so `stats` shows
/// them.
#[must_use]
pub fn plan(stats: &ClusterStats) -> Plan {
    let mut moves = replace_replicas(stats);
    // A replica that moves may take the leader along
    if moves.is_empty() && !stats.shards().any(|shard| shard.stats.is_changing) {
        moves = transfer_leaders(stats);
        if moves.is_empty() {
            moves.extend(split_shard(stats));
        }
    }
    Plan {
        moves,
        blocked: blocked_replicas(stats),
    }
}
