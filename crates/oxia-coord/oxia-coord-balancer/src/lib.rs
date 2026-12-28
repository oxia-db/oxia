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

//! How the coordinator places the shards on the data servers, and evens them out, as
//! `oxiad/coordinator/scheduler` is in Go.
//!
//! The crate is pure: it reads a [`ClusterStats`], a snapshot of the cluster, and says what to do. It
//! changes nothing in the cluster, and the same snapshot always has the same answer.
//!
//! # A plan
//!
//! [`plan`] gives the moves of a round, at most one of each shard and one onto each data server. They
//! are all of one kind, the first of these that has any:
//!
//! 1. the replicas: a member of a shard is replaced with another data server;
//! 2. the leaders, once no replica moves: a leader is one of the replicas, and replacing one runs an
//!    election, which may move the leader;
//! 3. a split, once no leader moves: it places new replicas, and elects their leaders. The cluster splits
//!    one shard at a time.
//!
//! The moves are picked one after the other, each the best on the load that those before it leave. The
//! best improves the first [`Tier`] the most, then the next one. A tier has a potential, the sum of the
//! squares of the loads of its data servers, and a move improves it if it lowers that, without raising
//! the potential of a tier before it. So the data servers end within one replica, or one leader, of each
//! other, as far as the anti-affinities allow. And as no potential goes below zero, the rounds settle:
//! a cluster whose plan has no moves is balanced.
//!
//! # A new shard
//!
//! [`place`] picks its ensemble, on the data servers with the fewest replicas.

mod anti_affinity;
pub mod error;
mod place;
mod plan;
mod stats;

pub use self::place::place;
pub use self::plan::{Blocked, Change, Move, Obstacle, Plan, Tier, plan};
pub use self::stats::{ClusterStats, DataServerStats, NamespaceStats, ShardStats};

#[cfg(test)]
#[path = "test/lib/mod.rs"]
mod tests;
