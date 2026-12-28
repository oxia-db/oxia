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

//! What the coordinator that leads runs, as `oxiad/coordinator/runtime` is in Go, with its `reconciler` and the
//! rounds of its `scheduler`.
//!
//! A [`Cluster`] has a controller for each data server and for each shard, and is the owner that they report
//! to. It has no event loop: what a controller tells it is a method call, and three workers wait.
//!
//! ```text
//! the configuration            reconcile_changes: data servers join and drain, namespaces come and go
//!   changed       ---------->  (`reconcile`, `data_servers`, `namespaces`)
//!                 ---------->  rebalance: moves replicas and leaders, and splits the shards that are too big
//!                              or too busy, in rounds, every 30 s too (`rebalance`, `overshoot`, `split`)
//! a leader was elected, a
//!   shard was deleted, a
//!   split has ended    ----->  publish_assignments: which data server leads each shard, for the clients
//!                              (`assignments`)
//! ```
//!
//! What adds or removes anything goes by the configuration that is stored, and waits while it can't be read:
//! the last one that could be read may be older than what the leader before this one went by. A namespace that
//! it lacks may be a new one, not a deleted one. The elections and the health of the data servers go on.

mod assignments;
mod cluster;
mod controllers;
mod data_servers;
mod namespaces;
mod overshoot;
mod rebalance;
mod reconcile;
mod split;

pub use self::cluster::{Cluster, ClusterPeriods};

#[cfg(test)]
#[path = "../test/cluster/mod.rs"]
mod tests;
