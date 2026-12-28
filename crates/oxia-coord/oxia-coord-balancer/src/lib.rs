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
//! # A new shard
//!
//! [`place`] picks its ensemble, on the data servers with the fewest replicas.

mod anti_affinity;
pub mod error;
mod place;
mod plan;
mod stats;

pub use self::place::place;
pub use self::stats::{ClusterStats, DataServerStats, NamespaceStats, ShardStats};

#[cfg(test)]
#[path = "test/lib/mod.rs"]
mod tests;
