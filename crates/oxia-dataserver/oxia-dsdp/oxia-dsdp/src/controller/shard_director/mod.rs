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

//! The controllers of the shards of a data server, from
//! `shards_director.go`.
//!
//! The data server keeps the table of the shards and their cores, which is
//! the map of Go's director. What is left of the director is each shard's own slot: the
//! controller that serves it, a leader or a follower, which the coordinator's
//! and the leaders' calls create and switch, as Go's `GetOrCreateLeader` and
//! `GetOrCreateFollower` do, one at a time, as Go's director's lock has them.

use std::pin::Pin;

mod director_error;
mod shard_controller;
mod shard_director;

pub use self::director_error::DirectorError;
pub use self::shard_controller::ShardController;
pub use self::shard_director::ShardDirector;

/// The entry of a shard in the table of the shards, which the data server keeps,
/// and gives the shard when it places it on a core.
pub trait TableEntry {
    /// Takes the shard off the table, once its files are deleted: the calls
    /// for it find it until the table has heard that it left.
    fn leave(self: Box<Self>) -> Pin<Box<dyn Future<Output = ()>>>;
}

/// Where the clients find the leader of a shard that the core doesn't lead, as
/// Go's `resolveLeader` finds it: the assignments that the coordinator
/// pushes to the data server.
pub trait LeaderLookup: std::fmt::Debug {
    /// The address of the leader of `shard`, if the assignments name one.
    fn leader(&self, shard: i64) -> Option<Vec<u8>>;
}

// The tests of `shard_controller`, whose helpers the tests of other modules use
#[cfg(any(test, feature = "test-util"))]
pub use self::shard_controller::tests;
