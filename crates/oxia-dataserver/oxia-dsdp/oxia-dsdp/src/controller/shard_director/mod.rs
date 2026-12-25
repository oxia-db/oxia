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

//! The shards of a data server, from `shards_director.go`.
//!
//! The director keeps the shards of a core, as Go's keeps those of the server, each a
//! [`ShardHandle`](crate::shard::ShardHandle), which the coordinator's and the leaders'
//! calls open and move from one role to the next.

mod shard_director;

pub use self::shard_director::ShardDirector;
pub(crate) use self::shard_director::Shared;

/// Where the clients find the leader of a shard that the core doesn't lead, as
/// Go's `resolveLeader` finds it: the assignments that the coordinator
/// pushes to the data server.
pub trait LeaderLookup: std::fmt::Debug {
    /// The address of the leader of `shard`, if the assignments name one.
    fn leader(&self, shard: i64) -> Option<Vec<u8>>;
}

// The tests of the director, whose core the tests of other modules run on
#[cfg(any(test, feature = "test-util"))]
pub use self::shard_director::tests;
