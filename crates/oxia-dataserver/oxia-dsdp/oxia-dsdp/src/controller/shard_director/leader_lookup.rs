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

use std::fmt;

use oxia_dsapi::assignment::ShardAssignmentsDispatcher;

/// Where the clients find the leader of a shard that the core doesn't lead, as
/// Go's `resolveLeader` finds it: the assignments that the coordinator
/// pushes to the data server.
pub trait LeaderLookup: fmt::Debug {
    /// The address of the leader of `shard`, if the assignments name one.
    fn leader(&self, shard: i64) -> Option<Vec<u8>>;
}

impl LeaderLookup for ShardAssignmentsDispatcher {
    fn leader(&self, shard: i64) -> Option<Vec<u8>> {
        ShardAssignmentsDispatcher::leader(self, shard)
    }
}
