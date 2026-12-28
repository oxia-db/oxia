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

//! Whether the cluster is at rest.

use oxia_proto::io::oxia::proto::v1::{ClusterStatus, ShardStatus};

use super::checks::shards;

/// Whether every shard of `status` has a leader, and its members have caught up with it.
#[must_use]
pub fn is_steady(status: &ClusterStatus) -> bool {
    shards(status).all(|(_, shard)| {
        shard.status == ShardStatus::SteadyState
            && shard.leader.is_set()
            && shard.ensemble_caught_up
            && !shard.ensemble_change.is_set()
    })
}
