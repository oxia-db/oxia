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
use std::rc::Rc;

use oxia_dsapi::assignment::ShardAssignmentsDispatcher;
use oxia_proto::io::oxia::proto::v1::{KeySorting, ShardKeyRouter};
use oxia_proto::replication::KeySortingType;
use oxia_rt::Runtime;

use super::StandaloneShards;

/// The shards cover every hash, and each client gets as their leader the
/// authority that it connected to.
#[test]
fn test_standalone_shards_assignments() {
    let shards = StandaloneShards {
        count: 2,
        key_sorting: KeySortingType::NATURAL,
        notifications_enabled: true,
    };
    let dispatcher = ShardAssignmentsDispatcher::new();
    dispatcher.update(Rc::new(shards.build_assignments()));
    let updates = dispatcher.register_for_updates(b"", Some("localhost:6648"));
    let mut updates = updates.unwrap();
    let assignments = Runtime::block_on_compio(async |_| updates.next().await);
    let assignments = assignments.unwrap().unwrap();
    let namespace = &assignments.namespaces["default"];
    assert_eq!(namespace.shard_key_router, ShardKeyRouter::XXHASH3);
    assert_eq!(namespace.key_sorting, KeySorting::KEY_SORTING_NATURAL);
    let shards = namespace.assignments.iter().map(|assignment| {
        let shard_boundaries = assignment.shard_boundaries.as_ref().unwrap();
        let oxia_proto::io::oxia::proto::v1::shard_assignment::ShardBoundaries::Int32HashRange(
            range,
        ) = shard_boundaries;
        let (min, max) = (range.min_hash_inclusive, range.max_hash_inclusive);
        (assignment.shard, assignment.leader.as_slice(), min, max)
    });
    let leader = b"localhost:6648".as_slice();
    let half = u32::MAX / 2;
    assert_eq!(
        shards.collect::<Vec<_>>(),
        [(0, leader, 0, half), (1, leader, half + 1, u32::MAX)]
    );
}
