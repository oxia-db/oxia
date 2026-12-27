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

use std::sync::Arc;

use grpc_compio::routing::SlotId;
use oxia_shard::LeaderCount;
use oxia_shard::tests::count_leader;

use super::RouteTable;

/// The counts of `slots` slots without a shard that leads.
fn no_leaders(slots: usize) -> Arc<[LeaderCount]> {
    (0..slots).map(|_| LeaderCount::default()).collect()
}

/// Where no shard leads, each new one goes to the slot with the fewest, the first one of them.
#[test]
fn test_route_table_assign_picks_the_slot_with_the_fewest_shards() {
    let mut table = RouteTable::new(no_leaders(3));
    let slots: Vec<_> = (0..7).map(|shard| table.assign(shard).index()).collect();
    assert_eq!(slots, [0, 1, 2, 0, 1, 2, 0]);
    // The second slot has the fewest once it loses one
    table.remove(1);
    table.remove(4);
    assert_eq!(table.assign(7), SlotId::new(1));
    assert_eq!(table.assign(8), SlotId::new(1));
}

/// A shard that leads counts twice. For equal loads, the slot with the fewest shards gets the new
/// one, then the first.
#[test]
fn test_route_table_assign_picks_the_slot_with_the_least_load() {
    for (shards, leaders, expected) in [
        ([1, 1, 1], [1, 1, 0], 2),
        ([1, 2, 3], [1, 2, 0], 0),
        // More shards, but less load
        ([3, 2, 2], [0, 2, 2], 0),
        ([2, 3, 2], [2, 0, 2], 1),
        // Equal loads, of 4
        ([4, 2, 3], [0, 2, 1], 1),
        ([3, 2, 2], [1, 2, 2], 1),
        ([2, 2, 2], [1, 1, 1], 0),
    ] {
        let counts = no_leaders(3);
        let mut table = RouteTable::new(Arc::clone(&counts));
        table.shards = shards.to_vec();
        let leading = counts.iter().zip(leaders);
        let leading =
            leading.flat_map(|(count, leaders)| (0..leaders).map(|_| count_leader(count)));
        let _leading: Vec<_> = leading.collect();
        let slot = table.assign(1);
        assert_eq!(slot.index(), expected, "{shards:?} {leaders:?}");
        assert_eq!(table.get(1), Some(slot));
    }
}

/// A shard keeps its slot until it is deleted.
#[test]
fn test_route_table_assign_keeps_the_slot_of_a_shard() {
    let mut table = RouteTable::new(no_leaders(2));
    assert_eq!(table.get(5), None);
    let slot = table.assign(5);
    table.assign(6);
    table.assign(7);
    assert_eq!(table.assign(5), slot);
    assert_eq!(table.get(5), Some(slot));
    table.remove(5);
    assert_eq!(table.get(5), None);
    // Unknown to the table: nothing to forget
    table.remove(9);
}
