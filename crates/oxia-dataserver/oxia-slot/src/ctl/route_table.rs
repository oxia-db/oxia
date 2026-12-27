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

//! The table of the shards.

use std::collections::HashMap;

use grpc_compio::routing::SlotId;
use oxia_shard::LeaderCount;

#[cfg(test)]
#[path = "../test/ctl/route_table.rs"]
mod tests;

/// Which data slot has each shard. The ctl slot owns it, and nothing of it is written to the disk.
///
/// The server manages its slots itself for now: the coordinator, Go's, knows servers, not their
/// slots. The first call that opens a shard has the ctl slot assign it one, which it keeps until it is
/// deleted, or the process ends.
// TODO: once the coordinator is in Rust, it can assign the slot of each shard, as it sees the load of
// all servers (docs/rust/6-coordinator.md §5.1). The calculation of `assign` goes then.
#[derive(Debug)]
pub(crate) struct RouteTable {
    routes: HashMap<i64, SlotId>,
    /// The load of each data slot, in their order.
    slots: Vec<SlotLoad>,
}

/// What a data slot has.
#[derive(Debug)]
struct SlotLoad {
    /// How many shards it has: a slot without any has no route.
    shards: usize,
    /// How many of them lead, which the slot counts.
    leaders: LeaderCount,
}

impl RouteTable {
    /// A table with no shards, for a data slot for each count of `leaders`, that of its shards that
    /// lead.
    pub(super) fn new(leaders: &[LeaderCount]) -> Self {
        let load = |leaders: &LeaderCount| SlotLoad {
            shards: 0,
            leaders: leaders.clone(),
        };
        RouteTable {
            routes: HashMap::new(),
            slots: leaders.iter().map(load).collect(),
        }
    }

    /// The data slots.
    pub(super) fn slot_ids(&self) -> impl Iterator<Item = SlotId> + use<> {
        (0..).map(SlotId::new).take(self.slots.len())
    }

    /// The slot that has `shard`.
    pub(super) fn get(&self, shard: i64) -> Option<SlotId> {
        self.routes.get(&shard).copied()
    }

    /// The slot that has `shard`, until it is [removed](Self::remove). If none had it, it is the one
    /// with the least load. A shard counts one, and one more if it leads: a leader does the work of a
    /// follower, and serves the clients and the followers besides. Among equal loads, it is the one
    /// with the fewest shards, then the first.
    pub(crate) fn assign(&mut self, shard: i64) -> SlotId {
        if let Some(slot) = self.get(shard) {
            return slot;
        }
        let slots = self.slot_ids().zip(&mut self.slots);
        let least_loaded =
            slots.min_by_key(|(_, load)| (load.shards + load.leaders.get(), load.shards));
        let (slot, load) = least_loaded.expect("a server has a data slot");
        load.shards += 1;
        self.routes.insert(shard, slot);
        slot
    }

    /// Forgets `shard`, which was deleted.
    pub(super) fn remove(&mut self, shard: i64) {
        if let Some(slot) = self.routes.remove(&shard) {
            self.slots[slot.index()].shards -= 1;
        }
    }
}
