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
use oxia_ds_shard::LeaderCount;

#[cfg(test)]
#[path = "../test/ctl/route_table.rs"]
mod tests;

/// Which data slot has each shard. The ctl slot owns it, and nothing of it is written to the disk.
///
/// The server manages its slots itself for now: the coordinator, Go's, knows servers, not their
/// slots. The first call that opens a shard has the ctl slot assign it one, which it keeps until the
/// process ends, even once it is deleted: it goes to the same slot if it is made again. So what the
/// ports of the data slots remember of the table stays right (`route::placement`).
// TODO: once the coordinator is in Rust, it can assign the slot of each shard, as it sees the load of
// all servers (docs/rust/6-coordinator.md §5.1). The calculation of `assign` goes then.
#[derive(Debug)]
pub(crate) struct RouteTable {
    /// It only grows, by a few bytes for each shard that was ever on the server.
    routes: HashMap<i64, Route>,
    /// The load of each data slot, in their order.
    slots: Vec<SlotLoad>,
}

/// Where a shard is.
#[derive(Debug)]
struct Route {
    /// It never changes.
    slot: SlotId,
    /// Whether the shard was deleted, and so doesn't count in the load of its slot, until a call makes
    /// it again.
    is_deleted: bool,
}

/// What a data slot has.
#[derive(Debug)]
struct SlotLoad {
    /// How many shards it has, but for those that were deleted.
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

    /// The slot of `shard`, even if it was deleted: the slot refuses the calls for it then.
    pub(super) fn get(&self, shard: i64) -> Option<SlotId> {
        self.routes.get(&shard).map(|route| route.slot)
    }

    /// The slot of `shard`, for good, which counts it in its load. If it had none, it is the one
    /// with the least load. A shard counts one, and one more if it leads: a leader does the work of a
    /// follower, and serves the clients and the followers besides. Among equal loads, it is the one
    /// with the fewest shards, then the first.
    pub(crate) fn assign(&mut self, shard: i64) -> SlotId {
        if let Some(route) = self.routes.get_mut(&shard) {
            if route.is_deleted {
                route.is_deleted = false;
                self.slots[route.slot.index()].shards += 1;
            }
            return route.slot;
        }
        let slots = self.slot_ids().zip(&mut self.slots);
        let least_loaded =
            slots.min_by_key(|(_, load)| (load.shards + load.leaders.get(), load.shards));
        let (slot, load) = least_loaded.expect("a server has a data slot");
        load.shards += 1;
        let is_deleted = false;
        self.routes.insert(shard, Route { slot, is_deleted });
        slot
    }

    /// Takes `shard`, which was deleted, off the load of its slot, which it keeps. Once: a call that
    /// knew the slot before may make the shard again uncounted, and it is then deleted again.
    pub(super) fn discount(&mut self, shard: i64) {
        if let Some(route) = self.routes.get_mut(&shard)
            && !route.is_deleted
        {
            route.is_deleted = true;
            self.slots[route.slot.index()].shards -= 1;
        }
    }
}
