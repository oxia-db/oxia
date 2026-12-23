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
use std::collections::HashMap;

use grpc_compio::routing::SlotId;

#[cfg(test)]
#[path = "../test/control_slot/route_table.rs"]
mod tests;

/// Which data slot has each shard. The control slot owns it.
///
/// A shard keeps its slot until it is deleted, or the process ends: nothing
/// is written to the disk.
#[derive(Debug)]
pub struct RouteTable {
    slots: HashMap<i64, SlotId>,
    /// How many data slots the server has.
    count: u32,
}

impl RouteTable {
    /// A table with no shards, for `count` data slots.
    pub fn new(count: u32) -> Self {
        RouteTable {
            slots: HashMap::new(),
            count,
        }
    }

    /// The slot that has `shard`.
    pub fn get(&self, shard: i64) -> Option<SlotId> {
        self.slots.get(&shard).copied()
    }

    /// The slot that has `shard`, which is the one with the fewest shards,
    /// the first one of them, if none had it.
    pub fn assign(&mut self, shard: i64) -> SlotId {
        if let Some(slot) = self.get(shard) {
            return slot;
        }
        let mut shards = vec![0_usize; self.count as usize];
        for slot in self.slots.values() {
            shards[slot.index()] += 1;
        }
        let fewest = (0..self.count).min_by_key(|&slot| shards[slot as usize]);
        let slot = SlotId::new(fewest.expect("a server has a data slot"));
        self.slots.insert(shard, slot);
        slot
    }

    /// How many data slots the server has.
    pub fn count(&self) -> u32 {
        self.count
    }

    /// Forgets `shard`, which was deleted.
    pub fn remove(&mut self, shard: i64) {
        self.slots.remove(&shard);
    }
}
