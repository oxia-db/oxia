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

//! What the data slots of a server share while they run.

use std::iter;
use std::sync::{Arc, OnceLock};

use fanwal::Permits;
use oxia_async::{Publisher, Watch, watch};
use oxia_ds_shard::LeaderCount;

use super::DataSlotConfig;
use crate::assignments::Assignments;

#[cfg(test)]
#[path = "../test/data/shared.rs"]
mod tests;

/// What the data slots of a server share while they run, beside what they start from. No call clones
/// one of its `Arc`s: a clone writes a count that all the threads share (D39).
#[derive(Debug)]
pub struct SharedState {
    /// The latest assignments: the ctl slot publishes them, and each data slot follows them.
    pub(crate) assignments: Watch<Arc<Assignments>>,
    /// The instance that the server is bound to: only the `Manifest` sets it, once, by the first
    /// handshake or as it opens, and the data slots read it. It is never set if the server has initial
    /// shards.
    pub(crate) instance_id: Arc<OnceLock<String>>,
    /// How many shards of each data slot lead: the slot counts its own, and the ctl slot reads them to
    /// assign a shard.
    pub leaders: Arc<[LeaderCount]>,
    /// The memory that the log buffers of all the slots may take together, from
    /// `storage.wal.cacheSizeBytes`: each slot makes its own `Buffer` from it.
    pub(crate) log_buffer_permits: Permits,
}

impl SharedState {
    /// What the data slots that start from `config` share, with the end that publishes their
    /// assignments, for the ctl slot alone. `instance_id` is the value that the
    /// [`Manifest`](crate::Manifest) sets, or, without one, one that nothing does.
    pub fn new<F, R>(
        config: &DataSlotConfig<F, R>,
        instance_id: Arc<OnceLock<String>>,
    ) -> (Self, Publisher<Arc<Assignments>>) {
        let (publisher, assignments) = watch();
        let leaders = iter::repeat_with(LeaderCount::default).take(config.data_slots.get());
        let shared = SharedState {
            assignments,
            instance_id,
            leaders: leaders.collect(),
            log_buffer_permits: Permits::new(config.storage.wal.cache_size_bytes),
        };
        (shared, publisher)
    }
}
