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

//! What the data slots of a server start from.

use std::fmt;
use std::iter;
use std::num::NonZeroUsize;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use fanwal::Permits;
use oxia_async::Watch;
use oxia_config::{Config, StorageConfig};
use oxia_shard::LeaderCount;
use oxia_shard::replication::ReplicationProviderFactory;

use crate::assignments::Assignments;

#[cfg(test)]
#[path = "../test/data/config.rs"]
mod tests;

/// What each data slot of a server starts from. The slots share it: each makes what is its own
/// from it, on its own thread.
pub struct DataSlotConfig<F, R> {
    /// Where the data is kept, and for how long.
    pub(crate) storage: StorageConfig,
    /// How many data slots the server has: the cache of the databases is divided among them.
    pub(crate) data_slots: NonZeroUsize,
    /// How often a leader has the members of its shard record the checksums of their databases,
    /// or none if it doesn't.
    pub(crate) checksum_interval: Option<Duration>,
    /// Whether the public port refuses the calls to an authority that isn't allowed.
    pub(crate) validate_authority: bool,
    /// Where the databases and the logs are.
    pub(crate) fs: F,
    /// Makes what the leaders of a slot reach their followers with: each slot has its own.
    pub(crate) replication_provider_factory: ReplicationProviderFactory<R>,
    /// The memory that the log buffers of all the slots may take together, from
    /// `storage.wal.cacheSizeBytes`: each slot makes its own `Buffer` from it.
    pub(crate) log_buffer_permits: Permits,
    /// The assignments that the ctl slot gives, which each data slot follows.
    pub(crate) assignments: Watch<Arc<Assignments>>,
    /// The instance that the server is bound to, which the `MANIFEST` sets once, and never changes: unset
    /// before a handshake, and for good if the server has initial shards.
    pub(crate) instance_id: Arc<OnceLock<String>>,
    /// How many shards of each data slot lead, which the slot counts, for the ctl slot.
    pub leaders: Arc<[LeaderCount]>,
}

impl<F, R> DataSlotConfig<F, R> {
    /// What the data slots of a server with `config` start from: its logs have the memory of
    /// `storage.wal.cacheSizeBytes`. They read the `instance_id` of the server from the value that the
    /// [`Manifest`](crate::Manifest) sets, or, without one, from one that nothing does.
    pub fn new(
        config: Config,
        fs: F,
        replication_provider_factory: ReplicationProviderFactory<R>,
        assignments: Watch<Arc<Assignments>>,
        instance_id: Arc<OnceLock<String>>,
    ) -> Self {
        let Config {
            server,
            storage,
            scheduler,
            feature_flags,
            ..
        } = config;
        let checksum_interval = scheduler.checksum.interval.to_duration();
        let data_slots = server.cores();
        let leaders = iter::repeat_with(LeaderCount::default).take(data_slots.get());
        DataSlotConfig {
            data_slots,
            checksum_interval: (!checksum_interval.is_zero()).then_some(checksum_interval),
            validate_authority: feature_flags.is_authority_validation_enabled(),
            fs,
            replication_provider_factory,
            log_buffer_permits: Permits::new(storage.wal.cache_size_bytes),
            storage,
            assignments,
            instance_id,
            leaders: leaders.collect(),
        }
    }
}

impl<F, R> fmt::Debug for DataSlotConfig<F, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DataSlotConfig")
            .field("data_slots", &self.data_slots)
            .finish_non_exhaustive()
    }
}
