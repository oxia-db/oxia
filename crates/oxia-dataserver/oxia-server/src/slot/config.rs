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

use std::num::NonZeroUsize;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use fanwal::Permits;
use oxia_async::Watch;
use oxia_ctl::Assignments;
use oxia_rt::FirstPanic;

use crate::config::{Config, StorageConfig};

#[cfg(test)]
#[path = "../test/slot/config.rs"]
mod tests;

/// Makes on a data slot the provider through which its leaders call their followers: from
/// a function that gives the id of the instance that the server is bound to, empty until the
/// slot knows it.
pub(crate) type NewRpc<R> = Box<dyn Fn(Box<dyn Fn() -> String>) -> Rc<R> + Send + Sync>;

/// What each data slot of a server starts from. The slots share it: each makes what is its own
/// from it, on its own thread.
pub(crate) struct SlotConfig<F, R> {
    /// Where the data is kept, and for how long.
    pub(crate) storage: StorageConfig,
    /// How many data slots the server has: the cache of the databases is divided among them.
    pub(crate) data_slots: NonZeroUsize,
    /// How often a leader has the members of its shard record the checksums of their databases,
    /// or none if it doesn't.
    pub(crate) checksum_interval: Option<Duration>,
    /// Where the databases and the logs are.
    pub(crate) fs: F,
    pub(crate) new_rpc: NewRpc<R>,
    /// The memory that the logs of the server cache their entries in, which the slots share.
    pub(crate) permits: Permits,
    /// The assignments that the ctl slot gives, which each data slot follows.
    pub(crate) assignments: Watch<Arc<Assignments>>,
    /// Keeps the first panic of the tasks of the slots, for the close of the server.
    pub(crate) panicked: FirstPanic,
}

impl<F, R> SlotConfig<F, R> {
    /// What the data slots of a server with `config` start from: its logs have the memory of
    /// `storage.wal.cacheSizeMB`.
    pub(crate) fn new(
        config: Config,
        fs: F,
        new_rpc: NewRpc<R>,
        assignments: Watch<Arc<Assignments>>,
        panicked: FirstPanic,
    ) -> Self {
        let Config {
            server,
            storage,
            scheduler,
            ..
        } = config;
        let checksum_interval = scheduler.checksum.interval.to_duration();
        let cache_size_mb = usize::try_from(storage.wal.cache_size_mb).unwrap_or(0);
        SlotConfig {
            storage,
            data_slots: server.cores(),
            checksum_interval: (!checksum_interval.is_zero()).then_some(checksum_interval),
            fs,
            new_rpc,
            permits: Permits::new(cache_size_mb.saturating_mul(1024 * 1024)),
            assignments,
            panicked,
        }
    }
}
