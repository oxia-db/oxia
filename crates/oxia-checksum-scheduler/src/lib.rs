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

//! The periodic record of the checksums of the databases, as
//! `checksum_scheduler.go`. Go runs one over every leader of the server; each
//! core runs one over the leaders of its shards.

use std::rc::{Rc, Weak};
use std::time::Duration;

use oxia_proto::replication::Feature;
use oxia_runtime::Runtime;
use roble::Fs;

use oxia_rpc_provider::ReplicationRpc;
use oxia_shards_director::ShardsDirector;

#[cfg(test)]
mod tests;

/// Records the checksums of the databases of the leaders of a core's shards,
/// every interval.
#[derive(Debug)]
pub struct ChecksumScheduler<F: Fs, R> {
    runtime: Runtime,
    interval: Duration,
    shards_director: Weak<ShardsDirector<F, R>>,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> ChecksumScheduler<F, R> {
    /// A scheduler of the shards of `shards_director`, which it doesn't keep
    /// alive.
    pub fn new(
        runtime: Runtime,
        interval: Duration,
        shards_director: &Rc<ShardsDirector<F, R>>,
    ) -> Self {
        ChecksumScheduler {
            runtime,
            interval,
            shards_director: Rc::downgrade(shards_director),
        }
    }

    /// Records the checksums every interval, until the director is gone.
    pub async fn run(self) {
        let mut tick = self.runtime.now() + self.interval;
        loop {
            self.runtime.sleep_until(tick).await;
            let Some(shards_director) = self.shards_director.upgrade() else {
                return;
            };
            self.record_checksums(&shards_director);
            // As Go's ticker, which drops the ticks that a slow receiver misses
            let now = self.runtime.now();
            tick = tick + self.interval;
            if tick <= now {
                tick = now + self.interval;
            }
        }
    }

    /// Records the checksums of the leaders that have FEATURE_DB_CHECKSUM.
    pub fn record_checksums(&self, shards_director: &ShardsDirector<F, R>) {
        for leader in shards_director.get_all_leaders() {
            if leader.is_feature_enabled(Feature::FEATURE_DB_CHECKSUM) {
                self.runtime
                    .spawn(async move { leader.propose_record_checksum().await })
                    .detach();
            }
        }
    }
}
