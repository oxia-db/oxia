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
use oxia_rt::Runtime;
use roble::Fs;

use crate::controller::shards_director::ShardsDirector;
use crate::rpc::rpc_provider::ReplicationRpc;

#[cfg(test)]
#[path = "test/checksum_scheduler.rs"]
mod tests;

/// Records, every interval, the checksum of the database of each shard that the
/// core leads, whose leader enables the feature.
#[derive(Debug)]
pub struct ChecksumScheduler<F: Fs, R> {
    runtime: Runtime,
    interval: Duration,
    shards_director: Weak<ShardsDirector<F, R>>,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> ChecksumScheduler<F, R> {
    /// The scheduler of the leaders of `shards_director`, on `runtime`, every
    /// `interval`.
    #[must_use]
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

    /// Records the checksums every interval, until the shards director is gone.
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

    fn record_checksums(&self, shards_director: &ShardsDirector<F, R>) {
        for leader in shards_director.all_leaders() {
            if leader.is_feature_enabled(Feature::FEATURE_DB_CHECKSUM) {
                self.runtime
                    .spawn(async move { leader.propose_record_checksum().await })
                    .detach();
            }
        }
    }
}
