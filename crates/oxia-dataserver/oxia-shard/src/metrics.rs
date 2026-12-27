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

//! What the director of a data slot counts, and what a shard records.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use oxia_crc::Checksum;
use oxia_metrics::{
    LatencyHistogram, SyncGauge, Unit, UpDownCounter, labels_for_shard, new_latency_histogram,
    new_sync_gauge, new_up_down_counter,
};

use crate::Role;

/// How many shards of a data slot lead, and how many follow, which the slots add up, as Go's
/// director counts those of the server. The director owns it, and each shard counts itself.
#[derive(Debug)]
pub(crate) struct DirectorMetrics {
    leaders: UpDownCounter,
    followers: UpDownCounter,
}

impl DirectorMetrics {
    pub(crate) fn new() -> Self {
        let counter = |name, description| new_up_down_counter(name, description, Unit::NONE, &[]);
        DirectorMetrics {
            leaders: counter(
                "oxia_server_leaders_count",
                "The number of leader controller in a dataserver",
            ),
            followers: counter(
                "oxia_server_followers_count",
                "The number of follower controller in a dataserver",
            ),
        }
    }

    /// Where a shard in `role` counts, among the leaders or the followers, as Go's controllers:
    /// one that is open and doesn't lead is a follower.
    pub(crate) fn count_of(&self, role: Role) -> &UpDownCounter {
        match role {
            Role::Leader => &self.leaders,
            Role::NotMember | Role::Fenced | Role::Follower => &self.followers,
        }
    }
}

/// How many shards of a data slot lead now. The clones share the count, which any thread can read:
/// the metrics only go out.
#[derive(Debug, Clone, Default)]
pub struct LeaderCount(Arc<AtomicUsize>);

impl LeaderCount {
    /// The number of shards that lead.
    #[must_use]
    pub fn get(&self) -> usize {
        // Relaxed: it guards no other data
        self.0.load(Ordering::Relaxed)
    }

    /// Counts one more shard, until what this returns is dropped.
    pub(crate) fn count_one(&self) -> CountedLeader {
        self.0.fetch_add(1, Ordering::Relaxed);
        CountedLeader(self.clone())
    }
}

/// Has a shard count among the leaders of its slot until it is dropped, so that the count is right
/// however the shard stops leading.
pub(crate) struct CountedLeader(LeaderCount);

impl Drop for CountedLeader {
    fn drop(&mut self) {
        let LeaderCount(count) = &self.0;
        count.fetch_sub(1, Ordering::Relaxed);
    }
}

/// What a shard records in every role, as Go's controllers: a member that diverges
/// shows in the checksums.
pub(crate) struct ShardMetrics {
    /// The latency of the writes of a leader, from the proposal to the answer.
    pub(crate) write_latency: LatencyHistogram,
    /// The latency of the appends of a follower.
    pub(crate) append_latency: LatencyHistogram,
    checksum: SyncGauge,
    wal_checksum: SyncGauge,
}

impl ShardMetrics {
    pub(crate) fn new(namespace: &str, shard: i64) -> Self {
        let labels = labels_for_shard(namespace, shard);
        ShardMetrics {
            write_latency: new_latency_histogram(
                "oxia_server_leader_write_latency",
                "Latency for write operations in the leader",
                &labels,
            ),
            append_latency: new_latency_histogram(
                "oxia_server_follower_write_latency",
                "Latency for write operations in the follower",
                &labels,
            ),
            checksum: new_sync_gauge(
                "oxia_dataserver_db_checksum_count",
                "The current DB checksum value",
                Unit::NONE,
                &labels,
            ),
            wal_checksum: new_sync_gauge(
                "oxia_dataserver_wal_checksum_count",
                "The current WAL checksum value",
                Unit::NONE,
                &labels,
            ),
        }
    }

    /// Records the checksum of the database once it applied a control request, and
    /// the CRC of the request's record in the log.
    pub(crate) fn record_checksums(&self, checksum: Checksum, entry_crc: u32) {
        self.checksum.record(i64::from(checksum.0));
        self.wal_checksum.record(i64::from(entry_crc));
    }
}
