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

//! What never changes for a shard on this server.

use std::fmt;
use std::rc::Rc;
use std::time::UNIX_EPOCH;

use fanwal::Buffer;
use oxia_async::CancellationToken;
use oxia_checksum::Checksum;
use oxia_db::kvstore;
use oxia_metrics::{
    LatencyHistogram, SyncGauge, Unit, labels_for_shard, new_latency_histogram, new_sync_gauge,
};
use oxia_rt::Runtime;
use roble::Fs;

use crate::wal::WalOptions;

/// What never changes for a shard on this server, which its parts share: its name,
/// its core's runtime, where its files are, the calls to the other members, its
/// context and its metrics.
pub(crate) struct ShardEnv<F: Fs, R> {
    pub(crate) namespace: String,
    pub(crate) shard: i64,
    pub(crate) runtime: Runtime,
    pub(crate) kv_factory: Rc<kvstore::Factory<F>>,
    pub(crate) wal_options: WalOptions,
    pub(crate) wal_buffer: Buffer,
    pub(crate) rpc: Rc<R>,
    /// The context of the shard: the parent of those of its roles, cancelled as it
    /// closes.
    pub(crate) ctx: CancellationToken,
    pub(crate) metrics: ShardMetrics,
}

impl<F: Fs, R> fmt::Debug for ShardEnv<F, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShardEnv")
            .field("namespace", &self.namespace)
            .field("shard", &self.shard)
            .finish_non_exhaustive()
    }
}

impl<F: Fs, R> ShardEnv<F, R> {
    pub(crate) fn now_millis(&self) -> u64 {
        let now = self.runtime.system_time().duration_since(UNIX_EPOCH);
        now.map_or(0, |now| now.as_millis() as u64)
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
