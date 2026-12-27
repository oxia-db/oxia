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

//! What the parts of a shard on this server share.

use std::cell::RefCell;
use std::rc::Rc;
use std::time::{SystemTime, UNIX_EPOCH};

use oxia_async::CancellationToken;
use oxia_crc::Checksum;
use oxia_metrics::{
    LatencyHistogram, SyncGauge, Unit, labels_for_shard, new_latency_histogram, new_sync_gauge,
};
use roble::Fs;

use crate::DirectorConfig;
use crate::error::ShardError;
use crate::published::Published;

/// What the parts of a shard on this server share, whatever its role: its name, what it runs
/// with, its contexts, what it publishes and its metrics.
pub(crate) struct ShardEnv<F: Fs, R> {
    pub(crate) namespace: String,
    pub(crate) shard: i64,
    /// The configuration of its director.
    pub(crate) config: Rc<DirectorConfig<F, R>>,
    /// The context of the shard: the parent of those of its roles, cancelled as it
    /// closes.
    pub(crate) ctx: CancellationToken,
    /// The context of the streams of the clients, as the one of Go's leader controller, in that
    /// of the shard: the streams go on across the terms that this member leads. Once the shard
    /// follows another leader, [`end_streams`](Self::end_streams) has another take its place, for
    /// the streams of the next time that it leads.
    streams: RefCell<Rc<CancellationToken>>,
    /// What the clients see of the shard, which its role owns.
    pub(crate) published: Rc<Published<F, R>>,
    pub(crate) metrics: ShardMetrics,
}

impl<F: Fs, R> ShardEnv<F, R> {
    /// The environment of `shard` of `namespace`, in the context `ctx`, whose clients see
    /// `published`.
    pub(crate) fn new(
        ctx: CancellationToken,
        namespace: &str,
        shard: i64,
        config: Rc<DirectorConfig<F, R>>,
        published: Rc<Published<F, R>>,
    ) -> Self {
        let streams = RefCell::new(Rc::new(ctx.child_token()));
        ShardEnv {
            namespace: namespace.to_owned(),
            shard,
            config,
            ctx,
            streams,
            published,
            metrics: ShardMetrics::new(namespace, shard),
        }
    }

    /// The context of the streams that the clients open from now on. Each read takes it, so it is
    /// in an `Rc`: a token takes a lock to be cloned.
    pub(crate) fn streams(&self) -> Rc<CancellationToken> {
        Rc::clone(&self.streams.borrow())
    }

    /// Ends the streams that the clients opened: another member leads from now on.
    pub(crate) fn end_streams(&self) {
        let next = Rc::new(self.ctx.child_token());
        self.streams.replace(next).cancel();
    }

    /// Why a change whose context is cancelled waits for another server no longer: the shard
    /// closes, or no one wants the change any more.
    pub(crate) fn interrupted(&self) -> ShardError {
        if self.ctx.is_cancelled() {
            ShardError::Closed
        } else {
            ShardError::Cancelled
        }
    }

    pub(crate) fn now_millis(&self) -> u64 {
        let now = SystemTime::now().duration_since(UNIX_EPOCH);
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
    fn new(namespace: &str, shard: i64) -> Self {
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
