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

//! A shard on this server: what everyone holds of it.

#[cfg(any(test, feature = "test-util"))]
use std::cell::RefCell;
use std::fmt;
use std::rc::Rc;

use oxia_async::{CancellationToken, Tasks};
#[cfg(any(test, feature = "test-util"))]
use oxia_db::WeakDbReader;
use oxia_metrics::{
    LatencyHistogram, SyncGauge, Unit, labels_for_shard, new_latency_histogram, new_sync_gauge,
};
use roble::Fs;

use crate::DirectorConfig;
use crate::error::ShardError;
#[cfg(any(test, feature = "test-util"))]
use crate::log::LogReader;

/// A shard of a data slot, on this server, beside its other members on theirs.
///
/// This is a handle, whose clones are the same shard: the parts of its state have one.
pub struct Shard<F: Fs, R> {
    pub(crate) inner: Rc<ShardInner<F, R>>,
}

/// What a shard has.
pub(crate) struct ShardInner<F: Fs, R> {
    pub(crate) id: i64,
    /// The one of the call that made it, where its files are.
    pub(crate) namespace: String,
    /// The configuration of its director.
    pub(crate) config: Rc<DirectorConfig<F, R>>,
    /// The changes that run, and the close. The context is a child of the director's, and the parent of
    /// those of the parts: once it is cancelled, the shard is closed, or closes. It answers no call from then on:
    /// another member may lead it since, and what this one has is then old.
    pub(crate) tasks: Tasks,
    /// The latency of the writes of a leader, from the proposal to the answer.
    pub(crate) write_latency: LatencyHistogram,
    /// The latency of the appends of a follower.
    pub(crate) append_latency: LatencyHistogram,
    /// The checksum of the database, once it applied a control request. In every state, as Go's
    /// controllers: a member that diverges shows in it.
    pub(crate) checksum: SyncGauge,
    /// The CRC of the record of that request in the log.
    pub(crate) wal_checksum: SyncGauge,
    /// The database and the log since the files opened last, for the tests, which look at them in any
    /// state.
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) files: RefCell<Option<(WeakDbReader<F>, LogReader)>>,
}

impl<F: Fs, R> Clone for Shard<F, R> {
    fn clone(&self) -> Self {
        let inner = Rc::clone(&self.inner);
        Shard { inner }
    }
}

impl<F: Fs, R> fmt::Debug for Shard<F, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Shard")
            .field("id", &self.inner.id)
            .finish_non_exhaustive()
    }
}

impl<F: Fs, R> Shard<F, R> {
    /// The shard `id` of `namespace`, of the director of `config`, which no call opened yet. `ctx`
    /// is its context, whose parent ends it.
    pub(crate) fn new(
        ctx: CancellationToken,
        id: i64,
        namespace: &str,
        config: Rc<DirectorConfig<F, R>>,
    ) -> Self {
        let labels = labels_for_shard(namespace, id);
        let latency = |name, description| new_latency_histogram(name, description, &labels);
        let gauge = |name, description| new_sync_gauge(name, description, Unit::NONE, &labels);
        let tasks = Tasks::new(ctx);
        let inner = ShardInner {
            id,
            namespace: namespace.to_owned(),
            config,
            write_latency: latency(
                "oxia_server_leader_write_latency",
                "Latency for write operations in the leader",
            ),
            append_latency: latency(
                "oxia_server_follower_write_latency",
                "Latency for write operations in the follower",
            ),
            checksum: gauge(
                "oxia_dataserver_db_checksum_count",
                "The current DB checksum value",
            ),
            wal_checksum: gauge(
                "oxia_dataserver_wal_checksum_count",
                "The current WAL checksum value",
            ),
            tasks,
            #[cfg(any(test, feature = "test-util"))]
            files: RefCell::default(),
        };
        Shard {
            inner: Rc::new(inner),
        }
    }

    /// Why a change whose context is cancelled waits for another server no longer: the shard
    /// closes, or no one wants the change any more.
    pub(crate) fn interrupted(&self) -> ShardError {
        if self.inner.tasks.is_closing() {
            ShardError::Closed
        } else {
            ShardError::Cancelled
        }
    }
}

#[cfg(test)]
#[path = "test/shard/mod.rs"]
mod tests;
