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

//! The shards of a data slot, and what they share.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::Duration;

use fanwal::Buffer;
use oxia_async::CancellationToken;
use oxia_db::kvstore;
use oxia_metrics::{Unit, UpDownCounter, new_up_down_counter};
use oxia_rt::Runtime;
use roble::Fs;

use crate::checksum_scheduler::ChecksumScheduler;
use crate::error::ShardError;
use crate::rpc::ReplicationRpc;
use crate::wal::WalOptions;
use crate::{Shard, ShardDirector, ShardEnv, ShardMetrics};

/// The [`ShardDirector`] of a data slot, which owns it.
///
/// The tasks of the slot run one at a time, and none holds a borrow of the shards across a
/// wait.
#[derive(Debug)]
pub struct Director<F: Fs + 'static, R: ReplicationRpc + 'static> {
    shards: RefCell<BTreeMap<i64, Rc<Shard<F, R>>>>,
    removed: Cell<u64>,
    /// The context of the shards, cancelled as the server closes.
    ctx: CancellationToken,
    shared: Rc<Shared<F, R>>,
}

/// What the shards of a core share: the factories of their databases and of
/// their logs, the core's runtime, which runs their tasks, and the calls of their
/// leaders to their followers.
#[derive(Debug)]
pub(crate) struct Shared<F: Fs, R> {
    pub(crate) runtime: Runtime,
    pub(crate) kv_factory: Rc<kvstore::Factory<F>>,
    /// Where the logs are, and the data slot's cache of their entries.
    pub(crate) wal_options: WalOptions,
    pub(crate) wal_buffer: Buffer,
    pub(crate) rpc: Rc<R>,
    /// The leaders and the followers of the core's shards, which the cores add
    /// up, as Go's director counts those of the server.
    pub(crate) leaders_count: UpDownCounter,
    pub(crate) followers_count: UpDownCounter,
}

impl<F: Fs, R> Shared<F, R> {
    /// What the shards share whose tasks `runtime` runs, whose databases and logs the
    /// factories open, and whose leaders call their followers through `rpc`.
    pub(crate) fn new(
        runtime: Runtime,
        kv_factory: Rc<kvstore::Factory<F>>,
        wal_options: WalOptions,
        wal_buffer: Buffer,
        rpc: Rc<R>,
    ) -> Self {
        let counter = |name, description| new_up_down_counter(name, description, Unit::NONE, &[]);
        Shared {
            runtime,
            kv_factory,
            wal_options,
            wal_buffer,
            rpc,
            leaders_count: counter(
                "oxia_server_leaders_count",
                "The number of leader controller in a dataserver",
            ),
            followers_count: counter(
                "oxia_server_followers_count",
                "The number of follower controller in a dataserver",
            ),
        }
    }

    /// The environment of `shard` of `namespace`, in the context `ctx`.
    pub(crate) fn shard_env(
        &self,
        namespace: &str,
        shard: i64,
        ctx: CancellationToken,
    ) -> ShardEnv<F, R> {
        ShardEnv {
            namespace: namespace.to_owned(),
            shard,
            runtime: self.runtime.clone(),
            kv_factory: Rc::clone(&self.kv_factory),
            wal_options: self.wal_options.clone(),
            wal_buffer: self.wal_buffer.clone(),
            rpc: Rc::clone(&self.rpc),
            ctx,
            metrics: ShardMetrics::new(namespace, shard),
        }
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Director<F, R> {
    /// The director of the shards of a core, whose databases and logs the
    /// factories open, whose tasks `runtime` runs, and whose leaders call their
    /// followers through `rpc`.
    pub fn new(
        runtime: Runtime,
        kv_factory: Rc<kvstore::Factory<F>>,
        wal_options: WalOptions,
        wal_buffer: Buffer,
        rpc: Rc<R>,
    ) -> Rc<Self> {
        let shared = Shared::new(runtime, kv_factory, wal_options, wal_buffer, rpc);
        Rc::new(Director {
            shards: RefCell::default(),
            removed: Cell::new(0),
            ctx: CancellationToken::new(),
            shared: Rc::new(shared),
        })
    }

    /// Records, every `interval`, the checksum of the database of each shard that leads and
    /// whose database has the feature, until the director is gone, as Go's
    /// `ChecksumScheduler`.
    pub fn schedule_checksums(self: &Rc<Self>, interval: Duration) {
        let scheduler = ChecksumScheduler::new(interval, self);
        self.shared.runtime.spawn(scheduler.run()).detach();
    }

    /// Has the leaders of the core record the checksums of their databases.
    pub(crate) fn record_checksums(&self) {
        for shard in self.shards.borrow().values() {
            let shard = Rc::clone(shard);
            let record = async move { shard.record_checksum().await };
            self.shared.runtime.spawn(record).detach();
        }
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> ShardDirector for Director<F, R> {
    type Fs = F;
    type Rpc = R;

    fn get(&self, id: i64) -> Option<Rc<Shard<F, R>>> {
        self.shards.borrow().get(&id).cloned()
    }

    fn create(&self, id: i64) -> Result<Rc<Shard<F, R>>, ShardError> {
        if self.is_closed() {
            return Err(ShardError::Closed);
        }
        let mut shards = self.shards.borrow_mut();
        let shard = shards.entry(id).or_insert_with(|| {
            let shared = Rc::clone(&self.shared);
            Rc::new(Shard::new(id, shared, self.ctx.child_token()))
        });
        Ok(Rc::clone(shard))
    }

    fn remove(&self, id: i64) {
        self.shards.borrow_mut().remove(&id);
        self.removed.set(self.removed.get() + 1);
    }

    fn removed(&self) -> u64 {
        self.removed.get()
    }

    fn is_closed(&self) -> bool {
        self.ctx.is_cancelled()
    }

    async fn close(&self) {
        self.ctx.cancel();
        let shards: Vec<_> = self.shards.borrow().values().cloned().collect();
        for shard in shards {
            // It logs why, and is closed all the same
            let _ = shard.close().await;
        }
        self.shared.rpc.close().await;
    }
}

#[cfg(any(test, feature = "test-util"))]
#[allow(
    missing_docs,
    missing_debug_implementations,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::must_use_candidate,
    clippy::return_self_not_must_use,
    clippy::new_without_default
)]
#[cfg_attr(
    not(test),
    allow(dead_code, unused_imports, clippy::all, clippy::pedantic)
)]
#[path = "../test/director/director/mod.rs"]
pub mod tests;
