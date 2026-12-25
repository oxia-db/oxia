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

//! The shards of a core, and what they share.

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

use super::Gate;
use crate::checksum_scheduler::ChecksumScheduler;
use crate::error::ShardError;
use crate::rpc::ReplicationRpc;
use crate::shard::term::Role;
use crate::shard::{ShardEnv, ShardMetrics};
use crate::wal::WalOptions;

/// The shards of a core, by their id, as Go's director keeps those of the server. Every
/// call to a shard goes through it.
///
/// The calls of the coordinator and of the leaders of other servers open a shard, as Go's
/// `GetOrCreateLeader` and `GetOrCreateFollower` do, and move it from one role to the next,
/// one at a time. Each of them must run to its end: dropped halfway, it takes the shard with
/// it, until another one opens it. The calls of the clients go to the leader, together, once
/// the change that is under way ends.
///
/// The core owns it. Its tasks run one at a time, and none holds a borrow of the shards
/// across a wait.
#[derive(Debug)]
pub struct ShardDirector<F: Fs + 'static, R: ReplicationRpc + 'static> {
    shards: RefCell<BTreeMap<i64, Rc<Gate<F, R>>>>,
    deleted: Cell<u64>,
    /// Whether the server closes: the director makes no more shards.
    closed: Cell<bool>,
    /// The context of the shards.
    ctx: CancellationToken,
    pub(super) shared: Rc<Shared<F, R>>,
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

impl<F: Fs + 'static, R: ReplicationRpc + 'static> ShardDirector<F, R> {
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
        Rc::new(ShardDirector {
            shards: RefCell::default(),
            deleted: Cell::new(0),
            closed: Cell::new(false),
            ctx: CancellationToken::new(),
            shared: Rc::new(shared),
        })
    }

    /// What the leaders call their followers through.
    pub fn rpc(&self) -> &R {
        &self.shared.rpc
    }

    /// Whether the core runs `shard`.
    pub fn contains(&self, shard: i64) -> bool {
        self.shards.borrow().contains_key(&shard)
    }

    /// Has the core run `shard`, if it doesn't yet. The calls to the shard open its log and
    /// its database.
    ///
    /// # Errors
    ///
    /// [`ShardError::Closed`] once the server closes.
    pub fn create(&self, shard: i64) -> Result<(), ShardError> {
        if self.closed.get() {
            return Err(ShardError::Closed);
        }
        let mut shards = self.shards.borrow_mut();
        shards.entry(shard).or_insert_with(|| {
            let shared = Rc::clone(&self.shared);
            Rc::new(Gate::new(shared, shard, self.ctx.child_token()))
        });
        Ok(())
    }

    /// The gate of `shard`. Without it, the error is `missing`, or [`ShardError::Closed`]
    /// once the server closes.
    pub(super) fn gate(
        &self,
        shard: i64,
        missing: ShardError,
    ) -> Result<Rc<Gate<F, R>>, ShardError> {
        match self.shards.borrow().get(&shard) {
            Some(gate) => Ok(Rc::clone(gate)),
            None if self.closed.get() => Err(ShardError::Closed),
            None => Err(missing),
        }
    }

    /// The gate of `shard`, for a call to its leader, as Go's `GetLeader`.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`] if the core doesn't run the shard, and
    /// [`ShardError::Closed`] once the server closes.
    pub(super) fn leader_gate(&self, shard: i64) -> Result<Rc<Gate<F, R>>, ShardError> {
        let role = Role::NotMember;
        self.gate(shard, ShardError::NotLeader { role })
    }

    /// Forgets `shard`, once it is [deleted](Self::delete).
    pub fn remove(&self, shard: i64) {
        self.shards.borrow_mut().remove(&shard);
        self.deleted.set(self.deleted.get() + 1);
    }

    /// How many times a shard was [removed](Self::remove). If it changed while
    /// a task waited to learn that a shard is on this core, the shard may have
    /// left since.
    pub fn deleted(&self) -> u64 {
        self.deleted.get()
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
        for gate in self.shards.borrow().values() {
            let gate = Rc::clone(gate);
            let record = async move { gate.record_checksum().await };
            self.shared.runtime.spawn(record).detach();
        }
    }

    /// Closes the shards, one at a time, in the order of their ids, as Go's
    /// `Close`. The director makes none after. A shard that fails to close is logged, and
    /// is closed all the same.
    pub async fn close(&self) {
        self.closed.set(true);
        self.ctx.cancel();
        for gate in self.shards.take().into_values() {
            let _ = gate.close().await;
        }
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
#[path = "../../test/shard/director/director/mod.rs"]
pub mod tests;
