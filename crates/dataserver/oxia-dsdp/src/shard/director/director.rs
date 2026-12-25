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

use fanwal::Buffer;
use oxia_async::CancellationToken;
use oxia_db::kvstore;
use oxia_dsapi::assignment::ShardAssignmentsDispatcher;
use oxia_metrics::{Unit, UpDownCounter, new_up_down_counter};
use oxia_rt::Runtime;
use roble::Fs;

use super::LeaderLookup;
use crate::error::ShardError;
use crate::rpc::rpc_provider::ReplicationRpc;
use crate::shard::term::Role;
use crate::shard::{ShardEnv, ShardHandle, ShardMetrics};
use crate::wal::WalOptions;

/// The shards of a core, by their id, as Go's director keeps those of the
/// server.
///
/// The core owns it. Its tasks run one at a time, and none holds a borrow of
/// the shards across a wait.
#[derive(Debug)]
pub struct ShardDirector<F: Fs + 'static, R: ReplicationRpc + 'static> {
    shards: RefCell<BTreeMap<i64, Rc<ShardHandle<F, R>>>>,
    deleted: Cell<u64>,
    /// Whether the server closes: the director makes no more shards.
    closed: Cell<bool>,
    /// The context of the shards.
    ctx: CancellationToken,
    shared: Rc<Shared<F, R>>,
    assignments: Rc<dyn LeaderLookup>,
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
    /// followers through `rpc`. The public calls that reach a shard it doesn't lead
    /// get the leader that `assignments` name, as Go's `resolveLeader`.
    pub fn new(
        runtime: Runtime,
        kv_factory: Rc<kvstore::Factory<F>>,
        wal_options: WalOptions,
        wal_buffer: Buffer,
        rpc: Rc<R>,
        assignments: Rc<dyn LeaderLookup>,
    ) -> Rc<Self> {
        let shared = Shared::new(runtime, kv_factory, wal_options, wal_buffer, rpc);
        Rc::new(ShardDirector {
            shards: RefCell::default(),
            deleted: Cell::new(0),
            closed: Cell::new(false),
            ctx: CancellationToken::new(),
            shared: Rc::new(shared),
            assignments,
        })
    }

    /// What runs the tasks of the shards.
    pub(crate) fn runtime(&self) -> &Runtime {
        &self.shared.runtime
    }

    /// What the leaders call their followers through.
    pub fn rpc(&self) -> &R {
        &self.shared.rpc
    }

    /// Where the clients find the leader of a shard that the core doesn't lead.
    pub fn assignments(&self) -> &dyn LeaderLookup {
        &*self.assignments
    }

    /// The shard `shard`, if the director keeps it.
    pub fn get(&self, shard: i64) -> Option<Rc<ShardHandle<F, R>>> {
        self.shards.borrow().get(&shard).cloned()
    }

    /// The shard `shard`, which the core runs: made now, if the director
    /// doesn't keep it yet. It opens its log and its database itself, as its
    /// calls ask. None once the server closes.
    pub fn get_or_create(&self, shard: i64) -> Option<Rc<ShardHandle<F, R>>> {
        if self.closed.get() {
            return None;
        }
        let mut shards = self.shards.borrow_mut();
        let handle = shards.entry(shard).or_insert_with(|| {
            let shared = Rc::clone(&self.shared);
            Rc::new(ShardHandle::new(shared, shard, self.ctx.child_token()))
        });
        Some(Rc::clone(handle))
    }

    /// The shard `shard`, for a call that opens it: the core of the call made
    /// it before, and another call may have deleted it since.
    ///
    /// # Errors
    ///
    /// [`ShardError::Closed`] without it, which the caller tries again.
    pub fn opened(&self, shard: i64) -> Result<Rc<ShardHandle<F, R>>, ShardError> {
        self.get(shard).ok_or(ShardError::Closed)
    }

    /// The shard `shard`, for a call to its leader, as Go's `GetLeader`.
    ///
    /// # Errors
    ///
    /// [`ShardError::Closed`] once the server closes, and
    /// [`ShardError::NotLeader`] if the core doesn't have the shard.
    pub fn leader(&self, shard: i64) -> Result<Rc<ShardHandle<F, R>>, ShardError> {
        let role = Role::NotMember;
        match self.get(shard) {
            Some(handle) => Ok(handle),
            None if self.closed.get() => Err(ShardError::Closed),
            None => Err(ShardError::NotLeader { role }),
        }
    }

    /// Forgets `shard`, once it is [deleted](ShardHandle::delete).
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

    /// Closes the shards, one at a time, in the order of their ids, as Go's
    /// `Close`. The director makes none after. A shard that fails to close is logged, and
    /// is closed all the same.
    pub async fn close(&self) {
        self.closed.set(true);
        self.ctx.cancel();
        for shard in self.shards.take().into_values() {
            let _ = shard.close().await;
        }
    }

    /// The shards of the core, in the order of their ids.
    pub fn all_shards(&self) -> Vec<Rc<ShardHandle<F, R>>> {
        self.shards.borrow().values().cloned().collect()
    }
}

impl LeaderLookup for ShardAssignmentsDispatcher {
    fn leader(&self, shard: i64) -> Option<Vec<u8>> {
        ShardAssignmentsDispatcher::leader(self, shard)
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
