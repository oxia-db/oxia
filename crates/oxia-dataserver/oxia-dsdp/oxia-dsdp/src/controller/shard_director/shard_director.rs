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

//! What the shards of a core share, and the making of each shard's slot.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::rc::Rc;

use oxia_error::ProtocolError;
use oxia_metrics::{Unit, UpDownCounter, new_up_down_counter};
use oxia_rt::Runtime;
use roble::Fs;

use super::LeaderLookup;
use super::shard_controller::ShardController;
use crate::controller::lead::leader_controller::LeaderController;
use crate::rpc::rpc_provider::ReplicationRpc;
use oxia_db::kvstore;
use oxia_wal as wal;

/// The shards that a data slot runs, by their id, as Go's director keeps its
/// controllers.
///
/// The slot owns it. Its tasks run one at a time, and none holds a borrow of
/// it across a wait.
#[derive(Debug)]
pub struct ShardDirector<F: Fs + 'static, R: ReplicationRpc + 'static> {
    shards: RefCell<BTreeMap<i64, Rc<ShardController<F, R>>>>,
    /// How many shards the slot has deleted: an answer of the ctl slot
    /// that says that a shard is here is old if one was deleted since the
    /// question.
    deleted: Cell<u64>,
    /// Whether the server closes: the slot makes no more shards.
    closed: Cell<bool>,
    pub(super) shared: Rc<Shared<F, R>>,
}

/// What the shards of a slot share: the factories of their databases and of
/// their logs, on the slot's runtime, and the calls of their leaders to their
/// followers.
#[derive(Debug)]
pub(super) struct Shared<F: Fs, R> {
    pub(super) runtime: Runtime,
    pub(super) kv_factory: Rc<kvstore::Factory<F>>,
    pub(super) wal_factory: wal::Factory<F>,
    pub(super) rpc: Rc<R>,
    pub(super) assignments: Rc<dyn LeaderLookup>,
    /// The leaders and the followers of the core's shards, which the cores add
    /// up, as Go's director counts those of the server.
    pub(super) leaders_count: UpDownCounter,
    pub(super) followers_count: UpDownCounter,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> ShardDirector<F, R> {
    /// The director of the shards of a core, whose databases and logs the
    /// factories open, on `runtime`, and whose leaders call their followers
    /// through `rpc`. The public calls that reach a shard it doesn't lead get
    /// the leader that `assignments` name, as Go's `resolveLeader`.
    pub fn new(
        runtime: Runtime,
        kv_factory: Rc<kvstore::Factory<F>>,
        wal_factory: wal::Factory<F>,
        rpc: Rc<R>,
        assignments: Rc<dyn LeaderLookup>,
    ) -> Rc<Self> {
        let shared = Shared {
            runtime,
            kv_factory,
            wal_factory,
            rpc,
            assignments,
            leaders_count: new_up_down_counter(
                "oxia_server_leaders_count",
                "The number of leader controller in a dataserver",
                Unit::NONE,
                &[],
            ),
            followers_count: new_up_down_counter(
                "oxia_server_followers_count",
                "The number of follower controller in a dataserver",
                Unit::NONE,
                &[],
            ),
        };
        Rc::new(ShardDirector {
            shards: RefCell::default(),
            deleted: Cell::new(0),
            closed: Cell::new(false),
            shared: Rc::new(shared),
        })
    }

    /// The runtime of the slot.
    pub fn runtime(&self) -> &Runtime {
        &self.shared.runtime
    }

    /// What the leaders call their followers through.
    pub fn rpc(&self) -> &R {
        &self.shared.rpc
    }

    /// The shard `shard`, if the slot runs it.
    pub fn get(&self, shard: i64) -> Option<Rc<ShardController<F, R>>> {
        self.shards.borrow().get(&shard).cloned()
    }

    /// The shard `shard`, which the ctl slot assigned to the slot: made
    /// now, if the slot doesn't run it. It opens its log and its database
    /// itself, as its calls ask. None once the server closes.
    pub fn get_or_create(&self, shard: i64) -> Option<Rc<ShardController<F, R>>> {
        if self.closed.get() {
            return None;
        }
        let mut shards = self.shards.borrow_mut();
        let controller = shards
            .entry(shard)
            .or_insert_with(|| Rc::new(ShardController::new(Rc::clone(&self.shared), shard)));
        Some(Rc::clone(controller))
    }

    /// The leader of `shard`, as Go's `GetLeader`.
    ///
    /// # Errors
    ///
    /// [`ProtocolError::ResourceUnavailable`] once the server closes, and
    /// [`ProtocolError::NodeIsNotLeader`] if the slot doesn't lead the shard.
    pub fn leader(&self, shard: i64) -> Result<Rc<LeaderController<F, R>>, ProtocolError> {
        match self.get(shard) {
            Some(controller) => controller.leader(),
            None if self.closed.get() => Err(ProtocolError::ResourceUnavailable),
            None => Err(ProtocolError::NodeIsNotLeader),
        }
    }

    /// The shard `shard`, which a call opens: the slot of the call has it, unless
    /// another call has deleted it since.
    ///
    /// # Errors
    ///
    /// [`ProtocolError::ResourceUnavailable`] without it, which the caller
    /// tries again.
    pub fn opened(&self, shard: i64) -> Result<Rc<ShardController<F, R>>, ProtocolError> {
        self.get(shard).ok_or(ProtocolError::ResourceUnavailable)
    }

    /// Where the clients find the leader of a shard that the slot doesn't lead.
    pub fn assignments(&self) -> &dyn LeaderLookup {
        &*self.shared.assignments
    }

    /// Forgets `shard`, which was deleted.
    pub fn remove(&self, shard: i64) {
        self.shards.borrow_mut().remove(&shard);
        self.deleted.set(self.deleted.get() + 1);
    }

    /// How many shards the slot has deleted.
    pub fn deleted(&self) -> u64 {
        self.deleted.get()
    }

    /// The leaders of the slot's shards, in the order of the shards, as Go's
    /// `GetAllLeaders`.
    pub fn all_leaders(&self) -> Vec<Rc<LeaderController<F, R>>> {
        let shards = self.shards.borrow();
        shards
            .values()
            .filter_map(|shard| shard.leader().ok())
            .collect()
    }

    /// Closes the shards, one at a time, in the order of their ids, as Go's
    /// `Close`. The slot makes none after.
    pub async fn close(&self) {
        self.closed.set(true);
        for shard in self.shards.take().into_values() {
            shard.close_controller().await;
        }
    }
}
