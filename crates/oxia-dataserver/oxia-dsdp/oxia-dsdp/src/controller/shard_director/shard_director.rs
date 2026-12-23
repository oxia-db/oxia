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
use std::rc::{Rc, Weak};

use oxia_dsapi::assignment::ShardAssignmentsDispatcher;
use oxia_error::ProtocolError;
use oxia_metrics::{Unit, UpDownCounter, new_up_down_counter};
use oxia_rt::Runtime;
use roble::Fs;

use super::shard_controller::ShardController;
use super::{LeaderLookup, TableEntry};
use crate::controller::lead::leader_controller::LeaderController;
use crate::rpc::rpc_provider::ReplicationRpc;
use oxia_db::kvstore;
use oxia_wal as wal;

#[cfg(test)]
#[path = "../../test/controller/shard_director/shard_director.rs"]
mod tests;

/// The shards of a core, by their id, as Go's director keeps those of the
/// server.
///
/// The core owns it. Its tasks run one at a time, and none holds a borrow of
/// the shards across a wait.
#[derive(Debug)]
pub struct ShardDirector<F: Fs + 'static, R: ReplicationRpc + 'static> {
    /// Without those of [`new_shard`](Self::new_shard), which the data server
    /// keeps.
    shards: RefCell<BTreeMap<i64, Rc<ShardController<F, R>>>>,
    deleted: Cell<u64>,
    /// Whether the server closes: the director makes no more shards.
    closed: Cell<bool>,
    pub(super) shared: Rc<Shared<F, R>>,
}

/// What the shards of a core share: the factories of their databases and of
/// their logs, on the core's runtime, and the calls of their leaders to their
/// followers.
#[derive(Debug)]
pub(super) struct Shared<F: Fs, R> {
    pub(super) runtime: Runtime,
    pub(super) kv_factory: Rc<kvstore::Factory<F>>,
    pub(super) wal_factory: wal::Factory<F>,
    pub(super) rpc: Rc<R>,
    pub(super) assignments: Rc<dyn LeaderLookup>,
    /// The leaders of the core's shards, by shard, as Go's director's
    /// `leaders`: each shard's slot keeps its own entry.
    pub(super) leaders: RefCell<BTreeMap<i64, Weak<LeaderController<F, R>>>>,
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
            leaders: RefCell::default(),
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

    /// What the leaders call their followers through.
    pub fn rpc(&self) -> &R {
        &self.shared.rpc
    }

    /// The shard `shard`, if the director keeps it.
    pub fn get(&self, shard: i64) -> Option<Rc<ShardController<F, R>>> {
        self.shards.borrow().get(&shard).cloned()
    }

    /// The shard `shard`, which the core runs: made now, if the director
    /// doesn't keep it yet. It opens its log and its database itself, as its
    /// calls ask. None once the server closes.
    pub fn get_or_create(&self, shard: i64) -> Option<Rc<ShardController<F, R>>> {
        if self.closed.get() {
            return None;
        }
        let mut shards = self.shards.borrow_mut();
        let controller = shards.entry(shard).or_insert_with(|| {
            let shared = Rc::clone(&self.shared);
            Rc::new(ShardController::new(shared, shard, None))
        });
        Some(Rc::clone(controller))
    }

    /// The shard `shard`, for a call that opens it: the core of the call made
    /// it before, and another call may have deleted it since.
    ///
    /// # Errors
    ///
    /// [`ProtocolError::ResourceUnavailable`] without it, which the caller
    /// tries again.
    pub fn opened(&self, shard: i64) -> Result<Rc<ShardController<F, R>>, ProtocolError> {
        self.get(shard).ok_or(ProtocolError::ResourceUnavailable)
    }

    /// The leader of `shard`, as Go's `GetLeader`.
    ///
    /// # Errors
    ///
    /// [`ProtocolError::ResourceUnavailable`] once the server closes, and
    /// [`ProtocolError::NodeIsNotLeader`] if the core doesn't lead the shard.
    pub fn leader(&self, shard: i64) -> Result<Rc<LeaderController<F, R>>, ProtocolError> {
        match self.get(shard) {
            Some(controller) => controller.leader(),
            None if self.closed.get() => Err(ProtocolError::ResourceUnavailable),
            None => Err(ProtocolError::NodeIsNotLeader),
        }
    }

    /// Forgets `shard`, once it is
    /// [deleted](ShardController::delete_shard).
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
    /// `Close`. The director makes none after.
    pub async fn close(&self) {
        self.closed.set(true);
        for shard in self.shards.take().into_values() {
            shard.close_controller().await;
        }
    }

    /// The leaders of the core's shards, in the order of the shards, as Go's
    /// `GetAllLeaders`.
    pub fn all_leaders(&self) -> Vec<Rc<LeaderController<F, R>>> {
        self.shared
            .leaders
            .borrow()
            .values()
            .filter_map(Weak::upgrade)
            .collect()
    }

    /// The shard `shard`, which the data server places on the core and keeps
    /// in its own table, which the shard leaves by `entry`.
    pub fn new_shard(&self, shard: i64, entry: Box<dyn TableEntry>) -> ShardController<F, R> {
        ShardController::new(Rc::clone(&self.shared), shard, Some(entry))
    }
}

impl LeaderLookup for ShardAssignmentsDispatcher {
    fn leader(&self, shard: i64) -> Option<Vec<u8>> {
        ShardAssignmentsDispatcher::leader(self, shard)
    }
}
