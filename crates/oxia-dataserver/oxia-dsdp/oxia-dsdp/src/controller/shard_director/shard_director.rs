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
use std::rc::{Rc, Weak};

use oxia_dsapi::assignment::ShardAssignmentsDispatcher;
use oxia_metrics::{Unit, UpDownCounter, new_up_down_counter};
use oxia_rt::Runtime;
use roble::Fs;
use tokio::sync::Mutex;

use super::shard_controller::{Controller, ShardController};
use super::{LeaderLookup, TableEntry};
use crate::controller::lead::leader_controller::LeaderController;
use crate::rpc::rpc_provider::ReplicationRpc;
use oxia_db::kvstore;
use oxia_wal as wal;

/// What the shards of a core share: the factories of their databases and of
/// their logs, on the core's runtime, and the calls of their leaders to their
/// followers.
#[derive(Debug)]
pub struct ShardDirector<F: Fs, R> {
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
        Rc::new(ShardDirector {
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
        })
    }

    /// The leaders of the core's shards, in the order of the shards, as Go's
    /// `GetAllLeaders`.
    pub fn all_leaders(&self) -> Vec<Rc<LeaderController<F, R>>> {
        self.leaders
            .borrow()
            .values()
            .filter_map(Weak::upgrade)
            .collect()
    }

    /// The shard `shard`, which the data server places on the core, and which
    /// leaves the table by `entry`.
    pub fn new_shard(
        self: &Rc<Self>,
        shard: i64,
        entry: Box<dyn TableEntry>,
    ) -> ShardController<F, R> {
        ShardController {
            director: Rc::clone(self),
            shard,
            entry: Cell::new(Some(entry)),
            controller: RefCell::new(Controller::None),
            lock: Mutex::new(()),
            closed: Cell::new(false),
            cleaned: Cell::new(false),
        }
    }
}

impl LeaderLookup for ShardAssignmentsDispatcher {
    fn leader(&self, shard: i64) -> Option<Vec<u8>> {
        ShardAssignmentsDispatcher::leader(self, shard)
    }
}
