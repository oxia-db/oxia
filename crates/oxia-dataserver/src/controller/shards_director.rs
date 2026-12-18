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

//! The controllers of the shards of a data server, from
//! `shards_director.go`.
//!
//! The router keeps the table of the shards and their cores
//! ([`Shards`](crate::router::shards::Shards)), which is the map of Go's
//! director. What is left of the director is each shard's own slot: the
//! controller that serves it, a leader or a follower, which the coordinator's
//! calls create and switch, as Go's `GetOrCreateLeader` and
//! `GetOrCreateFollower` do, one at a time, as Go's director's lock has them.

use std::cell::{Cell, RefCell};
use std::rc::Rc;

use oxia_common::compare::Encoder;
use oxia_common::constant::ProtocolError;
use oxia_proto::replication::{KeySortingType, NewTermOptionsView};
use oxia_runtime::Runtime;
use roble::Fs;
use tokio::sync::Mutex;

use crate::controller::lead::leader_controller::{LeaderController, LeaderError};
use crate::db::kvstore;
use crate::router::shards::{Entry, Shard};
use crate::router::stream::ShardEnd;
use crate::rpc::rpc_provider::ReplicationRpc;
use crate::{internal_rpc_server, public_rpc_server, wal};

/// What the shards of a core share: the factories of their databases and of
/// their logs, on the core's runtime, and the calls of their leaders to their
/// followers.
#[derive(Debug)]
pub struct ShardsDirector<F: Fs, R> {
    runtime: Runtime,
    kv_factory: kvstore::Factory<F>,
    wal_factory: wal::Factory<F>,
    rpc: Rc<R>,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> ShardsDirector<F, R> {
    /// The director of the shards of a core, whose databases and logs the
    /// factories open, on `runtime`, and whose leaders call their followers
    /// through `rpc`.
    pub fn new(
        runtime: Runtime,
        kv_factory: kvstore::Factory<F>,
        wal_factory: wal::Factory<F>,
        rpc: Rc<R>,
    ) -> Rc<Self> {
        Rc::new(ShardsDirector {
            runtime,
            kv_factory,
            wal_factory,
            rpc,
        })
    }

    /// The shard `shard`, which the router places on the core, and which
    /// leaves the table by `entry`.
    pub fn new_shard(
        self: &Rc<Self>,
        shard: i64,
        entry: Entry<ShardDirector<F, R>>,
    ) -> ShardDirector<F, R> {
        ShardDirector {
            director: Rc::clone(self),
            shard,
            entry: Cell::new(Some(entry)),
            controller: RefCell::new(Controller::None),
            lock: Mutex::new(()),
            closed: Cell::new(false),
        }
    }
}

/// A shard of the server, and the controller that serves it.
pub struct ShardDirector<F: Fs + 'static, R: ReplicationRpc + 'static> {
    director: Rc<ShardsDirector<F, R>>,
    shard: i64,
    /// What the shard leaves the table by, once it is deleted.
    entry: Cell<Option<Entry<ShardDirector<F, R>>>>,
    controller: RefCell<Controller<F, R>>,
    /// The turn of the changes of the controller, as Go's director's lock.
    lock: Mutex<()>,
    /// Whether the server shut down: the shard refuses every call.
    closed: Cell<bool>,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> std::fmt::Debug for ShardDirector<F, R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShardDirector")
            .field("shard", &self.shard)
            .field("closed", &self.closed.get())
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
enum Controller<F: Fs + 'static, R: ReplicationRpc + 'static> {
    None,
    Leader(Rc<LeaderController<F, R>>),
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> ShardDirector<F, R> {
    /// The id of the shard.
    pub fn shard(&self) -> i64 {
        self.shard
    }

    /// The runtime of the shard's core.
    pub fn runtime(&self) -> &Runtime {
        &self.director.runtime
    }

    /// The leader of the shard, as Go's `GetLeader`.
    ///
    /// # Errors
    ///
    /// [`ProtocolError::ResourceUnavailable`] once the server shut down, and
    /// [`ProtocolError::NodeIsNotLeader`] if the shard has no leader.
    pub fn get_leader(&self) -> Result<Rc<LeaderController<F, R>>, ProtocolError> {
        if self.closed.get() {
            return Err(ProtocolError::ResourceUnavailable);
        }
        match &*self.controller.borrow() {
            Controller::Leader(leader) => Ok(Rc::clone(leader)),
            Controller::None => Err(ProtocolError::NodeIsNotLeader),
        }
    }

    /// The leader of the shard, which it opens if it has none, as Go's
    /// `GetOrCreateLeader`, with the database's key sorting of `options`.
    ///
    /// # Errors
    ///
    /// [`DirectorError::Closed`] once the server shut down, and those of
    /// [`LeaderController::open`].
    pub async fn get_or_create_leader(
        &self,
        namespace: &str,
        options: Option<&NewTermOptionsView<'_>>,
    ) -> Result<Rc<LeaderController<F, R>>, DirectorError> {
        let _lock = self.lock.lock().await;
        if self.closed.get() {
            return Err(DirectorError::Closed);
        }
        if let Controller::Leader(leader) = &*self.controller.borrow() {
            return Ok(Rc::clone(leader));
        }
        let key_sorting = options.and_then(|options| key_sorting(options));
        let leader = LeaderController::open(
            &self.director.kv_factory,
            &self.director.wal_factory,
            self.director.runtime.clone(),
            Rc::clone(&self.director.rpc),
            namespace,
            self.shard,
            key_sorting,
        )
        .await?;
        let leader = Rc::new(leader);
        *self.controller.borrow_mut() = Controller::Leader(Rc::clone(&leader));
        Ok(leader)
    }

    /// Closes the shard, as Go's director closes its controllers.
    async fn close_controller(&self) {
        let _lock = self.lock.lock().await;
        self.closed.set(true);
        let controller = std::mem::replace(&mut *self.controller.borrow_mut(), Controller::None);
        if let Controller::Leader(leader) = controller
            && let Err(error) = leader.close().await
        {
            tracing::warn!(shard = self.shard, %error, "Failed to close the leader controller");
        }
        drop(self.entry.take());
    }
}

/// The encoder of the key sorting of a new term, or none for the store's own.
fn key_sorting(options: &NewTermOptionsView<'_>) -> Option<Encoder> {
    match options.key_sorting.as_known() {
        Some(KeySortingType::NATURAL) => Some(Encoder::Natural),
        Some(KeySortingType::HIERARCHICAL) => Some(Encoder::Hierarchical),
        _ => None,
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Shard for ShardDirector<F, R> {
    fn open(self: Rc<Self>, stream: ShardEnd) {
        let runtime = self.director.runtime.clone();
        runtime
            .spawn(async move {
                if stream.head().method.service.starts_with("replication.") {
                    internal_rpc_server::serve(&self, stream).await;
                } else {
                    public_rpc_server::serve(&self, stream).await;
                }
            })
            .detach();
    }

    async fn close(self: Rc<Self>) {
        self.close_controller().await;
    }
}

/// Why the director fails to give a controller.
#[derive(Debug, thiserror::Error)]
pub enum DirectorError {
    /// The server shut down, as Go's `ErrResourceUnavailable`.
    #[error("{}", ProtocolError::ResourceUnavailable)]
    Closed,
    /// The leader failed to open.
    #[error("{0}")]
    Leader(#[from] LeaderError),
}

impl From<DirectorError> for oxia_common::rpc::grpc::Status {
    fn from(error: DirectorError) -> Self {
        match error {
            DirectorError::Closed => ProtocolError::ResourceUnavailable.into(),
            DirectorError::Leader(error) => error.into(),
        }
    }
}
