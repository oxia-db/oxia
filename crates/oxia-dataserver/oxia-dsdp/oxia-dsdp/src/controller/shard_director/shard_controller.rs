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

//! The slot of a shard: the controller that serves it, a leader or a follower.

use std::cell::{Cell, RefCell};
use std::path::Path;
use std::rc::Rc;

use oxia_error::ProtocolError;
use oxia_key::compare::Encoder;
use oxia_rt::Runtime;
use roble::Fs;
use tokio::sync::Mutex;

use super::shard_director::Shared;
use crate::controller::follow::follower_controller::FollowerController;
use crate::controller::lead::leader_controller::LeaderController;
use crate::controller::term::TermConfig;
use crate::error::DirectorError;
use crate::rpc::rpc_provider::ReplicationRpc;
use oxia_db::Checkpoint;

/// A shard of the server, and the controller that serves it.
pub struct ShardController<F: Fs + 'static, R: ReplicationRpc + 'static> {
    shared: Rc<Shared<F, R>>,
    shard: i64,
    controller: RefCell<Controller<F, R>>,
    /// The turn of the changes of the controller, as Go's director's lock.
    lock: Mutex<()>,
    /// Whether the server shut down, or the shard was deleted: it refuses every
    /// call.
    closed: Cell<bool>,
    /// Whether the shard has removed the snapshots of a previous run, which it
    /// does before it opens anything.
    cleaned: Cell<bool>,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> std::fmt::Debug for ShardController<F, R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShardController")
            .field("shard", &self.shard)
            .field("closed", &self.closed.get())
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub(super) enum Controller<F: Fs + 'static, R: ReplicationRpc + 'static> {
    None,
    Leader(Rc<LeaderController<F, R>>),
    Follower(Rc<FollowerController<F>>),
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> ShardController<F, R> {
    /// The shard `shard`, which has no controller yet, with what it shares
    /// with the others of its core.
    pub(super) fn new(shared: Rc<Shared<F, R>>, shard: i64) -> Self {
        ShardController {
            shared,
            shard,
            controller: RefCell::new(Controller::None),
            lock: Mutex::new(()),
            closed: Cell::new(false),
            cleaned: Cell::new(false),
        }
    }

    /// The id of the shard.
    pub fn shard(&self) -> i64 {
        self.shard
    }

    /// The runtime of the shard's core.
    pub fn runtime(&self) -> &Runtime {
        &self.shared.runtime
    }

    /// The leader of the shard, as Go's `GetLeader`.
    ///
    /// # Errors
    ///
    /// [`ProtocolError::ResourceUnavailable`] once the server shut down, and
    /// [`ProtocolError::NodeIsNotLeader`] if the shard has no leader.
    pub fn leader(&self) -> Result<Rc<LeaderController<F, R>>, ProtocolError> {
        if self.closed.get() {
            return Err(ProtocolError::ResourceUnavailable);
        }
        match &*self.controller.borrow() {
            Controller::Leader(leader) => Ok(Rc::clone(leader)),
            Controller::None | Controller::Follower(_) => Err(ProtocolError::NodeIsNotLeader),
        }
    }

    /// Waits for the change of the shard's controller in progress, if any, as
    /// Go's `GetFollower` and `GetLeader` wait for the lock of the director.
    /// What [`follower`](Self::follower) and
    /// [`leader`](Self::leader) read after it, with no await in
    /// between, is a controller, and not the shard between two of them.
    pub async fn settle(&self) {
        drop(self.lock.lock().await);
    }

    /// The follower of the shard, as Go's `GetFollower`.
    ///
    /// # Errors
    ///
    /// [`DirectorError::Closed`] once the server shut down, and
    /// [`DirectorError::ShardNotMember`] if the shard has no follower.
    pub fn follower(&self) -> Result<Rc<FollowerController<F>>, DirectorError> {
        if self.closed.get() {
            return Err(DirectorError::Closed);
        }
        match &*self.controller.borrow() {
            Controller::Follower(follower) => Ok(Rc::clone(follower)),
            Controller::None | Controller::Leader(_) => {
                Err(DirectorError::ShardNotMember { shard: self.shard })
            }
        }
    }

    /// Takes a checkpoint of the database of the shard, as Go's `Checkpoint`,
    /// through its leader or its follower.
    ///
    /// # Errors
    ///
    /// [`DirectorError::Closed`] once the server shut down,
    /// [`DirectorError::NotMember`] if the shard has no controller, and those
    /// of [`LeaderController::checkpoint`] and
    /// [`FollowerController::checkpoint`].
    pub async fn checkpoint(&self) -> Result<Checkpoint<F>, DirectorError> {
        match self.hosting_controller()? {
            Controller::Leader(leader) => Ok(leader.checkpoint().await?),
            Controller::Follower(follower) => Ok(follower.checkpoint().await?),
            Controller::None => Err(DirectorError::NotMember),
        }
    }

    /// The offset of the last entry applied to the database of the shard, as
    /// Go's `CommitOffset`.
    ///
    /// # Errors
    ///
    /// [`DirectorError::Closed`] once the server shut down, and
    /// [`DirectorError::NotMember`] if the shard has no controller.
    pub fn commit_offset(&self) -> Result<i64, DirectorError> {
        match self.hosting_controller()? {
            Controller::Leader(leader) => Ok(leader.commit_offset()),
            Controller::Follower(follower) => Ok(follower.commit_offset()),
            Controller::None => Err(DirectorError::NotMember),
        }
    }

    /// Runs `f` with the directory of the database of the shard, as Go's
    /// `WithDatabase`, through its leader or its follower, while the
    /// database is the one of the checkpoint of `generation`.
    ///
    /// # Errors
    ///
    /// [`DirectorError::Closed`] once the server shut down,
    /// [`DirectorError::NotMember`] if the shard has no controller, and those
    /// of [`LeaderController::with_database`] and
    /// [`FollowerController::with_database`].
    pub async fn with_database<T>(
        &self,
        generation: u64,
        f: impl AsyncFnOnce(&Path) -> T,
    ) -> Result<T, DirectorError> {
        match self.hosting_controller()? {
            Controller::Leader(leader) => Ok(leader.with_database(generation, f).await?),
            Controller::Follower(follower) => Ok(follower.with_database(generation, f).await?),
            Controller::None => Err(DirectorError::NotMember),
        }
    }

    fn hosting_controller(&self) -> Result<Controller<F, R>, DirectorError> {
        if self.closed.get() {
            return Err(DirectorError::Closed);
        }
        Ok(match &*self.controller.borrow() {
            Controller::Leader(leader) => Controller::Leader(Rc::clone(leader)),
            Controller::Follower(follower) => Controller::Follower(Rc::clone(follower)),
            Controller::None => Controller::None,
        })
    }
    /// The leader of the shard, which it opens if it has none, as Go's
    /// `GetOrCreateLeader`, with its database in `key_sorting`, or in the
    /// database's own without one. A follower of the shard closes first.
    ///
    /// # Errors
    ///
    /// [`DirectorError::Closed`] once the server shut down,
    /// [`DirectorError::Snapshots`] if those of a previous run can't be
    /// removed, which the next call tries again, and those of
    /// [`FollowerController::close`] and of [`LeaderController::open`].
    pub async fn get_or_create_leader(
        &self,
        namespace: &str,
        key_sorting: Option<Encoder>,
    ) -> Result<Rc<LeaderController<F, R>>, DirectorError> {
        let _lock = self.lock.lock().await;
        if self.closed.get() {
            return Err(DirectorError::Closed);
        }
        let follower = match &*self.controller.borrow() {
            Controller::Leader(leader) => return Ok(Rc::clone(leader)),
            Controller::Follower(follower) => Some(Rc::clone(follower)),
            Controller::None => None,
        };
        if let Some(follower) = follower {
            follower.close().await?;
            self.set_controller(Controller::None);
        }
        self.cleanup_snapshots().await?;
        let leader = LeaderController::open(
            &self.shared.kv_factory,
            &self.shared.wal_factory,
            self.shared.runtime.clone(),
            Rc::clone(&self.shared.rpc),
            namespace,
            self.shard,
            key_sorting,
        )
        .await?;
        self.set_controller(Controller::Leader(Rc::clone(&leader)));
        Ok(leader)
    }

    /// The follower of the shard, which it opens if it has none, as Go's
    /// `GetOrCreateFollower`, with the term's configuration `config`, if any.
    /// A leader of the shard closes first, if it is in `term`, or if `term`
    /// is -1, that of a leader that predates the term of the streams.
    ///
    /// # Errors
    ///
    /// - [`DirectorError::Closed`] once the server shut down.
    /// - [`DirectorError::InvalidTerm`]: the shard leads another term.
    /// - [`DirectorError::Snapshots`]: those of a previous run can't be
    ///   removed, which the next call tries again.
    /// - Those of [`LeaderController::close`] and of
    ///   [`FollowerController::new`].
    pub async fn get_or_create_follower(
        &self,
        namespace: &str,
        term: i64,
        config: Option<&TermConfig>,
    ) -> Result<Rc<FollowerController<F>>, DirectorError> {
        let _lock = self.lock.lock().await;
        if self.closed.get() {
            return Err(DirectorError::Closed);
        }
        let leader = match &*self.controller.borrow() {
            Controller::Follower(follower) => return Ok(Rc::clone(follower)),
            Controller::Leader(leader) => Some(Rc::clone(leader)),
            Controller::None => None,
        };
        if let Some(leader) = leader {
            if term >= 0 && term != leader.term() {
                return Err(DirectorError::InvalidTerm {
                    term,
                    current: leader.term(),
                });
            }
            leader.close().await?;
            self.set_controller(Controller::None);
        }
        let follower = self.new_follower(namespace, config).await?;
        self.set_controller(Controller::Follower(Rc::clone(&follower)));
        Ok(follower)
    }

    /// Deletes the shard of `namespace` in `term`, as Go's `DeleteShard`: its
    /// leader's, its follower's, or, if it has neither, those of a follower
    /// opened to delete them. The shard refuses every call from then on, and
    /// the caller has the director [remove](super::ShardDirector::remove) it.
    ///
    /// # Errors
    ///
    /// [`DirectorError::Closed`] once the server shut down or another call
    /// deleted the shard, and those of [`LeaderController::delete_shard`], of
    /// [`FollowerController::new`] and of [`FollowerController::delete`].
    pub async fn delete_shard(&self, namespace: &str, term: i64) -> Result<(), DirectorError> {
        let _lock = self.lock.lock().await;
        if self.closed.get() {
            return Err(DirectorError::Closed);
        }
        let controller = self.set_controller(Controller::None);
        let deleted = match &controller {
            Controller::Leader(leader) => {
                leader.delete_shard(term).await.map_err(DirectorError::from)
            }
            Controller::Follower(follower) => {
                follower.delete(term).await.map_err(DirectorError::from)
            }
            Controller::None => {
                let follower = self.new_follower(namespace, None).await?;
                follower.delete(term).await.map_err(DirectorError::from)
            }
        };
        if let Err(error) = deleted {
            if !matches!(controller, Controller::None) {
                self.set_controller(controller);
            }
            return Err(error);
        }
        self.closed.set(true);
        Ok(())
    }

    /// Replaces the controller of the shard, if its log failed, with a new one
    /// of the same kind, which opens the log again, with the term's
    /// configuration `config`: a failed log stays failed, and a new term
    /// starts on a new one. The failed controller is closed first, and a
    /// failure to close it is logged.
    ///
    /// # Errors
    ///
    /// [`DirectorError::Closed`] once the server shut down, and those of
    /// [`LeaderController::open`] and of [`FollowerController::new`]: the
    /// shard is left without a controller, which the next call opens.
    pub async fn replace_failed(
        &self,
        namespace: &str,
        config: Option<&TermConfig>,
    ) -> Result<(), DirectorError> {
        let _lock = self.lock.lock().await;
        if self.closed.get() {
            return Err(DirectorError::Closed);
        }
        let failure = match &*self.controller.borrow() {
            Controller::Leader(leader) => leader.wal_failure(),
            Controller::Follower(follower) => follower.wal_failure(),
            Controller::None => None,
        };
        let Some(failure) = failure else {
            return Ok(());
        };
        tracing::warn!(
            shard = self.shard,
            error = %failure,
            "Replacing the controller whose wal failed"
        );
        match self.set_controller(Controller::None) {
            Controller::Leader(leader) => {
                if let Err(error) = leader.close().await {
                    tracing::warn!(shard = self.shard, %error, "Failed to close the leader controller");
                }
                let leader = LeaderController::open(
                    &self.shared.kv_factory,
                    &self.shared.wal_factory,
                    self.shared.runtime.clone(),
                    Rc::clone(&self.shared.rpc),
                    namespace,
                    self.shard,
                    config.and_then(|config| config.key_sorting),
                )
                .await?;
                self.set_controller(Controller::Leader(leader));
            }
            Controller::Follower(follower) => {
                if let Err(error) = follower.close().await {
                    tracing::warn!(shard = self.shard, %error, "Failed to close the follower controller");
                }
                let follower = self.new_follower(namespace, config).await?;
                self.set_controller(Controller::Follower(follower));
            }
            Controller::None => {}
        }
        Ok(())
    }

    /// Removes the snapshots that a previous run left of the shard, once, with
    /// the lock of the controller.
    async fn cleanup_snapshots(&self) -> Result<(), DirectorError> {
        if !self.cleaned.get() {
            let cleaned = self.shared.kv_factory.cleanup_snapshots(self.shard).await;
            cleaned.map_err(DirectorError::Snapshots)?;
            self.cleaned.set(true);
        }
        Ok(())
    }

    fn set_controller(&self, controller: Controller<F, R>) -> Controller<F, R> {
        let shared = &*self.shared;
        match &controller {
            Controller::Leader(_) => shared.leaders_count.inc(),
            Controller::Follower(_) => shared.followers_count.inc(),
            Controller::None => {}
        }
        let replaced = self.controller.replace(controller);
        match &replaced {
            Controller::Leader(_) => shared.leaders_count.dec(),
            Controller::Follower(_) => shared.followers_count.dec(),
            Controller::None => {}
        }
        replaced
    }

    async fn new_follower(
        &self,
        namespace: &str,
        config: Option<&TermConfig>,
    ) -> Result<Rc<FollowerController<F>>, DirectorError> {
        self.cleanup_snapshots().await?;
        Ok(FollowerController::new(
            Rc::clone(&self.shared.kv_factory),
            Rc::clone(&self.shared.wal_factory),
            self.shared.runtime.clone(),
            namespace,
            self.shard,
            config,
        )
        .await?)
    }

    /// Closes the shard, as Go's director closes its controllers, as the
    /// server shuts down: it closes its controller, and refuses every call
    /// after. A controller that fails to close is logged, and the shard is
    /// closed all the same.
    pub async fn close_controller(&self) {
        let _lock = self.lock.lock().await;
        self.closed.set(true);
        let controller = self.set_controller(Controller::None);
        match controller {
            Controller::Leader(leader) => {
                if let Err(error) = leader.close().await {
                    tracing::warn!(shard = self.shard, %error, "Failed to close the leader controller");
                }
            }
            Controller::Follower(follower) => {
                if let Err(error) = follower.close().await {
                    tracing::warn!(shard = self.shard, %error, "Failed to close the follower controller");
                }
            }
            Controller::None => {}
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
#[path = "../../test/controller/shard_director/shard_controller/mod.rs"]
pub mod tests;
