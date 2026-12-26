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

//! The director of the shards of a data slot, from `shards_director.go`, and what it counts.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::rc::Rc;

use oxia_async::CancellationToken;
use oxia_metrics::{Unit, UpDownCounter, new_up_down_counter};
use roble::Fs;

use crate::error::ShardError;
use crate::rpc::ReplicationRpc;
use crate::term::Role;
use crate::{DirectorConfig, Shard, ShardDirector};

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
    config: Rc<DirectorConfig<F, R>>,
    metrics: Rc<DirectorMetrics>,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Director<F, R> {
    /// The director of a data slot, without any shard yet.
    #[must_use]
    pub fn new(config: DirectorConfig<F, R>) -> Self {
        Director {
            shards: RefCell::default(),
            removed: Cell::new(0),
            ctx: CancellationToken::new(),
            config: Rc::new(config),
            metrics: Rc::new(DirectorMetrics::new()),
        }
    }

    /// The shard `id`. Without it, the error is `missing`, or [`ShardError::Closed`] once the
    /// server closes.
    fn find(&self, id: i64, missing: ShardError) -> Result<Rc<Shard<F, R>>, ShardError> {
        match self.shards.borrow().get(&id) {
            Some(shard) => Ok(Rc::clone(shard)),
            None if self.ctx.is_cancelled() => Err(ShardError::Closed),
            None => Err(missing),
        }
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> ShardDirector for Director<F, R> {
    type Fs = F;
    type Rpc = R;

    fn get(&self, id: i64) -> Result<Rc<Shard<F, R>>, ShardError> {
        self.find(id, ShardError::NotMember)
    }

    fn get_leader(&self, id: i64) -> Result<Rc<Shard<F, R>>, ShardError> {
        let role = Role::NotMember;
        self.find(id, ShardError::NotLeader { role })
    }

    fn create(&self, id: i64) -> Result<Rc<Shard<F, R>>, ShardError> {
        if self.ctx.is_cancelled() {
            return Err(ShardError::Closed);
        }
        let mut shards = self.shards.borrow_mut();
        let shard = shards.entry(id).or_insert_with(|| {
            let (config, metrics) = (Rc::clone(&self.config), Rc::clone(&self.metrics));
            Rc::new(Shard::new(id, config, metrics, self.ctx.child_token()))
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

    async fn close(&self) {
        self.ctx.cancel();
        let shards: Vec<_> = self.shards.borrow().values().cloned().collect();
        for shard in shards {
            // It logs why, and is closed all the same
            let _ = shard.close().await;
        }
        self.config.rpc.close().await;
    }
}

/// How many shards of a data slot lead, and how many follow, which the slots add up, as Go's
/// director counts those of the server. The director owns it, and each shard counts itself.
#[derive(Debug)]
pub(crate) struct DirectorMetrics {
    leaders: UpDownCounter,
    followers: UpDownCounter,
}

impl DirectorMetrics {
    fn new() -> Self {
        let counter = |name, description| new_up_down_counter(name, description, Unit::NONE, &[]);
        DirectorMetrics {
            leaders: counter(
                "oxia_server_leaders_count",
                "The number of leader controller in a dataserver",
            ),
            followers: counter(
                "oxia_server_followers_count",
                "The number of follower controller in a dataserver",
            ),
        }
    }

    /// Where a shard in `role` counts, among the leaders or the followers, as Go's controllers:
    /// one that is open and doesn't lead is a follower.
    pub(crate) fn count_of(&self, role: Role) -> &UpDownCounter {
        match role {
            Role::Leader => &self.leaders,
            Role::NotMember | Role::Fenced | Role::Follower => &self.followers,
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
#[path = "test/director/mod.rs"]
pub mod tests;
