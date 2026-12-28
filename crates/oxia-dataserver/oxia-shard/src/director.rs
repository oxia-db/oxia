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

//! The director of the shards of a data slot, from `shards_director.go`.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use oxia_async::CancellationToken;
use oxia_key::validation::validate_namespace;
use oxia_metrics::{Unit, UpDownCounter, new_up_down_counter};
use roble::Fs;

use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::shard::CurrentState;
use crate::{DirectorConfig, Role, Shard, ShardDirector};

/// The [`ShardDirector`] of a data slot, which owns it.
///
/// The tasks of the slot run one at a time, and none holds a borrow of the shards across a
/// wait.
#[derive(Debug)]
pub struct Director<F: Fs + 'static, R: ReplicationProvider + 'static> {
    shards: RefCell<BTreeMap<i64, Shard<F, R>>>,
    /// The shards that may be made here, until they are deleted.
    assigned: RefCell<BTreeSet<i64>>,
    /// The context of the shards, cancelled by [`close`](ShardDirector::close), and as the director is
    /// dropped without it. It is no child of the server's, which would end the shards as soon as the
    /// server is cancelled: they close in their turn, once the health says that the server doesn't
    /// serve.
    ctx: CancellationToken,
    config: Rc<DirectorConfig<F, R>>,
    /// Each shard counts itself there.
    role_counts: Rc<RoleCounts>,
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Director<F, R> {
    /// The director of a data slot, without any shard yet. Those that lead count in `leaders`.
    #[must_use]
    pub fn new(config: DirectorConfig<F, R>, leaders: LeaderCount) -> Self {
        Director {
            shards: RefCell::default(),
            assigned: RefCell::default(),
            ctx: CancellationToken::new(),
            config: Rc::new(config),
            role_counts: Rc::new(RoleCounts::new(leaders)),
        }
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Drop for Director<F, R> {
    /// The shards refuse their calls, if the director didn't close, as when its server panics. Nobody
    /// closes their files, as only [`Shard::close`] does: the process ends then.
    ///
    /// What a leader serves its clients with has a handle on the quorum, which has one on the shard: it
    /// would keep the shard among the leaders.
    fn drop(&mut self) {
        self.ctx.cancel();
        for shard in self.shards.get_mut().values() {
            shard.put(CurrentState::Closed);
        }
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardDirector for Director<F, R> {
    type Shard = Shard<F, R>;

    fn get(&self, id: i64, role: Option<Role>) -> Result<Shard<F, R>, ShardError> {
        let shard = self.shards.borrow().get(&id).cloned();
        let Some(shard) = shard else {
            return Err(match role {
                _ if self.ctx.is_cancelled() => ShardError::Closed,
                Some(Role::Leader) => ShardError::NotLeader {
                    role: Role::NotMember,
                },
                _ => ShardError::NotMember,
            });
        };
        let current = shard.inner.state.borrow().role();
        if role.is_none_or(|role| role == current) {
            return Ok(shard);
        }
        if shard.inner.tasks.is_closing() {
            return Err(ShardError::Closed);
        }
        Err(match role {
            Some(Role::Leader) => ShardError::NotLeader { role: current },
            _ => ShardError::RoleInvalid { role: current },
        })
    }

    fn assign(&self, id: i64) {
        self.assigned.borrow_mut().insert(id);
    }

    fn get_or_create(&self, id: i64, namespace: &str) -> Result<Shard<F, R>, ShardError> {
        if self.ctx.is_cancelled() {
            return Err(ShardError::Closed);
        }
        let mut shards = self.shards.borrow_mut();
        if let Some(shard) = shards.get(&id) {
            if namespace != shard.inner.namespace {
                tracing::warn!(
                    namespace = shard.inner.namespace,
                    shard = id,
                    called = namespace,
                    "The call names another namespace than the one of the shard, which it keeps"
                );
            }
            return Ok(shard.clone());
        }
        if !self.assigned.borrow().contains(&id) {
            return Err(ShardError::NotMember);
        }
        // A shard keeps its namespace: one that can't have files would never open them
        validate_namespace(namespace)?;
        let shard = Shard::new(
            self.ctx.child_token(),
            id,
            namespace,
            Rc::clone(&self.config),
            Rc::clone(&self.role_counts),
        );
        shards.insert(id, shard.clone());
        Ok(shard)
    }

    fn remove(&self, id: i64) {
        self.shards.borrow_mut().remove(&id);
        self.assigned.borrow_mut().remove(&id);
    }

    async fn close(&self) {
        self.ctx.cancel();
        let shards: Vec<_> = self.shards.borrow().values().cloned().collect();
        for shard in shards {
            shard.close().await;
        }
        self.config.replication_provider.close().await;
    }
}

/// How many shards of a data slot lead now. The clones share the count, which any thread can read:
/// the metrics only go out.
#[derive(Debug, Clone, Default)]
pub struct LeaderCount(Arc<AtomicUsize>);

impl LeaderCount {
    /// The number of shards that lead.
    #[must_use]
    pub fn get(&self) -> usize {
        // Relaxed: it guards no other data
        self.0.load(Ordering::Relaxed)
    }
}

/// How many shards of a data slot lead, and how many are open and don't: those count as followers, as Go's
/// controllers do.
#[derive(Debug)]
pub(crate) struct RoleCounts {
    /// For the slots, which place a new shard by it.
    leaders: LeaderCount,
    /// For the metrics, which add up the slots, as Go's director counts the shards of the server.
    leaders_count: UpDownCounter,
    followers_count: UpDownCounter,
}

impl RoleCounts {
    /// None of any role yet. Those that lead count in `leaders` too.
    pub(crate) fn new(leaders: LeaderCount) -> Self {
        let counter = |name, description| new_up_down_counter(name, description, Unit::NONE, &[]);
        RoleCounts {
            leaders,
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

    /// A shard goes from the role `before` to the role `after`, or none while its files aren't open.
    pub(crate) fn change(&self, before: Option<Role>, after: Option<Role>) {
        match after {
            None => {}
            Some(Role::Leader) => {
                self.leaders.0.fetch_add(1, Ordering::Relaxed);
                self.leaders_count.inc();
            }
            Some(_) => self.followers_count.inc(),
        }
        match before {
            None => {}
            Some(Role::Leader) => {
                self.leaders.0.fetch_sub(1, Ordering::Relaxed);
                self.leaders_count.dec();
            }
            Some(_) => self.followers_count.dec(),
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
