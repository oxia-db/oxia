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
use std::collections::BTreeMap;
use std::rc::Rc;

use oxia_async::CancellationToken;
use roble::Fs;

use crate::error::ShardError;
use crate::metrics::DirectorMetrics;
use crate::replication::ReplicationProvider;
use crate::{DirectorConfig, LocalShard, Role, Shard, ShardDirector};

/// The [`ShardDirector`] of a data slot, which owns it.
///
/// The tasks of the slot run one at a time, and none holds a borrow of the shards across a
/// wait.
#[derive(Debug)]
pub struct Director<F: Fs + 'static, R: ReplicationProvider + 'static> {
    shards: RefCell<BTreeMap<i64, Rc<LocalShard<F, R>>>>,
    /// The context of the shards, cancelled by [`close`](ShardDirector::close). It is no child of
    /// the server's, which would end the shards as soon as the server is cancelled: they close in
    /// their turn, once the health says that the server doesn't serve.
    ctx: CancellationToken,
    config: Rc<DirectorConfig<F, R>>,
    metrics: Rc<DirectorMetrics>,
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Director<F, R> {
    /// The director of a data slot, without any shard yet.
    #[must_use]
    pub fn new(config: DirectorConfig<F, R>) -> Self {
        Director {
            shards: RefCell::default(),
            ctx: CancellationToken::new(),
            config: Rc::new(config),
            metrics: Rc::new(DirectorMetrics::new()),
        }
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardDirector for Director<F, R> {
    type Shard = LocalShard<F, R>;

    fn get(&self, id: i64, role: Option<Role>) -> Result<Rc<LocalShard<F, R>>, ShardError> {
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
        let current = shard.fields.published.role();
        if role.is_none_or(|role| role == current) {
            return Ok(shard);
        }
        if shard.tasks.is_closing() {
            return Err(ShardError::Closed);
        }
        Err(match role {
            Some(Role::Leader) => ShardError::NotLeader { role: current },
            _ => ShardError::InvalidStatus { role: current },
        })
    }

    fn get_or_create(&self, id: i64) -> Result<Rc<LocalShard<F, R>>, ShardError> {
        if self.ctx.is_cancelled() {
            return Err(ShardError::Closed);
        }
        let mut shards = self.shards.borrow_mut();
        let shard = shards.entry(id).or_insert_with(|| {
            let (config, metrics) = (Rc::clone(&self.config), Rc::clone(&self.metrics));
            Rc::new(LocalShard::new(self.ctx.child_token(), id, config, metrics))
        });
        Ok(Rc::clone(shard))
    }

    fn remove(&self, id: i64) {
        self.shards.borrow_mut().remove(&id);
    }

    async fn close(&self) {
        self.ctx.cancel();
        let shards: Vec<_> = self.shards.borrow().values().cloned().collect();
        for shard in shards {
            // It logs why, and is closed all the same
            let _ = shard.close().await;
        }
        self.config.replication_provider.close().await;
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
