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
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use oxia_async::{CancellationToken, Tasks};
use oxia_ds_key::validation::validate_namespace;
use roble::Fs;

use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::{DirectorConfig, Shard, ShardDirector};

/// The [`ShardDirector`] of a data slot, which owns it.
///
/// The tasks of the slot run one at a time, and none holds a borrow of the shards across a
/// wait.
#[derive(Debug)]
pub struct Director<F: Fs + 'static, R: ReplicationProvider + 'static> {
    /// The shards that the slot has, until they are deleted. None for one that no call has made yet.
    shards: RefCell<BTreeMap<i64, Option<Shard<F, R>>>>,
    /// The closes of the shards. The context is the parent of theirs, and no child of the server's, as the shards
    /// close last.
    tasks: Tasks,
    config: Rc<DirectorConfig<F, R>>,
}

/// How many shards of a data slot lead now. The clones share the count, which any thread can read, as the ctl
/// slot does to place a new shard: the metrics only go out.
#[derive(Debug, Clone, Default)]
pub struct LeaderCount(Arc<AtomicI64>);

impl LeaderCount {
    /// The number of shards that lead.
    #[must_use]
    pub fn get(&self) -> usize {
        // Relaxed: it guards no other data
        usize::try_from(self.0.load(Ordering::Relaxed)).unwrap_or(0)
    }

    /// Adds `change`, which may be negative.
    pub(crate) fn add(&self, change: i64) {
        self.0.fetch_add(change, Ordering::Relaxed);
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Director<F, R> {
    /// The director of a data slot, without any shard yet.
    #[must_use]
    pub fn new(config: DirectorConfig<F, R>) -> Self {
        Director {
            shards: RefCell::default(),
            tasks: Tasks::new(CancellationToken::new()),
            config: Rc::new(config),
        }
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Drop for Director<F, R> {
    /// A server that is dropped without its close, as by a panic or a simulated crash, gives back its
    /// files and its memory. A state has a handle on its shard, which has the state: neither would ever
    /// go, nor the runtime that their files keep.
    fn drop(&mut self) {
        for shard in self.shards.get_mut().values().flatten() {
            shard.become_closed();
        }
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardDirector for Director<F, R> {
    type Fs = F;
    type Shard = Shard<F, R>;

    fn get(&self, id: i64) -> Result<Shard<F, R>, ShardError> {
        let shard = self.shards.borrow().get(&id).cloned().flatten();
        shard.ok_or_else(|| {
            if self.tasks.is_closing() {
                ShardError::Closed
            } else {
                ShardError::NotMember
            }
        })
    }

    fn assign(&self, id: i64) {
        self.shards.borrow_mut().entry(id).or_default();
    }

    fn get_or_create(&self, id: i64, namespace: &str) -> Result<Shard<F, R>, ShardError> {
        if self.tasks.is_closing() {
            return Err(ShardError::Closed);
        }
        let mut shards = self.shards.borrow_mut();
        let Some(place) = shards.get_mut(&id) else {
            return Err(ShardError::NotMember);
        };
        if let Some(shard) = place {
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
        // A shard keeps its namespace: one that can't have files would never open them
        validate_namespace(namespace)?;
        let shard = Shard::new(
            self.tasks.ctx().child_token(),
            id,
            namespace,
            Rc::clone(&self.config),
        );
        *place = Some(shard.clone());
        Ok(shard)
    }

    fn remove(&self, id: i64) {
        self.shards.borrow_mut().remove(&id);
    }

    async fn close(&self) {
        for shard in self.shards.borrow().values().flatten() {
            let shard = shard.clone();
            self.tasks.spawn(async move { shard.close().await });
        }
        // This cancels the context before the first of them runs: every shard refuses its calls by then
        self.tasks.close().await;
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
