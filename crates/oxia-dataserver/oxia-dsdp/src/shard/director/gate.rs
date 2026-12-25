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

//! The gate of a shard, and how the shard behind it opens and closes.

use std::cell::Cell;
use std::fmt;
use std::rc::Rc;

use oxia_async::CancellationToken;
use oxia_key::compare::Encoder;
use oxia_metrics::UpDownCounter;
use oxia_proto::replication::Feature;
use roble::Fs;
use tokio::sync::RwLock;

use super::Shared;
use crate::error::ShardError;
use crate::rpc::ReplicationRpc;
use crate::shard::lead::Leader;
use crate::shard::term::Role;
use crate::shard::{Change, Shard, ShardRole, Stopped, Storage};

/// The gate of a shard, which its calls pass: those of the clients together, which hold it
/// only until they have what they need of the leader; a change of the shard alone, which
/// holds it until it ends.
pub(super) struct Gate<F: Fs + 'static, R: ReplicationRpc + 'static> {
    shard: i64,
    shared: Rc<Shared<F, R>>,
    /// The context of the shard, the parent of those of its roles, cancelled as it closes.
    ctx: CancellationToken,
    pub(super) place: RwLock<Place<F, R>>,
    /// Whether the shard has removed the snapshots of a previous run, which it does before
    /// it opens anything.
    cleaned: Cell<bool>,
}

/// What is behind the gate.
#[expect(
    clippy::large_enum_variant,
    reason = "a shard has one place, which nearly always holds it"
)]
pub(super) enum Place<F: Fs + 'static, R: ReplicationRpc + 'static> {
    /// Nothing: no call opened the shard since the server started, or its files didn't
    /// open again after a failure. The next call that opens it does.
    Unopened,
    Open(Shard<F, R>),
    /// Nothing any more: the server shut down, or the shard was deleted.
    Closed,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Place<F, R> {
    /// The shard, for a call that doesn't open it.
    pub(super) fn shard(&self) -> Result<&Shard<F, R>, ShardError> {
        match self {
            Place::Unopened => Err(ShardError::NotMember),
            Place::Open(shard) => Ok(shard),
            Place::Closed => Err(ShardError::Closed),
        }
    }

    /// The leader of the shard.
    pub(super) fn leader(&self) -> Result<&Leader<F, R>, ShardError> {
        match self {
            Place::Unopened => Err(ShardError::NotLeader {
                role: Role::NotMember,
            }),
            Place::Open(shard) => shard.leader(),
            Place::Closed => Err(ShardError::Closed),
        }
    }

    /// The leader of the shard in `term`, for a call of the coordinator. A call of an
    /// earlier term is told so whatever the role of the shard: it isn't to be tried again.
    pub(super) fn leader_in(&self, term: i64) -> Result<&Leader<F, R>, ShardError> {
        if let Place::Open(shard) = self
            && term < shard.storage().term
        {
            shard.storage().check_term(term)?;
        }
        let leader = self.leader()?;
        leader.storage().check_term(term)?;
        Ok(leader)
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> fmt::Debug for Gate<F, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Gate")
            .field("shard", &self.shard)
            .finish_non_exhaustive()
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Gate<F, R> {
    /// The gate of `shard`, which no call opened yet, with what it shares with the others
    /// of its core. `ctx` is its context.
    pub(super) fn new(shared: Rc<Shared<F, R>>, shard: i64, ctx: CancellationToken) -> Self {
        Gate {
            shard,
            shared,
            ctx,
            place: RwLock::new(Place::Unopened),
            cleaned: Cell::new(false),
        }
    }

    /// Has `change` move the shard to its next role, alone. A shard that no call opened
    /// opens first, for `namespace`, with the key sorting `key_sorting` if any.
    pub(super) async fn change<T>(
        &self,
        namespace: &str,
        key_sorting: Option<Encoder>,
        change: impl AsyncFnOnce(Shard<F, R>) -> Change<F, R, T>,
    ) -> Result<T, ShardError> {
        let mut place = self.place.write().await;
        let shard = self.take(&mut place, namespace, key_sorting).await?;
        let before = shard.role();
        let (shard, result) = change(shard).await;
        self.put(
            &mut place,
            before,
            shard.map_or(Place::Unopened, Place::Open),
        );
        result
    }

    /// Takes the shard out of `place`, for a change, or opens it: the caller
    /// [puts](Self::put) it back.
    async fn take(
        &self,
        place: &mut Place<F, R>,
        namespace: &str,
        key_sorting: Option<Encoder>,
    ) -> Result<Shard<F, R>, ShardError> {
        if self.ctx.is_cancelled() {
            // It closes, once this call lets the gate go
            return Err(ShardError::Closed);
        }
        match std::mem::replace(place, Place::Unopened) {
            Place::Open(shard) => Ok(shard),
            Place::Unopened => {
                let shard = self.open_files(namespace, key_sorting).await?;
                self.counter(shard.role()).inc();
                Ok(shard)
            }
            Place::Closed => {
                *place = Place::Closed;
                Err(ShardError::Closed)
            }
        }
    }

    /// Puts `after` in `place`, once the shard that had the role `before` changed.
    fn put(&self, place: &mut Place<F, R>, before: Role, after: Place<F, R>) {
        self.counter(before).dec();
        if let Place::Open(shard) = &after {
            self.counter(shard.role()).inc();
        }
        *place = after;
    }

    /// Where a shard in `role` counts, among the leaders of the server or its followers, as
    /// Go's director counts its controllers: one that is open and doesn't lead is a
    /// follower.
    fn counter(&self, role: Role) -> &UpDownCounter {
        match role {
            Role::Leader => &self.shared.leaders_count,
            Role::NotMember | Role::Fenced | Role::Follower => &self.shared.followers_count,
        }
    }

    async fn open_files(
        &self,
        namespace: &str,
        key_sorting: Option<Encoder>,
    ) -> Result<Shard<F, R>, ShardError> {
        if !self.cleaned.get() {
            let cleaned = self.shared.kv_factory.cleanup_snapshots(self.shard).await;
            cleaned.map_err(ShardError::Snapshots)?;
            self.cleaned.set(true);
        }
        let ctx = self.ctx.child_token();
        let env = self.shared.shard_env(namespace, self.shard, ctx);
        let storage = Storage::open(Rc::new(env), key_sorting).await?;
        tracing::info!(
            namespace,
            shard = self.shard,
            term = storage.term,
            commit_offset = storage.watches.commit_offset(),
            "Opened the shard"
        );
        Ok(Stopped::opened(storage).into_shard())
    }

    /// Records the checksum of the database, if the shard leads and has the feature, as
    /// Go's `ProposeRecordChecksum`: each member that applies the entry has the checksum of
    /// its database at the same offset. It logs whether the entry was applied, and fails no
    /// caller.
    pub(super) async fn record_checksum(&self) {
        let (term, proposed) = {
            let place = self.place.read().await;
            let Ok(leader) = place.leader() else { return };
            let storage = leader.storage();
            let features = storage.sm.features();
            if !features.contains(Feature::FEATURE_DB_CHECKSUM) {
                return;
            }
            (storage.term, leader.propose_record_checksum())
        };
        let recorded = async { proposed?.await };
        match recorded.await {
            Ok(_) => tracing::debug!(shard = self.shard, term, "Recorded checksum"),
            Err(error) => {
                tracing::warn!(shard = self.shard, term, %error, "Failed to record checksum");
            }
        }
    }

    /// Closes the shard, as the server shuts down: it refuses every call after. The log and
    /// the database close even if one of them fails to, which this returns. Closing the
    /// shard again does nothing.
    pub(super) async fn close(&self) -> Result<(), ShardError> {
        // An election, or a call to a follower, ends, and lets the gate go
        self.ctx.cancel();
        let mut place = self.place.write().await;
        let Place::Open(shard) = std::mem::replace(&mut *place, Place::Closed) else {
            return Ok(());
        };
        let before = shard.role();
        let closed = shard.stop().await.storage.close().await;
        self.put(&mut place, before, Place::Closed);
        match &closed {
            Ok(()) => tracing::info!(shard = self.shard, "Closed the shard"),
            Err(error) => {
                tracing::error!(shard = self.shard, %error, "Closed the shard with error");
            }
        }
        closed
    }

    /// Deletes the shard of `namespace` in `term`, which refuses every call from then on.
    /// What is left of one that fails to go opens again for the next call.
    pub(super) async fn delete(&self, namespace: &str, term: i64) -> Result<(), ShardError> {
        let mut place = self.place.write().await;
        let shard = self.take(&mut place, namespace, None).await?;
        let (before, current) = (shard.role(), shard.storage().term);
        if term < current {
            tracing::warn!(
                namespace,
                shard = self.shard,
                term = current,
                new_term = term,
                "Invalid term when deleting shard"
            );
            self.put(&mut place, before, Place::Open(shard));
            return Err(ShardError::InvalidTerm { term, current });
        }
        tracing::info!(
            namespace,
            shard = self.shard,
            term = current,
            "Deleting shard"
        );
        let deleted = shard.stop().await.storage.delete().await;
        let after = match &deleted {
            Ok(()) => Place::Closed,
            Err(_) => Place::Unopened,
        };
        self.put(&mut place, before, after);
        deleted.map_err(|error| error.unavailable("delete shard failed"))
    }
}

// The tests of the gate, and what the tests of other modules look at behind it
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
#[path = "../../test/shard/director/gate/mod.rs"]
pub mod tests;
