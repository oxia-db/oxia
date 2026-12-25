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
use oxia_rt::Runtime;
use roble::Fs;
use tokio::sync::RwLock;

use crate::controller::shard_director::Shared;
use crate::controller::term::Role;
use crate::error::ShardError;
use crate::rpc::rpc_provider::ReplicationRpc;
use crate::shard::leader::Leader;
use crate::shard::{Change, Shard, ShardRole, Stopped, Storage};

/// A shard of the server, which the calls reach through its gate: those of the clients
/// pass it together, and hold it only until they have what they need of the leader; a
/// change of the shard passes it alone, and holds it until it ends.
///
/// The coordinator's and the leaders' calls open the shard, as Go's `GetOrCreateLeader`
/// and `GetOrCreateFollower` do, and move it from one role to the next. Each of them must
/// run to its end: dropped halfway, it takes the shard with it.
pub struct ShardHandle<F: Fs + 'static, R: ReplicationRpc + 'static> {
    shard: i64,
    pub(super) shared: Rc<Shared<F, R>>,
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

impl<F: Fs + 'static, R: ReplicationRpc + 'static> fmt::Debug for ShardHandle<F, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShardHandle")
            .field("shard", &self.shard)
            .finish_non_exhaustive()
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> ShardHandle<F, R> {
    /// The shard `shard`, which no call opened yet, with what it shares with the others of
    /// its core. `ctx` is its context.
    pub(crate) fn new(shared: Rc<Shared<F, R>>, shard: i64, ctx: CancellationToken) -> Self {
        ShardHandle {
            shard,
            shared,
            ctx,
            place: RwLock::new(Place::Unopened),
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

    /// Opens the shard, if no call did yet, and returns its term, or -1 without one.
    ///
    /// # Errors
    ///
    /// [`ShardError::Closed`], and those of the database and of the log.
    pub async fn open(
        &self,
        namespace: &str,
        key_sorting: Option<Encoder>,
    ) -> Result<i64, ShardError> {
        let opened = async |shard: Shard<F, R>| {
            let term = shard.storage().term;
            (Some(shard), Ok(term))
        };
        self.change(namespace, key_sorting, opened).await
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

    /// Closes the shard, as the server shuts down: it refuses every call after. Closing it
    /// again does nothing.
    ///
    /// # Errors
    ///
    /// Those of the log and of the database, which close all the same.
    pub async fn close(&self) -> Result<(), ShardError> {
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

    /// Deletes the shard of `namespace` in `term`, as Go's `DeleteShard`, with its log and
    /// its database. It refuses every call from then on, and the caller has the director
    /// [remove](crate::controller::shard_director::ShardDirector::remove) it.
    ///
    /// # Errors
    ///
    /// - [`ShardError::Closed`]: the server shut down, or another call deleted the shard.
    /// - [`ShardError::InvalidTerm`]: the term is before the shard's.
    /// - Those of the log and of the database. What is left opens again for the next call.
    pub async fn delete(&self, namespace: &str, term: i64) -> Result<(), ShardError> {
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
