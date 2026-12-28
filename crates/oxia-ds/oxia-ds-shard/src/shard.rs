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

//! A shard on this server: what everyone holds of it, how it opens and closes its files, and where its
//! state is, for the calls that change it and for those who don't wait for them.

use std::cell::RefCell;
use std::fmt;
use std::rc::Rc;
use std::sync::atomic::Ordering;

use oxia_async::{CancellationToken, Tasks};
#[cfg(any(test, feature = "test-util"))]
use oxia_ds_db::WeakDbReader;
use oxia_ds_db::{Database, DatabaseReader, INVALID_TERM};
use oxia_ds_key::compare::Encoder;
use oxia_metrics::{
    LatencyHistogram, SyncGauge, Unit, UpDownCounter, labels_for_shard, new_latency_histogram,
    new_sync_gauge, new_up_down_counter,
};
use roble::Fs;
use tokio::sync::{Mutex, MutexGuard};

use crate::error::ShardError;
#[cfg(any(test, feature = "test-util"))]
use crate::log::Log;
use crate::replication::ReplicationProvider;
use crate::state::fenced::Fenced;
use crate::state::follower::Follower;
use crate::state::leader::Leader;
use crate::state::notmember::NotMember;
use crate::state::{ShardState, Storage};
use crate::{DirectorConfig, Role, ShardControl, ShardLifecycle};

/// A shard of a [`Director`](crate::Director), on this server, beside its other members on theirs. It
/// has the traits of all of its callers. The clients take what it shows, and the other calls
/// change it.
///
/// The calls of the coordinator and of the leaders of other servers open it, and move it from one
/// state to the next, one at a time, in the order in which they come. Each goes on to its end also if its
/// caller goes away, but for [`become_leader`](crate::ShardControl::become_leader), which ends with its call.
///
/// Of them, only `become_leader` waits for another server, and a later term ends it as it comes: a snapshot
/// [loads](crate::ShardReplication::install_snapshot) beside the others, and changes the shard once it is
/// whole, and a follower joins beside them too.
///
/// Once it is [closed](Self::close), or [deleted](crate::ShardControl::delete), or once its director
/// closes, it refuses every call, with [`ShardError::Closed`].
///
/// This is a handle, whose clones are the same shard: its director has one, and so do its calls, its
/// changes, and the parts of its state. The shard doesn't end as they are dropped.
pub struct Shard<F: Fs + 'static, R: ReplicationProvider + 'static> {
    pub(crate) inner: Rc<ShardInner<F, R>>,
}

/// What a shard has.
pub(crate) struct ShardInner<F: Fs + 'static, R: ReplicationProvider + 'static> {
    pub(crate) id: i64,
    /// The one of the call that made it, where its files are.
    pub(crate) namespace: String,
    /// The configuration of its director.
    pub(crate) config: Rc<DirectorConfig<F, R>>,
    /// The changes that run, the snapshots that load beside them, and the close. The context is a child of
    /// the director's, and the parent of those of the parts: once it is cancelled, the shard is closed, or
    /// closes. It answers no call from then on: another member may lead it since, and what this one has is
    /// then old.
    pub(crate) tasks: Tasks,
    /// One change at a time has it, in the order in which they came: the calls of `handler::control` and
    /// `handler::replication`. The clients and the status never take it, and nor do the parts of the shard,
    /// which the changes wait for.
    pub(crate) control: Mutex<()>,
    /// The context of the last election that had the `control`. Alone of the changes, an election waits for other
    /// servers, which may be gone, so a later term cancels it as it comes. Nothing has it once the election has
    /// ended.
    pub(crate) election: RefCell<CancellationToken>,
    /// The state of the shard, or none if its files aren't open. One that a change has closed stays here until
    /// the change has the shard become the next one.
    pub(crate) state: RefCell<Option<Rc<ShardState<F, R>>>>,
    /// The latency of the writes of a leader, from the proposal to the answer.
    pub(crate) write_latency: LatencyHistogram,
    /// The latency of the appends of a follower.
    pub(crate) append_latency: LatencyHistogram,
    /// The checksum of the database, once it applied a control request. In every state, as Go's
    /// controllers: a member that diverges shows in it.
    pub(crate) checksum: SyncGauge,
    /// The CRC of the record of that request in the log.
    pub(crate) wal_checksum: SyncGauge,
    /// The shards of the server that lead, where each [counts](Shard::show) itself, as Go's director counts
    /// them.
    leaders_count: UpDownCounter,
    /// Those that are open and don't lead: followers, as Go's controllers count them.
    followers_count: UpDownCounter,
    /// The database and the log since the files opened last, for the tests, which look at them in any
    /// state.
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) files: RefCell<Option<(WeakDbReader<F>, Log)>>,
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Clone for Shard<F, R> {
    fn clone(&self) -> Self {
        let inner = Rc::clone(&self.inner);
        Shard { inner }
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> fmt::Debug for Shard<F, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Shard")
            .field("id", &self.inner.id)
            .finish_non_exhaustive()
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Shard<F, R> {
    /// The shard `id` of `namespace`, of the director of `config`, which no call opened yet. `ctx`
    /// is its context, whose parent ends it.
    pub(crate) fn new(
        ctx: CancellationToken,
        id: i64,
        namespace: &str,
        config: Rc<DirectorConfig<F, R>>,
    ) -> Self {
        let labels = labels_for_shard(namespace, id);
        let latency = |name, description| new_latency_histogram(name, description, &labels);
        let gauge = |name, description| new_sync_gauge(name, description, Unit::NONE, &labels);
        // Without labels: the shards of the server add up
        let count = |name, description| new_up_down_counter(name, description, Unit::NONE, &[]);
        let tasks = Tasks::new(ctx);
        let inner = ShardInner {
            id,
            namespace: namespace.to_owned(),
            config,
            write_latency: latency(
                "oxia_server_leader_write_latency",
                "Latency for write operations in the leader",
            ),
            append_latency: latency(
                "oxia_server_follower_write_latency",
                "Latency for write operations in the follower",
            ),
            checksum: gauge(
                "oxia_dataserver_db_checksum_count",
                "The current DB checksum value",
            ),
            wal_checksum: gauge(
                "oxia_dataserver_wal_checksum_count",
                "The current WAL checksum value",
            ),
            tasks,
            leaders_count: count(
                "oxia_server_leaders_count",
                "The number of leader controller in a dataserver",
            ),
            followers_count: count(
                "oxia_server_followers_count",
                "The number of follower controller in a dataserver",
            ),
            control: Mutex::default(),
            election: RefCell::default(),
            state: RefCell::default(),
            #[cfg(any(test, feature = "test-util"))]
            files: RefCell::default(),
        };
        Shard {
            inner: Rc::new(inner),
        }
    }

    /// Closes the shard, as the server shuts down, and waits until its files are closed. One that fails
    /// to close is logged, and is closed all the same.
    ///
    /// Closing it again does nothing, but waits for the first close, unless both come at the same time: the second
    /// can then return before the files are closed. One that is dropped halfway, as the slot drops
    /// its shutdown once its grace is over, leaves the rest to the next one, or has begun to close the files,
    /// which goes on to its end.
    pub async fn close(&self) {
        // The change that runs ends, as do the snapshots that load, and the changes that wait hear that the shard
        // is closed. Another close that has come to the files ends too
        self.inner.tasks.close().await;
        let shard = self.clone();
        let closed = self.inner.tasks.run(async move {
            let state = shard.inner.state.borrow().clone();
            let Some(state) = state else { return };
            // It has closed already, as a change panicked
            let Ok(storage) = state.close().await else {
                return;
            };
            shard.become_closed();
            let id = shard.inner.id;
            match storage.close().await {
                Ok(()) => tracing::info!(shard = id, "Closed the shard"),
                Err(error) => tracing::error!(shard = id, %error, "Closed the shard with error"),
            }
        });
        closed.await;
    }

    /// Ends the election that runs, if `term`, whose call comes, is later than the one that the shard shows, which is
    /// that of the election. Without a number, it is the next one. While the election opens the files, the shard shows
    /// none, and any call ends it. The shard is then fenced in its own term, with
    /// all that it has. The election waits for no other server any more, but goes on with what it does on its own
    /// disk, as to apply the committed entries.
    pub(crate) fn end_election(&self, term: Option<i64>) {
        let shown = self.inner.state.borrow().as_ref().map(|state| state.term());
        if term.is_none() || term > shown {
            self.inner.election.borrow().cancel();
        }
    }

    /// The control of the shard, for a change, once those that came before have ended.
    ///
    /// # Errors
    ///
    /// [`ShardError::Closed`]: the shard closes, or is deleted.
    pub(crate) async fn control(&self) -> Result<MutexGuard<'_, ()>, ShardError> {
        let control = self.inner.control.lock();
        let control = self.inner.tasks.ctx().run_until_cancelled(control).await;
        control.ok_or(ShardError::Closed)
    }

    /// The state, for a change that has the control. The files open first if they aren't open, the database with
    /// `key_sorting` if it is new. The snapshots that are left of the shard go before that.
    ///
    /// # Errors
    ///
    /// [`ShardError::Closed`]: the shard closes, or is deleted; and those of the files.
    pub(crate) async fn state(
        &self,
        key_sorting: Option<Encoder>,
    ) -> Result<Rc<ShardState<F, R>>, ShardError> {
        // Whoever closes a shard doesn't look for files that open later
        if self.inner.tasks.is_closing() {
            return Err(ShardError::Closed);
        }
        if self.inner.state.borrow().is_none() {
            let (databases, id) = (&self.inner.config.databases, self.inner.id);
            let removed = databases.remove_snapshots(id).await;
            removed.map_err(ShardError::SnapshotRemovalFailed)?;
            let storage = Storage::open(self, key_sorting).await?;
            tracing::info!(
                namespace = self.inner.namespace,
                shard = id,
                term = storage.db.reader().term().number,
                commit_offset = storage.commit.committed().get(),
                "Opened the shard"
            );
            self.become_fenced(storage);
        }
        // It may close since
        if self.inner.tasks.is_closing() {
            return Err(ShardError::Closed);
        }
        let state = self.inner.state.borrow().clone();
        state.ok_or(ShardError::Closed)
    }

    /// The shard is fenced in the term that the database of `storage` recorded, or no member without one. Its
    /// state has closed, or its files just opened.
    pub(crate) fn become_fenced(&self, storage: Storage<F>) {
        let next = if storage.db.reader().term().number == INVALID_TERM {
            NotMember::new(self, storage).into()
        } else {
            Fenced::new(self, storage).into()
        };
        self.show(Some(next));
    }

    pub(crate) fn become_follower(&self, follower: Follower<F, R>) {
        self.show(Some(follower.into()));
    }

    pub(crate) fn become_leading(&self, leader: Leader<F, R>) {
        self.show(Some(leader.into()));
    }

    /// The shard has no files open: the next change opens them, unless the shard is closed, or deleted.
    pub(crate) fn become_closed(&self) {
        self.show(None);
    }

    /// The shard goes on, fenced, with what is on disk, after a failure closed its files, and still
    /// knows the commit offset that its leaders told it, `heard`. Without files if they don't open: the next
    /// change tries again.
    pub(crate) async fn recover(&self, heard: i64) {
        let (namespace, shard) = (&self.inner.namespace, self.inner.id);
        tracing::warn!(namespace, shard, "Recovering database after a failure");
        match Storage::open(self, None).await {
            Ok(mut storage) => {
                storage.commit.hear(heard);
                self.become_fenced(storage);
            }
            Err(error) => {
                tracing::error!(
                    namespace,
                    shard,
                    %error,
                    "Failed to recover database, the shard is closed until its next call"
                );
                self.become_closed();
            }
        }
    }

    /// Shows `next` to everyone, in the place of the state before, and counts the shard by it.
    fn show(&self, next: Option<ShardState<F, R>>) {
        let shard = &*self.inner;
        match &next {
            Some(ShardState::Leader(_)) => {
                shard.leaders_count.inc();
                shard.config.leaders.0.fetch_add(1, Ordering::Relaxed);
            }
            Some(_) => shard.followers_count.inc(),
            None => {}
        }
        let before = shard.state.replace(next.map(Rc::new));
        match before.as_deref() {
            Some(ShardState::Leader(_)) => {
                shard.leaders_count.dec();
                shard.config.leaders.0.fetch_sub(1, Ordering::Relaxed);
            }
            Some(_) => shard.followers_count.dec(),
            None => {}
        }
    }

    /// The leader of the shard, for a client, or for a call of the coordinator in `term`, which only a leader
    /// takes: a call of an earlier term is told so whatever the role of the shard, as it isn't to be tried
    /// again.
    ///
    /// # Errors
    ///
    /// - [`ShardError::Closed`]: the shard is closed, or closes.
    /// - [`ShardError::TermInvalid`]: `term` isn't the one of the shard.
    /// - [`ShardError::NotLeader`]: the shard doesn't lead.
    pub(crate) fn leader(&self, term: Option<i64>) -> Result<Leader<F, R>, ShardError> {
        if self.inner.tasks.is_closing() {
            return Err(ShardError::Closed);
        }
        let state = self.inner.state.borrow();
        if let (Some(term), Some(state)) = (term, &*state) {
            let current = state.term();
            let leads = state.role() == Role::Leader;
            if term < current || leads && term > current {
                return Err(ShardError::TermInvalid { term, current });
            }
        }
        match state.as_deref() {
            Some(ShardState::Leader(leader)) if leader.role() == Role::Leader => Ok(leader.clone()),
            // With the role of the shard, which tells the client where to go
            state => Err(ShardError::NotLeader {
                role: state.map_or(Role::NotMember, ShardControl::role),
            }),
        }
    }

    /// Checks that a stream or a snapshot of a leader that doesn't say its `term`, and that came as the shard
    /// was in the state `came`, isn't of an earlier leader. It is if the shard has a later term since, or
    /// leads: a leader calls this member only once the coordinator has had the answer to the new term. If the
    /// files weren't open as it came, and are now, nothing tells: its leader comes again.
    ///
    /// # Errors
    ///
    /// [`ShardError::StreamEnded`]: it is.
    pub(crate) fn check_same_leader(
        &self,
        term: i64,
        came: Option<&ShardState<F, R>>,
    ) -> Result<(), ShardError> {
        let now = self.inner.state.borrow();
        let now = now.as_deref();
        let leads = |state: Option<&ShardState<F, R>>| matches!(state, Some(ShardState::Leader(_)));
        let is_later = now.map(ShardState::term) > came.map(ShardState::term);
        if term == INVALID_TERM && (is_later || leads(now) && !leads(came)) {
            return Err(ShardError::StreamEnded);
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "test/shard/mod.rs"]
mod tests;
