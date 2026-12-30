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
use std::io;
use std::rc::Rc;

use oxia_async::{CancellationToken, Tasks};
#[cfg(any(test, feature = "test-util"))]
use oxia_ds_db::WeakDbReader;
use oxia_ds_db::{Database, DatabaseReader, Db, INVALID_TERM};
use oxia_key::compare::Encoder;
use oxia_metrics::{
    LatencyHistogram, SyncGauge, Unit, UpDownCounter, labels_for_shard, new_latency_histogram,
    new_sync_gauge, new_up_down_counter,
};
use roble::Fs;
use tokio::sync::Mutex;

use crate::error::ShardError;
use crate::log::{Log, WatchedOffset};
use crate::state::fenced::Fenced;
use crate::state::notmember::NotMember;
use crate::state::{CommitOffset, ShardState, ShardStateInner};
use crate::transport::ReplicationProvider;
use crate::{DirectorConfig, Role, ShardLifecycle, ShardRole};

/// A shard of a [`Director`](crate::Director), on this server, beside its other members on theirs. It
/// has the traits of all of its callers. The clients call the state that it has now, and the other calls
/// change it.
///
/// The calls of the coordinator and of the leaders of other servers open it, and move it from one
/// state to the next, one at a time, in the order in which they come. Each runs on the task of its caller, who has
/// to have it go on to its end: one that is dropped halfway leaves the shard without files, and it takes no other
/// change. Those that wait for another server or for their turn end by the context that they take.
///
/// Of them, only `become_leader` waits for another server, and the others wait for it: a snapshot
/// [loads](crate::ShardReplication::install_snapshot) beside the others, and changes the shard once it is
/// whole, and a follower joins beside them too.
///
/// Once it is [closed](Self::close), or [deleted](crate::ShardControl::delete), or once its director
/// closes, it refuses every call, with [`ShardError::Closed`].
///
/// This is a handle, whose clones are the same shard: its director has one, and so do its calls and its
/// changes. Its state and the parts of that have the [`ShardContext`] alone, so the shard goes with its last
/// handle, also without a close: its context then ends, and with it the parts, which give back the files.
pub struct Shard<F: Fs + 'static, R: ReplicationProvider + 'static> {
    pub(crate) inner: Rc<ShardInner<F, R>>,
}

/// What the states of a shard and their parts have of it, which stays the same from one state to the next: never
/// the shard itself, which has them.
pub(crate) struct ShardContext<F: Fs + 'static, R: ReplicationProvider + 'static> {
    pub(crate) id: i64,
    /// The one of the call that made the shard, where its files are.
    pub(crate) namespace: String,
    /// The configuration of its director.
    pub(crate) config: Rc<DirectorConfig<F, R>>,
    /// The context of the [tasks](ShardInner::tasks) of the shard, the parent of those of the parts.
    pub(crate) ctx: CancellationToken,
    /// The latency of the writes of a leader, from the proposal to the answer.
    pub(crate) write_latency: LatencyHistogram,
    /// The latency of the appends of a follower.
    pub(crate) append_latency: LatencyHistogram,
    /// The checksum of the database, once it applied a control request. In every state, as Go's
    /// controllers: a member that diverges shows in it.
    pub(crate) checksum: SyncGauge,
    /// The CRC of the record of that request in the log.
    pub(crate) wal_checksum: SyncGauge,
    /// The database and the log since the files opened last, for the tests, which look at them in any
    /// state.
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) files: RefCell<Option<(WeakDbReader<F>, Log)>>,
}

/// What a shard has.
pub(crate) struct ShardInner<F: Fs + 'static, R: ReplicationProvider + 'static> {
    pub(crate) context: Rc<ShardContext<F, R>>,
    /// They track the changes that run, and the snapshots that load beside them. The context is a child of
    /// the director's, and the parent of those of the parts: once it is cancelled, the shard is closed, or
    /// closes. It answers no call from then on: another member may lead it since, and what this one has is
    /// then old. The shard alone has them: they cancel it as they are dropped.
    pub(crate) tasks: Tasks,
    /// One change at a time has it, in the order in which they came: the calls of `handler::control` and
    /// `handler::replication`. The clients and the status never take it, and nor do the parts of the shard,
    /// which the changes wait for.
    pub(crate) control: Mutex<()>,
    /// The state of the shard, which starts as [`NotMember`], without files. One that a change has closed stays here
    /// until the change has the [next one](Shard::change_state).
    pub(crate) state: RefCell<ShardState<F, R>>,
    /// The shards of the server that lead, where each [counts](Self::count) itself, as Go's director counts them.
    leaders_count: UpDownCounter,
    /// Those that are open and don't lead: followers, as Go's controllers count them.
    followers_count: UpDownCounter,
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardInner<F, R> {
    /// Counts the shard by the `state` that it gets, with a `change` of 1, or that it had, with -1.
    fn count(&self, state: &ShardState<F, R>, change: i64) {
        match &**state {
            ShardStateInner::Leader(_) => {
                self.leaders_count.add(change);
                self.context.config.leaders.add(change);
            }
            state if state.is_open() => self.followers_count.add(change),
            _ => {}
        }
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Drop for ShardInner<F, R> {
    /// A shard that is dropped without its close, as by a panic or a simulated crash, counts no more.
    fn drop(&mut self) {
        self.count(&self.state.borrow(), -1);
    }
}

/// The log and the database of a shard, open, with what is committed. A state takes them apart, and gives them
/// back as it closes: nothing works on them then, and the next state goes on with them. Who opens it closes and
/// deletes it too, which is the shard: a state only gives it back.
///
/// The two belong together, whenever the process dies: a snapshot that takes the place of the database makes
/// the log void as it does, and the next open removes that one first.
pub(crate) struct Storage<F: Fs> {
    pub(crate) log: Log,
    pub(crate) db: Db<F>,
    pub(crate) commit: CommitOffset,
}

impl<F: Fs> Storage<F> {
    /// Closes the log, and the database, once every reader of it is dropped, such as those of the reads in
    /// progress. Both close even if one fails to.
    pub(crate) async fn close(self) -> Result<(), ShardError> {
        let log = self.log.close().await;
        self.db.close().await?;
        log
    }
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
            .field("id", &self.inner.context.id)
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
        let context = Rc::new(ShardContext {
            id,
            namespace: namespace.to_owned(),
            config,
            ctx: tasks.ctx().clone(),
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
            #[cfg(any(test, feature = "test-util"))]
            files: RefCell::default(),
        });
        let state = ShardState::new(NotMember::new(&context, None).into());
        let inner = ShardInner {
            context,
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
            state: RefCell::new(state),
        };
        Shard {
            inner: Rc::new(inner),
        }
    }

    /// Closes the shard, as the server shuts down, and waits until its files are closed. One that fails
    /// to close is logged, and is closed all the same. The [`Director`](crate::Director) has each close in a task
    /// that goes on to its end: one that is cut leaves the files as they are.
    ///
    /// Closing it again does nothing. If both come at the same time, one can return before the files are closed.
    pub async fn close(&self) {
        // The change that runs ends, as do the snapshots that load, and the changes that wait hear that the shard
        // is closed
        self.inner.tasks.close().await;
        let state = self.inner.state.borrow().clone();
        // It has no files, or has closed already, by another close, or as a change panicked
        let Ok(storage) = state.close().await else {
            return;
        };
        self.change_state(NotMember::new(&self.inner.context, None).into());
        let id = self.inner.context.id;
        match storage.close().await {
            Ok(()) => tracing::info!(shard = id, "Closed the shard"),
            Err(error) => tracing::error!(shard = id, %error, "Closed the shard with error"),
        }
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
    ) -> Result<ShardState<F, R>, ShardError> {
        // Whoever closes a shard doesn't look for files that open later
        if self.inner.tasks.is_closing() {
            return Err(ShardError::Closed);
        }
        if !self.inner.state.borrow().is_open() {
            let context = &self.inner.context;
            let removed = context.config.databases.remove_snapshots(context.id).await;
            removed.map_err(ShardError::SnapshotRemovalFailed)?;
            let storage = context.open_storage(key_sorting).await?;
            tracing::info!(
                namespace = context.namespace,
                shard = context.id,
                term = storage.db.reader().term().number,
                commit_offset = storage.commit.committed().get(),
                "Opened the shard"
            );
            self.change_state(context.fenced(storage, None));
        }
        // It may close since
        if self.inner.tasks.is_closing() {
            return Err(ShardError::Closed);
        }
        Ok(self.inner.state.borrow().clone())
    }

    /// Puts `next`, which a change has just made, in the place of the state that the shard has, and counts the shard
    /// by it. Nothing waits between the two: the workers of `next` run already, and the others still see the state
    /// before, which has closed.
    pub(crate) fn change_state(&self, next: ShardStateInner<F, R>) {
        let next = ShardState::new(next);
        let before = self.inner.state.replace(next.clone());
        // The next one first: the ctl slot reads the leaders from its thread, and would see one too few
        self.inner.count(&next, 1);
        self.inner.count(&before, -1);
    }

    /// The state that the shard has now, for a call that doesn't wait for the changes. Nothing opens for it.
    ///
    /// # Errors
    ///
    /// [`ShardError::Closed`]: the shard is closed, or closes.
    pub(crate) fn current(&self) -> Result<ShardState<F, R>, ShardError> {
        if self.inner.tasks.is_closing() {
            return Err(ShardError::Closed);
        }
        Ok(self.inner.state.borrow().clone())
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardContext<F, R> {
    /// Opens the database, with the key sorting `key_sorting`, or with its own
    /// without one, then its log. They stay open from one state to the next: only a snapshot, or another key
    /// sorting, replaces them, and only a failure has them open again.
    ///
    /// The database opens first, and closes last: the log opens after the last entry that the database
    /// applied, so that its recovery discards only entries past that one, and has the database flushed
    /// before it trims.
    pub(crate) async fn open_storage(
        &self,
        key_sorting: Option<Encoder>,
    ) -> Result<Storage<F>, ShardError> {
        let ShardContext {
            id,
            namespace,
            config,
            ..
        } = self;
        let (databases, log_config) = (&config.databases, &config.log_config);
        let remove_log = async || {
            tracing::info!(
                namespace,
                shard = id,
                "Removing the wal of the replaced database"
            );
            let removed = Log::remove(log_config, namespace, *id).await;
            removed.map_err(|error| error.change_failed("failed to delete WAL"))
        };
        let finished = databases.finish_install(namespace, *id, remove_log);
        finished.await?;
        let db = databases.open(namespace, *id, key_sorting).await?;
        let applied = WatchedOffset::at(db.reader().applied_offset());
        let commit = CommitOffset::at(applied.get());
        // Weak: the database closes once its last reader is dropped, and whoever still has the log keeps
        // this with it
        let weak = db.reader().downgrade();
        // The database keeps no log of its own: a crash loses what its memtables hold, which it applies
        // again from this one. Once it has closed, it has nothing left to flush
        let flush = async move || match weak.upgrade() {
            Some(db) => db.flush().await.map_err(io::Error::other),
            None => Ok(()),
        };
        let log = Log::open(
            log_config,
            &config.log_buffer,
            namespace,
            *id,
            &applied,
            commit.committed(),
            flush,
        );
        match log.await {
            Ok(log) => {
                #[cfg(any(test, feature = "test-util"))]
                (self.files).replace(Some((db.reader().downgrade(), log.clone())));
                Ok(Storage { log, db, commit })
            }
            Err(error) => {
                let _ = db.close().await;
                Err(error)
            }
        }
    }

    /// The state of the shard with the files of `storage`: fenced in the term that the database recorded, or no
    /// member without one. The state before has closed, or its files just opened. If the member had followed the
    /// leader of a term by then, that is `followed`.
    pub(crate) fn fenced(
        self: &Rc<Self>,
        storage: Storage<F>,
        followed: Option<i64>,
    ) -> ShardStateInner<F, R> {
        let term = storage.db.reader().term().number;
        if term == INVALID_TERM {
            NotMember::new(self, Some(storage)).into()
        } else {
            // The coordinator can repeat a term whose leader the member follows already
            Fenced::new(self, storage, followed == Some(term)).into()
        }
    }

    /// The state with which the shard goes on after a failure closed its files: [fenced](Self::fenced), with what
    /// is on disk, and it still knows the commit offset that its leaders told it, `heard`. Without files if they
    /// don't open: the next change tries again.
    pub(crate) async fn recover(
        self: &Rc<Self>,
        heard: i64,
        followed: Option<i64>,
    ) -> ShardStateInner<F, R> {
        let (namespace, shard) = (&self.namespace, self.id);
        tracing::warn!(namespace, shard, "Recovering database after a failure");
        match self.open_storage(None).await {
            Ok(mut storage) => {
                storage.commit.hear(heard);
                self.fenced(storage, followed)
            }
            Err(error) => {
                tracing::error!(
                    namespace,
                    shard,
                    %error,
                    "Failed to recover database, the shard is closed until its next call"
                );
                NotMember::new(self, None).into()
            }
        }
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardRole for Shard<F, R> {
    fn role(&self) -> Role {
        self.inner.state.borrow().role()
    }
}

#[cfg(test)]
#[path = "test/shard/mod.rs"]
mod tests;
