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
use oxia_db::WeakDbReader;
use oxia_db::{Database, DatabaseReader};
use oxia_key::compare::Encoder;
use oxia_metrics::{
    LatencyHistogram, SyncGauge, Unit, UpDownCounter, labels_for_shard, new_latency_histogram,
    new_sync_gauge,
};
use roble::Fs;
use tokio::sync::Mutex;

use crate::error::ShardError;
use crate::log::{Log, LogReader, WatchedOffset};
use crate::replication::ReplicationProvider;
use crate::state::ShardState;
use crate::state::State;
use crate::state::leader::Serving;
use crate::state::{CommitOffset, OpenFiles};
use crate::{DirectorConfig, LeaderCount, Role, ShardStatus};

/// A shard of a [`Director`](crate::Director), on this server, beside its other members on theirs. It
/// has the traits of all of its callers. The clients take what it shows, and the other calls
/// change it.
///
/// The calls of the coordinator and of the leaders of other servers open it, and move it from one
/// state to the next, one at a time, in the order in which they come. Each goes on to its end also if its
/// caller goes away, but for [`become_leader`](crate::ShardControl::become_leader) and
/// [`add_follower`](crate::ShardControl::add_follower), which end with their call.
///
/// None waits for another server while a call waits that the shard needs more: a later
/// [term](crate::ShardControl::new_term) and the [deletion](crate::ShardControl::delete) of the shard
/// end that wait as they come. The calls that wait before them have their turn all the
/// same.
///
/// Once it is [closed](Self::close), or [deleted](crate::ShardControl::delete), or once its director
/// closes or is dropped, it refuses every call, with [`ShardError::Closed`].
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
    /// The changes that run, and the close. The context is a child of the director's, and the parent of
    /// those of the parts: once it is cancelled, the shard is closed, or closes. It answers no call from then on:
    /// another member may lead it since, and what this one has is then old.
    pub(crate) tasks: Tasks,
    /// One change at a time has it, in the order in which they came: the calls of `handler::control` and
    /// `handler::replication`. The clients and the status never take it, and nor do the parts of the shard,
    /// which the changes wait for.
    pub(crate) control: Mutex<()>,
    /// What the shard is now.
    pub(crate) state: RefCell<StatePlace<F, R>>,
    /// The latency of the writes of a leader, from the proposal to the answer.
    pub(crate) write_latency: LatencyHistogram,
    /// The latency of the appends of a follower.
    pub(crate) append_latency: LatencyHistogram,
    /// The checksum of the database, once it applied a control request. In every state, as Go's
    /// controllers: a member that diverges shows in it.
    pub(crate) checksum: SyncGauge,
    /// The CRC of the record of that request in the log.
    pub(crate) wal_checksum: SyncGauge,
    /// Counts the shards of the slot that lead.
    pub(crate) leaders: LeaderCount,
    /// Where the shard counts itself: one that is open and doesn't lead is a follower, as Go's controllers
    /// count.
    leaders_count: Rc<UpDownCounter>,
    followers_count: Rc<UpDownCounter>,
    /// The database and the log since the files opened last, for the tests, which look at them in any
    /// state.
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) files: RefCell<Option<(WeakDbReader<F>, LogReader)>>,
}

/// Where a shard has its state, for its changes, and for those who don't wait for them: the clients, and who
/// asks for the status.
pub(crate) enum StatePlace<F: Fs + 'static, R: ReplicationProvider + 'static> {
    /// The files of the shard aren't open: no call opened them yet, or they didn't open again after a
    /// failure. The next change opens them.
    Closed,
    /// A change has the state, until it puts the next one here. The others see the shard as it was, but for
    /// a leader, which they see fenced: it takes no more of its clients, and a coordinator that checks that
    /// the shard has one doesn't take it for that. After a change that panicked, it stays.
    Changing {
        role: Role,
        term: i64,
        log: LogReader,
        /// What the change waits for another server in, which may be gone.
        ctx: CancellationToken,
    },
    /// The files are open.
    Open(ShardState<F, R>),
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> StatePlace<F, R> {
    pub(crate) fn role(&self) -> Role {
        match self {
            StatePlace::Closed => Role::NotMember,
            StatePlace::Changing { role, .. } => *role,
            StatePlace::Open(state) => state.role(),
        }
    }

    /// The status of the shard, without the statistics of its database, which take a while.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotMember`]: the files of the shard aren't open.
    pub(crate) fn status(&self) -> Result<ShardStatus, ShardError> {
        match self {
            StatePlace::Closed => Err(ShardError::NotMember),
            StatePlace::Changing {
                role, term, log, ..
            } => Ok(ShardStatus::of_member(*role, *term, log)),
            StatePlace::Open(state) => Ok(state.status()),
        }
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
            .field("id", &self.inner.id)
            .finish_non_exhaustive()
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Shard<F, R> {
    /// The shard `id` of `namespace`, of the director of `config`, which no call opened yet. `ctx`
    /// is its context, whose parent ends it. It counts itself in `leaders_count` or in
    /// `followers_count`, and in `leaders` while it serves its clients.
    pub(crate) fn new(
        ctx: CancellationToken,
        id: i64,
        namespace: &str,
        config: Rc<DirectorConfig<F, R>>,
        leaders: LeaderCount,
        leaders_count: Rc<UpDownCounter>,
        followers_count: Rc<UpDownCounter>,
    ) -> Self {
        let labels = labels_for_shard(namespace, id);
        let latency = |name, description| new_latency_histogram(name, description, &labels);
        let gauge = |name, description| new_sync_gauge(name, description, Unit::NONE, &labels);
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
            leaders,
            control: Mutex::default(),
            state: RefCell::new(StatePlace::Closed),
            leaders_count,
            followers_count,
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
    /// Closing it again does nothing: of two closes at once, the second returns before the files are closed.
    /// Whoever closes a shard waits for the end of it: a close that is dropped halfway leaves the files open.
    pub async fn close(&self) {
        // The change that runs ends, and those that wait hear that the shard is closed
        self.inner.tasks.close().await;
        if let StatePlace::Open(state) = self.put(StatePlace::Closed) {
            state.close(self).await;
        }
    }

    /// Opens the database of the shard, in its namespace, with the key sorting `key_sorting`, or with its
    /// own without one, then its log. They stay open from one state to the next: only a snapshot, or
    /// another key sorting, replaces them, and only a failure has them open again.
    ///
    /// The database opens first, and closes last: the log opens after the last entry that the database
    /// applied, so that its recovery discards only entries past that one, and has the database flushed
    /// before it trims.
    ///
    /// The two belong together, whenever the process dies: a snapshot that takes the place of the
    /// database makes the log void as it does, and the next open removes that one first.
    pub(crate) async fn open_files(
        &self,
        key_sorting: Option<Encoder>,
    ) -> Result<OpenFiles<F>, ShardError> {
        let ShardInner {
            id,
            namespace,
            config,
            ..
        } = &*self.inner;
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
        // Weak: the database closes once its last reader is dropped, and whoever still reads the log keeps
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
                (self.inner.files).replace(Some((db.reader().downgrade(), log.reader().clone())));
                Ok((log, db, commit))
            }
            Err(error) => {
                let _ = db.close().await;
                Err(error)
            }
        }
    }

    /// Takes the state for a change that has the control, which then [puts](Self::put) the next one in its
    /// place, and which waits for another server only as long as `ctx` lasts. The files open first if they
    /// aren't open, the database with `key_sorting` if it is new.
    ///
    /// # Errors
    ///
    /// [`ShardError::Closed`]: the shard closes, or is deleted, or a change panicked;
    /// [`ShardError::Cancelled`]: `ctx` is cancelled already; and those of the files.
    pub(crate) async fn take(
        &self,
        ctx: CancellationToken,
        key_sorting: Option<Encoder>,
    ) -> Result<ShardState<F, R>, ShardError> {
        // Whoever closes a shard doesn't look for files that open later
        if self.inner.tasks.is_closing() {
            return Err(ShardError::Closed);
        }
        // Its call is gone. A leader that steps down for it would do so for nothing
        if ctx.is_cancelled() {
            return Err(ShardError::Cancelled);
        }
        let is_closed = matches!(&*self.inner.state.borrow(), StatePlace::Closed);
        if is_closed {
            let state = ShardState::open(self, key_sorting).await?;
            self.put(StatePlace::Open(state));
        }
        let changing = match &*self.inner.state.borrow() {
            StatePlace::Open(state) => StatePlace::Changing {
                role: match state.role() {
                    Role::Leader => Role::Fenced,
                    role => role,
                },
                term: state.term(),
                log: state.log().clone(),
                ctx,
            },
            _ => return Err(ShardError::Closed),
        };
        match self.put(changing) {
            StatePlace::Open(state) => Ok(state),
            _ => Err(ShardError::Closed),
        }
    }

    /// Puts `next` in the place of the state, and gives what was there. The shard counts as a leader, or, as
    /// Go's controllers, as a follower if it is open and doesn't lead.
    pub(crate) fn put(&self, next: StatePlace<F, R>) -> StatePlace<F, R> {
        let count_of = |place: &StatePlace<F, R>| match place {
            StatePlace::Closed => None,
            StatePlace::Open(ShardState::Leader(_)) => Some(&self.inner.leaders_count),
            StatePlace::Changing { .. } | StatePlace::Open(_) => Some(&self.inner.followers_count),
        };
        if let Some(count) = count_of(&next) {
            count.inc();
        }
        let before = self.inner.state.replace(next);
        if let Some(count) = count_of(&before) {
            count.dec();
        }
        before
    }

    /// Ends what the change that runs waits for another server for, as a call comes that the shard needs more: a
    /// later term, whose election may need this member, or its deletion. It would wait for all of a
    /// snapshot otherwise, from a leader that the coordinator doesn't reach.
    ///
    /// It doesn't reach those that wait before that call, such as the next snapshot of that leader. The
    /// coordinator gives up on its call after 30 s, and the next one finds that snapshot under way.
    pub(crate) fn interrupt(&self) {
        match &*self.inner.state.borrow() {
            StatePlace::Changing { ctx, .. } => ctx.cancel(),
            // It may wait for a follower that joins, and the term ends anyway
            StatePlace::Open(ShardState::Leader(leader)) => leader.serving.quorum.ctx().cancel(),
            StatePlace::Closed | StatePlace::Open(_) => {}
        }
    }

    /// What the leader of the shard in `term` has, for a change that has the control, and that leaves the state
    /// where it is. The files don't open for it: the shard wouldn't lead.
    ///
    /// # Errors
    ///
    /// [`ShardError::Closed`]: the shard closes, or is deleted; and those of [`State::leader_in`].
    pub(crate) fn leader_in(&self, term: i64) -> Result<Rc<Serving<F, R>>, ShardError> {
        if self.inner.tasks.is_closing() {
            return Err(ShardError::Closed);
        }
        match &*self.inner.state.borrow() {
            StatePlace::Open(state) => state.leader_in(term),
            place => Err(ShardError::NotLeader { role: place.role() }),
        }
    }

    /// The term that the shard shows, or None if its files aren't open, and whether it leads.
    pub(crate) fn shown(&self) -> (Option<i64>, bool) {
        let place = self.inner.state.borrow();
        let term = place.status().ok().map(|status| status.term);
        (term, place.role() == Role::Leader)
    }

    /// What the leader of the shard serves its clients with. A read goes on with it while the shard
    /// changes, and may hold it while it waits for the disk: the files close after the read. What
    /// waits for anything else takes the part that it needs first, as the files would wait for it too.
    ///
    /// # Errors
    ///
    /// - [`ShardError::Closed`]: the shard is closed, or closes.
    /// - [`ShardError::NotLeader`]: the shard doesn't lead.
    pub(crate) fn leader(&self) -> Result<Rc<Serving<F, R>>, ShardError> {
        if self.inner.tasks.is_closing() {
            return Err(ShardError::Closed);
        }
        match &*self.inner.state.borrow() {
            StatePlace::Open(ShardState::Leader(leader)) => Ok(Rc::clone(&leader.serving)),
            // With the role of the shard, which tells the client where to go
            place => Err(ShardError::NotLeader { role: place.role() }),
        }
    }

    /// The [leader](Self::leader), for a call that writes. A client whose writes are frozen hears so
    /// at once: the answer of the quorum would come after those to its writes before it, which may
    /// wait for a majority until the term ends.
    ///
    /// # Errors
    ///
    /// Those of [`leader`](Self::leader), also while the writes are frozen.
    pub(crate) fn writer(&self) -> Result<Rc<Serving<F, R>>, ShardError> {
        let leader = self.leader()?;
        if leader.is_frozen.get() {
            return Err(ShardError::NotLeader { role: Role::Leader });
        }
        Ok(leader)
    }
}

#[cfg(test)]
#[path = "test/shard/mod.rs"]
mod tests;
