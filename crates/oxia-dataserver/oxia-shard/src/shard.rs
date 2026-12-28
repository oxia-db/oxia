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

//! A shard on this server: what everyone holds of it, how it starts and closes, how the calls that change
//! it have its state in turn, and what it shows to those who don't wait for them.

use crate::state::State;
use std::cell::RefCell;
use std::fmt;
use std::panic::{AssertUnwindSafe, resume_unwind};
use std::rc::Rc;
use std::sync::Arc;

use futures_util::FutureExt;
use oxia_async::{CancellationToken, Tasks, promise};
use oxia_db::Database;
#[cfg(any(test, feature = "test-util"))]
use oxia_db::WeakDbReader;
use oxia_metrics::{
    LatencyHistogram, SyncGauge, Unit, UpDownCounter, labels_for_shard, new_latency_histogram,
    new_sync_gauge,
};
use roble::Fs;
use tokio::sync::{Mutex, OwnedMutexGuard};

use crate::error::ShardError;
use crate::log::LogReader;
use crate::replication::ReplicationProvider;
use crate::state::leader::Serving;
use crate::state::{Outcome, ShardState};
use crate::{DirectorConfig, LeaderCount, Role, ShardStatus};

/// A shard of a [`Director`](crate::Director), on this server, beside its other members on theirs. It
/// has the traits of all of its callers. The clients take what it shows, and the other calls
/// change it.
///
/// The calls of the coordinator and of the leaders of other servers open it, and move it from one
/// state to the next, one at a time, in the order in which they come. A call whose caller goes away before
/// its turn never starts, and one that has started goes on to its end, but for
/// [`become_leader`](crate::ShardControl::become_leader), which ends with its caller.
///
/// None waits for another server that may be gone while a call waits that the shard needs more: a later
/// [term](crate::ShardControl::new_term), the [deletion](crate::ShardControl::delete) of the shard, and the
/// next stream or [snapshot](crate::ShardReplication::install_snapshot) of its leader end that wait as they
/// come. The rest of the calls before them have their turn all the same.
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
    /// One change at a time has it, in the order in which they came. The clients and the status never take it.
    ///
    /// Only [`turn`](Shard::turn) and [`close`](Shard::close) lock it, and no part of the shard waits for
    /// either: they wait for the parts.
    /// An `Arc`, for a guard that a task holds.
    control: Arc<Mutex<()>>,
    /// What the shard is now.
    pub(crate) state: RefCell<StatePlace<F, R>>,
    /// What the calls wait for another server in, which may be gone: an election and a new follower for the
    /// other members, and a snapshot for its leader. A call that the shard needs more
    /// [ends](Shard::end_waits) it as it comes, and those that come from then on wait in the next one.
    pub(crate) waits: RefCell<CancellationToken>,
    /// The part of `waits` that the snapshots have, which the next stream of their leader ends too.
    pub(crate) installs: RefCell<CancellationToken>,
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
            StatePlace::Changing { role, term, log } => {
                Ok(ShardStatus::of_member(*role, *term, log))
            }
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
        let waits = ctx.child_token();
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
            control: Arc::default(),
            state: RefCell::new(StatePlace::Closed),
            installs: RefCell::new(waits.child_token()),
            waits: RefCell::new(waits),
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
    /// to close is logged, and is closed all the same. Closing it again does nothing.
    pub async fn close(&self) {
        let (tasks, shard) = (&self.inner.tasks, self.clone());
        // The change that runs ends, and those that wait hear that the shard is closed
        tasks.ctx().cancel();
        // Behind the one that runs, and to its end, even if the caller goes away
        tasks.spawn(async move { shard.close_files().await });
        tasks.close().await;
    }

    /// Closes the files, if they are open, once every reader of the database is dropped, such as those of
    /// the reads in progress. Both close even if one fails to, which nobody but the log hears of.
    async fn close_files(&self) {
        let _control = self.inner.control.lock().await;
        let StatePlace::Open(state) = self.put(StatePlace::Closed) else {
            return;
        };
        let (log, db, _) = state.stop().await;
        let log = log.close().await;
        match db.close().await.map_err(ShardError::from).and(log) {
            Ok(()) => tracing::info!(shard = self.inner.id, "Closed the shard"),
            Err(error) => {
                tracing::error!(shard = self.inner.id, %error, "Closed the shard with error");
            }
        }
    }

    /// Waits until the changes that came before have ended, for a call that changes the shard, which then has
    /// its state for as long as it holds what this returns. One whose caller goes away meanwhile never
    /// starts.
    ///
    /// The turn is given to the call, whether that looks or not: whoever calls the shard polls the call to
    /// its end, or drops it. One that does neither holds up the shard for ever.
    ///
    /// # Errors
    ///
    /// [`ShardError::Closed`]: the shard closes, or is deleted.
    pub(crate) async fn turn(&self) -> Result<OwnedMutexGuard<()>, ShardError> {
        let ctx = self.inner.tasks.ctx();
        let turn = ctx.run_until_cancelled(Arc::clone(&self.inner.control).lock_owned());
        // The lock can be got though the context is cancelled already: the call would open the files of a shard
        // that was deleted meanwhile, which nobody closes
        let turn = turn.await.filter(|_| !ctx.is_cancelled());
        turn.ok_or(ShardError::Closed)
    }

    /// Has the call `name`, in its `turn`, take the shard from its state to the next, by `make`.
    ///
    /// # Errors
    ///
    /// Those of `make`, and [`ShardError::Closed`]: the change panicked, or one before it failed, and
    /// left the files closed, for the next call to open.
    pub(crate) async fn with_state<T: 'static>(
        &self,
        turn: OwnedMutexGuard<()>,
        name: &'static str,
        term: i64,
        make: impl AsyncFnOnce(ShardState<F, R>, &Shard<F, R>) -> Outcome<F, R, T> + 'static,
    ) -> Result<T, ShardError> {
        let changed = self.run(turn, name, term, async move |shard| {
            let (next, result) = make(shard.take()?, shard).await;
            shard.put(next.map_or(StatePlace::Closed, StatePlace::Open));
            result
        });
        changed.await
    }

    /// Has the call `name`, in its `turn`, use the leader of the shard in `term`, by `make`. The files don't
    /// open for it: the shard wouldn't lead.
    ///
    /// # Errors
    ///
    /// Those of `make`, and of [`State::leader_in`], and [`ShardError::Closed`]: `make` panicked.
    pub(crate) async fn with_leader<T: 'static>(
        &self,
        turn: OwnedMutexGuard<()>,
        name: &'static str,
        term: i64,
        make: impl AsyncFnOnce(Rc<Serving<F, R>>) -> Result<T, ShardError> + 'static,
    ) -> Result<T, ShardError> {
        let used = self.run(turn, name, term, async move |shard| {
            let leader = match &*shard.inner.state.borrow() {
                StatePlace::Open(state) => state.leader_in(term)?,
                place => return Err(ShardError::NotLeader { role: place.role() }),
            };
            make(leader).await
        });
        used.await
    }

    /// Runs `make` on the place of the state in a task of the shard, to its end even if the caller goes away:
    /// its failure is then logged, with `name` and `term`, as nobody else hears of it.
    pub(crate) async fn run<T: 'static>(
        &self,
        turn: OwnedMutexGuard<()>,
        name: &'static str,
        term: i64,
        make: impl AsyncFnOnce(&Self) -> Result<T, ShardError> + 'static,
    ) -> Result<T, ShardError> {
        let (shard, (answer, answered)) = (self.clone(), promise());
        self.inner.tasks.spawn(async move {
            // Apart: the task has room for the largest change otherwise, and to move it takes most of a stack
            let made = AssertUnwindSafe(Box::pin(make(&shard))).catch_unwind();
            let result = made.await.unwrap_or_else(|panic| {
                // The files went with it
                shard.put(StatePlace::Closed);
                resume_unwind(panic)
            });
            if let Err(Err(error)) = answer.try_resolve(result) {
                tracing::warn!(shard = shard.inner.id, term, %error, "{name} failed");
            }
            // Only now, so that the caller hears the answer before the next change has its turn
            drop(turn);
        });
        answered.await.unwrap_or(Err(ShardError::Closed))
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Shard<F, R> {
    /// Why a change whose context is cancelled waits for another server no longer: the shard
    /// closes, or no one wants the change any more.
    pub(crate) fn interrupted(&self) -> ShardError {
        if self.inner.tasks.is_closing() {
            ShardError::Closed
        } else {
            ShardError::Cancelled
        }
    }

    /// Ends what the calls that have come wait for another server for, whether they have started or not.
    pub(crate) fn end_waits(&self) {
        let next = self.inner.tasks.ctx().child_token();
        self.inner.installs.replace(next.child_token()).cancel();
        self.inner.waits.replace(next).cancel();
    }

    /// Takes the state for a change, which puts the next one in its place.
    ///
    /// # Errors
    ///
    /// [`ShardError::Closed`]: the files aren't open, or a change panicked.
    fn take(&self) -> Result<ShardState<F, R>, ShardError> {
        let changing = match &*self.inner.state.borrow() {
            StatePlace::Open(state) => StatePlace::Changing {
                role: match state.role() {
                    Role::Leader => Role::Fenced,
                    role => role,
                },
                term: state.term(),
                log: state.log().clone(),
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
