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

use std::cell::{Cell, RefCell};
use std::fmt;
use std::panic::{AssertUnwindSafe, resume_unwind};
use std::rc::Rc;
use std::sync::Arc;

use futures_util::FutureExt;
use oxia_async::{CancellationToken, Tasks, promise};
#[cfg(any(test, feature = "test-util"))]
use oxia_db::WeakDbReader;
use oxia_db::{Database, INVALID_TERM};
use oxia_key::compare::Encoder;
use oxia_metrics::{
    LatencyHistogram, SyncGauge, Unit, UpDownCounter, labels_for_shard, new_latency_histogram,
    new_sync_gauge,
};
use roble::Fs;
use tokio::sync::{Mutex, OwnedMutexGuard};

use crate::director::CountedLeader;
use crate::error::ShardError;
use crate::log::LogReader;
use crate::replication::ReplicationProvider;
use crate::state::leader::{Leader, Serving};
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
pub struct Shard<F: Fs, R> {
    pub(crate) inner: Rc<ShardInner<F, R>>,
}

/// What a shard has.
pub(crate) struct ShardInner<F: Fs, R> {
    pub(crate) id: i64,
    /// The one of the call that made it, where its files are.
    pub(crate) namespace: String,
    /// The configuration of its director.
    pub(crate) config: Rc<DirectorConfig<F, R>>,
    /// The changes that run, and the close. The context is a child of the director's, and the parent of
    /// those of the parts: once it is cancelled, the shard is closed, or closes. It answers no call from then on:
    /// another member may lead it since, and what this one has is then old.
    pub(crate) tasks: Tasks,
    /// What the shard is. One change at a time has it, in the order in which they came, and leaves None if
    /// the files aren't open: no call opened them yet, or they didn't open again after a failure.
    ///
    /// Only [`turn`](Shard::turn) and [`close`](Shard::close) lock it, and no part of the shard waits for
    /// either: they wait for the parts.
    state: Arc<Mutex<Option<Box<ShardState<F, R>>>>>,
    /// What the calls wait for another server in, which may be gone: an election and a new follower for
    /// the other members, and a snapshot for its leader. A call that they would hold up for nothing
    /// [ends](Shard::end_waits) it as it comes, and the calls that come from then on wait in the next one.
    waits: RefCell<CancellationToken>,
    /// Whether the files opened once.
    pub(crate) has_opened: Cell<bool>,
    /// What the shard shows. A change of it leaves the one from before until its next state begins. A
    /// leader is the exception: it takes its own down before anything else as it stops, for its
    /// clients, and for a coordinator that checks that the shard has one.
    ///
    /// The leader's has a handle on the quorum, which has one on the shard: the close takes it down.
    pub(crate) view: RefCell<View<F, R>>,
    /// The context of the streams of the clients, as the one of Go's leader controller, in that of the
    /// shard: the streams go on across the terms that this member leads. Once the shard follows another
    /// leader, another takes its place, for the streams of the next time that it leads.
    pub(crate) streams: RefCell<Rc<CancellationToken>>,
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

/// What a shard shows to those who don't wait for its changes: the clients, and who asks for its
/// status.
pub(crate) enum View<F: Fs, R> {
    /// The files of the shard aren't open: it has no member here.
    Closed,
    /// A member that doesn't lead, with its log.
    Member {
        role: Role,
        term: i64,
        log: LogReader,
    },
    /// The leader, which serves the clients.
    Leader {
        serving: Rc<Serving<F, R>>,
        /// The shard counts as a leader for as long as it shows this. It isn't in `serving`, which a call
        /// can hold for longer.
        _counted: CountedLeader,
    },
}

impl<F: Fs, R> Clone for Shard<F, R> {
    fn clone(&self) -> Self {
        let inner = Rc::clone(&self.inner);
        Shard { inner }
    }
}

impl<F: Fs, R> fmt::Debug for Shard<F, R> {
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
        let waits = RefCell::new(ctx.child_token());
        let tasks = Tasks::new(ctx);
        let inner = ShardInner {
            id,
            namespace: namespace.to_owned(),
            config,
            view: RefCell::new(View::Closed),
            streams: RefCell::new(Rc::new(tasks.ctx().child_token())),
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
            #[expect(
                clippy::arc_with_non_send_sync,
                reason = "an owned guard of tokio's needs it, though the shard stays on its thread"
            )]
            state: Arc::default(),
            waits,
            has_opened: Cell::default(),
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
        let mut place = self.inner.state.lock().await;
        let Some(state) = place.take() else {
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
        self.become_closed();
    }

    /// Waits until the changes that came before have ended, for a call that changes the shard, which then has
    /// its state for as long as it holds what this returns. One whose caller goes away meanwhile never
    /// starts.
    ///
    /// # Errors
    ///
    /// [`ShardError::Closed`]: the shard closes, or is deleted.
    pub(crate) async fn turn(
        &self,
    ) -> Result<OwnedMutexGuard<Option<Box<ShardState<F, R>>>>, ShardError> {
        let ctx = self.inner.tasks.ctx();
        let turn = ctx.run_until_cancelled(Arc::clone(&self.inner.state).lock_owned());
        // The lock can be got though the context is cancelled already: the call would open the files of a
        // shard that was deleted meanwhile, which nobody closes
        let turn = turn.await.filter(|_| !ctx.is_cancelled());
        turn.ok_or(ShardError::Closed)
    }

    /// Has the call `name`, in its `turn`, take the shard from its state to the next, by `make`. It opens the
    /// files first if they aren't open, with `key_sorting` if the database is new.
    ///
    /// # Errors
    ///
    /// Those of `make`, and of the files, and [`ShardError::Closed`]: the shard closes, or the change
    /// panicked.
    pub(crate) async fn with_state<T: 'static>(
        &self,
        turn: OwnedMutexGuard<Option<Box<ShardState<F, R>>>>,
        (name, term): (&'static str, i64),
        key_sorting: Option<Encoder>,
        make: impl AsyncFnOnce(ShardState<F, R>, &Shard<F, R>) -> Outcome<F, R, T> + 'static,
    ) -> Result<T, ShardError> {
        let changed = self.run(turn, (name, term), async move |shard, place| {
            let state = match place.take() {
                Some(state) => state,
                None => Box::new(ShardState::open(shard, key_sorting).await?),
            };
            if shard.inner.tasks.is_closing() {
                *place = Some(state);
                return Err(ShardError::Closed);
            }
            let (next, result) = make(*state, shard).await;
            if next.is_none() {
                shard.become_closed();
            }
            *place = next.map(Box::new);
            result
        });
        changed.await
    }

    /// Has the call `name`, in its `turn`, use the leader of the shard in `term`, by `make`. The files don't
    /// open for it: the shard wouldn't lead.
    ///
    /// # Errors
    ///
    /// Those of `make`, and of [`ShardState::leader_in`], and [`ShardError::Closed`]: `make` panicked.
    pub(crate) async fn with_leader<T: 'static>(
        &self,
        turn: OwnedMutexGuard<Option<Box<ShardState<F, R>>>>,
        (name, term): (&'static str, i64),
        make: impl AsyncFnOnce(&Leader<F, R>) -> Result<T, ShardError> + 'static,
    ) -> Result<T, ShardError> {
        let used = self.run(turn, (name, term), async move |shard, place| {
            let Some(state) = place else {
                let role = Role::NotMember;
                return Err(ShardError::NotLeader { role });
            };
            make(state.leader_in(shard, term)?).await
        });
        used.await
    }

    /// Runs `make` on the place of the state in a task of the shard, to its end even if the caller goes away:
    /// its failure is then logged, with `name` and `term`, as nobody else hears of it.
    async fn run<T: 'static>(
        &self,
        mut turn: OwnedMutexGuard<Option<Box<ShardState<F, R>>>>,
        (name, term): (&'static str, i64),
        make: impl AsyncFnOnce(&Self, &mut Option<Box<ShardState<F, R>>>) -> Result<T, ShardError>
        + 'static,
    ) -> Result<T, ShardError> {
        let (shard, (answer, answered)) = (self.clone(), promise());
        self.inner.tasks.spawn(async move {
            // Apart: the task has room for the largest change otherwise, and to move it takes most of a stack
            let made = AssertUnwindSafe(Box::pin(make(&shard, &mut turn))).catch_unwind();
            let result = made.await.unwrap_or_else(|panic| {
                // The files went with it
                *turn = None;
                shard.become_closed();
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

impl<F: Fs, R> Shard<F, R> {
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
        self.inner.waits.replace(next).cancel();
    }

    /// What a call that comes now waits for another server in, until a later one [ends](Self::end_waits) it.
    pub(crate) fn wait_ctx(&self) -> CancellationToken {
        self.inner.waits.borrow().child_token()
    }

    pub(crate) fn role(&self) -> Role {
        match *self.inner.view.borrow() {
            View::Closed => Role::NotMember,
            View::Member { role, .. } => role,
            View::Leader { .. } => Role::Leader,
        }
    }

    /// Shows `view`, and counts the shard by it.
    fn show(&self, view: View<F, R>) {
        let count_of = |view: &View<F, R>| match view {
            View::Closed => None,
            View::Member { .. } => Some(&self.inner.followers_count),
            View::Leader { .. } => Some(&self.inner.leaders_count),
        };
        if let Some(count) = count_of(&view) {
            count.inc();
        }
        let before = self.inner.view.replace(view);
        if let Some(count) = count_of(&before) {
            count.dec();
        }
    }

    /// The files of the shard are closed.
    pub(crate) fn become_closed(&self) {
        self.show(View::Closed);
    }

    /// The shard has no term yet, and has `log`.
    pub(crate) fn become_not_member(&self, log: LogReader) {
        let (role, term) = (Role::NotMember, INVALID_TERM);
        self.show(View::Member { role, term, log });
    }

    /// The shard is fenced in `term`, with `log`.
    pub(crate) fn become_fenced(&self, term: i64, log: LogReader) {
        let role = Role::Fenced;
        self.show(View::Member { role, term, log });
    }

    /// The shard, which was fenced, has something of the leader of its term, which it follows from now
    /// on.
    pub(crate) fn become_follower(&self) {
        if let View::Member { role, .. } = &mut *self.inner.view.borrow_mut() {
            *role = Role::Follower;
        }
    }

    /// The shard leads, and serves its clients with `serving` from now on.
    pub(crate) fn become_leader_with(&self, serving: Serving<F, R>) {
        self.show(View::Leader {
            serving: Rc::new(serving),
            _counted: self.inner.leaders.count_one(),
        });
    }

    /// The leader refuses the writes of its clients from now on if `frozen`, for a split, or takes
    /// them again.
    pub(crate) fn set_frozen(&self, frozen: bool) {
        if let View::Leader { serving, .. } = &*self.inner.view.borrow() {
            serving.is_frozen.set(frozen);
        }
    }
}

impl<F: Fs + 'static, R: 'static> Shard<F, R> {
    /// The status of the shard, without the statistics of its database, which take a while.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotMember`]: the files of the shard aren't open.
    pub(crate) fn status(&self) -> Result<ShardStatus, ShardError> {
        match &*self.inner.view.borrow() {
            View::Closed => Err(ShardError::NotMember),
            View::Member { role, term, log } => Ok(ShardStatus {
                term: *term,
                role: *role,
                head_offset: log.next_offset() - 1,
                commit_offset: log.applied_offset(),
                // Only a leader reports them
                stats: None,
                term_features: None,
            }),
            View::Leader { serving, .. } => Ok(serving.status()),
        }
    }

    /// The term that the shard shows, or None if its files aren't open, and whether it leads.
    pub(crate) fn shown(&self) -> (Option<i64>, bool) {
        let term = self.status().ok().map(|status| status.term);
        (term, self.role() == Role::Leader)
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
        match &*self.inner.view.borrow() {
            View::Leader { serving, .. } => Ok(Rc::clone(serving)),
            // With the role of the shard, which tells the client where to go
            _ => Err(ShardError::NotLeader { role: self.role() }),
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
