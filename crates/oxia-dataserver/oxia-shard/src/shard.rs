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

//! A shard on this server: what everyone holds of it, how it starts and closes, and what it shows to
//! those who don't wait for its changes. [`Shard::change`] has how it changes.

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::{fmt, io};

use buffa::EnumValue;
use oxia_async::{CancellationToken, Resolver, Tasks, promise};
#[cfg(any(test, feature = "test-util"))]
use oxia_db::WeakDbReader;
use oxia_db::{Database, DatabaseReader, INVALID_TERM, Stats};
use oxia_key::compare::Encoder;
use oxia_metrics::{
    LatencyHistogram, SyncGauge, Unit, UpDownCounter, labels_for_shard, new_latency_histogram,
    new_sync_gauge,
};
use oxia_proto::replication::Feature;
use roble::Fs;
use tokio::sync::{Mutex, MutexGuard};

use crate::director::CountedLeader;
use crate::error::ShardError;
use crate::log::{Log, LogReader, WatchedOffset};
use crate::replication::ReplicationProvider;
use crate::state::leader::Serving;
use crate::state::{CommitOffset, OpenFiles, Outcome, ShardState};
use crate::{DirectorConfig, LeaderCount};

/// A shard of a [`Director`](crate::Director), on this server, beside its other members on theirs. It
/// has the traits of all of its callers. The clients take what it shows, and the other calls
/// change it.
///
/// The calls of the coordinator and of the leaders of other servers open it, and move it from one
/// state to the next, one at a time, in the order in which they come. A call goes on to its end even if
/// its caller goes away, but for [`become_leader`](crate::ShardControl::become_leader). One that waits is
/// refused once a later [term](crate::ShardControl::new_term) waits behind it, and one that runs ends
/// early for that, if it waits for another server. So it does for the
/// [deletion](crate::ShardControl::delete) of the shard, and for the next
/// [snapshot](crate::ShardReplication::install_snapshot) of the same leader.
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
    /// The changes, and the close. The context is a child of the director's, and the parent of those of
    /// the parts: once it is cancelled, the shard is closed, or closes. It answers no call from then on:
    /// another member may lead it since, and what this one has is then old.
    pub(crate) tasks: Tasks,
    /// What the shard is. One change at a time has it, in the order in which they came, and leaves None if
    /// the files aren't open: no call opened them yet, or they didn't open again after a failure.
    ///
    /// Only [`change`](Shard::change) and [`close`](Shard::close) lock it, and no part of the shard
    /// waits for either: they wait for the parts.
    state: Mutex<Option<Box<ShardState<F, R>>>>,
    /// The changes that were asked for, and haven't ended, in the order in which they came. A call
    /// that comes ends those that it makes void.
    changes: RefCell<Vec<Rc<Change>>>,
    /// Whether the files opened once.
    has_opened: Cell<bool>,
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

/// The role of a shard on this server, as Go's serving status.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    /// The shard has no term: its database recorded none, or it closed.
    NotMember,
    /// The shard is fenced in its term: it neither leads nor follows yet.
    Fenced,
    /// The shard follows the leader of its term.
    Follower,
    /// The shard leads its term.
    Leader,
}

/// The status of a shard.
#[derive(Clone, Debug, PartialEq)]
pub struct ShardStatus {
    /// The term of the shard.
    pub term: i64,
    /// The role of the shard in its term.
    pub role: Role,
    /// The offset of the last entry of the log: appended by a follower, synced
    /// by a leader.
    pub head_offset: i64,
    /// The offset of the last entry committed.
    pub commit_offset: i64,
    /// The statistics of the database, which only a leader with a database
    /// reports.
    pub stats: Option<Stats>,
    /// The features pinned by the term, which only a leader reports.
    pub term_features: Option<Vec<EnumValue<Feature>>>,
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

/// What a call asks a shard to change.
#[derive(Clone, Copy)]
pub(crate) struct Asked {
    pub(crate) call: Call,
    /// The term that the caller says, or [`INVALID_TERM`].
    pub(crate) term: i64,
    /// What a new term has the files open with, if the database is new.
    pub(crate) key_sorting: Option<Encoder>,
    /// Whether this binary supports the features that a new term pins: the shard refuses it otherwise.
    pub(crate) is_supported: bool,
}

/// The calls that change a shard, by their names in the logs, which are those of the server.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Call {
    // Of the coordinator
    NewTerm,
    BecomeLeader,
    AddFollower,
    RemoveObserver,
    FreezeShard,
    DeleteShard,
    // Of a leader on another server
    Truncate,
    Replicate,
    SendSnapshot,
}

/// A change that was asked for, and hasn't ended.
struct Change {
    asked: Asked,
    /// What it waits for its turn in, and for another server.
    ctx: CancellationToken,
    /// Once it runs: the term that it is of, its own or the shard's, the later one.
    runs_in: Cell<Option<i64>>,
    /// Why it is refused, if it is before its turn has come.
    refused: Cell<Option<ShardError>>,
}

/// The place of a change among those of its shard, from when it is asked for until it has ended,
/// however it does.
struct Turn<F: Fs + 'static, R: ReplicationProvider + 'static> {
    shard: Shard<F, R>,
    change: Rc<Change>,
    /// The term and the role that the shard had, while the change has its state: that is gone if the change
    /// panics.
    took: Option<(i64, Role)>,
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
            state: Mutex::default(),
            changes: RefCell::default(),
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
        let role = self.role();
        let (log, db, _) = state.stop().await;
        let log = log.close().await;
        match db.close().await.map_err(ShardError::from).and(log) {
            Ok(()) => tracing::info!(shard = self.inner.id, "Closed the shard"),
            Err(error) => {
                tracing::error!(shard = self.inner.id, %error, "Closed the shard with error");
            }
        }
        self.become_closed();
        self.count(Some(role), None);
    }

    /// Changes the shard by `make`, on its state, for the call that `asked`, and returns the
    /// answer: all the changes end in this one way.
    ///
    /// It waits for its turn, opens the files first if they aren't open, and goes on to its end even if
    /// the caller goes away, but for an election, which ends with its call, as Go's. What it waits for
    /// another server in is the context that `make` gets, which is cancelled once a later call makes the
    /// change void.
    ///
    /// # Errors
    ///
    /// Those of `make`, and of the files, and:
    ///
    /// - [`ShardError::Closed`]: the shard closes, or the change panicked.
    /// - [`ShardError::TermInvalid`]: a later term waits behind it.
    /// - [`ShardError::StreamEnded`]: the same, for a leader that doesn't say its term, or the
    ///   shard has a new leader meanwhile.
    /// - [`ShardError::NotLeader`]: only a leader takes the change, and the files aren't open.
    pub(crate) async fn change<T: 'static>(
        &self,
        asked: Asked,
        make: impl AsyncFnOnce(ShardState<F, R>, &Shard<F, R>, &CancellationToken) -> Outcome<F, R, T>
        + 'static,
    ) -> Result<T, ShardError> {
        let shard = self.clone();
        let ctx = shard.inner.tasks.ctx().child_token();
        if ctx.is_cancelled() {
            return Err(ShardError::Closed);
        }
        let is_election = asked.call == Call::BecomeLeader;
        let _ends_with_its_call = is_election.then(|| ctx.clone().drop_guard());
        let mut turn = Turn::new(self, asked, ctx);
        let (answer, answered) = promise();
        self.inner.tasks.spawn(async move {
            let ctx = turn.change.ctx.clone();
            let place = ctx.run_until_cancelled(shard.inner.state.lock()).await;
            let Some(mut place) = place.filter(|_| !ctx.is_cancelled()) else {
                let error = turn.refusal();
                return turn.answer(answer, Err(error));
            };
            if place.is_none() && asked.opens_files() {
                match Box::pin(shard.open_state(asked)).await {
                    Ok(state) => *place = Some(state),
                    Err(error) => return turn.answer(answer, Err(error)),
                }
                shard.count(None, Some(shard.role()));
            }
            let Some(state) = place.take() else {
                let role = Role::NotMember;
                return turn.answer(answer, Err(ShardError::NotLeader { role }));
            };
            let term = state.term();
            if let Err(error) = turn.start(term) {
                *place = Some(state);
                return turn.answer(answer, Err(error));
            }
            // Apart: a task has room for the largest change otherwise, and moving it about would take most
            // of a stack
            let outcome = Box::pin(make(*state, &shard, &ctx)).await;
            turn.end(place, outcome, answer);
        });
        answered.await.unwrap_or(Err(ShardError::Closed))
    }

    /// Ends the change that runs early, if another one makes it void. That can have been asked for
    /// before: the changes wait for their turn in the order in which their tasks start, which
    /// needn't be this one's.
    fn end_void(&self) {
        let changes = self.inner.changes.borrow();
        let Some(at) = changes
            .iter()
            .position(|change| change.runs_in.get().is_some())
        else {
            return;
        };
        let (before, running, after) = (&changes[..at], &changes[at], &changes[at + 1..]);
        if before
            .iter()
            .any(|other| other.asked.makes_void(running, false))
            || after
                .iter()
                .any(|other| other.asked.makes_void(running, true))
        {
            running.ctx.cancel();
        }
    }

    /// Counts the shard in the role `after`, and no longer in `before`, for the metrics. None is a shard
    /// whose files aren't open.
    fn count(&self, before: Option<Role>, after: Option<Role>) {
        let count_of = |role| match role {
            Role::Leader => &self.inner.leaders_count,
            Role::NotMember | Role::Fenced | Role::Follower => &self.inner.followers_count,
        };
        if let Some(role) = after {
            count_of(role).inc();
        }
        if let Some(role) = before {
            count_of(role).dec();
        }
    }

    /// The state of the shard, whose files the change that `asked` opens. The snapshots that a previous
    /// run left go first, unless the files opened in this one, which has its own.
    async fn open_state(&self, asked: Asked) -> Result<Box<ShardState<F, R>>, ShardError> {
        let ShardInner {
            id,
            namespace,
            config,
            has_opened,
            ..
        } = &*self.inner;
        if !has_opened.get() {
            let removed = config.databases.remove_snapshots(*id).await;
            removed.map_err(ShardError::SnapshotRemovalFailed)?;
        }
        let files = self.open_files(asked.key_sorting).await?;
        has_opened.set(true);
        let (_, db, commit) = &files;
        tracing::info!(
            namespace,
            shard = id,
            term = db.reader().term().number,
            commit_offset = commit.committed().get(),
            "Opened the shard"
        );
        Ok(Box::new(ShardState::new(self, files)))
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
}

impl Asked {
    pub(crate) fn new(call: Call, term: i64) -> Self {
        Asked {
            call,
            term,
            key_sorting: None,
            is_supported: true,
        }
    }

    /// Whether a shard whose files aren't open opens them for it. Not for one that only a leader takes.
    fn opens_files(self) -> bool {
        use Call::{AddFollower, FreezeShard, RemoveObserver};
        !matches!(self.call, AddFollower | RemoveObserver | FreezeShard)
    }

    /// The term that it fences the shard in, if it is after `term`, and if the shard takes it.
    fn new_term_after(self, term: i64) -> Option<i64> {
        let is_taken = self.call == Call::NewTerm && self.is_supported && self.term > term;
        is_taken.then_some(self.term)
    }

    /// Whether the change that is `running` ends for this one, which was asked for later or not,
    /// rather than wait for another server that may be gone. One that the shard would refuse ends
    /// nothing.
    ///
    /// - A later term: the member has to take part in the election.
    /// - The deletion of the shard: a split that starts over deletes members that may still be
    ///   installing a snapshot.
    /// - The next snapshot, or the next stream, of the leader whose snapshot it installs, as its
    ///   next stream takes the place of the one before: it gave up on the first, whose connection
    ///   may be dead, which the server only notices after two hours. One that doesn't say its term
    ///   may be of an earlier leader.
    fn makes_void(self, running: &Change, is_later: bool) -> bool {
        let Some(term) = running.runs_in.get() else {
            return false;
        };
        match self.call {
            Call::NewTerm => self.new_term_after(term).is_some(),
            Call::DeleteShard => self.term >= term,
            Call::Replicate | Call::SendSnapshot => {
                let is_install = running.asked.call == Call::SendSnapshot;
                is_later && is_install && self.term == term && self.term != INVALID_TERM
            }
            _ => false,
        }
    }

    /// Whether it is the stream or the snapshot of a leader that doesn't say its term.
    fn is_stream_without_term(self) -> bool {
        matches!(self.call, Call::Replicate | Call::SendSnapshot) && self.term == INVALID_TERM
    }

    fn is_of_coordinator(self) -> bool {
        !matches!(
            self.call,
            Call::Truncate | Call::Replicate | Call::SendSnapshot
        )
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Turn<F, R> {
    /// The place of the change that `asked`, behind all that wait, which waits in `ctx`.
    fn new(shard: &Shard<F, R>, asked: Asked, ctx: CancellationToken) -> Self {
        let change = Rc::new(Change {
            asked,
            ctx,
            runs_in: Cell::default(),
            refused: Cell::default(),
        });
        shard.inner.changes.borrow_mut().push(Rc::clone(&change));
        shard.end_void();
        Turn {
            shard: shard.clone(),
            change,
            took: None,
        }
    }

    /// Why the change is refused, whose context is cancelled before it has started.
    fn refusal(&self) -> ShardError {
        let refused = self.change.refused.take();
        refused.unwrap_or_else(|| self.shard.interrupted())
    }

    /// The change has its turn, on a shard in `term`, unless nobody wants it any more since the files
    /// opened, or a later term waits: the election needs this member, and the others are of earlier terms.
    fn start(&mut self, term: i64) -> Result<(), ShardError> {
        if self.change.ctx.is_cancelled() {
            return Err(self.refusal());
        }
        let (asked, changes) = (self.change.asked, &self.shard.inner.changes);
        let later = changes
            .borrow()
            .iter()
            .filter_map(|c| c.asked.new_term_after(term))
            .max();
        // One that says none is the next one, for a server without a coordinator
        let is_next_term = asked.call == Call::NewTerm && asked.term == INVALID_TERM;
        if let Some(current) = later.filter(|later| asked.term < *later && !is_next_term) {
            let term = asked.term;
            return Err(match asked.is_stream_without_term() {
                true => ShardError::StreamEnded,
                false => ShardError::TermInvalid { term, current },
            });
        }
        self.change.runs_in.set(Some(asked.term.max(term)));
        self.shard.end_void();
        self.took = Some((term, self.shard.role()));
        Ok(())
    }

    /// Ends the change with its outcome: the next state is in its `place`, or none if the files are closed,
    /// then the caller hears the answer, and only then the next change has its turn. A deletion ends the
    /// shard.
    fn end<T>(
        mut self,
        mut place: MutexGuard<'_, Option<Box<ShardState<F, R>>>>,
        (next, result): Outcome<F, R, T>,
        answer: Resolver<Result<T, ShardError>>,
    ) {
        let (shard, asked, before) = (self.shard.clone(), self.change.asked, self.took.take());
        if next.is_none() {
            shard.become_closed();
        }
        let after = next.as_ref().map(|next| (next.term(), shard.role()));
        shard.count(before.map(|(_, role)| role), after.map(|(_, role)| role));
        *place = next.map(Box::new);
        if asked.call == Call::DeleteShard && result.is_ok() {
            shard.inner.tasks.ctx().cancel();
        }
        // A leader of the later term calls this member only once the coordinator has had the answer: the
        // streams that wait and don't say their term are of earlier ones
        let is_later =
            after.is_some_and(|(term, _)| before.is_some_and(|(before, _)| term > before));
        let is_leader =
            |shows: Option<(i64, Role)>| shows.is_some_and(|(_, role)| role == Role::Leader);
        let has_become_leader = is_leader(after) && !is_leader(before);
        if asked.is_of_coordinator() && (is_later || has_become_leader) {
            let changes = shard.inner.changes.borrow();
            for waiting in changes.iter().filter(|c| c.asked.is_stream_without_term()) {
                waiting.refused.set(Some(ShardError::StreamEnded));
                waiting.ctx.cancel();
            }
        }
        self.answer(answer, result);
        drop(place);
    }

    /// Leaves the list, and gives `result` to the caller. A failure is logged if they are gone: nobody else
    /// hears of it.
    fn answer<T>(self, answer: Resolver<Result<T, ShardError>>, result: Result<T, ShardError>) {
        let (id, Asked { call, term, .. }) = (self.shard.inner.id, self.change.asked);
        drop(self);
        if let Err(Err(error)) = answer.try_resolve(result) {
            tracing::warn!(shard = id, term, %error, "{call:?} failed");
        }
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Drop for Turn<F, R> {
    fn drop(&mut self) {
        let mut changes = self.shard.inner.changes.borrow_mut();
        changes.retain(|change| !Rc::ptr_eq(change, &self.change));
        drop(changes);
        // It panicked, and its state went with it
        if let Some((_, role)) = self.took {
            self.shard.become_closed();
            self.shard.count(Some(role), None);
        }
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

    pub(crate) fn role(&self) -> Role {
        match *self.inner.view.borrow() {
            View::Closed => Role::NotMember,
            View::Member { role, .. } => role,
            View::Leader { .. } => Role::Leader,
        }
    }

    /// The files of the shard are closed.
    pub(crate) fn become_closed(&self) {
        self.inner.view.replace(View::Closed);
    }

    /// The shard has no term yet, and has `log`.
    pub(crate) fn become_not_member(&self, log: LogReader) {
        let (role, term) = (Role::NotMember, INVALID_TERM);
        self.inner.view.replace(View::Member { role, term, log });
    }

    /// The shard is fenced in `term`, with `log`.
    pub(crate) fn become_fenced(&self, term: i64, log: LogReader) {
        let role = Role::Fenced;
        self.inner.view.replace(View::Member { role, term, log });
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
        self.inner.view.replace(View::Leader {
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
