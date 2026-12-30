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

//! The quorum of the term that this member leads, which appends the entries.

use std::cell::{Cell, RefCell, RefMut};
use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Instant;

use buffa::Message;
use oxia_async::{CancellationToken, Resolver, Tasks, promise};
use oxia_metrics::{KeyValue, SyncGauge, Unit, labels_for_shard, new_sync_gauge};
use oxia_proto::replication::{EntryId, LogEntry};
use oxia_rt::yield_now;
use roble::Fs;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};

use super::members::Member;
use super::proposal::Value;
use super::settling::{InFlight, Settling};
use super::votes::Votes;
use super::{Proposal, ProposalWriter};
use crate::error::ShardError;
use crate::log::{Log, WatchedOffset};
use crate::shard::ShardContext;
use crate::state::CommitOffset;
use crate::state::apply_worker::PendingWrite;
use crate::state::leader::quorum::Committed;
use crate::transport::ReplicationProvider;
use crate::{LogConfig, Promise, Role};

/// How many writes the quorum takes at most that aren't applied yet. Whoever makes one more waits:
/// the clients, and the leader's own tasks as well, whose wait ends with the term at the latest.
///
/// A change of the shard must not wait for room: without a majority none may ever come, and the
/// change holds up the next term. So what a member writes while it becomes the leader never does. The
/// no-op and the features are the first writes of the term, which find room. The deletions of the
/// ephemeral records without a session can be many: they go past the limit ([`Quorum::propose`]), and
/// are bounded by the records that its database holds as the term begins, 1,000 of them to an entry.
///
/// It counts writes, not bytes: it doesn't bound those that wait for a disk that is stuck, which
/// nothing else counts either.
pub(in crate::state::leader) const MAX_UNAPPLIED_WRITES: usize = 4096;

/// How many entries are appended in a row at most, before the other tasks of the slot get their turn:
/// a client can have many writes ready, and nothing makes it wait.
pub(super) const MAX_APPENDS_IN_A_ROW: usize = 64;

/// The quorum of the term that this member leads. While the term lasts, it alone appends to the log: a call
/// appends the entry of its proposal itself, without a queue. [`Settling`] waits for
/// the disk.
///
/// A proposal is answered by the [`ApplyWorker`](crate::state::apply_worker::ApplyWorker) of the
/// leader, which applies its entry once it is committed. The leader has the quorum, and ends it.
pub(crate) struct Quorum<F: Fs + 'static, R: ReplicationProvider + 'static> {
    pub(super) shard: Rc<ShardContext<F, R>>,
    pub(super) term: i64,
    /// The log. Nothing of the quorum is on its way there once it has [closed](Self::close).
    pub(in crate::state::leader) log: Log,
    /// How far it is committed, for everyone who reads that.
    pub(crate) committed: WatchedOffset,
    /// Where the log ended when the member became the leader, which the truncation of the
    /// followers compares theirs with.
    pub(super) leader_head: EntryId,
    max_entry_size: usize,
    pub(super) state: Rc<RefCell<State>>,
    /// The appends that aren't settled yet, in the order of the log.
    in_flight: mpsc::UnboundedSender<InFlight>,
    /// The room for the writes that aren't applied yet. It closes with the term.
    room: Arc<Semaphore>,
    /// How many entries were appended since a caller last gave way.
    appends_in_a_row: Cell<usize>,
    /// The task of [`Settling`], in the context of the term.
    pub(super) tasks: Tasks,
}

/// What changes in a quorum while its term lasts.
///
/// Whoever borrows it waits for nothing meanwhile, and calls nothing that borrows it. To resolve a
/// promise, to start a task or to cancel one inside a borrow is fine: that only wakes tasks, which
/// run later.
pub(super) struct State {
    /// What is committed of the log. None once the term has ended.
    pub(super) commit: Option<CommitOffset>,
    /// The same from then on, with nothing in flight: only its task puts it here, as the last that it
    /// does, for [`close`](Quorum::close).
    pub(super) settled_commit: Option<CommitOffset>,
    pub(super) votes: Votes,
    /// Whether it refuses the writes, for a split.
    is_frozen: bool,
    /// Who waits for a majority to hold an entry, with its offset.
    pub(super) waiting: Vec<(i64, Resolver<()>)>,
    /// The members that get the entries, with the task of the sender of each.
    pub(super) senders: BTreeMap<Member, Tasks>,
    head_offset_gauge: SyncGauge,
    commit_offset_gauge: SyncGauge,
}

impl State {
    /// That of a term of `log`, whose leader has an ensemble of `replication_factor`, with the
    /// `labels` of the shard for its gauges.
    pub(super) fn new(
        labels: &[KeyValue],
        log: &Log,
        commit: CommitOffset,
        replication_factor: u32,
    ) -> Self {
        let gauge = |name, description| new_sync_gauge(name, description, Unit::NONE, labels);
        State {
            votes: Votes::new(replication_factor, log.durable_offset()),
            commit: Some(commit),
            settled_commit: None,
            is_frozen: false,
            waiting: Vec::new(),
            senders: BTreeMap::new(),
            head_offset_gauge: gauge("oxia_server_leader_head_offset", "The current head offset"),
            commit_offset_gauge: gauge(
                "oxia_server_leader_commit_offset",
                "The current commit offset",
            ),
        }
    }

    /// Commits the entries of the term that a majority holds, and tells those who wait for a
    /// majority.
    pub(super) fn count(&mut self) {
        let Some(commit) = &mut self.commit else {
            return;
        };
        if let Some(offset) = self.votes.committed() {
            commit.commit(offset);
        }
        self.head_offset_gauge.record(self.votes.durable_offset());
        self.commit_offset_gauge.record(commit.committed().get());
        let votes = &self.votes;
        let is_held = |(offset, _): &mut (i64, _)| votes.majority_holds(*offset);
        for (_, answer) in self.waiting.extract_if(.., is_held) {
            answer.resolve(());
        }
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Quorum<F, R> {
    /// Leads `term`, whose entries it writes to `log`, in an ensemble of `replication_factor`
    /// members, none of which gets its entries yet. `leader_head` is where the log ends. It comes
    /// with its writes that are durable, for the worker that applies them to finish.
    pub(crate) fn new(
        ctx: CancellationToken,
        shard: &Rc<ShardContext<F, R>>,
        term: i64,
        log: &Log,
        commit: CommitOffset,
        leader_head: EntryId,
        replication_factor: u32,
    ) -> (Self, mpsc::UnboundedReceiver<PendingWrite>) {
        let (quorum, writes, settling) = Self::with_worker_held_back(
            ctx,
            shard,
            term,
            log,
            commit,
            leader_head,
            replication_factor,
        );
        quorum.tasks.spawn(settling.settle_appends());
        (quorum, writes)
    }

    /// The quorum of [`new`](Self::new), and its worker, which hasn't started: a test runs it step by
    /// step.
    pub(super) fn with_worker_held_back(
        ctx: CancellationToken,
        shard: &Rc<ShardContext<F, R>>,
        term: i64,
        log: &Log,
        commit: CommitOffset,
        leader_head: EntryId,
        replication_factor: u32,
    ) -> (Self, mpsc::UnboundedReceiver<PendingWrite>, Settling<F, R>) {
        let labels = labels_for_shard(&shard.namespace, shard.id);
        let tasks = Tasks::new(ctx);
        let (in_flight, to_settle) = mpsc::unbounded_channel();
        let (to_apply, writes) = mpsc::unbounded_channel();
        let committed = commit.committed().clone();
        let mut state = State::new(&labels, log, commit, replication_factor);
        state.count();
        let state = Rc::new(RefCell::new(state));
        let room = Arc::new(Semaphore::new(MAX_UNAPPLIED_WRITES));
        let settling = Settling {
            ctx: tasks.ctx().clone(),
            shard: Rc::clone(shard),
            state: Rc::clone(&state),
            room: Arc::clone(&room),
            in_flight: to_settle,
            oldest: None,
            failed_offset: None,
            to_apply,
        };
        let quorum = Quorum {
            term,
            log: log.clone(),
            committed,
            leader_head,
            max_entry_size: max_entry_size(&shard.config.log_config),
            state,
            in_flight,
            room,
            appends_in_a_row: Cell::new(0),
            tasks,
            shard: Rc::clone(shard),
        };
        (quorum, writes, settling)
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Quorum<F, R> {
    /// The shard whose writes it takes.
    pub(crate) fn shard(&self) -> &ShardContext<F, R> {
        &self.shard
    }

    /// The term that this member leads.
    pub(crate) fn term(&self) -> i64 {
        self.term
    }

    /// The context of the term, cancelled once it ends.
    pub(crate) fn ctx(&self) -> &CancellationToken {
        self.tasks.ctx()
    }

    /// The state, to look at or to change, but not across an await.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`]: the term ended. From then on, only its task changes it.
    pub(super) fn state(&self) -> Result<RefMut<'_, State>, ShardError> {
        if self.tasks.is_closing() {
            return Err(NOT_LEADER);
        }
        Ok(self.state.borrow_mut())
    }

    /// As [`write`](ProposalWriter::write), without a wait for room: for the many deletions that a
    /// member may have to propose while it becomes the leader. Its shard takes no other change
    /// meanwhile, not even the next term, so they must not wait for a majority, which may never come.
    ///
    /// # Errors
    ///
    /// Those of [`write`](ProposalWriter::write).
    pub(crate) async fn propose(
        &self,
        proposal: Proposal,
    ) -> Result<Promise<Committed>, ShardError> {
        let committed = self.append(proposal.into_value(), Instant::now(), None)?;
        self.give_way().await;
        Ok(committed)
    }

    /// Appends the entry of `value`, proposed at `proposed_at`, at the next offset of the log. It
    /// keeps `room` until it is applied, or fails.
    fn append(
        &self,
        value: Value,
        proposed_at: Instant,
        room: Option<OwnedSemaphorePermit>,
    ) -> Result<Promise<Committed>, ShardError> {
        let state = self.state()?;
        if state.is_frozen {
            // The clients route their writes again, to the split children once the split completes
            return Err(NOT_LEADER);
        }
        let (shard, log) = (&self.shard, &self.log);
        // It goes back once an append fails: the log drops the entries after that one
        let offset = log.next_offset();
        let entry = LogEntry {
            term: self.term,
            offset,
            value: value.at(shard.id, offset),
            timestamp: oxia_rt::now_millis(),
            ..LogEntry::default()
        };
        let (size, max) = (entry.encoded_len() as usize, self.max_entry_size);
        if size > max {
            return Err(ShardError::EntryTooLarge { size, max });
        }
        tracing::debug!(
            namespace = shard.namespace,
            shard = shard.id,
            term = entry.term,
            offset = entry.offset,
            timestamp = entry.timestamp,
            "Appending proposal to WAL"
        );
        let append = log.append(&entry);
        let (resolver, committed) = promise();
        let write = PendingWrite {
            offset,
            proposed_at,
            resolver,
            _room: room,
        };
        // Its task takes them as long as the term lasts
        let _ = self.in_flight.send(InFlight::Entry { append, write });
        Ok(Promise::new(offset, committed))
    }

    /// Gives way to the other tasks of the slot, once enough entries were appended in a row.
    async fn give_way(&self) {
        let appends = self.appends_in_a_row.get() + 1;
        self.appends_in_a_row.set(appends % MAX_APPENDS_IN_A_ROW);
        if appends == MAX_APPENDS_IN_A_ROW {
            yield_now().await;
        }
    }

    /// Waits until the entries proposed so far are durable, or dropped by the log. Returns the
    /// offset of the last durable one.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`]: the term ended.
    pub(crate) async fn settle(&self) -> Result<i64, ShardError> {
        drop(self.state()?);
        let (reached, settled) = promise();
        let _ = self.in_flight.send(InFlight::Mark(reached));
        settled.await.map_err(|_| NOT_LEADER)
    }

    /// Waits until the write that `written` promises the answer of is durable.
    ///
    /// # Errors
    ///
    /// The log dropped it, or the term ended.
    pub(crate) async fn durable(&self, written: Promise<Committed>) -> Result<(), ShardError> {
        tokio::select! {
            biased;
            // Applied already, or dropped
            committed = written => committed.map(drop),
            settled = self.settle() => settled.map(drop),
        }
    }

    /// Refuses the new proposals, for a split, or takes them again. The members still
    /// get the entries of the log. Once frozen, every entry proposed before is durable:
    /// returns the offset of the last one, which the split children must reach.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`]: the term ended.
    pub(crate) async fn freeze(&self, frozen: bool) -> Result<i64, ShardError> {
        self.state()?.is_frozen = frozen;
        if !frozen {
            return Ok(self.state()?.votes.durable_offset());
        }
        self.settle().await
    }

    /// Checks that it takes writes. A client whose writes are frozen hears so at once: the answer of the append
    /// would come after those to its writes before it, which may wait for a majority until the term ends.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`]: the term ended, or the quorum is frozen.
    pub(crate) fn check_not_frozen(&self) -> Result<(), ShardError> {
        if self.state()?.is_frozen {
            return Err(NOT_LEADER);
        }
        Ok(())
    }

    /// Waits until a majority of the members holds the entry at `offset`.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`]: the term ended.
    pub(crate) async fn held(&self, offset: i64) -> Result<(), ShardError> {
        let (answer, held) = promise();
        {
            let mut state = self.state()?;
            if state.votes.majority_holds(offset) {
                return Ok(());
            }
            state.waiting.push((offset, answer));
        }
        held.await.map_err(|_| NOT_LEADER)
    }

    /// Ends the term: takes no more proposals, stops sending the entries, and waits for those in
    /// flight: the log then ends where the member says it does. Returns what is committed of it. It is only
    /// closed once.
    ///
    /// # Errors
    ///
    /// [`ShardError::Closed`]: its task panicked, and nobody knows what became of the entries in flight.
    pub(crate) async fn close(&self) -> Result<CommitOffset, ShardError> {
        self.tasks.close().await;
        let commit = self.state.borrow_mut().settled_commit.take();
        commit.ok_or(ShardError::Closed)
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ProposalWriter for Quorum<F, R> {
    /// Appends the entry of `proposal`, once there is room among the writes that aren't applied
    /// yet, and sends it to the followers once it is durable. The promise is what its apply does.
    /// On an error, the entry is in no log.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotLeader`]: the term ended, or the quorum is frozen.
    /// - [`ShardError::EntryTooLarge`]: the entry doesn't fit in a segment of the log.
    async fn write(&self, proposal: Proposal) -> Result<Promise<Committed>, ShardError> {
        let proposed_at = Instant::now();
        self.check_not_frozen()?;
        let room = Arc::clone(&self.room).acquire_owned().await;
        let room = room.map_err(|_| NOT_LEADER)?;
        let committed = self.append(proposal.into_value(), proposed_at, Some(room))?;
        self.give_way().await;
        Ok(committed)
    }
}

/// What whoever asks a quorum hears once its term ended, or while it is frozen.
const NOT_LEADER: ShardError = ShardError::NotLeader { role: Role::Leader };

/// What an entry takes in a segment of the log beyond its bytes: the header of its record, in
/// the format of the Go WAL.
const ENTRY_OVERHEAD: u64 = 12;

/// The size of the largest entry, encoded, that a log of `config` takes: a segment, less what
/// the entry takes there beyond its bytes.
fn max_entry_size(config: &LogConfig) -> usize {
    let size = config.segment_size - ENTRY_OVERHEAD;
    usize::try_from(size).unwrap_or(usize::MAX)
}

#[cfg(test)]
#[path = "../../../test/state/leader/quorum/quorum.rs"]
pub(super) mod tests;
