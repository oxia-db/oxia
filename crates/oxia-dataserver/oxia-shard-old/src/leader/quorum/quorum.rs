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

//! The handle on the quorum of the term that this member leads.

use std::rc::Rc;
use std::time::Instant;

use buffa::Message;
use oxia_async::{CancellationToken, Promise as Given, Resolver, promise};
use oxia_proto::replication::{EntryId, LogEntry};
use roble::Fs;
use tokio::sync::mpsc;

use super::Proposal;
use super::actor::{Actor, Call, Channels, Proposed};
use super::proposal::Value;
use crate::error::ShardError;
use crate::log::{Log, LogReader};
use crate::replica::{Answers, Replica};
use crate::rpc::ReplicateStreamProvider;
use crate::shard::{Committed, ShardEnv};
use crate::tasks::Tasks;
use crate::{LogConfig, Promise, Role, ShardWriter};

/// How many proposals wait for the loop at most. Whoever makes one more waits for room.
pub(super) const MAX_WAITING_PROPOSALS: usize = 1024;

/// The quorum of the term that this member leads: the handle on its [loop](super::actor), which has
/// the log while the term lasts, and alone writes it.
///
/// A proposal is answered by the [`Replica`] of the leader, which applies its entry once it is
/// committed. The leader has the quorum, and ends it. Whoever proposes needs it until the loop has
/// the proposal: the promise of its answer goes on alone.
pub(crate) struct Quorum<F: Fs, R> {
    pub(super) env: Rc<ShardEnv<F, R>>,
    pub(super) term: i64,
    /// The log, for everyone who reads it.
    pub(super) reader: LogReader,
    /// Where the log ended when the member became the leader, which the truncation of the
    /// followers compares theirs with.
    pub(super) leader_head: EntryId,
    max_entry_size: usize,
    proposals: mpsc::Sender<Proposed>,
    calls: mpsc::UnboundedSender<Call<F, R>>,
    /// The loop, in the context of the term.
    pub(super) tasks: Tasks,
}

/// What a quorum starts with, for the leader: the handle on it, the answers of its proposals, for
/// the replica to give, and the log, which it gives back as it [closes](Quorum::close).
pub(crate) type Started<F, R> = (Quorum<F, R>, Answers, Given<Log>);

impl<F: Fs + 'static, R: ReplicateStreamProvider + 'static> Quorum<F, R> {
    /// Leads the term of `replica`, which applies the entries that it writes to `log`, in an
    /// ensemble of `replication_factor` members, none of which gets its entries yet. `leader_head`
    /// is where the log ends.
    pub(crate) fn start(
        ctx: CancellationToken,
        replica: &Replica<F, R>,
        log: Log,
        leader_head: EntryId,
        replication_factor: u32,
    ) -> Started<F, R> {
        let (started, actor) = Self::new(ctx, replica, log, leader_head, replication_factor);
        started.0.tasks.spawn(actor.run());
        started
    }

    /// The quorum of [`start`](Self::start), and its loop, which doesn't run yet.
    pub(super) fn new(
        ctx: CancellationToken,
        replica: &Replica<F, R>,
        log: Log,
        leader_head: EntryId,
        replication_factor: u32,
    ) -> (Started<F, R>, Actor<F, R>) {
        let env = Rc::clone(replica.env());
        let tasks = Tasks::new(env.config.runtime.clone(), ctx);
        let (calls, to_answer) = mpsc::unbounded_channel();
        let (proposals, to_append) = mpsc::channel(MAX_WAITING_PROPOSALS);
        let (to_apply, answers) = mpsc::unbounded_channel();
        let (give_back, given_back) = promise();
        let quorum = Quorum {
            term: replica.term().number,
            reader: log.reader().clone(),
            leader_head,
            max_entry_size: max_entry_size(&env.config.log_config),
            proposals,
            calls,
            tasks,
            env,
        };
        let channels = Channels {
            calls: to_answer,
            proposals: to_append,
            to_apply,
            give_back,
        };
        let ctx = quorum.tasks.ctx().clone();
        let actor = Actor::new(ctx, replica, log, replication_factor, channels);
        ((quorum, answers, given_back), actor)
    }
}

impl<F: Fs + 'static, R: 'static> Quorum<F, R> {
    /// The environment of the shard.
    pub(crate) fn env(&self) -> &ShardEnv<F, R> {
        &self.env
    }

    /// The term that this member leads.
    pub(crate) fn term(&self) -> i64 {
        self.term
    }

    /// The context of the term, cancelled once it ends.
    pub(crate) fn ctx(&self) -> &CancellationToken {
        self.tasks.ctx()
    }

    /// Has the loop append the entry of `value`.
    ///
    /// # Errors
    ///
    /// Those of [`write`](ShardWriter::write).
    async fn propose(&self, value: Value) -> Result<Promise<Committed>, ShardError> {
        let value = self.check_size(value)?;
        let (resolver, committed) = promise();
        let proposed = Proposed {
            value,
            proposed_at: Instant::now(),
            resolver,
        };
        let role = Role::Leader;
        let taken = self.proposals.send(proposed).await;
        taken.map_err(|_| ShardError::NotLeader { role })?;
        Ok(Promise::new(committed))
    }

    /// `value`, if its entry fits in a segment of the log. The loop checks it again, at the offset
    /// that it gives the entry: it can be a little larger there, and that of a session is made there.
    fn check_size(&self, value: Value) -> Result<Value, ShardError> {
        let Value::Encoded(value) = value else {
            return Ok(value);
        };
        let entry = LogEntry {
            term: self.term,
            offset: self.reader.next_offset(),
            value,
            timestamp: u64::MAX,
            ..LogEntry::default()
        };
        check_entry_size(&entry, self.max_entry_size)?;
        Ok(Value::Encoded(entry.value))
    }

    /// Has the loop answer the call that `call` makes.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`]: the term ended.
    pub(super) async fn call<T>(
        &self,
        call: impl FnOnce(Resolver<T>) -> Call<F, R>,
    ) -> Result<T, ShardError> {
        let (answer, answered) = promise();
        // A loop that has ended, or that ends, drops the call, and its answer with it
        let _ = self.calls.send(call(answer));
        let role = Role::Leader;
        answered.await.map_err(|_| ShardError::NotLeader { role })
    }

    /// What `look` finds in the loop, between two messages.
    ///
    /// # Errors
    ///
    /// Those of [`call`](Self::call).
    pub(super) async fn look<T: 'static>(
        &self,
        look: impl FnOnce(&Actor<F, R>) -> T + 'static,
    ) -> Result<T, ShardError> {
        let look = |answer: Resolver<T>| {
            let look = move |actor: &Actor<F, R>| answer.resolve(look(actor));
            Call::Look(Box::new(look))
        };
        self.call(look).await
    }

    /// Waits until the entries proposed so far are durable, or dropped by the log.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`]: the term ended.
    pub(crate) async fn settled(&self) -> Result<(), ShardError> {
        self.call(Call::Settle).await.map(drop)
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
            settled = self.settled() => settled,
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
        self.call(|answer| Call::Freeze { frozen, answer }).await
    }

    /// Waits until a majority of the members holds the entry at `offset`.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`]: the term ended.
    pub(crate) async fn held(&self, offset: i64) -> Result<(), ShardError> {
        self.call(|answer| Call::Hold { offset, answer }).await
    }

    /// Ends the term: takes no more proposals, stops sending the entries, and waits for
    /// those in flight. Returns the `log`, which it gives back, and which then ends where the
    /// member says it does.
    pub(crate) async fn close(&self, log: Given<Log>) -> Log {
        self.tasks.close().await;
        let log = log.await;
        log.expect("the loop that had the log panicked")
    }
}

impl<F: Fs + 'static, R: 'static> ShardWriter for Quorum<F, R> {
    type Request = Proposal;
    type Response = Committed;

    /// Appends the entry of `proposal`, and sends it to the followers once it is durable. The
    /// promise is what its apply does. A quorum that is frozen breaks it, as one whose term ends
    /// before it takes the proposal: the entry is in no log.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotLeader`]: the term ended.
    /// - [`ShardError::EntryTooLarge`]: the entry doesn't fit in a segment of the log.
    async fn write(&self, proposal: Proposal) -> Result<Promise<Committed>, ShardError> {
        self.propose(proposal.into_value()).await
    }
}

/// What an entry takes in a segment of the log beyond its bytes: the header of its record, in
/// the format of the Go WAL.
const ENTRY_OVERHEAD: u64 = 12;

/// The size of the largest entry, encoded, that a log of `config` takes: a segment, less what
/// the entry takes there beyond its bytes.
pub(super) fn max_entry_size(config: &LogConfig) -> usize {
    let size = config.segment_size - ENTRY_OVERHEAD;
    usize::try_from(size).unwrap_or(usize::MAX)
}

/// Checks that `entry`, encoded, is of at most `max` bytes.
///
/// # Errors
///
/// [`ShardError::EntryTooLarge`]: it isn't.
pub(super) fn check_entry_size(entry: &LogEntry, max: usize) -> Result<(), ShardError> {
    let size = entry.encoded_len() as usize;
    if size > max {
        return Err(ShardError::EntryTooLarge { size, max });
    }
    Ok(())
}

#[cfg(test)]
#[path = "../../test/leader/quorum/quorum.rs"]
pub(super) mod tests;
