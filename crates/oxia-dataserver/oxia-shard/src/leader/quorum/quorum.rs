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

//! The quorum of the term that this member leads: its proposals, and what makes them
//! durable.

use std::cell::{Cell, RefCell, RefMut};
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::Instant;

use buffa::Message;
use fanwal::Append;
use oxia_async::{CancellationToken, Resolver, Tasks, promise};
use oxia_proto::replication::{EntryId, LogEntry};
use roble::Fs;
use tokio::sync::mpsc;

use super::downstream::Downstream;
use super::members::Member;
use super::{Proposal, Votes};
use crate::error::ShardError;
use crate::log::{Log, LogReader};
use crate::replica::{Answer, Answers, Replica};
use crate::shard::{Committed, ShardEnv};
use crate::{LogConfig, Promise, Role, ShardWriter};

/// The quorum of the term that this member leads. It has the log while the term lasts, and alone
/// writes it: it gives the entries their offsets, sends them to the followers, counts who holds
/// them, and moves the quorum commit offset once a majority does.
///
/// A proposal is answered by the [`Replica`] of the leader, which applies its entry once it is
/// committed.
pub(crate) struct Quorum<F: Fs, R> {
    pub(super) env: Rc<ShardEnv<F, R>>,
    pub(super) term: i64,
    /// The log, until the quorum [closes](Self::close).
    log: RefCell<Option<Log>>,
    /// For everyone who reads it meanwhile.
    pub(super) reader: LogReader,
    /// Where the log ended when the member became the leader, which the truncation of the
    /// followers compares theirs with.
    pub(super) leader_head: EntryId,
    max_entry_size: usize,
    pub(super) votes: Rc<Votes>,
    /// The members that get the entries.
    pub(super) downstreams: RefCell<BTreeMap<Member, Downstream>>,
    /// What the task that settles the appends waits for.
    appended: mpsc::UnboundedSender<Appended>,
    frozen: Cell<bool>,
    pub(super) tasks: Tasks,
}

/// What the quorum appended.
enum Appended {
    /// An entry, and who waits for it to be applied.
    Entry { append: Append, answer: Answer },
    /// Nothing: the promise is kept once every entry before it is settled.
    Settled(Resolver<()>),
}

impl<F: Fs + 'static, R: 'static> Quorum<F, R> {
    /// Leads the term of `replica`, which applies the entries that it writes to `log`, in an
    /// ensemble of `replication_factor` members, none of which gets its entries yet. `leader_head`
    /// is where the log ends. Returns the answers of its proposals too, for the replica to give.
    pub(crate) fn new(
        ctx: CancellationToken,
        replica: &Replica<F, R>,
        mut log: Log,
        leader_head: EntryId,
        replication_factor: u32,
    ) -> (Self, Answers) {
        let env = replica.env();
        let tasks = Tasks::new(env.config.runtime.clone(), ctx);
        let votes = Votes::new(
            &env.namespace,
            env.shard,
            replication_factor,
            log.reader().durable_offset(),
            log.quorum_commit(),
        );
        let (appended, to_settle) = mpsc::unbounded_channel();
        let (to_apply, answers) = mpsc::unbounded_channel();
        tasks.spawn(settle(
            tasks.ctx().clone(),
            Rc::clone(env),
            to_settle,
            Rc::clone(&votes),
            to_apply,
        ));
        let quorum = Quorum {
            env: Rc::clone(env),
            term: replica.term().number,
            reader: log.reader().clone(),
            log: RefCell::new(Some(log)),
            max_entry_size: max_entry_size(&env.config.log_config),
            leader_head,
            votes,
            downstreams: RefCell::default(),
            appended,
            frozen: Cell::new(false),
            tasks,
        };
        (quorum, answers)
    }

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

    /// The log, to append to it.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`]: the term ended, or the quorum is frozen. The clients route their
    /// writes again: to the next leader, or to the split children, once the split completes.
    fn writable(&self) -> Result<RefMut<'_, Log>, ShardError> {
        let is_writable = !self.tasks.ctx().is_cancelled() && !self.frozen.get();
        let log = self.log.borrow_mut();
        let log = RefMut::filter_map(log, |log| log.as_mut().filter(|_| is_writable));
        let role = Role::Leader;
        log.map_err(|_| ShardError::NotLeader { role })
    }

    /// Appends the entry of the value that `value` gives for its offset.
    ///
    /// # Errors
    ///
    /// Those of [`write`](ShardWriter::write).
    fn append(&self, value: impl FnOnce(i64) -> Vec<u8>) -> Result<Promise<Committed>, ShardError> {
        let mut log = self.writable()?;
        let env = &self.env;
        let proposed_at = Instant::now();
        let offset = log.reader().next_offset();
        let entry = LogEntry {
            term: self.term,
            offset,
            value: value(offset),
            timestamp: env.now_millis(),
            ..LogEntry::default()
        };
        tracing::debug!(
            namespace = env.namespace,
            shard = env.shard,
            term = entry.term,
            offset = entry.offset,
            timestamp = entry.timestamp,
            "Appending proposal to WAL"
        );
        let (size, max) = (entry.encoded_len() as usize, self.max_entry_size);
        if size > max {
            return Err(ShardError::EntryTooLarge { size, max });
        }
        let append = log.append(&entry);
        let (resolver, committed) = promise();
        let answer = Answer::new(offset, proposed_at, resolver);
        // The task takes them until the term ends, and then those left
        let _ = self.appended.send(Appended::Entry { append, answer });
        Ok(Promise::new(committed))
    }

    /// Waits until the entries proposed so far are durable, or dropped by the log.
    pub(crate) async fn settled(&self) {
        let (resolver, settled) = promise();
        let _ = self.appended.send(Appended::Settled(resolver));
        // Broken once the term ended, with every entry settled
        let _ = settled.await;
    }

    /// Waits until the write that `written` promises the answer of is durable.
    ///
    /// # Errors
    ///
    /// The log dropped it.
    pub(crate) async fn durable(&self, written: Promise<Committed>) -> Result<(), ShardError> {
        tokio::select! {
            biased;
            // Applied already, or dropped
            committed = written => committed.map(drop),
            () = self.settled() => Ok(()),
        }
    }

    /// Refuses the new proposals, for a split, or takes them again. The members still
    /// get the entries of the log. Once frozen, every entry proposed before is durable:
    /// returns the offset of the last one, which the split children must reach.
    pub(crate) async fn freeze(&self, frozen: bool) -> i64 {
        self.frozen.set(frozen);
        if frozen {
            self.settled().await;
        }
        self.head_offset()
    }

    /// The last entry that this member made durable.
    pub(crate) fn head_offset(&self) -> i64 {
        self.votes.durable_offset()
    }

    /// Whether a majority of the members holds the entry at `offset`.
    pub(crate) fn majority_holds(&self, offset: i64) -> bool {
        self.votes.majority_holds(offset)
    }

    /// Ends the term: takes no more proposals, stops sending the entries, and waits for
    /// those in flight. Returns the log, which then ends where the member says it does.
    pub(crate) async fn close(&self) -> Log {
        self.tasks.ctx().cancel();
        let downstreams = self.downstreams.take();
        for downstream in downstreams.into_values() {
            downstream.close().await;
        }
        self.tasks.close().await;
        let log = self.log.take();
        log.expect("the leader closes its quorum once")
    }
}

impl<F: Fs + 'static, R: 'static> ShardWriter for Quorum<F, R> {
    type Request = Proposal;
    type Response = Committed;

    /// Appends the entry of `proposal`, and sends it to the followers once it is durable. The
    /// promise is what its apply does.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotLeader`]: the term ended, or the quorum is frozen.
    /// - [`ShardError::EntryTooLarge`]: the entry doesn't fit in a segment of the log.
    async fn write(&self, proposal: Proposal) -> Result<Promise<Committed>, ShardError> {
        let shard = self.env.shard;
        self.append(|offset| proposal.into_value(shard, offset))
    }
}

/// What an entry takes in a segment of the log beyond its bytes: the header of its record, in
/// the format of the Go WAL.
const ENTRY_OVERHEAD: u64 = 12;

/// The size of the largest entry, encoded, that a log of `config` takes: a segment, less what
/// the entry takes there beyond its bytes.
fn max_entry_size(config: &LogConfig) -> usize {
    let size = config.segment_size - ENTRY_OVERHEAD;
    usize::try_from(size).unwrap_or(usize::MAX)
}

/// Settles what the quorum appended, in order: an entry that is durable is a vote of
/// the leader, and its answer goes to `to_apply` ahead of its commit. Ends with the
/// term, once every entry is settled.
async fn settle<F: Fs, R>(
    ctx: CancellationToken,
    env: Rc<ShardEnv<F, R>>,
    mut appended: mpsc::UnboundedReceiver<Appended>,
    votes: Rc<Votes>,
    to_apply: mpsc::UnboundedSender<Answer>,
) {
    let mut failed_offset = None;
    loop {
        let next = tokio::select! {
            biased;
            next = appended.recv() => next,
            () = ctx.cancelled() => None,
        };
        let (append, answer) = match next {
            Some(Appended::Entry { append, answer }) => (append, answer),
            Some(Appended::Settled(resolver)) => {
                resolver.resolve(());
                continue;
            }
            None => return,
        };
        let offset = answer.offset;
        let Err(error) = append.await else {
            failed_offset = None;
            // The leader has ended if nothing takes it: the answer is dropped with it
            let _ = to_apply.send(answer);
            votes.durable(offset);
            continue;
        };
        // The log drops the entries appended after it too, and takes the next one at the
        // same offset
        if failed_offset.is_some_and(|failed| offset > failed) {
            answer.give(&env, Err(ShardError::Rewound));
            continue;
        }
        failed_offset = Some(offset);
        tracing::warn!(
            namespace = env.namespace,
            shard = env.shard,
            offset,
            %error,
            "Failed to append an entry: dropping the entries after it"
        );
        answer.give(&env, Err(error.into()));
    }
}

#[cfg(test)]
#[path = "../../test/leader/quorum/quorum.rs"]
pub(super) mod tests;
