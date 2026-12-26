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

//! The loop of the quorum of a term, which alone has the log, and counts who holds its entries.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, VecDeque};
use std::future::ready;
use std::mem;
use std::pin::pin;
use std::rc::Rc;
use std::time::Instant;

use fanwal::Append;
use oxia_async::{CancellationToken, Resolver};
use oxia_metrics::{SyncGauge, Unit, labels_for_shard, new_sync_gauge};
use oxia_proto::replication::LogEntry;
use oxia_rt::yield_now;
use roble::Fs;
use tokio::sync::mpsc;

use super::downstream::{Downstream, Joining};
use super::members::Member;
use super::proposal::Value;
use super::quorum::{check_entry_size, max_entry_size};
use super::votes::{Ack, Voter, Votes};
use crate::error::ShardError;
use crate::log::Log;
use crate::replica::{Answer, Replica};
use crate::replication::ReplicateStreamProvider;
use crate::shard::{Committed, ShardEnv};

/// How many proposals the loop takes at once. The disk and the acks, and the other shards of the
/// slot, wait for no more than these, but as the leader freezes its writes, or settles them: the
/// loop then takes all that wait.
const MAX_PROPOSALS_AT_ONCE: usize = 64;

/// A proposal on its way to the log.
pub(super) struct Proposed {
    pub(super) value: Value,
    /// When it was proposed, which its write latency runs from.
    pub(super) proposed_at: Instant,
    /// Keeps its promise. A proposal that is dropped is in no log: whoever made it hears that the
    /// shard doesn't lead, and can make it again, to the next leader.
    pub(super) resolver: Resolver<Result<Committed, ShardError>>,
}

/// What a call finds in a quorum, which it doesn't change.
type Look<F, R> = Box<dyn FnOnce(&Actor<F, R>)>;

/// What the leader asks of its quorum, beside to take its proposals.
pub(super) enum Call<F: Fs, R> {
    /// Looks at the quorum as it is between two messages.
    Look(Look<F, R>),
    /// Sends the entries to a member, from the last one that its log has in common with the
    /// leader's.
    Attach {
        member: Member,
        joining: Box<Joining<F, R>>,
        answer: Resolver<Result<(), ShardError>>,
    },
    /// Gives back what sends the entries to a member, if it gets them, for the caller to close.
    Detach {
        member: Member,
        answer: Resolver<Option<Downstream>>,
    },
    /// Refuses the proposals, or takes them again. The answer is the offset of the last entry, once
    /// all those proposed before are durable, if it refuses them.
    Freeze { frozen: bool, answer: Resolver<i64> },
    /// Answers once every entry proposed before is durable, or dropped by the log.
    Settle(Resolver<i64>),
    /// Answers once a majority holds the entry at `offset`.
    Hold { offset: i64, answer: Resolver<()> },
}

/// What is on its way to the disk, in the order of the log.
enum InFlight {
    /// An entry, and who waits for it to be applied.
    Entry { append: Append, answer: Answer },
    /// Who waits for those before it to be settled. The answer is the offset of the last one.
    Mark(Resolver<i64>),
}

/// The quorum of a term, which one task has: it waits for one thing at a time, and handles it on its
/// own fields. No handler waits, for the disk or for a member.
///
/// Every entry of the term goes through it. It gives a proposal its offset, and appends its entry.
/// Once that is durable, the leader has voted for it, its answer goes to the replica, and the
/// [`Downstream`]s send it to the other members, whose [acks](Ack) come here. An entry is committed
/// once a majority holds it, and the replica then applies it.
pub(super) struct Actor<F: Fs, R> {
    /// The context of the loop, which ends with the term.
    ctx: CancellationToken,
    env: Rc<ShardEnv<F, R>>,
    term: i64,
    max_entry_size: usize,
    log: Log,
    give_back: Resolver<Log>,
    calls: mpsc::UnboundedReceiver<Call<F, R>>,
    proposals: mpsc::Receiver<Proposed>,
    /// Whether it refuses the proposals, for a split.
    is_frozen: bool,
    in_flight: VecDeque<InFlight>,
    /// The entry that the log failed to append last, until it appends another.
    failed_offset: Option<i64>,
    to_apply: mpsc::UnboundedSender<Answer>,
    pub(super) votes: Votes,
    acks: mpsc::UnboundedReceiver<Ack>,
    /// For the voters of the followers.
    to_count: mpsc::UnboundedSender<Ack>,
    /// Who waits for a majority to hold an entry, with its offset.
    waiting: Vec<(i64, Resolver<()>)>,
    /// The members that get the entries.
    pub(super) downstreams: BTreeMap<Member, Downstream>,
    head_offset_gauge: SyncGauge,
    commit_offset_gauge: SyncGauge,
}

/// What connects an [`Actor`] with the others.
pub(super) struct Channels<F: Fs, R> {
    pub(super) calls: mpsc::UnboundedReceiver<Call<F, R>>,
    pub(super) proposals: mpsc::Receiver<Proposed>,
    /// Where the answers of the durable entries go: the replica gives them, as it applies these.
    pub(super) to_apply: mpsc::UnboundedSender<Answer>,
    /// Where the log goes once the loop ends.
    pub(super) give_back: Resolver<Log>,
}

impl<F: Fs + 'static, R: ReplicateStreamProvider + 'static> Actor<F, R> {
    /// The loop that leads the term of `replica`, in the context `ctx`, and has `log` until it ends:
    /// an ensemble of `replication_factor` members, none of which gets its entries yet.
    pub(super) fn new(
        ctx: CancellationToken,
        replica: &Replica<F, R>,
        log: Log,
        replication_factor: u32,
        channels: Channels<F, R>,
    ) -> Self {
        let env = Rc::clone(replica.env());
        let labels = labels_for_shard(&env.namespace, env.shard);
        let gauge = |name, description| new_sync_gauge(name, description, Unit::NONE, &labels);
        let (to_count, acks) = mpsc::unbounded_channel();
        let mut actor = Actor {
            ctx,
            term: replica.term().number,
            max_entry_size: max_entry_size(&env.config.log_config),
            votes: Votes::new(replication_factor, log.reader().durable_offset()),
            log,
            give_back: channels.give_back,
            calls: channels.calls,
            proposals: channels.proposals,
            is_frozen: false,
            in_flight: VecDeque::new(),
            failed_offset: None,
            to_apply: channels.to_apply,
            acks,
            to_count,
            waiting: Vec::new(),
            downstreams: BTreeMap::new(),
            head_offset_gauge: gauge("oxia_server_leader_head_offset", "The current head offset"),
            commit_offset_gauge: gauge(
                "oxia_server_leader_commit_offset",
                "The current commit offset",
            ),
            env,
        };
        actor.count();
        actor
    }

    /// The loop, until the context is cancelled. The term then ends, and the log goes back once
    /// every entry in flight is durable, or dropped.
    pub(super) async fn run(mut self) {
        let ctx = self.ctx.clone();
        let mut cancelled = pin!(ctx.cancelled());
        loop {
            tokio::select! {
                biased;
                () = &mut cancelled => break,
                Some(call) = self.calls.recv() => self.on_call(call),
                Some((oldest, appended)) = next_settled(&mut self.in_flight) => {
                    self.on_settled(oldest, appended).await;
                }
                Some(ack) = self.acks.recv() => self.on_ack(&ack),
                // Last, as the clients can make many at once
                Some(proposed) = self.proposals.recv() => self.on_proposal(proposed).await,
            }
        }
        // Those that wait, for room too, are in no log: the clients hear that the shard doesn't lead
        self.proposals.close();
        while self.proposals.try_recv().is_ok() {}
        self.calls.close();
        while self.calls.try_recv().is_ok() {}
        for downstream in mem::take(&mut self.downstreams).into_values() {
            downstream.close().await;
        }
        while let Some((oldest, appended)) = next_settled(&mut self.in_flight).await {
            self.settle(oldest, appended);
        }
        // The members say nothing more: this is all that they hold
        self.take_acks();
        self.count();
        self.give_back.resolve(self.log);
    }

    fn on_call(&mut self, call: Call<F, R>) {
        match call {
            Call::Look(look) => look(self),
            Call::Attach {
                member,
                joining,
                answer,
            } => answer.resolve(self.attach(member, *joining)),
            Call::Detach { member, answer } => answer.resolve(self.downstreams.remove(&member)),
            Call::Freeze { frozen, answer } => {
                self.take_proposals();
                self.is_frozen = frozen;
                if frozen {
                    self.in_flight.push_back(InFlight::Mark(answer));
                } else {
                    answer.resolve(self.votes.durable_offset());
                }
            }
            Call::Settle(answer) => {
                self.take_proposals();
                self.in_flight.push_back(InFlight::Mark(answer));
            }
            Call::Hold { offset, answer } => {
                self.waiting.push((offset, answer));
                self.count();
            }
        }
    }

    /// Has `member` get the entries, unless it does already: a follower has one vote. Its acks are
    /// votes from now on.
    fn attach(&mut self, member: Member, joining: Joining<F, R>) -> Result<(), ShardError> {
        let Entry::Vacant(place) = self.downstreams.entry(member) else {
            return Ok(());
        };
        let voter = match place.key() {
            Member::Follower(_) => {
                let slot = self.votes.join(joining.ack_offset())?;
                Some(Voter::new(slot, self.to_count.clone()))
            }
            Member::Observer { .. } => None,
        };
        place.insert(joining.start(voter));
        self.count();
        Ok(())
    }

    /// Takes the proposals that wait, which came before the call that it handles.
    fn take_proposals(&mut self) {
        while let Ok(proposed) = self.proposals.try_recv() {
            self.append(proposed);
        }
    }

    /// Appends the entry of `proposed`, and those of some that wait behind it. The rest waits for
    /// the other tasks of the slot, which write to the disk and read the acks.
    async fn on_proposal(&mut self, proposed: Proposed) {
        self.append(proposed);
        for _ in 1..MAX_PROPOSALS_AT_ONCE {
            let Ok(proposed) = self.proposals.try_recv() else {
                return;
            };
            self.append(proposed);
        }
        yield_now().await;
    }

    /// Appends the entry of `proposed` at the next offset of the log, unless the quorum is frozen.
    fn append(&mut self, proposed: Proposed) {
        if self.is_frozen {
            // Dropped: the clients route their writes again, to the split children once the split
            // completes
            return;
        }
        let Proposed {
            value,
            proposed_at,
            resolver,
        } = proposed;
        let env = &self.env;
        // It goes back once an append fails: the log drops the entries after that one
        let offset = self.log.reader().next_offset();
        let entry = LogEntry {
            term: self.term,
            offset,
            value: value.at(env.shard, offset),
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
        if let Err(error) = check_entry_size(&entry, self.max_entry_size) {
            return resolver.resolve(Err(error));
        }
        let append = self.log.append(&entry);
        let answer = Answer::new(offset, proposed_at, resolver);
        self.in_flight.push_back(InFlight::Entry { append, answer });
    }

    /// The `oldest` in flight is settled, as `appended` says, and so are those after it that come
    /// without a wait: one sync makes several entries durable.
    async fn on_settled(&mut self, oldest: InFlight, appended: Result<(), fanwal::Error>) {
        self.settle(oldest, appended);
        loop {
            tokio::select! {
                biased;
                Some((oldest, appended)) = next_settled(&mut self.in_flight) => {
                    self.settle(oldest, appended);
                }
                () = ready(()) => break,
            }
        }
        self.count();
    }

    /// A durable entry is a vote of the leader. The replica has its answer before it is committed.
    fn settle(&mut self, settled: InFlight, appended: Result<(), fanwal::Error>) {
        let answer = match settled {
            InFlight::Entry { answer, .. } => answer,
            InFlight::Mark(reached) => return reached.resolve(self.votes.durable_offset()),
        };
        let offset = answer.offset;
        let Err(error) = appended else {
            self.failed_offset = None;
            self.votes.durable(offset);
            // The replica has ended if nothing takes it: it is dropped, and says that the entry
            // wasn't applied
            let _ = self.to_apply.send(answer);
            return;
        };
        // The log drops the entries appended after it too, and takes the next one at the
        // same offset
        if self.failed_offset.is_some_and(|failed| offset > failed) {
            return answer.give(&self.env, Err(ShardError::Rewound));
        }
        self.failed_offset = Some(offset);
        tracing::warn!(
            namespace = self.env.namespace,
            shard = self.env.shard,
            offset,
            %error,
            "Failed to append an entry: dropping the entries after it"
        );
        answer.give(&self.env, Err(error.into()));
    }

    /// Takes `ack`, and those that wait behind it, before it counts.
    fn on_ack(&mut self, ack: &Ack) {
        self.votes.take(ack);
        self.take_acks();
        self.count();
    }

    fn take_acks(&mut self) {
        while let Ok(ack) = self.acks.try_recv() {
            self.votes.take(&ack);
        }
    }

    /// Commits the entries of the term that a majority holds, and tells those who wait for a
    /// majority.
    fn count(&mut self) {
        if let Some(offset) = self.votes.committed() {
            self.log.commit_up_to(offset);
        }
        self.head_offset_gauge.record(self.votes.durable_offset());
        let quorum_commit_offset = self.log.reader().quorum_commit_offset();
        self.commit_offset_gauge.record(quorum_commit_offset);
        let votes = &self.votes;
        let is_held = |(offset, _): &mut (i64, _)| votes.majority_holds(*offset);
        for (_, answer) in self.waiting.extract_if(.., is_held) {
            answer.resolve(());
        }
    }
}

/// Takes out the oldest that is `in_flight` once it is settled: the log has made its entry durable,
/// or dropped it, as it returns too. The appends resolve in their order. None if none is in flight.
async fn next_settled(
    in_flight: &mut VecDeque<InFlight>,
) -> Option<(InFlight, Result<(), fanwal::Error>)> {
    let appended = match in_flight.front_mut()? {
        InFlight::Entry { append, .. } => append.await.map(drop),
        InFlight::Mark(_) => Ok(()),
    };
    let oldest = in_flight.pop_front();
    oldest.map(|oldest| (oldest, appended))
}

#[cfg(test)]
#[path = "../../test/leader/quorum/actor.rs"]
mod tests;
