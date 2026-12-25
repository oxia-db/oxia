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

//! The leader's replication: the only writer of the log while it leads.
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::error::{Error, Result};
use crate::fanwal::{Append, Log};
use crate::log::{EntryId, LogEntry, ShardLog, Watches};
use crate::oxia_async::{Promise, Resolver, Tasks, promise};
use crate::quorum::Votes;
use crate::replica::{Downstream, Replica, ResolverSender, Source, Target};
use crate::rpc::Rpc;
use crate::statemachine::{ApplyResponse, Proposal, StateMachine};

pub struct FollowerHead {
    pub member: String,
    pub head: EntryId,
    pub commit_offset: i64,
}
pub struct Leadership {
    pub term: i64,
    pub replication_factor: u32,
    pub followers: Vec<FollowerHead>,
}

/// An entry appended to the log, and not durable yet.
struct InFlight {
    offset: i64,
    append: Append,
    resolver: Resolver<Result<ApplyResponse>>,
}

pub struct Quorum {
    term: i64,
    log: Log,
    votes: Rc<RefCell<Votes>>,
    /// The followers and the observers, by member.
    downstreams: RefCell<BTreeMap<String, Replica>>,
    source: Rc<Source>,
    appended: mpsc::UnboundedSender<InFlight>,
    acks: mpsc::UnboundedSender<(usize, i64)>,
    /// Resolved once no entry is in flight.
    settling: mpsc::UnboundedSender<Resolver<()>>,
    frozen: Cell<bool>,
    tasks: Tasks,
}

impl Quorum {
    /// Attaches the followers of the term, and starts to count. `resolvers` leads
    /// to the Local, which keeps the promises of the proposals.
    pub async fn new(
        ctx: CancellationToken,
        rpc: Rc<Rpc>,
        log: Log,
        watches: Watches,
        state_machine: StateMachine,
        leadership: &Leadership,
        resolvers: ResolverSender,
    ) -> Result<Quorum> {
        let durable_offset = log.durable_offset().max(state_machine.applied_offset());
        let votes = Votes::new(leadership.replication_factor, durable_offset);
        let votes = Rc::new(RefCell::new(votes));
        let (appended, in_flight) = mpsc::unbounded_channel();
        let (acks, acked) = mpsc::unbounded_channel();
        let (settling, settles) = mpsc::unbounded_channel();
        let source = Source {
            term: leadership.term,
            election_head: log.last_entry_id().await?,
            log: log.clone(),
            watches: watches.clone(),
            state_machine,
            rpc,
        };
        let quorum = Quorum {
            term: leadership.term,
            log,
            votes: Rc::clone(&votes),
            downstreams: RefCell::default(),
            source: Rc::new(source),
            appended,
            acks,
            settling,
            frozen: Cell::new(false),
            tasks: Tasks::new(ctx),
        };
        let ctx = quorum.tasks.ctx().clone();
        quorum.tasks.spawn(count(
            ctx, votes, watches, in_flight, acked, settles, resolvers,
        ));
        for follower in &leadership.followers {
            if let Err(error) = quorum.add_follower(follower).await {
                quorum.close().await;
                return Err(error);
            }
        }
        Ok(quorum)
    }

    /// Gives `proposal` the next offset, and appends it. The promise is kept once
    /// the entry is committed and applied.
    ///
    /// Not async: nothing may run between taking the offset and the append.
    pub fn propose(
        &self,
        proposal: impl FnOnce(i64) -> Proposal,
    ) -> Result<Promise<Result<ApplyResponse>>> {
        if self.tasks.ctx().is_cancelled() || self.frozen.get() {
            return Err(Error::NotLeader);
        }
        let offset = self.log.next();
        let entry = LogEntry {
            term: self.term,
            offset,
            value: proposal(offset).encode(),
        };
        let append = self.log.append_entry(&entry);
        let (resolver, promise) = promise();
        let _ = self.appended.send(InFlight {
            offset,
            append,
            resolver,
        });
        Ok(promise)
    }

    /// Attaches a follower, whose log it first cuts where it diverges.
    pub async fn add_follower(&self, follower: &FollowerHead) -> Result<()> {
        if self.downstreams.borrow().contains_key(&follower.member) {
            return Ok(());
        }
        let source = Rc::clone(&self.source);
        let start = source.agree(follower).await?;
        let slot = self
            .votes
            .borrow_mut()
            .join(start)
            .ok_or(Error::TooManyFollowers)?;
        let target = Target::Follower {
            votes: self.acks.clone(),
            slot,
        };
        let ctx = self.tasks.ctx().child_token();
        let downstream = Downstream::new(ctx, source, follower.member.clone(), target, start);
        let downstream = Replica::Downstream(downstream.await?);
        self.downstreams
            .borrow_mut()
            .insert(follower.member.clone(), downstream);
        // Counts what the follower already holds
        let _ = self.acks.send((slot, start));
        Ok(())
    }

    /// Refuses the proposals, or takes them again. Returns the last durable entry
    /// once it covers every proposal taken before.
    pub async fn freeze(&self, frozen: bool) -> Result<i64> {
        self.frozen.set(frozen);
        if frozen {
            let (resolver, settled) = promise();
            let _ = self.settling.send(resolver);
            settled.await.map_err(|_| Error::NotLeader)?;
        }
        Ok(self.log.durable_offset())
    }

    pub fn holders(&self, offset: i64) -> usize {
        self.votes.borrow().holders(offset)
    }

    /// Ends the term here: no more proposals, the Downstreams stop, and every
    /// entry appended is durable or dropped, so the head of the log is final.
    pub async fn close(&self) {
        self.tasks.ctx().cancel();
        let downstreams = std::mem::take(&mut *self.downstreams.borrow_mut());
        for downstream in downstreams.into_values() {
            downstream.close().await;
        }
        self.tasks.close().await;
    }
}

/// Counts the votes, and moves the commit offset.
async fn count(
    ctx: CancellationToken,
    votes: Rc<RefCell<Votes>>,
    watches: Watches,
    mut appended: mpsc::UnboundedReceiver<InFlight>,
    mut acks: mpsc::UnboundedReceiver<(usize, i64)>,
    mut settles: mpsc::UnboundedReceiver<Resolver<()>>,
    resolvers: ResolverSender,
) {
    let mut in_flight = VecDeque::new();
    loop {
        tokio::select! { biased;
            Some(entry) = appended.recv() => {
                in_flight.push_back(entry);
                continue;
            }
            durable = oldest(&mut in_flight) => {
                let InFlight { offset, resolver, .. } = in_flight.pop_front().unwrap();
                match durable {
                    Ok(()) => {
                        // Before the commit offset can reach it
                        let _ = resolvers.send((offset, resolver));
                        votes.borrow_mut().durable(offset);
                    }
                    Err(error) => resolver.resolve(Err(error.into())),
                }
            }
            Some((slot, offset)) = acks.recv(), if !ctx.is_cancelled() => {
                votes.borrow_mut().ack(slot, offset);
            }
            Some(settled) = settles.recv(), if in_flight.is_empty() => settled.resolve(()),
            () = ctx.cancelled(), if in_flight.is_empty() => return,
        }
        watches.set_commit(votes.borrow().commit_offset());
    }
}

/// Resolves once the oldest entry in flight is durable, or dropped: the
/// appends resolve in the order of their offsets.
async fn oldest(in_flight: &mut VecDeque<InFlight>) -> Result<(), crate::fanwal::Error> {
    match in_flight.front_mut() {
        Some(oldest) => (&mut oldest.append).await,
        None => std::future::pending().await,
    }
}
