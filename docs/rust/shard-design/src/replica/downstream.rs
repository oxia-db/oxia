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

use std::rc::Rc;
use std::time::Duration;

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::error::{Error, Result};
use crate::fanwal::{self, Log};
use crate::log::{EntryId, LogEntry, NO_ENTRY, NO_OFFSET, NO_TERM, ShardLog, Watches};
use crate::oxia_async::Tasks;
use crate::quorum::FollowerHead;
use crate::rpc::{Append, Rpc};
use crate::statemachine::StateMachine;

/// What the Downstreams of a leader read from, and reach their members through.
pub struct Source {
    pub term: i64,
    /// The head of the log when the shard was elected.
    pub election_head: EntryId,
    pub log: Log,
    pub watches: Watches,
    /// A member too far behind the log gets a snapshot of it.
    pub state_machine: StateMachine,
    pub rpc: Rc<Rpc>,
}

pub enum Target {
    /// A follower of the shard: its acks are votes.
    Follower {
        votes: mpsc::UnboundedSender<(usize, i64)>,
        slot: usize,
    },
    /// A member of another shard that observes this one, such as a split child:
    /// it always starts from a snapshot, and never votes.
    Observer { shard: i64 },
}

/// Leader → another member: sends it the entries of the log, or a snapshot.
pub struct Downstream {
    tasks: Tasks,
}
impl Downstream {
    /// Sends to `member`, which holds the entries up to `ack_offset`.
    pub async fn new(
        ctx: CancellationToken,
        source: Rc<Source>,
        member: String,
        target: Target,
        ack_offset: i64,
    ) -> Result<Downstream> {
        let tasks = Tasks::new(ctx);
        let ctx = tasks.ctx().clone();
        let mut sending = Sending {
            source,
            member,
            target,
            ack_offset,
        };
        tasks.spawn(async move { sending.run(&ctx).await });
        Ok(Downstream { tasks })
    }

    pub async fn close(self) {
        self.tasks.close().await;
    }
}

struct Sending {
    source: Rc<Source>,
    member: String,
    target: Target,
    /// The last entry that the member holds, for all the leader knows.
    ack_offset: i64,
}

impl Sending {
    /// One stream after another, each from the member's last ack.
    async fn run(&mut self, ctx: &CancellationToken) {
        let mut back_off = Duration::from_millis(100);
        loop {
            let acked = self.ack_offset;
            // Dropped, a stream is cancelled: nothing else is left of it
            let ended = tokio::select! { biased;
                () = ctx.cancelled() => return,
                ended = self.stream() => ended,
            };
            let snapshot = match ended {
                Err(Error::Log(fanwal::Error::Trimmed { .. })) => true,
                Err(Error::NotMember) => {
                    self.ack_offset = NO_OFFSET;
                    true
                }
                _ => false,
            };
            if snapshot && self.send_snapshot(ctx).await.is_ok() {
                continue;
            }
            if self.ack_offset > acked {
                back_off = Duration::from_millis(100);
            }
            tokio::select! { biased;
                () = ctx.cancelled() => return,
                () = tokio::time::sleep(back_off) => {}
            }
            back_off = (back_off * 2).min(Duration::from_secs(10));
        }
    }

    async fn stream(&mut self) -> Result<()> {
        let Source {
            term,
            log,
            watches,
            rpc,
            ..
        } = &*self.source;
        let from_snapshot = matches!(self.target, Target::Observer { .. });
        if self.ack_offset == NO_OFFSET && (from_snapshot || log.first() > 0) {
            return Err(fanwal::Error::Trimmed {
                first: log.first() as u64,
            }
            .into());
        }
        // A cursor of its own for each stream: a snapshot can take the member back
        let mut cursor = log.cursor_after(self.ack_offset)?;
        let stream = rpc.replicate(&self.member, *term).await?;
        let mut commit = watches.subscribe();
        let mut sent_commit = NO_OFFSET;
        loop {
            tokio::select! { biased;
                ack = stream.recv() => {
                    let offset = ack?.offset;
                    self.ack_offset = offset.max(self.ack_offset);
                    if let Target::Follower { votes, slot } = &self.target {
                        let _ = votes.send((*slot, offset));
                    }
                }
                entry = cursor.next() => {
                    // Only durable entries: a member never holds one that the leader
                    // can still lose
                    let entry = entry?.ok_or(fanwal::Error::Closed)?;
                    sent_commit = watches.commit_offset();
                    stream.send(Append {
                        term: *term,
                        entry: Some(LogEntry::decode(&entry.bytes)),
                        commit_offset: sent_commit,
                        previous_entry_crc: entry.previous_crc,
                    }).await?;
                }
                () = commit.wait((sent_commit + 1) as u64) => {
                    sent_commit = watches.commit_offset();
                    stream.send(Append {
                        term: *term,
                        entry: None,
                        commit_offset: sent_commit,
                        previous_entry_crc: 0,
                    }).await?;
                }
            }
        }
    }

    async fn send_snapshot(&mut self, ctx: &CancellationToken) -> Result<()> {
        let Source {
            term,
            state_machine,
            rpc,
            ..
        } = &*self.source;
        let snapshot = state_machine.snapshot().await;
        // On the server a snapshot is files: whether it was sent or not, they go here,
        // before the task ends
        self.ack_offset = tokio::select! { biased;
            () = ctx.cancelled() => return Err(Error::Canceled),
            sent = rpc.send_snapshot(&self.member, *term, snapshot) => sent?,
        };
        if let Target::Follower { votes, slot } = &self.target {
            let _ = votes.send((*slot, self.ack_offset));
        }
        Ok(())
    }
}

impl Source {
    /// The last entry that the leader and `follower` both hold, once the follower
    /// has cut its log there: -1 when only a snapshot helps.
    pub async fn agree(&self, follower: &FollowerHead) -> Result<i64> {
        let durable_offset = self
            .log
            .durable_offset()
            .max(self.state_machine.applied_offset());
        let (head, commit_offset) = (follower.head, follower.commit_offset);
        if commit_offset > durable_offset {
            return Err(Error::FollowerAhead {
                commit_offset,
                durable_offset,
            });
        }
        if head.term == NO_TERM {
            // Its log is empty, and its database holds the entries up to `head`
            let streams = head.offset != NO_OFFSET
                && head.offset <= self.watches.commit_offset()
                && head.offset + 1 >= self.log.first();
            return Ok(if streams { head.offset } else { NO_OFFSET });
        }
        if head.term > self.election_head.term && self.election_head != NO_ENTRY {
            let current = self.election_head.term;
            return Err(Error::InvalidTerm {
                term: head.term,
                current,
            });
        }
        let last = self.log.last_entry_of_term(head.term).await?;
        if last.term == head.term && head.offset <= last.offset {
            return Ok(head.offset);
        }
        // They differ after `last`, but never below what the follower knows to be
        // committed
        let cut = last.offset.max(commit_offset.min(head.offset));
        if cut + 1 < self.log.first() {
            return Ok(NO_OFFSET);
        }
        if cut == head.offset {
            return Ok(cut);
        }
        let cut = EntryId {
            term: last.term,
            offset: cut,
        };
        Ok(self
            .rpc
            .truncate(&follower.member, self.term, cut)
            .await?
            .offset)
    }
}
