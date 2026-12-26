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

//! The entries that a follower takes from its leader.

use std::collections::VecDeque;
use std::ops::RangeInclusive;
use std::rc::Rc;

use buffa::{Message, MessageView};
use fanwal::Append;
use oxia_async::{CancellationToken, Promise, Tasks, promise};
use oxia_db::{INVALID_OFFSET, INVALID_TERM};
use oxia_proto::replication::{Ack, AppendView, LogEntry};
use roble::Fs;

use crate::error::ShardError;
use crate::log::ShardLog;
use crate::rpc::Stream;
use crate::shard::ShardEnv;

/// Follower ← leader: appends the entries that the leader sends at the offsets that
/// it gave them, acknowledges those that are durable, and moves the commit offset.
///
/// It has the log of the follower, which it alone writes, from one stream of the leader to the
/// next: each has a task of its own, which has the log until the stream has ended.
pub(super) struct Upstream<F: Fs, R> {
    env: Rc<ShardEnv<F, R>>,
    /// The term of the shard, which is that of the leader.
    term: i64,
    owner: Owner,
}

/// Who has the log of a follower.
enum Owner {
    /// The upstream: the leader opened no stream yet.
    Upstream(ShardLog),
    /// The task of the last stream of the leader, which may have ended.
    Stream {
        tasks: Tasks,
        /// The log, which the task gives back as it ends.
        log: Promise<ShardLog>,
    },
}

impl<F: Fs + 'static, R: 'static> Upstream<F, R> {
    /// Has the entries of the leader of `term` of the shard of `env` go to `log`, once a stream
    /// brings some.
    pub(super) fn new(env: Rc<ShardEnv<F, R>>, term: i64, log: ShardLog) -> Self {
        Upstream {
            env,
            term,
            owner: Owner::Upstream(log),
        }
    }

    /// Serves `stream`, of the leader, once the one before, if any, has ended: the shard follows
    /// the leader from its first entry on. The promise is kept once it ends, with how it does, for
    /// the leader.
    pub(super) async fn follow(self, stream: Stream) -> (Self, Promise<Result<(), ShardError>>) {
        let (env, term) = (Rc::clone(&self.env), self.term);
        let log = self.close().await;
        let tasks = Tasks::new(env.config.runtime.clone(), env.ctx.child_token());
        let mut receiving = Receiving {
            ctx: tasks.ctx().clone(),
            env: Rc::clone(&env),
            term,
            log,
            in_flight: VecDeque::new(),
            cumulative_acks: false,
            encoded: Vec::new(),
        };
        let (give_back, log) = promise();
        let (resolver, ended) = promise();
        tasks.spawn(async move {
            let result = receiving.serve(stream).await;
            receiving.settle().await;
            give_back.resolve(receiving.log);
            resolver.resolve(result);
        });
        let owner = Owner::Stream { tasks, log };
        (Upstream { env, term, owner }, ended)
    }

    /// Whether a stream of the leader is open.
    pub(super) fn is_streaming(&self) -> bool {
        matches!(&self.owner, Owner::Stream { tasks, .. } if !tasks.is_empty())
    }

    /// Ends the stream, if one is open, and waits for the entries in flight. Returns the log, which
    /// then ends where the member says it does.
    pub(super) async fn close(self) -> ShardLog {
        match self.owner {
            Owner::Upstream(log) => log,
            Owner::Stream { tasks, log } => {
                tasks.close().await;
                log.await.expect("the task gives the log back as it ends")
            }
        }
    }
}

/// An entry appended to the log, and not durable yet.
struct InFlight {
    offset: i64,
    append: Append,
}

struct Receiving<F: Fs, R> {
    ctx: CancellationToken,
    env: Rc<ShardEnv<F, R>>,
    /// The term of the shard, which is that of the leader.
    term: i64,
    log: ShardLog,
    in_flight: VecDeque<InFlight>,
    /// Whether the leader takes an ack for the entries before it too.
    cumulative_acks: bool,
    encoded: Vec<u8>,
}

impl<F: Fs + 'static, R: 'static> Receiving<F, R> {
    async fn serve(&mut self, stream: Stream) -> Result<(), ShardError> {
        let Stream {
            mut requests,
            replies,
        } = stream;
        let ctx = self.ctx.clone();
        loop {
            let acks = tokio::select! {
                biased;
                () = ctx.cancelled() => return Err(ShardError::StreamEnded),
                durable = next_settled(&mut self.in_flight) => Some(self.take_durable(durable?)),
                request = requests.next() => {
                    let Some(request) = request.map_err(|_| ShardError::StreamEnded)? else {
                        return Ok(());
                    };
                    self.take_request(&request).await?
                }
            };
            self.move_commit_offset();
            for offset in acks.into_iter().flatten() {
                let ack = Ack {
                    offset,
                    ..Ack::default()
                };
                // The leader may read no more of them
                let sent = ctx.run_until_cancelled(replies.send(ack.encode_to_vec()));
                if !matches!(sent.await, Some(Ok(()))) {
                    return Err(ShardError::StreamEnded);
                }
            }
        }
    }

    /// Takes the entries that the same sync made durable as the one at `first`, and
    /// returns their acks: one for all of them, if the leader takes it so.
    fn take_durable(&mut self, first: i64) -> RangeInclusive<i64> {
        let last = self.log.last_offset();
        let durable = self.in_flight.partition_point(|entry| entry.offset <= last);
        self.in_flight.drain(..durable);
        self.acks(first, last)
    }

    fn acks(&self, first: i64, last: i64) -> RangeInclusive<i64> {
        if self.cumulative_acks {
            last..=last
        } else {
            first..=last
        }
    }

    /// Takes the commit offset of `message`, and its entry, if it has one. Returns the
    /// ack of an entry that the member holds already.
    async fn take_request(
        &mut self,
        message: &[u8],
    ) -> Result<Option<RangeInclusive<i64>>, ShardError> {
        let request = AppendView::decode_view(message).map_err(ShardError::InvalidMessage)?;
        let env = Rc::clone(&self.env);
        let _timer = env.metrics.append_latency.timer();
        if request.term != INVALID_TERM && request.term != self.term {
            let (term, current) = (request.term, self.term);
            return Err(ShardError::InvalidTerm { term, current });
        }
        self.cumulative_acks = request.cumulative_acks_supported;
        let offsets = self.log.offsets();
        offsets.hear(request.commit_offset);
        let Some(entry) = request.entry.as_option() else {
            tracing::debug!(
                namespace = env.namespace,
                shard = env.shard,
                commit_offset = request.commit_offset,
                "Received commit-offset advertisement"
            );
            return Ok(None);
        };
        tracing::debug!(
            namespace = env.namespace,
            shard = env.shard,
            commit_offset = request.commit_offset,
            offset = entry.offset,
            "Add entry"
        );
        env.published.follow();

        let next = self.log.next_offset();
        if entry.offset < next {
            tracing::debug!(
                namespace = env.namespace,
                shard = env.shard,
                commit_offset = request.commit_offset,
                offset = entry.offset,
                "Ignoring duplicated entry"
            );
            // What it applied, it holds, even if a snapshot brought it and not the log.
            // One in flight gets its ack once it is durable
            let held = self.log.last_offset().max(offsets.applied_offset());
            return Ok((entry.offset <= held).then(|| {
                let first = entry.offset;
                self.acks(first, if self.cumulative_acks { held } else { first })
            }));
        }
        if entry.offset > next {
            return Err(ShardError::InvalidNextOffset {
                offset: entry.offset,
                last: next - 1,
            });
        }
        if let Some(previous_crc) = request.previous_entry_crc
            && self.log.last_offset() == INVALID_OFFSET
            && self.in_flight.is_empty()
        {
            // The log is empty, and has no entry before this one, as after a snapshot: only the
            // leader knows the CRC that it is chained after
            self.log.reset(entry.offset, previous_crc).await?;
        }
        let entry = LogEntry {
            term: entry.term,
            offset: entry.offset,
            value: entry.value.to_vec(),
            timestamp: entry.timestamp,
            ..LogEntry::default()
        };
        self.in_flight.push_back(InFlight {
            offset: entry.offset,
            append: self.log.append(&entry, &mut self.encoded),
        });
        Ok(None)
    }

    /// An entry is committed here once the leader committed it, and it is durable
    /// here: the log never drops it from then on.
    fn move_commit_offset(&self) {
        let offsets = self.log.offsets();
        offsets.set_commit(offsets.heard_offset().min(self.log.last_offset()));
    }

    /// Waits for the entries in flight, which are durable then, or dropped.
    async fn settle(&mut self) {
        while !self.in_flight.is_empty() {
            let _ = next_settled(&mut self.in_flight).await;
        }
        self.move_commit_offset();
    }
}

/// Takes out the oldest entry in flight once it is durable, and returns its offset:
/// the appends resolve in the order of their offsets. An append that fails drops the
/// entries after it too: the leader sends them again, on its next stream.
async fn next_settled(in_flight: &mut VecDeque<InFlight>) -> Result<i64, ShardError> {
    let Some(oldest) = in_flight.front_mut() else {
        return std::future::pending().await;
    };
    let appended = (&mut oldest.append).await;
    let offset = oldest.offset;
    in_flight.pop_front();
    appended?;
    Ok(offset)
}

#[cfg(test)]
#[path = "../test/follower/upstream.rs"]
mod tests;
