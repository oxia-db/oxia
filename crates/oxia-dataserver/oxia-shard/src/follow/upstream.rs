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

use std::cell::Cell;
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
use crate::replica::Storage;
use crate::rpc::{Replies, Requests};

/// A stream of the leader: what it sends, and the replies to it.
#[derive(Debug)]
pub(crate) struct Stream {
    pub(crate) requests: Requests,
    pub(crate) replies: Replies,
}

/// Follower ← leader: appends the entries that the leader sends at the offsets that
/// it gave them, acknowledges those that are durable, and moves the commit offset.
///
/// It is the only writer of the log of a follower. Closed, it ends the stream, and
/// waits for the entries in flight: the log then ends where the member says it does.
#[derive(Debug)]
pub(super) struct Upstream {
    tasks: Tasks,
}

impl Upstream {
    /// Serves `stream`, into `storage`, and sets `joined` at its first entry. The promise is
    /// kept once it ends, with how it does, for the leader.
    pub(super) fn new<F: Fs + 'static, R: 'static>(
        ctx: CancellationToken,
        storage: Storage<F, R>,
        joined: Rc<Cell<bool>>,
        stream: Stream,
    ) -> (Upstream, Promise<Result<(), ShardError>>) {
        let tasks = Tasks::new(storage.env.config.runtime.clone(), ctx);
        let mut receiving = Receiving {
            ctx: tasks.ctx().clone(),
            storage,
            joined,
            in_flight: VecDeque::new(),
            cumulative_acks: false,
            encoded: Vec::new(),
        };
        let (resolver, ended) = promise();
        tasks.spawn(async move {
            let result = receiving.serve(stream).await;
            receiving.settle().await;
            resolver.resolve(result);
        });
        (Upstream { tasks }, ended)
    }

    /// Whether the stream ended.
    pub(super) fn has_ended(&self) -> bool {
        self.tasks.is_empty()
    }

    /// Ends the stream, and waits for the entries in flight.
    pub(super) async fn close(self) {
        self.tasks.close().await;
    }
}

/// An entry appended to the log, and not durable yet.
struct InFlight {
    offset: i64,
    append: Append,
}

struct Receiving<F: Fs, R> {
    ctx: CancellationToken,
    storage: Storage<F, R>,
    joined: Rc<Cell<bool>>,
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
        let last = self.storage.last_offset();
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
        let env = Rc::clone(&self.storage.env);
        let _timer = env.metrics.append_latency.timer();
        if request.term != INVALID_TERM {
            self.storage.check_term(request.term)?;
        }
        self.cumulative_acks = request.cumulative_acks_supported;
        self.storage.offsets.hear(request.commit_offset);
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
        self.joined.set(true);

        let storage = &self.storage;
        let next = storage.next_offset();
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
            let held = storage.last_offset().max(storage.offsets.applied_offset());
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
            && storage.last_offset() == INVALID_OFFSET
            && self.in_flight.is_empty()
        {
            // The log is empty, and has no entry before this one, as after a snapshot: only the
            // leader knows the CRC that it is chained after
            let first_offset = u64::try_from(entry.offset).unwrap_or(0);
            storage.log.reset(first_offset, previous_crc).await?;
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
            append: storage.append(&entry, &mut self.encoded),
        });
        Ok(None)
    }

    /// An entry is committed here once the leader committed it, and it is durable
    /// here: the log never drops it from then on.
    fn move_commit_offset(&self) {
        let durable_offset = self.storage.last_offset();
        let offsets = &self.storage.offsets;
        offsets.set_commit(offsets.heard_offset().min(durable_offset));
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
#[path = "../test/follow/upstream.rs"]
mod tests;
