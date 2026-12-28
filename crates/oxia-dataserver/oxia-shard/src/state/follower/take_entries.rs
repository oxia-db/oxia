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

//! The entries that a follower takes from one stream of its leader.

use std::cell::Cell;
use std::collections::VecDeque;
use std::future::pending;
use std::ops::RangeInclusive;
use std::rc::Rc;

use buffa::{Message, MessageView};
use bytes::Bytes;
use fanwal::Append;
use oxia_async::{CancellationToken, Promise, Resolver, Tasks, promise};
use oxia_db::{INVALID_OFFSET, INVALID_TERM};
use oxia_proto::replication::{Ack, AppendView, LogEntry};
use oxia_stream::{Replies, Requests};
use roble::Fs;

use crate::Shard;
use crate::error::ShardError;
use crate::log::Log;
use crate::replication::ReplicationProvider;
use crate::state::CommitOffset;
use crate::state::Stream;

/// The worker of one stream of the leader: it appends the entries at the offsets that the leader gave
/// them, acknowledges those that are durable, and moves the commit offset to what the leader committed.
/// It has the log, which it alone writes, and gives it back once no entry is on its way to the disk.
pub(super) struct EntriesWorker {
    tasks: Tasks,
    /// Whether the stream is open.
    is_open: Rc<Cell<bool>>,
    /// The log, and what is committed of it, which it gives back.
    log: Promise<(Log, CommitOffset)>,
}

impl EntriesWorker {
    /// Has a task take the entries of `stream`, of the leader of `term`, in the context `ctx`.
    pub(super) fn new<F: Fs + 'static, R: ReplicationProvider + 'static>(
        ctx: CancellationToken,
        shard: Shard<F, R>,
        term: i64,
        (log, commit): (Log, CommitOffset),
        stream: LeaderStream,
        follows: Rc<Cell<bool>>,
    ) -> Self {
        let tasks = Tasks::new(ctx);
        let is_open = Rc::new(Cell::new(true));
        let taking = Taking {
            shard,
            term,
            log,
            commit,
            in_flight: VecDeque::new(),
            stream: Some(stream),
            is_open: Rc::clone(&is_open),
            follows,
            takes_cumulative_acks: false,
        };
        let (give_back, given_back) = promise();
        let ctx = tasks.ctx().clone();
        tasks.spawn(async move { give_back.resolve(taking.take_entries(ctx).await) });
        EntriesWorker {
            tasks,
            is_open,
            log: given_back,
        }
    }

    pub(super) fn is_streaming(&self) -> bool {
        self.is_open.get()
    }

    /// Ends the stream, if it is open, and waits for the entries in flight.
    ///
    /// # Panics
    ///
    /// If it panicked: the log went with it.
    pub(super) async fn stop(self) -> (Log, CommitOffset) {
        self.tasks.close().await;
        self.log.await.expect("the task that had the log panicked")
    }
}

/// What the worker has.
struct Taking<F: Fs + 'static, R: ReplicationProvider + 'static> {
    shard: Shard<F, R>,
    /// The term of the shard, which is that of the leader.
    term: i64,
    log: Log,
    commit: CommitOffset,
    /// The entries appended to the log, and not durable yet, in their order.
    in_flight: VecDeque<InFlight>,
    /// None once it has ended.
    stream: Option<LeaderStream>,
    is_open: Rc<Cell<bool>>,
    /// Whether the others see the shard follow its leader: from the first entry on.
    follows: Rc<Cell<bool>>,
    /// Whether the leader takes an ack for the entries before it too, as its messages say.
    takes_cumulative_acks: bool,
}

/// An entry appended to the log, and not durable yet.
struct InFlight {
    offset: i64,
    append: Append,
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Taking<F, R> {
    /// Takes the entries of the stream until it ends, or until `ctx` is cancelled, which ends it. Returns
    /// the log once every entry in flight is durable, or dropped.
    async fn take_entries(mut self, ctx: CancellationToken) -> (Log, CommitOffset) {
        let mut cancelled = std::pin::pin!(ctx.cancelled());
        while let Some(stream) = &mut self.stream {
            tokio::select! {
                biased;
                () = &mut cancelled => self.end(Err(ShardError::StreamEnded)),
                appended = next_appended(&mut self.in_flight) => self.on_appended(appended),
                request = stream.next(self.takes_cumulative_acks) => self.on_request(request).await,
            }
        }
        while !self.in_flight.is_empty() {
            let appended = next_appended(&mut self.in_flight).await;
            self.on_appended(appended);
        }
        (self.log, self.commit)
    }

    /// The oldest entry in flight is durable, at this offset, or the log dropped it.
    fn on_appended(&mut self, appended: Result<i64, ShardError>) {
        match appended {
            Ok(first) => {
                // With those after it that the same sync made durable
                let last = self.log.reader().durable_offset();
                let durable = self.in_flight.partition_point(|entry| entry.offset <= last);
                self.in_flight.drain(..durable);
                self.commit_heard();
                if let Some(stream) = &mut self.stream {
                    stream.ack(first..=last);
                }
            }
            // It drops those after it too: the leader sends them again, on its next stream
            Err(error) => self.end(Err(error)),
        }
    }

    /// The leader sent `request` on its stream, or nothing more, or it is gone.
    async fn on_request(&mut self, request: Result<Option<Bytes>, ShardError>) {
        let taken = match request {
            Ok(Some(request)) => self.take(&request).await,
            Ok(None) => return self.end(Ok(())),
            Err(error) => Err(error),
        };
        self.commit_heard();
        if let Err(error) = taken {
            self.end(Err(error));
        }
    }

    /// Ends the stream, if it is open, with `result`.
    fn end(&mut self, result: Result<(), ShardError>) {
        if let Some(stream) = self.stream.take() {
            self.is_open.set(false);
            stream.end(result);
        }
    }

    /// Takes the commit offset of `message`, and its entry, if it has one. An entry that the member
    /// holds already gets its ack again.
    async fn take(&mut self, message: &[u8]) -> Result<(), ShardError> {
        let request = AppendView::decode_view(message).map_err(ShardError::MessageInvalid)?;
        let shard = self.shard.clone();
        let _timer = shard.inner.append_latency.timer();
        if request.term != INVALID_TERM && request.term != self.term {
            let (term, current) = (request.term, self.term);
            return Err(ShardError::TermInvalid { term, current });
        }
        self.takes_cumulative_acks = request.cumulative_acks_supported;
        self.commit.hear(request.commit_offset);
        let Some(entry) = request.entry.as_option() else {
            tracing::debug!(
                namespace = shard.inner.namespace,
                shard = shard.inner.id,
                commit_offset = request.commit_offset,
                "Received commit-offset advertisement"
            );
            return Ok(());
        };
        tracing::debug!(
            namespace = shard.inner.namespace,
            shard = shard.inner.id,
            commit_offset = request.commit_offset,
            offset = entry.offset,
            "Add entry"
        );
        self.follows.set(true);

        let next = self.log.reader().next_offset();
        if entry.offset < next {
            tracing::debug!(
                namespace = shard.inner.namespace,
                shard = shard.inner.id,
                commit_offset = request.commit_offset,
                offset = entry.offset,
                "Ignoring duplicated entry"
            );
            // It holds what a snapshot brought too. An entry in flight gets its ack once it is
            // durable
            let held = self.log.reader().durable_offset();
            if entry.offset <= held
                && let Some(stream) = &mut self.stream
            {
                // One for all that it holds, which the leader can then skip, if it takes it so
                let last = if self.takes_cumulative_acks {
                    held
                } else {
                    entry.offset
                };
                stream.ack(entry.offset..=last);
            }
            return Ok(());
        }
        if entry.offset > next {
            return Err(ShardError::EntryOffsetInvalid {
                offset: entry.offset,
                last: next - 1,
            });
        }
        if let Some(previous_crc) = request.previous_entry_crc
            && self.log.reader().last_offset() == INVALID_OFFSET
            && self.in_flight.is_empty()
        {
            // The log is empty, and has no entry before this one, as after a snapshot: only the
            // leader knows the CRC that it is chained after. Nothing else goes on with the log
            // meanwhile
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
            append: self.log.append(&entry),
        });
        Ok(())
    }

    /// An entry is committed here once the leader committed it, and it is durable
    /// here: the log never drops it from then on.
    fn commit_heard(&mut self) {
        let durable_offset = self.log.reader().durable_offset();
        let offset = self.commit.heard().min(durable_offset);
        self.commit.commit(offset);
    }
}

/// Takes out the oldest entry in flight once it is durable, and returns its offset: the appends
/// resolve in the order of their offsets. It never comes if none is in flight.
async fn next_appended(in_flight: &mut VecDeque<InFlight>) -> Result<i64, ShardError> {
    let Some(oldest) = in_flight.front_mut() else {
        return pending().await;
    };
    let appended = (&mut oldest.append).await;
    let offset = oldest.offset;
    in_flight.pop_front();
    appended?;
    Ok(offset)
}

/// A stream of the leader.
pub(super) struct LeaderStream {
    requests: Requests,
    replies: Replies,
    /// The entries that are durable here, and whose acks wait for the leader to take them.
    acks: Option<RangeInclusive<i64>>,
    /// Tells the leader how it ends.
    ended: Resolver<Result<(), ShardError>>,
}

impl LeaderStream {
    /// `stream`, and the promise that is kept once it ends, with how it does.
    pub(super) fn new(stream: Stream) -> (Self, Promise<Result<(), ShardError>>) {
        let Stream { requests, replies } = stream;
        let (ended, end) = promise();
        let stream = LeaderStream {
            requests,
            replies,
            acks: None,
            ended,
        };
        (stream, end)
    }

    /// The next message of the leader, or none once it has sent them all. The acks that wait go
    /// meanwhile, as the leader takes them, and never hold up its messages: one for each entry, in
    /// their order, or one for all of them, if it `takes_cumulative_acks`.
    ///
    /// # Errors
    ///
    /// [`ShardError::StreamEnded`]: the leader is gone.
    async fn next(&mut self, takes_cumulative_acks: bool) -> Result<Option<Bytes>, ShardError> {
        loop {
            let acks = &mut self.acks;
            tokio::select! {
                biased;
                sent = send_ack(&self.replies, acks, takes_cumulative_acks) => sent?,
                request = self.requests.next() => {
                    return request.map_err(|_| ShardError::StreamEnded);
                }
            }
        }
    }

    /// The entries of `durable` are: their acks go after those that wait.
    fn ack(&mut self, durable: RangeInclusive<i64>) {
        let (mut first, mut last) = durable.into_inner();
        if let Some(waiting) = &self.acks {
            // One range, though the leader sent again an entry from before it: those between are
            // durable too
            first = first.min(*waiting.start());
            last = last.max(*waiting.end());
        }
        self.acks = Some(first..=last);
    }

    fn end(self, result: Result<(), ShardError>) {
        self.ended.resolve(result);
    }
}

/// Sends the next ack of `acks`, once the leader has room for it. It never comes if none waits.
///
/// # Errors
///
/// [`ShardError::StreamEnded`]: the leader takes no more of them.
async fn send_ack(
    replies: &Replies,
    acks: &mut Option<RangeInclusive<i64>>,
    is_cumulative: bool,
) -> Result<(), ShardError> {
    let Some(waiting) = acks else {
        return pending().await;
    };
    let (first, last) = (*waiting.start(), *waiting.end());
    let place = replies.reserve().await;
    let place = place.map_err(|_| ShardError::StreamEnded)?;
    let offset = if is_cumulative { last } else { first };
    let ack = Ack {
        offset,
        ..Ack::default()
    };
    place.send(ack.encode_to_vec().into());
    *acks = (offset < last).then_some(offset + 1..=last);
    Ok(())
}

#[cfg(test)]
#[path = "../../test/state/follower/take_entries.rs"]
mod tests;
