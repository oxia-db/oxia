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
use std::future::pending;
use std::ops::RangeInclusive;
use std::rc::{Rc, Weak};

use buffa::{Message, MessageView};
use bytes::Bytes;
use fanwal::Append;
use oxia_async::{CancellationToken, Promise, Resolver, Tasks, promise};
use oxia_db::{Database, DatabaseReader, DbReader, INVALID_OFFSET, INVALID_TERM};
use oxia_proto::io::oxia::proto::v1::HashRange;
use oxia_proto::replication::{Ack, AppendView, LogEntry};
use roble::Fs;
use tokio::sync::mpsc;

use crate::change::Stream;
use crate::context::ShardContext;
use crate::error::ShardError;
use crate::state::CommitOffset;
use crate::state::apply_committed::{ApplyWorker, Applying};
use crate::storage::OpenFiles;
use crate::storage::log::Log;
use oxia_stream::{Replies, Requests};

/// Follower ← leader: appends the entries that the leader sends at the offsets that it gave them,
/// acknowledges those that are durable, and moves the commit offset, up to which its
/// worker applies them.
///
/// It has the log and the database of the shard for as long as the shard follows. Its
/// [loop](Following) has the log, which it alone writes, and serves the streams that the leader
/// opens, one after another.
pub(super) struct Upstream<F: Fs, R> {
    shard_ctx: Rc<ShardContext<F, R>>,
    worker: ApplyWorker<F>,
    streams: mpsc::UnboundedSender<LeaderStream>,
    /// Of the last stream, which has the other end of it as long as it is open.
    open: Weak<()>,
    /// The loop, in the context of the role.
    tasks: Tasks,
    /// The log, and what is committed of it, which the loop gives back as it ends.
    log: Promise<(Log, CommitOffset)>,
}

impl<F: Fs + 'static, R: 'static> Upstream<F, R> {
    /// Takes `files`, whose role ended, for the entries of the leader of their term. It applies
    /// only what is in `hash_range` of them, if any.
    pub(super) fn new(
        shard_ctx: Rc<ShardContext<F, R>>,
        files: OpenFiles<F>,
        hash_range: Option<HashRange>,
    ) -> Self {
        let (upstream, following) = Self::with_loop_held_back(shard_ctx, files, hash_range);
        upstream.tasks.spawn(following.run_event_loop());
        upstream
    }

    /// The upstream of [`new`](Self::new), and what runs its loop, which hasn't started: a test runs
    /// it step by step.
    fn with_loop_held_back(
        shard_ctx: Rc<ShardContext<F, R>>,
        files: OpenFiles<F>,
        hash_range: Option<HashRange>,
    ) -> (Self, Following<F, R>) {
        let (log, db, commit) = files;
        let term = db.reader().term().number;
        let applying =
            Applying::new(&shard_ctx, term, log.reader(), commit.committed()).filter(hash_range);
        let tasks = Tasks::new(shard_ctx.tasks.ctx().child_token());
        let (streams, to_serve) = mpsc::unbounded_channel();
        let (give_back, given_back) = promise();
        let following = Following {
            ctx: tasks.ctx().clone(),
            shard_ctx: Rc::clone(&shard_ctx),
            term,
            log,
            commit,
            give_back,
            in_flight: VecDeque::new(),
            streams: to_serve,
            stream: None,
            next: None,
            takes_cumulative_acks: false,
        };
        let upstream = Upstream {
            shard_ctx,
            worker: ApplyWorker::new(tasks.ctx().child_token(), applying, db),
            streams,
            open: Weak::new(),
            tasks,
            log: given_back,
        };
        (upstream, following)
    }

    pub(super) fn shard_ctx(&self) -> &Rc<ShardContext<F, R>> {
        &self.shard_ctx
    }

    /// The database, to which it applies what the leader commits.
    pub(super) fn reader(&self) -> &DbReader<F> {
        &self.worker.reader
    }

    /// Serves `stream`, of the leader, in place of the one before, if one is open: the shard follows
    /// the leader from its first entry on. The promise is kept once it ends, with how it does, for
    /// the leader, also as the shard stops following.
    pub(super) fn follow(&mut self, stream: Stream) -> Promise<Result<(), ShardError>> {
        let (resolver, ended) = promise();
        let open = Rc::new(());
        self.open = Rc::downgrade(&open);
        // A loop that has ended drops it
        let _ = self.streams.send(LeaderStream::new(stream, resolver, open));
        ended
    }

    /// Whether a stream of the leader is open.
    pub(super) fn is_streaming(&self) -> bool {
        self.open.strong_count() > 0
    }

    /// Ends the stream, if one is open, and waits for the entries in flight. Returns the log,
    /// which then ends where the member says it does, and the database.
    pub(super) async fn close(self) -> OpenFiles<F> {
        self.tasks.close().await;
        let log = self.log.await;
        let db = self.worker.stop().await;
        let (log, commit) = log.expect("the loop that had the log panicked");
        (log, db, commit)
    }
}

/// The loop of an [`Upstream`], which alone has the log of the follower.
///
/// The leader opens one stream after another, as its connections break: the last one counts, and the
/// one before ends at once. The next is served once no entry of that one is in flight, as the log can
/// still drop them: it starts from where the log then ends.
struct Following<F: Fs, R> {
    /// The context of the loop, which ends with the role.
    ctx: CancellationToken,
    shard_ctx: Rc<ShardContext<F, R>>,
    /// The term of the shard, which is that of the leader.
    term: i64,
    log: Log,
    commit: CommitOffset,
    /// Where the two go once the loop ends.
    give_back: Resolver<(Log, CommitOffset)>,
    /// The entries appended to the log, and not durable yet, in their order.
    in_flight: VecDeque<InFlight>,
    streams: mpsc::UnboundedReceiver<LeaderStream>,
    /// The stream that it serves, if one is open.
    stream: Option<LeaderStream>,
    /// The one that waits for the entries in flight: `stream`, which brought them, has ended.
    next: Option<LeaderStream>,
    /// Whether the leader takes an ack for the entries before it too, as its messages say.
    takes_cumulative_acks: bool,
}

/// An entry appended to the log, and not durable yet.
struct InFlight {
    offset: i64,
    append: Append,
}

impl<F: Fs + 'static, R: 'static> Following<F, R> {
    /// The loop, until the context is cancelled. The stream then ends, and the log goes back once
    /// every entry in flight is durable, or dropped.
    async fn run_event_loop(mut self) {
        loop {
            tokio::select! {
                biased;
                () = self.ctx.cancelled() => break,
                Some(stream) = self.streams.recv() => self.on_stream(stream),
                appended = next_appended(&mut self.in_flight) => self.on_appended(appended),
                request = next_request(&mut self.stream, self.takes_cumulative_acks) => {
                    self.on_request(request).await;
                }
            }
        }
        let open = self.stream.take().or(self.next.take());
        while !self.in_flight.is_empty() {
            let appended = next_appended(&mut self.in_flight).await;
            self.on_appended(appended);
        }
        self.give_back.resolve((self.log, self.commit));
        if let Some(stream) = open {
            stream.end(Err(ShardError::StreamEnded));
        }
    }

    /// The leader opened `stream`: it gave up on the one before.
    fn on_stream(&mut self, stream: LeaderStream) {
        let before = self.stream.take().or(self.next.take());
        if let Some(before) = before {
            before.end(Err(ShardError::StreamEnded));
        }
        self.next = Some(stream);
        self.serve_next();
    }

    /// Serves the stream that waits, if one does, once no entry is in flight.
    fn serve_next(&mut self) {
        if self.in_flight.is_empty()
            && let Some(next) = self.next.take()
        {
            self.stream = Some(next);
        }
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
        self.serve_next();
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

    /// Ends the stream that it serves, if it serves one, with `result`.
    fn end(&mut self, result: Result<(), ShardError>) {
        if let Some(stream) = self.stream.take() {
            stream.end(result);
        }
    }

    /// Takes the commit offset of `message`, and its entry, if it has one. An entry that the member
    /// holds already gets its ack again.
    async fn take(&mut self, message: &[u8]) -> Result<(), ShardError> {
        let request = AppendView::decode_view(message).map_err(ShardError::MessageInvalid)?;
        let shard_ctx = Rc::clone(&self.shard_ctx);
        let _timer = shard_ctx.opened().append_latency.timer();
        if request.term != INVALID_TERM && request.term != self.term {
            let (term, current) = (request.term, self.term);
            return Err(ShardError::TermInvalid { term, current });
        }
        self.takes_cumulative_acks = request.cumulative_acks_supported;
        self.commit.hear(request.commit_offset);
        let Some(entry) = request.entry.as_option() else {
            tracing::debug!(
                namespace = shard_ctx.namespace(),
                shard = shard_ctx.id,
                commit_offset = request.commit_offset,
                "Received commit-offset advertisement"
            );
            return Ok(());
        };
        tracing::debug!(
            namespace = shard_ctx.namespace(),
            shard = shard_ctx.id,
            commit_offset = request.commit_offset,
            offset = entry.offset,
            "Add entry"
        );
        shard_ctx.become_follower();

        let next = self.log.reader().next_offset();
        if entry.offset < next {
            tracing::debug!(
                namespace = shard_ctx.namespace(),
                shard = shard_ctx.id,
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

/// What the leader sends next on `stream`, as its [`next`](LeaderStream::next) gives it. It never
/// comes without a stream.
async fn next_request(
    stream: &mut Option<LeaderStream>,
    takes_cumulative_acks: bool,
) -> Result<Option<Bytes>, ShardError> {
    match stream {
        Some(stream) => stream.next(takes_cumulative_acks).await,
        None => pending().await,
    }
}

/// A stream of the leader.
struct LeaderStream {
    requests: Requests,
    replies: Replies,
    /// The entries that are durable here, and whose acks wait for the leader to take them.
    acks: Option<RangeInclusive<i64>>,
    /// Tells the leader how it ends.
    ended: Resolver<Result<(), ShardError>>,
    /// Dropped with it, which tells the upstream that it has ended.
    _open: Rc<()>,
}

impl LeaderStream {
    fn new(stream: Stream, ended: Resolver<Result<(), ShardError>>, open: Rc<()>) -> Self {
        let Stream { requests, replies } = stream;
        LeaderStream {
            requests,
            replies,
            acks: None,
            ended,
            _open: open,
        }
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
#[path = "../../test/state/follower/upstream.rs"]
mod tests;
