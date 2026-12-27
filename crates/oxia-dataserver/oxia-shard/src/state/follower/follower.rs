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

//! A shard that follows the leader of its term.

use std::rc::Rc;

use oxia_async::Promise;
use oxia_db::{Database, DatabaseReader, DbReader};
use roble::Fs;

use super::take_entries::{EntriesWorker, LeaderStream};
use crate::SplitRange;
use crate::change::Stream;
use crate::context::ShardContext;
use crate::error::ShardError;
use crate::state::CommitOffset;
use crate::state::apply_committed::{ApplyWorker, Applying};
use crate::storage::OpenFiles;
use crate::storage::log::Log;

/// A shard that takes the entries of the leader of its term, and applies those that the
/// leader committed.
///
/// The leader opens one stream after another, as its connections break: the last one counts. Each has a
/// worker of its own, which has the log until the stream has ended, and its last entry is durable, or
/// dropped: so the next stream starts from where the log then ends.
pub(crate) struct Follower<F: Fs> {
    log: FollowerLog,
    /// It applies what the leader committed.
    pub(in crate::state) worker: ApplyWorker<F>,
    /// The range of the split child that the member observes the parent for, in this term.
    pub(in crate::state) split: Option<SplitRange>,
}

/// Who has the log of a follower.
enum FollowerLog {
    /// The follower: no stream came yet.
    Idle(Log, CommitOffset),
    /// The worker of the last stream.
    Taken(EntriesWorker),
}

impl<F: Fs + 'static> Follower<F> {
    /// The follower of `files`, whose state ended: it has nothing of the leader yet, and keeps
    /// only what is in the range of `split`, if any, of what it applies.
    pub(crate) fn new<R: 'static>(
        shard_ctx: &Rc<ShardContext<F, R>>,
        files: OpenFiles<F>,
        split: Option<SplitRange>,
    ) -> Self {
        // Another member leads: the streams that the clients opened here end
        let ctx = shard_ctx.tasks.ctx();
        let next = Rc::new(ctx.child_token());
        shard_ctx.opened().streams.replace(next).cancel();
        let (log, db, commit) = files;
        let term = db.reader().term().number;
        // A stream alone makes no follower, as in Go: its first entry does, or a truncation, or a
        // snapshot
        shard_ctx.become_fenced(term, log.reader().clone());
        let hash_range = split.as_ref().map(|split| split.hash_range.clone());
        let applying = Applying::new(shard_ctx, term, log.reader(), commit.committed());
        let worker = ApplyWorker::new(ctx.child_token(), applying.filter(hash_range), db);
        Follower {
            log: FollowerLog::Idle(log, commit),
            worker,
            split,
        }
    }

    /// The database, for everyone who reads it.
    pub(crate) fn reader(&self) -> &DbReader<F> {
        &self.worker.reader
    }

    /// Takes the entries of `stream`, in place of the one before, which ends at once. It waits for the
    /// entries of that one that are on their way to the disk, as the log can still drop them. The
    /// promise is kept once `stream` ends, with how it does, for the leader.
    pub(crate) async fn follow<R: 'static>(
        self,
        shard_ctx: &Rc<ShardContext<F, R>>,
        stream: Stream,
    ) -> (Self, Promise<Result<(), ShardError>>) {
        let term = self.reader().term().number;
        let (log, commit) = self.log.stop().await;
        let (stream, ended) = LeaderStream::new(stream);
        let ctx = shard_ctx.tasks.ctx().child_token();
        let shard_ctx = Rc::clone(shard_ctx);
        let worker = EntriesWorker::new(ctx, shard_ctx, term, (log, commit), stream);
        let log = FollowerLog::Taken(worker);
        (Follower { log, ..self }, ended)
    }

    /// Whether a stream of the leader is open.
    pub(crate) fn is_streaming(&self) -> bool {
        matches!(&self.log, FollowerLog::Taken(worker) if worker.is_streaming())
    }

    /// Ends the stream, if one is open, and waits for the entries in flight. The log then ends where the
    /// member says it does.
    pub(crate) async fn stop(self) -> OpenFiles<F> {
        let (log, commit) = self.log.stop().await;
        (log, self.worker.stop().await, commit)
    }
}

impl FollowerLog {
    /// The log, once the worker that has it, if one does, has stopped.
    async fn stop(self) -> (Log, CommitOffset) {
        match self {
            FollowerLog::Idle(log, commit) => (log, commit),
            FollowerLog::Taken(worker) => worker.stop().await,
        }
    }
}
