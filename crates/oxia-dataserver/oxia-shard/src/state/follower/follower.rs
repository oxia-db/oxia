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

use std::cell::Cell;
use std::rc::Rc;

use oxia_async::{CancellationToken, Promise};
use oxia_db::{Database, DatabaseReader, DbReader, INVALID_TERM};
use roble::Fs;

use super::snapshot;
use super::take_entries::{EntriesWorker, LeaderStream};
use crate::error::ShardError;
use crate::log::{Log, LogReader};
use crate::replication::ReplicationProvider;
use crate::shard::CurrentState;
use crate::state::Stream;
use crate::state::apply_committed::{ApplyWorker, Applying};
use crate::state::fenced::truncate;
use crate::state::follower::snapshot::SnapshotStream;
use crate::state::leader::become_leader;
use crate::state::state::check_term;
use crate::state::{CommitOffset, OpenFiles, Outcome, State};
use crate::{Leadership, Role, Shard, SplitRange};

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
    /// What tells how far the log is, whoever has it.
    log_reader: LogReader,
    /// Whether it has something of its leader, and the others see it follow: a stream alone makes no
    /// follower, as in Go. Its first entry does, for which the worker of the stream has it too, or a
    /// truncation, or a snapshot.
    follows: Rc<Cell<bool>>,
}

/// Who has the log of a follower.
enum FollowerLog {
    /// The follower: no stream came yet.
    Idle(Log, CommitOffset),
    /// The worker of the last stream.
    Taken(EntriesWorker),
}

impl<F: Fs + 'static> Follower<F> {
    /// The follower of `files`, whose state ended: it `follows` its leader if it has something of it, and
    /// keeps only what is in the range of `split`, if any, of what it applies.
    pub(crate) fn new<R: ReplicationProvider + 'static>(
        shard: &Shard<F, R>,
        files: OpenFiles<F>,
        split: Option<SplitRange>,
        follows: bool,
    ) -> Self {
        let (log, db, commit) = files;
        let term = db.reader().term().number;
        let ctx = shard.inner.tasks.ctx().child_token();
        let hash_range = split.as_ref().map(|split| split.hash_range.clone());
        let applying = Applying::new(shard, term, log.reader(), commit.committed());
        let worker = ApplyWorker::new(ctx, applying.filter(hash_range), db);
        Follower {
            log_reader: log.reader().clone(),
            log: FollowerLog::Idle(log, commit),
            worker,
            split,
            follows: Rc::new(Cell::new(follows)),
        }
    }

    /// Takes the entries of `stream`, in place of the one before, which ends at once. It waits for the
    /// entries of that one that are on their way to the disk, as the log can still drop them. The
    /// promise is kept once `stream` ends, with how it does, for the leader.
    pub(crate) async fn follow<R: ReplicationProvider + 'static>(
        self,
        shard: &Shard<F, R>,
        stream: Stream,
    ) -> (Self, Promise<Result<(), ShardError>>) {
        let term = self.worker.reader.term().number;
        let (log, commit) = self.log.stop().await;
        let (stream, ended) = LeaderStream::new(stream);
        let ctx = shard.inner.tasks.ctx().child_token();
        let shard = shard.clone();
        let worker = EntriesWorker::new(
            ctx,
            shard,
            term,
            (log, commit),
            stream,
            Rc::clone(&self.follows),
        );
        let log = FollowerLog::Taken(worker);
        (Follower { log, ..self }, ended)
    }

    /// Whether a stream of the leader is open.
    pub(crate) fn is_streaming(&self) -> bool {
        matches!(&self.log, FollowerLog::Taken(worker) if worker.is_streaming())
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> State<F, R> for Follower<F> {
    fn role(&self) -> Role {
        if self.follows.get() {
            Role::Follower
        } else {
            Role::Fenced
        }
    }

    fn reader(&self) -> &DbReader<F> {
        &self.worker.reader
    }

    fn log(&self) -> &LogReader {
        &self.log_reader
    }

    /// Ends the stream, if one is open, and waits for the entries in flight. The log then ends where the
    /// member says it does.
    async fn stop(self) -> OpenFiles<F> {
        let (log, commit) = self.log.stop().await;
        (log, self.worker.stop().await, commit)
    }

    async fn become_leader(
        self,
        shard: &Shard<F, R>,
        ctx: &CancellationToken,
        leadership: &Leadership,
    ) -> Outcome<F, R, ()> {
        become_leader(ctx, shard, self.into(), leadership).await
    }

    /// Drops the entries of the log after `head_offset`, as [`truncate`] does, in the range that it has. No
    /// stream may be open, and nothing of its leader may be here yet.
    async fn truncate(
        self,
        shard: &Shard<F, R>,
        term: i64,
        head_offset: i64,
    ) -> Outcome<F, R, i64> {
        let refused = if self.is_streaming() {
            Err(ShardError::StreamAlreadyOpen)
        } else if self.follows.get() {
            let role = Role::Follower;
            Err(ShardError::RoleInvalid { role })
        } else {
            check_term(term, self.worker.reader.term().number)
        };
        if let Err(error) = refused {
            return self.refuse(error);
        }
        let split = self.split.clone();
        let mut files = State::<F, R>::stop(self).await;
        let truncated = truncate(&mut files.0, shard, head_offset).await;
        let follower = Follower::new(shard, files, split, truncated.is_ok());
        (CurrentState::Open(follower.into()), truncated)
    }

    /// Takes the entries of `stream`, of the leader of `term`, in place of the one before. One that names
    /// no range keeps the one before.
    async fn replicate(
        self,
        shard: &Shard<F, R>,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Outcome<F, R, Promise<Result<(), ShardError>>> {
        let is_streaming = self.is_streaming();
        let refused = if term != INVALID_TERM {
            check_term(term, self.worker.reader.term().number)
        } else if is_streaming {
            // It may be of an earlier leader than the one whose stream is open
            Err(ShardError::StreamAlreadyOpen)
        } else {
            Ok(())
        };
        if let Err(error) = refused {
            return self.refuse(error);
        }
        if is_streaming {
            tracing::warn!(
                namespace = shard.inner.namespace,
                shard = shard.inner.id,
                term,
                "Replacing the replication stream of the leader"
            );
        }
        let follower = if split.is_none() || split == self.split {
            self
        } else {
            // Once its stream has ended, whose first entry makes it a follower
            let follows = Rc::clone(&self.follows);
            let files = State::<F, R>::stop(self).await;
            Follower::new(shard, files, split, follows.get())
        };
        let (follower, ended) = follower.follow(shard, stream).await;
        (CurrentState::Open(follower.into()), Ok(ended))
    }

    /// Replaces the log and the database with the snapshot of `stream`, in the range that it has if the
    /// leader names none. No stream may be open.
    async fn install_snapshot(
        self,
        shard: &Shard<F, R>,
        term: i64,
        split: Option<SplitRange>,
        stream: SnapshotStream,
    ) -> Outcome<F, R, ()> {
        let split = split.or_else(|| self.split.clone());
        let is_streaming = self.is_streaming();
        if is_streaming {
            return self.refuse(ShardError::StreamAlreadyOpen);
        }
        snapshot::install(shard, self.into(), term, split, stream).await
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
