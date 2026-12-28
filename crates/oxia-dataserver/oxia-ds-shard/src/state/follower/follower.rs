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

use std::cell::{Cell, RefCell};
use std::rc::Rc;

use oxia_async::{CancellationToken, Promise};
use oxia_ds_db::{Database, DatabaseReader, INVALID_TERM};
use oxia_stream::{Replies, Requests};
use roble::Fs;

use super::take_entries::{EntriesWorker, LeaderStream};
use crate::error::ShardError;
use crate::log::Log;
use crate::replication::ReplicationProvider;
use crate::state::CommitOffset;
use crate::state::apply_committed::{ApplyWorker, Applying};
use crate::state::fenced::{fence, truncate};
use crate::state::leader::become_leader;
use crate::state::storage::Storage;
use crate::traits::ShardLifecycle;
use crate::{
    FencedHead, Leadership, NewTermConfig, Role, Shard, ShardControl, ShardReplication,
    ShardStatus, SplitRange,
};

/// A shard that takes the entries of the leader of its term, and applies those that the
/// leader committed.
///
/// The leader opens one stream after another, as its connections break: the last one counts. Each has a
/// worker of its own, which appends to the log until the stream has ended, and its last entry is durable, or
/// dropped: so the next stream starts from where the log then ends.
pub(crate) struct Follower<F: Fs + 'static, R: ReplicationProvider + 'static> {
    shard: Shard<F, R>,
    term: i64,
    log: Log,
    /// The range of the split child that the member observes the parent for, in this term.
    pub(super) split: Option<SplitRange>,
    /// Whether it has something of its leader, and the others see it follow: a stream alone makes no
    /// follower, as in Go. Its first entry does, for which the worker of the stream has it too, or a
    /// truncation, or a snapshot.
    follows: Rc<Cell<bool>>,
    /// The stream, and what applies the entries. None once it has closed.
    running: RefCell<Option<(FollowerStream, ApplyWorker<F>)>>,
}

/// Who moves what is committed of the log of a follower.
enum FollowerStream {
    /// Nobody: it has no stream.
    None(CommitOffset),
    /// The worker of the stream.
    Taken(EntriesWorker),
}

/// Has the shard of `storage`, whose state has closed, follow the leader of `stream`, whose entries it takes,
/// and keep only what is in the range of `split`, if any, of what it applies. The others see it follow at once
/// if it `follows` already. The promise is kept once the stream ends, with how it does, for the leader.
pub(crate) fn follow<F: Fs + 'static, R: ReplicationProvider + 'static>(
    shard: &Shard<F, R>,
    storage: Storage<F>,
    split: Option<SplitRange>,
    follows: bool,
    stream: (Requests, Replies),
) -> Promise<Result<(), ShardError>> {
    let (stream, ended) = LeaderStream::new(stream);
    shard.become_follower(Follower::new(shard, storage, split, follows, Some(stream)));
    ended
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Follower<F, R> {
    /// The follower of `storage`, whose state has closed: see [`follow`]. Without a `stream`, it waits for
    /// one.
    pub(in crate::state) fn new(
        shard: &Shard<F, R>,
        storage: Storage<F>,
        split: Option<SplitRange>,
        follows: bool,
        stream: Option<LeaderStream>,
    ) -> Self {
        let Storage { log, db, commit } = storage;
        let term = db.reader().term().number;
        let ctx = shard.inner.tasks.ctx();
        let hash_range = split.as_ref().map(|split| split.hash_range.clone());
        let applying = Applying::new(shard, term, &log, commit.committed());
        let worker = ApplyWorker::new(ctx.child_token(), applying.filter(hash_range), db);
        let follows = Rc::new(Cell::new(follows));
        let stream = match stream {
            None => FollowerStream::None(commit),
            Some(stream) => FollowerStream::Taken(EntriesWorker::new(
                ctx.child_token(),
                shard.clone(),
                term,
                log.clone(),
                commit,
                stream,
                Rc::clone(&follows),
            )),
        };
        Follower {
            shard: shard.clone(),
            term,
            log,
            split,
            follows,
            running: RefCell::new(Some((stream, worker))),
        }
    }

    /// Whether a stream of the leader is open.
    pub(crate) fn is_streaming(&self) -> bool {
        let running = self.running.borrow();
        matches!(&*running, Some((FollowerStream::Taken(worker), _)) if worker.is_streaming())
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardLifecycle<F> for Follower<F, R> {
    fn term(&self) -> i64 {
        self.term
    }

    fn log(&self) -> &Log {
        &self.log
    }

    /// Ends the stream, if one is open, and waits for the entries in flight. The log then ends where the
    /// member says it does.
    async fn close(&self) -> Result<Storage<F>, ShardError> {
        let running = self.running.take();
        let (stream, worker) = running.ok_or(ShardError::Closed)?;
        let commit = match stream {
            FollowerStream::None(commit) => Ok(commit),
            FollowerStream::Taken(worker) => worker.close().await,
        };
        let (log, db) = (self.log.clone(), worker.close().await?);
        let commit = commit?;
        Ok(Storage { log, db, commit })
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardControl for Follower<F, R> {
    fn role(&self) -> Role {
        if self.follows.get() {
            Role::Follower
        } else {
            Role::Fenced
        }
    }

    async fn new_term(
        &self,
        term: Option<i64>,
        config: Option<NewTermConfig>,
    ) -> Result<FencedHead, ShardError> {
        fence(&self.shard, self.close().await?, term, config.as_ref()).await
    }

    async fn become_leader(
        &self,
        ctx: &CancellationToken,
        leadership: Leadership,
    ) -> Result<(), ShardError> {
        if leadership.term != self.term {
            return Err(ShardError::TermInvalid {
                term: leadership.term,
                current: self.term,
            });
        }
        become_leader(ctx, &self.shard, self.close().await?, &leadership).await
    }

    async fn get_status(&self) -> Result<ShardStatus, ShardError> {
        Ok(ShardStatus::of_member(self.role(), self.term, &self.log))
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardReplication for Follower<F, R> {
    /// It keeps the range that it has. No stream may be open, and nothing of its leader may be here yet.
    async fn truncate(&self, term: i64, head_offset: i64) -> Result<i64, ShardError> {
        if self.is_streaming() {
            return Err(ShardError::StreamAlreadyOpen);
        }
        if self.follows.get() {
            let role = Role::Follower;
            return Err(ShardError::RoleInvalid { role });
        }
        if term != self.term {
            return Err(ShardError::TermInvalid {
                term,
                current: self.term,
            });
        }
        let storage = self.close().await?;
        truncate(&self.shard, storage, self.split.clone(), head_offset).await
    }

    /// The stream takes the place of the one before, which ends first. One that names no range keeps the one
    /// before.
    async fn append_entries(
        &self,
        term: i64,
        split: Option<SplitRange>,
        requests: Requests,
        replies: Replies,
    ) -> Result<Promise<Result<(), ShardError>>, ShardError> {
        let is_streaming = self.is_streaming();
        if is_streaming && term == INVALID_TERM {
            // It may be of an earlier leader than the one whose stream is open
            return Err(ShardError::StreamAlreadyOpen);
        }
        if term != INVALID_TERM && term != self.term {
            return Err(ShardError::TermInvalid {
                term,
                current: self.term,
            });
        }
        if is_streaming {
            tracing::warn!(
                namespace = self.shard.inner.namespace,
                shard = self.shard.inner.id,
                term,
                "Replacing the replication stream of the leader"
            );
        }
        let storage = self.close().await?;
        let split = split.or_else(|| self.split.clone());
        // Once its stream has ended, whose first entry makes it a follower
        let follows = self.follows.get();
        Ok(follow(
            &self.shard,
            storage,
            split,
            follows,
            (requests, replies),
        ))
    }
}
