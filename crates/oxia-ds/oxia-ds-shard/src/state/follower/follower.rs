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
use oxia_ds_db::{Database, DatabaseReader};
use oxia_proto::replication::EntryId;
use oxia_stream::{Replies, Requests};
use roble::Fs;

use super::replication_receiver::{LeaderStream, ReplicationReceiver};
use crate::error::ShardError;
use crate::log::Log;
use crate::shard::{ShardContext, Storage};
use crate::state::CommitOffset;
use crate::state::apply_worker::{Applier, ApplyWorker};
use crate::state::leader::become_leader;
use crate::state::{Changed, check_new_term, check_term, fence, follow, truncate};
use crate::transport::ReplicationProvider;
use crate::{
    FencedHead, Leadership, NewTermConfig, Role, ShardLifecycle, ShardReader, ShardRole,
    ShardSession, ShardStatus, ShardWriter, SplitRange,
};

/// A shard that takes the entries of the leader of its term, and applies those that the
/// leader committed.
///
/// The leader opens one stream after another, as its connections break: the last one counts. Each has a
/// worker of its own, which appends to the log until the stream has ended, and its last entry is durable, or
/// dropped: so the next stream starts from where the log then ends.
pub(crate) struct Follower<F: Fs + 'static, R: ReplicationProvider + 'static> {
    shard: Rc<ShardContext<F, R>>,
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
    Idle(CommitOffset),
    /// The worker of the stream.
    Streaming(ReplicationReceiver),
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Follower<F, R> {
    /// The follower of `storage`, whose state has closed: see [`follow`](crate::state::follow). Without a
    /// `stream`, it waits for one.
    pub(in crate::state) fn new(
        shard: &Rc<ShardContext<F, R>>,
        storage: Storage<F>,
        split: Option<SplitRange>,
        follows: bool,
        stream: Option<LeaderStream>,
    ) -> Self {
        let Storage { log, db, commit } = storage;
        let term = db.reader().term().number;
        let ctx = &shard.ctx;
        let hash_range = split.as_ref().map(|split| split.hash_range.clone());
        let applier = Applier::new(shard, term, &log, commit.committed());
        let worker = ApplyWorker::new(ctx.child_token(), applier.filter(hash_range), db);
        let follows = Rc::new(Cell::new(follows));
        let stream = match stream {
            None => FollowerStream::Idle(commit),
            Some(stream) => FollowerStream::Streaming(ReplicationReceiver::new(
                ctx.child_token(),
                Rc::clone(shard),
                term,
                log.clone(),
                commit,
                stream,
                Rc::clone(&follows),
            )),
        };
        Follower {
            shard: Rc::clone(shard),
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
        matches!(&*running, Some((FollowerStream::Streaming(receiver), _)) if receiver.is_streaming())
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardRole for Follower<F, R> {
    fn role(&self) -> Role {
        if self.follows.get() {
            Role::Follower
        } else {
            Role::Fenced
        }
    }
}

/// It refuses the clients, who go to the leader.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardWriter for Follower<F, R> {}
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardReader<F> for Follower<F, R> {}
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardSession for Follower<F, R> {}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardLifecycle<F, R> for Follower<F, R> {
    fn term(&self) -> i64 {
        self.term
    }

    fn log(&self) -> Option<&Log> {
        Some(&self.log)
    }

    fn followed(&self) -> Option<i64> {
        self.follows.get().then_some(self.term)
    }

    /// Ends the stream, if one is open, and waits for the entries in flight. The log then ends where the
    /// member says it does.
    async fn close(&self) -> Result<Storage<F>, ShardError> {
        let running = self.running.take();
        let (stream, worker) = running.ok_or(ShardError::Closed)?;
        let commit = match stream {
            FollowerStream::Idle(commit) => Ok(commit),
            FollowerStream::Streaming(receiver) => receiver.close().await,
        };
        let (log, db) = (self.log.clone(), worker.close().await?);
        let commit = commit?;
        Ok(Storage { log, db, commit })
    }

    async fn new_term(
        &self,
        term: Option<i64>,
        config: Option<NewTermConfig>,
    ) -> Result<Changed<F, R, FencedHead>, ShardError> {
        let term = check_new_term(&self.shard, self.term, term, config.as_ref())?;
        let storage = self.close().await?;
        Ok(fence(&self.shard, storage, term, config.as_ref(), self.followed()).await)
    }

    async fn become_leader(
        &self,
        ctx: &CancellationToken,
        leadership: Leadership,
    ) -> Result<Changed<F, R, ()>, ShardError> {
        check_term(leadership.term, self.term)?;
        let storage = self.close().await?;
        become_leader(ctx, &self.shard, storage, &leadership, self.followed()).await
    }

    async fn get_status(&self) -> Result<ShardStatus, ShardError> {
        Ok(ShardStatus::of_member(self.role(), self.term, &self.log))
    }

    /// It keeps the range that it has. No stream may be open, and nothing of its leader may be here yet.
    async fn truncate(
        &self,
        term: i64,
        head: EntryId,
    ) -> Result<Changed<F, R, EntryId>, ShardError> {
        if self.is_streaming() {
            return Err(ShardError::StreamAlreadyOpen);
        }
        if self.follows.get() {
            let role = Role::Follower;
            return Err(ShardError::RoleInvalid { role });
        }
        check_term(term, self.term)?;
        let storage = self.close().await?;
        let split = self.split.clone();
        Ok(truncate(&self.shard, storage, split, &head).await)
    }

    /// The stream takes the place of the one before, which ends first. One that names no range keeps the one
    /// before.
    async fn append_entries(
        &self,
        term: i64,
        split: Option<SplitRange>,
        requests: Requests,
        replies: Replies,
    ) -> Result<Changed<F, R, Promise<Result<(), ShardError>>>, ShardError> {
        check_term(term, self.term)?;
        if self.is_streaming() {
            tracing::warn!(
                namespace = self.shard.namespace,
                shard = self.shard.id,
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
