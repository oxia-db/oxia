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

use oxia_async::Promise;
use oxia_db::INVALID_TERM;
use oxia_proto::io::oxia::proto::v1::HashRange;
use roble::Fs;

use super::snapshot;
use crate::error::ShardError;
use crate::fenced::{check_new_term, fence, truncate_log};
use crate::replica::{Applying, Local, Replica, Stream, Upstream};
use crate::rpc::ReplicationRpc;
use crate::{
    Change, Fenced, FencedHead, Leadership, Role, ShardRole, ShardStatus, Storage, TermConfig,
};

/// The hash range of a split child, whose member observes the parent for it, as the
/// streams of the parent say: the member keeps only its records of the parent's
/// snapshot and entries.
#[derive(Clone, Debug, PartialEq)]
pub struct SplitRange {
    /// The hash range of the child.
    pub hash_range: HashRange,
    /// The hash range of the parent, if the stream says it, which tells the child the
    /// notifications that it delivers.
    pub parent_hash_range: Option<HashRange>,
}

/// A shard that takes the entries of the leader of its term, and applies those that the
/// leader committed.
pub(crate) struct Follower<F: Fs, R> {
    storage: Storage<F, R>,
    local: Replica,
    /// The last stream of the leader, a [`Replica::Upstream`], which may have ended.
    upstream: Option<Replica>,
    /// Whether the member has something of the leader: a stream alone makes no follower, as in
    /// Go, but its first entry does.
    joined: Rc<Cell<bool>>,
    /// The range of the split child that the member observes the parent for, in this term.
    split: Option<SplitRange>,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Follower<F, R> {
    /// A follower that has nothing of the leader yet, and that keeps only what is in the
    /// range of `split`, if any, of what it applies.
    pub(crate) fn new(storage: Storage<F, R>, split: Option<SplitRange>) -> Self {
        // Another member leads: the streams that the clients opened here end
        storage.sm.end_streams();
        let ctx = storage.env.ctx.child_token();
        let hash_range = split.as_ref().map(|split| split.hash_range.clone());
        let applying = Applying::new(storage.clone()).filter(hash_range);
        Follower {
            storage,
            local: Replica::Local(Local::new(ctx, applying)),
            upstream: None,
            joined: Rc::default(),
            split,
        }
    }

    /// The leader truncated the log, or sent a snapshot: the shard reports that it follows.
    pub(crate) fn join(&self) {
        self.joined.set(true);
    }

    /// Takes the entries of `stream`, once the one before has ended.
    pub(crate) fn follow(&mut self, stream: Stream) -> Promise<Result<(), ShardError>> {
        let ctx = self.storage.env.ctx.child_token();
        let (storage, joined) = (self.storage.clone(), Rc::clone(&self.joined));
        let (upstream, ended) = Upstream::new(ctx, storage, joined, stream);
        self.upstream = Some(Replica::Upstream(upstream));
        ended
    }

    pub(super) fn is_streaming(&self) -> bool {
        let upstream = self.upstream.as_ref();
        upstream.is_some_and(|upstream| !upstream.has_ended())
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> ShardRole<F, R> for Follower<F, R> {
    fn role(&self) -> Role {
        if self.joined.get() {
            Role::Follower
        } else {
            Role::Fenced
        }
    }

    fn storage(&self) -> &Storage<F, R> {
        &self.storage
    }

    async fn stop(self) -> Storage<F, R> {
        if let Some(upstream) = self.upstream {
            upstream.close().await;
        }
        self.local.close().await;
        self.storage
    }

    async fn status(&self) -> ShardStatus {
        self.storage.status(self.role())
    }

    async fn new_term(self, term: i64, config: Option<&TermConfig>) -> Change<F, R, FencedHead> {
        if let Err(error) = check_new_term(&self.storage, term, config) {
            return (Some(self.into()), Err(error));
        }
        fence(self.stop().await, term, config).await
    }

    async fn become_leader(
        self,
        leadership: &Leadership,
        cancelled: impl Future<Output = ()>,
    ) -> Change<F, R, ()> {
        if let Err(error) = self.storage.check_term(leadership.term) {
            return (Some(self.into()), Err(error));
        }
        let fenced = Fenced::new(self.stop().await);
        fenced.become_leader(leadership, cancelled).await
    }

    async fn truncate(self, term: i64, head_offset: i64) -> Change<F, R, i64> {
        let truncated = if self.is_streaming() {
            Err(ShardError::Replicating)
        } else if self.joined.get() {
            let role = Role::Follower;
            Err(ShardError::InvalidStatus { role })
        } else {
            truncate_log(&self.storage, term, head_offset).await
        };
        if truncated.is_ok() {
            self.join();
        }
        (Some(self.into()), truncated)
    }

    /// A stream of the leader of the term takes the place of the one before. One that
    /// doesn't say its term doesn't, as it may be of an earlier leader.
    async fn replicate(
        mut self,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Change<F, R, Promise<Result<(), ShardError>>> {
        let is_streaming = self.is_streaming();
        if term == INVALID_TERM && is_streaming {
            return (Some(self.into()), Err(ShardError::Replicating));
        }
        if term != INVALID_TERM
            && let Err(error) = self.storage.check_term(term)
        {
            return (Some(self.into()), Err(error));
        }
        if is_streaming {
            tracing::warn!(
                namespace = self.storage.env.namespace,
                shard = self.storage.env.shard,
                term,
                "Replacing the replication stream of the leader"
            );
        }
        if let Some(upstream) = self.upstream.take() {
            upstream.close().await;
        }
        if split.is_some() && split != self.split {
            let joined = self.joined.get();
            self = Follower::new(self.stop().await, split);
            if joined {
                self.join();
            }
        }
        let ended = self.follow(stream);
        (Some(self.into()), Ok(ended))
    }

    async fn install_snapshot(
        self,
        _: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Change<F, R, ()> {
        if self.is_streaming() {
            return (Some(self.into()), Err(ShardError::Replicating));
        }
        let split = split.or_else(|| self.split.clone());
        snapshot::install(self, split, stream).await
    }
}
