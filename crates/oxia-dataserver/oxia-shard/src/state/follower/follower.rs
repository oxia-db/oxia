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

use oxia_async::{CancellationToken, Promise};
use oxia_db::INVALID_TERM;
use roble::Fs;

use super::snapshot;
use super::upstream::Upstream;
use crate::change::Stream;
use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::state::fenced::{check_new_term, fence, truncate};
use crate::state::leader;
use crate::state::{Outcome, ShardRole};
use crate::storage::log::Log;
use crate::storage::replica::Replica;
use crate::{FencedHead, Leadership, NewTermConfig, Role, SplitRange};

/// A shard that takes the entries of the leader of its term, and applies those that the
/// leader committed.
pub(crate) struct Follower<F: Fs, R> {
    /// What has the log and the replica, for the entries of the streams of the leader.
    upstream: Upstream<F, R>,
    /// The range of the split child that the member observes the parent for, in this term.
    split: Option<SplitRange>,
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Follower<F, R> {
    /// The follower of `log` and `replica`, whose role ended: it has nothing of the leader yet, and keeps
    /// only what is in the range of `split`, if any, of what it applies.
    pub(crate) fn new(log: Log, replica: Replica<F, R>, split: Option<SplitRange>) -> Self {
        // Another member leads: the streams that the clients opened here end
        let shard_ctx = replica.shard_ctx();
        let next = Rc::new(shard_ctx.tasks.ctx().child_token());
        shard_ctx.opened().streams.replace(next).cancel();
        // A stream alone makes no follower, as in Go: its first entry does, or a truncation, or a snapshot
        shard_ctx.become_fenced(replica.term().number, log.reader().clone());
        let hash_range = split.as_ref().map(|split| split.hash_range.clone());
        let upstream = Upstream::new(log, replica, hash_range);
        Follower { upstream, split }
    }

    /// Takes the entries of `stream`, in place of the one before. The promise is kept once `stream`
    /// ends.
    pub(crate) fn follow(&mut self, stream: Stream) -> Promise<Result<(), ShardError>> {
        self.upstream.follow(stream)
    }

    pub(super) fn is_streaming(&self) -> bool {
        self.upstream.is_streaming()
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardRole<F, R> for Follower<F, R> {
    fn replica(&self) -> &Replica<F, R> {
        self.upstream.replica()
    }

    async fn stop(self) -> (Log, Replica<F, R>) {
        self.upstream.close().await
    }

    async fn new_term(
        self,
        term: i64,
        config: Option<&NewTermConfig>,
    ) -> Outcome<F, R, FencedHead> {
        if let Err(error) = check_new_term(self.replica(), term, config) {
            return (Some(self.into()), Err(error));
        }
        let (log, replica) = self.stop().await;
        fence(log, replica, term, config).await
    }

    async fn become_leader(
        self,
        ctx: &CancellationToken,
        leadership: &Leadership,
    ) -> Outcome<F, R, ()> {
        if let Err(error) = self.replica().check_term(leadership.term) {
            return (Some(self.into()), Err(error));
        }
        let (log, replica) = self.stop().await;
        leader::become_leader(ctx, log, replica, leadership).await
    }

    async fn truncate(self, term: i64, head_offset: i64) -> Outcome<F, R, i64> {
        let role = self.role();
        let refused = if self.is_streaming() {
            Some(ShardError::StreamAlreadyOpen)
        } else if role == Role::Follower {
            Some(ShardError::RoleInvalid { role })
        } else {
            self.replica().check_term(term).err()
        };
        if let Some(error) = refused {
            return (Some(self.into()), Err(error));
        }
        let split = self.split.clone();
        let (mut log, replica) = self.stop().await;
        let truncated = truncate(&mut log, replica.shard_ctx(), head_offset).await;
        let follower = Follower::new(log, replica, split);
        if truncated.is_ok() {
            follower.replica().shard_ctx().become_follower();
        }
        (Some(follower.into()), truncated)
    }

    /// A stream of the leader of the term takes the place of the one before. One that
    /// doesn't say its term doesn't, as it may be of an earlier leader.
    async fn replicate(
        mut self,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Outcome<F, R, Promise<Result<(), ShardError>>> {
        let is_streaming = self.is_streaming();
        if term == INVALID_TERM && is_streaming {
            return (Some(self.into()), Err(ShardError::StreamAlreadyOpen));
        }
        if term != INVALID_TERM
            && let Err(error) = self.replica().check_term(term)
        {
            return (Some(self.into()), Err(error));
        }
        if is_streaming {
            let shard_ctx = self.replica().shard_ctx();
            tracing::warn!(
                namespace = shard_ctx.namespace(),
                shard = shard_ctx.id,
                term,
                "Replacing the replication stream of the leader"
            );
        }
        if split.is_some() && split != self.split {
            let (log, replica) = self.stop().await;
            // Once its stream has ended, whose first entry makes it a follower
            let role = replica.shard_ctx().role();
            self = Follower::new(log, replica, split);
            if role == Role::Follower {
                self.replica().shard_ctx().become_follower();
            }
        }
        let ended = self.follow(stream);
        (Some(self.into()), Ok(ended))
    }

    async fn install_snapshot(
        self,
        ctx: &CancellationToken,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Outcome<F, R, ()> {
        if self.is_streaming() {
            return (Some(self.into()), Err(ShardError::StreamAlreadyOpen));
        }
        let split = split.or_else(|| self.split.clone());
        snapshot::install(ctx, self, term, split, stream).await
    }
}
