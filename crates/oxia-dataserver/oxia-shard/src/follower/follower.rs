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
use crate::error::ShardError;
use crate::fenced::{check_new_term, fence};
use crate::leader;
use crate::replica::{Applying, Replica};
use crate::rpc::{ReplicationRpc, Stream};
use crate::shard::{Changed, ShardRole};
use crate::{FencedHead, Leadership, NewTermConfig, Role, ShardStatus, SplitRange};

/// A shard that takes the entries of the leader of its term, and applies those that the
/// leader committed.
pub(crate) struct Follower<F: Fs, R> {
    replica: Replica<F, R>,
    /// The last stream of the leader, which may have ended.
    upstream: Option<Upstream>,
    /// The range of the split child that the member observes the parent for, in this term.
    split: Option<SplitRange>,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Follower<F, R> {
    /// The follower of `replica`, whose role ended: it has nothing of the leader yet, and keeps
    /// only what is in the range of `split`, if any, of what it applies.
    pub(crate) fn new(mut replica: Replica<F, R>, split: Option<SplitRange>) -> Self {
        // Another member leads: the streams that the clients opened here end
        replica.env().end_streams();
        // A stream alone makes no follower, as in Go, but its first entry does
        replica.env().published.set_role(Role::Fenced);
        let ctx = replica.env().ctx.child_token();
        let hash_range = split.as_ref().map(|split| split.hash_range.clone());
        let applying = Applying::new(&replica).filter(hash_range);
        replica.start(ctx, applying);
        Follower {
            replica,
            upstream: None,
            split,
        }
    }

    /// The leader truncated the log, or sent a snapshot: the shard reports that it follows.
    pub(crate) fn join(&self) {
        self.replica.env().published.set_role(Role::Follower);
    }

    /// Takes the entries of `stream`, once the one before has ended.
    pub(crate) fn follow(&mut self, stream: Stream) -> Promise<Result<(), ShardError>> {
        let replica = &self.replica;
        let (upstream, ended) = Upstream::new(
            replica.env().ctx.child_token(),
            Rc::clone(replica.env()),
            replica.term().number,
            replica.log().clone(),
            stream,
        );
        self.upstream = Some(upstream);
        ended
    }

    pub(super) fn is_streaming(&self) -> bool {
        let upstream = self.upstream.as_ref();
        upstream.is_some_and(|upstream| !upstream.has_ended())
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> ShardRole<F, R> for Follower<F, R> {
    fn replica(&self) -> &Replica<F, R> {
        &self.replica
    }

    async fn stop(mut self) -> Replica<F, R> {
        if let Some(upstream) = self.upstream {
            upstream.close().await;
        }
        self.replica.stop().await;
        self.replica
    }

    async fn status(&self) -> ShardStatus {
        self.replica.status()
    }

    async fn new_term(
        self,
        term: i64,
        config: Option<&NewTermConfig>,
    ) -> Changed<F, R, FencedHead> {
        if let Err(error) = check_new_term(&self.replica, term, config) {
            return (Some(self.into()), Err(error));
        }
        fence(self.stop().await, term, config).await
    }

    async fn become_leader(
        self,
        leadership: &Leadership,
        ctx: &CancellationToken,
    ) -> Changed<F, R, ()> {
        if let Err(error) = self.replica.check_term(leadership.term) {
            return (Some(self.into()), Err(error));
        }
        leader::become_leader(self.stop().await, leadership, ctx).await
    }

    async fn truncate(self, term: i64, head_offset: i64) -> Changed<F, R, i64> {
        let truncated = if self.is_streaming() {
            Err(ShardError::Replicating)
        } else if self.role() == Role::Follower {
            let role = Role::Follower;
            Err(ShardError::InvalidStatus { role })
        } else {
            self.replica.truncate(term, head_offset).await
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
    ) -> Changed<F, R, Promise<Result<(), ShardError>>> {
        let is_streaming = self.is_streaming();
        if term == INVALID_TERM && is_streaming {
            return (Some(self.into()), Err(ShardError::Replicating));
        }
        if term != INVALID_TERM
            && let Err(error) = self.replica.check_term(term)
        {
            return (Some(self.into()), Err(error));
        }
        if is_streaming {
            let env = self.replica.env();
            tracing::warn!(
                namespace = env.namespace,
                shard = env.shard,
                term,
                "Replacing the replication stream of the leader"
            );
        }
        if let Some(upstream) = self.upstream.take() {
            upstream.close().await;
        }
        if split.is_some() && split != self.split {
            let role = self.role();
            self = Follower::new(self.stop().await, split);
            if role == Role::Follower {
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
        ctx: &CancellationToken,
    ) -> Changed<F, R, ()> {
        if self.is_streaming() {
            return (Some(self.into()), Err(ShardError::Replicating));
        }
        let split = split.or_else(|| self.split.clone());
        snapshot::install(self, split, stream, ctx).await
    }
}
