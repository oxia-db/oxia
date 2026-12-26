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
use crate::files::Files;
use crate::leader;
use crate::replica::{Applying, Replica};
use crate::rpc::{ReplicationRpc, Stream};
use crate::shard::{Changed, ShardRole};
use crate::{FencedHead, Leadership, NewTermConfig, Role, SplitRange};

/// A shard that takes the entries of the leader of its term, and applies those that the
/// leader committed.
pub(crate) struct Follower<F: Fs, R> {
    replica: Replica<F, R>,
    /// The streams of the leader, whose entries go to the log.
    upstream: Upstream<F, R>,
    /// The range of the split child that the member observes the parent for, in this term.
    split: Option<SplitRange>,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Follower<F, R> {
    /// The follower of `files`, whose role ended: it has nothing of the leader yet, and keeps
    /// only what is in the range of `split`, if any, of what it applies.
    pub(crate) fn new(files: Files<F, R>, split: Option<SplitRange>) -> Self {
        let Files { log, replica } = files;
        let env = Rc::clone(replica.env());
        // Another member leads: the streams that the clients opened here end
        env.end_streams();
        // A stream alone makes no follower, as in Go, but its first entry does
        replica.publish(Role::Fenced);
        let ctx = env.ctx.child_token();
        let hash_range = split.as_ref().map(|split| split.hash_range.clone());
        let applying = Applying::new(&replica).filter(hash_range);
        Follower {
            upstream: Upstream::new(env, replica.term().number, log),
            replica: replica.start(ctx, applying),
            split,
        }
    }

    /// The leader truncated the log, or sent a snapshot: the shard reports that it follows.
    pub(crate) fn join(&self) {
        self.replica.env().published.follow();
    }

    /// Takes the entries of `stream`, once the one before has ended. The promise is kept once
    /// `stream` ends.
    pub(crate) async fn follow(
        mut self,
        stream: Stream,
    ) -> (Self, Promise<Result<(), ShardError>>) {
        let (upstream, ended) = self.upstream.follow(stream).await;
        self.upstream = upstream;
        (self, ended)
    }

    pub(super) fn is_streaming(&self) -> bool {
        self.upstream.is_streaming()
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> ShardRole<F, R> for Follower<F, R> {
    fn replica(&self) -> &Replica<F, R> {
        &self.replica
    }

    async fn stop(mut self) -> Files<F, R> {
        let log = self.upstream.close().await;
        self.replica.stop().await;
        let replica = self.replica;
        Files { log, replica }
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
        let role = self.role();
        let refused = if self.is_streaming() {
            Some(ShardError::Replicating)
        } else if role == Role::Follower {
            Some(ShardError::InvalidStatus { role })
        } else {
            self.replica.check_term(term).err()
        };
        if let Some(error) = refused {
            return (Some(self.into()), Err(error));
        }
        let split = self.split.clone();
        let mut files = self.stop().await;
        let truncated = files.truncate(head_offset).await;
        let follower = Follower::new(files, split);
        if truncated.is_ok() {
            follower.join();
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
        if split.is_some() && split != self.split {
            let files = self.stop().await;
            // Once its stream has ended, whose first entry makes it a follower
            let role = files.replica.env().published.role();
            self = Follower::new(files, split);
            if role == Role::Follower {
                self.join();
            }
        }
        let (follower, ended) = self.follow(stream).await;
        (Some(follower.into()), Ok(ended))
    }

    async fn install_snapshot(
        self,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
        ctx: &CancellationToken,
    ) -> Changed<F, R, ()> {
        if self.is_streaming() {
            return (Some(self.into()), Err(ShardError::Replicating));
        }
        let split = split.or_else(|| self.split.clone());
        snapshot::install(self, term, split, stream, ctx).await
    }
}
