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

//! A shard without a term.

use oxia_async::{CancellationToken, Promise};
use roble::Fs;

use crate::error::ShardError;
use crate::fenced::{check_new_term, fence};
use crate::follower::snapshot;
use crate::replica::Replica;
use crate::rpc::{ReplicationRpc, Stream};
use crate::shard::{Changed, ShardRole};
use crate::{FencedHead, Leadership, NewTermConfig, Role, ShardStatus, SplitRange};

/// A shard that has no term yet: a leader called this member before the coordinator did,
/// or the member lost its files. It takes a new term, or the snapshot of a leader.
pub(crate) struct NotMember<F: Fs, R> {
    replica: Replica<F, R>,
}

impl<F: Fs, R> NotMember<F, R> {
    pub(crate) fn new(replica: Replica<F, R>) -> Self {
        NotMember { replica }
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> ShardRole<F, R> for NotMember<F, R> {
    fn role(&self) -> Role {
        Role::NotMember
    }

    fn replica(&self) -> &Replica<F, R> {
        &self.replica
    }

    async fn stop(self) -> Replica<F, R> {
        self.replica
    }

    async fn status(&self) -> ShardStatus {
        self.replica.status(Role::NotMember)
    }

    async fn new_term(
        self,
        term: i64,
        config: Option<&NewTermConfig>,
    ) -> Changed<F, R, FencedHead> {
        if let Err(error) = check_new_term(&self.replica, term, config) {
            return (Some(self.into()), Err(error));
        }
        fence(self.replica, term, config).await
    }

    async fn become_leader(self, _: &Leadership, _: &CancellationToken) -> Changed<F, R, ()> {
        let role = Role::NotMember;
        (Some(self.into()), Err(ShardError::InvalidStatus { role }))
    }

    async fn truncate(self, _: i64, _: i64) -> Changed<F, R, i64> {
        let role = Role::NotMember;
        (Some(self.into()), Err(ShardError::InvalidStatus { role }))
    }

    // The leader then sends it a snapshot
    async fn replicate(
        self,
        _: i64,
        _: Option<SplitRange>,
        _: Stream,
    ) -> Changed<F, R, Promise<Result<(), ShardError>>> {
        (Some(self.into()), Err(ShardError::NotMember))
    }

    async fn install_snapshot(
        self,
        _: i64,
        split: Option<SplitRange>,
        stream: Stream,
        ctx: &CancellationToken,
    ) -> Changed<F, R, ()> {
        snapshot::install(self, split, stream, ctx).await
    }
}
