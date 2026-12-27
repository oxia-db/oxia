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

//! A shard, in whatever role it has.

use oxia_async::{CancellationToken, Promise};
use oxia_db::INVALID_TERM;
use roble::Fs;

use super::{Changed, ShardRole};
use crate::error::ShardError;
use crate::fenced::Fenced;
use crate::follower::Follower;
use crate::leader::Leader;
use crate::log::Log;
use crate::notmember::NotMember;
use crate::replica::Replica;
use crate::replication::{ReplicationProvider, Stream};
use crate::{FencedHead, Leadership, NewTermConfig, SplitRange};

/// A shard whose files are open, in the role that it has in its term.
pub(crate) enum ShardState<F: Fs + 'static, R: ReplicationProvider + 'static> {
    /// It has no term yet.
    NotMember(NotMember<F, R>),
    /// Its term has no leader yet, as far as this member knows.
    Fenced(Fenced<F, R>),
    /// It takes the entries of the leader of its term.
    Follower(Follower<F, R>),
    /// It leads its term.
    Leader(Leader<F, R>),
}

macro_rules! from_role {
    ($($role:ident),*) => {$(
        impl<F: Fs + 'static, R: ReplicationProvider + 'static> From<$role<F, R>> for ShardState<F, R> {
            fn from(role: $role<F, R>) -> Self {
                ShardState::$role(role)
            }
        }
    )*};
}

from_role!(NotMember, Fenced, Follower, Leader);

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardState<F, R> {
    /// The shard of `log` and `replica`, which has no role: fenced in the term that its database
    /// recorded, or no member of it without one.
    pub(crate) fn new(log: Log, replica: Replica<F, R>) -> Self {
        if replica.term().number == INVALID_TERM {
            NotMember::new(log, replica).into()
        } else {
            Fenced::new(log, replica).into()
        }
    }
}

macro_rules! in_role {
    ($state:expr, $role:ident => $call:expr) => {
        match $state {
            ShardState::NotMember($role) => $call,
            ShardState::Fenced($role) => $call,
            ShardState::Follower($role) => $call,
            ShardState::Leader($role) => $call,
        }
    };
}

/// Passes each call to the role.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardRole<F, R> for ShardState<F, R> {
    fn replica(&self) -> &Replica<F, R> {
        in_role!(self, role => role.replica())
    }

    async fn stop(self) -> (Log, Replica<F, R>) {
        in_role!(self, role => role.stop().await)
    }

    fn leader(&self) -> Result<&Leader<F, R>, ShardError> {
        in_role!(self, role => role.leader())
    }

    async fn new_term(
        self,
        term: i64,
        config: Option<&NewTermConfig>,
    ) -> Changed<F, R, FencedHead> {
        in_role!(self, role => role.new_term(term, config).await)
    }

    async fn become_leader(
        self,
        ctx: &CancellationToken,
        leadership: &Leadership,
    ) -> Changed<F, R, ()> {
        in_role!(self, role => role.become_leader(ctx, leadership).await)
    }

    async fn truncate(self, term: i64, head_offset: i64) -> Changed<F, R, i64> {
        in_role!(self, role => role.truncate(term, head_offset).await)
    }

    async fn replicate(
        self,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Changed<F, R, Promise<Result<(), ShardError>>> {
        in_role!(self, role => role.replicate(term, split, stream).await)
    }

    async fn install_snapshot(
        self,
        ctx: &CancellationToken,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Changed<F, R, ()> {
        in_role!(self, role => role.install_snapshot(ctx, term, split, stream).await)
    }
}
