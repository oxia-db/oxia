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

//! A shard, in whatever role it has, and what it does in each.

use oxia_async::Promise;
use roble::Fs;

use crate::error::ShardError;
use crate::replica::Stream;
use crate::rpc::ReplicationRpc;
use crate::term::{FencedHead, Leadership, Role, ShardStatus, SplitRange, TermConfig};
use crate::{Fenced, Follower, Leader, NotMember, Stopped, Storage};

/// What a change of a shard gives back: the shard in its next role, or as it was if it
/// refused the change, or none if its files are closed; and the answer to the call.
pub(crate) type Change<F, R, T> = (Option<Shard<F, R>>, Result<T, ShardError>);

/// What a shard does in a role. A change consumes the role, and gives the next one.
pub(crate) trait ShardRole<F: Fs + 'static, R: ReplicationRpc + 'static>:
    Sized + Into<Shard<F, R>>
{
    /// The role, as the shard reports it.
    fn role(&self) -> Role;

    /// The log and the database.
    fn storage(&self) -> &Storage<F, R>;

    /// Ends the parts of the role.
    async fn stop(self) -> Stopped<F, R>;

    /// The leader, which alone serves the clients.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`] in every other role.
    fn leader(&self) -> Result<&Leader<F, R>, ShardError> {
        Err(ShardError::NotLeader { role: self.role() })
    }

    /// The status of the shard.
    async fn status(&self) -> ShardStatus;

    /// Fences the shard in `term`, with the options of `config`, if the call has some, and
    /// returns where its log ends, for the election.
    async fn new_term(self, term: i64, config: Option<&TermConfig>) -> Change<F, R, FencedHead>;

    /// Leads the shard in the term of `leadership`, unless `cancelled` completes first.
    async fn become_leader(
        self,
        leadership: &Leadership,
        cancelled: impl Future<Output = ()>,
    ) -> Change<F, R, ()>;

    /// Drops the entries of the log after `head_offset`, the last one in common with the
    /// leader of `term`, and returns the offset of the last one left.
    async fn truncate(self, term: i64, head_offset: i64) -> Change<F, R, i64>;

    /// Takes the entries of `stream`, of the leader of `term`, or of one that doesn't say
    /// it. The promise is kept once the stream ends.
    async fn replicate(
        self,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Change<F, R, Promise<Result<(), ShardError>>>;

    /// Replaces the log and the database with the snapshot of `stream`, of the leader of
    /// `term`, or of one that doesn't say it.
    async fn install_snapshot(
        self,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Change<F, R, ()>;
}

/// A shard on this member, in the role that it has in its term.
pub(crate) enum Shard<F: Fs + 'static, R: ReplicationRpc + 'static> {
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
        impl<F: Fs + 'static, R: ReplicationRpc + 'static> From<$role<F, R>> for Shard<F, R> {
            fn from(role: $role<F, R>) -> Self {
                Shard::$role(role)
            }
        }
    )*};
}

from_role!(NotMember, Fenced, Follower, Leader);

macro_rules! in_role {
    ($shard:expr, $role:ident => $call:expr) => {
        match $shard {
            Shard::NotMember($role) => $call,
            Shard::Fenced($role) => $call,
            Shard::Follower($role) => $call,
            Shard::Leader($role) => $call,
        }
    };
}

/// Passes each call to the role.
impl<F: Fs + 'static, R: ReplicationRpc + 'static> ShardRole<F, R> for Shard<F, R> {
    fn role(&self) -> Role {
        in_role!(self, role => role.role())
    }

    fn storage(&self) -> &Storage<F, R> {
        in_role!(self, role => role.storage())
    }

    async fn stop(self) -> Stopped<F, R> {
        in_role!(self, role => role.stop().await)
    }

    fn leader(&self) -> Result<&Leader<F, R>, ShardError> {
        in_role!(self, role => role.leader())
    }

    async fn status(&self) -> ShardStatus {
        in_role!(self, role => role.status().await)
    }

    async fn new_term(self, term: i64, config: Option<&TermConfig>) -> Change<F, R, FencedHead> {
        in_role!(self, role => role.new_term(term, config).await)
    }

    async fn become_leader(
        self,
        leadership: &Leadership,
        cancelled: impl Future<Output = ()>,
    ) -> Change<F, R, ()> {
        in_role!(self, role => role.become_leader(leadership, cancelled).await)
    }

    async fn truncate(self, term: i64, head_offset: i64) -> Change<F, R, i64> {
        in_role!(self, role => role.truncate(term, head_offset).await)
    }

    async fn replicate(
        self,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Change<F, R, Promise<Result<(), ShardError>>> {
        in_role!(self, role => role.replicate(term, split, stream).await)
    }

    async fn install_snapshot(
        self,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Change<F, R, ()> {
        in_role!(self, role => role.install_snapshot(term, split, stream).await)
    }
}
