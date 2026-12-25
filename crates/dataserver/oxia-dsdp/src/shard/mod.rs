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

//! The shards of a data slot, from `oxiad/dataserver/controller`. The [`director`] keeps
//! them, each a [`ShardHandle`], the gate that the calls to the shard pass. The arguments
//! and the results of those that move it from one role to the next are in [`term`].
//!
//! A `Shard` is in the role that it has in its term, as Go's leader and follower
//! controllers: `NotMember` before its first term, `Fenced` between two leaders, a
//! `Follower` of the leader of its term (`follow`), or its `Leader` (`lead`). Every role has
//! the same log and database, its `Storage`, which stay open from one role to the next, and
//! the parts of its own: its ends of the replication (`replica`), and the `Quorum` of a
//! leader (`quorum`).

pub mod director;
mod env;
mod fenced;
mod follow;
mod handle;
pub(crate) mod lead;
mod not_member;
mod quorum;
mod replica;
mod shard;
mod stopped;
mod storage;
pub mod term;

use oxia_async::Promise;
use roble::Fs;

use crate::error::ShardError;
use crate::rpc::rpc_provider::ReplicationRpc;

pub(crate) use self::env::{ShardEnv, ShardMetrics};
use self::fenced::Fenced;
use self::follow::Follower;
pub use self::handle::ShardHandle;
use self::lead::Leader;
use self::not_member::NotMember;
use self::replica::Stream;
use self::shard::Shard;
use self::stopped::Stopped;
pub(crate) use self::storage::Storage;
use self::term::{FencedHead, Leadership, Role, ShardStatus, SplitRange, TermConfig};

/// What a change of a shard gives back: the shard in its next role, or as it was if it
/// refused the change, or none if its files are closed; and the answer to the call.
type Change<F, R, T> = (Option<Shard<F, R>>, Result<T, ShardError>);

/// What a shard does in a role. A change consumes the role, and gives the next one.
trait ShardRole<F: Fs + 'static, R: ReplicationRpc + 'static>: Sized + Into<Shard<F, R>> {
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
