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

//! A shard on this member, which is an actor: one task alone has its [`ShardState`], the role that
//! the shard has in its term, with what belongs to it. [`ShardRole`] is what a shard does in each
//! of them.
//!
//! - The [`ShardHandle`] is the handle on it, that its [director](crate::ShardDirector) holds:
//!   every call to the shard is a method of it.
//! - Those that move the shard from one role to the next, or that need its database in any role,
//!   are messages (`call`) to its main loop (`actor`), which takes them one at a time, in the order
//!   in which they come, but for a later term, which goes ahead. A change runs in a task of its
//!   own, with the state of the shard, and gives it back in its next role: the loop never waits for
//!   anything but the next message.
//! - Those of the clients (`clients`), and the status, don't go through the loop, nor wait for a
//!   change: they take what the shard [publishes](Published).
//!
//! The shard closes with its context, which the loop waits for too: the change that is under way
//! ends, then the role, and then the files close.

mod actor;
mod call;
mod clients;
mod env;
mod handle;
mod promise;
mod published;
mod state;
mod status;

use oxia_async::CancellationToken;
use roble::Fs;

pub(crate) use self::env::ShardEnv;
pub use self::handle::ShardHandle;
pub(crate) use self::promise::Committed;
pub use self::promise::Promise;
pub(crate) use self::published::Published;
pub(crate) use self::state::ShardState;
pub use self::status::{Role, ShardStatus};
use crate::error::ShardError;
use crate::files::Files;
use crate::leader::Leader;
use crate::replica::Replica;
use crate::replication::{ReplicationProvider, Stream};
use crate::{FencedHead, Leadership, NewTermConfig, SplitRange};

/// What a change of a shard gives back: the shard in its next role, or as it was if it
/// refused the change, or none if its files are closed; and the answer to the call.
pub(crate) type Changed<F, R, T> = (Option<ShardState<F, R>>, Result<T, ShardError>);

/// What a shard does in a role. A change consumes the role, and gives the next one.
///
/// One that waits for another server does so in its own context, `ctx`: cancelled, it waits no
/// longer. The role that it starts lives in the context of the shard, and outlasts it.
pub(crate) trait ShardRole<F: Fs + 'static, R: ReplicationProvider + 'static>:
    Sized + Into<ShardState<F, R>>
{
    /// The role, as the shard reports it: each [publishes](Published) its own as it starts.
    fn role(&self) -> Role {
        self.replica().env().published.role()
    }

    /// This member's copy of the shard.
    fn replica(&self) -> &Replica<F, R>;

    /// Ends the parts of the role, and gives back the files, which the next role goes on with.
    ///
    /// Nothing works on them then, but the reads in progress of the clients, which have the only
    /// other handles on the database: what the role appended to the log is durable, or dropped,
    /// and its apply ended between two entries. The next role goes on with nothing else of this
    /// one: its apply starts from the replica alone.
    async fn stop(self) -> Files<F, R>;

    /// The leader, which alone serves the clients.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`] in every other role.
    fn leader(&self) -> Result<&Leader<F, R>, ShardError> {
        Err(ShardError::NotLeader { role: self.role() })
    }

    /// Fences the shard in `term`, with `config`, if the call has one, and returns where its
    /// log ends, for the election.
    async fn new_term(self, term: i64, config: Option<&NewTermConfig>)
    -> Changed<F, R, FencedHead>;

    /// Leads the shard in the term of `leadership`, once its followers agree.
    async fn become_leader(
        self,
        ctx: &CancellationToken,
        leadership: &Leadership,
    ) -> Changed<F, R, ()>;

    /// Drops the entries of the log after `head_offset`, the last one in common with the
    /// leader of `term`, and returns the offset of the last one left.
    async fn truncate(self, term: i64, head_offset: i64) -> Changed<F, R, i64>;

    /// Takes the entries of `stream`, of the leader of `term`, or of one that doesn't say
    /// it. The promise is kept once the stream ends.
    async fn replicate(
        self,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Changed<F, R, oxia_async::Promise<Result<(), ShardError>>>;

    /// Replaces the log and the database with the snapshot of `stream`, of the leader of
    /// `term`, or of one that doesn't say it.
    async fn install_snapshot(
        self,
        ctx: &CancellationToken,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Changed<F, R, ()>;
}

// The tests of a shard, and what those of the other modules ask one
#[cfg(any(test, feature = "test-util"))]
#[allow(
    missing_docs,
    missing_debug_implementations,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::must_use_candidate,
    clippy::return_self_not_must_use,
    clippy::new_without_default
)]
#[cfg_attr(
    not(test),
    allow(dead_code, unused_imports, clippy::all, clippy::pedantic)
)]
#[path = "../test/shard/mod.rs"]
pub mod tests;
