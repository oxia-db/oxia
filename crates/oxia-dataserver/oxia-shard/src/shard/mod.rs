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
//!   every call to the shard is a method of it. The traits that have them are by who calls:
//!   [`Shard`] is all of them.
//! - Those that move the shard from one role to the next (`control` and `replication`) are
//!   messages (`call`) to its main loop (`actor`), which takes them one at a time, in the order in which they come, but for a later
//!   term, which goes ahead. A change runs in a task of its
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
mod control;
mod env;
mod handle;
mod promise;
mod published;
mod replication;
mod state;
mod status;

use oxia_async::CancellationToken;
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{WriteRequest, WriteResponse};
use roble::Fs;

pub use self::clients::{ShardReader, ShardSession, ShardWriter};
pub use self::control::ShardControl;
pub(crate) use self::env::ShardEnv;
pub use self::handle::ShardHandle;
pub(crate) use self::promise::Committed;
pub use self::promise::Promise;
pub(crate) use self::published::Published;
pub use self::replication::ShardReplication;
pub(crate) use self::state::ShardState;
pub use self::status::{Role, ShardStatus};
use crate::error::ShardError;
use crate::files::Files;
use crate::leader::Leader;
use crate::replica::Replica;
use crate::replication::{ReplicationProvider, Stream};
use crate::{FencedHead, Leadership, NewTermConfig, SplitRange};

/// A shard of a data slot on this member, as Go's leader and follower controllers, with all the calls
/// that it takes. Each of its callers has a trait of its own: the clients [`ShardWriter`],
/// [`ShardReader`] and [`ShardSession`], the coordinator [`ShardControl`], and the leaders of other
/// servers [`ShardReplication`]. The methods here are for its slot.
///
/// The calls of the coordinator and of the leaders of other servers open it, and move it from one
/// role to the next, one at a time, in the order in which they come. A call goes on to its end even
/// if its caller goes away, but for [`become_leader`](ShardControl::become_leader). A later
/// [term](ShardControl::new_term) goes ahead of the calls that wait. The one under way ends early
/// for it, if it waits for another server, and so it does for the
/// [deletion](ShardControl::delete) of the shard, and for the next
/// [snapshot](ShardReplication::install_snapshot) of the same leader.
///
/// The calls of the clients don't wait for those: they go to the leader, or hear at once that
/// there is none. Nor does [`get_status`](ShardControl::get_status).
///
/// Once it is [closed](Self::close), or [deleted](ShardControl::delete), or once the server closes,
/// it refuses every call, with [`ShardError::Closed`].
pub trait Shard:
    ShardWriter<Request = WriteRequest, Response = WriteResponse>
    + ShardReader
    + ShardSession
    + ShardControl
    + ShardReplication
{
    /// The id of the shard.
    #[must_use]
    fn id(&self) -> i64;

    /// Opens the shard, if no call did yet, with `key_sorting` if its database is new, and returns
    /// its term, or -1 without one.
    ///
    /// # Errors
    ///
    /// Those of the database and of the log.
    async fn open(&self, namespace: &str, key_sorting: Option<Encoder>) -> Result<i64, ShardError>;

    /// Closes the shard, as the server shuts down. Closing it again does nothing.
    ///
    /// # Errors
    ///
    /// Those of the log and of the database, which are logged too: both close even if one of them
    /// fails to. [`ShardError::Closed`] if a task that had them panicked. It closes all the same.
    async fn close(&self) -> Result<(), ShardError>;

    /// Runs `stream`, of a client, while the shard leads, and returns what it ends with, or none if
    /// the shard ends it first: as it follows another leader, which the client is to ask, or as it
    /// closes. It goes on across the terms that the shard leads, as Go's calls that monitor the
    /// context of the leader. The shard doesn't wait for it, but for the cursors that it has.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`]: the shard doesn't lead as the stream comes.
    async fn while_leading<T>(
        &self,
        stream: impl Future<Output = T>,
    ) -> Result<Option<T>, ShardError>;
}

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
