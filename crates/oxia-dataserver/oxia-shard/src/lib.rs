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

//! The shards of a data slot, as `oxiad/dataserver` has those of the server in Go. A
//! [`ShardDirector`] holds them, by their id: a call gets its [`Shard`] there, and then calls it,
//! with the trait of who calls:
//!
//! - the clients: [`ShardWriter`], [`ShardReader`] and [`ShardSession`], on the leader;
//! - the coordinator: [`ShardControl`], which moves the shard between terms and roles;
//! - the leader of the shard, on another server: [`ShardReplication`].
//!
//! The arguments and the results of the coordinator's calls, such as [`Leadership`] and
//! [`FencedHead`], are of the crate: the data server decodes the calls into them, and encodes the
//! results into the responses.
//!
//! A shard is an actor: one task alone has its state, and takes the calls that change it one at a
//! time. The callers have a handle on it, the [`ShardHandle`]. The clients of the shard, and its
//! status, don't wait for those calls.
//!
//! The state is the role that the shard has in its term, as Go's leader and follower controllers:
//! `NotMember` before its first term, `Fenced` between two leaders, a `Follower` of the leader of its
//! term (`follower`), or its `Leader` (`leader`), which has the `Quorum`, and sends the entries to
//! the other members with the calls of a [`provider`]. The `Log` and the `Replica`, this member's
//! copy of the shard with its [database](oxia_db), go from one role to the next, open.
//!
//! The crate knows nothing of the slots, of the coordinator and of gRPC's servers: the data server
//! (`oxia-server`) runs their calls on the shards.

#![allow(
    async_fn_in_trait,
    reason = "a shard's tasks run on the thread of its slot: their futures are not sent"
)]

mod actor;
mod clients;
mod config;
mod control;
mod director;
mod env;
pub mod error;
mod fenced;
mod follower;
mod handle;
mod leader;
mod log;
mod message;
mod metrics;
mod notmember;
mod promise;
pub mod provider;
mod published;
mod replica;
mod replication;
mod state;
mod status;
mod storage;
mod stream;
mod write_stream;

use std::rc::Rc;

pub use self::clients::{ShardReader, ShardSession, ShardWriter};
pub use self::config::{DEFAULT_SEGMENT_SIZE, DirectorConfig, LogConfig};
pub use self::control::ShardControl;
pub use self::director::Director;
pub use self::fenced::FencedHead;
pub use self::handle::ShardHandle;
pub use self::leader::{
    FollowerHead, Leadership, NewFollower, Notifications, Observer, SequenceUpdates,
};
pub use self::metrics::LeaderCount;
pub use self::promise::Promise;
pub use self::replication::ShardReplication;
pub use self::status::{Role, ShardStatus};
#[cfg(any(test, feature = "test-util"))]
pub use self::stream::LocalClient;
pub use self::stream::{Replies, Requests};
pub use self::write_stream::MAX_WRITE_STREAM_PENDING_WRITES;
/// The features that the shards support, which the server announces to the coordinator.
pub use oxia_db::feature;
/// What the reads of a shard give.
pub use oxia_db::{Gets, Keys, Records};
/// What the coordinator sets for a new term, beyond its number, the range of a split child, the
/// statistics of the database of a shard, and the offset of no entry.
pub use oxia_db::{INVALID_OFFSET, NewTermConfig, SplitRange, Stats};

use self::error::ShardError;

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
    ShardWriter + ShardReader + ShardSession + ShardControl + ShardReplication
{
    /// The id of the shard.
    #[must_use]
    fn id(&self) -> i64;

    /// Closes the shard, as the server shuts down. Closing it again does nothing.
    ///
    /// # Errors
    ///
    /// Those of the log and of the database, which are logged too: both close even if one of them
    /// fails to. [`ShardError::Closed`] if a task that had them panicked. It closes all the same.
    async fn close(&self) -> Result<(), ShardError>;
}

/// The shards of a data slot, by their id, as Go's `ShardsDirector`. It only holds them: a call
/// gets its shard here, and then calls it.
pub trait ShardDirector {
    /// What it holds.
    type Shard: Shard;

    /// The shard `id`, which must have the role `role`, if one is given.
    ///
    /// A call of a client gives the leader's, and hears at once that the client has to go
    /// elsewhere. The calls that change the shard give none: it takes them in their order, and
    /// checks its role as each of them starts.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotMember`]: the slot doesn't run the shard.
    /// - [`ShardError::NotLeader`]: `role` is the leader's: the shard has another, or isn't here.
    /// - [`ShardError::InvalidStatus`]: `role` is another one, which the shard doesn't have.
    /// - [`ShardError::Closed`]: the server closes, and the shard isn't here; or the shard is
    ///   closed, for a call with a role.
    fn get(&self, id: i64, role: Option<Role>) -> Result<Rc<Self::Shard>, ShardError>;

    /// The shard `id`, which the slot runs from now on, if it didn't. The calls to it open its log
    /// and its database.
    ///
    /// # Errors
    ///
    /// [`ShardError::Closed`] once the server closes.
    fn get_or_create(&self, id: i64) -> Result<Rc<Self::Shard>, ShardError>;

    /// Forgets the shard `id`, once it is [deleted](ShardControl::delete).
    fn remove(&self, id: i64);

    /// Closes the shards, all together, then the calls to the followers. Every shard refuses its
    /// calls from the start. One that fails to close is logged, and is closed all the same. They
    /// stay here, for the late calls to hear that they are closed, and no other comes. Closing them
    /// again does nothing.
    async fn close(&self);
}

// The tests of a shard through its API, and what the tests of the other modules, and of the crates that
// build on this one, run on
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
#[path = "test/lib/mod.rs"]
pub mod tests;

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
oxia_rt::test_global_allocator!();
