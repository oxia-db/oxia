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
//! the other members with the calls of [`replication`]. The `Log` and the `Replica`, this member's
//! copy of the shard with its [database](oxia_db), go from one role to the next, open.
//!
//! The crate knows nothing of the slots, of the coordinator and of gRPC's servers: the data server
//! (`oxia-server`) runs their calls on the shards.

#![allow(
    async_fn_in_trait,
    reason = "a shard's tasks run on the thread of its slot: their futures are not sent"
)]

mod config;
mod director;
pub mod error;
mod fenced;
mod files;
mod follower;
mod leader;
mod log;
mod metrics;
mod notmember;
mod replica;
pub mod replication;
mod shard;

use std::rc::Rc;

pub use self::config::{DEFAULT_SEGMENT_SIZE, DirectorConfig, LogConfig};
pub use self::director::Director;
pub use self::fenced::FencedHead;
pub use self::leader::{FollowerHead, Leadership, NewFollower, Notifications, Observer};
pub use self::metrics::LeaderCount;
pub use self::shard::{
    Promise, Role, Shard, ShardControl, ShardHandle, ShardReader, ShardReplication, ShardSession,
    ShardStatus, ShardWriter,
};
/// The features that the shards support, which the server announces to the coordinator.
pub use oxia_db::feature;
/// What the reads of a shard give, and what ends one before its database closes.
pub use oxia_db::{EndOnClose, Gets, Keys, ReadInProgress, Records, SequenceUpdates};
/// What the coordinator sets for a new term, beyond its number, the range of a split child, the
/// statistics of the database of a shard, and the offset of no entry.
pub use oxia_db::{INVALID_OFFSET, NewTermConfig, SplitRange, Stats};

use self::error::ShardError;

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

// The tests of the director, whose slot the tests of the server run on too
#[cfg(any(test, feature = "test-util"))]
pub use self::director::tests;

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
oxia_rt::test_global_allocator!();
