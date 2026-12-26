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
//! [`ShardDirector`] holds them, by their id: a call gets its [`Shard`] there, and then calls it.
//!
//! A shard is an actor: one task alone has its state, and takes the calls that change it one at a
//! time. The callers have a handle on it, the [`ShardHandle`]. Its status doesn't wait for those
//! calls.
//!
//! The state is the role that the shard has in its term, as Go's leader and follower controllers. So
//! far, there is one: `NotMember`, before the first term. The `Log` and the `Replica`, this member's
//! copy of the shard with its [database](oxia_db), go from one role to the next, open. What takes the
//! entries of a leader is there too (`follower`), and so are the calls between the members ([`rpc`]).
//!
//! The crate knows nothing of the slots, of the coordinator and of gRPC's servers: the data server
//! runs their calls on the shards.

#![allow(
    async_fn_in_trait,
    reason = "a shard's tasks run on the thread of its slot: their futures are not sent"
)]

mod config;
mod director;
pub mod error;
mod files;
#[allow(
    dead_code,
    unused_imports,
    reason = "what uses it comes in the next patches"
)]
mod follower;
#[allow(
    dead_code,
    unused_imports,
    reason = "what uses it comes in the next patches"
)]
mod log;
mod notmember;
#[allow(
    dead_code,
    unused_imports,
    reason = "what uses it comes in the next patches"
)]
mod replica;
pub mod rpc;
mod shard;

use std::rc::Rc;

use oxia_key::compare::Encoder;

pub use self::config::{DEFAULT_SEGMENT_SIZE, DirectorConfig, LogConfig};
pub use self::director::Director;
pub use self::shard::{Role, ShardHandle, ShardStatus};

use self::error::ShardError;

/// A shard of a data slot on this member, as Go's leader and follower controllers.
///
/// The calls that change it run one at a time, in the order in which they come. A call goes on to
/// its end even if its caller goes away. [`get_status`](Self::get_status) doesn't wait for them.
///
/// Once it is [closed](Self::close), or once the server closes, it refuses every call, with
/// [`ShardError::Closed`].
pub trait Shard {
    /// The id of the shard.
    #[must_use]
    fn id(&self) -> i64;

    // The coordinator

    /// The status of the shard, as Go's `GetStatus`. While a change is under way, it is the one
    /// from before it.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotMember`]: the files of the shard aren't open.
    async fn get_status(&self) -> Result<ShardStatus, ShardError>;

    // A standalone server, the backups, and the close of the server

    /// Opens the shard, if no call did yet, with `key_sorting` if its database is new, and returns
    /// its term, or -1 without one.
    ///
    /// # Errors
    ///
    /// Those of the database and of the log.
    async fn open(&self, namespace: &str, key_sorting: Option<Encoder>) -> Result<i64, ShardError>;

    /// The offset of the last entry applied to the database, as Go's `CommitOffset`.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotMember`]: no call opened the shard.
    async fn commit_offset(&self) -> Result<i64, ShardError>;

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

    /// The shard `id`, which must have the role `role`, if one is given. The calls that change the
    /// shard give none: it takes them in their order, and checks its role as each of them starts.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotMember`]: the slot doesn't run the shard.
    /// - [`ShardError::InvalidStatus`]: the shard doesn't have the role.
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

    /// Forgets the shard `id`.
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
