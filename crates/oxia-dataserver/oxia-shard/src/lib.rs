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
//! [`ShardDirector`] holds them, by their id: a call gets its [`Shard`] there, and then calls
//! it. A client reads from a leader with a [`Reader`]. The arguments and the results of the
//! coordinator's calls, such as [`Leadership`] and [`FencedHead`], are of the crate: the data
//! server decodes the calls into them, and encodes the results into the responses.
//!
//! A shard is an actor: one task alone has its state, and takes the calls that change it one at a
//! time. The [`Shard`] is the handle on it, and those calls are its methods. The clients of the
//! shard, and its status, don't wait for them.
//!
//! The state is the role that the shard has in its term, as Go's leader and follower
//! controllers: `NotMember` before its first term, `Fenced` between two leaders, a
//! `Follower` of the leader of its term (`follower`), or its `Leader` (`leader`), which has the
//! `Quorum`, and sends the entries to the other members with the calls of [`rpc`]. Every role
//! has the `Replica`, this member's copy of the shard: its log, and the [database](oxia_db) that
//! the log is applied to. It goes from one role to the next, with both open.
//!
//! The crate knows nothing of the slots, of the coordinator and of gRPC's servers: the data
//! server (`oxia-server`) runs the calls of the clients, of the coordinator and of the leaders
//! of other servers on the shards.

mod config;
mod director;
pub mod error;
mod fenced;
mod follower;
mod leader;
mod metrics;
mod notmember;
mod replica;
pub mod rpc;
mod shard;

use std::rc::Rc;

use roble::Fs;

pub use self::config::{DEFAULT_SEGMENT_SIZE, DirectorConfig, LogConfig};
pub use self::director::Director;
pub use self::fenced::FencedHead;
pub use self::leader::{FollowerHead, Leadership, NewFollower, Observer, Reader, Subscription};
pub use self::shard::{Promise, Role, Shard, ShardStatus};
/// The features that the shards support, which the server announces to
/// the coordinator.
pub use oxia_db::feature;
/// What the coordinator sets for a new term, beyond its number, the range of a split child, the
/// statistics of the database of a shard, and the offset of no entry.
pub use oxia_db::{INVALID_OFFSET, NewTermConfig, SplitRange, Stats};

use self::error::ShardError;
use self::rpc::ReplicationRpc;

/// What takes the writes of a shard, in the order in which they come: the quorum of its leader, and
/// the shard itself, which passes those of its clients on to it.
#[allow(
    async_fn_in_trait,
    reason = "a shard's tasks run on the thread of its slot: their futures are not sent"
)]
pub trait ShardWriter {
    /// What it writes.
    type Request;
    /// What it answers, once the write is applied.
    type Response;

    /// Takes `request`, after those of the calls before it, and promises its answer. It waits for
    /// nothing but room to take it: never for the disk, nor for another write.
    ///
    /// # Errors
    ///
    /// Why it doesn't take it: it doesn't lead, or the write is too large. What fails later comes
    /// with the promise.
    async fn write(&self, request: Self::Request) -> Result<Promise<Self::Response>, ShardError>;
}

/// A shard, as its director `D` gives it.
pub type ShardOf<D> = Rc<Shard<<D as ShardDirector>::Fs, <D as ShardDirector>::Rpc>>;

/// The shards of a data slot, by their id, as Go's `ShardsDirector`. It only holds them: a call
/// gets its shard here, and then calls it.
pub trait ShardDirector {
    /// The file system of the databases.
    type Fs: Fs + 'static;
    /// The calls of the leaders to their followers.
    type Rpc: ReplicationRpc + 'static;

    /// The shard `id`.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotMember`]: the slot doesn't run it.
    /// - [`ShardError::Closed`]: the server closes.
    fn get(&self, id: i64) -> Result<ShardOf<Self>, ShardError>;

    /// The shard `id`, for a call that only its leader serves, as Go's `GetLeader`: in another
    /// role, the shard refuses the call itself.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotLeader`]: the slot doesn't run it.
    /// - [`ShardError::Closed`]: the server closes.
    fn get_leader(&self, id: i64) -> Result<ShardOf<Self>, ShardError>;

    /// The shard `id`, which the slot runs from now on. The calls to it open its log and its
    /// database.
    ///
    /// # Errors
    ///
    /// [`ShardError::Closed`] once the server closes.
    fn create(&self, id: i64) -> Result<ShardOf<Self>, ShardError>;

    /// Forgets the shard `id`, once it is [deleted](Shard::delete).
    fn remove(&self, id: i64);

    /// Closes the shards, all together, then the calls to the followers. Every shard refuses its
    /// calls from the start. One that fails to close is logged, and is closed all the same. They
    /// stay here, for the late calls to hear that they are closed, and no other comes. Closing them
    /// again does nothing.
    #[allow(
        async_fn_in_trait,
        reason = "a shard's tasks run on the thread of its slot: their futures are not sent"
    )]
    async fn close(&self);
}

// The tests of the director, whose slot the tests of the server run on too
#[cfg(any(test, feature = "test-util"))]
pub use self::director::tests;

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
oxia_rt::test_global_allocator!();
