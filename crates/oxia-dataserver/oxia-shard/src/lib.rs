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
//! [`ShardDirector`] holds them, by their id: a call gets its [`ShardHandle`] there, and then calls
//! it. The clients write to it as to a [`ShardWriter`], and read from it as from a
//! [`ShardReader`]. The arguments and the results of the coordinator's calls, such as
//! [`Leadership`] and [`FencedHead`], are of the crate: the data server decodes the calls into
//! them, and encodes the results into the responses.
//!
//! A shard is an actor: one task alone has its state, and takes the calls that change it one at a
//! time. The [`ShardHandle`] is the handle on it, and those calls are its methods. The clients of
//! the shard, and its status, don't wait for them.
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

use oxia_proto::io::oxia::proto::v1::{ListRequestView, RangeScanRequestView, ReadRequestView};
use roble::Fs;

pub use self::config::{DEFAULT_SEGMENT_SIZE, DirectorConfig, LogConfig};
pub use self::director::Director;
pub use self::fenced::FencedHead;
pub use self::leader::{FollowerHead, Leadership, NewFollower, Notifications, Observer};
pub use self::shard::{Promise, Role, ShardHandle, ShardStatus};
/// The features that the shards support, which the server announces to
/// the coordinator.
pub use oxia_db::feature;
/// What the reads of a shard give.
pub use oxia_db::{Gets, Keys, Records, SequenceUpdates};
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
    /// Why it doesn't take it:
    ///
    /// - [`ShardError::NotLeader`]: it doesn't lead, or its writes are frozen, for a split.
    /// - [`ShardError::Closed`]: the shard is closed.
    /// - [`ShardError::EntryTooLarge`]: the write doesn't fit in a segment of the log.
    ///
    /// Then, with the promise:
    ///
    /// - [`ShardError::WriteRejected`]: the write was rejected, and applied with no effect.
    /// - [`ShardError::NotApplied`]: the term ended before it was applied, as it or an entry
    ///   before it kept failing to apply: the next leader applies it.
    /// - [`ShardError::Rewound`]: an append before it failed, and the log dropped it.
    /// - Those of the log.
    async fn write(&self, request: Self::Request) -> Result<Promise<Self::Response>, ShardError>;
}

/// What the clients of a shard read it with: the replica of its leader, and the shard itself, which
/// passes their reads on to it.
///
/// A read is a cursor, which reads on as its results are taken. It borrows nothing of the shard,
/// and goes on while that changes its role. Dropping it ends the read, wherever it is. Until then
/// it keeps the database open: the shard waits for it before it closes the database.
///
/// The shard refuses every read with [`ShardError::NotLeader`] if it doesn't lead, and with
/// [`ShardError::Closed`] once it is closed.
#[allow(
    async_fn_in_trait,
    reason = "a shard's tasks run on the thread of its slot: their futures are not sent"
)]
pub trait ShardReader {
    /// The file system of the database.
    type Fs: Fs + 'static;

    /// The records of the gets of `request`, in their order, as Go's `Read`.
    ///
    /// # Errors
    ///
    /// If the shard refuses it.
    async fn read<'request>(
        &self,
        request: &'request ReadRequestView<'request>,
    ) -> Result<Gets<'request, Self::Fs>, ShardError>;

    /// The keys in the range of `request`, as Go's `List`, through the index that it names, if any:
    /// those of the records as they are when it starts. The cursor
    /// [says](Keys::is_end_inclusive) whether the end that the request asks to include is one.
    ///
    /// # Errors
    ///
    /// If the shard refuses it, and those of the database.
    async fn list(&self, request: &ListRequestView<'_>) -> Result<Keys<Self::Fs>, ShardError>;

    /// The records in the range of `request`, as Go's `RangeScan`, and as [`list`](Self::list)
    /// gives their keys.
    ///
    /// # Errors
    ///
    /// If the shard refuses it, and those of the database.
    async fn range_scan(
        &self,
        request: &RangeScanRequestView<'_>,
    ) -> Result<Records<Self::Fs>, ShardError>;

    /// The last key of the sequence `key`, as Go's `GetSequenceUpdates`: first the one that the
    /// database holds, if any, then the key of every write that commits one, of those that came
    /// meanwhile only the last. It ends as the database closes, which doesn't wait for it.
    ///
    /// # Errors
    ///
    /// If the shard refuses it, and those of the read of the last key.
    async fn sequence_updates(&self, key: &[u8]) -> Result<SequenceUpdates, ShardError>;

    /// The notifications of the writes after the offset `after`, as Go's `GetNotifications`, but
    /// for those that the retention deleted already, or of the writes to come, without an offset.
    /// They go on across the terms that this member leads, and keep the database open through a
    /// read only, not while they wait for the next write.
    ///
    /// # Errors
    ///
    /// If the shard refuses it, and [`ShardError::NotificationsNotEnabled`]: the term has none.
    async fn notifications(
        &self,
        after: Option<i64>,
    ) -> Result<Notifications<Self::Fs>, ShardError>;
}

/// A shard, as its director `D` gives it.
pub type ShardOf<D> = Rc<ShardHandle<<D as ShardDirector>::Fs, <D as ShardDirector>::Rpc>>;

/// The shards of a data slot, by their id, as Go's `ShardsDirector`. It only holds them: a call
/// gets its shard here, and then calls it.
pub trait ShardDirector {
    /// The file system of the databases.
    type Fs: Fs + 'static;
    /// The calls of the leaders to their followers.
    type Rpc: ReplicationRpc + 'static;

    /// The shard `id`, which must have the role `role`, if one is given.
    ///
    /// A call of a client gives the leader's, and hears at once that the client has to go
    /// elsewhere. The calls that change the shard give none: it takes them in their order, and
    /// checks its role as each of them starts.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotMember`]: the slot doesn't run the shard.
    /// - [`ShardError::NotLeader`]: `role` is the leader's, and the shard has another, or isn't
    ///   here.
    /// - [`ShardError::InvalidStatus`]: `role` is another one, which the shard doesn't have.
    /// - [`ShardError::Closed`]: the server closes, or the shard is closed. Without a role, a
    ///   closed shard is given all the same, and refuses its calls.
    fn get(&self, id: i64, role: Option<Role>) -> Result<ShardOf<Self>, ShardError>;

    /// The shard `id`, which the slot runs from now on, if it didn't. The calls to it open its log
    /// and its database.
    ///
    /// # Errors
    ///
    /// [`ShardError::Closed`] once the server closes.
    fn get_or_create(&self, id: i64) -> Result<ShardOf<Self>, ShardError>;

    /// Forgets the shard `id`, once it is [deleted](ShardHandle::delete).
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
