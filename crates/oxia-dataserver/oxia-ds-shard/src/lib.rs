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
//! with the trait of who calls (`traits`). The arguments and the results, such as [`Leadership`] and
//! [`FencedHead`], are of the crate: the data server decodes the calls into them, and encodes the
//! results into the responses.
//!
//! The state of a shard is the role that it has in its term, as Go's leader and follower controllers:
//! `NotMember` before its first term, `Fenced` between two leaders, a `Follower` of the leader of its
//! term, or its `Leader`, which has the `Quorum`, and sends the entries to the other members with the
//! calls of [`replication`]. The `Log` and the [database](oxia_ds_db) go from one state to the
//! next, open (`log`), and one worker applies the one to the other in every state with a term
//! (`apply_committed`).
//!
//! There are two paths into a shard:
//!
//! - the clients read and write directly, by the leader that the shard has, and wait for no change.
//!   Neither does the status;
//! - the coordinator, and the leaders on other servers, change the shard. The changes have its state one
//!   at a time, in the order in which they came. `state` has what each does in each state, as a table.
//!
//! The crate knows nothing of the slots, of the coordinator and of gRPC's servers: the data server
//! (`oxia-ds-slot`) runs their calls on the shards.

#![allow(
    async_fn_in_trait,
    reason = "a shard's tasks run on the thread of its slot: their futures are not sent"
)]

mod config;
mod director;
pub mod error;
mod handler;
mod log;
pub mod replication;
mod role_counts;
mod shard;
mod state;
mod status;
mod traits;

pub use self::config::{DEFAULT_SEGMENT_SIZE, DirectorConfig, LogConfig};
pub use self::director::Director;
pub use self::role_counts::LeaderCount;
pub use self::shard::Shard;
pub use self::state::fenced::FencedHead;
pub use self::state::leader::{
    FollowerHead, Leadership, MAX_WRITE_STREAM_PENDING_WRITES, NewFollower, Notifications,
    Observer, Promise, SequenceUpdates,
};
pub use self::status::{Role, ShardStatus};
pub use self::traits::{
    ShardControl, ShardDirector, ShardReader, ShardReplication, ShardSession, ShardWriter,
};
/// The features that the shards support, which the server announces to the coordinator.
pub use oxia_ds_db::feature;
/// What the reads of a shard give.
pub use oxia_ds_db::{Gets, Keys, Records};
/// What the coordinator sets for a new term, beyond its number, the range of a split child, the
/// statistics of the database of a shard, and the offset of no entry.
pub use oxia_ds_db::{INVALID_OFFSET, NewTermConfig, SplitRange, Stats};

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
