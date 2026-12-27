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

//! What changes the whole data server, whose calls the coordinator makes: the
//! [`MANIFEST`](manifest) that a `Handshake` binds to an instance, the
//! [`Assignments`] that every data slot watches, and the table of the shards, which says
//! which data slot has each. A server has one [`ServerCtl`] of them, a [`Ctl`].
//!
//! The assignments belong to the ctl whole: a data slot has them as a [`SlotAssignments`], which
//! follows the versions, and gives them to the clients of the slot as [`ClientUpdates`].
//!
//! It knows nothing of the shards, of the slots' threads and of gRPC. The server
//! (`oxia-server`) runs it on a slot of its own, which tells the data slots what they need to
//! hear of a change.

mod assignments;
mod ctl;
pub mod error;
pub mod manifest;

use oxia_proto::io::oxia::proto::v1::ShardAssignments;

pub use self::assignments::{Assignments, ClientUpdates, SlotAssignments, generate_assignments};
pub use self::ctl::{Ctl, Found};
use self::error::CtlError;
pub use self::manifest::Binding;

/// What changes a whole data server: the instance that it is bound to, the assignments, and the
/// data slot of each shard.
///
/// Its owner makes one change at a time: two coordinators may call at once, as one takes over
/// from the other.
pub trait ServerCtl {
    /// Binds the server to the instance `instance_id`, for good: once this returns, the
    /// `MANIFEST` has it.
    ///
    /// # Errors
    ///
    /// The server stays as it was:
    /// - [`CtlError::Closing`]: it closes.
    /// - [`CtlError::EmptyInstanceId`]: the id is empty.
    /// - [`CtlError::OtherInstanceId`]: it is bound to another instance.
    /// - [`CtlError::WriteManifest`]: the `MANIFEST` can't be written.
    ///
    /// # Panics
    ///
    /// On a standalone server, which no coordinator calls.
    #[allow(
        async_fn_in_trait,
        reason = "the ctl runs on the thread of its slot: its futures are not sent"
    )]
    async fn bind(&self, instance_id: &str) -> Result<Binding, CtlError>;

    /// Gives the data slots, which watch them, a new version of the `assignments`, with what the
    /// calls look up in it.
    ///
    /// # Errors
    ///
    /// [`CtlError::Closing`]: the server closes, and the data slots keep the version before.
    fn assign(&self, assignments: ShardAssignments) -> Result<(), CtlError>;

    /// Where `shard` is.
    fn find_shard(&self, shard: i64) -> Found;

    /// Where `shard` is, for a call that opens it: a shard that no data slot has is assigned the
    /// one with the least load, of its shards and of those that lead, and stays there until it is
    /// [removed](Self::remove_shard).
    ///
    /// Only a call of the server's own instance assigns a slot, which `instance_id` names, or
    /// None on a standalone server, and only until the server closes. For another, this is
    /// [`find_shard`](Self::find_shard).
    fn find_or_assign_shard(&self, shard: i64, instance_id: Option<&str>) -> Found;

    /// Forgets the data slot of `shard`, which was deleted there.
    fn remove_shard(&self, shard: i64);

    /// Changes nothing from now on: the server closes.
    fn close(&self);
}

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
oxia_rt::test_global_allocator!();
