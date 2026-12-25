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

mod fenced;
mod follower;
mod handle;
mod leader;
mod not_member;
mod shard;
pub use fenced::Fenced;
pub use follower::Follower;
pub use handle::ShardHandle;
pub use leader::Leader;
pub use not_member::NotMember;
pub use shard::Shard;

use std::rc::Rc;

use tokio_util::sync::CancellationToken;

use crate::error::{Error, Result};
use crate::fanwal::Disk;
use crate::log::EntryId;
use crate::oxia_async::Promise;
use crate::quorum::{FollowerHead, Leadership};
use crate::rpc::{ReplicateReceiver, Rpc};
use crate::statemachine::{ApplyResponse, Proposal, Snapshot, StateMachine};

/// As `ServingStatus` on the wire.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Status {
    NotMember,
    Fenced,
    Follower,
    Leader,
}

/// What never changes for a shard on this member.
pub struct ShardEnv {
    pub member: String,
    pub rpc: Rc<Rpc>,
    pub disk: Disk,
    /// The context of the shard: the server's child, and the roles' parent.
    pub ctx: CancellationToken,
}

/// What the coordinator elects a leader from.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct FencedHead {
    pub head: EntryId,
    pub commit_offset: i64,
}

/// What a change of role gives back: the shard in its next role, or as it was if
/// it refused the call, and the answer to the call.
pub type Change<T> = (Shard, Result<T>);

/// What can be asked of a shard. Each role answers in its own way.
#[allow(async_fn_in_trait)]
pub trait ShardRole: Sized + Into<Shard> {
    // Calls: any number at a time.
    fn status(&self) -> Status;
    fn term(&self) -> i64;
    /// Appends `proposal`. The promise is kept once it is applied.
    fn write(&self, _: Proposal) -> Result<Promise<Result<ApplyResponse>>> {
        Err(Error::NotLeader)
    }
    /// The state machine, for every kind of read.
    fn reader(&self) -> Result<StateMachine> {
        Err(Error::NotLeader)
    }

    // Changes within a role: one at a time.
    async fn add_follower(&mut self, _: i64, _: &FollowerHead) -> Result<()> {
        Err(Error::NotLeader)
    }
    async fn freeze(&mut self, _: i64, _: bool) -> Result<i64> {
        Err(Error::NotLeader)
    }

    // Changes of role: one at a time, and each gives the shard back.
    async fn new_term(self, term: i64) -> Change<FencedHead>;
    async fn become_leader(self, leadership: &Leadership, gone: &CancellationToken) -> Change<()>;
    async fn truncate(self, term: i64, head: EntryId) -> Change<EntryId>;
    async fn replicate(self, term: i64, stream: ReplicateReceiver) -> Change<Promise<Result<()>>>;
    async fn install_snapshot(self, term: i64, snapshot: Snapshot) -> Change<i64>;
    async fn close(self);
}
