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

use std::rc::Rc;

use tokio_util::sync::CancellationToken;

use super::{Change, Fenced, FencedHead, Follower, Leader, NotMember, ShardEnv, ShardRole, Status};
use crate::error::Result;
use crate::fanwal::Log;
use crate::log::{EntryId, NO_TERM, Watches};
use crate::oxia_async::Promise;
use crate::quorum::{FollowerHead, Leadership};
use crate::rpc::ReplicateReceiver;
use crate::statemachine::{ApplyResponse, Proposal, Snapshot, StateMachine};

/// A shard on this member, in its current role.
pub enum Shard {
    NotMember(NotMember),
    Fenced(Fenced),
    Follower(Follower),
    Leader(Leader),
}
macro_rules! from_role {
    ($($role:ident),*) => { $(impl From<$role> for Shard {
        fn from(role: $role) -> Self { Shard::$role(role) }
    })* };
}
from_role!(NotMember, Fenced, Follower, Leader);

macro_rules! role {
    ($shard:expr, $role:ident => $call:expr) => {
        match $shard {
            Shard::NotMember($role) => $call,
            Shard::Fenced($role) => $call,
            Shard::Follower($role) => $call,
            Shard::Leader($role) => $call,
        }
    };
}

impl Shard {
    /// Opens the shard from what is on disk: fenced in the term that its database
    /// recorded, or no member without one.
    pub async fn open(
        env: Rc<ShardEnv>,
        log: Log,
        state_machine: StateMachine,
        watches: Watches,
    ) -> Result<Shard> {
        if state_machine.term() == NO_TERM {
            return Ok(NotMember {
                env,
                log,
                watches,
                state_machine,
            }
            .into());
        }
        let commit_offset = state_machine.applied_offset();
        let fenced = Fenced::new(env, log, watches, state_machine, commit_offset);
        Ok(fenced.await?.into())
    }
}

/// Passes each call to the role.
impl ShardRole for Shard {
    fn status(&self) -> Status {
        role!(self, role => role.status())
    }
    fn term(&self) -> i64 {
        role!(self, role => role.term())
    }
    fn write(&self, proposal: Proposal) -> Result<Promise<Result<ApplyResponse>>> {
        role!(self, role => role.write(proposal))
    }
    fn reader(&self) -> Result<StateMachine> {
        role!(self, role => role.reader())
    }
    async fn add_follower(&mut self, term: i64, follower: &FollowerHead) -> Result<()> {
        role!(self, role => role.add_follower(term, follower).await)
    }
    async fn freeze(&mut self, term: i64, frozen: bool) -> Result<i64> {
        role!(self, role => role.freeze(term, frozen).await)
    }
    async fn new_term(self, term: i64) -> Change<FencedHead> {
        role!(self, role => role.new_term(term).await)
    }
    async fn become_leader(self, leadership: &Leadership, gone: &CancellationToken) -> Change<()> {
        role!(self, role => role.become_leader(leadership, gone).await)
    }
    async fn truncate(self, term: i64, head: EntryId) -> Change<EntryId> {
        role!(self, role => role.truncate(term, head).await)
    }
    async fn replicate(self, term: i64, stream: ReplicateReceiver) -> Change<Promise<Result<()>>> {
        role!(self, role => role.replicate(term, stream).await)
    }
    async fn install_snapshot(self, term: i64, snapshot: Snapshot) -> Change<i64> {
        role!(self, role => role.install_snapshot(term, snapshot).await)
    }
    async fn close(self) {
        role!(self, role => role.close().await)
    }
}

#[cfg(test)]
impl Shard {
    pub fn storage(&self) -> (&Log, &StateMachine) {
        match self {
            Shard::NotMember(role) => (&role.log, &role.state_machine),
            Shard::Fenced(role) => (&role.log, &role.state_machine),
            Shard::Follower(role) => (&role.fenced.log, &role.fenced.state_machine),
            Shard::Leader(role) => (&role.log, &role.state_machine),
        }
    }
}
