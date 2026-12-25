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

use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;

use super::{Change, FencedHead, Shard, ShardRole, Status};
use crate::error::{Error, Result};
use crate::log::EntryId;
use crate::oxia_async::Promise;
use crate::quorum::{FollowerHead, Leadership};
use crate::rpc::ReplicateReceiver;
use crate::statemachine::{ApplyResponse, Proposal, Snapshot, StateMachine};

/// The gate in front of a shard, which every call passes: calls share it, and a
/// change has it alone, so a call that comes during a change waits, and sees its
/// result. First come, first served.
pub struct ShardHandle {
    /// The context of the shard, the parent of everything that runs in it.
    ctx: CancellationToken,
    /// None once the shard is closed.
    shard: RwLock<Option<Shard>>,
}

impl ShardHandle {
    pub fn new(ctx: CancellationToken, shard: Shard) -> Self {
        ShardHandle {
            ctx,
            shard: RwLock::new(Some(shard)),
        }
    }

    async fn call<T>(&self, call: impl FnOnce(&Shard) -> Result<T>) -> Result<T> {
        call(self.shard.read().await.as_ref().ok_or(Error::Unavailable)?)
    }

    /// Runs `change` with the shard, and puts back the one it returns. It must run
    /// to its end, even if the caller goes away: the server gives it a task.
    async fn change<T>(&self, change: impl AsyncFnOnce(Shard) -> Change<T>) -> Result<T> {
        let mut place = self.shard.write().await;
        let shard = place.take().ok_or(Error::Unavailable)?;
        let (shard, answer) = change(shard).await;
        *place = Some(shard);
        answer
    }

    pub async fn status(&self) -> Result<(Status, i64)> {
        self.call(|shard| Ok((shard.status(), shard.term()))).await
    }
    /// Appends under the gate, and waits for the answer past it.
    pub async fn write(&self, proposal: Proposal) -> Result<ApplyResponse> {
        self.propose(proposal)
            .await?
            .await
            .unwrap_or(Err(Error::NotApplied))
    }
    pub async fn propose(&self, proposal: Proposal) -> Result<Promise<Result<ApplyResponse>>> {
        self.call(|shard| shard.write(proposal)).await
    }
    pub async fn reader(&self) -> Result<StateMachine> {
        self.call(Shard::reader).await
    }
    pub async fn freeze(&self, term: i64, frozen: bool) -> Result<i64> {
        self.shard
            .write()
            .await
            .as_mut()
            .ok_or(Error::Unavailable)?
            .freeze(term, frozen)
            .await
    }
    pub async fn add_follower(&self, term: i64, follower: &FollowerHead) -> Result<()> {
        let mut shard = self.shard.write().await;
        shard
            .as_mut()
            .ok_or(Error::Unavailable)?
            .add_follower(term, follower)
            .await
    }

    pub async fn new_term(&self, term: i64) -> Result<FencedHead> {
        self.change(async |shard: Shard| shard.new_term(term).await)
            .await
    }
    pub async fn become_leader(
        &self,
        leadership: &Leadership,
        gone: &CancellationToken,
    ) -> Result<()> {
        self.change(async |shard: Shard| shard.become_leader(leadership, gone).await)
            .await
    }
    pub async fn truncate(&self, term: i64, head: EntryId) -> Result<EntryId> {
        self.change(async |shard: Shard| shard.truncate(term, head).await)
            .await
    }
    pub async fn install_snapshot(&self, term: i64, snapshot: Snapshot) -> Result<i64> {
        self.change(async |shard: Shard| shard.install_snapshot(term, snapshot).await)
            .await
    }
    /// Opens the stream under the gate, and serves it past it.
    pub async fn replicate(&self, term: i64, stream: ReplicateReceiver) -> Result<()> {
        let ended = self
            .change(async |shard: Shard| shard.replicate(term, stream).await)
            .await?;
        ended.await.unwrap_or(Err(Error::Canceled))
    }
    /// Closes the shard. It cancels first, and waits after: a change in progress, such
    /// as an election that waits for its followers, then ends and opens the gate.
    pub async fn close(&self) {
        self.ctx.cancel();
        let shard = self.shard.write().await.take();
        if let Some(shard) = shard {
            shard.close().await;
        }
    }
}

#[cfg(test)]
impl ShardHandle {
    pub async fn storage(&self) -> (crate::fanwal::Log, StateMachine) {
        let shard = self.shard.read().await;
        let (log, state_machine) = shard.as_ref().unwrap().storage();
        (log.clone(), state_machine.clone())
    }
}
