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

use super::{Change, Fenced, FencedHead, ShardEnv, ShardRole, Status};
use crate::error::{Error, Result};
use crate::fanwal::Log;
use crate::log::{EntryId, Watches};
use crate::oxia_async::Promise;
use crate::quorum::{FollowerHead, Leadership, Quorum};
use crate::replica::Replica;
use crate::rpc::ReplicateReceiver;
use crate::statemachine::{ApplyResponse, Proposal, Snapshot, StateMachine};

/// Leads its term: the only role that serves clients.
pub struct Leader {
    pub(super) env: Rc<ShardEnv>,
    pub(super) log: Log,
    pub(super) watches: Watches,
    pub(super) state_machine: StateMachine,
    pub(super) local: Replica,
    /// Shared with the tasks of the leader that propose: the expiry of the
    /// sessions, and the filter of a split child.
    pub(super) quorum: Rc<Quorum>,
}
impl Leader {
    /// Stops leading. The promises not kept yet break: the next leader decides
    /// what becomes of their entries.
    async fn fence(self) -> Fenced {
        let Leader {
            env,
            log,
            watches,
            state_machine,
            local,
            quorum,
            ..
        } = self;
        quorum.close().await;
        local.close().await;
        let commit_offset = watches.commit_offset();
        let fenced = Fenced::new(env, log, watches, state_machine, commit_offset).await;
        fenced.expect("the log is open")
    }
    fn check_term(&self, term: i64) -> Result<()> {
        let current = self.term();
        if term == current {
            Ok(())
        } else {
            Err(Error::InvalidTerm { term, current })
        }
    }
}
impl ShardRole for Leader {
    fn status(&self) -> Status {
        Status::Leader
    }
    fn term(&self) -> i64 {
        self.state_machine.term()
    }
    fn write(&self, proposal: Proposal) -> Result<Promise<Result<ApplyResponse>>> {
        self.quorum.propose(|_| proposal)
    }
    fn reader(&self) -> Result<StateMachine> {
        Ok(self.state_machine.clone())
    }
    async fn add_follower(&mut self, term: i64, follower: &FollowerHead) -> Result<()> {
        self.check_term(term)?;
        self.quorum.add_follower(follower).await
    }
    async fn freeze(&mut self, term: i64, frozen: bool) -> Result<i64> {
        self.check_term(term)?;
        self.quorum.freeze(frozen).await
    }
    async fn new_term(self, term: i64) -> Change<FencedHead> {
        let current = self.term();
        if term < current {
            return (self.into(), Err(Error::InvalidTerm { term, current }));
        }
        if term == current {
            return (self.into(), Err(Error::InvalidStatus(Status::Leader)));
        }
        self.fence().await.new_term(term).await
    }
    async fn become_leader(self, _: &Leadership, _: &CancellationToken) -> Change<()> {
        (self.into(), Err(Error::InvalidStatus(Status::Leader)))
    }
    // Another leader of its term: it steps down, as Go
    async fn truncate(self, term: i64, head: EntryId) -> Change<EntryId> {
        match self.check_term(term) {
            Ok(()) => self.fence().await.truncate(term, head).await,
            Err(error) => (self.into(), Err(error)),
        }
    }
    async fn replicate(self, term: i64, stream: ReplicateReceiver) -> Change<Promise<Result<()>>> {
        match self.check_term(term) {
            Ok(()) => self.fence().await.replicate(term, stream).await,
            Err(error) => (self.into(), Err(error)),
        }
    }
    async fn install_snapshot(self, term: i64, snapshot: Snapshot) -> Change<i64> {
        match self.check_term(term) {
            Ok(()) => self.fence().await.install_snapshot(term, snapshot).await,
            Err(error) => (self.into(), Err(error)),
        }
    }
    async fn close(self) {
        self.fence().await.close().await;
    }
}
