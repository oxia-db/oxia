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
use crate::log::{EntryId, NO_TERM, Watches};
use crate::oxia_async::Promise;
use crate::quorum::Leadership;
use crate::rpc::ReplicateReceiver;
use crate::statemachine::{Snapshot, StateMachine};

/// No term yet: a new member, before the coordinator or a snapshot gives it one.
pub struct NotMember {
    pub(super) env: Rc<ShardEnv>,
    pub(super) log: Log,
    pub(super) watches: Watches,
    pub(super) state_machine: StateMachine,
}
impl ShardRole for NotMember {
    fn status(&self) -> Status {
        Status::NotMember
    }
    fn term(&self) -> i64 {
        NO_TERM
    }
    async fn new_term(self, term: i64) -> Change<FencedHead> {
        if let Err(error) = self.state_machine.update_term(term).await {
            return (self.into(), Err(error));
        }
        let NotMember {
            env,
            log,
            watches,
            state_machine,
        } = self;
        let fenced = Fenced::new(env, log, watches, state_machine, -1).await;
        let fenced = fenced.expect("an empty log opens a cursor at its head");
        let head = fenced.head().await;
        (fenced.into(), head)
    }
    async fn become_leader(self, _: &Leadership, _: &CancellationToken) -> Change<()> {
        (self.into(), Err(Error::InvalidStatus(Status::NotMember)))
    }
    async fn truncate(self, _: i64, _: EntryId) -> Change<EntryId> {
        (self.into(), Err(Error::InvalidStatus(Status::NotMember)))
    }
    async fn replicate(self, _: i64, _: ReplicateReceiver) -> Change<Promise<Result<()>>> {
        // The leader answers with a snapshot
        (self.into(), Err(Error::NotMember))
    }
    async fn install_snapshot(self, _: i64, snapshot: Snapshot) -> Change<i64> {
        let NotMember {
            env,
            log,
            state_machine,
            ..
        } = self;
        Fenced::install(env, log, state_machine, snapshot).await
    }
    async fn close(self) {
        self.log.close().await;
        self.state_machine.close().await;
    }
}
