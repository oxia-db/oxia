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

//! The leader that may have restarted, or that may be gone: whether it leads the shard.

use std::rc::Rc;

use oxia_coord_metadata::MetadataProvider;
use oxia_error::ProtocolError;
use oxia_proto::io::oxia::proto::v1::{ShardMetadata, ShardStatus};
use oxia_proto::replication::ServingStatus;
use tracing::{info, warn};

use super::ShardController;
use crate::error::CtlError;
use crate::rpc::CoordinationProvider;

#[cfg(test)]
#[path = "../test/shard/restart.rs"]
mod tests;

impl<P: MetadataProvider, C: CoordinationProvider> ShardController<P, C> {
    /// `data_server` answers again: a leader is elected if it is the one that is stored, and doesn't lead the shard
    /// any more. Nothing else would find out, as it answers its health checks.
    pub fn data_server_maybe_restarted(self: &Rc<Self>, data_server: &str) {
        let (controller, data_server) = (Rc::clone(self), data_server.to_owned());
        self.tasks.spawn(async move {
            // It may have restarted after it answered the last question
            let _question = controller.question.lock().await;
            controller.verify_leader(&data_server).await;
        });
    }

    /// `data_server` failed another health check, and was unavailable before it: a leader is elected if it is the one that
    /// is stored, and doesn't answer that it leads the shard. It may have been elected since it became unavailable, and
    /// nothing else would find out that it is gone. One that answers keeps the shard, or one that is only overloaded would
    /// cost an election for each check.
    pub fn data_server_keeps_failing(self: &Rc<Self>, data_server: &str) {
        let (controller, data_server) = (Rc::clone(self), data_server.to_owned());
        self.tasks.spawn(async move {
            // Otherwise the next check that fails asks
            if let Ok(_question) = controller.question.try_lock() {
                controller.verify_leader(&data_server).await;
            }
        });
    }

    /// Asks `data_server` whether it leads the shard, if it is the leader that is stored, and elects one if it
    /// says that it doesn't. One that doesn't answer is replaced too if it is unavailable. If not, it may still be
    /// starting, and is asked again: if it is gone, its health checks find out, and the election that follows ends this.
    async fn verify_leader(self: &Rc<Self>, data_server: &str) {
        let leads = |shard: &ShardMetadata| {
            shard.status_or_default() == ShardStatus::SteadyState
                && shard.leader.name_or_default() == data_server
        };
        loop {
            // After the election that may run: the leader that it stores leads once it has ended
            let Some((turn, shard)) = self.next_turn().await else {
                return;
            };
            if !leads(&shard) {
                return;
            }
            // The other changes don't wait for the answer
            drop(turn);
            let answer = match self.member_status(&shard.leader).await {
                Ok(status)
                    if status.status == ServingStatus::LEADER && status.term == shard.term =>
                {
                    return;
                }
                Ok(status) => format!("{:?} in term {}", status.status, status.term),
                Err(CtlError::CallRefused(error @ ProtocolError::NodeIsNotMember)) => {
                    error.to_string()
                }
                Err(error) if !self.owner.is_available(data_server) => error.to_string(),
                Err(error) => {
                    warn!(shard = self.shard, leader = data_server, %error, "Failed to check the leader, which may have restarted, retrying later");
                    if self.pause(self.periods.retry).await.is_none() {
                        return;
                    }
                    continue;
                }
            };
            let Some((mut turn, current)) = self.next_turn().await else {
                return;
            };
            // Each election has a term of its own
            if leads(&current) && current.term == shard.term {
                info!(
                    shard = self.shard,
                    leader = data_server,
                    term = shard.term,
                    answer,
                    "The leader doesn't lead the shard any more, starting an election"
                );
                // It logs its error, and tries again
                let _ = self.elect(&mut turn, None, None).await;
            }
            return;
        }
    }
}
