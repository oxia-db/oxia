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

//! Whether the cluster is at rest, as the configuration has it.

use std::time::Duration;

use oxia_coord_ctl::rpc::{CoordinationProvider, GrpcCoordinationProvider};
use oxia_proto::DEFAULT_NAMESPACE;
use oxia_proto::io::oxia::proto::v1::{
    ClusterConfiguration, ClusterStatus, DataServerIdentity, DataServerState, ShardMetadata,
    ShardStatus,
};
use oxia_proto::replication::{GetStatusRequest, GetStatusResponse, ServingStatus};

use super::Coordinators;
use super::checks::shards;
use crate::{Client, Coordinator, Workload, check_members};

#[cfg(test)]
#[path = "../test/coordinators/settled.rs"]
mod tests;

/// How often [`Coordinators::wait_settled`] looks again.
const SETTLE_POLL: Duration = Duration::from_millis(500);

impl Coordinators<'_> {
    /// Waits until the cluster is as the configuration says, and at rest, once a scenario's faults are healed and
    /// nothing writes any more: every shard of it has a leader and all its replicas, on data servers of the
    /// configuration, which agree on the term and on the last entry; the data servers that left are drained; and
    /// the shards that were deleted or moved have left nothing behind on those that run.
    ///
    /// # Errors
    ///
    /// What isn't so after `limit`.
    pub async fn wait_settled(&self, limit: Duration) -> Result<(), Vec<String>> {
        let settled = async {
            while !self.unsettled().await.is_empty() {
                oxia_rt::sleep(SETTLE_POLL).await;
            }
        };
        if oxia_rt::timeout(limit, settled).await.is_ok() {
            return Ok(());
        }
        let mut unsettled = self.unsettled().await;
        unsettled.push(format!("the cluster isn't at rest after {limit:?}"));
        Err(unsettled)
    }

    /// What isn't as the configuration says yet.
    async fn unsettled(&self) -> Vec<String> {
        let (config, status) = (self.config().await, self.status().await);
        let mut unsettled = Vec::new();
        for name in status.namespaces.keys() {
            if config.namespace(name).is_none() {
                unsettled.push(format!("namespace {name} isn't deleted"));
            }
        }
        for (name, data_server) in &status.data_servers {
            if config.data_server(name).is_none()
                && data_server.state != DataServerState::DATA_SERVER_STATE_DRAINED
            {
                unsettled.push(format!("{name} left, and is {:?}", data_server.state));
            }
        }
        for namespace in &config.namespaces {
            let name = &namespace.name;
            let Some(stored) = status.namespaces.get(name) else {
                unsettled.push(format!("namespace {name} isn't created"));
                continue;
            };
            if stored.shards.len() < namespace.initial_shard_count as usize {
                unsettled.push(format!(
                    "namespace {name} has {} shards",
                    stored.shards.len()
                ));
            }
            for (&id, shard) in &stored.shards {
                let replicas = namespace.replication_factor as usize;
                let shard = self.check_stored_shard(&config, shard, replicas);
                unsettled.extend(shard.map(|failure| format!("shard {id}: {failure}")));
            }
        }
        // The data servers are asked once the documents say that all is done
        if unsettled.is_empty() {
            for (id, shard) in shards(&status) {
                let members = self.check_members(&status.instance_id, id, shard).await;
                unsettled.extend(
                    members
                        .into_iter()
                        .map(|failure| format!("shard {id}: {failure}")),
                );
            }
        }
        unsettled
    }

    /// What isn't settled in the status of a shard, if anything.
    fn check_stored_shard(
        &self,
        config: &ClusterConfiguration,
        shard: &ShardMetadata,
        replicas: usize,
    ) -> Option<String> {
        let mut pending = shard.pending_delete_shard_nodes.iter();
        let left =
            |member: &&DataServerIdentity| config.data_server(member.name_or_default()).is_none();
        if shard.status != ShardStatus::SteadyState || !shard.leader.is_set() {
            Some(format!("it is {:?} in term {}", shard.status, shard.term))
        } else if shard.ensemble.len() != replicas {
            Some(format!(
                "it has {} replicas, not {replicas}",
                shard.ensemble.len()
            ))
        } else if !shard.ensemble_caught_up || shard.ensemble_change.is_set() {
            Some("its replicas haven't caught up".to_owned())
        } else if let Some(member) = shard.ensemble.iter().find(left) {
            Some(format!(
                "it has a replica on {}, which left",
                member.name_or_default()
            ))
        } else {
            let left = pending.find(|server| self.cluster.is_running(self.number(server)))?;
            Some(format!(
                "its copy on {} isn't deleted",
                left.name_or_default()
            ))
        }
    }

    /// What the data servers say of the shard `id` that isn't as `shard`, its status, has it.
    async fn check_members(
        &self,
        instance_id: &str,
        id: i64,
        shard: &ShardMetadata,
    ) -> Vec<String> {
        let calls = GrpcCoordinationProvider::new(None, instance_id.to_owned());
        let request = GetStatusRequest {
            shard: id,
            ..GetStatusRequest::default()
        };
        let mut failures = Vec::new();
        let mut answers: Vec<(&DataServerIdentity, GetStatusResponse)> = Vec::new();
        for member in &shard.ensemble {
            match calls.get_status(member, &request).await {
                Ok(answer) => answers.push((member, answer)),
                Err(error) => {
                    failures.push(format!("{} answers {error}", member.name_or_default()));
                }
            }
        }
        calls.close();
        let leader = shard.leader.name_or_default();
        let head = answers
            .iter()
            .find(|(member, _)| member.name_or_default() == leader);
        let head = head.map(|(_, answer)| answer.head_offset);
        for (member, answer) in &answers {
            let is_in_role = if member.name_or_default() == leader {
                answer.status == ServingStatus::LEADER
            } else {
                // It follows from the first entry of the term on
                answer.status == ServingStatus::FOLLOWER || answer.status == ServingStatus::FENCED
            };
            if !is_in_role
                || answer.term != shard.term
                || Some(answer.head_offset) != head
                || answer.commit_offset != answer.head_offset
            {
                failures.push(format!(
                    "{} is {:?} in term {}, with the entries up to {}, committed up to {}: \
                     {leader} leads term {}, up to {head:?}",
                    member.name_or_default(),
                    answer.status,
                    answer.term,
                    answer.head_offset,
                    answer.commit_offset,
                    shard.term,
                ));
            }
        }
        failures
    }

    /// Compares what the members of each shard of the default namespace hold, once the cluster is at
    /// [rest](Self::wait_settled) and no coordinator runs any more: each member leads in turn
    /// ([`check_members`](crate::check_members)). Two members can have a log that ends alike and differ all the
    /// same. It is the last thing that a scenario does with the cluster. A shard that a data server has no replica of
    /// is left out.
    ///
    /// Returns each failure.
    async fn check_replicas(&self, catch_up: Duration) -> Vec<String> {
        let status = self.status().await;
        let mut failures = Vec::new();
        let namespace = status.namespaces.get(DEFAULT_NAMESPACE);
        for (&id, shard) in namespace
            .into_iter()
            .flat_map(|namespace| &namespace.shards)
        {
            if shard.ensemble.len() < self.cluster.len() {
                continue;
            }
            let (cluster, instance) = (self.cluster, &status.instance_id);
            let leader = self.number(&shard.leader);
            let coordinator = Coordinator::taking_over(cluster, instance, id, shard.term, leader);
            let client = Client::of_shard(cluster, id);
            let members = check_members(cluster, &coordinator, &client, catch_up).await;
            failures.extend(
                members
                    .into_iter()
                    .map(|failure| format!("shard {id}: {failure}")),
            );
        }
        failures
    }

    /// The checks at the end of a scenario, once its faults are healed and every data server of the configuration
    /// runs: the cluster gets to [rest](Self::wait_settled) within `limit`, nothing went wrong
    /// [on the way](Self::check), each acknowledged write of `workload` is there, and the members of each shard hold
    /// the same (`check_replicas`), if every data server has a replica of it. The coordinators are closed then.
    ///
    /// Returns each failure.
    pub async fn verify(&self, workload: &Workload<'_>, limit: Duration) -> Vec<String> {
        let settled = self.wait_settled(limit).await;
        let mut failures = settled.err().unwrap_or_default();
        failures.extend(self.check());
        failures.extend(workload.check().await);
        self.close_all().await;
        // Its elections would hide what went wrong
        if failures.is_empty() {
            failures = self.check_replicas(limit).await;
        }
        failures
    }
}

/// Whether every shard of `status` has a leader, and its members have caught up with it.
#[must_use]
pub fn is_steady(status: &ClusterStatus) -> bool {
    shards(status).all(|(_, shard)| {
        shard.status == ShardStatus::SteadyState
            && shard.leader.is_set()
            && shard.ensemble_caught_up
            && !shard.ensemble_change.is_set()
    })
}
