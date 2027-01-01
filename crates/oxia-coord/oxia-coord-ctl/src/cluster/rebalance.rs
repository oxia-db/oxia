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

//! The rounds that even out the shards over the data servers, as `oxiad/coordinator/scheduler` in Go.

use std::rc::Rc;
use std::time::{Duration, Instant};

use futures_util::future::join_all;
use oxia_coord_balancer::{Change, ClusterStats, Move};
use oxia_coord_metadata::MetadataProvider;
use oxia_proto::io::oxia::proto::v1::{ClusterConfiguration, LoadBalancer};
use tracing::{info, warn};

use super::Cluster;
use crate::error::CtlError;
use crate::rpc::CoordinationProvider;

#[cfg(test)]
#[path = "../test/cluster/rebalance.rs"]
mod tests;

impl<P: MetadataProvider, C: CoordinationProvider> Cluster<P, C> {
    /// Runs a round as the cluster starts, on each change of the configuration, and at each interval of it: the
    /// shorter one, with that of the automatic splits. A round that moved something, without a failure, is
    /// followed by the next one at once: a failure waits, or it would be tried again in a busy loop.
    pub(super) async fn rebalance(self: Rc<Self>) {
        let mut changes = self.metadata.watch_config();
        let mut wait = Duration::ZERO;
        loop {
            tokio::select! {
                biased;
                _ = changes.next() => {}
                () = oxia_rt::sleep(wait) => {}
            }
            // An older one would drain a data server that was added since
            wait = match self.metadata.current_config().await {
                Ok(config) if self.run_round(&config).await => Duration::ZERO,
                Ok(config) => {
                    let interval = config.load_balancer.schedule_interval_or_default();
                    let auto_split = &config.auto_split;
                    if auto_split.enabled {
                        interval.min(auto_split.collection_interval_or_default())
                    } else {
                        interval
                    }
                }
                Err(error) => {
                    warn!(%error, "Failed to read the configuration, nothing is moved until the next round");
                    LoadBalancer::default().schedule_interval_or_default()
                }
            };
        }
    }

    /// Plans the moves of a round, makes them together, and waits until all have ended. It says whether the
    /// next round has to run at once: there were some, and none failed.
    async fn run_round(&self, config: &ClusterConfiguration) -> bool {
        let status = match self.metadata.status().await {
            Ok(status) => status,
            Err(error) => {
                warn!(%error, "Failed to read the status, nothing is moved until the next round");
                return false;
            }
        };
        let mut stats = ClusterStats::new(&status, config);
        for data_server in &mut stats.data_servers {
            let data_servers = self.data_servers.borrow();
            let controller = data_servers.get(&data_server.name);
            data_server.is_down = !controller.is_some_and(|controller| controller.is_available());
            let since = controller.and_then(|controller| controller.back_since());
            data_server.is_recovering =
                since.is_some_and(|since| since.elapsed() < self.periods.stable);
        }
        self.set_quarantined(&mut stats, Instant::now());
        let mut plan = oxia_coord_balancer::plan(&stats);
        if !config.auto_split.enabled {
            self.overshoots.borrow_mut().clear();
        } else if plan.moves.is_empty() {
            // The splits come last: the leaders are only asked for their stats once nothing else moves
            self.set_overshoots(&mut stats, &config.auto_split).await;
            plan = oxia_coord_balancer::plan(&stats);
        }
        for blocked in &plan.blocked {
            warn!(
                shard = blocked.shard,
                namespace = blocked.namespace,
                data_server = blocked.data_server,
                obstacle = ?blocked.obstacle,
                "A replica on a removed data server is blocked"
            );
        }
        // All of them start before anything else runs: the data servers that the plan has as running still do
        let moves = join_all(plan.moves.iter().map(|planned| self.make_move(planned))).await;
        for (planned, made) in plan.moves.iter().zip(&moves) {
            if let Err(error) = made {
                warn!(shard = planned.shard, %error, "A move failed, the next round waits");
                if matches!(planned.change, Change::TransferLeader { .. }) {
                    // Each try is an election, and nothing in the status says that this one failed
                    let until = Instant::now() + config.load_balancer.quarantine_time_or_default();
                    self.quarantines.borrow_mut().insert(planned.shard, until);
                }
            }
        }
        !moves.is_empty() && moves.iter().all(Result::is_ok)
    }

    /// Marks the shards of `stats` that are still quarantined at `now`, and forgets the others.
    fn set_quarantined(&self, stats: &mut ClusterStats, now: Instant) {
        let mut quarantines = self.quarantines.borrow_mut();
        quarantines.retain(|_, until| now < *until);
        let namespaces = stats.namespaces.values_mut();
        for (id, shard) in namespaces.flat_map(|namespace| &mut namespace.shards) {
            shard.is_quarantined = quarantines.contains_key(id);
        }
    }

    async fn make_move(&self, planned: &Move) -> Result<(), CtlError> {
        let (shard, tier) = (planned.shard, planned.tier);
        let controller = self.shards.borrow().get(&shard).cloned();
        // It is deleted since
        let controller = controller.ok_or(CtlError::ShardClosed)?;
        match &planned.change {
            Change::ReplaceReplica { from, to } => {
                let (from, to) = (from.name_or_default(), to.name_or_default());
                info!(shard, from, to, ?tier, "Moving a replica of the shard");
                controller.change_ensemble(from, to).await
            }
            Change::TransferLeader { from, to } => {
                let (from, to) = (from.name_or_default(), to.name_or_default());
                info!(shard, from, to, ?tier, "Moving the leader of the shard");
                controller.transfer_leader(to).await
            }
            Change::Split => {
                info!(shard, ?tier, "Splitting the shard");
                self.split_shard(&planned.namespace, shard, None).await?;
                let mut overshoots = self.overshoots.borrow_mut();
                overshoots.split_started(Instant::now());
                Ok(())
            }
        }
    }
}
