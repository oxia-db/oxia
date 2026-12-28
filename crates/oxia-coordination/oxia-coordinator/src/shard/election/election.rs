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

//! An election, from its start to a leader that leads.

use std::collections::BTreeMap;
use std::mem;
use std::rc::Rc;
use std::time::{Duration, Instant};

use oxia_metadata::error::MetadataError;
use oxia_metadata::{MetadataProvider, Outcome};
use oxia_proto::io::oxia::proto::v1::{
    DataServerIdentity, EnsembleChangeMetadata, ShardMetadata, ShardStatus,
};
use oxia_proto::replication::{BecomeLeaderRequest, NewTermRequest};
use tracing::{debug, info, warn};

use super::choice::{Choice, choose_leader};
use super::pinned::check_pinned;
use crate::error::CoordinatorError;
use crate::feature::{negotiate, union};
use crate::rpc::CoordinationProvider;
use crate::shard::ShardController;
use crate::shard::ensemble::is_same;
use crate::shard::shard_controller::Turn;

#[cfg(test)]
#[path = "../../test/shard/election/election.rs"]
mod tests;

/// How long a leader may take to lead, as Go's `DefaultRpcTimeout`: it commits its log through its followers
/// first.
const BECOME_LEADER_TIMEOUT: Duration = Duration::from_secs(30);

impl<P: MetadataProvider, C: CoordinationProvider> ShardController<P, C> {
    /// Elects a leader of the shard in a new term, `preferred` if it can, with a `change` of its ensemble, if
    /// any, as Go's `electLeader`. If it fails, a worker tries again, without either, until there is a
    /// leader, unless the shard can't be elected.
    pub(in crate::shard) async fn elect(
        self: &Rc<Self>,
        turn: &mut Turn,
        change: Option<&EnsembleChangeMetadata>,
        preferred: Option<&str>,
    ) -> Result<DataServerIdentity, CoordinatorError> {
        let shard = self.shard;
        let error = match self.run_election(turn, change, preferred).await {
            Ok(leader) => {
                turn.is_election_due = false;
                turn.required_features.clear();
                return Ok(leader);
            }
            Err(error) => error,
        };
        match &error {
            CoordinatorError::ShardClosed
            | CoordinatorError::ShardNotElectable(_)
            | CoordinatorError::MetadataFailed(MetadataError::ShardMissing { .. }) => {
                info!(shard, reason = %error, "Stopping the election");
                turn.is_election_due = false;
                return Err(error);
            }
            CoordinatorError::FeaturesUnpinned(enabled) => {
                turn.required_features = union(&turn.required_features, enabled);
                info!(shard, reason = %error, "The election is tried again to pin other features");
            }
            _ if error.is_not_initialized() => {
                debug!(
                    shard,
                    "The election waits for the data servers to be initialized"
                );
            }
            _ => warn!(shard, %error, "The election failed, retrying later"),
        }
        self.metrics.elections_failed.inc();
        // The worker of the one that failed before is still there
        if !mem::replace(&mut turn.is_election_due, true) {
            self.tasks.spawn(Rc::clone(self).retry_election());
        }
        Err(error)
    }

    async fn retry_election(self: Rc<Self>) {
        while self.pause(self.periods.retry).await.is_some() {
            let Ok(mut turn) = self.turn().await else {
                return;
            };
            // Another change may have elected a leader meanwhile
            if !turn.is_election_due || self.elect(&mut turn, None, None).await.is_ok() {
                return;
            }
        }
    }

    async fn run_election(
        self: &Rc<Self>,
        turn: &mut Turn,
        change: Option<&EnsembleChangeMetadata>,
        preferred: Option<&str>,
    ) -> Result<DataServerIdentity, CoordinatorError> {
        // Such as after a call that the close has cut
        if self.tasks.is_closing() {
            return Err(CoordinatorError::ShardClosed);
        }
        info!(shard = self.shard, "Starting a new election");
        let started = Instant::now();
        let (mut shard, mut options) = self.new_term(change).await?;
        self.metrics.term.record(shard.term);
        // Not before: if this one is refused, the last term goes on
        if let Some(term) = turn.term.take() {
            term.close().await;
        }
        if let Some(change) = change {
            info!(
                shard = self.shard,
                from = change.from.name_or_default(),
                to = change.to.name_or_default(),
                "Changing the ensemble"
            );
            // Not stored until there is a leader: an election that fails before leaves the ensemble as it was
            shard
                .ensemble
                .retain(|member| !is_same(member, &change.from));
            shard.ensemble.push((*change.to).clone());
            shard.ensemble_change = change.clone().into();
        }

        options.features = union(&self.common_features(&shard), &turn.required_features);
        let request = NewTermRequest {
            namespace: self.namespace.clone().into(),
            shard: self.shard,
            term: shard.term,
            options: options.into(),
            ..Default::default()
        };
        let ctx = self.tasks.ctx();
        let fence = ctx.run_until_cancelled(self.fence(&request, &shard)).await;
        let fence = fence.unwrap_or(Err(CoordinatorError::ShardClosed))?;
        let is_member = |server| shard.ensemble.iter().any(|member| is_same(member, server));
        let fenced = fence.members.iter().map(|member| &member.server);
        let fenced = fenced.filter(|server| is_member(server)).map(|server| {
            let supported = self.owner.supported_features(server.name_or_default());
            supported.unwrap_or_default()
        });
        check_pinned(
            &request.options.features,
            &fence.enabled_features,
            &negotiate(&fenced.collect::<Vec<_>>()),
            &self.common_features(&shard),
        )?;

        let choice = choose_leader(self.shard, &shard, &fence.members, preferred);
        info!(
            shard = self.shard,
            term = shard.term,
            leader = choice.leader.server.name_or_default(),
            followers = ?server_names(choice.followers.iter().map(|follower| &follower.server)),
            left = choice.left.as_ref().map(DataServerIdentity::name_or_default),
            "Took the ensemble to a new term"
        );
        self.store_leader(shard.term, &choice).await?;
        self.become_leader(&request, &choice).await?;
        self.owner.leader_elected(self.shard);
        info!(
            shard = self.shard,
            term = shard.term,
            leader = choice.leader.server.name_or_default(),
            ensemble = ?server_names(choice.ensemble.iter()),
            "Elected a new leader"
        );
        self.metrics.election_latency.record(started.elapsed());
        let leader = choice.leader.server.clone();
        turn.term = Some(self.start_workers(request, choice));
        Ok(leader)
    }

    /// Stores the leader of `term`, with the ensemble that it leads and what is left of its change.
    async fn store_leader(&self, term: i64, choice: &Choice) -> Result<(), CoordinatorError> {
        let stored = self
            .metadata
            .patch_shard_status(&self.namespace, self.shard, |shard| {
                // Another coordinator took over, and elected: its leader and its ensemble stay
                if shard.term != term {
                    let stored = shard.term;
                    return Outcome::Unchanged(Err(CoordinatorError::TermOutdated {
                        term,
                        stored,
                    }));
                }
                // The deletion of its namespace may have come meanwhile, and stays
                if shard.status_or_default() != ShardStatus::Deleting {
                    shard.status = ShardStatus::SteadyState.into();
                }
                shard.leader = choice.leader.server.clone().into();
                shard.ensemble.clone_from(&choice.ensemble);
                shard.ensemble_change = choice.change.clone().into();
                // A data server that is a member again keeps its copy
                let pending = &mut shard.pending_delete_shard_nodes;
                pending.retain(|server| !choice.ensemble.iter().any(|m| is_same(m, server)));
                add_pending_deletion(shard, choice.left.as_ref());
                Outcome::Changed(Ok(()))
            });
        stored.await?
    }

    /// Tells the leader that it leads, with its followers, and waits until it does.
    async fn become_leader(
        &self,
        new_term: &NewTermRequest,
        choice: &Choice,
    ) -> Result<(), CoordinatorError> {
        let mut follower_maps = BTreeMap::new();
        let mut follower_commit_offsets = BTreeMap::new();
        for follower in &choice.followers {
            // The leader knows its followers by their internal addresses
            let name = follower.server.internal.clone();
            if let Some(offset) = follower.commit_offset {
                follower_commit_offsets.insert(name.clone(), offset);
            }
            follower_maps.insert(name, follower.head.clone());
        }
        let request = BecomeLeaderRequest {
            namespace: new_term.namespace.clone(),
            shard: new_term.shard,
            term: new_term.term,
            replication_factor: choice.ensemble.len() as u32,
            follower_maps,
            follower_commit_offsets,
            features_supported: new_term.options.features.clone(),
            ..Default::default()
        };
        let started = Instant::now();
        let answer = self.provider.become_leader(&choice.leader.server, &request);
        let answer = oxia_rt::timeout(BECOME_LEADER_TIMEOUT, answer);
        let answer = self.tasks.ctx().run_until_cancelled(answer).await;
        let answer = answer.ok_or(CoordinatorError::ShardClosed)?;
        answer.unwrap_or(Err(CoordinatorError::DeadlineExceeded))?;
        self.metrics.become_leader_latency.record(started.elapsed());
        Ok(())
    }
}

/// Has the copy that `data_server` has of `shard`, which it left, deleted later, as Go's `AddDataServer`.
pub(super) fn add_pending_deletion(
    shard: &mut ShardMetadata,
    data_server: Option<&DataServerIdentity>,
) {
    let pending = &mut shard.pending_delete_shard_nodes;
    if let Some(data_server) = data_server
        && !pending.iter().any(|server| is_same(server, data_server))
    {
        pending.push(data_server.clone());
    }
}

fn server_names<'a>(servers: impl Iterator<Item = &'a DataServerIdentity>) -> Vec<&'a str> {
    servers.map(DataServerIdentity::name_or_default).collect()
}
