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

//! What goes on for a term once its leader leads, until the next one.

use std::cell::Cell;
use std::rc::Rc;

use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use oxia_async::Tasks;
use oxia_backoff::backoff::new_back_off_with_initial_interval;
use oxia_error::ProtocolError;
use oxia_coord_metadata::error::MetadataError;
use oxia_coord_metadata::{MetadataProvider, Outcome};
use oxia_proto::io::oxia::proto::v1::DataServerIdentity;
use oxia_proto::replication::{
    AddFollowerRequest, FollowerFeatures, GetStatusRequest, NewTermRequest,
};
use tracing::{info, warn};

use super::choice::Choice;
use super::election::add_pending_deletion;
use super::fence::majority;
use crate::error::CoordinatorError;
use crate::rpc::CoordinationProvider;
use crate::shard::ShardController;
use crate::shard::ensemble::is_same;

#[cfg(test)]
#[path = "../../test/shard/election/workers.rs"]
mod tests;

/// The term of the last leader that was elected, with its workers.
#[derive(Debug)]
pub(in crate::shard) struct ElectedTerm {
    tasks: Tasks,
    has_quorum_caught_up: Rc<Cell<bool>>,
}

impl ElectedTerm {
    /// Whether a majority of the ensemble, the leader included, has committed the head entry that the leader
    /// had at its election, as Go's `IsQuorumCaughtUp`: every quorum of a later election has one of them.
    pub(in crate::shard) fn has_quorum_caught_up(&self) -> bool {
        self.has_quorum_caught_up.get()
    }

    /// Ends the workers, and waits until they have.
    pub(in crate::shard) async fn close(self) {
        self.tasks.close().await;
    }
}

impl<P: MetadataProvider, C: CoordinationProvider> ShardController<P, C> {
    /// Starts the workers of the term of `request`, whose leader is that of `choice`.
    pub(super) fn start_workers(
        self: &Rc<Self>,
        request: NewTermRequest,
        choice: Choice,
    ) -> ElectedTerm {
        let term = ElectedTerm {
            tasks: Tasks::new(self.tasks.ctx().child_token()),
            has_quorum_caught_up: Rc::default(),
        };
        let request = Rc::new(request);
        let members = choice.ensemble.iter();
        let followers = members.filter(|member| !is_same(member, &choice.leader.server));
        let followers: Vec<_> = followers.cloned().collect();
        for member in &followers {
            if choice
                .followers
                .iter()
                .any(|follower| is_same(&follower.server, member))
            {
                continue;
            }
            let (controller, ctx) = (Rc::clone(self), term.tasks.ctx().clone());
            let (request, member) = (Rc::clone(&request), member.clone());
            let leader = choice.leader.server.clone();
            term.tasks.spawn(async move {
                let added = controller.fence_late_member(&request, &leader, &member);
                ctx.run_until_cancelled(added).await;
            });
        }
        let wait = CatchUp {
            term: request.term,
            offset: choice.leader.head.offset,
            followers,
            has_change: choice.change.is_some(),
            has_quorum_caught_up: Rc::clone(&term.has_quorum_caught_up),
        };
        let (controller, ctx) = (Rc::clone(self), term.tasks.ctx().clone());
        term.tasks.spawn(async move {
            // Nothing is cut in the middle of a store: the metadata goes on with it
            ctx.run_until_cancelled(controller.wait_for_catch_up(wait))
                .await;
        });
        term
    }

    /// Fences `member`, which missed the fence of the term of `request`, and has `leader` replicate to it,
    /// as Go's `fencingFailedFollowers`. It tries until it has, or until the member is in a later term.
    async fn fence_late_member(
        &self,
        request: &NewTermRequest,
        leader: &DataServerIdentity,
        member: &DataServerIdentity,
    ) {
        let (shard, term, data_server) = (self.shard, request.term, member.name_or_default());
        info!(
            shard,
            term, data_server, "A member missed the election, retrying"
        );
        for wait in new_back_off_with_initial_interval(self.periods.retry) {
            match self.add_late_member(request, leader, member).await {
                Ok(()) => {
                    info!(shard, term, data_server, "The member joined the term");
                    return;
                }
                Err(CoordinatorError::CallRefused(ProtocolError::InvalidTerm)) => {
                    warn!(
                        shard,
                        term, data_server, "The member or the leader is in a later term, giving up"
                    );
                    return;
                }
                Err(error) => {
                    warn!(shard, term, data_server, %error, retry_after = ?wait, "Failed to add the member to the term, retrying later");
                }
            }
            oxia_rt::sleep(wait).await;
        }
    }

    async fn add_late_member(
        &self,
        request: &NewTermRequest,
        leader: &DataServerIdentity,
        member: &DataServerIdentity,
    ) -> Result<(), CoordinatorError> {
        let fenced = self.provider.new_term(member, request).await?;
        // The leader refuses a member that lacks a feature of the shard
        let supported = self.owner.supported_features(member.name_or_default());
        let follower_features = FollowerFeatures {
            supported: supported.unwrap_or_default(),
            ..Default::default()
        };
        let request = AddFollowerRequest {
            namespace: request.namespace.clone(),
            shard: request.shard,
            term: request.term,
            follower_name: member.internal.clone().into(),
            follower_head_entry_id: fenced.head_entry_id,
            follower_features: follower_features.into(),
            follower_commit_offset: fenced.commit_offset,
            ..Default::default()
        };
        self.provider.add_follower(leader, &request).await?;
        Ok(())
    }

    /// Waits until the followers have caught up with their leader, and stores it: once a majority of the
    /// ensemble has, and once every member has, as Go's `ensureEnsembleCaughtUp`.
    async fn wait_for_catch_up(&self, wait: CatchUp) {
        let members = wait.followers.len() + 1;
        let followers = wait.followers.iter();
        let mut caught_up: FuturesUnordered<_> = followers
            .map(|follower| self.wait_for_follower(self.shard, follower, wait.offset))
            .collect();
        // The leader has
        for count in 1..=members {
            if count == majority(members) {
                wait.has_quorum_caught_up.set(true);
                if wait.has_change && count < members {
                    self.store_catch_up(wait.term, false).await;
                }
            }
            if count == members {
                self.store_catch_up(wait.term, true).await;
            }
            caught_up.next().await;
        }
    }

    /// Waits until `follower`, of this shard or of a child of its split, has committed the entry `offset`. Its
    /// head entry says nothing, as it can be of a diverging log, until the leader truncates it: its committed
    /// entries are those of the leader.
    pub(in crate::shard) async fn wait_for_follower(
        &self,
        shard: i64,
        follower: &DataServerIdentity,
        offset: i64,
    ) {
        let data_server = follower.name_or_default();
        let request = GetStatusRequest {
            shard,
            ..Default::default()
        };
        for wait in new_back_off_with_initial_interval(self.periods.catch_up) {
            match self.provider.get_status(follower, &request).await {
                Ok(status) if status.commit_offset >= offset => {
                    info!(
                        shard,
                        data_server, "A follower has caught up with the leader"
                    );
                    return;
                }
                Ok(status) => {
                    let commit_offset = status.commit_offset;
                    info!(
                        shard,
                        data_server,
                        offset,
                        commit_offset,
                        "A follower hasn't caught up with the leader yet"
                    );
                }
                Err(CoordinatorError::CallRefused(ProtocolError::NodeIsNotMember)) => {
                    info!(shard, data_server, "The leader hasn't added a follower yet");
                }
                Err(error) => {
                    warn!(shard, data_server, %error, retry_after = ?wait, "Failed to get the status of a follower");
                }
            }
            oxia_rt::sleep(wait).await;
        }
    }

    /// Stores what the catch-up of the followers of `term` allows, as Go's `Tick`: the pending change is
    /// finished, and `has_ensemble` says whether every member has caught up. It tries until it has.
    ///
    /// It needs no turn. A change that runs may be an election, which ends this worker, and a later term
    /// leaves nothing to store.
    async fn store_catch_up(&self, term: i64, has_ensemble: bool) {
        loop {
            let stored = self
                .metadata
                .patch_shard_status(&self.namespace, self.shard, |shard| {
                    // Another coordinator may have elected a leader meanwhile
                    if shard.term != term {
                        return Outcome::Unchanged(false);
                    }
                    let change = shard.ensemble_change.take();
                    let is_changed = change.is_some() || has_ensemble;
                    add_pending_deletion(shard, change.as_ref().map(|change| &*change.from));
                    shard.ensemble_caught_up |= has_ensemble;
                    if is_changed {
                        Outcome::Changed(true)
                    } else {
                        Outcome::Unchanged(false)
                    }
                });
            match stored.await {
                Ok(is_stored) => {
                    if is_stored {
                        info!(
                            shard = self.shard,
                            term, has_ensemble, "The ensemble has caught up with the leader"
                        );
                    }
                    return;
                }
                // Nothing is left to store of a shard that is deleted
                Err(MetadataError::ShardMissing { .. }) => return,
                Err(error) => {
                    warn!(shard = self.shard, term, %error, "Failed to store the catch-up of the ensemble, retrying later");
                }
            }
            oxia_rt::sleep(self.periods.retry).await;
        }
    }
}

/// What [`wait_for_catch_up`](ShardController::wait_for_catch_up) waits for.
struct CatchUp {
    term: i64,
    /// The head entry of the leader at its election.
    offset: i64,
    followers: Vec<DataServerIdentity>,
    has_change: bool,
    has_quorum_caught_up: Rc<Cell<bool>>,
}
