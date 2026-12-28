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

//! The features that a term pins, against those that the members support since.

use std::rc::Rc;

use oxia_coord_metadata::MetadataProvider;
use oxia_proto::io::oxia::proto::v1::{ShardMetadata, ShardStatus};
use oxia_proto::replication::ServingStatus;
use tracing::{info, warn};

use super::ShardController;
use super::shard_controller::Turn;
use crate::feature::{Features, missing, negotiate};
use crate::rpc::CoordinationProvider;

#[cfg(test)]
#[path = "../test/shard/features.rs"]
mod tests;

impl<P: MetadataProvider, C: CoordinationProvider> ShardController<P, C> {
    /// A handshake with `data_server` told that it supports other features than before, as Go's
    /// `FeaturesDiscovered`: a leader is elected if all the members of the shard support features that its
    /// term doesn't pin, or the shard would run without them until its next election.
    ///
    /// A term pins what was known of the members as it started. In a rolling upgrade, the leader restarts
    /// last, and the election that replaces it goes by the features of its previous version. Or the first
    /// handshake of a member with this coordinator comes after the election.
    pub fn features_discovered(self: &Rc<Self>, data_server: &str) {
        let mut discovered = self.discovered.borrow_mut();
        let has_task = !discovered.is_empty();
        discovered.insert(data_server.to_owned());
        if has_task {
            // All the data servers come at once as a coordinator starts: one task looks at them together
            return;
        }
        let controller = Rc::clone(self);
        self.tasks.spawn(async move {
            let Some((mut turn, shard)) = controller.next_turn().await else {
                return;
            };
            let discovered = controller.discovered.take();
            // Those of the others don't change what the ensemble supports
            let mut members = shard.ensemble.iter().map(|m| m.name_or_default());
            if members.any(|member| discovered.contains(member)) {
                turn.is_features_check_due = true;
            }
            controller.check_term_features(&mut turn, &shard).await;
        });
    }

    /// Elects a leader if the members support features that the term doesn't pin, as Go's
    /// `checkTermFeatures`. What can't be checked now stays due, for the periodic tasks.
    pub(super) async fn check_term_features(
        self: &Rc<Self>,
        turn: &mut Turn,
        shard: &ShardMetadata,
    ) {
        if !turn.is_features_check_due
            || shard.status_or_default() != ShardStatus::SteadyState
            || shard.split.is_set()
        {
            return;
        }
        let supported = self.common_features(shard);
        if supported.is_empty() {
            // Those of a member aren't known, or it is of an old version: it tells as they change
            turn.is_features_check_due = false;
            return;
        }
        let status = match self.member_status(&shard.leader).await {
            Ok(status) if status.term == shard.term && status.status == ServingStatus::LEADER => {
                status
            }
            Ok(status) => {
                warn!(
                    shard = self.shard,
                    leader = shard.leader.name_or_default(),
                    term = status.term,
                    status = ?status.status,
                    "The leader doesn't lead the term, checking its features later"
                );
                return;
            }
            Err(error) => {
                warn!(
                    shard = self.shard,
                    leader = shard.leader.name_or_default(),
                    %error,
                    "Failed to read the features of the term, retrying later"
                );
                return;
            }
        };
        turn.is_features_check_due = false;
        let Some(pinned) = status.term_features.as_option() else {
            // The leader predates the report. The election that replaces it as it restarts with a newer
            // version negotiates them
            return;
        };
        let added = missing(&supported, &pinned.features);
        if !added.is_empty() {
            info!(
                shard = self.shard,
                term = shard.term,
                pinned = ?pinned.features,
                ?added,
                "The members support more features than the term pins, starting an election"
            );
            // It logs its error, and tries again
            let _ = self.elect(turn, None, None).await;
        }
    }

    /// The features that every member of `shard` supports, as far as is known.
    pub(super) fn common_features(&self, shard: &ShardMetadata) -> Features {
        let members = shard.ensemble.iter();
        let supported = members.map(|m| self.owner.supported_features(m.name_or_default()));
        negotiate(&supported.map(Option::unwrap_or_default).collect::<Vec<_>>())
    }
}
