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

//! The new term, which is stored before any data server hears of it.

use std::rc::Rc;

use oxia_coord_metadata::{MetadataProvider, Outcome};
use oxia_proto::io::oxia::proto::v1::{
    ClusterConfiguration, ClusterStatus, DataServerIdentity, EnsembleChangeMetadata, ShardMetadata,
    ShardStatus, SplitPhase,
};
use oxia_proto::replication::NewTermOptions;

use crate::error::CoordinatorError;
use crate::shard::ShardController;
use crate::shard::ensemble::is_same;

#[cfg(test)]
#[path = "../../test/shard/election/term.rs"]
mod tests;

impl<P: MetadataProvider, C> ShardController<P, C> {
    /// Stores the next term of the shard, which has no leader yet, with the addresses that the members have
    /// now. Returns the shard in that term, and the options of the term, without its features.
    ///
    /// A store that fails may have been applied all the same: the next election takes the term after it.
    pub(super) async fn new_term(
        &self,
        change: Option<&EnsembleChangeMetadata>,
    ) -> Result<(ShardMetadata, NewTermOptions), CoordinatorError> {
        // Before the store: a load that fails takes no term
        let config = self.metadata.config().await?;
        // One that is older than what is stored would take a member back to the addresses that it had then
        let registrations = if self.metadata.is_config_current() {
            Rc::clone(&config)
        } else {
            Rc::default()
        };
        let status = self.metadata.status().await?;
        let shard = self
            .metadata
            .patch_shard_status(&self.namespace, self.shard, |shard| {
                match start_term(shard, change, &registrations, &status) {
                    Ok(()) => Outcome::Changed(Ok(shard.clone())),
                    Err(error) => Outcome::Unchanged(Err(error)),
                }
            });
        Ok((shard.await??, config.term_options(&self.namespace)))
    }
}

/// Takes `shard` to its next term, for an election that makes `change`, if any. What is wrong with it
/// is seen here, in the change of the status, as another change may have come before it.
fn start_term(
    shard: &mut ShardMetadata,
    change: Option<&EnsembleChangeMetadata>,
    config: &ClusterConfiguration,
    status: &ClusterStatus,
) -> Result<(), CoordinatorError> {
    let refused = |reason| Err(CoordinatorError::ShardNotElectable(reason));
    if shard.status_or_default() == ShardStatus::Deleting {
        return refused("it is being deleted");
    }
    let is_parent = !shard.split.child_shard_ids.is_empty();
    if is_parent && shard.split.phase_or_default() == SplitPhase::Finalize {
        return refused("it is the parent of a split past the point of no return");
    }
    if let Some(change) = change {
        if shard.split.is_set() {
            return refused("it is part of a split, during which its ensemble can't change");
        }
        // The change was checked before: another coordinator may have made one since
        let is_member = |server: &DataServerIdentity| {
            shard.ensemble.iter().any(|member| is_same(member, server))
        };
        if shard.ensemble_change.is_set() || !is_member(&change.from) || is_member(&change.to) {
            return refused("its ensemble has changed meanwhile");
        }
    }

    let registered = |member: &DataServerIdentity| registered(member, config, status);
    let ensemble: Vec<_> = shard.ensemble.iter().map(registered).collect();
    if let Some(change) = shard.ensemble_change.as_option() {
        let Some(to) = ensemble.iter().find(|member| is_same(member, &change.to)) else {
            // Such as in a status that was edited by hand
            return refused(
                "its pending change adds a data server that isn't a member of its ensemble",
            );
        };
        shard.ensemble_change = EnsembleChangeMetadata {
            from: registered(&change.from).into(),
            to: to.clone().into(),
            ..Default::default()
        }
        .into();
    }
    shard.ensemble = ensemble;
    shard.status = ShardStatus::Election.into();
    shard.leader = None.into();
    shard.term += 1;
    shard.ensemble_caught_up = false;
    Ok(())
}

/// `member` with the addresses that it's registered with. One that left the cluster keeps those that it
/// drains from, even if the configuration has it again with other ones.
pub(in crate::shard) fn registered(
    member: &DataServerIdentity,
    config: &ClusterConfiguration,
    status: &ClusterStatus,
) -> DataServerIdentity {
    let name = member.name_or_default();
    let data_server = config.data_server(name).filter(|_| !status.has_left(name));
    let identity = data_server.and_then(|data_server| data_server.identity.into_option());
    identity.unwrap_or_else(|| member.clone())
}
