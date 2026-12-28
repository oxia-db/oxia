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

//! The changes that the rebalancing asks for: a member of the ensemble, and the leader.

use std::rc::Rc;

use oxia_metadata::MetadataProvider;
use oxia_metadata::error::MetadataError;
use oxia_proto::io::oxia::proto::v1::{
    ClusterStatus, DataServerIdentity, DataServerState, EnsembleChangeMetadata, ShardMetadata,
    ShardStatus,
};
use tracing::{info, warn};

use super::ShardController;
use crate::error::CoordinatorError;
use crate::feature::{Features, missing, negotiate};
use crate::rpc::CoordinationProvider;

#[cfg(test)]
#[path = "../test/shard/ensemble.rs"]
mod tests;

impl<P: MetadataProvider, C: CoordinationProvider> ShardController<P, C> {
    /// Replaces the member `from` of the ensemble with the data server `to`, by an election, as Go's
    /// `ChangeEnsembleAction`. It returns once a leader is elected: `from` stays in the fence of the next
    /// elections until a majority of the ensemble has caught up. It isn't tried again. A caller that goes away
    /// doesn't stop it.
    ///
    /// # Errors
    ///
    /// - The change can't be made: `from` isn't a member, or `to` is one, or left the cluster, or lacks
    ///   a feature of the others.
    /// - [`ShardNotReady`](CoordinatorError::ShardNotReady) and
    ///   [`ChangePending`](CoordinatorError::ChangePending): it can be made later.
    /// - [`ChangeUndone`](CoordinatorError::ChangeUndone): `from` has entries that the others lack, and
    ///   leads.
    /// - The error of the election. If the leader was stored by then, the change is pending, and the next
    ///   election goes on with it.
    pub async fn change_ensemble(
        self: &Rc<Self>,
        from: &str,
        to: &str,
    ) -> Result<(), CoordinatorError> {
        let (controller, from, to) = (Rc::clone(self), from.to_owned(), to.to_owned());
        let changed = self.tasks.run(async move {
            let changed = controller.replace_member(&from, &to).await;
            if let Err(error) = &changed {
                warn!(shard = controller.shard, from, to, %error, "Failed to change the ensemble");
            }
            changed
        });
        changed.await.unwrap_or(Err(CoordinatorError::ShardClosed))
    }

    async fn replace_member(self: &Rc<Self>, from: &str, to: &str) -> Result<(), CoordinatorError> {
        let mut turn = self.turn().await?;
        // A leader that is stored may never have led: BecomeLeader failed
        if turn.is_election_due {
            return Err(CoordinatorError::ShardNotReady("its last election failed"));
        }
        let elected = turn.term.as_ref();
        if elected.is_some_and(|term| !term.has_quorum_caught_up()) {
            return Err(CoordinatorError::ShardNotReady(
                "its members are catching up",
            ));
        }
        let shard = self.stored_or_missing().await?;
        // One that left takes no shard, even if the configuration has it again: its drain could complete
        // meanwhile
        if has_left(&*self.metadata.status().await?, to) {
            return Err(CoordinatorError::DataServerLeft(to.to_owned()));
        }
        let config = self.metadata.config().await?;
        let registered = config.data_server(to);
        let to = registered.ok_or_else(|| MetadataError::DataServerMissing(to.to_owned()))?;
        let features = |server: &str| self.owner.supported_features(server);
        let change = check_change(&shard, from, &to.identity, features)?;

        let leader = self.elect(&mut turn, Some(&change), None).await?;
        if is_same(&leader, &change.from) {
            return Err(CoordinatorError::ChangeUndone(from.to_owned()));
        }
        Ok(())
    }

    /// Has the member `to` lead the shard, by an election that prefers it, as Go's leader transfer. A caller
    /// that goes away doesn't stop it.
    ///
    /// # Errors
    ///
    /// - `to` isn't a member of the ensemble.
    /// - [`LeaderNotPreferred`](CoordinatorError::LeaderNotPreferred): the election chose another member,
    ///   as `to` lacks entries.
    /// - The error of the election, which is tried again, without a preference.
    pub async fn transfer_leader(self: &Rc<Self>, to: &str) -> Result<(), CoordinatorError> {
        let (controller, to) = (Rc::clone(self), to.to_owned());
        let transferred = self.tasks.run(async move {
            let mut turn = controller.turn().await?;
            let shard = controller.stored_or_missing().await?;
            if !shard.ensemble.iter().any(|m| m.name_or_default() == to) {
                return Err(CoordinatorError::MemberMissing(to));
            }
            if shard.leader.name_or_default() == to {
                info!(
                    shard = controller.shard,
                    leader = to,
                    "The member leads the shard already"
                );
                return Ok(());
            }
            let leader = controller.elect(&mut turn, None, Some(&to)).await?;
            if leader.name_or_default() != to {
                let leader = leader.name_or_default().to_owned();
                return Err(CoordinatorError::LeaderNotPreferred {
                    leader,
                    preferred: to,
                });
            }
            Ok(())
        });
        transferred
            .await
            .unwrap_or(Err(CoordinatorError::ShardClosed))
    }

    async fn stored_or_missing(&self) -> Result<ShardMetadata, MetadataError> {
        let shard = self.stored(self.shard).await?;
        shard.ok_or_else(|| MetadataError::ShardMissing {
            namespace: self.namespace.clone(),
            id: self.shard,
        })
    }
}

/// The change of `shard` that replaces `from` with `to`, if it can be made now, as Go's
/// `validateChangeEnsembleFeatures`. `features` are those that a data server supports, or `None` if the
/// coordinator has no such data server.
fn check_change(
    shard: &ShardMetadata,
    from: &str,
    to: &DataServerIdentity,
    features: impl Fn(&str) -> Option<Features>,
) -> Result<EnsembleChangeMetadata, CoordinatorError> {
    // With two changes, the ensembles would differ by two members, and a quorum could miss an entry that
    // only the first one that left has
    if let Some(change) = shard.ensemble_change.as_option() {
        return Err(CoordinatorError::ChangePending {
            from: change.from.name_or_default().to_owned(),
            to: change.to.name_or_default().to_owned(),
        });
    }
    if shard.split.is_set() {
        return Err(CoordinatorError::ShardNotReady("it is part of a split"));
    }
    if shard.status_or_default() != ShardStatus::SteadyState {
        return Err(CoordinatorError::ShardNotReady("it has no leader"));
    }
    if shard.ensemble.iter().any(|member| is_same(member, to)) {
        return Err(CoordinatorError::MemberExists(
            to.name_or_default().to_owned(),
        ));
    }
    let (left, stay): (Vec<_>, Vec<_>) = shard
        .ensemble
        .iter()
        .partition(|member| member.name_or_default() == from);
    let [left] = left[..] else {
        return Err(CoordinatorError::MemberMissing(from.to_owned()));
    };

    let supported = |server: &DataServerIdentity| {
        let supported = features(server.name_or_default());
        supported.ok_or(CoordinatorError::ShardNotReady(
            "the features of a data server aren't known",
        ))
    };
    let mut members = stay
        .into_iter()
        .map(supported)
        .collect::<Result<Vec<_>, _>>()?;
    let to_supports = supported(to)?;
    members.push(supported(left)?);
    // What the members have in common may be enabled on the shard, and nothing disables it again
    let lacking = missing(&negotiate(&members), &to_supports);
    if !lacking.is_empty() {
        return Err(CoordinatorError::FeaturesUnsupported(lacking));
    }
    Ok(EnsembleChangeMetadata {
        from: left.clone().into(),
        to: to.clone().into(),
        ..Default::default()
    })
}

/// Whether the two are the same data server, whatever their addresses, as Go's `MatchDataServer`.
pub(super) fn is_same(a: &DataServerIdentity, b: &DataServerIdentity) -> bool {
    a.name_or_default() == b.name_or_default()
}

/// Whether the data server of this name was removed from the cluster: it is drained, or being drained, as
/// Go's `IsRemoved`.
pub(super) fn has_left(status: &ClusterStatus, data_server: &str) -> bool {
    let data_server = status.data_servers.get(data_server);
    let state = data_server.and_then(|data_server| data_server.state.as_known());
    matches!(
        state,
        Some(
            DataServerState::DATA_SERVER_STATE_DRAINING
                | DataServerState::DATA_SERVER_STATE_DRAINED
        )
    )
}
