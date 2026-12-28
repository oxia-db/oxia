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

//! The fence: the members that take part in a new term, and refuse the requests of the ones before.

use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use oxia_coord_metadata::MetadataProvider;
use oxia_proto::io::oxia::proto::v1::{DataServerIdentity, ShardMetadata};
use oxia_proto::replication::{EntryId, NewTermRequest, NewTermResponse};
use tracing::{debug, info, warn};

use crate::error::CoordinatorError;
use crate::feature::{Features, union};
use crate::rpc::CoordinationProvider;
use crate::shard::ShardController;
use crate::shard::ensemble::is_same;

#[cfg(test)]
#[path = "../../test/shard/election/fence.rs"]
mod tests;

/// What the members of a shard answered to its new term.
#[derive(Debug, Default)]
pub(in crate::shard) struct Fence {
    /// Those that are fenced, in the order in which they answered.
    pub(super) members: Vec<FencedMember>,
    /// The features that they have enabled on the shard.
    pub(super) enabled_features: Features,
    /// Why the others aren't.
    errors: Vec<CoordinatorError>,
}

/// A member that is fenced, as Go's `Candidate`.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct FencedMember {
    pub(super) server: DataServerIdentity,
    /// The last entry of its log.
    pub(super) head: EntryId,
    /// None if it is of a version that doesn't tell it.
    pub(super) commit_offset: Option<i64>,
}

impl<P: MetadataProvider, C: CoordinationProvider> ShardController<P, C> {
    /// Fences the members of `shard`, and the one that its pending change removes, with `request`. Once there
    /// is a [quorum](is_quorum) of them, the others get a little time more, to include all the healthy ones.
    pub(in crate::shard) async fn fence(
        &self,
        request: &NewTermRequest,
        shard: &ShardMetadata,
    ) -> Result<Fence, CoordinatorError> {
        let _timer = self.metrics.new_term_latency.timer();
        let from = shard
            .ensemble_change
            .as_option()
            .map(|change| &*change.from);
        let servers = shard.ensemble.iter().chain(from);
        let mut answers: FuturesUnordered<_> = servers
            .map(async |server| (server, self.provider.new_term(server, request).await))
            .collect();
        let mut fence = Fence::default();
        while !is_quorum(shard, &fence.members) {
            let Some((server, answer)) = answers.next().await else {
                return Err(CoordinatorError::QuorumMissing(fence.errors));
            };
            self.add_answer(&mut fence, server, answer);
        }
        let grace = self.periods.fence_grace;
        while let Ok(Some((server, answer))) = oxia_rt::timeout(grace, answers.next()).await {
            self.add_answer(&mut fence, server, answer);
        }
        Ok(fence)
    }

    fn add_answer(
        &self,
        fence: &mut Fence,
        server: &DataServerIdentity,
        answer: Result<NewTermResponse, CoordinatorError>,
    ) {
        let data_server = server.name_or_default();
        match answer {
            Ok(response) => {
                let head = &response.head_entry_id;
                info!(
                    shard = self.shard,
                    data_server,
                    head_term = head.term,
                    head_offset = head.offset,
                    "Fenced a member"
                );
                fence.enabled_features = union(&fence.enabled_features, &response.features_enabled);
                fence.members.push(FencedMember {
                    server: server.clone(),
                    head: (**head).clone(),
                    commit_offset: response.commit_offset,
                });
            }
            Err(error) => {
                if error.is_not_initialized() {
                    debug!(
                        shard = self.shard,
                        data_server, "A member isn't initialized yet"
                    );
                } else {
                    warn!(shard = self.shard, data_server, %error, "Failed to fence a member");
                }
                fence.errors.push(error);
            }
        }
    }
}

/// Whether `fenced` are enough for an election, as the model's `IsFenceQuorum`: they have an entry of every
/// majority of the ensemble before the pending change of `shard`, which has the entries committed before
/// it, and of the ensemble, which has those committed since.
///
/// The first takes half of the members, rounded up, which is one less than a majority of an even number. The
/// second is a majority, as the leader needs one with it to commit.
fn is_quorum(shard: &ShardMetadata, fenced: &[FencedMember]) -> bool {
    let size = shard.ensemble.len();
    let is_member = |f: &&FencedMember| shard.ensemble.iter().any(|m| is_same(m, &f.server));
    let was_member = |f: &&FencedMember| {
        let change = shard.ensemble_change.as_option();
        change.is_none_or(|change| !is_same(&f.server, &change.to))
    };
    fenced.iter().filter(is_member).count() >= majority(size)
        && fenced.iter().filter(was_member).count() >= size.div_ceil(2)
}

/// The smallest number of the `size` members of an ensemble that overlaps any other majority, as Go's
/// `Majority`.
pub(in crate::shard) fn majority(size: usize) -> usize {
    size / 2 + 1
}
