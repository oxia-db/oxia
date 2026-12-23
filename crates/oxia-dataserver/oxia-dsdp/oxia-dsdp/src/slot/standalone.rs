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
//! How a data slot of a standalone server leads its shards. It is temporary,
//! with [`ToData::Lead`](super::ToData::Lead): once the coordinator is written
//! in Rust, a standalone server embeds it, and it leads them.

use std::future::pending;
use std::rc::Rc;

use oxia_error::Status;
use oxia_proto::replication::Feature;
use roble::Fs;

use crate::controller::shard_director::{DirectorError, ShardController, ShardDirector};
use crate::controller::term::{Leadership, TermConfig};
use crate::rpc::rpc_provider::ReplicationRpc;

/// The namespace of the shards of a standalone server.
const NAMESPACE: &str = "default";

/// The features that a standalone server enables on its shards, as Go's: those
/// that are safe on one node, without those of a cluster, such as the
/// checksums of the databases.
const FEATURES: [Feature; 10] = [
    Feature::FEATURE_SECONDARY_INDEX_NAME_VALIDATION,
    Feature::FEATURE_ORDERED_WRITES,
    Feature::FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP,
    Feature::FEATURE_SEQUENCE_LAST_KEY_SEPARATOR,
    Feature::FEATURE_EPHEMERAL_CLEANUP_NATURAL_SORTING,
    Feature::FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS,
    Feature::FEATURE_SEQUENCE_KEY_VALIDATION,
    Feature::FEATURE_SECONDARY_INDEX_SKIP_UNCHANGED,
    Feature::FEATURE_RANGE_END_INCLUSIVE,
    Feature::FEATURE_SESSION_SHADOW_SKIP_SAME_SESSION,
];

/// A standalone server failed to lead one of its shards.
#[derive(Debug, thiserror::Error)]
#[error("failed to lead shard {shard}: {source}")]
pub struct LeadError {
    /// The shard.
    pub shard: i64,
    /// Why: the status that the error of the shard is to the clients.
    pub source: Status,
}

/// Leads `shards` on the slot of `director`, in their order, each in a new
/// term with `config`, as Go's `initializeShards`, until one fails.
pub(super) async fn lead<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &Rc<ShardDirector<F, R>>,
    shards: Vec<i64>,
    config: &TermConfig,
) -> Result<(), LeadError> {
    for shard in shards {
        let led = async {
            let controller = director
                .get_or_create(shard)
                .ok_or(DirectorError::Closed)?;
            lead_shard(&controller, config).await
        };
        led.await.map_err(|error| LeadError {
            shard,
            source: error.into(),
        })?;
    }
    Ok(())
}

/// The term is the one after the shard's, with a replication factor of one and
/// the features of [`FEATURES`].
async fn lead_shard<F: Fs + 'static, R: ReplicationRpc + 'static>(
    shard: &ShardController<F, R>,
    config: &TermConfig,
) -> Result<(), DirectorError> {
    let leader = shard
        .get_or_create_leader(NAMESPACE, config.key_sorting)
        .await?;
    let term = leader.term().wrapping_add(1);
    leader.new_term(term, Some(config)).await?;
    let leadership = Leadership {
        term,
        replication_factor: 1,
        followers: Vec::new(),
        features_supported: FEATURES.iter().map(|&feature| feature.into()).collect(),
    };
    leader.become_leader(&leadership, pending()).await?;
    Ok(())
}
