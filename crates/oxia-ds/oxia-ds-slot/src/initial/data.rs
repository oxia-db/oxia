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

//! The part of a data slot.

use oxia_async::CancellationToken;
use oxia_ds_config::InitialShards;
use oxia_ds_shard::error::ShardError;
use oxia_ds_shard::{Leadership, NewTermConfig, ShardControl, ShardDirector};
use oxia_proto::DEFAULT_NAMESPACE;
use oxia_proto::replication::Feature;
use tokio::sync::oneshot;

use crate::error::SlotError;

#[cfg(test)]
#[path = "../test/initial/data.rs"]
mod tests;

/// The features that the server enables on these shards, as Go's standalone server: those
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

/// Lead `shards`, as the server starts: what the ctl slot tells a data slot.
#[derive(Debug)]
pub struct LeadShards {
    /// The shards that the ctl slot placed on the slot.
    pub(crate) shards: Vec<i64>,
    /// All the initial shards of the server, with what these start with.
    pub(crate) initial_shards: InitialShards,
    /// Gets the first failure, or that all of them lead.
    pub(crate) reply: oneshot::Sender<Result<(), SlotError>>,
}

/// Handles `message` on the slot of `director`. Once `ctx`, that of the tasks of the slot, is
/// cancelled, no other shard starts to lead.
pub(crate) async fn handle_lead_shards(
    ctx: &CancellationToken,
    director: &impl ShardDirector,
    message: LeadShards,
) {
    let led = lead_shards(ctx, director, message.shards, message.initial_shards).await;
    // A start that is cancelled gets no answer: whoever stopped the slot says why
    if !ctx.is_cancelled() {
        // The ctl slot may have stopped
        let _ = message.reply.send(led);
    }
}

/// Leads `shards`, of the `initial_shards` of the server, on the slot of `director`, in their order,
/// each in a new term, as Go's `initializeShards`, until one fails, or `ctx` is cancelled. The change
/// that runs then goes on to its end: one that is cut leaves the files of its shard open.
async fn lead_shards(
    ctx: &CancellationToken,
    director: &impl ShardDirector,
    shards: Vec<i64>,
    initial_shards: InitialShards,
) -> Result<(), SlotError> {
    let config = NewTermConfig {
        notifications_enabled: initial_shards.notifications_enabled,
        key_sorting: initial_shards.key_sorting.into(),
        features: Vec::new(),
    };
    for shard in shards {
        if ctx.is_cancelled() {
            return Err(SlotError::ServerClosing);
        }
        let led = lead_shard(ctx, director, shard, &config).await;
        led.map_err(|error| SlotError::LeadershipFailed {
            shard,
            source: error.into(),
        })?;
    }
    Ok(())
}

/// The term is the one after the shard's, with a replication factor of one and
/// the features of [`FEATURES`].
async fn lead_shard(
    ctx: &CancellationToken,
    director: &impl ShardDirector,
    shard: i64,
    config: &NewTermConfig,
) -> Result<(), ShardError> {
    director.assign(shard);
    let shard = director.get_or_create(shard, DEFAULT_NAMESPACE)?;
    let fenced = shard.new_term(None, Some(config.clone())).await?;
    let leadership = Leadership {
        term: fenced.term,
        replication_factor: 1,
        followers: Vec::new(),
        features_supported: FEATURES.iter().map(|&feature| feature.into()).collect(),
    };
    shard.become_leader(ctx, leadership).await
}
