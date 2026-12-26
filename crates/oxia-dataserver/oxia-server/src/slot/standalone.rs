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

//! What stands in for the coordinator of a standalone server, on the ctl slot and on the data
//! slots. It is temporary: once the coordinator is written in Rust, a standalone server embeds
//! it, and this goes, with [`ToCtl::Lead`](super::ToCtl::Lead) and [`ToData::Lead`].

use std::future::pending;

use grpc_compio::routing::SlotId;
use oxia_config::DEFAULT_NAMESPACE;
use oxia_ctl::error::CtlError;
use oxia_ctl::{Found, ServerCtl, generate_assignments};
use oxia_proto::replication::Feature;
use oxia_shard::ShardDirector;
use oxia_shard::error::ShardError;
use oxia_shard::term::{Leadership, TermConfig};
use tokio::sync::oneshot;

use super::ToData;
use crate::error::DataServerError;
use crate::server::StandaloneShards;
use crate::service::key_encoder;

#[cfg(test)]
#[path = "../test/slot/standalone.rs"]
mod tests;

/// Places the `shards` on the `data_slots`, evenly, has each slot lead its part of them, and then
/// gives the slots the assignments, which their public port waits for. `mail` goes on once
/// the slot has the message, or has stopped.
///
/// # Errors
///
/// - [`DataServerError::Lead`]: a slot failed to lead one of its shards, the first that says so.
/// - [`DataServerError::Stopped`]: a slot has stopped.
/// - [`CtlError::Closing`]: the server closes.
pub(super) async fn lead_standalone(
    ctl: &impl ServerCtl,
    data_slots: usize,
    shards: StandaloneShards,
    mail: impl AsyncFn(SlotId, ToData),
) -> Result<(), DataServerError> {
    let count = shards.count.max(1);
    let mut placed = vec![Vec::new(); data_slots];
    for shard in 0..i64::from(count) {
        let Found::Slot { slot, .. } = ctl.place_shard(shard, None) else {
            return Err(CtlError::Closing.into());
        };
        placed[slot.index()].push(shard);
    }
    let mut answers = Vec::with_capacity(data_slots);
    for (data_slot, led) in (0..).map(SlotId::new).zip(placed) {
        let (reply, answer) = oneshot::channel();
        let lead = ToData::Lead {
            shards: led,
            standalone: shards,
            reply,
        };
        mail(data_slot, lead).await;
        answers.push(answer);
    }
    for answer in answers {
        answer.await.unwrap_or(Err(DataServerError::Stopped))?;
    }
    ctl.assign(generate_assignments(count, shards.key_sorting))?;
    Ok(())
}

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

/// Leads `shards`, of those of a `standalone` server, on the slot of `director`, in their order,
/// each in a new term, as Go's `initializeShards`, until one fails.
pub(super) async fn lead_shards(
    director: &impl ShardDirector,
    shards: Vec<i64>,
    standalone: StandaloneShards,
) -> Result<(), DataServerError> {
    let config = TermConfig {
        notifications_enabled: standalone.notifications_enabled,
        key_sorting: key_encoder(standalone.key_sorting.into()),
        features: Vec::new(),
    };
    for shard in shards {
        let led = lead_shard(director, shard, &config).await;
        led.map_err(|error| DataServerError::Lead {
            shard,
            source: error.into(),
        })?;
    }
    Ok(())
}

/// The term is the one after the shard's, with a replication factor of one and
/// the features of [`FEATURES`].
async fn lead_shard(
    director: &impl ShardDirector,
    shard: i64,
    config: &TermConfig,
) -> Result<(), ShardError> {
    let shard = director.create(shard)?;
    let namespace = DEFAULT_NAMESPACE;
    let term = shard.open(namespace, config.key_sorting).await?;
    let term = term.wrapping_add(1);
    shard.new_term(namespace, term, Some(config)).await?;
    let leadership = Leadership {
        term,
        replication_factor: 1,
        followers: Vec::new(),
        features_supported: FEATURES.iter().map(|&feature| feature.into()).collect(),
    };
    let led = shard.become_leader(namespace, &leadership, pending());
    led.await
}
