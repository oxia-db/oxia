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

//! The part of the ctl slot.

use grpc_compio::routing::SlotId;
use oxia_config::InitialShards;
use oxia_shard::ShardDirector;
use oxia_sharding::generate_assignments;
use tokio::sync::oneshot;

use crate::ToData;
use crate::ctl::CtlSlot;
use crate::data;
use crate::error::SlotError;

#[cfg(test)]
#[path = "../test/initial/ctl.rs"]
mod tests;

/// Places the `shards` on the data slots of the server of `slot`, evenly, has each lead its part of
/// them, and then gives them the assignments, which their public port waits for. `mail` goes on once
/// a data slot has the message, or has stopped.
///
/// # Errors
///
/// - [`SlotError::LeadershipFailed`]: a slot failed to lead one of its shards, the first that says so.
/// - [`SlotError::SlotStopped`]: a slot has stopped.
/// - [`SlotError::ServerClosing`]: the server closes.
pub(crate) async fn lead_initial_shards<D: ShardDirector>(
    slot: &CtlSlot<D>,
    shards: InitialShards,
    mail: impl AsyncFn(SlotId, ToData),
) -> Result<(), SlotError> {
    if slot.tasks().is_closing() {
        return Err(SlotError::ServerClosing);
    }
    let count = shards.count.max(1);
    let mut placed = vec![Vec::new(); slot.data_slots().count()];
    for shard in 0..i64::from(count) {
        let data_slot = slot.routes.borrow_mut().assign(shard);
        placed[data_slot.index()].push(shard);
    }
    let mut answers = Vec::with_capacity(placed.len());
    for (data_slot, led) in slot.data_slots().zip(placed) {
        let (reply, answer) = oneshot::channel();
        let lead = ToData::Lead(data::Lead {
            shards: led,
            initial_shards: shards,
            reply,
        });
        mail(data_slot, lead).await;
        answers.push(answer);
    }
    for answer in answers {
        answer.await.unwrap_or(Err(SlotError::SlotStopped))?;
    }
    slot.assign(generate_assignments(count, shards.key_sorting))
}
