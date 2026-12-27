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

//! What stands in for the coordinator, on the ctl slot, of a server that has initial shards, as
//! `initial_shards.rs` of the data slots does on each of them. It is temporary: once the coordinator
//! is written in Rust, such a server embeds it, and both go, with [`ToCtl::Lead`](super::ToCtl::Lead) and
//! [`ToData::Lead`].

use grpc_compio::routing::SlotId;
use oxia_server_config::InitialShards;
use tokio::sync::oneshot;

use crate::ToData;
use crate::assignments::generate_assignments;
use crate::ctl::Found;
use crate::ctl::control::ServerCtl;
use crate::ctl::error::CtlError;
use crate::error::SlotError;

#[cfg(test)]
#[path = "../test/ctl/initial_shards.rs"]
mod tests;

/// Places the `shards` on the `data_slots`, evenly, has each slot lead its part of them, and then
/// gives the slots the assignments, which their public port waits for. `mail` goes on once
/// the slot has the message, or has stopped.
///
/// # Errors
///
/// - [`SlotError::LeadershipFailed`]: a slot failed to lead one of its shards, the first that says so.
/// - [`SlotError::SlotStopped`]: a slot has stopped.
/// - [`CtlError::Closing`]: the server closes.
pub(super) async fn lead_initial_shards(
    ctl: &impl ServerCtl,
    data_slots: usize,
    shards: InitialShards,
    mail: impl AsyncFn(SlotId, ToData),
) -> Result<(), SlotError> {
    let count = shards.count.max(1);
    let mut placed = vec![Vec::new(); data_slots];
    for shard in 0..i64::from(count) {
        let Found::Slot { slot, .. } = ctl.find_or_assign_shard(shard, None) else {
            return Err(CtlError::Closing.into());
        };
        placed[slot.index()].push(shard);
    }
    let mut answers = Vec::with_capacity(data_slots);
    for (data_slot, led) in (0..).map(SlotId::new).zip(placed) {
        let (reply, answer) = oneshot::channel();
        let lead = ToData::Lead {
            shards: led,
            initial_shards: shards,
            reply,
        };
        mail(data_slot, lead).await;
        answers.push(answer);
    }
    for answer in answers {
        answer.await.unwrap_or(Err(SlotError::SlotStopped))?;
    }
    ctl.assign(generate_assignments(count, shards.key_sorting))?;
    Ok(())
}
