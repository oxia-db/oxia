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

//! What stands in for the coordinator of a standalone server, which leads its
//! shards itself. It is temporary: once the coordinator is written in Rust, a
//! standalone server embeds it, and this module goes, with
//! [`ToData::Lead`](oxia_dsapi::messages::ToData::Lead).

use buffa::EnumValue;
use grpc_compio::server::SlotContext;
use oxia_dsapi::assignment::Assignments;
use oxia_dsapi::messages::ToData;
use oxia_dsdp::rpc::ReplicationRpc;
use oxia_key::compare::Encoder;
use oxia_proto::replication::KeySortingType;
use roble::Fs;
use tokio::sync::oneshot;

use super::ctl::CtlSlot;
use crate::error::StandaloneError;

#[cfg(test)]
#[path = "../test/slots/standalone.rs"]
mod tests;

/// The encoder of the keys of `key_sorting`, or none for one that the data
/// server doesn't know, which leaves a database in its own.
#[must_use]
pub fn key_sorting(key_sorting: EnumValue<KeySortingType>) -> Option<Encoder> {
    match key_sorting.as_known() {
        Some(KeySortingType::NATURAL) => Some(Encoder::Natural),
        Some(KeySortingType::HIERARCHICAL) => Some(Encoder::Hierarchical),
        _ => None,
    }
}

/// The shards of a standalone server, which leads them from the start.
#[derive(Debug, Clone, Copy)]
pub struct StandaloneShards {
    /// How many shards, from shard 0: 0 is taken as 1, as Go does.
    pub count: u32,
    /// How their keys sort. The shards created before keep their own.
    pub key_sorting: KeySortingType,
    /// Whether they keep the notifications of their changes for the clients.
    pub notifications_enabled: bool,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> CtlSlot<F, R> {
    /// Gives each data slot its part of the `shards`, evenly, has it lead them,
    /// and then gives the slots the assignments, which their public port waits
    /// for.
    ///
    /// # Errors
    ///
    /// The first failure of a slot to lead one of its shards.
    pub(super) async fn lead_standalone(
        &self,
        slot_ctx: &SlotContext<Self>,
        shards: StandaloneShards,
    ) -> Result<(), StandaloneError> {
        let count = shards.count.max(1);
        let data_slots = self.routes.borrow().slots();
        let mut assigned: Vec<_> = data_slots.map(|slot| (slot, Vec::new())).collect();
        for shard in 0..i64::from(count) {
            let owner = self.routes.borrow_mut().assign(shard);
            assigned[owner.index()].1.push(shard);
        }
        let mut answers = Vec::with_capacity(assigned.len());
        for (data_slot, led) in assigned {
            let (reply, answer) = oneshot::channel();
            let lead = ToData::Lead {
                shards: led,
                key_sorting: key_sorting(shards.key_sorting.into()),
                notifications_enabled: shards.notifications_enabled,
                reply,
            };
            let mailbox = slot_ctx.bridge().mailbox(data_slot);
            // Fails, as the answer then does, if the slot has stopped
            let _ = mailbox.mail(lead).await;
            answers.push(answer);
        }
        for answer in answers {
            answer.await.map_err(|_| StandaloneError::Stopped)??;
        }
        let assignments = Assignments::standalone(count, shards.key_sorting);
        self.publish(slot_ctx, &assignments).await;
        Ok(())
    }
}
