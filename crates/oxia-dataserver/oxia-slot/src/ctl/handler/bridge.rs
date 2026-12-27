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

//! The messages of the ctl slot ([`ToCtl`]), which the data slots send over the bridge of the slots, and
//! the one of the start of a server that has initial shards.

use grpc_compio::routing::SlotId;
use grpc_compio::server::SlotContext;
use oxia_shard::ShardDirector;

use crate::ToData;
use crate::ctl::{CtlSlot, FindOrAssign, Found, Lead, Left, ToCtl};
use crate::data;
use crate::initial::lead_initial_shards;

#[cfg(test)]
#[path = "../../test/ctl/handler/bridge.rs"]
mod tests;

impl<D: ShardDirector + 'static> CtlSlot<D> {
    /// Handles a message of a data slot, or of the start of the server. The changes of the table of
    /// shards wait here for the mailbox of a data slot, and so have one order. No data slot waits for
    /// this one as it handles a message.
    pub(in crate::ctl) async fn handle_message(
        &self,
        slot_ctx: &SlotContext<Self>,
        message: ToCtl,
    ) {
        let mail = async |data_slot: SlotId, message| {
            // Fails for a slot that has stopped, as the server closes
            let _ = slot_ctx.bridge().mailbox(data_slot).mail(message).await;
        };
        // Whoever asked may be gone, and no longer wait for the reply
        match message {
            ToCtl::FindOrAssign(FindOrAssign {
                shard,
                instance_id,
                reply,
            }) => {
                let _ = reply.send(self.find_or_assign_shard(shard, instance_id.as_deref()));
            }
            // Every data slot has heard of it before the next message can
            // give the shard a slot again
            ToCtl::Left(Left { shard }) => {
                self.routes.borrow_mut().remove(shard);
                for data_slot in self.data_slots() {
                    mail(data_slot, ToData::Left(data::Left { shard })).await;
                }
            }
            ToCtl::Lead(Lead { shards, reply }) => {
                let _ = reply.send(lead_initial_shards(self, shards, mail).await);
            }
        }
    }

    /// Where `shard` is. If no data slot has it, it is assigned one, but only for a call of the server's
    /// own instance: `instance_id` is the one that a call names which may have the shard assigned, and
    /// None for a call that may only find it.
    ///
    /// Even once the server closes: the data slot refuses the call then, as it does for any shard.
    pub(in crate::ctl) fn find_or_assign_shard(
        &self,
        shard: i64,
        instance_id: Option<&str>,
    ) -> Found {
        let bound = self.instance_id();
        // Until a handshake binds the server, nothing looks at the table
        if bound.is_none() && self.manifest.is_some() {
            return Found::NotInitialized;
        }
        let mut routes = self.routes.borrow_mut();
        // A server that has initial shards is bound to none, as a call that names none
        let slot = if instance_id.is_some() && instance_id == bound {
            Some(routes.assign(shard))
        } else {
            routes.get(shard)
        };
        let instance_id = bound.map(str::to_owned);
        match slot {
            Some(slot) => Found::Slot { slot, instance_id },
            None => Found::None { instance_id },
        }
    }
}
