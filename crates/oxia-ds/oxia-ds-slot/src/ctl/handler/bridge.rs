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
use oxia_ds_shard::ShardDirector;

use crate::ctl::{CtlSlot, FindOrAssign, Lead, Left, ToCtl};
use crate::initial::lead_initial_shards;

#[cfg(test)]
#[path = "../../test/ctl/handler/bridge.rs"]
mod tests;

impl<D: ShardDirector + 'static> CtlSlot<D> {
    /// Handles a message of a data slot, or of the start of the server. It answers where a shard is even
    /// once the server closes: the data slot refuses the call then, as it does for any shard. No data
    /// slot waits for this one as it handles a message.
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
                may_assign,
                reply,
            }) => {
                let mut routes = self.routes.borrow_mut();
                let slot = match may_assign {
                    true => Some(routes.assign(shard)),
                    false => routes.get(shard),
                };
                let _ = reply.send(slot);
            }
            ToCtl::Left(Left { shard }) => self.routes.borrow_mut().discount(shard),
            ToCtl::Lead(Lead { shards, reply }) => {
                let _ = reply.send(lead_initial_shards(self, shards, mail).await);
            }
        }
    }
}
