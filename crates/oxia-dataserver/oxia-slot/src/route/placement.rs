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

//! How grpc-compio finds the slot of a call: from the shard that the call names, which
//! this slot runs, or else the one that the ctl slot says, which the placement remembers: a
//! shard never changes its slot.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::pin::Pin;
use std::rc::Rc;

use grpc_compio::routing::{Lookup, Placement, RouteKey, RouteRequest, SlotId};
use grpc_compio::server::SlotContext;
use oxia_rpc::headers::METADATA_INSTANCE_ID;
use oxia_shard::ShardDirector;
use tokio::sync::oneshot;

use crate::admission::ServerInstance;
use crate::ctl::{CTL_SLOT, FindOrAssign};
use crate::{DataSlot, ToCtl};

#[cfg(test)]
#[path = "../test/route/placement.rs"]
mod tests;

/// Which slot has each shard, for grpc-compio, as the port of a data slot knows it, or hears it from
/// the ctl slot.
#[derive(Debug, Clone)]
pub(crate) struct ShardPlacement<C> {
    slot_ctx: C,
    /// Which slot has each shard that isn't here, as the ctl slot said, which saves the calls for it a
    /// question. A shard never changes its slot, so this only grows, by a few bytes for each.
    known_slots: Rc<RefCell<BTreeMap<i64, SlotId>>>,
}

impl<C> ShardPlacement<C> {
    /// The placement of the calls of one port of the slot of `slot_ctx`.
    pub(crate) fn new(slot_ctx: C) -> Self {
        ShardPlacement {
            slot_ctx,
            known_slots: Rc::default(),
        }
    }
}

impl<D: ShardDirector + 'static> Placement for ShardPlacement<SlotContext<DataSlot<D>>> {
    fn lookup(&self, key: RouteKey) -> Lookup {
        let shard = key.get().cast_signed();
        if self.slot_ctx.local().director.get(shard, None).is_ok() {
            return Lookup::Slot(self.slot_ctx.id());
        }
        let known = self.known_slots.borrow().get(&shard).copied();
        known.map_or(Lookup::Miss, Lookup::Slot)
    }

    /// Asks the ctl slot. For a call that may have the shard assigned, it is assigned to a slot if none
    /// has it. The call then makes it there, with the namespace that it names: until it has, the next
    /// calls ask again. No other call makes a shard, though the server lets it in: one that found no slot
    /// before the server was bound to its instance runs on any.
    ///
    /// None if no slot has the shard, or if nothing can say, as the ctl slot has stopped: this slot then
    /// refuses the call.
    fn resolve(
        &self,
        key: RouteKey,
        request: &RouteRequest<'_>,
    ) -> Pin<Box<dyn Future<Output = Option<SlotId>>>> {
        let shard = key.get().cast_signed();
        let instance_id = request.metadata().get(METADATA_INSTANCE_ID);
        let instance_id = instance_id.and_then(|id| id.to_str().ok());
        // A server that is bound to none, as one that has initial shards, isn't that of a call that
        // names none
        let is_own = instance_id.is_some() && instance_id == self.slot_ctx.instance_id();
        let may_assign = is_own && may_assign_shard(request.path());
        let (slot_ctx, known_slots) = (self.slot_ctx.clone(), Rc::clone(&self.known_slots));
        Box::pin(async move {
            let (reply, found) = oneshot::channel();
            let find = ToCtl::FindOrAssign(FindOrAssign {
                shard,
                may_assign,
                reply,
            });
            // Fails, as the answer then does, if the ctl slot has stopped, which it does after the data
            // slots, or as it panics, which ends the server
            let _ = slot_ctx.bridge().mailbox(CTL_SLOT).mail(find).await;
            let slot = found.await.ok().flatten()?;
            if slot != slot_ctx.id() {
                known_slots.borrow_mut().insert(shard, slot);
            } else if may_assign {
                slot_ctx.local().director.assign(shard);
            }
            Some(slot)
        })
    }
}

/// Whether a call to the method of `path`, of the server's own instance, may have the ctl slot assign
/// the shard that it names to a slot, if none has it yet. The call then makes it there.
///
/// Only some of a cluster's own: a client with a wrong shard, or an old one, must not make the server
/// create it. `DeleteShard` may, as the files of the shard may still be on the disk after a restart, and
/// it has to be opened to delete them.
fn may_assign_shard(path: &str) -> bool {
    matches!(
        path,
        "/replication.OxiaCoordination/NewTerm"
            | "/replication.OxiaCoordination/BecomeLeader"
            | "/replication.OxiaCoordination/DeleteShard"
            | "/replication.OxiaLogReplication/Truncate"
            | "/replication.OxiaLogReplication/Replicate"
            | "/replication.OxiaLogReplication/SendSnapshot"
    )
}
