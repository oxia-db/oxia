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
//! this slot runs, or else the one that the ctl slot says, which the slot remembers: a shard
//! never changes its slot.

use std::pin::Pin;

use grpc_compio::routing::{Lookup, Placement, RouteKey, RouteRequest, SlotId};
use grpc_compio::server::SlotContext;
use oxia_rpc::headers::METADATA_INSTANCE_ID;
use oxia_shard::ShardDirector;

use crate::DataSlot;

#[cfg(test)]
#[path = "../test/route/placement.rs"]
mod tests;

/// Which slot has each shard, for grpc-compio, as the data slot of the context knows it, or hears it
/// from the ctl slot.
#[derive(Debug, Clone)]
pub(crate) struct ShardPlacement<C>(pub(crate) C);

impl<D: ShardDirector + 'static> Placement for ShardPlacement<SlotContext<DataSlot<D>>> {
    fn lookup(&self, key: RouteKey) -> Lookup {
        let slot = DataSlot::recall_slot(&self.0, key.get().cast_signed());
        slot.map_or(Lookup::Miss, Lookup::Slot)
    }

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
        let is_own = instance_id.is_some() && instance_id == self.0.local().instance_id();
        let may_assign = is_own && may_assign_shard(request.path());
        let slot_ctx = self.0.clone();
        Box::pin(async move { DataSlot::find_or_assign_slot(&slot_ctx, shard, may_assign).await })
    }
}

/// Whether a call to the method of `path`, of the server's own instance, may have the ctl slot assign
/// the shard that it names to a slot, if none has it yet, and that slot make it.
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
