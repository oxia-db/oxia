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
//! this slot runs, or else the one that the ctl slot says, which the slot remembers until
//! the shard is deleted.

use std::pin::Pin;

use grpc_compio::routing::{Lookup, Placement, RouteKey, RouteRequest, SlotId};
use grpc_compio::server::SlotContext;
use oxia_rpc::headers::METADATA_INSTANCE_ID;
use oxia_shard::ShardDirector;

use crate::slot::DataSlot;

/// Which slot has each shard, for grpc-compio, as the data slot of the context knows it, or hears it
/// from the ctl slot.
#[derive(Debug, Clone)]
pub(crate) struct ShardPlacement<C> {
    slot_ctx: C,
    /// Whether a call to the method of this path opens its shard, if no slot has it.
    opens_shard: fn(&str) -> bool,
}

impl<C> ShardPlacement<C> {
    /// The placement of the shards as the slot of `slot_ctx` knows it, where `opens_shard` says of
    /// the path of a call whether it opens its shard: a slot knows no method.
    pub(crate) fn new(slot_ctx: C, opens_shard: fn(&str) -> bool) -> Self {
        ShardPlacement {
            slot_ctx,
            opens_shard,
        }
    }
}

impl<D: ShardDirector + 'static> Placement for ShardPlacement<SlotContext<DataSlot<D>>> {
    fn lookup(&self, key: RouteKey) -> Lookup {
        let slot = DataSlot::recall_slot(&self.slot_ctx, key.get().cast_signed());
        slot.map_or(Lookup::Miss, Lookup::Slot)
    }

    fn resolve(
        &self,
        key: RouteKey,
        request: &RouteRequest<'_>,
    ) -> Pin<Box<dyn Future<Output = Option<SlotId>>>> {
        let shard = key.get().cast_signed();
        // The ctl slot opens a shard for a call of the server's own instance
        // only
        let opens = (self.opens_shard)(request.path());
        let instance_id = opens.then(|| request.metadata().get(METADATA_INSTANCE_ID));
        let instance_id = instance_id.flatten().and_then(|id| id.to_str().ok());
        let instance_id = instance_id.map(str::to_owned);
        let slot_ctx = self.slot_ctx.clone();
        Box::pin(async move {
            DataSlot::find_or_assign_slot(&slot_ctx, shard, opens, instance_id).await
        })
    }
}
