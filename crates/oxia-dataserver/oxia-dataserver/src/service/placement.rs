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

//! How grpc-compio finds the slot of a call: from the shard that the call
//! names, which this slot runs, or else the one that the ctl slot says. The
//! slot remembers no answer: it asks again for the next call.
//!
//! A call that names no shard stays on the slot that accepted it, and so does
//! one that names none though its method needs it: its handler refuses it.

use std::pin::Pin;

use grpc_compio::routing::{Lookup, Placement, Route, RouteKey, RouteRequest, SlotId};
use grpc_compio::server::SlotContext;
use oxia_dsapi::headers::{METADATA_INSTANCE_ID, METADATA_SHARD_ID};
use oxia_dsapi::messages::SlotStatus;
use oxia_dsapi::method::{ShardIn, find_method};
use oxia_dscp::slots::Data;
use oxia_dsdp::rpc::rpc_provider::ReplicationRpc;
use oxia_dsdp::slots::DataSlot;
use roble::Fs;

/// Routes a call to its shard, from its headers or from its message.
pub(crate) fn route_call(request: &RouteRequest<'_>) -> Route {
    let Some(method) = find_method(request.path()) else {
        return Route::Here;
    };
    if method.shard != ShardIn::Header && request.message().is_none() {
        // A client that names the shard in the headers saves the read. The
        // shard of the message counts, once the handler reads it
        if let Some(shard) = read_shard_header(request) {
            return route_to_shard(shard);
        }
        if !request.message_missing() {
            return Route::ReadMessage;
        }
    }
    let headers = request.metadata().clone().into_headers();
    let shard = method.find_shard(&headers, request.message().unwrap_or_default());
    shard.map_or(Route::Here, route_to_shard)
}

fn route_to_shard(shard: i64) -> Route {
    Route::Key(RouteKey::from(shard.cast_unsigned()))
}

fn read_shard_header(request: &RouteRequest<'_>) -> Option<i64> {
    let value = request.metadata().get(METADATA_SHARD_ID)?;
    value.to_str().ok()?.parse().ok()
}

/// The slot of each shard, for grpc-compio.
pub(crate) struct Placed<F: Fs + 'static, R: ReplicationRpc + 'static> {
    slot_ctx: SlotContext<Data<F, R>>,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Placed<F, R> {
    /// The slots of the shards, as the slot of `slot_ctx` finds them.
    pub(crate) fn new(slot_ctx: SlotContext<Data<F, R>>) -> Self {
        Placed { slot_ctx }
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Clone for Placed<F, R> {
    fn clone(&self) -> Self {
        Placed::new(self.slot_ctx.clone())
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Placement for Placed<F, R> {
    fn lookup(&self, key: RouteKey) -> Lookup {
        let slot = self.slot_ctx.local();
        if slot.status() == SlotStatus::Closing {
            // The handler refuses the call
            return Lookup::Here;
        }
        match slot.director().get(key.get().cast_signed()) {
            Some(_) => Lookup::Slot(self.slot_ctx.id()),
            None => Lookup::Miss,
        }
    }

    fn resolve(
        &self,
        key: RouteKey,
        request: &RouteRequest<'_>,
    ) -> Pin<Box<dyn Future<Output = Option<SlotId>>>> {
        let shard = key.get().cast_signed();
        // The ctl slot opens a shard for a call of the server's own instance
        // only
        let opens = find_method(request.path()).is_some_and(|method| method.opens);
        let instance_id = opens.then(|| request.metadata().get(METADATA_INSTANCE_ID));
        let instance_id = instance_id.flatten().and_then(|id| id.to_str().ok());
        let instance_id = instance_id.map(str::to_owned);
        let slot_ctx = self.slot_ctx.clone();
        Box::pin(async move { DataSlot::find_slot(&slot_ctx, shard, opens, instance_id).await })
    }
}
