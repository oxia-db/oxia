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
//! The calls that a data server serves on the slot of their shard
//! How grpc-compio finds the slot of a call: the router gives the shard of the
//! call, from its headers or from its message, and [`Placed`] the slot of the
//! shard: this one if it runs it, and else the one that the ctl slot
//! names. The slot remembers no answer: it asks again for the next call.
//!
//! A call that the slot can answer without its shard stays on it, one that it
//! refuses too: its service checks the call again, and refuses it in Go's
//! order.

use std::pin::Pin;

use grpc_compio::routing::{Lookup, Placement, Route, RouteKey, RouteRequest, SlotId};
use grpc_compio::server::SlotContext;
use http::HeaderMap;
use oxia_dscp::slots::Data;
use oxia_dsdp::rpc::rpc_provider::ReplicationRpc;
use oxia_dsdp::slots::{DataSlot, SlotStatus};
use oxia_rpc::grpc::{METADATA_INSTANCE_ID, METADATA_SHARD_ID};
use oxia_stream::method::{self, Method, Port, ShardIn};
use oxia_stream::{metadata, method::Lookup as ShardLookup};
use roble::Fs;

use super::{Route as Target, route_internal, route_public};

/// The key of a call whose shard can't be told, on a slot that doesn't know
/// yet which instance the server is bound to: it asks the ctl slot, and
/// refuses the call by what it hears.
const NO_SHARD: i64 = i64::MIN;

fn route_to_shard(shard: i64) -> Route {
    Route::Key(RouteKey::from(shard.cast_unsigned()))
}

/// Routes a call of the public port, with the authorities of the slot's
/// assignments if `validate` is on.
pub(crate) fn route_public_call<F: Fs + 'static, R: ReplicationRpc + 'static>(
    slot: &Data<F, R>,
    validate: bool,
    request: &RouteRequest<'_>,
) -> Route {
    let Ok(method) = method::find(Port::Public, request.path()) else {
        return Route::Here;
    };
    let message = match read_first_message(method, request) {
        Ok(message) => message,
        Err(route) => return route,
    };
    let metadata = copy_shard_headers(method, request);
    let route = route_public(
        method,
        &metadata,
        message,
        request.authority(),
        slot.assignments(),
        validate,
    );
    match route {
        Ok(Target::Shard { shard, .. }) => route_to_shard(shard),
        Ok(Target::NoShard) | Err(_) => Route::Here,
    }
}

/// Routes a call of the internal port: those for the whole server cross to
/// the ctl slot.
pub(crate) fn route_internal_call<F: Fs + 'static, R: ReplicationRpc + 'static>(
    slot: &Data<F, R>,
    request: &RouteRequest<'_>,
) -> Route {
    let Ok(method) = method::find(Port::Internal, request.path()) else {
        return Route::Here;
    };
    if method.shard == ShardIn::None {
        return match method.service {
            method::HEALTH_SERVICE => Route::Here,
            // The ctl slot closes too: the service refuses the call
            _ if slot.status() == SlotStatus::Closing => Route::Here,
            _ => Route::Bridge,
        };
    }
    let message = match read_first_message(method, request) {
        Ok(message) => message,
        Err(route) => return route,
    };
    let metadata = request.metadata().clone().into_headers();
    match route_internal(method, &metadata, message, slot.instance_id()) {
        Ok(Target::Shard { shard, .. }) => route_to_shard(shard),
        // The ctl slot knows which instance the server is bound to
        _ if slot.status() == SlotStatus::Pending => {
            let named = read_instance_id(request);
            match route_internal(method, &metadata, message, named) {
                Ok(Target::Shard { shard, .. }) => route_to_shard(shard),
                _ => route_to_shard(NO_SHARD),
            }
        }
        Ok(Target::NoShard) | Err(_) => Route::Here,
    }
}

/// The message of the request of a call to `method`, which its shard is in,
/// or None when its headers name the shard. `Err` with how the call goes on
/// before the message is read, or without one.
fn read_first_message<'a>(
    method: &Method,
    request: &RouteRequest<'a>,
) -> Result<Option<&'a [u8]>, Route> {
    if !matches!(method.shard, ShardIn::Field { .. }) {
        return Ok(None);
    }
    // A client that names the shard in the headers saves the read. The shard
    // of the message counts, once the service reads it
    if request.message().is_none()
        && let Some(shard) = read_shard_header(request)
    {
        return Err(route_to_shard(shard));
    }
    if request.message_missing() {
        return Err(Route::Here);
    }
    request.message().map(Some).ok_or(Route::ReadMessage)
}

fn read_shard_header(request: &RouteRequest<'_>) -> Option<i64> {
    let value = request.metadata().get(METADATA_SHARD_ID)?;
    value.to_str().ok()?.parse().ok()
}

/// The headers of a call to `method`, if its shard is there: a copy.
fn copy_shard_headers(method: &Method, request: &RouteRequest<'_>) -> HeaderMap {
    match method.shard {
        ShardIn::Header => request.metadata().clone().into_headers(),
        ShardIn::None | ShardIn::Field { .. } => HeaderMap::new(),
    }
}

/// The instance that a call names.
fn read_instance_id<'a>(request: &RouteRequest<'a>) -> Option<&'a str> {
    request.metadata().get(METADATA_INSTANCE_ID)?.to_str().ok()
}

/// The slot of each shard, for grpc-compio.
pub(crate) struct Placed<F: Fs + 'static, R: ReplicationRpc + 'static> {
    slot_ctx: SlotContext<Data<F, R>>,
    port: Port,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Placed<F, R> {
    /// The slots of the shards, as this slot finds them for the calls of `port`.
    pub(crate) fn new(slot_ctx: SlotContext<Data<F, R>>, port: Port) -> Self {
        Placed { slot_ctx, port }
    }

    /// Whether the call of `request` may open its shard: its method does, and
    /// its headers are those of a call that the shard takes.
    fn may_open(&self, request: &RouteRequest<'_>) -> bool {
        let Ok(method) = method::find(self.port, request.path()) else {
            return false;
        };
        if method.lookup != ShardLookup::Open {
            return false;
        }
        let headers = request.metadata().clone().into_headers();
        // The ctl slot checks that the instance is the server's
        let named = read_instance_id(request);
        match method.shard {
            ShardIn::Header => route_internal(method, &headers, None, named).is_ok(),
            ShardIn::Field { .. } => metadata::read_header(&headers, METADATA_INSTANCE_ID).is_ok(),
            ShardIn::None => false,
        }
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Clone for Placed<F, R> {
    fn clone(&self) -> Self {
        Placed {
            slot_ctx: self.slot_ctx.clone(),
            port: self.port,
        }
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Placement for Placed<F, R> {
    fn lookup(&self, key: RouteKey) -> Lookup {
        let slot = self.slot_ctx.local();
        if slot.status() == SlotStatus::Closing {
            // The service refuses the call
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
        let may_open = shard != NO_SHARD && self.may_open(request);
        let instance_id = may_open.then(|| read_instance_id(request).map(str::to_owned));
        let slot_ctx = self.slot_ctx.clone();
        Box::pin(async move {
            let instance_id = instance_id.flatten();
            DataSlot::find_slot(&slot_ctx, shard, may_open, instance_id).await
        })
    }
}
