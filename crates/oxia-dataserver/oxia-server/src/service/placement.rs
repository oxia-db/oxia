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

//! How grpc-compio finds the slot of a call
//! ([routing](../../../../../docs/rust/3-routing.md) §3): from the shard that the call
//! names, which this slot runs, or else the one that the ctl slot says, which
//! the slot remembers until the shard is deleted.
//!
//! The table of the [`ShardMethod`]s says where a call to each names its shard,
//! which the slot that accepts it finds before anything decodes the call. A call
//! that names no shard stays on that slot, and so does one that names none though
//! its method needs it: its handler refuses it.

use std::pin::Pin;

use buffa::DecodeError;
use buffa::encoding::{Tag, WireType, check_wire_type, skip_field};
use buffa::types::decode_int64;
use grpc_compio::routing::{Lookup, Placement, Route, RouteKey, RouteRequest, SlotId};
use grpc_compio::server::SlotContext;
use http::HeaderMap;
use oxia_dsapi::headers::{METADATA_INSTANCE_ID, METADATA_SHARD_ID, read_header_int64};
use oxia_dscp::slots::Data;
use oxia_dsdp::rpc::rpc_provider::ReplicationRpc;
use oxia_dsdp::slots::DataSlot;
use roble::Fs;

/// Routes a call to its shard, from its headers or from its message.
#[must_use]
pub(crate) fn route_call(request: &RouteRequest<'_>) -> Route {
    let Some(method) = find_method(request.path()) else {
        return Route::Here;
    };
    if method.shard != ShardIn::Header && request.message().is_none() {
        // A client that names the shard in the headers saves the read. The
        // shard of the message counts, once the handler reads it
        return read_shard_header(request).map_or(Route::ReadMessage, route_to_shard);
    }
    // The client sent none: it isn't an empty one, which may be for shard 0
    if request.message_missing() {
        return Route::Here;
    }
    let headers = request.metadata().as_ref();
    let shard = method.find_shard(headers, request.message().unwrap_or_default());
    shard.map_or(Route::Here, route_to_shard)
}

fn route_to_shard(shard: i64) -> Route {
    Route::Key(RouteKey::from(shard.cast_unsigned()))
}

fn read_shard_header(request: &RouteRequest<'_>) -> Option<i64> {
    let value = request.metadata().get(METADATA_SHARD_ID)?;
    value.to_str().ok()?.parse().ok()
}

/// The slot of each shard, for grpc-compio, as the slot of the context finds
/// it.
#[derive(Debug, Clone)]
pub(crate) struct Placed<C>(pub(crate) C);

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Placement for Placed<SlotContext<Data<F, R>>> {
    fn lookup(&self, key: RouteKey) -> Lookup {
        let (slot, shard) = (self.0.local(), key.get().cast_signed());
        if slot.director().get(shard).is_some() {
            return Lookup::Slot(self.0.id());
        }
        slot.recall_slot(shard).map_or(Lookup::Miss, Lookup::Slot)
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
        let slot_ctx = self.0.clone();
        Box::pin(async move { DataSlot::find_slot(&slot_ctx, shard, opens, instance_id).await })
    }
}

/// Where the shard of a call to a method is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ShardIn {
    /// In an `int64` field of the request message.
    Field {
        /// The number of the field.
        number: u32,
        /// Whether the field is `optional`, which tells a call that leaves
        /// it out, and is refused, from one for shard 0.
        optional: bool,
    },
    /// In the `shard-id` header of the stream.
    Header,
}

/// A method that is for one shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ShardMethod {
    /// The full name of its service, as `io.oxia.proto.v1.OxiaClient`.
    pub(super) service: &'static str,
    /// Its name, as `Write`.
    pub(super) name: &'static str,
    /// Where the shard of a call to it is.
    pub(super) shard: ShardIn,
    /// Whether a call to it opens the shard, if no core runs it.
    pub(super) opens: bool,
}

impl ShardMethod {
    /// The shard of a call to the method, or None if the call doesn't say, and
    /// its handler refuses it: from the call's `headers`, or from the
    /// `message` of its request.
    pub(super) fn find_shard(&self, headers: &HeaderMap, message: &[u8]) -> Option<i64> {
        match self.shard {
            ShardIn::Header => read_header_int64(headers, METADATA_SHARD_ID).ok(),
            ShardIn::Field { number, optional } => match read_int64_field(message, number) {
                Ok(None) if !optional => Some(0),
                Ok(shard) => shard,
                Err(_) => None,
            },
        }
    }
}

/// The method of a shard that a call names with `path`, if it is one.
pub(super) fn find_method(path: &str) -> Option<ShardMethod> {
    let (service, name) = path.strip_prefix('/')?.rsplit_once('/')?;
    // The clients that know `OxiaClient` by its former name
    let service = match service {
        "io.streamnative.oxia.proto.OxiaClient" => CLIENT,
        service => service,
    };
    let mut methods = METHODS.iter();
    let method = methods.find(|method| (method.0, method.1) == (service, name));
    method.map(|&(service, name, shard, opens)| ShardMethod {
        service,
        name,
        shard,
        opens,
    })
}

/// The value of the `int64` field `number` of `message`, or None if the
/// message leaves it out.
///
/// The fields of the message are read as its decode reads them, with buffa's
/// own functions, but for the content of the others, which are skipped: it
/// takes the last value of the field, as the decode does, from a message that
/// has it more than once.
fn read_int64_field(mut message: &[u8], number: u32) -> Result<Option<i64>, DecodeError> {
    let mut value = None;
    while !message.is_empty() {
        let tag = Tag::decode(&mut message)?;
        if tag.field_number() == number {
            check_wire_type(tag, WireType::Varint)?;
            value = Some(decode_int64(&mut message)?);
        } else {
            skip_field(tag, &mut message)?;
        }
    }
    Ok(value)
}

const CLIENT: &str = "io.oxia.proto.v1.OxiaClient";
const COORDINATION: &str = "replication.OxiaCoordination";
const REPLICATION: &str = "replication.OxiaLogReplication";

const OPTIONAL_FIELD_1: ShardIn = ShardIn::Field {
    number: 1,
    optional: true,
};
const FIELD_1: ShardIn = ShardIn::Field {
    number: 1,
    optional: false,
};
const FIELD_2: ShardIn = ShardIn::Field {
    number: 2,
    optional: false,
};

/// The fields of each [`ShardMethod`], in their order.
static METHODS: [(&str, &str, ShardIn, bool); 20] = [
    (CLIENT, "Write", OPTIONAL_FIELD_1, false),
    (CLIENT, "WriteStream", ShardIn::Header, false),
    (CLIENT, "Read", OPTIONAL_FIELD_1, false),
    (CLIENT, "List", OPTIONAL_FIELD_1, false),
    (CLIENT, "RangeScan", OPTIONAL_FIELD_1, false),
    (CLIENT, "GetSequenceUpdates", FIELD_1, false),
    (CLIENT, "GetNotifications", FIELD_1, false),
    (CLIENT, "CreateSession", FIELD_1, false),
    (CLIENT, "KeepAlive", FIELD_1, false),
    (CLIENT, "CloseSession", FIELD_1, false),
    (COORDINATION, "NewTerm", FIELD_2, true),
    (COORDINATION, "BecomeLeader", FIELD_2, true),
    (COORDINATION, "DeleteShard", FIELD_2, true),
    (COORDINATION, "AddFollower", FIELD_2, false),
    (COORDINATION, "RemoveObserver", FIELD_2, false),
    (COORDINATION, "FreezeShard", FIELD_2, false),
    (COORDINATION, "GetStatus", FIELD_1, false),
    (REPLICATION, "Truncate", FIELD_2, true),
    (REPLICATION, "Replicate", ShardIn::Header, true),
    (REPLICATION, "SendSnapshot", ShardIn::Header, true),
];

#[cfg(test)]
#[path = "../test/service/placement.rs"]
mod tests;
