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

//! Where each method has its shard, and the route of a call to it.
//!
//! The table of the [`ShardMethod`]s says where a call to each names its shard,
//! which the slot that accepts it finds before anything decodes the call. A call
//! that names no shard stays on that slot, and so does one that names none though
//! its method needs it: its handler refuses it.

use buffa::DecodeError;
use buffa::encoding::{Tag, WireType, check_wire_type, skip_field};
use buffa::types::decode_int64;
use grpc_compio::routing::{Route, RouteKey, RouteRequest};
use http::HeaderMap;
use oxia_rpc::headers::{METADATA_SHARD_ID, read_header_int64};

/// Routes a call of the internal port: one for the whole server to the ctl slot, across the bridge
/// of the port, and any other as [`route_call`].
#[must_use]
pub(crate) fn route_internal_call(request: &RouteRequest<'_>) -> Route {
    if SERVER_METHODS.contains(&request.path()) {
        return Route::Bridge;
    }
    route_call(request)
}

/// Routes a call to its shard, from its headers or from its message.
#[must_use]
pub(crate) fn route_call(request: &RouteRequest<'_>) -> Route {
    let Some(method) = find_method(request.path()) else {
        return Route::Here;
    };
    if method.shard != ShardIn::Header && request.message().is_none() {
        // A client that names the shard in the headers saves the read. The
        // shard of the message counts, once the handler reads it
        let shard = read_header_int64(request.metadata().as_ref(), METADATA_SHARD_ID);
        return shard.map_or(Route::ReadMessage, route_to_shard);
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

/// Where the shard of a call to a method is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ShardIn {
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
pub(crate) struct ShardMethod {
    /// The full name of its service, as `io.oxia.proto.v1.OxiaClient`.
    pub(crate) service: &'static str,
    /// Its name, as `Write`.
    pub(crate) name: &'static str,
    /// Where the shard of a call to it is.
    pub(crate) shard: ShardIn,
    /// Whether a call to it opens the shard, if no slot runs it.
    pub(crate) opens: bool,
}

impl ShardMethod {
    /// The shard of a call to the method, or None if the call doesn't say, and
    /// its handler refuses it: from the call's `headers`, or from the
    /// `message` of its request.
    pub(crate) fn find_shard(&self, headers: &HeaderMap, message: &[u8]) -> Option<i64> {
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
pub(crate) fn find_method(path: &str) -> Option<ShardMethod> {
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

/// Whether a call to the method that `path` names opens its shard, if no slot runs it.
pub(crate) fn opens_shard(path: &str) -> bool {
    find_method(path).is_some_and(|method| method.opens)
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

/// The paths of the methods for the whole server.
const SERVER_METHODS: [&str; 3] = [
    "/replication.OxiaCoordination/Handshake",
    "/replication.OxiaCoordination/PushShardAssignments",
    "/replication.OxiaCoordination/GetInfo",
];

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
#[path = "../test/grpc/method.rs"]
mod tests;
