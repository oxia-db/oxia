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

//! The route of a call: to the slot of its shard, across the bridge to the ctl slot, or none.
//!
//! A call that names no shard stays on the slot that accepts it, and so does one
//! that names none though its method needs it: its handler refuses it.

use grpc_compio::routing::{Route, RouteKey, RouteRequest};
use oxia_rpc::headers::{METADATA_SHARD_ID, read_header_int64};

use super::method::{ShardIn, find_method};

/// The paths of the methods for the whole server.
const SERVER_METHODS: [&str; 3] = [
    "/replication.OxiaCoordination/Handshake",
    "/replication.OxiaCoordination/PushShardAssignments",
    "/replication.OxiaCoordination/GetInfo",
];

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

#[cfg(test)]
#[path = "../../test/slot/route/route.rs"]
mod tests;
