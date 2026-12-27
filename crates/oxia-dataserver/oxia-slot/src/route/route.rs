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

/// The service of the coordinator, for the shards and for the whole server.
pub(super) const COORDINATION: &str = "replication.OxiaCoordination";

/// The service of the health checks.
const HEALTH: &str = "grpc.health.v1.Health";

/// The route of a call to the internal port: across the bridge of the port, to the ctl slot, for one
/// to `OxiaCoordination` that is for no shard, and so for the whole server, and as [`find_route`] for
/// any other. A method of that service that the table of the methods lacks comes to the ctl slot too,
/// which says that it isn't implemented.
#[must_use]
pub(crate) fn find_internal_route(request: &RouteRequest<'_>) -> Route {
    if request.service() == COORDINATION && find_method(request.path()).is_none() {
        return Route::Bridge;
    }
    find_route(request)
}

/// The route of a call to its shard, from its headers or from its message, or of a health check to the
/// ctl slot, across the bridge of the port.
#[must_use]
pub(crate) fn find_route(request: &RouteRequest<'_>) -> Route {
    if request.service() == HEALTH {
        return Route::Bridge;
    }
    let Some(method) = find_method(request.path()) else {
        return Route::Here;
    };
    if method.shard != ShardIn::Header && request.message().is_none() {
        // A client that names the shard in the headers saves the read. The
        // shard of the message counts, once the handler reads it
        let shard = read_header_int64(request.metadata().as_ref(), METADATA_SHARD_ID);
        return shard.map_or(Route::ReadMessage, route_to_shard);
    }
    // TODO: every request for a shard should name it in the `shard-id` header, as the streams do. The
    // clients and the coordinator that exist only name it in the message, so it is read from there,
    // before anything decodes it. Once all of them send the header, the field numbers and that read
    // go. The server takes the header already, from whoever sends it.
    //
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
#[path = "../test/route/route.rs"]
mod tests;
