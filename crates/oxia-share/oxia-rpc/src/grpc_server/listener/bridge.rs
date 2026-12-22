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

use std::fmt;

use grpc_compio::routing::{Lookup, Placement, Route, RouteKey, RouteRequest, Slot};
use grpc_compio::server::Bridge;
use grpc_compio::transport::Server;

/// One end of a bridge between two servers of a process (grpc-compio's
/// [`Bridge`]): the calls of some methods that one server accepts cross,
/// unread and with no network hop, to the other server, which serves them as
/// calls of its own. Every other call runs where it arrived.
#[derive(Clone)]
pub struct BridgeEnd {
    slot: Slot,
    bridge: Bridge,
    /// Whether the call of a path crosses: `None` at the end that serves the
    /// calls that cross.
    crosses: Option<fn(&str) -> bool>,
}

impl BridgeEnd {
    /// The end, served as `slot`, whose calls cross `bridge` when `crosses`
    /// accepts their path (`/service/method`).
    #[must_use]
    pub fn crossing(slot: Slot, bridge: Bridge, crosses: fn(&str) -> bool) -> Self {
        BridgeEnd {
            slot,
            bridge,
            crosses: Some(crosses),
        }
    }

    /// The end, served as `slot`, that serves the calls that cross `bridge`.
    #[must_use]
    pub fn serving(slot: Slot, bridge: Bridge) -> Self {
        BridgeEnd {
            slot,
            bridge,
            crosses: None,
        }
    }

    pub(super) fn join(self, server: Server) -> Server {
        let server = server.slot(&self.slot).bridge(&self.bridge);
        match self.crosses {
            Some(crosses) => server.route_by(NoKeys, move |request: &RouteRequest<'_>| {
                if crosses(request.path()) {
                    Route::Bridge
                } else {
                    Route::Here
                }
            }),
            None => server,
        }
    }
}

impl fmt::Debug for BridgeEnd {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BridgeEnd")
            .field("slot", &self.slot.id())
            .field("crossing", &self.crosses.is_some())
            .finish_non_exhaustive()
    }
}

#[derive(Clone)]
struct NoKeys;

impl Placement for NoKeys {
    fn lookup(&self, _: RouteKey) -> Lookup {
        Lookup::Here
    }
}

#[cfg(test)]
#[path = "../../test/grpc_server/listener/bridge.rs"]
mod tests;
