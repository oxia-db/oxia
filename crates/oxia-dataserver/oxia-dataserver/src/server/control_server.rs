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

use std::cell::OnceCell;
use std::net::TcpListener;
use std::rc::Rc;

use grpc_compio::routing::Slot;
use grpc_compio::server::Bridge;
use oxia_auth::SendProvider;
use oxia_rpc::grpc_server::{BridgeEnd, GrpcServer};
use oxia_rt::Runtime;
use tokio::sync::watch;

use crate::router::inbox::Sender;
use crate::router::no_shard::CoordinatorRequest;
use crate::router::service::ControlRouter;

use super::core_task::shared;

/// The server of the calls of the coordinator for no shard, which cross to
/// the control thread from the core that accepted them.
pub(super) struct ControlServer {
    pub(super) server: GrpcServer,
    /// Ends the streams of the assignments once dropped.
    pub(super) closing: Option<watch::Sender<()>>,
}

/// The socket of the server of the control thread, on the loopback's port 0:
/// no client connects to it, as the calls cross to it from the cores.
pub(super) struct ControlPort {
    pub(super) socket: TcpListener,
    /// The authentication of the internal port, which the calls that cross
    /// keep.
    pub(super) auth: Option<SendProvider>,
}

/// The address of the server of the control thread: the calls cross to it,
/// and no client connects to it.
pub(super) const CONTROL_ADDRESS: &str = "127.0.0.1:0";

/// The server of the calls that cross to the control thread, on `port`, and the
/// bridge that they cross: its slot is the only one of its group, apart from the
/// slots of the cores.
pub(super) fn control_server(
    runtime: &Runtime,
    port: ControlPort,
    coordinator: Sender<CoordinatorRequest>,
    instance_id: &Rc<OnceCell<String>>,
) -> (Bridge, ControlServer) {
    let bridge = Bridge::new().label("internal-to-control");
    let slot = Slot::group(1).next().expect("checked: a group of one slot");
    let (closing, closed) = watch::channel(());
    let router = Rc::new(ControlRouter::new(
        coordinator,
        Rc::clone(instance_id),
        closed,
    ));
    let auth = port.auth.map(shared);
    let end = Some(BridgeEnd::serving(slot, bridge.clone()));
    let server =
        GrpcServer::serve_bridged(runtime, "control", port.socket, router, None, auth, end);
    let closing = Some(closing);
    (bridge, ControlServer { server, closing })
}
