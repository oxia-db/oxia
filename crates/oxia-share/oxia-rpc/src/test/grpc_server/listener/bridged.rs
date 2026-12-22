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

use std::net::TcpListener;
use std::rc::Rc;

use grpc_compio::routing::Slot;
use grpc_compio::server::Bridge;
use http::HeaderMap;

use super::fixtures::{Echo, HEAD, call, client, simulate, unary};
use crate::grpc_server::{BridgeEnd, GrpcServer};

/// The calls whose path the crossing end accepts run on the server at the other
/// end, with no client of their own; the others run where they arrived.
#[test]
fn test_serve_bridged_crosses_the_calls_of_its_paths() {
    simulate(|runtime| async move {
        let bridge = Bridge::new();
        let slot = || Slot::group(1).next().unwrap();
        let socket = || TcpListener::bind("127.0.0.1:0").unwrap();
        let (data, control) = (Echo::new(&runtime), Echo::new(&runtime));
        let crossing = BridgeEnd::crossing(slot(), bridge.clone(), |path| path == HEAD);
        let serving = BridgeEnd::serving(slot(), bridge);
        assert!(format!("{crossing:?}").contains("crossing: true"));
        let data_server = GrpcServer::serve_bridged(
            &runtime,
            "data",
            socket(),
            Rc::clone(&data),
            None,
            None,
            Some(crossing),
        );
        let control_server = GrpcServer::serve_bridged(
            &runtime,
            "control",
            socket(),
            Rc::clone(&control),
            None,
            None,
            Some(serving),
        );
        let channel = client(data_server.port());

        assert_eq!(unary(&channel, b"here").await.unwrap(), ["here"]);
        call(&channel, HEAD, HeaderMap::new(), None, b"")
            .await
            .unwrap();

        assert!(data.events().is_empty(), "{:?}", data.events());
        assert_eq!(control.events().len(), 3, "{:?}", control.events());
        data_server.close().await;
        control_server.close().await;
    });
}
