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

use std::rc::Rc;

use buffa::Message;
use bytes::Bytes;
use http::HeaderMap;
use oxia_dsdp::controller::shards_director::tests::{NAMESPACE, simulate};
use oxia_error::ProtocolError;
use oxia_proto::replication::NewTermRequest;
use oxia_stream::method::{Port, find};
use oxia_stream::stream::{CoreId, Letter, Open, Streams, ToCaller};

use super::*;
use crate::router::inbox::inbox;

#[test]
fn test_shard_director_open_routes_each_port_to_its_server() {
    simulate(async |env| {
        let sd = env.shard(1);
        let (sender, _inbox) = inbox::<Letter>();
        let streams = Streams::new(CoreId(0), vec![sender]);
        let call = |path: &str, port: Port, request: Vec<u8>| {
            let head = Open {
                method: find(port, path).unwrap(),
                shard: 1,
                term: None,
                metadata: HeaderMap::new(),
                deadline: None,
            };
            let (caller, end) = streams.open_here(head, Some(Bytes::from(request)));
            Shard::open(Rc::clone(&sd), end);
            caller
        };
        let caller = call(
            "/replication.OxiaCoordination/NewTerm",
            Port::Internal,
            NewTermRequest {
                namespace: NAMESPACE.into(),
                shard: 1,
                term: 1,
                ..NewTermRequest::default()
            }
            .encode_to_vec(),
        );
        assert!(matches!(caller.next().await, ToCaller::Message(_)));
        let ToCaller::Close(status) = caller.next().await else {
            panic!("the call got a second response")
        };
        assert_eq!(status.code(), oxia_error::Code::Ok, "{status}");

        let caller = call(
            "/io.streamnative.oxia.proto.OxiaClient/Write",
            Port::Public,
            Vec::new(),
        );
        let ToCaller::Close(status) = caller.next().await else {
            panic!("the call got a response")
        };
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NodeIsNotLeader),
            "{status}"
        );
        sd.close_controller().await;
    });
}
