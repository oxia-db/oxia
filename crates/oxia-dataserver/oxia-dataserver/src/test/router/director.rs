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
use oxia_dsdp::controller::shard_director::tests::{NAMESPACE, Sd, simulate};
use oxia_error::ProtocolError;
use oxia_proto::replication::{DeleteShardRequest, NewTermRequest};
use oxia_stream::method::{Port, find};
use oxia_stream::stream::{CallerEnd, CoreId, Letter, Open, Streams, ToCaller};

use super::*;
use crate::router::inbox::inbox;
use crate::router::shards::Shards;
use crate::router::table::{ToControl, Update};

#[test]
fn test_shard_controller_open_routes_each_port_to_its_server() {
    simulate(async |env| {
        let sd = env.shard(1);
        let (sender, _inbox) = inbox::<Letter>();
        let streams = Streams::new(CoreId(0), vec![sender]);
        let call = |path, port, request| open(&streams, &sd, port, path, request);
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
            "/io.oxia.proto.v1.OxiaClient/Write",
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

/// Each method of the internal port for a shard has its handler: here each
/// refuses a request that doesn't decode, or a stream without its headers. The
/// router answers the others itself.
#[test]
fn test_shard_controller_open_serves_the_methods_for_a_shard() {
    simulate(async |env| {
        let sd = env.shard(1);
        let (sender, _inbox) = inbox::<Letter>();
        let streams = Streams::new(CoreId(0), vec![sender]);
        let cases = [
            ("/replication.OxiaCoordination/NewTerm", Code::Internal),
            ("/replication.OxiaCoordination/BecomeLeader", Code::Internal),
            ("/replication.OxiaCoordination/DeleteShard", Code::Internal),
            ("/replication.OxiaCoordination/AddFollower", Code::Internal),
            (
                "/replication.OxiaCoordination/RemoveObserver",
                Code::Internal,
            ),
            ("/replication.OxiaCoordination/FreezeShard", Code::Internal),
            ("/replication.OxiaCoordination/GetStatus", Code::Internal),
            ("/replication.OxiaLogReplication/Truncate", Code::Internal),
            ("/replication.OxiaLogReplication/Replicate", Code::Unknown),
            (
                "/replication.OxiaLogReplication/SendSnapshot",
                Code::Unknown,
            ),
            (
                "/replication.OxiaCoordination/Handshake",
                Code::Unimplemented,
            ),
        ];
        for (path, code) in cases {
            let caller = open(&streams, &sd, Port::Internal, path, b"\xff".to_vec());
            let ToCaller::Close(status) = caller.next().await else {
                panic!("{path}: the call got a response")
            };
            assert_eq!(status.code(), code, "{path}: {status}");
        }
        sd.close_controller().await;
    });
}

/// A shard that is deleted leaves the table of its core, and the control
/// thread's.
#[test]
fn test_shard_controller_leaves_the_table_once_deleted() {
    simulate(async |env| {
        let (control, mut control_inbox) = inbox();
        let shards = Shards::new(CoreId(0), control, move |shard, entry| {
            env.director.new_shard(shard, Box::new(entry))
        });
        shards.take(Update::Added {
            shard: 1,
            core: CoreId(0),
        });
        let sd: Rc<Sd> = shards.running(1).unwrap();
        let (sender, _inbox) = inbox::<Letter>();
        let streams = Streams::new(CoreId(0), vec![sender]);
        let request = DeleteShardRequest {
            namespace: NAMESPACE.into(),
            shard: 1,
            term: 1,
            ..DeleteShardRequest::default()
        };
        let path = "/replication.OxiaCoordination/DeleteShard";
        let caller = open(&streams, &sd, Port::Internal, path, request.encode_to_vec());
        assert!(matches!(caller.next().await, ToCaller::Message(_)));
        assert!(shards.running(1).is_none());
        let left = control_inbox.next().await;
        assert!(
            matches!(left, Some(ToControl::Left { shard: 1 })),
            "{left:?}"
        );
    });
}

/// Has `sd` serve a call of `path` of `port` with `request`.
fn open(streams: &Rc<Streams>, sd: &Rc<Sd>, port: Port, path: &str, request: Vec<u8>) -> CallerEnd {
    let head = Open {
        method: find(port, path).unwrap(),
        shard: sd.shard(),
        term: None,
        metadata: HeaderMap::new(),
        deadline: None,
    };
    let (caller, end) = streams.open_here(head, Some(Bytes::from(request)));
    Shard::open(Rc::clone(sd), end);
    caller
}
