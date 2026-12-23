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
use std::time::Duration;

use buffa::Message;
use oxia_dsdp::assignment::ShardAssignmentsDispatcher;
use oxia_error::{Code, Status};
use oxia_proto::io::oxia::proto::v1::{
    NamespaceShardsAssignment, ShardAssignment, ShardAssignments, ShardAssignmentsRequest,
};
use oxia_rpc::grpc_server::{Call, GrpcServer, Service};
use oxia_rpc::test_client::{Answer, Client, Response, client_of, expected, start};
use oxia_rt::Runtime;
use oxia_stream::method::{Port, decode_status, find};

use crate::no_shard::serve_public;

pub(super) const GET_SHARD_ASSIGNMENTS: &str = "/io.oxia.proto.v1.OxiaClient/GetShardAssignments";

/// A server of the calls for no shard, over `assignments`.
pub(super) struct Served {
    pub(super) runtime: Runtime,
    pub(super) assignments: Rc<ShardAssignmentsDispatcher>,
    server: GrpcServer,
}

struct NoShard(Rc<ShardAssignmentsDispatcher>);

impl Service for NoShard {
    async fn call(&self, mut call: Call) -> Status {
        let method = find(Port::Public, call.method()).unwrap();
        let message = call.requests.single().await.unwrap();
        let served = serve_public(method, &message, &self.0, call).await;
        served.err().unwrap_or_else(ok)
    }
}

impl Served {
    pub(super) async fn start(runtime: &Runtime) -> Self {
        let assignments = Rc::new(ShardAssignmentsDispatcher::new());
        let service = Rc::new(NoShard(Rc::clone(&assignments)));
        let server = GrpcServer::start(runtime, "test", "127.0.0.1:0", service, None, None);
        Served {
            runtime: runtime.clone(),
            assignments,
            server: server.await.unwrap(),
        }
    }

    pub(super) fn client(&self) -> Client {
        client_of(&self.runtime, self.server.port())
    }

    /// Applies `version`, and lets the streams send it.
    pub(super) async fn push(&self, version: &ShardAssignments) {
        self.assignments.update(Rc::new(version.clone().into()));
        self.settle().await;
    }

    /// Lets the server do what it can.
    pub(super) async fn settle(&self) {
        self.runtime.sleep(Duration::from_millis(100)).await;
    }

    /// Asks for the assignments of `namespace`.
    pub(super) async fn get(&self, namespace: &str) -> Stream {
        let request = ShardAssignmentsRequest {
            namespace: namespace.as_bytes().to_vec(),
            ..Default::default()
        };
        let messages: [&[u8]; 1] = [&request.encode_to_vec()];
        Stream(
            start(&self.client(), GET_SHARD_ASSIGNMENTS, &[], &messages)
                .await
                .0,
        )
    }
}

/// The stream of a client that asks for the assignments, and reads them one
/// message at a time.
pub(super) struct Stream(pub(super) Response);

impl Stream {
    /// The next assignments, or `None` at the end of the stream.
    pub(super) async fn next(&mut self) -> Option<ShardAssignments> {
        let message = self.0.next().await?;
        Some(ShardAssignments::decode_from_slice(&message).unwrap())
    }
}

pub(super) fn run<F: Future<Output = ()>>(test: impl FnOnce(Runtime) -> F) {
    Runtime::block_on_compio(test).expect("compio starts");
}

pub(super) fn ok() -> Status {
    Status::new(Code::Ok, "")
}

/// The answer to a message `\xff`, which is none of the calls'.
pub(super) fn not_decoded() -> Answer {
    let error = ShardAssignments::decode_from_slice(b"\xff").unwrap_err();
    expected(&[], &decode_status(error))
}

/// The assignments of the namespace `default`, whose only shard, 1, `leader`
/// leads.
pub(super) fn leading(leader: &str) -> ShardAssignments {
    assignments(&[("default", &[(1, leader)])])
}

/// The assignments of `namespaces`, each with the leaders of its shards.
pub(super) fn assignments(namespaces: &[(&str, &[(i64, &str)])]) -> ShardAssignments {
    let namespaces = namespaces.iter().map(|&(name, shards)| {
        let assignments = shards.iter().map(|&(shard, leader)| ShardAssignment {
            shard,
            leader: leader.as_bytes().to_vec(),
            ..Default::default()
        });
        let namespace = NamespaceShardsAssignment {
            assignments: assignments.collect(),
            ..Default::default()
        };
        (name.to_owned(), namespace)
    });
    ShardAssignments {
        namespaces: namespaces.collect(),
        ..Default::default()
    }
}
