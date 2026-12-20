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

use std::time::Duration;

use buffa::Message;
use bytes::Bytes;
use h2::client::{ResponseFuture, SendRequest};
use h2::{RecvStream, SendStream};
use oxia_common::rpc::grpc::{Code, MessageDeframer, Status};
use oxia_proto::io::oxia::proto::v1::{
    NamespaceShardsAssignment, ShardAssignment, ShardAssignments, ShardAssignmentsRequest,
};
use oxia_proto::replication::HandshakeRequest;
use oxia_runtime::Runtime;
use roble::sim::SimFs;
use tracing::Level;

use crate::db::tests::Logs;
use crate::router::method::decode_status;
use crate::router::service::tests::{
    Answer, Core, Task, answer, connect, drop_call, expected, framed, now_and_then, server_on,
    serving, spawn_all, start, start_open,
};

pub(super) const GET_SHARD_ASSIGNMENTS: &str = "/io.oxia.proto.v1.OxiaClient/GetShardAssignments";
pub(super) const PUSH: &str = "/replication.OxiaCoordination/PushShardAssignments";
pub(super) const HANDSHAKE: &str = "/replication.OxiaCoordination/Handshake";
pub(super) const GET_INFO: &str = "/replication.OxiaCoordination/GetInfo";

/// The header with the id of the instance that the tests bind their server to.
pub(in crate::router) const ID: (&str, &str) = ("instance-id", "cluster-a");

/// The features that the server announces, as their encoding lists them.
pub(super) const FEATURES: [u8; 13] = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13];

/// The status of an answer to a handshake, as its encoding has it.
pub(super) const BOUND: u8 = 1;
pub(super) const ALREADY_BOUND: u8 = 2;
pub(super) const MISMATCH: u8 = 3;

/// The `n` cores of a server that has its `MANIFEST` on `fs`, whose threads
/// run.
pub(in crate::router) fn serve(runtime: &Runtime, fs: &SimFs, n: usize) -> Vec<Core> {
    let (cores, tasks) = server_on(fs.clone(), n, serving(drop_call));
    spawn_all(runtime, tasks);
    cores
}

/// The `n` cores of a server, whose threads run, but for the task that serves
/// the coordinator.
pub(super) fn serve_without_the_coordinator(runtime: &Runtime, n: usize) -> (Vec<Core>, Task) {
    let (cores, mut tasks) = server_on(SimFs::new(), n, serving(drop_call));
    let coordinator = tasks.remove(n);
    spawn_all(runtime, tasks);
    (cores, coordinator)
}

/// Runs the `tasks` of a server as threads that read their inboxes late.
pub(super) fn spawn_late(runtime: &Runtime, tasks: Vec<Task>) {
    for task in tasks {
        runtime.spawn(now_and_then(runtime.clone(), task)).detach();
    }
}

/// Lets the server do what it can: the time of a simulation moves once every
/// task waits.
pub(in crate::router) async fn settle(runtime: &Runtime) {
    runtime.sleep(Duration::from_secs(1)).await;
}

/// The stream of a coordinator that pushes the assignments, and leaves it
/// open.
pub(in crate::router) struct Push {
    runtime: Runtime,
    pub(super) send: SendStream<Bytes>,
    pub(super) response: ResponseFuture,
}

impl Push {
    /// Opens the stream on `core`, which is bound to the instance.
    pub(in crate::router) async fn start(runtime: &Runtime, core: &Core) -> Self {
        let client = connect(runtime, core.internal(Some("cluster-a"))).await;
        let (response, send) = start_open(&client, PUSH, &[ID]).await;
        Push {
            runtime: runtime.clone(),
            send,
            response,
        }
    }

    /// Pushes `assignments`, and lets the server apply them.
    pub(in crate::router) async fn send(&mut self, assignments: &ShardAssignments) {
        let message = assignments.encode_to_vec();
        self.send.send_data(framed(&[&message]), false).unwrap();
        settle(&self.runtime).await;
    }
}

/// The stream of a client that asks for the assignments, and reads them one
/// message at a time.
pub(super) struct Client {
    body: RecvStream,
    deframer: MessageDeframer,
}

impl Client {
    /// Asks `core` for the assignments of `namespace`.
    pub(super) async fn start(runtime: &Runtime, core: &Core, namespace: &str) -> Self {
        let client = connect(runtime, core.public(false)).await;
        let request = ShardAssignmentsRequest {
            namespace: namespace.as_bytes().to_vec(),
            ..Default::default()
        };
        let request = request.encode_to_vec();
        let (response, _send) = start(&client, GET_SHARD_ASSIGNMENTS, &[], &[&request]).await;
        Self::of(response).await
    }

    /// The client that gets `response`.
    pub(super) async fn of(response: ResponseFuture) -> Self {
        Self::new(response.await.unwrap().into_body())
    }

    pub(super) fn new(body: RecvStream) -> Self {
        Client {
            body,
            deframer: MessageDeframer::new(usize::MAX),
        }
    }

    /// The next assignments, or `None` at the end of the stream.
    pub(super) async fn next(&mut self) -> Option<ShardAssignments> {
        loop {
            if let Some(message) = self.deframer.take_message().unwrap() {
                return Some(ShardAssignments::decode_from_slice(&message).unwrap());
            }
            let data = self.body.data().await?.unwrap();
            let flow_control = self.body.flow_control();
            flow_control.release_capacity(data.len()).unwrap();
            self.deframer.push(data);
        }
    }
}

/// The answer of the server of `client` to a handshake of the instance `id`.
pub(super) async fn shake(client: &SendRequest<Bytes>, id: &str) -> Answer {
    let message = handshake_request(id);
    let (response, _send) = start(client, HANDSHAKE, &[], &[&message]).await;
    answer(response).await
}

pub(super) fn handshake_request(id: &str) -> Vec<u8> {
    HandshakeRequest {
        instance_id: id.as_bytes().to_vec(),
        ..Default::default()
    }
    .encode_to_vec()
}

/// The answer to a handshake with the `status`, as Go encodes it.
pub(super) fn shaken(status: u8) -> Answer {
    let response = [&[0x08, status, 0x12, 13][..], &FEATURES].concat();
    expected(&[&response], &ok())
}

pub(crate) fn ok() -> Status {
    Status::new(Code::Ok, "")
}

/// The answer to a message `\xff`, which is none of the calls'.
pub(super) fn not_decoded() -> Answer {
    let error = ShardAssignments::decode_from_slice(b"\xff").unwrap_err();
    expected(&[], &decode_status(error))
}

/// The instance that each of the `cores` is bound to.
pub(super) fn instance_ids(cores: &[Core]) -> Vec<Option<&str>> {
    let ids = cores.iter().map(|core| core.state.instance_id.get());
    ids.map(|id| id.map(String::as_str)).collect()
}

/// The leader of the shard 1, as each of the `cores` knows it.
pub(super) fn leaders(cores: &[Core]) -> Vec<String> {
    let leaders = cores.iter().map(|core| core.state.assignments.leader(1));
    leaders
        .map(|leader| String::from_utf8(leader.unwrap()).unwrap())
        .collect()
}

/// The assignments of the namespace `default`, whose only shard, 1, `leader`
/// leads.
pub(in crate::router) fn leading(leader: &str) -> ShardAssignments {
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

/// The lines that `run` logs from the module, from `level` on: their level,
/// their message and their fields.
pub(super) fn capture_logs(level: Level, run: impl FnOnce()) -> Vec<String> {
    // As in test_db_process_write_logs_operations_at_debug_level: with a
    // second subscriber, each log asks the subscriber of its thread
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let logs = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(level)
        .without_time()
        .with_writer({
            let logs = logs.clone();
            move || logs.clone()
        })
        .finish();
    tracing::subscriber::with_default(subscriber, run);
    let module = " oxia_dataserver::router::no_shard::no_shard: ";
    logs.text()
        .lines()
        .filter(|line| line.contains(module))
        .map(|line| line.trim_start().replacen(module, " ", 1))
        .collect()
}
