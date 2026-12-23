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
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use buffa::Message;
use oxia_dsapi::test_client::{
    Answer, Client as PortClient, Response, Sending, answer, client_of, expected, framed, start,
    start_open,
};
use oxia_dsdp::handler::public::decode_error;
use oxia_error::{Code, Status};
use oxia_proto::io::oxia::proto::v1::{
    NamespaceShardsAssignment, ShardAssignment, ShardAssignments, ShardAssignmentsRequest,
};
use oxia_proto::replication::{GetStatusResponse, HandshakeRequest, NewTermRequest};
use oxia_rt::Runtime;
use roble::FileFs;

use crate::manifest::Manifest;
use crate::server::Server;
use crate::server::tests::fixtures::{DataDir, options};

pub(super) const GET_SHARD_ASSIGNMENTS: &str = "/io.oxia.proto.v1.OxiaClient/GetShardAssignments";
pub(super) const PUSH: &str = "/replication.OxiaCoordination/PushShardAssignments";
pub(super) const HANDSHAKE: &str = "/replication.OxiaCoordination/Handshake";

pub(super) const WRITE_STREAM: &str = "/io.oxia.proto.v1.OxiaClient/WriteStream";
pub(super) const READ: &str = "/io.oxia.proto.v1.OxiaClient/Read";
pub(super) const NEW_TERM: &str = "/replication.OxiaCoordination/NewTerm";
pub(super) const ADD_FOLLOWER: &str = "/replication.OxiaCoordination/AddFollower";
pub(super) const GET_STATUS: &str = "/replication.OxiaCoordination/GetStatus";
pub(super) const DELETE_SHARD: &str = "/replication.OxiaCoordination/DeleteShard";
pub(super) const WRITE: &str = "/io.oxia.proto.v1.OxiaClient/Write";
pub(super) const SEND_SNAPSHOT: &str = "/replication.OxiaLogReplication/SendSnapshot";
pub(super) const GET_INFO: &str = "/replication.OxiaCoordination/GetInfo";
pub(super) const REMOVE_OBSERVER: &str = "/replication.OxiaCoordination/RemoveObserver";
pub(super) const FREEZE_SHARD: &str = "/replication.OxiaCoordination/FreezeShard";
pub(super) const TRUNCATE: &str = "/replication.OxiaLogReplication/Truncate";
pub(super) const REPLICATE: &str = "/replication.OxiaLogReplication/Replicate";

/// The header with the id of the instance that the tests bind their server to.
pub(super) const ID: (&str, &str) = ("instance-id", "cluster-a");

/// A server, which the tests call through its ports.
pub(super) struct TestServer {
    runtime: Runtime,
    pub(super) server: Server,
    dir: DataDir,
}

impl TestServer {
    /// A server of `data_slots`, bound to the instance `instance_id` if there
    /// is one, which checks the authorities if `validate`.
    pub(super) async fn start(
        runtime: &Runtime,
        data_slots: usize,
        instance_id: Option<&str>,
        validate: bool,
    ) -> Self {
        static DIRS: AtomicUsize = AtomicUsize::new(0);
        let dir = DataDir::new(&format!("ports-{}", DIRS.fetch_add(1, Ordering::Relaxed)));
        if let Some(instance_id) = instance_id {
            let manifest = Manifest::open(FileFs, &dir.0).await.unwrap();
            manifest.set_instance_id(instance_id).await.unwrap();
        }
        let mut options = options(data_slots, &dir);
        options.feature_flags.authority_validation = Some(validate);
        options.observability.metric.enabled = Some(false);
        TestServer {
            runtime: runtime.clone(),
            server: Server::start(options).await.unwrap(),
            dir,
        }
    }

    /// A client of the public port.
    pub(super) fn public(&self) -> PortClient {
        client_of(&self.runtime, self.server.public_port())
    }

    /// A client of the internal port.
    pub(super) fn internal(&self) -> PortClient {
        client_of(&self.runtime, self.server.internal_port())
    }

    pub(super) fn dir(&self) -> &Path {
        &self.dir.0
    }

    /// Fences `shard` in `term`, which opens it.
    pub(super) async fn new_term(&self, shard: i64, term: i64) -> Answer {
        let request = NewTermRequest {
            namespace: "default".into(),
            shard,
            term,
            ..Default::default()
        };
        let messages: [&[u8]; 1] = [&request.encode_to_vec()];
        let (response, _send) = start(&self.internal(), NEW_TERM, &[ID], &messages).await;
        answer(response).await
    }

    /// The term of `shard`, as a new connection finds it, or the code of the
    /// error.
    pub(super) async fn term(&self, shard: u8) -> Result<i64, String> {
        let client = self.internal();
        let (response, _send) = start(&client, GET_STATUS, &[ID], &[&[0x08, shard]]).await;
        let (messages, (code, ..)) = answer(response).await;
        let message = messages.first().ok_or(code)?;
        Ok(GetStatusResponse::decode_from_slice(message).unwrap().term)
    }
}

pub(super) fn run<F: Future<Output = ()>>(test: impl FnOnce(Runtime) -> F) {
    Runtime::block_on_compio(test).expect("compio starts");
}

/// Runs `test` with a server of one data slot, and then of two.
pub(super) fn on_one_slot_and_two<F: Future<Output = ()>>(test: impl Fn(Runtime, usize) -> F) {
    for data_slots in [1, 2] {
        run(|runtime| test(runtime, data_slots));
    }
}

pub(super) fn ok() -> Status {
    Status::new(Code::Ok, "")
}

/// The features that the server announces, as their encoding lists them.
pub(super) const FEATURES: [u8; 13] = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13];

/// The status of an answer to a handshake, as its encoding has it.
pub(super) const BOUND: u8 = 1;
pub(super) const ALREADY_BOUND: u8 = 2;
pub(super) const MISMATCH: u8 = 3;

/// The stream of a coordinator that pushes the assignments, and leaves it
/// open.
pub(super) struct Push<'a> {
    runtime: Runtime,
    server: &'a TestServer,
    pub(super) send: Sending,
    /// Held: the call ends once it is dropped.
    _response: Response,
}

impl<'a> Push<'a> {
    pub(super) async fn start(runtime: &Runtime, server: &'a TestServer) -> Self {
        let (response, send) = start_open(&server.internal(), PUSH, &[ID]).await;
        Push {
            runtime: runtime.clone(),
            server,
            send,
            _response: response,
        }
    }

    /// Pushes `assignments`, and waits until every slot has applied them.
    pub(super) async fn send(&mut self, assignments: &ShardAssignments) {
        let message = assignments.encode_to_vec();
        self.send.send_data(framed(&[&message]), false).unwrap();
        applied(&self.runtime, self.server, assignments).await;
    }
}

/// Waits until the slots of `server` have applied `version`, on as many
/// connections as reach each of them, but for bad luck.
pub(super) async fn applied(runtime: &Runtime, server: &TestServer, version: &ShardAssignments) {
    let expected = ShardAssignments {
        allowed_authorities: Vec::new(),
        ..version.clone()
    };
    let namespaces: Vec<_> = expected.namespaces.keys().cloned().collect();
    let namespace = &namespaces[0];
    let expected = expected.namespaces.get(namespace);
    for _ in 0..16 {
        while Client::start(server, namespace)
            .await
            .next()
            .await
            .is_none_or(|assigned| assigned.namespaces.get(namespace) != expected)
        {
            runtime.sleep(Duration::from_millis(5)).await;
        }
    }
}

/// The stream of a client that asks for the assignments, and reads them one
/// message at a time.
pub(super) struct Client(Response);

impl Client {
    /// Asks a slot of `server` for the assignments of `namespace`.
    pub(super) async fn start(server: &TestServer, namespace: &str) -> Self {
        Self::start_on(&server.public(), namespace).await
    }

    pub(super) async fn start_on(client: &PortClient, namespace: &str) -> Self {
        let request = ShardAssignmentsRequest {
            namespace: namespace.as_bytes().to_vec(),
            ..Default::default()
        };
        let request = request.encode_to_vec();
        let (response, _send) = start(client, GET_SHARD_ASSIGNMENTS, &[], &[&request]).await;
        Client(response)
    }

    /// The next assignments, or `None` at the end of the stream.
    pub(super) async fn next(&mut self) -> Option<ShardAssignments> {
        let message = self.0.next().await?;
        Some(ShardAssignments::decode_from_slice(&message).unwrap())
    }
}

/// The answer of the server of `client` to a handshake of the instance `id`.
pub(super) async fn shake(client: &PortClient, id: &str) -> Answer {
    let message = HandshakeRequest {
        instance_id: id.as_bytes().to_vec(),
        ..Default::default()
    }
    .encode_to_vec();
    let (response, _send) = start(client, HANDSHAKE, &[], &[&message]).await;
    answer(response).await
}

/// The answer to a handshake with the `status`, as Go encodes it.
pub(super) fn shaken(status: u8) -> Answer {
    let response = [&[0x08, status, 0x12, 13][..], &FEATURES].concat();
    expected(&[&response], &ok())
}

/// The answer to a message `\xff`, which is none of the calls'.
pub(super) fn not_decoded() -> Answer {
    let error = ShardAssignments::decode_from_slice(b"\xff").unwrap_err();
    expected(&[], &decode_error(error))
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
