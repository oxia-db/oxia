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
use oxia_proto::io::oxia::proto::v1::{
    NamespaceShardsAssignment, ShardAssignment, ShardAssignments, ShardAssignmentsRequest,
};
use oxia_proto::replication::HandshakeRequest;
use oxia_rt::Runtime;
use oxia_stream::method::decode_status;

use crate::slots::tests::fixtures::{
    Answer, Client as PortClient, ID, Response, Sending, TestServer, answer, expected, framed, ok,
    start, start_open,
};

pub(super) const GET_SHARD_ASSIGNMENTS: &str = "/io.oxia.proto.v1.OxiaClient/GetShardAssignments";
pub(super) const PUSH: &str = "/replication.OxiaCoordination/PushShardAssignments";
pub(super) const HANDSHAKE: &str = "/replication.OxiaCoordination/Handshake";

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
