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

//! The calls of a coordinator for the whole server, which cross from the internal port to the ctl
//! slot.

use std::time::{Duration, Instant};

use buffa::Message;
use oxia_auth::METADATA_AUTHORIZATION_KEY;
use oxia_error::Code;
use oxia_proto::replication::{
    GetStatusRequest, GetStatusResponse, HandshakeRequest, HandshakeResponse, HandshakeStatus,
    NewTermRequest, NewTermResponse,
};
use oxia_rpc::client::Client;

use super::fixtures::{
    DataDir, GET_STATUS, HANDSHAKE, INSTANCE, NEW_TERM, PUSH_SHARD_ASSIGNMENTS, WATCH, WRITE,
    authenticate, bind, boot, call, config, connect, get_metrics, new_server, ports, run_alone,
    start, value,
};

const GET_INFO: &str = "/replication.OxiaCoordination/GetInfo";

/// The status of a handshake for the instance `id`, with the headers `fields`.
async fn shake(client: &Client, id: &str, fields: &[(&'static str, &str)]) -> HandshakeStatus {
    let request = HandshakeRequest {
        instance_id: id.into(),
        ..HandshakeRequest::default()
    };
    let shook: HandshakeResponse = call(client, HANDSHAKE, fields, &request).await.unwrap();
    shook.status.as_known().unwrap()
}

/// The internal port checks the token of such a call before it crosses: without a valid one, a
/// handshake binds nothing.
#[compio::test]
async fn test_server_checks_the_token_of_a_call_for_the_whole_server() {
    let _ports = ports();
    let dir = DataDir::new("coordinator-token");
    let mut config = config(2, &dir);
    let token = authenticate(&mut config, &dir);
    config.server.internal.auth = config.server.public.auth.clone();
    let server = boot(new_server(config)).await.unwrap();
    let client = connect(server.internal_port());
    let (instance, other) = (INSTANCE[0], (METADATA_AUTHORIZATION_KEY, "Bearer x"));
    for path in [HANDSHAKE, PUSH_SHARD_ASSIGNMENTS, GET_INFO] {
        for (fields, message) in [
            (&[instance][..], "unauthenticated: empty token"),
            (&[instance, other], ""),
        ] {
            let refused = start(&client, path, fields, &[b"\x0a\x09cluster-b"]).await;
            let refused = refused.end().await.unwrap_err();
            assert_eq!(refused.code(), Code::Unauthenticated, "{path}: {refused}");
            assert!(refused.message().contains(message), "{path}: {refused}");
        }
    }
    let token = (METADATA_AUTHORIZATION_KEY, token.as_str());
    let shook = shake(&client, INSTANCE[0].1, &[token]).await;
    assert_eq!(shook, HandshakeStatus::HANDSHAKE_STATUS_BOUND);
    let info = start(&client, GET_INFO, &[instance, token], &[b""]).await;
    assert_eq!(info.end().await.unwrap().len(), 1);
    server.close().await.unwrap();
}

/// Two coordinators at once, each on a connection of its own, which any data slot accepts: one
/// binds the server.
#[compio::test]
async fn test_server_is_bound_to_one_of_two_instances() {
    let _ports = ports();
    for round in 0..10 {
        let dir = DataDir::new(&format!("coordinator-race{round}"));
        let server = boot(new_server(config(2, &dir))).await.unwrap();
        let clients = [(); 2].map(|()| connect(server.internal_port()));
        let shaking = (
            shake(&clients[0], "cluster-a", &[]),
            shake(&clients[1], "cluster-b", &[]),
        );
        let shook = tokio::join!(shaking.0, shaking.1);
        let expected = (
            HandshakeStatus::HANDSHAKE_STATUS_BOUND,
            HandshakeStatus::HANDSHAKE_STATUS_MISMATCH,
        );
        assert!(
            shook == expected || (shook.1, shook.0) == expected,
            "{shook:?}"
        );
        server.close().await.unwrap();
    }
}

/// Each port checks the token of a call before it routes it: it refuses one whose message, which
/// would name the shard, never comes, and has no shard assigned for one that would open it.
#[compio::test]
async fn test_server_checks_the_token_of_a_call_before_its_route() {
    let _ports = ports();
    let dir = DataDir::new("token-route");
    let mut config = config(2, &dir);
    let token = authenticate(&mut config, &dir);
    config.server.internal.auth = config.server.public.auth.clone();
    let server = boot(new_server(config)).await.unwrap();
    let client = connect(server.internal_port());
    let token = (METADATA_AUTHORIZATION_KEY, token.as_str());
    shake(&client, INSTANCE[0].1, &[token]).await;

    let public = connect(server.public_port());
    for (client, path) in [(&public, WRITE), (&client, NEW_TERM)] {
        let [(name, id)] = INSTANCE;
        let headers = http::HeaderMap::from_iter([(
            http::HeaderName::from_static(name),
            id.parse().unwrap(),
        )]);
        let waiting = client.open(path, headers, None).await.unwrap();
        let refused = oxia_rt::timeout(Duration::from_secs(10), waiting.message()).await;
        let refused = refused.expect("it waits for no message").unwrap_err();
        assert_eq!(refused.code(), Code::Unauthenticated, "{path}: {refused}");
    }
    let new_term = NewTermRequest {
        namespace: b"default".to_vec(),
        shard: 5,
        term: 1,
        ..NewTermRequest::default()
    };
    let status = GetStatusRequest {
        shard: 5,
        ..GetStatusRequest::default()
    };
    let with_token = [INSTANCE[0], token];
    let refused = call::<NewTermResponse>(&client, NEW_TERM, &INSTANCE, &new_term).await;
    assert_eq!(refused.unwrap_err().code(), Code::Unauthenticated);
    let unknown = call::<GetStatusResponse>(&client, GET_STATUS, &with_token, &status).await;
    unknown.unwrap_err();
    let opened = call::<NewTermResponse>(&client, NEW_TERM, &with_token, &new_term).await;
    opened.unwrap();
    let known = call::<GetStatusResponse>(&client, GET_STATUS, &with_token, &status).await;
    known.unwrap();
    server.close().await.unwrap();
}

/// The stream of a coordinator that keeps it open ends with `OK` as the server closes, which
/// doesn't wait for it.
#[compio::test]
async fn test_server_close_ends_the_stream_of_its_coordinator() {
    let _ports = ports();
    let dir = DataDir::new("coordinator-close");
    let server = boot(new_server(config(2, &dir))).await.unwrap();
    let client = connect(server.internal_port());
    bind(&client).await;
    let pushing = push(&client).await;
    let closing = Instant::now();
    server.close().await.unwrap();
    // The ports give their calls 5 s
    assert!(closing.elapsed() < Duration::from_secs(2));
    assert_eq!(pushing.message().await.unwrap().unwrap(), "");
    assert_eq!(pushing.message().await.unwrap(), None);
}

/// Opens the stream of the assignments, which stays open, and returns once the server has the first.
async fn push(client: &Client) -> oxia_rpc::client::ClientStream {
    let [(name, id)] = INSTANCE;
    let name = http::HeaderName::from_static(name);
    let headers = http::HeaderMap::from_iter([(name, id.parse().unwrap())]);
    let stream = client.open(PUSH_SHARD_ASSIGNMENTS, headers, None).await;
    let stream = stream.unwrap();
    stream.send_message(bytes::Bytes::new()).await.unwrap();
    super::fixtures::wait_ready(client).await;
    stream
}

/// The metrics count such a call once, though two servers have a part in it, and a health check of the
/// public port too. They are the process's, which the test has to itself.
#[compio::test]
async fn test_server_counts_a_call_for_the_whole_server_once() {
    let dir = DataDir::for_child("coordinator-metrics");
    let test = "test_server_counts_a_call_for_the_whole_server_once";
    if run_alone(module_path!(), test, &dir) {
        return;
    }
    let server = boot(new_server(config(2, &dir))).await.unwrap();
    let client = connect(server.internal_port());
    let message = HandshakeRequest {
        instance_id: "cluster-a".into(),
        ..HandshakeRequest::default()
    };
    for (path, message) in [
        (HANDSHAKE, message.encode_to_vec()),
        (PUSH_SHARD_ASSIGNMENTS, Vec::new()),
        (GET_INFO, Vec::new()),
    ] {
        let answer = start(&client, path, &INSTANCE, &[&message]).await;
        assert_eq!(answer.end().await.unwrap().len(), 1, "{path}");
    }
    // Not a check, which the start of the test server makes many of
    let watch = start(&connect(server.public_port()), WATCH, &[], &[b""]).await;
    watch.next().await.unwrap();
    let text = get_metrics(server.metrics_port()).await;
    for (method, kind) in [
        ("Handshake", "unary"),
        ("PushShardAssignments", "client_stream"),
        ("GetInfo", "unary"),
        ("Watch", "server_stream"),
    ] {
        let (method, kind) = (
            format!("grpc_method=\"{method}\""),
            format!("grpc_type=\"{kind}\""),
        );
        let labels = [method.as_str(), kind.as_str()];
        for name in [
            "grpc_server_started_total",
            "grpc_server_msg_received_total",
            "grpc_server_msg_sent_total",
        ] {
            assert_eq!(value(&text, name, &labels), Some(1.0), "{name} {labels:?}");
        }
        let handled = [labels[0], labels[1], "grpc_code=\"OK\""];
        let handled = value(&text, "grpc_server_handled_total", &handled);
        // The watch goes on
        let ended = if labels[0].contains("Watch") {
            0.0
        } else {
            1.0
        };
        assert_eq!(handled, Some(ended), "{labels:?}");
    }
    server.close().await.unwrap();
}
