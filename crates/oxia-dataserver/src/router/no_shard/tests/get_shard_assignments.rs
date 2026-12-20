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
use http::header::HOST;
use http::{HeaderValue, Uri};
use oxia_common::constant::{DEFAULT_NAMESPACE, ProtocolError};
use oxia_common::rpc::grpc::{Code, Status};
use oxia_proto::io::oxia::proto::v1::{ShardAssignments, ShardAssignmentsRequest};
use roble::sim::SimFs;

use super::fixtures::{
    Client, GET_SHARD_ASSIGNMENTS, Push, assignments, leading, not_decoded, ok, serve, settle,
};
use crate::router::service::tests::{answer, connect, expected, framed, request, simulate, start};

#[test]
fn test_get_shard_assignments_skips_authority_validation_when_disabled() {
    simulate(|runtime| async move {
        let cores = serve(&runtime, &SimFs::new(), 1);
        let version = ShardAssignments {
            allowed_authorities: vec![b"expected-host:6648".to_vec()],
            ..leading("server1")
        };
        Push::start(&runtime, &cores[0]).await.send(&version).await;
        // The client names `a:1`
        let mut client = Client::start(&runtime, &cores[0], "").await;
        assert_eq!(client.next().await, Some(leading("server1")));
    });
}

/// The errors of the registration, and of a message that doesn't decode.
#[test]
fn test_get_shard_assignments_converts_register_error() {
    simulate(|runtime| async move {
        let cores = serve(&runtime, &SimFs::new(), 1);
        let client = connect(&runtime, cores[0].public(false)).await;
        let get = async |client, message| {
            let (response, _send) = start(client, GET_SHARD_ASSIGNMENTS, &[], &[message]).await;
            answer(response).await
        };
        let status = ProtocolError::NotInitialized.into();
        assert_eq!(get(&client, b"").await, expected(&[], &status));

        let version = ShardAssignments {
            allowed_authorities: vec![b"a:1".to_vec()],
            ..leading("server1")
        };
        Push::start(&runtime, &cores[0]).await.send(&version).await;
        let validating = connect(&runtime, cores[0].public(true)).await;
        let status = ProtocolError::NamespaceNotFound.into();
        // ShardAssignmentsRequest{Namespace: "x"}
        let unknown = get(&validating, b"\x0a\x01x").await;
        assert_eq!(unknown, expected(&[], &status));
        assert_eq!(get(&client, b"\xff").await, not_decoded());
    });
}

/// Go's TestShardAssignmentDispatcher_AddClient: the coordinator and the
/// clients are on two cores.
#[test]
fn test_get_shard_assignments_sends_each_version() {
    simulate(|runtime| async move {
        let cores = serve(&runtime, &SimFs::new(), 2);
        let mut push = Push::start(&runtime, &cores[0]).await;
        let first = assignments(&[("default", &[(0, "server1"), (1, "server2")])]);
        push.send(&first).await;

        // Should get the whole assignment as they arrived from controller
        let mut client = Client::start(&runtime, &cores[1], "default").await;
        assert_eq!(client.next().await, Some(first));

        let second = assignments(&[("default", &[(0, "server1"), (1, "server3")])]);
        push.send(&second).await;
        // Should get the assignment update as they arrived from controller
        assert_eq!(client.next().await, Some(second.clone()));
        drop(client);

        // Should get the whole assignment with the update applied
        let mut client = Client::start(&runtime, &cores[1], "default").await;
        assert_eq!(client.next().await, Some(second));
    });
}

/// Go's TestShardAssignmentDispatcher_MultipleNamespaces, and
/// TestShardAssignmentDispatcher_ClientAssignmentsDoNotIncludeAuthorities.
#[test]
fn test_get_shard_assignments_of_a_namespace() {
    simulate(|runtime| async move {
        let cores = serve(&runtime, &SimFs::new(), 2);
        let default: &[_] = &[(0, "server0"), (1, "server1")];
        let test_ns_1: &[_] = &[(2, "server1"), (3, "server2")];
        let test_ns_2: &[_] = &[(4, "server3"), (5, "server4")];
        let version = ShardAssignments {
            allowed_authorities: vec![b"server1:6648".to_vec(), b"bootstrap:6648".to_vec()],
            ..assignments(&[
                ("default", default),
                ("test-ns-1", test_ns_1),
                ("test-ns-2", test_ns_2),
            ])
        };
        Push::start(&runtime, &cores[0]).await.send(&version).await;

        let mut client = Client::start(&runtime, &cores[1], "test-ns-1").await;
        let assigned = assignments(&[("test-ns-1", test_ns_1)]);
        assert_eq!(client.next().await, Some(assigned));
        // If namespace is not passed, it will use "default"
        let mut client = Client::start(&runtime, &cores[1], "").await;
        let assigned = assignments(&[("default", default)]);
        assert_eq!(client.next().await, Some(assigned));
        // If the namespace is not valid, we'll get an error
        let client = connect(&runtime, cores[1].public(false)).await;
        let request = ShardAssignmentsRequest {
            namespace: b"non-valid-namespace".to_vec(),
            ..Default::default()
        };
        let messages = [&request.encode_to_vec()[..]];
        let (response, _send) = start(&client, GET_SHARD_ASSIGNMENTS, &[], &messages).await;
        let status = ProtocolError::NamespaceNotFound.into();
        assert_eq!(answer(response).await, expected(&[], &status));
    });
}

#[test]
fn test_get_shard_assignments_busy_client_gets_latest_assignments() {
    simulate(|runtime| async move {
        let cores = serve(&runtime, &SimFs::new(), 2);
        let mut push = Push::start(&runtime, &cores[0]).await;
        // More than the window of the client, which doesn't read them yet
        let large = leading(&"server1".repeat(10_000));
        push.send(&large).await;
        let mut client = Client::start(&runtime, &cores[1], "default").await;
        // So the core stays busy sending the next ones, and two updates arrive
        // in the meantime
        for leader in ["server2", "server3", "server4"] {
            push.send(&leading(leader)).await;
        }

        assert_eq!(client.next().await, Some(large));
        assert_eq!(client.next().await, Some(leading("server2")));
        // The client is not cut off: it gets the latest ones then
        assert_eq!(client.next().await, Some(leading("server4")));
        let next = runtime.timeout(Duration::from_secs(1), client.next());
        assert!(next.await.is_err());
    });
}

/// A client that goes away leaves the others of its core: one that waits for a
/// new version, and one that the core is sending it.
#[test]
fn test_get_shard_assignments_client_gone() {
    simulate(|runtime| async move {
        let cores = serve(&runtime, &SimFs::new(), 1);
        let mut push = Push::start(&runtime, &cores[0]).await;
        // More than the window of a client
        let large = leading(&"server1".repeat(10_000));
        push.send(&large).await;
        let [mut waiting, busy, mut other] = [
            Client::start(&runtime, &cores[0], "").await,
            Client::start(&runtime, &cores[0], "").await,
            Client::start(&runtime, &cores[0], "").await,
        ];
        assert_eq!(waiting.next().await.as_ref(), Some(&large));
        assert_eq!(other.next().await, Some(large));
        push.send(&leading("server2")).await;
        drop((waiting, busy));
        push.send(&leading("server3")).await;
        for leader in ["server2", "server3"] {
            assert_eq!(other.next().await, Some(leading(leader)));
        }
    });
}

/// The close of the server ends the streams, with `OK`. A client that comes
/// later gets the assignments first. The bytes are those of Go's server.
#[test]
fn test_get_shard_assignments_ends_when_the_server_closes() {
    simulate(|runtime| async move {
        let cores = serve(&runtime, &SimFs::new(), 1);
        let mut push = Push::start(&runtime, &cores[0]).await;
        push.send(&leading("server1")).await;
        let client = connect(&runtime, cores[0].public(false)).await;
        let (before, _send) = start(&client, GET_SHARD_ASSIGNMENTS, &[], &[b""]).await;
        settle(&runtime).await;
        cores[0].state.assignments.close();
        let (after, _send) = start(&client, GET_SHARD_ASSIGNMENTS, &[], &[b""]).await;
        let message = b"\x0a\x18\x0a\x07default\x12\x0d\x0a\x0b\x08\x01\x12\x07server1";
        for response in [before, after] {
            assert_eq!(answer(response).await, expected(&[message], &ok()));
        }
    });
}

/// A standalone server gives each client the authority that it named as the
/// leader of every shard. It refuses the one that it can't tell, with the codes
/// of Go's TestShardAssignmentDispatcher_StandaloneRegisterWithoutAuthority,
/// and TestShardAssignmentDispatcherRegisterForUpdatesInvalidAuthority.
#[test]
fn test_get_shard_assignments_of_a_standalone_server() {
    simulate(|runtime| async move {
        let cores = serve(&runtime, &SimFs::new(), 1);
        let client = connect(&runtime, cores[0].standalone()).await;
        // A call whose authority comes in its `host`, as from a proxy of
        // HTTP/1.1's: `:authority` can't carry those that are refused
        let get = async |host: &'static [u8]| {
            let mut request = request(GET_SHARD_ASSIGNMENTS, &[]);
            *request.uri_mut() = Uri::from_static(GET_SHARD_ASSIGNMENTS);
            let host = HeaderValue::from_bytes(host).unwrap();
            request.headers_mut().insert(HOST, host);
            let mut client = client.clone().ready().await.unwrap();
            let (response, mut send) = client.send_request(request, false).unwrap();
            send.send_data(framed(&[b""]), true).unwrap();
            (response, send)
        };
        let (response, _send) = get(b"server1:6648").await;
        let mut stream = Client::of(response).await;
        let response = stream.next().await.unwrap();
        let shards = &response.namespaces[DEFAULT_NAMESPACE].assignments;
        let leaders: Vec<_> = shards.iter().map(|s| s.leader.as_slice()).collect();
        assert_eq!(leaders, [b"server1:6648"; 2]);

        // Not UTF-8, so the transport can't tell it
        let status = Status::new(Code::Internal, "oxia: authority not identified");
        let (response, _send) = get(b"\xff:1").await;
        assert_eq!(answer(response).await, expected(&[], &status));
        let message = "oxia: invalid authority address: authority address \
                       \"http://server1:6648\" must not contain a scheme";
        let status = Status::new(Code::InvalidArgument, message);
        let (response, _send) = get(b"http://server1:6648").await;
        assert_eq!(answer(response).await, expected(&[], &status));
    });
}
