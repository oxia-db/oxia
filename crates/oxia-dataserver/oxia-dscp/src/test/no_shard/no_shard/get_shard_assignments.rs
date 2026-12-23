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
use oxia_error::ProtocolError;
use oxia_proto::io::oxia::proto::v1::{ShardAssignments, ShardAssignmentsRequest};

use oxia_rpc::test_client::{answer, expected, start};

use super::fixtures::{GET_SHARD_ASSIGNMENTS, Served, assignments, leading, not_decoded, ok, run};

#[test]
fn test_get_shard_assignments_skips_authority_validation_when_disabled() {
    run(|runtime| async move {
        let served = Served::start(&runtime).await;
        let version = ShardAssignments {
            allowed_authorities: vec![b"expected-host:6648".to_vec()],
            ..leading("server1")
        };
        served.push(&version).await;
        // The client names `a:1`
        let mut client = served.get("").await;
        assert_eq!(client.next().await, Some(leading("server1")));
    });
}

/// The errors of the registration, and of a message that doesn't decode.
#[test]
fn test_get_shard_assignments_converts_register_error() {
    run(|runtime| async move {
        let served = Served::start(&runtime).await;
        let client = served.client();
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
        served.push(&version).await;
        let status = ProtocolError::NamespaceNotFound.into();
        // ShardAssignmentsRequest{Namespace: "x"}
        let unknown = get(&client, b"\x0a\x01x").await;
        assert_eq!(unknown, expected(&[], &status));
        assert_eq!(get(&client, b"\xff").await, not_decoded());
    });
}

/// Go's TestShardAssignmentDispatcher_AddClient.
#[test]
fn test_get_shard_assignments_sends_each_version() {
    run(|runtime| async move {
        let served = Served::start(&runtime).await;
        let first = assignments(&[("default", &[(0, "server1"), (1, "server2")])]);
        served.push(&first).await;

        // Should get the whole assignment as they arrived from controller
        let mut client = served.get("default").await;
        assert_eq!(client.next().await, Some(first));

        let second = assignments(&[("default", &[(0, "server1"), (1, "server3")])]);
        served.push(&second).await;
        // Should get the assignment update as they arrived from controller
        assert_eq!(client.next().await, Some(second.clone()));
        drop(client);

        // Should get the whole assignment with the update applied
        let mut client = served.get("default").await;
        assert_eq!(client.next().await, Some(second));
    });
}

/// Go's TestShardAssignmentDispatcher_MultipleNamespaces, and
/// TestShardAssignmentDispatcher_ClientAssignmentsDoNotIncludeAuthorities.
#[test]
fn test_get_shard_assignments_of_a_namespace() {
    run(|runtime| async move {
        let served = Served::start(&runtime).await;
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
        served.push(&version).await;

        let mut client = served.get("test-ns-1").await;
        let assigned = assignments(&[("test-ns-1", test_ns_1)]);
        assert_eq!(client.next().await, Some(assigned));
        // If namespace is not passed, it will use "default"
        let mut client = served.get("").await;
        let assigned = assignments(&[("default", default)]);
        assert_eq!(client.next().await, Some(assigned));
        // If the namespace is not valid, we'll get an error
        let client = served.client();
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

/// As Go's `TestShardAssignmentDispatcher_BusyClientGetsLatestAssignments`,
/// through the transport: a client that doesn't read holds its slot's send
/// back once grpc-compio has queued 32 KiB of its responses, as grpc-go's
/// write quota does, where Go's fake stream queues none. The update that the
/// slot waits to send goes out, and of those that arrive meanwhile, only the
/// latest.
#[test]
fn test_get_shard_assignments_busy_client_gets_latest_assignments() {
    run(|runtime| async move {
        let served = Served::start(&runtime).await;
        // More than the window of the client, which doesn't read them yet
        let large = leading(&"server1".repeat(100_000));
        served.push(&large).await;
        let mut client = served.get("default").await;
        // Once the call has reached its slot
        served.settle().await;
        // More than the 32 KiB that grpc-compio queues: the slot waits to
        // send the next one, and two updates arrive in the meantime
        let queued = leading(&"server2".repeat(5_000));
        served.push(&queued).await;
        for leader in ["server3", "server4", "server5"] {
            served.push(&leading(leader)).await;
        }

        assert_eq!(client.next().await, Some(large));
        assert_eq!(client.next().await, Some(queued));
        assert_eq!(client.next().await, Some(leading("server3")));
        // The client is not cut off: it gets the latest one then
        assert_eq!(client.next().await, Some(leading("server5")));
        let next = runtime.timeout(Duration::from_secs(1), client.next());
        assert!(next.await.is_err());
    });
}

/// A client that goes away leaves the others of its slot: one that waits for a
/// new version, and one that the slot is sending it.
#[test]
fn test_get_shard_assignments_client_gone() {
    run(|runtime| async move {
        let served = Served::start(&runtime).await;
        // More than the window of a client
        let large = leading(&"server1".repeat(100_000));
        served.push(&large).await;
        let [mut waiting, busy, mut other] = [
            served.get("").await,
            served.get("").await,
            served.get("").await,
        ];
        assert_eq!(waiting.next().await.as_ref(), Some(&large));
        assert_eq!(other.next().await, Some(large));
        served.push(&leading("server2")).await;
        drop((waiting, busy));
        served.push(&leading("server3")).await;
        for leader in ["server2", "server3"] {
            assert_eq!(other.next().await, Some(leading(leader)));
        }
    });
}

/// The close of the server ends the streams, with `OK`. A client that comes
/// later gets the assignments first. The bytes are those of Go's server.
#[test]
fn test_get_shard_assignments_ends_when_the_server_closes() {
    run(|runtime| async move {
        let served = Served::start(&runtime).await;
        served.push(&leading("server1")).await;
        let client = served.client();
        let (before, _send) = start(&client, GET_SHARD_ASSIGNMENTS, &[], &[b""]).await;
        served.settle().await;
        served.assignments.close();
        let (after, _send) = start(&client, GET_SHARD_ASSIGNMENTS, &[], &[b""]).await;
        let message = b"\x0a\x18\x0a\x07default\x12\x0d\x0a\x0b\x08\x01\x12\x07server1";
        for response in [before, after] {
            assert_eq!(answer(response).await, expected(&[message], &ok()));
        }
    });
}
