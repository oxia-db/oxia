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

//! `GetShardAssignments`, over a slot's copy of the assignments, which the tests
//! change and close.

use std::pin::Pin;
use std::rc::Rc;
use std::task::Poll;

use buffa::Message;
use bytes::Bytes;
use oxia_db::tests::poll_now;
use oxia_dsapi::assignment::ShardAssignmentsDispatcher;
use oxia_dsapi::stream::LocalClient;
use oxia_error::{ProtocolError, Status};
use oxia_proto::io::oxia::proto::v1::{
    NamespaceShardsAssignment, ShardAssignment, ShardAssignments, ShardAssignmentsRequest,
};

use super::{decode_error, get_shard_assignments};

/// A client on `a:1` that asks for the assignments. One response waits for it,
/// and the handler to send the next one.
struct Asking {
    client: LocalClient,
    handler: Pin<Box<dyn Future<Output = Result<(), Status>>>>,
    ended: Option<Result<(), Status>>,
}

impl Asking {
    fn start(dispatcher: &Rc<ShardAssignmentsDispatcher>, message: &'static [u8]) -> Self {
        Self::start_with(dispatcher, Bytes::from_static(message))
    }

    fn start_with(dispatcher: &Rc<ShardAssignmentsDispatcher>, message: Bytes) -> Self {
        let (client, _, replies) = LocalClient::open(1);
        let dispatcher = Rc::clone(dispatcher);
        let mut asking = Asking {
            client,
            handler: Box::pin(async move {
                get_shard_assignments(&dispatcher, Some("a:1"), &message, &replies).await
            }),
            ended: None,
        };
        asking.serve();
        asking
    }

    /// Asks for the assignments of `namespace`.
    fn get(dispatcher: &Rc<ShardAssignmentsDispatcher>, namespace: &str) -> Self {
        let request = ShardAssignmentsRequest {
            namespace: namespace.as_bytes().to_vec(),
            ..Default::default()
        };
        Self::start_with(dispatcher, request.encode_to_bytes())
    }

    /// Lets the handler do what it can.
    fn serve(&mut self) {
        if self.ended.is_none()
            && let Poll::Ready(ended) = poll_now(self.handler.as_mut())
        {
            self.ended = Some(ended);
        }
    }

    /// The next response, or None if there is none now.
    fn next_message(&mut self) -> Option<Bytes> {
        self.serve();
        let Poll::Ready(message) = poll_now(self.client.next()) else {
            return None;
        };
        self.serve();
        message
    }

    fn next(&mut self) -> Option<ShardAssignments> {
        let message = self.next_message()?;
        Some(ShardAssignments::decode_from_slice(&message).unwrap())
    }

    /// The error that the call ended with, with no response.
    fn unwrap_error(mut self) -> Status {
        assert_eq!(self.next_message(), None);
        self.ended.expect("the call has ended").unwrap_err()
    }
}

fn update(dispatcher: &ShardAssignmentsDispatcher, version: &ShardAssignments) {
    dispatcher.update(Rc::new(version.clone().into()));
}

/// The assignments of the namespace `default`, whose only shard, 1, `leader`
/// leads.
fn leading(leader: &str) -> ShardAssignments {
    assignments(&[("default", &[(1, leader)])])
}

/// The assignments of `namespaces`, each with the leaders of its shards.
fn assignments(namespaces: &[(&str, &[(i64, &str)])]) -> ShardAssignments {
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

#[test]
fn test_get_shard_assignments_skips_authority_validation_when_disabled() {
    let dispatcher = Rc::new(ShardAssignmentsDispatcher::new());
    let version = ShardAssignments {
        allowed_authorities: vec![b"expected-host:6648".to_vec()],
        ..leading("server1")
    };
    update(&dispatcher, &version);
    let mut client = Asking::get(&dispatcher, "");
    assert_eq!(client.next(), Some(leading("server1")));
}

/// The errors of the registration, and of a message that doesn't decode.
#[test]
fn test_get_shard_assignments_converts_register_error() {
    let dispatcher = Rc::new(ShardAssignmentsDispatcher::new());
    let get = |message| Asking::start(&dispatcher, message).unwrap_error();
    let expected = |error: ProtocolError| format!("{:?}", Status::from(error));
    let status = get(b"");
    assert_eq!(
        format!("{status:?}"),
        expected(ProtocolError::NotInitialized)
    );

    let version = ShardAssignments {
        allowed_authorities: vec![b"a:1".to_vec()],
        ..leading("server1")
    };
    update(&dispatcher, &version);
    // ShardAssignmentsRequest{Namespace: "x"}
    let status = get(b"\x0a\x01x");
    assert_eq!(
        format!("{status:?}"),
        expected(ProtocolError::NamespaceNotFound)
    );
    let error = ShardAssignmentsRequest::decode_from_slice(b"\xff").unwrap_err();
    let status = get(b"\xff");
    assert_eq!(format!("{status:?}"), format!("{:?}", decode_error(error)));
}

/// Go's TestShardAssignmentDispatcher_AddClient.
#[test]
fn test_get_shard_assignments_sends_each_version() {
    let dispatcher = Rc::new(ShardAssignmentsDispatcher::new());
    let first = assignments(&[("default", &[(0, "server1"), (1, "server2")])]);
    update(&dispatcher, &first);

    // Should get the whole assignment as they arrived from controller
    let mut client = Asking::get(&dispatcher, "default");
    assert_eq!(client.next(), Some(first));

    let second = assignments(&[("default", &[(0, "server1"), (1, "server3")])]);
    update(&dispatcher, &second);
    // Should get the assignment update as they arrived from controller
    assert_eq!(client.next(), Some(second.clone()));
    drop(client);

    // Should get the whole assignment with the update applied
    let mut client = Asking::get(&dispatcher, "default");
    assert_eq!(client.next(), Some(second));
}

/// Go's TestShardAssignmentDispatcher_MultipleNamespaces, and
/// TestShardAssignmentDispatcher_ClientAssignmentsDoNotIncludeAuthorities.
#[test]
fn test_get_shard_assignments_of_a_namespace() {
    let dispatcher = Rc::new(ShardAssignmentsDispatcher::new());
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
    update(&dispatcher, &version);

    let mut client = Asking::get(&dispatcher, "test-ns-1");
    let assigned = assignments(&[("test-ns-1", test_ns_1)]);
    assert_eq!(client.next(), Some(assigned));
    // If namespace is not passed, it will use "default"
    let mut client = Asking::get(&dispatcher, "");
    let assigned = assignments(&[("default", default)]);
    assert_eq!(client.next(), Some(assigned));
    // If the namespace is not valid, we'll get an error
    let status = Asking::get(&dispatcher, "non-valid-namespace").unwrap_error();
    let error = ProtocolError::from_status(&status);
    assert_eq!(error, Some(ProtocolError::NamespaceNotFound));
}

/// Go's `TestShardAssignmentDispatcher_BusyClientGetsLatestAssignments`: the
/// update that the handler waits to send goes out, and of those that arrive
/// meanwhile, only the latest.
#[test]
fn test_get_shard_assignments_busy_client_gets_latest_assignments() {
    let dispatcher = Rc::new(ShardAssignmentsDispatcher::new());
    update(&dispatcher, &leading("server1"));
    let mut client = Asking::get(&dispatcher, "default");
    for leader in ["server2", "server3", "server4", "server5"] {
        update(&dispatcher, &leading(leader));
        client.serve();
    }

    assert_eq!(client.next(), Some(leading("server1")));
    assert_eq!(client.next(), Some(leading("server2")));
    // The client is not cut off: it gets the latest one then
    assert_eq!(client.next(), Some(leading("server5")));
    assert_eq!(client.next(), None);
    assert!(client.ended.is_none());
}

/// A client that goes away leaves the others of its slot: one that waits for a
/// new version, and one that the slot is sending it.
#[test]
fn test_get_shard_assignments_client_gone() {
    let dispatcher = Rc::new(ShardAssignmentsDispatcher::new());
    update(&dispatcher, &leading("server1"));
    let [mut waiting, mut busy, mut other] = [(); 3].map(|()| Asking::get(&dispatcher, ""));
    assert_eq!(waiting.next(), Some(leading("server1")));
    assert_eq!(other.next(), Some(leading("server1")));
    update(&dispatcher, &leading("server2"));
    busy.serve();
    other.serve();
    drop((waiting, busy));
    update(&dispatcher, &leading("server3"));
    for leader in ["server2", "server3"] {
        assert_eq!(other.next(), Some(leading(leader)));
    }
}

/// The close of the server ends the streams, with `OK`. A client that comes
/// later gets the assignments first. The bytes are those of Go's server.
#[test]
fn test_get_shard_assignments_ends_when_the_server_closes() {
    let dispatcher = Rc::new(ShardAssignmentsDispatcher::new());
    update(&dispatcher, &leading("server1"));
    let before = Asking::start(&dispatcher, b"");
    assert!(before.ended.is_none());
    dispatcher.close();
    let after = Asking::start(&dispatcher, b"");
    let message = b"\x0a\x18\x0a\x07default\x12\x0d\x0a\x0b\x08\x01\x12\x07server1";
    for mut client in [before, after] {
        assert_eq!(client.next_message().as_deref(), Some(&message[..]));
        assert_eq!(client.next_message(), None);
        assert!(matches!(client.ended, Some(Ok(()))));
    }
}
