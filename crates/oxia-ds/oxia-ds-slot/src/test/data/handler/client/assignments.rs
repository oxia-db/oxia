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

//! `GetShardAssignments`, over the assignments of a slot, which the tests
//! change and close.

use std::rc::Rc;
use std::sync::Arc;
use std::task::Poll;

use buffa::Message;
use bytes::Bytes;
use grpc_compio::Request;
use oxia_ds_db::tests::poll_now;
use oxia_ds_shard::tests::Env;
use oxia_error::{Code, ProtocolError, Status};
use oxia_proto::io::oxia::proto::v1::{ShardAssignments, ShardAssignmentsRequest};
use oxia_proto::replication::KeySortingType;
use oxia_proto::services::v1::oxia_client_server::OxiaClient;
use oxia_sharding::generate_assignments;
use oxia_stream::ReplyStream;

use super::fixtures::{next_reply, service, view};
use grpc_compio::server::SlotContext;

use crate::assignments::{Assignments, SlotAssignments};
use crate::data::handler::client::ClientService;
use crate::initial::CalledAuthority;
use crate::tests::fixtures::{Start, TestData, assignments, leading, on_data_slot, stop};

/// A client on `a:1` that asks for the assignments, and its call. The transport takes a reply once
/// the client took the one before.
struct Asking {
    stream: ReplyStream,
    /// The reply that the transport took.
    taken: Option<Bytes>,
    ended: Option<Result<(), Status>>,
}

impl Asking {
    fn start(slot_assignments: &Rc<SlotAssignments>, message: &'static [u8]) -> Self {
        Self::start_from(slot_assignments, message, Some("a:1"))
    }

    /// One that names `authority`.
    fn start_from(
        slot_assignments: &Rc<SlotAssignments>,
        message: &'static [u8],
        authority: Option<&str>,
    ) -> Self {
        Self::start_with(slot_assignments, Bytes::from_static(message), authority)
    }

    fn start_with(
        slot_assignments: &Rc<SlotAssignments>,
        message: Bytes,
        authority: Option<&str>,
    ) -> Self {
        let service = ClientService {
            assignments: Rc::clone(slot_assignments),
            ..service(&Env::new().director, SlotAssignments::new())
        };
        let mut request = Request::new(view(message));
        let authority = CalledAuthority(authority.map(str::to_owned));
        request.extensions_mut().insert(authority);
        let mut asking = Asking {
            stream: match poll_now(service.get_shard_assignments(request)) {
                Poll::Ready(answered) => answered.unwrap().into_inner(),
                Poll::Pending => panic!("it waits for nothing"),
            },
            taken: None,
            ended: None,
        };
        asking.serve();
        asking
    }

    /// Asks for the assignments of `namespace`.
    fn get(slot_assignments: &Rc<SlotAssignments>, namespace: &str) -> Self {
        let request = ShardAssignmentsRequest {
            namespace: namespace.as_bytes().to_vec(),
            ..Default::default()
        };
        Self::start_with(slot_assignments, request.encode_to_bytes(), Some("a:1"))
    }

    /// Has the transport take the next reply, if it has none.
    fn serve(&mut self) {
        if self.taken.is_none()
            && self.ended.is_none()
            && let Poll::Ready(next) = poll_now(next_reply(&mut self.stream))
        {
            match next {
                Some(Ok(reply)) => self.taken = Some(reply),
                Some(Err(status)) => self.ended = Some(Err(status)),
                None => self.ended = Some(Ok(())),
            }
        }
    }

    /// The next response, or None if there is none now.
    fn next_message(&mut self) -> Option<Bytes> {
        self.serve();
        let message = self.taken.take();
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

fn update(slot_assignments: &SlotAssignments, version: &ShardAssignments) {
    slot_assignments.update(Arc::new(version.clone().into()));
}

#[test]
fn test_get_shard_assignments_skips_authority_validation_when_disabled() {
    let slot_assignments = Rc::new(SlotAssignments::new());
    let version = ShardAssignments {
        allowed_authorities: vec![b"expected-host:6648".to_vec()],
        ..leading("server1")
    };
    update(&slot_assignments, &version);
    let mut client = Asking::get(&slot_assignments, "");
    assert_eq!(client.next(), Some(leading("server1")));
}

/// The errors of the registration.
#[test]
fn test_get_shard_assignments_converts_register_error() {
    let slot_assignments = Rc::new(SlotAssignments::new());
    let get = |message| Asking::start(&slot_assignments, message).unwrap_error();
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
    update(&slot_assignments, &version);
    // ShardAssignmentsRequest{Namespace: "x"}
    let status = get(b"\x0a\x01x");
    assert_eq!(
        format!("{status:?}"),
        expected(ProtocolError::NamespaceNotFound)
    );
}

/// Go's TestShardAssignmentDispatcher_AddClient.
#[test]
fn test_get_shard_assignments_sends_each_version() {
    let slot_assignments = Rc::new(SlotAssignments::new());
    let first = assignments(&[("default", &[(0, "server1"), (1, "server2")])]);
    update(&slot_assignments, &first);

    // Should get the whole assignment as they arrived from controller
    let mut client = Asking::get(&slot_assignments, "default");
    assert_eq!(client.next(), Some(first));

    let second = assignments(&[("default", &[(0, "server1"), (1, "server3")])]);
    update(&slot_assignments, &second);
    // Should get the assignment update as they arrived from controller
    assert_eq!(client.next(), Some(second.clone()));
    drop(client);

    // Should get the whole assignment with the update applied
    let mut client = Asking::get(&slot_assignments, "default");
    assert_eq!(client.next(), Some(second));
}

/// Go's TestShardAssignmentDispatcher_MultipleNamespaces, and
/// TestShardAssignmentDispatcher_ClientAssignmentsDoNotIncludeAuthorities.
#[test]
fn test_get_shard_assignments_of_a_namespace() {
    let slot_assignments = Rc::new(SlotAssignments::new());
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
    update(&slot_assignments, &version);

    let mut client = Asking::get(&slot_assignments, "test-ns-1");
    let assigned = assignments(&[("test-ns-1", test_ns_1)]);
    assert_eq!(client.next(), Some(assigned));
    // If namespace is not passed, it will use "default"
    let mut client = Asking::get(&slot_assignments, "");
    let assigned = assignments(&[("default", default)]);
    assert_eq!(client.next(), Some(assigned));
    // If the namespace is not valid, we'll get an error
    let status = Asking::get(&slot_assignments, "non-valid-namespace").unwrap_error();
    let error = ProtocolError::from_status(&status);
    assert_eq!(error, Some(ProtocolError::NamespaceNotFound));
}

/// Go's `TestShardAssignmentDispatcher_BusyClientGetsLatestAssignments`: a client
/// that is busy with a version gets the latest one next, not those in between.
#[test]
fn test_get_shard_assignments_busy_client_gets_latest_assignments() {
    let slot_assignments = Rc::new(SlotAssignments::new());
    update(&slot_assignments, &leading("server1"));
    let mut client = Asking::get(&slot_assignments, "default");
    for leader in ["server2", "server3", "server4", "server5"] {
        update(&slot_assignments, &leading(leader));
        client.serve();
    }

    assert_eq!(client.next(), Some(leading("server1")));
    // The client is not cut off: it gets the latest one then
    assert_eq!(client.next(), Some(leading("server5")));
    assert_eq!(client.next(), None);
    assert!(client.ended.is_none());
}

/// A client that goes away leaves the others of its slot: one that waits for a
/// new version, and one that the slot is sending it.
#[test]
fn test_get_shard_assignments_client_gone() {
    let slot_assignments = Rc::new(SlotAssignments::new());
    update(&slot_assignments, &leading("server1"));
    let [mut waiting, mut busy, mut other] = [(); 3].map(|()| Asking::get(&slot_assignments, ""));
    assert_eq!(waiting.next(), Some(leading("server1")));
    assert_eq!(other.next(), Some(leading("server1")));
    update(&slot_assignments, &leading("server2"));
    busy.serve();
    other.serve();
    drop((waiting, busy));
    update(&slot_assignments, &leading("server3"));
    for leader in ["server2", "server3"] {
        assert_eq!(other.next(), Some(leading(leader)));
    }
}

/// The assignments of a server that has one initial shard.
fn standalone() -> Rc<SlotAssignments> {
    let slot_assignments = Rc::new(SlotAssignments::new());
    let message = generate_assignments(1, KeySortingType::UNKNOWN);
    slot_assignments.update(Arc::new(Assignments::standalone(message)));
    slot_assignments
}

/// A server that has initial shards sends the client's own authority as the leader, so it refuses a client that
/// carries none, once it has found the namespace.
#[test]
fn test_shard_assignment_dispatcher_standalone_register_without_authority() {
    let ask = |message| Asking::start_from(&standalone(), message, None).unwrap_error();
    let status = ask(b"");
    assert_eq!(status.code(), Code::Internal);
    assert_eq!(status.message(), "oxia: authority not identified");
    assert_eq!(ProtocolError::from_status(&status), None);
    let unknown = ProtocolError::from_status(&ask(b"\x0a\x05other"));
    assert_eq!(unknown, Some(ProtocolError::NamespaceNotFound));
}

#[test]
fn test_shard_assignment_dispatcher_register_for_updates_invalid_authority() {
    let authority = Some("http://server1:6648");
    let status = Asking::start_from(&standalone(), b"", authority).unwrap_error();
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(
        status.message(),
        r#"oxia: invalid authority address: authority address "http://server1:6648" must not contain a scheme"#
    );
    assert_eq!(ProtocolError::from_status(&status), None);
}

/// The close of the server ends the streams, with `OK`. A client that comes
/// later gets the assignments first. The bytes are those of Go's server.
#[test]
fn test_get_shard_assignments_ends_when_the_server_closes() {
    let slot_assignments = Rc::new(SlotAssignments::new());
    update(&slot_assignments, &leading("server1"));
    let before = Asking::start(&slot_assignments, b"");
    assert!(before.ended.is_none());
    slot_assignments.close();
    let after = Asking::start(&slot_assignments, b"");
    let message = b"\x0a\x18\x0a\x07default\x12\x0d\x0a\x0b\x08\x01\x12\x07server1";
    for mut client in [before, after] {
        assert_eq!(client.next_message().as_deref(), Some(&message[..]));
        assert_eq!(client.next_message(), None);
        assert!(matches!(client.ended, Some(Ok(()))));
    }
}

/// The service of a slot has the shards and the assignments of the slot.
#[compio::test]
async fn test_client_service_has_the_shards_of_its_slot() {
    let check = async |slot_ctx: &SlotContext<TestData>| {
        let (service, slot) = (ClientService::new(slot_ctx), slot_ctx.local());
        assert!(Rc::ptr_eq(&service.director, &slot.director));
        assert!(Rc::ptr_eq(&service.assignments, &slot.assignments));
    };
    on_data_slot(Start::Bound, check, stop).await;
}
