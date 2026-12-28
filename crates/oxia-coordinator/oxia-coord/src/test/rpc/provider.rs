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

use std::cell::{Cell, RefCell};
use std::io::{Read, Write};
use std::net::TcpListener;

use bytes::Bytes;
use grpc_compio::server::{Call, Service};
use oxia_error::ProtocolError;
use oxia_proto::replication::{CoordinationShardAssignmentsResponse, EntryId, Feature};
use oxia_rpc::tests::TestServer;

use super::*;

/// An address that isn't `host:port`: the provider fails before it sends anything.
const INVALID_TARGET: &str = "invalid\x7f://target";

#[compio::test]
async fn test_controller_rpc_provider_calls_reach_data_server() {
    let (server, fake, node) = start().await;
    let provider = GrpcCoordinationProvider::new(None, "instance-0".to_owned());

    let request = NewTermRequest {
        shard: 1,
        term: 2,
        ..Default::default()
    };
    let response = provider.new_term(&node, &request).await.unwrap();
    assert_eq!(response.head_entry_id.term, 2);
    let request = BecomeLeaderRequest::default();
    provider.become_leader(&node, &request).await.unwrap();
    let request = AddFollowerRequest::default();
    provider.add_follower(&node, &request).await.unwrap();
    let request = GetStatusRequest::default();
    let response = provider.get_status(&node, &request).await.unwrap();
    assert_eq!(response.term, 7);
    let request = DeleteShardRequest::default();
    provider.delete_shard(&node, &request).await.unwrap();
    let request = RemoveObserverRequest::default();
    provider.remove_observer(&node, &request).await.unwrap();
    let request = FreezeShardRequest::default();
    let response = provider.freeze_shard(&node, &request).await.unwrap();
    assert_eq!(response.head_offset, 5);
    let request = HandshakeRequest {
        instance_id: "instance-0".into(),
        ..Default::default()
    };
    let response = provider.handshake(&node, &request).await.unwrap();
    assert_eq!(response.status, HandshakeStatus::HANDSHAKE_STATUS_BOUND);
    let status = provider.check_health(&node).await.unwrap();
    assert_eq!(status, ServingStatus::SERVING);
    let stream = provider.push_shard_assignments(&node).await.unwrap();
    for _ in 0..2 {
        stream.send(&ShardAssignments::default()).await.unwrap();
    }
    stream.ended().await;
    let watch = provider.watch_health(&node).await.unwrap();
    assert_eq!(watch.next_status().await.unwrap(), ServingStatus::SERVING);

    // Each names the instance, and has a limit but for the three that last
    let calls = fake.calls.take();
    let limited = |method: &str| {
        let calls: Vec<_> = calls.iter().filter(|call| call.method == method).collect();
        assert_eq!(calls.len(), 1, "{method}");
        assert_eq!(calls[0].instance_id.as_deref(), Some("instance-0"));
        calls[0].has_limit
    };
    for method in [
        NEW_TERM,
        ADD_FOLLOWER,
        GET_STATUS,
        DELETE_SHARD,
        REMOVE_OBSERVER,
        FREEZE_SHARD,
        HANDSHAKE,
        HEALTH_CHECK,
    ] {
        assert!(limited(method), "{method}");
    }
    for method in [BECOME_LEADER, PUSH_SHARD_ASSIGNMENTS, HEALTH_WATCH] {
        assert!(!limited(method), "{method}");
    }
    provider.close();
    server.close().await;
}

#[compio::test]
async fn test_controller_rpc_provider_calls_fail_on_invalid_target() {
    let provider = GrpcCoordinationProvider::new(None, "instance-0".to_owned());
    let node = node_at(INVALID_TARGET.to_owned());

    let error = provider.push_shard_assignments(&node).await.unwrap_err();
    assert_invalid(&error);
    let error = provider.new_term(&node, &NewTermRequest::default()).await;
    assert_invalid(&error.unwrap_err());
    let request = BecomeLeaderRequest::default();
    let error = provider.become_leader(&node, &request).await;
    assert_invalid(&error.unwrap_err());
    let request = AddFollowerRequest::default();
    let error = provider.add_follower(&node, &request).await;
    assert_invalid(&error.unwrap_err());
    let request = GetStatusRequest::default();
    let error = provider.get_status(&node, &request).await;
    assert_invalid(&error.unwrap_err());
    let request = HandshakeRequest::default();
    let error = provider.handshake(&node, &request).await;
    assert_invalid(&error.unwrap_err());
    let request = DeleteShardRequest::default();
    let error = provider.delete_shard(&node, &request).await;
    assert_invalid(&error.unwrap_err());
    let request = RemoveObserverRequest::default();
    let error = provider.remove_observer(&node, &request).await;
    assert_invalid(&error.unwrap_err());
    let request = FreezeShardRequest::default();
    let error = provider.freeze_shard(&node, &request).await;
    assert_invalid(&error.unwrap_err());
    assert_invalid(&provider.check_health(&node).await.unwrap_err());
    assert_invalid(&provider.watch_health(&node).await.unwrap_err());
}

/// The calls hold their gRPC futures on the heap: inline, each was 4 to 5.5 KB, and the futures of
/// the elections and splits above them overflowed the 2 MiB stack of a thread as they were spawned.
#[compio::test]
async fn test_controller_rpc_provider_calls_are_small() {
    const LIMIT: usize = 2048;
    let provider = GrpcCoordinationProvider::new(None, "instance-0".to_owned());
    let node = node_at(INVALID_TARGET.to_owned());
    let (new_term, become_leader) = (NewTermRequest::default(), BecomeLeaderRequest::default());
    let (add_follower, get_status) = (AddFollowerRequest::default(), GetStatusRequest::default());
    let (delete_shard, handshake) = (DeleteShardRequest::default(), HandshakeRequest::default());
    let remove_observer = RemoveObserverRequest::default();
    let freeze_shard = FreezeShardRequest::default();

    let sizes = [
        (
            "push_shard_assignments",
            size_of_val(&provider.push_shard_assignments(&node)),
        ),
        (
            "new_term",
            size_of_val(&provider.new_term(&node, &new_term)),
        ),
        (
            "become_leader",
            size_of_val(&provider.become_leader(&node, &become_leader)),
        ),
        (
            "add_follower",
            size_of_val(&provider.add_follower(&node, &add_follower)),
        ),
        (
            "get_status",
            size_of_val(&provider.get_status(&node, &get_status)),
        ),
        (
            "delete_shard",
            size_of_val(&provider.delete_shard(&node, &delete_shard)),
        ),
        (
            "handshake",
            size_of_val(&provider.handshake(&node, &handshake)),
        ),
        (
            "remove_observer",
            size_of_val(&provider.remove_observer(&node, &remove_observer)),
        ),
        (
            "freeze_shard",
            size_of_val(&provider.freeze_shard(&node, &freeze_shard)),
        ),
        ("check_health", size_of_val(&provider.check_health(&node))),
        ("watch_health", size_of_val(&provider.watch_health(&node))),
    ];
    for (call, size) in sizes {
        assert!(size <= LIMIT, "the future of {call} takes {size} bytes");
    }
}

#[compio::test]
async fn test_controller_rpc_provider_handshake_falls_back_to_get_info() {
    let (server, fake, node) = start().await;
    fake.fail(HANDSHAKE, Status::unimplemented("handshake"));
    let provider = GrpcCoordinationProvider::new(None, "instance-0".to_owned());

    let request = HandshakeRequest::default();
    let response = provider.handshake(&node, &request).await.unwrap();
    assert_eq!(
        response.status,
        HandshakeStatus::HANDSHAKE_STATUS_ALREADY_BOUND
    );
    assert_eq!(response.features_supported, [Feature::FEATURE_DB_CHECKSUM]);
    provider.close();
    server.close().await;
}

#[compio::test]
async fn test_controller_rpc_provider_handshake_fallback_get_info_fails() {
    let (server, fake, node) = start().await;
    fake.fail(HANDSHAKE, Status::unimplemented("handshake"));
    fake.fail(GET_INFO, Status::unavailable("get info"));
    let provider = GrpcCoordinationProvider::new(None, "instance-0".to_owned());

    let request = HandshakeRequest::default();
    let error = provider.handshake(&node, &request).await.unwrap_err();
    assert_unavailable(&error);
    // Only an older server is asked again
    fake.fail(HANDSHAKE, Status::internal("handshake"));
    let error = provider.handshake(&node, &request).await.unwrap_err();
    assert!(
        matches!(&error, CoordinatorError::CallFailed(status) if status.code() == Code::Internal),
        "{error:?}"
    );
    provider.close();
    server.close().await;
}

/// The errors that a data server answers with, and an answer that doesn't decode.
#[compio::test]
async fn test_controller_rpc_provider_errors_of_the_data_server() {
    let (server, fake, node) = start().await;
    let provider = GrpcCoordinationProvider::new(None, "instance-0".to_owned());
    let request = GetStatusRequest::default();

    fake.fail(GET_STATUS, ProtocolError::NodeIsNotMember.into());
    let error = provider.get_status(&node, &request).await.unwrap_err();
    assert!(
        matches!(
            error,
            CoordinatorError::CallRefused(ProtocolError::NodeIsNotMember)
        ),
        "{error:?}"
    );
    fake.undecodable.set(true);
    let request = NewTermRequest::default();
    let error = provider.new_term(&node, &request).await.unwrap_err();
    assert!(
        matches!(&error, CoordinatorError::CallFailed(status) if status.code() == Code::Internal),
        "{error:?}"
    );
    provider.close();
    server.close().await;
}

/// The assignments go to the server in their order, and the one that sends them sees the end of the
/// stream while it has nothing to send.
#[compio::test]
async fn test_controller_rpc_provider_push_shard_assignments() {
    let (server, fake, node) = start().await;
    let provider = GrpcCoordinationProvider::new(None, "instance-0".to_owned());

    let stream = provider.push_shard_assignments(&node).await.unwrap();
    for _ in 0..2 {
        stream.send(&ShardAssignments::default()).await.unwrap();
    }
    // The server answers, and ends the call, after the second
    assert!(matches!(
        stream.ended().await,
        CoordinatorError::StreamEnded
    ));
    assert_eq!(fake.assignments.get(), 2);
    let sent = stream.send(&ShardAssignments::default()).await;
    assert!(
        matches!(sent, Err(CoordinatorError::StreamEnded)),
        "{sent:?}"
    );

    // One that isn't bound to the coordinator yet refuses the stream: whoever waits for its end hears why,
    // and whoever only sends
    fake.fail(PUSH_SHARD_ASSIGNMENTS, ProtocolError::NotInitialized.into());
    let stream = provider.push_shard_assignments(&node).await.unwrap();
    let ended = stream.ended().await;
    let stream = provider.push_shard_assignments(&node).await.unwrap();
    let sent = loop {
        if let Err(error) = stream.send(&ShardAssignments::default()).await {
            break error;
        }
        oxia_rt::yield_now().await;
    };
    for error in [ended, sent] {
        assert!(
            matches!(
                error,
                CoordinatorError::CallRefused(ProtocolError::NotInitialized)
            ),
            "{error:?}"
        );
    }
    provider.close();
    server.close().await;
}

/// A server that says that it doesn't serve is heard, by a check and by a watch, which ends with the
/// stream. A status that this version doesn't know isn't `SERVING`.
#[compio::test]
async fn test_controller_rpc_provider_health() {
    let (server, fake, node) = start().await;
    let provider = GrpcCoordinationProvider::new(None, "instance-0".to_owned());

    fake.health.set(ServingStatus::NOT_SERVING as i32);
    let status = provider.check_health(&node).await.unwrap();
    assert_eq!(status, ServingStatus::NOT_SERVING);
    let watch = provider.watch_health(&node).await.unwrap();
    let status = watch.next_status().await.unwrap();
    assert_eq!(status, ServingStatus::NOT_SERVING);
    let ended = watch.next_status().await;
    assert!(
        matches!(ended, Err(CoordinatorError::StreamEnded)),
        "{ended:?}"
    );
    fake.health.set(99);
    let status = provider.check_health(&node).await.unwrap();
    assert_eq!(status, ServingStatus::UNKNOWN);
    provider.close();
    server.close().await;
}

/// Closed, the provider cancels the calls that are left, which says nothing of their server.
#[compio::test]
async fn test_controller_rpc_provider_close_cancels_the_calls() {
    let (server, _fake, node) = start().await;
    let provider = GrpcCoordinationProvider::new(None, "instance-0".to_owned());

    let stream = provider.push_shard_assignments(&node).await.unwrap();
    provider.close();
    assert!(matches!(
        stream.ended().await,
        CoordinatorError::CallCancelled
    ));
    let sent = stream.send(&ShardAssignments::default()).await;
    assert!(
        matches!(sent, Err(CoordinatorError::CallCancelled)),
        "{sent:?}"
    );
    server.close().await;
}

/// A server whose port refuses the connection is unavailable, and so is one whose connection breaks
/// under a call.
#[compio::test]
async fn test_controller_rpc_provider_calls_to_a_server_that_is_gone() {
    let provider = GrpcCoordinationProvider::new(None, "instance-0".to_owned());
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let node = node_at(listener.local_addr().unwrap().to_string());
    let killed = std::thread::spawn(move || {
        let (mut connection, _) = listener.accept().unwrap();
        // The empty SETTINGS of a server of HTTP/2, which takes the calls then
        connection.write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0]).unwrap();
        let _ = connection.read(&mut [0; 1024]).unwrap();
    });

    let request = BecomeLeaderRequest::default();
    let error = provider.become_leader(&node, &request).await.unwrap_err();
    assert_unavailable(&error);
    killed.join().unwrap();

    // Nothing listens there any more
    assert_unavailable(&provider.check_health(&node).await.unwrap_err());
    provider.close();
}

fn assert_invalid(error: &CoordinatorError) {
    assert!(
        matches!(error, CoordinatorError::CallFailed(status) if status.code() == Code::InvalidArgument),
        "{error:?}"
    );
}

fn assert_unavailable(error: &CoordinatorError) {
    assert!(
        matches!(error, CoordinatorError::DataServerUnavailable(_)),
        "{error:?}"
    );
}

/// A call that the server got.
struct Received {
    method: String,
    instance_id: Option<String>,
    /// Whether its client limits it.
    has_limit: bool,
}

/// The coordination and the health of a data server, which answer as Go's `fakeCoordinationServer`.
#[derive(Default)]
struct FakeCoordinationServer {
    calls: RefCell<Vec<Received>>,
    failures: RefCell<Vec<(&'static str, Status)>>,
    /// Whether the answers don't decode.
    undecodable: Cell<bool>,
    /// How many assignments came.
    assignments: Cell<usize>,
    /// The status of its health: 0 for `SERVING`.
    health: Cell<i32>,
}

impl FakeCoordinationServer {
    /// Fails the calls of `method` with `status` from now on.
    fn fail(&self, method: &'static str, status: Status) {
        let mut failures = self.failures.borrow_mut();
        failures.retain(|(failed, _)| *failed != method);
        failures.push((method, status));
    }

    async fn serve(&self, mut call: Call) -> Result<(), Status> {
        let method = call.path().to_owned();
        let header = |name| call.headers().get(name).map(|v| v.to_str().unwrap().into());
        self.calls.borrow_mut().push(Received {
            instance_id: header(METADATA_INSTANCE_ID),
            has_limit: call.headers().contains_key("grpc-timeout"),
            method: method.clone(),
        });
        let failures = self.failures.borrow().clone();
        if let Some((_, status)) = failures.into_iter().find(|(failed, _)| *failed == method) {
            return Err(status);
        }
        if method == PUSH_SHARD_ASSIGNMENTS {
            while self.assignments.get() < 2 && call.requests.message().await?.is_some() {
                self.assignments.set(self.assignments.get() + 1);
            }
            let response = CoordinationShardAssignmentsResponse::default();
            return call
                .responses
                .send_message(response.encode_to_bytes())
                .await;
        }
        let request = call.requests.single().await?;
        let response = if self.undecodable.get() {
            Bytes::from_static(b"\xff")
        } else {
            self.answer(&method, &request)
        };
        call.responses.send_message(response).await
    }

    fn answer(&self, method: &str, request: &[u8]) -> Bytes {
        match method {
            NEW_TERM => {
                let request = NewTermRequest::decode_from_slice(request).unwrap();
                let head = EntryId {
                    term: request.term,
                    ..Default::default()
                };
                let response = NewTermResponse {
                    head_entry_id: head.into(),
                    ..Default::default()
                };
                response.encode_to_bytes()
            }
            GET_STATUS => {
                let response = GetStatusResponse {
                    term: 7,
                    ..Default::default()
                };
                response.encode_to_bytes()
            }
            FREEZE_SHARD => {
                let response = FreezeShardResponse {
                    head_offset: 5,
                    ..Default::default()
                };
                response.encode_to_bytes()
            }
            HANDSHAKE => {
                let response = HandshakeResponse {
                    status: HandshakeStatus::HANDSHAKE_STATUS_BOUND.into(),
                    ..Default::default()
                };
                response.encode_to_bytes()
            }
            GET_INFO => {
                let response = GetInfoResponse {
                    features_supported: vec![Feature::FEATURE_DB_CHECKSUM.into()],
                    ..Default::default()
                };
                response.encode_to_bytes()
            }
            HEALTH_CHECK | HEALTH_WATCH => {
                let status = match self.health.get() {
                    0 => ServingStatus::SERVING.into(),
                    status => status.into(),
                };
                let response = HealthCheckResponse {
                    status,
                    ..Default::default()
                };
                response.encode_to_bytes()
            }
            // The empty responses
            _ => Bytes::new(),
        }
    }
}

impl Service for FakeCoordinationServer {
    async fn call(&self, call: Call) -> Status {
        let served = self.serve(call).await;
        served.err().unwrap_or_else(|| Status::ok(""))
    }
}

fn node_at(internal: String) -> DataServerIdentity {
    DataServerIdentity {
        internal,
        ..Default::default()
    }
}

/// Starts a data server on a port of 127.0.0.1.
async fn start() -> (TestServer, Rc<FakeCoordinationServer>, DataServerIdentity) {
    let fake = Rc::new(FakeCoordinationServer::default());
    let server = TestServer::start(Rc::clone(&fake)).await;
    let node = node_at(format!("127.0.0.1:{}", server.port()));
    (server, fake, node)
}
