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

//! The tests of the scripted data servers.

use std::time::Duration;

use oxia_error::{ProtocolError, Status};
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::io::oxia::proto::v1::{DataServerIdentity, ShardAssignments};
use oxia_proto::replication::*;

use super::*;
use crate::error::CoordinatorError;
use crate::rpc::{AssignmentsStream, CoordinationProvider, HealthWatch};

/// A call that lasts longer than this waits.
const BLOCKED: Duration = Duration::from_millis(20);

#[compio::test]
async fn test_rpc_provider_handshake() {
    let servers = FakeDataServers::default();
    let (node, server) = data_server(&servers);
    let request = HandshakeRequest::default();
    // By default, the features of the current version
    let response = servers.handshake(&node, &request).await.unwrap();
    assert_eq!(
        response.status,
        HandshakeStatus::HANDSHAKE_STATUS_ALREADY_BOUND
    );
    let features = response.features_supported;
    assert!(features.contains(&Feature::FEATURE_RANGE_END_INCLUSIVE.into()));
    assert!(!features.contains(&Feature::FEATURE_UNKNOWN.into()));

    server.set_features(&[Feature::FEATURE_DB_CHECKSUM]);
    let response = servers.handshake(&node, &request).await.unwrap();
    assert_eq!(response.features_supported, [Feature::FEATURE_DB_CHECKSUM]);
    // One that is older than `Handshake` and than `GetInfo`
    server.set_handshake(Err(Status::unimplemented("handshake")));
    let error = servers.handshake(&node, &request).await.unwrap_err();
    assert!(
        matches!(error, CoordinatorError::CallFailed(_)),
        "{error:?}"
    );
    assert_eq!(server.handshakes(), 3);
}

/// Go's `TestRpcProviderHandshakeBlockedUntilContextDone`: a caller gives up by dropping its call.
#[compio::test]
async fn test_rpc_provider_handshake_blocked() {
    let servers = FakeDataServers::default();
    let (node, server) = data_server(&servers);
    let request = HandshakeRequest::default();
    server.block_handshakes();

    let blocked = oxia_rt::timeout(BLOCKED, servers.handshake(&node, &request)).await;
    assert!(blocked.is_err());
    assert_eq!(server.handshakes(), 1);

    let released = async {
        while server.handshakes() < 2 {
            oxia_rt::yield_now().await;
        }
        server.release_handshakes();
    };
    let (answered, ()) = futures_util::join!(servers.handshake(&node, &request), released);
    answered.unwrap();
}

#[compio::test]
async fn test_rpc_provider_calls_fail_on_failed_node() {
    let servers = FakeDataServers::default();
    let (node, server) = data_server(&servers);
    server.fail(Status::unavailable("test failure"));

    let request = NewTermRequest::default();
    assert_failed(&servers.new_term(&node, &request).await.unwrap_err());
    let request = BecomeLeaderRequest::default();
    assert_failed(&servers.become_leader(&node, &request).await.unwrap_err());
    let request = GetStatusRequest::default();
    assert_failed(&servers.get_status(&node, &request).await.unwrap_err());
    let request = DeleteShardRequest::default();
    assert_failed(&servers.delete_shard(&node, &request).await.unwrap_err());
    let request = AddFollowerRequest::default();
    assert_failed(&servers.add_follower(&node, &request).await.unwrap_err());
    let request = RemoveObserverRequest::default();
    assert_failed(&servers.remove_observer(&node, &request).await.unwrap_err());
    let request = FreezeShardRequest::default();
    assert_failed(&servers.freeze_shard(&node, &request).await.unwrap_err());
    let error = servers.push_shard_assignments(&node).await.err().unwrap();
    assert_failed(&error);
    assert_eq!(server.assignments.opened(), 1);
    // The handshakes and the health go on
    let handshake = HandshakeRequest::default();
    servers.handshake(&node, &handshake).await.unwrap();
    servers.check_health(&node).await.unwrap();

    server.recover();
    let response = servers.freeze_shard(&node, &request).await.unwrap();
    assert_eq!(response.head_offset, 0);
}

/// A server that hangs answers no call, until it recovers.
#[compio::test]
async fn test_rpc_provider_calls_wait_on_a_node_that_hangs() {
    let servers = FakeDataServers::default();
    let (node, server) = data_server(&servers);
    server.hang();

    let request = FreezeShardRequest::default();
    let call = oxia_rt::timeout(BLOCKED, servers.freeze_shard(&node, &request)).await;
    assert!(call.is_err());
    let request = HandshakeRequest::default();
    let call = oxia_rt::timeout(BLOCKED, servers.handshake(&node, &request)).await;
    assert!(call.is_err());
    let call = oxia_rt::timeout(BLOCKED, servers.check_health(&node)).await;
    assert!(call.is_err());
    let call = oxia_rt::timeout(BLOCKED, servers.watch_health(&node)).await;
    assert!(call.is_err());
    let call = oxia_rt::timeout(BLOCKED, servers.push_shard_assignments(&node)).await;
    assert!(call.is_err());

    server.recover();
    servers.handshake(&node, &request).await.unwrap();
}

/// Go's `TestRpcProviderCallsReturnOnContextDone`: a call that its caller drops takes no answer, which
/// the next one gets. One that has no answer fails after a while.
#[compio::test]
async fn test_rpc_provider_calls_without_an_answer() {
    let servers = FakeDataServers::default();
    let (node, server) = data_server(&servers);
    let request = GetStatusRequest::default();
    let dropped = oxia_rt::timeout(BLOCKED, servers.get_status(&node, &request)).await;
    assert!(dropped.is_err());

    let answer = get_status_response(2, oxia_proto::replication::ServingStatus::LEADER, 10, 9);
    server.get_status.answer(Ok(answer.clone()));
    let answered = servers.get_status(&node, &request).await.unwrap();
    assert_eq!(answered, answer);
    let error = servers.get_status(&node, &request).await.unwrap_err();
    assert!(
        matches!(error, CoordinatorError::DeadlineExceeded),
        "{error:?}"
    );
}

/// A test answers a request that it took, and each call gets the answer of its place.
#[compio::test]
async fn test_rpc_provider_answers_in_order() {
    let servers = FakeDataServers::default();
    let (node, server) = data_server(&servers);
    let new_term = |shard, term| NewTermRequest {
        shard,
        term,
        ..Default::default()
    };
    let (first, second) = (new_term(1, 5), new_term(2, 6));
    let answers = async {
        server.new_term.expect(1, 5).await;
        assert_eq!(server.new_term.request().await, new_term(2, 6));
        server.new_term.answer(Ok(new_term_response(4, 100)));
        let refused = ProtocolError::InvalidTerm;
        server.new_term.answer(Err(refused.into()));
    };
    let (first, second, ()) = futures_util::join!(
        servers.new_term(&node, &first),
        servers.new_term(&node, &second),
        answers
    );
    assert_eq!(first.unwrap(), new_term_response(4, 100));
    let error = second.unwrap_err();
    assert!(
        matches!(
            error,
            CoordinatorError::CallRefused(ProtocolError::InvalidTerm)
        ),
        "{error:?}"
    );

    server.delete_shard.answer(Ok(Default::default()));
    let request = DeleteShardRequest {
        shard: 1,
        term: 6,
        ..Default::default()
    };
    servers.delete_shard(&node, &request).await.unwrap();
    assert_eq!(server.delete_shard.take_requests(), [request]);
    assert_eq!(
        server.calls(),
        [
            "NewTerm shard=1 term=5",
            "NewTerm shard=2 term=6",
            "DeleteShard shard=1 term=6"
        ]
    );
}

#[compio::test]
async fn test_rpc_provider_become_leader_rejects_missing_features() {
    let servers = FakeDataServers::default();
    let (node, server) = data_server(&servers);
    server.set_enabled_features(&[Feature::FEATURE_DB_CHECKSUM]);

    let request = BecomeLeaderRequest::default();
    let error = servers.become_leader(&node, &request).await.unwrap_err();
    assert_unsupported(&error);
    let request = BecomeLeaderRequest {
        features_supported: vec![Feature::FEATURE_DB_CHECKSUM.into()],
        ..Default::default()
    };
    server.become_leader.answer(Ok(Default::default()));
    servers.become_leader(&node, &request).await.unwrap();

    // A follower whose features aren't known passes
    server.add_follower.answer(Ok(Default::default()));
    let request = AddFollowerRequest::default();
    servers.add_follower(&node, &request).await.unwrap();
    let request = AddFollowerRequest {
        follower_features: FollowerFeatures::default().into(),
        ..Default::default()
    };
    let error = servers.add_follower(&node, &request).await.unwrap_err();
    assert_unsupported(&error);
}

#[compio::test]
async fn test_rpc_provider_remove_observer_scripted_response() {
    let servers = FakeDataServers::default();
    let (node, server) = data_server(&servers);
    server
        .remove_observer
        .answer(Err(Status::unavailable("test failure")));

    let request = RemoveObserverRequest {
        shard: 1,
        term: 2,
        ..Default::default()
    };
    assert_failed(&servers.remove_observer(&node, &request).await.unwrap_err());
    server.remove_observer.expect(1, 2).await;
}

/// The streams of the assignments: one ends when the server ends it, when a send fails, or when the
/// next one opens. Go's `TestShardAssignmentClientEndStreamBeforeStart` too.
#[compio::test]
async fn test_shard_assignment_client() {
    let servers = FakeDataServers::default();
    let (node, server) = data_server(&servers);
    server.assignments.end_stream();
    let assignments = ShardAssignments::default();

    let stream = servers.push_shard_assignments(&node).await.unwrap();
    stream.send(&assignments).await.unwrap();
    assert_eq!(server.assignments.update().await, assignments);
    let waiting = oxia_rt::timeout(BLOCKED, stream.ended()).await;
    assert!(waiting.is_err());
    server.assignments.end_stream();
    assert!(matches!(
        stream.ended().await,
        CoordinatorError::StreamEnded
    ));
    stream.send(&assignments).await.unwrap_err();

    let stream = servers.push_shard_assignments(&node).await.unwrap();
    let status = Status::unavailable("test failure");
    server.assignments.fail_next_send(status);
    assert_failed(&stream.send(&assignments).await.unwrap_err());
    stream.ended().await;

    let stream = servers.push_shard_assignments(&node).await.unwrap();
    servers.push_shard_assignments(&node).await.unwrap();
    stream.ended().await;
    assert_eq!(server.assignments.opened(), 4);
    assert_eq!(server.assignments.take_updates(), []);
}

/// The checks and the watches of the health, together and apart.
#[compio::test]
async fn test_health_client() {
    let servers = FakeDataServers::default();
    let (node, server) = data_server(&servers);
    let watch = servers.watch_health(&node).await.unwrap();
    assert_eq!(watch.next_status().await.unwrap(), ServingStatus::SERVING);
    server.health.set(Ok(ServingStatus::NOT_SERVING));
    let status = watch.next_status().await.unwrap();
    assert_eq!(status, ServingStatus::NOT_SERVING);
    let status = servers.check_health(&node).await.unwrap();
    assert_eq!(status, ServingStatus::NOT_SERVING);

    // The checks alone
    server.health.set_checks(Ok(ServingStatus::SERVING));
    let waiting = oxia_rt::timeout(BLOCKED, watch.next_status()).await;
    assert!(waiting.is_err());
    let failure = Status::unavailable("test failure");
    server.health.fail_next_checks(failure.clone(), 1);
    assert_eq!(server.health.failing_checks(), 1);
    assert_failed(&servers.check_health(&node).await.unwrap_err());
    assert_eq!(server.health.failing_checks(), 0);
    let status = servers.check_health(&node).await.unwrap();
    assert_eq!(status, ServingStatus::SERVING);

    // The watches alone
    server.health.send_to_watches(&Err(failure));
    assert_failed(&watch.next_status().await.unwrap_err());
    let status = servers.check_health(&node).await.unwrap();
    assert_eq!(status, ServingStatus::SERVING);
    assert_eq!((server.health.checks(), server.health.watches()), (4, 1));
}

fn data_server(servers: &FakeDataServers) -> (DataServerIdentity, std::rc::Rc<FakeDataServer>) {
    let node = DataServerIdentity {
        internal: "node-0".to_owned(),
        ..Default::default()
    };
    let server = servers.get(&node);
    (node, server)
}

/// It is the failure that the test gave.
fn assert_failed(error: &CoordinatorError) {
    assert!(
        matches!(error, CoordinatorError::DataServerUnavailable(status) if status.message() == "test failure"),
        "{error:?}"
    );
}

fn assert_unsupported(error: &CoordinatorError) {
    assert!(
        matches!(
            error,
            CoordinatorError::CallRefused(ProtocolError::UnsupportedFeatures)
        ),
        "{error:?}"
    );
}
