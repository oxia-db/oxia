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

use oxia_error::Status;
use oxia_proto::io::oxia::proto::v1::{
    NamespaceShardsAssignment, ShardAssignment, ShardAssignments,
};

use super::super::tests::{Fixture, POLICY, closes, eventually};
use super::*;
use crate::dataserver::HealthCheckPolicy;

/// The assignments of a namespace whose shard 0 is led by `leader`.
fn led_by(leader: &str) -> Rc<ShardAssignments> {
    let shard = ShardAssignment {
        shard: 0,
        leader: leader.into(),
        ..Default::default()
    };
    let namespace = NamespaceShardsAssignment {
        assignments: vec![shard],
        ..Default::default()
    };
    Rc::new(ShardAssignments {
        namespaces: [("default".to_owned(), namespace)].into(),
        ..Default::default()
    })
}

#[compio::test]
async fn test_data_server_controller_send_assignments_dispatch_with_retries_sends_updates() {
    let fixture = Fixture::new().await;
    let controller = fixture.start_available(POLICY).await;
    let assignments = &fixture.server.assignments;
    // The stream is open before there are any
    eventually(|| assignments.opened() == 1).await;
    for leader in ["leader-0", "leader-1"] {
        fixture.assignments.publish(led_by(leader));
        assert_eq!(assignments.update().await, *led_by(leader));
    }

    assignments.fail_next_send(Status::unavailable("failed to send"));
    fixture.assignments.publish(led_by("leader-2"));
    assert_eq!(assignments.update().await, *led_by("leader-2"));
    assert_eq!(assignments.opened(), 2);

    // A version that changes nothing isn't sent
    fixture.assignments.publish(led_by("leader-2"));
    oxia_rt::sleep(Duration::from_millis(5)).await;
    fixture.assignments.publish(led_by("leader-3"));
    assert_eq!(assignments.update().await, *led_by("leader-3"));
    closes(controller).await;
}

#[compio::test]
async fn test_data_server_controller_send_assignments_dispatch_with_retries_retries_latest_after_send_error()
 {
    let fixture = Fixture::new().await;
    let assignments = &fixture.server.assignments;
    assignments.fail_next_send(Status::unavailable("failed to send"));
    fixture.assignments.publish(led_by("leader-0"));
    let controller = fixture.start(POLICY);
    assert_eq!(assignments.update().await, *led_by("leader-0"));
    closes(controller).await;
}

/// The data server ends the stream while the connection and the assignments stay as they are: only the
/// end of the call tells.
#[compio::test]
async fn test_data_server_controller_send_assignments_dispatch_with_retries_reestablishes_stream_after_server_end()
 {
    let fixture = Fixture::new().await;
    fixture.assignments.publish(led_by("leader-0"));
    let controller = fixture.start(POLICY);
    let assignments = &fixture.server.assignments;
    assert_eq!(assignments.update().await, *led_by("leader-0"));
    assignments.end_stream();
    assert_eq!(assignments.update().await, *led_by("leader-0"));
    closes(controller).await;
}

/// The stream doesn't wait as long as the health checks before it opens again.
#[compio::test]
async fn test_data_server_controller_send_assignments_dispatch_with_retries_reestablishes_stream_without_slow_backoff()
 {
    let fixture = Fixture::new().await;
    fixture.assignments.publish(led_by("leader-0"));
    let controller = fixture.start(HealthCheckPolicy {
        retry_interval: Duration::from_secs(3600),
        ..POLICY
    });
    let assignments = &fixture.server.assignments;
    assert_eq!(assignments.update().await, *led_by("leader-0"));
    assignments.end_stream();
    assert_eq!(assignments.update().await, *led_by("leader-0"));
    closes(controller).await;
}

#[compio::test]
async fn test_data_server_controller_send_assignments_dispatch_with_retries_recovers_from_stream_rejection()
 {
    assert_recovers_from(Status::internal("the stream is rejected")).await;
}

/// A data server that isn't initialized yet rejects the stream, until it is.
#[compio::test]
async fn test_data_server_controller_send_assignments_dispatch_with_retries_waits_for_initialization()
 {
    assert_recovers_from(ProtocolError::NotInitialized.into()).await;
}

/// The stream that fails to open with `status` is opened again until it does, while the data server stays
/// available.
async fn assert_recovers_from(status: Status) {
    let fixture = Fixture::new().await;
    let assignments = &fixture.server.assignments;
    fixture.server.fail(status);
    fixture.assignments.publish(led_by("leader-0"));
    let controller = fixture.start_available(POLICY).await;
    eventually(|| assignments.opened() >= 2).await;
    assert_eq!(assignments.take_updates(), []);
    assert!(controller.is_available());

    fixture.server.recover();
    assert_eq!(assignments.update().await, *led_by("leader-0"));
    closes(controller).await;
}

/// The stream is opened once, right after the handshake, and not before it: the data server would reject
/// it, and get its assignments only after a retry.
#[compio::test]
async fn test_data_server_controller_send_assignments_dispatch_with_retries_sends_right_after_handshake()
 {
    let fixture = Fixture::new().await;
    let server = &fixture.server;
    server.fail(ProtocolError::NotInitialized.into());
    server.block_handshakes();
    fixture.assignments.publish(led_by("leader-0"));
    let controller = fixture.start(POLICY);
    eventually(|| server.handshakes() > 0).await;
    oxia_rt::sleep(Duration::from_millis(20)).await;

    server.recover();
    server.release_handshakes();
    assert_eq!(server.assignments.update().await, *led_by("leader-0"));
    assert_eq!(server.assignments.opened(), 1);
    closes(controller).await;
}

/// A data server that restarts gets its assignments after its next handshake.
#[compio::test]
async fn test_push_assignments_waits_for_the_handshake_after_a_restart() {
    let fixture = Fixture::new().await;
    fixture.assignments.publish(led_by("leader-0"));
    let controller = fixture.start(POLICY);
    let (server, assignments) = (&fixture.server, &fixture.server.assignments);
    assert_eq!(assignments.update().await, *led_by("leader-0"));

    let failure = Status::unavailable("connection refused");
    server.health.set(Err(failure));
    eventually(|| !controller.is_available()).await;
    assignments.end_stream();
    // Longer than the first wait before a retry
    oxia_rt::sleep(Duration::from_millis(250)).await;
    assert_eq!(assignments.opened(), 1);

    server.health.set(Ok(
        oxia_proto::grpc::health::v1::health_check_response::ServingStatus::SERVING,
    ));
    assert_eq!(assignments.update().await, *led_by("leader-0"));
    assert_eq!(assignments.opened(), 2);
    closes(controller).await;
}
