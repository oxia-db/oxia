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
use oxia_metrics::gather;
use oxia_proto::replication::{Feature, HandshakeResponse};

use super::super::tests::{Event, Fixture, POLICY, closes, eventually, identity};
use super::*;
use crate::dataserver::HealthCheckPolicy;

const HOUR: Duration = Duration::from_secs(3600);

/// One that probes a data server that answers once only, so that nothing but its watch, and the probe that
/// verifies a watch that broke, can make it unavailable.
const SLOW_PING: HealthCheckPolicy = HealthCheckPolicy {
    interval: HOUR,
    ..POLICY
};

#[compio::test]
async fn test_data_server_controller_health_ping_with_retries_tracks_serving_status() {
    let fixture = Fixture::new().await;
    let controller = fixture.start_available(POLICY).await;
    let health = &fixture.server.health;

    // It never failed
    assert_eq!(controller.back_since(), None);

    health.set(Ok(ServingStatus::NOT_SERVING));
    assert_eq!(fixture.event().await, fixture.unavailable());
    assert!(!controller.is_available());
    assert_eq!(controller.back_since(), None);

    health.set(Ok(ServingStatus::SERVING));
    eventually(|| controller.is_available()).await;
    assert!(controller.back_since().is_some());

    health.set(Err(Status::unavailable("failed to connect")));
    assert_eq!(fixture.event().await, fixture.unavailable());
    assert!(!controller.is_available());
    closes(controller).await;
}

#[compio::test]
async fn test_data_server_controller_health_ping_with_retries_tolerates_transient_failures() {
    let fixture = Fixture::new().await;
    let controller = fixture.start_available(POLICY).await;
    let health = &fixture.server.health;
    // Twice in a row, with an answer between them, which starts the count again
    for _ in 0..2 {
        let failure = Status::deadline_exceeded("context deadline exceeded");
        health.fail_next_checks(failure, 2);
        eventually(|| health.failing_checks() == 0).await;
        let checks = health.checks();
        eventually(|| health.checks() > checks).await;
        // It may have restarted between two probes
        assert_eq!(fixture.event().await, fixture.maybe_restarted());
    }
    assert_eq!(fixture.events(), []);
    assert!(controller.is_available());
    closes(controller).await;
}

/// The owner hears of each check that fails once the data server is unavailable, which it becomes once.
#[compio::test]
async fn test_ping_health_tells_that_a_data_server_keeps_failing() {
    let fixture = Fixture::new().await;
    let controller = fixture.start_available(POLICY).await;
    let health = &fixture.server.health;
    health.set(Err(Status::unavailable("gone")));
    assert_eq!(fixture.event().await, fixture.unavailable());
    let (checks, failures) = (health.checks(), fixture.failures());
    eventually(|| fixture.failures() >= failures + 3).await;
    // Those below the threshold don't count, as before
    assert!(fixture.failures() - failures <= health.checks() - checks);
    assert_eq!(fixture.events(), []);

    health.set(Ok(ServingStatus::SERVING));
    eventually(|| controller.is_available()).await;
    let failures = fixture.failures();
    let checks = health.checks();
    eventually(|| health.checks() >= checks + 3).await;
    assert_eq!(fixture.failures(), failures);
    closes(controller).await;
}

/// Without a watch, the ping alone fails a data server that says that it doesn't serve, at the first answer.
/// The watch is opened as soon as it can be.
#[compio::test]
async fn test_data_server_controller_health_ping_with_retries_fails_not_serving_data_server() {
    let fixture = Fixture::new().await;
    let health = &fixture.server.health;
    health.refuse_watches(Some(Status::unavailable("watch not available")));
    let controller = fixture.start(HealthCheckPolicy {
        failure_threshold: u32::MAX,
        ..POLICY
    });
    assert_eq!(fixture.event().await, fixture.discovered());
    health.set_checks(Ok(ServingStatus::NOT_SERVING));
    assert_eq!(fixture.event().await, fixture.unavailable());
    assert!(!controller.is_available());

    health.refuse_watches(None);
    eventually(|| health.watches() == 1).await;
    closes(controller).await;
}

/// Go's pool closes a connection that is dead, whose probes are cancelled: they count as failures, and the
/// next round is on another connection.
#[compio::test]
async fn test_data_server_controller_health_ping_with_retries_survives_closed_connection() {
    let fixture = Fixture::new().await;
    let controller = fixture.start_available(POLICY).await;
    let failure = Status::cancelled("the client connection is closing");
    fixture.server.health.fail_next_checks(failure, 3);
    assert_eq!(fixture.event().await, fixture.unavailable());
    eventually(|| controller.is_available()).await;
    closes(controller).await;
}

/// A data server that doesn't answer at all fails its probes too, and one that is back is available again.
#[compio::test]
async fn test_ping_health_fails_a_data_server_that_hangs() {
    let fixture = Fixture::new().await;
    let policy = HealthCheckPolicy {
        timeout: Duration::from_millis(20),
        ..POLICY
    };
    let controller = fixture.start_available(policy).await;
    fixture.server.hang();
    assert_eq!(fixture.event().await, fixture.unavailable());
    fixture.server.recover();
    eventually(|| controller.is_available()).await;
    closes(controller).await;
}

/// The failures of before a change don't count against the data server after it: here it takes three more.
#[compio::test]
async fn test_ping_health_counts_again_after_a_change() {
    let fixture = Fixture::new().await;
    let controller = fixture.start_available(POLICY).await;
    let health = &fixture.server.health;
    // Two failures, then a change while the third probe is on its way
    health.fail_next_checks(Status::unavailable("busy"), 5);
    eventually(|| health.failing_checks() == 3).await;
    health.block_checks();
    eventually(|| health.failing_checks() == 2).await;
    controller.become_unavailable(1, NOT_SERVING);
    controller.set_available(true);
    assert_eq!(fixture.events(), [fixture.unavailable()]);
    health.release_checks();
    eventually(|| health.failing_checks() == 0).await;
    let checks = health.checks();
    eventually(|| health.checks() > checks).await;
    assert_eq!(fixture.event().await, fixture.maybe_restarted());
    assert!(controller.is_available());
    closes(controller).await;
}

/// A data server that is down as its controller starts is available once it answers. Go's controller gets
/// no client of the health at first.
#[compio::test]
async fn test_data_server_controller_health_ping_with_retries_retries_health_client_errors() {
    let fixture = Fixture::new().await;
    let health = &fixture.server.health;
    let failure = Status::unavailable("no connection");
    health.set(Err(failure));
    let controller = fixture.start(POLICY);
    eventually(|| health.checks() >= 6 && health.watches() >= 2).await;
    assert!(!controller.is_available());

    health.set(Ok(ServingStatus::SERVING));
    eventually(|| controller.is_available()).await;
    assert_eq!(fixture.event().await, fixture.discovered());
    closes(controller).await;
}

#[compio::test]
async fn test_data_server_controller_close_interrupts_health_ping() {
    let fixture = Fixture::new().await;
    fixture.server.hang();
    let policy = HealthCheckPolicy {
        timeout: HOUR,
        ..SLOW_PING
    };
    let controller = fixture.start(policy);
    eventually(|| fixture.server.health.checks() > 0).await;
    closes(controller).await;
    assert_eq!(fixture.events(), []);
}

#[compio::test]
async fn test_data_server_controller_close_interrupts_health_check_backoff() {
    let fixture = Fixture::new().await;
    let policy = HealthCheckPolicy {
        retry_interval: HOUR,
        ..POLICY
    };
    let controller = fixture.start_available(policy).await;
    let failure = Status::unavailable("connection refused");
    fixture.server.health.fail_next_checks(failure, 3);
    assert_eq!(fixture.event().await, fixture.unavailable());
    closes(controller).await;
}

#[compio::test]
async fn test_data_server_controller_verify_after_watch_failure_does_not_fence_alive_node() {
    let fixture = Fixture::new().await;
    let controller = fixture.start_available(SLOW_PING).await;
    let health = &fixture.server.health;
    let checks = health.checks();
    health.send_to_watches(&Err(Status::internal("stream reset")));
    // Opened again once the data server is verified
    eventually(|| health.watches() == 2).await;
    assert_eq!(health.checks(), checks + 1);
    // After the probe that answers, then after the watch that does
    for _ in 0..2 {
        assert_eq!(fixture.event().await, fixture.maybe_restarted());
    }
    assert_eq!(fixture.events(), []);
    assert!(controller.is_available());
    closes(controller).await;
}

#[compio::test]
async fn test_data_server_controller_verify_after_watch_failure_fences_dead_node() {
    let fixture = Fixture::new().await;
    let controller = fixture.start_available(SLOW_PING).await;
    let failure = Status::unavailable("connection refused");
    fixture.server.health.set(Err(failure));
    assert_eq!(fixture.event().await, fixture.unavailable());
    assert!(!controller.is_available());
    closes(controller).await;
}

/// The probe finds that the data server closes, which the watch that broke didn't say.
#[compio::test]
async fn test_verify_health_fails_a_data_server_that_does_not_serve() {
    let fixture = Fixture::new().await;
    let controller = fixture.start_available(SLOW_PING).await;
    let health = &fixture.server.health;
    health.set_checks(Ok(ServingStatus::NOT_SERVING));
    health.send_to_watches(&Err(Status::internal("stream reset")));
    assert_eq!(fixture.event().await, fixture.unavailable());
    closes(controller).await;
}

#[compio::test]
async fn test_data_server_controller_verify_after_watch_failure_tolerates_slow_node() {
    assert_tolerated(Status::deadline_exceeded("context deadline exceeded")).await;
}

#[compio::test]
async fn test_data_server_controller_verify_after_watch_failure_tolerates_transport_closing() {
    assert_tolerated(Status::cancelled("transport is closing")).await;
}

/// A probe that fails with `status` after the watch broke leaves the data server available. The owner hears that it may
/// have restarted once the watch answers again.
async fn assert_tolerated(status: Status) {
    let fixture = Fixture::new().await;
    let controller = fixture.start_available(SLOW_PING).await;
    let health = &fixture.server.health;
    health.fail_next_checks(status.clone(), 1);
    health.send_to_watches(&Err(status));
    eventually(|| health.watches() == 2).await;
    assert_eq!(health.failing_checks(), 0);
    assert_eq!(fixture.event().await, fixture.maybe_restarted());
    assert_eq!(fixture.events(), []);
    assert!(controller.is_available());
    closes(controller).await;
}

/// The watch of a data server that was unavailable since, and is available again, says that it doesn't
/// serve: what it says before the change counts for nothing, and what it says after it does.
#[compio::test]
async fn test_data_server_controller_become_unavailable_ignores_stale_epoch() {
    let fixture = Fixture::new().await;
    let controller = fixture.start_available(SLOW_PING).await;
    let health = &fixture.server.health;
    let not_serving = Ok(ServingStatus::NOT_SERVING);
    // The watch is only woken after the changes
    health.send_to_watches(&not_serving);
    controller.become_unavailable(1, NOT_SERVING);
    controller.set_available(true);
    assert_eq!(fixture.events(), [fixture.unavailable()]);
    settle().await;
    assert_eq!(fixture.events(), []);
    assert!(controller.is_available());

    health.send_to_watches(&not_serving);
    settle().await;
    assert_eq!(fixture.events(), [fixture.unavailable()]);
    closes(controller).await;
}

/// The data server was unavailable, and is available again, while its watch waited: what it says next is
/// newer, and counts.
#[compio::test]
async fn test_watch_health_takes_an_answer_of_after_a_change() {
    let fixture = Fixture::new().await;
    let controller = fixture.start_available(SLOW_PING).await;
    controller.become_unavailable(1, NOT_SERVING);
    controller.set_available(true);
    assert_eq!(fixture.events(), [fixture.unavailable()]);
    settle().await;

    let not_serving = Ok(ServingStatus::NOT_SERVING);
    fixture.server.health.send_to_watches(&not_serving);
    settle().await;
    assert_eq!(fixture.events(), [fixture.unavailable()]);
    assert!(!controller.is_available());
    closes(controller).await;
}

#[compio::test]
async fn test_data_server_controller_become_available_ignores_stale_epoch() {
    let fixture = Fixture::new().await;
    let controller = fixture.start_available(SLOW_PING).await;
    let health = &fixture.server.health;
    let serving = Ok(ServingStatus::SERVING);
    health.send_to_watches(&serving);
    controller.become_unavailable(1, NOT_SERVING);
    settle().await;
    assert!(!controller.is_available());
    assert_eq!(fixture.server.handshakes(), 1);

    health.send_to_watches(&serving);
    settle().await;
    assert!(controller.is_available());
    assert_eq!(fixture.server.handshakes(), 2);
    closes(controller).await;
}

/// The availability changes while a probe is on its way: whatever it answers is of before.
#[compio::test]
async fn test_ping_health_ignores_an_answer_of_before_a_change() {
    let fixture = Fixture::new().await;
    let controller = fixture.start_available(POLICY).await;
    let health = &fixture.server.health;
    let probe_with = async |status, change: &dyn Fn()| {
        health.block_checks();
        health.set_checks(Ok(status));
        let checks = health.checks();
        eventually(|| health.checks() > checks).await;
        change();
        fixture.events();
    };

    probe_with(ServingStatus::NOT_SERVING, &|| {
        controller.become_unavailable(1, NOT_SERVING);
        controller.set_available(true);
    })
    .await;
    health.set_checks(Ok(ServingStatus::SERVING));
    health.release_checks();
    let checks = health.checks();
    eventually(|| health.checks() > checks).await;
    assert_eq!(fixture.events(), []);
    assert!(controller.is_available());

    probe_with(ServingStatus::SERVING, &|| {
        controller.become_unavailable(3, NOT_SERVING)
    })
    .await;
    health.set_checks(Ok(ServingStatus::NOT_SERVING));
    health.release_checks();
    let checks = health.checks();
    eventually(|| health.checks() > checks).await;
    assert!(!controller.is_available());
    assert_eq!(fixture.server.handshakes(), 1);
    closes(controller).await;
}

#[compio::test]
async fn test_data_server_controller_become_available_handshakes_only_on_transition() {
    let fixture = Fixture::new().await;
    let controller = fixture.start_available(POLICY).await;
    let (server, health) = (&fixture.server, &fixture.server.health);
    let checks = health.checks();
    eventually(|| health.checks() >= checks + 5).await;
    assert_eq!(server.handshakes(), 1);

    health.set(Ok(ServingStatus::NOT_SERVING));
    assert_eq!(fixture.event().await, fixture.unavailable());
    health.set(Ok(ServingStatus::SERVING));
    eventually(|| controller.is_available()).await;
    let checks = health.checks();
    eventually(|| health.checks() >= checks + 5).await;
    assert_eq!(server.instance_ids(), [b"test-instance", b"test-instance"]);
    closes(controller).await;
}

#[compio::test]
async fn test_data_server_controller_become_available_handshakes_once_for_concurrent_observations()
{
    let fixture = Fixture::new().await;
    let (server, health) = (&fixture.server, &fixture.server.health);
    server.block_handshakes();
    let controller = fixture.start(POLICY);
    // One of the two waits for its handshake, and the other goes on: the ping probes, or the watch hears
    // the answers that the test sends
    eventually(|| server.handshakes() > 0).await;
    for _ in 0..5 {
        health.send_to_watches(&Ok(ServingStatus::SERVING));
        settle().await;
    }
    assert_eq!(server.handshakes(), 1);
    assert!(!controller.is_available());

    server.release_handshakes();
    eventually(|| controller.is_available()).await;
    assert_eq!(server.handshakes(), 1);
    closes(controller).await;
}

#[compio::test]
async fn test_data_server_controller_become_available_retries_failed_handshake_on_next_probe() {
    let fixture = Fixture::new().await;
    let server = &fixture.server;
    server.set_handshake(Err(Status::internal("handshake failed")));
    let controller = fixture.start(POLICY);
    eventually(|| server.handshakes() >= 3).await;
    assert!(!controller.is_available());
    assert_eq!(fixture.events(), []);

    server.set_features(&[Feature::FEATURE_DB_CHECKSUM]);
    eventually(|| controller.is_available()).await;
    assert_eq!(fixture.events(), [fixture.discovered()]);
    closes(controller).await;
}

/// A handshake that has no answer is given up, and tried again.
#[compio::test]
async fn test_become_available_gives_up_a_handshake_that_hangs() {
    let fixture = Fixture::new().await;
    let server = &fixture.server;
    server.block_handshakes();
    let policy = HealthCheckPolicy {
        timeout: Duration::from_millis(20),
        ..POLICY
    };
    let controller = fixture.start(policy);
    eventually(|| server.handshakes() >= 2).await;
    assert!(!controller.is_available());
    server.release_handshakes();
    eventually(|| controller.is_available()).await;
    closes(controller).await;
}

#[compio::test]
async fn test_data_server_controller_become_available_rejects_unbound_handshake() {
    let mismatch = HandshakeStatus::HANDSHAKE_STATUS_MISMATCH;
    for status in [mismatch, HandshakeStatus::HANDSHAKE_STATUS_UNKNOWN] {
        let fixture = Fixture::new().await;
        let server = &fixture.server;
        server.set_handshake(Ok(HandshakeResponse {
            status: status.into(),
            features_supported: vec![Feature::FEATURE_DB_CHECKSUM.into()],
            ..Default::default()
        }));
        let controller = fixture.start(POLICY);
        eventually(|| server.handshakes() >= 2).await;
        assert!(!controller.is_available(), "{status:?}");
        assert!(controller.features().is_empty());
        assert_eq!(fixture.events(), []);
        closes(controller).await;
    }
}

#[compio::test]
async fn test_data_server_controller_become_available_reports_changed_features() {
    let fixture = Fixture::new().await;
    let (server, health) = (&fixture.server, &fixture.server.health);
    server.set_features(&[Feature::FEATURE_DB_CHECKSUM]);
    let controller = fixture.start_available(POLICY).await;
    assert_eq!(controller.features(), [Feature::FEATURE_DB_CHECKSUM]);
    let restart = async |features: &[Feature]| {
        health.set(Ok(ServingStatus::NOT_SERVING));
        eventually(|| !controller.is_available()).await;
        server.set_features(features);
        health.set(Ok(ServingStatus::SERVING));
        eventually(|| controller.is_available()).await;
        fixture.events()
    };

    // With the same version
    let events = restart(&[Feature::FEATURE_DB_CHECKSUM]).await;
    assert_eq!(events, [fixture.unavailable()]);
    assert_eq!(server.handshakes(), 2);
    // With one that supports more
    let upgraded = [
        Feature::FEATURE_DB_CHECKSUM,
        Feature::FEATURE_ORDERED_WRITES,
    ];
    let events: Vec<Event> = restart(&upgraded).await;
    assert_eq!(events, [fixture.unavailable(), fixture.discovered()]);
    assert_eq!(server.handshakes(), 3);
    assert_eq!(controller.features(), upgraded);
    closes(controller).await;
}

#[compio::test]
async fn test_data_server_controller_new_controller_reports_running_gauge() {
    let fixture = Fixture::of(identity("metrics")).await;
    let server = &fixture.server;
    server.block_handshakes();
    let controller = fixture.start(POLICY);
    let value_of = |name: &str| {
        let text = gather();
        let mut series = text
            .lines()
            .filter(|line| line.starts_with(name) && line.contains("data_server=\"metrics:8190\""));
        let value = series.next().map(|line| line.rsplit(' ').next().unwrap());
        value.map(str::to_owned)
    };
    let running = || value_of("oxia_coordinator_node_running_count");
    eventually(|| server.handshakes() > 0).await;
    assert_eq!(running().as_deref(), Some("0"));

    server.release_handshakes();
    eventually(|| controller.is_available()).await;
    assert_eq!(running().as_deref(), Some("1"));

    server.health.set(Ok(ServingStatus::NOT_SERVING));
    eventually(|| !controller.is_available()).await;
    assert_eq!(running().as_deref(), Some("0"));
    let failed = value_of("oxia_coordinator_node_health_checks_failed_count");
    assert_eq!(failed.as_deref(), Some("1"));

    // One that drains doesn't run, available or not
    controller.drain();
    server.health.set(Ok(ServingStatus::SERVING));
    eventually(|| controller.is_available()).await;
    assert_eq!(running().as_deref(), Some("0"));
    closes(controller).await;
    assert_eq!(running(), None);
}

/// Lets the workers go on until they all wait for the clock, or for the test.
async fn settle() {
    for _ in 0..10 {
        oxia_rt::yield_now().await;
    }
}
