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

use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::io::oxia::proto::v1::{
    DataServerIdentity, EnsembleChangeMetadata, NamespaceStatus, ShardMetadata,
};
use oxia_proto::replication::Feature;

use super::super::tests::{Fixture, POLICY, closes, eventually, identity};
use super::*;
use crate::dataserver::HealthCheckPolicy;

const RUNNING: DataServerState = DataServerState::DATA_SERVER_STATE_RUNNING;
const DRAINING: DataServerState = DataServerState::DATA_SERVER_STATE_DRAINING;
const DRAINED: DataServerState = DataServerState::DATA_SERVER_STATE_DRAINED;

impl Fixture {
    /// Stores that the data server is in `state`, as another coordinator.
    async fn store_state(&self, state: DataServerState) {
        let name = self.identity.name_or_default();
        let stored = self.metadata.patch_data_server_status(name, |status| {
            status.state = state.into();
            Outcome::Changed(())
        });
        stored.await.unwrap();
    }

    /// Changes the shard 0 of the namespace `default`.
    async fn change_shard(&self, change: impl FnOnce(&mut ShardMetadata)) {
        let changed = self.metadata.patch_shard_status("default", 0, |shard| {
            change(shard);
            Outcome::Changed(())
        });
        changed.await.unwrap();
    }

    /// Waits until it is stored that the data server is in `state`.
    async fn stored(&self, state: DataServerState) {
        let stored = async {
            while self.stored_state().await != state {
                oxia_rt::sleep(POLICY.interval).await;
            }
        };
        let stored = oxia_rt::timeout(Duration::from_secs(10), stored);
        stored.await.expect("the state is never stored");
    }
}

/// A data server that drains stays so when it becomes unavailable, and the owner hears of it.
#[compio::test]
async fn test_data_server_controller_drain_keeps_data_server_draining_when_unavailable() {
    let fixture = Fixture::new().await;
    fixture.store_shard(shard_on(&[&fixture.identity])).await;
    let controller = fixture.start_available(POLICY).await;
    controller.drain();
    assert_eq!(controller.state(), DRAINING);

    let not_serving = Ok(ServingStatus::NOT_SERVING);
    fixture.server.health.set(not_serving);
    assert_eq!(fixture.event().await, fixture.unavailable());
    assert_eq!(controller.state(), DRAINING);
    closes(controller).await;
}

/// One that drains takes a handshake when it is back, as after an upgrade: the elections that move its
/// shards away need its features.
#[compio::test]
async fn test_data_server_controller_drain_handshakes_when_available_again() {
    let fixture = Fixture::new().await;
    fixture.store_shard(shard_on(&[&fixture.identity])).await;
    let server = &fixture.server;
    server.health.set(Ok(ServingStatus::NOT_SERVING));
    let controller = fixture.start(POLICY);
    // Before its first handshake, as after a restart of the coordinator
    controller.drain();
    eventually(|| server.health.checks() >= 2).await;
    assert_eq!(server.handshakes(), 0);

    let upgraded = [
        Feature::FEATURE_DB_CHECKSUM,
        Feature::FEATURE_ORDERED_WRITES,
    ];
    server.set_features(&upgraded);
    server.health.set(Ok(ServingStatus::SERVING));
    assert_eq!(fixture.event().await, fixture.discovered());
    assert_eq!(controller.features(), upgraded);
    assert_eq!(controller.state(), DRAINING);
    assert!(controller.is_available());
    assert_eq!(server.handshakes(), 1);
    closes(controller).await;
}

/// A second drain starts nothing: the owner hears once that the data server is drained.
#[compio::test]
async fn test_data_server_controller_drain_is_idempotent() {
    let fixture = Fixture::new().await;
    let controller = fixture.start_available(POLICY).await;
    controller.drain();
    controller.drain();
    assert_eq!(controller.state(), DRAINING);
    assert_eq!(fixture.event().await, fixture.drained());

    controller.drain();
    assert_eq!(controller.state(), DRAINED);
    oxia_rt::sleep(POLICY.interval * 5).await;
    assert_eq!(fixture.events(), []);
    closes(controller).await;
}

/// Even one that no shard has is stored as draining before it is drained: a shard could still get it until
/// then.
#[compio::test]
async fn test_drain_stores_draining_first() {
    let fixture = Fixture::new().await;
    let policy = HealthCheckPolicy {
        interval: Duration::from_secs(3600),
        ..POLICY
    };
    let controller = fixture.start_available(policy).await;
    controller.drain();
    fixture.stored(DRAINING).await;
    assert_eq!(fixture.events(), []);
    closes(controller).await;
}

/// It isn't drained while the shard that it left waits for the data server that replaces it to catch up.
#[compio::test]
async fn test_data_server_controller_drain_stores_drained_once_shards_caught_up() {
    let fixture = Fixture::new().await;
    let (other, replacement) = (identity("other"), identity("replacement"));
    let shard = shard_on(&[&fixture.identity, &other]);
    fixture.store_shard(shard).await;
    let controller = fixture.start_available(POLICY).await;
    controller.drain();
    fixture.stored(DRAINING).await;

    fixture
        .change_shard(|shard| {
            shard.ensemble = vec![other, replacement];
            shard.ensemble_caught_up = false;
        })
        .await;
    oxia_rt::sleep(POLICY.interval * 10).await;
    assert_eq!(fixture.stored_state().await, DRAINING);
    assert_eq!(fixture.events(), []);

    fixture
        .change_shard(|shard| shard.ensemble_caught_up = true)
        .await;
    assert_eq!(fixture.event().await, fixture.drained());
    assert_eq!(fixture.stored_state().await, DRAINED);
    assert_eq!(controller.state(), DRAINED);
    closes(controller).await;
}

/// Another coordinator stored that it is drained.
#[compio::test]
async fn test_data_server_controller_drain_completes_stored_drained() {
    let fixture = Fixture::new().await;
    fixture.store_state(DRAINED).await;
    let controller = fixture.start_available(POLICY).await;
    controller.drain();
    assert_eq!(fixture.event().await, fixture.drained());
    assert_eq!(controller.state(), DRAINED);
    closes(controller).await;
}

/// Drained is final, even while a shard that it never had lags.
#[compio::test]
async fn test_data_server_controller_drain_keeps_stored_drained() {
    let fixture = Fixture::new().await;
    let mut shard = shard_on(&[&identity("other")]);
    shard.ensemble_caught_up = false;
    fixture.store_shard(shard).await;
    fixture.store_state(DRAINED).await;
    let controller = fixture.start_available(POLICY).await;
    controller.drain();
    assert_eq!(fixture.event().await, fixture.drained());
    assert_eq!(fixture.stored_state().await, DRAINED);
    closes(controller).await;
}

/// A check that can't store its step is left to the next one: here the coordinator doesn't lead for a
/// while.
#[compio::test]
async fn test_data_server_controller_drain_retries_on_next_interval() {
    let fixture = Fixture::new().await;
    let controller = fixture.start_available(POLICY).await;
    fixture.store.revoke_leadership();
    fixture.metadata.leadership_lost().await;
    controller.drain();
    oxia_rt::sleep(POLICY.interval * 5).await;
    assert_eq!(fixture.stored_state().await, DataServerState::Unspecified);
    assert_eq!(fixture.events(), []);

    fixture.metadata.become_leader().await.unwrap();
    assert_eq!(fixture.event().await, fixture.drained());
    assert_eq!(fixture.stored_state().await, DRAINED);
    closes(controller).await;
}

/// The state that is stored changes after the snapshot that a check looked at: the check stores nothing
/// over it.
#[compio::test]
async fn test_drain_keeps_a_state_that_changed_since_its_snapshot() {
    let fixture = Fixture::new().await;
    // It would never be drained if the check stored it as draining
    fixture.store_shard(shard_on(&[&fixture.identity])).await;
    let controller = fixture.start_available(POLICY).await;
    // Its first check runs while this is being stored
    controller.drain();
    fixture.store_state(DRAINED).await;
    assert_eq!(fixture.event().await, fixture.drained());
    assert_eq!(fixture.stored_state().await, DRAINED);
    closes(controller).await;
}

/// Go's TestDataServerControllerCancelDrainKeepsDataServerRunning: it runs again, also as it is stored, and isn't
/// drained once no shard has it. It can drain again later, once.
#[compio::test]
async fn test_data_server_controller_cancel_drain_runs_again() {
    let fixture = Fixture::new().await;
    fixture.store_shard(shard_on(&[&fixture.identity])).await;
    let controller = fixture.start_available(POLICY).await;
    // Nothing to cancel
    assert!(controller.cancel_drain().await.unwrap());
    assert_eq!(fixture.stored_state().await, DataServerState::Unspecified);

    controller.drain();
    fixture.stored(DRAINING).await;
    assert!(controller.cancel_drain().await.unwrap());
    assert_eq!(controller.state(), RUNNING);
    assert_eq!(fixture.stored_state().await, RUNNING);

    // The check of the first drain hasn't ended yet, and is the only one of this one
    controller.drain();
    fixture.stored(DRAINING).await;
    assert!(controller.cancel_drain().await.unwrap());
    fixture.change_shard(|shard| shard.ensemble.clear()).await;
    oxia_rt::sleep(POLICY.interval * 10).await;
    assert_eq!(fixture.stored_state().await, RUNNING);
    assert_eq!(fixture.events(), []);

    controller.drain();
    controller.cancel_drain().await.unwrap();
    controller.drain();
    assert_eq!(fixture.event().await, fixture.drained());
    oxia_rt::sleep(POLICY.interval * 10).await;
    assert_eq!(fixture.events(), []);
    assert_eq!(fixture.stored_state().await, DRAINED);
    closes(controller).await;
}

/// The worker of a canceled drain ends, and goes on with the next drain if it hasn't ended by then.
#[compio::test]
async fn test_a_data_server_has_one_worker_that_drains() {
    let fixture = Fixture::new().await;
    fixture.store_shard(shard_on(&[&fixture.identity])).await;
    let controller = fixture.start_available(POLICY).await;
    // Each worker has the controller
    let others = Rc::strong_count(&controller);
    for _ in 0..3 {
        controller.drain();
        assert!(controller.cancel_drain().await.unwrap());
    }
    assert_eq!(Rc::strong_count(&controller), others + 1);
    eventually(|| Rc::strong_count(&controller) == others).await;

    controller.drain();
    fixture.stored(DRAINING).await;
    assert_eq!(Rc::strong_count(&controller), others + 1);
    closes(controller).await;
}

/// The first check of the drain stores its step after the drain was canceled: it leaves what is stored.
#[compio::test]
async fn test_a_check_of_a_canceled_drain_stores_nothing() {
    let fixture = Fixture::new().await;
    let controller = fixture.start_available(POLICY).await;
    controller.drain();
    assert!(controller.cancel_drain().await.unwrap());
    oxia_rt::sleep(POLICY.interval * 5).await;
    assert_eq!(fixture.stored_state().await, DataServerState::Unspecified);
    assert_eq!(fixture.events(), []);
    closes(controller).await;
}

/// The drain ended as it was to be canceled, before its controller found out: the owner hears of it all the same.
#[compio::test]
async fn test_data_server_controller_cancel_drain_leaves_a_drained_data_server() {
    let fixture = Fixture::new().await;
    fixture.store_shard(shard_on(&[&fixture.identity])).await;
    let policy = HealthCheckPolicy {
        interval: Duration::from_millis(200),
        ..POLICY
    };
    let controller = fixture.start_available(policy).await;
    controller.drain();
    fixture.stored(DRAINING).await;
    fixture.store_state(DRAINED).await;
    assert!(!controller.cancel_drain().await.unwrap());
    assert_eq!(fixture.event().await, fixture.drained());

    assert!(!controller.cancel_drain().await.unwrap());
    assert_eq!(controller.state(), DRAINED);
    assert_eq!(fixture.stored_state().await, DRAINED);
    closes(controller).await;
}

/// It can't be stored that the data server runs again: the next call does it.
#[compio::test]
async fn test_data_server_controller_cancel_drain_returns_the_error_of_the_metadata() {
    let fixture = Fixture::new().await;
    // Its second check, which would end the drain, never comes
    let policy = HealthCheckPolicy {
        interval: Duration::from_secs(3600),
        ..POLICY
    };
    let controller = fixture.start_available(policy).await;
    controller.drain();
    fixture.stored(DRAINING).await;
    fixture.store.revoke_leadership();
    fixture.metadata.leadership_lost().await;
    controller.cancel_drain().await.unwrap_err();

    fixture.metadata.become_leader().await.unwrap();
    assert!(controller.cancel_drain().await.unwrap());
    assert_eq!(fixture.stored_state().await, RUNNING);
    closes(controller).await;
}

#[test]
fn test_is_drained() {
    let (drained, other) = (identity("drained"), identity("other"));
    let change = |from: &DataServerIdentity, to: &DataServerIdentity| ShardMetadata {
        ensemble_change: EnsembleChangeMetadata {
            from: from.clone().into(),
            to: to.clone().into(),
            ..Default::default()
        }
        .into(),
        ..shard_on(&[])
    };
    let cases = [
        ("caught up without it", shard_on(&[&other]), true),
        ("not caught up", lagging(&[&other]), false),
        ("deleting", deleting(&[&other]), true),
        ("ensemble", shard_on(&[&other, &drained]), false),
        ("removed by a change", change(&drained, &other), false),
        ("added by a change", change(&other, &drained), false),
        (
            "pending delete",
            ShardMetadata {
                pending_delete_shard_nodes: vec![drained.clone()],
                ..shard_on(&[])
            },
            true,
        ),
        ("deleting with it", deleting(&[&drained]), true),
    ];
    let name = drained.name_or_default();
    for (case, shard, expected) in cases {
        let namespace = NamespaceStatus {
            shards: [(0, shard)].into(),
            ..Default::default()
        };
        let status = ClusterStatus {
            namespaces: [("ns".to_owned(), namespace)].into(),
            ..Default::default()
        };
        assert_eq!(is_drained(name, &status), expected, "{case}");
    }
    assert!(is_drained(name, &ClusterStatus::default()));
}

/// A shard on `ensemble`, which has caught up.
fn shard_on(ensemble: &[&DataServerIdentity]) -> ShardMetadata {
    ShardMetadata {
        ensemble: ensemble.iter().copied().cloned().collect(),
        ensemble_caught_up: true,
        ..Default::default()
    }
}

fn lagging(ensemble: &[&DataServerIdentity]) -> ShardMetadata {
    ShardMetadata {
        ensemble_caught_up: false,
        ..shard_on(ensemble)
    }
}

fn deleting(ensemble: &[&DataServerIdentity]) -> ShardMetadata {
    ShardMetadata {
        status: ShardStatus::Deleting.into(),
        ..lagging(ensemble)
    }
}
