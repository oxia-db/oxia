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

use oxia_error::ProtocolError;
use oxia_proto::io::oxia::proto::v1::{
    ClusterConfiguration, ClusterStatus, DataServerState, EnsembleChangeMetadata, Namespace,
    NamespaceStatus, SplitMetadata, SplitPhase,
};
use oxia_proto::replication::DeleteShardResponse;

use super::*;
use crate::shard::tests::fixtures::*;

const ENSEMBLE: [&str; 3] = ["s1", "s2", "s3"];

/// The three members answer the fence, and s1 leads, as its log is the longest.
fn elect_s1(cluster: &Cluster) {
    cluster.fences("s1", 1, 0);
    cluster.fences("s2", 1, -1);
    cluster.fences("s3", 1, -1);
    cluster.leads("s1");
}

/// A shard without a leader gets one, and another one once that one fails.
#[compio::test]
async fn test_controller_became_unavailable_elects_new_leader() {
    let cluster = Cluster::new(new_shard(&ENSEMBLE)).await;
    let controller = cluster.controller();
    elect_s1(&cluster);
    cluster.expect_fence(&ENSEMBLE, 2).await;
    cluster.expect_leader("s1", 2, &["s2", "s3"]).await;
    cluster.wait_for_leader("s1", 2).await;

    cluster.get("s1").fail(unreachable());
    cluster.fences("s2", 2, 0);
    cluster.fences("s3", 2, -1);
    cluster.leads("s2");
    controller.data_server_failed("s1");
    cluster.expect_fence(&ENSEMBLE, 3).await;
    cluster.expect_leader("s2", 3, &["s3"]).await;
    cluster.wait_for_leader("s2", 3).await;

    // Then no quorum is left, and the elections go on
    cluster.get("s2").fail(unreachable());
    cluster.fences("s3", 2, -1);
    cluster.fences("s3", 2, -1);
    controller.data_server_failed("s2");
    cluster.expect_fence(&["s2", "s3"], 4).await;
    cluster.expect_fence(&["s2", "s3"], 5).await;
    controller.close().await;
}

/// What the owner says of a failure is looked at once its turn comes: the leader is another one by then.
#[compio::test]
async fn test_controller_became_unavailable_keeps_another_leader() {
    let cluster = Cluster::new(steady_shard(2, &ENSEMBLE)).await;
    let controller = cluster.steady_controller().await;
    cluster.misses_fence("s1");
    cluster.fences("s2", 2, 0);
    cluster.fences("s3", 2, -1);
    cluster.leads("s2");
    controller.data_server_failed("s1");
    controller.data_server_failed("s1");
    controller.data_server_failed("s3");
    cluster.wait_for_leader("s2", 3).await;
    settled(&controller).await;
    settled(&controller).await;
    controller.close().await;
    assert_eq!(cluster.shard().await.term, 3);
}

/// The status can't be read for a while, as the controller starts, and as the leader fails, which the owner
/// says once: a leader is elected all the same.
#[compio::test]
async fn test_new_controller_retries_shard_status_load_error() {
    let cluster = Cluster::new(new_shard(&ENSEMBLE)).await;
    cluster.fail_loads(2).await;
    elect_s1(&cluster);
    let controller = cluster.controller();
    cluster.wait_for_leader("s1", 2).await;
    assert_eq!(cluster.faults.loads.get(), 0);

    cluster.misses_fence("s1");
    cluster.fences("s2", 2, 0);
    cluster.fences("s3", 2, -1);
    cluster.leads("s2");
    cluster.fail_loads(2).await;
    controller.data_server_failed("s1");
    cluster.wait_for_leader("s2", 3).await;
    controller.close().await;
}

/// While the first read of the status is tried again, a notice may elect a leader first: the start has nothing
/// left to do.
#[compio::test]
async fn test_new_controller_keeps_the_leader_of_a_notice() {
    let mut cluster = Cluster::new(steady_shard(1, &ENSEMBLE)).await;
    // Long enough for the notice to come before the start tries again, on a busy machine too
    cluster.periods.retry = Duration::from_millis(200);
    cluster.fail_loads(1).await;
    let controller = cluster.controller();
    // The start waits, and the notice comes
    eventually(|| cluster.faults.loads.get() == 0).await;
    elect_s1(&cluster);
    controller.data_server_failed("s1");
    cluster.wait_for_leader("s1", 2).await;
    oxia_rt::sleep(2 * cluster.periods.retry).await;
    settled(&controller).await;
    assert_eq!(cluster.shard().await.term, 2);
    controller.close().await;
}

#[compio::test]
async fn test_new_controller_keeps_present_leader() {
    let cluster = Cluster::new(steady_shard(1, &ENSEMBLE)).await;
    let controller = cluster.steady_controller().await;
    controller.close().await;
    assert_eq!(cluster.shard().await, steady_shard(1, &ENSEMBLE));
    assert!(ENSEMBLE.iter().all(|name| !cluster.is_fenced(name)));
}

/// Only the election that waited for it knows how far the ensemble has caught up: a coordinator that takes
/// over elects a leader, and stores the catch-up then.
#[compio::test]
async fn test_new_controller_elects_leader_when_ensemble_not_caught_up() {
    let cluster = Cluster::new(ShardMetadata {
        ensemble_caught_up: false,
        ..steady_shard(1, &ENSEMBLE)
    })
    .await;
    // The members serve the shard as it is stored
    cluster.answers_status("s1", 1, ServingStatus::LEADER, 0);
    cluster.follows("s2", 1, 0);
    cluster.follows("s3", 1, 0);
    elect_s1(&cluster);
    cluster.follows("s2", 2, 0);
    cluster.follows("s3", 2, 0);
    let controller = cluster.controller();
    let shard = cluster.wait_for(|shard| shard.ensemble_caught_up).await;
    assert_eq!((shard.term, shard.leader.name_or_default()), (2, "s1"));
    controller.close().await;
}

/// Only an election finishes a pending change, even if there is a leader.
#[compio::test]
async fn test_controller_run_elects_to_finish_pending_ensemble_change() {
    let cluster = Cluster::new(ShardMetadata {
        ensemble_change: change("s3", "s2").into(),
        ..steady_shard(3, &["s1", "s2"])
    })
    .await;
    cluster.answers_status("s1", 3, ServingStatus::LEADER, 0);
    cluster.follows("s2", 3, 0);
    let controller = cluster.controller();
    cluster.expect_fence(&ENSEMBLE, 4).await;
    controller.close().await;
}

/// The parent of a split past the point of no return is never elected again, neither by the start nor by the
/// rebalancing.
#[compio::test]
async fn test_new_controller_does_not_elect_finalizing_split_parent() {
    let shard = ShardMetadata {
        status: ShardStatus::Election.into(),
        term: 6,
        ensemble: servers(&ENSEMBLE),
        split: SplitMetadata {
            phase: SplitPhase::Finalize.into(),
            child_shard_ids: vec![6, 7],
            split_point: 500,
            parent_term_at_bootstrap: 5,
            ..Default::default()
        }
        .into(),
        ..Default::default()
    };
    let cluster = Cluster::new(shard.clone()).await;
    let controller = cluster.controller();
    let error = controller.transfer_leader("s2").await.unwrap_err();
    assert!(matches!(error, CtlError::ShardNotElectable(_)), "{error}");
    controller.close().await;
    assert_eq!(cluster.shard().await, shard);
    assert!(ENSEMBLE.iter().all(|name| !cluster.is_fenced(name)));
}

/// The controller of a child of a split does nothing: that of its parent drives it.
#[compio::test]
async fn test_new_controller_leaves_the_child_of_a_split() {
    let child = ShardMetadata {
        split: SplitMetadata {
            parent_shard_id: 1,
            ..Default::default()
        }
        .into(),
        ..new_shard(&ENSEMBLE)
    };
    let cluster = Cluster::new(child.clone()).await;
    let controller = cluster.controller();
    settled(&controller).await;
    controller.close().await;
    assert_eq!(cluster.shard().await, child);
    assert!(ENSEMBLE.iter().all(|name| !cluster.is_fenced(name)));
}

/// A controller that starts once its shard is gone, as after a split that was given up, does nothing.
#[compio::test]
async fn test_controller_run_stops_when_split_is_aborted() {
    let mut cluster = Cluster::with_shards([]).await;
    cluster.periods.periodic_tasks = Duration::from_millis(2);
    let controller = cluster.controller();
    controller.data_server_failed("s1");
    controller.data_server_maybe_restarted("s1");
    controller.features_discovered("s1");
    controller.refresh();
    settled(&controller).await;
    oxia_rt::sleep(4 * cluster.periods.periodic_tasks).await;
    controller.close().await;
    assert_eq!(cluster.find(SHARD).await, None);
    assert!(cluster.owner.deleted.borrow().is_empty());
}

/// A controller that starts on a shard that is being deleted goes on with its deletion.
#[compio::test]
async fn test_new_controller_deletes_shard_being_deleted() {
    let cluster = Cluster::new(ShardMetadata {
        status: ShardStatus::Deleting.into(),
        ..steady_shard(3, &["s1"])
    })
    .await;
    cluster
        .get("s1")
        .delete_shard
        .answer(Ok(DeleteShardResponse::default()));
    let controller = cluster.controller();
    cluster.get("s1").delete_shard.expect(SHARD, 3).await;
    eventually(|| *cluster.owner.deleted.borrow() == [SHARD]).await;
    assert_eq!(cluster.find(SHARD).await, None);
    controller.close().await;
}

/// The data servers refuse the first term, as they wait for their handshake.
#[compio::test]
async fn test_new_controller_retries_election_when_data_server_not_initialized() {
    let cluster = Cluster::new(new_shard(&ENSEMBLE)).await;
    for name in ENSEMBLE {
        let refused = ProtocolError::NotInitialized;
        cluster.get(name).new_term.answer(Err(refused.into()));
    }
    elect_s1(&cluster);
    let controller = cluster.controller();
    cluster.expect_fence(&ENSEMBLE, 2).await;
    cluster.expect_fence(&ENSEMBLE, 3).await;
    cluster.wait_for_leader("s1", 3).await;
    controller.close().await;
}

/// The election doesn't wait for a member that doesn't answer.
#[compio::test]
async fn test_new_controller_elects_leader_with_non_responding_server() {
    let cluster = Cluster::new(new_shard(&ENSEMBLE)).await;
    cluster.get("s3").hang();
    cluster.fences("s1", 1, 0);
    cluster.fences("s2", 1, -1);
    cluster.leads("s1");
    let controller = cluster.controller();
    cluster.expect_fence(&ENSEMBLE, 2).await;
    cluster.expect_leader("s1", 2, &["s2"]).await;
    cluster.wait_for_leader("s1", 2).await;
    controller.close().await;
}

/// The pod of the leader is gone, and neither refuses nor answers: a coordinator that takes over gives up on its
/// status, and elects.
#[compio::test]
async fn test_new_controller_elects_leader_when_leader_status_does_not_answer() {
    let mut cluster = Cluster::new(steady_shard(1, &ENSEMBLE)).await;
    cluster.periods.status_timeout = Duration::from_millis(20);
    cluster.get("s1").hang();
    cluster.fences("s2", 1, 0);
    cluster.fences("s3", 1, -1);
    cluster.leads("s2");
    let controller = cluster.controller();
    cluster.wait_for_leader("s2", 2).await;
    controller.close().await;
}

/// A follower is in an earlier term, as it was never fenced: it needs an election.
#[compio::test]
async fn test_new_controller_elects_leader_when_follower_not_fenced() {
    let cluster = Cluster::new(steady_shard(4, &ENSEMBLE)).await;
    cluster.answers_status("s1", 4, ServingStatus::LEADER, 0);
    cluster.follows("s2", 4, 0);
    cluster.follows("s3", 3, 0);
    let controller = cluster.controller();
    cluster.expect_fence(&ENSEMBLE, 5).await;
    controller.close().await;
}

/// The members are kept only if the leader and the followers serve the shard as such.
#[compio::test]
async fn test_controller_verify_current_ensemble_rejects_unexpected_serving_status() {
    let (leader, follower) = (ServingStatus::LEADER, ServingStatus::FOLLOWER);
    let cases = [
        (leader, follower, true),
        (follower, follower, false),
        (leader, ServingStatus::FENCED, false),
    ];
    for (leader, follower, expected) in cases {
        let cluster = Cluster::with_shards([]).await;
        let controller = cluster.controller();
        cluster.answers_status("s1", 2, leader, 0);
        cluster.answers_status("s2", 2, follower, 0);
        let is_verified = controller
            .verify_ensemble(&steady_shard(2, &["s1", "s2"]))
            .await;
        assert_eq!(is_verified, expected, "{leader:?} {follower:?}");
        controller.close().await;
    }
}

#[compio::test]
async fn test_new_controller_elects_leader_with_notifications_disabled() {
    let config = ClusterConfiguration {
        namespaces: vec![Namespace {
            name: NAMESPACE.to_owned(),
            initial_shard_count: 1,
            replication_factor: 1,
            notifications_enabled: Some(false),
            ..Default::default()
        }],
        ..Default::default()
    };
    let namespace = NamespaceStatus {
        shards: [(SHARD, new_shard(&["s1"]))].into(),
        ..Default::default()
    };
    let status = ClusterStatus {
        namespaces: [(NAMESPACE.to_owned(), namespace)].into(),
        ..Default::default()
    };
    let cluster = Cluster::with_documents(config, status).await;
    let controller = cluster.controller();
    let request = cluster.get("s1").new_term.expect(SHARD, 2).await;
    assert!(!request.options.enable_notifications);
    controller.close().await;
}

/// A member at another address than the one that it's registered with.
fn moved_shard() -> ShardMetadata {
    let mut shard = steady_shard(1, &["s1"]);
    shard.ensemble[0].internal = "old-internal:8191".to_owned();
    shard.leader = shard.ensemble[0].clone().into();
    shard
}

/// The address of a member changed: an election tells the members, and the clients. A read of the status that
/// fails only delays it.
#[compio::test]
async fn test_controller_refresh_elects_with_the_new_address() {
    let cluster = Cluster::new(moved_shard()).await;
    let old = cluster.servers.get(&cluster.shard().await.leader);
    old.get_status
        .answer(Ok(crate::rpc::tests::get_status_response(
            1,
            ServingStatus::LEADER,
            0,
            0,
        )));
    cluster.fences("s1", 1, 0);
    cluster.leads("s1");
    // The start refreshes them, as they may have changed before this coordinator led
    let controller = cluster.controller();
    let shard = cluster.wait_for_leader("s1", 2).await;
    assert_eq!(shard.ensemble, servers(&["s1"]));
    assert_eq!(*shard.leader, server("s1"));

    // It's registered so, and nothing is left to do
    controller.refresh();
    settled(&controller).await;
    assert_eq!(cluster.shard().await.term, 2);

    cluster
        .change(|shard| shard.ensemble = moved_shard().ensemble)
        .await;
    cluster.fail_loads(1).await;
    cluster.fences("s1", 2, 0);
    cluster.leads("s1");
    controller.refresh();
    cluster.wait_for_leader("s1", 3).await;
    controller.close().await;
}

/// A data server that left keeps the addresses that it drains from, even if the configuration has it again
/// with other ones: no election moves it there.
#[compio::test]
async fn test_controller_refresh_keeps_addresses_of_left_data_server() {
    let cluster = Cluster::new(moved_shard()).await;
    cluster
        .set_state("s1", DataServerState::DATA_SERVER_STATE_DRAINING)
        .await;
    let old = cluster.servers.get(&cluster.shard().await.leader);
    old.get_status
        .answer(Ok(crate::rpc::tests::get_status_response(
            1,
            ServingStatus::LEADER,
            0,
            0,
        )));
    let controller = cluster.controller();
    old.get_status.expect(SHARD, 0).await;
    settled(&controller).await;
    controller.refresh();
    settled(&controller).await;
    controller.close().await;
    assert_eq!(cluster.shard().await, moved_shard());
}

/// A controller that is closed drops the notices, and fails the changes.
#[compio::test]
async fn test_controller_notifications_after_close_are_dropped() {
    let cluster = Cluster::new(steady_shard(2, &ENSEMBLE)).await;
    let controller = cluster.steady_controller().await;
    controller.close().await;

    controller.data_server_failed("s1");
    controller.features_discovered("s1");
    controller.refresh();
    controller.delete();
    let error = controller.transfer_leader("s2").await.unwrap_err();
    assert!(matches!(error, CtlError::ShardClosed), "{error}");
    let error = controller.change_ensemble("s1", "s4").await.unwrap_err();
    assert!(matches!(error, CtlError::ShardClosed), "{error}");
    controller.close().await;
    assert_eq!(cluster.shard().await, steady_shard(2, &ENSEMBLE));
    assert!(ENSEMBLE.iter().all(|name| !cluster.is_fenced(name)));
}

/// The changes that wait for their turn as the controller closes fail, and so does the one that runs, though the
/// data servers don't answer.
#[compio::test]
async fn test_controller_close_fails_queued_actions() {
    let cluster = Cluster::new(new_shard(&ENSEMBLE)).await;
    for name in ENSEMBLE {
        cluster.get(name).hang();
    }
    let controller = cluster.controller();
    cluster.expect_fence(&ENSEMBLE, 2).await;
    let closed = async {
        oxia_rt::yield_now().await;
        let started = std::time::Instant::now();
        controller.close().await;
        assert!(started.elapsed() < Duration::from_secs(1));
    };
    let (transferred, changed, ()) = futures_util::join!(
        controller.transfer_leader("s2"),
        controller.change_ensemble("s1", "s4"),
        closed
    );
    assert!(
        matches!(transferred, Err(CtlError::ShardClosed)),
        "{transferred:?}"
    );
    assert!(matches!(changed, Err(CtlError::ShardClosed)), "{changed:?}");
    assert_eq!(cluster.shard().await.term, 2);
}

/// The gauge has the term that is stored, and leaves the export with the controller.
#[compio::test]
async fn test_new_controller_reports_term_gauge() {
    const NAME: &str = "oxia_coordinator_term_count{oxia_namespace=\"default\",shard=\"4242\"";
    let term = || {
        let text = oxia_metrics::gather();
        let line = text.lines().find(|line| line.starts_with(NAME))?;
        line.rsplit(' ').next()?.parse::<i64>().ok()
    };
    let cluster = Cluster::with_shards([(4242, steady_shard(1, &["s1"]))]).await;
    let controller = cluster.controller_of(4242);
    cluster.get("s1").get_status.request().await;
    assert_eq!(term(), Some(1));

    cluster.follows("s1", 1, 0);
    cluster.fences("s1", 1, 0);
    cluster.leads("s1");
    eventually(|| term() == Some(2)).await;
    let text = oxia_metrics::gather();
    for name in [
        "leader_election_latency",
        "new_term_quorum_latency",
        "become_leader_latency",
    ] {
        assert!(
            text.contains(&format!("oxia_coordinator_{name}_seconds_count")),
            "{name}"
        );
    }
    assert!(text.contains("oxia_coordinator_leader_election_failed_count_total"));
    controller.close().await;
    drop(controller);
    assert_eq!(term(), None);
}

/// The interval of the periodic tasks, a quarter less to a quarter more.
#[test]
fn test_jitter() {
    let interval = Duration::from_secs(60);
    assert_eq!(jitter(interval, 0), Duration::from_secs(45));
    assert_eq!(jitter(interval, u32::MAX), Duration::from_secs(75));
    assert_eq!(ShardPeriods::default().periodic_tasks, interval);
}

#[test]
fn test_shard_periods_default() {
    let periods = ShardPeriods::default();
    assert_eq!(periods.retry, Duration::from_secs(1));
    assert_eq!(periods.status_timeout, Duration::from_secs(3));
    assert_eq!(periods.catch_up, Duration::from_millis(100));
    assert_eq!(periods.fence_grace, Duration::from_millis(100));
}

#[compio::test]
async fn test_controller_debug() {
    let cluster = Cluster::with_shards([]).await;
    let controller = cluster.controller();
    let debug = format!("{controller:?}");
    assert_eq!(
        debug,
        "ShardController { namespace: \"default\", shard: 5, .. }"
    );
    controller.close().await;
}

/// The controller closes while it verifies the members: it takes no new term, which would only cost the shard
/// another election.
#[compio::test]
async fn test_controller_close_ends_the_verification() {
    let cluster = Cluster::new(steady_shard(1, &ENSEMBLE)).await;
    cluster.get("s1").hang();
    let controller = cluster.controller();
    cluster.get("s1").get_status.expect(SHARD, 0).await;
    controller.close().await;
    assert_eq!(cluster.shard().await, steady_shard(1, &ENSEMBLE));
}

/// A coordinator takes over while the configuration can't be read, with the last one that it has read. A member
/// has got other addresses since, which the status has: neither an election nor a refresh takes it back to
/// the old ones, and no data server joins at old ones.
#[compio::test]
async fn test_new_controller_keeps_addresses_that_are_newer_than_its_configuration() {
    let cluster = Cluster::new(ShardMetadata {
        ensemble_change: EnsembleChangeMetadata {
            from: moved_shard().ensemble[0].clone().into(),
            to: server("s2").into(),
            ..Default::default()
        }
        .into(),
        ..steady_shard(2, &["s2"])
    })
    .await;
    cluster.faults.is_config_invalid.set(true);
    cluster.store.revoke_leadership();
    cluster.metadata.leadership_lost().await;
    cluster.metadata.become_leader().await.unwrap();

    let s1 = cluster.servers.get(&moved_shard().ensemble[0]);
    s1.new_term
        .answer(Ok(crate::rpc::tests::new_term_response(2, 5)));
    s1.become_leader.answer(Ok(Default::default()));
    cluster.fences("s2", 2, 4);
    let controller = cluster.controller();
    let shard = cluster.wait_for_leader("s1", 3).await;
    assert_eq!(shard.ensemble, moved_shard().ensemble);
    assert_eq!(*shard.leader, moved_shard().ensemble[0]);

    controller.refresh();
    settled(&controller).await;
    let error = controller.change_ensemble("s1", "s3").await.unwrap_err();
    assert!(error.to_string().contains("load failure"), "{error}");
    assert_eq!(cluster.shard().await.term, 3);
    controller.close().await;
}
