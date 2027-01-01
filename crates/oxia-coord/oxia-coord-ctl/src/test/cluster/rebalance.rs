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

use oxia_coord_balancer::Tier;
use oxia_error::Status;
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::io::oxia::proto::v1::{
    AutoSplitConfig, ClusterStatus, DataServerState, ShardMetadata, ShardStatus,
};
use oxia_proto::replication::ShardStats;

use super::*;
use crate::cluster::tests::fixtures::{
    Fixture, Leader, config, eventually, names, namespace, server, settle, shard, status,
    with_data_servers,
};

const RUNNING: DataServerState = DataServerState::DATA_SERVER_STATE_RUNNING;

/// The members of the shard `id` of the namespace `ns`, in the order of their names.
fn ensemble(status: &ClusterStatus, id: i64) -> Vec<&str> {
    let mut members = names(&status.namespaces["ns"].shards[&id].ensemble);
    members.sort_unstable();
    members
}

/// The leaders of the shards of the namespace `ns`, in the order of their names.
fn leaders(status: &ClusterStatus) -> Vec<&str> {
    let shards = status.namespaces["ns"].shards.values();
    let mut leaders: Vec<_> = shards.map(|shard| shard.leader.name_or_default()).collect();
    leaders.sort_unstable();
    leaders
}

/// Whether every shard has a leader, with which all its members have caught up.
fn is_settled(status: &ClusterStatus) -> bool {
    let mut shards = status.namespaces["ns"].shards.values();
    shards.all(|shard| {
        shard.status == ShardStatus::SteadyState
            && shard.ensemble_caught_up
            && !shard.ensemble_change.is_set()
    })
}

/// A cluster with these shards, whose data servers all serve. It runs no round but those that a test makes, with the
/// configuration of the data servers `configured`: its own first round fails, as the configuration can't be read
/// until the shards have settled, and the next one is far away.
async fn idle(
    names: &[&str],
    shards: &[(i64, ShardMetadata)],
    configured: &[&str],
) -> (Fixture, Leader, ClusterConfiguration) {
    idle_with(names, shards, configured, |_| {}).await
}

/// The same, whose fixture `change` changes before the data servers serve.
async fn idle_with(
    names: &[&str],
    shards: &[(i64, ShardMetadata)],
    configured: &[&str],
    change: impl FnOnce(&mut Fixture),
) -> (Fixture, Leader, ClusterConfiguration) {
    let stored: Vec<_> = names.iter().map(|name| (*name, RUNNING)).collect();
    let status = with_data_servers(status(&[("ns", shards)]), &stored);
    let namespaces = [namespace("ns", shards.len() as u32, 2)];
    let mut fixture = Fixture::new(config(names, &namespaces), status).await;
    change(&mut fixture);
    for name in names {
        fixture.serve(name);
    }
    let leader = fixture.lead_without_config().await;
    eventually(|| leader.are_available(names)).await;
    fixture.wait_for(is_settled).await;
    fixture.faults.is_config_broken.set(false);
    // As the reconciler does, which tries again until it can
    leader.metadata.current_config().await.unwrap();
    (fixture, leader, config(configured, &namespaces))
}

/// Go's TestDispatcherDispatchTransfersTheLeader: once the replicas are even, the leaders even out.
#[compio::test]
async fn test_a_round_moves_the_leaders() {
    let shards = [(1, shard(&["s1", "s2"])), (2, shard(&["s1", "s2"]))];
    let (fixture, leader, configured) = idle(&["s1", "s2"], &shards, &["s1", "s2"]).await;
    for id in [1, 2] {
        let controller = Rc::clone(&leader.shards.borrow()[&id]);
        controller.transfer_leader("s1").await.unwrap();
    }
    fixture.wait_for(is_settled).await;
    assert_eq!(leaders(&fixture.status().await), ["s1", "s1"]);
    assert!(leader.run_round(&configured).await);
    assert_eq!(leaders(&fixture.status().await), ["s1", "s2"]);
    // Nothing is left to move
    fixture.wait_for(is_settled).await;
    assert!(!leader.run_round(&configured).await);
    leader.close().await;
}

/// Go's TestSchedulerKeepsTheLeadersOffARecoveringDataServer: a data server that is back gets its leaders once it
/// has been up for long enough.
#[compio::test]
async fn test_scheduler_keeps_the_leaders_off_a_recovering_data_server() {
    let long = Duration::from_secs(3600);
    for (stable, expected) in [(long, ["s1", "s1"]), (Duration::ZERO, ["s1", "s2"])] {
        let shards = [(1, shard(&["s1", "s2"])), (2, shard(&["s1", "s2"]))];
        let names = ["s1", "s2"];
        let idle = idle_with(&names, &shards, &names, |fixture| {
            fixture.periods.stable = stable;
        });
        let (fixture, leader, configured) = idle.await;
        for id in [1, 2] {
            let controller = Rc::clone(&leader.shards.borrow()[&id]);
            controller.transfer_leader("s1").await.unwrap();
        }
        fixture.wait_for(is_settled).await;
        let health = &fixture.server("s2").health;
        health.set(Ok(ServingStatus::NOT_SERVING));
        eventually(|| !leader.are_available(&["s2"])).await;
        health.set(Ok(ServingStatus::SERVING));
        eventually(|| leader.are_available(&["s2"])).await;

        leader.run_round(&configured).await;
        assert_eq!(leaders(&fixture.status().await), expected, "{stable:?}");
        leader.close().await;
    }
}

/// Go's TestSchedulerQuarantinesAShardWhoseTransferFailed: s2 lacks an entry, so that it can't be elected. Each
/// shard tries once, and again after its quarantine.
#[compio::test]
async fn test_scheduler_quarantines_a_shard_whose_transfer_failed() {
    let terms = |status: &ClusterStatus| {
        let shards = status.namespaces["ns"].shards.values();
        shards.map(|shard| shard.term).sum::<i64>()
    };
    for (quarantine_time, retries) in [("", 0), ("1ms", 1)] {
        let shards = [(1, shard(&["s1", "s2"])), (2, shard(&["s1", "s2"]))];
        let names = ["s1", "s2"];
        let idle = idle_with(&names, &shards, &names, |fixture| {
            fixture.serve_with("s2", -1, &ShardStats::default());
        });
        let (fixture, leader, mut configured) = idle.await;
        let load_balancer = configured.load_balancer.get_or_insert_default();
        load_balancer.quarantine_time = quarantine_time.to_owned();
        let before = terms(&fixture.status().await);
        for _ in 0..2 {
            assert!(!leader.run_round(&configured).await);
            fixture.wait_for(is_settled).await;
        }
        let status = fixture.status().await;
        assert_eq!(leaders(&status), ["s1", "s1"]);
        assert_eq!(terms(&status), before + 2, "{quarantine_time}");

        oxia_rt::sleep(Duration::from_millis(5)).await;
        leader.run_round(&configured).await;
        let after = terms(&fixture.status().await);
        assert_eq!(after, before + 2 + retries, "{quarantine_time}");
        leader.close().await;
    }
}

/// Go's TestDispatcherDispatchChangesTheEnsemble and TestSchedulerPlansAroundADataServerDown: two replicas to
/// drain, while a data server is down. They move together, onto those that run.
#[compio::test]
async fn test_scheduler_plans_around_a_data_server_down() {
    let shards = [(1, shard(&["s1", "s2"])), (2, shard(&["s1", "s4"]))];
    let names = ["s1", "s2", "s3", "s4"];
    let (fixture, leader, configured) = idle(&names, &shards, &["s2", "s3", "s4"]).await;
    let down = Status::unavailable("gone");
    fixture.server("s3").health.set(Err(down));
    eventually(|| !leader.are_available(&["s3"])).await;

    assert!(leader.run_round(&configured).await);
    let status = fixture.status().await;
    for id in [1, 2] {
        assert_eq!(ensemble(&status, id), ["s2", "s4"]);
    }
    leader.close().await;
}

/// Go's TestSchedulerWaitsTheIntervalAfterAFailedAction, TestSchedulerWaitsForTheOpsOfARound,
/// TestDispatcherDispatchReportsAFailedAction and TestDispatcherDispatchWaitsForEveryAction: a move that fails
/// doesn't stop the others, and is planned again, but not at once.
#[compio::test]
async fn test_a_round_with_a_failure_waits_for_the_next_one() {
    let shards = [(1, shard(&["s1", "s2"])), (2, shard(&["s1", "s4"]))];
    let names = ["s1", "s2", "s3", "s4", "s5"];
    let (fixture, leader, configured) = idle(&names, &shards, &["s3", "s2", "s4", "s5"]).await;
    // The shard 1 has no quorum without it
    let refusing = fixture.server("s2");
    refusing.fail(Status::unavailable("not now"));
    assert!(!leader.run_round(&configured).await);
    let status = fixture.status().await;
    assert!(!ensemble(&status, 2).contains(&"s1"));
    assert_eq!(ensemble(&status, 1), ["s1", "s2"]);

    refusing.recover();
    fixture.wait_for(is_settled).await;
    assert!(leader.run_round(&configured).await);
    assert!(!ensemble(&fixture.status().await, 1).contains(&"s1"));
    leader.close().await;
}

/// Go's TestCollectorCollectReturnsAFailedRead: without the status, nothing moves.
#[compio::test]
async fn test_scheduler_skips_a_round_on_a_failed_read() {
    let shards = [(1, shard(&["s1", "s2"]))];
    let (fixture, leader, configured) = idle(&["s1", "s2", "s3"], &shards, &["s2", "s3"]).await;
    settle().await;
    // A store that fails leaves no snapshot of the status
    fixture.faults.status_loads.set(usize::MAX);
    fixture.faults.status_stores.set(1);
    let stored = leader.metadata.allocate_shard_ids(1).await;
    stored.unwrap_err();
    assert!(!leader.run_round(&configured).await);
    fixture.faults.status_loads.set(0);
    assert_eq!(ensemble(&fixture.status().await, 1), ["s1", "s2"]);
    assert!(leader.run_round(&configured).await);
    leader.close().await;
}

/// Go's TestSchedulerLogsBlockedReplicas: a replica that no data server can take moves nowhere, and the next
/// round waits.
#[compio::test]
async fn test_a_blocked_replica_stays() {
    let shards = [(1, shard(&["s1", "s2"]))];
    let (fixture, leader, configured) = idle(&["s1", "s2"], &shards, &["s2"]).await;
    assert!(!leader.run_round(&configured).await);
    assert_eq!(ensemble(&fixture.status().await, 1), ["s1", "s2"]);
    leader.close().await;
}

/// Go's TestRuntimeDispatchActionFailsForUnknownShard: a shard that was deleted meanwhile.
#[compio::test]
async fn test_a_move_fails_without_the_controller_of_its_shard() {
    let fixture = Fixture::new(config(&["s1"], &[]), status(&[])).await;
    let leader = fixture.lead().await;
    let planned = Move {
        namespace: "ns".to_owned(),
        shard: 42,
        change: Change::ReplaceReplica {
            from: server("s1"),
            to: server("s2"),
        },
        tier: Tier::Drain,
    };
    let error = leader.make_move(&planned).await.unwrap_err();
    assert!(matches!(error, CtlError::ShardClosed), "{error}");
    leader.close().await;
}

/// Go's TestDispatcherDispatchSplitsTheShard and TestSchedulerHoldsTheSplitsDuringTheCooldownOfASplit: a shard that
/// is over the threshold is split, by itself, and nothing else until the cooldown ends.
#[compio::test]
async fn test_scheduler_holds_the_splits_during_the_cooldown_of_a_split() {
    let names = ["s1", "s2", "s3"];
    let mut configuration = config(&names, &[namespace("ns", 2, 1)]);
    configuration.auto_split = AutoSplitConfig {
        enabled: true,
        max_shard_size_mb: 1,
        stabilization_period: "0s".to_owned(),
        cooldown_period: "1h".to_owned(),
        // Shorter than the interval of the rounds, which is an hour
        collection_interval: "10ms".to_owned(),
        ..Default::default()
    }
    .into();
    let shards = [(1, shard(&["s1"])), (2, shard(&["s2"]))];
    let fixture = Fixture::new(configuration, status(&[("ns", &shards)])).await;
    let stats = ShardStats {
        db_size_bytes: 2 << 20,
        ..Default::default()
    };
    for name in names {
        fixture.serve_with(name, -1, &stats);
    }
    let leader = fixture.lead().await;
    let status = fixture
        .wait_for(|status| {
            let shards = &status.namespaces["ns"].shards;
            shards.len() == 3 && shards.values().all(|shard| shard.ensemble_caught_up)
        })
        .await;
    // Each one is as big as before
    let shards = &status.namespaces["ns"].shards;
    assert!(shards.keys().eq(&[2, 10, 11]) || shards.keys().eq(&[1, 10, 11]));
    settle().await;
    assert_eq!(fixture.status().await.shard_id_generator, 12);
    assert_eq!(fixture.status().await.namespaces["ns"].shards.len(), 3);
    leader.close().await;
}

/// The splits come last: the leaders are only asked how big their shards are in a round that has nothing else to move.
#[compio::test]
async fn test_a_round_moves_the_replicas_before_it_splits() {
    let shards = [(1, shard(&["s1", "s2"]))];
    let names = ["s1", "s2", "s3"];
    let (fixture, leader, mut configured) = idle(&names, &shards, &["s2", "s3"]).await;
    configured.auto_split.get_or_insert_default().enabled = true;
    let has_asked = || !format!("{:?}", leader.overshoots.borrow()).contains("sampled: None");
    assert!(leader.run_round(&configured).await);
    assert_eq!(ensemble(&fixture.status().await, 1), ["s2", "s3"]);
    assert!(!has_asked());

    fixture.wait_for(is_settled).await;
    assert!(!leader.run_round(&configured).await);
    assert!(has_asked());
    leader.close().await;
}
