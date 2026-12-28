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

use oxia_proto::io::oxia::proto::v1::SplitMetadata;
use oxia_proto::replication::Feature;

use super::*;
use crate::shard::tests::fixtures::*;

const ENSEMBLE: [&str; 3] = ["s1", "s2", "s3"];
const CHECKSUM: [Feature; 1] = [Feature::FEATURE_DB_CHECKSUM];
const UPGRADED: [Feature; 2] = [
    Feature::FEATURE_DB_CHECKSUM,
    Feature::FEATURE_ORDERED_WRITES,
];

/// The three members answer the fence, and s1 leads, as its log is the longest.
fn elect_s1(cluster: &Cluster) {
    cluster.fences("s1", 1, 0);
    cluster.fences("s2", 1, -1);
    cluster.fences("s3", 1, -1);
    cluster.leads("s1");
}

/// Waits until s1 is told to lead `term`, with `pinned`.
async fn expect_leader_with(cluster: &Cluster, term: i64, pinned: &[Feature]) {
    let request = cluster.get("s1").become_leader.expect(SHARD, term).await;
    assert_eq!(request.features_supported, features(pinned));
}

/// A term pins what all the members support, for them and for the leader. Go's
/// `TestNewControllerNegotiatesFeaturesSupportedByAllNodes` and
/// `TestNewControllerNegotiatesFeaturesOfMixedVersions` too.
#[compio::test]
async fn test_new_controller_pins_negotiated_features() {
    let old: &[Feature] = &[];
    for (supported, pinned) in [(CHECKSUM.as_slice(), CHECKSUM.as_slice()), (old, old)] {
        let cluster = Cluster::new(new_shard(&ENSEMBLE)).await;
        cluster.owner.supports("s1", &UPGRADED);
        cluster.owner.supports("s2", &UPGRADED);
        cluster.owner.supports("s3", supported);
        cluster.fences_with("s1", 1, 0, pinned);
        cluster.fences("s2", 1, -1);
        cluster.fences("s3", 1, -1);
        cluster.leads("s1");
        let controller = cluster.controller();
        cluster.expect_fence_with(&ENSEMBLE, 2, pinned).await;
        expect_leader_with(&cluster, 2, pinned).await;
        cluster.wait_for_leader("s1", 2).await;
        controller.close().await;
    }
}

/// A member of an old version would apply the entries in another way than the others, which have a feature
/// enabled: the shard has no leader until it's replaced, or upgraded.
#[compio::test]
async fn test_new_controller_does_not_elect_ensemble_missing_enabled_feature() {
    let cluster = Cluster::new(new_shard(&ENSEMBLE)).await;
    cluster.owner.supports("s1", &CHECKSUM);
    cluster.owner.supports("s2", &CHECKSUM);
    for _ in 0..2 {
        cluster.fences_with("s1", 1, 0, &CHECKSUM);
        cluster.fences("s2", 1, -1);
        cluster.fences("s3", 1, -1);
    }
    let controller = cluster.controller();
    cluster.expect_fence_with(&ENSEMBLE, 2, &[]).await;
    cluster.expect_fence_with(&ENSEMBLE, 3, &[]).await;
    controller.close().await;
    assert!(cluster.get("s1").become_leader.take_requests().is_empty());
    assert_eq!(cluster.shard().await.status, ShardStatus::Election);
}

/// A member that is down since this coordinator started, whose features aren't known, doesn't hold up the
/// election: the first one finds what is enabled, and the second one pins it. The member is checked as it joins.
#[compio::test]
async fn test_new_controller_pins_enabled_features_with_unknown_member() {
    let cluster = Cluster::new(new_shard(&ENSEMBLE)).await;
    cluster.owner.supports("s1", &CHECKSUM);
    cluster.owner.supports("s2", &CHECKSUM);
    cluster.get("s3").fail(unreachable());
    for _ in 0..2 {
        cluster.fences_with("s1", 1, 0, &CHECKSUM);
        cluster.fences("s2", 1, -1);
    }
    cluster.leads("s1");
    let controller = cluster.controller();
    cluster.expect_fence_with(&["s1", "s2"], 2, &[]).await;
    cluster.expect_fence_with(&["s1", "s2"], 3, &CHECKSUM).await;
    expect_leader_with(&cluster, 3, &CHECKSUM).await;
    cluster.wait_for_leader("s1", 3).await;
    controller.close().await;
}

/// A handshake ends while the election fences the members: another one pins what the whole ensemble supports by
/// then.
#[compio::test]
async fn test_new_controller_pins_features_of_handshake_during_fencing() {
    let cluster = Cluster::new(new_shard(&ENSEMBLE)).await;
    cluster.owner.supports("s1", &CHECKSUM);
    cluster.owner.supports("s2", &CHECKSUM);
    let controller = cluster.controller();
    cluster.expect_fence_with(&ENSEMBLE, 2, &[]).await;
    cluster.owner.supports("s3", &CHECKSUM);
    elect_s1(&cluster);
    elect_s1(&cluster);
    cluster.expect_fence_with(&ENSEMBLE, 3, &CHECKSUM).await;
    expect_leader_with(&cluster, 3, &CHECKSUM).await;
    cluster.wait_for_leader("s1", 3).await;
    controller.close().await;
}

/// The handshake of a member ends after the election, which it missed: another one pins what the whole ensemble
/// supports.
#[compio::test]
async fn test_controller_features_discovered_pins_features_after_election() {
    let cluster = Cluster::new(steady_shard(2, &ENSEMBLE)).await;
    cluster.owner.supports("s1", &CHECKSUM);
    cluster.owner.supports("s2", &CHECKSUM);
    let controller = cluster.steady_controller().await;

    // It's of an old version
    controller.features_discovered("s3");
    settled(&controller).await;
    assert_eq!(cluster.shard().await.term, 2);
    // It's upgraded, and another data server, which isn't a member, tells its features first
    cluster.owner.supports("s3", &CHECKSUM);
    controller.features_discovered("s4");
    settled(&controller).await;
    assert_eq!(cluster.shard().await.term, 2);
    assert!(cluster.get("s1").get_status.take_requests().is_empty());

    cluster.reports_features("s1", 2, &[]);
    elect_s1(&cluster);
    controller.features_discovered("s3");
    cluster.expect_fence_with(&ENSEMBLE, 3, &CHECKSUM).await;
    expect_leader_with(&cluster, 3, &CHECKSUM).await;
    cluster.wait_for_leader("s1", 3).await;
    controller.close().await;
}

/// The term pins the features already, or the leader is of a version that doesn't tell them: the election that
/// replaces it as it's upgraded negotiates them.
#[compio::test]
async fn test_controller_features_discovered_after_restart_keeps_term() {
    for has_report in [true, false] {
        let cluster = Cluster::new(steady_shard(3, &ENSEMBLE)).await;
        let controller = cluster.steady_controller().await;
        if has_report {
            cluster.reports_features("s1", 3, &UPGRADED);
        } else {
            cluster.answers_status("s1", 3, ServingStatus::LEADER, 10);
        }
        // They come together, and are looked at once
        for name in ENSEMBLE {
            cluster.owner.supports(name, &UPGRADED);
            controller.features_discovered(name);
        }
        cluster.get("s1").get_status.expect(SHARD, 0).await;
        settled(&controller).await;
        controller.close().await;
        assert_eq!(cluster.shard().await, steady_shard(3, &ENSEMBLE));
        assert!(cluster.get("s1").get_status.take_requests().is_empty());
    }
}

/// The features are told while an election runs, which may take a while: they aren't lost.
#[compio::test]
async fn test_controller_features_discovered_during_election_is_not_dropped() {
    let cluster = Cluster::new(new_shard(&ENSEMBLE)).await;
    cluster.owner.supports("s1", &CHECKSUM);
    cluster.owner.supports("s2", &CHECKSUM);
    cluster.fences("s1", 1, 0);
    cluster.fences("s2", 1, -1);
    cluster.fences("s3", 1, -1);
    let controller = cluster.controller();
    expect_leader_with(&cluster, 2, &[]).await;

    for i in 0..100 {
        controller.features_discovered(&format!("other-{i}"));
    }
    cluster.owner.supports("s3", &CHECKSUM);
    controller.features_discovered("s3");
    cluster.leads("s1");
    cluster.reports_features("s1", 2, &[]);
    elect_s1(&cluster);
    expect_leader_with(&cluster, 3, &CHECKSUM).await;
    cluster.wait_for_leader("s1", 3).await;
    controller.close().await;
}

/// The features of a data server are told once: a status that can't be read only delays the check.
#[compio::test]
async fn test_controller_handle_features_discovered_retries_shard_status_load_error() {
    let cluster = Cluster::new(steady_shard(3, &ENSEMBLE)).await;
    let controller = cluster.steady_controller().await;
    for name in ENSEMBLE {
        cluster.owner.supports(name, &CHECKSUM);
    }
    cluster.reports_features("s1", 3, &[]);
    elect_s1(&cluster);
    cluster.fail_loads(2).await;
    controller.features_discovered("s2");
    cluster.wait_for_leader("s1", 4).await;
    controller.close().await;
}

/// A check that can't be made now is made again by the periodic tasks: the leader doesn't answer, or doesn't
/// lead the term.
#[compio::test]
async fn test_controller_handle_periodic_tasks_retries_term_features_check() {
    let mut cluster = Cluster::new(steady_shard(3, &ENSEMBLE)).await;
    cluster.periods.periodic_tasks = Duration::from_millis(10);
    let controller = cluster.steady_controller().await;
    for name in ENSEMBLE {
        cluster.owner.supports(name, &UPGRADED);
    }
    cluster.get("s1").get_status.answer(Err(unreachable()));
    cluster.reports_features("s1", 4, &CHECKSUM);
    cluster.follows("s1", 3, 0);
    cluster.reports_features("s1", 3, &CHECKSUM);
    elect_s1(&cluster);
    controller.features_discovered("s3");
    cluster.expect_fence_with(&ENSEMBLE, 4, &UPGRADED).await;
    cluster.wait_for_leader("s1", 4).await;
    assert_eq!(cluster.get("s1").get_status.take_requests().len(), 4);
    controller.close().await;
}

/// The features of the term are checked once the shard is steady, and isn't being split: until then, the check
/// stays due.
#[compio::test]
async fn test_controller_check_term_features_waits_for_steady_state() {
    let cluster = Cluster::with_shards([]).await;
    cluster.owner.supports("s1", &CHECKSUM);
    let controller = cluster.controller();
    let mut turn = Turn {
        is_features_check_due: true,
        ..Default::default()
    };
    let split = ShardMetadata {
        split: SplitMetadata {
            child_shard_ids: vec![6, 7],
            ..Default::default()
        }
        .into(),
        ..steady_shard(2, &["s1"])
    };
    for shard in [new_shard(&["s1"]), split] {
        controller.check_term_features(&mut turn, &shard).await;
        assert!(turn.is_features_check_due);
    }
    assert!(cluster.get("s1").get_status.take_requests().is_empty());
    controller.close().await;
}

/// A member that missed the fence joins later: the leader gets the features that it supports.
#[compio::test]
async fn test_new_controller_reports_features_of_rejoining_follower() {
    let cluster = Cluster::new(new_shard(&ENSEMBLE)).await;
    for name in ENSEMBLE {
        cluster.owner.supports(name, &CHECKSUM);
    }
    cluster.fences("s1", 1, 0);
    cluster.fences("s2", 1, -1);
    cluster.misses_fence("s3");
    cluster.fences("s3", 1, -1);
    cluster.leads("s1");
    cluster
        .get("s1")
        .add_follower
        .answer(Ok(Default::default()));
    let controller = cluster.controller();
    cluster
        .expect_fence_with(&["s1", "s2", "s3", "s3"], 2, &CHECKSUM)
        .await;
    let request = cluster.get("s1").add_follower.expect(SHARD, 2).await;
    assert_eq!(request.follower_features.supported, features(&CHECKSUM));
    controller.close().await;
}
