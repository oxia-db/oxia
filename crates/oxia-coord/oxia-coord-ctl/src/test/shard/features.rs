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

use oxia_proto::io::oxia::proto::v1::ShardStatus;
use oxia_proto::replication::Feature;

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
