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

use oxia_error::ProtocolError;
use oxia_proto::replication::Feature;

use super::*;
use crate::shard::tests::fixtures::*;

fn new_term(term: i64) -> NewTermRequest {
    NewTermRequest {
        shard: SHARD,
        term,
        ..Default::default()
    }
}

/// A shard with these members, whose pending change replaces `from` with `to`.
fn changing_shard(ensemble: &[&str], from: &str, to: &str) -> ShardMetadata {
    ShardMetadata {
        ensemble_change: change(from, to).into(),
        ..new_shard(ensemble)
    }
}

/// The offset of the head entry of each member that is fenced, in the order of their names.
fn heads(fence: &Fence) -> Vec<(&str, i64)> {
    let heads = fence
        .members
        .iter()
        .map(|m| (m.server.name_or_default(), m.head.offset));
    let mut heads: Vec<_> = heads.collect();
    heads.sort_unstable();
    heads
}

/// Whether `fenced` are enough.
fn is_fenced(shard: &ShardMetadata, fenced: &[&str]) -> bool {
    let fenced = servers(fenced).into_iter().map(|server| FencedMember {
        server,
        head: EntryId::default(),
        commit_offset: None,
    });
    is_quorum(shard, &fenced.collect::<Vec<_>>())
}

/// The fence has the head entries of the members, and of the one that the pending change removes, and the
/// features that they have enabled.
#[compio::test]
async fn test_election_fence_quorum_returns_head_entries() {
    let cluster = Cluster::with_shards([]).await;
    let controller = cluster.controller();
    cluster.fences_with("s1", 1, 100, &[Feature::FEATURE_DB_CHECKSUM]);
    cluster.fences("s2", 1, 95);
    cluster.misses_fence("s3");
    cluster.fences("s4", 1, 101);

    let shard = changing_shard(&["s1", "s2", "s3"], "s4", "s3");
    let fence = controller.fence(&new_term(2), &shard).await.unwrap();
    assert_eq!(heads(&fence), [("s1", 100), ("s2", 95), ("s4", 101)]);
    assert_eq!(fence.enabled_features, [Feature::FEATURE_DB_CHECKSUM]);
    cluster.expect_fence(&["s1", "s2", "s3", "s4"], 2).await;
    controller.close().await;
}

#[compio::test]
async fn test_election_fence_quorum_fails_without_quorum() {
    let cluster = Cluster::with_shards([]).await;
    let controller = cluster.controller();
    cluster.fences("s1", 1, 0);
    cluster.misses_fence("s2");
    let refused = ProtocolError::NotInitialized;
    cluster.get("s3").new_term.answer(Err(refused.into()));

    let shard = new_shard(&["s1", "s2", "s3"]);
    let error = controller.fence(&new_term(2), &shard).await.unwrap_err();
    assert!(error.is_not_initialized());
    let error = error.to_string();
    assert!(error.contains("a quorum of the members"), "{error}");
    assert!(error.contains("unreachable"), "{error}");
    controller.close().await;
}

/// A majority of the fenced data servers that has a single member of the ensemble isn't enough: the
/// election waits for another member, longer than its grace.
#[compio::test]
async fn test_election_fence_quorum_waits_for_ensemble_majority() {
    let cluster = Cluster::with_shards([]).await;
    let controller = cluster.controller();
    cluster.fences("s1", 1, 0);
    cluster.fences("s4", 1, 0);
    let late = async {
        cluster.expect_fence(&["s2"], 2).await;
        oxia_rt::sleep(2 * cluster.periods.fence_grace).await;
        cluster.fences("s2", 1, 0);
    };

    let (request, shard) = (new_term(2), changing_shard(&["s1", "s2"], "s4", "s2"));
    let (fence, ()) = futures_util::join!(controller.fence(&request, &shard), late);
    assert_eq!(heads(&fence.unwrap()), [("s1", 0), ("s2", 0), ("s4", 0)]);
    controller.close().await;
}

/// Once a quorum is fenced, the election waits a little for the others, and goes on without those that don't
/// answer in time.
#[compio::test]
async fn test_election_fence_quorum_waits_for_grace_period() {
    let mut cluster = Cluster::with_shards([]).await;
    cluster.periods.fence_grace = Duration::from_millis(100);
    let controller = cluster.controller();
    for name in ["s1", "s2", "s3", "s4"] {
        cluster.fences(name, 1, 0);
    }
    // The one that the change removes answers during the grace, with a feature that it has enabled
    let late = async {
        cluster.expect_fence(&["s6"], 2).await;
        oxia_rt::sleep(Duration::from_millis(1)).await;
        cluster.fences_with("s6", 1, 0, &[Feature::FEATURE_DB_CHECKSUM]);
    };

    let shard = changing_shard(&["s1", "s2", "s3", "s4", "s5"], "s6", "s5");
    let request = new_term(2);
    let (fence, ()) = futures_util::join!(controller.fence(&request, &shard), late);
    let fence = fence.unwrap();
    let expected = [("s1", 0), ("s2", 0), ("s3", 0), ("s4", 0), ("s6", 0)];
    assert_eq!(heads(&fence), expected);
    assert_eq!(fence.enabled_features, [Feature::FEATURE_DB_CHECKSUM]);
    controller.close().await;
}

/// With the member that the change removes, a majority of the ensemble must still be fenced.
#[test]
fn test_election_fence_quorum_requires_ensemble_majority() {
    let shard = changing_shard(&["s1", "s2"], "s4", "s2");
    assert!(!is_fenced(&shard, &["s1", "s4"]));
    assert!(is_fenced(&shard, &["s1", "s2"]));
}

/// Without `from` and `to`, the others are a majority of the ensemble before the change, and of the one after
/// it.
#[test]
fn test_election_fence_quorum_succeeds_without_from_and_to() {
    let shard = changing_shard(&["s1", "s2", "s3"], "s4", "s3");
    assert!(is_fenced(&shard, &["s1", "s2"]));
}

/// To overlap every majority of an even number of members before the change takes one less than a majority:
/// without `from`, a majority of the ensemble that has `to` is enough.
#[test]
fn test_election_fence_quorum_succeeds_without_from_with_even_replication_factor() {
    let shard = changing_shard(&["s1", "s2"], "s6", "s2");
    assert!(is_fenced(&shard, &["s1", "s2"]));
    let shard = changing_shard(&["s1", "s2", "s3", "s4"], "s6", "s4");
    assert!(is_fenced(&shard, &["s1", "s2", "s4"]));
}

/// A majority of the ensemble that has `to` isn't enough if it isn't one of the ensemble before the change: the
/// entries committed before it may be on the others only.
#[test]
fn test_election_fence_quorum_requires_old_ensemble_majority() {
    let shard = changing_shard(&["s1", "s2", "s3"], "s4", "s3");
    assert!(!is_fenced(&shard, &["s1", "s3"]));
    assert!(is_fenced(&shard, &["s1", "s3", "s4"]));
}

/// A shard without members, such as in a status that was edited by hand, has no quorum.
#[test]
fn test_election_fence_quorum_requires_a_member() {
    assert!(!is_fenced(&new_shard(&[]), &[]));
}

#[test]
fn test_majority_overlaps_any_other_majority() {
    for size in 1..=9 {
        let majority = majority(size);
        assert!(
            2 * majority > size,
            "a majority of {size} overlaps any other one"
        );
        assert!(2 * (majority - 1) <= size, "one less of {size} doesn't");
    }
}

/// What the fence has of the ensemble before the change.
#[test]
fn test_majority_overlap_overlaps_every_majority() {
    for size in 1..=9_usize {
        let overlap = size.div_ceil(2);
        assert!(
            overlap + majority(size) > size,
            "it overlaps every majority of {size}"
        );
        assert!(
            overlap - 1 + majority(size) <= size,
            "one less of {size} doesn't"
        );
    }
}
