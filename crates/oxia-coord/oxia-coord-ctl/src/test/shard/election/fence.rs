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

use super::*;
use crate::shard::tests::fixtures::*;

/// A shard with these members, whose pending change replaces `from` with `to`.
fn changing_shard(ensemble: &[&str], from: &str, to: &str) -> ShardMetadata {
    ShardMetadata {
        ensemble_change: change(from, to).into(),
        ..new_shard(ensemble)
    }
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
