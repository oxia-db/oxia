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

/// Go's TestShardMetadataGetStatusOrDefaultNil, and a status that this version doesn't know.
#[test]
fn test_shard_metadata_get_status_or_default() {
    let status = |status: i32| {
        let shard = ShardMetadata {
            status: status.into(),
            ..Default::default()
        };
        shard.status_or_default()
    };
    assert_eq!(status(2), ShardStatus::Election);
    assert_eq!(status(0), ShardStatus::ShardStatusUnknown);
    assert_eq!(status(99), ShardStatus::ShardStatusUnknown);
}

#[test]
fn test_shard_metadata_is_split_child() {
    let shard = |children: &[i64]| ShardMetadata {
        split: SplitMetadata {
            child_shard_ids: children.to_vec(),
            ..Default::default()
        }
        .into(),
        ..Default::default()
    };
    assert!(shard(&[]).is_split_child());
    assert!(!shard(&[1, 2]).is_split_child());
    assert!(!ShardMetadata::default().is_split_child());
}

/// Go's TestSplitMetadataGetPhaseOrDefaultNil, and a phase that this version doesn't know.
#[test]
fn test_split_metadata_get_phase_or_default() {
    let phase = |phase: i32| {
        let split = SplitMetadata {
            phase: phase.into(),
            ..Default::default()
        };
        split.phase_or_default()
    };
    assert_eq!(phase(2), SplitPhase::Cutover);
    assert_eq!(phase(0), SplitPhase::Bootstrap);
    assert_eq!(phase(99), SplitPhase::Bootstrap);
}
