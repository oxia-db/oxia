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

use oxia_common::constant::METADATA_SPLIT_HASH_RANGE_MAX;
use oxia_common::constant::METADATA_SPLIT_HASH_RANGE_MIN;
use oxia_common::constant::METADATA_SPLIT_PARENT_HASH_RANGE_MAX;
use oxia_common::constant::METADATA_SPLIT_PARENT_HASH_RANGE_MIN;
use oxia_proto::io::oxia::proto::v1::Int32HashRange;

use super::*;

#[test]
fn test_follower_cursor_split_metadata() {
    let child = Int32HashRange {
        min_hash_inclusive: 0,
        max_hash_inclusive: 100,
        ..Int32HashRange::default()
    };
    let parent = Int32HashRange {
        min_hash_inclusive: 0,
        max_hash_inclusive: 200,
        ..Int32HashRange::default()
    };
    let pairs = |pairs: &[(&'static str, &str)]| {
        pairs
            .iter()
            .map(|(key, value)| (*key, value.to_string()))
            .collect::<Vec<_>>()
    };
    assert_eq!(split_metadata(None, None), pairs(&[]));
    assert_eq!(
        split_metadata(Some(&child), None),
        pairs(&[
            (METADATA_SPLIT_HASH_RANGE_MIN, "0"),
            (METADATA_SPLIT_HASH_RANGE_MAX, "100"),
        ])
    );
    assert_eq!(
        split_metadata(Some(&child), Some(&parent)),
        pairs(&[
            (METADATA_SPLIT_HASH_RANGE_MIN, "0"),
            (METADATA_SPLIT_HASH_RANGE_MAX, "100"),
            (METADATA_SPLIT_PARENT_HASH_RANGE_MIN, "0"),
            (METADATA_SPLIT_PARENT_HASH_RANGE_MAX, "200"),
        ])
    );
}
