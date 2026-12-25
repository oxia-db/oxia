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

use http::{HeaderMap, HeaderName};
use oxia_dsapi::headers::{
    METADATA_SPLIT_HASH_RANGE_MAX, METADATA_SPLIT_HASH_RANGE_MIN,
    METADATA_SPLIT_PARENT_HASH_RANGE_MAX, METADATA_SPLIT_PARENT_HASH_RANGE_MIN, METADATA_TERM,
};

use super::*;

/// The headers of a stream tell the shard that it is for, and the range of the split child
/// that it observes for, if any.
#[test]
fn test_set_split_hash_range() {
    let headers = |headers: &[(&'static str, &str)]| {
        let headers = headers
            .iter()
            .map(|(name, value)| (HeaderName::from_static(name), value.parse().unwrap()));
        HeaderMap::from_iter(headers)
    };
    let shard = [
        (METADATA_SHARD_ID, "1"),
        (METADATA_NAMESPACE, "default"),
        (METADATA_TERM, "2"),
    ];
    let head = Head::read(&headers(&shard)).unwrap();
    assert_eq!(
        (head.shard, head.namespace.as_str(), head.term),
        (1, "default", 2)
    );
    assert_eq!(head.split, None);

    let split = [
        (METADATA_SPLIT_HASH_RANGE_MIN, "100"),
        (METADATA_SPLIT_HASH_RANGE_MAX, "200"),
    ];
    let head = Head::read(&headers(&[&shard[..], &split].concat())).unwrap();
    let range = head.split.unwrap();
    assert_eq!((range.hash_range.min, range.hash_range.max), (100, 200));
    assert_eq!(range.parent_hash_range, None);

    let parent = [
        (METADATA_SPLIT_PARENT_HASH_RANGE_MIN, "0"),
        (METADATA_SPLIT_PARENT_HASH_RANGE_MAX, "300"),
    ];
    let head = Head::read(&headers(&[&shard[..], &split, &parent].concat())).unwrap();
    let parent = head.split.unwrap().parent_hash_range.unwrap();
    assert_eq!((parent.min, parent.max), (0, 300));
}
