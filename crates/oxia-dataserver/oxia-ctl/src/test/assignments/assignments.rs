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

/// The log of a new version shows the leaders of the shards, and the
/// authorities, in order and as text.
#[test]
fn test_assignments_debug() {
    let shard = |shard, leader: &str| ShardAssignment {
        shard,
        leader: leader.into(),
        ..ShardAssignment::default()
    };
    let namespace = |assignments| NamespaceShardsAssignment {
        assignments,
        ..NamespaceShardsAssignment::default()
    };
    let namespaces = [
        (
            "ns".to_owned(),
            namespace(vec![shard(3, "s3:1"), shard(2, "")]),
        ),
        (DEFAULT_NAMESPACE.to_owned(), namespace(vec![])),
    ];
    let message = ShardAssignments {
        namespaces: namespaces.into_iter().collect(),
        allowed_authorities: vec![b"b:1".to_vec(), b"a\xff:1".to_vec()],
        ..ShardAssignments::default()
    };
    assert_eq!(
        format!("{:?}", Assignments::from(message)),
        r#"Assignments { leaders: {"default": {}, "ns": {2: "", 3: "s3:1"}}, allowed_authorities: {"a\\xff:1", "b:1"}, .. }"#
    );
}

/// A standalone server leads its shards for any authority, and names none as their leader.
#[test]
fn test_assignments_standalone() {
    let message = generate_assignments(2, KeySortingType::NATURAL);
    let assignments = Assignments::standalone(message);
    assert!(assignments.is_standalone());
    assert!(assignments.allows("any:6648"));
    assert_eq!((assignments.leader(0), assignments.leader(1)), (None, None));
    let namespace = assignments.namespace(DEFAULT_NAMESPACE).unwrap();
    let shards: Vec<_> = namespace
        .assignments
        .iter()
        .map(|shard| shard.shard)
        .collect();
    assert_eq!(shards, [0, 1]);
}

const fn shard(id: i64, min: u32, max: u32) -> Shard {
    Shard { id, min, max }
}

#[test]
fn test_generate_shards() {
    let cases: [(&str, i64, u32, &[Shard]); 5] = [
        ("1-shard", 0, 1, &[shard(0, 0, u32::MAX)]),
        (
            "2-shards",
            0,
            2,
            &[shard(0, 0, 2147483647), shard(1, 2147483648, u32::MAX)],
        ),
        (
            "3-shards",
            0,
            3,
            &[
                shard(0, 0, 1431655765),
                shard(1, 1431655766, 2863311531),
                shard(2, 2863311532, u32::MAX),
            ],
        ),
        (
            "4-shards",
            0,
            4,
            &[
                shard(0, 0, 1073741823),
                shard(1, 1073741824, 2147483647),
                shard(2, 2147483648, 3221225471),
                shard(3, 3221225472, u32::MAX),
            ],
        ),
        (
            "2-shards-different-base-id",
            5,
            2,
            &[shard(5, 0, 2147483647), shard(6, 2147483648, u32::MAX)],
        ),
    ];
    for (name, base_id, num_shards, expected) in cases {
        assert_eq!(generate_shards(base_id, num_shards), expected, "{name}");
    }
}
