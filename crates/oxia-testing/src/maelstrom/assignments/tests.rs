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
use crate::proto::io::oxia::proto::v1::{NamespaceShardsAssignment, ShardAssignment};

#[test]
fn test_shard_assignments_leader() {
    let with_default = |namespace: NamespaceShardsAssignment| ShardAssignments {
        namespaces: [(DEFAULT_NAMESPACE.to_owned(), namespace)]
            .into_iter()
            .collect(),
        ..ShardAssignments::default()
    };
    let assignment = |shard: i64, leader: &str| ShardAssignment {
        shard,
        leader: leader.to_owned(),
        ..ShardAssignment::default()
    };
    let cases = [
        (
            "missing default namespace",
            ShardAssignments::default(),
            None,
        ),
        (
            "empty default namespace assignments",
            with_default(NamespaceShardsAssignment::default()),
            None,
        ),
        (
            "first assignment without leader",
            with_default(NamespaceShardsAssignment {
                assignments: vec![assignment(1, "")],
                ..NamespaceShardsAssignment::default()
            }),
            None,
        ),
        (
            "valid leader",
            with_default(NamespaceShardsAssignment {
                assignments: vec![assignment(0, "n1"), assignment(1, "n2")],
                ..NamespaceShardsAssignment::default()
            }),
            Some("n1"),
        ),
    ];
    for (name, assignments, want) in cases {
        assert_eq!(get_default_namespace_leader(&assignments), want, "{name}");
    }
}
