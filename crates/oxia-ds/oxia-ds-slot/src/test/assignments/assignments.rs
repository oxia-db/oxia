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

use oxia_proto::DEFAULT_NAMESPACE;
use oxia_proto::replication::KeySortingType;
use oxia_sharding::generate_assignments;

use super::*;

/// A standalone server leads its shards for any authority, and names none as their leader.
#[test]
fn test_assignments_standalone() {
    let message = generate_assignments(2, KeySortingType::NATURAL);
    let assignments = Assignments::standalone(message);
    assert!(assignments.is_standalone());
    assert!(assignments.allows("any:6648"));
    assert_eq!((assignments.leader(0), assignments.leader(1)), (None, None));
    assert!(assignments.has_namespace(DEFAULT_NAMESPACE));
    assert!(!assignments.has_namespace("other"));
    assert!(assignments.answer("other", None).is_empty());
}
