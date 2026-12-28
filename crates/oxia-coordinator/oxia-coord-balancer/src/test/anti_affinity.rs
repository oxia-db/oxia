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

use crate::tests::fixtures::{cluster, one_per_zone, set_zones};

#[test]
fn test_conflicts() {
    let mut stats = cluster(&["n0", "n1", "n2", "n3"], &[]);
    set_zones(&mut stats, &["z0", "z1", "z2"]);
    let zones = one_per_zone();
    let conflicts = |stats: &_, zones: &_, members: &[usize], data_server| {
        super::conflicts(stats, zones, members.iter().copied(), data_server)
    };

    assert!(!conflicts(&stats, &[], &[1], 3));
    assert!(conflicts(&stats, &zones, &[1], 3), "it lacks the label");
    assert!(!conflicts(&stats, &zones, &[1], 2));

    set_zones(&mut stats, &["z0", "z1", "z0"]);
    assert!(!conflicts(&stats, &zones, &[1], 2));
    assert!(conflicts(&stats, &zones, &[0], 2));
    assert!(
        !conflicts(&stats, &zones, &[3], 2),
        "the member lacks the label"
    );
}
