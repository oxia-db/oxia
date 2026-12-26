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

//! The tests of what a shard publishes before its first role, and after its last.

use roble::sim::SimFs;

use super::*;
use crate::replication::tests::FakeReplicationProvider;

/// A shard whose files aren't open has no member here, whatever the stream of a leader, or a freeze,
/// says of it as it ends.
#[test]
fn a_shard_whose_files_are_closed_has_no_member() {
    let published = Published::<SimFs, FakeReplicationProvider>::default();
    published.follow();
    published.freeze(true);
    assert_eq!(published.role(), Role::NotMember);
    let err = published.status().unwrap_err();
    assert!(matches!(err, ShardError::NotMember), "{err}");
    let err = published.ask_leader(|_| ()).unwrap_err();
    let role = Role::NotMember;
    assert!(
        matches!(err, ShardError::NotLeader { role: r } if r == role),
        "{err}"
    );
}
