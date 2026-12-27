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

//! The tests of what a shard shows, and of what it has, before its files open.

use super::*;
use crate::director::tests::Env;

/// A shard whose files aren't open has no member here, whatever the stream of a leader, or a freeze,
/// says of it as it ends.
#[compio::test]
async fn a_shard_whose_files_are_closed_has_no_member() {
    let sd = Env::new().shard(1);
    sd.shard_ctx.become_follower();
    sd.shard_ctx.freeze(true);
    assert_eq!(sd.shard_ctx.role(), Role::NotMember);
    let err = sd.shard_ctx.status().unwrap_err();
    assert!(matches!(err, ShardError::NotMember), "{err}");
    let err = sd.leader().err().unwrap();
    let role = Role::NotMember;
    assert!(
        matches!(err, ShardError::NotLeader { role: r } if r == role),
        "{err}"
    );
}

#[compio::test]
#[should_panic(expected = "before its files opened")]
async fn a_shard_whose_files_never_opened_has_no_namespace() {
    let sd = Env::new().shard(1);
    let _ = sd.shard_ctx.namespace();
}
