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

//! The tests of what is committed of the log of a shard.

use super::*;

/// A leader tells more than this member holds, and never less than before. One that led forgets it.
#[test]
fn what_is_heard_is_apart_from_what_is_committed() {
    let mut commit = CommitOffset::at(1);
    let both = |commit: &CommitOffset| (commit.committed().get(), commit.heard());
    assert_eq!(both(&commit), (1, 1));
    commit.hear(5);
    commit.hear(3);
    assert_eq!(both(&commit), (1, 5));
    commit.commit(2);
    commit.commit(0);
    assert_eq!(both(&commit), (2, 5));
    commit.forget_heard();
    assert_eq!(both(&commit), (2, 2));
}
