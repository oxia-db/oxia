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

//! The tests of the offsets of a shard.

use super::*;

/// The applied offset moves the committed one, never back.
#[test]
fn test_offsets_set_applied_commits() {
    let offsets = Offsets::at(INVALID_OFFSET);
    let both = || (offsets.applied_offset(), offsets.commit_offset());
    offsets.set_commit(INVALID_OFFSET);
    offsets.set_applied(INVALID_OFFSET);
    assert_eq!(both(), (INVALID_OFFSET, INVALID_OFFSET));
    offsets.set_applied(1);
    assert_eq!(both(), (1, 1));
    offsets.set_commit(0);
    assert_eq!(both(), (1, 1));
    offsets.set_commit(2);
    assert_eq!(both(), (1, 2));
}

/// What a leader told a member is no commit offset of its own, and goes back only to that.
#[test]
fn test_offsets_hear_is_not_a_commit() {
    let offsets = Offsets::at(1);
    let both = || (offsets.commit_offset(), offsets.heard_offset());
    assert_eq!(both(), (1, 1));
    offsets.clone().hear(5);
    offsets.hear(3);
    assert_eq!(both(), (1, 5));
    offsets.set_commit(2);
    assert_eq!(both(), (2, 5));
    offsets.forget_heard();
    assert_eq!(both(), (2, 2));
}
