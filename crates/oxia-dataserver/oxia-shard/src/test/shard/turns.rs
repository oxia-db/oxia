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

//! The tests of what ends the change that runs, whichever of the two was asked for first: the tasks of two
//! changes needn't start in their order.

use crate::director::tests::{Sd, simulate};
use crate::shard::*;

/// Whether an install of term 2 that runs ends for a change that `asked`, which waits, and came before it
/// or after it.
fn ends_for(sd: &Sd, asked: Asked, is_later: bool) -> bool {
    let turn = |asked| Turn::new(sd, asked, sd.inner.tasks.ctx().child_token());
    let before = (!is_later).then(|| turn(asked));
    let mut installing = turn(Asked::new(Call::SendSnapshot, 2));
    installing.start(1).unwrap();
    let _waiting = before.unwrap_or_else(|| turn(asked));
    let has_ended = installing.change.ctx.is_cancelled();
    // It hasn't changed the shard
    installing.took = None;
    has_ended
}

#[compio::test]
async fn an_install_ends_for_a_deletion_that_came_before_it_too() {
    simulate(async |env| {
        let sd = env.shard(1);
        for (call, term, if_before, if_later) in [
            (Call::DeleteShard, 2, true, true),
            (Call::DeleteShard, 1, false, false),
            (Call::NewTerm, 2, false, false),
            // The leader gave up on the first of the two alone
            (Call::SendSnapshot, 2, false, true),
            (Call::Replicate, 2, false, true),
            (Call::Replicate, INVALID_TERM, false, false),
            (Call::BecomeLeader, 2, false, false),
        ] {
            let asked = Asked::new(call, term);
            let ended = [false, true].map(|is_later| ends_for(&sd, asked, is_later));
            assert_eq!(ended, [if_before, if_later], "{call:?} {term}");
        }
        // A later term refuses the install that hasn't started, and ends the one that has
        assert!(ends_for(&sd, Asked::new(Call::NewTerm, 3), true));
        assert!(sd.inner.changes.borrow().is_empty());
        sd.close().await;
    })
    .await;
}
