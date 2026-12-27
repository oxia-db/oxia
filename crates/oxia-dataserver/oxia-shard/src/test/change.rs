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

use super::*;
use crate::director::tests::{Sd, simulate};

/// Whether an install of term 2 that runs ends for the change of `request`, which waits, and came before it
/// or after it.
fn ends_for(sd: &Sd, request: ChangeRequest, is_later: bool) -> bool {
    let change = |request| Change::new(sd, request, sd.inner.tasks.ctx().child_token());
    let before = (!is_later).then(|| change(request));
    let installing = change(ChangeRequest::new(ChangeKind::SendSnapshot, 2));
    installing.pending.runs_in.set(Some(2));
    installing.end_void();
    let _waiting = before.unwrap_or_else(|| change(request));
    installing.pending.ctx.is_cancelled()
}

#[compio::test]
async fn an_install_ends_for_a_deletion_that_came_before_it_too() {
    simulate(async |env| {
        let sd = env.shard(1);
        for (kind, term, if_before, if_later) in [
            (ChangeKind::DeleteShard, 2, true, true),
            (ChangeKind::DeleteShard, 1, false, false),
            (ChangeKind::NewTerm, 2, false, false),
            // The leader gave up on the first of the two alone
            (ChangeKind::SendSnapshot, 2, false, true),
            (ChangeKind::Replicate, 2, false, true),
            (ChangeKind::Replicate, INVALID_TERM, false, false),
            (ChangeKind::BecomeLeader, 2, false, false),
        ] {
            let request = ChangeRequest::new(kind, term);
            let ended = [false, true].map(|is_later| ends_for(&sd, request, is_later));
            assert_eq!(ended, [if_before, if_later], "{kind:?} {term}");
        }
        // A later term refuses the install that hasn't started, and ends the one that has
        assert!(ends_for(
            &sd,
            ChangeRequest::new(ChangeKind::NewTerm, 3),
            true
        ));
        assert!(sd.inner.changes.borrow().is_empty());
        sd.close().await;
    })
    .await;
}
