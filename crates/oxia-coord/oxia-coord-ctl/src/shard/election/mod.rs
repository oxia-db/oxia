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

//! The election of the leader of a shard in a new term, as `controller/shard/election` is in Go.
//! `tlaplus/OxiaReplication.tla` models it.
//!
//! # The steps
//!
//! ```text
//!            +----------------------+
//!            | 1. new term          |--x ShardNotElectable: the shard is being deleted,
//!            |    (`term`)          |    or the parent of a split past the point of no
//!            |    stores term+1,    |    return, or in a split while its ensemble changes,
//!            |    status Election   |    or its pending change isn't of its ensemble
//!            +----------------------+
//!                       |                the change of the ensemble, if any, is made on what
//!                       |                the election has from here on, not on what is stored
//!            +----------------------+
//!            | 2. pin the features  |    those that the whole ensemble supports, and those that
//!            |                      |    an election that failed found enabled
//!            +----------------------+
//!                       |
//!            +----------------------+
//!            | 3. fence (`fence`)   |--x QuorumMissing: no majority of the ensemble, or not half,
//!            |    NewTerm to the    |    rounded up, of the one before a pending change, which has
//!            |    ensemble, and to  |    `from` instead of `to`
//!            |    `from` of a       |
//!            |    pending change    |
//!            +----------------------+
//!                       |
//!            +----------------------+
//!            | 4. check the features|--x an enabled feature isn't pinned, which the next election
//!            |    (`pinned`)        |    pins, or a member doesn't support one
//!            +----------------------+
//!                       |
//!            +----------------------+
//!            | 5. choose the leader |    the fenced member with the highest head entry, which has
//!            |    (`choice`)        |    every committed entry
//!            +----------------------+
//!                       |
//!            +----------------------+
//!            | 6. store it          |    with the ensemble and its change, before the leader is
//!            |    status SteadyState|    told: if 7 fails, the next election starts from them
//!            +----------------------+
//!                       |
//!            +----------------------+
//!            | 7. BecomeLeader      |    the other fenced members of the ensemble follow
//!            +----------------------+
//!                       |
//!                       v
//! the workers of the term (`workers`), until the next one:
//!   - `fence_late_member`, for each member that missed the fence, which it adds as a follower
//!   - `wait_for_catch_up`: once a majority of the ensemble has committed the head entry of the leader,
//!     the pending change is finished, and once every member has, that is stored
//! ```
//!
//! A step that fails (x) fails the election, and another one starts from what is stored, a second later,
//! unless the shard can't be elected.
//!
//! # A change of the ensemble
//!
//! It replaces one member of the ensemble, `from`, with `to`, and stays pending in the status. A committed
//! entry is on a majority of the ensemble before the change, or of the one after it. As in Raft's joint
//! consensus, the fence includes one of its holders: a majority of the ensemble, and half, rounded up, of
//! the one before the change, which overlaps every majority of it. So `from` is in the fence, and may lead,
//! until the ensemble has every committed entry on a majority without it:
//!
//! ```text
//! ensemble {A,B,C}         ensemble {A,C,D}              ensemble {A,C,D}
//! change   none    ---->   change {from B, to D} ---->   change none
//!                  change                       finish   pending deletion {B}
//! ```
//!
//! The election chooses among the fenced members of the ensemble and `from`:
//!
//! - a member of the ensemble has the highest head entry: it leads. The change is finished if `to` has
//!   the highest one too, as it has every committed entry then, and stays pending otherwise;
//! - `from` is ahead of all of them: it goes back into the ensemble in place of `to`, and leads. The change is
//!   undone, as Raft goes back to the configuration before a change that isn't committed, and the copy of
//!   `to` is deleted.
//!
//! How far the members have caught up is only known to the workers: after a restart of the coordinator, an
//! election finishes the change.

mod choice;
mod election;
mod fence;
mod pinned;
mod term;
mod workers;

pub(super) use self::fence::majority;
pub(super) use self::term::registered;
pub(super) use self::workers::ElectedTerm;
