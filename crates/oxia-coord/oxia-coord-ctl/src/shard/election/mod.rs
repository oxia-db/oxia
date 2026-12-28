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

mod choice;
mod fence;
mod pinned;
mod term;
