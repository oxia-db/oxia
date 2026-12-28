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

//! The split of the shard in two, as `controller/shard/shard_split_controller.go` is in Go. The controller of
//! the parent drives it, and owns the two children until it ends: only then do they get controllers of their
//! own.
//!
//! # The steps
//!
//! ```text
//!   the children are stored beside the parent, without a leader (`split`)
//!                          |
//!                          v
//!                    +-----------+  their members are emptied, and observe the leader of the parent:
//!      +-----------> | Bootstrap |  it sends them a snapshot of its data, then its entries, of which
//!      |             +-----------+  they keep those of their range (`bootstrap`)
//!      |                   |
//!  the parent        +-----------+  a majority of each child applies what the parent has committed
//!  has a new    <----| CatchUp   |  (`catch_up`)
//!  term              +-----------+
//!      ^                   |
//!      |             +-----------+  the parent is frozen, as it takes no more writes, and the same
//!      +-------------| Cutover   |  majorities apply the last ones (`cut_over`)
//!                    +-----------+
//!                          |        the point of no return: the parent has a new term, without a leader
//!                    +-----------+
//!                    | Finalize  |  the parent is fenced in it (`complete`)
//!                    +-----------+
//!                          |
//!                          v
//!   the children are shards as any other, which need their first leader, and the parent is being deleted
//! ```
//!
//! Before the point of no return, a split that takes more than 5 minutes, or whose child is gone, is given up
//! (`abort`): the parent goes on alone, and the children are being deleted.
//!
//! A worker, `run_split`, takes the steps, each from what is stored: after a restart of the coordinator, the
//! split goes on from there. A step that fails is tried again. What is stored is as Go's coordinator stores
//! it, so that one can go on with the split of the other.
//!
//! # The terms
//!
//! The clients use the parent until the point of no return, and it can elect between any two steps. Its new
//! term ends the streams to the children, so the split starts over: `parent_term_at_bootstrap` isn't the term
//! of the parent any more. No step but the cutover holds the turn of the parent while it waits, and the
//! cutover does so for 10 s at most. A step that an election overtakes stores nothing.
//!
//! The streams of the parent are of its term, and only open to a member that is in the same one. So the
//! children take it at the bootstrap, and nobody leads them in it: their first election takes the next one.
//!
//! Only one coordinator empties members in a term, the one that stored it for the children. Another one that
//! finds a bootstrap that has begun, and hasn't ended, elects the parent first: the last coordinator may not know
//! yet that it doesn't lead any more, and a member that it emptied late would have told of its data before. The
//! members refuse it in a later term.
//!
//! # The members that have to be emptied
//!
//! In the first bootstrap, a majority of each child is enough: the children are new, so a member that is down has
//! nothing. Once a bootstrap has begun, which the term of the children tells, it takes every member. One that
//! keeps what it had in an earlier term of the parent can have entries that the parent never committed, in the
//! place of others that it did:
//!
//! ```text
//! the parent, term 4    .. 100 | 101 .. 110    the last ones only reach one member of the child, which dies
//! the parent, term 5    .. 100 | 101 .. 105    other entries, which are committed
//! the two others        a snapshot at 105, and an empty log, which has no term to compare
//! the one that is back  ends at 110, in the term 4
//! ```
//!
//! No election of the child could tell that this one is wrong: it ends last, and in the highest term that there
//! is. So the split waits for that member. If it doesn't come back in time, the split is given up, which needs
//! nothing of the children.
//!
//! # The freeze
//!
//! The parent is only frozen once `Cutover` is stored, in the term that it has then. From the freeze to the
//! point of no return is one turn, so that no election comes in between: its leader would take writes that the
//! children never get. A frozen leader never takes writes again, whatever happens: the parent goes on in a new
//! term, with a leader that isn't frozen. So a coordinator that doesn't lead any more can't end the freeze of
//! the next one.
//!
//! - **The children are too slow, or the leader dies**: the parent elects, still in this turn. The leader is
//!   asked for the freeze again each time that the children are looked at, so one that dies, or restarts and has
//!   lost the freeze, ends the cutover at once.
//! - **The coordinator dies**: the next one goes on with the cutover, or gives the split up, with an election.
//! - **The store of the point of no return fails**: the parent stays frozen until the status can be read, as the
//!   store may have been applied.
//!
//! # The end
//!
//! It is one store, so that the clients see the parent, or both children, and never a mix. Past the point of
//! no return, a majority of each child has all of its data, so its first election, by its own controller, is
//! one as any other.
//!
//! The deletion of the namespace ends a split too, at any step (`deletion`).

mod bootstrap;
mod catch_up;
mod cutover;
mod end;
mod split;
mod step;

pub use self::split::SplitChildren;

#[cfg(test)]
#[path = "../../test/shard/split/mod.rs"]
mod tests;
