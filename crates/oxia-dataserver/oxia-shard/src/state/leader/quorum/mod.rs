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

//! The [`Quorum`] of the term that this member leads, the only writer of its log:
//!
//! - it takes the [`Proposal`]s, and appends the entry of each at the next offset. The
//!   [`Promise`](crate::Promise) of each tells what the entry did, once it is applied;
//! - it commits an entry once a [majority](majority()) of the members holds it, by their votes
//!   (`votes`);
//! - it has a [`Downstream`](downstream::Downstream) send the entries to each other member: to the
//!   followers, which vote, and to the observers, which don't (`members`), from the last entry that
//!   the two logs have in common on (`agree`);
//! - it [freezes](Quorum::freeze) the writes, for a split.
//!
//! Its calls change its state directly, and so does each vote, which commits what a majority then holds:
//! the worker that waits for the disk votes for the leader (`settling`), and the task of each
//! `Downstream` for its follower. What waits for another member runs in the task of the caller: the
//! quorum only gets a member whose log agrees with the leader's.
//!
//! It has the log until it [closes](Quorum::close), and nothing of the database: the leader gives a
//! reader of that one to each `Downstream`, which sends a snapshot of it to a member behind the log.

mod agree;
mod downstream;
mod majority;
mod members;
mod promise;
mod proposal;
mod quorum;
mod settling;
mod votes;

use self::majority::majority;
pub use self::members::{FollowerHead, NewFollower, Observer};
pub(crate) use self::promise::Committed;
pub use self::promise::Promise;
pub(crate) use self::proposal::{Proposal, ProposalWriter};
pub(crate) use self::quorum::Quorum;
use self::votes::Voter;

// What the tests of the leader look for in its log, or append to it
#[cfg(test)]
#[allow(unused_imports, reason = "the tests of the next parts use the rest")]
pub(in crate::state::leader) use self::{
    proposal::NO_OP_VALUE, quorum::MAX_UNAPPLIED_WRITES, quorum::tests::append_value,
};
