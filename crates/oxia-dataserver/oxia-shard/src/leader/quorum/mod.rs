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
//! - a [`Downstream`](downstream::Downstream) sends the entries to another member: to a follower,
//!   which votes, or to an observer, which doesn't. No quorum has one yet.
//!
//! One task has all of it, the loop of its `actor`, and the `Quorum` is the handle on that.
//!
//! It has the log until it [closes](Quorum::close), and nothing of the database.

mod actor;
mod downstream;
mod majority;
mod proposal;
mod quorum;
mod votes;

use self::majority::majority;
pub(crate) use self::proposal::Proposal;
pub(crate) use self::quorum::Quorum;
use self::votes::Voter;

// What the tests of the leader look for in its log, or append to it
#[cfg(test)]
pub(in crate::leader) use self::{proposal::NO_OP_VALUE, quorum::tests::append_value};
