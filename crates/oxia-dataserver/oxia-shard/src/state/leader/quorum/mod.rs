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
//! - it [freezes](Quorum::freeze) the writes, for a split.
//!
//! Its calls change its state directly, and so does each vote, which commits what a majority then holds:
//! the worker that waits for the disk votes for the leader (`settling`), and each follower votes with a
//! `Voter`.
//!
//! It has the log until it [closes](Quorum::close), and nothing of the database.

mod majority;
mod promise;
mod proposal;
mod quorum;
mod settling;
mod votes;

use self::majority::majority;
pub(crate) use self::promise::Committed;
pub use self::promise::Promise;
pub(crate) use self::proposal::{Proposal, ProposalWriter};
#[cfg(test)]
use self::votes::Voter;
