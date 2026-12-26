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

//! The quorums of an ensemble: how many of its members make a [`majority`], which
//! entries of the log a majority holds, by their [`Votes`], and the [`Quorum`] of the
//! term that this member leads, which takes its [`Proposal`]s.

mod agree;
mod majority;
mod members;
mod proposal;
mod quorum;
mod votes;

use self::majority::majority;
pub use self::members::{FollowerHead, NewFollower, Observer};
pub(crate) use self::proposal::Proposal;
pub(crate) use self::quorum::{Proposed, Quorum};
pub(crate) use self::votes::{Voter, Votes};

// The tests of the votes, whose helpers the tests of the replicas use, and what the tests of the
// leader look for in its log, or append to it
#[cfg(test)]
pub(crate) use self::votes::tests;
#[cfg(test)]
pub(in crate::lead) use self::{proposal::NO_OP_VALUE, quorum::tests::append_value};
