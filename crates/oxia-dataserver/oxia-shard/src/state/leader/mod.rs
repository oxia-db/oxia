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

//! A shard that leads its term, from `oxiad/dataserver/controller/lead`: the [`Leader`], and how a
//! fenced shard [becomes it](become_leader()).
//!
//! It serves the clients, who take what they need of what it [serves](Serving) them with: it proposes their
//! writes to the [`quorum`] of the term, which has what a majority of its members holds, keeps their
//! sessions ([`session`]), and has them read its replica ([`ReplicaReader`]). For the coordinator,
//! it attaches the followers and the observers, and freezes the writes. On its own, it has the
//! members record the [checksums] of their databases, and deletes the records that a split child
//! holds of the other one ([`split_filter`]).

mod become_leader;
mod checksums;
mod leader;
pub(crate) mod quorum;
mod reader;
mod serving;
pub(crate) mod session;
mod split_filter;

pub use self::become_leader::Leadership;
pub(crate) use self::become_leader::become_leader;
pub(crate) use self::leader::Leader;
pub use self::quorum::{FollowerHead, NewFollower, Observer, Promise};
pub(crate) use self::reader::ReplicaReader;
pub use self::reader::{Notifications, SequenceUpdates};
pub(crate) use self::serving::Serving;

#[cfg(test)]
#[path = "../../test/state/leader/mod.rs"]
pub(crate) mod tests;
