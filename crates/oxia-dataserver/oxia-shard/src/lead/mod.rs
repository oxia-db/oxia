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

//! A shard that leads its term, from `oxiad/dataserver/controller/lead`: how it becomes the
//! leader, what it does with the calls of the clients and of the coordinator, and what a split
//! child does once it leads. The [`quorum`] of the term has what a majority of its members
//! holds.
//!
//! Its clients read from its database with a [`Reader`], through the secondary indexes too, and
//! have the sessions of its term, [`session_manager::SessionManager`]. The callback of the
//! writes, [`WrapperUpdateCallback`], keeps the shadow keys of the sessions and the entries of
//! the indexes in step with the records. The followers apply the writes with it too.

mod become_leader;
mod checksums;
mod leader;
pub(crate) mod quorum;
mod reader;
mod secondary_indexes;
mod session;
pub(crate) mod session_manager;
mod split_filter;

pub use self::become_leader::Leadership;
pub(crate) use self::become_leader::become_leader;
pub(crate) use self::leader::Leader;
pub use self::quorum::{FollowerHead, NewFollower, Observer};
pub use self::reader::{Gets, Keys, Reader, Records, Subscription};
pub(crate) use self::secondary_indexes::WrapperUpdateCallback;

#[cfg(test)]
#[path = "../test/lead/mod.rs"]
pub(crate) mod tests;
