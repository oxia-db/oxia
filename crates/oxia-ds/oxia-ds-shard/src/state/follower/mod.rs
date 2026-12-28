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

//! A shard that follows the leader of its term, the [`Follower`], from
//! `oxiad/dataserver/controller/follow`:
//!
//! - it takes the entries of the leader into its log, from one
//!   stream at a time, acknowledges them once they are durable, and
//!   learns from it which are committed. Each stream has a worker that does so (`replication_receiver`);
//! - it applies those that are, as every state with a term does;
//! - when the leader no longer has the entries that it misses, it goes on from a [`snapshot`] of the
//!   leader, which takes the place of its log and of its database.

mod follower;
mod replication_receiver;
pub(crate) mod snapshot;

pub(crate) use self::follower::Follower;
pub(in crate::state) use self::replication_receiver::LeaderStream;

#[cfg(test)]
#[path = "../../test/state/follower/mod.rs"]
mod tests;
