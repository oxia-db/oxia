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

//! The controller of a shard, as `oxiad/coordinator/controller/shard` is in Go: it elects the leader of the
//! shard, changes the members of its ensemble, splits it, and deletes it.
//!
//! A [`ShardController`] has a method for each change. There is no event loop, and no state of its own: what
//! the shard is, is in the stored status. The changes of a shard take turns, in the order in which they
//! came, and each looks at the status as it is by then. The shards don't wait for each other:
//!
//! ```text
//! the owner: a data server failed,                                      deletion of
//!   or has another address                                              the namespace
//!              |                                                            |
//!              v                                                            v
//!            the turn, one change of the shard at a time (`shard_controller`)
//!              |                                                            |
//!              v                                                            v
//!            the election (`election`)                                  `deletion`, of its copies,
//!              |                                                        then of its status
//!              v
//!            the workers of the term: they add the late members, and wait until the members have caught up
//! ```
//!
//! What waits longer than its change is a worker, which the controller tracks: those of a term end with the
//! next one.

mod deletion;
mod election;
mod ensemble;
mod features;
mod metrics;
mod restart;
mod shard_controller;
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "what uses it comes in the next patches")
)]
mod split;

pub use self::shard_controller::{ShardController, ShardPeriods};

use crate::feature::Features;

/// What a [`ShardController`] asks of its owner, and what it tells it, as Go's `ShardEventListener` and
/// `feature.Supplier`.
///
/// The controller calls it from its tasks, which its [close](ShardController::close) waits for: an owner
/// that closes the controller on one of these calls does so in a task of its own.
pub trait ShardOwner {
    /// The features that the data server of this name supports: none before its first handshake, and `None`
    /// if the coordinator has no such data server.
    fn supported_features(&self, data_server: &str) -> Option<Features>;

    /// A leader was elected for `shard`, and is stored: the assignments change.
    fn leader_elected(&self, shard: i64);

    /// `shard` is deleted, and its status too, with the children of its split, if any: the assignments change,
    /// and its controller has nothing left to do.
    fn shard_deleted(&self, shard: i64);
}

#[cfg(test)]
#[path = "../test/shard/mod.rs"]
mod tests;
