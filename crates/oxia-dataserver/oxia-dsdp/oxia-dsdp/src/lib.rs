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

//! The data plane of the Oxia data server, as the shards of
//! `oxiad/dataserver` are in Go: the slot of each shard of a core
//! ([`controller::shard_director`]), whose controller leads the shard or
//! follows its leader ([`controller::lead`], [`controller::follow`]), with its
//! log and its database; the calls of the clients to a shard
//! and those of its leader to its followers ([`handler`], [`rpc`]).
//!
//! A data slot of the server, a thread with a runtime of its own, runs its
//! shards ([`slots`]). It knows nothing of the coordinator: the control plane
//! (`oxia-dscp`) assigns the shards to the slots and moves them between terms
//! and roles, and the data server (`oxia-dataserver`) opens the ports and
//! passes each call to its shard, through an [`oxia_stream::stream::ShardEnd`].

pub mod assignment;
mod checksum_scheduler;
pub mod controller;
pub mod handler;
pub mod quorum;
pub mod rpc;
pub mod slots;

pub use self::checksum_scheduler::ChecksumScheduler;
/// The features that the data plane supports, which the server announces to
/// the coordinator.
pub use oxia_db::feature;

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
oxia_rt::test_global_allocator!();
