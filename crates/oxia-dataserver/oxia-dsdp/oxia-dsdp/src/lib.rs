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
//! `oxiad/dataserver` are in Go: the shards of a data slot
//! ([`controller::shard_director`]), each of which leads its term or follows its leader
//! ([`shard`]), with its log ([`wal`]) and its database, the state machine that the log is
//! applied to ([`sm`]). A leader has a [`quorum`], and each member the replicas of its
//! role (`replica`). Then the calls of the clients to a shard
//! ([`handler::public`]), and those of its leader to its followers
//! ([`handler::replication`], [`rpc`]); and the data slot that runs shards
//! ([`slots`]).
//!
//! It knows nothing of the coordinator and of the cores: the control plane
//! (`oxia-dscp`) places the shards on the slots and moves them between terms and
//! roles, and the data server (`oxia-dataserver`) passes each call to its
//! handler.

mod checksum_scheduler;
pub mod controller;
pub mod error;
pub mod handler;
pub mod quorum;
mod replica;
pub mod rpc;
pub mod shard;
pub mod slots;
pub mod sm;
pub mod wal;

pub use self::checksum_scheduler::ChecksumScheduler;
/// The features that the data plane supports, which the server announces to
/// the coordinator.
pub use oxia_db::feature;

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
oxia_rt::test_global_allocator!();
