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

//! The shards of a data slot, as `oxiad/dataserver` has those of the server in Go: their
//! director ([`shard::director`]) keeps them, and each leads its term or follows its leader
//! ([`shard`]), with its log ([`wal`]) and its database, the state machine that the log is
//! applied to ([`sm`]), and its calls to its followers ([`rpc`]).
//!
//! It knows nothing of the slots, of the coordinator and of gRPC's servers: the data server
//! (`oxia-server`) runs the calls of the clients, of the coordinator and of the leaders of
//! other servers on the shards.

mod checksum_scheduler;
pub mod error;
pub mod rpc;
pub mod shard;
pub mod sm;
pub mod stream;
pub mod wal;

pub use self::checksum_scheduler::ChecksumScheduler;
/// The features that the shards support, which the server announces to
/// the coordinator.
pub use oxia_db::feature;

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
oxia_rt::test_global_allocator!();
