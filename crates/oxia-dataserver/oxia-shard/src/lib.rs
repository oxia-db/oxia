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

//! The shards of a data slot, as `oxiad/dataserver` has those of the server in Go: each member of a
//! shard has its log and its database, and leads its term, or follows the leader of it.
//!
//! So far, it has the calls between the members of a shard ([`rpc`]), and the log of one (`log`).
//!
//! The crate knows nothing of the slots, of the coordinator and of gRPC's servers: the data server
//! runs their calls on the shards.

#![allow(
    async_fn_in_trait,
    reason = "a shard's tasks run on the thread of its slot: their futures are not sent"
)]

mod config;
pub mod error;
#[allow(
    dead_code,
    unused_imports,
    reason = "what uses it comes in the next patches"
)]
mod log;
pub mod rpc;

pub use self::config::{DEFAULT_SEGMENT_SIZE, LogConfig};

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
oxia_rt::test_global_allocator!();
