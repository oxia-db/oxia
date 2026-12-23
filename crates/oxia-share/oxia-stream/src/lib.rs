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
//! The calls that a data server serves on the slot of their shard
//! ([routing](../../../../docs/rust/3-routing.md) §3, §4): the methods that each
//! port serves ([`method`]), the headers that a call carries ([`metadata`]),
//! and the shard's end of a call ([`stream`]).
//!
//! The router, the shards of the data plane and the control plane all use
//! them: the shards read a call through its [`ShardEnd`](stream::ShardEnd),
//! and know nothing of the slots.

pub mod metadata;
pub mod method;
pub mod stream;

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
oxia_rt::test_global_allocator!();
