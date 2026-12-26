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

//! What the control plane, the data plane and the server that joins them
//! share: the assignments of the shards ([`assignment`]), the ranges of the
//! hashes that the shards hold ([`sharding`]), the headers that a call
//! carries ([`headers`]), where it says which shard it is for ([`method`]),
//! its checks ([`authority`], [`instance_id`]), how its handler runs
//! ([`stream`]), what the ctl slot and the data slots tell each other
//! ([`messages`]), and the settings of the gRPC servers ([`server`]).

pub mod assignment;
pub mod authority;
pub mod error;
pub mod instance_id;
pub mod messages;
pub mod method;
pub mod server;
pub mod sharding;
pub mod stream;

pub use oxia_rpc::headers;

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
oxia_rt::test_global_allocator!();
