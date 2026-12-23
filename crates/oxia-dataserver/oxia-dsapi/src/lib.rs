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
//! share: the messages of the slots ([`messages`]), the assignments of the
//! shards ([`assignment`]), where a call says which shard it is for
//! ([`method`], [`headers`]), how its handler runs ([`stream`]), and the
//! settings of the gRPC servers and clients ([`server`], [`client`]), with
//! the checks of their calls ([`authority`], [`instance_id`]).

pub mod assignment;
pub mod authority;
pub mod client;
pub mod headers;
pub mod instance_id;
pub mod messages;
pub mod method;
mod proxy;
pub mod server;
pub mod stream;

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
oxia_rt::test_global_allocator!();

#[cfg(any(test, feature = "test-util"))]
#[allow(
    missing_docs,
    missing_debug_implementations,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::must_use_candidate,
    clippy::return_self_not_must_use
)]
pub mod test_client;
#[cfg(any(test, feature = "test-util"))]
#[allow(
    missing_docs,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::must_use_candidate
)]
pub mod test_server;
