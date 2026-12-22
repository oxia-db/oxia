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

//! The control plane of the Oxia data server: what the coordinator asks of
//! the server, and of its shards, as `oxiad/dataserver` serves it in Go.
//!
//! - The whole server: the `MANIFEST` that a `Handshake` binds to an
//!   instance ([`manifest`]), and the assignments of the shards that
//!   `PushShardAssignments` gives it ([`assignment`]), which the clients get
//!   with `GetShardAssignments`, and the health service tells from
//!   ([`no_shard`], [`health`]).
//! - A shard: `NewTerm`, `BecomeLeader`, `AddFollower`, `RemoveObserver`,
//!   `FreezeShard`, `DeleteShard` and `GetStatus`, which move a shard of the
//!   data plane (`oxia-dsdp`) between terms and roles
//!   ([`coordination_rpc_server`]).
//!
//! The data server (`oxia-dataserver`) passes it the calls, and serves those
//! that change the whole server on its control thread, one at a time.

pub mod assignment;
pub mod coordination_rpc_server;
pub mod health;
pub mod manifest;
pub mod no_shard;
pub mod sharding;

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
oxia_rt::test_global_allocator!();
