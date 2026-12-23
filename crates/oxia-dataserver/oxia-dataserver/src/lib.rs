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

//! The Oxia data server, as `oxiad/dataserver` is in Go: the assembly of its
//! control plane (`oxia-dscp`) and its data plane (`oxia-dsdp`). It owns the
//! options, the cores and their threads, the control thread and its table of
//! the shards, the router of the two gRPC ports, and the standalone mode, and
//! it starts and closes the server ([`server::Server`]).

mod internal_rpc_server;
pub mod option;
pub mod router;
pub mod server;
mod slots;
pub mod standalone;

// What the binaries name the planes by
pub use oxia_dscp::manifest;
pub use oxia_dsdp::rpc;

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
oxia_rt::test_global_allocator!();
