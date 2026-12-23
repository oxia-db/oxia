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
//! options and the services of the two gRPC ports, and it starts and closes the
//! slots of a server, in a cluster or standalone ([`slots::Server`]).
//!
//! Nothing runs the former server ([`server`], [`router`], [`standalone`]) any
//! more. It is still to be removed.

pub mod option;
pub mod router;
pub mod server;
mod service;
pub mod slots;
pub mod standalone;

// What the binaries name the planes by
pub use oxia_dscp::manifest;
pub use oxia_dsdp::rpc;

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
oxia_rt::test_global_allocator!();
