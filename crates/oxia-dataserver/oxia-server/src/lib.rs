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

//! The Oxia data server, as `oxiad/dataserver` is in Go: the gRPC servers of its
//! ports, and the assembly of its control plane (`oxia-dscp`) and its data plane
//! (`oxia-dsdp`). It owns the options and the services of the ports, and it
//! starts and closes the slots.
//!
//! A [`DataServer`] is a [`Server`]: a member of a cluster, whose coordinator gives it its
//! shards, or a [standalone](ServerConfig::standalone) one, which leads every shard itself.

pub mod error;
pub mod grpc;
pub mod option;
mod route;
mod server;
mod service;
mod slot;
mod stream;

pub use self::server::{DataServer, Server, ServerConfig, StandaloneShards};

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
oxia_rt::test_global_allocator!();
