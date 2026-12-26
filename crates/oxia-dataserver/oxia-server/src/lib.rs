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

//! The Oxia data server, as `oxiad/dataserver` is in Go: its [configuration](config), the gRPC
//! servers of its [ports](port), the routing of the calls and their services, and the assignments
//! that each of its slots serves them from. What the coordinator changes in the whole server is in
//! `oxia-ctl`.

pub mod config;
pub mod error;
#[allow(
    dead_code,
    unused_imports,
    reason = "what uses it comes in the next patches"
)]
pub mod port;
#[allow(
    dead_code,
    unused_imports,
    reason = "what uses it comes in the next patches"
)]
mod route;
#[allow(
    dead_code,
    unused_imports,
    reason = "what uses it comes in the next patches"
)]
mod service;
#[allow(
    dead_code,
    unused_imports,
    reason = "what uses it comes in the next patches"
)]
mod slot;

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
oxia_rt::test_global_allocator!();
