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

//! What the Oxia servers share, as `common` and `oxiad/common` are in Go. The
//! modules follow the Go packages.

pub mod codec;
pub mod compare;
pub mod constant;
pub mod crc;
pub mod failpoint;
pub mod feature;
pub mod hash;
pub mod logging;
pub mod metric;
pub mod option;
pub mod quorum;
pub mod rpc;
pub mod security;
pub mod sharding;
pub mod time;
pub mod url;
pub mod validation;

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
#[cfg(all(test, not(target_env = "msvc")))]
#[global_allocator]
static ALLOCATOR: oxia_runtime::allocation::Jemalloc = oxia_runtime::allocation::Jemalloc;
