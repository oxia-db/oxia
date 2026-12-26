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

//! The database of a shard, on a roble store where the Go server has Pebble
//! (`docs/rust/2-architecture.md` §5): so far, the store of its records (`kvstore`), which a
//! [`Factory`] opens.

mod error;
mod factory;
#[allow(
    dead_code,
    unused_imports,
    reason = "what uses it comes in the next patches"
)]
mod kvstore;

pub use self::error::DbError;
pub use self::factory::{Factory, FactoryConfig};

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
oxia_rt::test_global_allocator!();
