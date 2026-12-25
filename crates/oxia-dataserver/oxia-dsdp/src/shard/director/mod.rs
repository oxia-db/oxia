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

//! The shards of a core, from `shards_director.go`.
//!
//! The [`ShardDirector`] keeps them, as Go's keeps those of the server, and every call to a
//! shard goes through it: those that move the shard from one role to the next (`changes`),
//! and those of the clients to its leader (`clients`). Each shard is behind its `Gate`,
//! which nothing else sees.

mod changes;
mod clients;
mod director;
mod gate;

pub use self::director::ShardDirector;
pub(crate) use self::director::Shared;
use self::gate::Gate;

// The tests of the director, whose core the tests of other modules run on
#[cfg(any(test, feature = "test-util"))]
pub use self::director::tests;
