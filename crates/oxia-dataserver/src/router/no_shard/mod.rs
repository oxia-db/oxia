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

//! The calls for no shard
//! ([routing](../../../../../docs/rust/3-routing.md) §9), which the core that
//! accepts them serves: `GetShardAssignments` from its copy of the
//! assignments, and `GetInfo` from the features of the binary. Those of the
//! health service are in [`health`](super::health).
//!
//! `PushShardAssignments` and `Handshake` change the whole server. The core
//! passes what they ask to the control thread ([`serve_coordinator`]), which
//! does one thing at a time and tells every core, as Go does under the locks
//! of its dispatcher and of its manifest.

mod no_shard;

pub use self::no_shard::{CoordinatorRequest, serve_coordinator};
pub(super) use self::no_shard::{serve_internal, serve_public};

#[cfg(test)]
#[path = "../../test/router/no_shard/mod.rs"]
pub(crate) mod tests;
