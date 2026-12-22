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
//! ([routing](../../../../../docs/rust/3-routing.md) §9). The core that
//! accepts them serves `GetShardAssignments` from its copy of the
//! assignments, and the health service ([`health`](super::health)).
//!
//! The coordinator's, `PushShardAssignments`, `Handshake` and `GetInfo`, cross
//! from the core that accepted them to the control thread of the data server,
//! which serves them ([`serve_control`]). `PushShardAssignments` and
//! `Handshake` change the whole server: their handlers pass what they ask to
//! a task of the control thread ([`CoordinatorRequest`]), which does one thing
//! at a time and tells every core, as Go does under the locks of its
//! dispatcher and of its manifest.

mod no_shard;

pub use self::no_shard::{CoordinatorRequest, serve_control, serve_internal, serve_public};
