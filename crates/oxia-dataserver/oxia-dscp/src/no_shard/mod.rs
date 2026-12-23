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
//! ([routing](../../../../../docs/rust/3-routing.md) §9), served from the slot's
//! copy of the assignments: `GetShardAssignments` on the data slot that accepts
//! it, and those of the coordinator on the control slot. Those of the health
//! service are in [`health`](super::health).
//!
//! `PushShardAssignments` and `Handshake` change the whole server. The
//! control slot does what they ask ([`Coordinated`]), one thing at a time, as Go
//! does under the locks of its dispatcher and of its manifest.

mod no_shard;

pub use self::no_shard::{Coordinated, serve_internal, serve_public};
