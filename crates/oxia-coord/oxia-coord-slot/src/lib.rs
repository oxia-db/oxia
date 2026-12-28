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

//! The slot of the Oxia coordinator, the only thread that it has, with the gRPC servers of its two ports and
//! what serves on them: the admin and health services, and the leadership, which makes the
//! [`Cluster`](oxia_coord_ctl::cluster::Cluster) of `oxia-coord-ctl` while the coordinator leads.

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "what uses it comes in the next patches")
)]
mod handler;
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "what uses it comes in the next patches")
)]
mod leadership;
#[expect(
    dead_code,
    reason = "the admin service, which reads the leadership, comes in the next patch"
)]
mod slot;

pub use self::slot::{CoordinatorSlot, NewMetadataProvider};

#[cfg(any(test, feature = "test-util"))]
#[allow(
    missing_docs,
    missing_debug_implementations,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::must_use_candidate,
    clippy::new_without_default
)]
#[path = "test/lib/mod.rs"]
pub mod tests;
