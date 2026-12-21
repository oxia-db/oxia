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

//! The end-to-end tests of Oxia on compio-sim (docs/rust/5-testing.md §5).
//!
//! The simulated cluster is built with `RUSTFLAGS="--cfg compio_sim"` only. It
//! runs each data server as a process of compio-sim on a machine of its own,
//! with its files on a simulated disk of its own and the sockets of a server
//! of its own, which compio-sim simulates; the servers and their clients reach
//! each other over compio-sim's network, which a test can partition, clog and
//! slow down (`compio_sim::net`).
//!
//! The [`checkers`] are pure logic over a recorded history, with no runtime,
//! network or simulation: they are built in every build, so their unit tests
//! run in the plain one.

pub mod checkers;
#[cfg(compio_sim)]
mod client;
#[cfg(compio_sim)]
mod cluster;
#[cfg(compio_sim)]
mod coordinator;
#[cfg(compio_sim)]
mod history;

#[cfg(compio_sim)]
pub use client::Client;
#[cfg(compio_sim)]
pub use cluster::{Cluster, REAL_CALLS, test};
#[cfg(compio_sim)]
pub use coordinator::{Coordinator, SHARD};
#[cfg(compio_sim)]
pub use history::History;
