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

//! The simulation of a cluster of data servers on compio-sim, built with
//! `RUSTFLAGS="--cfg compio_sim"` only: each server runs as a process of
//! compio-sim on a machine of its own, keeps its files on a simulated disk of
//! its own, and listens on the sockets of a server of its own, which compio-sim
//! simulates; the
//! servers and their clients reach each other over compio-sim's network,
//! which a test can partition, clog and slow down (`compio_sim::net`)
//! (docs/rust/5-testing.md §5).

mod client;
mod cluster;
mod coordinator;
mod history;

pub use client::Client;
pub use cluster::{Cluster, REAL_CALLS, test};
pub use coordinator::{Coordinator, SHARD};
pub use history::History;
