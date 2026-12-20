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

//! The simulation of a cluster of data servers: every core of every server is
//! a task of one [`Simulation`](oxia_runtime::Simulation), each server keeps
//! its files on a simulated disk of its own, and the servers and their
//! clients reach each other over a simulated [`Network`], which carries the
//! real gRPC frames and which a test can delay, partition and cut
//! (docs/rust/5-testing.md §5).

mod client;
mod cluster;
mod coordinator;
mod network;

pub use client::Client;
pub use cluster::Cluster;
pub use coordinator::{Coordinator, SHARD};
pub use network::{Network, SimListener, SimStream};
