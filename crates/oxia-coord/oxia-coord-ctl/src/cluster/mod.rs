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

//! What the coordinator that leads runs, as `oxiad/coordinator/runtime` is in Go, with the rounds of its
//! `scheduler`. Its reconciler, which applies the configuration, is `oxia-coord-reconciler`, as Go's
//! `reconciler` is beside its runtime: it calls the public methods of the [`Cluster`].
//!
//! A [`Cluster`] has a controller for each data server and for each shard, and is the owner that they report
//! to. It has no event loop: what a controller tells it is a method call, and a worker waits.
//!
//! ```text
//! a leader was elected, a
//!   shard was deleted, a
//!   split has ended, the
//!   reconciler ran     ----->  publish_assignments: which data server leads each shard, for the clients
//!                              (`assignments`)
//! ```
//!
//! The elections and the health of the data servers go on while the configuration can't be read.

mod assignments;
mod cluster;
mod controllers;
mod data_servers;
mod split;

pub use self::cluster::{Cluster, ClusterPeriods};

#[cfg(any(test, feature = "test-util"))]
#[allow(
    missing_docs,
    missing_debug_implementations,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::must_use_candidate,
    clippy::new_without_default
)]
#[path = "../test/cluster/mod.rs"]
pub mod tests;
