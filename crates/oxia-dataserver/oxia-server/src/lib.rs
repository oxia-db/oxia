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

//! The Oxia data server, as `oxiad/dataserver` is in Go: the gRPC servers of its
//! ports, and the assembly of its control plane (`oxia-dscp`) and its data plane
//! (`oxia-dsdp`). It owns the options and the services of the ports, and it
//! starts and closes the slots.
//!
//! A [`DataServer`] is a [`Server`], a member of a cluster, whose coordinator
//! gives it its shards; or a [`Standalone`], which leads every shard itself.

pub mod error;
pub mod grpc;
pub mod option;
mod route;
mod server;
mod service;

use self::error::SlotError;
pub use self::server::{Server, Standalone, StandaloneShards};

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
oxia_rt::test_global_allocator!();

/// A data server, which serves from its start until it is closed.
///
/// Dropped, it closes, which nothing waits for.
pub trait DataServer {
    /// The port that the clients call, as Go's `PublicPort`.
    #[must_use]
    fn public_port(&self) -> u16;

    /// The port that the metrics are served on, if they are.
    #[must_use]
    fn metrics_port(&self) -> Option<u16>;

    /// Waits until the server fails, if it does, and returns why, once every
    /// slot has stopped: it takes a bug, such as a panic. They stop at once, and
    /// don't close in order.
    ///
    /// Whoever runs a server must wait here meanwhile: a slot whose task
    /// panicked goes on until then, with a shard that may be half-updated.
    ///
    /// Dropped while it waits, it loses nothing: the next call, or the
    /// [close](Self::close), returns the error. Once it has returned it, or if
    /// every slot has stopped without a failure, it returns [`SlotError::Stopped`].
    fn wait_failed(&mut self) -> impl Future<Output = SlotError>;

    /// Closes the server, as Go's `Close`, and waits until every slot has
    /// stopped. Each data slot closes its assignments and its shards, then the
    /// ports wait for the calls left. The ctl slot refuses every change
    /// meanwhile. The metrics stop last, as they tell of the close too.
    ///
    /// # Errors
    ///
    /// Why a slot stopped before the close, or in the middle of it.
    fn close(self) -> impl Future<Output = Result<(), SlotError>>;
}
