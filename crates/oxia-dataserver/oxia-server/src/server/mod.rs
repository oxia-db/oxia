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

//! The data server ([architecture](../../../../../docs/rust/2-architecture.md) §2), from its
//! bootstrap to its close: a [`DataServer`], which a [`Server`] is.
//!
//! It starts two sets of slots, threads of grpc-compio's, joined by a bridge: the data slots
//! ([`DataSlot`](oxia_dsdp::slots::DataSlot)), which run the shards and serve the ports, and
//! the ctl slot ([`CtlSlot`](oxia_dscp::slots::CtlSlot)).

mod server;

pub use oxia_dscp::slots::StandaloneShards;

pub use self::server::{Server, ServerConfig};
use crate::error::{SlotError, StartError};

#[cfg(test)]
#[path = "../test/server/mod.rs"]
mod tests;

/// The life of a data server: it serves from its [`bootstrap`](Self::bootstrap) until its
/// [`close`](Self::close). Dropped, it closes too, which nothing waits for.
pub trait DataServer: Sized {
    /// What it starts from.
    type Config;

    /// Starts a data server, and returns once every slot serves, and the metrics if they are
    /// enabled. It must be called on a runtime of compio's.
    ///
    /// # Errors
    ///
    /// If the options are refused; if the `MANIFEST` can't be opened, if the TLS or the
    /// authentication of a port can't be configured, if a port can't be bound, that of the
    /// metrics too, or if a slot fails as it starts. What the server started has then ended,
    /// and its ports are free.
    fn bootstrap(config: Self::Config) -> impl Future<Output = Result<Self, StartError>>;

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
