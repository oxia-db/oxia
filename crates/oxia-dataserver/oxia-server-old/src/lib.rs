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

//! The Oxia data server, as `oxiad/dataserver` is in Go: its life, from its configuration to its
//! close, its slots, the routing of the calls and their services, and the gRPC servers of its
//! ports. Its shards are in `oxia-shard-old`, and what the coordinator changes in the whole server
//! in `oxia-ctl`.
//!
//! A [`DataServer`] is a [`Server`]: a member of a cluster, whose coordinator gives it its
//! shards, or a [standalone](ServerConfig::standalone) one, which leads every shard itself.

pub mod config;
pub mod error;
pub mod port;
mod route;
mod server;
mod service;
mod slot;

use oxia_shard_old::rpc::ReplicationRpc;
use roble::Fs;

use self::error::DataServerError;
pub use self::server::{Server, ServerConfig, StandaloneShards};
/// The context of a server, as Go's `context.Context`.
pub use oxia_async::CancellationToken;

/// The life of a data server, which runs by itself from its [`bootstrap`](Self::bootstrap) until
/// its context is cancelled, or until it fails. Dropped, it closes too, which nothing waits for.
#[allow(
    async_fn_in_trait,
    reason = "a server runs on the thread that started it: its futures are not sent"
)]
pub trait DataServer: Sized {
    /// Starts a data server from `config`, and returns once every slot serves, and the metrics if
    /// they are enabled. Its files are on `F`, and its leaders call their followers through `R`. It
    /// must be called on a runtime of compio's, which the server needs until it has ended.
    ///
    /// The server runs until `ctx` is cancelled, and then closes, as [`close`](Self::close) says.
    /// If that comes before it has started, it closes once it has. Each server takes a context of
    /// its own, as it cancels it too.
    ///
    /// If it fails, which takes a bug, such as a panic, it stops by itself, and cancels `ctx`:
    /// whoever runs a server waits for that, and then hears why from [`close`](Self::close). Its
    /// slots stop at once, and not in order, as a shard may be half-updated.
    ///
    /// # Errors
    ///
    /// If the configuration is refused; if the `MANIFEST` can't be opened, if the TLS or the
    /// authentication of a port can't be configured, if a port can't be bound, that of the
    /// metrics too, or if a slot fails as it starts. What the server started has then ended,
    /// and its ports are free. `ctx` isn't cancelled for it.
    async fn bootstrap<F, R>(
        config: ServerConfig<F, R>,
        ctx: CancellationToken,
    ) -> Result<Self, DataServerError>
    where
        F: Fs + Clone + Send + Sync + 'static,
        R: ReplicationRpc + 'static;

    /// The port that the clients call, as Go's `PublicPort`.
    #[must_use]
    fn public_port(&self) -> u16;

    /// The port that the metrics are served on, if they are.
    #[must_use]
    fn metrics_port(&self) -> Option<u16>;

    /// Closes the server, as Go's `Close`, by cancelling its context, and waits until it has
    /// ended. Each data slot closes its assignments and its shards, then each port gives the calls
    /// left 5 s to end, and cuts those that still wait for their client. The ctl slot refuses every
    /// change meanwhile. The metrics stop last, as they tell of the close too.
    ///
    /// # Errors
    ///
    /// Why the server failed, before the close, or in the middle of it.
    async fn close(self) -> Result<(), DataServerError>;
}

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
oxia_rt::test_global_allocator!();
