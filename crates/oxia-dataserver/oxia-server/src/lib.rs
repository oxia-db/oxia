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
//! ports. Its shards are in `oxia-shard`, and what the coordinator changes in the whole server
//! in `oxia-ctl`.
//!
//! A [`Server`] is made from its context and its configuration, and starts once it is told to. It is a member of a
//! cluster, whose coordinator gives it its shards, or a [standalone](Server::standalone) one,
//! which leads every shard itself. Whoever starts it gets a [`RunningServer`], waits for its
//! context, which ends if the server fails too, and closes it:
//!
//! ```no_run
//! # use oxia_server::error::DataServerError;
//! # use oxia_server::{CancellationToken, DataServer, Server, config::Config};
//! # async fn run(config: Config, ctx: CancellationToken) -> Result<(), DataServerError> {
//! let server = Server::new(ctx.clone(), config).bootstrap().await?;
//! println!("serving on {}", server.public_port());
//! ctx.cancelled().await;
//! server.close().await
//! # }
//! ```

pub mod config;
pub mod error;
pub mod port;
mod route;
mod server;
mod service;
mod slot;

use self::error::DataServerError;
pub use self::server::{RunningServer, Server, StandaloneShards};
/// The context of a server, as Go's `context.Context`.
pub use oxia_async::CancellationToken;

/// A data server that runs, from its [`bootstrap`](Server::bootstrap) to its close. Dropped, it
/// closes too, which nothing waits for.
#[allow(
    async_fn_in_trait,
    reason = "a server runs on the thread that started it: its futures are not sent"
)]
pub trait DataServer: Sized {
    /// The port that the clients call, as Go's `PublicPort`.
    #[must_use]
    fn public_port(&self) -> u16;

    /// The port that the coordinator and the other members call, as Go's `InternalPort`, or 0 for
    /// a [standalone](Server::standalone) server, which has none.
    #[must_use]
    fn internal_port(&self) -> u16;

    /// The port that the metrics are served on, if they are.
    #[must_use]
    fn metrics_port(&self) -> Option<u16>;

    /// Closes the server, as Go's `Close`, and waits until it has ended. The ctl slot ends first.
    /// Each data slot closes its assignments and its shards, then each port gives the calls left
    /// 5 s to end, and cuts those that still wait for their client. The metrics stop last, as they
    /// tell of the close too. The context of the server is cancelled by then.
    ///
    /// If the server failed, its slots stop at once, and not in order, as a shard may be
    /// half-updated.
    ///
    /// # Errors
    ///
    /// Why the server failed, before the close, or in the middle of it.
    async fn close(self) -> Result<(), DataServerError>;
}

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
oxia_rt::test_global_allocator!();
