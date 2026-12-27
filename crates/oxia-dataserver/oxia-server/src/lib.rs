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
//! A [`DataServer`] is made in a context, from its configuration, and starts once it is told to. It is
//! a member of a cluster, whose coordinator gives it its shards, unless it is given
//! [its initial shards](DataServer::initial_shards), which it leads by itself. Its bootstrap lasts
//! until its context ends, which it does if the server fails too, and whoever runs it closes it then.
//! A host that has more to do meanwhile only [starts](DataServer::start) it.
//!
//! ```no_run
//! # use oxia_server::error::DataServerError;
//! # use oxia_server::{CancellationToken, DataServer, Lifecycle, config::Config};
//! # async fn run(config: Config, ctx: CancellationToken) -> Result<(), DataServerError> {
//! let mut server = DataServer::new(ctx, config);
//! server.bootstrap().await?;
//! server.close().await
//! # }
//! ```

pub mod config;
mod dataserver;
pub mod error;
pub mod grpc;
mod slot;

pub use self::config::{DataServerConfig, InitialShards};
pub use self::dataserver::DataServer;
/// The context of a server, as Go's `context.Context`.
pub use oxia_async::CancellationToken;
/// How a server starts and closes.
pub use oxia_lifecycle::Lifecycle;

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
oxia_rt::test_global_allocator!();
