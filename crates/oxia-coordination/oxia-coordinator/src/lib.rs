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

//! The Oxia coordinator, as `oxiad/coordinator` is in Go.
//!
//! A [`Coordinator`] is made in a context, from its [configuration](config), and starts once it is told to. Its
//! bootstrap lasts until its context is cancelled, and whoever runs it closes it then:
//!
//! ```no_run
//! # use oxia_coordinator::config::Config;
//! # use oxia_coordinator::error::CoordinatorError;
//! # use oxia_coordinator::{CancellationToken, Coordinator, Lifecycle};
//! # async fn run(config: Config, ctx: CancellationToken) -> Result<(), CoordinatorError> {
//! let mut coordinator = Coordinator::new(ctx, config);
//! coordinator.bootstrap().await?;
//! coordinator.close().await
//! # }
//! ```
//!
//! The whole of it runs on one slot, a thread of grpc-compio's, with its two ports. Its worker `lead` waits for
//! the leadership, and the [`Cluster`](cluster::Cluster) exists only while the coordinator leads.

pub mod cluster;
pub mod config;
mod configured_provider;
mod coordinator;
pub mod dataserver;
pub mod error;
pub mod feature;
mod handler;
mod leadership;
pub mod rpc;
pub mod shard;
mod slot;

pub use self::configured_provider::ConfiguredProvider;
pub use self::coordinator::Coordinator;
/// The context of a coordinator, as Go's `context.Context`.
pub use oxia_async::CancellationToken;
/// How a coordinator starts and closes.
pub use oxia_lifecycle::Lifecycle;

#[cfg(test)]
#[path = "test/lib/mod.rs"]
mod tests;
