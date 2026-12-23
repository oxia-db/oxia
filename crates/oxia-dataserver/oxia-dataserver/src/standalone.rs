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

//! The standalone server, as Go's `dataserver.Standalone`: a data server
//! that serves the clients without a coordinator, for development and tests
//! ([compatibility](../../../../../docs/rust/4-compatibility.md) §4).
//!
//! It leads every shard of the namespace `default` itself, with a
//! replication factor of one, and tells the clients that the authority they
//! connected to leads them all. It serves the public port, with the health
//! service of gRPC, and the metrics, but no internal port, and keeps no
//! `MANIFEST`. Its shards lead before the public port serves: once a client
//! connects, the server is ready, which its health service says too.

use oxia_dscp::control_slot::StandaloneShards;
use oxia_proto::replication::KeySortingType;

use crate::option::Options;
use crate::server::{Server, SlotError, StartError};

#[cfg(test)]
#[path = "test/standalone.rs"]
mod tests;

/// The configuration of a standalone server, as Go's `StandaloneConfig`.
#[derive(Debug, Clone)]
pub struct StandaloneConfig {
    /// The options of the data server. The standalone server takes those of
    /// its public port, of its storage, of its metrics and of its logs, and
    /// ignores those of the internal port, of the replication and of the
    /// scheduler.
    pub data_server_options: Options,
    /// How many shards the namespace `default` has: 0 is taken as 1, as Go
    /// does.
    pub num_shards: u32,
    /// Whether the shards keep the notifications of their changes for the
    /// clients.
    pub notifications_enabled: bool,
    /// How the keys of the shards sort. The shards created before keep their
    /// own.
    pub key_sorting: KeySortingType,
}

impl Default for StandaloneConfig {
    /// The configuration that `oxia standalone` takes without flags: one shard,
    /// with the notifications, and the keys in hierarchical order.
    fn default() -> Self {
        StandaloneConfig {
            data_server_options: Options::default(),
            num_shards: 1,
            notifications_enabled: true,
            key_sorting: KeySortingType::HIERARCHICAL,
        }
    }
}

/// A standalone server, which serves until it is closed.
///
/// Dropped, it closes, which nothing waits for.
#[derive(Debug)]
pub struct Standalone {
    server: Server,
}

impl Standalone {
    /// Starts a standalone server with `config`, as Go's `NewStandalone`, and
    /// returns once each of its shards leads, in a new term, and its public
    /// port serves.
    ///
    /// # Errors
    ///
    /// Those of [`Server::start`]; and [`StartError::Standalone`] when a shard can't
    /// be opened or refuses to lead, such as one whose log is corrupted, one
    /// that has enabled a feature that this binary doesn't support, or one
    /// at the last term. What the server started has then ended, and its
    /// ports are free.
    pub async fn start(config: StandaloneConfig) -> Result<Standalone, StartError> {
        let shards = StandaloneShards {
            count: config.num_shards.max(1),
            key_sorting: config.key_sorting,
            notifications_enabled: config.notifications_enabled,
        };
        tracing::info!(?config, "Starting Oxia standalone");
        let server = Server::start_standalone(config.data_server_options, shards).await?;
        Ok(Standalone { server })
    }

    /// The port that the public port listens on.
    #[must_use]
    pub fn public_port(&self) -> u16 {
        self.server.public_port()
    }

    /// The address of the public port on the local host, as Go's
    /// `ServiceAddr`.
    #[must_use]
    pub fn service_addr(&self) -> String {
        format!("localhost:{}", self.public_port())
    }

    /// Waits until the server stops by itself, as [`Server::failed`].
    pub async fn failed(&mut self) -> SlotError {
        self.server.failed().await
    }

    /// Closes the server, as Go's `Close`, and waits until it has.
    ///
    /// # Errors
    ///
    /// Those of [`Server::close`].
    pub async fn close(self) -> Result<(), SlotError> {
        self.server.close().await
    }
}
