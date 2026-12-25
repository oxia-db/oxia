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

use oxia_dscp::slots::StandaloneShards;
use oxia_dsdp::rpc::rpc_provider::ReplicationRpcProvider;
use oxia_rt::Runtime;
use roble::FileFs;

use super::Server;
use crate::DataServer;
use crate::error::{SlotError, StartError};
use crate::option::Options;

/// A server that serves the clients without a coordinator, as Go's `Standalone`,
/// for development and tests: it leads all the shards of the namespace
/// `default`, with a replication factor of one, and tells the clients that the
/// authority they connected to leads them.
#[derive(Debug)]
pub struct Standalone(pub(super) Server);

impl Standalone {
    /// Starts a server that leads `shards`, as Go's `NewStandalone`. They lead
    /// before it serves: once a client connects, the server is ready. It ignores
    /// the options of the internal port, of the replication and of the scheduler.
    ///
    /// # Errors
    ///
    /// Those of [`Server::start`]; and [`StartError::Lead`] when a shard can't be
    /// opened or refuses to lead, such as one whose log is corrupted, one that
    /// has enabled a feature that this binary doesn't support, or one at the last
    /// term.
    pub async fn start(mut options: Options, shards: StandaloneShards) -> Result<Self, StartError> {
        tracing::info!(?options, ?shards, "Starting Oxia standalone");
        // Its shards have no checksums of their databases
        options.scheduler.checksum.interval = oxia_config::Duration::from_secs(-1);
        let rpc = |_: &Runtime, _: Box<dyn Fn() -> String>| {
            ReplicationRpcProvider::new(None, String::new)
        };
        let server = Server::bootstrap(options, FileFs, Some(shards), rpc).await?;
        Ok(Standalone(server))
    }
}

impl DataServer for Standalone {
    fn public_port(&self) -> u16 {
        self.0.public_port()
    }

    fn metrics_port(&self) -> Option<u16> {
        self.0.metrics_port()
    }

    async fn wait_failed(&mut self) -> SlotError {
        self.0.wait_failed().await
    }

    async fn close(self) -> Result<(), SlotError> {
        self.0.close().await
    }
}
