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

//! What a data server starts from.

use std::fmt;
use std::rc::Rc;

use oxia_proto::replication::KeySortingType;
use oxia_shard_old::rpc::ReplicationRpcProvider;
use oxia_tls::TlsError;
use roble::{FileFs, Fs};
use tokio::sync::watch;

use crate::config::Config;
use crate::slot::NewRpc;

/// What a [`Server`](super::Server) starts from: its configuration, where its files are, and how
/// its leaders call their followers.
pub struct ServerConfig<F: Fs = FileFs, R = ReplicationRpcProvider> {
    pub(super) config: Config,
    /// The configuration as it changes while the server runs, if it does.
    pub(super) changes: Option<watch::Receiver<Config>>,
    pub(super) fs: F,
    pub(super) rpc: RpcOfConfig<R>,
    /// The shards that the server leads by itself, without a coordinator.
    pub(super) standalone: Option<StandaloneShards>,
}

/// The shards of a standalone server, which leads them from the start.
#[derive(Debug, Clone, Copy)]
pub struct StandaloneShards {
    /// How many shards, from shard 0: 0 is taken as 1, as Go does.
    pub count: u32,
    /// How their keys sort. The shards created before keep their own.
    pub key_sorting: KeySortingType,
    /// Whether they keep the notifications of their changes for the clients.
    pub notifications_enabled: bool,
}

/// Makes the [`NewRpc`] of a server from its configuration, whose TLS it may refuse.
type RpcOfConfig<R> = Box<dyn FnOnce(&Config) -> Result<NewRpc<R>, TlsError> + Send>;

impl ServerConfig {
    /// A member of a cluster, as Go's `New`, whose coordinator gives it its shards.
    #[must_use]
    pub fn new(config: Config) -> Self {
        Self::on(config, FileFs)
    }

    /// A server that serves the clients without a coordinator, as Go's `NewStandalone`, for
    /// development and tests: it leads `shards`, all those of the namespace `default`, with a
    /// replication factor of one, and tells the clients that the authority they connected to
    /// leads them.
    ///
    /// They lead before it serves: once a client connects, the server is ready. A shard that
    /// can't be opened or refuses to lead fails the start with
    /// [`DataServerError::Lead`](crate::error::DataServerError::Lead), such as one whose log is
    /// corrupted, one that has enabled a feature that this binary doesn't support, or one at the
    /// last term.
    ///
    /// It has no `MANIFEST` and no internal port, and ignores the configuration of that port, of
    /// the replication and of the scheduler.
    #[must_use]
    pub fn standalone(mut config: Config, shards: StandaloneShards) -> Self {
        // Its shards have no checksums of their databases
        config.scheduler.checksum.interval = oxia_config_old::Duration::from_secs(-1);
        let new_rpc = |_: Box<dyn Fn() -> String>| ReplicationRpcProvider::new(None, String::new);
        ServerConfig {
            standalone: Some(shards),
            ..Self::with_rpc(config, FileFs, new_rpc)
        }
    }
}

impl<F: Fs> ServerConfig<F> {
    /// As [`new`](ServerConfig::new), with the `MANIFEST`, the databases and the logs on `fs`,
    /// such as the disk of a simulation.
    #[must_use]
    pub fn on(config: Config, fs: F) -> Self {
        let rpc = |config: &Config| {
            let tls = config.replication.tls.try_into_client_tls_conf()?;
            let new_rpc = move |instance_id: Box<dyn Fn() -> String>| {
                ReplicationRpcProvider::new(tls.clone(), instance_id)
            };
            Ok(Box::new(new_rpc) as NewRpc<_>)
        };
        ServerConfig {
            config,
            changes: None,
            fs,
            rpc: Box::new(rpc),
            standalone: None,
        }
    }
}

impl<F: Fs, R: 'static> ServerConfig<F, R> {
    /// As [`on`](ServerConfig::on), with the calls of the leaders to their followers through the
    /// provider that `new_rpc` makes on each data slot, as Go's `NewWithGrpcProvider` takes its
    /// `ReplicationRpcProvider`: from a function that gives the id of the instance that the
    /// server is bound to, empty until the slot knows it. The server closes each provider once the
    /// shards of its slot are.
    #[must_use]
    pub fn with_rpc(
        config: Config,
        fs: F,
        new_rpc: impl Fn(Box<dyn Fn() -> String>) -> Rc<R> + Send + Sync + 'static,
    ) -> Self {
        ServerConfig {
            config,
            changes: None,
            fs,
            rpc: Box::new(|_| Ok(Box::new(new_rpc))),
            standalone: None,
        }
    }
}

impl<F: Fs, R> ServerConfig<F, R> {
    /// The same, for a server whose configuration changes while it runs, as Go's
    /// `NewWithOptionsWatch`: it applies what it can of each version that `changes` gives, the
    /// level of the logs. The rest applies once it starts again.
    #[must_use]
    pub fn with_changes(self, changes: watch::Receiver<Config>) -> Self {
        ServerConfig {
            changes: Some(changes),
            ..self
        }
    }
}

impl<F: Fs, R> fmt::Debug for ServerConfig<F, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerConfig")
            .field("config", &self.config)
            .field("standalone", &self.standalone)
            .finish_non_exhaustive()
    }
}
