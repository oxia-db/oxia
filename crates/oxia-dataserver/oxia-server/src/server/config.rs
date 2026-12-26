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

use oxia_shard::rpc::ReplicationRpcProvider;
use oxia_tls::TlsError;
use roble::{FileFs, Fs};

use crate::config::Config;
use crate::slot::NewRpc;

/// What a [`Server`](super::Server) starts from: its configuration, where its files are, and how
/// its leaders call their followers.
pub struct ServerConfig<F: Fs = FileFs, R = ReplicationRpcProvider> {
    pub(super) config: Config,
    pub(super) fs: F,
    pub(super) rpc: RpcOfConfig<R>,
}

/// Makes the [`NewRpc`] of a server from its configuration, whose TLS it may refuse.
type RpcOfConfig<R> = Box<dyn FnOnce(&Config) -> Result<NewRpc<R>, TlsError> + Send>;

impl ServerConfig {
    /// A member of a cluster, as Go's `New`, whose coordinator gives it its shards.
    #[must_use]
    pub fn new(config: Config) -> Self {
        Self::on(config, FileFs)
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
            fs,
            rpc: Box::new(rpc),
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
            fs,
            rpc: Box::new(|_| Ok(Box::new(new_rpc))),
        }
    }
}

impl<F: Fs, R> fmt::Debug for ServerConfig<F, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerConfig")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}
