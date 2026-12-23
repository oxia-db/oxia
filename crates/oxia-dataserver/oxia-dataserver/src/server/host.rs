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

use std::convert::Infallible;
use std::iter;
use std::rc::Rc;

use oxia_rt::{JoinHandle, Runtime};
use roble::Fs;
use tokio::sync::oneshot;

use crate::option::{Options, ServerOptions};
use crate::rpc::rpc_provider::ReplicationRpcProvider;
use crate::slots::InstanceId;

use super::error::StartError;
use super::running::Running;
use super::server::{Server, prepare};
use super::slot_parts::{Assignments, Factory, Storage};

/// What runs a data server in place of the thread and files of its own: a
/// simulation of compio-sim's, on a disk of its own. The slots run on the
/// cores of the simulated process, which has as many as data slots, and the
/// ports are the sockets of [`Server::try_new`], which compio-sim simulates
/// ([implementation plan](../../../../../docs/rust/implementation-plan.md) §3).
pub trait Host {
    /// The disk of the server's `MANIFEST`, databases and logs.
    type Fs: Fs + Clone + Send + 'static;

    /// The server's disk.
    fn fs(&self) -> Self::Fs;

    /// The runtime that starts the slots, waits for them, and closes them.
    fn runtime(&self) -> Runtime;
}

/// A data server that runs on a [`Host`], which serves until it is closed.
///
/// Dropped, it closes on its slots, which nothing waits for.
#[derive(Debug)]
pub struct HostedServer {
    public_port: u16,
    internal_port: u16,
    close: oneshot::Sender<Infallible>,
    running: JoinHandle<()>,
}

impl HostedServer {
    /// The port that the public port listens on.
    #[must_use]
    pub fn public_port(&self) -> u16 {
        self.public_port
    }

    /// The port that the internal port listens on.
    #[must_use]
    pub fn internal_port(&self) -> u16 {
        self.internal_port
    }

    /// Closes the server as [`Server::close`] does, and waits for its slots to
    /// end.
    pub async fn close(self) {
        drop(self.close);
        self.running.await;
    }
}

impl Server {
    /// Starts a data server with `options` on `host`, as [`try_new`](Self::try_new)
    /// does on threads of its own, and returns once every slot serves,
    /// on the host's disk. It serves no metrics:
    /// they are the process's, which the host gathers.
    ///
    /// # Errors
    ///
    /// Those of [`try_new`](Self::try_new), and `Unsupported` when the
    /// options ask for TLS or authentication on a port, which a host doesn't
    /// serve.
    ///
    pub async fn start_on<H: Host>(
        host: &H,
        mut options: Options,
    ) -> Result<HostedServer, StartError> {
        options.fill_defaults();
        options.validate()?;
        let ServerOptions {
            public, internal, ..
        } = &options.server;
        for port in [public, internal] {
            if port.tls.try_into_server_tls_conf()?.is_some() || port.auth.is_enabled() {
                return Err(StartError::Unsupported("TLS or authentication on a port"));
            }
        }
        let replication_tls = options.replication.tls.try_into_client_tls_conf()?;
        let runtime = host.runtime();
        let storage = Storage::new(host.fs(), &options);
        let factories = iter::repeat_with(|| {
            let (storage, tls) = (storage.clone(), replication_tls.clone());
            Box::new(
                move |runtime: &Runtime, instance_id: &InstanceId, assignments: &Assignments| {
                    let instance_id = Rc::clone(instance_id);
                    let instance_id = move || instance_id.get().cloned().unwrap_or_default();
                    let rpc = ReplicationRpcProvider::new(runtime.clone(), tls, instance_id);
                    storage.slot_parts(runtime, rpc, assignments, None)
                },
            ) as Factory<_>
        });
        let factories = factories.take(options.server.cores().get()).collect();
        let (plan, public_port, internal_port) =
            prepare(&runtime, host.fs(), &options, None, factories).await?;
        let mut running = Running::start(plan);
        running.started().await?;
        let (close, closing) = oneshot::channel();
        let running = runtime.spawn(async move {
            if let Err(error) = running.serve(closing).await {
                tracing::error!(%error, "The data server stopped");
            }
        });
        Ok(HostedServer {
            public_port,
            internal_port,
            close,
            running,
        })
    }
}
