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
use std::num::NonZeroUsize;
use std::rc::Rc;

use oxia_common::rpc::connection::Dialer;
use oxia_common::rpc::grpc_server::{self, GrpcServer, Listener};
use oxia_runtime::{JoinHandle, Runtime};
use roble::Fs;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::oneshot;

use crate::db::kvstore;
use crate::manifest::Manifest;
use crate::option::{Options, ServerOptions};
use crate::router::inbox::Sender;
use crate::router::no_shard::CoordinatorRequest;
use crate::router::service::{CoreState, InternalRouter, PublicRouter};
use crate::router::shards::Shard;
use crate::rpc::rpc_provider::ReplicationRpcProvider;

use super::control::Running;
use super::core_parts::{Assignments, CoreParts, InstanceId, director_parts};
use super::core_task::{Ended, Ports, run_core};
use super::error::StartError;
use super::server::Server;
use super::threads::both;

/// What runs a data server in place of the threads, sockets and files of its
/// own: a simulation, which runs every core of every server as tasks on one
/// thread, over a network and disks of its own
/// ([implementation plan](../../../../docs/rust/implementation-plan.md) §3).
///
/// A server started on a host with [`Server::start_on`] runs the same control
/// and cores as one started with [`Server::try_new`], on the host's runtimes.
pub trait Host {
    /// The disk of the server's `MANIFEST`, databases and logs.
    type Fs: Fs + Clone + 'static;
    /// What each core accepts the connections of a port from.
    type Listener: Listener<Stream: AsyncRead + AsyncWrite + Unpin>;

    /// The server's disk.
    fn fs(&self) -> Self::Fs;

    /// What the leaders of the server's shards reach their followers through.
    fn dialer(&self) -> Rc<dyn Dialer>;

    /// Binds the port `name` to `bind_address`, with a listener for each of the
    /// `count` cores, as [`grpc_server::bind`] does on sockets.
    ///
    /// # Errors
    ///
    /// The address can't be bound.
    fn bind(
        &self,
        name: &str,
        bind_address: &str,
        count: NonZeroUsize,
    ) -> impl Future<Output = Result<Vec<Self::Listener>, grpc_server::StartError>>;

    /// The runtime of one more thread of the server: the control thread's,
    /// then each core's.
    fn runtime(&self) -> Runtime;
}

/// A data server that runs on a [`Host`], which serves until it is closed.
///
/// Dropped, it closes on the host's runtimes, which nothing waits for.
#[derive(Debug)]
pub struct HostedServer {
    public_port: u16,
    internal_port: u16,
    close: oneshot::Sender<Infallible>,
    tasks: Vec<JoinHandle<()>>,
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

    /// Closes the server as [`Server::close`] does, and waits for its tasks to
    /// end.
    pub async fn close(self) {
        drop(self.close);
        for task in self.tasks {
            task.await;
        }
    }
}

impl Server {
    /// Starts a data server with `options` on `host`, as [`try_new`](Self::try_new)
    /// does on threads of its own, and returns once every core serves: its
    /// control thread and its cores run as tasks of the host's runtimes, on
    /// the host's disk, its ports on the host's listeners, and its leaders
    /// reach their followers through the host's dialer. It serves no metrics:
    /// they are the process's, which the host gathers.
    ///
    /// # Errors
    ///
    /// Those of [`try_new`](Self::try_new) but the threads', and `Unsupported` when the
    /// options ask for TLS or authentication on a port, which a host doesn't
    /// serve.
    ///
    /// # Panics
    ///
    /// If a core stops as it starts, which it can't: the cores run on the
    /// host's runtimes, which run this start too, and end only with it.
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
        let fs = host.fs();
        let dir = &options.storage.database.dir;
        kvstore::cleanup_snapshots(&fs, dir)
            .await
            .map_err(StartError::Snapshots)?;
        let manifest = Manifest::open(fs.clone(), dir).await?;
        let count = options.server.cores();
        let internal = host.bind("internal", &internal.bind_address, count).await?;
        let public = host.bind("public", &public.bind_address, count).await?;
        let public_port = public[0].local_addr().port();
        let internal_port = internal[0].local_addr().port();
        let storage = options.storage.clone();
        let checksum_interval = options.scheduler.checksum.interval.to_duration();
        let dialer = host.dialer();
        let parts = iter::zip(public, internal).map(move |(public, internal)| {
            let (fs, storage, tls, dialer) = (
                fs.clone(),
                storage.clone(),
                replication_tls.clone(),
                Rc::clone(&dialer),
            );
            let factory = move |runtime: &Runtime,
                                instance_id: &InstanceId,
                                assignments: &Assignments| {
                let instance_id = Rc::clone(instance_id);
                let instance_id = move || instance_id.get().cloned().unwrap_or_default();
                let rpc = ReplicationRpcProvider::new(runtime.clone(), tls, dialer, instance_id);
                let cores = count.get();
                let (new_shard, close) = director_parts(
                    runtime,
                    &fs,
                    &storage,
                    cores,
                    checksum_interval,
                    rpc,
                    assignments,
                );
                CoreParts {
                    new_shard,
                    close,
                    lead: None,
                }
            };
            (factory, HostPorts { public, internal })
        });
        let control = host.runtime();
        let (running, cores, services) =
            Running::with_cores(&options, Some(manifest), None, parts, |core, stopped| {
                let runtime = host.runtime();
                let ended = Ended(core.events.clone());
                runtime.clone().spawn(async move {
                    let _ended = ended;
                    run_core(runtime, core, stopped).await;
                })
            });
        let (close, closing) = oneshot::channel();
        let (report, reported) = oneshot::channel();
        let run = async move {
            let mut running = running;
            let serving = matches!(running.started().await, Ok(None));
            let _ = report.send(serving);
            if serving {
                let _ = running.serve(closing).await;
            }
        };
        let control = control.spawn(both(run, services));
        let tasks: Vec<_> = iter::once(control).chain(cores).collect();
        let started = reported.await;
        assert_eq!(started, Ok(true), "a core of a host stopped as it started");
        Ok(HostedServer {
            public_port,
            internal_port,
            close,
            tasks,
        })
    }
}

struct HostPorts<L> {
    public: L,
    internal: L,
}

impl<L: Listener<Stream: AsyncRead + AsyncWrite + Unpin>> Ports for HostPorts<L> {
    fn serve<S: Shard>(
        self,
        runtime: &Runtime,
        state: &Rc<CoreState<S>>,
        coordinator: Sender<CoordinatorRequest>,
        authority_validation: bool,
    ) -> Vec<GrpcServer> {
        let router = Rc::new(InternalRouter::new(Rc::clone(state), coordinator));
        let internal = GrpcServer::serve_on(runtime, "internal", self.internal, router);
        let router = Rc::new(PublicRouter::new(Rc::clone(state), authority_validation));
        let public = GrpcServer::serve_on(runtime, "public", self.public, router);
        vec![public, internal]
    }
}
