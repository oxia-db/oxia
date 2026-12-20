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

//! The data server, as Go's `dataserver.Server`: the threads that serve its
//! two ports, which it starts, and closes in Go's order
//! ([architecture](../../../../docs/rust/2-architecture.md) §2).
//!
//! [`Server::start`] starts the control thread, which opens the `MANIFEST`,
//! binds both ports with a socket for each core, and starts each core on a
//! thread of its own. It returns once every core serves. The control thread
//! keeps the table of the shards, and serves what the coordinator asks of the
//! whole server.
//!
//! [`Server::close`] closes the server as Go's `Close` does, in steps that
//! every core takes before the next one starts: each core closes its
//! dispatcher, which ends the health checks and the streams of the
//! assignments; the table closes, and with it the copy of each core, which
//! refuses the calls from then on; each core closes its shards, which ends
//! their calls; and then its public port and its internal one, which wait for
//! the calls left. A core that stops before, such as when it panics, stops the
//! server: the control thread stops every core at once, in the middle of a
//! step or not, and `close` reports why.
//!
//! A [standalone](crate::standalone) server starts the same way, without the
//! `MANIFEST` and the internal port: the table places its shards first, and
//! each core leads those it runs before it serves the public port. A shard
//! that fails to lead closes the server, in the same steps.

use std::cell::OnceCell;
use std::convert::Infallible;
use std::future::poll_fn;
use std::marker::PhantomData;
use std::net::TcpListener;
use std::num::NonZeroUsize;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::sync::{Arc, mpsc};
use std::task::Poll;
use std::time::Duration;
use std::{io, iter, mem, thread};

use oxia_common::logging::reconfigure_logger;
use oxia_common::metric::{self, PrometheusMetrics};
use oxia_common::option::MetricOptions;
use oxia_common::rpc::auth::oidc::http::HttpClient;
use oxia_common::rpc::auth::{
    AuthOptions, AuthenticationProvider, ProviderError, SendProvider, new_authentication_provider,
};
use oxia_common::rpc::connection::{Dialer, TcpDialer};
use oxia_common::rpc::grpc::Status;
use oxia_common::rpc::grpc_server::{self, GrpcServer, Listener};
use oxia_common::security::TlsError;
use oxia_common::security::rustls::ServerConfig;
use oxia_proto::replication::{KeySortingType, NewTermOptions};
use oxia_runtime::{JoinHandle, Runtime, panic_message};
use roble::{FileFs, Fs};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{oneshot, watch};

use crate::assignment::ShardAssignmentsDispatcher;
use crate::checksum_scheduler::ChecksumScheduler;
use crate::controller::shards_director::{ShardDirector, ShardsDirector};
use crate::db::kvstore::{self, StoreEnv};
use crate::manifest::{Manifest, ManifestError};
use crate::option::{Options, OptionsError, ServerOptions, StorageOptions};
use crate::router::inbox::{Inbox, Sender, ToCore, inbox};
use crate::router::no_shard::{CoordinatorRequest, serve_coordinator};
use crate::router::service::{CoreState, InternalRouter, PublicRouter, serve_inbox};
use crate::router::shards::{Entry, Place, Shard, Shards};
use crate::router::stream::{CoreId, Streams};
use crate::router::table::{ShardTable, ToControl};
use crate::rpc::rpc_provider::{ReplicationRpc, ReplicationRpcProvider};
use crate::wal::{self, TrimmerOptions};

#[cfg(test)]
mod tests;

/// A data server, which serves until it is closed.
///
/// Dropped, it closes on its threads, which nothing waits for.
#[derive(Debug)]
pub struct Server {
    public_port: u16,
    internal_port: u16,
    /// Closes the server once dropped.
    close: oneshot::Sender<Infallible>,
    /// Ends the thread that handles the changes of the options, if it has one,
    /// once dropped.
    options_close: Option<oneshot::Sender<Infallible>>,
    /// The control thread, then each core, then the thread of the changes of
    /// the options.
    threads: Vec<thread::JoinHandle<io::Result<()>>>,
    /// The server of the metrics, when the options enable it.
    metrics: Option<PrometheusMetrics>,
}

impl Server {
    /// Starts a server with `options`, as Go's `New`, and returns once every
    /// core serves. As Go, it fills the defaults of the options, and checks
    /// them before it writes anything. Each core calls `new_shards` once, with its runtime, on
    /// its thread, for what makes the shards that the table places on it, each
    /// with the entry that it leaves by.
    ///
    /// # Errors
    ///
    /// If the options are refused; if the `MANIFEST` can't be opened, if the
    /// TLS or the authentication of a port can't be configured, if a port
    /// can't be bound, or if a thread stops as it starts:
    /// compio can't start on it, or it panics. What the server started has
    /// then ended, and its ports are free.
    pub fn start<S, N>(
        options: Options,
        new_shards: impl Fn(&Runtime) -> N + Clone + Send + 'static,
    ) -> Result<Server, StartError>
    where
        S: Shard,
        N: Fn(i64, Entry<S>) -> S + 'static,
    {
        start_cores(
            options,
            false,
            move |runtime: &Runtime, _: &InstanceId, _: &Assignments| (new_shards(runtime), None),
        )
    }

    /// Starts a data server with `options`, as Go's `New`: each core runs the
    /// shards that the coordinator assigns to it, with their databases in
    /// the options' database directory and their logs in its log directory.
    ///
    /// # Errors
    ///
    /// Those of [`start`](Self::start).
    pub fn try_new(mut options: Options) -> Result<Server, StartError> {
        options.fill_defaults();
        options.validate()?;
        let replication_tls = options.replication.tls.try_into_client_tls_conf()?;
        Server::try_new_with_replication_rpc(options, move |runtime, instance_id| {
            ReplicationRpcProvider::new(
                runtime.clone(),
                replication_tls.clone(),
                Rc::new(TcpDialer),
                instance_id,
            )
        })
    }

    /// Starts a data server with `options`, as [`try_new`](Self::try_new), whose
    /// leaders call their followers through the provider that
    /// `new_replication_rpc` makes for each core, as Go's
    /// `NewWithGrpcProvider` takes its `ReplicationRpcProvider`: from the
    /// core's runtime, on its thread, and a function that gives the id of the
    /// instance that the server is bound to, empty until a handshake binds
    /// it. The server closes each provider once the core's ports have closed.
    ///
    /// # Errors
    ///
    /// Those of [`start`](Self::start).
    pub fn try_new_with_replication_rpc<R: ReplicationRpc + 'static>(
        mut options: Options,
        new_replication_rpc: impl Fn(&Runtime, Box<dyn Fn() -> String>) -> Rc<R>
        + Clone
        + Send
        + 'static,
    ) -> Result<Server, StartError> {
        options.fill_defaults();
        options.validate()?;
        let storage = options.storage.clone();
        let checksum_interval = options.scheduler.checksum.interval.to_duration();
        let cores = options.server.cores().get();
        start_cores(
            options,
            true,
            move |runtime: &Runtime, instance_id: &InstanceId, assignments: &Assignments| {
                let instance_id = Rc::clone(instance_id);
                let rpc = new_replication_rpc(
                    runtime,
                    Box::new(move || instance_id.get().cloned().unwrap_or_default()),
                );
                let storage = &storage;
                director_parts(
                    runtime,
                    &FileFs,
                    storage,
                    cores,
                    checksum_interval,
                    rpc,
                    assignments,
                )
            },
        )
    }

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
    /// serve. `Stopped` if a core stops as it starts, such as when the host
    /// ends its task: the server has then stopped.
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
        let internal = host.bind("internal", &internal.bind_address, count)?;
        let public = host.bind("public", &public.bind_address, count)?;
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
        if reported.await != Ok(true) {
            drop(tasks);
            return Err(StartError::Stopped);
        }
        Ok(HostedServer {
            public_port,
            internal_port,
            close,
            tasks,
        })
    }

    /// Starts a standalone server with `options`, as Go's `NewStandalone`: it
    /// serves no internal port and keeps no `MANIFEST`, and leads the shards of
    /// `shards` itself, in the term of `term_options`, each on the core that
    /// the table places it on, before any core serves its public port.
    pub(crate) fn try_new_standalone(
        mut options: Options,
        shards: StandaloneShards,
        term_options: NewTermOptions,
    ) -> Result<Server, StartError> {
        options.fill_defaults();
        options.validate()?;
        let storage = options.storage.clone();
        let cores = options.server.cores().get();
        let factories = (0..cores).map(|_| {
            let storage = storage.clone();
            let options = term_options.clone();
            Box::new(
                move |runtime: &Runtime, _: &InstanceId, assignments: &Assignments| {
                    let rpc = ReplicationRpcProvider::new(
                        runtime.clone(),
                        None,
                        Rc::new(TcpDialer),
                        String::new,
                    );
                    let director =
                        new_director(runtime, &FileFs, &storage, cores, &rpc, assignments);
                    let lead: Lead<StandaloneShard> = Box::new(move |shard| {
                        Box::pin(crate::standalone::lead_shard(shard, options.clone()))
                    });
                    let close: CloseShared =
                        Box::new(move || Box::pin(async move { rpc.close().await }));
                    CoreParts {
                        new_shard: Box::new(move |shard, entry| director.new_shard(shard, entry)),
                        close: Some(close),
                        lead: Some(lead),
                    }
                },
            ) as Factory<StandaloneShard>
        });
        start_threads(options, false, Some(shards), factories.collect())
    }

    /// Starts a data server with the options that `options` holds, as Go's
    /// `NewWithOptionsWatch`, which applies the changes of the options that it
    /// can while it runs: the level of the logs. The others apply once it
    /// starts again.
    ///
    /// # Errors
    ///
    /// Those of [`try_new`](Self::try_new).
    pub fn try_new_with_options_watch(
        options: watch::Receiver<Options>,
    ) -> Result<Server, StartError> {
        let mut server = Server::try_new(options.borrow().clone())?;
        let (close, closed) = oneshot::channel();
        server.options_close = Some(close);
        server
            .threads
            .push(spawn("oxia-options".to_owned(), move || {
                Runtime::block_on_compio(|_| background_handle_conf_change(options, closed))
            }));
        Ok(server)
    }

    /// The port that the public port listens on, as Go's `PublicPort`.
    #[must_use]
    pub fn public_port(&self) -> u16 {
        self.public_port
    }

    /// The port that the internal port listens on, as Go's `InternalPort`.
    #[must_use]
    pub fn internal_port(&self) -> u16 {
        self.internal_port
    }

    /// Closes the server, as Go's `Close`, and waits for its threads to end.
    ///
    /// # Errors
    ///
    /// If a thread stopped before the server closed, such as when it panicked:
    /// the first one, in the order of the threads, the control thread and
    /// then the cores. Every thread has ended.
    pub fn close(self) -> Result<(), ThreadError> {
        let Server {
            close,
            options_close,
            threads,
            metrics,
            ..
        } = self;
        // Go closes the handling of the changes of the options first
        drop(options_close);
        drop(close);
        let joined = join_all(threads);
        drop(metrics);
        joined
    }
}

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
    ) -> Result<Vec<Self::Listener>, grpc_server::StartError>;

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

/// Why a server couldn't start.
#[derive(Debug, thiserror::Error)]
pub enum StartError {
    /// The options are refused.
    #[error(transparent)]
    Options(#[from] OptionsError),
    /// The TLS of a port, or of the replication, can't be configured.
    #[error(transparent)]
    Tls(#[from] TlsError),
    /// The authentication of a port can't be configured, as Go's
    /// `NewAuthenticationProvider` refuses its options.
    #[error(transparent)]
    Auth(#[from] ProviderError),
    /// The `MANIFEST` couldn't be opened.
    #[error(transparent)]
    Manifest(#[from] ManifestError),
    /// A port couldn't be bound.
    #[error(transparent)]
    Bind(#[from] grpc_server::StartError),
    /// The port of the metrics couldn't be bound.
    #[error(transparent)]
    Metrics(#[from] metric::StartError),
    /// A thread stopped as it started.
    #[error(transparent)]
    Thread(#[from] ThreadError),
    /// The snapshots that a previous run left in the database directory
    /// couldn't be removed.
    #[error("failed to delete database snapshots: {0}")]
    Snapshots(roble::Error),
    /// The options ask for what the [`Host`] of [`Server::start_on`] doesn't
    /// serve.
    #[error("a host doesn't serve {0}")]
    Unsupported(&'static str),
    /// A core of a server on a [`Host`] stopped as it started.
    #[error("a core stopped as the server started")]
    Stopped,
    /// A standalone server failed to lead one of its shards, as Go's
    /// `NewStandalone` fails when a shard refuses its term or its leadership.
    #[error("failed to lead shard {shard}: {source}")]
    Lead {
        /// The shard.
        shard: i64,
        /// Why: the status that the error of the shard is to the clients.
        source: Status,
    },
}

/// Why a thread of a server stopped before the server closed.
#[derive(Debug, thiserror::Error)]
pub enum ThreadError {
    /// compio couldn't start on it, such as when the process may open no
    /// more files.
    #[error("failed to start compio on {thread}: {source}")]
    Runtime {
        /// The name of the thread.
        thread: String,
        /// Why.
        source: io::Error,
    },
    /// It panicked, or a task of its own did.
    #[error("{thread} panicked: {message}")]
    Panicked {
        /// The name of the thread.
        thread: String,
        /// The message of the panic.
        message: String,
    },
}

/// What makes the shards of a core.
type NewShard<S> = Box<dyn Fn(i64, Entry<S>) -> S>;

/// Closes what the shards of a core share, once its ports have closed, as Go's
/// server closes its `ReplicationRpcProvider` last.
type CloseShared = Box<dyn FnOnce() -> Pin<Box<dyn Future<Output = ()>>>>;

/// Leads a shard of a standalone server, which its core runs, before the core
/// serves its public port.
type Lead<S> = Box<dyn Fn(Rc<S>) -> Pin<Box<dyn Future<Output = Result<(), StartError>>>>>;

/// What a core makes, on its thread, for its shards.
struct CoreParts<S> {
    /// What makes its shards.
    new_shard: NewShard<S>,
    /// What closes what they share.
    close: Option<CloseShared>,
    /// What leads them, in a standalone server.
    lead: Option<Lead<S>>,
}

/// What a core calls, on its thread, for what it makes for its shards.
type Factory<S> = Box<dyn FnOnce(&Runtime, &InstanceId, &Assignments) -> CoreParts<S> + Send>;

/// The shards of a standalone server, which its cores lead from the start.
#[derive(Debug, Clone, Copy)]
pub(crate) struct StandaloneShards {
    /// How many shards, from shard 0.
    pub(crate) count: u32,
    /// How their keys sort, which their assignments tell the clients.
    pub(crate) key_sorting: KeySortingType,
}

/// The shard of a standalone server.
pub(crate) type StandaloneShard = ShardDirector<FileFs, ReplicationRpcProvider>;

/// The id of the instance that a core's server is bound to, once it is.
type InstanceId = Rc<OnceCell<String>>;

/// The core's copy of the assignments.
type Assignments = Rc<ShardAssignmentsDispatcher>;

/// The director of the shards of a core on `runtime`, one of `cores`, with
/// the `storage` options on `fs`, whose leaders call their followers through
/// `rpc`.
fn new_director<F: Fs + Clone + 'static, R: ReplicationRpc + 'static>(
    runtime: &Runtime,
    fs: &F,
    storage: &StorageOptions,
    cores: usize,
    rpc: &Rc<R>,
    assignments: &Assignments,
) -> Rc<ShardsDirector<F, R>> {
    let cache_size_mb = usize::try_from(storage.database.read_cache_size_mb).unwrap_or(0);
    let kv_factory = kvstore::Factory::new(
        StoreEnv::new(fs.clone(), runtime.clone()),
        kvstore::FactoryOptions {
            data_dir: storage.database.dir.clone(),
            cache_size_mb: (cache_size_mb / cores).max(1),
            // The log of the shard holds the writes
            use_wal: false,
            sync_data: false,
        },
    )
    .notifications_retention(storage.notification.retention.to_duration())
    .meter_provider(Arc::new(metric::meter_provider().clone()));
    let wal_factory = wal::Factory::new(
        fs.clone(),
        runtime.clone(),
        wal::FactoryOptions {
            base_dir: storage.wal.dir.clone(),
            log: wal::Options {
                sync_data: storage.wal.is_sync_enabled(),
                ..wal::Options::default()
            },
            trimmer: TrimmerOptions {
                retention: storage.wal.retention.to_duration(),
                ..TrimmerOptions::default()
            },
        },
    );
    ShardsDirector::new(
        runtime.clone(),
        Rc::new(kv_factory),
        wal_factory,
        Rc::clone(rpc),
        Rc::clone(assignments),
    )
}

fn director_parts<F: Fs + Clone + 'static, R: ReplicationRpc + 'static>(
    runtime: &Runtime,
    fs: &F,
    storage: &StorageOptions,
    cores: usize,
    checksum_interval: Duration,
    rpc: Rc<R>,
    assignments: &Assignments,
) -> (NewShard<ShardDirector<F, R>>, Option<CloseShared>) {
    let director = new_director(runtime, fs, storage, cores, &rpc, assignments);
    if !checksum_interval.is_zero() {
        let scheduler = ChecksumScheduler::new(runtime.clone(), checksum_interval, &director);
        runtime.spawn(scheduler.run()).detach();
    }
    let close: CloseShared = Box::new(move || Box::pin(async move { rpc.close().await }));
    let new_shard: NewShard<ShardDirector<F, R>> =
        Box::new(move |shard, entry| director.new_shard(shard, entry));
    (new_shard, Some(close))
}

/// Starts the server with `options`, as [`Server::start`], each core with what
/// `new_shards` makes for it, from its runtime and its instance id: what makes
/// its shards, and what closes what they share once its ports have closed.
fn start_cores<S, N>(
    mut options: Options,
    cleanup_snapshots: bool,
    new_shards: impl Fn(&Runtime, &InstanceId, &Assignments) -> (N, Option<CloseShared>)
    + Clone
    + Send
    + 'static,
) -> Result<Server, StartError>
where
    S: Shard,
    N: Fn(i64, Entry<S>) -> S + 'static,
{
    options.fill_defaults();
    options.validate()?;
    // The threads are then generic over the shard alone
    let factories = (0..options.server.cores().get()).map(|_| {
        let new_shards = new_shards.clone();
        Box::new(
            move |runtime: &Runtime, instance_id: &InstanceId, assignments: &Assignments| {
                let (new_shard, close) = new_shards(runtime, instance_id, assignments);
                CoreParts {
                    new_shard: Box::new(new_shard),
                    close,
                    lead: None,
                }
            },
        ) as Factory<S>
    });
    start_threads(options, cleanup_snapshots, None, factories.collect())
}

/// Starts the server with `options`, each core with its factory of
/// `factories`, as [`Server::start`], or as a standalone server that leads
/// the `standalone` shards.
fn start_threads<S: Shard>(
    options: Options,
    cleanup_snapshots: bool,
    standalone: Option<StandaloneShards>,
    factories: Vec<Factory<S>>,
) -> Result<Server, StartError> {
    let metric_options = options.observability.metric.clone();
    let (report, reported) = mpsc::channel();
    let (close, closing) = oneshot::channel();
    let control = spawn("oxia-control".to_owned(), move || {
        Runtime::block_on_compio(|runtime| {
            run_control(
                runtime,
                options,
                cleanup_snapshots,
                standalone,
                factories,
                report,
                closing,
            )
        })
    });
    let Ok(started) = reported.recv() else {
        let stopped = join(control).expect_err("checked: the control thread reports its start");
        return Err(stopped.into());
    };
    match started {
        Started::Serving(cores) => start_metrics(
            Server {
                public_port: cores.public_port,
                internal_port: cores.internal_port,
                close,
                options_close: None,
                threads: iter::once(control).chain(cores.threads).collect(),
                metrics: None,
            },
            &metric_options,
        ),
        Started::Failed(error) => {
            join(control)?;
            Err(error)
        }
        Started::CoreStopped(cores) => {
            let stopped = join_all(iter::once(control).chain(cores.threads));
            Err(stopped.expect_err("checked: a core stopped").into())
        }
        Started::Refused(cores, error) => {
            let _ = join_all(iter::once(control).chain(cores.threads));
            Err(error)
        }
    }
}

/// Starts serving the metrics of `server`, as `options` say, the last step of
/// Go's `New` that may fail: the server is closed then.
fn start_metrics(mut server: Server, options: &MetricOptions) -> Result<Server, StartError> {
    if !options.is_enabled() {
        return Ok(server);
    }
    let started = options
        .tls
        .try_into_server_tls_conf()
        .map_err(StartError::from)
        .and_then(|tls| {
            PrometheusMetrics::start(&options.bind_address, tls).map_err(StartError::from)
        });
    match started {
        Ok(metrics) => {
            server.metrics = Some(metrics);
            Ok(server)
        }
        Err(error) => {
            // What stopped a thread matters less than why the start failed
            let _ = server.close();
            Err(error)
        }
    }
}

/// What the control thread tells [`Server::start`] of the start.
enum Started {
    /// Every core serves.
    Serving(Cores),
    /// The server couldn't start, and has started no core.
    Failed(StartError),
    /// A core stopped as it started, which stopped the others.
    CoreStopped(Cores),
    /// A core of a standalone server failed to lead a shard: the server has
    /// closed.
    Refused(Cores, StartError),
}

/// The cores of a server, and its ports.
struct Cores {
    public_port: u16,
    /// 0 in a standalone server, which has none.
    internal_port: u16,
    /// The thread of each core.
    threads: Vec<thread::JoinHandle<io::Result<()>>>,
}

/// Starts a thread of the server, named `name`, which runs `run`.
fn spawn(
    name: String,
    run: impl FnOnce() -> io::Result<()> + Send + 'static,
) -> thread::JoinHandle<io::Result<()>> {
    // As std's `thread::spawn`, and Go's runtime, which crashes when the
    // system can't start a thread
    thread::Builder::new()
        .name(name)
        .spawn(run)
        .expect("failed to spawn thread")
}

/// Waits for `thread` to end, and returns why it stopped, if it stopped
/// before the server closed.
fn join(thread: thread::JoinHandle<io::Result<()>>) -> Result<(), ThreadError> {
    let name = thread.thread().name();
    let name = name
        .expect("checked: the threads of a server have a name")
        .to_owned();
    match thread.join() {
        Ok(ended) => ended.map_err(|source| ThreadError::Runtime {
            thread: name,
            source,
        }),
        Err(panic) => Err(ThreadError::Panicked {
            thread: name,
            message: panic_message(&*panic),
        }),
    }
}

/// Waits for the `threads` to end, and returns the first error of theirs, in
/// their order.
fn join_all(
    threads: impl IntoIterator<Item = thread::JoinHandle<io::Result<()>>>,
) -> Result<(), ThreadError> {
    threads.into_iter().map(join).fold(Ok(()), Result::and)
}

/// The control thread: it starts the server, and runs it with the services
/// of the control thread, the table of the shards and what the coordinator
/// asks, until they all end.
async fn run_control<S: Shard>(
    runtime: Runtime,
    options: Options,
    cleanup_snapshots: bool,
    standalone: Option<StandaloneShards>,
    factories: Vec<Factory<S>>,
    report: mpsc::Sender<Started>,
    closing: oneshot::Receiver<Infallible>,
) {
    let (server, cores, services) =
        match Running::start(&runtime, options, cleanup_snapshots, standalone, factories).await {
            Ok(started) => started,
            Err(error) => {
                // `start_threads` waits for the report: it can't fail
                let _ = report.send(Started::Failed(error));
                return;
            }
        };
    // The services run in the main future of the thread, not as tasks:
    // compio-executor 0.1 aborts the process when a thread that unwinds wakes
    // a task of another thread, as a core that panics does once it drops the
    // last sender to a service. The main future, it wakes through the driver
    both(server.run(cores, report, closing), services).await;
}

/// Runs `a` and `b` together, until both have ended.
async fn both(a: impl Future<Output = ()>, b: impl Future<Output = ()>) {
    let (mut a, mut b) = (pin!(a), pin!(b));
    let (mut a_ended, mut b_ended) = (false, false);
    poll_fn(|cx| {
        a_ended = a_ended || a.as_mut().poll(cx).is_ready();
        b_ended = b_ended || b.as_mut().poll(cx).is_ready();
        if a_ended && b_ended {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
}

/// The server, as the control thread runs it. Dropped, it stops every core at
/// once, in the middle of a step of the close or not: the services of the
/// control thread then end once the cores have.
struct Running {
    /// To each core, in their order.
    cores: Vec<CoreControl>,
    /// What the cores tell the control thread.
    events: Inbox<Event>,
    /// To the table of the shards, which closes on a letter, and ends once
    /// no core has one either.
    table: Sender<ToControl>,
}

/// What the control thread has of a core.
struct CoreControl {
    /// Stops the core once dropped, in the middle of a step of the close or
    /// not.
    _stop: oneshot::Sender<Infallible>,
    /// The steps of the close, which the core takes as they come.
    steps: Sender<Step>,
}

impl Running {
    /// Opens the `MANIFEST`, configures the TLS and the authentication of the
    /// ports, binds them, and starts the threads of the cores. With the
    /// services of the control thread, which end once no core, and nothing of
    /// the control thread, can send them a letter.
    ///
    /// A `standalone` server has neither the `MANIFEST` nor the internal port,
    /// and its table places its shards before any core asks for one.
    async fn start<S: Shard>(
        runtime: &Runtime,
        options: Options,
        cleanup_snapshots: bool,
        standalone: Option<StandaloneShards>,
        factories: Vec<Factory<S>>,
    ) -> Result<(Running, Cores, Pin<Box<dyn Future<Output = ()>>>), StartError> {
        let dir = &options.storage.database.dir;
        if cleanup_snapshots {
            let cleanup = kvstore::cleanup_snapshots(&FileFs, dir);
            cleanup.await.map_err(StartError::Snapshots)?;
        }
        let manifest = match standalone {
            Some(_) => None,
            None => Some(Manifest::open(FileFs, dir).await?),
        };
        // Go configures and binds the internal port first. A port that fails
        // drops the sockets of the other, which frees it
        let ServerOptions {
            public, internal, ..
        } = &options.server;
        let count = options.server.cores();
        let (internal_tls, internal_auth, internal) = match standalone {
            Some(_) => (
                None,
                iter::repeat_with(|| None).take(count.get()).collect(),
                iter::repeat_with(|| None).take(count.get()).collect(),
            ),
            None => {
                let tls = internal.tls.try_into_server_tls_conf()?;
                let auth = providers(runtime, &internal.auth, count.get()).await?;
                let sockets = grpc_server::bind("internal", &internal.bind_address, count).await?;
                (tls, auth, sockets.into_iter().map(Some).collect::<Vec<_>>())
            }
        };
        let public_tls = public.tls.try_into_server_tls_conf()?;
        let public_auth = providers(runtime, &public.auth, count.get()).await?;
        let public = grpc_server::bind("public", &public.bind_address, count).await?;
        let public_port = port(&public);
        let internal_port = internal[0].as_ref().map_or(0, |socket| {
            let address = socket.local_addr();
            address.expect("a bound socket has an address").port()
        });

        let ports = iter::zip(public, internal).zip(iter::zip(public_auth, internal_auth));
        let ports = ports.map(
            move |((public, internal), (public_auth, internal_auth))| TcpPorts {
                public,
                public_tls: public_tls.clone(),
                public_auth,
                internal,
                internal_tls: internal_tls.clone(),
                internal_auth,
            },
        );
        let parts = iter::zip(factories, ports);
        let (running, threads, services) =
            Running::with_cores(&options, manifest, standalone, parts, spawn_core);
        let cores = Cores {
            public_port,
            internal_port,
            threads,
        };
        Ok((running, cores, services))
    }

    fn with_cores<S, F, N, P, H>(
        options: &Options,
        manifest: Option<Manifest<F>>,
        standalone: Option<StandaloneShards>,
        parts: impl ExactSizeIterator<Item = (N, P)>,
        mut spawn: impl FnMut(Core<S, N, P>, oneshot::Receiver<Infallible>) -> H,
    ) -> (Running, Vec<H>, Pin<Box<dyn Future<Output = ()>>>)
    where
        S: Shard,
        F: Fs + 'static,
        N: NewShards<S>,
        P: Ports,
    {
        let count = parts.len();
        let (senders, inboxes): (Vec<_>, Vec<_>) = iter::repeat_with(inbox).take(count).unzip();
        let (table, questions) = inbox();
        let (coordinator, requests) = inbox();
        let (events_sender, events) = inbox();
        let instance_id = manifest
            .as_ref()
            .and_then(|manifest| manifest.instance_id().map(str::to_owned));
        let placed = standalone.map_or(0, |standalone| standalone.count);
        let inboxes_of_cores = senders.clone();
        let services = Box::pin(both(
            serve_table(senders.clone(), questions, placed),
            async move {
                if let Some(manifest) = manifest {
                    serve_coordinator(requests, manifest, inboxes_of_cores).await;
                }
            },
        ));
        let mut controls = Vec::with_capacity(count);
        let mut handles = Vec::with_capacity(count);
        for (id, (own, (new_shards, ports))) in iter::zip(0.., iter::zip(inboxes, parts)) {
            let (stop, stopped) = oneshot::channel();
            let (steps, steps_inbox) = inbox();
            let core = Core {
                id: CoreId(id),
                inbox: own,
                inboxes: senders.clone(),
                table: table.clone(),
                coordinator: coordinator.clone(),
                instance_id: instance_id.clone(),
                authority_validation: options.feature_flags.is_authority_validation_enabled(),
                standalone,
                new_shards,
                ports,
                steps: steps_inbox,
                events: events_sender.clone(),
                shard: PhantomData,
            };
            handles.push(spawn(core, stopped));
            controls.push(CoreControl { _stop: stop, steps });
        }
        let running = Running {
            cores: controls,
            events,
            table,
        };
        (running, handles, services)
    }

    /// Reports the start of the `cores` to `start_threads`, which waits for
    /// it: once each one serves, or once one has stopped, which stops the
    /// others, or once each one has led its shards, or failed to, which
    /// closes the server. Then serves until `closing` ends, closes the
    /// server, and stops it.
    async fn run(
        mut self,
        cores: Cores,
        report: mpsc::Sender<Started>,
        closing: oneshot::Receiver<Infallible>,
    ) {
        match self.started().await {
            Err(Stopped) => {
                drop(self);
                let _ = report.send(Started::CoreStopped(cores));
                return;
            }
            Ok(Some(error)) => {
                let _ = self.close().await;
                drop(self);
                let _ = report.send(Started::Refused(cores, error));
                return;
            }
            Ok(None) => {}
        }
        let _ = report.send(Started::Serving(cores));
        // A core that stops ends the close early: the server stops either way
        let _ = self.serve(closing).await;
    }

    /// Waits for each core to serve, or to have failed to lead a shard of a
    /// standalone server: the first such failure, in the order they come.
    async fn started(&mut self) -> Result<Option<StartError>, Stopped> {
        let mut refused = None;
        for _ in &self.cores {
            match self.events.next().await {
                Some(Event::Done) => {}
                Some(Event::Refused(error)) => {
                    refused.get_or_insert(*error);
                }
                Some(Event::Ended) | None => return Err(Stopped),
            }
        }
        Ok(refused)
    }

    /// Serves until `closing` ends, then closes the server.
    ///
    /// # Errors
    ///
    /// Once a core stops, before the close or in the middle of it.
    async fn serve(&mut self, closing: oneshot::Receiver<Infallible>) -> Result<(), Stopped> {
        self.wait(closing).await?;
        self.close().await
    }

    /// Closes the server as Go's `Close` does: in steps, which every core
    /// takes before the next one starts.
    ///
    /// # Errors
    ///
    /// Once a core stops in the middle of it.
    async fn close(&mut self) -> Result<(), Stopped> {
        self.step(Step::Dispatcher).await?;
        self.close_table().await?;
        self.step(Step::Shards).await?;
        self.step(Step::Ports).await
    }

    /// Waits for `closing` to end, unless a core stops first.
    async fn wait(&mut self, mut closing: oneshot::Receiver<Infallible>) -> Result<(), Stopped> {
        let mut event = pin!(self.events.next());
        poll_fn(|cx| {
            if Pin::new(&mut closing).poll(cx).is_ready() {
                return Poll::Ready(Ok(()));
            }
            // Only a core that stops tells anything meanwhile
            event.as_mut().poll(cx).map(|_| Err(Stopped))
        })
        .await
    }

    /// Has each core take `step`, and waits for all of them to have.
    async fn step(&mut self, step: Step) -> Result<(), Stopped> {
        for core in &self.cores {
            core.steps.send(step);
        }
        self.each_core().await
    }

    /// Waits for each core to tell that it has done what it was to: that it
    /// has taken a step.
    async fn each_core(&mut self) -> Result<(), Stopped> {
        for _ in &self.cores {
            match self.events.next().await {
                Some(Event::Done | Event::Refused(_)) => {}
                Some(Event::Ended) | None => return Err(Stopped),
            }
        }
        Ok(())
    }

    /// Closes the table of the shards, and waits for it to have closed the
    /// copy of each core.
    async fn close_table(&mut self) -> Result<(), Stopped> {
        let channels = iter::repeat_with(oneshot::channel).take(self.cores.len());
        let (closed, copies): (Vec<_>, Vec<_>) = channels.unzip();
        self.table.send(ToControl::Close { closed });
        for copy in copies {
            // A core that has stopped has dropped it
            copy.await.map_err(|_| Stopped)?;
        }
        Ok(())
    }
}

/// What a core tells the control thread.
enum Event {
    /// It has done what the control thread waits for: it serves, or it has
    /// taken a step of the close.
    Done,
    /// It has failed to lead a shard of a standalone server, and serves no
    /// port: it takes the steps of the close.
    Refused(Box<StartError>),
    /// Its thread has ended, or unwinds.
    Ended,
}

/// A core has stopped.
struct Stopped;

/// A step of the close, which each core takes once every core has taken the
/// one before.
#[derive(Debug, Clone, Copy)]
enum Step {
    /// The dispatcher of the assignments closes, which ends the health checks
    /// and the streams of the assignments.
    Dispatcher,
    /// The shards that the core runs close, one at a time, which ends their
    /// calls. The table has closed the copy of each core.
    Shards,
    /// The public port closes, and then the internal one: each waits for its
    /// calls to end. Then what the shards shared closes: the connections of
    /// their leaders to their followers.
    Ports,
}

/// What a core starts with.
struct Core<S, N, P> {
    id: CoreId,
    inbox: Inbox<ToCore>,
    /// To the inbox of each core, in their order.
    inboxes: Vec<Sender<ToCore>>,
    /// To the table of the shards, on the control thread.
    table: Sender<ToControl>,
    /// To the control thread, for what the coordinator asks.
    coordinator: Sender<CoordinatorRequest>,
    /// The id of the instance that the `MANIFEST` has, if it has one.
    instance_id: Option<String>,
    authority_validation: bool,
    /// The shards that the core leads before it serves, in a standalone
    /// server.
    standalone: Option<StandaloneShards>,
    new_shards: N,
    ports: P,
    steps: Inbox<Step>,
    events: Sender<Event>,
    shard: PhantomData<fn() -> S>,
}

trait NewShards<S>: FnOnce(&Runtime, &InstanceId, &Assignments) -> CoreParts<S> {}

impl<S, N: FnOnce(&Runtime, &InstanceId, &Assignments) -> CoreParts<S>> NewShards<S> for N {}

trait Ports: 'static {
    fn serve<S: Shard>(
        self,
        runtime: &Runtime,
        state: &Rc<CoreState<S>>,
        coordinator: Sender<CoordinatorRequest>,
        authority_validation: bool,
    ) -> Vec<GrpcServer>;
}

struct TcpPorts {
    public: TcpListener,
    public_tls: Option<Arc<ServerConfig>>,
    public_auth: Option<SendProvider>,
    /// None in a standalone server.
    internal: Option<TcpListener>,
    internal_tls: Option<Arc<ServerConfig>>,
    internal_auth: Option<SendProvider>,
}

impl Ports for TcpPorts {
    fn serve<S: Shard>(
        self,
        runtime: &Runtime,
        state: &Rc<CoreState<S>>,
        coordinator: Sender<CoordinatorRequest>,
        authority_validation: bool,
    ) -> Vec<GrpcServer> {
        // Go starts the internal server first, and closes the public one
        // first
        let internal = self.internal.map(|socket| {
            let router = Rc::new(InternalRouter::new(Rc::clone(state), coordinator));
            let auth = self.internal_auth.map(shared);
            GrpcServer::serve(runtime, "internal", socket, router, self.internal_tls, auth)
        });
        let router = Rc::new(PublicRouter::new(Rc::clone(state), authority_validation));
        let auth = self.public_auth.map(shared);
        let public = GrpcServer::serve(
            runtime,
            "public",
            self.public,
            router,
            self.public_tls,
            auth,
        );
        iter::once(public).chain(internal).collect()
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

/// Starts the thread of `core`, which runs until `stopped` ends.
fn spawn_core<S: Shard>(
    core: Core<S, Factory<S>, TcpPorts>,
    stopped: oneshot::Receiver<Infallible>,
) -> thread::JoinHandle<io::Result<()>> {
    let ended = Ended(core.events.clone());
    spawn(format!("oxia-core-{}", core.id.0), move || {
        // Dropped once the thread has dropped the rest, or as it unwinds
        let _ended = ended;
        Runtime::block_on_compio(|runtime| run_core(runtime, core, stopped))
    })
}

/// Tells the control thread, once dropped, that the thread of its core has
/// ended.
struct Ended(Sender<Event>);

impl Drop for Ended {
    fn drop(&mut self) {
        self.0.send(Event::Ended);
    }
}

/// Runs `core` until the control thread sends it no more steps, or until
/// `stopped` ends, which stops it in the middle of a step too.
async fn run_core<S: Shard, N: NewShards<S>, P: Ports>(
    runtime: Runtime,
    core: Core<S, N, P>,
    mut stopped: oneshot::Receiver<Infallible>,
) {
    let mut serving = pin!(serve_core(runtime, core));
    poll_fn(|cx| {
        if serving.as_mut().poll(cx).is_ready() {
            return Poll::Ready(());
        }
        Pin::new(&mut stopped).poll(cx).map(|_| ())
    })
    .await;
}

/// Serves the ports and the inbox of `core`, and takes each step of the close
/// that the control thread sends, until it sends no more. In a standalone
/// server, the core first leads the shards that the table placed on it, and
/// serves no port if it fails to.
async fn serve_core<S: Shard, N: NewShards<S>, P: Ports>(runtime: Runtime, core: Core<S, N, P>) {
    let Core {
        id,
        inbox,
        inboxes,
        table,
        coordinator,
        instance_id,
        authority_validation,
        standalone,
        new_shards,
        ports,
        steps,
        events,
        shard: _,
    } = core;
    let instance_id = Rc::new(instance_id.map_or_else(OnceCell::new, OnceCell::from));
    let assignments = Rc::new(match standalone {
        Some(shards) => ShardAssignmentsDispatcher::standalone(shards.count, shards.key_sorting),
        None => ShardAssignmentsDispatcher::new(),
    });
    let parts = new_shards(&runtime, &instance_id, &assignments);
    let state = Rc::new(CoreState {
        shards: Shards::new(id, table, parts.new_shard),
        streams: Streams::new(id, inboxes),
        assignments,
        instance_id,
    });
    let mut inbox = pin!(serve_inbox(inbox, Rc::clone(&state)));
    let mut serving = pin!(async {
        let led = match (standalone, &parts.lead) {
            (Some(shards), Some(lead)) => lead_shards(&state, shards.count, lead).await,
            _ => Ok(()),
        };
        let mut served = Vec::new();
        if let Err(error) = led {
            events.send(Event::Refused(Box::new(error)));
        } else {
            served = ports.serve(&runtime, &state, coordinator, authority_validation);
            events.send(Event::Done);
        }
        take_steps(&state, steps, served, parts.close, &events).await;
    });
    poll_fn(|cx| {
        if serving.as_mut().poll(cx).is_ready() {
            return Poll::Ready(());
        }
        inbox.as_mut().poll(cx)
    })
    .await;
}

/// Leads the shards of a standalone server, of the `count` from shard 0, that
/// the table placed on the core of `state`, in the order of their ids, with
/// `lead`, until one fails.
async fn lead_shards<S: Shard>(
    state: &CoreState<S>,
    count: u32,
    lead: &Lead<S>,
) -> Result<(), StartError> {
    for shard in 0..i64::from(count) {
        if let Ok(Some(Place::Here(shard))) = state.shards.ask(shard, false).await {
            lead(shard).await?;
        }
    }
    Ok(())
}

/// Takes each step of the close that comes in `steps`, and tells the control
/// thread once it has, until no more come. The `ports` close in their order, and
/// then `close_shared`.
async fn take_steps<S: Shard>(
    state: &CoreState<S>,
    mut steps: Inbox<Step>,
    mut ports: Vec<GrpcServer>,
    mut close_shared: Option<CloseShared>,
    events: &Sender<Event>,
) {
    while let Some(step) = steps.next().await {
        match step {
            Step::Dispatcher => state.assignments.close(),
            Step::Shards => state.shards.close_running().await,
            Step::Ports => {
                for port in mem::take(&mut ports) {
                    port.close().await;
                }
                if let Some(close) = close_shared.take() {
                    close().await;
                }
            }
        }
        events.send(Event::Done);
    }
}

async fn providers(
    runtime: &Runtime,
    options: &AuthOptions,
    count: usize,
) -> Result<Vec<Option<SendProvider>>, ProviderError> {
    if !options.is_enabled() {
        return Ok(iter::repeat_with(|| None).take(count).collect());
    }
    let client = HttpClient::system();
    let mut providers = Vec::with_capacity(count);
    for _ in 0..count {
        match new_authentication_provider(runtime, &client, options).await {
            Ok(provider) => providers.push(Some(provider)),
            Err(error) => {
                tracing::error!(?options, %error, "Failed to init authentication provider");
                return Err(error);
            }
        }
    }
    Ok(providers)
}

fn shared(provider: SendProvider) -> Rc<dyn AuthenticationProvider> {
    Rc::from(provider as Box<dyn AuthenticationProvider>)
}

/// Serves the table of the shards with the `questions` of the cores, whose
/// inboxes are `inboxes`, until no core can ask one. The table first places
/// the `placed` shards from shard 0, those of a standalone server.
async fn serve_table(inboxes: Vec<Sender<ToCore>>, questions: Inbox<ToControl>, placed: u32) {
    let mut table = ShardTable::new(inboxes);
    for shard in 0..i64::from(placed) {
        table.open(shard);
    }
    questions.run(|letter| table.take(letter)).await;
}

/// The port that `sockets` listen on, which [`grpc_server::bind`] bound for
/// one address.
fn port(sockets: &[TcpListener]) -> u16 {
    let address = sockets[0].local_addr();
    address.expect("a bound socket has an address").port()
}

/// Applies the changes of `options` that the server can while it runs, as
/// Go's `backgroundHandleConfChange`, until `closed`, or until no more can
/// come.
async fn background_handle_conf_change(
    mut options: watch::Receiver<Options>,
    mut closed: oneshot::Receiver<Infallible>,
) {
    loop {
        let changed = {
            let mut changed = pin!(options.changed());
            poll_fn(|cx| {
                if Pin::new(&mut closed).poll(cx).is_ready() {
                    return Poll::Ready(false);
                }
                changed.as_mut().poll(cx).map(|changed| changed.is_ok())
            })
            .await
        };
        if !changed {
            return;
        }
        let log = options.borrow_and_update().observability.log.clone();
        tracing::info!("configuration options has changed. processing the dynamic updates.");
        if reconfigure_logger(&log) {
            tracing::info!(options = ?log, "reconfigured log options");
        }
    }
}
