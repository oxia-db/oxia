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
use std::future::poll_fn;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::sync::mpsc;
use std::task::Poll;
use std::{io, iter, thread};

use oxia_common::logging::reconfigure_logger;
use oxia_common::metric::PrometheusMetrics;
use oxia_common::option::MetricOptions;
use oxia_common::rpc::connection::TcpDialer;
use oxia_runtime::Runtime;
use roble::FileFs;
use tokio::sync::{oneshot, watch};

use crate::option::Options;
use crate::router::shards::{Entry, Shard};
use crate::rpc::rpc_provider::{ReplicationRpc, ReplicationRpcProvider};

use super::control::{Started, run_control};
use super::core_parts::{Assignments, CloseShared, CoreParts, Factory, InstanceId, director_parts};
use super::error::{StartError, ThreadError};
use super::standalone_shards::StandaloneShards;
use super::threads::{join, join_all, spawn};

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
    pub(super) metrics: Option<PrometheusMetrics>,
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

/// Starts the server with `options`, as [`Server::start`], each core with what
/// `new_shards` makes for it, from its runtime and its instance id: what makes
/// its shards, and what closes what they share once its ports have closed.
pub(super) fn start_cores<S, N>(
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
pub(super) fn start_threads<S: Shard>(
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
