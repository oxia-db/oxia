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
use std::path::Path;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::sync::mpsc;
use std::task::Poll;
use std::{iter, thread};

use oxia_config::MetricOptions;
use oxia_dsdp::controller::term::TermConfig;
use oxia_logging::reconfigure_logger;
use oxia_metrics::PrometheusMetrics;
use oxia_rt::Runtime;
use roble::{FileFs, Fs};
use tokio::sync::{oneshot, watch};

use crate::manifest::Manifest;
use crate::option::Options;
use crate::rpc::rpc_provider::{ReplicationRpc, ReplicationRpcProvider};
use crate::slots::{InstanceId, Shard, StandaloneShards};
use crate::standalone::StandaloneShard;

use super::error::{StartError, ThreadError};
use super::ports;
use super::running::{FailureHook, Plan, Running};
use super::slot_parts::{Assignments, Factory, Storage};
use super::threads::{join, spawn};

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
    /// The thread that runs the server, then that of the changes of the
    /// options.
    threads: Vec<thread::JoinHandle<Result<(), ThreadError>>>,
    failed: FailureHook,
    /// The server of the metrics, when the options enable it.
    pub(super) metrics: Option<PrometheusMetrics>,
}

impl Server {
    /// Starts a data server with `options`, as Go's `New`: each data slot runs
    /// the shards that the control slot assigns to it, with their databases in
    /// the options' database directory and their logs in its log directory.
    ///
    /// # Errors
    ///
    /// If the options are refused; if the `MANIFEST` can't be opened, if the
    /// TLS or the authentication of a port can't be configured, if a port
    /// can't be bound, or if a slot stops as it starts:
    /// compio can't start on it, or it panics. What the server started has
    /// then ended, and its ports are free.
    pub fn try_new(mut options: Options) -> Result<Server, StartError> {
        options.fill_defaults();
        options.validate()?;
        let replication_tls = options.replication.tls.try_into_client_tls_conf()?;
        Server::try_new_with_replication_rpc(options, move |runtime, instance_id| {
            ReplicationRpcProvider::new(runtime.clone(), replication_tls.clone(), instance_id)
        })
    }

    /// Starts a data server with `options`, as [`try_new`](Self::try_new), whose
    /// leaders call their followers through the provider that
    /// `new_replication_rpc` makes for each data slot, as Go's
    /// `NewWithGrpcProvider` takes its `ReplicationRpcProvider`: from the
    /// slot's runtime, on its thread, and a function that gives the id of the
    /// instance that the server is bound to, empty until a handshake binds
    /// it. The server closes each provider once the ports have closed.
    ///
    /// # Errors
    ///
    /// Those of [`try_new`](Self::try_new).
    pub fn try_new_with_replication_rpc<R: ReplicationRpc + 'static>(
        mut options: Options,
        new_replication_rpc: impl Fn(&Runtime, Box<dyn Fn() -> String>) -> Rc<R>
        + Clone
        + Send
        + 'static,
    ) -> Result<Server, StartError> {
        options.fill_defaults();
        options.validate()?;
        let storage = Storage::new(FileFs, &options);
        let factories = iter::repeat_with(|| {
            let (storage, new_replication_rpc) = (storage.clone(), new_replication_rpc.clone());
            Box::new(
                move |runtime: &Runtime, instance_id: &InstanceId, assignments: &Assignments| {
                    let instance_id = Rc::clone(instance_id);
                    let rpc = new_replication_rpc(
                        runtime,
                        Box::new(move || instance_id.get().cloned().unwrap_or_default()),
                    );
                    storage.slot_parts(runtime, rpc, assignments, None)
                },
            ) as Factory<_>
        });
        let factories = factories.take(options.server.cores().get()).collect();
        start_threads(options, None, factories)
    }

    /// Starts a standalone server with `options`, as Go's `NewStandalone`: it
    /// serves no internal port and keeps no `MANIFEST`, and leads `shards`
    /// itself, in a term with `term_config`, before it serves its public port.
    pub(crate) fn try_new_standalone(
        mut options: Options,
        shards: StandaloneShards,
        term_config: TermConfig,
    ) -> Result<Server, StartError> {
        options.fill_defaults();
        options.validate()?;
        let mut storage = Storage::new(FileFs, &options);
        storage.checksum_interval = std::time::Duration::ZERO;
        let factories = iter::repeat_with(|| {
            let storage = storage.clone();
            Box::new(
                move |runtime: &Runtime, _: &InstanceId, assignments: &Assignments| {
                    let rpc = ReplicationRpcProvider::new(runtime.clone(), None, String::new);
                    storage.slot_parts(runtime, rpc, assignments, Some(crate::standalone::lead()))
                },
            ) as Factory<StandaloneShard>
        });
        let factories = factories.take(options.server.cores().get()).collect();
        start_threads(options, Some((shards, term_config)), factories)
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
                on_compio("oxia-options", |_| {
                    background_handle_conf_change(options, closed)
                })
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

    /// Has `hook` called once the server stops by itself, on a thread of the
    /// server, or now if it has: it takes a bug, such as a panic, and
    /// [`close`](Self::close) then returns the error.
    pub fn on_failure(&self, hook: impl FnOnce() + Send + 'static) {
        self.failed.set(Box::new(hook));
    }

    /// Closes the server, as Go's `Close`, and waits for its threads to end.
    ///
    /// # Errors
    ///
    /// If a slot stopped before the server closed, such as when it panicked.
    /// Every thread has ended.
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
        let joined = threads.into_iter().map(join).fold(Ok(()), Result::and);
        drop(metrics);
        joined
    }
}

/// Starts the server with `options`, each data slot with its factory of
/// `factories`, or as a standalone server that leads the shards of
/// `standalone`, and returns once it serves.
pub(super) fn start_threads<S: Shard>(
    options: Options,
    standalone: Option<(StandaloneShards, TermConfig)>,
    factories: Vec<Factory<S>>,
) -> Result<Server, StartError> {
    let metric_options = options.observability.metric.clone();
    let (report, reported) = mpsc::channel();
    let (close, closing) = oneshot::channel();
    let failed = FailureHook::default();
    let hook = failed.clone();
    let main = spawn("oxia-server".to_owned(), move || {
        on_compio("oxia-server", |runtime| async move {
            let prepared = prepare(&runtime, FileFs, &options, standalone, factories).await;
            let (plan, public_port, internal_port) = match prepared {
                Ok(prepared) => prepared,
                Err(error) => {
                    // The receiver waits for the start
                    let _ = report.send(Err(error));
                    return Ok(());
                }
            };
            let mut running = Running::start(plan);
            if let Err(error) = running.started().await {
                let _ = report.send(Err(error));
                return Ok(());
            }
            let _ = report.send(Ok((public_port, internal_port)));
            let served = running.serve(closing).await;
            if let Err(error) = &served {
                tracing::error!(%error, "The data server stopped");
                hook.fail();
            }
            served
        })?
    });
    let Ok(started) = reported.recv() else {
        return Err(join(main).err().map_or(StartError::Stopped, Into::into));
    };
    match started {
        Ok((public_port, internal_port)) => start_metrics(
            Server {
                public_port,
                internal_port,
                close,
                options_close: None,
                threads: vec![main],
                failed,
                metrics: None,
            },
            &metric_options,
        ),
        Err(error) => {
            join(main)?;
            Err(error)
        }
    }
}

/// Runs `main` on compio, on the thread `thread`.
fn on_compio<F: Future>(
    thread: &str,
    main: impl FnOnce(Runtime) -> F,
) -> Result<F::Output, ThreadError> {
    Runtime::block_on_compio(main).map_err(|source| ThreadError::Runtime {
        thread: thread.to_owned(),
        source,
    })
}

/// What the server of `options` starts with, on `fs`, and the number of its
/// public port and of its internal one, 0 in a standalone server: opens the
/// `MANIFEST`, and binds the ports. If one fails, it leaves none open.
pub(super) async fn prepare<S: Shard, F: Fs + 'static>(
    runtime: &Runtime,
    fs: F,
    options: &Options,
    standalone: Option<(StandaloneShards, TermConfig)>,
    factories: Vec<Factory<S>>,
) -> Result<(Plan<S, F>, u16, u16), StartError> {
    let count = options.server.cores();
    let dir: &Path = &options.storage.database.dir;
    // Go configures and binds the internal port first
    let (manifest, internal) = if standalone.is_some() {
        (None, None)
    } else {
        let manifest = Manifest::open(fs, dir).await?;
        let internal = ports::bind(runtime, "internal", &options.server.internal, count).await?;
        (Some(manifest), Some(internal))
    };
    let public = ports::bind(runtime, "public", &options.server.public, count).await?;
    let public_port = ports::number(&public);
    let internal_port = internal.as_deref().map_or(0, ports::number);
    let plan = Plan {
        manifest,
        standalone,
        authority_validation: options.feature_flags.is_authority_validation_enabled(),
        factories,
        public,
        internal,
    };
    Ok((plan, public_port, internal_port))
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
