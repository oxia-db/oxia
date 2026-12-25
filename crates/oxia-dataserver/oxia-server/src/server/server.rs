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

use std::future::poll_fn;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};
use std::time::Duration;

use grpc_compio::server::{SlotHandle, SlotsHandle};
use grpc_compio::transport;
use oxia_dscp::slots::{CtlSlot, Data};
use oxia_dsdp::rpc::rpc_provider::{ReplicationRpc, ReplicationRpcProvider};
use oxia_logging::reconfigure_logger;
use oxia_metrics::PrometheusMetrics;
use oxia_rt::{JoinHandle, Runtime};
use roble::{FileFs, Fs};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::watch;

use crate::DataServer;
use crate::error::{SlotError, StartError};
use crate::option::Options;

/// A member of a cluster, as Go's `Server`, whose coordinator gives it its
/// shards: its data slots, its ctl slot, and the server of the metrics.
#[derive(Debug)]
pub struct Server<F: Fs + 'static = FileFs, R: ReplicationRpc + 'static = ReplicationRpcProvider> {
    /// The data slots, until they end.
    pub(super) data: Option<SlotsHandle<Data<F, R>>>,
    /// The ctl slot, until it ends.
    pub(super) ctl: Option<SlotHandle<CtlSlot<F, R>>>,
    /// The first panic of a task of each data slot.
    pub(super) panics: UnboundedReceiver<SlotError>,
    /// Why the server stopped by itself, until someone hears it.
    pub(super) stopped: Option<SlotError>,
    pub(super) public_port: u16,
    pub(super) internal_port: u16,
    pub(super) metrics: Option<PrometheusMetrics>,
    /// Applies the changes of the options.
    pub(super) options: Option<JoinHandle<()>>,
}

impl Server {
    /// Starts a server with `options`, as Go's `New`, and returns once
    /// every slot serves, and the metrics if they are enabled. It must be called
    /// on a runtime of compio's.
    ///
    /// # Errors
    ///
    /// If the options are refused; if the `MANIFEST` can't be opened, if the
    /// TLS or the authentication of a port can't be configured, if a port
    /// can't be bound, that of the metrics too, or if a slot fails as it
    /// starts. What the server
    /// started has then ended, and its ports are free.
    pub async fn start(options: Options) -> Result<Server, StartError> {
        Server::start_on(options, FileFs).await
    }
}

impl<F: Fs + Clone + Send + Sync + 'static> Server<F> {
    /// Starts a server, as [`start`](Server::start), whose `MANIFEST`,
    /// databases and logs are on `fs`, such as the disk of a simulation.
    ///
    /// # Errors
    ///
    /// Those of [`start`](Server::start).
    pub async fn start_on(options: Options, fs: F) -> Result<Self, StartError> {
        let tls = options.replication.tls.try_into_client_tls_conf()?;
        let rpc = move |_: &Runtime, instance_id: Box<dyn Fn() -> String>| {
            ReplicationRpcProvider::new(tls.clone(), instance_id)
        };
        Server::start_with_rpc(options, fs, rpc).await
    }
}

impl<F: Fs + Clone + Send + Sync + 'static, R: ReplicationRpc + 'static> Server<F, R> {
    /// Starts a server, as [`start_on`](Server::start_on), whose leaders
    /// call their followers through the provider that `new_rpc` makes on each
    /// data slot, as Go's `NewWithGrpcProvider` takes its
    /// `ReplicationRpcProvider`: from the slot's runtime, for the tasks of the
    /// provider, and a function that gives the id of the instance that the server
    /// is bound to, empty until the slot knows it. The server closes each provider
    /// last.
    ///
    /// # Errors
    ///
    /// Those of [`start`](Server::start).
    pub async fn start_with_rpc(
        options: Options,
        fs: F,
        new_rpc: impl Fn(&Runtime, Box<dyn Fn() -> String>) -> Rc<R> + Send + Sync + 'static,
    ) -> Result<Self, StartError> {
        Server::bootstrap(options, fs, None, new_rpc).await
    }

    /// The port that the coordinator and the other members call, as Go's
    /// `InternalPort`.
    #[must_use]
    pub fn internal_port(&self) -> u16 {
        self.internal_port
    }

    /// Applies the changes of the options that `options` holds, as Go's
    /// `NewWithOptionsWatch`, that the server can while it runs: the level of
    /// the logs. The others apply once it starts again. It must be called on a
    /// runtime of compio's.
    pub fn watch_options(&mut self, options: watch::Receiver<Options>) {
        self.options = Some(Runtime::compio().spawn(apply_changes(options)));
    }

    fn poll_failed(&mut self, cx: &mut Context<'_>) -> Poll<SlotError> {
        // First: it says more than the slot that stops for it
        if let Poll::Ready(Some(panicked)) = self.panics.poll_recv(cx) {
            return Poll::Ready(panicked);
        }
        match self.poll_ended(cx) {
            Ok(false) => Poll::Pending,
            Ok(true) => Poll::Ready(SlotError::Stopped),
            Err(error) => Poll::Ready(error.into()),
        }
    }

    /// Whether both sets of slots have ended, or the error that one ended
    /// with.
    fn poll_ended(&mut self, cx: &mut Context<'_>) -> Result<bool, transport::Error> {
        // A handle says once that its slots have ended, and goes then
        if let Some(data) = &mut self.data
            && let Poll::Ready(ended) = Pin::new(data).poll(cx)
        {
            self.data = None;
            ended?;
        }
        if let Some(ctl) = &mut self.ctl
            && let Poll::Ready(ended) = Pin::new(ctl).poll(cx)
        {
            self.ctl = None;
            ended?;
        }
        Ok(self.data.is_none() && self.ctl.is_none())
    }

    /// Waits until both sets of slots have ended, and returns the first error.
    async fn wait_ended(&mut self) -> Result<(), transport::Error> {
        let mut first = Ok(());
        poll_fn(|cx| {
            loop {
                match self.poll_ended(cx) {
                    Ok(true) => return Poll::Ready(()),
                    Ok(false) => return Poll::Pending,
                    Err(error) => first = std::mem::replace(&mut first, Ok(())).and(Err(error)),
                }
            }
        })
        .await;
        first
    }

    /// Stops every slot at once, and waits for them.
    pub(super) async fn stop(&mut self) {
        self.shut_down(Some(Duration::ZERO));
        let _ = self.wait_ended().await;
        if let Some(metrics) = self.metrics.take() {
            metrics.close().await;
        }
    }

    /// Has the slots left stop, their calls after `grace` at most.
    fn shut_down(&self, grace: Option<Duration>) {
        self.data.iter().for_each(|data| match grace {
            Some(grace) => data.shutdown_with_grace(grace),
            None => data.shutdown(),
        });
        self.ctl.iter().for_each(|ctl| match grace {
            Some(grace) => ctl.shutdown_with_grace(grace),
            None => ctl.shutdown(),
        });
    }
}

impl<F: Fs + Clone + Send + Sync + 'static, R: ReplicationRpc + 'static> DataServer
    for Server<F, R>
{
    fn public_port(&self) -> u16 {
        self.public_port
    }

    fn metrics_port(&self) -> Option<u16> {
        self.metrics.as_ref().map(PrometheusMetrics::port)
    }

    async fn wait_failed(&mut self) -> SlotError {
        if self.stopped.is_none() {
            let error = poll_fn(|cx| self.poll_failed(cx)).await;
            tracing::error!(%error, "The data server stopped");
            self.stopped = Some(error);
        }
        self.stop().await;
        self.stopped.take().expect("set above")
    }

    async fn close(mut self) -> Result<(), SlotError> {
        // First, as Go
        drop(self.options.take());
        self.shut_down(None);
        let ended = self.wait_ended().await.map_err(SlotError::from);
        if let Some(metrics) = self.metrics.take() {
            metrics.close().await;
        }
        let panicked = self.panics.try_recv().ok();
        self.stopped.take().or(panicked).map_or(ended, Err)
    }
}

/// Applies the changes of `options` that a server can while it runs, as Go's
/// `backgroundHandleConfChange`, until no more can come.
async fn apply_changes(mut options: watch::Receiver<Options>) {
    while options.changed().await.is_ok() {
        let log = options.borrow_and_update().observability.log.clone();
        tracing::info!("configuration options has changed. processing the dynamic updates.");
        if reconfigure_logger(&log) {
            tracing::info!(options = ?log, "reconfigured log options");
        }
    }
}
