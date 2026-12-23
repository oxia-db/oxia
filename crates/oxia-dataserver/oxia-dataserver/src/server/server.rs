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
use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::{Context, Poll};
use std::time::Duration;

use grpc_compio::server::{SlotHandle, SlotsHandle};
use grpc_compio::transport;
use oxia_dscp::control_slot::{ControlSlot, Data, StandaloneError, StandaloneShards};
use oxia_logging::reconfigure_logger;
use oxia_rt::{JoinHandle, Runtime};
use roble::{FileFs, Fs};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::watch;

use super::error::{SlotError, StartError};
use crate::option::Options;
use crate::rpc::rpc_provider::{ReplicationRpc, ReplicationRpcProvider};

/// A data server, which serves until it is closed: its data slots, its control
/// slot, and the server of the metrics.
///
/// Dropped, it closes, which nothing waits for.
#[derive(Debug)]
pub struct Server<F: Fs + 'static = FileFs, R: ReplicationRpc + 'static = ReplicationRpcProvider> {
    pub(super) data: SlotsHandle<Data<F, R>>,
    pub(super) control: SlotHandle<ControlSlot<F, R>>,
    /// What a slot says before it fails.
    pub(super) failures: UnboundedReceiver<Failure>,
    /// Whether each set of slots has ended: its handle says so once.
    pub(super) ended: Ended,
    /// Why the server stopped by itself, until someone hears it.
    pub(super) stopped: Option<SlotError>,
    pub(super) public_port: u16,
    pub(super) internal_port: u16,
    pub(super) metrics: Option<SlotHandle>,
    /// Applies the changes of the options.
    pub(super) options: Option<JoinHandle<()>>,
}

#[derive(Debug, Default)]
pub(super) struct Ended {
    data: bool,
    control: bool,
}

#[derive(Debug)]
pub(super) enum Failure {
    /// A task of a slot panicked.
    Panicked(SlotError),
    /// The shards of a standalone server don't lead.
    Standalone(StandaloneError),
}

impl Server {
    /// Starts a data server with `options`, as Go's `New`, and returns once
    /// every slot serves. It must be called on a runtime of compio's.
    ///
    /// # Errors
    ///
    /// If the options are refused; if the `MANIFEST` can't be opened, if the
    /// TLS or the authentication of a port can't be configured, if a port
    /// can't be bound, or if a slot fails as it starts. What the server
    /// started has then ended, and its ports are free.
    pub async fn start(options: Options) -> Result<Server, StartError> {
        Server::start_on(options, FileFs).await
    }

    /// Starts a standalone server with `options`, as Go's `NewStandalone`: it
    /// serves no internal port and keeps no `MANIFEST`, and leads `shards`
    /// itself, before it serves its public port.
    ///
    /// # Errors
    ///
    /// Those of [`start`](Self::start), and [`StartError::Standalone`].
    pub(crate) async fn start_standalone(
        options: Options,
        shards: StandaloneShards,
    ) -> Result<Server, StartError> {
        let rpc = |runtime: &Runtime, _: Box<dyn Fn() -> String>| {
            ReplicationRpcProvider::new(runtime.clone(), None, String::new)
        };
        Server::start_slots(options, FileFs, Some(shards), rpc).await
    }
}

impl<F: Fs + Clone + Send + Sync + 'static> Server<F> {
    /// Starts a data server, as [`start`](Server::start), whose `MANIFEST`,
    /// databases and logs are on `fs`, such as the disk of a simulation.
    ///
    /// # Errors
    ///
    /// Those of [`start`](Server::start).
    pub async fn start_on(options: Options, fs: F) -> Result<Self, StartError> {
        let tls = options.replication.tls.try_into_client_tls_conf()?;
        let rpc = move |runtime: &Runtime, instance_id: Box<dyn Fn() -> String>| {
            ReplicationRpcProvider::new(runtime.clone(), tls.clone(), instance_id)
        };
        Server::start_slots(options, fs, None, rpc).await
    }
}

impl<F: Fs + Clone + Send + Sync + 'static, R: ReplicationRpc + 'static> Server<F, R> {
    /// Starts a data server, as [`start_on`](Server::start_on), whose leaders
    /// call their followers through the provider that `new_rpc` makes on each
    /// data slot, as Go's `NewWithGrpcProvider` takes its
    /// `ReplicationRpcProvider`: from the slot's runtime, and a function that
    /// gives the id of the instance that the server is bound to, empty until
    /// the slot knows it.
    ///
    /// # Errors
    ///
    /// Those of [`start`](Server::start).
    pub async fn start_with_rpc(
        options: Options,
        fs: F,
        new_rpc: impl Fn(&Runtime, Box<dyn Fn() -> String>) -> Rc<R> + Send + Sync + 'static,
    ) -> Result<Self, StartError> {
        Server::start_slots(options, fs, None, new_rpc).await
    }

    /// Waits until every slot serves, or one fails: either set may fail while
    /// the other waits for it.
    pub(super) async fn ready(&self) -> Result<(), transport::Error> {
        let (mut data, mut control) = (pin!(self.data.ready()), pin!(self.control.ready()));
        let (mut data_ready, mut control_ready) = (false, false);
        poll_fn(|cx| {
            if !data_ready && let Poll::Ready(ready) = data.as_mut().poll(cx) {
                ready?;
                data_ready = true;
            }
            if !control_ready && let Poll::Ready(ready) = control.as_mut().poll(cx) {
                ready?;
                control_ready = true;
            }
            if data_ready && control_ready {
                return Poll::Ready(Ok(()));
            }
            Poll::Pending
        })
        .await
    }

    /// The port that the public port listens on, as Go's `PublicPort`.
    #[must_use]
    pub fn public_port(&self) -> u16 {
        self.public_port
    }

    /// The port that the internal port listens on, as Go's `InternalPort`: 0
    /// in a standalone server, which has none.
    #[must_use]
    pub fn internal_port(&self) -> u16 {
        self.internal_port
    }

    /// The port that the metrics are served on, if they are.
    #[must_use]
    pub fn metrics_port(&self) -> Option<u16> {
        let addresses = self.metrics.as_ref()?.local_addrs();
        addresses.first().map(SocketAddr::port)
    }

    /// Applies the changes of the options that `options` holds, as Go's
    /// `NewWithOptionsWatch`, that the server can while it runs: the level of
    /// the logs. The others apply once it starts again.
    pub fn watch_options(&mut self, options: watch::Receiver<Options>) {
        self.options = Some(Runtime::compio().spawn(apply_changes(options)));
    }

    /// Waits until the server stops by itself, if it does, and returns why: it
    /// takes a bug, such as a panic. It doesn't close in order then: every
    /// slot stops at once.
    pub async fn failed(&mut self) -> SlotError {
        if self.stopped.is_none() {
            let error = poll_fn(|cx| self.poll_failed(cx)).await;
            tracing::error!(%error, "The data server stopped");
            self.stopped = Some(error);
        }
        // Kept meanwhile: the close returns it if no one waits here any more
        self.stop().await;
        self.stopped.take().expect("set above")
    }

    fn poll_failed(&mut self, cx: &mut Context<'_>) -> Poll<SlotError> {
        if let Poll::Ready(Some(Failure::Panicked(error))) = self.failures.poll_recv(cx) {
            return Poll::Ready(error);
        }
        match self.poll_ended(cx) {
            Err(error) => Poll::Ready(error.into()),
            Ok(_) => Poll::Pending,
        }
    }

    /// Whether both sets of slots have ended, or the error that one ended
    /// with.
    fn poll_ended(&mut self, cx: &mut Context<'_>) -> Result<bool, transport::Error> {
        if !self.ended.data
            && let Poll::Ready(ended) = Pin::new(&mut self.data).poll(cx)
        {
            self.ended.data = true;
            ended?;
        }
        if !self.ended.control
            && let Poll::Ready(ended) = Pin::new(&mut self.control).poll(cx)
        {
            self.ended.control = true;
            ended?;
        }
        Ok(self.ended.data && self.ended.control)
    }

    /// Waits until both sets of slots have ended, and returns the first error.
    async fn ended(&mut self) -> Result<(), transport::Error> {
        let mut first = Ok(());
        poll_fn(|cx| {
            loop {
                match self.poll_ended(cx) {
                    Ok(true) => return Poll::Ready(()),
                    Ok(false) => return Poll::Pending,
                    Err(error) if first.is_ok() => first = Err(error),
                    Err(_) => {}
                }
            }
        })
        .await;
        first
    }

    /// Closes the server, as Go's `Close`, and waits until every slot has
    /// stopped. Each data slot closes its assignments and its shards, then the
    /// public port and the internal one wait for the calls left. The control
    /// slot ends the streams of the coordinator, which hold the internal port,
    /// meanwhile.
    ///
    /// # Errors
    ///
    /// Why a slot stopped before the close, or in the middle of it.
    pub async fn close(mut self) -> Result<(), SlotError> {
        drop(self.options.take());
        self.data.shutdown();
        self.control.shutdown();
        let ended = self.ended().await.map_err(SlotError::from);
        self.stop_metrics().await;
        match (self.stopped.take(), self.failures.try_recv()) {
            (Some(error), _) | (None, Ok(Failure::Panicked(error))) => Err(error),
            _ => ended,
        }
    }

    /// Stops every slot at once, and waits for them.
    pub(super) async fn stop(&mut self) {
        self.data.shutdown_with_grace(Duration::ZERO);
        self.control.shutdown_with_grace(Duration::ZERO);
        let _ = self.ended().await;
        self.stop_metrics().await;
    }

    /// Last, as they tell of the close too. They hold nothing: how they end
    /// doesn't matter.
    async fn stop_metrics(&mut self) {
        if let Some(metrics) = self.metrics.take() {
            metrics.shutdown();
            let _ = metrics.await;
        }
    }
}

/// Applies the changes of `options` that the server can while it runs, as
/// Go's `backgroundHandleConfChange`, until no more can come.
async fn apply_changes(mut options: watch::Receiver<Options>) {
    while options.changed().await.is_ok() {
        let log = options.borrow_and_update().observability.log.clone();
        tracing::info!("configuration options has changed. processing the dynamic updates.");
        if reconfigure_logger(&log) {
            tracing::info!(options = ?log, "reconfigured log options");
        }
    }
}
