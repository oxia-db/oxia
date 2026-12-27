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

//! The actor of a data server: its main loop, and how its slots end.

use std::net::SocketAddr;
use std::time::Duration;

use grpc_compio::server::{SlotHandle, SlotsHandle};
use grpc_compio::transport;
use oxia_async::CancellationToken;
use oxia_logging::reconfigure_logger;
use oxia_metrics::PrometheusMetrics;
use oxia_shard_old::ShardDirector;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::watch;

use crate::config::Config;
use crate::error::DataServerError;
use crate::slot::{CtlSlot, DataSlot};

/// What runs a data server that has started, in a task of its own. It alone has the slots and
/// the metrics, and it alone hears of what happens to them.
pub(super) struct ServerActor<D: ShardDirector + 'static> {
    /// The context of the server: once cancelled, the server closes. It ends with the actor,
    /// whatever ends that.
    pub(super) ctx: CancellationToken,
    pub(super) slots: ServerSlots<D>,
    pub(super) metrics: Option<PrometheusMetrics>,
    /// The configuration as it changes, if anything gives its changes.
    pub(super) changes: Option<watch::Receiver<Config>>,
}

impl<D: ShardDirector + 'static> ServerActor<D> {
    /// Runs the server until its context is cancelled, and then closes it, or until it fails: it
    /// then stops at once, and cancels its context, for whoever runs it to learn of it.
    ///
    /// # Errors
    ///
    /// Why the server failed, before its close or in the middle of it.
    pub(super) async fn run(mut self) -> Result<(), DataServerError> {
        let ended = match self.serve().await {
            Ok(()) => self.slots.close().await,
            Err(error) => {
                tracing::error!(%error, "The data server stopped");
                self.ctx.cancel();
                self.slots.stop().await;
                Err(error)
            }
        };
        // Last, as they tell of the close too
        if let Some(metrics) = self.metrics.take() {
            metrics.close().await;
        }
        ended
    }

    /// The main loop of the server: it applies the changes of the configuration, until the
    /// context is cancelled.
    ///
    /// # Errors
    ///
    /// Why the slots [failed](ServerSlots::failed), once they do.
    async fn serve(&mut self) -> Result<(), DataServerError> {
        loop {
            tokio::select! {
                biased;
                // First: slots that failed stop at once, even if the server is to close
                error = self.slots.failed() => return Err(error),
                () = self.ctx.cancelled() => return Ok(()),
                Some(config) = next_change(&mut self.changes) => apply_change(&config),
            }
        }
    }
}

impl<D: ShardDirector + 'static> Drop for ServerActor<D> {
    /// Tells whoever waits for the context that the server has ended, or ends: dropped, even
    /// before it ran, the actor leaves its slots to close by themselves.
    fn drop(&mut self) {
        self.ctx.cancel();
    }
}

/// The slots of a server, until they have ended: the data slots, and the ctl slot.
pub(super) struct ServerSlots<D: ShardDirector + 'static> {
    data: Option<SlotsHandle<DataSlot<D>>>,
    pub(super) ctl: Option<SlotHandle<CtlSlot<D>>>,
    /// The first panic of a task of each data slot. The slot itself goes on, with a shard that
    /// may be half-updated.
    panics: UnboundedReceiver<DataServerError>,
}

impl<D: ShardDirector + 'static> ServerSlots<D> {
    /// The slots of the handles `data` and `ctl`, and what gets the panics of their tasks.
    pub(super) fn new(
        data: SlotsHandle<DataSlot<D>>,
        ctl: SlotHandle<CtlSlot<D>>,
        panics: UnboundedReceiver<DataServerError>,
    ) -> Self {
        ServerSlots {
            data: Some(data),
            ctl: Some(ctl),
            panics,
        }
    }

    /// The addresses of the ports: the public one, and the internal one if the server has it.
    pub(super) fn local_addrs(&self) -> Vec<SocketAddr> {
        let data = self.data.as_ref();
        data.map(SlotsHandle::local_addrs).unwrap_or_default()
    }

    /// Waits until the slots fail, and returns why: a task of a slot panicked, or a slot stopped
    /// though nothing told it to. The others go on until they are [stopped](Self::stop).
    ///
    /// Dropped while it waits, it loses nothing.
    async fn failed(&mut self) -> DataServerError {
        let ended = tokio::select! {
            biased;
            // First: it says more than the slot that stops for it
            Some(panicked) = self.panics.recv() => return panicked,
            ended = end_of(&mut self.data) => ended,
            ended = end_of(&mut self.ctl) => ended,
        };
        ended
            .err()
            .map_or(DataServerError::Stopped, DataServerError::from)
    }

    /// Closes the slots, as Go's `Close`, and waits until they have ended. Each data slot closes
    /// its assignments and its shards, then the ports give the calls left a moment to end. The ctl
    /// slot refuses every change meanwhile.
    ///
    /// # Errors
    ///
    /// Why a slot failed, before the close or in the middle of it.
    async fn close(&mut self) -> Result<(), DataServerError> {
        if let Some(data) = &self.data {
            data.shutdown();
        }
        if let Some(ctl) = &self.ctl {
            ctl.shutdown();
        }
        let ended = self.ended().await;
        // It says more than the slot that stopped for it
        if let Ok(panicked) = self.panics.try_recv() {
            return Err(panicked);
        }
        Ok(ended?)
    }

    /// Stops the slots left at once, and not in order as [`close`](Self::close) does, and waits
    /// until they have ended.
    pub(super) async fn stop(&mut self) {
        if let Some(data) = &self.data {
            data.shutdown_with_grace(Duration::ZERO);
        }
        if let Some(ctl) = &self.ctl {
            ctl.shutdown_with_grace(Duration::ZERO);
        }
        // Why they stop is known already
        let _ = self.ended().await;
    }

    /// Waits until the slots left have ended, and returns why one failed, if one did.
    async fn ended(&mut self) -> Result<(), transport::Error> {
        let data = end_of(&mut self.data).await;
        let ctl = end_of(&mut self.ctl).await;
        data.and(ctl)
    }
}

/// Waits until `slots` have ended, if they haven't yet: their handle, which says so only once, goes
/// then.
async fn end_of<M, N>(slots: &mut Option<SlotsHandle<M, N>>) -> Result<(), transport::Error> {
    let Some(running) = slots else {
        return Ok(());
    };
    let ended = running.await;
    *slots = None;
    ended
}

/// The next version of a configuration, which `changes` gives, once it comes. None if no other
/// can come.
async fn next_change(changes: &mut Option<watch::Receiver<Config>>) -> Option<Config> {
    let changes = changes.as_mut()?;
    changes.changed().await.ok()?;
    Some(changes.borrow_and_update().clone())
}

/// Applies what a server can of a new version of its configuration while it runs, as Go's
/// `backgroundHandleConfChange`: the level of the logs.
fn apply_change(config: &Config) {
    let log = &config.observability.log;
    tracing::info!("configuration options has changed. processing the dynamic updates.");
    if reconfigure_logger(log) {
        tracing::info!(options = ?log, "reconfigured log options");
    }
}
