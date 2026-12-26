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

//! A data server that runs, and how it closes.

use std::fmt;
use std::time::Duration;

use grpc_compio::server::{SlotHandle, SlotsHandle};
use oxia_metrics::PrometheusMetrics;
use oxia_rt::FirstPanic;
use oxia_shard::rpc::ReplicationRpc;
use oxia_shard::{Director, ShardDirector};
use roble::Fs;

use crate::DataServer;
use crate::error::DataServerError;
use crate::slot::{CtlSlot, DataSlot};

/// A data server that has started, as Go's `Server`, or its `Standalone`, from
/// [`Server::bootstrap`](crate::Server::bootstrap).
#[must_use = "a server closes once dropped, and nothing waits for it"]
pub struct RunningServer<F: Fs + Clone + 'static, R: ReplicationRpc + 'static> {
    pub(super) public_port: u16,
    pub(super) internal_port: u16,
    /// Dropped, they close by themselves.
    pub(super) slots: ServerSlots<Director<F, R>>,
    pub(super) metrics: Option<PrometheusMetrics>,
}

impl<F: Fs + Clone + 'static, R: ReplicationRpc + 'static> DataServer for RunningServer<F, R> {
    fn public_port(&self) -> u16 {
        self.public_port
    }

    fn internal_port(&self) -> u16 {
        self.internal_port
    }

    fn metrics_port(&self) -> Option<u16> {
        self.metrics.as_ref().map(PrometheusMetrics::port)
    }

    async fn close(self) -> Result<(), DataServerError> {
        let closed = self.slots.close().await;
        if let Err(error) = &closed {
            tracing::error!(%error, "The data server stopped");
        }
        // Last, as they tell of the close too
        if let Some(metrics) = self.metrics {
            metrics.close().await;
        }
        closed
    }
}

impl<F: Fs + Clone + 'static, R: ReplicationRpc + 'static> fmt::Debug for RunningServer<F, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RunningServer")
            .field("public_port", &self.public_port)
            .field("internal_port", &self.internal_port)
            .field("metrics_port", &self.metrics_port())
            .finish_non_exhaustive()
    }
}

/// The slots of a server: the data slots, and the ctl slot.
pub(super) struct ServerSlots<D: ShardDirector + 'static> {
    pub(super) data: SlotsHandle<DataSlot<D>>,
    pub(super) ctl: SlotHandle<CtlSlot<D>>,
    /// The first panic of a task of a data slot. The slot itself goes on, with a shard that may be
    /// half-updated.
    pub(super) panicked: FirstPanic,
}

impl<D: ShardDirector + 'static> ServerSlots<D> {
    /// Closes the slots, as Go's `Close`, and waits until they have ended. Each data slot closes
    /// its assignments and its shards, then the ports give the calls left a moment to end. If a
    /// slot failed, or a task of one panicked, they stop at once instead.
    ///
    /// # Errors
    ///
    /// Why a slot failed, before the close or in the middle of it.
    pub(super) async fn close(self) -> Result<(), DataServerError> {
        // First, as only its end says whether it failed, and the first shutdown of the data slots
        // is the one that counts. It has little to end, and they refuse every change without it
        self.ctl.shutdown();
        let ctl = self.ctl.await;
        if ctl.is_err() || self.panicked.get().is_some() {
            self.data.shutdown_with_grace(Duration::ZERO);
        } else {
            // Data slots that failed have stopped at once already
            self.data.shutdown();
        }
        let data = self.data.await;
        // It says more than the slot that stopped for it
        if let Some(panic) = self.panicked.get() {
            return Err(DataServerError::Panicked {
                slot: panic.thread.clone(),
                message: panic.message.clone(),
            });
        }
        Ok(data.and(ctl)?)
    }
}
