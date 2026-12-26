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

use grpc_compio::server::{SlotHandle, SlotsHandle};
use oxia_metrics::PrometheusMetrics;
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
    pub(super) data: SlotsHandle<DataSlot<Director<F, R>>>,
    pub(super) ctl: SlotHandle<CtlSlot<Director<F, R>>>,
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
        let closed = close_slots(self.data, self.ctl).await;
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

/// Closes the slots, as Go's `Close`, and waits until they have ended. Each data slot closes its
/// assignments and its shards, then the ports give the calls left a moment to end. The ctl slot
/// refuses every change meanwhile.
///
/// # Errors
///
/// Why a slot failed, before the close or in the middle of it.
pub(super) async fn close_slots<D: ShardDirector + 'static>(
    data: SlotsHandle<DataSlot<D>>,
    ctl: SlotHandle<CtlSlot<D>>,
) -> Result<(), DataServerError> {
    data.shutdown();
    ctl.shutdown();
    let (data, ctl) = (data.await, ctl.await);
    Ok(data.and(ctl)?)
}
