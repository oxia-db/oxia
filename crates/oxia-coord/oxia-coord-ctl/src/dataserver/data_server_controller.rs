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

//! The controller of a data server: its state, and its life.

use std::cell::{Cell, RefCell};
use std::fmt;
use std::future::Future;
use std::rc::Rc;
use std::time::Instant;

use buffa::EnumValue;
use oxia_async::{CancellationToken, Tasks, Watch};
use oxia_coord_metadata::{Metadata, MetadataProvider};
use oxia_metrics::{Counter, KeyValue, SyncGauge, Unit, new_counter, new_sync_gauge};
use oxia_proto::io::oxia::proto::v1::{DataServerIdentity, DataServerState, ShardAssignments};
use oxia_proto::replication::Feature;
use tokio::sync::Notify;
use tracing::info;

use super::{DataServerListener, HealthCheckPolicy};
use crate::rpc::CoordinationProvider;

#[cfg(test)]
#[path = "../test/dataserver/data_server_controller.rs"]
mod tests;

/// What the coordinator knows of one data server, and does with it, as Go's `Controller` of a data server.
///
/// It is unavailable until its first handshake. Its workers wait, each for one thing: `watch_health` for
/// what the data server says of its health, `ping_health` for its next probe, `push_assignments` for the
/// next assignments, and `finish_drain`, once it [drains](Self::drain), for the shards to leave.
///
/// It ends by its [`close`](Self::close).
pub struct DataServerController<P: MetadataProvider, C: CoordinationProvider> {
    pub(super) name: String,
    pub(super) identity: DataServerIdentity,
    pub(super) instance_id: String,
    pub(super) metadata: Rc<Metadata<P>>,
    pub(super) rpc: Rc<C>,
    /// It never returned a version, so that a clone of it starts with the latest.
    pub(super) assignments: Watch<Rc<ShardAssignments>>,
    pub(super) listener: Rc<dyn DataServerListener>,
    pub(super) policy: HealthCheckPolicy,
    tasks: Tasks,

    /// Running, draining or drained.
    pub(super) state: Cell<DataServerState>,
    /// Whether `finish_drain` runs.
    pub(super) is_finishing_drain: Cell<bool>,
    /// Whether the data server answers, since its last handshake.
    pub(super) is_available: Cell<bool>,
    /// How many times that changed: what was observed before the last change counts for nothing.
    pub(super) epoch: Cell<u64>,
    /// When the data server last came back, unless it never failed.
    pub(super) back_since: Cell<Option<Instant>>,
    /// Wakes those that wait for the next change.
    pub(super) availability_changed: Notify,
    pub(super) is_handshaking: Cell<bool>,
    /// Those that the last handshake reported.
    pub(super) features: RefCell<Vec<EnumValue<Feature>>>,

    /// 1 while the data server is running and available, else 0.
    pub(super) running_gauge: SyncGauge,
    /// How many times it became unavailable.
    pub(super) failed_health_checks: Counter,
}

impl<P: MetadataProvider, C: CoordinationProvider> DataServerController<P, C> {
    /// The controller of the data server `identity`, which starts to check its health, and to send it the
    /// `assignments`. A handshake binds the data server to the cluster `instance_id`.
    #[allow(
        clippy::too_many_arguments,
        reason = "one argument for each thing that it works with"
    )]
    pub fn new(
        ctx: CancellationToken,
        identity: DataServerIdentity,
        instance_id: String,
        metadata: Rc<Metadata<P>>,
        rpc: Rc<C>,
        assignments: Watch<Rc<ShardAssignments>>,
        listener: Rc<dyn DataServerListener>,
        policy: HealthCheckPolicy,
    ) -> Rc<Self> {
        let name = identity.name_or_default().to_owned();
        let labels = [KeyValue::new("data-server", name.clone())];
        let controller = Rc::new(DataServerController {
            name,
            identity,
            instance_id,
            metadata,
            rpc,
            assignments,
            listener,
            policy,
            tasks: Tasks::new(ctx),
            state: Cell::new(DataServerState::DATA_SERVER_STATE_RUNNING),
            is_finishing_drain: Cell::new(false),
            is_available: Cell::new(false),
            epoch: Cell::new(0),
            back_since: Cell::new(None),
            availability_changed: Notify::new(),
            is_handshaking: Cell::new(false),
            features: RefCell::default(),
            running_gauge: new_sync_gauge(
                "oxia_coordinator_node_running_count",
                "Whether the dataServer is considered to be running by the coordinator",
                Unit::NONE,
                &labels,
            ),
            failed_health_checks: new_counter(
                "oxia_coordinator_node_health_checks_failed_count",
                "The number of failed health checks to a dataServer",
                Unit::NONE,
                &labels,
            ),
        });
        controller.running_gauge.record(0);
        controller.start(Rc::clone(&controller).watch_health());
        controller.start(Rc::clone(&controller).ping_health());
        controller.start(Rc::clone(&controller).push_assignments());
        info!(
            data_server = controller.name,
            "Started data server controller"
        );
        controller
    }

    /// Starts `worker`, which ends where it waits once the controller closes: what it has to store is with
    /// the metadata by then, which stores it whether or not the worker waits for it.
    pub(super) fn start(&self, worker: impl Future<Output = ()> + 'static) {
        let ctx = self.tasks.ctx().clone();
        self.tasks.spawn(async move {
            ctx.run_until_cancelled(worker).await;
        });
    }

    /// The name and the addresses of the data server, which don't change.
    #[must_use]
    pub fn identity(&self) -> &DataServerIdentity {
        &self.identity
    }

    /// Whether the data server is running, draining or drained.
    #[must_use]
    pub fn state(&self) -> DataServerState {
        self.state.get()
    }

    /// Whether the data server answers its health checks, and is bound to the cluster.
    #[must_use]
    pub fn is_available(&self) -> bool {
        self.is_available.get()
    }

    /// When the data server last became available again after it failed. `None` if it never failed since the
    /// controller started: its first handshake says nothing about how stable it is.
    #[must_use]
    pub fn back_since(&self) -> Option<Instant> {
        self.back_since.get()
    }

    /// The features that the data server supports, as its last handshake said: none before the first.
    #[must_use]
    pub fn features(&self) -> Vec<EnumValue<Feature>> {
        self.features.borrow().clone()
    }

    /// Ends, once its workers have: it stops the health checks and the stream of the assignments. A drain
    /// goes on from what is stored, with the next controller of the data server.
    pub async fn close(&self) {
        self.tasks.close().await;
        info!(data_server = self.name, "Closed data server controller");
    }
}

impl<P: MetadataProvider, C: CoordinationProvider> fmt::Debug for DataServerController<P, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DataServerController")
            .field("name", &self.name)
            .field("state", &self.state)
            .field("is_available", &self.is_available)
            .finish_non_exhaustive()
    }
}
