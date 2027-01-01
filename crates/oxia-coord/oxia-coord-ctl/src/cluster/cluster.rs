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

//! The controllers of the cluster, and its life.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::rc::Rc;
use std::time::{Duration, Instant};

use oxia_async::{CancellationToken, Publisher, Tasks, watch};
use oxia_backoff::backoff::new_back_off_with_initial_interval;
use oxia_coord_metadata::{Metadata, MetadataProvider};
use oxia_proto::io::oxia::proto::v1::ShardAssignments;
use tokio::sync::Notify;
use tracing::{info, warn};

use super::overshoot::Overshoots;
use crate::dataserver::{DataServerController, HealthCheckPolicy};
use crate::rpc::CoordinationProvider;
use crate::shard::{ShardController, ShardPeriods};

#[cfg(test)]
#[path = "../test/cluster/cluster.rs"]
mod tests;

/// How long the parts of a [`Cluster`] wait.
#[derive(Clone, Copy, Debug)]
pub struct ClusterPeriods {
    /// Those of each shard.
    pub shard: ShardPeriods,
    /// How the health of each data server is checked.
    pub health_check: HealthCheckPolicy,
    /// The first wait before what failed is tried again: a read of the metadata, or a change of the
    /// configuration that isn't applied. The next ones grow up to a minute.
    pub retry: Duration,
    /// How long a data server that was down has to be up before the rebalancing moves leaders back to it, as
    /// Go's `StableTime`. One that fails its health checks under load gets that load back with them.
    pub stable: Duration,
}

impl Default for ClusterPeriods {
    fn default() -> Self {
        ClusterPeriods {
            shard: ShardPeriods::default(),
            health_check: HealthCheckPolicy::default(),
            retry: Duration::from_secs(1),
            stable: Duration::from_secs(5 * 60),
        }
    }
}

/// The shards and the data servers of the cluster, as Go's `Runtime`, for as long as this coordinator leads.
///
/// It ends by its [`close`](Self::close), and not as its last handle is dropped: its controllers have it.
pub struct Cluster<P: MetadataProvider, C: CoordinationProvider> {
    pub(super) metadata: Rc<Metadata<P>>,
    pub(super) provider: Rc<C>,
    pub(super) periods: ClusterPeriods,
    pub(super) tasks: Tasks,
    /// By name. That of a data server that left stays until it is drained.
    pub(super) data_servers: RefCell<BTreeMap<String, Rc<DataServerController<P, C>>>>,
    /// By the id of the shard.
    pub(super) shards: RefCell<BTreeMap<i64, Rc<ShardController<P, C>>>>,
    /// Those that the data servers get. None until the first ones are made: a data server that got empty ones
    /// would refuse every client.
    pub(super) assignments: Publisher<Rc<ShardAssignments>>,
    /// Wakes `publish_assignments`, once for all the changes that come before it runs.
    pub(super) assignments_changed: Notify,
    /// Until when `rebalance` leaves the leader of each shard whose last transfer failed where it is.
    pub(super) quarantines: RefCell<BTreeMap<i64, Instant>>,
    /// By which `rebalance` splits the shards.
    pub(super) overshoots: RefCell<Overshoots>,
    /// Whether the controllers have started from the status, which [`started`](Self::started) waits for.
    is_started: Cell<bool>,
    /// Wakes those that wait for the start.
    started: Notify,
}

impl<P: MetadataProvider, C: CoordinationProvider> fmt::Debug for Cluster<P, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Cluster")
            .field("data_servers", &self.data_servers)
            .field("shards", &self.shards)
            .finish_non_exhaustive()
    }
}

impl<P: MetadataProvider, C: CoordinationProvider> Cluster<P, C> {
    /// The cluster as `metadata` has it stored, once this coordinator leads, which calls the data servers
    /// through `provider`. It returns at once: the controllers start once the status is read, which is tried
    /// until it can be.
    #[must_use]
    pub fn new(
        ctx: CancellationToken,
        periods: ClusterPeriods,
        metadata: Rc<Metadata<P>>,
        provider: Rc<C>,
    ) -> Rc<Self> {
        let cluster = Rc::new(Cluster {
            metadata,
            provider,
            periods,
            tasks: Tasks::new(ctx),
            data_servers: RefCell::default(),
            shards: RefCell::default(),
            assignments: watch().0,
            assignments_changed: Notify::new(),
            quarantines: RefCell::default(),
            overshoots: RefCell::new(Overshoots::new()),
            is_started: Cell::new(false),
            started: Notify::new(),
        });
        cluster.run(Rc::clone(&cluster).start());
        cluster
    }

    /// Runs `worker`, which ends where it waits once the cluster closes: what it has to store is with the
    /// metadata by then, which stores it whether or not the worker waits for it.
    fn run(&self, worker: impl Future<Output = ()> + 'static) {
        let ctx = self.tasks.ctx().clone();
        self.tasks.spawn(async move {
            ctx.run_until_cancelled(worker).await;
        });
    }

    async fn start(self: Rc<Self>) {
        for wait in new_back_off_with_initial_interval(self.periods.retry) {
            let Err(error) = self.start_controllers().await else {
                break;
            };
            warn!(%error, retry_after = ?wait, "Failed to read the status of the cluster, retrying later");
            oxia_rt::sleep(wait).await;
        }
        self.run(Rc::clone(&self).publish_assignments());
        // Between the two: the reconciler, which waits for it, runs after the first one and before the second one
        self.is_started.set(true);
        self.started.notify_waiters();
        self.run(Rc::clone(&self).rebalance());
    }

    /// Waits until the controllers have started from the status, and says whether they have: false if the
    /// cluster closes first, whose controllers never start then.
    pub async fn started(&self) -> bool {
        if !self.is_started.get() {
            tokio::select! {
                biased;
                () = self.started.notified() => {}
                () = self.tasks.ctx().cancelled() => {}
            }
        }
        self.is_started.get()
    }

    /// Ends the workers and the controllers, and waits until nothing of the cluster runs: no call to a data
    /// server, and no change of the metadata. The provider of the calls and the metadata stay open, for the
    /// caller to close.
    pub async fn close(&self) {
        // The workers first, which may start a controller until they have ended, as the reconciler may, which its
        // owner closes before. The contexts of the controllers are children of this one, so that all end at once
        self.tasks.close().await;
        let (shards, data_servers) = (self.shards.take(), self.data_servers.take());
        for controller in shards.values() {
            controller.close().await;
        }
        for controller in data_servers.values() {
            controller.close().await;
        }
        info!("Closed the cluster");
    }
}
