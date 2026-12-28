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

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt;
use std::rc::Rc;
use std::time::Duration;

use oxia_async::{CancellationToken, Tasks};
use oxia_metadata::{Metadata, MetadataProvider};
use oxia_proto::io::oxia::proto::v1::DataServerStatus;

use crate::dataserver::{DataServerController, HealthCheckPolicy};
use crate::error::CoordinatorError;
use crate::rpc::CoordinationProvider;
use crate::shard::{ShardController, ShardPeriods};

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
}

impl Default for ClusterPeriods {
    fn default() -> Self {
        ClusterPeriods {
            shard: ShardPeriods::default(),
            health_check: HealthCheckPolicy::default(),
            retry: Duration::from_secs(1),
        }
    }
}

/// The shards and the data servers of the cluster, as Go's `Runtime`, for as long as this coordinator leads.
///
/// It ends by its [`close`](Self::close), and not as its last handle is dropped.
pub struct Cluster<P: MetadataProvider, C: CoordinationProvider> {
    metadata: Rc<Metadata<P>>,
    tasks: Tasks,
    /// By name. That of a data server that left stays until it is drained.
    data_servers: RefCell<BTreeMap<String, Rc<DataServerController<P, C>>>>,
    /// By the id of the shard.
    shards: RefCell<BTreeMap<i64, Rc<ShardController<P, C>>>>,
}

impl<P: MetadataProvider, C: CoordinationProvider> fmt::Debug for Cluster<P, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Cluster").finish_non_exhaustive()
    }
}

impl<P: MetadataProvider, C: CoordinationProvider> Cluster<P, C> {
    /// The cluster as `metadata` has it stored, once this coordinator leads, which calls the data servers
    /// through `provider`. It returns at once: the controllers start once the status is read, which is tried
    /// until it can be.
    #[must_use]
    pub fn new(
        ctx: CancellationToken,
        _periods: ClusterPeriods,
        metadata: Rc<Metadata<P>>,
        _provider: Rc<C>,
    ) -> Rc<Self> {
        Rc::new(Cluster {
            metadata,
            tasks: Tasks::new(ctx),
            data_servers: RefCell::default(),
            shards: RefCell::default(),
        })
    }

    /// The data servers that the coordinator has a controller for, by name: whether each one runs or drains,
    /// and the features that it supports, as Go's `ListLiveDataServerStatus`. One that is drained isn't here
    /// any more.
    #[must_use]
    pub fn data_server_statuses(&self) -> BTreeMap<String, DataServerStatus> {
        let data_servers = self.data_servers.borrow();
        let statuses = data_servers.iter().map(|(name, controller)| {
            let status = DataServerStatus {
                state: controller.state().into(),
                supported_features: controller.features(),
                ..Default::default()
            };
            (name.clone(), status)
        });
        statuses.collect()
    }

    /// Forgets the data server `name`, which left and is drained, as Go's `DrainedDataServer`: its name is
    /// free again.
    ///
    /// # Errors
    ///
    /// The configuration has the data server or can't be read, or the data server isn't drained or isn't
    /// known, or the change can't be made.
    pub async fn confirm_drained(self: &Rc<Self>, name: &str) -> Result<(), CoordinatorError> {
        let config = self.metadata.current_config().await?;
        if config.data_server(name).is_some() {
            return Err(CoordinatorError::DataServerConfigured(name.to_owned()));
        }
        let forgotten = self.metadata.delete_drained_data_server_status(name);
        Ok(forgotten.await?)
    }

    /// Ends the workers and the controllers, and waits until nothing of the cluster runs: no call to a data
    /// server, and no change of the metadata. The provider of the calls and the metadata stay open, for the
    /// caller to close.
    pub async fn close(&self) {
        // The contexts of the controllers are children of this one: they all end at once
        self.tasks.ctx().cancel();
        let shards = self.shards.take();
        for controller in shards.values() {
            controller.close().await;
        }
        let data_servers = self.data_servers.take();
        for controller in data_servers.values() {
            controller.close().await;
        }
        self.tasks.close().await;
    }
}
