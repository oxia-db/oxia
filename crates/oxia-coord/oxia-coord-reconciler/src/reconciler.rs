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

//! The changes of the configuration, which the reconciler applies to the cluster, as `oxiad/coordinator/reconciler`
//! in Go.

use std::fmt;
use std::rc::Rc;
use std::time::Duration;

use oxia_async::{CancellationToken, Tasks};
use oxia_backoff::backoff::new_back_off_with_initial_interval;
use oxia_coord_ctl::cluster::Cluster;
use oxia_coord_ctl::rpc::CoordinationProvider;
use oxia_coord_metadata::error::MetadataError;
use oxia_coord_metadata::{Metadata, MetadataProvider};
use tracing::warn;

#[cfg(test)]
#[path = "test/reconciler.rs"]
mod tests;

/// Brings a [`Cluster`] in line with the configuration, as Go's `Reconciler`: as the cluster starts, then on each
/// change of the configuration, whoever made it.
///
/// It ends by its [`close`](Self::close), which its owner calls before it closes the cluster.
pub struct Reconciler<P: MetadataProvider, C: CoordinationProvider> {
    pub(crate) cluster: Rc<Cluster<P, C>>,
    pub(crate) metadata: Rc<Metadata<P>>,
    /// The first wait before a change that isn't applied is tried again. The next ones grow up to a minute.
    retry: Duration,
    tasks: Tasks,
}

impl<P: MetadataProvider, C: CoordinationProvider> fmt::Debug for Reconciler<P, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Reconciler")
            .field("cluster", &self.cluster)
            .finish_non_exhaustive()
    }
}

impl<P: MetadataProvider, C: CoordinationProvider> Reconciler<P, C> {
    /// The reconciler of `cluster`, whose documents `metadata` has, as Go's `reconciler.New`. It returns at once:
    /// its worker waits until the controllers of the cluster have started.
    #[must_use]
    pub fn new(
        ctx: CancellationToken,
        cluster: Rc<Cluster<P, C>>,
        metadata: Rc<Metadata<P>>,
        retry: Duration,
    ) -> Rc<Self> {
        let reconciler = Rc::new(Reconciler {
            cluster,
            metadata,
            retry,
            tasks: Tasks::new(ctx),
        });
        let ctx = reconciler.tasks.ctx().clone();
        let worker = Rc::clone(&reconciler).reconcile_changes();
        // It ends where it waits once the reconciler closes: what it has to store is with the metadata by then,
        // which stores it whether or not the worker waits for it
        reconciler.tasks.spawn(async move {
            ctx.run_until_cancelled(worker).await;
        });
        reconciler
    }

    /// Ends the worker, and waits until it has ended: it changes neither the cluster nor the metadata afterwards.
    pub async fn close(&self) {
        self.tasks.close().await;
    }

    /// Applies the configuration once the controllers of the cluster have started, then each of its changes,
    /// whoever made it. What fails is tried again, later and later, and at once after another change.
    async fn reconcile_changes(self: Rc<Self>) {
        if !self.cluster.started().await {
            return;
        }
        let mut changes = self.metadata.watch_config();
        loop {
            // The first one is there already
            changes.next().await;
            for wait in new_back_off_with_initial_interval(self.retry) {
                let applied = self.reconcile().await;
                // Also after a failure: the clients need the leaders
                self.cluster.assignments_changed();
                match applied {
                    Ok(true) => break,
                    Ok(false) => {
                        warn!(retry_after = ?wait, "The configuration isn't wholly applied, retrying later");
                    }
                    Err(error) => {
                        warn!(%error, retry_after = ?wait, "Failed to apply the configuration, retrying later");
                    }
                }
                tokio::select! {
                    biased;
                    _ = changes.next() => {}
                    () = oxia_rt::sleep(wait) => {}
                }
            }
        }
    }

    /// Brings the cluster in line with the configuration, as Go's `Reconcile`, and says whether it is. What
    /// fails for one data server or namespace is logged, and doesn't hold up the others. It can be repeated:
    /// it only changes what isn't as the configuration says.
    ///
    /// # Errors
    ///
    /// The configuration that is stored, or the status, can't be read. An older configuration would remove
    /// what was added since.
    pub(crate) async fn reconcile(&self) -> Result<bool, MetadataError> {
        let config = self.metadata.current_config().await?;
        let unknown: Vec<_> = config.unknown_annotations().collect();
        if !unknown.is_empty() {
            warn!(annotations = ?unknown, "Ignoring the unknown annotations of the configuration");
        }
        // First, as the new shards are placed on them
        let has_data_servers = self.reconcile_data_servers(&config).await?;
        let has_namespaces = self.reconcile_namespaces(&config).await?;
        Ok(has_data_servers && has_namespaces)
    }
}
