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

//! The changes of the configuration, which the cluster applies, as `oxiad/coordinator/reconciler` in Go.

use std::rc::Rc;

use oxia_backoff::backoff::new_back_off_with_initial_interval;
use oxia_coord_metadata::MetadataProvider;
use oxia_coord_metadata::error::MetadataError;
use tracing::warn;

use super::Cluster;
use crate::rpc::CoordinationProvider;

#[cfg(test)]
#[path = "../test/cluster/reconcile.rs"]
mod tests;

impl<P: MetadataProvider, C: CoordinationProvider> Cluster<P, C> {
    /// Applies the configuration as the cluster starts, then each of its changes, whoever made it. What fails
    /// is tried again, later and later, and at once after another change.
    pub(super) async fn reconcile_changes(self: Rc<Self>) {
        let mut changes = self.metadata.watch_config();
        loop {
            // The first one is there already
            changes.next().await;
            for wait in new_back_off_with_initial_interval(self.periods.retry) {
                let applied = self.reconcile().await;
                // Also after a failure: the clients need the leaders
                self.assignments_changed.notify_one();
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
    async fn reconcile(self: &Rc<Self>) -> Result<bool, MetadataError> {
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
