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

//! The two documents, and the leadership of the coordinator.

use std::cell::RefCell;
use std::rc::Rc;

use oxia_async::{CancellationToken, Tasks};
use oxia_metrics::{LatencyHistogram, new_latency_histogram};
use tokio::sync::Mutex;
use tracing::{info, warn};

use super::config::Config;
use super::instance_id::new_instance_id;
use super::status::{Outcome, Status};
use crate::error::MetadataError;
use crate::{Document, MetadataProvider, Version, Versioned};

#[cfg(test)]
#[path = "../test/metadata/metadata.rs"]
mod tests;

/// The documents of the coordinator, on the provider that keeps them, as Go's `Metadata`.
///
/// - **Reads** give a snapshot, [`status`](Self::status) or [`config`](Self::config), which a change
///   replaces and never modifies. It is loaded when there is none: at first, and after a store that
///   failed, which may have been applied all the same.
/// - **Changes** are methods, and only the coordinator that leads makes them. They return their error
///   without a retry: the caller decides on it.
///
/// It ends by its [`close`](Self::close).
#[derive(Debug)]
pub struct Metadata<P: MetadataProvider> {
    /// The name of the coordinator.
    name: String,
    pub(super) provider: P,
    pub(super) tasks: Tasks,
    /// Cancelled once this coordinator doesn't lead, as before it leads.
    leadership: RefCell<CancellationToken>,

    pub(super) status: RefCell<Status>,
    /// The turn of those that load the status, or change it.
    pub(super) status_turn: Mutex<()>,

    pub(super) config: RefCell<Config>,
    /// The turn of those that load the configuration, or store it: what one read before another's store
    /// never replaces it.
    pub(super) config_turn: Mutex<()>,

    load_latency: LatencyHistogram,
    store_latency: LatencyHistogram,
}

impl<P: MetadataProvider> Metadata<P> {
    /// The documents that `provider` keeps, for the coordinator `name`, which doesn't lead yet. It follows
    /// the changes of the configuration from here on.
    #[must_use]
    pub fn new(ctx: CancellationToken, provider: P, name: &str) -> Rc<Self> {
        let leadership = ctx.child_token();
        leadership.cancel();
        let metadata = Rc::new(Metadata {
            name: name.to_owned(),
            provider,
            tasks: Tasks::new(ctx),
            leadership: RefCell::new(leadership),
            status: RefCell::default(),
            status_turn: Mutex::new(()),
            config: RefCell::default(),
            config_turn: Mutex::new(()),
            load_latency: new_latency_histogram(
                "oxia_coordinator_metadata_get_latency",
                "Latency for reading coordinator metadata",
                &[],
            ),
            store_latency: new_latency_histogram(
                "oxia_coordinator_metadata_store_latency",
                "Latency for storing coordinator metadata",
                &[],
            ),
        });
        metadata.tasks.spawn(Rc::clone(&metadata).follow_config());
        metadata
    }

    /// Waits until this coordinator leads, with the documents as the leader before it left them, as Go's
    /// `WaitToBecomeLeader`. A new cluster gets its instance id.
    ///
    /// It stores the status once, whatever is in it: what the leader before it still stores is outdated then.
    ///
    /// # Errors
    ///
    /// The documents can't be loaded, or the configuration is gone. The coordinator may keep the leadership
    /// then: it can call this again, or close.
    pub async fn become_leader(self: &Rc<Self>) -> Result<(), MetadataError> {
        info!(coordinator = self.name, "Waiting to become leader");
        self.provider.become_leader().await?;
        info!(coordinator = self.name, "This coordinator is now leader");
        self.follow_leadership();

        // The leader before it may have changed them since they were loaded
        if let Err(error) = self.reload_config().await {
            let last = self.config.borrow().version();
            if last.is_none() || !matches!(error, MetadataError::DocumentInvalid { .. }) {
                return Err(error);
            }
            warn!(%error, "Leading with the last configuration that could be read");
        }
        loop {
            let status = self.reload_status().await?;
            // The status only gets a namespace from a configuration, so this one was deleted: an empty one
            // would drain every data server, and delete every namespace
            if self.config.borrow().version() == Some(Version::Missing)
                && !status.namespaces.is_empty()
            {
                return Err(MetadataError::ConfigurationMissing);
            }
            // Also one that doesn't change: a store of the last leader that is still on its way is for the version
            // before this one, and fails from here on. It would leave a shard in a term that nobody goes on with
            let stored = self.change_status(|status| {
                if status.instance_id.is_empty() {
                    status.instance_id = new_instance_id();
                }
                Outcome::Changed(())
            });
            match stored.await {
                // One that was still on its way
                Err(MetadataError::VersionOutdated(_)) => {}
                stored => return stored,
            }
        }
    }

    /// Has a new token say that this coordinator leads, until it no longer does.
    fn follow_leadership(self: &Rc<Self>) {
        let leadership = self.tasks.ctx().child_token();
        // That of an earlier call, whose task ends
        self.leadership.replace(leadership.clone()).cancel();
        let metadata = Rc::clone(self);
        self.tasks.spawn(async move {
            tokio::select! {
                biased;
                () = leadership.cancelled() => {}
                () = metadata.provider.leadership_lost() => {
                    warn!(coordinator = metadata.name, "This coordinator no longer leads");
                    leadership.cancel();
                }
            }
        });
    }

    /// Waits until this coordinator, which leads, no longer does, or closes. Its changes fail from then on.
    pub async fn leadership_lost(&self) {
        let leadership = self.leadership.borrow().clone();
        leadership.cancelled().await;
    }

    /// The name of the coordinator that leads, if it is known.
    #[must_use]
    pub fn leader(&self) -> Option<String> {
        self.provider.leader()
    }

    /// Ends: it waits for the store that is under way, and fails the changes that wait for the next one. It
    /// gives up the leadership.
    pub async fn close(&self) {
        self.tasks.close().await;
        self.provider.close().await;
    }

    /// Whether the documents can be changed.
    pub(super) fn check_leadership(&self) -> Result<(), MetadataError> {
        if self.tasks.is_closing() {
            return Err(MetadataError::Closed);
        }
        if self.leadership.borrow().is_cancelled() {
            return Err(MetadataError::LeadershipLost);
        }
        Ok(())
    }

    pub(super) async fn load<D: Document>(&self) -> Result<Versioned<D>, MetadataError> {
        if self.tasks.is_closing() {
            return Err(MetadataError::Closed);
        }
        let _timer = self.load_latency.timer();
        self.provider.load().await
    }

    pub(super) async fn store<D: Document>(
        &self,
        document: &D,
        version: &Version,
    ) -> Result<Version, MetadataError> {
        let _timer = self.store_latency.timer();
        self.provider.store(document, version).await
    }
}
