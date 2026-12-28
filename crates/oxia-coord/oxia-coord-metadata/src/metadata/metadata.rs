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

//! The configuration, and the leadership of the coordinator.

use std::cell::RefCell;
use std::rc::Rc;

use oxia_async::{CancellationToken, Tasks};
use oxia_metrics::{LatencyHistogram, new_latency_histogram};
use tokio::sync::Mutex;
use tracing::{info, warn};

use super::config::Config;
use crate::error::MetadataError;
use crate::{Document, MetadataProvider, Versioned};

#[cfg(test)]
#[path = "../test/metadata/metadata.rs"]
mod tests;

/// The cluster configuration, on the provider that keeps it, as Go's `Metadata`.
///
/// A read gives a snapshot, [`config`](Self::config), which a change replaces and never modifies. It is
/// loaded when there is none.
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

    pub(super) config: RefCell<Config>,
    /// The turn of those that load the configuration: what one read before never replaces what another read
    /// after it.
    pub(super) config_turn: Mutex<()>,

    load_latency: LatencyHistogram,
}

impl<P: MetadataProvider> Metadata<P> {
    /// The configuration that `provider` keeps, for the coordinator `name`, which doesn't lead yet. It follows
    /// its changes from here on.
    #[must_use]
    pub fn new(ctx: CancellationToken, provider: P, name: &str) -> Rc<Self> {
        let leadership = ctx.child_token();
        leadership.cancel();
        let metadata = Rc::new(Metadata {
            name: name.to_owned(),
            provider,
            tasks: Tasks::new(ctx),
            leadership: RefCell::new(leadership),
            config: RefCell::default(),
            config_turn: Mutex::new(()),
            load_latency: new_latency_histogram(
                "oxia_coordinator_metadata_get_latency",
                "Latency for reading coordinator metadata",
                &[],
            ),
        });
        metadata.tasks.spawn(Rc::clone(&metadata).follow_config());
        metadata
    }

    /// Waits until this coordinator leads, with the configuration as the leader before it left it, as Go's
    /// `WaitToBecomeLeader`. One that isn't valid leaves the last one that could be read.
    ///
    /// # Errors
    ///
    /// The configuration can't be loaded. The coordinator may keep the leadership then: it can call this
    /// again, or close.
    pub async fn become_leader(self: &Rc<Self>) -> Result<(), MetadataError> {
        info!(coordinator = self.name, "Waiting to become leader");
        self.provider.become_leader().await?;
        info!(coordinator = self.name, "This coordinator is now leader");
        self.follow_leadership();

        // The leader before it may have changed it since it was loaded
        if let Err(error) = self.reload_config().await {
            let last = self.config.borrow().version();
            if last.is_none() || !matches!(error, MetadataError::DocumentInvalid { .. }) {
                return Err(error);
            }
            warn!(%error, "Leading with the last configuration that could be read");
        }
        Ok(())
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

    /// Waits until this coordinator, which leads, no longer does, or closes. It can
    /// [lead](Self::become_leader) again.
    pub async fn leadership_lost(&self) {
        let leadership = self.leadership.borrow().clone();
        leadership.cancelled().await;
    }

    /// The name of the coordinator that leads, if it is known.
    #[must_use]
    pub fn leader(&self) -> Option<String> {
        self.provider.leader()
    }

    /// Ends, and gives up the leadership.
    pub async fn close(&self) {
        self.tasks.close().await;
        self.provider.close().await;
    }

    pub(super) async fn load<D: Document>(&self) -> Result<Versioned<D>, MetadataError> {
        if self.tasks.is_closing() {
            return Err(MetadataError::Closed);
        }
        let _timer = self.load_latency.timer();
        self.provider.load().await
    }
}
