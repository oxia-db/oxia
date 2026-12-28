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

//! Whether the coordinator leads, and the cluster that it manages while it does.

use std::cell::RefCell;
use std::pin::pin;
use std::rc::Rc;
use std::time::{Duration, Instant};

use oxia_async::CancellationToken;
use oxia_backoff::backoff::new_back_off;
use oxia_coord_ctl::cluster::{Cluster, ClusterPeriods};
use oxia_coord_ctl::rpc::CoordinationProvider;
use oxia_coord_metadata::error::MetadataError;
use oxia_coord_metadata::{Metadata, MetadataProvider};
use oxia_coord_reconciler::Reconciler;
use oxia_error::{CoordinatorLeaderHint, ProtocolError, Status};
use oxia_metrics::{SyncGauge, Unit, new_sync_gauge};
use tracing::{info, warn};

#[cfg(test)]
#[path = "test/leadership.rs"]
mod tests;

/// How long a cluster runs until the wait before the next one is the shortest again: as long as the longest wait.
const STEADY_AFTER: Duration = Duration::from_secs(60);

/// The leadership of the coordinator, over its metadata, and the [`Cluster`], which exists only while the
/// coordinator leads.
pub(crate) struct Leadership<P: MetadataProvider, C: CoordinationProvider> {
    /// The name of the coordinator.
    name: String,
    pub(crate) metadata: Rc<Metadata<P>>,
    new_provider: Box<dyn Fn(String) -> C>,
    /// None unless the coordinator leads.
    cluster: RefCell<Option<Rc<Cluster<P, C>>>>,
    is_leader: SyncGauge,
}

impl<P: MetadataProvider, C: CoordinationProvider> Leadership<P, C> {
    /// That of the coordinator `name`, which doesn't lead yet. `new_provider` makes the provider of the calls to
    /// the data servers of the instance of the id that it is given, each time that the coordinator leads.
    pub(crate) fn new(
        name: &str,
        metadata: Rc<Metadata<P>>,
        new_provider: impl Fn(String) -> C + 'static,
    ) -> Self {
        let is_leader = new_sync_gauge(
            "oxia_coordinator_is_leader",
            "Whether the coordinator holds the leadership of the cluster metadata",
            Unit::NONE,
            &[],
        );
        is_leader.record(0);
        Leadership {
            name: name.to_owned(),
            metadata,
            new_provider: Box::new(new_provider),
            cluster: RefCell::default(),
            is_leader,
        }
    }

    /// Leads whenever it can, until `ctx` ends: it waits for the leadership, starts the cluster, closes it
    /// once the leadership is lost, and waits again. It does the same if someone else stores the status, but leads
    /// again without a wait for the others: the next cluster starts from what is there, and verifies every shard. It
    /// closes the metadata last.
    ///
    /// Go's coordinator ends its process instead, as it loses the leadership or can't read a document: this
    /// one goes on as a standby, and tries again.
    pub(crate) async fn lead(self: Rc<Self>, ctx: CancellationToken) {
        let mut back_off = new_back_off();
        let mut configs = self.metadata.watch_config();
        while !ctx.is_cancelled() {
            let mut leading = pin!(async {
                // One without a configuration can't lead. It would keep the leadership from the standbys, which may
                // have the last good one, for as long as nobody repairs it
                self.metadata.config().await?;
                self.metadata.become_leader().await
            });
            let Some(leads) = ctx.run_until_cancelled(leading.as_mut()).await else {
                // The close ends the wait. A leadership that came all the same is given up with it
                let _ = tokio::join!(leading, self.metadata.close());
                return;
            };
            let status = match leads {
                Ok(()) => self.metadata.status().await,
                Err(error) => Err(error),
            };
            match status {
                Ok(status) => {
                    let started = Instant::now();
                    self.run_cluster(&ctx, status.instance_id.clone()).await;
                    // One that ends again and again, as someone else keeps storing the status, waits longer and longer
                    if started.elapsed() >= STEADY_AFTER {
                        back_off = new_back_off();
                    }
                    let wait = back_off.next().unwrap_or_default();
                    ctx.run_until_cancelled(oxia_rt::sleep(wait)).await;
                }
                // As the coordinator closes: it isn't a failure, and there is nothing to try again
                Err(MetadataError::Closed) => {
                    info!("Stopped leading, as the metadata is closed");
                    break;
                }
                Err(error) => {
                    let wait = back_off.next().unwrap_or_default();
                    warn!(%error, retry_after = ?wait, "Failed to lead the cluster");
                    let pause = async {
                        tokio::select! {
                            biased;
                            // Such as the one that repairs it
                            _ = configs.next() => {}
                            () = oxia_rt::sleep(wait) => {}
                        }
                    };
                    ctx.run_until_cancelled(pause).await;
                }
            }
        }
        self.metadata.close().await;
    }

    /// Manages the cluster `instance_id` for as long as this coordinator leads.
    async fn run_cluster(&self, ctx: &CancellationToken, instance_id: String) {
        let provider = Rc::new((self.new_provider)(instance_id));
        let periods = ClusterPeriods::default();
        let cluster = Cluster::new(
            ctx.child_token(),
            periods,
            Rc::clone(&self.metadata),
            Rc::clone(&provider),
        );
        // Beside its cluster, as Go's `reconciler.New(runtime)`
        let reconciler = Reconciler::new(
            ctx.child_token(),
            Rc::clone(&cluster),
            Rc::clone(&self.metadata),
            periods.retry,
        );
        self.cluster.replace(Some(Rc::clone(&cluster)));
        self.is_leader.record(1);
        // It ends as the metadata closes too, whose context is that of the coordinator
        self.metadata.leadership_lost().await;
        self.is_leader.record(0);
        // No admin call finds it from here on. Nothing of it may run once this coordinator leads again: an
        // election would go on beside that of the next cluster
        self.cluster.take();
        // First, as it changes the cluster
        reconciler.close().await;
        cluster.close().await;
        provider.close();
    }

    /// The cluster that this coordinator leads, as Go's `getRuntime`.
    ///
    /// # Errors
    ///
    /// It doesn't lead. The status has the address of the coordinator that does, if it is known, as Go's
    /// `redirectError`.
    pub(crate) async fn cluster(&self) -> Result<Rc<Cluster<P, C>>, Status> {
        if let Some(cluster) = &*self.cluster.borrow() {
            return Ok(Rc::clone(cluster));
        }
        // Nobody leads, or this one is about to: a call may come back later
        let leader = self.metadata.leader().filter(|leader| *leader != self.name);
        let leader = leader.ok_or(ProtocolError::NotInitialized)?;
        let config = self.metadata.config().await;
        let config = config.map_err(|_| ProtocolError::NotInitialized)?;
        let leader = config
            .coordinator(&leader)
            .ok_or(ProtocolError::NotInitialized)?;
        let error = ProtocolError::NodeIsNotLeader;
        let hint = CoordinatorLeaderHint {
            leader: &leader.public_address,
        };
        Err(hint.status(error, error.to_string()))
    }
}
