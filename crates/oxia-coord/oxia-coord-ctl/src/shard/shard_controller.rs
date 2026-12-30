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

//! The controller: how it starts and ends, the turns of its changes, and the notices of its owner.

use std::cell::{Cell, RefCell};
use std::collections::BTreeSet;
use std::fmt;
use std::rc::Rc;
use std::time::Duration;

use oxia_async::{CancellationToken, Tasks};
use oxia_coord_metadata::error::MetadataError;
use oxia_coord_metadata::{Metadata, MetadataProvider};
use oxia_proto::io::oxia::proto::v1::{DataServerIdentity, ShardMetadata, ShardStatus};
use oxia_proto::replication::{GetStatusRequest, GetStatusResponse, ServingStatus};
use tokio::sync::{Mutex, MutexGuard};
use tracing::{info, warn};

use super::ShardOwner;
use super::election::{ElectedTerm, registered};
use super::ensemble::is_same;
use super::metrics::ShardMetrics;
use crate::error::CtlError;
use crate::feature::Features;
use crate::rpc::CoordinationProvider;

#[cfg(test)]
#[path = "../test/shard/shard_controller.rs"]
mod tests;

/// How long a [`ShardController`] waits.
#[derive(Clone, Copy, Debug)]
pub struct ShardPeriods {
    /// Between two rounds of the periodic tasks, give or take a quarter, so that the shards don't all wake
    /// up at once.
    pub periodic_tasks: Duration,
    /// Before it tries again what failed: an election, a deletion, a read or a change of the status. A
    /// member that missed an election is tried again after it at first, then less and less often.
    pub retry: Duration,
    /// For the status of a member. The pod of a data server that is gone neither refuses nor answers the
    /// connection, and a coordinator that takes over asks every shard for it before it elects.
    pub status_timeout: Duration,
    /// Between the first two looks at how far a follower has caught up, then longer and longer.
    pub catch_up: Duration,
    /// For the members that haven't answered yet once an election has fenced a quorum.
    pub fence_grace: Duration,
    /// For a split to pass the point of no return, or it is given up, as Go's `DefaultSplitTimeout`. A
    /// coordinator that takes over starts the count again.
    pub split: Duration,
    /// For the children of a split to catch up with what their parent has at one moment, and while it is
    /// frozen, as Go's `DefaultCatchUpRoundTimeout`.
    pub split_round: Duration,
}

impl Default for ShardPeriods {
    fn default() -> Self {
        ShardPeriods {
            periodic_tasks: Duration::from_secs(60),
            retry: Duration::from_secs(1),
            status_timeout: Duration::from_secs(3),
            catch_up: Duration::from_millis(100),
            fence_grace: Duration::from_millis(100),
            split: Duration::from_secs(5 * 60),
            split_round: Duration::from_secs(10),
        }
    }
}

/// The controller of one shard, as Go's `shard.Controller`: every change of the shard goes through it.
///
/// It ends by its [`close`](Self::close), and not as its last handle is dropped. The owner closes it once
/// the shard is deleted, or once this coordinator doesn't lead any more.
pub struct ShardController<P: MetadataProvider, C> {
    pub(super) namespace: String,
    pub(super) shard: i64,
    pub(super) periods: ShardPeriods,
    pub(super) metadata: Rc<Metadata<P>>,
    pub(super) provider: Rc<C>,
    pub(super) owner: Rc<dyn ShardOwner>,
    pub(super) metrics: ShardMetrics,
    /// The changes, and the workers that aren't those of a term or of a split.
    pub(super) tasks: Tasks,
    turn: Mutex<Turn>,
    /// Held while the leader is asked whether it leads the shard: one question at a time.
    pub(super) question: Mutex<()>,
    /// The data servers whose features were discovered since a task last looked at them.
    pub(super) discovered: RefCell<BTreeSet<String>>,
    pub(super) is_deleting: Cell<bool>,
    /// The last term in which this controller began to empty the members of the children of its split.
    pub(super) bootstrap_term: Cell<Option<i64>>,
}

/// What the changes of a shard leave for the next ones, beside what is stored. One at a time has it.
#[derive(Debug, Default)]
pub(super) struct Turn {
    /// The term of the last leader that this controller elected, unless an election has failed since.
    pub(super) term: Option<ElectedTerm>,
    /// Whether an election failed, which a worker tries again.
    pub(super) is_election_due: bool,
    /// How many leaders in a row were chosen and didn't get to lead. An election that chose none doesn't count.
    pub(super) failed_leaders: usize,
    /// The features that the elections that failed found enabled on the shard, which the next one pins.
    pub(super) required_features: Features,
    /// Whether the members may support features that the term doesn't pin.
    pub(super) is_features_check_due: bool,
    /// The worker of the last split, which may have ended.
    pub(super) split: Option<Tasks>,
}

impl Turn {
    /// Ends the workers of the term and of the split, and waits until they have.
    pub(super) async fn end_workers(&mut self) {
        if let Some(split) = self.split.take() {
            split.close().await;
        }
        if let Some(term) = self.term.take() {
            term.close().await;
        }
    }
}

impl<P: MetadataProvider, C> fmt::Debug for ShardController<P, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShardController")
            .field("namespace", &self.namespace)
            .field("shard", &self.shard)
            .finish_non_exhaustive()
    }
}

impl<P: MetadataProvider, C: CoordinationProvider> ShardController<P, C> {
    /// The controller of `shard`, which `metadata` has in `namespace`. It elects a leader if the shard needs
    /// one, and goes on with the split of the shard, or with its deletion.
    #[must_use]
    pub fn new(
        ctx: CancellationToken,
        periods: ShardPeriods,
        metadata: Rc<Metadata<P>>,
        provider: Rc<C>,
        owner: Rc<dyn ShardOwner>,
        namespace: &str,
        shard: i64,
    ) -> Rc<Self> {
        let controller = Rc::new(ShardController {
            namespace: namespace.to_owned(),
            shard,
            periods,
            metadata,
            provider,
            owner,
            metrics: ShardMetrics::new(namespace, shard),
            tasks: Tasks::new(ctx),
            turn: Mutex::default(),
            question: Mutex::default(),
            discovered: RefCell::default(),
            is_deleting: Cell::default(),
            bootstrap_term: Cell::default(),
        });
        controller.tasks.spawn(Rc::clone(&controller).start());
        let periodic_tasks = Rc::clone(&controller).run_periodic_tasks();
        controller.tasks.spawn(periodic_tasks);
        controller
    }

    /// Ends the changes and the workers, and waits until nothing of the shard runs. A change that waits for
    /// a data server is given up, as if the coordinator had died there: the next controller of the shard
    /// starts from what is stored.
    pub async fn close(&self) {
        self.tasks.close().await;
        // Their contexts have ended with that of the tasks. No change comes after this one
        let mut turn = self.turn.lock().await;
        turn.end_workers().await;
    }

    /// `data_server` became unavailable: another leader is elected if it leads the shard, as Go's
    /// `BecameUnavailable`.
    pub fn data_server_failed(self: &Rc<Self>, data_server: &str) {
        let (controller, data_server) = (Rc::clone(self), data_server.to_owned());
        self.tasks.spawn(async move {
            let Some((mut turn, shard)) = controller.next_turn().await else {
                return;
            };
            // Another change may have elected one meanwhile
            if shard.leader.name_or_default() == data_server {
                info!(
                    shard = controller.shard,
                    leader = data_server,
                    "The leader of the shard failed"
                );
                // It logs its error, and tries again
                let _ = controller.elect(&mut turn, None, None).await;
            }
        });
    }

    /// The configuration changed: a leader is elected if a member has other addresses since, so that the
    /// members and the clients get them, as Go's `Refresh`.
    pub fn refresh(self: &Rc<Self>) {
        let controller = Rc::clone(self);
        self.tasks.spawn(async move {
            let Some((mut turn, shard)) = controller.next_turn().await else {
                return;
            };
            let metadata = &controller.metadata;
            // Both were read before this coordinator led. An older configuration has nothing to correct
            if metadata.is_config_current()
                && let (Ok(config), Ok(status)) = (metadata.config().await, metadata.status().await)
                && shard.ensemble.iter().any(|member| {
                    let registered = registered(member, &config, &status);
                    registered.public != member.public || registered.internal != member.internal
                })
            {
                info!(
                    shard = controller.shard,
                    "The address of a member changed, starting an election"
                );
                let _ = controller.elect(&mut turn, None, None).await;
            }
        });
    }

    /// Takes the shard from what a coordinator left, as the start of Go's `run`.
    async fn start(self: Rc<Self>) {
        let Some((mut turn, shard)) = self.next_turn().await else {
            return;
        };
        info!(
            namespace = self.namespace,
            shard = self.shard,
            term = shard.term,
            leader = shard.leader.name_or_default(),
            status = ?shard.status,
            "Started the controller of the shard"
        );
        self.metrics.term.record(shard.term);
        if shard.status_or_default() == ShardStatus::Deleting {
            self.delete();
            return;
        }
        if shard.is_split_child() {
            info!(
                shard = self.shard,
                parent = shard.split.parent_shard_id,
                "The shard is a child of a split, which its parent's controller drives"
            );
            return;
        }
        // Only an election finishes a change of the ensemble, or tells that the members have caught up: what
        // the one of the last coordinator knew of it is lost
        let is_settled = shard.leader.is_set()
            && shard.status_or_default() == ShardStatus::SteadyState
            && !shard.ensemble_change.is_set()
            && shard.ensemble_caught_up;
        // A notice of the owner may have had its turn first, and elected a leader
        if turn.term.is_none() {
            if is_settled && self.verify_ensemble(&shard).await {
                // The addresses may have changed while no coordinator led
                self.refresh();
            } else {
                let _ = self.elect(&mut turn, None, None).await;
            }
        }
        if shard.split.is_set() {
            self.start_split(&mut turn);
        }
    }

    /// Whether every member serves `shard` as it is stored, as Go's `verifyCurrentEnsemble`.
    async fn verify_ensemble(&self, shard: &ShardMetadata) -> bool {
        for member in &shard.ensemble {
            let expected = if is_same(member, &shard.leader) {
                ServingStatus::LEADER
            } else {
                ServingStatus::FOLLOWER
            };
            match self.member_status(member).await {
                Ok(status) if status.status == expected && status.term == shard.term => {}
                Ok(status) => {
                    warn!(
                        shard = self.shard,
                        data_server = member.name_or_default(),
                        status = ?status.status,
                        ?expected,
                        term = status.term,
                        expected_term = shard.term,
                        "A member doesn't serve the shard as it is stored, starting an election"
                    );
                    return false;
                }
                Err(error) => {
                    warn!(
                        shard = self.shard,
                        data_server = member.name_or_default(),
                        %error,
                        "Failed to verify the status of a member, starting an election"
                    );
                    return false;
                }
            }
        }
        info!(
            shard = self.shard,
            leader = shard.leader.name_or_default(),
            "The members serve the shard as it is stored, no election is needed"
        );
        true
    }

    /// The status of the shard on one of its members.
    pub(super) async fn member_status(
        &self,
        member: &DataServerIdentity,
    ) -> Result<GetStatusResponse, CtlError> {
        let request = GetStatusRequest {
            shard: self.shard,
            ..Default::default()
        };
        let status = self.provider.get_status(member, &request);
        let status = oxia_rt::timeout(self.periods.status_timeout, status);
        let status = self.tasks.ctx().run_until_cancelled(status).await;
        status
            .ok_or(CtlError::ShardClosed)?
            .unwrap_or(Err(CtlError::DeadlineExceeded))
    }

    /// What wakes up now and then, as Go's `handlePeriodicTasks`.
    async fn run_periodic_tasks(self: Rc<Self>) {
        // Without a random number, the shards wake up together, no more
        let random = getrandom::u32().unwrap_or_default();
        let interval = jitter(self.periods.periodic_tasks, random);
        while self.pause(interval).await.is_some() {
            self.delete_removed_copies().await;
            if let Some((mut turn, shard)) = self.next_turn().await {
                self.check_term_features(&mut turn, &shard).await;
            }
        }
    }

    /// Waits until the changes that came before have ended. The caller then changes the shard, for as long as
    /// it holds what this returns.
    ///
    /// # Errors
    ///
    /// The controller closes.
    pub(super) async fn turn(&self) -> Result<MutexGuard<'_, Turn>, CtlError> {
        let ctx = self.tasks.ctx();
        let turn = ctx.run_until_cancelled(self.turn.lock()).await;
        // It can come at the same time as the close
        let turn = turn.filter(|_| !ctx.is_cancelled());
        turn.ok_or(CtlError::ShardClosed)
    }

    /// The turn of a change that nobody waits for, with the shard as it is stored by then: it waits for as
    /// long as the status can't be read. `None` if there is nothing left to change, as the shard is deleted, or
    /// the controller closes.
    pub(super) async fn next_turn(&self) -> Option<(MutexGuard<'_, Turn>, ShardMetadata)> {
        loop {
            let turn = self.turn().await.ok()?;
            match self.stored(self.shard).await {
                Ok(shard) => return Some((turn, shard?)),
                Err(error) => {
                    warn!(shard = self.shard, %error, "Failed to read the status of the shard, retrying later");
                }
            }
            drop(turn);
            self.pause(self.periods.retry).await?;
        }
    }

    /// The shard `id` of the namespace as it is stored, or `None` if there is none.
    pub(super) async fn stored(&self, id: i64) -> Result<Option<ShardMetadata>, MetadataError> {
        let status = self.metadata.status().await?;
        let namespace = status.namespaces.get(&self.namespace);
        Ok(namespace.and_then(|namespace| namespace.shards.get(&id).cloned()))
    }

    /// Waits for `duration`. `None` if the controller closes meanwhile.
    pub(super) async fn pause(&self, duration: Duration) -> Option<()> {
        let pause = oxia_rt::sleep(duration);
        self.tasks.ctx().run_until_cancelled(pause).await
    }
}

/// `interval`, give or take a quarter of it, as Go's `Jitter`: `random` picks how much.
fn jitter(interval: Duration, random: u32) -> Duration {
    interval * 3 / 4 + (interval / 2).mul_f64(f64::from(random) / f64::from(u32::MAX))
}
