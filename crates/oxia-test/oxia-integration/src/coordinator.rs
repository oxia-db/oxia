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

use std::cell::{Cell, RefCell};
use std::cmp::Reverse;
use std::future::poll_fn;
use std::task::Poll;
use std::time::{Duration, Instant};

use buffa::{EnumValue, MessageField};
use oxia_backoff::backoff::new_back_off_with_initial_interval;
use oxia_error::{Code, Status};
use oxia_proto::DEFAULT_NAMESPACE;
use oxia_proto::replication::{
    AddFollowerRequest, BecomeLeaderRequest, EntryId, Feature, FollowerFeatures, GetStatusResponse,
    NewTermOptions, NewTermResponse, ServingStatus,
};

use super::calls::{Calls, INSTANCE, RETRY_LIMIT};
use super::cluster::Cluster;

#[cfg(test)]
#[path = "test/coordinator.rs"]
mod tests;

/// The shard of the default namespace that the coordinator drives.
pub const SHARD: i64 = 0;

const QUORUM_FENCING_GRACE_PERIOD: Duration = Duration::from_millis(100);

/// The wait before a new election after one that failed, and the first wait
/// before a follower is fenced again, as Go's coordinator waits.
const ELECTION_RETRY: Duration = Duration::from_secs(1);

/// What Go's coordinator does to the data servers of a [`Cluster`] for one
/// shard, whose ensemble is every server: it elects a leader as
/// `election_default.go` does, and fences and adds the followers that missed
/// the election, as its `fenceNewTermAndAddFollower`.
///
/// Its state, the term and the leader, stays in memory: it doesn't crash.
pub struct Coordinator<'c> {
    cluster: &'c Cluster,
    pub(super) calls: Calls<'c>,
    term: Cell<i64>,
    leader: Cell<Option<usize>>,
    elected: RefCell<Vec<(i64, usize)>>,
    term_features: RefCell<Vec<EnumValue<Feature>>>,
    has_notifications: bool,
}

impl<'c> Coordinator<'c> {
    /// The coordinator of `cluster`, outside its machines.
    #[must_use]
    pub fn new(cluster: &'c Cluster) -> Self {
        Coordinator::of_shard(cluster, SHARD)
    }

    /// The coordinator of `shard`, which has no term yet.
    pub(super) fn of_shard(cluster: &'c Cluster, shard: i64) -> Self {
        Coordinator {
            cluster,
            calls: Calls::new(cluster, shard, INSTANCE),
            term: Cell::new(0),
            leader: Cell::new(None),
            elected: RefCell::default(),
            term_features: RefCell::default(),
            has_notifications: false,
        }
    }

    /// The coordinator of a shard of the default namespace that the real
    /// [coordinators](crate::Coordinators) of the cluster `instance` made, whose members are
    /// every server: it goes on from the `term` and the `leader` that they stored, for a test
    /// that needs an exact order of calls once they are closed.
    #[must_use]
    pub fn taking_over(
        cluster: &'c Cluster,
        instance: &str,
        shard: i64,
        term: i64,
        leader: usize,
    ) -> Self {
        let coordinator = Coordinator {
            calls: Calls::new(cluster, shard, instance),
            ..Coordinator::of_shard(cluster, shard)
        };
        coordinator.record(term, Some(leader));
        coordinator
    }

    /// The same, whose terms have notifications.
    #[must_use]
    pub fn notifications(self) -> Self {
        Coordinator {
            has_notifications: true,
            ..self
        }
    }

    /// Another coordinator, which takes over from this one: it goes on from the
    /// same term and leader, as Go's from those that the last one stored, on
    /// connections of its own.
    #[must_use]
    pub fn successor(&self) -> Self {
        let successor = Coordinator {
            has_notifications: self.has_notifications,
            ..Coordinator::of_shard(self.cluster, self.shard())
        };
        successor.record(self.term(), self.leader());
        successor
    }

    pub(super) fn cluster(&self) -> &'c Cluster {
        self.cluster
    }

    /// Goes on from `leader`, if any, in `term`.
    pub(super) fn record(&self, term: i64, leader: Option<usize>) {
        self.term.set(term);
        self.leader.set(leader);
    }

    /// The shard that it drives.
    pub fn shard(&self) -> i64 {
        self.calls.shard()
    }

    /// The term of the last election.
    pub fn term(&self) -> i64 {
        self.term.get()
    }

    /// The server that the last election that succeeded made the leader.
    pub fn leader(&self) -> Option<usize> {
        self.leader.get()
    }

    /// Each leader that it elected, with its term, in their order.
    pub fn elected(&self) -> Vec<(i64, usize)> {
        self.elected.borrow().clone()
    }

    /// Elects a leader in a new term, as Go's `election.Start`: pins to the
    /// term the features that every server supports, as their last handshakes
    /// tell, fences every server with `NewTerm`, and once a majority is
    /// fenced, makes the one with the highest head entry the leader, with the
    /// others fenced as its followers, and tells every server that runs, until
    /// each has the assignments.
    ///
    /// # Errors
    ///
    /// `Unavailable` when less than a majority is fenced, or the status that
    /// `BecomeLeader` failed with.
    pub async fn elect(&self) -> Result<usize, Status> {
        self.elect_preferring(None).await
    }

    /// Elects as [`elect`](Self::elect) does, and makes server `to` the leader
    /// unless another one has a higher head entry, as Go's transfer of a leader.
    ///
    /// # Errors
    ///
    /// As [`elect`](Self::elect).
    pub async fn transfer(&self, to: usize) -> Result<usize, Status> {
        self.elect_preferring(Some(to)).await
    }

    async fn elect_preferring(&self, preferred: Option<usize>) -> Result<usize, Status> {
        self.leader.set(None);
        let term = self.term.get() + 1;
        self.term.set(term);
        let features = self.calls.negotiate_features().await;
        *self.term_features.borrow_mut() = features;
        let heads = self.fence_quorum(term).await;
        if heads.len() < self.cluster.len() / 2 + 1 {
            let message = format!(
                "quorum not reached: {} of {}",
                heads.len(),
                self.cluster.len()
            );
            return Err(Status::new(Code::Unavailable, message));
        }
        let leader = most_up_to_date(&heads, preferred).expect("checked: a majority");
        let followers = heads.iter().filter(|(i, _)| *i != leader);
        let request = BecomeLeaderRequest {
            follower_commit_offsets: followers
                .filter_map(|(i, response)| {
                    Some((self.cluster.internal_address(*i), response.commit_offset?))
                })
                .collect(),
            ..self.leadership(term, leader, &heads)
        };
        self.calls.call(leader, "BecomeLeader", &request).await?;
        self.leader.set(Some(leader));
        self.elected.borrow_mut().push((term, leader));
        for i in (0..self.cluster.len()).filter(|i| self.cluster.is_running(*i)) {
            self.calls.push_assignments_with_retries(i, leader).await;
        }
        Ok(leader)
    }

    /// Fences server `i` in the current term and adds it to the leader's
    /// followers, as Go's `fenceNewTermAndAddFollower`, unless it follows the
    /// leader already.
    ///
    /// # Errors
    ///
    /// `FailedPrecondition` when no leader is elected, or the status of the
    /// call that failed.
    pub async fn add_follower(&self, i: usize) -> Result<(), Status> {
        let leader = self.leader.get().ok_or_else(no_leader)?;
        let term = self.term.get();
        let following = self
            .status(i)
            .await
            .is_ok_and(|status| status.term == term && status.status == ServingStatus::FOLLOWER);
        if following {
            return Ok(());
        }
        let response = self.fence(i, term).await?;
        let request = AddFollowerRequest {
            namespace: DEFAULT_NAMESPACE.into(),
            shard: self.shard(),
            term,
            follower_name: self.cluster.internal_address(i).into(),
            follower_head_entry_id: MessageField::some(entry(&response)),
            follower_commit_offset: response.commit_offset,
            follower_features: MessageField::some(FollowerFeatures {
                supported: self.calls.supported_features(i),
                ..FollowerFeatures::default()
            }),
            ..AddFollowerRequest::default()
        };
        self.calls.call(leader, "AddFollower", &request).await?;
        Ok(())
    }

    /// Elects a leader as Go's shard controller does: a failed election is
    /// followed by a new one, in a new term, a second later (`electLeader`),
    /// until one elects.
    ///
    /// # Panics
    ///
    /// If none has elected within 10 minutes, with the error of the last one.
    pub async fn elect_with_retries(&self) -> usize {
        let start = Instant::now();
        loop {
            match self.elect().await {
                Ok(leader) => return leader,
                Err(status) if start.elapsed() >= RETRY_LIMIT => {
                    let term = self.term.get();
                    panic!(
                        "no leader within {RETRY_LIMIT:?}, the election of term {term} gave {status}"
                    );
                }
                Err(_) => oxia_rt::sleep(ELECTION_RETRY).await,
            }
        }
    }

    /// Adds server `i` to the leader's followers as Go's election does for a
    /// follower that it couldn't fence (`fencingFailedFollowers`): it retries
    /// with the backoff of `NewBackOffWithInitialInterval(1s)` until the
    /// follower is added, or a new election makes the term stale.
    ///
    /// # Errors
    ///
    /// `FailedPrecondition` when no leader is elected, or when the leader refuses
    /// the server, e.g. as its last entry is of a later term than the last one
    /// that the leader had, and `Aborted` once the term of the leader isn't the
    /// current one: Go stops on `ErrInvalidTerm`, in both cases. After 10 minutes,
    /// the last error, where Go goes on.
    pub async fn add_follower_with_retries(&self, i: usize) -> Result<(), Status> {
        let term = self.term.get();
        let start = Instant::now();
        let mut back_off = new_back_off_with_initial_interval(ELECTION_RETRY);
        loop {
            if self.term.get() != term {
                return Err(Status::new(Code::Aborted, "a new term started"));
            }
            match self.add_follower(i).await {
                Ok(()) => return Ok(()),
                Err(status) if status.code() == Code::FailedPrecondition => return Err(status),
                Err(status) if start.elapsed() >= RETRY_LIMIT => return Err(status),
                Err(_) => {
                    let wait = back_off.next().expect("the backoff never ends");
                    oxia_rt::sleep(wait).await;
                }
            }
        }
    }

    /// Elects a leader with [`elect_with_retries`](Self::elect_with_retries),
    /// then adds every other server as its follower with
    /// [`add_follower_with_retries`](Self::add_follower_with_retries), as Go's
    /// election does for the followers it couldn't fence, and returns the
    /// leader.
    ///
    /// # Panics
    ///
    /// As [`elect_with_retries`](Self::elect_with_retries), and if a follower isn't
    /// added, e.g. as another election of this coordinator started a new term.
    pub async fn elect_and_add_followers(&self) -> usize {
        let leader = self.elect_with_retries().await;
        for i in (0..self.cluster.len()).filter(|i| *i != leader) {
            self.add_follower_with_retries(i)
                .await
                .expect("the server follows, and no other election runs");
        }
        leader
    }

    /// Elects the leader again, in a new term, whatever the logs of the others
    /// hold, as Go's split does for a child, whose members had their entries from
    /// the leader of the parent (`reelectChild`). `BecomeLeader` has no deadline:
    /// a follower that needs a snapshot can take long.
    ///
    /// # Errors
    ///
    /// `FailedPrecondition` when no leader is elected, and those of
    /// [`elect`](Self::elect).
    pub(super) async fn reelect(&self) -> Result<(), Status> {
        let leader = self.leader.get().ok_or_else(no_leader)?;
        // Recorded first: a leader refuses the term that it leads already
        let term = self.term.get() + 1;
        self.term.set(term);
        let features = self.calls.negotiate_features().await;
        *self.term_features.borrow_mut() = features;
        let options = self.term_options();
        let heads = self.calls.fence_ensemble(term, Some(&options)).await?;
        let request = self.leadership(term, leader, &heads);
        let led = self
            .calls
            .call_within(None, leader, "BecomeLeader", &request);
        led.await?;
        self.elected.borrow_mut().push((term, leader));
        Ok(())
    }

    /// Deletes the shard on server `i`, in the current term.
    ///
    /// # Errors
    ///
    /// The status that the call failed with.
    pub async fn delete(&self, i: usize) -> Result<(), Status> {
        self.calls.delete_shard(i, self.term.get()).await
    }

    /// Whether the leader still leads in the current term.
    pub async fn leader_serves(&self) -> bool {
        let Some(leader) = self.leader.get() else {
            return false;
        };
        let status = self.check_status(leader).await;
        status.is_ok_and(|status| self.leads(&status))
    }

    /// Whether `status` is that of a leader in the current term.
    pub(super) fn leads(&self, status: &GetStatusResponse) -> bool {
        status.term == self.term.get() && status.status == ServingStatus::LEADER
    }

    /// The status of server `i` for the shard.
    ///
    /// # Errors
    ///
    /// The status that the call failed with.
    pub async fn status(&self, i: usize) -> Result<GetStatusResponse, Status> {
        self.calls.status(i).await
    }

    /// The status of server `i` for the shard, for the checks of a test, once
    /// its faults are healed.
    ///
    /// # Errors
    ///
    /// The status that the call failed with.
    pub async fn check_status(&self, i: usize) -> Result<GetStatusResponse, Status> {
        self.status(i).await
    }

    async fn fence_quorum(&self, term: i64) -> Vec<(usize, NewTermResponse)> {
        let count = self.cluster.len();
        let majority = count / 2 + 1;
        let mut fences: Vec<_> = (0..count).map(|i| Box::pin(self.fence(i, term))).collect();
        let mut done = vec![false; count];
        let mut heads = Vec::new();
        let mut grace = None;
        poll_fn(|cx| {
            for (i, fence) in fences.iter_mut().enumerate() {
                if !done[i]
                    && let Poll::Ready(fenced) = fence.as_mut().poll(cx)
                {
                    done[i] = true;
                    heads.extend(fenced.ok().map(|head| (i, head)));
                }
            }
            if done.iter().all(|done| *done) {
                return Poll::Ready(());
            }
            if heads.len() >= majority {
                let grace = grace
                    .get_or_insert_with(|| Box::pin(oxia_rt::sleep(QUORUM_FENCING_GRACE_PERIOD)));
                return grace.as_mut().poll(cx);
            }
            Poll::Pending
        })
        .await;
        heads.sort_by_key(|(i, _)| *i);
        heads
    }

    async fn fence(&self, i: usize, term: i64) -> Result<NewTermResponse, Status> {
        let options = Some(self.term_options());
        self.calls.new_term(i, term, options).await
    }

    fn term_options(&self) -> NewTermOptions {
        NewTermOptions {
            features: self.term_features.borrow().clone(),
            enable_notifications: self.has_notifications,
            ..NewTermOptions::default()
        }
    }

    /// What makes server `leader` the leader of `term`, with the others of
    /// `heads`, which are fenced, as its followers.
    fn leadership(
        &self,
        term: i64,
        leader: usize,
        heads: &[(usize, NewTermResponse)],
    ) -> BecomeLeaderRequest {
        let followers = heads.iter().filter(|(i, _)| *i != leader);
        BecomeLeaderRequest {
            namespace: DEFAULT_NAMESPACE.into(),
            shard: self.shard(),
            term,
            replication_factor: u32::try_from(self.cluster.len()).unwrap_or(u32::MAX),
            follower_maps: followers
                .map(|(i, response)| (self.cluster.internal_address(*i), entry(response)))
                .collect(),
            features_supported: self.term_features.borrow().clone(),
            ..BecomeLeaderRequest::default()
        }
    }
}

impl std::fmt::Debug for Coordinator<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Coordinator")
            .field("term", &self.term.get())
            .field("leader", &self.leader.get())
            .finish_non_exhaustive()
    }
}

fn no_leader() -> Status {
    Status::new(Code::FailedPrecondition, "no leader")
}

/// The server of `heads` with the highest head entry: of several, `preferred`,
/// else the first.
pub(super) fn most_up_to_date(
    heads: &[(usize, NewTermResponse)],
    preferred: Option<usize>,
) -> Option<usize> {
    let rank = |(i, response): &(usize, NewTermResponse)| {
        let head = entry(response);
        let is_preferred = Some(*i) == preferred;
        (head.term, head.offset, is_preferred, Reverse(*i))
    };
    heads.iter().max_by_key(|head| rank(head)).map(|(i, _)| *i)
}

fn entry(response: &NewTermResponse) -> EntryId {
    response
        .head_entry_id
        .as_option()
        .cloned()
        .unwrap_or_default()
}
