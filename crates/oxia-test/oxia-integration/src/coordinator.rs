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
use std::collections::HashMap;
use std::future::poll_fn;
use std::rc::Rc;
use std::task::Poll;
use std::time::Duration;

use buffa::{EnumValue, Message, MessageField};
use bytes::Bytes;
use http::HeaderMap;
use oxia_backoff::backoff::{new_back_off, new_back_off_with_initial_interval};
use oxia_config::DEFAULT_NAMESPACE;
use oxia_dsapi::headers::METADATA_INSTANCE_ID;
use oxia_error::{Code, Status};
use oxia_metrics::grpc::RpcType;
use oxia_proto::io::oxia::proto::v1::{
    NamespaceShardsAssignment, ShardAssignment, ShardAssignments,
};
use oxia_proto::replication::{
    AddFollowerRequest, BecomeLeaderRequest, EntryId, Feature, FollowerFeatures, GetStatusRequest,
    GetStatusResponse, HandshakeRequest, HandshakeResponse, NewTermOptions, NewTermRequest,
    NewTermResponse, ServingStatus,
};
use oxia_rpc::client_pool::ClientPool;

use super::cluster::Cluster;

#[cfg(test)]
#[path = "test/coordinator.rs"]
mod tests;

/// The shard of the default namespace that the coordinator drives.
pub const SHARD: i64 = 0;

const INSTANCE: &str = "simulation";

const RPC_TIMEOUT: Duration = Duration::from_secs(30);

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
    pool: ClientPool,
    term: Cell<i64>,
    leader: Cell<Option<usize>>,
    elected: RefCell<Vec<(i64, usize)>>,
    features: RefCell<HashMap<usize, Vec<EnumValue<Feature>>>>,
    term_features: RefCell<Vec<EnumValue<Feature>>>,
}

impl<'c> Coordinator<'c> {
    /// The coordinator of `cluster`, outside its machines.
    #[must_use]
    pub fn new(cluster: &'c Cluster) -> Self {
        let instance =
            Rc::new(|| HashMap::from([(METADATA_INSTANCE_ID.to_owned(), INSTANCE.to_owned())]));
        let pool = ClientPool::new(cluster.runtime(), None, Some(instance));
        Coordinator {
            cluster,
            pool,
            term: Cell::new(0),
            leader: Cell::new(None),
            elected: RefCell::default(),
            features: RefCell::default(),
            term_features: RefCell::default(),
        }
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
        self.leader.set(None);
        let term = self.term.get() + 1;
        self.term.set(term);
        let features = self.negotiate_features().await;
        *self.term_features.borrow_mut() = features.clone();
        let heads = self.fence_quorum(term).await;
        if heads.len() < self.cluster.len() / 2 + 1 {
            let message = format!(
                "quorum not reached: {} of {}",
                heads.len(),
                self.cluster.len()
            );
            return Err(Status::new(Code::Unavailable, message));
        }
        let head = |response: &NewTermResponse| {
            let head = response
                .head_entry_id
                .as_option()
                .cloned()
                .unwrap_or_default();
            (head.term, head.offset)
        };
        let (leader, _) = heads
            .iter()
            .max_by_key(|(i, response)| (head(response), std::cmp::Reverse(*i)))
            .expect("checked: a majority");
        let leader = *leader;
        let followers = heads.iter().filter(|(i, _)| *i != leader);
        let request = BecomeLeaderRequest {
            namespace: DEFAULT_NAMESPACE.into(),
            shard: SHARD,
            term,
            replication_factor: u32::try_from(self.cluster.len()).unwrap_or(u32::MAX),
            follower_maps: followers
                .clone()
                .map(|(i, response)| (self.cluster.internal_address(*i), entry(response)))
                .collect(),
            follower_commit_offsets: followers
                .filter_map(|(i, response)| {
                    Some((self.cluster.internal_address(*i), response.commit_offset?))
                })
                .collect(),
            features_supported: features,
            ..BecomeLeaderRequest::default()
        };
        self.call(leader, "BecomeLeader", &request).await?;
        self.leader.set(Some(leader));
        self.elected.borrow_mut().push((term, leader));
        for i in (0..self.cluster.len()).filter(|i| self.cluster.is_running(*i)) {
            self.push_assignments_with_retries(i, leader).await;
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
        let Some(leader) = self.leader.get() else {
            return Err(Status::new(Code::FailedPrecondition, "no leader"));
        };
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
            shard: SHARD,
            term,
            follower_name: self.cluster.internal_address(i).into(),
            follower_head_entry_id: MessageField::some(entry(&response)),
            follower_commit_offset: response.commit_offset,
            follower_features: MessageField::some(FollowerFeatures {
                supported: self.features.borrow().get(&i).cloned().unwrap_or_default(),
                ..FollowerFeatures::default()
            }),
            ..AddFollowerRequest::default()
        };
        self.call(leader, "AddFollower", &request).await?;
        Ok(())
    }

    /// Elects a leader as Go's shard controller does: a failed election is
    /// followed by a new one, in a new term, a second later (`electLeader`),
    /// until one elects.
    pub async fn elect_with_retries(&self) -> usize {
        loop {
            match self.elect().await {
                Ok(leader) => return leader,
                Err(_) => self.cluster.runtime().sleep(ELECTION_RETRY).await,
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
    /// `FailedPrecondition` when no leader is elected, and `Aborted` once the
    /// term of the leader isn't the current one, as Go stops on
    /// `ErrInvalidTerm`.
    pub async fn add_follower_with_retries(&self, i: usize) -> Result<(), Status> {
        let term = self.term.get();
        let mut back_off =
            new_back_off_with_initial_interval(self.cluster.runtime(), ELECTION_RETRY);
        loop {
            if self.term.get() != term {
                return Err(Status::new(Code::Aborted, "a new term started"));
            }
            match self.add_follower(i).await {
                Ok(()) => return Ok(()),
                Err(status) if status.code() == Code::FailedPrecondition => return Err(status),
                Err(_) => {
                    let wait = back_off.next().expect("the backoff never ends");
                    self.cluster.runtime().sleep(wait).await;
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
    /// If a new term starts while a follower is added, which only another
    /// election of this coordinator does.
    pub async fn elect_and_add_followers(&self) -> usize {
        let leader = self.elect_with_retries().await;
        for i in (0..self.cluster.len()).filter(|i| *i != leader) {
            self.add_follower_with_retries(i)
                .await
                .expect("no other election runs");
        }
        leader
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
        let request = GetStatusRequest {
            shard: SHARD,
            ..GetStatusRequest::default()
        };
        let response = self.call(i, "GetStatus", &request).await?;
        decode(&response)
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
                let runtime = self.cluster.runtime();
                let grace = grace
                    .get_or_insert_with(|| Box::pin(runtime.sleep(QUORUM_FENCING_GRACE_PERIOD)));
                return grace.as_mut().poll(cx);
            }
            Poll::Pending
        })
        .await;
        heads.sort_by_key(|(i, _)| *i);
        heads
    }

    async fn fence(&self, i: usize, term: i64) -> Result<NewTermResponse, Status> {
        self.handshake(i).await?;
        let request = NewTermRequest {
            namespace: DEFAULT_NAMESPACE.into(),
            shard: SHARD,
            term,
            options: MessageField::some(NewTermOptions {
                features: self.term_features.borrow().clone(),
                ..NewTermOptions::default()
            }),
            ..NewTermRequest::default()
        };
        decode(&self.call(i, "NewTerm", &request).await?)
    }

    /// Binds server `i` to this coordinator, which its internal port needs
    /// before any other call of the coordinator's.
    async fn handshake(&self, i: usize) -> Result<(), Status> {
        let handshake = HandshakeRequest {
            instance_id: INSTANCE.into(),
            ..HandshakeRequest::default()
        };
        let response: HandshakeResponse = decode(&self.call(i, "Handshake", &handshake).await?)?;
        self.features
            .borrow_mut()
            .insert(i, response.features_supported);
        Ok(())
    }

    async fn negotiate_features(&self) -> Vec<EnumValue<Feature>> {
        for i in 0..self.cluster.len() {
            if !self.features.borrow().contains_key(&i) {
                let _ = self.handshake(i).await;
            }
        }
        let features = self.features.borrow();
        let Some(all) = (0..self.cluster.len())
            .map(|i| features.get(&i))
            .collect::<Option<Vec<_>>>()
        else {
            return Vec::new();
        };
        let mut negotiated: Vec<_> = all
            .first()
            .into_iter()
            .flat_map(|supported| supported.iter())
            .filter(|feature| all.iter().all(|supported| supported.contains(feature)))
            .copied()
            .collect();
        negotiated.sort_by_key(EnumValue::to_i32);
        negotiated.dedup();
        negotiated
    }

    /// Pushes the assignments of `leader` to server `i` until one push goes
    /// through, as Go's `sendAssignmentsDispatchWithRetries` does, with the
    /// backoff of `NewBackOff`: a server refuses every client until it has its
    /// assignments. Each attempt binds the server first, as Go pushes only to
    /// a server that its health checks, which bind it, find available
    /// (`openAssignmentsStream`).
    async fn push_assignments_with_retries(&self, i: usize, leader: usize) {
        let mut back_off = new_back_off(self.cluster.runtime());
        while self.handshake(i).await.is_err() || self.push_assignments(i, leader).await.is_err() {
            let wait = back_off.next().expect("the backoff never ends");
            self.cluster.runtime().sleep(wait).await;
        }
    }

    async fn push_assignments(&self, i: usize, leader: usize) -> Result<(), Status> {
        let assignment = ShardAssignment {
            shard: SHARD,
            leader: self.cluster.public_address(leader).into_bytes(),
            ..ShardAssignment::default()
        };
        let namespace = NamespaceShardsAssignment {
            assignments: vec![assignment],
            ..NamespaceShardsAssignment::default()
        };
        let assignments = ShardAssignments {
            namespaces: [(DEFAULT_NAMESPACE.to_owned(), namespace)]
                .into_iter()
                .collect(),
            allowed_authorities: (0..self.cluster.len())
                .map(|i| self.cluster.public_address(i).into_bytes())
                .collect(),
            ..ShardAssignments::default()
        };
        let connection = self
            .pool
            .replication_rpc(&self.cluster.internal_address(i))?;
        let method = "/replication.OxiaCoordination/PushShardAssignments";
        let stream = connection
            .new_stream(
                method,
                RpcType::ClientStream,
                HeaderMap::new(),
                Some(RPC_TIMEOUT),
            )
            .await?;
        stream.send_msg(assignments.encode_to_bytes()).await?;
        stream.close_send();
        while stream.recv_msg().await?.is_some() {}
        Ok(())
    }

    async fn call(&self, i: usize, method: &str, request: &impl Message) -> Result<Bytes, Status> {
        let connection = self
            .pool
            .replication_rpc(&self.cluster.internal_address(i))?;
        let method = format!("/replication.OxiaCoordination/{method}");
        let request = request.encode_to_bytes();
        let timeout = Some(RPC_TIMEOUT);
        connection
            .invoke(&method, request, HeaderMap::new(), timeout)
            .await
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

fn entry(response: &NewTermResponse) -> EntryId {
    response
        .head_entry_id
        .as_option()
        .cloned()
        .unwrap_or_default()
}

fn decode<M: Message + Default>(bytes: &[u8]) -> Result<M, Status> {
    M::decode_from_slice(bytes).map_err(|error| Status::new(Code::Internal, error.to_string()))
}
