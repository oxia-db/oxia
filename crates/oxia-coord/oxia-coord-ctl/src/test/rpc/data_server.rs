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

//! A data server that a test scripts: what it answers, and what it was asked.

use std::cell::{Cell, RefCell};
use std::time::Duration;

use buffa::{EnumValue, Enumeration};
use oxia_async::CancellationToken;
use oxia_error::{ProtocolError, Status};
use oxia_proto::replication::{
    AddFollowerRequest, AddFollowerResponse, BecomeLeaderRequest, BecomeLeaderResponse,
    DeleteShardRequest, DeleteShardResponse, EntryId, Feature, FreezeShardRequest,
    FreezeShardResponse, GetStatusRequest, GetStatusResponse, HandshakeRequest, HandshakeResponse,
    HandshakeStatus, NewTermRequest, NewTermResponse, RemoveObserverRequest,
    RemoveObserverResponse, ServingStatus,
};

use super::assignments::FakeAssignments;
use super::health::FakeHealth;
use super::queue::Queue;

/// How long a test waits for a request.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a call waits for its answer, before it fails as one whose server is too slow: a test that
/// leaves a call without an answer goes on.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(3);

/// The calls of one method to a data server: its requests, which the test takes, and the answers that
/// the test gives, before a request or after it. Both are in their order.
pub struct FakeCalls<Req, Res> {
    method: &'static str,
    shard_and_term: fn(&Req) -> (i64, i64),
    requests: Queue<Req>,
    answers: Queue<Result<Res, Status>>,
}

impl<Req: Clone, Res> FakeCalls<Req, Res> {
    fn new(method: &'static str, shard_and_term: fn(&Req) -> (i64, i64)) -> Self {
        FakeCalls {
            method,
            shard_and_term,
            requests: Queue::new(),
            answers: Queue::new(),
        }
    }

    /// Answers the call that has waited the longest, else the next one.
    pub fn answer(&self, answer: Result<Res, Status>) {
        self.answers.push(answer);
    }

    /// The next request, for which it waits 10 s at most.
    pub async fn request(&self) -> Req {
        let request = oxia_rt::timeout(REQUEST_TIMEOUT, self.requests.next()).await;
        request.unwrap_or_else(|_| panic!("no request of {} came", self.method))
    }

    /// The next request, as [`request`](Self::request), which is for `shard` in `term`: 0 for
    /// `GetStatus`, which names none.
    pub async fn expect(&self, shard: i64, term: i64) -> Req {
        let request = self.request().await;
        let named = (self.shard_and_term)(&request);
        assert_eq!(
            named,
            (shard, term),
            "the shard and the term of {}",
            self.method
        );
        request
    }

    /// The requests that came and that the test hasn't taken, without a wait for more.
    pub fn take_requests(&self) -> Vec<Req> {
        self.requests.take()
    }

    /// The answer to the call that came first, once there is one.
    pub(super) async fn take_answer(&self) -> Result<Res, Status> {
        let answer = oxia_rt::timeout(ANSWER_TIMEOUT, self.answers.next()).await;
        answer.unwrap_or_else(|_| Err(Status::deadline_exceeded("the test gave no answer")))
    }

    /// The answer that there is already, or a default one.
    pub(super) fn take_ready_answer(&self) -> Result<Res, Status>
    where
        Res: Default,
    {
        let answer = self.answers.try_next();
        answer.unwrap_or_else(|| Ok(Res::default()))
    }
}

/// A data server that a test scripts, as Go's `PerNodeChannels`. It is healthy, takes the handshake and
/// the assignments, and answers the other calls as the test says.
pub struct FakeDataServer {
    pub new_term: FakeCalls<NewTermRequest, NewTermResponse>,
    pub become_leader: FakeCalls<BecomeLeaderRequest, BecomeLeaderResponse>,
    pub add_follower: FakeCalls<AddFollowerRequest, AddFollowerResponse>,
    pub get_status: FakeCalls<GetStatusRequest, GetStatusResponse>,
    pub delete_shard: FakeCalls<DeleteShardRequest, DeleteShardResponse>,
    pub remove_observer: FakeCalls<RemoveObserverRequest, RemoveObserverResponse>,
    /// They need no answer: one that has none succeeds, at the head offset 0.
    pub freeze_shard: FakeCalls<FreezeShardRequest, FreezeShardResponse>,
    pub assignments: FakeAssignments,
    pub health: FakeHealth,
    /// What the calls for a shard, and the opening of the stream of the assignments, fail with.
    failure: RefCell<Option<Status>>,
    hangs: Cell<bool>,
    calls: RefCell<Vec<String>>,
    enabled_features: RefCell<Vec<Feature>>,
    handshake: RefCell<Result<HandshakeResponse, Status>>,
    /// The instance ids of the handshakes that came.
    handshakes: RefCell<Vec<Vec<u8>>>,
    /// Cancelled while the handshakes are let through.
    handshakes_released: RefCell<CancellationToken>,
}

impl FakeDataServer {
    pub(super) fn new() -> Self {
        let released = CancellationToken::new();
        released.cancel();
        let server = FakeDataServer {
            new_term: FakeCalls::new("NewTerm", |r| (r.shard, r.term)),
            become_leader: FakeCalls::new("BecomeLeader", |r| (r.shard, r.term)),
            add_follower: FakeCalls::new("AddFollower", |r| (r.shard, r.term)),
            get_status: FakeCalls::new("GetStatus", |r| (r.shard, 0)),
            delete_shard: FakeCalls::new("DeleteShard", |r| (r.shard, r.term)),
            remove_observer: FakeCalls::new("RemoveObserver", |r| (r.shard, r.term)),
            freeze_shard: FakeCalls::new("FreezeShard", |r| (r.shard, r.term)),
            assignments: FakeAssignments::new(),
            health: FakeHealth::new(),
            failure: RefCell::default(),
            hangs: Cell::default(),
            calls: RefCell::default(),
            enabled_features: RefCell::default(),
            handshake: RefCell::new(Ok(HandshakeResponse::default())),
            handshakes: RefCell::default(),
            handshakes_released: RefCell::new(released),
        };
        // Those of the current version
        let features = Feature::values().iter().copied();
        let features: Vec<_> = features
            .filter(|feature| *feature != Feature::FEATURE_UNKNOWN)
            .collect();
        server.set_features(&features);
        server
    }

    /// Fails every call for a shard with `status`, and those that open the stream of the assignments,
    /// until the server [recovers](Self::recover), as Go's `FailNode`. The handshakes and the checks of
    /// the health go on.
    pub fn fail(&self, status: Status) {
        *self.failure.borrow_mut() = Some(status);
    }

    /// Leaves every call that comes without an answer, the checks of the health too, as a pod that is
    /// gone does, until the server [recovers](Self::recover).
    pub fn hang(&self) {
        self.hangs.set(true);
    }

    /// Answers the next calls again, as Go's `RecoverNode`.
    pub fn recover(&self) {
        *self.failure.borrow_mut() = None;
        self.hangs.set(false);
    }

    /// The calls for a shard, in the order in which they came, such as `NewTerm shard=1 term=5`.
    pub fn calls(&self) -> Vec<String> {
        self.calls.borrow().clone()
    }

    /// Answers the handshakes with success, and `features` as those that the server supports, as Go's
    /// `SetNodeFeatures`: those of an older version, or of a newer one.
    pub fn set_features(&self, features: &[Feature]) {
        self.set_handshake(Ok(HandshakeResponse {
            status: HandshakeStatus::HANDSHAKE_STATUS_ALREADY_BOUND.into(),
            features_supported: features.iter().copied().map(EnumValue::from).collect(),
            ..Default::default()
        }));
    }

    /// Answers the handshakes with `answer`.
    pub fn set_handshake(&self, answer: Result<HandshakeResponse, Status>) {
        *self.handshake.borrow_mut() = answer;
    }

    /// How many handshakes came.
    pub fn handshakes(&self) -> usize {
        self.handshakes.borrow().len()
    }

    /// The instance ids that the handshakes gave.
    pub fn instance_ids(&self) -> Vec<Vec<u8>> {
        self.handshakes.borrow().clone()
    }

    /// Holds the handshakes that come next, until they are [released](Self::release_handshakes).
    pub fn block_handshakes(&self) {
        *self.handshakes_released.borrow_mut() = CancellationToken::new();
    }

    /// Lets the handshakes go on.
    pub fn release_handshakes(&self) {
        self.handshakes_released.borrow().cancel();
    }

    /// The features that are enabled in the databases of the server, as Go's `SetEnabledFeatures`: it
    /// refuses to lead a shard whose members don't all support them, and a follower that doesn't.
    pub fn set_enabled_features(&self, features: &[Feature]) {
        *self.enabled_features.borrow_mut() = features.to_vec();
    }

    /// Refuses `supported` if it lacks a feature that is enabled.
    pub(super) fn check_features(&self, supported: &[EnumValue<Feature>]) -> Result<(), Status> {
        let enabled = self.enabled_features.borrow();
        if enabled.iter().all(|f| supported.contains(&(*f).into())) {
            return Ok(());
        }
        Err(ProtocolError::UnsupportedFeatures.into())
    }

    /// Notes `request`, which is one of `calls`, and fails it as every one if the server
    /// [fails](Self::fail).
    pub(super) async fn take_request<Req: Clone, Res>(
        &self,
        calls: &FakeCalls<Req, Res>,
        request: &Req,
    ) -> Result<(), Status> {
        let (shard, term) = (calls.shard_and_term)(request);
        let call = format!("{} shard={shard} term={term}", calls.method);
        self.calls.borrow_mut().push(call);
        calls.requests.push(request.clone());
        self.hang_if_told().await;
        self.failure().map_or(Ok(()), Err)
    }

    /// What the calls for a shard fail with, if they do.
    pub(super) fn failure(&self) -> Option<Status> {
        self.failure.borrow().clone()
    }

    /// Answers a handshake, as it was set as the handshake came.
    pub(super) async fn take_handshake(
        &self,
        request: &HandshakeRequest,
    ) -> Result<HandshakeResponse, Status> {
        let instance_id = request.instance_id.clone();
        self.handshakes.borrow_mut().push(instance_id);
        self.hang_if_told().await;
        let answer = self.handshake.borrow().clone();
        let released = self.handshakes_released.borrow().clone();
        released.cancelled().await;
        answer
    }

    /// Never returns if the server [hangs](Self::hang).
    pub(super) async fn hang_if_told(&self) {
        if self.hangs.get() {
            std::future::pending().await
        }
    }
}

/// The answer to `NewTerm` of a server whose log ends with the entry `offset` of `term`.
pub fn new_term_response(term: i64, offset: i64) -> NewTermResponse {
    NewTermResponse {
        head_entry_id: EntryId {
            term,
            offset,
            ..Default::default()
        }
        .into(),
        ..Default::default()
    }
}

/// The answer to `GetStatus` of a server that is `status` in `term`.
pub fn get_status_response(
    term: i64,
    status: ServingStatus,
    head_offset: i64,
    commit_offset: i64,
) -> GetStatusResponse {
    GetStatusResponse {
        term,
        status: status.into(),
        head_offset,
        commit_offset,
        ..Default::default()
    }
}
