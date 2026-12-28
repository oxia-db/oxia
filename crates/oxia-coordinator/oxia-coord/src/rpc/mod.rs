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

//! The calls of the coordinator to the data servers, as `oxiad/coordinator/rpc` is in Go. It makes
//! them with a [`CoordinationProvider`], which is the [`GrpcCoordinationProvider`] outside of the tests.
//!
//! What a call fails with tells apart what its caller treats apart: a server that is slow
//! ([`DeadlineExceeded`](CoordinatorError::DeadlineExceeded)), one that is gone
//! ([`DataServerUnavailable`](CoordinatorError::DataServerUnavailable)), one that refuses
//! ([`CallRefused`](CoordinatorError::CallRefused)), and a call that says nothing of its server
//! ([`CallCancelled`](CoordinatorError::CallCancelled)).

mod provider;

use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::io::oxia::proto::v1::{DataServerIdentity, ShardAssignments};
use oxia_proto::replication::{
    AddFollowerRequest, AddFollowerResponse, BecomeLeaderRequest, BecomeLeaderResponse,
    DeleteShardRequest, DeleteShardResponse, FreezeShardRequest, FreezeShardResponse,
    GetStatusRequest, GetStatusResponse, HandshakeRequest, HandshakeResponse, NewTermRequest,
    NewTermResponse, RemoveObserverRequest, RemoveObserverResponse,
};

pub use self::provider::{GrpcAssignmentsStream, GrpcCoordinationProvider, GrpcHealthWatch};

use crate::error::CoordinatorError;

/// The calls of the coordinator to the data servers, as Go's `ControllerRPCProvider`, each to the
/// internal address of its server.
///
/// A call lasts 30 s at most, but for [`become_leader`](Self::become_leader) and the two streams. Its
/// caller gives up sooner by dropping it, which cancels it.
#[allow(
    async_fn_in_trait,
    reason = "a provider stays on the thread of its coordinator: its futures are not sent"
)]
pub trait CoordinationProvider: 'static {
    /// The stream of `PushShardAssignments`.
    type Assignments: AssignmentsStream;
    /// The stream of the health of a server.
    type Health: HealthWatch;

    /// Opens the stream that sends the assignments of the shards to `server`. The server may refuse it
    /// later, as one that isn't bound to this coordinator yet does: the stream then
    /// [ends](AssignmentsStream::ended).
    async fn push_shard_assignments(
        &self,
        server: &DataServerIdentity,
    ) -> Result<Self::Assignments, CoordinatorError>;

    /// Fences the replica of a shard on `server` at the term of `request`: the server refuses the
    /// requests of the older terms, and returns the head entry of its log, by which the election picks
    /// the leader.
    async fn new_term(
        &self,
        server: &DataServerIdentity,
        request: &NewTermRequest,
    ) -> Result<NewTermResponse, CoordinatorError>;

    /// Makes `server` lead a shard. It returns once the leader has committed the entries of its log
    /// through its followers, which can take the time to send them a snapshot of the whole shard: only
    /// the caller knows how long that may be.
    async fn become_leader(
        &self,
        server: &DataServerIdentity,
        request: &BecomeLeaderRequest,
    ) -> Result<BecomeLeaderResponse, CoordinatorError>;

    /// Makes the leader on `server` replicate to a follower, or to an observer, from the head entry of
    /// that one's log.
    async fn add_follower(
        &self,
        server: &DataServerIdentity,
        request: &AddFollowerRequest,
    ) -> Result<AddFollowerResponse, CoordinatorError>;

    /// The term, the role and the offsets of the replica of a shard on `server`.
    async fn get_status(
        &self,
        server: &DataServerIdentity,
        request: &GetStatusRequest,
    ) -> Result<GetStatusResponse, CoordinatorError>;

    /// Deletes the replica of a shard on `server`, and its data.
    async fn delete_shard(
        &self,
        server: &DataServerIdentity,
        request: &DeleteShardRequest,
    ) -> Result<DeleteShardResponse, CoordinatorError>;

    /// Binds `server` to the instance of the coordinator, and returns the features that it supports. A
    /// server that is older than `Handshake` is asked by the deprecated `GetInfo` instead, and reported
    /// as bound already.
    async fn handshake(
        &self,
        server: &DataServerIdentity,
        request: &HandshakeRequest,
    ) -> Result<HandshakeResponse, CoordinatorError>;

    /// Stops the leader on `server` from replicating to an observer, without fencing the leader: a split
    /// that is given up stops the parent's stream to a child so.
    async fn remove_observer(
        &self,
        server: &DataServerIdentity,
        request: &RemoveObserverRequest,
    ) -> Result<RemoveObserverResponse, CoordinatorError>;

    /// Stops the leader on `server` from taking writes, or lets it again, without fencing it, so that
    /// its observers go on: a split freezes the parent until the children have caught up with it.
    async fn freeze_shard(
        &self,
        server: &DataServerIdentity,
        request: &FreezeShardRequest,
    ) -> Result<FreezeShardResponse, CoordinatorError>;

    /// What `server` says of its health now.
    async fn check_health(
        &self,
        server: &DataServerIdentity,
    ) -> Result<ServingStatus, CoordinatorError>;

    /// Opens the stream on which `server` says its health, now and each time that it changes.
    async fn watch_health(
        &self,
        server: &DataServerIdentity,
    ) -> Result<Self::Health, CoordinatorError>;

    /// Closes the connections: the calls that are left fail with
    /// [`CallCancelled`](CoordinatorError::CallCancelled).
    fn close(&self);
}

/// The stream of `PushShardAssignments` to a data server. One task sends on it while it waits for its
/// [end](Self::ended). Dropped, it cancels the call.
#[allow(
    async_fn_in_trait,
    reason = "a stream stays on the thread of its coordinator: its futures are not sent"
)]
pub trait AssignmentsStream {
    /// Sends `assignments`.
    ///
    /// # Errors
    ///
    /// Why the stream ended, once it has.
    async fn send(&self, assignments: &ShardAssignments) -> Result<(), CoordinatorError>;

    /// Waits until the stream ends, and returns why: nothing else tells the coordinator, which only
    /// sends, that its server no longer gets the assignments.
    async fn ended(&self) -> CoordinatorError;
}

/// The stream of the health of a data server. Dropped, it cancels the call.
#[allow(
    async_fn_in_trait,
    reason = "a stream stays on the thread of its coordinator: its futures are not sent"
)]
pub trait HealthWatch {
    /// Waits for what the server says next of its health. The first one comes at once.
    ///
    /// # Errors
    ///
    /// Why the stream ended.
    async fn next_status(&self) -> Result<ServingStatus, CoordinatorError>;
}

#[cfg(any(test, feature = "test-util"))]
#[allow(
    missing_docs,
    missing_debug_implementations,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::must_use_candidate,
    clippy::new_without_default
)]
#[path = "../test/rpc/mod.rs"]
pub mod tests;
