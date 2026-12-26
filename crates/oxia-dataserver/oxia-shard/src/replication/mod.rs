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

//! The calls between the members of a shard, as Go's `oxiad/dataserver/rpc/rpc_provider.go`. The
//! leader calls its followers through a [`ReplicationProvider`], which opens the streams of
//! `Replicate` and `SendSnapshot`, and calls `Truncate`: the [`GrpcReplicationProvider`], outside
//! of the tests. A follower serves the stream of its leader from the [`Requests`] and the
//! [`Replies`] that the data server joins to the call.
//!
//! Go turns the errors of the calls into Oxia's with `FromGrpcError`. Here
//! they stay statuses, which a caller reads with
//! [`ProtocolError::from_status`](oxia_error::ProtocolError::from_status).

mod provider;
mod stream;

use std::rc::Rc;
use std::sync::Arc;

use oxia_error::Status;
use oxia_proto::replication::{
    Ack, Append, SnapshotChunk, SnapshotResponse, TruncateRequest, TruncateResponse,
};
use oxia_tls::ClientTlsConfig;

pub use self::provider::{GrpcReplicationProvider, TypedStream};
#[cfg(any(test, feature = "test-util"))]
pub use self::stream::LocalClient;
pub(crate) use self::stream::Stream;
pub use self::stream::{Replies, Requests};

/// Gives the id of the instance that the server is bound to, empty until it is known, which each
/// call to a follower names.
pub type InstanceIdSource = Box<dyn Fn() -> String>;

/// Makes the [`ReplicationProvider`] of the leaders of a data slot, on its thread, whose calls go
/// over the TLS, if any: [`GrpcReplicationProvider::new`], outside of the tests.
pub type NewReplicationProvider<R> =
    Arc<dyn Fn(Option<ClientTlsConfig>, InstanceIdSource) -> Rc<R> + Send + Sync>;

/// Opens the streams of a leader to its followers, as Go's
/// `ReplicateStreamProvider`.
pub trait ReplicateStreamProvider {
    /// The stream of `Replicate`.
    type Replicate: ReplicateClient;
    /// The stream of `SendSnapshot`.
    type Snapshot: SendSnapshotClient;

    /// Opens `Replicate` to `follower`, its internal address, with the
    /// headers `namespace`, `shard-id` and `term`, and those of `metadata`,
    /// such as the split hash ranges, as Go's `GetReplicateStream`.
    ///
    /// # Errors
    ///
    /// The status that opening the stream failed with: `Unavailable` when the
    /// follower can't be dialed, `InvalidArgument` for an address that isn't
    /// `host:port`, and `Internal` for a header that HTTP/2 can't carry.
    fn get_replicate_stream(
        &self,
        follower: &str,
        namespace: &str,
        shard: i64,
        term: i64,
        metadata: &[(&'static str, String)],
    ) -> impl Future<Output = Result<Self::Replicate, Status>>;

    /// Opens `SendSnapshot` to `follower`, with the same headers as
    /// [`get_replicate_stream`](Self::get_replicate_stream), as Go's
    /// `SendSnapshot`.
    ///
    /// # Errors
    ///
    /// As [`get_replicate_stream`](Self::get_replicate_stream).
    fn send_snapshot(
        &self,
        follower: &str,
        namespace: &str,
        shard: i64,
        term: i64,
        metadata: &[(&'static str, String)],
    ) -> impl Future<Output = Result<Self::Snapshot, Status>>;
}

/// The calls of a leader to its followers, as Go's `ReplicationRpcProvider`
/// interface, which [`GrpcReplicationProvider`] implements: the leader is generic
/// over it.
pub trait ReplicationProvider: ReplicateStreamProvider {
    /// Calls `Truncate` on `follower` with `request`, as Go's `Truncate`.
    ///
    /// # Errors
    ///
    /// The status that the call ended with.
    fn truncate(
        &self,
        follower: &str,
        request: &TruncateRequest,
    ) -> impl Future<Output = Result<TruncateResponse, Status>>;

    /// Closes the provider, as Go's `Close`: the calls of its streams that
    /// are still open end, and it opens no more.
    fn close(&self) -> impl Future<Output = ()>;
}

/// The stream of `Replicate`, as Go's `OxiaLogReplication_ReplicateClient`.
/// One task may send while another receives. Dropped, it cancels the call.
pub trait ReplicateClient {
    /// Sends `append`.
    ///
    /// # Errors
    ///
    /// The status that the call ended with, once it has.
    fn send(&self, append: &Append) -> impl Future<Output = Result<(), Status>>;

    /// The next acknowledgement, or None once the follower has ended the call
    /// with `Ok`, where Go returns `io.EOF`.
    ///
    /// # Errors
    ///
    /// The status that the call ended with, when it isn't `Ok`.
    fn recv(&self) -> impl Future<Output = Result<Option<Ack>, Status>>;
}

/// The stream of `SendSnapshot`, as Go's
/// `OxiaLogReplication_SendSnapshotClient`. Dropped, it cancels the call.
pub trait SendSnapshotClient {
    /// Sends `chunk`.
    ///
    /// # Errors
    ///
    /// The status that the call ended with, once it has.
    fn send(&self, chunk: &SnapshotChunk) -> impl Future<Output = Result<(), Status>>;

    /// Ends the snapshot, and returns the follower's answer.
    ///
    /// # Errors
    ///
    /// The status that the call ended with, when it isn't `Ok`, or
    /// `Internal` when the follower answers with no message or more than one.
    fn close_and_recv(self) -> impl Future<Output = Result<SnapshotResponse, Status>>;
}

#[cfg(any(test, feature = "test-util"))]
#[allow(
    missing_docs,
    missing_debug_implementations,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::must_use_candidate,
    clippy::return_self_not_must_use,
    clippy::new_without_default
)]
#[cfg_attr(
    not(test),
    allow(dead_code, unused_imports, clippy::all, clippy::pedantic)
)]
#[path = "../test/replication/mod.rs"]
pub mod tests;
