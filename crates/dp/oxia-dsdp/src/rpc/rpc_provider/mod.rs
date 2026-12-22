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

//! The calls of a shard's leader to its followers, as Go's
//! `oxiad/dataserver/rpc/rpc_provider.go`: the streams of `Replicate` and
//! `SendSnapshot`, and `Truncate`, on the core's pool of connections.
//!
//! Go turns the errors of the calls into Oxia's with `FromGrpcError`. Here
//! they stay statuses, which a caller reads with
//! [`ProtocolError::from_status`](oxia_error::ProtocolError::from_status).

mod rpc_provider;

pub use rpc_provider::{
    ReplicateClient, ReplicateStreamProvider, ReplicationRpc, ReplicationRpcProvider,
    SendSnapshotClient,
};

#[cfg(test)]
#[path = "../../test/rpc/rpc_provider/mod.rs"]
pub(crate) mod tests;
