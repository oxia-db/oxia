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

//! What the coordinators do: the record of their calls.

/// A call of a coordinator to a data server, for a shard in a term.
#[derive(Clone, Debug)]
pub struct Call {
    /// The number of the coordinator.
    pub coordinator: usize,
    /// Which leadership of all those of the coordinators, in their order, the call is of.
    pub leadership: usize,
    /// What it asks for.
    pub method: Method,
    /// The name of the data server.
    pub data_server: String,
    /// The shard.
    pub shard: i64,
    /// The term.
    pub term: i64,
}

/// The method of a [`Call`].
#[allow(missing_docs, reason = "those of the service OxiaCoordination")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Method {
    NewTerm,
    BecomeLeader,
    AddFollower,
    DeleteShard,
    RemoveObserver,
    FreezeShard,
}
