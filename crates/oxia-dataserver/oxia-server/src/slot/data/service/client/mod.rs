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

//! `OxiaClient`, the service of the clients, on the public port, from `public_rpc_server.go`.
//!
//! A [`ClientService`] passes each call to its handler, which runs it on the leader of its shard,
//! and encodes the answer: its error is the status that the call ends with. The shard goes on with
//! what the client asked for, even once it is gone (see [`stream`](super::stream)).

mod client;
mod handlers;

pub(crate) use self::client::ClientService;
#[cfg(test)]
use self::client::write_stream_shard;
#[cfg(test)]
use self::handlers::{
    Handlers, MAX_TOTAL_LIST_KEY_SIZE, MAX_TOTAL_READ_VALUE_SIZE, MAX_TOTAL_SCAN_BATCH_COUNT,
    MAX_WRITE_STREAM_PENDING_WRITES, complain, get_shard_assignments,
};

#[cfg(test)]
#[path = "../../../../test/slot/data/service/client/mod.rs"]
mod tests;
