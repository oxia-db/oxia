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

//! `OxiaClient`, the service of the clients, on the public port
//! ([`ClientService`]), and the handlers of its calls to a shard, from
//! `public_rpc_server.go`. A handler decodes the request, runs it on the leader
//! of the shard, and encodes the answer: its error is the status that the call
//! ends with. One that changes the shard must run to its end, even once the
//! client is gone (see [`oxia_dsapi::stream`]).

mod client;
mod notifications;
mod reads;
mod sessions;
mod writes;

#[cfg(test)]
#[path = "../../test/service/client/mod.rs"]
mod tests;

pub(crate) use self::client::ClientService;
