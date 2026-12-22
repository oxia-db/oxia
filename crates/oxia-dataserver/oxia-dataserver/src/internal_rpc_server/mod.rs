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

//! The calls of the internal port that are for a shard, from
//! `internal_rpc_server.go`: those of the coordinator, which the control plane
//! serves ([`oxia_dscp::coordination_rpc_server`]), and those of the leaders of
//! other servers, which the data plane serves
//! ([`oxia_dsdp::replication_rpc_server`]). The router has answered the others.

mod internal_rpc_server;

#[cfg(test)]
#[path = "../test/internal_rpc_server/mod.rs"]
mod tests;

pub(crate) use internal_rpc_server::serve;
