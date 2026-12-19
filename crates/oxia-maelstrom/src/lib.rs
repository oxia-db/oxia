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

//! The node that Maelstrom runs, as Go's `oxiad/maelstrom`: Maelstrom sends
//! each node the JSON messages of its workload on stdin, one per line, and
//! reads the node's own on stdout, which carry Oxia's calls between the nodes
//! in place of gRPC ([`messages`]).

pub mod assignments;
pub mod dispatcher;
pub mod grpc_provider;
pub mod messages;
pub mod node;
pub mod replication_rpc_provider;

/// The messages of `replication.proto` and `client.proto`, in protobuf's JSON
/// mapping, which the Maelstrom nodes exchange.
#[allow(missing_docs)]
pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/protos.rs"));
}
