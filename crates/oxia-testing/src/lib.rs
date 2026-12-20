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

//! What tests the Rust data server from outside it, as the Go code has it
//! beside the server: the node that Maelstrom runs, as `oxiad/maelstrom`, and
//! the simulation of a cluster on compio-sim, under `--cfg compio_sim`
//! (docs/rust/5-testing.md).

pub mod maelstrom;
#[cfg(compio_sim)]
pub mod sim;

/// The messages of `replication.proto` and `client.proto`, in protobuf's JSON
/// mapping, which the Maelstrom nodes exchange.
#[allow(missing_docs)]
pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/protos.rs"));
}
