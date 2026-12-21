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

//! The tests of the connection: its calls, its TLS, its health checks and
//! its close, on grpc-compio's channel. What needs machines of their own (a
//! name that moves to another address, the keep-alive of a server that stops
//! answering) is in oxia-integration's `tests/connections.rs`.

mod calls;
mod close;
mod fixtures;
mod reset;
mod tls;
mod wire;

pub(crate) use self::fixtures::{Fake, Health, UNARY, logging, run, start, until};
// The servers of the tests of the gRPC faults (`rpc::sim_faults`)
#[cfg(compio_sim)]
pub(crate) use self::fixtures::start_service;
