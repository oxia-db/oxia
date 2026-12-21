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

//! Faults of the gRPC calls of a simulated cluster, built under `--cfg
//! compio_sim` only (docs/rust/5-testing.md §5): on top of the faults of the
//! network, which cut whole connections, they fail, delay and stall single
//! calls and streams, which is what reaches the retries, the failovers and the
//! rollover of the streams.
//!
//! - The clients' side ([`ClientFaults`], on every channel of a
//!   [`Connection`](super::connection::Connection)) delays a call or aborts it
//!   before it opens, with grpc-compio-fault, and resets a stream between two
//!   of its responses.
//! - The servers' side ([`ServerFaults`], on every gRPC server) delays a call
//!   before its handler, stalls it until its deadline, and loses a response
//!   that the handler made: the call fails after the server did what it asked.
//!
//! Both read the [`GrpcFaults`] of the current simulation at each call, which a
//! simulated test turns on by forcing the value of the failpoint
//! [`GrpcFaults::SWITCH`]: a simulation that doesn't is left alone, and draws no random number for them. The random
//! numbers are compio-sim's, so a seed replays its faults. A call whose
//! metadata has [`NO_FAULTS`] gets none, for the checks of a test.

mod client;
mod config;
mod server;

#[cfg(test)]
#[path = "../test/sim_faults.rs"]
mod tests;

pub use client::ClientFaults;
pub use config::{GrpcFaults, MethodClass, NO_FAULTS};
pub use server::ServerFaults;
