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

//! The compatibility of the Rust servers with the Go ones, checked as a whole:
//! the ledger of the Go tests (`ledger.toml`, docs/rust/5-testing.md §2), which
//! maps each Go test to the Rust test that ports it, and the tests that check
//! formats and behaviour against Go across crates. The tests of one module's
//! parity with Go, such as a codec against Go's golden files, stay beside the
//! module, as its unit tests. Plain tests, without the simulation, which runs
//! the black-box scenarios of oxia-integration.

#[cfg(test)]
#[path = "test/lib/mod.rs"]
mod tests;

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
// oxia-rt is a dev-dependency of this crate only.
#[cfg(test)]
oxia_rt::test_global_allocator!();
