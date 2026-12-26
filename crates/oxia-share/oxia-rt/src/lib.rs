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

//! What Oxia adds to compio, which runs its threads: a task that gives way to the others
//! ([`yield_now`]), and a [`timeout`] that a simulation replays.
//!
//! The rest is compio's own: [`spawn`], which starts a task on the thread that calls it, and the
//! timers, [`sleep`] and [`sleep_until`]. The clocks are std's, [`std::time::Instant`] and
//! [`std::time::SystemTime`]. In simulated builds (`RUSTFLAGS="--cfg compio_sim"`), compio-sim
//! simulates compio itself, and the clocks and the random numbers of the system: the
//! same code reads virtual time, and draws the numbers of the seed. The scenarios of
//! oxia-integration run there (docs/rust/5-testing.md).
//!
//! compio's executor gives the panic of a task to its handle only. The binaries end on it, by
//! `oxia-panic`, as Go's process does on the panic of a goroutine, and compio-sim's seed by itself.
//! So do the tests that run on `block_on_compio`, of the `test-util` feature.

// Not on MSVC, which jemalloc doesn't support (`allocation`).
#[cfg(all(any(test, feature = "test-util"), not(target_env = "msvc")))]
pub mod allocation;
#[cfg(any(test, feature = "test-util"))]
mod block_on_compio;
mod error;
mod task;
mod test_global_allocator;
mod time;

#[cfg(any(test, feature = "test-util"))]
pub use block_on_compio::{block_on_compio, expect_panics};
pub use compio::runtime::{JoinHandle, spawn};
pub use compio::time::{sleep, sleep_until};
pub use error::Elapsed;
pub use task::yield_now;
pub use time::timeout;

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
crate::test_global_allocator!();
