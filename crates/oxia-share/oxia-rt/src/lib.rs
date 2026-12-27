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

//! What Oxia adds to compio, which runs its threads: the tasks of a thread, whose panics
//! end it ([`Runtime`]), and give way to one another ([`yield_now`]), and a [`timeout`]
//! that a simulation replays.
//!
//! The clocks and the timers are those of std and of compio, [`std::time::Instant`],
//! [`std::time::SystemTime`], [`sleep`] and [`sleep_until`], which code reads from
//! wherever it runs. In simulated builds (`RUSTFLAGS="--cfg compio_sim"`), compio-sim
//! simulates compio itself, and the clocks and the random numbers of the system: the
//! same code reads virtual time, and draws the numbers of the seed. The scenarios of
//! oxia-integration run there (docs/rust/5-testing.md).
//!
//! A task that panics ends the run of its thread, as a goroutine's panic ends Go's
//! process: [`Runtime::block_on_compio`] panics with it, whether its handle is
//! awaited or not, and so does compio-sim's seed. compio's executor would give
//! the panic to the task's handle only.

// Not on MSVC, which jemalloc doesn't support (`allocation`).
#[cfg(all(any(test, feature = "test-util"), not(target_env = "msvc")))]
pub mod allocation;
mod error;
mod runtime;
mod task;
mod test_global_allocator;
mod time;

/// Starts a task on the thread that calls it. Only its handle gets its panic: `Runtime` starts one
/// whose panic ends the thread too.
pub use compio::runtime::{JoinHandle, spawn};
pub use compio::time::{sleep, sleep_until};
pub use error::Elapsed;
pub use runtime::{Runtime, TaskHandle, panic_message};
pub use task::yield_now;
pub use time::timeout;

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
crate::test_global_allocator!();
