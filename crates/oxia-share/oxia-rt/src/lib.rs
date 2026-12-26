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
//! compio's executor gives the panic of a task to its handle only. The runtime of
//! [`Runtime::new`] keeps the first one, and cancels a context, for whoever runs the thread to end on
//! it, as Go's process does on the panic of a goroutine. compio-sim's seed ends on it by itself, and so do the tests, which run on
//! `Runtime::block_on_compio`, of the `test-util` feature: a binary has an async main instead.

// Not on MSVC, which jemalloc doesn't support (`allocation`).
#[cfg(all(any(test, feature = "test-util"), not(target_env = "msvc")))]
pub mod allocation;
mod error;
mod runtime;
mod test_global_allocator;
mod time;

pub use compio::time::{sleep, sleep_until};
pub use error::Elapsed;
pub use runtime::{FirstPanic, JoinHandle, Runtime, TaskPanic, panic_message, yield_now};
pub use time::timeout;

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
crate::test_global_allocator!();
