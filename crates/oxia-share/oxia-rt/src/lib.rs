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

//! Each core's clock, random numbers and tasks, behind one handle, [`Runtime`], so
//! that tests can replace them. No code built on it spawns a task or draws a random
//! number except through its core's runtime, and none keeps a core's state in
//! thread-locals.
//!
//! - **In production**, [`Runtime::block_on_compio`] runs a thread with compio, and
//!   the runtime that it gives serves the thread: it reads the monotonic clock,
//!   sleeps on compio's timers, spawns on compio's executor, and seeds its random
//!   numbers from the OS.
//! - **In simulated builds** (`RUSTFLAGS="--cfg compio_sim"`), compio-sim
//!   simulates compio itself: a seeded scheduler, virtual time, and simulated
//!   machines, disks and networks. The runtime reads its virtual clock and its
//!   seeded random numbers. The scenarios of oxia-integration run there
//!   (docs/rust/5-testing.md).
//!
//! Code that starts no task needs no runtime: it reads the clocks of std, waits with
//! [`sleep`], [`sleep_until`] and [`timeout`], and gives way with [`yield_now`],
//! wherever it runs. compio-sim replaces those clocks and timers too, so a simulation
//! replays it all the same.
//!
//! A task that panics ends the run of its thread, as a goroutine's panic ends Go's
//! process: [`Runtime::block_on_compio`] panics with it, whether its handle is
//! awaited or not, and so does compio-sim's seed. compio's executor would give
//! the panic to the task's handle only.

// Not on MSVC, which jemalloc doesn't support (`allocation`).
#[cfg(all(any(test, feature = "test-util"), not(target_env = "msvc")))]
pub mod allocation;
mod error;
mod rng;
mod runtime;
mod test_global_allocator;
mod time;

pub use compio::time::{sleep, sleep_until};
pub use error::Elapsed;
pub use runtime::{JoinHandle, Runtime, panic_message, yield_now};
#[cfg(compio_sim)]
pub use time::start_date;
pub use time::{Instant, timeout};

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
crate::test_global_allocator!();
