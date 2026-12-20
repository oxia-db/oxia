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
//! that tests can replace them. No code built on it reads the clock, sleeps, spawns
//! a task or draws a random number except through its core's runtime, and none
//! keeps a core's state in thread-locals.
//!
//! - **In production**, [`Runtime::block_on_compio`] runs a thread with compio, and
//!   the runtime that it gives serves the thread: it reads the monotonic clock,
//!   sleeps on compio's timers, spawns on compio's executor, and seeds its random
//!   numbers from the OS.
//! - **In tests**, every core's runtime comes from one [`Simulation`], which runs
//!   all their tasks on the current thread, in virtual time. Among the tasks that
//!   can run, it polls the one that its seed picks, and when none can, it moves time
//!   to the next timer. A run replays exactly from its seed.
//!   The cores of one machine come from one [`Node`], which crashes them
//!   together, as a test of a cluster crashes one of its servers.
//! - **In simulated builds** (`RUSTFLAGS="--cfg compio_sim"`), compio-sim
//!   simulates compio itself, and the runtime of compio's reads its virtual
//!   clock and its seeded random numbers. A test whose body runs through
//!   [`dst::test()`] runs on compio in a normal build, and once per seed there.
//!   The tests move from [`Simulation`] to it (docs/rust/5-testing.md).
//!
//! A task that panics ends the run of its thread, as a goroutine's panic ends Go's
//! process: [`Runtime::block_on_compio`] and [`Simulation::block_on`] panic with
//! it, whether its handle is awaited or not. compio's executor would give the panic
//! to the task's handle only.

// Not on MSVC, which jemalloc doesn't support (`allocation`).
#[cfg(all(any(test, feature = "test-util"), not(target_env = "msvc")))]
pub mod allocation;
pub mod dst;
mod rng;
mod runtime;
mod sim;
mod time;

pub use runtime::{JoinHandle, Runtime, panic_message};
pub use sim::{Node, Simulation};
pub use time::{Elapsed, Instant};

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
#[cfg(all(test, not(target_env = "msvc")))]
mod allocator;
