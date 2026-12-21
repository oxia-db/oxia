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

//! The bytes that a thread allocates, which jemalloc counts, so that a test can
//! check that the data path allocates nothing (D39), as Go's tests do with
//! `testing.AllocsPerRun`.
//!
//! A test binary that calls [`allocated_bytes`] has [`Jemalloc`] as its global
//! allocator, which its crate's root sets for its tests with
//! [`test_global_allocator!`](crate::test_global_allocator), so that the tests
//! measure the allocator that `oxia-rs` runs with. Only on the targets that
//! jemalloc supports, all but MSVC's: elsewhere the binaries keep the system's
//! allocator, which counts nothing, so this module, and the tests that call it,
//! are built only where jemalloc is.

use std::hint::black_box;

use tikv_jemalloc_ctl::thread::{self, ThreadLocal};
pub use tikv_jemallocator::Jemalloc;

/// Runs `f`, and returns how many bytes it allocated on this thread, freed
/// since or not, with what it returned. A reallocation counts its new size.
///
/// # Panics
///
/// If jemalloc isn't the global allocator of the test binary, whose counter
/// would then never move.
pub fn allocated_bytes<T>(f: impl FnOnce() -> T) -> (u64, T) {
    let counter = thread::allocatedp::read().expect("jemalloc's counter of the thread");
    let before = read(counter);
    drop(black_box(Box::new(0_u64)));
    let start = read(counter);
    assert!(
        start > before,
        "jemalloc isn't the global allocator of the test binary"
    );
    let result = f();
    (read(counter) - start, result)
}

#[allow(
    unsafe_code,
    reason = "jemalloc gives the counter as a pointer to the thread's data"
)]
fn read(counter: ThreadLocal<u64>) -> u64 {
    // SAFETY: the counter is the calling thread's, which is running, so its
    // data is live.
    unsafe { counter.get() }
}

#[cfg(test)]
#[path = "test/allocation.rs"]
mod tests;
