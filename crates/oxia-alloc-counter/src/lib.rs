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

//! The system's allocator, counting the allocations of each thread, so that a
//! test can check that the data path allocates nothing (D39), as Go's tests do
//! with `testing.AllocsPerRun`.
//!
//! A test binary that calls [`allocations`] links this crate, and with it this
//! allocator as its global one. The crates take it as a dev-dependency, so
//! nothing that ships links it.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

/// Each test runs on a thread of its own, so the tests that run alongside
/// don't change its count.
struct CountingAllocator;

thread_local! {
    static ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

#[allow(
    unsafe_code,
    reason = "GlobalAlloc is an unsafe trait: this one counts, and leaves the allocations to the system's"
)]
// SAFETY: every call goes to the system's allocator, with the caller's
// arguments, which meet its contract since they meet this one's.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count();
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        count();
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        count();
        unsafe { System.realloc(ptr, layout, new_size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

fn count() {
    // A thread that is exiting has nothing left to count
    let _ = ALLOCATIONS.try_with(|n| n.set(n.get() + 1));
}

/// Runs `f`, and returns how many times it allocated or grew an allocation,
/// with what it returned.
pub fn allocations<T>(f: impl FnOnce() -> T) -> (usize, T) {
    let before = ALLOCATIONS.with(Cell::get);
    let result = f();
    (ALLOCATIONS.with(Cell::get) - before, result)
}

#[cfg(test)]
mod tests;
