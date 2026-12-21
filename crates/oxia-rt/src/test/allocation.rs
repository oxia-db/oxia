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

use std::hint::black_box;

use super::allocated_bytes;

/// The counter moves with what a thread allocates, so a test that finds
/// nothing allocated can't pass because jemalloc counts nothing.
#[test]
fn test_allocated_bytes_counts_allocations_and_growth() {
    let (n, mut buf) = allocated_bytes(|| Vec::<u8>::with_capacity(1000));
    assert!(n >= 1000, "{n}");
    let (n, ()) = allocated_bytes(|| buf.reserve_exact(10_000));
    assert!(n >= 10_000, "{n}");

    // Neither a free nor what doesn't allocate counts
    let (n, ()) = allocated_bytes(|| drop(buf));
    assert_eq!(n, 0);
    let (n, sum) = allocated_bytes(|| black_box(1) + 1);
    assert_eq!((n, sum), (0, 2));
}

/// A thread counts only its own allocations, so the tests that run alongside
/// don't change a test's count.
#[test]
fn test_allocated_bytes_counts_the_thread() {
    let (n, ()) = allocated_bytes(|| {
        std::thread::scope(|s| {
            s.spawn(|| drop(black_box(vec![0_u8; 1 << 20])));
        });
    });
    assert!(n < 1 << 20, "{n}");
}
