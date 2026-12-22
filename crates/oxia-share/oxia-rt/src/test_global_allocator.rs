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

/// Makes jemalloc the global allocator of the crate's unit-test binary, and
/// expands to nothing in any other build.
///
/// `allocation::allocated_bytes`, which the zero-allocation tests of the data
/// path call (D39), reads jemalloc's per-thread counter, and panics where
/// jemalloc isn't the global allocator. A global allocator is chosen once per
/// binary, by the crate at its root, so every crate whose tests call it calls
/// this macro once, in its `lib.rs`:
///
/// ```ignore
/// oxia_rt::test_global_allocator!();
/// ```
///
/// It is test-only: the static is behind `cfg(test)`, evaluated in the calling
/// crate, so a library never sets the allocator of the binaries that link it,
/// and the binaries that ship pick theirs (`oxia-cli`'s `main.rs`). It is also
/// left out on MSVC, which jemalloc doesn't support, where the tests that count
/// allocations aren't built either. The calling crate's tests need `oxia-rt`'s
/// `test-util` feature, which exports `allocation`.
#[macro_export]
macro_rules! test_global_allocator {
    () => {
        #[cfg(all(test, not(target_env = "msvc")))]
        #[global_allocator]
        static ALLOCATOR: $crate::allocation::Jemalloc = $crate::allocation::Jemalloc;
    };
}
