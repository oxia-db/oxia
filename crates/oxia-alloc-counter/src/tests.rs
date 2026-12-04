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

use super::allocations;

#[test]
fn test_allocations_counts_allocations_and_growth() {
    let (n, mut buf) = allocations(|| Vec::<u8>::with_capacity(16));
    assert_eq!(n, 1);
    let (n, zeroed) = allocations(|| vec![0_u8; 16]);
    assert_eq!(n, 1);
    let (n, ()) = allocations(|| buf.reserve_exact(1024));
    assert_eq!(n, 1);

    // Neither a free nor what doesn't allocate counts
    let (n, ()) = allocations(|| drop((buf, zeroed)));
    assert_eq!(n, 0);
    let (n, sum) = allocations(|| black_box(1) + 1);
    assert_eq!((n, sum), (0, 2));
}
