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

use std::panic::catch_unwind;

use super::*;

#[test]
fn test_bit_set() {
    let mut bs = BitSet::default();
    assert_eq!(bs.count(), 0);

    bs.set(0);
    assert_eq!(bs.count(), 1);

    bs.set(2);
    assert_eq!(bs.count(), 2);

    bs.set(1);
    assert_eq!(bs.count(), 3);

    bs.set(2);
    assert_eq!(bs.count(), 3);

    // The last index it holds
    bs.set(MAX_BIT_SET_SIZE - 1);
    assert_eq!(bs.count(), 4);
}

/// An index past the set panics. Go's negative index has no counterpart: the
/// index is unsigned.
#[test]
fn test_bit_set_panic() {
    for index in [16, 20] {
        let panic = catch_unwind(|| BitSet::default().set(index)).unwrap_err();
        let message = panic.downcast_ref::<String>().unwrap();
        assert_eq!(*message, format!("invalid index: {index}"));
    }
}
