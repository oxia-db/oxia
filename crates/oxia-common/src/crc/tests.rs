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

#![cfg_attr(target_env = "msvc", allow(dead_code, unused_imports))]

use std::hint::black_box;

#[cfg(not(target_env = "msvc"))]
use oxia_runtime::allocation::allocated_bytes;

use super::*;

#[test]
fn test_checksum_update() {
    // The same data gives the same checksum
    let cs1 = Checksum(0).update(b"hello");
    let cs2 = Checksum(0).update(b"hello");
    assert_eq!(cs1, cs2);

    // Different data gives a different checksum
    let cs3 = Checksum(0).update(b"world");
    assert_ne!(cs1, cs3);

    // Chained updates are deterministic
    let cs4 = Checksum(0).update(b"hello").update(b"world");
    let cs5 = Checksum(0).update(b"hello").update(b"world");
    assert_eq!(cs4, cs5);

    // Chained updates give the checksum of the data together
    assert_eq!(cs4, Checksum(0).update(b"helloworld"));
}

#[test]
fn test_checksum_value() {
    let cs = Checksum(0).update(b"test");
    let val = cs.value();

    // The magic number makes it non-zero
    assert_ne!(val, 0);
    assert_eq!(val, cs.value());
}

#[test]
fn test_checksum_initial_value() {
    assert_ne!(Checksum(0).update(b"data"), Checksum(100).update(b"data"));
}

#[test]
fn test_checksum_empty_data() {
    let cs1 = Checksum(0).update(&[]);
    let cs2 = Checksum(0).update(&[]);
    assert_eq!(cs1, cs2);
    assert_eq!(cs1, Checksum(0));
    assert!(cs1.is_zero());
    assert!(!Checksum(0).update(b"data").is_zero());
}

#[test]
fn test_checksum_large_data() {
    let large_data = large_data();
    assert_eq!(
        Checksum(0).update(&large_data),
        Checksum(0).update(&large_data)
    );
}

/// The checksums that Go's `crc32.Update` gives with the Castagnoli table, as
/// `oxiad/common/crc` computes them, from zero and from other values: the
/// log's records chain their checksums from the previous record's.
#[test]
fn test_checksum_matches_go() {
    // The check value of CRC-32C
    assert_eq!(Checksum(0).update(b"123456789"), Checksum(0xe306_9283));
    assert_eq!(Checksum(0).update(b"123456789").value(), 0xc78a_b0e5);
    assert_eq!(Checksum(0).value(), MAGIC_NUMBER);

    assert_eq!(Checksum(100).update(b"data"), Checksum(0xa979_074e));
    assert_eq!(
        Checksum(0xdead_beef).update(b"hello world"),
        Checksum(0x3a17_377e)
    );
    assert_eq!(Checksum(0).update(&large_data()), Checksum(0x7d25_b26d));
}

#[test]
#[cfg(not(target_env = "msvc"))]
fn test_checksum_does_not_allocate() {
    let data = large_data();
    let (n, value) = allocated_bytes(|| Checksum(1).update(black_box(&data)).value());
    assert_eq!(n, 0);
    assert_eq!(value, Checksum(1).update(&data).value());
}

/// A MiB of the bytes 0 to 255, over and over.
fn large_data() -> Vec<u8> {
    (0..=u8::MAX).cycle().take(1 << 20).collect()
}
