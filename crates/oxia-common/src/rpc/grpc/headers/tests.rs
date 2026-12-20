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

/// Values of `grpc-timeout`, and the nanoseconds that a run of grpc-go 1.85's
/// `decodeTimeout` gave for them, or None where it refused them.
const GO_TIMEOUTS: &[(&[u8], Option<u64>)] = &[
    (b"", None),
    (b"1", None),
    (b"S", None),
    (b"1S", Some(1_000_000_000)),
    (b"0S", Some(0)),
    (b"1H", Some(3_600_000_000_000)),
    (b"1M", Some(60_000_000_000)),
    (b"1m", Some(1_000_000)),
    (b"1u", Some(1_000)),
    (b"1n", Some(1)),
    (b"00000001n", Some(1)),
    (b"12345678S", Some(12_345_678_000_000_000)),
    (b"123456789S", None),
    (b"99999999n", Some(99_999_999)),
    (b"99999999M", Some(5_999_999_940_000_000_000)),
    (b"2562047H", Some(9_223_369_200_000_000_000)),
    (b"2562048H", Some(9_223_372_036_854_775_807)),
    (b"99999999H", Some(9_223_372_036_854_775_807)),
    (b"1s", None),
    (b"1h", None),
    (b"1x", None),
    (b"1 ", None),
    (b"aS", None),
    (b"+1S", None),
    (b"-1S", None),
    (b" 1S", None),
    (b"1 S", None),
    (b"1_0S", None),
    (b"0x1S", None),
    (b"1.5S", None),
    (b"\"1S", None),
    (b"\\S", None),
    (b"\t1S", None),
    (b"1\t", None),
    (b"\xc3\xa9S", None),
    (b"\xffS", None),
    (b"1\xc3\xa9", None),
];

#[test]
fn test_decode_timeout() {
    for &(value, nanos) in GO_TIMEOUTS {
        assert_eq!(
            decode_timeout(value),
            nanos.map(Duration::from_nanos),
            "{value:?}"
        );
    }
}

#[test]
#[cfg(not(target_env = "msvc"))]
fn test_decode_timeout_allocations() {
    let (n, decoded) = allocated_bytes(|| decode_timeout(black_box(b"12345678m")));
    assert_eq!(n, 0);
    assert_eq!(decoded, Some(Duration::from_millis(12_345_678)));
}

/// Content types of requests, and the subtype that grpc-go 1.85's server read
/// in them, as the content type of its answer showed it, or None where it
/// answered 415.
const GO_CONTENT_TYPES: &[(&[u8], Option<&[u8]>)] = &[
    (b"application/grpc", Some(b"")),
    (b"application/grpc+proto", Some(b"proto")),
    (b"application/grpc+json", Some(b"json")),
    (b"application/grpc;charset=utf-8", Some(b"charset=utf-8")),
    (b"application/grpc+", Some(b"")),
    (b"application/grpcx", None),
    (b"Application/grpc", None),
    (b"application/json", None),
    (b"text/plain", None),
];

/// Values of binary headers, and whether a run of grpc-go 1.85's
/// `decodeBinHeader` decoded them.
const GO_BIN_VALUES: &[(&[u8], bool)] = &[
    (b"", true),
    (b"A", false),
    (b"AA", true),
    (b"AAA", true),
    (b"AAAA", true),
    (b"AAAAA", false),
    (b"Zg", true),
    (b"Zh", true),
    (b"Zm8", true),
    (b"Zm9", true),
    (b"Zm9v", true),
    (b"Zg==", true),
    (b"Zh==", true),
    (b"Zm8=", true),
    (b"Zm9=", true),
    (b"Zg=", false),
    (b"Zg===", false),
    (b"Z===", false),
    (b"====", false),
    (b"Zm9v====", false),
    (b"Zm=v", false),
    (b"=Zm9", false),
    (b"Zm9v=", false),
    (b"+/+/", true),
    (b"-_-_", false),
    (b"ab c", false),
    (b"Zm9v\t", false),
    (b"\xff\xff\xff\xff", false),
];

#[test]
fn test_content_subtype() {
    for &(content_type, subtype) in GO_CONTENT_TYPES {
        assert_eq!(content_subtype(content_type), subtype, "{content_type:?}");
    }
}

#[test]
fn test_is_valid_bin_value() {
    for &(value, valid) in GO_BIN_VALUES {
        assert_eq!(is_valid_bin_value(value), valid, "{value:?}");
    }
}

/// Durations, and the `grpc-timeout` that grpc-go 1.85's `EncodeDuration`
/// writes for each.
#[test]
fn test_encode_timeout() {
    for (timeout, encoded) in [
        (Duration::ZERO, "0n"),
        (Duration::from_nanos(1), "1n"),
        (Duration::from_nanos(99_999_999), "99999999n"),
        (Duration::from_nanos(100_000_000), "100000u"),
        (Duration::from_nanos(100_000_001), "100001u"),
        (Duration::from_millis(1500), "1500000u"),
        (Duration::from_secs(30), "30000000u"),
        (Duration::from_secs(100_000), "100000S"),
        (Duration::from_secs(1_000_000), "1000000S"),
        (Duration::from_secs(100_000_000), "1666667M"),
        (Duration::from_secs(10_000_000_000), "2777778H"),
    ] {
        assert_eq!(encode_timeout(timeout), encoded, "{timeout:?}");
    }
}
