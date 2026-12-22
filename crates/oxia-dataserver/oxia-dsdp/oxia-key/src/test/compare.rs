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

use std::cmp::Ordering::{Equal, Greater, Less};
use std::hint::black_box;
use std::ptr;

#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;

use super::*;

const ENCODERS: [Encoder; 2] = [Encoder::Natural, Encoder::Hierarchical];

#[test]
fn test_encode_decode() {
    for key in [
        "aaa",
        "zzzzz",
        "",
        "a",
        "/",
        "/aaaa",
        "/aa/a",
        "/aaaa/a",
        "/aaaa/a/a",
        "/bbbbbbbbbb",
        "/aaaa/bbbbbbbbbb",
        "/a/b/a/a/a",
        "/a/b/a/b",
    ] {
        let encoded = encoded(Encoder::Hierarchical, key.as_bytes());
        assert_eq!(
            decoded(Encoder::Hierarchical, &encoded),
            key.as_bytes(),
            "{key}"
        );
    }
}

#[test]
fn test_encode_compare() {
    let enc = |key: &str| encoded(Encoder::Hierarchical, key.as_bytes());

    assert_eq!(enc("aaaaa").cmp(&enc("aaaaa")), Equal);
    assert_eq!(enc("aaaaa").cmp(&enc("zzzzz")), Less);
    assert_eq!(enc("bbbbb").cmp(&enc("aaaaa")), Greater);

    assert_eq!(enc("aaaaa").cmp(&enc("")), Greater);
    assert_eq!(enc("").cmp(&enc("aaaaaa")), Less);
    assert_eq!(enc("").cmp(&enc("")), Equal);

    assert_eq!(enc("aaaaa").cmp(&enc("aaaaaaaaaaa")), Less);
    assert_eq!(enc("aaaaaaaaaaa").cmp(&enc("aaa")), Greater);

    assert_eq!(enc("a").cmp(&enc("/")), Less);
    assert_eq!(enc("/").cmp(&enc("a")), Greater);

    assert_eq!(enc("/aaaa").cmp(&enc("/bbbbb")), Less);
    assert_eq!(enc("/aaaa").cmp(&enc("/aa/a")), Less);
    assert_eq!(enc("/aaaa/a").cmp(&enc("/aaaa/b")), Less);
    assert_eq!(enc("/aaaa/a/a").cmp(&enc("/bbbbbbbbbb")), Greater);
    assert_eq!(enc("/aaaa/a/a").cmp(&enc("/aaaa/bbbbbbbbbb")), Greater);

    assert_eq!(enc("/a/b/a/a/a").cmp(&enc("/a/b/a/b")), Greater);

    assert_eq!(enc("/a").cmp(&enc("/b")), Less);
    assert_eq!(enc("/a").cmp(&enc("/a/")), Less);
    assert_eq!(enc("/a/").cmp(&enc("/a//")), Less);
    assert_eq!(enc("/a/a-2").cmp(&enc("/b/c")), Less);
    assert_eq!(enc("/").cmp(&enc("/a")), Less);
    assert_eq!(enc("/a").cmp(&enc("//")), Less);
    assert_eq!(enc("/b").cmp(&enc("//")), Less);
    assert_eq!(enc("//").cmp(&enc("/a/a-1")), Less);

    assert_eq!(enc("//").cmp(&enc("/a/a-1")), Less);

    assert_eq!(enc("/a/a-1").cmp(&enc("/a//")), Less);
    assert_eq!(enc("/a//").cmp(&enc("/b/c")), Less);
}

#[test]
fn test_encode_internal_keys() {
    for encoder in ENCODERS {
        let enc = |key: &str| encoded(encoder, key.as_bytes());
        assert!(!encoder.is_internal_key(&enc("my-key")));
        assert!(!encoder.is_internal_key(&enc("/my-key")));

        assert!(encoder.is_internal_key(&enc("__oxia/")));
        assert!(encoder.is_internal_key(&enc("__oxia/xyz")));

        assert_eq!(enc("my-key").cmp(&enc("__oxia/xyz")), Less);
        assert_eq!(enc("/my-key").cmp(&enc("__oxia/xyz")), Less);
        assert_eq!(enc("/my-key").cmp(&enc("__oxia/xyz")), Less);

        let k = b"__oxia/xyz";
        assert_eq!(decoded(encoder, &encoded(encoder, k)), k, "{encoder:?}");
    }
}

#[test]
fn test_encoder_is_internal_key_empty() {
    for encoder in ENCODERS {
        assert!(!encoder.is_internal_key(&[]), "{encoder:?}");
    }
}

/// A key carries its own separator count in the 2-byte prefix, and that count
/// shares the prefix with the internal-key marker. Keys with more separators
/// than the prefix can hold must not reach into the marker, nor wrap around and
/// come back as a different key.
#[test]
fn test_encode_deeply_nested_keys() {
    let enc = Encoder::Hierarchical;

    for (name, separators) in [
        ("below the marker", usize::from(MAX_SEPARATOR_COUNT) - 1),
        ("at the marker", usize::from(INTERNAL_KEYS_BIT_MARKER)),
        ("past the marker", usize::from(INTERNAL_KEYS_BIT_MARKER) + 1),
        ("wrapping the prefix", 1 << 16),
    ] {
        // The trailing "a" keeps the last two bytes from being separators,
        // which would otherwise drop the count by one
        let key = [b"/".repeat(separators), b"a".to_vec()].concat();

        let encoded_key = encoded(enc, &key);
        assert!(!enc.is_internal_key(&encoded_key), "{name}");
        assert_eq!(decoded(enc, &encoded_key), key, "{name}");

        // and it still sorts before the internal keys
        assert_eq!(
            encoded_key.cmp(&encoded(enc, b"__oxia/xyz")),
            Less,
            "{name}"
        );
    }
}

#[test]
fn test_encode_deeply_nested_internal_keys() {
    let enc = Encoder::Hierarchical;

    let key = [INTERNAL_KEY_PREFIX, &b"/".repeat(1 << 16), b"a"].concat();
    let encoded_key = encoded(enc, &key);

    assert!(enc.is_internal_key(&encoded_key));
    assert_eq!(decoded(enc, &encoded_key), key);
}

/// Go's `AppendEncode` lets a caller encode its keys into one buffer instead of
/// allocating one per key, which `encode` does with the buffer it is given.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_encoder_append_encode_matches_encode() {
    let mut keys: Vec<Vec<u8>> = [
        &b""[..],
        b"a",
        b"/",
        b"//",
        b"/a",
        b"/a/",
        b"/a//",
        b"a//",
        b"/a/b/c",
        b"a\xffb",
        &[b"/".repeat(1 << 16), b"a".to_vec()].concat(),
    ]
    .map(<[u8]>::to_vec)
    .to_vec();
    for key in keys.clone() {
        keys.push([INTERNAL_KEY_PREFIX, &key].concat());
    }

    for encoder in ENCODERS {
        // One buffer for all the keys, as a caller reuses it, with the bytes
        // of the longer keys before it left in it
        let mut buf = Vec::new();
        for key in &keys {
            let expected = encoded(encoder, key);
            assert_eq!(
                encoder.encode(key, &mut buf),
                expected,
                "{encoder:?} {}",
                show(key)
            );
        }

        // A buffer with room for the key takes no allocation
        let (n, _) = allocated_bytes(|| black_box(encoder.encode(b"__oxia/a/b//", &mut buf).len()));
        assert_eq!(n, 0, "{encoder:?}");
    }
}

/// The data path encodes and decodes every key it reads and writes (D39):
/// with buffers that have room, neither allocates, and neither copies a key
/// that the encoding leaves unchanged.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_encoder_encode_decode_do_not_allocate() {
    for encoder in ENCODERS {
        let (mut encode_buf, mut decode_buf) = (Vec::with_capacity(64), Vec::with_capacity(64));
        for key in [&b""[..], b"a", b"/a/b//", b"a\xffb", b"__oxia/a/b//"] {
            let (n, round_trips) = allocated_bytes(|| {
                let encoded_key = encoder.encode(key, &mut encode_buf);
                encoder.decode(encoded_key, &mut decode_buf) == key
            });
            assert_eq!((n, round_trips), (0, true), "{encoder:?} {}", show(key));
        }
    }

    let mut buf = Vec::new();
    let user_key = &b"/a/b"[..];
    assert!(ptr::eq(
        Encoder::Natural.encode(user_key, &mut buf),
        user_key
    ));
    assert!(ptr::eq(
        Encoder::Natural.decode(user_key, &mut buf),
        user_key
    ));
    let without_separators = encoded(Encoder::Hierarchical, b"abc");
    assert!(ptr::eq(
        Encoder::Hierarchical.decode(&without_separators, &mut buf),
        &without_separators[2..]
    ));
}

/// The keys with a prefix are in a single range with the natural encoder, and
/// in one range per level with the hierarchical one. From a key without the
/// prefix, `next_start` and `prev_end` have to move past the key, towards the
/// nearest keys with the prefix, without skipping any.
#[test]
fn test_prefix_ranges() {
    // Every key of up to 4 bytes made of 'a', 'b' and the separator, and keys
    // deeper than the level can count, each as a regular and an internal key
    fn add(keys: &mut Vec<Vec<u8>>, key: Vec<u8>) {
        keys.push([INTERNAL_KEY_PREFIX, &key].concat());
        if key.len() < 4 {
            for c in *b"ab/" {
                add(keys, [&key[..], &[c]].concat());
            }
        }
        keys.push(key);
    }
    let mut keys = Vec::new();
    add(&mut keys, Vec::new());
    for key in [
        [b"a/".repeat(1 << 15), b"a".to_vec()].concat(),
        [b"b/".repeat(1 << 15), b"b".to_vec()].concat(),
    ] {
        keys.push([INTERNAL_KEY_PREFIX, &key].concat());
        keys.push(key);
    }

    for encoder in ENCODERS {
        // The keys and their encodings, in the order of the encodings
        let mut sorted: Vec<(&[u8], Vec<u8>)> = keys
            .iter()
            .map(|key| (&key[..], encoded(encoder, key)))
            .collect();
        sorted.sort_by(|a, b| a.1.cmp(&b.1));

        let mut buf = Vec::new();
        for prefix in ["", "a", "a/", "a//", "/", "//", "b/a", "ba/"] {
            for prefix in [
                prefix.as_bytes().to_vec(),
                [INTERNAL_KEY_PREFIX, prefix.as_bytes()].concat(),
            ] {
                let ranges = encoder.prefix_ranges(&prefix);
                let (lower, upper) = ranges.bounds();
                let at = |key: &[u8]| format!("{encoder:?} {} {}", show(&prefix), show(key));

                // The positions of the keys with the prefix
                let mut with_prefix = Vec::new();
                for (i, (key, encoded_key)) in sorted.iter().enumerate() {
                    let has_prefix = key.starts_with(&prefix);
                    assert_eq!(has_prefix, ranges.contains(encoded_key), "{}", at(key));
                    if has_prefix {
                        with_prefix.push(i);
                        assert!(lower <= &encoded_key[..], "{}", at(key));
                        assert!(
                            upper.is_none_or(|upper| &encoded_key[..] < upper),
                            "{}",
                            at(key)
                        );
                    }
                }

                for (i, (key, encoded_key)) in sorted.iter().enumerate() {
                    if key.starts_with(&prefix) {
                        continue;
                    }
                    let n = with_prefix.partition_point(|&p| p < i);
                    let (before, after) = with_prefix.split_at(n);

                    match ranges.next_start(encoded_key, &mut buf) {
                        None => assert!(after.is_empty(), "{}", at(key)),
                        Some(next) => {
                            assert!(next > &encoded_key[..], "{}", at(key));
                            if let Some(&first) = after.first() {
                                assert!(&sorted[first].1[..] >= next, "{}", at(key));
                            }
                        }
                    }

                    match ranges.prev_end(encoded_key, &mut buf) {
                        None => assert!(before.is_empty(), "{}", at(key)),
                        Some(prev) => {
                            assert!(prev <= &encoded_key[..], "{}", at(key));
                            if let Some(&last) = before.last() {
                                assert!(&sorted[last].1[..] < prev, "{}", at(key));
                            }
                        }
                    }
                }
            }
        }
    }
}

/// A scan builds its prefix ranges once, and seeks from one range to the next
/// for the keys it skips (D39): building them allocates a few bytes, and
/// nothing after does, with a buffer that has room.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_prefix_ranges_do_not_allocate() {
    for encoder in ENCODERS {
        for prefix in [&b"a/"[..], b"__oxia/a/"] {
            let (n, ranges) = allocated_bytes(|| encoder.prefix_ranges(prefix));
            // The bounds of the ranges, a few bytes each
            assert!((1..=64).contains(&n), "{encoder:?} {}: {n}", show(prefix));

            let mut buf = Vec::with_capacity(64);
            for key in [&b""[..], b"a", b"a/b", b"a/b/c", b"b", b"__oxia/z"] {
                let encoded_key = encoded(encoder, key);
                let (n, _) = allocated_bytes(|| {
                    black_box(ranges.bounds());
                    black_box(ranges.contains(&encoded_key));
                    black_box(ranges.next_start(&encoded_key, &mut buf));
                    black_box(ranges.prev_end(&encoded_key, &mut buf));
                });
                assert_eq!(n, 0, "{encoder:?} {} {}", show(prefix), show(key));
            }
        }
    }
}

#[test]
fn test_get_encoder() {
    let encoder = Encoder::from_name("hierarchical").unwrap();
    assert_eq!(encoder.name(), "hierarchical");

    let encoder = Encoder::from_name("natural").unwrap();
    assert_eq!(encoder.name(), "natural");

    let err = Encoder::from_name("unknown").unwrap_err();
    assert_eq!(err.to_string(), "unknown encoder unknown");
}

/// The encodings that the Go encoders give to the keys of
/// `common/compare/testdata/encode.golden`, which `TestEncodeGolden` writes and
/// checks on the Go side.
#[test]
fn test_encode_golden() {
    let golden = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../../common/compare/testdata/encode.golden"
    ));
    let mut lines = 0;
    for line in golden
        .lines()
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
    {
        let columns: Vec<Vec<u8>> = line.split(' ').map(golden_bytes).collect();
        let [
            key,
            hierarchical,
            natural,
            decoded_hierarchical,
            decoded_natural,
        ] = &columns[..]
        else {
            panic!("malformed line: {line}");
        };

        let at = show(key);
        assert_eq!(&encoded(Encoder::Hierarchical, key), hierarchical, "{at}");
        assert_eq!(&encoded(Encoder::Natural, key), natural, "{at}");
        assert_eq!(
            &decoded(Encoder::Hierarchical, hierarchical),
            decoded_hierarchical,
            "{at}"
        );
        assert_eq!(&decoded(Encoder::Natural, natural), decoded_natural, "{at}");
        lines += 1;
    }
    assert!(lines > 0);
}

/// The internal-key constants are what the Go code derives from the prefix.
#[test]
fn test_internal_key_range() {
    assert_eq!(
        ENCODED_INTERNAL_KEY_PREFIX,
        [&[ENCODED_INTERNAL_PREFIX; 2][..], &INTERNAL_KEY_PREFIX[2..]].concat()
    );
    let mut successor = ENCODED_INTERNAL_KEY_PREFIX.to_vec();
    assert!(append_successor(
        &mut successor,
        0..ENCODED_INTERNAL_KEY_PREFIX.len()
    ));
    assert_eq!(
        &successor[ENCODED_INTERNAL_KEY_PREFIX.len()..],
        ENCODED_INTERNAL_KEY_PREFIX_SUCCESSOR
    );

    for encoder in ENCODERS {
        let (start, end) = encoder.internal_key_range();
        let internal = encoded(encoder, b"__oxia/xyz");
        let deepest = encoded(encoder, &[b"/".repeat(1 << 16), b"a".to_vec()].concat());
        assert!(start <= &internal[..], "{encoder:?}");
        assert!(end.is_none_or(|end| &internal[..] < end), "{encoder:?}");
        assert!(&deepest[..] < start, "{encoder:?}");
    }
    assert_eq!(Encoder::Hierarchical.internal_key_range().1, None);
}

/// Encodes a key into a buffer of its own.
fn encoded(encoder: Encoder, key: &[u8]) -> Vec<u8> {
    encoder.encode(key, &mut Vec::new()).to_vec()
}

/// Decodes a key into a buffer of its own.
fn decoded(encoder: Encoder, encoded_key: &[u8]) -> Vec<u8> {
    encoder.decode(encoded_key, &mut Vec::new()).to_vec()
}

/// Reads a column of the golden file: hex, with a run of a byte written as
/// `<byte>*<count>`, the parts joined by `.`, and `-` for no bytes.
fn golden_bytes(column: &str) -> Vec<u8> {
    if column == "-" {
        return Vec::new();
    }
    let mut bytes = Vec::new();
    for part in column.split('.') {
        match part.split_once('*') {
            Some((byte, count)) => {
                bytes.extend(std::iter::repeat_n(hex_byte(byte), count.parse().unwrap()))
            }
            None => bytes.extend(
                part.as_bytes()
                    .chunks(2)
                    .map(|pair| hex_byte(std::str::from_utf8(pair).unwrap())),
            ),
        }
    }
    bytes
}

fn hex_byte(hex: &str) -> u8 {
    u8::from_str_radix(hex, 16).unwrap()
}

/// A key, escaped and cut to 40 characters, for the messages of a failure.
fn show(key: &[u8]) -> String {
    key.escape_ascii().to_string().chars().take(40).collect()
}
