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

use super::*;

/// A value of a sequence reads as Go's `fmt.Sscanf(value, "%020d", &n)` reads
/// it, which gave each of these values.
#[test]
fn test_scan_sequence_value() {
    let cases: [(&[u8], Option<u64>); 26] = [
        (b"00000000000000000001", Some(1)),
        (b"5", Some(5)),
        (b" 5", Some(5)),
        (b"\t\r 5", Some(5)),
        ("\u{a0}5".as_bytes(), Some(5)),
        ("\u{3000}7".as_bytes(), Some(7)),
        ("\u{2028}5".as_bytes(), Some(5)),
        ("\u{85}5".as_bytes(), Some(5)),
        ("\u{180e}5".as_bytes(), None),
        ("\u{200b}5".as_bytes(), None),
        (b"\n5", None),
        (b"\r\n5", None),
        (b"+5", None),
        (b"-5", None),
        (b"5x", Some(5)),
        (b"5 ", Some(5)),
        (b"123456789012345678901", Some(12345678901234567890)),
        (b"99999999999999999999", None),
        (b"18446744073709551615", Some(u64::MAX)),
        (b"18446744073709551616", None),
        (b"", None),
        (b" ", None),
        (b"x", None),
        (b"\xff5", None),
        (b"00000000000000000000", Some(0)),
        (b"0000000000000000000001", Some(0)),
    ];
    for (value, expected) in cases {
        assert_eq!(
            scan_sequence_value(value),
            expected,
            "{}",
            value.escape_ascii()
        );
    }
}

/// A value after a long run of spaces reads as Go reads it, which gave each of
/// these values. The spaces are read in one pass: a scan that reads the rest
/// of the value again for each space takes minutes on these. Not in the Go
/// tests.
#[test]
fn test_scan_sequence_value_skips_long_spaces() {
    let spaces = b" ".repeat(1 << 20);
    let mixed = " \u{3000}".repeat(1 << 18).into_bytes();
    let cases: [(&str, Vec<u8>, Option<u64>); 6] = [
        ("spaces", [&spaces[..], b"5"].concat(), Some(5)),
        ("mixed-spaces", [&mixed[..], b"7"].concat(), Some(7)),
        ("newline", [&spaces[..], b"\n5"].concat(), None),
        // The 20 digits at most are counted after the spaces
        (
            "digits",
            [&spaces[..], b"123456789012345678901"].concat(),
            Some(12345678901234567890),
        ),
        ("invalid-byte", [&spaces[..], b"\xff5"].concat(), None),
        ("only-spaces", spaces.clone(), None),
    ];
    for (name, value, expected) in cases {
        assert_eq!(scan_sequence_value(&value), expected, "{name}");
    }
}

/// A value of a sequence is appended with a dash, in 20 digits.
#[test]
fn test_push_value() {
    let mut key = b"a".to_vec();
    push_value(&mut key, 7);
    push_value(&mut key, u64::MAX);
    assert_eq!(key, b"a-00000000000000000007-18446744073709551615");
}
