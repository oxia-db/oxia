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

/// A value of a sequence is appended with a dash, in 20 digits.
#[test]
fn test_push_value() {
    let mut key = b"a".to_vec();
    push_value(&mut key, 7);
    push_value(&mut key, u64::MAX);
    assert_eq!(key, b"a-00000000000000000007-18446744073709551615");
}
