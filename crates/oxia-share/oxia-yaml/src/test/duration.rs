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

const NS: i64 = NANOSECOND as i64;
const US: i64 = MICROSECOND as i64;
const MS: i64 = MILLISECOND as i64;
const S: i64 = SECOND as i64;
const M: i64 = MINUTE as i64;
const H: i64 = HOUR as i64;

/// The cases of Go's `TestParseDuration`, in `time`.
#[test]
fn test_duration_from_str() {
    let cases = [
        // Simple
        ("0", 0),
        ("5s", 5 * S),
        ("30s", 30 * S),
        ("1478s", 1478 * S),
        // Sign
        ("-5s", -5 * S),
        ("+5s", 5 * S),
        ("-0", 0),
        ("+0", 0),
        // Decimal
        ("5.0s", 5 * S),
        ("5.6s", 5 * S + 600 * MS),
        ("5.s", 5 * S),
        (".5s", 500 * MS),
        ("1.0s", S),
        ("1.00s", S),
        ("1.004s", S + 4 * MS),
        ("1.0040s", S + 4 * MS),
        ("100.00100s", 100 * S + MS),
        // Different units
        ("10ns", 10 * NS),
        ("11us", 11 * US),
        ("12\u{b5}s", 12 * US),
        ("12\u{3bc}s", 12 * US),
        ("13ms", 13 * MS),
        ("14s", 14 * S),
        ("15m", 15 * M),
        ("16h", 16 * H),
        // Composite durations
        ("3h30m", 3 * H + 30 * M),
        ("10.5s4m", 4 * M + 10 * S + 500 * MS),
        ("-2m3.4s", -(2 * M + 3 * S + 400 * MS)),
        (
            "1h2m3s4ms5us6ns",
            H + 2 * M + 3 * S + 4 * MS + 5 * US + 6 * NS,
        ),
        ("39h9m14.425s", 39 * H + 9 * M + 14 * S + 425 * MS),
        // Large value
        ("52763797000ns", 52_763_797_000 * NS),
        // More than 9 digits after the decimal point
        ("0.3333333333333333333h", 20 * M),
        // 1 << 53 + 1, which a float64 doesn't hold
        ("9007199254740993ns", (1 << 53) + 1),
        // The largest duration
        ("9223372036854775807ns", i64::MAX),
        ("9223372036854775.807us", i64::MAX),
        ("9223372036s854ms775us807ns", i64::MAX),
        ("-9223372036854775808ns", i64::MIN),
        ("-9223372036854775.808us", i64::MIN),
        ("-9223372036s854ms775us808ns", i64::MIN),
        // The largest negative value that Go's String writes
        ("-2562047h47m16.854775808s", i64::MIN),
        // A huge string
        ("0.100000000000000000000h", 6 * M),
        // The first check of the overflow of a fraction
        (
            "0.830103483285477580700h",
            49 * M + 48 * S + 372_539_827 * NS,
        ),
        // Not Go's, from a Go run: its sum wraps, as Go's does
        ("9223372036854775808ns9223372036854775808ns", 0),
        // A fraction that a section of 1 << 63 stops
        ("0.9223372036854775809h", 3_320_413_933_267),
    ];
    for (input, expected) in cases {
        assert_eq!(input.parse(), Ok(Duration(expected)), "{input:?}");
    }
}

/// The cases of Go's `TestParseDurationErrors`, in `time`, but those that
/// aren't UTF-8, with the messages of Go's errors.
#[test]
fn test_duration_from_str_errors() {
    let cases = [
        // Invalid
        ("", r#"invalid duration """#),
        ("3", r#"missing unit in duration "3""#),
        ("-", r#"invalid duration "-""#),
        ("s", r#"invalid duration "s""#),
        (".", r#"invalid duration ".""#),
        ("-.", r#"invalid duration "-.""#),
        (".s", r#"invalid duration ".s""#),
        ("+.s", r#"invalid duration "+.s""#),
        ("1d", r#"unknown unit "d" in duration "1d""#),
        ("\u{fffd}", r#"invalid duration "\xef\xbf\xbd""#),
        (
            "\u{fffd} hello \u{fffd} world",
            r#"invalid duration "\xef\xbf\xbd hello \xef\xbf\xbd world""#,
        ),
        // Overflow
        (
            "9223372036854775810ns",
            r#"invalid duration "9223372036854775810ns""#,
        ),
        (
            "9223372036854775808ns",
            r#"invalid duration "9223372036854775808ns""#,
        ),
        // The largest negative value isn't a valid negative duration
        (
            "-9223372036854775809ns",
            r#"invalid duration "-9223372036854775809ns""#,
        ),
        (
            "9223372036854776us",
            r#"invalid duration "9223372036854776us""#,
        ),
        ("3000000h", r#"invalid duration "3000000h""#),
        (
            "9223372036854775.808us",
            r#"invalid duration "9223372036854775.808us""#,
        ),
        (
            "9223372036854ms775us808ns",
            r#"invalid duration "9223372036854ms775us808ns""#,
        ),
        // Not Go's: its messages, from a Go run
        ("1.5.5s", r#"missing unit in duration "1.5.5s""#),
        ("+-1s", r#"invalid duration "+-1s""#),
        // A count that overflows once multiplied by its unit, a number past
        // 1 << 63, and 1 << 63, which needs its unit
        ("6000000h", r#"invalid duration "6000000h""#),
        (
            "9223372036854775809",
            r#"invalid duration "9223372036854775809""#,
        ),
        (
            "9223372036854775808",
            r#"missing unit in duration "9223372036854775808""#,
        ),
        (
            "19000000000000000000ns",
            r#"invalid duration "19000000000000000000ns""#,
        ),
        (
            "9223372036854775807ns9223372036854775.810us",
            r#"invalid duration "9223372036854775807ns9223372036854775.810us""#,
        ),
        (
            "-9223372036854775807ns2ns",
            r#"invalid duration "-9223372036854775807ns2ns""#,
        ),
        ("1\"s", r#"unknown unit "\"s" in duration "1\"s""#),
        ("1\\s", r#"unknown unit "\\s" in duration "1\\s""#),
        ("1\ts", r#"unknown unit "\x09s" in duration "1\x09s""#),
        (
            "1\u{7f}s",
            "unknown unit \"\u{7f}s\" in duration \"1\u{7f}s\"",
        ),
        (
            "1\u{b5}",
            r#"unknown unit "\xc2\xb5" in duration "1\xc2\xb5""#,
        ),
    ];
    for (input, expected) in cases {
        let error = input.parse::<Duration>().unwrap_err();
        assert_eq!(error.to_string(), expected, "{input:?}");
    }
}

/// The case of Go's `TestDurationUnmarshalYAMLParsesDurationString`.
#[test]
fn test_duration_deserialize() {
    let duration: Duration = serde_saphyr::from_str("1h30m").unwrap();

    assert_eq!(duration, Duration(90 * M));
}

/// The case of Go's `TestDurationUnmarshalYAMLRejectsNonScalar`.
#[test]
fn test_duration_deserialize_rejects_non_scalar() {
    let result = serde_saphyr::from_str::<Duration>("[1s]");

    assert!(result.is_err(), "{result:?}");
}

/// The case of Go's `TestDurationUnmarshalYAMLRejectsInvalidDuration`.
#[test]
fn test_duration_deserialize_rejects_invalid_duration() {
    let error = serde_saphyr::from_str::<Duration>("ten seconds").unwrap_err();

    let message = error.to_string();
    assert!(
        message.contains(r#"invalid duration "ten seconds""#),
        "{message}"
    );
}

#[test]
fn test_duration_from_secs() {
    assert_eq!(Duration::from_secs(-90), Duration(-90 * S));
}

/// As Go's `ToDuration`: a negative duration is none.
#[test]
fn test_duration_to_duration() {
    assert_eq!(
        Duration::from_secs(90).to_duration(),
        std::time::Duration::from_secs(90)
    );
    assert_eq!(Duration::ZERO.to_duration(), std::time::Duration::ZERO);
    assert_eq!(
        Duration::from_secs(-1).to_duration(),
        std::time::Duration::ZERO
    );
}
