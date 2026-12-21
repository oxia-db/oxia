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

use std::fmt::Write;
use std::str::FromStr;

use serde::{Deserialize, Deserializer, de};

#[cfg(test)]
#[path = "test/duration.rs"]
mod tests;

const NANOSECOND: u64 = 1;
const MICROSECOND: u64 = 1_000 * NANOSECOND;
const MILLISECOND: u64 = 1_000 * MICROSECOND;
const SECOND: u64 = 1_000 * MILLISECOND;
const MINUTE: u64 = 60 * SECOND;
const HOUR: u64 = 60 * MINUTE;

/// A duration of the options, as Go's `option.Duration`: a `time.Duration`,
/// nanoseconds that may be negative, written as Go's `time.ParseDuration`
/// reads it, such as `1h30m` or `-1.5s`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Duration(i64);

impl Duration {
    /// No time: what a duration of the options that isn't set holds.
    pub const ZERO: Duration = Duration(0);

    /// `secs` seconds.
    #[must_use]
    pub const fn from_secs(secs: i64) -> Self {
        Duration(secs * SECOND as i64)
    }

    /// The duration as a [`std::time::Duration`], as Go's `ToDuration`: a
    /// negative one is zero.
    #[must_use]
    pub fn to_duration(self) -> std::time::Duration {
        std::time::Duration::from_nanos(u64::try_from(self.0).unwrap_or(0))
    }
}

impl FromStr for Duration {
    type Err = ParseDurationError;

    /// Parses `input` as Go's `time.ParseDuration`: a possibly signed
    /// sequence of decimal numbers, each with an optional fraction and a unit
    /// of `ns`, `us` (or `µs`), `ms`, `s`, `m` or `h`, such as `300ms` or
    /// `2h45m`.
    fn from_str(input: &str) -> Result<Self, Self::Err> {
        let invalid = || ParseDurationError::Invalid(input.to_owned());
        let (negative, mut s) = match input.as_bytes().first() {
            Some(b'-') => (true, &input[1..]),
            Some(b'+') => (false, &input[1..]),
            _ => (false, input),
        };
        // If all that is left is "0", this is zero
        if s == "0" {
            return Ok(Duration(0));
        }
        if s.is_empty() {
            return Err(invalid());
        }
        // Up to 1 << 63, the magnitude of the least i64
        let mut total: u64 = 0;
        while !s.is_empty() {
            // Consume [0-9]*
            let (int, rest) = leading_int(s).ok_or_else(invalid)?;
            let digits_before = rest.len() != s.len();
            s = rest;
            // Consume (\.[0-9]*)?
            let (mut fraction, mut scale, mut digits_after) = (0, 1.0, false);
            if let Some(rest) = s.strip_prefix('.') {
                let after;
                (fraction, scale, after) = leading_fraction(rest);
                digits_after = after.len() != rest.len();
                s = after;
            }
            if !digits_before && !digits_after {
                // No digits, such as ".s", or no number, such as "s", which Go
                // refuses before it looks for the digits
                return Err(invalid());
            }
            // Consume the unit
            let end = s
                .find(|c: char| c == '.' || c.is_ascii_digit())
                .unwrap_or(s.len());
            if end == 0 {
                return Err(ParseDurationError::MissingUnit(input.to_owned()));
            }
            let (unit, rest) = s.split_at(end);
            s = rest;
            let Some(nanos) = unit_nanos(unit) else {
                return Err(ParseDurationError::UnknownUnit {
                    unit: unit.to_owned(),
                    input: input.to_owned(),
                });
            };
            if int > (1 << 63) / nanos {
                return Err(invalid());
            }
            // A float64 is accurate to the nanosecond for the fractions of an
            // hour, the largest unit
            let value = int * nanos + (fraction as f64 * (nanos as f64 / scale)) as u64;
            if value > 1 << 63 {
                return Err(invalid());
            }
            // Go's sum wraps too: two sections of 1 << 63 make zero
            total = total.wrapping_add(value);
            if total > 1 << 63 {
                return Err(invalid());
            }
        }
        if negative {
            // 1 << 63 wraps to the least i64, its own negation
            return Ok(Duration((total as i64).wrapping_neg()));
        }
        i64::try_from(total).map(Duration).map_err(|_| invalid())
    }
}

impl<'de> Deserialize<'de> for Duration {
    /// Reads a scalar as a string, as Go's `UnmarshalYAML` does, and parses
    /// it.
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(de::Error::custom)
    }
}

/// Why a duration couldn't be parsed, with the messages of Go's
/// `time.ParseDuration`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ParseDurationError {
    /// It isn't a duration, or one that an `i64` of nanoseconds holds.
    #[error("invalid duration {}", quote(.0))]
    Invalid(String),
    /// A number has no unit.
    #[error("missing unit in duration {}", quote(.0))]
    MissingUnit(String),
    /// A unit isn't one of those of durations.
    #[error("unknown unit {} in duration {}", quote(.unit), quote(.input))]
    UnknownUnit {
        /// The unit.
        unit: String,
        /// The duration.
        input: String,
    },
}

/// Consumes the leading `[0-9]*` of `s`, as Go's `leadingInt`: their value,
/// and what follows, or `None` past 1 << 63.
fn leading_int(s: &str) -> Option<(u64, &str)> {
    let end = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let mut value: u64 = 0;
    for digit in s[..end].bytes() {
        if value > (1 << 63) / 10 {
            return None;
        }
        value = value * 10 + u64::from(digit - b'0');
        if value > 1 << 63 {
            return None;
        }
    }
    Some((value, &s[end..]))
}

/// Consumes the leading `[0-9]*` of `s`, a fraction, as Go's
/// `leadingFraction`: the value of its digits, the power of ten that divides
/// it, and what follows. Past 1 << 63, it stops taking the digits.
fn leading_fraction(s: &str) -> (u64, f64, &str) {
    let end = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let (mut value, mut scale): (u64, f64) = (0, 1.0);
    for digit in s[..end].bytes() {
        if value > ((1 << 63) - 1) / 10 {
            break;
        }
        let next = value * 10 + u64::from(digit - b'0');
        if next > 1 << 63 {
            break;
        }
        value = next;
        scale *= 10.0;
    }
    (value, scale, &s[end..])
}

/// The nanoseconds of a unit, as Go's `unitMap`.
fn unit_nanos(unit: &str) -> Option<u64> {
    match unit {
        "ns" => Some(NANOSECOND),
        // The micro sign, U+00B5, and the Greek letter mu, U+03BC
        "us" | "\u{b5}s" | "\u{3bc}s" => Some(MICROSECOND),
        "ms" => Some(MILLISECOND),
        "s" => Some(SECOND),
        "m" => Some(MINUTE),
        "h" => Some(HOUR),
        _ => None,
    }
}

/// Quotes `s` as Go's `time` package quotes it in its errors: with the bytes
/// of what isn't printable ASCII as `\x` escapes.
fn quote(s: &str) -> String {
    let mut quoted = String::from('"');
    for c in s.chars() {
        if c.is_ascii() && c >= ' ' {
            if c == '"' || c == '\\' {
                quoted.push('\\');
            }
            quoted.push(c);
        } else {
            for byte in c.encode_utf8(&mut [0; 4]).bytes() {
                // Writing to a String can't fail
                let _ = write!(quoted, "\\x{byte:02x}");
            }
        }
    }
    quoted.push('"');
    quoted
}
