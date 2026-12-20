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

use std::time::Duration;

use http::HeaderName;

#[cfg(test)]
mod tests;

/// `timeout` as `grpc-timeout` carries it, as grpc-go's `EncodeDuration`
/// writes it: in the finest unit that takes it in eight digits, rounded up.
#[must_use]
pub fn encode_timeout(timeout: Duration) -> String {
    const MAX: u128 = 99_999_999;
    let nanos = timeout.as_nanos();
    if nanos == 0 {
        return "0n".to_owned();
    }
    let units: [(u128, char); 5] = [
        (1, 'n'),
        (1_000, 'u'),
        (1_000_000, 'm'),
        (1_000_000_000, 'S'),
        (60_000_000_000, 'M'),
    ];
    for (unit_nanos, unit) in units {
        let count = nanos.div_ceil(unit_nanos);
        if count <= MAX {
            return format!("{count}{unit}");
        }
    }
    format!("{}H", nanos.div_ceil(3_600_000_000_000))
}

/// The time that a call is given, from its `grpc-timeout`, or None when the
/// value isn't one: one to eight digits, then the unit, `H`, `M`, `S`, `m`,
/// `u` or `n`.
///
/// It reads what grpc-go's `decodeTimeout` reads. Zero is read too, though the
/// spec asks for a positive number, and a time past what 63 bits of
/// nanoseconds hold, which only hours reach, is cut down to them, as Go's
/// `time.Duration` is.
pub fn decode_timeout(value: &[u8]) -> Option<Duration> {
    let (unit, digits) = value.split_last()?;
    let unit_nanos: u64 = match unit {
        b'H' => 3_600_000_000_000,
        b'M' => 60_000_000_000,
        b'S' => 1_000_000_000,
        b'm' => 1_000_000,
        b'u' => 1_000,
        b'n' => 1,
        _ => return None,
    };
    // Eight digits at most, which no u64 overflows with
    if digits.is_empty() || digits.len() > 8 || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let count = digits
        .iter()
        .fold(0u64, |count, digit| count * 10 + u64::from(digit - b'0'));
    let nanos = count
        .checked_mul(unit_nanos)
        .filter(|&nanos| nanos <= i64::MAX as u64)
        .unwrap_or(i64::MAX as u64);
    Some(Duration::from_nanos(nanos))
}

/// The subtype of a `content-type` of gRPC's, as grpc-go's `ContentSubtype`
/// reads it: what follows `application/grpc+` or `application/grpc;`, and
/// nothing for `application/grpc` alone. None for a content type that isn't
/// gRPC's.
#[must_use]
pub fn content_subtype(content_type: &[u8]) -> Option<&[u8]> {
    match content_type.strip_prefix(b"application/grpc")? {
        [] => Some(b""),
        [b'+' | b';', subtype @ ..] => Some(subtype),
        _ => None,
    }
}

/// Whether `value` is the value of a binary header, one whose name ends with
/// `-bin`, as grpc-go's `decodeBinHeader` decodes it: base64, with `+` and
/// `/`, padded when its length is a multiple of four and unpadded otherwise.
/// As Go's decoder does, it ignores the bits of the last character past the
/// last byte.
pub fn is_valid_bin_value(value: &[u8]) -> bool {
    fn is_digit(byte: &u8) -> bool {
        byte.is_ascii_alphanumeric() || *byte == b'+' || *byte == b'/'
    }
    let digits = match value.len() % 4 {
        // The padding, if any, is the end of the last group of four
        0 => match value {
            [rest @ .., a, b, b'=', b'='] if is_digit(a) && is_digit(b) => rest,
            [rest @ .., a, b, c, b'='] if is_digit(a) && is_digit(b) && is_digit(c) => rest,
            _ => value,
        },
        // A last character alone carries no byte
        1 => return false,
        _ => value,
    };
    digits.iter().all(is_digit)
}

/// The most metadata that a call's header block may carry, both ways:
/// grpc-go's `defaultServerMaxHeaderListSize` and
/// `defaultClientMaxHeaderListSize`, which Oxia keeps, with no soft limit
/// below it. grpc-compio's defaults are gRPC C++'s 16 KiB, and 8 KiB from
/// which it refuses calls at random, which a large bearer token could reach.
pub(crate) const MAX_HEADER_LIST_SIZE: u32 = 16 << 20;

/// The header of the code of a call's status.
pub(crate) const GRPC_STATUS: HeaderName = HeaderName::from_static("grpc-status");
/// The header of the message of a call's status.
pub(crate) const GRPC_MESSAGE: HeaderName = HeaderName::from_static("grpc-message");
/// The header of the details of a call's status.
pub(crate) const GRPC_STATUS_DETAILS_BIN: HeaderName =
    HeaderName::from_static("grpc-status-details-bin");
