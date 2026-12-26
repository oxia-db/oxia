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

//! The escaping of a path segment, as Go's `net/url` does it with `PathEscape`
//! and `PathUnescape`. The shadow keys of the ephemeral records, and the keys
//! of the entries of the secondary indexes, hold the key of a record escaped
//! this way: one escaped differently would be another key.

/// The hexadecimal digits of an escaped byte, in upper case, as Go writes them.
const HEX_DIGITS: &[u8; 16] = b"0123456789ABCDEF";

/// Appends `segment` to `out`, escaped as Go's `url.PathEscape` escapes it: the
/// letters, the digits and `$&+-.:=@_~` as they are, and every other byte as
/// `%` and its two hexadecimal digits. An escaped segment has no '/'.
pub fn path_escape(segment: &[u8], out: &mut Vec<u8>) {
    for &byte in segment {
        if byte.is_ascii_alphanumeric() || b"$&+-.:=@_~".contains(&byte) {
            out.push(byte);
        } else {
            out.extend_from_slice(&[
                b'%',
                HEX_DIGITS[usize::from(byte >> 4)],
                HEX_DIGITS[usize::from(byte & 0xf)],
            ]);
        }
    }
}

/// Appends `escaped` to `out`, unescaped as Go's `url.PathUnescape` unescapes
/// it: each `%` and the two hexadecimal digits after it, in either case, as
/// the byte they give, and every other byte as it is. Returns `None`, with
/// `out` partly written, when a `%` isn't followed by two hexadecimal digits.
pub fn path_unescape(escaped: &[u8], out: &mut Vec<u8>) -> Option<()> {
    let mut bytes = escaped.iter();
    while let Some(&byte) = bytes.next() {
        if byte == b'%' {
            let high = hex_value(bytes.next())?;
            let low = hex_value(bytes.next())?;
            out.push(high << 4 | low);
        } else {
            out.push(byte);
        }
    }
    Some(())
}

/// The value of the hexadecimal digit `digit`, if it is one.
fn hex_value(digit: Option<&u8>) -> Option<u8> {
    let value = char::from(*digit?).to_digit(16)?;
    Some(value as u8)
}

#[cfg(test)]
#[path = "../test/encoding/url.rs"]
mod tests;
