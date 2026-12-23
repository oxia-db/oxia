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

//! The headers of a stream that the Go handlers read, as `readHeader`,
//! `ReadHeaderInt64`, `readTerm` and the reads of the split hash ranges in
//! `internal_rpc_server.go`: a stream's first message may come late, or never,
//! so its shard, its namespace and its term come in headers.
//!
//! A number is read as Go's `fmt.Sscan` reads one, which takes more than the
//! digits that the clients send: spaces before it, a base prefix such as `0x`,
//! underscores between digits, and anything after it. A leading `0` makes it
//! octal, so `010` is 8.

use http::HeaderMap;
use oxia_error::{Code, Status};
use oxia_proto::io::oxia::proto::v1::HashRange;

/// The longest message of a call, in bytes: Go's `MaxGrpcFrameSize`.
pub const MAX_GRPC_FRAME_SIZE: usize = 256 * 1024 * 1024;

/// The header with the term of a replication stream: Go's `MetadataTerm`.
pub const METADATA_TERM: &str = "term";

/// The header with the namespace of a stream: Go's `MetadataNamespace`.
pub const METADATA_NAMESPACE: &str = "namespace";

/// The header with the shard of a stream: Go's `MetadataShardId`.
pub const METADATA_SHARD_ID: &str = "shard-id";

/// The header with the first hash of a split child.
pub const METADATA_SPLIT_HASH_RANGE_MIN: &str = "split-hash-range-min";

/// The header with the last hash of a split child.
pub const METADATA_SPLIT_HASH_RANGE_MAX: &str = "split-hash-range-max";

/// The header with the first hash of the parent of a split child.
pub const METADATA_SPLIT_PARENT_HASH_RANGE_MIN: &str = "split-parent-hash-range-min";

/// The header with the last hash of the parent of a split child.
pub const METADATA_SPLIT_PARENT_HASH_RANGE_MAX: &str = "split-parent-hash-range-max";

/// The header with the id of the instance that a call of the internal port
/// comes from: Go's `MetadataInstanceId`.
pub const METADATA_INSTANCE_ID: &str = "instance-id";

/// The value of the header `key`, which `metadata` must have once, as Go's
/// `readHeader`.
pub fn read_header<'a>(
    metadata: &'a HeaderMap,
    key: &'static str,
) -> Result<&'a [u8], MetadataError> {
    let mut values = metadata.get_all(key).iter();
    match (values.next(), values.next()) {
        (None, _) => Err(MetadataError::Missing(key)),
        (Some(value), None) => Ok(value.as_bytes()),
        (Some(_), Some(_)) => Err(MetadataError::Repeated(key)),
    }
}

/// The integer in the header `key`, which `metadata` must have once, as Go's
/// `ReadHeaderInt64`.
pub fn read_header_int64(metadata: &HeaderMap, key: &'static str) -> Result<i64, MetadataError> {
    let value = read_header(metadata, key)?;
    scan_int64(value).map_err(MetadataError::Integer)
}

/// The term of a replication stream, as Go's `readTerm`: -1 when `metadata`
/// has none, as from a leader of a version before the header, which the
/// follower takes without checking it.
pub fn read_term(metadata: &HeaderMap) -> Result<i64, MetadataError> {
    if !metadata.contains_key(METADATA_TERM) {
        return Ok(-1);
    }
    read_header_int64(metadata, METADATA_TERM)
}

/// The hash range that a split child keeps, as Go's `readSplitHashRange`:
/// None when the stream doesn't come from a split.
pub fn read_split_hash_range(metadata: &HeaderMap) -> Result<Option<HashRange>, MetadataError> {
    read_hash_range(
        metadata,
        "split hash range",
        METADATA_SPLIT_HASH_RANGE_MIN,
        METADATA_SPLIT_HASH_RANGE_MAX,
    )
}

/// The hash range of the parent of a split child, as Go's
/// `readSplitParentHashRange`: None from a coordinator that predates it.
pub fn read_split_parent_hash_range(
    metadata: &HeaderMap,
) -> Result<Option<HashRange>, MetadataError> {
    read_hash_range(
        metadata,
        "split parent hash range",
        METADATA_SPLIT_PARENT_HASH_RANGE_MIN,
        METADATA_SPLIT_PARENT_HASH_RANGE_MAX,
    )
}

/// The hash range `name` in the headers `min_key` and `max_key`, as Go's
/// `readHashRange`: None unless `metadata` has both, and the first value of
/// each counts.
fn read_hash_range(
    metadata: &HeaderMap,
    name: &'static str,
    min_key: &'static str,
    max_key: &'static str,
) -> Result<Option<HashRange>, MetadataError> {
    let (Some(min), Some(max)) = (metadata.get(min_key), metadata.get(max_key)) else {
        return Ok(None);
    };
    let bound = |which, value: &[u8]| {
        scan_uint32(value).map_err(|source| MetadataError::HashRangeBound {
            name,
            which,
            value: String::from_utf8_lossy(value).into_owned(),
            source,
        })
    };
    let min = bound("min", min.as_bytes())?;
    let max = bound("max", max.as_bytes())?;
    if min > max {
        return Err(MetadataError::ReversedHashRange { name, min, max });
    }
    Ok(Some(HashRange {
        min,
        max,
        ..Default::default()
    }))
}

/// Why a header of a stream is refused.
///
/// The messages are Go's, but for the quoting of a header's value: Go's `%q`
/// and Rust's `{:?}` quote a printable value alike, and escape the others each
/// their own way.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum MetadataError {
    /// The header is missing.
    #[error("Request must include '{0}' metadata field")]
    Missing(&'static str),
    /// The header comes more than once.
    #[error("Request must include '{0}' metadata field only once")]
    Repeated(&'static str),
    /// The header isn't an integer.
    #[error("{0}")]
    Integer(ScanError),
    /// A bound of a hash range isn't a 32-bit unsigned integer.
    #[error("invalid {name} {which} {value:?}: {source}")]
    HashRangeBound {
        /// The hash range.
        name: &'static str,
        /// `min` or `max`.
        which: &'static str,
        /// The value of the header.
        value: String,
        /// Why it isn't one.
        source: ScanError,
    },
    /// The lowest hash of a hash range is above its highest.
    #[error("invalid {name}: min {min} is greater than max {max}")]
    ReversedHashRange {
        /// The hash range.
        name: &'static str,
        /// Its lowest hash.
        min: u32,
        /// Its highest hash.
        max: u32,
    },
}

impl From<MetadataError> for Status {
    /// The status that grpc-go answers a handler's error with, which is no
    /// gRPC status: `Unknown`, with its message, and no details.
    fn from(error: MetadataError) -> Self {
        Status::new(Code::Unknown, error.to_string())
    }
}

/// Why Go's `fmt.Sscan` reads no integer.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ScanError {
    /// Nothing but spaces, or a sign: Go's `io.EOF`.
    #[error("EOF")]
    Eof,
    /// No digit where the integer starts.
    #[error("expected integer")]
    ExpectedInteger,
    /// The digits aren't an integer, as Go's `strconv` says, of the function
    /// that parsed them.
    #[error("strconv.{function}: parsing {token:?}: invalid syntax")]
    Syntax {
        /// `ParseInt` or `ParseUint`.
        function: &'static str,
        /// The sign, the prefix and the digits that it read.
        token: String,
    },
    /// The integer is outside the 64 bits of the function that parsed it.
    #[error("strconv.{function}: parsing {token:?}: value out of range")]
    Range {
        /// `ParseInt` or `ParseUint`.
        function: &'static str,
        /// The sign, the prefix and the digits that it read.
        token: String,
    },
    /// The integer is outside the 32 bits of a `uint32`.
    #[error("unsigned integer overflow on token {0}")]
    UnsignedOverflow(String),
}

/// The `int64` at the start of `value`, as Go's `fmt.Sscan` reads one.
fn scan_int64(value: &[u8]) -> Result<i64, ScanError> {
    const FUNCTION: &str = "ParseInt";
    let token = scan_token(value, true)?;
    let (negative, digits) = match token {
        [b'-', digits @ ..] => (true, digits),
        [b'+', digits @ ..] => (false, digits),
        digits => (false, digits),
    };
    // As Go's `ParseInt`, which parses the digits as `ParseUint`, and takes
    // its errors but for the range, which it checks itself
    let magnitude = match parse_uint(digits) {
        Ok(magnitude) => magnitude,
        Err(ParseError::Syntax) => return Err(syntax(FUNCTION, token)),
        Err(ParseError::Range) => u64::MAX,
    };
    let limit = 1 << 63;
    if magnitude > limit || (magnitude == limit && !negative) {
        return Err(ScanError::Range {
            function: FUNCTION,
            token: ascii(token),
        });
    }
    // -2^63 is its own negation
    let magnitude = magnitude as i64;
    Ok(if negative {
        magnitude.wrapping_neg()
    } else {
        magnitude
    })
}

/// The `uint32` at the start of `value`, as Go's `fmt.Sscan` reads one: with
/// no sign.
fn scan_uint32(value: &[u8]) -> Result<u32, ScanError> {
    const FUNCTION: &str = "ParseUint";
    let token = scan_token(value, false)?;
    let value = parse_uint(token).map_err(|error| match error {
        ParseError::Syntax => syntax(FUNCTION, token),
        ParseError::Range => ScanError::Range {
            function: FUNCTION,
            token: ascii(token),
        },
    })?;
    u32::try_from(value).map_err(|_| ScanError::UnsignedOverflow(ascii(token)))
}

/// The token of the integer at the start of `value`, as Go's `fmt.Sscan`
/// takes it for its verb `%v`: past the spaces, a sign if `signed`, then a
/// base prefix, then the digits of its base and underscores.
fn scan_token(value: &[u8], signed: bool) -> Result<&[u8], ScanError> {
    const DECIMAL: &[u8] = b"0123456789_";
    const BINARY: &[u8] = b"01_";
    const OCTAL: &[u8] = b"01234567_";
    const HEXADECIMAL: &[u8] = b"0123456789aAbBcCdDeEfF_";

    let value = skip_spaces(value);
    if value.is_empty() {
        return Err(ScanError::Eof);
    }
    let sign = usize::from(signed && matches!(value[0], b'+' | b'-'));
    // A leading 0 is a digit already, of the base that a letter after it
    // names, else octal
    let (prefix, digits) = match &value[sign..] {
        [b'0', b'b' | b'B', ..] => (2, BINARY),
        [b'0', b'o' | b'O', ..] => (2, OCTAL),
        [b'0', b'x' | b'X', ..] => (2, HEXADECIMAL),
        [b'0', ..] => (1, OCTAL),
        _ => (0, DECIMAL),
    };
    let start = sign + prefix;
    let len = value[start..]
        .iter()
        .take_while(|byte| digits.contains(byte))
        .count();
    if prefix == 0 && len == 0 {
        return Err(if start == value.len() {
            ScanError::Eof
        } else {
            ScanError::ExpectedInteger
        });
    }
    Ok(&value[..start + len])
}

/// `value` past the spaces that Go's `fmt.Sscan` skips, newlines included:
/// those of `fmt`'s `isSpace`, in UTF-8.
fn skip_spaces(mut value: &[u8]) -> &[u8] {
    loop {
        let len = match value {
            [b'\t'..=b'\r' | b' ', ..] => 1,
            // U+0085 and U+00A0
            [0xc2, 0x85 | 0xa0, ..] => 2,
            // U+1680, U+2000 to U+200A, U+2028, U+2029, U+202F, U+205F and
            // U+3000
            [0xe1, 0x9a, 0x80, ..]
            | [0xe2, 0x80, 0x80..=0x8a | 0xa8 | 0xa9 | 0xaf, ..]
            | [0xe2, 0x81, 0x9f, ..]
            | [0xe3, 0x80, 0x80, ..] => 3,
            _ => return value,
        };
        value = &value[len..];
    }
}

/// Why Go's `strconv.ParseUint` refuses a token.
enum ParseError {
    Syntax,
    Range,
}

/// The integer of `token`, unsigned, as Go's `strconv.ParseUint(token, 0,
/// 64)`: its base from its prefix, and underscores between its digits.
fn parse_uint(token: &[u8]) -> Result<u64, ParseError> {
    let (base, digits) = match token {
        [b'0', prefix, _, ..] if prefix.eq_ignore_ascii_case(&b'b') => (2, &token[2..]),
        [b'0', prefix, _, ..] if prefix.eq_ignore_ascii_case(&b'o') => (8, &token[2..]),
        [b'0', prefix, _, ..] if prefix.eq_ignore_ascii_case(&b'x') => (16, &token[2..]),
        [b'0', digits @ ..] => (8, digits),
        digits => (10, digits),
    };
    let mut underscores = false;
    let mut value: u64 = 0;
    for &byte in digits {
        if byte == b'_' {
            underscores = true;
            continue;
        }
        let digit = char::from(byte).to_digit(base).ok_or(ParseError::Syntax)?;
        value = value
            .checked_mul(u64::from(base))
            .and_then(|value| value.checked_add(u64::from(digit)))
            .ok_or(ParseError::Range)?;
    }
    if underscores && !underscores_ok(token) {
        return Err(ParseError::Syntax);
    }
    Ok(value)
}

/// Whether each underscore of `token`, whose other bytes after its base
/// prefix are digits, is between two digits, or between the prefix and a
/// digit, as Go's `underscoreOK`.
fn underscores_ok(token: &[u8]) -> bool {
    // Its prefix counts as a digit, which a prefix of two bytes is to Go
    // here, where `ParseUint` needs a digit after it
    let (mut after_digit, digits) = match token {
        [b'0', prefix, digits @ ..] if b"bBoOxX".contains(prefix) => (true, digits),
        digits => (false, digits),
    };
    for &byte in digits {
        if byte == b'_' && !after_digit {
            return false;
        }
        after_digit = byte != b'_';
    }
    digits.last() != Some(&b'_')
}

fn syntax(function: &'static str, token: &[u8]) -> ScanError {
    ScanError::Syntax {
        function,
        token: ascii(token),
    }
}

/// `token`, which holds only ASCII.
fn ascii(token: &[u8]) -> String {
    token.iter().copied().map(char::from).collect()
}

#[cfg(test)]
#[path = "test/headers.rs"]
mod tests;
