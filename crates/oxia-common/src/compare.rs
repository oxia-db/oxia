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

//! The encodings of a record's key in a shard's database, from
//! `common/compare/encode.go`. Each makes the bytewise order of the encoded
//! keys the order in which Oxia lists them, and keeps the internal keys in a
//! region of their own.
//!
//! A key is bytes, not a string: the Go server stores the bytes a client sent
//! without checking that they are UTF-8, and the Rust server has to read them.
//!
//! Every key that a shard reads or writes goes through here, so nothing
//! allocates once its buffers have room (D39). A call that makes new bytes
//! writes them into a buffer of the caller's, which it reuses from one key to
//! the next, and a call whose result is the key it was given returns that key,
//! without copying it.

use std::fmt;
use std::ops::Range;

use crate::constant::INTERNAL_KEY_PREFIX;

/// A `/` as the hierarchical encoder stores it, so that it sorts after every
/// other byte.
const ENCODED_SEPARATOR: u8 = 0xff;

/// The top bit of the hierarchical encoder's level, set on an internal key.
const INTERNAL_KEYS_BIT_MARKER: u16 = 1 << 15;

/// The deepest level the hierarchical encoder can record. The level shares its
/// two bytes with the internal-key marker, so it has to stay below it.
const MAX_SEPARATOR_COUNT: u16 = INTERNAL_KEYS_BIT_MARKER - 1;

/// Where the internal keys start with the hierarchical encoder. The marker bit
/// sorts them after every other key, so they run to the end of the keyspace.
const HIERARCHICAL_INTERNAL_KEY_START: &[u8] = &[(INTERNAL_KEYS_BIT_MARKER >> 8) as u8];

/// What the natural encoder puts in place of the first two bytes of an
/// internal key.
const ENCODED_INTERNAL_PREFIX: u8 = 0xff;

/// The internal key prefix, as the natural encoder stores it.
const ENCODED_INTERNAL_KEY_PREFIX: &[u8] = b"\xff\xffoxia/";

/// The smallest key after every key that starts with
/// [`ENCODED_INTERNAL_KEY_PREFIX`].
const ENCODED_INTERNAL_KEY_PREFIX_SUCCESSOR: &[u8] = b"\xff\xffoxia0";

/// An encoding of keys. A shard's database records the [name](Self::name) of
/// its encoding in the file `oxia-key-encoding-format`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Encoder {
    /// Sorts the keys of a level together, so that the children of a path
    /// are next to each other: two bytes, big-endian, that count the `/` of
    /// the key, then the key with every `/` replaced by `0xff`. The count
    /// leaves out a trailing `//`'s last separator, stops at 32,767, and has
    /// its top bit set for an internal key, which sorts every internal key
    /// after the others.
    Hierarchical,
    /// Stores the key as it is, except an internal key, whose first two bytes
    /// are replaced by `0xff 0xff`. Otherwise the internal keys would sort
    /// among the ASCII ones, and a `DeleteRange("A", "Z")` would delete them.
    Natural,
}

impl Encoder {
    /// The encoder that [`name`](Self::name) calls `name`.
    pub fn from_name(name: &str) -> Result<Self, UnknownEncoder> {
        match name {
            "hierarchical" => Ok(Self::Hierarchical),
            "natural" => Ok(Self::Natural),
            _ => Err(UnknownEncoder(name.to_owned())),
        }
    }

    /// The name of the encoding, as a shard's database records it.
    pub fn name(self) -> &'static str {
        match self {
            Self::Hierarchical => "hierarchical",
            Self::Natural => "natural",
        }
    }

    /// Encodes a key: `key` itself when the encoding leaves it unchanged, as
    /// the natural one does a user key, or else the bytes it writes into
    /// `buf`, after clearing it.
    #[must_use = "the encoding may be the key itself, and not in `buf`"]
    pub fn encode<'a>(self, key: &'a [u8], buf: &'a mut Vec<u8>) -> &'a [u8] {
        if self == Self::Natural && !key.starts_with(INTERNAL_KEY_PREFIX) {
            return key;
        }
        buf.clear();
        self.append_encoded(buf, key);
        buf
    }

    /// Decodes an encoded key: the key in `encoded` when the encoding left it
    /// unchanged, or else the bytes it writes into `buf`, after clearing it.
    #[must_use = "the key may be in `encoded`, and not in `buf`"]
    pub fn decode<'a>(self, encoded: &'a [u8], buf: &'a mut Vec<u8>) -> &'a [u8] {
        match self {
            Self::Hierarchical => {
                let (level, key) = split_level(encoded);
                if level == 0 {
                    // A key without separators
                    return key;
                }
                buf.clear();
                buf.extend_from_slice(key);
                for b in buf.iter_mut() {
                    // Without a branch, so that the loop is vectorized
                    *b = if *b == ENCODED_SEPARATOR { b'/' } else { *b };
                }
                buf
            }
            Self::Natural => {
                if !encoded.starts_with(ENCODED_INTERNAL_KEY_PREFIX) {
                    return encoded;
                }
                buf.clear();
                buf.extend_from_slice(encoded);
                buf[..2].copy_from_slice(&INTERNAL_KEY_PREFIX[..2]);
                buf
            }
        }
    }

    /// Whether an encoded key is an internal key.
    pub fn is_internal_key(self, encoded: &[u8]) -> bool {
        match self {
            Self::Hierarchical => encoded.first().is_some_and(|b| b & 0x80 != 0),
            Self::Natural => encoded.starts_with(ENCODED_INTERNAL_KEY_PREFIX),
        }
    }

    /// The encoded half-open range `[start, end)` that holds every internal
    /// key. It is contiguous, so an iterator can seek past it in one jump.
    ///
    /// `end` is `None` when the range runs to the end of the keyspace, which
    /// lets an upper bound leave it out. So it is with the hierarchical
    /// encoder, but not with the natural one, where a user key is stored as it
    /// is and can sort after the internal keys.
    pub fn internal_key_range(self) -> (&'static [u8], Option<&'static [u8]>) {
        match self {
            Self::Hierarchical => (HIERARCHICAL_INTERNAL_KEY_START, None),
            Self::Natural => (
                ENCODED_INTERNAL_KEY_PREFIX,
                Some(ENCODED_INTERNAL_KEY_PREFIX_SUCCESSOR),
            ),
        }
    }

    /// Where the keys that start with `prefix` are among the encoded keys.
    ///
    /// A scan builds them once: they allocate once, for their bounds, and
    /// nothing after.
    pub fn prefix_ranges(self, prefix: &[u8]) -> PrefixRanges {
        // Room for both bounds, neither of which is longer than the encoded
        // prefix, so that the buffer never grows
        let mut bounds = Vec::with_capacity(2 * (prefix.len() + 2));
        self.append_encoded(&mut bounds, prefix);
        let lower_len = bounds.len();
        let upper = match self {
            Self::Hierarchical => {
                // The end of the range in the deepest level
                bounds.extend_from_slice(&u16::MAX.to_be_bytes());
                if append_successor(&mut bounds, 2..lower_len) {
                    Some(lower_len)
                } else {
                    bounds.truncate(lower_len);
                    None
                }
            }
            Self::Natural => append_successor(&mut bounds, 0..lower_len).then_some(lower_len),
        };
        PrefixRanges {
            encoder: self,
            bounds,
            upper,
        }
    }

    fn append_encoded(self, dst: &mut Vec<u8>, key: &[u8]) {
        match self {
            Self::Hierarchical => append_hierarchical(dst, key),
            Self::Natural => append_natural(dst, key),
        }
    }
}

/// The error of [`Encoder::from_name`] for a name that no encoder has.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnknownEncoder(String);

impl fmt::Display for UnknownEncoder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "unknown encoder {}", self.0)
    }
}

impl std::error::Error for UnknownEncoder {}

fn append_hierarchical(dst: &mut Vec<u8>, key: &[u8]) {
    let start = dst.len();
    dst.extend_from_slice(&[0, 0]);
    dst.extend_from_slice(key);

    // Replaces the separators and counts them in one pass, without a branch,
    // so that the loop is vectorized
    let mut separators = 0;
    for b in &mut dst[start + 2..] {
        let is_separator = *b == b'/';
        separators += usize::from(is_separator);
        *b = if is_separator { ENCODED_SEPARATOR } else { *b };
    }
    if key.ends_with(b"//") {
        // The trailing separator doesn't make a new level
        separators -= 1;
    }

    // A key deeper than the level can count shares the deepest level, rather
    // than wrapping into the internal keys' region
    let mut level = separators.min(usize::from(MAX_SEPARATOR_COUNT)) as u16;
    if key.starts_with(INTERNAL_KEY_PREFIX) {
        level |= INTERNAL_KEYS_BIT_MARKER;
    }
    dst[start..start + 2].copy_from_slice(&level.to_be_bytes());
}

fn append_natural(dst: &mut Vec<u8>, key: &[u8]) {
    let start = dst.len();
    dst.extend_from_slice(key);
    if key.starts_with(INTERNAL_KEY_PREFIX) {
        dst[start..start + 2].fill(ENCODED_INTERNAL_PREFIX);
    }
}

/// Appends to `buf` the smallest key that sorts after every key that starts
/// with `buf[prefix]`, and returns whether there is one: there is none for a
/// prefix made only of `0xff`, or an empty one.
fn append_successor(buf: &mut Vec<u8>, prefix: Range<usize>) -> bool {
    let Some(last) = buf[prefix.clone()].iter().rposition(|&b| b != u8::MAX) else {
        return false;
    };
    buf.extend_from_within(prefix.start..=prefix.start + last);
    let end = buf.len() - 1;
    buf[end] += 1;
    true
}

/// Splits a key of the hierarchical encoder into its level and the rest. A key
/// too short to hold a whole level sorts first in the level its bytes start.
fn split_level(encoded: &[u8]) -> (u16, &[u8]) {
    let n = encoded.len().min(2);
    let mut level = [0; 2];
    level[..n].copy_from_slice(&encoded[..n]);
    (u16::from_be_bytes(level), &encoded[n..])
}

/// Writes into `buf`, after clearing it, the key of a level followed by `rest`.
fn level_key<'a>(buf: &'a mut Vec<u8>, level: u16, rest: &[u8]) -> &'a [u8] {
    buf.clear();
    buf.extend_from_slice(&level.to_be_bytes());
    buf.extend_from_slice(rest);
    buf
}

/// The ranges of encoded keys that hold the keys with a prefix, from
/// [`Encoder::prefix_ranges`]. The natural encoder keeps them in a single
/// range. The hierarchical encoder sorts the keys by level first, so they are
/// in one range per level, and other keys can sort between two of these
/// ranges: to visit only the keys with the prefix, an iterator has to seek from
/// one range to the next.
///
/// With the hierarchical encoder, the lower bound is the encoded prefix, its
/// level then its bytes, and the upper bound is the deepest level followed by
/// the successor of those bytes: the methods read the prefix and its successor
/// from the bounds, rather than keep copies.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PrefixRanges {
    encoder: Encoder,
    /// The lower bound, then the upper bound when there is one.
    bounds: Vec<u8>,
    /// Where the upper bound starts in `bounds`, when there is one.
    upper: Option<usize>,
}

impl PrefixRanges {
    /// `[lower, upper)`, from the start of the first range to the end of the
    /// last one. `upper` is `None` when the last range runs to the end of the
    /// keyspace.
    pub fn bounds(&self) -> (&[u8], Option<&[u8]>) {
        match self.upper {
            Some(at) => (&self.bounds[..at], Some(&self.bounds[at..])),
            None => (&self.bounds, None),
        }
    }

    /// Whether an encoded key within the [bounds](Self::bounds) is in one of
    /// the ranges, which means that it starts with the prefix.
    pub fn contains(&self, encoded: &[u8]) -> bool {
        let (lower, _) = self.bounds();
        match self.encoder {
            Encoder::Hierarchical => split_level(encoded).1.starts_with(&lower[2..]),
            Encoder::Natural => encoded.starts_with(lower),
        }
    }

    /// The start of the first range after an encoded key that is in none of
    /// them, or `None` when there is no such range. It is written into `buf`,
    /// after clearing it, unless it is the lower bound.
    #[must_use = "the start may be the lower bound, and not in `buf`"]
    pub fn next_start<'a>(&'a self, encoded: &[u8], buf: &'a mut Vec<u8>) -> Option<&'a [u8]> {
        let (lower, _) = self.bounds();
        match self.encoder {
            Encoder::Natural => (encoded < lower).then_some(lower),
            // Takes the level of the key to skip the levels without keys: the
            // next range is in the same level when the key sorts before its
            // range, and in the next level otherwise
            Encoder::Hierarchical => {
                let (min_level, prefix) = split_level(lower);
                let (level, rest) = split_level(encoded);
                if level < min_level {
                    Some(lower)
                } else if rest < prefix {
                    Some(level_key(buf, level, prefix))
                } else if level < u16::MAX {
                    Some(level_key(buf, level + 1, prefix))
                } else {
                    None
                }
            }
        }
    }

    /// The end of the last range before an encoded key that is in none of
    /// them, or `None` when there is no such range. It is written into `buf`,
    /// after clearing it, unless it is the upper bound.
    #[must_use = "the end may be the upper bound, and not in `buf`"]
    pub fn prev_end<'a>(&'a self, encoded: &[u8], buf: &'a mut Vec<u8>) -> Option<&'a [u8]> {
        let (lower, upper) = self.bounds();
        match self.encoder {
            Encoder::Natural => upper.filter(|&upper| encoded >= upper),
            // Mirrors `next_start`: the previous range is in the same level
            // when the key sorts after its range, and in the previous level
            // otherwise
            Encoder::Hierarchical => {
                let (min_level, _) = split_level(lower);
                let (level, rest) = split_level(encoded);
                if level < min_level {
                    return None;
                }
                match upper.map(|upper| &upper[2..]) {
                    Some(prefix_end) if rest >= prefix_end => {
                        Some(level_key(buf, level, prefix_end))
                    }
                    Some(prefix_end) if level > min_level => {
                        Some(level_key(buf, level - 1, prefix_end))
                    }
                    // A prefix without a successor, made only of separators,
                    // has its range run to the end of the level
                    None if level > min_level => Some(level_key(buf, level, &[])),
                    _ => None,
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
