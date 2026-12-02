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

use std::fmt;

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

    /// Encodes a key.
    pub fn encode(self, key: &[u8]) -> Vec<u8> {
        let mut encoded = Vec::with_capacity(key.len() + 2);
        self.append_encode(&mut encoded, key);
        encoded
    }

    /// Appends the bytes of [`encode`](Self::encode) to `dst`, so that a
    /// caller can encode its keys into one buffer instead of allocating one
    /// per key.
    pub fn append_encode(self, dst: &mut Vec<u8>, key: &[u8]) {
        match self {
            Self::Hierarchical => append_hierarchical(dst, key),
            Self::Natural => append_natural(dst, key),
        }
    }

    /// Decodes an encoded key.
    pub fn decode(self, encoded: &[u8]) -> Vec<u8> {
        match self {
            Self::Hierarchical => {
                let (level, key) = split_level(encoded);
                if level == 0 {
                    // A key without separators
                    return key.to_vec();
                }
                key.iter()
                    .map(|&b| if b == ENCODED_SEPARATOR { b'/' } else { b })
                    .collect()
            }
            Self::Natural => {
                if encoded.starts_with(ENCODED_INTERNAL_KEY_PREFIX) {
                    [b"__", &encoded[2..]].concat()
                } else {
                    encoded.to_vec()
                }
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
    pub fn prefix_ranges(self, prefix: &[u8]) -> PrefixRanges {
        let encoded = self.encode(prefix);
        PrefixRanges(match self {
            // One range per level, from the level of the prefix itself, below
            // which no key with the prefix is, to the deepest one
            Self::Hierarchical => {
                let (min_level, prefix) = split_level(&encoded);
                Ranges::Hierarchical(HierarchicalPrefixRanges {
                    min_level,
                    prefix: prefix.to_vec(),
                    prefix_end: key_region_successor(prefix),
                })
            }
            Self::Natural => Ranges::Natural(NaturalPrefixRange {
                end: key_region_successor(&encoded),
                start: encoded,
            }),
        })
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

    let mut separators = key.iter().filter(|&&b| b == b'/').count();
    if separators != 0 {
        for b in &mut dst[start + 2..] {
            if *b == b'/' {
                *b = ENCODED_SEPARATOR;
            }
        }
        if key.ends_with(b"//") {
            // The trailing separator doesn't make a new level
            separators -= 1;
        }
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

/// The smallest key that sorts after every key with the prefix, or `None` when
/// there is none: for a prefix made only of `0xff`, or an empty one.
fn key_region_successor(prefix: &[u8]) -> Option<Vec<u8>> {
    let last = prefix.iter().rposition(|&b| b != u8::MAX)?;
    let mut end = prefix[..=last].to_vec();
    end[last] += 1;
    Some(end)
}

/// Splits a key of the hierarchical encoder into its level and the rest. A key
/// too short to hold a whole level sorts first in the level its bytes start.
fn split_level(encoded: &[u8]) -> (u16, &[u8]) {
    let n = encoded.len().min(2);
    let mut level = [0; 2];
    level[..n].copy_from_slice(&encoded[..n]);
    (u16::from_be_bytes(level), &encoded[n..])
}

fn level_key(level: u16, rest: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(2 + rest.len());
    key.extend_from_slice(&level.to_be_bytes());
    key.extend_from_slice(rest);
    key
}

/// The ranges of encoded keys that hold the keys with a prefix, from
/// [`Encoder::prefix_ranges`]. The natural encoder keeps them in a single
/// range. The hierarchical encoder sorts the keys by level first, so they are
/// in one range per level, and other keys can sort between two of these
/// ranges: to visit only the keys with the prefix, an iterator has to seek from
/// one range to the next.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PrefixRanges(Ranges);

#[derive(Clone, Debug, PartialEq, Eq)]
enum Ranges {
    Natural(NaturalPrefixRange),
    Hierarchical(HierarchicalPrefixRanges),
}

impl PrefixRanges {
    /// `[lower, upper)`, from the start of the first range to the end of the
    /// last one. `upper` is `None` when the last range runs to the end of the
    /// keyspace.
    pub fn bounds(&self) -> (Vec<u8>, Option<Vec<u8>>) {
        match &self.0 {
            Ranges::Natural(r) => r.bounds(),
            Ranges::Hierarchical(r) => r.bounds(),
        }
    }

    /// Whether an encoded key within the [bounds](Self::bounds) is in one of
    /// the ranges, which means that it starts with the prefix.
    pub fn contains(&self, encoded: &[u8]) -> bool {
        match &self.0 {
            Ranges::Natural(r) => r.contains(encoded),
            Ranges::Hierarchical(r) => r.contains(encoded),
        }
    }

    /// The start of the first range after an encoded key that is in none of
    /// them, or `None` when there is no such range.
    pub fn next_start(&self, encoded: &[u8]) -> Option<Vec<u8>> {
        match &self.0 {
            Ranges::Natural(r) => r.next_start(encoded),
            Ranges::Hierarchical(r) => r.next_start(encoded),
        }
    }

    /// The end of the last range before an encoded key that is in none of
    /// them, or `None` when there is no such range.
    pub fn prev_end(&self, encoded: &[u8]) -> Option<Vec<u8>> {
        match &self.0 {
            Ranges::Natural(r) => r.prev_end(encoded),
            Ranges::Hierarchical(r) => r.prev_end(encoded),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct NaturalPrefixRange {
    start: Vec<u8>,
    end: Option<Vec<u8>>,
}

impl NaturalPrefixRange {
    fn bounds(&self) -> (Vec<u8>, Option<Vec<u8>>) {
        (self.start.clone(), self.end.clone())
    }

    fn contains(&self, encoded: &[u8]) -> bool {
        encoded.starts_with(&self.start)
    }

    fn next_start(&self, encoded: &[u8]) -> Option<Vec<u8>> {
        (encoded < self.start.as_slice()).then(|| self.start.clone())
    }

    fn prev_end(&self, encoded: &[u8]) -> Option<Vec<u8>> {
        self.end
            .as_ref()
            .filter(|end| encoded >= end.as_slice())
            .cloned()
    }
}

/// The keys with the prefix are those whose bytes after the level start with
/// the encoded prefix: one range per level, from `min_level` to the deepest.
#[derive(Clone, Debug, PartialEq, Eq)]
struct HierarchicalPrefixRanges {
    min_level: u16,
    prefix: Vec<u8>,
    prefix_end: Option<Vec<u8>>,
}

impl HierarchicalPrefixRanges {
    fn bounds(&self) -> (Vec<u8>, Option<Vec<u8>>) {
        (self.start(self.min_level), self.end(u16::MAX))
    }

    fn contains(&self, encoded: &[u8]) -> bool {
        let (_, rest) = split_level(encoded);
        rest.starts_with(&self.prefix)
    }

    /// Takes the level of the key to skip the levels without keys: the next
    /// range is in the same level when the key sorts before its range, and in
    /// the next level otherwise.
    fn next_start(&self, encoded: &[u8]) -> Option<Vec<u8>> {
        let (level, rest) = split_level(encoded);
        if level < self.min_level {
            Some(self.start(self.min_level))
        } else if rest < self.prefix.as_slice() {
            Some(self.start(level))
        } else if level < u16::MAX {
            Some(self.start(level + 1))
        } else {
            None
        }
    }

    /// Mirrors `next_start`: the previous range is in the same level when the
    /// key sorts after its range, and in the previous level otherwise.
    fn prev_end(&self, encoded: &[u8]) -> Option<Vec<u8>> {
        let (level, rest) = split_level(encoded);
        if level < self.min_level {
            None
        } else if self
            .prefix_end
            .as_ref()
            .is_some_and(|end| rest >= end.as_slice())
        {
            self.end(level)
        } else if level > self.min_level {
            self.end(level - 1)
        } else {
            None
        }
    }

    fn start(&self, level: u16) -> Vec<u8> {
        level_key(level, &self.prefix)
    }

    /// The end of the range in a level. A prefix without a successor, made
    /// only of separators, has its range run to the end of the level.
    fn end(&self, level: u16) -> Option<Vec<u8>> {
        match &self.prefix_end {
            Some(end) => Some(level_key(level, end)),
            None => (level < u16::MAX).then(|| level_key(level + 1, &[])),
        }
    }
}

#[cfg(test)]
mod tests;
