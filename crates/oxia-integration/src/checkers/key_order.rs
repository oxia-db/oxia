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

//! Oxia's order of keys: the order of the hierarchical encoder
//! (`common/compare/encode.go`), in which a shard lists its keys and bounds
//! its ranges.
//!
//! Written from the Go encoder's rules, apart from `oxia_common::compare`, so
//! that a bug of the server's encoder shows up as a violation instead of
//! being shared by the checker.

use std::cmp::Ordering;

/// Keys under it are internal; they sort after every other key.
const INTERNAL_KEY_PREFIX: &str = "__oxia/";

/// The deepest level the encoder records.
const MAX_LEVEL: u16 = (1 << 15) - 1;

/// The bit that marks an internal key's level.
const INTERNAL_LEVEL_BIT: u16 = 1 << 15;

/// Compares two keys in Oxia's order: first by level, the number of `/` in
/// the key (a trailing `//` counts once), then byte by byte with `/` above
/// every other byte.
#[must_use]
pub fn compare(left: &str, right: &str) -> Ordering {
    level(left)
        .cmp(&level(right))
        .then_with(|| encoded_bytes(left).cmp(encoded_bytes(right)))
}

/// Whether `key` lies in `[min, max)` in Oxia's order.
#[must_use]
pub fn in_range(key: &str, min: &str, max: &str) -> bool {
    compare(min, key).is_le() && compare(key, max).is_lt()
}

fn level(key: &str) -> u16 {
    let mut separators = key.bytes().filter(|&b| b == b'/').count();
    if key.ends_with("//") {
        // The trailing separator doesn't make a new level
        separators -= 1;
    }
    let mut level = u16::try_from(separators)
        .unwrap_or(MAX_LEVEL)
        .min(MAX_LEVEL);
    if key.starts_with(INTERNAL_KEY_PREFIX) {
        level |= INTERNAL_LEVEL_BIT;
    }
    level
}

fn encoded_bytes(key: &str) -> impl Iterator<Item = u8> + '_ {
    // UTF-8 never holds 0xff, so it is above every byte of another key
    key.bytes().map(|b| if b == b'/' { 0xff } else { b })
}

#[cfg(test)]
mod tests;
