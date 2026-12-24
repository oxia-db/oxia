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
//! A number is its decimal digits, as every client and server sends it. Go's
//! `fmt.Sscan` takes more, such as a base prefix, or `010` for 8.

use std::num::ParseIntError;
use std::str::FromStr;

use http::HeaderMap;
use oxia_proto::io::oxia::proto::v1::HashRange;

use crate::error::MetadataError;

/// The header of the instance of the cluster that a call of the internal port
/// is for.
pub const METADATA_INSTANCE_ID: &str = "instance-id";

/// The header of the term of a replication stream.
pub const METADATA_TERM: &str = "term";

/// The header of the namespace of a stream.
pub const METADATA_NAMESPACE: &str = "namespace";

/// The header of the shard of a stream.
pub const METADATA_SHARD_ID: &str = "shard-id";

/// The header of the lowest hash that a split child keeps.
pub const METADATA_SPLIT_HASH_RANGE_MIN: &str = "split-hash-range-min";

/// The header of the highest hash that a split child keeps.
pub const METADATA_SPLIT_HASH_RANGE_MAX: &str = "split-hash-range-max";

/// The header of the lowest hash of the parent of a split child.
pub const METADATA_SPLIT_PARENT_HASH_RANGE_MIN: &str = "split-parent-hash-range-min";

/// The header of the highest hash of the parent of a split child.
pub const METADATA_SPLIT_PARENT_HASH_RANGE_MAX: &str = "split-parent-hash-range-max";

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
    parse(value).map_err(|source| MetadataError::Integer { key, source })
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
        parse(value).map_err(|source| MetadataError::HashRangeBound {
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

/// The integer whose decimal digits are `value`.
fn parse<T: FromStr<Err = ParseIntError>>(value: &[u8]) -> Result<T, ParseIntError> {
    // A value that isn't UTF-8 isn't digits either
    std::str::from_utf8(value).unwrap_or("?").parse()
}

#[cfg(test)]
#[path = "test/headers.rs"]
mod tests;
