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
//! A number is its decimal digits, as every client sends it. Go's `fmt.Sscan`
//! takes more, such as a base prefix, or `010` for 8.

use std::num::ParseIntError;
use std::str::FromStr;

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
    #[error("invalid '{key}' metadata field: {source}")]
    Integer {
        /// The header.
        key: &'static str,
        /// Why it isn't one.
        source: ParseIntError,
    },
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
        source: ParseIntError,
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

fn parse<T: FromStr<Err = ParseIntError>>(value: &[u8]) -> Result<T, ParseIntError> {
    // Not UTF-8, no digits either
    std::str::from_utf8(value).unwrap_or("?").parse()
}

#[cfg(test)]
#[path = "test/headers.rs"]
mod tests;
