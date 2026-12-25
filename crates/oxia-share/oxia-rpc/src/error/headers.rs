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

//! Why a header of a stream is refused.

use std::num::ParseIntError;

use oxia_error::{Code, Status};

/// Why a header of a stream is refused.
///
/// The messages are Go's, but for why a number isn't one, and for the quoting
/// of a header's value: Go's `%q` and Rust's `{:?}` quote a printable value
/// alike, and escape the others each their own way.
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

#[cfg(test)]
#[path = "../test/error/headers.rs"]
mod tests;
