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

//! The messages of `common/proto`, and of the files of googleapis and gRPC that
//! Oxia uses, generated at build time by buffa (D41), in one module per
//! protobuf package.
//!
//! Each message has an owned type, and a view, in the package's
//! `__buffa::view`, that borrows its bytes from the buffer that it was decoded
//! from. The string fields are bytes, since Go doesn't check that they are
//! UTF-8 and a key can be any bytes, except in the coordinator's files:
//! `metadata.proto`, whose documents are stored with protobuf's JSON mapping,
//! and `admin.proto`, its service, and in those of googleapis and gRPC, whose
//! strings Go checks. A field that a message doesn't know is kept, and written
//! back, as Go does.

#[allow(missing_docs)]
mod generated {
    include!(concat!(env!("OUT_DIR"), "/protos.rs"));
}

pub use generated::*;

impl replication::KeySortingType {
    /// The order of the keys in the shards of a namespace with this key
    /// sorting, as the clients are told, as Go's `ToKeySorting`: the data
    /// servers keep the keys in hierarchical order when the key sorting is not
    /// set.
    #[must_use]
    pub fn to_key_sorting(self) -> io::oxia::proto::v1::KeySorting {
        match self {
            replication::KeySortingType::NATURAL => {
                io::oxia::proto::v1::KeySorting::KEY_SORTING_NATURAL
            }
            _ => io::oxia::proto::v1::KeySorting::KEY_SORTING_HIERARCHICAL,
        }
    }
}

#[cfg(test)]
mod tests;

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
#[cfg(all(test, not(target_env = "msvc")))]
#[global_allocator]
static ALLOCATOR: oxia_runtime::allocation::Jemalloc = oxia_runtime::allocation::Jemalloc;
