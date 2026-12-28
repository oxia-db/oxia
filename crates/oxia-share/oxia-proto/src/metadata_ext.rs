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

use oxia_ds_key::compare::Encoder;

use crate::{io, replication};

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

/// The encoding of the keys of a database with this key sorting, or None for one that isn't set,
/// which leaves a database in its own.
///
/// It is here and not beside [`Encoder`], as the crates of the shards name no type of the
/// coordinator.
impl From<replication::KeySortingType> for Option<Encoder> {
    fn from(key_sorting: replication::KeySortingType) -> Self {
        match key_sorting {
            replication::KeySortingType::NATURAL => Some(Encoder::Natural),
            replication::KeySortingType::HIERARCHICAL => Some(Encoder::Hierarchical),
            replication::KeySortingType::UNKNOWN => None,
        }
    }
}

#[cfg(test)]
#[path = "test/metadata_ext.rs"]
mod tests;
