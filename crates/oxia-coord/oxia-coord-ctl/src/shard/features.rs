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

//! The features that the members of the shard support.

use oxia_coord_metadata::MetadataProvider;
use oxia_proto::io::oxia::proto::v1::ShardMetadata;

use super::ShardController;
use crate::feature::{Features, negotiate};
use crate::rpc::CoordinationProvider;

#[cfg(test)]
#[path = "../test/shard/features.rs"]
mod tests;

impl<P: MetadataProvider, C: CoordinationProvider> ShardController<P, C> {
    /// The features that every member of `shard` supports, as far as is known.
    pub(super) fn common_features(&self, shard: &ShardMetadata) -> Features {
        let members = shard.ensemble.iter();
        let supported = members.map(|m| self.owner.supported_features(m.name_or_default()));
        negotiate(&supported.map(Option::unwrap_or_default).collect::<Vec<_>>())
    }
}
