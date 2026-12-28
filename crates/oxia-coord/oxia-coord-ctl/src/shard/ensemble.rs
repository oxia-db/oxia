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

//! The ensemble of the shard.

use oxia_proto::io::oxia::proto::v1::DataServerIdentity;

#[cfg(test)]
#[path = "../test/shard/ensemble.rs"]
mod tests;

/// Whether the two are the same data server, whatever their addresses, as Go's `MatchDataServer`.
pub(super) fn is_same(a: &DataServerIdentity, b: &DataServerIdentity) -> bool {
    a.name_or_default() == b.name_or_default()
}
