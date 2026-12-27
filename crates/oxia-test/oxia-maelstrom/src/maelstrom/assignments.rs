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

//! The leader that the shard assignments name, as Go's `assignments.go`.

use oxia_config_old::DEFAULT_NAMESPACE;

use crate::proto::io::oxia::proto::v1::ShardAssignments;

#[cfg(test)]
#[path = "../test/maelstrom/assignments.rs"]
mod tests;

/// The leader of the first shard of the default namespace in `assignments`,
/// the one shard of a Maelstrom run, or None if they name none.
#[must_use]
pub fn default_namespace_leader(assignments: &ShardAssignments) -> Option<&str> {
    let namespace = assignments.namespaces.get(DEFAULT_NAMESPACE)?;
    let leader = &namespace.assignments.first()?.leader;
    (!leader.is_empty()).then_some(leader.as_str())
}
