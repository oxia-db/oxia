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

//! What a namespace of the configuration has where it says nothing.

use crate::io::oxia::proto::v1::Namespace;
use crate::replication::KeySortingType;

#[cfg(test)]
#[path = "../test/metadata_ext/namespace.rs"]
mod tests;

impl Namespace {
    /// Whether its shards keep notifications, which they do unless it says no, as Go's
    /// `NotificationsEnabledOrDefault`.
    #[must_use]
    pub fn notifications_enabled_or_default(&self) -> bool {
        self.notifications_enabled.unwrap_or(true)
    }

    /// The order of its keys, whatever the case of its name, as Go's `GetKeySortingType`: `UNKNOWN` if it
    /// isn't set, and None if there is none of this name.
    #[must_use]
    pub fn key_sorting_type(&self) -> Option<KeySortingType> {
        match self.key_sorting.to_lowercase().as_str() {
            "" | "unknown" => Some(KeySortingType::UNKNOWN),
            "natural" => Some(KeySortingType::NATURAL),
            "hierarchical" => Some(KeySortingType::HIERARCHICAL),
            _ => None,
        }
    }
}
