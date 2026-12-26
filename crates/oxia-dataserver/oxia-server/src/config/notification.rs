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

//! The notifications of the shards.

use oxia_config::Duration;
use oxia_yaml::{fill_unset, null_as_default};
use serde::Deserialize;

/// The notifications of the shards, as Go's `NotificationOptions`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct NotificationConfig {
    /// How long a shard keeps its notifications.
    #[serde(deserialize_with = "null_as_default")]
    pub retention: Duration,
}

impl NotificationConfig {
    pub(super) fn merge(&mut self, other: Self) {
        let Self { retention } = other;
        fill_unset(&mut self.retention, retention);
    }

    /// Gives the keys that aren't set their default, as Go's `WithDefault`.
    pub(super) fn fill_defaults(&mut self) {
        if self.retention == Duration::ZERO {
            self.retention = Duration::from_secs(60 * 60);
        }
    }
}
