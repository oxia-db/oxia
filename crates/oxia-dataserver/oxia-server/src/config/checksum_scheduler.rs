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

//! The checksums of the databases.

use oxia_config::Duration;
use oxia_yaml::{fill_unset, null_as_default};
use serde::Deserialize;

/// The checksums of the databases, as Go's `ChecksumSchedulerOptions`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct ChecksumSchedulerConfig {
    /// How often a shard records the checksum of its database. A negative
    /// interval turns it off; zero is the default, as in Go.
    #[serde(deserialize_with = "null_as_default")]
    pub interval: Duration,
}

impl ChecksumSchedulerConfig {
    pub(super) fn merge(&mut self, other: Self) {
        let Self { interval } = other;
        fill_unset(&mut self.interval, interval);
    }

    /// Gives the keys that aren't set their default, as Go's `WithDefault`.
    pub(super) fn fill_defaults(&mut self) {
        if self.interval == Duration::ZERO {
            self.interval = Duration::from_secs(5 * 60);
        }
    }
}
