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

//! The periodic tasks of a data server.

use oxia_yaml::null_as_default;
use serde::Deserialize;

use super::ChecksumSchedulerConfig;

/// The periodic tasks of a data server, as Go's `SchedulerOptions`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct SchedulerConfig {
    /// The checksums of the databases.
    #[serde(deserialize_with = "null_as_default")]
    pub checksum: ChecksumSchedulerConfig,
}

impl SchedulerConfig {
    pub(in crate::config) fn merge(&mut self, other: Self) {
        let Self { checksum } = other;
        self.checksum.merge(checksum);
    }

    /// Gives the keys that aren't set their default, as Go's `WithDefault`.
    pub(in crate::config) fn fill_defaults(&mut self) {
        self.checksum.fill_defaults();
    }
}
