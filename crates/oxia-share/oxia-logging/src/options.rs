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

//! The options of the logs of a server, from `oxiad/common/option`.

use oxia_yaml::{fill_unset, null_as_default};
use serde::Deserialize;

use crate::DEFAULT_LOG_LEVEL;

#[cfg(test)]
#[path = "test/options.rs"]
mod tests;

/// The logs of a server, as Go's `LogOptions`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct LogOptions {
    /// The least level of what is logged, such as `info`.
    #[serde(deserialize_with = "null_as_default")]
    pub level: String,
}

impl LogOptions {
    /// Gives the options that aren't set the values of `other`, as [`fill_unset`] does.
    pub fn merge(&mut self, other: Self) {
        let Self { level } = other;
        fill_unset(&mut self.level, level);
    }

    /// Gives the options that aren't set their default, as Go's `WithDefault`.
    pub fn fill_defaults(&mut self) {
        if self.level.is_empty() {
            self.level = DEFAULT_LOG_LEVEL.as_str().to_ascii_lowercase();
        }
    }
}
