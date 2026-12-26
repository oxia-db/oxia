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

//! The behaviors that are rolled out with a flag.

use oxia_yaml::fill_unset;
use serde::Deserialize;

#[cfg(test)]
#[path = "../test/config/feature_flags.rs"]
mod tests;

/// The behaviors that are rolled out with a flag, as Go's
/// `FeatureFlagsOptions`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct FeatureFlagsConfig {
    /// Whether the public port refuses the calls for the shards of another
    /// node. When it isn't set, it does.
    pub authority_validation: Option<bool>,
}

impl FeatureFlagsConfig {
    pub(super) fn merge(&mut self, other: Self) {
        let Self {
            authority_validation,
        } = other;
        fill_unset(&mut self.authority_validation, authority_validation);
    }

    /// Gives the keys that aren't set their default, as Go's `WithDefault`.
    pub(super) fn fill_defaults(&mut self) {
        self.authority_validation = Some(self.is_authority_validation_enabled());
    }

    /// Whether the public port refuses the calls for the shards of another
    /// node, as Go's `IsAuthorityValidationEnabled`.
    #[must_use]
    pub fn is_authority_validation_enabled(&self) -> bool {
        self.authority_validation.unwrap_or(true)
    }
}
