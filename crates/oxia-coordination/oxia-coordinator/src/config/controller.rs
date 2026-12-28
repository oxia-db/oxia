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

//! The connections of the coordinator to the data servers.

use oxia_tls::TlsOptions;
use oxia_yaml::null_as_default;
use serde::Deserialize;

/// The connections of the coordinator to the data servers, as Go's `ControllerOptions`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct ControllerConfig {
    /// Their TLS.
    #[serde(deserialize_with = "null_as_default")]
    pub tls: TlsOptions,
}

impl ControllerConfig {
    pub(super) fn merge(&mut self, other: Self) {
        let Self { tls } = other;
        self.tls.merge(tls);
    }
}
