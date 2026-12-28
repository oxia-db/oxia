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

//! The section `cluster` of the configuration, which is deprecated.

use oxia_yaml::{fill_unset, null_as_default};
use serde::Deserialize;

/// Where the cluster configuration is, as Go's `ClusterOptions`. It is deprecated: the keys of
/// [`MetadataConfig`](super::MetadataConfig) say it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ClusterConfig {
    /// `configmap:<namespace>/<name>`, which `metadata.kubernetes.namespace` and
    /// `metadata.kubernetes.configName` may not contradict. The path of a file is ignored, as Go
    /// ignores it with the provider `configmap`.
    #[serde(deserialize_with = "null_as_default")]
    pub config_path: String,
}

impl ClusterConfig {
    pub(super) fn merge(&mut self, other: Self) {
        let Self { config_path } = other;
        fill_unset(&mut self.config_path, config_path);
    }
}
