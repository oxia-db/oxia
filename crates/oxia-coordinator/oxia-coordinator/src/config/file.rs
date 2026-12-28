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

//! The files of the provider `file`, in the section `metadata` of the configuration.

use std::path::PathBuf;

use oxia_yaml::null_as_default;
use serde::Deserialize;

#[cfg(test)]
#[path = "../test/config/file.rs"]
mod tests;

/// The files of the metadata, as Go's `FileMetadata`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct FileConfig {
    /// Their directory. Without one, their names are paths, from the working directory.
    #[serde(deserialize_with = "null_as_default")]
    pub dir: PathBuf,
    /// The name of the one of the cluster status.
    #[serde(deserialize_with = "null_as_default")]
    pub status_name: PathBuf,
    /// The name of the one of the cluster configuration.
    #[serde(deserialize_with = "null_as_default")]
    pub config_name: PathBuf,
}

impl FileConfig {
    pub(super) fn fill_defaults(&mut self) {
        if self.status_name.as_os_str().is_empty() {
            self.status_name = "cluster-status.json".into();
        }
        if self.config_name.as_os_str().is_empty() {
            self.config_name = "cluster.yaml".into();
        }
    }
}
