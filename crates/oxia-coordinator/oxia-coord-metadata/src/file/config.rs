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

//! Where the documents are in files.

use std::path::PathBuf;

/// Where the documents are in files, as Go's `FileMetadata`.
///
/// The default is the names that Go gives them, in the working directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileConfig {
    /// The directory of the files. An empty path is the working directory.
    pub directory: PathBuf,
    /// The name of the file of the cluster status in the directory, or its absolute path. The coordinator
    /// that leads writes it, and locks it.
    pub status_name: PathBuf,
    /// The name of the file of the cluster configuration in the directory, or its absolute path.
    pub config_name: PathBuf,
}

impl Default for FileConfig {
    fn default() -> Self {
        FileConfig {
            directory: PathBuf::new(),
            // It holds YAML, despite its name
            status_name: "cluster-status.json".into(),
            config_name: "cluster.yaml".into(),
        }
    }
}
