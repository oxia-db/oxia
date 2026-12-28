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

use std::path::{Component, Path, PathBuf};

use oxia_yaml::null_as_default;
use serde::Deserialize;

use crate::error::CoordinatorError;

#[cfg(test)]
#[path = "../test/config/file.rs"]
mod tests;

/// The files of the metadata, as Go's `FileMetadata`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(try_from = "FileKeys")]
pub struct FileConfig {
    /// Their directory. Without one, their names are paths, from the working directory.
    pub dir: PathBuf,
    /// The name of the one of the cluster status. Its deprecated key is `path`, which has the whole path.
    pub status_name: PathBuf,
    /// The name of the one of the cluster configuration.
    pub config_name: PathBuf,
}

/// The keys of a [`FileConfig`].
#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct FileKeys {
    #[serde(deserialize_with = "null_as_default")]
    dir: PathBuf,
    #[serde(deserialize_with = "null_as_default")]
    status_name: PathBuf,
    #[serde(deserialize_with = "null_as_default")]
    config_name: PathBuf,
    #[serde(deserialize_with = "null_as_default")]
    path: PathBuf,
}

impl TryFrom<FileKeys> for FileConfig {
    type Error = CoordinatorError;

    fn try_from(keys: FileKeys) -> Result<Self, CoordinatorError> {
        let mut status_name = keys.status_name;
        fill_from_path(
            &mut status_name,
            &keys.dir,
            &keys.path,
            "metadata.file.statusName",
            "metadata.file.path",
        )?;
        Ok(FileConfig {
            dir: keys.dir,
            status_name,
            config_name: keys.config_name,
        })
    }
}

impl FileConfig {
    /// Takes the name of the cluster configuration from the deprecated `cluster.configPath`, its path.
    pub(super) fn set_config_path(&mut self, path: &Path) -> Result<(), CoordinatorError> {
        fill_from_path(
            &mut self.config_name,
            &self.dir,
            path,
            "metadata.file.configName",
            "cluster.configPath",
        )
    }

    pub(super) fn fill_defaults(&mut self) {
        if self.status_name.as_os_str().is_empty() {
            self.status_name = "cluster-status.json".into();
        }
        if self.config_name.as_os_str().is_empty() {
            self.config_name = "cluster.yaml".into();
        }
    }
}

/// Gives the `name` of a file, whose key is `key`, that of the `path` of the key that it replaces,
/// `deprecated`, unless it is set. Both then have to be the same file, in `dir`, if there is one.
fn fill_from_path(
    name: &mut PathBuf,
    dir: &Path,
    path: &Path,
    key: &'static str,
    deprecated: &'static str,
) -> Result<(), CoordinatorError> {
    if path.as_os_str().is_empty() {
        return Ok(());
    }
    let mut key = key;
    if name.as_os_str().is_empty() {
        key = "metadata.file.dir";
        *name = match path.file_name() {
            Some(file_name) if !dir.as_os_str().is_empty() => file_name.into(),
            _ => path.to_owned(),
        };
    }
    let in_dir = dir.join(&*name);
    let of_name = in_dir.components().filter(|c| *c != Component::CurDir);
    let of_path = path.components().filter(|c| *c != Component::CurDir);
    if of_name.eq(of_path) {
        Ok(())
    } else {
        Err(CoordinatorError::KeyConflict { key, deprecated })
    }
}
