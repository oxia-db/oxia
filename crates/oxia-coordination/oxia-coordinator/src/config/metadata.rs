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

//! The section `metadata` of the configuration: where a coordinator keeps the cluster configuration and
//! the cluster status, and its name.

use oxia_yaml::{fill_unset, null_as_default};
use rustix::system::uname;
use serde::Deserialize;

use super::FileConfig;
use crate::error::CoordinatorError;

#[cfg(test)]
#[path = "../test/config/metadata.rs"]
mod tests;

/// The provider that keeps the metadata in two files, for a coordinator that runs alone.
pub const PROVIDER_FILE: &str = "file";

/// The provider that keeps the metadata in two `ConfigMap`s of Kubernetes.
pub const PROVIDER_CONFIGMAP: &str = "configmap";

/// The provider that keeps the metadata in memory, for the tests: they end with the coordinator.
pub const PROVIDER_MEMORY: &str = "memory";

/// What the deprecated `cluster.configPath` starts with if it names a `ConfigMap`.
const CONFIGMAP_PREFIX: &str = "configmap:";

/// Where a coordinator keeps the cluster configuration and the cluster status, and its name, as Go's
/// `MetadataOptions`. The coordinators that keep them in the same place elect one of them, which alone
/// manages the cluster.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct MetadataConfig {
    /// The name of the coordinator in the election, which no other has, and which it keeps when it
    /// restarts, such as the name of its pod. By default, that of its host.
    #[serde(deserialize_with = "null_as_default")]
    pub name: String,
    /// Where they are: [`PROVIDER_FILE`], [`PROVIDER_CONFIGMAP`] or [`PROVIDER_MEMORY`]. It has no default.
    #[serde(deserialize_with = "null_as_default")]
    pub provider_name: String,
    /// Of the provider [`PROVIDER_FILE`].
    #[serde(deserialize_with = "null_as_default")]
    pub file: FileConfig,
    /// Of the provider [`PROVIDER_CONFIGMAP`].
    #[serde(deserialize_with = "null_as_default")]
    pub kubernetes: KubernetesConfig,
}

/// The `ConfigMap`s of the metadata, as Go's `K8sMetadata`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(try_from = "KubernetesKeys")]
pub struct KubernetesConfig {
    /// Their namespace, which has no default.
    pub namespace: String,
    /// The name of the one of the cluster status, whose deprecated key is `configMapName`.
    pub status_name: String,
    /// The name of the one of the cluster configuration.
    pub config_name: String,
}

/// The keys of a [`KubernetesConfig`].
#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct KubernetesKeys {
    #[serde(deserialize_with = "null_as_default")]
    namespace: String,
    #[serde(deserialize_with = "null_as_default")]
    status_name: String,
    #[serde(deserialize_with = "null_as_default")]
    config_name: String,
    #[serde(deserialize_with = "null_as_default")]
    config_map_name: String,
}

impl TryFrom<KubernetesKeys> for KubernetesConfig {
    type Error = CoordinatorError;

    fn try_from(keys: KubernetesKeys) -> Result<Self, CoordinatorError> {
        let mut status_name = keys.status_name;
        fill_from_deprecated(
            &mut status_name,
            &keys.config_map_name,
            "metadata.kubernetes.statusName",
            "metadata.kubernetes.configMapName",
        )?;
        Ok(KubernetesConfig {
            namespace: keys.namespace,
            status_name,
            config_name: keys.config_name,
        })
    }
}

/// Gives the `value` of `key` that of the key that it replaces, `deprecated`, unless it is set.
fn fill_from_deprecated(
    value: &mut String,
    other: &str,
    key: &'static str,
    deprecated: &'static str,
) -> Result<(), CoordinatorError> {
    if !value.is_empty() && !other.is_empty() && value != other {
        return Err(CoordinatorError::KeyConflict { key, deprecated });
    }
    fill_unset(value, other.to_owned());
    Ok(())
}

impl MetadataConfig {
    pub(super) fn merge(&mut self, other: Self) {
        let Self {
            name,
            provider_name,
            file,
            kubernetes:
                KubernetesConfig {
                    namespace,
                    status_name,
                    config_name,
                },
        } = other;
        fill_unset(&mut self.name, name);
        fill_unset(&mut self.provider_name, provider_name);
        // Whole: a name of the flags may not be in the directory of the file. In Go too, the section replaces
        // the flags
        fill_unset(&mut self.file, file);
        fill_unset(&mut self.kubernetes.namespace, namespace);
        fill_unset(&mut self.kubernetes.status_name, status_name);
        fill_unset(&mut self.kubernetes.config_name, config_name);
    }

    /// Takes where the cluster configuration is from the deprecated `cluster.configPath`, as Go's
    /// `ApplyLegacyClusterConfigPath`: a file, or `configmap:<namespace>/<name>`.
    pub(super) fn set_config_path(&mut self, config_path: &str) -> Result<(), CoordinatorError> {
        let config_map = config_path.strip_prefix(CONFIGMAP_PREFIX);
        let config_map = match (self.provider_name.as_str(), config_map) {
            (PROVIDER_CONFIGMAP, Some(config_map)) => config_map,
            (PROVIDER_FILE, None) => return self.file.set_config_path(config_path.as_ref()),
            (PROVIDER_FILE, Some(_)) => {
                return Err(CoordinatorError::ConfigPathNotFile(config_path.to_owned()));
            }
            _ => return Ok(()),
        };
        let (namespace, name) = config_map
            .split_once('/')
            .filter(|(namespace, name)| !namespace.is_empty() && !name.is_empty())
            .ok_or_else(|| CoordinatorError::ConfigPathInvalid(config_path.to_owned()))?;
        fill_from_deprecated(
            &mut self.kubernetes.namespace,
            namespace,
            "metadata.kubernetes.namespace",
            "cluster.configPath",
        )?;
        fill_from_deprecated(
            &mut self.kubernetes.config_name,
            name,
            "metadata.kubernetes.configName",
            "cluster.configPath",
        )
    }

    pub(super) fn fill_defaults(&mut self) {
        if self.name.is_empty() {
            self.name = uname().nodename().to_string_lossy().into_owned();
        }
        self.file.fill_defaults();
        if self.kubernetes.status_name.is_empty() {
            self.kubernetes.status_name = "oxia-cluster-status".to_owned();
        }
        if self.kubernetes.config_name.is_empty() {
            self.kubernetes.config_name = "oxia-cluster-config".to_owned();
        }
    }

    pub(super) fn validate(&self) -> Result<(), CoordinatorError> {
        if self.name.trim().is_empty() {
            return Err(CoordinatorError::NameMissing);
        }
        match self.provider_name.as_str() {
            PROVIDER_CONFIGMAP if self.kubernetes.namespace.is_empty() => {
                Err(CoordinatorError::NamespaceMissing)
            }
            PROVIDER_FILE | PROVIDER_CONFIGMAP | PROVIDER_MEMORY => Ok(()),
            other => Err(CoordinatorError::ProviderInvalid(other.to_owned())),
        }
    }
}
