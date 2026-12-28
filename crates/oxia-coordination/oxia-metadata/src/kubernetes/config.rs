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

//! Where the documents are on Kubernetes.

use oxia_yaml::null_as_default;
use serde::Deserialize;

#[cfg(test)]
#[path = "../test/kubernetes/config.rs"]
mod tests;

/// Where the documents are on Kubernetes, as Go's `K8sMetadata`, with the keys of its configuration.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(try_from = "Keys")]
pub struct KubernetesConfig {
    /// The namespace of the `ConfigMap`s and of the Lease.
    pub namespace: String,
    /// The name of the `ConfigMap` of the cluster status, and of the Lease. When it's empty,
    /// `oxia-cluster-status`.
    pub status_name: String,
    /// The name of the `ConfigMap` of the cluster configuration. When it's empty, `oxia-cluster-config`.
    pub config_name: String,
}

impl KubernetesConfig {
    /// The name of the `ConfigMap` of the cluster status, as Go's `StatusNameOrDefault`.
    pub(super) fn status_name_or_default(&self) -> &str {
        match self.status_name.as_str() {
            "" => "oxia-cluster-status",
            name => name,
        }
    }

    /// The name of the `ConfigMap` of the cluster configuration, as Go's `ConfigNameOrDefault`.
    pub(super) fn config_name_or_default(&self) -> &str {
        match self.config_name.as_str() {
            "" => "oxia-cluster-config",
            name => name,
        }
    }
}

/// The keys of the configuration, as Go's `k8sMetadataCompat`.
#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct Keys {
    #[serde(deserialize_with = "null_as_default")]
    namespace: String,
    #[serde(deserialize_with = "null_as_default")]
    status_name: String,
    #[serde(deserialize_with = "null_as_default")]
    config_name: String,
    /// The deprecated name of `status_name`, which the Helm chart sets.
    #[serde(deserialize_with = "null_as_default")]
    config_map_name: String,
}

impl TryFrom<Keys> for KubernetesConfig {
    type Error = &'static str;

    fn try_from(keys: Keys) -> Result<Self, Self::Error> {
        let mut status_name = keys.status_name;
        if status_name.is_empty() {
            status_name = keys.config_map_name;
        } else if !keys.config_map_name.is_empty() && status_name != keys.config_map_name {
            return Err(
                "kubernetes.statusName and deprecated kubernetes.configMapName are both set with \
                 different values",
            );
        }
        Ok(Self {
            namespace: keys.namespace,
            status_name,
            config_name: keys.config_name,
        })
    }
}
