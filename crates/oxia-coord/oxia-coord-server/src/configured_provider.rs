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

//! The provider of the metadata that the configuration names.

use oxia_async::CancellationToken;
use oxia_coord_metadata::error::MetadataError;
#[cfg(not(compio_sim))]
use oxia_coord_metadata::{ApiServer, KubernetesConfig, KubernetesProvider};
use oxia_coord_metadata::{
    Document, FileConfig, FileProvider, MemoryProvider, MemoryStore, MetadataProvider, Version,
    Versioned,
};

#[cfg(not(compio_sim))]
use oxia_coord_config::PROVIDER_CONFIGMAP;
use oxia_coord_config::{MetadataConfig, PROVIDER_FILE, PROVIDER_MEMORY};

#[cfg(test)]
#[path = "test/configured_provider.rs"]
mod tests;

/// The provider of the metadata that the configuration names, as that of Go's `Factory`.
#[derive(Debug)]
pub enum ConfiguredProvider {
    /// In two files.
    File(FileProvider),
    /// In two `ConfigMap`s. Not in a simulated build, where there is no Kubernetes.
    #[cfg(not(compio_sim))]
    Kubernetes(KubernetesProvider),
    /// In memory: a new cluster, without a configuration, each time that the coordinator starts.
    Memory(MemoryProvider),
}

impl ConfiguredProvider {
    /// The provider that `config` names, in the context `ctx`.
    ///
    /// # Errors
    ///
    /// The directories of the files can't be made, or this process isn't in a pod of Kubernetes, or the
    /// provider isn't one that this build has.
    pub fn try_new(ctx: CancellationToken, config: &MetadataConfig) -> Result<Self, MetadataError> {
        match config.provider_name.as_str() {
            PROVIDER_FILE => {
                let files = FileConfig {
                    directory: config.file.dir.clone(),
                    status_name: config.file.status_name.clone(),
                    config_name: config.file.config_name.clone(),
                };
                let provider = FileProvider::try_new(ctx, &files, &config.name)?;
                Ok(ConfiguredProvider::File(provider))
            }
            #[cfg(not(compio_sim))]
            PROVIDER_CONFIGMAP => {
                let config_maps = KubernetesConfig {
                    namespace: config.kubernetes.namespace.clone(),
                    status_name: config.kubernetes.status_name.clone(),
                    config_name: config.kubernetes.config_name.clone(),
                };
                let server = ApiServer::from_pod()?;
                let provider =
                    KubernetesProvider::try_new(ctx, server, &config_maps, &config.name)?;
                Ok(ConfiguredProvider::Kubernetes(provider))
            }
            PROVIDER_MEMORY => {
                let provider = MemoryProvider::new(&MemoryStore::new(), &config.name);
                Ok(ConfiguredProvider::Memory(provider))
            }
            other => Err(MetadataError::ProviderFailed(format!(
                "this build has no metadata provider {other:?}"
            ))),
        }
    }
}

impl MetadataProvider for ConfiguredProvider {
    async fn load<D: Document>(&self) -> Result<Versioned<D>, MetadataError> {
        match self {
            ConfiguredProvider::File(provider) => provider.load().await,
            #[cfg(not(compio_sim))]
            ConfiguredProvider::Kubernetes(provider) => provider.load().await,
            ConfiguredProvider::Memory(provider) => provider.load().await,
        }
    }

    async fn store<D: Document>(
        &self,
        document: &D,
        version: &Version,
    ) -> Result<Version, MetadataError> {
        match self {
            ConfiguredProvider::File(provider) => provider.store(document, version).await,
            #[cfg(not(compio_sim))]
            ConfiguredProvider::Kubernetes(provider) => provider.store(document, version).await,
            ConfiguredProvider::Memory(provider) => provider.store(document, version).await,
        }
    }

    async fn config_changed(&self) {
        match self {
            ConfiguredProvider::File(provider) => provider.config_changed().await,
            #[cfg(not(compio_sim))]
            ConfiguredProvider::Kubernetes(provider) => provider.config_changed().await,
            ConfiguredProvider::Memory(provider) => provider.config_changed().await,
        }
    }

    async fn become_leader(&self) -> Result<(), MetadataError> {
        match self {
            ConfiguredProvider::File(provider) => provider.become_leader().await,
            #[cfg(not(compio_sim))]
            ConfiguredProvider::Kubernetes(provider) => provider.become_leader().await,
            ConfiguredProvider::Memory(provider) => provider.become_leader().await,
        }
    }

    async fn leadership_lost(&self) {
        match self {
            ConfiguredProvider::File(provider) => provider.leadership_lost().await,
            #[cfg(not(compio_sim))]
            ConfiguredProvider::Kubernetes(provider) => provider.leadership_lost().await,
            ConfiguredProvider::Memory(provider) => provider.leadership_lost().await,
        }
    }

    fn leader(&self) -> Option<String> {
        match self {
            ConfiguredProvider::File(provider) => provider.leader(),
            #[cfg(not(compio_sim))]
            ConfiguredProvider::Kubernetes(provider) => provider.leader(),
            ConfiguredProvider::Memory(provider) => provider.leader(),
        }
    }

    async fn close(&self) {
        match self {
            ConfiguredProvider::File(provider) => provider.close().await,
            #[cfg(not(compio_sim))]
            ConfiguredProvider::Kubernetes(provider) => provider.close().await,
            ConfiguredProvider::Memory(provider) => provider.close().await,
        }
    }
}
