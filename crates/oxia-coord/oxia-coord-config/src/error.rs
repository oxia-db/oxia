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

//! The error of the configuration.

use oxia_yaml::CodecError;

/// Why the configuration of a coordinator is refused.
///
/// The name of a variant is the thing, then what went wrong with it.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    /// The configuration file can't be read, or isn't the YAML of a configuration.
    #[error(transparent)]
    FileInvalid(#[from] CodecError),
    /// The file has a key of the configuration before Oxia 0.17, which Go still takes.
    #[error("the key {key} was removed from the configuration: set {replacement} instead")]
    KeyRemoved {
        /// The key.
        key: &'static str,
        /// What to set instead.
        replacement: &'static str,
    },
    /// The coordinator has no name to lead under: its configuration gives a blank one.
    #[error("metadata.name must be set")]
    NameMissing,
    /// The provider of the metadata isn't one that this coordinator has, or isn't set.
    #[error(
        "metadata.providerName must be one of \"file\", \"configmap\" or \"memory\", not {0:?}: the Rust \
         coordinator doesn't have \"raft\" yet"
    )]
    ProviderInvalid(String),
    /// The namespace of the `ConfigMap`s isn't set.
    #[error("metadata.kubernetes.namespace must be set with the provider \"configmap\"")]
    NamespaceMissing,
}
