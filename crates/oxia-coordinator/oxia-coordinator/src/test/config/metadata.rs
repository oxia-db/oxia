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

use super::super::tests::read;
use super::*;
use crate::config::Config;

#[test]
fn test_metadata_options_name() {
    let yaml = "
metadata:
  name: coordinator-0
  providerName: memory
";

    let config = read(yaml, Config::default()).unwrap();

    assert_eq!(config.metadata.name, "coordinator-0");
}

#[test]
fn test_metadata_options_default_name() {
    let config = read("metadata: { providerName: memory }", Config::default()).unwrap();

    assert!(!config.metadata.name.is_empty());
}

#[test]
fn test_metadata_options_validate_rejects_empty_name() {
    let yaml = "metadata: { name: '  ', providerName: memory }";

    let error = read(yaml, Config::default()).unwrap_err();

    assert!(matches!(error, CoordinatorError::NameMissing), "{error:?}");
}

/// Go's `TestCoordinator_MultipleMetadataProviders`, in `cmd/coordinator`, too. The error of a provider
/// that isn't there says which are, and that `raft` isn't yet.
#[test]
fn test_provider_options_validate() {
    for provider in [PROVIDER_FILE, PROVIDER_MEMORY, PROVIDER_CONFIGMAP] {
        let yaml =
            format!("metadata: {{ providerName: {provider}, kubernetes: {{ namespace: oxia }} }}");
        let config = read(&yaml, Config::default()).unwrap();
        assert_eq!(config.metadata.provider_name, provider);
    }

    let yaml = "metadata: { providerName: configmap }";
    let error = read(yaml, Config::default()).unwrap_err();
    assert!(
        matches!(error, CoordinatorError::NamespaceMissing),
        "{error:?}"
    );
    for provider in ["raft", "etcd", ""] {
        let yaml = format!("metadata: {{ providerName: {provider:?} }}");
        let error = read(&yaml, Config::default()).unwrap_err();
        assert_eq!(
            error.to_string(),
            format!(
                "metadata.providerName must be one of \"file\", \"configmap\" or \"memory\", not \
                 {provider:?}: the Rust coordinator doesn't have \"raft\" yet"
            )
        );
    }
    // Without a file, nor a flag
    let error = Config::default().complete().unwrap_err();
    assert!(
        matches!(&error, CoordinatorError::ProviderInvalid(provider) if provider.is_empty()),
        "{error:?}"
    );
}

/// Go's `TestK8sMetadataUnmarshalJSON`, in YAML, which JSON is.
#[test]
fn test_k8s_metadata_unmarshal_yaml() {
    let of = |kubernetes: &str| {
        let yaml = format!("metadata: {{ providerName: configmap, kubernetes: {kubernetes} }}");
        read(&yaml, Config::default()).map(|config| config.metadata.kubernetes)
    };
    let keys = r#"{"namespace":"oxia","statusName":"status","configName":"config"}"#;
    assert_eq!(of(keys).unwrap(), kubernetes("oxia", "status", "config"));
    of("[a, b]").unwrap_err();
}

#[test]
fn test_k8s_metadata_name_or_default() {
    let mut config = MetadataConfig::default();
    config.fill_defaults();
    let expected = kubernetes("", "oxia-cluster-status", "oxia-cluster-config");
    assert_eq!(config.kubernetes, expected);
}

fn kubernetes(namespace: &str, status_name: &str, config_name: &str) -> KubernetesConfig {
    KubernetesConfig {
        namespace: namespace.to_owned(),
        status_name: status_name.to_owned(),
        config_name: config_name.to_owned(),
    }
}
