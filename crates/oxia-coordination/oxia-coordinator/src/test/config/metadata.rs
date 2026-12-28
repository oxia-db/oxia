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

#[test]
fn test_metadata_options_legacy_config_map_fields() {
    let yaml = "
cluster:
  configPath: configmap:oxia/oxia-config
metadata:
  providerName: configmap
  kubernetes:
    namespace: oxia
    configMapName: oxia-status
";

    let config = read(yaml, Config::default()).unwrap();

    let expected = kubernetes("oxia", "oxia-status", "oxia-config");
    assert_eq!(config.metadata.kubernetes, expected);
}

/// The path of a file isn't where the provider `configmap` looks.
#[test]
fn test_metadata_options_config_map_status_with_legacy_file_cluster_config() {
    let yaml = "
cluster:
  configPath: configs/cluster.yaml
metadata:
  providerName: configmap
  kubernetes:
    namespace: oxia
    configMapName: oxia-status
";

    let config = read(yaml, Config::default()).unwrap();

    let expected = kubernetes("oxia", "oxia-status", "oxia-cluster-config");
    assert_eq!(config.metadata.kubernetes, expected);
}

#[test]
fn test_metadata_options_apply_legacy_cluster_config_path_config_map() {
    let path = "configmap:oxia/oxia-config";
    let taken = kubernetes("oxia", "", "oxia-config");
    let conflict = |key| format!("{key} and deprecated cluster.configPath are both set");
    let invalid = "invalid cluster.configPath".to_owned();
    for (name, kubernetes, config_path, expected) in [
        (
            "fills namespace and config name",
            KubernetesConfig::default(),
            path,
            Ok(taken.clone()),
        ),
        ("keeps matching values", taken.clone(), path, Ok(taken)),
        (
            "missing name",
            KubernetesConfig::default(),
            "configmap:oxia",
            Err(invalid.clone()),
        ),
        (
            "empty namespace",
            KubernetesConfig::default(),
            "configmap:/oxia-config",
            Err(invalid.clone()),
        ),
        (
            "empty name",
            KubernetesConfig::default(),
            "configmap:oxia/",
            Err(invalid),
        ),
        (
            "namespace conflict",
            kubernetes("other", "", ""),
            path,
            Err(conflict("metadata.kubernetes.namespace")),
        ),
        (
            "config name conflict",
            kubernetes("", "", "other"),
            path,
            Err(conflict("metadata.kubernetes.configName")),
        ),
    ] {
        let mut config = MetadataConfig {
            provider_name: PROVIDER_CONFIGMAP.to_owned(),
            kubernetes,
            ..MetadataConfig::default()
        };
        match (config.set_config_path(config_path), expected) {
            (Ok(()), Ok(expected)) => assert_eq!(config.kubernetes, expected, "{name}"),
            (Err(error), Err(expected)) => {
                assert!(error.to_string().contains(&expected), "{name}: {error}");
            }
            (set, expected) => panic!("{name}: {set:?}, not {expected:?}"),
        }
    }
}

#[test]
fn test_metadata_options_apply_legacy_cluster_config_path_other_providers() {
    let mut config = MetadataConfig {
        provider_name: PROVIDER_MEMORY.to_owned(),
        ..MetadataConfig::default()
    };
    for path in ["configmap:oxia/oxia-config", "configs/cluster.yaml", ""] {
        config.set_config_path(path).unwrap();
        assert_eq!(config.kubernetes, KubernetesConfig::default(), "{path}");
    }
}

/// Go's `TestCoordinator_MultipleMetadataProviders`, in `cmd/coordinator`, too. The error of a provider
/// that isn't there says which are, and that Go's others aren't there yet.
#[test]
fn test_provider_options_validate() {
    for provider in [PROVIDER_MEMORY, PROVIDER_CONFIGMAP] {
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
    for provider in ["file", "raft", "etcd", ""] {
        let yaml = format!("metadata: {{ providerName: {provider:?} }}");
        let error = read(&yaml, Config::default()).unwrap_err();
        assert_eq!(
            error.to_string(),
            format!(
                "metadata.providerName must be one of \"configmap\", or \"memory\" for the tests, not \
                 {provider:?}: the Rust coordinator doesn't have \"file\" and \"raft\" yet"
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
    let keys = r#"{"namespace":"oxia","configMapName":"status","configName":"config"}"#;
    assert_eq!(of(keys).unwrap(), kubernetes("oxia", "status", "config"));
    let same = r#"{"namespace":"oxia","configMapName":"status","statusName":"status"}"#;
    assert_eq!(of(same).unwrap().status_name, "status");

    let error = of(r#"{"statusName":"a","configMapName":"b"}"#).unwrap_err();
    let expected =
        "metadata.kubernetes.statusName and deprecated metadata.kubernetes.configMapName";
    assert!(error.to_string().contains(expected), "{error}");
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
