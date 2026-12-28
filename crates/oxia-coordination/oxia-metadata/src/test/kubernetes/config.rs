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

use super::*;

fn read(yaml: &str) -> Result<KubernetesConfig, serde_saphyr::Error> {
    serde_saphyr::from_str(yaml)
}

/// Go's TestK8sMetadataUnmarshalJSON.
#[test]
fn test_k8s_metadata_unmarshal_json() {
    let config =
        read(r#"{"namespace":"oxia","configMapName":"status","configName":"config"}"#).unwrap();
    let expected = KubernetesConfig {
        namespace: "oxia".to_owned(),
        status_name: "status".to_owned(),
        config_name: "config".to_owned(),
    };
    assert_eq!(config, expected);

    read(r#"{"namespace":{}}"#).unwrap_err();
    let error = read(r#"{"statusName":"a","configMapName":"b"}"#).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("kubernetes.statusName and deprecated kubernetes.configMapName"),
        "{error}"
    );
}

/// Go's TestK8sMetadataUnmarshalYAMLRejectsInvalidNode.
#[test]
fn test_k8s_metadata_unmarshal_yaml_rejects_invalid_node() {
    read("[a, b]").unwrap_err();
}

/// Go's TestK8sMetadataNameOrDefault.
#[test]
fn test_k8s_metadata_name_or_default() {
    let config = read("namespace: oxia\nstatusName:\n").unwrap();
    assert_eq!(config.status_name_or_default(), "oxia-cluster-status");
    assert_eq!(config.config_name_or_default(), "oxia-cluster-config");
}

#[test]
fn test_status_name_and_its_deprecated_name_may_agree() {
    let config = read("statusName: a\nconfigMapName: a\nconfigName: b\n").unwrap();
    assert_eq!(config.status_name_or_default(), "a");
    assert_eq!(config.config_name_or_default(), "b");
}
