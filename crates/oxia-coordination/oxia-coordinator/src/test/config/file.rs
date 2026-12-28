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
use crate::config::{Config, MetadataConfig, PROVIDER_FILE};

#[test]
fn test_metadata_options_new_file_dir_defaults_names() {
    let file = read_file("{ dir: metadata }").unwrap();
    let expected = of("metadata", "cluster-status.json", "cluster.yaml");
    assert_eq!(file, expected);
}

#[test]
fn test_metadata_options_file_defaults_status_path_without_dir() {
    for unset in ["", "{}"] {
        let file = read_file(unset).unwrap();
        assert_eq!(file, of("", "cluster-status.json", "cluster.yaml"));
    }
}

#[test]
fn test_metadata_options_legacy_file_fields() {
    let yaml = "
cluster:
  configPath: configs/cluster.yaml
metadata:
  providerName: file
  file:
    path: data/cluster-status.json
";

    let config = read(yaml, Config::default()).unwrap();

    let expected = of("", "data/cluster-status.json", "configs/cluster.yaml");
    assert_eq!(config.metadata.file, expected);
    // A complete configuration stays as it is
    assert_eq!(config.clone().complete().unwrap(), config);
}

/// As in Go, the section of the file replaces that of the flags: the default of the flag of the status is a
/// path, which isn't one in the directory of the file.
#[test]
fn test_file_replaces_the_flags() {
    let mut flags = Config::default();
    flags.metadata.file = of("", "data/cluster-status.json", "");

    let yaml = "metadata: { providerName: file, file: { dir: metadata } }";
    let config = read(yaml, flags.clone()).unwrap();
    let expected = of("metadata", "cluster-status.json", "cluster.yaml");
    assert_eq!(config.metadata.file, expected);

    let config = read("metadata: { providerName: file }", flags).unwrap();
    let expected = of("", "data/cluster-status.json", "cluster.yaml");
    assert_eq!(config.metadata.file, expected);
}

/// Go's `TestFileMetadataUnmarshalJSON`, in YAML, which JSON is.
#[test]
fn test_file_metadata_unmarshal_yaml() {
    let file = read_file(r#"{"path":"data/status.json","configName":"config.yaml"}"#).unwrap();
    assert_eq!(file, of("", "data/status.json", "config.yaml"));

    for invalid in [r#"{"dir":[1]}"#, "[a, b]"] {
        let error = read_file(invalid).unwrap_err();
        assert!(
            matches!(error, CoordinatorError::FileInvalid(_)),
            "{error:?}"
        );
    }
}

#[test]
fn test_file_metadata_apply_compat_path() {
    for (keys, expected) in [
        ("{ dir: data, path: data/status.json }", Ok(())),
        // Another spelling of the same path
        ("{ dir: data/, path: ./data//status.json }", Ok(())),
        (
            "{ dir: data, path: data/status.json, statusName: status.json }",
            Ok(()),
        ),
        (
            "{ dir: other, path: data/status.json }",
            Err("metadata.file.dir"),
        ),
        (
            "{ dir: data, path: data/status.json, statusName: other.json }",
            Err("metadata.file.statusName"),
        ),
        (
            "{ path: data/status.json, statusName: other.json }",
            Err("metadata.file.statusName"),
        ),
    ] {
        match (read_file(keys), expected) {
            (Ok(file), Ok(())) => {
                assert_eq!(file, of("data", "status.json", "cluster.yaml"), "{keys}");
            }
            (Err(error), Err(key)) => {
                let expected = format!("{key} and deprecated metadata.file.path are both set");
                assert!(error.to_string().contains(&expected), "{keys}: {error}");
            }
            (file, expected) => panic!("{keys}: {file:?}, not {expected:?}"),
        }
    }
}

/// Go's `TestMetadataOptionsRejectLegacyClusterConfigConflict` too.
#[test]
fn test_file_metadata_apply_legacy_config_path() {
    let path = "configs/cluster.yaml";
    for (dir, config_name, expected) in [
        ("configs", "", Ok("cluster.yaml")),
        ("configs", "cluster.yaml", Ok("cluster.yaml")),
        ("", "configs/cluster.yaml", Ok(path)),
        ("", "", Ok(path)),
        ("configs", "other.yaml", Err("metadata.file.configName")),
        ("other", "", Err("metadata.file.dir")),
        ("", "other.yaml", Err("metadata.file.configName")),
    ] {
        let mut config = MetadataConfig {
            provider_name: PROVIDER_FILE.to_owned(),
            file: of(dir, "", config_name),
            ..MetadataConfig::default()
        };
        match (config.set_config_path(path), expected) {
            (Ok(()), Ok(expected)) => assert_eq!(config.file, of(dir, "", expected)),
            (Err(CoordinatorError::KeyConflict { key, deprecated }), Err(expected)) => {
                assert_eq!((key, deprecated), (expected, "cluster.configPath"));
            }
            (set, expected) => panic!("{dir} {config_name}: {set:?}, not {expected:?}"),
        }
    }
}

#[test]
fn test_metadata_options_apply_legacy_cluster_config_path_file_rejects_config_map() {
    let mut config = MetadataConfig {
        provider_name: PROVIDER_FILE.to_owned(),
        ..MetadataConfig::default()
    };
    let error = config.set_config_path("configmap:oxia/oxia-config");
    let error = error.unwrap_err().to_string();
    assert!(error.contains("must be the path of a file"), "{error}");
}

/// The section `file` of the configuration, with the `keys`.
fn read_file(keys: &str) -> Result<FileConfig, CoordinatorError> {
    let yaml = format!("metadata: {{ providerName: file, file: {keys} }}");
    read(&yaml, Config::default()).map(|config| config.metadata.file)
}

fn of(dir: &str, status_name: &str, config_name: &str) -> FileConfig {
    FileConfig {
        dir: dir.into(),
        status_name: status_name.into(),
        config_name: config_name.into(),
    }
}
