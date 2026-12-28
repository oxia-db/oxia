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
use crate::error::CoordinatorError;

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
    let file = read_file(r#"{"statusName":"data/status.json","configName":"config.yaml"}"#);
    assert_eq!(file.unwrap(), of("", "data/status.json", "config.yaml"));

    for invalid in [r#"{"dir":[1]}"#, "[a, b]"] {
        let error = read_file(invalid).unwrap_err();
        assert!(
            matches!(error, CoordinatorError::FileInvalid(_)),
            "{error:?}"
        );
    }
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
