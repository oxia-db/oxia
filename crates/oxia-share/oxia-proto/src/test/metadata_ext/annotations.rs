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

use std::collections::BTreeMap;

use super::*;

fn config(annotations: &[(&str, &str)]) -> ClusterConfiguration {
    let annotations = annotations.iter();
    ClusterConfiguration {
        annotations: annotations
            .map(|&(key, value)| (key.to_owned(), value.to_owned()))
            .collect(),
        ..Default::default()
    }
}

#[test]
fn test_cluster_configuration_get_confirmed_drained_data_servers() {
    let empty = ClusterConfiguration::default();
    assert_eq!(empty.confirmed_drained_data_servers().count(), 0);

    let config = config(&[(CONFIRMED_DRAINED_DATA_SERVERS, " ds-4, ,ds-5 ,")]);
    let names: Vec<_> = config.confirmed_drained_data_servers().collect();
    assert_eq!(names, ["ds-4", "ds-5"]);
}

#[test]
fn test_cluster_configuration_list_unknown_annotations() {
    let config = config(&[
        (CONFIRMED_DRAINED_DATA_SERVERS, "ds-4"),
        ("zeta", ""),
        ("confirmed-drained", "ds-5"),
    ]);
    let unknown: Vec<_> = config.unknown_annotations().collect();
    assert_eq!(unknown, ["confirmed-drained", "zeta"]);
}

#[test]
fn test_cluster_configuration_remove_confirmed_drained_data_server() {
    assert!(!ClusterConfiguration::default().remove_confirmed_drained_data_server("ds-4"));

    let mut config = config(&[
        (CONFIRMED_DRAINED_DATA_SERVERS, " ds-4, ,ds-5 ,"),
        ("other", "value"),
    ]);
    assert!(!config.remove_confirmed_drained_data_server("ds-6"));
    assert_eq!(
        config.annotations[CONFIRMED_DRAINED_DATA_SERVERS],
        " ds-4, ,ds-5 ,"
    );
    assert!(config.remove_confirmed_drained_data_server("ds-4"));
    assert_eq!(config.annotations[CONFIRMED_DRAINED_DATA_SERVERS], "ds-5");
    assert!(config.remove_confirmed_drained_data_server("ds-5"));
    assert_eq!(
        config.annotations,
        BTreeMap::from([("other".to_owned(), "value".to_owned())])
    );
}
