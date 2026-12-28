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
use std::path::Path;
use std::time::Duration;

use oxia_proto::io::oxia::proto::v1::{
    NamespaceStatus, ShardMetadata, ShardStatus, SplitMetadata, SplitPhase,
};
use oxia_proto::replication::KeySortingType;
use serde::Deserialize;
use serde_json::Value;

use super::*;

/// The documents that Go's codec_test.go writes, with the JSON of what they hold.
const GO: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../oxiad/common/metadata/codec/testdata"
);

/// The same documents as written here, which Go's `TestDocumentsFromRust` reads. To write them again,
/// run the tests with `UPDATE_GOLDEN=1`.
const RUST: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/testdata/document");

/// Go's TestDocumentsGolden: the documents with a value in every field, and the empty ones.
#[test]
fn test_documents_golden() {
    check_documents::<ClusterConfiguration>(&["configuration", "configuration_empty"]);
    check_documents::<ClusterStatus>(&["status", "status_empty"]);
}

fn check_documents<D: Document>(names: &[&str]) {
    for name in names {
        let json: Value = serde_json::from_str(&read(GO, &format!("{name}.json"))).unwrap();
        let document: D = serde_json::from_value(json.clone()).unwrap();
        // Every field that Go has is in the message
        assert_eq!(serde_json::to_value(&document).unwrap(), json, "{name}");

        let written_by_go = read(GO, &format!("{name}.yaml"));
        assert_eq!(D::from_yaml(&written_by_go).unwrap(), document, "{name}");

        let yaml = document.to_yaml().unwrap();
        check_golden(&format!("{name}.yaml"), &yaml);
        assert_eq!(D::from_yaml(&yaml).unwrap(), document, "{name}");
    }
}

/// Go's TestStringsGolden: the strings that need care, as a key and as a value.
#[test]
fn test_strings_golden() {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Text {
        text: String,
        yaml: String,
        /// Go writes some that it reads as something else.
        #[serde(default)]
        read_back: bool,
    }
    let texts: Vec<Text> = serde_json::from_str(&read(GO, "strings.json")).unwrap();

    let mut written = Vec::new();
    for Text {
        text,
        yaml,
        read_back,
    } in texts
    {
        let document = ClusterConfiguration {
            allow_extra_authorities: vec![text.clone()],
            annotations: BTreeMap::from([(text.clone(), text.clone())]),
            ..Default::default()
        };
        if read_back {
            let read = ClusterConfiguration::from_yaml(&yaml);
            assert_eq!(read.unwrap(), document, "{text:?} in {yaml}");
        }
        let yaml = document.to_yaml().unwrap();
        let read = ClusterConfiguration::from_yaml(&yaml);
        assert_eq!(read.unwrap(), document, "{text:?} in {yaml}");
        written.push(serde_json::json!({"text": text, "yaml": yaml}));
    }
    check_golden(
        "strings.json",
        &serde_json::to_string_pretty(&written).unwrap(),
    );
}

/// The documents that Go accepts and that read as something else here, or as nothing: what no one writes,
/// and what the parser of serde-saphyr refuses.
const DIFFERENT: [&str; 8] = [
    // A sign inside a number
    "annotations: {0b-1: a}",
    "shardIdGenerator: 0b-1",
    // A dash alone in a flow mapping
    "annotations: {a: -}",
    // Another spelling of a key that isn't a finite number
    "annotations: {.Inf: a}",
    "annotations: {.NaN: a}",
    "annotations: {+.INF: a}",
    "annotations: {123456789012345678901234567890123456789012345: a}",
    // Bytes, which are refused here
    "annotations: {a: !!binary aGk=}",
];

/// Go's TestDecodeGolden: every document that Go accepts reads as the same one, but for [`DIFFERENT`].
#[test]
fn test_decode_golden() {
    #[derive(Deserialize)]
    struct Decoded {
        document: String,
        yaml: String,
        json: Value,
    }
    let mut different = Vec::new();
    for line in read(GO, "decoded.jsonl").lines() {
        let Decoded {
            document,
            yaml,
            json,
        } = serde_json::from_str(line).unwrap();
        let read = if document == "status" {
            ClusterStatus::from_yaml(&yaml).map(|status| serde_json::to_value(status).unwrap())
        } else {
            ClusterConfiguration::from_yaml(&yaml)
                .map(|config| serde_json::to_value(config).unwrap())
        };
        if !json.is_null()
            && !DIFFERENT.contains(&yaml.as_str())
            && read.as_ref().ok() != Some(&json)
        {
            different.push(format!("{yaml:?}: {read:?}, and in Go {json}"));
        }
    }
    assert!(different.is_empty(), "{}", different.join("\n"));
}

/// What isn't a document is an error, and so is what Go takes for a null.
#[test]
fn test_from_yaml_refuses_what_is_not_the_document() {
    for yaml in [
        "",
        "\n",
        "# only a comment\n",
        "---\n",
        "~",
        "[]",
        "a",
        "[unterminated",
    ] {
        let error = ClusterConfiguration::from_yaml(yaml).unwrap_err();
        assert!(
            matches!(&error, MetadataError::DocumentInvalid { kind, .. } if *kind == DocumentKind::Configuration),
            "{yaml:?}: {error}"
        );
    }
}

/// Go's TestConfigCodecUnmarshalYAMLRejectsInvalidYAML, and its test of JSON.
#[test]
fn test_config_codec_unmarshal_yaml_rejects_invalid_yaml() {
    ClusterConfiguration::from_yaml("servers: [unterminated").unwrap_err();
    ClusterConfiguration::from_yaml(r#"{"servers": "not a list"}"#).unwrap_err();
}

/// Go's TestStatusCodecUnmarshalYAMLRejectsInvalidYAML, and its test of JSON.
#[test]
fn test_status_codec_unmarshal_yaml_rejects_invalid_yaml() {
    ClusterStatus::from_yaml("namespaces: [unterminated").unwrap_err();
    ClusterStatus::from_yaml(r#"{"namespaces": "not a map"}"#).unwrap_err();
}

#[test]
fn test_decode_yaml_compatibility() {
    let config = ClusterConfiguration::from_yaml(
        r#"
namespaces:
  - name: default
    initialShardCount: 1
    replicationFactor: 3
  - name: analytics
    initialShardCount: 4
    replicationFactor: 2
    notificationsEnabled: false
    keySorting: natural
    antiAffinities:
      - labels: ["zone"]
        mode: strict
      - labels: ["rack"]
        mode: relaxed
servers:
  - name: node-1
    public: localhost:6648
    internal: localhost:6649
  - public: localhost:7658
    internal: localhost:7659
  - public: localhost:8658
    internal: localhost:8659
allowExtraAuthorities:
  - bootstrap:6648
serverMetadata:
  node-1:
    labels:
      zone: us-east-1
  localhost:7659:
    labels:
      zone: us-west-1
loadBalancer:
  scheduleInterval: 15s
  quarantineTime: 3m
"#,
    )
    .unwrap();
    config.validate().unwrap();

    assert_eq!(config.namespaces.len(), 2);
    let default = &config.namespaces[0];
    assert_eq!(default.name, "default");
    assert!(default.notifications_enabled_or_default());
    assert_eq!(default.notifications_enabled, None);
    // Go's TestDecodeYAMLOmittedKeySortingCompatibility
    assert_eq!(default.key_sorting_type(), Some(KeySortingType::UNKNOWN));

    let analytics = &config.namespaces[1];
    assert_eq!(analytics.name, "analytics");
    assert!(!analytics.notifications_enabled_or_default());
    assert_eq!(analytics.key_sorting, "natural");
    let modes = analytics.anti_affinities.iter().map(|a| a.mode.as_str());
    assert_eq!(modes.collect::<Vec<_>>(), ["strict", "relaxed"]);

    let zones = config.data_servers().map(|data_server| {
        let name = data_server.identity.name_or_default().to_owned();
        (name, data_server.metadata.labels.get("zone").cloned())
    });
    assert_eq!(
        zones.collect::<Vec<_>>(),
        [
            ("node-1".to_owned(), Some("us-east-1".to_owned())),
            ("localhost:7659".to_owned(), Some("us-west-1".to_owned())),
            ("localhost:8659".to_owned(), None),
        ]
    );
    assert_eq!(config.allow_extra_authorities, ["bootstrap:6648"]);
    let load_balancer = &config.load_balancer;
    assert_eq!(
        load_balancer.schedule_interval_or_default(),
        Duration::from_secs(15)
    );
    assert_eq!(load_balancer.quarantine_time, "3m");
}

/// Go's TestDecodeJSONCompatibility and TestDecodeClusterConfigurationJSONIgnoresUnknownFields.
#[test]
fn test_decode_json_compatibility() {
    let config = ClusterConfiguration::from_yaml(
        r#"{
  "namespaces": [
    {
      "name": "default",
      "initialShardCount": 2,
      "replicationFactor": 1,
      "keySorting": "hierarchical",
      "unknownNamespaceField": "ignored"
    }
  ],
  "servers": [
    {
      "name": "node-1",
      "public": "localhost:6648",
      "internal": "localhost:6649",
      "unknownServerField": "ignored"
    }
  ],
  "serverMetadata": {
    "node-1": {
      "labels": {
        "rack": "rack-a"
      }
    }
  },
  "unknownTopLevelField": {
    "nested": true
  }
}"#,
    )
    .unwrap();
    config.validate().unwrap();
    assert_eq!(config.namespaces.len(), 1);
    assert_eq!(config.namespaces[0].key_sorting, "hierarchical");
    assert_eq!(config.servers[0].internal, "localhost:6649");
    assert_eq!(config.server_metadata["node-1"].labels["rack"], "rack-a");
}

/// The status as release 0.16.3 wrote it.
#[test]
fn test_decode_cluster_status_yaml_v0163_compatibility() {
    let status = ClusterStatus::from_yaml(
        r"
namespaces:
  default:
    replicationFactor: 3
    shards:
      1:
        status: 1
        term: 12
        int32HashRange:
          min: 0
          max: 4294967295
        split:
          phase: 1
          parentShardId: 0
          childShardIds:
          - 2
          - 3
          splitPoint: 123
          snapshotOffset: 456
          parentTermAtBootstrap: 789
          childLeadersAtBootstrap:
            2: localhost:7659
shardIdGenerator: 4
serverIdx: 2
",
    )
    .unwrap();
    assert_eq!(status.shard_id_generator, 4);
    let shard = &status.namespaces["default"].shards[&1];
    assert_eq!(shard.status_or_default(), ShardStatus::SteadyState);
    assert_eq!(shard.term, 12);
    assert_eq!(shard.int32_hash_range.max, u32::MAX);
    assert_eq!(shard.split.phase_or_default(), SplitPhase::CatchUp);
    assert_eq!(shard.split.child_shard_ids, [2, 3]);
    assert_eq!(shard.split.child_leaders_at_bootstrap[&2], "localhost:7659");
}

/// Go's TestEncodeClusterStatusYAMLRoundTrip: the ids, the integers and the enums are numbers, which its
/// releases before 0.18 need.
#[test]
fn test_encode_cluster_status_yaml_round_trip() {
    let split = SplitMetadata {
        phase: SplitPhase::CatchUp.into(),
        child_shard_ids: vec![2, 3],
        split_point: 15,
        snapshot_offset: 456,
        parent_term_at_bootstrap: 789,
        child_leaders_at_bootstrap: BTreeMap::from([(2, "localhost:7659".to_owned())]),
        ..Default::default()
    };
    let shard = ShardMetadata {
        status: ShardStatus::SteadyState.into(),
        term: 3,
        split: split.into(),
        ..Default::default()
    };
    let status = ClusterStatus {
        namespaces: BTreeMap::from([(
            "default".to_owned(),
            NamespaceStatus {
                replication_factor: 2,
                shards: BTreeMap::from([(1, shard)]),
                ..Default::default()
            },
        )]),
        shard_id_generator: 4,
        ..Default::default()
    };
    let yaml = status.to_yaml().unwrap();
    assert_eq!(
        yaml,
        "\
namespaces:
  default:
    replicationFactor: 2
    shards:
      1:
        split:
          childLeadersAtBootstrap:
            2: localhost:7659
          childShardIds:
          - 2
          - 3
          parentShardId: 0
          parentTermAtBootstrap: 789
          phase: 1
          snapshotOffset: 456
          splitPoint: 15
        status: 1
        term: 3
shardIdGenerator: 4
"
    );
    assert_eq!(ClusterStatus::from_yaml(&yaml).unwrap(), status);
}

fn read(directory: &str, name: &str) -> String {
    let path = Path::new(directory).join(name);
    std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

fn check_golden(name: &str, contents: &str) {
    if std::env::var_os("UPDATE_GOLDEN").is_some() {
        std::fs::create_dir_all(RUST).unwrap();
        std::fs::write(Path::new(RUST).join(name), contents).unwrap();
    }
    assert_eq!(read(RUST, name), contents, "write it with UPDATE_GOLDEN=1");
}
