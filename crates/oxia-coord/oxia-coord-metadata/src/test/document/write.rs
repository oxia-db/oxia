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

use oxia_proto::io::oxia::proto::v1::{NamespaceStatus, ShardMetadata, ShardStatus};
use serde_json::json;

use super::*;

/// A shard that isn't being split has no split in its JSON either.
#[test]
fn test_status_to_json_without_a_split() {
    let shard = ShardMetadata {
        status: ShardStatus::Election.into(),
        term: 3,
        ..Default::default()
    };
    let namespace = NamespaceStatus {
        replication_factor: 1,
        shards: [(7, shard)].into(),
        ..Default::default()
    };
    let status = ClusterStatus {
        namespaces: [("default".to_owned(), namespace)].into(),
        shard_id_generator: 8,
        ..Default::default()
    };
    assert_eq!(
        status_to_json(&status).unwrap(),
        json!({
            "namespaces": {"default": {"replicationFactor": 1, "shards": {"7": {"status": 2, "term": 3}}}},
            "shardIdGenerator": 8,
        })
    );
}

#[test]
fn test_integer_keys() {
    let json = json!({"10": 1, "9": "2", "-1": [{"1": null}], "007": true, "1.0": {}, "a": []});
    assert_eq!(
        to_yaml(&IntegerKeys(&json)).unwrap(),
        "-1:\n- 1: null\n9: \"2\"\n10: 1\n\"007\": true\n\"1.0\": {}\na: []\n"
    );
}
