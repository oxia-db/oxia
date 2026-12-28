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

//! Writing a document, as YAML that a person reads, and that every reader takes for the same document,
//! whether it follows YAML 1.1 as Go or 1.2: a string that either takes for something else has quotes.

use std::collections::BTreeMap;

use oxia_proto::io::oxia::proto::v1::ClusterStatus;
use serde::{Serialize, Serializer};
use serde_json::Value;

#[cfg(test)]
#[path = "../test/document/write.rs"]
mod tests;

/// `document` as YAML, or why it can't be.
pub(super) fn to_yaml(document: &impl Serialize) -> Result<String, String> {
    let options = serde_saphyr::ser_options! {
        // A string is on one line, however long it is
        prefer_block_scalars: false,
    };
    serde_saphyr::to_string_with_options(document, options).map_err(|error| error.to_string())
}

/// `status` as JSON, with numbers for its 64-bit integers and its enums, where protobuf's JSON mapping has
/// strings and names: Go writes numbers, and its releases before 0.18 read nothing else.
pub(super) fn status_to_json(status: &ClusterStatus) -> Result<Value, serde_json::Error> {
    let mut json = serde_json::to_value(status)?;
    json["shardIdGenerator"] = status.shard_id_generator.into();
    for (name, namespace) in &status.namespaces {
        for (id, shard) in &namespace.shards {
            let json = &mut json["namespaces"][name]["shards"][id.to_string()];
            json["status"] = shard.status.to_i32().into();
            json["term"] = shard.term.into();
            if let Some(split) = shard.split.as_option() {
                let json = &mut json["split"];
                json["phase"] = split.phase.to_i32().into();
                json["parentShardId"] = split.parent_shard_id.into();
                json["childShardIds"] = split.child_shard_ids.clone().into();
                json["snapshotOffset"] = split.snapshot_offset.into();
                json["parentTermAtBootstrap"] = split.parent_term_at_bootstrap.into();
            }
        }
    }
    for (name, data_server) in &status.data_servers {
        let json = &mut json["dataServers"][name];
        json["state"] = data_server.state.to_i32().into();
        let features = data_server.supported_features.iter();
        json["supportedFeatures"] = features.map(|feature| feature.to_i32()).collect();
    }
    Ok(json)
}

/// JSON whose keys that are integers are written as such, and in their order: the ids of the shards, which
/// Go's releases before 0.18 read as integers only.
pub(super) struct IntegerKeys<'a>(pub(super) &'a Value);

#[derive(PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(untagged)]
enum Key<'a> {
    Integer(i64),
    Text(&'a str),
}

impl Serialize for IntegerKeys<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0 {
            Value::Array(items) => serializer.collect_seq(items.iter().map(IntegerKeys)),
            Value::Object(fields) => {
                let fields = fields.iter().map(|(key, value)| {
                    let integer = key.parse::<i64>().ok();
                    // Not one that has another text as an integer, such as 007
                    let integer = integer.filter(|integer| integer.to_string() == *key);
                    let key = integer.map_or(Key::Text(key), Key::Integer);
                    (key, IntegerKeys(value))
                });
                serializer.collect_map(fields.collect::<BTreeMap<_, _>>())
            }
            value => value.serialize(serializer),
        }
    }
}
