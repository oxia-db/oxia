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

use oxia_proto::io::oxia::proto::v1::{
    ClusterConfiguration, ClusterStatus, DataServerIdentity, HashRange, Namespace, NamespaceStatus,
    ShardMetadata, ShardStatus,
};

pub fn server(name: &str) -> DataServerIdentity {
    DataServerIdentity {
        name: Some(name.to_owned()),
        public: format!("{name}:9091"),
        internal: format!("{name}:8191"),
        ..Default::default()
    }
}

pub fn servers(names: &[&str]) -> Vec<DataServerIdentity> {
    names.iter().map(|name| server(name)).collect()
}

/// The configuration that has these data servers and namespaces.
pub fn config(names: &[&str], namespaces: &[Namespace]) -> ClusterConfiguration {
    ClusterConfiguration {
        servers: servers(names),
        namespaces: namespaces.to_vec(),
        ..Default::default()
    }
}

pub fn namespace(name: &str, shards: u32, replication_factor: u32) -> Namespace {
    Namespace {
        name: name.to_owned(),
        initial_shard_count: shards,
        replication_factor,
        ..Default::default()
    }
}

/// The status that has these namespaces. The next shard has the id 10.
pub fn status(namespaces: &[(&str, &[(i64, ShardMetadata)])]) -> ClusterStatus {
    let namespaces = namespaces.iter().map(|(name, shards)| {
        let namespace = NamespaceStatus {
            replication_factor: 1,
            shards: shards.iter().cloned().collect(),
            ..Default::default()
        };
        ((*name).to_owned(), namespace)
    });
    ClusterStatus {
        namespaces: namespaces.collect(),
        shard_id_generator: 10,
        instance_id: "instance".to_owned(),
        ..Default::default()
    }
}

/// A shard that the first of `ensemble` leads, with which every member has caught up.
pub fn shard(ensemble: &[&str]) -> ShardMetadata {
    ShardMetadata {
        status: ShardStatus::SteadyState.into(),
        term: 1,
        leader: server(ensemble[0]).into(),
        ensemble: servers(ensemble),
        ensemble_caught_up: true,
        int32_hash_range: HashRange {
            min: 0,
            max: u32::MAX,
            ..Default::default()
        }
        .into(),
        ..Default::default()
    }
}
