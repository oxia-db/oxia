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

//! The snapshots of the tests.

use oxia_proto::io::oxia::proto::v1::{AntiAffinity, DataServerIdentity};

use crate::{ClusterStats, DataServerStats, ShardStats};

/// A snapshot of data servers with these names, in their order, and of the `removed` ones after them.
pub(crate) fn cluster(names: &[&str], removed: &[&str]) -> ClusterStats {
    let data_server = |name: &str, is_removed| DataServerStats {
        name: name.to_owned(),
        identity: DataServerIdentity {
            internal: name.to_owned(),
            ..Default::default()
        },
        is_removed,
        ..Default::default()
    };
    let in_configuration = names.iter().map(|name| data_server(name, false));
    let data_servers = in_configuration.chain(removed.iter().map(|name| data_server(name, true)));
    let stats = ClusterStats {
        data_servers: data_servers.collect(),
        ..Default::default()
    };
    assert!(
        stats
            .data_servers
            .is_sorted_by_key(|data_server| &data_server.name)
    );
    stats
}

/// Puts each data server, in order, in a zone.
pub(crate) fn set_zones(stats: &mut ClusterStats, zones: &[&str]) {
    for (data_server, zone) in stats.data_servers.iter_mut().zip(zones) {
        data_server
            .labels
            .insert("zone".to_owned(), (*zone).to_owned());
    }
}

/// The anti-affinity on the zone.
pub(crate) fn one_per_zone() -> Vec<AntiAffinity> {
    vec![AntiAffinity {
        labels: vec!["zone".to_owned()],
        mode: "strict".to_owned(),
        ..Default::default()
    }]
}

/// Adds a shard on `ensemble`, by the names of its members.
pub(crate) fn add_shard<'a>(
    stats: &'a mut ClusterStats,
    namespace: &str,
    id: i64,
    ensemble: &[&str],
) -> &'a mut ShardStats {
    let shard = ShardStats {
        ensemble: ensemble.iter().map(|name| index(stats, name)).collect(),
    };
    let namespace = stats.namespaces.entry(namespace.to_owned()).or_default();
    namespace.shards.entry(id).insert_entry(shard).into_mut()
}

/// The index of a data server.
pub(crate) fn index(stats: &ClusterStats, name: &str) -> usize {
    stats
        .data_servers
        .iter()
        .position(|of| of.name == name)
        .expect(name)
}
