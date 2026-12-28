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

//! The data servers that the status has.

use std::collections::BTreeMap;

use oxia_proto::io::oxia::proto::v1::{ClusterStatus, DataServerIdentity, DataServerState};

#[cfg(test)]
#[path = "../test/dataserver/stored.rs"]
mod tests;

/// The data servers that a shard of `status` has, in any part, or that are stored by themselves, by name, as
/// Go's `GetStatusDataServers`: those that need a controller, but for the drained ones. One that no shard
/// has comes without its addresses, which aren't stored.
#[must_use]
pub fn stored_data_servers(status: &ClusterStatus) -> BTreeMap<String, DataServerIdentity> {
    let mut data_servers = BTreeMap::new();
    let shards = status.namespaces.values().flat_map(|n| n.shards.values());
    for shard in shards {
        let change = &shard.ensemble_change;
        let one_each = [&shard.leader, &change.from, &change.to];
        let servers = one_each.into_iter().filter_map(|server| server.as_option());
        let servers = servers
            .chain(&shard.ensemble)
            .chain(&shard.pending_delete_shard_nodes);
        for server in servers {
            data_servers.insert(server.name_or_default().to_owned(), server.clone());
        }
    }
    for (name, stored) in &status.data_servers {
        if stored.state == DataServerState::DATA_SERVER_STATE_DRAINED {
            data_servers.remove(name);
            continue;
        }
        data_servers
            .entry(name.clone())
            .or_insert_with(|| DataServerIdentity {
                name: Some(name.clone()),
                ..Default::default()
            });
    }
    data_servers
}
