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
use oxia_proto::io::oxia::proto::v1::{ClusterConfiguration, DataServerIdentity, Namespace};

/// The data server `name`, or one without a name whose internal address is `internal-<number>`.
pub fn data_server(name: Option<&str>, number: usize) -> DataServerIdentity {
    DataServerIdentity {
        name: name.map(str::to_owned),
        public: format!("public-{number}"),
        internal: format!("internal-{number}"),
        ..Default::default()
    }
}

/// A configuration with the data servers `server-1`, up to `count`.
pub fn data_servers(count: usize) -> ClusterConfiguration {
    let names = (1..=count).map(|number| (format!("server-{number}"), number));
    ClusterConfiguration {
        servers: names
            .map(|(name, number)| data_server(Some(&name), number))
            .collect(),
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
