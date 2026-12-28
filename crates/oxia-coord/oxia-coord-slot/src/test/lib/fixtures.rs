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
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use oxia_coord_metadata::{Document, MemoryProvider, MemoryStore, MetadataProvider};
use oxia_proto::io::oxia::proto::v1::{
    ClusterConfiguration, ClusterStatus, Coordinator as CoordinatorIdentity, DataServerIdentity,
    Namespace,
};

/// How long a test waits for what is to come: far longer than anything takes.
const LIMIT: Duration = Duration::from_secs(30);

/// The coordinator that the tests start.
pub const NAME: &str = "coordinator-0";

/// What the coordinators of a test share: the documents, and the process, which one test at a time has.
pub struct Fixture {
    pub store: MemoryStore,
    _turn: MutexGuard<'static, ()>,
}

impl Fixture {
    /// Without any document.
    pub fn new() -> Self {
        static TURN: Mutex<()> = Mutex::new(());
        Fixture {
            store: MemoryStore::new(),
            _turn: TURN.lock().unwrap_or_else(PoisonError::into_inner),
        }
    }

    /// With the documents `config` and `status`.
    pub async fn with(config: ClusterConfiguration, status: ClusterStatus) -> Self {
        let fixture = Self::new();
        fixture.put(&config).await;
        fixture.put(&status).await;
        fixture
    }

    /// Stores `document` over the one that there is, as someone else than the coordinators.
    pub async fn put<D: Document>(&self, document: &D) {
        let provider = MemoryProvider::new(&self.store, "test");
        let version = provider.load::<D>().await.unwrap().version;
        provider.store(document, &version).await.unwrap();
    }

    /// The document that is stored.
    pub async fn stored<D: Document>(&self) -> D {
        let provider = MemoryProvider::new(&self.store, "test");
        provider.load().await.unwrap().document
    }
}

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

/// The coordinator `name` of a configuration, whose public port is on the host of this name.
pub fn coordinator(name: &str) -> CoordinatorIdentity {
    CoordinatorIdentity {
        name: name.to_owned(),
        public_address: format!("{name}.example.com:6651"),
        ..Default::default()
    }
}

/// Waits until `condition` is true.
pub async fn eventually(condition: impl Fn() -> bool) {
    let start = Instant::now();
    while !condition() {
        assert!(start.elapsed() < LIMIT, "it never comes");
        oxia_rt::sleep(Duration::from_millis(1)).await;
    }
}
