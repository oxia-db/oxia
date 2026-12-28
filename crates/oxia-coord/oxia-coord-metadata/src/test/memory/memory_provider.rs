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

use std::pin::pin;
use std::rc::Rc;
use std::thread;
use std::time::Duration;

use compio::runtime::Runtime;
use oxia_proto::io::oxia::proto::v1::{
    ClusterConfiguration, ClusterStatus, DataServerIdentity, Namespace,
};

use super::*;

fn status(instance_id: &str) -> ClusterStatus {
    ClusterStatus {
        instance_id: instance_id.to_owned(),
        ..Default::default()
    }
}

/// Whether `future` ends without anything else happening.
async fn is_ready(future: impl Future<Output = ()>) -> bool {
    let mut future = pin!(future);
    tokio::select! {
        biased;
        () = &mut future => true,
        () = oxia_rt::yield_now() => false,
    }
}

#[compio::test]
async fn test_provider() {
    let provider = MemoryProvider::new(&MemoryStore::default(), "coordinator");
    let loaded = provider.load::<ClusterStatus>().await.unwrap();
    assert_eq!(loaded.version, Version::Missing);
    assert_eq!(loaded.document, ClusterStatus::default());

    let unknown = Version::Stored("0".to_owned());
    assert!(matches!(
        provider.store(&status("a"), &unknown).await,
        Err(MetadataError::VersionOutdated(DocumentKind::Status))
    ));

    let first = provider
        .store(&status("a"), &Version::Missing)
        .await
        .unwrap();
    let loaded = provider.load::<ClusterStatus>().await.unwrap();
    assert_eq!(loaded.version, first);
    assert_eq!(loaded.document, status("a"));

    let second = provider.store(&status("b"), &first).await.unwrap();
    assert_ne!(second, first);
    // A store with a version from before is refused, whoever does it
    for version in [&Version::Missing, &first] {
        provider.store(&status("c"), version).await.unwrap_err();
    }
    let loaded = provider.load::<ClusterStatus>().await.unwrap();
    assert_eq!(loaded.document, status("b"));
}

#[compio::test]
async fn test_provider_config_resource() {
    let store = MemoryStore::new();
    let provider = MemoryProvider::new(&store, "coordinator");
    let config = ClusterConfiguration {
        namespaces: vec![Namespace {
            name: "default".to_owned(),
            replication_factor: 1,
            initial_shard_count: 1,
            ..Default::default()
        }],
        servers: vec![DataServerIdentity {
            public: "s1:9091".to_owned(),
            internal: "s1:8191".to_owned(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let version = provider.store(&config, &Version::Missing).await.unwrap();
    // Every coordinator has the same documents
    let other = MemoryProvider::new(&store, "other");
    let loaded = other.load::<ClusterConfiguration>().await.unwrap();
    assert_eq!(loaded.version, version);
    assert_eq!(loaded.document, config);
    let status = other.load::<ClusterStatus>().await.unwrap();
    assert_eq!(status.version, Version::Missing);
}

#[compio::test]
async fn test_provider_config_changed() {
    let store = MemoryStore::new();
    let provider = MemoryProvider::new(&store, "coordinator");
    let other = MemoryProvider::new(&store, "other");
    let config = ClusterConfiguration::default();
    assert!(!is_ready(provider.config_changed()).await);

    // Two changes since the last call are one, and those of the status are none
    let version = other.store(&config, &Version::Missing).await.unwrap();
    let version = other.store(&config, &version).await.unwrap();
    other.store(&status("a"), &Version::Missing).await.unwrap();
    assert!(is_ready(provider.config_changed()).await);
    assert!(!is_ready(provider.config_changed()).await);

    // One that comes meanwhile
    let mut changed = pin!(provider.config_changed());
    assert!(!is_ready(changed.as_mut()).await);
    other.store(&config, &version).await.unwrap();
    changed.await;
}

/// Go's TestLocalProviderGetLeaderNameReturnsSelf, and the handover to the next coordinator.
#[compio::test]
async fn test_provider_leadership() {
    let store = MemoryStore::new();
    let first = MemoryProvider::new(&store, "first");
    assert_eq!(first.leader(), None);
    first.become_leader().await.unwrap();
    // It leads already
    first.become_leader().await.unwrap();

    let second = MemoryProvider::new(&store, "second");
    let third = Rc::new(MemoryProvider::new(&store, "third"));
    let mut second_leads = pin!(async { second.become_leader().await.unwrap() });
    let waiting = Rc::clone(&third);
    let mut third_leads = Box::pin(async move { waiting.become_leader().await.unwrap() });
    assert!(!is_ready(second_leads.as_mut()).await);
    assert!(!is_ready(third_leads.as_mut()).await);
    assert_eq!(second.leader().as_deref(), Some("first"));
    assert!(!is_ready(first.leadership_lost()).await);

    store.revoke_leadership();
    first.leadership_lost().await;
    second_leads.await;
    assert_eq!(first.leader().as_deref(), Some("second"));

    // Another try of the first one comes after the third
    let mut first_leads = pin!(async { first.become_leader().await.unwrap() });
    assert!(!is_ready(first_leads.as_mut()).await);
    second.close().await;
    third_leads.await;
    assert_eq!(first.leader().as_deref(), Some("third"));

    // It goes as a process that dies
    drop(third);
    first_leads.await;
    assert!(!is_ready(first.leadership_lost()).await);
    first.close().await;
    assert_eq!(first.leader(), None);
    // Nobody has it to lose
    store.revoke_leadership();
}

#[compio::test]
async fn test_provider_close_ends_the_wait_for_the_leadership() {
    let store = MemoryStore::new();
    let leader = MemoryProvider::new(&store, "leader");
    leader.become_leader().await.unwrap();
    let standby = MemoryProvider::new(&store, "standby");
    let (result, ()) = tokio::join!(standby.become_leader(), standby.close());
    assert!(matches!(result, Err(MetadataError::Closed)));
    assert_eq!(leader.leader().as_deref(), Some("leader"));
}

/// Each one, on a thread of its own, takes the leadership from the other as soon as that one has changed the
/// configuration: none of them misses a change, or that it leads, or that it no longer does.
#[test]
fn test_provider_leadership_between_threads() {
    let store = MemoryStore::new();
    let threads = [("first", 0), ("second", 1)].map(|(name, turn)| {
        let store = store.clone();
        thread::spawn(move || {
            let runtime = Runtime::new().unwrap();
            let ended = oxia_rt::timeout(Duration::from_secs(60), take_turns(store, name, turn));
            runtime.block_on(ended).unwrap();
        })
    });
    for thread in threads {
        thread.join().unwrap();
    }
}

/// Makes every other one of the changes, those whose number is odd if `turn` is 1, else even.
async fn take_turns(store: MemoryStore, name: &str, turn: u32) {
    const CHANGES: u32 = 1_000;
    let provider = MemoryProvider::new(&store, name);
    loop {
        let (mut config, version, changes) = loop {
            let loaded = provider.load::<ClusterConfiguration>().await.unwrap();
            let config = loaded.document;
            let changes = config
                .namespaces
                .first()
                .map_or(0, |n| n.initial_shard_count);
            if changes == CHANGES || changes % 2 == turn {
                break (config, loaded.version, changes);
            }
            provider.config_changed().await;
        };
        store.revoke_leadership();
        if changes == CHANGES {
            return;
        }
        provider.become_leader().await.unwrap();
        assert_eq!(provider.leader().as_deref(), Some(name));
        config.namespaces = vec![Namespace {
            initial_shard_count: changes + 1,
            ..Default::default()
        }];
        // Nobody else has stored it
        provider.store(&config, &version).await.unwrap();
        provider.leadership_lost().await;
    }
}
