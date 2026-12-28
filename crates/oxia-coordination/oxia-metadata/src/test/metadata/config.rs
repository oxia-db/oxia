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

use oxia_proto::io::oxia::proto::v1::Namespace;

use super::*;
use crate::DocumentKind;
use crate::metadata::tests::fixtures::{
    config, leader, namespace, put, settle, standby, status, store_with, stored,
};

/// The configuration of [`config`] with these namespaces.
fn config_with(namespaces: &[&str]) -> ClusterConfiguration {
    ClusterConfiguration {
        namespaces: namespaces.iter().map(|name| namespace(name)).collect(),
        ..config()
    }
}

/// The configuration is loaded once, when it is read first. A load that fails is reported without being
/// kept.
#[compio::test]
async fn test_metadata_reads_return_configuration_load_error() {
    let store = store_with(Some(config()), None).await;
    let (metadata, faults) = standby(&store);
    faults.fail_loads(DocumentKind::Configuration);
    let error = metadata.config().await.unwrap_err();
    assert_eq!(error.to_string(), "load failure");

    faults.load.take();
    faults.config_loads.set(0);
    let (first, second) = tokio::join!(metadata.config(), metadata.config());
    assert_eq!(*first.unwrap(), config());
    assert_eq!(*second.unwrap(), config());
    assert_eq!(faults.config_loads.get(), 1);
    metadata.close().await;
}

/// Go's TestCacheSubscription: those that watch the configuration hear of each change, once, whoever made
/// it, and a standby too.
#[compio::test]
async fn test_watch_config_hears_of_every_change() {
    let store = store_with(Some(config()), Some(status())).await;
    let (metadata, _) = leader(&store).await;
    let (standby, _) = standby(&store);
    let mut watches = [metadata.watch_config(), standby.watch_config()];
    // The current one, where it is known
    assert_eq!(*watches[0].next().await, config());

    // By an operator
    put(&store, &config_with(&["a"])).await;
    for watch in &mut watches {
        assert_eq!(*watch.next().await, config_with(&["a"]));
    }
    // By the coordinator that leads
    metadata.create_namespace(namespace("b")).await.unwrap();
    for watch in &mut watches {
        assert_eq!(*watch.next().await, config_with(&["a", "b"]));
    }
    assert_eq!(*metadata.config().await.unwrap(), config_with(&["a", "b"]));
    assert_eq!(*standby.config().await.unwrap(), config_with(&["a", "b"]));

    // The same one again is no change
    metadata.become_leader().await.unwrap();
    tokio::select! {
        biased;
        _ = watches[0].next() => panic!("nothing changed"),
        () = settle() => {}
    }
    metadata.close().await;
    standby.close().await;
}

/// An operator breaks the configuration, then corrects it: the last good one stays meanwhile, and the next
/// one is taken at once.
#[compio::test]
async fn test_a_configuration_that_cannot_be_read_keeps_the_last_one() {
    let store = store_with(Some(config()), Some(status())).await;
    let (metadata, faults) = leader(&store).await;
    let mut watch = metadata.watch_config();
    watch.next().await;

    let invalid = MetadataError::DocumentInvalid {
        kind: DocumentKind::Configuration,
        reason: "typo".to_owned(),
    };
    faults
        .load
        .replace(Some((DocumentKind::Configuration, invalid)));
    put(&store, &config_with(&["a"])).await;
    settle().await;
    assert_eq!(faults.config_loads.get(), 1);
    assert_eq!(*metadata.config().await.unwrap(), config());
    // The reads don't try again each
    assert_eq!(faults.config_loads.get(), 1);
    // What needs the stored one tries again, and hears that it can't be read
    assert!(!metadata.is_config_current());
    let error = metadata.current_config().await.unwrap_err();
    assert!(
        matches!(error, MetadataError::DocumentInvalid { .. }),
        "{error}"
    );
    assert_eq!(faults.config_loads.get(), 2);
    // A change would replace what the operator wrote: it reads the stored one first, and is refused
    let error = metadata.create_namespace(namespace("b")).await.unwrap_err();
    assert!(
        matches!(error, MetadataError::DocumentInvalid { .. }),
        "{error}"
    );
    assert_eq!(*metadata.config().await.unwrap(), config());

    faults.load.take();
    put(&store, &config_with(&["a", "c"])).await;
    assert_eq!(*watch.next().await, config_with(&["a", "c"]));
    assert!(metadata.is_config_current());
    let current = metadata.current_config().await.unwrap();
    assert_eq!(*current, config_with(&["a", "c"]));
    metadata.create_namespace(namespace("b")).await.unwrap();
    assert_eq!(
        *metadata.config().await.unwrap(),
        config_with(&["a", "c", "b"])
    );
    metadata.close().await;
}

/// Go's TestCacheReloadRetriesUntilSuccess: without another change too, once the provider answers again.
#[compio::test]
async fn test_a_load_that_fails_is_tried_again() {
    let store = store_with(Some(config()), Some(status())).await;
    let (metadata, faults) = leader(&store).await;
    let mut watch = metadata.watch_config();
    watch.next().await;
    faults.fail_loads(DocumentKind::Configuration);
    put(&store, &config_with(&["a"])).await;
    settle().await;
    faults.load.take();
    assert_eq!(*watch.next().await, config_with(&["a"]));
    assert_eq!(faults.config_loads.get(), 2);

    // A close doesn't wait for the next try
    faults.fail_loads(DocumentKind::Configuration);
    put(&store, &config()).await;
    settle().await;
    metadata.close().await;
}

/// Go's TestCacheComputeFailureEmptiesCache: a store that fails may have been applied, so the next read
/// loads what is there.
#[compio::test]
async fn test_a_failed_store_loads_the_configuration_again() {
    for is_applied in [false, true] {
        let store = store_with(Some(config()), Some(status())).await;
        let (metadata, faults) = leader(&store).await;
        faults.fail_stores();
        faults.is_applied.set(is_applied);
        let error = metadata.create_namespace(namespace("a")).await.unwrap_err();
        assert_eq!(error.to_string(), "store failure");

        faults.store.take();
        // Go's TestCacheComputeAfterFailureLoadsFirst: no change is made on what may be outdated. One that
        // was applied is a change of the configuration, which is loaded already
        if !is_applied {
            faults.stores.set(0);
            faults.fail_loads(DocumentKind::Configuration);
            let error = metadata.create_namespace(namespace("b")).await.unwrap_err();
            assert_eq!(error.to_string(), "load failure");
            assert_eq!(faults.stores.get(), 0);
            // The reads have the last one
            assert_eq!(*metadata.config().await.unwrap(), config());
            faults.load.take();
            // Nobody else has to change it for the coordinator to go on
            assert_eq!(*metadata.current_config().await.unwrap(), config());
        }
        let expected = stored::<ClusterConfiguration>(&store).await.document;
        let namespaces: &[_] = if is_applied {
            &["default", "a"]
        } else {
            &["default"]
        };
        assert_eq!(expected, config_with(namespaces));
        assert_eq!(*metadata.config().await.unwrap(), expected);
        metadata.close().await;
    }
}

/// The changes go one at a time, each on the one before it. Go's TestCacheGetDuringCompute: the reads don't
/// wait for them.
#[compio::test]
async fn test_changes_of_the_configuration_take_turns() {
    let store = store_with(Some(config()), Some(status())).await;
    let (metadata, faults) = leader(&store).await;
    faults.hold_stores();
    let meanwhile = async {
        settle().await;
        assert_eq!(faults.stores.get(), 1);
        assert_eq!(*metadata.config().await.unwrap(), config());
        faults.release_stores();
    };
    let (first, second, ()) = tokio::join!(
        metadata.create_namespace(namespace("a")),
        metadata.create_namespace(namespace("b")),
        meanwhile
    );
    first.unwrap();
    second.unwrap();
    assert_eq!(faults.stores.get(), 2);
    let current = metadata.config().await.unwrap();
    assert_eq!(*current, config_with(&["default", "a", "b"]));
    metadata.close().await;
}

/// A caller that goes away doesn't stop its change, whose configuration the next read has.
#[compio::test]
async fn test_a_change_of_the_configuration_goes_on_without_its_caller() {
    let store = store_with(Some(config()), Some(status())).await;
    let (metadata, faults) = leader(&store).await;
    faults.hold_stores();
    tokio::select! {
        biased;
        _ = metadata.create_namespace(namespace("a")) => panic!("the store waits"),
        () = settle() => {}
    }
    faults.release_stores();
    settle().await;
    let current = metadata.config().await.unwrap();
    assert_eq!(*current, config_with(&["default", "a"]));
    metadata.close().await;
}

#[compio::test]
async fn test_metadata_create_namespace_rejects_invalid_configuration() {
    let store = store_with(Some(config()), Some(status())).await;
    let (metadata, faults) = leader(&store).await;
    let invalid = Namespace {
        initial_shard_count: 0,
        ..namespace("other")
    };
    let error = metadata.create_namespace(invalid).await.unwrap_err();
    assert!(error.to_string().contains("initialShardCount"), "{error}");
    assert_eq!(faults.stores.get(), 0);
    assert_eq!(*metadata.config().await.unwrap(), config());
    metadata.close().await;
}

/// After a store that failed, the reads that come together load it once, also if that fails.
#[compio::test]
async fn test_reads_that_come_together_load_the_configuration_once() {
    for fails in [false, true] {
        let store = store_with(Some(config()), Some(status())).await;
        let (metadata, faults) = leader(&store).await;
        faults.fail_stores();
        metadata.create_namespace(namespace("a")).await.unwrap_err();
        faults.store.take();
        if fails {
            faults.fail_loads(DocumentKind::Configuration);
        }
        let (first, second) = tokio::join!(metadata.config(), metadata.config());
        assert_eq!(*first.unwrap(), config());
        assert_eq!(*second.unwrap(), config());
        assert_eq!(faults.config_loads.get(), 1);
        assert_eq!(metadata.is_config_current(), !fails);
        metadata.close().await;
    }
}
