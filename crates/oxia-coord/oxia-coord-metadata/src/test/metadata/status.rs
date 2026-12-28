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
use std::sync::{Arc, Mutex};

use tracing::field::Field;
use tracing::span::{Attributes, Id, Record};
use tracing::subscriber::NoSubscriber;
use tracing::{Dispatch, Event, Level, Subscriber};

use super::*;
use crate::DocumentKind;
use crate::metadata::tests::fixtures::{
    FakeProvider, Faults, config, leader, namespace_status, put, settle, standby, status,
    store_with, stored,
};
use crate::{MemoryStore, MetadataProvider};

/// A leader with a cluster, whose stores wait, and one change that is being stored.
struct Storing {
    store: MemoryStore,
    metadata: Rc<Metadata<FakeProvider>>,
    faults: Rc<Faults>,
}

impl Storing {
    async fn new() -> Self {
        let store = store_with(Some(config()), Some(status())).await;
        let (metadata, faults) = leader(&store).await;
        faults.hold_stores();
        Storing {
            store,
            metadata,
            faults,
        }
    }
}

/// The changes that come while a store is under way go together in the next one, in their order.
#[compio::test]
async fn test_changes_are_stored_in_groups() {
    let Storing {
        store,
        metadata,
        faults,
    } = Storing::new().await;
    let first = metadata.allocate_shard_ids(1);
    let others = async {
        settle().await;
        assert_eq!(faults.stores.get(), 1);
        // Each on top of the ones before it, stored or not
        let changes = async {
            tokio::join!(
                metadata.allocate_shard_ids(2),
                metadata.create_namespace_status("other", namespace_status(&[1, 2])),
                metadata.delete_shard_status("other", 1),
                metadata.allocate_shard_ids(3),
            )
        };
        let released = async {
            settle().await;
            // Until then, nobody reads them
            assert_eq!(*metadata.status().await.unwrap(), status());
            assert_eq!(faults.stores.get(), 1);
            faults.release_stores();
        };
        tokio::join!(changes, released).0
    };
    let (first, (second, created, deleted, third)) = tokio::join!(first, others);
    assert_eq!(first.unwrap(), 0);
    assert_eq!(second.unwrap(), 1);
    created.unwrap();
    deleted.unwrap();
    assert_eq!(third.unwrap(), 3);
    assert_eq!(faults.stores.get(), 2);

    let current = metadata.status().await.unwrap();
    assert_eq!(current.shard_id_generator, 6);
    assert_eq!(current.namespaces["other"], namespace_status(&[2]));
    assert_eq!(stored::<ClusterStatus>(&store).await.document, *current);
    // The snapshot follows without a load
    assert_eq!(faults.status_loads.get(), 0);
    metadata.close().await;
}

/// A change that fails its own checks fails alone, and leaves nothing behind.
#[compio::test]
async fn test_a_change_that_fails_its_checks_fails_alone() {
    let Storing {
        metadata, faults, ..
    } = Storing::new().await;
    let refused = metadata.patch_shard_status("default", 0, |shard| {
        shard.term = 99;
        Outcome::Unchanged(Err::<(), _>("refused"))
    });
    let accepted = metadata.patch_shard_status("default", 0, |shard| {
        shard.term += 1;
        Outcome::Changed(shard.term)
    });
    let release = async {
        settle().await;
        faults.release_stores();
    };
    let (first, missing, refused, accepted, ()) = tokio::join!(
        metadata.allocate_shard_ids(1),
        metadata.patch_shard_status("default", 5, |_| Outcome::Changed(())),
        refused,
        accepted,
        release,
    );
    first.unwrap();
    assert!(matches!(
        missing,
        Err(MetadataError::ShardMissing { id: 5, .. })
    ));
    assert_eq!(refused.unwrap(), Err("refused"));
    assert_eq!(accepted.unwrap(), 2);
    assert_eq!(faults.stores.get(), 2);
    let shard = &metadata.status().await.unwrap().namespaces["default"].shards[&0];
    assert_eq!(shard.term, 2);
    metadata.close().await;
}

/// A change that does nothing after others relies on theirs: it ends with them.
#[compio::test]
async fn test_a_change_that_does_nothing_waits_for_the_ones_before_it() {
    let Storing {
        metadata, faults, ..
    } = Storing::new().await;
    let create = || metadata.create_namespace_status("other", namespace_status(&[1]));
    let mut created = pin!(create());
    let mut again = pin!(create());
    tokio::select! {
        biased;
        _ = &mut created => panic!("it isn't stored"),
        _ = &mut again => panic!("the other one isn't stored"),
        () = settle() => {}
    }
    // It doesn't exist after all
    faults.fail_stores();
    faults.release_stores();
    for result in [created.await, again.await] {
        assert_eq!(result.unwrap_err().to_string(), "store failure");
    }
    assert_eq!(faults.stores.get(), 1);

    faults.store.take();
    create().await.unwrap();
    let error = create().await.unwrap_err();
    assert!(
        matches!(&error, MetadataError::NamespaceExists(name) if name == "other"),
        "{error}"
    );
    // The second one had nothing to store
    assert_eq!(faults.stores.get(), 2);
    metadata.close().await;
}

/// A store that fails takes the changes since with it, and the next read loads what is there.
#[compio::test]
async fn test_a_failed_store_fails_its_changes() {
    for is_applied in [false, true] {
        let Storing {
            metadata, faults, ..
        } = Storing::new().await;
        faults.fail_stores();
        faults.is_applied.set(is_applied);
        let release = async {
            settle().await;
            faults.release_stores();
        };
        let (first, second, third, ()) = tokio::join!(
            metadata.allocate_shard_ids(1),
            metadata.allocate_shard_ids(2),
            metadata.allocate_shard_ids(4),
            release
        );
        for result in [first, second, third] {
            assert_eq!(result.unwrap_err().to_string(), "store failure");
        }
        assert_eq!(faults.stores.get(), 1);

        faults.store.take();
        let first = i64::from(is_applied);
        assert_eq!(metadata.status().await.unwrap().shard_id_generator, first);
        assert_eq!(faults.status_loads.get(), 1);
        // Its version is the one of what is there
        assert_eq!(metadata.allocate_shard_ids(1).await.unwrap(), first);
        assert_eq!(faults.status_loads.get(), 1);
        metadata.close().await;
    }
}

/// A caller that goes away doesn't stop its change.
#[compio::test]
async fn test_a_change_goes_on_without_its_caller() {
    let Storing {
        store,
        metadata,
        faults,
    } = Storing::new().await;
    for ids in [1, 2] {
        tokio::select! {
            biased;
            _ = metadata.allocate_shard_ids(ids) => panic!("the store waits"),
            () = settle() => {}
        }
    }
    faults.release_stores();
    settle().await;
    let stored = stored::<ClusterStatus>(&store).await.document;
    assert_eq!(stored.shard_id_generator, 3);
    assert_eq!(*metadata.status().await.unwrap(), stored);
    metadata.close().await;
}

/// The store that is under way ends as it can, and the changes that wait for the next one fail.
#[compio::test]
async fn test_a_lost_leadership_fails_the_changes_that_wait() {
    let Storing {
        store,
        metadata,
        faults,
    } = Storing::new().await;
    let lose = async {
        settle().await;
        store.revoke_leadership();
        metadata.leadership_lost().await;
        faults.release_stores();
    };
    let (first, second, ()) = tokio::join!(
        metadata.allocate_shard_ids(1),
        metadata.allocate_shard_ids(1),
        lose
    );
    assert_eq!(first.unwrap(), 0);
    let error = second.unwrap_err();
    assert!(matches!(error, MetadataError::LeadershipLost), "{error}");
    assert_eq!(faults.stores.get(), 1);
    metadata.close().await;
}

/// A close waits for the store that is under way, and fails the changes that wait for the next one.
#[compio::test]
async fn test_close_waits_for_the_store() {
    let Storing {
        store,
        metadata,
        faults,
    } = Storing::new().await;
    let close = async {
        settle().await;
        let release = async {
            settle().await;
            assert_eq!(metadata.leader().as_deref(), Some("coordinator-0"));
            faults.release_stores();
        };
        tokio::join!(metadata.close(), release);
    };
    let (first, second, ()) = tokio::join!(
        metadata.allocate_shard_ids(1),
        metadata.allocate_shard_ids(1),
        close
    );
    assert_eq!(first.unwrap(), 0);
    let error = second.unwrap_err();
    assert!(matches!(error, MetadataError::Closed), "{error}");
    let stored = stored::<ClusterStatus>(&store).await.document;
    assert_eq!(stored.shard_id_generator, 1);
    assert_eq!(metadata.leader(), None);
}

/// A new leader can store the status before this one learns that it lost the leadership. Its version
/// refuses the store, and the process goes on.
#[compio::test]
async fn test_metadata_status_version_conflict_while_leading_fails() {
    let store = store_with(Some(config()), Some(status())).await;
    let (metadata, _) = leader(&store).await;
    let mut newer = status();
    newer.shard_id_generator = 5;
    put(&store, &newer).await;

    let error = metadata.allocate_shard_ids(1).await.unwrap_err();
    assert!(
        matches!(error, MetadataError::VersionOutdated(DocumentKind::Status)),
        "{error}"
    );
    // What this coordinator knows is wrong: it changes nothing until it has taken the status over again, which it
    // can at once
    metadata.leadership_lost().await;
    let error = metadata.allocate_shard_ids(1).await.unwrap_err();
    assert!(matches!(error, MetadataError::LeadershipLost), "{error}");
    assert_eq!(metadata.leader().as_deref(), Some("coordinator-0"));
    metadata.become_leader().await.unwrap();
    assert_eq!(metadata.allocate_shard_ids(1).await.unwrap(), 5);
    metadata.close().await;
}

/// The errors that the thread of a test logs, by their messages.
#[derive(Clone, Default)]
struct LoggedErrors(Arc<Mutex<Vec<String>>>);

impl Subscriber for LoggedErrors {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() == Level::ERROR
    }

    fn event(&self, event: &Event<'_>) {
        event.record(&mut |field: &Field, value: &dyn Debug| {
            if field.name() == "message" {
                self.0.lock().unwrap().push(format!("{value:?}"));
            }
        });
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

/// Someone else stored the status, which nobody does but for a coordinator that doesn't know yet that it lost the
/// leadership: the one that leads says so.
#[compio::test]
async fn test_a_version_conflict_while_leading_is_logged() {
    let logged = LoggedErrors::default();
    // tracing asks a subscriber once whether it wants a line, as long as it is the only one: another test,
    // without any, could have the answer kept for this one
    let _other = Dispatch::new(NoSubscriber::default());
    let _logger = tracing::subscriber::set_default(logged.clone());
    let store = store_with(Some(config()), Some(status())).await;
    let (metadata, _) = leader(&store).await;
    metadata.allocate_shard_ids(1).await.unwrap();
    assert!(logged.0.lock().unwrap().is_empty());

    put(&store, &status()).await;
    metadata.allocate_shard_ids(1).await.unwrap_err();
    assert_eq!(
        *logged.0.lock().unwrap(),
        ["Someone else stored the status while this coordinator leads: it takes it over again"]
    );
    metadata.close().await;
}

/// The task of a store is the only one that ends it. An end without a store does nothing.
#[test]
fn test_an_end_without_a_store_does_nothing() {
    let mut state = Status::default();
    state.end_store(Ok(Version::Stored("1".to_owned())));
    assert!(state.stored.is_none() && state.storing.is_none() && state.next.is_none());
}

/// Another coordinator stored the status: the store that is under way is refused, and the changes that wait
/// for the next one with it, as they were made on top of it.
#[compio::test]
async fn test_a_version_conflict_fails_the_changes_that_wait() {
    let Storing {
        store,
        metadata,
        faults,
    } = Storing::new().await;
    let take_over = async {
        settle().await;
        let mut newer = status();
        newer.shard_id_generator = 5;
        put(&store, &newer).await;
        faults.release_stores();
    };
    let (first, second, third, ()) = tokio::join!(
        metadata.allocate_shard_ids(1),
        metadata.allocate_shard_ids(1),
        metadata.delete_namespace_status("default"),
        take_over
    );
    for error in [first.unwrap_err(), second.unwrap_err(), third.unwrap_err()] {
        assert!(
            matches!(error, MetadataError::VersionOutdated(DocumentKind::Status)),
            "{error}"
        );
    }
    assert_eq!(faults.stores.get(), 1);
    metadata.leadership_lost().await;
    // Nothing of them is left once it leads again
    metadata.become_leader().await.unwrap();
    assert_eq!(metadata.allocate_shard_ids(1).await.unwrap(), 5);
    let current = metadata.status().await.unwrap();
    assert_eq!(current.namespaces, status().namespaces);
    metadata.close().await;
}

/// An operator who edits the configuration at the same time changes nothing for the cluster.
#[compio::test]
async fn test_metadata_config_version_conflict_keeps_the_leadership() {
    let store = store_with(Some(config()), Some(status())).await;
    let (metadata, faults) = leader(&store).await;
    faults.hold_stores();
    let mut changed = pin!(metadata.delete_namespace("default"));
    tokio::select! {
        biased;
        _ = &mut changed => panic!("it isn't stored"),
        () = settle() => {}
    }
    put(&store, &config()).await;
    faults.release_stores();
    let error = changed.await.unwrap_err();
    assert!(
        matches!(
            error,
            MetadataError::VersionOutdated(DocumentKind::Configuration)
        ),
        "{error}"
    );
    assert_eq!(metadata.allocate_shard_ids(1).await.unwrap(), 0);
    metadata.close().await;
}

/// The leadership goes and comes back before a store ends: the documents are loaded only once it has, with
/// the changes that waited for the next one.
#[compio::test]
async fn test_a_leadership_that_comes_back_waits_for_the_stores() {
    let Storing {
        store,
        metadata,
        faults,
    } = Storing::new().await;
    let lose_and_win = async {
        settle().await;
        store.revoke_leadership();
        metadata.leadership_lost().await;
        let release = async {
            settle().await;
            assert_eq!(faults.config_loads.get(), 1);
            assert_eq!(faults.status_loads.get(), 0);
            faults.release_stores();
        };
        tokio::join!(metadata.become_leader(), release).0
    };
    let (first, second, leads) = tokio::join!(
        metadata.allocate_shard_ids(1),
        metadata.allocate_shard_ids(1),
        lose_and_win
    );
    assert_eq!(first.unwrap(), 0);
    assert_eq!(second.unwrap(), 1);
    leads.unwrap();
    // The last one is that of the new leadership
    assert_eq!(faults.stores.get(), 3);
    assert_eq!(metadata.status().await.unwrap().shard_id_generator, 2);
    // Its version is the one of what is there
    assert_eq!(metadata.allocate_shard_ids(1).await.unwrap(), 2);
    metadata.close().await;
}

/// The leadership comes back, but another coordinator had it, and stored the status.
#[compio::test]
async fn test_a_leadership_that_comes_back_after_another_one() {
    let Storing {
        store,
        metadata,
        faults,
    } = Storing::new().await;
    let lose_and_win = async {
        settle().await;
        store.revoke_leadership();
        metadata.leadership_lost().await;
        let (other, _) = leader(&store).await;
        assert_eq!(other.allocate_shard_ids(5).await.unwrap(), 0);
        other.close().await;
        let release = async {
            settle().await;
            faults.release_stores();
        };
        tokio::join!(metadata.become_leader(), release).0
    };
    let (first, second, leads) = tokio::join!(
        metadata.allocate_shard_ids(1),
        metadata.allocate_shard_ids(1),
        lose_and_win
    );
    first.unwrap_err();
    second.unwrap_err();
    leads.unwrap();
    assert_eq!(metadata.allocate_shard_ids(1).await.unwrap(), 5);
    metadata.close().await;
}

/// Those that read while there is no snapshot wait for one load, and a load that fails is reported to each
/// without being kept.
#[compio::test]
async fn test_metadata_reads_return_status_load_error() {
    let store = store_with(Some(config()), Some(status())).await;
    let (metadata, faults) = standby(&store);
    faults.fail_loads(DocumentKind::Status);
    let error = metadata.status().await.unwrap_err();
    assert_eq!(error.to_string(), "load failure");

    faults.load.take();
    faults.status_loads.set(0);
    let (first, second) = tokio::join!(metadata.status(), metadata.status());
    assert_eq!(*first.unwrap(), status());
    assert_eq!(*second.unwrap(), status());
    assert_eq!(faults.status_loads.get(), 1);
    metadata.close().await;
}

/// After a store that failed, a change fails rather than being made on what may be outdated.
#[compio::test]
async fn test_metadata_status_writes_return_load_error() {
    let store = store_with(Some(config()), Some(status())).await;
    let (metadata, faults) = leader(&store).await;
    faults.fail_stores();
    metadata.allocate_shard_ids(1).await.unwrap_err();
    faults.fail_loads(DocumentKind::Status);
    let error = metadata.allocate_shard_ids(1).await.unwrap_err();
    assert_eq!(error.to_string(), "load failure");
    assert_eq!(faults.stores.get(), 1);
    metadata.close().await;
}

/// The metadata on the memory of the simulation: another coordinator goes on where the first one stopped.
#[compio::test]
async fn test_metadata_takes_over() {
    let store = store_with(Some(config()), None).await;
    let (first, _) = leader(&store).await;
    let (second, _) = standby(&store);
    first
        .create_namespace_status("default", namespace_status(&[0]))
        .await
        .unwrap();
    let instance_id = first.status().await.unwrap().instance_id.clone();
    let (took_over, ()) = tokio::join!(second.become_leader(), first.close());
    took_over.unwrap();
    let status = second.status().await.unwrap();
    assert_eq!(status.instance_id, instance_id);
    assert_eq!(status.namespaces["default"], namespace_status(&[0]));
    let provider: &FakeProvider = &second.provider;
    assert_eq!(provider.leader().as_deref(), Some("coordinator-0"));
    second.close().await;
}
