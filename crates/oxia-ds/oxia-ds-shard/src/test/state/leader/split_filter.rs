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

use std::cell::Cell;
use std::time::Duration;

use buffa::Message;
use oxia_async::CancellationToken;
use oxia_ds_db::kvstore::tests::DirFs;
use oxia_ds_db::tests::{
    control_entry, feature_enable, follow, index, index_key_of, key_exists, notification_batch,
    read_notifications, record_term, session_of, shadow_of, split, text, write, write_entry,
};
use oxia_ds_db::{Database, Db, DbError, TermConfig};
use oxia_key::hash::xxh332;
use oxia_proto::io::oxia::proto::v1::{
    GetRequest, HashRange, Int32HashRange, PutRequest, Status, WriteRequest,
};
use oxia_proto::proto::SessionMetadata;
use oxia_proto::replication::{LogEntry, SnapshotResponse};
use oxia_rt::spawn;

use super::*;
use crate::log::tests::databases;
use crate::state::leader::quorum::append_value;
use crate::state::leader::tests::{
    Env, NAMESPACE, add_follower, become_leader, capture_logs, follower_head, freeze,
    get as get_record, new_term, new_term_with_features, read_all, simulate,
};
use crate::transport::tests::SnapshotEvent;
use crate::{NewFollower, Observer, Role, ShardControl, SplitRange};

#[compio::test]
async fn test_leader_controller_deferred_split_filter() {
    simulate(async |env| {
        let (left, right) = split_keys_with("key-{}", 5);
        let mut write = split_child_records(5, &left, &right);
        let (bulk_left, bulk_right) = split_keys_with("bulk-{}", 1500);
        for key in bulk_left.iter().chain(&bulk_right) {
            write.puts.push(PutRequest {
                key: key.as_bytes().to_vec(),
                value: b"v".to_vec(),
                ..PutRequest::default()
            });
        }
        new_split_child_db(&env, &write).await;

        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[Feature::FEATURE_SPLIT_DEFERRED_FILTER])
            .await
            .unwrap();
        env.eventually(async || !lc.db().await.unwrap().is_split_pending())
            .await;

        let db = lc.db().await.unwrap();
        for put in &write.puts[1..] {
            let kept = in_child(&put.key);
            assert_eq!(key_exists(&db, &put.key).await, kept, "{}", text(&put.key));
            if let Some(index) = put.secondary_indexes.first() {
                let index_key = index_key_of(&put.key, "idx", &text(&index.secondary_key));
                assert_eq!(
                    key_exists(&db, &index_key).await,
                    kept,
                    "{}",
                    text(&put.key)
                );
            }
            if let Some(session_id) = put.session_id {
                let shadow = shadow_of(session_id, &put.key);
                assert_eq!(key_exists(&db, &shadow).await, kept, "{}", text(&put.key));
            }
        }
        assert!(key_exists(&db, &session_of(5)).await);
        drop(db);
        lc.add_follower(&CancellationToken::new(), observer_request())
            .await
            .unwrap();
        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_deferred_split_filter_waits_for_quorum() {
    simulate(async |env| {
        let (left, right) = split_keys_with("key-{}", 5);
        new_split_child_db(&env, &split_child_records(5, &left, &right)).await;
        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 3, &[Feature::FEATURE_SPLIT_DEFERRED_FILTER])
            .await
            .unwrap();
        add_follower(&lc, 2, "f1", (-1, -1), None).await.unwrap();

        oxia_rt::sleep(Duration::from_secs(1)).await;
        assert_eq!(
            lc.log().await.last_offset(),
            -1,
            "the leader proposed a step of the filter"
        );
        assert!(lc.db().await.unwrap().is_split_pending());

        let err = lc
            .add_follower(&CancellationToken::new(), observer_request())
            .await
            .unwrap_err();
        assert!(matches!(err, ShardError::SplitFilterPending), "{err}");

        let gets = [&left[0], &right[0]]
            .map(|key| GetRequest {
                key: key.as_bytes().to_vec(),
                ..GetRequest::default()
            })
            .to_vec();
        let responses = read_all(&lc, gets).await.unwrap();
        assert_eq!(responses[0].status.as_known(), Some(Status::OK));
        assert_eq!(responses[1].status.as_known(), Some(Status::KEY_NOT_FOUND));
        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_start_deferred_split_filter_stops_when_term_changes() {
    simulate(async |env| {
        let (left, right) = split_keys_with("key-{}", 5);
        new_split_child_db(&env, &split_child_records(5, &left, &right)).await;
        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 3, &[Feature::FEATURE_SPLIT_DEFERRED_FILTER])
            .await
            .unwrap();
        oxia_rt::sleep(Duration::from_millis(200)).await;

        new_term(&lc, 3).await.unwrap();
        oxia_rt::sleep(Duration::from_millis(200)).await;
        assert_eq!(lc.settled_role().await, Role::Fenced);
        assert_eq!(lc.term().await, 3);
        assert!(lc.db().await.unwrap().is_split_pending());
        assert_eq!(
            lc.log().await.last_offset(),
            -1,
            "the leader proposed a step of the filter"
        );
        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_start_deferred_split_filter_without_feature() {
    simulate(async |env| {
        new_split_child_db_without_feature(&env).await;

        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[]).await.unwrap();
        oxia_rt::sleep(Duration::from_millis(500)).await;
        assert!(lc.db().await.unwrap().is_split_pending());
        assert_eq!(
            lc.log().await.last_offset(),
            -1,
            "the leader proposed a step of the filter"
        );
        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_apply_deferred_split_filter() {
    let logs = capture_logs(async {
        simulate(async |env| {
            new_split_child_db_without_feature(&env).await;
            let lc = env.open().await;
            new_term(&lc, 2).await.unwrap();
            become_leader(&lc, 2, 1, &[]).await.unwrap();

            let (quorum, db) = (lc.quorum().await, lc.db().await.unwrap());
            let failure = append_value(&quorum, vec![0xff]).await;
            quorum.settle().await.unwrap();

            let stopped = Rc::new(Cell::new(false));
            let deletion = {
                let stopped = Rc::clone(&stopped);
                spawn(async move {
                    delete_records(&quorum, &db).await;
                    stopped.set(true);
                })
            };
            oxia_rt::sleep(Duration::from_secs(1)).await;
            assert!(!stopped.get(), "the deletion stopped while the shard leads");
            new_term(&lc, 3).await.unwrap();
            deletion.await.unwrap();
            let err = failure.await.unwrap_err();
            assert!(matches!(err, ShardError::EntryNotApplied { .. }), "{err}");

            assert!(stopped.get());
            assert!(lc.db().await.unwrap().is_split_pending());
            lc.close().await;
        })
        .await;
    })
    .await;
    assert!(
        logs.iter().any(|line| line
            .contains("Stopped deleting the records outside the hash range of the shard")),
        "{logs:#?}"
    );
}

#[compio::test]
async fn test_leader_controller_apply_deferred_split_filter_frozen() {
    let logs = capture_logs(async {
        simulate(async |env| {
            let (left, right) = split_keys_with("key-{}", 5);
            new_split_child_db(&env, &split_child_records(5, &left, &right)).await;
            let lc = env.open().await;
            new_term(&lc, 2).await.unwrap();
            become_leader(&lc, 2, 3, &[Feature::FEATURE_SPLIT_DEFERRED_FILTER])
                .await
                .unwrap();
            let last_offset = lc.log().await.last_offset();

            freeze(&lc, 2, true).await.unwrap();
            let (quorum, db) = (lc.quorum().await, lc.db().await.unwrap());
            let err = delete_next_records(&quorum).await.unwrap_err();
            assert!(matches!(err, ShardError::NotLeader { .. }), "{err}");
            let stopped = Rc::new(Cell::new(false));
            let deletion = {
                let (quorum, stopped) = (Rc::clone(&quorum), Rc::clone(&stopped));
                spawn(async move {
                    delete_records(&quorum, &db).await;
                    stopped.set(true);
                })
            };
            oxia_rt::sleep(Duration::from_secs(1)).await;
            assert!(!stopped.get(), "the deletion stopped while the shard leads");
            new_term(&lc, 3).await.unwrap();
            deletion.await.unwrap();

            assert!(stopped.get());
            let err = delete_next_records(&quorum).await.unwrap_err();
            assert!(matches!(err, ShardError::NotLeader { .. }), "{err}");
            assert_eq!(
                lc.log().await.last_offset(),
                last_offset,
                "a step of the filter was proposed"
            );
            assert!(lc.db().await.unwrap().is_split_pending());
            lc.close().await;
        })
        .await;
    })
    .await;
    let retries = logs
        .iter()
        .filter(|line| {
            line.contains("Failed to delete records outside the hash range of the shard, retrying")
        })
        .count();
    assert!(retries >= 1, "{logs:#?}");
}

#[compio::test]
async fn test_leader_controller_split_child_copies_parent() {
    simulate(async |env| {
        // As the term pins the second, the child holds all the records of its parent
        let features = [
            Feature::FEATURE_DB_CHECKSUM,
            Feature::FEATURE_SPLIT_DEFERRED_FILTER,
        ];
        let lc = env.open().await;
        new_term_with_features(&lc, 1, &features).await;
        become_leader(&lc, 1, 1, &features).await.unwrap();
        let (left, right) = split_keys_with("key-{}", 5);
        let put = |key: &str, expected_version_id: Option<i64>| PutRequest {
            key: key.as_bytes().to_vec(),
            value: format!("value-{key}").into_bytes(),
            expected_version_id,
            ..PutRequest::default()
        };
        let write = async |puts: Vec<PutRequest>| {
            let request = WriteRequest {
                puts,
                ..WriteRequest::default()
            };
            lc.write_and_wait(request).await.unwrap()
        };

        let seeded = write(vec![put(&left[0], None), put(&right[0], None)]).await;
        *env.replication_provider.send_snapshot.borrow_mut() = Box::new(|_| Ok(()));
        lc.add_follower(&CancellationToken::new(), child_observer_request())
            .await
            .unwrap();
        let mut child = install_split_snapshot(&env).await;
        let snapshot_offset = child.reader().applied_offset();

        write(vec![put(&right[1], None), put(&left[1], None)]).await;
        write(vec![put(&right[2], None)]).await;
        let version = seeded.puts[1].version.version_id;
        let response = write(vec![put(&right[0], Some(version))]).await;
        assert_eq!(response.puts[0].status, Status::OK);
        let response = write(vec![put(&right[1], Some(1000))]).await;
        assert_eq!(response.puts[0].status, Status::UNEXPECTED_VERSION_ID);
        let rejected = PutRequest {
            partition_key: Some(left[0].clone().into()),
            sequence_key_delta: vec![0],
            ..put("seq", None)
        };
        let request = WriteRequest {
            puts: vec![rejected],
            ..WriteRequest::default()
        };
        let err = lc.write_and_wait(request).await.unwrap_err();
        assert!(matches!(err, ShardError::WriteRejected(_)), "{err}");
        let get = GetRequest {
            key: left[1].as_bytes().to_vec(),
            ..GetRequest::default()
        };
        let current = read_all(&lc, vec![get]).await.unwrap();
        let version = current[0].version.version_id;
        let response = write(vec![put(&left[1], Some(version))]).await;
        assert_eq!(response.puts[0].status, Status::OK);
        write(vec![
            put(&left[2], None),
            put(&right[3], None),
            put(&left[3], None),
        ])
        .await;

        let head = lc.get_status().await.unwrap().head_offset;
        env.apply_sent(CHILD_LEADER, &mut child, head).await;
        let parent = lc.db().await.unwrap();
        for key in &left[..4] {
            assert_eq!(
                get_record(&parent, key).await,
                get_record(&child, key).await
            );
        }
        for key in &right[..4] {
            assert_eq!(get_record(&child, key).await.status, Status::KEY_NOT_FOUND);
        }

        let mut recorded = 0;
        for offset in snapshot_offset + 1..=head {
            let expected = notification_batch(&parent, offset).await;
            let actual = notification_batch(&child, offset).await;
            assert_eq!(expected.is_some(), actual.is_some(), "{offset}");
            if let (Some(expected), Some(mut actual)) = (expected, actual) {
                assert_eq!(actual.shard, CHILD_SHARD);
                actual.shard = expected.shard;
                assert_eq!(expected, actual, "{offset}");
                recorded += 1;
            }
        }
        assert!(recorded > 0);

        let mut reader = child.reader().notifications(snapshot_offset);
        let mut delivered = 0;
        while let Some(batches) = read_notifications(&mut reader).await.unwrap() {
            for batch in batches {
                let parent_batch = notification_batch(&parent, batch.offset).await.unwrap();
                let expected: Vec<_> = parent_batch
                    .notifications
                    .iter()
                    .filter_map(|n| n.key.clone())
                    .filter(|key| in_child(key))
                    .collect();
                let actual: Vec<_> = batch
                    .notifications
                    .iter()
                    .filter_map(|n| n.key.clone())
                    .collect();
                assert_eq!(expected, actual, "{}", batch.offset);
                delivered += 1;
            }
        }
        assert_eq!(delivered, recorded);

        let next = vec![put(&left[4], None)];
        let request = WriteRequest {
            puts: next.clone(),
            ..WriteRequest::default()
        };
        let response = write(next).await;
        assert_eq!(
            response.puts[0].version.version_id,
            put_version(&mut child, &request, head + 1).await
        );

        child.close().await.unwrap();
        drop(parent);
        lc.close().await;
    })
    .await;
}

/// The shard of the split child that keeps [`child_range`].
const CHILD_SHARD: i64 = 2;

/// The member that leads the child, which observes the parent.
const CHILD_LEADER: &str = "child-leader";

/// The version id of the record that `request`, applied at `offset`, puts.
async fn put_version<F: Fs>(db: &mut Db<F>, request: &WriteRequest, offset: i64) -> i64 {
    let response = write(db, request, offset).await.unwrap();
    response.puts[0].version.version_id
}

/// The range that the child keeps of its parent's.
fn child_range() -> HashRange {
    HashRange {
        min: 0,
        max: u32::MAX / 2,
        ..HashRange::default()
    }
}

fn in_child(key: &[u8]) -> bool {
    let range = child_range();
    (range.min..=range.max).contains(&xxh332(key))
}

/// The first `count` keys of `format` that the child keeps, and the first `count` that it doesn't.
fn split_keys_with(format: &str, count: usize) -> (Vec<String>, Vec<String>) {
    let (mut kept, mut others) = (Vec::new(), Vec::new());
    for i in 0.. {
        if kept.len() == count && others.len() == count {
            break;
        }
        let key = format.replace("{}", &i.to_string());
        let keys = if in_child(key.as_bytes()) {
            &mut kept
        } else {
            &mut others
        };
        if keys.len() < count {
            keys.push(key);
        }
    }
    (kept, others)
}

/// The write of the records at the keys `left` and `right`, each with an entry in an index, every
/// other one of the session `session_id`, which it creates.
fn split_child_records(session_id: i64, left: &[String], right: &[String]) -> WriteRequest {
    let metadata = SessionMetadata {
        timeout_ms: 10_000,
        ..SessionMetadata::default()
    };
    let session = PutRequest {
        key: session_of(session_id),
        value: metadata.encode_to_vec(),
        ..PutRequest::default()
    };
    let records = left.iter().chain(right).enumerate();
    let records = records.map(|(i, key)| PutRequest {
        key: key.as_bytes().to_vec(),
        value: format!("value-{key}").into_bytes(),
        secondary_indexes: vec![index("idx", &format!("sec-{:02}", i % 7))],
        session_id: (i % 2 == 0).then_some(session_id),
        ..PutRequest::default()
    });
    WriteRequest {
        puts: [session].into_iter().chain(records).collect(),
        ..WriteRequest::default()
    }
}

/// Makes the database of the shard the one of the child, which holds the `records` of its parent,
/// and whose leader can delete those that the child doesn't keep.
async fn new_split_child_db(env: &Env, records: &WriteRequest) {
    let enable = feature_enable(&[Feature::FEATURE_SPLIT_DEFERRED_FILTER]);
    let entries = [control_entry(0, enable), write_entry(1, records.clone())];
    split_child_db_of(env, &entries).await;
}

/// As [`new_split_child_db`], but no entry of the parent enabled the feature: the leader of the
/// child can't delete the records.
async fn new_split_child_db_without_feature(env: &Env) {
    let (left, right) = split_keys_with("key-{}", 5);
    let records = split_child_records(5, &left, &right);
    split_child_db_of(env, &[write_entry(0, records)]).await;
}

/// Makes the database of the shard the one of the child, whose parent wrote `entries`.
async fn split_child_db_of(env: &Env, entries: &[LogEntry]) {
    let mut db = env.open_db().await;
    for entry in entries {
        follow(&mut db, entry).await.unwrap();
    }
    let config = TermConfig {
        features: vec![Feature::FEATURE_SPLIT_DEFERRED_FILTER.into()],
        ..TermConfig::default()
    };
    record_term(&mut db, 1, &config, 0).await.unwrap();
    split(&mut db, &split_range()).await.unwrap();
    assert!(db.reader().is_split_pending());
    db.close().await.unwrap();
}

/// What the child keeps. It still holds the other records: the term of the parent pins
/// `FEATURE_SPLIT_DEFERRED_FILTER`.
fn split_range() -> SplitRange {
    SplitRange {
        hash_range: child_range(),
        parent_hash_range: None,
    }
}

fn observer_request() -> NewFollower {
    let range = HashRange {
        max: 10,
        ..HashRange::default()
    };
    observer("child", 2, 3, range)
}

fn child_observer_request() -> NewFollower {
    observer(CHILD_LEADER, 1, CHILD_SHARD, child_range())
}

/// The member `name` of the split child `shard`, which holds nothing yet, and keeps `range`: it
/// observes the parent in `term`.
fn observer(name: &str, term: i64, shard: i64, range: HashRange) -> NewFollower {
    NewFollower {
        term,
        head: follower_head(name, (-1, -1), None),
        observer: Some(Observer {
            target_shard: Some(shard),
            split_hash_range: Some(Int32HashRange {
                min_hash_inclusive: range.min,
                max_hash_inclusive: range.max,
                ..Int32HashRange::default()
            }),
            ..Observer::default()
        }),
        ..NewFollower::default()
    }
}

/// Loads the snapshot that the leader sends as the database of the child, on a filesystem of its
/// own, which renames directories.
async fn install_split_snapshot(env: &Env) -> Db<DirFs> {
    let databases = databases(DirFs::default(), "data");
    let loader = databases.load_snapshot(NAMESPACE, CHILD_SHARD).await;
    let mut loader = loader.unwrap();
    while let SnapshotEvent::Chunk(chunk) = env.replication_provider.snapshot_event().await {
        let name = std::str::from_utf8(&chunk.name).unwrap();
        loader
            .add_chunk(name, chunk.chunk_index, chunk.chunk_count, &chunk.content)
            .await
            .unwrap();
    }
    loader.finish().await.unwrap();
    let range = split_range();
    let opened = databases.open_snapshot(NAMESPACE, CHILD_SHARD, &loader);
    let mut child = opened.await.unwrap();
    child.keep_range(&range, 0).await.unwrap();
    child.close().await.unwrap();
    loader.complete().await.unwrap();
    loader.close().await.unwrap();
    // The child has no log yet
    let finished = databases.finish_install(NAMESPACE, CHILD_SHARD, async || Ok::<_, DbError>(()));
    finished.await.unwrap();
    let child = databases.open(NAMESPACE, CHILD_SHARD, None).await.unwrap();
    assert!(child.reader().is_split_pending());
    env.replication_provider
        .respond_snapshot(Ok(SnapshotResponse {
            ack_offset: child.reader().applied_offset(),
            ..SnapshotResponse::default()
        }));
    child
}
