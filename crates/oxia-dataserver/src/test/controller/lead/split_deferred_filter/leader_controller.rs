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

use crate::controller::lead::leader_controller::LeaderError;
use oxia_proto::replication::Feature;
use oxia_proto::replication::ServingStatus;
use roble::Fs;
use tokio::sync::oneshot;

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use buffa::{Message, MessageView};
use oxia_proto::io::oxia::proto::v1::{
    GetRequest, PutRequest, Status, WriteRequest, WriteRequestView, WriteResponse,
};

use super::fixtures::{
    CHILD_SHARD, add_split_observer, apply_observer_entries, child_observer_request, in_child,
    install_split_snapshot, new_split_child_db, new_split_child_db_without_feature,
    observer_request, split_child_records, split_keys_with, stored,
};
use crate::controller::lead::WrapperUpdateCallback;
use crate::controller::lead::leader_controller::split_deferred_filter::split_deferred_filter::*;
use crate::controller::lead::leader_controller::tests::{
    add_follower, become_leader, capture_logs, freeze, get as get_record, new_term,
    new_term_with_features, read_all, simulate,
};
use oxia_db::tests::{index_key_of, session_of, shadow_of};
use oxia_db::tests::{notification_batch, read_notifications, text};
use oxia_db::{Db, DbError};

#[test]
fn test_leader_controller_deferred_split_filter() {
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
        new_split_child_db(&env, &write)
            .await
            .close()
            .await
            .unwrap();

        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[Feature::FEATURE_SPLIT_DEFERRED_FILTER])
            .await
            .unwrap();
        env.eventually(|| lc.db().unwrap().deferred_split_filter().is_none())
            .await;

        let db = lc.db().unwrap();
        for put in &write.puts[1..] {
            let kept = in_child(&put.key);
            assert_eq!(stored(&db, &put.key).await, kept, "{}", text(&put.key));
            if let Some(index) = put.secondary_indexes.first() {
                let index_key = index_key_of(&put.key, "idx", &text(&index.secondary_key));
                assert_eq!(stored(&db, &index_key).await, kept, "{}", text(&put.key));
            }
            if let Some(session_id) = put.session_id {
                let shadow = shadow_of(session_id, &put.key);
                assert_eq!(stored(&db, &shadow).await, kept, "{}", text(&put.key));
            }
        }
        assert!(stored(&db, &session_of(5)).await);
        drop(db);
        add_split_observer(&lc, &observer_request()).await.unwrap();
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_deferred_split_filter_waits_for_quorum() {
    simulate(async |env| {
        let (left, right) = split_keys_with("key-{}", 5);
        new_split_child_db(&env, &split_child_records(5, &left, &right))
            .await
            .close()
            .await
            .unwrap();
        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 3, &[Feature::FEATURE_SPLIT_DEFERRED_FILTER])
            .await
            .unwrap();
        add_follower(&lc, 2, "f1", (-1, -1), None).await.unwrap();

        env.runtime
            .sleep(10 * SPLIT_FILTER_QUORUM_CHECK_INTERVAL)
            .await;
        assert_eq!(
            lc.wal.last_offset(),
            -1,
            "the leader proposed a step of the filter"
        );
        assert!(lc.db().unwrap().deferred_split_filter().is_some());

        let err = add_split_observer(&lc, &observer_request())
            .await
            .unwrap_err();
        assert!(matches!(err, LeaderError::SplitFilterPending), "{err}");

        let gets = [&left[0], &right[0]]
            .map(|key| GetRequest {
                key: key.as_bytes().to_vec(),
                ..GetRequest::default()
            })
            .to_vec();
        let responses = read_all(&lc, gets).await.unwrap();
        assert_eq!(responses[0].status.as_known(), Some(Status::OK));
        assert_eq!(responses[1].status.as_known(), Some(Status::KEY_NOT_FOUND));
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_start_deferred_split_filter_stops_when_term_changes() {
    simulate(async |env| {
        let (left, right) = split_keys_with("key-{}", 5);
        new_split_child_db(&env, &split_child_records(5, &left, &right))
            .await
            .close()
            .await
            .unwrap();
        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 3, &[Feature::FEATURE_SPLIT_DEFERRED_FILTER])
            .await
            .unwrap();
        env.runtime
            .sleep(2 * SPLIT_FILTER_QUORUM_CHECK_INTERVAL)
            .await;

        new_term(&lc, 3).await.unwrap();
        assert_eq!(lc.split_filter_quorum(2, 0), (false, false));
        env.runtime
            .sleep(2 * SPLIT_FILTER_QUORUM_CHECK_INTERVAL)
            .await;
        assert_eq!(lc.status(), ServingStatus::FENCED);
        assert_eq!(lc.term(), 3);
        assert!(lc.db().unwrap().deferred_split_filter().is_some());
        assert_eq!(
            lc.wal.last_offset(),
            -1,
            "the leader proposed a step of the filter"
        );
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_start_deferred_split_filter_without_feature() {
    simulate(async |env| {
        new_split_child_db_without_feature(&env).await;

        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[]).await.unwrap();
        env.runtime.sleep(Duration::from_millis(500)).await;
        assert!(lc.db().unwrap().deferred_split_filter().is_some());
        assert_eq!(
            lc.wal.last_offset(),
            -1,
            "the leader proposed a step of the filter"
        );
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_apply_deferred_split_filter() {
    let logs = capture_logs(|| {
        simulate(async |env| {
            new_split_child_db_without_feature(&env).await;
            let lc = env.open().await;
            new_term(&lc, 2).await.unwrap();
            become_leader(&lc, 2, 1, &[]).await.unwrap();

            lc.apply_deferred_split_filter(3).await;
            let err = lc.propose_split_filter_step(3).await.unwrap_err();
            assert!(matches!(err, LeaderError::NotLeader), "{err}");

            let (failed, failure) = oneshot::channel();
            lc.propose(|_| vec![0xff], Some(failed)).await.unwrap();
            lc.sync().await.unwrap();

            let stopped = Rc::new(Cell::new(false));
            let deletion = {
                let (lc, stopped) = (Rc::clone(&lc), Rc::clone(&stopped));
                env.runtime.spawn(async move {
                    lc.apply_deferred_split_filter(2).await;
                    stopped.set(true);
                })
            };
            env.runtime.sleep(Duration::from_secs(1)).await;
            assert!(!stopped.get(), "the deletion stopped while the shard leads");
            new_term(&lc, 3).await.unwrap();
            deletion.await;
            let err = failure.await.unwrap().unwrap_err();
            assert!(matches!(err, LeaderError::NotApplied { .. }), "{err}");

            assert!(stopped.get());
            assert!(lc.db().unwrap().deferred_split_filter().is_some());
            lc.close().await.unwrap();
        });
    });
    let retries = logs
        .iter()
        .filter(|line| {
            line.contains("Failed to delete records outside the hash range of the shard, retrying")
        })
        .count();
    assert!(retries >= 1, "{logs:#?}");
    assert!(
        logs.iter().any(|line| line
            .contains("Stopped deleting the records outside the hash range of the shard")),
        "{logs:#?}"
    );
}

#[test]
fn test_leader_controller_apply_deferred_split_filter_frozen() {
    simulate(async |env| {
        let (left, right) = split_keys_with("key-{}", 5);
        new_split_child_db(&env, &split_child_records(5, &left, &right))
            .await
            .close()
            .await
            .unwrap();
        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 3, &[Feature::FEATURE_SPLIT_DEFERRED_FILTER])
            .await
            .unwrap();
        let last_offset = lc.wal.last_offset();

        freeze(&lc, 2, true).await.unwrap();
        let err = lc.propose_split_filter_step(2).await.unwrap_err();
        assert!(matches!(err, LeaderError::NotLeader), "{err}");
        let stopped = Rc::new(Cell::new(false));
        let deletion = {
            let (lc, stopped) = (Rc::clone(&lc), Rc::clone(&stopped));
            env.runtime.spawn(async move {
                lc.apply_deferred_split_filter(2).await;
                stopped.set(true);
            })
        };
        env.runtime.sleep(Duration::from_secs(1)).await;
        assert!(!stopped.get(), "the deletion stopped while the shard leads");
        new_term(&lc, 3).await.unwrap();
        deletion.await;

        assert!(stopped.get());
        assert_eq!(
            lc.wal.last_offset(),
            last_offset,
            "a step of the filter was proposed"
        );
        assert!(lc.db().unwrap().deferred_split_filter().is_some());
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_split_child_copies_parent() {
    simulate(async |env| {
        let checksum = [Feature::FEATURE_DB_CHECKSUM];
        let lc = env.open().await;
        new_term_with_features(&lc, 1, &checksum).await;
        become_leader(&lc, 1, 1, &checksum).await.unwrap();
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
            lc.write(request).await.unwrap()
        };

        let seeded = write(vec![put(&left[0], None), put(&right[0], None)]).await;
        *env.rpc.send_snapshot.borrow_mut() = Box::new(|_| Ok(()));
        add_split_observer(&lc, &child_observer_request())
            .await
            .unwrap();
        let (child, snapshot_offset) = install_split_snapshot(&env).await;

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
        let err = lc.write(request).await.unwrap_err();
        assert!(
            matches!(err, LeaderError::Db(DbError::WriteRejected(_))),
            "{err}"
        );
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

        let head = lc.get_status().await.head_offset;
        apply_observer_entries(&env, &child, snapshot_offset, head).await;
        let parent = lc.db().unwrap();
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

        let mut reader = child.notifications_reader(snapshot_offset + 1);
        let mut delivered = 0;
        while let Some(batches) = read_notifications(&child, &mut reader).await.unwrap() {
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

        let next = WriteRequest {
            puts: vec![put(&left[4], None)],
            ..WriteRequest::default()
        };
        assert_eq!(
            put_version(&parent, &next, head + 1).await,
            put_version(&child, &next, head + 1).await
        );

        child.close().await.unwrap();
        drop(parent);
        lc.close().await.unwrap();
    });
}

/// The version id of the record that `write`, applied at `offset`, puts.
async fn put_version<F: Fs>(db: &Db<F>, write: &WriteRequest, offset: i64) -> i64 {
    let bytes = write.encode_to_vec();
    let view = WriteRequestView::decode_view(&bytes).unwrap();
    let callback = &mut WrapperUpdateCallback::default();
    let mut response = WriteResponse::default();
    db.process_write(view, offset, 0, callback, &mut response)
        .await
        .unwrap();
    response.puts[0].version.version_id
}
