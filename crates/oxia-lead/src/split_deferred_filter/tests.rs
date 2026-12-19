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
use std::pin::pin;
use std::rc::Rc;
use std::time::Duration;

use buffa::{Message, MessageView};
use oxia_hash::xxh332;
use oxia_proto::io::oxia::proto::v1::{
    DeleteRequest, GetRequest, GetRequestView, GetResponse, HashRange, KeyComparisonType,
    ListRequest, ListRequestView, NotificationType, PutRequest, RangeScanRequest,
    RangeScanRequestView, SecondaryIndex, Status, WriteRequest, WriteRequestView, WriteResponse,
};
use oxia_proto::proto::{FeatureEnableRequest, SessionMetadata};
use roble::sim::SimFs;

use super::*;
use crate::leader_controller::tests::{
    Env, Lc, NAMESPACE, SHARD, add_follower, become_leader, capture_logs, freeze,
    get as get_record, new_term, new_term_with_features, read_all, simulate,
};
use crate::tests::{index_key_of, session_of, shadow_of};
use crate::{
    IndexGetBuf, WrapperUpdateCallback, secondary_index_get, secondary_index_list,
    secondary_index_range_scan,
};
use oxia_compare::Encoder;
use oxia_db::kvstore::{Comparison, GetBuf, IteratorOpts};
use oxia_db::split_deferred_filter::tests::{
    control, filter_excluding, index_entry_key, step_request,
};
use oxia_db::tests::{
    assert_read_failures, entry_of, notification_batch, poll_now, put, put_raw, read_notifications,
    text,
};
use oxia_db::{Db, DbError, DeferredSplitFilter as Filter, DeferredSplitFilter, UpdateCallback};
use oxia_proto::replication::{LogEntryView, SnapshotResponse};
use oxia_rpc_provider::tests::SnapshotEvent;
use oxia_statemachine::apply_log_entry;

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
fn test_secondary_indexes_deferred_split_filter() {
    simulate(async |env| {
        let (left, right) = split_keys_with("key-{}", 5);
        let write = split_child_records(5, &left, &right);
        let db = new_split_child_db(&env, &write).await;
        let mut kept: Vec<(String, String)> = write.puts[1..]
            .iter()
            .filter(|put| in_child(&put.key))
            .map(|put| {
                (
                    text(&put.secondary_indexes[0].secondary_key),
                    text(&put.key),
                )
            })
            .collect();
        kept.sort_by(|a, b| compare(&db, &a.0, &b.0).then_with(|| compare(&db, &a.1, &b.1)));
        let primaries: Vec<String> = kept.iter().map(|(_, primary)| primary.clone()).collect();

        assert_eq!(index_list(&db, "sec-", "sec-~", false).await, primaries);
        assert_eq!(index_range_scan(&db, "sec-", "sec-~").await, primaries);

        for i in -1..=7 {
            let key = format!("sec-{i:02}");
            let expected: Vec<String> = kept
                .iter()
                .filter(|(secondary, _)| *secondary == key)
                .map(|(_, primary)| primary.clone())
                .collect();
            assert_eq!(index_list(&db, &key, &key, true).await, expected, "{key}");
        }

        for i in -1..=7 {
            let probe = format!("sec-{i:02}");
            for comparison in [
                KeyComparisonType::EQUAL,
                KeyComparisonType::FLOOR,
                KeyComparisonType::LOWER,
                KeyComparisonType::CEILING,
                KeyComparisonType::HIGHER,
            ] {
                let mut expected: Option<&(String, String)> = None;
                for entry in &kept {
                    let order = compare(&db, &entry.0, &probe);
                    let other_key = expected.is_none_or(|e| entry.0 != e.0);
                    let matches = match comparison {
                        KeyComparisonType::EQUAL => order.is_eq() && expected.is_none(),
                        KeyComparisonType::FLOOR => order.is_le() && other_key,
                        KeyComparisonType::LOWER => order.is_lt() && other_key,
                        KeyComparisonType::CEILING => order.is_ge() && expected.is_none(),
                        _ => order.is_gt() && expected.is_none(),
                    };
                    if matches {
                        expected = Some(entry);
                    }
                }
                let response = index_get(&db, &probe, comparison).await;
                let context = format!("{comparison:?} {probe}");
                let Some(expected) = expected else {
                    assert_eq!(
                        response.status.as_known(),
                        Some(Status::KEY_NOT_FOUND),
                        "{context}"
                    );
                    continue;
                };
                assert_eq!(response.status.as_known(), Some(Status::OK), "{context}");
                assert_eq!(
                    response.secondary_index_key.as_deref(),
                    Some(expected.0.as_bytes()),
                    "{context}"
                );
                assert!(in_child(response.key.as_deref().unwrap()), "{context}");
            }
        }
        db.close().await.unwrap();
    });
}

#[test]
fn test_session_delete_deferred_split_filter_notifications() {
    simulate(async |env| {
        let (left, right) = split_keys_with("key-{}", 5);
        let mut write = split_child_records(5, &left, &right);
        let other_session = 6;
        let (other_left, other_right) = split_keys_with("other-{}", 1);
        write.puts.push(PutRequest {
            key: session_of(other_session),
            value: session_metadata(),
            ..PutRequest::default()
        });
        for key in [&other_left[0], &other_right[0]] {
            write.puts.push(PutRequest {
                key: key.as_bytes().to_vec(),
                value: b"v".to_vec(),
                session_id: Some(other_session),
                ..PutRequest::default()
            });
        }
        let db = new_split_child_db(&env, &write).await;
        db.enable_notifications(true);

        let end_session = |id| WriteRequest {
            deletes: vec![DeleteRequest {
                key: session_of(id),
                ..DeleteRequest::default()
            }],
            ..WriteRequest::default()
        };
        apply(&db, &end_session(other_session), 2, true).await;
        apply(&db, &end_session(5), 3, false).await;

        let deleted = async |offset| {
            let batch = notification_batch(&db, offset).await.unwrap();
            let mut keys: Vec<String> = batch
                .notifications
                .iter()
                .inspect(|entry| {
                    assert_eq!(
                        entry.value.r#type.as_known(),
                        Some(NotificationType::KEY_DELETED)
                    );
                })
                .map(|entry| text(entry.key.as_deref().unwrap()))
                .collect();
            keys.sort();
            keys
        };
        let mut parent_deleted = vec![other_left[0].clone(), other_right[0].clone()];
        parent_deleted.sort();
        assert_eq!(deleted(2).await, parent_deleted);
        let mut expected: Vec<String> = write
            .puts
            .iter()
            .filter(|put| put.session_id == Some(5) && in_child(&put.key))
            .map(|put| text(&put.key))
            .collect();
        expected.sort();
        assert_eq!(deleted(3).await, expected);

        for put in write.puts.iter().filter(|put| put.session_id.is_some()) {
            assert!(!stored(&db, &put.key).await, "{}", text(&put.key));
        }
        db.close().await.unwrap();
    });
}

#[test]
fn test_secondary_indexes_deferred_split_filter_racing_last_step() {
    simulate(async |env| {
        let (left, right) = split_keys_with("key-{}", 5);
        let write = split_child_records(5, &left, &right);
        let db = new_split_child_db(&env, &write).await;

        let request = list_request("sec-", "sec-~", false);
        let bytes = request.encode_to_vec();
        let mut it = secondary_index_list(&db, &ListRequestView::decode_view(&bytes).unwrap())
            .await
            .unwrap();
        let step = step_request(write.puts.len() as u32, 0);
        control(&db, &step, 2, &mut WrapperUpdateCallback::default())
            .await
            .unwrap();
        assert!(db.deferred_split_filter().is_none());
        let mut listed = Vec::new();
        while it.is_valid() {
            listed.push(text(it.key()));
            it.next().await.unwrap();
        }
        drop(it);
        let mut expected = left.clone();
        expected.sort();
        listed.sort();
        assert_eq!(listed, expected);
        db.close().await.unwrap();
    });
}

#[test]
fn test_secondary_indexes_deferred_split_filter_racing_last_step_floor() {
    simulate(async |env| {
        let (left, right) = split_keys_with("key-{}", 5);
        let write = with_separators(split_child_records(5, &left, &right));
        let db = cold(&env, new_split_child_db(&env, &write).await).await;

        env.fs.pause_at(1);
        let response = {
            let mut get = pin!(index_get(&db, "sec-06", KeyComparisonType::FLOOR));
            assert!(poll_now(get.as_mut()).is_pending());
            let step = step_request(write.puts.len() as u32, 0);
            control(&db, &step, 2, &mut WrapperUpdateCallback::default())
                .await
                .unwrap();
            assert!(db.deferred_split_filter().is_none());
            get.await
        };
        assert_eq!(response.status, Status::OK);
        assert_eq!(
            response.secondary_index_key.as_deref(),
            Some(&b"sec-04"[..])
        );
        assert_eq!(response.key.as_deref(), Some(left[4].as_bytes()));
        db.close().await.unwrap();
    });
}

#[test]
fn test_secondary_indexes_deferred_split_filter_replaced_record() {
    simulate(async |env| {
        let (left, right) = split_keys_with("key-{}", 5);
        let write = split_child_records(5, &left, &right);
        let db = new_split_child_db(&env, &write).await;
        let filter = db.deferred_split_filter().unwrap();

        let mut it = db.key_prefix_iterator(b"__oxia/idx/idx/", b"").unwrap();
        let replace = WriteRequest {
            puts: vec![PutRequest {
                key: right[0].as_bytes().to_vec(),
                value: b"child".to_vec(),
                partition_key: Some(left[0].as_bytes().to_vec()),
                ..PutRequest::default()
            }],
            ..WriteRequest::default()
        };
        apply(&db, &replace, 2, false).await;
        let entry = index_key_of(right[0].as_bytes(), "idx", "sec-05");
        assert!(!it.keeps_index_entry(&filter, &entry).await.unwrap());
        drop(it);
        assert!(index_list(&db, "sec-05", "sec-06", false).await.is_empty());
        db.close().await.unwrap();
    });
}

#[test]
fn test_secondary_indexes_deferred_split_filter_racing_writes() {
    for scan in [false, true] {
        simulate(async |env| {
            let (left, right) = split_keys_with("key-{}", 5);
            let db = new_split_child_db(&env, &split_child_records(5, &left, &right)).await;
            let race = WriteRequest {
                puts: vec![PutRequest {
                    key: left[2].as_bytes().to_vec(),
                    value: b"moved".to_vec(),
                    secondary_indexes: vec![index("sec-99")],
                    ..PutRequest::default()
                }],
                deletes: vec![DeleteRequest {
                    key: left[1].as_bytes().to_vec(),
                    ..DeleteRequest::default()
                }],
                ..WriteRequest::default()
            };
            let mut keys = Vec::new();
            if scan {
                let request = RangeScanRequest {
                    secondary_index_name: Some(b"idx".to_vec()),
                    start_inclusive: b"sec-".to_vec(),
                    end_exclusive: b"sec-~".to_vec(),
                    ..RangeScanRequest::default()
                };
                let bytes = request.encode_to_vec();
                let view = RangeScanRequestView::decode_view(&bytes).unwrap();
                let mut it = secondary_index_range_scan(&db, &view).await.unwrap();
                apply(&db, &race, 2, false).await;
                while it.is_valid() {
                    let record = it.record();
                    let key = text(record.key.as_deref().unwrap());
                    let secondary = format!("sec-{:02}", keys.len());
                    assert_eq!(
                        record.secondary_index_key.as_deref(),
                        Some(secondary.as_bytes())
                    );
                    assert_eq!(
                        record.value.as_deref(),
                        Some(format!("value-{key}").as_bytes())
                    );
                    keys.push(key);
                    it.next().await.unwrap();
                }
            } else {
                let request = list_request("sec-", "sec-~", false);
                let bytes = request.encode_to_vec();
                let view = ListRequestView::decode_view(&bytes).unwrap();
                let mut it = secondary_index_list(&db, &view).await.unwrap();
                apply(&db, &race, 2, false).await;
                while it.is_valid() {
                    keys.push(text(it.key()));
                    it.next().await.unwrap();
                }
            }
            assert_eq!(keys, left, "scan: {scan}");
            db.close().await.unwrap();
        });
    }
}

#[test]
fn test_secondary_indexes_deferred_split_filter_racing_writes_get() {
    simulate(async |env| {
        let (left, right) = split_keys_with("key-{}", 5);
        let db = new_split_child_db(
            &env,
            &with_separators(split_child_records(5, &left, &right)),
        )
        .await;
        let db = cold(&env, db).await;
        let race = WriteRequest {
            puts: vec![PutRequest {
                key: left[2].as_bytes().to_vec(),
                value: b"moved".to_vec(),
                secondary_indexes: vec![index("sec-99")],
                ..PutRequest::default()
            }],
            deletes: vec![DeleteRequest {
                key: left[1].as_bytes().to_vec(),
                ..DeleteRequest::default()
            }],
            ..WriteRequest::default()
        };
        let request = GetRequest {
            key: b"sec-02".to_vec(),
            secondary_index_name: Some(b"idx".to_vec()),
            include_value: true,
            ..GetRequest::default()
        };
        let bytes = request.encode_to_vec();
        let view = GetRequestView::decode_view(&bytes).unwrap();
        let (mut buf, mut response) = (IndexGetBuf::default(), GetResponse::default());

        env.fs.pause_at(1);
        {
            let mut get = pin!(secondary_index_get(&db, &view, &mut buf, &mut response));
            assert!(poll_now(get.as_mut()).is_pending());
            apply(&db, &race, 2, false).await;
            get.await.unwrap();
        }
        assert_eq!(response.status, Status::OK);
        assert_eq!(response.key.as_deref(), Some(left[2].as_bytes()));
        let value = format!("value-{}", left[2]);
        assert_eq!(response.value.as_deref(), Some(value.as_bytes()));
        db.close().await.unwrap();
    });
}

#[test]
fn test_secondary_indexes_deferred_split_filter_query_end() {
    simulate(async |env| {
        let (left, right) = split_keys_with("key-{}", 100);
        let large = vec![b'v'; 20 * 1024];
        let mut write = WriteRequest {
            puts: vec![PutRequest {
                key: left[0].as_bytes().to_vec(),
                value: large.clone(),
                secondary_indexes: vec![index("a")],
                ..PutRequest::default()
            }],
            ..WriteRequest::default()
        };
        for (i, key) in right.iter().enumerate() {
            write.puts.push(PutRequest {
                key: key.as_bytes().to_vec(),
                value: large.clone(),
                secondary_indexes: vec![index(&format!("b-{i:03}"))],
                ..PutRequest::default()
            });
        }
        let db = cold(&env, new_split_child_db(&env, &write).await).await;
        warm_index(&db).await;
        let reads = db.stats().await.read_ops_total;
        let ops = env.fs.ops();
        assert_eq!(
            index_list(&db, "a", "b", false).await,
            vec![left[0].clone()]
        );
        assert_eq!(env.fs.ops(), ops + 1);
        assert_eq!(db.stats().await.read_ops_total, reads + 1);
        let ops = env.fs.ops();
        for comparison in [KeyComparisonType::EQUAL, KeyComparisonType::FLOOR] {
            let response = index_get(&db, "a", comparison).await;
            assert_eq!(
                response.key.as_deref(),
                Some(left[0].as_bytes()),
                "{comparison:?}"
            );
        }
        assert_eq!(env.fs.ops(), ops);
        db.close().await.unwrap();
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
fn test_kept_index_entries_iterator_fails_when_entry_check_fails() {
    simulate(async |env| {
        let (left, right) = split_keys_with("key-{}", 5);
        let db = new_split_child_db(&env, &large_records(&left, &right)).await;
        let db = cold(&env, db).await;
        warm_index(&db).await;

        env.fs.fail_at(1);
        let request = list_request("sec-", "sec-~", false);
        let bytes = request.encode_to_vec();
        let view = ListRequestView::decode_view(&bytes).unwrap();
        let listed = secondary_index_list(&db, &view).await;
        env.fs.stop_failing();
        let err = listed.unwrap_err();
        assert!(err.to_string().contains("simulated failure"), "{err}");
        db.close().await.unwrap();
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
        let bytes = next.encode_to_vec();
        let mut versions = Vec::new();
        for db in [&parent, &child] {
            let mut response = WriteResponse::default();
            db.process_write(
                WriteRequestView::decode_view(&bytes).unwrap(),
                head + 1,
                0,
                &mut WrapperUpdateCallback::default(),
                &mut response,
            )
            .await
            .unwrap();
            versions.push(response.puts[0].version.version_id);
        }
        assert_eq!(versions[0], versions[1]);

        child.close().await.unwrap();
        drop(parent);
        lc.close().await.unwrap();
    });
}

fn child_range() -> HashRange {
    HashRange {
        min: 0,
        max: u32::MAX / 2,
        ..HashRange::default()
    }
}

fn in_child(key: &[u8]) -> bool {
    let hash = xxh332(key);
    let range = child_range();
    hash >= range.min && hash <= range.max
}

fn child_filter() -> Filter {
    let range = child_range();
    Filter {
        min_hash: range.min,
        max_hash: range.max,
        parent_term: 1,
        cursor: Vec::new(),
    }
}

pub(crate) fn split_keys_with(format: &str, count: usize) -> (Vec<String>, Vec<String>) {
    let (mut kept, mut others) = (Vec::new(), Vec::new());
    for i in 0.. {
        if kept.len() == count && others.len() == count {
            break;
        }
        let key = format.replace("{}", &i.to_string());
        if in_child(key.as_bytes()) {
            if kept.len() < count {
                kept.push(key);
            }
        } else if others.len() < count {
            others.push(key);
        }
    }
    (kept, others)
}

fn session_metadata() -> Vec<u8> {
    SessionMetadata {
        timeout_ms: 10_000,
        ..SessionMetadata::default()
    }
    .encode_to_vec()
}

pub(crate) fn index(secondary_key: &str) -> SecondaryIndex {
    SecondaryIndex {
        index_name: b"idx".to_vec(),
        secondary_key: secondary_key.as_bytes().to_vec(),
        ..SecondaryIndex::default()
    }
}

fn split_child_records(session_id: i64, left: &[String], right: &[String]) -> WriteRequest {
    let mut write = WriteRequest {
        puts: vec![PutRequest {
            key: session_of(session_id),
            value: session_metadata(),
            ..PutRequest::default()
        }],
        ..WriteRequest::default()
    };
    for (i, key) in left.iter().chain(right).enumerate() {
        write.puts.push(PutRequest {
            key: key.as_bytes().to_vec(),
            value: format!("value-{key}").into_bytes(),
            secondary_indexes: vec![index(&format!("sec-{:02}", i % 7))],
            session_id: (i % 2 == 0).then_some(session_id),
            ..PutRequest::default()
        });
    }
    write
}

pub(crate) async fn new_split_child_db(env: &Env, write: &WriteRequest) -> Db<SimFs> {
    let db = env.open_db().await;
    let enable = ControlRequest {
        value: FeatureEnableRequest {
            features: vec![Feature::FEATURE_SPLIT_DEFERRED_FILTER.into()],
            ..FeatureEnableRequest::default()
        }
        .into(),
        ..ControlRequest::default()
    };
    control(&db, &enable, 0, &mut WrapperUpdateCallback::default())
        .await
        .unwrap();
    apply(&db, write, 1, false).await;
    db.set_deferred_split_filter(child_filter(), None, 0)
        .await
        .unwrap();
    db
}

async fn new_split_child_db_without_feature(env: &Env) {
    let (left, right) = split_keys_with("key-{}", 5);
    let db = env.open_db().await;
    apply(&db, &split_child_records(5, &left, &right), 1, false).await;
    db.set_deferred_split_filter(child_filter(), None, 0)
        .await
        .unwrap();
    db.close().await.unwrap();
}

async fn apply(db: &Db<SimFs>, request: &WriteRequest, offset: i64, parent: bool) {
    let bytes = request.encode_to_vec();
    let view = WriteRequestView::decode_view(&bytes).unwrap();
    let callback = &mut WrapperUpdateCallback::default();
    let response = &mut WriteResponse::default();
    if parent {
        db.process_split_parent_write(view, offset, 0, callback, response)
            .await
            .unwrap();
    } else {
        db.process_write(view, offset, 0, callback, response)
            .await
            .unwrap();
    }
}

async fn stored(db: &Db<SimFs>, key: &[u8]) -> bool {
    db.raw_kv()
        .get(
            key,
            Comparison::Equal,
            IteratorOpts::SHOW_INTERNAL_KEYS,
            &mut GetBuf::new(),
        )
        .await
        .unwrap()
}
fn compare(db: &Db<SimFs>, a: &str, b: &str) -> std::cmp::Ordering {
    let (mut a_buf, mut b_buf) = (Vec::new(), Vec::new());
    db.raw_kv()
        .compare_keys(a.as_bytes(), b.as_bytes(), &mut a_buf, &mut b_buf)
}

fn list_request(start: &str, end: &str, end_inclusive: bool) -> ListRequest {
    ListRequest {
        secondary_index_name: Some(b"idx".to_vec()),
        start_inclusive: start.as_bytes().to_vec(),
        end_exclusive: end.as_bytes().to_vec(),
        end_inclusive,
        ..ListRequest::default()
    }
}

async fn index_list(db: &Db<SimFs>, start: &str, end: &str, end_inclusive: bool) -> Vec<String> {
    let bytes = list_request(start, end, end_inclusive).encode_to_vec();
    let mut it = secondary_index_list(db, &ListRequestView::decode_view(&bytes).unwrap())
        .await
        .unwrap();
    let mut keys = Vec::new();
    while it.is_valid() {
        keys.push(text(it.key()));
        it.next().await.unwrap();
    }
    keys
}

async fn index_range_scan(db: &Db<SimFs>, start: &str, end: &str) -> Vec<String> {
    let request = RangeScanRequest {
        secondary_index_name: Some(b"idx".to_vec()),
        start_inclusive: start.as_bytes().to_vec(),
        end_exclusive: end.as_bytes().to_vec(),
        ..RangeScanRequest::default()
    };
    let bytes = request.encode_to_vec();
    let view = RangeScanRequestView::decode_view(&bytes).unwrap();
    let mut it = secondary_index_range_scan(db, &view).await.unwrap();
    let mut keys = Vec::new();
    while it.is_valid() {
        assert_eq!(it.record().status.as_known(), Some(Status::OK));
        keys.push(text(it.key()));
        it.next().await.unwrap();
    }
    keys
}

pub(crate) async fn index_get(
    db: &Db<SimFs>,
    key: &str,
    comparison: KeyComparisonType,
) -> GetResponse {
    let request = GetRequest {
        key: key.as_bytes().to_vec(),
        secondary_index_name: Some(b"idx".to_vec()),
        comparison_type: comparison.into(),
        ..GetRequest::default()
    };
    let bytes = request.encode_to_vec();
    let mut response = GetResponse::default();
    secondary_index_get(
        db,
        &GetRequestView::decode_view(&bytes).unwrap(),
        &mut IndexGetBuf::default(),
        &mut response,
    )
    .await
    .unwrap();
    response
}

fn observer_request() -> oxia_proto::replication::AddFollowerRequest {
    oxia_proto::replication::AddFollowerRequest {
        shard: SHARD,
        term: 2,
        follower_name: b"child".to_vec(),
        follower_head_entry_id: oxia_proto::replication::EntryId {
            term: -1,
            offset: -1,
            ..Default::default()
        }
        .into(),
        observer: true,
        target_shard: Some(3),
        split_hash_range: oxia_proto::io::oxia::proto::v1::Int32HashRange {
            max_hash_inclusive: 10,
            ..Default::default()
        }
        .into(),
        ..Default::default()
    }
}

async fn add_split_observer(
    lc: &Lc,
    request: &oxia_proto::replication::AddFollowerRequest,
) -> Result<(), LeaderError> {
    let bytes = request.encode_to_vec();
    let view = oxia_proto::replication::AddFollowerRequestView::decode_view(&bytes).unwrap();
    lc.add_follower(&view).await
}

async fn cold(env: &Env, db: Db<SimFs>) -> Db<SimFs> {
    db.flush().await.unwrap();
    db.close().await.unwrap();
    env.open_cold_db().await
}

async fn warm_index(db: &Db<SimFs>) {
    let mut it = db.key_prefix_iterator(b"__oxia/idx/idx/", b"").unwrap();
    while it.is_valid() {
        it.next().await.unwrap();
    }
}

fn large_records(left: &[String], right: &[String]) -> WriteRequest {
    let value = vec![b'v'; 20 * 1024];
    let puts = left
        .iter()
        .chain(right)
        .enumerate()
        .map(|(i, key)| PutRequest {
            key: key.as_bytes().to_vec(),
            value: value.clone(),
            secondary_indexes: vec![index(&format!("sec-{i:02}"))],
            ..PutRequest::default()
        })
        .collect();
    WriteRequest {
        puts,
        ..WriteRequest::default()
    }
}

fn with_separators(mut write: WriteRequest) -> WriteRequest {
    for key in ["a/b/c/d", "a/b/c/d/e/f"] {
        write.puts.push(PutRequest {
            key: key.as_bytes().to_vec(),
            value: vec![b'v'; 20 * 1024],
            ..PutRequest::default()
        });
    }
    write
}

const CHILD_SHARD: i64 = 2;

fn child_observer_request() -> oxia_proto::replication::AddFollowerRequest {
    let range = child_range();
    oxia_proto::replication::AddFollowerRequest {
        shard: SHARD,
        term: 1,
        follower_name: b"child-leader".to_vec(),
        follower_head_entry_id: oxia_proto::replication::EntryId {
            term: -1,
            offset: -1,
            ..Default::default()
        }
        .into(),
        observer: true,
        target_shard: Some(CHILD_SHARD),
        split_hash_range: oxia_proto::io::oxia::proto::v1::Int32HashRange {
            min_hash_inclusive: range.min,
            max_hash_inclusive: range.max,
            ..Default::default()
        }
        .into(),
        ..Default::default()
    }
}

async fn install_split_snapshot(env: &Env) -> (Db<SimFs>, i64) {
    let mut loader = env
        .kv
        .new_snapshot_loader(NAMESPACE, CHILD_SHARD)
        .await
        .unwrap();
    while let SnapshotEvent::Chunk(chunk) = env.rpc.snapshot_event().await {
        let name = std::str::from_utf8(&chunk.name).unwrap();
        loader
            .add_chunk(name, chunk.chunk_index, chunk.chunk_count, &chunk.content)
            .await
            .unwrap();
    }
    loader.complete().await.unwrap();
    loader.close().await.unwrap();
    let child = Db::open(&env.kv, NAMESPACE, CHILD_SHARD, None)
        .await
        .unwrap();
    let (parent_term, _) = child.read_term().await.unwrap();
    let filter = Filter {
        parent_term,
        ..child_filter()
    };
    child
        .set_deferred_split_filter(filter, None, 0)
        .await
        .unwrap();
    let offset = child.read_commit_offset().await.unwrap();
    env.rpc.respond_snapshot(Ok(SnapshotResponse {
        ack_offset: offset,
        ..SnapshotResponse::default()
    }));
    (child, offset)
}

async fn apply_observer_entries(env: &Env, child: &Db<SimFs>, after: i64, last: i64) {
    env.eventually(|| env.rpc.sent("child-leader").contains(&last))
        .await;
    let mut callback = WrapperUpdateCallback::default();
    let mut applied = after;
    for entry in env.rpc.entries("child-leader") {
        if entry.offset <= applied {
            continue;
        }
        assert_eq!(entry.offset, applied + 1);
        let bytes = entry.encode_to_vec();
        let view = LogEntryView::decode_view(&bytes).unwrap();
        apply_log_entry(child, &view, &mut callback, &mut WriteResponse::default())
            .await
            .unwrap();
        applied = entry.offset;
    }
    assert_eq!(applied, last);
}

#[test]
fn test_prefix_iterator_keeps_index_entry() {
    oxia_db::tests::simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let request = WriteRequest {
            puts: vec![PutRequest {
                secondary_indexes: vec![oxia_db::tests::index("idx", "x")],
                ..put("a", "v")
            }],
            ..WriteRequest::default()
        };
        write_with_callback(
            &db,
            &request,
            0,
            &mut crate::WrapperUpdateCallback::default(),
        )
        .await;
        let filter = DeferredSplitFilter {
            max_hash: u32::MAX,
            ..DeferredSplitFilter::default()
        };
        let mut it = db.key_prefix_iterator(b"__oxia/idx/", b"").unwrap();
        for (name, key, kept) in [
            ("entry-of-record", index_entry_key("idx", b"x", "a"), true),
            ("not-an-index-entry", b"a".to_vec(), true),
            ("missing-record", index_entry_key("idx", b"x", "b"), false),
            (
                "entry-not-of-record",
                index_entry_key("idx", b"y", "a"),
                false,
            ),
        ] {
            assert_eq!(
                it.keeps_index_entry(&filter, &key).await.unwrap(),
                kept,
                "{name}"
            );
        }
        assert!(
            !it.keeps_index_entry(&filter_excluding("a"), &index_entry_key("idx", b"x", "a"))
                .await
                .unwrap()
        );
        drop(it);
        db.close().await.unwrap();
    });
}

#[test]
fn test_prefix_iterator_keeps_index_entry_fails_when_record_read_fails() {
    oxia_db::tests::simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        for i in 0..300 {
            put_raw(
                &db,
                format!("k-{i:03}").as_bytes(),
                &entry_of(&"v".repeat(100)),
            )
            .await;
        }
        let request = WriteRequest {
            puts: vec![PutRequest {
                secondary_indexes: vec![oxia_db::tests::index("idx", "x")],
                ..put("k-150a", "v")
            }],
            ..WriteRequest::default()
        };
        write_with_callback(
            &db,
            &request,
            0,
            &mut crate::WrapperUpdateCallback::default(),
        )
        .await;
        db.close().await.unwrap();

        let filter = DeferredSplitFilter {
            max_hash: u32::MAX,
            ..DeferredSplitFilter::default()
        };
        let key = index_entry_key("idx", b"x", "k-150a");
        assert_read_failures(&stores, async |db| {
            let mut it = db.key_prefix_iterator(b"__oxia/idx/", b"").unwrap();
            it.keeps_index_entry(&filter, &key).await
        })
        .await;
    });
}

async fn write_with_callback(
    db: &Db<SimFs>,
    request: &WriteRequest,
    offset: i64,
    callback: &mut impl UpdateCallback,
) {
    let bytes = request.encode_to_vec();
    db.process_write(
        WriteRequestView::decode_view(&bytes).unwrap(),
        offset,
        0,
        callback,
        &mut WriteResponse::default(),
    )
    .await
    .unwrap();
}
