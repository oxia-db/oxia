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
use std::rc::Rc;
use std::time::Duration;

use buffa::{Message, MessageView};
use oxia_common::hash::xxh332;
use oxia_proto::io::oxia::proto::v1::{
    HashRange, PutRequest, SecondaryIndex, WriteRequest, WriteRequestView, WriteResponse,
};
use oxia_proto::proto::{FeatureEnableRequest, SessionMetadata};
use roble::sim::SimFs;

use super::*;
use crate::controller::lead::WrapperUpdateCallback;
use crate::controller::lead::leader_controller::tests::{
    Env, become_leader, capture_logs, new_term, simulate,
};
use crate::controller::lead::tests::{index_key_of, session_of, shadow_of};
use crate::db::kvstore::{Comparison, GetBuf, IteratorOpts};
use crate::db::split_deferred_filter::tests::control;
use crate::db::tests::text;
use crate::db::{Db, DeferredSplitFilter as Filter};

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

fn split_keys_with(format: &str, count: usize) -> (Vec<String>, Vec<String>) {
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

fn index(secondary_key: &str) -> SecondaryIndex {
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

async fn new_split_child_db(env: &Env, write: &WriteRequest) -> Db<SimFs> {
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
    apply(&db, write, 1).await;
    db.set_deferred_split_filter(child_filter(), None, 0)
        .await
        .unwrap();
    db
}

async fn new_split_child_db_without_feature(env: &Env) {
    let (left, right) = split_keys_with("key-{}", 5);
    let db = env.open_db().await;
    apply(&db, &split_child_records(5, &left, &right), 1).await;
    db.set_deferred_split_filter(child_filter(), None, 0)
        .await
        .unwrap();
    db.close().await.unwrap();
}

async fn apply(db: &Db<SimFs>, request: &WriteRequest, offset: i64) {
    let bytes = request.encode_to_vec();
    let view = WriteRequestView::decode_view(&bytes).unwrap();
    db.process_write(
        view,
        offset,
        0,
        &mut WrapperUpdateCallback::default(),
        &mut WriteResponse::default(),
    )
    .await
    .unwrap();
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
