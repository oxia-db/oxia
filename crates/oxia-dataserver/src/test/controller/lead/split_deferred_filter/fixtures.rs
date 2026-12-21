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
use oxia_proto::proto::ControlRequest;
use oxia_proto::replication::Feature;

use buffa::{Message, MessageView};
use oxia_key::hash::xxh332;
use oxia_proto::io::oxia::proto::v1::{
    GetRequest, GetRequestView, GetResponse, HashRange, KeyComparisonType, ListRequest,
    ListRequestView, PutRequest, RangeScanRequest, RangeScanRequestView, SecondaryIndex, Status,
    WriteRequest, WriteRequestView, WriteResponse,
};
use oxia_proto::proto::{FeatureEnableRequest, SessionMetadata};
use roble::sim::SimFs;

use crate::controller::lead::leader_controller::tests::{Env, Lc, NAMESPACE, SHARD};
use crate::controller::lead::{
    IndexGetBuf, WrapperUpdateCallback, secondary_index_get, secondary_index_list,
    secondary_index_range_scan,
};
use crate::controller::statemachine::apply_log_entry;
use crate::rpc::rpc_provider::tests::SnapshotEvent;
use oxia_db::kvstore::tests::DirFs;
use oxia_db::kvstore::{Comparison, Factory, FactoryOptions, GetBuf, IteratorOpts, StoreEnv};
use oxia_db::split_deferred_filter::tests::control;
use oxia_db::tests::session_of;
use oxia_db::tests::text;
use oxia_db::{Db, DeferredSplitFilter as Filter};
use oxia_proto::replication::{LogEntryView, SnapshotResponse};

pub(super) fn child_range() -> HashRange {
    HashRange {
        min: 0,
        max: u32::MAX / 2,
        ..HashRange::default()
    }
}

pub(super) fn in_child(key: &[u8]) -> bool {
    let hash = xxh332(key);
    let range = child_range();
    hash >= range.min && hash <= range.max
}

pub(super) fn child_filter() -> Filter {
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

pub(super) fn session_metadata() -> Vec<u8> {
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

pub(super) fn split_child_records(
    session_id: i64,
    left: &[String],
    right: &[String],
) -> WriteRequest {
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

pub(super) async fn new_split_child_db_without_feature(env: &Env) {
    let (left, right) = split_keys_with("key-{}", 5);
    let db = env.open_db().await;
    apply(&db, &split_child_records(5, &left, &right), 1, false).await;
    db.set_deferred_split_filter(child_filter(), None, 0)
        .await
        .unwrap();
    db.close().await.unwrap();
}

pub(super) async fn apply(db: &Db<SimFs>, request: &WriteRequest, offset: i64, parent: bool) {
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

pub(super) async fn stored(db: &Db<SimFs>, key: &[u8]) -> bool {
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

pub(super) fn compare(db: &Db<SimFs>, a: &str, b: &str) -> std::cmp::Ordering {
    let (mut a_buf, mut b_buf) = (Vec::new(), Vec::new());
    db.raw_kv()
        .compare_keys(a.as_bytes(), b.as_bytes(), &mut a_buf, &mut b_buf)
}

pub(super) fn list_request(start: &str, end: &str, end_inclusive: bool) -> ListRequest {
    ListRequest {
        secondary_index_name: Some(b"idx".to_vec()),
        start_inclusive: start.as_bytes().to_vec(),
        end_exclusive: end.as_bytes().to_vec(),
        end_inclusive,
        ..ListRequest::default()
    }
}

pub(super) async fn index_list(
    db: &Db<SimFs>,
    start: &str,
    end: &str,
    end_inclusive: bool,
) -> Vec<String> {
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

pub(super) async fn index_range_scan(db: &Db<SimFs>, start: &str, end: &str) -> Vec<String> {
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

pub(super) fn observer_request() -> oxia_proto::replication::AddFollowerRequest {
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

pub(super) async fn add_split_observer(
    lc: &Lc,
    request: &oxia_proto::replication::AddFollowerRequest,
) -> Result<(), LeaderError> {
    let bytes = request.encode_to_vec();
    let view = oxia_proto::replication::AddFollowerRequestView::decode_view(&bytes).unwrap();
    lc.add_follower(&view).await
}

pub(super) async fn cold(env: &Env, db: Db<SimFs>) -> Db<SimFs> {
    db.flush().await.unwrap();
    db.close().await.unwrap();
    env.open_cold_db().await
}

pub(super) async fn warm_index(db: &Db<SimFs>) {
    let mut it = db.key_prefix_iterator(b"__oxia/idx/idx/", b"").unwrap();
    while it.is_valid() {
        it.next().await.unwrap();
    }
}

pub(super) fn large_records(left: &[String], right: &[String]) -> WriteRequest {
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

pub(super) fn with_separators(mut write: WriteRequest) -> WriteRequest {
    for key in ["a/b/c/d", "a/b/c/d/e/f"] {
        write.puts.push(PutRequest {
            key: key.as_bytes().to_vec(),
            value: vec![b'v'; 20 * 1024],
            ..PutRequest::default()
        });
    }
    write
}

pub(super) const CHILD_SHARD: i64 = 2;

pub(super) fn child_observer_request() -> oxia_proto::replication::AddFollowerRequest {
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

/// Installs the snapshot that the leader sends as the store of the child, on a
/// filesystem of its own, which renames directories.
pub(super) async fn install_split_snapshot(env: &Env) -> (Db<DirFs>, i64) {
    let kv = Factory::new(
        StoreEnv::new(DirFs::default(), env.runtime.clone()),
        FactoryOptions {
            cache_size_mb: 1,
            use_wal: false,
            sync_data: false,
            ..FactoryOptions::default()
        },
    );
    let mut loader = kv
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
    let child = Db::open(&kv, NAMESPACE, CHILD_SHARD, None).await.unwrap();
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

pub(super) async fn apply_observer_entries(env: &Env, child: &Db<DirFs>, after: i64, last: i64) {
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
