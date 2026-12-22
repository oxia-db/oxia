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

//! The shared fixtures of the leader controller's tests: the calls that the tests make to the leader, and the requests they send.

use buffa::Message;
use oxia_proto::io::oxia::proto::v1::{
    DeleteRequest, GetRequest, GetRequestView, GetResponse, KeyComparisonType, PutRequest,
    ReadRequest, SecondaryIndex,
};
use roble::Fs;
use std::future::pending;

use oxia_db::kvstore::GetBuf;
use oxia_db::tests::{Logs, put, puts};

use super::fixtures::{Lc, SHARD};
use crate::controller::lead::leader_controller::error::LeaderError;
use crate::controller::term::{
    FencedHead, FollowerHead, Leadership, NewFollower, Observer, TermConfig,
};
use buffa::{EnumValue, MessageView};
use oxia_db::Db;
use oxia_proto::io::oxia::proto::v1::{
    ListRequestView, RangeScanRequestView, ReadRequestView, WriteRequest, WriteResponse,
};
use oxia_proto::proto::{ControlRequest, FeatureEnableRequest};
use oxia_proto::replication::{EntryId, Feature, LogEntry};
use oxia_wal::INVALID_OFFSET;
use std::cell::RefCell;

pub(crate) async fn new_term<F: Fs + 'static>(
    lc: &Lc<F>,
    term: i64,
) -> Result<FencedHead, LeaderError> {
    lc.new_term(term, None).await
}

pub(super) fn become_leader_request(
    term: i64,
    replication_factor: u32,
    followers: &[(&str, i64, i64)],
) -> Leadership {
    Leadership {
        term,
        replication_factor,
        followers: followers
            .iter()
            .map(|(name, term, offset)| FollowerHead {
                name: (*name).to_owned(),
                head_entry_id: EntryId {
                    term: *term,
                    offset: *offset,
                    ..EntryId::default()
                },
                commit_offset: None,
            })
            .collect(),
        features_supported: Vec::new(),
    }
}

pub(crate) async fn become_leader<F: Fs + 'static>(
    lc: &Lc<F>,
    term: i64,
    replication_factor: u32,
    features: &[Feature],
) -> Result<(), LeaderError> {
    let leadership = Leadership {
        features_supported: features.iter().map(|f| (*f).into()).collect(),
        ..become_leader_request(term, replication_factor, &[])
    };
    become_leader_with(lc, &leadership).await
}

pub(super) async fn become_leader_with<F: Fs + 'static>(
    lc: &Lc<F>,
    leadership: &Leadership,
) -> Result<(), LeaderError> {
    lc.become_leader(leadership, pending()).await
}

pub(super) async fn delete_shard(lc: &Lc, term: i64) -> Result<(), LeaderError> {
    lc.delete_shard(term).await
}

pub(super) fn head(response: &FencedHead) -> (i64, i64) {
    (response.head_entry_id.term, response.head_entry_id.offset)
}

pub(crate) async fn get<F: Fs>(db: &Db<F>, key: &str) -> GetResponse {
    let request = GetRequest {
        key: key.into(),
        include_value: true,
        comparison_type: KeyComparisonType::EQUAL.into(),
        ..GetRequest::default()
    };
    get_with(db, &request).await
}

pub(super) async fn get_with<F: Fs>(db: &Db<F>, request: &GetRequest) -> GetResponse {
    let bytes = request.encode_to_vec();
    let view = GetRequestView::decode_view(&bytes).unwrap();
    let mut response = GetResponse::default();
    db.get(&view, &mut GetBuf::new(), &mut response)
        .await
        .unwrap();
    response
}

pub(crate) fn capture_logs(run: impl FnOnce()) -> Vec<String> {
    capture_logs_at(tracing::Level::INFO, run)
}

pub(super) fn capture_logs_at(level: tracing::Level, run: impl FnOnce()) -> Vec<String> {
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let logs = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_max_level(level)
        .with_writer({
            let logs = logs.clone();
            move || logs.clone()
        })
        .finish();
    tracing::subscriber::with_default(subscriber, run);
    logs.text()
        .lines()
        .filter(|line| line.contains(" oxia_dsdp::controller::lead::leader_controller"))
        .map(|line| line.trim_start().to_owned())
        .collect()
}

pub(in crate::controller::lead::leader_controller) async fn write(
    lc: &Lc,
    key: &str,
) -> Result<WriteResponse, LeaderError> {
    lc.write(puts(vec![put(key, key)])).await
}

pub(crate) async fn read_all(
    lc: &Lc,
    gets: Vec<GetRequest>,
) -> Result<Vec<GetResponse>, LeaderError> {
    let request = ReadRequest {
        shard: Some(SHARD),
        gets,
        ..ReadRequest::default()
    };
    let bytes = request.encode_to_vec();
    let view = ReadRequestView::decode_view(&bytes).unwrap();
    let mut results = Vec::new();
    lc.read(&view, async |response: &GetResponse| {
        results.push(response.clone());
        Ok(())
    })
    .await?;
    Ok(results)
}

/// The response of `get`, read alone.
pub(super) async fn read_one(lc: &Lc, get: GetRequest) -> GetResponse {
    let responses = read_all(lc, vec![get]).await.unwrap();
    let [response]: [GetResponse; 1] = responses.try_into().unwrap();
    response
}

pub(super) async fn list(lc: &Lc, start: &str, end: &str, end_inclusive: bool) -> Vec<String> {
    let request = ListRequestView {
        start_inclusive: start.as_bytes(),
        end_exclusive: end.as_bytes(),
        end_inclusive,
        ..ListRequestView::default()
    };
    list_with(lc, &request).await
}

pub(super) async fn range_scan(
    lc: &Lc,
    start: &str,
    end: &str,
    end_inclusive: bool,
) -> Vec<GetResponse> {
    let request = RangeScanRequestView {
        start_inclusive: start.as_bytes(),
        end_exclusive: end.as_bytes(),
        end_inclusive,
        ..RangeScanRequestView::default()
    };
    range_scan_with(lc, &request).await
}

pub(super) async fn list_with(lc: &Lc, request: &ListRequestView<'_>) -> Vec<String> {
    let mut keys = Vec::new();
    lc.list(request, async |key: &[u8]| {
        keys.push(String::from_utf8(key.to_vec()).unwrap());
        Ok(())
    })
    .await
    .unwrap();
    keys
}

pub(super) async fn range_scan_with(
    lc: &Lc,
    request: &RangeScanRequestView<'_>,
) -> Vec<GetResponse> {
    let mut records = Vec::new();
    lc.range_scan(request, async |record: &GetResponse| {
        records.push(record.clone());
        Ok(())
    })
    .await
    .unwrap();
    records
}

pub(super) fn scanned_keys(records: Vec<GetResponse>) -> Vec<String> {
    records
        .into_iter()
        .map(|record| String::from_utf8(record.key.unwrap()).unwrap())
        .collect()
}

pub(super) fn indexed_puts() -> WriteRequest {
    let indexed = ["/a", "/b", "/c", "/d", "/e"]
        .into_iter()
        .enumerate()
        .map(|(i, key)| PutRequest {
            secondary_indexes: vec![SecondaryIndex {
                index_name: b"my-idx".to_vec(),
                secondary_key: i.to_string().into_bytes(),
                ..SecondaryIndex::default()
            }],
            ..put(key, i.to_string())
        })
        .collect();
    puts(indexed)
}

pub(super) fn delete(key: &str) -> WriteRequest {
    WriteRequest {
        deletes: vec![DeleteRequest {
            key: key.as_bytes().to_vec(),
            ..DeleteRequest::default()
        }],
        ..WriteRequest::default()
    }
}

pub(super) async fn entries(lc: &Lc) -> Vec<LogEntry> {
    let mut reader = lc.wal.reader(INVALID_OFFSET).unwrap();
    let mut buf = Vec::new();
    let mut entries = Vec::new();
    while reader.has_next() {
        let record = reader.read_next(&mut buf).await.unwrap();
        entries.push(LogEntry::decode_from_slice(record.payload).unwrap());
    }
    entries
}

pub(super) fn feature_enable_values(features: &[EnumValue<Feature>]) -> ControlRequest {
    ControlRequest {
        value: FeatureEnableRequest {
            features: features.to_vec(),
            ..FeatureEnableRequest::default()
        }
        .into(),
        ..ControlRequest::default()
    }
}

pub(crate) async fn new_term_with_features(lc: &Lc, term: i64, features: &[Feature]) {
    let config = TermConfig {
        notifications_enabled: true,
        features: features.iter().map(|f| (*f).into()).collect(),
        ..TermConfig::default()
    };
    lc.new_term(term, Some(&config)).await.unwrap();
}

pub(crate) async fn add_follower(
    lc: &Lc,
    term: i64,
    follower: &str,
    (head_term, head_offset): (i64, i64),
    commit_offset: Option<i64>,
) -> Result<(), LeaderError> {
    lc.add_follower(&NewFollower {
        term,
        head: follower_head(follower, (head_term, head_offset), commit_offset),
        ..NewFollower::default()
    })
    .await
}

/// The follower `name`, whose log ends at the entry of `head_term` and
/// `head_offset`, and that reported `commit_offset`, if any.
pub(crate) fn follower_head(
    name: &str,
    (head_term, head_offset): (i64, i64),
    commit_offset: Option<i64>,
) -> FollowerHead {
    FollowerHead {
        name: name.to_owned(),
        head_entry_id: EntryId {
            term: head_term,
            offset: head_offset,
            ..EntryId::default()
        },
        commit_offset,
    }
}

pub(super) async fn add_observer(
    lc: &Lc,
    term: i64,
    follower: &str,
    (head_term, head_offset): (i64, i64),
    target_shard: Option<i64>,
) -> Result<(), LeaderError> {
    lc.add_follower(&NewFollower {
        term,
        head: follower_head(follower, (head_term, head_offset), None),
        observer: Some(Observer {
            target_shard,
            ..Observer::default()
        }),
        ..NewFollower::default()
    })
    .await
}

pub(crate) async fn freeze(lc: &Lc, term: i64, frozen: bool) -> Result<i64, LeaderError> {
    lc.freeze(term, frozen).await
}

pub(super) async fn remove_observer(
    lc: &Lc,
    term: i64,
    follower: &str,
    target_shard: i64,
) -> Result<(), LeaderError> {
    lc.remove_observer(term, follower, target_shard).await
}

/// The value of the record at `key` that a read of the leader returns.
pub(super) async fn read_value(lc: &Lc, key: &str) -> Option<Vec<u8>> {
    let request = ReadRequest {
        gets: vec![GetRequest {
            key: key.as_bytes().to_vec(),
            include_value: true,
            ..GetRequest::default()
        }],
        ..ReadRequest::default()
    };
    let bytes = request.encode_to_vec();
    let value = RefCell::new(None);
    lc.read(
        &ReadRequestView::decode_view(&bytes).unwrap(),
        async |response| {
            *value.borrow_mut() = response.value.clone();
            Ok(())
        },
    )
    .await
    .unwrap();
    value.into_inner()
}
