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

use std::cmp::Ordering;

use buffa::{Message, MessageView};
use oxia_common::hash::xxh332;
use oxia_proto::io::oxia::proto::v1::HashRange;
use oxia_proto::io::oxia::proto::v1::{
    DeleteRequest, GetRequest, KeyComparisonType, PutRequest, WriteRequest, WriteRequestView,
    WriteResponse,
};
use oxia_proto::proto::{ControlRequest, SplitFilterRequest};
use roble::sim::SimFs;

use super::super::split_deferred_filter::*;
use crate::db::kvstore::IteratorOpts;
use crate::db::split_filter::is_hash_in_range;
use crate::db::split_filter::tests::{key_in_range, split_ranges};
use crate::db::tests::{put, text};
use crate::db::{Db, DbError, NoOpCallback, UpdateCallback};

pub(super) struct DeferredSplitRecord {
    pub(super) key: String,
    pub(super) partition_key: Option<String>,
    pub(super) kept: bool,
}

impl DeferredSplitRecord {
    pub(super) fn put(&self, value: &str) -> PutRequest {
        PutRequest {
            partition_key: self.partition_key.as_ref().map(|pk| pk.as_bytes().to_vec()),
            ..put(&self.key, value)
        }
    }

    pub(super) fn delete(&self) -> DeleteRequest {
        DeleteRequest {
            key: self.key.as_bytes().to_vec(),
            partition_key: self.partition_key.as_ref().map(|pk| pk.as_bytes().to_vec()),
            ..DeleteRequest::default()
        }
    }
}

pub(super) const COMPARISONS: [KeyComparisonType; 5] = [
    KeyComparisonType::EQUAL,
    KeyComparisonType::FLOOR,
    KeyComparisonType::LOWER,
    KeyComparisonType::CEILING,
    KeyComparisonType::HIGHER,
];

pub(crate) fn partition_key_in(hash_range: &HashRange) -> String {
    key_in_range("pk-{}", hash_range)
}

pub(super) fn deferred_split_records(format: &str) -> Vec<DeferredSplitRecord> {
    let (left, right) = split_ranges();
    (0..24)
        .map(|i| {
            let key = format
                .replace("{:03}", &format!("{i:03}"))
                .replace("{}", &i.to_string());
            let mut kept = is_hash_in_range(xxh332(key.as_bytes()), &left);
            let mut partition_key = None;
            if i % 3 == 2 {
                partition_key = Some(partition_key_in(if kept { &right } else { &left }));
                kept = !kept;
            }
            DeferredSplitRecord {
                key,
                partition_key,
                kept,
            }
        })
        .collect()
}

pub(super) async fn put_deferred_split_records(db: &Db<SimFs>, records: &[DeferredSplitRecord]) {
    let request = WriteRequest {
        puts: records
            .iter()
            .map(|record| record.put(&format!("value-{}", record.key)))
            .collect(),
        ..WriteRequest::default()
    };
    write(db, &request, 0).await.unwrap();
}

pub(super) fn kept_keys(db: &Db<SimFs>, records: &[DeferredSplitRecord]) -> Vec<String> {
    let mut keys: Vec<String> = records
        .iter()
        .filter(|record| record.kept)
        .map(|record| record.key.clone())
        .collect();
    sort_keys(db, &mut keys);
    keys
}

pub(super) fn sort_keys(db: &Db<SimFs>, keys: &mut [String]) {
    keys.sort_by(|a, b| compare(db, a, b));
}

pub(super) fn compare(db: &Db<SimFs>, a: &str, b: &str) -> Ordering {
    let (mut a_buf, mut b_buf) = (Vec::new(), Vec::new());
    db.raw_kv()
        .compare_keys(a.as_bytes(), b.as_bytes(), &mut a_buf, &mut b_buf)
}

pub(crate) async fn set_left_child_filter(db: &Db<SimFs>) {
    let (left, _) = split_ranges();
    let filter = DeferredSplitFilter {
        min_hash: left.min,
        max_hash: left.max,
        parent_term: 1,
        cursor: Vec::new(),
    };
    db.set_deferred_split_filter(filter, None, 0).await.unwrap();
}

pub(super) fn expected_get(
    db: &Db<SimFs>,
    keys: &[String],
    probe: &str,
    comparison: KeyComparisonType,
) -> Option<String> {
    let mut found = None;
    for key in keys {
        let order = compare(db, key, probe);
        match comparison {
            KeyComparisonType::EQUAL if order == Ordering::Equal => return Some(key.clone()),
            KeyComparisonType::FLOOR if order != Ordering::Greater => found = Some(key.clone()),
            KeyComparisonType::LOWER if order == Ordering::Less => found = Some(key.clone()),
            KeyComparisonType::CEILING if order != Ordering::Less => return Some(key.clone()),
            KeyComparisonType::HIGHER if order == Ordering::Greater => return Some(key.clone()),
            _ => {}
        }
    }
    found
}

pub(super) fn get_request(key: &str, comparison: KeyComparisonType) -> GetRequest {
    GetRequest {
        key: key.into(),
        include_value: true,
        comparison_type: comparison.into(),
        ..GetRequest::default()
    }
}

pub(super) async fn held_keys(db: &Db<SimFs>) -> Vec<String> {
    let mut it = db
        .raw_kv()
        .range_scan(b"", b"", IteratorOpts::NO_INTERNAL_KEYS)
        .await
        .unwrap();
    let mut keys = Vec::new();
    while it.is_valid() {
        keys.push(text(it.key()));
        it.next().await.unwrap();
    }
    keys
}

pub(super) async fn write(
    db: &Db<SimFs>,
    request: &WriteRequest,
    offset: i64,
) -> Result<WriteResponse, DbError> {
    let bytes = request.encode_to_vec();
    let mut response = WriteResponse::default();
    db.process_write(
        WriteRequestView::decode_view(&bytes).unwrap(),
        offset,
        0,
        &mut NoOpCallback,
        &mut response,
    )
    .await?;
    Ok(response)
}

pub(super) async fn write_with_callback(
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

pub(crate) fn step_request(max_records: u32, max_bytes: u32) -> ControlRequest {
    ControlRequest {
        value: SplitFilterRequest {
            max_records,
            max_bytes,
            ..SplitFilterRequest::default()
        }
        .into(),
        ..ControlRequest::default()
    }
}

pub(crate) async fn control(
    db: &Db<SimFs>,
    request: &ControlRequest,
    offset: i64,
    callback: &mut impl UpdateCallback,
) -> Result<oxia_common::crc::Checksum, DbError> {
    let bytes = request.encode_to_vec();
    let view = oxia_proto::proto::ControlRequestView::decode_view(&bytes).unwrap();
    db.process_control_request(view, offset, 0, callback).await
}

pub(crate) async fn apply_split_filter_step(
    db: &Db<SimFs>,
    offset: i64,
    max_records: u32,
    max_bytes: u32,
) {
    control(
        db,
        &step_request(max_records, max_bytes),
        offset,
        &mut NoOpCallback,
    )
    .await
    .unwrap();
}

pub(super) fn filter_excluding(key: &str) -> DeferredSplitFilter {
    let (left, right) = split_ranges();
    let other = if is_hash_in_range(xxh332(key.as_bytes()), &left) {
        right
    } else {
        left
    };
    DeferredSplitFilter {
        min_hash: other.min,
        max_hash: other.max,
        parent_term: 1,
        cursor: Vec::new(),
    }
}
