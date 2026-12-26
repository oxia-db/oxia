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

use buffa::Message;
use oxia_key::compare::Encoder;
use oxia_key::hash::xxh332;
use oxia_proto::io::oxia::proto::v1::{
    DeleteRequest, GetRequest, HashRange, KeyComparisonType, PutRequest, WriteRequest,
};
use oxia_proto::proto::{ControlRequest, SessionMetadata, SplitFilterRequest};
use oxia_proto::replication::Feature;
use roble::sim::SimFs;

use super::super::*;
use crate::kvstore::IteratorConfig;
use crate::split::filter::is_hash_in_range;
use crate::split::filter::tests::{key_in_range, split_ranges};
use crate::tests::{
    NAMESPACE, Stores, control_at, enable_features, index, open, put, session_of, text, write,
};
use crate::{Database, DatabaseReader, Db};

pub struct DeferredSplitRecord {
    pub key: String,
    pub partition_key: Option<String>,
    pub kept: bool,
}

impl DeferredSplitRecord {
    pub fn put(&self, value: &str) -> PutRequest {
        PutRequest {
            partition_key: self.partition_key.as_ref().map(|pk| pk.as_bytes().to_vec()),
            ..put(&self.key, value)
        }
    }

    pub fn delete(&self) -> DeleteRequest {
        DeleteRequest {
            key: self.key.as_bytes().to_vec(),
            partition_key: self.partition_key.as_ref().map(|pk| pk.as_bytes().to_vec()),
            ..DeleteRequest::default()
        }
    }
}

pub const COMPARISONS: [KeyComparisonType; 5] = [
    KeyComparisonType::EQUAL,
    KeyComparisonType::FLOOR,
    KeyComparisonType::LOWER,
    KeyComparisonType::CEILING,
    KeyComparisonType::HIGHER,
];

pub fn partition_key_in(hash_range: &HashRange) -> String {
    key_in_range("pk-{}", hash_range)
}

pub fn deferred_split_records(format: &str) -> Vec<DeferredSplitRecord> {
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

pub async fn put_deferred_split_records(db: &Db<SimFs>, records: &[DeferredSplitRecord]) {
    let request = WriteRequest {
        puts: records
            .iter()
            .map(|record| record.put(&format!("value-{}", record.key)))
            .collect(),
        ..WriteRequest::default()
    };
    write(db, &request, 0).await.unwrap();
}

pub fn kept_keys(db: &Db<SimFs>, records: &[DeferredSplitRecord]) -> Vec<String> {
    let mut keys: Vec<String> = records
        .iter()
        .filter(|record| record.kept)
        .map(|record| record.key.clone())
        .collect();
    sort_keys(db, &mut keys);
    keys
}

pub fn sort_keys(db: &Db<SimFs>, keys: &mut [String]) {
    keys.sort_by(|a, b| compare(db, a, b));
}

pub fn compare(db: &Db<SimFs>, a: &str, b: &str) -> Ordering {
    let encoder = db.reader().key_sorting();
    let (mut a_buf, mut b_buf) = (Vec::new(), Vec::new());
    let a = encoder.encode(a.as_bytes(), &mut a_buf);
    a.cmp(encoder.encode(b.as_bytes(), &mut b_buf))
}

pub async fn set_left_child_filter(db: &Db<SimFs>) {
    let (left, _) = split_ranges();
    let filter = DeferredSplitFilter {
        min_hash: left.min,
        max_hash: left.max,
        parent_term: 1,
        cursor: Vec::new(),
    };
    db.reader
        .inner
        .set_deferred_split_filter(filter, None, 0)
        .await
        .unwrap();
}

pub fn expected_get(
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

pub fn get_request(key: &str, comparison: KeyComparisonType) -> GetRequest {
    GetRequest {
        key: key.into(),
        include_value: true,
        comparison_type: comparison.into(),
        ..GetRequest::default()
    }
}

pub async fn held_keys(db: &Db<SimFs>) -> Vec<String> {
    let mut it = db
        .reader
        .inner
        .kv
        .range_scan(b"", b"", IteratorConfig::NO_INTERNAL_KEYS)
        .await
        .unwrap();
    let mut keys = Vec::new();
    while it.is_valid() {
        keys.push(text(it.key()));
        it.next().await.unwrap();
    }
    keys
}

pub fn step_request(max_records: u32, max_bytes: u32) -> ControlRequest {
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

pub async fn apply_split_filter_step(
    db: &Db<SimFs>,
    offset: i64,
    max_records: u32,
    max_bytes: u32,
) {
    let step = step_request(max_records, max_bytes);
    control_at(db, &step, offset, 0).await.unwrap();
}

pub fn filter_excluding(key: &str) -> DeferredSplitFilter {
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

/// `count` keys of `format` that the left child keeps, and `count` that it doesn't.
pub fn split_keys_with(format: &str, count: usize) -> (Vec<String>, Vec<String>) {
    let (left, right) = split_ranges();
    let keys_in = |range: &HashRange| {
        let keys = (0..).map(|i| format.replace("{}", &i.to_string()));
        let kept = keys.filter(|key| is_hash_in_range(xxh332(key.as_bytes()), range));
        kept.take(count).collect()
    };
    (keys_in(&left), keys_in(&right))
}

/// The put of the key of the session `id`.
pub fn session_put(id: i64) -> PutRequest {
    let metadata = SessionMetadata {
        timeout_ms: 10_000,
        ..SessionMetadata::default()
    };
    put(session_of(id), metadata.encode_to_vec())
}

/// The write of the key of the session `session_id`, then of the records `left` and `right`, each
/// with an entry in the index "idx", and every other one of the session.
pub fn split_child_records(session_id: i64, left: &[String], right: &[String]) -> WriteRequest {
    let mut puts = vec![session_put(session_id)];
    for (i, key) in left.iter().chain(right).enumerate() {
        puts.push(PutRequest {
            secondary_indexes: vec![index("idx", &format!("sec-{:02}", i % 7))],
            session_id: (i % 2 == 0).then_some(session_id),
            ..put(key, format!("value-{key}"))
        });
    }
    WriteRequest {
        puts,
        ..WriteRequest::default()
    }
}

/// The write of the records `left` and `right`, each with an entry in the index "idx", and a
/// value longer than a block of a table.
pub fn large_records(left: &[String], right: &[String]) -> WriteRequest {
    let records = left.iter().chain(right).enumerate();
    let puts = records.map(|(i, key)| PutRequest {
        secondary_indexes: vec![index("idx", &format!("sec-{i:02}"))],
        ..put(key, large_value())
    });
    WriteRequest {
        puts: puts.collect(),
        ..WriteRequest::default()
    }
}

/// `write`, with two large records between its own and the internal keys: the open of the
/// database reads none of its own.
pub fn with_separators(mut write: WriteRequest) -> WriteRequest {
    let separators = ["a/b/c/d", "a/b/c/d/e/f"].map(|key| put(key, large_value()));
    write.puts.extend(separators);
    write
}

/// A value longer than a block of a table, of 16 KiB.
pub fn large_value() -> Vec<u8> {
    vec![b'v'; 20 * 1024]
}

/// The database of the left child of a split, which still holds the records of `write`, those of
/// the other child too.
pub async fn new_split_child_db(stores: &Stores, write: &WriteRequest) -> Db<SimFs> {
    let db = stores.open(Encoder::Hierarchical).await;
    let feature = Feature::FEATURE_SPLIT_DEFERRED_FILTER;
    enable_features(&db, &[feature], 0).await.unwrap();
    crate::tests::write(&db, write, 1).await.unwrap();
    set_left_child_filter(&db).await;
    db
}

/// Closes `db`, and opens it again with empty caches.
pub async fn cold(stores: &Stores, db: Db<SimFs>) -> Db<SimFs> {
    db.close().await.unwrap();
    open(&stores.cold_factory(), NAMESPACE, 1, None).await
}

/// Reads the entries of the index "idx" into the cache.
pub async fn warm_index(db: &Db<SimFs>) {
    let mut it = db
        .reader
        .inner
        .key_prefix_iterator(b"__oxia/idx/idx/", b"")
        .unwrap();
    it.seek_ge(b"__oxia/idx/idx/").await.unwrap();
    while it.is_valid() {
        it.next().await.unwrap();
    }
}
