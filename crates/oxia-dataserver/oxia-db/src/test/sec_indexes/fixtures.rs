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

#![cfg_attr(target_env = "msvc", allow(dead_code, unused_imports))]

use buffa::{Message, MessageView};
use oxia_proto::io::oxia::proto::v1::{
    DeleteRequest, GetRequest, GetRequestView, GetResponse, KeyComparisonType, ListRequest,
    ListRequestView, PutRequest, RangeScanRequest, RangeScanRequestView, Status, WriteRequest,
};
use roble::sim::SimFs;

use crate::sec_indexes::{
    IndexGetBuf, secondary_index_get, secondary_index_list, secondary_index_range_scan,
};
use crate::tests::{NAMESPACE, Stores, index, open, put, puts, status, text};
use crate::{Db, DbError, DbReader};

/// The session of the tests.
pub(crate) const SESSION_ID: i64 = 12345;

/// Where a read through an index failed: as it started, or as it moved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FailedAt {
    Start,
    Move,
}

/// The request of a list of the keys from `start` up to `end`, included if
/// `end_inclusive`, through the index `index` if any.
pub(crate) fn list_request(
    index: Option<&str>,
    start: impl AsRef<[u8]>,
    end: impl AsRef<[u8]>,
    end_inclusive: bool,
) -> ListRequest {
    ListRequest {
        secondary_index_name: index.map(Into::into),
        start_inclusive: start.as_ref().to_vec(),
        end_exclusive: end.as_ref().to_vec(),
        end_inclusive,
        ..Default::default()
    }
}

/// The request of a range scan of the records from `start` up to `end`,
/// included if `end_inclusive`, through the index `index` if any.
pub(crate) fn scan_request(
    index: Option<&str>,
    start: impl AsRef<[u8]>,
    end: impl AsRef<[u8]>,
    end_inclusive: bool,
) -> RangeScanRequest {
    RangeScanRequest {
        secondary_index_name: index.map(Into::into),
        start_inclusive: start.as_ref().to_vec(),
        end_exclusive: end.as_ref().to_vec(),
        end_inclusive,
        ..Default::default()
    }
}

/// The keys of the records that `request` lists through its index, as text.
pub(crate) async fn list_index(db: &Db<SimFs>, request: &ListRequest) -> Vec<String> {
    try_list_index(db, request).await.unwrap()
}

/// The keys of the records that `request` lists through its index, as text,
/// or where it failed, with its error. Once it failed, it is on no entry.
pub(crate) async fn try_list_index(
    db: &Db<SimFs>,
    request: &ListRequest,
) -> Result<Vec<String>, (FailedAt, DbError)> {
    let bytes = request.encode_to_vec();
    let view = ListRequestView::decode_view(&bytes).unwrap();
    let mut it = secondary_index_list(&db.reader.inner, &view)
        .await
        .map_err(|err| (FailedAt::Start, err))?;
    let mut keys = Vec::new();
    while it.is_valid() {
        keys.push(text(it.key()));
        if let Err(err) = it.next().await {
            assert!(!it.is_valid());
            return Err((FailedAt::Move, err));
        }
    }
    Ok(keys)
}

/// The records that `request` scans through its index.
pub(crate) async fn scan_index(db: &Db<SimFs>, request: &RangeScanRequest) -> Vec<GetResponse> {
    try_scan_index(db, request).await.unwrap()
}

/// The records that `request` scans through its index, or where it failed,
/// with its error. Once it failed, it is on no record.
pub(crate) async fn try_scan_index(
    db: &Db<SimFs>,
    request: &RangeScanRequest,
) -> Result<Vec<GetResponse>, (FailedAt, DbError)> {
    let bytes = request.encode_to_vec();
    let view = RangeScanRequestView::decode_view(&bytes).unwrap();
    let mut it = secondary_index_range_scan(&db.reader.inner, &view)
        .await
        .map_err(|err| (FailedAt::Start, err))?;
    let mut records = Vec::new();
    while it.is_valid() {
        records.push(it.record().clone());
        if let Err(err) = it.next().await {
            assert!(!it.is_valid());
            return Err((FailedAt::Move, err));
        }
    }
    Ok(records)
}

/// The key, the secondary key and the value of each of `records`, as text:
/// the secondary key is empty for a record that a range scan of the keys
/// returns.
pub fn scanned(records: &[GetResponse]) -> Vec<(String, String, Option<String>)> {
    let text_of = |bytes: &Option<Vec<u8>>| bytes.as_deref().map(text);
    let fields = |record: &GetResponse| {
        let key = text_of(&record.key).unwrap();
        let secondary_key = text_of(&record.secondary_index_key).unwrap_or_default();
        (key, secondary_key, text_of(&record.value))
    };
    records.iter().map(fields).collect()
}

/// What [`scanned`] gives for a record at `key`, with the secondary key
/// `secondary_key` and the value `value`.
pub fn scanned_record(
    key: &str,
    secondary_key: &str,
    value: Option<&str>,
) -> (String, String, Option<String>) {
    let text_of = |s: &str| text(s.as_bytes());
    (text_of(key), text_of(secondary_key), value.map(text_of))
}

/// The puts of the records "/a" to "/e", with the values "0" to "4", which
/// are their secondary keys in the index `name`.
pub(crate) fn indexed_puts(name: &str) -> WriteRequest {
    let records = ["/a", "/b", "/c", "/d", "/e"].into_iter().zip(0..);
    puts(
        records
            .map(|(key, i)| PutRequest {
                secondary_indexes: vec![index(name, &i.to_string())],
                ..put(key, i.to_string())
            })
            .collect(),
    )
}

/// The write that deletes the records at `keys`.
pub(crate) fn deletes(keys: &[&[u8]]) -> WriteRequest {
    let delete = |key: &&[u8]| DeleteRequest {
        key: key.to_vec(),
        ..Default::default()
    };
    WriteRequest {
        deletes: keys.iter().map(delete).collect(),
        ..Default::default()
    }
}

/// Opens the database of shard 1 with empty caches: its reads go to the disk.
pub(crate) async fn open_cold(stores: &Stores) -> Db<SimFs> {
    open(&stores.cold_factory(), NAMESPACE, 1, None).await
}

/// How many of `failures` failed at `at`.
pub(crate) fn failed_at(failures: &[FailedAt], at: FailedAt) -> usize {
    failures.iter().filter(|&&failure| failure == at).count()
}

/// The request of the record that `comparison` finds from `key` through the
/// index `index`, without its value.
pub fn get_request(
    index: &str,
    key: impl AsRef<[u8]>,
    comparison: KeyComparisonType,
) -> GetRequest {
    GetRequest {
        key: key.as_ref().to_vec(),
        comparison_type: comparison.into(),
        secondary_index_name: Some(index.into()),
        ..Default::default()
    }
}

/// Writes to `response` the record that `request` gets through its index, in
/// the working space `buf`.
pub(crate) async fn get_into(
    db: &impl AsRef<DbReader<SimFs>>,
    request: &GetRequest,
    buf: &mut IndexGetBuf,
    response: &mut GetResponse,
) -> Result<(), DbError> {
    let bytes = request.encode_to_vec();
    let view = GetRequestView::decode_view(&bytes).unwrap();
    secondary_index_get(&db.as_ref().inner, &view, buf, response).await
}

/// The record that `request` gets through its index.
pub(crate) async fn get_index(
    db: &impl AsRef<DbReader<SimFs>>,
    request: &GetRequest,
) -> Result<GetResponse, DbError> {
    let mut response = GetResponse::default();
    get_into(db, request, &mut IndexGetBuf::default(), &mut response).await?;
    Ok(response)
}

/// The key of the record that `response` holds and the secondary key of its
/// entry, as text, or `None` if it holds KEY_NOT_FOUND, which has neither.
pub fn got(response: &GetResponse) -> Option<(String, String)> {
    if status(response.status) == Status::KEY_NOT_FOUND {
        let not_found = GetResponse {
            status: Status::KEY_NOT_FOUND.into(),
            ..Default::default()
        };
        assert_eq!(response, &not_found);
        return None;
    }
    assert_eq!(status(response.status), Status::OK);
    let text_of = |bytes: &Option<Vec<u8>>| text(bytes.as_deref().unwrap());
    Some((
        text_of(&response.key),
        text_of(&response.secondary_index_key),
    ))
}

/// What [`got`] returns for the record of `key` with the entry at
/// `secondary_key`.
pub fn found(key: &str, secondary_key: &str) -> Option<(String, String)> {
    Some((text(key.as_bytes()), text(secondary_key.as_bytes())))
}
