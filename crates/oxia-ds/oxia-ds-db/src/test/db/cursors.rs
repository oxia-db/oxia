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

use crate::kvstore::tests::DirFs;
use buffa::{Message, MessageView};
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{
    GetRequest, KeyComparisonType, ListRequest, PutRequest, RangeScanRequest, ReadRequest, Status,
    WriteRequest,
};
use oxia_proto::replication::Feature;

use super::*;
use crate::tests::{
    NAMESPACE, Stores, assert_read_failures, enable_feature, get_by, get_value, index, list_range,
    open, poll_now, put, put_raw, puts, scan_range, simulate, status, text, write,
};
use crate::{Database, DatabaseReader};

/// The records "a" to "d", with the values and the secondary keys "3" to "0".
fn records() -> WriteRequest {
    let records = [("a", "3"), ("b", "2"), ("c", "1"), ("d", "0")];
    puts(records.map(|(key, value)| indexed(key, value)).into())
}

fn indexed(key: &str, value: &str) -> PutRequest {
    PutRequest {
        secondary_indexes: vec![index("idx", value)],
        ..put(key, value)
    }
}

/// The gets of a read come in their order, each by its key or through the index that it
/// names, and none after the last one.
#[compio::test]
async fn a_read_gives_the_record_of_each_get() {
    simulate(async |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        write(&mut db, &records(), 0).await.unwrap();
        let request = ReadRequest {
            gets: vec![
                get_value("b"),
                GetRequest {
                    secondary_index_name: Some(b"idx".to_vec()),
                    ..get_value("0")
                },
                get_value("missing"),
                get_by("bb", KeyComparisonType::CEILING),
            ],
            ..Default::default()
        };
        let bytes = request.encode_to_vec();
        let view = ReadRequestView::decode_view(&bytes).unwrap();
        let mut gets = db.reader().read(&view);
        let mut read = Vec::new();
        while let Some(record) = gets.next().await.unwrap() {
            let bytes = |bytes: &Option<Vec<u8>>| bytes.as_deref().map(text);
            read.push((
                status(record.status),
                bytes(&record.key),
                bytes(&record.value),
            ));
        }
        let some = |text: &str| Some(text.to_owned());
        assert_eq!(
            read,
            [
                (Status::OK, None, some("2")),
                (Status::OK, some("d"), some("0")),
                (Status::KEY_NOT_FOUND, None, None),
                (Status::OK, some("c"), None),
            ]
        );
        assert!(gets.next().await.unwrap().is_none());
        drop(gets);
        db.close().await.unwrap();
    })
    .await;
}

/// A read without a get gives nothing, and ends like the others.
#[compio::test]
async fn a_read_without_a_get_gives_nothing() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let request = ReadRequestView::default();
        let mut gets = db.reader().read(&request);
        assert!(gets.next().await.unwrap().is_none());
        assert!(gets.next().await.unwrap().is_none());
        db.close().await.unwrap();
    })
    .await;
}

/// A list and a range scan give what is in their range, in the order of the keys, or of the
/// secondary keys through an index, and none after the last one.
#[compio::test]
async fn a_list_and_a_range_scan_go_over_their_range() {
    simulate(async |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        write(&mut db, &records(), 0).await.unwrap();
        for (name, start, end, keys) in [
            (None, "b", "d", ["b", "c"]),
            (Some("idx"), "1", "3", ["c", "b"]),
        ] {
            let name = name.map(|name: &str| name.as_bytes().to_vec());
            let list = ListRequest {
                secondary_index_name: name.clone(),
                ..list_range(start, end)
            };
            assert_eq!(listed(&db, &list).await.unwrap(), keys, "{name:?}");
            let scan = RangeScanRequest {
                secondary_index_name: name.clone(),
                ..scan_range(start, end)
            };
            assert_eq!(scanned(&db, &scan).await.unwrap(), keys, "{name:?}");
        }
        db.close().await.unwrap();
    })
    .await;
}

/// The end that a request asks to include is a part of the range on a shard with the feature only.
/// The cursor says whether it is, even if it has nothing to give.
#[compio::test]
async fn a_list_and_a_range_scan_say_whether_they_include_their_end() {
    simulate(async |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        write(&mut db, &records(), 0).await.unwrap();
        for (has_feature, end_inclusive) in
            [(false, false), (false, true), (true, false), (true, true)]
        {
            if has_feature {
                enable_feature(&db, Feature::FEATURE_RANGE_END_INCLUSIVE);
            }
            let included = has_feature && end_inclusive;
            for (name, start, end, keys) in [
                (None, "b", "c", &["b", "c"][..]),
                (Some("idx"), "1", "2", &["c", "b"]),
                (None, "x", "y", &[]),
                (Some("idx"), "8", "9", &[]),
            ] {
                let keys = &keys[..if included { keys.len() } else { keys.len() / 2 }];
                let context = format!("{has_feature}, {end_inclusive}, {name:?}: {start}..{end}");
                let name = name.map(|name: &str| name.as_bytes().to_vec());
                let list = ListRequest {
                    secondary_index_name: name.clone(),
                    end_inclusive,
                    ..list_range(start, end)
                };
                let bytes = list.encode_to_vec();
                let view = ListRequestView::decode_view(&bytes).unwrap();
                let cursor = db.reader().list(&view).await.unwrap();
                assert_eq!(cursor.is_end_inclusive(), included, "{context}");
                assert_eq!(listed(&db, &list).await.unwrap(), keys, "{context}");

                let scan = RangeScanRequest {
                    secondary_index_name: name,
                    end_inclusive,
                    ..scan_range(start, end)
                };
                let bytes = scan.encode_to_vec();
                let view = RangeScanRequestView::decode_view(&bytes).unwrap();
                let cursor = db.reader().range_scan(&view).await.unwrap();
                assert_eq!(cursor.is_end_inclusive(), included, "{context}");
                assert_eq!(scanned(&db, &scan).await.unwrap(), keys, "{context}");
            }
        }
        db.close().await.unwrap();
    })
    .await;
}

/// A cursor has a reader of its own: it goes on once the one that it came from is dropped, and the
/// database closes once every cursor is dropped too.
#[compio::test]
async fn a_cursor_keeps_the_database_open_by_itself() {
    simulate(async |stores| {
        for index in [None, Some(b"idx".to_vec())] {
            let mut db = stores.open(Encoder::Natural).await;
            write(&mut db, &records(), 0).await.unwrap();
            let read = ReadRequest {
                gets: vec![GetRequest {
                    secondary_index_name: index.clone(),
                    ..get_by("a", KeyComparisonType::LOWER)
                }],
                ..Default::default()
            };
            let list = ListRequest {
                secondary_index_name: index.clone(),
                ..list_range("0", "z")
            };
            let scan = RangeScanRequest {
                secondary_index_name: index,
                ..scan_range("0", "z")
            };
            let (read, list) = (read.encode_to_vec(), list.encode_to_vec());
            let read = ReadRequestView::decode_view(&read).unwrap();
            let reader = db.reader().clone();
            let mut gets = reader.read(&read);
            let mut keys = {
                let request = ListRequestView::decode_view(&list).unwrap();
                reader.list(&request).await.unwrap()
            };
            let mut records = {
                let scan = scan.encode_to_vec();
                let request = RangeScanRequestView::decode_view(&scan).unwrap();
                reader.range_scan(&request).await.unwrap()
            };
            drop(reader);

            let mut close = pin!(db.close());
            assert!(poll_now(close.as_mut()).is_pending());
            assert!(gets.next().await.unwrap().is_some());
            drop(gets);
            assert!(poll_now(close.as_mut()).is_pending());
            assert!(keys.next().await.unwrap().is_some());
            drop(keys);
            assert!(poll_now(close.as_mut()).is_pending());
            assert!(records.next().await.unwrap().is_some());
            drop(records);
            close.await.unwrap();
        }
    })
    .await;
}

/// Whoever runs a read ends it by dropping it, even where it waits for the disk: nothing of it is
/// left, and the database closes.
#[compio::test]
async fn a_read_that_is_dropped_lets_the_database_close() {
    simulate(async |stores| {
        long_records(&stores).await;
        for (name, start, end) in [(None, "k", "l"), (Some("idx"), "0", "3")] {
            let name = name.map(|name: &str| name.as_bytes().to_vec());
            let get = GetRequest {
                secondary_index_name: name.clone(),
                ..get_by(start, KeyComparisonType::CEILING)
            };
            let read = ReadRequest {
                gets: vec![get; 2],
                ..Default::default()
            };
            assert_ends_dropped(&stores, async |db| got(&db, &read).await).await;
            let list = ListRequest {
                secondary_index_name: name.clone(),
                ..list_range(start, end)
            };
            assert_ends_dropped(&stores, async |db| listed(&db, &list).await).await;
            let scan = RangeScanRequest {
                secondary_index_name: name,
                ..scan_range(start, end)
            };
            assert_ends_dropped(&stores, async |db| scanned(&db, &scan).await).await;
        }
    })
    .await;
}

/// Drops `read` at each of the operations of the disk that it waits for in turn, from a cache that
/// is empty, while the database closes.
async fn assert_ends_dropped(
    stores: &Stores,
    read: impl AsyncFn(DbReader<DirFs>) -> Result<Vec<String>, DbError>,
) {
    for n in 1.. {
        let db = open(&stores.cold_factory(), NAMESPACE, 1, None).await;
        let mut reading = Box::pin(read(db.reader().clone()));
        stores.fs.pause_at(n);
        let waits = poll_now(reading.as_mut()).is_pending();
        let mut close = pin!(db.close());
        assert!(poll_now(close.as_mut()).is_pending());
        drop(reading);
        close.await.unwrap();
        if !waits {
            assert!(n > 1, "the read waits for no operation");
            break;
        }
    }
}

/// A read that fails gives its error, rather than an end: a list and a range scan as they
/// start or as they move, by the keys and through an index.
#[compio::test]
async fn a_read_of_the_disk_that_fails_fails_the_cursor() {
    simulate(async |stores| {
        long_records(&stores).await;
        for (name, start, end) in [(None, "k", "l"), (Some("idx"), "0", "3")] {
            let name = name.map(|name: &str| name.as_bytes().to_vec());
            let list = ListRequest {
                secondary_index_name: name.clone(),
                ..list_range(start, end)
            };
            assert_read_failures(&stores, async |db| listed(db, &list).await).await;
            let scan = RangeScanRequest {
                secondary_index_name: name,
                ..scan_range(start, end)
            };
            assert_read_failures(&stores, async |db| scanned(db, &scan).await).await;
        }
    })
    .await;
}

/// A record that doesn't decode fails the get, and the scan that comes to it.
#[compio::test]
async fn a_damaged_record_fails_the_cursor() {
    simulate(async |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        write(&mut db, &puts(vec![put("a", "v")]), 0).await.unwrap();
        put_raw(&db, b"b", &[0xff]).await;
        let damaged =
            |err: DbError| matches!(err, DbError::CorruptedRecord { key, .. } if key == b"b");

        let request = ReadRequest {
            gets: vec![get_value("b")],
            ..Default::default()
        };
        let bytes = request.encode_to_vec();
        let view = ReadRequestView::decode_view(&bytes).unwrap();
        assert!(damaged(db.reader().read(&view).next().await.unwrap_err()));

        let bytes = scan_range("a", "c").encode_to_vec();
        let view = RangeScanRequestView::decode_view(&bytes).unwrap();
        let mut records = db.reader().range_scan(&view).await.unwrap();
        let first = records.next().await.unwrap().unwrap();
        assert_eq!(first.key.as_deref(), Some(&b"a"[..]));
        assert!(damaged(records.next().await.unwrap_err()));
        drop(records);
        db.close().await.unwrap();
    })
    .await;
}

/// Writes the records "k0" to "k2" to a database, and closes it. Each is longer than a block of a
/// table, as is its secondary key, which starts with its number: it takes a read of its own.
async fn long_records(stores: &Stores) {
    let mut db = stores.open(Encoder::Natural).await;
    let long = "x".repeat(20 * 1024);
    let puts = (0..3).map(|i| indexed(&format!("k{i}"), &format!("{i}{long}")));
    let request = WriteRequest {
        puts: puts.collect(),
        ..Default::default()
    };
    write(&mut db, &request, 0).await.unwrap();
    db.close().await.unwrap();
}

/// The keys of the records that the gets of `request` find, as text.
async fn got(db: &DbReader<DirFs>, request: &ReadRequest) -> Result<Vec<String>, DbError> {
    let bytes = request.encode_to_vec();
    let view = ReadRequestView::decode_view(&bytes).unwrap();
    let mut cursor = db.read(&view);
    let mut keys = Vec::new();
    while let Some(record) = cursor.next().await? {
        keys.push(text(record.key.as_deref().unwrap()));
    }
    Ok(keys)
}

/// The keys that `request` lists, as text.
async fn listed(
    db: &impl AsRef<DbReader<DirFs>>,
    request: &ListRequest,
) -> Result<Vec<String>, DbError> {
    let bytes = request.encode_to_vec();
    let view = ListRequestView::decode_view(&bytes).unwrap();
    let mut cursor = db.as_ref().list(&view).await?;
    let mut keys = Vec::new();
    while let Some(key) = cursor.next().await? {
        keys.push(text(key));
    }
    assert!(cursor.next().await?.is_none());
    Ok(keys)
}

/// The keys of the records that `request` scans, as text.
async fn scanned(
    db: &impl AsRef<DbReader<DirFs>>,
    request: &RangeScanRequest,
) -> Result<Vec<String>, DbError> {
    let bytes = request.encode_to_vec();
    let view = RangeScanRequestView::decode_view(&bytes).unwrap();
    let mut cursor = db.as_ref().range_scan(&view).await?;
    let mut keys = Vec::new();
    while let Some(record) = cursor.next().await? {
        assert_eq!(status(record.status), Status::OK);
        keys.push(text(record.key.as_deref().unwrap()));
    }
    assert!(cursor.next().await?.is_none());
    Ok(keys)
}
