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

use std::pin::pin;
use std::task::Poll;
use std::time::{Duration, SystemTime};

use oxia_ds_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{PutRequest, Status, WriteRequest};
use oxia_proto::proto::{ControlRequest, RecordChecksumRequest};
use oxia_proto::replication::{Feature, LogEntry};
#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;

use super::*;
use crate::tests::{
    Stores, commit_offset, control_entry, dump, enable_feature, follow, get, get_value, open,
    poll_now, process_write, put, put_statuses, puts, sequential, simulate, simulate_stores,
    simulate_with_wal, value_of, view, write_entry,
};
use crate::{Database, DatabaseReader, INVALID_OFFSET};

/// The entry at `offset` that puts `value` in the key "a", over the version that the one before it
/// wrote, if there is one: the version of the key is then the offset.
fn overwrite(offset: i64, value: &str) -> LogEntry {
    let put = PutRequest {
        expected_version_id: Some(offset - 1),
        ..put("a", value)
    };
    LogEntry {
        timestamp: offset as u64,
        ..write_entry(offset, puts(vec![put]))
    }
}

/// The entries apply in the order of the log: any but the one after the last applied is refused,
/// and changes nothing. The database knows its place once it opens again.
#[compio::test]
async fn an_entry_out_of_order_is_refused() {
    simulate(async |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        assert_eq!(db.reader().applied_offset(), INVALID_OFFSET);
        for offset in 0..3 {
            let applied = follow(&mut db, &overwrite(offset, "v")).await.unwrap();
            assert_eq!(applied, Applied::Done);
            assert_eq!(db.reader().applied_offset(), offset);
        }

        let records = dump(&db).await;
        for offset in [-1, 0, 2, 4, i64::MAX] {
            let err = follow(&mut db, &write_entry(offset, puts(vec![put("b", "v")]))).await;
            let err = err.unwrap_err();
            let refused = matches!(err, DbError::OutOfOrder { expected: 3, actual }
                if actual == offset);
            assert!(refused, "{offset}: {err}");
            let message = format!("the entry of offset {offset} was appended at offset 3");
            assert_eq!(err.to_string(), message);
            assert_eq!(db.reader().applied_offset(), 2, "{offset}");
            assert_eq!(dump(&db).await, records, "{offset}");
        }

        db.close().await.unwrap();
        let mut db = stores.open(Encoder::Natural).await;
        assert_eq!(db.reader().applied_offset(), 2);
        follow(&mut db, &overwrite(3, "v")).await.unwrap();
        assert_eq!(db.reader().applied_offset(), 3);
        db.close().await.unwrap();
    })
    .await;
}

/// Whatever an entry holds, it is applied once the database made it: a request of the leader, a
/// write that is rejected, and one without any operation. One that fails isn't, and applies again.
#[compio::test]
async fn every_entry_moves_the_last_applied() {
    simulate(async |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let record_checksum = ControlRequest {
            value: RecordChecksumRequest::default().into(),
            ..Default::default()
        };
        let no_partition = PutRequest {
            partition_key: None,
            ..sequential("s", &[1])
        };
        let entries = [
            control_entry(0, record_checksum),
            write_entry(1, puts(vec![no_partition])),
            write_entry(2, WriteRequest::default()),
        ];
        for (offset, entry) in (0..).zip(&entries) {
            let applied = follow(&mut db, entry).await.unwrap();
            assert_eq!(matches!(applied, Applied::Control(_)), offset == 0);
            assert_eq!(matches!(applied, Applied::Rejected(_)), offset == 1);
            assert_eq!(db.reader().applied_offset(), offset);
            assert_eq!(commit_offset(&db).await, offset);
        }

        let damaged = LogEntry {
            value: vec![0xff],
            ..write_entry(3, WriteRequest::default())
        };
        let err = follow(&mut db, &damaged).await.unwrap_err();
        assert!(
            matches!(err, DbError::InvalidEntry { offset: 3, .. }),
            "{err}"
        );
        assert_eq!(db.reader().applied_offset(), 2);
        follow(&mut db, &write_entry(3, puts(vec![put("a", "v")])))
            .await
            .unwrap();
        assert_eq!(db.reader().applied_offset(), 3);
        db.close().await.unwrap();
    })
    .await;
}

/// An entry that applies has the database alone. Whoever reads meanwhile, here while its commit
/// waits on the disk, sees the database as it was before it.
#[compio::test]
async fn a_read_beside_an_entry_sees_the_database_before_it() {
    simulate_with_wal(async |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let reader = db.reader().clone();
        let version_of = async |key| {
            let record = get(&reader, &get_value(key)).await.unwrap();
            (value_of(&record), record.version.version_id)
        };
        follow(&mut db, &overwrite(0, "0")).await.unwrap();

        stores.fs.pause_at(1);
        let entry = overwrite(1, "1");
        {
            let mut applying = pin!(follow(&mut db, &entry));
            assert!(poll_now(applying.as_mut()).is_pending());
            assert_eq!(reader.applied_offset(), 0);
            assert_eq!(version_of("a").await, ("0".to_owned(), 0));
            assert_eq!(applying.await.unwrap(), Applied::Done);
        }
        assert_eq!(reader.applied_offset(), 1);
        assert_eq!(version_of("a").await, ("1".to_owned(), 1));
        drop(reader);
        db.close().await.unwrap();
    })
    .await;
}

/// A pass of the trimmer of the notifications is a change as any other, between two entries: the
/// entries go on after it from where they were. Whoever reads while its commit waits on the disk
/// doesn't see it yet.
#[compio::test]
async fn a_pass_of_the_trimmer_comes_between_two_entries() {
    simulate_with_wal(async |stores| {
        let mut db = stores.open_keeping(Duration::from_millis(10)).await;
        let reader = db.reader().clone();
        for offset in 0..10 {
            follow(&mut db, &overwrite(offset, "v")).await.unwrap();
        }
        let mut before = INVALID_OFFSET;
        for (now, trimmed, next) in [(14, 4, 10), (20, 10, 11)] {
            stores.fs.pause_at(1);
            {
                let now = SystemTime::UNIX_EPOCH + Duration::from_millis(now);
                let mut pass = pin!(db.trim_notifications(now));
                assert!(poll_now(pass.as_mut()).is_pending());
                assert_eq!(reader.trimmed_notifications_offset(), before);
                pass.await.unwrap();
            }
            assert_eq!(reader.trimmed_notifications_offset(), trimmed);
            assert_eq!(reader.applied_offset(), next - 1);
            follow(&mut db, &overwrite(next, "v")).await.unwrap();
            assert_eq!(reader.applied_offset(), next);
            before = trimmed;
        }
        drop(reader);
        db.close().await.unwrap();
    })
    .await;
}

/// An entry whose call is dropped where it waits, for the record that it replaces or in its commit,
/// changes nothing. It applies again, to the database of a member that applied it at once.
#[compio::test]
async fn an_entry_whose_call_is_dropped_applies_again() {
    let open_cold = async |stores: &Stores, namespace: &str| {
        open(&stores.cold_factory(), namespace, 1, None).await
    };
    // Each record is in a block of its own, which the open doesn't read
    let value = "v".repeat(20 * 1024);
    let first = write_entry(0, puts(vec![put("a", &value), put("b", &value)]));
    let second = overwrite(1, "1");
    for use_wal in [false, true] {
        let (first, second) = (first.clone(), second.clone());
        simulate_stores(use_wal, async move |stores| {
            let mut applied = Vec::new();
            for n in 1.. {
                let namespace = format!("dropped-{n}");
                let key_sorting = Some(Encoder::Natural);
                let mut db = open(&stores.factory, &namespace, 1, key_sorting).await;
                enable_feature(&db, Feature::FEATURE_DB_CHECKSUM);
                follow(&mut db, &first).await.unwrap();
                let (records, checksum) = (dump(&db).await, db.checksum());
                db.close().await.unwrap();

                let mut db = open_cold(&stores, &namespace).await;
                stores.fs.pause_at(n);
                let ends = poll_now(follow(&mut db, &second)).is_ready();
                if !ends {
                    assert_eq!(db.reader().applied_offset(), 0, "{n}");
                    assert_eq!(db.checksum(), checksum, "{n}");
                    assert_eq!(dump(&db).await, records, "{n}");
                    follow(&mut db, &second).await.unwrap();
                }
                applied.push((dump(&db).await, db.checksum()));
                db.close().await.unwrap();
                if ends {
                    break;
                }
            }
            assert!(applied.len() > 1, "no call waits");
            assert!(applied.iter().all(|database| *database == applied[0]));
        })
        .await;
    }
}

/// Once the buffers of the database and of the response have grown, an entry
/// allocates nothing of its own (D39), whether a client waits for its response or not: as many
/// bytes as the decoding of its value and the writes of the database, which allocate.
#[compio::test]
#[cfg(not(target_env = "msvc"))]
async fn an_entry_allocates_nothing_of_its_own() {
    simulate(async |stores| {
        let mut db = open(&stores.factory, "entry", 1, Some(Encoder::Natural)).await;
        let mut raw = open(&stores.factory, "raw", 1, Some(Encoder::Natural)).await;
        let entries = [0, 1, 2, 3, 4, 5].map(|offset| {
            let client = PutRequest {
                client_identity: Some(b"client".to_vec()),
                ..put("a", "v")
            };
            write_entry(offset, puts(vec![client, put("b", "v")]))
        });
        let (mut response, mut raw_response) = Default::default();
        for (offset, entry) in entries.iter().enumerate() {
            let entry = view(entry);
            let answered = offset < 3;
            let response = answered.then_some(&mut response);
            let (n, poll) = allocated_bytes(|| poll_now(db.apply(&entry, None, response)));
            assert!(matches!(poll, Poll::Ready(Ok(Applied::Done))), "{offset}");
            let mut raw_write = async || -> Result<(), DbError> {
                let value = LogEntryValueView::decode_view(entry.value).unwrap();
                let Some(log_entry_value::Value::Requests(requests)) = value.value else {
                    unreachable!("a write entry");
                };
                for write in requests.writes {
                    let (offset, timestamp) = (entry.offset, entry.timestamp);
                    process_write(&mut raw, write, offset, timestamp, &mut raw_response).await?;
                }
                Ok(())
            };
            let (raw_n, poll) = allocated_bytes(|| poll_now(raw_write()));
            assert!(matches!(poll, Poll::Ready(Ok(()))), "{offset}");
            // The first of each grows the response that it writes to
            if offset % 3 > 0 {
                assert_eq!(n, raw_n, "{offset}");
            }
        }
        assert_eq!(put_statuses(&response), [Status::OK; 2]);
        db.close().await.unwrap();
        raw.close().await.unwrap();
    })
    .await;
}
