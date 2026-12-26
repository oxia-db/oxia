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

use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{PutRequest, Status};
use oxia_proto::replication::LogEntry;
#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;

use super::*;
use crate::tests::{
    dump, follow, get, get_value, open, poll_now, process_write, put, put_statuses, puts, simulate,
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
#[test]
fn an_entry_out_of_order_is_refused() {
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
    });
}

/// An entry that applies has the database alone. Whoever reads meanwhile, here while its commit
/// waits on the disk, sees the database as it was before it.
#[test]
fn a_read_beside_an_entry_sees_the_database_before_it() {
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
    });
}

/// A pass of the trimmer of the notifications is a change as any other, between two entries: the
/// entries go on after it from where they were. Whoever reads while its commit waits on the disk
/// doesn't see it yet.
#[test]
fn a_pass_of_the_trimmer_comes_between_two_entries() {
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
    });
}

/// Once the buffers of the database and of the response have grown, an entry
/// allocates nothing of its own (D39), whether a client waits for its response or not: as many
/// bytes as the decoding of its value and the writes of the database, which allocate.
#[test]
#[cfg(not(target_env = "msvc"))]
fn an_entry_allocates_nothing_of_its_own() {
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
            let (n, poll) = allocated_bytes(|| poll_now(db.apply(&entry, response)));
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
    });
}
