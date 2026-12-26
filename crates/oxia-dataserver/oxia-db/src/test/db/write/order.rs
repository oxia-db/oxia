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
use oxia_proto::io::oxia::proto::v1::{PutRequest, Status, WriteRequest};
use oxia_proto::proto::{ControlRequest, RecordChecksumRequest};
use oxia_proto::replication::LogEntry;
#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;

use super::*;
use crate::tests::{
    commit_offset, control_entry, dump, follow, get, get_value, open, poll_now, process_write, put,
    put_statuses, puts, sequential, simulate, simulate_with_wal, value_of, view, write_entry,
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

/// The entries apply in the order of the log, whoever applies them: any but the one after the last
/// applied is refused, and changes nothing. The database knows its place once it opens again.
#[test]
fn an_entry_out_of_order_is_refused() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        assert_eq!(db.reader().applied_offset(), INVALID_OFFSET);
        for offset in 0..3 {
            let written = follow(&db, &overwrite(offset, "v")).await.unwrap();
            assert_eq!(written, Written::Done);
            assert_eq!(db.reader().applied_offset(), offset);
        }

        let records = dump(&db).await;
        for offset in [-1, 0, 2, 4, i64::MAX] {
            let err = follow(&db, &write_entry(offset, puts(vec![put("b", "v")]))).await;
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
        let db = stores.open(Encoder::Natural).await;
        assert_eq!(db.reader().applied_offset(), 2);
        follow(&db, &overwrite(3, "v")).await.unwrap();
        assert_eq!(db.reader().applied_offset(), 3);
        db.close().await.unwrap();
    });
}

/// Whatever an entry holds, it is applied once the database made it: a request of the leader, a
/// write that is rejected, and one without any operation. One that fails isn't, and applies again.
#[test]
fn every_entry_moves_the_last_applied() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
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
            let written = follow(&db, entry).await.unwrap();
            assert_eq!(matches!(written, Written::Control(_)), offset == 0);
            assert_eq!(matches!(written, Written::Rejected(_)), offset == 1);
            assert_eq!(db.reader().applied_offset(), offset);
            assert_eq!(commit_offset(&db).await, offset);
        }

        let damaged = LogEntry {
            value: vec![0xff],
            ..write_entry(3, WriteRequest::default())
        };
        let err = follow(&db, &damaged).await.unwrap_err();
        assert!(
            matches!(err, DbError::InvalidEntry { offset: 3, .. }),
            "{err}"
        );
        assert_eq!(db.reader().applied_offset(), 2);
        follow(&db, &write_entry(3, puts(vec![put("a", "v")])))
            .await
            .unwrap();
        assert_eq!(db.reader().applied_offset(), 3);
        db.close().await.unwrap();
    });
}

/// Entries that two tasks write at once apply one after the other, in the order of the calls, each
/// whole: the second sees what the first wrote. One that comes before its turn is refused, rather
/// than wait for it.
#[test]
fn entries_written_at_once_apply_one_after_the_other() {
    simulate_with_wal(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let entries = [0, 1, 2].map(|offset| overwrite(offset, &offset.to_string()));

        // The first waits on the disk, in its commit
        stores.fs.pause_at(1);
        {
            let mut first = pin!(follow(&db, &entries[0]));
            assert!(poll_now(first.as_mut()).is_pending());
            let mut second = pin!(follow(&db, &entries[1]));
            assert!(poll_now(second.as_mut()).is_pending());
            assert_eq!(db.reader().applied_offset(), INVALID_OFFSET);
            let (second, first) = tokio::join!(second, first);
            assert_eq!(first.unwrap(), Written::Done);
            assert_eq!(second.unwrap(), Written::Done);
        }
        assert_eq!(db.reader().applied_offset(), 1);
        let a = get(&db, &get_value("a")).await.unwrap();
        assert_eq!((value_of(&a), a.version.version_id), ("1".to_owned(), 1));

        // The entry 3 comes before the entry 2
        stores.fs.pause_at(1);
        let late = write_entry(3, puts(vec![put("a", "3")]));
        let (early, next) = tokio::join!(follow(&db, &late), follow(&db, &entries[2]));
        let refused = matches!(
            early,
            Err(DbError::OutOfOrder {
                expected: 2,
                actual: 3
            })
        );
        assert!(refused, "{early:?}");
        assert_eq!(next.unwrap(), Written::Done);
        assert_eq!(db.reader().applied_offset(), 2);
        db.close().await.unwrap();
    });
}

/// A pass of the trimmer of the notifications is a change as any other: an entry waits for the pass
/// in progress, and a pass for the entry that applies.
#[test]
fn an_entry_and_a_pass_of_the_trimmer_wait_for_each_other() {
    simulate_with_wal(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let retention = Duration::from_millis(10);
        let trim = |now| {
            let now = SystemTime::UNIX_EPOCH + Duration::from_millis(now);
            db.reader.inner.trim_notifications(now, retention)
        };
        for offset in 0..10 {
            follow(&db, &overwrite(offset, "v")).await.unwrap();
        }

        // Each waits on the disk, in its commit, as the other comes
        stores.fs.pause_at(1);
        let entry = overwrite(10, "v");
        {
            let mut pass = pin!(trim(14));
            assert!(poll_now(pass.as_mut()).is_pending());
            let mut entry = pin!(follow(&db, &entry));
            assert!(poll_now(entry.as_mut()).is_pending());
            assert_eq!(db.reader().applied_offset(), 9);
            let (entry, pass) = tokio::join!(entry, pass);
            pass.unwrap();
            assert_eq!(entry.unwrap(), Written::Done);
        }
        assert_eq!(db.reader().applied_offset(), 10);
        assert_eq!(db.reader().trimmed_notifications_offset(), 4);

        stores.fs.pause_at(1);
        let entry = overwrite(11, "v");
        {
            let mut entry = pin!(follow(&db, &entry));
            assert!(poll_now(entry.as_mut()).is_pending());
            let mut pass = pin!(trim(20));
            assert!(poll_now(pass.as_mut()).is_pending());
            assert_eq!(db.reader().trimmed_notifications_offset(), 4);
            let (pass, entry) = tokio::join!(pass, entry);
            pass.unwrap();
            assert_eq!(entry.unwrap(), Written::Done);
        }
        assert_eq!(db.reader().applied_offset(), 11);
        assert_eq!(db.reader().trimmed_notifications_offset(), 10);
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
        let db = open(&stores.factory, "entry", 1, Some(Encoder::Natural)).await;
        let raw = open(&stores.factory, "raw", 1, Some(Encoder::Natural)).await;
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
            let change = Change::Entry {
                entry: &entry,
                range: None,
                response: answered.then_some(&mut response),
            };
            let (n, poll) = allocated_bytes(|| poll_now(db.write(change)));
            assert!(matches!(poll, Poll::Ready(Ok(Written::Done))), "{offset}");
            let mut raw_write = async || -> Result<(), DbError> {
                let value = LogEntryValueView::decode_view(entry.value).unwrap();
                let Some(log_entry_value::Value::Requests(requests)) = value.value else {
                    unreachable!("a write entry");
                };
                for write in requests.writes {
                    let (offset, timestamp) = (entry.offset, entry.timestamp);
                    process_write(&raw, write, offset, timestamp, &mut raw_response).await?;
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
