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

use std::task::Poll;
use std::time::{Duration, SystemTime};

use buffa::{EnumValue, Message, MessageView};
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{
    DeleteRequest, HashRange, PutRequest, Status, WriteRequest, WriteResponse,
};
use oxia_proto::proto::{
    ControlRequest, FeatureEnableRequest, LogEntryValue, RecordChecksumRequest, WriteRequests,
};
use oxia_proto::replication::{Feature, LogEntry};
#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;
use roble::sim::SimFs;

use super::*;
use crate::split::deferred_filter::DeferredSplitFilter;
use crate::split::filter::SplitFilter;
use crate::tests::{
    NAMESPACE, apply, control_entry, delete, feature_enable, get, get_value, key_exists, poll_now,
    process_write, put, put_raw, put_statuses, puts, read_notifications, simulate, status_of, view,
    write_entry,
};
use crate::{DbError, INVALID_OFFSET};

/// A write applies as the follower receives it from the leader.
#[test]
fn test_apply_log_entry_write_request() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let entry = write_entry(0, puts(vec![put("follower-key", "follower-val")]));
        assert_eq!(apply(&db, &entry, None).await.unwrap(), Written::Done);

        let response = get(&db, &get_value("follower-key")).await.unwrap();
        assert_eq!(response.status.as_known(), Some(Status::OK));
        assert_eq!(response.value.as_deref(), Some(&b"follower-val"[..]));
        db.close().await.unwrap();
    });
}

/// A control request applies, and returns the checksum of the database.
#[test]
fn test_apply_log_entry_control_request() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let feature = Feature::FEATURE_DB_CHECKSUM;
        assert!(!db.features().contains(feature));

        let entry = control_entry(0, feature_enable(&[feature]));
        let written = apply(&db, &entry, None).await.unwrap();
        assert_eq!(written, Written::Control(db.checksum()));
        assert!(db.features().contains(feature));
        db.close().await.unwrap();
    });
}

/// A split child that still holds the records of the other child applies the
/// entries of its parent whole, even where the stream of its leader gives the
/// range that it filters them to. For the entries of its own terms, the records
/// of the other child don't exist.
#[test]
fn test_apply_log_entry_deferred_split_filter() {
    for range in [None, Some(lower_half())] {
        simulate(async move |stores| {
            let db = stores.open(Encoder::Natural).await;
            let apply_put = async |db: &Db<SimFs>, term, offset, put: PutRequest| {
                let mut entry = write_entry(offset, puts(vec![put]));
                entry.term = term;
                let written = apply(db, &entry, range.as_ref()).await.unwrap();
                assert_eq!(written, Written::Done);
            };
            let mut entry = write_entry(0, puts(vec![put("d", "parent")]));
            entry.term = 1;
            apply(&db, &entry, None).await.unwrap();
            let filter = DeferredSplitFilter {
                max_hash: 0x7fff_ffff,
                parent_term: 1,
                ..Default::default()
            };
            db.set_deferred_split_filter(filter, None, 0).await.unwrap();
            assert_eq!(status_of(&db, "d").await, Status::KEY_NOT_FOUND);

            let update = PutRequest {
                expected_version_id: Some(0),
                ..put("d", "updated")
            };
            apply_put(&db, 1, 1, update).await;
            apply_put(&db, 2, 2, put("a", "child")).await;
            let a = get(&db, &get_value("a")).await.unwrap();
            assert_eq!(a.version.version_id, 2);

            let create = PutRequest {
                partition_key: Some(b"a".to_vec()),
                expected_version_id: Some(-1),
                ..put("d", "child")
            };
            apply_put(&db, 2, 3, create).await;
            let d = get(&db, &get_value("d")).await.unwrap();
            assert_eq!(d.status.as_known(), Some(Status::OK));
            assert_eq!(d.value.as_deref(), Some(b"child".as_slice()));
            assert_eq!(d.version.version_id, 3);
            assert_eq!(d.version.modifications_count, 0);
            db.close().await.unwrap();
        });
    }
}

/// An entry whose value doesn't decode fails to apply.
#[test]
fn test_apply_log_entry_invalid_bytes() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let entry = LogEntry {
            term: 1,
            value: b"invalid-protobuf-bytes".to_vec(),
            ..Default::default()
        };
        let err = apply(&db, &entry, None).await.unwrap_err();
        assert!(
            matches!(err, DbError::InvalidEntry { offset: 0, .. }),
            "{err}"
        );
        let message = "the entry at offset 0 of the log doesn't decode: ";
        assert!(err.to_string().starts_with(message), "{err}");
        assert!(std::error::Error::source(&err).is_some());
        db.close().await.unwrap();
    });
}

/// A write that the leader rejects applies on a follower, and on a split child,
/// with no effect: the commit offset of each moves past it.
#[test]
fn test_apply_log_entry_rejected_write() {
    let sequential_put = |deltas: &[u64]| {
        puts(vec![PutRequest {
            partition_key: Some(b"s".to_vec()),
            sequence_key_delta: deltas.to_vec(),
            ..put("s", "s")
        }])
    };
    simulate(async move |stores| {
        let mut dbs = Vec::new();
        for (namespace, range) in [
            ("leader", None),
            ("follower", None),
            ("child", Some(whole())),
        ] {
            let db = Db::open(&stores.factory, namespace, 1, Some(Encoder::Natural))
                .await
                .unwrap();
            dbs.push((namespace, db, range, WriteResponse::default()));
        }
        // Fewer deltas than the parts of the sequence, the second time
        for (offset, request) in (0..).zip([sequential_put(&[1, 1]), sequential_put(&[1])]) {
            let entry = write_entry(offset, request);
            for (namespace, db, range, response) in &mut dbs {
                let context = format!("{namespace}, {offset}");
                let written = db.apply(&view(&entry), range.as_ref(), response).await;
                let rejected = matches!(
                    written.unwrap(),
                    Written::Rejected(Rejection::InvalidSequentialKey(_))
                );
                assert_eq!(rejected, offset == 1, "{context}");
                // The rejected write says nothing, rather than what the write
                // before it said. Not in the Go test
                assert_eq!(response.puts.is_empty(), offset == 1, "{context}");
            }
        }
        for (_, db, _, _) in dbs {
            assert_eq!(db.read_commit_offset().await.unwrap(), 1);
            db.close().await.unwrap();
        }
    });
}

/// A split child filters the entries of its parent, of the terms up to the one
/// that its filter records, however it applies them: as when it replays its log,
/// with no stream to give the range. Those of its own terms, it applies whole.
#[test]
fn test_apply_log_entry_split_filter() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let filter = SplitFilter {
            min_hash: 0,
            max_hash: 0x7fff_ffff,
            parent_term: 1,
        };
        db.set_split_filter(filter, 0).await.unwrap();
        for (term, offset, value) in [(1, 0, "parent"), (2, 1, "child")] {
            let mut entry = write_entry(offset, puts(vec![put("a", value), put("d", value)]));
            entry.term = term;
            apply(&db, &entry, None).await.unwrap();
            assert_eq!(db.read_commit_offset().await.unwrap(), offset);
            let a = get(&db, &get_value("a")).await.unwrap();
            assert_eq!(a.value.as_deref(), Some(value.as_bytes()));
            let d = get(&db, &get_value("d")).await.unwrap();
            if term == 1 {
                assert_eq!(d.status.as_known(), Some(Status::KEY_NOT_FOUND));
            } else {
                assert_eq!(d.value.as_deref(), Some(value.as_bytes()));
            }
        }
        db.close().await.unwrap();
    });
}

/// The entries apply one after the other: a control request, then writes.
#[test]
fn test_apply_log_entry_multiple_entries() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let feature = Feature::FEATURE_DB_CHECKSUM;
        let entry = control_entry(0, feature_enable(&[feature]));
        apply(&db, &entry, None).await.unwrap();
        assert!(db.features().contains(feature));
        for (offset, (key, value)) in [("x", "1"), ("y", "2")].into_iter().enumerate() {
            let entry = write_entry(offset as i64 + 1, puts(vec![put(key, value)]));
            apply(&db, &entry, None).await.unwrap();
        }

        for (key, value) in [("x", "1"), ("y", "2")] {
            let response = get(&db, &get_value(key)).await.unwrap();
            assert_eq!(response.status.as_known(), Some(Status::OK), "{key}");
            assert_eq!(response.value.as_deref(), Some(value.as_bytes()), "{key}");
        }
        db.close().await.unwrap();
    });
}

/// A control request records its offset as the commit offset, which the
/// database reads back when it opens again: the replay of the log starts
/// after it.
#[test]
fn test_apply_log_entry_control_request_persists_commit_offset_for_wal_replay() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        for entry in [
            write_entry(0, puts(vec![put("a", "0")])),
            control_entry(1, record_checksum()),
        ] {
            apply(&db, &entry, None).await.unwrap();
        }
        db.close().await.unwrap();

        let db = stores.open(Encoder::Natural).await;
        assert_eq!(db.read_commit_offset().await.unwrap(), 1);
        db.close().await.unwrap();
    });
}

/// A control request that the database fails leaves the commit offset where
/// it was.
#[test]
fn test_apply_log_entry_control_request_error() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let entry = control_entry(0, unsupported_feature());
        let err = apply(&db, &entry, None).await.unwrap_err();
        let unsupported = EnumValue::from(i32::MAX);
        assert!(
            matches!(&err, DbError::UnsupportedFeatures(features) if *features == [unsupported]),
            "{err}"
        );
        assert_eq!(db.read_commit_offset().await.unwrap(), INVALID_OFFSET);
        db.close().await.unwrap();
    });
}

/// A write that fails, here over a damaged record, fails the entry, which writes
/// nothing. Go's callback fails it.
#[test]
fn test_apply_log_entry_write_error() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        put_raw(&db, b"damaged", &[0xff]).await;
        let entry = write_entry(0, puts(vec![put("a", ""), put("damaged", "")]));
        let err = apply(&db, &entry, None).await.unwrap_err();
        assert!(
            matches!(&err, DbError::CorruptedRecord { key, .. } if key == b"damaged"),
            "{err}"
        );
        assert!(!key_exists(&db, b"a").await);
        assert_eq!(db.read_commit_offset().await.unwrap(), INVALID_OFFSET);
        db.close().await.unwrap();
    });
}

/// An entry whose value holds no request fails to apply.
#[test]
fn test_apply_log_entry_unknown_type() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let entry = LogEntry {
            term: 1,
            ..Default::default()
        };
        let err = apply(&db, &entry, None).await.unwrap_err();
        assert!(matches!(err, DbError::UnknownEntryType));
        assert!(err.to_string().contains("unknown proposal type"), "{err}");
        assert!(std::error::Error::source(&err).is_none());
        db.close().await.unwrap();
    });
}

/// An entry without any write only records its offset, as applied, and answers
/// nothing. No leader appends one. Not in the Go tests.
#[test]
fn test_apply_log_entry_without_writes() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        db.enable_feature(Feature::FEATURE_DB_CHECKSUM);
        let mut response = WriteResponse::default();
        let entry = write_entry(0, puts(vec![put("a", "v")]));
        db.apply(&view(&entry), None, &mut response).await.unwrap();
        let checksum = db.checksum();

        let entry = entry_of_writes(1, vec![]);
        let written = db.apply(&view(&entry), None, &mut response).await.unwrap();
        assert_eq!(written, Written::Done);
        assert_eq!(response, WriteResponse::default());
        assert_eq!(db.read_commit_offset().await.unwrap(), 1);
        assert_eq!(db.checksum(), checksum);
        db.close().await.unwrap();
    });
}

#[test]
fn test_apply_log_entry_with_split_filter_control_request() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let feature = Feature::FEATURE_DB_CHECKSUM;
        let entry = control_entry(3, feature_enable(&[feature]));
        let written = apply(&db, &entry, Some(&lower_half())).await.unwrap();
        assert!(matches!(written, Written::Control(_)));
        assert!(db.features().contains(feature));
        assert_eq!(db.read_commit_offset().await.unwrap(), 3);
        db.close().await.unwrap();
    });
}

#[test]
fn test_apply_log_entry_with_split_filter_control_request_error() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let entry = control_entry(0, unsupported_feature());
        let err = apply(&db, &entry, Some(&whole())).await.unwrap_err();
        assert!(matches!(err, DbError::UnsupportedFeatures(_)), "{err}");
        db.close().await.unwrap();
    });
}

#[test]
fn test_apply_log_entry_with_split_filter_invalid_bytes() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let entry = LogEntry {
            term: 1,
            value: b"invalid-protobuf-bytes".to_vec(),
            ..Default::default()
        };
        let err = apply(&db, &entry, Some(&whole())).await.unwrap_err();
        assert!(matches!(err, DbError::InvalidEntry { .. }), "{err}");
        db.close().await.unwrap();
    });
}

#[test]
fn test_apply_log_entry_with_split_filter_write_error() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        put_raw(&db, b"damaged", &[0xff]).await;
        let entry = write_entry(0, puts(vec![put("damaged", "")]));
        let err = apply(&db, &entry, Some(&whole())).await.unwrap_err();
        assert!(
            matches!(&err, DbError::CorruptedRecord { key, .. } if key == b"damaged"),
            "{err}"
        );
        db.close().await.unwrap();
    });
}

#[test]
fn test_apply_log_entry_with_split_filter_skips_entry_outside_range() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let entry = write_entry(4, puts(vec![put("d", "v")]));
        apply(&db, &entry, Some(&lower_half())).await.unwrap();
        assert_eq!(status_of(&db, "d").await, Status::KEY_NOT_FOUND);
        assert_eq!(db.read_commit_offset().await.unwrap(), 4);
        db.close().await.unwrap();
    });
}

#[test]
fn test_apply_log_entry_with_split_filter_unknown_type() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let entry = LogEntry {
            term: 1,
            ..Default::default()
        };
        let err = apply(&db, &entry, Some(&whole())).await.unwrap_err();
        assert!(matches!(err, DbError::UnknownEntryType), "{err}");
        db.close().await.unwrap();
    });
}

#[test]
fn test_notifications_trimmer_gap_from_control_requests() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        for offset in 0..25 {
            let mut entry = if [5, 12, 18].contains(&offset) {
                control_entry(offset, record_checksum())
            } else {
                write_entry(offset, puts(vec![put(format!("key-{offset}"), "v")]))
            };
            entry.term = 1;
            entry.timestamp = offset as u64;
            apply(&db, &entry, None).await.unwrap();
        }
        let retention = Duration::from_millis(10);
        let at = |millis| SystemTime::UNIX_EPOCH + Duration::from_millis(millis);

        db.trim_notifications(at(30), retention).await.unwrap();
        let mut reader = db.notifications_reader(db.trimmed_notifications_offset() + 1);
        let batches = read_notifications(&db, &mut reader).await.unwrap().unwrap();
        let offsets: Vec<_> = batches.iter().map(|batch| batch.offset).collect();
        assert_eq!(offsets, [21, 22, 23, 24]);

        db.trim_notifications(at(100), retention).await.unwrap();
        let mut reader = db.notifications_reader(db.trimmed_notifications_offset() + 1);
        assert_eq!(read_notifications(&db, &mut reader).await.unwrap(), None);
        db.close().await.unwrap();
    });
}

#[test]
fn test_apply_proposal_write() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let entry = write_entry(0, puts(vec![put("key1", "value1")]));
        let (written, response) = answered(&db, &entry).await;
        assert_eq!(written, Written::Done);
        assert_eq!(put_statuses(&response), [Status::OK]);

        let read = get(&db, &get_value("key1")).await.unwrap();
        assert_eq!(read.status.as_known(), Some(Status::OK));
        assert_eq!(read.value.as_deref(), Some(&b"value1"[..]));
        db.close().await.unwrap();
    });
}

#[test]
fn test_apply_proposal_control_feature_enable() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let feature = Feature::FEATURE_DB_CHECKSUM;
        assert!(!db.features().contains(feature));

        let entry = control_entry(0, feature_enable(&[feature]));
        let (_, response) = answered(&db, &entry).await;
        assert_eq!(response, WriteResponse::default());
        assert!(db.features().contains(feature));
        db.close().await.unwrap();
    });
}

#[test]
fn test_apply_proposal_write_multiple_keys() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        answered(&db, &write_entry(0, puts(vec![put("a", "v1")]))).await;

        let request = WriteRequest {
            puts: vec![PutRequest {
                expected_version_id: Some(-1),
                ..put("b", "v2")
            }],
            deletes: vec![
                DeleteRequest {
                    expected_version_id: Some(-1),
                    ..delete("c")
                },
                delete("a"),
            ],
            ..Default::default()
        };
        let (_, response) = answered(&db, &write_entry(1, request)).await;
        assert_eq!(put_statuses(&response), [Status::OK]);
        let delete_statuses: Vec<_> = response
            .deletes
            .iter()
            .map(|delete| delete.status.as_known())
            .collect();
        assert_eq!(
            delete_statuses,
            [Some(Status::KEY_NOT_FOUND), Some(Status::OK)]
        );
        db.close().await.unwrap();
    });
}

#[test]
fn test_apply_proposal_then_apply_log_entry() {
    simulate(async move |stores| {
        let leader = stores.open(Encoder::Natural).await;
        let follower = Db::open(&stores.factory, NAMESPACE, 2, Some(Encoder::Natural))
            .await
            .unwrap();
        let entry = write_entry(0, puts(vec![put("sync-key", "sync-val")]));
        answered(&leader, &entry).await;
        apply(&follower, &entry, None).await.unwrap();

        let leader_read = get(&leader, &get_value("sync-key")).await.unwrap();
        let follower_read = get(&follower, &get_value("sync-key")).await.unwrap();
        assert_eq!(leader_read.status.as_known(), Some(Status::OK));
        assert_eq!(leader_read.status, follower_read.status);
        assert_eq!(leader_read.value, follower_read.value);
        leader.close().await.unwrap();
        follower.close().await.unwrap();
    });
}

/// The entry of a request of the leader that the database fails says nothing in
/// the response, not what an entry before it said.
#[test]
fn test_control_proposal_apply_returns_db_error() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let (_, mut response) = answered(&db, &write_entry(0, puts(vec![put("a", "v")]))).await;
        let entry = control_entry(1, unsupported_feature());
        let err = db.apply(&view(&entry), None, &mut response).await;
        let unsupported = EnumValue::from(i32::MAX);
        let failed = matches!(&err, Err(DbError::UnsupportedFeatures(features))
            if *features == [unsupported]);
        assert!(failed, "{err:?}");
        assert_eq!(response, WriteResponse::default());
        db.close().await.unwrap();
    });
}

/// The entry of a proposal applies at its offset and at its time, and answers its
/// write, or the checksum of the database. An entry of several writes, which no
/// leader appends, applies each, and answers the last, where Go refuses the
/// proposal.
#[test]
fn test_new_proposal_from_log_entry() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let mut write = write_entry(3, puts(vec![put("a", "v")]));
        write.timestamp = 7;
        let (written, response) = answered(&db, &write).await;
        assert_eq!(written, Written::Done);
        assert_eq!(response.puts.len(), 1);
        let a = get(&db, &get_value("a")).await.unwrap();
        assert_eq!(a.status.as_known(), Some(Status::OK));
        assert_eq!(a.value.as_deref(), Some(&b"v"[..]));
        assert_eq!(a.version.created_timestamp, 7);
        assert_eq!(db.read_commit_offset().await.unwrap(), 3);

        let control = control_entry(4, record_checksum());
        let (written, response) = answered(&db, &control).await;
        assert_eq!(written, Written::Control(db.checksum()));
        assert_eq!(response, WriteResponse::default());
        assert_eq!(db.read_commit_offset().await.unwrap(), 4);

        let writes = vec![
            puts(vec![put("b", "1"), put("c", "1")]),
            puts(vec![put("d", "2")]),
        ];
        let (written, response) = answered(&db, &entry_of_writes(5, writes)).await;
        assert_eq!(written, Written::Done);
        assert_eq!(put_statuses(&response), [Status::OK]);
        assert_eq!(response.puts[0].version.version_id, 3);
        for key in ["b", "c", "d"] {
            assert_eq!(status_of(&db, key).await, Status::OK, "{key}");
        }
        assert_eq!(db.read_commit_offset().await.unwrap(), 5);
        db.close().await.unwrap();
    });
}

/// Once the buffers of the database and the response have grown, an entry
/// allocates nothing of its own (D39): as many bytes as the decoding of its
/// value and the writes of the database, which allocate. Not in the Go tests.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_apply_log_entry_allocations() {
    simulate(async move |stores| {
        let mut dbs = Vec::new();
        for namespace in ["entry", "raw"] {
            let db = Db::open(&stores.factory, namespace, 1, Some(Encoder::Natural))
                .await
                .unwrap();
            dbs.push(db);
        }
        let [db, raw] = <[Db<SimFs>; 2]>::try_from(dbs).unwrap();
        let mut response = WriteResponse::default();
        let entries = [0, 1].map(|offset| {
            let request = puts(vec![put("a", "v"), put("b", "v")]);
            write_entry(offset, request)
        });
        let entries = entries.each_ref().map(view);
        // Once, to grow the buffers
        for db in [&db, &raw] {
            let applied = poll_now(db.apply(&entries[0], None, &mut response));
            assert!(matches!(applied, Poll::Ready(Ok(Written::Done))));
        }

        let entry = &entries[1];
        let (n, poll) = allocated_bytes(|| poll_now(db.apply(entry, None, &mut response)));
        assert!(matches!(poll, Poll::Ready(Ok(Written::Done))));
        let mut raw_apply = async || -> Result<(), DbError> {
            let value = LogEntryValueView::decode_view(entry.value).unwrap();
            let Some(log_entry_value::Value::Requests(requests)) = value.value else {
                unreachable!("a write entry");
            };
            for write in requests.writes {
                let (offset, timestamp) = (entry.offset, entry.timestamp);
                process_write(&raw, write, offset, timestamp, &mut response).await?;
            }
            Ok(())
        };
        let (raw_n, poll) = allocated_bytes(|| poll_now(raw_apply()));
        assert!(matches!(poll, Poll::Ready(Ok(()))));
        assert_eq!(n, raw_n);
        db.close().await.unwrap();
        raw.close().await.unwrap();
    });
}

/// Applies `entry` as the leader that proposed it, which answers its client with the
/// response.
async fn answered(db: &Db<SimFs>, entry: &LogEntry) -> (Written, WriteResponse) {
    let mut response = WriteResponse::default();
    let written = db.apply(&view(entry), None, &mut response).await.unwrap();
    (written, response)
}

/// The entry at `offset` of the `writes`.
fn entry_of_writes(offset: i64, writes: Vec<WriteRequest>) -> LogEntry {
    let requests = WriteRequests {
        writes,
        ..Default::default()
    };
    let value = LogEntryValue {
        value: requests.into(),
        ..Default::default()
    };
    LogEntry {
        value: value.encode_to_vec(),
        ..write_entry(offset, WriteRequest::default())
    }
}

/// The control request that records the checksum.
fn record_checksum() -> ControlRequest {
    ControlRequest {
        value: RecordChecksumRequest::default().into(),
        ..Default::default()
    }
}

/// The control request that enables a feature that this binary doesn't support.
fn unsupported_feature() -> ControlRequest {
    ControlRequest {
        value: FeatureEnableRequest {
            features: vec![EnumValue::from(i32::MAX)],
            ..Default::default()
        }
        .into(),
        ..Default::default()
    }
}

fn whole() -> HashRange {
    HashRange {
        min: 0,
        max: u32::MAX,
        ..HashRange::default()
    }
}

fn lower_half() -> HashRange {
    HashRange {
        min: 0,
        max: 0x7fff_ffff,
        ..HashRange::default()
    }
}
