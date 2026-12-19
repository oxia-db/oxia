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

//! The tests, and the helpers that the tests of other crates share, which
//! the `test-util` feature builds for them.
#![cfg_attr(not(test), allow(dead_code, unused_imports))]
// Test code, which the `test-util` feature builds outside `cfg(test)` too.
#![allow(
    clippy::must_use_candidate,
    clippy::unwrap_used,
    clippy::wildcard_imports
)]
#![allow(missing_docs, missing_debug_implementations)]

use std::task::Poll;
use std::time::{Duration, SystemTime};

use buffa::{EnumValue, Message};
use oxia_alloc_counter::allocations;
use oxia_compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{
    DeleteRequest, HashRange, PutRequest, Status, WriteRequest, WriteResponse,
};
use oxia_proto::proto::{
    ControlRequest, FeatureEnableRequest, LogEntryValue, RecordChecksumRequest, WriteRequests,
};
use oxia_proto::replication::{Feature, LogEntry};
use roble::sim::SimFs;

use super::*;
use crate::proposal;
use oxia_db::tests::{
    FAILURE_KEY, FakeCallback, NAMESPACE, delete, feature_enable, get, get_value, poll_now, put,
    puts, read_notifications, simulate, status_of, write_with,
};
use oxia_db::{INVALID_OFFSET, NoOpCallback, Rejection};
use oxia_wal as wal;

/// A write applies as the follower receives it from the leader.
#[test]
fn test_apply_log_entry_write_request() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let entry = write_entry(0, puts(vec![put("follower-key", "follower-val")]));
        let checksum = apply(&db, &entry, &mut NoOpCallback).await.unwrap();
        assert_eq!(checksum, None);

        let response = get(&db, &get_value("follower-key")).await.unwrap();
        assert_eq!(response.status.as_known(), Some(Status::OK));
        assert_eq!(response.value.as_deref(), Some(&b"follower-val"[..]));
        db.close().await.unwrap();
    });
}

/// A control request applies, and returns the checksum of the database.
#[test]
fn test_apply_log_entry_control_request() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let feature = Feature::FEATURE_DB_CHECKSUM;
        assert!(!db.features().contains(feature));

        let entry = control_entry(0, feature_enable(&[feature]));
        let checksum = apply(&db, &entry, &mut NoOpCallback).await.unwrap();
        assert_eq!(checksum, Some(db.checksum()));
        assert!(db.features().contains(feature));
        db.close().await.unwrap();
    });
}

#[test]
fn test_apply_log_entry_deferred_split_filter() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let apply_put = async |db: &Db<SimFs>, term, offset, put: PutRequest| {
            let mut entry = write_entry(offset, puts(vec![put]));
            entry.term = term;
            apply(db, &entry, &mut NoOpCallback).await.unwrap();
        };
        apply_put(&db, 1, 0, put("d", "parent")).await;
        let filter = db::DeferredSplitFilter {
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

/// An entry whose value doesn't decode fails to apply.
#[test]
fn test_apply_log_entry_invalid_bytes() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let entry = LogEntry {
            term: 1,
            value: b"invalid-protobuf-bytes".to_vec(),
            ..Default::default()
        };
        let err = apply(&db, &entry, &mut NoOpCallback).await.unwrap_err();
        assert!(matches!(err, StateMachineError::InvalidEntry(_)), "{err}");
        assert!(err.to_string().starts_with("invalid log entry: "), "{err}");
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
    simulate(async |stores| {
        let leader = Db::open(&stores.factory, "leader", 1, Some(Encoder::Natural))
            .await
            .unwrap();
        let follower = Db::open(&stores.factory, "follower", 1, Some(Encoder::Natural))
            .await
            .unwrap();
        let child = Db::open(&stores.factory, "child", 1, Some(Encoder::Natural))
            .await
            .unwrap();
        let mut response = WriteResponse::default();
        // Fewer deltas than the parts of the sequence, the second time
        for (offset, request) in [sequential_put(&[1, 1]), sequential_put(&[1])]
            .into_iter()
            .enumerate()
        {
            let offset = offset as i64;
            let applied = write_with(&leader, &request, offset, 0, &mut NoOpCallback).await;
            match offset {
                1 => assert!(matches!(
                    applied,
                    Err(db::DbError::WriteRejected(Rejection::InvalidSequentialKey(
                        _
                    )))
                )),
                _ => assert!(applied.is_ok()),
            }
            let entry = write_entry(offset, request).encode_to_vec();
            let entry = LogEntryView::decode_view(&entry).unwrap();
            let checksum =
                apply_log_entry(&follower, &entry, &mut NoOpCallback, &mut response).await;
            assert_eq!(checksum.unwrap(), None, "{offset}");
            // The rejected write says nothing, rather than what the write
            // before it said. Not in the Go test
            assert_eq!(response.puts.is_empty(), offset == 1, "{offset}");
            apply_log_entry_with_split_filter(
                &child,
                &entry,
                &mut NoOpCallback,
                &whole(),
                &mut response,
            )
            .await
            .unwrap();
        }

        for db in [leader, follower, child] {
            assert_eq!(db.read_commit_offset().await.unwrap(), 1);
            db.close().await.unwrap();
        }
    });
}

#[test]
fn test_apply_log_entry_split_filter() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let filter = db::SplitFilter {
            min_hash: 0,
            max_hash: 0x7fff_ffff,
            parent_term: 1,
        };
        db.set_split_filter(filter, 0).await.unwrap();
        for (term, offset, value) in [(1, 0, "parent"), (2, 1, "child")] {
            let mut entry = write_entry(offset, puts(vec![put("a", value), put("d", value)]));
            entry.term = term;
            apply(&db, &entry, &mut NoOpCallback).await.unwrap();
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
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let feature = Feature::FEATURE_DB_CHECKSUM;
        let entry = control_entry(0, feature_enable(&[feature]));
        apply(&db, &entry, &mut NoOpCallback).await.unwrap();
        assert!(db.features().contains(feature));
        for (offset, (key, value)) in [("x", "1"), ("y", "2")].into_iter().enumerate() {
            let entry = write_entry(offset as i64 + 1, puts(vec![put(key, value)]));
            apply(&db, &entry, &mut NoOpCallback).await.unwrap();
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
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let wal_factory = wal::Factory::new(
            stores.fs.clone(),
            stores.runtime.clone(),
            wal::FactoryOptions {
                base_dir: "wal".into(),
                ..wal::FactoryOptions::default()
            },
        );
        let wal = wal_factory.new_wal("default", 1, NoProvider).await.unwrap();
        let record_checksum = ControlRequest {
            value: RecordChecksumRequest::default().into(),
            ..Default::default()
        };
        for entry in [
            write_entry(0, puts(vec![put("a", "0")])),
            control_entry(1, record_checksum),
        ] {
            wal.append(&entry).await.unwrap();
        }

        let mut reader = wal.reader(INVALID_OFFSET).unwrap();
        let mut buf = Vec::new();
        while reader.has_next() {
            let record = reader.read_next(&mut buf).await.unwrap();
            let entry = LogEntry::decode_from_slice(record.payload).unwrap();
            apply(&db, &entry, &mut NoOpCallback).await.unwrap();
        }
        db.close().await.unwrap();

        let db = stores.open(Encoder::Natural).await;
        let commit_offset = db.read_commit_offset().await.unwrap();
        assert_eq!(commit_offset, 1);
        db.close().await.unwrap();

        wal.clear().await.unwrap();
        let next = write_entry(2, puts(vec![put("b", "1")]));
        wal.append(&next).await.unwrap();
        let mut reader = wal.reader(commit_offset).unwrap();
        assert!(reader.has_next());
        let record = reader.read_next(&mut buf).await.unwrap();
        let entry = LogEntry::decode_from_slice(record.payload).unwrap();
        assert_eq!(entry.offset, 2);
        wal.close().await.unwrap();
    });
}

struct NoProvider;

impl wal::CommitOffsetProvider for NoProvider {
    fn commit_offset(&self) -> i64 {
        INVALID_OFFSET
    }

    async fn flush_database(&self) -> Result<(), Box<dyn std::error::Error>> {
        Ok(())
    }
}

/// A control request that the database fails leaves the commit offset where
/// it was.
#[test]
fn test_apply_log_entry_control_request_error() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let unsupported = EnumValue::from(i32::MAX);
        let request = ControlRequest {
            value: FeatureEnableRequest {
                features: vec![unsupported],
                ..Default::default()
            }
            .into(),
            ..Default::default()
        };
        let err = apply(&db, &control_entry(0, request), &mut NoOpCallback)
            .await
            .unwrap_err();
        assert!(
            matches!(&err, StateMachineError::Db(db::DbError::UnsupportedFeatures(features))
                if *features == [unsupported]),
            "{err}"
        );
        assert_eq!(db.read_commit_offset().await.unwrap(), INVALID_OFFSET);
        db.close().await.unwrap();
    });
}

/// A write that the callback fails fails the entry, which writes nothing.
#[test]
fn test_apply_log_entry_write_error() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let entry = write_entry(0, puts(vec![put(FAILURE_KEY, "")]));
        let err = apply(&db, &entry, &mut FakeCallback::failure())
            .await
            .unwrap_err();
        assert!(
            matches!(&err, StateMachineError::Db(db::DbError::CorruptedRecord { key, .. })
                if key == FAILURE_KEY.as_bytes()),
            "{err}"
        );
        // The error of the database, as it is
        let source = std::error::Error::source(&err).unwrap();
        assert_eq!(err.to_string(), source.to_string());
        assert_eq!(status_of(&db, FAILURE_KEY).await, Status::KEY_NOT_FOUND);
        db.close().await.unwrap();
    });
}

/// An entry whose value holds no request fails to apply.
#[test]
fn test_apply_log_entry_unknown_type() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let entry = LogEntry {
            term: 1,
            ..Default::default()
        };
        let err = apply(&db, &entry, &mut NoOpCallback).await.unwrap_err();
        assert!(matches!(err, StateMachineError::UnknownEntryType));
        assert!(err.to_string().contains("unknown proposal type"), "{err}");
        assert!(std::error::Error::source(&err).is_none());
        db.close().await.unwrap();
    });
}

#[test]
fn test_apply_log_entry_with_split_filter_control_request() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let feature = Feature::FEATURE_DB_CHECKSUM;
        let entry = control_entry(3, feature_enable(&[feature]));
        let checksum = apply_filtered(&db, &entry, &mut NoOpCallback, &lower_half())
            .await
            .unwrap();
        assert!(checksum.is_some());
        assert!(db.features().contains(feature));
        assert_eq!(db.read_commit_offset().await.unwrap(), 3);
        db.close().await.unwrap();
    });
}

#[test]
fn test_apply_log_entry_with_split_filter_control_request_error() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let request = ControlRequest {
            value: FeatureEnableRequest {
                features: vec![EnumValue::from(i32::MAX)],
                ..Default::default()
            }
            .into(),
            ..Default::default()
        };
        let err = apply_filtered(&db, &control_entry(0, request), &mut NoOpCallback, &whole())
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                StateMachineError::Db(db::DbError::UnsupportedFeatures(_))
            ),
            "{err}"
        );
        db.close().await.unwrap();
    });
}

#[test]
fn test_apply_log_entry_with_split_filter_invalid_bytes() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let entry = LogEntry {
            term: 1,
            value: b"invalid-protobuf-bytes".to_vec(),
            ..Default::default()
        };
        let err = apply_filtered(&db, &entry, &mut NoOpCallback, &whole())
            .await
            .unwrap_err();
        assert!(matches!(err, StateMachineError::InvalidEntry(_)), "{err}");
        db.close().await.unwrap();
    });
}

#[test]
fn test_apply_log_entry_with_split_filter_write_error() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let entry = write_entry(0, puts(vec![put(FAILURE_KEY, "")]));
        let err = apply_filtered(&db, &entry, &mut FakeCallback::failure(), &whole())
            .await
            .unwrap_err();
        assert!(
            matches!(&err, StateMachineError::Db(db::DbError::CorruptedRecord { key, .. })
                if key == FAILURE_KEY.as_bytes()),
            "{err}"
        );
        db.close().await.unwrap();
    });
}

#[test]
fn test_apply_log_entry_with_split_filter_skips_entry_outside_range() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let entry = write_entry(4, puts(vec![put("d", "v")]));
        apply_filtered(&db, &entry, &mut NoOpCallback, &lower_half())
            .await
            .unwrap();
        assert_eq!(status_of(&db, "d").await, Status::KEY_NOT_FOUND);
        assert_eq!(db.read_commit_offset().await.unwrap(), 4);
        db.close().await.unwrap();
    });
}

#[test]
fn test_apply_log_entry_with_split_filter_unknown_type() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let entry = LogEntry {
            term: 1,
            ..Default::default()
        };
        let err = apply_filtered(&db, &entry, &mut NoOpCallback, &whole())
            .await
            .unwrap_err();
        assert!(matches!(err, StateMachineError::UnknownEntryType), "{err}");
        db.close().await.unwrap();
    });
}

#[test]
fn test_notifications_trimmer_gap_from_control_requests() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        for offset in 0..25 {
            let mut entry = if [5, 12, 18].contains(&offset) {
                let request = ControlRequest {
                    value: RecordChecksumRequest::default().into(),
                    ..Default::default()
                };
                control_entry(offset, request)
            } else {
                write_entry(offset, puts(vec![put(format!("key-{offset}"), "v")]))
            };
            entry.term = 1;
            entry.timestamp = offset as u64;
            apply(&db, &entry, &mut NoOpCallback).await.unwrap();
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

/// Once the buffers of the database and the response have grown, an entry
/// allocates nothing of its own (D39): as many times as the decoding of its
/// value and the writes of the database, which allocate. Not in the Go tests.
#[test]
fn test_apply_proposal_write() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let response =
            apply_proposal(&db, &write_entry(0, puts(vec![put("key1", "value1")]))).await;
        assert_eq!(response.write_response.puts.len(), 1);
        assert_eq!(
            response.write_response.puts[0].status.as_known(),
            Some(Status::OK)
        );

        let read = get(&db, &get_value("key1")).await.unwrap();
        assert_eq!(read.status.as_known(), Some(Status::OK));
        assert_eq!(read.value.as_deref(), Some(&b"value1"[..]));
        db.close().await.unwrap();
    });
}

#[test]
fn test_apply_proposal_control_feature_enable() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let feature = Feature::FEATURE_DB_CHECKSUM;
        assert!(!db.features().contains(feature));

        let entry = control_entry(0, feature_enable(&[feature]));
        let response = apply_proposal(&db, &entry).await;
        assert_eq!(response.write_response, WriteResponse::default());
        assert!(db.features().contains(feature));
        db.close().await.unwrap();
    });
}

#[test]
fn test_apply_proposal_write_multiple_keys() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        apply_proposal(&db, &write_entry(0, puts(vec![put("a", "v1")]))).await;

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
        let response = apply_proposal(&db, &write_entry(1, request)).await;
        let put_statuses: Vec<_> = response
            .write_response
            .puts
            .iter()
            .map(|put| put.status.as_known())
            .collect();
        assert_eq!(put_statuses, [Some(Status::OK)]);
        let delete_statuses: Vec<_> = response
            .write_response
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
    simulate(async |stores| {
        let leader = stores.open(Encoder::Natural).await;
        let follower = Db::open(&stores.factory, NAMESPACE, 2, Some(Encoder::Natural))
            .await
            .unwrap();
        let mut entry = write_entry(0, puts(vec![put("sync-key", "sync-val")]));
        entry.term = 1;
        apply_proposal(&leader, &entry).await;
        apply(&follower, &entry, &mut NoOpCallback).await.unwrap();

        let leader_read = get(&leader, &get_value("sync-key")).await.unwrap();
        let follower_read = get(&follower, &get_value("sync-key")).await.unwrap();
        assert_eq!(leader_read.status.as_known(), Some(Status::OK));
        assert_eq!(leader_read.status, follower_read.status);
        assert_eq!(leader_read.value, follower_read.value);
        leader.close().await.unwrap();
        follower.close().await.unwrap();
    });
}

#[test]
fn test_apply_log_entry_allocations() {
    simulate(async |stores| {
        let mut dbs = Vec::new();
        for namespace in ["entry", "raw"] {
            let db = Db::open(&stores.factory, namespace, 1, Some(Encoder::Natural))
                .await
                .unwrap();
            dbs.push(db);
        }
        let [db, raw] = <[Db<SimFs>; 2]>::try_from(dbs).unwrap();
        let mut response = WriteResponse::default();
        let entries: Vec<_> = (0..2)
            .map(|offset| write_entry(offset, puts(vec![put("a", "v"), put("b", "v")])))
            .map(|entry| entry.encode_to_vec())
            .collect();
        let entries: Vec<_> = entries
            .iter()
            .map(|entry| LogEntryView::decode_view(entry).unwrap())
            .collect();
        // Once, to grow the buffers
        for db in [&db, &raw] {
            let applied = poll_now(apply_log_entry(
                db,
                &entries[0],
                &mut NoOpCallback,
                &mut response,
            ));
            assert!(matches!(applied, Poll::Ready(Ok(None))));
        }

        let entry = &entries[1];
        let (n, poll) = allocations(|| {
            poll_now(apply_log_entry(
                &db,
                entry,
                &mut NoOpCallback,
                &mut response,
            ))
        });
        assert!(matches!(poll, Poll::Ready(Ok(None))));
        let mut raw_apply = async || -> Result<(), db::DbError> {
            let value = LogEntryValueView::decode_view(entry.value).unwrap();
            let Some(log_entry_value::Value::Requests(requests)) = value.value else {
                unreachable!("a write entry");
            };
            for write in requests.writes {
                let (offset, timestamp) = (entry.offset, entry.timestamp);
                raw.process_write(write, offset, timestamp, &mut NoOpCallback, &mut response)
                    .await?;
            }
            Ok(())
        };
        let (raw_n, poll) = allocations(|| poll_now(raw_apply()));
        assert!(matches!(poll, Poll::Ready(Ok(()))));
        assert_eq!(n, raw_n);
        db.close().await.unwrap();
        raw.close().await.unwrap();
    });
}

async fn apply_proposal(db: &Db<SimFs>, entry: &LogEntry) -> proposal::ApplyResponse {
    let proposal = proposal::Proposal::from_log_entry(entry).unwrap();
    proposal.apply(db, &mut NoOpCallback).await.unwrap()
}

/// Applies `entry` to `db` with `callback`, as the follower receives it.
async fn apply(
    db: &Db<SimFs>,
    entry: &LogEntry,
    callback: &mut impl UpdateCallback,
) -> Result<Option<Checksum>, StateMachineError> {
    let bytes = entry.encode_to_vec();
    let view = LogEntryView::decode_view(&bytes).unwrap();
    apply_log_entry(db, &view, callback, &mut WriteResponse::default()).await
}

async fn apply_filtered(
    db: &Db<SimFs>,
    entry: &LogEntry,
    callback: &mut impl UpdateCallback,
    hash_range: &HashRange,
) -> Result<Option<Checksum>, StateMachineError> {
    let bytes = entry.encode_to_vec();
    let view = LogEntryView::decode_view(&bytes).unwrap();
    apply_log_entry_with_split_filter(
        db,
        &view,
        callback,
        hash_range,
        &mut WriteResponse::default(),
    )
    .await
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

/// The log entry at `offset` of the write `request`, as the leader writes it.
pub fn write_entry(offset: i64, request: WriteRequest) -> LogEntry {
    let requests = WriteRequests {
        writes: vec![request],
        ..Default::default()
    };
    log_entry(
        offset,
        LogEntryValue {
            value: requests.into(),
            ..Default::default()
        },
    )
}

/// The log entry at `offset` of the control request `request`.
pub fn control_entry(offset: i64, request: ControlRequest) -> LogEntry {
    log_entry(
        offset,
        LogEntryValue {
            value: request.into(),
            ..Default::default()
        },
    )
}

/// The log entry at `offset`, of term 1, that holds `value`.
fn log_entry(offset: i64, value: LogEntryValue) -> LogEntry {
    LogEntry {
        term: 1,
        offset,
        value: value.encode_to_vec(),
        ..Default::default()
    }
}
