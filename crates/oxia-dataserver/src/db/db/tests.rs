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

use std::future::poll_fn;
use std::path::Path;
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::{fs, io};

use buffa::{Message, MessageView};
use oxia_common::compare::Encoder;
use oxia_common::crc::Checksum;
use oxia_proto::io::oxia::proto::v1::{
    DeleteRangeRequest, DeleteRequest, GetRequest, GetRequestView, ListRequest, ListRequestView,
    Notification, NotificationBatch, NotificationEntry, NotificationType, PutRequest,
    RangeScanRequest, SecondaryIndex, Version, WriteRequest, WriteRequestView,
};
use oxia_proto::proto::{
    ControlRequest, ControlRequestView, FeatureEnableRequest, LogEntryValue, RecordChecksumRequest,
    StorageEntry,
};
use oxia_proto::replication::{KeySortingType, LogEntry, NewTermOptions, NewTermOptionsView};
#[cfg(not(target_env = "msvc"))]
use oxia_runtime::allocation::allocated_bytes;
use oxia_runtime::{Runtime, Simulation};
use roble::roble_format::batch::Batch;
use roble::roble_format::key::Kind;
use roble::sim::SimFs;
use roble::{DefaultEnv, Options};

use super::super::TermOptions;
use super::kvstore::tests::{Op, kv_metric, on_disk};
use super::kvstore::{FactoryOptions, StoreEnv};
use super::notifications::notification_key;
use super::sequences::waiters::tests::{receive_now, received, sequences};
use super::split_deferred_filter::tests::set_left_child_filter;
use super::*;

/// The databases that the Go database writes, and the records that Pebble
const GO_DATABASES_DIR: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../oxiad/dataserver/database/testdata"
);

/// The key encoding of each shard of the Go databases.
const GO_DATABASES: [Encoder; 2] = [Encoder::Hierarchical, Encoder::Natural];

/// The time of the first entry of the Go databases, in milliseconds:
/// 2026-01-01T00:00:00Z.
const GOLDEN_TIMESTAMP: u64 = 1_767_225_600_000;

/// The batches that the Go database commits as it applies log entries with the
/// leader's callback, from `TestWrapperUpdateCallbackGolden` in
/// `oxiad/dataserver/controller/lead/secondary_indexes_test.go`.
const GO_BATCHES_DIR: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../oxiad/dataserver/controller/lead/testdata"
);

/// The features that the releases enable, with which the Go database wrote the
/// lists of batches: none before 0.16, the DB checksum in 0.16 and 0.17, and
/// all of them.
pub(crate) const GO_BATCH_FEATURES: [&str; 3] = ["none", "checksum", "all"];

pub(crate) const NAMESPACE: &str = "default";

/// roble reads every record of the databases that the Go database writes, as
/// Pebble reads them. Each has a table in L6, which Pebble compressed, and one
/// in L0 that shadows some of its records: an overwrite, a deletion and a range
/// deletion. The keys decode under the encoding that the database's marker
/// names, and each value is a message that Rust encodes to the same bytes.
#[test]
fn test_db_go_databases() {
    let runtime = compio::runtime::Runtime::new().unwrap();
    let mut buf = Vec::new();
    for (shard, encoder) in GO_DATABASES.into_iter().enumerate() {
        let dir = Path::new(GO_DATABASES_DIR).join(format!("default/shard-{shard}"));
        let marker = fs::read_to_string(dir.join("oxia-key-encoding-format")).unwrap();
        assert_eq!(Encoder::from_name(&marker), Ok(encoder), "shard {shard}");

        let (levels, records) = runtime.block_on(read_database(&dir));
        assert_eq!(levels, [(0, 1), (6, 1)], "shard {shard}");
        let go_records = go_records(shard);
        assert_eq!(records.len(), go_records.len(), "shard {shard}");
        for ((key, value), (go_key, go_decoded, go_value)) in records.iter().zip(&go_records) {
            let context = format!("shard {shard}, key {}", go_decoded.escape_ascii());
            assert_eq!(key, go_key, "{context}");
            assert_eq!(value, go_value, "{context}");
            let decoded = encoder.decode(key, &mut buf);
            assert_eq!(decoded, go_decoded, "{context}");
            let encoded = if decoded.starts_with(NOTIFICATIONS_PREFIX) {
                NotificationBatch::decode_from_slice(value)
                    .unwrap()
                    .encode_to_vec()
            } else {
                StorageEntry::decode_from_slice(value)
                    .unwrap()
                    .encode_to_vec()
            };
            assert_eq!(&encoded, value, "{context}");
        }
    }
}

/// roble builds the batches that the Go database commits, byte for byte, from
/// their records, with either key encoding and the features of each release.
/// Each key decodes under the encoding and encodes back to the same bytes, and
/// each value is a message that Rust encodes to the same bytes, as are the log
/// entry that the batch applies and its value. Each batch sets the commit
/// offset to the offset of the entry, and the records of the checksum chain the
/// checksum of each batch, up to the record, to the one of the batch before.
#[test]
fn test_db_go_batches() {
    for encoder in [Encoder::Hierarchical, Encoder::Natural] {
        for features in GO_BATCH_FEATURES {
            let name = format!("{features}-{}.batches", encoder.name());
            let mut checksum = Checksum(0);
            let mut checksums = 0;
            for (line, (go_entry, go_batch)) in go_batches(&name).iter().enumerate() {
                let context = format!("{name}, line {}", line + 1);
                let entry = LogEntry::decode_from_slice(go_entry).unwrap();
                assert_eq!(&entry.encode_to_vec(), go_entry, "{context}");
                let value = LogEntryValue::decode_from_slice(&entry.value).unwrap();
                assert_eq!(value.encode_to_vec(), entry.value, "{context}");

                let mut batch = Batch::new();
                let mut commit_offsets = 0;
                let mut records = Batch::read(go_batch).unwrap();
                while let Some(record) = records.next() {
                    let record = record.unwrap();
                    let key = decode_key(encoder, record.key);
                    match (record.kind, record.value) {
                        (Kind::Set, Some(value)) if key.starts_with(NOTIFICATIONS_PREFIX) => {
                            let notifications =
                                NotificationBatch::decode_from_slice(value).unwrap();
                            assert_eq!(notifications.encode_to_vec(), value, "{context}");
                            batch.put(record.key, value).unwrap();
                        }
                        (Kind::Set, Some(value)) => {
                            let storage_entry = StorageEntry::decode_from_slice(value).unwrap();
                            assert_eq!(storage_entry.encode_to_vec(), value, "{context}");
                            if key == COMMIT_OFFSET_KEY {
                                let offset = entry.offset.to_string();
                                assert_eq!(storage_entry.value, offset.as_bytes(), "{context}");
                                commit_offsets += 1;
                            } else if key == CHECKSUM_KEY {
                                assert_eq!(records.remaining(), 0, "{context}");
                                checksum = checksum.update(batch.as_bytes());
                                let recorded = checksum.0.to_string();
                                assert_eq!(storage_entry.value, recorded.as_bytes(), "{context}");
                                checksums += 1;
                            }
                            batch.put(record.key, value).unwrap();
                        }
                        (Kind::Delete, None) => batch.delete(record.key).unwrap(),
                        (Kind::RangeDelete, Some(end)) => {
                            decode_key(encoder, end);
                            batch.delete_range(record.key, end).unwrap();
                        }
                        (kind, _) => panic!("{context}: a {} record", kind.name()),
                    }
                }
                assert_eq!(batch.as_bytes(), go_batch, "{context}");
                assert_eq!(commit_offsets, 1, "{context}");
            }
            assert_eq!(checksums > 0, features != "none", "{name}");
        }
    }
}

/// The databases that Rust writes as it applies the entries of the Go
/// databases, then records their term, hold the records that Pebble reads from
/// them, with either key encoding: the entries apply the same, through the
/// same tables. The first enables every feature, so the record of the
/// checksum, which the last entry writes, chains the bytes of every batch that
/// applied a write: they are the ones that Go commits. The term has the time
/// of Go's clock, which stays at the time of the first entry. A second run
/// closes the database and opens it again after each entry and after the
/// term: it reads back what the writes chain, the last version id, the
/// checksum and the features, and the term.
#[test]
fn test_db_golden() {
    for reopen in [false, true] {
        simulate(async |stores| {
            for (shard, encoder) in GO_DATABASES.into_iter().enumerate() {
                let open = async || {
                    Db::open(&stores.factory, NAMESPACE, shard as i64, Some(encoder))
                        .await
                        .unwrap()
                };
                let mut db = open().await;
                for (offset, (entry, flush)) in golden_entries().into_iter().enumerate() {
                    let timestamp = GOLDEN_TIMESTAMP + offset as u64;
                    let offset = offset as i64;
                    match entry {
                        GoldenEntry::Control(request) => {
                            control_at(&db, &request, offset, timestamp).await.unwrap();
                        }
                        GoldenEntry::Write(request) => {
                            write_with(&db, &request, offset, timestamp, &mut NoOpCallback)
                                .await
                                .unwrap();
                        }
                    }
                    if flush {
                        db.kv.flush().await.unwrap();
                    }
                    if reopen {
                        db.close().await.unwrap();
                        db = open().await;
                    }
                }
                let options = golden_term_options(encoder);
                db.update_term(1, &options, GOLDEN_TIMESTAMP).await.unwrap();
                if reopen {
                    db.close().await.unwrap();
                    db = open().await;
                }

                let context = format!("shard {shard}, reopen {reopen}");
                assert_eq!(db.read_term().await.unwrap(), (1, options), "{context}");
                let records = dump(&db).await;
                let go_records = go_records(shard);
                assert_eq!(records.len(), go_records.len(), "{context}");
                for ((key, value), (_, go_key, go_value)) in records.iter().zip(&go_records) {
                    let context = format!("{context}, key {}", go_key.escape_ascii());
                    assert_eq!(key, go_key, "{context}");
                    assert_eq!(value, go_value, "{context}");
                }
                db.close().await.unwrap();
            }
        });
    }
}

#[test]
fn test_new_db_fails_on_invalid_namespace() {
    simulate(async |stores| {
        let err = Db::open(&stores.factory, "../escape", 1, Some(Encoder::Natural))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("path traversal"), "{err}");
    });
}

/// The database refuses to open on an internal record that it can't read
/// back, rather than serve the shard from a wrong state, and the failed open
/// releases the store. Without the records of the splits, whose stores are
/// refused (test_db_open_refuses_split_child).
#[test]
fn test_new_db_fails_on_corrupted_internal_record() {
    let split_filter: &[u8] = b"__oxia/split-filter";
    let deferred_split_filter: &[u8] = b"__oxia/split-deferred-filter";
    let inherited_notifications: &[u8] = b"__oxia/split-notifications";
    let cases: [(&str, &[u8], Vec<u8>, &str); 12] = [
        (
            "last-version-id",
            LAST_VERSION_ID_KEY,
            vec![0xff],
            "doesn't decode",
        ),
        ("checksum", CHECKSUM_KEY, entry_of("abc"), "holds no number"),
        (
            "negative-feature",
            b"__oxia/features/-1",
            entry_of("-1"),
            "invalid feature flag key",
        ),
        (
            "unpadded-feature",
            b"__oxia/features/1",
            entry_of("1"),
            "invalid feature flag key",
        ),
        (
            "split-filter-entry",
            split_filter,
            vec![0xff],
            "doesn't decode",
        ),
        (
            "split-filter",
            split_filter,
            entry_of("{"),
            "invalid split filter",
        ),
        (
            "deferred-split-filter-entry",
            deferred_split_filter,
            vec![0xff],
            "doesn't decode",
        ),
        (
            "deferred-split-filter",
            deferred_split_filter,
            entry_of("{"),
            "invalid deferred split filter",
        ),
        (
            "inherited-notifications-entry",
            inherited_notifications,
            vec![0xff],
            "doesn't decode",
        ),
        (
            "inherited-notifications",
            inherited_notifications,
            entry_of("{"),
            "invalid inherited notifications",
        ),
        (
            "notification-key",
            b"__oxia/notifications/!",
            entry_of(""),
            "invalid notification batch key",
        ),
        (
            "trimmed-notifications",
            notifications::TRIMMED_NOTIFICATIONS_KEY,
            entry_of("abc"),
            "holds no number",
        ),
    ];
    for (name, key, value, message) in cases {
        simulate(async |stores| {
            let db = stores.open(Encoder::Natural).await;
            put_raw(&db, key, &value).await;
            db.close().await.unwrap();

            let err = Db::open(&stores.factory, NAMESPACE, 1, Some(Encoder::Natural))
                .await
                .unwrap_err();
            assert!(err.to_string().contains(message), "{name}: {err}");

            // The failed open released the store
            let kv = stores
                .factory
                .new_kv(NAMESPACE, 1, Some(Encoder::Natural))
                .await
                .unwrap();
            kv.close().await.unwrap();
        });
    }
}

#[test]
fn test_db_set_split_filter() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        assert_eq!(db.split_filter(), None);

        let filter = SplitFilter {
            min_hash: 100,
            max_hash: 200,
            parent_term: 3,
        };
        db.set_split_filter(filter, 0).await.unwrap();
        assert_eq!(db.split_filter(), Some(filter));
        db.close().await.unwrap();

        let db = stores.open(Encoder::Natural).await;
        assert_eq!(db.split_filter(), Some(filter));
        db.close().await.unwrap();
    });
}

#[test]
fn test_db_reset_checksum_keeps_feature_enabled() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        db.enable_feature(Feature::FEATURE_DB_CHECKSUM);
        write(&db, &puts(vec![put("a", "value-a")]), 0)
            .await
            .unwrap();

        db.reset_checksum();
        assert_eq!(db.checksum(), Checksum(0));
        assert!(db.features().contains(Feature::FEATURE_DB_CHECKSUM));
        db.close().await.unwrap();
    });
}

/// Opening a database releases its store when it fails to read the state of
/// the shard: the next open gets it. Go fails the scan of the feature flags,
/// and the get of the last notification, which the tracker reads: the
/// simulated filesystem fails each of the operations of an open in turn, from
/// a cache that is empty, with the last notification batch in a table that
/// only its get reads. The open of the store ignores a failure to remove the
/// files that it no longer needs: a failure after its operations fails the
/// open.
#[test]
fn test_new_db_fails_when_read_fails() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        enable_features(&db, &[Feature::FEATURE_DB_CHECKSUM], 0)
            .await
            .unwrap();
        write(&db, &puts(vec![put("a", "a")]), 1).await.unwrap();
        db.kv.flush().await.unwrap();
        put_raw(&db, &batch_key(2), b"").await;
        db.close().await.unwrap();

        let ops = stores.fs.ops();
        let factory = stores.cold_factory();
        let kv = factory.new_kv(NAMESPACE, 1, None).await.unwrap();
        let store_ops = stores.fs.ops() - ops;
        kv.close().await.unwrap();

        let mut failures = 0;
        for n in 1.. {
            let ops = stores.fs.ops();
            stores.fs.fail_at(n);
            let opened = Db::open(&stores.cold_factory(), NAMESPACE, 1, None).await;
            stores.fs.stop_failing();
            let failed = stores.fs.ops() - ops >= n;
            match opened {
                Ok(db) => {
                    assert!(!failed || n <= store_ops, "{n}: the failure is ignored");
                    db.close().await.unwrap();
                }
                Err(err) => {
                    assert!(err.to_string().contains("simulated failure"), "{n}: {err}");
                    failures += 1;
                }
            }
            // The next open gets the store, and removes the files that a
            // failure left
            let db = Db::open(&stores.cold_factory(), NAMESPACE, 1, None).await;
            db.unwrap().close().await.unwrap();
            if !failed {
                break;
            }
        }
        assert!(failures > 0);
    });
}

/// Opening the database reads the feature flags back: when a read fails, it
/// fails rather than serve the shard without the features it couldn't read,
/// which would apply the entries with those features off. Go makes the table
/// of the flags unreadable, and the simulated filesystem fails each of the
/// operations of an open in turn, from a cache that is empty.
#[test]
fn test_db_feature_flags_read_failure() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        enable_features(&db, &[Feature::FEATURE_DB_CHECKSUM], 0)
            .await
            .unwrap();
        db.kv.flush().await.unwrap();
        db.close().await.unwrap();

        for n in 1.. {
            let ops = stores.fs.ops();
            stores.fs.fail_at(n);
            let opened = Db::open(&stores.cold_factory(), NAMESPACE, 1, None).await;
            stores.fs.stop_failing();
            if let Ok(db) = opened {
                assert!(db.features().contains(Feature::FEATURE_DB_CHECKSUM), "{n}");
                db.close().await.unwrap();
            }
            if stores.fs.ops() - ops < n {
                break;
            }
        }
    });
}

#[test]
fn test_db_recover_feature_flags_rejects_malformed_keys() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        put_raw(&db, b"__oxia/features/1/extra", &entry_of("1")).await;
        db.close().await.unwrap();

        let err = Db::open(&stores.factory, NAMESPACE, 1, Some(Encoder::Natural))
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("invalid feature flag key"),
            "{err}"
        );
    });
}

#[test]
fn test_db_recover_feature_flags_rejects_unsupported_feature() {
    simulate(async |stores| {
        // A flag for a feature that this binary doesn't support, as an
        // upgraded leader would have written before this binary was rolled
        // back
        let db = stores.open(Encoder::Natural).await;
        let mut key = Vec::new();
        feature_flag_key(999, &mut key);
        put_raw(&db, &key, &entry_of("999")).await;
        db.close().await.unwrap();

        let err = Db::open(&stores.factory, NAMESPACE, 1, Some(Encoder::Natural))
            .await
            .unwrap_err();
        assert!(
            matches!(&err, DbError::UnsupportedFeatures(features)
                if *features == [EnumValue::from(999)]),
            "{err}"
        );

        // A store leaked by the failed open would still hold its lock, and
        // fail the open
        let kv = stores
            .factory
            .new_kv(NAMESPACE, 1, Some(Encoder::Natural))
            .await
            .unwrap();
        kv.close().await.unwrap();
    });
}

/// The features that a control request enables are recorded, with its
/// offset: the database opens with them. Each of the features that this
/// binary supports, where Go lists the features of its release before 0.17.
#[test]
fn test_db_enabled_feature_persistence() {
    for feature in feature::SUPPORTED {
        simulate(async |stores| {
            let db = stores.open(Encoder::Natural).await;
            assert!(!db.features().contains(feature), "{feature:?}");

            enable_features(&db, &[feature], 7).await.unwrap();
            assert!(db.features().contains(feature), "{feature:?}");
            db.close().await.unwrap();

            let db = stores.open(Encoder::Natural).await;
            assert!(db.features().contains(feature), "{feature:?}");
            assert_eq!(db.read_commit_offset().await.unwrap(), 7, "{feature:?}");
            db.close().await.unwrap();
        });
    }
}

#[test]
fn test_db_checksum_persistence() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        db.enable_feature(Feature::FEATURE_DB_CHECKSUM);
        assert_eq!(db.checksum(), Checksum(0));

        write(&db, &puts(vec![put("a", "value-a")]), 0)
            .await
            .unwrap();
        let checksum = db.checksum();
        assert_ne!(checksum, Checksum(0));
        db.close().await.unwrap();

        let db = stores.open(Encoder::Natural).await;
        assert_eq!(db.checksum(), checksum);
        db.close().await.unwrap();
    });
}

#[test]
fn test_db_checksum_updates_on_write() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        db.enable_feature(Feature::FEATURE_DB_CHECKSUM);
        let mut checksums = vec![db.checksum()];
        for i in 0..5 {
            let request = puts(vec![put(format!("key-{i}"), format!("value-{i}"))]);
            write(&db, &request, i).await.unwrap();
            checksums.push(db.checksum());
        }

        // All the checksums differ
        for (i, checksum) in checksums.iter().enumerate() {
            assert!(!checksums[i + 1..].contains(checksum), "{i}: {checksums:?}");
        }
        db.close().await.unwrap();
    });
}

/// Two databases of the shard, each in stores of its own, that apply the same
/// writes have the same checksum.
#[test]
fn test_db_checksum_deterministic() {
    let request = puts(vec![put("a", "1"), put("b", "2"), put("c", "3")]);
    let checksums = [(); 2].map(|()| {
        simulate(async |stores| {
            let db = stores.open(Encoder::Natural).await;
            db.enable_feature(Feature::FEATURE_DB_CHECKSUM);
            write(&db, &request, 0).await.unwrap();
            let checksum = db.checksum();
            db.close().await.unwrap();
            checksum
        })
    });
    assert_eq!(checksums[0], checksums[1]);
}

/// The puts and the deletions of a write check the versions they expect, and
/// see the operations before them in the write.
#[test]
fn test_db_simple() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let request = WriteRequest {
            puts: vec![
                // Succeeds: no version check
                put("a", "0"),
                // Succeeds: asserting that the key does not exist
                PutRequest {
                    expected_version_id: Some(-1),
                    ..put("b", "1")
                },
                // Fails: the version would mean that the key exists
                PutRequest {
                    expected_version_id: Some(0),
                    ..put("c", "2")
                },
                PutRequest {
                    expected_version_id: Some(0),
                    ..put("d", "3")
                },
                // Succeeds: asserting that the key does not exist
                PutRequest {
                    expected_version_id: Some(-1),
                    ..put("c", "1")
                },
            ],
            deletes: vec![
                // Fails: the key doesn't exist
                DeleteRequest {
                    expected_version_id: Some(-1),
                    ..delete("non-existing")
                },
                // Fails: the version doesn't match
                DeleteRequest {
                    expected_version_id: Some(1),
                    ..delete("c")
                },
                // Succeeds: the key was put in the write
                DeleteRequest {
                    expected_version_id: Some(2),
                    ..delete("c")
                },
                // Fails: the key was just deleted
                delete("c"),
            ],
            ..Default::default()
        };
        let response = write(&db, &request, 0).await.unwrap();
        let unexpected = Status::UNEXPECTED_VERSION_ID;
        assert_eq!(
            put_results(&response),
            [
                (Status::OK, Some((0, 0))),
                (Status::OK, Some((1, 0))),
                (unexpected, None),
                (unexpected, None),
                (Status::OK, Some((2, 0))),
            ]
        );
        assert_eq!(
            delete_statuses(&response),
            [
                Status::KEY_NOT_FOUND,
                unexpected,
                Status::OK,
                Status::KEY_NOT_FOUND
            ]
        );
        db.close().await.unwrap();
    });
}

/// The database records Go's metrics of its writes and its reads, and of the
/// notifications read, under the labels of its shard.
#[test]
fn test_db_records_its_metrics() {
    simulate(async |stores| {
        let db = Db::open(&stores.factory, "db-metrics", 1, Some(Encoder::Natural))
            .await
            .unwrap();
        let request = WriteRequest {
            puts: vec![put("a", "0"), put("b", "1")],
            deletes: vec![delete("a")],
            delete_ranges: vec![delete_range("x", "y")],
            ..Default::default()
        };
        write(&db, &request, 0).await.unwrap();
        get(&db, &get_value("b")).await.unwrap();
        list(&db, &list_range("a", "z")).await;
        range_scan(&db, &RangeScanRequest::default()).await;
        drop(db.list_prefix(b"x", b"").unwrap());
        db.get_sequence_updates(b"seq").await.unwrap();
        let mut reader = db.notifications_reader(0);
        let mut batches = NotificationBatches::default();
        assert!(
            db.read_next_notifications(&mut reader, &mut batches)
                .await
                .unwrap()
        );

        let value = |name| kv_metric(name, "db-metrics");
        for (name, expected) in [
            ("oxia_server_db_puts_count_total", 2.0),
            ("oxia_server_db_deletes_count_total", 1.0),
            ("oxia_server_db_delete_ranges_count_total", 1.0),
            ("oxia_server_db_gets_count_total", 1.0),
            ("oxia_server_db_lists_count_total", 2.0),
            ("oxia_server_db_range_scans_count_total", 1.0),
            ("oxia_server_db_get_sequence_updates_count_total", 1.0),
            ("oxia_server_db_batch_write_latency_seconds_count", 1.0),
            ("oxia_server_db_get_latency_seconds_count", 1.0),
            ("oxia_server_db_list_latency_seconds_count", 3.0),
            ("oxia_server_notifications_read_batches_count_total", 1.0),
            (
                "oxia_server_notifications_read_count_total",
                batches.notifications() as f64,
            ),
        ] {
            assert_eq!(value(name), Some(expected), "{name}");
        }
        let bytes = value("oxia_server_notifications_read_bytes_total").unwrap();
        assert!(bytes > 0.0, "{bytes}");
        db.close().await.unwrap();
    });
}

#[test]
fn test_db_same_key_mutations() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let (t0, t1) = (1000, 2000);
        let request = puts(vec![put("k1", "v0")]);
        let response = write_with(&db, &request, 0, t0, &mut NoOpCallback)
            .await
            .unwrap();
        assert_eq!(status(response.puts[0].status), Status::OK);
        let version = response.puts[0].version.as_option().unwrap();
        assert_eq!(version.version_id, 0);
        assert_eq!(
            (version.created_timestamp, version.modified_timestamp),
            (t0, t0)
        );

        let request = WriteRequest {
            puts: vec![
                // Succeeds: the version is right
                PutRequest {
                    expected_version_id: Some(0),
                    ..put("k1", "v1")
                },
                // Fails: the version is now 1
                PutRequest {
                    expected_version_id: Some(0),
                    ..put("k1", "v2")
                },
            ],
            // Fails: the version is now 1
            deletes: vec![DeleteRequest {
                expected_version_id: Some(0),
                ..delete("k1")
            }],
            ..Default::default()
        };
        let response = write_with(&db, &request, 1, t1, &mut NoOpCallback)
            .await
            .unwrap();
        assert_eq!(status(response.puts[0].status), Status::OK);
        let version = response.puts[0].version.as_option().unwrap();
        let version_id = version.version_id;
        assert_eq!(version.modifications_count, 1);
        assert_eq!(
            (version.created_timestamp, version.modified_timestamp),
            (t0, t1)
        );
        assert_eq!(
            status(response.puts[1].status),
            Status::UNEXPECTED_VERSION_ID
        );
        assert!(response.puts[1].version.is_unset());
        assert_eq!(delete_statuses(&response), [Status::UNEXPECTED_VERSION_ID]);

        // The record of v1, with its value, and without
        for request in [get_value("k1"), get_by("k1", KeyComparisonType::EQUAL)] {
            let found = get(&db, &request).await.unwrap();
            assert_eq!(status(found.status), Status::OK);
            let version = found.version.as_option().unwrap();
            assert_eq!(version.version_id, version_id);
            assert_eq!(
                (version.created_timestamp, version.modified_timestamp),
                (t0, t1)
            );
            let value = request.include_value.then(|| b"v1".to_vec());
            assert_eq!(found.value, value);
        }

        // A key that is not there
        let found = get(&db, &get_value("non-existing")).await.unwrap();
        assert_eq!(status(found.status), Status::KEY_NOT_FOUND);
        assert!(found.version.is_unset());
        assert_eq!(found.value, None);
        db.close().await.unwrap();
    });
}

#[test]
fn test_db_retried_put_in_the_same_write_is_notified_as_modified() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Hierarchical).await;
        let key = "/runs/r/notification/key-00004944";
        write(&db, &puts(vec![put(key, "v0")]), 0).await.unwrap();
        let request = WriteRequest {
            deletes: vec![delete(key)],
            ..Default::default()
        };
        let response = write(&db, &request, 1).await.unwrap();
        assert_eq!(delete_statuses(&response), [Status::OK]);

        let request = puts(vec![put(key, "v1"), put(key, "v1")]);
        let response = write(&db, &request, 2).await.unwrap();
        assert_eq!(
            put_results(&response),
            [(Status::OK, Some((1, 0))), (Status::OK, Some((2, 1)))]
        );
        let batch = notification_batch(&db, 2).await.unwrap();
        let modified = (
            key.to_string(),
            NotificationType::KEY_MODIFIED,
            Some(2),
            None,
        );
        assert_eq!(summary(&batch).3, [modified]);
        db.close().await.unwrap();
    });
}

#[test]
fn test_db_random_writes_match_a_model() {
    for (seed, encoder) in [(1, Encoder::Hierarchical), (2, Encoder::Natural)] {
        simulate(async |stores| {
            let mut random = Lcg(seed);
            let key = |index: u64| format!("/runs/r/notification/key-{index:08}");
            let mut model = std::collections::BTreeMap::<String, i64>::new();
            let mut db = stores.open(encoder).await;
            for offset in 0..3000 {
                let mut request = WriteRequest::default();
                let mut ranges = Vec::new();
                for _ in 0..=random.below(4) {
                    match random.below(10) {
                        0..=5 => request.puts.push(put(key(random.below(400)), "v")),
                        6..=8 => request.deletes.push(delete(&key(random.below(400)))),
                        _ => {
                            let start = random.below(400);
                            ranges.push((key(start), key(start + random.below(300))));
                        }
                    }
                }
                let mut expected_counts = Vec::new();
                for put in &request.puts {
                    let key = text(&put.key);
                    let count = model.get(&key).map_or(0, |count| count + 1);
                    model.insert(key, count);
                    expected_counts.push(count);
                }
                let expected_found: Vec<_> = request
                    .deletes
                    .iter()
                    .map(|delete| model.remove(&text(&delete.key)).is_some())
                    .collect();
                for (start, end) in &ranges {
                    model.retain(|key, _| key < start || key >= end);
                    request.delete_ranges.push(delete_range(start, end));
                }

                let response = write(&db, &request, offset).await.unwrap();
                let counts: Vec<_> = response
                    .puts
                    .iter()
                    .map(|put| put.version.as_option().unwrap().modifications_count)
                    .collect();
                assert_eq!(counts, expected_counts, "offset {offset}");
                let found: Vec<_> = delete_statuses(&response)
                    .into_iter()
                    .map(|status| status == Status::OK)
                    .collect();
                assert_eq!(found, expected_found, "offset {offset}");
                match random.below(50) {
                    0 => db.kv.flush().await.unwrap(),
                    1 => {
                        db.close().await.unwrap();
                        db = stores.open(encoder).await;
                    }
                    _ => {}
                }
            }
            let expected: Vec<_> = model.into_keys().collect();
            assert_eq!(list_all(&db).await, expected);
            db.close().await.unwrap();
        });
    }
}

/// Each put of a key takes the next version id, and counts one more
/// modification.
#[test]
fn test_db_version_id() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let request = puts(vec![put("a", "0"), put("a", "1"), put("a", "2")]);
        let response = write(&db, &request, 0).await.unwrap();
        assert_eq!(
            put_results(&response),
            [
                (Status::OK, Some((0, 0))),
                (Status::OK, Some((1, 1))),
                (Status::OK, Some((2, 2))),
            ]
        );
        db.close().await.unwrap();
    });
}

/// Two writes that start together apply one after the other, in the order
/// they started: the second waits while the first's commit waits on the disk,
/// and takes the version id after its own.
#[test]
fn test_db_concurrent_writes() {
    simulate_with_wal(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        stores.fs.pause_at(1);
        let (first, second) = (puts(vec![put("a", "0")]), puts(vec![put("a", "1")]));
        let results = {
            let mut first = pin!(write(&db, &first, 0));
            let mut second = pin!(write(&db, &second, 1));
            let (mut first_done, mut second_done) = (None, None);
            let mut second_waits = 0;
            poll_fn(|cx| {
                if first_done.is_none()
                    && let Poll::Ready(result) = first.as_mut().poll(cx)
                {
                    first_done = Some(result);
                }
                if second_done.is_none() {
                    match second.as_mut().poll(cx) {
                        Poll::Ready(result) => second_done = Some(result),
                        Poll::Pending => second_waits += 1,
                    }
                }
                if first_done.is_some() && second_done.is_some() {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
            .await;
            assert!(second_waits > 0, "the second write never waited");
            [first_done.unwrap().unwrap(), second_done.unwrap().unwrap()]
        };
        assert_eq!(put_results(&results[0]), [(Status::OK, Some((0, 0)))]);
        assert_eq!(put_results(&results[1]), [(Status::OK, Some((1, 1)))]);
        assert_eq!(db.read_commit_offset().await.unwrap(), 1);
        db.close().await.unwrap();
    });
}

#[test]
fn test_db_get_while_write_waits() {
    simulate_with_wal(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        write(&db, &puts(vec![put("a", "0")]), 0).await.unwrap();
        let checksum = db.checksum();
        stores.fs.pause_at(1);
        let request = puts(vec![put("a", "1")]);
        let response = {
            let mut waiting = pin!(write(&db, &request, 1));
            assert!(poll_now(waiting.as_mut()).is_pending());

            assert_eq!(value_of(&get(&db, &get_value("a")).await.unwrap()), "0");
            assert_eq!(db.read_commit_offset().await.unwrap(), 0);
            assert_eq!(db.checksum(), checksum);

            waiting.await.unwrap()
        };
        assert_eq!(put_results(&response), [(Status::OK, Some((1, 1)))]);
        assert_eq!(value_of(&get(&db, &get_value("a")).await.unwrap()), "1");
        db.close().await.unwrap();
    });
}

/// A write that fails takes no version id: the next one takes them from where
/// the last write committed left them.
#[test]
fn test_db_version_id_with_error() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let mut callback = FakeCallback::failure();
        let request = puts(vec![
            put("/version-id/success", "3"),
            put(FAILURE_KEY, "0"),
            put(FAILURE_KEY, "2"),
        ]);
        write_with(&db, &request, 0, 0, &mut callback)
            .await
            .unwrap_err();

        let request = puts(vec![put("a", "0"), put("b", "1"), put("c", "2")]);
        let response = write_with(&db, &request, 0, 0, &mut callback)
            .await
            .unwrap();
        assert_eq!(
            put_results(&response),
            [
                (Status::OK, Some((0, 0))),
                (Status::OK, Some((1, 0))),
                (Status::OK, Some((2, 0))),
            ]
        );
        db.close().await.unwrap();
    });
}

/// A put can set its version id and its modifications count. The version id
/// it sets takes none from the sequence of the others.
#[test]
fn test_db_override_version_id() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let request = puts(vec![PutRequest {
            override_version_id: Some(100),
            override_modifications_count: Some(5),
            ..put("a", "v0")
        }]);
        let response = write(&db, &request, 0).await.unwrap();
        assert_eq!(put_results(&response), [(Status::OK, Some((100, 5)))]);
        let found = get(&db, &get_value("a")).await.unwrap();
        assert_eq!(status(found.status), Status::OK);
        let version = found.version.as_option().unwrap();
        assert_eq!((version.version_id, version.modifications_count), (100, 5));
        assert_eq!(found.value.as_deref(), Some(&b"v0"[..]));

        // The next version id is the first
        let response = write(&db, &puts(vec![put("b", "v1")]), 1).await.unwrap();
        assert_eq!(put_results(&response), [(Status::OK, Some((0, 0)))]);

        // A put can expect the version id that was set, and counts one more
        // modification than the count that was set
        let request = puts(vec![PutRequest {
            expected_version_id: Some(100),
            ..put("a", "v2")
        }]);
        let response = write(&db, &request, 2).await.unwrap();
        assert_eq!(put_results(&response), [(Status::OK, Some((1, 6)))]);

        // The version id alone: a new key, with no modification
        let request = puts(vec![PutRequest {
            override_version_id: Some(200),
            ..put("c", "v3")
        }]);
        let response = write(&db, &request, 3).await.unwrap();
        assert_eq!(put_results(&response), [(Status::OK, Some((200, 0)))]);
        db.close().await.unwrap();
    });
}

/// With `FEATURE_ORDERED_WRITES`, the operations of a write apply in the
/// order of their indexes, which the client issued them in: put(k, v1),
/// delete(k), put(k, v2) expecting k not to exist, put(r/1), delete-range(r/),
/// put(r/2). Without the feature, or without the indexes, the puts apply
/// first, then the deletions, then the range deletions. The responses stay
/// grouped by kind, in the order of the requests.
#[test]
fn test_db_ordered_writes() {
    let request = |with_op_index: bool| {
        let op_index = |i| if with_op_index { i } else { 0 };
        WriteRequest {
            puts: vec![
                PutRequest {
                    op_index: op_index(0),
                    ..put("k", "v1")
                },
                PutRequest {
                    expected_version_id: Some(-1),
                    op_index: op_index(2),
                    ..put("k", "v2")
                },
                PutRequest {
                    op_index: op_index(3),
                    ..put("r/1", "r1")
                },
                PutRequest {
                    op_index: op_index(5),
                    ..put("r/2", "r2")
                },
            ],
            deletes: vec![DeleteRequest {
                op_index: op_index(1),
                ..delete("k")
            }],
            delete_ranges: vec![DeleteRangeRequest {
                op_index: op_index(4),
                ..delete_range("r/", "r/~")
            }],
            ..Default::default()
        }
    };
    let ok = Status::OK;
    let legacy = [ok, Status::UNEXPECTED_VERSION_ID, ok, ok];
    let cases = [
        ("feature disabled", false, true, legacy, vec![]),
        ("no op index", true, false, legacy, vec![]),
        (
            "ordered",
            true,
            true,
            [ok; 4],
            vec![("k", "v2"), ("r/2", "r2")],
        ),
    ];
    for (name, enabled, with_op_index, expected_statuses, values) in cases {
        simulate(async |stores| {
            let db = stores.open(Encoder::Natural).await;
            if enabled {
                db.enable_feature(Feature::FEATURE_ORDERED_WRITES);
            }
            let response = write(&db, &request(with_op_index), 0).await.unwrap();
            assert_eq!(put_statuses(&response), expected_statuses, "{name}");
            assert_eq!(delete_statuses(&response), [ok], "{name}");
            assert_eq!(delete_range_statuses(&response), [ok], "{name}");

            for key in ["k", "r/1", "r/2"] {
                let found = get(&db, &get_value(key)).await.unwrap();
                match values.iter().find(|(k, _)| *k == key) {
                    Some((_, value)) => {
                        assert_eq!(status(found.status), ok, "{name}: {key}");
                        assert_eq!(found.value.as_deref(), Some(value.as_bytes()), "{name}");
                    }
                    None => {
                        assert_eq!(status(found.status), Status::KEY_NOT_FOUND, "{name}: {key}");
                    }
                }
            }
            db.close().await.unwrap();
        });
    }
}

/// The callback validates each put before it applies: once the feature that
/// validates the names of the secondary indexes is enabled, Go's
/// `FailureCallback` fails the puts with an index name that has a "/", a
/// sequential one too, before its key is generated, and before the put that
/// the callback would fail. The other puts of the write apply.
#[test]
fn test_db_secondary_index_name_validation() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let mut callback = FakeCallback::failure();
        let legacy = PutRequest {
            secondary_indexes: vec![index("tenant/users", "email")],
            ..put("legacy", "legacy")
        };
        let response = write_with(&db, &puts(vec![legacy]), 0, 0, &mut callback)
            .await
            .unwrap();
        assert_eq!(status(response.puts[0].status), Status::OK);

        let validation = Feature::FEATURE_SECONDARY_INDEX_NAME_VALIDATION;
        enable_features(&db, &[validation], 1).await.unwrap();

        let callback_put = PutRequest {
            secondary_indexes: vec![index("tenant/users", "email")],
            ..put(FAILURE_KEY, "invalid")
        };
        let sequence_put = PutRequest {
            partition_key: Some(b"sequence".to_vec()),
            sequence_key_delta: vec![1],
            secondary_indexes: vec![index("valid", "key"), index("invalid/name", "key")],
            ..put("sequence", "invalid")
        };
        let valid_put = PutRequest {
            secondary_indexes: vec![index("tenant", "users/email")],
            ..put("valid", "valid")
        };
        let request = puts(vec![callback_put, sequence_put, valid_put]);
        let response = write_with(&db, &request, 2, 0, &mut callback)
            .await
            .unwrap();
        let invalid = Status::INVALID_ARGUMENT;
        assert_eq!(
            put_results(&response),
            [(invalid, None), (invalid, None), (Status::OK, Some((1, 0)))]
        );
        // The sequential put has no key
        assert_eq!(response.puts[1].key, None);

        for key in [FAILURE_KEY, "sequence"] {
            assert_eq!(status_of(&db, key).await, Status::KEY_NOT_FOUND, "{key}");
        }
        for key in ["legacy", "valid"] {
            assert_eq!(status_of(&db, key).await, Status::OK, "{key}");
        }
        assert_eq!(db.read_commit_offset().await.unwrap(), 2);
        db.close().await.unwrap();
    });
}

/// A write request that can't be applied is rejected: it has no effect, and
/// only its offset is recorded, so that its log entry counts as applied. The
/// database stays the same as on a replica that dropped the request without
/// recording it, as a leader that answered the client with the error does.
#[test]
fn test_db_rejected_write() {
    let setup = puts(vec![
        put("a", "a"),
        PutRequest {
            partition_key: Some(b"s".to_vec()),
            sequence_key_delta: vec![1, 1],
            ..put("s", "s")
        },
        put("t-", "t"),
    ]);
    let next = puts(vec![put("b", "b")]);
    let sequential_key = |reason| Rejection::InvalidSequentialKey(reason);
    let cases = [
        (
            "missing-sequence-deltas",
            puts(vec![PutRequest {
                partition_key: Some(b"s".to_vec()),
                sequence_key_delta: vec![1],
                ..put("s", "s")
            }]),
            sequential_key("missing sequence deltas"),
            "write rejected: invalid sequential key: missing sequence deltas",
        ),
        (
            // The last key of the prefix is "t-"
            "invalid-sequence-key",
            puts(vec![PutRequest {
                partition_key: Some(b"t".to_vec()),
                sequence_key_delta: vec![1],
                ..put("t", "t")
            }]),
            sequential_key("a key is not part of the sequence"),
            "write rejected: invalid sequential key: a key is not part of the sequence",
        ),
        (
            // Without an end, the range reaches the notification batches
            "delete-range-without-end",
            WriteRequest {
                delete_ranges: vec![delete_range("a", "")],
                ..Default::default()
            },
            Rejection::InvalidSystemRecord {
                key: b"__oxia/notifications/0000000000000000".to_vec(),
            },
            "write rejected: a write reads the notification record \
             __oxia/notifications/0000000000000000 as a record",
        ),
    ];
    for (name, rejected, cause, message) in cases {
        simulate(async |stores| {
            let open = async |namespace| {
                let db = Db::open(&stores.factory, namespace, 1, Some(Encoder::Natural))
                    .await
                    .unwrap();
                db.enable_feature(Feature::FEATURE_DB_CHECKSUM);
                db
            };
            let mut rejecting = open("rejecting").await;
            let mut dropping = open("dropping").await;
            for db in [&mut rejecting, &mut dropping] {
                write_with(db, &setup, 0, 100, &mut NoOpCallback)
                    .await
                    .unwrap();
            }
            let checksum = rejecting.checksum();

            let err = write_with(&rejecting, &rejected, 1, 101, &mut NoOpCallback)
                .await
                .unwrap_err();
            assert!(
                matches!(&err, DbError::WriteRejected(found) if *found == cause),
                "{name}: {err}"
            );
            assert_eq!(err.to_string(), message, "{name}");
            assert_eq!(rejecting.read_commit_offset().await.unwrap(), 1, "{name}");
            assert_eq!(rejecting.checksum(), checksum, "{name}");

            for db in [&mut rejecting, &mut dropping] {
                write_with(db, &next, 2, 102, &mut NoOpCallback)
                    .await
                    .unwrap();
            }
            assert_eq!(dropping.checksum(), rejecting.checksum(), "{name}");
            assert_eq!(dump(&dropping).await, dump(&rejecting).await, "{name}");
            rejecting.close().await.unwrap();
            dropping.close().await.unwrap();
        });
    }
}

/// A failure that the request doesn't cause leaves the request to be retried,
/// with nothing recorded: a failure of the store, or of the callback, or a
/// value that fails to decode without being a notification batch, i.e. a
/// damaged one.
#[test]
fn test_db_failed_write_is_not_rejected() {
    let failing = FakeCallback {
        on_put: |key| Err(injected_failure(key)),
        ..Default::default()
    };
    // The key of the record that fails, or that the callback fails on
    let cases = [
        ("storage-failure", puts(vec![put("b", "b")]), failing, "b"),
        (
            "put-over-damaged-value",
            puts(vec![put("x", "x")]),
            FakeCallback::default(),
            "x",
        ),
        // Not in the Go test: a deletion reads the record as a put does
        (
            "delete-over-damaged-value",
            WriteRequest {
                deletes: vec![delete("x")],
                ..Default::default()
            },
            FakeCallback::default(),
            "x",
        ),
        (
            "delete-range-over-damaged-value",
            WriteRequest {
                delete_ranges: vec![delete_range("a", "z")],
                ..Default::default()
            },
            FakeCallback::default(),
            "x",
        ),
    ];
    for (name, request, mut callback, failed_key) in cases {
        simulate(async |stores| {
            let db = stores.open(Encoder::Natural).await;
            write(&db, &puts(vec![put("a", "a")]), 0).await.unwrap();
            // A value that is not a storage entry, at a regular key, which Go
            // writes too
            put_raw(&db, b"x", &[0x08, 0x01]).await;

            let err = write_with(&db, &request, 1, 0, &mut callback)
                .await
                .unwrap_err();
            assert!(
                matches!(&err, DbError::CorruptedRecord { key, .. }
                    if key == failed_key.as_bytes()),
                "{name}: {err}"
            );
            assert_eq!(db.read_commit_offset().await.unwrap(), 0, "{name}");
            db.close().await.unwrap();
        });
    }
}

/// A sequential put generates its key: its prefix, the put's key, then each
/// value of the last key of the sequence plus the put's delta for it. A put
/// without a partition key, or whose first delta is zero, or with fewer deltas
/// than the values of the sequence, rejects the write, and one that expects a
/// version fails. A plain key below the sequence that only starts with the
/// prefix, e.g. "b+xxxx", has no value.
#[test]
fn test_db_sequential_keys() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let invalid = |reason| Err(Rejection::InvalidSequentialKey(reason));
        let no_partition = PutRequest {
            partition_key: None,
            ..sequential("a", &[3])
        };
        let key = sequential_key(&db, no_partition, 0).await;
        assert_eq!(key, invalid("missing partition key"));
        let key = sequential_key(&db, sequential("a", &[0]), 0).await;
        assert_eq!(key, invalid("the first delta must be above zero"));

        let request = puts(vec![PutRequest {
            expected_version_id: Some(1),
            ..sequential("a", &[5])
        }]);
        let response = write(&db, &request, 0).await.unwrap();
        assert_eq!(
            put_results(&response),
            [(Status::UNEXPECTED_VERSION_ID, None)]
        );

        let cases: [(&[u64], &[u64]); 3] = [(&[5], &[5]), (&[3], &[8]), (&[6, 9], &[14, 9])];
        for (deltas, values) in cases {
            let key = sequential_key(&db, sequential("a", deltas), 0).await;
            assert_eq!(key, Ok(seq_key("a", values)), "{deltas:?}");
        }
        let key = sequential_key(&db, sequential("a", &[2]), 0).await;
        assert_eq!(key, invalid("missing sequence deltas"));

        for (prefix, plain) in [("b", "b+xxxx"), ("c", "c+.....")] {
            let plain = PutRequest {
                partition_key: Some(b"x".to_vec()),
                ..put(plain, "0")
            };
            write(&db, &puts(vec![plain]), 0).await.unwrap();
            let key = sequential_key(&db, sequential(prefix, &[2]), 0).await;
            assert_eq!(key, Ok(seq_key(prefix, &[2])));
        }

        let key = sequential_key(&db, sequential("a", &[6, 9, 15]), 0).await;
        assert_eq!(key, Ok(seq_key("a", &[20, 18, 15])));
        db.close().await.unwrap();
    });
}

/// A sequential key is the last key of the sequence plus the delta. When
/// reading the last key fails, the put fails: taking the sequence for empty
/// would restart it, and overwrite its first keys. Go makes the table of the
/// sequence unreadable; the simulated filesystem fails each of the operations
/// of the write in turn, from a cache that is empty.
#[test]
fn test_db_sequential_keys_read_failure() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        // The keys of the sequence, in a table of their own
        for value in [1, 2] {
            put_raw(&db, seq_key("a", &[value]).as_bytes(), &entry_of("x")).await;
        }
        db.kv.flush().await.unwrap();
        flush_notification_batch(&db).await;
        db.close().await.unwrap();

        let request = puts(vec![sequential("a", &[1])]);
        let (mut next, mut failures) = (3, 0);
        for n in 1.. {
            let db = Db::open(&stores.cold_factory(), NAMESPACE, 1, None)
                .await
                .unwrap();
            let ops = stores.fs.ops();
            stores.fs.fail_at(n);
            let written = write(&db, &request, 0).await;
            stores.fs.stop_failing();
            let failed = stores.fs.ops() - ops >= n;
            match written {
                Ok(response) => {
                    let key = text(response.puts[0].key.as_deref().unwrap());
                    assert_eq!(key, seq_key("a", &[next]), "{n}");
                    next += 1;
                }
                Err(err) => {
                    assert!(err.to_string().contains("simulated failure"), "{n}: {err}");
                    failures += 1;
                }
            }
            db.close().await.unwrap();
            if !failed {
                break;
            }
        }
        assert!(failures > 0);
    });
}

/// A delta that takes a value of the sequence to the max, or past it, rejects
/// the write: past the max, the value would wrap, and the key would sort below
/// the last one; at the max, the next put wouldn't find the key, since the
/// last key is looked up below the max. The rejected puts leave the sequence
/// as it was.
#[test]
fn test_db_sequential_keys_overflow() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let overflows = Err(Rejection::InvalidSequentialKey("the sequence overflows"));
        let max = u64::MAX;
        let key = async |prefix: &str, deltas: &[u64]| {
            sequential_key(&db, sequential(prefix, deltas), 0).await
        };
        assert_eq!(key("a", &[max]).await, overflows);

        assert_eq!(key("b", &[5]).await, Ok(seq_key("b", &[5])));
        assert_eq!(key("b", &[max]).await, overflows);
        assert_eq!(key("b", &[max - 5]).await, overflows);
        assert_eq!(key("b", &[3]).await, Ok(seq_key("b", &[8])));

        // At a value after the first too
        assert_eq!(key("c", &[2, 4]).await, Ok(seq_key("c", &[2, 4])));
        assert_eq!(key("c", &[1, max]).await, overflows);
        assert_eq!(key("c", &[1, max - 4]).await, overflows);
        db.close().await.unwrap();
    });
}

/// A plain key made of the prefix of an empty sequence, then a byte that sorts
/// before "-", is the last key below the sequence. Without
/// `FEATURE_SEQUENCE_LAST_KEY_SEPARATOR`, the puts continue the sequence from
/// it, like the versions that take it as the last key, so that the replicas
/// generate the same keys: "users" can't continue from "users+eu-west", and
/// its write is rejected. With it, the sequences start from zero.
#[test]
fn test_db_sequence_tail_shared_prefix() {
    let cases: [(bool, [&str; 3]); 2] = [
        (
            false,
            [
                "orders-00000000000000002026",
                "orders-00000000000000002027",
                "",
            ],
        ),
        (
            true,
            [
                "orders-00000000000000000001",
                "orders-00000000000000000002",
                "users-00000000000000000001",
            ],
        ),
    ];
    for encoder in [Encoder::Natural, Encoder::Hierarchical] {
        for (enabled, expected) in cases {
            simulate(async |stores| {
                let db = stores.open(encoder).await;
                if enabled {
                    db.enable_feature(Feature::FEATURE_SEQUENCE_LAST_KEY_SEPARATOR);
                }
                let plain = puts(vec![
                    put("orders+archive-2025", ""),
                    put("users+eu-west", ""),
                ]);
                write(&db, &plain, 0).await.unwrap();
                let mut keys = Vec::new();
                for prefix in ["orders", "orders", "users"] {
                    let key = sequential_key(&db, sequential(prefix, &[1]), 0).await;
                    keys.push(key_or_empty(key));
                }
                assert_eq!(keys, expected, "{encoder:?}, enabled: {enabled}");
                db.close().await.unwrap();
            });
        }
    }
}

/// The last key below the sequence, "seq-05", has the prefix and the dash of
/// the sequence, but a value of 2 digits. Without
/// `FEATURE_SEQUENCE_LAST_KEY_SEPARATOR`, the puts read its value, as Go's
/// `Sscanf` reads it, and generate the same key: the second overwrites the
/// first. With it, their writes are rejected.
#[test]
fn test_db_sequential_keys_tail_not_of_the_sequence() {
    let cases: [(bool, [&str; 2]); 2] = [(false, ["seq-00000000000000000006"; 2]), (true, [""; 2])];
    for encoder in [Encoder::Natural, Encoder::Hierarchical] {
        for (enabled, expected) in cases {
            simulate(async |stores| {
                let db = stores.open(encoder).await;
                if enabled {
                    db.enable_feature(Feature::FEATURE_SEQUENCE_LAST_KEY_SEPARATOR);
                }
                write(&db, &puts(vec![put("seq-05", "")]), 0).await.unwrap();
                let mut keys = Vec::new();
                for offset in 1..=2 {
                    let key = sequential_key(&db, sequential("seq", &[1]), offset).await;
                    keys.push(key_or_empty(key));
                }
                assert_eq!(keys, expected, "{encoder:?}, enabled: {enabled}");
                db.close().await.unwrap();
            });
        }
    }
}

/// A sequential put that can't generate its key rejects the whole write, and
/// with `FEATURE_SEQUENCE_KEY_VALIDATION` it fails alone, with
/// INVALID_ARGUMENT and no key, while the rest of the write applies. Either
/// way, the waiters of the sequence get no key.
#[test]
fn test_db_sequence_key_validation() {
    let no_partition = PutRequest {
        partition_key: None,
        ..sequential("a", &[1])
    };
    let cases = [
        (
            "missing partition key",
            no_partition,
            "missing partition key",
        ),
        (
            "first delta is zero",
            sequential("a", &[0]),
            "the first delta must be above zero",
        ),
        (
            "overflow",
            sequential("max", &[2]),
            "the sequence overflows",
        ),
        (
            "not a sequence key",
            sequential("plain", &[1]),
            "a key is not part of the sequence",
        ),
    ];
    for (name, sequential_put, reason) in cases {
        simulate(async |stores| {
            let db = stores.open(Encoder::Natural).await;
            // A sequence close to the max, and a key with the prefix of a
            // sequence that is not part of it
            let setup = puts(vec![sequential("max", &[u64::MAX - 1]), put("plain-", "")]);
            write(&db, &setup, 0).await.unwrap();
            let mut keys = list_all(&db).await;
            let mut waiter = db.get_sequence_updates(&sequential_put.key).await.unwrap();
            // Drop the last key of the sequence
            let _ = receive_now(&mut waiter);

            let request = puts(vec![sequential_put, put("valid", "0")]);
            let err = write(&db, &request, 1).await.unwrap_err();
            let rejection = Rejection::InvalidSequentialKey(reason);
            assert!(
                matches!(&err, DbError::WriteRejected(found) if *found == rejection),
                "{name}: {err}"
            );
            assert_eq!(list_all(&db).await, keys, "{name}");

            db.enable_feature(Feature::FEATURE_SEQUENCE_KEY_VALIDATION);
            let response = write(&db, &request, 2).await.unwrap();
            let statuses = put_statuses(&response);
            assert_eq!(statuses, [Status::INVALID_ARGUMENT, Status::OK], "{name}");
            assert_eq!(response.puts[0].key, None, "{name}");
            assert_eq!(db.read_commit_offset().await.unwrap(), 2, "{name}");
            keys.push("valid".into());
            assert_eq!(list_all(&db).await, keys, "{name}");
            assert_eq!(receive_now(&mut waiter), Poll::Pending, "{name}");
            db.close().await.unwrap();
        });
    }
}

/// With `FEATURE_SEQUENCE_KEY_VALIDATION`, a value of the sequence without a
/// delta in the put keeps its value. Without it, the write is rejected.
#[test]
fn test_db_sequence_key_missing_deltas() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let key = sequential_key(&db, sequential("a", &[1, 2, 3]), 0).await;
        assert_eq!(key, Ok(seq_key("a", &[1, 2, 3])));
        let key = sequential_key(&db, sequential("a", &[1]), 1).await;
        assert_eq!(
            key,
            Err(Rejection::InvalidSequentialKey("missing sequence deltas"))
        );

        db.enable_feature(Feature::FEATURE_SEQUENCE_KEY_VALIDATION);
        let key = sequential_key(&db, sequential("a", &[1]), 2).await;
        assert_eq!(key, Ok(seq_key("a", &[2, 2, 3])));
        let key = sequential_key(&db, sequential("a", &[5, 1]), 3).await;
        assert_eq!(key, Ok(seq_key("a", &[7, 3, 3])));
        db.close().await.unwrap();
    });
}

/// A waiter of a sequence gets the key of each write that commits one: of a
/// write with several, the last, since each sequential put continues from the
/// one before it, in the batch. A new waiter gets the last key of the
/// sequence.
#[test]
fn test_db_sequential_keys_notification() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let mut waiter = db.get_sequence_updates(b"a").await.unwrap();
        assert_eq!(receive_now(&mut waiter), Poll::Pending);

        let key = sequential_key(&db, sequential("a", &[3]), 0).await;
        assert_eq!(key, Ok(seq_key("a", &[3])));
        assert_eq!(receive_now(&mut waiter), received(seq_key("a", &[3])));

        let request = puts(vec![sequential("a", &[5]), sequential("a", &[10])]);
        let response = write(&db, &request, 0).await.unwrap();
        let keys: Vec<_> = response
            .puts
            .iter()
            .map(|put| text(put.key.as_deref().unwrap()))
            .collect();
        assert_eq!(keys, [seq_key("a", &[8]), seq_key("a", &[18])]);
        assert_eq!(receive_now(&mut waiter), received(seq_key("a", &[18])));
        assert_eq!(receive_now(&mut waiter), Poll::Pending);
        drop(waiter);

        let mut waiter = db.get_sequence_updates(b"a").await.unwrap();
        assert_eq!(receive_now(&mut waiter), received(seq_key("a", &[18])));
        db.close().await.unwrap();
        // Closing the database ends its waiters
        assert_eq!(receive_now(&mut waiter), Poll::Ready(None));
    });
}

/// The waiters of a sequence only get the keys that its sequential puts
/// commit: neither a rejected sequential put nor a write rejected after its
/// sequential put gives them a key, nor does the next write, which commits a
/// put of the key of the sequence that is not sequential.
#[test]
fn test_db_sequential_keys_notification_rejected_write() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let mut waiter = db.get_sequence_updates(b"a").await.unwrap();
        let key = sequential_key(&db, sequential("a", &[1, 1]), 0).await;
        assert_eq!(key, Ok(seq_key("a", &[1, 1])));
        assert_eq!(receive_now(&mut waiter), received(seq_key("a", &[1, 1])));

        let no_partition = PutRequest {
            partition_key: None,
            ..sequential("b", &[1])
        };
        let requests = [
            // Fewer deltas than the values of the sequence
            puts(vec![sequential("a", &[1])]),
            puts(vec![sequential("a", &[1, 1]), no_partition]),
        ];
        for (offset, request) in (1..).zip(&requests) {
            let err = write(&db, request, offset).await.unwrap_err();
            assert!(matches!(err, DbError::WriteRejected(_)), "{offset}: {err}");
            assert_eq!(list_all(&db).await, [seq_key("a", &[1, 1])], "{offset}");
            assert_eq!(receive_now(&mut waiter), Poll::Pending, "{offset}");
        }
        write(&db, &puts(vec![put("a", "")]), 3).await.unwrap();
        assert_eq!(receive_now(&mut waiter), Poll::Pending);
        db.close().await.unwrap();
    });
}

/// The waiters of a sequence get the key of a write only once it commits:
/// none from a write that fails, whichever of its operations fails. Not in the
/// Go tests.
#[test]
fn test_db_sequential_keys_notification_failed_write() {
    let request = puts(vec![sequential("a", &[1])]);
    let mut failures = 0;
    for n in 1.. {
        let (failed, errored) = simulate_with_wal(async |stores| {
            let db = stores.open(Encoder::Natural).await;
            let mut waiter = db.get_sequence_updates(b"a").await.unwrap();
            let ops = stores.fs.ops();
            stores.fs.fail_at(n);
            let written = write(&db, &request, 0).await;
            stores.fs.stop_failing();
            let failed = stores.fs.ops() - ops >= n;
            let errored = written.is_err();
            match written {
                Ok(_) => {
                    let key = seq_key("a", &[1]);
                    assert_eq!(receive_now(&mut waiter), received(key), "{n}");
                }
                Err(err) => {
                    assert!(err.to_string().contains("simulated failure"), "{n}: {err}");
                    assert_eq!(receive_now(&mut waiter), Poll::Pending, "{n}");
                }
            }
            db.close().await.unwrap();
            (failed, errored)
        });
        failures += usize::from(errored);
        if !failed {
            break;
        }
    }
    assert!(failures > 0);
}

/// A waiter starts from the highest key of its sequence, which takes values up
/// to the max of a u64: past the max of an i64 too.
#[test]
fn test_db_get_sequence_updates_above_max_int64() {
    for encoder in [Encoder::Natural, Encoder::Hierarchical] {
        simulate(async |stores| {
            let db = stores.open(encoder).await;
            for delta in [5, 1 << 63] {
                write(&db, &puts(vec![sequential("a", &[delta])]), 0)
                    .await
                    .unwrap();
            }
            let mut waiter = db.get_sequence_updates(b"a").await.unwrap();
            let last = seq_key("a", &[5 + (1 << 63)]);
            assert_eq!(receive_now(&mut waiter), received(last), "{encoder:?}");
            db.close().await.unwrap();
        });
    }
}

/// A waiter starts from the last key of its sequence: when reading it fails,
/// the request fails, and leaves no waiter behind. Go makes the table of the
/// sequence unreadable, or fails the scan; the simulated filesystem fails each
/// of the operations of the read in turn, from a cache that is empty.
#[test]
fn test_db_get_sequence_updates_read_failure() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        // The keys of the sequence, in a table of their own
        for value in [1, 2] {
            put_raw(&db, seq_key("a", &[value]).as_bytes(), &entry_of("x")).await;
        }
        db.kv.flush().await.unwrap();
        flush_notification_batch(&db).await;
        db.close().await.unwrap();

        let mut failures = 0;
        for n in 1.. {
            let db = Db::open(&stores.cold_factory(), NAMESPACE, 1, None)
                .await
                .unwrap();
            let ops = stores.fs.ops();
            stores.fs.fail_at(n);
            let waiter = db.get_sequence_updates(b"a").await;
            stores.fs.stop_failing();
            let failed = stores.fs.ops() - ops >= n;
            match waiter {
                Ok(mut waiter) => {
                    let last = seq_key("a", &[2]);
                    assert_eq!(receive_now(&mut waiter), received(last), "{n}");
                }
                Err(err) => {
                    assert!(err.to_string().contains("simulated failure"), "{n}: {err}");
                    assert!(sequences(&db.sequence_waiters).is_empty(), "{n}");
                    failures += 1;
                }
            }
            db.close().await.unwrap();
            if !failed {
                break;
            }
        }
        assert!(failures > 0);
    });
}

/// Each range deletion of a write deletes the keys from its start up to its
/// end, with the operations before it applied.
#[test]
fn test_db_delete_range() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let request = puts(["a", "b", "c", "d", "e"].map(|key| put(key, key)).to_vec());
        write(&db, &request, INVALID_OFFSET).await.unwrap();

        let request = WriteRequest {
            delete_ranges: vec![delete_range("b", "c"), delete_range("b", "e")],
            ..Default::default()
        };
        let response = write(&db, &request, INVALID_OFFSET).await.unwrap();
        assert_eq!(delete_range_statuses(&response), [Status::OK; 2]);
        assert_eq!(list(&db, &list_range("a", "z")).await, ["a", "e"]);
        db.close().await.unwrap();
    });
}

/// A range deletion that fails while it scans a table leaves the database to
/// close. Go flushes with an update of the term, which is not ported yet: the
/// test flushes the store.
#[test]
fn test_db_delete_range_error_closes_iterator() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        write(&db, &puts(vec![put("a", "a"), put("b", "b")]), 0)
            .await
            .unwrap();
        db.kv.flush().await.unwrap();

        // Without an end, the range reaches the internal keys, and the
        // notification batch is not a storage entry
        let request = WriteRequest {
            delete_ranges: vec![delete_range("a", "")],
            ..Default::default()
        };
        let err = write(&db, &request, 1).await.unwrap_err();
        let rejection = Rejection::InvalidSystemRecord { key: batch_key(0) };
        assert!(
            matches!(&err, DbError::WriteRejected(found) if *found == rejection),
            "{err}"
        );
        db.close().await.unwrap();
    });
}

/// A range deletion whose start sorts after its end deletes nothing.
#[test]
fn test_db_delete_range_inverted_range() {
    let cases = [
        ("natural", Encoder::Natural, "c", "a"),
        ("hierarchical", Encoder::Hierarchical, "c", "a"),
        // The empty key sorts first with the hierarchical encoding
        ("hierarchical empty end", Encoder::Hierarchical, "b", ""),
    ];
    for (name, encoder, start, end) in cases {
        simulate(async |stores| {
            let db = stores.open(encoder).await;
            let request = puts(vec![put("a", ""), put("b", ""), put("c", "")]);
            write(&db, &request, 0).await.unwrap();

            let request = WriteRequest {
                delete_ranges: vec![delete_range(start, end)],
                ..Default::default()
            };
            let response = write(&db, &request, 1).await.unwrap();
            assert_eq!(delete_range_statuses(&response), [Status::OK], "{name}");
            assert_eq!(list_all(&db).await, ["a", "b", "c"], "{name}");
            db.close().await.unwrap();
        });
    }
}

/// A callback that fails on a key of a range deletion fails the write, which
/// deletes nothing.
#[test]
fn test_db_process_write_fails_when_delete_range_callback_fails() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        write(&db, &puts(vec![put(FAILURE_KEY, "v")]), 0)
            .await
            .unwrap();

        let request = WriteRequest {
            delete_ranges: vec![delete_range("a", "z")],
            ..Default::default()
        };
        let err = write_with(&db, &request, 1, 0, &mut FakeCallback::failure())
            .await
            .unwrap_err();
        let failed =
            matches!(&err, DbError::CorruptedRecord { key, .. } if key == FAILURE_KEY.as_bytes());
        assert!(failed, "{err}");
        assert_eq!(status_of(&db, FAILURE_KEY).await, Status::OK);
        db.close().await.unwrap();
    });
}

/// A put that the callback fails with a status, as the sessions fail the put
/// of a session that doesn't exist, gets the status, writes nothing and takes
/// no version id. The rest of the write applies. Not in the Go tests.
#[test]
fn test_db_process_write_put_fails_with_callback_status() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let mut callback = FakeCallback {
            on_put: |key| match key {
                b"a" => Ok(Status::SESSION_DOES_NOT_EXIST),
                _ => Ok(Status::OK),
            },
            ..Default::default()
        };
        let request = puts(vec![put("a", "0"), put("b", "1")]);
        let response = write_with(&db, &request, 0, 0, &mut callback)
            .await
            .unwrap();
        assert_eq!(
            put_results(&response),
            [
                (Status::SESSION_DOES_NOT_EXIST, None),
                (Status::OK, Some((0, 0))),
            ]
        );
        assert_eq!(status_of(&db, "a").await, Status::KEY_NOT_FOUND);
        db.close().await.unwrap();
    });
}

/// A range deletion without an end covers the keys after its start, up to the
/// internal keys, which it doesn't delete. Without
/// `FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS`, it reaches the internal keys
/// with the natural encoding, and its write is rejected at the first
/// notification batch; with the hierarchical one, its end is the smallest
/// key, and it deletes nothing. Up to [`DELETE_RANGE_THRESHOLD`] keys, the
/// range is deleted key by key, and with a range deletion past it.
#[test]
fn test_db_delete_range_without_end() {
    for encoder in [Encoder::Natural, Encoder::Hierarchical] {
        for count in [2, DELETE_RANGE_THRESHOLD + 1] {
            for enabled in [false, true] {
                simulate(async |stores| {
                    let name = format!("{encoder:?}, keys: {count}, enabled: {enabled}");
                    let db = stores.open(encoder).await;
                    let options = TermOptions {
                        notifications_enabled: true,
                        ..TermOptions::default()
                    };
                    db.update_term(1, &options, 0).await.unwrap();
                    if enabled {
                        db.enable_feature(Feature::FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS);
                    }
                    // A key before the range, and the keys in it, up to a key
                    // with a "/", which the hierarchical encoding places after
                    // them
                    let mut keys = vec!["a".to_string()];
                    keys.extend((0..count).map(|i| format!("b{i:04}")));
                    keys.push("c/d".into());
                    let request = puts(keys.iter().map(|key| put(key, "v")).collect());
                    write(&db, &request, 0).await.unwrap();

                    let request = WriteRequest {
                        delete_ranges: vec![delete_range("b", "")],
                        ..Default::default()
                    };
                    let written = write(&db, &request, 1).await;
                    match (enabled, encoder) {
                        (false, Encoder::Natural) => {
                            let err = written.unwrap_err();
                            let rejection = Rejection::InvalidSystemRecord { key: batch_key(0) };
                            let rejected = matches!(&err, DbError::WriteRejected(found)
                                if *found == rejection);
                            assert!(rejected, "{name}: {err}");
                        }
                        _ => {
                            let statuses = delete_range_statuses(&written.unwrap());
                            assert_eq!(statuses, [Status::OK], "{name}");
                        }
                    }
                    for key in &keys {
                        let kept = !enabled || key == "a";
                        let expected = if kept {
                            Status::OK
                        } else {
                            Status::KEY_NOT_FOUND
                        };
                        assert_eq!(status_of(&db, key).await, expected, "{name}: {key}");
                    }
                    // The internal keys are left: the term, the notification
                    // batches, and the commit offset, at the range deletion
                    assert_eq!(db.read_term().await.unwrap().0, 1, "{name}");
                    assert_eq!(first_notification(&db).await, 0, "{name}");
                    assert_eq!(db.read_commit_offset().await.unwrap(), 1, "{name}");
                    db.close().await.unwrap();
                });
            }
        }
    }
}

/// A range deletion without an end over more than [`DELETE_RANGE_THRESHOLD`]
/// keys, with the natural encoding, without
/// `FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS`, and without notifications: its
/// scan reads the internal keys, which decode, and Go records the range
/// deletion from its start up to the empty key, which deletes nothing. roble
/// refuses a range deletion whose end sorts before its start
/// (`docs/rust/2-architecture.md` §5): the write fails, where Go applies it.
#[test]
fn test_db_delete_range_without_end_past_threshold() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        db.enable_notifications(false);
        let keys = (0..=DELETE_RANGE_THRESHOLD).map(|i| put(format!("b{i:04}"), "v"));
        write(&db, &puts(keys.collect()), 0).await.unwrap();

        let request = WriteRequest {
            delete_ranges: vec![delete_range("b", "")],
            ..Default::default()
        };
        let err = write(&db, &request, 1).await.unwrap_err();
        let refused =
            matches!(err, DbError::Store(_)) && err.to_string().contains("is not below its end");
        assert!(refused, "{err}");
        assert!(std::error::Error::source(&err).is_some());
        assert_eq!(db.read_commit_offset().await.unwrap(), 0);
        db.close().await.unwrap();
    });
}

/// Each write records the notifications of its keys in a batch of its own,
/// at its offset, with the shard and the time of the write, and for each key
/// its last notification, with the version id of its put.
#[test]
fn test_db_notifications() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let created = NotificationType::KEY_CREATED;
        let modified = NotificationType::KEY_MODIFIED;
        let version =
            |response: &WriteResponse, i: usize| Some(response.puts[i].version.version_id);
        let summaries = async |db: &Db<SimFs>, start| {
            let mut reader = db.notifications_reader(start);
            let batches = read_notifications(db, &mut reader).await.unwrap();
            batches.unwrap().iter().map(summary).collect::<Vec<_>>()
        };

        let t0 = 1000;
        write_with(&db, &puts(vec![put("a", "0")]), 0, t0, &mut NoOpCallback)
            .await
            .unwrap();
        let expected = [(1, 0, t0, vec![("a".into(), created, Some(0), None)])];
        assert_eq!(summaries(&db, 0).await, expected);

        let (t1, t2) = (1001, 1002);
        let request = puts(vec![put("a", "1")]);
        let w1 = write_with(&db, &request, 1, t1, &mut NoOpCallback)
            .await
            .unwrap();
        let request = puts(vec![put("b", "0")]);
        let w2 = write_with(&db, &request, 2, t2, &mut NoOpCallback)
            .await
            .unwrap();
        let expected = [
            (
                1,
                1,
                t1,
                vec![("a".into(), modified, version(&w1, 0), None)],
            ),
            (1, 2, t2, vec![("b".into(), created, version(&w2, 0), None)]),
        ];
        assert_eq!(summaries(&db, 1).await, expected);

        // The operations of a write, in one batch
        let t3 = 1003;
        let request = WriteRequest {
            puts: vec![put("c", "0"), put("d", "0")],
            deletes: vec![delete("a")],
            ..Default::default()
        };
        let w3 = write_with(&db, &request, 3, t3, &mut NoOpCallback)
            .await
            .unwrap();
        let notifications = vec![
            ("a".into(), NotificationType::KEY_DELETED, None, None),
            ("c".into(), created, version(&w3, 0), None),
            ("d".into(), created, version(&w3, 1), None),
        ];
        assert_eq!(summaries(&db, 3).await, [(1, 3, t3, notifications)]);

        // The puts of a key in a write notify it once
        let t4 = 1004;
        let request = puts(vec![put("x1", "0"), put("x1", "1")]);
        let w4 = write_with(&db, &request, 4, t4, &mut NoOpCallback)
            .await
            .unwrap();
        let expected = [(
            1,
            4,
            t4,
            vec![("x1".into(), modified, version(&w4, 1), None)],
        )];
        assert_eq!(summaries(&db, 4).await, expected);
        db.close().await.unwrap();
    });
}

/// With the notifications disabled, a write records no batch, and a reader
/// fails.
#[test]
fn test_db_notifications_disabled() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        db.enable_notifications(false);
        write(&db, &puts(vec![put("a", "0")]), 0).await.unwrap();
        assert!(notification_batch(&db, 0).await.is_none());
        let mut reader = db.notifications_reader(0);
        let err = read_notifications(&db, &mut reader).await.unwrap_err();
        assert!(matches!(err, DbError::NotificationsDisabled), "{err}");
        assert_eq!(err.to_string(), "notifications disabled");
        db.close().await.unwrap();
    });
}

/// A wait ends when it is dropped, as Go's when its context is cancelled: the
/// reader waits again, and reads the batches once they are committed.
#[test]
fn test_db_notifications_cancel_wait() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        write(&db, &puts(vec![put("a", "0")]), 0).await.unwrap();
        let mut reader = db.notifications_reader(5);
        assert!(poll_now(reader.wait()).is_pending());
        assert!(poll_now(reader.wait()).is_pending());

        for offset in 1..=5 {
            write_notification(&db, offset).await;
        }
        let batches = read_notifications(&db, &mut reader).await.unwrap();
        assert_eq!(batches.as_deref().map(offsets), Some(vec![5]));
        db.close().await.unwrap();
    });
}

/// A commit wakes the reader that found its batch missing, as Go's wakes one
/// between the check and the wait: the check and the wait of a reader are
/// one poll, which a commit can't come between.
#[test]
fn test_db_notifications_commit_before_waiter_parks() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        write(&db, &puts(vec![put("a", "0")]), 0).await.unwrap();
        let mut reader = db.notifications_reader(1);
        let wakes = Arc::new(WakeCounter::default());
        let waker = Waker::from(Arc::clone(&wakes));
        let mut cx = Context::from_waker(&waker);
        {
            let mut wait = pin!(reader.wait());
            assert!(wait.as_mut().poll(&mut cx).is_pending());
            write(&db, &puts(vec![put("b", "0")]), 1).await.unwrap();
            assert_eq!(wakes.count(), 1);
            assert!(matches!(wait.poll(&mut cx), Poll::Ready(Ok(()))));
        }
        let batches = read_notifications(&db, &mut reader).await.unwrap();
        assert_eq!(batches.as_deref().map(offsets), Some(vec![1]));
        db.close().await.unwrap();
    });
}

/// Closing the database wakes the reader that waits, which fails, as Go's
/// close wakes one between the check and the wait. A reader whose batch is
/// committed fails too, once the database is closed.
#[test]
fn test_db_notifications_close_before_waiter_parks() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        write(&db, &puts(vec![put("a", "0")]), 0).await.unwrap();
        let mut waiting = db.notifications_reader(1);
        let mut committed = db.notifications_reader(0);
        let wakes = Arc::new(WakeCounter::default());
        let waker = Waker::from(Arc::clone(&wakes));
        let mut cx = Context::from_waker(&waker);
        let mut wait = pin!(waiting.wait());
        assert!(wait.as_mut().poll(&mut cx).is_pending());

        db.close().await.unwrap();
        assert_eq!(wakes.count(), 1);
        assert!(matches!(
            wait.poll(&mut cx),
            Poll::Ready(Err(DbError::Closed))
        ));
        let Poll::Ready(Err(err)) = poll_now(committed.wait()) else {
            panic!("a reader of a closed database doesn't fail");
        };
        assert!(matches!(err, DbError::Closed), "{err}");
        assert_eq!(err.to_string(), "the database is closed");
    });
}

/// A database whose last entries are control requests, which have no
/// notification batch, waits for the batch after the last one it stores
/// once it is opened again.
#[test]
fn test_db_notifications_wait_after_control_only_tail_reopen() {
    let record_checksum = ControlRequest {
        value: RecordChecksumRequest::default().into(),
        ..Default::default()
    };
    let feature_enable = feature_enable(&[Feature::FEATURE_DB_CHECKSUM]);
    for request in [record_checksum, feature_enable] {
        simulate(async |stores| {
            let db = stores.open(Encoder::Natural).await;
            write(&db, &puts(vec![put("a", "0")]), 0).await.unwrap();
            control_at(&db, &request, 1, 0).await.unwrap();
            db.close().await.unwrap();

            let db = stores.open(Encoder::Natural).await;
            let mut reader = db.notifications_reader(1);
            let read = read_notifications(&db, &mut reader).await.unwrap();
            assert!(read.is_none(), "{request:?}");

            write(&db, &puts(vec![put("b", "1")]), 2).await.unwrap();
            let batches = read_notifications(&db, &mut reader).await.unwrap();
            assert_eq!(batches.as_deref().map(offsets), Some(vec![2]));
            db.close().await.unwrap();
        });
    }
}

/// A read returns at most 100 batches, and the reader then reads the ones
/// after them.
#[test]
fn test_db_notifications_read_batch_limit() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let limit = notifications::MAX_READ_BATCHES as i64;
        let total = limit + 50;
        for offset in 0..total {
            write(&db, &puts(vec![put("a", "v")]), offset)
                .await
                .unwrap();
        }

        let mut reader = db.notifications_reader(0);
        let batches = read_notifications(&db, &mut reader).await.unwrap();
        let expected: Vec<i64> = (0..limit).collect();
        assert_eq!(batches.as_deref().map(offsets), Some(expected));
        let rest = read_notifications(&db, &mut reader).await.unwrap();
        let expected: Vec<i64> = (limit..total).collect();
        assert_eq!(rest.as_deref().map(offsets), Some(expected));
        db.close().await.unwrap();
    });
}

/// A read from where no batch is retained waits for the next one: the leader
/// would read again at once a read that returns nothing, spinning until the
/// next write to the shard.
#[test]
fn test_db_notifications_wait_when_nothing_retained() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        // No batch was ever written. i64::MIN is where the leader reads from
        // for a start offset, exclusive, of i64::MAX
        for start in [-5, i64::MIN] {
            let mut reader = db.notifications_reader(start);
            let read = read_notifications(&db, &mut reader).await.unwrap();
            assert!(read.is_none(), "{start}");
        }

        write_notification(&db, 0).await;
        write_notification(&db, 1).await;
        // A negative start offset reads from the first batch retained
        let mut reader = db.notifications_reader(-5);
        let batches = read_notifications(&db, &mut reader).await.unwrap();
        assert_eq!(batches.as_deref().map(offsets), Some(vec![0, 1]));

        // Deletes every batch, without a trimmed offset, while the last
        // notification offset stays at 1
        let mut batch = db.kv.write_batch();
        batch
            .delete_range(&batch_key(0), &batch_key(i64::MAX))
            .unwrap();
        batch.commit().await.unwrap();
        db.notifications_tracker.records_deleted();
        for start in [-5, 0, 1] {
            let mut reader = db.notifications_reader(start);
            let read = read_notifications(&db, &mut reader).await.unwrap();
            assert!(read.is_none(), "{start}");
        }

        // A reader that waits past the deleted batches gets the next one
        let mut reader = db.notifications_reader(0);
        assert!(
            read_notifications(&db, &mut reader)
                .await
                .unwrap()
                .is_none()
        );
        write_notification(&db, 2).await;
        let batches = read_notifications(&db, &mut reader).await.unwrap();
        assert_eq!(batches.as_deref().map(offsets), Some(vec![2]));
        db.close().await.unwrap();
    });
}

/// A range deletion notifies its start, with the end of the range, and no
/// version id.
#[test]
fn test_db_notifications_delete_range() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let request = puts(vec![put("a", "0"), put("b", "1"), put("c", "2")]);
        write_with(&db, &request, 0, 1000, &mut NoOpCallback)
            .await
            .unwrap();

        let t1 = 1001;
        let request = WriteRequest {
            delete_ranges: vec![delete_range("a", "c")],
            ..Default::default()
        };
        write_with(&db, &request, 1, t1, &mut NoOpCallback)
            .await
            .unwrap();
        let mut reader = db.notifications_reader(1);
        let batches = read_notifications(&db, &mut reader).await.unwrap();
        let batches = batches.unwrap();
        let range_deleted = NotificationType::KEY_RANGE_DELETED;
        let notification = ("a".into(), range_deleted, None, Some("c".into()));
        assert_eq!(
            batches.iter().map(summary).collect::<Vec<_>>(),
            [(1, 1, t1, vec![notification])]
        );
        db.close().await.unwrap();
    });
}

/// The notification batches are not storage entries. Without
/// `FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS`, a range deletion that covers
/// them rejects the write, where some are left. With it, a range of internal
/// keys deletes them.
#[test]
fn test_db_delete_range_notification_records() {
    let cases = [
        (Encoder::Natural, "__oxia/notifications/~"),
        (Encoder::Hierarchical, "__oxia/notifications//"),
    ];
    for (encoder, end) in cases {
        for enabled in [false, true] {
            simulate(async |stores| {
                let name = format!("{encoder:?}, enabled: {enabled}");
                let db = stores.open(encoder).await;
                if enabled {
                    db.enable_feature(Feature::FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS);
                }
                let keys = ["k0", "k1", "k2"];
                for (offset, key) in (0..).zip(keys) {
                    write(&db, &puts(vec![put(key, "v")]), offset)
                        .await
                        .unwrap();
                }

                let request = WriteRequest {
                    delete_ranges: vec![delete_range("__oxia/notifications/", end)],
                    ..Default::default()
                };
                let written = write(&db, &request, 3).await;
                if enabled {
                    let statuses = delete_range_statuses(&written.unwrap());
                    assert_eq!(statuses, [Status::OK], "{name}");
                    // Only the batch of the range deletion is left
                    assert_eq!(first_notification(&db).await, 3, "{name}");
                } else {
                    let err = written.unwrap_err();
                    let rejection = Rejection::InvalidSystemRecord { key: batch_key(0) };
                    let rejected =
                        matches!(&err, DbError::WriteRejected(found) if *found == rejection);
                    assert!(rejected, "{name}: {err}");
                    assert_eq!(first_notification(&db).await, 0, "{name}");
                }
                for key in keys {
                    assert_eq!(status_of(&db, key).await, Status::OK, "{name}: {key}");
                }
                assert_eq!(db.read_commit_offset().await.unwrap(), 3, "{name}");
                db.close().await.unwrap();
            });
        }
    }
}

/// Each replica trims its notification batches when it wants. A range
/// deletion of them doesn't depend on which are left: its batch feeds the
/// checksum, which stays the same on every replica.
#[test]
fn test_db_delete_range_notification_records_checksum() {
    let cases = [
        (Encoder::Natural, "__oxia/notifications/~"),
        (Encoder::Hierarchical, "__oxia/notifications//"),
    ];
    for (encoder, end) in cases {
        simulate(async |stores| {
            let mut replicas = Vec::new();
            for namespace in ["replica-0", "replica-1"] {
                let db = Db::open(&stores.factory, namespace, 1, Some(encoder))
                    .await
                    .unwrap();
                db.enable_feature(Feature::FEATURE_DB_CHECKSUM);
                db.enable_feature(Feature::FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS);
                replicas.push(db);
            }
            for offset in 0..5 {
                let request = puts(vec![put(format!("k{offset}"), "v")]);
                for db in &mut replicas {
                    write_with(db, &request, offset, offset as u64, &mut NoOpCallback)
                        .await
                        .unwrap();
                }
            }

            // The second replica trims the oldest batches, as its trimmer does,
            // past the checksum
            let mut batch = replicas[1].kv.write_batch();
            batch.delete_range(&batch_key(0), &batch_key(3)).unwrap();
            batch.commit().await.unwrap();
            assert_eq!(
                replicas[0].checksum(),
                replicas[1].checksum(),
                "{encoder:?}"
            );

            let request = WriteRequest {
                delete_ranges: vec![delete_range("__oxia/notifications/", end)],
                ..Default::default()
            };
            for db in &mut replicas {
                write_with(db, &request, 5, 5, &mut NoOpCallback)
                    .await
                    .unwrap();
            }
            assert_eq!(
                replicas[0].checksum(),
                replicas[1].checksum(),
                "{encoder:?}"
            );
            for db in replicas {
                // Only the batch of the range deletion is left
                assert_eq!(first_notification(&db).await, 5, "{encoder:?}");
                db.close().await.unwrap();
            }
        });
    }
}

/// With `FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS`, a range deletion that
/// covers both regular keys and internal keys gets INVALID_ARGUMENT, before
/// the callbacks run and before its notification: it would delete the term,
/// the features and the other internal keys with the regular ones.
#[test]
fn test_db_delete_range_regular_and_internal_keys() {
    for encoder in [Encoder::Natural, Encoder::Hierarchical] {
        simulate(async |stores| {
            let db = stores.open(encoder).await;
            db.enable_feature(Feature::FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS);
            write(&db, &puts(vec![put("a", "v"), put("b", "v")]), 0)
                .await
                .unwrap();

            let mut callback = FakeCallback::default();
            let request = WriteRequest {
                delete_ranges: vec![delete_range("a", "__oxia/zzz")],
                ..Default::default()
            };
            let response = write_with(&db, &request, 1, 0, &mut callback)
                .await
                .unwrap();
            let statuses = delete_range_statuses(&response);
            assert_eq!(statuses, [Status::INVALID_ARGUMENT], "{encoder:?}");
            assert_eq!(callback.deletes, 0, "{encoder:?}");
            for key in ["a", "b"] {
                assert_eq!(status_of(&db, key).await, Status::OK, "{encoder:?}: {key}");
            }

            // No notification of the range
            let mut reader = db.notifications_reader(0);
            let batches = read_notifications(&db, &mut reader).await.unwrap();
            let batches = batches.unwrap();
            assert_eq!(batches.len(), 2, "{encoder:?}");
            assert!(batches[1].notifications.is_empty(), "{encoder:?}");
            db.close().await.unwrap();
        });
    }
}

/// The notifications are for the clients, which never see the internal keys:
/// a write that creates, modifies or deletes internal keys records no
/// notification of them.
#[test]
fn test_db_notifications_internal_keys() {
    let requests = [
        (
            puts(vec![
                put("a", "v"),
                put("__oxia/x", "v"),
                put("__oxia/y", "v"),
            ]),
            NotificationType::KEY_CREATED,
        ),
        (
            puts(vec![put("a", "v"), put("__oxia/x", "v")]),
            NotificationType::KEY_MODIFIED,
        ),
        (
            WriteRequest {
                deletes: vec![delete("a"), delete("__oxia/x")],
                delete_ranges: vec![delete_range("__oxia/y", "__oxia/z")],
                ..Default::default()
            },
            NotificationType::KEY_DELETED,
        ),
    ];
    for encoder in [Encoder::Natural, Encoder::Hierarchical] {
        for enabled in [false, true] {
            simulate(async |stores| {
                let name = format!("{encoder:?}, enabled: {enabled}");
                let db = stores.open(encoder).await;
                if enabled {
                    db.enable_feature(Feature::FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS);
                }
                for (offset, (request, kind)) in (0..).zip(&requests) {
                    write(&db, request, offset).await.unwrap();
                    let batch = notification_batch(&db, offset).await.unwrap();
                    assert_eq!(notification_keys(&batch), ["a"], "{name}: {offset}");
                    let notification = find_notification(&batch, "a").unwrap();
                    assert_eq!(
                        notification.r#type.as_known(),
                        Some(*kind),
                        "{name}: {offset}"
                    );
                }
                for key in ["__oxia/x", "__oxia/y"] {
                    assert_eq!(
                        status_of(&db, key).await,
                        Status::KEY_NOT_FOUND,
                        "{name}: {key}"
                    );
                }
                db.close().await.unwrap();
            });
        }
    }
}

/// A range deletion from a regular key can reach the internal keys. Without
/// `FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS`, its notification then covers
/// them if the write applies, which depends on the notification batches that
/// the replica has not trimmed yet: the write is rejected where its scan
/// reads one, as they are not storage entries. With the feature, such a range
/// gets INVALID_ARGUMENT before its notification, whatever the batches. A
/// range without an end then stops before the internal keys, and its
/// notification keeps the empty end, which the clients read as all the keys
/// from the start on: what the range deletes.
#[test]
fn test_db_notifications_delete_range_internal_keys() {
    // The end of the range; whether, without the feature, its scan reads the
    // notification batches; whether, with it, the range covers both regular
    // and internal keys
    let cases = [
        (
            "hierarchical",
            Encoder::Hierarchical,
            "__oxia/zzz",
            false,
            true,
        ),
        (
            "hierarchical/records",
            Encoder::Hierarchical,
            "__oxia/zzz/zzz",
            true,
            true,
        ),
        (
            "hierarchical/no-end",
            Encoder::Hierarchical,
            "",
            false,
            false,
        ),
        ("natural", Encoder::Natural, "__oxia/m", false, true),
        (
            "natural/records",
            Encoder::Natural,
            "__oxia/zzz",
            true,
            true,
        ),
        ("natural/no-end", Encoder::Natural, "", true, false),
    ];
    for (name, encoder, end, reads_batches, mixed) in cases {
        for enabled in [false, true] {
            for trimmed in [false, true] {
                simulate(async |stores| {
                    let name = format!("{name}, enabled: {enabled}, trimmed: {trimmed}");
                    let db = stores.open(encoder).await;
                    if enabled {
                        db.enable_feature(Feature::FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS);
                    }
                    // "b/c" is on the second level of the hierarchical encoding
                    let request = puts(vec![put("a", "v"), put("b/c", "v")]);
                    write(&db, &request, 0).await.unwrap();
                    if trimmed {
                        // As the trimmer of the replica does, outside of the log
                        let mut batch = db.kv.write_batch();
                        batch
                            .delete_range(&batch_key(0), &batch_key(i64::MAX))
                            .unwrap();
                        batch.commit().await.unwrap();
                    }

                    let request = WriteRequest {
                        delete_ranges: vec![delete_range("a", end)],
                        ..Default::default()
                    };
                    let written = write(&db, &request, 1).await;
                    let batch = notification_batch(&db, 1).await;
                    if enabled && mixed {
                        let statuses = delete_range_statuses(&written.unwrap());
                        assert_eq!(statuses, [Status::INVALID_ARGUMENT], "{name}");
                        assert!(batch.unwrap().notifications.is_empty(), "{name}");
                    } else if !enabled && reads_batches && !trimmed {
                        let err = written.unwrap_err();
                        let rejected = matches!(
                            err,
                            DbError::WriteRejected(Rejection::InvalidSystemRecord { .. })
                        );
                        assert!(rejected, "{name}: {err}");
                        assert!(batch.is_none(), "{name}");
                    } else {
                        let statuses = delete_range_statuses(&written.unwrap());
                        assert_eq!(statuses, [Status::OK], "{name}");
                        let range_deleted = NotificationType::KEY_RANGE_DELETED;
                        let notification = ("a".into(), range_deleted, None, Some(end.into()));
                        assert_eq!(summary(&batch.unwrap()).3, [notification], "{name}");
                    }
                    if enabled && !mixed {
                        // All the keys from the start on
                        assert!(list_all(&db).await.is_empty(), "{name}");
                    }
                    db.close().await.unwrap();
                });
            }
        }
    }
}

/// A write whose commit fails leaves the database as it was: its commit
/// offset, its checksum and the version id of the next put, which the write
/// takes when it is applied again. Go fails each of the puts into the batch
/// too, which fail only past 4 GiB in roble. The simulated filesystem fails
/// each of the operations of the commit in turn, in the log of a store that
/// keeps one.
#[test]
fn test_db_process_write_fails_when_write_fails() {
    let request = puts(vec![put("a", "v")]);
    let checksum = Feature::FEATURE_DB_CHECKSUM;
    // The checksum once the write is applied, with nothing failing
    let applied = simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        enable_features(&db, &[checksum], 0).await.unwrap();
        write(&db, &request, 1).await.unwrap();
        let applied = db.checksum();
        db.close().await.unwrap();
        applied
    });

    let mut failures = 0;
    for n in 1.. {
        let (failed, errored) = simulate_with_wal(async |stores| {
            let db = stores.open(Encoder::Natural).await;
            enable_features(&db, &[checksum], 0).await.unwrap();
            let before = db.checksum();
            let ops = stores.fs.ops();
            stores.fs.fail_at(n);
            let written = write(&db, &request, 1).await;
            stores.fs.stop_failing();
            let failed = stores.fs.ops() - ops >= n;
            let errored = written.is_err();
            if let Err(err) = written {
                assert!(err.to_string().contains("simulated failure"), "{n}: {err}");
                assert_eq!(db.checksum(), before, "{n}");
                assert_eq!(db.read_commit_offset().await.unwrap(), 0, "{n}");
                assert!(!key_exists(&db, b"a").await, "{n}");
                let response = write(&db, &request, 1).await.unwrap();
                assert_eq!(put_results(&response), [(Status::OK, Some((0, 0)))], "{n}");
            }
            assert_eq!(db.checksum(), applied, "{n}");
            assert_eq!(db.read_commit_offset().await.unwrap(), 1, "{n}");
            db.close().await.unwrap();
            (failed, errored)
        });
        failures += usize::from(errored);
        if !failed {
            break;
        }
    }
    assert!(failures > 0);
}

/// A rejected write is recorded as applied, with no effect: when its record
/// fails to commit, the write fails, rather than being rejected, and is
/// rejected when it is applied again. Go fails the put of the commit offset
/// into the batch too, which fails only past 4 GiB in roble. The simulated
/// filesystem fails each of the operations of the commit in turn, in the log
/// of a store that keeps one.
#[test]
fn test_db_process_write_fails_when_rejected_write_fails_to_be_recorded() {
    // A sequential put without a partition key is rejected
    let no_partition = PutRequest {
        partition_key: None,
        ..sequential("a", &[1])
    };
    let request = puts(vec![no_partition]);
    let mut failures = 0;
    for n in 1.. {
        let (failed, errored) = simulate_with_wal(async |stores| {
            let db = stores.open(Encoder::Natural).await;
            let ops = stores.fs.ops();
            stores.fs.fail_at(n);
            let written = write(&db, &request, 0).await;
            stores.fs.stop_failing();
            let failed = stores.fs.ops() - ops >= n;
            let err = written.unwrap_err();
            let errored = !matches!(err, DbError::WriteRejected(_));
            if errored {
                assert!(err.to_string().contains("simulated failure"), "{n}: {err}");
                assert_eq!(
                    db.read_commit_offset().await.unwrap(),
                    INVALID_OFFSET,
                    "{n}"
                );
                let err = write(&db, &request, 0).await.unwrap_err();
                assert!(matches!(err, DbError::WriteRejected(_)), "{n}: {err}");
            }
            assert_eq!(db.read_commit_offset().await.unwrap(), 0, "{n}");
            db.close().await.unwrap();
            (failed, errored)
        });
        failures += usize::from(errored);
        if !failed {
            break;
        }
    }
    assert!(failures > 0);
}

/// A range deletion that fails to read its range fails the write, which
/// deletes nothing. Go fails the scan, the read of a value and the release of
/// the scan, and the deletion of a key in the batch, which fails only past
/// 4 GiB in roble. The simulated filesystem fails each of the operations of the
/// write in turn, from a cache that is empty.
#[test]
fn test_db_process_write_delete_range_fails_when_storage_fails() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        for key in [b"a", b"b"] {
            put_raw(&db, key, &entry_of("")).await;
        }
        db.kv.flush().await.unwrap();
        flush_notification_batch(&db).await;
        db.close().await.unwrap();

        let request = WriteRequest {
            delete_ranges: vec![delete_range("a", "c")],
            ..Default::default()
        };
        let mut failures = 0;
        for n in 1.. {
            let db = Db::open(&stores.cold_factory(), NAMESPACE, 1, None)
                .await
                .unwrap();
            let ops = stores.fs.ops();
            stores.fs.fail_at(n);
            let written = write(&db, &request, 0).await;
            stores.fs.stop_failing();
            let failed = stores.fs.ops() - ops >= n;
            match written {
                Ok(_) => {
                    assert!(!failed, "{n}: the failure is ignored");
                    assert!(!key_exists(&db, b"a").await && !key_exists(&db, b"b").await);
                }
                Err(err) => {
                    assert!(err.to_string().contains("simulated failure"), "{n}: {err}");
                    assert!(
                        key_exists(&db, b"a").await && key_exists(&db, b"b").await,
                        "{n}"
                    );
                    failures += 1;
                }
            }
            db.close().await.unwrap();
            if !failed {
                break;
            }
        }
        assert!(failures > 0);
    });
}

/// A put over a record keeps the fields of its entry that this version
/// doesn't know, which a newer version wrote, as Go does. Not in the Go tests.
#[test]
fn test_db_put_keeps_unknown_fields() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        // Field 99, a varint
        let unknown = [0x98, 0x06, 0x01];
        let mut entry = entry_of("v0");
        entry.extend_from_slice(&unknown);
        put_raw(&db, b"a", &entry).await;

        write(&db, &puts(vec![put("a", "v1")]), 0).await.unwrap();
        let stored = stored_value(&db, b"a").await.unwrap();
        assert!(stored.ends_with(&unknown), "{}", stored.escape_ascii());
        assert_eq!(
            StorageEntry::decode_from_slice(&stored).unwrap().value,
            b"v1"
        );
        db.close().await.unwrap();
    });
}

/// A response that is used again says what the write did, as a new one does:
/// the caller keeps one for its writes (D39). Not in the Go tests.
#[test]
fn test_db_process_write_reuses_response() {
    let identity = PutRequest {
        client_identity: Some(b"client".to_vec()),
        session_id: Some(5),
        ..put("a", "v")
    };
    let requests = [
        WriteRequest {
            puts: vec![identity, sequential("s", &[1])],
            deletes: vec![delete("x")],
            delete_ranges: vec![delete_range("m", "n")],
            ..Default::default()
        },
        // A put that fails where a put had a version, and a put without the
        // client identity of the one before
        puts(vec![
            PutRequest {
                expected_version_id: Some(99),
                ..put("a", "v")
            },
            put("b", "v"),
        ]),
        // Fewer operations
        puts(vec![sequential("s", &[1])]),
        // A plain put where a sequential one had its key
        puts(vec![put("c", "v")]),
    ];
    simulate(async |stores| {
        let open = async |namespace| {
            Db::open(&stores.factory, namespace, 1, Some(Encoder::Natural))
                .await
                .unwrap()
        };
        let (fresh, reused) = (open("fresh").await, open("reused").await);
        let mut response = WriteResponse::default();
        for (offset, request) in (0..).zip(&requests) {
            let expected = write(&fresh, request, offset).await.unwrap();
            let bytes = request.encode_to_vec();
            let view = WriteRequestView::decode_view(&bytes).unwrap();
            reused
                .process_write(view, offset, 0, &mut NoOpCallback, &mut response)
                .await
                .unwrap();
            assert_eq!(response, expected, "{offset}");
        }
        fresh.close().await.unwrap();
        reused.close().await.unwrap();
    });
}

/// A write that fails says nothing in its response, as Go returns none: not
/// what its operations before the failure did, which isn't committed, nor
/// what an earlier write said in the same response (D39). Not in the Go
/// tests.
#[test]
fn test_db_process_write_failure_clears_response() {
    let earlier = puts(vec![put("a", "v"), put("b", "v")]);
    let cases = [
        (
            // Without FEATURE_SEQUENCE_KEY_VALIDATION, a sequential put
            // without a partition key rejects the request
            "rejected",
            puts(vec![
                put("c", "v"),
                PutRequest {
                    partition_key: None,
                    ..sequential("s", &[1])
                },
            ]),
            1,
        ),
        // The put of a record that doesn't decode fails the request
        ("failed", puts(vec![put("c", "v"), put("x", "v")]), 0),
    ];
    for (name, request, commit_offset) in cases {
        simulate(async |stores| {
            let db = stores.open(Encoder::Natural).await;
            put_raw(&db, b"x", &[0x08, 0x01]).await;
            let mut response = WriteResponse::default();
            for (offset, request) in [(0, &earlier), (1, &request)] {
                let bytes = request.encode_to_vec();
                let view = WriteRequestView::decode_view(&bytes).unwrap();
                let written = db
                    .process_write(view, offset, 0, &mut NoOpCallback, &mut response)
                    .await;
                assert_eq!(written.is_err(), offset == 1, "{name}: {offset}");
            }
            assert_eq!(response, WriteResponse::default(), "{name}");
            assert!(!key_exists(&db, b"c").await, "{name}");
            assert_eq!(
                db.read_commit_offset().await.unwrap(),
                commit_offset,
                "{name}"
            );
            db.close().await.unwrap();
        });
    }
}

/// Once its buffers and its response have grown, a write allocates nothing of
/// its own (D39): as many bytes as the same reads and writes of a batch of
/// the store, in the same order, with the same bytes, which allocate. Not in
/// the Go tests.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_db_process_write_allocations() {
    // A put over a record, a sequential put, a deletion, and a range deletion
    // of a key
    let request = |n: u32| WriteRequest {
        puts: vec![put("a", "v"), sequential("s", &[1])],
        deletes: vec![delete(&format!("b{n}"))],
        delete_ranges: vec![delete_range(&format!("c{n}"), &format!("c{n}~"))],
        ..Default::default()
    };
    simulate(async |stores| {
        let setup = puts(
            ["a", "b1", "b2", "c1/x", "c2/x"]
                .map(|key| put(key, "v"))
                .to_vec(),
        );
        let mut response = WriteResponse::default();
        let mut dbs = Vec::new();
        for namespace in ["db", "raw"] {
            let db = Db::open(&stores.factory, namespace, 1, Some(Encoder::Natural))
                .await
                .unwrap();
            enable_features(&db, &[Feature::FEATURE_DB_CHECKSUM], 0)
                .await
                .unwrap();
            write(&db, &setup, 1).await.unwrap();
            let bytes = request(1).encode_to_vec();
            let view = WriteRequestView::decode_view(&bytes).unwrap();
            db.process_write(view, 2, 0, &mut NoOpCallback, &mut response)
                .await
                .unwrap();
            dbs.push(db);
        }
        let [db, raw] = <[Db<SimFs>; 2]>::try_from(dbs).unwrap();
        // A waiter of the sequence, which holds its last key, in a buffer that
        // the write reuses
        let mut waiter = db.get_sequence_updates(b"s").await.unwrap();

        let bytes = request(2).encode_to_vec();
        let view = WriteRequestView::decode_view(&bytes).unwrap();
        let (n, poll) = allocated_bytes(|| {
            poll_now(db.process_write(view, 3, 0, &mut NoOpCallback, &mut response))
        });
        assert!(matches!(poll, Poll::Ready(Ok(()))));

        // What the write put, as it stored it
        let sequence_key = seq_key("s", &[2]);
        assert_eq!(receive_now(&mut waiter), received(&sequence_key));
        let sequence_end = seq_key("s", &[u64::MAX]);
        let notifications_key = batch_key(3);
        let keys: [&[u8]; 6] = [
            b"a",
            sequence_key.as_bytes(),
            COMMIT_OFFSET_KEY,
            LAST_VERSION_ID_KEY,
            &notifications_key,
            CHECKSUM_KEY,
        ];
        let mut values = Vec::new();
        for key in keys {
            values.push(stored_value(&db, key).await.unwrap());
        }
        let raw_write = async || -> Result<(), DbError> {
            let put = |batch: &mut WriteBatch<'_, SimFs>, i: usize| {
                let value: &[u8] = &values[i];
                batch.put_with(keys[i], value.len(), |buf| buf.copy_from_slice(value))
            };
            let mut batch = raw.kv.write_batch();
            batch.get(b"a").await?;
            put(&mut batch, 0)?;
            batch.find_lower(sequence_end.as_bytes()).await?;
            put(&mut batch, 1)?;
            batch.get(b"b2").await?;
            batch.delete(b"b2")?;
            let mut it = batch.range_scan(b"c2", b"c2~").await?;
            while it.is_valid() {
                it.next().await?;
            }
            batch.delete(b"c2/x")?;
            for i in 2..4 {
                put(&mut batch, i)?;
            }
            // The notification batch is encoded into a buffer of its own
            batch.put(keys[4], &values[4])?;
            let _ = batch.checksum(Checksum(0));
            put(&mut batch, 5)?;
            batch.commit().await
        };
        let (raw_n, poll) = allocated_bytes(|| poll_now(raw_write()));
        assert!(matches!(poll, Poll::Ready(Ok(()))));
        assert_eq!(n, raw_n);
        db.close().await.unwrap();
        raw.close().await.unwrap();
    });
}

/// A write logs each operation that it applies, at the debug level, with Go's
/// messages: a put with the version it gives the record, a deletion, and a
/// range deletion.
#[test]
fn test_db_process_write_logs_operations_at_debug_level() {
    // tracing caches, for each log, whether a subscriber wants it. While only
    // one subscriber is registered, a log that first runs on the thread of
    // another test asks that thread's, which wants none: the log would stay
    // off here too. With a second one, each log asks the subscriber of its
    // thread, each time it runs.
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let logs = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .without_time()
        .with_writer({
            let logs = logs.clone();
            move || logs.clone()
        })
        .finish();
    let request = WriteRequest {
        puts: vec![
            PutRequest {
                session_id: Some(5),
                client_identity: Some(b"client".to_vec()),
                ..put("a", "v")
            },
            put("b", "v"),
        ],
        deletes: vec![delete("a")],
        delete_ranges: vec![delete_range("b", "c")],
        ..Default::default()
    };
    tracing::subscriber::with_default(subscriber, || {
        simulate(async |stores| {
            let db = stores.open(Encoder::Natural).await;
            write(&db, &request, 0).await.unwrap();
            db.close().await.unwrap();
        });
    });
    let text = logs.text();
    let lines: Vec<&str> = text
        .lines()
        .filter(|line| line.contains(" oxia_dataserver::db: "))
        .collect();
    assert_eq!(
        lines,
        [
            "DEBUG oxia_dataserver::db: Applied put operation key=a version_id=0 \
             modifications_count=0 created_timestamp=0 modified_timestamp=0 session_id=5 \
             client_identity=client",
            "DEBUG oxia_dataserver::db: Applied put operation key=b version_id=1 \
             modifications_count=0 created_timestamp=0 modified_timestamp=0",
            "DEBUG oxia_dataserver::db: Applied delete operation key=a",
            "DEBUG oxia_dataserver::db: Applied delete range operation key_start=b key_end=c",
        ],
        "{text}"
    );
}

/// A control request whose commit fails leaves the database as it was: its
/// features and its commit offset, and the request then applies. Go fails each
/// of the puts into the batch too, which fail only past 4 GiB in roble. The
/// simulated filesystem fails each of the operations of the commit in turn, in
/// the log of a store that keeps one.
#[test]
fn test_db_process_control_request_fails_when_write_fails() {
    let checksum = Feature::FEATURE_DB_CHECKSUM;
    let mut failures = 0;
    for n in 1.. {
        let (failed, errored) = simulate_with_wal(async |stores| {
            let db = stores.open(Encoder::Natural).await;
            let ops = stores.fs.ops();
            stores.fs.fail_at(n);
            let enabled = enable_features(&db, &[checksum], 0).await;
            stores.fs.stop_failing();
            let failed = stores.fs.ops() - ops >= n;
            let errored = enabled.is_err();
            if let Err(err) = enabled {
                assert!(err.to_string().contains("simulated failure"), "{n}: {err}");
                assert!(!db.features().contains(checksum), "{n}");
                assert_eq!(
                    db.read_commit_offset().await.unwrap(),
                    INVALID_OFFSET,
                    "{n}"
                );
                enable_features(&db, &[checksum], 0).await.unwrap();
            }
            assert!(db.features().contains(checksum), "{n}");
            assert_eq!(db.read_commit_offset().await.unwrap(), 0, "{n}");
            db.close().await.unwrap();
            (failed, errored)
        });
        failures += usize::from(errored);
        if !failed {
            break;
        }
    }
    assert!(failures > 0);
}

/// A control request that enables a feature that this binary doesn't support
/// fails, and enables none of its features, in memory or in the store.
#[test]
fn test_db_process_control_request_rejects_unsupported_feature() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let unknown = EnumValue::from(999);
        let request = ControlRequest {
            value: FeatureEnableRequest {
                features: vec![Feature::FEATURE_DB_CHECKSUM.into(), unknown],
                ..Default::default()
            }
            .into(),
            ..Default::default()
        };
        let err = control_at(&db, &request, 0, 0).await.unwrap_err();
        let rejected =
            matches!(&err, DbError::UnsupportedFeatures(features) if *features == [unknown]);
        assert!(rejected, "{err}");
        let expected = "features not supported by this binary: [Unknown(999)]";
        assert_eq!(err.to_string(), expected);
        assert_eq!(db.features(), Features::NONE);
        db.close().await.unwrap();

        let db = stores.open(Encoder::Natural).await;
        assert_eq!(db.features(), Features::NONE);
        db.close().await.unwrap();
    });
}

/// A control request of no known type fails, and records nothing. Go's
/// message is "unknown control request type".
#[test]
fn test_db_process_control_request_rejects_unknown_type() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let request = ControlRequest::default();
        let err = control_at(&db, &request, 0, 0).await.unwrap_err();
        assert!(matches!(err, DbError::UnsupportedControlRequest), "{err}");
        assert_eq!(err.to_string(), "unsupported control request");
        assert!(std::error::Error::source(&err).is_none());
        assert_eq!(db.read_commit_offset().await.unwrap(), INVALID_OFFSET);
        db.close().await.unwrap();
    });
}

/// A control request that records the checksum returns the checksum of the
/// writes before it, which it leaves as it is, and records its offset as
/// applied. Go tests it through the state machine.
#[test]
fn test_db_process_control_request_records_checksum() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        enable_features(&db, &[Feature::FEATURE_DB_CHECKSUM], 0)
            .await
            .unwrap();
        write(&db, &puts(vec![put("a", "v")]), 1).await.unwrap();
        let checksum = db.checksum();
        assert!(!checksum.is_zero());

        let request = ControlRequest {
            value: RecordChecksumRequest::default().into(),
            ..Default::default()
        };
        assert_eq!(control_at(&db, &request, 2, 0).await.unwrap(), checksum);
        assert_eq!(db.checksum(), checksum);
        assert_eq!(db.read_commit_offset().await.unwrap(), 2);
        db.close().await.unwrap();
    });
}

/// A get returns the client identity of the put, with the value or without.
#[test]
fn test_db_get_client_identity() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let request = puts(vec![PutRequest {
            partition_key: Some(b"pk".to_vec()),
            client_identity: Some(b"client-1".to_vec()),
            secondary_indexes: vec![index("idx", "s")],
            ..put("k", "v")
        }]);
        let response = write(&db, &request, 0).await.unwrap();
        assert_eq!(put_statuses(&response), [Status::OK]);

        for request in [get_value("k"), get_by("k", KeyComparisonType::EQUAL)] {
            let found = get(&db, &request).await.unwrap();
            let value = request.include_value.then(|| b"v".to_vec());
            assert_eq!(found.value, value);
            let identity = found.version.client_identity.as_deref();
            assert_eq!(identity, Some(&b"client-1"[..]));
        }
        db.close().await.unwrap();
    });
}

#[test]
fn test_db_get_leaves_out_an_empty_value() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let request = puts(vec![put("empty", ""), put("full", "v")]);
        write(&db, &request, 0).await.unwrap();

        for comparison in [KeyComparisonType::EQUAL, KeyComparisonType::FLOOR] {
            let request = GetRequest {
                include_value: true,
                ..get_by("empty", comparison)
            };
            let found = get(&db, &request).await.unwrap();
            assert_eq!(status(found.status), Status::OK, "{comparison:?}");
            assert_eq!(found.value, None, "{comparison:?}");
        }
        let mut response = get(&db, &get_value("full")).await.unwrap();
        assert_eq!(response.value.as_deref(), Some(&b"v"[..]));
        let bytes = get_value("empty").encode_to_vec();
        let view = GetRequestView::decode_view(&bytes).unwrap();
        db.get(&view, &mut GetBuf::new(), &mut response)
            .await
            .unwrap();
        assert_eq!(response.value, None);
        db.close().await.unwrap();
    });
}

/// A get finds the record of its key, or the one that its comparison finds
/// from its key, and returns the key of the record found, but for EQUAL. The
/// records are "a", "c", "d" and "e", with the hierarchical encoding. Go gets
/// the values of the EQUAL gets only: the test gets them all.
#[test]
fn test_db_floor_ceiling() {
    use KeyComparisonType::{CEILING, EQUAL, FLOOR, HIGHER, LOWER};
    let records = [("a", "0"), ("c", "2"), ("d", "3"), ("e", "4")];
    // From each key, the record that each comparison finds, if any
    let cases = [
        ("a", [Some("a"), Some("a"), Some("a"), None, Some("c")]),
        ("b", [None, Some("a"), Some("c"), Some("a"), Some("c")]),
        ("c", [Some("c"), Some("c"), Some("c"), Some("a"), Some("d")]),
        ("d", [Some("d"), Some("d"), Some("d"), Some("c"), Some("e")]),
        ("e", [Some("e"), Some("e"), Some("e"), Some("d"), None]),
    ];
    simulate(async |stores| {
        let db = stores.open(Encoder::Hierarchical).await;
        let request = puts(records.map(|(key, value)| put(key, value)).to_vec());
        write(&db, &request, 0).await.unwrap();

        for (key, found) in cases {
            for (comparison, found) in [EQUAL, FLOOR, CEILING, LOWER, HIGHER]
                .into_iter()
                .zip(found)
            {
                let request = GetRequest {
                    include_value: true,
                    ..get_by(key, comparison)
                };
                let response = get(&db, &request).await.unwrap();
                let record = found.map(|found| records.iter().find(|(k, _)| *k == found).unwrap());
                let expected = match record {
                    Some((found, value)) => {
                        let found = (comparison != EQUAL).then(|| found.to_string());
                        (Status::OK, found, Some(value.to_string()))
                    }
                    None => (Status::KEY_NOT_FOUND, None, None),
                };
                let response = (
                    status(response.status),
                    response.key.as_deref().map(text),
                    response.value.as_deref().map(text),
                );
                assert_eq!(response, expected, "{key} {comparison:?}");
            }
        }
        db.close().await.unwrap();
    });
}

/// A get with a comparison type that doesn't exist fails.
#[test]
fn test_db_get_unsupported_comparison_type() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Hierarchical).await;
        write(&db, &puts(vec![put("a", "0")]), 0).await.unwrap();

        let request = GetRequest {
            comparison_type: EnumValue::from(99),
            ..get_value("a")
        };
        let err = get(&db, &request).await.unwrap_err();
        assert!(matches!(err, DbError::UnsupportedComparison(99)), "{err}");
        assert_eq!(err.to_string(), "unsupported comparison type: 99");
        db.close().await.unwrap();
    });
}

/// A get of a record that doesn't decode fails.
#[test]
fn test_db_get_fails_on_corrupted_record() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        put_raw(&db, b"a", &[0xff]).await;

        let err = get(&db, &get_value("a")).await.unwrap_err();
        assert!(
            matches!(&err, DbError::CorruptedRecord { key, .. } if key == b"a"),
            "{err}"
        );
        assert!(std::error::Error::source(&err).is_some());
        db.close().await.unwrap();
    });
}

/// A response that is used again says what the get found, as a new one does:
/// the caller keeps one for its gets (D39). Not in the Go tests.
#[test]
fn test_db_get_reuses_response() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let identity = PutRequest {
            client_identity: Some(b"client".to_vec()),
            session_id: Some(5),
            ..put("a", "v")
        };
        write(&db, &puts(vec![identity, put("c", "w")]), 0)
            .await
            .unwrap();

        let requests = [
            get_value("a"),
            // The key found, without the value, nor the client identity and
            // the session of the one before
            get_by("b", KeyComparisonType::CEILING),
            get_value("missing"),
            GetRequest {
                include_value: true,
                ..get_by("b", KeyComparisonType::FLOOR)
            },
        ];
        let (mut response, mut buf) = (GetResponse::default(), GetBuf::new());
        for request in &requests {
            let bytes = request.encode_to_vec();
            let view = GetRequestView::decode_view(&bytes).unwrap();
            db.get(&view, &mut buf, &mut response).await.unwrap();
            assert_eq!(response, get(&db, request).await.unwrap(), "{request:?}");
        }
        db.close().await.unwrap();
    });
}

#[test]
fn test_db_notifications_read_failure() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        for offset in 0..3 {
            let keys = (0..3000).map(|i| put(format!("k-{offset}-{i:04}"), "v"));
            write(&db, &puts(keys.collect()), offset).await.unwrap();
        }
        db.kv.flush().await.unwrap();
        write(&db, &puts(vec![put("a", "0")]), 3).await.unwrap();
        db.kv.flush().await.unwrap();
        db.close().await.unwrap();

        assert_read_failures(&stores, async |db| {
            let mut reader = db.notifications_reader(0);
            let batches = read_notifications(db, &mut reader).await?.unwrap();
            Ok(batches.iter().map(|batch| batch.offset).collect::<Vec<_>>())
        })
        .await;
    });
}

#[test]
fn test_db_delete() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        write(&db, &puts(vec![put("a", "a")]), 13).await.unwrap();
        db.delete().await.unwrap();

        let db = stores.open(Encoder::Natural).await;
        assert_eq!(status_of(&db, "a").await, Status::KEY_NOT_FOUND);
        db.close().await.unwrap();
    });
}

#[test]
fn test_db_list_fails_when_scan_fails() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        set_left_child_filter(&db).await;
        for i in 0..300 {
            let key = format!("k-{i:03}");
            put_raw(&db, key.as_bytes(), &entry_of(&"v".repeat(100))).await;
        }
        db.kv.flush().await.unwrap();
        db.close().await.unwrap();

        let bytes = ListRequest::default().encode_to_vec();
        let view = ListRequestView::decode_view(&bytes).unwrap();
        assert_read_failures(&stores, async |db| {
            let it = db.list(&view).await?;
            Ok(text(it.key()))
        })
        .await;
    });
}

/// A list returns the keys from its start up to its end.
#[test]
fn test_db_list() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let request = puts(["a", "b", "c", "d", "e"].map(|key| put(key, key)).to_vec());
        let response = write(&db, &request, INVALID_OFFSET).await.unwrap();
        assert_eq!(response.puts.len(), 5);

        let cases: [(&str, &str, &[&str]); 3] = [
            ("a", "c", &["a", "b"]),
            ("a", "d", &["a", "b", "c"]),
            ("xyz", "zzz", &[]),
        ];
        for (start, end, keys) in cases {
            assert_eq!(
                list(&db, &list_range(start, end)).await,
                keys,
                "{start}..{end}"
            );
        }
        db.close().await.unwrap();
    });
}

/// A list and a range scan leave out the internal keys, unless they ask for
/// them, and a get finds an internal key with EQUAL only.
#[test]
fn test_db_show_internal_keys() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let request = puts(vec![
            put("a", "a"),
            put("b", "b"),
            put("c", "c"),
            put("__oxia/a-test", "x"),
        ]);
        write(&db, &request, INVALID_OFFSET).await.unwrap();

        let request = list_range("a", "");
        assert_eq!(list(&db, &request).await, ["a", "b", "c"]);
        let request = ListRequest {
            include_internal_keys: true,
            ..request
        };
        // Then the other internal keys
        assert_eq!(
            list(&db, &request).await[..4],
            ["a", "b", "c", "__oxia/a-test"]
        );

        let request = scan_range("a", "");
        assert_eq!(keys_of(&range_scan(&db, &request).await), ["a", "b", "c"]);
        let request = RangeScanRequest {
            include_internal_keys: true,
            ..request
        };
        let keys = keys_of(&range_scan(&db, &request).await);
        assert_eq!(keys[..4], ["a", "b", "c", "__oxia/a-test"]);
        assert!(keys.len() > 4);

        for (key, comparison) in [
            ("c", KeyComparisonType::HIGHER),
            ("z", KeyComparisonType::CEILING),
        ] {
            let request = GetRequest {
                include_value: true,
                ..get_by(key, comparison)
            };
            let found = get(&db, &request).await.unwrap();
            assert_eq!(status(found.status), Status::KEY_NOT_FOUND, "{key}");
        }
        assert_eq!(status_of(&db, "__oxia/a-test").await, Status::OK);
        db.close().await.unwrap();
    });
}

/// A range scan returns the records from its start up to its end.
#[test]
fn test_db_range_scan() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let request = puts(["a", "b", "c", "d", "e"].map(|key| put(key, key)).to_vec());
        let response = write(&db, &request, INVALID_OFFSET).await.unwrap();
        assert_eq!(response.puts.len(), 5);

        let cases: [(&str, &str, &[&str]); 3] = [
            ("a", "c", &["a", "b"]),
            ("a", "d", &["a", "b", "c"]),
            ("xyz", "zzz", &[]),
        ];
        for (start, end, keys) in cases {
            let records = range_scan(&db, &scan_range(start, end)).await;
            assert_eq!(keys_of(&records), keys, "{start}..{end}");
        }
        db.close().await.unwrap();
    });
}

/// A range scan that leaves the values out returns the keys and the versions
/// of the records.
#[test]
fn test_db_range_scan_without_values() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let request = puts(vec![put("a", "0"), put("b", "1")]);
        write(&db, &request, INVALID_OFFSET).await.unwrap();

        let request = RangeScanRequest {
            include_values: Some(false),
            ..scan_range("a", "c")
        };
        let records = range_scan(&db, &request).await;
        assert_eq!(keys_of(&records), ["a", "b"]);
        for (version_id, record) in records.iter().enumerate() {
            assert_eq!(record.value, None);
            assert_eq!(record.version.version_id, version_id as i64);
        }
        db.close().await.unwrap();
    });
}

/// A list and a range scan with an inclusive end also return the key at their
/// end. Go checks it through the public endpoint and the leader's indexes, in
/// their tests. Not in the Go tests of the database.
#[test]
fn test_db_list_and_range_scan_end_inclusive() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let request = puts(["a", "b", "c", "d"].map(|key| put(key, key)).to_vec());
        write(&db, &request, INVALID_OFFSET).await.unwrap();

        let request = ListRequest {
            end_inclusive: true,
            ..list_range("a", "c")
        };
        assert_eq!(list(&db, &request).await, ["a", "b", "c"]);
        let request = RangeScanRequest {
            end_inclusive: true,
            ..scan_range("a", "c")
        };
        assert_eq!(keys_of(&range_scan(&db, &request).await), ["a", "b", "c"]);
        db.close().await.unwrap();
    });
}

/// A range scan returns the records as the store held them when it was made:
/// a write that commits while it runs changes nothing that it returns. Go's
/// reads of a split child count on it. Not in the Go tests.
#[test]
fn test_db_range_scan_reads_one_point_in_time() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let request = puts(["a", "b", "c"].map(|key| put(key, key)).to_vec());
        write(&db, &request, 0).await.unwrap();

        let bytes = scan_range("a", "z").encode_to_vec();
        let view = RangeScanRequestView::decode_view(&bytes).unwrap();
        let mut it = db.range_scan(&view).await.unwrap();
        let request = WriteRequest {
            puts: vec![put("b", "new"), put("b2", "b2")],
            deletes: vec![delete("c")],
            ..Default::default()
        };
        write(&db, &request, 1).await.unwrap();

        let mut records = Vec::new();
        let mut record = GetResponse::default();
        while it.is_valid() {
            it.record(&mut record).unwrap();
            let key = text(record.key.as_deref().unwrap());
            records.push(format!("{key}={}", value_of(&record)));
            it.next().await.unwrap();
        }
        assert_eq!(records, ["a=a", "b=b", "c=c"]);
        let records = range_scan(&db, &scan_range("a", "z")).await;
        assert_eq!(keys_of(&records), ["a", "b", "b2"]);
        db.close().await.unwrap();
    });
}

/// A range scan fails when a read of the store fails, rather than end early:
/// its answer would miss the records after the failure. Go returns the
/// failure when the iterator closes. The simulated filesystem fails each of
/// the operations of the scan in turn, from a cache that is empty, on a table
/// of the records that the opening of the database doesn't read. Not in the Go
/// tests.
#[test]
fn test_db_range_scan_fails_when_read_fails() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        for key in ["a", "b", "c"] {
            put_raw(&db, key.as_bytes(), &entry_of(key)).await;
        }
        db.kv.flush().await.unwrap();
        flush_notification_batch(&db).await;
        db.close().await.unwrap();

        let bytes = scan_range("a", "z").encode_to_vec();
        let view = RangeScanRequestView::decode_view(&bytes).unwrap();
        let mut failures = 0;
        for n in 1.. {
            let db = Db::open(&stores.cold_factory(), NAMESPACE, 1, None)
                .await
                .unwrap();
            let ops = stores.fs.ops();
            stores.fs.fail_at(n);
            let scanned = scan_keys(&db, &view).await;
            stores.fs.stop_failing();
            let failed = stores.fs.ops() - ops >= n;
            match scanned {
                Ok(keys) => assert_eq!(keys, ["a", "b", "c"], "{n}"),
                Err(err) => {
                    assert!(err.to_string().contains("simulated failure"), "{n}: {err}");
                    failures += 1;
                }
            }
            db.close().await.unwrap();
            if !failed {
                break;
            }
        }
        assert!(failures > 0);
    });
}

/// The notification batches are not entries: a range scan of the internal
/// keys returns them as they are stored, with the version of an empty entry.
#[test]
fn test_db_range_scan_returns_notifications_as_stored() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        write(&db, &puts(vec![put("a", "v")]), 0).await.unwrap();

        let request = RangeScanRequest {
            include_internal_keys: true,
            ..scan_range("__oxia/notifications/", "__oxia/notifications0")
        };
        let records = range_scan(&db, &request).await;
        assert_eq!(records.len(), 1);
        let key = records[0].key.as_deref().unwrap();
        assert_eq!(records[0].value, stored_value(&db, key).await);
        assert_eq!(records[0].version.as_option(), Some(&Version::default()));
        db.close().await.unwrap();
    });
}

/// A range scan returns as stored a record whose key starts as the keys of the
/// notification batches do, but without their slash: Go's scan matches them
/// that way, where its other reads match the slash too. Not in the Go tests.
#[test]
fn test_db_range_scan_matches_notifications_without_slash() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let key = "__oxia/notificationsx";
        write(&db, &puts(vec![put(key, "v")]), 0).await.unwrap();

        let request = RangeScanRequest {
            include_internal_keys: true,
            ..scan_range(key, "__oxia/notificationsy")
        };
        let records = range_scan(&db, &request).await;
        assert_eq!(keys_of(&records), [key]);
        let stored = stored_value(&db, key.as_bytes()).await.unwrap();
        assert_ne!(stored, b"v");
        assert_eq!(records[0].value, Some(stored));
        assert_eq!(records[0].version.as_option(), Some(&Version::default()));
        db.close().await.unwrap();
    });
}

/// A range scan of a record that doesn't decode fails at the record.
#[test]
fn test_db_range_scan_fails_on_corrupted_record() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        put_raw(&db, b"a", &[0xff]).await;

        let bytes = scan_range("a", "b").encode_to_vec();
        let view = RangeScanRequestView::decode_view(&bytes).unwrap();
        let it = db.range_scan(&view).await.unwrap();
        assert!(it.is_valid());
        let err = it.record(&mut GetResponse::default()).unwrap_err();
        assert!(
            matches!(&err, DbError::CorruptedRecord { key, .. } if key == b"a"),
            "{err}"
        );
        db.close().await.unwrap();
    });
}

/// Once the response has grown, the read of a record of a range scan allocates
/// nothing (D39), but for two records: the one with a client identity after
/// one without, as the response can't keep a buffer in a field that is unset,
/// and the one with a secondary index, whose view allocates the list of them.
/// A reused response says what a new one does. The steps are those of the
/// store's iterator, which `test_key_iter_allocations` counts. Not in the Go
/// tests.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_db_range_scan_allocations() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let request = puts(vec![
            put("a", "0"),
            PutRequest {
                client_identity: Some(b"client".to_vec()),
                ..put("b", "1")
            },
            PutRequest {
                secondary_indexes: vec![index("idx", "s")],
                ..put("c", "2")
            },
            put("d", "3"),
        ]);
        write(&db, &request, 0).await.unwrap();

        let records = range_scan(&db, &scan_range("a", "e")).await;
        let bytes = scan_range("a", "e").encode_to_vec();
        let view = RangeScanRequestView::decode_view(&bytes).unwrap();
        let mut response = GetResponse::default();
        let mut counts = Vec::new();
        for _ in 0..2 {
            counts.clear();
            let mut it = db.range_scan(&view).await.unwrap();
            for record in &records {
                let (n, read) = allocated_bytes(|| it.record(&mut response));
                read.unwrap();
                assert_eq!(&response, record);
                counts.push(n);
                it.next().await.unwrap();
            }
            assert!(!it.is_valid());
        }
        // The identity, of 6 bytes, and the list of the index views: a few
        // hundred bytes
        let allowed = [0..=0, 1..=8, 1..=256, 0..=0];
        assert!(
            counts.iter().zip(&allowed).all(|(n, r)| r.contains(n)),
            "{counts:?}"
        );

        // A prefix iterator reads a record with a lookup, into a buffer that
        // it keeps. Once that has grown, a record allocates what it does in a
        // range scan, and a key without a record nothing. The record after it,
        // "a", allocates its value again: KEY_NOT_FOUND unsets the value
        let mut it = db.key_prefix_iterator(b"", b"").unwrap();
        let mut counts = Vec::new();
        for _ in 0..2 {
            counts.clear();
            for key in [b"a", b"b", b"c", b"d", b"x"] {
                let (n, read) =
                    allocated_bytes(|| poll_now(it.record(key, b"s", true, &mut response)));
                assert!(matches!(read, Poll::Ready(Ok(()))));
                counts.push(n);
            }
        }
        let allowed = [1..=8, 1..=8, 1..=256, 0..=0, 0..=0];
        assert!(
            counts.iter().zip(&allowed).all(|(n, r)| r.contains(n)),
            "{counts:?}"
        );
        db.close().await.unwrap();
    });
}

/// Not in the Go tests: the statistics count the reads as Go's do, a record
/// that an iterator of a prefix reads as a get, and the operations of the
/// writes applied.
#[test]
fn test_db_stats() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let request = WriteRequest {
            puts: vec![put("a", "0"), put("p/1", "1")],
            deletes: vec![delete("b")],
            delete_ranges: vec![delete_range("x", "y")],
            ..Default::default()
        };
        write(&db, &request, 0).await.unwrap();

        get(&db, &get_value("a")).await.unwrap();
        list(&db, &ListRequest::default()).await;
        range_scan(&db, &RangeScanRequest::default()).await;
        let mut it = db.key_prefix_iterator(b"p/", b"").unwrap();
        it.seek_ge(b"p/").await.unwrap();
        it.record(b"a", b"", false, &mut GetResponse::default())
            .await
            .unwrap();
        db.list_prefix(b"p/", b"").unwrap();

        let stats = db.stats().await;
        assert!(stats.db_size_bytes > 0);
        assert_eq!(stats.read_ops_total, 5);
        assert_eq!(stats.write_ops_total, 4);
        assert!(!stats.split_filter_pending);
        db.close().await.unwrap();
    });
}

/// The statistics don't fail, as Go's: a size that the walk of the files
/// can't read is 0.
#[test]
fn test_db_stats_without_the_size_of_the_files() {
    on_disk("db-stats", async |factory, fs| {
        let db = Db::open(&factory, NAMESPACE, 1, Some(Encoder::Natural))
            .await
            .unwrap();
        let request = WriteRequest {
            puts: vec![put("a", "0")],
            ..Default::default()
        };
        write(&db, &request, 0).await.unwrap();
        fs.fail_when(|op, _| op == Op::DiskUsage);
        let stats = db.stats().await;
        assert_eq!(stats.db_size_bytes, 0);
        assert_eq!(stats.write_ops_total, 1);
        fs.heal();
        db.close().await.unwrap();
    });
}

/// A prefix iterator moves over the keys with its prefix, and reads the record
/// of any key as a get with EQUAL finds it when the iterator was made, with the
/// keys of the entry of the index that points to it. Go reads them through the
/// gets and the scans of the indexes, in the leader's tests. Not in the Go
/// tests.
#[test]
fn test_db_key_prefix_iterator() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let request = puts(vec![
            put("a", "0"),
            put("p/1", "1"),
            put("p/2", "2"),
            put("q", "3"),
        ]);
        write(&db, &request, 0).await.unwrap();

        let mut it = db.key_prefix_iterator(b"p/", b"").unwrap();
        assert!(!it.is_valid());
        assert!(it.seek_ge(b"p/").await.unwrap());
        assert_eq!(it.key(), b"p/1");
        assert!(it.next().await.unwrap());
        assert_eq!(it.key(), b"p/2");
        assert!(!it.next().await.unwrap());
        assert!(it.seek_lt(b"q").await.unwrap());
        assert_eq!(it.key(), b"p/2");
        assert!(it.prev().await.unwrap());
        assert_eq!(it.key(), b"p/1");
        assert!(!it.prev().await.unwrap());
        assert!(it.seek_ge(b"p/1").await.unwrap());

        let requests = [
            get_value("a"),
            get_by("q", KeyComparisonType::EQUAL),
            get_value("missing"),
        ];
        let mut expected = Vec::new();
        for request in &requests {
            expected.push(get(&db, request).await.unwrap());
        }
        let request = WriteRequest {
            puts: vec![put("a", "new"), put("missing", "4")],
            deletes: vec![delete("q")],
            ..Default::default()
        };
        write(&db, &request, 1).await.unwrap();

        let mut response = GetResponse::default();
        for (request, mut expected) in requests.iter().zip(expected) {
            // With the keys of the entry of the index, found or not
            expected.key = Some(request.key.to_vec());
            expected.secondary_index_key = Some(b"s".to_vec());
            it.record(&request.key, b"s", request.include_value, &mut response)
                .await
                .unwrap();
            assert_eq!(response, expected, "{request:?}");
        }
        assert_eq!(it.key(), b"p/1");
        db.close().await.unwrap();
    });
}

/// A record that the iterator fails to read fails, rather than be found
/// missing. Go makes the table of the record unreadable; the simulated
/// filesystem fails each of the operations of the read in turn, from a cache
/// that is empty, on a table of the record that the opening of the database
/// doesn't read.
#[test]
fn test_prefix_iterator_record_fails_on_read_error() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        put_raw(&db, b"a", &entry_of("v")).await;
        db.kv.flush().await.unwrap();
        flush_notification_batch(&db).await;
        db.close().await.unwrap();

        let mut failures = 0;
        for n in 1.. {
            let db = Db::open(&stores.cold_factory(), NAMESPACE, 1, None)
                .await
                .unwrap();
            let mut it = db.key_prefix_iterator(b"", b"").unwrap();
            let mut response = GetResponse::default();
            let ops = stores.fs.ops();
            stores.fs.fail_at(n);
            let read = it.record(b"a", b"s", true, &mut response).await;
            stores.fs.stop_failing();
            let failed = stores.fs.ops() - ops >= n;
            match read {
                Ok(()) => assert_eq!(value_of(&response), "v", "{n}"),
                Err(err) => {
                    assert!(err.to_string().contains("simulated failure"), "{n}: {err}");
                    failures += 1;
                }
            }
            drop(it);
            db.close().await.unwrap();
            if !failed {
                break;
            }
        }
        assert!(failures > 0);
    });
}

/// The commit offset is the offset of the last write applied, or none before
/// the first.
#[test]
fn test_db_read_commit_offset() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        assert_eq!(db.read_commit_offset().await.unwrap(), INVALID_OFFSET);
        write(&db, &puts(vec![put("a", "a")]), 13).await.unwrap();
        assert_eq!(db.read_commit_offset().await.unwrap(), 13);
        db.close().await.unwrap();
    });
}

/// An entry of the Go databases.
enum GoldenEntry {
    Control(ControlRequest),
    Write(WriteRequest),
}

/// The entries of the Go databases, as Go's `goldenEntries`, each with whether
/// the database is flushed after it. The last two are left to the last flush,
/// whose table shadows records of the earlier ones: an overwrite of
/// "/a", the deletion of "/a/b", and the deletion of a range of more keys than
/// are deleted one by one.
fn golden_entries() -> Vec<(GoldenEntry, bool)> {
    let ranged = (0..=DELETE_RANGE_THRESHOLD)
        .map(|i| put(format!("/range/{i:03}"), format!("range-{i}")))
        .collect();
    vec![
        (
            GoldenEntry::Control(feature_enable(&feature::SUPPORTED)),
            false,
        ),
        (
            GoldenEntry::Write(puts(vec![
                put("/a", "a-1"),
                put("/a/b", "a/b"),
                PutRequest {
                    partition_key: Some(b"p".to_vec()),
                    client_identity: Some(b"client".to_vec()),
                    ..put("/a/b/c", "a/b/c")
                },
                put("/a//", "a//"),
                put("b", "b"),
                // Not valid UTF-8: a key can be any bytes
                put(b"/\x80", "invalid"),
                PutRequest {
                    partition_key: Some(b"p".to_vec()),
                    sequence_key_delta: vec![1],
                    ..put("/seq", "seq")
                },
            ])),
            true,
        ),
        (GoldenEntry::Write(puts(ranged)), true),
        (
            GoldenEntry::Write(WriteRequest {
                puts: vec![put("/a", "a-2")],
                deletes: vec![delete("/a/b")],
                delete_ranges: vec![delete_range("/range/", "/range/~")],
                ..Default::default()
            }),
            false,
        ),
        (GoldenEntry::Write(puts(vec![put("/c", "c")])), false),
    ]
}

/// The options of the term that the Go databases record after their entries:
/// those that `ToDbOption` takes from a new term of the shard's key sorting
/// with every feature.
fn golden_term_options(encoder: Encoder) -> TermOptions {
    let key_sorting = match encoder {
        Encoder::Hierarchical => KeySortingType::HIERARCHICAL,
        Encoder::Natural => KeySortingType::NATURAL,
    };
    let request = NewTermOptions {
        enable_notifications: true,
        key_sorting: key_sorting.into(),
        features: feature::SUPPORTED
            .iter()
            .map(|&feature| feature.into())
            .collect(),
        ..Default::default()
    };
    let bytes = request.encode_to_vec();
    let view = NewTermOptionsView::decode_view(&bytes).unwrap();
    TermOptions::of_new_term(Some(&view))
}

/// The stores of a test, on a simulated filesystem.
pub(crate) struct Stores {
    pub(crate) factory: Factory<SimFs>,
    pub(crate) fs: SimFs,
    pub(crate) runtime: Runtime,
    pub(crate) env: StoreEnv<SimFs>,
    options: FactoryOptions,
}

pub(crate) async fn assert_read_failures<T: PartialEq + std::fmt::Debug>(
    stores: &Stores,
    read: impl AsyncFn(&Db<SimFs>) -> Result<T, DbError>,
) {
    let open = async || {
        Db::open(&stores.cold_factory(), NAMESPACE, 1, None)
            .await
            .unwrap()
    };
    let db = open().await;
    let expected = read(&db).await.unwrap();
    db.close().await.unwrap();

    let mut failures = 0;
    for n in 1.. {
        let db = open().await;
        let ops = stores.fs.ops();
        stores.fs.fail_at(n);
        let result = read(&db).await;
        stores.fs.stop_failing();
        let failed = stores.fs.ops() - ops >= n;
        match result {
            Ok(found) => assert_eq!(found, expected, "{n}"),
            Err(err) => {
                assert!(err.to_string().contains("simulated failure"), "{n}: {err}");
                failures += 1;
            }
        }
        db.close().await.unwrap();
        if !failed {
            break;
        }
    }
    assert!(failures > 0);
}

impl Stores {
    /// Opens the database of shard 1, with `encoder`.
    pub(crate) async fn open(&self, encoder: Encoder) -> Db<SimFs> {
        Db::open(&self.factory, NAMESPACE, 1, Some(encoder))
            .await
            .unwrap()
    }

    /// A factory of its own over the same files, whose caches are empty: the
    /// reads of its stores wait on the disk, and fail when it fails.
    pub(crate) fn cold_factory(&self) -> Factory<SimFs> {
        Factory::new(self.env.clone(), self.options.clone())
    }
}

/// Runs `test` in a simulation, on stores with the options of Go's
/// `NewFactoryOptionsForTest`: without a log of their own, since the data
/// server's log holds the writes. A commit reads and writes no file.
pub(crate) fn simulate<T>(test: impl AsyncFnOnce(Stores) -> T) -> T {
    simulate_stores(false, test)
}

/// Runs `test` in a simulation, on stores that keep a log of their writes: a
/// failure of the filesystem fails a commit.
pub(crate) fn simulate_with_wal<T>(test: impl AsyncFnOnce(Stores) -> T) -> T {
    simulate_stores(true, test)
}

/// Runs `test` in a simulation, on stores that keep a log of their writes if
/// `use_wal`, as [`simulate_with_wal`], or else as [`simulate`].
pub(crate) fn simulate_stores<T>(use_wal: bool, test: impl AsyncFnOnce(Stores) -> T) -> T {
    let simulation = Simulation::new(1);
    let fs = SimFs::new();
    let env = StoreEnv::new(fs.clone(), simulation.runtime());
    let options = FactoryOptions {
        data_dir: "data".into(),
        cache_size_mb: 1,
        use_wal,
        sync_data: use_wal,
    };
    let stores = Stores {
        factory: Factory::new(env.clone(), options.clone()),
        fs,
        runtime: simulation.runtime(),
        env,
        options,
    };
    simulation.block_on(test(stores))
}

/// Applies `request` at `offset`, at the time `timestamp`, with `callback`,
/// and returns its response.
pub(crate) async fn write_with<F: Fs + 'static>(
    db: &Db<F>,
    request: &WriteRequest,
    offset: i64,
    timestamp: u64,
    callback: &mut impl UpdateCallback,
) -> Result<WriteResponse, DbError> {
    let bytes = request.encode_to_vec();
    let view = WriteRequestView::decode_view(&bytes).unwrap();
    let mut response = WriteResponse::default();
    db.process_write(view, offset, timestamp, callback, &mut response)
        .await?;
    Ok(response)
}

/// Applies `request` at `offset`, at the time 0, with the no-op callback.
pub(crate) async fn write<F: Fs + 'static>(
    db: &Db<F>,
    request: &WriteRequest,
    offset: i64,
) -> Result<WriteResponse, DbError> {
    write_with(db, request, offset, 0, &mut NoOpCallback).await
}

/// Applies the control request `request` at `offset`, at the time `timestamp`.
async fn control_at(
    db: &Db<SimFs>,
    request: &ControlRequest,
    offset: i64,
    timestamp: u64,
) -> Result<Checksum, DbError> {
    let bytes = request.encode_to_vec();
    let view = ControlRequestView::decode_view(&bytes).unwrap();
    db.process_control_request(view, offset, timestamp, &mut NoOpCallback)
        .await
}

/// Enables `features` with a control request at `offset`.
async fn enable_features(
    db: &Db<SimFs>,
    features: &[Feature],
    offset: i64,
) -> Result<Checksum, DbError> {
    control_at(db, &feature_enable(features), offset, 0).await
}

/// The control request that enables `features`.
pub(crate) fn feature_enable(features: &[Feature]) -> ControlRequest {
    let features = features.iter().map(|&feature| feature.into()).collect();
    ControlRequest {
        value: FeatureEnableRequest {
            features,
            ..Default::default()
        }
        .into(),
        ..Default::default()
    }
}

/// Reads what `request` asks for.
pub(crate) async fn get(db: &Db<SimFs>, request: &GetRequest) -> Result<GetResponse, DbError> {
    let bytes = request.encode_to_vec();
    let view = GetRequestView::decode_view(&bytes).unwrap();
    let mut response = GetResponse::default();
    db.get(&view, &mut GetBuf::new(), &mut response).await?;
    Ok(response)
}

/// The request of the record of `key`, with its value.
pub(crate) fn get_value(key: &str) -> GetRequest {
    GetRequest {
        key: key.into(),
        include_value: true,
        ..Default::default()
    }
}

/// The request of the record that `comparison` finds from `key`.
fn get_by(key: &str, comparison: KeyComparisonType) -> GetRequest {
    GetRequest {
        key: key.into(),
        comparison_type: comparison.into(),
        ..Default::default()
    }
}

/// The status of the record of `key`.
pub(crate) async fn status_of(db: &Db<SimFs>, key: &str) -> Status {
    let response = get(db, &get_by(key, KeyComparisonType::EQUAL))
        .await
        .unwrap();
    response.status.as_known().unwrap()
}

/// The keys that `request` lists, as text.
pub(crate) async fn list(db: &Db<SimFs>, request: &ListRequest) -> Vec<String> {
    let bytes = request.encode_to_vec();
    let view = ListRequestView::decode_view(&bytes).unwrap();
    let mut it = db.list(&view).await.unwrap();
    let mut keys = Vec::new();
    while it.is_valid() {
        keys.push(text(it.key()));
        it.next().await.unwrap();
    }
    keys
}

/// The keys of the database, as the request of a list without its bounds
/// lists them.
async fn list_all(db: &Db<SimFs>) -> Vec<String> {
    list(db, &ListRequest::default()).await
}

/// The request of a list of the keys from `start` up to `end`.
fn list_range(start: &str, end: &str) -> ListRequest {
    ListRequest {
        start_inclusive: start.into(),
        end_exclusive: end.into(),
        ..Default::default()
    }
}

/// The records that `request` scans.
pub(crate) async fn range_scan(db: &Db<SimFs>, request: &RangeScanRequest) -> Vec<GetResponse> {
    let bytes = request.encode_to_vec();
    let view = RangeScanRequestView::decode_view(&bytes).unwrap();
    let mut it = db.range_scan(&view).await.unwrap();
    let mut records = Vec::new();
    while it.is_valid() {
        let mut record = GetResponse::default();
        it.record(&mut record).unwrap();
        records.push(record);
        it.next().await.unwrap();
    }
    records
}

/// The keys of the records that `request` scans, as text, or the error of the
/// scan.
async fn scan_keys(
    db: &Db<SimFs>,
    request: &RangeScanRequestView<'_>,
) -> Result<Vec<String>, DbError> {
    let mut it = db.range_scan(request).await?;
    let mut record = GetResponse::default();
    let mut keys = Vec::new();
    while it.is_valid() {
        it.record(&mut record)?;
        keys.push(text(record.key.as_deref().unwrap()));
        it.next().await?;
    }
    Ok(keys)
}

/// The request of a range scan of the records from `start` up to `end`.
fn scan_range(start: &str, end: &str) -> RangeScanRequest {
    RangeScanRequest {
        start_inclusive: start.into(),
        end_exclusive: end.into(),
        ..Default::default()
    }
}

/// The keys of `records`, as text.
fn keys_of(records: &[GetResponse]) -> Vec<String> {
    let keys = records.iter().map(|record| record.key.as_deref().unwrap());
    keys.map(text).collect()
}

/// The value of `record`, as text.
fn value_of(record: &GetResponse) -> String {
    text(record.value.as_deref().unwrap())
}

/// The status of each put of `response`, with the version id and the
/// modifications count of the put if it has a version.
fn put_results(response: &WriteResponse) -> Vec<(Status, Option<(i64, i64)>)> {
    let result = |put: &PutResponse| {
        let version = put.version.as_option();
        let version = version.map(|version| (version.version_id, version.modifications_count));
        (status(put.status), version)
    };
    response.puts.iter().map(result).collect()
}

/// The status of each put of `response`.
pub(crate) fn put_statuses(response: &WriteResponse) -> Vec<Status> {
    response.puts.iter().map(|put| status(put.status)).collect()
}

/// The status of each deletion of `response`.
fn delete_statuses(response: &WriteResponse) -> Vec<Status> {
    response
        .deletes
        .iter()
        .map(|delete| status(delete.status))
        .collect()
}

/// The status of each range deletion of `response`.
pub(crate) fn delete_range_statuses(response: &WriteResponse) -> Vec<Status> {
    response
        .delete_ranges
        .iter()
        .map(|range| status(range.status))
        .collect()
}

/// `status`, which is a known one.
pub(crate) fn status(status: EnumValue<Status>) -> Status {
    status.as_known().unwrap()
}

pub(crate) fn puts(puts: Vec<PutRequest>) -> WriteRequest {
    WriteRequest {
        puts,
        ..Default::default()
    }
}

pub(crate) fn put(key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> PutRequest {
    PutRequest {
        key: key.as_ref().to_vec(),
        value: value.as_ref().to_vec(),
        ..Default::default()
    }
}

/// A put of the value "0" whose key the sequence of `key` generates, with
/// the partition key "x".
fn sequential(key: &str, deltas: &[u64]) -> PutRequest {
    PutRequest {
        partition_key: Some(b"x".to_vec()),
        sequence_key_delta: deltas.to_vec(),
        ..put(key, "0")
    }
}

/// Applies the write of the sequential put `put` at `offset`, and returns the
/// key that the put generated, or why the write was rejected.
async fn sequential_key(db: &Db<SimFs>, put: PutRequest, offset: i64) -> Result<String, Rejection> {
    match write(db, &puts(vec![put]), offset).await {
        Ok(response) => {
            assert_eq!(status(response.puts[0].status), Status::OK);
            Ok(text(response.puts[0].key.as_deref().unwrap()))
        }
        Err(DbError::WriteRejected(rejection)) => Err(rejection),
        Err(err) => panic!("{err}"),
    }
}

/// The key of the sequence of `prefix` with `values`.
fn seq_key(prefix: &str, values: &[u64]) -> String {
    values.iter().fold(prefix.to_string(), |key, value| {
        format!("{key}-{value:020}")
    })
}

/// `key`, or an empty key if its sequential put was rejected for its key.
fn key_or_empty(key: Result<String, Rejection>) -> String {
    match key {
        Ok(key) => key,
        Err(Rejection::InvalidSequentialKey(_)) => String::new(),
        Err(rejection) => panic!("{rejection}"),
    }
}

pub(crate) fn delete(key: &str) -> DeleteRequest {
    DeleteRequest {
        key: key.into(),
        ..Default::default()
    }
}

pub(crate) fn delete_range(start: &str, end: &str) -> DeleteRangeRequest {
    DeleteRangeRequest {
        start_inclusive: start.into(),
        end_exclusive: end.into(),
        ..Default::default()
    }
}

/// The secondary index `name` of a put, with the key `key`.
pub(crate) fn index(name: &str, key: &str) -> SecondaryIndex {
    SecondaryIndex {
        index_name: name.into(),
        secondary_key: key.into(),
        ..Default::default()
    }
}

/// Puts `value` in `key` as it is, past the database, as Go's `putRawKey`.
pub(crate) async fn put_raw(db: &Db<SimFs>, key: &[u8], value: &[u8]) {
    let mut batch = db.kv.write_batch();
    batch.put(key, value).unwrap();
    batch.commit().await.unwrap();
}

/// The bytes of a storage entry that holds `value`, as Go's `marshalEntry`.
pub(crate) fn entry_of(value: &str) -> Vec<u8> {
    StorageEntry {
        value: value.into(),
        ..Default::default()
    }
    .encode_to_vec()
}

/// Every record of the store, internal ones included, with its value as it
/// is stored, in the order of the store.
pub(crate) async fn dump(db: &Db<SimFs>) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut it = db
        .kv
        .range_scan(b"", b"", IteratorOpts::SHOW_INTERNAL_KEYS)
        .await
        .unwrap();
    let mut records = Vec::new();
    while it.is_valid() {
        records.push((it.key().to_vec(), it.value().to_vec()));
        it.next().await.unwrap();
    }
    records
}

/// Records a notification batch in a table of its own, after the tables of
/// the records that a test reads: opening the database reads the last batch,
/// rather than a block of those records, which stay out of its cache.
async fn flush_notification_batch(db: &Db<SimFs>) {
    write(db, &WriteRequest::default(), 0).await.unwrap();
    db.kv.flush().await.unwrap();
}

/// Whether the store holds `key`, as Go's `keyExists`.
pub(crate) async fn key_exists(db: &Db<SimFs>, key: &[u8]) -> bool {
    stored_value(db, key).await.is_some()
}

/// The value of `key` as it is stored, or `None` if the store doesn't hold
/// it.
pub(crate) async fn stored_value(db: &Db<SimFs>, key: &[u8]) -> Option<Vec<u8>> {
    let opts = IteratorOpts::SHOW_INTERNAL_KEYS;
    let mut buf = GetBuf::new();
    let found = db
        .kv
        .get(key, Comparison::Equal, opts, &mut buf)
        .await
        .unwrap();
    found.then(|| buf.value().to_vec())
}

/// Polls `future` once: a read that the cache serves, and a commit without a
/// log, complete without waiting.
pub(crate) fn poll_now<F: Future>(future: F) -> Poll<F::Output> {
    pin!(future).poll(&mut Context::from_waker(Waker::noop()))
}

/// The notification batch that the write at `offset` recorded, if it is
/// stored, as Go's `readNotificationBatch`.
pub(crate) async fn notification_batch(db: &Db<SimFs>, offset: i64) -> Option<NotificationBatch> {
    let mut buf = GetBuf::new();
    let opts = IteratorOpts::SHOW_INTERNAL_KEYS;
    let key = batch_key(offset);
    let found = db
        .kv
        .get(&key, Comparison::Equal, opts, &mut buf)
        .await
        .unwrap();
    found.then(|| NotificationBatch::decode_from_slice(buf.value()).unwrap())
}

/// The key of the notification batch of the write at `offset`.
pub(crate) fn batch_key(offset: i64) -> Vec<u8> {
    let mut key = Vec::new();
    notification_key(offset, &mut key);
    key
}

/// A notification of a batch: its key, type, version id and range end.
type NotificationOf = (String, NotificationType, Option<i64>, Option<String>);

/// The shard, the offset and the time of `batch`, then its notifications.
fn summary(batch: &NotificationBatch) -> (i64, i64, u64, Vec<NotificationOf>) {
    let notification = |entry: &NotificationEntry| {
        let key = text(entry.key.as_deref().unwrap_or_default());
        let notification = &entry.value;
        let range_last = notification.key_range_last.as_deref().map(text);
        let kind = notification.r#type.as_known().unwrap();
        (key, kind, notification.version_id, range_last)
    };
    let notifications = batch.notifications.iter().map(notification).collect();
    (batch.shard, batch.offset, batch.timestamp, notifications)
}

/// The offset of the first notification batch retained, or -1 if none is, as
/// Go's `firstNotification`: it reads from the batch after the last one that
/// the retention deleted, which waits once every batch is deleted.
pub(crate) async fn first_notification(db: &Db<SimFs>) -> i64 {
    let mut reader = db.notifications_reader(db.trimmed_notifications_offset() + 1);
    match read_notifications(db, &mut reader).await.unwrap() {
        Some(batches) => batches[0].offset,
        None => -1,
    }
}

/// Reads the next batches of `reader` as Go's `ReadNextNotifications` does,
/// and decodes them as the clients get them, as Go's `readNotifications`, or
/// returns `None` where that read waits, rather than wait.
pub(crate) async fn read_notifications(
    db: &Db<SimFs>,
    reader: &mut NotificationsReader,
) -> Result<Option<Vec<NotificationBatch>>, DbError> {
    let mut batches = NotificationBatches::default();
    loop {
        match poll_now(reader.wait()) {
            Poll::Pending => return Ok(None),
            Poll::Ready(waited) => waited?,
        }
        if db.read_next_notifications(reader, &mut batches).await? {
            break;
        }
    }
    let decoded = batches
        .iter()
        .map(|(offset, bytes)| {
            let batch = NotificationBatch::decode_from_slice(bytes).unwrap();
            assert_eq!(batch.offset, offset);
            batch
        })
        .collect();
    Ok(Some(decoded))
}

/// The offsets of `batches`.
pub(crate) fn offsets(batches: &[NotificationBatch]) -> Vec<i64> {
    batches.iter().map(|batch| batch.offset).collect()
}

/// Applies at `offset` a put of the key `k<offset>`, as Go's
/// `writeNotification`.
pub(crate) async fn write_notification(db: &Db<SimFs>, offset: i64) {
    let request = puts(vec![put(format!("k{offset}"), "v")]);
    write(db, &request, offset).await.unwrap();
}

/// The keys of the notifications of `batch`, as text.
pub(crate) fn notification_keys(batch: &NotificationBatch) -> Vec<String> {
    batch
        .notifications
        .iter()
        .map(|entry| text(entry.key.as_deref().unwrap_or_default()))
        .collect()
}

/// The notification of `key` in `batch`.
fn find_notification<'a>(batch: &'a NotificationBatch, key: &str) -> Option<&'a Notification> {
    let entry = batch
        .notifications
        .iter()
        .find(|entry| entry.key.as_deref() == Some(key.as_bytes()))?;
    Some(&entry.value)
}

/// A callback that runs the hooks of a test, and otherwise does nothing, as
/// the no-op callback.
pub(crate) struct FakeCallback {
    validate_put: fn(&PutRequestView<'_>, Features) -> Status,
    on_put: fn(&[u8]) -> Result<Status, DbError>,
    on_delete: fn(&[u8]) -> Result<(), DbError>,
    /// How many deletions it ran on.
    deletes: usize,
}

impl Default for FakeCallback {
    fn default() -> Self {
        FakeCallback {
            validate_put: |_, _| Status::OK,
            on_put: |_| Ok(Status::OK),
            on_delete: |_| Ok(()),
            deletes: 0,
        }
    }
}

/// The key that Go's `FailureCallback` fails the writes of.
pub(crate) const FAILURE_KEY: &str = "failure";

impl FakeCallback {
    /// The callback of Go's `FailureCallback`: it fails the puts with a
    /// secondary index whose name has a "/", once the feature that validates
    /// the names is enabled, and the puts and the deletions of
    /// [`FAILURE_KEY`].
    pub(crate) fn failure() -> Self {
        FakeCallback {
            validate_put: |put, features| {
                let invalid = put
                    .secondary_indexes
                    .iter()
                    .any(|index| index.index_name.contains(&b'/'));
                if invalid && features.contains(Feature::FEATURE_SECONDARY_INDEX_NAME_VALIDATION) {
                    Status::INVALID_ARGUMENT
                } else {
                    Status::OK
                }
            },
            on_put: |key| match key == FAILURE_KEY.as_bytes() {
                true => Err(injected_failure(key)),
                false => Ok(Status::OK),
            },
            on_delete: |key| match key == FAILURE_KEY.as_bytes() {
                true => Err(injected_failure(key)),
                false => Ok(()),
            },
            ..Default::default()
        }
    }
}

impl UpdateCallback for FakeCallback {
    fn validate_put(&self, put: &PutRequestView<'_>, features: Features) -> Status {
        (self.validate_put)(put, features)
    }

    async fn on_put<F: Fs>(
        &mut self,
        _: &mut WriteBatch<'_, F>,
        _: &mut Notifications,
        key: &[u8],
        _: &PutRequestView<'_>,
        _: Option<&StorageEntryView<'_>>,
        _: Features,
    ) -> Result<Status, DbError> {
        (self.on_put)(key)
    }

    async fn on_delete<F: Fs>(
        &mut self,
        _: &mut WriteBatch<'_, F>,
        _: &mut Notifications,
        key: &[u8],
        _: &StorageEntryView<'_>,
        _: Features,
    ) -> Result<(), DbError> {
        self.deletes += 1;
        (self.on_delete)(key)
    }
}

/// The text that a subscriber of the tests logs: each writer that it makes
/// appends to it.
#[derive(Clone, Default)]
pub(crate) struct Logs(Arc<Mutex<Vec<u8>>>);

impl Logs {
    pub(crate) fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

impl io::Write for Logs {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// A waker that counts the times it wakes.
#[derive(Debug, Default)]
pub(crate) struct WakeCounter(AtomicUsize);

impl WakeCounter {
    pub(crate) fn count(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }
}

impl Wake for WakeCounter {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

/// The error that the fake callback injects: a record that it reads, at
/// `key`, is damaged, as the callbacks of the leader find one.
fn injected_failure(key: &[u8]) -> DbError {
    let source = StorageEntryView::decode_view(&[0xff]).unwrap_err();
    DbError::CorruptedRecord {
        key: key.to_vec(),
        source,
    }
}

/// The levels of the database in `dir` that hold tables, with how many each
/// holds, and its records, as roble reads them. It opens the database without
/// writing to it.
async fn read_database(dir: &Path) -> (Vec<(u32, usize)>, Vec<(Vec<u8>, Vec<u8>)>) {
    let db = roble::open_read_only(&DefaultEnv, dir, Options::new())
        .await
        .unwrap();
    let levels = db
        .levels()
        .unwrap()
        .into_iter()
        .filter(|level| !level.tables.is_empty())
        .map(|level| (level.level, level.tables.len()))
        .collect();
    let mut records = Vec::new();
    let mut scan = db.range(..).unwrap();
    scan.first().await.unwrap();
    while scan.is_valid() {
        records.push((scan.key().to_vec(), scan.value().to_vec()));
        scan.next().await.unwrap();
    }
    drop(scan);
    db.close().await.unwrap();
    (levels, records)
}

/// The records that Pebble reads from the Go database of `shard`: the key as
/// it is stored, the key that the Go encoder decodes it to, and the value.
fn go_records(shard: usize) -> Vec<(Vec<u8>, Vec<u8>, Vec<u8>)> {
    let list = Path::new(GO_DATABASES_DIR).join(format!("shard-{shard}.records"));
    fs::read_to_string(list)
        .unwrap()
        .lines()
        .map(|line| {
            let fields: Vec<Vec<u8>> = line.split(' ').map(unhex).collect();
            let [key, decoded, value] = fields.try_into().unwrap();
            (key, decoded, value)
        })
        .collect()
}

/// The log entries and the batches of the list `name` that the Go database
/// wrote: each entry, with the batch that the database commits as it applies it.
pub(crate) fn go_batches(name: &str) -> Vec<(Vec<u8>, Vec<u8>)> {
    fs::read_to_string(Path::new(GO_BATCHES_DIR).join(name))
        .unwrap()
        .lines()
        .map(|line| {
            let fields: Vec<Vec<u8>> = line.split(' ').map(unhex).collect();
            let [entry, batch] = fields.try_into().unwrap();
            (entry, batch)
        })
        .collect()
}

/// The key that `encoder` decodes `encoded` to, which it encodes back to the
/// same bytes.
pub(in crate::db) fn decode_key(encoder: Encoder, encoded: &[u8]) -> Vec<u8> {
    let key = encoder.decode(encoded, &mut Vec::new()).to_vec();
    let context = key.escape_ascii().to_string();
    assert_eq!(encoder.encode(&key, &mut Vec::new()), encoded, "{context}");
    key
}

/// The bytes that `hex` spells, two hexadecimal digits each.
fn unhex(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}

/// A key, or a value, as text: its ASCII, and its other bytes escaped.
pub(crate) fn text(bytes: &[u8]) -> String {
    bytes.escape_ascii().to_string()
}

struct Lcg(u64);

impl Lcg {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % bound
    }
}
