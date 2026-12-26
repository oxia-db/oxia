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

use buffa::Message;
use oxia_key::compare::Encoder;
use oxia_proto::proto::StorageEntry;
use oxia_rt::Runtime;
use roble::sim::SimFs;

use super::*;
use crate::kvstore::tests::kv_metric;
use crate::tests::{
    NAMESPACE, Stores, dump, entry_of, follow, notification_batch, open, put, put_raw, puts,
    record_term, simulate, stored_term, write_entry,
};
use crate::{Database, DatabaseReader, Db, INVALID_OFFSET};

/// A database without a term reads none, and reads back the term that it
/// records, with its configuration, after it opens again.
#[test]
fn test_db_update_term() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let none = Term::default();
        assert_eq!(db.reader().term(), none);

        let config = TermConfig {
            notifications_enabled: true,
            ..TermConfig::default()
        };
        record_term(&mut db, 1, &config, 0).await.unwrap();
        assert_eq!(db.reader().term(), recorded(1, &config));
        db.close().await.unwrap();

        let db = stores.open(Encoder::Natural).await;
        assert_eq!(db.reader().term(), recorded(1, &config));
        db.close().await.unwrap();
    });
}

/// The store is read for the term once, as the database opens: what the shard asks later costs no
/// read, which the metrics of the store count.
#[test]
fn a_database_reads_its_term_once() {
    simulate(async move |stores| {
        let mut db = open(&stores.factory, "term-reads", 1, None).await;
        let reads = || kv_metric("oxia_server_kv_read_ops_count_total", "term-reads");
        let opened = reads();
        assert!(opened > Some(0.0));
        let config = config(true, 0, &[]);
        for number in [1, 2] {
            record_term(&mut db, number, &config, 0).await.unwrap();
            assert_eq!(db.reader().term(), recorded(number, &config));
        }
        assert_eq!(reads(), opened);
        db.close().await.unwrap();
    });
}

/// The term is recorded as Go records it: in `__oxia/term`, in ASCII, and its
/// configuration in `__oxia/term-options`, in the JSON that Go's
/// `encoding/json` writes for it, which a run of Go gave for each case, each in
/// an entry with the version id of no put, created at the time of the update.
/// Not in the Go tests.
#[test]
fn test_db_update_term_records() {
    Runtime::block_on_compio(|runtime| async move {
        let cases = [
            (
                config(false, 0, &[]),
                r#"{"NotificationsEnabled":false,"KeySorting":0,"Features":null}"#,
            ),
            (
                config(true, 0, &[]),
                r#"{"NotificationsEnabled":true,"KeySorting":0,"Features":null}"#,
            ),
            (
                config(true, 0, &[1]),
                r#"{"NotificationsEnabled":true,"KeySorting":0,"Features":[1]}"#,
            ),
            (
                config(false, 0, &[1, 1, 3, 5, 999]),
                r#"{"NotificationsEnabled":false,"KeySorting":0,"Features":[1,1,3,5,999]}"#,
            ),
            (
                config(true, 2, &[1, 999]),
                r#"{"NotificationsEnabled":true,"KeySorting":2,"Features":[1,999]}"#,
            ),
        ];
        for (config, json) in cases {
            let stores = Stores::new(runtime.clone(), false);
            let mut db = stores.open(Encoder::Natural).await;
            record_term(&mut db, 12, &config, 1234).await.unwrap();
            let entry = |value: &[u8]| {
                StorageEntry {
                    value: value.to_vec(),
                    version_id: INVALID_OFFSET,
                    creation_timestamp: 1234,
                    modification_timestamp: 1234,
                    ..Default::default()
                }
                .encode_to_vec()
            };
            let records = [
                (b"__oxia/term".to_vec(), entry(b"12")),
                (b"__oxia/term-options".to_vec(), entry(json.as_bytes())),
            ];
            assert_eq!(dump(&db).await, records, "{json}");
            assert_eq!(db.reader().term(), recorded(12, &config), "{json}");
            db.close().await.unwrap();
        }
    })
    .expect("compio starts");
}

/// The features of a term are kept with it: a database that opens again reads
/// them back.
#[test]
fn test_db_update_term_pinned_features() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let config = NewTermConfig {
            notifications_enabled: true,
            features: vec![Feature::FEATURE_DB_CHECKSUM.into()],
            ..NewTermConfig::default()
        };
        record_term(&mut db, 4, &TermConfig::of_new_term(Some(&config)), 0)
            .await
            .unwrap();
        db.close().await.unwrap();

        let db = stores.open(Encoder::Natural).await;
        let term = db.reader().term();
        assert_eq!(term.number, 4);
        assert_eq!(term.config.features, [Feature::FEATURE_DB_CHECKSUM]);
        db.close().await.unwrap();
    });
}

/// A recorded term is durable: the store runs without a log of its own, and
/// the term is no entry of the data server's log, which would apply it again
/// after a crash. Not in the Go tests.
#[test]
fn test_db_update_term_survives_crash() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let config = config(true, 0, &[1]);
        record_term(&mut db, 3, &config, 0).await.unwrap();
        // Dropped without closing it, which would flush it
        drop(db);
        stores.fs.crash();

        let db = open(&stores.cold_factory(), NAMESPACE, 1, None).await;
        assert_eq!(db.reader().term(), recorded(3, &config));
        db.close().await.unwrap();
    });
}

/// A term whose update fails is recorded with its configuration or not at all, and
/// is recorded, durably, when it is updated again. Go fails each of the puts
/// into the batch, which fail only past 4 GiB in roble. The simulated
/// filesystem fails each of the operations of the update in turn: of the
/// commit, in the log of a store that keeps one, and of the flush. A store
/// whose MANIFEST failed records nothing more until it opens again, where Go
/// panics, through the logger it gives Pebble: the database opens again after
/// a crash, which keeps the term if the store's log or the flush made it
/// durable.
#[test]
fn test_db_update_term_fails_when_write_fails() {
    Runtime::block_on_compio(|runtime| async move {
        let config = config(true, 0, &[]);
        let none = Term::default();
        let recorded = recorded(5, &config);
        for use_wal in [false, true] {
            let mut failures = 0;
            for n in 1.. {
                let stores = Stores::new(runtime.clone(), use_wal);
                let name = format!("use_wal: {use_wal}, n: {n}");
                let mut db = stores.open(Encoder::Natural).await;
                let ops = stores.fs.ops();
                stores.fs.fail_at(n);
                let updated = record_term(&mut db, 5, &config, 0).await;
                stores.fs.stop_failing();
                let failed = stores.fs.ops() - ops >= n;
                let errored = updated.is_err();
                if let Err(err) = updated {
                    assert!(
                        err.to_string().contains("simulated failure"),
                        "{name}: {err}"
                    );
                    let read = stored_term(&db).await.unwrap();
                    assert!(read == none || read == recorded, "{name}: {read:?}");
                    drop(db);
                    stores.fs.crash();

                    db = open(&stores.cold_factory(), NAMESPACE, 1, None).await;
                    let read = db.reader().term();
                    assert!(read == none || read == recorded, "{name}: {read:?}");
                    record_term(&mut db, 5, &config, 0).await.unwrap();
                }
                assert_eq!(db.reader().term(), recorded, "{name}");
                assert_eq!(stored_term(&db).await.unwrap(), recorded, "{name}");
                drop(db);
                stores.fs.crash();

                let db = open(&stores.cold_factory(), NAMESPACE, 1, None).await;
                assert_eq!(db.reader().term(), recorded, "{name}");
                db.close().await.unwrap();
                failures += usize::from(errored);
                if !failed {
                    break;
                }
            }
            assert!(failures > 0, "use_wal: {use_wal}");
        }
    })
    .expect("compio starts");
}

/// The entries record notifications as the term says: from the change of the term on, and once the
/// database opens again. Without a term, they record none. Go's shard enables them itself, after
/// each update of the term, and after each open.
#[test]
fn a_term_enables_the_notifications_or_not() {
    simulate(async move |stores| {
        let open = async || {
            let encoder = Some(Encoder::Natural);
            stores.factory.open(NAMESPACE, 1, encoder).await.unwrap()
        };
        let notified = async |db: &mut Db<SimFs>| {
            let offset = db.reader().applied_offset() + 1;
            let entry = write_entry(offset, puts(vec![put("a", "v")]));
            follow(db, &entry).await.unwrap();
            notification_batch(db, offset).await.is_some()
        };
        let mut db = open().await;
        assert!(!notified(&mut db).await);
        db.close().await.unwrap();
        db = open().await;

        for (term, enabled) in [(1, true), (2, false), (3, true)] {
            let config = config(enabled, 0, &[]);
            record_term(&mut db, term, &config, 0).await.unwrap();
            assert_eq!(notified(&mut db).await, enabled, "{term}");
            db.close().await.unwrap();
            db = open().await;
            assert_eq!(notified(&mut db).await, enabled, "{term}, opened again");
        }
        // A term isn't an entry: the next one is the one after the last applied
        assert_eq!(db.reader().applied_offset(), 6);
        db.close().await.unwrap();
    });
}

/// A shard never goes back to an earlier term: it is refused, and changes nothing. The term that it
/// is in can be recorded again, with another configuration.
#[test]
fn a_term_before_the_recorded_one_is_refused() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let first = config(true, 0, &[]);
        record_term(&mut db, 5, &first, 0).await.unwrap();
        for term in [4, 0, INVALID_TERM] {
            let err = record_term(&mut db, term, &config(false, 0, &[]), 0).await;
            let err = err.unwrap_err();
            let refused = matches!(err, DbError::InvalidTerm { term: refused, recorded: 5 }
                if refused == term);
            assert!(refused, "{term}: {err}");
            assert_eq!(err.to_string(), "oxia: invalid term");
            assert_eq!(db.reader().term(), recorded(5, &first), "{term}");
            assert!(db.reader.inner.notifications_tracker.enabled(), "{term}");
        }

        let second = config(false, 0, &[1]);
        record_term(&mut db, 5, &second, 0).await.unwrap();
        assert_eq!(db.reader().term(), recorded(5, &second));
        assert!(!db.reader.inner.notifications_tracker.enabled());
        db.close().await.unwrap();
    });
}

/// A term recorded without a configuration, as the releases before it recorded
/// it, has the default one, whatever the records of the store hold: here, a
/// record before the internal keys, whose value reads as a configuration.
#[test]
fn test_db_read_term_without_options() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let value = r#"{"NotificationsEnabled":true}"#;
        put_raw(&db, b"a", &entry_of(value)).await;
        put_raw(&db, b"__oxia/term", &entry_of("5")).await;
        assert_eq!(
            stored_term(&db).await.unwrap(),
            recorded(5, &TermConfig::default())
        );
        db.close().await.unwrap();
    });
}

/// A term, or a configuration, that the database didn't record fails the read: a
/// term that is no number, a configuration whose entry doesn't decode, and one
/// that is no JSON.
#[test]
fn test_db_read_term_fails_on_corrupted_records() {
    // Each with the record of the term, and the one of its configuration, if any
    let cases = [
        ("term", entry_of("abc"), None),
        ("config-entry", entry_of("5"), Some(vec![0xff])),
        ("config-json", entry_of("5"), Some(entry_of("{"))),
    ];
    for (name, term, config) in cases {
        simulate(async move |stores| {
            let db = stores.open(Encoder::Natural).await;
            put_raw(&db, b"__oxia/term", &term).await;
            if let Some(config) = &config {
                put_raw(&db, b"__oxia/term-options", config).await;
            }
            let err = stored_term(&db).await.unwrap_err();
            let message = err.to_string();
            let expected = match &err {
                DbError::InvalidNumber { key } => name == "term" && *key == b"__oxia/term",
                DbError::CorruptedRecord { key, .. } => {
                    name == "config-entry" && key == b"__oxia/term-options"
                }
                DbError::InvalidTermConfig(_) => {
                    name == "config-json"
                        && message.starts_with("the options of the term don't parse")
                        && std::error::Error::source(&err).is_some()
                }
                _ => false,
            };
            assert!(expected, "{name}: {message}");
            db.close().await.unwrap();
        });
    }
}

/// The configuration of a new term is that of its call, as Go's `ToDbOption`
/// takes it: without one, the notifications are enabled; the features are sorted
/// by number, with their duplicates; and the key sorting is left out. A run of Go
/// gave that of the request. Not in the Go tests.
#[test]
fn test_term_config_of_new_term() {
    assert_eq!(TermConfig::of_new_term(None), config(true, 0, &[]));

    let new_term_config = NewTermConfig {
        notifications_enabled: false,
        key_sorting: Some(Encoder::Natural),
        features: [5, 1, 3, 1, 999].map(EnumValue::from).to_vec(),
    };
    let expected = config(false, 0, &[1, 1, 3, 5, 999]);
    assert_eq!(TermConfig::of_new_term(Some(&new_term_config)), expected);
}

/// The configuration read from the JSON of every release: those before 0.15 wrote
/// only the notifications, 0.15 to 0.17 the key sorting too, and the later
/// ones the features. A missing field, `null` features and a `null` document
/// take their defaults, an unknown field is ignored, and the last of a name
/// given twice is kept; JSON of other types fails. A run of Go read each of
/// them as they are read.
#[test]
fn test_term_config_from_json() {
    let cases = [
        (
            r#"{"NotificationsEnabled":true}"#,
            Some(config(true, 0, &[])),
        ),
        (
            r#"{"NotificationsEnabled":false,"KeySorting":0}"#,
            Some(config(false, 0, &[])),
        ),
        (
            r#"{"NotificationsEnabled":true,"KeySorting":0,"Features":null}"#,
            Some(config(true, 0, &[])),
        ),
        (
            r#"{"NotificationsEnabled":true,"KeySorting":0,"Features":[]}"#,
            Some(config(true, 0, &[])),
        ),
        (
            r#"{"NotificationsEnabled":true,"KeySorting":2,"Features":[1,999]}"#,
            Some(config(true, 2, &[1, 999])),
        ),
        ("null", Some(config(false, 0, &[]))),
        ("{}", Some(config(false, 0, &[]))),
        (
            r#" {"NotificationsEnabled":true,"Unknown":{"a":[1]}} "#,
            Some(config(true, 0, &[])),
        ),
        (
            r#"{"NotificationsEnabled":true,"NotificationsEnabled":false}"#,
            Some(config(false, 0, &[])),
        ),
        (r#"{"Features":[-1]}"#, Some(config(false, 0, &[-1]))),
        // Go reads a name in another case as the field, and a null bool or
        // number as missing, which no release writes
        (
            r#"{"notificationsenabled":true}"#,
            Some(config(false, 0, &[])),
        ),
        (r#"{"NotificationsEnabled":null}"#, None),
        (r#"{"KeySorting":null}"#, None),
        (r#"{"KeySorting":-7}"#, Some(config(false, -7, &[]))),
        ("", None),
        ("{", None),
        ("[]", None),
        (r#""NATURAL""#, None),
        (r#"{"KeySorting":"NATURAL"}"#, None),
        (r#"{"KeySorting":3000000000}"#, None),
        (r#"{"NotificationsEnabled":1}"#, None),
        (r#"{"Features":{}}"#, None),
        (r#"{"Features":[1.5]}"#, None),
        (r#"{"Features":[1e2]}"#, None),
        ("{} x", None),
    ];
    for (json, expected) in cases {
        let read = TermConfig::from_json(json.as_bytes()).ok();
        assert_eq!(read, expected, "{json}");
    }
}

/// The configuration with `notifications_enabled`, the key sorting of number
/// `key_sorting`, and the features of numbers `features`.
fn config(notifications_enabled: bool, key_sorting: i32, features: &[i32]) -> TermConfig {
    TermConfig {
        notifications_enabled,
        key_sorting,
        features: features.iter().map(|&n| n.into()).collect(),
    }
}

/// The term `number`, with its `config`.
fn recorded(number: i64, config: &TermConfig) -> Term {
    Term {
        number,
        config: config.clone(),
    }
}
