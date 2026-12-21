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

use buffa::{Message, MessageView};
use oxia_key::compare::Encoder;
use oxia_proto::proto::StorageEntry;
use oxia_proto::replication::NewTermOptions;
use oxia_rt::Runtime;

use super::*;
use crate::INVALID_OFFSET;
use crate::tests::{NAMESPACE, Stores, dump, entry_of, put_raw, simulate};

/// A database without a term reads none, and reads back the term that it
/// records, with its options, after it opens again.
#[test]
fn test_db_update_term() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let none = (INVALID_TERM, TermOptions::default());
        assert_eq!(db.read_term().await.unwrap(), none);

        let options = TermOptions {
            notifications_enabled: true,
            ..TermOptions::default()
        };
        db.update_term(1, &options, 0).await.unwrap();
        assert_eq!(db.read_term().await.unwrap(), (1, options.clone()));
        db.close().await.unwrap();

        let db = stores.open(Encoder::Natural).await;
        assert_eq!(db.read_term().await.unwrap(), (1, options));
        db.close().await.unwrap();
    });
}

/// The term is recorded as Go records it: in `__oxia/term`, in ASCII, and its
/// options in `__oxia/term-options`, in the JSON that Go's `encoding/json`
/// writes for them, which a run of Go gave for each case, each in an entry
/// with the version id of no put, created at the time of the update. Not in
/// the Go tests.
#[test]
fn test_db_update_term_records() {
    Runtime::block_on_compio(|runtime| async move {
        let cases = [
            (
                options(false, 0, &[]),
                r#"{"NotificationsEnabled":false,"KeySorting":0,"Features":null}"#,
            ),
            (
                options(true, 0, &[]),
                r#"{"NotificationsEnabled":true,"KeySorting":0,"Features":null}"#,
            ),
            (
                options(true, 0, &[1]),
                r#"{"NotificationsEnabled":true,"KeySorting":0,"Features":[1]}"#,
            ),
            (
                options(false, 0, &[1, 1, 3, 5, 999]),
                r#"{"NotificationsEnabled":false,"KeySorting":0,"Features":[1,1,3,5,999]}"#,
            ),
            (
                options(true, 2, &[1, 999]),
                r#"{"NotificationsEnabled":true,"KeySorting":2,"Features":[1,999]}"#,
            ),
        ];
        for (options, json) in cases {
            let stores = Stores::new(runtime.clone(), false);
            let db = stores.open(Encoder::Natural).await;
            db.update_term(12, &options, 1234).await.unwrap();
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
            assert_eq!(db.read_term().await.unwrap(), (12, options), "{json}");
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
        let db = stores.open(Encoder::Natural).await;
        let request = NewTermOptions {
            enable_notifications: true,
            features: vec![Feature::FEATURE_DB_CHECKSUM.into()],
            ..Default::default()
        };
        let bytes = request.encode_to_vec();
        let view = NewTermOptionsView::decode_view(&bytes).unwrap();
        db.update_term(4, &TermOptions::of_new_term(Some(&view)), 0)
            .await
            .unwrap();
        db.close().await.unwrap();

        let db = stores.open(Encoder::Natural).await;
        let (term, restored) = db.read_term().await.unwrap();
        assert_eq!(term, 4);
        assert_eq!(restored.features, [Feature::FEATURE_DB_CHECKSUM]);
        db.close().await.unwrap();
    });
}

/// A recorded term is durable: the store runs without a log of its own, and
/// the term is no entry of the data server's log, which would apply it again
/// after a crash. Not in the Go tests.
#[test]
fn test_db_update_term_survives_crash() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let options = options(true, 0, &[1]);
        db.update_term(3, &options, 0).await.unwrap();
        // Dropped without closing it, which would flush it
        drop(db);
        stores.fs.crash();

        let db = Db::open(&stores.cold_factory(), NAMESPACE, 1, None)
            .await
            .unwrap();
        assert_eq!(db.read_term().await.unwrap(), (3, options));
        db.close().await.unwrap();
    });
}

/// A term whose update fails is recorded with its options or not at all, and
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
        let options = options(true, 0, &[]);
        let none = (INVALID_TERM, TermOptions::default());
        let recorded = (5, options.clone());
        for use_wal in [false, true] {
            let mut failures = 0;
            for n in 1.. {
                let stores = Stores::new(runtime.clone(), use_wal);
                let name = format!("use_wal: {use_wal}, n: {n}");
                let mut db = stores.open(Encoder::Natural).await;
                let ops = stores.fs.ops();
                stores.fs.fail_at(n);
                let updated = db.update_term(5, &options, 0).await;
                stores.fs.stop_failing();
                let failed = stores.fs.ops() - ops >= n;
                let errored = updated.is_err();
                if let Err(err) = updated {
                    assert!(
                        err.to_string().contains("simulated failure"),
                        "{name}: {err}"
                    );
                    let read = db.read_term().await.unwrap();
                    assert!(read == none || read == recorded, "{name}: {read:?}");
                    drop(db);
                    stores.fs.crash();

                    db = Db::open(&stores.cold_factory(), NAMESPACE, 1, None)
                        .await
                        .unwrap();
                    let read = db.read_term().await.unwrap();
                    assert!(read == none || read == recorded, "{name}: {read:?}");
                    db.update_term(5, &options, 0).await.unwrap();
                }
                assert_eq!(db.read_term().await.unwrap(), recorded, "{name}");
                drop(db);
                stores.fs.crash();

                let db = Db::open(&stores.cold_factory(), NAMESPACE, 1, None)
                    .await
                    .unwrap();
                assert_eq!(db.read_term().await.unwrap(), recorded, "{name}");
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

/// A term recorded without options, as the releases before them recorded it,
/// has the default ones, whatever the records of the store hold: here, a
/// record before the internal keys, whose value reads as options.
#[test]
fn test_db_read_term_without_options() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let value = r#"{"NotificationsEnabled":true}"#;
        put_raw(&db, b"a", &entry_of(value)).await;
        put_raw(&db, b"__oxia/term", &entry_of("5")).await;
        assert_eq!(db.read_term().await.unwrap(), (5, TermOptions::default()));
        db.close().await.unwrap();
    });
}

/// A term, or options, that the database didn't record fail the read: a term
/// that is no number, options whose entry doesn't decode, and options that are
/// no JSON.
#[test]
fn test_db_read_term_fails_on_corrupted_records() {
    // Each with the record of the term, and the one of its options, if any
    let cases = [
        ("term", entry_of("abc"), None),
        ("options-entry", entry_of("5"), Some(vec![0xff])),
        ("options-json", entry_of("5"), Some(entry_of("{"))),
    ];
    for (name, term, options) in cases {
        simulate(async move |stores| {
            let db = stores.open(Encoder::Natural).await;
            put_raw(&db, b"__oxia/term", &term).await;
            if let Some(options) = &options {
                put_raw(&db, b"__oxia/term-options", options).await;
            }
            let err = db.read_term().await.unwrap_err();
            let message = err.to_string();
            let expected = match &err {
                DbError::InvalidNumber { key } => name == "term" && *key == b"__oxia/term",
                DbError::CorruptedRecord { key, .. } => {
                    name == "options-entry" && key == b"__oxia/term-options"
                }
                DbError::InvalidTermOptions(_) => {
                    name == "options-json"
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

/// The options of a new term are those of its request, as Go's `ToDbOption`
/// takes them: without a request, the notifications are enabled; the features
/// are sorted by number, with their duplicates; and the key sorting is left
/// out. A run of Go gave the options of the request. Not in the Go tests.
#[test]
fn test_term_options_of_new_term() {
    assert_eq!(TermOptions::of_new_term(None), options(true, 0, &[]));

    let request = NewTermOptions {
        enable_notifications: false,
        key_sorting: KeySortingType::NATURAL.into(),
        features: [5, 1, 3, 1, 999].map(EnumValue::from).to_vec(),
        ..Default::default()
    };
    let bytes = request.encode_to_vec();
    let view = NewTermOptionsView::decode_view(&bytes).unwrap();
    let expected = options(false, 0, &[1, 1, 3, 5, 999]);
    assert_eq!(TermOptions::of_new_term(Some(&view)), expected);
}

/// The options read from the JSON of every release: those before 0.15 wrote
/// only the notifications, 0.15 to 0.17 the key sorting too, and the later
/// ones the features. A missing field, `null` features and a `null` document
/// take their defaults, an unknown field is ignored, and the last of a name
/// given twice is kept; JSON of other types fails. A run of Go read each of
/// them as they are read.
#[test]
fn test_term_options_from_json() {
    let cases = [
        (
            r#"{"NotificationsEnabled":true}"#,
            Some(options(true, 0, &[])),
        ),
        (
            r#"{"NotificationsEnabled":false,"KeySorting":0}"#,
            Some(options(false, 0, &[])),
        ),
        (
            r#"{"NotificationsEnabled":true,"KeySorting":0,"Features":null}"#,
            Some(options(true, 0, &[])),
        ),
        (
            r#"{"NotificationsEnabled":true,"KeySorting":0,"Features":[]}"#,
            Some(options(true, 0, &[])),
        ),
        (
            r#"{"NotificationsEnabled":true,"KeySorting":2,"Features":[1,999]}"#,
            Some(options(true, 2, &[1, 999])),
        ),
        ("null", Some(options(false, 0, &[]))),
        ("{}", Some(options(false, 0, &[]))),
        (
            r#" {"NotificationsEnabled":true,"Unknown":{"a":[1]}} "#,
            Some(options(true, 0, &[])),
        ),
        (
            r#"{"NotificationsEnabled":true,"NotificationsEnabled":false}"#,
            Some(options(false, 0, &[])),
        ),
        (r#"{"Features":[-1]}"#, Some(options(false, 0, &[-1]))),
        // Go reads a name in another case as the field, and a null bool or
        // number as missing, which no release writes
        (
            r#"{"notificationsenabled":true}"#,
            Some(options(false, 0, &[])),
        ),
        (r#"{"NotificationsEnabled":null}"#, None),
        (r#"{"KeySorting":null}"#, None),
        (r#"{"KeySorting":-7}"#, Some(options(false, -7, &[]))),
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
        let read = TermOptions::from_json(json.as_bytes()).ok();
        assert_eq!(read, expected, "{json}");
    }
}

/// The options with `notifications_enabled`, the key sorting of number
/// `key_sorting`, and the features of numbers `features`.
fn options(notifications_enabled: bool, key_sorting: i32, features: &[i32]) -> TermOptions {
    TermOptions {
        notifications_enabled,
        key_sorting: key_sorting.into(),
        features: features.iter().map(|&n| n.into()).collect(),
    }
}
