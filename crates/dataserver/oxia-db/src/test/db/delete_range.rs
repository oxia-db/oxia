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

use super::*;
use crate::error::{DbError, Rejection};

/// Each range deletion of a write deletes the keys from its start up to its
/// end, with the operations before it applied.
#[test]
fn test_db_delete_range() {
    simulate(async move |stores| {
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
    simulate(async move |stores| {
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
        simulate(async move |stores| {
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
    simulate(async move |stores| {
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
    simulate(async move |stores| {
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
                simulate(async move |stores| {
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
    simulate(async move |stores| {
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
