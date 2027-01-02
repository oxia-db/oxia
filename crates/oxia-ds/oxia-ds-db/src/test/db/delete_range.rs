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

/// Each range deletion of a write deletes the keys from its start up to its
/// end, with the operations before it applied.
#[compio::test]
async fn test_db_delete_range() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let request = puts(["a", "b", "c", "d", "e"].map(|key| put(key, key)).to_vec());
        write(&mut db, &request, INVALID_OFFSET).await.unwrap();

        let request = WriteRequest {
            delete_ranges: vec![delete_range("b", "c"), delete_range("b", "e")],
            ..Default::default()
        };
        let response = write(&mut db, &request, INVALID_OFFSET).await.unwrap();
        assert_eq!(delete_range_statuses(&response), [Status::OK; 2]);
        assert_eq!(list(&db, &list_range("a", "z")).await, ["a", "e"]);
        db.close().await.unwrap();
    })
    .await;
}

/// A range deletion that fails while it scans a table leaves the database to
/// close. Go flushes with an update of the term: the test flushes the store.
#[compio::test]
async fn test_db_delete_range_error_closes_iterator() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        write(&mut db, &puts(vec![put("a", "a"), put("b", "b")]), 0)
            .await
            .unwrap();
        db.reader.inner.kv.flush().await.unwrap();

        // Without an end, the range reaches the internal keys, and the
        // notification batch is not a storage entry
        let request = WriteRequest {
            delete_ranges: vec![delete_range("a", "")],
            ..Default::default()
        };
        let err = write(&mut db, &request, 1).await.unwrap_err();
        let rejection = Rejection::InvalidSystemRecord { key: batch_key(0) };
        assert!(
            matches!(&err, WriteFailure::Rejected(found) if *found == rejection),
            "{err}"
        );
        db.close().await.unwrap();
    })
    .await;
}

/// A range deletion whose start sorts after its end deletes nothing.
#[compio::test]
async fn test_db_delete_range_inverted_range() {
    let cases = [
        ("natural", Encoder::Natural, "c", "a"),
        ("hierarchical", Encoder::Hierarchical, "c", "a"),
        // The empty key sorts first with the hierarchical encoding
        ("hierarchical empty end", Encoder::Hierarchical, "b", ""),
    ];
    for (name, encoder, start, end) in cases {
        simulate(async move |stores| {
            let mut db = stores.open(encoder).await;
            let request = puts(vec![put("a", ""), put("b", ""), put("c", "")]);
            write(&mut db, &request, 0).await.unwrap();

            let request = WriteRequest {
                delete_ranges: vec![delete_range(start, end)],
                ..Default::default()
            };
            let response = write(&mut db, &request, 1).await.unwrap();
            assert_eq!(delete_range_statuses(&response), [Status::OK], "{name}");
            assert_eq!(list_all(&db).await, ["a", "b", "c"], "{name}");
            db.close().await.unwrap();
        })
        .await;
    }
}

/// A range deletion that fails on the internal keys of one of its records fails
/// the write, which deletes nothing: here, the end of a session, one of whose
/// shadow keys names no record. Go's callback fails on a key.
#[compio::test]
async fn test_db_process_write_fails_when_delete_range_callback_fails() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let session = session_of(5);
        let shadow_key = [&session[..], b"/%zz"].concat();
        for key in [&session, &shadow_key] {
            put_raw(&db, key, b"").await;
        }

        let request = WriteRequest {
            delete_ranges: vec![delete_range("__oxia/session/", "__oxia/session/~")],
            ..Default::default()
        };
        let err = write(&mut db, &request, 1).await.unwrap_err();
        let failed = matches!(&err, WriteFailure::Failed(DbError::InvalidShadowKey { key })
            if *key == shadow_key);
        assert!(failed, "{err}");
        for key in [&session, &shadow_key] {
            assert!(key_exists(&db, key).await, "{}", key.escape_ascii());
        }
        db.close().await.unwrap();
    })
    .await;
}

/// An ephemeral put whose session doesn't exist gets a status, writes nothing
/// and takes no version id. The rest of the write applies. Not in the Go tests.
#[compio::test]
async fn test_db_process_write_put_fails_without_its_session() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let ephemeral = PutRequest {
            session_id: Some(5),
            ..put("a", "0")
        };
        let request = puts(vec![ephemeral, put("b", "1")]);
        let response = write(&mut db, &request, 0).await.unwrap();
        assert_eq!(
            put_results(&response),
            [
                (Status::SESSION_DOES_NOT_EXIST, None),
                (Status::OK, Some((0, 0))),
            ]
        );
        assert_eq!(status_of(&db, "a").await, Status::KEY_NOT_FOUND);
        db.close().await.unwrap();
    })
    .await;
}

/// A range deletion without an end covers the keys after its start, up to the
/// internal keys, which it doesn't delete. Without
/// `FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS`, it reaches the internal keys
/// with the natural encoding, and its write is rejected at the first
/// notification batch; with the hierarchical one, its end is the smallest
/// key, and it deletes nothing. Up to [`DELETE_RANGE_THRESHOLD`] keys, the
/// range is deleted key by key, and with a range deletion past it.
#[compio::test]
async fn test_db_delete_range_without_end() {
    for encoder in [Encoder::Natural, Encoder::Hierarchical] {
        for count in [2, DELETE_RANGE_THRESHOLD + 1] {
            for enabled in [false, true] {
                simulate(async move |stores| {
                    let name = format!("{encoder:?}, keys: {count}, enabled: {enabled}");
                    let mut db = stores.open(encoder).await;
                    let config = TermConfig {
                        notifications_enabled: true,
                        ..TermConfig::default()
                    };
                    record_term(&mut db, 1, &config, 0).await.unwrap();
                    if enabled {
                        db.reader
                            .inner
                            .enable_feature(Feature::FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS);
                    }
                    // A key before the range, and the keys in it, up to a key
                    // with a "/", which the hierarchical encoding places after
                    // them
                    let mut keys = vec!["a".to_string()];
                    keys.extend((0..count).map(|i| format!("b{i:04}")));
                    keys.push("c/d".into());
                    let request = puts(keys.iter().map(|key| put(key, "v")).collect());
                    write(&mut db, &request, 0).await.unwrap();

                    let request = WriteRequest {
                        delete_ranges: vec![delete_range("b", "")],
                        ..Default::default()
                    };
                    let written = write(&mut db, &request, 1).await;
                    match (enabled, encoder) {
                        (false, Encoder::Natural) => {
                            let err = written.unwrap_err();
                            let rejection = Rejection::InvalidSystemRecord { key: batch_key(0) };
                            let rejected = matches!(&err, WriteFailure::Rejected(found)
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
                    assert_eq!(stored_term(&db).await.unwrap().number, 1, "{name}");
                    assert_eq!(first_notification(&db).await, 0, "{name}");
                    assert_eq!(commit_offset(&db).await, 1, "{name}");
                    db.close().await.unwrap();
                })
                .await;
            }
        }
    }
}

/// A range deletion without an end over more than [`DELETE_RANGE_THRESHOLD`]
/// keys, with the natural encoding, without
/// `FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS`, and without notifications: its
/// scan reads the internal keys, which decode, and its batch holds the range
/// deletion from its start up to the empty key, which deletes nothing. The
/// checksums chain the bytes of the batches: they are those that Go's database
/// has after the same two writes.
#[compio::test]
async fn test_db_delete_range_without_end_past_threshold() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        enable_notifications(&db, false);
        enable_feature(&db, Feature::FEATURE_DB_CHECKSUM);
        let keys = (0..=DELETE_RANGE_THRESHOLD).map(|i| put(format!("b{i:04}"), "v"));
        write(&mut db, &puts(keys.collect()), 0).await.unwrap();
        assert_eq!(db.checksum(), Checksum(1_861_095_994));

        let request = WriteRequest {
            delete_ranges: vec![delete_range("b", "")],
            ..Default::default()
        };
        let response = write(&mut db, &request, 1).await.unwrap();
        assert_eq!(delete_range_statuses(&response), [Status::OK]);
        assert_eq!(db.checksum(), Checksum(3_483_941_097));
        assert_eq!(list_all(&db).await.len(), DELETE_RANGE_THRESHOLD + 1);
        assert_eq!(commit_offset(&db).await, 1);
        db.close().await.unwrap();
    })
    .await;
}
