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
use oxia_common::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{DeleteRequest, PutRequest, WriteRequest};
use oxia_proto::proto::StorageEntry;
use roble::sim::SimFs;

use super::*;
use crate::controller::lead::WrapperUpdateCallback;
use crate::controller::lead::tests::{
    Write, assert_writes, count_read_failures, index_key_of, keys, new_kv, put_records, session_of,
    shadow_of,
};
use crate::db::Db;
use crate::db::tests::{
    NAMESPACE, index, notification_batch, notification_keys, put, put_statuses, puts, simulate,
    text, write_with,
};

/// The session of the tests.
const SESSION_ID: i64 = 12345;

/// The key of the records of the tests.
const KEY: &[u8] = b"a/b/c";

/// Ephemeral keys whose escaped form starts with a byte below '/', and above
/// it. With the natural key sorting, the legacy range of the shadow keys of a
/// session only holds the shadow keys of the former.
const EPHEMERAL_KEYS_BELOW_SLASH: [&str; 6] = ["!bang", "$dollar", "-dash", ".dot", "/x/y", "é"];
const EPHEMERAL_KEYS_ABOVE_SLASH: [&str; 8] =
    ["0eph", "9", ":colon", "@at", "A", "_under", "a", "~tilde"];

/// The key of a session is the prefix of the sessions, a '/' and the id in 16
/// hexadecimal digits, with a sign if it is negative, as Go's `%016x` formats
/// it; a shadow key adds a '/' and the key of the record, escaped. Go's
/// `KeyToId`, which reads the id back, comes with the session manager.
#[test]
fn test_session_key() {
    let mut key = Vec::new();
    session_key(0xc0de, &mut key);
    assert_eq!(key, b"__oxia/session/000000000000c0de");
    session_key(-1, &mut key);
    assert_eq!(key, b"__oxia/session/-000000000000001");
    shadow_key(0xc0de, b"a/b c", &mut key);
    assert_eq!(key, b"__oxia/session/000000000000c0de/a%2Fb%20c");
}

/// A key is the key of a session if it has its length and starts with the
/// prefix of the sessions, which, as in Go, is read without its '/'.
#[test]
fn test_is_session_key() {
    let cases = [
        (
            "ShouldReturnTrueForAValidKey",
            "__oxia/session/0000000000003039",
            true,
        ),
        (
            "ShouldReturnFalseForMultipleSlashes",
            "__oxia/session//00000000000030d4",
            false,
        ),
        (
            "ShouldReturnFalseWhenKeyHasTrailingSlash",
            "__oxia/session/00000000000030d4/",
            false,
        ),
        (
            "ShouldReturnFalseWhenMultipleSlashesInPrefix",
            "__oxia//session/00000000000030d4",
            false,
        ),
        (
            "ShouldReturnFalseForNestedKey",
            "__oxia/session/00000000000030d4/nested/extra",
            false,
        ),
        (
            "ShouldReturnFalseForPartiallyCorrectKey",
            "__oxia/session/",
            false,
        ),
        (
            "ShouldReturnFalseForExtraPrefixSegments",
            "__oxia/session/more-path/00000000000030d4",
            false,
        ),
        (
            "ShouldReturnFalseForIncorrectPrefix",
            "__oxia/sessio/00000000000030d4",
            false,
        ),
        (
            "ShouldReturnFalseIfKeyIsTooLong",
            "__oxia/session/0000000000000001extra",
            false,
        ),
        (
            "ShouldReturnFalseIfKeyIsTooShort",
            "__oxia/session/000000000000001",
            false,
        ),
        ("ShouldReturnFalseIfKeyIsEmpty", "", false),
        (
            "PrefixWithoutItsSlash",
            "__oxia/session_0000000000003039",
            true,
        ),
    ];
    for (name, key, expected) in cases {
        assert_eq!(as_session_key(key.as_bytes()).is_some(), expected, "{name}");
    }
}

/// The range of the shadow keys of a session holds all its shadow keys and
/// nothing else, with both key sortings. With the hierarchical sorting it is
/// encoded like the legacy range: the feature changes nothing there.
#[test]
fn test_shadow_keys_range() {
    let escaped = |key: &str| {
        let mut escaped = Vec::new();
        path_escape(key.as_bytes(), &mut escaped);
        escaped
    };
    for key in EPHEMERAL_KEYS_BELOW_SLASH {
        assert!(escaped(key)[0] < b'/', "{key}");
    }
    for key in EPHEMERAL_KEYS_ABOVE_SLASH {
        assert!(escaped(key)[0] > b'/', "{key}");
    }

    let id = 0xc0de;
    let session = session_of(id);
    let session_key: &[u8; SESSION_KEY_LENGTH] = session.as_slice().try_into().unwrap();
    let (legacy_start, legacy_end) = shadow_keys_range(session_key, Features::NONE);
    assert_eq!(legacy_start[..], [&session[..], b"/"].concat());
    assert_eq!(legacy_end[..], [&session[..], b"//"].concat());

    let features = [Feature::FEATURE_EPHEMERAL_CLEANUP_NATURAL_SORTING];
    let (start, end) = shadow_keys_range(session_key, features.into_iter().collect());
    let hierarchical = |key: &[u8]| Encoder::Hierarchical.encode(key, &mut Vec::new()).to_vec();
    assert_eq!(hierarchical(&legacy_start), hierarchical(&start));
    assert_eq!(hierarchical(&legacy_end), hierarchical(&end));

    for encoder in [Encoder::Hierarchical, Encoder::Natural] {
        let encoded = |key: &[u8]| encoder.encode(key, &mut Vec::new()).to_vec();
        let in_range = |key: &[u8]| {
            let key = encoded(key);
            key >= encoded(&start) && key < encoded(&end)
        };
        let ephemeral_keys = EPHEMERAL_KEYS_BELOW_SLASH
            .into_iter()
            .chain(EPHEMERAL_KEYS_ABOVE_SLASH)
            .chain([""]);
        for key in ephemeral_keys {
            let context = format!("{encoder:?}: {key:?}");
            assert!(in_range(&shadow_of(id, key.as_bytes())), "{context}");
            assert!(!in_range(&shadow_of(id - 1, key.as_bytes())), "{context}");
            assert!(!in_range(&shadow_of(id + 1, key.as_bytes())), "{context}");
        }
        for key in [
            session_of(id),
            session_of(id + 1),
            b"a".to_vec(),
            b"~".to_vec(),
        ] {
            assert!(!in_range(&key), "{encoder:?}: {}", key.escape_ascii());
        }
    }
}

/// A put without a session deletes the shadow key of the record that it
/// replaces, if that is ephemeral. One with a session fails with
/// SESSION_DOES_NOT_EXIST, and writes nothing, unless its session exists,
/// and otherwise writes its shadow key, after deleting the one of the record
/// that it replaces. Go's case of a failed read of the session is in
/// test_session_update_operation_callback_on_put_fails_when_read_fails; its
/// case of a failed write has no Rust path, since a batch fails only when it
/// commits.
#[test]
fn test_session_update_operation_callback_on_put() {
    let other = SESSION_ID - 1;
    let record = |session_id| StorageEntry {
        value: b"value".to_vec(),
        session_id,
        ..Default::default()
    };
    let delete = |id| Write::Delete(shadow_of(id, KEY));
    let write = |id| Write::Put(shadow_of(id, KEY));
    // The sessions that exist, the session of the put, the entry of the
    // record that it replaces, its status and its writes
    let cases = [
        ("new", vec![], None, None, Status::OK, vec![]),
        (
            "over persistent",
            vec![],
            None,
            Some(record(None)),
            Status::OK,
            vec![],
        ),
        (
            "over ephemeral",
            vec![],
            None,
            Some(record(Some(SESSION_ID))),
            Status::OK,
            vec![delete(SESSION_ID)],
        ),
        (
            "ephemeral, session ended",
            vec![other],
            Some(SESSION_ID),
            None,
            Status::SESSION_DOES_NOT_EXIST,
            vec![],
        ),
        (
            "ephemeral over another session's, session ended",
            vec![other],
            Some(SESSION_ID),
            Some(record(Some(other))),
            Status::SESSION_DOES_NOT_EXIST,
            vec![],
        ),
        (
            "ephemeral",
            vec![SESSION_ID],
            Some(SESSION_ID),
            None,
            Status::OK,
            vec![write(SESSION_ID)],
        ),
        (
            "ephemeral over persistent",
            vec![SESSION_ID],
            Some(SESSION_ID),
            Some(record(None)),
            Status::OK,
            vec![write(SESSION_ID)],
        ),
        (
            "ephemeral over its session's",
            vec![SESSION_ID],
            Some(SESSION_ID),
            Some(record(Some(SESSION_ID))),
            Status::OK,
            vec![delete(SESSION_ID), write(SESSION_ID)],
        ),
        (
            "ephemeral over another session's",
            vec![other, SESSION_ID],
            Some(SESSION_ID),
            Some(record(Some(other))),
            Status::OK,
            vec![delete(other), write(SESSION_ID)],
        ),
    ];
    for (name, sessions, session_id, existing, status, writes) in cases {
        simulate(async |stores| {
            let kv = new_kv(&stores, 1, Encoder::Hierarchical).await;
            let sessions: Vec<_> = sessions.into_iter().map(session_of).collect();
            let records: Vec<_> = sessions.iter().map(|key| (&key[..], &b""[..])).collect();
            put_records(&kv, &records).await;

            let mut batch = kv.write_batch();
            let put = ephemeral_put(session_id);
            let result = session_on_put(&mut batch, &put, existing.as_ref(), Features::NONE).await;
            assert_eq!(result.unwrap(), status, "{name}");
            assert_writes(&kv, &batch, &writes, name);
        });
    }
}

/// A put fails when the read of its session fails.
#[test]
fn test_session_update_operation_callback_on_put_fails_when_read_fails() {
    simulate(async |stores| {
        let kv = new_kv(&stores, 1, Encoder::Natural).await;
        put_records(&kv, &[(&session_of(SESSION_ID), b"")]).await;
        kv.flush().await.unwrap();
        kv.close().await.unwrap();

        let put = ephemeral_put(Some(SESSION_ID));
        let failures = count_read_failures(&stores, async |kv| {
            let mut batch = kv.write_batch();
            let status = session_on_put(&mut batch, &put, None, Features::NONE).await?;
            assert_eq!(status, Status::OK);
            let writes = [Write::Put(shadow_of(SESSION_ID, KEY))];
            assert_writes(kv, &batch, &writes, "ephemeral put");
            Ok(())
        })
        .await;
        assert!(failures > 0);
    });
}

/// With FEATURE_SESSION_SHADOW_SKIP_SAME_SESSION, an ephemeral put over a
/// record of its own session writes nothing: the record has the shadow key
/// already. Without it, the put deletes the shadow key and writes it again.
#[test]
fn test_session_update_operation_callback_on_put_shadow_of_same_session() {
    for (name, enabled) in [("FeatureEnabled", true), ("FeatureDisabled", false)] {
        simulate(async |stores| {
            let kv = new_kv(&stores, 1, Encoder::Hierarchical).await;
            put_records(&kv, &[(&session_of(SESSION_ID), b"")]).await;
            let existing = StorageEntry {
                value: b"value".to_vec(),
                session_id: Some(SESSION_ID),
                ..Default::default()
            };
            let mut features = Features::NONE;
            let mut writes = vec![
                Write::Delete(shadow_of(SESSION_ID, KEY)),
                Write::Put(shadow_of(SESSION_ID, KEY)),
            ];
            if enabled {
                features.insert(Feature::FEATURE_SESSION_SHADOW_SKIP_SAME_SESSION);
                writes.clear();
            }

            let mut batch = kv.write_batch();
            let put = ephemeral_put(Some(SESSION_ID));
            let status = session_on_put(&mut batch, &put, Some(&existing), features).await;
            assert_eq!(status.unwrap(), Status::OK, "{name}");
            assert_writes(&kv, &batch, &writes, name);
        });
    }
}

/// The checksums of the writes are those that Go records, but for the
/// ephemeral put over the record of its own session with
/// FEATURE_SESSION_SHADOW_SKIP_SAME_SESSION, which writes a batch of its own.
#[test]
fn test_session_shadow_skip_same_session_checksum() {
    let checksums = |enabled: bool| {
        simulate(async |stores| {
            let mut db = stores.open(Encoder::Hierarchical).await;
            db.enable_feature(Feature::FEATURE_DB_CHECKSUM);
            if enabled {
                db.enable_feature(Feature::FEATURE_SESSION_SHADOW_SKIP_SAME_SESSION);
            }
            let ephemeral = |value| PutRequest {
                session_id: Some(1),
                ..put("/a", value)
            };
            let writes = [
                puts(vec![put(session_of(1), "")]),
                puts(vec![ephemeral("1")]),
                puts(vec![ephemeral("2")]),
            ];
            let mut callback = WrapperUpdateCallback::default();
            let mut checksums = Vec::new();
            for (offset, write) in writes.iter().enumerate() {
                write_with(&mut db, write, offset as i64, 0, &mut callback)
                    .await
                    .unwrap();
                checksums.push(db.checksum().0);
            }
            db.close().await.unwrap();
            checksums
        })
    };

    let before = vec![1532143954, 4043218309, 2541429540];
    assert_eq!(checksums(false), before);
    let enabled = checksums(true);
    assert_eq!(enabled[..2], before[..2]);
    assert_ne!(enabled[2], before[2]);
}

/// The deletion of an ephemeral record deletes its shadow key, which holds its
/// key escaped. The deletion of a persistent one writes nothing.
#[test]
fn test_session_update_operation_callback_on_delete_with_entry() {
    simulate(async |stores| {
        let kv = new_kv(&stores, 1, Encoder::Hierarchical).await;
        let ephemeral = StorageEntry {
            session_id: Some(SESSION_ID),
            ..Default::default()
        };
        let mut batch = kv.write_batch();
        session_on_delete(&mut batch, KEY, &ephemeral, Features::NONE)
            .await
            .unwrap();
        let shadow = b"__oxia/session/0000000000003039/a%2Fb%2Fc".to_vec();
        assert_writes(&kv, &batch, &[Write::Delete(shadow)], "ephemeral");

        let mut batch = kv.write_batch();
        session_on_delete(&mut batch, KEY, &StorageEntry::default(), Features::NONE)
            .await
            .unwrap();
        assert_writes(&kv, &batch, &[], "persistent");
    });
}

/// The end of a session, as the leader writes it with the deletion of the key
/// of the session, deletes its shadow keys, and the ephemeral records that
/// they name, which it notifies, but for the empty key, whose record stays.
/// Without FEATURE_EPHEMERAL_CLEANUP_NATURAL_SORTING, with the natural key
/// sorting, it misses the shadow keys whose escaped key starts with a byte
/// above '/'. With FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP, the entries of
/// the indexes of the records go with them. The other sessions keep theirs.
#[test]
fn test_session_update_operation_callback_on_delete_with_entry_ends_the_session() {
    let other = SESSION_ID + 1;
    let index_entry = text(&index_key_of(b"/e", "idx", "e"));
    let shadow_above_slash = text(&shadow_of(SESSION_ID, b"e"));
    let natural_sorting = Feature::FEATURE_EPHEMERAL_CLEANUP_NATURAL_SORTING;
    let cleanup = Feature::FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP;
    // The features, the keys that the end of the session leaves of its own,
    // and the keys that it notifies
    let cases = [
        (
            vec![],
            vec!["", &index_entry, &shadow_above_slash, "e"],
            vec!["/e"],
        ),
        (
            vec![natural_sorting],
            vec!["", &index_entry],
            vec!["/e", "e"],
        ),
        (vec![natural_sorting, cleanup], vec![""], vec!["/e", "e"]),
    ];
    for (features, left, notified) in cases {
        simulate(async |stores| {
            let mut db = stores.open(Encoder::Natural).await;
            for &feature in &features {
                db.enable_feature(feature);
            }
            let mut callback = WrapperUpdateCallback::default();
            let ephemeral = |key: &str, id| PutRequest {
                session_id: Some(id),
                ..put(key, "v")
            };
            let setup = puts(vec![
                put(session_of(SESSION_ID), ""),
                put(session_of(other), ""),
                PutRequest {
                    secondary_indexes: vec![index("idx", "e")],
                    ..ephemeral("/e", SESSION_ID)
                },
                ephemeral("e", SESSION_ID),
                ephemeral("", SESSION_ID),
                ephemeral("x", other),
            ]);
            let response = write_with(&mut db, &setup, 0, 0, &mut callback)
                .await
                .unwrap();
            assert_eq!(put_statuses(&response), [Status::OK; 6]);
            let end = WriteRequest {
                deletes: vec![DeleteRequest {
                    key: session_of(SESSION_ID),
                    ..Default::default()
                }],
                ..Default::default()
            };
            write_with(&mut db, &end, 1, 0, &mut callback)
                .await
                .unwrap();

            let context = format!("{features:?}");
            let mut expected: Vec<String> = left.into_iter().map(String::from).collect();
            // The other session keeps its keys
            let others = [session_of(other), shadow_of(other, b"x"), b"x".to_vec()];
            expected.extend(others.map(|key| text(&key)));
            expected.sort();
            assert_eq!(keys(&db).await, expected, "{context}");
            let batch = notification_batch(&db, 1).await.unwrap();
            assert_eq!(notification_keys(&batch), notified, "{context}");
            db.close().await.unwrap();
        });
    }
}

/// The end of a session fails when a read of the store fails: the scan of its
/// shadow keys, or, with FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP, the read
/// of an ephemeral record. A run that gets through writes what the session
/// end writes. Go's other cases, the failures of the writes of the batch, have
/// no Rust path, since a batch fails only when it commits.
#[test]
fn test_session_update_operation_callback_on_delete_with_entry_fails_when_batch_fails() {
    simulate(async |stores| {
        let kv = new_kv(&stores, 1, Encoder::Natural).await;
        // The record in a table of its own, which the scan doesn't read
        let record = StorageEntry {
            session_id: Some(SESSION_ID),
            secondary_indexes: vec![index("idx", "s")],
            ..Default::default()
        };
        put_records(&kv, &[(b"a", &record.encode_to_vec())]).await;
        kv.flush().await.unwrap();
        let session = session_of(SESSION_ID);
        put_records(&kv, &[(&session, b""), (&shadow_of(SESSION_ID, b"a"), b"")]).await;
        kv.flush().await.unwrap();
        kv.close().await.unwrap();

        let features = [
            Feature::FEATURE_EPHEMERAL_CLEANUP_NATURAL_SORTING,
            Feature::FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP,
        ]
        .into_iter()
        .collect();
        let failures = count_read_failures(&stores, async |kv| {
            let mut batch = kv.write_batch();
            let entry = StorageEntry::default();
            session_on_delete(&mut batch, &session, &entry, features).await?;
            let writes = [
                Write::Delete(shadow_of(SESSION_ID, b"a")),
                Write::Delete(index_key_of(b"a", "idx", "s")),
                Write::Delete(b"a".to_vec()),
            ];
            assert_writes(kv, &batch, &writes, "session end");
            Ok(())
        })
        .await;
        assert!(failures > 1);
    });
}

/// A shadow key whose key isn't escaped right can't name the record to delete:
/// the end of the session fails rather than leave the record behind.
#[test]
fn test_session_update_operation_callback_on_delete_with_entry_fails_on_malformed_shadow_key() {
    simulate(async |stores| {
        let kv = new_kv(&stores, 1, Encoder::Natural).await;
        let session = session_of(SESSION_ID);
        let shadow = [&session[..], b"/%zz"].concat();
        put_records(&kv, &[(&shadow, b"")]).await;

        let mut batch = kv.write_batch();
        let entry = StorageEntry::default();
        let err = session_on_delete(&mut batch, &session, &entry, Features::NONE)
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::InvalidShadowKey { key } if *key == shadow),
            "{err}"
        );
        let expected = format!("invalid shadow key {}", shadow.escape_ascii());
        assert_eq!(err.to_string(), expected);
    });
}

/// The write that deletes the key of a session fails when the scan of the
/// session's shadow keys fails to read them, rather than leave the session's
/// ephemeral records behind. Go makes the table of the shadow keys
/// unreadable; the simulated filesystem fails each of the operations of the
/// write in turn, from a cache that is empty.
#[test]
fn test_session_delete_shadow_keys_read_failure() {
    simulate(async |stores| {
        let kv = new_kv(&stores, 1, Encoder::Natural).await;
        let session = session_of(SESSION_ID);
        let shadows = [shadow_of(SESSION_ID, b"/a"), shadow_of(SESSION_ID, b"/b")];
        put_records(&kv, &[(&shadows[0], b""), (&shadows[1], b"")]).await;
        kv.flush().await.unwrap();
        put_records(&kv, &[(&session, b"")]).await;
        kv.close().await.unwrap();

        let request = WriteRequest {
            deletes: vec![DeleteRequest {
                key: session,
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut failures = 0;
        for n in 1.. {
            let factory = stores.cold_factory();
            let mut db = Db::open(&factory, NAMESPACE, 1, None).await.unwrap();
            let ops = stores.fs.ops();
            stores.fs.fail_at(n);
            let written = write_with(
                &mut db,
                &request,
                0,
                0,
                &mut WrapperUpdateCallback::default(),
            )
            .await;
            stores.fs.stop_failing();
            let failed = stores.fs.ops() - ops >= n;
            match written {
                Ok(_) => assert!(!failed, "{n}: the write ignored a failed read"),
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

/// A put of the key of the tests, of the session `session_id`, if any.
fn ephemeral_put(session_id: Option<i64>) -> PutRequest {
    PutRequest {
        session_id,
        ..put(KEY, "b")
    }
}

/// Writes to `batch` what `put` does to the sessions, over the record whose
/// entry is `existing`, if any.
async fn session_on_put(
    batch: &mut WriteBatch<'_, SimFs>,
    put: &PutRequest,
    existing: Option<&StorageEntry>,
    features: Features,
) -> Result<Status, Error> {
    let bytes = put.encode_to_vec();
    let view = PutRequestView::decode_view(&bytes).unwrap();
    let existing = existing.map(|entry| entry.encode_to_vec());
    let existing = existing
        .as_deref()
        .map(|bytes| StorageEntryView::decode_view(bytes).unwrap());
    on_put(
        batch,
        &put.key,
        &view,
        existing.as_ref(),
        features,
        &mut Vec::new(),
    )
    .await
}

/// Writes to `batch` what the deletion of the record at `key`, whose entry is
/// `entry`, does to the sessions.
async fn session_on_delete(
    batch: &mut WriteBatch<'_, SimFs>,
    key: &[u8],
    entry: &StorageEntry,
    features: Features,
) -> Result<(), Error> {
    let bytes = entry.encode_to_vec();
    let view = StorageEntryView::decode_view(&bytes).unwrap();
    let notifications = &mut Notifications::default();
    let (buf, record) = (&mut Vec::new(), &mut Vec::new());
    on_delete(batch, notifications, key, &view, features, buf, record).await
}
