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
use oxia_alloc_counter::allocations;
use oxia_common::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{DeleteRequest, PutRequest, WriteRequest};
use oxia_proto::proto::{SessionMetadata, StorageEntry};
use roble::sim::SimFs;

use super::*;
use crate::controller::lead::WrapperUpdateCallback;
use crate::controller::lead::tests::{
    Write, assert_writes, count_read_failures, index_key_of, keys, new_kv, put_records, session_of,
    shadow_of,
};
use crate::db::Db;
use crate::db::tests::{
    Logs, NAMESPACE, index, notification_batch, notification_keys, put, put_raw, put_statuses,
    puts, simulate, text, write_with,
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
/// it, which `key_to_id` reads back; a shadow key adds a '/' and the key of
/// the record, escaped.
#[test]
fn test_session_key() {
    let mut key = Vec::new();
    session_key(0xc0de, &mut key);
    assert_eq!(key, b"__oxia/session/000000000000c0de");
    assert_eq!(key_to_id(&key), Some(0xc0de));
    session_key(-1, &mut key);
    assert_eq!(key, b"__oxia/session/-000000000000001");
    assert_eq!(key_to_id(&key), Some(-1));
    shadow_key(0xc0de, b"a/b c", &mut key);
    assert_eq!(key, b"__oxia/session/000000000000c0de/a%2Fb%20c");

    for key in ["__oxia/session/", "too_short"] {
        assert_eq!(key_to_id(key.as_bytes()), None, "{key}");
    }
}

/// The id of the key of a session is read as Go's `strconv.ParseInt` reads it
/// in base 16: with an optional sign, the digits in either case, and only if
/// it fits.
#[test]
fn test_key_to_id_parses_as_go() {
    let cases: [(&[u8], Option<i64>); 8] = [
        (b"__oxia/session/+00000000000000f", Some(15)),
        (b"__oxia/session/000000000000C0DE", Some(0xc0de)),
        (b"__oxia/session/7fffffffffffffff", Some(i64::MAX)),
        (b"__oxia/session/1", Some(1)),
        (b"__oxia/session/8000000000000000", None),
        (b"__oxia/session/0x00000000000001", None),
        (b"__oxia/session/\xff", None),
        (b"__oxia/session_0000000000003039", None),
    ];
    for (key, id) in cases {
        assert_eq!(key_to_id(key), id, "{}", key.escape_ascii());
    }
}

/// The timeout of a new session is from 2 s to 5 min, as Go's `createSession`
/// checks it.
#[test]
fn test_validate_session_timeout() {
    for timeout_ms in [2_000, 300_000] {
        assert_eq!(validate_session_timeout(timeout_ms), Ok(()), "{timeout_ms}");
    }
    for timeout_ms in [0, 1_999, 300_001, 3_600_000] {
        let err = validate_session_timeout(timeout_ms).unwrap_err();
        assert_eq!(err, SessionError::InvalidSessionTimeout { timeout_ms });
        assert_eq!(
            err.to_string(),
            format!("timeoutMs={timeout_ms}: oxia: invalid session timeout")
        );
    }
}

/// The keep-alive and the close of a session that isn't live fail.
#[test]
fn test_session_manager_close_session() {
    let mut manager = SessionManager::new();
    manager.start_session(1, 10_000, b"client", at(0));
    manager.start_session(2, 10_000, b"client", at(0));

    manager.close_session(1).unwrap();
    assert_eq!(
        manager.keep_alive(1, at(1)),
        Err(SessionError::SessionNotFound)
    );
    assert_eq!(manager.close_session(1), Err(SessionError::SessionNotFound));
    assert_eq!(
        SessionError::SessionNotFound.to_string(),
        "oxia: session not found"
    );
    assert_eq!(manager.sessions.keys().collect::<Vec<_>>(), [&2]);
    assert_eq!(manager.queue.iter().collect::<Vec<_>>(), [&(at(10), 2)]);
}

/// The keep-alive of a session allocates nothing.
#[test]
fn test_session_manager_keep_alive_allocations() {
    let mut manager = SessionManager::new();
    manager.start_session(1, 10_000, b"client", at(0));
    let (n, result) = allocations(|| manager.keep_alive(1, at(1)));
    assert_eq!(result, Ok(()));
    assert_eq!(n, 0);
}

/// A stopped manager, of a term that ended, drops its sessions, and fails the
/// calls with NodeIsNotLeader, which the clients retry on the leader of the
/// shard: it restores the sessions from the database.
#[test]
fn test_session_manager_stop() {
    let mut manager = SessionManager::new();
    manager.start_session(1, 10_000, b"client", at(0));
    manager.stop();
    assert!(manager.sessions.is_empty());
    assert!(manager.queue.is_empty());
    assert_eq!(
        manager.keep_alive(1, at(1)),
        Err(SessionError::NodeIsNotLeader)
    );
    assert_eq!(manager.close_session(1), Err(SessionError::NodeIsNotLeader));
    assert_eq!(
        SessionError::NodeIsNotLeader.to_string(),
        "oxia: node is not leader"
    );
}

/// The status of an error has the code and the reason of its protocol error,
/// and the error's own text.
#[test]
fn test_error_status() {
    for (error, protocol) in [
        (
            SessionError::InvalidSessionTimeout { timeout_ms: 1 },
            ProtocolError::InvalidSessionTimeout,
        ),
        (
            SessionError::SessionNotFound,
            ProtocolError::SessionNotFound,
        ),
        (
            SessionError::NodeIsNotLeader,
            ProtocolError::NodeIsNotLeader,
        ),
    ] {
        let status = grpc::Status::from(error);
        assert_eq!(status, protocol.status(error.to_string(), None), "{error}");
        assert_eq!(ProtocolError::from_status(&status), Some(protocol));
    }
}

/// A new leader restores the sessions whatever the key sorting of the shard,
/// with their own timeout and client: with the natural sorting, the shadow
/// keys of the ephemeral records sort among the keys of the sessions, and
/// their empty values are not taken for metadata. The sessions are queued at
/// the time of the restore plus their timeout.
#[test]
fn test_read_sessions_follows_key_sorting() {
    for encoder in [Encoder::Hierarchical, Encoder::Natural] {
        simulate(async |stores| {
            let mut db = stores.open(encoder).await;
            let ids = [SESSION_ID, SESSION_ID + 1];
            let mut requests = Vec::new();
            for (i, id) in ids.into_iter().enumerate() {
                requests.push(put(session_of(id), metadata(2_000, "client")));
                requests.push(PutRequest {
                    session_id: Some(id),
                    ..put(format!("/ephemeral-{i}"), "a")
                });
            }
            let response = write_with(
                &mut db,
                &puts(requests),
                0,
                0,
                &mut WrapperUpdateCallback::default(),
            )
            .await
            .unwrap();
            assert_eq!(put_statuses(&response), [Status::OK; 4]);

            let stored = read_sessions(&db).await.unwrap();
            let mut manager = SessionManager::new();
            assert!(manager.initialize(stored, at(1)).is_empty());
            for id in ids {
                let session = &manager.sessions[&id];
                assert_eq!(session.timeout, Duration::from_secs(2), "{encoder:?}");
                assert_eq!(&*session.client_identity, b"client", "{encoder:?}");
            }
            let queue: Vec<_> = manager.queue.iter().copied().collect();
            assert_eq!(queue, ids.map(|id| (at(3), id)), "{encoder:?}");
            db.close().await.unwrap();
        });
    }
}

/// A new leader restores the sessions it can read, and skips the keys of the
/// sessions and the shadow keys that it can't parse, with a warning, rather
/// than fail its election. A session whose metadata doesn't parse still has
/// its key: its ephemeral records are not orphaned.
#[test]
fn test_read_sessions_skips_malformed_sessions() {
    let shadow_of_9 = |suffix: &str| [session_of(9), suffix.as_bytes().to_vec()].concat();
    let malformed_keys = [
        b"__oxia/session/zzzzzzzzzzzzzzzz".to_vec(),
        session_of(7777),
        // Shadow keys: no separator after the key of the session, a session
        // id that isn't hex, keys that aren't escaped right, and an empty
        // key. Session 9 has no key, and records at "e9" and "".
        shadow_of_9("xe9"),
        b"__oxia/session/yyyyyyyyyyyyyyyy/e9".to_vec(),
        shadow_of_9("/%zz"),
        shadow_of_9("/e9%zz"),
        shadow_of_9("/"),
    ];
    let mut requests: Vec<PutRequest> = malformed_keys.iter().map(|key| put(key, "")).collect();
    // Not a session metadata
    requests[1].value = vec![0xff];
    requests.push(put(session_of(SESSION_ID), metadata(60_000, "client")));
    requests.push(PutRequest {
        session_id: Some(7777),
        ..put("e", "v")
    });
    let request = puts(requests);
    let record_of_9 = StorageEntry {
        value: b"v".to_vec(),
        session_id: Some(9),
        ..Default::default()
    }
    .encode_to_vec();
    let logs = capture_logs(|| {
        simulate(async |stores| {
            // The natural sorting places the shadow keys among the keys of
            // the sessions
            let mut db = stores.open(Encoder::Natural).await;
            let mut callback = WrapperUpdateCallback::default();
            let response = write_with(&mut db, &request, 0, 0, &mut callback)
                .await
                .unwrap();
            assert_eq!(put_statuses(&response), [Status::OK; 9]);
            for key in [&b"e9"[..], b""] {
                put_raw(&db, key, &record_of_9).await;
            }

            let stored = read_sessions(&db).await.unwrap();
            let mut manager = SessionManager::new();
            assert!(manager.initialize(stored, at(0)).is_empty());
            assert_eq!(manager.keep_alive(SESSION_ID, at(0)), Ok(()));
            assert_eq!(manager.sessions.len(), 1);
            db.close().await.unwrap();
        });
    });
    let logs: Vec<&str> = logs
        .iter()
        .map(String::as_str)
        .filter(|line| !line.contains("Session started"))
        .collect();
    assert_eq!(
        logs,
        [
            "INFO oxia_dataserver::controller::lead::session_manager: Recovered sessions count=3",
            "WARN oxia_dataserver::controller::lead::session_manager: error unmarshalling session \
             metadata error=unexpected end of buffer session_id=7777 key=__oxia/session/0000000000001e61",
            "WARN oxia_dataserver::controller::lead::session_manager: error parsing session key \
             key=__oxia/session/zzzzzzzzzzzzzzzz",
        ]
    );
}

/// A new leader fails its election on a damaged record of a session, as Go's
/// read of the record fails.
#[test]
fn test_read_sessions_fails_on_damaged_record() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        put_raw(&db, &session_of(SESSION_ID), &[0xff]).await;
        let err = read_sessions(&db).await.unwrap_err();
        assert!(
            matches!(&err, db::DbError::CorruptedRecord { key, .. }
                if *key == session_of(SESSION_ID)),
            "{err}"
        );
        db.close().await.unwrap();
    });
}

/// A new leader finds the ephemeral records that the end of their session
/// left behind, before FEATURE_EPHEMERAL_CLEANUP_NATURAL_SORTING, through
/// their shadow keys: those of a session that has no key, whose record exists
/// and is still of the session.
#[test]
fn test_read_sessions_orphaned_records() {
    simulate(async |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let mut callback = WrapperUpdateCallback::default();
        let (closed, live) = (SESSION_ID, SESSION_ID + 1);
        let ephemeral = |key: &str, id| PutRequest {
            session_id: Some(id),
            ..put(key, key)
        };
        let mut requests = vec![
            put(session_of(closed), metadata(60_000, "")),
            put(session_of(live), metadata(60_000, "")),
            ephemeral("live", live),
        ];
        for key in EPHEMERAL_KEYS_BELOW_SLASH
            .iter()
            .chain(&EPHEMERAL_KEYS_ABOVE_SLASH)
        {
            requests.push(ephemeral(key, closed));
        }
        // The end of the session leaves its records above '/' behind
        let end = WriteRequest {
            deletes: vec![DeleteRequest {
                key: session_of(closed),
                ..Default::default()
            }],
            ..Default::default()
        };
        // A record left behind can be overwritten, and then it's no longer
        // the ephemeral record of the session. A shadow key doesn't get a
        // record deleted if the record isn't the session's, or if there is
        // none: right after the shadow key of a record of the session.
        let overwrites = puts(vec![
            put("a", "regular"),
            ephemeral("A", live),
            put(shadow_of(closed, b"not-ephemeral"), ""),
            put("not-ephemeral", "regular"),
            put(shadow_of(closed, b"0eph-gone"), ""),
        ]);
        for (offset, request) in [puts(requests), end, overwrites].iter().enumerate() {
            let offset = i64::try_from(offset).unwrap();
            write_with(&mut db, request, offset, 0, &mut callback)
                .await
                .unwrap();
        }

        let stored = read_sessions(&db).await.unwrap();
        let mut manager = SessionManager::new();
        let mut orphaned = manager.initialize(stored, at(0));
        orphaned.sort();
        let mut expected: Vec<Vec<u8>> = EPHEMERAL_KEYS_ABOVE_SLASH
            .iter()
            .filter(|key| !["a", "A"].contains(key))
            .map(|key| key.as_bytes().to_vec())
            .collect();
        expected.sort();
        assert_eq!(orphaned, expected);
        assert_eq!(manager.sessions.keys().collect::<Vec<_>>(), [&live]);
        db.close().await.unwrap();
    });
}

/// A new leader fails its election when it can't read the sessions: the list
/// of their keys, a step of that list, or the read of an orphaned record. The
/// simulated filesystem fails each of the operations of the reads in turn,
/// from a cache that is empty, with the records in blocks of their own. Go's
/// other case, a session whose metadata is gone by the time it's read, can't
/// happen: the metadata is read with the key.
#[test]
fn test_read_sessions_fails_when_reads_fail() {
    let mut failures = 0;
    let logs = capture_logs(|| {
        failures = simulate(async |stores| {
            let mut db = stores.open(Encoder::Natural).await;
            let mut callback = WrapperUpdateCallback::default();
            // Values longer than a block of a table, of 16 KiB
            let large = "x".repeat(20 * 1024);
            // A first table, with the record that the end of a session leaves
            // behind. The session sorts after the live sessions, below
            let ended = SESSION_ID + 3;
            let sessions = puts(vec![
                put(session_of(ended), metadata(60_000, "")),
                PutRequest {
                    session_id: Some(ended),
                    ..put("orphan", &large)
                },
                // After the internal keys that the open reads past the keys
                // of the sessions, so that it stops before the block of the
                // orphaned record
                put("a", &large),
            ]);
            let end = WriteRequest {
                deletes: vec![DeleteRequest {
                    key: session_of(ended),
                    ..Default::default()
                }],
                ..Default::default()
            };
            for (offset, request) in [sessions, end].iter().enumerate() {
                let offset = i64::try_from(offset).unwrap();
                write_with(&mut db, request, offset, 0, &mut callback)
                    .await
                    .unwrap();
            }
            db.close().await.unwrap();
            // A second table, with the live sessions and the commit offset,
            // which the open reads. The open also reads the block of the last
            // session: the list starts in the block of the first, and steps
            // into that of the second
            let mut db = stores.open(Encoder::Natural).await;
            let live = (0..3)
                .map(|i| put(session_of(SESSION_ID + i), metadata(60_000, &large)))
                .collect();
            write_with(&mut db, &puts(live), 2, 0, &mut callback)
                .await
                .unwrap();
            db.close().await.unwrap();

            let mut failures = 0;
            for n in 1.. {
                let db = Db::open(&stores.cold_factory(), NAMESPACE, 1, None)
                    .await
                    .unwrap();
                let ops = stores.fs.ops();
                stores.fs.fail_at(n);
                let stored = read_sessions(&db).await;
                stores.fs.stop_failing();
                let failed = stores.fs.ops() - ops >= n;
                match stored {
                    Ok(stored) => {
                        assert!(!failed, "{n}: the read ignored a failure");
                        assert_eq!(stored.sessions.len(), 3, "{n}");
                        assert_eq!(stored.orphaned_records, [b"orphan"], "{n}");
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
            failures
        });
    });
    // The runs that read the list log the sessions it holds: the last one,
    // which succeeds, and those that fail to read the orphaned record
    let recovered = logs
        .iter()
        .filter(|line| line.contains("Recovered sessions"));
    let orphan_failures = recovered.count() - 1;
    assert!(orphan_failures > 0);
    assert!(failures > orphan_failures, "{failures}");
}

/// The manager logs the starts and the closes of the sessions at the debug
/// level, and the calls for sessions that aren't live as warnings, with Go's
/// messages.
#[test]
fn test_session_manager_logs() {
    let logs = capture_logs(|| {
        let mut manager = SessionManager::new();
        manager.start_session(1, 10_000, b"client", at(0));
        manager.close_session(1).unwrap();
        manager.keep_alive(1, at(1)).unwrap_err();
    });
    let prefix = "oxia_dataserver::controller::lead";
    assert_eq!(
        logs,
        [
            format!(
                "DEBUG {prefix}::session: Session started session_id=1 client_identity=client \
                 session_timeout=10s"
            ),
            format!(
                "DEBUG {prefix}::session_manager: Session closing session_id=1 \
                 client_identity=client"
            ),
            format!("WARN {prefix}::session_manager: Session not found session_id=1"),
        ]
    );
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
            matches!(&err, db::DbError::InvalidShadowKey { key } if *key == shadow),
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
) -> Result<Status, db::DbError> {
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
) -> Result<(), db::DbError> {
    let bytes = entry.encode_to_vec();
    let view = StorageEntryView::decode_view(&bytes).unwrap();
    let notifications = &mut Notifications::default();
    let (buf, record) = (&mut Vec::new(), &mut Vec::new());
    on_delete(batch, notifications, key, &view, features, buf, record).await
}

/// The time `secs` seconds into a test.
fn at(secs: u64) -> Instant {
    Instant::default() + Duration::from_secs(secs)
}

/// The value of the key of a session: its metadata, with the timeout
/// `timeout_ms` and the client `identity`.
fn metadata(timeout_ms: u32, identity: &str) -> Vec<u8> {
    SessionMetadata {
        timeout_ms,
        identity: identity.as_bytes().to_vec(),
        ..Default::default()
    }
    .encode_to_vec()
}

/// The lines that `run` logs about the sessions, from the debug level,
/// without their time.
fn capture_logs(run: impl FnOnce()) -> Vec<String> {
    // As in test_db_process_write_logs_operations_at_debug_level: with a
    // second subscriber, each log asks the subscriber of its thread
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
    tracing::subscriber::with_default(subscriber, run);
    logs.text()
        .lines()
        .filter(|line| line.contains(" oxia_dataserver::controller::lead::session"))
        .map(|line| line.trim_start().to_owned())
        .collect()
}
