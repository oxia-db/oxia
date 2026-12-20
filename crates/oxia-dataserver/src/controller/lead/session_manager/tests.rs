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

use std::rc::Weak;

use buffa::{Message, MessageView};
use oxia_common::compare::Encoder;
use oxia_common::hash::xxh332;
use oxia_common::metric::labels_for_shard;
use oxia_proto::io::oxia::proto::v1::{
    CloseSessionRequestView, CloseSessionResponse, CreateSessionRequest, CreateSessionRequestView,
    DeleteRequest, HashRange, PutRequest, Status, WriteRequest, WriteResponse,
};
use oxia_proto::proto::{SessionMetadata, StorageEntry};
use oxia_proto::replication::{
    DeleteShardRequest, DeleteShardRequestView, LogEntryView, ServingStatus,
};
#[cfg(not(target_env = "msvc"))]
use oxia_runtime::allocation::allocated_bytes;
use roble::sim::SimFs;

use super::*;
use crate::controller::lead::WrapperUpdateCallback;
use crate::controller::lead::leader_controller::tests::{
    Env as LeaderEnv, Lc, become_leader, capture_logs as leader_capture_logs, new_term,
    simulate as leader_simulate,
};
use crate::controller::lead::tests::{
    Write, assert_writes, count_read_failures, index_key_of, keys, new_kv, put_records, session_of,
    shadow_of,
};
use crate::controller::statemachine::apply_log_entry_with_split_filter;
use crate::controller::statemachine::tests::write_entry;
use crate::db::kvstore::tests::kv_metric;
use crate::db::tests::{
    Logs, NAMESPACE, get, get_value, index, notification_batch, notification_keys, put, put_raw,
    put_statuses, puts, simulate, stored_value, text, write_with,
};
use crate::db::{Db, filter_db_for_split};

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
    let mut manager = SessionManager::new(&[]);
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
#[cfg(not(target_env = "msvc"))]
fn test_session_manager_keep_alive_allocations() {
    let mut manager = SessionManager::new(&[]);
    manager.start_session(1, 10_000, b"client", at(0));
    let (n, result) = allocated_bytes(|| manager.keep_alive(1, at(1)));
    assert_eq!(result, Ok(()));
    assert_eq!(n, 0);
}

/// A stopped manager, of a term that ended, drops its sessions, and fails the
/// calls with NodeIsNotLeader, which the clients retry on the leader of the
/// shard: it restores the sessions from the database.
#[test]
fn test_session_manager_stop() {
    let mut manager = SessionManager::new(&[]);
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
            let db = stores.open(encoder).await;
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
                &db,
                &puts(requests),
                0,
                0,
                &mut WrapperUpdateCallback::default(),
            )
            .await
            .unwrap();
            assert_eq!(put_statuses(&response), [Status::OK; 4]);

            let stored = read_sessions(&db).await.unwrap();
            let mut manager = SessionManager::new(&[]);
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
            let db = stores.open(Encoder::Natural).await;
            let mut callback = WrapperUpdateCallback::default();
            let response = write_with(&db, &request, 0, 0, &mut callback)
                .await
                .unwrap();
            assert_eq!(put_statuses(&response), [Status::OK; 9]);
            for key in [&b"e9"[..], b""] {
                put_raw(&db, key, &record_of_9).await;
            }

            let stored = read_sessions(&db).await.unwrap();
            let mut manager = SessionManager::new(&[]);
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
        let db = stores.open(Encoder::Natural).await;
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
            write_with(&db, request, offset, 0, &mut callback)
                .await
                .unwrap();
        }

        let stored = read_sessions(&db).await.unwrap();
        let mut manager = SessionManager::new(&[]);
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
            let db = stores.open(Encoder::Natural).await;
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
                write_with(&db, request, offset, 0, &mut callback)
                    .await
                    .unwrap();
            }
            db.close().await.unwrap();
            // A second table, with the live sessions and the commit offset,
            // which the open reads. The open also reads the block of the last
            // session: the list starts in the block of the first, and steps
            // into that of the second
            let db = stores.open(Encoder::Natural).await;
            let live = (0..3)
                .map(|i| put(session_of(SESSION_ID + i), metadata(60_000, &large)))
                .collect();
            write_with(&db, &puts(live), 2, 0, &mut callback)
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
        let mut manager = SessionManager::new(&[]);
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

#[test]
fn test_split_child_session_created_during_catch_up() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Hierarchical).await;
        let session_id = 10;
        let mid = u32::MAX / 2;
        let child = if xxh332(&session_of(session_id)) <= mid {
            HashRange {
                min: mid + 1,
                max: u32::MAX,
                ..HashRange::default()
            }
        } else {
            HashRange {
                min: 0,
                max: mid,
                ..HashRange::default()
            }
        };
        let key = (0..1000)
            .map(|i| format!("ephemeral-{i}"))
            .find(|key| (child.min..=child.max).contains(&xxh332(key.as_bytes())))
            .unwrap();
        let metadata = SessionMetadata {
            timeout_ms: 5000,
            ..SessionMetadata::default()
        };
        let session_put = PutRequest {
            key: session_of(session_id),
            value: metadata.encode_to_vec(),
            ..PutRequest::default()
        };
        let ephemeral_put = PutRequest {
            session_id: Some(session_id),
            ..put(&key, "v")
        };
        for (offset, put) in [(session_id, session_put), (session_id + 1, ephemeral_put)] {
            let entry = write_entry(offset, puts(vec![put])).encode_to_vec();
            let entry = LogEntryView::decode_view(&entry).unwrap();
            apply_log_entry_with_split_filter(
                &db,
                &entry,
                &mut WrapperUpdateCallback::default(),
                &child,
                &mut WriteResponse::default(),
            )
            .await
            .unwrap();
        }

        let response = get(&db, &get_value(&key)).await.unwrap();
        assert_eq!(response.status.as_known(), Some(Status::OK));
        assert_eq!(response.version.session_id, Some(session_id));
        db.close().await.unwrap();
    });
}

#[test]
fn test_split_child_record_internal_keys_follow_partition_key() {
    let mid = u32::MAX / 2;
    let partition_key = "pk-7";
    let session_id = 1;
    let records: Vec<String> = (0..20)
        .map(|i| format!("{partition_key}/rec-{i:06}"))
        .collect();
    for child in [(0, mid), (mid + 1, u32::MAX)] {
        simulate(async |stores| {
            let child = HashRange {
                min: child.0,
                max: child.1,
                ..HashRange::default()
            };
            let db = stores.open(Encoder::Hierarchical).await;
            let mut write = puts(vec![PutRequest {
                key: session_of(session_id),
                ..PutRequest::default()
            }]);
            for key in &records {
                write.puts.push(PutRequest {
                    partition_key: Some(partition_key.into()),
                    session_id: Some(session_id),
                    secondary_indexes: vec![index("pk", partition_key)],
                    ..put(key, "v")
                });
            }
            write_with(
                &db,
                &write,
                session_id,
                0,
                &mut WrapperUpdateCallback::default(),
            )
            .await
            .unwrap();

            filter_db_for_split(db.raw_kv(), &child).await.unwrap();

            let owner = (child.min..=child.max).contains(&xxh332(partition_key.as_bytes()));
            for record in &records {
                let record = record.as_bytes();
                let index_key = index_key_of(record, "pk", partition_key);
                for key in [record.to_vec(), index_key, shadow_of(session_id, record)] {
                    assert_eq!(
                        stored_value(&db, &key).await.is_some(),
                        owner,
                        "{}",
                        key.escape_ascii()
                    );
                }
            }
            db.close().await.unwrap();
        });
    }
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

#[test]
fn test_session_manager_active_sessions_metric() {
    let namespace = "active-sessions-metric";
    let active = || kv_metric("oxia_server_session_active_count", namespace);
    let mut manager = SessionManager::new(&labels_for_shard(namespace, 1));
    manager.start_session(1, 600_000, b"client", at(0));
    manager.start_session(2, 600_000, b"client", at(0));
    assert_eq!(active(), Some(2.0));

    manager.remove_session(1);
    assert_eq!(active(), Some(1.0));

    // Second remove of the same id: the no-op loser of a close/expiry race
    manager.remove_session(1);
    assert_eq!(active(), Some(1.0));

    manager.stop();
    assert_eq!(active(), Some(0.0));
}

/// The checksums of the writes are those that Go records, but for the
/// ephemeral put over the record of its own session with
/// FEATURE_SESSION_SHADOW_SKIP_SAME_SESSION, which writes a batch of its own.
#[test]
fn test_session_shadow_skip_same_session_checksum() {
    let checksums = |enabled: bool| {
        simulate(async |stores| {
            let db = stores.open(Encoder::Hierarchical).await;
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
                write_with(&db, write, offset as i64, 0, &mut callback)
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
            let db = stores.open(Encoder::Natural).await;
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
            let response = write_with(&db, &setup, 0, 0, &mut callback).await.unwrap();
            assert_eq!(put_statuses(&response), [Status::OK; 6]);
            let end = WriteRequest {
                deletes: vec![DeleteRequest {
                    key: session_of(SESSION_ID),
                    ..Default::default()
                }],
                ..Default::default()
            };
            write_with(&db, &end, 1, 0, &mut callback).await.unwrap();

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

/// The end of a session that cleans up the secondary indexes of its ephemeral
/// records fails on a record that doesn't decode, rather than leave its
/// entries behind.
#[test]
fn test_session_update_operation_callback_on_delete_with_entry_fails_on_damaged_record() {
    simulate(async |stores| {
        let kv = new_kv(&stores, 1, Encoder::Natural).await;
        let session = session_of(SESSION_ID);
        let shadow = shadow_of(SESSION_ID, b"/a");
        put_records(&kv, &[(&shadow, b""), (b"/a", &[0xff])]).await;

        let mut batch = kv.write_batch();
        let entry = StorageEntry::default();
        let mut features = Features::NONE;
        features.insert(Feature::FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP);
        let err = session_on_delete(&mut batch, &session, &entry, features)
            .await
            .unwrap_err();
        assert!(
            matches!(&err, db::DbError::CorruptedRecord { key, .. } if key == b"/a"),
            "{err}"
        );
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
            let db = Db::open(&factory, NAMESPACE, 1, None).await.unwrap();
            let ops = stores.fs.ops();
            stores.fs.fail_at(n);
            let written =
                write_with(&db, &request, 0, 0, &mut WrapperUpdateCallback::default()).await;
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

#[test]
fn test_session_manager_through_the_leader() {
    leader_simulate(async |env| {
        let lc = leader(&env, Encoder::Hierarchical, &[]).await;
        for timeout_ms in [60 * 60 * 1000, 1000] {
            let err = create_session(&lc, timeout_ms).await.unwrap_err();
            assert!(
                matches!(
                    err,
                    LeaderError::Session(SessionError::InvalidSessionTimeout { .. })
                ),
                "{err}"
            );
        }

        let id = create_session(&lc, 5000).await.unwrap();
        assert_eq!(session_metadata(&lc, id).await.unwrap().timeout_ms, 5000);
        close_session(&lc, id).await.unwrap();
        assert_eq!(session_metadata(&lc, id).await, None);

        let expired = create_session(&lc, 2000).await.unwrap();
        assert_ne!(expired, id);
        assert!(session_metadata(&lc, expired).await.is_some());
        env.runtime.sleep(Duration::from_secs(3)).await;
        assert_eq!(session_metadata(&lc, expired).await, None);

        let kept = create_session(&lc, 2000).await.unwrap();
        for _ in 0..6 {
            env.runtime.sleep(Duration::from_secs(1)).await;
            lc.keep_alive(kept).await.unwrap();
        }
        assert!(session_metadata(&lc, kept).await.is_some());
        env.runtime.sleep(Duration::from_secs(3)).await;
        assert_eq!(session_metadata(&lc, kept).await, None);

        let ephemeral = create_session(&lc, 2000).await.unwrap();
        put_ephemeral(&lc, b"a/b", ephemeral).await;
        assert_eq!(lc.value_of(b"a/b").await.as_deref(), Some(&b"a/b"[..]));
        env.runtime.sleep(Duration::from_secs(3)).await;
        assert_eq!(session_metadata(&lc, ephemeral).await, None);
        assert_eq!(lc.value_of(b"a/b").await, None);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_multiple_sessions_expiry() {
    leader_simulate(async |env| {
        let lc = leader(&env, Encoder::Hierarchical, &[]).await;
        let first = create_session(&lc, 4000).await.unwrap();
        let second = create_session(&lc, 2000).await.unwrap();
        put_ephemeral(&lc, b"/ephemeral-1", first).await;
        put_ephemeral(&lc, b"/ephemeral-2", second).await;

        env.runtime.sleep(Duration::from_secs(3)).await;
        assert_eq!(session_metadata(&lc, second).await, None);
        assert!(lc.value_of(b"/ephemeral-1").await.is_some());
        assert_eq!(lc.value_of(b"/ephemeral-2").await, None);

        env.runtime.sleep(Duration::from_secs(2)).await;
        assert_eq!(session_metadata(&lc, first).await, None);
        assert_eq!(lc.value_of(b"/ephemeral-1").await, None);
        lc.close().await.unwrap();
    });
}

/// The manager counts the sessions created, closed and expired, and those
/// live, which the end of the term drops. Not in the Go tests.
#[test]
fn test_session_manager_records_the_sessions() {
    leader_simulate(async |env| {
        let namespace = "session-metrics";
        let lc = env.open_in(namespace).await;
        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, &[]).await.unwrap();
        let value = |name| kv_metric(name, namespace);
        let closed = create_session(&lc, 2000).await.unwrap();
        create_session(&lc, 2000).await.unwrap();
        create_session(&lc, 60_000).await.unwrap();
        close_session(&lc, closed).await.unwrap();
        env.runtime.sleep(Duration::from_secs(3)).await;

        assert_eq!(value("oxia_server_sessions_created_count_total"), Some(3.0));
        assert_eq!(value("oxia_server_sessions_closed_count_total"), Some(1.0));
        assert_eq!(value("oxia_server_sessions_expired_count_total"), Some(1.0));
        assert_eq!(value("oxia_server_session_active_count"), Some(1.0));
        new_term(&lc, 2).await.unwrap();
        assert_eq!(value("oxia_server_session_active_count"), Some(0.0));
        lc.close().await.unwrap();
    });
}

#[test]
fn test_session_manager_mass_expiry() {
    leader_simulate(async |env| {
        let lc = leader(&env, Encoder::Hierarchical, &[]).await;
        let mut ids = Vec::new();
        for _ in 0..2 * 128 + 10 {
            ids.push(create_session(&lc, 2000).await.unwrap());
        }
        put_ephemeral(&lc, b"/mass-expiry-ephemeral", ids[0]).await;

        env.runtime.sleep(Duration::from_secs(3)).await;
        for id in ids {
            assert_eq!(session_metadata(&lc, id).await, None);
        }
        assert_eq!(lc.value_of(b"/mass-expiry-ephemeral").await, None);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_session_manager_close_during_expiry() {
    leader_simulate(async |env| {
        let lc = leader(&env, Encoder::Hierarchical, &[]).await;
        for _ in 0..100 {
            create_session(&lc, 2000).await.unwrap();
        }
        env.runtime.sleep(Duration::from_millis(2010)).await;
        lc.close().await.unwrap();
    });
}

#[test]
fn test_session_manager_stop_during_expiry_proposal() {
    for stop in ["new term", "close", "delete shard"] {
        leader_simulate(async |env| {
            let lc = leader(&env, Encoder::Hierarchical, &[]).await;
            let id = create_session(&lc, 60_000).await.unwrap();
            let sessions = lc.leading_sessions();
            expire_now(&sessions, id);
            match stop {
                "new term" => {
                    new_term(&lc, 2).await.unwrap();
                }
                "close" => lc.close().await.unwrap(),
                _ => {
                    let request = DeleteShardRequest {
                        shard: 1,
                        term: 1,
                        ..DeleteShardRequest::default()
                    };
                    let bytes = request.encode_to_vec();
                    lc.delete_shard(&DeleteShardRequestView::decode_view(&bytes).unwrap())
                        .await
                        .unwrap();
                }
            }
            assert!(sessions.is_stopped(), "{stop}");
            env.runtime.sleep(Duration::from_secs(1)).await;
            if stop == "new term" {
                assert!(session_metadata(&lc, id).await.is_some());
            }
            lc.close().await.unwrap();
        });
    }
}

#[test]
fn test_session_manager_stopped_manager_does_not_write() {
    leader_simulate(async |env| {
        let lc = leader(&env, Encoder::Hierarchical, &[]).await;
        let id = create_session(&lc, 60_000).await.unwrap();
        let stopped = lc.leading_sessions();
        expire_now(&stopped, id);
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[]).await.unwrap();
        env.runtime.sleep(Duration::from_secs(1)).await;

        assert!(session_metadata(&lc, id).await.is_some());
        lc.keep_alive(id).await.unwrap();
        let err = stopped.keep_alive(id).unwrap_err();
        assert_eq!(err, SessionError::NodeIsNotLeader);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_session_manager_session_calls_during_new_terms() {
    leader_simulate(async |env| {
        let lc = leader(&env, Encoder::Hierarchical, &[]).await;
        let kept_alive = create_session(&lc, 60_000).await.unwrap();
        let runtime = env.runtime.clone();
        let deadline = runtime.now() + Duration::from_secs(2);
        let client = runtime.spawn({
            let (lc, runtime) = (Rc::clone(&lc), runtime.clone());
            async move {
                let mut created = 0;
                while runtime.now() < deadline {
                    runtime.sleep(Duration::from_millis(1)).await;
                    let id = match create_session(&lc, 2000).await {
                        Ok(id) => id,
                        Err(err) => {
                            check_session_call_error(err);
                            continue;
                        }
                    };
                    created += 1;
                    runtime.sleep(Duration::from_millis(1)).await;
                    if let Err(err) = lc.keep_alive(id).await {
                        check_session_call_error(err);
                    }
                    runtime.sleep(Duration::from_millis(1)).await;
                    if let Err(err) = close_session(&lc, id).await {
                        check_session_call_error(err);
                    }
                }
                created
            }
        });
        let keeper = runtime.spawn({
            let (lc, runtime) = (Rc::clone(&lc), runtime.clone());
            async move {
                while runtime.now() < deadline {
                    if let Err(err) = lc.keep_alive(kept_alive).await {
                        check_session_call_error(err);
                    }
                    runtime.sleep(Duration::from_millis(1)).await;
                }
            }
        });
        let mut term = 2;
        while runtime.now() < deadline {
            new_term(&lc, term).await.unwrap();
            become_leader(&lc, term, 1, &[]).await.unwrap();
            runtime.sleep(Duration::from_millis(1)).await;
            term += 1;
        }
        assert!(client.await > 0);
        keeper.await;
        lc.close().await.unwrap();
    });
}

fn check_session_call_error(err: LeaderError) {
    assert!(
        matches!(
            err,
            LeaderError::NotLeader
                | LeaderError::Session(SessionError::NodeIsNotLeader)
                | LeaderError::NotApplied { .. }
        ),
        "{err}"
    );
}

#[test]
fn test_session_manager_session_calls_on_node_not_leading() {
    leader_simulate(async |env| {
        let lc = leader(&env, Encoder::Hierarchical, &[]).await;
        let id = create_session(&lc, 60_000).await.unwrap();
        let term_one = lc.leading_sessions();

        new_term(&lc, 2).await.unwrap();
        assert_not_leader(&lc, id).await;
        assert_eq!(
            term_one.keep_alive(id).unwrap_err(),
            SessionError::NodeIsNotLeader
        );
        let err = term_one
            .close_session(&lc, &close_request(id))
            .await
            .unwrap_err();
        assert!(
            matches!(err, LeaderError::Session(SessionError::NodeIsNotLeader)),
            "{err}"
        );

        lc.close().await.unwrap();
        drop(lc);
        let restarted = env.open().await;
        assert_not_leader(&restarted, id).await;

        new_term(&restarted, 3).await.unwrap();
        become_leader(&restarted, 3, 1, &[]).await.unwrap();
        restarted.keep_alive(id).await.unwrap();
        close_session(&restarted, id).await.unwrap();
        restarted.close().await.unwrap();
    });
}

#[test]
fn test_session_manager_reopening() {
    leader_simulate(async |env| {
        let lc = leader(&env, Encoder::Hierarchical, &[]).await;
        lc.write(puts(vec![
            put("/ledgers", "a"),
            put("/admin", "a"),
            put("/test", "a"),
        ]))
        .await
        .unwrap();
        let id = create_session(&lc, 5000).await.unwrap();
        assert_eq!(session_metadata(&lc, id).await.unwrap().timeout_ms, 5000);
        put_ephemeral(&lc, b"/a/b", id).await;
        assert_eq!(lc.value_of(b"/a/b").await.as_deref(), Some(&b"/a/b"[..]));

        let lc = reopen(&env, lc, Encoder::Hierarchical).await;
        assert_eq!(session_metadata(&lc, id).await.unwrap().timeout_ms, 5000);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_session_manager_reopening_key_sorting() {
    for key_sorting in [Encoder::Hierarchical, Encoder::Natural] {
        leader_simulate(async |env| {
            let lc = leader(&env, key_sorting, &[]).await;
            let mut ids = Vec::new();
            for i in 0..2 {
                let id = create_session(&lc, 2000).await.unwrap();
                put_ephemeral(&lc, format!("/ephemeral-{i}").as_bytes(), id).await;
                ids.push(id);
            }

            let lc = reopen(&env, lc, key_sorting).await;
            let sessions = lc.leading_sessions();
            for &id in &ids {
                lc.keep_alive(id).await.unwrap();
                let manager = sessions.manager.borrow();
                assert_eq!(manager.sessions[&id].timeout, Duration::from_secs(2));
            }

            env.runtime.sleep(Duration::from_secs(3)).await;
            for (i, &id) in ids.iter().enumerate() {
                assert_eq!(session_metadata(&lc, id).await, None);
                let key = format!("/ephemeral-{i}");
                assert_eq!(lc.value_of(key.as_bytes()).await, None);
            }
            lc.close().await.unwrap();
        });
    }
}

#[test]
fn test_session_manager_initialize_skips_malformed_sessions() {
    leader_simulate(async |env| {
        let lc = leader(&env, Encoder::Natural, &[]).await;
        let id = create_session(&lc, 60_000).await.unwrap();
        let malformed_metadata = 7777;
        let mut malformed_keys = vec![
            b"__oxia/session/zzzzzzzzzzzzzzzz".to_vec(),
            session_of(malformed_metadata),
            [session_of(9), b"x".to_vec()].concat(),
            b"__oxia/session/yyyyyyyyyyyyyyyy/a".to_vec(),
            [session_of(9), b"/%zz".to_vec()].concat(),
            [session_of(9), b"/".to_vec()].concat(),
        ];
        let mut request = puts(malformed_keys.iter().map(|key| put(key, "")).collect());
        request.puts[1].value = vec![0xff];
        lc.write(request).await.unwrap();

        let lc = reopen(&env, lc, Encoder::Natural).await;
        lc.keep_alive(id).await.unwrap();
        let err = lc.keep_alive(malformed_metadata).await.unwrap_err();
        assert!(
            matches!(err, LeaderError::Session(SessionError::SessionNotFound)),
            "{err}"
        );
        assert_eq!(lc.leading_sessions().manager.borrow().sessions.len(), 1);
        for key in malformed_keys.drain(..) {
            assert!(lc.value_of(&key).await.is_some(), "{}", key.escape_ascii());
        }
        lc.close().await.unwrap();
    });
}

#[test]
fn test_session_manager_initialize_fails_when_reads_fail() {
    let mut failures = 0;
    let logs = leader_capture_logs(|| {
        failures = leader_simulate(async |env| {
            let large = "x".repeat(20 * 1024);
            let lc = leader(&env, Encoder::Hierarchical, &[]).await;
            let request = CreateSessionRequest {
                shard: 1,
                session_timeout_ms: 60_000,
                client_identity: large.clone().into(),
                ..CreateSessionRequest::default()
            };
            let bytes = request.encode_to_vec();
            let view = CreateSessionRequestView::decode_view(&bytes).unwrap();
            let id = lc.create_session(&view).await.unwrap().session_id;
            lc.write(puts(vec![put(shadow_of(99, b"orphan"), "")]))
                .await
                .unwrap();
            lc.flush_db().await;
            lc.close().await.unwrap();
            drop(lc);

            let mut failures = 0;
            for n in 1.. {
                let lc = env.open_cold().await;
                new_term(&lc, 1).await.unwrap();
                let ops = env.fs.ops();
                env.fs.fail_at(n);
                let led = become_leader(&lc, 1, 1, &[]).await;
                env.fs.stop_failing();
                let failed = env.fs.ops() - ops >= n;
                match led {
                    Ok(()) => lc.keep_alive(id).await.unwrap(),
                    Err(err) => {
                        assert!(err.to_string().contains("simulated failure"), "{n}: {err}");
                        assert_eq!(lc.status(), ServingStatus::FENCED, "{n}");
                        failures += 1;
                    }
                }
                let _ = lc.close().await;
                if !failed {
                    break;
                }
            }
            failures
        });
    });
    let initialize = logs
        .iter()
        .filter(|line| line.contains("Failed to initialize session manager"))
        .count();
    assert!(initialize > 0, "{logs:?}");
    assert!(failures >= initialize, "{failures}");
}

#[test]
fn test_session_manager_close_deletes_ephemeral_records() {
    for key_sorting in [Encoder::Hierarchical, Encoder::Natural] {
        for feature_enabled in [false, true] {
            leader_simulate(async |env| {
                let features: &[Feature] = if feature_enabled {
                    &[Feature::FEATURE_EPHEMERAL_CLEANUP_NATURAL_SORTING]
                } else {
                    &[]
                };
                let lc = leader(&env, key_sorting, features).await;
                let closed = create_session(&lc, 60_000).await.unwrap();
                let other = create_session(&lc, 60_000).await.unwrap();
                assert_eq!(
                    lc.is_feature_enabled(Feature::FEATURE_EPHEMERAL_CLEANUP_NATURAL_SORTING),
                    feature_enabled
                );
                let mut request = puts(vec![ephemeral("other", other), put("regular", "regular")]);
                for key in EPHEMERAL_KEYS_BELOW_SLASH
                    .iter()
                    .chain(&EPHEMERAL_KEYS_ABOVE_SLASH)
                {
                    request.puts.push(ephemeral(key, closed));
                }
                lc.write(request).await.unwrap();

                close_session(&lc, closed).await.unwrap();

                for key in EPHEMERAL_KEYS_BELOW_SLASH {
                    assert_eq!(lc.value_of(key.as_bytes()).await, None, "{key}");
                    let shadow = shadow_of(closed, key.as_bytes());
                    assert_eq!(lc.value_of(&shadow).await, None, "{key}");
                }
                let left_behind = key_sorting == Encoder::Natural && !feature_enabled;
                for key in EPHEMERAL_KEYS_ABOVE_SLASH {
                    let record = lc.value_of(key.as_bytes()).await;
                    assert_eq!(record.is_some(), left_behind, "{key}");
                    let shadow = lc.value_of(&shadow_of(closed, key.as_bytes())).await;
                    assert_eq!(shadow.is_some(), left_behind, "{key}");
                }
                assert!(lc.value_of(b"other").await.is_some());
                assert!(lc.value_of(&shadow_of(other, b"other")).await.is_some());
                assert!(lc.value_of(b"regular").await.is_some());
                lc.close().await.unwrap();
            });
        }
    }
}

#[test]
fn test_session_manager_delete_ephemeral_record() {
    leader_simulate(async |env| {
        let lc = leader(&env, Encoder::Hierarchical, &[]).await;
        let id = create_session(&lc, 60_000).await.unwrap();
        let mut put = ephemeral("/a", id);
        put.secondary_indexes.push(index("idx", "0"));
        lc.write(puts(vec![put])).await.unwrap();
        let index_key = index_key_of(b"/a", "idx", "0");
        assert!(lc.value_of(&shadow_of(id, b"/a")).await.is_some());
        assert!(lc.value_of(&index_key).await.is_some());

        let delete = WriteRequest {
            deletes: vec![DeleteRequest {
                key: b"/a".to_vec(),
                ..DeleteRequest::default()
            }],
            ..WriteRequest::default()
        };
        lc.write(delete).await.unwrap();
        assert_eq!(lc.value_of(b"/a").await, None);
        assert_eq!(lc.value_of(&shadow_of(id, b"/a")).await, None);
        assert_eq!(lc.value_of(&index_key).await, None);

        lc.write(puts(vec![self::put("/a", "regular")]))
            .await
            .unwrap();
        close_session(&lc, id).await.unwrap();
        assert_eq!(lc.value_of(b"/a").await.as_deref(), Some(&b"regular"[..]));
        lc.close().await.unwrap();
    });
}

#[test]
fn test_session_manager_delete_orphaned_ephemeral_records() {
    leader_simulate(async |env| {
        let lc = leader(&env, Encoder::Natural, &[]).await;
        let closed = create_session(&lc, 60_000).await.unwrap();
        let live = create_session(&lc, 60_000).await.unwrap();
        let mut request = puts(vec![ephemeral("live", live)]);
        for key in EPHEMERAL_KEYS_BELOW_SLASH
            .iter()
            .chain(&EPHEMERAL_KEYS_ABOVE_SLASH)
        {
            request.puts.push(ephemeral(key, closed));
        }
        lc.write(request).await.unwrap();
        close_session(&lc, closed).await.unwrap();
        for key in EPHEMERAL_KEYS_ABOVE_SLASH {
            assert!(lc.value_of(key.as_bytes()).await.is_some(), "{key}");
        }

        lc.write(puts(vec![
            put("a", "regular"),
            ephemeral_with("A", "live", live),
        ]))
        .await
        .unwrap();
        let not_ephemeral = shadow_of(closed, b"not-ephemeral");
        lc.write(puts(vec![
            put(&not_ephemeral, ""),
            put("not-ephemeral", "regular"),
        ]))
        .await
        .unwrap();

        let lc = reopen(&env, lc, Encoder::Natural).await;
        env.runtime.sleep(Duration::from_secs(1)).await;
        for key in EPHEMERAL_KEYS_ABOVE_SLASH {
            if key == "a" || key == "A" {
                continue;
            }
            assert_eq!(lc.value_of(key.as_bytes()).await, None, "{key}");
            let shadow = shadow_of(closed, key.as_bytes());
            assert_eq!(lc.value_of(&shadow).await, None, "{key}");
        }
        assert_eq!(lc.value_of(b"a").await.as_deref(), Some(&b"regular"[..]));
        assert_eq!(
            lc.value_of(b"not-ephemeral").await.as_deref(),
            Some(&b"regular"[..])
        );
        assert_eq!(lc.value_of(b"A").await.as_deref(), Some(&b"live"[..]));
        assert!(lc.value_of(&shadow_of(live, b"A")).await.is_some());
        assert_eq!(lc.value_of(b"live").await.as_deref(), Some(&b"live"[..]));
        assert!(lc.value_of(&shadow_of(live, b"live")).await.is_some());
        lc.close().await.unwrap();
    });
}

#[test]
fn test_session_manager_expire_sessions_skips_refreshed_batch() {
    leader_simulate(async |env| {
        let lc = leader(&env, Encoder::Hierarchical, &[]).await;
        let id = create_session(&lc, 10_000).await.unwrap();
        let sessions = lc.leading_sessions();
        expire_now(&sessions, id);
        let (due, _) = sessions
            .manager
            .borrow_mut()
            .collect_due_sessions(env.runtime.now());
        assert_eq!(due.len(), 1);

        lc.keep_alive(id).await.unwrap();
        sessions.expire_sessions(&Rc::downgrade(&lc), &due).await;
        assert!(sessions.manager.borrow().sessions.contains_key(&id));
        assert_eq!(sessions.manager.borrow().queue.len(), 1);
        assert!(session_metadata(&lc, id).await.is_some());
        lc.close().await.unwrap();
    });
}

/// A manager stopped while its expiry waits for the gate deletes nothing: the
/// next leader restores the session.
#[test]
fn test_session_manager_expire_sessions_of_a_stopped_manager() {
    leader_simulate(async |env| {
        let lc = leader(&env, Encoder::Hierarchical, &[]).await;
        let id = create_session(&lc, 60_000).await.unwrap();
        let sessions = lc.leading_sessions();
        expire_now(&sessions, id);
        let (due, _) = sessions
            .manager
            .borrow_mut()
            .collect_due_sessions(env.runtime.now());
        sessions.stop();

        sessions.expire_sessions(&Rc::downgrade(&lc), &due).await;
        let err = sessions.delete_sessions(&lc, &[id]).await.unwrap_err();
        assert!(matches!(err, LeaderError::NotLeader), "{err}");
        assert!(session_metadata(&lc, id).await.is_some());
        lc.close().await.unwrap();
    });
}

/// The expiry of a leader that is gone deletes nothing.
#[test]
fn test_session_manager_expire_sessions_of_a_leader_that_is_gone() {
    leader_simulate(async |env| {
        let lc = leader(&env, Encoder::Hierarchical, &[]).await;
        let id = create_session(&lc, 60_000).await.unwrap();
        let sessions = lc.leading_sessions();
        expire_now(&sessions, id);
        let (due, _) = sessions
            .manager
            .borrow_mut()
            .collect_due_sessions(env.runtime.now());

        sessions.expire_sessions(&Weak::<Lc>::new(), &due).await;
        assert!(sessions.manager.borrow().sessions.contains_key(&id));
        assert!(session_metadata(&lc, id).await.is_some());
        lc.close().await.unwrap();
    });
}

/// The expiry whose deletion fails logs it, and forgets the sessions all the
/// same.
#[test]
fn test_session_manager_expire_sessions_logs_a_failed_delete() {
    let logs = capture_logs(|| {
        leader_simulate(async |env| {
            let lc = leader(&env, Encoder::Hierarchical, &[]).await;
            let id = create_session(&lc, 60_000).await.unwrap();
            let sessions = lc.leading_sessions();
            expire_now(&sessions, id);
            let (due, _) = sessions
                .manager
                .borrow_mut()
                .collect_due_sessions(env.runtime.now());

            env.fs.fail_at(1);
            sessions.expire_sessions(&Rc::downgrade(&lc), &due).await;
            env.fs.stop_failing();
            assert!(!sessions.manager.borrow().sessions.contains_key(&id));
            let _ = lc.close().await;
        });
    });
    assert!(
        logs.iter()
            .any(|line| line.contains("Failed to delete expired sessions")),
        "{logs:?}"
    );
}

#[test]
fn test_leader_controller_duplicate_new_term_with_session() {
    leader_simulate(async |env| {
        let lc = leader(&env, Encoder::Hierarchical, &[]).await;
        let request = CreateSessionRequest {
            shard: 1,
            session_timeout_ms: 5000,
            client_identity: "my-identity".into(),
            ..CreateSessionRequest::default()
        };
        let bytes = request.encode_to_vec();
        let id = lc
            .create_session(&CreateSessionRequestView::decode_view(&bytes).unwrap())
            .await
            .unwrap()
            .session_id;
        let key = b"/namespace/sn/system/0xe0000000_0xf0000000";
        let response = lc
            .write(puts(vec![ephemeral_with(
                std::str::from_utf8(key).unwrap(),
                "value-a",
                5,
            )]))
            .await
            .unwrap();
        assert_eq!(response.puts[0].status, Status::SESSION_DOES_NOT_EXIST);

        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[]).await.unwrap();
        close_session(&lc, id).await.unwrap();
        assert_eq!(lc.value_of(key).await, None);
        lc.close().await.unwrap();
    });
}

/// The leader of the term 1 of the shard, of key sorting `key_sorting`, with
/// the `features`.
async fn leader(env: &LeaderEnv, key_sorting: Encoder, features: &[Feature]) -> Rc<Lc> {
    let lc = env.open_with(key_sorting).await;
    new_term(&lc, 1).await.unwrap();
    become_leader(&lc, 1, 1, features).await.unwrap();
    lc
}

/// Closes `lc`, and leads the shard again in the same term, as Go's
/// `reopenLeaderController`.
async fn reopen(env: &LeaderEnv, lc: Rc<Lc>, key_sorting: Encoder) -> Rc<Lc> {
    lc.close().await.unwrap();
    drop(lc);
    let lc = env.open_with(key_sorting).await;
    new_term(&lc, 1).await.unwrap();
    become_leader(&lc, 1, 1, &[]).await.unwrap();
    lc
}

pub(crate) async fn create_session(lc: &Lc, timeout_ms: u32) -> Result<i64, LeaderError> {
    let request = CreateSessionRequest {
        shard: 1,
        session_timeout_ms: timeout_ms,
        ..CreateSessionRequest::default()
    };
    let bytes = request.encode_to_vec();
    let view = CreateSessionRequestView::decode_view(&bytes).unwrap();
    Ok(lc.create_session(&view).await?.session_id)
}

fn close_request(id: i64) -> CloseSessionRequestView<'static> {
    CloseSessionRequestView {
        shard: 1,
        session_id: id,
        ..CloseSessionRequestView::default()
    }
}

pub(crate) async fn close_session(lc: &Lc, id: i64) -> Result<CloseSessionResponse, LeaderError> {
    lc.close_session(&close_request(id)).await
}

async fn assert_not_leader(lc: &Lc, id: i64) {
    assert!(matches!(
        lc.keep_alive(id).await,
        Err(LeaderError::NotLeader)
    ));
    assert!(matches!(
        close_session(lc, id).await,
        Err(LeaderError::NotLeader)
    ));
    assert!(matches!(
        create_session(lc, 60_000).await,
        Err(LeaderError::NotLeader)
    ));
}

async fn session_metadata(lc: &Lc, id: i64) -> Option<SessionMetadata> {
    let value = lc.value_of(&session_of(id)).await?;
    Some(SessionMetadata::decode(&mut &value[..]).unwrap())
}

fn ephemeral(key: &str, session_id: i64) -> PutRequest {
    ephemeral_with(key, key, session_id)
}

fn ephemeral_with(key: &str, value: &str, session_id: i64) -> PutRequest {
    PutRequest {
        session_id: Some(session_id),
        ..put(key, value)
    }
}

async fn put_ephemeral(lc: &Lc, key: &[u8], session_id: i64) {
    let request = PutRequest {
        session_id: Some(session_id),
        ..put(key, key)
    };
    let response = lc.write(puts(vec![request])).await.unwrap();
    assert_eq!(response.puts[0].status, Status::OK);
}

/// Makes the session `id` due right away, and wakes the expiry task.
fn expire_now(sessions: &Sessions, id: i64) {
    let now = sessions.runtime.now();
    let mut manager = sessions.manager.borrow_mut();
    let session = Rc::clone(&manager.sessions[&id]);
    manager.unqueue(&session);
    session.deadline.set(now);
    session.queued_at.set(Some(now));
    manager.queue.insert((now, id));
    drop(manager);
    sessions.wake.notify_one();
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
