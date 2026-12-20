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

use crate::db;
use std::time::Duration;

use buffa::Message;
use oxia_common::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{DeleteRequest, PutRequest, Status, WriteRequest};
use oxia_proto::proto::StorageEntry;

use super::*;
use crate::controller::lead::WrapperUpdateCallback;
use crate::controller::lead::session_manager::manager::*;
use crate::controller::lead::session_manager::tests::*;
use crate::controller::lead::tests::{session_of, shadow_of};
use crate::db::Db;
use crate::db::tests::{
    NAMESPACE, compute, put, put_raw, put_statuses, puts, simulate, write_with,
};

/// A new leader restores the sessions whatever the key sorting of the shard,
/// with their own timeout and client: with the natural sorting, the shadow
/// keys of the ephemeral records sort among the keys of the sessions, and
/// their empty values are not taken for metadata. The sessions are queued at
/// the time of the restore plus their timeout.
#[test]
fn test_read_sessions_follows_key_sorting() {
    for encoder in [Encoder::Hierarchical, Encoder::Natural] {
        simulate(async move |stores| {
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
#[cfg_attr(compio_sim, ignore = "sim: logs captured on the test thread")]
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
        simulate(async move |stores| {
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
            "INFO oxia_dataserver::controller::lead::session_manager::read: Recovered sessions count=3",
            "WARN oxia_dataserver::controller::lead::session_manager::read: error unmarshalling session \
             metadata error=unexpected end of buffer session_id=7777 key=__oxia/session/0000000000001e61",
            "WARN oxia_dataserver::controller::lead::session_manager::read: error parsing session key \
             key=__oxia/session/zzzzzzzzzzzzzzzz",
        ]
    );
}

/// A new leader fails its election on a damaged record of a session, as Go's
/// read of the record fails.
#[test]
fn test_read_sessions_fails_on_damaged_record() {
    simulate(async move |stores| {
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
    simulate(async move |stores| {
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
        failures = compute(false, async move |stores| {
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
