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

use std::cell::Cell;
use std::time::Duration;

use oxia_db::Database;
use oxia_db::kvstore::tests::kv_metric;
use oxia_db::tests::{
    EPHEMERAL_KEYS_ABOVE_SLASH, EPHEMERAL_KEYS_BELOW_SLASH, index, index_key_of, put, puts,
    session_of, shadow_of,
};
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{DeleteRequest, GetRequest, Status, WriteRequest};
use oxia_proto::proto::SessionMetadata;
use oxia_proto::replication::Feature;
use oxia_rt::spawn;
use roble::sim::SimFs;

use super::*;
use crate::leader::quorum::Proposal;
use crate::leader::session::MIN_SESSION_TIMEOUT;
use crate::leader::session::tests::*;
use crate::leader::tests::{
    become_leader, become_leader_request, capture_logs, new_term, simulate,
};
use crate::replication::tests::FakeReplicationProvider;
use crate::shard::storage;
use crate::shard::{ShardRole, ShardState};
use crate::{Role, Shard, ShardSession};

type State = ShardState<SimFs, FakeReplicationProvider>;

#[compio::test]
async fn test_session_manager_through_the_leader() {
    simulate(async |env| {
        let lc = leader(&env, Encoder::Hierarchical, &[]).await;
        for timeout_ms in [60 * 60 * 1000, 1000] {
            let err = create_session(&lc, timeout_ms).await.unwrap_err();
            assert!(
                matches!(err, ShardError::InvalidSessionTimeout { .. }),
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
        oxia_rt::sleep(Duration::from_secs(3)).await;
        assert_eq!(session_metadata(&lc, expired).await, None);

        let kept = create_session(&lc, 2000).await.unwrap();
        for _ in 0..6 {
            oxia_rt::sleep(Duration::from_secs(1)).await;
            lc.keep_alive(kept).await.unwrap();
        }
        assert!(session_metadata(&lc, kept).await.is_some());
        oxia_rt::sleep(Duration::from_secs(3)).await;
        assert_eq!(session_metadata(&lc, kept).await, None);

        let ephemeral = create_session(&lc, 2000).await.unwrap();
        put_ephemeral(&lc, b"a/b", ephemeral).await;
        assert_eq!(lc.value_of(b"a/b").await.as_deref(), Some(&b"a/b"[..]));
        oxia_rt::sleep(Duration::from_secs(3)).await;
        assert_eq!(session_metadata(&lc, ephemeral).await, None);
        assert_eq!(lc.value_of(b"a/b").await, None);
        lc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_multiple_sessions_expiry() {
    simulate(async |env| {
        let lc = leader(&env, Encoder::Hierarchical, &[]).await;
        let first = create_session(&lc, 4000).await.unwrap();
        let second = create_session(&lc, 2000).await.unwrap();
        put_ephemeral(&lc, b"/ephemeral-1", first).await;
        put_ephemeral(&lc, b"/ephemeral-2", second).await;

        oxia_rt::sleep(Duration::from_secs(3)).await;
        assert_eq!(session_metadata(&lc, second).await, None);
        assert!(lc.value_of(b"/ephemeral-1").await.is_some());
        assert_eq!(lc.value_of(b"/ephemeral-2").await, None);

        oxia_rt::sleep(Duration::from_secs(2)).await;
        assert_eq!(session_metadata(&lc, first).await, None);
        assert_eq!(lc.value_of(b"/ephemeral-1").await, None);
        lc.close().await.unwrap();
    })
    .await;
}

/// The leader counts the sessions created, closed and expired, and those
/// live, which the end of the term drops. Not in the Go tests.
#[compio::test]
async fn test_session_manager_records_the_sessions() {
    simulate(async |env| {
        let namespace = "session-metrics";
        let lc = env.open_in(namespace).await;
        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, &[]).await.unwrap();
        let value = |name| kv_metric(name, namespace);
        let closed = create_session(&lc, 2000).await.unwrap();
        create_session(&lc, 2000).await.unwrap();
        create_session(&lc, 60_000).await.unwrap();
        close_session(&lc, closed).await.unwrap();
        oxia_rt::sleep(Duration::from_secs(3)).await;

        assert_eq!(value("oxia_server_sessions_created_count_total"), Some(3.0));
        assert_eq!(value("oxia_server_sessions_closed_count_total"), Some(1.0));
        assert_eq!(value("oxia_server_sessions_expired_count_total"), Some(1.0));
        assert_eq!(value("oxia_server_session_active_count"), Some(1.0));
        new_term(&lc, 2).await.unwrap();
        assert_eq!(value("oxia_server_session_active_count"), Some(0.0));
        lc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_session_manager_mass_expiry() {
    simulate(async |env| {
        let lc = leader(&env, Encoder::Hierarchical, &[]).await;
        let mut ids = Vec::new();
        for _ in 0..2 * 128 + 10 {
            ids.push(create_session(&lc, 2000).await.unwrap());
        }
        // On a slow disk, the first ones expire before the last ones are there
        put_ephemeral(&lc, b"/mass-expiry-ephemeral", *ids.last().unwrap()).await;

        oxia_rt::sleep(Duration::from_secs(3)).await;
        for id in ids {
            assert_eq!(session_metadata(&lc, id).await, None);
        }
        assert_eq!(lc.value_of(b"/mass-expiry-ephemeral").await, None);
        lc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_session_manager_close_during_expiry() {
    simulate(async |env| {
        let lc = leader(&env, Encoder::Hierarchical, &[]).await;
        for _ in 0..100 {
            create_session(&lc, 2000).await.unwrap();
        }
        oxia_rt::sleep(Duration::from_millis(2010)).await;
        lc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_session_manager_stop_during_expiry_proposal() {
    for stop in ["new term", "close", "delete shard"] {
        simulate(async |env| {
            // No client can ask for a timeout that is as short
            let metadata = SessionMetadata {
                timeout_ms: 1,
                ..SessionMetadata::default()
            };
            let state = env.lead_files().await;
            let quorum = state.leader().unwrap().quorum();
            let created = quorum.write(Proposal::CreateSession(metadata)).await;
            let id = created.unwrap().await.unwrap().offset;
            let state = lead_again(state, 2).await;
            let sessions = Rc::clone(&state.leader().unwrap().sessions);
            assert_eq!(sessions.ids(), [id]);
            // It is due, and nothing else runs before the term ends
            std::thread::sleep(Duration::from_millis(2));
            let state = match stop {
                "new term" => {
                    let (state, fenced) = state.new_term(3, None).await;
                    fenced.unwrap();
                    state
                }
                "close" => {
                    let (log, replica) = state.stop().await;
                    storage::close(log, replica).await.unwrap();
                    None
                }
                _ => {
                    let (log, replica) = state.stop().await;
                    let db = replica.into_db().await;
                    log.delete().await.unwrap();
                    db.delete().await.unwrap();
                    None
                }
            };
            let err = sessions.keep_alive(id).unwrap_err();
            assert!(matches!(err, ShardError::NotLeader { .. }), "{stop}: {err}");
            oxia_rt::sleep(Duration::from_secs(1)).await;
            if let Some(state) = state {
                assert!(is_stored(&state, id).await);
                let (log, replica) = state.stop().await;
                storage::close(log, replica).await.unwrap();
            }
        })
        .await;
    }
}

#[compio::test]
async fn test_session_manager_stopped_manager_does_not_write() {
    simulate(async |env| {
        let state = env.lead_files().await;
        let stopped = Rc::clone(&state.leader().unwrap().sessions);
        let id = stopped.create_session(2_000, b"").await.unwrap();
        // It is due, and nothing else runs before the term ends
        std::thread::sleep(MIN_SESSION_TIMEOUT);
        let state = lead_again(state, 2).await;
        oxia_rt::sleep(Duration::from_secs(1)).await;

        assert!(is_stored(&state, id).await);
        state.leader().unwrap().sessions.keep_alive(id).unwrap();
        let err = stopped.keep_alive(id).unwrap_err();
        assert!(matches!(err, ShardError::NotLeader { .. }), "{err}");
        let (log, replica) = state.stop().await;
        storage::close(log, replica).await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_session_manager_session_calls_during_new_terms() {
    simulate(async |env| {
        let lc = leader(&env, Encoder::Hierarchical, &[]).await;
        let kept_alive = create_session(&lc, 60_000).await.unwrap();
        // The terms change for 2 seconds, and on until the client created a
        // session, each for longer than the one before: a slow disk (fanwal's
        // fsync on macOS) takes most of the time between two terms
        let deadline = Instant::now() + Duration::from_secs(2);
        let limit = Instant::now() + Duration::from_secs(60);
        let created = Rc::new(Cell::new(0));
        let churning = Rc::new(Cell::new(true));
        let client = spawn({
            let lc = Rc::clone(&lc);
            let (created, churning) = (Rc::clone(&created), Rc::clone(&churning));
            async move {
                while churning.get() {
                    oxia_rt::sleep(Duration::from_millis(1)).await;
                    let id = match create_session(&lc, 2000).await {
                        Ok(id) => id,
                        Err(err) => {
                            check_session_call_error(err);
                            continue;
                        }
                    };
                    created.set(created.get() + 1);
                    oxia_rt::sleep(Duration::from_millis(1)).await;
                    if let Err(err) = lc.keep_alive(id).await {
                        check_session_call_error(err);
                    }
                    oxia_rt::sleep(Duration::from_millis(1)).await;
                    if let Err(err) = close_session(&lc, id).await {
                        check_session_call_error(err);
                    }
                }
            }
        });
        let keeper = spawn({
            let lc = Rc::clone(&lc);
            let churning = Rc::clone(&churning);
            async move {
                while churning.get() {
                    if let Err(err) = lc.keep_alive(kept_alive).await {
                        check_session_call_error(err);
                    }
                    oxia_rt::sleep(Duration::from_millis(1)).await;
                }
            }
        });
        let mut term = 2;
        let mut leads_for = Duration::from_millis(1);
        while Instant::now() < deadline || created.get() == 0 {
            assert!(
                Instant::now() < limit,
                "no session was created between terms"
            );
            new_term(&lc, term).await.unwrap();
            become_leader(&lc, term, 1, &[]).await.unwrap();
            oxia_rt::sleep(leads_for).await;
            if Instant::now() >= deadline {
                leads_for *= 2;
            }
            term += 1;
        }
        churning.set(false);
        client.await.unwrap();
        keeper.await.unwrap();
        assert!(created.get() > 0);
        lc.close().await.unwrap();
    })
    .await;
}

fn check_session_call_error(err: ShardError) {
    assert!(
        matches!(
            err,
            ShardError::NotLeader { .. } | ShardError::NotApplied { .. }
        ),
        "{err}"
    );
}

#[compio::test]
async fn test_session_manager_session_calls_on_node_not_leading() {
    simulate(async |env| {
        let lc = leader(&env, Encoder::Hierarchical, &[]).await;
        let id = create_session(&lc, 60_000).await.unwrap();
        let term_one = lc.leading_sessions().await;

        new_term(&lc, 2).await.unwrap();
        assert_not_leader(&lc, id).await;
        for ended in [
            term_one.keep_alive(id),
            term_one.close_session(id).await,
            term_one.create_session(60_000, b"").await.map(drop),
        ] {
            let err = ended.unwrap_err();
            assert!(matches!(err, ShardError::NotLeader { .. }), "{err}");
        }

        lc.close().await.unwrap();
        drop(lc);
        let restarted = env.open().await;
        assert_not_leader(&restarted, id).await;

        new_term(&restarted, 3).await.unwrap();
        become_leader(&restarted, 3, 1, &[]).await.unwrap();
        restarted.keep_alive(id).await.unwrap();
        close_session(&restarted, id).await.unwrap();
        restarted.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_session_manager_reopening() {
    simulate(async |env| {
        let lc = leader(&env, Encoder::Hierarchical, &[]).await;
        lc.write_and_wait(puts(vec![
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
    })
    .await;
}

#[compio::test]
async fn test_session_manager_reopening_key_sorting() {
    for key_sorting in [Encoder::Hierarchical, Encoder::Natural] {
        simulate(async |env| {
            let lc = leader(&env, key_sorting, &[]).await;
            let mut ids = Vec::new();
            for i in 0..2 {
                let id = create_session(&lc, 2000).await.unwrap();
                put_ephemeral(&lc, format!("/ephemeral-{i}").as_bytes(), id).await;
                ids.push(id);
            }

            let lc = reopen(&env, lc, key_sorting).await;
            let sessions = lc.leading_sessions().await;
            for &id in &ids {
                lc.keep_alive(id).await.unwrap();
                assert_eq!(sessions.live.timeout(id), Duration::from_secs(2));
            }

            oxia_rt::sleep(Duration::from_secs(3)).await;
            for (i, &id) in ids.iter().enumerate() {
                assert_eq!(session_metadata(&lc, id).await, None);
                let key = format!("/ephemeral-{i}");
                assert_eq!(lc.value_of(key.as_bytes()).await, None);
            }
            lc.close().await.unwrap();
        })
        .await;
    }
}

#[compio::test]
async fn test_session_manager_initialize_skips_malformed_sessions() {
    simulate(async |env| {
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
        lc.write_and_wait(request).await.unwrap();

        let lc = reopen(&env, lc, Encoder::Natural).await;
        lc.keep_alive(id).await.unwrap();
        let err = lc.keep_alive(malformed_metadata).await.unwrap_err();
        assert!(matches!(err, ShardError::SessionNotFound), "{err}");
        assert_eq!(lc.leading_sessions().await.ids(), [id]);
        for key in malformed_keys.drain(..) {
            assert!(lc.value_of(&key).await.is_some(), "{}", key.escape_ascii());
        }
        lc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_session_manager_initialize_fails_when_reads_fail() {
    let mut failures = 0;
    let logs = capture_logs(async {
        failures = simulate(async |env| {
            let large = "x".repeat(20 * 1024);
            let lc = leader(&env, Encoder::Hierarchical, &[]).await;
            let id = lc.create_session(60_000, large.as_bytes()).await.unwrap();
            lc.write_and_wait(puts(vec![put(shadow_of(99, b"orphan"), "")]))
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
                        assert_eq!(lc.role().await, Role::Fenced, "{n}");
                        failures += 1;
                    }
                }
                let _ = lc.close().await;
                if !failed {
                    break;
                }
            }
            failures
        })
        .await;
    })
    .await;
    let initialize = logs
        .iter()
        .filter(|line| line.contains("Failed to initialize session manager"))
        .count();
    assert!(initialize > 0, "{logs:?}");
    assert!(failures >= initialize, "{failures}");
}

#[compio::test]
async fn test_session_manager_close_deletes_ephemeral_records() {
    for key_sorting in [Encoder::Hierarchical, Encoder::Natural] {
        for feature_enabled in [false, true] {
            simulate(async |env| {
                let features: &[Feature] = if feature_enabled {
                    &[Feature::FEATURE_EPHEMERAL_CLEANUP_NATURAL_SORTING]
                } else {
                    &[]
                };
                let lc = leader(&env, key_sorting, features).await;
                let closed = create_session(&lc, 60_000).await.unwrap();
                let other = create_session(&lc, 60_000).await.unwrap();
                assert_eq!(
                    lc.has_feature(Feature::FEATURE_EPHEMERAL_CLEANUP_NATURAL_SORTING)
                        .await,
                    feature_enabled
                );
                let mut request = puts(vec![ephemeral("other", other), put("regular", "regular")]);
                for key in EPHEMERAL_KEYS_BELOW_SLASH
                    .iter()
                    .chain(&EPHEMERAL_KEYS_ABOVE_SLASH)
                {
                    request.puts.push(ephemeral(key, closed));
                }
                lc.write_and_wait(request).await.unwrap();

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
            })
            .await;
        }
    }
}

#[compio::test]
async fn test_session_manager_delete_ephemeral_record() {
    simulate(async |env| {
        let lc = leader(&env, Encoder::Hierarchical, &[]).await;
        let id = create_session(&lc, 60_000).await.unwrap();
        let mut put = ephemeral("/a", id);
        put.secondary_indexes.push(index("idx", "0"));
        lc.write_and_wait(puts(vec![put])).await.unwrap();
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
        lc.write_and_wait(delete).await.unwrap();
        assert_eq!(lc.value_of(b"/a").await, None);
        assert_eq!(lc.value_of(&shadow_of(id, b"/a")).await, None);
        assert_eq!(lc.value_of(&index_key).await, None);

        lc.write_and_wait(puts(vec![self::put("/a", "regular")]))
            .await
            .unwrap();
        close_session(&lc, id).await.unwrap();
        assert_eq!(lc.value_of(b"/a").await.as_deref(), Some(&b"regular"[..]));
        lc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_session_manager_delete_orphaned_ephemeral_records() {
    simulate(async |env| {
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
        lc.write_and_wait(request).await.unwrap();
        close_session(&lc, closed).await.unwrap();
        for key in EPHEMERAL_KEYS_ABOVE_SLASH {
            assert!(lc.value_of(key.as_bytes()).await.is_some(), "{key}");
        }

        lc.write_and_wait(puts(vec![
            put("a", "regular"),
            ephemeral_with("A", "live", live),
        ]))
        .await
        .unwrap();
        let not_ephemeral = shadow_of(closed, b"not-ephemeral");
        lc.write_and_wait(puts(vec![
            put(&not_ephemeral, ""),
            put("not-ephemeral", "regular"),
        ]))
        .await
        .unwrap();

        let lc = reopen(&env, lc, Encoder::Natural).await;
        oxia_rt::sleep(Duration::from_secs(1)).await;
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
    })
    .await;
}

/// The expiry whose deletion fails logs it, and forgets the sessions all the
/// same.
#[compio::test]
async fn test_session_manager_expire_sessions_logs_a_failed_delete() {
    let logs = capture_logs(async {
        simulate(async |env| {
            let lc = leader(&env, Encoder::Hierarchical, &[]).await;
            let id = create_session(&lc, 2_000).await.unwrap();
            let sessions = lc.leading_sessions().await;
            assert_eq!(sessions.ids(), [id]);

            // The write of the deletion fails
            lc.close_log().await;
            env.eventually(async || sessions.ids().is_empty()).await;
            let _ = lc.close().await;
        })
        .await;
    })
    .await;
    assert!(
        logs.iter()
            .any(|line| line.contains("Failed to delete expired sessions")),
        "{logs:?}"
    );
}

#[compio::test]
async fn test_leader_controller_duplicate_new_term_with_session() {
    simulate(async |env| {
        let lc = leader(&env, Encoder::Hierarchical, &[]).await;
        let id = lc.create_session(5000, b"my-identity").await.unwrap();
        let key = b"/namespace/sn/system/0xe0000000_0xf0000000";
        let response = lc
            .write_and_wait(puts(vec![ephemeral_with(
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
    })
    .await;
}

/// A term that ends doesn't wait for a majority to hold what is in flight: the quorum ends first,
/// which says that the next leader decides. This one commits the entry, and restores the session.
#[compio::test]
async fn a_term_ends_with_a_creation_in_flight() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        // The other member of the ensemble never comes
        become_leader(&lc, 1, 2, &[]).await.unwrap();
        let creating = spawn({
            let lc = Rc::clone(&lc);
            async move { create_session(&lc, 60_000).await }
        });
        env.eventually(async || lc.log().await.last_offset() == 0)
            .await;

        let ended = oxia_rt::timeout(Duration::from_secs(10), new_term(&lc, 2)).await;
        ended.expect("it waits for the majority").unwrap();
        let err = creating.await.unwrap().unwrap_err();
        assert!(matches!(err, ShardError::NotApplied { offset: 0 }), "{err}");
        become_leader(&lc, 2, 1, &[]).await.unwrap();
        lc.keep_alive(0).await.unwrap();
        lc.close().await.unwrap();
    })
    .await;
}

/// A keep-alive goes straight to the session, and allocates nothing.
#[compio::test]
#[cfg(not(target_env = "msvc"))]
async fn a_keep_alive_allocates_nothing() {
    use oxia_db::tests::poll_now;
    use oxia_rt::allocation::allocated_bytes;

    simulate(async |env| {
        let lc = leader(&env, Encoder::Hierarchical, &[]).await;
        let id = create_session(&lc, 60_000).await.unwrap();
        let (n, kept) = allocated_bytes(|| poll_now(lc.keep_alive(id)).map(Result::unwrap));
        assert!(kept.is_ready());
        assert_eq!(n, 0);
        lc.close().await.unwrap();
    })
    .await;
}

impl Sessions {
    /// The ids of the sessions that are live, in their order.
    pub(in crate::leader::session) fn ids(&self) -> Vec<i64> {
        self.live.ids()
    }
}

/// Has the shard that is in `state`, which leads, lead `term`, before anything else runs.
async fn lead_again(state: State, term: i64) -> State {
    let (state, fenced) = state.new_term(term, None).await;
    fenced.unwrap();
    let (leadership, ctx) = (
        become_leader_request(term, 1, &[]),
        CancellationToken::new(),
    );
    let (state, led) = state.unwrap().become_leader(&ctx, &leadership).await;
    led.unwrap();
    state.unwrap()
}

/// Whether the database of the shard that is in `state` has the session `id`.
async fn is_stored(state: &State, id: i64) -> bool {
    let request = GetRequest {
        key: session_of(id),
        ..GetRequest::default()
    };
    let response = oxia_db::tests::get(state.replica().reader(), &request).await;
    response.unwrap().status == Status::OK
}
