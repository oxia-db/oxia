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

use crate::controller::term::Role;
use crate::error::LeaderError;
use oxia_proto::replication::Feature;
use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use std::rc::Weak;

use buffa::{Message, MessageView};
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{
    CreateSessionRequest, CreateSessionRequestView, DeleteRequest, Status, WriteRequest,
};

use crate::controller::lead::leader_controller::tests::{
    Lc, become_leader, capture_logs as leader_capture_logs, new_term, simulate as leader_simulate,
};
use crate::controller::lead::session_manager::tests::*;
use crate::error::SessionError;
use oxia_db::kvstore::tests::kv_metric;
use oxia_db::tests::{index, put, puts};
use oxia_db::tests::{index_key_of, session_of, shadow_of};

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
                    lc.delete_shard(1).await.unwrap();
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
        // The terms change for 2 seconds, and on until the client created a
        // session: a slow disk (fanwal's fsync on macOS) takes most of the
        // time between two terms
        let deadline = runtime.now() + Duration::from_secs(2);
        let limit = runtime.now() + Duration::from_secs(60);
        let created = Rc::new(Cell::new(0));
        let churning = Rc::new(Cell::new(true));
        let client = runtime.spawn({
            let (lc, runtime) = (Rc::clone(&lc), runtime.clone());
            let (created, churning) = (Rc::clone(&created), Rc::clone(&churning));
            async move {
                while churning.get() {
                    runtime.sleep(Duration::from_millis(1)).await;
                    let id = match create_session(&lc, 2000).await {
                        Ok(id) => id,
                        Err(err) => {
                            check_session_call_error(err);
                            continue;
                        }
                    };
                    created.set(created.get() + 1);
                    runtime.sleep(Duration::from_millis(1)).await;
                    if let Err(err) = lc.keep_alive(id).await {
                        check_session_call_error(err);
                    }
                    runtime.sleep(Duration::from_millis(1)).await;
                    if let Err(err) = close_session(&lc, id).await {
                        check_session_call_error(err);
                    }
                }
            }
        });
        let keeper = runtime.spawn({
            let (lc, runtime) = (Rc::clone(&lc), runtime.clone());
            let churning = Rc::clone(&churning);
            async move {
                while churning.get() {
                    if let Err(err) = lc.keep_alive(kept_alive).await {
                        check_session_call_error(err);
                    }
                    runtime.sleep(Duration::from_millis(1)).await;
                }
            }
        });
        let mut term = 2;
        while runtime.now() < deadline || created.get() == 0 {
            assert!(
                runtime.now() < limit,
                "no session was created between terms"
            );
            new_term(&lc, term).await.unwrap();
            become_leader(&lc, term, 1, &[]).await.unwrap();
            runtime.sleep(Duration::from_millis(1)).await;
            term += 1;
        }
        churning.set(false);
        client.await;
        keeper.await;
        assert!(created.get() > 0);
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
                        assert_eq!(lc.role(), Role::Fenced, "{n}");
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

            // The write of the deletion fails
            lc.close_log().await;
            sessions.expire_sessions(&Rc::downgrade(&lc), &due).await;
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
