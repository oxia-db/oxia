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
use oxia_db::tests::{poll_now, put, puts, session_of, shadow_of};
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{GetRequest, Status};
use oxia_proto::proto::SessionMetadata;
use oxia_rt::spawn;
use roble::sim::SimFs;

use super::*;
use crate::replication::tests::FakeReplicationProvider;
use crate::state::ShardState;
use crate::state::leader::quorum::Proposal;
use crate::state::leader::session::MIN_SESSION_TIMEOUT;
use crate::state::leader::session::tests::*;
use crate::state::leader::tests::leader_of;
use crate::state::leader::tests::{
    become_leader, become_leader_request, capture_logs, new_term, simulate,
};
use crate::storage;
use crate::{Role, ShardSession};

type State = ShardState<SimFs, FakeReplicationProvider>;

#[compio::test]
async fn test_session_manager_through_the_leader() {
    simulate(async |env| {
        let lc = leader(&env, Encoder::Hierarchical, &[]).await;
        // From 2 s to 5 min, as Go's `createSession` checks it
        for timeout_ms in [0, 1000, 1999, 300_001, 60 * 60 * 1000] {
            let err = create_session(&lc, timeout_ms).await.unwrap_err();
            assert_eq!(
                err.to_string(),
                format!("timeoutMs={timeout_ms}: oxia: invalid session timeout")
            );
        }
        let longest = create_session(&lc, 300_000).await.unwrap();
        close_session(&lc, longest).await.unwrap();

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
            let quorum = leader_of(&state).quorum();
            let created = quorum.write(Proposal::CreateSession(metadata)).await;
            let id = created.unwrap().await.unwrap().offset;
            let state = lead_again(state, 2).await;
            let sessions = Rc::clone(&leader_of(&state).sessions);
            assert_eq!(sessions.ids(), [id]);
            // It is due, and nothing else runs before the term ends
            std::thread::sleep(Duration::from_millis(2));
            let state = match stop {
                "new term" => {
                    let shard_ctx = Rc::clone(&leader_of(&state).shard_ctx);
                    let (state, fenced) = state.new_term(&shard_ctx, Some(3), None).await;
                    fenced.unwrap();
                    state
                }
                "close" => {
                    let (log, db, _) = state.stop().await;
                    storage::close(log, db).await.unwrap();
                    None
                }
                _ => {
                    let (log, db, _) = state.stop().await;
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
                let (log, db, _) = state.stop().await;
                storage::close(log, db).await.unwrap();
            }
        })
        .await;
    }
}

#[compio::test]
async fn test_session_manager_stopped_manager_does_not_write() {
    simulate(async |env| {
        let state = env.lead_files().await;
        let stopped = Rc::clone(&leader_of(&state).sessions);
        let id = stopped.create_session(2_000, b"").await.unwrap();
        // It is due, and nothing else runs before the term ends
        std::thread::sleep(MIN_SESSION_TIMEOUT);
        let state = lead_again(state, 2).await;
        oxia_rt::sleep(Duration::from_secs(1)).await;

        assert!(is_stored(&state, id).await);
        leader_of(&state).sessions.keep_alive(id).unwrap();
        let err = stopped.keep_alive(id).unwrap_err();
        assert!(matches!(err, ShardError::NotLeader { .. }), "{err}");
        let (log, db, _) = state.stop().await;
        storage::close(log, db).await.unwrap();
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
            ShardError::NotLeader { .. } | ShardError::EntryNotApplied { .. }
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
                assert_eq!(sessions.timeout(id), Duration::from_secs(2));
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
        assert!(
            matches!(err, ShardError::EntryNotApplied { offset: 0 }),
            "{err}"
        );
        become_leader(&lc, 2, 1, &[]).await.unwrap();
        lc.keep_alive(0).await.unwrap();
        lc.close().await.unwrap();
    })
    .await;
}

/// A creation doesn't wait for the answer to the one before: several are in flight at once, and each
/// client hears of its own. One whose write fails leaves nothing.
#[compio::test]
async fn several_creations_are_in_flight_at_once() {
    simulate(async |env| {
        let namespace = "sessions-several-creations";
        let term = Term::in_namespace(&env, namespace, &[]);
        let calls = [
            term.create("a").await,
            term.create("b").await,
            term.create("c").await,
        ];
        assert_eq!(term.quorum.asked(), ["create a", "create b", "create c"]);
        assert_eq!(term.live(), NO_SESSION);

        // The log drops the second, and gives its offset to the third
        for answer in [Ok(5), Err(ShardError::LogRewound), Ok(6)] {
            term.quorum.answer(answer);
        }
        term.run().await;
        assert_eq!(term.live(), [5, 6]);
        let created = kv_metric("oxia_server_sessions_created_count_total", namespace);
        assert_eq!(created, Some(2.0));
        let answers = calls.map(answer);
        assert!(
            matches!(answers, [Ok(5), Err(ShardError::LogRewound), Ok(6)]),
            "{answers:?}"
        );
    })
    .await;
}

/// A creation and a close go on without their clients, who go away in the middle: a session whose
/// record is written is live, or closed.
#[compio::test]
async fn a_call_goes_on_without_its_client() {
    simulate(async |env| {
        let namespace = "sessions-without-their-clients";
        let term = Term::in_namespace(&env, namespace, &[]);
        let count = |name: &str| {
            let name = format!("oxia_server_sessions_{name}_count_total");
            kv_metric(&name, namespace).or(Some(0.0))
        };

        // The client goes away before its write is made, then once the quorum has the write
        ask(term.sessions.create_session(60_000, b"a"));
        term.run().await;
        drop(term.create("b").await);
        assert_eq!(term.quorum.asked(), ["create a", "create b"]);
        for offset in [5, 6] {
            term.quorum.answer(Ok(offset));
        }
        term.run().await;
        assert_eq!(term.live(), [5, 6]);
        assert_eq!(count("created"), Some(2.0));

        ask(term.sessions.close_session(5));
        term.run().await;
        drop(term.close(6).await);
        assert_eq!(term.quorum.asked(), ["delete [5]", "delete [6]"]);
        assert_eq!(count("closed"), Some(0.0));
        for offset in [7, 8] {
            term.quorum.answer(Ok(offset));
        }
        term.run().await;
        assert_eq!(term.live(), NO_SESSION);
        assert_eq!(count("closed"), Some(2.0));
    })
    .await;
}

/// A session leaves the live ones as its close starts: whoever closes it again, or keeps it alive,
/// hears at once that it isn't there, though the first close is in flight.
#[compio::test]
async fn a_session_is_closed_once() {
    simulate(async |env| {
        let term = Term::new(&env, &[(1, 60_000)]);
        let closing = term.close(1).await;
        for late in [
            term.sessions.keep_alive(1),
            term.sessions.close_session(1).await,
        ] {
            let err = late.unwrap_err();
            assert!(matches!(err, ShardError::SessionNotFound), "{err}");
        }
        assert_eq!(term.quorum.asked(), ["delete [1]"]);

        term.quorum.answer(Ok(5));
        term.run().await;
        answer(closing).unwrap();
        assert_eq!(term.quorum.asked(), NOTHING);
    })
    .await;
}

/// The timeout of a session runs from the answer to its creation: the time that the majority takes
/// to hold its record isn't the client's.
#[compio::test]
async fn a_session_lives_from_the_answer_to_its_creation() {
    simulate(async |env| {
        let term = Term::new(&env, &[]);
        let _creating = term.create("a").await;
        assert_eq!(term.sessions.next_deadline(), None);

        let answered_at = Instant::now();
        term.quorum.answer(Ok(5));
        term.run().await;
        let deadline = term.sessions.next_deadline().unwrap();
        assert!(deadline >= answered_at + Duration::from_secs(60));
    })
    .await;
}

/// A session whose entry is applied as the term ends is its client's, but it isn't live here: the
/// leader of the next term restores it from the database.
#[compio::test]
async fn test_session_start_after_stop() {
    simulate(async |env| {
        let namespace = "sessions-started-after-the-stop";
        let term = Term::in_namespace(&env, namespace, &[]);
        let creating = term.create("a").await;
        let mut closing = term.end().await;
        term.quorum.answer(Ok(5));
        term.run().await;
        assert!(poll_now(closing.as_mut()).is_ready());
        assert_eq!(answer(creating).unwrap(), 5);
        assert_eq!(term.live(), NO_SESSION);
        let value = |name| kv_metric(name, namespace);
        assert_eq!(value("oxia_server_sessions_created_count_total"), Some(1.0));
        assert_eq!(value("oxia_server_session_active_count"), Some(0.0));
    })
    .await;
}

/// A keep-alive goes straight to the session, and allocates nothing.
#[compio::test]
#[cfg(not(target_env = "msvc"))]
async fn a_keep_alive_allocates_nothing() {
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
    pub(in crate::state::leader::session) fn ids(&self) -> Vec<i64> {
        self.state.live.borrow().ids()
    }

    fn timeout(&self, id: i64) -> Duration {
        self.state.live.borrow().timeout(id)
    }

    fn next_deadline(&self) -> Option<Instant> {
        self.state.live.borrow().next_deadline()
    }
}

/// Has the shard that is in `state`, which leads, lead `term`, before anything else runs.
async fn lead_again(state: State, term: i64) -> State {
    let shard_ctx = Rc::clone(&leader_of(&state).shard_ctx);
    let (state, fenced) = state.new_term(&shard_ctx, Some(term), None).await;
    fenced.unwrap();
    let (leadership, ctx) = (
        become_leader_request(term, 1, &[]),
        CancellationToken::new(),
    );
    let (state, led) = state
        .unwrap()
        .become_leader(&shard_ctx, &ctx, &leadership)
        .await;
    led.unwrap();
    state.unwrap()
}

/// Whether the database of the shard that is in `state` has the session `id`.
async fn is_stored(state: &State, id: i64) -> bool {
    let request = GetRequest {
        key: session_of(id),
        ..GetRequest::default()
    };
    let response = oxia_db::tests::get(state.reader(), &request).await;
    response.unwrap().status == Status::OK
}
