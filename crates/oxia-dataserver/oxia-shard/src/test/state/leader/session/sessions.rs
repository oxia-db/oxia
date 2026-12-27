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

use std::time::Duration;

use oxia_db::kvstore::tests::kv_metric;
use oxia_db::tests::poll_now;

use super::*;
use crate::state::leader::session::tests::*;
use crate::state::leader::tests::simulate;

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

/// A session whose timeout is out of bounds isn't created, and one that isn't live is found by no call.
#[compio::test]
async fn a_session_out_of_bounds_is_refused() {
    simulate(async |env| {
        let term = Term::new(&env, &[]);
        let err = term.sessions.create_session(1, b"").await.unwrap_err();
        let expected = matches!(err, ShardError::SessionTimeoutInvalid { timeout_ms: 1 });
        assert!(expected, "{err}");
        let err = term.sessions.close_session(7).await.unwrap_err();
        assert!(matches!(err, ShardError::SessionNotFound), "{err}");
        assert_eq!(term.quorum.asked(), NOTHING);
        term.sessions.close().await;
    })
    .await;
}
