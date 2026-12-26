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

use oxia_db::kvstore::tests::kv_metric;
use oxia_metrics::labels_for_shard;
#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;

use super::*;
use crate::leader::session::tests::at;
use crate::leader::tests::capture_logs_at;

/// The loop sleeps until the earliest deadline. A session that starts moves it
/// only when its own is earlier than every queued one: neither a later one nor an
/// equal one does, whatever the ids.
#[test]
fn test_session_start_nudges_scheduler_on_earlier_deadline() {
    let mut live = LiveSessions::new(&[]);
    assert_eq!(live.next_deadline(), None);
    for (id, minutes, next_deadline, case) in [
        (1, 10, 10, "first session"),
        (2, 20, 10, "later deadline"),
        (3, 1, 1, "earlier deadline"),
        (0, 1, 1, "equal deadline"),
    ] {
        start(&mut live, id, Duration::from_secs(minutes * 60), at(0));
        assert_eq!(live.next_deadline(), Some(at(next_deadline * 60)), "{case}");
    }
}

/// A session started with the id of a live one replaces it, and the record
/// that it replaces leaves the expiry queue, where Go leaves it in its heap,
/// to end the new session at its deadline. The ids are the offsets of the
/// entries that create the sessions, which don't repeat.
#[test]
fn test_session_start_replaces_live_session() {
    let mut live = LiveSessions::new(&[]);
    start(&mut live, 1, Duration::from_secs(10), at(0));
    start(&mut live, 1, Duration::from_secs(20), at(0));
    assert_eq!(session(&live, 1).timeout, Duration::from_secs(20));
    assert_eq!(queue(&live), [(at(20), 1)]);
}

/// A new leader starts the sessions that its database holds, each with its own
/// timeout and client, from the time of the restore.
#[test]
fn test_session_manager_initialize() {
    let stored = |timeout_ms, client_identity: &str| StoredSession {
        timeout_ms,
        client_identity: client_identity.as_bytes().into(),
    };
    let stored = [(1, stored(20_000, "first")), (2, stored(2_000, "second"))];
    let mut live = LiveSessions::new(&[]);
    live.initialize(stored.into(), at(1));

    let reader = live.reader();
    assert_eq!(reader.ids(), [1, 2]);
    for (id, secs, client_identity) in [(1, 20, "first"), (2, 2, "second")] {
        let session = session(&live, id);
        assert_eq!(session.timeout, Duration::from_secs(secs), "{id}");
        assert_eq!(session.deadline.get(), at(1 + secs), "{id}");
        assert_eq!(&*session.client_identity, client_identity.as_bytes());
    }
    assert_eq!(queue(&live), [(at(3), 2), (at(21), 1)]);
    reader.keep_alive(2, at(2)).unwrap();
    assert_eq!(session(&live, 2).deadline.get(), at(4));
}

/// A keep-alive moves the deadline of the session to its time plus the
/// timeout of the session, and leaves the session where it is queued.
#[test]
fn test_session_heartbeat_extends_deadline() {
    let mut live = LiveSessions::new(&[]);
    let timeout = Duration::from_secs(10);
    start(&mut live, 1, timeout, at(0));

    // The deadline is about to pass
    let now = at(0) + Duration::from_millis(9_999);
    live.reader().keep_alive(1, now).unwrap();
    assert_eq!(session(&live, 1).deadline.get(), now + timeout);
    assert_eq!(queue(&live), [(at(10), 1)]);
}

/// The keep-alive of a session allocates nothing.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_session_manager_keep_alive_allocations() {
    let mut live = LiveSessions::new(&[]);
    live.start_session(1, 10_000, b"client", at(0));
    let reader = live.reader();
    let (n, result) = allocated_bytes(|| reader.keep_alive(1, at(1)));
    result.unwrap();
    assert_eq!(n, 0);
}

/// A keep-alive of a session that was removed fails, and a heartbeat that
/// races with the removal, on the record of the session, is harmless.
#[test]
fn test_session_keep_alive_after_remove() {
    let mut live = LiveSessions::new(&[]);
    start(&mut live, 1, Duration::from_secs(10), at(0));
    let (reader, session) = (live.reader(), session(&live, 1));

    live.remove_session(1);
    let err = reader.keep_alive(1, at(1)).unwrap_err();
    assert!(matches!(err, ShardError::SessionNotFound), "{err}");
    session.heartbeat(at(1));
    // A second removal is the no-op of the loser of a race of the expiry
    // and of the close of the session
    live.remove_session(1);
    assert!(reader.ids().is_empty());
    assert!(live.queue.is_empty());
}

/// The keep-alive and the close of a session that isn't live fail.
#[test]
fn test_session_manager_close_session() {
    let mut live = LiveSessions::new(&[]);
    live.start_session(1, 10_000, b"client", at(0));
    live.start_session(2, 10_000, b"client", at(0));

    live.close_session(1).unwrap();
    let reader = live.reader();
    for err in [
        reader.keep_alive(1, at(1)).unwrap_err(),
        live.close_session(1).unwrap_err(),
    ] {
        assert!(matches!(err, ShardError::SessionNotFound), "{err}");
        assert_eq!(err.to_string(), "oxia: session not found");
    }
    assert_eq!(reader.ids(), [2]);
    assert_eq!(queue(&live), [(at(10), 2)]);
}

/// The loop takes out of the queue the sessions whose deadline has passed, and
/// queues again at its deadline a session whose queued deadline has passed, but
/// that got a keep-alive since. It then sleeps until the earliest deadline still
/// queued, or until a session starts if none is.
#[test]
fn test_session_manager_collect_due_sessions() {
    let mut live = LiveSessions::new(&[]);
    let timeout = Duration::from_secs(10);
    start(&mut live, 1, timeout, at(0));
    start(&mut live, 2, timeout, at(0));
    start(&mut live, 3, Duration::from_secs(600), at(0));
    live.reader().keep_alive(2, at(5)).unwrap();

    let due = live.collect_due_sessions(at(10));
    assert_eq!(ids(&due), [1]);
    assert_eq!(due[0].queued_at.get(), None);
    // The refreshed session is queued again at its deadline, before the other
    assert_eq!(queue(&live), [(at(15), 2), (at(600), 3)]);
    assert_eq!(session(&live, 2).queued_at.get(), Some(at(15)));
    assert_eq!(live.next_deadline(), Some(at(15)));
    // The due session stays live until the loop has deleted it
    assert_eq!(live.reader().ids(), [1, 2, 3]);

    let due = live.collect_due_sessions(at(14));
    assert!(due.is_empty());
    assert_eq!(live.next_deadline(), Some(at(15)));
    let due = live.collect_due_sessions(at(600));
    assert_eq!(ids(&due), [2, 3]);
    assert_eq!(live.next_deadline(), None);
}

/// The expiry queue orders the sessions by deadline, at which each is queued:
/// the loop takes them out in that order.
#[test]
fn test_session_queue_ordering() {
    let mut live = LiveSessions::new(&[]);
    start(&mut live, 1, Duration::from_secs(30), at(0));
    start(&mut live, 2, Duration::from_secs(10), at(0));
    start(&mut live, 3, Duration::from_secs(20), at(0));
    for id in 1..=3 {
        let session = session(&live, id);
        assert_eq!(
            session.queued_at.get(),
            Some(session.deadline.get()),
            "{id}"
        );
    }

    let due = live.collect_due_sessions(at(30));
    assert_eq!(ids(&due), [2, 3, 1]);
    assert_eq!(live.next_deadline(), None);
}

/// A due session gets a last chance right before the loop deletes it: one that
/// got a keep-alive since is queued again, unless it was closed. One
/// that was closed is still expired if its deadline has passed, as in Go: its
/// key is deleted again.
#[test]
fn test_session_manager_requeue_refreshed() {
    let mut live = LiveSessions::new(&[]);
    for id in 1..=4 {
        start(&mut live, id, Duration::from_secs(10), at(0));
    }
    let due = live.collect_due_sessions(at(10));
    assert_eq!(ids(&due), [1, 2, 3, 4]);
    assert!(live.queue.is_empty());

    // Before the deletion, session 2 gets a keep-alive, session 3 too before
    // it is closed, and session 4 is closed
    live.reader().keep_alive(2, at(10)).unwrap();
    live.reader().keep_alive(3, at(10)).unwrap();
    live.close_session(3).unwrap();
    live.close_session(4).unwrap();

    let expired = live.requeue_refreshed(&due, at(10));
    assert_eq!(ids(&expired), [1, 4]);
    assert_eq!(queue(&live), [(at(20), 2)]);
    assert_eq!(due[2].queued_at.get(), None);
}

/// A due session that a session with its id replaced isn't queued again, even
/// after a keep-alive: the new session is queued on its own.
#[test]
fn test_session_manager_requeue_refreshed_skips_replaced_session() {
    let mut live = LiveSessions::new(&[]);
    start(&mut live, 1, Duration::from_secs(10), at(0));
    let due = live.collect_due_sessions(at(10));
    live.reader().keep_alive(1, at(10)).unwrap();
    start(&mut live, 1, Duration::from_secs(30), at(10));

    assert!(live.requeue_refreshed(&due, at(10)).is_empty());
    assert_eq!(queue(&live), [(at(40), 1)]);
}

/// The starts and the closes of the sessions are logged at the debug level, and
/// the calls for sessions that aren't live as warnings, with Go's messages.
#[compio::test]
async fn test_session_manager_logs() {
    let logs = capture_logs_at(tracing::Level::DEBUG, async {
        let mut live = LiveSessions::new(&[]);
        live.start_session(1, 10_000, b"client", at(0));
        live.close_session(1).unwrap();
        live.reader().keep_alive(1, at(1)).unwrap_err();
    })
    .await;
    let target = "oxia_shard::leader::session::live";
    assert_eq!(
        logs,
        [
            format!(
                "DEBUG {target}: Session started session_id=1 client_identity=client \
                 session_timeout=10s"
            ),
            format!("DEBUG {target}: Session closing session_id=1 client_identity=client"),
            format!("WARN {target}: Session not found session_id=1"),
        ]
    );
}

#[test]
fn test_session_manager_active_sessions_metric() {
    let namespace = "active-sessions-metric";
    let active = || kv_metric("oxia_server_session_active_count", namespace);
    let mut live = LiveSessions::new(&labels_for_shard(namespace, 1));
    live.start_session(1, 600_000, b"client", at(0));
    live.start_session(2, 600_000, b"client", at(0));
    assert_eq!(active(), Some(2.0));

    live.remove_session(1);
    assert_eq!(active(), Some(1.0));

    // Second remove of the same id: the no-op loser of a close/expiry race
    live.remove_session(1);
    assert_eq!(active(), Some(1.0));

    // Their term ended. A call can still have their reader
    let reader = live.reader();
    drop(live);
    assert_eq!(active(), Some(0.0));
    assert!(reader.ids().is_empty());
}

impl LiveSessionsReader {
    /// The ids of the sessions, in their order.
    pub(in crate::leader::session) fn ids(&self) -> Vec<i64> {
        let mut ids: Vec<_> = self.0.borrow().keys().copied().collect();
        ids.sort_unstable();
        ids
    }

    pub(in crate::leader::session) fn timeout(&self, id: i64) -> Duration {
        self.0.borrow()[&id].timeout
    }
}

/// Starts the session `id`, with `timeout`, at `now`.
fn start(live: &mut LiveSessions, id: i64, timeout: Duration, now: Instant) {
    let timeout_ms = u32::try_from(timeout.as_millis()).unwrap();
    live.start_session(id, timeout_ms, b"test-client", now);
}

/// The session `id`, which is live.
fn session(live: &LiveSessions, id: i64) -> Rc<Session> {
    Rc::clone(&live.sessions.borrow()[&id])
}

/// The expiry queue of `live`, in its order.
fn queue(live: &LiveSessions) -> Vec<(Instant, i64)> {
    live.queue.iter().copied().collect()
}

/// The ids of `sessions`.
fn ids(sessions: &[Rc<Session>]) -> Vec<i64> {
    sessions.iter().map(|session| session.id).collect()
}
