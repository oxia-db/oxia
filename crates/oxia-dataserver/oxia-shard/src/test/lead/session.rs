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

use std::sync::LazyLock;

use super::*;
use crate::error::ShardError;

/// A keep-alive moves the deadline of the session to its time plus the
/// timeout of the session, and leaves the session where it is queued.
#[test]
fn test_session_heartbeat_extends_deadline() {
    let mut manager = SessionManager::new(&[]);
    let timeout = Duration::from_secs(10);
    start(&mut manager, 1, timeout, at(0));

    // The deadline is about to pass
    let now = at(0) + Duration::from_millis(9_999);
    manager.keep_alive(1, now).unwrap();
    assert_eq!(manager.sessions[&1].deadline.get(), now + timeout);
    assert_eq!(queue(&manager), [(at(10), 1)]);
}

/// A keep-alive of a session that was removed fails, and a heartbeat that
/// races with the removal, on the record of the session, is harmless.
#[test]
fn test_session_keep_alive_after_remove() {
    let mut manager = SessionManager::new(&[]);
    start(&mut manager, 1, Duration::from_secs(10), at(0));
    let session = Rc::clone(&manager.sessions[&1]);

    manager.remove_session(1);
    let err = manager.keep_alive(1, at(1)).unwrap_err();
    assert!(matches!(err, ShardError::SessionNotFound), "{err}");
    session.heartbeat(at(1));
    // A second removal is the no-op of the loser of a race of the expiry
    // task and of the close of the session
    manager.remove_session(1);
    assert!(manager.sessions.is_empty());
    assert!(manager.queue.is_empty());
}

/// The start of a session wakes the expiry task only when the deadline of the
/// session is earlier than every queued one: otherwise the task already sleeps
/// until an earlier one. An equal deadline doesn't wake it either, whatever
/// the ids, as in Go, where it doesn't move the session to the top of the
/// heap.
#[test]
fn test_session_start_nudges_scheduler_on_earlier_deadline() {
    let mut manager = SessionManager::new(&[]);
    let minutes = |n: u64| Duration::from_secs(n * 60);
    assert!(start(&mut manager, 1, minutes(10), at(0)), "first session");
    assert!(
        !start(&mut manager, 2, minutes(20), at(0)),
        "later deadline"
    );
    assert!(
        start(&mut manager, 3, minutes(1), at(0)),
        "earlier deadline"
    );
    assert!(!start(&mut manager, 0, minutes(1), at(0)), "equal deadline");
}

/// A session started with the id of a live one replaces it, and the record
/// that it replaces leaves the expiry queue, where Go leaves it in its heap,
/// to end the new session at its deadline. The ids are the offsets of the
/// entries that create the sessions, which don't repeat.
#[test]
fn test_session_start_replaces_live_session() {
    let mut manager = SessionManager::new(&[]);
    start(&mut manager, 1, Duration::from_secs(10), at(0));
    start(&mut manager, 1, Duration::from_secs(20), at(0));
    assert_eq!(manager.sessions[&1].timeout, Duration::from_secs(20));
    assert_eq!(queue(&manager), [(at(20), 1)]);
}

/// A stopped manager starts no session: the leader of the next term restores
/// it from the database.
#[test]
fn test_session_start_after_stop() {
    let mut manager = SessionManager::new(&[]);
    manager.stop();
    assert!(!start(&mut manager, 1, Duration::from_secs(10), at(0)));
    assert!(manager.sessions.is_empty());
    assert!(manager.queue.is_empty());
}

/// The expiry task takes out of the queue the sessions whose deadline has
/// passed, and queues again at its deadline a session whose queued deadline
/// has passed, but that got a keep-alive since. It then sleeps until the
/// earliest deadline still queued, or until a session starts if none is.
#[test]
fn test_session_manager_collect_due_sessions() {
    let mut manager = SessionManager::new(&[]);
    let timeout = Duration::from_secs(10);
    start(&mut manager, 1, timeout, at(0));
    start(&mut manager, 2, timeout, at(0));
    start(&mut manager, 3, Duration::from_secs(600), at(0));
    manager.keep_alive(2, at(5)).unwrap();

    let (due, next) = manager.collect_due_sessions(at(10));
    assert_eq!(ids(&due), [1]);
    assert_eq!(due[0].queued_at.get(), None);
    // The refreshed session is queued again at its deadline, before the other
    assert_eq!(queue(&manager), [(at(15), 2), (at(600), 3)]);
    assert_eq!(manager.sessions[&2].queued_at.get(), Some(at(15)));
    assert_eq!(next, Some(at(15)));
    // The due session stays live until the expiry task deletes it
    assert!(manager.sessions.contains_key(&1));

    let (due, next) = manager.collect_due_sessions(at(14));
    assert!(due.is_empty());
    assert_eq!(next, Some(at(15)));
    let (due, next) = manager.collect_due_sessions(at(600));
    assert_eq!(ids(&due), [2, 3]);
    assert_eq!(next, None);
}

/// A due session gets a last chance right before the expiry task deletes it:
/// one that got a keep-alive since is queued again, unless it was closed. One
/// that was closed is still expired if its deadline has passed, as in Go: its
/// key is deleted again.
#[test]
fn test_session_manager_requeue_refreshed() {
    let mut manager = SessionManager::new(&[]);
    for id in 1..=4 {
        start(&mut manager, id, Duration::from_secs(10), at(0));
    }
    let (due, _) = manager.collect_due_sessions(at(10));
    assert_eq!(ids(&due), [1, 2, 3, 4]);
    assert!(manager.queue.is_empty());

    // Before the deletion, session 2 gets a keep-alive, session 3 too before
    // it is closed, and session 4 is closed
    manager.keep_alive(2, at(10)).unwrap();
    manager.keep_alive(3, at(10)).unwrap();
    manager.close_session(3).unwrap();
    manager.close_session(4).unwrap();

    let expired = manager.requeue_refreshed(&due, at(10));
    assert_eq!(ids(&expired), [1, 4]);
    assert_eq!(queue(&manager), [(at(20), 2)]);
    assert_eq!(due[2].queued_at.get(), None);
}

/// A due session that a session with its id replaced isn't queued again, even
/// after a keep-alive: the new session is queued on its own.
#[test]
fn test_session_manager_requeue_refreshed_skips_replaced_session() {
    let mut manager = SessionManager::new(&[]);
    start(&mut manager, 1, Duration::from_secs(10), at(0));
    let (due, _) = manager.collect_due_sessions(at(10));
    manager.keep_alive(1, at(10)).unwrap();
    start(&mut manager, 1, Duration::from_secs(30), at(10));

    assert!(manager.requeue_refreshed(&due, at(10)).is_empty());
    assert_eq!(queue(&manager), [(at(40), 1)]);
}

/// The expiry queue orders the sessions by deadline, at which each is queued:
/// the expiry task takes them out in that order.
#[test]
fn test_session_queue_ordering() {
    let mut manager = SessionManager::new(&[]);
    start(&mut manager, 1, Duration::from_secs(30), at(0));
    start(&mut manager, 2, Duration::from_secs(10), at(0));
    start(&mut manager, 3, Duration::from_secs(20), at(0));
    for (id, session) in &manager.sessions {
        assert_eq!(
            session.queued_at.get(),
            Some(session.deadline.get()),
            "{id}"
        );
    }

    let (due, next) = manager.collect_due_sessions(at(30));
    assert_eq!(ids(&due), [2, 3, 1]);
    assert_eq!(next, None);
}

/// The time `secs` seconds into a test.
fn at(secs: u64) -> Instant {
    static START: LazyLock<Instant> = LazyLock::new(Instant::now);
    *START + Duration::from_secs(secs)
}

/// Starts the session `id`, with `timeout`, at `now`, and returns whether it
/// wakes the expiry task.
fn start(manager: &mut SessionManager, id: i64, timeout: Duration, now: Instant) -> bool {
    let timeout_ms = u32::try_from(timeout.as_millis()).unwrap();
    manager.start_session(id, timeout_ms, b"test-client", now)
}

/// The expiry queue of `manager`, in its order.
fn queue(manager: &SessionManager) -> Vec<(Instant, i64)> {
    manager.queue.iter().copied().collect()
}

/// The ids of `sessions`.
fn ids(sessions: &[Rc<Session>]) -> Vec<i64> {
    sessions.iter().map(|session| session.id).collect()
}
