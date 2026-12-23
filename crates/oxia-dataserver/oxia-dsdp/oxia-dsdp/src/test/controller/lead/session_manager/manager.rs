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

use oxia_error::ProtocolError;

use oxia_metrics::labels_for_shard;
#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;

use super::*;
use crate::controller::lead::session_manager::tests::*;
use oxia_db::kvstore::tests::kv_metric;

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
        let status = oxia_error::Status::from(error);
        assert_eq!(
            format!("{status:?}"),
            format!("{:?}", protocol.status(error.to_string(), None)),
            "{error}"
        );
        assert_eq!(ProtocolError::from_status(&status), Some(protocol));
    }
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
    let prefix = "oxia_dsdp::controller::lead";
    assert_eq!(
        logs,
        [
            format!(
                "DEBUG {prefix}::session: Session started session_id=1 client_identity=client \
                 session_timeout=10s"
            ),
            format!(
                "DEBUG {prefix}::session_manager::manager: Session closing session_id=1 \
                 client_identity=client"
            ),
            format!("WARN {prefix}::session_manager::manager: Session not found session_id=1"),
        ]
    );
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
