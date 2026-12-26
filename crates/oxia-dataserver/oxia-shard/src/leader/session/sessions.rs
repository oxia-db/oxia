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

//! The sessions of a term, with their writes, through the quorum, and the task that expires them.

use std::cell::RefCell;
use std::rc::Rc;
use std::time::{Duration, Instant};

use oxia_db::{StoredSessions, session_key};
use oxia_metrics::labels_for_shard;
use oxia_proto::io::oxia::proto::v1::{DeleteRequest, WriteRequest};
use oxia_proto::proto::SessionMetadata;
use roble::Fs;
use tokio::sync::Notify;

use super::live::LiveSessions;
use super::session::{Session, validate_session_timeout};
use crate::ShardWriter;
use crate::error::ShardError;
use crate::leader::quorum::{Proposal, Quorum};

/// The sessions that the expiry task deletes in one write, as Go's
/// `expiryBatchSize`.
const EXPIRY_BATCH_SIZE: usize = 128;

/// How long the expiry task sleeps with no session queued, as Go's
/// `idleExpiryWait`.
const IDLE_EXPIRY_WAIT: Duration = Duration::from_secs(60 * 60);

/// The sessions of a term, as Go's `sessionManager` is to its leader: the live ones, with
/// the nudge of the task that expires them, and their writes, through the quorum of the term.
/// The leader owns it while it leads the term, and stops it when the term ends; its calls and
/// the expiry task hold it until they end.
///
/// That task, Go's `expiryLoop` and `expireSessions`, sleeps until the earliest deadline, or
/// until a new session has an earlier one, takes the due sessions, and deletes their keys
/// through the quorum in batches of 128, each checked again right before its deletion, as a
/// client may have kept its session alive meanwhile.
#[derive(Debug)]
pub(crate) struct Sessions {
    shard: i64,
    live: RefCell<LiveSessions>,
    /// Wakes the expiry task, when a session is queued ahead of every other,
    /// or the term ends.
    wake: Notify,
}

impl Sessions {
    /// The sessions of a term of `shard` of `namespace`, none yet.
    pub(crate) fn new(namespace: &str, shard: i64) -> Self {
        let labels = labels_for_shard(namespace, shard);
        Sessions {
            shard,
            live: RefCell::new(LiveSessions::new(&labels)),
            wake: Notify::new(),
        }
    }

    /// Starts the sessions that a new leader read, as Go's `Initialize`, and
    /// returns the keys of the ephemeral records whose session is gone.
    pub(crate) fn initialize(&self, stored: StoredSessions) -> Vec<Vec<u8>> {
        let now = Instant::now();
        self.live.borrow_mut().initialize(stored, now)
    }

    fn is_stopped(&self) -> bool {
        self.live.borrow().stopped
    }

    /// Stops the sessions, as Go's `stop`, and wakes their expiry task, which
    /// then ends.
    pub(crate) fn stop(&self) {
        self.live.borrow_mut().stop();
        self.wake.notify_one();
    }

    /// Creates a session of the client `identity`, as Go's `CreateSession`, and returns its
    /// id: its key, which holds its metadata, is written in the entry whose offset is its
    /// id, and it expires unless it gets a keep-alive within `timeout_ms`.
    ///
    /// # Errors
    ///
    /// - [`ShardError::InvalidSessionTimeout`]: the timeout is out of bounds.
    /// - Those of the [write](ShardWriter::write) of the quorum, and of the apply of the write.
    pub(crate) async fn create_session<F: Fs + 'static, R: 'static>(
        &self,
        quorum: &Quorum<F, R>,
        timeout_ms: u32,
        identity: &[u8],
    ) -> Result<i64, ShardError> {
        validate_session_timeout(timeout_ms)?;
        let metadata = SessionMetadata {
            timeout_ms,
            identity: identity.into(),
            ..SessionMetadata::default()
        };
        let created = quorum.write(Proposal::CreateSession(metadata)).await?;
        let session_id = created.await?.offset;
        let now = Instant::now();
        let mut live = self.live.borrow_mut();
        if live.start_session(session_id, timeout_ms, identity, now) {
            self.wake.notify_one();
        }
        live.metrics.created.inc();
        Ok(session_id)
    }

    /// Keeps the session `session_id` alive, as Go's `KeepAlive`.
    pub(crate) fn keep_alive(&self, session_id: i64) -> Result<(), ShardError> {
        self.live.borrow().keep_alive(session_id, Instant::now())
    }

    /// Closes the session `session_id`, as Go's `CloseSession`: its key is deleted, which
    /// deletes its ephemeral records.
    ///
    /// # Errors
    ///
    /// - [`ShardError::SessionNotFound`]: the session isn't live.
    /// - Those of the [write](ShardWriter::write) of the quorum, and of the apply of the write.
    pub(crate) async fn close_session<F: Fs + 'static, R: 'static>(
        &self,
        quorum: &Quorum<F, R>,
        session_id: i64,
    ) -> Result<(), ShardError> {
        self.live.borrow_mut().close_session(session_id)?;
        self.delete_sessions(quorum, &[session_id]).await?;
        self.live.borrow().metrics.closed.inc();
        Ok(())
    }

    /// Deletes the keys of the sessions `ids`, as Go's `deleteSessions`, which
    /// deletes their ephemeral records. The key of a session already deleted
    /// is deleted again: the expiry and the close of a session can both do it.
    async fn delete_sessions<F: Fs + 'static, R: 'static>(
        &self,
        quorum: &Quorum<F, R>,
        ids: &[i64],
    ) -> Result<(), ShardError> {
        let deletes = ids
            .iter()
            .map(|&id| {
                let mut key = Vec::new();
                session_key(id, &mut key);
                DeleteRequest {
                    key,
                    ..DeleteRequest::default()
                }
            })
            .collect();
        let request = WriteRequest {
            shard: Some(self.shard),
            deletes,
            ..WriteRequest::default()
        };
        quorum.write(Proposal::Write(request)).await?.await?;
        Ok(())
    }

    /// The expiry task, as Go's `expiryLoop`: it expires the sessions whose
    /// deadline has passed, and ends once they are stopped.
    pub(crate) async fn expiry_loop<F: Fs + 'static, R: 'static>(
        self: Rc<Self>,
        quorum: Rc<Quorum<F, R>>,
    ) {
        loop {
            let (due, next) = {
                let mut live = self.live.borrow_mut();
                if live.stopped {
                    return;
                }
                live.collect_due_sessions(Instant::now())
            };
            if !due.is_empty() {
                self.expire_sessions(&quorum, &due).await;
                continue;
            }
            let wait = next.map_or(IDLE_EXPIRY_WAIT, |next| {
                next.saturating_duration_since(Instant::now())
            });
            let _ = oxia_rt::timeout(wait, self.wake.notified()).await;
        }
    }

    /// Deletes the keys of the `due` sessions, as Go's `expireSessions`, in
    /// batches, and removes them from the live ones.
    async fn expire_sessions<F: Fs + 'static, R: 'static>(
        &self,
        quorum: &Quorum<F, R>,
        due: &[Rc<Session>],
    ) {
        for batch in due.chunks(EXPIRY_BATCH_SIZE) {
            if self.is_stopped() {
                return;
            }
            let expired = self
                .live
                .borrow_mut()
                .requeue_refreshed(batch, Instant::now());
            if expired.is_empty() {
                continue;
            }
            let ids: Vec<_> = expired.iter().map(|session| session.id).collect();
            for session in &expired {
                tracing::warn!(
                    session_id = session.id,
                    client_identity = %session.client_identity.escape_ascii(),
                    "Session expired"
                );
            }
            if let Err(error) = self.delete_sessions(quorum, &ids).await {
                tracing::error!(%error, count = ids.len(), "Failed to delete expired sessions");
            }
            let mut live = self.live.borrow_mut();
            for id in ids {
                live.remove_session(id);
                live.metrics.expired.inc();
            }
        }
    }
}

#[cfg(test)]
#[path = "../../test/leader/session/sessions.rs"]
mod tests;
