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

//! The manager of a term, with its writes, through the leader.

use std::cell::RefCell;

use buffa::Message;
use oxia_metrics::KeyValue;
use oxia_proto::io::oxia::proto::v1::{
    CloseSessionRequestView, CloseSessionResponse, CreateSessionRequestView, CreateSessionResponse,
    DeleteRequest, PutRequest, WriteRequest,
};
use oxia_proto::proto::SessionMetadata;
use oxia_rt::Runtime;
use roble::Fs;
use tokio::sync::Notify;

use crate::rpc::rpc_provider::ReplicationRpc;

use super::manager::{SessionManager, validate_session_timeout};
use super::read::StoredSessions;
use crate::controller::lead::leader_controller::LeaderController;
use crate::error::LeaderError;
use crate::error::SessionError;
use oxia_db::session_keys::session_key;

/// The session manager of a term, as Go's `sessionManager` is to its leader:
/// the [`SessionManager`], with the clock of its deadlines and the nudge of
/// its expiry task, and its writes, through the leader. The leader owns it
/// while it leads the term, and stops it when the term ends; its calls and its
/// expiry task hold it until they end.
#[derive(Debug)]
pub(in crate::controller::lead) struct Sessions {
    pub(in crate::controller::lead) manager: RefCell<SessionManager>,
    /// Wakes the expiry task, when a session is queued ahead of every other,
    /// or the manager stops.
    pub(in crate::controller::lead) wake: Notify,
    pub(in crate::controller::lead) runtime: Runtime,
}

impl Sessions {
    pub(in crate::controller::lead) fn new(runtime: Runtime, labels: &[KeyValue]) -> Self {
        Self {
            manager: RefCell::new(SessionManager::new(labels)),
            wake: Notify::new(),
            runtime,
        }
    }

    /// Starts the sessions that a new leader read, as Go's `Initialize`, and
    /// returns the keys of the ephemeral records whose session is gone.
    pub(in crate::controller::lead) fn initialize(&self, stored: StoredSessions) -> Vec<Vec<u8>> {
        let now = self.runtime.now();
        self.manager.borrow_mut().initialize(stored, now)
    }

    pub(in crate::controller::lead) fn is_stopped(&self) -> bool {
        self.manager.borrow().stopped
    }

    /// Stops the manager, as Go's `stop`, and wakes its expiry task, which
    /// then ends.
    pub(in crate::controller::lead) fn stop(&self) {
        self.manager.borrow_mut().stop();
        self.wake.notify_one();
    }

    pub(in crate::controller::lead) async fn create_session<
        F: Fs + 'static,
        R: ReplicationRpc + 'static,
    >(
        &self,
        leader: &LeaderController<F, R>,
        request: &CreateSessionRequestView<'_>,
    ) -> Result<CreateSessionResponse, LeaderError> {
        let timeout_ms = request.session_timeout_ms;
        validate_session_timeout(timeout_ms)?;
        let metadata = SessionMetadata {
            timeout_ms,
            identity: request.client_identity.into(),
            ..SessionMetadata::default()
        }
        .encode_to_vec();
        let mut session_id = 0;
        leader
            .write_block(self, |offset| {
                session_id = offset;
                let mut key = Vec::new();
                session_key(offset, &mut key);
                WriteRequest {
                    puts: vec![PutRequest {
                        key,
                        value: metadata,
                        ..PutRequest::default()
                    }],
                    ..WriteRequest::default()
                }
            })
            .await?;
        let identity: &[u8] = request.client_identity;
        let now = self.runtime.now();
        let mut manager = self.manager.borrow_mut();
        if manager.start_session(session_id, timeout_ms, identity, now) {
            self.wake.notify_one();
        }
        manager.metrics.created.inc();
        Ok(CreateSessionResponse {
            session_id,
            ..CreateSessionResponse::default()
        })
    }

    pub(in crate::controller::lead) fn keep_alive(
        &self,
        session_id: i64,
    ) -> Result<(), SessionError> {
        self.manager
            .borrow()
            .keep_alive(session_id, self.runtime.now())
    }

    pub(in crate::controller::lead) async fn close_session<
        F: Fs + 'static,
        R: ReplicationRpc + 'static,
    >(
        &self,
        leader: &LeaderController<F, R>,
        request: &CloseSessionRequestView<'_>,
    ) -> Result<CloseSessionResponse, LeaderError> {
        self.manager
            .borrow_mut()
            .close_session(request.session_id)?;
        self.delete_sessions(leader, &[request.session_id]).await?;
        self.manager.borrow().metrics.closed.inc();
        Ok(CloseSessionResponse::default())
    }

    /// Deletes the keys of the sessions `ids`, as Go's `deleteSessions`, which
    /// deletes their ephemeral records. The key of a session already deleted
    /// is deleted again: the expiry and the close of a session can both do it.
    pub(in crate::controller::lead) async fn delete_sessions<
        F: Fs + 'static,
        R: ReplicationRpc + 'static,
    >(
        &self,
        leader: &LeaderController<F, R>,
        ids: &[i64],
    ) -> Result<(), LeaderError> {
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
        leader
            .write_block(self, |_| WriteRequest {
                deletes,
                ..WriteRequest::default()
            })
            .await?;
        Ok(())
    }
}

#[cfg(test)]
#[path = "../../../test/controller/lead/session_manager/sessions.rs"]
mod tests;
