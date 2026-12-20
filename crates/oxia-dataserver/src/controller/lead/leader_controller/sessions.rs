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

//! The sessions of the clients.

use std::rc::Rc;

use oxia_proto::io::oxia::proto::v1::{
    CloseSessionRequestView, CloseSessionResponse, CreateSessionRequestView, CreateSessionResponse,
};
use oxia_proto::replication::ServingStatus;
use roble::Fs;

use super::error::LeaderError;
use super::leader_controller::LeaderController;
use crate::controller::lead::session_manager::Sessions;
use crate::rpc::rpc_provider::ReplicationRpc;

impl<F: Fs + 'static, R: ReplicationRpc + 'static> LeaderController<F, R> {
    /// Creates a session, as Go's `CreateSession`: its key, which holds its
    /// metadata, is written in the entry whose offset is its id, and it
    /// expires unless it gets a keep-alive within its timeout.
    ///
    /// # Errors
    ///
    /// - [`LeaderError::NotLeader`]: the shard doesn't lead, or the term
    ///   ended.
    /// - [`LeaderError::Session`] with [`SessionError::InvalidSessionTimeout`]:
    ///   the timeout is out of bounds.
    /// - Those of [`write`](Self::write).
    ///
    /// [`SessionError::InvalidSessionTimeout`]: crate::controller::lead::session_manager::SessionError::InvalidSessionTimeout
    pub async fn create_session(
        &self,
        request: &CreateSessionRequestView<'_>,
    ) -> Result<CreateSessionResponse, LeaderError> {
        let sessions = self.current_session_manager().await?;
        sessions.create_session(self, request).await
    }

    /// Keeps the session `session_id` alive, as Go's `KeepAlive`.
    ///
    /// # Errors
    ///
    /// - [`LeaderError::NotLeader`]: the shard doesn't lead.
    /// - [`LeaderError::Session`]: the session isn't live, or the term ended.
    pub async fn keep_alive(&self, session_id: i64) -> Result<(), LeaderError> {
        let sessions = self.current_session_manager().await?;
        Ok(sessions.keep_alive(session_id)?)
    }

    /// Closes a session, as Go's `CloseSession`: its key is deleted, which
    /// deletes its ephemeral records.
    ///
    /// # Errors
    ///
    /// - [`LeaderError::NotLeader`]: the shard doesn't lead, or the term
    ///   ended.
    /// - [`LeaderError::Session`]: the session isn't live.
    /// - Those of [`write`](Self::write).
    pub async fn close_session(
        &self,
        request: &CloseSessionRequestView<'_>,
    ) -> Result<CloseSessionResponse, LeaderError> {
        let sessions = self.current_session_manager().await?;
        sessions.close_session(self, request).await
    }

    /// The sessions of the term, as Go's `currentSessionManager`. The calls
    /// use them once the gate is released: their writes pass it again, and
    /// fail once a new term stopped them.
    async fn current_session_manager(&self) -> Result<Rc<Sessions>, LeaderError> {
        let _role = self.role.read().await;
        let state = self.state.borrow();
        state
            .leading
            .as_ref()
            .filter(|_| state.status == ServingStatus::LEADER)
            .map(|leading| Rc::clone(&leading.sessions))
            .ok_or(LeaderError::NotLeader)
    }
}
