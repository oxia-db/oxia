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

//! The writes of the clients and their sessions.

use std::rc::Rc;

use oxia_proto::io::oxia::proto::v1::{
    CloseSessionRequestView, CloseSessionResponse, CreateSessionRequestView, CreateSessionResponse,
    WriteRequest, WriteResponse,
};
use oxia_proto::replication::Feature;
use roble::Fs;

use super::ShardHandle;
use crate::error::ShardError;
use crate::rpc::rpc_provider::ReplicationRpc;
use crate::shard::ShardRole;
use crate::shard::lead::session_manager::Sessions;
use crate::shard::quorum::Quorum;

impl<F: Fs + 'static, R: ReplicationRpc + 'static> ShardHandle<F, R> {
    /// Writes `request`, as Go's `Write`: the shard appends it to its log, and answers once
    /// it is applied to the database.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotLeader`]: the shard doesn't lead.
    /// - [`ShardError::EntryTooLarge`]: the write doesn't fit in a segment of the log.
    /// - [`ShardError::Db`] with [`DbError::WriteRejected`]: the write was rejected, and
    ///   applied with no effect.
    /// - [`ShardError::NotApplied`]: the term ended before it was applied, as it or an
    ///   entry before it kept failing to apply: the next leader applies it.
    /// - [`ShardError::Rewound`]: an append before it failed, and the log dropped it.
    /// - Those of the log.
    ///
    /// [`DbError::WriteRejected`]: oxia_db::DbError::WriteRejected
    pub async fn write(&self, request: WriteRequest) -> Result<WriteResponse, ShardError> {
        self.propose_write(request).await?.await
    }

    /// Appends `request` to the log, as [`write`](Self::write) does, and returns what waits
    /// for it to be applied: the writes proposed one after the other are applied, and
    /// answered, in that order, as Go's write stream answers them.
    ///
    /// # Errors
    ///
    /// Those of [`write`](Self::write), when it appends, and then when it waits.
    pub async fn propose_write(
        &self,
        request: WriteRequest,
    ) -> Result<impl Future<Output = Result<WriteResponse, ShardError>> + use<F, R>, ShardError>
    {
        let place = self.place.read().await;
        place.leader()?.propose_write(request)
    }

    /// Records the checksum of the database, if the shard leads and has the feature, as
    /// Go's `ProposeRecordChecksum`: each member that applies the entry has the checksum of
    /// its database at the same offset. It logs whether the entry was applied, and fails no
    /// caller.
    pub async fn propose_record_checksum(&self) {
        let (term, proposed) = {
            let place = self.place.read().await;
            let Ok(leader) = place.leader() else { return };
            let storage = leader.storage();
            let features = storage.sm.features();
            if !features.contains(Feature::FEATURE_DB_CHECKSUM) {
                return;
            }
            (storage.term, leader.propose_record_checksum())
        };
        let recorded = async { proposed?.await };
        match recorded.await {
            Ok(_) => tracing::debug!(shard = self.shard(), term, "Recorded checksum"),
            Err(error) => {
                tracing::warn!(shard = self.shard(), term, %error, "Failed to record checksum");
            }
        }
    }

    /// Creates a session, as Go's `CreateSession`: its key, which holds its metadata, is
    /// written in the entry whose offset is its id, and it expires unless it gets a
    /// keep-alive within its timeout.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotLeader`]: the shard doesn't lead, or the term ended.
    /// - [`ShardError::Session`] with [`SessionError::InvalidSessionTimeout`]: the timeout
    ///   is out of bounds.
    /// - Those of [`write`](Self::write).
    ///
    /// [`SessionError::InvalidSessionTimeout`]: crate::error::SessionError::InvalidSessionTimeout
    pub async fn create_session(
        &self,
        request: &CreateSessionRequestView<'_>,
    ) -> Result<CreateSessionResponse, ShardError> {
        let (sessions, quorum) = self.sessions().await?;
        sessions.create_session(&quorum, request).await
    }

    /// Keeps the session `session_id` alive, as Go's `KeepAlive`.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotLeader`]: the shard doesn't lead.
    /// - [`ShardError::Session`]: the session isn't live, or the term ended.
    pub async fn keep_alive(&self, session_id: i64) -> Result<(), ShardError> {
        let (sessions, _) = self.sessions().await?;
        Ok(sessions.keep_alive(session_id)?)
    }

    /// Closes a session, as Go's `CloseSession`: its key is deleted, which deletes its
    /// ephemeral records.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotLeader`]: the shard doesn't lead, or the term ended.
    /// - [`ShardError::Session`]: the session isn't live.
    /// - Those of [`write`](Self::write).
    pub async fn close_session(
        &self,
        request: &CloseSessionRequestView<'_>,
    ) -> Result<CloseSessionResponse, ShardError> {
        let (sessions, quorum) = self.sessions().await?;
        sessions.close_session(&quorum, request).await
    }

    /// The sessions of the term, as Go's `currentSessionManager`, and the quorum that they
    /// write to. A call uses them past the gate: they refuse it once the term ends.
    async fn sessions(&self) -> Result<(Rc<Sessions>, Rc<Quorum<F, R>>), ShardError> {
        let place = self.place.read().await;
        let leader = place.leader()?;
        Ok((Rc::clone(leader.sessions()), Rc::clone(leader.quorum())))
    }
}
