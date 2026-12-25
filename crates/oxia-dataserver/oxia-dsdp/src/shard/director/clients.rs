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

//! The calls of the clients to the leader of a shard.

use std::rc::Rc;

use oxia_proto::io::oxia::proto::v1::{WriteRequest, WriteResponse};
use roble::Fs;

use super::ShardDirector;
use crate::error::ShardError;
use crate::rpc::ReplicationRpc;
use crate::shard::ShardRole;
use crate::shard::lead::quorum::Quorum;
use crate::shard::lead::session_manager::Sessions;
use crate::shard::lead::{Leader, Reader};

/// The sessions of a term, and the quorum that they write to.
type TermSessions<F, R> = (Rc<Sessions>, Rc<Quorum<F, R>>);

impl<F: Fs + 'static, R: ReplicationRpc + 'static> ShardDirector<F, R> {
    /// What `take` takes from the leader of `shard`. The call goes on with it past the gate:
    /// a change of the shard doesn't wait for the call.
    async fn leader<T>(
        &self,
        shard: i64,
        take: impl FnOnce(&Leader<F, R>) -> T,
    ) -> Result<T, ShardError> {
        let gate = self.leader_gate(shard)?;
        let place = gate.place.read().await;
        Ok(take(place.leader()?))
    }

    /// The database of `shard`, which leads, for the reads of a client.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotLeader`]: the shard doesn't lead.
    /// - [`ShardError::Closed`]: the shard is closed.
    pub async fn reader(&self, shard: i64) -> Result<Reader<F>, ShardError> {
        let reader = |leader: &Leader<F, R>| Reader::new(leader.storage());
        self.leader(shard, reader).await
    }

    /// Appends `request`, a write of a client, to the log of `shard`, as Go's `Write`, and
    /// returns what waits for it to be applied to the database. The writes proposed one
    /// after the other are applied, and answered, in that order.
    ///
    /// # Errors
    ///
    /// Those of [`reader`](Self::reader), and [`ShardError::EntryTooLarge`]: the write
    /// doesn't fit in a segment of the log. Then, as the write waits:
    ///
    /// - [`ShardError::Db`] with [`DbError::WriteRejected`]: the write was rejected, and
    ///   applied with no effect.
    /// - [`ShardError::NotApplied`]: the term ended before it was applied, as it or an
    ///   entry before it kept failing to apply: the next leader applies it.
    /// - [`ShardError::Rewound`]: an append before it failed, and the log dropped it.
    /// - Those of the log.
    ///
    /// [`DbError::WriteRejected`]: oxia_db::DbError::WriteRejected
    pub async fn propose_write(
        &self,
        shard: i64,
        request: WriteRequest,
    ) -> Result<impl Future<Output = Result<WriteResponse, ShardError>> + use<F, R>, ShardError>
    {
        self.leader(shard, |leader| leader.propose_write(request))
            .await?
    }

    /// Creates a session of the client `identity` on `shard`, as Go's `CreateSession`, and
    /// returns its id. Its key, which holds its metadata, is written in the entry whose
    /// offset is its id, and it expires unless it gets a keep-alive within `timeout_ms`.
    ///
    /// # Errors
    ///
    /// - [`ShardError::Session`] with [`SessionError::InvalidSessionTimeout`]: the timeout
    ///   is out of bounds.
    /// - Those of [`propose_write`](Self::propose_write).
    ///
    /// [`SessionError::InvalidSessionTimeout`]: crate::error::SessionError::InvalidSessionTimeout
    pub async fn create_session(
        &self,
        shard: i64,
        timeout_ms: u32,
        identity: &[u8],
    ) -> Result<i64, ShardError> {
        let (sessions, quorum) = self.sessions(shard).await?;
        sessions.create_session(&quorum, timeout_ms, identity).await
    }

    /// Keeps the session `session_id` of `shard` alive, as Go's `KeepAlive`.
    ///
    /// # Errors
    ///
    /// Those of [`reader`](Self::reader), and [`ShardError::Session`]: the session isn't
    /// live, or the term ended.
    pub async fn keep_alive(&self, shard: i64, session_id: i64) -> Result<(), ShardError> {
        let (sessions, _) = self.sessions(shard).await?;
        Ok(sessions.keep_alive(session_id)?)
    }

    /// Closes the session `session_id` of `shard`, as Go's `CloseSession`: its key is
    /// deleted, which deletes its ephemeral records.
    ///
    /// # Errors
    ///
    /// Those of [`keep_alive`](Self::keep_alive) and [`propose_write`](Self::propose_write).
    pub async fn close_session(&self, shard: i64, session_id: i64) -> Result<(), ShardError> {
        let (sessions, quorum) = self.sessions(shard).await?;
        sessions.close_session(&quorum, session_id).await
    }

    /// The sessions of the term that `shard` leads, as Go's `currentSessionManager`: they
    /// refuse the calls once the term ends.
    async fn sessions(&self, shard: i64) -> Result<TermSessions<F, R>, ShardError> {
        let sessions =
            |leader: &Leader<F, R>| (Rc::clone(leader.sessions()), Rc::clone(leader.quorum()));
        self.leader(shard, sessions).await
    }
}
