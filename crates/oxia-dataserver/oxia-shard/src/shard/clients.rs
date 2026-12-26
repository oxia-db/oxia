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

//! The calls of the clients to the leader of a shard, which take what they need of what it
//! [publishes](super::Published).

use std::rc::Rc;

use oxia_db::{Gets, Keys, Records, SequenceUpdates};
use oxia_proto::io::oxia::proto::v1::{
    ListRequestView, RangeScanRequestView, ReadRequestView, WriteRequest, WriteResponse,
};
use roble::Fs;

use super::{Promise, ShardHandle};
use crate::error::ShardError;
use crate::leader::quorum::Proposal;
use crate::leader::session::Sessions;
use crate::leader::{ReplicaReader, Serving};
use crate::rpc::ReplicationRpc;
use crate::{Notifications, ShardReader, ShardWriter};

impl<F: Fs + 'static, R: ReplicationRpc + 'static> ShardHandle<F, R> {
    /// What `take` takes of what the leader of the shard serves its clients with.
    fn ask_leader<T>(&self, take: impl FnOnce(&Serving<F, R>) -> T) -> Result<T, ShardError> {
        self.check_open()?;
        self.published.ask_leader(take)
    }

    /// The replica of the shard, which leads. A read goes on with it while the shard changes.
    fn replica(&self) -> Result<Rc<ReplicaReader<F>>, ShardError> {
        self.ask_leader(|leader| Rc::clone(&leader.replica))
    }

    /// Runs `stream`, of a client, while the shard leads, and returns what it ends with, or none if
    /// the shard ends it first: as it follows another leader, which the client is to ask, or as it
    /// closes. It goes on across the terms that the shard leads, as Go's calls that monitor the
    /// context of the leader.
    ///
    /// Nothing runs the stream of a client that stops reading it, not even to end it. So it must
    /// hold no cursor of a read: the shard would wait for it to close its database.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`] and [`ShardError::Closed`], if the shard doesn't lead as it comes.
    pub async fn while_leading<T>(
        &self,
        stream: impl Future<Output = T>,
    ) -> Result<Option<T>, ShardError> {
        let streams = self.ask_leader(|leader| leader.quorum.env().streams())?;
        Ok(streams.run_until_cancelled(stream).await)
    }

    /// Creates a session of the client `identity`, as Go's `CreateSession`, and returns its
    /// id. Its key, which holds its metadata, is written in the entry whose offset is its id,
    /// and it expires unless it gets a keep-alive within `timeout_ms`.
    ///
    /// The leader goes on with it without the caller, who may go away: the session is there all
    /// the same, until it expires.
    ///
    /// # Errors
    ///
    /// - [`ShardError::InvalidSessionTimeout`]: the timeout is out of bounds.
    /// - Those of [`write`](ShardWriter::write).
    pub async fn create_session(
        &self,
        timeout_ms: u32,
        identity: &[u8],
    ) -> Result<i64, ShardError> {
        let sessions = self.sessions()?;
        sessions.create_session(timeout_ms, identity).await
    }

    /// Keeps the session `session_id` alive, as Go's `KeepAlive`.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotLeader`]: the shard doesn't lead.
    /// - [`ShardError::Closed`]: the shard is closed.
    /// - [`ShardError::SessionNotFound`]: the session isn't live.
    pub async fn keep_alive(&self, session_id: i64) -> Result<(), ShardError> {
        self.sessions()?.keep_alive(session_id)
    }

    /// Closes the session `session_id`, as Go's `CloseSession`: its key is deleted, which
    /// deletes its ephemeral records. The leader goes on with it without the caller.
    ///
    /// # Errors
    ///
    /// Those of [`keep_alive`](Self::keep_alive) and [`write`](ShardWriter::write).
    pub async fn close_session(&self, session_id: i64) -> Result<(), ShardError> {
        self.sessions()?.close_session(session_id).await
    }

    /// The sessions of the term that the shard leads, as Go's `currentSessionManager`: they
    /// refuse the calls once the term ends.
    fn sessions(&self) -> Result<Rc<Sessions>, ShardError> {
        self.ask_leader(|leader| Rc::clone(&leader.sessions))
    }
}

/// The writes of the clients go to the quorum of the leader.
impl<F: Fs + 'static, R: ReplicationRpc + 'static> ShardWriter for ShardHandle<F, R> {
    type Request = WriteRequest;
    type Response = WriteResponse;

    async fn write(&self, request: WriteRequest) -> Result<Promise<WriteResponse>, ShardError> {
        let quorum = self.ask_leader(|leader| Rc::clone(&leader.quorum))?;
        let written = quorum.write(Proposal::Write(request)).await?;
        Ok(written.response())
    }
}

/// The reads of the clients go to the replica of the leader.
impl<F: Fs + 'static, R: ReplicationRpc + 'static> ShardReader for ShardHandle<F, R> {
    type Fs = F;

    async fn read<'request>(
        &self,
        request: &'request ReadRequestView<'request>,
    ) -> Result<Gets<'request, F>, ShardError> {
        self.replica()?.read(request).await
    }

    async fn list(&self, request: &ListRequestView<'_>) -> Result<Keys<F>, ShardError> {
        self.replica()?.list(request).await
    }

    async fn range_scan(
        &self,
        request: &RangeScanRequestView<'_>,
    ) -> Result<Records<F>, ShardError> {
        self.replica()?.range_scan(request).await
    }

    async fn sequence_updates(&self, key: &[u8]) -> Result<SequenceUpdates, ShardError> {
        self.replica()?.sequence_updates(key).await
    }

    async fn notifications(&self, after: Option<i64>) -> Result<Notifications<F>, ShardError> {
        self.replica()?.notifications(after).await
    }
}
