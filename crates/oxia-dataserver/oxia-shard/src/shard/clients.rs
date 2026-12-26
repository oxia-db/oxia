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

use oxia_proto::io::oxia::proto::v1::{WriteRequest, WriteResponse};
use roble::Fs;

use super::{Promise, Shard};
use crate::ShardWriter;
use crate::error::ShardError;
use crate::leader::quorum::{Proposal, Quorum};
use crate::leader::session::Sessions;
use crate::leader::{Reader, Serving};
use crate::rpc::ReplicationRpc;

/// The sessions of a term, and the quorum that they write to.
type TermSessions<F, R> = (Rc<Sessions>, Rc<Quorum<F, R>>);

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Shard<F, R> {
    /// What `take` takes of what the leader of the shard serves its clients with.
    fn ask_leader<T>(&self, take: impl FnOnce(&Serving<F, R>) -> T) -> Result<T, ShardError> {
        self.check_open()?;
        self.published.ask_leader(take)
    }

    /// The database of the shard, which leads, for the reads of a client.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotLeader`]: the shard doesn't lead.
    /// - [`ShardError::Closed`]: the shard is closed.
    pub async fn reader(&self) -> Result<Reader<F>, ShardError> {
        self.ask_leader(Reader::new)
    }

    /// Writes `request`, as Go's `Write`. It returns once the shard took the write, in the order
    /// of the calls: it waits for nothing but room to take it, never for the disk or for another
    /// write. The promise is its answer, once it is applied.
    ///
    /// # Errors
    ///
    /// Those of [`reader`](Self::reader), and [`ShardError::EntryTooLarge`]: the write
    /// doesn't fit in a segment of the log. Then, with the promise:
    ///
    /// - [`ShardError::WriteRejected`]: the write was rejected, and applied with no effect.
    /// - [`ShardError::NotApplied`]: the term ended before it was applied, as it or an
    ///   entry before it kept failing to apply: the next leader applies it.
    /// - [`ShardError::Rewound`]: an append before it failed, and the log dropped it.
    /// - Those of the log.
    pub async fn write(&self, request: WriteRequest) -> Result<Promise<WriteResponse>, ShardError> {
        let quorum = self.ask_leader(|leader| Rc::clone(&leader.quorum))?;
        let written = quorum.write(Proposal::Write(request)).await?;
        Ok(written.response())
    }

    /// Creates a session of the client `identity`, as Go's `CreateSession`, and returns its
    /// id. Its key, which holds its metadata, is written in the entry whose offset is its id,
    /// and it expires unless it gets a keep-alive within `timeout_ms`.
    ///
    /// # Errors
    ///
    /// - [`ShardError::InvalidSessionTimeout`]: the timeout is out of bounds.
    /// - Those of [`write`](Self::write).
    pub async fn create_session(
        &self,
        timeout_ms: u32,
        identity: &[u8],
    ) -> Result<i64, ShardError> {
        let (sessions, quorum) = self.sessions()?;
        sessions.create_session(&quorum, timeout_ms, identity).await
    }

    /// Keeps the session `session_id` alive, as Go's `KeepAlive`.
    ///
    /// # Errors
    ///
    /// Those of [`reader`](Self::reader), and [`ShardError::SessionNotFound`]: the session
    /// isn't live.
    pub async fn keep_alive(&self, session_id: i64) -> Result<(), ShardError> {
        let (sessions, _) = self.sessions()?;
        sessions.keep_alive(session_id)
    }

    /// Closes the session `session_id`, as Go's `CloseSession`: its key is deleted, which
    /// deletes its ephemeral records.
    ///
    /// # Errors
    ///
    /// Those of [`keep_alive`](Self::keep_alive) and [`write`](Self::write).
    pub async fn close_session(&self, session_id: i64) -> Result<(), ShardError> {
        let (sessions, quorum) = self.sessions()?;
        sessions.close_session(&quorum, session_id).await
    }

    /// The sessions of the term that the shard leads, as Go's `currentSessionManager`: they
    /// refuse the calls once the term ends.
    fn sessions(&self) -> Result<TermSessions<F, R>, ShardError> {
        self.ask_leader(|leader| (Rc::clone(&leader.sessions), Rc::clone(&leader.quorum)))
    }
}
