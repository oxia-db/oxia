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

//! The calls of the clients to a shard, which only its leader serves. They take what they need of
//! what it [publishes](crate::published::Published).

use std::rc::Rc;

use oxia_db::{Gets, Keys, Records};
use oxia_proto::io::oxia::proto::v1::{
    ListRequestView, RangeScanRequestView, ReadRequestView, WriteRequest, WriteResponse,
};
use roble::Fs;

use crate::error::ShardError;
use crate::leader::quorum::{Proposal, ProposalWriter};
use crate::leader::session::Sessions;
use crate::leader::{ReplicaReader, Serving};
use crate::provider::ReplicationProvider;
use crate::{Notifications, Role, SequenceUpdates};
use crate::{Promise, ShardHandle, write_stream};

/// The writes of the clients of a shard, which its leader takes in the order in which they come.
pub trait ShardWriter {
    /// Takes `request`, after those of the calls before it, and promises its answer. It waits for
    /// nothing but room to take it: never for the disk, nor for another write.
    ///
    /// # Errors
    ///
    /// Why it doesn't take it. What fails later comes with the promise.
    ///
    /// - [`ShardError::NotLeader`]: it doesn't lead, or its writes are frozen, for a split.
    /// - [`ShardError::Closed`]: the shard is closed.
    /// - [`ShardError::EntryTooLarge`]: the write doesn't fit in a segment of the log.
    async fn write(&self, request: WriteRequest) -> Result<Promise<WriteResponse>, ShardError>;

    /// Writes the requests of a stream, which `next` gives until there is none, and has `answer` take
    /// the response to each, in their order. It writes on while `answer` waits for the client, up to
    /// [`MAX_WRITE_STREAM_PENDING_WRITES`](crate::MAX_WRITE_STREAM_PENDING_WRITES) writes without
    /// their answer: a client that doesn't take the responses has to stop sending.
    ///
    /// It ends after the last response. The shard ends it, wherever it waits, as it follows another
    /// leader, or closes, but not as it leads again in a later term. Dropping it ends it too: the
    /// shard goes on with the writes that it took.
    ///
    /// # Errors
    ///
    /// The first of `next`, of `answer`, and of the writes, as [`write`](Self::write) and its promise
    /// give them. [`ShardError::NotLeader`] if the shard ends it.
    async fn write_stream<E: From<ShardError>>(
        &self,
        next: impl AsyncFnMut() -> Result<Option<WriteRequest>, E>,
        answer: impl AsyncFnMut(WriteResponse) -> Result<(), E>,
    ) -> Result<(), E>;
}

/// What the clients of a shard read it with: the replica of its leader, and the shard itself, which
/// passes their reads on to it.
///
/// A read, by [`read`](Self::read), [`list`](Self::list) or [`range_scan`](Self::range_scan), is a
/// cursor, which reads on as its results are taken. It borrows nothing of the shard, and goes on
/// while that changes its role. It ends with its last result, or as it is dropped, wherever it is.
/// The shard ends it too, with [`DbError::Closed`](oxia_db::DbError::Closed), if it lasts a few
/// seconds after the shard has to close its database, whether its client takes the results or not:
/// for a snapshot, for another sorting of the keys, with the shard or with its server.
///
/// [`sequence_updates`](Self::sequence_updates) and [`notifications`](Self::notifications) go on
/// across the terms that the shard leads. They end at once as it follows another leader, which the
/// client is to ask, or as it closes.
///
/// The shard refuses every read with [`ShardError::NotLeader`] if it doesn't lead, and with
/// [`ShardError::Closed`] once it is closed.
pub trait ShardReader {
    /// The file system of the database.
    type Fs: Fs + 'static;

    /// The records of the gets of `request`, in their order, as Go's `Read`.
    ///
    /// # Errors
    ///
    /// If the shard refuses it.
    async fn read<'request>(
        &self,
        request: &'request ReadRequestView<'request>,
    ) -> Result<Gets<'request, Self::Fs>, ShardError>;

    /// The keys in the range of `request`, as Go's `List`, through the index that it names, if any:
    /// those of the records as they are when it starts. The cursor
    /// [says](Keys::is_end_inclusive) whether the end that the request asks to include is one.
    ///
    /// # Errors
    ///
    /// If the shard refuses it, and those of the database.
    async fn list(&self, request: &ListRequestView<'_>) -> Result<Keys<Self::Fs>, ShardError>;

    /// The records in the range of `request`, as Go's `RangeScan`, and as [`list`](Self::list)
    /// gives their keys.
    ///
    /// # Errors
    ///
    /// If the shard refuses it, and those of the database.
    async fn range_scan(
        &self,
        request: &RangeScanRequestView<'_>,
    ) -> Result<Records<Self::Fs>, ShardError>;

    /// The last key of the sequence `key`, as Go's `GetSequenceUpdates`: first the one that the
    /// database holds, if any, then the key of every write that commits one, of those that came
    /// meanwhile only the last.
    ///
    /// # Errors
    ///
    /// If the shard refuses it, and those of the read of the last key.
    async fn sequence_updates(&self, key: &[u8]) -> Result<SequenceUpdates, ShardError>;

    /// The notifications of the writes after the offset `after`, as Go's `GetNotifications`, but
    /// for those that the retention deleted already, or of the writes to come, without an offset.
    /// They keep the database open through a read only, not while they wait for the next write.
    ///
    /// # Errors
    ///
    /// If the shard refuses it, and [`ShardError::NotificationsNotEnabled`]: the term has none.
    async fn notifications(
        &self,
        after: Option<i64>,
    ) -> Result<Notifications<Self::Fs>, ShardError>;
}

/// The sessions of the clients of a shard, which its leader has: in any other role, it refuses them
/// with [`ShardError::NotLeader`].
pub trait ShardSession {
    /// Creates a session of the client `identity`, as Go's `CreateSession`, and returns its id. Its
    /// key, which holds its metadata, is written in the entry whose offset is its id, and it
    /// expires unless it gets a keep-alive within `timeout_ms`. The leader goes on with it without
    /// the caller: the session is there all the same, until it expires.
    ///
    /// # Errors
    ///
    /// - [`ShardError::InvalidSessionTimeout`]: the timeout is out of bounds.
    /// - Those of [`write`](ShardWriter::write).
    async fn create_session(&self, timeout_ms: u32, identity: &[u8]) -> Result<i64, ShardError>;

    /// Keeps the session `session_id` alive, as Go's `KeepAlive`.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`], and [`ShardError::SessionNotFound`]: the session isn't live.
    async fn keep_alive(&self, session_id: i64) -> Result<(), ShardError>;

    /// Closes the session `session_id`, as Go's `CloseSession`: its key is deleted, which deletes
    /// its ephemeral records. The leader goes on with it without the caller.
    ///
    /// # Errors
    ///
    /// Those of [`keep_alive`](Self::keep_alive) and [`write`](ShardWriter::write).
    async fn close_session(&self, session_id: i64) -> Result<(), ShardError>;
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardHandle<F, R> {
    /// What `take` takes of what the leader of the shard serves its clients with.
    pub(crate) fn ask_leader<T>(
        &self,
        take: impl FnOnce(&Serving<F, R>) -> T,
    ) -> Result<T, ShardError> {
        self.check_open()?;
        self.published.ask_leader(take)
    }

    /// As [`ask_leader`](Self::ask_leader), for a call that writes: a leader whose writes are frozen
    /// refuses it.
    pub(crate) fn ask_writer<T>(
        &self,
        take: impl FnOnce(&Serving<F, R>) -> T,
    ) -> Result<T, ShardError> {
        self.check_open()?;
        self.published.ask_writer(take)
    }

    /// The replica of the shard, which leads. A read goes on with it while the shard changes.
    fn replica(&self) -> Result<Rc<ReplicaReader<F>>, ShardError> {
        self.ask_leader(|leader| Rc::clone(&leader.replica))
    }

    /// The sessions of the term that the shard leads, as Go's `currentSessionManager`: they
    /// refuse the calls once the term ends.
    fn sessions(&self) -> Result<Rc<Sessions>, ShardError> {
        self.ask_leader(|leader| Rc::clone(&leader.sessions))
    }

    /// The [sessions](Self::sessions), for a call that writes.
    fn writable_sessions(&self) -> Result<Rc<Sessions>, ShardError> {
        self.ask_writer(|leader| Rc::clone(&leader.sessions))
    }
}

/// The writes of the clients go to the quorum of the leader.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardWriter for ShardHandle<F, R> {
    async fn write(&self, request: WriteRequest) -> Result<Promise<WriteResponse>, ShardError> {
        let quorum = self.ask_writer(|leader| Rc::clone(&leader.quorum))?;
        let written = quorum.write(Proposal::Write(request)).await?;
        Ok(written.response())
    }

    async fn write_stream<E: From<ShardError>>(
        &self,
        next: impl AsyncFnMut() -> Result<Option<WriteRequest>, E>,
        answer: impl AsyncFnMut(WriteResponse) -> Result<(), E>,
    ) -> Result<(), E> {
        let streams = self.ask_leader(|leader| Rc::clone(leader.replica.streams()))?;
        let writing = write_stream::run(self, next, answer);
        let ended = streams.run_until_cancelled(writing).await;
        let role = Role::Leader;
        ended.unwrap_or_else(|| Err(ShardError::NotLeader { role }.into()))
    }
}

/// The reads of the clients go to the replica of the leader.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardReader for ShardHandle<F, R> {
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

/// The sessions of the clients are those of the term that the shard leads.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardSession for ShardHandle<F, R> {
    async fn create_session(&self, timeout_ms: u32, identity: &[u8]) -> Result<i64, ShardError> {
        let sessions = self.writable_sessions()?;
        sessions.create_session(timeout_ms, identity).await
    }

    async fn keep_alive(&self, session_id: i64) -> Result<(), ShardError> {
        self.sessions()?.keep_alive(session_id)
    }

    async fn close_session(&self, session_id: i64) -> Result<(), ShardError> {
        let sessions = self.writable_sessions()?;
        sessions.close_session(session_id).await
    }
}
