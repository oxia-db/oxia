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

use oxia_proto::io::oxia::proto::v1::{
    ListRequestView, RangeScanRequestView, ReadRequestView, WriteRequest, WriteResponse,
};
use roble::Fs;
use tokio::sync::mpsc;

use crate::error::ShardError;
use crate::provider::ReplicationProvider;
use crate::state::leader::Serving;
use crate::state::leader::quorum::{Proposal, ProposalWriter};
use crate::{
    Gets, Keys, LocalShard, Notifications, Promise, Records, Role, SequenceUpdates, ShardReader,
    ShardSession, ShardWriter,
};

/// The writes of a stream that wait for the client to take their responses.
pub const MAX_WRITE_STREAM_PENDING_WRITES: usize = 1024;

impl<F: Fs + 'static, R: ReplicationProvider + 'static> LocalShard<F, R> {
    /// What the leader of the shard serves its clients with. A read goes on with it while the shard
    /// changes, and may hold it while it waits for the disk: the files close after the read. What
    /// waits for anything else takes the part that it needs first, as the files would wait for it too.
    ///
    /// # Errors
    ///
    /// - [`ShardError::Closed`]: the shard is closed, or closes.
    /// - [`ShardError::NotLeader`]: the shard doesn't lead.
    pub(crate) fn leader(&self) -> Result<Rc<Serving<F, R>>, ShardError> {
        if self.tasks.is_closing() {
            return Err(ShardError::Closed);
        }
        self.fields.published.leader()
    }

    /// The [leader](Self::leader), for a call that writes. A client whose writes are frozen hears so
    /// at once: the answer of the quorum would come after those to its writes before it, which may
    /// wait for a majority until the term ends.
    ///
    /// # Errors
    ///
    /// Those of [`leader`](Self::leader), also while the writes are frozen.
    fn writer(&self) -> Result<Rc<Serving<F, R>>, ShardError> {
        let leader = self.leader()?;
        if leader.is_frozen.get() {
            return Err(ShardError::NotLeader { role: Role::Leader });
        }
        Ok(leader)
    }
}

/// The writes of the clients go to the quorum of the leader.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardWriter for LocalShard<F, R> {
    async fn write(&self, request: WriteRequest) -> Result<Promise<WriteResponse>, ShardError> {
        let quorum = Rc::clone(&self.writer()?.quorum);
        let written = quorum.write(Proposal::Write(request)).await?;
        Ok(written.response())
    }

    async fn write_stream<E: From<ShardError>>(
        &self,
        next: impl AsyncFnMut() -> Result<Option<WriteRequest>, E>,
        answer: impl AsyncFnMut(WriteResponse) -> Result<(), E>,
    ) -> Result<(), E> {
        let streams = Rc::clone(self.leader()?.replica.streams());
        let writing = write_stream(self, next, answer);
        let ended = streams.run_until_cancelled(writing).await;
        let role = Role::Leader;
        ended.unwrap_or_else(|| Err(ShardError::NotLeader { role }.into()))
    }
}

/// The reads of the clients go to the replica of the leader.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardReader for LocalShard<F, R> {
    type Fs = F;

    async fn read<'request>(
        &self,
        request: &'request ReadRequestView<'request>,
    ) -> Result<Gets<'request, F>, ShardError> {
        self.leader()?.replica.read(request).await
    }

    async fn list(&self, request: &ListRequestView<'_>) -> Result<Keys<F>, ShardError> {
        self.leader()?.replica.list(request).await
    }

    async fn range_scan(
        &self,
        request: &RangeScanRequestView<'_>,
    ) -> Result<Records<F>, ShardError> {
        self.leader()?.replica.range_scan(request).await
    }

    async fn sequence_updates(&self, key: &[u8]) -> Result<SequenceUpdates, ShardError> {
        self.leader()?.replica.sequence_updates(key).await
    }

    async fn notifications(&self, after: Option<i64>) -> Result<Notifications<F>, ShardError> {
        self.leader()?.replica.notifications(after).await
    }
}

/// The sessions of the clients are those of the term that the shard leads.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardSession for LocalShard<F, R> {
    async fn create_session(&self, timeout_ms: u32, identity: &[u8]) -> Result<i64, ShardError> {
        let sessions = Rc::clone(&self.writer()?.sessions);
        sessions.create_session(timeout_ms, identity).await
    }

    async fn keep_alive(&self, session_id: i64) -> Result<(), ShardError> {
        self.leader()?.sessions.keep_alive(session_id)
    }

    async fn close_session(&self, session_id: i64) -> Result<(), ShardError> {
        let sessions = Rc::clone(&self.writer()?.sessions);
        sessions.close_session(session_id).await
    }
}

/// Has `shard` take the requests that `next` gives, and `answer` its responses, in their order: see
/// [`ShardWriter::write_stream`].
async fn write_stream<E: From<ShardError>>(
    shard: &impl ShardWriter,
    mut next: impl AsyncFnMut() -> Result<Option<WriteRequest>, E>,
    mut answer: impl AsyncFnMut(WriteResponse) -> Result<(), E>,
) -> Result<(), E> {
    // The writes that the shard took, in their order
    let (slots, mut written) =
        mpsc::channel::<Promise<WriteResponse>>(MAX_WRITE_STREAM_PENDING_WRITES);
    let receiving = async move {
        loop {
            // As Go's, which takes a slot for a response before it writes
            let slot = slots.reserve().await;
            let slot = slot.expect("the responses are sent while the requests are received");
            let Some(request) = next().await? else {
                break;
            };
            slot.send(shard.write(request).await?);
        }
        // The stream ends with the last response
        drop(slots);
        Ok::<(), E>(())
    };
    let sending = async {
        while let Some(response) = written.recv().await {
            answer(response.await?).await?;
        }
        Ok(())
    };
    tokio::select! {
        biased;
        Err(error) = receiving => Err(error),
        sent = sending => sent,
    }
}

#[cfg(test)]
#[path = "../test/handler/client.rs"]
mod tests;
