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

//! The writes of the clients of a shard: its [`ShardWriter`].

use std::rc::Rc;

use oxia_proto::io::oxia::proto::v1::{WriteRequest, WriteResponse};
use roble::Fs;
use tokio::sync::mpsc;

use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::state::leader::quorum::{Proposal, ProposalWriter};
use crate::{LocalShard, Promise, Role, ShardWriter};

/// The writes of a stream that wait for the client to take their responses.
pub const MAX_WRITE_STREAM_PENDING_WRITES: usize = 1024;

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
#[path = "../test/handler/writer.rs"]
mod tests;
