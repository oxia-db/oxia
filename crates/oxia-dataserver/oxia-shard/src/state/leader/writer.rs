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
//! What the clients write to a leader: their writes, and their sessions.

use std::collections::VecDeque;

use futures_util::future::OptionFuture;
use futures_util::{Stream, StreamExt, TryStreamExt, stream};
use oxia_proto::io::oxia::proto::v1::{WriteRequest, WriteResponse};
use roble::Fs;

use super::Leader;
use super::quorum::{Promise, Proposal, ProposalWriter};
use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::{Role, ShardSession};

/// The writes of a stream that the shard has taken, and whose responses the stream hasn't given.
pub const MAX_WRITE_STREAM_PENDING_WRITES: usize = 1024;

/// The calls of [`ShardWriter`](crate::ShardWriter), which goes to the leader. A stream of writes has the
/// leader itself, which a trait with `&self` can't give it.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> Leader<F, R> {
    pub(crate) async fn write(
        &self,
        request: WriteRequest,
    ) -> Result<Promise<WriteResponse>, ShardError> {
        self.check_not_frozen()?;
        let written = self.inner.quorum.write(Proposal::Write(request)).await?;
        Ok(written.response())
    }

    pub(crate) fn write_stream<E: From<ShardError>, S>(
        self,
        requests: S,
    ) -> impl Stream<Item = Result<WriteResponse, E>> + use<F, R, E, S>
    where
        S: Stream<Item = Result<WriteRequest, E>>,
    {
        let term = self.inner.quorum.ctx().clone();
        // The write that waits for room in the log stays in it, and the next request waits for that one
        let taken = requests.and_then(move |request| {
            let leader = self.clone();
            async move { Ok(leader.write(request).await?) }
        });
        // One future for the whole stream: each takes a lock
        let ended = Box::pin(term.clone().cancelled_owned());
        let state = (Box::pin(taken.fuse()), VecDeque::new(), ended, term);
        stream::try_unfold(state, async |(mut taken, mut promises, mut ended, term)| {
            let not_leader = || {
                let role = Role::Leader;
                ShardError::NotLeader { role }.into()
            };
            loop {
                let has_room = promises.len() < MAX_WRITE_STREAM_PENDING_WRITES;
                let first: Option<&mut Promise<_>> = promises.front_mut();
                let is_waiting = first.is_some();
                if !is_waiting && taken.is_done() {
                    return Ok(None);
                }
                // A write that gives way to the other tasks as the term ends is in the log, but nobody hears of
                // it: its response is lost
                let takes = has_room && !taken.is_done() && !term.is_cancelled();
                tokio::select! {
                    biased;
                    // In the order of the writes, so only the first is waited for. They go
                    // before the writes: one that gives way to the other tasks would go on
                    // at once otherwise, while there are responses to give. And before the
                    // end of the term, which settles each: a client that doesn't hear of a
                    // write that is committed makes it again
                    Some(response) = OptionFuture::from(first) => {
                        promises.pop_front();
                        return match response {
                            Err(_) if term.is_cancelled() => Err(not_leader()),
                            response => {
                                Ok(Some((response?, (taken, promises, ended, term))))
                            }
                        };
                    }
                    () = &mut ended, if !is_waiting => return Err(not_leader()),
                    promise = taken.next(), if takes => match promise.transpose() {
                        // The quorum refused it. Those before it are answered first
                        Err(_) if term.is_cancelled() => {}
                        promise => promises.extend(promise?),
                    },
                }
            }
        })
    }

    /// A client whose writes are frozen hears so at once: the answer of the quorum would come after those to
    /// its writes before it, which may wait for a majority until the term ends.
    fn check_not_frozen(&self) -> Result<(), ShardError> {
        if self.inner.is_frozen.get() {
            let role = Role::Leader;
            return Err(ShardError::NotLeader { role });
        }
        Ok(())
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardSession for Leader<F, R> {
    async fn create_session(&self, timeout_ms: u32, identity: &[u8]) -> Result<i64, ShardError> {
        self.check_not_frozen()?;
        self.inner
            .sessions
            .create_session(timeout_ms, identity)
            .await
    }

    async fn keep_alive(&self, session_id: i64) -> Result<(), ShardError> {
        self.inner.sessions.keep_alive(session_id)
    }

    async fn close_session(&self, session_id: i64) -> Result<(), ShardError> {
        self.check_not_frozen()?;
        self.inner.sessions.close_session(session_id).await
    }
}

#[cfg(test)]
#[path = "../../test/state/leader/writer.rs"]
mod tests;
