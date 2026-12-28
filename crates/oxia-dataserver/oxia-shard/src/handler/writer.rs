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

use std::collections::VecDeque;
use std::rc::Rc;

use futures_util::future::OptionFuture;
use futures_util::{Stream, StreamExt, TryStreamExt, stream};
use oxia_proto::io::oxia::proto::v1::{WriteRequest, WriteResponse};
use roble::Fs;

use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::state::leader::quorum::{Proposal, ProposalWriter};
use crate::{Promise, Role, Shard, ShardWriter};

/// The writes of a stream that the shard has taken, and whose responses the stream hasn't given.
pub const MAX_WRITE_STREAM_PENDING_WRITES: usize = 1024;

/// The writes of the clients go to the quorum of the leader.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardWriter for Shard<F, R> {
    async fn write(&self, request: WriteRequest) -> Result<Promise<WriteResponse>, ShardError> {
        let quorum = Rc::clone(&self.writer()?.quorum);
        let written = quorum.write(Proposal::Write(request)).await?;
        Ok(written.response())
    }

    fn write_stream<E: From<ShardError>>(
        &self,
        requests: impl Stream<Item = Result<WriteRequest, E>>,
    ) -> impl Stream<Item = Result<WriteResponse, E>> {
        // The write that waits for room in the log stays in it, and the next request waits for that one
        let taken = requests.and_then(async |request| Ok(self.write(request).await?));
        let started = async move {
            let term = self.leader()?.quorum.ctx().clone();
            // One future for the whole stream: each takes a lock
            let ended = Box::pin(term.clone().cancelled_owned());
            let state = (Box::pin(taken.fuse()), VecDeque::new(), ended, term);
            Ok(stream::try_unfold(
                state,
                async |(mut taken, mut promises, mut ended, term)| {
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
                                // It isn't in the log. Those before it are answered first
                                Err(_) if term.is_cancelled() => {}
                                promise => promises.extend(promise?),
                            },
                        }
                    }
                },
            ))
        };
        stream::once(started).try_flatten()
    }
}

#[cfg(test)]
#[path = "../test/handler/writer.rs"]
mod tests;
