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

use futures_util::{Stream, TryFutureExt, TryStreamExt, stream};
use oxia_async::CancellationToken;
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
        let written = requests
            .and_then(async |request| Ok(self.write(request).await?.map_err(E::from)))
            .try_buffered(MAX_WRITE_STREAM_PENDING_WRITES);
        let started = async move {
            let streams = CancellationToken::clone(self.leader()?.replica.streams());
            // One future for the whole stream: each takes a lock
            let ended = Box::pin(streams.cancelled_owned());
            Ok(stream::try_unfold(
                (Box::pin(written), ended),
                async |(mut written, mut ended)| {
                    let response = tokio::select! {
                        biased;
                        () = &mut ended => {
                            let role = Role::Leader;
                            Err(ShardError::NotLeader { role }.into())
                        }
                        response = written.try_next() => response,
                    };
                    Ok(response?.map(|response| (response, (written, ended))))
                },
            ))
        };
        stream::once(started).try_flatten()
    }
}

#[cfg(test)]
#[path = "../test/handler/writer.rs"]
mod tests;
