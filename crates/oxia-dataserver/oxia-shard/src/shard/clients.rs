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

use super::{Promise, ShardHandle};
use crate::ShardWriter;
use crate::error::ShardError;
use crate::leader::Serving;
use crate::leader::quorum::Proposal;
use crate::rpc::ReplicationRpc;

impl<F: Fs + 'static, R: ReplicationRpc + 'static> ShardHandle<F, R> {
    /// What `take` takes of what the leader of the shard serves its clients with.
    fn ask_leader<T>(&self, take: impl FnOnce(&Serving<F, R>) -> T) -> Result<T, ShardError> {
        self.check_open()?;
        self.published.ask_leader(take)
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
