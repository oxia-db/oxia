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

//! The records of the sessions of a shard, which the quorum of its leader writes.

use std::pin::Pin;
use std::rc::Rc;

use oxia_ds_db::session_key;
use oxia_proto::io::oxia::proto::v1::{DeleteRequest, WriteRequest};
use oxia_proto::proto::SessionMetadata;

use crate::error::ShardError;
use crate::state::leader::quorum::Committed;
use crate::state::leader::quorum::{Proposal, ProposalWriter};

/// The records of the sessions, in the database of the shard. A write of them is over once it is
/// applied, or has failed. It never hangs: the quorum, and the worker that applies, say what became
/// of it as they end.
pub(super) struct Records {
    shard: i64,
    /// Has the quorum write a proposal. Its type is hidden, for whoever has the sessions.
    write: Box<dyn Fn(Proposal) -> Writing>,
}

type Writing = Pin<Box<dyn Future<Output = Result<Committed, ShardError>>>>;

impl Records {
    /// The records of the sessions of `shard`, which `quorum` writes.
    pub(super) fn new<W>(shard: i64, quorum: Rc<W>) -> Self
    where
        W: ProposalWriter + 'static,
    {
        let write = move |proposal| -> Writing {
            let quorum = Rc::clone(&quorum);
            Box::pin(async move { quorum.write(proposal).await?.await })
        };
        Records {
            shard,
            write: Box::new(write),
        }
    }

    /// Writes the record of a new session of the client `identity`, and returns the id of the
    /// session: the offset of the entry.
    pub(super) async fn create(&self, timeout_ms: u32, identity: &[u8]) -> Result<i64, ShardError> {
        let metadata = SessionMetadata {
            timeout_ms,
            identity: identity.to_vec(),
            ..SessionMetadata::default()
        };
        let committed = (self.write)(Proposal::CreateSession(metadata)).await?;
        Ok(committed.offset)
    }

    /// Deletes the records of the sessions `ids` in one write, as Go's `deleteSessions`, and with
    /// them their ephemeral records. One that is already deleted is deleted again: the expiry and
    /// the close of a session can both do it.
    pub(super) async fn delete(&self, ids: &[i64]) -> Result<(), ShardError> {
        let deletes = ids.iter().map(|&id| {
            let mut key = Vec::new();
            session_key(id, &mut key);
            DeleteRequest {
                key,
                ..DeleteRequest::default()
            }
        });
        let request = WriteRequest {
            shard: Some(self.shard),
            deletes: deletes.collect(),
            ..WriteRequest::default()
        };
        (self.write)(Proposal::Write(request)).await.map(drop)
    }
}

#[cfg(test)]
#[path = "../../../test/state/leader/session/records.rs"]
mod tests;
