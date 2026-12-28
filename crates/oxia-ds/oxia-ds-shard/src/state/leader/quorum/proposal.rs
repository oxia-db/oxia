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

//! What a leader proposes to its quorum.

use buffa::Message;
use oxia_ds_db::session_key;
use oxia_proto::io::oxia::proto::v1::{PutRequest, WriteRequest};
use oxia_proto::proto::{ControlRequest, LogEntryValue, SessionMetadata, WriteRequests};

use crate::Promise;
use crate::error::ShardError;
use crate::state::leader::quorum::Committed;

/// What a leader proposes, as Go's `Proposal`: the value of an entry of its log. Every member
/// applies it once a majority holds the entry, which may never come: a proposal can fail.
#[derive(Debug)]
pub(crate) enum Proposal {
    /// A write of a client, or of the leader itself, such as the end of a session.
    Write(WriteRequest),
    /// A new session, whose id is the offset of its entry: the key of the session, which holds
    /// its metadata.
    CreateSession(SessionMetadata),
    /// A request of the leader itself: the features that its term enables, the record of the
    /// checksum, or a step of the deferred split filter.
    Control(ControlRequest),
    /// Nothing: the first entry of a leader whose log has entries of earlier terms, which
    /// commits them.
    NoOp,
}

/// What takes the proposals of a leader: the quorum of its term.
pub(crate) trait ProposalWriter {
    /// Takes `proposal`, after those that it took before the call, and promises what its apply does.
    /// It waits for nothing but room to take it, in its turn: never for the disk.
    ///
    /// Of two calls that wait at once, either can be taken first, as can one that comes while another
    /// was just given its room. Whoever needs an order waits for a call before it makes the next, as
    /// the stream of a client does; two callers have none between them.
    ///
    /// # Errors
    ///
    /// Why it doesn't take it. What fails later comes with the promise.
    async fn write(&self, proposal: Proposal) -> Result<Promise<Committed>, ShardError>;
}

/// The value of the entry of a [`Proposal::NoOp`]: a write request without any operation, which
/// only advances the commit offset, as Go's `NoOpValue`.
pub(in crate::state::leader) const NO_OP_VALUE: &[u8] = &[0x0a, 0x02, 0x0a, 0x00];

impl Proposal {
    /// The value of the entry of the proposal, which has no offset yet.
    pub(super) fn into_value(self) -> Value {
        Value::Encoded(match self {
            Proposal::Write(request) => encode_write(request),
            Proposal::CreateSession(metadata) => return Value::Session(metadata.encode_to_vec()),
            Proposal::Control(request) => {
                let value = LogEntryValue {
                    value: request.into(),
                    ..LogEntryValue::default()
                };
                value.encode_to_vec()
            }
            Proposal::NoOp => NO_OP_VALUE.to_vec(),
        })
    }
}

/// The value of an entry, before the log gives it its offset.
#[derive(Debug)]
pub(super) enum Value {
    /// The same at any offset.
    Encoded(Vec<u8>),
    /// That of a new session, whose id is the offset: the metadata of the session, encoded.
    Session(Vec<u8>),
}

impl Value {
    /// The value of the entry at `offset` of the log of `shard`.
    pub(super) fn at(self, shard: i64, offset: i64) -> Vec<u8> {
        match self {
            Value::Encoded(value) => value,
            Value::Session(metadata) => encode_write(create_session(shard, offset, metadata)),
        }
    }
}

/// The value of the entry of `request`.
fn encode_write(request: WriteRequest) -> Vec<u8> {
    let writes = WriteRequests {
        writes: vec![request],
        ..WriteRequests::default()
    };
    let value = LogEntryValue {
        value: writes.into(),
        ..LogEntryValue::default()
    };
    value.encode_to_vec()
}

/// The write that creates the session `session_id`, of the encoded `metadata`, on `shard`.
fn create_session(shard: i64, session_id: i64, metadata: Vec<u8>) -> WriteRequest {
    let mut key = Vec::new();
    session_key(session_id, &mut key);
    WriteRequest {
        shard: Some(shard),
        puts: vec![PutRequest {
            key,
            value: metadata,
            ..PutRequest::default()
        }],
        ..WriteRequest::default()
    }
}

#[cfg(test)]
#[path = "../../../test/state/leader/quorum/proposal.rs"]
mod tests;
