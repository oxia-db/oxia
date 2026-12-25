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

//! The proposals of a leader, as `proposal.go` is in Go: the requests that it
//! appends to its log, and applies to its database once they are committed.

use buffa::{Message, MessageView};
use oxia_checksum::Checksum;
use oxia_proto::io::oxia::proto::v1::{WriteRequest, WriteRequestView, WriteResponse};
use oxia_proto::proto::__buffa::view::oneof::log_entry_value;
use oxia_proto::proto::{
    ControlRequest, ControlRequestView, LogEntryValue, LogEntryValueView, WriteRequests,
};
use oxia_proto::replication::LogEntryView;
use roble::Fs;

use crate::error::StateMachineError;
use oxia_db::{Db, DbError, UpdateCallback};

/// A request of a leader at an offset of its log, as Go's `Proposal`.
#[derive(Debug)]
pub enum Proposal<'a> {
    /// The writes of a client.
    Write(WriteProposal<'a>),
    /// A request of the leader itself.
    Control(ControlProposal<'a>),
}

/// A write of a client, as Go's `WriteProposal`.
#[derive(Debug)]
pub struct WriteProposal<'a> {
    offset: i64,
    timestamp: u64,
    request: WriteRequestView<'a>,
}

/// A request of the leader itself, like the record of a checksum, as Go's
/// `ControlProposal`.
#[derive(Debug)]
pub struct ControlProposal<'a> {
    offset: i64,
    timestamp: u64,
    request: ControlRequestView<'a>,
}

/// What the apply of a proposal returns, as Go's `ApplyResponse`: the
/// responses of the writes, and the checksum of the database that a control
/// request returns.
#[derive(Debug, Default)]
pub struct ApplyResponse {
    /// The responses of the writes, for the client.
    pub write_response: WriteResponse,
    /// The checksum of the database after a control request.
    pub checksum: Option<Checksum>,
}

impl<'a> Proposal<'a> {
    /// Rebuilds the proposal that a leader appended as `entry`, as Go's
    /// `NewProposalFromLogEntry`. Fails when the value of the entry doesn't
    /// decode, or holds no request, or other than one write request: a leader
    /// appends one per entry.
    pub fn from_log_entry(entry: &LogEntryView<'a>) -> Result<Self, StateMachineError> {
        let value =
            LogEntryValueView::decode_view(entry.value).map_err(StateMachineError::InvalidEntry)?;
        let (offset, timestamp) = (entry.offset, entry.timestamp);
        match value.value {
            Some(log_entry_value::Value::Requests(requests)) => {
                let count = requests.writes.len();
                match requests.writes.into_iter().next() {
                    Some(request) if count == 1 => Ok(Self::Write(WriteProposal {
                        offset,
                        timestamp,
                        request,
                    })),
                    _ => Err(StateMachineError::WriteRequestCount(count)),
                }
            }
            Some(log_entry_value::Value::ControlRequest(request)) => {
                Ok(Self::Control(ControlProposal {
                    offset,
                    timestamp,
                    request: *request,
                }))
            }
            None => Err(StateMachineError::UnknownEntryType),
        }
    }

    /// The offset of the proposal in the log.
    #[must_use]
    pub fn offset(&self) -> i64 {
        match self {
            Self::Write(proposal) => proposal.offset,
            Self::Control(proposal) => proposal.offset,
        }
    }

    /// When the leader proposed it, in milliseconds since the epoch.
    #[must_use]
    pub fn timestamp(&self) -> u64 {
        match self {
            Self::Write(proposal) => proposal.timestamp,
            Self::Control(proposal) => proposal.timestamp,
        }
    }

    /// Applies the proposal to `db`, with `callback`, as Go's `Apply`. Unlike
    /// a follower, which applies the entry all the same, a write that the
    /// database rejects fails with the rejection, for the client.
    pub async fn apply<F: Fs>(
        self,
        db: &Db<F>,
        callback: &mut impl UpdateCallback,
    ) -> Result<ApplyResponse, DbError> {
        let mut response = ApplyResponse::default();
        match self {
            Self::Write(proposal) => {
                db.process_write(
                    proposal.request,
                    proposal.offset,
                    proposal.timestamp,
                    callback,
                    &mut response.write_response,
                )
                .await?;
            }
            Self::Control(proposal) => {
                response.checksum = Some(
                    db.process_control_request(
                        proposal.request,
                        proposal.offset,
                        proposal.timestamp,
                        callback,
                    )
                    .await?,
                );
            }
        }
        Ok(response)
    }
}

/// The value of the entry of `request`, a write.
pub(crate) fn write_entry_value(request: WriteRequest) -> Vec<u8> {
    let writes = WriteRequests {
        writes: vec![request],
        ..WriteRequests::default()
    };
    LogEntryValue {
        value: writes.into(),
        ..LogEntryValue::default()
    }
    .encode_to_vec()
}

/// The value of the entry of `request`, of the leader itself.
pub(crate) fn control_entry_value(request: ControlRequest) -> Vec<u8> {
    LogEntryValue {
        value: request.into(),
        ..LogEntryValue::default()
    }
    .encode_to_vec()
}

#[cfg(test)]
#[path = "../test/sm/proposal.rs"]
mod tests;
