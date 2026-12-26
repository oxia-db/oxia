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

//! The handlers of the calls of the clients to a shard, those of `OxiaClient` on the public port,
//! from `public_rpc_server.go`: the reads, and the writes that are single calls.
//!
//! A handler decodes the request, runs it on the leader of its shard, and encodes the answer:
//! its error is the status that the call ends with. The shard goes on with what the client asked
//! for, even once it is gone (see [`stream`](super::stream)).

use std::rc::Rc;

use buffa::types::bytes_encoded_len;
use buffa::{Message, MessageView};
use bytes::Bytes;
use grpc_compio::Status;
use oxia_error::{Code, LeaderHint, ProtocolError};
use oxia_proto::io::oxia::proto::v1::{
    ListRequestView, ListResponse, RangeScanRequestView, RangeScanResponse, ReadRequestView,
    ReadResponse, WriteRequest,
};
use oxia_shard::error::ShardError;
use oxia_shard::{Role, Shard, ShardDirector, ShardReader, ShardWriter};

use super::stream::{Batches, TaskReplies};
use crate::error::decode_error;
use crate::slot::ShardAssignmentsDispatcher;

/// How many records, or how many bytes, fill a message of a read.
const MAX_TOTAL_SCAN_BATCH_COUNT: usize = 1000;
const MAX_TOTAL_LIST_KEY_SIZE: usize = 2 << (10 * 2);
const MAX_TOTAL_READ_VALUE_SIZE: usize = 2 << (10 * 2);

/// The handlers of the calls, which outlive them.
#[derive(Debug)]
struct Handlers<D: ShardDirector + 'static> {
    director: Rc<D>,
    /// They name the leaders of the shards that the slot doesn't lead.
    assignments: Rc<ShardAssignmentsDispatcher>,
}

impl<D: ShardDirector + 'static> Handlers<D> {
    /// The shard `id`, which leads.
    fn leader(&self, id: i64) -> Result<Rc<D::Shard>, ShardError> {
        self.director.get(id, Some(Role::Leader))
    }

    async fn write(&self, message: &[u8]) -> Result<Bytes, Status> {
        let request = decode_write(message)?;
        let shard = require_shard(request.shard)?;
        let failed = |error| self.complain("Failed to perform write operation", shard, error);
        let leader = self.leader(shard).map_err(failed)?;
        let written = leader.write(request).await.map_err(failed)?;
        Ok(written.await.map_err(failed)?.encode_to_bytes())
    }

    async fn read(&self, message: &[u8], replies: &TaskReplies) -> Result<(), Status> {
        let request = ReadRequestView::decode_view(message).map_err(decode_error)?;
        let shard = require_shard(request.shard)?;
        let read: Result<(), ShardError> = async {
            let leader = self.leader(shard)?;
            let mut gets = leader.read(&request).await?;
            let rest = ReadResponse::default();
            let mut batches = Batches::new(replies, rest, MAX_TOTAL_READ_VALUE_SIZE);
            while let Some(response) = gets.next().await? {
                let value = response.value.as_deref().unwrap_or_default();
                batches.push(response, bytes_encoded_len(value)).await;
            }
            batches.finish().await;
            Ok(())
        }
        .await;
        read.map_err(|error| self.complain("Failed to perform read operation", shard, error))
    }

    async fn list(&self, message: &[u8], replies: &TaskReplies) -> Result<(), Status> {
        let request = ListRequestView::decode_view(message).map_err(decode_error)?;
        let shard = require_shard(request.shard)?;
        let listed: Result<(), ShardError> = async {
            let leader = self.leader(shard)?;
            let mut keys = leader.list(&request).await?;
            // The responses say whether they include the end that the request asks for
            let rest = ListResponse {
                end_inclusive: keys.is_end_inclusive(),
                ..ListResponse::default()
            };
            let mut batches = Batches::new(replies, rest, MAX_TOTAL_LIST_KEY_SIZE);
            while let Some(key) = keys.next().await? {
                batches.push_bytes(key, bytes_encoded_len(key)).await;
            }
            batches.finish().await;
            Ok(())
        }
        .await;
        listed.map_err(|error| self.complain("Failed to perform list operation", shard, error))
    }

    async fn range_scan(&self, message: &[u8], replies: &TaskReplies) -> Result<(), Status> {
        let request = RangeScanRequestView::decode_view(message).map_err(decode_error)?;
        let shard = require_shard(request.shard)?;
        let scanned: Result<(), ShardError> = async {
            let leader = self.leader(shard)?;
            let mut records = leader.range_scan(&request).await?;
            let rest = RangeScanResponse {
                end_inclusive: records.is_end_inclusive(),
                ..RangeScanResponse::default()
            };
            let batches = Batches::new(replies, rest, MAX_TOTAL_READ_VALUE_SIZE);
            let mut batches = batches.max_results(MAX_TOTAL_SCAN_BATCH_COUNT);
            while let Some(record) = records.next().await? {
                let bytes = record.value.as_ref().map_or(0, Vec::len);
                batches.push(record, bytes).await;
            }
            batches.finish().await;
            Ok(())
        }
        .await;
        scanned
            .map_err(|error| self.complain("Failed to perform range scan operation", shard, error))
    }

    /// The status of `error`, of a call to `shard` that failed as `message` says, which is
    /// logged. The clients of a shard that another member leads get the leader that the
    /// assignments name: not those of one that has no leader yet, or whose writes are frozen
    /// for a split, as they wait for the next assignments.
    fn complain(&self, message: &str, shard: i64, error: ShardError) -> Status {
        if let ShardError::NotLeader { role } = &error
            && matches!(role, Role::NotMember | Role::Follower)
        {
            let leader = self.assignments.leader(shard).unwrap_or_default();
            let leader = &String::from_utf8_lossy(&leader);
            let error = ProtocolError::NodeIsNotLeader;
            return error.status(error.to_string(), Some(LeaderHint { shard, leader }));
        }
        complain(message, error)
    }
}

/// The shard of a call that must name it.
fn require_shard(shard: Option<i64>) -> Result<i64, Status> {
    shard.ok_or_else(|| Status::invalid_argument("shard id is required"))
}

fn decode_write(mut message: &[u8]) -> Result<WriteRequest, Status> {
    let request = WriteRequest::decode(&mut message).map_err(decode_error)?;
    match request.validate_keys() {
        Ok(()) => Ok(request),
        Err(error) => Err(Status::invalid_argument(format!("oxia: {error}"))),
    }
}

/// The status of `error`, which is logged, as Go's `complain`: not at all for a call that its
/// client cancelled, and at debug level for the failures that redirect the client to another
/// node.
fn complain(message: &str, error: impl Into<Status>) -> Status {
    let status = error.into();
    match ProtocolError::from_status(&status) {
        _ if status.code() == Code::Cancelled => {}
        Some(ProtocolError::NodeIsNotLeader | ProtocolError::ResourceUnavailable) => {
            tracing::debug!(error = %status.message(), "{message}");
        }
        _ => tracing::warn!(error = %status.message(), "{message}"),
    }
    status
}

#[cfg(test)]
#[path = "../test/service/client/mod.rs"]
mod tests;
