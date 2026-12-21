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

use std::fmt::Display;

use serde::{Deserialize, Serialize};

#[cfg(test)]
#[path = "../../test/maelstrom/messages/msg_type.rs"]
mod tests;

/// The type of a message, its body's `type`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MsgType {
    /// Maelstrom's first message to a node.
    Init,
    /// The error that answers a request.
    Error,
    /// `lin-kv`'s write.
    Write,
    /// The answer to a write.
    WriteOk,
    /// `lin-kv`'s read.
    Read,
    /// The answer to a read.
    ReadOk,
    /// `lin-kv`'s compare and set.
    Cas,
    /// The answer to a compare and set.
    CasOk,
    /// `NewTerm`.
    #[serde(rename = "term-req")]
    NewTermRequest,
    /// The answer to `NewTerm`.
    #[serde(rename = "term-resp")]
    NewTermResponse,
    /// `Truncate`.
    #[serde(rename = "truncate-req")]
    TruncateRequest,
    /// The answer to `Truncate`.
    #[serde(rename = "truncate-resp")]
    TruncateResponse,
    /// `BecomeLeader`.
    #[serde(rename = "leader-req")]
    BecomeLeaderRequest,
    /// The answer to `BecomeLeader`.
    #[serde(rename = "leader-resp")]
    BecomeLeaderResponse,
    /// An append of a `Replicate` stream.
    #[serde(rename = "add-entry")]
    Append,
    /// An acknowledgement of a `Replicate` stream.
    Ack,
    /// The end of a `Replicate` stream, which its other side tears down.
    #[serde(rename = "stream-error")]
    StreamError,
    /// `AddFollower`.
    #[serde(rename = "add-follower-req")]
    AddFollowerRequest,
    /// The answer to `AddFollower`.
    #[serde(rename = "add-follower-resp")]
    AddFollowerResponse,
    /// `GetStatus`.
    #[serde(rename = "get-status")]
    GetStatusRequest,
    /// `DeleteShard`.
    #[serde(rename = "delete-shard-req")]
    DeleteShardRequest,
    /// The answer to `DeleteShard`.
    #[serde(rename = "delete-shard-resp")]
    DeleteShardResponse,
    /// The answer to `GetStatus`.
    #[serde(rename = "status")]
    GetStatusResponse,
    /// A health check of the coordinator.
    #[serde(rename = "health")]
    HealthCheck,
    /// The answer to a health check: the process id of the data server.
    #[serde(rename = "health-ok")]
    HealthCheckOk,
    /// The shard assignments that the coordinator pushes to a data server.
    #[serde(rename = "shards")]
    ShardAssignmentsResponse,
    /// The acknowledgement of the shard assignments.
    #[serde(rename = "shards-ack")]
    ShardAssignmentsAck,
    /// A type that none of the others is, such as one of Maelstrom's other
    /// workloads.
    #[serde(untagged)]
    Other(String),
}

impl Default for MsgType {
    fn default() -> Self {
        MsgType::Other(String::new())
    }
}

impl Display for MsgType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = serde_json::to_string(self).map_err(|_| std::fmt::Error)?;
        f.write_str(name.trim_matches('"'))
    }
}

impl MsgType {
    /// Whether it is a call of Oxia that a data server answers.
    #[must_use]
    pub fn is_oxia_request(&self) -> bool {
        matches!(
            self,
            MsgType::NewTermRequest
                | MsgType::TruncateRequest
                | MsgType::BecomeLeaderRequest
                | MsgType::AddFollowerRequest
                | MsgType::HealthCheck
                | MsgType::GetStatusRequest
                | MsgType::DeleteShardRequest
        )
    }

    /// Whether it is the message of a stream.
    #[must_use]
    pub fn is_oxia_stream_request(&self) -> bool {
        matches!(
            self,
            MsgType::Append
                | MsgType::Ack
                | MsgType::StreamError
                | MsgType::ShardAssignmentsResponse
                | MsgType::ShardAssignmentsAck
        )
    }

    /// Whether it is the answer to a call of Oxia.
    #[must_use]
    pub fn is_oxia_response(&self) -> bool {
        matches!(
            self,
            MsgType::NewTermResponse
                | MsgType::TruncateResponse
                | MsgType::BecomeLeaderResponse
                | MsgType::AddFollowerResponse
                | MsgType::HealthCheckOk
                | MsgType::GetStatusResponse
                | MsgType::DeleteShardResponse
        )
    }
}
