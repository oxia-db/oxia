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

//! The messages of the Maelstrom nodes, as Go's `messages.go`: those of
//! Maelstrom's `lin-kv` workload, and Oxia's calls between the nodes, which
//! carry their protobuf message in its JSON mapping, in the field `m`, as Go's
//! `protojson` writes it.

use std::fmt::Display;
use std::io;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Mutex, PoisonError};

use buffa_types::google::protobuf::Int64Value;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::proto::io::oxia::proto::v1::ShardAssignments;
use crate::proto::replication::{
    Ack, AddFollowerRequest, AddFollowerResponse, Append, BecomeLeaderRequest,
    BecomeLeaderResponse, DeleteShardRequest, DeleteShardResponse, GetStatusRequest,
    GetStatusResponse, NewTermRequest, NewTermResponse, TruncateRequest, TruncateResponse,
};

#[cfg(test)]
pub(crate) mod tests;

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

/// A message, from the node `src` to the node `dest`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Message<Body> {
    /// The id that Maelstrom gives the message.
    #[serde(default)]
    pub id: i64,
    /// The node that sends it.
    #[serde(default)]
    pub src: String,
    /// The node that it is for.
    #[serde(default)]
    pub dest: String,
    /// What it says.
    #[serde(default)]
    pub body: Body,
}

/// What the body of every message has.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct BaseMessageBody {
    /// The type of the message.
    #[serde(rename = "type", default)]
    pub msg_type: MsgType,
    /// The id that its sender gives it.
    #[serde(default)]
    pub msg_id: i64,
    /// The `msg_id` of the message that it answers.
    #[serde(default)]
    pub in_reply_to: Option<i64>,
}

/// The body of `init`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Init {
    /// The type and the ids.
    #[serde(flatten)]
    pub base: BaseMessageBody,
    /// The id of the node.
    #[serde(default)]
    pub node_id: String,
    /// The ids of every node, this one too.
    #[serde(default)]
    pub node_ids: Vec<String>,
}

/// The body of `read`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Read {
    /// The type and the ids.
    #[serde(flatten)]
    pub base: BaseMessageBody,
    /// The key to read.
    #[serde(default)]
    pub key: i64,
}

/// The body of `write`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Write {
    /// The type and the ids.
    #[serde(flatten)]
    pub base: BaseMessageBody,
    /// The key to write.
    #[serde(default)]
    pub key: i64,
    /// Its new value.
    #[serde(default)]
    pub value: i64,
}

/// The body of `cas`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Cas {
    /// The type and the ids.
    #[serde(flatten)]
    pub base: BaseMessageBody,
    /// The key to change.
    #[serde(default)]
    pub key: i64,
    /// The value that it must have.
    #[serde(default)]
    pub from: i64,
    /// Its new value.
    #[serde(default)]
    pub to: i64,
}

/// The body of a call of Oxia, or of its answer.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct OxiaMessage {
    /// The type and the ids.
    #[serde(flatten)]
    pub base: BaseMessageBody,
    /// The protobuf message, in its JSON mapping.
    #[serde(rename = "m", default)]
    pub oxia_msg: Value,
}

/// The body of a message of a stream of Oxia.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct OxiaStreamMessage {
    /// The type and the ids.
    #[serde(flatten)]
    pub base: BaseMessageBody,
    /// The protobuf message, in its JSON mapping.
    #[serde(rename = "m", default)]
    pub oxia_msg: Value,
    /// The stream, by the id that the node that opened it gave it.
    #[serde(default)]
    pub stream_id: i64,
    /// The position of an append in its stream, from 0, which Maelstrom may
    /// deliver out of order.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub seq: i64,
}

fn is_zero(seq: &i64) -> bool {
    *seq == 0
}

/// The body of an answer with nothing more to say than its type, such as
/// `init_ok`.
pub type EmptyResponse = BaseMessageBody;

/// The body of `read_ok`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ReadResponse {
    /// The type and the ids.
    #[serde(flatten)]
    pub base: BaseMessageBody,
    /// The value read.
    #[serde(default)]
    pub value: i64,
}

/// The body of `error`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ErrorResponse {
    /// The type and the ids.
    #[serde(flatten)]
    pub base: BaseMessageBody,
    /// Maelstrom's code of the error: 11 for a temporary one, 20 for a key
    /// that doesn't exist, 22 for a failed precondition, and 1000 for the
    /// others, as the Go node sends.
    #[serde(default)]
    pub code: i64,
    /// What went wrong.
    #[serde(default)]
    pub text: String,
}

/// A message read by [`parse_request`], with the body of its type.
#[derive(Debug, Clone, PartialEq)]
pub enum Parsed {
    /// `init`.
    Init(Message<Init>),
    /// `write`.
    Write(Message<Write>),
    /// `read`.
    Read(Message<Read>),
    /// `cas`.
    Cas(Message<Cas>),
    /// `read_ok`.
    ReadOk(Message<ReadResponse>),
    /// `error`.
    Error(Message<ErrorResponse>),
    /// A call of Oxia, or its answer.
    Oxia(Message<OxiaMessage>),
    /// The message of a stream of Oxia.
    OxiaStream(Message<OxiaStreamMessage>),
    /// Any other, such as `write_ok`, with only the base of its body.
    Base(Message<BaseMessageBody>),
}

/// The protobuf message that a message of Oxia carries.
#[derive(Debug, Clone, PartialEq)]
#[allow(missing_docs)]
pub enum OxiaProto {
    NewTermRequest(NewTermRequest),
    NewTermResponse(NewTermResponse),
    TruncateRequest(TruncateRequest),
    TruncateResponse(TruncateResponse),
    BecomeLeaderRequest(BecomeLeaderRequest),
    BecomeLeaderResponse(BecomeLeaderResponse),
    Append(Append),
    Ack(Ack),
    AddFollowerRequest(AddFollowerRequest),
    AddFollowerResponse(AddFollowerResponse),
    GetStatusRequest(GetStatusRequest),
    GetStatusResponse(GetStatusResponse),
    DeleteShardRequest(DeleteShardRequest),
    DeleteShardResponse(DeleteShardResponse),
    /// The process id of the data server that answers a health check.
    HealthCheckOk(Int64Value),
    ShardAssignments(ShardAssignments),
}

/// Reads the protobuf message of a message from its field `m`.
type ProtoParser = fn(&Value) -> Result<OxiaProto, serde_json::Error>;

impl OxiaProto {
    /// What reads the protobuf message that a message of `msg_type` carries,
    /// or None if it carries none, as Go's `protoMsgMapping`.
    fn parser(msg_type: &MsgType) -> Option<ProtoParser> {
        fn read<T: DeserializeOwned>(oxia_msg: &Value) -> Result<T, serde_json::Error> {
            T::deserialize(oxia_msg)
        }
        let parser: ProtoParser = match msg_type {
            MsgType::NewTermRequest => |m| read(m).map(OxiaProto::NewTermRequest),
            MsgType::NewTermResponse => |m| read(m).map(OxiaProto::NewTermResponse),
            MsgType::TruncateRequest => |m| read(m).map(OxiaProto::TruncateRequest),
            MsgType::TruncateResponse => |m| read(m).map(OxiaProto::TruncateResponse),
            MsgType::BecomeLeaderRequest => |m| read(m).map(OxiaProto::BecomeLeaderRequest),
            MsgType::BecomeLeaderResponse => |m| read(m).map(OxiaProto::BecomeLeaderResponse),
            MsgType::Append => |m| read(m).map(OxiaProto::Append),
            MsgType::Ack => |m| read(m).map(OxiaProto::Ack),
            MsgType::AddFollowerRequest => |m| read(m).map(OxiaProto::AddFollowerRequest),
            MsgType::AddFollowerResponse => |m| read(m).map(OxiaProto::AddFollowerResponse),
            MsgType::GetStatusRequest => |m| read(m).map(OxiaProto::GetStatusRequest),
            MsgType::GetStatusResponse => |m| read(m).map(OxiaProto::GetStatusResponse),
            MsgType::DeleteShardRequest => |m| read(m).map(OxiaProto::DeleteShardRequest),
            MsgType::DeleteShardResponse => |m| read(m).map(OxiaProto::DeleteShardResponse),
            MsgType::HealthCheckOk => |m| read(m).map(OxiaProto::HealthCheckOk),
            MsgType::ShardAssignmentsResponse => |m| read(m).map(OxiaProto::ShardAssignments),
            _ => return None,
        };
        Some(parser)
    }
}

/// Why a message couldn't be written or read.
#[derive(Debug, thiserror::Error)]
pub enum MessageError {
    /// The message can't be written as JSON.
    #[error("failed to serialize json: {0}")]
    Serialize(#[source] serde_json::Error),
    /// The output refused the message.
    #[error("failed to write the message: {0}")]
    Write(#[source] io::Error),
    /// The line is no message.
    #[error("failed to unmarshal {line:?}: {source}")]
    Unmarshal {
        /// The line.
        line: String,
        /// Why.
        source: serde_json::Error,
    },
    /// The message isn't one of its type.
    #[error("failed to unmarshal the {msg_type} message: {source}")]
    UnmarshalMessage {
        /// Its type.
        msg_type: MsgType,
        /// Why.
        source: serde_json::Error,
    },
    /// The protobuf message that it carries isn't one of its type.
    #[error("failed to unmarshal the proto json of the {msg_type} message: {source}")]
    UnmarshalProto {
        /// Its type.
        msg_type: MsgType,
        /// Why.
        source: serde_json::Error,
    },
}

/// Reads the message of `line`, as Go's `parseRequest`: its type, the message
/// with the body of its type, and the protobuf message that it carries, if its
/// type carries one.
///
/// # Errors
///
/// If the line is no message, if the message isn't one of its type, or if it
/// carries a protobuf message that isn't one of its type, such as one with a
/// field that the type doesn't have.
pub fn parse_request(line: &str) -> Result<(MsgType, Parsed, Option<OxiaProto>), MessageError> {
    let frame: Message<BaseMessageBody> =
        serde_json::from_str(line).map_err(|source| MessageError::Unmarshal {
            line: line.to_owned(),
            source,
        })?;
    let msg_type = frame.body.msg_type.clone();
    let typed = |wrap: fn(&str) -> Result<Parsed, serde_json::Error>| {
        wrap(line).map_err(|source| MessageError::UnmarshalMessage {
            msg_type: msg_type.clone(),
            source,
        })
    };
    let mut msg = match msg_type {
        MsgType::Init => typed(|line| serde_json::from_str(line).map(Parsed::Init))?,
        MsgType::Write => typed(|line| serde_json::from_str(line).map(Parsed::Write))?,
        MsgType::Read => typed(|line| serde_json::from_str(line).map(Parsed::Read))?,
        MsgType::Cas => typed(|line| serde_json::from_str(line).map(Parsed::Cas))?,
        MsgType::ReadOk => typed(|line| serde_json::from_str(line).map(Parsed::ReadOk))?,
        MsgType::Error => typed(|line| serde_json::from_str(line).map(Parsed::Error))?,
        MsgType::HealthCheck | MsgType::HealthCheckOk => {
            typed(|line| serde_json::from_str(line).map(Parsed::Oxia))?
        }
        MsgType::Append | MsgType::StreamError | MsgType::ShardAssignmentsAck => {
            typed(|line| serde_json::from_str(line).map(Parsed::OxiaStream))?
        }
        _ => Parsed::Base(frame),
    };

    let mut proto = None;
    if let Some(parse) = OxiaProto::parser(&msg_type) {
        let om: Message<OxiaStreamMessage> =
            serde_json::from_str(line).map_err(|source| MessageError::UnmarshalMessage {
                msg_type: msg_type.clone(),
                source,
            })?;
        let parsed = parse(&om.body.oxia_msg).map_err(|source| MessageError::UnmarshalProto {
            msg_type: msg_type.clone(),
            source,
        })?;
        proto = Some(parsed);
        msg = if msg_type.is_oxia_stream_request() {
            Parsed::OxiaStream(om)
        } else {
            Parsed::Oxia(Message {
                id: om.id,
                src: om.src,
                dest: om.dest,
                body: OxiaMessage {
                    base: om.body.base,
                    oxia_msg: om.body.oxia_msg,
                },
            })
        };
    }

    tracing::info!(%msg_type, ?proto, "received message");
    Ok((msg_type, msg, proto))
}

/// Where a node writes its messages, one per line, which Maelstrom reads from
/// its stdout, as Go's `sendResponse` and the functions that send with it.
///
/// It gives each message that the node sends the next id of its own, as Go's
/// `msgIdGenerator`, from 1. The node's threads share it: the lines of two
/// messages never mix.
#[derive(Debug)]
pub struct Output<W> {
    this_node: String,
    msg_ids: AtomicI64,
    writer: Mutex<W>,
}

impl<W: io::Write> Output<W> {
    /// The output of the node `this_node`, to `writer`.
    pub fn new(this_node: impl Into<String>, writer: W) -> Self {
        Output {
            this_node: this_node.into(),
            msg_ids: AtomicI64::new(0),
            writer: Mutex::new(writer),
        }
    }

    /// The id of the node.
    pub fn this_node(&self) -> &str {
        &self.this_node
    }

    /// The id of the next message of the node.
    pub fn next_msg_id(&self) -> i64 {
        self.msg_ids.fetch_add(1, Ordering::Relaxed) + 1
    }

    /// Writes `response`, a message, on a line of its own.
    ///
    /// # Errors
    ///
    /// If it can't be written as JSON, or if the writer fails, as when
    /// Maelstrom stopped reading.
    pub fn send_response(&self, response: &impl Serialize) -> Result<(), MessageError> {
        let mut line = serde_json::to_vec(response).map_err(MessageError::Serialize)?;
        line.push(b'\n');
        let mut writer = self.writer.lock().unwrap_or_else(PoisonError::into_inner);
        writer
            .write_all(&line)
            .and_then(|()| writer.flush())
            .map_err(MessageError::Write)
    }

    /// Answers the message `msg_id` of `dest` with `error`, under the code of
    /// the errors that Maelstrom doesn't know, 1000. A failure is logged.
    pub fn send_error(&self, msg_id: i64, dest: &str, error: &impl Display) {
        self.send_error_with_code(msg_id, dest, 1000, &error.to_string());
    }

    /// Answers the message `msg_id` of `dest` with the error `text`, under
    /// `code`. A failure is logged.
    pub fn send_error_with_code(&self, msg_id: i64, dest: &str, code: i64, text: &str) {
        let error = Message {
            id: 0,
            src: self.this_node.clone(),
            dest: dest.to_owned(),
            body: ErrorResponse {
                base: BaseMessageBody {
                    msg_type: MsgType::Error,
                    msg_id: self.next_msg_id(),
                    in_reply_to: Some(msg_id),
                },
                code,
                text: text.to_owned(),
            },
        };
        if let Err(error) = self.send_response(&error) {
            tracing::warn!(dest, in_reply_to = msg_id, %error, "Failed to send the error");
        }
    }

    /// Tells `dest` that the stream `stream_id` is dead, so that it tears its
    /// side of it down, as a broken connection would in gRPC: the messages of
    /// Maelstrom are sent and forgotten. A failure is logged.
    pub fn send_stream_error(&self, dest: &str, stream_id: i64) {
        let error = self.stream_message(dest, MsgType::StreamError, stream_id, None);
        if let Err(error) = self.send_response(&error) {
            tracing::warn!(dest, stream_id, %error, "Failed to send the stream error");
        }
    }

    /// Tells the coordinator `dest` that the shard assignments message
    /// `msg_id` of its stream `stream_id` reached the node, so that it stops
    /// sending it again.
    ///
    /// # Errors
    ///
    /// Those of [`send_response`](Self::send_response).
    pub fn send_shard_assignments_ack(
        &self,
        dest: &str,
        stream_id: i64,
        msg_id: i64,
    ) -> Result<(), MessageError> {
        let ack = self.stream_message(dest, MsgType::ShardAssignmentsAck, stream_id, Some(msg_id));
        self.send_response(&ack)
    }

    fn stream_message(
        &self,
        dest: &str,
        msg_type: MsgType,
        stream_id: i64,
        in_reply_to: Option<i64>,
    ) -> Message<OxiaStreamMessage> {
        Message {
            id: 0,
            src: self.this_node.clone(),
            dest: dest.to_owned(),
            body: OxiaStreamMessage {
                base: BaseMessageBody {
                    msg_type,
                    msg_id: self.next_msg_id(),
                    in_reply_to,
                },
                oxia_msg: Value::Null,
                stream_id,
                seq: 0,
            },
        }
    }
}
