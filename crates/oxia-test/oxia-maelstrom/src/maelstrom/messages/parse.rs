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

use std::io;

use buffa_types::google::protobuf::Int64Value;
use serde::de::DeserializeOwned;
use serde_json::Value;

use super::{
    BaseMessageBody, Cas, ErrorResponse, Init, Message, MsgType, OxiaMessage, OxiaStreamMessage,
    Read, ReadResponse, Write,
};
use crate::proto::io::oxia::proto::v1::ShardAssignments;
use crate::proto::replication::{
    Ack, AddFollowerRequest, AddFollowerResponse, Append, BecomeLeaderRequest,
    BecomeLeaderResponse, DeleteShardRequest, DeleteShardResponse, GetStatusRequest,
    GetStatusResponse, NewTermRequest, NewTermResponse, TruncateRequest, TruncateResponse,
};

#[cfg(test)]
#[path = "../../test/maelstrom/messages/parse.rs"]
mod tests;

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
