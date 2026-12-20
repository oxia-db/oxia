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

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::MsgType;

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
