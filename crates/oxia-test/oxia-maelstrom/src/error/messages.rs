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

//! Why a message couldn't be written or read.

use crate::maelstrom::messages::MsgType;
use std::io;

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
