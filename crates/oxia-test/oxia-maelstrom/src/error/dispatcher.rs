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

//! Why the node can't go on with the messages.

use crate::error::MessageError;
use crate::maelstrom::messages::MsgType;

/// Why the node can't go on with the messages.
#[derive(Debug, thiserror::Error)]
pub enum DispatchError {
    /// An answer to no call of the node.
    #[error("invalid response id {0}")]
    InvalidResponseId(i64),
    /// A message that only the coordinator takes.
    #[error("unexpected {0} on a data server")]
    UnexpectedOnDataServer(MsgType),
    /// A message of a type that the node doesn't know.
    #[error("unknown message type {0}")]
    UnknownMessageType(MsgType),
    /// The acknowledgement of the shard assignments couldn't be sent.
    #[error(transparent)]
    Message(#[from] MessageError),
}
