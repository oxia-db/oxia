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

mod messages;
mod msg_type;
mod output;
mod parse;
#[cfg(test)]
#[path = "../../test/maelstrom/messages/mod.rs"]
pub(crate) mod tests;

pub use self::messages::{
    BaseMessageBody, Cas, EmptyResponse, ErrorResponse, Init, Message, OxiaMessage,
    OxiaStreamMessage, Read, ReadResponse, Write,
};
pub use self::msg_type::MsgType;
pub use self::output::Output;
pub use self::parse::{MessageError, OxiaProto, Parsed, parse_request};
