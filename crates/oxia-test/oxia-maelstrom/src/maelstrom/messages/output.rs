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
use std::io;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Mutex, PoisonError};

use serde::Serialize;
use serde_json::Value;

use super::{BaseMessageBody, ErrorResponse, Message, MsgType, OxiaStreamMessage};
use crate::error::MessageError;

#[cfg(test)]
#[path = "../../test/maelstrom/messages/output.rs"]
mod tests;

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
