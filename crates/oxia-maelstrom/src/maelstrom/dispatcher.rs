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

//! What a data server node does with each message, as Go's `dispatcher.go`:
//! it hands Oxia's calls and streams to the providers, and routes the
//! requests of Maelstrom's `lin-kv` to the shard's leader, as the shard
//! assignments name it, through which ever node receives them.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::Arc;
use std::{io, mem};

use oxia_rt::Runtime;
use serde::Serialize;

use crate::maelstrom::assignments::default_namespace_leader;
use crate::maelstrom::grpc_provider::GrpcProvider;
use crate::maelstrom::messages::{
    BaseMessageBody, Message, MessageError, MsgType, Output, OxiaProto, Parsed, ReadResponse,
};
use crate::maelstrom::replication_rpc_provider::ReplicationRpcProvider;

#[cfg(test)]
#[path = "../test/maelstrom/dispatcher.rs"]
mod tests;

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

/// The client request that a request proxied to the leader answers.
#[derive(Debug, Clone)]
struct ProxiedRequest {
    msg_id: i64,
    origin: String,
}

/// The dispatcher of the messages of a data server node, as Go's
/// `dispatcher`. It lives on the node's thread, which reads the messages,
/// and runs the calls that it starts on the thread's runtime.
#[derive(Debug)]
pub struct Dispatcher<W: io::Write> {
    runtime: Runtime,
    output: Arc<Output<W>>,
    grpc_provider: Rc<GrpcProvider<W>>,
    replication_provider: Arc<ReplicationRpcProvider<W>>,
    current_leader: RefCell<String>,
    /// The client requests that went to the leader, by the id of the
    /// message that took them there.
    proxied_requests: RefCell<HashMap<i64, ProxiedRequest>>,
    /// The stream and the message of the last shard assignments applied.
    assignments: Cell<(i64, i64)>,
}

impl<W: io::Write + Send + 'static> Dispatcher<W> {
    /// The dispatcher of the node that writes to `output`, whose calls the
    /// providers serve, on `runtime`.
    pub fn new(
        runtime: &Runtime,
        output: Arc<Output<W>>,
        grpc_provider: Rc<GrpcProvider<W>>,
        replication_provider: Arc<ReplicationRpcProvider<W>>,
    ) -> Self {
        Dispatcher {
            runtime: runtime.clone(),
            output,
            grpc_provider,
            replication_provider,
            current_leader: RefCell::default(),
            proxied_requests: RefCell::default(),
            assignments: Cell::new((0, 0)),
        }
    }

    /// Does what `msg`, of `msg_type` and carrying `proto`, asks, as
    /// [`parse_request`](crate::maelstrom::messages::parse_request) read
    /// them, as Go's `ReceivedMessage`. The calls that it starts run in the
    /// background.
    ///
    /// # Errors
    ///
    /// For a message that the node can't take: an answer to no call, a
    /// message of the coordinator's, or one of an unknown type; and if the
    /// acknowledgement of the shard assignments can't be sent.
    pub fn received_message(
        &self,
        msg_type: MsgType,
        msg: Parsed,
        proto: Option<OxiaProto>,
    ) -> Result<(), DispatchError> {
        match (msg, proto) {
            (Parsed::Oxia(msg), proto) if msg_type.is_oxia_request() => {
                let provider = Rc::clone(&self.grpc_provider);
                let serve = async move { provider.handle_oxia_request(&msg, proto).await };
                self.runtime.spawn(serve).detach();
            }
            (Parsed::Oxia(msg), Some(proto)) => {
                let in_reply_to = msg.body.base.in_reply_to.unwrap_or_default();
                if !self
                    .replication_provider
                    .handle_response(in_reply_to, Ok(proto))
                {
                    return Err(DispatchError::InvalidResponseId(in_reply_to));
                }
            }
            (Parsed::OxiaStream(msg), Some(OxiaProto::ShardAssignments(assignments))) => {
                let (stream_id, msg_id) = (msg.body.stream_id, msg.body.base.msg_id);
                self.apply_shard_assignments(
                    stream_id,
                    msg_id,
                    default_namespace_leader(&assignments),
                );
                self.output
                    .send_shard_assignments_ack(&msg.src, stream_id, msg_id)?;
            }
            (Parsed::OxiaStream(msg), Some(OxiaProto::Append(append))) => {
                self.grpc_provider.handle_oxia_stream_request(&msg, append);
            }
            (Parsed::OxiaStream(msg), Some(OxiaProto::Ack(ack))) => {
                self.replication_provider
                    .handle_ack(msg.body.stream_id, ack);
            }
            (Parsed::OxiaStream(msg), None) if msg_type == MsgType::StreamError => {
                self.replication_provider
                    .handle_stream_error(msg.body.stream_id);
                self.grpc_provider
                    .handle_stream_error(&msg.src, msg.body.stream_id);
            }
            (Parsed::Write(w), _) => self.on_client_request(
                w,
                |body| &mut body.base,
                |provider, w| async move {
                    provider.serve_write(&w).await;
                },
            )?,
            (Parsed::Read(r), _) => self.on_client_request(
                r,
                |body| &mut body.base,
                |provider, r| async move {
                    provider.serve_read(&r).await;
                },
            )?,
            (Parsed::Cas(c), _) => self.on_client_request(
                c,
                |body| &mut body.base,
                |provider, c| async move {
                    provider.serve_cas(&c).await;
                },
            )?,
            (Parsed::Base(ok), _) if matches!(msg_type, MsgType::WriteOk | MsgType::CasOk) => {
                if let Some(request) = self.take_proxied(ok.body.in_reply_to) {
                    let body = BaseMessageBody {
                        msg_type,
                        msg_id: 0,
                        in_reply_to: Some(request.msg_id),
                    };
                    self.output.send_response(&self.reply(&request, body))?;
                }
            }
            (Parsed::ReadOk(ok), _) => {
                if let Some(request) = self.take_proxied(ok.body.base.in_reply_to) {
                    let body = ReadResponse {
                        base: BaseMessageBody {
                            msg_type,
                            msg_id: 0,
                            in_reply_to: Some(request.msg_id),
                        },
                        value: ok.body.value,
                    };
                    self.output.send_response(&self.reply(&request, body))?;
                }
            }
            (Parsed::Error(error), _) => {
                let in_reply_to = error.body.base.in_reply_to.unwrap_or_default();
                let text = error.body.text;
                if self
                    .replication_provider
                    .handle_response(in_reply_to, Err(text.clone()))
                {
                    return Ok(());
                }
                if let Some(request) = self.take_proxied(Some(in_reply_to)) {
                    let (msg_id, code) = (request.msg_id, error.body.code);
                    self.output
                        .send_error_with_code(msg_id, &request.origin, code, &text);
                }
            }
            _ if msg_type == MsgType::ShardAssignmentsAck => {
                return Err(DispatchError::UnexpectedOnDataServer(msg_type));
            }
            _ => return Err(DispatchError::UnknownMessageType(msg_type)),
        }
        Ok(())
    }

    /// Routes `msg`, a client request: refused while no leader is known,
    /// served by the node as `serve` does when it leads the shard, and sent
    /// to the leader otherwise, under an id of the node's in the `base` of
    /// its body,
    /// for the node to pass the leader's answer back.
    fn on_client_request<B: Serialize, F: Future<Output = ()> + 'static>(
        &self,
        mut msg: Message<B>,
        base: fn(&mut B) -> &mut BaseMessageBody,
        serve: impl FnOnce(Rc<GrpcProvider<W>>, Message<B>) -> F,
    ) -> Result<(), DispatchError> {
        let leader = self.current_leader.borrow().clone();
        let msg_id = base(&mut msg.body).msg_id;
        if leader.is_empty() {
            let text = "temporarily-unavailable";
            self.output.send_error_with_code(msg_id, &msg.src, 11, text);
        } else if leader == self.output.this_node() {
            let serving = serve(Rc::clone(&self.grpc_provider), msg);
            self.runtime.spawn(serving).detach();
        } else {
            let proxy_msg_id = self.output.next_msg_id();
            let request = ProxiedRequest {
                msg_id,
                origin: mem::replace(&mut msg.src, self.output.this_node().to_owned()),
            };
            self.proxied_requests
                .borrow_mut()
                .insert(proxy_msg_id, request);
            base(&mut msg.body).msg_id = proxy_msg_id;
            msg.dest = leader;
            msg.id = 0;
            self.output.send_response(&msg)?;
        }
        Ok(())
    }

    /// Takes the leader that the shard assignments name, or keeps the one
    /// that it knows if they name none, as Go's `applyShardAssignments`:
    /// the assignments of a stream that are no newer than the last ones
    /// applied, such as a resend that the network delayed past the next one,
    /// are skipped.
    fn apply_shard_assignments(&self, stream_id: i64, msg_id: i64, leader: Option<&str>) {
        let (last_stream_id, last_msg_id) = self.assignments.get();
        if stream_id == last_stream_id && msg_id <= last_msg_id {
            return;
        }
        self.assignments.set((stream_id, msg_id));
        if let Some(leader) = leader {
            tracing::info!(leader, "Received notification of new leader");
            leader.clone_into(&mut self.current_leader.borrow_mut());
        }
    }

    fn take_proxied(&self, in_reply_to: Option<i64>) -> Option<ProxiedRequest> {
        self.proxied_requests
            .borrow_mut()
            .remove(&in_reply_to.unwrap_or_default())
    }

    fn reply<B>(&self, request: &ProxiedRequest, body: B) -> Message<B> {
        Message {
            id: 0,
            src: self.output.this_node().to_owned(),
            dest: request.origin.clone(),
            body,
        }
    }
}
