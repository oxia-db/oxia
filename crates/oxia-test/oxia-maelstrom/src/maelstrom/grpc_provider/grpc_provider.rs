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

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::future::poll_fn;
use std::io;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::Poll;

use buffa_types::google::protobuf::Int64Value;
use oxia_async::{CancellationToken, Tasks};
use oxia_error::{Status, code_name};
use oxia_rpc::client::ClientPool;
use oxia_rpc::headers::METADATA_INSTANCE_ID;
use serde::Serialize;

use super::replicate::ReplicateServerStream;
use crate::error::MessageError;
use crate::maelstrom::messages::{
    BaseMessageBody, Message, MsgType, Output, OxiaMessage, OxiaProto,
};
use crate::proto::replication::{
    AddFollowerResponse, BecomeLeaderResponse, DeleteShardResponse, GetStatusResponse,
    NewTermResponse, TruncateResponse,
};

#[cfg(test)]
#[path = "../../test/maelstrom/grpc_provider/grpc_provider.rs"]
mod tests;

pub(super) const NEW_TERM: &str = "/replication.OxiaCoordination/NewTerm";
const BECOME_LEADER: &str = "/replication.OxiaCoordination/BecomeLeader";
const ADD_FOLLOWER: &str = "/replication.OxiaCoordination/AddFollower";
const GET_STATUS: &str = "/replication.OxiaCoordination/GetStatus";
const DELETE_SHARD: &str = "/replication.OxiaCoordination/DeleteShard";
const TRUNCATE: &str = "/replication.OxiaLogReplication/Truncate";
pub(super) const REPLICATE: &str = "/replication.OxiaLogReplication/Replicate";
pub(super) const WRITE: &str = "/io.oxia.proto.v1.OxiaClient/Write";
pub(super) const READ: &str = "/io.oxia.proto.v1.OxiaClient/Read";

/// The calls that the node of a data server serves, as Go's
/// `maelstromGrpcProvider`, made to the data server at its two ports. It
/// lives on the node's thread, whose runtime runs its calls, until the node
/// [closes](Self::close) it.
#[derive(Debug)]
pub struct GrpcProvider<W> {
    tasks: Tasks,
    pub(super) output: Arc<Output<W>>,
    pub(super) pool: ClientPool,
    pub(super) internal: String,
    pub(super) public: String,
    /// The replicate streams that a leader opened, by the leader and the id
    /// that it gave the stream.
    pub(super) replicate_streams: RefCell<HashMap<(String, i64), Rc<ReplicateServerStream>>>,
    /// The streams that ended, whose late appends are dropped rather than
    /// open the stream again in the middle of its sequence.
    pub(super) dead_streams: RefCell<HashSet<(String, i64)>>,
}

impl<W: io::Write + 'static> GrpcProvider<W> {
    /// The provider, in the context `ctx`, of the node that writes to `output`, whose data server
    /// listens at `internal` and `public`, `host:port`, and is bound to the
    /// instance `instance_id`, which every call names.
    pub fn new(
        ctx: CancellationToken,
        output: Arc<Output<W>>,
        internal: &str,
        public: &str,
        instance_id: &str,
    ) -> Rc<Self> {
        let instance_id = instance_id.to_owned();
        let headers = Rc::new(move || vec![(METADATA_INSTANCE_ID, instance_id.clone())]);
        Rc::new(GrpcProvider {
            tasks: Tasks::new(ctx),
            output,
            pool: ClientPool::new(None, Some(headers)),
            internal: internal.to_owned(),
            public: public.to_owned(),
            replicate_streams: RefCell::default(),
            dead_streams: RefCell::default(),
        })
    }

    /// Runs `call`, a call to the data server, in the background, until it ends
    /// or the provider closes: the data server may never answer. An answer is
    /// written at once, so it is never cut in the middle.
    pub(in crate::maelstrom) fn spawn(&self, call: impl Future<Output = ()> + 'static) {
        let ctx = self.tasks.ctx().clone();
        self.tasks.spawn(async move {
            ctx.run_until_cancelled(call).await;
        });
    }

    /// Ends the calls in the background, and waits for them.
    pub async fn close(&self) {
        self.tasks.close().await;
    }

    /// Serves `msg`, a call of the coordinator or of a leader that carries
    /// `proto`, and answers it, or answers with its error. A health check is
    /// answered with the id of the process, so that the coordinator sees
    /// when the data server was restarted.
    pub async fn handle_oxia_request(&self, msg: &Message<OxiaMessage>, proto: Option<OxiaProto>) {
        let internal = &self.internal;
        match (&msg.body.base.msg_type, proto) {
            (MsgType::HealthCheck, _) => {
                let process = Int64Value {
                    value: i64::from(std::process::id()),
                    ..Int64Value::default()
                };
                self.send_response(msg, MsgType::HealthCheckOk, &process);
            }
            (_, Some(OxiaProto::NewTermRequest(request))) => {
                let response = self.call::<NewTermResponse>(internal, NEW_TERM, &request);
                self.reply(msg, MsgType::NewTermResponse, response.await);
            }
            (_, Some(OxiaProto::BecomeLeaderRequest(request))) => {
                let response = self.call::<BecomeLeaderResponse>(internal, BECOME_LEADER, &request);
                self.reply(msg, MsgType::BecomeLeaderResponse, response.await);
            }
            (_, Some(OxiaProto::AddFollowerRequest(request))) => {
                let response = self.call::<AddFollowerResponse>(internal, ADD_FOLLOWER, &request);
                self.reply(msg, MsgType::AddFollowerResponse, response.await);
            }
            (_, Some(OxiaProto::TruncateRequest(request))) => {
                let response = self.call::<TruncateResponse>(internal, TRUNCATE, &request);
                self.reply(msg, MsgType::TruncateResponse, response.await);
            }
            (_, Some(OxiaProto::GetStatusRequest(request))) => {
                let response = self.call::<GetStatusResponse>(internal, GET_STATUS, &request);
                self.reply(msg, MsgType::GetStatusResponse, response.await);
            }
            (_, Some(OxiaProto::DeleteShardRequest(request))) => {
                let response = self.call::<DeleteShardResponse>(internal, DELETE_SHARD, &request);
                self.reply(msg, MsgType::DeleteShardResponse, response.await);
            }
            (msg_type, _) => {
                let error = format!("unknown request type {msg_type}");
                self.output
                    .send_error(msg.body.base.msg_id, &msg.src, &error);
            }
        }
    }

    fn reply(
        &self,
        req: &Message<OxiaMessage>,
        msg_type: MsgType,
        response: Result<impl Serialize, String>,
    ) {
        match response {
            Ok(response) => self.send_response(req, msg_type, &response),
            Err(error) => self
                .output
                .send_error(req.body.base.msg_id, &req.src, &error),
        }
    }

    fn send_response(
        &self,
        req: &Message<OxiaMessage>,
        msg_type: MsgType,
        response: &impl Serialize,
    ) {
        let sent = serde_json::to_value(response)
            .map_err(MessageError::Serialize)
            .and_then(|oxia_msg| {
                self.output.send_response(&Message {
                    id: 0,
                    src: self.output.this_node().to_owned(),
                    dest: req.src.clone(),
                    body: OxiaMessage {
                        base: BaseMessageBody {
                            msg_type,
                            msg_id: self.output.next_msg_id(),
                            in_reply_to: Some(req.body.base.msg_id),
                        },
                        oxia_msg,
                    },
                })
            });
        if let Err(error) = sent {
            self.output
                .send_error(req.body.base.msg_id, &req.src, &error);
        }
    }

    pub(super) fn send_ok(&self, dest: &str, msg_type: MsgType, msg_id: i64) {
        let ok = Message {
            id: 0,
            src: self.output.this_node().to_owned(),
            dest: dest.to_owned(),
            body: BaseMessageBody {
                msg_type,
                msg_id: 0,
                in_reply_to: Some(msg_id),
            },
        };
        if let Err(error) = self.output.send_response(&ok) {
            self.output.send_error(msg_id, dest, &error);
        }
    }

    pub(super) fn key_does_not_exist(&self, msg_id: i64, src: &str) {
        self.output
            .send_error_with_code(msg_id, src, 20, "key-does-not-exist");
    }
}

/// The text of the error of a call, as grpc-go writes a status.
pub(super) fn status_text(status: Status) -> String {
    format!(
        "rpc error: code = {} desc = {}",
        code_name(status.code()),
        status.message()
    )
}

/// The output of whichever of `a` and `b` ends first.
pub(super) async fn first<T>(a: impl Future<Output = T>, b: impl Future<Output = T>) -> T {
    let (mut a, mut b) = (pin!(a), pin!(b));
    poll_fn(|cx| match a.as_mut().poll(cx) {
        Poll::Ready(output) => Poll::Ready(output),
        Poll::Pending => b.as_mut().poll(cx),
    })
    .await
}
