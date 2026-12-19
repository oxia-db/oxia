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

//! The calls that a data server node serves, as Go's `grpc_provider.go`: Go
//! hands them to the data server's gRPC services in place of its gRPC server,
//! where this node makes them to its Rust data server, through the server's
//! two ports on the loopback, so that they take the server's own transport.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::poll_fn;
use std::io;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use buffa_types::google::protobuf::Int64Value;
use bytes::Bytes;
use http::{HeaderMap, HeaderValue};
use oxia_common::constant::{
    DEFAULT_NAMESPACE, METADATA_NAMESPACE, METADATA_SHARD_ID, METADATA_TERM,
};
use oxia_common::rpc::client_pool::ClientPool;
use oxia_common::rpc::connection::GenericClientStream;
use oxia_common::rpc::grpc::Status;
use oxia_common::rpc::grpcmetrics::RpcType;
use oxia_runtime::{JoinHandle, Runtime};
use serde::Serialize;
use tokio::sync::{mpsc, oneshot};

use crate::maelstrom::messages::{
    BaseMessageBody, Cas, Message, MessageError, MsgType, Output, OxiaMessage, OxiaProto,
    OxiaStreamMessage, Read, ReadResponse, Write,
};
use crate::proto::io::oxia::proto::v1::{
    GetRequest, PutRequest, ReadRequest, ReadResponse as PbReadResponse, Status as PbStatus,
    WriteRequest, WriteResponse,
};
use crate::proto::replication::{
    Ack, AddFollowerResponse, Append, BecomeLeaderResponse, DeleteShardResponse, GetStatusResponse,
    NewTermResponse, TruncateResponse,
};

#[cfg(test)]
pub(crate) mod tests;

const NEW_TERM: &str = "/replication.OxiaCoordination/NewTerm";
const BECOME_LEADER: &str = "/replication.OxiaCoordination/BecomeLeader";
const ADD_FOLLOWER: &str = "/replication.OxiaCoordination/AddFollower";
const GET_STATUS: &str = "/replication.OxiaCoordination/GetStatus";
const DELETE_SHARD: &str = "/replication.OxiaCoordination/DeleteShard";
const TRUNCATE: &str = "/replication.OxiaLogReplication/Truncate";
const REPLICATE: &str = "/replication.OxiaLogReplication/Replicate";
const WRITE: &str = "/io.oxia.proto.v1.OxiaClient/Write";
const READ: &str = "/io.oxia.proto.v1.OxiaClient/Read";

/// The appends that a replicate stream holds for the data server, beyond
/// which it is closed, as a stream whose follower stopped reading.
const REPLICATE_STREAM_CAPACITY: usize = 1024;

/// How long an append that arrived ahead of its turn waits for the ones
/// before it, before the stream is taken for broken. Well above the
/// reordering of the latencies that Maelstrom runs with: 0 to 20 ms for
/// `--latency 10 --latency-dist uniform`.
pub const REPLICATE_STREAM_GAP_TIMEOUT: Duration = Duration::from_secs(1);

/// The calls that the node of a data server serves, as Go's
/// `maelstromGrpcProvider`, made to the data server at its two ports. It
/// lives on the node's thread, whose runtime runs its calls.
#[derive(Debug)]
pub struct GrpcProvider<W> {
    runtime: Runtime,
    output: Arc<Output<W>>,
    pool: ClientPool,
    internal: String,
    public: String,
    /// The replicate streams that a leader opened, by the leader and the id
    /// that it gave the stream.
    replicate_streams: RefCell<HashMap<(String, i64), Rc<ReplicateServerStream>>>,
    /// The streams that ended, whose late appends are dropped rather than
    /// open the stream again in the middle of its sequence.
    dead_streams: RefCell<HashSet<(String, i64)>>,
}

impl<W: io::Write + 'static> GrpcProvider<W> {
    /// The provider of the node that writes to `output`, whose data server
    /// listens at `internal` and `public`, `host:port`, and is bound to the
    /// instance `instance_id`, which every call names.
    pub fn new(
        runtime: &Runtime,
        output: Arc<Output<W>>,
        internal: &str,
        public: &str,
        instance_id: &str,
    ) -> Rc<Self> {
        let instance_id = instance_id.to_owned();
        let metadata = Rc::new(move || {
            HashMap::from([(
                oxia_common::constant::METADATA_INSTANCE_ID.to_owned(),
                instance_id.clone(),
            )])
        });
        Rc::new(GrpcProvider {
            runtime: runtime.clone(),
            output,
            pool: ClientPool::new(runtime, None, Some(metadata)),
            internal: internal.to_owned(),
            public: public.to_owned(),
            replicate_streams: RefCell::default(),
            dead_streams: RefCell::default(),
        })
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

    /// Hands `append`, which `msg` carries, to the replicate stream that it
    /// is of, in the order that the leader sent it, and opens the stream to
    /// the data server on its first append. The append of a stream that
    /// already ended reminds the leader that it did, in case its first
    /// notice was lost in a partition.
    pub fn handle_oxia_stream_request(
        self: &Rc<Self>,
        msg: &Message<OxiaStreamMessage>,
        append: Append,
    ) {
        let key = (msg.src.clone(), msg.body.stream_id);
        if self.dead_streams.borrow().contains(&key) {
            self.output.send_stream_error(&msg.src, msg.body.stream_id);
            return;
        }
        let existing = self.replicate_streams.borrow().get(&key).cloned();
        let stream = existing.unwrap_or_else(|| {
            let (stream, requests) =
                ReplicateServerStream::new(&msg.src, msg.body.stream_id, append.term);
            self.replicate_streams
                .borrow_mut()
                .insert(key.clone(), Rc::clone(&stream));
            let provider = Rc::clone(self);
            let run = provider.run_replicate_stream(key, Rc::clone(&stream), requests);
            self.runtime.spawn(run).detach();
            stream
        });
        stream.deliver(&self.runtime, msg.body.seq, append);
    }

    /// Closes the replicate stream `stream_id` of the leader `src`, which the
    /// leader declared dead.
    pub fn handle_stream_error(&self, src: &str, stream_id: i64) {
        let key = (src.to_owned(), stream_id);
        let stream = self.replicate_streams.borrow().get(&key).cloned();
        if let Some(stream) = stream {
            stream.close();
        }
    }

    /// Serves the `write` of Maelstrom's `lin-kv` as a put of the key, and
    /// answers it.
    pub async fn serve_write(&self, w: &Message<Write>) {
        let request = write_request(w.body.key, w.body.value, None);
        match self.write(request).await {
            Ok(()) => self.send_ok(&w.src, MsgType::WriteOk, w.body.base.msg_id),
            Err(error) => self.output.send_error(w.body.base.msg_id, &w.src, &error),
        }
    }

    /// Serves the `read` of Maelstrom's `lin-kv` as a get of the key, and
    /// answers it, with the code 20 for a key that doesn't exist.
    pub async fn serve_read(&self, r: &Message<Read>) {
        let (msg_id, src) = (r.body.base.msg_id, r.src.as_str());
        match self.read(r.body.key).await {
            Ok(Some((value, _))) => {
                let response = Message {
                    id: 0,
                    src: self.output.this_node().to_owned(),
                    dest: src.to_owned(),
                    body: ReadResponse {
                        base: BaseMessageBody {
                            msg_type: MsgType::ReadOk,
                            msg_id: 0,
                            in_reply_to: Some(msg_id),
                        },
                        value,
                    },
                };
                if let Err(error) = self.output.send_response(&response) {
                    self.output.send_error(msg_id, src, &error);
                }
            }
            Ok(None) => self.key_does_not_exist(msg_id, src),
            Err(error) => self.output.send_error(msg_id, src, &error),
        }
    }

    /// Serves the `cas` of Maelstrom's `lin-kv` as a get of the key and a put
    /// that expects the version read, and answers it, with the code 20 for a
    /// key that doesn't exist, and 22 for a value that isn't `from`.
    pub async fn serve_cas(&self, c: &Message<Cas>) {
        let (msg_id, src) = (c.body.base.msg_id, c.src.as_str());
        let version = match self.read(c.body.key).await {
            Ok(Some((value, _))) if value != c.body.from => {
                let text = "precondition-failed";
                return self.output.send_error_with_code(msg_id, src, 22, text);
            }
            Ok(Some((_, version))) => version,
            Ok(None) => return self.key_does_not_exist(msg_id, src),
            Err(error) => return self.output.send_error(msg_id, src, &error),
        };
        let request = write_request(c.body.key, c.body.to, Some(version));
        match self.write(request).await {
            Ok(()) => self.send_ok(src, MsgType::CasOk, msg_id),
            Err(error) => self.output.send_error(msg_id, src, &error),
        }
    }

    async fn write(&self, request: WriteRequest) -> Result<(), String> {
        let response: WriteResponse = self.call(&self.public, WRITE, &request).await?;
        match response.puts.first().map(|put| put.status) {
            Some(status) if status == PbStatus::OK => Ok(()),
            status => Err(format!("Failed to perform write op: {status:?}")),
        }
    }

    /// The value of `key`, and its version, or None if it doesn't exist.
    async fn read(&self, key: i64) -> Result<Option<(i64, i64)>, String> {
        let request = ReadRequest {
            shard: Some(0),
            gets: vec![GetRequest {
                key: key.to_string(),
                include_value: true,
                ..GetRequest::default()
            }],
            ..ReadRequest::default()
        };
        let response = self.read_call(&request).await.map_err(status_text)?;
        let get = response.gets.into_iter().next().unwrap_or_default();
        if get.status == PbStatus::KEY_NOT_FOUND {
            return Ok(None);
        }
        if get.status != PbStatus::OK {
            return Err(format!("Failed to perform read op: {:?}", get.status));
        }
        let value = String::from_utf8_lossy(get.value.as_deref().unwrap_or_default());
        let value = value
            .parse()
            .map_err(|_| format!("invalid stored value {value:?}"))?;
        Ok(Some((value, get.version.version_id)))
    }

    async fn read_call(&self, request: &ReadRequest) -> Result<PbReadResponse, Status> {
        let connection = self.pool.get_replication_rpc(&self.public)?;
        let stream = connection
            .new_stream(READ, RpcType::ServerStream, HeaderMap::new(), None)
            .await?;
        let stream = GenericClientStream::<ReadRequest, PbReadResponse>::new(stream);
        stream.send(request).await?;
        stream.close_send();
        let response = stream.recv().await?;
        response.ok_or_else(|| Status::new(oxia_common::rpc::grpc::Code::Internal, "no response"))
    }

    async fn call<Res: buffa::Message + Default>(
        &self,
        target: &str,
        method: &str,
        request: &impl buffa::Message,
    ) -> Result<Res, String> {
        let connection = self.pool.get_replication_rpc(target).map_err(status_text)?;
        let request = Bytes::from(request.encode_to_vec());
        let response = connection.invoke(method, request, HeaderMap::new(), None);
        let response = response.await.map_err(status_text)?;
        Res::decode_from_slice(&response).map_err(|error| error.to_string())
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

    fn send_ok(&self, dest: &str, msg_type: MsgType, msg_id: i64) {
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

    fn key_does_not_exist(&self, msg_id: i64, src: &str) {
        self.output
            .send_error_with_code(msg_id, src, 20, "key-does-not-exist");
    }

    /// Runs the replicate stream of a leader to the data server, as Go's
    /// `runReplicateStream`, until either ends it, and then tears it down:
    /// its late appends are dropped, and the leader is told, so that its
    /// follower cursor opens a new one.
    async fn run_replicate_stream(
        self: Rc<Self>,
        key: (String, i64),
        stream: Rc<ReplicateServerStream>,
        requests: mpsc::Receiver<Append>,
    ) {
        if let Err(error) = self.replicate(&stream, requests).await {
            tracing::warn!(error = %error, "failed to call replicate");
        }
        self.replicate_streams.borrow_mut().remove(&key);
        self.dead_streams.borrow_mut().insert(key);
        stream.close();
        self.output
            .send_stream_error(&stream.client, stream.stream_id);
    }

    async fn replicate(
        &self,
        stream: &ReplicateServerStream,
        mut requests: mpsc::Receiver<Append>,
    ) -> Result<(), String> {
        let connection = self
            .pool
            .get_replication_rpc(&self.internal)
            .map_err(status_text)?;
        let mut headers = HeaderMap::new();
        headers.insert(METADATA_SHARD_ID, HeaderValue::from_static("0"));
        headers.insert(
            METADATA_NAMESPACE,
            HeaderValue::from_static(DEFAULT_NAMESPACE),
        );
        headers.insert(METADATA_TERM, HeaderValue::from(stream.term));
        let call = connection
            .new_stream(REPLICATE, RpcType::BidiStream, headers, None)
            .await
            .map_err(status_text)?;
        let call = GenericClientStream::<Append, Ack>::new(call);
        let mut done = stream
            .done
            .borrow_mut()
            .take()
            .expect("taken once, by its only run");
        let forward = async {
            loop {
                let next = poll_fn(|cx| match pin!(&mut done).poll(cx) {
                    Poll::Ready(_) => Poll::Ready(None),
                    Poll::Pending => requests.poll_recv(cx),
                });
                let Some(append) = next.await else {
                    return Ok(());
                };
                call.send(&append).await.map_err(status_text)?;
            }
        };
        let acks = async {
            while let Some(ack) = call.recv().await.map_err(status_text)? {
                stream.send(&self.output, &ack)?;
            }
            Ok(())
        };
        first(forward, acks).await
    }
}

/// The text of the error of a call, as grpc-go writes a status.
fn status_text(status: Status) -> String {
    format!(
        "rpc error: code = {} desc = {}",
        status.code(),
        status.message()
    )
}

fn write_request(key: i64, value: i64, expected_version_id: Option<i64>) -> WriteRequest {
    WriteRequest {
        shard: Some(0),
        puts: vec![PutRequest {
            key: key.to_string(),
            value: value.to_string().into_bytes(),
            expected_version_id,
            ..PutRequest::default()
        }],
        ..WriteRequest::default()
    }
}

/// The output of whichever of `a` and `b` ends first.
async fn first<T>(a: impl Future<Output = T>, b: impl Future<Output = T>) -> T {
    let (mut a, mut b) = (pin!(a), pin!(b));
    poll_fn(|cx| match a.as_mut().poll(cx) {
        Poll::Ready(output) => Poll::Ready(output),
        Poll::Pending => b.as_mut().poll(cx),
    })
    .await
}

/// The data server's side of a replicate stream of a leader, as Go's
/// `maelstromReplicateServerStream`: it hands the data server the appends in
/// the order that the leader sent them, and sends the leader the data
/// server's acknowledgements.
#[derive(Debug)]
struct ReplicateServerStream {
    client: String,
    stream_id: i64,
    /// The term of the leader, which every append of the stream carries.
    term: i64,
    requests: mpsc::Sender<Append>,
    /// Ends the stream once dropped; the run takes its receiver.
    close: RefCell<Option<oneshot::Sender<()>>>,
    done: RefCell<Option<oneshot::Receiver<()>>>,
    next_seq: Cell<i64>,
    early: RefCell<BTreeMap<i64, Append>>,
    gap_timer: RefCell<Option<JoinHandle<()>>>,
}

impl ReplicateServerStream {
    fn new(client: &str, stream_id: i64, term: i64) -> (Rc<Self>, mpsc::Receiver<Append>) {
        let (requests, received) = mpsc::channel(REPLICATE_STREAM_CAPACITY);
        let (close, done) = oneshot::channel();
        let stream = ReplicateServerStream {
            client: client.to_owned(),
            stream_id,
            term,
            requests,
            close: RefCell::new(Some(close)),
            done: RefCell::new(Some(done)),
            next_seq: Cell::new(0),
            early: RefCell::default(),
            gap_timer: RefCell::default(),
        };
        (Rc::new(stream), received)
    }

    fn is_closed(&self) -> bool {
        self.close.borrow().is_none()
    }

    fn close(&self) {
        self.close.borrow_mut().take();
    }

    fn send<W: io::Write>(&self, output: &Output<W>, ack: &Ack) -> Result<(), String> {
        if self.is_closed() {
            return Err("replicate stream is closed".to_owned());
        }
        let message = serde_json::to_value(ack).map(|oxia_msg| Message {
            id: 0,
            src: output.this_node().to_owned(),
            dest: self.client.clone(),
            body: OxiaStreamMessage {
                base: BaseMessageBody {
                    msg_type: MsgType::Ack,
                    msg_id: output.next_msg_id(),
                    in_reply_to: None,
                },
                oxia_msg,
                stream_id: self.stream_id,
                seq: 0,
            },
        });
        let message = message.map_err(MessageError::Serialize);
        message
            .and_then(|message| output.send_response(&message))
            .map_err(|error| error.to_string())
    }

    /// Hands the data server `append`, the one at `seq` in the stream, once
    /// it has every append before it, as Go's `deliver`: Maelstrom delivers
    /// each message after a latency of its own, so appends sent one after
    /// the other overtake each other. If the append at the gap is still
    /// missing after [`REPLICATE_STREAM_GAP_TIMEOUT`], it was lost, as in a
    /// partition, and the stream is closed, as a broken connection, for the
    /// leader to open a new one.
    fn deliver(self: &Rc<Self>, runtime: &Runtime, seq: i64, append: Append) {
        if seq < self.next_seq.get() {
            return;
        }
        let mut early = self.early.borrow_mut();
        early.insert(seq, append);
        let mut advanced = false;
        while let Some(next) = early.remove(&self.next_seq.get()) {
            self.next_seq.set(self.next_seq.get() + 1);
            advanced = true;
            self.push(next);
        }
        if early.is_empty() {
            self.gap_timer.borrow_mut().take();
            return;
        }
        drop(early);
        let mut gap_timer = self.gap_timer.borrow_mut();
        if advanced || gap_timer.is_none() {
            let gap = self.next_seq.get();
            let stream = Rc::clone(self);
            let sleep = runtime.sleep(REPLICATE_STREAM_GAP_TIMEOUT);
            *gap_timer = Some(runtime.spawn(async move {
                sleep.await;
                stream.on_gap_timeout(gap);
            }));
        }
    }

    fn on_gap_timeout(&self, gap: i64) {
        if self.is_closed() {
            return;
        }
        if self.next_seq.get() == gap && !self.early.borrow().is_empty() {
            tracing::warn!(
                stream_id = self.stream_id,
                missing_seq = gap,
                "Replicate stream lost appends, resetting it"
            );
            self.close();
        }
    }

    /// Queues `append` for the data server without waiting: the append of a
    /// closed stream is dropped, and a stream whose data server stopped
    /// taking them is closed.
    fn push(&self, append: Append) {
        if self.is_closed() {
            return;
        }
        if let Err(mpsc::error::TrySendError::Full(_)) = self.requests.try_send(append) {
            tracing::warn!(
                stream_id = self.stream_id,
                "Replicate stream buffer overflow, closing stream"
            );
            self.close();
        }
    }
}
