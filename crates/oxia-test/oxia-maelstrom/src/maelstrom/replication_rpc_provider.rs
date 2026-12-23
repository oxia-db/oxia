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

//! The calls of a leader to its followers, as Go's
//! `replication_rpc_provider.go`: the data server's leaders send them as
//! Maelstrom messages, in place of gRPC.

use std::cell::Cell;
use std::collections::HashMap;
use std::io;
use std::rc::Rc;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use oxia_dataserver::rpc::rpc_provider::{
    ReplicateClient, ReplicateStreamProvider, ReplicationRpc,
};
use oxia_error::{Code, Status};
use oxia_proto::replication as pb;
use oxia_rpc::connection::GenericClientStream;
use oxia_rt::Runtime;
use serde::Serialize;
use tokio::sync::{mpsc, oneshot};

use crate::maelstrom::messages::{
    BaseMessageBody, Message, MessageError, MsgType, Output, OxiaMessage, OxiaProto,
    OxiaStreamMessage,
};
use crate::proto::replication::{Ack, Append, TruncateRequest};

#[cfg(test)]
#[path = "../test/maelstrom/replication_rpc_provider.rs"]
mod tests;

/// How long a call waits for its answer, as Go's `rpcRequestTimeout`.
pub const RPC_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

/// What the leaders of the data server's cores and the node's thread share,
/// as Go's `maelstromReplicationRpcProvider` and its dispatcher's requests:
/// the streams that the leaders opened, and their calls that wait for an
/// answer. The leaders register them, from the cores' threads, and the node's
/// thread hands them what the followers sent back.
#[derive(Debug)]
pub struct ReplicationRpcProvider<W> {
    output: Arc<Output<W>>,
    /// The acks of each open replicate stream, by the stream's id. Each
    /// stream's client adds its entry and removes it once dropped, and the
    /// node's thread sends to it.
    replicate_streams: Mutex<HashMap<i64, mpsc::UnboundedSender<Result<Ack, Status>>>>,
    /// The calls that wait for their answer, by the id of their message. The
    /// caller adds its entry, and the node's thread takes it to answer it.
    requests: Mutex<HashMap<i64, oneshot::Sender<Result<OxiaProto, String>>>>,
}

impl<W: io::Write + Send + 'static> ReplicationRpcProvider<W> {
    /// The provider of the node that writes to `output`.
    pub fn new(output: Arc<Output<W>>) -> Arc<Self> {
        Arc::new(ReplicationRpcProvider {
            output,
            replicate_streams: Mutex::default(),
            requests: Mutex::default(),
        })
    }

    /// The provider of the leaders of a core, whose calls run on `runtime`.
    pub fn for_core(self: &Arc<Self>, runtime: &Runtime) -> Rc<CoreReplicationRpc<W>> {
        Rc::new(CoreReplicationRpc {
            provider: Arc::clone(self),
            runtime: runtime.clone(),
        })
    }

    /// Hands `ack` to the replicate stream `stream_id`, if it is still open.
    pub fn handle_ack(&self, stream_id: i64, ack: Ack) {
        let streams = self.lock_streams();
        match streams.get(&stream_id) {
            Some(acks) => {
                let _ = acks.send(Ok(ack));
            }
            None => tracing::warn!(stream_id, "Stream not found"),
        }
    }

    /// Fails the replicate stream `stream_id`, which its follower declared
    /// dead: the leader's follower cursor opens a new one.
    pub fn handle_stream_error(&self, stream_id: i64) {
        if let Some(acks) = self.lock_streams().remove(&stream_id) {
            let reset = Status::new(Code::Unavailable, "replicate stream reset by peer");
            let _ = acks.send(Err(reset));
        }
    }

    /// Answers the call whose message is `in_reply_to` with `response`, the
    /// message of its answer or the text of its error, and returns false if
    /// no call waits for it.
    pub fn handle_response(&self, in_reply_to: i64, response: Result<OxiaProto, String>) -> bool {
        let request = self.lock_requests().remove(&in_reply_to);
        request
            .map(|request| {
                let _ = request.send(response);
            })
            .is_some()
    }

    /// Calls `msg_type` on `dest` with `message`, as Go's `RpcRequest`, and
    /// waits on `runtime` for the answer, for at most
    /// [`RPC_REQUEST_TIMEOUT`].
    ///
    /// # Errors
    ///
    /// If the call can't be sent, if `dest` answers with an error, or if no
    /// answer comes in time: the text of the error.
    pub async fn rpc_request(
        &self,
        runtime: &Runtime,
        dest: &str,
        msg_type: MsgType,
        message: &impl Serialize,
    ) -> Result<OxiaProto, String> {
        let oxia_msg = serde_json::to_value(message).map_err(|error| error.to_string())?;
        let msg_id = self.output.next_msg_id();
        let request = Message {
            id: 0,
            src: self.output.this_node().to_owned(),
            dest: dest.to_owned(),
            body: OxiaMessage {
                base: BaseMessageBody {
                    msg_type,
                    msg_id,
                    in_reply_to: None,
                },
                oxia_msg,
            },
        };
        let (answer, answered) = oneshot::channel();
        self.lock_requests().insert(msg_id, answer);
        if let Err(error) = self.output.send_response(&request) {
            self.lock_requests().remove(&msg_id);
            return Err(error.to_string());
        }
        match runtime.timeout(RPC_REQUEST_TIMEOUT, answered).await {
            Ok(Ok(response)) => response,
            // The request stays for an answer that comes late, as one to no
            // request stops the node
            _ => Err("timed out".to_owned()),
        }
    }

    fn lock_streams(
        &self,
    ) -> std::sync::MutexGuard<'_, HashMap<i64, mpsc::UnboundedSender<Result<Ack, Status>>>> {
        self.replicate_streams
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn lock_requests(
        &self,
    ) -> std::sync::MutexGuard<'_, HashMap<i64, oneshot::Sender<Result<OxiaProto, String>>>> {
        self.requests.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The provider of the leaders of a core: [`ReplicationRpcProvider`] on the
/// core's runtime.
#[derive(Debug)]
pub struct CoreReplicationRpc<W> {
    provider: Arc<ReplicationRpcProvider<W>>,
    runtime: Runtime,
}

impl<W: io::Write + Send + 'static> ReplicateStreamProvider for CoreReplicationRpc<W> {
    type Replicate = MaelstromReplicateClient<W>;
    /// Never opened: Maelstrom's runs keep every entry in the log, so a
    /// follower never needs a snapshot, and Go's provider panics.
    type Snapshot = GenericClientStream<pb::SnapshotChunk, pb::SnapshotResponse>;

    async fn get_replicate_stream(
        &self,
        follower: &str,
        _namespace: &str,
        _shard: i64,
        _term: i64,
        _metadata: &[(&'static str, String)],
    ) -> Result<Self::Replicate, Status> {
        let stream_id = self.provider.output.next_msg_id();
        let (acks, received) = mpsc::unbounded_channel();
        self.provider.lock_streams().insert(stream_id, acks);
        Ok(MaelstromReplicateClient {
            provider: Arc::clone(&self.provider),
            follower: follower.to_owned(),
            stream_id,
            next_seq: Cell::new(0),
            acks: tokio::sync::Mutex::new(received),
        })
    }

    async fn send_snapshot(
        &self,
        _follower: &str,
        _namespace: &str,
        _shard: i64,
        _term: i64,
        _metadata: &[(&'static str, String)],
    ) -> Result<Self::Snapshot, Status> {
        Err(Status::new(
            Code::Unimplemented,
            "snapshots are not sent over Maelstrom",
        ))
    }
}

impl<W: io::Write + Send + 'static> ReplicationRpc for CoreReplicationRpc<W> {
    async fn truncate(
        &self,
        follower: &str,
        request: &pb::TruncateRequest,
    ) -> Result<pb::TruncateResponse, Status> {
        let request: TruncateRequest = convert(request);
        let response =
            self.provider
                .rpc_request(&self.runtime, follower, MsgType::TruncateRequest, &request);
        match response.await {
            Ok(OxiaProto::TruncateResponse(response)) => Ok(convert(&response)),
            Ok(other) => Err(Status::new(
                Code::Internal,
                format!("unexpected answer {other:?}"),
            )),
            Err(error) => Err(Status::new(Code::Unknown, error)),
        }
    }

    async fn close(&self) {}
}

/// A replicate stream of a leader to `follower`, as Go's
/// `maelstromReplicateClient`. Dropped, as when the follower cursor ends it,
/// it tells the follower, whose side of it would otherwise wait for
/// appends forever: there is no connection to break.
#[derive(Debug)]
pub struct MaelstromReplicateClient<W: io::Write> {
    provider: Arc<ReplicationRpcProvider<W>>,
    follower: String,
    stream_id: i64,
    next_seq: Cell<i64>,
    acks: tokio::sync::Mutex<mpsc::UnboundedReceiver<Result<Ack, Status>>>,
}

impl<W: io::Write + Send + 'static> ReplicateClient for MaelstromReplicateClient<W> {
    async fn send(&self, append: &pb::Append) -> Result<(), Status> {
        let append: Append = convert(append);
        let output = &self.provider.output;
        let message = serde_json::to_value(&append).map(|oxia_msg| Message {
            id: 0,
            src: output.this_node().to_owned(),
            dest: self.follower.clone(),
            body: OxiaStreamMessage {
                base: BaseMessageBody {
                    msg_type: MsgType::Append,
                    msg_id: output.next_msg_id(),
                    in_reply_to: None,
                },
                oxia_msg,
                stream_id: self.stream_id,
                seq: self.next_seq.get(),
            },
        });
        message
            .map_err(MessageError::Serialize)
            .and_then(|message| output.send_response(&message))
            .map_err(|error| Status::new(Code::Unavailable, error.to_string()))?;
        self.next_seq.set(self.next_seq.get() + 1);
        Ok(())
    }

    async fn recv(&self) -> Result<Option<pb::Ack>, Status> {
        let ack = self.acks.lock().await.recv().await;
        let ack =
            ack.unwrap_or_else(|| Err(Status::new(Code::Cancelled, "replicate stream closed")));
        ack.map(|ack| Some(convert(&ack)))
    }
}

impl<W: io::Write> Drop for MaelstromReplicateClient<W> {
    fn drop(&mut self) {
        self.provider
            .replicate_streams
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.stream_id);
        self.provider
            .output
            .send_stream_error(&self.follower, self.stream_id);
    }
}

/// `message` as the same message of the other generated crate: the crate's
/// own messages, in protobuf's JSON mapping, and the data server's.
fn convert<To: buffa::Message + Default>(message: &impl buffa::Message) -> To {
    To::decode_from_slice(&message.encode_to_vec()).expect("both crates generate the same message")
}
