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

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::future::poll_fn;
use std::io;
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;
use std::time::Duration;

use http::{HeaderMap, HeaderValue};
use oxia_config::DEFAULT_NAMESPACE;
use oxia_dsapi::headers::{METADATA_NAMESPACE, METADATA_SHARD_ID, METADATA_TERM};
use oxia_metrics::grpc::RpcType;
use oxia_rpc::connection::GenericClientStream;
use oxia_rt::{JoinHandle, Runtime};
use tokio::sync::{mpsc, oneshot};

use super::grpc_provider::{GrpcProvider, REPLICATE, first, status_text};
use crate::maelstrom::messages::{
    BaseMessageBody, Message, MessageError, MsgType, Output, OxiaStreamMessage,
};
use crate::proto::replication::{Ack, Append};

#[cfg(test)]
#[path = "../../test/maelstrom/grpc_provider/replicate.rs"]
mod tests;

/// The appends that a replicate stream holds for the data server, beyond
/// which it is closed, as a stream whose follower stopped reading.
const REPLICATE_STREAM_CAPACITY: usize = 1024;

/// How long an append that arrived ahead of its turn waits for the ones
/// before it, before the stream is taken for broken. Well above the
/// reordering of the latencies that Maelstrom runs with: 0 to 20 ms for
/// `--latency 10 --latency-dist uniform`.
pub const REPLICATE_STREAM_GAP_TIMEOUT: Duration = Duration::from_secs(1);

impl<W: io::Write + 'static> GrpcProvider<W> {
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
            .replication_rpc(&self.internal)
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

/// The data server's side of a replicate stream of a leader, as Go's
/// `maelstromReplicateServerStream`: it hands the data server the appends in
/// the order that the leader sent them, and sends the leader the data
/// server's acknowledgements.
#[derive(Debug)]
pub(super) struct ReplicateServerStream {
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
