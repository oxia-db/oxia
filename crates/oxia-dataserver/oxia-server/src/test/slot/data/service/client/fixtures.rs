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
use std::future::poll_fn;
use std::path::Path;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::Poll;
use std::time::Duration;

use oxia_async::{CancellationToken, Tasks};
use oxia_ctl::SlotAssignments;
use oxia_rt::spawn;

use buffa::view::OwnedView;
use buffa::{Message, MessageView};
use bytes::Bytes;
use futures_core::Stream;
use grpc_compio::Request;
use oxia_config::DEFAULT_NAMESPACE;
use oxia_db::tests::{Logs, put, puts};
use oxia_error::Status;
use oxia_proto::io::oxia::proto::v1::{ReadRequest, WriteRequest};
use oxia_proto::replication::Feature;
use oxia_proto::services::v1::oxia_client_server::OxiaClient;
use oxia_shard::replication::{GrpcReplicationProvider, Replies, Requests};
use oxia_shard::tests::{Env, Sd, new_director};
use oxia_shard::{Director, Leadership, Shard, ShardControl};
use roble::Fs;
use roble::sim::SimFs;
use tokio::sync::{mpsc, oneshot};

use crate::slot::data::service::client::{ClientService, Handlers};
use crate::slot::data::service::stream::ReplyStream;

pub(super) const SHARD: i64 = 1;

/// The messages that wait for either end of a call.
pub(super) const AHEAD: usize = 2;

/// The shard [`SHARD`], which leads term 1 alone, with `features`.
pub(super) async fn lead(env: &Env, features: &[Feature]) -> Rc<Sd> {
    lead_with(env, features, 1).await
}

pub(super) async fn lead_with(env: &Env, features: &[Feature], replication_factor: u32) -> Rc<Sd> {
    let led = env.shard(SHARD);
    led.new_term(DEFAULT_NAMESPACE, Some(1), None)
        .await
        .unwrap();
    let leadership = Leadership {
        term: 1,
        replication_factor,
        features_supported: features.iter().map(|f| (*f).into()).collect(),
        ..Leadership::default()
    };
    let leading = led.become_leader(DEFAULT_NAMESPACE, leadership);
    leading.await.unwrap();
    led
}

/// The leader of [`SHARD`] with the records `k000` to `k199` on disk, and none of them cached,
/// on a new director.
pub(super) async fn lead_cold(env: Env) -> (Env, Rc<Sd>) {
    let led = lead(&env, &[]).await;
    let value = "v".repeat(1024);
    for i in 0..200 {
        let request = puts(vec![put(format!("k{i:03}"), &value)]);
        led.write_and_wait(request).await.unwrap();
    }
    led.close().await.unwrap();
    let dir = Path::new("");
    let director = new_director(env.fs.clone(), dir, &env.wal_dir.0);
    let env = Env { director, ..env };
    let led = lead(&env, &[]).await;
    (env, led)
}

/// Takes the lead from `led`, whose clients then look for another leader.
pub(super) async fn fence(led: &Sd) {
    led.new_term(DEFAULT_NAMESPACE, Some(2), None)
        .await
        .unwrap();
}

pub(super) async fn settle() {
    oxia_rt::sleep(Duration::from_secs(1)).await;
}

pub(super) async fn within(call: impl Future<Output = ()>) -> bool {
    let mut call = pin!(call);
    let mut settled = pin!(settle());
    poll_fn(|cx| {
        if call.as_mut().poll(cx).is_ready() {
            return Poll::Ready(true);
        }
        settled.as_mut().poll(cx).map(|()| false)
    })
    .await
}

/// The keys, from "a", that take two responses of a List and of a RangeScan.
pub(super) fn many_keys() -> Vec<Vec<u8>> {
    (0..2100)
        .map(|i| format!("a-{i:04}-{}", "k".repeat(1024)).into_bytes())
        .collect()
}

pub(super) fn expected_keys(responses: &[&[&str]]) -> Vec<Vec<Vec<u8>>> {
    responses
        .iter()
        .map(|keys| keys.iter().map(|key| key.as_bytes().to_vec()).collect())
        .collect()
}

/// Sends `request` on the stream of `caller`, once it may.
pub(super) async fn write_on(caller: &CallerEnd, request: &WriteRequest) {
    caller.send(request.clone()).await;
}

/// The responses that are left on the stream of `caller`, and the status
/// that it ends with.
pub(super) async fn finish(caller: &CallerEnd) -> (Vec<Bytes>, Status) {
    let mut responses = Vec::new();
    loop {
        match caller.next().await {
            ToCaller::Message(message) => {
                responses.push(message);
            }
            ToCaller::Close(status) => return (responses, status),
        }
    }
}

/// What a caller reads.
#[derive(Debug)]
pub(super) enum ToCaller {
    Message(Bytes),
    Close(Status),
}

/// The client's end of a call. Dropped, the client is gone.
pub(super) struct CallerEnd {
    writes: mpsc::Sender<Option<WriteRequest>>,
    replies: RefCell<mpsc::Receiver<Bytes>>,
    status: RefCell<oneshot::Receiver<Status>>,
}

impl CallerEnd {
    /// Sends `write`, once there is room for it. The handler may have ended.
    pub(super) async fn send(&self, write: WriteRequest) {
        let _ = self.writes.send(Some(write)).await;
    }

    pub(super) async fn half_close(&self) {
        let _ = self.writes.send(None).await;
    }

    pub(super) async fn next(&self) -> ToCaller {
        let reply = poll_fn(|cx| self.replies.borrow_mut().poll_recv(cx));
        if let Some(message) = reply.await {
            return ToCaller::Message(message);
        }
        let status = poll_fn(|cx| pin!(&mut *self.status.borrow_mut()).poll(cx));
        ToCaller::Close(status.await.unwrap())
    }
}

/// The shard's end of a call to `method`.
pub(super) struct CallEnd {
    handlers: Rc<TestHandlers>,
    method: String,
    /// The request, which the transport read before the handler runs.
    request: Option<Bytes>,
    requests: Requests<WriteRequest>,
    replies: Replies,
    status: oneshot::Sender<Status>,
}

type TestDirector<F> = Director<F, GrpcReplicationProvider>;
type TestHandlers = Handlers<TestDirector<SimFs>>;

/// The replies of the service of `handlers` to a call of `method` with `request`, as the transport
/// gets them.
pub(super) async fn stream_of<F: Fs + 'static>(
    handlers: &Rc<Handlers<TestDirector<F>>>,
    method: &str,
    request: Bytes,
) -> ReplyStream {
    let service = ClientService {
        handlers: Rc::clone(handlers),
        tasks: Rc::new(Tasks::new(CancellationToken::new())),
    };
    let response = match method {
        "Read" => service.read(Request::new(view(request))).await,
        "List" => service.list(Request::new(view(request))).await,
        "RangeScan" => service.range_scan(Request::new(view(request))).await,
        "GetNotifications" => service.get_notifications(Request::new(view(request))).await,
        "GetSequenceUpdates" => {
            service
                .get_sequence_updates(Request::new(view(request)))
                .await
        }
        name => unreachable!("{name} doesn't stream its replies"),
    };
    response.unwrap().into_inner()
}

/// The view of `request`, as the codec decodes it.
pub(super) fn view<V: MessageView<'static>>(request: Bytes) -> OwnedView<V> {
    OwnedView::decode(request).unwrap()
}

/// The next reply of `stream`, or the status that it ends with, if it isn't `Ok`.
pub(super) async fn next_reply(stream: &mut ReplyStream) -> Option<Result<Bytes, Status>> {
    poll_fn(|cx| Pin::new(&mut *stream).poll_next(cx)).await
}

/// Sends the client the replies of `stream`, as the transport does: it takes none while the one
/// before it has to wait, and drops the stream once the client is gone.
async fn send_stream(mut stream: ReplyStream, replies: &Replies) -> Result<(), Status> {
    while let Some(reply) = next_reply(&mut stream).await {
        if replies.send(reply?).await.is_err() {
            break;
        }
    }
    Ok(())
}

/// Serves `end`, as the service of the data server does.
pub(super) async fn serve(led: &Sd, end: CallEnd) {
    let CallEnd {
        handlers,
        method,
        request,
        requests,
        replies,
        status,
    } = end;
    let served = if method == "WriteStream" {
        handlers.write_stream(led.id(), requests, replies).await
    } else {
        let request = request.unwrap();
        let handled = async {
            let answered = match method.as_str() {
                "Write" => {
                    let write = WriteRequest::decode_from_slice(&request).unwrap();
                    handlers.write(write).await
                }
                "CreateSession" => handlers.create_session(&view(request)).await,
                "KeepAlive" => handlers.keep_alive(&view(request)).await,
                "CloseSession" => handlers.close_session(&view(request)).await,
                method => {
                    let stream = stream_of(&handlers, method, request).await;
                    return send_stream(stream, &replies).await;
                }
            };
            let _ = replies.send(answered?).await;
            Ok(())
        };
        let (mut handled, mut gone) = (pin!(handled), pin!(replies.client_gone()));
        poll_fn(|cx| match gone.as_mut().poll(cx) {
            Poll::Ready(()) => Poll::Ready(Ok(())),
            Poll::Pending => handled.as_mut().poll(cx),
        })
        .await
    };
    let _ = status.send(served.err().unwrap_or_else(|| Status::ok("")));
}

/// The handlers of the calls to the shards of the slot of `env`, and to those whose leaders
/// the `assignments` name.
pub(super) fn handlers(env: &Env, assignments: SlotAssignments) -> Rc<TestHandlers> {
    Rc::new(Handlers {
        director: Rc::clone(&env.director),
        assignments: Rc::new(assignments),
    })
}

/// The calls of the clients to the shards of a slot.
pub(super) struct Calls(Rc<TestHandlers>);

impl Calls {
    pub(super) fn new(env: &Env) -> Self {
        Self::with_assignments(env, SlotAssignments::new())
    }

    /// As [`new`](Self::new), with the `assignments` that name the leaders on other servers.
    pub(super) fn with_assignments(env: &Env, assignments: SlotAssignments) -> Self {
        Calls(handlers(env, assignments))
    }

    /// Opens a call of `method` of `OxiaClient`.
    pub(super) fn open(
        &self,
        led: &Rc<Sd>,
        method: &str,
        request: Option<Bytes>,
    ) -> (CallerEnd, CallEnd) {
        self.open_with(led, method, request, AHEAD)
    }

    /// As [`open`](Self::open), with room for `ahead` replies.
    pub(super) fn open_with(
        &self,
        led: &Rc<Sd>,
        method: &str,
        request: Option<Bytes>,
        ahead: usize,
    ) -> (CallerEnd, CallEnd) {
        let (writes, taken) = mpsc::channel(ahead);
        let (replies, received) = mpsc::channel(ahead);
        let (status, ended) = oneshot::channel();
        let request = request.map(|request| name_shard(led.id(), &request));
        let caller = CallerEnd {
            writes,
            replies: received.into(),
            status: RefCell::new(ended),
        };
        let end = CallEnd {
            handlers: Rc::clone(&self.0),
            method: method.to_owned(),
            request,
            requests: Requests::new(taken),
            replies: Replies::new(replies),
            status,
        };
        (caller, end)
    }

    /// Opens a call as [`open`](Self::open), which the shard serves
    /// meanwhile: until the returned task ends.
    pub(super) fn stream(
        &self,
        led: &Rc<Sd>,
        method: &str,
        request: Option<Bytes>,
    ) -> (CallerEnd, oxia_rt::JoinHandle<()>) {
        let (caller, end) = self.open(led, method, request);
        let led = Rc::clone(led);
        let served = spawn(async move { serve(&led, end).await });
        (caller, served)
    }

    /// The status that a call of `method` with `request` ends with.
    pub(super) async fn end_of(&self, led: &Rc<Sd>, method: &str, request: &Bytes) -> Status {
        let (caller, served) = self.stream(led, method, Some(request.clone()));
        let (_, status) = finish(&caller).await;
        served.await.unwrap();
        status
    }

    /// Calls `method` with `request`: its responses, and the status it ends
    /// with.
    pub(super) async fn call(
        &self,
        led: &Rc<Sd>,
        method: &str,
        request: &impl Message,
    ) -> (Vec<Bytes>, Status) {
        let (caller, served) = self.stream(led, method, Some(message(request)));
        let answer = finish(&caller).await;
        served.await.unwrap();
        answer
    }
}

/// `request` for `shard`, unless it names another: the last one counts. The shard is
/// the field 1 of each request.
fn name_shard(shard: i64, request: &[u8]) -> Bytes {
    let shard = ReadRequest {
        shard: Some(shard),
        ..ReadRequest::default()
    };
    [&shard.encode_to_vec(), request].concat().into()
}

pub(super) fn message(request: &impl Message) -> Bytes {
    Bytes::from(request.encode_to_vec())
}

/// The lines that `body` logs from the service, from the debug level on.
pub(super) async fn capture_logs(body: impl Future<Output = ()>) -> Vec<String> {
    // With a second subscriber, each log asks the subscriber of its thread
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let logs = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .without_time()
        .with_writer({
            let logs = logs.clone();
            move || logs.clone()
        })
        .finish();
    let _logging = tracing::subscriber::set_default(subscriber);
    body.await;
    logs.text()
        .lines()
        .filter(|line| line.contains(" oxia_server::slot::data::service::client::handlers: "))
        .map(str::to_owned)
        .collect()
}
