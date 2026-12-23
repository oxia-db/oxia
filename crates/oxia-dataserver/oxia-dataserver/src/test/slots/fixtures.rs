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
//! A server of fake shards on real slots, and a client that calls its ports.

use std::cell::Cell;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use std::{fs, iter};

use buffa::Message;
use bytes::Bytes;
use grpc_compio::CancellationHandle;
use grpc_compio::client::{Channel, ClientStream, Endpoint, GrpcService};
use grpc_compio::metadata::MetadataMap;
use http::{HeaderMap, HeaderName, HeaderValue};
use oxia_error::{Code, Status};
use oxia_proto::google::rpc::ErrorInfo;
use oxia_rt::{JoinHandle, Runtime};
use oxia_stream::stream::{Cancelled, ShardEnd, ToShard};
use roble::FileFs;
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use tokio::sync::{Semaphore, oneshot};

use crate::manifest::Manifest;
use crate::server::ThreadError;
use crate::server::{Plan, Port, Running};
use crate::slots::{DpParts, Entry, Shard};

pub(crate) const WRITE: &str = "/io.oxia.proto.v1.OxiaClient/Write";
pub(crate) const WRITE_STREAM: &str = "/io.oxia.proto.v1.OxiaClient/WriteStream";
pub(crate) const READ: &str = "/io.oxia.proto.v1.OxiaClient/Read";
pub(crate) const NEW_TERM: &str = "/replication.OxiaCoordination/NewTerm";
pub(crate) const BECOME_LEADER: &str = "/replication.OxiaCoordination/BecomeLeader";
pub(crate) const ADD_FOLLOWER: &str = "/replication.OxiaCoordination/AddFollower";
pub(crate) const GET_STATUS: &str = "/replication.OxiaCoordination/GetStatus";
pub(crate) const DELETE_SHARD: &str = "/replication.OxiaCoordination/DeleteShard";
pub(crate) const GET_INFO: &str = "/replication.OxiaCoordination/GetInfo";
pub(crate) const REMOVE_OBSERVER: &str = "/replication.OxiaCoordination/RemoveObserver";
pub(crate) const FREEZE_SHARD: &str = "/replication.OxiaCoordination/FreezeShard";
pub(crate) const TRUNCATE: &str = "/replication.OxiaLogReplication/Truncate";
pub(crate) const REPLICATE: &str = "/replication.OxiaLogReplication/Replicate";
pub(crate) const SEND_SNAPSHOT: &str = "/replication.OxiaLogReplication/SendSnapshot";

/// The header with the id of the instance that the tests bind their server to.
pub(crate) const ID: (&str, &str) = ("instance-id", "cluster-a");

/// A shard that serves its calls with a hook of the test's, and closes with
/// another.
pub(crate) struct FakeShard {
    pub(crate) id: i64,
    /// What the shard leaves by, until it does.
    pub(crate) entry: Cell<Option<Entry<FakeShard>>>,
    serve: Rc<dyn Fn(Rc<FakeShard>, ShardEnd)>,
    close: Rc<dyn Fn(Rc<FakeShard>) -> Task>,
}

/// What a hook does, as a future.
pub(crate) type Task = Pin<Box<dyn Future<Output = ()>>>;

impl Shard for FakeShard {
    fn open(self: Rc<Self>, stream: ShardEnd) {
        let serve = Rc::clone(&self.serve);
        serve(self, stream);
    }

    fn close(self: Rc<Self>) -> impl Future<Output = ()> {
        let close = Rc::clone(&self.close);
        close(self)
    }
}

/// Makes the shards that serve their calls with the hook `serve`, and close
/// at once.
pub(crate) fn serving(
    serve: impl Fn(Rc<FakeShard>, ShardEnd) + 'static,
) -> impl Fn(i64, Entry<FakeShard>) -> FakeShard + Clone + 'static {
    serving_and_closing(serve, |_| Box::pin(async {}))
}

/// Makes the shards that serve their calls with the hook `serve`, and close
/// with the hook `close`.
pub(crate) fn serving_and_closing(
    serve: impl Fn(Rc<FakeShard>, ShardEnd) + 'static,
    close: impl Fn(Rc<FakeShard>) -> Task + 'static,
) -> impl Fn(i64, Entry<FakeShard>) -> FakeShard + Clone + 'static {
    let serve: Rc<dyn Fn(Rc<FakeShard>, ShardEnd)> = Rc::new(serve);
    let close: Rc<dyn Fn(Rc<FakeShard>) -> Task> = Rc::new(close);
    move |id, entry| FakeShard {
        id,
        entry: Cell::new(Some(entry)),
        serve: Rc::clone(&serve),
        close: Rc::clone(&close),
    }
}

/// A server on slots, whose shards are fake.
pub(crate) struct TestServer {
    public: u16,
    internal: u16,
    data_slots: usize,
    close: Option<oneshot::Sender<std::convert::Infallible>>,
    served: Option<JoinHandle<Result<(), ThreadError>>>,
    runtime: Runtime,
    dir: PathBuf,
}

impl TestServer {
    /// A server of `data_slots`, bound to the instance `instance_id` if there
    /// is one, whose shards serve their calls with the hook `serve`, on the
    /// runtime of their slot.
    pub(crate) async fn start(
        runtime: &Runtime,
        data_slots: usize,
        instance_id: Option<&str>,
        serve: impl Fn(&Runtime, Rc<FakeShard>, ShardEnd) + Clone + Send + 'static,
    ) -> Self {
        Self::with_shards(runtime, data_slots, instance_id, false, move |runtime| {
            let (runtime, serve) = (runtime.clone(), serve.clone());
            serving(move |shard, end| {
                // A call of `open`, which isn't one of the test
                if end.head().metadata.contains_key("x-open") {
                    return end.close(ok());
                }
                serve(&runtime, shard, end);
            })
        })
        .await
    }

    /// As [`start`](Self::start), with the shards that `new_shards` makes on
    /// each slot, and the check of the authorities if `validate`.
    pub(crate) async fn with_shards<N>(
        runtime: &Runtime,
        data_slots: usize,
        instance_id: Option<&str>,
        validate: bool,
        new_shards: impl Fn(&Runtime) -> N + Clone + Send + 'static,
    ) -> Self
    where
        N: Fn(i64, Entry<FakeShard>) -> FakeShard + 'static,
    {
        static DIRS: AtomicUsize = AtomicUsize::new(0);
        let dir = DIRS.fetch_add(1, Ordering::Relaxed);
        let dir = format!("oxia-slots-{}-{dir}", std::process::id());
        let dir = std::env::temp_dir().join(dir);
        let mut manifest = Manifest::open(FileFs, &dir).await.unwrap();
        if let Some(instance_id) = instance_id {
            manifest.set_instance_id(instance_id).await.unwrap();
        }
        let (public, public_ports) = listen(data_slots).await;
        let (internal, internal_ports) = listen(data_slots).await;
        let factories = iter::repeat_with(|| {
            let new_shards = new_shards.clone();
            Box::new(move |runtime: &Runtime, _: &_, _: &_| DpParts {
                new_shard: Box::new(new_shards(runtime)),
                close: None,
                lead: None,
            }) as _
        });
        let mut running = Running::start(Plan {
            manifest: Some(manifest),
            standalone: None,
            authority_validation: validate,
            factories: factories.take(data_slots).collect(),
            public: public_ports,
            internal: Some(internal_ports),
        });
        running.started().await.unwrap();
        let (close, closing) = oneshot::channel();
        TestServer {
            public,
            internal,
            data_slots,
            close: Some(close),
            served: Some(runtime.spawn(running.serve(closing))),
            runtime: runtime.clone(),
            dir,
        }
    }

    /// As [`start`](Self::start), with a shard on each slot whose close waits
    /// for a permit: a server that closes keeps its ports until it has them.
    pub(crate) async fn holding(
        runtime: &Runtime,
        data_slots: usize,
        validate: bool,
    ) -> (Self, Arc<Semaphore>) {
        let release = Arc::new(Semaphore::new(0));
        let new_shards = {
            let release = Arc::clone(&release);
            move |_: &Runtime| {
                let release = Arc::clone(&release);
                serving_and_closing(
                    |_, end| end.close(ok()),
                    move |_| {
                        let release = Arc::clone(&release);
                        Box::pin(async move { release.acquire().await.unwrap().forget() })
                    },
                )
            }
        };
        let server =
            Self::with_shards(runtime, data_slots, Some("cluster-a"), validate, new_shards).await;
        server.open(1).await;
        (server, release)
    }

    pub(crate) fn dir(&self) -> &Path {
        &self.dir
    }

    /// A client of the public port.
    pub(crate) fn public(&self) -> Client {
        client_of(&self.runtime, self.public)
    }

    /// A client of the internal port.
    pub(crate) fn internal(&self) -> Client {
        client_of(&self.runtime, self.internal)
    }

    /// Opens a shard for each slot, the last one `shard`.
    pub(crate) async fn open(&self, shard: i64) {
        let client = self.internal();
        for shard in (100..).take(self.data_slots - 1).chain([shard]) {
            let message = [0x10, u8::try_from(shard).unwrap()];
            let (response, _send) =
                start(&client, NEW_TERM, &[ID, ("x-open", "")], &[&message]).await;
            assert_eq!(answer(response).await, expected(&[], &ok()));
        }
    }

    /// Starts the close of the server, and returns what waits for its end.
    pub(crate) fn closing(&mut self) -> JoinHandle<Result<(), ThreadError>> {
        drop(self.close.take());
        self.served.take().expect("closed once")
    }

    /// Closes the server.
    pub(crate) async fn close(mut self) {
        self.closing().await.unwrap();
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

/// A port of 127.0.0.1 for each of the `data_slots`, and its number.
async fn listen(data_slots: usize) -> (u16, Vec<Port>) {
    let count = data_slots.try_into().unwrap();
    let sockets: Vec<TcpListener> = oxia_http::bind("test", "127.0.0.1:0", count).await.unwrap();
    let port = sockets[0].local_addr().unwrap().port();
    let ports = sockets.into_iter().map(|socket| Port {
        socket,
        tls: None,
        authentication: None,
    });
    (port, ports.collect())
}

/// What the fake shards did, in order, on any slot.
#[derive(Debug, Clone, Default)]
pub(crate) struct Log(Arc<Mutex<Vec<String>>>);

impl Log {
    pub(crate) fn push(&self, event: impl Into<String>) {
        self.0.lock().unwrap().push(event.into());
    }

    pub(crate) fn take(&self) -> Vec<String> {
        std::mem::take(&mut self.0.lock().unwrap())
    }
}

/// A hook that serves each call with [`echo`].
pub(crate) fn echoing(
    log: &Log,
    status: Status,
) -> impl Fn(&Runtime, Rc<FakeShard>, ShardEnd) + Clone + Send + 'static {
    let log = log.clone();
    move |runtime, shard, end| {
        let echo = echo(log.clone(), shard.id, end, status.clone());
        runtime.spawn(echo).detach();
    }
}

/// Logs the head and the frames of a call, sends back each request message,
/// and ends the call with `status` at the end of the request.
async fn echo(log: Log, id: i64, end: ShardEnd, status: Status) {
    let head = end.head();
    log.push(format!(
        "open {} of {id}: shard {}, term {:?}, deadline {}, x-test {:?}",
        head.method.name,
        head.shard,
        head.term,
        head.deadline.is_some(),
        head.metadata.get("x-test"),
    ));
    if head.method.kind.client_streaming() {
        end.grant(1);
    }
    loop {
        match end.next().await {
            ToShard::Message(message) => {
                log.push(format!("message {message:?}"));
                end.send(message).await.unwrap();
                end.grant(1);
            }
            ToShard::HalfClose => {
                log.push("half-close");
                return end.close(status);
            }
            ToShard::Cancel => unreachable!("the client waits for the answer"),
        }
    }
}

/// A hook that ends each call with `Ok`.
pub(crate) fn accept(_: &Runtime, _: Rc<FakeShard>, end: ShardEnd) {
    end.close(ok());
}

/// A hook that drops each call, which the shard then ends with `Internal`, or
/// that the server doesn't pass to a shard.
pub(crate) fn drop_call(_: Rc<FakeShard>, end: ShardEnd) {
    drop(end);
}

/// As [`drop_call`], for a [`TestServer`].
pub(crate) fn drop_calls(_: &Runtime, _: Rc<FakeShard>, end: ShardEnd) {
    drop(end);
}

pub(crate) fn ok() -> Status {
    Status::new(Code::Ok, "")
}

/// Runs `test` on a runtime of compio's.
pub(crate) fn run<F: Future>(test: impl FnOnce(Runtime) -> F) -> F::Output {
    Runtime::block_on_compio(test).expect("compio starts")
}

/// Runs `test` with a server of one data slot, and then of two.
pub(crate) fn on_one_slot_and_two<F: Future<Output = ()>>(test: impl Fn(Runtime, usize) -> F) {
    for data_slots in [1, 2] {
        run(|runtime| test(runtime, data_slots));
    }
}

/// A client of a server, over TCP: grpc-compio's channel to a port of
/// 127.0.0.1, whose calls carry the authority `a:1`.
#[derive(Clone)]
pub(crate) struct Client {
    runtime: Runtime,
    channel: Channel,
    port: u16,
}
impl Client {
    /// A client of the same server, whose calls carry `authority`.
    pub(crate) fn with_authority(&self, authority: &str) -> Client {
        Client {
            channel: endpoint(self.port, authority).connect_lazy(),
            ..self.clone()
        }
    }

    /// A client of the same server, whose streams take `window` bytes of
    /// their responses until the test reads them: a client that is slow to
    /// read.
    pub(crate) fn with_window(&self, window: u32) -> Client {
        let endpoint = endpoint(self.port, "a:1").initial_stream_window_size(window);
        Client {
            channel: endpoint.connect_lazy(),
            ..self.clone()
        }
    }
}

/// A client of the server on `port` of 127.0.0.1.
pub(crate) fn client_of(runtime: &Runtime, port: u16) -> Client {
    Client {
        runtime: runtime.clone(),
        channel: endpoint(port, "a:1").connect_lazy(),
        port,
    }
}

/// The endpoint of `port` of 127.0.0.1, whose calls carry `authority`, with
/// the windows of HTTP/2 of Oxia's clients, as grpc-go's: 65,535 bytes.
fn endpoint(port: u16, authority: &str) -> Endpoint {
    let endpoint = Endpoint::from_shared(format!("http://127.0.0.1:{port}")).unwrap();
    endpoint
        .authority(authority.parse().unwrap())
        .initial_stream_window_size(65_535)
        .initial_connection_window_size(65_535)
}

/// The response of a call: its stream, or the status that it failed to open
/// with.
pub(crate) struct Response(Result<Rc<ClientStream>, grpc_compio::Status>);

impl Response {
    /// The next response message, or None once the call has ended.
    pub(crate) async fn next(&self) -> Option<Bytes> {
        let stream = self.0.as_ref().ok()?;
        stream.message().await.ok().flatten()
    }

    /// The code of the status that the call ends with, after the messages
    /// that the test hasn't taken.
    pub(crate) async fn end(self) -> String {
        answer(self).await.1.0
    }
}

/// The request of a call, whose messages a task sends in order.
pub(crate) struct Sending {
    runtime: Runtime,
    messages: UnboundedSender<Option<Bytes>>,
    cancel: Option<CancellationHandle>,
    stream: Option<Rc<ClientStream>>,
}

impl Sending {
    /// Sends the messages of `body`, each after its prefix of 5 bytes, as they
    /// go on the wire, and ends the request after them when `end`. The
    /// messages are uncompressed: grpc-compio compresses none.
    pub(crate) fn send_data(&mut self, body: Bytes, end: bool) -> Result<(), Cancelled> {
        let mut body = &body[..];
        while !body.is_empty() {
            assert_eq!(body[0], 0, "a compressed message");
            let len = u32::from_be_bytes(body[1..5].try_into().unwrap()) as usize;
            let message = Bytes::copy_from_slice(&body[5..5 + len]);
            self.messages.send(Some(message)).map_err(|_| Cancelled)?;
            body = &body[5 + len..];
        }
        if end {
            self.messages.send(None).map_err(|_| Cancelled)?;
        }
        Ok(())
    }

    /// Cancels the call, as the cancel of grpc-go's context does: the server
    /// sees the client reset it with `CANCEL`.
    pub(crate) fn cancel(&mut self) {
        if let Some(cancel) = self.cancel.take() {
            cancel.cancel();
        }
        // grpc-compio resets the call once a task polls it
        if let Some(stream) = self.stream.clone() {
            let reset = async move { drop(stream.message().await) };
            self.runtime.spawn(reset).detach();
        }
    }
}

/// Starts a call to `path` with the headers `fields`, and sends the request
/// `messages`, which end the request.
pub(crate) async fn start(
    client: &Client,
    path: &str,
    fields: &[(&str, &str)],
    messages: &[&[u8]],
) -> (Response, Sending) {
    let (response, mut send) = start_open(client, path, fields).await;
    send.send_data(framed(messages), true).unwrap();
    (response, send)
}

/// The `messages`, each with its prefix, as they go in the body of a request.
pub(crate) fn framed(messages: &[&[u8]]) -> Bytes {
    let mut body = Vec::new();
    for message in messages {
        let len = u32::try_from(message.len()).unwrap();
        body.push(0);
        body.extend_from_slice(&len.to_be_bytes());
        body.extend_from_slice(message);
    }
    Bytes::from(body)
}

/// Starts a call to `path` with the headers `fields`, and leaves its request
/// open. A field `grpc-timeout`, in seconds (`5S`), is the call's deadline.
pub(crate) async fn start_open(
    client: &Client,
    path: &str,
    fields: &[(&str, &str)],
) -> (Response, Sending) {
    let mut headers = HeaderMap::new();
    let mut timeout = None;
    for &(name, value) in fields {
        if name == "grpc-timeout" {
            let seconds = value.strip_suffix('S').unwrap().parse().unwrap();
            timeout = Some(Duration::from_secs(seconds));
            continue;
        }
        let name = HeaderName::from_bytes(name.as_bytes()).unwrap();
        headers.append(name, HeaderValue::from_str(value).unwrap());
    }
    let mut request = grpc_compio::Request::new(());
    *request.metadata_mut() = MetadataMap::from_headers(headers);
    if let Some(timeout) = timeout {
        request.set_timeout(timeout);
    }
    let cancel = request.cancellation_handle();
    let opened = client.channel.call(path, request, usize::MAX).await;
    let (messages, mut queued) = unbounded_channel::<Option<Bytes>>();
    let opened = opened.map(Rc::new);
    if let Ok(stream) = &opened {
        let stream = Rc::clone(stream);
        let sending = async move {
            while let Some(message) = queued.recv().await {
                match message {
                    Some(message) => {
                        if stream.send_message(message).await.is_err() {
                            return;
                        }
                    }
                    None => return stream.close_send(),
                }
            }
        };
        client.runtime.spawn(sending).detach();
    }
    let send = Sending {
        runtime: client.runtime.clone(),
        messages,
        cancel: Some(cancel),
        stream: opened.as_ref().ok().map(Rc::clone),
    };
    (Response(opened), send)
}

/// What a call answered: its response messages, and the code, the message
/// and the details of its status, with the details decoded.
pub(crate) type Answer = (Vec<Bytes>, (String, String, Option<Details>));

/// The code and the message of a `google.rpc.Status`, and the type and the
/// `ErrorInfo` of each of its details: the metadata of an `ErrorInfo` is a
/// map, whose entries the details carry in any order.
type Details = (i32, String, Vec<(String, ErrorInfo)>);

/// The answer of a call, once it ends.
pub(crate) async fn answer(response: Response) -> Answer {
    let stream = match response.0 {
        Ok(stream) => stream,
        Err(status) => return (Vec::new(), status_of(&status)),
    };
    let mut messages = Vec::new();
    loop {
        match stream.message().await {
            Ok(Some(message)) => messages.push(message),
            Ok(None) => return (messages, ("0".to_owned(), String::new(), None)),
            Err(status) => return (messages, status_of(&status)),
        }
    }
}

/// The answer of a call that sends `messages`, and ends with `status`.
pub(crate) fn expected(messages: &[&[u8]], status: &Status) -> Answer {
    let messages = messages
        .iter()
        .map(|message| Bytes::copy_from_slice(message))
        .collect();
    (messages, status_of(&status.clone().into_compio()))
}

/// The code, the message and the details of `status`.
fn status_of(status: &grpc_compio::Status) -> (String, String, Option<Details>) {
    let code = (status.code() as i32).to_string();
    let details = (!status.details().is_empty()).then(|| decode_details(status.details()));
    (code, status.message().to_owned(), details)
}

/// The details of a status, from the `google.rpc.Status` that carries them.
fn decode_details(bytes: &[u8]) -> Details {
    let status = oxia_proto::google::rpc::Status::decode_from_slice(bytes).unwrap();
    let infos = status
        .details
        .iter()
        .map(|detail| {
            let info = ErrorInfo::decode_from_slice(&detail.value).unwrap();
            (detail.type_url.clone(), info)
        })
        .collect();
    (status.code, status.message, infos)
}
