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
use std::future::poll_fn;
use std::path::Path;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;
use std::{iter, thread};

use buffa::Message;
use bytes::Bytes;
use grpc_compio::CancellationHandle;
use grpc_compio::client::{Channel, ClientStream, Endpoint, GrpcService};
use grpc_compio::metadata::MetadataMap;
use http::{HeaderMap, HeaderName, HeaderValue};
use oxia_error::Status;
use oxia_proto::google::rpc::ErrorInfo;
use oxia_proto::replication::KeySortingType;
use oxia_rpc::grpc_server::{GrpcServer, Service};
use oxia_rt::Runtime;
use roble::sim::SimFs;
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use tokio::sync::{Barrier, watch};

use crate::manifest::Manifest;
use crate::router::inbox::{Inbox, Sender, ToCore, inbox};
use crate::router::no_shard::{CoordinatorRequest, serve_coordinator};
use crate::router::service::{ControlRouter, CoreState, InternalRouter, PublicRouter, serve_inbox};
use crate::router::shards::{Entry, Shard, Shards};
use crate::router::stream::{Cancelled, CoreId, ShardEnd, Streams, ToShard};
use crate::router::table::{ShardTable, ToControl};
use oxia_dscp::assignment::ShardAssignmentsDispatcher;

pub(super) const WRITE: &str = "/io.oxia.proto.v1.OxiaClient/Write";
pub(super) const WRITE_STREAM: &str = "/io.oxia.proto.v1.OxiaClient/WriteStream";
pub(super) const READ: &str = "/io.oxia.proto.v1.OxiaClient/Read";
pub(super) const NEW_TERM: &str = "/replication.OxiaCoordination/NewTerm";
pub(super) const BECOME_LEADER: &str = "/replication.OxiaCoordination/BecomeLeader";
pub(super) const ADD_FOLLOWER: &str = "/replication.OxiaCoordination/AddFollower";
pub(super) const GET_STATUS: &str = "/replication.OxiaCoordination/GetStatus";
pub(super) const DELETE_SHARD: &str = "/replication.OxiaCoordination/DeleteShard";
pub(super) const GET_INFO: &str = "/replication.OxiaCoordination/GetInfo";
pub(super) const REMOVE_OBSERVER: &str = "/replication.OxiaCoordination/RemoveObserver";
pub(super) const FREEZE_SHARD: &str = "/replication.OxiaCoordination/FreezeShard";
pub(super) const TRUNCATE: &str = "/replication.OxiaLogReplication/Truncate";
pub(super) const REPLICATE: &str = "/replication.OxiaLogReplication/Replicate";
pub(super) const SEND_SNAPSHOT: &str = "/replication.OxiaLogReplication/SendSnapshot";

/// A shard that serves its calls with a hook of the test's, and closes with
/// another.
pub(crate) struct FakeShard {
    pub(crate) id: i64,
    /// What the shard leaves by, until it does.
    pub(super) entry: Cell<Option<Entry<FakeShard>>>,
    serve: Rc<dyn Fn(Rc<FakeShard>, ShardEnd)>,
    close: Rc<dyn Fn(Rc<FakeShard>) -> Task>,
}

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

/// A core of a server.
pub(in crate::router) struct Core {
    pub(in crate::router) state: Rc<CoreState<FakeShard>>,
    /// To the control thread, for what the coordinator asks.
    coordinator: Sender<CoordinatorRequest>,
    /// Ends the streams of the assignments of the control router once dropped.
    closing: RefCell<Option<watch::Sender<()>>>,
    closed: watch::Receiver<()>,
    /// How many cores the server has.
    cores: usize,
}

/// The task that serves an inbox.
pub(crate) type Task = Pin<Box<dyn Future<Output = ()>>>;

impl Core {
    /// The first core of a server of `cores`, whose shards serve their calls
    /// with the hook `serve`.
    pub(super) fn new(
        runtime: &Runtime,
        cores: usize,
        serve: impl Fn(Rc<FakeShard>, ShardEnd) + 'static,
    ) -> Self {
        let (mut cores, tasks) = server(cores, serving(serve));
        spawn_all(runtime, tasks);
        cores.swap_remove(0)
    }

    /// The core `core`, with its `inbox`, of the server that has the
    /// `inboxes`, and whose control thread has the inboxes `control` and
    /// `coordinator`. It makes its shards with `new_shard`. With the task that
    /// serves its inbox.
    fn with_inbox(
        core: usize,
        inbox: Inbox<ToCore>,
        inboxes: Vec<Sender<ToCore>>,
        control: Sender<ToControl>,
        coordinator: Sender<CoordinatorRequest>,
        new_shard: impl Fn(i64, Entry<FakeShard>) -> FakeShard + 'static,
    ) -> (Self, Task) {
        let core = CoreId(core);
        let cores = inboxes.len();
        let state = Rc::new(CoreState {
            shards: Shards::new(core, control, new_shard),
            streams: Streams::new(core, inboxes),
            assignments: Rc::default(),
            instance_id: Rc::default(),
        });
        let task = serve_inbox(inbox, Rc::clone(&state));
        let (closing, closed) = watch::channel(());
        let core = Core {
            state,
            coordinator,
            closing: RefCell::new(Some(closing)),
            closed,
            cores,
        };
        (core, Box::pin(task))
    }

    /// Opens `shard` on the last core of the server, whose others get a shard
    /// first.
    pub(super) async fn open(&self, shard: i64) {
        for shard in (1000..).take(self.cores - 1).chain([shard]) {
            self.state.shards.ask(shard, true).await.unwrap();
        }
        let here = self.state.shards.running(shard).is_some();
        assert_eq!(here, self.cores == 1);
    }

    pub(in crate::router) fn public(
        &self,
        validate_authority: bool,
    ) -> Rc<PublicRouter<FakeShard>> {
        let state = Rc::clone(&self.state);
        Rc::new(PublicRouter::new(state, validate_authority))
    }

    /// The router of the port of a standalone server, with two shards.
    pub(in crate::router) fn standalone(&self) -> Rc<PublicRouter<FakeShard>> {
        let state = CoreState {
            shards: Rc::clone(&self.state.shards),
            streams: Rc::clone(&self.state.streams),
            assignments: Rc::new(ShardAssignmentsDispatcher::standalone(
                2,
                KeySortingType::UNKNOWN,
            )),
            instance_id: Rc::default(),
        };
        Rc::new(PublicRouter::new(Rc::new(state), false))
    }

    /// The router of the internal port, on a core that started bound to
    /// `instance_id`, if it has one.
    pub(in crate::router) fn internal(
        &self,
        instance_id: Option<&str>,
    ) -> Rc<InternalRouter<FakeShard>> {
        if let Some(id) = instance_id {
            self.state.instance_id.get_or_init(|| id.to_owned());
        }
        let state = Rc::clone(&self.state);
        Rc::new(InternalRouter::new(state))
    }

    /// The router of the calls that cross to the control thread, as this core
    /// would pass them, which started bound to `instance_id`, if it has one:
    /// it takes the core's copy of the id, which the control thread sets as
    /// it binds the server.
    pub(in crate::router) fn control(&self, instance_id: Option<&str>) -> Rc<ControlRouter> {
        if let Some(id) = instance_id {
            self.state.instance_id.get_or_init(|| id.to_owned());
        }
        let instance_id = Rc::clone(&self.state.instance_id);
        let coordinator = self.coordinator.clone();
        Rc::new(ControlRouter::new(
            coordinator,
            instance_id,
            self.closed.clone(),
        ))
    }

    /// Closes the server for the control router: it ends the streams of the
    /// assignments.
    pub(in crate::router) fn close_control(&self) {
        self.closing.borrow_mut().take();
    }
}

/// The `n` cores of a server, which makes its shards with `new_shard`, and the
/// tasks that serve its inboxes, as [`server_on`] has them.
pub(super) fn server(
    n: usize,
    new_shard: impl Fn(i64, Entry<FakeShard>) -> FakeShard + Clone + 'static,
) -> (Vec<Core>, Vec<Task>) {
    server_on(SimFs::new(), n, new_shard)
}

/// The `n` cores of a server, which has its `MANIFEST` on `fs`, and makes its
/// shards with `new_shard`. With the tasks that serve its inboxes: that of
/// each core, and the two of the control thread, for the coordinator, and, the
/// last, for the questions of the cores.
pub(in crate::router) fn server_on(
    fs: SimFs,
    n: usize,
    new_shard: impl Fn(i64, Entry<FakeShard>) -> FakeShard + Clone + 'static,
) -> (Vec<Core>, Vec<Task>) {
    let (senders, inboxes): (Vec<_>, Vec<_>) = iter::repeat_with(inbox).take(n).unzip();
    let (control, questions) = inbox();
    let (coordinator, requests) = inbox();
    let cores = iter::zip(0.., inboxes).map(|(core, inbox)| {
        let (senders, control) = (senders.clone(), control.clone());
        let coordinator = coordinator.clone();
        Core::with_inbox(
            core,
            inbox,
            senders,
            control,
            coordinator,
            new_shard.clone(),
        )
    });
    let (cores, mut tasks): (Vec<_>, Vec<_>) = cores.unzip();
    tasks.push(Box::pin(coordinator_task(fs, senders.clone(), requests)));
    tasks.push(Box::pin(control_task(senders, questions)));
    (cores, tasks)
}

/// Serves the inbox of the control thread with the `questions` of the cores,
/// whose inboxes have the `senders`.
async fn control_task(senders: Vec<Sender<ToCore>>, questions: Inbox<ToControl>) {
    let mut table = ShardTable::new(senders);
    questions.run(|letter| table.take(letter)).await;
}

/// Serves the inbox of the control thread with the `requests` of the
/// coordinator, in a server that has its `MANIFEST` on `fs`, and whose cores
/// have the inboxes of the `senders`.
async fn coordinator_task(
    fs: SimFs,
    senders: Vec<Sender<ToCore>>,
    requests: Inbox<CoordinatorRequest>,
) {
    let manifest = Manifest::open(fs, Path::new("db")).await.unwrap();
    serve_coordinator(requests, manifest, senders, Rc::default()).await;
}

/// Runs `calls` on each of two cores, until both are done. The cores and their
/// control thread run each on a thread of its own, as compio runs it. What
/// makes the shards of a core comes from `new_shard`, on its thread.
pub(in crate::router) fn on_two_threads<N, F>(
    new_shard: impl Fn() -> N + Clone + Send + 'static,
    calls: impl Fn(Runtime, Core) -> F + Clone + Send + 'static,
) where
    N: Fn(i64, Entry<FakeShard>) -> FakeShard + 'static,
    F: Future<Output = ()>,
{
    let (senders, inboxes): (Vec<_>, Vec<_>) = iter::repeat_with(inbox).take(2).unzip();
    let (control, questions) = inbox();
    let (coordinator, requests) = inbox();
    let control_thread = thread::spawn({
        let senders = senders.clone();
        move || {
            run_compio(async move {
                let task = coordinator_task(SimFs::new(), senders.clone(), requests);
                let task = Runtime::compio().spawn(task);
                control_task(senders, questions).await;
                task.await;
            });
        }
    });
    let done = Arc::new(Barrier::new(2));
    let cores = iter::zip(0.., inboxes).map(|(core, inbox)| {
        let (senders, control) = (senders.clone(), control.clone());
        let (coordinator, done) = (coordinator.clone(), Arc::clone(&done));
        let (new_shard, calls) = (new_shard.clone(), calls.clone());
        thread::spawn(move || {
            run_compio(async move {
                let runtime = Runtime::compio();
                let (core, mut task) =
                    Core::with_inbox(core, inbox, senders, control, coordinator, new_shard());
                let mut calls = pin!(async {
                    calls(runtime.clone(), core).await;
                    // The other core's calls, which need this one
                    let limit = Duration::from_secs(60);
                    runtime.timeout(limit, done.wait()).await.unwrap();
                });
                poll_fn(|cx| {
                    assert!(task.as_mut().poll(cx).is_pending());
                    calls.as_mut().poll(cx)
                })
                .await;
            });
        })
    });
    let cores: Vec<_> = cores.collect();
    drop((control, coordinator));
    for thread in cores.into_iter().chain([control_thread]) {
        thread.join().unwrap();
    }
}

pub(in crate::router) fn spawn_all(runtime: &Runtime, tasks: Vec<Task>) {
    for task in tasks {
        runtime.spawn(task).detach();
    }
}

/// What the fake shards did, in order.
#[derive(Debug, Clone, Default)]
pub(super) struct Log(Rc<RefCell<Vec<String>>>);

impl Log {
    pub(super) fn push(&self, event: impl Into<String>) {
        self.0.borrow_mut().push(event.into());
    }

    pub(super) fn take(&self) -> Vec<String> {
        self.0.take()
    }
}

/// A hook that serves each call with [`echo`].
pub(super) fn echoing(
    runtime: &Runtime,
    log: &Log,
    status: Status,
) -> impl Fn(Rc<FakeShard>, ShardEnd) + 'static {
    let (runtime, log) = (runtime.clone(), log.clone());
    move |shard, end| {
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

/// A hook that drops each call, which the shard then ends with `Internal`, or
/// that the router doesn't reach.
pub(crate) fn drop_call(_: Rc<FakeShard>, end: ShardEnd) {
    drop(end);
}

/// Runs `test` in a simulation.
pub(in crate::router) fn simulate<F: Future>(test: impl FnOnce(Runtime) -> F) -> F::Output {
    Runtime::block_on_compio(test).expect("compio starts")
}

/// Runs `test` in a simulation, with a server of one core, and then of two:
/// the shards that [`Core::open`] opens are on the router's core, and then on
/// the other.
pub(super) fn on_one_core_and_two<F: Future<Output = ()>>(test: impl Fn(Runtime, usize) -> F) {
    for cores in [1, 2] {
        simulate(|runtime| test(runtime, cores));
    }
}

/// Runs `future` on this thread, in a runtime of compio's.
fn run_compio<F: Future>(future: F) -> F::Output {
    compio::runtime::Runtime::new().unwrap().block_on(future)
}

/// A client of a server, over TCP: grpc-compio's channel to a port of
/// 127.0.0.1, whose calls carry the authority `a:1`.
#[derive(Clone)]
pub(crate) struct Client {
    runtime: Runtime,
    channel: Channel,
    port: u16,
    /// The server of the test, when the client started it.
    _server: Option<Rc<GrpcServer>>,
}

/// Starts a server of `service`, and returns a client of it.
pub(in crate::router) async fn connect<S: Service>(runtime: &Runtime, service: Rc<S>) -> Client {
    let started = GrpcServer::start(runtime, "test", "127.0.0.1:0", service, None, None);
    let server = started.await.unwrap();
    let port = server.port();
    Client {
        _server: Some(Rc::new(server)),
        ..client_of(runtime, port)
    }
}

impl Client {
    /// A client of the same server, whose calls carry `authority`.
    pub(in crate::router) fn with_authority(&self, authority: &str) -> Client {
        Client {
            channel: endpoint(self.port, authority).connect_lazy(),
            ..self.clone()
        }
    }

    /// A client of the same server, whose streams take `window` bytes of
    /// their responses until the test reads them: a client that is slow to
    /// read.
    pub(in crate::router) fn with_window(&self, window: u32) -> Client {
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
        _server: None,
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
pub(in crate::router) fn framed(messages: &[&[u8]]) -> Bytes {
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
pub(in crate::router) async fn start_open(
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
