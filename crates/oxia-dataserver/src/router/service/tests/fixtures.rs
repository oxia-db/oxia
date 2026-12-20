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
use std::future::{pending, poll_fn};
use std::path::Path;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context, Waker};
use std::time::Duration;
use std::{iter, thread};

use base64::Engine;
use base64::engine::general_purpose::STANDARD_NO_PAD;
use buffa::Message;
use bytes::Bytes;
use h2::client::{ResponseFuture, SendRequest};
use http::{HeaderName, HeaderValue, Request};
use oxia_common::rpc::grpc::{MessageDeframer, Status, encode_details, encode_message};
use oxia_common::rpc::grpc_server::{Service, serve_connection};
use oxia_proto::google::rpc::ErrorInfo;
use oxia_proto::replication::KeySortingType;
use oxia_runtime::{Runtime, Simulation};
use roble::sim::SimFs;
use tokio::io::duplex;
use tokio::sync::Barrier;

use crate::assignment::ShardAssignmentsDispatcher;
use crate::manifest::Manifest;
use crate::router::inbox::{Inbox, Sender, ToCore, inbox};
use crate::router::no_shard::{CoordinatorRequest, serve_coordinator};
use crate::router::service::{CoreState, InternalRouter, PublicRouter, serve_inbox};
use crate::router::shards::{Entry, Shard, Shards};
use crate::router::stream::{CoreId, ShardEnd, Streams, ToShard};
use crate::router::table::{ShardTable, ToControl};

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
        let core = Core {
            state,
            coordinator,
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
        Rc::new(InternalRouter::new(state, self.coordinator.clone()))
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
    serve_coordinator(requests, manifest, senders).await;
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

/// Serves an inbox with its `task`, as a thread that has other work does:
/// from time to time.
pub(in crate::router) async fn now_and_then(runtime: Runtime, mut task: Task) {
    loop {
        let mut cx = Context::from_waker(Waker::noop());
        assert!(task.as_mut().poll(&mut cx).is_pending());
        pause(&runtime).await;
    }
}

/// Leaves the other tasks some time, or none.
pub(in crate::router) async fn pause(runtime: &Runtime) {
    let pause = Duration::from_millis(runtime.random_below(4));
    runtime.sleep(pause).await;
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
    let simulation = Simulation::new(0);
    simulation.block_on(test(simulation.runtime()))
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

/// A connection of h2's client to a server of `service`.
pub(in crate::router) async fn connect<S: Service>(
    runtime: &Runtime,
    service: Rc<S>,
) -> SendRequest<Bytes> {
    let (client_io, server_io) = duplex(1 << 20);
    let served = serve_connection(runtime.clone(), server_io, service, pending());
    runtime.spawn(served).detach();
    let (client, connection) = h2::client::handshake(client_io).await.unwrap();
    runtime
        .spawn(async move {
            let _ = connection.await;
        })
        .detach();
    client
}

/// Starts a call to `path` with the headers `fields`, and sends the request
/// `messages`, which end the request.
pub(crate) async fn start(
    client: &SendRequest<Bytes>,
    path: &str,
    fields: &[(&str, &str)],
    messages: &[&[u8]],
) -> (ResponseFuture, h2::SendStream<Bytes>) {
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
/// open.
pub(in crate::router) async fn start_open(
    client: &SendRequest<Bytes>,
    path: &str,
    fields: &[(&str, &str)],
) -> (ResponseFuture, h2::SendStream<Bytes>) {
    let mut client = client.clone().ready().await.unwrap();
    client.send_request(request(path, fields), false).unwrap()
}

/// The head of a call to `path` with the headers `fields`, at the authority
/// `a:1`.
pub(in crate::router) fn request(path: &str, fields: &[(&str, &str)]) -> Request<()> {
    let mut request = Request::builder()
        .method("POST")
        .uri(format!("http://a:1{path}"))
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .body(())
        .unwrap();
    for &(name, value) in fields {
        let name = HeaderName::from_bytes(name.as_bytes()).unwrap();
        let value = HeaderValue::from_str(value).unwrap();
        request.headers_mut().append(name, value);
    }
    request
}

/// What a call answered: its response messages, and the code, the message
/// and the details of its status, as the headers carry them, with the details
/// decoded.
pub(crate) type Answer = (Vec<Bytes>, (String, String, Option<Details>));

/// The code and the message of a `google.rpc.Status`, and the type and the
/// `ErrorInfo` of each of its details: the metadata of an `ErrorInfo` is a
/// map, whose entries the details carry in any order.
type Details = (i32, String, Vec<(String, ErrorInfo)>);

/// The answer of a call, once it ends.
pub(crate) async fn answer(response: ResponseFuture) -> Answer {
    let (head, mut body) = response.await.unwrap().into_parts();
    let mut deframer = MessageDeframer::new(usize::MAX);
    let mut messages = Vec::new();
    while let Some(data) = body.data().await {
        let data = data.unwrap();
        body.flow_control().release_capacity(data.len()).unwrap();
        deframer.push(data);
        while let Some(message) = deframer.take_message().unwrap() {
            messages.push(message);
        }
    }
    let trailers = body.trailers().await.unwrap();
    let fields = trailers.as_ref().unwrap_or(&head.headers);
    let field = |name: &str| {
        let value = fields.get(name)?;
        Some(value.to_str().unwrap().to_owned())
    };
    let status = (
        field("grpc-status").unwrap(),
        field("grpc-message").unwrap(),
        field("grpc-status-details-bin")
            .as_deref()
            .map(decode_details),
    );
    (messages, status)
}

/// The answer of a call that sends `messages`, and ends with `status`.
pub(crate) fn expected(messages: &[&[u8]], status: &Status) -> Answer {
    let messages = messages
        .iter()
        .map(|message| Bytes::copy_from_slice(message))
        .collect();
    let code = (status.code() as i32).to_string();
    let message = encode_message(status.message()).into_owned();
    let details = encode_details(status).as_deref().map(decode_details);
    (messages, (code, message, details))
}

/// The details of a status, from the value of its `grpc-status-details-bin`.
fn decode_details(value: &str) -> Details {
    let bytes = STANDARD_NO_PAD.decode(value).unwrap();
    let status = oxia_proto::google::rpc::Status::decode_from_slice(&bytes).unwrap();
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
