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
use std::future::{pending, poll_fn};
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;
use std::time::Duration;

use buffa::Message;
use bytes::Bytes;
use oxia_config::DEFAULT_NAMESPACE;
use oxia_db::tests::Logs;
use oxia_dsapi::assignment::ShardAssignmentsDispatcher;
use oxia_dsapi::stream::{LocalClient, Replies, Requests};
use oxia_dsdp::rpc::rpc_provider::ReplicationRpcProvider;
use oxia_dsdp::shard::director::tests::{Env, Sd};
use oxia_dsdp::shard::term::Leadership;
use oxia_error::Status;
use oxia_proto::io::oxia::proto::v1::{ReadRequest, WriteRequest};
use oxia_proto::replication::Feature;
use roble::sim::SimFs;
use tokio::sync::oneshot;

use crate::service::client::client::Leaders;
use crate::service::client::{notifications, reads, sessions, writes};

pub(super) const SHARD: i64 = 1;

/// The messages that wait for either end of a call.
pub(super) const AHEAD: usize = 2;

/// The director of [`SHARD`], whose leader leads term 1 alone, with
/// `features`.
pub(super) async fn lead(env: &Env, features: &[Feature]) -> Rc<Sd> {
    lead_with(env, features, 1).await
}

pub(super) async fn lead_with(env: &Env, features: &[Feature], replication_factor: u32) -> Rc<Sd> {
    let led = env.shard(SHARD);
    led.new_term(DEFAULT_NAMESPACE, 1, None).await.unwrap();
    let leadership = Leadership {
        term: 1,
        replication_factor,
        features_supported: features.iter().map(|f| (*f).into()).collect(),
        ..Leadership::default()
    };
    let leading = led.become_leader(DEFAULT_NAMESPACE, &leadership, pending());
    leading.await.unwrap();
    led
}

/// Takes the lead from `led`, whose clients then look for another leader.
pub(super) async fn fence(led: &Sd) {
    led.new_term(DEFAULT_NAMESPACE, 2, None).await.unwrap();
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
    caller.send(Bytes::from(request.encode_to_vec())).await;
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
    client: LocalClient,
    status: RefCell<oneshot::Receiver<Status>>,
}

impl CallerEnd {
    pub(super) async fn send(&self, message: impl Into<Bytes>) {
        self.client.send(message).await;
    }

    pub(super) async fn half_close(&self) {
        self.client.finish().await;
    }

    pub(super) async fn next(&self) -> ToCaller {
        if let Some(message) = self.client.next().await {
            return ToCaller::Message(message);
        }
        let status = poll_fn(|cx| pin!(&mut *self.status.borrow_mut()).poll(cx));
        ToCaller::Close(status.await.unwrap())
    }
}

/// The shard's end of a call to `method`.
pub(super) struct CallEnd {
    leaders: Rc<TestLeaders>,
    method: String,
    /// The request, which the transport read before the handler runs.
    request: Option<Bytes>,
    requests: Requests,
    replies: Replies,
    status: oneshot::Sender<Status>,
}

type TestLeaders = Leaders<SimFs, ReplicationRpcProvider>;

/// Serves `end`, as the service of the data server does.
pub(super) async fn serve(led: &Sd, end: CallEnd) {
    let CallEnd {
        leaders,
        method,
        request,
        requests,
        replies,
        status,
    } = end;
    let served = if method == "WriteStream" {
        writes::write_stream(&leaders, led.shard(), requests, replies).await
    } else {
        let request = request.unwrap();
        let handled = async {
            let (leaders, request) = (&*leaders, &request[..]);
            let answered = match method.as_str() {
                "Read" => return reads::read(leaders, request, &replies).await,
                "List" => return reads::list(leaders, request, &replies).await,
                "RangeScan" => return reads::range_scan(leaders, request, &replies).await,
                "GetNotifications" => {
                    return notifications::get_notifications(leaders, request, &replies).await;
                }
                "GetSequenceUpdates" => {
                    return notifications::get_sequence_updates(leaders, request, &replies).await;
                }
                "Write" => writes::write(leaders, request).await,
                "CreateSession" => sessions::create_session(leaders, request).await,
                "KeepAlive" => sessions::keep_alive(leaders, request).await,
                "CloseSession" => sessions::close_session(leaders, request).await,
                name => unreachable!("{name} is not for a shard"),
            };
            let _ = replies.send(answered?).await;
            Ok(())
        };
        if ["Write", "CreateSession", "CloseSession"].contains(&method.as_str()) {
            // To its end
            handled.await
        } else {
            let (mut handled, mut gone) = (pin!(handled), pin!(replies.client_gone()));
            poll_fn(|cx| match gone.as_mut().poll(cx) {
                Poll::Ready(()) => Poll::Ready(Ok(())),
                Poll::Pending => handled.as_mut().poll(cx),
            })
            .await
        }
    };
    let _ = status.send(served.err().unwrap_or_else(|| Status::ok("")));
}

/// The leaders on the core of `env`, whose clients find the others with `assignments`.
pub(super) fn leaders(env: &Env, assignments: ShardAssignmentsDispatcher) -> Rc<TestLeaders> {
    Rc::new(Leaders::new(Rc::clone(&env.director), Rc::new(assignments)))
}

/// The calls of the clients to the shards of a core.
pub(super) struct Calls(Rc<TestLeaders>);

impl Calls {
    pub(super) fn new(env: &Env) -> Self {
        Self::with_assignments(env, ShardAssignmentsDispatcher::new())
    }

    /// As [`new`](Self::new), with the `assignments` that name the leaders on other servers.
    pub(super) fn with_assignments(env: &Env, assignments: ShardAssignmentsDispatcher) -> Self {
        Calls(leaders(env, assignments))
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
        let (client, requests, replies) = LocalClient::open(ahead);
        let (status, ended) = oneshot::channel();
        let request = request.map(|request| name_shard(led.shard(), &request));
        let caller = CallerEnd {
            client,
            status: RefCell::new(ended),
        };
        let end = CallEnd {
            leaders: Rc::clone(&self.0),
            method: method.to_owned(),
            request,
            requests,
            replies,
            status,
        };
        (caller, end)
    }

    /// Opens a call as [`open`](Self::open), which the shard serves
    /// meanwhile: until the returned task ends.
    pub(super) fn stream(
        &self,
        director: &Rc<Sd>,
        method: &str,
        request: Option<Bytes>,
    ) -> (CallerEnd, oxia_rt::JoinHandle<()>) {
        let (caller, end) = self.open(director, method, request);
        let director = Rc::clone(director);
        let runtime = director.runtime().clone();
        let served = runtime.spawn(async move { serve(&director, end).await });
        (caller, served)
    }

    /// Calls `method` with `request`: its responses, and the status it ends
    /// with.
    pub(super) async fn call(
        &self,
        director: &Rc<Sd>,
        method: &str,
        request: &impl Message,
    ) -> (Vec<Bytes>, Status) {
        let (caller, served) = self.stream(director, method, Some(message(request)));
        let answer = finish(&caller).await;
        served.await;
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

/// The lines that `run` logs from the module, from the debug level on.
pub(in crate::service::client) fn capture_logs(run: impl FnOnce()) -> Vec<String> {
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
    tracing::subscriber::with_default(subscriber, run);
    logs.text()
        .lines()
        .filter(|line| line.contains(" oxia_server::service::client::"))
        .map(str::to_owned)
        .collect()
}
