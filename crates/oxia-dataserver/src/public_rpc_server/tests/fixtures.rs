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

use std::future::{pending, poll_fn};
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;
use std::time::Duration;

use buffa::{Message, MessageView};
use bytes::Bytes;
use http::HeaderMap;
use oxia_common::constant::DEFAULT_NAMESPACE;
use oxia_common::rpc::grpc::Status;
use oxia_proto::io::oxia::proto::v1::WriteRequest;
use oxia_proto::replication::{
    BecomeLeaderRequest, BecomeLeaderRequestView, Feature, NewTermRequest, NewTermRequestView,
};

use crate::controller::shards_director::tests::{Env, Sd};
use crate::db::tests::Logs;
use crate::public_rpc_server::serve;
use crate::router::inbox::{Inbox, ToCore, inbox};
use crate::router::method::{Port, find};
use crate::router::stream::{CallerEnd, CoreId, Open, ShardEnd, Streams, ToCaller, credit_of};

pub(super) const SHARD: i64 = 1;

/// The director of [`SHARD`], whose leader leads term 1 alone, with
/// `features`.
pub(super) async fn lead(env: &Env, features: &[Feature]) -> Rc<Sd> {
    lead_with(env, features, 1).await
}

pub(super) async fn lead_with(env: &Env, features: &[Feature], replication_factor: u32) -> Rc<Sd> {
    let director = env.shard(SHARD);
    let leader = director
        .get_or_create_leader(DEFAULT_NAMESPACE, None)
        .await
        .unwrap();
    let new_term = NewTermRequest {
        shard: SHARD,
        term: 1,
        ..NewTermRequest::default()
    };
    let bytes = new_term.encode_to_vec();
    leader
        .new_term(&NewTermRequestView::decode_view(&bytes).unwrap())
        .await
        .unwrap();
    let become_leader = BecomeLeaderRequest {
        shard: SHARD,
        term: 1,
        replication_factor,
        features_supported: features.iter().map(|f| (*f).into()).collect(),
        ..BecomeLeaderRequest::default()
    };
    let bytes = become_leader.encode_to_vec();
    leader
        .become_leader(
            &BecomeLeaderRequestView::decode_view(&bytes).unwrap(),
            pending(),
        )
        .await
        .unwrap();
    director
}

pub(super) async fn settle(director: &Sd) {
    director.runtime().sleep(Duration::from_secs(1)).await;
}

pub(super) async fn within(director: &Sd, call: impl Future<Output = ()>) -> bool {
    let mut call = pin!(call);
    let mut settled = pin!(settle(director));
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
    caller.credit().await;
    caller.send(Bytes::from(request.encode_to_vec()));
}

/// The responses that are left on the stream of `caller`, and the status
/// that it ends with.
pub(super) async fn finish(caller: &CallerEnd) -> (Vec<Bytes>, Status) {
    let mut responses = Vec::new();
    loop {
        match caller.next().await {
            ToCaller::Message(message) => {
                caller.grant(credit_of(&message));
                responses.push(message);
            }
            ToCaller::Close(status) => return (responses, status),
            ToCaller::NotHere(_) => panic!("the shard is here"),
        }
    }
}

/// The calls of the public port to the shards of a core.
pub(super) struct Calls {
    streams: Rc<Streams>,
    _inbox: Inbox<ToCore>,
}

impl Calls {
    pub(super) fn new() -> Self {
        let (sender, inbox) = inbox();
        Calls {
            streams: Streams::new(CoreId(0), vec![sender]),
            _inbox: inbox,
        }
    }

    /// Opens a call of `method` of `OxiaClient` to the shard of `director`.
    pub(super) fn open(
        &self,
        director: &Rc<Sd>,
        method: &str,
        request: Option<Bytes>,
    ) -> (CallerEnd, ShardEnd) {
        let head = Open {
            method: find(
                Port::Public,
                &format!("/io.oxia.proto.v1.OxiaClient/{method}"),
            )
            .unwrap(),
            shard: director.shard(),
            term: None,
            metadata: HeaderMap::new(),
            deadline: None,
        };
        self.streams.open_here(head, request)
    }

    /// Opens a call as [`open`](Self::open), which the shard serves
    /// meanwhile: until the returned task ends.
    pub(super) fn stream(
        &self,
        director: &Rc<Sd>,
        method: &str,
        request: Option<Bytes>,
    ) -> (CallerEnd, oxia_runtime::JoinHandle<()>) {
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

pub(super) fn message(request: &impl Message) -> Bytes {
    Bytes::from(request.encode_to_vec())
}

/// The lines that `run` logs from the module, from the debug level on.
pub(in crate::public_rpc_server) fn capture_logs(run: impl FnOnce()) -> Vec<String> {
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
        .filter(|line| line.contains(" oxia_dataserver::public_rpc_server::"))
        .map(str::to_owned)
        .collect()
}
