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

use std::pin::pin;
use std::sync::Arc;
use std::sync::mpsc::{Sender, channel};
use std::task::{Context, Wake, Waker};
use std::time::Duration;

use buffa::Message;
use oxia_config::DEFAULT_NAMESPACE;
use oxia_db::tests::poll_now;
use oxia_dsapi::messages::ToCtl;
use oxia_dscp::slots::CtlMessage;
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::replication::{BecomeLeaderRequest, EntryId, NewTermRequest, NewTermResponse};
use oxia_rt::Runtime;
use tokio::sync::oneshot;

use super::fixtures::{are_free, run, start_panicking};
use crate::router::service::tests::{answer, start};
use crate::server::tests::fixtures::{
    BECOME_LEADER, DataDir, HEALTH_CHECK, INSTANCE, Messages, NEW_TERM, PUSH_SHARD_ASSIGNMENTS,
    WATCH, bind, connect, coordinate, health, new_term_request, options, ports,
};
use crate::slots::Server;

/// The close ends the health checks, which say `NOT_SERVING` first, and the
/// stream of the coordinator, closes the shards, and frees the ports. A server
/// that starts again opens the shards, on whichever slots.
#[test]
fn test_server_close_ends_the_streams_and_frees_the_ports() {
    let _ports = ports();
    let dir = DataDir::new("slots-close");
    run(async |runtime| {
        let server = Server::start(options(2, &dir)).await.unwrap();
        let ports = [server.public_port(), server.internal_port()];
        let client = connect(&runtime, server.internal_port()).await;
        bind(&client).await;
        for shard in [1, 2] {
            let _: NewTermResponse = coordinate(&client, NEW_TERM, &new_term(shard, 5)).await;
        }
        let public = connect(&runtime, server.public_port()).await;
        let (watch, _send) = start(&public, WATCH, &[], &[b""]).await;
        let mut watch = Messages::of(watch).await;
        assert_eq!(watch.next().await, Some(health(ServingStatus::SERVING)));
        // Assignments without a namespace, which make the server ready
        let (pushed, _send) = start(&client, PUSH_SHARD_ASSIGNMENTS, &INSTANCE, &[b""]).await;
        assert_eq!(pushed.end().await, "0");
        let readiness = b"\x0a\x0eoxia-readiness";
        let (ready, _send) = start(&public, HEALTH_CHECK, &[], &[readiness]).await;
        assert_eq!(answer(ready).await.1.0, "0");

        let closed = runtime.spawn(server.close());
        assert_eq!(watch.next().await, Some(health(ServingStatus::NOT_SERVING)));
        assert_eq!(watch.end().await, "0");
        closed.await.unwrap();
        assert!(are_free(ports));

        let server = Server::start(options(1, &dir)).await.unwrap();
        let client = connect(&runtime, server.internal_port()).await;
        for shard in [1, 2] {
            // The shard knows the term that it had
            let former = new_term(shard, 4).encode_to_vec();
            let (former, _send) = start(&client, NEW_TERM, &INSTANCE, &[&former]).await;
            assert_ne!(answer(former).await.1.0, "0");
            let _: NewTermResponse = coordinate(&client, NEW_TERM, &new_term(shard, 6)).await;
        }
        server.close().await.unwrap();
    });
}

/// A server that is dropped closes too, which nothing waits for.
#[test]
fn test_server_drop_closes() {
    let _ports = ports();
    let dir = DataDir::new("slots-drop");
    run(async |runtime| {
        let server = Server::start(options(1, &dir)).await.unwrap();
        let ports = [server.public_port(), server.internal_port()];
        drop(server);
        while !are_free(ports) {
            runtime.sleep(Duration::from_millis(1)).await;
        }
    });
}

/// A task of a slot that panics, here a leader that calls its follower, stops
/// every slot of the server that is waited for, and the server says why.
#[test]
fn test_server_stops_when_a_task_panics() {
    let _ports = ports();
    let panicked = "data-0 panicked: the call of follower:6649";
    let dir = DataDir::new("slots-task-heard");
    run(async |runtime| {
        let mut server = start_panicking(options(2, &dir)).await;
        let ports = [server.public_port(), server.internal_port()];
        assert!(poll_now(pin!(server.wait_failed())).is_pending());
        call_follower(&runtime, server.internal_port()).await;
        assert_eq!(server.wait_failed().await.to_string(), panicked);
        assert!(are_free(ports));
        // It has said so already
        server.close().await.unwrap();
    });
    // No one waits for it any more once it stops
    let dir = DataDir::new("slots-task-kept");
    run(async |runtime| {
        let mut server = start_panicking(options(2, &dir)).await;
        call_follower(&runtime, server.internal_port()).await;
        while server.stopped.is_none() {
            assert!(poll_now(pin!(server.wait_failed())).is_pending());
            runtime.sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(server.wait_failed().await.to_string(), panicked);
    });
    // Nor before
    let dir = DataDir::new("slots-task-closed");
    run(async |runtime| {
        let server = start_panicking(options(2, &dir)).await;
        call_follower(&runtime, server.internal_port()).await;
        assert_eq!(server.close().await.unwrap_err().to_string(), panicked);
    });
}

/// A set of slots that fails, here the ctl slot, stops the server.
#[test]
fn test_server_stops_when_a_slot_fails() {
    let _ports = ports();
    let dir = DataDir::new("slots-failed");
    run(async |_| {
        let mut server = Server::start(options(1, &dir)).await.unwrap();
        let ports = [server.public_port(), server.internal_port()];
        fail_ctl_slot(&server).await;
        let error = server.wait_failed().await.to_string();
        assert!(error.contains("slot ctl panicked"), "{error}");
        assert!(are_free(ports));

        let server = Server::start(options(1, &dir)).await.unwrap();
        fail_ctl_slot(&server).await;
        let error = server.close().await.unwrap_err().to_string();
        assert!(error.contains("slot ctl panicked"), "{error}");
    });
}

/// Has the ctl slot of `server` panic: the one that waits for the answer to a
/// message panics as it gets it.
async fn fail_ctl_slot(server: &Server) {
    struct Panicking(Sender<()>);

    impl Wake for Panicking {
        fn wake(self: Arc<Self>) {
            self.0.send(()).unwrap();
            panic!("the answer");
        }
    }

    let (reply, mut answer) = oneshot::channel();
    let (panics, panicking) = channel();
    let waker = Waker::from(Arc::new(Panicking(panics)));
    let waiting = pin!(&mut answer).poll(&mut Context::from_waker(&waker));
    assert!(waiting.is_pending());
    let find = ToCtl::Find {
        shard: 0,
        may_open: false,
        instance_id: None,
        reply,
    };
    let ctl = server.ctl.as_ref().unwrap().mailbox();
    ctl.mail(CtlMessage::Data(find)).await.unwrap();
    panicking.recv().unwrap();
}

/// Has the shard 0 of the server on `port` lead with the follower
/// `follower:6649`.
async fn call_follower(runtime: &Runtime, port: u16) {
    let client = connect(runtime, port).await;
    bind(&client).await;
    let _: NewTermResponse = coordinate(&client, NEW_TERM, &new_term(0, 1)).await;
    let no_entry = EntryId {
        term: -1,
        offset: -1,
        ..Default::default()
    };
    let request = BecomeLeaderRequest {
        namespace: DEFAULT_NAMESPACE.into(),
        shard: 0,
        term: 1,
        replication_factor: 2,
        follower_maps: [("follower:6649".to_owned(), no_entry)]
            .into_iter()
            .collect(),
        ..Default::default()
    };
    let request = request.encode_to_vec();
    let (led, _send) = start(&client, BECOME_LEADER, &INSTANCE, &[&request]).await;
    answer(led).await;
}

fn new_term(shard: i64, term: i64) -> NewTermRequest {
    NewTermRequest {
        shard,
        ..new_term_request(term)
    }
}
