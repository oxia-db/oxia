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
use std::rc::Rc;
use std::sync::Arc;
use std::sync::mpsc::{Sender, channel};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use buffa::Message;
use oxia_config::DEFAULT_NAMESPACE;
use oxia_db::tests::poll_now;
use oxia_dsapi::messages::ToCtl;
use oxia_dscp::slots::CtlMessage;
use oxia_dsdp::rpc::tests::FakeReplicationRpc;
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::replication::{BecomeLeaderRequest, EntryId, NewTermRequest, NewTermResponse};
use roble::FileFs;
use tokio::sync::oneshot;

use super::fixtures::{
    BECOME_LEADER, DataDir, INSTANCE, NEW_TERM, PUSH_SHARD_ASSIGNMENTS, WATCH, are_free,
    assert_ready, bind, connect, coordinate, health, new_term_request, options, ports, run, start,
    start_panicking,
};
use crate::error::SlotError;
use crate::{DataServer, Server, ServerConfig};

/// The close ends the health checks, which say `NOT_SERVING` first, and the
/// stream of the coordinator, closes the shards, and frees the ports. A server
/// that starts again opens the shards, on whichever slots.
#[test]
fn test_server_close_ends_the_streams_and_frees_the_ports() {
    let _ports = ports();
    let dir = DataDir::new("slots-close");
    run(async |runtime| {
        let server = Server::bootstrap(ServerConfig::new(options(2, &dir)))
            .await
            .unwrap();
        let ports = [server.public_port(), server.internal_port()];
        let client = connect(server.internal_port());
        bind(&client).await;
        for shard in [1, 2] {
            let _: NewTermResponse = coordinate(&client, NEW_TERM, &new_term(shard, 5)).await;
        }
        let public = connect(server.public_port());
        let watch = start(&public, WATCH, &[], &[b""]).await;
        assert_eq!(watch.next().await, Some(health(ServingStatus::SERVING)));
        // Assignments without a namespace, which make the server ready
        let pushed = start(&client, PUSH_SHARD_ASSIGNMENTS, &INSTANCE, &[b""]).await;
        pushed.end().await.unwrap();
        assert_ready(&public).await;

        let closed = runtime.spawn(server.close());
        assert_eq!(watch.next().await, Some(health(ServingStatus::NOT_SERVING)));
        assert!(watch.end().await.unwrap().is_empty());
        closed.await.unwrap();
        assert!(are_free(ports));

        let server = Server::bootstrap(ServerConfig::new(options(1, &dir)))
            .await
            .unwrap();
        let client = connect(server.internal_port());
        for shard in [1, 2] {
            // The shard knows the term that it had
            let former = new_term(shard, 4).encode_to_vec();
            let former = start(&client, NEW_TERM, &INSTANCE, &[&former]).await;
            former.end().await.unwrap_err();
            let _: NewTermResponse = coordinate(&client, NEW_TERM, &new_term(shard, 6)).await;
        }
        server.close().await.unwrap();
    });
}

/// As Go's `TestGrpcServerCloseReleasesPort`: the close waits for no call, and is
/// no failure.
#[test]
fn test_server_close_as_soon_as_it_starts() {
    let _ports = ports();
    let dir = DataDir::new("slots-close-at-once");
    run(async |_| {
        for _ in 0..20 {
            let server = Server::bootstrap(ServerConfig::new(options(2, &dir)))
                .await
                .unwrap();
            let ports = [server.public_port(), server.internal_port()];
            server.close().await.unwrap();
            assert!(are_free(ports));
        }
    });
}

/// A server that is dropped closes too, which nothing waits for.
#[test]
fn test_server_drop_closes() {
    let _ports = ports();
    let dir = DataDir::new("slots-drop");
    run(async |_| {
        let server = Server::bootstrap(ServerConfig::new(options(1, &dir)))
            .await
            .unwrap();
        let ports = [server.public_port(), server.internal_port()];
        drop(server);
        while !are_free(ports) {
            oxia_rt::sleep(Duration::from_millis(1)).await;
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
    run(async |_| {
        let mut server = start_panicking(options(2, &dir)).await;
        let ports = [server.public_port(), server.internal_port()];
        assert!(poll_now(pin!(server.wait_failed())).is_pending());
        call_follower(server.internal_port()).await;
        assert_eq!(server.wait_failed().await.to_string(), panicked);
        assert!(are_free(ports));
        // It has said so already
        server.close().await.unwrap();
    });
    // No one waits for it any more once it stops
    let dir = DataDir::new("slots-task-kept");
    run(async |_| {
        let mut server = start_panicking(options(2, &dir)).await;
        call_follower(server.internal_port()).await;
        while server.stopped.is_none() {
            assert!(poll_now(pin!(server.wait_failed())).is_pending());
            oxia_rt::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(server.wait_failed().await.to_string(), panicked);
    });
    // Nor before
    let dir = DataDir::new("slots-task-closed");
    run(async |_| {
        let server = start_panicking(options(2, &dir)).await;
        call_follower(server.internal_port()).await;
        assert_eq!(server.close().await.unwrap_err().to_string(), panicked);
    });
}

/// Once a wait has said why the server stopped, the next one has nothing left to
/// wait for, and says so at once.
#[test]
fn test_server_wait_failed_returns_once_the_server_has_stopped() {
    let _ports = ports();
    let dir = DataDir::new("slots-wait-again");
    run(async |_| {
        let mut server = start_panicking(options(2, &dir)).await;
        call_follower(server.internal_port()).await;
        assert!(matches!(
            server.wait_failed().await,
            SlotError::Panicked { .. }
        ));
        let again = poll_now(pin!(server.wait_failed()));
        assert!(
            matches!(again, Poll::Ready(SlotError::Stopped)),
            "{again:?}"
        );
        server.close().await.unwrap();
    });
}

/// A slot that panics in the middle of the close ends it too, and the close says
/// why: here as it closes its calls to the followers, once its shards are closed.
#[test]
fn test_server_close_reports_a_slot_that_panics_meanwhile() {
    let _ports = ports();
    let dir = DataDir::new("slots-close-panic");
    run(async |_| {
        let options = options(2, &dir);
        let started = Server::bootstrap(ServerConfig::with_rpc(options, FileFs, |_, _| {
            let rpc = FakeReplicationRpc::default();
            *rpc.close.borrow_mut() = Box::new(|| panic!("the close of the calls"));
            Rc::new(rpc)
        }));
        let server = started.await.unwrap();
        let ports = [server.public_port(), server.internal_port()];
        let error = server.close().await.unwrap_err().to_string();
        // Either of them first
        let error = error.replace("data-1", "data-0");
        assert!(error.contains("slot data-0 panicked"), "{error}");
        assert!(are_free(ports));
    });
}

/// A set of slots that fails, here the ctl slot, stops the server.
#[test]
fn test_server_stops_when_a_slot_fails() {
    let _ports = ports();
    let dir = DataDir::new("slots-failed");
    run(async |_| {
        let mut server = Server::bootstrap(ServerConfig::new(options(1, &dir)))
            .await
            .unwrap();
        let ports = [server.public_port(), server.internal_port()];
        fail_ctl_slot(&server).await;
        let error = server.wait_failed().await.to_string();
        assert!(error.contains("slot ctl panicked"), "{error}");
        assert!(are_free(ports));

        let server = Server::bootstrap(ServerConfig::new(options(1, &dir)))
            .await
            .unwrap();
        fail_ctl_slot(&server).await;
        let error = server.close().await.unwrap_err().to_string();
        assert!(error.contains("slot ctl panicked"), "{error}");
    });
}

/// Has the ctl slot of `server` panic: the one that waits for the answer to a
/// message panics as it gets it.
pub(super) async fn fail_ctl_slot(server: &Server) {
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
async fn call_follower(port: u16) {
    let client = connect(port);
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
    let led = start(&client, BECOME_LEADER, &INSTANCE, &[&request]).await;
    let _ = led.end().await;
}

fn new_term(shard: i64, term: i64) -> NewTermRequest {
    NewTermRequest {
        shard,
        ..new_term_request(term)
    }
}
