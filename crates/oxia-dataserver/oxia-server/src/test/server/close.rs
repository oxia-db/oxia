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
use std::sync::mpsc::{Receiver, Sender, channel};
use std::task::{Context, Wake, Waker};

use buffa::Message;
use grpc_compio::routing::SlotId;
use grpc_compio::server::MailboxRef;
use oxia_config::DEFAULT_NAMESPACE;
use oxia_db::tests::CapturedLogs;
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::replication::{
    BecomeLeaderRequest, EntryId, KeySortingType, NewTermRequest, NewTermResponse,
};
use oxia_rt::{FirstPanic, TaskPanic};
use oxia_shard::rpc::tests::FakeReplicationRpc;
use roble::FileFs;
use tokio::sync::oneshot;

use super::fixtures::{
    BECOME_LEADER, DataDir, INSTANCE, NEW_TERM, PUSH_SHARD_ASSIGNMENTS, TestDirector, WATCH,
    are_free, assert_ready, bind, config, connect, coordinate, health, new_server,
    new_term_request, pending_slots, ports, run, start, start_panicking, wait_free,
};
use crate::server::running::ServerSlots;
use crate::slot::{ToCtl, ToData};
use crate::{CancellationToken, DataServer, RunningServer, Server, StandaloneShards};

/// The close ends the health checks, which say `NOT_SERVING` first, and the
/// stream of the coordinator, closes the shards, and frees the ports. A server
/// that starts again opens the shards, on whichever slots.
#[test]
fn test_server_close_ends_the_streams_and_frees_the_ports() {
    let _ports = ports();
    let dir = DataDir::new("slots-close");
    run(async |runtime| {
        let server = new_server(config(2, &dir)).bootstrap().await.unwrap();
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

        let server = new_server(config(1, &dir)).bootstrap().await.unwrap();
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
            let server = new_server(config(2, &dir)).bootstrap().await.unwrap();
            let ports = [server.public_port(), server.internal_port()];
            server.close().await.unwrap();
            assert!(are_free(ports));
        }
    });
}

/// The close goes in order in a context that is cancelled already: the health checks say
/// `NOT_SERVING` before their calls end, and the metrics stop last.
#[test]
fn test_server_close_goes_in_order_once_its_context_is_cancelled() {
    let _ports = ports();
    let dir = DataDir::new("slots-cancelled");
    run(async |runtime| {
        let ctx = CancellationToken::new();
        let server = Server::new(ctx.clone(), config(2, &dir));
        let server = server.bootstrap().await.unwrap();
        let ports = [server.internal_port(), server.metrics_port().unwrap()];
        let public = connect(server.public_port());
        let watch = start(&public, WATCH, &[], &[b""]).await;
        assert_eq!(watch.next().await, Some(health(ServingStatus::SERVING)));

        ctx.cancel();
        let closed = runtime.spawn(server.close());
        assert_eq!(watch.next().await, Some(health(ServingStatus::NOT_SERVING)));
        assert!(watch.end().await.unwrap().is_empty());
        closed.await.unwrap();
        assert!(are_free(ports));
    });
}

/// A server that is dropped closes too, which nothing waits for, and cancels its context.
#[test]
fn test_server_drop_closes() {
    let _ports = ports();
    let dir = DataDir::new("slots-drop");
    run(async |_| {
        let ctx = CancellationToken::new();
        let server = Server::new(ctx.clone(), config(1, &dir));
        let server = server.bootstrap().await.unwrap();
        let ports = [server.public_port(), server.internal_port()];
        assert!(!ctx.is_cancelled());
        drop(server);
        ctx.cancelled().await;
        wait_free(ports).await;
    });
}

/// A task of a slot that panics, here a leader that calls its follower, cancels
/// the context of the server, whose close stops every slot and says why.
#[test]
fn test_server_stops_when_a_task_panics() {
    let _ports = ports();
    let panicked = "data-0 panicked: the call of follower:6649";
    let dir = DataDir::new("slots-task-heard");
    run(async |_| {
        let ctx = CancellationToken::new();
        let server = start_panicking(ctx.clone(), config(2, &dir)).await;
        let ports = [server.public_port(), server.internal_port()];
        assert!(!ctx.is_cancelled());
        call_follower(server.internal_port()).await;
        ctx.cancelled().await;
        assert_eq!(server.close().await.unwrap_err().to_string(), panicked);
        assert!(are_free(ports));
    });
    // Its close says so too if it comes first
    let dir = DataDir::new("slots-task-closed");
    run(async |_| {
        let server = start_panicking(CancellationToken::new(), config(2, &dir)).await;
        call_follower(server.internal_port()).await;
        assert_eq!(server.close().await.unwrap_err().to_string(), panicked);
    });
}

/// The server logs why it failed, as it closes.
#[test]
fn test_server_close_logs_a_failure() {
    let logs = CapturedLogs::new(tracing::Level::ERROR);
    run(async |_| {
        let (data, ctl) = pending_slots(());
        let panicked = FirstPanic::default();
        panicked.set(panicked_task()).unwrap();
        let server = with_slots(ServerSlots {
            data,
            ctl,
            panicked,
        });
        let error = server.close().await.unwrap_err();
        assert_eq!(error.to_string(), "data-0 panicked: a bug");
    });
    let logged = logs.lines("The data server stopped error=data-0 panicked: a bug");
    assert_eq!(logged.len(), 1, "{logged:?}");
}

/// A task of a slot that panics in the middle of the close doesn't cut it, and the
/// close says why.
#[test]
fn test_server_close_reports_a_task_that_panics_meanwhile() {
    /// Keeps a panic as it is dropped.
    struct Panicking(FirstPanic);

    impl Drop for Panicking {
        fn drop(&mut self) {
            self.0.set(panicked_task()).unwrap();
        }
    }

    run(async |_| {
        let panicked = FirstPanic::default();
        let (data, ctl) = pending_slots(Panicking(Arc::clone(&panicked)));
        let server = with_slots(ServerSlots {
            data,
            ctl,
            panicked,
        });
        let error = server.close().await.unwrap_err();
        assert_eq!(error.to_string(), "data-0 panicked: a bug");
    });
}

/// A slot that panics in the middle of the close ends it too, and the close says
/// why: here as it closes its calls to the followers, once its shards are closed.
#[test]
fn test_server_close_reports_a_slot_that_panics_meanwhile() {
    let _ports = ports();
    let dir = DataDir::new("slots-close-panic");
    run(async |_| {
        let config = config(2, &dir);
        let started = new_server(config)
            .rpc(|_| {
                let rpc = FakeReplicationRpc::default();
                *rpc.close.borrow_mut() = Box::new(|| panic!("the close of the calls"));
                Rc::new(rpc)
            })
            .bootstrap();
        let server = started.await.unwrap();
        let ports = [server.public_port(), server.internal_port()];
        let error = server.close().await.unwrap_err().to_string();
        // Either of them first
        let error = error.replace("data-1", "data-0");
        assert!(error.contains("slot data-0 panicked"), "{error}");
        assert!(are_free(ports));
    });
}

/// A slot that ends cancels the context of the server, whose close stops the other slots and says
/// why: the ctl slot, or a data slot.
#[test]
fn test_server_stops_when_a_slot_fails() {
    let _ports = ports();
    let dir = DataDir::new("slots-failed");
    run(async |_| {
        for (name, waits) in [("ctl", true), ("ctl", false), ("data-0", true)] {
            let ctx = CancellationToken::new();
            let server = Server::new(ctx.clone(), config(2, &dir));
            let server = server.bootstrap().await.unwrap();
            let ports = [server.public_port(), server.internal_port()];
            assert!(!ctx.is_cancelled());
            if name == "ctl" {
                fail_ctl_slot(&server.slots.ctl.mailbox()).await;
            } else {
                fail_data_slot(&server.slots.data.mailbox(SlotId::new(0))).await;
            }
            // Its close says so too if it comes first
            if waits {
                ctx.cancelled().await;
            }
            let error = server.close().await.unwrap_err().to_string();
            assert!(error.contains(&format!("slot {name} panicked")), "{error}");
            // The sockets of a slot that panicked close as its thread ends
            wait_free(ports).await;
        }
    });
}

/// The panic of a task of the first data slot.
fn panicked_task() -> TaskPanic {
    TaskPanic {
        thread: "data-0".to_owned(),
        message: "a bug".to_owned(),
    }
}

/// A server that has nothing but `slots`.
fn with_slots(slots: ServerSlots<TestDirector>) -> RunningServer<FileFs, FakeReplicationRpc> {
    RunningServer {
        public_port: 0,
        internal_port: 0,
        slots,
        metrics: None,
    }
}

/// Has the ctl slot of the mailbox `ctl` panic, as it answers a message.
pub(super) async fn fail_ctl_slot(ctl: &MailboxRef<ToCtl>) {
    let (reply, panicking) = panicking_reply();
    let find = ToCtl::Find {
        shard: 0,
        may_open: false,
        instance_id: None,
        reply,
    };
    ctl.mail(find).await.unwrap();
    panicking.sent.recv().unwrap();
}

/// Has the data slot of the mailbox `data` panic, as it answers a message.
async fn fail_data_slot(data: &MailboxRef<ToData>) {
    let (reply, panicking) = panicking_reply();
    let lead = ToData::Lead {
        shards: Vec::new(),
        standalone: StandaloneShards {
            count: 1,
            key_sorting: KeySortingType::NATURAL,
            notifications_enabled: false,
        },
        reply,
    };
    data.mail(lead).await.unwrap();
    panicking.sent.recv().unwrap();
}

/// Who waits for an answer, and panics on the thread that sends it.
struct PanickingReply<T> {
    _answer: oneshot::Receiver<T>,
    /// Told as the answer comes, right before the panic.
    sent: Receiver<()>,
}

fn panicking_reply<T>() -> (oneshot::Sender<T>, PanickingReply<T>) {
    struct Panicking(Sender<()>);

    impl Wake for Panicking {
        fn wake(self: Arc<Self>) {
            self.0.send(()).unwrap();
            panic!("the answer");
        }
    }

    let (reply, mut answer) = oneshot::channel();
    let (panics, sent) = channel();
    let waker = Waker::from(Arc::new(Panicking(panics)));
    let waiting = pin!(&mut answer).poll(&mut Context::from_waker(&waker));
    assert!(waiting.is_pending());
    let panicking = PanickingReply {
        _answer: answer,
        sent,
    };
    (reply, panicking)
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
