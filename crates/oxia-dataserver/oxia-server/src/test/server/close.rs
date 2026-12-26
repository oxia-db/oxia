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
use std::task::{Context, Wake, Waker};

use buffa::Message;
use grpc_compio::server::MailboxRef;
use oxia_config::DEFAULT_NAMESPACE;
use oxia_db::tests::Logs;
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::replication::{BecomeLeaderRequest, EntryId, NewTermRequest, NewTermResponse};
use oxia_shard::rpc::tests::FakeReplicationRpc;
use roble::FileFs;
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use tokio::sync::oneshot;

use super::fixtures::{
    BECOME_LEADER, DataDir, INSTANCE, NEW_TERM, PUSH_SHARD_ASSIGNMENTS, TestDirector, WATCH,
    are_free, assert_ready, bind, bootstrap, config, connect, coordinate, health, new_term_request,
    pending_slots, ports, run, start, start_panicking, start_with_ctl, wait_free,
};
use crate::error::DataServerError;
use crate::server::actor::{ServerActor, ServerSlots};
use crate::slot::ToCtl;
use crate::{CancellationToken, DataServer, Server, ServerConfig};

/// The close ends the health checks, which say `NOT_SERVING` first, and the
/// stream of the coordinator, closes the shards, and frees the ports. A server
/// that starts again opens the shards, on whichever slots.
#[test]
fn test_server_close_ends_the_streams_and_frees_the_ports() {
    let _ports = ports();
    let dir = DataDir::new("slots-close");
    run(async |runtime| {
        let server = bootstrap(ServerConfig::new(config(2, &dir))).await.unwrap();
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

        let server = bootstrap(ServerConfig::new(config(1, &dir))).await.unwrap();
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
            let server = bootstrap(ServerConfig::new(config(2, &dir))).await.unwrap();
            let ports = [server.public_port(), server.internal_port()];
            server.close().await.unwrap();
            assert!(are_free(ports));
        }
    });
}

/// A server whose context is cancelled closes by itself, in the order of its close: the health
/// checks say `NOT_SERVING` before their calls end, and the metrics stop last.
#[test]
fn test_server_closes_once_its_context_is_cancelled() {
    let _ports = ports();
    let dir = DataDir::new("slots-cancelled");
    run(async |_| {
        let ctx = CancellationToken::new();
        let config = ServerConfig::new(config(2, &dir));
        let server = Server::bootstrap(config, ctx.clone()).await.unwrap();
        let ports = [server.internal_port(), server.metrics_port().unwrap()];
        let public = connect(server.public_port());
        let watch = start(&public, WATCH, &[], &[b""]).await;
        assert_eq!(watch.next().await, Some(health(ServingStatus::SERVING)));

        ctx.cancel();
        assert_eq!(watch.next().await, Some(health(ServingStatus::NOT_SERVING)));
        assert!(watch.end().await.unwrap().is_empty());
        wait_free(ports).await;
        server.close().await.unwrap();
    });
}

/// So does one whose context was cancelled before it started, once it has.
#[test]
fn test_server_closes_once_it_has_started_in_a_cancelled_context() {
    let _ports = ports();
    let dir = DataDir::new("slots-cancelled-early");
    run(async |_| {
        let ctx = CancellationToken::new();
        ctx.cancel();
        let config = ServerConfig::new(config(1, &dir));
        let server = Server::bootstrap(config, ctx).await.unwrap();
        wait_free([server.internal_port(), server.metrics_port().unwrap()]).await;
        server.close().await.unwrap();
    });
}

/// A server that is dropped closes too, which nothing waits for, and cancels its
/// context: before its actor has run at all, or once it runs.
#[test]
fn test_server_drop_closes() {
    let _ports = ports();
    let dir = DataDir::new("slots-drop");
    run(async |runtime| {
        for has_run in [false, true] {
            let ctx = CancellationToken::new();
            let config = ServerConfig::new(config(1, &dir));
            let server = Server::bootstrap(config, ctx.clone()).await.unwrap();
            let ports = [server.public_port(), server.internal_port()];
            if has_run {
                runtime.spawn(async {}).await;
            }
            drop(server);
            ctx.cancelled().await;
            wait_free(ports).await;
        }
    });
}

/// A task of a slot that panics, here a leader that calls its follower, stops
/// every slot of the server, which nobody has to wait for: the server cancels
/// its context, and its close says why.
#[test]
fn test_server_stops_when_a_task_panics() {
    let _ports = ports();
    let panicked = "data-0 panicked: the call of follower:6649";
    let dir = DataDir::new("slots-task-heard");
    run(async |_| {
        let ctx = CancellationToken::new();
        let server = start_panicking(config(2, &dir), ctx.clone()).await;
        let ports = [server.public_port(), server.internal_port()];
        assert!(!ctx.is_cancelled());
        call_follower(server.internal_port()).await;
        ctx.cancelled().await;
        wait_free(ports).await;
        assert_eq!(server.close().await.unwrap_err().to_string(), panicked);
    });
    // Its close says so too if it comes first
    let dir = DataDir::new("slots-task-closed");
    run(async |_| {
        let server = start_panicking(config(2, &dir), CancellationToken::new()).await;
        call_follower(server.internal_port()).await;
        assert_eq!(server.close().await.unwrap_err().to_string(), panicked);
    });
}

/// Slots that stop though nothing told them to are a failure too, though none of
/// them says why.
#[test]
fn test_server_actor_fails_when_its_slots_stop_by_themselves() {
    run(async |_| {
        let (data, ctl) = pending_slots(());
        data.shutdown();
        let slots = ServerSlots::new(data, ctl, unbounded_channel().1);
        let ctx = CancellationToken::new();
        let error = actor(&ctx, slots).run().await.unwrap_err();
        assert!(matches!(error, DataServerError::Stopped), "{error}");
        assert!(ctx.is_cancelled());
    });
}

/// A failure counts before a context that is cancelled: slots that failed stop at
/// once, and the server logs why, though it was to close them.
#[test]
fn test_server_actor_hears_a_failure_before_its_context() {
    let logs = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer({
            let logs = logs.clone();
            move || logs.clone()
        })
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        run(async |_| {
            let (panicked, panics) = unbounded_channel();
            panicked.send(panicked_task()).unwrap();
            let (data, ctl) = pending_slots(());
            let ctx = CancellationToken::new();
            ctx.cancel();
            let actor = actor(&ctx, ServerSlots::new(data, ctl, panics));
            let error = actor.run().await.unwrap_err();
            assert_eq!(error.to_string(), "data-0 panicked: a bug");
        });
    });
    let logs = logs.text();
    let logged = "The data server stopped error=data-0 panicked: a bug";
    assert!(logs.contains(logged), "{logs}");
}

/// A task of a slot that panics in the middle of the close doesn't cut it, and the
/// close says why.
#[test]
fn test_server_actor_close_reports_a_task_that_panics_meanwhile() {
    /// Tells of a panic as it is dropped.
    struct Panicking(UnboundedSender<DataServerError>);

    impl Drop for Panicking {
        fn drop(&mut self) {
            self.0.send(panicked_task()).unwrap();
        }
    }

    run(async |_| {
        let (panicked, panics) = unbounded_channel();
        let (data, ctl) = pending_slots(Panicking(panicked));
        let ctx = CancellationToken::new();
        ctx.cancel();
        let actor = actor(&ctx, ServerSlots::new(data, ctl, panics));
        let error = actor.run().await.unwrap_err();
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
        let started = bootstrap(ServerConfig::with_rpc(config, FileFs, |_| {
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
        let server_config = || ServerConfig::new(config(1, &dir));
        let ctx = CancellationToken::new();
        let (server, ctl) = start_with_ctl(server_config(), ctx.clone()).await;
        let ports = [server.public_port(), server.internal_port()];
        fail_ctl_slot(&ctl).await;
        ctx.cancelled().await;
        wait_free(ports).await;
        let error = server.close().await.unwrap_err().to_string();
        assert!(error.contains("slot ctl panicked"), "{error}");

        let (server, ctl) = start_with_ctl(server_config(), CancellationToken::new()).await;
        fail_ctl_slot(&ctl).await;
        let error = server.close().await.unwrap_err().to_string();
        assert!(error.contains("slot ctl panicked"), "{error}");
    });
}

/// What a server hears of a task of its first data slot that panicked.
fn panicked_task() -> DataServerError {
    DataServerError::Panicked {
        slot: "data-0".to_owned(),
        message: "a bug".to_owned(),
    }
}

/// The actor of a server in the context `ctx` that has nothing but `slots`.
fn actor(ctx: &CancellationToken, slots: ServerSlots<TestDirector>) -> ServerActor<TestDirector> {
    ServerActor {
        ctx: ctx.clone(),
        slots,
        metrics: None,
        changes: None,
    }
}

/// Has the ctl slot of the mailbox `ctl` panic: the one that waits for the answer to
/// a message panics as it gets it.
pub(super) async fn fail_ctl_slot(ctl: &MailboxRef<ToCtl>) {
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
    ctl.mail(find).await.unwrap();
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
