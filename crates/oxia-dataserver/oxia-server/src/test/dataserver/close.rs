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

use std::fs::File;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::task::{Context, Wake, Waker};
use std::time::Duration;

use buffa::Message;
use grpc_compio::routing::SlotId;
use grpc_compio::server::MailboxRef;
use oxia_db::tests::CapturedLogs;
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::replication::{KeySortingType, NewTermRequest, NewTermResponse};
use oxia_rt::spawn;
use oxia_shard::replication::tests::FakeReplicationProvider;
use tokio::sync::oneshot;

use super::fixtures::{
    DataDir, INSTANCE, NEW_TERM, PUSH_SHARD_ASSIGNMENTS, WATCH, are_free, assert_ready, bind,
    config, connect, coordinate, health, new_server, new_term_request, ports, run_alone, start,
    wait_free,
};
use crate::slot::{ToCtl, ToData};
use crate::{CancellationToken, DataServer, DataServerConfig, Lifecycle, StandaloneShards};

/// The close ends the health checks, which say `NOT_SERVING` first, and the
/// stream of the coordinator, closes the shards, and frees the ports. A server
/// that starts again opens the shards, on whichever slots.
#[compio::test]
async fn test_server_close_ends_the_streams_and_frees_the_ports() {
    let _ports = ports();
    let dir = DataDir::new("slots-close");
    let server = new_server(config(2, &dir)).bootstrap().await.unwrap();
    let ports = [
        server.public_port().unwrap(),
        server.internal_port().unwrap(),
    ];
    let client = connect(server.internal_port().unwrap());
    bind(&client).await;
    for shard in [1, 2] {
        let _: NewTermResponse = coordinate(&client, NEW_TERM, &new_term(shard, 5)).await;
    }
    let public = connect(server.public_port().unwrap());
    let watch = start(&public, WATCH, &[], &[b""]).await;
    assert_eq!(watch.next().await, Some(health(ServingStatus::SERVING)));
    // Assignments without a namespace, which make the server ready
    let pushed = start(&client, PUSH_SHARD_ASSIGNMENTS, &INSTANCE, &[b""]).await;
    pushed.end().await.unwrap();
    assert_ready(&public).await;

    let closed = spawn(server.close());
    assert_eq!(watch.next().await, Some(health(ServingStatus::NOT_SERVING)));
    assert!(watch.end().await.unwrap().is_empty());
    closed.await.unwrap().unwrap();
    assert!(are_free(ports));

    let server = new_server(config(1, &dir)).bootstrap().await.unwrap();
    let client = connect(server.internal_port().unwrap());
    for shard in [1, 2] {
        // The shard knows the term that it had
        let former = new_term(shard, 4).encode_to_vec();
        let former = start(&client, NEW_TERM, &INSTANCE, &[&former]).await;
        former.end().await.unwrap_err();
        let _: NewTermResponse = coordinate(&client, NEW_TERM, &new_term(shard, 6)).await;
    }
    server.close().await.unwrap();
}

/// As Go's `TestGrpcServerCloseReleasesPort`: the close waits for no call, and is
/// no failure.
#[compio::test]
async fn test_server_close_as_soon_as_it_starts() {
    let _ports = ports();
    let dir = DataDir::new("slots-close-at-once");
    for _ in 0..20 {
        let server = new_server(config(2, &dir)).bootstrap().await.unwrap();
        let ports = [
            server.public_port().unwrap(),
            server.internal_port().unwrap(),
        ];
        server.close().await.unwrap();
        assert!(are_free(ports));
    }
}

/// The close goes in order in a context that is cancelled already: the health checks say
/// `NOT_SERVING` before their calls end, and the metrics stop last.
#[compio::test]
async fn test_server_close_goes_in_order_once_its_context_is_cancelled() {
    let _ports = ports();
    let dir = DataDir::new("slots-cancelled");
    let ctx = CancellationToken::new();
    let server = DataServer::new(ctx.clone(), config(2, &dir));
    let server = server.bootstrap().await.unwrap();
    let ports = [
        server.internal_port().unwrap(),
        server.metrics_port().unwrap(),
    ];
    let public = connect(server.public_port().unwrap());
    let watch = start(&public, WATCH, &[], &[b""]).await;
    assert_eq!(watch.next().await, Some(health(ServingStatus::SERVING)));

    ctx.cancel();
    let closed = spawn(server.close());
    assert_eq!(watch.next().await, Some(health(ServingStatus::NOT_SERVING)));
    assert!(watch.end().await.unwrap().is_empty());
    closed.await.unwrap().unwrap();
    assert!(are_free(ports));
}

/// A server that is dropped closes too, which nothing waits for, and cancels its context.
#[compio::test]
async fn test_server_drop_closes() {
    let _ports = ports();
    let dir = DataDir::new("slots-drop");
    let ctx = CancellationToken::new();
    let server = DataServer::new(ctx.clone(), config(1, &dir));
    let server = server.bootstrap().await.unwrap();
    let ports = [
        server.public_port().unwrap(),
        server.internal_port().unwrap(),
    ];
    assert!(!ctx.is_cancelled());
    drop(server);
    ctx.cancelled().await;
    wait_free(ports).await;
}

/// The end of a server ends the follower of the file of its configuration, in a context that the
/// host never cancels: its close waits for it, and its drop doesn't. The ctl slot follows the file,
/// on a thread of its own, so the test has a process to itself, whose logs it reads whole.
#[compio::test]
async fn test_server_end_ends_the_follower_of_its_file() {
    let dir = DataDir::for_child("slots-follower");
    let test = "test_server_end_ends_the_follower_of_its_file";
    if run_alone(module_path!(), test, &dir) {
        return;
    }
    let logs = dir.0.join("logs");
    std::fs::create_dir_all(&logs).unwrap();
    let logs = logs.join("server.log");
    let writer = Arc::new(File::create(&logs).unwrap());
    let subscriber = tracing_subscriber::fmt().with_writer(writer).finish();
    tracing::subscriber::set_global_default(subscriber).unwrap();
    let changes = || {
        let logs = std::fs::read_to_string(&logs).unwrap();
        logs.matches("configuration file has changed.").count()
    };
    let path = dir.0.join("dataserver.yaml");
    let write = |level: &str| {
        let yaml = format!("observability: {{ log: {{ level: {level} }} }}\n");
        std::fs::write(&path, yaml).unwrap();
    };
    for (closes, before) in [(true, 0), (false, 1)] {
        write("info");
        let ctx = CancellationToken::new();
        let from_file = DataServerConfig::read(&path, config(1, &dir)).unwrap();
        let server = DataServer::new(ctx.clone(), from_file);
        let server = server.bootstrap().await.unwrap();
        write("warn");
        while changes() == before {
            oxia_rt::sleep(Duration::from_millis(10)).await;
        }
        assert!(!ctx.is_cancelled());

        if closes {
            server.close().await.unwrap();
            assert!(ctx.is_cancelled());
        } else {
            let ports = [server.public_port(), server.internal_port()].map(Option::unwrap);
            drop(server);
            ctx.cancelled().await;
            wait_free(ports).await;
        }
        write("error");
        // Longer than a change takes to be seen
        oxia_rt::sleep(Duration::from_millis(500)).await;
        assert_eq!(changes(), before + 1, "{closes}");
    }
}

/// A slot that panics in the middle of the close ends it too, and the close says
/// why: here as it closes its calls to the followers, once its shards are closed.
#[compio::test]
async fn test_server_close_reports_a_slot_that_panics_meanwhile() {
    let _ports = ports();
    let dir = DataDir::new("slots-close-panic");
    let config = config(2, &dir);
    let started = new_server(config)
        .replication_provider(|_, _| {
            let replication_provider = FakeReplicationProvider::default();
            *replication_provider.close.borrow_mut() =
                Box::new(|| panic!("the close of the calls"));
            Rc::new(replication_provider)
        })
        .bootstrap();
    let server = started.await.unwrap();
    let ports = [
        server.public_port().unwrap(),
        server.internal_port().unwrap(),
    ];
    let error = server.close().await.unwrap_err().to_string();
    // Either of them first
    let error = error.replace("data-1", "data-0");
    assert!(error.contains("slot data-0 panicked"), "{error}");
    assert!(are_free(ports));
}

/// A slot that ends cancels the context of the server, whose close stops the other slots and says
/// why, and logs it: the ctl slot, or a data slot. Here they panic, in a process that goes on.
#[compio::test]
async fn test_server_stops_when_a_slot_fails() {
    let logs = CapturedLogs::new(tracing::Level::ERROR);
    let _ports = ports();
    let dir = DataDir::new("slots-failed");
    for (name, waits) in [("ctl", true), ("ctl", false), ("data-0", true)] {
        let ctx = CancellationToken::new();
        let server = DataServer::new(ctx.clone(), config(2, &dir));
        let server = server.bootstrap().await.unwrap();
        let ports = [
            server.public_port().unwrap(),
            server.internal_port().unwrap(),
        ];
        assert!(!ctx.is_cancelled());
        if name == "ctl" {
            fail_ctl_slot(&server.ctl.as_ref().unwrap().mailbox()).await;
        } else {
            fail_data_slot(&server.data.as_ref().unwrap().mailbox(SlotId::new(0))).await;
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
    let logged = logs.lines("The data server stopped error=");
    assert_eq!(logged.len(), 3, "{logged:?}");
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

fn new_term(shard: i64, term: i64) -> NewTermRequest {
    NewTermRequest {
        shard,
        ..new_term_request(term)
    }
}
