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
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use buffa::Message;
use oxia_ds_config::{DataServerConfig, InitialShards};
use oxia_ds_shard::MAX_WRITE_STREAM_PENDING_WRITES;
use oxia_ds_shard::replication::tests::FakeReplicationProvider;
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::io::oxia::proto::v1::{PutRequest, WriteRequest};
use oxia_proto::replication::{KeySortingType, NewTermRequest, NewTermResponse};
use oxia_rt::spawn;

use super::fixtures::{
    DataDir, INSTANCE, NEW_TERM, PUSH_SHARD_ASSIGNMENTS, WATCH, are_free, assert_ready, bind, boot,
    config, connect, coordinate, health, new_server, new_server_with, new_term_request,
    panic_on_logs, ports, run_alone, standalone, start, wait_free,
};
use crate::{CancellationToken, DataServer};

/// The close ends the health checks, which say `NOT_SERVING` first, and the
/// stream of the coordinator, closes the shards, and frees the ports. A server
/// that starts again opens the shards, on whichever slots.
#[compio::test]
async fn test_server_close_ends_the_streams_and_frees_the_ports() {
    let _ports = ports();
    let dir = DataDir::new("slots-close");
    let server = boot(new_server(config(2, &dir))).await.unwrap();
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

    let closed = spawn(async move { server.close().await });
    assert_eq!(watch.next().await, Some(health(ServingStatus::NOT_SERVING)));
    assert!(watch.end().await.unwrap().is_empty());
    closed.await.unwrap().unwrap();
    assert!(are_free(ports));

    let server = boot(new_server(config(1, &dir))).await.unwrap();
    let client = connect(server.internal_port());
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
        let server = boot(new_server(config(2, &dir))).await.unwrap();
        let ports = [server.public_port(), server.internal_port()];
        server.close().await.unwrap();
        assert!(are_free(ports));
    }
}

/// A host that cancels its context has the server close, in order all the same: the health checks say
/// `NOT_SERVING` before their calls end, and the metrics stop last.
#[compio::test]
async fn test_server_close_goes_in_order_once_its_context_is_cancelled() {
    let _ports = ports();
    let dir = DataDir::new("slots-cancelled");
    let ctx = CancellationToken::new();
    let server = DataServer::new(ctx.clone(), config(2, &dir));
    let server = boot(server).await.unwrap();
    let ports = [server.internal_port(), server.metrics_port()];
    let public = connect(server.public_port());
    let watch = start(&public, WATCH, &[], &[b""]).await;
    assert_eq!(watch.next().await, Some(health(ServingStatus::SERVING)));

    ctx.cancel();
    let closed = spawn(async move { server.close().await });
    assert_eq!(watch.next().await, Some(health(ServingStatus::NOT_SERVING)));
    assert!(watch.end().await.unwrap().is_empty());
    closed.await.unwrap().unwrap();
    assert!(are_free(ports));
}

/// A server that is dropped closes too, which nothing waits for, and leaves the context of its host.
#[compio::test]
async fn test_server_drop_closes() {
    let _ports = ports();
    let dir = DataDir::new("slots-drop");
    let ctx = CancellationToken::new();
    let server = DataServer::new(ctx.clone(), config(1, &dir));
    let server = boot(server).await.unwrap();
    let ports = [server.public_port(), server.internal_port()];
    drop(server);
    wait_free(ports).await;
    assert!(!ctx.is_cancelled());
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
        let server = boot(server).await.unwrap();
        write("warn");
        while changes() == before {
            oxia_rt::sleep(Duration::from_millis(10)).await;
        }
        if closes {
            server.close().await.unwrap();
        } else {
            let ports = [server.public_port(), server.internal_port()];
            drop(server);
            wait_free(ports).await;
        }
        assert!(!ctx.is_cancelled());
        write("error");
        // Longer than a change takes to be seen
        oxia_rt::sleep(Duration::from_millis(500)).await;
        assert_eq!(changes(), before + 1, "{closes}");
    }
}

/// A client that sends writes and reads nothing holds up the close no longer than the 5 s that a port
/// gives its calls. More of its responses wait than the queue of the call has room for: the handler
/// waits for room then, and hears that the client is gone as the port cuts the call.
#[compio::test]
async fn test_server_close_ends_the_writes_of_a_client_that_reads_nothing() {
    let _ports = ports();
    let dir = DataDir::new("slots-close-writes");
    let shards = InitialShards {
        count: 1,
        key_sorting: KeySortingType::NATURAL,
        notifications_enabled: false,
    };
    let server = boot(standalone(config(1, &dir), shards)).await.unwrap();
    let headers = [("shard-id", "0"), ("namespace", "default")];
    let headers = headers.map(|(name, value)| {
        let value = http::HeaderValue::from_static(value);
        (http::HeaderName::from_static(name), value)
    });
    let client = connect(server.public_port());
    let path = "/io.oxia.proto.v1.OxiaClient/WriteStream";
    let headers = http::HeaderMap::from_iter(headers);
    let stream = client.open(path, headers, None).await.unwrap();
    let write = WriteRequest {
        shard: Some(0),
        puts: vec![PutRequest {
            key: b"k".to_vec(),
            value: vec![b'v'; 100],
            ..PutRequest::default()
        }],
        ..WriteRequest::default()
    };
    let write = write.encode_to_bytes();
    let mut sent = 0;
    // It ends as nothing takes the writes any more
    while let Ok(taken) =
        oxia_rt::timeout(Duration::from_secs(1), stream.send_message(write.clone())).await
    {
        taken.unwrap();
        sent += 1;
    }
    assert!(sent > 2 * MAX_WRITE_STREAM_PENDING_WRITES, "{sent}");

    let closing = Instant::now();
    let closed = oxia_rt::timeout(Duration::from_secs(20), server.close()).await;
    closed.expect("the client holds up the close").unwrap();
    let took = closing.elapsed();
    assert!(took < Duration::from_secs(8), "{took:?}");
    drop(stream);
}

/// A slot that panics in the middle of the close ends it too, and the close says
/// why: here as it closes its calls to the followers, once its shards are closed.
#[compio::test]
async fn test_server_close_reports_a_slot_that_panics_meanwhile() {
    let _ports = ports();
    let dir = DataDir::new("slots-close-panic");
    let config = config(2, &dir);
    let started = boot(new_server_with(config, |_, _| {
        let replication_provider = FakeReplicationProvider::default();
        *replication_provider.close.borrow_mut() = Box::new(|| panic!("the close of the calls"));
        Rc::new(replication_provider)
    }));
    let server = started.await.unwrap();
    let ports = [server.public_port(), server.internal_port()];
    let error = server.close().await.unwrap_err().to_string();
    // Either of them first
    let error = error.replace("data-1", "data-0");
    assert!(error.contains("slot data-0 panicked"), "{error}");
    assert!(are_free(ports));
}

/// A server whose slot fails panics, and says which: the ctl slot, or one of the data slots, which the log
/// names. Its other slots end too, and the context of its host goes on. Here they panic, as they log a line of a call, in a process
/// that goes on, and that the test has to itself, for the logs of its threads.
#[compio::test]
async fn test_server_panics_when_a_slot_does() {
    const TRUNCATE: &str = "/replication.OxiaLogReplication/Truncate";
    let dir = DataDir::for_child("slots-failed");
    if run_alone(module_path!(), "test_server_panics_when_a_slot_does", &dir) {
        return;
    }
    let mut panicked = panic_on_logs(&["Update shard assignments.", "Received Truncate request"]);
    for (path, expected) in [
        (
            PUSH_SHARD_ASSIGNMENTS,
            "the ctl slot of the data server failed: ",
        ),
        (TRUNCATE, "a data slot of the data server failed: "),
    ] {
        let ctx = CancellationToken::new();
        let server = boot(DataServer::new(ctx.clone(), config(2, &dir))).await;
        let server = server.unwrap();
        let ports = [server.public_port(), server.internal_port()];
        let client = connect(server.internal_port());
        bind(&client).await;
        let _failed = start(&client, path, &INSTANCE, &[b""]).await;
        panicked.recv().await.unwrap();
        let panic = server.panicked().await;
        assert!(panic.starts_with(expected), "{panic}");
        wait_free(ports).await;
        assert!(!ctx.is_cancelled());
    }
}

/// So does one with a port that breaks, public or internal: here its sockets no longer listen. It doesn't
/// wait for the slots, which give their calls 5 s to end. The test has a process to itself, whose sockets
/// it looks through.
#[cfg(target_os = "linux")]
#[compio::test]
async fn test_server_panics_when_a_port_breaks() {
    let dir = DataDir::for_child("slots-port");
    if run_alone(
        module_path!(),
        "test_server_panics_when_a_port_breaks",
        &dir,
    ) {
        return;
    }
    for port in 0..2 {
        let ctx = CancellationToken::new();
        let server = boot(DataServer::new(ctx.clone(), config(2, &dir))).await;
        let server = server.unwrap();
        let ports = [server.public_port(), server.internal_port()];
        let watch = start(&connect(ports[0]), WATCH, &[], &[b""]).await;
        assert_eq!(watch.next().await, Some(health(ServingStatus::SERVING)));
        assert_eq!(stop_listening(ports[port]), 2);
        let broken = Instant::now();
        let panic = server.panicked().await;
        let took = broken.elapsed();
        assert!(took < Duration::from_secs(4), "{took:?}");
        let expected = "a data slot of the data server failed: ";
        assert!(panic.starts_with(expected), "{panic}");
        wait_free(ports).await;
        assert!(!ctx.is_cancelled());
    }
}

/// Has the sockets of this process that listen on `port` listen no more, and returns how many did.
#[cfg(target_os = "linux")]
fn stop_listening(port: u16) -> usize {
    use rustix::io::Errno;
    use rustix::net::{Shutdown, shutdown, sockopt::socket_acceptconn};
    use rustix::process::{PidfdFlags, PidfdGetfdFlags, getpid, pidfd_getfd, pidfd_open};

    let process = pidfd_open(getpid(), PidfdFlags::empty()).unwrap();
    let files = std::fs::read_dir("/proc/self/fd").unwrap();
    let files = files.map(|file| file.unwrap().file_name().into_string().unwrap());
    let mut files: Vec<i32> = files.map(|file| file.parse().unwrap()).collect();
    let listener = |file: &i32| {
        // The one that read the directory is gone
        let copy = pidfd_getfd(&process, *file, PidfdGetfdFlags::empty()).ok()?;
        let listens = socket_acceptconn(&copy).is_ok_and(|listens| listens);
        let listener = listens.then(|| std::net::TcpListener::from(copy))?;
        (listener.local_addr().unwrap().port() == port).then_some(listener)
    };
    // Found before any copy is kept, which would take the number of the directory
    files.retain(|file| listener(file).is_some());
    // All of them before the first stops: once the server sees that, it stops the others itself
    let listeners: Vec<_> = files.iter().filter_map(listener).collect();
    for listener in &listeners {
        match shutdown(listener, Shutdown::Both) {
            Ok(()) | Err(Errno::NOTCONN) => {}
            Err(error) => panic!("{error}"),
        }
    }
    listeners.len()
}

fn new_term(shard: i64, term: i64) -> NewTermRequest {
    NewTermRequest {
        shard,
        ..new_term_request(term)
    }
}
