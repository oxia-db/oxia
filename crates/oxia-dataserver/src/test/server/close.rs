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

use super::fixtures::*;
use super::*;

/// The close goes in Go's order, each step on every core before the next one:
/// the health checks say NOT_SERVING and end; the table closes, and the ports,
/// which still serve, refuse the calls; each core closes its shards, which
/// ends the calls that they hold; and the ports close, which frees them.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: OS threads or a child process")]
fn test_server_close_closes_in_go_order() {
    let _ports = ports();
    let dir = DataDir::new("close");
    // The close of each of the two shards, and the test
    let barrier = Arc::new(Barrier::new(3));
    let (held, mut holding) = unbounded_channel();
    let new_shards = {
        let barrier = Arc::clone(&barrier);
        move |_: &Runtime| holding_calls(held.clone(), Arc::clone(&barrier))
    };
    let server = Server::start(options(2, &dir), new_shards).unwrap();
    let (public_port, internal_port) = (server.public_port(), server.internal_port());
    let closed = Runtime::block_on_compio(|runtime| async move {
        let client = connect(&runtime, internal_port).await;
        bind(&client).await;
        let (watch, _send) = start(&client, WATCH, &[], &[b""]).await;
        let mut watch = Messages::of(watch).await;
        assert_eq!(watch.next().await, Some(health(ServingStatus::SERVING)));
        // The table places the first shard on the first core, the next on
        // the other
        let mut calls = Vec::new();
        for shard in [1, 2] {
            let (call, _send) = start(&client, NEW_TERM, &INSTANCE, &[&new_term(shard)]).await;
            assert_eq!(holding.recv().await, Some(i64::from(shard)));
            calls.push(call);
        }
        let closed = thread::spawn(move || server.close());
        assert_eq!(watch.next().await, Some(health(ServingStatus::NOT_SERVING)));
        assert_eq!(watch.end().await, "0");
        // Both shards close
        barrier.wait().await;
        let (refused, _send) = start(&client, NEW_TERM, &INSTANCE, &[&new_term(3)]).await;
        let unavailable = Status::from(ProtocolError::ResourceUnavailable);
        assert_eq!(answer(refused).await, expected(&[], &unavailable));
        barrier.wait().await;
        for call in calls {
            assert_eq!(answer(call).await, expected(&[], &closed_calls()));
        }
        closed
    });
    closed.unwrap().join().unwrap().unwrap();
    for port in [public_port, internal_port] {
        StdListener::bind((Ipv4Addr::LOCALHOST, port)).unwrap();
    }
}

/// The ports close as Go's do, the public one first, and each waits for the
/// calls left, as `GracefulStop` does: here a call that its shard keeps past
/// its close.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: OS threads or a child process")]
fn test_server_close_waits_for_the_calls_left() {
    let _ports = ports();
    let dir = DataDir::new("left");
    let (held, mut holding) = unbounded_channel();
    let release = Arc::new(Semaphore::new(0));
    let new_shards = {
        let release = Arc::clone(&release);
        move |_: &Runtime| keeping_calls(held.clone(), Arc::clone(&release))
    };
    let server = Server::start(options(1, &dir), new_shards).unwrap();
    let (public_port, internal_port) = (server.public_port(), server.internal_port());
    let closed = Runtime::block_on_compio(|runtime| async move {
        let client = connect(&runtime, internal_port).await;
        bind(&client).await;
        let (call, _send) = start(&client, NEW_TERM, &INSTANCE, &[&new_term(1)]).await;
        holding.recv().await.unwrap();
        let closed = thread::spawn(move || server.close());
        // Once the shards have closed
        while TcpStream::connect((Ipv4Addr::LOCALHOST, public_port))
            .await
            .is_ok()
        {
            runtime.sleep(Duration::from_millis(1)).await;
        }
        release.add_permits(1);
        assert_eq!(answer(call).await, expected(&[], &closed_calls()));
        closed
    })
    .unwrap();
    closed.join().unwrap().unwrap();
}

/// What the shards of a core share closes once its ports have closed, as Go's
/// `Close` closes the `ReplicationRpcProvider` last.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: OS threads or a child process")]
fn test_server_close_closes_what_the_shards_share_after_the_ports() {
    let _ports = ports();
    let dir = DataDir::new("shared");
    let port = Arc::new(Mutex::new(None));
    let (closed, mut closes) = unbounded_channel();
    let new_shards = {
        let port = Arc::clone(&port);
        move |_: &Runtime, _: &InstanceId, _: &Assignments| {
            let port = Arc::clone(&port);
            let closed = closed.clone();
            let close: CloseShared = Box::new(move || {
                Box::pin(async move {
                    let port = port.lock().unwrap().expect("the server started");
                    let free = StdListener::bind((Ipv4Addr::LOCALHOST, port)).is_ok();
                    closed.send(free).unwrap();
                })
            });
            (serving(drop_call), Some(close))
        }
    };
    let server = start_cores(options(1, &dir), false, new_shards).unwrap();
    *port.lock().unwrap() = Some(server.public_port());
    assert!(closes.try_recv().is_err());
    server.close().unwrap();
    assert_eq!(closes.try_recv(), Ok(true));
    assert!(closes.try_recv().is_err());
}

/// A core that stops in the middle of the close stops the others, in the
/// middle of a step too: the close of the shard of the first core never ends,
/// and that of the other core panics.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: OS threads or a child process")]
fn test_server_close_stops_every_core_once_one_stops() {
    let _ports = ports();
    let dir = DataDir::new("stop");
    let new_shards = |_: &Runtime| {
        serving_and_closing(drop_call, |shard| -> Task {
            if shard.id == 2 {
                panic!("the close of shard 2");
            }
            Box::pin(pending())
        })
    };
    let server = Server::start(options(2, &dir), new_shards).unwrap();
    let internal_port = server.internal_port();
    Runtime::block_on_compio(|runtime| async move {
        let client = connect(&runtime, internal_port).await;
        bind(&client).await;
        for shard in [1, 2] {
            let (call, _send) = start(&client, NEW_TERM, &INSTANCE, &[&new_term(shard)]).await;
            answer(call).await;
        }
    })
    .unwrap();
    let stopped = server.close().unwrap_err();
    assert_eq!(
        stopped.to_string(),
        "oxia-core-1 panicked: the close of shard 2"
    );
}

/// A task of a core that panics stops the server, which reports the panic:
/// that of the call of a shard, which opens the shard in its task, as the
/// server has one core.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: OS threads or a child process")]
fn test_server_close_reports_the_panic_of_a_task() {
    let _ports = ports();
    let dir = DataDir::new("task");
    let new_shards = |_: &Runtime| serving(|shard, _| panic!("the call of shard {}", shard.id));
    let server = Server::start(options(1, &dir), new_shards).unwrap();
    let internal_port = server.internal_port();
    Runtime::block_on_compio(|runtime| async move {
        let client = connect(&runtime, internal_port).await;
        bind(&client).await;
        let (call, _send) = start(&client, NEW_TERM, &INSTANCE, &[&new_term(1)]).await;
        // The call ends UNKNOWN, then the core stops (grpc-compio's
        // HandlerPanics::Propagate): a client never sees it succeed
        let (messages, (status, _, _)) = answer(call).await;
        assert!(messages.is_empty());
        assert_eq!(status, "2");
    })
    .unwrap();
    let stopped = server.close().unwrap_err();
    assert_eq!(
        stopped.to_string(),
        "oxia-core-0 panicked: the call of shard 1"
    );
}

/// A core that panics stops the server, which reports the panic: that of the
/// core that makes a shard, as its inbox tells it to. The other core stops
/// then too, before the close.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: OS threads or a child process")]
fn test_server_close_reports_the_panic_of_a_core() {
    let _ports = ports();
    let dir = DataDir::new("core");
    let (dropped, mut drops) = unbounded_channel();
    let new_shards = move |_: &Runtime| {
        // Dropped with the shards of its core, once the core has stopped
        let dropped = Dropped(dropped.clone());
        move |shard: i64, _: Entry<FakeShard>| -> FakeShard {
            let _dropped = &dropped;
            panic!("the shard {shard}")
        }
    };
    let server = Server::start(options(2, &dir), new_shards).unwrap();
    let internal_port = server.internal_port();
    Runtime::block_on_compio(|runtime| async move {
        let client = connect(&runtime, internal_port).await;
        bind(&client).await;
        let (call, _send) = start(&client, NEW_TERM, &INSTANCE, &[&new_term(1)]).await;
        let (_, (code, ..)) = answer(call).await;
        assert_ne!(code, "0");
        for _ in 0..2 {
            drops.recv().await.unwrap();
        }
    })
    .unwrap();
    let stopped = server.close().unwrap_err();
    assert_eq!(stopped.to_string(), "oxia-core-0 panicked: the shard 1");
}
