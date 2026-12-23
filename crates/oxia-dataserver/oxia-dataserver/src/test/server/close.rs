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

/// The close ends the health checks, which say NOT_SERVING first, and the
/// streams of the coordinator and of the clients, closes the shards, and frees
/// the ports. A server that starts again opens the shards, and leads on.
#[test]
fn test_server_close_ends_the_streams_and_frees_the_ports() {
    let _ports = ports();
    let dir = DataDir::new("close");
    let server = Blocking::start(options(2, &dir)).unwrap();
    let (public_port, internal_port) = (server.public_port(), server.internal_port());
    Runtime::block_on_compio(|runtime| async move {
        let client = connect(&runtime, internal_port).await;
        bind(&client).await;
        for shard in [1, 2] {
            let request = NewTermRequest {
                shard,
                ..new_term_request(1)
            };
            let _: NewTermResponse = coordinate(&client, NEW_TERM, &request).await;
        }
        let (watch, _send) = start(&client, WATCH, &[], &[b""]).await;
        let mut watch = Messages::of(watch).await;
        assert_eq!(watch.next().await, Some(health(ServingStatus::SERVING)));
        let push = oxia_dsapi::test_client::start_open(&client, PUSH_SHARD_ASSIGNMENTS, &INSTANCE);
        let (pushed, mut push) = push.await;
        // One without a namespace, which makes the server ready
        push.send_data(oxia_dsapi::test_client::framed(&[b""]), false)
            .unwrap();
        let ready = b"\x0a\x0eoxia-readiness";
        while answer(start(&client, HEALTH_CHECK, &[], &[ready]).await.0)
            .await
            .1
            .0
            != "0"
        {
            runtime.sleep(Duration::from_millis(5)).await;
        }
        let closed = thread::spawn(move || server.close());
        assert_eq!(watch.next().await, Some(health(ServingStatus::NOT_SERVING)));
        assert_eq!(watch.end().await, "0");
        assert_eq!(pushed.end().await, "0");
        closed.join().unwrap().unwrap();
    })
    .unwrap();
    for port in [public_port, internal_port] {
        StdListener::bind((Ipv4Addr::LOCALHOST, port)).unwrap();
    }
    let server = Blocking::start(options(2, &dir)).unwrap();
    let internal_port = server.internal_port();
    Runtime::block_on_compio(|runtime| async move {
        let client = connect(&runtime, internal_port).await;
        let _: NewTermResponse = coordinate(&client, NEW_TERM, &new_term_request(2)).await;
    })
    .unwrap();
    server.close().unwrap();
}

/// A server whose replication panics when its leader calls the follower.
fn panicking(options: Options) -> Blocking {
    let started = Blocking::run(move || {
        Server::start_with_rpc(options, FileFs, |_, _| {
            let rpc = FakeReplicationRpc::default();
            *rpc.get_replicate_stream.borrow_mut() =
                Box::new(|follower| panic!("the call of {follower}"));
            Rc::new(rpc)
        })
    });
    started.unwrap()
}

/// A task of a slot that panics stops the server at once, every slot of it,
/// which reports the panic: that of a leader that calls its follower.
#[test]
fn test_server_stops_when_a_task_panics() {
    let _ports = ports();
    let dir = DataDir::new("task");
    let server = panicking(options(2, &dir));
    let (public_port, internal_port) = (server.public_port(), server.internal_port());
    Runtime::block_on_compio(|runtime| async move {
        let client = connect(&runtime, internal_port).await;
        bind(&client).await;
        let _: NewTermResponse = coordinate(&client, NEW_TERM, &new_term_request(1)).await;
        let no_entry = EntryId {
            term: -1,
            offset: -1,
            ..EntryId::default()
        };
        let request = BecomeLeaderRequest {
            namespace: DEFAULT_NAMESPACE.into(),
            shard: 0,
            term: 1,
            replication_factor: 2,
            follower_maps: [("follower:6649".to_owned(), no_entry)]
                .into_iter()
                .collect(),
            ..BecomeLeaderRequest::default()
        };
        let messages: [&[u8]; 1] = [&request.encode_to_vec()];
        let (call, _send) = start(&client, BECOME_LEADER, &INSTANCE, &messages).await;
        answer(call).await;
        // It stops by itself
        for port in [public_port, internal_port] {
            while TcpStream::connect((Ipv4Addr::LOCALHOST, port))
                .await
                .is_ok()
            {
                runtime.sleep(Duration::from_millis(5)).await;
            }
        }
    })
    .unwrap();
    let stopped = server.close().unwrap_err();
    assert_eq!(
        stopped.to_string(),
        "data-0 panicked: the call of follower:6649"
    );
}

/// Two servers can't have the same port: they would each get a part of its
/// connections.
#[test]
fn test_server_start_fails_on_the_port_of_another_server() {
    let _ports = ports();
    let (dir, other) = (DataDir::new("first"), DataDir::new("second"));
    let first = Blocking::start(options(2, &dir)).unwrap();
    let mut options = options(2, &other);
    options.server.public.bind_address = format!("127.0.0.1:{}", first.public_port());
    let error = Blocking::start(options).unwrap_err();
    assert!(matches!(error, StartError::Bind(_)), "{error}");
    first.close().unwrap();
}
