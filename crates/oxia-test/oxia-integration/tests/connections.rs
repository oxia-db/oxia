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

//! The connections of Oxia's gRPC (`oxia_rpc`, and the public port of a data server) where they need
//! virtual time and machines of their own (docs/rust/5-testing.md §5, E-KEEPALIVE,
//! E-READDRESS and E-DIAL): a data server that runs as a process on a simulated
//! machine, the test's code outside it, and a network between them that fails
//! on command.

#![cfg(compio_sim)]

use std::future::Future;
use std::io;
use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

use bytes::Bytes;
use compio_sim::net::{self, Group};
use grpc_compio::client::{Channel, Endpoint, GrpcService};
use http::HeaderMap;
use oxia_error::{Code, Status};
use oxia_integration::Cluster;
use oxia_rpc::client::{Client, ClientPool, ClientStream};
use oxia_rpc::grpc::MAX_GRPC_FRAME_SIZE;

/// How often a server takes the pings of a client, as Go's
/// `keepalive.EnforcementPolicy{MinTime: 5 * time.Second}` does.
const GO_KEEP_ALIVE_MIN_TIME: Duration = Duration::from_secs(5);

/// A call that a server answers at once.
const CHECK: &str = "/grpc.health.v1.Health/Check";
/// A call that a server answers at once too, and then keeps open.
const WATCH: &str = "/grpc.health.v1.Health/Watch";

/// As Go's `TestConnectionReconnectsToNewAddressOfRestartedServer`: the name
/// of the target is looked up on each dial, so the connection reaches a
/// server that restarted on another machine once the name moved there.
#[test]
fn test_connection_reconnects_to_new_address_of_restarted_server() {
    simulated(
        "test_connection_reconnects_to_new_address_of_restarted_server",
        || async move {
            let (old, new) = (0, 1);
            let cluster = Cluster::new(2, NonZeroUsize::MIN);
            cluster.start(old).await.unwrap();
            net::add_host("oxia.test", cluster.ip(old));
            let address = cluster.public_address(old);
            let (_, port) = address.rsplit_once(':').unwrap();
            let (_pool, client) = connect(&format!("oxia.test:{port}"));
            until_answered(&client).await;

            cluster.kill(old);
            net::remove_host("oxia.test");
            net::add_host("oxia.test", cluster.ip(new));
            cluster.start(new).await.unwrap();
            until_answered(&client).await;
        },
    );
}

/// The channel of a pool dials a server that went away again every second at
/// least, however long it was away, so that its calls go through about a second
/// after it is back: gRPC's own backoff would have grown to 6 s by then, and
/// grows to 2 minutes.
#[test]
fn test_client_pool_reaches_a_server_soon_after_an_outage() {
    simulated(
        "test_client_pool_reaches_a_server_soon_after_an_outage",
        || async move {
            let cluster = started().await;
            let (_pool, client) = connect(&cluster.public_address(0));
            let check = || invoke(&client, CHECK);
            check().await.unwrap();

            cluster.kill(0);
            let outage = Instant::now();
            while Instant::now() - outage < Duration::from_secs(10) {
                assert_eq!(check().await.unwrap_err().code(), Code::Unavailable);
                oxia_rt::sleep(Duration::from_millis(100)).await;
            }
            cluster.start(0).await.unwrap();
            let back = Instant::now();
            while check().await.is_err() {
                oxia_rt::sleep(Duration::from_millis(10)).await;
            }

            // A second, with gRPC's jitter of 20%, and the dial
            let waited = Instant::now() - back;
            assert!(waited <= Duration::from_millis(1300), "{waited:?}");
        },
    );
}

/// With a call open and the server's answers lost, the connection pings once
/// it has read nothing for 10 s, and fails its calls with `Unavailable` when
/// no answer comes within 3 s, as grpc-go's keep-alive with Oxia's settings.
#[test]
fn test_connection_keepalive_fails_a_connection_whose_server_doesnt_answer() {
    simulated(
        "test_connection_keepalive_fails_a_connection_whose_server_doesnt_answer",
        || async move {
            let cluster = started().await;
            let (_pool, client) = connect(&cluster.public_address(0));
            until_answered(&client).await;
            let stream = watch(&client).await;
            let started = Instant::now();
            net::partition(Group::outside(), cluster.machine(0));

            let status = stream.message().await.unwrap_err();

            assert_eq!(status.code(), Code::Unavailable, "{status}");
            let waited = Instant::now() - started;
            assert!(waited >= Duration::from_secs(10), "{waited:?}");
            assert!(waited <= Duration::from_secs(14), "{waited:?}");
        },
    );
}

/// The server takes the pings of Oxia's clients, one every 10 s, which its
/// policy allows from 5 s, with no call open too: an idle connection stays
/// up, and its call open as long as it waits.
#[test]
fn test_connection_keepalive_keeps_a_connection_whose_server_answers() {
    simulated(
        "test_connection_keepalive_keeps_a_connection_whose_server_answers",
        || async move {
            let cluster = started().await;
            let (_pool, client) = connect(&cluster.public_address(0));
            until_answered(&client).await;
            let stream = watch(&client).await;
            let received = oxia_rt::timeout(Duration::from_secs(120), stream.message());
            assert!(received.await.is_err(), "the call ended");
            drop(stream);
            oxia_rt::sleep(Duration::from_secs(120)).await;
            invoke(&client, CHECK).await.unwrap();
        },
    );
}

/// A dial that the server never answers fails with `Unavailable` after
/// grpc-go's 20 s.
#[test]
fn test_connection_invoke_fails_with_unavailable_when_the_dial_times_out() {
    simulated(
        "test_connection_invoke_fails_with_unavailable_when_the_dial_times_out",
        || async move {
            let cluster = started().await;
            net::partition(Group::outside(), cluster.machine(0));
            let target = cluster.public_address(0);
            let (_pool, client) = connect(&target);
            let started = Instant::now();

            let status = invoke(&client, CHECK).await.unwrap_err();

            assert_eq!(status.code(), Code::Unavailable, "{status}");
            assert!(status.message().contains(&target), "{status}");
            let waited = Instant::now() - started;
            assert!(waited >= Duration::from_secs(20), "{waited:?}");
        },
    );
}

/// Each port of the server takes pings as often as every 5 s, with no call open, as Go's
/// `EnforcementPolicy` does, so Oxia's clients, which ping every 10 s even
/// when idle, keep their connections; a client that pings more often loses
/// its connection, which the server ends with GOAWAY `too_many_pings`.
#[test]
fn test_server_takes_the_pings_of_oxias_clients() {
    simulated(
        "test_server_takes_the_pings_of_oxias_clients",
        || async move {
            let cluster = started().await;
            for address in [cluster.public_address(0), cluster.internal_address(0)] {
                let pinging = |interval| {
                    Endpoint::from_shared(format!("http://{}", address))
                        .unwrap()
                        .http2_keep_alive_interval(interval)
                        .keep_alive_while_idle(true)
                        .http2_max_pings_without_data(None)
                        .connect_lazy()
                };

                // Idle, at Go's limit: as many pings as make the three strikes after
                // which a stricter server sends GOAWAY
                let at_the_limit = pinging(GO_KEEP_ALIVE_MIN_TIME + Duration::from_millis(100));
                assert!(call(&at_the_limit, CHECK).await.is_ok());
                oxia_rt::sleep(GO_KEEP_ALIVE_MIN_TIME * 4).await;
                assert!(call(&at_the_limit, CHECK).await.is_ok());
                // With a call open, which would end with its connection: a new one, as a client
                // pings a server less often after such an end
                let at_the_limit = pinging(GO_KEEP_ALIVE_MIN_TIME + Duration::from_millis(100));
                let held = call(&at_the_limit, WATCH);
                let held = oxia_rt::timeout(GO_KEEP_ALIVE_MIN_TIME * 8, held).await;
                assert!(held.is_err(), "the call ended: {held:?}");

                // More often: the server ends the connection after a few strikes,
                // with the call that it carries
                let too_often = pinging(Duration::from_millis(100));
                let hung = call(&too_often, WATCH);
                let status = oxia_rt::timeout(Duration::from_secs(60), hung).await;
                let status = status
                    .expect("the server keeps the connection")
                    .unwrap_err();
                assert_eq!(status.code(), Code::Unavailable, "{status}");
            }
        },
    );
}

/// Runs `test`, the test `name`, as a simulated test of the harness, with the
/// logs, from the debug level, going nowhere: so that they are written.
fn simulated<F, Fut>(name: &str, test: F)
where
    F: Fn() -> Fut + Sync,
    Fut: Future<Output = ()>,
{
    // With a second subscriber, each log asks the subscriber of its thread
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_writer(io::sink)
        .finish();
    tracing::subscriber::with_default(subscriber, || oxia_integration::test(name, test));
}

/// A cluster of one data server, which serves.
async fn started() -> Cluster {
    let cluster = Cluster::new(1, NonZeroUsize::MIN);
    let started = cluster.start(0).await;
    started.expect("the server starts");
    cluster
}

/// A client of `target`, on a connection of its own, and the pool that holds
/// it.
fn connect(target: &str) -> (ClientPool, Client) {
    let pool = ClientPool::new(None, None);
    let client = pool.connect(target).expect("a target of host:port");
    (pool, client)
}

/// Calls `method` with an empty request.
async fn invoke(client: &Client, method: &str) -> Result<Bytes, Status> {
    client
        .invoke(method, Bytes::new(), HeaderMap::new(), None)
        .await
}

/// Calls [`CHECK`] with `client` until it answers, for 3 s at most: about
/// gRPC's backoff of a redial, 1 s with a jitter of 20%.
async fn until_answered(client: &Client) {
    for _ in 0..300 {
        if invoke(client, CHECK).await.is_ok() {
            return;
        }
        oxia_rt::sleep(Duration::from_millis(10)).await;
    }
    panic!("no answer after 3 s");
}

/// Opens a [`WATCH`] with `client`, which has its first answer, and gets no other.
async fn watch(client: &Client) -> ClientStream {
    let opened = async {
        let stream = client.open(WATCH, HeaderMap::new(), None).await?;
        stream.send_message(Bytes::new()).await?;
        stream.close_send();
        let first = stream.message().await?;
        assert!(first.is_some(), "a watch answers at once");
        Ok::<_, Status>(stream)
    };
    opened.await.expect("the server serves the health")
}

/// Calls `method` on `channel` with an empty request until the call ends, and returns its status if it
/// isn't `Ok`.
async fn call(channel: &Channel, method: &str) -> Result<(), Status> {
    let request = grpc_compio::Request::new(());
    let stream = channel.call(method, request, MAX_GRPC_FRAME_SIZE).await?;
    stream.send_message(Bytes::new()).await?;
    stream.close_send();
    while stream.message().await?.is_some() {}
    Ok(())
}
