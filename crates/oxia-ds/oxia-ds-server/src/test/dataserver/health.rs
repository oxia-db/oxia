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

//! The health of a server, on both of its ports, which the ctl slot tells.

use std::net::{Ipv4Addr, TcpStream};
use std::time::Duration;

use bytes::Bytes;
use oxia_error::Code;
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::replication::{KeySortingType, NewTermResponse};
use oxia_rpc::client::Client;

use super::fixtures::{
    DataDir, HEALTH_CHECK, INSTANCE, NEW_TERM, PUSH_SHARD_ASSIGNMENTS, WATCH, bind, boot, config,
    connect, coordinate, health, new_server, new_term_request, ports, standalone, start,
};
use oxia_ds_config::InitialShards;

/// The requests for the health of the server, of its readiness, and of what it doesn't know.
const SERVICES: [&[u8]; 3] = [b"", b"\x0a\x0eoxia-readiness", b"\x0a\x05other"];

/// The answers to a check of each of [`SERVICES`]: the message, or the code of the refusal.
async fn check(client: &Client) -> Vec<Result<Bytes, Code>> {
    let mut answers = Vec::new();
    for service in SERVICES {
        let checked = start(client, HEALTH_CHECK, &[], &[service]).await;
        let checked = checked.end().await.map(|mut messages| messages.remove(0));
        answers.push(checked.map_err(|status| status.code()));
    }
    answers
}

/// Before a handshake, and until the first assignments, the server serves and isn't ready. Both ports
/// say the same.
#[compio::test]
async fn test_server_tells_its_health_on_both_ports() {
    let _ports = ports();
    let dir = DataDir::new("health-ports");
    let server = boot(new_server(config(2, &dir))).await.unwrap();
    let clients = [server.public_port(), server.internal_port()].map(connect);
    let serving = || Ok(health(ServingStatus::SERVING));
    let unknown = || Err(Code::NotFound);
    for client in &clients {
        assert_eq!(check(client).await, [serving(), unknown(), unknown()]);
    }
    bind(&clients[1]).await;
    for client in &clients {
        assert_eq!(check(client).await, [serving(), unknown(), unknown()]);
    }
    let pushed = start(&clients[1], PUSH_SHARD_ASSIGNMENTS, &INSTANCE, &[b""]).await;
    pushed.end().await.unwrap();
    // The ctl slot has them once it has answered
    for client in &clients {
        assert_eq!(check(client).await, [serving(), serving(), unknown()]);
    }
    server.close().await.unwrap();
}

/// A server that has initial shards is ready as soon as its port opens.
#[compio::test]
async fn test_server_with_initial_shards_is_ready_once_its_port_opens() {
    let _ports = ports();
    let shards = InitialShards {
        count: 4,
        key_sorting: KeySortingType::NATURAL,
        notifications_enabled: false,
    };
    for round in 0..5 {
        let dir = DataDir::new(&format!("health-initial{round}"));
        let config = config(2, &dir);
        let port = config.server.public.bind_address.clone();
        let port = port.rsplit_once(':').unwrap().1.parse().unwrap();
        let client = connect(port);
        let mut server = standalone(config, shards);
        let first = async {
            // Not by a bind, which could take the port from the server
            while TcpStream::connect((Ipv4Addr::LOCALHOST, port)).is_err() {
                oxia_rt::sleep(Duration::from_micros(100)).await;
            }
            check(&client).await
        };
        let answers = tokio::select! {
            ended = crate::Lifecycle::bootstrap(&mut server) => panic!("it returned {ended:?}"),
            answers = first => answers,
        };
        let serving = || Ok(health(ServingStatus::SERVING));
        assert_eq!(answers, [serving(), serving(), Err(Code::NotFound)]);
        crate::Lifecycle::close(&mut server).await.unwrap();
    }
}

/// Every channel of a client watches the health of its server. Many that read nothing hold up neither
/// the calls that open a shard, which the ctl slot places, nor the close.
#[compio::test]
async fn test_server_goes_on_with_many_watches() {
    const WATCHES: usize = 1000;
    let _ports = ports();
    let dir = DataDir::new("health-watches");
    let server = boot(new_server(config(2, &dir))).await.unwrap();
    let (public, internal) = (
        connect(server.public_port()),
        connect(server.internal_port()),
    );
    bind(&internal).await;
    let mut watches = Vec::with_capacity(WATCHES);
    for _ in 0..WATCHES {
        watches.push(start(&public, WATCH, &[], &[b""]).await);
    }
    let calls = async {
        for shard in 0..10 {
            let request = oxia_proto::replication::NewTermRequest {
                shard,
                ..new_term_request(1)
            };
            let _: NewTermResponse = coordinate(&internal, NEW_TERM, &request).await;
        }
    };
    oxia_rt::timeout(Duration::from_secs(10), calls)
        .await
        .unwrap();
    let closing = oxia_rt::timeout(Duration::from_secs(4), server.close());
    closing.await.unwrap().unwrap();
    for watch in watches {
        assert_eq!(watch.next().await, Some(health(ServingStatus::SERVING)));
        assert_eq!(watch.next().await, Some(health(ServingStatus::NOT_SERVING)));
        assert!(watch.end().await.unwrap().is_empty());
    }
}
