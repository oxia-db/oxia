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

use std::net::Ipv4Addr;

use oxia_runtime::Simulation;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::*;

const SECOND: Duration = Duration::from_secs(1);

#[test]
fn test_network_carries_the_bytes_both_ways() {
    run(|network, runtime| async move {
        let listeners = network.bind(server(), NonZeroUsize::MIN).unwrap();
        let mut client = dial(&network, client_ip()).await.unwrap();
        let (mut accepted, peer) = listeners[0].accept().await.unwrap();
        assert_eq!(peer.ip(), client_ip());
        client.write_all(b"ping").await.unwrap();
        assert_eq!(read(&mut accepted, 4).await, b"ping");
        accepted.write_all(b"pong").await.unwrap();
        accepted.flush().await.unwrap();
        assert_eq!(read(&mut client, 4).await, b"pong");
        assert_eq!(runtime.now(), Instant::default());
    });
}

#[test]
fn test_network_delivers_in_order_after_the_latency() {
    run(|network, runtime| async move {
        network.set_latency(SECOND, 3 * SECOND);
        let listeners = network.bind(server(), NonZeroUsize::MIN).unwrap();
        let mut client = dial(&network, client_ip()).await.unwrap();
        let (mut accepted, _) = listeners[0].accept().await.unwrap();
        for byte in 0..10u8 {
            client.write_all(&[byte]).await.unwrap();
        }
        let start = runtime.now();
        assert_eq!(read(&mut accepted, 10).await, (0..10).collect::<Vec<_>>());
        let took = runtime.now() - start;
        assert!(took >= SECOND && took <= 3 * SECOND, "{took:?}");
    });
}

#[test]
fn test_network_partition_holds_the_bytes_until_healed() {
    run(|network, runtime| async move {
        let listeners = network.bind(server(), NonZeroUsize::MIN).unwrap();
        let mut client = dial(&network, client_ip()).await.unwrap();
        let (mut accepted, _) = listeners[0].accept().await.unwrap();
        network.partition(server().ip(), client_ip());
        client.write_all(b"held").await.unwrap();
        let mut buf = [0; 4];
        let held = runtime.timeout(SECOND, accepted.read_exact(&mut buf)).await;
        assert!(held.is_err());
        let refused = runtime.timeout(SECOND, dial(&network, client_ip())).await;
        assert!(
            refused.is_err(),
            "a dial across a partition never completes"
        );
        let reading = runtime.spawn(async move { read(&mut accepted, 4).await });
        runtime.sleep(SECOND).await;
        network.heal(client_ip(), server().ip());
        assert_eq!(reading.await, b"held");

        network.partition(client_ip(), server().ip());
        network.heal_all();
        assert!(dial(&network, client_ip()).await.is_ok());
    });
}

#[test]
fn test_network_cut_resets_both_sides() {
    run(|network, _| async move {
        let listeners = network.bind(server(), NonZeroUsize::MIN).unwrap();
        let mut client = dial(&network, client_ip()).await.unwrap();
        let (mut accepted, _) = listeners[0].accept().await.unwrap();
        let other: IpAddr = Ipv4Addr::new(10, 0, 0, 3).into();
        network.cut(other, server().ip());
        client.write_all(b"kept").await.unwrap();
        assert_eq!(read(&mut accepted, 4).await, b"kept");
        network.cut(server().ip(), client_ip());
        let mut buf = [0; 1];
        let error = accepted.read(&mut buf).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::ConnectionReset);
        let error = client.write_all(b"x").await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::ConnectionReset);
    });
}

#[test]
fn test_network_drop_ends_the_stream_of_the_other_side() {
    run(|network, _| async move {
        let listeners = network.bind(server(), NonZeroUsize::MIN).unwrap();
        let mut client = dial(&network, client_ip()).await.unwrap();
        let (mut accepted, _) = listeners[0].accept().await.unwrap();
        client.write_all(b"last").await.unwrap();
        drop(client);
        assert_eq!(read(&mut accepted, 4).await, b"last");
        let mut buf = [0; 1];
        assert_eq!(accepted.read(&mut buf).await.unwrap(), 0);
        let error = accepted.write_all(b"x").await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
    });
}

#[test]
fn test_network_bind_spreads_the_connections_over_the_cores() {
    run(|network, _| async move {
        let cores = NonZeroUsize::new(2).unwrap();
        let listeners = network.bind(server(), cores).unwrap();
        let error = network.bind(server(), cores).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AddrInUse);
        let _dialed: Vec<_> = futures(&network, 20).await;
        let counts: Vec<_> = listeners
            .iter()
            .map(|listener| listener.connections.borrow().len())
            .collect();
        assert!(counts.iter().all(|&n| n > 0), "{counts:?}");
        for listener in listeners {
            listener.close().await;
        }
        assert!(network.bind(server(), cores).is_ok());
    });
}

#[test]
fn test_network_dial_refuses_what_it_can_not_reach() {
    run(|network, _| async move {
        let status = dial(&network, client_ip()).await.err().unwrap();
        assert_eq!(status.code(), Code::Unavailable);
        assert!(
            status.message().ends_with("connection refused"),
            "{status:?}"
        );
        let dialer = network.dialer(client_ip());
        let status = dialer.dial("server:6649", None).await.err().unwrap();
        assert!(status.message().ends_with("not an address of the network"));
        let tls = ClientTlsConfig::system();
        let status = dialer.dial("10.0.0.2:6649", Some(tls)).await.err().unwrap();
        assert!(status.message().ends_with("TLS isn't simulated"));
        let listeners = network.bind(server(), NonZeroUsize::MIN).unwrap();
        drop(listeners);
        assert!(dial(&network, client_ip()).await.is_err());
    });
}

#[test]
fn test_network_wakes_a_reader_that_waits() {
    run(|network, runtime| async move {
        let listeners = network.bind(server(), NonZeroUsize::MIN).unwrap();
        assert_eq!(listeners[0].local_addr(), server());
        let mut client = dial(&network, client_ip()).await.unwrap();
        let (mut accepted, _) = listeners[0].accept().await.unwrap();
        let reading = runtime.spawn(async move {
            let first = read(&mut accepted, 2).await;
            let second = read(&mut accepted, 2).await;
            let mut buf = [0; 1];
            let end = accepted.read(&mut buf).await.unwrap();
            (first, second, end)
        });
        runtime.sleep(SECOND).await;
        client.write_all(b"abcd").await.unwrap();
        runtime.sleep(SECOND).await;
        client.shutdown().await.unwrap();
        let (first, second, end) = reading.await;
        assert_eq!((first, second, end), (b"ab".to_vec(), b"cd".to_vec(), 0));
    });
}

#[test]
fn test_network_debug() {
    run(|network, _| async move {
        let listeners = network.bind(server(), NonZeroUsize::MIN).unwrap();
        let client = network.connect(client_ip(), server()).unwrap();
        network.partition(client_ip(), server().ip());
        assert_eq!(
            format!("{network:?}"),
            "Network { listeners: 1, partitions: {(10.0.0.1, 10.0.0.2)}, .. }"
        );
        assert_eq!(
            format!("{client:?}"),
            "SimStream { local: 10.0.0.1, peer: 10.0.0.2, .. }"
        );
        assert_eq!(
            format!("{:?}", listeners[0]),
            "SimListener { address: 10.0.0.2:6649, .. }"
        );
    });
}

fn client_ip() -> IpAddr {
    Ipv4Addr::new(10, 0, 0, 1).into()
}

fn server() -> SocketAddr {
    SocketAddr::new(Ipv4Addr::new(10, 0, 0, 2).into(), 6649)
}

fn run<F: Future<Output = ()>>(test: impl FnOnce(Network, Runtime) -> F) {
    let simulation = Simulation::new(1);
    let network = Network::new(simulation.runtime());
    simulation.block_on(test(network, simulation.runtime()));
}

async fn dial(network: &Network, from: IpAddr) -> Result<Box<dyn Io>, Status> {
    network.dialer(from).dial(&server().to_string(), None).await
}

async fn futures(network: &Network, count: usize) -> Vec<Box<dyn Io>> {
    let mut dialed = Vec::new();
    for _ in 0..count {
        dialed.push(dial(network, client_ip()).await.unwrap());
    }
    dialed
}

async fn read(stream: &mut (impl AsyncRead + Unpin), len: usize) -> Vec<u8> {
    let mut buf = vec![0; len];
    stream.read_exact(&mut buf).await.unwrap();
    buf
}
