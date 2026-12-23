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

//! The tests of the sockets that a server binds and accepts on, which are
//! the system's: compio-sim doesn't simulate what std and socket2 do with
//! them, so they run on compio alone.

use std::error::Error as _;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener as StdListener};
use std::time::Duration;

use compio::net::TcpStream;
use http::HeaderMap;
use oxia_rt::Runtime;
use socket2::{Domain, Socket, Type};

use super::fixtures::*;
use crate::grpc_server::GrpcServer;
use oxia_http::maps_ipv4;

/// A server binds its address as Go's `net.Listen` does: every wildcard binds
/// IPv6's, which takes IPv4's clients too, and a name its first IPv4 address.
/// No other socket shares its port.
#[test]
fn test_grpc_server_start_binds_as_go() {
    run(async {
        assert!(maps_ipv4(), "the system doesn't map IPv4 into IPv6");
        let runtime = Runtime::compio();
        let wildcard = IpAddr::from(Ipv6Addr::UNSPECIFIED);
        let loopback = IpAddr::from(Ipv4Addr::LOCALHOST);
        for (bind_address, ip) in [
            ("", wildcard),
            (":0", wildcard),
            ("0.0.0.0:0", wildcard),
            ("[::]:0", wildcard),
            ("localhost:0", loopback),
            ("[::ffff:127.0.0.1]:0", loopback),
        ] {
            let server = loop {
                let server = start(&runtime, bind_address).await;
                assert_eq!(server.address.ip(), ip, "{bind_address}");
                let address = SocketAddr::from((Ipv4Addr::LOCALHOST, server.port()));
                let channel = client(address.port());
                let timeout = Some(Duration::from_secs(10));
                let answered = call(&channel, UNARY, HeaderMap::new(), timeout, b"hi").await;
                if answered.is_ok() {
                    break server;
                }
                // The port that macOS picks for IPv6's wildcard can be one that a
                // socket of IPv4 listens on, such as another program's, which
                // then takes IPv4's clients: the test tries another port
                server.close().await;
                let taken = TcpStream::connect(address).await.is_ok();
                assert!(taken, "{bind_address}: {answered:?}");
            };
            let other = Socket::new(Domain::for_address(server.address), Type::STREAM, None);
            let other = other.unwrap();
            other.set_reuse_port(true).unwrap();
            assert!(
                other.bind(&server.address.into()).is_err(),
                "{bind_address}"
            );
            server.close().await;
        }
    });
}

/// A port that is taken fails the start with the system's error, as in Go.
#[test]
fn test_grpc_server_start_returns_listen_error() {
    run(async {
        let taken = StdListener::bind("127.0.0.1:0").unwrap();
        let address = taken.local_addr().unwrap().to_string();
        let runtime = Runtime::compio();
        let started = GrpcServer::start(
            &runtime,
            "public",
            &address,
            Echo::new(&runtime),
            None,
            None,
        )
        .await;
        let Err(error) = started else {
            panic!("the server started on a port that is taken");
        };
        assert_eq!(error.source.raw_os_error(), Some(libc::EADDRINUSE));
        let expected = format!("failed to start the public gRPC server on {address}: ");
        assert!(error.to_string().starts_with(&expected), "{error}");
        assert!(error.source().is_some());
    });
}

/// An address that isn't one fails the start, with Go's reason.
#[test]
fn test_grpc_server_start_returns_address_error() {
    run(async {
        let runtime = Runtime::compio();
        let started = GrpcServer::start(
            &runtime,
            "public",
            "localhost",
            Echo::new(&runtime),
            None,
            None,
        )
        .await;
        let Err(error) = started else {
            panic!("the server started on an address without a port");
        };
        assert_eq!(error.source.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(
            error.to_string(),
            "failed to start the public gRPC server on localhost: \
             address localhost: missing port in address"
        );
    });
}

/// An accept that fails for want of a descriptor is retried as grpc-go does,
/// and close stops the retries. It runs in a process of its own, whose limit
/// of files it lowers, and on Linux only: Linux keeps the connection queued
/// for the next accept, where macOS drops it.
#[cfg(target_os = "linux")]
#[test]
fn test_grpc_server_serve_retries_temporary_errors() {
    const CHILD: &str = "OXIA_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        return retries_temporary_errors();
    }
    let (_, module) = module_path!().split_once("::").unwrap();
    let name = format!("{module}::test_grpc_server_serve_retries_temporary_errors");
    let _ports = ports();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([name.as_str(), "--exact"])
        .env(CHILD, "1")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}{stderr}");
    assert!(stdout.contains("1 passed"), "{stdout}{stderr}");
}

/// The body of `test_grpc_server_serve_retries_temporary_errors`, in its
/// process of its own.
#[cfg(target_os = "linux")]
fn retries_temporary_errors() {
    use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};

    let limit = getrlimit(Resource::Nofile);
    let lowered = Rlimit {
        current: Some(256),
        maximum: limit.maximum,
    };
    setrlimit(Resource::Nofile, lowered).unwrap();
    logging(|logs| {
        run(async {
            let runtime = Runtime::compio();
            let server = start(&runtime, "127.0.0.1:0").await;
            let address = SocketAddr::from((Ipv4Addr::LOCALHOST, server.port()));

            // Every descriptor taken but a client's, whose connection waits
            let mut files = exhaust();
            files.pop();
            let connected = std::time::Instant::now();
            let _waiting = TcpStream::connect(address).await.unwrap();
            // grpc-compio backs off as grpc-go does, but doesn't log the delays
            retries(&runtime, logs, 3).await;
            assert!(connected.elapsed() >= Duration::from_millis(15));

            // Descriptors again
            files.truncate(files.len() - 4);
            // The connection that waited is accepted, and a call on another is
            // served: both stay open, with their descriptors
            let channel = client(address.port());
            let answered = unary(&channel, b"accepted").await;
            assert_eq!(answered.unwrap(), vec![bytes::Bytes::from("accepted")]);

            // The next accept that fails waits 5 ms again
            let before = logs.retries().len();
            files.extend(exhaust());
            files.pop();
            let _stream = TcpStream::connect(address).await.unwrap();
            retries(&runtime, logs, before + 8).await;

            // Close while the server waits to retry: it ends the wait, rather than
            // accept again, which would fail and retry once more
            let waiting = logs.retries().len();
            server.close().await;
            assert_eq!(logs.retries().len(), waiting);
            drop(files);
            assert!(StdListener::bind(address).is_ok());
        });
    });
}

/// Opens files until the process may open no more.
#[cfg(target_os = "linux")]
fn exhaust() -> Vec<std::fs::File> {
    let mut files = Vec::new();
    loop {
        match std::fs::File::open("/dev/null") {
            Ok(file) => files.push(file),
            Err(error) => {
                assert_eq!(error.raw_os_error(), Some(libc::EMFILE));
                return files;
            }
        }
    }
}

/// The delays of the retries of accepts that the server logged, once there
/// are `count`.
#[cfg(target_os = "linux")]
async fn retries(runtime: &Runtime, logs: &Logs, count: usize) -> Vec<String> {
    for _ in 0..10_000 {
        let delays = logs.retries();
        if delays.len() >= count {
            return delays;
        }
        runtime.sleep(Duration::from_millis(1)).await;
    }
    panic!("fewer than {count} retries after 10 s: {:?}", logs.lines());
}

/// The backlog is the system's largest, as in Go: the connections wait in it
/// while the server doesn't accept, up to `somaxconn`. On Linux only, whose
/// `somaxconn` is 4096 by default, where macOS's is 128.
#[cfg(target_os = "linux")]
#[test]
fn test_grpc_server_start_listens_with_the_largest_backlog() {
    let somaxconn = std::fs::read_to_string("/proc/sys/net/core/somaxconn").unwrap();
    let count = somaxconn.trim().parse::<usize>().unwrap().min(200);
    run(async {
        let runtime = Runtime::compio();
        let server = start(&runtime, "127.0.0.1:0").await;
        let address = SocketAddr::from((Ipv4Addr::LOCALHOST, server.port()));
        // The clients connect while this thread, which accepts, waits for
        // them: a connection that the backlog doesn't hold isn't answered
        let clients = std::thread::spawn(move || {
            let timeout = Duration::from_secs(1);
            let connect = |_| std::net::TcpStream::connect_timeout(&address, timeout);
            (0..count).map(connect).collect::<io::Result<Vec<_>>>()
        });
        let clients = clients.join().unwrap();
        server.close().await;
        assert_eq!(clients.unwrap().len(), count);
    });
}
