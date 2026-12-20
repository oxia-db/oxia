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
use std::sync::PoisonError;
use std::time::Duration;

use compio::net::TcpStream;
use oxia_runtime::Runtime;
use socket2::{Domain, SockRef, Socket, Type};

use super::fixtures::*;
use crate::rpc::grpc_server::GrpcServer;
use crate::rpc::grpc_server::listener::bind::{
    maps_ipv4, preferred, socket_address, split_host_port,
};
use crate::rpc::grpc_server::listener::{bind, is_temporary};

/// A server binds its address as Go's `net.Listen` does: every wildcard binds
/// IPv6's, which takes IPv4's clients too, and a name its first IPv4 address.
/// No other socket shares its port.
#[test]
#[cfg_attr(
    compio_sim,
    ignore = "sim: the system's sockets, through std and socket2"
)]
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
            let server = start(&runtime, bind_address).await;
            assert_eq!(server.address.ip(), ip, "{bind_address}");
            let answered = unary(&client(server.port()), b"hi").await;
            assert!(answered.is_ok(), "{bind_address}");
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
#[cfg_attr(
    compio_sim,
    ignore = "sim: the system's sockets, through std and socket2"
)]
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
#[cfg_attr(
    compio_sim,
    ignore = "sim: the system's sockets, through std and socket2"
)]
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
#[cfg_attr(
    compio_sim,
    ignore = "sim: the system's sockets, through std and socket2"
)]
fn test_grpc_server_serve_retries_temporary_errors() {
    const CHILD: &str = "OXIA_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        return retries_temporary_errors();
    }
    let (_, module) = module_path!().split_once("::").unwrap();
    let name = format!("{module}::test_grpc_server_serve_retries_temporary_errors");
    let _ports = PORTS.lock().unwrap_or_else(PoisonError::into_inner);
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
            let stream = TcpStream::connect(address).await.unwrap();
            // grpc-compio backs off as grpc-go does, but doesn't log the delays
            retries(&runtime, logs, 3).await;
            assert!(connected.elapsed() >= Duration::from_millis(15));

            // Descriptors again
            files.truncate(files.len() - 4);
            // The connection that waited is accepted, and a call on another is
            // served: both stay open, with their descriptors
            let channel = client(address.port());
            let answered = unary(&channel, b"accepted").await;
            assert_eq!(answered, Ok(vec![bytes::Bytes::from("accepted")]));

            // The next accept that fails waits 5 ms again
            let before = logs.retries().len();
            files.extend(exhaust());
            files.pop();
            let _stream = TcpStream::connect(address).await.unwrap();
            retries(&runtime, logs, before + 8).await;

            // Close while the server waits to retry: it doesn't wait. The client
            // that waited goes first: grpc-compio waits a second for a connection
            // without a preface (grpc-compio#155)
            drop(stream);
            let closing = std::time::Instant::now();
            server.close().await;
            assert!(closing.elapsed() < Duration::from_millis(320));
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
#[cfg_attr(
    compio_sim,
    ignore = "sim: the system's sockets, through std and socket2"
)]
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

/// The servers of the cores get a socket each, which listens on one port: the
/// one that the system picks for port 0, on the wildcard too, where each takes
/// IPv4's clients. The port is taken for another socket.
#[test]
#[cfg_attr(
    compio_sim,
    ignore = "sim: the system's sockets, through std and socket2"
)]
fn test_bind_binds_one_port_for_each_server() {
    run(async {
        for (bind_address, only_v6) in [
            ("127.0.0.1:0", None),
            (":0", Some(false)),
            ("[::]:0", Some(false)),
        ] {
            let sockets = bind("test", bind_address, cores(3)).await.unwrap();
            let ports: Vec<_> = sockets.iter().map(port_of).collect();
            assert_eq!(ports, [ports[0]; 3], "{bind_address}");
            assert_ne!(ports[0], 0, "{bind_address}");
            let only_v6s: Vec<_> = sockets
                .iter()
                .map(|socket| SockRef::from(socket).only_v6().ok())
                .collect();
            assert_eq!(only_v6s, [only_v6; 3], "{bind_address}");
            let error = StdListener::bind(sockets[0].local_addr().unwrap()).unwrap_err();
            assert_eq!(
                error.raw_os_error(),
                Some(libc::EADDRINUSE),
                "{bind_address}"
            );
            assert_eq!(accepted(&sockets, ports[0]).iter().sum::<usize>(), CLIENTS);
        }
    });
}

/// A port that a socket has fails the bind, with the system's error, as in
/// Go: whether the socket shares its port or not.
#[test]
#[cfg_attr(
    compio_sim,
    ignore = "sim: the system's sockets, through std and socket2"
)]
fn test_bind_returns_listen_error() {
    run(async {
        let taken = StdListener::bind("127.0.0.1:0").unwrap();
        let address = taken.local_addr().unwrap().to_string();
        let other = bind("other", "127.0.0.1:0", cores(2)).await.unwrap();
        let shared = format!("127.0.0.1:{}", port_of(&other[0]));
        for (address, count) in [(&address, 1), (&address, 2), (&shared, 1), (&shared, 2)] {
            let error = bind("public", address, cores(count)).await.unwrap_err();
            assert_eq!(error.source.raw_os_error(), Some(libc::EADDRINUSE));
            let expected = format!("failed to start the public gRPC server on {address}: ");
            assert!(error.to_string().starts_with(&expected), "{error}");
        }
    });
}

/// Once bound, the port of several servers takes another socket that shares
/// ports, as theirs do, where the port of one server refuses it, as Go's.
#[test]
#[cfg_attr(
    compio_sim,
    ignore = "sim: the system's sockets, through std and socket2"
)]
fn test_bind_shares_the_port_of_several_servers_only() {
    run(async {
        for (count, shared) in [(1, false), (2, true)] {
            let sockets = bind("test", "127.0.0.1:0", cores(count)).await.unwrap();
            let other = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
            other.set_reuse_port(true).unwrap();
            let bound = other.bind(&sockets[0].local_addr().unwrap().into());
            assert_eq!(bound.is_ok(), shared, "{count}");
        }
    });
}

/// Linux deals the connections of a port out among the sockets of its
/// servers, where macOS gives them all to one.
#[cfg(target_os = "linux")]
#[test]
#[cfg_attr(
    compio_sim,
    ignore = "sim: the system's sockets, through std and socket2"
)]
fn test_bind_shares_the_connections_of_the_port() {
    run(async {
        for bind_address in ["127.0.0.1:0", "[::]:0"] {
            let sockets = bind("test", bind_address, cores(2)).await.unwrap();
            let accepted = accepted(&sockets, port_of(&sockets[0]));
            let all = accepted.iter().all(|&count| count > 0);
            assert!(all, "{bind_address}: {accepted:?}");
        }
    });
}

/// The errors of an accept that Go and grpc-go retry.
#[test]
fn test_is_temporary() {
    for errno in [
        libc::EINTR,
        libc::EAGAIN,
        libc::EWOULDBLOCK,
        libc::ECONNABORTED,
        libc::ECONNRESET,
        libc::EMFILE,
        libc::ENFILE,
        libc::ETIMEDOUT,
    ] {
        assert!(
            is_temporary(&io::Error::from_raw_os_error(errno)),
            "{errno}"
        );
    }
    for errno in [
        libc::EINVAL,
        libc::EBADF,
        libc::ENOBUFS,
        libc::ENOMEM,
        libc::EPROTO,
    ] {
        assert!(
            !is_temporary(&io::Error::from_raw_os_error(errno)),
            "{errno}"
        );
    }
    assert!(!is_temporary(&io::Error::other("not the system's")));
}

/// Addresses split as Go's `SplitHostPort` splits them, with Go's reasons.
#[test]
fn test_split_host_port() {
    for (address, split) in [
        ("", ("", 0)),
        (":6648", ("", 6648)),
        ("127.0.0.1:6648", ("127.0.0.1", 6648)),
        ("localhost:0", ("localhost", 0)),
        ("host:", ("host", 0)),
        ("host:06648", ("host", 6648)),
        ("[::1]:6648", ("::1", 6648)),
        ("[::]:", ("::", 0)),
        ("[fe80::1%eth0]:1", ("fe80::1%eth0", 1)),
    ] {
        assert_eq!(split_host_port(address).unwrap(), split, "{address}");
    }
    for (address, why) in [
        ("host", "address host: missing port in address"),
        ("[::1]", "address [::1]: missing port in address"),
        ("[::1]x:80", "address [::1]x:80: missing port in address"),
        (
            "[::1]:80:90",
            "address [::1]:80:90: too many colons in address",
        ),
        ("::1:80", "address ::1:80: too many colons in address"),
        ("[::1:80", "address [::1:80: missing ']' in address"),
        ("a[b:80", "address a[b:80: unexpected '[' in address"),
        ("[a[]:80", "address [a[]:80: unexpected '[' in address"),
        ("a]b:80", "address a]b:80: unexpected ']' in address"),
        ("[a]:8]0", "address [a]:8]0: unexpected ']' in address"),
        ("host:65536", "address 65536: invalid port"),
        ("host:-1", "address -1: invalid port"),
        // Go takes these two, as port 80
        ("host:+80", "address +80: invalid port"),
        ("host:http", "address http: invalid port"),
    ] {
        let error = split_host_port(address).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{address}");
        assert_eq!(error.to_string(), why, "{address}");
    }
}

/// A name binds its first IPv4 address, else its first one, as in Go.
#[test]
fn test_preferred() {
    let ip = |text: &str| text.parse::<IpAddr>().unwrap();
    assert_eq!(preferred(&[]), None);
    assert_eq!(
        preferred(&[ip("::1"), ip("127.0.0.1")]),
        Some(ip("127.0.0.1"))
    );
    assert_eq!(preferred(&[ip("::1"), ip("::2")]), Some(ip("::1")));
    let mapped = [ip("::1"), ip("::ffff:10.0.0.1"), ip("127.0.0.1")];
    assert_eq!(preferred(&mapped), Some(ip("::ffff:10.0.0.1")));
}

/// The address and the family that a listener binds, as Go decides them.
#[test]
fn test_socket_address() {
    let ip = |text: &str| Some(text.parse::<IpAddr>().unwrap());
    let address = |text: &str| text.parse::<SocketAddr>().unwrap();
    for (bound, maps_ipv4, expected) in [
        (None, true, (address("[::]:80"), true)),
        (None, false, (address("0.0.0.0:80"), false)),
        (ip("0.0.0.0"), true, (address("[::]:80"), true)),
        (ip("0.0.0.0"), false, (address("0.0.0.0:80"), false)),
        (ip("::"), true, (address("[::]:80"), true)),
        // Go binds IPv4's wildcard for IPv6's
        (ip("::"), false, (address("0.0.0.0:80"), false)),
        (ip("::ffff:0.0.0.0"), true, (address("[::]:80"), true)),
        (ip("::ffff:0.0.0.0"), false, (address("0.0.0.0:80"), false)),
        (ip("127.0.0.1"), true, (address("127.0.0.1:80"), false)),
        (ip("::1"), true, (address("[::1]:80"), false)),
        (
            ip("::ffff:127.0.0.1"),
            true,
            (address("127.0.0.1:80"), false),
        ),
    ] {
        let decided = socket_address(bound, 80, maps_ipv4);
        assert_eq!(decided, expected, "{bound:?} {maps_ipv4}");
    }
}
