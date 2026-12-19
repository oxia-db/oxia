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

use std::io;
use std::net::{IpAddr, SocketAddr, TcpListener as StdListener};
use std::num::NonZeroUsize;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use socket2::{Domain, SockRef, Socket, Type};

use super::*;

/// The servers of the cores get a socket each, which listens on one port: the
/// one that the system picks for port 0, on the wildcard too, where each takes
/// IPv4's clients. The port is taken for another socket.
#[test]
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

/// The delays of grpc-go after the accepts that fail: from 5 ms, twice as
/// long each time, up to a second, and none after an error that isn't
/// temporary.
#[test]
fn test_backoff_after() {
    let mut backoff = Backoff::default();
    let emfile = io::Error::from_raw_os_error(libc::EMFILE);
    let delays: Vec<u128> = (0..10)
        .map(|_| backoff.after(&emfile).unwrap().as_millis())
        .collect();
    assert_eq!(delays, [5, 10, 20, 40, 80, 160, 320, 640, 1000, 1000]);
    backoff.reset();
    assert_eq!(backoff.after(&emfile), Some(FIRST_DELAY));
    let einval = io::Error::from_raw_os_error(libc::EINVAL);
    assert_eq!(backoff.after(&einval), None);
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

/// Runs `future` on a runtime of compio's, alone among the tests that bind
/// ports: in Go's order, which runs a package's tests one at a time, so that a
/// port that a test frees stays free until it checks it.
fn run<F: Future>(future: F) -> F::Output {
    let _ports = PORTS.lock().unwrap_or_else(PoisonError::into_inner);
    compio::runtime::Runtime::new().unwrap().block_on(future)
}

/// Held by each test that binds ports, while it runs.
static PORTS: Mutex<()> = Mutex::new(());

/// The number of servers, or of cores, `n`.
fn cores(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).unwrap()
}

/// The port that `socket` listens on.
fn port_of(socket: &StdListener) -> u16 {
    socket.local_addr().unwrap().port()
}

/// The clients that [`accepted`] connects.
const CLIENTS: usize = 64;

/// How many of [`CLIENTS`] clients, each of which connects to `port` of
/// 127.0.0.1, each of `sockets` accepts, once all are accepted. Each socket
/// listens.
fn accepted(sockets: &[StdListener], port: u16) -> Vec<usize> {
    let connect = |_| std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
    let _clients: Vec<_> = (0..CLIENTS).map(connect).collect();
    let mut accepted = vec![0; sockets.len()];
    for _ in 0..10_000 {
        for (socket, count) in sockets.iter().zip(&mut accepted) {
            socket.set_nonblocking(true).unwrap();
            let error = loop {
                match socket.accept() {
                    Ok(_) => *count += 1,
                    Err(error) => break error,
                }
            };
            assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
        }
        if accepted.iter().sum::<usize>() == CLIENTS {
            return accepted;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    panic!("{accepted:?} of {CLIENTS} connections accepted after 10 s");
}
