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

use std::net::TcpListener;

use oxia_rt::spawn;

use super::*;

/// The address of a bind, as Go's `net.Listen` takes it.
#[compio::test]
async fn test_resolve_bind_address() {
    let any = if maps_ipv4() { "[::]:0" } else { "0.0.0.0:0" };
    for (bind_address, expected) in [
        ("127.0.0.1:0", "127.0.0.1:0"),
        ("localhost:0", "127.0.0.1:0"),
        ("[::1]:", "[::1]:0"),
        (":0", any),
        ("0.0.0.0:0", any),
        ("[::]:0", any),
        ("", any),
    ] {
        let address = resolve_bind_address(bind_address).await.unwrap();
        assert_eq!(address.to_string(), expected, "{bind_address:?}");
    }
    for (bind_address, why) in [
        ("127.0.0.1", "missing port in address"),
        ("::1:0", "too many colons in address"),
        ("127.0.0.1:x", "invalid port"),
    ] {
        let error = resolve_bind_address(bind_address).await.unwrap_err();
        assert!(error.to_string().ends_with(why), "{error}");
    }
}

/// A port that is taken fails, as in Go: the sockets of the slots would share
/// it.
#[compio::test]
async fn test_resolve_bind_address_returns_listen_error() {
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = taken.local_addr().unwrap().to_string();
    let error = resolve_bind_address(&address).await.unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::AddrInUse, "{error}");

    // It leaves the port free. Another socket of the machine may take one in
    // between, but not ten in a row
    let mut left_free = false;
    for _ in 0..10 {
        let free = TcpListener::bind("127.0.0.1:0").unwrap().local_addr();
        let address = free.unwrap().to_string();
        left_free |= resolve_bind_address(&address).await.is_ok()
            && resolve_bind_address(&address).await.is_ok();
    }
    assert!(left_free);
}

/// A port that comes free soon is waited for, as that of a server that was killed and starts again at
/// once.
#[compio::test]
async fn test_resolve_bind_address_waits_for_a_port_that_comes_free() {
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = taken.local_addr().unwrap();
    let freed = spawn(async move {
        sleep(Duration::from_millis(50)).await;
        drop(taken);
    });
    let resolved = resolve_bind_address(&address.to_string()).await;
    assert_eq!(resolved.unwrap(), address);
    freed.await.unwrap();
}
