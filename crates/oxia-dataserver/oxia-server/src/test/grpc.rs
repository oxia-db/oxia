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

use oxia_rt::Runtime;

use super::*;

/// The address of a bind, as Go's `net.Listen` takes it.
#[test]
fn test_resolve() {
    let any = if maps_ipv4() { "[::]:0" } else { "0.0.0.0:0" };
    Runtime::block_on_compio(|_| async {
        for (bind_address, expected) in [
            ("127.0.0.1:0", "127.0.0.1:0"),
            ("localhost:0", "127.0.0.1:0"),
            ("[::1]:", "[::1]:0"),
            (":0", any),
            ("0.0.0.0:0", any),
            ("[::]:0", any),
            ("", any),
        ] {
            let address = resolve("public gRPC", bind_address).await.unwrap();
            assert_eq!(address.to_string(), expected, "{bind_address:?}");
        }
        for (bind_address, why) in [
            ("127.0.0.1", "missing port in address"),
            ("::1:0", "too many colons in address"),
            ("127.0.0.1:x", "invalid port"),
        ] {
            let error = resolve("public gRPC", bind_address).await.unwrap_err();
            assert!(error.to_string().ends_with(why), "{error}");
        }
    })
    .unwrap();
}

/// A port that is taken fails, as in Go: the sockets of the slots would share
/// it.
#[test]
fn test_resolve_returns_listen_error() {
    Runtime::block_on_compio(|_| async {
        let taken = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = taken.local_addr().unwrap().to_string();
        let error = resolve("public gRPC", &address).await.unwrap_err();
        let expected = format!("failed to start the public gRPC server on {address}: ");
        assert!(error.to_string().starts_with(&expected), "{error}");

        // It leaves the port free. Another socket of the machine may take one in
        // between, but not ten in a row
        let mut left_free = false;
        for _ in 0..10 {
            let free = TcpListener::bind("127.0.0.1:0").unwrap().local_addr();
            let address = free.unwrap().to_string();
            left_free |= resolve("public gRPC", &address).await.is_ok()
                && resolve("public gRPC", &address).await.is_ok();
        }
        assert!(left_free);
    })
    .unwrap();
}
