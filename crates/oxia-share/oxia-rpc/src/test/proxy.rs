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

use std::ffi::OsString;

use grpc_compio::client::Endpoint;

use super::{can_use_proxy, connect_as_go};
use crate::connection::tests::ports;

#[test]
fn test_can_use_proxy_as_go() {
    for (host, set, expected) in [
        ("oxia-0.oxia-svc", &["HTTPS_PROXY"][..], true),
        ("oxia-0.oxia-svc", &["https_proxy"], true),
        ("10.0.0.1", &["HTTPS_PROXY"], true),
        ("[2001:db8::1]", &["HTTPS_PROXY"], true),
        // Go compares the host as it is
        ("LOCALHOST", &["HTTPS_PROXY"], true),
        // Nothing names a proxy for gRPC
        ("oxia-0.oxia-svc", &[], false),
        (
            "oxia-0.oxia-svc",
            &["http_proxy", "HTTP_PROXY", "grpc_proxy", "ALL_PROXY"],
            false,
        ),
        // Local hosts
        ("localhost", &["HTTPS_PROXY"], false),
        ("127.0.0.1", &["HTTPS_PROXY"], false),
        ("127.1.2.3", &["HTTPS_PROXY"], false),
        ("[::1]", &["HTTPS_PROXY"], false),
        ("[::ffff:127.0.0.1]", &["HTTPS_PROXY"], false),
    ] {
        let found = can_use_proxy(host, |name| {
            set.contains(&name)
                .then(|| OsString::from("http://proxy.example:3128"))
        });
        assert_eq!(found, expected, "{host} with {set:?}");
    }
    // Go takes a variable without a value for one that isn't set
    let empty = |name: &str| (name == "HTTPS_PROXY").then(OsString::new);
    assert!(!can_use_proxy("oxia-0.oxia-svc", empty));
}

/// With `HTTPS_PROXY` set, an endpoint of a remote host keeps the proxy of
/// the environment, and one of a local host connects directly. The test runs
/// in a process of its own, with the proxy in its environment.
#[test]
fn test_connect_as_go_turns_the_proxy_off_where_go_does() {
    const CHILD: &str = "OXIA_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        let proxy = |uri: &'static str| {
            let endpoint = connect_as_go(Endpoint::from_static(uri));
            format!("{endpoint:?}")
        };

        assert!(proxy("http://oxia-0.oxia-svc:6648").contains("proxy: Env"));
        assert!(proxy("http://127.0.0.1:6648").contains("proxy: Off"));
        return;
    }
    let (_, module) = module_path!().split_once("::").unwrap();
    let name = format!("{module}::test_connect_as_go_turns_the_proxy_off_where_go_does");
    let _ports = ports();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([name.as_str(), "--exact"])
        .env(CHILD, "1")
        .env("HTTPS_PROXY", "http://proxy.example:3128")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}{stderr}");
    assert!(stdout.contains("1 passed"), "{stdout}{stderr}");
}
