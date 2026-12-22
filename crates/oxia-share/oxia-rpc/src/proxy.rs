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

//! The proxy that a client connects through, as grpc-go chooses it.

use std::ffi::OsString;
use std::net::IpAddr;

use grpc_compio::client::Endpoint;

/// `endpoint`, which goes through a proxy only where grpc-go's connections do.
/// On its own, grpc-compio takes the proxy of `http_proxy` too, and for a
/// local host; it applies `no_proxy` as Go does.
pub(super) fn connect_as_go(mut endpoint: Endpoint) -> Endpoint {
    let host = endpoint.uri().host().unwrap_or_default();
    if !can_use_proxy(host, |name| std::env::var_os(name)) {
        endpoint = endpoint.proxy(None);
    }
    endpoint
}

/// Whether Go's `httpproxy` can choose a proxy for a gRPC connection to
/// `host`: only `https_proxy` or `HTTPS_PROXY` name it, whether the connection
/// has TLS or not, and `localhost` and the loopback addresses are never behind
/// one. `var` reads a variable of the environment, which counts only with a
/// value, as in Go.
fn can_use_proxy(host: &str, var: impl Fn(&str) -> Option<OsString>) -> bool {
    let address = host.trim_start_matches('[').trim_end_matches(']');
    let is_local = host == "localhost"
        || address
            .parse::<IpAddr>()
            .is_ok_and(|address| address.to_canonical().is_loopback());
    !is_local
        && ["https_proxy", "HTTPS_PROXY"]
            .into_iter()
            .any(|name| var(name).is_some_and(|value| !value.is_empty()))
}

#[cfg(test)]
#[path = "test/proxy.rs"]
mod tests;
