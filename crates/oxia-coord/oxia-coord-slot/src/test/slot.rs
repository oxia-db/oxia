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

use std::io::{ErrorKind, Read, Write};
use std::net::TcpStream;
use std::time::Duration;

use oxia_auth::{AuthOptions, PROVIDER_OIDC};
use oxia_coord_config::CoordinatorConfig;
use oxia_coord_ctl::rpc::tests::FakeDataServers;
use oxia_coord_metadata::MemoryProvider;
use oxia_error::Code;
use oxia_tls::tests::TempDir;

use super::*;
use crate::tests::fixtures::{Fixture, boot, check_health, connect, serve};

/// The public key of RFC 8410, for an issuer of tokens that signs none.
const TOKEN_KEY: &str = "-----BEGIN PUBLIC KEY-----\n\
    MCowBQYDK2VwAyEAGb9ECWmEzf6FQbrBZ9w7lshQhqowtrbLDFw4rXAxZuE=\n\
    -----END PUBLIC KEY-----\n";

/// The slot follows the file of its configuration until it closes, which waits for the end of that.
#[compio::test]
async fn test_coordinator_slot_with_a_file() {
    let fixture = Fixture::new();
    let dir = TempDir::new("coordinator-slot-file");
    let path = dir.write("coordinator.yaml", "observability: {}\n");
    let config = CoordinatorConfig::read(path.as_ref(), fixture.config()).unwrap();
    let store = fixture.store.clone();
    let slot = CoordinatorSlot::try_new(
        &CancellationToken::new(),
        config.config().clone(),
        config.file().cloned(),
        &move |_, config: &MetadataConfig| Ok(MemoryProvider::new(&store, &config.name)),
        |_| FakeDataServers::default(),
    );
    let slot = slot.unwrap();
    assert_eq!(format!("{slot:?}"), "CoordinatorSlot { .. }");
    let closed = oxia_rt::timeout(Duration::from_secs(30), slot.tasks.close()).await;
    closed.expect("the slot doesn't close");
}

/// Both ports take TLS only, and a call with a token only.
#[compio::test]
async fn test_the_ports_have_their_tls_and_authentication() {
    let fixture = Fixture::new();
    let dir = TempDir::new("coordinator-slot-ports");
    let key_file = dir.write("token-key.pem", TOKEN_KEY);
    let mut config = fixture.config();
    let ports = [
        ("public", &mut config.server.public),
        ("internal", &mut config.server.internal),
    ];
    let without_tls = ports.map(|(name, port)| {
        let client = connect(port);
        port.tls = dir.key_pair(name);
        port.auth = AuthOptions {
            provider: PROVIDER_OIDC.to_owned(),
            provider_params: format!(
                r#"{{"issuers": {{"https://issuer.example.com": {{"allowedAudiences": "oxia", "staticKeyFile": {key_file:?}}}}}}}"#
            ),
            ..AuthOptions::default()
        };
        client
    });
    let store = fixture.store.clone();
    let coordinator = boot(config, |ctx, config| {
        serve(
            ctx,
            config,
            move |_, config| Ok(MemoryProvider::new(&store, &config.name)),
            |_| FakeDataServers::default(),
        )
    })
    .await;

    for client in [&coordinator.public, &coordinator.internal] {
        let refused = check_health(client, "").await.unwrap_err();
        assert_eq!(refused.code(), Code::Unauthenticated);
    }
    for client in &without_tls {
        let refused = check_health(client, "").await.unwrap_err();
        assert_eq!(refused.code(), Code::Unavailable);
    }
    coordinator.close().await.unwrap();
}

/// Both ports keep a client whose TLS handshake is slow, for longer than the 10 s that grpc-compio gives
/// it by default.
#[compio::test]
async fn test_the_ports_wait_for_a_slow_tls_handshake() {
    let fixture = Fixture::new();
    let dir = TempDir::new("coordinator-slot-handshake");
    let mut config = fixture.config();
    config.server.public.tls = dir.key_pair("public");
    config.server.internal.tls = dir.key_pair("internal");
    let ports = [&config.server.public, &config.server.internal];
    let addresses = ports.map(|port| port.bind_address.clone());
    let store = fixture.store.clone();
    let coordinator = boot(config, |ctx, config| {
        serve(
            ctx,
            config,
            move |_, config| Ok(MemoryProvider::new(&store, &config.name)),
            |_| FakeDataServers::default(),
        )
    })
    .await;

    let clients = addresses.map(|address| {
        let mut client = TcpStream::connect(address).unwrap();
        client.write_all(b"\x16\x03\x01").unwrap();
        client.set_nonblocking(true).unwrap();
        client
    });
    oxia_rt::sleep(Duration::from_secs(11)).await;
    for mut client in clients {
        let read = client.read(&mut [0]).map_err(|error| error.kind());
        assert_eq!(read, Err(ErrorKind::WouldBlock));
    }
    coordinator.close().await.unwrap();
}

/// An authentication that can't be configured fails the start, whichever port has it.
#[compio::test]
async fn test_a_port_with_an_unknown_authentication_fails_the_start() {
    let fixture = Fixture::new();
    let ports: [fn(&mut Config) -> &mut AuthOptions; 2] = [
        |config| &mut config.server.public.auth,
        |config| &mut config.server.internal.auth,
    ];
    for authentication in ports {
        let mut config = fixture.config();
        authentication(&mut config).provider = "ldap".to_owned();
        let store = fixture.store.clone();
        let failed = serve(
            CancellationToken::new(),
            config,
            move |_, config| Ok(MemoryProvider::new(&store, &config.name)),
            |_| FakeDataServers::default(),
        );
        let error = failed.await.unwrap_err().to_string();
        assert!(
            error.contains("not implemented: authentication provider"),
            "{error}"
        );
    }
}
