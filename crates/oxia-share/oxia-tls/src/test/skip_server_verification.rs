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

use std::sync::Arc;

use compio_tls::rustls;

use crate::TlsOptions;
use crate::tests::TempDir;
use crate::tls_options::{VERSION_TLS12, VERSION_TLS13};

/// A client that skips the verification of the server still checks the
/// signatures of the handshake, of TLS 1.2 as of TLS 1.3.
#[test]
fn test_skip_server_verification_checks_the_signatures() {
    let dir = TempDir::new("skip-verification");
    for version in [VERSION_TLS12, VERSION_TLS13] {
        let server = TlsOptions {
            max_version: version,
            ..dir.key_pair("server")
        };
        let server = server.try_into_server_tls_conf().unwrap().unwrap();
        let client = TlsOptions {
            enabled: Some(true),
            insecure_skip_verify: true,
            max_version: version,
            ..TlsOptions::default()
        };
        let client = client.try_into_client_tls_conf().unwrap().unwrap();
        let mut config = (*client.config).clone();
        config.alpn_protocols.clear();
        let name = rustls::pki_types::ServerName::try_from("server").unwrap();
        let mut client = rustls::ClientConnection::new(Arc::new(config), name).unwrap();
        let mut server = rustls::ServerConnection::new(server).unwrap();
        while client.is_handshaking() || server.is_handshaking() {
            let mut bytes = Vec::new();
            client.write_tls(&mut bytes).unwrap();
            server.read_tls(&mut &bytes[..]).unwrap();
            server.process_new_packets().unwrap();
            let mut bytes = Vec::new();
            server.write_tls(&mut bytes).unwrap();
            client.read_tls(&mut &bytes[..]).unwrap();
            client.process_new_packets().unwrap();
        }
        let negotiated = client.protocol_version().map(u16::from);
        assert_eq!(negotiated, Some(version));
    }
}
