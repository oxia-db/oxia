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

//! The tests of TLS. They read the server's key pair from files, on the real
//! disk, at each handshake, as Go does, which compio-sim doesn't simulate.

use std::rc::Rc;
use std::sync::Arc;

use oxia_runtime::Runtime;

use super::fixtures::*;
use crate::rpc::connection::Connection;
use crate::rpc::grpc::Code;
use crate::rpc::grpc_server::GrpcServer;
use crate::security::TlsOptions;
use crate::security::tests::{Authority, TempDir};

/// As Go's `TestConnectionDialsNameOfTLSTarget`: a target of TLS,
/// `tls://host:port`, dials the name of its host, and checks the server's
/// certificate for that name.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: key pairs read from the real disk")]
fn test_connection_dials_name_of_tls_target() {
    run(|runtime| async move {
        let dir = TempDir::new("connection-tls-target");
        let ca = Authority::new("CA");
        let fake = Fake::new();
        let server = tls_server(&runtime, &fake, server_tls(&dir, &ca, "localhost")).await;
        let client = TlsOptions {
            enabled: Some(true),
            trusted_ca_file: dir.write("ca.pem", &ca.pem),
            ..TlsOptions::default()
        };
        let tls = client.try_into_client_tls_conf().unwrap();
        let target = format!("tls://localhost:{}", server.port());
        let connection = Connection::new(&runtime, &target, tls, None, Rc::new(|_| {})).unwrap();

        invoke(&connection, UNARY).await.unwrap();
        server.close().await;
    });
}

#[test]
#[cfg_attr(compio_sim, ignore = "sim: key pairs read from the real disk")]
fn test_connection_calls_a_server_of_tls() {
    run(|runtime| async move {
        let dir = TempDir::new("connection-tls");
        let ca = Authority::new("CA");
        let fake = Fake::new();
        let server = tls_server(&runtime, &fake, server_tls(&dir, &ca, "127.0.0.1")).await;
        let client = TlsOptions {
            enabled: Some(true),
            trusted_ca_file: dir.write("ca.pem", &ca.pem),
            ..TlsOptions::default()
        };
        let connection = connect_tls(&runtime, &server, client);

        invoke(&connection, UNARY).await.unwrap();
        server.close().await;
    });
}

#[test]
#[cfg_attr(compio_sim, ignore = "sim: key pairs read from the real disk")]
fn test_connection_calls_a_server_of_tls_by_its_server_name() {
    run(|runtime| async move {
        let dir = TempDir::new("connection-tls-name");
        let ca = Authority::new("CA");
        let fake = Fake::new();
        let server = tls_server(&runtime, &fake, server_tls(&dir, &ca, "oxia.test")).await;
        let client = TlsOptions {
            enabled: Some(true),
            trusted_ca_file: dir.write("ca.pem", &ca.pem),
            server_name: "oxia.test".to_owned(),
            ..TlsOptions::default()
        };
        let connection = connect_tls(&runtime, &server, client);

        invoke(&connection, UNARY).await.unwrap();
        server.close().await;
    });
}

/// A client without TLS fails a server of TLS, as in Go's
/// `TestClientHandshakeFailByNoTlsConfig`.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: key pairs read from the real disk")]
fn test_connection_fails_a_server_of_tls_without_tls() {
    run(|runtime| async move {
        let dir = TempDir::new("connection-tls-plain");
        let ca = Authority::new("CA");
        let fake = Fake::new();
        let server = tls_server(&runtime, &fake, server_tls(&dir, &ca, "127.0.0.1")).await;
        let connection = connect(&runtime, &format!("127.0.0.1:{}", server.port()));

        let status = invoke(&connection, UNARY).await.unwrap_err();

        assert_eq!(status.code(), Code::Unavailable, "{status:?}");
        server.close().await;
    });
}

/// A target of TLS trusts the authorities of the system, which don't know a
/// private one.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: key pairs read from the real disk")]
fn test_connection_fails_an_untrusted_server_of_tls() {
    run(|runtime| async move {
        let dir = TempDir::new("connection-tls-untrusted");
        let ca = Authority::new("CA");
        let fake = Fake::new();
        let server = tls_server(&runtime, &fake, server_tls(&dir, &ca, "127.0.0.1")).await;
        let connection = connect(&runtime, &format!("tls://127.0.0.1:{}", server.port()));

        let status = invoke(&connection, UNARY).await.unwrap_err();

        assert_eq!(status.code(), Code::Unavailable, "{status:?}");
        server.close().await;
    });
}

/// As Go's `TestClientHandshakeWithInsecure`.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: key pairs read from the real disk")]
fn test_connection_skips_the_verification_when_insecure() {
    run(|runtime| async move {
        let dir = TempDir::new("connection-tls-insecure");
        let fake = Fake::new();
        let server = tls_server(&runtime, &fake, dir.key_pair("server")).await;
        let client = TlsOptions {
            enabled: Some(true),
            insecure_skip_verify: true,
            ..TlsOptions::default()
        };
        let connection = connect_tls(&runtime, &server, client);

        invoke(&connection, UNARY).await.unwrap();
        server.close().await;
    });
}

/// A server of TLS that doesn't choose HTTP/2 with ALPN fails, as grpc-go
/// fails it.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: key pairs read from the real disk")]
fn test_connection_fails_a_server_of_tls_without_alpn() {
    run(|runtime| async move {
        let dir = TempDir::new("connection-tls-alpn");
        let tls = dir.key_pair("server").try_into_server_tls_conf();
        let mut config = (*tls.unwrap().unwrap()).clone();
        config.alpn_protocols.clear();
        let acceptor = compio_tls::TlsAcceptor::from(Arc::new(config));
        let listener = compio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let accepting = runtime.spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            acceptor.accept(stream).await
        });
        let client = TlsOptions {
            enabled: Some(true),
            insecure_skip_verify: true,
            ..TlsOptions::default()
        };
        let tls = client.try_into_client_tls_conf().unwrap();
        let target = format!("127.0.0.1:{port}");
        let connection = Connection::new(&runtime, &target, tls, None, Rc::new(|_| {})).unwrap();

        let status = invoke(&connection, UNARY).await.unwrap_err();

        assert_eq!(status.code(), Code::Unavailable, "{status:?}");
        drop(accepting.await);
    });
}

/// A server that requires the certificate of its clients refuses a client
/// without one, as in Go's `TestClientHandshakeByAuthFail`, and takes one
/// that its authority issued.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: key pairs read from the real disk")]
fn test_connection_presents_its_certificate_to_a_server_of_mutual_tls() {
    run(|runtime| async move {
        let dir = TempDir::new("connection-mtls");
        let ca = Authority::new("CA");
        let ca_file = dir.write("ca.pem", &ca.pem);
        let fake = Fake::new();
        let server_options = TlsOptions {
            trusted_ca_file: ca_file.clone(),
            client_auth: true,
            ..server_tls(&dir, &ca, "127.0.0.1")
        };
        let server = tls_server(&runtime, &fake, server_options).await;
        let anonymous = TlsOptions {
            enabled: Some(true),
            trusted_ca_file: ca_file.clone(),
            ..TlsOptions::default()
        };
        let (cert, key) = ca.issue("client", &["client"]);
        let client = TlsOptions {
            cert_file: dir.write("client-cert.pem", &cert),
            key_file: dir.write("client-key.pem", &key),
            ..anonymous.clone()
        };

        let connection = connect_tls(&runtime, &server, anonymous);
        assert!(invoke(&connection, UNARY).await.is_err(), "no certificate");

        let connection = connect_tls(&runtime, &server, client);
        invoke(&connection, UNARY).await.unwrap();
        server.close().await;
    });
}

/// A server name that TLS refuses fails the calls as grpc-go's handshake
/// does.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: key pairs read from the real disk")]
fn test_connection_fails_calls_with_a_server_name_that_tls_refuses() {
    run(|runtime| async move {
        let dir = TempDir::new("connection-tls-bad-name");
        let ca = Authority::new("CA");
        let fake = Fake::new();
        let server = tls_server(&runtime, &fake, server_tls(&dir, &ca, "oxia.test")).await;
        let client = TlsOptions {
            enabled: Some(true),
            trusted_ca_file: dir.write("ca.pem", &ca.pem),
            server_name: "oxia test".to_owned(),
            ..TlsOptions::default()
        };
        let connection = connect_tls(&runtime, &server, client);

        let failed = invoke(&connection, UNARY).await.unwrap_err();

        assert_eq!(failed.code(), Code::Unavailable, "{failed:?}");
        let expected = "transport: authentication handshake failed: ";
        assert!(failed.message().contains(expected), "{failed:?}");
        assert!(failed.message().contains("oxia test"), "{failed:?}");
        server.close().await;
    });
}

/// The options of a server's TLS, with a certificate of `ca` for `name`.
fn server_tls(dir: &TempDir, ca: &Authority, name: &str) -> TlsOptions {
    let (cert, key) = ca.issue("server", &[name]);
    TlsOptions {
        cert_file: dir.write("server-cert.pem", &cert),
        key_file: dir.write("server-key.pem", &key),
        ..TlsOptions::default()
    }
}

/// Starts a server of `fake` on a port of 127.0.0.1, with the TLS of
/// `options`.
async fn tls_server(runtime: &Runtime, fake: &Rc<Fake>, options: TlsOptions) -> GrpcServer {
    let tls = options.try_into_server_tls_conf().unwrap();
    let started = GrpcServer::start(runtime, "test", "127.0.0.1:0", Rc::clone(fake), tls, None);
    started.await.unwrap()
}

/// A connection to `server` with the TLS of `options`.
fn connect_tls(runtime: &Runtime, server: &GrpcServer, options: TlsOptions) -> Rc<Connection> {
    let tls = options.try_into_client_tls_conf().unwrap();
    let target = format!("127.0.0.1:{}", server.port());
    Connection::new(runtime, &target, tls, None, Rc::new(|_| {})).unwrap()
}
