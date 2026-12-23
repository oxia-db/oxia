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
use std::time::Duration;

use bytes::Bytes;
use compio_tls::rustls::pki_types::PrivateKeyDer;
use grpc_compio::server::{Call, RequestSettings, Service};
use grpc_compio::{Code, Status};
use http::{HeaderMap, HeaderValue};
use oxia_auth::{AuthError, Authenticated, METADATA_AUTHORIZATION_KEY, TOKEN_PREFIX};
use oxia_metrics::gather;
use oxia_tls::TlsOptions;

use super::*;
use crate::client::{Client, build_endpoint};
use crate::headers::MAX_GRPC_FRAME_SIZE;
use crate::test_server::TestServer;

const ECHO: &str = "/io.oxia.proto.v1.OxiaClient/KeepAlive";

struct Echo;

impl Service for Echo {
    async fn call(&self, mut call: Call) -> Status {
        call.requests
            .set_max_decoding_message_size(MAX_GRPC_FRAME_SIZE);
        let message = match call.requests.single().await {
            Ok(message) => message,
            Err(status) => return status,
        };
        match call.responses.send_message(message).await {
            Ok(()) => Status::ok(""),
            Err(status) => status,
        }
    }

    fn request_settings(&self) -> RequestSettings {
        RequestSettings::new().max_decoding_message_size(MAX_GRPC_FRAME_SIZE)
    }
}

/// A provider that takes the token `good` alone.
struct TokenProvider;

impl AuthenticationProvider for TokenProvider {
    fn authenticate<'a>(&'a self, _: &'a Runtime, token: &'a str) -> Authenticated<'a> {
        Box::pin(async move {
            match token {
                "good" => Ok("user".to_owned()),
                _ => Err(AuthError::Unauthenticated("bad token".to_owned())),
            }
        })
    }
}

fn run<F: Future<Output = ()>>(test: impl FnOnce(Runtime) -> F) {
    Runtime::block_on_compio(test).unwrap();
}

fn client(server: &TestServer) -> Client {
    let endpoint = build_endpoint(&format!("127.0.0.1:{}", server.port()), None).unwrap();
    Client::new(endpoint.connect_lazy())
}

/// A message longer than the windows of HTTP/2, and than the 4 MiB that gRPC
/// takes by default.
#[test]
fn test_build_server_takes_large_messages() {
    run(|runtime| async move {
        let server = TestServer::start(&runtime, Rc::new(Echo)).await;
        let message: Bytes = (0..6 << 20).map(|i: u32| i as u8).collect();
        let client = client(&server);
        let answered = client.invoke(ECHO, message.clone(), HeaderMap::new(), None);
        assert_eq!(answered.await.unwrap(), message);
        server.close().await;
    });
}

#[test]
fn test_build_server_checks_the_token() {
    run(|runtime| async move {
        let provider: Rc<dyn AuthenticationProvider> = Rc::new(TokenProvider);
        let echo = Rc::new(Echo);
        let server =
            TestServer::start_with(&runtime, "127.0.0.1:0", echo, None, Some(provider)).await;
        let client = client(&server);
        for (token, refused) in [
            (Some("good"), None),
            (Some("bad"), Some("bad token")),
            (None, Some("unauthenticated: empty token")),
        ] {
            let mut headers = HeaderMap::new();
            if let Some(token) = token {
                let token = HeaderValue::try_from(format!("{TOKEN_PREFIX}{token}")).unwrap();
                headers.insert(METADATA_AUTHORIZATION_KEY, token);
            }
            let answered = client.invoke(ECHO, Bytes::from("a"), headers, None).await;
            let error = answered.err().map(|status| {
                assert_eq!(status.code(), Code::Unauthenticated);
                status.message().to_owned()
            });
            assert_eq!(error.as_deref(), refused);
        }
        server.close().await;
    });
}

#[test]
fn test_build_server_serves_calls_over_tls() {
    run(|runtime| async move {
        let key = rcgen::KeyPair::generate().unwrap();
        let params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
        let certificate = params.self_signed(&key).unwrap();
        let key = PrivateKeyDer::Pkcs8(key.serialize_der().into());
        // ring's provider, as `TlsOptions` takes
        #[allow(deprecated)]
        let provider = Arc::new(compio_tls::rustls::crypto::ring::default_provider());
        let mut config = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![certificate.der().clone()], key)
            .unwrap();
        config.alpn_protocols = vec![b"h2".to_vec()];
        let tls = Some(Arc::new(config));
        let server =
            TestServer::start_with(&runtime, "127.0.0.1:0", Rc::new(Echo), tls, None).await;
        let options = TlsOptions {
            enabled: Some(true),
            insecure_skip_verify: true,
            ..TlsOptions::default()
        };
        let target = format!("127.0.0.1:{}", server.port());
        let endpoint = build_endpoint(&target, options.try_into_client_tls_conf().unwrap());
        let client = Client::new(endpoint.unwrap().connect_lazy());
        let answered = client.invoke(ECHO, Bytes::from("a"), HeaderMap::new(), None);
        assert_eq!(answered.await.unwrap(), "a");
        server.close().await;
    });
}

/// Answers the calls of `test_calls_are_counted`, by their method.
struct Counted;

impl Service for Counted {
    async fn call(&self, mut call: Call) -> Status {
        let method = call.path().rsplit_once('/').unwrap().1.to_owned();
        let served = async {
            while let Some(message) = call.requests.message().await? {
                match &*method {
                    "Write" => return Err(Status::invalid_argument("refused")),
                    "RangeScan" => {
                        for _ in 0..3 {
                            call.responses.send_message(message.clone()).await?;
                        }
                    }
                    _ => call.responses.send_message(message).await?,
                }
            }
            Ok(())
        };
        served.await.err().unwrap_or_else(|| Status::ok(""))
    }
}

/// Both sides count the calls of Oxia's methods, under Go's names.
#[test]
fn test_calls_are_counted() {
    const CLIENT: &str = "/io.oxia.proto.v1.OxiaClient";
    run(|runtime| async move {
        let server = TestServer::start(&runtime, Rc::new(Counted)).await;
        let client = client(&server);
        // The last is none of Oxia's
        for (path, messages, code) in [
            (format!("{CLIENT}/CloseSession"), 1, Code::Ok),
            (format!("{CLIENT}/RangeScan"), 1, Code::Ok),
            (format!("{CLIENT}/WriteStream"), 2, Code::Ok),
            (format!("{CLIENT}/Write"), 1, Code::InvalidArgument),
            ("/test/Other".to_owned(), 1, Code::Ok),
        ] {
            let stream = client.open(&path, HeaderMap::new(), None).await.unwrap();
            for _ in 0..messages {
                stream.send_message(Bytes::from("a")).await.unwrap();
            }
            stream.close_send();
            let ended = loop {
                match stream.message().await {
                    Ok(Some(_)) => {}
                    Ok(None) => break Code::Ok,
                    Err(status) => break status.code(),
                }
            };
            assert_eq!(ended, code, "{path}");
        }

        let replicate = "/replication.OxiaLogReplication/Replicate";
        let stream = client.open(replicate, HeaderMap::new(), None).await;
        let stream = stream.unwrap();
        stream.send_message(Bytes::from("a")).await.unwrap();
        stream.message().await.unwrap().unwrap();
        drop(stream);
        let ended = || count("server_handled", "Replicate", "bidi_stream", "Canceled") == 1;
        while !ended() {
            runtime.sleep(Duration::from_millis(10)).await;
        }
        server.close().await;
    });
    for (method, call_type, code, [requests, responses]) in [
        ("CloseSession", "unary", "OK", [1, 1]),
        ("RangeScan", "server_stream", "OK", [1, 3]),
        ("WriteStream", "bidi_stream", "OK", [2, 2]),
        ("Write", "unary", "InvalidArgument", [1, 0]),
        ("Replicate", "bidi_stream", "Canceled", [1, 1]),
    ] {
        for (counter, expected) in [
            ("server_started", 1),
            ("server_msg_received", requests),
            ("server_msg_sent", responses),
            ("client_started", 1),
            ("client_msg_sent", requests),
            ("client_msg_received", responses),
        ] {
            let counted = count(counter, method, call_type, "");
            assert_eq!(counted, expected, "{method} {counter}");
        }
        for side in ["server_handled", "client_handled"] {
            assert_eq!(count(side, method, call_type, code), 1, "{method} {side}");
        }
    }
    assert!(!gather().contains("grpc_method=\"Other\""));
}

/// The value of a counter of the calls to `method`, 0 without one.
fn count(counter: &str, method: &str, call_type: &str, code: &str) -> u64 {
    let name = format!("grpc_{counter}_total{{");
    let method = format!("grpc_method=\"{method}\"");
    let call_type = format!("grpc_type=\"{call_type}\"");
    let code = match code {
        "" => String::new(),
        code => format!("grpc_code=\"{code}\""),
    };
    let text = gather();
    let line = text.lines().find(|line| {
        line.starts_with(&name)
            && [&method, &call_type, &code]
                .iter()
                .all(|label| line.contains(*label))
    });
    line.map_or(0, |line| line.rsplit_once(' ').unwrap().1.parse().unwrap())
}

/// The address of a bind, as Go's `net.Listen` takes it.
#[test]
fn test_resolve() {
    run(|_| async {
        for (bind_address, expected) in [
            ("127.0.0.1:0", "127.0.0.1:0"),
            ("localhost:0", "127.0.0.1:0"),
            ("[::1]:", "[::1]:0"),
            (":0", "[::]:0"),
            ("", "[::]:0"),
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
    });
}

/// A port that is taken fails, as in Go: the sockets of the slots would share
/// it.
#[test]
fn test_resolve_returns_listen_error() {
    run(|runtime| async move {
        let taken = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = taken.local_addr().unwrap().to_string();
        let error = resolve("public gRPC", &address).await.unwrap_err();
        let expected = format!("failed to start the public gRPC server on {address}: ");
        assert!(error.to_string().starts_with(&expected), "{error}");

        drop(taken);
        for _ in 0..2 {
            resolve("public gRPC", &address).await.unwrap();
        }
        runtime.sleep(Duration::ZERO).await;
    });
}
