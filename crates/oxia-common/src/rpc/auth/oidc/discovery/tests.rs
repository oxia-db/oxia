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

use std::collections::HashMap;
use std::rc::Rc;

use compio::io::{AsyncRead, AsyncWriteExt};
use compio::net::TcpListener;
use oxia_runtime::JoinHandle;
use serde_json::json;

use super::*;
use crate::rpc::auth::tests::{HOUR, RSA_1, RSA_2, SigningKey, unix};

#[test]
fn test_remote_key_set_verify() {
    run(|runtime| async move {
        let key = SigningKey::new(RSA_1);
        let server = Server::start(&runtime).await;
        let unknown = json!({"kty": "RSA", "alg": "HS256", "n": "AQAB", "e": "AQAB"});
        let keys = json!({"keys": [unknown, {"kty": "RSA"}, key.jwk("key")]});
        server.route("/keys", ok(&keys.to_string()));
        let key_set = provider(&server).key_set(&["audience".to_owned()]);

        let token = key.sign(&claims(&server.url));
        key_set.verify(&runtime, &token).await.unwrap();
        server.route("/keys", not_found());
        key_set.verify(&runtime, &token).await.unwrap();

        let error = key_set
            .verify(&runtime, &SigningKey::new(RSA_2).sign(&claims(&server.url)))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("get keys failed"), "{error}");
        let mut other = claims(&server.url);
        other["aud"] = json!("other");
        let error = key_set
            .verify(&runtime, &key.sign(&other))
            .await
            .unwrap_err();
        assert!(error.is_unauthenticated(), "{error}");
    });
}

#[test]
fn test_remote_key_set_verify_errors() {
    run(|runtime| async move {
        let key = SigningKey::new(RSA_1);
        let server = Server::start(&runtime).await;
        let key_set = provider(&server).key_set(&["audience".to_owned()]);
        let token = key.sign(&claims(&server.url));
        let cases = [
            (
                not_found(),
                "fetching keys oidc: get keys failed: 404 Not Found 404 page not found",
            ),
            (
                ok("keys"),
                "fetching keys oidc: failed to decode keys: expected value",
            ),
            (ok(r#"{"keys": []}"#), NO_KEY),
        ];
        for (response, expected) in cases {
            server.route("/keys", response);
            let error = key_set.verify(&runtime, &token).await.unwrap_err();
            assert!(error.to_string().contains(expected), "{error}");
        }
    });
}

#[test]
fn test_provider_new() {
    run(|runtime| async move {
        let server = Server::start(&runtime).await;
        let discovery = json!({
            "issuer": server.url,
            "jwks_uri": format!("{}/keys", server.url),
            "id_token_signing_alg_values_supported": ["PS256", "HS256"],
        });
        server.route(
            "/.well-known/openid-configuration",
            ok(&discovery.to_string()),
        );
        let provider = Provider::new(&runtime, &server.url).await.unwrap();
        assert_eq!(provider.jwks_url, format!("{}/keys", server.url));
    });
}

#[test]
fn test_provider_new_errors() {
    run(|runtime| async move {
        let server = Server::start(&runtime).await;
        let discovery = "/.well-known/openid-configuration";
        let cases = [
            (
                ok("{"),
                "oidc: failed to decode provider discovery object: EOF while parsing",
            ),
            (
                ok(&json!({"issuer": "https://other.example.com"}).to_string()),
                "did not match the issuer URL returned by provider (\"https://other.example.com\")",
            ),
            (not_found(), "404 Not Found: 404 page not found"),
        ];
        for (response, expected) in cases {
            server.route(discovery, response);
            let error = Provider::new(&runtime, &server.url).await.unwrap_err();
            assert!(error.contains(expected), "{error}");
        }
    });
}

/// A fetch follows the redirects, as Go's HTTP client, up to ten of them.
#[test]
fn test_get_follows_redirects() {
    run(|runtime| async move {
        let server = Server::start(&runtime).await;
        server.route("/a", redirect(&format!("{}/b", server.url)));
        server.route("/b", redirect("/c"));
        server.route("/c", ok("c"));
        let response = get(&runtime, &format!("{}/a", server.url), false)
            .await
            .unwrap();
        assert_eq!(response.body().as_ref(), b"c");

        server.route(
            "/d",
            "HTTP/1.1 302 Found\r\nContent-Length: 0\r\n\r\n".to_owned(),
        );
        let response = get(&runtime, &format!("{}/d", server.url), true)
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FOUND);

        server.route("/loop", redirect("/loop"));
        let url = format!("{}/loop", server.url);
        let error = get(&runtime, &url, false).await.unwrap_err();
        assert_eq!(error, format!("Get {url:?}: stopped after 10 redirects"));

        server.route("/bad", redirect("http://[::1"));
        let error = get(&runtime, &format!("{}/bad", server.url), false)
            .await
            .unwrap_err();
        assert!(
            error.starts_with("failed to parse Location header \"http://[::1\""),
            "{error}"
        );
    });
}

#[test]
fn test_get_errors() {
    run(|runtime| async move {
        let server = Server::start(&runtime).await;
        let cases = [
            (
                "http://[::1".to_owned(),
                "parse \"http://[::1\": invalid authority".to_owned(),
            ),
            (
                "ftp://example.com/keys".to_owned(),
                "Get \"ftp://example.com/keys\": unsupported protocol scheme \"ftp\"".to_owned(),
            ),
            (
                "/keys".to_owned(),
                "Get \"/keys\": unsupported protocol scheme \"\"".to_owned(),
            ),
            (
                format!("{}/close", server.url),
                "connection closed".to_owned(),
            ),
        ];
        server.route("/close", String::new());
        for (url, expected) in cases {
            let error = get(&runtime, &url, false).await.unwrap_err();
            assert!(error.contains(&expected), "{url}: {error}");
        }

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("https://{}/keys", listener.local_addr().unwrap());
        let _serving = runtime.spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let _ = stream.write_all(ok("not TLS").into_bytes()).await;
        });
        let error = get(&runtime, &url, false).await.unwrap_err();
        assert!(error.contains("tls: "), "{error}");

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/keys", listener.local_addr().unwrap());
        drop(listener);
        let error = get(&runtime, &url, false).await.unwrap_err();
        assert!(error.contains("dial tcp 127.0.0.1:"), "{error}");
    });
}

fn run<F: Future<Output = ()>>(test: impl FnOnce(Runtime) -> F) {
    Runtime::block_on_compio(test).unwrap();
}

fn claims(issuer: &str) -> Value {
    json!({
        "aud": ["audience"],
        "exp": unix(HOUR),
        "iss": issuer,
        "sub": "subject",
        "iat": unix(0),
    })
}

fn provider(server: &Server) -> Provider {
    Provider {
        issuer: server.url.clone(),
        jwks_url: format!("{}/keys", server.url),
    }
}

fn ok(body: &str) -> String {
    format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

fn not_found() -> String {
    let body = "404 page not found\n";
    format!(
        "HTTP/1.1 404 Not Found\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

fn redirect(location: &str) -> String {
    format!("HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\n\r\n")
}

/// A server that answers each path with its response, as it is written, and
/// closes the connection: none for an empty one.
struct Server {
    url: String,
    routes: Rc<RefCell<HashMap<String, String>>>,
    _serving: JoinHandle<()>,
}

impl Server {
    async fn start(runtime: &Runtime) -> Server {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let routes = Rc::<RefCell<HashMap<String, String>>>::default();
        let serving = runtime.spawn({
            let routes = Rc::clone(&routes);
            let runtime = runtime.clone();
            async move {
                loop {
                    let (stream, _) = listener.accept().await.unwrap();
                    runtime.spawn(answer(stream, Rc::clone(&routes))).detach();
                }
            }
        });
        Server {
            url,
            routes,
            _serving: serving,
        }
    }

    fn route(&self, path: &str, response: String) {
        self.routes.borrow_mut().insert(path.to_owned(), response);
    }
}

async fn answer(mut stream: compio::net::TcpStream, routes: Rc<RefCell<HashMap<String, String>>>) {
    let mut request = Vec::new();
    while !request.windows(4).any(|window| window == b"\r\n\r\n") {
        let compio::BufResult(read, buffer) = stream.read(Vec::<u8>::with_capacity(4096)).await;
        if read.unwrap_or(0) == 0 {
            return;
        }
        request.extend_from_slice(&buffer);
    }
    let request = String::from_utf8_lossy(&request);
    let path = request.split(' ').nth(1).unwrap_or_default();
    let response = routes.borrow().get(path).cloned().unwrap_or_else(not_found);
    if !response.is_empty() {
        let _ = stream.write_all(response.into_bytes()).await;
    }
}

/// A get that has no answer within [`HTTP_TIMEOUT`] fails, as Go's client
/// does: in a simulation, whose clock goes on while the connection, which
/// only compio's runtime would complete, never does.
#[test]
fn test_get_times_out() {
    run(|_| async {
        let simulation = oxia_runtime::Simulation::new(1);
        let url = "http://127.0.0.1:9/keys";
        let error = simulation
            .block_on(get(&simulation.runtime(), url, false))
            .unwrap_err();
        let expected = format!(
            "Get {url:?}: context deadline exceeded (Client.Timeout exceeded while awaiting headers)"
        );
        assert_eq!(error, expected);
    });
}

/// A get over TLS trusts the authorities of the system, which
/// `SSL_CERT_FILE` names, as Go's: in a process of its own, where it names
/// the test's.
#[test]
fn test_get_over_tls_trusts_the_system() {
    const CHILD: &str = "OXIA_TEST_CHILD";
    let Some(dir) = std::env::var_os(CHILD) else {
        let dir = crate::security::tests::TempDir::new("oidc-https");
        let authority = crate::security::tests::Authority::new("ca");
        let (cert, key) = authority.issue("localhost", &["localhost"]);
        dir.write("cert.pem", &cert);
        dir.write("key.pem", &key);
        let ca = dir.write("ca.pem", &authority.pem);
        let ca = std::path::Path::new(&ca);
        let (_, module) = module_path!().split_once("::").unwrap();
        let name = format!("{module}::test_get_over_tls_trusts_the_system");
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([name.as_str(), "--exact"])
            .env(CHILD, ca.parent().unwrap())
            .env("SSL_CERT_FILE", ca)
            .env_remove("SSL_CERT_DIR")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{stdout}{stderr}");
        assert!(stdout.contains("1 passed"), "{stdout}{stderr}");
        return;
    };
    let dir = std::path::PathBuf::from(dir);
    run(|runtime| async move {
        let tls = crate::security::TlsOptions {
            cert_file: dir.join("cert.pem").to_string_lossy().into_owned(),
            key_file: dir.join("key.pem").to_string_lossy().into_owned(),
            ..crate::security::TlsOptions::default()
        };
        let tls = tls.try_into_server_tls_conf().unwrap().unwrap();
        let acceptor = compio_tls::TlsAcceptor::from(tls);
        let listener = TcpListener::bind("localhost:0").await.unwrap();
        let url = format!(
            "https://localhost:{}/keys",
            listener.local_addr().unwrap().port()
        );
        let _serving = runtime.spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut stream = acceptor.accept(stream).await.unwrap();
            let mut request = Vec::new();
            while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                let compio::BufResult(read, buffer) =
                    stream.read(Vec::<u8>::with_capacity(4096)).await;
                if read.unwrap_or(0) == 0 {
                    return;
                }
                request.extend_from_slice(&buffer);
            }
            let _ = stream.write_all(ok("keys").into_bytes()).await;
            let _ = compio::io::AsyncWrite::shutdown(&mut stream).await;
        });
        let response = get(&runtime, &url, false).await.unwrap();
        assert_eq!(response.body().as_ref(), b"keys");
    });
}
