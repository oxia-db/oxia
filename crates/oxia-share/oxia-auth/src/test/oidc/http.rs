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

use compio_tls::TlsAcceptor;
use serde_json::{Value, json};

use super::*;
use crate::tests::{HttpServer, Route, run};
use oxia_tls::TlsOptions;
use oxia_tls::tests::{Authority, TempDir};

#[test]
fn test_http_client_get_json() {
    run(|runtime| async move {
        let server = HttpServer::start(&runtime, None).await;
        server.route("/doc", Route::Respond(200, r#"{"a": 1}"#.to_owned()));
        let url = format!("{}/doc", server.url);

        let document: Value = HttpClient::system().get_json(&runtime, &url).await.unwrap();

        assert_eq!(document, json!({"a": 1}));
    });
}

#[test]
fn test_http_client_get_json_over_tls() {
    run(|runtime| async move {
        let dir = TempDir::new("oidc-http-tls");
        let ca = Authority::new("CA");
        let (cert, key) = ca.issue("issuer", &["127.0.0.1"]);
        let server = TlsOptions {
            cert_file: dir.write("cert.pem", &cert),
            key_file: dir.write("key.pem", &key),
            ..TlsOptions::default()
        };
        let acceptor = TlsAcceptor::from(server.try_into_server_tls_conf().unwrap().unwrap());
        let server = HttpServer::start(&runtime, Some(acceptor)).await;
        server.route("/doc", Route::Respond(200, "[]".to_owned()));
        let client = TlsOptions {
            enabled: Some(true),
            trusted_ca_file: dir.write("ca.pem", &ca.pem),
            ..TlsOptions::default()
        };
        let mut tls = (*client.try_into_client_tls_conf().unwrap().unwrap().config).clone();
        tls.alpn_protocols.clear();
        let url = format!("{}/doc", server.url);

        let trusted = HttpClient::new(Arc::new(tls), HTTP_TIMEOUT);
        let document: Value = trusted.get_json(&runtime, &url).await.unwrap();
        let error = HttpClient::system().get_json::<Value>(&runtime, &url).await;

        assert_eq!(document, json!([]));
        let error = error.unwrap_err();
        assert!(error.starts_with(&format!("get {url}: ")), "{error}");
    });
}

#[test]
fn test_http_client_get_json_fails() {
    run(|runtime| async move {
        let server = HttpServer::start(&runtime, None).await;
        server.route("/text", Route::Respond(200, "text".to_owned()));
        // Larger than a socket buffer: the client hangs up while it is written
        server.route(
            "/large",
            Route::Respond(200, " ".repeat(16 * MAX_BODY_SIZE)),
        );
        server.route("/close", Route::Close);
        let client = HttpClient::system();
        let url = |path: &str| format!("{}{path}", server.url);
        let cases = [
            ("not a URL".to_owned(), "get not a URL: "),
            (
                "ftp://127.0.0.1/".to_owned(),
                "the scheme is neither http nor https",
            ),
            (
                "http://127.0.0.1:1/".to_owned(),
                "get http://127.0.0.1:1/: ",
            ),
            (url("/missing"), "unexpected status 404 Not Found"),
            (url("/text"), "decode "),
            (url("/large"), "length limit exceeded"),
            (url("/close"), "connection closed"),
        ];
        for (url, expected) in cases {
            let error = client.get_json::<Value>(&runtime, &url).await.unwrap_err();
            assert!(error.contains(expected), "{url}: {error}");
        }
    });
}

async fn diag_round(runtime: &oxia_rt::Runtime, round: usize) -> usize {
    crate::tests::DIAG.with(|log| log.borrow_mut().clear());
    let server = HttpServer::start(runtime, None).await;
    server.route("/text", Route::Respond(200, "text".to_owned()));
    server.route(
        "/large",
        Route::Respond(200, " ".repeat(16 * MAX_BODY_SIZE)),
    );
    server.route("/close", Route::Close);
    let client = HttpClient::system();
    let url = |path: &str| format!("{}{path}", server.url);
    let cases = [
        (
            "http://127.0.0.1:1/".to_owned(),
            "get http://127.0.0.1:1/: ",
        ),
        (url("/missing"), "unexpected status 404 Not Found"),
        (url("/text"), "decode "),
        (url("/large"), "length limit exceeded"),
        (url("/close"), "connection closed"),
    ];
    let mut failures = 0;
    for (url, expected) in cases {
        let error = client.get_json::<Value>(runtime, &url).await.unwrap_err();
        if !error.contains(expected) {
            failures += 1;
            for _ in 0..20 {
                runtime.sleep(Duration::from_millis(5)).await;
            }
            let log = crate::tests::DIAG.with(|log| log.borrow().clone());
            eprintln!("DIAG round {round} {url}: {error}\nDIAG log {log:#?}");
        }
    }
    failures
}

#[test]
fn diag_http_client_get_json_fails_loop() {
    run(|runtime| async move {
        let driver = compio::runtime::Runtime::with_current(|r| format!("{:?}", r.driver_type()));
        eprintln!("DIAG driver {driver}");
        let mut failures = 0;
        for round in 0..2000 {
            failures += diag_round(&runtime, round).await;
        }
        eprintln!("DIAG shared runtime: failures {failures} of 2000 rounds");
        assert_eq!(failures, 0);
    });
}

#[test]
fn diag_http_client_get_json_fails_fresh_runtime() {
    let mut failures = 0;
    for round in 0..1000 {
        run(|runtime| async move {
            let failed = diag_round(&runtime, round).await;
            crate::tests::DIAG.with(|log| log.borrow_mut().push(format!("failed {failed}")));
        });
        failures += crate::tests::DIAG.with(|log| {
            log.borrow()
                .last()
                .map_or(0, |last| usize::from(last == "failed 1"))
        });
    }
    eprintln!("DIAG fresh runtimes: failures {failures} of 1000 rounds");
    assert_eq!(failures, 0);
}

#[test]
fn test_http_client_get_json_times_out() {
    run(|runtime| async move {
        let server = HttpServer::start(&runtime, None).await;
        server.route("/hang", Route::Hang);
        let client = HttpClient::new(
            Arc::clone(&HttpClient::system().tls),
            Duration::from_millis(50),
        );
        let url = format!("{}/hang", server.url);

        let error = client.get_json::<Value>(&runtime, &url).await.unwrap_err();

        assert!(error.contains("timed out after 50ms"), "{error}");
    });
}
