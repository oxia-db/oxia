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

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use compio::net::TcpListener;
use compio_tls::TlsAcceptor;
use futures_io::{AsyncRead, AsyncWrite};
use oxia_rt::JoinHandle;
use ring::rand::SystemRandom;
use ring::signature::{RSA_PKCS1_SHA256, RsaEncoding, RsaKeyPair};
use serde_json::{Value, json};

use super::*;
use oxia_http::http1::Connection;
use oxia_http::tcp::{TcpIo, TlsIo};
use oxia_tls::tests::TempDir;

#[test]
fn test_auth_options_is_enabled() {
    let options = |enabled, provider: &str| AuthOptions {
        enabled,
        provider: provider.to_owned(),
        ..AuthOptions::default()
    };
    let cases = [
        ("zero value", options(None, ""), false),
        ("provider set", options(None, "oidc"), true),
        (
            "provider set overrides disabled",
            options(Some(false), "oidc"),
            true,
        ),
        ("enabled without provider", options(Some(true), ""), true),
        ("disabled without provider", options(Some(false), ""), false),
    ];
    for (name, options, expected) in cases {
        assert_eq!(options.is_enabled(), expected, "{name}");
    }
}

#[test]
fn test_new_authentication_provider_rejects_unsupported_provider() {
    run(|runtime| async move {
        for provider in ["ldap", ""] {
            let options = AuthOptions {
                enabled: Some(true),
                provider: provider.to_owned(),
                ..AuthOptions::default()
            };

            let error = new_authentication_provider(&runtime, &HttpClient::system(), &options)
                .await
                .err()
                .unwrap();

            assert!(matches!(error, ProviderError::NotImplemented), "{error}");
            assert_eq!(
                error.to_string(),
                "not implemented: authentication provider"
            );
        }
    });
}

#[test]
fn test_new_authentication_provider_makes_the_oidc_provider() {
    run(|runtime| async move {
        let dir = TempDir::new("auth-provider-oidc");
        let key = SigningKey::new(RSA_1);
        let public = rcgen::KeyPair::from_pem(RSA_1).unwrap().public_key_pem();
        let path = dir.write("key.pem", &public);
        let issuer = "https://issuer.example.com";
        let params =
            json!({"issuers": {issuer: {"allowedAudiences": "oxia", "staticKeyFile": path}}});
        let options = |params: String| AuthOptions {
            provider: PROVIDER_OIDC.to_owned(),
            provider_params: params,
            ..AuthOptions::default()
        };
        let client = HttpClient::system();

        let provider = new_authentication_provider(&runtime, &client, &options(params.to_string()))
            .await
            .unwrap();
        let claims = json!({"iss": issuer, "aud": "oxia", "sub": "user", "exp": unix(HOUR)});
        let user_name = provider.authenticate(&runtime, &key.sign(&claims)).await;
        assert_eq!(user_name.unwrap(), "user");

        let error = new_authentication_provider(&runtime, &client, &options("{}".to_owned()))
            .await
            .err()
            .unwrap();
        assert!(
            matches!(error, ProviderError::Oidc(OidcError::InvalidArgument(_))),
            "{error}"
        );
    });
}

/// The keys of the tests, which Go's tests generate: ring makes no RSA key.
pub(crate) const RSA_1: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/testdata/rpc/auth/rsa-1.pem"
));

/// An RSA key that signs tokens.
pub(crate) struct SigningKey(RsaKeyPair);

impl SigningKey {
    pub(crate) fn new(pem: &str) -> SigningKey {
        let pem = pem::parse(pem).unwrap();
        SigningKey(RsaKeyPair::from_pkcs8(pem.contents()).unwrap())
    }

    /// The token of `claims`, signed with RS256.
    pub(crate) fn sign(&self, claims: &Value) -> String {
        let header = json!({"alg": "RS256", "typ": "JWT"});
        self.sign_with(&RSA_PKCS1_SHA256, &header, claims.to_string().as_bytes())
    }

    /// The token of `payload`, with the header `header`, signed with
    /// `encoding`.
    pub(crate) fn sign_with(
        &self,
        encoding: &'static dyn RsaEncoding,
        header: &Value,
        payload: &[u8],
    ) -> String {
        token(header, payload, |input| {
            let mut signature = vec![0; self.0.public().modulus_len()];
            let rng = SystemRandom::new();
            self.0.sign(encoding, &rng, input, &mut signature).unwrap();
            signature
        })
    }

    /// The public key, as an `RSAPublicKey` in DER.
    pub(crate) fn pkcs1(&self) -> Vec<u8> {
        self.0.public().as_ref().to_vec()
    }

    /// The public key as a JWK of `kid`.
    pub(crate) fn jwk(&self, kid: &str) -> Value {
        let public = ring::rsa::PublicKeyComponents::<Vec<u8>>::from(self.0.public());
        json!({
            "kty": "RSA",
            "alg": "RS256",
            "use": "sig",
            "kid": kid,
            "n": b64(&public.n),
            "e": b64(&public.e),
        })
    }
}

/// The token of `payload`, with the header `header`, signed by `sign`.
pub(crate) fn token(header: &Value, payload: &[u8], sign: impl Fn(&[u8]) -> Vec<u8>) -> String {
    let input = format!("{}.{}", b64(header.to_string().as_bytes()), b64(payload));
    let signature = sign(input.as_bytes());
    format!("{input}.{}", b64(&signature))
}

/// `bytes` in base64 of URLs, without padding.
pub(crate) fn b64(bytes: &[u8]) -> String {
    URL_SAFE_NO_PAD.encode(bytes)
}

/// The seconds since the epoch, `offset` from now.
pub(crate) fn unix(offset: i64) -> i64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    now.as_secs() as i64 + offset
}

/// An hour, in seconds.
pub(crate) const HOUR: i64 = Duration::from_secs(3600).as_secs() as i64;

/// What a path of an [`HttpServer`] answers: a status and a body, nothing
/// ever, or the end of the connection.
#[derive(Debug, Clone)]
pub(crate) enum Route {
    Respond(u16, String),
    Hang,
    Close,
}

/// A local HTTP server, of TLS with an acceptor, that answers each request
/// by the route of its path, 404 without one, and counts the requests of each
/// path. It serves until dropped.
pub(crate) struct HttpServer {
    pub(crate) url: String,
    routes: Rc<RefCell<HashMap<String, Route>>>,
    hits: Rc<RefCell<HashMap<String, usize>>>,
    _accepting: JoinHandle<()>,
}

impl HttpServer {
    pub(crate) async fn start(runtime: &Runtime, tls: Option<TlsAcceptor>) -> HttpServer {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let scheme = if tls.is_some() { "https" } else { "http" };
        let routes: Rc<RefCell<HashMap<String, Route>>> = Rc::default();
        let hits: Rc<RefCell<HashMap<String, usize>>> = Rc::default();
        let accepting = {
            let (runtime, routes, hits) = (runtime.clone(), Rc::clone(&routes), Rc::clone(&hits));
            runtime.clone().spawn(async move {
                while let Ok((stream, _)) = listener.accept().await {
                    diag(format!(
                        "server: accepted fd {}",
                        std::os::fd::AsRawFd::as_raw_fd(&stream)
                    ));
                    let (routes, hits) = (Rc::clone(&routes), Rc::clone(&hits));
                    let tls = tls.clone();
                    let serving = async move {
                        match tls {
                            Some(tls) => {
                                let stream = tls.accept(stream).await.unwrap();
                                answer(TlsIo::new(stream), routes, hits).await;
                            }
                            None => answer(TcpIo::new(stream), routes, hits).await,
                        }
                    };
                    runtime.spawn(serving).detach();
                }
            })
        };
        HttpServer {
            url: format!("{scheme}://127.0.0.1:{port}"),
            routes,
            hits,
            _accepting: accepting,
        }
    }

    pub(crate) fn route(&self, path: &str, route: Route) {
        self.routes.borrow_mut().insert(path.to_owned(), route);
    }

    pub(crate) fn hits(&self, path: &str) -> usize {
        self.hits.borrow().get(path).copied().unwrap_or_default()
    }

    /// Serves the discovery document of the issuer at its URL, and `keys`
    /// as its JWK set.
    pub(crate) fn issue(&self, keys: &[Value]) {
        let discovery = json!({"issuer": self.url, "jwks_uri": format!("{}/keys", self.url)});
        self.route(DISCOVERY, Route::Respond(200, discovery.to_string()));
        self.route(
            "/keys",
            Route::Respond(200, json!({"keys": keys}).to_string()),
        );
    }
}

/// The path of an issuer's discovery document.
pub(crate) const DISCOVERY: &str = "/.well-known/openid-configuration";

async fn answer<I: AsyncRead + AsyncWrite + Unpin>(
    io: I,
    routes: Rc<RefCell<HashMap<String, Route>>>,
    hits: Rc<RefCell<HashMap<String, usize>>>,
) {
    let mut connection = Connection::new(io);
    while !connection
        .buffered()
        .windows(4)
        .any(|window| window == b"\r\n\r\n")
    {
        if !connection.fill().await.unwrap() {
            diag(format!(
                "server: EOF before a request, after {:?}",
                String::from_utf8_lossy(connection.buffered())
            ));
            return;
        }
    }
    let request = String::from_utf8(connection.buffered().to_vec()).unwrap();
    let path = request.split(' ').nth(1).unwrap().to_owned();
    diag(format!("server: request {path}"));
    *hits.borrow_mut().entry(path.clone()).or_default() += 1;
    let route = routes.borrow().get(&path).cloned();
    let (status, body) = match route.unwrap_or(Route::Respond(404, String::new())) {
        Route::Respond(status, body) => (status, body),
        Route::Hang => return std::future::pending().await,
        Route::Close => return,
    };
    let response = format!(
        "HTTP/1.1 {status} Status\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    // A client may hang up before the whole response is written, as one does
    // on a `Content-Length` over its limit: a body larger than the socket's
    // buffer then fails to write, with EPIPE or ECONNRESET.
    let written = connection.write_all(response.as_bytes()).await;
    let closed = connection.close().await;
    if body.len() < 100 {
        diag(format!("server: {path} write {written:?} close {closed:?}"));
    }
}

thread_local! {
    pub(crate) static DIAG: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
}

pub(crate) fn diag(event: String) {
    DIAG.with(|log| log.borrow_mut().push(event));
}

/// Runs `test` once on compio.
pub(crate) fn run<F: Future<Output = ()>>(test: impl FnOnce(Runtime) -> F) {
    oxia_rt::Runtime::block_on_compio(test).expect("compio starts");
}
