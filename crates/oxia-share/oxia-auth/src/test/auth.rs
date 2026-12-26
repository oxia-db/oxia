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
use compio::BufResult;
use compio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use compio::net::{TcpListener, TcpStream};
use oxia_rt::JoinHandle;
use ring::rand::SystemRandom;
use ring::signature::{RSA_PKCS1_SHA256, RsaEncoding, RsaKeyPair};
use serde_json::{Value, json};

use super::*;
use crate::error::OidcError;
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
        let user_name = provider.authenticate(&key.sign(&claims)).await;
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

/// What a path of an [`HttpServer`] answers: a status and a body.
pub(crate) type Route = (u16, String);

thread_local! {
    /// The connections to the servers of the test that this thread runs, whose
    /// tasks end once both sides have shut them down. [`run`] waits for them.
    static CONNECTIONS: RefCell<Vec<JoinHandle<()>>> = const { RefCell::new(Vec::new()) };
}

/// A local HTTP server that answers each request by the route of its path, 404
/// without one, and counts the requests of each path. It serves until dropped.
pub(crate) struct HttpServer {
    pub(crate) url: String,
    routes: Rc<RefCell<HashMap<String, Route>>>,
    hits: Rc<RefCell<HashMap<String, usize>>>,
    _accepting: JoinHandle<()>,
}

impl HttpServer {
    pub(crate) async fn start(runtime: &Runtime) -> HttpServer {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let routes: Rc<RefCell<HashMap<String, Route>>> = Rc::default();
        let hits: Rc<RefCell<HashMap<String, usize>>> = Rc::default();
        let accepting = {
            let (runtime, routes, hits) = (runtime.clone(), Rc::clone(&routes), Rc::clone(&hits));
            runtime.clone().spawn(async move {
                while let Ok((stream, _)) = listener.accept().await {
                    let (routes, hits) = (Rc::clone(&routes), Rc::clone(&hits));
                    let connection = runtime.spawn(answer(stream, routes, hits));
                    CONNECTIONS.with_borrow_mut(|connections| connections.push(connection));
                }
            })
        };
        HttpServer {
            url: format!("http://127.0.0.1:{port}"),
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
        self.route(DISCOVERY, (200, discovery.to_string()));
        self.route("/keys", (200, json!({"keys": keys}).to_string()));
    }
}

/// The path of an issuer's discovery document.
pub(crate) const DISCOVERY: &str = "/.well-known/openid-configuration";

async fn answer(
    mut io: TcpStream,
    routes: Rc<RefCell<HashMap<String, Route>>>,
    hits: Rc<RefCell<HashMap<String, usize>>>,
) {
    let mut request = Vec::new();
    while !request.ends_with(b"\r\n\r\n") {
        let BufResult(read, buffer) = io.read(Vec::with_capacity(4096)).await;
        if read.unwrap() == 0 {
            return;
        }
        request.extend(buffer);
    }
    let request = String::from_utf8(request).unwrap();
    let path = request.split(' ').nth(1).unwrap().to_owned();
    *hits.borrow_mut().entry(path.clone()).or_default() += 1;
    let route = routes.borrow().get(&path).cloned();
    let (status, body) = route.unwrap_or((404, String::new()));
    let response = format!(
        "HTTP/1.1 {status} Status\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    // A client may hang up before the whole response is written
    let _ = io.write_all(response.into_bytes()).await;
    let _ = io.flush().await;
    let _ = io.shutdown().await;
    // Waits for the client, which shuts its side down once it has the response
    let _ = io.read(Vec::with_capacity(1)).await;
}

/// Runs `test` once on compio, until the connections to its servers are shut
/// down on both sides. The end of compio's runtime doesn't wait for a shutdown
/// that the kernel has yet to run, which would then shut down the socket that
/// another test's thread got with the same descriptor.
pub(crate) fn run<F: Future<Output = ()>>(test: impl FnOnce(Runtime) -> F) {
    oxia_rt::Runtime::block_on_compio(|runtime| async move {
        test(runtime).await;
        for connection in CONNECTIONS.take() {
            connection.await;
        }
    })
    .expect("compio starts");
}

#[test]
fn test_auth_options_merge() {
    let options = |name: &str, enabled| AuthOptions {
        enabled: Some(enabled),
        provider: format!("{name}-provider"),
        provider_params: format!("{name}-params"),
    };
    let set = options("set", false);

    let mut merged = AuthOptions::default();
    merged.merge(set.clone());
    assert_eq!(merged, set);

    merged.merge(options("other", true));
    assert_eq!(merged, set);
}
