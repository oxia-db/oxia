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

use std::task::{Context, Waker};

use oxia_rt::{sleep, spawn, timeout};
use ring::signature::RSA_PKCS1_SHA256;
use serde_json::{Value, json};

use super::*;
use crate::tests::{DISCOVERY, HOUR, HttpServer, RSA_1, SigningKey, run, tasks, unix};

#[compio::test]
async fn test_provider_metadata_discover() {
    run(async move {
        let server = HttpServer::start().await;
        server.issue(&[]);
        let client = HttpClient::system();

        let metadata = ProviderMetadata::discover(&client, &server.url).await;
        let slash = ProviderMetadata::discover(&client, &format!("{}/", server.url)).await;

        let expected = ProviderMetadata {
            issuer: server.url.clone(),
            jwks_uri: format!("{}/keys", server.url),
        };
        assert_eq!(metadata.unwrap(), expected);
        let error = slash.unwrap_err();
        assert_eq!(
            error,
            format!("the discovery document is of the issuer {:?}", server.url)
        );
    })
    .await;
}

#[compio::test]
async fn test_provider_metadata_discover_fails() {
    run(async move {
        let server = HttpServer::start().await;
        let client = HttpClient::system();
        let missing = ProviderMetadata::discover(&client, &server.url).await;
        let error = missing.unwrap_err();
        assert!(error.contains("unexpected status 404"), "{error}");
        // The text of an error has its causes
        let refused = ProviderMetadata::discover(&client, "http://127.0.0.1:1").await;
        let error = refused.unwrap_err();
        assert!(error.contains("Connection refused"), "{error}");
        server.route(DISCOVERY, (200, json!({"issuer": server.url}).to_string()));

        let error = ProviderMetadata::discover(&HttpClient::system(), &server.url).await;

        assert!(error.unwrap_err().contains("missing field `jwks_uri`"));
    })
    .await;
}

#[compio::test]
async fn test_remote_key_set_verify_fetches_the_keys_once() {
    run(async move {
        let key = SigningKey::new(RSA_1);
        let server = HttpServer::start().await;
        server.issue(&[json!({"kty": "EC", "crv": "P-999"}), key.jwk("key")]);
        let key_set = Rc::new(key_set(&server).await);
        let token = sign(&key, &server.url, Some("key"));

        let first = spawn({
            let (key_set, token) = (Rc::clone(&key_set), token.clone());
            async move { key_set.verify(&token).await.unwrap() }
        });
        let second = key_set.verify(&token).await.unwrap();
        let first = first.await.unwrap();
        let third = key_set.verify(&token).await.unwrap();

        for token in [first, second, third] {
            assert_eq!(token.claims["sub"], "user");
        }
        assert_eq!(server.hits("/keys"), 1);
    })
    .await;
}

#[compio::test]
async fn test_remote_key_set_verify_limits_the_fetches() {
    run(async move {
        let key = SigningKey::new(RSA_1);
        let server = HttpServer::start().await;
        server.issue(&[]);
        server.route("/keys", (500, String::new()));
        let key_set = key_set(&server).await;
        let token = sign(&key, &server.url, Some("key"));

        let failed = key_set.verify(&token).await.unwrap_err();
        server.issue(&[key.jwk("key")]);
        let limited = key_set.verify(&token).await.unwrap_err();
        let malformed = key_set.verify("malformed").await.unwrap_err();

        let expected = "oidc: fetching keys: get {}/keys: unexpected status 500";
        let expected = expected.replace("{}", &server.url);
        assert!(failed.to_string().starts_with(&expected), "{failed}");
        assert_eq!(limited.to_string(), "oidc: no key able to verify the token");
        assert!(matches!(malformed, AuthError::Verify(_)), "{malformed}");
        assert_eq!(server.hits("/keys"), 1);
    })
    .await;
}

/// A fetch of the keys goes on when the call that started it goes away, as a
/// call whose client resets it does: the calls after it verify with the keys
/// that it fetched, as go-oidc's fetch runs apart from its callers. Not in the
/// Go tests.
#[compio::test]
async fn test_remote_key_set_fetch_outlives_its_call() {
    run(async move {
        let key = SigningKey::new(RSA_1);
        let server = HttpServer::start().await;
        server.issue(&[key.jwk("key")]);
        let key_set = key_set(&server).await;
        let token = sign(&key, &server.url, Some("key"));

        // The call starts the fetch, and goes away before its answer
        let mut gone = Box::pin(key_set.verify(&token));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(gone.as_mut().poll(&mut cx).is_pending());
        drop(gone);

        let token = key_set.verify(&token).await.unwrap();
        assert_eq!(token.claims["sub"], "user");
        assert_eq!(server.hits("/keys"), 1);
    })
    .await;
}

/// The close of the tasks returns once the fetch has ended, although the issuer never answers, and
/// the call that waits for the keys gets an error. So does one that comes after.
#[compio::test]
async fn test_remote_key_set_fetch_ends_with_its_tasks() {
    // It takes the connection, and reads nothing
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let issuer = format!("http://{}", silent.local_addr().unwrap());
    let metadata = ProviderMetadata {
        issuer: issuer.clone(),
        jwks_uri: format!("{issuer}/keys"),
    };
    let (tasks, audiences) = (tasks(), ["audience".to_owned()]);
    let client = HttpClient::system();
    let key_set = Rc::new(RemoteKeySet::new(
        Rc::clone(&tasks),
        client,
        metadata,
        &audiences,
    ));
    let token = sign(&SigningKey::new(RSA_1), &issuer, Some("key"));
    let waiting = spawn({
        let (key_set, token) = (Rc::clone(&key_set), token.clone());
        async move { key_set.verify(&token).await }
    });
    sleep(Duration::from_millis(20)).await;
    assert!(!waiting.is_finished());

    let closed = timeout(Duration::from_secs(5), tasks.close()).await;

    closed.expect("the close doesn't wait for the issuer");
    // The task of the fetch has let go of it
    assert!(key_set.last_fetch.try_lock().is_ok());
    let closing = "oidc: fetching keys: the server is closing";
    assert_eq!(waiting.await.unwrap().unwrap_err().to_string(), closing);
    *key_set.last_fetch.lock().await = None;
    let after = key_set.verify(&token).await;
    assert_eq!(after.unwrap_err().to_string(), closing);
}

async fn key_set(server: &HttpServer) -> RemoteKeySet {
    let client = HttpClient::system();
    let metadata = ProviderMetadata::discover(&client, &server.url)
        .await
        .unwrap();
    RemoteKeySet::new(tasks(), client, metadata, &["audience".to_owned()])
}

fn sign(key: &SigningKey, issuer: &str, kid: Option<&str>) -> String {
    let claims = json!({"iss": issuer, "aud": "audience", "sub": "user", "exp": unix(HOUR)});
    let mut header = json!({"alg": "RS256"});
    if let Some(kid) = kid {
        header["kid"] = Value::from(kid);
    }
    key.sign_with(&RSA_PKCS1_SHA256, &header, claims.to_string().as_bytes())
}
