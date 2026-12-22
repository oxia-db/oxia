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

use std::rc::Rc;

use rcgen::{CertificateParams, KeyPair, PKCS_ECDSA_P256_SHA256, PKCS_ED25519};
use ring::rand::SystemRandom;
use ring::signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair};
use serde_json::{Value, json};

use super::*;
use crate::tests::{HOUR, HttpServer, RSA_1, Route, SigningKey, b64, run, token, unix};
use oxia_tls::tests::TempDir;

#[test]
fn test_oidc_options_validate() {
    let issuer = |audiences: &str| IssuerConfig {
        allowed_audiences: audiences.to_owned(),
        ..IssuerConfig::default()
    };
    let legacy = |issuers: &str, audiences: &str| OidcOptions {
        allowed_issue_urls: issuers.to_owned(),
        allowed_audiences: audiences.to_owned(),
        ..OidcOptions::default()
    };
    let per_issuer = |url: &str, config: IssuerConfig| OidcOptions {
        issuers: HashMap::from([(url.to_owned(), config)]),
        ..OidcOptions::default()
    };
    let cases = [
        (
            OidcOptions::default(),
            Some("empty issuer URL: invalid argument"),
        ),
        (
            legacy("https://a", ""),
            Some("empty allowed audiences: invalid argument"),
        ),
        (legacy("https://a", "audience"), None),
        (
            per_issuer("", issuer("audience")),
            Some("empty issuer URL: invalid argument"),
        ),
        (
            per_issuer("https://a", issuer("")),
            Some("empty allowed audiences for issuer https://a: invalid argument"),
        ),
        (per_issuer("https://a", issuer("audience")), None),
    ];
    for (options, expected) in cases {
        let result = options.validate().err().map(|error| error.to_string());
        assert_eq!(result.as_deref(), expected, "{options:?}");
    }
}

#[test]
fn test_new_oidc_provider_legacy_configuration() {
    run(|runtime| async move {
        let key = SigningKey::new(RSA_1);
        let first = HttpServer::start(&runtime, None).await;
        let second = HttpServer::start(&runtime, None).await;
        first.issue(&[key.jwk("first")]);
        second.issue(&[key.jwk("second")]);
        let params = json!({
            "allowedIssueURLs": format!("{}, {}", first.url, second.url),
            "allowedAudiences": "other, audience",
            "userNameClaim": "email",
        });
        let provider = new_provider(&runtime, &params).await.unwrap();

        for (server, kid) in [(&first, "first"), (&second, "second")] {
            let claims =
                json!({"iss": server.url, "aud": "audience", "email": kid, "exp": unix(HOUR)});
            let user_name = authenticate(&runtime, &provider, &rs256(&key, kid, &claims)).await;
            assert_eq!(user_name.unwrap(), kid);
        }
    });
}

#[test]
fn test_new_oidc_provider_new_configuration() {
    run(|runtime| async move {
        let key = SigningKey::new(RSA_1);
        let first = HttpServer::start(&runtime, None).await;
        let second = HttpServer::start(&runtime, None).await;
        first.issue(&[key.jwk("key")]);
        second.issue(&[key.jwk("key")]);
        let params = json!({
            "allowedIssueURLs": "https://ignored",
            "allowedAudiences": "ignored",
            "issuers": {
                format!(" {} ", first.url): {"allowedAudiences": "first", "userNameClaim": "email"},
                second.url.clone(): {"allowedAudiences": "second"},
            },
        });
        let provider = new_provider(&runtime, &params).await.unwrap();
        let claims = |server: &HttpServer, audience: &str| json!({"iss": server.url, "aud": audience, "sub": "subject", "email": "email", "exp": unix(HOUR)});

        let first_user = authenticate(
            &runtime,
            &provider,
            &rs256(&key, "key", &claims(&first, "first")),
        )
        .await;
        let second_user = authenticate(
            &runtime,
            &provider,
            &rs256(&key, "key", &claims(&second, "second")),
        )
        .await;
        let forbidden = authenticate(
            &runtime,
            &provider,
            &rs256(&key, "key", &claims(&first, "second")),
        )
        .await;

        assert_eq!(first_user.unwrap(), "email");
        assert_eq!(second_user.unwrap(), "subject");
        assert_eq!(
            forbidden.unwrap_err().to_string(),
            "forbidden audience: unauthenticated"
        );
    });
}

#[test]
fn test_new_oidc_provider_with_static_key_file() {
    run(|runtime| async move {
        let dir = TempDir::new("oidc-static-key");
        let key = SigningKey::new(RSA_1);
        let public = KeyPair::from_pem(RSA_1).unwrap().public_key_pem();
        let params = static_key_params(&dir.write("key.pem", &public));
        let provider: Rc<dyn AuthenticationProvider> =
            Rc::new(new_provider(&runtime, &params).await.unwrap());
        let claims = json!({"iss": ISSUER, "aud": "audience", "sub": "user", "exp": unix(HOUR)});

        let user_name = provider.authenticate(&runtime, &key.sign(&claims)).await;

        assert_eq!(user_name.unwrap(), "user");
    });
}

#[test]
fn test_new_oidc_provider_rejects_invalid_json() {
    run(|runtime| async move {
        let error = OidcProvider::try_new(&runtime, &HttpClient::system(), "{not json").await;

        assert!(matches!(error.unwrap_err(), OidcError::Json(_)));
    });
}

#[test]
fn test_new_oidc_provider_rejects_invalid_options() {
    run(|runtime| async move {
        let error = new_provider(&runtime, &json!({})).await.unwrap_err();

        assert!(matches!(error, OidcError::InvalidArgument(_)), "{error}");
    });
}

#[test]
fn test_new_oidc_provider_rejects_missing_static_key_file() {
    run(|runtime| async move {
        let dir = TempDir::new("oidc-missing-key");
        let params = static_key_params(&dir.path("missing.pem"));

        let error = new_provider(&runtime, &params).await.unwrap_err();

        let expected = format!(
            "failed to load static key file for issuer {ISSUER}: failed to read key file: "
        );
        assert!(error.to_string().starts_with(&expected), "{error}");
    });
}

#[test]
fn test_new_oidc_provider_rejects_unreachable_issuer() {
    run(|runtime| async move {
        let server = HttpServer::start(&runtime, None).await;
        let cases = [
            json!({"allowedIssueURLs": server.url, "allowedAudiences": "audience"}),
            json!({"issuers": {server.url.clone(): {"allowedAudiences": "audience"}}}),
        ];
        for params in cases {
            let error = new_provider(&runtime, &params).await.unwrap_err();

            let expected = format!("failed to create OIDC provider for issuer {}: ", server.url);
            assert!(error.to_string().starts_with(&expected), "{error}");
            assert!(
                error
                    .to_string()
                    .ends_with("unexpected status 404 Not Found"),
                "{error}"
            );
        }
    });
}

#[test]
fn test_oidc_provider_authenticate_errors() {
    run(|runtime| async move {
        let dir = TempDir::new("oidc-errors");
        let key = SigningKey::new(RSA_1);
        let public = KeyPair::from_pem(RSA_1).unwrap().public_key_pem();
        let params = static_key_params(&dir.write("key.pem", &public));
        let provider = new_provider(&runtime, &params).await.unwrap();
        let signed = |claims: Value| key.sign(&claims);
        let header = b64(br#"{"alg":"RS256"}"#);
        let unsigned = |payload: &[u8]| format!("{header}.{}.c2ln", b64(payload));
        let cases = [
            (
                "invalid-token".to_owned(),
                "malformed token: unauthenticated",
            ),
            (
                format!("{header}.!not-base64!.c2ln"),
                "malformed token: unauthenticated",
            ),
            (unsigned(b"not json"), "malformed token: unauthenticated"),
            (
                unsigned(br#"{"iss":1}"#),
                "malformed token: unauthenticated",
            ),
            (
                unsigned(br#"{"sub":"user"}"#),
                "unknown issuer: unauthenticated",
            ),
            (
                signed(
                    json!({"iss": "https://unknown", "aud": "audience", "sub": "user", "exp": unix(HOUR)}),
                ),
                "unknown issuer: unauthenticated",
            ),
            (
                signed(json!({"iss": ISSUER, "aud": "audience", "exp": unix(HOUR)})),
                "username not found: unauthenticated",
            ),
            (
                signed(json!({"iss": ISSUER, "aud": "audience", "sub": 123, "exp": unix(HOUR)})),
                "username not found: unauthenticated",
            ),
            (
                signed(
                    json!({"iss": ISSUER, "aud": "audience", "sub": "user", "exp": unix(-HOUR)}),
                ),
                "oidc: ExpiredSignature",
            ),
        ];
        for (token, expected) in cases {
            let error = authenticate(&runtime, &provider, &token).await.unwrap_err();
            assert_eq!(error.to_string(), expected, "{token}");
        }
    });
}

#[test]
fn test_oidc_provider_authenticate_ignores_unsupported_issuer_key() {
    run(|runtime| async move {
        let key = SigningKey::new(RSA_1);
        let server = HttpServer::start(&runtime, None).await;
        let mut oversized = vec![0x80];
        oversized.extend([0; 512]);
        oversized[512] = 1;
        let oversized =
            json!({"kty": "RSA", "kid": "oversized", "n": b64(&oversized), "e": "AQAB"});
        server.issue(&[oversized, key.jwk("supported")]);
        let params = json!({"issuers": {server.url.clone(): {"allowedAudiences": "audience"}}});
        let provider = new_provider(&runtime, &params).await.unwrap();
        let claims =
            json!({"iss": server.url, "aud": "audience", "sub": "user", "exp": unix(HOUR)});

        let user_name = authenticate(&runtime, &provider, &rs256(&key, "supported", &claims)).await;

        assert_eq!(user_name.unwrap(), "user");
    });
}

#[test]
fn test_oidc_provider_authenticate_cache() {
    run(|runtime| async move {
        let key = SigningKey::new(RSA_1);
        let server = HttpServer::start(&runtime, None).await;
        server.issue(&[key.jwk("key")]);
        let params = json!({"issuers": {server.url.clone(): {"allowedAudiences": "audience"}}});
        let provider = new_provider(&runtime, &params).await.unwrap();
        let claims = |audience: &str| json!({"iss": server.url, "aud": audience, "sub": "user", "exp": unix(HOUR)});
        let verified = rs256(&key, "key", &claims("audience"));
        let rejected = rs256(&key, "key", &claims("other"));

        let user_name = authenticate(&runtime, &provider, &verified).await.unwrap();
        server.route(
            "/keys",
            Route::Respond(200, json!({"keys": []}).to_string()),
        );
        let cached = authenticate(&runtime, &provider, &verified).await.unwrap();
        let error = authenticate(&runtime, &provider, &rejected)
            .await
            .unwrap_err();

        assert_eq!(user_name, "user");
        assert_eq!(cached, "user");
        assert!(matches!(error, AuthError::Unauthenticated(_)), "{error}");
        let now = runtime.system_time();
        assert_eq!(
            provider.verified_tokens.get(&verified, now).as_deref(),
            Some("user")
        );
        assert_eq!(provider.verified_tokens.get(&rejected, now), None);
        assert_eq!(server.hits("/keys"), 1);
    });
}

#[test]
fn test_load_public_keys_from_file() {
    let dir = TempDir::new("oidc-load-keys");
    let rsa = KeyPair::from_pem(RSA_1).unwrap();
    let pkcs1 = pem::encode(&pem::Pem::new(
        "RSA PUBLIC KEY",
        SigningKey::new(RSA_1).pkcs1(),
    ));
    let ec = KeyPair::generate().unwrap();
    let ec_pem = pem::encode(&pem::Pem::new(
        "EC PUBLIC KEY",
        pem::parse(ec.public_key_pem()).unwrap().into_contents(),
    ));
    let ed = KeyPair::generate_for(&PKCS_ED25519).unwrap();
    let certificate = CertificateParams::new(Vec::<String>::new())
        .unwrap()
        .self_signed(&ec)
        .unwrap();
    let garbage = |tag: &str| pem::encode(&pem::Pem::new(tag, b"garbage".to_vec()));
    let ignored = pem::encode(&pem::Pem::new("PRIVATE KEY", b"ignored".to_vec()));
    let cases = [
        ("pkix", rsa.public_key_pem(), Ok(1)),
        ("pkcs1", pkcs1, Ok(1)),
        ("ec", ec_pem, Ok(1)),
        ("ed", ed.public_key_pem(), Ok(1)),
        ("certificate", certificate.pem(), Ok(1)),
        (
            "several",
            format!("{ignored}{}{}", rsa.public_key_pem(), ed.public_key_pem()),
            Ok(2),
        ),
        (
            "pkix-garbage",
            garbage("PUBLIC KEY"),
            Err("failed to parse PUBLIC KEY block"),
        ),
        (
            "pkcs1-garbage",
            garbage("RSA PUBLIC KEY"),
            Err("failed to parse RSA PUBLIC KEY block"),
        ),
        (
            "ec-garbage",
            garbage("EC PUBLIC KEY"),
            Err("failed to parse EC PUBLIC KEY block"),
        ),
        (
            "certificate-garbage",
            garbage("CERTIFICATE"),
            Err("failed to parse CERTIFICATE block"),
        ),
        ("empty", String::new(), Err("no public keys found in file")),
        (
            "not-pem",
            "-----BEGIN X-----\n!\n-----END X-----\n".to_owned(),
            Err(""),
        ),
    ];
    for (name, contents, expected) in cases {
        let keys = load_public_keys_from_file(&dir.write(name, &contents));
        match expected {
            Ok(len) => assert_eq!(keys.unwrap().len(), len, "{name}"),
            Err(expected) => assert!(keys.unwrap_err().starts_with(expected), "{name}"),
        }
    }
    let missing = load_public_keys_from_file(&dir.path("missing"));
    assert!(
        missing
            .unwrap_err()
            .starts_with("failed to read key file: ")
    );
}

#[test]
fn test_load_public_keys_from_file_verifies_with_certificate() {
    let dir = TempDir::new("oidc-certificate");
    let ec = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap();
    let certificate = CertificateParams::new(Vec::<String>::new())
        .unwrap()
        .self_signed(&ec)
        .unwrap();
    let keys = load_public_keys_from_file(&dir.write("cert.pem", &certificate.pem())).unwrap();
    let verifier = IdTokenVerifier::from_keys(ISSUER, &["audience".to_owned()], keys);
    let rng = SystemRandom::new();
    let signer =
        EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &ec.serialize_der(), &rng)
            .unwrap();
    let claims = json!({"iss": ISSUER, "aud": "audience", "sub": "user", "exp": unix(HOUR)});
    let es256 = token(
        &json!({"alg": "ES256"}),
        claims.to_string().as_bytes(),
        |input| signer.sign(&rng, input).unwrap().as_ref().to_vec(),
    );

    let token = verifier.verify(&es256).unwrap();

    assert_eq!(token.claims["sub"], "user");
}

const ISSUER: &str = "https://issuer.example.com";

async fn new_provider(runtime: &Runtime, params: &Value) -> Result<OidcProvider, OidcError> {
    OidcProvider::try_new(runtime, &HttpClient::system(), &params.to_string()).await
}

async fn authenticate(
    runtime: &Runtime,
    provider: &OidcProvider,
    token: &str,
) -> Result<String, AuthError> {
    provider.authenticate(runtime, token).await
}

fn static_key_params(path: &str) -> Value {
    json!({"issuers": {ISSUER: {"allowedAudiences": "audience", "staticKeyFile": path}}})
}

fn rs256(key: &SigningKey, kid: &str, claims: &Value) -> String {
    let header = json!({"alg": "RS256", "kid": kid});
    key.sign_with(
        &ring::signature::RSA_PKCS1_SHA256,
        &header,
        claims.to_string().as_bytes(),
    )
}
