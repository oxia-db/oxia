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
use std::rc::Rc;

use std::time::{Duration, UNIX_EPOCH};

use compio::io::{AsyncRead, AsyncWriteExt};
use compio::net::TcpListener;
use oxia_runtime::JoinHandle;
use serde_json::json;

use super::*;
use crate::rpc::auth::tests::{HOUR, RSA_1, RSA_2, SigningKey, der, rsa_jwk, unix};
use crate::security::tests::TempDir;

#[test]
fn test_oidc_options_validate() {
    let issuer = |config: IssuerConfig| OidcOptions {
        issuers: HashMap::from([("https://issuer1.com".to_owned(), config)]),
        ..OidcOptions::default()
    };
    let cases = [
        (
            "valid legacy configuration",
            OidcOptions {
                allowed_issue_urls: "https://issuer1.com".to_owned(),
                allowed_audiences: "audience1".to_owned(),
                ..OidcOptions::default()
            },
            false,
        ),
        (
            "valid new configuration",
            issuer(IssuerConfig {
                allowed_audiences: "audience1".to_owned(),
                ..IssuerConfig::default()
            }),
            false,
        ),
        (
            "valid new configuration with static key file",
            issuer(IssuerConfig {
                allowed_audiences: "audience1".to_owned(),
                static_key_file: "/path/to/key.pem".to_owned(),
                ..IssuerConfig::default()
            }),
            false,
        ),
        ("empty configuration", OidcOptions::default(), true),
        (
            "legacy configuration missing audiences",
            OidcOptions {
                allowed_issue_urls: "https://issuer1.com".to_owned(),
                ..OidcOptions::default()
            },
            true,
        ),
        (
            "new configuration missing audiences",
            issuer(IssuerConfig::default()),
            true,
        ),
    ];
    for (name, options, want_error) in cases {
        assert_eq!(options.validate().is_err(), want_error, "{name}");
    }
}

#[test]
fn test_oidc_options_validate_rejects_empty_issuer_key() {
    let config = IssuerConfig {
        allowed_audiences: "audience".to_owned(),
        ..IssuerConfig::default()
    };
    let options = OidcOptions {
        issuers: HashMap::from([(String::new(), config)]),
        ..OidcOptions::default()
    };

    assert!(options.validate().unwrap_err().is_invalid_argument());
}

#[test]
fn test_oidc_options_with_default() {
    let mut options = OidcOptions {
        allowed_issue_urls: "https://issuer1.com".to_owned(),
        allowed_audiences: "audience1".to_owned(),
        ..OidcOptions::default()
    };
    options.with_default();
    assert_eq!(
        options.user_name_claim, DEFAULT_USER_NAME_CALM,
        "legacy config"
    );

    let issuer = |user_name_claim: &str| OidcOptions {
        issuers: HashMap::from([(
            "https://issuer1.com".to_owned(),
            IssuerConfig {
                allowed_audiences: "audience1".to_owned(),
                user_name_claim: user_name_claim.to_owned(),
                ..IssuerConfig::default()
            },
        )]),
        ..OidcOptions::default()
    };
    let mut options = issuer("");
    options.with_default();
    let claim = &options.issuers["https://issuer1.com"].user_name_claim;
    assert_eq!(claim, DEFAULT_USER_NAME_CALM, "new config");

    let mut options = issuer("email");
    options.with_default();
    let claim = &options.issuers["https://issuer1.com"].user_name_claim;
    assert_eq!(
        claim, "email",
        "preserve existing userNameClaim in new config"
    );
}

/// The keys of the file, as Go's json tags name them.
#[test]
fn test_oidc_options_deserialize() {
    let json = r#"{
        "allowedIssueURLs": "https://a",
        "allowedAudiences": "aud",
        "userNameClaim": "email",
        "issuers": {"https://b": {"allowedAudiences": "x", "userNameClaim": "y", "staticKeyFile": "z"}}
    }"#;

    let options: OidcOptions = serde_json::from_str(json).unwrap();

    assert_eq!(options.allowed_issue_urls, "https://a");
    assert_eq!(options.allowed_audiences, "aud");
    assert_eq!(options.user_name_claim, "email");
    let expected = IssuerConfig {
        allowed_audiences: "x".to_owned(),
        user_name_claim: "y".to_owned(),
        static_key_file: "z".to_owned(),
    };
    assert_eq!(options.issuers["https://b"], expected);
}

#[test]
fn test_new_oidc_provider_legacy_configuration() {
    run(|runtime| async move {
        let issuer = Issuer::start(&runtime, RSA_1).await;
        let options = OidcOptions {
            allowed_issue_urls: issuer.url.clone(),
            allowed_audiences: "test-audience".to_owned(),
            user_name_claim: "sub".to_owned(),
            ..OidcOptions::default()
        };

        let provider = OidcProvider::new(&runtime, &marshal(&options))
            .await
            .unwrap();

        assert_eq!(provider.user_name_claim, "sub");
        assert!(provider.allowed_audiences.contains("test-audience"));
        assert_eq!(provider.providers.len(), 1);
    });
}

#[test]
fn test_new_oidc_provider_new_configuration() {
    run(|runtime| async move {
        let issuer1 = Issuer::start(&runtime, RSA_1).await;
        let issuer2 = Issuer::start(&runtime, RSA_2).await;
        let options = OidcOptions {
            issuers: HashMap::from([
                (issuer1.url.clone(), issuer_config("audience1", "sub", "")),
                (issuer2.url.clone(), issuer_config("audience2", "email", "")),
            ]),
            ..OidcOptions::default()
        };

        let provider = OidcProvider::new(&runtime, &marshal(&options))
            .await
            .unwrap();

        assert_eq!(provider.providers.len(), 2);
        let provider1 = &provider.providers[&issuer1.url];
        assert_eq!(provider1.user_name_claim, "sub");
        assert!(provider1.allowed_audiences.contains("audience1"));
        let provider2 = &provider.providers[&issuer2.url];
        assert_eq!(provider2.user_name_claim, "email");
        assert!(provider2.allowed_audiences.contains("audience2"));
    });
}

#[test]
fn test_new_oidc_provider_with_static_key_file() {
    run(|runtime| async move {
        let dir = TempDir::new("oidc-static");
        let key = SigningKey::new(RSA_1);
        let key_file = dir.write("key.pem", &key.public_pem());
        let issuer_url = "https://custom-issuer.com";
        let options = OidcOptions {
            issuers: HashMap::from([(
                issuer_url.to_owned(),
                issuer_config("test-audience", "sub", &key_file),
            )]),
            ..OidcOptions::default()
        };

        let provider = OidcProvider::new(&runtime, &marshal(&options))
            .await
            .unwrap();

        assert_eq!(provider.providers.len(), 1);
        let verifier = &provider.providers[issuer_url].verifier;
        assert!(verifier.has_static_keys());
    });
}

#[test]
fn test_new_oidc_provider_rejects_invalid_json() {
    run(|runtime| async move {
        let error = OidcProvider::new(&runtime, "{not json").await.unwrap_err();
        assert!(matches!(error, AuthError::Json(_)), "{error}");
    });
}

#[test]
fn test_new_oidc_provider_rejects_invalid_options() {
    run(|runtime| async move {
        let error = OidcProvider::new(&runtime, "{}").await.unwrap_err();
        assert!(error.is_invalid_argument(), "{error}");
    });
}

#[test]
fn test_new_oidc_provider_rejects_missing_static_key_file() {
    run(|runtime| async move {
        let dir = TempDir::new("oidc-missing-key");
        let options = OidcOptions {
            issuers: HashMap::from([(
                "https://issuer.example.com".to_owned(),
                issuer_config("audience", "", &dir.path("missing.pem")),
            )]),
            ..OidcOptions::default()
        };

        let error = OidcProvider::new(&runtime, &marshal(&options))
            .await
            .unwrap_err();

        let expected = "failed to load static key file for issuer https://issuer.example.com";
        assert!(error.to_string().contains(expected), "{error}");
    });
}

#[test]
fn test_new_oidc_provider_rejects_unreachable_issuer() {
    run(|runtime| async move {
        let server = HttpServer::start(&runtime).await;
        let issuer = server.url.clone();
        let cases = [
            (
                "legacy",
                OidcOptions {
                    allowed_issue_urls: issuer.clone(),
                    allowed_audiences: "audience".to_owned(),
                    ..OidcOptions::default()
                },
            ),
            (
                "per issuer",
                OidcOptions {
                    issuers: HashMap::from([(issuer.clone(), issuer_config("audience", "", ""))]),
                    ..OidcOptions::default()
                },
            ),
        ];
        for (name, options) in cases {
            let error = OidcProvider::new(&runtime, &marshal(&options))
                .await
                .unwrap_err();
            let expected = format!("failed to create OIDC provider for issuer {issuer}");
            assert!(error.to_string().contains(&expected), "{name}: {error}");
        }
    });
}

#[test]
fn test_oidc_provider_authenticate_legacy() {
    run(|runtime| async move {
        let issuer = Issuer::start(&runtime, RSA_1).await;
        let options = OidcOptions {
            allowed_issue_urls: issuer.url.clone(),
            allowed_audiences: "test-audience".to_owned(),
            user_name_claim: "sub".to_owned(),
            ..OidcOptions::default()
        };
        let provider = OidcProvider::new(&runtime, &marshal(&options))
            .await
            .unwrap();
        let token = issuer
            .key
            .sign(&claims(&issuer.url, "test-audience", "test-user"));

        let user_name = provider.authenticate(&runtime, &token).await.unwrap();

        assert_eq!(user_name, "test-user");
    });
}

#[test]
fn test_oidc_provider_authenticate_per_issuer() {
    run(|runtime| async move {
        let issuer1 = Issuer::start(&runtime, RSA_1).await;
        let issuer2 = Issuer::start(&runtime, RSA_2).await;
        let options = OidcOptions {
            issuers: HashMap::from([
                (issuer1.url.clone(), issuer_config("audience1", "sub", "")),
                (issuer2.url.clone(), issuer_config("audience2", "sub", "")),
            ]),
            ..OidcOptions::default()
        };
        let provider = OidcProvider::new(&runtime, &marshal(&options))
            .await
            .unwrap();

        let token = issuer1
            .key
            .sign(&claims(&issuer1.url, "audience1", "user1"));
        let user_name = provider.authenticate(&runtime, &token).await.unwrap();
        assert_eq!(user_name, "user1", "authenticate with issuer 1");

        let token = issuer2
            .key
            .sign(&claims(&issuer2.url, "audience2", "user2"));
        let user_name = provider.authenticate(&runtime, &token).await.unwrap();
        assert_eq!(user_name, "user2", "authenticate with issuer 2");

        let token = issuer1
            .key
            .sign(&claims(&issuer1.url, "wrong-audience", "user1"));
        let error = provider.authenticate(&runtime, &token).await.unwrap_err();
        assert!(
            error.is_unauthenticated(),
            "reject token with wrong audience: {error}"
        );
    });
}

#[test]
fn test_oidc_provider_authenticate_errors() {
    run(|runtime| async move {
        let issuer = Issuer::start(&runtime, RSA_1).await;
        let options = OidcOptions {
            allowed_issue_urls: issuer.url.clone(),
            allowed_audiences: "test-audience".to_owned(),
            ..OidcOptions::default()
        };
        let provider = OidcProvider::new(&runtime, &marshal(&options))
            .await
            .unwrap();

        let error = provider
            .authenticate(&runtime, "invalid-token")
            .await
            .unwrap_err();
        assert!(error.is_unauthenticated(), "malformed token: {error}");

        let other = SigningKey::new(RSA_2);
        let token = other.sign(&claims(
            "https://unknown-issuer.com",
            "test-audience",
            "user",
        ));
        let error = provider.authenticate(&runtime, &token).await.unwrap_err();
        assert!(error.is_unauthenticated(), "unknown issuer: {error}");
    });
}

#[test]
fn test_oidc_provider_authenticate_rejects_undecodable_payload() {
    run(|runtime| async move {
        let provider = empty_provider();
        let token = "header.!not-base64!.signature";

        let error = provider.authenticate(&runtime, token).await.unwrap_err();

        assert!(matches!(error, AuthError::Base64(_)), "{error}");
    });
}

#[test]
fn test_oidc_provider_authenticate_rejects_non_json_payload() {
    run(|runtime| async move {
        let provider = empty_provider();
        let token = format!("header.{}.signature", BASE64_URL.encode("not json"));

        let error = provider.authenticate(&runtime, &token).await.unwrap_err();

        assert!(
            matches!(&error, AuthError::Json(json) if json.is_syntax()),
            "{error}"
        );
    });
}

#[test]
fn test_oidc_provider_authenticate_rejects_non_string_issuer() {
    run(|runtime| async move {
        let provider = empty_provider();
        let token = format!("header.{}.signature", BASE64_URL.encode(r#"{"iss":1}"#));

        let error = provider.authenticate(&runtime, &token).await.unwrap_err();

        assert!(
            matches!(&error, AuthError::Json(json) if json.is_data()),
            "{error}"
        );
    });
}

/// A token without its issuer, or with a null one, is of no issuer known.
#[test]
fn test_oidc_provider_authenticate_rejects_token_without_issuer() {
    run(|runtime| async move {
        let provider = empty_provider();
        for claims in [r#"{}"#, r#"{"iss":null}"#] {
            let token = format!("header.{}.signature", BASE64_URL.encode(claims));

            let error = provider.authenticate(&runtime, &token).await.unwrap_err();

            assert!(error.is_unauthenticated(), "{claims}: {error}");
            assert!(
                error.to_string().contains("unknown issuer"),
                "{claims}: {error}"
            );
        }
    });
}

#[test]
fn test_oidc_provider_authenticate_rejects_missing_user_name_claim() {
    run(|runtime| async move {
        let key = SigningKey::new(RSA_1);
        let provider = static_key_provider(&key, DEFAULT_USER_NAME_CALM);
        let token = key.sign(&json!({"iss": ISSUER, "aud": "audience", "exp": unix(HOUR)}));

        let error = provider.authenticate(&runtime, &token).await.unwrap_err();

        assert!(error.is_unauthenticated(), "{error}");
    });
}

#[test]
fn test_oidc_provider_authenticate_rejects_non_string_user_name() {
    run(|runtime| async move {
        let key = SigningKey::new(RSA_1);
        let provider = static_key_provider(&key, "email");
        let token = key.sign(&json!({
            "iss": ISSUER, "aud": "audience", "sub": "user", "email": 123, "exp": unix(HOUR),
        }));

        let error = provider.authenticate(&runtime, &token).await.unwrap_err();

        assert!(
            matches!(&error, AuthError::Json(json) if json.is_data()),
            "{error}"
        );
    });
}

/// A token in the JWS JSON serialization can hold dots in a field that the
/// verifier ignores, which gives it a second segment that the verifier never
/// checked.
#[test]
fn test_oidc_provider_authenticate_reads_user_name_of_verified_token() {
    run(|runtime| async move {
        let key = SigningKey::new(RSA_1);
        let provider = static_key_provider(&key, DEFAULT_USER_NAME_CALM);
        let token = key.sign(&claims(ISSUER, "audience", "user"));
        let parts: Vec<&str> = token.split('.').collect();
        let other_payload = BASE64_URL.encode(json!({"iss": ISSUER, "sub": "admin"}).to_string());
        let json_token = json!({
            "protected": parts[0],
            "payload": parts[1],
            "signature": parts[2],
            "ignored": format!(".{other_payload}."),
        })
        .to_string();

        let user_name = provider.authenticate(&runtime, &json_token).await.unwrap();

        assert_eq!(user_name, "user");
    });
}

/// An issuer can publish a key that go-jose rejects, e.g. an RSA key over
/// 4096 bits during a rotation, next to the key that signs the tokens.
#[test]
fn test_oidc_provider_authenticate_ignores_unsupported_issuer_key() {
    run(|runtime| async move {
        let key = SigningKey::new(RSA_1);
        let mut oversized_modulus = vec![0; 513];
        oversized_modulus[0] = 1;
        oversized_modulus[512] = 1;
        let keys = vec![
            rsa_jwk("oversized", &oversized_modulus, &[1, 0, 1]),
            key.jwk("supported"),
        ];
        let issuer = HttpServer::issuer(&runtime, keys).await;
        let options = OidcOptions {
            issuers: HashMap::from([(issuer.url.clone(), issuer_config("audience", "", ""))]),
            ..OidcOptions::default()
        };
        let provider = OidcProvider::new(&runtime, &marshal(&options))
            .await
            .unwrap();
        let token = key.sign_with_header(
            json!({"kid": "supported"}),
            &claims(&issuer.url, "audience", "user"),
        );

        let user_name = provider.authenticate(&runtime, &token).await.unwrap();

        assert_eq!(user_name, "user");
    });
}

/// A verified token is not verified again until its cache entry expires, and
/// a rejected token is not cached. Go counts the checks of the signature; a
/// provider without its issuer can only answer from the cache.
#[test]
fn test_oidc_provider_authenticate_cache() {
    run(|runtime| async move {
        let key = SigningKey::new(RSA_1);
        let provider = static_key_provider(&key, DEFAULT_USER_NAME_CALM);

        let token = key.sign(&claims(ISSUER, "audience", "user"));
        for _ in 0..3 {
            let user_name = provider.authenticate(&runtime, &token).await.unwrap();
            assert_eq!(user_name, "user", "verified once");
        }
        let cached = OidcProvider {
            providers: HashMap::new(),
            ..provider.clone()
        };
        let user_name = cached.authenticate(&runtime, &token).await.unwrap();
        assert_eq!(user_name, "user", "verified once");

        let expiry = unix(30);
        let token =
            key.sign(&json!({"iss": ISSUER, "aud": "audience", "sub": "user", "exp": expiry}));
        provider.authenticate(&runtime, &token).await.unwrap();
        let now = runtime.system_time();
        let at_expiry = UNIX_EPOCH + Duration::from_secs(expiry as u64);
        assert!(
            provider.verified_tokens.get(&token, now).is_some(),
            "cached until the token expires"
        );
        assert!(
            provider.verified_tokens.get(&token, at_expiry).is_none(),
            "cached until the token expires"
        );

        let token = key.sign(&claims(ISSUER, "other-audience", "user"));
        for _ in 0..2 {
            let error = provider.authenticate(&runtime, &token).await.unwrap_err();
            assert!(
                error.is_unauthenticated(),
                "rejected token not cached: {error}"
            );
        }
        assert!(
            provider.verified_tokens.get(&token, now).is_none(),
            "rejected token not cached"
        );
    });
}

#[test]
fn test_oidc_provider_authenticate_rejects_expired_token() {
    run(|runtime| async move {
        let key = SigningKey::new(RSA_1);
        let provider = static_key_provider(&key, DEFAULT_USER_NAME_CALM);
        let token =
            key.sign(&json!({"iss": ISSUER, "aud": "audience", "sub": "user", "exp": unix(-60)}));

        let error = provider.authenticate(&runtime, &token).await.unwrap_err();

        assert!(
            error.to_string().contains("oidc: token is expired"),
            "{error}"
        );
    });
}

#[test]
fn test_oidc_provider_authenticate_rejects_token_of_another_key() {
    run(|runtime| async move {
        let key = SigningKey::new(RSA_1);
        let provider = static_key_provider(&key, DEFAULT_USER_NAME_CALM);
        let token = SigningKey::new(RSA_2).sign(&claims(ISSUER, "audience", "user"));

        let error = provider.authenticate(&runtime, &token).await.unwrap_err();

        let expected = "failed to verify signature: no public keys able to verify jwt";
        assert_eq!(error.to_string(), expected);
    });
}

#[test]
fn test_load_public_keys_from_file() {
    let dir = TempDir::new("oidc-keys");
    let rsa = SigningKey::new(RSA_1);
    let rsa_key = PublicKey::from_pkcs1(&rsa.pkcs1()).unwrap();
    let write = |name: &str, blocks: &[(&str, Vec<u8>)]| {
        let blocks: Vec<pem::Pem> = blocks
            .iter()
            .map(|(tag, contents)| pem::Pem::new(*tag, contents.clone()))
            .collect();
        dir.write(name, &pem::encode_many(&blocks))
    };

    let keys =
        load_public_keys_from_file(&write("rsa.pem", &[("PUBLIC KEY", rsa.pkix())])).unwrap();
    assert_eq!(keys, std::slice::from_ref(&rsa_key), "load RSA public key");

    let path = write("pkcs1.pem", &[("RSA PUBLIC KEY", rsa.pkcs1())]);
    let keys = load_public_keys_from_file(&path).unwrap();
    assert_eq!(
        keys,
        std::slice::from_ref(&rsa_key),
        "load PKCS1 RSA public key"
    );

    assert!(
        load_public_keys_from_file("/nonexistent/file.pem").is_err(),
        "file not found"
    );

    let ec = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
    let ec_key = PublicKey::P256(ec.public_key_raw().to_vec());
    let path = write(
        "ec.pem",
        &[(
            "EC PUBLIC KEY",
            rcgen::PublicKeyData::subject_public_key_info(&ec),
        )],
    );
    let keys = load_public_keys_from_file(&path).unwrap();
    assert_eq!(keys, std::slice::from_ref(&ec_key), "EC public key");

    let params = rcgen::CertificateParams::new(vec!["issuer".to_owned()]).unwrap();
    let certificate = params.self_signed(&ec).unwrap();
    let path = write("cert.pem", &[("CERTIFICATE", certificate.der().to_vec())]);
    let keys = load_public_keys_from_file(&path).unwrap();
    assert_eq!(keys, [ec_key], "certificate");

    let path = write(
        "skipped.pem",
        &[
            ("PRIVATE KEY", b"ignored".to_vec()),
            ("RSA PUBLIC KEY", rsa.pkcs1()),
        ],
    );
    let keys = load_public_keys_from_file(&path).unwrap();
    assert_eq!(keys, [rsa_key], "unrecognized blocks skipped");

    for block_type in [
        "PUBLIC KEY",
        "RSA PUBLIC KEY",
        "EC PUBLIC KEY",
        "CERTIFICATE",
    ] {
        let path = write("invalid.pem", &[(block_type, b"garbage".to_vec())]);
        let error = load_public_keys_from_file(&path).unwrap_err();
        let expected = format!("failed to parse {block_type} block");
        assert!(
            error.to_string().contains(&expected),
            "invalid {block_type}: {error}"
        );
    }

    let error = load_public_keys_from_file(&dir.write("empty.pem", "")).unwrap_err();
    assert!(error.is_invalid_argument(), "empty file: {error}");
}

/// The keys of a `SubjectPublicKeyInfo` of the other types that Go parses.
#[test]
fn test_public_key_from_pkix() {
    const ED25519: &[u8] = &[0x06, 0x03, 0x2b, 0x65, 0x70];
    let ed25519 = der(
        0x30,
        &[
            der(0x30, ED25519),
            der(0x03, &[&[0][..], &[7; 32]].concat()),
        ]
        .concat(),
    );
    assert_eq!(
        PublicKey::from_pkix(&ed25519).unwrap(),
        PublicKey::Ed25519(vec![7; 32])
    );

    const P384: &[u8] = &[
        0x06, 0x07, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01, 0x06, 0x05, 0x2b, 0x81, 0x04, 0x00,
        0x22,
    ];
    let point = [&[4][..], &[9; 96]].concat();
    let p384 = der(
        0x30,
        &[der(0x30, P384), der(0x03, &[&[0][..], &point].concat())].concat(),
    );
    assert_eq!(PublicKey::from_pkix(&p384).unwrap(), PublicKey::P384(point));
}

#[test]
fn test_setup_per_issuer_providers_defaults_user_name_claim() {
    run(|runtime| async move {
        let dir = TempDir::new("oidc-default-claim");
        let key_file = dir.write("key.pem", &SigningKey::new(RSA_1).public_pem());
        let mut provider = empty_provider();

        let issuers =
            HashMap::from([(ISSUER.to_owned(), issuer_config("audience", "", &key_file))]);
        setup_per_issuer_providers(&runtime, &mut provider, &issuers)
            .await
            .unwrap();

        assert_eq!(
            provider.providers[ISSUER].user_name_claim,
            DEFAULT_USER_NAME_CALM
        );
    });
}

const ISSUER: &str = "https://issuer.example.com";

fn run<F: Future<Output = ()>>(test: impl FnOnce(Runtime) -> F) {
    Runtime::block_on_compio(test).unwrap();
}

fn marshal(options: &OidcOptions) -> String {
    serde_json::to_string(options).unwrap()
}

fn issuer_config(audiences: &str, user_name_claim: &str, static_key_file: &str) -> IssuerConfig {
    IssuerConfig {
        allowed_audiences: audiences.to_owned(),
        user_name_claim: user_name_claim.to_owned(),
        static_key_file: static_key_file.to_owned(),
    }
}

fn claims(issuer: &str, audience: &str, subject: &str) -> Value {
    json!({
        "aud": [audience],
        "exp": unix(HOUR),
        "iss": issuer,
        "sub": subject,
        "iat": unix(0),
    })
}

fn empty_provider() -> OidcProvider {
    OidcProvider {
        user_name_claim: String::new(),
        allowed_audiences: HashSet::new(),
        providers: HashMap::new(),
        verified_tokens: TokenCache::default(),
    }
}

/// A provider of [`ISSUER`] with the static key of `key`, as Go's
/// `newStaticKeyOIDCProvider`.
fn static_key_provider(key: &SigningKey, user_name_claim: &str) -> OidcProvider {
    let public_key = PublicKey::from_pkcs1(&key.pkcs1()).unwrap();
    let provider = ProviderWithVerifier {
        verifier: IdTokenVerifier::with_static_keys(ISSUER, vec![public_key]),
        user_name_claim: user_name_claim.to_owned(),
        allowed_audiences: parse_allowed_audiences("audience"),
    };
    OidcProvider {
        providers: HashMap::from([(ISSUER.to_owned(), provider)]),
        ..empty_provider()
    }
}

/// An issuer that publishes the key that signs its tokens, as mockoidc.
struct Issuer {
    url: String,
    key: SigningKey,
    _server: HttpServer,
}

impl Issuer {
    async fn start(runtime: &Runtime, pem: &str) -> Issuer {
        let key = SigningKey::new(pem);
        let server = HttpServer::issuer(runtime, vec![key.jwk("key")]).await;
        Issuer {
            url: server.url.clone(),
            key,
            _server: server,
        }
    }
}

/// A server of HTTP/1.1 that answers each path with its body, and the others
/// with 404, as Go's `httptest`.
struct HttpServer {
    url: String,
    routes: Rc<RefCell<HashMap<String, String>>>,
    _serving: JoinHandle<()>,
}

impl HttpServer {
    async fn start(runtime: &Runtime) -> HttpServer {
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
        HttpServer {
            url,
            routes,
            _serving: serving,
        }
    }

    /// An issuer that publishes `keys`, as Go's `newJWKSIssuer`.
    async fn issuer(runtime: &Runtime, keys: Vec<Value>) -> HttpServer {
        let server = HttpServer::start(runtime).await;
        let discovery = json!({"issuer": server.url, "jwks_uri": format!("{}/keys", server.url)});
        let mut routes = server.routes.borrow_mut();
        routes.insert(
            "/.well-known/openid-configuration".to_owned(),
            discovery.to_string(),
        );
        routes.insert("/keys".to_owned(), json!({"keys": keys}).to_string());
        drop(routes);
        server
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
    let path = request.split(' ').nth(1).unwrap_or_default().to_owned();
    let body = routes.borrow().get(&path).cloned();
    let (status, body) = match body {
        Some(body) => ("200 OK", body),
        None => ("404 Not Found", "404 page not found\n".to_owned()),
    };
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(response.into_bytes()).await;
}
