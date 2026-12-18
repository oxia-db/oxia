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

use compio::io::{AsyncRead, AsyncWriteExt};
use compio::net::TcpListener;
use oxia_runtime::JoinHandle;
use ring::rand::SystemRandom;
use ring::signature::{
    ECDSA_P256_SHA256_FIXED_SIGNING, ECDSA_P384_SHA384_FIXED_SIGNING, EcdsaKeyPair,
    EcdsaSigningAlgorithm, Ed25519KeyPair, KeyPair, RSA_PKCS1_SHA256, RSA_PKCS1_SHA384,
    RSA_PKCS1_SHA512, RSA_PSS_SHA256, RSA_PSS_SHA384, RSA_PSS_SHA512, RsaEncoding, RsaKeyPair,
};
use serde_json::json;

use super::*;
use crate::rpc::auth::tests::{HOUR, RSA_1, SigningKey, der, unix};

const ISSUER: &str = "https://issuer.example.com";

#[test]
fn test_algorithm_names() {
    for alg in Algorithm::ALL {
        assert_eq!(Algorithm::from_name(alg.name()), Some(alg));
    }
    assert_eq!(Algorithm::from_name("HS256"), None);
}

#[test]
fn test_public_key_from_pkix_errors() {
    const EC: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01];
    let spki = |algorithm: &[&[u8]], bits: &[u8]| {
        let algorithm: Vec<u8> = algorithm.iter().flat_map(|oid| der(TAG_OID, oid)).collect();
        der(
            TAG_SEQUENCE,
            &[der(TAG_SEQUENCE, &algorithm), der(TAG_BIT_STRING, bits)].concat(),
        )
    };
    let point = |len: usize| [&[0][..], &[4], &vec![9; len - 1]].concat();

    let p521 = spki(&[EC, OID_P521], &point(133));
    assert_eq!(
        PublicKey::from_pkix(&p521).unwrap(),
        PublicKey::P521(point(133)[1..].to_vec())
    );
    let cases: [(Vec<u8>, &str); 6] = [
        (spki(&[EC, OID_P256], &[1, 4]), "invalid bit string"),
        (
            spki(&[EC, OID_P256], &point(64)),
            "invalid elliptic curve point",
        ),
        (
            spki(&[EC, &[0x2b, 0x81, 0x04, 0x00, 0x0a]], &point(65)),
            "unsupported elliptic curve",
        ),
        (spki(&[OID_ED25519], &[0, 7]), "invalid Ed25519 public key"),
        (
            spki(&[&[0x2a, 0x03]], &[0, 7]),
            "unknown public key algorithm",
        ),
        (
            der(TAG_INTEGER, &[1]),
            "unexpected DER tag 0x02, expected 0x30",
        ),
    ];
    for (der, expected) in cases {
        assert_eq!(PublicKey::from_pkix(&der).unwrap_err(), expected);
    }
}

#[test]
fn test_public_key_from_pkcs1_errors() {
    let key = |n: &[u8]| {
        der(
            TAG_SEQUENCE,
            &[der(TAG_INTEGER, n), der(TAG_INTEGER, &[1, 0, 1])].concat(),
        )
    };
    assert_eq!(
        PublicKey::from_pkcs1(&key(&[])).unwrap_err(),
        "empty integer"
    );
    assert_eq!(
        PublicKey::from_pkcs1(&key(&[0x80])).unwrap_err(),
        "negative integer"
    );
    assert_eq!(
        PublicKey::from_pkcs1(&[TAG_SEQUENCE, 0x85, 0, 0, 0, 0, 1]).unwrap_err(),
        "unsupported DER length"
    );
    assert_eq!(
        PublicKey::from_pkcs1(&[TAG_SEQUENCE, 0x82, 1]).unwrap_err(),
        "truncated DER"
    );
}

#[test]
fn test_public_key_from_certificate() {
    let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
    let params = rcgen::CertificateParams::new(vec!["issuer".to_owned()]).unwrap();
    let certificate = params.self_signed(&key).unwrap();
    assert_eq!(
        PublicKey::from_certificate(certificate.der()).unwrap(),
        PublicKey::Ed25519(key.public_key_raw().to_vec())
    );

    // A certificate without a version, whose key isn't a sequence
    let fields: Vec<u8> = (0..6).flat_map(|_| der(TAG_INTEGER, &[1])).collect();
    let certificate = der(TAG_SEQUENCE, &der(TAG_SEQUENCE, &fields));
    assert_eq!(
        PublicKey::from_certificate(&certificate).unwrap_err(),
        "malformed subject public key info"
    );
}

/// Each algorithm verifies the signatures of its keys, and no other.
#[test]
fn test_public_key_verify() {
    let message = b"message";
    let rng = SystemRandom::new();
    let rsa = RsaKeyPair::from_pkcs8(pem::parse(RSA_1).unwrap().contents()).unwrap();
    let rsa_key = PublicKey::from_pkcs1(rsa.public().as_ref()).unwrap();
    let rsa_sign = |encoding: &'static dyn RsaEncoding| {
        let mut signature = vec![0; rsa.public().modulus_len()];
        rsa.sign(encoding, &rng, message, &mut signature).unwrap();
        signature
    };
    let ecdsa = |algorithm: &'static EcdsaSigningAlgorithm| {
        let pkcs8 = EcdsaKeyPair::generate_pkcs8(algorithm, &rng).unwrap();
        let pair = EcdsaKeyPair::from_pkcs8(algorithm, pkcs8.as_ref(), &rng).unwrap();
        let signature = pair.sign(&rng, message).unwrap().as_ref().to_vec();
        (pair.public_key().as_ref().to_vec(), signature)
    };
    let (p256, p256_signature) = ecdsa(&ECDSA_P256_SHA256_FIXED_SIGNING);
    let (p384, p384_signature) = ecdsa(&ECDSA_P384_SHA384_FIXED_SIGNING);
    let ed25519 =
        Ed25519KeyPair::from_pkcs8(Ed25519KeyPair::generate_pkcs8(&rng).unwrap().as_ref()).unwrap();
    let cases = [
        (
            rsa_key.clone(),
            Algorithm::Rs256,
            rsa_sign(&RSA_PKCS1_SHA256),
        ),
        (
            rsa_key.clone(),
            Algorithm::Rs384,
            rsa_sign(&RSA_PKCS1_SHA384),
        ),
        (
            rsa_key.clone(),
            Algorithm::Rs512,
            rsa_sign(&RSA_PKCS1_SHA512),
        ),
        (rsa_key.clone(), Algorithm::Ps256, rsa_sign(&RSA_PSS_SHA256)),
        (rsa_key.clone(), Algorithm::Ps384, rsa_sign(&RSA_PSS_SHA384)),
        (rsa_key.clone(), Algorithm::Ps512, rsa_sign(&RSA_PSS_SHA512)),
        (PublicKey::P256(p256), Algorithm::Es256, p256_signature),
        (PublicKey::P384(p384), Algorithm::Es384, p384_signature),
        (
            PublicKey::Ed25519(ed25519.public_key().as_ref().to_vec()),
            Algorithm::EdDsa,
            ed25519.sign(message).as_ref().to_vec(),
        ),
    ];
    for (key, alg, signature) in cases {
        assert!(key.verify(alg, message, &signature), "{alg:?}");
        assert!(!key.verify(alg, b"another message", &signature), "{alg:?}");
        // ring has no ES512
        assert!(
            !key.verify(Algorithm::Es512, message, &signature),
            "{alg:?}"
        );
    }
}

#[test]
fn test_jwk_parse() {
    let b64 = |bytes: &[u8]| BASE64_URL.encode(bytes);
    let ec = |crv: &str, size: usize| json!({"kty": "EC", "kid": "ec", "crv": crv, "x": b64(&vec![1; size]), "y": b64(&vec![2; size])});
    let point = |size: usize| [&[4][..], &vec![1; size], &vec![2; size]].concat();
    let parsed = |jwk: Value| Jwk::parse(&jwk).unwrap().map(|jwk| jwk.key);

    assert_eq!(parsed(ec("P-256", 32)), Some(PublicKey::P256(point(32))));
    assert_eq!(parsed(ec("P-384", 48)), Some(PublicKey::P384(point(48))));
    assert_eq!(parsed(ec("P-521", 66)), Some(PublicKey::P521(point(66))));
    let ed25519 = json!({"kty": "OKP", "crv": "Ed25519", "x": b64(&[3; 32])});
    assert_eq!(parsed(ed25519), Some(PublicKey::Ed25519(vec![3; 32])));

    // The keys that go-jose doesn't support
    for jwk in [
        ec("P-192", 24),
        json!({"kty": "OKP", "crv": "X25519", "x": b64(&[3; 32])}),
        json!({"kty": "oct", "k": b64(b"secret")}),
        json!({"kty": "RSA", "n": b64(&[0xff; 513]), "e": b64(&[1, 0, 1])}),
    ] {
        assert_eq!(parsed(jwk.clone()), None, "{jwk}");
    }
    // An empty modulus has no bits
    let empty = json!({"kty": "RSA", "n": "", "e": b64(&[1, 0, 1])});
    assert_eq!(
        parsed(empty),
        Some(PublicKey::Rsa {
            n: Vec::new(),
            e: vec![1, 0, 1]
        })
    );

    let cases = [
        (
            json!("key"),
            "invalid type: string \"key\", expected struct Raw",
        ),
        (
            json!({"kty": "RSA", "e": "AQAB"}),
            "go-jose/go-jose: invalid JWK, missing n",
        ),
        (
            json!({"kty": "RSA", "n": "!", "e": "AQAB"}),
            "go-jose/go-jose: invalid n: Invalid symbol 33, offset 0.",
        ),
        (
            ec("P-256", 31),
            "go-jose/go-jose: invalid EC key, wrong length",
        ),
        (
            json!({"kty": "OKP", "crv": "Ed25519", "x": b64(&[3; 31])}),
            "go-jose/go-jose: invalid Ed25519 key",
        ),
    ];
    for (jwk, expected) in cases {
        assert_eq!(Jwk::parse(&jwk).unwrap_err(), expected, "{jwk}");
    }
}

#[test]
fn test_jws_parse_compact() {
    let header = |header: Value| BASE64_URL.encode(header.to_string());
    let rs256 = header(json!({"alg": "RS256", "kid": "key"}));
    let jws = Jws::parse(&format!(" {rs256}.cGF5bG9hZA.c2ln"), &[Algorithm::Rs256]).unwrap();
    assert_eq!(jws.alg, Algorithm::Rs256);
    assert_eq!(jws.key_id, "key");
    assert_eq!(jws.payload().unwrap(), b"payload");
    assert_eq!(jws.signature, b"sig");

    let cases = [
        ("a.b".to_owned(), "go-jose/go-jose: compact JWS format must have three parts".to_owned()),
        (
            "!.b.c".to_owned(),
            "illegal base64 data in protected header: Invalid symbol 33, offset 0.".to_owned(),
        ),
        (
            format!("{}.b.c", BASE64_URL.encode("[")),
            "invalid type: sequence, expected a map at line 1 column 0".to_owned(),
        ),
        // No header: no algorithm
        (
            ".b.c".to_owned(),
            r#"go-jose/go-jose: unexpected signature algorithm ""; expected ["RS256", "ES256"]"#
                .to_owned(),
        ),
        (
            format!("{}.b.c", header(json!({"alg": "PS256"}))),
            r#"go-jose/go-jose: unexpected signature algorithm "PS256"; expected ["RS256", "ES256"]"#
                .to_owned(),
        ),
        (
            format!("{rs256}.b.!"),
            "illegal base64 data in signature: Invalid symbol 33, offset 0.".to_owned(),
        ),
    ];
    for (raw, expected) in cases {
        let error = Jws::parse(&raw, &[Algorithm::Rs256, Algorithm::Es256]).unwrap_err();
        assert_eq!(error, expected, "{raw}");
    }

    let jws = Jws::parse(&format!("{rs256}.!.c2ln"), &[Algorithm::Rs256]).unwrap();
    assert_eq!(
        jws.payload().unwrap_err(),
        "illegal base64 data in payload: Invalid symbol 33, offset 0."
    );
}

#[test]
fn test_jws_parse_json() {
    let protected = BASE64_URL.encode(json!({"alg": "RS256"}).to_string());
    // Flattened, with an unprotected header, which doesn't override the
    // protected one
    let flattened = json!({
        "payload": "cGF5bG9hZA",
        "protected": protected,
        "header": {"kid": "key", "alg": "ES256"},
        "signature": "c2ln",
    });
    let jws = Jws::parse(&flattened.to_string(), &[Algorithm::Rs256]).unwrap();
    assert_eq!((jws.alg, jws.key_id.as_str()), (Algorithm::Rs256, "key"));
    assert_eq!(jws.signing_input, format!("{protected}.cGF5bG9hZA"));

    let signature = json!({"protected": protected, "signature": "c2ln"});
    let general = json!({"payload": "cGF5bG9hZA", "signatures": [signature]});
    let jws = Jws::parse(&general.to_string(), &[Algorithm::Rs256]).unwrap();
    assert_eq!(jws.signature, b"sig");

    let cases = [
        (
            json!({"payload": "cGF5bG9hZA", "signatures": []}),
            NOT_SIGNED,
        ),
        (
            json!({"payload": "cGF5bG9hZA", "signatures": [signature, signature]}),
            MULTIPLE_SIGNATURES,
        ),
        (json!({"payload": "cGF5bG9hZA"}), NOT_SIGNED),
        (
            json!({"payload": 1, "signature": "c2ln"}),
            "invalid type: integer `1`, expected a string at line 1 column 12",
        ),
    ];
    for (raw, expected) in cases {
        let error = Jws::parse(&raw.to_string(), &[Algorithm::Rs256]).unwrap_err();
        assert_eq!(error, expected, "{raw}");
    }
}

#[test]
fn test_id_token_verifier_verify_errors() {
    run(|runtime| async move {
        let key = SigningKey::new(RSA_1);
        let verifier = IdTokenVerifier::with_static_keys(
            ISSUER,
            vec![PublicKey::from_pkcs1(&key.pkcs1()).unwrap()],
        );
        let verify = |raw: String| {
            let verifier = verifier.clone();
            let runtime = runtime.clone();
            async move {
                verifier
                    .verify(&runtime, &raw)
                    .await
                    .unwrap_err()
                    .to_string()
            }
        };
        let valid = || claims(ISSUER);
        let with = |name: &str, value: Value| {
            let mut claims = valid();
            claims[name] = value;
            key.sign(&claims)
        };

        let general = json!({"payload": "e30", "signatures": []});
        assert_eq!(verify(general.to_string()).await, NOT_SIGNED);
        let signature = json!({"protected": "e30", "signature": "c2ln"});
        let multiple = json!({"payload": "e30", "signatures": [signature, signature]});
        assert_eq!(verify(multiple.to_string()).await, MULTIPLE_SIGNATURES);
        assert_eq!(
            verify("a.b".to_owned()).await,
            "oidc: malformed jwt: go-jose/go-jose: compact JWS format must have three parts"
        );

        let cases = [
            (
                with("_claim_names", json!({"groups": ""})),
                "oidc: failed to obtain source from claim name",
            ),
            (
                with("_claim_names", json!({"groups": "src1"})),
                "oidc: source does not exist",
            ),
            (
                with("iss", json!("https://other.example.com")),
                "oidc: id token issued by a different provider, expected \
                 \"https://issuer.example.com\" got \"https://other.example.com\"",
            ),
            (
                with("nbf", json!(unix(HOUR))),
                "oidc: current time is before the nbf (not before) time",
            ),
            (
                with("exp", Value::Null),
                "oidc: token is expired (Token Expiry: 0)",
            ),
            (
                with("iat", json!("now")),
                "oidc: failed to unmarshal claims: invalid type: string \"now\", expected a \
                 JSON number",
            ),
        ];
        for (raw, expected) in cases {
            let error = verify(raw).await;
            assert!(error.contains(expected), "{error}");
        }
    });
}

/// The claims that go-oidc reads in their other forms.
#[test]
fn test_id_token_verifier_verify_claims() {
    run(|runtime| async move {
        let key = SigningKey::new(RSA_1);
        let google = "https://accounts.google.com";
        let verifier = IdTokenVerifier::with_static_keys(
            google,
            vec![PublicKey::from_pkcs1(&key.pkcs1()).unwrap()],
        );
        let mut claims = claims("accounts.google.com");
        claims["aud"] = Value::Null;
        claims["exp"] = json!(unix(HOUR) as f64 + 0.5);
        claims["iat"] = json!(-5);
        claims["nbf"] = Value::Null;
        claims["_claim_names"] = json!({"groups": "src1"});
        claims["_claim_sources"] = json!({"src1": {"endpoint": "https://example.com"}});
        let token = verifier.verify(&runtime, &key.sign(&claims)).await.unwrap();
        assert!(token.audience.is_empty());
        let expiry = token.expiry.duration_since(UNIX_EPOCH).unwrap().as_secs();
        assert_eq!(expiry as i64, unix(HOUR));
    });
}

/// The keys of a remote key set: fetched when a token needs one that isn't
/// cached, without those of an algorithm that go-jose doesn't know.
#[test]
fn test_remote_key_set_verify() {
    run(|runtime| async move {
        let key = SigningKey::new(RSA_1);
        let server = Server::start(&runtime).await;
        let unknown = json!({"kty": "RSA", "alg": "HS256", "n": "AQAB", "e": "AQAB"});
        let keys = json!({"keys": [unknown, key.jwk("key")]});
        server.route("/keys", ok(&keys.to_string()));
        let verifier = provider(&server, &["ES256", "RS256", "HS256"]).verifier();
        assert_eq!(
            verifier.supported_signing_algs,
            [Algorithm::Es256, Algorithm::Rs256]
        );

        let token = key.sign(&claims(&server.url));
        verifier.verify(&runtime, &token).await.unwrap();
        // From the cache
        server.route("/keys", not_found());
        verifier.verify(&runtime, &token).await.unwrap();
        let KeySet::Remote(remote) = &verifier.key_set else {
            panic!("remote keys")
        };
        assert_eq!(remote.cached_keys.borrow().len(), 1);
    });
}

#[test]
fn test_remote_key_set_verify_errors() {
    run(|runtime| async move {
        let key = SigningKey::new(RSA_1);
        let server = Server::start(&runtime).await;
        let verifier = provider(&server, &[]).verifier();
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
            (
                ok(&json!({"keys": [{"kty": "RSA", "e": "AQAB"}]}).to_string()),
                "fetching keys oidc: failed to decode keys: go-jose/go-jose: invalid JWK, \
                 missing n",
            ),
            (ok(r#"{"keys": []}"#), "failed to verify id token signature"),
        ];
        for (response, expected) in cases {
            server.route("/keys", response);
            let error = verifier.verify(&runtime, &token).await.unwrap_err();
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
        assert_eq!(
            provider.verifier().supported_signing_algs,
            [Algorithm::Ps256]
        );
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

        // A redirect without its location is the answer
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
            // A server that closes the connection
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

        // TLS to a server that doesn't speak it
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("https://{}/keys", listener.local_addr().unwrap());
        let _serving = runtime.spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let _ = stream.write_all(ok("not TLS").into_bytes()).await;
        });
        let error = get(&runtime, &url, false).await.unwrap_err();
        assert!(error.contains("tls: "), "{error}");

        // A port that nothing listens on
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

/// The provider of `server`, with the algorithms `algorithms` in its
/// discovery document.
fn provider(server: &Server, algorithms: &[&str]) -> Provider {
    Provider {
        issuer: server.url.clone(),
        jwks_url: format!("{}/keys", server.url),
        algorithms: algorithms
            .iter()
            .filter_map(|alg| Algorithm::from_name(alg))
            .collect(),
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
