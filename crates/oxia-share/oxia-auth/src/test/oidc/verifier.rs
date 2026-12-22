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

use ring::rand::SystemRandom;
use ring::signature::{
    ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, Ed25519KeyPair, KeyPair, RSA_PKCS1_SHA256,
    RSA_PSS_SHA256,
};
use serde_json::json;

use super::*;
use crate::tests::{HOUR, RSA_1, SigningKey, b64, token, unix};

const ISSUER: &str = "https://issuer.example.com";

#[test]
fn test_id_token_verifier_verify_with_keys() {
    let key = SigningKey::new(RSA_1);
    let (ec, _) = ecdsa();
    let keys = vec![
        DecodingKey::from_ed_der(&[1; 31]),
        DecodingKey::from_ec_der(ec.public_key().as_ref()),
        DecodingKey::from_rsa_der(&key.pkcs1()),
    ];
    let verifier = IdTokenVerifier::from_keys(ISSUER, &audiences(), keys);
    let claims = claims();

    let token = verifier.verify(&key.sign(&claims)).unwrap();

    assert_eq!(token.claims["sub"], "subject");
    let expiry = token.expiry.duration_since(UNIX_EPOCH).unwrap().as_secs();
    assert_eq!(claims["exp"], expiry);
}

#[test]
fn test_id_token_verifier_verify_with_jwk_set() {
    let rsa = SigningKey::new(RSA_1);
    let (ec, rng) = ecdsa();
    let ed =
        Ed25519KeyPair::from_pkcs8(Ed25519KeyPair::generate_pkcs8(&rng).unwrap().as_ref()).unwrap();
    let point = ec.public_key().as_ref();
    let ec_jwk = json!({
        "kty": "EC", "crv": "P-256", "kid": "ec",
        "x": b64(&point[1..33]), "y": b64(&point[33..]),
    });
    let ed_jwk = |x: &[u8]| json!({"kty": "OKP", "crv": "Ed25519", "x": b64(x)});
    let jwk_set = json!({"keys": [
        rsa.jwk("other"),
        ec_jwk,
        ed_jwk(&[1; 31]),
        ed_jwk(ed.public_key().as_ref()),
        rsa.jwk("rsa"),
        {"kty": "oct", "k": ""},
    ]});
    let jwk_set: JwkSet = serde_json::from_value(jwk_set).unwrap();
    let verifier = IdTokenVerifier::from_jwk_set(ISSUER, &audiences(), &jwk_set);
    let payload = claims().to_string();

    let es256 = token(
        &json!({"alg": "ES256", "kid": "ec"}),
        payload.as_bytes(),
        |input| ec.sign(&rng, input).unwrap().as_ref().to_vec(),
    );
    let eddsa = token(&json!({"alg": "EdDSA"}), payload.as_bytes(), |input| {
        ed.sign(input).as_ref().to_vec()
    });
    let ps256 = |kid: &str| {
        let header = json!({"alg": "PS256", "kid": kid});
        rsa.sign_with(&RSA_PSS_SHA256, &header, payload.as_bytes())
    };
    for token in [es256, eddsa, ps256("rsa")] {
        verifier.verify(&token).unwrap();
    }

    let error = verifier.verify(&ps256("missing")).unwrap_err();
    assert_eq!(error.to_string(), "oidc: no key able to verify the token");
}

/// A key of a JWK set without a key id verifies the tokens without one, and
/// not a token that names a key id, which the keys don't have, as go-oidc's
/// remote key set tries them: such a token makes the issuer's keys fetched
/// again. A static key verifies any token, as go-oidc's static key set. Not in
/// the Go tests.
#[test]
fn test_id_token_verifier_key_without_id() {
    let key = SigningKey::new(RSA_1);
    let mut jwk = key.jwk("");
    jwk.as_object_mut().unwrap().remove("kid");
    let remote = |jwk: Value| {
        let jwk_set: JwkSet = serde_json::from_value(json!({"keys": [jwk]})).unwrap();
        IdTokenVerifier::from_jwk_set(ISSUER, &audiences(), &jwk_set)
    };
    let (remote, with_id) = (remote(jwk), remote(key.jwk("rsa")));
    let rsa = vec![DecodingKey::from_rsa_der(&key.pkcs1())];
    let static_keys = IdTokenVerifier::from_keys(ISSUER, &audiences(), rsa);
    let payload = claims().to_string();
    let sign = |kid: Option<&str>| {
        let mut header = json!({"alg": "RS256"});
        if let Some(kid) = kid {
            header["kid"] = Value::from(kid);
        }
        key.sign_with(&RSA_PKCS1_SHA256, &header, payload.as_bytes())
    };

    // An empty key id is none
    for kid in [None, Some("")] {
        for verifier in [&remote, &with_id] {
            assert!(verifier.has_key(kid));
            verifier.verify(&sign(kid)).unwrap();
        }
    }
    for verifier in [&remote, &with_id] {
        assert!(!verifier.has_key(Some("new")));
        let error = verifier.verify(&sign(Some("new"))).unwrap_err();
        assert_eq!(error.to_string(), "oidc: no key able to verify the token");
    }
    for kid in [None, Some("new")] {
        assert!(static_keys.has_key(kid));
        static_keys.verify(&sign(kid)).unwrap();
    }
}

#[test]
fn test_id_token_verifier_verify_errors() {
    let key = SigningKey::new(RSA_1);
    let verifier = IdTokenVerifier::from_keys(
        ISSUER,
        &audiences(),
        vec![DecodingKey::from_rsa_der(&key.pkcs1())],
    );
    let with = |name: &str, value: Value| {
        let mut claims = claims();
        claims[name] = value;
        key.sign(&claims)
    };
    let without = |name: &str| {
        let mut claims = claims();
        claims.as_object_mut().unwrap().remove(name);
        key.sign(&claims)
    };
    let hs256 = token(&json!({"alg": "HS256"}), b"{}", |_| b"sig".to_vec());

    let cases = [
        ("a.b".to_owned(), "oidc: InvalidToken"),
        (hs256, "oidc: unsupported signature algorithm HS256"),
        (
            key.sign_with(&RSA_PKCS1_SHA256, &json!({"alg": "RS256"}), b"claims"),
            "oidc: JSON error: expected value",
        ),
        (
            with("iss", json!("https://other.example.com")),
            "oidc: InvalidIssuer",
        ),
        (without("iss"), "oidc: Missing required claim: iss"),
        (without("aud"), "oidc: Missing required claim: aud"),
        (without("exp"), "oidc: Missing required claim: exp"),
        (with("exp", json!(unix(-HOUR))), "oidc: ExpiredSignature"),
        // Past the time that a clock holds, which Go's wraps to the past
        (with("exp", json!(i64::MAX)), "oidc: ExpiredSignature"),
        (with("exp", json!(u64::MAX)), "oidc: ExpiredSignature"),
        (with("nbf", json!(unix(HOUR))), "oidc: ImmatureSignature"),
    ];
    for (raw, expected) in cases {
        let error = verifier.verify(&raw).unwrap_err();
        assert!(matches!(error, AuthError::Verify(_)), "{error}");
        assert!(error.to_string().starts_with(expected), "{error}");
    }

    let error = verifier.verify(&with("aud", json!("other"))).unwrap_err();
    assert!(matches!(error, AuthError::Unauthenticated(_)), "{error}");
    assert_eq!(error.to_string(), "forbidden audience: unauthenticated");
}

#[test]
fn test_id_token_verifier_verify_takes_one_allowed_audience() {
    let key = SigningKey::new(RSA_1);
    let audiences = ["other".to_owned(), "audience".to_owned()];
    let verifier = IdTokenVerifier::from_keys(
        ISSUER,
        &audiences,
        vec![DecodingKey::from_rsa_der(&key.pkcs1())],
    );
    let mut claims = claims();
    for audience in [json!("audience"), json!(["third", "audience"])] {
        claims["aud"] = audience;
        verifier.verify(&key.sign(&claims)).unwrap();
    }
}

fn audiences() -> Vec<String> {
    vec!["audience".to_owned()]
}

fn claims() -> Value {
    json!({
        "aud": ["audience"],
        "exp": unix(HOUR),
        "iss": ISSUER,
        "sub": "subject",
        "iat": unix(0),
    })
}

fn ecdsa() -> (EcdsaKeyPair, SystemRandom) {
    let rng = SystemRandom::new();
    let algorithm = &ECDSA_P256_SHA256_FIXED_SIGNING;
    let pkcs8 = EcdsaKeyPair::generate_pkcs8(algorithm, &rng).unwrap();
    let pair = EcdsaKeyPair::from_pkcs8(algorithm, pkcs8.as_ref(), &rng).unwrap();
    (pair, rng)
}
