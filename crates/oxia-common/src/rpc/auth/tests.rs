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

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use ring::rand::SystemRandom;
use ring::signature::{RSA_PKCS1_SHA256, RsaEncoding, RsaKeyPair};
use serde_json::{Value, json};

use super::*;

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
    let options = AuthOptions {
        provider: "ldap".to_owned(),
        ..AuthOptions::default()
    };

    let provider = Runtime::block_on_compio(|runtime| async move {
        new_authentication_provider(&runtime, &options).await
    })
    .unwrap();

    let error = provider.unwrap_err();
    assert!(matches!(error, AuthError::NotImplemented), "{error}");
}

/// The keys of the tests, which Go's tests generate: ring makes no RSA key.
pub(crate) const RSA_1: &str = include_str!("testdata/rsa-1.pem");
pub(crate) const RSA_2: &str = include_str!("testdata/rsa-2.pem");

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

    /// The public key, as a `SubjectPublicKeyInfo` in DER.
    pub(crate) fn pkix(&self) -> Vec<u8> {
        const RSA_ENCRYPTION: &[u8] = &[
            0x06, 0x09, 0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x01, 0x05, 0x00,
        ];
        let algorithm = der(0x30, RSA_ENCRYPTION);
        let key = der(0x03, &[&[0][..], &self.pkcs1()].concat());
        der(0x30, &[algorithm, key].concat())
    }

    /// The public key, in PEM, as Go's tests write it.
    pub(crate) fn public_pem(&self) -> String {
        pem::encode(&pem::Pem::new("PUBLIC KEY", self.pkix()))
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

/// An RSA key of `kid`, as Go's `rsaJWK`.
pub(crate) fn rsa_jwk(kid: &str, n: &[u8], e: &[u8]) -> Value {
    json!({
        "kty": "RSA",
        "alg": "RS256",
        "use": "sig",
        "kid": kid,
        "n": b64(n),
        "e": b64(e),
    })
}

/// A DER element of `tag`.
pub(crate) fn der(tag: u8, contents: &[u8]) -> Vec<u8> {
    let len = contents.len();
    let mut element = vec![tag];
    match len {
        0..0x80 => element.push(len as u8),
        0x80..0x100 => element.extend([0x81, len as u8]),
        _ => element.extend([0x82, (len >> 8) as u8, len as u8]),
    }
    element.extend_from_slice(contents);
    element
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
