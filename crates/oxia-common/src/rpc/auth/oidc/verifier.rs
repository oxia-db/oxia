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

//! What Go's `oidc.go` takes from go-oidc and go-jose: the verifier of an
//! issuer's tokens, its static or remote keys, the discovery document of an
//! issuer, and the checks of a JWS, on ring.
//!
//! As go-jose, it reads a JWS in its compact form, or in its JSON one, and
//! checks the RS, PS, ES and EdDSA algorithms, but for ES512, which ring
//! lacks. As go-oidc, a verifier takes the algorithms of the issuer's
//! discovery document, else RS256 alone. The keys of an issuer are fetched
//! over HTTP/1.1 or HTTPS, with the certificates of the system, through no
//! proxy.

use std::cell::RefCell;
use std::collections::HashMap;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll, ready};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::alphabet::URL_SAFE;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use bytes::Bytes;
use compio::net::TcpStream;
use compio_tls::TlsConnector;
use compio_tls::rustls::ClientConfig;
use http::header::{CACHE_CONTROL, HOST, LOCATION, USER_AGENT};
use http::{Request, StatusCode, Uri};
use http_body_util::{BodyExt, Empty};
use oxia_runtime::Runtime;
use ring::signature::{self, RsaPublicKeyComponents, UnparsedPublicKey};
use serde::Deserialize;
use serde_json::{Map, Value};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use super::super::AuthError;
use crate::rpc::tcp::{self, TcpIo, TlsIo};
use crate::security::ClientTlsConfig;

/// Go's `base64.RawURLEncoding`: the URL's alphabet, without padding, and
/// lenient on the bits after the last byte.
pub(in crate::rpc::auth) const BASE64_URL: GeneralPurpose = GeneralPurpose::new(
    &URL_SAFE,
    GeneralPurposeConfig::new()
        .with_encode_padding(false)
        .with_decode_padding_mode(DecodePaddingMode::RequireNone)
        .with_decode_allow_trailing_bits(true),
);

/// How long a fetch takes at most: the timeout of Go's HTTP client.
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);

/// The redirects that a fetch follows at most, as Go's HTTP client.
const MAX_REDIRECTS: usize = 10;

/// The largest modulus of an RSA key of a key set: go-jose's
/// `MaxRSAModulusBits`.
const MAX_RSA_MODULUS_BITS: usize = 4096;

/// How far in the future a token's `nbf` may be: go-oidc's leeway.
const NOT_BEFORE_LEEWAY: Duration = Duration::from_secs(5 * 60);

/// The algorithms of a JWS's signature, as go-jose names them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::rpc::auth) enum Algorithm {
    Rs256,
    Rs384,
    Rs512,
    Es256,
    Es384,
    Es512,
    Ps256,
    Ps384,
    Ps512,
    EdDsa,
}

impl Algorithm {
    const ALL: [Algorithm; 10] = [
        Algorithm::Rs256,
        Algorithm::Rs384,
        Algorithm::Rs512,
        Algorithm::Es256,
        Algorithm::Es384,
        Algorithm::Es512,
        Algorithm::Ps256,
        Algorithm::Ps384,
        Algorithm::Ps512,
        Algorithm::EdDsa,
    ];

    fn name(self) -> &'static str {
        match self {
            Algorithm::Rs256 => "RS256",
            Algorithm::Rs384 => "RS384",
            Algorithm::Rs512 => "RS512",
            Algorithm::Es256 => "ES256",
            Algorithm::Es384 => "ES384",
            Algorithm::Es512 => "ES512",
            Algorithm::Ps256 => "PS256",
            Algorithm::Ps384 => "PS384",
            Algorithm::Ps512 => "PS512",
            Algorithm::EdDsa => "EdDSA",
        }
    }

    fn from_name(name: &str) -> Option<Algorithm> {
        Algorithm::ALL.into_iter().find(|alg| alg.name() == name)
    }
}

/// A public key that verifies the signatures of tokens.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::rpc::auth) enum PublicKey {
    /// An RSA key: its modulus and exponent, big-endian, without leading
    /// zeros.
    Rsa { n: Vec<u8>, e: Vec<u8> },
    /// An ECDSA key on P-256, as its uncompressed point.
    P256(Vec<u8>),
    /// An ECDSA key on P-384, as its uncompressed point.
    P384(Vec<u8>),
    /// An ECDSA key on P-521, which Go takes, and ring can't verify with.
    P521(Vec<u8>),
    /// An Ed25519 key.
    Ed25519(Vec<u8>),
}

const OID_RSA_ENCRYPTION: &[u8] = &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x01];
const OID_EC_PUBLIC_KEY: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01];
const OID_P256: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07];
const OID_P384: &[u8] = &[0x2b, 0x81, 0x04, 0x00, 0x22];
const OID_P521: &[u8] = &[0x2b, 0x81, 0x04, 0x00, 0x23];
const OID_ED25519: &[u8] = &[0x2b, 0x65, 0x70];

const TAG_INTEGER: u8 = 0x02;
const TAG_BIT_STRING: u8 = 0x03;
const TAG_OID: u8 = 0x06;
const TAG_SEQUENCE: u8 = 0x30;
const TAG_VERSION: u8 = 0xa0;

impl PublicKey {
    /// The key of a DER `SubjectPublicKeyInfo`, as Go's `ParsePKIXPublicKey`.
    pub(in crate::rpc::auth) fn from_pkix(der: &[u8]) -> Result<PublicKey, String> {
        let mut spki = Der::new(der).sequence()?;
        let mut algorithm = spki.sequence()?;
        let oid = algorithm.expect(TAG_OID)?;
        let bits = spki.expect(TAG_BIT_STRING)?;
        let key = match bits.split_first() {
            Some((0, key)) => key,
            _ => return Err("invalid bit string".to_owned()),
        };
        match oid {
            OID_RSA_ENCRYPTION => PublicKey::from_pkcs1(key),
            OID_EC_PUBLIC_KEY => {
                let curve = algorithm.expect(TAG_OID)?;
                let point = key.to_vec();
                match curve {
                    OID_P256 if point.len() == 65 => Ok(PublicKey::P256(point)),
                    OID_P384 if point.len() == 97 => Ok(PublicKey::P384(point)),
                    OID_P521 if point.len() == 133 => Ok(PublicKey::P521(point)),
                    OID_P256 | OID_P384 | OID_P521 => {
                        Err("invalid elliptic curve point".to_owned())
                    }
                    _ => Err("unsupported elliptic curve".to_owned()),
                }
            }
            OID_ED25519 if key.len() == 32 => Ok(PublicKey::Ed25519(key.to_vec())),
            OID_ED25519 => Err("invalid Ed25519 public key".to_owned()),
            _ => Err("unknown public key algorithm".to_owned()),
        }
    }

    /// The key of a DER `RSAPublicKey`, as Go's `ParsePKCS1PublicKey`.
    pub(in crate::rpc::auth) fn from_pkcs1(der: &[u8]) -> Result<PublicKey, String> {
        let mut key = Der::new(der).sequence()?;
        let n = unsigned(key.expect(TAG_INTEGER)?)?;
        let e = unsigned(key.expect(TAG_INTEGER)?)?;
        Ok(PublicKey::Rsa { n, e })
    }

    /// The key of a DER certificate, as Go's `ParseCertificate` gives it.
    pub(in crate::rpc::auth) fn from_certificate(der: &[u8]) -> Result<PublicKey, String> {
        let mut certificate = Der::new(der).sequence()?;
        let mut tbs = certificate.sequence()?;
        if tbs.peek() == Some(TAG_VERSION) {
            tbs.read()?;
        }
        // The serial number, the algorithm of the signature, the issuer, the
        // validity and the subject
        for _ in 0..5 {
            tbs.read()?;
        }
        let (tag, _, spki) = tbs.read()?;
        if tag != TAG_SEQUENCE {
            return Err("malformed subject public key info".to_owned());
        }
        PublicKey::from_pkix(spki)
    }

    fn verify(&self, alg: Algorithm, message: &[u8], signature: &[u8]) -> bool {
        let rsa = |n: &[u8], e: &[u8], params| {
            let key = RsaPublicKeyComponents { n, e };
            key.verify(params, message, signature).is_ok()
        };
        let unparsed = |key: &[u8], algorithm: &'static dyn signature::VerificationAlgorithm| {
            let key = UnparsedPublicKey::new(algorithm, key);
            key.verify(message, signature).is_ok()
        };
        match (self, alg) {
            (PublicKey::Rsa { n, e }, Algorithm::Rs256) => {
                rsa(n, e, &signature::RSA_PKCS1_2048_8192_SHA256)
            }
            (PublicKey::Rsa { n, e }, Algorithm::Rs384) => {
                rsa(n, e, &signature::RSA_PKCS1_2048_8192_SHA384)
            }
            (PublicKey::Rsa { n, e }, Algorithm::Rs512) => {
                rsa(n, e, &signature::RSA_PKCS1_2048_8192_SHA512)
            }
            (PublicKey::Rsa { n, e }, Algorithm::Ps256) => {
                rsa(n, e, &signature::RSA_PSS_2048_8192_SHA256)
            }
            (PublicKey::Rsa { n, e }, Algorithm::Ps384) => {
                rsa(n, e, &signature::RSA_PSS_2048_8192_SHA384)
            }
            (PublicKey::Rsa { n, e }, Algorithm::Ps512) => {
                rsa(n, e, &signature::RSA_PSS_2048_8192_SHA512)
            }
            (PublicKey::P256(point), Algorithm::Es256) => {
                unparsed(point, &signature::ECDSA_P256_SHA256_FIXED)
            }
            (PublicKey::P384(point), Algorithm::Es384) => {
                unparsed(point, &signature::ECDSA_P384_SHA384_FIXED)
            }
            (PublicKey::Ed25519(key), Algorithm::EdDsa) => unparsed(key, &signature::ED25519),
            _ => false,
        }
    }
}

/// An INTEGER's bytes as an unsigned big-endian number without leading zeros.
fn unsigned(integer: &[u8]) -> Result<Vec<u8>, String> {
    match integer.first() {
        None => Err("empty integer".to_owned()),
        Some(byte) if byte & 0x80 != 0 => Err("negative integer".to_owned()),
        Some(_) => {
            let start = integer.iter().take_while(|&&byte| byte == 0).count();
            Ok(integer[start..].to_vec())
        }
    }
}

/// A reader of DER's elements, enough for the keys and certificates above.
struct Der<'a>(&'a [u8]);

impl<'a> Der<'a> {
    fn new(der: &'a [u8]) -> Self {
        Der(der)
    }

    fn peek(&self) -> Option<u8> {
        self.0.first().copied()
    }

    /// The next element: its tag, its value, and the whole of it.
    fn read(&mut self) -> Result<(u8, &'a [u8], &'a [u8]), String> {
        let truncated = || "truncated DER".to_owned();
        let (&tag, rest) = self.0.split_first().ok_or_else(truncated)?;
        let (&first, rest) = rest.split_first().ok_or_else(truncated)?;
        let (len, rest) = match first {
            len if len < 0x80 => (usize::from(len), rest),
            0x81..=0x84 => {
                let count = usize::from(first & 0x7f);
                let bytes = rest.get(..count).ok_or_else(truncated)?;
                let len = bytes
                    .iter()
                    .fold(0usize, |len, &byte| (len << 8) | usize::from(byte));
                (len, &rest[count..])
            }
            _ => return Err("unsupported DER length".to_owned()),
        };
        let value = rest.get(..len).ok_or_else(truncated)?;
        let header = self.0.len() - rest.len();
        let whole = &self.0[..header + len];
        self.0 = &rest[len..];
        Ok((tag, value, whole))
    }

    fn expect(&mut self, tag: u8) -> Result<&'a [u8], String> {
        match self.read()? {
            (read, value, _) if read == tag => Ok(value),
            (read, ..) => Err(format!(
                "unexpected DER tag 0x{read:02x}, expected 0x{tag:02x}"
            )),
        }
    }

    fn sequence(&mut self) -> Result<Der<'a>, String> {
        self.expect(TAG_SEQUENCE).map(Der::new)
    }
}

/// A key of a key set, with its id.
#[derive(Debug, Clone)]
pub(in crate::rpc::auth) struct Jwk {
    key_id: String,
    key: PublicKey,
}

impl Jwk {
    /// The key of a JWK, as go-jose reads one, or None when its type, curve
    /// or size isn't one that go-jose supports.
    fn parse(jwk: &Value) -> Result<Option<Jwk>, String> {
        #[derive(Deserialize)]
        struct Raw {
            #[serde(default)]
            kty: String,
            #[serde(default)]
            kid: String,
            #[serde(default)]
            crv: String,
            n: Option<String>,
            e: Option<String>,
            x: Option<String>,
            y: Option<String>,
        }
        let raw = Raw::deserialize(jwk).map_err(|error| error.to_string())?;
        let decode = |name: &str, value: &Option<String>| match value {
            Some(value) => BASE64_URL
                .decode(value)
                .map_err(|error| format!("go-jose/go-jose: invalid {name}: {error}")),
            None => Err(format!("go-jose/go-jose: invalid JWK, missing {name}")),
        };
        let key = match raw.kty.as_str() {
            "RSA" => {
                let n = unsigned_bytes(decode("n", &raw.n)?);
                let e = unsigned_bytes(decode("e", &raw.e)?);
                if n.len() * 8 > MAX_RSA_MODULUS_BITS + 7 || bit_len(&n) > MAX_RSA_MODULUS_BITS {
                    return Ok(None);
                }
                PublicKey::Rsa { n, e }
            }
            "EC" => {
                let size = match raw.crv.as_str() {
                    "P-256" => 32,
                    "P-384" => 48,
                    "P-521" => 66,
                    _ => return Ok(None),
                };
                let (x, y) = (decode("x", &raw.x)?, decode("y", &raw.y)?);
                if x.len() != size || y.len() != size {
                    return Err("go-jose/go-jose: invalid EC key, wrong length".to_owned());
                }
                let point = [&[0x04][..], &x, &y].concat();
                match size {
                    32 => PublicKey::P256(point),
                    48 => PublicKey::P384(point),
                    _ => PublicKey::P521(point),
                }
            }
            "OKP" if raw.crv == "Ed25519" => {
                let x = decode("x", &raw.x)?;
                if x.len() != 32 {
                    return Err("go-jose/go-jose: invalid Ed25519 key".to_owned());
                }
                PublicKey::Ed25519(x)
            }
            _ => return Ok(None),
        };
        Ok(Some(Jwk {
            key_id: raw.kid,
            key,
        }))
    }
}

fn unsigned_bytes(bytes: Vec<u8>) -> Vec<u8> {
    let start = bytes.iter().take_while(|&&byte| byte == 0).count();
    bytes[start..].to_vec()
}

fn bit_len(number: &[u8]) -> usize {
    match number.first() {
        Some(first) => number.len() * 8 - first.leading_zeros() as usize,
        None => 0,
    }
}

/// A JWS, once parsed.
#[derive(Debug)]
struct Jws {
    signing_input: String,
    payload: String,
    signature: Vec<u8>,
    alg: Algorithm,
    key_id: String,
}

impl Jws {
    /// Parses `raw`, as go-jose's `ParseSigned`, which refuses an algorithm
    /// that isn't one of `algorithms`.
    fn parse(raw: &str, algorithms: &[Algorithm]) -> Result<Jws, String> {
        let trimmed = raw.trim_start();
        let (protected, header, payload, signature) = if trimmed.starts_with('{') {
            parse_json(trimmed)?
        } else {
            let compact: String = raw.split_whitespace().collect();
            let parts: Vec<&str> = compact.split('.').collect();
            let [protected, payload, signature] = parts[..] else {
                return Err("go-jose/go-jose: compact JWS format must have three parts".to_owned());
            };
            let (protected, payload) = (protected.to_owned(), payload.to_owned());
            (protected, Map::new(), payload, signature.to_owned())
        };
        let mut headers: Map<String, Value> = match protected.is_empty() {
            true => Map::new(),
            false => {
                let decoded = BASE64_URL
                    .decode(&protected)
                    .map_err(|error| format!("illegal base64 data in protected header: {error}"))?;
                serde_json::from_slice(&decoded).map_err(|error| error.to_string())?
            }
        };
        for (name, value) in header {
            headers.entry(name).or_insert(value);
        }
        let alg = headers
            .get("alg")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let expected = || {
            let names: Vec<&str> = algorithms.iter().map(|alg| alg.name()).collect();
            format!("go-jose/go-jose: unexpected signature algorithm {alg:?}; expected {names:?}")
        };
        let alg = Algorithm::from_name(alg)
            .filter(|alg| algorithms.contains(alg))
            .ok_or_else(expected)?;
        let key_id = headers
            .get("kid")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let signature = BASE64_URL
            .decode(&signature)
            .map_err(|error| format!("illegal base64 data in signature: {error}"))?;
        Ok(Jws {
            signing_input: format!("{protected}.{payload}"),
            payload,
            signature,
            alg,
            key_id: key_id.to_owned(),
        })
    }

    fn payload(&self) -> Result<Vec<u8>, String> {
        BASE64_URL
            .decode(&self.payload)
            .map_err(|error| format!("illegal base64 data in payload: {error}"))
    }

    /// The payload, if `key` verifies the signature.
    fn verify(&self, key: &PublicKey) -> Option<Vec<u8>> {
        let verified = key.verify(self.alg, self.signing_input.as_bytes(), &self.signature);
        verified.then(|| self.payload().ok()).flatten()
    }
}

/// The parts of a JWS in its JSON form: its protected header, its unprotected
/// one, its payload, and its signature, from its one signature.
fn parse_json(raw: &str) -> Result<(String, Map<String, Value>, String, String), String> {
    #[derive(Deserialize)]
    struct Signature {
        #[serde(default)]
        protected: String,
        #[serde(default)]
        header: Map<String, Value>,
        #[serde(default)]
        signature: String,
    }
    #[derive(Deserialize)]
    struct Json {
        #[serde(default)]
        payload: String,
        signatures: Option<Vec<Signature>>,
        #[serde(flatten)]
        flattened: Signature,
    }
    let json: Json = serde_json::from_str(raw).map_err(|error| error.to_string())?;
    let signature = match json.signatures {
        None => json.flattened,
        Some(signatures) => {
            let mut signatures = signatures.into_iter();
            match (signatures.next(), signatures.next()) {
                (None, _) => return Err(NOT_SIGNED.to_owned()),
                (Some(signature), None) => signature,
                (Some(_), Some(_)) => return Err(MULTIPLE_SIGNATURES.to_owned()),
            }
        }
    };
    if signature.signature.is_empty() && signature.protected.is_empty() {
        return Err(NOT_SIGNED.to_owned());
    }
    Ok((
        signature.protected,
        signature.header,
        json.payload,
        signature.signature,
    ))
}

const NOT_SIGNED: &str = "oidc: id token not signed";
const MULTIPLE_SIGNATURES: &str = "oidc: multiple signatures on id token not supported";

/// The keys that verify the tokens of an issuer, as go-oidc's `KeySet`.
#[derive(Debug, Clone)]
enum KeySet {
    /// Keys of a file, as go-oidc's `StaticKeySet`.
    Static(Vec<PublicKey>),
    /// Keys that the issuer publishes, as go-oidc's `RemoteKeySet`.
    Remote(RemoteKeySet),
}

impl KeySet {
    async fn verify_signature(&self, runtime: &Runtime, jws: &Jws) -> Result<Vec<u8>, String> {
        match self {
            KeySet::Static(keys) => keys
                .iter()
                .find_map(|key| jws.verify(key))
                .ok_or_else(|| "no public keys able to verify jwt".to_owned()),
            KeySet::Remote(keys) => keys.verify(runtime, jws).await,
        }
    }
}

/// The keys that an issuer publishes, fetched once a token needs one that
/// isn't cached. Each core fetches its own.
#[derive(Debug, Clone)]
struct RemoteKeySet {
    jwks_url: String,
    cached_keys: RefCell<Vec<Jwk>>,
}

impl RemoteKeySet {
    async fn verify(&self, runtime: &Runtime, jws: &Jws) -> Result<Vec<u8>, String> {
        let key_id = &jws.key_id;
        let find = |keys: &[Jwk]| {
            let keys = keys.iter();
            let candidates = keys.filter(|key| key_id.is_empty() || key.key_id == *key_id);
            candidates
                .map(|key| &key.key)
                .find_map(|key| jws.verify(key))
        };
        if let Some(payload) = find(&self.cached_keys.borrow()) {
            return Ok(payload);
        }
        let keys = self
            .update_keys(runtime)
            .await
            .map_err(|error| format!("fetching keys {error}"))?;
        let payload = find(&keys);
        *self.cached_keys.borrow_mut() = keys;
        payload.ok_or_else(|| "failed to verify id token signature".to_owned())
    }

    async fn update_keys(&self, runtime: &Runtime) -> Result<Vec<Jwk>, String> {
        let response = get(runtime, &self.jwks_url, true).await?;
        let body = String::from_utf8_lossy(response.body());
        if response.status() != StatusCode::OK {
            return Err(format!(
                "oidc: get keys failed: {} {body}",
                status_text(response.status())
            ));
        }
        #[derive(Deserialize)]
        struct KeySetJson {
            #[serde(default)]
            keys: Vec<Value>,
        }
        let decode_error = |error: String| format!("oidc: failed to decode keys: {error} {body}");
        let key_set: KeySetJson = serde_json::from_slice(response.body())
            .map_err(|error| decode_error(error.to_string()))?;
        let mut keys = Vec::new();
        for key in &key_set.keys {
            let alg = key.get("alg").and_then(Value::as_str).unwrap_or_default();
            if !alg.is_empty() && Algorithm::from_name(alg).is_none() {
                continue;
            }
            if let Some(key) = Jwk::parse(key).map_err(decode_error)? {
                keys.push(key);
            }
        }
        Ok(keys)
    }
}

/// The verifier of the tokens of an issuer, as go-oidc's `IDTokenVerifier`,
/// configured as Go's `oidc.go` does: it doesn't check the audience, which the
/// provider checks against several.
#[derive(Debug, Clone)]
pub(in crate::rpc::auth) struct IdTokenVerifier {
    issuer: String,
    key_set: KeySet,
    supported_signing_algs: Vec<Algorithm>,
}

/// The claims of a verified token.
#[derive(Debug)]
pub(in crate::rpc::auth) struct IdToken {
    pub(in crate::rpc::auth) audience: Vec<String>,
    pub(in crate::rpc::auth) expiry: SystemTime,
    pub(in crate::rpc::auth) claims: Map<String, Value>,
}

impl IdTokenVerifier {
    #[cfg(test)]
    pub(in crate::rpc::auth) fn has_static_keys(&self) -> bool {
        matches!(self.key_set, KeySet::Static(_))
    }

    /// The verifier of `issuer` with static keys, which takes RS256 alone, as
    /// go-oidc's `NewVerifier` with a `StaticKeySet`.
    pub(in crate::rpc::auth) fn with_static_keys(issuer: &str, keys: Vec<PublicKey>) -> Self {
        IdTokenVerifier {
            issuer: issuer.to_owned(),
            key_set: KeySet::Static(keys),
            supported_signing_algs: vec![Algorithm::Rs256],
        }
    }

    /// Verifies `raw`, as go-oidc's `Verify`: its signature, its issuer, and
    /// that it hasn't expired, nor starts later than in 5 minutes.
    pub(in crate::rpc::auth) async fn verify(
        &self,
        runtime: &Runtime,
        raw: &str,
    ) -> Result<IdToken, AuthError> {
        let jws = Jws::parse(raw, &self.supported_signing_algs).map_err(|error| match error {
            error if error == NOT_SIGNED || error == MULTIPLE_SIGNATURES => {
                AuthError::Verify(error)
            }
            error => AuthError::Verify(format!("oidc: malformed jwt: {error}")),
        })?;
        let payload = self
            .key_set
            .verify_signature(runtime, &jws)
            .await
            .map_err(|error| AuthError::Verify(format!("failed to verify signature: {error}")))?;
        let unmarshal_error = |error: serde_json::Error| {
            AuthError::Verify(format!("oidc: failed to unmarshal claims: {error}"))
        };
        let claims: Map<String, Value> =
            serde_json::from_slice(&payload).map_err(unmarshal_error)?;
        let token = Claims::deserialize(Value::Object(claims.clone())).map_err(unmarshal_error)?;
        for source in token.claim_names.values() {
            if source.is_empty() {
                let message = "oidc: failed to obtain source from claim name";
                return Err(AuthError::Verify(message.to_owned()));
            }
            if !token.claim_sources.contains_key(source) {
                return Err(AuthError::Verify("oidc: source does not exist".to_owned()));
            }
        }
        let issuer = token.iss.unwrap_or_default();
        let google =
            self.issuer == "https://accounts.google.com" && issuer == "accounts.google.com";
        if issuer != self.issuer && !google {
            return Err(AuthError::Verify(format!(
                "oidc: id token issued by a different provider, expected {:?} got {issuer:?}",
                self.issuer
            )));
        }
        let now = runtime.system_time();
        let expiry = token.exp.unwrap_or(UNIX_EPOCH);
        if expiry < now {
            let expiry = expiry
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs();
            return Err(AuthError::Verify(format!(
                "oidc: token is expired (Token Expiry: {expiry})"
            )));
        }
        if let Some(not_before) = token.nbf
            && now + NOT_BEFORE_LEEWAY < not_before
        {
            let not_before = not_before
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs();
            return Err(AuthError::Verify(format!(
                "oidc: current time is before the nbf (not before) time: {not_before}"
            )));
        }
        Ok(IdToken {
            audience: token.aud.0,
            expiry,
            claims,
        })
    }
}

/// The claims that go-oidc's `idToken` reads, with its types.
#[derive(Deserialize)]
struct Claims {
    iss: Option<String>,
    #[serde(default)]
    aud: Audience,
    #[serde(default, deserialize_with = "json_time")]
    exp: Option<SystemTime>,
    #[serde(default, deserialize_with = "json_time")]
    nbf: Option<SystemTime>,
    #[serde(default, rename = "sub")]
    _sub: Option<String>,
    #[serde(default, rename = "iat", deserialize_with = "json_time")]
    _iat: Option<SystemTime>,
    #[serde(default, rename = "nonce")]
    _nonce: Option<String>,
    #[serde(default, rename = "at_hash")]
    _at_hash: Option<String>,
    #[serde(default, rename = "_claim_names")]
    claim_names: HashMap<String, String>,
    #[serde(default, rename = "_claim_sources")]
    claim_sources: HashMap<String, Value>,
}

/// go-oidc's `audience`: a string, or a list of them.
#[derive(Default)]
struct Audience(Vec<String>);

impl<'de> Deserialize<'de> for Audience {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Raw {
            One(String),
            Many(Vec<String>),
            None(()),
        }
        Ok(match Raw::deserialize(deserializer)? {
            Raw::One(audience) => Audience(vec![audience]),
            Raw::Many(audiences) => Audience(audiences),
            Raw::None(()) => Audience(Vec::new()),
        })
    }
}

/// go-oidc's `jsonTime`: seconds since the epoch, an integer or not.
fn json_time<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<SystemTime>, D::Error> {
    let Some(number) = Option::<serde_json::Number>::deserialize(deserializer)? else {
        return Ok(None);
    };
    let seconds = match number.as_i64() {
        Some(seconds) => seconds,
        // As Go's int64 of a float64
        None => number.as_f64().unwrap_or_default() as i64,
    };
    let time = match u64::try_from(seconds) {
        Ok(seconds) => UNIX_EPOCH + Duration::from_secs(seconds),
        Err(_) => UNIX_EPOCH - Duration::from_secs(seconds.unsigned_abs()),
    };
    Ok(Some(time))
}

/// What an issuer's discovery document says, as go-oidc's `Provider`.
#[derive(Debug, Clone)]
pub(in crate::rpc::auth) struct Provider {
    issuer: String,
    jwks_url: String,
    algorithms: Vec<Algorithm>,
}

impl Provider {
    /// Fetches the discovery document of `issuer`, as go-oidc's
    /// `NewProvider`.
    ///
    /// # Errors
    ///
    /// Why the document couldn't be fetched, or isn't one of `issuer`, in
    /// go-oidc's words.
    pub(in crate::rpc::auth) async fn new(
        runtime: &Runtime,
        issuer: &str,
    ) -> Result<Provider, String> {
        let well_known = format!(
            "{}/.well-known/openid-configuration",
            issuer.trim_end_matches('/')
        );
        let response = get(runtime, &well_known, false).await?;
        let body = String::from_utf8_lossy(response.body());
        if response.status() != StatusCode::OK {
            return Err(format!("{}: {body}", status_text(response.status())));
        }
        #[derive(Deserialize)]
        struct ProviderJson {
            #[serde(default)]
            issuer: String,
            #[serde(default)]
            jwks_uri: String,
            #[serde(default, rename = "id_token_signing_alg_values_supported")]
            algorithms: Vec<String>,
        }
        let provider: ProviderJson = serde_json::from_slice(response.body()).map_err(|error| {
            format!("oidc: failed to decode provider discovery object: {error}")
        })?;
        if provider.issuer != issuer {
            return Err(format!(
                "oidc: issuer URL provided to client ({issuer:?}) did not match the issuer URL \
                 returned by provider ({:?})",
                provider.issuer
            ));
        }
        let algorithms = provider.algorithms.iter();
        let algorithms = algorithms
            .filter_map(|alg| Algorithm::from_name(alg))
            .collect();
        Ok(Provider {
            issuer: issuer.to_owned(),
            jwks_url: provider.jwks_uri,
            algorithms,
        })
    }

    /// The verifier of the issuer's tokens, as go-oidc's `Verifier`: with the
    /// algorithms of the document, else RS256 alone.
    pub(in crate::rpc::auth) fn verifier(&self) -> IdTokenVerifier {
        let supported_signing_algs = match self.algorithms.is_empty() {
            true => vec![Algorithm::Rs256],
            false => self.algorithms.clone(),
        };
        IdTokenVerifier {
            issuer: self.issuer.clone(),
            key_set: KeySet::Remote(RemoteKeySet {
                jwks_url: self.jwks_url.clone(),
                cached_keys: RefCell::default(),
            }),
            supported_signing_algs,
        }
    }
}

/// The status line's text of `status`, as Go's `Response.Status`.
fn status_text(status: StatusCode) -> String {
    format!(
        "{} {}",
        status.as_u16(),
        status.canonical_reason().unwrap_or_default()
    )
}

/// Gets `url`, following redirects, within [`HTTP_TIMEOUT`], as Go's HTTP
/// client does, and asks for no cached answer with `no_cache`.
async fn get(
    runtime: &Runtime,
    url: &str,
    no_cache: bool,
) -> Result<http::Response<Bytes>, String> {
    let fetched = runtime.timeout(HTTP_TIMEOUT, follow(runtime, url, no_cache));
    fetched.await.unwrap_or_else(|_| {
        Err(format!(
            "Get {url:?}: context deadline exceeded (Client.Timeout exceeded while awaiting headers)"
        ))
    })
}

async fn follow(
    runtime: &Runtime,
    url: &str,
    no_cache: bool,
) -> Result<http::Response<Bytes>, String> {
    let mut uri: Uri = url
        .parse()
        .map_err(|error| format!("parse {url:?}: {error}"))?;
    for _ in 0..=MAX_REDIRECTS {
        let response = get_once(runtime, &uri, no_cache)
            .await
            .map_err(|error| format!("Get {:?}: {error}", uri.to_string()))?;
        if !response.status().is_redirection() {
            return Ok(response);
        }
        let Some(location) = response.headers().get(LOCATION) else {
            return Ok(response);
        };
        let location = location.to_str().map_err(|error| error.to_string())?;
        uri = redirect(&uri, location)?;
    }
    Err(format!(
        "Get {url:?}: stopped after {MAX_REDIRECTS} redirects"
    ))
}

fn redirect(from: &Uri, location: &str) -> Result<Uri, String> {
    let location: Uri = location
        .parse()
        .map_err(|error| format!("failed to parse Location header {location:?}: {error}"))?;
    if location.scheme().is_some() {
        return Ok(location);
    }
    let mut parts = location.into_parts();
    parts.scheme = from.scheme().cloned();
    parts.authority = from.authority().cloned();
    Uri::from_parts(parts).map_err(|error| error.to_string())
}

async fn get_once(
    runtime: &Runtime,
    uri: &Uri,
    no_cache: bool,
) -> Result<http::Response<Bytes>, String> {
    let https = match uri.scheme_str() {
        Some("https") => true,
        Some("http") => false,
        scheme => {
            return Err(format!(
                "unsupported protocol scheme {:?}",
                scheme.unwrap_or_default()
            ));
        }
    };
    let host = uri.host().ok_or("no Host in request URL")?;
    let host = host.trim_start_matches('[').trim_end_matches(']');
    let port = uri.port_u16().unwrap_or(if https { 443 } else { 80 });
    let stream = TcpStream::connect((host, port))
        .await
        .map_err(|error| format!("dial tcp {host}:{port}: {error}"))?;
    tcp::set_options(&stream);
    if !https {
        return request(runtime, TcpIo::new(stream), uri, no_cache).await;
    }
    let connector = TlsConnector::from(Arc::clone(http_tls_config()));
    let stream = connector
        .connect(host, stream)
        .await
        .map_err(|error| format!("tls: {error}"))?;
    request(runtime, TlsIo::new(stream), uri, no_cache).await
}

/// The TLS of the fetches: the system's, which offers HTTP/2 with ALPN, without
/// it, the client speaking HTTP/1.1 alone. Made once.
fn http_tls_config() -> &'static Arc<ClientConfig> {
    static CONFIG: OnceLock<Arc<ClientConfig>> = OnceLock::new();
    CONFIG.get_or_init(|| {
        let mut config = (*ClientTlsConfig::system().config).clone();
        config.alpn_protocols.clear();
        Arc::new(config)
    })
}

async fn request<I>(
    runtime: &Runtime,
    io: I,
    uri: &Uri,
    no_cache: bool,
) -> Result<http::Response<Bytes>, String>
where
    I: AsyncRead + AsyncWrite + Unpin + 'static,
{
    let (mut sender, connection) = hyper::client::conn::http1::handshake(HyperIo(io))
        .await
        .map_err(|error| error.to_string())?;
    let _driver = runtime.spawn(async move {
        let _ = connection.await;
    });
    let authority = uri.authority().map_or("", |authority| authority.as_str());
    let path = uri.path_and_query().map_or("/", |path| path.as_str());
    let mut request = Request::get(path)
        .header(HOST, authority)
        .header(USER_AGENT, "Go-http-client/1.1");
    if no_cache {
        request = request.header(CACHE_CONTROL, "no-cache");
    }
    let request = request
        .body(Empty::<Bytes>::new())
        .map_err(|error| error.to_string())?;
    let response = sender
        .send_request(request)
        .await
        .map_err(|error| error.to_string())?;
    let (parts, body) = response.into_parts();
    let body = body.collect().await.map_err(|error| error.to_string())?;
    Ok(http::Response::from_parts(parts, body.to_bytes()))
}

/// The IO of a connection, with hyper's traits.
struct HyperIo<I>(I);

impl<I: AsyncRead + Unpin> hyper::rt::Read for HyperIo<I> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        mut buf: hyper::rt::ReadBufCursor<'_>,
    ) -> Poll<io::Result<()>> {
        let mut bytes = [0; 8192];
        let len = bytes.len().min(buf.remaining());
        let mut read = ReadBuf::new(&mut bytes[..len]);
        ready!(Pin::new(&mut self.0).poll_read(cx, &mut read))?;
        buf.put_slice(read.filled());
        Poll::Ready(Ok(()))
    }
}

impl<I: AsyncWrite + Unpin> hyper::rt::Write for HyperIo<I> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}
