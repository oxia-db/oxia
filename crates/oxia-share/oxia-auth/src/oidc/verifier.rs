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

//! The standard verification of an OIDC ID token, on `jsonwebtoken`: its
//! signature with the issuer's keys, and its `iss`, `aud`, `exp` and `nbf`
//! claims.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use jsonwebtoken::errors::ErrorKind;
use jsonwebtoken::jwk::JwkSet;
use jsonwebtoken::{Algorithm, AlgorithmFamily, DecodingKey, Validation};
use serde_json::{Map, Value};

use crate::error::AuthError;

#[cfg(test)]
#[path = "../test/oidc/verifier.rs"]
mod tests;

/// The algorithms of the tokens that a verifier takes: the asymmetric ones
/// that `jsonwebtoken` supports.
const ALGORITHMS: [Algorithm; 9] = [
    Algorithm::RS256,
    Algorithm::RS384,
    Algorithm::RS512,
    Algorithm::PS256,
    Algorithm::PS384,
    Algorithm::PS512,
    Algorithm::ES256,
    Algorithm::ES384,
    Algorithm::EdDSA,
];

/// The verifier of the ID tokens of an issuer.
#[derive(Debug, Clone)]
pub(super) struct IdTokenVerifier {
    issuer: String,
    audiences: Vec<String>,
    /// The keys, by their key id: none for a static key, and an empty one for
    /// a key of a JWK set without an id.
    keys: Vec<(Option<String>, DecodingKey)>,
}

/// The claims of a verified token.
#[derive(Debug)]
pub(super) struct IdToken {
    /// When the token expires, from its `exp` claim.
    pub(super) expiry: SystemTime,
    /// All the claims of the token.
    pub(super) claims: Map<String, Value>,
}

impl IdTokenVerifier {
    /// The verifier of the tokens of `issuer` for one of `audiences`, with
    /// the static `keys`, such as those of a file, which have no key id.
    pub(super) fn from_keys(issuer: &str, audiences: &[String], keys: Vec<DecodingKey>) -> Self {
        let keys = keys.into_iter().map(|key| (None, key)).collect();
        IdTokenVerifier::new(issuer, audiences, keys)
    }

    /// The verifier of the tokens of `issuer` for one of `audiences`, with
    /// the JWK set that the issuer publishes. The keys that `jsonwebtoken`
    /// can't use are left out.
    pub(super) fn from_jwk_set(issuer: &str, audiences: &[String], jwk_set: &JwkSet) -> Self {
        let keys = jwk_set.keys.iter().filter_map(|jwk| {
            let key = DecodingKey::from_jwk(jwk).ok()?;
            Some((Some(jwk.common.key_id.clone().unwrap_or_default()), key))
        });
        IdTokenVerifier::new(issuer, audiences, keys.collect())
    }

    fn new(issuer: &str, audiences: &[String], keys: Vec<(Option<String>, DecodingKey)>) -> Self {
        let usable = |(_, key): &(Option<String>, DecodingKey)| {
            key.family() != AlgorithmFamily::Ed
                || key.try_get_as_bytes().is_ok_and(|key| key.len() == 32)
        };
        IdTokenVerifier {
            issuer: issuer.to_owned(),
            audiences: audiences.to_vec(),
            keys: keys.into_iter().filter(usable).collect(),
        }
    }

    /// Whether a key may verify a token of `key_id`: any key for a token
    /// without one, and else a key of that id or a static key, as go-oidc's
    /// key sets try them.
    pub(super) fn has_key(&self, key_id: Option<&str>) -> bool {
        self.keys.iter().any(|(id, _)| tries(id.as_deref(), key_id))
    }

    /// Verifies `raw`, a JWT in its compact form: its signature with a key of
    /// its `kid` or a static key, or with any key when it has none; its
    /// issuer; that one of its audiences is allowed; and its expiry and `nbf`,
    /// with `jsonwebtoken`'s leeway of 60 seconds.
    ///
    /// # Errors
    ///
    /// [`AuthError::Unauthenticated`] when no audience of the token is
    /// allowed, as Go's provider; [`AuthError::Verify`] when the token is
    /// malformed, of another algorithm, signed by no key, or fails a check
    /// of its claims.
    pub(super) fn verify(&self, raw: &str) -> Result<IdToken, AuthError> {
        let header = jsonwebtoken::decode_header(raw).map_err(verify_error)?;
        if !ALGORITHMS.contains(&header.alg) {
            let error = format!("oidc: unsupported signature algorithm {:?}", header.alg);
            return Err(AuthError::Verify(error));
        }
        let mut validation = Validation::new(header.alg);
        validation.set_required_spec_claims(&["exp", "iss", "aud"]);
        validation.set_issuer(&[&self.issuer]);
        validation.set_audience(&self.audiences);
        validation.validate_nbf = true;
        let key_id = header.kid.as_deref();
        let candidates = self
            .keys
            .iter()
            .filter(|(id, _)| tries(id.as_deref(), key_id));
        for (_, key) in candidates {
            match jsonwebtoken::decode::<Map<String, Value>>(raw, key, &validation) {
                Ok(token) => {
                    let exp = token.claims.get("exp").and_then(Value::as_f64);
                    let exp = Duration::from_secs(exp.unwrap_or_default() as u64);
                    // A time past what the clock holds has expired, as Go's
                    // `time.Unix` wraps it to the past
                    let Some(expiry) = UNIX_EPOCH.checked_add(exp) else {
                        return Err(verify_error(ErrorKind::ExpiredSignature.into()));
                    };
                    return Ok(IdToken {
                        expiry,
                        claims: token.claims,
                    });
                }
                Err(error) if is_key_mismatch(error.kind()) => continue,
                Err(error) => return Err(verify_error(error)),
            }
        }
        Err(AuthError::Verify(
            "oidc: no key able to verify the token".to_owned(),
        ))
    }
}

/// Whether the key of `id` may verify a token of `key_id`: a static key, which
/// has no id, any token, and a key of a JWK set the tokens of its id. A token
/// without a key id, or with an empty one, tries every key.
fn tries(id: Option<&str>, key_id: Option<&str>) -> bool {
    id.is_none() || key_id.is_none_or(str::is_empty) || id == key_id
}

fn verify_error(error: jsonwebtoken::errors::Error) -> AuthError {
    match error.kind() {
        ErrorKind::InvalidAudience => {
            AuthError::Unauthenticated("forbidden audience: unauthenticated".to_owned())
        }
        _ => AuthError::Verify(format!("oidc: {error}")),
    }
}

fn is_key_mismatch(kind: &ErrorKind) -> bool {
    matches!(
        kind,
        ErrorKind::InvalidSignature
            | ErrorKind::InvalidKeyFormat
            | ErrorKind::InvalidRsaKey(_)
            | ErrorKind::InvalidEcdsaKey
            | ErrorKind::InvalidEddsaKey
    )
}
