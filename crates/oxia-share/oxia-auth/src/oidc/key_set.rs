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

//! The keys that an issuer publishes: its discovery document, from
//! `/.well-known/openid-configuration` (OpenID Connect Discovery 1.0), names
//! its JWK set, which is fetched when a token needs a key that isn't known.

use std::sync::{Arc, MutexGuard, PoisonError};
use std::time::Duration;

use jsonwebtoken::jwk::{Jwk, JwkSet};
use oxia_rt::{Instant, Runtime};
use serde::Deserialize;
use serde_json::Value;
use tokio::sync::{Mutex, oneshot};

use super::super::AuthError;
use super::http::HttpClient;
use super::verifier::{IdToken, IdTokenVerifier};

#[cfg(test)]
#[path = "../test/oidc/key_set.rs"]
mod tests;

/// The least time between two fetches of an issuer's keys, so that tokens
/// with unknown key ids don't make the server fetch them over and over.
pub const MIN_REFRESH_INTERVAL: Duration = Duration::from_secs(30);

/// What the provider reads of an issuer's discovery document.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ProviderMetadata {
    /// The issuer, which must be the one that was asked for.
    pub issuer: String,
    /// The URL of the issuer's JWK set.
    pub jwks_uri: String,
}

impl ProviderMetadata {
    /// Fetches the discovery document of `issuer` with `client`.
    ///
    /// # Errors
    ///
    /// The reason, as text, when the document can't be fetched or decoded,
    /// or names another issuer.
    pub async fn discover(
        runtime: &Runtime,
        client: &HttpClient,
        issuer: &str,
    ) -> Result<ProviderMetadata, String> {
        let url = format!(
            "{}/.well-known/openid-configuration",
            issuer.trim_end_matches('/')
        );
        let metadata: ProviderMetadata = client.get_json(runtime, &url).await?;
        if metadata.issuer != issuer {
            return Err(format!(
                "the discovery document is of the issuer {:?}",
                metadata.issuer
            ));
        }
        Ok(metadata)
    }
}

/// The verifier of an issuer's tokens with the keys that it publishes.
///
/// The keys are fetched on the first token, and again when a token names a
/// key id that they don't have, at most once per [`MIN_REFRESH_INTERVAL`].
/// One fetch runs at a time: the tokens that need one meanwhile wait for it.
/// A fetch is a task of its own, as go-oidc's: a call that goes away, as one
/// that its client resets, leaves it running, for the calls after it. It
/// belongs to one core, which alone verifies with it.
#[derive(Debug)]
pub struct RemoteKeySet {
    client: HttpClient,
    issuer: String,
    audiences: Vec<String>,
    jwks_uri: String,
    /// Read by the calls, and replaced by the task of a fetch.
    verifier: Arc<std::sync::Mutex<IdTokenVerifier>>,
    /// When the last fetch started, under the lock that the task of a fetch
    /// holds until the keys it fetched are in place.
    last_fetch: Arc<Mutex<Option<Instant>>>,
}

impl RemoteKeySet {
    /// The verifier of the tokens of `metadata`'s issuer for one of
    /// `audiences`, which fetches the keys with `client`.
    #[must_use]
    pub fn new(client: HttpClient, metadata: ProviderMetadata, audiences: &[String]) -> Self {
        let verifier = IdTokenVerifier::from_jwk_set(
            &metadata.issuer,
            audiences,
            &JwkSet { keys: Vec::new() },
        );
        RemoteKeySet {
            client,
            issuer: metadata.issuer,
            audiences: audiences.to_vec(),
            jwks_uri: metadata.jwks_uri,
            verifier: Arc::new(std::sync::Mutex::new(verifier)),
            last_fetch: Arc::default(),
        }
    }

    /// Verifies `raw` as [`IdTokenVerifier::verify`] does, after fetching
    /// the keys if none has its key id.
    ///
    /// # Errors
    ///
    /// Those of [`IdTokenVerifier::verify`], and [`AuthError::Verify`] when
    /// the keys can't be fetched.
    pub async fn verify(&self, runtime: &Runtime, raw: &str) -> Result<IdToken, AuthError> {
        if let Ok(header) = jsonwebtoken::decode_header(raw) {
            let key_id = header.kid.as_deref();
            if !self.verifier().has_key(key_id) {
                self.refresh(runtime, key_id).await?;
            }
        }
        self.verifier().verify(raw)
    }

    fn verifier(&self) -> MutexGuard<'_, IdTokenVerifier> {
        self.verifier.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn refresh(&self, runtime: &Runtime, key_id: Option<&str>) -> Result<(), AuthError> {
        let mut last_fetch = Arc::clone(&self.last_fetch).lock_owned().await;
        let now = runtime.now();
        let recent = last_fetch.is_some_and(|last| now < last + MIN_REFRESH_INTERVAL);
        if recent || self.verifier().has_key(key_id) {
            return Ok(());
        }
        *last_fetch = Some(now);
        let (done, fetched) = oneshot::channel();
        let fetch = self.fetch(runtime);
        runtime
            .spawn(async move {
                let result = fetch.await;
                drop(last_fetch);
                let _ = done.send(result);
            })
            .detach();
        fetched.await.expect("the task of a fetch sends its result")
    }

    /// Fetches the keys, and puts the verifier of them in place.
    fn fetch(&self, runtime: &Runtime) -> impl Future<Output = Result<(), AuthError>> + use<> {
        let (runtime, client) = (runtime.clone(), self.client.clone());
        let (issuer, audiences) = (self.issuer.clone(), self.audiences.clone());
        let (jwks_uri, verifier) = (self.jwks_uri.clone(), Arc::clone(&self.verifier));
        async move {
            let jwk_set: RawJwkSet = client
                .get_json(&runtime, &jwks_uri)
                .await
                .map_err(|error| AuthError::Verify(format!("oidc: fetching keys: {error}")))?;
            let keys = jwk_set.keys.into_iter();
            let keys: Vec<Jwk> = keys
                .filter_map(|key| serde_json::from_value(key).ok())
                .collect();
            let jwk_set = JwkSet { keys };
            let fetched = IdTokenVerifier::from_jwk_set(&issuer, &audiences, &jwk_set);
            *verifier.lock().unwrap_or_else(PoisonError::into_inner) = fetched;
            Ok(())
        }
    }
}

#[derive(Deserialize)]
struct RawJwkSet {
    keys: Vec<Value>,
}
