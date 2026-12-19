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

//! The provider of OIDC, as Go's `oidc.go`: it verifies a token, a JWT, with
//! the keys of its issuer, and takes it when one of its audiences is allowed.
//!
//! The keys of an issuer are static, from a file (`public_key`), or those that
//! the issuer publishes, which its discovery document names, as go-oidc
//! fetches them (`discovery`). The verifier of a token checks its signature
//! with them, its issuer, its audience and its expiry (`verifier`).

use std::collections::HashMap;

use base64::Engine;
use base64::alphabet::URL_SAFE;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use oxia_runtime::Runtime;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::token_cache::TokenCache;
use super::{AuthError, Authenticated, AuthenticationProvider};

mod discovery;
mod public_key;
pub mod verifier;

#[cfg(test)]
mod tests;

use discovery::{Provider, RemoteKeySet};
use public_key::PublicKey;
use verifier::{IdToken, IdTokenVerifier};

/// Go's `base64.RawURLEncoding`: the URL's alphabet, without padding, and
/// lenient on the bits after the last byte.
const BASE64_URL: GeneralPurpose = GeneralPurpose::new(
    &URL_SAFE,
    GeneralPurposeConfig::new()
        .with_encode_padding(false)
        .with_decode_padding_mode(DecodePaddingMode::RequireNone)
        .with_decode_allow_trailing_bits(true),
);

/// The claim that names the user when the options name none: Go's
/// `DefaultUserNameCalm`.
pub const DEFAULT_USER_NAME_CALM: &str = "sub";

/// The value of each allowed audience in Go's map of them: Go's
/// `AllowedAudienceDefaultValue`.
pub const ALLOWED_AUDIENCE_DEFAULT_VALUE: &str = "";

/// The configuration of an issuer, as Go's `IssuerConfig`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct IssuerConfig {
    /// The audiences that the tokens may have, separated by commas.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub allowed_audiences: String,
    /// The claim that names the user.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub user_name_claim: String,
    /// The file of the issuer's public keys, in PEM, when it publishes none.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub static_key_file: String,
}

/// The parameters of the provider, as Go's `OIDCOptions`: the legacy ones,
/// for issuers that share their audiences and claim, or one configuration per
/// issuer, which wins when there is one.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct OidcOptions {
    /// The issuers, separated by commas (legacy).
    #[serde(rename = "allowedIssueURLs", skip_serializing_if = "String::is_empty")]
    pub allowed_issue_urls: String,
    /// The audiences, separated by commas (legacy).
    #[serde(rename = "allowedAudiences", skip_serializing_if = "String::is_empty")]
    pub allowed_audiences: String,
    /// The claim that names the user (legacy).
    #[serde(rename = "userNameClaim", skip_serializing_if = "String::is_empty")]
    pub user_name_claim: String,
    /// The configuration of each issuer, by its URL.
    #[serde(rename = "issuers", skip_serializing_if = "HashMap::is_empty")]
    pub issuers: HashMap<String, IssuerConfig>,
}

impl OidcOptions {
    /// Checks the options, as Go's `Validate`.
    ///
    /// # Errors
    ///
    /// `InvalidArgument` without an issuer, or without the audiences of one.
    pub fn validate(&self) -> Result<(), AuthError> {
        if self.issuers.is_empty() && self.allowed_issue_urls.is_empty() {
            return Err(AuthError::invalid_argument("empty issuer URL"));
        }
        if !self.allowed_issue_urls.is_empty() && self.allowed_audiences.is_empty() {
            return Err(AuthError::invalid_argument("empty allowed audiences"));
        }
        for (issuer_url, config) in &self.issuers {
            if issuer_url.is_empty() {
                return Err(AuthError::invalid_argument("empty issuer URL"));
            }
            if config.allowed_audiences.is_empty() {
                let message = format!("empty allowed audiences for issuer {issuer_url}");
                return Err(AuthError::invalid_argument(&message));
            }
        }
        Ok(())
    }

    fn with_default(&mut self) {
        if self.user_name_claim.is_empty() {
            DEFAULT_USER_NAME_CALM.clone_into(&mut self.user_name_claim);
        }
        for config in self.issuers.values_mut() {
            if config.user_name_claim.is_empty() {
                DEFAULT_USER_NAME_CALM.clone_into(&mut config.user_name_claim);
            }
        }
    }
}

/// The keys that verify the tokens of an issuer, as go-oidc's `KeySet`.
#[derive(Debug, Clone)]
enum KeySet {
    /// Keys of a file, as go-oidc's `StaticKeySet`.
    Static(IdTokenVerifier),
    /// Keys that the issuer publishes, as go-oidc's `RemoteKeySet`.
    Remote(RemoteKeySet),
}

impl KeySet {
    async fn verify(&self, runtime: &Runtime, raw: &str) -> Result<IdToken, AuthError> {
        match self {
            KeySet::Static(verifier) => verifier.verify(raw),
            KeySet::Remote(key_set) => key_set.verify(runtime, raw).await,
        }
    }
}

#[derive(Debug, Clone)]
struct ProviderWithVerifier {
    verifier: KeySet,
    user_name_claim: String,
}

/// The provider of OIDC, as Go's `OIDCProvider`.
///
/// A copy shares nothing with the provider it's made from: each core has one,
/// with the tokens that it verified, and the keys that it fetched.
#[derive(Debug, Clone)]
pub struct OidcProvider {
    user_name_claim: String,
    providers: HashMap<String, ProviderWithVerifier>,
    verified_tokens: TokenCache,
}

impl OidcProvider {
    /// The provider of the parameters `json_param`, as Go's
    /// `NewOIDCProvider`. It fetches the discovery document of each issuer
    /// that has no static key, on `runtime`.
    ///
    /// # Errors
    ///
    /// Parameters that aren't JSON, or that [`OidcOptions::validate`]
    /// refuses; a file of static keys that can't be loaded, or an issuer whose
    /// discovery document can't be fetched.
    pub async fn new(runtime: &Runtime, json_param: &str) -> Result<OidcProvider, AuthError> {
        let mut oidc_params: OidcOptions = serde_json::from_str(json_param)?;
        oidc_params.with_default();
        oidc_params.validate()?;
        let mut oidc_provider = OidcProvider {
            user_name_claim: String::new(),
            providers: HashMap::new(),
            verified_tokens: TokenCache::default(),
        };
        if oidc_params.issuers.is_empty() {
            setup_legacy_providers(runtime, &mut oidc_provider, &oidc_params).await?;
        } else {
            setup_per_issuer_providers(runtime, &mut oidc_provider, &oidc_params.issuers).await?;
        }
        Ok(oidc_provider)
    }

    async fn authenticate_token(
        &self,
        runtime: &Runtime,
        token: &str,
    ) -> Result<String, AuthError> {
        let now = runtime.system_time();
        if let Some(user_name) = self.verified_tokens.get(token, now) {
            return Ok(user_name);
        }
        let token_parts: Vec<&str> = token.split('.').collect();
        if token_parts.len() != 3 {
            return Err(AuthError::unauthenticated("malformed token"));
        }
        let payload = BASE64_URL.decode(token_parts[1])?;
        // Only the issuer is read from this payload, to pick the verifier,
        // which checks it again: the other claims are read from the verified
        // token
        let raw_claims: serde_json::Map<String, Value> = serde_json::from_slice(&payload)?;
        let issuer = match raw_claims.get("iss") {
            Some(raw_issuer) => string_claim(raw_issuer)?,
            None => String::new(),
        };
        let Some(oidc_provider) = self.providers.get(&issuer) else {
            return Err(AuthError::unauthenticated("unknown issuer"));
        };
        let id_token = oidc_provider.verifier.verify(runtime, token).await?;

        let user_name_claim = match oidc_provider.user_name_claim.is_empty() {
            true => &self.user_name_claim,
            false => &oidc_provider.user_name_claim,
        };
        let Some(raw_message) = id_token.claims.get(user_name_claim) else {
            return Err(AuthError::unauthenticated("username not found"));
        };
        let user_name = string_claim(raw_message)?;
        self.verified_tokens
            .put(token, &user_name, id_token.expiry, now);
        Ok(user_name)
    }
}

impl AuthenticationProvider for OidcProvider {
    fn authenticate<'a>(&'a self, runtime: &'a Runtime, token: &'a str) -> Authenticated<'a> {
        Box::pin(self.authenticate_token(runtime, token))
    }
}

/// A claim that is a string, as Go's `json.Unmarshal` reads one: `null` is
/// empty.
fn string_claim(value: &Value) -> Result<String, AuthError> {
    match value {
        Value::Null => Ok(String::new()),
        value => Ok(String::deserialize(value)?),
    }
}

fn load_public_keys_from_file(file_path: &str) -> Result<Vec<PublicKey>, AuthError> {
    let data = std::fs::read(file_path)
        .map_err(|error| AuthError::KeyFile(format!("failed to read key file: {error}")))?;
    let mut public_keys = Vec::new();
    for block in pem::parse_many(&data).unwrap_or_default() {
        let parsed = match block.tag() {
            "PUBLIC KEY" | "EC PUBLIC KEY" => PublicKey::from_pkix(block.contents()),
            "RSA PUBLIC KEY" => PublicKey::from_pkcs1(block.contents()),
            "CERTIFICATE" => PublicKey::from_certificate(block.contents()),
            _ => continue,
        };
        let key = parsed.map_err(|error| {
            AuthError::KeyFile(format!("failed to parse {} block: {error}", block.tag()))
        })?;
        public_keys.push(key);
    }
    if public_keys.is_empty() {
        return Err(AuthError::invalid_argument("no public keys found in file"));
    }
    Ok(public_keys)
}

fn parse_allowed_audiences(audiences: &str) -> Vec<String> {
    audiences
        .split(',')
        .map(|audience| audience.trim().to_owned())
        .collect()
}

fn create_static_key_verifier(
    issuer_url: &str,
    audiences: &[String],
    key_file: &str,
) -> Result<KeySet, AuthError> {
    let public_keys =
        load_public_keys_from_file(key_file).map_err(|source| AuthError::StaticKeyFile {
            issuer: issuer_url.to_owned(),
            source: Box::new(source),
        })?;
    let keys = public_keys.iter().filter_map(PublicKey::decoding_key);
    let verifier = IdTokenVerifier::with_keys(issuer_url, audiences, keys.collect());
    Ok(KeySet::Static(verifier))
}

async fn create_remote_verifier(
    runtime: &Runtime,
    issuer_url: &str,
    audiences: &[String],
) -> Result<KeySet, AuthError> {
    let provider =
        Provider::new(runtime, issuer_url)
            .await
            .map_err(|reason| AuthError::Discovery {
                issuer: issuer_url.to_owned(),
                reason,
            })?;
    Ok(KeySet::Remote(provider.key_set(audiences)))
}

async fn setup_per_issuer_providers(
    runtime: &Runtime,
    oidc_provider: &mut OidcProvider,
    issuers: &HashMap<String, IssuerConfig>,
) -> Result<(), AuthError> {
    for (issuer_url, issuer_config) in issuers {
        let issuer_url = issuer_url.trim();
        let allowed_audiences = parse_allowed_audiences(&issuer_config.allowed_audiences);
        let user_name_claim = match issuer_config.user_name_claim.is_empty() {
            true => DEFAULT_USER_NAME_CALM.to_owned(),
            false => issuer_config.user_name_claim.clone(),
        };
        let verifier = match issuer_config.static_key_file.is_empty() {
            false => create_static_key_verifier(
                issuer_url,
                &allowed_audiences,
                &issuer_config.static_key_file,
            )?,
            true => create_remote_verifier(runtime, issuer_url, &allowed_audiences).await?,
        };
        let provider = ProviderWithVerifier {
            verifier,
            user_name_claim,
        };
        oidc_provider
            .providers
            .insert(issuer_url.to_owned(), provider);
    }
    Ok(())
}

async fn setup_legacy_providers(
    runtime: &Runtime,
    oidc_provider: &mut OidcProvider,
    oidc_params: &OidcOptions,
) -> Result<(), AuthError> {
    oidc_provider.user_name_claim = oidc_params.user_name_claim.clone();
    let allowed_audiences = parse_allowed_audiences(&oidc_params.allowed_audiences);
    for issue_url in oidc_params.allowed_issue_urls.split(',') {
        let issue_url = issue_url.trim();
        let verifier = create_remote_verifier(runtime, issue_url, &allowed_audiences).await?;
        let provider = ProviderWithVerifier {
            verifier,
            user_name_claim: String::new(),
        };
        oidc_provider
            .providers
            .insert(issue_url.to_owned(), provider);
    }
    Ok(())
}
