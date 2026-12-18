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

//! The OIDC provider of Go's `oidc.go`: it verifies a token, an ID token in
//! the compact form of a JWT, with the keys of its issuer, and names its user
//! with one of its claims.
//!
//! The keys of an issuer are those that it publishes, which its discovery
//! document names, or static ones, from a file.

use std::collections::HashMap;

use jsonwebtoken::DecodingKey;
use oxia_runtime::Runtime;
use serde::Deserialize;
use serde_json::Value;

use super::token_cache::TokenCache;
use super::{AuthError, Authenticated, AuthenticationProvider};

pub mod http;
pub mod key_set;
pub mod verifier;

#[cfg(test)]
mod tests;

use http::HttpClient;
use key_set::{ProviderMetadata, RemoteKeySet};
use verifier::{IdToken, IdTokenVerifier};

/// The claim that names the user when the options name none: Go's
/// `DefaultUserNameCalm`.
pub const DEFAULT_USER_NAME_CLAIM: &str = "sub";

/// The configuration of an issuer, as Go's `IssuerConfig`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct IssuerConfig {
    /// The audiences that the tokens may have, separated by commas.
    pub allowed_audiences: String,
    /// The claim that names the user, `sub` when empty.
    pub user_name_claim: String,
    /// The file of the issuer's public keys, in PEM, which the provider uses
    /// instead of fetching the keys that the issuer publishes.
    pub static_key_file: String,
}

/// The parameters of the provider, as Go's `OIDCOptions`, in JSON: one
/// configuration per issuer, or the legacy fields, for issuers that share
/// their audiences and claim. The issuers win when there are any.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct OidcOptions {
    /// The issuers, separated by commas (legacy).
    #[serde(rename = "allowedIssueURLs")]
    pub allowed_issue_urls: String,
    /// The audiences that the tokens may have, separated by commas (legacy).
    #[serde(rename = "allowedAudiences")]
    pub allowed_audiences: String,
    /// The claim that names the user, `sub` when empty (legacy).
    #[serde(rename = "userNameClaim")]
    pub user_name_claim: String,
    /// The configuration of each issuer, by its URL.
    pub issuers: HashMap<String, IssuerConfig>,
}

impl OidcOptions {
    /// Checks the options, as Go's `Validate`.
    ///
    /// # Errors
    ///
    /// [`OidcError::InvalidArgument`] without an issuer, or without the
    /// audiences of one.
    pub fn validate(&self) -> Result<(), OidcError> {
        if self.issuers.is_empty() && self.allowed_issue_urls.is_empty() {
            return Err(OidcError::InvalidArgument("empty issuer URL".to_owned()));
        }
        if !self.allowed_issue_urls.is_empty() && self.allowed_audiences.is_empty() {
            let error = "empty allowed audiences".to_owned();
            return Err(OidcError::InvalidArgument(error));
        }
        for (issuer_url, config) in &self.issuers {
            if issuer_url.is_empty() {
                return Err(OidcError::InvalidArgument("empty issuer URL".to_owned()));
            }
            if config.allowed_audiences.is_empty() {
                let error = format!("empty allowed audiences for issuer {issuer_url}");
                return Err(OidcError::InvalidArgument(error));
            }
        }
        Ok(())
    }

    fn issuers(&self) -> Vec<(String, IssuerConfig)> {
        if !self.issuers.is_empty() {
            let issuers = self.issuers.iter();
            let issuers = issuers.map(|(url, config)| (url.trim().to_owned(), config.clone()));
            return issuers.collect();
        }
        let config = IssuerConfig {
            allowed_audiences: self.allowed_audiences.clone(),
            user_name_claim: self.user_name_claim.clone(),
            static_key_file: String::new(),
        };
        let urls = self.allowed_issue_urls.split(',');
        urls.map(|url| (url.trim().to_owned(), config.clone()))
            .collect()
    }
}

/// Why the provider can't be made of its parameters.
#[derive(Debug, thiserror::Error)]
pub enum OidcError {
    /// The parameters aren't JSON.
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    /// The parameters miss what Go's `Validate` requires.
    #[error("{0}: invalid argument")]
    InvalidArgument(String),
    /// The file of an issuer's keys can't be read or parsed, or has no key.
    #[error("failed to load static key file for issuer {issuer}: {reason}")]
    StaticKeyFile {
        /// The issuer.
        issuer: String,
        /// Why.
        reason: String,
    },
    /// The discovery document of an issuer can't be fetched, or isn't one.
    #[error("failed to create OIDC provider for issuer {issuer}: {reason}")]
    Discovery {
        /// The issuer.
        issuer: String,
        /// Why.
        reason: String,
    },
}

#[derive(Debug)]
enum IssuerKeys {
    Static(IdTokenVerifier),
    Remote(RemoteKeySet),
}

#[derive(Debug)]
struct Issuer {
    keys: IssuerKeys,
    user_name_claim: String,
}

/// The OIDC provider, as Go's `OIDCProvider`.
///
/// It belongs to one core, with the tokens that it verified and the keys that
/// it fetched: each core makes its own.
#[derive(Debug)]
pub struct OidcProvider {
    issuers: HashMap<String, Issuer>,
    verified_tokens: TokenCache,
}

impl OidcProvider {
    /// The provider of the parameters `json_param`, as Go's
    /// `NewOIDCProvider`. It fetches the discovery document of each issuer
    /// that has no static key file with `client`, on `runtime`, and the keys
    /// when the first token needs them.
    ///
    /// # Errors
    ///
    /// Parameters that aren't JSON, or that [`OidcOptions::validate`]
    /// refuses; a file of static keys that can't be loaded, or an issuer whose
    /// discovery document can't be fetched.
    pub async fn new(
        runtime: &Runtime,
        client: &HttpClient,
        json_param: &str,
    ) -> Result<OidcProvider, OidcError> {
        let options: OidcOptions = serde_json::from_str(json_param)?;
        options.validate()?;
        let mut issuers = HashMap::new();
        for (url, config) in options.issuers() {
            let audiences: Vec<String> = config
                .allowed_audiences
                .split(',')
                .map(|audience| audience.trim().to_owned())
                .collect();
            let keys = match config.static_key_file.is_empty() {
                false => IssuerKeys::Static(static_key_verifier(&url, &audiences, &config)?),
                true => {
                    let metadata = ProviderMetadata::discover(runtime, client, &url).await;
                    let metadata = metadata.map_err(|reason| OidcError::Discovery {
                        issuer: url.clone(),
                        reason,
                    })?;
                    IssuerKeys::Remote(RemoteKeySet::new(client.clone(), metadata, &audiences))
                }
            };
            let user_name_claim = match config.user_name_claim.is_empty() {
                true => DEFAULT_USER_NAME_CLAIM.to_owned(),
                false => config.user_name_claim,
            };
            let issuer = Issuer {
                keys,
                user_name_claim,
            };
            issuers.insert(url, issuer);
        }
        Ok(OidcProvider {
            issuers,
            verified_tokens: TokenCache::default(),
        })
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
        let claims = jsonwebtoken::dangerous::insecure_decode_claims::<UnverifiedIssuer>(token);
        let Ok(UnverifiedIssuer { iss }) = claims else {
            return Err(unauthenticated("malformed token"));
        };
        let Some(issuer) = self.issuers.get(&iss) else {
            return Err(unauthenticated("unknown issuer"));
        };
        let id_token: IdToken = match &issuer.keys {
            IssuerKeys::Static(verifier) => verifier.verify(token)?,
            IssuerKeys::Remote(key_set) => key_set.verify(runtime, token).await?,
        };
        let Some(Value::String(user_name)) = id_token.claims.get(&issuer.user_name_claim) else {
            return Err(unauthenticated("username not found"));
        };
        self.verified_tokens
            .put(token, user_name, id_token.expiry, now);
        Ok(user_name.clone())
    }
}

impl AuthenticationProvider for OidcProvider {
    fn authenticate<'a>(&'a self, runtime: &'a Runtime, token: &'a str) -> Authenticated<'a> {
        Box::pin(self.authenticate_token(runtime, token))
    }
}

#[derive(Deserialize)]
struct UnverifiedIssuer {
    #[serde(default)]
    iss: String,
}

fn unauthenticated(reason: &str) -> AuthError {
    AuthError::Unauthenticated(format!("{reason}: unauthenticated"))
}

fn static_key_verifier(
    url: &str,
    audiences: &[String],
    config: &IssuerConfig,
) -> Result<IdTokenVerifier, OidcError> {
    let keys = load_public_keys_from_file(&config.static_key_file).map_err(|reason| {
        OidcError::StaticKeyFile {
            issuer: url.to_owned(),
            reason,
        }
    })?;
    Ok(IdTokenVerifier::with_keys(url, audiences, keys))
}

fn load_public_keys_from_file(path: &str) -> Result<Vec<DecodingKey>, String> {
    let data = std::fs::read(path).map_err(|error| format!("failed to read key file: {error}"))?;
    let blocks = pem::parse_many(&data).map_err(|error| format!("{error}"))?;
    let mut keys = Vec::new();
    for block in blocks {
        let tag = match block.tag() {
            "PUBLIC KEY" | "EC PUBLIC KEY" => "PUBLIC KEY",
            tag @ ("RSA PUBLIC KEY" | "CERTIFICATE") => tag,
            _ => continue,
        };
        let pem = pem::encode(&pem::Pem::new(tag, block.contents()));
        let key = DecodingKey::from_rsa_pem(pem.as_bytes())
            .or_else(|_| DecodingKey::from_ec_pem(pem.as_bytes()))
            .or_else(|_| DecodingKey::from_ed_pem(pem.as_bytes()))
            .map_err(|error| format!("failed to parse {} block: {error}", block.tag()))?;
        keys.push(key);
    }
    if keys.is_empty() {
        return Err("no public keys found in file".to_owned());
    }
    Ok(keys)
}
