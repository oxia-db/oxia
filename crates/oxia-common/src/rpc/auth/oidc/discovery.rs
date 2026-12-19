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

//! What Go's `oidc.go` takes from go-oidc besides the verification of a
//! token: the discovery document of an issuer, and the keys that it
//! publishes, which make the verifier of its tokens.
//!
//! The keys are fetched once a token needs one that the verifier hasn't, over
//! HTTP/1.1 or HTTPS, with the certificates of the system, through no proxy,
//! as Go's HTTP client fetches them.

use std::cell::RefCell;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use compio::net::TcpStream;
use compio_tls::TlsConnector;
use compio_tls::rustls::ClientConfig;
use http::header::{CACHE_CONTROL, HOST, LOCATION, USER_AGENT};
use http::{Request, StatusCode, Uri};
use http_body_util::{BodyExt, Empty};
use jsonwebtoken::jwk::{Jwk, JwkSet};
use oxia_runtime::Runtime;
use serde::Deserialize;
use serde_json::Value;
use tokio::io::{AsyncRead, AsyncWrite};

use super::super::AuthError;
use super::verifier::{IdToken, IdTokenVerifier, NO_KEY};
use crate::rpc::tcp::{self, HyperIo, TcpIo, TlsIo};
use crate::security::ClientTlsConfig;

#[cfg(test)]
mod tests;

/// How long a fetch takes at most: the timeout of Go's HTTP client.
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);

/// The redirects that a fetch follows at most, as Go's HTTP client.
const MAX_REDIRECTS: usize = 10;

/// The keys that an issuer publishes, as go-oidc's `RemoteKeySet`, and the
/// verifier of the tokens that they make. Each core fetches its own.
#[derive(Debug, Clone)]
pub(in crate::rpc::auth) struct RemoteKeySet {
    issuer: String,
    audiences: Vec<String>,
    jwks_url: String,
    verifier: RefCell<Option<IdTokenVerifier>>,
}

impl RemoteKeySet {
    /// Verifies `raw` with the keys fetched last, and with the keys that the
    /// issuer publishes now when none of them verifies it.
    pub(in crate::rpc::auth) async fn verify(
        &self,
        runtime: &Runtime,
        raw: &str,
    ) -> Result<IdToken, AuthError> {
        if let Some(verifier) = self.verifier.borrow().as_ref() {
            match verifier.verify(raw) {
                Err(AuthError::Verify(error)) if error == NO_KEY => {}
                verified => return verified,
            }
        }
        let jwk_set = self.update_keys(runtime).await.map_err(|error| {
            AuthError::Verify(format!("failed to verify signature: fetching keys {error}"))
        })?;
        let verifier = IdTokenVerifier::with_jwk_set(&self.issuer, &self.audiences, &jwk_set);
        let verified = verifier.verify(raw);
        *self.verifier.borrow_mut() = Some(verifier);
        verified
    }

    /// The keys of the issuer, without those that `jsonwebtoken` can't read.
    async fn update_keys(&self, runtime: &Runtime) -> Result<JwkSet, String> {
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
        let key_set: KeySetJson = serde_json::from_slice(response.body())
            .map_err(|error| format!("oidc: failed to decode keys: {error} {body}"))?;
        let keys = key_set.keys.into_iter();
        let keys = keys.filter_map(|key| serde_json::from_value::<Jwk>(key).ok());
        Ok(JwkSet {
            keys: keys.collect(),
        })
    }
}

/// What an issuer's discovery document says, as go-oidc's `Provider`.
#[derive(Debug, Clone)]
pub(in crate::rpc::auth) struct Provider {
    issuer: String,
    jwks_url: String,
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
        Ok(Provider {
            issuer: issuer.to_owned(),
            jwks_url: provider.jwks_uri,
        })
    }

    /// The keys of the issuer, for the tokens of one of `audiences`, as
    /// go-oidc's `Verifier`: none fetched yet.
    pub(in crate::rpc::auth) fn key_set(&self, audiences: &[String]) -> RemoteKeySet {
        RemoteKeySet {
            issuer: self.issuer.clone(),
            audiences: audiences.to_vec(),
            jwks_url: self.jwks_url.clone(),
            verifier: RefCell::default(),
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
    exchange(runtime, io, uri, no_cache)
        .await
        .map_err(|error| error.to_string())
}

async fn exchange<I>(
    runtime: &Runtime,
    io: I,
    uri: &Uri,
    no_cache: bool,
) -> Result<http::Response<Bytes>, Box<dyn std::error::Error>>
where
    I: AsyncRead + AsyncWrite + Unpin + 'static,
{
    let (mut sender, connection) = hyper::client::conn::http1::handshake(HyperIo(io)).await?;
    let _driver = runtime.spawn(connection);
    let authority = uri.authority().map_or("", |authority| authority.as_str());
    let path = uri.path_and_query().map_or("/", |path| path.as_str());
    let mut request = Request::get(path)
        .header(HOST, authority)
        .header(USER_AGENT, "Go-http-client/1.1");
    if no_cache {
        request = request.header(CACHE_CONTROL, "no-cache");
    }
    let request = request.body(Empty::<Bytes>::new())?;
    let response = sender.send_request(request).await?;
    let (parts, body) = response.into_parts();
    let body = body.collect().await?;
    Ok(http::Response::from_parts(parts, body.to_bytes()))
}
