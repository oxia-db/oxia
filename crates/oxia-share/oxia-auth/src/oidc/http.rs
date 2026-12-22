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

//! The HTTP client that fetches the documents of an OIDC issuer: the
//! HTTP/1.1 client of `rpc::http1` over TCP and TLS on compio.

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use compio::net::TcpStream;
use compio_tls::TlsConnector;
use compio_tls::rustls::ClientConfig;
use futures_io::{AsyncRead, AsyncWrite};
use http::Uri;
use oxia_rt::Runtime;
use serde::de::DeserializeOwned;

use oxia_http::http1;
use oxia_http::tcp::{self, TcpIo, TlsIo};
use oxia_tls::ClientTlsConfig;

#[cfg(test)]
#[path = "../test/oidc/http.rs"]
mod tests;

/// How long a fetch may take, as Go's provider gives its HTTP client.
pub const HTTP_TIMEOUT: Duration = Duration::from_secs(30);

/// The largest document that a fetch reads.
pub const MAX_BODY_SIZE: usize = 1 << 20;

/// The client that gets the JSON documents of an issuer, over `http` or
/// `https`. It opens a connection for each document, and doesn't follow
/// redirects.
#[derive(Debug, Clone)]
pub struct HttpClient {
    tls: Arc<ClientConfig>,
    timeout: Duration,
}

impl HttpClient {
    /// The client that trusts the system's authorities, within
    /// [`HTTP_TIMEOUT`].
    pub fn system() -> HttpClient {
        static CONFIG: OnceLock<Arc<ClientConfig>> = OnceLock::new();
        let tls = CONFIG.get_or_init(|| {
            let mut config = (*ClientTlsConfig::system().config).clone();
            config.alpn_protocols.clear();
            Arc::new(config)
        });
        HttpClient::new(Arc::clone(tls), HTTP_TIMEOUT)
    }

    /// The client of the TLS configuration `tls`, whose fetches take at most
    /// `timeout`. It speaks HTTP/1.1 alone, so `tls` must not offer HTTP/2
    /// with ALPN.
    #[must_use]
    pub fn new(tls: Arc<ClientConfig>, timeout: Duration) -> HttpClient {
        HttpClient { tls, timeout }
    }

    /// Gets the JSON document at `url`, and decodes it.
    ///
    /// # Errors
    ///
    /// The reason, as text, when the URL is neither `http` nor `https`, the
    /// server can't be reached, the fetch takes longer than the timeout, the
    /// status isn't `200 OK`, the body is larger than [`MAX_BODY_SIZE`], or it
    /// isn't the JSON of `T`.
    pub async fn get_json<T: DeserializeOwned>(
        &self,
        runtime: &Runtime,
        url: &str,
    ) -> Result<T, String> {
        let fetched = runtime.timeout(self.timeout, self.get(url)).await;
        let body = fetched
            .unwrap_or_else(|_| Err(format!("timed out after {:?}", self.timeout)))
            .map_err(|error| format!("get {url}: {error}"))?;
        serde_json::from_slice(&body).map_err(|error| format!("decode {url}: {error}"))
    }

    async fn get(&self, url: &str) -> Result<Vec<u8>, String> {
        let uri: Uri = url.parse().map_err(|error| format!("{error}"))?;
        let https = match uri.scheme_str() {
            Some("https") => true,
            Some("http") => false,
            _ => return Err("the scheme is neither http nor https".to_owned()),
        };
        let host = uri.host().unwrap_or_default();
        let host = host.trim_start_matches('[').trim_end_matches(']');
        let port = uri.port_u16().unwrap_or(if https { 443 } else { 80 });
        let stream = TcpStream::connect((host, port))
            .await
            .map_err(|error| format!("{error}"))?;
        tcp::set_options(&stream);
        if !https {
            return request(TcpIo::new(stream), &uri).await;
        }
        let connector = TlsConnector::from(Arc::clone(&self.tls));
        let stream = connector
            .connect(host, stream)
            .await
            .map_err(|error| format!("{error}"))?;
        request(TlsIo::new(stream), &uri).await
    }
}

async fn request<I: AsyncRead + AsyncWrite + Unpin>(io: I, uri: &Uri) -> Result<Vec<u8>, String> {
    let authority = uri.authority().map_or("", |authority| authority.as_str());
    let path = uri.path_and_query().map_or("/", |path| path.as_str());
    http1::get(io, authority, path, "application/json", MAX_BODY_SIZE)
        .await
        .map_err(|error| format!("{error}"))
}
