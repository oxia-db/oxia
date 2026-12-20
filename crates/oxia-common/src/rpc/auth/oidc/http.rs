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

//! The HTTP client that fetches the documents of an OIDC issuer: hyper's
//! HTTP/1.1 client over the transport's TCP and TLS on compio.

use std::error::Error;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use compio::net::TcpStream;
use compio_tls::TlsConnector;
use compio_tls::rustls::ClientConfig;
use http::header::{ACCEPT, HOST, USER_AGENT};
use http::{Request, StatusCode, Uri};
use http_body_util::{BodyExt, Empty, Limited};
use oxia_runtime::Runtime;
use serde::de::DeserializeOwned;
use tokio::io::{AsyncRead, AsyncWrite};

use crate::rpc::tcp::{self, HyperIo, TcpIo, TlsIo};
use crate::security::ClientTlsConfig;

#[cfg(test)]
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
        let fetched = runtime.timeout(self.timeout, self.get(runtime, url)).await;
        let body = fetched
            .unwrap_or_else(|_| Err(format!("timed out after {:?}", self.timeout)))
            .map_err(|error| format!("get {url}: {error}"))?;
        serde_json::from_slice(&body).map_err(|error| format!("decode {url}: {error}"))
    }

    async fn get(&self, runtime: &Runtime, url: &str) -> Result<Bytes, String> {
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
            return request(runtime, TcpIo::new(stream), &uri).await;
        }
        let connector = TlsConnector::from(Arc::clone(&self.tls));
        let stream = connector
            .connect(host, stream)
            .await
            .map_err(|error| format!("{error}"))?;
        request(runtime, TlsIo::new(stream), &uri).await
    }
}

async fn request<I>(runtime: &Runtime, io: I, uri: &Uri) -> Result<Bytes, String>
where
    I: AsyncRead + AsyncWrite + Unpin + 'static,
{
    exchange(runtime, io, uri)
        .await
        .map_err(|error| format!("{error}"))
}

async fn exchange<I>(
    runtime: &Runtime,
    io: I,
    uri: &Uri,
) -> Result<Bytes, Box<dyn Error + Send + Sync>>
where
    I: AsyncRead + AsyncWrite + Unpin + 'static,
{
    let (mut sender, connection) = hyper::client::conn::http1::handshake(HyperIo(io)).await?;
    let _connection = runtime.spawn(connection);
    let authority = uri.authority().map_or("", |authority| authority.as_str());
    let path = uri.path_and_query().map_or("/", |path| path.as_str());
    let request = Request::get(path)
        .header(HOST, authority)
        .header(USER_AGENT, "oxia")
        .header(ACCEPT, "application/json")
        .body(Empty::<Bytes>::new())?;
    let response = sender.send_request(request).await?;
    if response.status() != StatusCode::OK {
        return Err(format!("unexpected status {}", response.status()).into());
    }
    let body = Limited::new(response.into_body(), MAX_BODY_SIZE);
    let body = body.collect().await?;
    Ok(body.to_bytes())
}
