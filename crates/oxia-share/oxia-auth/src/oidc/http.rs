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

//! The HTTP client that fetches the documents of an OIDC issuer: cyper, on
//! compio, with a limit on the time and on the size of a document.

use std::error::Error;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use compio_tls::rustls::ClientConfig;
use oxia_rt::Runtime;
use oxia_tls::ClientTlsConfig;
use serde::de::DeserializeOwned;

#[cfg(test)]
#[path = "../test/oidc/http.rs"]
mod tests;

/// How long a fetch may take, as Go's provider gives its HTTP client.
pub const HTTP_TIMEOUT: Duration = Duration::from_secs(30);

/// The largest document that a fetch reads.
pub const MAX_BODY_SIZE: usize = 1 << 20;

/// The client that gets the JSON documents of an issuer, over `http` or
/// `https`. As Go's, it follows redirects, and takes the proxies of the
/// environment. It opens its connections for each document: cyper's belong to
/// the thread that opened them, and the provider that keeps this client moves
/// to its slot.
///
/// In a simulated build, each fetch fails: cyper runs on the real compio.
#[derive(Debug, Clone)]
pub struct HttpClient {
    #[cfg_attr(compio_sim, expect(dead_code, reason = "no fetch in a simulation"))]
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
            .unwrap_or_else(|_| Err(format!("timed out after {:?}", self.timeout).into()))
            .map_err(|error| format!("get {url}: {}", describe(&*error)))?;
        serde_json::from_slice(&body).map_err(|error| format!("decode {url}: {error}"))
    }

    #[cfg_attr(
        compio_sim,
        expect(unused_variables, reason = "no fetch in a simulation")
    )]
    async fn get(&self, url: &str) -> Result<Vec<u8>, Box<dyn Error>> {
        #[cfg(compio_sim)]
        return Err("a simulation has no HTTP client".into());
        #[cfg(not(compio_sim))]
        fetch(Arc::clone(&self.tls), url).await
    }
}

#[cfg(not(compio_sim))]
async fn fetch(tls: Arc<ClientConfig>, url: &str) -> Result<Vec<u8>, Box<dyn Error>> {
    use futures_util::TryStreamExt;
    use http::StatusCode;
    use http::header::ACCEPT;

    let client = cyper::Client::builder().use_rustls(tls).build()?;
    let request = client.get(url)?.header(ACCEPT, "application/json")?;
    let response = request.send().await?;
    if response.status() != StatusCode::OK {
        return Err(format!("unexpected status {}", response.status()).into());
    }
    let mut chunks = Box::pin(response.bytes_stream());
    let mut body = Vec::new();
    while let Some(chunk) = chunks.try_next().await? {
        if body.len() + chunk.len() > MAX_BODY_SIZE {
            return Err("length limit exceeded".into());
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

/// `error` with its causes, which the text of hyper's errors leaves out.
fn describe(error: &dyn Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        let cause_text = cause.to_string();
        if !text.contains(&cause_text) {
            text = format!("{text}: {cause_text}");
        }
        source = cause.source();
    }
    text
}
