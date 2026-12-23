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
//! compio.

use std::error::Error;
use std::sync::{Arc, OnceLock};
#[cfg(not(compio_sim))]
use std::time::Duration;

use compio_tls::rustls::ClientConfig;
use oxia_rt::Runtime;
use oxia_tls::ClientTlsConfig;
use serde::de::DeserializeOwned;

/// How long a fetch may take, as Go's provider gives its HTTP client.
#[cfg(not(compio_sim))]
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);

/// The client that gets the JSON documents of an issuer, over `http` or
/// `https`. As Go's, it follows redirects, and takes the proxies of the
/// environment. It opens its connections for each document: cyper's belong to
/// the thread that opened them, and the provider that keeps this client moves
/// to its core.
///
/// In a simulated build, each fetch fails: cyper runs on the real compio.
#[derive(Debug, Clone)]
pub struct HttpClient {
    #[cfg_attr(compio_sim, expect(dead_code, reason = "no fetch in a simulation"))]
    tls: Arc<ClientConfig>,
}

impl HttpClient {
    /// The client that trusts the system's authorities.
    pub fn system() -> HttpClient {
        static CONFIG: OnceLock<Arc<ClientConfig>> = OnceLock::new();
        let tls = CONFIG.get_or_init(|| {
            let mut config = (*ClientTlsConfig::system().config).clone();
            // cyper speaks HTTP/1.1 here
            config.alpn_protocols.clear();
            Arc::new(config)
        });
        HttpClient {
            tls: Arc::clone(tls),
        }
    }

    /// Gets the JSON document at `url`, within 30 s, and decodes it.
    ///
    /// # Errors
    ///
    /// The reason, as text, when the fetch fails or takes longer, the status
    /// isn't `200 OK`, or the body isn't the JSON of `T`.
    pub async fn get_json<T: DeserializeOwned>(
        &self,
        runtime: &Runtime,
        url: &str,
    ) -> Result<T, String> {
        let fetched = self.get(runtime, url).await;
        let body = fetched.map_err(|error| format!("get {url}: {}", describe(&*error)))?;
        serde_json::from_slice(&body).map_err(|error| format!("decode {url}: {error}"))
    }

    #[cfg_attr(
        compio_sim,
        expect(unused_variables, reason = "no fetch in a simulation")
    )]
    async fn get(&self, runtime: &Runtime, url: &str) -> Result<Vec<u8>, Box<dyn Error>> {
        #[cfg(compio_sim)]
        return Err("a simulation has no HTTP client".into());
        #[cfg(not(compio_sim))]
        runtime
            .timeout(HTTP_TIMEOUT, fetch(Arc::clone(&self.tls), url))
            .await?
    }
}

#[cfg(not(compio_sim))]
async fn fetch(tls: Arc<ClientConfig>, url: &str) -> Result<Vec<u8>, Box<dyn Error>> {
    let client = cyper::Client::builder().use_rustls(tls).build()?;
    let request = client.get(url)?;
    let request = request.header(http::header::ACCEPT, "application/json")?;
    let response = request.send().await?;
    if response.status() != http::StatusCode::OK {
        return Err(format!("unexpected status {}", response.status()).into());
    }
    Ok(response.bytes().await?.into())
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
