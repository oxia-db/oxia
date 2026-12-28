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

//! The requests to the API server.

use std::error::Error;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http::header::{ACCEPT, CONTENT_TYPE, USER_AGENT};
use http::{Method, StatusCode};
use oxia_rt::timeout;
use oxia_tls::TlsOptions;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use super::api_server::ApiServer;
use super::lease::Lease;
use super::objects::{ConfigMap, PartialObject, Status};
use super::watch::ConfigMapWatch;
use crate::error::MetadataError;

#[cfg(test)]
#[path = "../test/kubernetes/client.rs"]
mod tests;

/// Who writes the documents, as Go's `fieldManager`: one with another name would own them beside Go's.
const FIELD_MANAGER: &str = "oxia-coordinator";

/// How long a request may take, as Go's `k8sRequestTimeout`.
pub(super) const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// How long a request for the Lease may take: half of the time that its holder has to renew it, as in
/// client-go's `resourcelock.NewFromKubeconfig`, so that one that hangs leaves time for another.
const LEASE_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

/// How long the API server keeps a watch open. It is less than the few minutes after which the load
/// balancers of the clouds forget a silent connection, without a word to either side.
pub(super) const WATCH_DURATION: Duration = Duration::from_secs(120);

const JSON: &str = "application/json";

/// Asks for the metadata of the object alone: a document may have a megabyte, which its writer knows.
const JSON_METADATA: &str = "application/json;as=PartialObjectMetadata;g=meta.k8s.io;v=v1";

/// A client of the API server, for the `ConfigMap`s and the Leases of a namespace.
#[derive(Debug)]
pub(super) struct Client {
    http: cyper::Client,
    token_file: PathBuf,
    /// The URL of the `ConfigMap`s.
    config_maps: String,
    /// The URL of the Leases.
    leases: String,
}

/// A request.
struct Call<'a> {
    method: Method,
    url: String,
    accept: &'a str,
    content_type: &'a str,
    body: String,
}

/// The whole answer to a request.
struct Answer {
    /// The request, for the errors.
    what: String,
    status: StatusCode,
    body: Bytes,
}

impl Client {
    /// The client of `namespace`. It connects as it sends its first request.
    ///
    /// # Errors
    ///
    /// The file of the authorities can't be read, or has none.
    pub fn try_new(server: ApiServer, namespace: &str) -> Result<Self, MetadataError> {
        let ApiServer {
            address,
            ca_file,
            token_file,
        } = server;
        let tls = TlsOptions {
            enabled: Some(true),
            trusted_ca_file: ca_file,
            ..TlsOptions::default()
        };
        let tls = tls
            .try_into_client_tls_conf()
            .map_err(|error| failed("the TLS of the API server", &error))?
            .expect("checked: TLS is on");
        let mut tls = (*tls.config).clone();
        // cyper speaks HTTP/1.1 here
        tls.alpn_protocols.clear();
        let http = cyper::Client::builder()
            .use_rustls(Arc::new(tls))
            .build()
            // coverage-ignore: it fails as it makes a TLS configuration, and has one
            .map_err(|error| failed("the client of the API server", &error))?;
        Ok(Self {
            http,
            token_file,
            config_maps: format!("{address}/api/v1/namespaces/{namespace}/configmaps"),
            leases: format!("{address}/apis/coordination.k8s.io/v1/namespaces/{namespace}/leases"),
        })
    }

    /// The `ConfigMap` `name`, or `None` if there is none.
    pub async fn config_map(&self, name: &str) -> Result<Option<ConfigMap>, MetadataError> {
        let call = Call::get(format!("{}/{name}", self.config_maps));
        self.call(call, REQUEST_TIMEOUT).await?.object_if_any()
    }

    /// Creates the `ConfigMap` `name` with `annotations`, and with `value` at `key`, and returns its version, or
    /// `None` if there is one already.
    pub async fn create_config_map(
        &self,
        name: &str,
        annotations: &Value,
        key: &str,
        value: &str,
    ) -> Result<Option<String>, MetadataError> {
        let config_map = json!({
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": { "name": name, "annotations": annotations },
            "data": { key: value },
        });
        let call = Call {
            method: Method::POST,
            accept: JSON_METADATA,
            body: config_map.to_string(),
            ..Call::get(self.config_maps.clone())
        };
        let answer = self.call(call, REQUEST_TIMEOUT).await?;
        match answer.status {
            StatusCode::CONFLICT => Ok(None),
            _ => answer.stored_version().map(Some),
        }
    }

    /// Stores `annotations`, and `value` at `key`, in the `ConfigMap` `name`, if its version is still `version`,
    /// and returns its new version, or `None` if it has another one.
    ///
    /// It is a server-side apply, as Go's: what others added to the `ConfigMap`, such as labels, stays. The
    /// API server creates one that was deleted again, whatever `version` is, and keeps the version of one that it
    /// doesn't change.
    pub async fn apply_config_map(
        &self,
        name: &str,
        version: &str,
        annotations: &Value,
        key: &str,
        value: &str,
    ) -> Result<Option<String>, MetadataError> {
        let config_map = json!({
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": { "name": name, "resourceVersion": version, "annotations": annotations },
            "data": { key: value },
        });
        let url = &self.config_maps;
        let call = Call {
            method: Method::PATCH,
            accept: JSON_METADATA,
            content_type: "application/apply-patch+yaml",
            body: config_map.to_string(),
            ..Call::get(format!(
                "{url}/{name}?fieldManager={FIELD_MANAGER}&force=true"
            ))
        };
        let answer = self.call(call, REQUEST_TIMEOUT).await?;
        match answer.status {
            StatusCode::CONFLICT | StatusCode::NOT_FOUND => Ok(None),
            _ => answer.stored_version().map(Some),
        }
    }

    /// Watches the `ConfigMap` `name`. The first event says that it is there, if it is.
    pub async fn watch_config_map(&self, name: &str) -> Result<ConfigMapWatch, MetadataError> {
        let (url, seconds) = (&self.config_maps, WATCH_DURATION.as_secs());
        let call = Call {
            accept: JSON_METADATA,
            ..Call::get(format!(
                "{url}?watch=true&fieldSelector=metadata.name%3D{name}&timeoutSeconds={seconds}"
            ))
        };
        let what = call.what();
        let response = within(&what, REQUEST_TIMEOUT, self.send(call)).await?;
        if response.status() != StatusCode::OK {
            // What it says is of no more use than the status, and may take for ever
            return Err(MetadataError::ProviderFailed(format!(
                "{what}: {}",
                response.status()
            )));
        }
        Ok(ConfigMapWatch::new(what, response))
    }

    /// The Lease `name`, or `None` if there is none.
    pub async fn lease(&self, name: &str) -> Result<Option<Lease>, MetadataError> {
        let call = Call::get(format!("{}/{name}", self.leases));
        self.call(call, LEASE_REQUEST_TIMEOUT)
            .await?
            .object_if_any()
    }

    /// Creates `lease`, and returns it as it is stored.
    ///
    /// # Errors
    ///
    /// There is one already, among others.
    pub async fn create_lease(&self, lease: &Lease) -> Result<Lease, MetadataError> {
        let call = Call {
            method: Method::POST,
            body: json!(lease).to_string(),
            ..Call::get(self.leases.clone())
        };
        self.call(call, LEASE_REQUEST_TIMEOUT).await?.object()
    }

    /// Stores `lease` as the Lease `name`, and returns it as it is stored.
    ///
    /// # Errors
    ///
    /// Someone else changed the Lease since `lease` was read, among others.
    pub async fn update_lease(&self, name: &str, lease: &Lease) -> Result<Lease, MetadataError> {
        let call = Call {
            method: Method::PUT,
            body: json!(lease).to_string(),
            ..Call::get(format!("{}/{name}", self.leases))
        };
        self.call(call, LEASE_REQUEST_TIMEOUT).await?.object()
    }

    /// Sends `call`, and reads the answer to its end, within `limit`.
    async fn call(&self, call: Call<'_>, limit: Duration) -> Result<Answer, MetadataError> {
        let what = call.what();
        let (status, body) = within(&what, limit, async {
            let response = self.send(call).await?;
            let status = response.status();
            let body = response.bytes().await;
            Ok((status, body.map_err(|error| failed(&what, &error))?))
        })
        .await?;
        Ok(Answer { what, status, body })
    }

    /// Sends `call`, and returns the head of the answer.
    async fn send(&self, call: Call<'_>) -> Result<cyper::Response, MetadataError> {
        let what = call.what();
        // The file is in memory: Kubernetes mounts a tmpfs
        let token = fs::read_to_string(&self.token_file)
            .map_err(|error| failed(&format!("the token {}", self.token_file.display()), &error))?;
        let request = self
            .http
            .request(call.method, call.url)
            .and_then(|request| request.bearer_auth(token.trim()))
            .and_then(|request| request.header(USER_AGENT, FIELD_MANAGER))
            .and_then(|request| request.header(ACCEPT, call.accept))
            .and_then(|request| request.header(CONTENT_TYPE, call.content_type))
            .map_err(|error| failed(&what, &error))?;
        let sent = request.body(call.body).send().await;
        sent.map_err(|error| failed(&what, &error))
    }
}

impl Call<'_> {
    /// A request for what is at `url`.
    fn get(url: String) -> Self {
        Self {
            method: Method::GET,
            url,
            accept: JSON,
            content_type: JSON,
            body: String::new(),
        }
    }

    /// The request, for the errors.
    fn what(&self) -> String {
        format!("{} {}", self.method, self.url)
    }
}

impl Answer {
    /// The object of the answer.
    ///
    /// # Errors
    ///
    /// The API server refused the request, or the answer isn't one of its objects.
    fn object<T: DeserializeOwned>(&self) -> Result<T, MetadataError> {
        if !self.status.is_success() {
            let status: Status = serde_json::from_slice(&self.body).unwrap_or_default();
            return Err(MetadataError::ProviderFailed(format!(
                "{}: {}: {}",
                self.what, self.status, status.message
            )));
        }
        serde_json::from_slice(&self.body).map_err(|error| failed(&self.what, &error))
    }

    /// The object of the answer, or `None` if there is none.
    fn object_if_any<T: DeserializeOwned>(&self) -> Result<Option<T>, MetadataError> {
        match self.status {
            StatusCode::NOT_FOUND => Ok(None),
            _ => self.object().map(Some),
        }
    }

    /// The version of the object that the request stored.
    fn stored_version(&self) -> Result<String, MetadataError> {
        let stored: PartialObject = self.object()?;
        Ok(stored.metadata.resource_version)
    }
}

/// Waits for `answer`, what the request `what` waits for, for at most `limit`.
pub(super) async fn within<T>(
    what: &str,
    limit: Duration,
    answer: impl Future<Output = Result<T, MetadataError>>,
) -> Result<T, MetadataError> {
    timeout(limit, answer)
        .await
        .map_err(|error| failed(what, &error))?
}

/// The error of `what`, which failed with `error`, with the causes that hyper's errors leave out of their
/// text.
pub(super) fn failed(what: &str, error: &dyn Error) -> MetadataError {
    let mut text = format!("{what}: {error}");
    let mut source = error.source();
    while let Some(cause) = source {
        let cause_text = cause.to_string();
        if !text.contains(&cause_text) {
            text = format!("{text}: {cause_text}");
        }
        source = cause.source();
    }
    MetadataError::ProviderFailed(text)
}
