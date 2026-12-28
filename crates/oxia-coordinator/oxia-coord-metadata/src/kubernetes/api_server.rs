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

//! Where the API server is, and who the coordinator is there.

use std::env;
use std::path::PathBuf;

use crate::error::MetadataError;

#[cfg(test)]
#[path = "../test/kubernetes/api_server.rs"]
mod tests;

/// Where Kubernetes puts the files of the service account of a pod.
const SERVICE_ACCOUNT: &str = "/var/run/secrets/kubernetes.io/serviceaccount";

/// The API server of Kubernetes, and the service account that the coordinator is there.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiServer {
    /// Its address, such as `https://10.96.0.1:443`.
    pub address: String,
    /// The file of the authorities that its certificate is checked with. It is read once.
    pub ca_file: String,
    /// The file of the token of the service account. It is read again for each request, as Kubernetes
    /// replaces the token before it expires.
    pub token_file: PathBuf,
}

impl ApiServer {
    /// The API server of the cluster that this process runs in, and the service account of its pod, as
    /// client-go's `InClusterConfig`.
    ///
    /// # Errors
    ///
    /// This process isn't in a pod.
    pub fn from_pod() -> Result<Self, MetadataError> {
        let host = env::var("KUBERNETES_SERVICE_HOST").unwrap_or_default();
        let port = env::var("KUBERNETES_SERVICE_PORT").unwrap_or_default();
        Self::try_new(&host, &port)
    }

    /// The API server on `host` and `port`, and the service account of this pod.
    fn try_new(host: &str, port: &str) -> Result<Self, MetadataError> {
        if host.is_empty() || port.is_empty() {
            return Err(MetadataError::ProviderFailed(
                "no Kubernetes here: KUBERNETES_SERVICE_HOST and KUBERNETES_SERVICE_PORT, which a pod has, \
                 aren't set"
                    .to_owned(),
            ));
        }
        let address = match host.contains(':') {
            true => format!("https://[{host}]:{port}"),
            false => format!("https://{host}:{port}"),
        };
        Ok(Self {
            address,
            ca_file: format!("{SERVICE_ACCOUNT}/ca.crt"),
            token_file: format!("{SERVICE_ACCOUNT}/token").into(),
        })
    }
}
