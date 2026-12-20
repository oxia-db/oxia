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

use std::io;

use buffa::{EnumValue, Message};
use bytes::Bytes;
use clap::{ArgAction, Args};
use http::HeaderMap;
use oxia_common::constant::DEFAULT_INTERNAL_PORT;
use oxia_common::option::Duration;
use oxia_common::rpc::client_pool::ClientPool;
use oxia_common::security::TlsOptions;
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::grpc::health::v1::{HealthCheckRequest, HealthCheckResponse};
use oxia_runtime::Runtime;

use crate::common::tls_version::parse_tls_version;

const HEALTH_CHECK: &str = "/grpc.health.v1.Health/Check";

#[derive(Debug, Args)]
#[command(
    about = "Check the health of a running service",
    long_about = "Check the gRPC health endpoint of a running coordinator or data server, e.g. in a Kubernetes probe."
)]
pub(crate) struct Cmd {
    /// Server host
    #[arg(long, default_value = "")]
    host: String,
    /// Server port
    #[arg(long, default_value_t = DEFAULT_INTERNAL_PORT)]
    port: u16,
    /// Health check timeout
    #[arg(long, default_value = "10s")]
    timeout: Duration,
    /// Health check service
    #[arg(long, default_value = "")]
    service: String,
    /// Connect with tls (implied by any other --tls-* flag)
    #[arg(long, default_value_t = false, action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    tls: bool,
    /// Tls client certificate file
    #[arg(long, default_value = "")]
    tls_cert_file: String,
    /// Tls client key file
    #[arg(long, default_value = "")]
    tls_key_file: String,
    /// Tls minimum version
    #[arg(long, default_value_t = 0, value_parser = parse_tls_version)]
    tls_min_version: u16,
    /// Tls maximum version
    #[arg(long, default_value_t = 0, value_parser = parse_tls_version)]
    tls_max_version: u16,
    /// Tls trusted ca file
    #[arg(long, default_value = "")]
    tls_trusted_ca_file: String,
    /// Tls insecure skip verify
    #[arg(long, default_value_t = false, action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    tls_insecure_skip_verify: bool,
    /// Tls server name
    #[arg(long, default_value = "")]
    tls_server_name: String,
}

impl Cmd {
    pub(crate) fn exec(&self) -> io::Result<()> {
        let tls = self.tls_options().try_into_client_tls_conf();
        let tls = tls.map_err(io::Error::other)?;
        let host = if self.host.is_empty() {
            "localhost"
        } else {
            &self.host
        };
        let target = format!("{host}:{}", self.port);
        let request = HealthCheckRequest {
            service: self.service.clone(),
            ..HealthCheckRequest::default()
        };
        let request = Bytes::from(request.encode_to_vec());
        let timeout = Some(self.timeout.to_duration());
        let checked = Runtime::block_on_compio(|runtime| async move {
            let pool = ClientPool::new(&runtime, tls, None);
            let checked = async {
                let connection = pool.health_rpc(&target)?;
                connection
                    .invoke(HEALTH_CHECK, request, HeaderMap::new(), timeout)
                    .await
            };
            let checked = checked.await;
            pool.close();
            checked
        })?;
        let response = checked.map_err(io::Error::other)?;
        let response =
            HealthCheckResponse::decode_from_slice(&response).map_err(io::Error::other)?;
        if response.status != EnumValue::from(ServingStatus::SERVING) {
            return Err(io::Error::other("unhealthy"));
        }
        Ok(())
    }

    fn tls_options(&self) -> TlsOptions {
        let options = TlsOptions {
            cert_file: self.tls_cert_file.clone(),
            key_file: self.tls_key_file.clone(),
            min_version: self.tls_min_version,
            max_version: self.tls_max_version,
            trusted_ca_file: self.tls_trusted_ca_file.clone(),
            insecure_skip_verify: self.tls_insecure_skip_verify,
            server_name: self.tls_server_name.clone(),
            ..TlsOptions::default()
        };
        let enabled = self.tls
            || !options.cert_file.is_empty()
            || !options.key_file.is_empty()
            || !options.trusted_ca_file.is_empty()
            || !options.server_name.is_empty()
            || options.insecure_skip_verify
            || options.min_version != 0
            || options.max_version != 0;
        TlsOptions {
            enabled: Some(enabled),
            ..options
        }
    }
}

#[cfg(test)]
mod tests;
