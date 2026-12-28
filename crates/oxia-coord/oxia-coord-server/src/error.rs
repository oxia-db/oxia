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

//! The error of the coordinator's start and close.

use grpc_compio::transport;
use oxia_coord_config::error::ConfigError;
use oxia_rpc::error::GrpcServerError;
use oxia_tls::TlsError;

/// Why the configuration of a coordinator is refused, why the coordinator doesn't start, or fails once it does.
///
/// The name of a variant is the thing, then what went wrong with it.
#[derive(Debug, thiserror::Error)]
pub enum ServerError {
    /// The configuration is refused.
    #[error(transparent)]
    ConfigInvalid(#[from] ConfigError),
    /// The TLS of a port, of the metrics, or of the connections to the data servers can't be configured.
    #[error(transparent)]
    TlsInvalid(#[from] TlsError),
    /// A port can't be bound, or its TLS can't be configured.
    #[error(transparent)]
    PortFailed(#[from] GrpcServerError),
    /// The metrics can't be served.
    #[error(transparent)]
    MetricsFailed(#[from] oxia_metrics::StartError),
    /// The slot of the coordinator failed: it panicked, or it can't start, such as without the place of the
    /// metadata, or with an authentication that can't be configured.
    #[error(transparent)]
    SlotFailed(#[from] transport::Error),
}
