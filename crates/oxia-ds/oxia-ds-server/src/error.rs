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

//! The error of the data server.

use grpc_compio::transport;
use oxia_ds_config::error::ConfigError;
use oxia_rpc::error::GrpcServerError;
use oxia_tls::TlsError;

pub use oxia_ds_slot::error::SlotError;

/// Why the data server doesn't start, or fails once it does.
///
/// The name of a variant is the thing, then what went wrong with it.
#[derive(Debug, thiserror::Error)]
pub enum DataServerError {
    /// The configuration can't be read, or is refused.
    #[error(transparent)]
    ConfigInvalid(#[from] ConfigError),
    /// The TLS of the replication, or of the metrics, can't be configured.
    #[error(transparent)]
    TlsInvalid(#[from] TlsError),
    /// A port can't be bound, that of the metrics too, or its TLS can't be configured.
    #[error(transparent)]
    PortFailed(#[from] GrpcServerError),
    /// The metrics can't be served.
    #[error(transparent)]
    MetricsFailed(#[from] oxia_metrics::StartError),
    /// The slots don't start, or one failed.
    #[error(transparent)]
    SlotFailed(#[from] SlotError),
}

/// The thread of a slot failed.
impl From<transport::Error> for DataServerError {
    fn from(error: transport::Error) -> Self {
        SlotError::from(error).into()
    }
}
