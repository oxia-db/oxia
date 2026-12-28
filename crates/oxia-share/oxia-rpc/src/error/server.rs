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

//! Why the server of a port can't be made.

use std::io;

use oxia_tls::TlsError;

/// Why the gRPC server of a port can't be made from its configuration.
#[derive(Debug, thiserror::Error)]
pub enum GrpcServerError {
    /// Its TLS can't be configured.
    #[error(transparent)]
    TlsInvalid(#[from] TlsError),
    /// Its address isn't one, or is taken.
    #[error("failed to start the {name} server on {bind_address}: {source}")]
    BindFailed {
        /// The name of the port.
        name: String,
        /// The address, as the configuration gives it.
        bind_address: String,
        /// Why.
        source: io::Error,
    },
}
