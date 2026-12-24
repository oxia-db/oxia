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

//! Why the options of TLS make no configuration.

use std::io;

use compio_tls::rustls;
use compio_tls::rustls::server::VerifierBuilderError;

/// Why the options of TLS make no configuration.
#[derive(Debug, thiserror::Error)]
pub enum TlsError {
    /// A certificate is needed, and its path is empty: Go's
    /// `ErrInvalidTLSCertFile`.
    #[error("tls cert file path can not be empty")]
    InvalidTlsCertFile,
    /// A private key is needed, and its path is empty: Go's
    /// `ErrInvalidTLSKeyFile`.
    #[error("tls key file path can not be empty")]
    InvalidTlsKeyFile,
    /// The least version is below TLS 1.2.
    #[error("minimum TLS version 0x{0:04x} is below TLS 1.2 (0x0303)")]
    MinVersionBelowTls12(u16),
    /// The greatest version is below the least.
    #[error("maximum TLS version 0x{max:04x} is below minimum 0x{min:04x}")]
    MaxVersionBelowMin {
        /// The greatest version.
        max: u16,
        /// The least version.
        min: u16,
    },
    /// No version between the least and the greatest is one that rustls
    /// speaks, TLS 1.2 or 1.3. Go fails the handshakes instead.
    #[error("no supported TLS version between 0x{min:04x} and 0x{max:04x}")]
    UnsupportedVersions {
        /// The least version.
        min: u16,
        /// The greatest version, or 0 for none.
        max: u16,
    },
    /// A file couldn't be read.
    #[error("open {path}: {source}")]
    Read {
        /// The path of the file.
        path: String,
        /// Why.
        source: io::Error,
    },
    /// A certificate of the trusted authorities doesn't parse.
    #[error("failed to parse certificate in {path}: {source}")]
    ParseCertificate {
        /// The path of the file.
        path: String,
        /// Why.
        source: rustls::Error,
    },
    /// The file of the trusted authorities has no certificate.
    #[error("no valid certificates found in {0}")]
    NoCertificates(String),
    /// The certificate and the private key don't make a pair, as Go's
    /// `LoadX509KeyPair` refuses them.
    #[error("tls: {0}")]
    KeyPair(String),
    /// rustls refuses the configuration.
    #[error(transparent)]
    Rustls(#[from] rustls::Error),
    /// rustls refuses the verifier of the clients' certificates.
    #[error(transparent)]
    Verifier(#[from] VerifierBuilderError),
}
