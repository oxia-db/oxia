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

//! The security of the connections, from `common/security`: the options of
//! TLS, and the configurations of rustls that they make, as Go's make those of
//! `crypto/tls`.
//!
//! rustls speaks TLS 1.2 and 1.3 only, the versions that Go's options allow.
//! Its configurations differ from Go's where rustls has no equivalent: the
//! cipher suites are those of rustls's provider on ring, of which the options
//! keep the TLS 1.2 ones that they list, as Go does; and a client names the
//! server it expects beside its configuration, in [`ClientTlsConfig`].

use std::sync::{Arc, OnceLock};
use std::{fmt, io};

use compio_tls::rustls::client::ResolvesClientCert;
use compio_tls::rustls::client::danger::{
    HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier,
};
use compio_tls::rustls::crypto::{
    CryptoProvider, ring, verify_tls12_signature, verify_tls13_signature,
};
use compio_tls::rustls::pki_types::pem::PemObject;
use compio_tls::rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use compio_tls::rustls::server::danger::ClientCertVerifier;
use compio_tls::rustls::server::{
    ClientHello, ResolvesServerCert, VerifierBuilderError, WebPkiClientVerifier,
};
use compio_tls::rustls::sign::CertifiedKey;
use compio_tls::rustls::{
    ClientConfig, DigitallySignedStruct, RootCertStore, ServerConfig, SignatureScheme,
    SupportedCipherSuite, SupportedProtocolVersion,
};
use serde::Deserialize;

use oxia_codec::null_as_default;

/// rustls, whose configurations the options make.
pub use compio_tls::rustls;

#[cfg(any(test, feature = "test-util"))]
pub mod tests;

/// TLS 1.2, as Go's `tls.VersionTLS12`.
pub const VERSION_TLS12: u16 = 0x0303;

/// TLS 1.3, as Go's `tls.VersionTLS13`.
pub const VERSION_TLS13: u16 = 0x0304;

/// The protocol that gRPC negotiates with ALPN, which grpc-go's credentials
/// add to the configurations of TLS.
const ALPN_H2: &[u8] = b"h2";

/// The TLS of a port or of a client, as Go's `TLSOptions`, with the keys of
/// its configuration file.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct TlsOptions {
    /// Whether TLS is on. When it isn't set, TLS is on with a certificate.
    pub enabled: Option<bool>,
    /// The path of the certificate.
    #[serde(deserialize_with = "null_as_default")]
    pub cert_file: String,
    /// The path of the private key.
    #[serde(deserialize_with = "null_as_default")]
    pub key_file: String,
    /// The cipher suites of TLS 1.2, by their IANA numbers. Those of TLS 1.3
    /// aren't configurable, as in Go.
    #[serde(deserialize_with = "null_as_default")]
    pub cipher_suites: Vec<u16>,
    /// The least version of TLS, such as `0x0303` for TLS 1.2.
    #[serde(deserialize_with = "null_as_default")]
    pub min_version: u16,
    /// The greatest version of TLS.
    #[serde(deserialize_with = "null_as_default")]
    pub max_version: u16,
    /// The path of the certificates of the trusted authorities. When it isn't
    /// set, those of the system.
    #[serde(deserialize_with = "null_as_default")]
    pub trusted_ca_file: String,
    /// Whether a client takes any certificate of the server.
    #[serde(deserialize_with = "null_as_default")]
    pub insecure_skip_verify: bool,
    /// The name that a client expects of the server.
    #[serde(deserialize_with = "null_as_default")]
    pub server_name: String,
    /// Whether a server requires the certificate of the clients.
    #[serde(deserialize_with = "null_as_default")]
    pub client_auth: bool,
}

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

/// The configuration of TLS of a client, as Go's `tls.Config` of a client:
/// rustls's, and the name that the client expects of the server.
#[derive(Debug, Clone)]
pub struct ClientTlsConfig {
    /// rustls's configuration.
    pub config: Arc<ClientConfig>,
    /// The name that the client expects of the server, and sends it, as Go's
    /// `ServerName`. When it's empty, the host of the target.
    pub server_name: String,
}

impl ClientTlsConfig {
    /// The configuration that grpc-go dials a target of TLS, `tls://`, with
    /// when it's given none: TLS 1.2 at least, the certificates of the system,
    /// and the host of the target. The certificates are read once, by the
    /// first call of the process.
    pub fn system() -> ClientTlsConfig {
        static SYSTEM: OnceLock<Arc<ClientConfig>> = OnceLock::new();
        let config = SYSTEM.get_or_init(|| {
            let provider = Arc::new(ring_provider());
            let mut config = ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .expect("checked: ring's provider speaks the default versions")
                .with_root_certificates(system_cert_pool())
                .with_no_client_auth();
            config.alpn_protocols = vec![ALPN_H2.to_vec()];
            Arc::new(config)
        });
        ClientTlsConfig {
            config: Arc::clone(config),
            server_name: String::new(),
        }
    }
}

impl TlsOptions {
    /// Whether TLS is on, as Go's `IsEnabled`: as set, else with a
    /// certificate.
    #[must_use]
    pub fn is_enabled(&self) -> bool {
        self.enabled.unwrap_or(!self.cert_file.is_empty())
    }

    /// The configuration of a client, as Go's `TryIntoClientTLSConf`, or None
    /// when TLS is off.
    ///
    /// The client trusts the authorities of the trusted file, else those of
    /// the system, or any server when it skips the verification. It presents
    /// the certificate of its files, if it has one, which it reads again on
    /// each handshake that asks for it, as Go does.
    ///
    /// # Errors
    ///
    /// A version out of range, a file of authorities that can't be read or
    /// has no certificate, or a certificate and a key that don't make a pair.
    pub fn try_into_client_tls_conf(&self) -> Result<Option<ClientTlsConfig>, TlsError> {
        if !self.is_enabled() {
            return Ok(None);
        }
        let common = self.make_common_config()?;
        let trusted = match self.trusted_ca_file.is_empty() {
            true => None,
            false => Some(self.trusted_cert_pool()?),
        };
        let certificate = match self.cert_file.is_empty() && self.key_file.is_empty() {
            true => None,
            false => {
                self.validate_key_pair()?;
                Some(Arc::new(self.key_pair_files(&common.provider)))
            }
        };
        let builder = ClientConfig::builder_with_provider(Arc::clone(&common.provider))
            .with_protocol_versions(&common.versions)?;
        let builder = match self.insecure_skip_verify {
            true => builder
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(SkipServerVerification(Arc::clone(
                    &common.provider,
                )))),
            false => builder.with_root_certificates(trusted.unwrap_or_else(system_cert_pool)),
        };
        let mut config = match certificate {
            Some(certificate) => builder.with_client_cert_resolver(certificate),
            None => builder.with_no_client_auth(),
        };
        config.alpn_protocols = vec![ALPN_H2.to_vec()];
        Ok(Some(ClientTlsConfig {
            config: Arc::new(config),
            server_name: self.server_name.clone(),
        }))
    }

    /// The configuration of a server, as Go's `TryIntoServerTLSConf`, or None
    /// when TLS is off.
    ///
    /// The server presents the certificate of its files, which it reads again
    /// on each handshake, as Go does. It verifies the certificates of the
    /// clients that give one when it has a trusted file, and requires one with
    /// `client_auth`, against the authorities of the trusted file, else those
    /// of the system, with a warning.
    ///
    /// # Errors
    ///
    /// A certificate or a key that is missing, or that don't make a pair, a
    /// version out of range, or a file of authorities that can't be read or
    /// has no certificate.
    pub fn try_into_server_tls_conf(&self) -> Result<Option<Arc<ServerConfig>>, TlsError> {
        if !self.is_enabled() {
            return Ok(None);
        }
        self.validate_key_pair()?;
        let common = self.make_common_config()?;
        let client_cas = self.client_cas()?;
        let verifier = client_cert_verifier(self.client_auth_type(), client_cas, &common.provider)?;
        let mut config = ServerConfig::builder_with_provider(Arc::clone(&common.provider))
            .with_protocol_versions(&common.versions)?
            .with_client_cert_verifier(verifier)
            .with_cert_resolver(Arc::new(self.key_pair_files(&common.provider)));
        config.alpn_protocols = vec![ALPN_H2.to_vec()];
        Ok(Some(Arc::new(config)))
    }

    fn validate_key_pair(&self) -> Result<(), TlsError> {
        if self.cert_file.is_empty() {
            return Err(TlsError::InvalidTlsCertFile);
        }
        if self.key_file.is_empty() {
            return Err(TlsError::InvalidTlsKeyFile);
        }
        self.key_pair_files(&Arc::new(ring_provider()))
            .load()
            .map(drop)
    }

    fn make_common_config(&self) -> Result<CommonConfig, TlsError> {
        let min = match self.min_version {
            0 => VERSION_TLS12,
            min => min,
        };
        if min < VERSION_TLS12 {
            return Err(TlsError::MinVersionBelowTls12(min));
        }
        let max = self.max_version;
        if max != 0 && max < min {
            return Err(TlsError::MaxVersionBelowMin { max, min });
        }
        let within = |version| min <= version && (max == 0 || version <= max);
        let versions: Vec<_> = [
            (VERSION_TLS13, &rustls::version::TLS13),
            (VERSION_TLS12, &rustls::version::TLS12),
        ]
        .into_iter()
        .filter(|(version, _)| within(*version))
        .map(|(_, version)| version)
        .collect();
        if versions.is_empty() {
            return Err(TlsError::UnsupportedVersions { min, max });
        }
        let mut provider = ring_provider();
        if !self.cipher_suites.is_empty() {
            provider.cipher_suites.retain(|suite| match suite {
                SupportedCipherSuite::Tls13(_) => true,
                SupportedCipherSuite::Tls12(_) => {
                    self.cipher_suites.contains(&u16::from(suite.suite()))
                }
            });
        }
        Ok(CommonConfig {
            provider: Arc::new(provider),
            versions,
        })
    }

    fn trusted_cert_pool(&self) -> Result<RootCertStore, TlsError> {
        let path = &self.trusted_ca_file;
        let bytes = std::fs::read(path).map_err(|source| TlsError::Read {
            path: path.clone(),
            source,
        })?;
        let mut pool = RootCertStore::empty();
        for block in pem_blocks(&bytes) {
            if block.tag() != "CERTIFICATE" {
                continue;
            }
            let certificate = CertificateDer::from(block.into_contents());
            pool.add(certificate)
                .map_err(|source| TlsError::ParseCertificate {
                    path: path.clone(),
                    source,
                })?;
        }
        if pool.is_empty() {
            return Err(TlsError::NoCertificates(path.clone()));
        }
        Ok(pool)
    }

    fn client_auth_type(&self) -> ClientAuthType {
        if self.client_auth {
            ClientAuthType::RequireAndVerifyClientCert
        } else if !self.trusted_ca_file.is_empty() {
            ClientAuthType::VerifyClientCertIfGiven
        } else {
            ClientAuthType::NoClientCert
        }
    }

    fn client_cas(&self) -> Result<Option<RootCertStore>, TlsError> {
        if !self.trusted_ca_file.is_empty() {
            return self.trusted_cert_pool().map(Some);
        }
        if self.client_auth {
            tracing::warn!(
                hint = "Set trustedCaFile to explicitly configure trusted client CAs",
                "TLS client authentication is using system roots because trustedCaFile is not set"
            );
        }
        Ok(None)
    }

    fn key_pair_files(&self, provider: &Arc<CryptoProvider>) -> KeyPairFiles {
        KeyPairFiles {
            cert_file: self.cert_file.clone(),
            key_file: self.key_file.clone(),
            provider: Arc::clone(provider),
        }
    }
}

#[derive(Debug)]
struct CommonConfig {
    provider: Arc<CryptoProvider>,
    versions: Vec<&'static SupportedProtocolVersion>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClientAuthType {
    NoClientCert,
    VerifyClientCertIfGiven,
    RequireAndVerifyClientCert,
}

fn client_cert_verifier(
    auth_type: ClientAuthType,
    client_cas: Option<RootCertStore>,
    provider: &Arc<CryptoProvider>,
) -> Result<Arc<dyn ClientCertVerifier>, TlsError> {
    if auth_type == ClientAuthType::NoClientCert {
        return Ok(WebPkiClientVerifier::no_client_auth());
    }
    let roots = Arc::new(client_cas.unwrap_or_else(system_cert_pool));
    let builder = WebPkiClientVerifier::builder_with_provider(roots, Arc::clone(provider));
    let builder = match auth_type {
        ClientAuthType::VerifyClientCertIfGiven => builder.allow_unauthenticated(),
        _ => builder,
    };
    Ok(builder.build()?)
}

// rustls deprecates ring's provider for its lack of post-quantum key exchange,
// which aws-lc-rs has, at the cost of a C build: ring is what compio-tls and
// the rest of the transport take.
#[allow(deprecated)]
fn ring_provider() -> CryptoProvider {
    ring::default_provider()
}

fn system_cert_pool() -> RootCertStore {
    let mut pool = RootCertStore::empty();
    pool.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
    pool
}

fn pem_blocks(bytes: &[u8]) -> Vec<pem::Pem> {
    pem::parse_many(bytes).unwrap_or_default()
}

struct KeyPairFiles {
    cert_file: String,
    key_file: String,
    provider: Arc<CryptoProvider>,
}

impl fmt::Debug for KeyPairFiles {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeyPairFiles")
            .field("cert_file", &self.cert_file)
            .field("key_file", &self.key_file)
            .finish_non_exhaustive()
    }
}

impl KeyPairFiles {
    fn load(&self) -> Result<CertifiedKey, TlsError> {
        let read = |path: &String| {
            std::fs::read(path).map_err(|source| TlsError::Read {
                path: path.clone(),
                source,
            })
        };
        let certificates = read(&self.cert_file)?;
        let key = read(&self.key_file)?;
        let certificates = CertificateDer::pem_slice_iter(&certificates)
            .collect::<Result<Vec<_>, _>>()
            .ok()
            .filter(|certificates| !certificates.is_empty())
            .ok_or_else(|| {
                TlsError::KeyPair("failed to find any PEM data in certificate input".to_owned())
            })?;
        let key = PrivateKeyDer::from_pem_slice(&key).map_err(|error| {
            TlsError::KeyPair(format!("failed to find any PEM data in key input: {error}"))
        })?;
        CertifiedKey::from_der(certificates, key, &self.provider).map_err(|error| match error {
            rustls::Error::InconsistentKeys(_) => {
                TlsError::KeyPair("private key does not match public key".to_owned())
            }
            error => TlsError::KeyPair(error.to_string()),
        })
    }

    fn resolve(&self) -> Option<Arc<CertifiedKey>> {
        match self.load() {
            Ok(key) => Some(Arc::new(key)),
            Err(error) => {
                tracing::warn!(%error, cert_file = %self.cert_file, "Failed to load the TLS certificate");
                None
            }
        }
    }
}

impl ResolvesServerCert for KeyPairFiles {
    fn resolve(&self, _: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        KeyPairFiles::resolve(self)
    }
}

impl ResolvesClientCert for KeyPairFiles {
    fn resolve(&self, _: &[&[u8]], _: &[SignatureScheme]) -> Option<Arc<CertifiedKey>> {
        KeyPairFiles::resolve(self)
    }

    fn has_certs(&self) -> bool {
        true
    }
}

#[derive(Debug)]
struct SkipServerVerification(Arc<CryptoProvider>);

impl ServerCertVerifier for SkipServerVerification {
    fn verify_server_cert(
        &self,
        _: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}
