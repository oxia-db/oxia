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

use std::fmt;
use std::sync::Arc;

use compio_tls::rustls;
use compio_tls::rustls::SignatureScheme;
use compio_tls::rustls::client::ResolvesClientCert;
use compio_tls::rustls::crypto::CryptoProvider;
use compio_tls::rustls::pki_types::pem::PemObject;
use compio_tls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use compio_tls::rustls::server::{ClientHello, ResolvesServerCert};
use compio_tls::rustls::sign::CertifiedKey;

use crate::error::TlsError;

#[cfg(test)]
#[path = "test/key_pair_files.rs"]
mod tests;

pub(super) struct KeyPairFiles {
    pub(super) cert_file: String,
    pub(super) key_file: String,
    pub(super) provider: Arc<CryptoProvider>,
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
    pub(super) fn load(&self) -> Result<CertifiedKey, TlsError> {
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
