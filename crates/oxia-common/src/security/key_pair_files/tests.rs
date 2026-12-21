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

use super::*;
use crate::security::tests::{TempDir, logging};
use crate::security::tls_options::ring_provider;

/// The key pair of the files is read at each handshake: one that can't be
/// read, or doesn't parse, leaves the handshake without a certificate.
#[test]
fn test_key_pair_files_load_errors() {
    let dir = TempDir::new("key-pair-files");
    let pair = dir.key_pair("server");
    let files = |cert_file: &str, key_file: &str| KeyPairFiles {
        cert_file: cert_file.to_owned(),
        key_file: key_file.to_owned(),
        provider: Arc::new(ring_provider()),
    };
    let missing = dir.path("missing.pem");
    let not_pem = dir.write("not.pem", "not PEM");
    let invalid_key = dir.write(
        "invalid-key.pem",
        &pem::encode(&pem::Pem::new("PRIVATE KEY", b"not a key".to_vec())),
    );
    let cases = [
        (files(&missing, &pair.key_file), "No such file or directory"),
        (
            files(&pair.cert_file, &missing),
            "No such file or directory",
        ),
        (
            files(&not_pem, &pair.key_file),
            "failed to find any PEM data in certificate input",
        ),
        (
            files(&pair.cert_file, &not_pem),
            "failed to find any PEM data in key input",
        ),
        (files(&pair.cert_file, &invalid_key), ""),
    ];
    for (files, expected) in cases {
        let error = files.load().unwrap_err();
        assert!(
            matches!(error, TlsError::Read { .. } | TlsError::KeyPair(_)),
            "{error}"
        );
        assert!(error.to_string().contains(expected), "{files:?}: {error}");
        let (resolved, logs) = logging(|| files.resolve());
        assert!(resolved.is_none());
        assert!(
            logs.contains("Failed to load the TLS certificate"),
            "{logs}"
        );
    }
    let files = files(&pair.cert_file, &pair.key_file);
    assert!(format!("{files:?}").starts_with("KeyPairFiles { cert_file: "));
    assert!(files.resolve().is_some());
}
