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

#[test]
fn test_tls_options_is_enabled() {
    let options = |enabled, cert_file: &str| TlsOptions {
        enabled,
        cert_file: cert_file.to_owned(),
        ..TlsOptions::default()
    };
    let cases = [
        ("zero value", options(None, ""), false),
        ("certificate", options(None, "cert.pem"), true),
        ("enabled", options(Some(true), ""), true),
        (
            "disabled with a certificate",
            options(Some(false), "cert.pem"),
            false,
        ),
    ];
    for (name, options, expected) in cases {
        assert_eq!(options.is_enabled(), expected, "{name}");
    }
}

/// The keys of the file, as Go's yaml tags name them.
#[test]
fn test_tls_options_deserialize() {
    let yaml = r"
enabled: true
certFile: cert.pem
keyFile: key.pem
cipherSuites: [0x1301, 4866]
minVersion: 0x0303
maxVersion: 0x0304
trustedCaFile: ca.pem
insecureSkipVerify: true
serverName: oxia
clientAuth: true
";

    let options: TlsOptions = serde_saphyr::from_str(yaml).unwrap();

    let expected = TlsOptions {
        enabled: Some(true),
        cert_file: "cert.pem".to_owned(),
        key_file: "key.pem".to_owned(),
        cipher_suites: vec![0x1301, 0x1302],
        min_version: 0x0303,
        max_version: 0x0304,
        trusted_ca_file: "ca.pem".to_owned(),
        insecure_skip_verify: true,
        server_name: "oxia".to_owned(),
        client_auth: true,
    };
    assert_eq!(options, expected);
}
