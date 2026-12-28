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
use std::sync::Arc;

use compio_tls::rustls::SignatureScheme;

use super::*;
use crate::tests::{TempDir, logging, self_signed};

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

#[test]
fn test_trusted_cert_pool_multiple_certs() {
    let dir = TempDir::new("pool-multiple");
    let (cert1, _) = self_signed("CA1");
    let (cert2, _) = self_signed("CA2");
    let bundle = dir.write("ca-bundle.pem", &format!("{cert1}{cert2}"));

    let options = trusting(&bundle);
    let pool = options.trusted_cert_pool().unwrap();

    assert_eq!(pool.len(), 2);
}

#[test]
fn test_trusted_cert_pool_single_cert() {
    let dir = TempDir::new("pool-single");
    let (cert, _) = self_signed("SingleCA");
    let path = dir.write("ca.pem", &cert);

    let pool = trusting(&path).trusted_cert_pool().unwrap();

    assert_eq!(pool.len(), 1);
}

#[test]
fn test_trusted_cert_pool_no_certs() {
    let dir = TempDir::new("pool-none");
    let path = dir.write("no-certs.pem", &pem_block("EC PRIVATE KEY", b"fake"));

    let error = trusting(&path).trusted_cert_pool().unwrap_err();

    assert!(
        error.to_string().contains("no valid certificates found"),
        "{error}"
    );
}

#[test]
fn test_trusted_cert_pool_invalid_cert() {
    let dir = TempDir::new("pool-invalid");
    let path = dir.write(
        "bad-cert.pem",
        &pem_block("CERTIFICATE", b"not a valid cert"),
    );

    let error = trusting(&path).trusted_cert_pool().unwrap_err();

    assert!(
        error.to_string().contains("failed to parse certificate"),
        "{error}"
    );
}

#[test]
fn test_trusted_cert_pool_file_not_found() {
    let error = trusting("/nonexistent/path/ca.pem")
        .trusted_cert_pool()
        .unwrap_err();

    assert!(matches!(error, TlsError::Read { .. }), "{error}");
}

#[test]
fn test_make_common_config_min_version_below_tls12() {
    let dir = TempDir::new("min-version");
    let options = TlsOptions {
        min_version: 0x0301,
        ..dir.key_pair("test")
    };

    let error = options.make_common_config().unwrap_err();

    assert!(error.to_string().contains("below TLS 1.2"), "{error}");
}

#[test]
fn test_make_common_config_max_version_below_min() {
    let dir = TempDir::new("max-version");
    let options = TlsOptions {
        min_version: VERSION_TLS13,
        max_version: VERSION_TLS12,
        ..dir.key_pair("test")
    };

    let error = options.make_common_config().unwrap_err();

    assert!(error.to_string().contains("below minimum"), "{error}");
}

#[test]
fn test_make_common_config_valid_versions() {
    let dir = TempDir::new("valid-versions");
    let options = TlsOptions {
        min_version: VERSION_TLS12,
        max_version: VERSION_TLS13,
        ..dir.key_pair("test")
    };

    let config = options.make_common_config().unwrap();

    let versions: Vec<_> = config.versions.iter().map(|v| v.version).collect();
    assert_eq!(
        versions,
        [
            rustls::ProtocolVersion::TLSv1_3,
            rustls::ProtocolVersion::TLSv1_2
        ]
    );
}

/// A version that rustls doesn't speak, which Go takes and fails the
/// handshakes with.
#[test]
fn test_make_common_config_unsupported_versions() {
    let options = TlsOptions {
        min_version: 0x0305,
        ..TlsOptions::default()
    };

    let error = options.make_common_config().unwrap_err();

    assert!(
        matches!(error, TlsError::UnsupportedVersions { .. }),
        "{error}"
    );
}

#[test]
fn test_tls_options_make_common_config_cipher_suites() {
    const TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256: u16 = 0xc02b;
    let options = TlsOptions {
        cipher_suites: vec![TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256],
        ..TlsOptions::default()
    };

    let config = options.make_common_config().unwrap();

    assert_eq!(
        tls12_suites(&config),
        [TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256]
    );
    assert_eq!(
        tls13_suites(&config).len(),
        tls13_suites(&TlsOptions::default().make_common_config().unwrap()).len()
    );

    let config = TlsOptions::default().make_common_config().unwrap();
    assert_eq!(tls12_suites(&config).len(), 6);
}

#[test]
fn test_tls_options_try_into_client_tls_conf_invalid_version() {
    let options = TlsOptions {
        enabled: Some(true),
        min_version: 0x0302,
        ..TlsOptions::default()
    };

    let error = options.try_into_client_tls_conf().unwrap_err();

    assert!(error.to_string().contains("below TLS 1.2"), "{error}");
}

/// Only TLS 1.2, with cipher suites that keep none of TLS 1.2's: rustls
/// refuses the configuration, where Go fails each handshake.
#[test]
fn test_tls_options_try_into_tls_conf_refuses_tls12_without_its_cipher_suites() {
    const TLS_AES_128_GCM_SHA256: u16 = 0x1301;
    let dir = TempDir::new("tls12-without-suites");
    let options = TlsOptions {
        min_version: VERSION_TLS12,
        max_version: VERSION_TLS12,
        cipher_suites: vec![TLS_AES_128_GCM_SHA256],
        ..dir.key_pair("server")
    };

    let client = options.try_into_client_tls_conf().unwrap_err();
    let server = options.try_into_server_tls_conf().unwrap_err();

    assert!(matches!(client, TlsError::Rustls(_)), "{client}");
    assert!(matches!(server, TlsError::Rustls(_)), "{server}");
}

#[test]
fn test_tls_options_try_into_client_tls_conf_missing_trusted_ca_file() {
    let dir = TempDir::new("client-missing-ca");
    let options = TlsOptions {
        enabled: Some(true),
        trusted_ca_file: dir.path("missing.pem"),
        ..TlsOptions::default()
    };

    let error = options.try_into_client_tls_conf().unwrap_err();

    assert!(
        matches!(&error, TlsError::Read { source, .. } if source.kind() == io::ErrorKind::NotFound),
        "{error}"
    );
}

#[test]
fn test_try_into_client_tls_conf_client_certificate() {
    let dir = TempDir::new("client-certificate");
    let pair = dir.key_pair("client");
    let cases = [
        ("no client certificate", "", "", None, false),
        (
            "client certificate",
            &*pair.cert_file,
            &*pair.key_file,
            None,
            true,
        ),
        (
            "certificate without key",
            &*pair.cert_file,
            "",
            Some("tls key file path can not be empty"),
            false,
        ),
        (
            "key without certificate",
            "",
            &*pair.key_file,
            Some("tls cert file path can not be empty"),
            false,
        ),
    ];
    for (name, cert_file, key_file, want_error, want_client_cert) in cases {
        let options = TlsOptions {
            enabled: Some(true),
            cert_file: cert_file.to_owned(),
            key_file: key_file.to_owned(),
            ..TlsOptions::default()
        };
        match (options.try_into_client_tls_conf(), want_error) {
            (Err(error), Some(want)) => assert_eq!(error.to_string(), want, "{name}"),
            (Ok(Some(conf)), None) => {
                let resolver = &conf.config.client_auth_cert_resolver;
                assert_eq!(resolver.has_certs(), want_client_cert, "{name}");
                let resolved = resolver.resolve(&[], &[SignatureScheme::ECDSA_NISTP256_SHA256]);
                assert_eq!(resolved.is_some(), want_client_cert, "{name}");
            }
            (got, _) => panic!("{name}: {got:?}"),
        }
    }
}

#[test]
fn test_try_into_client_tls_conf_disabled() {
    assert!(
        TlsOptions::default()
            .try_into_client_tls_conf()
            .unwrap()
            .is_none()
    );
}

#[test]
fn test_try_into_client_tls_conf_server_name_and_alpn() {
    let options = TlsOptions {
        enabled: Some(true),
        server_name: "oxia".to_owned(),
        insecure_skip_verify: true,
        ..TlsOptions::default()
    };

    let conf = options.try_into_client_tls_conf().unwrap().unwrap();

    assert_eq!(conf.server_name, "oxia");
    assert_eq!(conf.config.alpn_protocols, [b"h2".to_vec()]);
}

#[test]
fn test_try_into_server_tls_conf_requires_certificate() {
    let options = TlsOptions {
        enabled: Some(true),
        ..TlsOptions::default()
    };

    let error = options.try_into_server_tls_conf().unwrap_err();

    assert!(matches!(error, TlsError::InvalidTlsCertFile), "{error}");
}

/// A key that isn't the certificate's, which Go's `LoadX509KeyPair` refuses.
#[test]
fn test_try_into_server_tls_conf_rejects_mismatched_key_pair() {
    let dir = TempDir::new("server-mismatch");
    let pair = dir.key_pair("server");
    let other = dir.key_pair("other");
    let options = TlsOptions {
        key_file: other.key_file,
        ..pair
    };

    let error = options.try_into_server_tls_conf().unwrap_err();

    assert!(matches!(error, TlsError::KeyPair(_)), "{error}");
}

#[test]
fn test_tls_options_try_into_server_tls_conf_invalid_version() {
    let dir = TempDir::new("server-version");
    let options = TlsOptions {
        min_version: VERSION_TLS13,
        max_version: VERSION_TLS12,
        ..dir.key_pair("server")
    };

    let error = options.try_into_server_tls_conf().unwrap_err();

    assert!(error.to_string().contains("below minimum"), "{error}");
}

#[test]
fn test_tls_options_try_into_server_tls_conf_missing_trusted_ca_file() {
    let dir = TempDir::new("server-missing-ca");
    let options = TlsOptions {
        trusted_ca_file: dir.path("missing.pem"),
        ..dir.key_pair("server")
    };

    let error = options.try_into_server_tls_conf().unwrap_err();

    assert!(
        matches!(&error, TlsError::Read { source, .. } if source.kind() == io::ErrorKind::NotFound),
        "{error}"
    );
}

#[test]
fn test_try_into_server_tls_conf_client_auth_trust() {
    let dir = TempDir::new("server-client-auth");
    let pair = dir.key_pair("server");
    let (ca, _) = self_signed("ClientCA");
    let ca = dir.write("ca.pem", &ca);
    let cases = [
        (
            "required client authentication with system roots",
            None,
            true,
            "",
            ClientAuthType::RequireAndVerifyClientCert,
            true,
        ),
        (
            "required client authentication with explicit CA",
            None,
            true,
            &*ca,
            ClientAuthType::RequireAndVerifyClientCert,
            false,
        ),
        (
            "no client authentication",
            None,
            false,
            "",
            ClientAuthType::NoClientCert,
            false,
        ),
        (
            "optional client authentication with explicit CA",
            None,
            false,
            &*ca,
            ClientAuthType::VerifyClientCertIfGiven,
            false,
        ),
        (
            "TLS disabled",
            Some(false),
            true,
            "",
            ClientAuthType::NoClientCert,
            false,
        ),
    ];
    for (name, enabled, client_auth, trusted_ca_file, want_client_auth, want_warning) in cases {
        let options = TlsOptions {
            enabled,
            trusted_ca_file: trusted_ca_file.to_owned(),
            client_auth,
            ..pair.clone()
        };
        let (conf, logs) = logging(|| options.try_into_server_tls_conf());
        let conf = conf.unwrap();
        if want_warning {
            assert!(logs.contains("WARN"), "{name}: {logs}");
            assert!(logs.contains("using system roots"), "{name}: {logs}");
            assert!(logs.contains("trustedCaFile"), "{name}: {logs}");
        } else {
            assert_eq!(logs, "", "{name}");
        }
        if !options.is_enabled() {
            assert!(conf.is_none(), "{name}");
            continue;
        }
        assert!(conf.is_some(), "{name}");
        assert_eq!(options.client_auth_type(), want_client_auth, "{name}");
        let client_cas = logging(|| options.client_cas()).0.unwrap();
        let provider = Arc::new(ring_provider());
        let verifier =
            client_cert_verifier(want_client_auth, client_cas.clone(), &provider).unwrap();
        assert_eq!(
            verifier.offer_client_auth(),
            want_client_auth != ClientAuthType::NoClientCert,
            "{name}"
        );
        assert_eq!(
            verifier.client_auth_mandatory(),
            want_client_auth == ClientAuthType::RequireAndVerifyClientCert,
            "{name}"
        );
        match trusted_ca_file {
            "" => assert!(client_cas.is_none(), "{name}"),
            _ => assert_eq!(client_cas.unwrap().len(), 1, "{name}"),
        }
    }
}

#[test]
fn test_client_tls_config_system() {
    let conf = ClientTlsConfig::system();

    assert_eq!(conf.server_name, "");
    assert_eq!(conf.config.alpn_protocols, [b"h2".to_vec()]);
    assert!(!conf.config.client_auth_cert_resolver.has_certs());
}

fn trusting(path: &str) -> TlsOptions {
    TlsOptions {
        trusted_ca_file: path.to_owned(),
        ..TlsOptions::default()
    }
}

fn tls12_suites(config: &CommonConfig) -> Vec<u16> {
    let suites = config.provider.cipher_suites.iter();
    let tls12 = suites.filter(|suite| matches!(suite, SupportedCipherSuite::Tls12(_)));
    tls12.map(|suite| u16::from(suite.suite())).collect()
}

fn tls13_suites(config: &CommonConfig) -> Vec<u16> {
    let suites = config.provider.cipher_suites.iter();
    let tls13 = suites.filter(|suite| matches!(suite, SupportedCipherSuite::Tls13(_)));
    tls13.map(|suite| u16::from(suite.suite())).collect()
}

fn pem_block(tag: &str, contents: &[u8]) -> String {
    pem::encode(&pem::Pem::new(tag, contents.to_vec()))
}

/// Client authentication against the system's authorities, on a system that
/// has none: rustls refuses the verifier, where Go fails each handshake. The
/// test runs in a process of its own, whose environment points
/// rustls-native-certs at an empty file and directory of authorities.
#[test]
fn test_try_into_server_tls_conf_refuses_client_auth_without_system_roots() {
    const CHILD: &str = "OXIA_TEST_CHILD";
    let dir = TempDir::new("server-no-system-roots");
    if std::env::var_os(CHILD).is_some() {
        let options = TlsOptions {
            client_auth: true,
            ..dir.key_pair("server")
        };

        let (error, _) = logging(|| options.try_into_server_tls_conf().unwrap_err());

        assert!(matches!(error, TlsError::Verifier(_)), "{error}");
        return;
    }
    let empty_dir = dir.path("certs");
    std::fs::create_dir(&empty_dir).unwrap();
    let (_, module) = module_path!().split_once("::").unwrap();
    let name =
        format!("{module}::test_try_into_server_tls_conf_refuses_client_auth_without_system_roots");
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([name.as_str(), "--exact"])
        .env(CHILD, "1")
        .env("SSL_CERT_FILE", dir.write("empty.pem", ""))
        .env("SSL_CERT_DIR", &empty_dir)
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}{stderr}");
    assert!(stdout.contains("1 passed"), "{stdout}{stderr}");
}

#[test]
fn test_tls_options_merge() {
    let options = |name: &str, set: bool| TlsOptions {
        enabled: Some(set),
        cert_file: format!("{name}-cert"),
        key_file: format!("{name}-key"),
        cipher_suites: vec![if set { 0x1301 } else { 0x1302 }],
        min_version: if set { 0x0303 } else { 0x0304 },
        max_version: if set { 0x0305 } else { 0x0306 },
        trusted_ca_file: format!("{name}-ca"),
        insecure_skip_verify: set,
        server_name: format!("{name}-server"),
        client_auth: set,
    };
    let set = options("set", true);

    let mut merged = TlsOptions::default();
    merged.merge(set.clone());
    assert_eq!(merged, set);

    merged.merge(options("other", false));
    assert_eq!(merged, set);

    let mut merged = TlsOptions {
        enabled: Some(false),
        cert_file: "cert".to_owned(),
        ..TlsOptions::default()
    };
    merged.merge(set.clone());
    let expected = TlsOptions {
        enabled: Some(false),
        cert_file: "cert".to_owned(),
        ..set
    };
    assert_eq!(merged, expected);
}
