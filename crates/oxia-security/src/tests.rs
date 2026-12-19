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

//! The tests, and the helpers that the tests of other crates share, which
//! the `test-util` feature builds for them.
#![cfg_attr(not(test), allow(dead_code, unused_imports))]
// Test code, which the `test-util` feature builds outside `cfg(test)` too.
#![allow(
    clippy::must_use_candidate,
    clippy::unwrap_used,
    clippy::wildcard_imports
)]
#![allow(missing_docs, missing_debug_implementations)]

use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair, KeyUsagePurpose};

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

/// A client that skips the verification of the server still checks the
/// signatures of the handshake, of TLS 1.2 as of TLS 1.3.
#[test]
fn test_skip_server_verification_checks_the_signatures() {
    let dir = TempDir::new("skip-verification");
    for version in [VERSION_TLS12, VERSION_TLS13] {
        let server = TlsOptions {
            max_version: version,
            ..dir.key_pair("server")
        };
        let server = server.try_into_server_tls_conf().unwrap().unwrap();
        let client = TlsOptions {
            enabled: Some(true),
            insecure_skip_verify: true,
            max_version: version,
            ..TlsOptions::default()
        };
        let client = client.try_into_client_tls_conf().unwrap().unwrap();
        let mut config = (*client.config).clone();
        config.alpn_protocols.clear();
        let name = rustls::pki_types::ServerName::try_from("server").unwrap();
        let mut client = rustls::ClientConnection::new(Arc::new(config), name).unwrap();
        let mut server = rustls::ServerConnection::new(server).unwrap();
        while client.is_handshaking() || server.is_handshaking() {
            let mut bytes = Vec::new();
            client.write_tls(&mut bytes).unwrap();
            server.read_tls(&mut &bytes[..]).unwrap();
            server.process_new_packets().unwrap();
            let mut bytes = Vec::new();
            server.write_tls(&mut bytes).unwrap();
            client.read_tls(&mut &bytes[..]).unwrap();
            client.process_new_packets().unwrap();
        }
        let negotiated = client.protocol_version().map(u16::from);
        assert_eq!(negotiated, Some(version));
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

/// The certificate and the private key of a self-signed authority named `cn`,
/// in PEM, as Go's `generateSelfSignedCert`.
fn self_signed(cn: &str) -> (String, String) {
    let key = KeyPair::generate().unwrap();
    let certificate = ca_params(cn).self_signed(&key).unwrap();
    (certificate.pem(), key.serialize_pem())
}

fn ca_params(cn: &str) -> CertificateParams {
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params.distinguished_name.push(DnType::CommonName, cn);
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    params
}

/// An authority that issues the certificates of servers and clients.
pub struct Authority {
    issuer: Issuer<'static, KeyPair>,
    /// The authority's certificate, in PEM.
    pub pem: String,
}

impl Authority {
    pub fn new(cn: &str) -> Authority {
        let key = KeyPair::generate().unwrap();
        let params = ca_params(cn);
        let pem = params.self_signed(&key).unwrap().pem();
        Authority {
            issuer: Issuer::new(params, key),
            pem,
        }
    }

    /// The certificate and the private key of `cn`, for the names `sans`, in
    /// PEM.
    pub fn issue(&self, cn: &str, sans: &[&str]) -> (String, String) {
        let key = KeyPair::generate().unwrap();
        let sans: Vec<String> = sans.iter().map(|&san| san.to_owned()).collect();
        let mut params = CertificateParams::new(sans).unwrap();
        params.distinguished_name.push(DnType::CommonName, cn);
        let certificate = params.signed_by(&key, &self.issuer).unwrap();
        (certificate.pem(), key.serialize_pem())
    }
}

/// A directory of its own, removed once dropped.
pub struct TempDir(PathBuf);

impl TempDir {
    pub fn new(name: &str) -> TempDir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("oxia-security-{name}-{}-{id}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        TempDir(dir)
    }

    /// The path of the file `name` in the directory.
    pub fn path(&self, name: &str) -> String {
        self.0.join(name).to_str().unwrap().to_owned()
    }

    /// Writes `contents` to the file `name`, and returns its path.
    pub fn write(&self, name: &str, contents: &str) -> String {
        let path = self.path(name);
        std::fs::write(&path, contents).unwrap();
        path
    }

    /// The options of a self-signed certificate of `cn`, and its key, in the
    /// directory.
    pub fn key_pair(&self, cn: &str) -> TlsOptions {
        let (cert, key) = self_signed(cn);
        TlsOptions {
            cert_file: self.write(&format!("{cn}-cert.pem"), &cert),
            key_file: self.write(&format!("{cn}-key.pem"), &key),
            ..TlsOptions::default()
        }
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Runs `run`, and returns its result with the logs that it wrote, without
/// their time.
fn logging<T>(run: impl FnOnce() -> T) -> (T, String) {
    let logs = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_writer({
            let logs = logs.clone();
            move || logs.clone()
        })
        .finish();
    let result = tracing::subscriber::with_default(subscriber, run);
    let text = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
    (result, text)
}

#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl Write for Logs {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
