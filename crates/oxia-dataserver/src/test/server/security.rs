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

use super::fixtures::*;
use super::*;

/// The ports serve TLS with the options of each, as Go's servers do: a client
/// of TLS calls the health service of both, and a client without TLS can't
/// call.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: OS threads or a child process")]
fn test_server_start_serves_tls() {
    let _ports = ports();
    let dir = DataDir::new("security");
    let files = dir.0.join("security");
    fs::create_dir_all(&files).unwrap();
    let write = |name: &str, contents: String| {
        let path = files.join(name);
        fs::write(&path, contents).unwrap();
        path.to_str().unwrap().to_owned()
    };
    let key = rcgen::KeyPair::generate().unwrap();
    let params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
    let tls = TlsOptions {
        cert_file: write("cert.pem", params.self_signed(&key).unwrap().pem()),
        key_file: write("key.pem", key.serialize_pem()),
        ..TlsOptions::default()
    };
    let mut options = options(2, &dir);
    options.server.public.tls = tls.clone();
    options.server.internal.tls = tls;
    let server = Server::start(options, |_: &Runtime| serving(drop_call)).unwrap();
    let (public_port, internal_port) = (server.public_port(), server.internal_port());
    Runtime::block_on_compio(|runtime| async move {
        let client = TlsOptions {
            enabled: Some(true),
            insecure_skip_verify: true,
            ..TlsOptions::default()
        };
        let pool = ClientPool::new(&runtime, client.try_into_client_tls_conf().unwrap(), None);
        let plain = ClientPool::new(&runtime, None, None);
        let check = |pool: &ClientPool, port: u16| {
            let connection = pool.health_rpc(&format!("127.0.0.1:{port}")).unwrap();
            async move {
                let timeout = Some(Duration::from_secs(10));
                let request = Bytes::new();
                connection
                    .invoke(HEALTH_CHECK, request, HeaderMap::new(), timeout)
                    .await
            }
        };

        for port in [public_port, internal_port] {
            let response = check(&pool, port).await.unwrap();
            assert_eq!(response, health(ServingStatus::SERVING));
            let status = check(&plain, port).await.unwrap_err();
            assert_eq!(status.code(), Code::Unavailable, "{status:?}");
        }
        pool.close();
        plain.close();
    })
    .unwrap();
    server.close().unwrap();
}

/// The ports check the token of each call with the provider of their options,
/// as Go's `TestNewStandaloneAuthenticatesPublicRequests`: the public port
/// refuses a call without a token, or with one that its issuer didn't sign,
/// and serves one with a valid token; the internal port, without
/// authentication, serves a call without one.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: OS threads or a child process")]
fn test_server_start_authenticates_public_requests() {
    let _ports = ports();
    let dir = DataDir::new("authentication");
    fs::create_dir_all(&dir.0).unwrap();
    let issuer = "https://issuer.example.com";
    let generate = || rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
    let signing = generate();
    let key_file = dir.0.join("token-key.pem");
    fs::write(&key_file, signing.public_key_pem()).unwrap();
    let params = serde_json::json!({
        "issuers": {issuer: {"allowedAudiences": "oxia", "staticKeyFile": key_file}},
    });
    let mut options = options(2, &dir);
    options.server.public.auth = AuthOptions {
        provider: PROVIDER_OIDC.to_owned(),
        provider_params: params.to_string(),
        ..AuthOptions::default()
    };
    let server = Server::start(options, |_: &Runtime| serving(drop_call)).unwrap();
    let (public_port, internal_port) = (server.public_port(), server.internal_port());
    let sign = |key: &rcgen::KeyPair| {
        let expiry = SystemTime::now() + Duration::from_secs(3600);
        let expiry = expiry.duration_since(UNIX_EPOCH).unwrap().as_secs();
        let claims =
            serde_json::json!({"iss": issuer, "aud": "oxia", "sub": "user", "exp": expiry});
        let key = jsonwebtoken::EncodingKey::from_ed_pem(key.serialize_pem().as_bytes()).unwrap();
        let header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::EdDSA);
        jsonwebtoken::encode(&header, &claims, &key).unwrap()
    };
    let valid = sign(&signing);
    let forged = sign(&generate());
    Runtime::block_on_compio(|runtime| async move {
        let pool = ClientPool::new(&runtime, None, None);
        let check = |port: u16, token: Option<&str>| {
            let connection = pool.health_rpc(&format!("127.0.0.1:{port}")).unwrap();
            let mut metadata = HeaderMap::new();
            if let Some(token) = token {
                let value = format!("{TOKEN_PREFIX}{token}").parse().unwrap();
                metadata.insert(METADATA_AUTHORIZATION_KEY, value);
            }
            async move {
                let timeout = Some(Duration::from_secs(10));
                connection
                    .invoke(HEALTH_CHECK, Bytes::new(), metadata, timeout)
                    .await
            }
        };

        let status = check(public_port, None).await.unwrap_err();
        assert_eq!(status.code(), Code::Unauthenticated, "{status:?}");
        assert_eq!(status.message(), "unauthenticated: empty token");
        let status = check(public_port, Some(&forged)).await.unwrap_err();
        assert_eq!(status.code(), Code::Unauthenticated, "{status:?}");
        let response = check(public_port, Some(&valid)).await.unwrap();
        assert_eq!(response, health(ServingStatus::SERVING));
        let response = check(internal_port, None).await.unwrap();
        assert_eq!(response, health(ServingStatus::SERVING));
        pool.close();
    })
    .unwrap();
    server.close().unwrap();
}

/// The authentication of a port that can't be configured fails the start, on
/// either port, as Go's `StartGrpcServer` refuses it: a provider that Oxia
/// doesn't have, or none, and OIDC parameters that are refused. What the
/// start started has ended, and its ports are free.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: OS threads or a child process")]
fn test_server_start_rejects_invalid_auth_options() {
    // In a process of its own: the control thread logs the failures, which a
    // process-wide subscriber collects
    if run_alone(
        module_path!(),
        "test_server_start_rejects_invalid_auth_options",
    ) {
        return;
    }
    let logs = Logs::default();
    logs.install();
    let _ports = ports();
    let dir = DataDir::new("auth-options");
    /// What a case sets in the options.
    type Set = fn(&mut Options);
    let not_implemented: [Set; 2] = [
        |o| o.server.public.auth.provider = "ldap".to_owned(),
        |o| o.server.internal.auth.enabled = Some(true),
    ];
    for set in not_implemented {
        let mut options = options(1, &dir);
        set(&mut options);

        let error = Server::start(options.clone(), |_: &Runtime| serving(drop_call)).unwrap_err();

        assert!(
            matches!(error, StartError::Auth(ProviderError::NotImplemented)),
            "{error}"
        );
        assert_eq!(
            error.to_string(),
            "not implemented: authentication provider"
        );
        let error = Server::try_new(options).unwrap_err();
        assert!(matches!(error, StartError::Auth(_)), "{error}");
    }
    let mut oidc = options(1, &dir);
    oidc.server.public.auth.provider = PROVIDER_OIDC.to_owned();
    oidc.server.public.auth.provider_params = "{}".to_owned();
    let error = Server::start(oidc, |_: &Runtime| serving(drop_call)).unwrap_err();
    assert!(
        matches!(error, StartError::Auth(ProviderError::Oidc(_))),
        "{error}"
    );
    assert_eq!(error.to_string(), "empty issuer URL: invalid argument");
    // The control thread logs each failure with the options of the port
    let logs = logs.text();
    let failures: Vec<_> = logs
        .lines()
        .filter(|line| line.contains("Failed to init authentication provider"))
        .collect();
    for options in [r#"provider: "ldap""#, r#"provider_params: "{}""#] {
        let logged = failures.iter().any(|line| line.contains(options));
        assert!(logged, "{options}: {logs}");
    }

    let server = Server::start(options(1, &dir), |_: &Runtime| serving(drop_call)).unwrap();
    server.close().unwrap();
}

/// The TLS of the replication that can't be configured fails the start, as
/// Go's `NewReplicationRpcProvider` does.
#[test]
fn test_server_new_rejects_invalid_replication_tls() {
    let dir = DataDir::new("replication-tls");
    let mut options = options(1, &dir);
    options.replication.tls = TlsOptions {
        enabled: Some(true),
        min_version: 0x0301,
        ..TlsOptions::default()
    };

    let error = Server::try_new(options).unwrap_err();

    assert!(
        matches!(
            error,
            StartError::Tls(TlsError::MinVersionBelowTls12(0x0301))
        ),
        "{error}"
    );
}

#[test]
fn test_server_new_fails_without_the_replication_ca() {
    let dir = DataDir::new("replication-ca");
    let mut options = options(1, &dir);
    options.replication.tls = TlsOptions {
        enabled: Some(true),
        trusted_ca_file: dir.0.join("missing-ca.pem").display().to_string(),
        ..TlsOptions::default()
    };

    let error = Server::try_new(options).unwrap_err();

    assert!(
        matches!(
            &error,
            StartError::Tls(TlsError::Read { source, .. })
                if source.kind() == std::io::ErrorKind::NotFound
        ),
        "{error}"
    );
}

#[test]
#[cfg_attr(compio_sim, ignore = "sim: OS threads or a child process")]
fn test_server_start_does_not_authenticate_internal_requests_by_default() {
    let _ports = ports();
    let dir = DataDir::new("internal-auth");
    let server = Server::start(options(1, &dir), |_: &Runtime| serving(drop_call)).unwrap();
    let port = server.internal_port();
    Runtime::block_on_compio(|runtime| async move {
        let client = connect(&runtime, port).await;
        let (call, _send) = start(&client, HANDSHAKE, &[], &[b"\x0a\x09cluster-a"]).await;
        let (messages, (code, ..)) = answer(call).await;
        assert_eq!(code, "0");
        let response = HandshakeResponse::decode_from_slice(&messages[0]).unwrap();
        assert_eq!(response.status, HandshakeStatus::HANDSHAKE_STATUS_BOUND);
    })
    .unwrap();
    server.close().unwrap();
}
